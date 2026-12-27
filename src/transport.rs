//! JSON-RPC 2.0 over HTTPS to services.carbium.sh, with the published retry policy and the door's batch rules
//! checked locally.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderValue};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::error::{Code, Error, ErrorKind, Result, Secret, decode};
use crate::generated::{Batch, Plane, method_spec};
use crate::retry::{
    HISTORY_INDEX_UNAVAILABLE, RetryContext, RetryOptions, RetryPlan, backoff_delay_ms,
    decide_retry, server_hint_ms,
};

/// The crate's version, sent in the solana-client header.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
const CLIENT_HEADER: &str = concat!("rust/carbium@", env!("CARGO_PKG_VERSION"));

/// The default endpoint for RPC, DAS and the quote plane.
pub const DEFAULT_ENDPOINT: &str = "https://services.carbium.sh";

/// Wire limits of the services.carbium.sh door.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Largest request body in bytes; a bigger one is refused locally (the door answers 413).
    pub body_max_bytes: usize,
    /// Most calls in one JSON-RPC batch.
    pub max_batch: usize,
    /// Most permit methods in one batch.
    pub max_permit_per_batch: usize,
    /// Most pubkeys per getMultipleAccounts on PRO; below PRO a call over 100 is refused every time.
    pub max_multiple_accounts: usize,
    /// The getMultipleAccounts size every plan admits.
    pub multiple_accounts_chunk: usize,
    /// Most ids per getAssets or getAssetBatch call.
    pub das_max_ids: usize,
    /// Most mints per prices call.
    pub prices_max_mints: usize,
}

pub const LIMITS: Limits = Limits {
    body_max_bytes: 51_200,
    max_batch: 100,
    max_permit_per_batch: 2,
    max_multiple_accounts: 300,
    multiple_accounts_chunk: 100,
    das_max_ids: 1000,
    prices_max_mints: 64,
};

/// Most calls in one batch that need a compute permit (simulateTransaction, or sendTransaction with preflight); the door
/// refuses a batch over it whole with 400 -32600 BATCH_PERMIT_CAP.
const MAX_COMPUTE_PER_BATCH: usize = 1;
/// Most getBlock calls in one batch; the door refuses a batch over it the same way.
const MAX_GET_BLOCK_PER_BATCH: usize = 2;

/// True when a sendTransaction call's config sets skipPreflight: such a send needs no compute permit.
fn skips_preflight(params: &Option<Value>) -> bool {
    params
        .as_ref()
        .and_then(|p| p.get(1))
        .and_then(|c| c.get("skipPreflight"))
        == Some(&Value::Bool(true))
}

/// Options for [`Carbium::new`].
#[derive(Clone)]
pub struct ClientOptions {
    /// The full service key, c_serv_…. None or empty, calls go out with no key: the service answers its twelve public
    /// methods, 30 calls a minute per IP address, and refuses every other call with 401.
    pub api_key: Option<String>,
    /// Default https://services.carbium.sh.
    pub endpoint: String,
    /// The retry policy; None sends each call once.
    pub retry: Option<RetryOptions>,
    /// Per attempt; default 100 s, above the door's own 95 s deadline so its 504 rows decide.
    pub timeout: Duration,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            api_key: None,
            endpoint: DEFAULT_ENDPOINT.into(),
            retry: Some(RetryOptions::default()),
            timeout: Duration::from_secs(100),
        }
    }
}

impl fmt::Debug for ClientOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientOptions")
            .field("api_key", &self.api_key.as_ref().map(Secret::new))
            .field("endpoint", &self.endpoint)
            .field("retry", &self.retry)
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// One call of a JSON-RPC batch.
#[derive(Debug, Clone, PartialEq)]
pub struct JsonRpcCall {
    pub method: String,
    pub params: Option<Value>,
}

impl JsonRpcCall {
    pub fn new(method: impl Into<String>, params: Option<Value>) -> Self {
        Self {
            method: method.into(),
            params,
        }
    }
}

struct Inner {
    endpoint: String,
    key: Option<Secret>,
    key_header: Option<HeaderValue>,
    http: reqwest::Client,
    timeout: Duration,
    next_id: AtomicU64,
}

/// The client for services.carbium.sh: RPC, DAS and the quote plane on one key. Cheap to clone.
#[derive(Clone)]
pub struct Carbium {
    inner: Arc<Inner>,
    retry: Option<RetryOptions>,
    #[cfg(feature = "quotes")]
    quotes: Option<Arc<crate::quotes::Quotes>>,
}

impl fmt::Debug for Carbium {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Carbium")
            .field("endpoint", &self.inner.endpoint)
            .field("api_key", &self.inner.key)
            .field("retry", &self.retry)
            .field("timeout", &self.inner.timeout)
            .finish()
    }
}

/// Checks an endpoint before any key goes to it and returns it parsed, so the connection uses the host that was
/// judged. A key or a token in the URL is refused in any spelling or position (it would end up in logs and referers),
/// so is a user or password, and the scheme must be `schemes[0]` (https or wss), or `schemes[1]` (http or ws) only for
/// a loopback host.
pub(crate) fn check_endpoint(url: &str, schemes: [&str; 2]) -> Result<reqwest::Url> {
    let parsed = reqwest::Url::parse(url);
    // the text, and the URL as it is sent: the parser drops tabs and line breaks and folds the host to ASCII
    if carries_key(url) || parsed.as_ref().is_ok_and(|p| carries_key(p.as_str())) {
        return Err(Error::new(
            ErrorKind::Request,
            "put the key in api_key, not in the endpoint URL: a key in a URL ends up in logs and referers",
        ));
    }
    let parsed = parsed.map_err(|e| {
        Error::new(
            ErrorKind::Request,
            format!("the endpoint is not a URL: {e}"),
        )
    })?;
    if !schemes.contains(&parsed.scheme()) || parsed.host_str().is_none() {
        return Err(Error::new(
            ErrorKind::Request,
            format!(
                "the endpoint must be an absolute {} or {} URL",
                schemes[0], schemes[1]
            ),
        ));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(Error::new(
            ErrorKind::Request,
            "the endpoint must not carry a user or password",
        ));
    }
    if parsed.scheme() == schemes[1] && !loopback(&parsed) {
        return Err(Error::new(
            ErrorKind::Request,
            "use https or wss for the endpoint: http and ws are only for a loopback host (localhost, 127.0.0.0/8 or [::1]), such as a local stand-in",
        ));
    }
    Ok(parsed)
}

/// Whether the URL holds a key label (c_serv_, c_acct_, whsec_) anywhere, the subprotocol form api-key.<key>, or a
/// parameter whose name is or ends in api-key, api_key, apiKey or token, in any case. It reads the URL without tabs and
/// line breaks and percent-decoded until it no longer changes, so a split or encoded label or name reads as itself.
fn carries_key(url: &str) -> bool {
    let mut text: Vec<u8> = url
        .bytes()
        .filter(|b| !matches!(b, b'\t' | b'\n' | b'\r'))
        .collect();
    loop {
        let once = percent_decoded(&text);
        if once == text {
            break;
        }
        text = once;
    }
    let lower = String::from_utf8_lossy(&text).to_ascii_lowercase();
    [
        "c_serv_", "c_acct_", "whsec_", "api-key.", "api-key=", "api_key=", "apikey=", "token=",
    ]
    .iter()
    .any(|k| lower.contains(k))
}

/// One pass of percent-decoding: each %XX becomes its byte, and anything else stays as it is.
fn percent_decoded(text: &[u8]) -> Vec<u8> {
    let hex = |i: usize| text.get(i).and_then(|&b| (b as char).to_digit(16));
    let mut out = Vec::with_capacity(text.len());
    let mut i = 0;
    while i < text.len() {
        match (text[i], hex(i + 1), hex(i + 2)) {
            (b'%', Some(high), Some(low)) => {
                out.push((high * 16 + low) as u8);
                i += 3;
            }
            (byte, _, _) => {
                out.push(byte);
                i += 1;
            }
        }
    }
    out
}

/// Whether the parsed host is provably this machine: localhost, an IPv4 address in 127.0.0.0/8 or the IPv6 address ::1.
/// No name is looked up, and an IPv4-mapped IPv6 address is not loopback.
fn loopback(url: &reqwest::Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    match host.trim_start_matches('[').trim_end_matches(']').parse() {
        Ok(std::net::IpAddr::V4(a)) => a.octets()[0] == 127,
        Ok(std::net::IpAddr::V6(a)) => a == std::net::Ipv6Addr::LOCALHOST,
        Err(_) => false,
    }
}

pub(crate) fn is_key(key: &str, prefix: &str) -> bool {
    key.strip_prefix(prefix)
        .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_alphanumeric()))
}

/// The HTTP client every Carbium client shares the settings of.
pub(crate) fn http_client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| {
            Error::new(ErrorKind::Transport, "could not set up the HTTP client").with_cause(&e)
        })
}

/// A call that got no answer: the network, a cut connection or the timeout.
pub(crate) struct NoAnswer {
    pub timed_out: bool,
    pub cause: Box<dyn std::error::Error + Send + Sync>,
}

impl From<reqwest::Error> for NoAnswer {
    fn from(e: reqwest::Error) -> Self {
        Self {
            timed_out: e.is_timeout(),
            cause: e.into(),
        }
    }
}

pub(crate) struct Answer {
    pub status: u16,
    pub body: Option<Value>,
    pub headers: HeaderMap,
    /// The calls made so far, this one included.
    attempt: u32,
}

#[derive(Serialize)]
struct Request<'a> {
    jsonrpc: &'static str,
    id: u64,
    method: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    params: Option<&'a Value>,
}

const REQUEST_CODES: [i64; 6] = [-32600, -32601, -32602, -32700, -32012, -32015];
const REQUEST_REASONS: [&str; 4] = [
    "PROGRAM_NOT_PROVISIONED",
    "CLASSIC_SPL_SCAN",
    "METHOD_NOT_SERVED",
    "UNKNOWN_METHOD",
];

fn kind_of(status: u16, code: Option<i64>, reason: Option<&str>) -> ErrorKind {
    match status {
        401 | 403 => ErrorKind::Auth,
        402 => ErrorKind::Credits,
        429 => ErrorKind::RateLimit,
        400 | 413 | 425 | 501 => ErrorKind::Request,
        200 => match code {
            Some(c) if (-32099..=-32051).contains(&c) => ErrorKind::Route,
            Some(c) if REQUEST_CODES.contains(&c) => ErrorKind::Request,
            _ if reason.is_some_and(|r| REQUEST_REASONS.contains(&r)) => ErrorKind::Request,
            _ => ErrorKind::Node,
        },
        _ => ErrorKind::Upstream,
    }
}

fn request_id(headers: &HeaderMap) -> Option<&str> {
    headers.get("x-request-id").and_then(|v| v.to_str().ok())
}

/// The error for one JSON-RPC error answer, and its retry plan.
pub(crate) fn rpc_error(
    method: &str,
    status: u16,
    body: &Value,
    headers: &HeaderMap,
    min_context_slot: Option<u64>,
) -> (Error, Option<RetryPlan>) {
    let code = body.get("code").and_then(Value::as_i64);
    let message = body
        .get("message")
        .and_then(Value::as_str)
        .map_or_else(|| format!("HTTP {status}"), String::from);
    let data = body.get("data");
    let reason = data.and_then(|d| d.get("reason")).and_then(Value::as_str);
    let served = data
        .and_then(|d| d.get("retryable"))
        .and_then(Value::as_bool);
    let plan = decide_retry(&RetryContext {
        method,
        http_status: status,
        code,
        message: &message,
        data,
        min_context_slot,
    });
    let mut e = Error::new(kind_of(status, code, reason), &message)
        .with_status(status)
        .with_method(method)
        .with_retryable(served.unwrap_or(plan.is_some()))
        .with_retry_after(server_hint_ms(headers, data))
        .with_request_id(request_id(headers));
    if let Some(c) = code {
        e = e.with_code(Code::Number(c));
    }
    if let Some(r) = reason {
        e = e.with_reason(r);
    }
    if let Some(d) = data {
        e = e.with_data(d);
    }
    (e, plan)
}

/// The error object of an answer, when it has one.
pub(crate) fn error_of(answer: &Value) -> Option<&Value> {
    answer
        .get("error")
        .filter(|e| !e.is_null() && *e != &Value::Bool(false))
}

fn first_chars(text: &str, n: usize) -> String {
    text.trim().chars().take(n).collect()
}

/// getTransaction and getBlock answer -32015 on a v1 transaction unless maxSupportedTransactionVersion is sent.
fn with_version(method: &str, params: Option<Value>) -> Option<Value> {
    let Some(Value::Array(mut a)) = params else {
        return params;
    };
    if matches!(method, "getTransaction" | "getBlock") && !a.is_empty() {
        match a.get_mut(1) {
            Some(Value::Object(o)) => {
                o.entry("maxSupportedTransactionVersion")
                    .or_insert(json!(1));
            }
            Some(v @ Value::Null) => *v = json!({ "maxSupportedTransactionVersion": 1 }),
            None => a.push(json!({ "maxSupportedTransactionVersion": 1 })),
            Some(_) => {}
        }
    }
    Some(Value::Array(a))
}

/// The minContextSlot a positional call carries in its trailing config object, so a -32016 wait can be sized.
fn min_context_slot_of(params: Option<&Value>) -> Option<u64> {
    params?.as_array()?.last()?.get("minContextSlot")?.as_u64()
}

fn unserved(method: &str) -> Error {
    Error::new(
        ErrorKind::Request,
        format!("{method} is not a served method"),
    )
    .with_method(method)
    .with_code(Code::Number(-32601))
}

impl Carbium {
    /// A client for services.carbium.sh. Refuses an account key, a malformed key and a key in the endpoint URL.
    pub fn new(options: ClientOptions) -> Result<Self> {
        let key = options.api_key.filter(|k| !k.is_empty()); // an empty string (an unset env var) means keyless
        if key.as_deref().is_some_and(|k| !is_key(k, "c_serv_")) {
            return Err(Error::new(
                ErrorKind::Auth,
                "api_key must be the full service key shown once on the dashboard (it starts with c_serv_); an account key (c_acct_) is for carbium.sh/v1 only",
            ));
        }
        check_endpoint(&options.endpoint, ["https", "http"])?;
        let key_header = match &key {
            Some(k) => {
                let mut v = HeaderValue::from_str(k)
                    .map_err(|_| Error::new(ErrorKind::Auth, "api_key is not a header value"))?;
                v.set_sensitive(true);
                Some(v)
            }
            None => None,
        };
        let inner = Inner {
            endpoint: options.endpoint,
            key: key.map(Secret::new),
            key_header,
            http: http_client()?,
            timeout: options.timeout,
            next_id: AtomicU64::new(1),
        };
        Ok(Self {
            inner: Arc::new(inner),
            retry: options.retry,
            #[cfg(feature = "quotes")]
            quotes: None,
        })
    }

    /// The same client with `quote`, `swap`, `prices` and `health` over gRPC (Carbon Quotes,
    /// services.carbium.sh:2053): the same params, answers, errors and retries. A call the gRPC contract does not cover
    /// goes over HTTP as before, and so does every other method. A client with an endpoint of its own keeps all calls
    /// there: name its gRPC endpoint with [`Carbium::with_carbon_quotes_at`]. Needs no runtime; the connection is made
    /// at the first call.
    #[cfg(feature = "quotes")]
    pub fn with_carbon_quotes(&self) -> Result<Self> {
        let host = |url: &str| reqwest::Url::parse(url).ok()?.host_str().map(String::from);
        if host(&self.inner.endpoint) != host(DEFAULT_ENDPOINT) {
            return Ok(self.clone()); // the key was given for another host
        }
        self.with_carbon_quotes_at(crate::quotes::DEFAULT_QUOTES_ENDPOINT)
    }

    /// [`Carbium::with_carbon_quotes`] at another gRPC endpoint, which gets the client's key: https, or http on this
    /// machine.
    #[cfg(feature = "quotes")]
    pub fn with_carbon_quotes_at(&self, endpoint: &str) -> Result<Self> {
        Ok(Self {
            quotes: Some(crate::quotes::Quotes::new(endpoint)?),
            ..self.clone()
        })
    }

    /// A WebSocket subscription client on the same key and host (https becomes wss), and its events.
    #[cfg(feature = "ws")]
    pub fn socket(
        &self,
        carrier: crate::ws::Carrier,
    ) -> Result<(
        crate::ws::CarbiumSocket,
        tokio::sync::mpsc::UnboundedReceiver<crate::ws::SocketEvent>,
    )> {
        let options = crate::ws::SocketOptions {
            api_key: self.inner.key.as_ref().map(|k| k.expose().to_string()),
            url: self.inner.endpoint.clone(),
            carrier,
            ..Default::default()
        };
        crate::ws::CarbiumSocket::new(options)
    }

    /// The endpoint the client posts to.
    pub fn endpoint(&self) -> &str {
        &self.inner.endpoint
    }

    /// The same client with another retry policy (None sends each call once), sharing its connections and ids.
    pub fn with_retry(&self, retry: Option<RetryOptions>) -> Self {
        Self {
            retry,
            ..self.clone()
        }
    }

    /// Any served method by name, its result read as `T` (use `serde_json::Value` to read it untyped). A name the
    /// services do not serve is refused locally with code -32601.
    pub async fn call<T: DeserializeOwned>(
        &self,
        method: &str,
        params: Option<Value>,
    ) -> Result<T> {
        self.request(method, params).await
    }

    pub(crate) async fn request<T: DeserializeOwned>(
        &self,
        method: &str,
        params: Option<Value>,
    ) -> Result<T> {
        let value = self.call_value(method, params).await?;
        decode(value, ErrorKind::Upstream, method, "the result")
    }

    async fn call_value(&self, method: &str, params: Option<Value>) -> Result<Value> {
        method_spec(method).ok_or_else(|| unserved(method))?;
        let params = with_version(method, params);
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let body = serde_json::to_string(&Request {
            jsonrpc: "2.0",
            id,
            method,
            params: params.as_ref(),
        })
        .map_err(|e| Error::new(ErrorKind::Request, e.to_string()))?;
        let mcs = min_context_slot_of(params.as_ref());
        let a = self.send(body, method, mcs, false, 0).await?;
        let malformed = |what: &str| {
            Error::new(
                ErrorKind::Upstream,
                format!("malformed JSON-RPC answer{what}"),
            )
            .with_method(method)
            .with_status(a.status)
        };
        match &a.body {
            Some(one @ Value::Object(o)) => {
                if let Some(err) = error_of(one) {
                    return Err(rpc_error(method, a.status, err, &a.headers, mcs).0);
                }
                o.get("result")
                    .cloned()
                    .ok_or_else(|| malformed(": neither result nor error"))
            }
            _ => Err(malformed("")),
        }
    }

    /// One JSON-RPC batch of 1 to 100 calls, answered in request order. Refused locally before sending when it
    /// breaks a door rule: an unserved method, a method that never batches, DAS mixed with other planes, more than
    /// two permit methods, more than one call that needs a compute permit (simulateTransaction, sendTransaction with
    /// preflight), more than two getBlock calls, or a body over the cap. A door refusal of the whole batch is an error;
    /// a per-call error comes back in its own place. The calls refused with `HISTORY_INDEX_UNAVAILABLE` or
    /// `das upstream timed out` are first asked again on the retry policy, unless the batch holds a sendTransaction.
    pub async fn batch(&self, calls: &[JsonRpcCall]) -> Result<Vec<Result<Value>>> {
        if calls.is_empty() || calls.len() > LIMITS.max_batch {
            return Err(Error::new(
                ErrorKind::Request,
                format!(
                    "a batch holds 1 to {} calls, not {}",
                    LIMITS.max_batch,
                    calls.len()
                ),
            ));
        }
        let (mut permits, mut compute, mut blocks, mut das) = (0, 0, 0, 0);
        for c in calls {
            let spec = method_spec(&c.method).ok_or_else(|| unserved(&c.method))?;
            if spec.batch == Batch::Never {
                return Err(Error::new(
                    ErrorKind::Request,
                    format!("{} is not batchable: send it alone", c.method),
                )
                .with_method(&c.method));
            }
            permits += usize::from(spec.permit);
            compute += usize::from(
                c.method == "simulateTransaction"
                    || (c.method == "sendTransaction" && !skips_preflight(&c.params)),
            );
            blocks += usize::from(c.method == "getBlock");
            das += usize::from(spec.plane == Plane::Das);
        }
        if das != 0 && das != calls.len() {
            return Err(Error::new(
                ErrorKind::Request,
                "DAS methods batch only with other DAS methods",
            ));
        }
        if permits > LIMITS.max_permit_per_batch {
            return Err(Error::new(
                ErrorKind::Request,
                format!(
                    "a batch holds at most {} permit methods (getAccountInfo, getMultipleAccounts, getTransaction, ...), not {permits}: split it",
                    LIMITS.max_permit_per_batch
                ),
            ));
        }
        if compute > MAX_COMPUTE_PER_BATCH {
            return Err(Error::new(
                ErrorKind::Request,
                format!(
                    "a batch holds at most {MAX_COMPUTE_PER_BATCH} call that needs a compute permit (simulateTransaction, sendTransaction with preflight), not {compute}: split it"
                ),
            ));
        }
        if blocks > MAX_GET_BLOCK_PER_BATCH {
            return Err(Error::new(
                ErrorKind::Request,
                format!(
                    "a batch holds at most {MAX_GET_BLOCK_PER_BATCH} getBlock calls, not {blocks}: split it"
                ),
            ));
        }
        let first_id = self
            .inner
            .next_id
            .fetch_add(calls.len() as u64, Ordering::Relaxed);
        let params: Vec<Option<Value>> = calls
            .iter()
            .map(|c| with_version(&c.method, c.params.clone()))
            .collect();
        let requests: Vec<Request> = calls
            .iter()
            .zip(&params)
            .zip(first_id..)
            .map(|((c, p), id)| Request {
                jsonrpc: "2.0",
                id,
                method: &c.method,
                params: p.as_ref(),
            })
            .collect();
        let body = serde_json::to_string(&requests)
            .map_err(|e| Error::new(ErrorKind::Request, e.to_string()))?;
        let holds_send = calls.iter().any(|c| c.method == "sendTransaction");
        let label = if holds_send {
            "sendTransaction".to_string()
        } else {
            format!("batch({})", calls[0].method)
        };
        let mut a = self.send(body, &label, None, true, 0).await?;
        let answers = match &a.body {
            Some(Value::Array(answers)) => answers,
            other => {
                return Err(match other.as_ref().and_then(error_of) {
                    Some(err) => rpc_error(&label, a.status, err, &a.headers, None).0,
                    None => Error::new(
                        ErrorKind::Upstream,
                        "the door answered a batch with a single object",
                    )
                    .with_status(a.status),
                });
            }
        };
        let reason_of = |e: &Value| e.get("data").and_then(|d| d.get("reason")).cloned();
        if let Some(first) = answers.first().and_then(error_of) {
            let same = |el: &Value| {
                error_of(el).is_some_and(|e| {
                    e.get("code") == first.get("code")
                        && reason_of(e).is_some_and(|r| r != HISTORY_INDEX_UNAVAILABLE)
                        && reason_of(e) == reason_of(first)
                })
            };
            if answers.iter().all(same) {
                return Err(rpc_error(&label, a.status, first, &a.headers, None).0); // the door refused the whole batch
            }
        }
        let mut out: Vec<Result<Value>> = calls
            .iter()
            .map(|c| {
                Err(
                    Error::new(ErrorKind::Upstream, "no answer for this batch element")
                        .with_method(&c.method)
                        .with_status(a.status),
                )
            })
            .collect();
        let mut plans: Vec<Option<RetryPlan>> = vec![None; calls.len()];
        let mut due: Vec<usize> = (0..calls.len()).collect();
        // answers are held from here on: a resend that fails ends the loop and never the call
        while let Some(Value::Array(answers)) = &a.body {
            let by_id: HashMap<u64, &Value> = answers
                .iter()
                .filter_map(|el| Some((el.get("id")?.as_u64()?, el)))
                .collect();
            for &i in &due {
                // no answer, or one with neither result nor error: the call keeps the error it has and is not asked again
                let Some(el) = by_id
                    .get(&requests[i].id)
                    .filter(|el| error_of(el).is_some() || el.get("result").is_some())
                else {
                    plans[i] = None;
                    continue;
                };
                (out[i], plans[i]) = match error_of(el) {
                    Some(err) => {
                        let (e, plan) =
                            rpc_error(&calls[i].method, a.status, err, &a.headers, None);
                        // the guide resends -32011 only, and a batch holding a send is never sent twice
                        let again = !holds_send && e.code() == Some(&Code::Number(-32011));
                        (Err(e), plan.filter(|_| again))
                    }
                    None => (Ok(el.get("result").cloned().unwrap_or(Value::Null)), None),
                };
            }
            let mut wait = 0;
            due.retain(|&i| {
                let hint = out[i].as_ref().err().and_then(Error::retry_after_ms);
                let ms = self.wait_ms(plans[i], a.attempt, hint);
                wait = wait.max(ms.unwrap_or(0));
                ms.is_some()
            });
            if due.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(wait)).await;
            let again: Vec<&Request> = due.iter().map(|&i| &requests[i]).collect();
            let Ok(body) = serde_json::to_string(&again) else {
                break;
            };
            let label = format!("batch({})", calls[due[0]].method);
            match self.send(body, &label, None, true, a.attempt).await {
                Ok(next) => a = next,
                Err(_) => break,
            }
        }
        Ok(out)
    }

    /// The wait before the next call, or None when `attempt` was the last one or the hint is over the limit.
    fn wait_ms(&self, plan: Option<RetryPlan>, attempt: u32, hint: Option<u64>) -> Option<u64> {
        let (plan, retry) = (plan?, self.retry?);
        let most = retry
            .max_attempts
            .map_or(plan.max_attempts, |u| u.min(plan.max_attempts));
        (attempt < most && hint.is_none_or(|h| h <= retry.max_hint_ms))
            .then(|| backoff_delay_ms(&plan, attempt, hint, retry.random))
    }

    async fn attempt(
        &self,
        #[cfg_attr(not(feature = "quotes"), expect(unused_variables))] method: &str,
        body: &str,
    ) -> std::result::Result<(u16, HeaderMap, String), NoAnswer> {
        let mut headers = HeaderMap::new();
        headers.insert("solana-client", HeaderValue::from_static(CLIENT_HEADER));
        if let Some(k) = &self.inner.key_header {
            headers.insert("x-api-key", k.clone());
        }
        #[cfg(feature = "quotes")]
        if let Some(quotes) = &self.quotes
            && matches!(method, "quote" | "swap" | "prices" | "health")
            && let Some(answer) = quotes
                .attempt(body, headers.clone(), self.inner.timeout)
                .await
        {
            return answer;
        }
        let res = self
            .inner
            .http
            .post(&self.inner.endpoint)
            .header(CONTENT_TYPE, "application/json")
            .body(body.to_string())
            .headers(headers)
            .timeout(self.inner.timeout)
            .send()
            .await?;
        let (status, headers) = (res.status().as_u16(), res.headers().clone());
        Ok((status, headers, res.text().await?))
    }

    /// `attempt` is the number of calls already made for this request: 0, or a batch's count when it resends.
    pub(crate) async fn send(
        &self,
        body: String,
        method: &str,
        min_context_slot: Option<u64>,
        is_batch: bool,
        mut attempt: u32,
    ) -> Result<Answer> {
        if body.len() > LIMITS.body_max_bytes {
            return Err(Error::new(
                ErrorKind::Request,
                format!(
                    "request body is {} bytes; the cap is {}: split the batch or narrow the call",
                    body.len(),
                    LIMITS.body_max_bytes
                ),
            )
            .with_method(method));
        }
        loop {
            attempt += 1;
            let (status, headers, text) = match self.attempt(method, &body).await {
                Ok(answer) => answer,
                Err(e) => {
                    // a network error or a timeout, with no answer: 4 attempts for a read (skill.md)
                    let plan = decide_retry(&RetryContext {
                        method,
                        http_status: 0,
                        code: None,
                        message: "",
                        data: None,
                        min_context_slot: None,
                    });
                    let Some(ms) = self.wait_ms(plan, attempt, None) else {
                        let message = if e.timed_out {
                            format!(
                                "the request timed out after {} ms",
                                self.inner.timeout.as_millis()
                            )
                        } else {
                            e.cause.to_string()
                        };
                        return Err(Error::new(ErrorKind::Transport, message)
                            .with_method(method)
                            .with_retryable(plan.is_some())
                            .with_cause(&*e.cause));
                    };
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                    continue;
                }
            };
            let parsed: Option<Value> = serde_json::from_str(&text).ok();
            if status == 200 && matches!(parsed, Some(Value::Object(_) | Value::Array(_))) {
                let answer = Answer {
                    status,
                    body: parsed,
                    headers,
                    attempt,
                };
                let Some(err) = answer
                    .body
                    .as_ref()
                    .filter(|b| b.is_object() && !is_batch)
                    .and_then(error_of)
                else {
                    return Ok(answer); // a result, or a batch whose per-element errors are the caller's
                };
                // a method-level error at 200: retried only on the rows the policy names
                let (error, plan) = rpc_error(method, 200, err, &answer.headers, min_context_slot);
                let Some(ms) = self.wait_ms(plan, attempt, error.retry_after_ms()) else {
                    return Ok(answer); // the caller turns the error answer into its error, hint included
                };
                tokio::time::sleep(Duration::from_millis(ms)).await;
                continue;
            }
            let err_body = match &parsed {
                Some(Value::Array(a)) => a.first().and_then(error_of),
                Some(o @ Value::Object(_)) => error_of(o),
                _ => None,
            };
            if status == 200 && err_body.is_none() {
                let shown = first_chars(&text, 120);
                let shown = if shown.is_empty() {
                    "empty body".to_string()
                } else {
                    shown
                };
                return Err(Error::new(
                    ErrorKind::Upstream,
                    format!("malformed JSON-RPC answer: {shown}"),
                )
                .with_method(method)
                .with_status(200)
                .with_request_id(request_id(&headers)));
            }
            let fallback = json!({ "message": Some(first_chars(&text, 200)).filter(|t| !t.is_empty()).unwrap_or_else(|| format!("HTTP {status}")) });
            let (error, plan) = rpc_error(
                method,
                status,
                err_body.unwrap_or(&fallback),
                &headers,
                None,
            );
            let Some(ms) = self.wait_ms(plan, attempt, error.retry_after_ms()) else {
                return Err(error);
            };
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
    }
}

/// A param as JSON, for the typed calls.
pub(crate) fn arg<T: Serialize + ?Sized>(value: &T) -> Result<Value> {
    serde_json::to_value(value).map_err(|e| {
        Error::new(
            ErrorKind::Request,
            format!("could not write the params: {e}"),
        )
    })
}

/// Positional params without the trailing ones the caller left out; None when none are left.
pub(crate) fn positional(mut args: Vec<Value>) -> Option<Value> {
    while args.last().is_some_and(Value::is_null) {
        args.pop();
    }
    (!args.is_empty()).then_some(Value::Array(args))
}

/// Param `i` of a positional example, read as the typed call's argument.
#[cfg(test)]
pub(crate) fn example<T: DeserializeOwned>(example: &Value, i: usize) -> Result<T> {
    example_named(example.get(i).cloned().unwrap_or(Value::Null))
}

/// A named-params example, read as the typed call's params struct.
#[cfg(test)]
pub(crate) fn example_named<T: DeserializeOwned>(example: Value) -> Result<T> {
    serde_json::from_value(example).map_err(|e| {
        Error::new(
            ErrorKind::Request,
            format!("the example does not read as the call's params: {e}"),
        )
    })
}
