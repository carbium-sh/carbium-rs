//! Carbon Quotes: quote, swap, prices and health over gRPC, under the JSON-RPC client. A call that fits the contract
//! goes over gRPC and comes back as the (status, headers, body) the JSON door gives, so the retry policy, the errors
//! and the types stay the client's own. Every other call goes over HTTP, for the service to answer in its own words.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use prost::Message;
use reqwest::header::HeaderMap;
use serde_json::{Map, Value, json};
use tokio::runtime::{Handle, Id};
use tonic::metadata::MetadataMap;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Extensions, Request, Response, Status};

use crate::error::{Error, ErrorKind, Result};
use crate::quotes_pb as pb;
use crate::transport::{NoAnswer, check_endpoint};

/// The default endpoint of Carbon Quotes.
pub(crate) const DEFAULT_QUOTES_ENDPOINT: &str = "https://services.carbium.sh:2053";

/// The largest answer read; the whole price table is a few megabytes.
const MAX_ANSWER_BYTES: usize = 64 * 1024 * 1024;
/// The longest wait the grpc-timeout header can say in seconds.
const MAX_TIMEOUT: Duration = Duration::from_secs(99_999_999);
/// How long a running call hears nothing before a ping goes out, and how long the ping may take.
const PING_AFTER: Duration = Duration::from_secs(30);
const PING_WAIT: Duration = Duration::from_secs(10);

/// A call that fits the contract, as its message.
#[derive(Debug, Clone, PartialEq)]
enum Ask {
    Quote(pb::QuoteRequest),
    Swap(pb::SwapRequest),
    Prices(pb::PricesRequest),
    Health(pb::HealthRequest),
}

fn text(v: &Value) -> Option<String> {
    v.as_str().filter(|s| !s.is_empty()).map(String::from)
}

fn whole(v: &Value, max: u32) -> Option<u32> {
    v.as_u64().filter(|&n| n <= max.into()).map(|n| n as u32)
}

/// A list of at least one text.
fn texts(v: &Value) -> Option<Vec<String>> {
    v.as_array()
        .filter(|a| !a.is_empty())?
        .iter()
        .map(|t| t.as_str().map(String::from))
        .collect()
}

/// A whole number, or its digits as text without a leading zero.
fn digits(v: &Value) -> Option<u64> {
    match v {
        Value::String(s) if s.bytes().any(|b| !b.is_ascii_digit()) => None,
        Value::String(s) if s.starts_with('0') && s != "0" => None,
        Value::String(s) => s.parse().ok(),
        _ => v.as_u64(),
    }
}

fn quote(params: &Map<String, Value>) -> Option<pb::QuoteRequest> {
    let mut m = pb::QuoteRequest::default();
    for (name, v) in params {
        match name.as_str() {
            "src_mint" => m.src_mint = text(v)?,
            "dst_mint" => m.dst_mint = text(v)?,
            "amount_in" => m.amount_in = digits(v).filter(|&n| n > 0)?,
            "slippage_bps" => m.slippage_bps = Some(whole(v, 5000)?),
            "dex" => m.dex = v.as_str().map(|s| vec![s.into()]).or_else(|| texts(v))?,
            "txVersion" => m.tx_version = Some(whole(v, 1)?),
            "swapTag" => m.swap_tag = Some(whole(v, 1)?),
            "maxAccounts" => m.max_accounts = Some(v.as_u64()?),
            "integrator_fee_bps" => m.integrator_fee_bps = Some(whole(&digits(v)?.into(), 5000)?),
            "integrator_fee_account" => m.integrator_fee_account = Some(text(v)?),
            "user_pubkey" => m.user_pubkey = Some(text(v)?),
            "usd" => m.usd = v.as_bool()?,
            "xmm" => m.xmm = Some(whole(v, 1)?),
            _ => return None,
        }
    }
    let whole = !m.src_mint.is_empty() && !m.dst_mint.is_empty() && m.amount_in > 0;
    (whole && m.slippage_bps.is_some()).then_some(m)
}

fn swap(params: &Map<String, Value>) -> Option<pb::SwapRequest> {
    let mut m = pb::SwapRequest::default();
    for (name, v) in params {
        match name.as_str() {
            "quote_id" => m.quote_id = text(v)?,
            "user_pubkey" => m.user_pubkey = text(v)?,
            "compute_unit_price_micro_lamports" => {
                m.compute_unit_price_micro_lamports = Some(whole(v, 300_000)?.into());
            }
            "fee_payer" => m.fee_payer = Some(text(v)?),
            _ => return None,
        }
    }
    (!m.quote_id.is_empty() && !m.user_pubkey.is_empty()).then_some(m)
}

fn prices(params: &Map<String, Value>) -> Option<pb::PricesRequest> {
    let mut m = pb::PricesRequest::default();
    for (name, v) in params {
        match name.as_str() {
            "mints" => m.mints = texts(v)?,
            _ => return None,
        }
    }
    Some(m)
}

/// The message of a call whose params fit the contract exactly; None sends it over HTTP.
fn ask(method: &str, params: Option<&Value>) -> Option<Ask> {
    let named = match params {
        Some(Value::Array(a)) if a.len() == 1 => a[0].as_object(),
        Some(v) => v.as_object(),
        None => None,
    };
    match (method, params) {
        ("quote", _) => quote(named?).map(Ask::Quote),
        ("swap", _) => swap(named?).map(Ask::Swap),
        ("prices", None) => Some(Ask::Prices(pb::PricesRequest::default())),
        ("prices", _) => prices(named?).map(Ask::Prices),
        ("health", None) => Some(Ask::Health(pb::HealthRequest {})),
        ("health", _) if named?.is_empty() => Some(Ask::Health(pb::HealthRequest {})),
        _ => None,
    }
}

/// A double as JSON prints it: a whole one without a fraction.
fn number(n: f64) -> Value {
    if n.fract() == 0.0 && n.abs() < 9_007_199_254_740_992.0 {
        json!(n as i64)
    } else {
        json!(n)
    }
}

/// An object of the fields that are set, null being one that is not.
fn set_fields<const N: usize>(fields: [(&str, Value); N]) -> Value {
    fields
        .into_iter()
        .filter(|(_, v)| !v.is_null())
        .map(|(k, v)| (k.to_string(), v))
        .collect::<Map<_, _>>()
        .into()
}

fn decimal(n: u64) -> Value {
    n.to_string().into()
}

fn quote_json(m: pb::QuoteResponse, usd: bool) -> Value {
    let leg = |leg: pb::Leg| {
        let info = leg.swap_info.unwrap_or_default();
        json!({
            "hop": leg.hop,
            "percent": leg.percent,
            "swapInfo": {
                "ammKey": info.amm_key,
                "label": info.label,
                "inputMint": info.input_mint,
                "outputMint": info.output_mint,
                "inAmount": decimal(info.in_amount),
                "outAmount": decimal(info.out_amount),
            },
        })
    };
    let mut out = set_fields([
        ("srcAmountIn", decimal(m.src_amount_in)),
        ("destAmountOut", decimal(m.dest_amount_out)),
        ("minAmountOut", decimal(m.min_amount_out)),
        ("slippageBps", m.slippage_bps.into()),
        ("swapMode", m.swap_mode.into()),
        ("inputMint", m.input_mint.into()),
        ("outputMint", m.output_mint.into()),
        ("routePlan", m.route_plan.into_iter().map(leg).collect()),
        ("quoteId", m.quote_id.into()),
        ("partial", m.partial.then_some(true).into()),
        (
            "requestedAmountIn",
            m.requested_amount_in.map(decimal).into(),
        ),
        (
            "platformFee",
            m.platform_fee
                .map(|f| json!({ "amount": decimal(f.amount), "feeBps": f.fee_bps, "mint": f.mint }))
                .into(),
        ),
        (
            "integratorFee",
            m.integrator_fee
                .map(|f| json!({ "amount": decimal(f.amount), "feeBps": f.fee_bps, "mint": f.mint, "account": f.account }))
                .into(),
        ),
        ("feeSkipped", m.fee_skipped.into()),
        ("txVersion", m.tx_version.into()),
        ("swapTag", m.swap_tag.into()),
        ("usdUnavailable", m.usd_unavailable.then_some(true).into()),
    ]);
    if usd && !m.usd_unavailable {
        out["srcAmountUsd"] = m.src_amount_usd.map(number).into(); // null: that side has no market price
        out["dstAmountUsd"] = m.dst_amount_usd.map(number).into();
    }
    out
}

fn swap_json(m: pb::SwapResponse) -> Value {
    let rerouted = |r: pb::RouteRerouted| {
        set_fields([
            ("why", r.why.into()),
            ("deadPool", r.dead_pool.into()),
            ("quotedOut", decimal(r.quoted_out)),
            ("reroutedOut", decimal(r.rerouted_out)),
            ("floor", decimal(r.floor)),
        ])
    };
    let mut out = set_fields([
        ("transaction", BASE64_STANDARD.encode(m.transaction).into()),
        ("blockhash", m.blockhash.into()),
        ("lastValidBlockHeight", m.last_valid_block_height.into()),
        ("minAmountOut", decimal(m.min_amount_out)),
        ("computeUnitLimit", m.compute_unit_limit.into()),
        ("priorityFeeLamports", decimal(m.priority_fee_lamports)),
        ("ataCreates", m.ata_creates.into()),
        ("txVersion", m.tx_version.into()),
        ("routeRerouted", m.route_rerouted.map(rerouted).into()),
        ("swapTag", m.swap_tag.into()),
        ("feePayer", m.fee_payer.into()),
        (
            "gaslessAdvanceLamports",
            m.gasless_advance_lamports.map(decimal).into(),
        ),
        (
            "gaslessReimburseLamports",
            m.gasless_reimburse_lamports.map(decimal).into(),
        ),
        ("feeSkipped", m.fee_skipped.into()),
    ]);
    out["rentLamports"] = m.rent_lamports.map(decimal).into(); // always there, null when not known
    out
}

fn prices_json(m: pb::PricesResponse) -> Value {
    let row = |r: pb::PriceRow| {
        json!([
            r.mint,
            r.price_usd.map(number),
            number(r.tvl_usd),
            r.quote_mint
        ])
    };
    json!({
        "solUsd": number(m.sol_usd),
        "builtUnix": m.built_unix,
        "priced": m.priced,
        "stale": m.stale,
        "noroute": m.noroute,
        "total": m.total,
        "rows": m.rows.into_iter().map(row).collect::<Value>(),
    })
}

fn health_json(m: pb::HealthResponse) -> Value {
    json!({
        "ok": m.ok,
        "quoteUpstream": m.quote_upstream,
        "canBuild": m.can_build,
        "families": m.families,
        "poolStore": m.pool_store,
        "chainRpc": m.chain_rpc,
        "priced": m.priced,
        "total": m.total,
        "stale": m.stale,
        "tableAgeSecs": m.table_age_secs,
        "quote_refusal_ratio": number(m.quote_refusal_ratio),
    })
}

/// The x-request-id of an answer's metadata, as the JSON door's header.
fn request_id_of(metadata: &MetadataMap) -> HeaderMap {
    let mut headers = HeaderMap::new();
    if let Some(id) = metadata.as_ref().get("x-request-id") {
        headers.insert("x-request-id", id.clone());
    }
    headers
}

/// A refusal as the JSON door's (status, headers, body); None when the status is no answer of the service.
fn refusal(id: &Value, status: &Status) -> Option<(u16, HeaderMap, String)> {
    let mut headers = request_id_of(status.metadata());
    let details = tonic_types::Status::decode(status.details()).unwrap_or_default();
    let refused = details
        .details
        .iter()
        .filter(|d| d.type_url.ends_with("/carbium.quotes.v1.QuoteError"))
        .find_map(|d| pb::QuoteError::decode(d.value.as_slice()).ok())
        .and_then(|e| Some((u16::try_from(e.http_status).ok().filter(|&s| s > 0)?, e)));
    let Some((http_status, e)) = refused else {
        let http_status = match status.code() {
            Code::Unauthenticated => 401,
            Code::PermissionDenied => 403,
            Code::InvalidArgument => 400,
            Code::Unimplemented => 501,
            Code::OutOfRange => 413,
            _ => return None,
        };
        return Some((http_status, headers, status.message().into()));
    };
    if let Some(ms) = e.retry_after_ms {
        headers.insert("retry-after-ms", ms.into());
    }
    let data = if e.data_cut {
        let kept = set_fields([
            ("reason", Some(e.reason).filter(|r| !r.is_empty()).into()),
            ("why", Some(e.why).filter(|w| !w.is_empty()).into()),
            ("retryable", e.retryable.into()),
        ]);
        Some(kept).filter(|d| *d != json!({})).into()
    } else {
        serde_json::from_str(&e.data_json).unwrap_or_default()
    };
    let error = set_fields([
        ("code", e.code.into()),
        ("message", e.message.into()),
        ("data", data),
    ]);
    let body = json!({ "jsonrpc": "2.0", "id": id, "error": error });
    Some((http_status, headers, body.to_string()))
}

/// The gRPC side of a client: its checked endpoint, and the one connection its clones share.
pub(crate) struct Quotes {
    endpoint: Endpoint,
    tls: bool,
    /// How long a step of the connection may stay without an answer: its connect, its TLS handshake, a ping.
    wait: Duration,
    /// Made at the first call, with the runtime that drives it.
    channel: Mutex<Option<(Id, Channel)>>,
}

impl Quotes {
    /// Checks the endpoint and dials nothing: a channel needs a running runtime, and the caller may have none yet.
    pub(crate) fn new(endpoint: &str) -> Result<Arc<Self>> {
        Self::pinging(endpoint, PING_AFTER, PING_WAIT)
    }

    /// While a call runs and nothing arrives for `after`, a ping goes out; without an answer in `wait` the connection
    /// is dropped, so one that died silently does not hold a call to its timeout.
    fn pinging(endpoint: &str, after: Duration, wait: Duration) -> Result<Arc<Self>> {
        let checked = check_endpoint(endpoint, ["https", "http"])?;
        // gRPC would leave them out without a word
        if checked.path() != "/" || checked.query().is_some() || checked.fragment().is_some() {
            return Err(Error::new(
                ErrorKind::Request,
                "the endpoint must be https://host:port, or http://host:port for a local server",
            ));
        }
        let endpoint = Endpoint::from_shared(checked.to_string())
            .map_err(|e| {
                Error::new(ErrorKind::Request, "the endpoint is not a gRPC address").with_cause(&e)
            })?
            .connect_timeout(wait)
            .http2_keep_alive_interval(after)
            .keep_alive_timeout(wait)
            .keep_alive_while_idle(false);
        Ok(Arc::new(Self {
            endpoint,
            tls: checked.scheme() == "https",
            wait,
            channel: Mutex::new(None),
        }))
    }

    /// The channel, made at the first call and again on another runtime: it ends with the runtime it was made on. A
    /// lost connection it makes again itself.
    fn channel(&self) -> std::result::Result<Channel, tonic::transport::Error> {
        let runtime = Handle::current().id();
        let mut held = self.channel.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, channel)) = held.as_ref().filter(|(made_on, _)| *made_on == runtime) {
            return Ok(channel.clone());
        }
        let mut endpoint = self.endpoint.clone();
        if self.tls {
            let tls = ClientTlsConfig::new().with_native_roots();
            endpoint = endpoint.tls_config(tls.timeout(self.wait))?; // connect_timeout covers TCP alone
        }
        let channel = endpoint.connect_lazy();
        *held = Some((runtime, channel.clone()));
        Ok(channel)
    }

    /// The answer to a JSON-RPC body, or None when its call does not fit the contract and goes over HTTP.
    pub(crate) async fn attempt(
        &self,
        body: &str,
        headers: HeaderMap,
        timeout: Duration,
    ) -> Option<std::result::Result<(u16, HeaderMap, String), NoAnswer>> {
        let body: Value = serde_json::from_str(body).ok()?;
        let ask = ask(body.get("method")?.as_str()?, body.get("params"))?;
        let started = Instant::now();
        let answer = tokio::time::timeout(timeout, self.send(ask, headers, timeout)).await;
        let id = &body["id"];
        Some(match answer {
            Ok(Ok((headers, result))) => {
                let body = json!({ "jsonrpc": "2.0", "id": id, "result": result });
                Ok((200, headers, body.to_string()))
            }
            Ok(Err(status)) => refusal(id, &status).ok_or_else(|| NoAnswer {
                timed_out: status.code() == Code::DeadlineExceeded || started.elapsed() >= timeout,
                cause: status.into(),
            }),
            Err(elapsed) => Err(NoAnswer {
                timed_out: true,
                cause: elapsed.into(),
            }),
        })
    }

    async fn send(
        &self,
        ask: Ask,
        headers: HeaderMap,
        timeout: Duration,
    ) -> std::result::Result<(HeaderMap, Value), Status> {
        let channel = self.channel().map_err(|e| Status::from_error(e.into()))?;
        let mut client = pb::carbon_quotes_client::CarbonQuotesClient::new(channel)
            .max_decoding_message_size(MAX_ANSWER_BYTES);
        Ok(match ask {
            Ask::Quote(m) => {
                let usd = m.usd;
                let answer = client.quote(request(m, headers, timeout)).await?;
                read(answer, |m| quote_json(m, usd))
            }
            Ask::Swap(m) => read(client.swap(request(m, headers, timeout)).await?, swap_json),
            Ask::Prices(m) => read(
                client.prices(request(m, headers, timeout)).await?,
                prices_json,
            ),
            Ask::Health(m) => read(
                client.health(request(m, headers, timeout)).await?,
                health_json,
            ),
        })
    }
}

/// An answer's headers and its message as the JSON result.
fn read<T>(answer: Response<T>, json: impl FnOnce(T) -> Value) -> (HeaderMap, Value) {
    let (metadata, message, _) = answer.into_parts();
    (request_id_of(&metadata), json(message))
}

/// A message with the client's headers as metadata, and its deadline.
fn request<T>(message: T, headers: HeaderMap, timeout: Duration) -> Request<T> {
    let mut request = Request::from_parts(
        MetadataMap::from_headers(headers),
        Extensions::default(),
        message,
    );
    request.set_timeout(timeout.min(MAX_TIMEOUT));
    request
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tonic::codegen::http;

    use super::*;

    const HEALTH: &str = r#"{"jsonrpc":"2.0","id":1,"method":"health"}"#;
    const AFTER: Duration = Duration::from_millis(200);
    const WAIT: Duration = Duration::from_millis(800);
    const TIMEOUT: Duration = Duration::from_secs(20);

    /// A server that answers every call with an empty message after `delay`.
    async fn server(delay: Duration) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut connection = h2::server::handshake(sock).await.unwrap();
                    while let Some(Ok((_, mut respond))) = connection.accept().await {
                        tokio::spawn(async move {
                            tokio::time::sleep(delay).await;
                            let head = http::Response::builder()
                                .header("content-type", "application/grpc")
                                .body(())
                                .unwrap();
                            let mut body = respond.send_response(head, false).unwrap();
                            body.send_data(vec![0; 5].into(), false).unwrap();
                            let mut trailers = HeaderMap::new();
                            trailers.insert("grpc-status", 0.into());
                            body.send_trailers(trailers).unwrap();
                        });
                    }
                });
            }
        });
        address
    }

    #[derive(Default)]
    struct Relay {
        connections: AtomicUsize,
        /// The bytes the client sent.
        sent: AtomicUsize,
        /// The first connection passes nothing on from now on and stays open.
        silent: AtomicBool,
    }

    /// A relay to `server`.
    async fn relay(server: String) -> (String, Arc<Relay>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let relay = Arc::new(Relay::default());
        let state = relay.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let first = state.connections.fetch_add(1, Ordering::SeqCst) == 0;
                let server = TcpStream::connect(&server).await.unwrap();
                let ((from_client, to_client), (from_server, to_server)) =
                    (client.into_split(), server.into_split());
                for (mut from, mut to, counted) in [
                    (from_client, to_server, true),
                    (from_server, to_client, false),
                ] {
                    let state = state.clone();
                    tokio::spawn(async move {
                        let mut chunk = [0; 4096];
                        while let Ok(n @ 1..) = from.read(&mut chunk).await {
                            if counted {
                                state.sent.fetch_add(n, Ordering::SeqCst);
                            }
                            if first && state.silent.load(Ordering::SeqCst) {
                                continue;
                            }
                            if to.write_all(&chunk[..n]).await.is_err() {
                                return;
                            }
                        }
                    });
                }
            }
        });
        (url, relay)
    }

    #[tokio::test]
    async fn a_connection_that_dies_silently_ends_its_call_and_the_next_one_gets_a_new_connection()
    {
        let (url, relay) = relay(server(Duration::ZERO).await).await;
        let quotes = Quotes::pinging(&url, AFTER, WAIT).unwrap();
        let call = || async {
            let answer = quotes.attempt(HEALTH, HeaderMap::new(), TIMEOUT).await;
            answer.expect("health fits the contract")
        };
        assert!(call().await.is_ok());
        relay.silent.store(true, Ordering::SeqCst);
        let started = Instant::now();
        let e = call().await.expect_err("nothing passes");
        assert!(!e.timed_out, "{}", e.cause);
        assert!(started.elapsed() < TIMEOUT / 2, "{:?}", started.elapsed());
        assert_eq!(relay.connections.load(Ordering::SeqCst), 1);
        assert!(call().await.is_ok());
        assert_eq!(relay.connections.load(Ordering::SeqCst), 2);
    }

    /// Two calls to a server that never lets a connection be made: each fails long before its timeout.
    async fn neither_call_waits_for_its_timeout(url: &str) {
        let quotes = Quotes::pinging(url, AFTER, WAIT).unwrap();
        for _ in 0..2 {
            let started = Instant::now();
            let answer = quotes.attempt(HEALTH, HeaderMap::new(), TIMEOUT).await;
            assert!(answer.unwrap().is_err());
            assert!(started.elapsed() < TIMEOUT / 2, "{:?}", started.elapsed());
        }
    }

    #[tokio::test]
    async fn a_tls_handshake_without_an_answer_is_given_up_and_the_next_call_opens_a_new_connection()
     {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let connections = Arc::new(AtomicUsize::new(0));
        let count = connections.clone();
        tokio::spawn(async move {
            let mut held = vec![];
            while let Ok((sock, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::SeqCst);
                held.push(sock);
            }
        });
        neither_call_waits_for_its_timeout(&url).await;
        assert_eq!(connections.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_connect_without_an_answer_is_given_up() {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind(([127, 0, 0, 1], 0).into()).unwrap();
        let listener = socket.listen(0).unwrap();
        let address = listener.local_addr().unwrap();
        // nobody accepts: once the queue is full, a connect gets no answer
        let mut held = vec![];
        while let Ok(sock) = tokio::time::timeout(AFTER, TcpStream::connect(address)).await {
            held.push(sock.unwrap());
        }
        neither_call_waits_for_its_timeout(&format!("http://{address}")).await;
    }

    #[tokio::test]
    async fn a_slow_answer_is_waited_for_and_an_idle_connection_sends_nothing() {
        let slow = (AFTER + WAIT) * 2;
        let (url, relay) = relay(server(slow).await).await;
        let quotes = Quotes::pinging(&url, AFTER, WAIT).unwrap();
        let answer = quotes.attempt(HEALTH, HeaderMap::new(), TIMEOUT).await;
        assert!(answer.unwrap().is_ok(), "the server answers the pings");
        tokio::time::sleep(AFTER * 2).await;
        let sent = relay.sent.load(Ordering::SeqCst);
        tokio::time::sleep(AFTER * 5).await;
        assert_eq!(
            relay.sent.load(Ordering::SeqCst),
            sent,
            "no ping without a call"
        );
    }
}
