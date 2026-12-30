//! Carbon Quotes against a gRPC server on loopback: the shared cases of the spec repository (which calls go over gRPC,
//! the answers and refusals beside the JSON door's), calls that get no answer, and the one connection.
#![cfg(feature = "quotes")]

mod common;
#[path = "common/quotes_pb.rs"]
mod pb;

use std::collections::HashSet;
use std::fmt::Debug;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use carbium::{Carbium, ClientOptions, ErrorKind, JsonRpcCall, PricesParams, RetryOptions, Value};
use common::{Planted, Reply, key, rpc_ok};
use pb::carbon_quotes_server::{CarbonQuotes, CarbonQuotesServer};
use prost::Message;
use serde_json::json;
use tonic::metadata::MetadataMap;
use tonic::transport::server::TcpIncoming;
use tonic::{Code, Request, Response, Status, async_trait};

/// What the gRPC server saw of one call.
#[derive(Debug, Clone)]
struct Call {
    name: &'static str,
    message: Vec<u8>,
    key: Option<String>,
    client: Option<String>,
    timeout: Option<String>,
    from: Option<SocketAddr>,
}

/// A gRPC server that gives every call the same answer: a message's bytes (none: the empty message), or a refusal.
#[derive(Clone)]
struct Fake {
    seen: Arc<Mutex<Vec<Call>>>,
    answer: Result<Vec<u8>, Status>,
}

impl Fake {
    fn answer<Q: Message, A: Message + Default>(
        &self,
        name: &'static str,
        request: Request<Q>,
    ) -> Result<Response<A>, Status> {
        let text = |k: &str| {
            let v = request.metadata().get(k)?;
            v.to_str().ok().map(String::from)
        };
        self.seen.lock().unwrap().push(Call {
            name,
            message: request.get_ref().encode_to_vec(),
            key: text("x-api-key"),
            client: text("solana-client"),
            timeout: text("grpc-timeout"),
            from: request.remote_addr(),
        });
        let bytes = self.answer.clone()?;
        Ok(Response::new(A::decode(bytes.as_slice()).unwrap()))
    }

    async fn start(answer: Result<Vec<u8>, Status>) -> (String, Self) {
        let fake = Self {
            seen: Arc::default(),
            answer,
        };
        let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
        let url = format!("http://{}", incoming.local_addr().unwrap());
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(CarbonQuotesServer::new(fake.clone()))
                .serve_with_incoming(incoming),
        );
        (url, fake)
    }

    fn seen(&self) -> Vec<Call> {
        self.seen.lock().unwrap().clone()
    }
}

#[async_trait]
impl CarbonQuotes for Fake {
    async fn quote(
        &self,
        r: Request<pb::QuoteRequest>,
    ) -> Result<Response<pb::QuoteResponse>, Status> {
        self.answer("Quote", r)
    }
    async fn swap(
        &self,
        r: Request<pb::SwapRequest>,
    ) -> Result<Response<pb::SwapResponse>, Status> {
        self.answer("Swap", r)
    }
    async fn prices(
        &self,
        r: Request<pb::PricesRequest>,
    ) -> Result<Response<pb::PricesResponse>, Status> {
        self.answer("Prices", r)
    }
    async fn health(
        &self,
        r: Request<pb::HealthRequest>,
    ) -> Result<Response<pb::HealthResponse>, Status> {
        self.answer("Health", r)
    }
}

/// How a raw HTTP/2 server treats each call.
#[derive(Clone, Copy)]
enum Broken {
    /// Closes the connection under the call.
    Cut,
    Reset(h2::Reason),
    /// Never answers.
    Silent,
}

/// A raw HTTP/2 server and its count of calls.
async fn broken(how: Broken) -> (String, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            let count = count.clone();
            tokio::spawn(async move {
                let mut connection = h2::server::handshake(sock).await.unwrap();
                let mut held = vec![];
                while let Some(Ok((request, mut respond))) = connection.accept().await {
                    count.fetch_add(1, Ordering::SeqCst);
                    match how {
                        Broken::Cut => return,
                        Broken::Reset(reason) => respond.send_reset(reason),
                        Broken::Silent => held.push((request, respond)),
                    }
                }
            });
        }
    });
    (url, calls)
}

fn options(http: &str) -> ClientOptions {
    ClientOptions {
        api_key: Some(key()),
        endpoint: http.into(),
        retry: Some(RetryOptions {
            random: || 0.0,
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// A client of a planted HTTP server whose quotes go to `grpc`.
fn client(http: &Planted, grpc: &str) -> Carbium {
    let client = Carbium::new(options(&http.url)).unwrap();
    client.with_carbon_quotes_at(grpc).unwrap()
}

async fn http() -> Planted {
    Planted::start(vec![rpc_ok(json!("over http")).into()]).await
}

fn cases(table: &str) -> Vec<Value> {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/spec/quotes-cases.json");
    let doc: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let rows = doc[table].as_array().unwrap().clone();
    assert!(!rows.is_empty(), "{table} has rows");
    rows
}

fn text<'a>(row: &'a Value, field: &str) -> &'a str {
    row[field]
        .as_str()
        .unwrap_or_else(|| panic!("{field} in {row}"))
}

fn bytes(row: &Value, field: &str) -> Vec<u8> {
    BASE64_STANDARD.decode(text(row, field)).unwrap()
}

async fn call(client: &Carbium, row: &Value) -> carbium::Result<Value> {
    client
        .call(text(row, "method"), row.get("params").cloned())
        .await
}

/// Params of a call that fits the contract.
fn fitting(method: &str) -> Option<Value> {
    match method {
        "quote" => Some(
            json!({ "src_mint": "a", "dst_mint": "b", "amount_in": "1000", "slippage_bps": 50 }),
        ),
        "swap" => Some(json!({ "quote_id": "q", "user_pubkey": "u" })),
        _ => None,
    }
}

fn same_message<M: Message + Default + PartialEq + Debug>(sent: &[u8], want: &[u8], name: &str) {
    assert_eq!(
        M::decode(sent).unwrap(),
        M::decode(want).unwrap(),
        "{name}: the message"
    );
}

/// Runs a check on every row at once, each with servers of its own.
async fn each_row<F>(table: &str, check: impl Fn(Value) -> F)
where
    F: Future<Output = ()> + Send + 'static,
{
    let mut rows = tokio::task::JoinSet::new();
    for row in cases(table) {
        rows.spawn(check(row));
    }
    let mut failed = 0;
    while let Some(done) = rows.join_next().await {
        failed += usize::from(done.is_err());
    }
    assert_eq!(failed, 0, "rows of {table} that failed, each named above");
}

#[tokio::test]
async fn a_call_that_fits_goes_over_grpc_and_every_other_one_over_http() {
    each_row("requests", |row| async move {
        let name = text(&row, "name");
        let http = http().await;
        let (url, grpc) = Fake::start(Ok(vec![])).await;
        let client = client(&http, &url);
        if row["batch"] == true {
            // the crate refuses a quote in a batch itself, with gRPC and without
            let calls = [JsonRpcCall::new(
                text(&row, "method"),
                row.get("params").cloned(),
            )];
            let e = client.batch(&calls).await.unwrap_err();
            assert_eq!(e.kind(), ErrorKind::Request, "{name}: {e}");
            assert_eq!((http.count(), grpc.seen().len()), (0, 0), "{name}");
            return;
        }
        call(&client, &row).await.unwrap();
        let seen = grpc.seen();
        if row["http"] == true {
            assert_eq!((http.count(), seen.len()), (1, 0), "{name}: http, grpc");
            assert_eq!(
                http.seen()[0].json().get("params"),
                row.get("params"),
                "{name}: unchanged"
            );
            return;
        }
        assert_eq!((http.count(), seen.len()), (0, 1), "{name}: http, grpc");
        assert_eq!(seen[0].name, text(&row, "call"), "{name}");
        let (sent, want) = (&seen[0].message, bytes(&row, "message_b64"));
        match seen[0].name {
            "Quote" => same_message::<pb::QuoteRequest>(sent, &want, name),
            "Swap" => same_message::<pb::SwapRequest>(sent, &want, name),
            "Prices" => same_message::<pb::PricesRequest>(sent, &want, name),
            _ => same_message::<pb::HealthRequest>(sent, &want, name),
        }
    })
    .await;
}

#[tokio::test]
async fn an_answer_is_the_json_doors() {
    each_row("answers", |row| async move {
        let http = http().await;
        let (url, _grpc) = Fake::start(Ok(bytes(&row, "message_b64"))).await;
        let result = call(&client(&http, &url), &row).await.unwrap();
        assert_eq!(result, row["result"], "{}", text(&row, "name"));
        assert_eq!(http.count(), 0);
    })
    .await;
}

#[tokio::test]
async fn a_refusal_is_the_json_doors() {
    each_row("refusals", |row| async move {
        let name = text(&row, "name");
        let fields = |v: &Value| -> Vec<(String, String)> {
            let fields = v.as_object().into_iter().flatten();
            fields
                .map(|(k, v)| (k.clone(), v.as_str().map_or(v.to_string(), String::from)))
                .collect()
        };
        let http_status = row["http_status"].as_u64().unwrap() as u16;
        let mut reply = Reply::json(
            http_status,
            json!({ "jsonrpc": "2.0", "id": 1, "error": row["error"] }),
        );
        reply.headers = fields(&row["headers"]);
        let http = Planted::start(vec![reply.into()]).await;
        let mut metadata = MetadataMap::new();
        for (k, v) in fields(&row["metadata"]) {
            let k = tonic::metadata::AsciiMetadataKey::from_bytes(k.as_bytes()).unwrap();
            metadata.insert(k, v.parse().unwrap());
        }
        let refused = Status::with_details_and_metadata(
            Code::from_i32(row["grpc_status"].as_i64().unwrap() as i32),
            text(&row, "grpc_message"),
            bytes(&row, "details_b64").into(),
            metadata,
        );
        let (url, grpc) = Fake::start(Err(refused)).await;
        let over_json = Carbium::new(options(&http.url)).unwrap();
        let params = row.get("params").cloned().or(fitting(text(&row, "method")));
        let ask = |client: Carbium| {
            let (method, params) = (text(&row, "method").to_string(), params.clone());
            async move { client.call::<Value>(&method, params).await.unwrap_err() }
        };
        let want = ask(over_json).await;
        let attempts = http.count();
        let got = ask(client(&http, &url)).await;
        assert_eq!(http.count(), attempts, "{name}: nothing over http");
        assert_eq!(grpc.seen().len(), attempts, "{name}: attempts");
        // kind, message, status, code, reason, retryable, wait, request id, method and data
        assert_eq!(format!("{got:?}"), format!("{want:?}"), "{name}");
    })
    .await;
}

#[tokio::test]
async fn a_status_without_details_is_an_http_status_or_no_answer() {
    each_row("no_details", |row| async move {
        let code = Code::from_i32(row["grpc_status"].as_i64().unwrap() as i32);
        let http = http().await;
        let (url, grpc) = Fake::start(Err(Status::new(code, "as the server said it"))).await;
        let e = client(&http, &url).health().await.unwrap_err();
        match row["http_status"].as_u64() {
            Some(status) => {
                assert_eq!(u64::from(e.http_status()), status, "{code:?}");
                assert_eq!(e.message(), "as the server said it", "{code:?}");
                assert_eq!(grpc.seen().len(), 1, "{code:?}");
            }
            None => {
                assert_eq!(e.kind(), ErrorKind::Transport, "{code:?}: {e}");
                assert_eq!(e.http_status(), 0, "{code:?}");
                assert_eq!(grpc.seen().len(), 4, "{code:?}");
            }
        }
        assert_eq!(http.count(), 0);
    })
    .await;
}

#[tokio::test]
async fn a_call_without_an_answer_is_a_transport_error_after_four_attempts() {
    for how in [
        Broken::Cut,
        Broken::Reset(h2::Reason::ENHANCE_YOUR_CALM),
        Broken::Silent,
    ] {
        let http = http().await;
        let (url, calls) = broken(how).await;
        let client = Carbium::new(ClientOptions {
            timeout: Duration::from_millis(300),
            ..options(&http.url)
        })
        .unwrap()
        .with_carbon_quotes_at(&url)
        .unwrap();
        let e = client.health().await.unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Transport, "{e:?}");
        assert!(e.is_retryable() && e.http_status() == 0, "{e:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 4, "{e:?}");
        let timed_out = e.message() == "the request timed out after 300 ms";
        assert_eq!(timed_out, matches!(how, Broken::Silent), "{e:?}");
        assert_eq!(http.count(), 0);
    }
}

#[tokio::test]
async fn a_refused_port_is_a_transport_error_after_four_attempts() {
    static WAITS: AtomicUsize = AtomicUsize::new(0);
    let port = {
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        free.local_addr().unwrap().port()
    };
    let http = http().await;
    let client =
        client(&http, &format!("http://127.0.0.1:{port}")).with_retry(Some(RetryOptions {
            random: || {
                WAITS.fetch_add(1, Ordering::SeqCst);
                0.0
            },
            ..Default::default()
        }));
    let e = client.health().await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Transport, "{e:?}");
    assert_eq!(WAITS.load(Ordering::SeqCst), 3, "a wait between four calls");
    assert_eq!(http.count(), 0);
}

#[tokio::test]
async fn a_dropped_call_is_not_made_again() {
    let http = http().await;
    let (url, calls) = broken(Broken::Silent).await;
    let client = client(&http, &url);
    let call = tokio::spawn(async move { client.health().await });
    while calls.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_call_carries_the_key_the_client_and_the_deadline() {
    let http = http().await;
    let (url, grpc) = Fake::start(Ok(vec![])).await;
    client(&http, &url).health().await.unwrap();
    let keyless = Carbium::new(ClientOptions {
        api_key: None,
        ..options(&http.url)
    })
    .unwrap()
    .with_carbon_quotes_at(&url)
    .unwrap();
    keyless.health().await.unwrap();
    let seen = grpc.seen();
    assert_eq!(seen[0].key, Some(key()));
    assert_eq!(seen[1].key, None);
    let version = format!("rust/carbium@{}", carbium::VERSION);
    assert_eq!(seen[0].client, Some(version));
    assert_eq!(seen[0].timeout, Some("100000m".into()));
}

#[tokio::test]
async fn other_methods_and_batches_stay_on_http() {
    let batch = json!([{ "jsonrpc": "2.0", "id": 2, "result": 1 }]);
    let http = Planted::start(vec![
        rpc_ok(json!("ok")).into(),
        Reply::json(200, batch).into(),
    ])
    .await;
    let (url, grpc) = Fake::start(Ok(vec![])).await;
    let client = client(&http, &url);
    client.get_health().await.unwrap();
    let calls = [JsonRpcCall::new("getSlot", None)];
    client.batch(&calls).await.unwrap()[0].as_ref().unwrap();
    assert_eq!((http.count(), grpc.seen().len()), (2, 0));
}

#[tokio::test]
async fn an_endpoint_of_its_own_keeps_its_quotes_and_its_key() {
    let http = http().await;
    let own = Carbium::new(options(&http.url)).unwrap();
    let own = own.with_carbon_quotes().unwrap();
    own.call::<Value>("health", None).await.unwrap();
    assert_eq!(http.count(), 1);
}

#[test]
fn a_quotes_endpoint_is_checked_as_the_clients_own() {
    let client = Carbium::new(ClientOptions::default()).unwrap();
    let key_in_url = format!("https://quotes.test/?api-key={}", key());
    for bad in [
        "http://quotes.test",
        "https://u:p@quotes.test",
        "no",
        &key_in_url,
    ] {
        let e = client.with_carbon_quotes_at(bad).unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Request, "{bad}");
    }
    for more in ["/a/path", "/?x=1", "?x=1", "#part"] {
        let bad = format!("https://quotes.test:2053{more}");
        let e = client.with_carbon_quotes_at(&bad).unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Request, "{bad}");
        let want = "the endpoint must be https://host:port, or http://host:port for a local server";
        assert_eq!(e.message(), want, "{bad}");
    }
    for good in ["https://quotes.test:2053", "https://quotes.test:2053/"] {
        client.with_carbon_quotes_at(good).unwrap();
    }
}

#[tokio::test]
async fn clones_and_a_new_retry_policy_share_one_connection() {
    let http = http().await;
    let (url, grpc) = Fake::start(Ok(vec![])).await;
    let client = client(&http, &url);
    client.health().await.unwrap();
    client.clone().health().await.unwrap();
    let once = client.with_retry(None);
    tokio::try_join!(once.health(), client.health()).unwrap();
    once.prices(&PricesParams::default()).await.unwrap();
    let from: HashSet<_> = grpc.seen().iter().map(|c| c.from.unwrap()).collect();
    assert_eq!((grpc.seen().len(), from.len()), (5, 1));
}

#[test]
fn a_client_outlives_the_runtimes_it_is_used_from() {
    let servers = tokio::runtime::Runtime::new().unwrap();
    let (http, (url, grpc)) =
        servers.block_on(async { (http().await, Fake::start(Ok(vec![])).await) });
    // made with no runtime around, and each call sent once
    let client = Carbium::new(ClientOptions {
        timeout: Duration::from_secs(5),
        retry: None,
        ..options(&http.url)
    })
    .unwrap()
    .with_carbon_quotes_at(&url)
    .unwrap();
    let runtime = || {
        let mut one_thread = tokio::runtime::Builder::new_current_thread();
        one_thread.enable_all().build().unwrap()
    };
    let first = runtime();
    first.block_on(client.health()).unwrap();
    let second = runtime(); // the first one is still there, and nothing drives it
    second.block_on(client.health()).unwrap();
    drop((first, second));
    runtime().block_on(client.health()).unwrap();
    assert_eq!(grpc.seen().len(), 3);
}

/// Each call finds the server again after the one before lost its connection.
#[tokio::test]
async fn a_lost_connection_is_made_again() {
    let http = http().await;
    let (url, calls) = broken(Broken::Cut).await;
    let once = client(&http, &url).with_retry(None);
    for made in 1..=3 {
        assert!(once.health().await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), made);
    }
}
