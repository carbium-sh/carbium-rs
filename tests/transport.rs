//! The request rules, the batch rules checked locally, malformed answers and redaction: the TypeScript SDK's
//! request, batch and redaction cases, against a planted local server.

mod common;

use carbium::{
    Carbium, ClientOptions, Code, Error, ErrorKind, JsonRpcCall, Result, RetryOptions, Value,
    redact,
};
use common::{Planted, Reply, Step, account_key, echo, key, rpc_err, rpc_ok};
use serde_json::json;

fn client(server: &Planted) -> Carbium {
    Carbium::new(ClientOptions {
        api_key: Some(key()),
        endpoint: server.url.clone(),
        retry: None,
        ..Default::default()
    })
    .unwrap()
}

fn call(method: &str, params: Option<Value>) -> JsonRpcCall {
    JsonRpcCall::new(method, params)
}

/// True when `text` holds `prefix` followed by five or more key characters.
fn holds(text: &str, prefix: &str) -> bool {
    text.match_indices(prefix).any(|(i, _)| {
        text[i + prefix.len()..]
            .chars()
            .take(5)
            .filter(|c| c.is_ascii_alphanumeric())
            .count()
            == 5
    })
}

#[tokio::test]
async fn case_10_the_key_travels_in_x_api_key_only_with_the_client_header_and_never_in_the_url() {
    let s = Planted::start(vec![rpc_ok(json!(1)).into()]).await;
    client(&s).get_slot(None).await.unwrap();
    let req = &s.seen()[0];
    assert_eq!(req.headers.get("x-api-key"), Some(&key()));
    assert_eq!(
        req.headers.get("solana-client").map(String::as_str),
        Some("rust/carbium@0.2.14")
    );
    assert_eq!((req.method.as_str(), req.path.as_str()), ("POST", "/"));
    assert_eq!(req.headers.get("authorization"), None);
    assert_eq!(
        req.headers.get("content-type").map(String::as_str),
        Some("application/json")
    );
    let id = req.json()["id"].as_u64().unwrap();
    assert_eq!(
        req.body,
        format!(r#"{{"jsonrpc":"2.0","id":{id},"method":"getSlot"}}"#)
    );
}

#[tokio::test]
async fn case_11_get_transaction_and_get_block_send_version_1_by_default_and_keep_a_caller_value() {
    let s = Planted::start(vec![rpc_ok(Value::Null).into()]).await;
    let c = client(&s);
    c.get_transaction("sig", None).await.unwrap();
    let config =
        serde_json::from_value(json!({ "encoding": "json", "maxSupportedTransactionVersion": 0 }))
            .unwrap();
    c.get_block(5, Some(&config)).await.unwrap();
    c.get_slot(None).await.ok();
    let batch = c
        .batch(&[call("getTransaction", Some(json!(["sig2"])))])
        .await;
    assert!(
        batch.is_err(),
        "a single-object answer to a batch is an error"
    );
    let sent: Vec<Value> = s.seen().iter().map(|r| r.json()).collect();
    assert_eq!(
        sent[0]["params"],
        json!(["sig", { "maxSupportedTransactionVersion": 1 }])
    );
    assert_eq!(
        sent[1]["params"],
        json!([5, { "maxSupportedTransactionVersion": 0, "encoding": "json" }])
    );
    assert_eq!(sent[2].get("params"), None);
    assert_eq!(
        sent[3][0]["params"],
        json!(["sig2", { "maxSupportedTransactionVersion": 1 }])
    );
}

#[tokio::test]
async fn case_15_a_batch_the_door_refuses_as_a_whole_is_one_error() {
    let refused = json!([{ "jsonrpc": "2.0", "id": null, "error": { "code": -32600, "message": "batch exceeds the cardinality cap", "data": { "reason": "BATCH_TOO_LARGE", "retryable": false } } }]);
    let s = Planted::start(vec![
        Reply::json(400, refused).into(),
        echo(|req| {
            let ids: Vec<Value> = req.json().as_array().unwrap().iter().map(|c| c["id"].clone()).collect();
            let all = ids.iter().map(|id| json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32600, "message": "scan is not batchable", "data": { "reason": "SCAN_NOT_BATCHABLE", "retryable": false } } }));
            Reply::json(200, Value::Array(all.collect()))
        }),
    ])
    .await;
    let c = Carbium::new(ClientOptions {
        api_key: Some(key()),
        endpoint: s.url.clone(),
        ..Default::default()
    })
    .unwrap();
    let pair = [call("getSlot", None), call("getHealth", None)];
    let e = c.batch(&pair).await.unwrap_err();
    assert_eq!(
        (e.kind(), e.reason()),
        (ErrorKind::Request, Some("BATCH_TOO_LARGE"))
    );
    let e = c.batch(&pair).await.unwrap_err();
    assert_eq!(
        (e.kind(), e.reason()),
        (ErrorKind::Request, Some("SCAN_NOT_BATCHABLE"))
    );
    assert_eq!(s.count(), 2);
    let e = c
        .batch(&[call("getSlot", None), call("notAMethod", None)])
        .await
        .unwrap_err();
    assert_eq!(
        (e.kind(), e.code()),
        (ErrorKind::Request, Some(&Code::Number(-32601)))
    );
    let e = c.call::<Value>("notAMethod", None).await.unwrap_err();
    assert_eq!(
        (e.kind(), e.code()),
        (ErrorKind::Request, Some(&Code::Number(-32601)))
    );
    assert_eq!(s.count(), 2);
}

#[tokio::test]
async fn case_16_a_200_answer_that_is_not_json_rpc_is_an_upstream_error() {
    let s = Planted::start(vec![
        Reply::raw(200, "null").into(),
        Reply::raw(200, "<html>proxy</html>")
            .header("content-type", "text/html")
            .into(),
    ])
    .await;
    let c = client(&s);
    let e = c.get_slot(None).await.unwrap_err();
    assert_eq!(
        (e.kind(), e.request_id()),
        (ErrorKind::Upstream, Some("rid-1"))
    );
    let e = c.get_slot(None).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Upstream);
    assert!(e.message().contains("proxy"), "{e}");
}

#[tokio::test]
async fn case_17_a_network_error_keeps_its_cause_chain() {
    let c = Carbium::new(ClientOptions {
        api_key: Some(key()),
        endpoint: "http://127.0.0.1:9".into(),
        retry: None,
        ..Default::default()
    })
    .unwrap();
    let e = c.get_slot(None).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Transport);
    let cause = std::error::Error::source(&e).expect("a cause");
    assert!(
        std::error::Error::source(cause).is_some(),
        "the cause chain stops at {cause}"
    );
}

#[tokio::test]
async fn case_18_door_rules_are_refused_locally_before_any_request() {
    let s = Planted::start(vec![rpc_ok(json!(1)).into()]).await;
    let c = client(&s);
    let message = |r: carbium::Result<Vec<carbium::Result<Value>>>| {
        let e = r.unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Request);
        e.message().to_string()
    };
    assert!(message(c.batch(&[]).await).contains("1 to 100"));
    assert!(message(c.batch(&vec![call("getSlot", None); 101]).await).contains("not 101"));
    assert!(
        message(
            c.batch(&[
                call("getSlot", None),
                call("getProgramAccounts", Some(json!(["x"])))
            ])
            .await
        )
        .contains("not batchable")
    );
    let quote = json!({ "src_mint": "a", "dst_mint": "b", "amount_in": 1, "slippage_bps": 50 });
    assert!(message(c.batch(&[call("quote", Some(quote))]).await).contains("not batchable"));
    assert!(
        message(
            c.batch(&[
                call("getAsset", Some(json!({ "id": "x" }))),
                call("getSlot", None)
            ])
            .await
        )
        .contains("DAS")
    );
    let three = [
        call("getAccountInfo", Some(json!(["a"]))),
        call("getTransaction", Some(json!(["b"]))),
        call("getMultipleAccounts", Some(json!([["c"]]))),
    ];
    assert!(message(c.batch(&three).await).contains("permit"));
    let many = vec!["x".repeat(44); 2000];
    let e = c.get_multiple_accounts(&many, None).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Request);
    assert!(e.message().contains("51200"), "{e}");
    assert_eq!(s.count(), 0);
}

#[tokio::test]
async fn a_batch_over_one_compute_permit_or_two_get_block_calls_is_refused_locally_and_a_skip_preflight_send_needs_none()
 {
    let s = Planted::start(vec![echo(|req| {
        let answers: Vec<Value> = req
            .json()
            .as_array()
            .unwrap()
            .iter()
            .map(|c| json!({ "jsonrpc": "2.0", "id": c["id"], "result": null }))
            .collect();
        Reply::json(200, Value::Array(answers))
    })])
    .await;
    let c = client(&s);
    let message =
        |r: carbium::Result<Vec<carbium::Result<Value>>>| r.unwrap_err().message().to_string();
    let sim = |t: &str| call("simulateTransaction", Some(json!([t])));
    assert!(message(c.batch(&[sim("a"), sim("b")]).await).contains("compute permit"));
    assert!(
        message(
            c.batch(&[sim("a"), call("sendTransaction", Some(json!(["b"])))])
                .await
        )
        .contains("compute permit")
    );
    let blocks: Vec<JsonRpcCall> = (1..=3)
        .map(|n| call("getBlock", Some(json!([n]))))
        .collect();
    assert!(message(c.batch(&blocks).await).contains("getBlock calls, not 3"));
    assert!(
        message(
            c.batch(&[
                call("getSlot", None),
                call("getTokenLargestAccounts", Some(json!(["m"])))
            ])
            .await
        )
        .contains("not batchable")
    );
    assert_eq!(s.count(), 0);
    let ok = c
        .batch(&[
            sim("a"),
            call(
                "sendTransaction",
                Some(json!(["b", { "skipPreflight": true }])),
            ),
            call("getBlock", Some(json!([1]))),
            call("getBlock", Some(json!([2]))),
        ])
        .await
        .unwrap();
    assert!(ok.iter().all(|r| r.is_ok()));
    assert_eq!(s.count(), 1);
}

#[tokio::test]
async fn case_19_a_batch_answered_out_of_order_comes_back_in_request_order() {
    let s = Planted::start(vec![echo(|req| {
        let calls = req.json();
        Reply::json(
            200,
            json!([
                { "jsonrpc": "2.0", "id": calls[1]["id"], "error": { "code": -32602, "message": "invalid params" } },
                { "jsonrpc": "2.0", "id": calls[0]["id"], "result": 7 },
                { "jsonrpc": "2.0", "id": calls[2]["id"], "result": "ok" },
            ]),
        )
    })])
    .await;
    let r = client(&s)
        .batch(&[
            call("getSlot", None),
            call("getBalance", Some(json!(["x"]))),
            call("getHealth", None),
        ])
        .await
        .unwrap();
    assert_eq!(r[0].as_ref().unwrap(), &json!(7));
    let e = r[1].as_ref().unwrap_err();
    assert_eq!(
        (e.kind(), e.method()),
        (ErrorKind::Request, Some("getBalance"))
    );
    assert_eq!(r[2].as_ref().unwrap(), &json!("ok"));
    let sent = s.seen()[0].json();
    let methods: Vec<&str> = sent
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["method"].as_str().unwrap())
        .collect();
    assert_eq!(methods, ["getSlot", "getBalance", "getHealth"]);
    let ids: Vec<u64> = sent
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["id"].as_u64().unwrap())
        .collect();
    assert!(ids[0] < ids[1] && ids[1] < ids[2]);
}

#[tokio::test]
async fn case_20_no_key_or_secret_survives_in_an_error_or_the_client() {
    let secret = format!("whsec_{}", "Q".repeat(20));
    let leak = format!(
        "the door saw {} at https://x.test/?api-key={} and {} and {secret}; subprotocol api-key.{}",
        key(),
        key(),
        account_key(),
        "Z".repeat(12)
    );
    let mut keyed = serde_json::Map::new();
    keyed.insert(leak.clone(), json!(leak));
    let data = json!({ "reason": "MALFORMED_BODY", "retryable": false, "echo": leak, "nested": [[keyed]] });
    let s = Planted::start(vec![rpc_err(400, -32600, &leak, Some(data)).into()]).await;
    let c = client(&s);
    let e = c.get_slot(None).await.unwrap_err();
    let everywhere = [
        e.to_string(),
        format!("{e:?}"),
        e.data().unwrap().to_string(),
        format!("{c:?}"),
        format!(
            "{:?}",
            ClientOptions {
                api_key: Some(key()),
                ..Default::default()
            }
        ),
    ]
    .join("\n");
    for prefix in ["c_serv_", "c_acct_", "whsec_", "api-key=", "api-key."] {
        assert!(
            !holds(&everywhere, prefix),
            "{prefix} survives in: {everywhere}"
        );
    }
    assert!(e.message().contains("c_serv_…"), "{e}");
    assert!(format!("{c:?}").contains("c_serv_…"));
    assert_eq!(
        redact(&format!("Bearer {}", account_key())),
        "Bearer c_acct_…"
    );
    assert_eq!(
        redact("x?token=abc&b=1 é TOKEN=zz"),
        "x?token=…&b=1 é TOKEN=…"
    );
    assert_eq!(redact("c_serv_…"), "c_serv_…");
}

#[test]
fn a_key_split_by_a_character_that_does_not_show_is_cut_whole() {
    let key = ["c_serv_", "AbCdEfGhTailTailTail"].concat();
    for hidden in [
        "\0",
        "\x7f",
        "\u{ad}",
        "\u{180e}",
        "\u{200b}",
        "\u{202e}",
        "\u{2060}",
        "\u{fe0f}",
        "\u{feff}",
        "\u{e0041}",
        // and as raw JSON, Rust, Go or Python text writes one
        r"\u200b",
        r"\u0000",
        r"\udb40\udc41",
        r"\u{200b}",
        r"\0",
        r"\x00",
        r"\b",
        r"\U000e0041",
    ] {
        // in the label, right after it, and later: the part after the split went through
        for at in [3, 9, 15] {
            let text = format!("bad key {}{hidden}{}, stop", &key[..at], &key[at..]);
            assert_eq!(
                redact(&text),
                "bad key c_serv_…, stop",
                "{hidden:?} at {at}"
            );
        }
    }
    assert_eq!(
        redact(&["?api-\u{200b}key=", "a1b2c3", "\u{200b}d4&x=1"].concat()),
        "?api-key=…&x=1"
    );
    for plain in [
        "a \u{1f469}\u{200d}\u{1f4bb} here",
        r"C:\bin\u200b",
        r"ends in \",
        r"\u{12",
        r"\uénd",
    ] {
        assert_eq!(redact(plain), plain);
    }
}

#[test]
fn case_21_an_account_key_or_a_string_that_is_no_url_is_refused_at_construction() {
    let with = |api_key: String, endpoint: String| {
        Carbium::new(ClientOptions {
            api_key: Some(api_key),
            endpoint,
            ..Default::default()
        })
        .map(drop)
        .unwrap_err()
        .kind()
    };
    assert_eq!(
        with(account_key(), "https://x.test".into()),
        ErrorKind::Auth
    );
    assert_eq!(
        with(format!("{} space", key()), "https://x.test".into()),
        ErrorKind::Auth
    );
    assert_eq!(with(key(), "not a url".into()), ErrorKind::Request);
    let keyless = Carbium::new(ClientOptions {
        api_key: Some(String::new()),
        ..Default::default()
    })
    .unwrap();
    assert!(format!("{keyless:?}").contains("api_key: None"));
}

#[tokio::test]
async fn a_redirect_is_not_followed_so_the_key_never_reaches_another_host() {
    let elsewhere = Planted::start(vec![rpc_ok(json!(1)).into()]).await;
    let s = Planted::start(vec![
        Reply::raw(302, "")
            .header("location", &format!("{}/", elsewhere.url))
            .into(),
    ])
    .await;
    let e = client(&s).get_slot(None).await.unwrap_err();
    assert_eq!(
        (e.kind(), e.http_status(), s.count(), elsewhere.count()),
        (ErrorKind::Upstream, 302, 1, 0)
    );
    let tokens = carbium::CarbiumTokens::new(carbium::tokens::TokensOptions {
        base_url: s.url.clone(),
        ..Default::default()
    })
    .unwrap();
    let e = tokens.lookup("x").await.unwrap_err();
    assert_eq!(
        (e.kind(), e.http_status(), elsewhere.count()),
        (ErrorKind::Tokens, 302, 0)
    );
}

#[tokio::test]
async fn a_batch_element_error_carries_retryable_the_wait_and_the_request_id() {
    let s = Planted::start(vec![echo(|req| {
        let calls = req.json();
        Reply::json(200, json!([
            { "jsonrpc": "2.0", "id": calls[0]["id"], "result": 1 },
            { "jsonrpc": "2.0", "id": calls[1]["id"], "error": { "code": -32005, "message": "busy", "data": { "retryable": true, "retryAfterMs": 500 } } },
        ]))
        .header("retry-after", "2")
    })])
    .await;
    let r = client(&s)
        .batch(&[call("getSlot", None), call("getHealth", None)])
        .await
        .unwrap();
    let e = r[1].as_ref().unwrap_err();
    assert_eq!(
        (
            e.is_retryable(),
            e.retry_after_ms(),
            e.request_id(),
            e.method()
        ),
        (true, Some(500), Some("rid-1"), Some("getHealth"))
    );
}

/// A client that retries with no jitter, on at most `max_attempts` calls when given.
fn retrying(server: &Planted, max_attempts: Option<u32>) -> Carbium {
    client(server).with_retry(Some(RetryOptions {
        max_attempts,
        random: || 0.0,
        ..Default::default()
    }))
}

/// A batch answer, last call first: each call's `{ result }` or `{ error }` is what `f` gives for its method and params.
fn answers(f: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Step {
    echo(move |req| {
        let mut out = vec![];
        for c in req.json().as_array().unwrap().iter().rev() {
            let mut el = f(c);
            el["jsonrpc"] = json!("2.0");
            el["id"] = c["id"].clone();
            out.push(el);
        }
        Reply::json(200, Value::Array(out))
    })
}

fn history_refused() -> Value {
    json!({ "error": { "code": -32011, "message": "address history index temporarily unavailable, retry",
        "data": { "reason": "HISTORY_INDEX_UNAVAILABLE", "retryable": true } } })
}

fn das_timed_out() -> Value {
    json!({ "error": { "code": -32011, "message": "das upstream timed out" } })
}

/// The history pages refused, every other call answered with its method name.
fn history_down() -> Step {
    answers(|c| match c["method"].as_str() {
        Some("getSignaturesForAddress") => history_refused(),
        _ => json!({ "result": c["method"] }),
    })
}

fn history(address: &str) -> JsonRpcCall {
    call("getSignaturesForAddress", Some(json!([address])))
}

fn code_of(answer: &Result<Value>) -> Option<Code> {
    answer.as_ref().err().and_then(Error::code).cloned()
}

const REFUSED: Option<Code> = Some(Code::Number(-32011));

#[tokio::test]
async fn a_history_page_refused_in_a_batch_is_asked_again_alone_and_the_answers_keep_the_call_order()
 {
    let s = Planted::start(vec![
        history_down(),
        answers(|_| json!({ "result": ["page"] })),
    ])
    .await;
    let r = retrying(&s, None)
        .batch(&[
            call("getSlot", None),
            history("a"),
            call("getBlockHeight", None),
        ])
        .await
        .unwrap();
    let r: Vec<Value> = r.into_iter().map(|a| a.unwrap()).collect();
    assert_eq!(
        r,
        [json!("getSlot"), json!(["page"]), json!("getBlockHeight")]
    );
    assert_eq!(s.count(), 2);
    assert_eq!(s.seen()[1].json(), json!([s.seen()[0].json()[1]]));
    assert!(s.gap_ms(0) >= 1000, "waited {} ms", s.gap_ms(0));
}

#[tokio::test]
async fn das_calls_that_timed_out_in_a_batch_are_asked_again_without_the_answered_ones() {
    for late in [&["b"][..], &["b", "c"]] {
        let s = Planted::start(vec![
            answers(move |c| match c["params"]["id"].as_str() {
                Some(id) if late.contains(&id) => das_timed_out(),
                _ => json!({ "result": c["params"]["id"] }),
            }),
            answers(|c| json!({ "result": c["params"]["id"] })),
        ])
        .await;
        let calls = ["a", "b", "c"].map(|id| call("getAsset", Some(json!({ "id": id }))));
        let r = retrying(&s, None).batch(&calls).await.unwrap();
        let r: Vec<Value> = r.into_iter().map(|a| a.unwrap()).collect();
        assert_eq!(r, ["a", "b", "c"]);
        assert_eq!(s.count(), 2);
        let first = s.seen()[0].json();
        let due = &first.as_array().unwrap()[1..=late.len()];
        assert_eq!(s.seen()[1].json(), json!(due));
        assert!(
            (250..1000).contains(&s.gap_ms(0)),
            "waited {} ms",
            s.gap_ms(0)
        );
    }
}

async fn all_history(pages: &[JsonRpcCall], retry: bool, max: Option<u32>, requests: usize) {
    let s = Planted::start(vec![history_down()]).await;
    let c = if retry { retrying(&s, max) } else { client(&s) };
    let r = c.batch(pages).await.expect("one answer per call");
    assert_eq!(r.len(), pages.len());
    for a in &r {
        let e = a.as_ref().unwrap_err();
        assert_eq!(
            (e.reason(), e.is_retryable(), e.method()),
            (
                Some("HISTORY_INDEX_UNAVAILABLE"),
                true,
                Some("getSignaturesForAddress")
            )
        );
    }
    assert_eq!(s.count(), requests, "retry {retry}, at most {max:?}");
    for (i, least) in (0..requests - 1).zip([1000, 2000, 4000]) {
        assert!(s.gap_ms(i) >= least, "wait {i} was {} ms", s.gap_ms(i));
    }
}

#[tokio::test]
async fn each_ask_holds_only_the_calls_still_refused_waits_the_longest_hint_and_the_last_error_counts()
 {
    let s = Planted::start(vec![
        answers(|c| match c["params"][0].as_str() {
            Some("a") => {
                let mut refused = history_refused();
                refused["error"]["data"]["retryAfterMs"] = json!(1500);
                refused
            }
            Some("b") => history_refused(),
            _ => json!({ "result": c["method"] }),
        }),
        answers(|c| match c["params"][0].as_str() {
            Some("b") => history_refused(),
            _ => json!({ "result": ["page a"] }),
        }),
        answers(|_| json!({ "error": { "code": -32602, "message": "invalid params" } })),
    ])
    .await;
    let r = retrying(&s, None)
        .batch(&[call("getSlot", None), history("a"), history("b")])
        .await
        .unwrap();
    assert_eq!(r[0].as_ref().unwrap(), "getSlot");
    assert_eq!(r[1].as_ref().unwrap(), &json!(["page a"]));
    assert_eq!(code_of(&r[2]), Some(Code::Number(-32602)));
    assert!(!r[2].as_ref().unwrap_err().is_retryable());
    assert_eq!(s.count(), 3);
    let first = s.seen()[0].json();
    assert_eq!(s.seen()[1].json(), json!([first[1], first[2]]));
    assert_eq!(s.seen()[2].json(), json!([first[2]]));
    assert!(s.gap_ms(0) >= 1500, "waited {} ms", s.gap_ms(0));
}

#[tokio::test]
async fn a_batch_call_answered_with_neither_result_nor_error_is_an_error_and_a_null_result_is_not()
{
    let s = Planted::start(vec![answers(|c| match c["method"].as_str() {
        Some("getSlot") => json!({}),
        _ => json!({ "result": null }),
    })])
    .await;
    let r = retrying(&s, None)
        .batch(&[call("getSlot", None), call("getBlockHeight", None)])
        .await
        .unwrap();
    let e = r[0].as_ref().unwrap_err();
    assert_eq!(
        (e.kind(), e.method()),
        (ErrorKind::Upstream, Some("getSlot"))
    );
    assert!(e.to_string().contains("no answer for this batch element"));
    assert_eq!(r[1].as_ref().unwrap(), &Value::Null);
    assert_eq!(s.count(), 1);
}

#[tokio::test]
async fn a_batch_of_refused_history_pages_only_is_asked_4_times_then_errs_per_call() {
    let pages = [history("a"), history("b")];
    tokio::join!(
        all_history(&pages[..1], true, None, 4),
        all_history(&pages, true, None, 4),
    );
}

#[tokio::test]
async fn a_batch_of_refused_history_pages_only_obeys_the_retry_settings_and_errs_per_call() {
    let pages = [history("a"), history("b")];
    all_history(&pages[..1], false, None, 1).await;
    all_history(&pages, false, None, 1).await;
    all_history(&pages, true, Some(2), 2).await;
}

#[tokio::test]
async fn one_attempt_count_covers_a_batch_refused_first_as_a_whole_then_per_call() {
    let run = async |status, code| {
        let s = Planted::start(vec![
            rpc_err(status, code, "later", None).into(),
            history_down(),
        ])
        .await;
        let r = retrying(&s, None)
            .batch(&[call("getSlot", None), history("a")])
            .await
            .unwrap();
        assert_eq!(r[0].as_ref().unwrap(), "getSlot");
        assert_eq!((code_of(&r[1]), s.count()), (REFUSED, 4), "HTTP {status}");
    };
    tokio::join!(run(429, -32005), run(503, -32011));
}

#[tokio::test]
async fn a_failed_second_ask_of_a_batch_keeps_the_answers_already_held() {
    let run = async |what: &str, second: Step, requests: usize| {
        let s = Planted::start(vec![history_down(), second]).await;
        let r = retrying(&s, None)
            .batch(&[call("getSlot", None), history("a")])
            .await
            .expect(what);
        assert_eq!(r[0].as_ref().unwrap(), "getSlot", "{what}");
        assert_eq!((code_of(&r[1]), s.count()), (REFUSED, requests), "{what}");
    };
    // the id before the history call's is getSlot's, already answered
    let stray = echo(|req| {
        let id = req.json()[0]["id"].as_u64().unwrap() - 1;
        Reply::json(200, json!([{ "jsonrpc": "2.0", "id": id, "result": 0 }]))
    });
    tokio::join!(
        run(
            "402",
            rpc_err(402, -32002, "credits exhausted", None).into(),
            2
        ),
        run("503", rpc_err(503, -32011, "down", None).into(), 4),
        run("a single object", rpc_ok(json!(1)).into(), 2),
        run("an answer to another call", stray, 2),
        run("neither result nor error", answers(|_| json!({})), 2),
    );
}

#[tokio::test]
async fn a_batch_holding_a_send_is_sent_once_and_its_signature_comes_back_at_once() {
    let s = Planted::start(vec![history_down()]).await;
    let send = call(
        "sendTransaction",
        Some(json!(["AQ==", { "skipPreflight": true }])),
    );
    let started = std::time::Instant::now();
    let r = retrying(&s, None)
        .batch(&[history("a"), send])
        .await
        .unwrap();
    assert!(started.elapsed().as_millis() < 1000);
    assert_eq!(r[1].as_ref().unwrap(), "sendTransaction");
    assert_eq!((code_of(&r[0]), s.count()), (REFUSED, 1));
}

#[tokio::test]
async fn a_batch_call_whose_hint_is_over_the_limit_or_that_is_final_is_not_asked_again() {
    for data in [
        json!({ "reason": "HISTORY_INDEX_UNAVAILABLE", "retryable": true, "retryAfterMs": 60_000 }),
        json!({ "reason": "HISTORY_INDEX_UNAVAILABLE", "retryable": false }),
    ] {
        let s = Planted::start(vec![answers(move |c| match c["method"].as_str() {
            Some("getSlot") => json!({ "result": 1 }),
            _ => json!({ "error": { "code": -32011, "message": "", "data": data } }),
        })])
        .await;
        let r = retrying(&s, None)
            .batch(&[call("getSlot", None), history("a")])
            .await
            .unwrap();
        assert_eq!((code_of(&r[1]), s.count()), (REFUSED, 1));
    }
}

#[tokio::test]
async fn a_batch_asks_again_only_for_the_minus_32011_calls() {
    let s = Planted::start(vec![
        answers(|c| match c["method"].as_str() {
            Some("getSlot") => json!({ "error": { "code": -32005, "message": "busy" } }),
            Some("getHealth") => {
                json!({ "error": { "code": -32602, "message": "the walk read no history" } })
            }
            _ => history_refused(),
        }),
        answers(|_| json!({ "result": ["page"] })),
    ])
    .await;
    let r = retrying(&s, None)
        .batch(&[call("getSlot", None), history("a"), call("getHealth", None)])
        .await
        .unwrap();
    assert_eq!(code_of(&r[0]), Some(Code::Number(-32005)));
    assert_eq!(r[1].as_ref().unwrap(), &json!(["page"]));
    assert_eq!(code_of(&r[2]), Some(Code::Number(-32602)));
    assert_eq!(s.count(), 2);
    assert_eq!(s.seen()[1].json(), json!([s.seen()[0].json()[1]]));
}
