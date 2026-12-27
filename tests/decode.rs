//! Decoding against live-shaped answers: the fields the rebuilt spec fixed, and the tolerance rules. An extra field
//! never fails, an unknown enum value is kept, and a wrong type names its field path with the raw answer in data.

mod common;

use carbium::{
    Carbium, ClientOptions, Commitment, ErrorKind, FeeSkipped, PricesParams, QuoteParams,
    QuoteParamsAmountIn, QuoteParamsIntegratorFeeBps, SwapParams, Value,
};
use common::{Planted, key, rpc_ok};
use serde_json::json;

async fn answer(result: Value) -> (Planted, Carbium) {
    let s = Planted::start(vec![rpc_ok(result).into()]).await;
    let c = Carbium::new(ClientOptions {
        api_key: Some(key()),
        endpoint: s.url.clone(),
        retry: None,
        ..Default::default()
    })
    .unwrap();
    (s, c)
}

#[tokio::test]
async fn prices_and_health_read_stale_as_a_count() {
    let prices = json!({ "solUsd": 150.5, "builtUnix": 1_763_000_000, "priced": 2, "stale": 0, "noroute": 0, "total": 2,
        "rows": [["So11111111111111111111111111111111111111112", 150.5, 1.0e9, "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"]] });
    let (_s, c) = answer(prices).await;
    let p = c.prices(&PricesParams::new()).await.unwrap();
    assert_eq!((p.stale.as_u64(), p.rows.len()), (Some(0), 1));
    let health: Value = serde_json::from_str(include_health()).unwrap();
    let (_s, c) = answer(health).await;
    let h = c.health().await.unwrap();
    assert_eq!(h.stale.as_u64(), Some(0));
}

/// A health answer as the service sends it, fields beyond the typed ones included.
fn include_health() -> &'static str {
    r#"{"ok": true, "quoteUpstream": {"ok": true}, "canBuild": true, "families": ["amm"], "poolStore": {"ok": true},
        "chainRpc": {"ok": true}, "priced": 2, "total": 2, "stale": 0, "tableAgeSecs": 3, "quote_refusal_ratio": 0.01,
        "aNewField": "kept"}"#
}

#[tokio::test]
async fn account_data_sent_as_a_bare_base58_string_reads() {
    let info = json!({ "context": { "slot": 1 }, "value": { "lamports": 1, "owner": "11111111111111111111111111111111", "data": "3Bxs4h24hBtQy9rw", "executable": false, "rentEpoch": 0, "space": 12 } });
    let (_s, c) = answer(info).await;
    let a = c.get_account_info("x", None).await.unwrap().value.unwrap();
    assert_eq!(
        serde_json::to_value(&a.data).unwrap(),
        json!("3Bxs4h24hBtQy9rw")
    );
}

#[tokio::test]
async fn an_extra_field_never_fails_and_an_unknown_enum_value_is_kept() {
    let statuses = json!({ "context": { "slot": 9, "brandNew": true }, "value": [{ "slot": 8, "confirmations": null, "err": null, "confirmationStatus": "rooted", "extra": 1 }] });
    let (_s, c) = answer(statuses).await;
    let v = c
        .get_signature_statuses(&["sig".into()], None)
        .await
        .unwrap();
    let status = v.value[0].as_ref().unwrap();
    assert_eq!(
        status.confirmation_status,
        Some(Commitment::Other("rooted".into()))
    );
}

#[tokio::test]
async fn a_wrong_type_names_its_field_path_and_keeps_the_raw_answer() {
    let raw =
        json!({ "context": { "slot": 1 }, "value": { "blockhash": 7, "lastValidBlockHeight": 2 } });
    let (_s, c) = answer(raw.clone()).await;
    let e = c.get_latest_blockhash(None).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Upstream);
    assert!(e.message().contains("at `value.blockhash`"), "{e}");
    assert_eq!(e.data(), Some(&raw));
}

#[tokio::test]
async fn a_quote_sends_the_account_cap_and_the_integrator_fee_by_their_long_names_and_types_the_fee()
 {
    const SOL: &str = "So11111111111111111111111111111111111111112";
    const USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
    const WALLET: &str = "11111111111111111111111111111111";
    let quote = json!({ "srcAmountIn": "100000000", "destAmountOut": "14250000", "minAmountOut": "14178750", "slippageBps": 50,
        "swapMode": "ExactIn", "inputMint": SOL, "outputMint": USDC, "routePlan": [], "quoteId": "q",
        "integratorFee": { "amount": "35625", "feeBps": 25, "mint": USDC, "account": WALLET } });
    let s = Planted::start(vec![rpc_ok(quote.clone()).into(), rpc_ok(quote).into()]).await;
    let c = Carbium::new(ClientOptions {
        api_key: Some(key()),
        endpoint: s.url.clone(),
        retry: None,
        ..Default::default()
    })
    .unwrap();
    let plain = QuoteParams::new(SOL, USDC, QuoteParamsAmountIn::Text("100000000".into()), 50);
    let mut ask = plain.clone();
    ask.max_accounts = Some(8);
    ask.integrator_fee_bps = Some(QuoteParamsIntegratorFeeBps::Number(25));
    ask.integrator_fee_account = Some(WALLET.into());
    let q = c.quote(&ask).await.unwrap();
    c.quote(&plain).await.unwrap();
    let base =
        json!({ "src_mint": SOL, "dst_mint": USDC, "amount_in": "100000000", "slippage_bps": 50 });
    let mut asked = base.clone();
    asked["maxAccounts"] = json!(8);
    asked["integrator_fee_bps"] = json!(25);
    asked["integrator_fee_account"] = json!(WALLET);
    let sent: Vec<Value> = s
        .seen()
        .iter()
        .map(|r| r.json()["params"].clone())
        .collect();
    assert_eq!(sent, vec![asked, base]);
    let fee = q.integrator_fee.as_ref().unwrap();
    assert_eq!(
        (
            fee.amount.as_str(),
            fee.fee_bps.as_u64(),
            fee.mint.as_str(),
            fee.account.as_str()
        ),
        ("35625", Some(25), USDC, WALLET)
    );
    assert!(
        !q.extra.contains_key("integratorFee"),
        "the fee is typed, not left in extra"
    );
}

#[tokio::test]
async fn a_quote_sends_the_signing_wallet_usd_and_xmm_and_types_fee_skipped_and_the_usd_values_and_a_swap_sends_its_fee_payer()
 {
    const SOL: &str = "So11111111111111111111111111111111111111112";
    const USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
    const WALLET: &str = "11111111111111111111111111111111";
    let quote = json!({ "srcAmountIn": "100000000", "destAmountOut": "14250000", "minAmountOut": "14178750", "slippageBps": 50,
        "swapMode": "ExactIn", "inputMint": SOL, "outputMint": USDC, "routePlan": [], "quoteId": "q",
        "feeSkipped": "waived", "srcAmountUsd": 14.25, "dstAmountUsd": null });
    let swap = json!({ "transaction": "t", "blockhash": "b", "lastValidBlockHeight": 1, "minAmountOut": "1",
        "computeUnitLimit": 1, "priorityFeeLamports": "0", "rentLamports": null, "ataCreates": 0,
        "feeSkipped": "no_sol", "feePayer": WALLET, "gaslessAdvanceLamports": "5", "gaslessReimburseLamports": "6" });
    let s = Planted::start(vec![rpc_ok(quote).into(), rpc_ok(swap).into()]).await;
    let c = Carbium::new(ClientOptions {
        api_key: Some(key()),
        endpoint: s.url.clone(),
        retry: None,
        ..Default::default()
    })
    .unwrap();
    let mut ask = QuoteParams::new(SOL, USDC, QuoteParamsAmountIn::Text("100000000".into()), 50);
    ask.user_pubkey = Some(WALLET.into());
    ask.usd = Some(true);
    ask.xmm = Some(0);
    let q = c.quote(&ask).await.unwrap();
    let mut build = SwapParams::new("q", WALLET);
    build.fee_payer = Some(WALLET.into());
    let b = c.swap(&build).await.unwrap();
    let sent: Vec<Value> = s
        .seen()
        .iter()
        .map(|r| r.json()["params"].clone())
        .collect();
    assert_eq!(
        sent,
        vec![
            json!({ "src_mint": SOL, "dst_mint": USDC, "amount_in": "100000000", "slippage_bps": 50,
                "user_pubkey": WALLET, "usd": true, "xmm": 0 }),
            json!({ "quote_id": "q", "user_pubkey": WALLET, "fee_payer": WALLET }),
        ]
    );
    assert_eq!(q.fee_skipped, Some(FeeSkipped::Waived));
    assert_eq!(
        (
            q.src_amount_usd.as_ref().and_then(|n| n.as_f64()),
            q.dst_amount_usd.is_none()
        ),
        (Some(14.25), true)
    );
    assert_eq!(
        (b.fee_skipped, b.fee_payer.as_deref()),
        (Some(FeeSkipped::NoSol), Some(WALLET))
    );
    assert!(
        !q.extra.contains_key("feeSkipped") && !b.extra.contains_key("feePayer"),
        "the new fields are typed, not left in extra"
    );
}

const PAYER: &str = "cqVSBkuQq8HkkY81uuVbSJGMvV2YJ1inQawDdGjC9P8";
const USER: &str = "HA7t8N44QvoyGyLMYH7NhgiNFeVeUsYQGhtGgMPoQmKa";

/// Two recorded answers of the exchange as the service renders them, their transactions cut: one names an account the
/// payer opens, one none. Then an answer without a payer.
fn swap_answers() -> Vec<Value> {
    [
        r#"{"transaction":"AQ==","blockhash":"Cvr8SMJ22TF5WtLCbJ9yHoJkj83gR419RxqCXRuRpU6R","lastValidBlockHeight":464358718,"minAmountOut":"296837","computeUnitLimit":193889,"priorityFeeLamports":"1939","rentLamports":"754475","ataCreates":1,"swapTag":1,"feePayer":"cqVSBkuQq8HkkY81uuVbSJGMvV2YJ1inQawDdGjC9P8","repaid":false,"networkFeeLamports":"11939","lendLamports":"754475","payerMaxLamports":"1520889","payerAccounts":[{"address":"DUwis9V8SX7rt8qUNQCNX8YNPpjD448XDkDs1Ubuo2zw","owner":"HA7t8N44QvoyGyLMYH7NhgiNFeVeUsYQGhtGgMPoQmKa","mint":"EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v","lamports":"754475"}],"feeSkipped":"waived"}"#,
        r#"{"transaction":"AQ==","blockhash":"7QRzYixq3d2Sw5XD3aHQjuqTE47JDns6FkFLBjMG9a8X","lastValidBlockHeight":464358655,"minAmountOut":"296951","computeUnitLimit":222639,"priorityFeeLamports":"2226","rentLamports":"754475","ataCreates":1,"txVersion":1,"feePayer":"cqVSBkuQq8HkkY81uuVbSJGMvV2YJ1inQawDdGjC9P8","repaid":false,"networkFeeLamports":"12226","lendLamports":"754475","payerMaxLamports":"766701","payerAccounts":[],"feeSkipped":"waived"}"#,
        r#"{"transaction":"t","blockhash":"b","lastValidBlockHeight":1,"minAmountOut":"1","computeUnitLimit":1,"priorityFeeLamports":"0","rentLamports":null,"ataCreates":0}"#,
    ]
    .map(|text| serde_json::from_str(text).unwrap())
    .to_vec()
}

async fn swapping() -> (Planted, Carbium) {
    let answers = swap_answers().into_iter().map(|a| rpc_ok(a).into());
    let s = Planted::start(answers.collect()).await;
    let c = Carbium::new(ClientOptions {
        api_key: Some(key()),
        endpoint: s.url.clone(),
        retry: None,
        ..Default::default()
    })
    .unwrap();
    (s, c)
}

#[tokio::test]
async fn swap_sponsored_sends_a_payer_that_is_not_repaid_and_reads_back_what_it_can_cost() {
    let (s, c) = swapping().await;
    let mut ask = SwapParams::new("q", USER);
    let swap = c.swap_sponsored(&ask, PAYER).await.unwrap();
    let told = |swap: &carbium::Swap| {
        serde_json::to_value((
            &swap.fee_payer,
            swap.repaid,
            &swap.network_fee_lamports,
            &swap.lend_lamports,
            &swap.payer_max_lamports,
        ))
        .unwrap()
    };
    assert_eq!(
        told(&swap),
        json!([PAYER, false, "11939", "754475", "1520889"])
    );
    let opened = &swap.payer_accounts.unwrap()[0];
    assert_eq!(
        (opened.address.as_str(), opened.owner.as_str()),
        ("DUwis9V8SX7rt8qUNQCNX8YNPpjD448XDkDs1Ubuo2zw", USER)
    );
    assert_eq!(
        (opened.mint.as_str(), opened.lamports.as_str()),
        ("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", "754475")
    );
    ask.compute_unit_price_micro_lamports = Some(10_000);
    let none_opened = c.swap_sponsored(&ask, PAYER).await.unwrap();
    assert_eq!(
        told(&none_opened),
        json!([PAYER, false, "12226", "754475", "766701"])
    );
    assert_eq!(none_opened.payer_accounts, Some(vec![]));

    // Two payers in one ask: refused here, nothing is sent.
    ask.fee_payer = Some(PAYER.into());
    let e = c.swap_sponsored(&ask, PAYER).await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Request);
    let sent: Vec<Value> = s
        .seen()
        .iter()
        .map(|r| json!([r.json()["method"], r.json()["params"]]))
        .collect();
    let payer = json!({ "key": PAYER, "repaid": false });
    assert_eq!(
        sent,
        [
            json!(["swap", { "quote_id": "q", "user_pubkey": USER, "fee_payer": payer }]),
            json!(["swap", { "quote_id": "q", "user_pubkey": USER, "compute_unit_price_micro_lamports": 10_000, "fee_payer": payer }]),
        ]
    );
}

/// Code written for swap before swap_sponsored: a payer set and read as a string, a default, the call by its path.
#[tokio::test]
async fn code_written_for_swap_before_swap_sponsored_compiles_and_reads_an_answer_without_a_payer()
{
    let (s, c) = swapping().await;
    let mut ask = SwapParams::new("q", USER);
    ask.fee_payer = Some(String::from(PAYER));
    let read: Option<&str> = ask.fee_payer.as_deref();
    assert_eq!(read, Some(PAYER));
    c.swap(&ask).await.unwrap();
    c.swap(&Default::default()).await.unwrap();
    let plain = Carbium::swap(&c, &SwapParams::new("q", USER))
        .await
        .unwrap();
    assert!(plain.repaid.is_none() && plain.payer_accounts.is_none() && plain.fee_payer.is_none());
    let sent: Vec<Value> = s
        .seen()
        .iter()
        .map(|r| r.json()["params"].clone())
        .collect();
    assert_eq!(
        sent,
        [
            json!({ "quote_id": "q", "user_pubkey": USER, "fee_payer": PAYER }),
            json!({ "quote_id": "", "user_pubkey": "" }),
            json!({ "quote_id": "q", "user_pubkey": USER }),
        ]
    );
}
