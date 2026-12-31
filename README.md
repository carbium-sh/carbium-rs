# carbium

The guide in your language: [Español](https://carbium.sh/es/sdk/rust) · [日本語](https://carbium.sh/ja/sdk/rust) · [Português](https://carbium.sh/pt/sdk/rust) · [한국어](https://carbium.sh/ko/sdk/rust) · [简体中文](https://carbium.sh/zh/sdk/rust) · [Bahasa Indonesia](https://carbium.sh/id/sdk/rust) · [Deutsch](https://carbium.sh/de/sdk/rust) · [Français](https://carbium.sh/fr/sdk/rust) · [Italiano](https://carbium.sh/it/sdk/rust)

Typed async Rust client for Carbium's Solana services on [services.carbium.sh](https://carbium.sh): JSON-RPC (every
served method, DAS included), the quote plane (quote, swap, prices, health), the account API, webhook signature checks,
the DCA API on the dex, the token API, WebSocket subscriptions and Carbon Stream (Yellowstone gRPC). Built on tokio and reqwest, with addresses and signatures as strings, so the
default features pull in no Solana crate.

The crate never holds a private key, signs or sends on its own: `swap` returns one unsigned transaction for your own
wallet to sign, and `send_transaction` takes bytes you signed. Every method the crate offers is served; what the
services do not serve is not here.

```sh
cargo add carbium
cargo add tokio --features macros,rt-multi-thread
cargo add serde_json
```
Every Rust example here is a whole program: copy it into `src/main.rs`. One that needs more names its `cargo add` line.

Quotes over gRPC, Carbon Stream, WebSocket subscriptions and webhook checks are features: `cargo add carbium --features quotes,stream,ws,webhooks`.
To update: `cargo update -p carbium`; each version's notes are at https://github.com/carbium-sh/carbium-rs/releases.

## Quick start

A service key (`c_serv_…`) comes from the dashboard at carbium.sh. Without one, services.carbium.sh answers twelve
methods at 30 calls a minute per IP address: `quote`, `swap`, `prices`, `health`
and the reads `get_health`, `get_version`, `get_slot`, `get_block_height`, `get_epoch_info`, `get_latest_blockhash`,
`is_blockhash_valid` and `get_genesis_hash`. Every other call is refused with 401, which
the quick start's `Err` arm prints.

```rust,no_run
use carbium::{Carbium, ClientOptions};

#[tokio::main]
async fn main() -> Result<(), carbium::Error> {
    let client = Carbium::new(ClientOptions {
        api_key: std::env::var("CARBIUM_KEY").ok(),
        ..Default::default()
    })?;
    match client.get_latest_blockhash(None).await {
        Ok(latest) => println!(
            "blockhash {} valid until block height {} at slot {}",
            latest.value.blockhash, latest.value.last_valid_block_height, latest.context.slot
        ),
        Err(e) => {
            let code = e.code().map(ToString::to_string).unwrap_or_default();
            println!("{} {} {} {} {}", e.kind(), e.http_status(), code, e.reason().unwrap_or(""), e.message());
        }
    }
    Ok(())
}
```

## RPC, DAS and the quote plane

```rust,no_run
use carbium::{AccountInfoConfig, Carbium, ClientOptions, Encoding, GetAssetParams, GetAssetsByOwnerParams, JsonRpcCall};
use serde_json::json;

const WALLET: &str = "5tzFkiKscXHK5ZXCGbXZxdw7gTjjD1mBwuoFbhUvuAi9";
const USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

#[tokio::main]
async fn main() -> carbium::Result<()> {
    let client = Carbium::new(ClientOptions { api_key: std::env::var("CARBIUM_KEY").ok(), ..Default::default() })?;

    // Standard Solana methods and the fee extras take positional params, as on the wire.
    let balance = client.get_balance(WALLET, None).await?;
    // Build params and config structs with new(), which takes the required fields; set the optional ones after.
    let mut config = AccountInfoConfig::new();
    config.encoding = Some(Encoding::Base64);
    let accounts = client.get_multiple_accounts(&[WALLET.into(), USDC.into()], Some(&config)).await?;
    println!("{} lamports, {} accounts", balance.value, accounts.value.len());

    // DAS methods take one params struct in Helius field names.
    let asset = client.get_asset(&GetAssetParams::new(USDC)).await?;
    let mut by_owner = GetAssetsByOwnerParams::new(WALLET);
    by_owner.limit = Some(10);
    let page = client.get_assets_by_owner(&by_owner).await?;
    println!("{} and {} assets", asset.id, page.items.len());

    // Any served method by name, read as any serde type.
    let slot: u64 = client.call("getSlot", Some(json!([{ "commitment": "confirmed" }]))).await?;
    println!("slot {slot}");

    // A JSON-RPC batch of 1 to 100 calls; what cannot batch is under "Limits" below.
    for answer in client.batch(&[JsonRpcCall::new("getSlot", None), JsonRpcCall::new("getHealth", None)]).await? {
        println!("{}", answer?);
    }
    Ok(())
}
```

A result number is a `serde_json::Number`: an integer stays exact (read it with `as_u64`), a fraction stays a
fraction. Token amounts and quote-plane amounts are decimal strings. Token scans (`getTokenAccountsByOwner`,
`getTokenAccountsByDelegate`) are billed by rows, 1 credit for 20 then 1 per row, up to 9,981 credits;
`getProgramAccounts` costs 10; a `getTransactionsForAddress` walk costs 1 plus 1 per upstream call after the first, up
to 1,025 at `limit` 1000. Name a mint, keep `limit` small, and read "Scans" in https://carbium.sh/skill/rpc.md
before running one in a loop.

### Swap: quote, build, sign with your own wallet, send

With a key, the quote plane needs the account's quote module (free plan) and the quote scope on the key. With no key
it answers at the limit above.

From 1 January 2027 every quote plan has a number of quotes a month (https://carbium.sh/pricing.md). Past it, `quote`
and `prices` on the free plan answer 402 with the reason `FREE_QUOTES_SPENT` until the 1st of the next month, 00:00
UTC, or until you take a paid quote plan. On a paid plan they go on at up to 10 a second, once the quotes you added are
used too, and above that answer 429 `QUOTES_SPENT`. The account client's `usage().quote_detail` says in `month` how
many are used.

```rust,no_run
use carbium::{Carbium, ClientOptions, QuoteParams, QuoteParamsAmountIn, SwapParams};

const SOL: &str = "So11111111111111111111111111111111111111112";
const USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const WALLET: &str = "5tzFkiKscXHK5ZXCGbXZxdw7gTjjD1mBwuoFbhUvuAi9"; // your public key

#[tokio::main]
async fn main() -> carbium::Result<()> {
    let client = Carbium::new(ClientOptions { api_key: std::env::var("CARBIUM_KEY").ok(), ..Default::default() })?;
    // 0.01 SOL in lamports, 50 basis points of slippage
    let ask = QuoteParams::new(SOL, USDC, QuoteParamsAmountIn::Text("10000000".into()), 50);
    let quote = client.quote(&ask).await?;
    println!("out {} at least {}", quote.dest_amount_out, quote.min_amount_out);
    let swap = client.swap(&SwapParams::new(quote.quote_id, WALLET)).await?;
    // One unsigned v0 transaction, base64; your wallet is its only signer.
    println!("{}\nvalid until block height {}", swap.transaction, swap.last_valid_block_height);
    Ok(())
}
```

A quote also takes an account cap (the transaction loads, or the router instruction lists, at most this many) and your own integrator fee:

```rust,no_run
use carbium::{Carbium, ClientOptions, QuoteParams, QuoteParamsAmountIn, QuoteParamsIntegratorFeeBps};

const SOL: &str = "So11111111111111111111111111111111111111112";
const USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const TREASURY: &str = "5tzFkiKscXHK5ZXCGbXZxdw7gTjjD1mBwuoFbhUvuAi9"; // the wallet your fee goes to

#[tokio::main]
async fn main() -> carbium::Result<()> {
    let client = Carbium::new(ClientOptions { api_key: std::env::var("CARBIUM_KEY").ok(), ..Default::default() })?;
    let mut ask = QuoteParams::new(SOL, USDC, QuoteParamsAmountIn::Text("100000000".into()), 50);
    ask.max_accounts = Some(32);
    ask.integrator_fee_bps = Some(QuoteParamsIntegratorFeeBps::Number(25));
    ask.integrator_fee_account = Some(TREASURY.into());
    let quote = client.quote(&ask).await?;
    // dest_amount_out and min_amount_out are what the trader receives after the fee.
    println!("out {} fee {:?}", quote.dest_amount_out, quote.integrator_fee);
    Ok(())
}
```

The fee is taken in the token `integrator_fee.mint` names. A SOL fee goes to that wallet itself, a token fee to its
associated token account; when that is missing, the swap opens it and the trader pays its rent, once. A fee that cannot
be paid is skipped and the swap still lands: a small SOL fee to a wallet that holds no SOL is lost, so keep 0.001 SOL on
it.

A quote with no route under `max_accounts` answers `-32055` (`ErrorKind::Route`): change the ask, a retry gives the same
answer.

Carbium's router fee depends on the pair: 0 between USDC and USDT and when SOL or USDC buys SPDR
(`SPDRqi64yCd5seujmhHs6sdzCkkS5BqgJ4BN3arDDWA`), 0.02% between SOL and USDC and between any other two of USDC, USDT,
PYUSD, USDG, USD1 and USDS, 0.05% for every other pair. `platform_fee` in the quote names it, and is `None` when no fee
is taken: also on a very small amount, and for some Token-2022 tokens.

Name the wallet that will sign in `ask.user_pubkey`: a wallet on Carbium's fee list is quoted with no router fee
(`fee_skipped` is `Some(FeeSkipped::Waived)` and `platform_fee` is `None`) unless you ask an integrator fee.
`ask.usd = Some(true)` adds `src_amount_usd` and `dst_amount_usd`, or `usd_unavailable`.

Quote with `quote`. The old REST path `GET /cq1/quote` is no longer offered, and with it went `Carbium::cq1_quote`,
the `Cq1Quote`, `Cq1RouteLeg` and `Cq1SwapInfo` types and `REST_ROUTES`; to move off it, see
"Moving off `GET /cq1/quote`" in https://carbium.sh/skill/quote.md.

Check a swap transaction before your wallet signs it: a tampered answer can take more than the quote says. Sign only a
version 0 transaction that your wallet alone signs and pays for and that holds nothing but a compute-unit limit and price
under your cap, idempotent creates of your own token accounts, and one Carbium Router instruction
(`cqXpiki8fwAWY72xtzqPLmstzf3MZ4kjJBhRatZrWMs`), last, carrying the quote's input, a floor at least its minimum and route
legs that spend exactly their share; then simulate it on an RPC you trust and sign only if your output rises by at least
the minimum and nothing else of yours falls. The TypeScript SDK's `swapRefusals` and `swapBalanceRefusals` make both
checks and are the reference for the byte layout:
https://github.com/carbium-sh/carbium-js/blob/main/packages/sdk/src/swap-check.ts

A swap your app pays for, on any pair: `client.swap_sponsored(&SwapParams::new(quote.quote_id, user), &app)` names
your app's own wallet as payer. It covers the network fee and the rent of every account the swap leaves open and is
not paid back; the user needs no SOL beyond the SOL they sell. The answer says what that can cost the payer:
`network_fee_lamports`, `lend_lamports` (what the router borrows from it inside the swap), `payer_accounts` (each
token account it opens; that stays its owner's, the user or your integrator fee wallet) and `payer_max_lamports`, all
of it together. A user can close an account you opened and keep its rent, so limit what you pay per user. The payer
signs key 0, the user key 1, over the same bytes. This crate does not check the transaction: before either signs, run
the TypeScript SDK's two checks on it with `feePayer` and `repaid: false`, or the list under "Fee payer" in
https://carbium.sh/skill/quote.md. Two refusals of its own: `fee_payer_short`, the payer holds less than
`payer_max_lamports` and a wallet's rent minimum (fund it), or is no plain wallet; and `gasless_out_short`, the user
would keep some SOL but less than that minimum: on a swap from SOL, sell all of it or leave the minimum.

To sign a swap that only your wallet signs, after the check above: `swap.transaction` is base64 over the transaction's
bytes in bincode 1 format. This program takes the string as its argument, signs with the Solana CLI keypair file that
`WALLET` names and sends it:

```sh
cargo add solana-sdk@5 base64@0.23 bincode@1
```

```rust,ignore
use base64::{Engine, engine::general_purpose::STANDARD};
use carbium::{BinaryEncoding, Carbium, ClientOptions, SendTransactionConfig};
use solana_sdk::{signer::keypair::read_keypair_file, transaction::VersionedTransaction};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let unsigned = std::env::args().nth(1).ok_or("usage: cargo run -- <swap.transaction>")?;
    let wallet = read_keypair_file(std::env::var("WALLET")?)?; // your own wallet; the key stays in this program
    let tx: VersionedTransaction = bincode::deserialize(&STANDARD.decode(unsigned)?)?;
    let signed = VersionedTransaction::try_new(tx.message, &[&wallet])?;
    let bytes = STANDARD.encode(bincode::serialize(&signed)?);

    let client = Carbium::new(ClientOptions { api_key: std::env::var("CARBIUM_KEY").ok(), ..Default::default() })?;
    let mut send = SendTransactionConfig::new();
    send.encoding = Some(BinaryEncoding::Base64);
    send.skip_preflight = Some(true);
    println!("{}", client.send_transaction(&bytes, Some(&send)).await?);
    Ok(())
}
```

Then poll `get_signature_statuses` and resend the same bytes until the block height passes
`swap.last_valid_block_height`. The crate never retries `send_transaction`. Quote again (never re-sign the old message) when the blockhash expires or when
`swap` answers a route error that asks for a new quote (`-32095`, `-32074`, `-32081` to `-32083`, `-32096`, `-32093`).
A `-32093` at HTTP 200 is final when its `error.data.code` is `lamports_short`, `payer_absent`, `payer_not_system` or a
`token_*` code (the wallet cannot pay), and with `fee_payer` also `gasless_unsupported`, `gasless_not_to_sol` or a
`gasless_payer_*` code; `gasless_out_short` needs a larger amount or less slippage; any other code still asks for a new
quote.

## Errors and retries

Every failure is a `carbium::Error`:

| Method | Meaning |
|---|---|
| `kind()` | `Auth`, `Credits`, `RateLimit`, `Request`, `Upstream`, `Node`, `Route`, `Transport` (and `Socket`, `Stream`, `Account`, `Dca`, `Tokens`, `Webhook` for the other clients) |
| `http_status()` | the HTTP status, 0 when nothing answered |
| `code()` | the JSON-RPC code, or an HTTP API's error string |
| `reason()` | the door's `error.data.reason` |
| `is_retryable()` | whether waiting and sending the same request can change the answer |
| `retry_after_ms()` | the server's wait hint |
| `request_id()` | `x-request-id`, to quote to support |
| `data()` | `error.data` as served |

The retry policy is "One retry and backoff policy (all planes)" in https://carbium.sh/skill/account.md and applies to
every HTTP call on services.carbium.sh: wait the larger of the server's hint
(`retry-after-ms`, else `retryAfterMs` in the error's data, else `Retry-After`) and 250 ms doubling
to 4 s, plus up to 250 ms of jitter; a hint is never cut, and a hint over `max_hint_ms` (30 s by default) is not waited
for: the error comes back at once with it in `retry_after_ms()`; at most 4 attempts unless the published row says
otherwise; a 500, 502, 503 or 504 on a read is retried (a 504 once), except a 502 `response too large`, a 504 `upstream_slow` and the 503s that say
no quote service stands behind the endpoint (`quote upstream not configured`, `swap upstream not configured`, `quote
plane upstream not configured`). `sendTransaction`, 401, 402 (credits, or the free plan's quotes of the month, used up), 403, bad params
(apart from `getTransactionsForAddress`'s `-32602` "the walk read no history", which is retried unless it names a
token filter: then check the address, the commitment and the pagination token), unknown methods and every answer marked `retryable: false` are never retried. In a batch, only the calls refused with
`HISTORY_INDEX_UNAVAILABLE` or `das upstream timed out` are sent again, within the same attempt count, and none when the
batch holds a `sendTransaction`. `ClientOptions { retry: None, .. }` turns retries off, and
`RetryOptions { max_attempts, .. }` lowers the attempt count. Keys never appear in error messages, data, Debug output or
URLs: an endpoint or URL that carries a key or a token is refused, in any spelling: a key label (`c_serv_`, `c_acct_`,
`whsec_`) anywhere in it, the subprotocol form `api-key.<key>`, or a parameter whose name is or ends in `api-key`,
`api_key`, `apiKey` or `token` (such as `x-api-key` or `access_token`), in any case, also percent-encoded or split by a
tab or line break. An http:// or ws:// endpoint is refused unless its host is loopback (localhost, 127.0.0.0/8 or
[::1]), so a plain-http endpoint on a LAN host no longer works: use https or wss. The check reads the URL only: a proxy
set in the environment (`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`) is outside it, and the HTTP client sends even a
loopback request through that proxy unless `NO_PROXY` names the host. WebSocket subscriptions and Carbon Stream do not
use a proxy: they connect directly.

Every JSON-RPC call over HTTP names this package and its version in the header `solana-client` (`rust/carbium@<version>`), so that we
can count which versions are in use. It holds no key and nothing about your app.

## WebSocket subscriptions

Turn on the `ws` feature: `cargo add carbium --features ws`. A tokio runtime must be running.

```rust,no_run
use carbium::{Carbium, ClientOptions, ws::{Carrier, SocketEvent}};
use serde_json::json;

const WALLET: &str = "5tzFkiKscXHK5ZXCGbXZxdw7gTjjD1mBwuoFbhUvuAi9";

#[tokio::main]
async fn main() -> carbium::Result<()> {
    let client = Carbium::new(ClientOptions { api_key: std::env::var("CARBIUM_KEY").ok(), ..Default::default() })?;
    let (socket, mut events) = client.socket(Carrier::default())?;
    let mut sub = socket.account_subscribe(WALLET, Some(json!({ "commitment": "confirmed" })))?;
    sub.ready().await?;
    loop {
        tokio::select! {
            Some(note) = sub.next() => {
                let note = note?;
                println!("slot {} lamports {}", note.context.slot, note.value.lamports);
            }
            Some(event) = events.recv() => match event {
                SocketEvent::Reseed { gap, .. } => println!("reconnected, gap {gap}: re-read what you may have missed"),
                SocketEvent::Fatal(error) => return Err(error),
                _ => {}
            },
            else => return Ok(()),
        }
    }
}
```

All nine served subscriptions have a method (`account_subscribe`, `program_subscribe`, `logs_subscribe`,
`signature_subscribe`, `slot_subscribe`, `root_subscribe`, `slots_updates_subscribe`, `block_subscribe`,
`price_subscribe`). `price_subscribe` pushes the prices table as it changes (it needs the quote module, a quote plan
with price streams and a key with the QUOTE scope, -32001 otherwise): first the table, or the 1 to 1,000 mints you name
(`None` for all of it), with its header, then the changed rows only; about once a minute a notification carries the
header again, and after a reconnect the stream starts again with a snapshot that replaces your table. The client
follows the server's close codes: it reconnects and binds every live subscription again after 1013, 1012, 1001 and
network drops, reconnects once after 1008 `credits_exhausted`, retries a 429 handshake after its Retry-After, and stops
with `SocketEvent::Fatal` on a key refusal, except a first handshake refused because the plan term ended: the account
moves to Free within about a minute, so it waits a minute and tries once more. Nothing is replayed by the server after
a disconnect: `SocketEvent::Reseed` comes after every reconnect, with `gap: true` after `stream_gap_reseed_required`.
`signature_subscribe` fires once; after a reconnect, check `get_signature_statuses`. Dropping a `Subscription` ends
it, and ending the last one closes the connection; when the last one ended by itself (a signature's one message, a
refusal), the connection closes half a second later. The next subscribe opens it again.
`unsubscribe` returns before its frame is necessarily written, so a program that exits at once may not
have told the server; closing the socket ends its subscriptions either way.
The key travels in the `x-api-key` handshake header by default (`Carrier::Header`); `Carrier::Subprotocol` sends it in
`Sec-WebSocket-Protocol` instead, the browsers' form. It never goes in the URL.

## Carbon Stream (Yellowstone gRPC)

Turn on the `stream` feature: `cargo add carbium --features stream`. The key needs the grpc scope and a plan with streams (DEV and above).

```rust,no_run
use carbium::stream::proto::SubscribeRequestFilterSlots;
use carbium::stream::{CarbiumStream, ReconnectOptions, StreamEvent, StreamFilters, StreamOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let stream = CarbiumStream::connect(StreamOptions::new(std::env::var("CARBIUM_KEY")?)).await?;
    println!("slot {}", stream.get_slot(None).await?.slot);
    let mut filters = StreamFilters::default();
    filters.slots.insert("s".into(), SubscribeRequestFilterSlots::default());
    let mut live = stream.subscribe_with_reconnect(&filters, ReconnectOptions::default())?;
    while let Some(event) = live.next().await {
        match event {
            StreamEvent::Update(update) => println!("{:?}", update.update_oneof),
            StreamEvent::Reseed { .. } => println!("re-read over RPC what you may have missed"),
            StreamEvent::Stopped(Some(error)) => return Err(error.into()), // a refusal: fix it, do not retry
            _ => {}
        }
    }
    Ok(())
}
```

The key travels as x-token metadata, never in the URL. `subscribe_with_reconnect` sends the whole filter set in the
first message, pings every 10 s with never more than one pong outstanding, and follows the published rules: it stops on
UNAUTHENTICATED, PERMISSION_DENIED, INVALID_ARGUMENT, UNIMPLEMENTED and on RESOURCE_EXHAUSTED for exhausted credits; it
re-seeds on OUT_OF_RANGE and goes on live; any other end, and an OUT_OF_RANGE that comes again within 30 s, is retried
after the larger of the table wait (2 s, 1 s while the service is still loading, or the server's retry-after) and a
backoff from 2 s doubling to 30 s, plus up to 1 s of jitter, reset after any data. At processed commitment it resumes
from the last slot seen when the retained floor (`SubscribeReplayInfo`) still holds it; when it cannot resume (another
commitment, no slot seen yet, a floor past the last slot or one that cannot be read, or no floor at all: nothing
retained to replay) it asks you to re-seed before it goes live; a resume can replay one slot you already saw, so dedupe
on slot and signature. The seven filter kinds the service serves (accounts, slots, transactions, transactions_status,
blocks, blocks_meta, entry) are the only ones offered, and shapes it refuses are refused before any call: cuckoo
filters, `token_accounts`, `include_update_parent`, a `transactions_status` filter that names no account and no
signature (`account_exclude` alone does not count), a `transactions` filter that names neither and sets neither `vote`
nor `failed`, and `from_slot` above processed commitment. The unary calls are `get_slot`, `get_block_height`,
`get_latest_blockhash`, `is_blockhash_valid`, `get_version`, `ping` and `subscribe_replay_info`; calls on one client run
side by side. `subscribe` opens one plain
stream with no reconnect, which you can `ping`. Updates wait in a small queue (32 frames): a slow reader slows the
stream, and the service cuts a reader that takes nothing for 10 s. `close()` ends the events with `Stopped(None)`.

What the feature pulls in: the stock `yellowstone-grpc-client` 17.0.0 and `yellowstone-grpc-proto` 14.0.1, and through
them tonic 0.14 (with native TLS roots), prost and `solana-pubkey`; the message types are re-exported as
`carbium::stream::proto`. To build it needs nothing installed: the proto crate compiles its `.proto` files with a
vendored `protoc` (`protoc-bin-vendored`) at build time.

## Carbon Quotes (quote, swap, prices and health over gRPC)

Turn on the `quotes` feature: `cargo add carbium --features quotes`. One line changes, and every method, param, answer, error and retry stays as it is:

```rust,no_run
use carbium::{Carbium, ClientOptions, QuoteParams, QuoteParamsAmountIn};

const SOL: &str = "So11111111111111111111111111111111111111112";
const USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

#[tokio::main]
async fn main() -> carbium::Result<()> {
    let client = Carbium::new(ClientOptions::default())?.with_carbon_quotes()?;
    let amount = QuoteParamsAmountIn::Text("100000000".into()); // 0.1 SOL
    let quote = client.quote(&QuoteParams::new(SOL, USDC, amount, 50)).await?;
    println!("{} base units of USDC", quote.dest_amount_out);
    Ok(())
}
```

`quote`, `swap`, `prices` and `health` then go to services.carbium.sh over one long-lived gRPC connection, on port 443 like every
other call, made at the first call, with the client's key and timeout. The service also answers on port 2053:
`with_carbon_quotes_at("https://services.carbium.sh:2053")`. Every other method goes over HTTP, and so does a quote-plane call the
gRPC contract does not cover (an older param name, a null, an empty list), so the service answers it in its own words.
An answer field newer than this version's contract is not in `extra` over gRPC. A client with an `endpoint` of its own
keeps all its calls there, unless `with_carbon_quotes_at` names its gRPC endpoint. The connection uses rustls with the
platform's certificate roots under `native-tls` too, and no HTTP proxy. One that hears nothing for 30 s during a call is
pinged, and dropped when 10 s bring no answer: the retry then gets a new one.

## Webhooks

Turn on the `webhooks` feature. This example answers the deliveries with axum; put HTTPS in front of it.

```sh
cargo add carbium --features webhooks
cargo add axum
```

```rust,no_run
use axum::{Router, body::Bytes, http::{HeaderMap, StatusCode}, routing::post};
use carbium::{verify_webhook, webhooks::VerifyOptions};

// `body` is the raw body as it arrived: never check a re-encoded JSON string.
async fn delivery(headers: HeaderMap, body: Bytes) -> StatusCode {
    let secret = std::env::var("CARBIUM_WEBHOOK_SECRET").unwrap_or_default();
    match verify_webhook(&body, &headers, &secret, &VerifyOptions::default()) {
        Ok(events) => println!("{} events", events.len()),
        Err(error) => {
            println!("{error}");
            return StatusCode::BAD_REQUEST;
        }
    }
    StatusCode::OK
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
    axum::serve(listener, Router::new().route("/carbium", post(delivery))).await
}
```

Standard Webhooks: HMAC-SHA256 over `webhook-id.webhook-timestamp.body` with the secret's base64 after `whsec_`,
`v1,` entries in `webhook-signature` (two during a rotation), 300 s of clock tolerance, compared in constant time.
Header names match in any case; `headers` can be a `reqwest::header::HeaderMap`, a `HashMap`, a `BTreeMap`, or a list
of name and value pairs. A timestamp or clock that cannot be compared is refused as stale. A failure is an error of
kind `Webhook` with reason `missing_header`, `bad_timestamp`, `stale`, `bad_secret`, `no_match` or `bad_json`. Dedupe on
`webhook-id`: it stays the same across retries.

## Account API

An account API key (`c_acct_…`, made on the dashboard) runs the account by API: service keys, webhooks, usage and
records. Calls cost no credits; 600 per 10 minutes per key. Nothing here is retried: a 503, or a 429 with its
Retry-After in `retry_after_ms`, comes back retryable (back off, then retry); a 429 with no retry hint, such as the
sign-up registration cap, does not.

```rust,no_run
use carbium::{CarbiumAccount, account::{AccountOptions, CreateWebhookRequest}};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let account = CarbiumAccount::new(AccountOptions::new(std::env::var("CARBIUM_ACCOUNT_KEY")?))?;
    let keys = account.keys().list().await?;
    let request = CreateWebhookRequest {
        key_id: keys.first().ok_or("make a service key first")?.key_id,
        url: "https://hooks.example.com/carbium".into(),
        addresses: vec!["5tzFkiKscXHK5ZXCGbXZxdw7gTjjD1mBwuoFbhUvuAi9".into()],
        ..Default::default()
    };
    let created = account.webhooks().create(&request).await?;
    println!("store this, it is shown once: {}", created.secret.expose());
    let result = account.webhooks().test(created.webhook.webhook_id).await?;
    println!("{:?}", result.outcome);
    Ok(())
}
```

Groups: `keys()` (list, create, rotate, revoke, delete, rename, set_scope, set_caps, set_allowlist, set_limits),
`webhooks()` (list, get, deliveries, create, update, delete, rotate_secret, test), `usage()` (daily, per_key, load,
hourly, latency, quote, quote_detail), `account()` (get, balance, invoices, payments, modules, crypto_intent),
`modules().enable_free`, `self_record` and `activity`. `quote_detail` says why calls failed (`failed_by`), and with
`group: Some("key".into())` it answers one line per day, service key and kind of call; `key_id` is `None` for a key rotated or
deleted since. A raw key or webhook secret in an answer is a `carbium::Secret`: its Debug shows only the
prefix, and `expose()` gives the value. Payments, plan changes and making account keys stay on the dashboard.

To work with Carbium, send a request. It goes to Carbium in your name, so read it before you send it. `id` is a UUID you
make, for example with the `uuid` crate: the same `id` sent again makes no second request.
To ask for a sponsored plan, set `sponsor` to `Some("yes".into())` and answer `sponsor_plan`, `sponsor_months` and
`sponsor_use` too.

```rust,no_run
use carbium::{CarbiumAccount, account::{AccountOptions, PartnerRequest}};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let account = CarbiumAccount::new(AccountOptions::new(std::env::var("CARBIUM_ACCOUNT_KEY")?))?;
    for kind in account.partners().questions().await?.kinds {
        println!("{}: {}", kind.id, kind.name); // kind.fields are the questions that go into details
    }
    let id = std::env::args().nth(1).ok_or("usage: cargo run -- <a UUID, for example from uuidgen>")?;
    let mut request = PartnerRequest::new(id, "other", "Ada Example", "ada@example.com", "Example Labs", "We would like to show your quotes in our app.");
    request.details.insert("subject".into(), "Quotes in our app".into());
    match account.partners().request(&request).await {
        Ok(sent) => println!("sent, reference {}", sent.reference),
        Err(error) => println!("{error}: {:?}", error.data()), // a 400 names the first wrong answer: code, field and reason
    }
    Ok(())
}
```

## DCA API

```rust,no_run
use carbium::{CarbiumDca, dca::{DcaAmount, DcaFrequency, DcaInterval, DcaOpenRequest, DcaOptions}};

#[tokio::main]
async fn main() -> carbium::Result<()> {
    let dca = CarbiumDca::new(DcaOptions::default())?;
    let request = DcaOpenRequest {
        owner: "5tzFkiKscXHK5ZXCGbXZxdw7gTjjD1mBwuoFbhUvuAi9".into(), // the wallet that signs and pays
        input_mint: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".into(),
        output_mint: "So11111111111111111111111111111111111111112".into(),
        cycles: 10,
        amount: DcaAmount::PerCycle(1_000_000), // 1 USDC a day
        interval: DcaInterval::Frequency(DcaFrequency::Daily),
        max_slippage_bps: None,
        start_at: None,
        index: None,
        min_out_e6: None,
        max_price: None,
    };
    let opened = dca.open(&request).await?;
    // Unsigned: the owner's wallet signs it, then you send it yourself or relay it with dca.send.
    println!("{}", opened.build.txn_base64);
    Ok(())
}
```

Reads: `quote`, `positions`, `history`, `position`, `health`. Builders: `open`, `update`, `withdraw`, `close`. `send`
relays bytes the owner's wallet signed, once. Amounts travel as decimal strings. Server-side only: a browser page is
refused with `forbidden_origin`. Errors are kind `Dca` with the API's `err` string as `code`.

Every new DCA has a signer of its own. `build.build.signer()` names it, and the opening puts a small SOL deposit on it,
`cost["signerDeposit"]`, which pays the network fee of each buy; what is left comes back when the DCA ends.
`quote_for_cycles` counts the deposit in the quote's `cost`, with `owner` set; `quote` leaves it out. Verify the signer
before the owner signs, with `keeperOf` in the DCA guide's [check.mjs](https://carbium.io/docs/dca/check.mjs).
`open_certified` and `quote_certified` still work and do the same as `open` and `quote_for_cycles`.

## Token API

```rust,no_run
use carbium::{CarbiumTokens, tokens::{TokenSearchOptions, TokensOptions}};

const SOL: &str = "So11111111111111111111111111111111111111112";

#[tokio::main]
async fn main() -> carbium::Result<()> {
    let tokens = CarbiumTokens::new(TokensOptions::default())?;
    if let Some(sol) = tokens.lookup(SOL).await? {
        println!("{} {}", sol.symbol, tokens.image_url(SOL));
    }
    let top = tokens.search("", &TokenSearchOptions { limit: Some(20), ..Default::default() }).await?;
    let batch = tokens.batch(&[SOL.into()]).await?; // up to 500; batch.unknown is queued for enrichment
    println!("{} found, {} unknown", top.items.len(), batch.unknown.len());
    Ok(())
}
```

Keyless, 300 requests a minute per client. These four are the token API's public routes; a lookup of a mint not indexed
yet is `None`. A token's `symbol` and `name` are `''` until the mint is resolved.

## Features and what the default build pulls in

The default build is the JSON-RPC client and the account, DCA and token clients on reqwest (rustls with
the platform's certificate roots, HTTP/2, the system proxy), serde, serde_json, serde_path_to_error, thiserror and
tokio's timer. `webhooks` adds hmac, sha2 and base64; `ws` adds tokio-tungstenite and futures-util; `quotes` adds tonic, prost and base64; `stream` adds the Yellowstone gRPC client (see Carbon Stream). `native-tls` uses
the system's TLS library instead of rustls: `default-features = false, features = ["native-tls"]`. On Linux that needs
the OpenSSL headers and pkg-config to build (Debian and Ubuntu: `apt install libssl-dev pkg-config`). Carbon Stream
always uses rustls.

## How answers are read

Results are typed from the published spec, and reading them is tolerant where that costs nothing. An extra field never
fails a call: open objects keep it in `extra`. An enum value this version does not know is kept as `Other(String)`.
A field of the wrong type fails the call with an `Upstream` error whose message names the field path (for example
``at `value.blockhash` ``) and whose `data()` holds the raw answer; `call::<serde_json::Value>()` reads any answer
untyped. Generated structs and enums are `#[non_exhaustive]` so new fields and values can arrive without breaking a
build: build params and config structs with `new()`, which takes only the required fields, then set the optional ones.

## Limits the crate checks before sending

Body 51,200 bytes; batch 1 to 100 calls with at most two permit methods, one call that needs a compute permit
(`simulateTransaction`, `sendTransaction` with preflight) and two `getBlock` calls (the client refuses a batch over them
before sending it, a request error with no code; the door's own answer to one is 400 `-32600` `BATCH_PERMIT_CAP`); DAS only with DAS; scans (`getTokenLargestAccounts` among them), `getSupply`,
`getLargestAccounts`, the fee extras, `getTransactionsForAddress` and the quote plane never batch; a method the services
do not serve is refused before it is sent; token `batch` takes 1 to 500 mints.

## Working on the crate

`src/gen.rs` is generated from the spec repo's `openrpc.json`: `python3 scripts/generate.py <openrpc.json>`, then
`cargo fmt`. `src/quotes_pb.rs` and the tests' server come from `spec/quotes.proto`:
`cargo run --manifest-path scripts/gen-quotes/Cargo.toml`, then `cargo fmt`. Once per clone, point git at the hooks folder with `git config core.hooksPath hooks`: the leak check in
`scripts/leak-check.sh` then guards every upload, as it does in CI.

MIT. Issues: https://github.com/carbium-sh/carbium-rs/issues. Docs: https://carbium.sh/docs and https://carbium.sh/skill.md.
