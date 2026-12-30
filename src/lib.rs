// The README's programs need every feature, so its doctests run with all of them on.
#![cfg_attr(
    any(not(doctest), all(feature = "stream", feature = "webhooks", feature = "ws")),
    doc = include_str!("../README.md")
)]

// The crate names itself, so code written against the public API also builds inside it (the served test).
extern crate self as carbium;

pub mod account;
pub mod dca;
mod error;
#[path = "gen.rs"]
mod generated;
mod http;
#[cfg(feature = "quotes")]
mod quotes;
#[cfg(feature = "quotes")]
mod quotes_pb;
mod retry;
#[cfg(feature = "stream")]
pub mod stream;
mod swap;
pub mod tokens;
mod transport;
#[cfg(feature = "webhooks")]
pub mod webhooks;
#[cfg(feature = "ws")]
pub mod ws;

pub use account::{CarbiumAccount, partner_questions};
pub use dca::CarbiumDca;
pub use error::{Cause, Code, Error, ErrorKind, Result, Secret, redact};
pub use generated::*;
pub use retry::{
    RetryContext, RetryOptions, RetryPlan, STANDARD, backoff_delay_ms, decide_retry, server_hint_ms,
};
pub use serde_json::{Number, Value};
pub use tokens::CarbiumTokens;
pub use transport::{
    Carbium, ClientOptions, DEFAULT_ENDPOINT, JsonRpcCall, LIMITS, Limits, VERSION,
};
#[cfg(feature = "webhooks")]
pub use webhooks::{verify_webhook, verify_webhook_signature};
#[cfg(feature = "ws")]
pub use ws::CarbiumSocket;
#[cfg(test)]
mod served_tests;
#[cfg(feature = "stream")]
pub use stream::CarbiumStream;
