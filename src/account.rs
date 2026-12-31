//! The account API at carbium.sh/v1 with an account API key: service keys, webhooks, usage and the account's records.
//! No call costs credits; 600 calls per 10 minutes per key. Never retried, because creates are not safe to repeat: a
//! 503, or a 429 with its Retry-After in retry_after_ms, comes back retryable (back off, then retry); a 429 with no retry
//! hint, such as the sign-up registration cap, does not.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use reqwest::Method;
use reqwest::header::HeaderValue;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value, json};

use crate::error::{Error, ErrorKind, Result, Secret};
use crate::http::{Call, HttpAnswer, base_url, http_json, path_and_query, segment, sensitive};
use crate::transport::{http_client, is_key};

/// A plane a service key may reach.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum KeyScope {
    Rpc,
    Ws,
    Grpc,
    Quote,
    Das,
}

/// A per-method-class ceiling on a service key. `method_class` is one of o1_cached, bounded_read, bounded_slot,
/// write_send, compute, bounded_disk, range, scan, gpa or das (the 10 DAS methods together).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MethodCap {
    pub method_class: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rps_ceiling: Option<Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServiceKey {
    pub key_id: u64,
    pub prefix: Option<String>,
    pub name: Option<String>,
    pub tier: String,
    pub scope: Vec<String>,
    /// active, suspended, revoked, disabled or a later state.
    pub status: String,
    pub per_method_caps: Vec<MethodCap>,
    pub max_connections: Option<Number>,
    pub max_inflight: Option<Number>,
    pub ip_allow: Vec<String>,
    pub created_at: Option<String>,
    pub rotated_at: Option<String>,
    pub revoked_at: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// The raw key is shown once: store it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreatedKey {
    pub key_id: u64,
    pub prefix: String,
    pub raw_key: Secret,
    pub name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RotatedKey {
    pub prefix: String,
    pub raw_key: Secret,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Webhook {
    pub webhook_id: u64,
    pub key_id: Option<u64>,
    pub name: Option<String>,
    pub url: String,
    /// active, paused or disabled.
    pub status: String,
    pub status_reason: Option<String>,
    /// all, success or failed.
    pub tx_status: String,
    pub address_count: Number,
    /// Present on a single read only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub addresses: Option<Vec<String>>,
    pub secret_hint: String,
    pub has_auth_header: bool,
    pub consecutive_failures: Number,
    pub last_success_at: Option<String>,
    pub last_failure_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// Which transactions a webhook delivers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TxStatus {
    All,
    Success,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Default)]
pub struct CreateWebhookRequest {
    /// The service key whose credits pay the deliveries.
    pub key_id: u64,
    /// https on port 443 at a public host name, at most 2048 characters.
    pub url: String,
    /// Base58 addresses to watch.
    pub addresses: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tx_status: Option<TxStatus>,
    /// Sent as the Authorization header of every delivery. At most 512 characters.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_header: Option<Secret>,
}

/// Paused or active.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WebhookState {
    Paused,
    Active,
}

#[derive(Debug, Clone, PartialEq, Serialize, Default)]
pub struct UpdateWebhookRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub addresses: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tx_status: Option<TxStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_header: Option<Secret>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<WebhookState>,
}

/// The secret is shown once: store it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreatedWebhook {
    pub webhook: Webhook,
    pub secret: Secret,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RotatedWebhookSecret {
    pub secret: Secret,
    pub secret_hint: String,
    /// Until when the previous secret still signs, about a day.
    pub previous_valid_until: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WebhookDelivery {
    pub ts: Number,
    pub event_id: String,
    pub slot: Number,
    /// delivery or test.
    pub kind: String,
    pub attempt: Number,
    /// delivered, failed, dropped or refused.
    pub outcome: String,
    pub http_status: Option<u16>,
    pub reason: String,
    pub latency_ms: Option<Number>,
    pub cursor: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WebhookTestResult {
    pub event_id: String,
    pub ts: Number,
    /// delivered, failed or refused: read this, not the HTTP status.
    pub outcome: String,
    pub http_status: Option<u16>,
    pub reason: String,
    pub latency_ms: Option<Number>,
    /// credits, rate, plan, key, secret, host or refused.
    pub refusal: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DailyUsageRow {
    pub utc_day: String,
    pub method: String,
    pub method_class: String,
    pub call_count: Number,
    pub credits_charged: Number,
    /// With group=key; None for calls made before a key was rotated or by a key since deleted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_id: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KeyUsage {
    pub key_id: u64,
    pub credits: Number,
    pub calls: Number,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KeysUsage {
    pub period_start: String,
    pub period_end: String,
    pub account_credits: Option<Number>,
    pub keys: Vec<KeyUsage>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KeyLoad {
    pub key_id: u64,
    pub rps_current: Number,
    pub class_rps: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HourlyUsageRow {
    pub hour: String,
    pub key_id: Option<u64>,
    pub method_class: String,
    pub calls: Number,
    pub credits_charged: Number,
    pub errors: Number,
    pub resp_bytes: Number,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LatencyRow {
    pub hour: String,
    pub key_id: Option<u64>,
    pub method_class: String,
    pub calls: Number,
    pub p50_ms: Option<Number>,
    pub p95_ms: Option<Number>,
    pub p99_ms: Option<Number>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Account {
    pub account_id: u64,
    pub email: Option<String>,
    pub wallet: Option<String>,
    pub status: String,
    pub created_at: String,
    pub tier: String,
    #[serde(default)]
    pub term: Value,
    #[serde(default)]
    pub payments: Value,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Account {
    /// The language of the account's emails and dashboard, for example es, as `extra` holds it. None when none is chosen.
    /// It is changed on the dashboard.
    pub fn lang(&self) -> Option<&str> {
        self.extra.get("lang")?.as_str()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Balance {
    pub granted: Number,
    pub used: Number,
    pub remaining: Number,
    /// How long the remaining credits last at the last 24 hours' use, in seconds; None with no use in 24 hours or when the
    /// use could not be read.
    pub runway_secs: Option<Number>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Invoice {
    pub period_start: Option<String>,
    pub period_end: Option<String>,
    pub granted: Number,
    pub used: Number,
    pub current: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Payment {
    pub id: u64,
    pub amount_minor: Number,
    pub currency: String,
    pub status: String,
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub module: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub months: Option<Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credits_granted: Option<Number>,
    /// True for a credits block, which has no months.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credits: Option<bool>,
    pub reference: Option<String>,
    pub paid_at: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// Every module with its plans and what the account holds, one object per module.
pub type Modules = Vec<Map<String, Value>>;

/// A crypto payment intent (USDC or USDT on Solana): a session makes one for a plan or module, an account key for credits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CryptoIntent {
    pub intent_id: u64,
    /// open, paid, held or expired.
    pub status: String,
    /// The wallet the payment goes to.
    pub recipient: String,
    pub mint: String,
    pub decimals: u64,
    /// In the mint's base units.
    pub amount: Number,
    pub amount_ui: String,
    /// The reference key the payment must carry.
    pub reference: String,
    pub expiry: String,
    pub expiry_unix: Number,
    pub months: Number,
    pub amount_minor: Number,
    pub currency: String,
    pub solana_pay_url: String,
    pub refused: Vec<Value>,
    /// A credits intent: the running plan's name and how many blocks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credits: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocks: Option<Number>,
    /// With a payer: the unsigned transaction for that wallet to sign.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// What an account key sends to buy credits on its running paid plan (POST /v1/billing/crypto-intent).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct CreditsIntentRequest {
    /// The running paid plan's name.
    pub credits: String,
    /// 1, 2 or 5 times the plan's monthly credits, at as many times its price; 1 when left out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocks: Option<u8>,
    /// The USDC or USDT mint; USDC when left out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mint: Option<String>,
    /// The wallet that will sign: with it the answer carries `tx`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payer: Option<String>,
}

/// GET /v1/usage/quote: the quote plane's calls (quote, swap, prices and health), one line per method and upstream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuoteUsage {
    pub hours_span: Number,
    pub hours_known: Number,
    /// The hours not counted yet, the current one among them.
    pub unknown: Vec<QuoteUsageGap>,
    pub lines: Vec<QuoteUsageLine>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuoteUsageGap {
    pub from: String,
    pub to: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuoteUsageLine {
    pub method: String,
    pub upstream: String,
    pub calls: Number,
    pub failed: Number,
    pub refused: Option<Number>,
    pub credits_charged: Number,
    pub p50_ms: Option<Number>,
    pub p99_ms: Option<Number>,
}

/// The answer of [`Usage::quote_detail`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct QuoteUsageDetail {
    pub hours_span: Number,
    pub hours_known: Number,
    /// The hours not counted yet, the current one among them.
    pub unknown: Vec<QuoteUsageGap>,
    /// In the service's order. Two lines can be alike: each key rotated or deleted since keeps its own.
    pub lines: Vec<QuoteUsageDetailLine>,
    /// This month's quotes against the quote plan's number.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub month: Option<QuoteUsageMonth>,
}

/// The quote and prices calls of this calendar month (UTC) of all keys together; swap calls are not counted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct QuoteUsageMonth {
    pub used: u64,
    /// The plan's number for a month; None when it has none.
    pub limit: Option<u64>,
    /// Bought quotes that are left: used after the plan's number, kept from month to month.
    pub added_left: u64,
    pub resets_at: String,
    /// The day the number begins to count; None once it does.
    pub applies_from: Option<String>,
}

/// One kind of quote, swap, prices or health call; with `group: Some("key".into())` of one day and one service key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct QuoteUsageDetailLine {
    /// The UTC day, YYYY-MM-DD; None without the group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub utc_day: Option<String>,
    /// The service key; None without the group, and for a key rotated or deleted since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_id: Option<u64>,
    pub method: String,
    pub upstream: String,
    pub calls: Number,
    /// Answered but not ok.
    pub failed: Number,
    /// Stopped at the door; None on a line where none is counted.
    pub refused: Option<Number>,
    /// Failed calls by reason, for example `lamports_short`; `temporary` is any 5xx answer. Calls from before 26 December
    /// 2026 name none, so it can sum to less than `failed`.
    #[serde(default)]
    pub failed_by: BTreeMap<String, Number>,
    /// Refused calls by reason, for example `rate`.
    #[serde(default)]
    pub refused_by: BTreeMap<String, Number>,
    pub credits_charged: Number,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resp_bytes: Option<Number>,
    pub p50_ms: Option<Number>,
    pub p99_ms: Option<Number>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountApiKey {
    pub api_key_id: u64,
    pub name: Option<String>,
    pub prefix: String,
    /// full or read.
    pub access: String,
    pub scopes: Vec<String>,
    pub ip_allow: Vec<String>,
    pub created_at: String,
    pub expires_at: Option<String>,
    pub last_used_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountApiKeyActivity {
    pub ts: Number,
    pub action: String,
    pub request_id: Option<String>,
    pub detail: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Applied {
    pub applied: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Deleted {
    pub deleted: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KeyName {
    pub name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KeyScopes {
    pub key_id: u64,
    pub scope: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KeyAllowlist {
    pub key_id: u64,
    pub ip_allow: Vec<String>,
}

/// The questions of the partner form at carbium.sh/partners, as served.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PartnerQuestions {
    pub version: u64,
    /// Asked of everybody: the request's own fields.
    pub common: Vec<PartnerField>,
    pub kinds: Vec<PartnerKind>,
}

/// One kind of partner and what is asked of it alone: the request's `details`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PartnerKind {
    pub id: String,
    pub name: String,
    pub heading: String,
    pub fields: Vec<PartnerField>,
}

/// One question; its answer goes under `id`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PartnerField {
    pub id: String,
    pub label: String,
    /// short, long, email, url (https), one (a choice), many (choices), address, addresses, date (YYYY-MM-DD), amount or
    /// a later type.
    #[serde(rename = "type")]
    pub field_type: String,
    pub required: bool,
    /// The kinds that may leave it out.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub optional_for: Vec<String>,
    /// Least characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<u64>,
    /// Most characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_items: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<PartnerWhen>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub choices: Vec<PartnerChoice>,
    /// The choice that goes with no other.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alone: Option<String>,
    /// Asked after the kind's own questions.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub last: bool,
}

/// The question is asked only while the earlier answer `field` is one of `is`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PartnerWhen {
    pub field: String,
    pub is: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PartnerChoice {
    pub id: String,
    pub label: String,
}

/// What [`Partners::request`] sends: the answers to the questions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PartnerRequest {
    /// A UUID you make: the same id sent again answers as the first time and makes no second request.
    pub id: String,
    /// The id of one of the kinds.
    pub kind: String,
    pub name: String,
    pub email: String,
    pub company: String,
    pub message: String,
    /// Required for most kinds: the question's `optional_for` names the others.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub website: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
    /// "yes" asks for a sponsored plan; the three answers below then go with it. The choices are in
    /// [`Partners::questions`] and may change.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sponsor: Option<String>,
    /// Which plan, for example "dev".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sponsor_plan: Option<String>,
    /// For how many months, as a text, for example "2".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sponsor_months: Option<String>,
    /// What you would use it for, up to 300 characters.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sponsor_use: Option<String>,
    /// The answers to the kind's own fields, by their id: a text, or a list of texts for many and addresses.
    #[serde(default)]
    pub details: Map<String, Value>,
    /// What sent it, up to 40 characters.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

impl PartnerRequest {
    /// The fields every kind needs; set the others on the result.
    pub fn new(
        id: impl Into<String>,
        kind: impl Into<String>,
        name: impl Into<String>,
        email: impl Into<String>,
        company: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            kind: kind.into(),
            name: name.into(),
            email: email.into(),
            company: company.into(),
            message: message.into(),
            website: None,
            handle: None,
            sponsor: None,
            sponsor_plan: None,
            sponsor_months: None,
            sponsor_use: None,
            details: Map::new(),
            source: None,
        }
    }
}

/// The request is stored and goes to Carbium.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PartnerAccepted {
    pub id: String,
    /// Names the request to support.
    pub reference: String,
    pub kind: String,
}

/// The limits stored on a key after set_limits (not enforced: the doors apply the account's plan caps); None is the
/// plan's own number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyLimitsSet {
    pub max_connections: Option<u32>,
    pub max_inflight: Option<u32>,
}

/// Connections and in-flight calls, 0 to 10000 each.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyLimits {
    pub max_connections: u32,
    pub max_inflight: u32,
}

/// A time range and key filter for the usage reads; daily and quote_detail take `group: Some("key".into())` too.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct UsageQuery {
    pub from: Option<String>,
    pub to: Option<String>,
    pub key_id: Option<u64>,
    pub group: Option<String>,
}

/// A page of a log: at most `limit` lines before `before` (a line's cursor or a Unix-ms time).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PageQuery {
    pub limit: Option<u32>,
    pub before: Option<String>,
}

/// Options for [`CarbiumAccount::new`].
#[derive(Clone)]
pub struct AccountOptions {
    /// An account API key, c_acct_… (made on the dashboard). Never a service key.
    pub api_key: String,
    /// Default https://carbium.sh.
    pub base_url: String,
    /// Default 30 s.
    pub timeout: Duration,
}

impl AccountOptions {
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            base_url: "https://carbium.sh".into(),
            timeout: Duration::from_secs(30),
        }
    }
}

impl fmt::Debug for AccountOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AccountOptions")
            .field("api_key", &Secret::new(self.api_key.clone()))
            .field("base_url", &self.base_url)
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// An answer of the account API as its typed shape, or as the error it says.
fn read<T: DeserializeOwned>(a: &HttpAnswer, name: &str) -> Result<T> {
    if a.status >= 400 {
        let hint = a.retry_after_ms();
        return Err(a
            .error(ErrorKind::Account, name, "error", &["message"])
            .with_retryable(a.status == 503 || a.status == 429 && hint.is_some())
            .with_retry_after(hint)
            .with_request_id(a.request_id()));
    }
    a.read(ErrorKind::Account, name)
}

/// GET /v1/partners with no key: [`Partners::questions`] for a caller without an account. `base` is
/// `https://carbium.sh`.
pub async fn partner_questions(base: &str) -> Result<PartnerQuestions> {
    let name = "partners.questions";
    let url = format!("{}/v1/partners", base_url(base)?);
    let call = Call {
        kind: ErrorKind::Account,
        name,
        timeout: Duration::from_secs(30),
    };
    read(
        &http_json(&http_client()?, Method::GET, &url, &[], None, call).await?,
        name,
    )
}

/// The account API client.
pub struct CarbiumAccount {
    base_url: String,
    key: Secret,
    bearer: HeaderValue,
    http: reqwest::Client,
    timeout: Duration,
}

impl fmt::Debug for CarbiumAccount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CarbiumAccount")
            .field("base_url", &self.base_url)
            .field("api_key", &self.key)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl CarbiumAccount {
    /// Refuses anything but an account key, and a key in the base URL.
    pub fn new(options: AccountOptions) -> Result<Self> {
        if !is_key(&options.api_key, "c_acct_") {
            return Err(Error::new(
                ErrorKind::Auth,
                "api_key must be an account API key (c_acct_…) from the dashboard; a service key (c_serv_) is for services.carbium.sh",
            ));
        }
        let bearer = sensitive(&format!("Bearer {}", options.api_key))?;
        Ok(Self {
            base_url: base_url(&options.base_url)?,
            key: Secret::new(options.api_key),
            bearer,
            http: http_client()?,
            timeout: options.timeout,
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    async fn call<T: DeserializeOwned>(
        &self,
        name: &str,
        method: Method,
        path: &str,
        body: Option<Value>,
        timeout: Option<Duration>,
    ) -> Result<T> {
        let a = http_json(
            &self.http,
            method,
            &format!("{}{path}", self.base_url),
            &[("authorization", self.bearer.clone())],
            body.as_ref(),
            Call {
                kind: ErrorKind::Account,
                name,
                timeout: timeout.unwrap_or(self.timeout),
            },
        )
        .await?;
        read(&a, name)
    }

    fn path(&self, path: &str, pairs: &[(&str, Option<String>)]) -> Result<String> {
        Ok(path_and_query(path, pairs))
    }

    /// Service keys: keys:read and keys:write.
    pub fn keys(&self) -> Keys<'_> {
        Keys(self)
    }

    /// Webhooks: webhooks:read and webhooks:write. DEV plan and above.
    pub fn webhooks(&self) -> Webhooks<'_> {
        Webhooks(self)
    }

    /// Usage: usage:read.
    pub fn usage(&self) -> Usage<'_> {
        Usage(self)
    }

    /// The account's records: account:read.
    pub fn account(&self) -> Records<'_> {
        Records(self)
    }

    /// Modules: modules:write.
    pub fn modules(&self) -> ModulesApi<'_> {
        ModulesApi(self)
    }

    /// Partner requests: any account key.
    pub fn partners(&self) -> Partners<'_> {
        Partners(self)
    }

    /// GET /v1/api-key: this account API key's own record (`self()` in the TypeScript SDK).
    pub async fn self_record(&self) -> Result<AccountApiKey> {
        self.call("self", Method::GET, "/v1/api-key", None, None)
            .await
    }

    /// GET /v1/account/api-keys/{id}/activity: this key's own activity log (another key's id answers 404).
    pub async fn activity(
        &self,
        id: u64,
        limit: Option<u32>,
        before: Option<u64>,
    ) -> Result<Vec<AccountApiKeyActivity>> {
        let path = self.path(
            &format!("/v1/account/api-keys/{id}/activity"),
            &[
                ("limit", limit.map(|v| v.to_string())),
                ("before", before.map(|v| v.to_string())),
            ],
        )?;
        self.call("activity", Method::GET, &path, None, None).await
    }
}

pub struct Keys<'a>(&'a CarbiumAccount);

impl Keys<'_> {
    /// GET /v1/keys: every key's record, never its value.
    pub async fn list(&self) -> Result<Vec<ServiceKey>> {
        self.0
            .call("keys.list", Method::GET, "/v1/keys", None, None)
            .await
    }
    /// POST /v1/keys: a new service key; raw_key is shown once.
    pub async fn create(
        &self,
        name: Option<&str>,
        scope: Option<&[KeyScope]>,
    ) -> Result<CreatedKey> {
        let mut body = Map::new();
        if let Some(n) = name {
            body.insert("name".into(), json!(n));
        }
        if let Some(s) = scope {
            body.insert("scope".into(), json!(s));
        }
        self.0
            .call(
                "keys.create",
                Method::POST,
                "/v1/keys",
                Some(Value::Object(body)),
                None,
            )
            .await
    }
    /// POST /v1/keys/{id}/rotate: a new raw key for the same record.
    pub async fn rotate(&self, id: u64) -> Result<RotatedKey> {
        self.0
            .call(
                "keys.rotate",
                Method::POST,
                &format!("/v1/keys/{id}/rotate"),
                None,
                None,
            )
            .await
    }
    /// POST /v1/keys/{id}/revoke
    pub async fn revoke(&self, id: u64) -> Result<Applied> {
        self.0
            .call(
                "keys.revoke",
                Method::POST,
                &format!("/v1/keys/{id}/revoke"),
                None,
                None,
            )
            .await
    }
    /// DELETE /v1/keys/{id}
    pub async fn delete(&self, id: u64) -> Result<Deleted> {
        self.0
            .call(
                "keys.delete",
                Method::DELETE,
                &format!("/v1/keys/{id}"),
                None,
                None,
            )
            .await
    }
    /// POST /v1/keys/{id}/name; "" clears it.
    pub async fn rename(&self, id: u64, name: &str) -> Result<KeyName> {
        self.0
            .call(
                "keys.rename",
                Method::POST,
                &format!("/v1/keys/{id}/name"),
                Some(json!({ "name": name })),
                None,
            )
            .await
    }
    /// PATCH /v1/keys/{id}/scope: at least one plane.
    pub async fn set_scope(&self, id: u64, scope: &[KeyScope]) -> Result<KeyScopes> {
        self.0
            .call(
                "keys.setScope",
                Method::PATCH,
                &format!("/v1/keys/{id}/scope"),
                Some(json!({ "scope": scope })),
                None,
            )
            .await
    }
    /// PATCH /v1/keys/{id}/caps: per-method-class ceilings; an empty list clears them.
    pub async fn set_caps(&self, id: u64, per_method_caps: &[MethodCap]) -> Result<Vec<MethodCap>> {
        self.0
            .call(
                "keys.setCaps",
                Method::PATCH,
                &format!("/v1/keys/{id}/caps"),
                Some(json!({ "per_method_caps": per_method_caps })),
                None,
            )
            .await
    }
    /// PATCH /v1/keys/{id}/allowlist: at most 16 entries.
    pub async fn set_allowlist(&self, id: u64, ip_allow: &[String]) -> Result<KeyAllowlist> {
        self.0
            .call(
                "keys.setAllowlist",
                Method::PATCH,
                &format!("/v1/keys/{id}/allowlist"),
                Some(json!({ "ip_allow": ip_allow })),
                None,
            )
            .await
    }
    /// PATCH /v1/keys/{id}/limits: connections and in-flight calls, 0 to 10000 each; stored on the key, not enforced:
    /// the doors apply the account's plan caps.
    pub async fn set_limits(&self, id: u64, limits: KeyLimits) -> Result<KeyLimitsSet> {
        self.0
            .call(
                "keys.setLimits",
                Method::PATCH,
                &format!("/v1/keys/{id}/limits"),
                Some(json!(limits)),
                None,
            )
            .await
    }
}

pub struct Webhooks<'a>(&'a CarbiumAccount);

impl Webhooks<'_> {
    /// GET /v1/webhooks
    pub async fn list(&self) -> Result<Vec<Webhook>> {
        self.0
            .call("webhooks.list", Method::GET, "/v1/webhooks", None, None)
            .await
    }
    /// GET /v1/webhooks/{id}, with its addresses.
    pub async fn get(&self, id: u64) -> Result<Webhook> {
        self.0
            .call(
                "webhooks.get",
                Method::GET,
                &format!("/v1/webhooks/{id}"),
                None,
                None,
            )
            .await
    }
    /// GET /v1/webhooks/{id}/deliveries: the log, newest first.
    pub async fn deliveries(&self, id: u64, page: &PageQuery) -> Result<Vec<WebhookDelivery>> {
        let path = self.0.path(
            &format!("/v1/webhooks/{id}/deliveries"),
            &[
                ("limit", page.limit.map(|v| v.to_string())),
                ("before", page.before.clone()),
            ],
        )?;
        self.0
            .call("webhooks.deliveries", Method::GET, &path, None, None)
            .await
    }
    /// POST /v1/webhooks: the secret is shown once.
    pub async fn create(&self, request: &CreateWebhookRequest) -> Result<CreatedWebhook> {
        let body = serde_json::to_value(request)
            .map_err(|e| Error::new(ErrorKind::Request, e.to_string()))?;
        self.0
            .call(
                "webhooks.create",
                Method::POST,
                "/v1/webhooks",
                Some(body),
                None,
            )
            .await
    }
    /// PATCH /v1/webhooks/{id}: any create field, or status paused or active.
    pub async fn update(&self, id: u64, request: &UpdateWebhookRequest) -> Result<Webhook> {
        let body = serde_json::to_value(request)
            .map_err(|e| Error::new(ErrorKind::Request, e.to_string()))?;
        self.0
            .call(
                "webhooks.update",
                Method::PATCH,
                &format!("/v1/webhooks/{id}"),
                Some(body),
                None,
            )
            .await
    }
    /// DELETE /v1/webhooks/{id}
    pub async fn delete(&self, id: u64) -> Result<Deleted> {
        self.0
            .call(
                "webhooks.delete",
                Method::DELETE,
                &format!("/v1/webhooks/{id}"),
                None,
                None,
            )
            .await
    }
    /// POST /v1/webhooks/{id}/rotate: the old secret still signs until previous_valid_until.
    pub async fn rotate_secret(&self, id: u64) -> Result<RotatedWebhookSecret> {
        self.0
            .call(
                "webhooks.rotateSecret",
                Method::POST,
                &format!("/v1/webhooks/{id}/rotate"),
                None,
                None,
            )
            .await
    }
    /// POST /v1/webhooks/{id}/test: one signed test event, tried once within 15 s. Read outcome, not the HTTP status.
    pub async fn test(&self, id: u64) -> Result<WebhookTestResult> {
        let timeout = self.0.timeout.max(Duration::from_secs(25));
        self.0
            .call(
                "webhooks.test",
                Method::POST,
                &format!("/v1/webhooks/{id}/test"),
                None,
                Some(timeout),
            )
            .await
    }
}

pub struct Usage<'a>(&'a CarbiumAccount);

impl Usage<'_> {
    fn pairs(q: &UsageQuery) -> [(&'static str, Option<String>); 4] {
        [
            ("from", q.from.clone()),
            ("to", q.to.clone()),
            ("key_id", q.key_id.map(|v| v.to_string())),
            ("group", q.group.clone()),
        ]
    }
    /// GET /v1/usage: per UTC day and method; from and to as YYYY-MM-DD, at most 90 days.
    pub async fn daily(&self, q: &UsageQuery) -> Result<Vec<DailyUsageRow>> {
        self.0
            .call(
                "usage.daily",
                Method::GET,
                &self.0.path("/v1/usage", &Self::pairs(q))?,
                None,
                None,
            )
            .await
    }
    /// GET /v1/keys/usage: this period's credits per key.
    pub async fn per_key(&self) -> Result<KeysUsage> {
        self.0
            .call("usage.perKey", Method::GET, "/v1/keys/usage", None, None)
            .await
    }
    /// GET /v1/keys/load: calls a second over 20 s, up to 6 s ago, for each live key.
    pub async fn load(&self) -> Result<Vec<KeyLoad>> {
        self.0
            .call("usage.load", Method::GET, "/v1/keys/load", None, None)
            .await
    }
    /// GET /v1/usage/hourly: RFC 3339 from and to, at most 7 days.
    pub async fn hourly(&self, q: &UsageQuery) -> Result<Vec<HourlyUsageRow>> {
        self.0
            .call(
                "usage.hourly",
                Method::GET,
                &self.0.path("/v1/usage/hourly", &Self::pairs(q))?,
                None,
                None,
            )
            .await
    }
    /// GET /v1/usage/quote: quote, swap and prices calls, one line per method and upstream; from and to as YYYY-MM-DD.
    /// `group` is not sent: [`Usage::quote_detail`] takes it.
    pub async fn quote(&self, q: &UsageQuery) -> Result<QuoteUsage> {
        self.0
            .call(
                "usage.quote",
                Method::GET,
                &self.0.path("/v1/usage/quote", &Self::pairs(q)[..3])?,
                None,
                None,
            )
            .await
    }
    /// The same with why calls failed (`failed_by`); `group: Some("key".into())` answers one line per day, service key and kind of
    /// call.
    pub async fn quote_detail(&self, q: &UsageQuery) -> Result<QuoteUsageDetail> {
        self.0
            .call(
                "usage.quoteDetail",
                Method::GET,
                &self.0.path("/v1/usage/quote", &Self::pairs(q))?,
                None,
                None,
            )
            .await
    }
    /// GET /v1/usage/latency: p50, p95 and p99 per hour and method class.
    pub async fn latency(&self, q: &UsageQuery) -> Result<Vec<LatencyRow>> {
        self.0
            .call(
                "usage.latency",
                Method::GET,
                &self.0.path("/v1/usage/latency", &Self::pairs(q))?,
                None,
                None,
            )
            .await
    }
}

pub struct Records<'a>(&'a CarbiumAccount);

impl Records<'_> {
    /// GET /v1/account
    pub async fn get(&self) -> Result<Account> {
        self.0
            .call("account.get", Method::GET, "/v1/account", None, None)
            .await
    }
    /// GET /v1/balance: credits granted, used and remaining, and how long the remaining last at the last 24 hours' use.
    pub async fn balance(&self) -> Result<Balance> {
        self.0
            .call("account.balance", Method::GET, "/v1/balance", None, None)
            .await
    }
    /// GET /v1/invoices
    pub async fn invoices(&self) -> Result<Vec<Invoice>> {
        self.0
            .call("account.invoices", Method::GET, "/v1/invoices", None, None)
            .await
    }
    /// GET /v1/payments
    pub async fn payments(&self) -> Result<Vec<Payment>> {
        self.0
            .call("account.payments", Method::GET, "/v1/payments", None, None)
            .await
    }
    /// GET /v1/modules: every module with its plans and what the account holds.
    pub async fn modules(&self) -> Result<Modules> {
        self.0
            .call("account.modules", Method::GET, "/v1/modules", None, None)
            .await
    }
    /// POST /v1/billing/crypto-intent with a full key: credits on the running paid plan, as one USDC or USDT payment to
    /// make. With `payer` the answer carries `tx`, an unsigned transaction for that wallet to sign; nothing here signs or
    /// sends it. Before signing `tx`, check it as step 3 of the crypto-intent steps at
    /// <https://carbium.sh/skill/account.md> says, with `blocks` in place of `months`: its one `TransferChecked` moves
    /// the plan's `amount_minor` from `GET /v1/plans` × `blocks` × 10,000 to the token account of Carbium's wallet as the
    /// guide prints it, never the answer's own amount or recipient. Any other body from a key is 403, and over 10 in 10 minutes 429.
    pub async fn create_crypto_intent(
        &self,
        request: &CreditsIntentRequest,
    ) -> Result<CryptoIntent> {
        self.0
            .call(
                "account.createCryptoIntent",
                Method::POST,
                "/v1/billing/crypto-intent",
                Some(json!(request)),
                None,
            )
            .await
    }
    /// GET /v1/billing/crypto-intent/{id}: the state of a crypto payment intent, made on the dashboard, by a session or
    /// with a key.
    pub async fn crypto_intent(&self, id: &str) -> Result<CryptoIntent> {
        self.0
            .call(
                "account.cryptoIntent",
                Method::GET,
                &format!("/v1/billing/crypto-intent/{}", segment(id)),
                None,
                None,
            )
            .await
    }
}

pub struct ModulesApi<'a>(&'a CarbiumAccount);

impl ModulesApi<'_> {
    /// POST /v1/modules/{module}: enables a free plan, for example `enable_free("quote", Some("free"))`.
    pub async fn enable_free(&self, module: &str, plan: Option<&str>) -> Result<Value> {
        let body = plan.map_or_else(|| json!({}), |p| json!({ "plan": p }));
        self.0
            .call(
                "modules.enableFree",
                Method::POST,
                &format!("/v1/modules/{}", segment(module)),
                Some(body),
                None,
            )
            .await
    }
}

pub struct Partners<'a>(&'a CarbiumAccount);

impl Partners<'_> {
    /// GET /v1/partners: what the partner form asks, of everybody and of each kind of partner.
    pub async fn questions(&self) -> Result<PartnerQuestions> {
        self.0
            .call(
                "partners.questions",
                Method::GET,
                "/v1/partners",
                None,
                None,
            )
            .await
    }
    /// POST /v1/partners: one request to Carbium in your name, five a day per account. A 400 names the first wrong answer:
    /// `code`, `field` and `reason` in the error's `data()`.
    pub async fn request(&self, request: &PartnerRequest) -> Result<PartnerAccepted> {
        self.0
            .call(
                "partners.request",
                Method::POST,
                "/v1/partners",
                Some(json!(request)),
                None,
            )
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_route_is_built_alone_so_a_normalised_base_url_cannot_cut_it() {
        let key = ["c_acct", "_pathtest000000000"].concat();
        let a = CarbiumAccount::new(AccountOptions {
            base_url: "https://carbium.sh:443/".into(),
            ..AccountOptions::new(key)
        })
        .unwrap();
        let path = a
            .path(
                "/v1/usage",
                &[
                    ("from", Some("2026-11-01".into())),
                    ("key_id", None),
                    ("group", Some("key".into())),
                ],
            )
            .unwrap();
        assert_eq!(path, "/v1/usage?from=2026-11-01&group=key");
        assert_eq!(a.path("/v1/keys", &[]).unwrap(), "/v1/keys");
    }
}
