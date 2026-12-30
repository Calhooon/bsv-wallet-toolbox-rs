//! ARC (mAPI) service provider.
//!
//! Provides transaction broadcasting via ARC API:
//! - TAAL mainnet: `https://arc.taal.com`
//! - TAAL testnet: `https://arc-test.taal.com`
//! - GorillaPool: `https://arc.gorillapool.io`
//!
//! Supports BEEF format transaction broadcasting with callbacks for
//! proof delivery and double-spend notifications.

use crate::services::providers::http_client::{self, AnswerRead, Client};
use reqwest::header::{HeaderMap, HeaderValue};
use reqwest::StatusCode;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use uuid::Uuid;

use crate::services::post_answer::{ByIdAnswer, PostAnswer, Posted, Said, StatusWord, Tally};
use crate::services::providers::arcade::{
    arc_code_or_none, beef_to_ef_batch_skipping, missing_parent_hint, EfBatchEntry,
};
use crate::services::traits::{
    GetMerklePathResult, Holding, PostBeefDelivery, PostBeefResult, PostTxResultForTxid, TakenBy,
};
use crate::{Error, Result};

/// TAAL ARC mainnet URL.
pub const ARC_TAAL_MAINNET: &str = "https://arc.taal.com";

/// TAAL ARC testnet URL.
pub const ARC_TAAL_TESTNET: &str = "https://arc-test.taal.com";

/// GorillaPool ARC URL.
pub const ARC_GORILLAPOOL: &str = "https://arc.gorillapool.io";

/// Custom ARC HTTP status codes.
pub mod status_codes {
    /// Transaction not in extended format.
    pub const NOT_EXTENDED_FORMAT: u16 = 460;
    /// Fee too low.
    pub const FEE_TOO_LOW: u16 = 465;
    /// Cumulative fee validation failed.
    pub const CUMULATIVE_FEE_FAILED: u16 = 473;

    /// Whether an HTTP status from an ARC-family broadcaster (classic ARC,
    /// Arcade V2) is a DEFINITIVE rejection of the submitted transaction, as
    /// opposed to a transient fault of the service or of our access to it.
    ///
    /// Definitive (re-submitting the same bytes can never succeed):
    /// * `400` from Arcade, which answers every intake refusal with 400 and
    ///   a validator failure on a parsed transaction among them
    ///   (arcade@1ae1208 `services/api_server/handlers.go:891-896`), and
    ///   `422` unprocessable. Classic ARC's 400 is NOT read here: at
    ///   arc@e7efc5b it is a request ARC could not read, never a verdict on
    ///   a parsed transaction, and [`Arc`](super::Arc) reads it as a request fault
    ///   (`is_request_fault`);
    /// * `460..=469` — ARC's transaction-level rejections: not extended format,
    ///   unlocking scripts, inputs, malformed, outputs, fees (465), conflicts,
    ///   BEEF validation, merkle roots;
    /// * `471..=473` — frozen (policy / consensus) and cumulative-fee failures.
    ///
    /// Transient (kept for retry through `SendWaitingTask`): `401`/`403`
    /// (our credentials), `404` (route), `408`/`429` (load), `409` (ARC's
    /// generic error, ambiguous), `413` (this provider's size limit), `5xx`.
    pub fn is_rejection(code: u16) -> bool {
        matches!(code, 400 | 422 | 460..=469 | 471..=473)
    }

    /// Whether a classic ARC status is a request ARC could not read (`400`
    /// at arc@e7efc5b: `internal/api/handler/default.go:304-309, 393-401,
    /// 631-634`; `pkg/api/status.go:15, 54-57`): a fault of the poster,
    /// transient for the transaction. Arcade's 400 is not read by this
    /// (see [`is_rejection`]).
    pub fn is_request_fault(code: u16) -> bool {
        code == 400
    }

    /// ARC's `469 Merkle Roots validation failed` whose body says the
    /// provider's OWN verification timed out (`timed out` / `timeout`; e.g.
    /// GorillaPool's "couldn't verify Merkle Roots ... BEEF verification
    /// timed out" after 7 s, 2026-09-01) is a provider-side timeout, not a
    /// verdict on the transaction: transient, the loop moves on and the tx
    /// is never marked invalid. Every other 469 body is definitive, one that
    /// tells of a lock time out of its range among them.
    pub fn is_transient_beef_validation_timeout(code: u16, body: &str) -> bool {
        code == 469 && tells_of_a_timeout(body)
    }

    /// Does the body of a refusal, whichever field says it, tell of a check
    /// that timed out? Whatever code it stands under, that is the service's
    /// own fault and no word on the transaction. A time that is out of its
    /// range (`lock time out of range`) is a rule the transaction broke; a
    /// `timeout of 5000ms` is a timeout.
    pub(crate) fn tells_of_a_timeout(body: &str) -> bool {
        let lower = body.to_ascii_lowercase();
        // Another word begins there: "timeOutOf", "time output", "outside".
        let ends = |after: &str| !["of", "put", "side"].iter().any(|w| after.starts_with(w));
        let of_a_range = |after: &str| {
            let of = after.strip_prefix(" of ");
            of.is_some_and(|of| !of.starts_with(|c: char| c.is_ascii_digit()))
        };
        let after = |word| lower.split(word).skip(1);
        after("timed out").next().is_some()
            || after("timeout").any(ends)
            || after("time out").any(|after| ends(after) && !of_a_range(after))
    }
}

/// What one ARC-family status word in a 2xx body says: the ONE judgment of
/// this client, for a single submit, a `/v1/txs` batch item and an
/// ancestor's `GET /v1/tx` status alike.
///
/// The words are ARC's (arc@e7efc5b `internal/metamorph/metamorph_api/
/// metamorph_api.proto:13-28`) and Arcade's (arcade@1ae1208
/// `models/transaction.go:89-114`). REJECTED (with the reference's INVALID
/// and MALFORMED, ts-stack@edf6e03 `packages/wallet/wallet-toolbox/src/
/// services/providers/ARC.ts:48`) is a definitive rejection;
/// DOUBLE_SPEND_ATTEMPTED a double spend; any word containing ORPHAN an
/// orphan-mempool wait; MINED_IN_STALE_BLOCK a transient failure (the
/// reference's getTxData path, `ARC.ts:373-376`); every other defined word
/// is accepted; a word neither defines, or none, is an invalid answer
/// (transient), never a success. Letter case is ignored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ArcStatusVerdict {
    Accepted,
    DoubleSpend,
    Orphan,
    Rejected,
    Stale,
    Invalid,
}

impl ArcStatusVerdict {
    /// Whether ARC holds the transaction it gives this word for: a double
    /// spend it keeps contending and an orphan waiting for its parent.
    fn holding(self) -> Holding {
        match self {
            Self::Accepted | Self::DoubleSpend | Self::Orphan => Holding::Holds,
            Self::Rejected => Holding::DoesNotHold,
            Self::Stale | Self::Invalid => Holding::NotKnown,
        }
    }
}

/// Whose word an accepted ARC or Arcade status word is, for both clients.
/// `SEEN_ON_NETWORK` and `SEEN_MULTIPLE_NODES` are a node's, given once a
/// node has the transaction in its own pool; `STUMP_PROCESSING`, `MINED` and
/// `IMMUTABLE` a block's. Every other word is the broadcaster's receipt of
/// the bytes: `UNKNOWN`, `QUEUED`, `RECEIVED`, `STORED`, `PENDING_RETRY`,
/// and the words of handing it on, `ANNOUNCED_TO_NETWORK`,
/// `REQUESTED_BY_NETWORK`, `SENT_TO_NETWORK`, `ACCEPTED_BY_NETWORK`.
pub(crate) fn taken_by_word(tx_status: &str) -> TakenBy {
    match tx_status.trim().to_ascii_uppercase().as_str() {
        "SEEN_ON_NETWORK" | "SEEN_MULTIPLE_NODES" => TakenBy::Node,
        "STUMP_PROCESSING" | "MINED" | "IMMUTABLE" => TakenBy::Block,
        _ => TakenBy::Broadcaster,
    }
}

pub(crate) fn arc_status_verdict(tx_status: &str) -> ArcStatusVerdict {
    let word = tx_status.trim().to_ascii_uppercase();
    if word.contains("ORPHAN") {
        return ArcStatusVerdict::Orphan;
    }
    match word.as_str() {
        "UNKNOWN"
        | "QUEUED"
        | "RECEIVED"
        | "STORED"
        | "ANNOUNCED_TO_NETWORK"
        | "REQUESTED_BY_NETWORK"
        | "SENT_TO_NETWORK"
        | "ACCEPTED_BY_NETWORK"
        | "SEEN_ON_NETWORK"
        | "SEEN_MULTIPLE_NODES"
        | "PENDING_RETRY"
        | "STUMP_PROCESSING"
        | "MINED"
        | "IMMUTABLE" => ArcStatusVerdict::Accepted,
        "DOUBLE_SPEND_ATTEMPTED" => ArcStatusVerdict::DoubleSpend,
        "REJECTED" | "INVALID" | "MALFORMED" => ArcStatusVerdict::Rejected,
        "MINED_IN_STALE_BLOCK" => ArcStatusVerdict::Stale,
        _ => ArcStatusVerdict::Invalid,
    }
}

/// Configuration for ARC provider.
#[derive(Debug, Clone, Default)]
pub struct ArcConfig {
    /// API key/token for authentication.
    pub api_key: Option<String>,

    /// Deployment ID for request tracking.
    pub deployment_id: Option<String>,

    /// Callback URL for proof/double-spend notifications.
    pub callback_url: Option<String>,

    /// Authentication token for callback endpoint.
    pub callback_token: Option<String>,

    /// Wait-for header value (e.g., "SEEN_ON_NETWORK").
    pub wait_for: Option<String>,

    /// Additional headers to include.
    pub headers: Option<HashMap<String, String>>,

    /// Request timeout in seconds.
    pub timeout_secs: Option<u64>,
}

impl ArcConfig {
    /// Create config with API key.
    pub fn with_api_key(api_key: impl Into<String>) -> Self {
        Self {
            api_key: Some(api_key.into()),
            ..Default::default()
        }
    }

    /// Set callback URL for notifications.
    pub fn with_callback(mut self, url: impl Into<String>, token: Option<String>) -> Self {
        self.callback_url = Some(url.into());
        self.callback_token = token;
        self
    }

    /// Set deployment ID.
    pub fn with_deployment_id(mut self, id: impl Into<String>) -> Self {
        self.deployment_id = Some(id.into());
        self
    }
}

/// A post's bundle, and the transactions the post names, its subject last.
#[derive(Clone, Copy)]
struct Package<'a> {
    beef: &'a [u8],
    txids: &'a [String],
}

/// ARC service provider.
pub struct Arc {
    client: Client,
    /// The client of every submit: one request a call
    /// ([`http_client::posting_client`]).
    post_client: Client,
    name: String,
    url: String,
    /// The headers of every request, built from the config.
    headers: HeaderMap,
}

impl Arc {
    /// Create a new ARC provider.
    pub fn new(
        url: impl Into<String>,
        config: Option<ArcConfig>,
        name: Option<&str>,
    ) -> Result<Self> {
        let url = url.into();
        let config = config.unwrap_or_default();

        let timeout = config.timeout_secs.unwrap_or(30);
        let timeout = Duration::from_secs(timeout);
        let client = http_client::door_client(timeout, http_client::STATUS_ANSWER_MAX_BYTES)?;
        let post_client =
            http_client::posting_client(timeout, http_client::STATUS_ANSWER_MAX_BYTES)?;

        let name = name.unwrap_or("ARC").to_string();
        Ok(Self {
            client,
            post_client,
            url,
            headers: Self::headers_of(&name, config)?,
            name,
        })
    }

    /// This provider, its submits asking ARC to answer once a node has the
    /// transaction in its pool. A wait-for status the host configured stays
    /// where it is a node's word or a later one.
    pub(crate) fn waiting_for_a_node(&self) -> Self {
        let mut headers = self.headers.clone();
        let asked = headers.get("X-WaitFor").and_then(|v| v.to_str().ok());
        if !asked.is_some_and(|word| taken_by_word(word).is_a_nodes()) {
            headers.insert("X-WaitFor", HeaderValue::from_static("SEEN_ON_NETWORK"));
        }
        Self {
            client: self.client.clone(),
            post_client: self.post_client.clone(),
            name: self.name.clone(),
            url: self.url.clone(),
            headers,
        }
    }

    /// Create TAAL mainnet provider.
    pub fn taal_mainnet(config: Option<ArcConfig>) -> Result<Self> {
        Self::new(ARC_TAAL_MAINNET, config, Some("arcTaal"))
    }

    /// Create TAAL testnet provider.
    pub fn taal_testnet(config: Option<ArcConfig>) -> Result<Self> {
        Self::new(ARC_TAAL_TESTNET, config, Some("arcTaalTest"))
    }

    /// Create GorillaPool provider.
    pub fn gorillapool(config: Option<ArcConfig>) -> Result<Self> {
        Self::new(ARC_GORILLAPOOL, config, Some("arcGorillaPool"))
    }

    /// Get the provider name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The headers of every request, from the config. A value a header cannot
    /// carry is refused.
    fn headers_of(name: &str, config: ArcConfig) -> Result<HeaderMap> {
        let value = |field: &str, value: &str| http_client::configured_header(name, field, value);
        let json = HeaderValue::from_static("application/json");
        let deployment_id = config
            .deployment_id
            .unwrap_or_else(|| format!("rust-wallet-toolbox-{}", Uuid::new_v4()));

        let mut headers = HeaderMap::new();
        headers.insert("Content-Type", json.clone());
        headers.insert("Accept", json);
        headers.insert("XDeployment-ID", value("deployment id", &deployment_id)?);

        if let Some(key) = config.api_key.filter(|key| !key.is_empty()) {
            headers.insert("Authorization", value("API key", &format!("Bearer {key}"))?);
        }
        if let Some(url) = config.callback_url {
            headers.insert("X-CallbackUrl", value("callback URL", &url)?);
        }
        if let Some(token) = config.callback_token {
            headers.insert("X-CallbackToken", value("callback token", &token)?);
        }
        if let Some(wait_for) = config.wait_for {
            headers.insert("X-WaitFor", value("wait-for status", &wait_for)?);
        }

        http_client::add_configured_headers(&mut headers, name, config.headers.as_ref())?;
        Ok(headers)
    }

    // =========================================================================
    // Transaction Broadcasting
    // =========================================================================

    /// Post a raw transaction (can be raw, EF, or BEEF v1 format).
    ///
    /// The result is of the transaction posted, `txids`' last: a refusal or a
    /// double spend that names one the post did not is a fault of the post
    /// (`service_error`), and says nothing of the one posted. With no `txids`
    /// the transaction is read from the bytes; of a BEEF it is not, and the
    /// answer stands as it was given.
    pub async fn post_raw_tx(
        &self,
        raw_tx_hex: &str,
        txids: Option<&[String]>,
    ) -> Result<PostTxResultForTxid> {
        let sent = match txids.filter(|ids| !ids.is_empty()) {
            Some(ids) => ids.to_vec(),
            None => txid_of_hex(raw_tx_hex).into_iter().collect(),
        };
        let (result, _) = self.post_raw_tx_heard(raw_tx_hex, Some(&sent)).await?;
        Ok(match sent.last() {
            Some(txid) if refuses_another(&result, &sent) => self.service_error_result(
                txid.clone(),
                result.data.unwrap_or_default(),
                "postRawTxOfAnother",
            ),
            _ => result,
        })
    }

    /// [`Self::post_raw_tx`], and what the answer says of that transaction.
    async fn post_raw_tx_heard(
        &self,
        raw_tx_hex: &str,
        txids: Option<&[String]>,
    ) -> Result<(PostTxResultForTxid, Posted)> {
        let url = format!("{}/v1/tx", self.url);

        // Determine txid - use last provided txid or compute from raw
        let txid = if let Some(ids) = txids {
            ids.last()
                .cloned()
                .unwrap_or_else(|| compute_txid_from_hex(raw_tx_hex))
        } else {
            compute_txid_from_hex(raw_tx_hex)
        };

        let body = serde_json::json!({ "rawTx": raw_tx_hex });

        let response = self
            .post_client
            .post(&url)
            .headers(self.headers.clone())
            .timeout(Duration::from_secs(30))
            .json(&body)
            .send()
            .await;

        self.read_submit_response(response, txid, raw_tx_hex.len() / 2)
            .await
    }

    /// Post bytes ARC tells apart by their own leading bytes (a BEEF, EF or a
    /// raw transaction) as `application/octet-stream` to `/v1/tx`, the third
    /// of the content types ARC's intake reads (arc@e7efc5b
    /// `internal/api/handler/parsers.go:20-61`).
    async fn post_tx_bytes(
        &self,
        bytes: &[u8],
        txid: String,
    ) -> Result<(PostTxResultForTxid, Posted)> {
        let url = format!("{}/v1/tx", self.url);
        let mut headers = self.headers.clone();
        headers.insert(
            reqwest::header::CONTENT_TYPE,
            reqwest::header::HeaderValue::from_static("application/octet-stream"),
        );

        let response = self
            .post_client
            .post(&url)
            .headers(headers)
            .timeout(Duration::from_secs(30))
            .body(bytes.to_vec())
            .send()
            .await;

        self.read_submit_response(response, txid, bytes.len()).await
    }

    /// The answer to one `POST /v1/tx`, whatever the body's form.
    async fn read_submit_response(
        &self,
        response: std::result::Result<
            crate::services::providers::http_client::Response,
            crate::services::providers::http_client::RequestError,
        >,
        txid: String,
        bytes_sent: usize,
    ) -> Result<(PostTxResultForTxid, Posted)> {
        match response {
            Ok(resp) if resp.status().is_success() => {
                let data: ArcResponse = resp.json().await.or_door(|e| {
                    Error::ServiceError(format!("Failed to parse ARC response: {}", e))
                })?;

                tracing::debug!(
                    name = %self.name,
                    tx_status = %data.tx_status,
                    txid = %data.txid,
                    extra_info = ?data.extra_info,
                    competing_txs = ?data.competing_txs,
                    bytes_sent,
                    "ARC response"
                );

                // A refusing word here may stand on a row an earlier post
                // left: the post was accepted, and is not refused by it.
                let posted = Posted::of_word_about(&data.txid, &txid, data.said());
                Ok((self.classify_arc_response(data), posted))
            }
            Ok(resp) => {
                let code = resp.status().as_u16();
                let body = resp.text().await.unwrap_or_default();
                let posted = refused_by_http(code, &body);
                let refused = posted.answer == PostAnswer::Refused;
                let entry = self.classify_arc_http_error(txid, code, &body, refused);
                Ok((entry, posted))
            }
            Err(e) => Ok((
                self.request_failed(txid, &e.to_string(), "postRawTxCatch"),
                Posted::unanswered(e.never_left()),
            )),
        }
    }

    /// Map a 2xx ARC body (a single submit, or one item of a `/v1/txs`
    /// batch) to a per-txid result. The word decides, whatever code or text
    /// is beside it.
    fn classify_arc_response(&self, data: ArcResponse) -> PostTxResultForTxid {
        let detail = format!("{} {}", data.tx_status, data.extra_info.unwrap_or_default());
        let mut r = PostTxResultForTxid {
            txid: data.txid,
            status: "error".to_string(),
            double_spend: false,
            orphan_mempool: false,
            competing_txs: None,
            data: Some(detail),
            service_error: false,
            taken_by: TakenBy::Broadcaster,
            holding: Holding::NotKnown,
            block_hash: None,
            block_height: None,
            notes: Vec::new(),
        };
        // The word decides, never the 2xx ([`arc_status_verdict`]). EVERY
        // accepted word is a success: the earlier narrowing to
        // SEEN_ON_NETWORK/STORED/MINED reported a legitimately-accepted tx as
        // a transient service_error, which (a) tripped the full-BEEF to EF
        // fallback for 0-conf-ancestry BEEFs (EF drops the unproven parent,
        // ARC orphans the child: a phantom tx) and (b) left the tx unrecorded
        // so a CHAINED createAction saw "Insufficient funds: have 0".
        // Cross-provider federation is the re-broadcast/monitor layer's
        // responsibility, NOT this classifier.
        let verdict = arc_status_verdict(&data.tx_status);
        r.holding = verdict.holding();
        r.taken_by = taken_by_word(&data.tx_status);
        let what = match verdict {
            ArcStatusVerdict::Accepted => {
                r.status = "success".to_string();
                "postRawTxSuccess"
            }
            ArcStatusVerdict::DoubleSpend => {
                r.double_spend = true;
                r.competing_txs = data.competing_txs;
                "postRawTxDoubleSpend"
            }
            ArcStatusVerdict::Orphan => {
                r.orphan_mempool = true;
                "postRawTxOrphanMempool"
            }
            ArcStatusVerdict::Rejected => {
                // Definitive: the node refused the bytes; a 2xx says only
                // that ARC processed the request.
                r.status = crate::storage::broadcast::STATUS_REJECTED.to_string();
                "postRawTxRejected"
            }
            ArcStatusVerdict::Stale => {
                r.service_error = true;
                "postRawTxMinedInStaleBlock"
            }
            ArcStatusVerdict::Invalid => {
                r.service_error = true;
                "postRawTxInvalidStatus"
            }
        };
        r.notes.push(make_note(&self.name, what));
        r
    }

    /// Map a non-2xx ARC status and body to a per-txid result: a definitive
    /// rejection for the codes in [`status_codes::is_rejection`] other than
    /// `400`, a transient `service_error` for everything else, including
    /// ARC's `400`, a request it could not read
    /// ([`status_codes::is_request_fault`]), and a `469` whose body says the
    /// provider's own BEEF verification timed out
    /// ([`status_codes::is_transient_beef_validation_timeout`]). `refused`:
    /// the typed answer beside it is a refusal of the very post
    /// ([`PostAnswer::Refused`]); without one a rejection code is no verdict,
    /// and what ARC keeps of the transaction (nothing) is said all the same.
    fn classify_arc_http_error(
        &self,
        txid: String,
        code: u16,
        body: &str,
        refused: bool,
    ) -> PostTxResultForTxid {
        let status = StatusCode::from_u16(code)
            .map(|s| s.to_string())
            .unwrap_or_else(|_| code.to_string());

        let error_msg = match code {
            status_codes::NOT_EXTENDED_FORMAT => {
                "ARC expects transaction in extended format".to_string()
            }
            status_codes::FEE_TOO_LOW | status_codes::CUMULATIVE_FEE_FAILED => {
                format!(
                    "ARC rejected transaction: fee too low (HTTP {}) - {}",
                    code, body
                )
            }
            401 | 403 => "ARC: unauthorized".to_string(),
            c if status_codes::is_rejection(c) => {
                format!("ARC rejected transaction: HTTP {} - {}", status, body)
            }
            _ => format!("ARC error: HTTP {} - {}", status, body),
        };

        // ARC's 469 "BEEF validation failed" with a body that says the
        // verification TIMED OUT (GorillaPool, 2026-09-01: "couldn't verify
        // Merkle Roots ... BEEF verification timed out" after 7 s) is a
        // provider-side timeout, not a verdict on the transaction: the same
        // bytes are accepted by the next provider in ~0.3 s. Transient, so
        // the loop moves on and the tx is never marked invalid. Every other
        // 469 body stays a definitive rejection.
        if status_codes::is_transient_beef_validation_timeout(code, body) {
            tracing::warn!(
                name = %self.name,
                txid = %txid,
                code,
                body = %body,
                "ARC BEEF verification timed out on the provider side (469): transient, not a rejection"
            );
            return PostTxResultForTxid {
                txid,
                status: "error".to_string(),
                double_spend: false,
                orphan_mempool: false,
                competing_txs: None,
                data: Some(format!(
                    "ARC BEEF verification timed out (HTTP {}) - {}",
                    code, body
                )),
                service_error: true,
                taken_by: TakenBy::Broadcaster,
                holding: Holding::NotKnown,
                block_hash: None,
                block_height: None,
                notes: vec![make_note(&self.name, "postRawTxVerificationTimeout")],
            };
        }

        // ARC's 400 is a request it could not read: a content type, a hex
        // error, a callback option, a body its intake does not parse
        // (arc@e7efc5b `internal/api/handler/default.go:304-309, 393-401,
        // 631-634`; an AtomicBEEF is one, bsv-stack-lean #63 F2). It is a
        // fault of the poster, never a verdict on the transaction (those
        // are 460 to 475): transient, so the post is retried in the other
        // form ARC reads and the answer stays a hint that schedules a
        // re-ask, never the transaction's rejection.
        if status_codes::is_request_fault(code) {
            tracing::warn!(
                name = %self.name,
                txid = %txid,
                code,
                body = %body,
                "ARC could not read the request (400): a fault of the request, not a rejection"
            );
            return PostTxResultForTxid {
                txid,
                status: "error".to_string(),
                double_spend: false,
                orphan_mempool: false,
                competing_txs: None,
                data: Some(format!(
                    "ARC could not read the request (HTTP {}), not a verdict on the transaction - {}",
                    code, body
                )),
                service_error: true,
                taken_by: TakenBy::Broadcaster,
                holding: Holding::NotKnown,
                block_hash: None,
                block_height: None,
                notes: vec![make_note(&self.name, NOTE_REQUEST_FAULT)],
            };
        }

        // A transaction-level rejection (465 fee too low, 461 script,
        // 462 inputs, ...) is DEFINITIVE: the same bytes can never be
        // accepted, so it must not be reported as a transient
        // `service_error` that `classify_broadcast_results` turns into a
        // phantom "will retry" success. The numeric code goes in
        // `status` so the classifier (and any log) sees exactly why.
        if status_codes::is_rejection(code) {
            tracing::warn!(
                name = %self.name,
                txid = %txid,
                code,
                body = %body,
                definitive = refused,
                "ARC rejected the transaction"
            );
            let status = if refused {
                code.to_string()
            } else {
                "error".to_string()
            };
            // What ARC keeps is left open beside a 469 that speaks of a time
            // out of its range, as beside one that tells of a timeout.
            let lower = body.to_ascii_lowercase();
            let open = code == 469 && (lower.contains("timeout") || lower.contains("time out"));
            return PostTxResultForTxid {
                txid,
                status,
                double_spend: false,
                orphan_mempool: false,
                competing_txs: None,
                data: Some(error_msg),
                service_error: !refused,
                taken_by: TakenBy::Broadcaster,
                holding: if open {
                    Holding::NotKnown
                } else {
                    Holding::DoesNotHold
                },
                block_hash: None,
                block_height: None,
                notes: vec![make_note(&self.name, "postRawTxRejected")],
            };
        }

        PostTxResultForTxid {
            txid,
            status: "error".to_string(),
            double_spend: false,
            orphan_mempool: false,
            competing_txs: None,
            data: Some(error_msg),
            service_error: true,
            taken_by: TakenBy::Broadcaster,
            holding: Holding::NotKnown,
            block_hash: None,
            block_height: None,
            notes: vec![make_note(&self.name, "postRawTxError")],
        }
    }

    /// A transient result for a request that never got an HTTP answer.
    fn request_failed(&self, txid: String, error: &str, note: &str) -> PostTxResultForTxid {
        self.service_error_result(txid, format!("Request failed: {}", error), note)
    }

    /// A transient (`service_error`) result carrying `detail`.
    fn service_error_result(
        &self,
        txid: String,
        detail: String,
        note: &str,
    ) -> PostTxResultForTxid {
        PostTxResultForTxid {
            txid,
            status: "error".to_string(),
            double_spend: false,
            orphan_mempool: false,
            competing_txs: None,
            data: Some(detail),
            service_error: true,
            taken_by: TakenBy::Broadcaster,
            holding: Holding::NotKnown,
            block_hash: None,
            block_height: None,
            notes: vec![make_note(&self.name, note)],
        }
    }

    /// Submit an EF batch to `POST /v1/txs`.
    ///
    /// Request: `application/json`, an array of `{"rawTx": <ef hex>}` (the
    /// `TransactionRequest` item of ARC's `pkg/api/arc.yaml`; the same body
    /// the ts-sdk `ARC.broadcastMany` sends). Response: ARC's handler
    /// (`POSTTransactions`) answers `200` with a BARE JSON array mixing
    /// `TransactionResponse` objects (`txid`, `txStatus`, ...) and inline
    /// error objects (`status` >= 400, `title`, `detail`, `txid`); the
    /// OpenAPI wrapper `{"transactions": [...]}` is accepted too.
    ///
    /// Returns one classified result per item that names its txid; an
    /// item that names none is no transaction's entry (`unnamed`). A
    /// non-2xx answer is classified for the subject alone.
    async fn post_ef_batch(&self, entries: &[EfBatchEntry], subject: &str) -> ArcBatchPost {
        let url = format!("{}/v1/txs", self.url);
        let body: Vec<serde_json::Value> = entries
            .iter()
            .map(|e| serde_json::json!({ "rawTx": hex::encode(&e.ef) }))
            .collect();

        let response = self
            .post_client
            .post(&url)
            .headers(self.headers.clone())
            .timeout(Duration::from_secs(30))
            .json(&body)
            .send()
            .await;

        match response {
            Ok(resp) if resp.status().is_success() => {
                let code = resp.status().as_u16();
                let value: serde_json::Value = match resp.json().await {
                    Ok(v) => v,
                    Err(e) => {
                        return ArcBatchPost {
                            unnamed: Vec::new(),
                            http_code: Some(code),
                            posted: Vec::new(),
                            never_left: false,
                            items: vec![self.service_error_result(
                                subject.to_string(),
                                match e {
                                    e @ http_client::RequestError::TooLarge { .. } => e.to_string(),
                                    e => format!("Failed to parse ARC batch response: {}", e),
                                },
                                "postBeefBatchParseError",
                            )],
                        }
                    }
                };
                let items_json: Vec<serde_json::Value> = match value {
                    serde_json::Value::Array(a) => a,
                    serde_json::Value::Object(mut o) => o
                        .remove("transactions")
                        .and_then(|t| match t {
                            serde_json::Value::Array(a) => Some(a),
                            _ => None,
                        })
                        .unwrap_or_default(),
                    _ => Vec::new(),
                };

                let mut items = Vec::with_capacity(items_json.len());
                let mut unnamed = Vec::new();
                let mut posted = Vec::new();
                for item in items_json {
                    let written = item.to_string();
                    let parsed: ArcBatchItem = match serde_json::from_value(item) {
                        Ok(p) => p,
                        Err(e) => {
                            unnamed.push(self.service_error_result(
                                String::new(),
                                format!("Unparseable ARC batch item: {}", e),
                                "postBeefBatchItemError",
                            ));
                            continue;
                        }
                    };
                    // An item is a word about the txid it names; one that
                    // names none is not attributed to a posted transaction
                    // by its position.
                    let named = parsed
                        .txid
                        .clone()
                        .map(|t| t.to_ascii_lowercase())
                        .filter(|t| !t.is_empty());
                    let txid = named.clone().unwrap_or_default();
                    tracing::debug!(
                        name = %self.name,
                        txid = %txid,
                        tx_status = ?parsed.tx_status,
                        status = ?parsed.status,
                        detail = ?parsed.detail,
                        "ARC batch item"
                    );
                    // Each item is the answer about the transaction it
                    // names: its status document, or its own refusal.
                    let answer = parsed.posted(&written);
                    let refused = answer.answer == PostAnswer::Refused;
                    if let Some(txid) = &named {
                        posted.push((txid.clone(), answer));
                    }
                    let result = match parsed.tx_status.filter(|s| !s.is_empty()) {
                        Some(tx_status) => self.classify_arc_response(ArcResponse {
                            status: parsed.status,
                            txid,
                            extra_info: parsed.extra_info,
                            tx_status,
                            competing_txs: parsed.competing_txs,
                        }),
                        None => match parsed.status {
                            Some(c) if c >= 400 => {
                                let detail = parsed
                                    .detail
                                    .or(parsed.title)
                                    .or(parsed.extra_info)
                                    .unwrap_or_default();
                                self.classify_arc_http_error(txid, c, &detail, refused)
                            }
                            _ => self.service_error_result(
                                txid,
                                "ARC batch item carried neither txStatus nor an error status"
                                    .to_string(),
                                "postBeefBatchItemError",
                            ),
                        },
                    };
                    if named.is_some() {
                        items.push(result);
                    } else {
                        unnamed.push(result);
                    }
                }
                ArcBatchPost {
                    http_code: Some(code),
                    posted,
                    never_left: false,
                    items,
                    unnamed,
                }
            }
            Ok(resp) => {
                let code = resp.status().as_u16();
                let body = resp.text().await.unwrap_or_default();
                // It carried several transactions: a refusal of the subject
                // only where it names it.
                let named = refusal_names(&body, subject);
                let answer = if named {
                    refused_by_http(code, &body)
                } else {
                    Posted::default()
                };
                let refused = answer.answer == PostAnswer::Refused;
                ArcBatchPost {
                    http_code: Some(code),
                    posted: vec![(subject.to_string(), answer)],
                    never_left: false,
                    items: vec![self.classify_arc_http_error(
                        subject.to_string(),
                        code,
                        &body,
                        refused,
                    )],
                    unnamed: Vec::new(),
                }
            }
            Err(e) => ArcBatchPost {
                unnamed: Vec::new(),
                http_code: None,
                posted: Vec::new(),
                never_left: e.never_left(),
                items: vec![self.request_failed(
                    subject.to_string(),
                    &e.to_string(),
                    "postBeefBatchCatch",
                )],
            },
        }
    }

    /// Post BEEF transaction.
    ///
    /// The BEEF is posted as written, V1 or V2: no version is converted
    /// (the pinned ARC, e7efc5b, parses both; bsv-stack-lean #64 and #65).
    /// An AtomicBEEF's BRC-95 prefix is stripped and the plain BEEF goes as
    /// bytes ([`Arc::post_beef_seen`] says when a reduced send goes instead).
    ///
    /// The full package every time (no seen set); see [`Arc::post_beef_seen`]
    /// for the reduced send a broadcast memory enables.
    pub async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<PostBeefResult> {
        self.post_beef_seen(beef, txids, &HashSet::new())
            .await
            .map(|(result, _)| result)
    }

    /// Broadcast a BEEF, sending this ARC only what it has not already seen.
    ///
    /// `seen` is the provider's seen set (txids it accepted or reported
    /// itself, or that are mined) from a
    /// [`BroadcastMemory`](crate::services::BroadcastMemory). For a subject
    /// with unproven ancestors ([`reduced_send_plan`]):
    ///
    /// | unproven ancestors in `seen` | what is sent                                  |
    /// |------------------------------|-----------------------------------------------|
    /// | none                         | the full BEEF (`/v1/tx`), exactly as before   |
    /// | all                          | the subject alone as EF (`/v1/tx`)            |
    /// | some                         | EF batch: unseen ancestors + subject (`/v1/txs`) |
    ///
    /// A reduced send that is refused for what reads as a missing parent (an
    /// orphan-mempool verdict, a 4xx whose text matches
    /// [`missing_parent_hint`], an ancestor rejected inside the batch, or a
    /// batch endpoint this ARC does not serve), or that ARC could not read
    /// (a 400, [`status_codes::is_request_fault`]), is retried ONCE with the
    /// full BEEF, and the fallback is logged. The full BEEF is the plain
    /// BEEF as bytes, re-posted once as JSON hex when ARC cannot read the
    /// bytes either (`post_full_beef`). An EF child is never sent to a
    /// provider whose seen set does not cover its unproven parents.
    ///
    /// Logs the ARC round trip at info (the time a caller waits on
    /// `createAction` is mostly this) with the bytes actually sent and
    /// whether the send was reduced.
    pub async fn post_beef_seen(
        &self,
        beef: &[u8],
        txids: &[String],
        seen: &HashSet<String>,
    ) -> Result<(PostBeefResult, PostBeefDelivery)> {
        let started = std::time::Instant::now();
        let mut delivery = PostBeefDelivery::default();
        let result = self.post_beef_inner(beef, txids, seen, &mut delivery).await;
        let outcome = match &result {
            Ok(r) => r.status.clone(),
            Err(_) => "error".to_string(),
        };
        tracing::info!(
            name = %self.name,
            subject = %txids.last().cloned().unwrap_or_default(),
            beef_bytes = beef.len(),
            bytes = delivery.bytes_sent,
            reduced = delivery.reduced,
            fallback_full = delivery.fallback_full,
            txs = txids.len(),
            http_ms = started.elapsed().as_millis(),
            outcome = %outcome,
            "ARC submit timing"
        );
        result.map(|r| (r, delivery))
    }

    async fn post_beef_inner(
        &self,
        beef: &[u8],
        txids: &[String],
        seen: &HashSet<String>,
        delivery: &mut PostBeefDelivery,
    ) -> Result<PostBeefResult> {
        let mut result = PostBeefResult {
            answers: Default::default(),
            name: self.name.clone(),
            status: "success".to_string(),
            txid_results: Vec::new(),
            error: None,
            notes: Vec::new(),
        };
        let subject = txids.last().cloned().unwrap_or_default();
        let package = Package { beef, txids };
        // What each try answered of each transaction it carried, and the
        // unproven ones of the bundle, which a try can leave out. Where the
        // bundle does not parse, its bytes go as they are and may carry any
        // transaction the post names.
        let mut tally = Tally::of_package(txids, txids.to_vec());
        let mut unproven: Vec<String> = Vec::new();

        // Strategy: use EF (Extended Format) when all BEEF ancestors are proven
        // (have merkle proofs), which avoids ARC BEEF parsing bugs. But when the
        // BEEF contains unproven ancestors (e.g., internalized txs not yet on-chain,
        // or deep unconfirmed chains), send the full BEEF so ARC can process the
        // entire ancestor chain. EF only embeds direct parent data — it cannot
        // convey multi-level unproven ancestry. The one exception is the
        // seen-set rule below (`reduced_send_plan`).
        let (post_result, accepted_on_success) = {
            use bsv_rs::transaction::Beef;
            match Beef::from_binary(beef) {
                Ok(beef_parsed) => {
                    // Extract the new (unproven) transaction data upfront so we
                    // don't hold borrows across await points.
                    let new_tx_cloned = beef_parsed
                        .txs()
                        .iter()
                        .rev()
                        .find(|btx| btx.bump_index().is_none() && !btx.is_txid_only())
                        .and_then(|btx| btx.tx().cloned());
                    let new_txid = new_tx_cloned.as_ref().map(|tx| tx.id());

                    let unproven_ancestors: Vec<String> = beef_parsed
                        .txs()
                        .iter()
                        .filter(|btx| {
                            btx.bump_index().is_none()
                                && !btx.is_txid_only()
                                && Some(btx.txid().to_string()) != new_txid
                        })
                        .map(|btx| btx.txid().to_string())
                        .collect();

                    unproven.clone_from(&unproven_ancestors);
                    unproven.extend(new_txid.clone());
                    tally = Tally::of_package(
                        txids,
                        beef_parsed
                            .txs()
                            .iter()
                            .filter(|btx| !btx.is_txid_only())
                            .map(|btx| btx.txid().to_string())
                            .filter(|txid| {
                                unproven.contains(txid)
                                    || txids.iter().any(|t| t.eq_ignore_ascii_case(txid))
                            })
                            .collect(),
                    );

                    // ANY unproven ancestor ⇒ full BEEF (no cap) unless this ARC has
                    // already seen the ancestors. Full BEEF is the ONLY correct path
                    // for unconfirmed ancestry a provider does not know — it carries
                    // the whole 0-conf chain so ARC can validate it. (There is no
                    // valid EF fallback for an unproven parent: EF inlines only a
                    // parent's output, not the parent tx, so ARC would orphan the
                    // child. A pathologically huge BEEF that ARC rejects fails the
                    // same way under EF, so the cap only ever hurt.)
                    if unproven_ancestors.is_empty() {
                        // All ancestors are proven — safe to use EF.
                        // EF embeds parent UTXO data inline for script validation.
                        match new_tx_cloned {
                            Some(mut new_tx) => {
                                let mut hydrated = true;
                                for input in new_tx.inputs_mut() {
                                    if let Ok(parent_txid) = input.get_source_txid() {
                                        if let Some(parent_btx) = beef_parsed.find_txid(parent_txid)
                                        {
                                            if let Some(parent_tx) = parent_btx.tx() {
                                                input.source_transaction =
                                                    Some(Box::new(parent_tx.clone()));
                                                continue;
                                            }
                                        }
                                    }
                                    hydrated = false;
                                    break;
                                }

                                if hydrated {
                                    match new_tx.to_hex_ef() {
                                        Ok(ef_hex) => {
                                            tracing::debug!(
                                                name = %self.name,
                                                ef_len = ef_hex.len(),
                                                num_inputs = new_tx.inputs().len(),
                                                "Posting as EF (all ancestors proven)"
                                            );
                                            result
                                                .notes
                                                .push(make_note(&self.name, "postBeefAsEF"));
                                            delivery.bytes_sent += ef_hex.len() / 2;
                                            let (r, posted) = self
                                                .post_raw_tx_heard(&ef_hex, Some(txids))
                                                .await?;
                                            tally.hear_of_another(&posted);
                                            // The EF carries the one unproven
                                            // transaction alone; the answer is
                                            // read for the subject.
                                            if let Some(txid) = &new_txid {
                                                let posted = if *txid == subject {
                                                    posted.clone()
                                                } else {
                                                    posted.of_a_member()
                                                };
                                                let unread = is_request_fault_result(&r);
                                                tally.hear(txid, posted, unread);
                                            }
                                            if is_request_fault_result(&r) {
                                                // ARC could not read the EF:
                                                // the plain BEEF, its other form.
                                                tracing::warn!(name = %self.name, "ARC could not read the EF (400); posting the full BEEF");
                                                result
                                                    .notes
                                                    .push(make_note(&self.name, "postBeefFull"));
                                                (
                                                    self.post_full_beef(
                                                        package, delivery, &mut tally,
                                                    )
                                                    .await?,
                                                    vec![subject.clone()],
                                                )
                                            } else {
                                                (r, vec![subject.clone()])
                                            }
                                        }
                                        Err(e) => {
                                            tracing::warn!(name = %self.name, error = %e, "EF serialization failed — falling back to BEEF");
                                            (
                                                self.post_full_beef(package, delivery, &mut tally)
                                                    .await?,
                                                vec![subject.clone()],
                                            )
                                        }
                                    }
                                } else {
                                    tracing::warn!(name = %self.name, "Hydration failed — falling back to BEEF");
                                    (
                                        self.post_full_beef(package, delivery, &mut tally).await?,
                                        vec![subject.clone()],
                                    )
                                }
                            }
                            None => (
                                self.post_full_beef(package, delivery, &mut tally).await?,
                                vec![subject.clone()],
                            ),
                        }
                    } else {
                        match reduced_send_plan(&unproven_ancestors, seen) {
                            SendPlan::Full => {
                                tracing::debug!(
                                    name = %self.name,
                                    unproven_ancestors = unproven_ancestors.len(),
                                    total_txs = beef_parsed.txs().len(),
                                    "BEEF has unproven ancestors none of which this ARC has seen — trying full BEEF first"
                                );
                                result.notes.push(make_note(&self.name, "postBeefFull"));
                                // Full BEEF carries the entire unconfirmed ancestry, so ARC can
                                // validate the whole 0-conf chain. NEVER downgrade to EF here: EF
                                // inlines only a direct parent's *output* and cannot convey an
                                // unproven *parent transaction*, so for any 0-conf ancestor ARC
                                // would orphan/reject the child — the phantom-tx bug. A transient
                                // full-BEEF failure classifies upstream as ServiceError/OrphanMempool
                                // and is retried as full BEEF by the SendWaiting task; a real
                                // rejection (double-spend / invalid) classifies permanently. This
                                // matches @bsv/wallet-toolbox, which always posts full BEEF and never
                                // EF-downgrades.
                                //
                                // The ONE exception is the seen-set rule (0.3.56, the other two
                                // arms of this match): an EF child may go to a provider whose
                                // BroadcastMemory seen set covers EVERY unproven parent (this
                                // ARC accepted or reported them itself, or they are mined), and
                                // an EF batch may carry the still-unseen ancestors with it in
                                // dependency order. Never an EF child to a provider whose seen
                                // set does not cover its unproven parents; and a reduced send
                                // that is refused for what reads as a missing parent is retried
                                // once with this full BEEF (`post_reduced`).
                                //
                                // On success ARC has every unproven transaction of the package:
                                // its handler (`getTxDataFromHex`) appends each RawTx-format
                                // ancestor of a BEEF to the submitted set, not just the subject.
                                let mut accepted = vec![subject.clone()];
                                accepted.extend(unproven_ancestors.iter().cloned());
                                (
                                    self.post_full_beef(package, delivery, &mut tally).await?,
                                    accepted,
                                )
                            }
                            SendPlan::EfSubject | SendPlan::EfBatch { .. } => {
                                self.post_reduced(
                                    package,
                                    seen,
                                    &unproven_ancestors,
                                    &mut result.notes,
                                    delivery,
                                    &mut tally,
                                )
                                .await?
                            }
                        }
                    }
                }
                Err(_) => {
                    // Can't parse BEEF: send its bytes, the AtomicBEEF prefix
                    // stripped when it carries one (`post_full_beef`).
                    (
                        self.post_full_beef(package, delivery, &mut tally).await?,
                        vec![subject.clone()],
                    )
                }
            }
        };

        result.answers = tally.finish(unproven.iter().chain(txids));

        // The refusal of a transaction the post did not name is none of those
        // it did, each of which has its own status read below; nor is a
        // double spend of one.
        if !txids.is_empty() && refuses_another(&post_result, txids) {
            result.status = "error".to_string();
        } else {
            result.status = post_result.status.clone();
            result.txid_results.push(post_result.clone());
        }
        if post_result.is_success() {
            delivery.accepted_txids = accepted_on_success
                .into_iter()
                .filter(|t| !t.is_empty())
                .collect();
        }

        // The submit answered for one txid: every other posted txid has
        // its own status read, so an entry under a txid is that txid's own.
        for txid in txids {
            if post_result.txid == *txid {
                continue;
            }

            match self.get_tx_data(txid).await {
                Ok(Some(data)) => {
                    // Heard at a question right after the post: no answer to
                    // the post itself.
                    if let Some(tx) = result.answers.txs.iter_mut().find(|t| t.txid == *txid) {
                        tx.heard = Some(data.said());
                    }
                    // The same judgment as the submit answer.
                    let verdict = arc_status_verdict(&data.tx_status);
                    let status = match verdict {
                        ArcStatusVerdict::Accepted => "success",
                        ArcStatusVerdict::Rejected => crate::storage::broadcast::STATUS_REJECTED,
                        _ => "error",
                    };
                    if verdict != ArcStatusVerdict::Accepted {
                        result.status = "error".to_string();
                    }

                    let taken_by = taken_by_word(&data.tx_status);
                    result.txid_results.push(PostTxResultForTxid {
                        txid: txid.clone(),
                        status: status.to_string(),
                        double_spend: verdict == ArcStatusVerdict::DoubleSpend,
                        orphan_mempool: verdict == ArcStatusVerdict::Orphan,
                        competing_txs: data.competing_txs,
                        data: Some(data.tx_status),
                        service_error: matches!(
                            verdict,
                            ArcStatusVerdict::Stale | ArcStatusVerdict::Invalid
                        ),
                        taken_by,
                        holding: verdict.holding(),
                        block_hash: data.block_hash,
                        block_height: data.block_height,
                        notes: vec![make_note(
                            &self.name,
                            if verdict == ArcStatusVerdict::Accepted {
                                "postBeefGetTxDataSuccess"
                            } else {
                                "postBeefGetTxDataError"
                            },
                        )],
                    });
                }
                Ok(None) => {
                    result.status = "error".to_string();
                    result.txid_results.push(PostTxResultForTxid {
                        txid: txid.clone(),
                        status: "error".to_string(),
                        double_spend: false,
                        orphan_mempool: false,
                        competing_txs: None,
                        data: Some("Transaction not found".to_string()),
                        service_error: true,
                        taken_by: TakenBy::Broadcaster,
                        holding: Holding::NotKnown,
                        block_hash: None,
                        block_height: None,
                        notes: vec![make_note(&self.name, "postBeefGetTxDataNotFound")],
                    });
                }
                Err(e) => {
                    result.status = "error".to_string();
                    result.txid_results.push(PostTxResultForTxid {
                        txid: txid.clone(),
                        status: "error".to_string(),
                        double_spend: false,
                        orphan_mempool: false,
                        competing_txs: None,
                        data: Some(format!("Query failed: {}", e)),
                        service_error: true,
                        taken_by: TakenBy::Broadcaster,
                        holding: Holding::NotKnown,
                        block_hash: None,
                        block_height: None,
                        notes: vec![make_note(&self.name, "postBeefGetTxDataError")],
                    });
                }
            }
        }

        Ok(result)
    }

    /// The full package: the plain BEEF, as bytes, to `/v1/tx`.
    ///
    /// Never the bytes as handed in: ARC tells a BEEF by its bytes 2 and 3
    /// (`BE EF`) and has no case for the BRC-95 AtomicBEEF prefix, so an
    /// AtomicBEEF goes to its raw-transaction parse and is refused 400
    /// before any validation (arc@e7efc5b `internal/validator/
    /// helpers.go:36-58`, `internal/api/handler/default.go:405-414,
    /// 601-640`; bsv-stack-lean #63, finding F2). The prefix is stripped
    /// ([`plain_beef`]) and the BEEF goes as `application/octet-stream`; the
    /// reference posts the same BEEF without the prefix (ts-stack@edf6e03
    /// `packages/wallet/wallet-toolbox/src/services/providers/
    /// ARC.ts:320-340`).
    ///
    /// `tally` hears each try's answer about each transaction the BEEF
    /// carries whole.
    async fn post_full_beef(
        &self,
        package: Package<'_>,
        delivery: &mut PostBeefDelivery,
        tally: &mut Tally,
    ) -> Result<PostTxResultForTxid> {
        let Package { beef, txids } = package;
        let body = plain_beef(beef);
        delivery.bytes_sent += body.len();
        let subject = txids.last().cloned().unwrap_or_default();
        let (r, posted) = self.post_tx_bytes(body, subject).await?;
        tally.hear_whole(txids.last(), &posted, is_request_fault_result(&r));
        if !is_request_fault_result(&r) {
            return Ok(r);
        }
        // ARC could not read the bytes: the same plain BEEF once more in the
        // reference's form, `{"rawTx": hex}` as JSON. A second 400 is the
        // answer: a request fault, transient, for the re-ask.
        tracing::warn!(
            name = %self.name,
            txid = %r.txid,
            "ARC could not read the plain BEEF as bytes (400); re-posting it once as JSON hex"
        );
        delivery.bytes_sent += body.len();
        let (mut retried, posted) = self
            .post_raw_tx_heard(&hex::encode(body), Some(txids))
            .await?;
        tally.hear_whole(txids.last(), &posted, is_request_fault_result(&retried));
        retried.notes.splice(0..0, r.notes);
        retried
            .notes
            .push(make_note(&self.name, "postBeefRetryJson"));
        Ok(retried)
    }

    /// The reduced send (see [`Arc::post_beef_seen`]): the subject alone as
    /// EF when every unproven ancestor is in `seen`, otherwise an EF batch
    /// of the unseen ancestors plus the subject. Falls back to the full BEEF
    /// once when the reduced send is refused for what reads as a missing
    /// parent.
    ///
    /// Returns the subject's result and the txids this ARC accepted.
    async fn post_reduced(
        &self,
        package: Package<'_>,
        seen: &HashSet<String>,
        unproven_ancestors: &[String],
        notes: &mut Vec<HashMap<String, serde_json::Value>>,
        delivery: &mut PostBeefDelivery,
        tally: &mut Tally,
    ) -> Result<(PostTxResultForTxid, Vec<String>)> {
        let Package { beef, txids } = package;
        let subject = txids.last().cloned().unwrap_or_default();
        let full_accepted = |accepted: bool| -> Vec<String> {
            if accepted {
                let mut all = vec![subject.clone()];
                all.extend(unproven_ancestors.iter().cloned());
                all
            } else {
                Vec::new()
            }
        };

        let batch = match beef_to_ef_batch_skipping(beef, seen) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(
                    name = %self.name,
                    txid = %subject,
                    error = %e,
                    "EF batch conversion failed — falling back to full BEEF"
                );
                notes.push(make_note(&self.name, "postBeefFull"));
                let r = self.post_full_beef(package, delivery, tally).await?;
                let accepted = full_accepted(r.is_success());
                return Ok((r, accepted));
            }
        };
        delivery.reduced = true;

        let (first, first_accepted, refused) =
            if batch.entries.len() == 1 && batch.entries[0].txid == subject {
                // Every unproven ancestor is known to this ARC: the subject alone.
                let ef = &batch.entries[0].ef;
                tracing::debug!(
                    name = %self.name,
                    txid = %subject,
                    skipped = batch.skipped.len(),
                    ef_len = ef.len(),
                    "Posting subject as EF (every unproven ancestor already seen by this ARC)"
                );
                notes.push(make_note(&self.name, "postBeefReducedEF"));
                delivery.bytes_sent += ef.len();
                let (r, posted) = self
                    .post_raw_tx_heard(&hex::encode(ef), Some(txids))
                    .await?;
                tally.hear_of_another(&posted);
                tally.hear(&subject, posted, is_request_fault_result(&r));
                let refused = r.orphan_mempool
                    || is_request_fault_result(&r)
                    || (!r.is_success() && missing_parent_hint(r.data.as_deref().unwrap_or("")));
                let accepted = if r.is_success() {
                    vec![subject.clone()]
                } else {
                    Vec::new()
                };
                (r, accepted, refused)
            } else {
                // Some ancestors are unseen: they travel with the subject, in
                // dependency order, through the batch endpoint.
                let bytes: usize = batch.entries.iter().map(|e| e.ef.len()).sum();
                tracing::debug!(
                    name = %self.name,
                    txid = %subject,
                    txs = batch.entries.len(),
                    skipped = batch.skipped.len(),
                    bytes,
                    "Posting EF batch of unseen ancestors plus subject to /v1/txs"
                );
                notes.push(make_note(&self.name, "postBeefReducedBatch"));
                delivery.bytes_sent += bytes;
                let post = self.post_ef_batch(&batch.entries, &subject).await;
                let subject_result = post
                    .items
                    .iter()
                    .find(|r| r.txid == subject)
                    .cloned()
                    .unwrap_or_else(|| {
                        self.service_error_result(
                            subject.clone(),
                            "ARC batch response did not include the subject".to_string(),
                            "postBeefBatchNoSubject",
                        )
                    });
                let endpoint_unsupported = matches!(post.http_code, Some(404 | 405 | 415 | 501));
                let unread = endpoint_unsupported || is_request_fault_result(&subject_result);
                for entry in &batch.entries {
                    tally.hear(&entry.txid, post.posted_of(&entry.txid), unread);
                }
                let refused = subject_result.orphan_mempool
                    || endpoint_unsupported
                    || is_request_fault_result(&subject_result)
                    || post.items.iter().any(|r| {
                        !r.is_success()
                            && (missing_parent_hint(r.data.as_deref().unwrap_or(""))
                                || (r.txid != subject && r.holding == Holding::DoesNotHold))
                    })
                    || unnamed_missing_parent(&post.unnamed);
                let accepted: Vec<String> = if subject_result.is_success() {
                    post.items
                        .iter()
                        .filter(|r| r.is_success())
                        .map(|r| r.txid.clone())
                        .collect()
                } else {
                    Vec::new()
                };
                (subject_result, accepted, refused)
            };

        if !refused {
            return Ok((first, first_accepted));
        }

        tracing::warn!(
            name = %self.name,
            txid = %subject,
            sent = batch.entries.len(),
            skipped = batch.skipped.len(),
            verdict = %first.data.as_deref().unwrap_or(""),
            "ARC refused the reduced send (missing parent?); retrying once with the full BEEF"
        );
        notes.push(make_note(&self.name, "postBeefFallbackFull"));
        delivery.fallback_full = true;
        let r = self.post_full_beef(package, delivery, tally).await?;
        let accepted = full_accepted(r.is_success());
        Ok((r, accepted))
    }

    // =========================================================================
    // Transaction Query
    // =========================================================================

    /// Get transaction data/status from ARC.
    ///
    /// This only works for recently submitted transactions. A document
    /// whose own txid is not `txid` (letter case aside) is no word about it:
    /// `None`, as for a transaction ARC does not hold.
    pub async fn get_tx_data(&self, txid: &str) -> Result<Option<ArcTxInfo>> {
        let document = self.status_document(txid).await?;
        Ok(document.filter(|d| d.txid.eq_ignore_ascii_case(txid)))
    }

    /// What ARC answers now to a question about `txid` by its id. Its 404 is
    /// its word that it does not have it; a document about another
    /// transaction is no word about this one.
    pub async fn ask_by_id(&self, txid: &str) -> ByIdAnswer {
        match self.status_document(txid).await {
            Ok(None) => ByIdAnswer::DoesNotHaveIt,
            Ok(Some(info)) if info.txid.eq_ignore_ascii_case(txid) => {
                ByIdAnswer::of_said(info.said())
            }
            Ok(Some(_)) | Err(_) => ByIdAnswer::CannotSay,
        }
    }

    /// The document ARC answers for `txid`, whichever transaction it names;
    /// `None` is its 404.
    async fn status_document(&self, txid: &str) -> Result<Option<ArcTxInfo>> {
        let url = format!("{}/v1/tx/{}", self.url, txid);

        let response = self
            .client
            .get(&url)
            .headers(self.headers.clone())
            .send()
            .await
            .map_err(|e| Error::NetworkError(format!("Request failed: {}", e)))?;

        match response.status() {
            StatusCode::OK => {
                let data: ArcTxInfo = response
                    .json()
                    .await
                    .or_door(|e| Error::ServiceError(format!("Failed to parse response: {}", e)))?;
                Ok(Some(data))
            }
            StatusCode::NOT_FOUND => Ok(None),
            status => Err(Error::ServiceError(format!(
                "ARC getTxData failed with status {}",
                status
            ))),
        }
    }

    // =========================================================================
    // Merkle Path
    // =========================================================================

    /// Get merkle path from ARC (if available).
    ///
    /// ARC returns merkle paths for mined transactions that it knows about.
    pub async fn get_merkle_path(&self, txid: &str) -> Result<GetMerklePathResult> {
        match self.get_tx_data(txid).await? {
            Some(data) if !data.merkle_path.is_empty() => Ok(GetMerklePathResult {
                name: Some(self.name.clone()),
                merkle_path: Some(data.merkle_path),
                header: None,
                error: None,
                notes: vec![make_note(&self.name, "getMerklePathSuccess")],
            }),
            Some(_) => Ok(GetMerklePathResult {
                name: Some(self.name.clone()),
                merkle_path: None,
                header: None,
                error: None,
                notes: vec![make_note(&self.name, "getMerklePathNoPath")],
            }),
            None => Ok(GetMerklePathResult {
                name: Some(self.name.clone()),
                merkle_path: None,
                header: None,
                error: None,
                notes: vec![make_note(&self.name, "getMerklePathNotFound")],
            }),
        }
    }
}

/// What a classic ARC provider sends for a subject with unproven ancestors,
/// given which of those ancestors it has already seen
/// ([`reduced_send_plan`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendPlan {
    /// No ancestor is known to the provider (or there is no memory): the
    /// full BEEF, exactly the pre-memory behavior.
    Full,
    /// Every unproven ancestor is known (or there is none): the subject
    /// alone, as EF, to `/v1/tx`.
    EfSubject,
    /// Some ancestors are known: an EF batch of the unseen ones, in
    /// dependency order, plus the subject, to `/v1/txs`.
    EfBatch {
        /// The unproven ancestors the provider has not seen, in the order
        /// they appear in the BEEF.
        unseen: Vec<String>,
    },
}

/// Decide the send for `unproven_ancestors` against the provider's `seen`
/// set. Never plans an EF child for a provider whose seen set does not cover
/// its unproven parents: those parents travel in the batch.
pub fn reduced_send_plan(unproven_ancestors: &[String], seen: &HashSet<String>) -> SendPlan {
    if unproven_ancestors.is_empty() {
        return SendPlan::EfSubject;
    }
    let unseen: Vec<String> = unproven_ancestors
        .iter()
        .filter(|txid| !seen.contains(*txid))
        .cloned()
        .collect();
    if unseen.len() == unproven_ancestors.len() {
        SendPlan::Full
    } else if unseen.is_empty() {
        SendPlan::EfSubject
    } else {
        SendPlan::EfBatch { unseen }
    }
}

// =============================================================================
// API Response Types
// =============================================================================

/// ARC broadcast response.
#[derive(Debug, Deserialize)]
struct ArcResponse {
    txid: String,
    #[serde(rename = "extraInfo")]
    extra_info: Option<String>,
    #[serde(rename = "txStatus")]
    tx_status: String,
    #[serde(rename = "competingTxs")]
    competing_txs: Option<Vec<String>>,
    #[serde(default, deserialize_with = "arc_code_or_none")]
    status: Option<u16>,
}

impl ArcResponse {
    fn said(&self) -> Said {
        Said::of_status(
            &self.tx_status,
            self.extra_info.as_deref(),
            self.status,
            self.competing_txs.as_deref(),
        )
    }
}

/// What a non-2xx answer to a post of one transaction says of it: a refusal
/// by one of its codes for one ([`status_codes::is_rejection`]; its 400 is a
/// request it could not read), but where the body tells of a timeout and
/// gives no refusing word. A 469 that tells of one never is a refusal. Every other
/// code does not say.
fn refused_by_http(code: u16, body: &str) -> Posted {
    let said = Said::of_refusal(code, body);
    let refuses = said.word.as_ref().is_some_and(StatusWord::is_refusal);
    let late = status_codes::is_transient_beef_validation_timeout(code, body)
        || (!refuses && status_codes::tells_of_a_timeout(body));
    if status_codes::is_rejection(code) && !status_codes::is_request_fault(code) && !late {
        Posted::new(PostAnswer::Refused, Some(said))
    } else {
        Posted::default()
    }
}

/// Is `result` the refusal, or the double spend, of a transaction that is none
/// of `sent`?
fn refuses_another(result: &PostTxResultForTxid, sent: &[String]) -> bool {
    (result.double_spend || crate::storage::broadcast::is_definitive_rejection(result))
        && !sent.iter().any(|id| id.eq_ignore_ascii_case(&result.txid))
}

/// Does the refusal of a whole batch name `txid` as the one it is for?
fn refusal_names(body: &str, txid: &str) -> bool {
    let document = serde_json::from_str::<serde_json::Value>(body).unwrap_or_default();
    let named = document.get("txid").and_then(serde_json::Value::as_str);
    named.is_some_and(|named| named.eq_ignore_ascii_case(txid))
}

/// One item of ARC's `/v1/txs` answer: a `TransactionResponse` (has
/// `txStatus`) or an inline error object (`status` >= 400 with `title` /
/// `detail`). Every field is optional so either shape parses.
#[derive(Debug, Default, Deserialize)]
struct ArcBatchItem {
    #[serde(default)]
    txid: Option<String>,
    #[serde(rename = "txStatus", default)]
    tx_status: Option<String>,
    #[serde(default)]
    status: Option<u16>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    detail: Option<String>,
    #[serde(rename = "extraInfo", default)]
    extra_info: Option<String>,
    #[serde(rename = "competingTxs", default)]
    competing_txs: Option<Vec<String>>,
}

impl ArcBatchItem {
    /// What the item, `written` so, says of the transaction it names.
    fn posted(&self, written: &str) -> Posted {
        let text = [&self.extra_info, &self.detail, &self.title]
            .into_iter()
            .find_map(|t| t.as_deref().filter(|t| !t.is_empty()));
        let said = Said::of_status(
            self.tx_status.as_deref().unwrap_or_default(),
            text,
            self.status,
            self.competing_txs.as_deref(),
        );
        if said.word.is_some() {
            return Posted::of_word(said);
        }
        match self.status {
            Some(code) => Posted {
                said: Some(said),
                ..refused_by_http(code, written)
            },
            None => Posted::default(),
        }
    }
}

/// Whether a batch item that names no transaction reads as a missing
/// parent: a word about the batch, never a posted transaction's entry.
fn unnamed_missing_parent(unnamed: &[PostTxResultForTxid]) -> bool {
    unnamed.iter().any(|r| {
        r.orphan_mempool
            || (!r.is_success() && missing_parent_hint(r.data.as_deref().unwrap_or("")))
    })
}

/// Outcome of one `POST /v1/txs` call: the HTTP code (`None` when the
/// request never got an answer) and one classified result per item.
struct ArcBatchPost {
    http_code: Option<u16>,
    items: Vec<PostTxResultForTxid>,
    /// The items that name no transaction (no `txid`, or unparseable):
    /// never an entry under a posted txid; read only as a word about the
    /// batch (a missing parent sends the full BEEF once).
    unnamed: Vec<PostTxResultForTxid>,
    /// What each item says of the transaction it names. A batch refused
    /// whole names none.
    posted: Vec<(String, Posted)>,
    /// No byte of the batch left.
    never_left: bool,
}

impl ArcBatchPost {
    /// What the batch's answer says of `txid`, which it carried.
    fn posted_of(&self, txid: &str) -> Posted {
        self.posted
            .iter()
            .find(|(named, _)| named == txid)
            .map_or_else(
                || Posted::unanswered(self.never_left),
                |(_, posted)| posted.clone(),
            )
    }
}

/// ARC transaction info response.
#[derive(Debug, Clone, Deserialize)]
pub struct ArcTxInfo {
    /// HTTP status code.
    pub status: Option<u16>,

    /// Status title.
    pub title: Option<String>,

    /// Block hash if mined.
    #[serde(rename = "blockHash")]
    pub block_hash: Option<String>,

    /// Block height if mined.
    #[serde(rename = "blockHeight")]
    pub block_height: Option<u32>,

    /// Competing transactions.
    #[serde(rename = "competingTxs")]
    pub competing_txs: Option<Vec<String>>,

    /// Additional info.
    #[serde(rename = "extraInfo")]
    pub extra_info: Option<String>,

    /// Merkle path (BUMP format hex).
    #[serde(rename = "merklePath", default)]
    pub merkle_path: String,

    /// Timestamp.
    pub timestamp: Option<String>,

    /// Transaction ID.
    pub txid: String,

    /// Transaction status.
    #[serde(rename = "txStatus")]
    pub tx_status: String,
}

impl ArcTxInfo {
    /// What the document says of the transaction: its word, its reason, its
    /// code and the competitors it names.
    pub fn said(&self) -> Said {
        Said::of_status(
            &self.tx_status,
            self.extra_info.as_deref(),
            self.status,
            self.competing_txs.as_deref(),
        )
    }
}

/// ARC API error response.
#[derive(Debug, Deserialize)]
pub struct ArcApiError {
    /// Error type.
    #[serde(rename = "type")]
    pub error_type: Option<String>,

    /// Error title.
    pub title: Option<String>,

    /// HTTP status.
    pub status: Option<u16>,

    /// Error detail.
    pub detail: Option<String>,

    /// Instance identifier.
    pub instance: Option<String>,

    /// Transaction ID.
    pub txid: Option<String>,

    /// Extra info.
    #[serde(rename = "extraInfo")]
    pub extra_info: Option<String>,
}

// =============================================================================
// Helper Functions
// =============================================================================

fn make_note(provider: &str, what: &str) -> HashMap<String, serde_json::Value> {
    let mut note = HashMap::new();
    note.insert(
        "what".to_string(),
        serde_json::Value::String(what.to_string()),
    );
    note.insert(
        "name".to_string(),
        serde_json::Value::String(provider.to_string()),
    );
    note.insert(
        "when".to_string(),
        serde_json::Value::String(chrono::Utc::now().to_rfc3339()),
    );
    note
}

/// The note on a result for ARC's 400 (`status_codes::is_request_fault`).
const NOTE_REQUEST_FAULT: &str = "postRawTxRequestFault";

/// Whether a result is ARC's reading of a request it could not read.
fn is_request_fault_result(r: &PostTxResultForTxid) -> bool {
    r.service_error
        && r.notes
            .iter()
            .any(|n| n.get("what").and_then(|v| v.as_str()) == Some(NOTE_REQUEST_FAULT))
}

/// The BEEF inside an AtomicBEEF: the bytes after the BRC-95 prefix (the
/// four bytes `01010101` and the subject's 32-byte txid) when a BEEF version
/// (bytes 2 and 3 `BE EF`) follows it; any other bytes as they are.
pub(crate) fn plain_beef(beef: &[u8]) -> &[u8] {
    const ATOMIC_PREFIX_LEN: usize = 36;
    if beef.len() >= ATOMIC_PREFIX_LEN + 4
        && beef[..4] == [0x01, 0x01, 0x01, 0x01]
        && beef[ATOMIC_PREFIX_LEN + 2..ATOMIC_PREFIX_LEN + 4] == [0xBE, 0xEF]
    {
        &beef[ATOMIC_PREFIX_LEN..]
    } else {
        beef
    }
}

/// The id of the transaction that `hex` is, raw or in Extended Format; none
/// of anything else.
fn txid_of_hex(hex: &str) -> Option<String> {
    use bsv_rs::transaction::Transaction;
    let tx = Transaction::from_hex(hex).or_else(|_| Transaction::from_hex_ef(hex));
    tx.ok().map(|tx| tx.id())
}

fn compute_txid_from_hex(hex_str: &str) -> String {
    if let Ok(bytes) = hex::decode(hex_str) {
        crate::services::traits::txid_from_raw_tx(&bytes)
    } else {
        "invalid".to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_arc_url_construction() {
        let arc = Arc::taal_mainnet(None).unwrap();
        assert!(arc.url.contains("taal.com"));
        assert_eq!(arc.name, "arcTaal");

        let arc = Arc::gorillapool(None).unwrap();
        assert!(arc.url.contains("gorillapool.io"));
        assert_eq!(arc.name, "arcGorillaPool");
    }

    #[test]
    fn test_config_with_api_key() {
        let config = ArcConfig::with_api_key("test-key");
        assert_eq!(config.api_key, Some("test-key".to_string()));
    }

    #[test]
    fn test_config_with_callback() {
        let config = ArcConfig::default()
            .with_callback("https://example.com/callback", Some("secret".to_string()));
        assert_eq!(
            config.callback_url,
            Some("https://example.com/callback".to_string())
        );
        assert_eq!(config.callback_token, Some("secret".to_string()));
    }

    fn set(items: &[&String]) -> HashSet<String> {
        items.iter().map(|s| (*s).clone()).collect()
    }

    #[test]
    fn a_range_is_no_timeout() {
        for (body, late) in [
            ("BEEF verification timed out", true),
            ("Timeout", true),
            ("request time out", true),
            ("timeout of 5000ms exceeded", true),
            ("time out: no answer", true),
            // A time out of its range is a rule of the transaction's.
            ("lock time out of range", false),
            ("Lock Time Out Of Range (nLockTime)", false),
            ("locktime out of range", false),
            ("block time out of bounds", false),
            ("time output 3 is not final", false),
            ("", false),
        ] {
            assert_eq!(status_codes::tells_of_a_timeout(body), late, "{body}");
        }
    }

    #[test]
    fn transient_469_only_when_the_body_says_timeout() {
        use status_codes::is_transient_beef_validation_timeout;
        // The GorillaPool shape, 2026-09-01.
        assert!(is_transient_beef_validation_timeout(
            469,
            r#"{"detail":"BEEF validation failed: couldn't verify Merkle Roots: BEEF verification timed out","status":469}"#
        ));
        assert!(is_transient_beef_validation_timeout(
            469,
            "request timed out"
        ));
        assert!(is_transient_beef_validation_timeout(469, "Timeout"));
        // A real merkle-root verdict stays definitive.
        assert!(!is_transient_beef_validation_timeout(
            469,
            "BEEF validation failed: merkle root mismatch at height 800000"
        ));
        assert!(!is_transient_beef_validation_timeout(469, ""));
        // A time out of its range is a rule, under 469 as under every code.
        assert!(!is_transient_beef_validation_timeout(
            469,
            r#"{"title":"lock time out of range","status":469}"#
        ));
        // In whichever field a timeout is told of.
        assert!(is_transient_beef_validation_timeout(
            469,
            r#"{"detail":"lock time out of range","title":"Timeout","status":469}"#
        ));
        // Other codes never qualify, whatever the body says.
        assert!(!is_transient_beef_validation_timeout(465, "timed out"));
        assert!(!is_transient_beef_validation_timeout(468, "timeout"));
        assert!(!is_transient_beef_validation_timeout(500, "timed out"));
    }

    #[test]
    fn transient_469_classifies_as_service_error_and_other_469_as_rejection() {
        let arc = Arc::taal_mainnet(None).unwrap();
        let txid = "ab".repeat(32);

        let timeout = arc.classify_arc_http_error(
            txid.clone(),
            469,
            "BEEF validation failed: couldn't verify Merkle Roots: BEEF verification timed out",
            false,
        );
        assert!(
            timeout.service_error,
            "a provider-side timeout is transient"
        );
        assert_eq!(timeout.status, "error");
        assert!(!crate::storage::broadcast::is_definitive_rejection(
            &timeout
        ));
        let outcome = crate::storage::broadcast::classify_broadcast_results(&[PostBeefResult {
            answers: Default::default(),
            name: "arc".to_string(),
            status: "error".to_string(),
            txid_results: vec![timeout],
            error: None,
            notes: vec![],
        }]);
        assert!(
            matches!(
                outcome,
                crate::storage::broadcast::BroadcastOutcome::ServiceError { .. }
            ),
            "got {:?}",
            outcome
        );

        let verdict = arc.classify_arc_http_error(
            txid,
            469,
            "BEEF validation failed: merkle root mismatch",
            true,
        );
        assert!(!verdict.service_error, "a real 469 verdict is definitive");
        assert_eq!(verdict.status, "469");
        assert!(crate::storage::broadcast::is_definitive_rejection(&verdict));
    }

    /// The one verdict over ARC's enumeration (arc@e7efc5b
    /// `metamorph_api.proto:13-28`), Arcade's (arcade@1ae1208
    /// `models/transaction.go:89-114`) and the reference's extra failure
    /// words, in any letter case.
    #[test]
    fn arc_status_verdict_covers_both_enumerations() {
        for w in [
            "UNKNOWN",
            "QUEUED",
            "RECEIVED",
            "STORED",
            "ANNOUNCED_TO_NETWORK",
            "REQUESTED_BY_NETWORK",
            "SENT_TO_NETWORK",
            "ACCEPTED_BY_NETWORK",
            "SEEN_ON_NETWORK",
            "SEEN_MULTIPLE_NODES",
            "PENDING_RETRY",
            "STUMP_PROCESSING",
            "MINED",
            "IMMUTABLE",
        ] {
            assert_eq!(arc_status_verdict(w), ArcStatusVerdict::Accepted, "{w}");
            assert_eq!(
                arc_status_verdict(&w.to_ascii_lowercase()),
                ArcStatusVerdict::Accepted
            );
        }
        for w in ["REJECTED", "INVALID", "MALFORMED", "rejected"] {
            assert_eq!(arc_status_verdict(w), ArcStatusVerdict::Rejected, "{w}");
        }
        assert_eq!(
            arc_status_verdict("DOUBLE_SPEND_ATTEMPTED"),
            ArcStatusVerdict::DoubleSpend
        );
        assert_eq!(
            arc_status_verdict("SEEN_IN_ORPHAN_MEMPOOL"),
            ArcStatusVerdict::Orphan
        );
        assert_eq!(
            arc_status_verdict("MINED_IN_STALE_BLOCK"),
            ArcStatusVerdict::Stale
        );
        assert_eq!(
            arc_status_verdict("NOT_A_STATUS"),
            ArcStatusVerdict::Invalid
        );
        assert_eq!(arc_status_verdict(""), ArcStatusVerdict::Invalid);
    }

    #[test]
    fn send_plan_decision_table() {
        let a = "aa".repeat(32);
        let b = "bb".repeat(32);
        let c = "cc".repeat(32);
        let ancestors = vec![a.clone(), b.clone(), c.clone()];

        // none seen -> full BEEF (the pre-memory behavior)
        assert_eq!(
            reduced_send_plan(&ancestors, &HashSet::new()),
            SendPlan::Full
        );
        let other = set(&[&"dd".repeat(32)]);
        assert_eq!(reduced_send_plan(&ancestors, &other), SendPlan::Full);

        // all seen -> EF of the subject alone
        assert_eq!(
            reduced_send_plan(&ancestors, &set(&[&a, &b, &c])),
            SendPlan::EfSubject
        );
        // a superset is fine too
        assert_eq!(
            reduced_send_plan(&ancestors, &set(&[&a, &b, &c, &"dd".repeat(32)])),
            SendPlan::EfSubject
        );

        // partially seen -> batch of the unseen, in BEEF order
        assert_eq!(
            reduced_send_plan(&ancestors, &set(&[&b])),
            SendPlan::EfBatch {
                unseen: vec![a.clone(), c.clone()]
            }
        );
        assert_eq!(
            reduced_send_plan(&ancestors, &set(&[&a, &c])),
            SendPlan::EfBatch {
                unseen: vec![b.clone()]
            }
        );

        // no unproven ancestors at all -> EF (the existing all-proven path)
        assert_eq!(reduced_send_plan(&[], &HashSet::new()), SendPlan::EfSubject);
    }

    #[test]
    fn batch_item_shapes_parse() {
        // ARC `TransactionResponse`
        let ok: ArcBatchItem = serde_json::from_value(serde_json::json!({
            "txid": "ab".repeat(32),
            "txStatus": "SEEN_ON_NETWORK",
            "status": 200,
            "title": "OK",
            "timestamp": "2026-09-01T00:00:00Z",
            "blockHash": "",
            "blockHeight": 0,
            "merklePath": ""
        }))
        .unwrap();
        assert_eq!(ok.tx_status.as_deref(), Some("SEEN_ON_NETWORK"));
        assert_eq!(ok.status, Some(200));

        // ARC inline error object
        let err: ArcBatchItem = serde_json::from_value(serde_json::json!({
            "type": "https://arc.bitcoinsv.com/errors/462",
            "title": "Invalid inputs",
            "status": 462,
            "detail": "Transaction is invalid because the inputs are non-existent or spent",
            "txid": "cd".repeat(32)
        }))
        .unwrap();
        assert!(err.tx_status.is_none());
        assert_eq!(err.status, Some(462));
        assert!(err.detail.unwrap().contains("inputs"));
    }

    #[test]
    fn a_configured_value_no_header_can_carry_is_refused_when_arc_is_built() {
        type Set = fn(&mut ArcConfig, String);
        let fields: [(&str, Set); 5] = [
            ("API key", |c, v| c.api_key = Some(v)),
            ("deployment id", |c, v| c.deployment_id = Some(v)),
            ("callback URL", |c, v| c.callback_url = Some(v)),
            ("callback token", |c, v| c.callback_token = Some(v)),
            ("wait-for status", |c, v| c.wait_for = Some(v)),
        ];
        for (field, set) in fields {
            for bad in ["value-7f\n", "value\r\n-7f", "\0value-7f"] {
                let mut config = ArcConfig::default();
                set(&mut config, bad.to_string());
                match Arc::new("https://arc.example", Some(config), None).map(|_| ()) {
                    Err(Error::InvalidArgument(why)) => {
                        assert!(why.contains(&format!("the configured {field} ")), "{why}");
                        assert!(!why.contains("7f"), "the value is printed: {why}");
                    }
                    other => panic!("{field} {bad:?}: {other:?}"),
                }
            }
            let mut config = ArcConfig::default();
            set(&mut config, "value-7f".to_string());
            let arc = Arc::new("https://arc.example", Some(config), None).unwrap();
            assert!(
                arc.headers
                    .values()
                    .any(|v| v.as_bytes().ends_with(b"value-7f")),
                "{field}"
            );
        }
        // An extra header, by its name; a name that is not one, by neither.
        let extra = |name: &str, value: &str| {
            let config = ArcConfig {
                headers: Some(HashMap::from([(name.to_string(), value.to_string())])),
                ..Default::default()
            };
            Arc::new("https://arc.example", Some(config), None)
        };
        for (name, value, told) in [
            (
                "X-Extra",
                "value-7f\n",
                "the configured extra header x-extra ",
            ),
            (
                "X Extra-7f",
                "value-7f",
                "the name of a configured extra header ",
            ),
        ] {
            match extra(name, value).map(|_| ()) {
                Err(Error::InvalidArgument(why)) => {
                    assert!(why.contains(told), "{why}");
                    assert!(!why.contains("7f"), "the value is printed: {why}");
                }
                other => panic!("{name:?}: {other:?}"),
            }
        }
        let built = extra("X-Extra", "value-7f").unwrap();
        assert_eq!(built.headers["x-extra"], "value-7f");

        // An empty key is no key.
        let arc = Arc::new(
            "https://arc.example",
            Some(ArcConfig::with_api_key("")),
            None,
        );
        assert!(!arc.unwrap().headers.contains_key("Authorization"));
    }
}
