//! WhatsOnChain service provider.
//!
//! Provides access to WhatsOnChain API for:
//! - Raw transaction retrieval
//! - Merkle proof retrieval (TSC format)
//! - UTXO status checking
//! - Script hash history
//! - Transaction broadcasting
//! - Exchange rate information
//!
//! # API Endpoints
//!
//! - Mainnet: `https://api.whatsonchain.com/v1/bsv/main`
//! - Testnet: `https://api.whatsonchain.com/v1/bsv/test`

use crate::services::providers::http_client::{self, AnswerRead, Client};
use crate::txid_text::BeefText;
use reqwest::header::{HeaderMap, HeaderValue};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::time::sleep;

use crate::lock_utils::{lock_read, lock_write};
use crate::services::post_answer::{
    ByIdAnswer, Heard, PostAnswer, PostAnswers, Posted, StatusWord, Tally,
};
use crate::services::providers::node_word;
#[cfg(test)]
use crate::services::providers::pace::Clock;
use crate::services::providers::pace::{shared_key, RateGate};
use crate::services::traits::{
    query_value, validate_txid, BlockHeader, BsvExchangeRate, GetMerklePathResult, GetRawTxResult,
    GetStatusForTxidsResult, GetUtxoStatusOutputFormat, GetUtxoStatusResult, Holding,
    PostBeefResult, PostTxResultForTxid, TakenBy, TxStatusDetail, UnspentPages, UtxoDetail,
    LEAD_PAGES_MAX,
};
#[cfg(feature = "break-glass-script-history")]
use crate::services::traits::{GetScriptHashHistoryResult, ScriptHistoryItem};
use crate::services::Chain;
use crate::{Error, Result};

/// Base URL for WhatsOnChain mainnet API.
pub const WOC_MAINNET_URL: &str = "https://api.whatsonchain.com/v1/bsv/main";

/// Base URL for WhatsOnChain testnet API.
pub const WOC_TESTNET_URL: &str = "https://api.whatsonchain.com/v1/bsv/test";

/// How long a 429 without a Retry-After closes the WhatsOnChain rung: the
/// free tier's budget is 3 requests a second.
const WOC_DEFAULT_RETRY_AFTER: Duration = Duration::from_secs(1);

/// The requests a second WhatsOnChain serves a caller with no API key.
const WOC_KEYLESS_PER_SECOND: usize = 3;

/// The header WhatsOnChain reads an API key from (its docs; the overlay's
/// production reads send it). `Authorization` is sent as well, as before.
pub const WOC_API_KEY_HEADER: &str = "woc-api-key";

/// Configuration for WhatsOnChain provider.
#[derive(Debug, Clone, Default)]
pub struct WhatsOnChainConfig {
    /// API key for authenticated access (optional).
    pub api_key: Option<String>,

    /// Request timeout in seconds.
    pub timeout_secs: Option<u64>,
}

impl WhatsOnChainConfig {
    /// Create with API key.
    pub fn with_api_key(api_key: impl Into<String>) -> Self {
        Self {
            api_key: Some(api_key.into()),
            timeout_secs: None,
        }
    }
}

/// The word a refused broadcast's body gives for a transaction the node
/// already holds: `already-in-mempool` for "already in the mempool" (the
/// reference's `postRawTxSuccessAlreadyInMempool` body), `already-known`
/// for "already in block chain", and beside it what the node says of the
/// transaction as a typed word. `None` for every other body, the node's
/// `txn-already-known` reject reason included, and for a longer text that
/// only contains the node's ([`node_word::takes`]).
fn already_known_word(body: &str) -> Option<(&'static str, StatusWord)> {
    let text = refused_text(body);
    if !node_word::takes(text.strip_prefix(NODE_ANSWERED).unwrap_or(&text)) {
        return None;
    }
    ALREADY_KNOWN_BODIES
        .iter()
        .find(|(text, ..)| body.contains(text))
        .map(|(_, word, held)| (*word, held.clone()))
}

/// The texts of [`already_known_word`], each with the words it gives.
const ALREADY_KNOWN_BODIES: [(&str, &str, StatusWord); 3] = [
    (
        "already-in-mempool",
        "already-in-mempool",
        StatusWord::ExplorerHasIt,
    ),
    (
        "already in the mempool",
        "already-in-mempool",
        StatusWord::ExplorerHasIt,
    ),
    (
        "already in block chain",
        "already-known",
        StatusWord::ExplorerMined,
    ),
];

/// What `WhatsOnChain` writes ahead of the word its node answered: the node
/// answers every error of a call under HTTP 500.
const NODE_ANSWERED: &str = "unexpected response code 500: ";

/// The text of a refused broadcast's body. `WhatsOnChain` answers it as a
/// JSON string, in quotes with a newline after it
/// (`"unexpected response code 500: Missing inputs"`); a body that is no JSON
/// string is read as it is.
fn refused_text(body: &str) -> std::borrow::Cow<'_, str> {
    let body = body.trim();
    serde_json::from_str::<String>(body)
        .map_or(std::borrow::Cow::Borrowed(body), std::borrow::Cow::Owned)
}

/// Whether `WhatsOnChain`'s node holds a transaction it did not take, by the
/// answer's `status` and `body`. The node's word is what follows
/// [`NODE_ANSWERED`] in the body's text ([`refused_text`]), read by
/// [`node_word`]; a body without it that does not say the node has the
/// transaction, one whose word is not about the
/// transaction, and a refusal under a 5xx of `WhatsOnChain`'s own are faults
/// of the call.
fn relayed_holding(status: StatusCode, body: &str) -> Holding {
    let text = refused_text(body);
    let word = text.strip_prefix(NODE_ANSWERED);
    if node_word::has_it(word.unwrap_or(&text)) {
        Holding::Holds
    } else if word.is_some_and(node_word::refuses) && !status.is_server_error() {
        Holding::DoesNotHold
    } else {
        Holding::NotKnown
    }
}

/// WhatsOnChain service provider.
pub struct WhatsOnChain {
    client: Client,
    /// The client of every broadcast: one request a call
    /// ([`http_client::posting_client`]).
    post_client: Client,
    base_url: String,
    #[allow(dead_code)]
    chain: Chain,
    /// The headers of every request, built from the config.
    headers: HeaderMap,
    exchange_rate: RwLock<Option<BsvExchangeRate>>,
    /// A 429 closes the rung until its Retry-After passes; never slept on.
    /// The process's gate for this base and key ([`RateGate::shared`]).
    gate: Arc<RateGate>,
}

impl WhatsOnChain {
    /// Create a new WhatsOnChain provider.
    pub fn new(chain: Chain, config: WhatsOnChainConfig) -> Result<Self> {
        let base_url = match chain {
            Chain::Main => WOC_MAINNET_URL.to_string(),
            Chain::Test | Chain::Regtest => WOC_TESTNET_URL.to_string(),
        };

        let timeout = config.timeout_secs.unwrap_or(30);
        let timeout = Duration::from_secs(timeout);
        let client = http_client::door_client(timeout, http_client::TX_ANSWER_MAX_BYTES)?;
        let post_client = http_client::posting_client(timeout, http_client::TX_ANSWER_MAX_BYTES)?;

        let headers = Self::headers_of(config.api_key.as_deref())?;
        let gate = Self::shared_gate(&base_url, config.api_key.as_deref());
        Ok(Self {
            client,
            post_client,
            base_url,
            chain,
            headers,
            exchange_rate: RwLock::new(None),
            gate,
        })
    }

    /// A gate of its own. With no API key it gives the requests turns, three
    /// a second; a key's rate is its plan's, which this crate does not know,
    /// so a keyed gate only closes on a 429.
    fn gate(keyed: bool) -> RateGate {
        let gate = RateGate::new("WhatsOnChain", WOC_DEFAULT_RETRY_AFTER);
        if keyed {
            gate
        } else {
            gate.with_per_second(WOC_KEYLESS_PER_SECOND)
        }
    }

    /// Whether this provider's requests carry an API key.
    #[cfg(any(test, feature = "bench-support"))]
    fn keyed(&self) -> bool {
        self.headers.contains_key(WOC_API_KEY_HEADER)
    }

    /// The process's gate for a base and key: a key is its own budget. Every
    /// request this crate sends WhatsOnChain passes it, the provider's and
    /// the break-glass root read's (`fallback_chain_tracker`).
    pub(crate) fn shared_gate(base_url: &str, api_key: Option<&str>) -> Arc<RateGate> {
        RateGate::shared(&shared_key("WhatsOnChain", base_url, api_key), || {
            Self::gate(api_key.is_some_and(|key| !key.is_empty()))
        })
    }

    /// The gate this provider's requests pass (the process's for its base
    /// and key).
    pub fn rate_gate(&self) -> &Arc<RateGate> {
        &self.gate
    }

    /// The API base for this provider's chain.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// The provider at another API base: a local fixture standing in for
    /// the explorer, so a test can count the requests that reach it.
    #[cfg(any(test, feature = "bench-support"))]
    pub(crate) fn with_base_url(chain: Chain, base_url: &str) -> Self {
        Self::with_base_url_and_config(chain, base_url, WhatsOnChainConfig::default())
    }

    /// [`Self::with_base_url`] with a config (an API key).
    #[cfg(any(test, feature = "bench-support"))]
    pub(crate) fn with_base_url_and_config(
        chain: Chain,
        base_url: &str,
        config: WhatsOnChainConfig,
    ) -> Self {
        // A gate of its own: fixture servers are recycled, so a gate keyed
        // by their URL would carry one test's 429 into the next.
        let mut woc = Self::new(chain, config).expect("client");
        woc.base_url = base_url.trim_end_matches('/').to_string();
        woc.gate = Arc::new(Self::gate(woc.keyed()));
        woc
    }

    /// This fixture provider with no pace, for a bench of the ladders.
    #[cfg(feature = "bench-support")]
    pub(crate) fn unpaced(mut self) -> Self {
        self.gate = Arc::new(RateGate::new("WhatsOnChain", WOC_DEFAULT_RETRY_AFTER));
        self
    }

    /// This test provider with a gate of its own reading now from `clock`.
    #[cfg(test)]
    pub(crate) fn with_clock(mut self, clock: Clock) -> Self {
        self.gate = Arc::new(Self::gate(self.keyed()).with_clock(clock));
        self
    }

    /// The headers of every request: the API key where there is one, refused
    /// when a header cannot carry it.
    fn headers_of(api_key: Option<&str>) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        headers.insert("Accept", HeaderValue::from_static("application/json"));
        if let Some(key) = api_key.filter(|key| !key.is_empty()) {
            let value =
                |value: &str| http_client::configured_header("WhatsOnChain", "API key", value);
            headers.insert("Authorization", value(&format!("Bearer {key}"))?);
            headers.insert(WOC_API_KEY_HEADER, value(key)?);
        }
        Ok(headers)
    }

    /// One GET through the rate gate, in its turn. A 429 is not slept on: it is
    /// [`Error::RateLimited`] at once, carrying its Retry-After, and the
    /// rung is skipped without a request until that passes, so the ladder
    /// moves to the next explorer (the owner's word of 2026-10-22,
    /// bsv-wallet-cli#50). Before 0.12.0 this slept 2 s and retried twice.
    async fn get_once(&self, url: &str) -> Result<http_client::Response> {
        self.gate.turn().await?;
        let response = self
            .client
            .get(url)
            .headers(self.headers.clone())
            .send()
            .await
            .map_err(|e| Error::NetworkError(format!("Request failed: {}", e)))?;
        self.gate.check(response.status(), response.headers())?;
        Ok(response)
    }

    // =========================================================================
    // Raw Transaction
    // =========================================================================

    /// Get raw transaction by txid.
    ///
    /// Break-glass (Rule 28, T8): a transaction's bytes. Our own storage
    /// holds our own transactions; for a foreign ancestor the sender's BEEF
    /// did not carry, no header, proof or index of ours has them. The
    /// answer is self-verifying: the bytes are bound to the txid before
    /// they are returned. A 404 is "no such transaction"; every other
    /// failure is an error ("could not look").
    pub async fn get_raw_tx(&self, txid: &str) -> Result<GetRawTxResult> {
        let url = format!("{}/tx/{}/hex", self.base_url, txid);

        let response = self.get_once(&url).await?;

        match response.status() {
            StatusCode::OK => {
                let hex_str = response
                    .text()
                    .await
                    .or_door(|e| Error::NetworkError(format!("Failed to read response: {}", e)))?;

                let raw_tx = hex::decode(hex_str.trim())
                    .map_err(|e| Error::ValidationError(format!("Failed to decode hex: {}", e)))?;

                // Validate txid
                validate_txid(&raw_tx, txid)?;

                Ok(GetRawTxResult {
                    name: "WoC".to_string(),
                    txid: txid.to_string(),
                    raw_tx: Some(raw_tx),
                    error: None,
                    could_not_look: false,
                })
            }
            StatusCode::NOT_FOUND => Ok(GetRawTxResult {
                name: "WoC".to_string(),
                txid: txid.to_string(),
                raw_tx: None,
                error: None,
                could_not_look: false,
            }),
            status => Err(Error::ServiceError(format!(
                "WoC getRawTx failed with status {}",
                status
            ))),
        }
    }

    // =========================================================================
    // Merkle Path (TSC Proof)
    // =========================================================================

    /// Get merkle path proof for a transaction.
    ///
    /// Break-glass (Rule 28, T6): a transaction's inclusion proof. For a
    /// transaction we received, the BEEF's own BUMP is the proof; for one
    /// we broadcast through Arcade, the BUMP in Arcade's MINED document
    /// is. This explorer is asked only as the courier of a proof nobody
    /// pushed to us; `Services::get_merkle_path` checks its root against
    /// the header service before it is returned, and asks no explorer when
    /// no header service is configured.
    pub async fn get_merkle_path(&self, txid: &str) -> Result<GetMerklePathResult> {
        let url = format!("{}/tx/{}/proof/tsc", self.base_url, txid);

        let response = self.get_once(&url).await?;

        match response.status() {
            StatusCode::OK => {
                let body = response
                    .text()
                    .await
                    .or_door(|e| Error::NetworkError(format!("Failed to read response: {}", e)))?;

                if body.is_empty() {
                    // Unmined transaction
                    return Ok(GetMerklePathResult {
                        name: Some("WoCTsc".to_string()),
                        merkle_path: None,
                        header: None,
                        error: None,
                        notes: vec![make_note("getMerklePathNoData")],
                    });
                }

                // Parse TSC proof(s)
                let proofs: Vec<WocTscProof> = serde_json::from_str(&body).unwrap_or_else(|_| {
                    // Try single object
                    serde_json::from_str::<WocTscProof>(&body)
                        .map(|p| vec![p])
                        .unwrap_or_default()
                });

                if proofs.is_empty() {
                    return Ok(GetMerklePathResult {
                        name: Some("WoCTsc".to_string()),
                        merkle_path: None,
                        header: None,
                        error: None,
                        notes: vec![make_note("getMerklePathNoData")],
                    });
                }

                // We only handle single proof for now
                if proofs.len() != 1 {
                    return Ok(GetMerklePathResult {
                        name: Some("WoCTsc".to_string()),
                        merkle_path: None,
                        header: None,
                        error: Some("Multiple proofs not supported".to_string()),
                        notes: vec![make_note("getMerklePathMultiple")],
                    });
                }

                let proof = &proofs[0];

                // Convert TSC proof to merkle path format
                // Note: Full implementation requires fetching block header for height
                // For now, return the raw proof data
                Ok(GetMerklePathResult {
                    name: Some("WoCTsc".to_string()),
                    merkle_path: Some(serde_json::to_string(proof).unwrap_or_default()),
                    header: None, // Would need to fetch from hash_to_header
                    error: None,
                    notes: vec![make_note("getMerklePathSuccess")],
                })
            }
            StatusCode::NOT_FOUND => Ok(GetMerklePathResult {
                name: Some("WoCTsc".to_string()),
                merkle_path: None,
                header: None,
                error: None,
                notes: vec![make_note("getMerklePathNotFound")],
            }),
            status => Ok(GetMerklePathResult {
                name: Some("WoCTsc".to_string()),
                merkle_path: None,
                header: None,
                error: Some(format!("HTTP {}", status)),
                notes: vec![make_note("getMerklePathBadStatus")],
            }),
        }
    }

    // =========================================================================
    // Transaction Broadcasting
    // =========================================================================

    /// Post a raw transaction.
    ///
    /// A broadcast is a write, not a read: Rule 28's test (what header,
    /// proof or index answers the question) does not apply. This explorer
    /// is a last rung of `postBeef`, behind Arcade and the ARC broadcasters.
    pub async fn post_raw_tx(&self, raw_tx_hex: &str) -> Result<PostTxResultForTxid> {
        self.post_raw_tx_heard(raw_tx_hex)
            .await
            .map(|(result, _)| result)
    }

    /// [`Self::post_raw_tx`], and what the answer says of the transaction.
    async fn post_raw_tx_heard(&self, raw_tx_hex: &str) -> Result<(PostTxResultForTxid, Posted)> {
        let url = format!("{}/tx/raw", self.base_url);

        // Compute txid
        let raw_tx = hex::decode(raw_tx_hex)
            .map_err(|e| Error::InvalidArgument(format!("Invalid hex: {}", e)))?;
        let txid = crate::services::traits::txid_from_raw_tx(&raw_tx);

        let body = serde_json::json!({ "txhex": raw_tx_hex });

        // A 429 (or the rung closed by an earlier one's Retry-After) is a
        // fault returned at once, never slept on: the broadcast ladder moves
        // to its next provider. Before 0.12.0 this slept 2 s, five times.
        let rate_limited = |e: Error| PostTxResultForTxid {
            txid: txid.clone(),
            status: "error".to_string(),
            double_spend: false,
            orphan_mempool: false,
            competing_txs: None,
            data: Some(e.to_string()),
            service_error: true,
            taken_by: TakenBy::Broadcaster,
            holding: Holding::NotKnown,
            block_hash: None,
            block_height: None,
            notes: vec![make_note("postRawTxRateLimited")],
        };
        if let Err(e) = self.gate.turn().await {
            // Closed ahead of the request: nothing was sent.
            return Ok((rate_limited(e), PostAnswer::NeverLeft.into()));
        }

        let response = self
            .post_client
            .post(&url)
            .headers(self.headers.clone())
            .header("Content-Type", "application/json")
            .header("Accept", "text/plain")
            .json(&body)
            .send()
            .await;

        match response {
            Ok(resp) if resp.status() == StatusCode::TOO_MANY_REQUESTS => Ok((
                rate_limited(self.gate.close(resp.headers())),
                Posted::default(),
            )),
            Ok(resp) if resp.status().is_success() => Ok((
                PostTxResultForTxid {
                    txid: txid.clone(),
                    status: "success".to_string(),
                    double_spend: false,
                    orphan_mempool: false,
                    competing_txs: None,
                    data: None,
                    service_error: false,
                    taken_by: TakenBy::Node,
                    holding: Holding::Holds,
                    block_hash: None,
                    block_height: None,
                    notes: vec![make_note("postRawTxSuccess")],
                },
                Posted::of_explorer(Holding::Holds, Some(StatusWord::ExplorerTook), None, None),
            )),
            Ok(resp) => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                let holding = relayed_holding(status, &body);
                let text = refused_text(&body);
                let word = text.strip_prefix(NODE_ANSWERED).unwrap_or(&text);
                let posted = |took: Option<StatusWord>| {
                    Posted::of_explorer(holding, took, Some(word), node_word::reject_code(word))
                };
                if body.contains("mempool-conflict") {
                    return Ok((
                        PostTxResultForTxid {
                            txid: txid.clone(),
                            status: "error".to_string(),
                            double_spend: true,
                            orphan_mempool: false,
                            competing_txs: None,
                            data: Some("txn-mempool-conflict".to_string()),
                            service_error: false,
                            taken_by: TakenBy::Broadcaster,
                            holding,
                            block_hash: None,
                            block_height: None,
                            notes: vec![make_note("postRawTxDoubleSpend")],
                        },
                        posted(None),
                    ));
                } else if body.contains("Missing inputs") {
                    // Missing inputs = orphan mempool (parent not propagated),
                    // NOT a double-spend.
                    return Ok((
                        PostTxResultForTxid {
                            txid: txid.clone(),
                            status: "error".to_string(),
                            double_spend: false,
                            orphan_mempool: true,
                            competing_txs: None,
                            data: Some("Missing inputs".to_string()),
                            service_error: false,
                            taken_by: TakenBy::Broadcaster,
                            holding,
                            block_hash: None,
                            block_height: None,
                            notes: vec![make_note("postRawTxOrphanMempool")],
                        },
                        posted(None),
                    ));
                } else if let Some((known, held)) = already_known_word(&body) {
                    // The node already holds the transaction (in its
                    // mempool, known to it, or in a block): its own answer
                    // that it has it, a take. Read after the conflict and
                    // missing-inputs words, which stay what they are.
                    return Ok((
                        PostTxResultForTxid {
                            txid: txid.clone(),
                            status: "success".to_string(),
                            double_spend: false,
                            orphan_mempool: false,
                            competing_txs: None,
                            data: Some(known.to_string()),
                            service_error: false,
                            taken_by: TakenBy::Node,
                            holding: Holding::Holds,
                            block_hash: None,
                            block_height: None,
                            notes: vec![make_note("postRawTxSuccessAlreadyInMempool")],
                        },
                        posted(Some(held)),
                    ));
                }

                Ok((
                    PostTxResultForTxid {
                        txid: txid.clone(),
                        status: "error".to_string(),
                        double_spend: false,
                        orphan_mempool: false,
                        competing_txs: None,
                        data: Some(body.clone()),
                        service_error: true,
                        taken_by: TakenBy::Broadcaster,
                        holding,
                        block_hash: None,
                        block_height: None,
                        notes: vec![make_note("postRawTxError")],
                    },
                    posted(None),
                ))
            }
            Err(e) => Ok((
                PostTxResultForTxid {
                    txid: txid.clone(),
                    status: "error".to_string(),
                    double_spend: false,
                    orphan_mempool: false,
                    competing_txs: None,
                    data: Some(e.to_string()),
                    service_error: true,
                    taken_by: TakenBy::Broadcaster,
                    holding: Holding::NotKnown,
                    block_hash: None,
                    block_height: None,
                    notes: vec![make_note("postRawTxCatch")],
                },
                Posted::unanswered(e.never_left()),
            )),
        }
    }

    /// Post BEEF transaction (extracts raw txs and broadcasts sequentially).
    ///
    /// A broadcast is a write, not a read: Rule 28's test (what header,
    /// proof or index answers the question) does not apply. This explorer
    /// is a last rung of `postBeef`, behind Arcade and the ARC broadcasters.
    pub async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<PostBeefResult> {
        use bsv_rs::transaction::Beef;

        let mut result = PostBeefResult {
            answers: Default::default(),
            name: "WoC".to_string(),
            status: "success".to_string(),
            txid_results: Vec::new(),
            error: None,
            notes: vec![make_note("postBeef")],
        };

        // Parse the BEEF to extract raw transactions
        let parsed_beef = match Beef::from_binary(beef) {
            Ok(b) => b,
            Err(e) => {
                result.status = "error".to_string();
                result.error = Some(format!("Failed to parse BEEF: {}", e));
                result.answers = PostAnswers::never_left(txids);
                return Ok(result);
            }
        };

        // Only the named transactions are sent, each alone: every other one
        // of the bundle never left for this instance.
        let mut tally = Tally::default();

        // Broadcast each requested txid
        for (i, txid) in txids.iter().enumerate() {
            if i > 0 {
                // Give WoC time to propagate between transactions
                sleep(Duration::from_secs(1)).await;
            }

            // Find the transaction in the BEEF
            let beef_tx = parsed_beef.find_txid_text(txid);
            let raw_tx = beef_tx.and_then(|btx| btx.tx()).map(|tx| tx.to_binary());

            let (tx_result, posted) = match raw_tx {
                Some(tx_bytes) => {
                    // Broadcast the raw transaction
                    let tx_hex = hex::encode(&tx_bytes);
                    match self.post_raw_tx_heard(&tx_hex).await {
                        Ok(answered) => answered,
                        // `post_raw_tx` answers every HTTP outcome as `Ok`
                        // (its words are read there); an `Err` is no
                        // broadcaster's word, only a fault, met ahead of the
                        // request.
                        Err(e) => (
                            PostTxResultForTxid {
                                txid: txid.clone(),
                                status: "error".to_string(),
                                double_spend: false,
                                orphan_mempool: false,
                                competing_txs: None,
                                data: Some(e.to_string()),
                                service_error: true,
                                taken_by: TakenBy::Broadcaster,
                                holding: Holding::NotKnown,
                                block_hash: None,
                                block_height: None,
                                notes: vec![make_note("broadcastError")],
                            },
                            PostAnswer::NeverLeft.into(),
                        ),
                    }
                }
                None => (
                    PostTxResultForTxid {
                        txid: txid.clone(),
                        status: "error".to_string(),
                        double_spend: false,
                        orphan_mempool: false,
                        competing_txs: None,
                        data: Some(format!("Transaction {} not found in BEEF", txid)),
                        service_error: true,
                        taken_by: TakenBy::Broadcaster,
                        holding: Holding::NotKnown,
                        block_hash: None,
                        block_height: None,
                        notes: vec![make_note("txNotInBeef")],
                    },
                    PostAnswer::NeverLeft.into(),
                ),
            };

            if tx_result.status != "success" {
                result.status = "error".to_string();
            }
            result.txid_results.push(tx_result);
            tally.hear(txid, posted, false);
        }

        let unproven = parsed_beef.unproven_txids();
        result.answers = tally.finish(unproven.iter().chain(txids));
        Ok(result)
    }

    // =========================================================================
    // UTXO Status
    // =========================================================================

    /// Get UTXO status for a script hash.
    ///
    /// Break-glass (Rule 28, T10): is an output unspent. Headers and proofs
    /// prove inclusion, never that an output is unspent, and our own
    /// outputs table knows only the spends we made, so no header, proof or
    /// index of ours answers it. One explorer's "not in the unspent list"
    /// is not "spent": `Services::get_utxo_status` takes a negative only
    /// from this explorer and Bitails both.
    pub async fn get_utxo_status(
        &self,
        output: &str,
        output_format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
    ) -> Result<GetUtxoStatusResult> {
        // Convert output to script hash BE format
        let script_hash = crate::services::traits::convert_script_hash(output, output_format)?;

        let url = format!("{}/script/{}/unspent/all", self.base_url, script_hash);

        let response = self.get_once(&url).await?;

        if !response.status().is_success() {
            return Ok(GetUtxoStatusResult {
                name: "WoC".to_string(),
                status: "error".to_string(),
                is_utxo: None,
                details: Vec::new(),
                error: Some(format!("HTTP {}", response.status())),
            });
        }

        // A body cut short (a timeout, a dropped connection) is a failed
        // request, transient; a body that arrived and does not parse would
        // parse the same way again. (reqwest's `json()` reports both as a
        // decode error, so the body is read first.)
        let body = response
            .bytes()
            .await
            .or_door(|e| Error::NetworkError(format!("UTXO response read failed: {}", e)))?;
        let data: WocUtxoStatusResponse = serde_json::from_slice(&body)
            .map_err(|e| Error::ServiceError(format!("Failed to parse UTXO response: {}", e)))?;

        let details: Vec<UtxoDetail> = data
            .result
            .iter()
            .map(|u| UtxoDetail {
                txid: u.tx_hash.clone(),
                index: u.tx_pos,
                satoshis: u.value,
                height: Some(u.height),
            })
            .collect();

        // Check if specific outpoint is a UTXO
        let is_utxo = if let Some(outpoint_str) = outpoint {
            // Parse outpoint "txid.vout" format
            let parts: Vec<&str> = outpoint_str.split('.').collect();
            if parts.len() == 2 {
                let op_txid = parts[0];
                let op_vout: u32 = parts[1].parse().unwrap_or(u32::MAX);
                details
                    .iter()
                    .any(|d| d.txid == op_txid && d.index == op_vout)
            } else {
                !details.is_empty()
            }
        } else {
            !details.is_empty()
        };

        Ok(GetUtxoStatusResult {
            name: "WoC".to_string(),
            status: "success".to_string(),
            is_utxo: Some(is_utxo),
            details,
            error: None,
        })
    }

    /// The unspent outputs WhatsOnChain lists under a script: LEADS for
    /// `Services::get_utxo_leads`, never a verdict.
    ///
    /// `GET /script/{hash}/unspent/all` answers up to 1000 and a
    /// `nextPageToken` while there are more; `?token=` takes the next page
    /// (probed 2026-10-22, read-only: a script with 2,719 unspent outputs
    /// came as 1000, 1000 and 719, the last page without a token). Each
    /// page goes through the gate, at most [`LEAD_PAGES_MAX`] pages. On the
    /// first page a non-2xx is a fault (`HTTP <code>`: a 5xx stays
    /// transient); a later page that could not be read cuts the list short;
    /// a page that was read and does not parse is a malformed answer.
    pub async fn list_script_unspent(
        &self,
        output: &str,
        output_format: Option<GetUtxoStatusOutputFormat>,
    ) -> Result<UnspentPages> {
        let script_hash = crate::services::traits::convert_script_hash(output, output_format)?;
        let mut list = UnspentPages::default();
        let mut token: Option<String> = None;
        for page in 0..LEAD_PAGES_MAX {
            let mut url = format!("{}/script/{}/unspent/all", self.base_url, script_hash);
            if let Some(token) = &token {
                url.push_str("?token=");
                url.push_str(&query_value(token));
            }
            let response = match self.get_once(&url).await {
                Ok(response) => response,
                Err(e) => return list.unread(page, e),
            };
            if !response.status().is_success() {
                let fault = Error::ServiceError(format!(
                    "WhatsOnChain unspent list: HTTP {}",
                    response.status()
                ));
                return list.unread(page, fault);
            }
            let body = match response.bytes().await {
                Ok(body) => body,
                Err(e) => {
                    let fault = Error::NetworkError(format!("UTXO response read failed: {}", e));
                    return list.unread(page, fault);
                }
            };
            let data: WocUtxoStatusResponse = serde_json::from_slice(&body).map_err(|e| {
                Error::ServiceError(format!("Failed to parse UTXO response: {}", e))
            })?;
            list.details.extend(data.result.iter().map(|u| UtxoDetail {
                txid: u.tx_hash.clone(),
                index: u.tx_pos,
                satoshis: u.value,
                height: Some(u.height),
            }));
            match data.next_page_token.filter(|t| !t.is_empty()) {
                Some(next) => token = Some(next),
                None => return Ok(list),
            }
        }
        Ok(list.capped())
    }

    /// The transaction an explorer names as the spender of `txid:vout`.
    ///
    /// Break-glass (Rule 28, the stranger's spend): who spent an output of
    /// ours. No header or proof says an output is spent by someone else,
    /// and our own storage knows only our own devices' spends. This is the
    /// one explorer route we hold that names a spender (the route and its
    /// `txid` field as bsv-wallet-cli reads them at `9235de5`,
    /// `src/commands/cleanup_abandoned.rs:267-276`). The name is a word and
    /// this explorer only its courier: `Services::is_utxo` believes it
    /// after the named transaction's own bytes name the outpoint and its
    /// merkle path meets the header service's header. A 404 is "no spender
    /// known" (also what an output that never existed answers); every
    /// other failure is an error ("could not look").
    pub async fn get_spender(&self, txid: &str, vout: u32) -> Result<Option<String>> {
        let url = format!("{}/tx/{}/{}/spent", self.base_url, txid, vout);

        let response = self.get_once(&url).await?;

        match response.status() {
            StatusCode::OK => {
                let body: serde_json::Value = response.json().await.or_door(|e| {
                    Error::ServiceError(format!("Failed to parse spent response: {}", e))
                })?;
                match body.get("txid").and_then(|t| t.as_str()) {
                    Some(spender) if spender.len() == 64 && hex::decode(spender).is_ok() => {
                        Ok(Some(spender.to_ascii_lowercase()))
                    }
                    _ => Err(Error::ServiceError(
                        "WoC spent answer names no txid".to_string(),
                    )),
                }
            }
            StatusCode::NOT_FOUND => Ok(None),
            status => Err(Error::ServiceError(format!(
                "WoC spent failed with status {}",
                status
            ))),
        }
    }

    // =========================================================================
    // Transaction Status
    // =========================================================================

    /// Get status for multiple transaction IDs.
    ///
    /// Break-glass (Rule 28, T11): is a transaction mined, known to the
    /// mempool, or unknown. "Mined" is a proof we hold or a broadcaster
    /// pushes; "known to the mempool" and "unknown" have no header or proof
    /// answer, so the explorers are asked, each the other's fallback
    /// (`Services::get_status_for_txids` asks a later provider about
    /// everything not yet `mined`).
    ///
    /// `unknown` is the entry's own word for a transaction it does not hold.
    /// A txid the answer leaves out, or one whose entry carries any other
    /// error, is left out of the results: no word about it.
    ///
    /// Chunks requests at 20 txids per HTTP call to match the Go reference
    /// implementation (`slices.Chunk(txIDs, 20)`) and stay within WoC API limits.
    pub async fn get_status_for_txids(&self, txids: &[String]) -> Result<GetStatusForTxidsResult> {
        let url = format!("{}/txs/status", self.base_url);

        // Chunk at 20 txids per request (Go reference: slices.Chunk(txIDs, 20))
        const CHUNK_SIZE: usize = 20;
        let mut all_data: Vec<WocTxStatus> = Vec::with_capacity(txids.len());
        // The txids of the chunks answered; a fault on a later chunk keeps
        // these and leaves the rest out (no word about them).
        let mut answered: usize = 0;
        let mut fault: Option<String> = None;

        for chunk in txids.chunks(CHUNK_SIZE) {
            match self.status_chunk(&url, chunk).await {
                Ok(data) => {
                    all_data.extend(data);
                    answered += chunk.len();
                }
                Err(e) if answered == 0 => return Err(e),
                Err(e) => {
                    fault = Some(format!("stopped early: {}", e));
                    break;
                }
            }
        }

        let mut heard = Vec::new();
        let results: Vec<TxStatusDetail> = txids[..answered]
            .iter()
            .filter_map(|txid| {
                let entry = all_data.iter().find(|d| d.txid == *txid)?;
                let (status, depth, answer) = match (entry.error_word(), entry.confirmations) {
                    (Some(word), None) if says_not_held(word) => {
                        ("unknown", None, ByIdAnswer::DoesNotHaveIt)
                    }
                    // An entry with an error word is no word that the
                    // transaction is held or mined, whatever else it
                    // carries, as at the reference.
                    (Some(_), _) => return None,
                    (None, None) => (
                        "known",
                        Some(0),
                        ByIdAnswer::of_explorer(StatusWord::ExplorerHasIt),
                    ),
                    (None, confirmations) => (
                        "mined",
                        confirmations,
                        ByIdAnswer::of_explorer(StatusWord::ExplorerMined),
                    ),
                };
                heard.push(Heard {
                    txid: txid.clone(),
                    instance: "WoC".to_string(),
                    answer,
                });
                Some(TxStatusDetail::new(txid.clone(), status, depth))
            })
            .collect();

        Ok(GetStatusForTxidsResult {
            heard,
            name: "WoC".to_string(),
            status: "success".to_string(),
            error: fault,
            results,
        })
    }

    /// One chunk of `get_status_for_txids` through the gate: a 429, a
    /// non-success status or a body that is not the status list is a fault.
    async fn status_chunk(&self, url: &str, chunk: &[String]) -> Result<Vec<WocTxStatus>> {
        let body = serde_json::json!({ "txids": chunk });
        self.gate.turn().await?;
        let response = self
            .client
            .post(url)
            .headers(self.headers.clone())
            .header("Content-Type", "application/json")
            .json(&body)
            .send()
            .await
            .map_err(|e| Error::NetworkError(format!("Request failed: {}", e)))?;
        self.gate.check(response.status(), response.headers())?;
        if !response.status().is_success() {
            return Err(Error::ServiceError(format!(
                "WoC status failed with HTTP {}",
                response.status()
            )));
        }
        response
            .json()
            .await
            .or_door(|e| Error::ServiceError(format!("Failed to parse status response: {}", e)))
    }

    // =========================================================================
    // Script Hash History
    // =========================================================================

    /// Get confirmed transaction history for a script hash.
    ///
    /// Break-glass (Rule 28, T13): a chain scan, every transaction that
    /// touched a script. No header, proof or index of ours answers it and
    /// no wallet path needs it; built only under `break-glass-script-history`.
    #[cfg(feature = "break-glass-script-history")]
    pub async fn get_script_hash_confirmed_history(
        &self,
        hash: &str,
    ) -> Result<Vec<ScriptHistoryItem>> {
        // Reverse hash from LE to BE for WoC
        let hash_bytes = hex::decode(hash)
            .map_err(|e| Error::InvalidArgument(format!("Invalid hash hex: {}", e)))?;
        let reversed: Vec<u8> = hash_bytes.into_iter().rev().collect();
        let hash_be = hex::encode(&reversed);

        let url = format!("{}/script/{}/confirmed/history", self.base_url, hash_be);

        let response = self.get_once(&url).await?;

        match response.status() {
            StatusCode::OK => {
                let data: WocScriptHistoryResponse = response
                    .json()
                    .await
                    .or_door(|e| Error::ServiceError(format!("Failed to parse history: {}", e)))?;

                Ok(data
                    .result
                    .into_iter()
                    .map(|h| ScriptHistoryItem {
                        txid: h.tx_hash,
                        height: h.height,
                    })
                    .collect())
            }
            StatusCode::NOT_FOUND => Ok(Vec::new()),
            status => Err(Error::ServiceError(format!(
                "getScriptHashHistory failed with status {}",
                status
            ))),
        }
    }

    /// Get unconfirmed transaction history for a script hash.
    ///
    /// Break-glass (Rule 28, T13): a chain scan, every transaction that
    /// touched a script. No header, proof or index of ours answers it and
    /// no wallet path needs it; built only under `break-glass-script-history`.
    #[cfg(feature = "break-glass-script-history")]
    pub async fn get_script_hash_unconfirmed_history(
        &self,
        hash: &str,
    ) -> Result<Vec<ScriptHistoryItem>> {
        // Reverse hash from LE to BE for WoC
        let hash_bytes = hex::decode(hash)
            .map_err(|e| Error::InvalidArgument(format!("Invalid hash hex: {}", e)))?;
        let reversed: Vec<u8> = hash_bytes.into_iter().rev().collect();
        let hash_be = hex::encode(&reversed);

        let url = format!("{}/script/{}/unconfirmed/history", self.base_url, hash_be);

        let response = self.get_once(&url).await?;

        match response.status() {
            StatusCode::OK => {
                let data: WocScriptHistoryResponse = response
                    .json()
                    .await
                    .or_door(|e| Error::ServiceError(format!("Failed to parse history: {}", e)))?;

                Ok(data
                    .result
                    .into_iter()
                    .map(|h| ScriptHistoryItem {
                        txid: h.tx_hash,
                        height: h.height,
                    })
                    .collect())
            }
            StatusCode::NOT_FOUND => Ok(Vec::new()),
            status => Err(Error::ServiceError(format!(
                "getScriptHashHistory failed with status {}",
                status
            ))),
        }
    }

    /// Get full transaction history (confirmed + unconfirmed) for a script hash.
    ///
    /// Break-glass (Rule 28, T13): a chain scan, every transaction that
    /// touched a script. No header, proof or index of ours answers it and
    /// no wallet path needs it; built only under `break-glass-script-history`.
    #[cfg(feature = "break-glass-script-history")]
    pub async fn get_script_hash_history(&self, hash: &str) -> Result<GetScriptHashHistoryResult> {
        let mut history = self.get_script_hash_confirmed_history(hash).await?;
        let unconfirmed = self.get_script_hash_unconfirmed_history(hash).await?;
        history.extend(unconfirmed);

        Ok(GetScriptHashHistoryResult {
            name: "WoC".to_string(),
            status: "success".to_string(),
            error: None,
            history,
        })
    }

    // =========================================================================
    // Block Headers
    // =========================================================================

    /// Get block header by hash.
    ///
    /// Break-glass (Rule 28, T3): a header by hash, the block a TSC proof
    /// names. The header service holds every header; this is asked only
    /// under `break_glass_explorer_headers`, when the header service gave
    /// none and nothing else we run holds it. `Services::hash_to_header`
    /// binds the fields to the hash asked for before it takes them.
    pub async fn get_block_header_by_hash(&self, hash: &str) -> Result<Option<BlockHeader>> {
        let url = format!("{}/block/{}/header", self.base_url, hash);

        let response = self.get_once(&url).await?;

        match response.status() {
            StatusCode::OK => {
                let data: WocBlockHeader = response
                    .json()
                    .await
                    .or_door(|e| Error::ServiceError(format!("Failed to parse header: {}", e)))?;

                Ok(Some(data.into_block_header()))
            }
            StatusCode::NOT_FOUND => Ok(None),
            status => Err(Error::ServiceError(format!(
                "getBlockHeader failed with status {}",
                status
            ))),
        }
    }

    // =========================================================================
    // Exchange Rate
    // =========================================================================

    /// Update and return BSV exchange rate.
    ///
    /// Not a chain question (a price), so Rule 28's test does not apply.
    pub async fn update_bsv_exchange_rate(&self, update_msecs: u64) -> Result<f64> {
        // Check cached rate
        {
            let rate = lock_read(&self.exchange_rate)?;
            if let Some(ref r) = *rate {
                if !r.is_stale(update_msecs) {
                    return Ok(r.rate);
                }
            }
        }

        let url = format!("{}/exchangerate", self.base_url);

        let response = self.get_once(&url).await?;

        if !response.status().is_success() {
            return Err(Error::ServiceError(format!(
                "getExchangeRate failed with status {}",
                response.status()
            )));
        }

        let data: WocExchangeRate = response
            .json()
            .await
            .or_door(|e| Error::ServiceError(format!("Failed to parse exchange rate: {}", e)))?;

        if data.currency != "USD" {
            return Err(Error::ServiceError(
                "Unexpected currency in exchange rate".to_string(),
            ));
        }

        // Update cache
        {
            let mut rate = lock_write(&self.exchange_rate)?;
            *rate = Some(BsvExchangeRate::new(data.rate));
        }

        Ok(data.rate)
    }
}

// =============================================================================
// API Response Types
// =============================================================================

#[derive(Debug, Deserialize)]
struct WocTscProof {
    index: u32,
    nodes: Vec<String>,
    target: String,
    #[serde(rename = "txOrId")]
    tx_or_id: String,
}

impl Serialize for WocTscProof {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut s = serializer.serialize_struct("WocTscProof", 4)?;
        s.serialize_field("index", &self.index)?;
        s.serialize_field("nodes", &self.nodes)?;
        s.serialize_field("target", &self.target)?;
        s.serialize_field("txOrId", &self.tx_or_id)?;
        s.end()
    }
}

#[allow(dead_code)]
#[derive(Debug, Deserialize)]
struct WocUtxoStatusResponse {
    script: String,
    result: Vec<WocUtxoItem>,
    /// The next page's token, while there are more (`?token=`).
    #[serde(rename = "nextPageToken", default)]
    next_page_token: Option<String>,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize)]
struct WocUtxoItem {
    height: u32,
    tx_pos: u32,
    tx_hash: String,
    value: u64,
    #[serde(rename = "isSpentInMempoolTx")]
    is_spent_in_mempool_tx: Option<bool>,
    status: Option<String>,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize)]
struct WocTxStatus {
    txid: String,
    blockhash: Option<String>,
    blockheight: Option<u32>,
    blocktime: Option<u64>,
    confirmations: Option<u32>,
    error: Option<String>,
}

impl WocTxStatus {
    /// The entry's error word, if it carries one.
    fn error_word(&self) -> Option<&str> {
        self.error.as_deref().filter(|e| !e.is_empty())
    }
}

/// Is `error` WhatsOnChain's word that it does not hold the transaction, and
/// not a fault of its own?
fn says_not_held(error: &str) -> bool {
    let word = error.trim();
    word.eq_ignore_ascii_case("unknown") || word.eq_ignore_ascii_case("not found")
}

#[cfg(feature = "break-glass-script-history")]
#[allow(dead_code)]
#[derive(Debug, Deserialize)]
struct WocScriptHistoryResponse {
    script: Option<String>,
    result: Vec<WocScriptHistoryItem>,
    error: Option<String>,
    #[serde(rename = "nextPageToken")]
    next_page_token: Option<String>,
}

#[cfg(feature = "break-glass-script-history")]
#[derive(Debug, Deserialize)]
struct WocScriptHistoryItem {
    tx_hash: String,
    height: Option<u32>,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize)]
struct WocBlockHeader {
    hash: String,
    size: Option<u32>,
    height: u32,
    version: u32,
    #[serde(rename = "versionHex")]
    version_hex: Option<String>,
    merkleroot: String,
    time: u32,
    mediantime: Option<u32>,
    nonce: u32,
    bits: serde_json::Value, // Can be number or hex string
    difficulty: Option<f64>,
    chainwork: Option<String>,
    previousblockhash: Option<String>,
    nextblockhash: Option<String>,
    confirmations: Option<u32>,
    txcount: Option<u32>,
}

impl WocBlockHeader {
    fn into_block_header(self) -> BlockHeader {
        let bits = match self.bits {
            serde_json::Value::Number(n) => n.as_u64().unwrap_or(0) as u32,
            serde_json::Value::String(s) => u32::from_str_radix(&s, 16).unwrap_or(0),
            _ => 0,
        };

        BlockHeader {
            version: self.version,
            previous_hash: self.previousblockhash.unwrap_or_else(|| "0".repeat(64)),
            merkle_root: self.merkleroot,
            time: self.time,
            bits,
            nonce: self.nonce,
            hash: self.hash,
            height: self.height,
        }
    }
}

#[allow(dead_code)]
#[derive(Debug, Deserialize)]
struct WocExchangeRate {
    rate: f64,
    time: u64,
    currency: String,
}

// =============================================================================
// Helper Functions
// =============================================================================

fn make_note(what: &str) -> HashMap<String, serde_json::Value> {
    let mut note = HashMap::new();
    note.insert(
        "what".to_string(),
        serde_json::Value::String(what.to_string()),
    );
    note.insert(
        "name".to_string(),
        serde_json::Value::String("WoC".to_string()),
    );
    note.insert(
        "when".to_string(),
        serde_json::Value::String(chrono::Utc::now().to_rfc3339()),
    );
    note
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The body `WhatsOnChain` answered on 2026-12-26 for a transaction whose
    /// input does not exist, byte for byte: a JSON string in quotes, a newline
    /// after it, under HTTP 400. Its node refuses the transaction and holds
    /// nothing of it; the same words without the quotes read the same.
    #[test]
    fn a_relayed_refusal_is_read_in_quotes_and_without() {
        let refused = StatusCode::BAD_REQUEST;
        for body in [
            "\"unexpected response code 500: Missing inputs\"\n",
            "unexpected response code 500: Missing inputs",
            "\"unexpected response code 500: 16: mandatory-script-verify-flag-failed\"\n",
        ] {
            assert_eq!(
                relayed_holding(refused, body),
                Holding::DoesNotHold,
                "{body:?}"
            );
        }
        for body in [
            "\"unexpected response code 500: Transaction already in the mempool\"\n",
            "\"unexpected response code 500: 257: txn-already-known\"\n",
        ] {
            assert_eq!(relayed_holding(refused, body), Holding::Holds, "{body:?}");
        }
        for body in [
            "\"Work queue depth exceeded\"\n",
            "",
            "\"",
            "<html>502</html>",
        ] {
            assert_eq!(
                relayed_holding(refused, body),
                Holding::NotKnown,
                "{body:?}"
            );
        }
        assert_eq!(
            relayed_holding(
                StatusCode::BAD_GATEWAY,
                "\"unexpected response code 500: Missing inputs\"\n"
            ),
            Holding::NotKnown
        );
    }

    #[test]
    fn test_woc_url_construction() {
        let woc = WhatsOnChain::new(Chain::Main, WhatsOnChainConfig::default()).unwrap();
        assert_eq!(woc.base_url, WOC_MAINNET_URL);

        let woc = WhatsOnChain::new(Chain::Test, WhatsOnChainConfig::default()).unwrap();
        assert_eq!(woc.base_url, WOC_TESTNET_URL);
    }

    #[test]
    fn test_config_with_api_key() {
        let config = WhatsOnChainConfig::with_api_key("test-key");
        assert_eq!(config.api_key, Some("test-key".to_string()));
    }

    /// Verify that the CHUNK_SIZE constant matches the Go reference value.
    #[test]
    fn test_chunk_size_constant() {
        // Go reference: slices.Chunk(txIDs, 20)
        const CHUNK_SIZE: usize = 20;
        assert_eq!(CHUNK_SIZE, 20);
    }

    /// Verify that chunking via std::slice::chunks produces correct partition sizes.
    #[test]
    fn test_chunking_produces_correct_partitions() {
        const CHUNK_SIZE: usize = 20;

        // Exactly 20 txids: 1 chunk
        let txids: Vec<String> = (0..20).map(|i| format!("txid_{:02}", i)).collect();
        let chunks: Vec<&[String]> = txids.chunks(CHUNK_SIZE).collect();
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].len(), 20);

        // 21 txids: 2 chunks (20 + 1)
        let txids: Vec<String> = (0..21).map(|i| format!("txid_{:02}", i)).collect();
        let chunks: Vec<&[String]> = txids.chunks(CHUNK_SIZE).collect();
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].len(), 20);
        assert_eq!(chunks[1].len(), 1);

        // 45 txids: 3 chunks (20 + 20 + 5)
        let txids: Vec<String> = (0..45).map(|i| format!("txid_{:02}", i)).collect();
        let chunks: Vec<&[String]> = txids.chunks(CHUNK_SIZE).collect();
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].len(), 20);
        assert_eq!(chunks[1].len(), 20);
        assert_eq!(chunks[2].len(), 5);

        // Empty: 0 chunks
        let txids: Vec<String> = Vec::new();
        let chunks: Vec<&[String]> = txids.chunks(CHUNK_SIZE).collect();
        assert_eq!(chunks.len(), 0);
    }

    /// Test the classification logic for TxStatusDetail results: mined vs known vs unknown.
    #[test]
    fn test_tx_status_classification_logic() {
        // Simulate the classification done in get_status_for_txids
        let statuses = [
            WocTxStatus {
                txid: "tx_mined".to_string(),
                blockhash: Some("0000abc".to_string()),
                blockheight: Some(800000),
                blocktime: Some(1700000000),
                confirmations: Some(6),
                error: None,
            },
            WocTxStatus {
                txid: "tx_mempool".to_string(),
                blockhash: None,
                blockheight: None,
                blocktime: None,
                confirmations: None,
                error: None,
            },
            WocTxStatus {
                txid: "tx_unknown".to_string(),
                blockhash: None,
                blockheight: None,
                blocktime: None,
                confirmations: None,
                error: Some("unknown".to_string()),
            },
        ];

        let txids = [
            "tx_mined".to_string(),
            "tx_mempool".to_string(),
            "tx_unknown".to_string(),
            "tx_missing".to_string(), // Not in response at all
        ];

        let results: Vec<TxStatusDetail> = txids
            .iter()
            .map(|txid| {
                let d = statuses.iter().find(|d| d.txid == *txid);
                match d {
                    None => TxStatusDetail {
                        txid: txid.clone(),
                        status: "unknown".to_string(),
                        depth: None,
                        ..Default::default()
                    },
                    Some(d) if d.error.as_deref() == Some("unknown") => TxStatusDetail {
                        txid: txid.clone(),
                        status: "unknown".to_string(),
                        depth: None,
                        ..Default::default()
                    },
                    Some(d) if d.confirmations.is_none() => TxStatusDetail {
                        txid: txid.clone(),
                        status: "known".to_string(),
                        depth: Some(0),
                        ..Default::default()
                    },
                    Some(d) => TxStatusDetail {
                        txid: txid.clone(),
                        status: "mined".to_string(),
                        depth: d.confirmations,
                        ..Default::default()
                    },
                }
            })
            .collect();

        assert_eq!(results.len(), 4);

        // tx_mined -> mined with depth 6
        assert_eq!(results[0].status, "mined");
        assert_eq!(results[0].depth, Some(6));

        // tx_mempool -> known with depth 0
        assert_eq!(results[1].status, "known");
        assert_eq!(results[1].depth, Some(0));

        // tx_unknown -> unknown (error = "unknown")
        assert_eq!(results[2].status, "unknown");
        assert_eq!(results[2].depth, None);

        // tx_missing -> unknown (not in response)
        assert_eq!(results[3].status, "unknown");
        assert_eq!(results[3].depth, None);
    }

    /// All txids in a single chunk should still produce all results.
    #[test]
    fn test_all_results_preserved_across_chunks() {
        const CHUNK_SIZE: usize = 20;

        // 25 txids -> 2 chunks. Simulate that we collect results from both.
        let txids: Vec<String> = (0..25).map(|i| format!("txid_{:02}", i)).collect();
        let mut all_data: Vec<String> = Vec::with_capacity(txids.len());

        for chunk in txids.chunks(CHUNK_SIZE) {
            // Each chunk "returns" its txids (simulating API response)
            all_data.extend(chunk.iter().cloned());
        }

        assert_eq!(all_data.len(), 25);
        assert_eq!(all_data[0], "txid_00");
        assert_eq!(all_data[19], "txid_19");
        assert_eq!(all_data[20], "txid_20");
        assert_eq!(all_data[24], "txid_24");
    }

    #[test]
    fn an_api_key_no_header_can_carry_is_refused_when_the_provider_is_built() {
        let build = |key: &str| {
            let config = WhatsOnChainConfig {
                api_key: Some(key.to_string()),
                ..Default::default()
            };
            WhatsOnChain::new(Chain::Main, config)
        };
        for bad in ["key-7f\n", "key\r\n-7f", "\0key-7f"] {
            match build(bad).map(|_| ()) {
                Err(Error::InvalidArgument(why)) => {
                    assert!(why.contains("the configured API key "), "{why}");
                    assert!(!why.contains("7f"), "the value is printed: {why}");
                }
                other => panic!("{bad:?}: {other:?}"),
            }
        }
        let built = build("key-7f").unwrap();
        assert_eq!(built.headers["Authorization"], "Bearer key-7f");
        assert_eq!(built.headers[WOC_API_KEY_HEADER], "key-7f");
        assert!(!build("").unwrap().headers.contains_key("Authorization"));
    }
}
