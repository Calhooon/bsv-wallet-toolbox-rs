//! Bitails service provider.
//!
//! Provides access to Bitails API for:
//! - Raw transaction retrieval
//! - Merkle proof retrieval (TSC format)
//! - Transaction broadcasting
//! - Script hash history
//!
//! # API Endpoints
//!
//! - Mainnet: `https://api.bitails.io/`
//! - Testnet: `https://test-api.bitails.io/`

use crate::services::providers::http_client::{self, AnswerRead, Client};
use crate::txid_text::BeefText;
use reqwest::header::{HeaderMap, HeaderValue};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::services::providers::node_word;
#[cfg(test)]
use crate::services::providers::pace::Clock;
use crate::services::providers::pace::RateGate;

use crate::services::post_answer::{
    ByIdAnswer, Heard, PostAnswer, PostAnswers, Posted, StatusWord, Tally,
};
#[cfg(feature = "break-glass-script-history")]
use crate::services::traits::{
    validate_script_hash, GetScriptHashHistoryResult, ScriptHistoryItem,
};
use crate::services::traits::{
    validate_txid, BlockHeader, GetMerklePathResult, GetRawTxResult, GetStatusForTxidsResult,
    GetUtxoStatusOutputFormat, GetUtxoStatusResult, Holding, PostBeefResult, PostTxResultForTxid,
    TakenBy, TxStatusDetail, UnspentPages, UtxoDetail, LEAD_PAGES_MAX,
};
use crate::services::Chain;
use crate::{Error, Result};
use bsv_rs::primitives::{sha256, sha256d};

/// Bitails mainnet API URL.
pub const BITAILS_MAINNET_URL: &str = "https://api.bitails.io/";

/// Bitails testnet API URL.
pub const BITAILS_TESTNET_URL: &str = "https://test-api.bitails.io/";

/// Error codes returned by Bitails.
pub mod error_codes {
    /// Transaction already in mempool.
    pub const ALREADY_IN_MEMPOOL: &str = "-27";
    /// Double spend or missing inputs (same error code in Bitails).
    pub const DOUBLE_SPEND_OR_MISSING_INPUTS: &str = "-25";
    /// The node's validation refused the transaction (a script or policy
    /// failure).
    pub const REJECTED: &str = "-26";
    /// Connection refused.
    pub const ECONNREFUSED: &str = "ECONNREFUSED";
    /// Connection reset.
    pub const ECONNRESET: &str = "ECONNRESET";
}

/// Configuration for Bitails provider.
#[derive(Debug, Clone, Default)]
pub struct BitailsConfig {
    /// API key for authentication (optional).
    pub api_key: Option<String>,

    /// Request timeout in seconds.
    pub timeout_secs: Option<u64>,
}

impl BitailsConfig {
    /// Create config with API key.
    pub fn with_api_key(api_key: impl Into<String>) -> Self {
        Self {
            api_key: Some(api_key.into()),
            timeout_secs: None,
        }
    }
}

/// The length at which an unspent list that does not hold the outpoint is
/// treated as possibly truncated (a page of a longer set) and so as "could
/// not look". A wallet's output scripts hold one or a few outputs; this is
/// a guard on the negative, not a limit on anything.
pub const BITAILS_UNSPENT_PAGE: usize = 100;

/// The page an unspent list is read in for leads (`?limit=`): Bitails
/// serves at most 1000 an answer, and 1000 when no limit is given (probed
/// 2026-10-22); `from=` is the offset of the next page.
pub const BITAILS_LEAD_PAGE: usize = 1000;

/// How long a 429 without a Retry-After closes the Bitails rung.
const BITAILS_DEFAULT_RETRY_AFTER: Duration = Duration::from_secs(1);

/// The fault of a broadcast, and whether any byte of it left.
struct PostFault {
    error: Error,
    never_left: bool,
}

impl From<Error> for PostFault {
    /// A fault met once the request was made.
    fn from(error: Error) -> Self {
        Self {
            error,
            never_left: false,
        }
    }
}

/// Bitails service provider.
pub struct Bitails {
    client: Client,
    /// The client of every broadcast: one request a call
    /// ([`http_client::posting_client`]).
    post_client: Client,
    base_url: String,
    #[allow(dead_code)]
    chain: Chain,
    /// The headers of every request, built from the config.
    headers: HeaderMap,
    /// A 429 is [`Error::RateLimited`] at once and closes the rung until its
    /// Retry-After passes, so no ladder sleeps on it (the utxo ladder's
    /// retry round skips a rate-limited rung). The process's gate for this
    /// base and key ([`RateGate::shared`]).
    gate: Arc<RateGate>,
}

impl Bitails {
    /// Create a new Bitails provider.
    pub fn new(chain: Chain, config: BitailsConfig) -> Result<Self> {
        let base_url = match chain {
            Chain::Main => BITAILS_MAINNET_URL.to_string(),
            Chain::Test | Chain::Regtest => BITAILS_TESTNET_URL.to_string(),
        };

        let timeout = config.timeout_secs.unwrap_or(30);
        let timeout = Duration::from_secs(timeout);
        let client = http_client::door_client(timeout, http_client::TX_ANSWER_MAX_BYTES)?;
        let post_client = http_client::posting_client(timeout, http_client::TX_ANSWER_MAX_BYTES)?;

        let headers = Self::headers_of(config.api_key.as_deref())?;
        let gate_key = match config.api_key.as_deref().filter(|k| !k.is_empty()) {
            Some(key) => format!(
                "Bitails {base_url} key:{}",
                hex::encode(&sha256(key.as_bytes())[..8])
            ),
            None => format!("Bitails {base_url}"),
        };
        Ok(Self {
            client,
            post_client,
            base_url,
            chain,
            headers,
            gate: RateGate::shared(&gate_key, Self::gate),
        })
    }

    fn gate() -> RateGate {
        RateGate::new("Bitails", BITAILS_DEFAULT_RETRY_AFTER)
    }

    /// The provider at another API base: a local fixture standing in for
    /// the explorer, so a test can count the requests that reach it.
    #[cfg(any(test, feature = "bench-support"))]
    pub(crate) fn with_base_url(chain: Chain, base_url: &str) -> Self {
        Self::with_base_url_and_config(chain, base_url, BitailsConfig::default())
    }

    /// [`Self::with_base_url`] with a config (a client timeout).
    #[cfg(any(test, feature = "bench-support"))]
    pub(crate) fn with_base_url_and_config(
        chain: Chain,
        base_url: &str,
        config: BitailsConfig,
    ) -> Self {
        // A gate of its own: fixture servers are recycled, so a gate keyed
        // by their URL would carry one test's 429 into the next.
        let mut bitails = Self::new(chain, config).expect("client");
        bitails.base_url = format!("{}/", base_url.trim_end_matches('/'));
        bitails.gate = Arc::new(Self::gate());
        bitails
    }

    /// This test provider with a gate of its own reading now from `clock`.
    #[cfg(test)]
    pub(crate) fn with_clock(mut self, clock: Clock) -> Self {
        self.gate = Arc::new(Self::gate().with_clock(clock));
        self
    }

    /// The API base for this provider's chain (with its trailing slash).
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// The headers of every request: the API key where there is one, refused
    /// when a header cannot carry it.
    fn headers_of(api_key: Option<&str>) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        headers.insert("Accept", HeaderValue::from_static("application/json"));
        if let Some(key) = api_key.filter(|key| !key.is_empty()) {
            let value = http_client::configured_header("Bitails", "API key", key)?;
            headers.insert("Authorization", value);
        }
        Ok(headers)
    }

    // =========================================================================
    // Raw Transaction
    // =========================================================================

    /// Get raw transaction by txid.
    ///
    /// Break-glass (Rule 28, T9): a transaction's bytes. Our own storage
    /// holds our own transactions; for a foreign ancestor the sender's BEEF
    /// did not carry, no header, proof or index of ours has them. The
    /// answer is self-verifying: the bytes are bound to the txid before
    /// they are returned. A 404 is "no such transaction"; every other
    /// failure is an error ("could not look").
    pub async fn get_raw_tx(&self, txid: &str) -> Result<GetRawTxResult> {
        let url = format!("{}tx/{}/hex", self.base_url, txid);

        self.gate.admit()?;

        let response = self
            .client
            .get(&url)
            .headers(self.headers.clone())
            .send()
            .await
            .map_err(|e| Error::NetworkError(format!("Request failed: {}", e)))?;

        self.gate.check(response.status(), response.headers())?;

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
                    name: "Bitails".to_string(),
                    txid: txid.to_string(),
                    raw_tx: Some(raw_tx),
                    error: None,
                    could_not_look: false,
                })
            }
            StatusCode::NOT_FOUND => Ok(GetRawTxResult {
                name: "Bitails".to_string(),
                txid: txid.to_string(),
                raw_tx: None,
                error: None,
                could_not_look: false,
            }),
            status => Err(Error::ServiceError(format!(
                "Bitails getRawTx failed with status {}",
                status
            ))),
        }
    }

    // =========================================================================
    // Merkle Path
    // =========================================================================

    /// Get merkle path proof for a transaction.
    ///
    /// Break-glass (Rule 28, T7): a transaction's inclusion proof. For a
    /// transaction we received, the BEEF's own BUMP is the proof; for one
    /// we broadcast through Arcade, the BUMP in Arcade's MINED document
    /// is. This explorer is asked only as the courier of a proof nobody
    /// pushed to us; `Services::get_merkle_path` checks its root against
    /// the header service before it is returned, and asks no explorer when
    /// no header service is configured.
    pub async fn get_merkle_path(&self, txid: &str) -> Result<GetMerklePathResult> {
        let url = format!("{}tx/{}/proof/tsc", self.base_url, txid);

        self.gate.admit()?;

        let response = self
            .client
            .get(&url)
            .headers(self.headers.clone())
            .send()
            .await
            .map_err(|e| Error::NetworkError(format!("Request failed: {}", e)))?;

        self.gate.check(response.status(), response.headers())?;

        match response.status() {
            StatusCode::OK => {
                let data: BitailsTscProof = response
                    .json()
                    .await
                    .or_door(|e| Error::ServiceError(format!("Failed to parse proof: {}", e)))?;

                // Convert to standard format
                Ok(GetMerklePathResult {
                    name: Some("BitailsTsc".to_string()),
                    merkle_path: Some(serde_json::to_string(&data).unwrap_or_default()),
                    header: None, // Would need to fetch from hash_to_header
                    error: None,
                    notes: vec![make_note("getMerklePathSuccess")],
                })
            }
            StatusCode::NOT_FOUND => Ok(GetMerklePathResult {
                name: Some("BitailsTsc".to_string()),
                merkle_path: None,
                header: None,
                error: None,
                notes: vec![make_note("getMerklePathNotFound")],
            }),
            status => Ok(GetMerklePathResult {
                name: Some("BitailsTsc".to_string()),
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

    /// Broadcast multiple raw transactions.
    ///
    /// A broadcast is a write, not a read: Rule 28's test (what header,
    /// proof or index answers the question) does not apply. This explorer
    /// is a last rung of `postBeef`, behind Arcade and the ARC broadcasters.
    pub async fn post_raws(&self, raws: &[String]) -> Result<Vec<BitailsBroadcastResult>> {
        self.post_raws_heard(raws)
            .await
            .map_err(|fault| fault.error)
    }

    /// [`Self::post_raws`], its fault saying whether any byte left.
    async fn post_raws_heard(
        &self,
        raws: &[String],
    ) -> std::result::Result<Vec<BitailsBroadcastResult>, PostFault> {
        let url = format!("{}tx/broadcast/multi", self.base_url);

        let body = serde_json::json!({ "raws": raws });

        self.gate.admit().map_err(|error| PostFault {
            error,
            never_left: true,
        })?;

        let response = self
            .post_client
            .post(&url)
            .headers(self.headers.clone())
            .header("Content-Type", "application/json")
            .json(&body)
            .send()
            .await
            .map_err(|e| PostFault {
                never_left: e.never_left(),
                error: Error::NetworkError(format!("Request failed: {}", e)),
            })?;

        self.gate.check(response.status(), response.headers())?;

        match response.status() {
            StatusCode::OK | StatusCode::CREATED => {
                let results: Vec<BitailsBroadcastResult> = response
                    .json()
                    .await
                    .or_door(|e| Error::ServiceError(format!("Failed to parse response: {}", e)))?;
                Ok(results)
            }
            status => Err(Error::ServiceError(format!(
                "Bitails broadcast failed with status {}",
                status
            ))
            .into()),
        }
    }

    /// Broadcast a single raw transaction.
    pub async fn broadcast(&self, raw_tx: &[u8]) -> Result<PostTxResultForTxid> {
        self.broadcast_heard(raw_tx)
            .await
            .map(|(result, _)| result)
            .map_err(|fault| fault.error)
    }

    /// [`Self::broadcast`], and what the answer says of the transaction.
    async fn broadcast_heard(
        &self,
        raw_tx: &[u8],
    ) -> std::result::Result<(PostTxResultForTxid, Posted), PostFault> {
        let raw_hex = hex::encode(raw_tx);
        let txid = crate::services::traits::txid_from_raw_tx(raw_tx);

        let results = self.post_raws_heard(std::slice::from_ref(&raw_hex)).await?;

        if results.len() != 1 {
            return Ok((
                PostTxResultForTxid {
                    txid: txid.clone(),
                    status: "error".to_string(),
                    double_spend: false,
                    orphan_mempool: false,
                    competing_txs: None,
                    data: Some(format!("Expected 1 result, got {}", results.len())),
                    service_error: true,
                    taken_by: TakenBy::Broadcaster,
                    holding: Holding::NotKnown,
                    block_hash: None,
                    block_height: None,
                    notes: vec![make_note("postRawsResultCount")],
                },
                Posted::default(),
            ));
        }

        let result = &results[0];

        // Verify txid matches
        if let Some(ref returned_txid) = result.txid {
            if returned_txid != &txid {
                return Ok((
                    PostTxResultForTxid {
                        txid: txid.clone(),
                        status: "error".to_string(),
                        double_spend: false,
                        orphan_mempool: false,
                        competing_txs: None,
                        data: Some(format!("txid mismatch: {} != {}", returned_txid, txid)),
                        service_error: true,
                        taken_by: TakenBy::Broadcaster,
                        holding: Holding::NotKnown,
                        block_hash: None,
                        block_height: None,
                        notes: vec![make_note("postRawsTxidMismatch")],
                    },
                    Posted::default(),
                ));
            }
        }

        // Check for errors
        if let Some(ref error) = result.error {
            let code = &error.code;
            let message = &error.message;
            let holding = error.holding();
            let posted = |took: Option<StatusWord>| {
                Posted::of_explorer(holding, took, Some(message), Some(code))
            };

            match code.as_str() {
                // The node has it already: `-27`, or its own word for that,
                // whole, under a code it refuses with (`-26`,
                // `257: txn-already-known`).
                _ if error.takes() => {
                    return Ok((
                        PostTxResultForTxid {
                            txid,
                            status: "success".to_string(),
                            double_spend: false,
                            orphan_mempool: false,
                            competing_txs: None,
                            data: Some("already-in-mempool".to_string()),
                            service_error: false,
                            taken_by: TakenBy::Node,
                            holding: Holding::Holds,
                            block_hash: None,
                            block_height: None,
                            notes: vec![make_note("postRawsSuccessAlreadyInMempool")],
                        },
                        posted(Some(StatusWord::ExplorerHasIt)),
                    ));
                }
                error_codes::DOUBLE_SPEND_OR_MISSING_INPUTS => {
                    // -25 can be either double spend or missing inputs.
                    // Double-spend has "double" or "mempool conflict" in message.
                    // Missing inputs (orphan mempool) is a propagation issue, NOT double-spend.
                    let is_double_spend = message.to_lowercase().contains("double")
                        || message.to_lowercase().contains("mempool conflict");
                    let is_orphan = !is_double_spend;
                    return Ok((
                        PostTxResultForTxid {
                            txid,
                            status: "error".to_string(),
                            double_spend: is_double_spend,
                            orphan_mempool: is_orphan,
                            competing_txs: None,
                            data: Some(format!("code={}, msg={}", code, message)),
                            service_error: false,
                            taken_by: TakenBy::Broadcaster,
                            holding,
                            block_hash: None,
                            block_height: None,
                            notes: vec![make_note(if is_double_spend {
                                "postRawsErrorDoubleSpend"
                            } else {
                                "postRawsErrorMissingInputs"
                            })],
                        },
                        posted(None),
                    ));
                }
                _ => {
                    return Ok((
                        PostTxResultForTxid {
                            txid,
                            status: "error".to_string(),
                            double_spend: false,
                            orphan_mempool: false,
                            competing_txs: None,
                            data: Some(format!("code={}, msg={}", code, message)),
                            service_error: true,
                            taken_by: TakenBy::Broadcaster,
                            holding,
                            block_hash: None,
                            block_height: None,
                            notes: vec![make_note("postRawsError")],
                        },
                        posted(None),
                    ));
                }
            }
        }

        Ok((
            PostTxResultForTxid {
                txid,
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
                notes: vec![make_note("postRawsSuccess")],
            },
            Posted::of_explorer(Holding::Holds, Some(StatusWord::ExplorerTook), None, None),
        ))
    }

    /// Post BEEF transaction.
    ///
    /// Parses the BEEF to extract raw transactions and broadcasts each one
    /// via the raw transaction endpoint.
    pub async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<PostBeefResult> {
        use bsv_rs::transaction::Beef;

        let mut result = PostBeefResult {
            answers: Default::default(),
            name: "Bitails".to_string(),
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
        for txid in txids {
            // Find the transaction in the BEEF
            let beef_tx = parsed_beef.find_txid_text(txid);
            let raw_tx = beef_tx.and_then(|btx| btx.tx()).map(|tx| tx.to_binary());

            let (tx_result, posted) = match raw_tx {
                Some(tx_bytes) => {
                    // Broadcast the raw transaction
                    match self.broadcast_heard(&tx_bytes).await {
                        Ok(answered) => answered,
                        Err(fault) => {
                            let err_msg = fault.error.to_string();
                            (
                                PostTxResultForTxid {
                                    txid: txid.clone(),
                                    status: "error".to_string(),
                                    double_spend: false,
                                    orphan_mempool: false,
                                    competing_txs: None,
                                    data: Some(err_msg),
                                    service_error: true,
                                    taken_by: TakenBy::Broadcaster,
                                    holding: Holding::NotKnown,
                                    block_hash: None,
                                    block_height: None,
                                    notes: vec![make_note("postBeefBroadcastError")],
                                },
                                Posted::unanswered(fault.never_left),
                            )
                        }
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
                        notes: vec![make_note("postBeefTxNotFound")],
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
    // Block Headers
    // =========================================================================

    /// Get block header by hash.
    ///
    /// Break-glass (Rule 28, T4): a header by hash, the block a TSC proof
    /// names. The header service holds every header; this is asked only
    /// under `break_glass_explorer_headers`, when the header service gave
    /// none and nothing else we run holds it.
    ///
    /// The route is `block/{hash}`: the raw 80-byte header hex with the
    /// height beside it (the shape of the header service's own Bitails
    /// courier, rust-chaintracks@62cf619 `src/couriers.rs:143-205`). The
    /// bytes must hash to the hash asked for, so the answer is bound to the
    /// question; the height is Bitails' word.
    pub async fn get_block_header_by_hash(&self, hash: &str) -> Result<Option<BlockHeader>> {
        let url = format!("{}block/{}", self.base_url, hash);

        self.gate.admit()?;

        let response = self
            .client
            .get(&url)
            .headers(self.headers.clone())
            .send()
            .await
            .map_err(|e| Error::NetworkError(format!("Request failed: {}", e)))?;

        self.gate.check(response.status(), response.headers())?;

        match response.status() {
            StatusCode::OK => {
                let block: BitailsBlock = response
                    .json()
                    .await
                    .or_door(|e| Error::ServiceError(format!("Failed to parse block: {}", e)))?;

                let header_bytes = hex::decode(block.header.trim()).map_err(|e| {
                    Error::ValidationError(format!("Failed to decode header hex: {}", e))
                })?;

                if header_bytes.len() != 80 {
                    return Err(Error::ValidationError(format!(
                        "Invalid header length: {}",
                        header_bytes.len()
                    )));
                }

                // Parse 80-byte header
                let mut header = parse_block_header(&header_bytes, hash)?;
                header.height = block.height;
                Ok(Some(header))
            }
            StatusCode::NOT_FOUND => Ok(None),
            status => Err(Error::ServiceError(format!(
                "getBlockHeader failed with status {}",
                status
            ))),
        }
    }

    // =========================================================================
    // UTXO Status
    // =========================================================================

    /// Get UTXO status for a script hash.
    ///
    /// Break-glass (Rule 28, T10): is an output unspent. Headers and proofs
    /// prove inclusion, never that an output is unspent, and our own
    /// outputs table knows only the spends we made, so no header, proof or
    /// index of ours answers it. This explorer is WhatsOnChain's second:
    /// `Services::get_utxo_status` takes a negative only from both.
    ///
    /// Anything but a 200 carrying an `unspent` list is "could not look"
    /// (`status: "error"`), never an empty set. A list of
    /// [`BITAILS_UNSPENT_PAGE`] entries or more that does not hold the
    /// outpoint may be one page of a longer set, so it is "could not look"
    /// too.
    ///
    /// The route (`scripthash/{hash}/unspent`) and its field names are not
    /// in the TypeScript reference, which asks WhatsOnChain alone. They are
    /// exercised here against a local fixture only; until one read of the
    /// live service confirms them, a mismatch shows as "could not look" and
    /// no negative is ever confirmed, which is the safe side.
    pub async fn get_utxo_status(
        &self,
        output: &str,
        output_format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
    ) -> Result<GetUtxoStatusResult> {
        let could_not_look = |error: String| GetUtxoStatusResult {
            name: "Bitails".to_string(),
            status: "error".to_string(),
            is_utxo: None,
            details: Vec::new(),
            error: Some(error),
        };

        // Convert output to script hash BE format
        let script_hash = crate::services::traits::convert_script_hash(output, output_format)?;

        let url = format!("{}scripthash/{}/unspent", self.base_url, script_hash);

        self.gate.admit()?;

        let response = self
            .client
            .get(&url)
            .headers(self.headers.clone())
            .send()
            .await
            .map_err(|e| Error::NetworkError(format!("Request failed: {}", e)))?;

        self.gate.check(response.status(), response.headers())?;

        if response.status() != StatusCode::OK {
            return Ok(could_not_look(format!("HTTP {}", response.status())));
        }

        // A body cut short (a timeout, a dropped connection) is a failed
        // request, transient; a body that arrived and does not parse would
        // parse the same way again. (reqwest's `json()` reports both as a
        // decode error, so the body is read first.)
        let body = response
            .bytes()
            .await
            .or_door(|e| Error::NetworkError(format!("Unspent set read failed: {}", e)))?;
        let data: BitailsUnspentResponse = serde_json::from_slice(&body)
            .map_err(|e| Error::ServiceError(format!("Failed to parse unspent set: {}", e)))?;

        let details: Vec<UtxoDetail> = data
            .unspent
            .iter()
            .map(|u| UtxoDetail {
                txid: u.txid.clone(),
                index: u.vout,
                satoshis: u.satoshis,
                height: u.blockheight,
            })
            .collect();

        // Check if specific outpoint is a UTXO ("txid.vout")
        let is_utxo = match outpoint.and_then(|o| o.split_once('.')) {
            Some((op_txid, op_vout)) => {
                let op_vout: u32 = op_vout.parse().unwrap_or(u32::MAX);
                details
                    .iter()
                    .any(|d| d.txid == op_txid && d.index == op_vout)
            }
            None => !details.is_empty(),
        };

        if !is_utxo && details.len() >= BITAILS_UNSPENT_PAGE {
            return Ok(could_not_look(format!(
                "the unspent list holds {} entries and may be one page of more",
                details.len()
            )));
        }

        Ok(GetUtxoStatusResult {
            name: "Bitails".to_string(),
            status: "success".to_string(),
            is_utxo: Some(is_utxo),
            details,
            error: None,
        })
    }

    /// The unspent outputs Bitails lists under a script: LEADS for
    /// `Services::get_utxo_leads`, never a verdict.
    ///
    /// `GET scripthash/{hash}/unspent?limit=1000&from={offset}`: Bitails
    /// pages by offset and says nothing of more, so a full page (1000) is
    /// followed by the next and a shorter one ends the list (probed
    /// 2026-10-22, read-only: a script with 2,719 unspent outputs came as
    /// 1000, 1000 and 719). This assumes Bitails honours `limit=1000`, which
    /// rests on that one probe: a page it capped below the limit would read
    /// as the end, so a first page shorter than the limit is the end of the
    /// list. Each page goes through the gate, at most [`LEAD_PAGES_MAX`]
    /// pages; when the last of them is full, one more question
    /// (`limit=1&from=10000`, through the gate) tells a list of exactly
    /// 10,000 (an empty answer: complete) from a longer one (anything else,
    /// a fault included: cut short). On the first page a non-200 is a fault
    /// (`HTTP <code>`: a 5xx stays transient); a later page that could not
    /// be read cuts the list short; a page that was read and does not parse
    /// is a malformed answer.
    pub async fn list_script_unspent(
        &self,
        output: &str,
        output_format: Option<GetUtxoStatusOutputFormat>,
    ) -> Result<UnspentPages> {
        let script_hash = crate::services::traits::convert_script_hash(output, output_format)?;
        let mut list = UnspentPages::default();
        for page in 0..LEAD_PAGES_MAX {
            let url = format!(
                "{}scripthash/{}/unspent?limit={}&from={}",
                self.base_url,
                script_hash,
                BITAILS_LEAD_PAGE,
                page * BITAILS_LEAD_PAGE
            );
            if let Err(e) = self.gate.admit() {
                return list.unread(page, e);
            }
            let response = match self
                .client
                .get(&url)
                .headers(self.headers.clone())
                .send()
                .await
            {
                Ok(response) => response,
                Err(e) => {
                    let fault = Error::NetworkError(format!("Request failed: {}", e));
                    return list.unread(page, fault);
                }
            };
            if let Err(e) = self.gate.check(response.status(), response.headers()) {
                return list.unread(page, e);
            }
            if response.status() != StatusCode::OK {
                let fault = Error::ServiceError(format!(
                    "Bitails unspent list: HTTP {}",
                    response.status()
                ));
                return list.unread(page, fault);
            }
            let body = match response.bytes().await {
                Ok(body) => body,
                Err(e) => {
                    let fault = Error::NetworkError(format!("Unspent set read failed: {}", e));
                    return list.unread(page, fault);
                }
            };
            let data: BitailsUnspentResponse = serde_json::from_slice(&body)
                .map_err(|e| Error::ServiceError(format!("Failed to parse unspent set: {}", e)))?;
            let full = data.unspent.len() >= BITAILS_LEAD_PAGE;
            list.details.extend(data.unspent.iter().map(|u| UtxoDetail {
                txid: u.txid.clone(),
                index: u.vout,
                satoshis: u.satoshis,
                height: u.blockheight,
            }));
            if !full {
                return Ok(list);
            }
        }
        if self.lists_past_the_cap(&script_hash).await {
            return Ok(list.capped());
        }
        Ok(list)
    }

    /// Whether Bitails lists anything past the page cap's last output:
    /// `false` only for a 200 whose list is empty; any other answer, or a
    /// question the gate holds back, is `true` (the list is cut short).
    async fn lists_past_the_cap(&self, script_hash: &str) -> bool {
        let url = format!(
            "{}scripthash/{}/unspent?limit=1&from={}",
            self.base_url,
            script_hash,
            LEAD_PAGES_MAX * BITAILS_LEAD_PAGE
        );
        if self.gate.admit().is_err() {
            return true;
        }
        let Ok(response) = self
            .client
            .get(&url)
            .headers(self.headers.clone())
            .send()
            .await
        else {
            return true;
        };
        if self
            .gate
            .check(response.status(), response.headers())
            .is_err()
            || response.status() != StatusCode::OK
        {
            return true;
        }
        let Ok(body) = response.bytes().await else {
            return true;
        };
        !matches!(
            serde_json::from_slice::<BitailsUnspentResponse>(&body),
            Ok(data) if data.unspent.is_empty()
        )
    }

    // =========================================================================
    // Script Hash History
    // =========================================================================

    /// Get transaction history for a script hash.
    ///
    /// Break-glass (Rule 28, T14): a chain scan, every transaction that
    /// touched a script. No header, proof or index of ours answers it and
    /// no wallet path needs it; built only under `break-glass-script-history`.
    #[cfg(feature = "break-glass-script-history")]
    pub async fn get_script_hash_history(&self, hash: &str) -> Result<GetScriptHashHistoryResult> {
        validate_script_hash(hash)?;

        // Reverse hash from LE to BE
        let hash_bytes = hex::decode(hash)
            .map_err(|e| Error::InvalidArgument(format!("Invalid hash hex: {}", e)))?;
        let reversed: Vec<u8> = hash_bytes.into_iter().rev().collect();
        let hash_be = hex::encode(&reversed);

        let url = format!("{}address/scripthash/{}/history", self.base_url, hash_be);

        self.gate.admit()?;

        let response = self
            .client
            .get(&url)
            .headers(self.headers.clone())
            .send()
            .await
            .map_err(|e| Error::NetworkError(format!("Request failed: {}", e)))?;

        self.gate.check(response.status(), response.headers())?;

        match response.status() {
            StatusCode::OK => {
                let data: Vec<BitailsHistoryItem> = response
                    .json()
                    .await
                    .or_door(|e| Error::ServiceError(format!("Failed to parse history: {}", e)))?;

                let history = data
                    .into_iter()
                    .map(|h| ScriptHistoryItem {
                        txid: h.txid,
                        height: h.height,
                    })
                    .collect();

                Ok(GetScriptHashHistoryResult {
                    name: "Bitails".to_string(),
                    status: "success".to_string(),
                    error: None,
                    history,
                })
            }
            StatusCode::NOT_FOUND => Ok(GetScriptHashHistoryResult {
                name: "Bitails".to_string(),
                status: "success".to_string(),
                error: None,
                history: Vec::new(),
            }),
            status => Err(Error::ServiceError(format!(
                "getScriptHashHistory failed with status {}",
                status
            ))),
        }
    }

    // =========================================================================
    // Transaction Status
    // =========================================================================

    /// Get status for multiple transaction IDs.
    ///
    /// Break-glass (Rule 28, T12): is a transaction mined, known to the
    /// mempool, or unknown. "Mined" is a proof we hold or a broadcaster
    /// pushes; "known to the mempool" and "unknown" have no header or proof
    /// answer, so the explorers are asked, each the other's fallback.
    ///
    /// The tip is not read here (T15): the header service holds it. A
    /// transaction this index places in a block is reported at depth 1, "in
    /// a block by this index's word"; the proof, checked against the header
    /// service's root, is what says mined.
    ///
    /// A document about another txid is no word about this one: it is left
    /// out. A fault stops the batch, as at BananaBlocks: the txids not yet
    /// looked at are left out, and a batch where nothing was looked at is
    /// the fault.
    pub async fn get_status_for_txids(&self, txids: &[String]) -> Result<GetStatusForTxidsResult> {
        let mut results = Vec::new();
        let mut heard = Vec::new();
        let mut fault: Option<Error> = None;

        for (looked_at, txid) in txids.iter().enumerate() {
            let (status, depth, answer) = match self.get_tx_info(txid).await {
                Ok(None) => ("unknown", None, ByIdAnswer::DoesNotHaveIt),
                Ok(Some(info)) if !info.txid.eq_ignore_ascii_case(txid) => continue,
                Ok(Some(info)) if info.block_height.is_some() => (
                    "mined",
                    Some(1),
                    ByIdAnswer::of_explorer(StatusWord::ExplorerMined),
                ),
                Ok(Some(_)) => (
                    "known",
                    Some(0),
                    ByIdAnswer::of_explorer(StatusWord::ExplorerHasIt),
                ),
                Err(e) if looked_at == 0 => return Err(e),
                Err(e) => {
                    fault = Some(e);
                    break;
                }
            };
            heard.push(Heard {
                txid: txid.clone(),
                instance: "Bitails".to_string(),
                answer,
            });
            results.push(TxStatusDetail::new(txid.clone(), status, depth));
        }

        Ok(GetStatusForTxidsResult {
            heard,
            name: "Bitails".to_string(),
            status: "success".to_string(),
            error: fault.map(|e| format!("stopped early: {}", e)),
            results,
        })
    }

    /// Get transaction info.
    ///
    /// The request behind `get_status_for_txids` (Rule 28, T12; the
    /// break-glass reason is written there).
    async fn get_tx_info(&self, txid: &str) -> Result<Option<BitailsTxInfo>> {
        let url = format!("{}tx/{}", self.base_url, txid);

        self.gate.admit()?;

        let response = self
            .client
            .get(&url)
            .headers(self.headers.clone())
            .send()
            .await
            .map_err(|e| Error::NetworkError(format!("Request failed: {}", e)))?;

        self.gate.check(response.status(), response.headers())?;

        match response.status() {
            StatusCode::OK => {
                let data: BitailsTxInfo = response
                    .json()
                    .await
                    .or_door(|e| Error::ServiceError(format!("Failed to parse tx info: {}", e)))?;
                Ok(Some(data))
            }
            StatusCode::NOT_FOUND => Ok(None),
            status => Err(Error::ServiceError(format!(
                "getTxInfo failed with status {}",
                status
            ))),
        }
    }
}

// =============================================================================
// API Response Types
// =============================================================================

#[derive(Debug, Deserialize, Serialize)]
struct BitailsTscProof {
    index: u32,
    #[serde(rename = "txOrId")]
    tx_or_id: String,
    target: String,
    nodes: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct BitailsBroadcastResult {
    txid: Option<String>,
    error: Option<BitailsBroadcastError>,
}

#[derive(Debug, Deserialize)]
struct BitailsBroadcastError {
    /// The node's error code, as text: the answer carries it as a JSON
    /// number (`-27`) or as a string (`"-27"`), and both are read.
    #[serde(deserialize_with = "code_as_text")]
    code: String,
    #[serde(default)]
    message: String,
}

impl BitailsBroadcastError {
    /// Whether the node says, as it writes it, that it has the transaction
    /// already ([`node_word::takes`]).
    fn takes(&self) -> bool {
        match self.code.as_str() {
            error_codes::ALREADY_IN_MEMPOOL => true,
            error_codes::DOUBLE_SPEND_OR_MISSING_INPUTS | error_codes::REJECTED => {
                node_word::takes(&self.message)
            }
            _ => false,
        }
    }

    /// Whether Bitails' node holds the transaction it answered this for.
    /// The node's word is an error with one of the codes the node's
    /// `sendrawtransaction` gives a transaction, AND a text that is the
    /// node's refusal ([`node_word`]): under those codes an empty text, or
    /// one that is no refusal the crate knows, says nothing of what the node
    /// holds. Any other code (`ECONNREFUSED`, `ECONNRESET`, a code of
    /// another error) is a fault of the call.
    fn holding(&self) -> Holding {
        match self.code.as_str() {
            error_codes::ALREADY_IN_MEMPOOL => Holding::Holds,
            error_codes::DOUBLE_SPEND_OR_MISSING_INPUTS | error_codes::REJECTED => {
                if node_word::has_it(&self.message) {
                    Holding::Holds
                } else if node_word::refuses(&self.message) {
                    Holding::DoesNotHold
                } else {
                    Holding::NotKnown
                }
            }
            _ => Holding::NotKnown,
        }
    }
}

/// A broadcast error's `code`, a JSON number or a string, as text.
fn code_as_text<'de, D>(deserializer: D) -> std::result::Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    match serde_json::Value::deserialize(deserializer)? {
        serde_json::Value::String(code) => Ok(code),
        serde_json::Value::Number(code) => Ok(code.to_string()),
        other => Err(serde::de::Error::custom(format!(
            "a broadcast error code that is neither a number nor a string: {other}"
        ))),
    }
}

#[cfg(feature = "break-glass-script-history")]
#[derive(Debug, Deserialize)]
struct BitailsHistoryItem {
    txid: String,
    height: Option<u32>,
}

/// A block by hash: the raw 80-byte header hex and the height.
#[derive(Debug, Deserialize)]
struct BitailsBlock {
    height: u32,
    header: String,
}

/// The unspent set of a script hash. `unspent` is required: a body without
/// it is a parse fault ("could not look"), never an empty set.
#[derive(Debug, Deserialize)]
struct BitailsUnspentResponse {
    unspent: Vec<BitailsUnspentItem>,
}

#[derive(Debug, Deserialize)]
struct BitailsUnspentItem {
    txid: String,
    vout: u32,
    satoshis: u64,
    blockheight: Option<u32>,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize)]
struct BitailsTxInfo {
    txid: String,
    #[serde(rename = "blockHash")]
    block_hash: Option<String>,
    #[serde(rename = "blockHeight")]
    block_height: Option<u32>,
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
        serde_json::Value::String("Bitails".to_string()),
    );
    note.insert(
        "when".to_string(),
        serde_json::Value::String(chrono::Utc::now().to_rfc3339()),
    );
    note
}

/// Parse 80-byte block header.
/// Parse an 80-byte header, bound to the block hash it was asked for by:
/// the double SHA-256 of the bytes, reversed, must be `hash`.
fn parse_block_header(data: &[u8], hash: &str) -> Result<BlockHeader> {
    if data.len() != 80 {
        return Err(Error::ValidationError(format!(
            "Invalid header length: {}",
            data.len()
        )));
    }

    let mut computed = sha256d(data);
    computed.reverse();
    let computed = hex::encode(computed);
    if !computed.eq_ignore_ascii_case(hash) {
        return Err(Error::ValidationError(format!(
            "header bytes hash to {}, not the block hash asked for ({})",
            computed, hash
        )));
    }

    let version = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
    let previous_hash = hex::encode(data[4..36].iter().rev().copied().collect::<Vec<u8>>());
    let merkle_root = hex::encode(data[36..68].iter().rev().copied().collect::<Vec<u8>>());
    let time = u32::from_le_bytes([data[68], data[69], data[70], data[71]]);
    let bits = u32::from_le_bytes([data[72], data[73], data[74], data[75]]);
    let nonce = u32::from_le_bytes([data[76], data[77], data[78], data[79]]);

    Ok(BlockHeader {
        version,
        previous_hash,
        merkle_root,
        time,
        bits,
        nonce,
        hash: hash.to_string(),
        height: 0, // Not in the 80 bytes; the caller sets it
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bitails_url_construction() {
        let bitails = Bitails::new(Chain::Main, BitailsConfig::default()).unwrap();
        assert_eq!(bitails.base_url, BITAILS_MAINNET_URL);

        let bitails = Bitails::new(Chain::Test, BitailsConfig::default()).unwrap();
        assert_eq!(bitails.base_url, BITAILS_TESTNET_URL);
    }

    #[test]
    fn test_config_with_api_key() {
        let config = BitailsConfig::with_api_key("test-key");
        assert_eq!(config.api_key, Some("test-key".to_string()));
    }

    #[test]
    fn test_parse_block_header() {
        // Genesis block header (mainnet)
        let header_hex = "0100000000000000000000000000000000000000000000000000000000000000000000003ba3edfd7a7b12b27ac72c3e67768f617fc81bc3888a51323a9fb8aa4b1e5e4a29ab5f49ffff001d1dac2b7c";
        let header_bytes = hex::decode(header_hex).unwrap();
        let hash = "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f";

        let header = parse_block_header(&header_bytes, hash).unwrap();

        assert_eq!(header.version, 1);
        assert_eq!(header.nonce, 2083236893);
        assert_eq!(header.hash, hash);
    }

    #[test]
    fn an_api_key_no_header_can_carry_is_refused_when_the_provider_is_built() {
        let build = |key: &str| {
            let config = BitailsConfig {
                api_key: Some(key.to_string()),
                ..Default::default()
            };
            Bitails::new(Chain::Main, config)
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
        assert_eq!(built.headers["Authorization"], "key-7f");
        assert!(!build("").unwrap().headers.contains_key("Authorization"));
    }
}
