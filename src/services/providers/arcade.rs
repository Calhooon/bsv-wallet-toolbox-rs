//! Arcade V2 (Teranode broadcaster) service provider.
//!
//! Arcade V2 (github.com/bsv-blockchain/arcade) is the next-generation BSV
//! transaction broadcaster for Teranode. It differs from classic ARC in three
//! load-bearing ways (all empirically verified against the live endpoint):
//!
//! 1. **EF-only submit** — Arcade rejects ALL BEEF flavors (V1, V2, Atomic) and
//!    raw transactions whose inputs it can't source. Every unmined transaction in
//!    a BEEF's ancestry must be individually converted to Extended Format
//!    (BRC-30) and submitted (dependency order; Arcade dedupes re-submissions).
//!    See [`beef_to_ef_batch`].
//! 2. **Always-async** — submit returns `202 RECEIVED`; there is no
//!    `X-WaitForStatus`. Verdicts arrive later via SSE (`GET
//!    /events?callbackToken=`), webhooks (`X-CallbackUrl`, public-HTTPS-only),
//!    or polling (`GET /tx/{txid}`).
//! 3. **Per-token SSE stream** — submitting with `X-CallbackToken` +
//!    `X-FullStatusUpdates: true` scopes an SSE stream that replays all
//!    non-terminal statuses on a fresh connect (race-free) and supports
//!    `Last-Event-ID` resume. See [`ArcadeSseClient`].
//!
//! Arcade is also a READ path. `GET /tx/{txid}` answers `MINED` with
//! `blockHeight`, `blockHash` and `merklePath` (BUMP) for a mined
//! transaction, so [`Arcade::get_merkle_path`] serves proofs and
//! [`Arcade::get_status_for_txids`] serves batch triage from our own
//! broadcaster instead of a third-party indexer. Both are registered FIRST in
//! their service collections when Arcade is configured, with WhatsOnChain and
//! Bitails kept behind them as failover.
//!
//! Status lifecycle: `RECEIVED → SENT_TO_NETWORK → ACCEPTED_BY_NETWORK →
//! SEEN_ON_NETWORK → SEEN_MULTIPLE_NODES → MINED`; fatal statuses are
//! `REJECTED` and `DOUBLE_SPEND_ATTEMPTED`. Gate spendability on
//! `SEEN_ON_NETWORK` (~3s, reliable); `SEEN_MULTIPLE_NODES` is erratic (>20s
//! observed) and should only ever be treated as an async upgrade.
//!
//! # Configuration
//!
//! Arcade mode is an **explicit** configuration choice — the toolbox never
//! guesses from URL substrings. Set
//! [`ServicesOptions::with_arcade`](crate::services::ServicesOptions::with_arcade)
//! (which sets `arcade_v2 = true`) to register the Arcade broadcaster as the
//! first postBeef provider.

use crate::services::broadcast_memory::HeldAncestors;
use crate::services::post_answer::{
    txids_or_none, ByIdAnswer, Heard, PostAnswer, PostAnswers, Posted, Said, StatusWord, Tally,
};
use crate::services::providers::arc::{status_codes, taken_by_word};
use crate::services::providers::http_client::{self, AnswerRead, Client};
use bsv_rs::transaction::MerklePath;
use futures::StreamExt;
use reqwest::header::{HeaderMap, HeaderValue};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::time::Duration;

use crate::services::traits::{
    BlockHeader, GetMerklePathResult, GetStatusForTxidsResult, Holding, PostBeefDelivery,
    PostBeefResult, PostTxResultForTxid, TakenBy, TxStatusDetail, POST_BEEF_NOTHING_SENT,
    TX_STATUS_ORPHAN,
};
use crate::{Error, Result};

/// How many `GET /tx/{txid}` status calls a batch triage runs at once.
///
/// Arcade answers a single-txid status in a few milliseconds; the bound is
/// there to keep a several-hundred-txid wallet from opening a connection per
/// transaction, not because Arcade is fragile.
pub const ARCADE_STATUS_CONCURRENCY: usize = 8;

/// How long the member reads after one accepted `/txs` batch may take, all
/// of them together ([`ARCADE_STATUS_CONCURRENCY`] at once): the longest a
/// caller waits after Arcade took the batch.
///
/// A status answer takes milliseconds, so five seconds is room for a slow
/// one (and is the shortest timeout the adaptive ladder allows), while the
/// caller holds the wallet's spend lock for no longer than that. A member
/// not read in time has no entry; its status is read on the usual roads.
pub const ARCADE_MEMBER_READ_DEADLINE: Duration = Duration::from_secs(5);

/// Live Arcade V2 mainnet endpoint (verified 2026-07-10).
pub const ARCADE_V2_MAINNET: &str = "https://arcade-v2-us-1.bsvblockchain.tech";

/// Arcade transaction statuses, in lifecycle order (arcade@1ae1208
/// `models/transaction.go:89-114`, the whole enumeration). Arcade has no
/// ORPHAN status and no `MINED_IN_STALE_BLOCK`; those are ARC's.
pub mod statuses {
    /// The status is unknown (declared; no writer at arcade@1ae1208).
    pub const UNKNOWN: &str = "UNKNOWN";
    /// Accepted by Arcade, queued for propagation.
    pub const RECEIVED: &str = "RECEIVED";
    /// Sent to the Teranode network.
    pub const SENT_TO_NETWORK: &str = "SENT_TO_NETWORK";
    /// Accepted by the network.
    pub const ACCEPTED_BY_NETWORK: &str = "ACCEPTED_BY_NETWORK";
    /// Seen on the network (~3s after submit; the reliable spendability gate).
    pub const SEEN_ON_NETWORK: &str = "SEEN_ON_NETWORK";
    /// Seen by multiple nodes (erratic timing — async upgrade only).
    pub const SEEN_MULTIPLE_NODES: &str = "SEEN_MULTIPLE_NODES";
    /// No network verdict after the fast path's attempts; parked for a
    /// durable rebroadcast (retryable).
    pub const PENDING_RETRY: &str = "PENDING_RETRY";
    /// In a block; Arcade is building the BUMP from its STUMP (declared; no
    /// writer at arcade@1ae1208).
    pub const STUMP_PROCESSING: &str = "STUMP_PROCESSING";
    /// Mined into a block. The webhook payload for this status carries
    /// `blockHash`, `blockHeight` and `merklePath`.
    pub const MINED: &str = "MINED";
    /// Mined and past Arcade's depth; the push carries the path as for MINED.
    pub const IMMUTABLE: &str = "IMMUTABLE";
    /// Fatal: rejected. The ARC code rides in the body's `status`: 466 a
    /// conflict, 476 non-final and retryable.
    pub const REJECTED: &str = "REJECTED";
    /// Fatal: double spend attempted.
    pub const DOUBLE_SPEND_ATTEMPTED: &str = "DOUBLE_SPEND_ATTEMPTED";
}

/// Rank an Arcade status within the lifecycle (higher = further along).
/// Fatal statuses rank 0 — compare with [`is_fatal_status`] first.
pub fn arcade_status_rank(status: &str) -> u8 {
    match status.trim().to_ascii_uppercase().as_str() {
        statuses::RECEIVED => 1,
        statuses::SENT_TO_NETWORK => 2,
        statuses::ACCEPTED_BY_NETWORK => 3,
        statuses::SEEN_ON_NETWORK => 4,
        statuses::SEEN_MULTIPLE_NODES => 5,
        statuses::MINED => 6,
        statuses::IMMUTABLE => 7,
        _ => 0,
    }
}

/// Whether an Arcade status is terminal-fatal (do not build on this tx).
pub fn is_fatal_status(status: &str) -> bool {
    matches!(
        arcade_verdict(status),
        ArcadeVerdict::Rejected | ArcadeVerdict::Conflict
    )
}

/// What one Arcade status word says, the ONE judgment every surface of this
/// client applies (the submit answer, the status document, the SSE frame and
/// the webhook body).
///
/// The rule (bsv-stack-lean P0-2b): REJECTED, DOUBLE_SPEND_ATTEMPTED (a
/// conflict) and any word containing ORPHAN fail; every other word Arcade
/// defines is accepted as the hint it is; a word Arcade does not define, an
/// empty word or none is an invalid response. Letter case is ignored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArcadeVerdict {
    /// Arcade holds it, the network may not yet: `RECEIVED`,
    /// `SENT_TO_NETWORK`, `ACCEPTED_BY_NETWORK`.
    Pending,
    /// Arcade holds it with no network verdict: `UNKNOWN`, `PENDING_RETRY`.
    Parked,
    /// The network holds it: `SEEN_ON_NETWORK`, `SEEN_MULTIPLE_NODES`.
    Seen,
    /// In a block, the proof not built yet: `STUMP_PROCESSING`.
    InBlock,
    /// Mined, the proof is the body's path: `MINED`, `IMMUTABLE`.
    Mined,
    /// `REJECTED`.
    Rejected,
    /// `DOUBLE_SPEND_ATTEMPTED`.
    Conflict,
    /// Any word containing `ORPHAN` (none is Arcade's; ARC's
    /// `SEEN_IN_ORPHAN_MEMPOOL`): the parents are missing from the view.
    Orphan,
    /// A word Arcade does not define, or none: an invalid response, never a
    /// success and never a verdict on the transaction.
    Invalid,
}

/// Judge one Arcade status word; see [`ArcadeVerdict`].
pub fn arcade_verdict(tx_status: &str) -> ArcadeVerdict {
    let word = tx_status.trim().to_ascii_uppercase();
    if word.contains("ORPHAN") {
        return ArcadeVerdict::Orphan;
    }
    match word.as_str() {
        statuses::RECEIVED | statuses::SENT_TO_NETWORK | statuses::ACCEPTED_BY_NETWORK => {
            ArcadeVerdict::Pending
        }
        statuses::UNKNOWN | statuses::PENDING_RETRY => ArcadeVerdict::Parked,
        statuses::SEEN_ON_NETWORK | statuses::SEEN_MULTIPLE_NODES => ArcadeVerdict::Seen,
        statuses::STUMP_PROCESSING => ArcadeVerdict::InBlock,
        statuses::MINED | statuses::IMMUTABLE => ArcadeVerdict::Mined,
        statuses::REJECTED => ArcadeVerdict::Rejected,
        statuses::DOUBLE_SPEND_ATTEMPTED => ArcadeVerdict::Conflict,
        _ => ArcadeVerdict::Invalid,
    }
}

/// What a status document or a submit answer of Arcade's says. A word that
/// Arcade does not define is [`StatusWord::Undefined`], though ARC defines
/// it: no take is read from it. A refusing one stays what it says.
fn arcade_said(
    word: &str,
    text: Option<&str>,
    code: Option<u16>,
    competing_txs: Option<&[String]>,
) -> Said {
    let mut said = Said::of_status(word, text, code, competing_txs);
    if arcade_verdict(word) == ArcadeVerdict::Invalid {
        said.word = said.word.map(|w| match w {
            refusing if refusing.is_refusal() => refusing,
            undefined @ StatusWord::Undefined(_) => undefined,
            _ => StatusWord::Undefined(word.trim().to_ascii_uppercase()),
        });
    }
    said
}

/// Arcade's reorg-correction markers in `extraInfo` (arcade@1ae1208
/// `models/transaction.go:319-332`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArcadeReorgMarker {
    /// `reorg_reanchor` on a MINED: re-anchored to the active block at its
    /// height; the body carries the new path.
    Reanchor,
    /// `reorg_unmined` on a SEEN_ON_NETWORK: reverted out of an orphaned
    /// block.
    Unmined,
}

/// Read a reorg marker from `extraInfo`. Either marker is a HINT that
/// schedules a re-ask, never a status change by itself: only a path checked
/// against our own headers moves a proof.
pub fn arcade_reorg_marker(extra_info: Option<&str>) -> Option<ArcadeReorgMarker> {
    match extra_info.map(str::trim) {
        Some("reorg_reanchor") => Some(ArcadeReorgMarker::Reanchor),
        Some("reorg_unmined") => Some(ArcadeReorgMarker::Unmined),
        _ => None,
    }
}

/// The ARC code Arcade puts in a body's `status` for a non-final
/// transaction: nothing persisted, retryable once the lock time passes
/// (arcade@1ae1208 `errors/errors.go:54-60`, `services/api_server/
/// handlers.go:899-925`; a peer's non-final line, `services/propagation/
/// propagator.go:1891-1896, 1926-1928`).
pub const ARCADE_CODE_NON_FINAL: u16 = 476;

/// The ARC code Arcade puts on a REJECTED row whose input a competing or
/// confirmed transaction owns (arcade@1ae1208 `services/propagation/
/// propagator.go:1897-1903, 1929-1934`).
pub const ARCADE_CODE_CONFLICT: u16 = 466;

/// Configuration for the Arcade V2 provider.
#[derive(Debug, Clone, Default)]
pub struct ArcadeConfig {
    /// Public-HTTPS webhook URL for async status POSTs (`X-CallbackUrl`).
    /// Arcade is SSRF-guarded: plain localhost URLs are rejected server-side.
    /// The MINED webhook payload includes the merkle path.
    pub callback_url: Option<String>,

    /// Token sent as `X-CallbackToken`. Authenticates the webhook AND scopes
    /// the `GET /events?callbackToken=` SSE stream.
    pub callback_token: Option<String>,

    /// Skip Arcade-side fee validation (`X-SkipFeeValidation`).
    pub skip_fee_validation: bool,

    /// Skip Arcade-side script validation (`X-SkipScriptValidation`).
    pub skip_script_validation: bool,

    /// Additional headers to include on submits.
    pub headers: Option<HashMap<String, String>>,

    /// Request timeout in seconds for submit/status calls (not SSE).
    pub timeout_secs: Option<u64>,
}

impl ArcadeConfig {
    /// Create a config with a callback token (SSE scoping).
    pub fn with_callback_token(token: impl Into<String>) -> Self {
        Self {
            callback_token: Some(token.into()),
            ..Default::default()
        }
    }

    /// Set the webhook callback URL (must be public HTTPS).
    pub fn with_callback_url(mut self, url: impl Into<String>) -> Self {
        self.callback_url = Some(url.into());
        self
    }
}

/// Arcade V2 service provider (EF-only broadcaster).
pub struct Arcade {
    client: Client,
    /// The client of every submit: one request a call
    /// ([`http_client::posting_client`]).
    post_client: Client,
    name: String,
    url: String,
    callback_token: Option<String>,
    /// The headers of every submit, built from the config.
    submit_headers: HeaderMap,
    /// The headers of every read, built from the config.
    read_headers: HeaderMap,
}

impl Arcade {
    /// Create a new Arcade V2 provider.
    pub fn new(
        url: impl Into<String>,
        config: Option<ArcadeConfig>,
        name: Option<&str>,
    ) -> Result<Self> {
        let url = url.into();
        let config = config.unwrap_or_default();

        let timeout = config.timeout_secs.unwrap_or(30);
        let timeout = Duration::from_secs(timeout);
        let client = http_client::door_client(timeout, http_client::STATUS_ANSWER_MAX_BYTES)?;
        let post_client =
            http_client::posting_client(timeout, http_client::STATUS_ANSWER_MAX_BYTES)?;

        let name = name.unwrap_or("ArcadeV2").to_string();
        Ok(Self {
            client,
            post_client,
            submit_headers: Self::submit_headers_of(&name, &config)?,
            read_headers: Self::read_headers_of(&name, &config)?,
            name,
            url: url.trim_end_matches('/').to_string(),
            callback_token: config.callback_token,
        })
    }

    /// This provider, its submits made with `client`.
    #[cfg(test)]
    pub(crate) fn posting_with(mut self, client: Client) -> Self {
        self.post_client = client;
        self
    }

    /// Create a provider for the live mainnet endpoint.
    pub fn mainnet(config: Option<ArcadeConfig>) -> Result<Self> {
        Self::new(ARCADE_V2_MAINNET, config, Some("ArcadeV2"))
    }

    /// Get the provider name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Base URL (no trailing slash).
    pub fn url(&self) -> &str {
        &self.url
    }

    /// The configured callback token, if any.
    pub fn callback_token(&self) -> Option<&str> {
        self.callback_token.as_deref()
    }

    /// The headers of submit requests, from the config. A value a header
    /// cannot carry is refused.
    fn submit_headers_of(name: &str, config: &ArcadeConfig) -> Result<HeaderMap> {
        let on = HeaderValue::from_static("true");
        let mut headers = HeaderMap::new();
        headers.insert(
            "Content-Type",
            HeaderValue::from_static("application/octet-stream"),
        );
        // REQUIRED to receive non-terminal statuses (SEEN_ON_NETWORK etc.) on
        // the SSE stream / webhook. Default delivers terminal statuses only.
        headers.insert("X-FullStatusUpdates", on.clone());
        if let Some(url) = &config.callback_url {
            let url = http_client::configured_header(name, "callback URL", url)?;
            headers.insert("X-CallbackUrl", url);
        }
        if config.skip_fee_validation {
            headers.insert("X-SkipFeeValidation", on.clone());
        }
        if config.skip_script_validation {
            headers.insert("X-SkipScriptValidation", on);
        }
        // Last, so that a configured extra header stands over the above.
        headers.extend(Self::read_headers_of(name, config)?);
        Ok(headers)
    }

    /// The headers of read requests (`GET /tx/{txid}`), from the config.
    ///
    /// The same authentication the broadcaster sends: the `X-CallbackToken`
    /// and any additional configured headers (where an API key or
    /// `Authorization` lives). Submit-only headers (content type, status
    /// verbosity, validation skips, callback URL) have no meaning on a GET
    /// and are not sent.
    fn read_headers_of(name: &str, config: &ArcadeConfig) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        if let Some(token) = &config.callback_token {
            let token = http_client::configured_header(name, "callback token", token)?;
            headers.insert("X-CallbackToken", token);
        }
        http_client::add_configured_headers(&mut headers, name, config.headers.as_ref())?;
        Ok(headers)
    }

    /// Post a BEEF by converting its unproven ancestry to EF and submitting.
    ///
    /// - Multiple unproven txs → binary-concatenated EF to `POST /txs`
    ///   (`application/octet-stream`; the ONLY format `/txs` accepts).
    /// - Single unproven tx → binary EF to `POST /tx`.
    /// - Nothing unproven → nothing to submit (success, noted).
    ///
    /// Arcade responds `202` and dedupes ancestors (`duplicates` count).
    ///
    /// The full batch every time (no seen set); see [`Arcade::post_beef_seen`]
    /// for the reduced send a broadcast memory enables.
    pub async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<PostBeefResult> {
        self.post_beef_seen(beef, txids, &HashSet::new())
            .await
            .map(|(result, _)| result)
    }

    /// [`Arcade::post_beef`] with this Arcade's seen set (txids it already
    /// accepted or reported, or that are mined, from a
    /// [`BroadcastMemory`](crate::services::BroadcastMemory)): unproven
    /// transactions in `seen` stay out of the EF batch, the subject is always
    /// sent ([`beef_to_ef_batch_skipping`]).
    ///
    /// If Arcade refuses the reduced batch for what reads as a missing parent
    /// (a 4xx whose text matches [`missing_parent_hint`], or a `REJECTED`
    /// verdict, which is also how Arcade surfaces mempool orphans), the full
    /// batch is sent ONCE more and the fallback is logged. The verdict
    /// handling stays asynchronous (SSE / webhook / polling) exactly as for
    /// a full submit.
    ///
    /// Returns the result plus the [`PostBeefDelivery`]: bytes actually sent,
    /// whether the send was reduced, and every txid the batch handed Arcade
    /// (all of them on a `202`; `/txs` duplicates are txids Arcade already
    /// had).
    pub async fn post_beef_seen(
        &self,
        beef: &[u8],
        txids: &[String],
        seen: &HashSet<String>,
    ) -> Result<(PostBeefResult, PostBeefDelivery)> {
        let held = HeldAncestors {
            seen: seen.clone(),
            ..HeldAncestors::default()
        };
        self.post_beef_held(beef, txids, &held).await
    }

    /// [`Arcade::post_beef_seen`] with the ancestors this Arcade already
    /// accepted by name (`held.accepted`): they are sent, and their status
    /// is not read again after the batch.
    pub(crate) async fn post_beef_held(
        &self,
        beef: &[u8],
        txids: &[String],
        held: &HeldAncestors,
    ) -> Result<(PostBeefResult, PostBeefDelivery)> {
        let mut result = PostBeefResult {
            answers: Default::default(),
            name: self.name.clone(),
            status: "success".to_string(),
            txid_results: Vec::new(),
            error: None,
            notes: Vec::new(),
        };
        let mut delivery = PostBeefDelivery::default();

        // Timing is logged at info: where a wallet's broadcast spends its time
        // (EF conversion vs the Arcade round trip) is the number a caller
        // waits on, so it must be observable without a debugger.
        let submit_started = std::time::Instant::now();
        let batch = match beef_to_ef_batch_skipping(beef, &held.seen) {
            Ok(b) => b,
            Err(e) => {
                // Can't convert: report a service error so the caller can fail
                // over to a BEEF-capable provider.
                result.status = "error".to_string();
                result
                    .notes
                    .push(make_note(&self.name, "postBeefEfConversionError"));
                let txid = txids.last().cloned().unwrap_or_default();
                result.txid_results.push(PostTxResultForTxid {
                    txid,
                    status: "error".to_string(),
                    double_spend: false,
                    orphan_mempool: false,
                    competing_txs: None,
                    data: Some(format!("EF conversion failed: {}", e)),
                    service_error: true,
                    taken_by: TakenBy::Broadcaster,
                    holding: Holding::NotKnown,
                    block_hash: None,
                    block_height: None,
                    notes: vec![make_note(&self.name, "postBeefEfConversionError")],
                });
                result.answers = PostAnswers::never_left(txids);
                return Ok((result, delivery));
            }
        };

        if batch.entries.is_empty() {
            // Every transaction in the BEEF carries a proof: nothing is
            // submitted, so no broadcaster answers and no entry is written
            // under a requested txid. The caller's own proof road decides.
            result.status = POST_BEEF_NOTHING_SENT.to_string();
            result.error = Some(
                "nothing sent: every transaction of the bundle carries its merkle path".to_string(),
            );
            result
                .notes
                .push(make_note(&self.name, "postBeefAllProven"));
            result.answers = PostAnswers::never_left(txids);
            return Ok((result, delivery));
        }

        let ef_ms = submit_started.elapsed().as_millis();
        delivery.reduced = !batch.skipped.is_empty();
        let mut delivered = batch;
        // What each try answered of each transaction it carried; one left
        // out of every try never left for this Arcade.
        let mut tally = Tally::default();
        let left_out = delivered.skipped.clone();
        let mut submit_outcome = self
            .submit_ef_batch(
                &delivered,
                ef_ms,
                delivery.reduced,
                &mut delivery,
                &mut tally,
            )
            .await;

        if delivery.reduced && reads_as_missing_parent(&submit_outcome) {
            match beef_to_ef_batch_skipping(beef, &HashSet::new()) {
                Ok(full) => {
                    tracing::warn!(
                        name = %self.name,
                        txid = %delivered.subject_txid,
                        skipped = delivered.skipped.len(),
                        refusal = %describe_outcome(&submit_outcome),
                        "Arcade refused the reduced EF batch (missing parent?); retrying once with the full batch"
                    );
                    result
                        .notes
                        .push(make_note(&self.name, "postBeefFallbackFull"));
                    delivery.fallback_full = true;
                    submit_outcome = self
                        .submit_ef_batch(&full, 0, false, &mut delivery, &mut tally)
                        .await;
                    delivered = full;
                }
                Err(e) => {
                    tracing::warn!(
                        name = %self.name,
                        txid = %delivered.subject_txid,
                        error = %e,
                        "Arcade: the full-batch fallback could not be built; reporting the reduced verdict"
                    );
                }
            }
        }
        let subject_txid = delivered.subject_txid.clone();
        result.answers = tally.finish(left_out.iter().chain(txids));

        match submit_outcome {
            Ok(SubmitOutcome::Accepted {
                note,
                named,
                taken_by,
            }) => {
                delivery.accepted_txids =
                    delivered.entries.iter().map(|e| e.txid.clone()).collect();
                result.notes.push(make_note(&self.name, &note));
                // An entry is written under a txid only from a status the
                // answer gives for that txid: `/tx` names one; a `/txs`
                // summary names none, so each posted member's own status
                // is read from this broadcaster right after the batch.
                if let Some(txid) = named {
                    result.txid_results.push(PostTxResultForTxid {
                        txid,
                        status: "success".to_string(),
                        double_spend: false,
                        orphan_mempool: false,
                        competing_txs: None,
                        data: Some(note.clone()),
                        service_error: false,
                        taken_by,
                        holding: Holding::Holds,
                        block_hash: None,
                        block_height: None,
                        notes: vec![make_note(&self.name, &note)],
                    });
                } else {
                    // A caller's own txids are always read; after a full
                    // resend so is every member, the memory being in doubt.
                    let read: Vec<String> = delivered
                        .entries
                        .iter()
                        .map(|e| e.txid.clone())
                        .filter(|txid| {
                            delivery.fallback_full
                                || !held.accepted.contains(txid)
                                || txids.contains(txid)
                        })
                        .collect();
                    self.read_members(read, &mut result).await;
                }
            }
            Ok(SubmitOutcome::Fatal {
                tx_status,
                double_spend,
                named,
            }) => {
                // Terminal-fatal verdict (REJECTED / DOUBLE_SPEND_ATTEMPTED)
                // for the txid the answer names: `status` carries the
                // explicit rejection marker. An answer naming no txid, or one
                // that was neither sent nor asked about, is a fault for the
                // subject, not its rejection.
                result.status = "error".to_string();
                result
                    .notes
                    .push(make_note(&self.name, "postBeefFatalStatus"));
                let named = named.filter(|named| *named == subject_txid || txids.contains(named));
                let unnamed = named.is_none();
                result.txid_results.push(PostTxResultForTxid {
                    txid: named.unwrap_or_else(|| subject_txid.clone()),
                    status: if unnamed {
                        "error".to_string()
                    } else {
                        crate::storage::broadcast::STATUS_REJECTED.to_string()
                    },
                    double_spend: double_spend && !unnamed,
                    orphan_mempool: false,
                    competing_txs: None,
                    data: Some(tx_status),
                    service_error: unnamed,
                    taken_by: TakenBy::Broadcaster,
                    holding: if unnamed {
                        Holding::NotKnown
                    } else if double_spend {
                        Holding::Holds
                    } else {
                        Holding::DoesNotHold
                    },
                    block_hash: None,
                    block_height: None,
                    notes: vec![make_note(&self.name, "postBeefFatalStatus")],
                });
            }
            Ok(SubmitOutcome::Orphan { tx_status, named }) => {
                // The parents are missing from Arcade's view: a failure, not a
                // verdict on the bytes; `classify_broadcast_results` keeps it
                // transient (orphan mempool).
                result.status = "error".to_string();
                result.notes.push(make_note(&self.name, "postBeefOrphan"));
                result.txid_results.push(PostTxResultForTxid {
                    txid: named.unwrap_or_else(|| subject_txid.clone()),
                    status: "error".to_string(),
                    double_spend: false,
                    orphan_mempool: true,
                    competing_txs: None,
                    data: Some(tx_status),
                    service_error: false,
                    taken_by: TakenBy::Broadcaster,
                    holding: Holding::Holds,
                    block_hash: None,
                    block_height: None,
                    notes: vec![make_note(&self.name, "postBeefOrphan")],
                });
            }
            Ok(SubmitOutcome::Rejected {
                code,
                detail,
                verdict,
                named,
            }) => {
                // HTTP-level rejection of the submission: definitive for the
                // one transaction a `/tx` request carried where it states a
                // verdict; either way Arcade keeps nothing of it. A refused
                // batch names none of its transactions: a fault for the
                // subject, not its rejection.
                result.status = "error".to_string();
                result.notes.push(make_note(&self.name, "postBeefRejected"));
                let unnamed = named.is_none();
                result.txid_results.push(PostTxResultForTxid {
                    txid: named.unwrap_or_else(|| subject_txid.clone()),
                    status: if unnamed || !verdict {
                        "error".to_string()
                    } else {
                        code.to_string()
                    },
                    double_spend: false,
                    orphan_mempool: false,
                    competing_txs: None,
                    data: Some(detail),
                    service_error: unnamed || !verdict,
                    taken_by: TakenBy::Broadcaster,
                    holding: if unnamed {
                        Holding::NotKnown
                    } else {
                        Holding::DoesNotHold
                    },
                    block_hash: None,
                    block_height: None,
                    notes: vec![make_note(&self.name, "postBeefRejected")],
                });
            }
            Ok(SubmitOutcome::ServiceError { detail }) => {
                result.status = "error".to_string();
                result
                    .notes
                    .push(make_note(&self.name, "postBeefServiceError"));
                result.txid_results.push(PostTxResultForTxid {
                    txid: subject_txid.clone(),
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
                    notes: vec![make_note(&self.name, "postBeefServiceError")],
                });
            }
            Err(e) => {
                result.status = "error".to_string();
                result.notes.push(make_note(&self.name, "postBeefCatch"));
                result.txid_results.push(PostTxResultForTxid {
                    txid: subject_txid.clone(),
                    status: "error".to_string(),
                    double_spend: false,
                    orphan_mempool: false,
                    competing_txs: None,
                    data: Some(format!("Request failed: {}", e)),
                    service_error: true,
                    taken_by: TakenBy::Broadcaster,
                    holding: Holding::NotKnown,
                    block_hash: None,
                    block_height: None,
                    notes: vec![make_note(&self.name, "postBeefCatch")],
                });
            }
        }

        Ok((result, delivery))
    }

    /// An entry for each of `members` after an accepted `/txs` batch
    /// ([`Self::member_entry`]), in the batch's order; a member's refusal
    /// makes the result an error.
    ///
    /// [`ARCADE_STATUS_CONCURRENCY`] reads run at once and all of them end
    /// at [`ARCADE_MEMBER_READ_DEADLINE`]: a member not answered by then has
    /// no entry, as one whose read failed. The subject, last in the batch,
    /// is asked ahead of its ancestors, so slow ancestors do not use up its
    /// time.
    async fn read_members(&self, members: Vec<String>, result: &mut PostBeefResult) {
        let deadline = tokio::time::Instant::now() + ARCADE_MEMBER_READ_DEADLINE;
        let mut unread = members.len();
        let mut reads = futures::stream::iter(members.into_iter().enumerate().rev())
            .map(|(place, txid)| async move { (place, self.member_entry(&txid).await) })
            .buffer_unordered(ARCADE_STATUS_CONCURRENCY);
        let mut entries = Vec::new();
        while unread > 0 {
            let Ok(Some((place, entry))) = tokio::time::timeout_at(deadline, reads.next()).await
            else {
                tracing::warn!(
                    name = %self.name,
                    unread,
                    "Arcade batch member status reads ended at the deadline"
                );
                break;
            };
            unread -= 1;
            if let Some((entry, said)) = entry {
                if let Some(tx) = result.answers.txs.iter_mut().find(|t| t.txid == entry.txid) {
                    tx.heard = Some(said);
                }
                entries.push((place, entry));
            }
        }
        entries.sort_by_key(|(place, _)| *place);
        for (_, entry) in entries {
            if !entry.is_success() {
                result.status = "error".to_string();
            }
            result.txid_results.push(entry);
        }
    }

    /// The entry for one member of an accepted `/txs` batch, from this
    /// broadcaster's own status document for that txid (one read, no
    /// retry), judged by the word table of a submit answer
    /// ([`submit_outcome_for_word`]): accepting, refusing or a fault. A
    /// read that fails, a document Arcade does not hold, or one naming
    /// another txid gives no entry. Beside it, what the document says: heard
    /// at a question, so no answer to the post.
    async fn member_entry(&self, txid: &str) -> Option<(PostTxResultForTxid, Said)> {
        let info = match self.get_tx_status(txid).await {
            Ok(Some(info)) => info,
            Ok(None) => return None,
            Err(e) => {
                tracing::debug!(name = %self.name, txid = %txid, error = %e, "Arcade batch member status read failed");
                return None;
            }
        };
        let entry = |status: &str, what: &str, double_spend, orphan_mempool, service_error| {
            // As the submit answer: it keeps a double spend contending and
            // an orphan waiting.
            let holding = if service_error {
                Holding::NotKnown
            } else if double_spend || orphan_mempool || status == "success" {
                Holding::Holds
            } else if status == crate::storage::broadcast::STATUS_REJECTED {
                Holding::DoesNotHold
            } else {
                Holding::NotKnown
            };
            PostTxResultForTxid {
                txid: txid.to_string(),
                status: status.to_string(),
                double_spend,
                orphan_mempool,
                competing_txs: None,
                data: Some(info.tx_status.clone()),
                service_error,
                taken_by: taken_by_word(&info.tx_status),
                holding,
                block_hash: None,
                block_height: None,
                notes: vec![make_note(&self.name, what)],
            }
        };
        let entry = match submit_outcome_for_word(info.tx_status.clone(), Some(txid.to_string())) {
            SubmitOutcome::Accepted { .. } => {
                entry("success", "postBeefMemberStatus", false, false, false)
            }
            SubmitOutcome::Fatal { double_spend, .. } => entry(
                crate::storage::broadcast::STATUS_REJECTED,
                "postBeefMemberFatalStatus",
                double_spend,
                false,
                false,
            ),
            SubmitOutcome::Orphan { .. } => {
                entry("error", "postBeefMemberOrphan", false, true, false)
            }
            SubmitOutcome::Rejected { .. } | SubmitOutcome::ServiceError { .. } => {
                entry("error", "postBeefMemberInvalidStatus", false, false, true)
            }
        };
        Some((entry, info.said()))
    }

    /// Submit one EF batch: a single EF to `POST /tx`, several as a binary
    /// concat to `POST /txs`. Logs the submit timing at info and adds the
    /// bytes sent to `delivery` and what the try answered of each
    /// transaction it carried to `tally`.
    async fn submit_ef_batch(
        &self,
        batch: &EfBatch,
        ef_ms: u128,
        reduced: bool,
        delivery: &mut PostBeefDelivery,
        tally: &mut Tally,
    ) -> Result<SubmitOutcome> {
        let ef_bytes: usize = batch.entries.iter().map(|e| e.ef.len()).sum();
        delivery.bytes_sent += ef_bytes;
        let http_started = std::time::Instant::now();
        let (outcome, posted) = if batch.entries.len() == 1 {
            self.post_single_ef(&batch.entries[0], &batch.subject_txid)
                .await
        } else {
            self.post_ef_batch(&batch.entries, &batch.subject_txid)
                .await
        };
        for entry in &batch.entries {
            tally.hear(&entry.txid, posted.clone(), false);
        }
        tracing::info!(
            name = %self.name,
            txid = %batch.subject_txid,
            txs = batch.entries.len(),
            skipped = batch.skipped.len(),
            reduced,
            bytes = ef_bytes,
            ef_ms,
            http_ms = http_started.elapsed().as_millis(),
            outcome = %describe_outcome(&outcome),
            "Arcade submit timing"
        );
        outcome
    }

    /// Submit one EF binary to `POST /tx`: the outcome, and what the answer
    /// says of the one transaction the request carried.
    async fn post_single_ef(
        &self,
        entry: &EfBatchEntry,
        subject_txid: &str,
    ) -> (Result<SubmitOutcome>, Posted) {
        let url = format!("{}/tx", self.url);
        let response = self
            .post_client
            .post(&url)
            .headers(self.submit_headers.clone())
            .body(entry.ef.clone())
            .send()
            .await;

        match response {
            Ok(resp) if resp.status().is_success() => {
                let data: ArcadeSubmitResponse = match resp.json().await.or_door(|e| {
                    Error::ServiceError(format!("Failed to parse Arcade response: {}", e))
                }) {
                    Ok(data) => data,
                    Err(e) => return (Err(e), Posted::default()),
                };
                tracing::debug!(
                    name = %self.name,
                    txid = %data.txid,
                    tx_status = %data.tx_status,
                    extra_info = ?data.extra_info,
                    "Arcade /tx response"
                );
                // Resubmission of a known tx returns its CURRENT status,
                // fatal ones included (handlers.go:956-972): the word decides,
                // never the 2xx.
                // The status is the answer's own txid's; an answer that
                // names none speaks of no transaction.
                let named = Some(data.txid.to_ascii_lowercase()).filter(|t| !t.is_empty());
                // A refusing word here may stand on a row an earlier post
                // left: the post was accepted, and is not refused by it.
                let posted = if named.as_deref() == Some(entry.txid.as_str()) {
                    Posted::of_word(arcade_said(
                        &data.tx_status,
                        data.extra_info.as_deref(),
                        data.status_code,
                        data.competing_txs.as_deref(),
                    ))
                } else {
                    Posted::default()
                };
                (Ok(submit_outcome_for_word(data.tx_status, named)), posted)
            }
            Ok(resp) => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                tracing::warn!(name = %self.name, %status, body = %body, txid = %subject_txid, "Arcade /tx error");
                let posted = refused_by_http(status.as_u16(), &body);
                // The request carried this one transaction: its refusal.
                let outcome = match classify_http_error("Arcade error", status, body) {
                    SubmitOutcome::Rejected {
                        code,
                        detail,
                        verdict,
                        ..
                    } => SubmitOutcome::Rejected {
                        code,
                        detail,
                        verdict,
                        named: Some(subject_txid.to_string()),
                    },
                    other => other,
                };
                (Ok(outcome), posted)
            }
            Err(e) => (
                Ok(SubmitOutcome::ServiceError {
                    detail: format!("Request failed: {}", e),
                }),
                Posted::unanswered(e.never_left()),
            ),
        }
    }

    /// Submit multiple EF binaries as binary concat to `POST /txs`: the
    /// outcome, and what the answer says of each member, all alike.
    async fn post_ef_batch(
        &self,
        entries: &[EfBatchEntry],
        subject_txid: &str,
    ) -> (Result<SubmitOutcome>, Posted) {
        let url = format!("{}/txs", self.url);
        let total_len: usize = entries.iter().map(|e| e.ef.len()).sum();
        let mut body = Vec::with_capacity(total_len);
        for entry in entries {
            body.extend_from_slice(&entry.ef);
        }

        let response = self
            .post_client
            .post(&url)
            .headers(self.submit_headers.clone())
            .body(body)
            .send()
            .await;

        match response {
            Ok(resp) if resp.status().is_success() => {
                let data: ArcadeBatchResponse = match resp.json().await.or_door(|e| {
                    Error::ServiceError(format!("Failed to parse Arcade batch response: {}", e))
                }) {
                    Ok(data) => data,
                    Err(e) => return (Err(e), Posted::default()),
                };
                tracing::debug!(
                    name = %self.name,
                    submitted = data.submitted,
                    duplicates = data.duplicates,
                    total = data.total,
                    txid = %subject_txid,
                    "Arcade /txs response"
                );
                // /txs is summary-only (no per-tx results, upstream issue #210).
                // 202 means the batch was accepted; verdicts arrive via SSE/webhook.
                let outcome = SubmitOutcome::Accepted {
                    note: format!(
                        "postTxsEfBatch:submitted={},duplicates={},total={}",
                        data.submitted, data.duplicates, data.total
                    ),
                    named: None,
                    taken_by: TakenBy::Broadcaster,
                };
                (Ok(outcome), Posted::from(PostAnswer::Has))
            }
            Ok(resp) => {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                tracing::warn!(name = %self.name, %status, body = %body, txid = %subject_txid, "Arcade /txs error");
                // A refused batch does not say which of its transactions
                // it refuses: no transaction's rejection (`named` none), a
                // fault for the subject.
                (
                    Ok(classify_http_error("Arcade batch error", status, body)),
                    Posted::default(),
                )
            }
            Err(e) => (
                Ok(SubmitOutcome::ServiceError {
                    detail: format!("Request failed: {}", e),
                }),
                Posted::unanswered(e.never_left()),
            ),
        }
    }

    /// Query the current status of a transaction (`GET /tx/{txid}`).
    ///
    /// Only works for transactions Arcade has seen. A document whose own
    /// txid is not `txid` (letter case aside) is no word about it: `None`,
    /// as for a transaction Arcade does not hold.
    pub async fn get_tx_status(&self, txid: &str) -> Result<Option<ArcadeTxInfo>> {
        let document = self.status_document(txid).await?;
        Ok(document.filter(|d| d.txid.eq_ignore_ascii_case(txid)))
    }

    /// The document Arcade answers for `txid`, whichever transaction it
    /// names; `None` is its 404.
    async fn status_document(&self, txid: &str) -> Result<Option<ArcadeTxInfo>> {
        let url = format!("{}/tx/{}", self.url, txid);
        let response = self
            .client
            .get(&url)
            .headers(self.read_headers.clone())
            .send()
            .await
            .map_err(|e| Error::NetworkError(format!("Request failed: {}", e)))?;

        match response.status() {
            reqwest::StatusCode::OK => {
                let data: ArcadeTxInfo = response.json().await.or_door(|e| {
                    Error::ServiceError(format!("Failed to parse Arcade tx info: {}", e))
                })?;
                Ok(Some(data))
            }
            reqwest::StatusCode::NOT_FOUND => Ok(None),
            status => Err(Error::ServiceError(format!(
                "Arcade getTxStatus failed with status {}",
                status
            ))),
        }
    }

    /// Merkle path for `txid` from Arcade's own status document
    /// (`GET /tx/{txid}`).
    ///
    /// A `MINED` document carries `merklePath` (BUMP), `blockHeight` and
    /// `blockHash` since arcade v0.10.1, so a wallet broadcasting through
    /// Arcade never has to ask a third-party indexer for the proof.
    ///
    /// Every answer that is not a usable proof (any non-`MINED` status
    /// (`SEEN_ON_NETWORK`, `RECEIVED`, `REJECTED`, ...), a 404, a `MINED`
    /// document with no or partial enrichment, an unparseable BUMP, a
    /// transport failure) comes back as the same "no proof yet" result an
    /// unmined transaction gets from WhatsOnChain: `merkle_path: None`, never
    /// an `Err`, so the collection moves straight on to the next provider.
    ///
    /// The proof is a HINT, never truth. The caller recomputes the root and
    /// validates it against its own headers exactly as it does for every
    /// other provider.
    pub async fn get_merkle_path(&self, txid: &str) -> Result<GetMerklePathResult> {
        let info = match self.get_tx_status(txid).await {
            Ok(Some(info)) => info,
            Ok(None) => return Ok(self.no_merkle_path("getMerklePathNotFound", None)),
            Err(e) => {
                return Ok(self.no_merkle_path("getMerklePathServiceError", Some(e.to_string())))
            }
        };

        if arcade_verdict(&info.tx_status) != ArcadeVerdict::Mined {
            return Ok(self.no_merkle_path("getMerklePathNotMined", None));
        }

        let Some((bytes, bump)) = status_proof(&info) else {
            return Ok(self.no_merkle_path("getMerklePathNoPath", None));
        };

        let block_height = info.block_height.unwrap_or(bump.block_height);
        if block_height != bump.block_height {
            tracing::warn!(
                txid = %txid,
                doc_height = block_height,
                bump_height = bump.block_height,
                "Arcade status document height disagrees with its own BUMP; dropping the proof"
            );
            return Ok(self.no_merkle_path("getMerklePathHeightMismatch", None));
        }

        // The root of the block this BUMP proves. Recomputed (never taken on
        // trust) and handed on as the header's merkle root so the caller
        // stores the real value instead of a zero placeholder; the caller
        // validates it against its own headers before latching anything.
        let merkle_root =
            match bsv_rs::Txid::from_hex(txid).and_then(|t| bump.compute_root(Some(t))) {
                Ok(root) => root,
                Err(e) => {
                    return Ok(self.no_merkle_path("getMerklePathBadProof", Some(e.to_string())));
                }
            };

        // `blockHash` may legitimately be absent (upstream enrichment is
        // `omitempty`): it is informational, validation is root-vs-height
        // against our own headers.
        // One that is not 64 hexadecimal characters is taken as absent.
        let block_hash = crate::services::provider_block_hash(info.block_hash.as_deref());

        Ok(GetMerklePathResult {
            name: Some(self.name.clone()),
            merkle_path: Some(hex::encode(&bytes)),
            header: Some(BlockHeader {
                height: block_height,
                hash: block_hash,
                merkle_root: merkle_root.to_string(),
                ..Default::default()
            }),
            error: None,
            notes: vec![make_note(&self.name, "getMerklePathSuccess")],
        })
    }

    /// Batch triage: the current status of each txid, from Arcade's own
    /// `GET /tx/{txid}` documents.
    ///
    /// One call per txid, [`ARCADE_STATUS_CONCURRENCY`] in flight at a time.
    /// A `MINED` answer carries the proof with it (`merkle_path` /
    /// `block_height` / `block_hash` on the detail), so a caller triaging a
    /// wallet's unmined set can record the proofs it finds without a second
    /// round trip per transaction.
    ///
    /// A txid Arcade has never seen (404) is reported `unknown`: that is an
    /// answer, not a failure. A txid whose own call failed, or was answered
    /// about another transaction, is left out (no word about it) and never
    /// fails the batch. Only a batch in which EVERY call failed comes back
    /// as an error, so the collection falls through to the next status
    /// provider instead of mistaking silence for "nothing is mined".
    ///
    /// `unknown` is also the word for a transaction Arcade holds and has no
    /// network word for (`RECEIVED` and the like); the status ladder, which
    /// must not read those as absent, asks through `status_words`.
    pub async fn get_status_for_txids(&self, txids: &[String]) -> Result<GetStatusForTxidsResult> {
        Ok(self.status_words(txids).await.0)
    }

    /// [`Self::get_status_for_txids`], and the txids reported `unknown` that
    /// Arcade did not answer it lacks: it holds them without a network word,
    /// or its word is none of its own.
    pub(crate) async fn status_words(
        &self,
        txids: &[String],
    ) -> (GetStatusForTxidsResult, HashSet<String>) {
        let answers: HashMap<String, Result<Option<ArcadeTxInfo>>> =
            futures::stream::iter(txids.iter().cloned().map(|txid| async move {
                let answer = self.status_document(&txid).await;
                (txid, answer)
            }))
            .buffer_unordered(ARCADE_STATUS_CONCURRENCY)
            .collect()
            .await;

        let mut unreachable = 0usize;
        let mut fault = None;
        let mut undecided = HashSet::new();
        let mut results = Vec::with_capacity(txids.len());
        let mut heard = Vec::with_capacity(txids.len());
        let mut hear = |txid: &str, answer: ByIdAnswer| {
            heard.push(Heard {
                txid: txid.to_string(),
                instance: self.name.clone(),
                answer,
            });
        };

        for txid in txids {
            match answers.get(txid) {
                Some(Ok(None)) => {
                    hear(txid, ByIdAnswer::DoesNotHaveIt);
                    results.push(TxStatusDetail::new(txid, "unknown", None));
                }
                Some(Ok(Some(info))) if info.txid.eq_ignore_ascii_case(txid) => {
                    hear(txid, ByIdAnswer::of_said(info.said()));
                    results.push(status_detail(txid, info));
                    if matches!(
                        arcade_verdict(&info.tx_status),
                        ArcadeVerdict::Pending | ArcadeVerdict::Parked | ArcadeVerdict::Invalid
                    ) {
                        undecided.insert(txid.clone());
                    }
                }
                Some(Ok(Some(info))) => {
                    fault = Some(format!("a document about {} for {txid}", info.txid));
                }
                Some(Err(e)) => {
                    unreachable += 1;
                    tracing::debug!(
                        txid = %txid,
                        error = %e,
                        "Arcade status call failed for one txid; left out, batch continues"
                    );
                    fault = Some(e.to_string());
                }
                None => {}
            }
        }

        let nothing_answered = unreachable > 0 && unreachable == txids.len();
        let result = GetStatusForTxidsResult {
            heard,
            name: self.name.clone(),
            status: if nothing_answered { "error" } else { "success" }.to_string(),
            error: fault.map(|e| {
                if nothing_answered {
                    format!(
                        "Arcade could not answer any of {} status calls: {e}",
                        txids.len()
                    )
                } else {
                    e
                }
            }),
            results,
        };
        (result, undecided)
    }

    /// A "no proof from here" merkle path result (never an error the
    /// collection could mistake for a verdict).
    fn no_merkle_path(&self, what: &str, error: Option<String>) -> GetMerklePathResult {
        GetMerklePathResult {
            name: Some(self.name.clone()),
            merkle_path: None,
            header: None,
            error,
            notes: vec![make_note(&self.name, what)],
        }
    }

    /// Health check (`GET /health`).
    pub async fn health(&self) -> Result<bool> {
        let url = format!("{}/health", self.url);
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(|e| Error::NetworkError(format!("Request failed: {}", e)))?;
        if !response.status().is_success() {
            return Ok(false);
        }
        let v: serde_json::Value = response
            .json()
            .await
            .or_door(|e| Error::ServiceError(format!("Failed to parse health: {}", e)))?;
        Ok(v.get("healthy").and_then(|h| h.as_bool()).unwrap_or(false))
    }
}

/// Internal outcome classification for a submit call.
enum SubmitOutcome {
    /// `named`: the txid the answer gives this status for (`POST /tx`'s
    /// own `txid`); `None` for a `/txs` summary, which speaks of no
    /// transaction. `taken_by`: whose word the status is
    /// ([`taken_by_word`]).
    Accepted {
        note: String,
        named: Option<String>,
        taken_by: TakenBy,
    },
    /// A terminal-fatal transaction status in a 2xx body (REJECTED /
    /// DOUBLE_SPEND_ATTEMPTED). Definitive.
    Fatal {
        tx_status: String,
        double_spend: bool,
        named: Option<String>,
    },
    /// A word containing ORPHAN in a 2xx body: the parents are missing from
    /// the view. A failure, transient (the parents can still arrive).
    Orphan {
        tx_status: String,
        named: Option<String>,
    },
    /// An HTTP rejection of the submission itself (465 fee too low, 4xx
    /// validation, see `arc::status_codes::is_rejection`). Definitive, where
    /// it is a `verdict` ([`states_a_verdict`]), for the transaction it is
    /// about: `named` is the one transaction a `POST /tx` carried; a refused
    /// `/txs` batch says of no transaction that it is the refused one
    /// (`None`).
    Rejected {
        code: u16,
        detail: String,
        verdict: bool,
        named: Option<String>,
    },
    /// A fault of the service or of our access to it. Transient.
    ServiceError { detail: String },
}

/// Map the word of a 2xx submit answer to an outcome ([`arcade_verdict`]).
fn submit_outcome_for_word(tx_status: String, named: Option<String>) -> SubmitOutcome {
    match arcade_verdict(&tx_status) {
        ArcadeVerdict::Pending
        | ArcadeVerdict::Parked
        | ArcadeVerdict::Seen
        | ArcadeVerdict::InBlock
        | ArcadeVerdict::Mined => SubmitOutcome::Accepted {
            note: format!("postTxEf:{}", tx_status),
            taken_by: taken_by_word(&tx_status),
            named,
        },
        ArcadeVerdict::Rejected => SubmitOutcome::Fatal {
            tx_status,
            double_spend: false,
            named,
        },
        ArcadeVerdict::Conflict => SubmitOutcome::Fatal {
            tx_status,
            double_spend: true,
            named,
        },
        ArcadeVerdict::Orphan => SubmitOutcome::Orphan { tx_status, named },
        ArcadeVerdict::Invalid => SubmitOutcome::ServiceError {
            detail: format!(
                "Arcade answered 2xx with a status it does not define: {:?}",
                tx_status
            ),
        },
    }
}

/// The ARC code in an Arcade 400 body's `status` field, when there is one
/// (`respondSubmitError`, arcade@1ae1208 `services/api_server/
/// handlers.go:1036-1050`).
fn body_arc_code(body: &str) -> Option<u16> {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()?
        .get("status")?
        .as_u64()
        .and_then(|c| u16::try_from(c).ok())
}

/// Does a refusal of one transaction with the HTTP status `code` state a
/// verdict on it? The word `REJECTED` in its body does. With no such word
/// Arcade's own does, a 400 with ARC's code of a refusal (460 to 475) in the
/// body, but where a field tells of a timeout. A 400 without one can be
/// anybody's on the road, and so is every other status: Arcade refuses with
/// 400.
fn states_a_verdict(code: u16, body: &str) -> bool {
    let word = Said::of_refusal(code, body).word;
    word == Some(StatusWord::Rejected)
        || (code == 400
            && matches!(body_arc_code(body), Some(460..=475))
            && !status_codes::tells_of_a_timeout(body))
}

/// What an HTTP refusal says of the one transaction the request carried.
/// Arcade answers every intake refusal with 400 and keeps nothing of it, a
/// non-final one (476) included; but one that states no verdict and tells of
/// a fault of the service's own, a timeout or a 5xx, is no answer about it.
fn refused_by_http(code: u16, body: &str) -> Posted {
    let faulted = || {
        status_codes::tells_of_a_timeout(body)
            || body_arc_code(body).is_some_and(|code| code / 100 == 5)
    };
    let refused = match code {
        400 => states_a_verdict(code, body) || !faulted(),
        _ => status_codes::is_rejection(code) && states_a_verdict(code, body),
    };
    if refused {
        Posted::new(PostAnswer::Refused, Some(Said::of_refusal(code, body)))
    } else if code == 400 {
        Posted::new(PostAnswer::NotKnown, Some(Said::of_refusal(code, body)))
    } else {
        Posted::default()
    }
}

/// Map a non-2xx submit response to a definitive rejection or a transient
/// service error, by the same code table classic ARC uses. Arcade answers
/// every intake refusal with HTTP 400 and puts the ARC code in the body:
/// 476 (non-final) persists nothing and is retryable, so it is transient
/// here. Every other rejection code is a request Arcade did not take, and a
/// verdict on the bytes only by [`states_a_verdict`].
fn classify_http_error(prefix: &str, status: reqwest::StatusCode, body: String) -> SubmitOutcome {
    let code = status.as_u16();
    if code == 400 && body_arc_code(&body) == Some(ARCADE_CODE_NON_FINAL) {
        return SubmitOutcome::ServiceError {
            detail: format!(
                "{}: HTTP {} non-final (476, nothing persisted; resubmit after the lock time) - {}",
                prefix, status, body
            ),
        };
    }
    if status_codes::is_rejection(code) {
        SubmitOutcome::Rejected {
            code,
            verdict: states_a_verdict(code, &body),
            detail: format!("{} rejected: HTTP {} - {}", prefix, status, body),
            named: None,
        }
    } else {
        SubmitOutcome::ServiceError {
            detail: format!("{}: HTTP {} - {}", prefix, status, body),
        }
    }
}

// =============================================================================
// BEEF → EF conversion
// =============================================================================

/// One transaction of an EF batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EfBatchEntry {
    /// Transaction id.
    pub txid: String,
    /// The transaction in Extended Format (BRC-30).
    pub ef: Vec<u8>,
}

/// The EF batch a BEEF converts to; see [`beef_to_ef_batch_skipping`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EfBatch {
    /// EFs to submit, in dependency order (parents before children). The
    /// subject, when unproven, is always last.
    pub entries: Vec<EfBatchEntry>,
    /// The txid of the BEEF's subject (last-sorted) transaction.
    pub subject_txid: String,
    /// Unproven transactions left out because they were in the skip set
    /// (never the subject), in dependency order.
    pub skipped: Vec<String>,
}

/// Convert a BEEF into Extended Format (BRC-30) binaries for Arcade V2.
///
/// Arcade V2 only accepts EF — it rejects BEEF and cannot look up spent parent
/// outputs for raw transactions. Every unproven (unmined) transaction in the
/// BEEF must be submitted itself, since interior chain txs otherwise never
/// reach the network. Source satoshis/scripts come from the BEEF's own
/// ancestry: the BEEF parser does NOT link `input.source_transaction`, so this
/// function links each input from the BEEF's own tx map before EF-encoding.
///
/// Returns `(efs, subject_txid)` — EF binaries for all unproven txs in
/// dependency order (parents before children), and the txid of the BEEF's
/// subject (last-sorted) transaction. `efs` is empty when every transaction is
/// already proven.
pub fn beef_to_ef_batch(beef: &[u8]) -> Result<(Vec<Vec<u8>>, String)> {
    let batch = beef_to_ef_batch_skipping(beef, &HashSet::new())?;
    Ok((
        batch.entries.into_iter().map(|e| e.ef).collect(),
        batch.subject_txid,
    ))
}

/// [`beef_to_ef_batch`] minus the unproven transactions in `skip`: the ones
/// the target broadcaster has already accepted or seen (its
/// [`BroadcastMemory`](crate::services::BroadcastMemory) seen set).
///
/// The skip applies at the "emit this EF" decision only: every transaction
/// of the BEEF still goes into the source map, so a child of a skipped parent
/// links its inputs and EF-encodes exactly as before. The subject (the
/// last-sorted transaction) is ALWAYS emitted, even when it is in `skip`.
pub fn beef_to_ef_batch_skipping(beef: &[u8], skip: &HashSet<String>) -> Result<EfBatch> {
    use bsv_rs::transaction::{Beef, Transaction};

    let mut beef = Beef::from_binary(beef)
        .map_err(|e| Error::ServiceError(format!("BEEF parse failed: {}", e)))?;
    // Sort into dependency order: parents before children.
    beef.sort_txs();

    // txid → parsed transaction, for linking input sources one level deep.
    // Parsed BEEF transactions have no sources linked themselves, so the
    // clones stay flat (no recursive blowup). Skipped transactions stay in
    // the map: their children still need them as sources.
    let mut tx_map: HashMap<String, Transaction> = HashMap::with_capacity(beef.txs().len());
    for btx in beef.txs() {
        if let Some(tx) = btx.tx() {
            tx_map.insert(btx.txid().to_string(), tx.clone());
        }
    }

    let subject_txid = beef
        .txs()
        .last()
        .map(|btx| btx.txid().to_string())
        .unwrap_or_default();
    let mut batch = EfBatch {
        entries: Vec::new(),
        subject_txid: subject_txid.clone(),
        skipped: Vec::new(),
    };

    for btx in beef.txs() {
        let txid = btx.txid().to_string();

        if btx.has_proof() {
            // Already mined — provides source data for children, nothing to broadcast.
            continue;
        }

        if txid != subject_txid && skip.contains(&txid) {
            // The broadcaster already has it; its outputs still source children.
            batch.skipped.push(txid);
            continue;
        }

        let tx = btx.tx().ok_or_else(|| {
            Error::ServiceError(format!(
                "txid-only BEEF entry {} has no transaction data for EF conversion",
                txid
            ))
        })?;

        let mut tx = tx.clone();
        for input in tx.inputs_mut() {
            if input.source_transaction.is_some() {
                continue;
            }
            let src_txid = input.get_source_txid().map_err(|e| {
                Error::ServiceError(format!("input in {} has no source txid: {}", txid, e))
            })?;
            let src = tx_map.get(&src_txid.to_string()).ok_or_else(|| {
                Error::ServiceError(format!(
                    "source tx {} for {} not present in BEEF",
                    src_txid, txid
                ))
            })?;
            input.source_transaction = Some(Box::new(src.clone()));
        }

        let ef = tx
            .to_ef()
            .map_err(|e| Error::ServiceError(format!("EF conversion for {}: {}", txid, e)))?;
        batch.entries.push(EfBatchEntry { txid, ef });
    }

    Ok(batch)
}

/// Whether a broadcaster's refusal text reads as "I do not have the parent":
/// it mentions `missing`, `parent`, `orphan` or `inputs` (case-insensitive).
/// Drives the one-shot full-package fallback after a reduced send.
pub fn missing_parent_hint(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    ["missing", "parent", "orphan", "inputs"]
        .iter()
        .any(|needle| lower.contains(needle))
}

/// Whether a reduced Arcade submit was refused for what reads as a missing
/// parent: an HTTP rejection whose text matches [`missing_parent_hint`], or a
/// `REJECTED` verdict (Arcade surfaces mempool orphans as `REJECTED`; a
/// `DOUBLE_SPEND_ATTEMPTED` is never a parent problem).
fn reads_as_missing_parent(outcome: &Result<SubmitOutcome>) -> bool {
    match outcome {
        Ok(SubmitOutcome::Rejected { detail, .. }) => missing_parent_hint(detail),
        Ok(SubmitOutcome::Fatal {
            tx_status,
            double_spend,
            ..
        }) => !double_spend && arcade_verdict(tx_status) == ArcadeVerdict::Rejected,
        Ok(SubmitOutcome::Orphan { .. }) => true,
        _ => false,
    }
}

/// A one-word label for a submit outcome (logs).
fn describe_outcome(outcome: &Result<SubmitOutcome>) -> &'static str {
    match outcome {
        Ok(SubmitOutcome::Accepted { .. }) => "accepted",
        Ok(SubmitOutcome::Fatal { .. }) => "fatal",
        Ok(SubmitOutcome::Orphan { .. }) => "orphan",
        Ok(SubmitOutcome::Rejected { .. }) => "rejected",
        Ok(SubmitOutcome::ServiceError { .. }) => "service_error",
        Err(_) => "error",
    }
}

// =============================================================================
// SSE status stream
// =============================================================================

/// A parsed Server-Sent-Events frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent {
    /// The `id:` field (Arcade uses a nanosecond timestamp).
    pub id: Option<String>,
    /// The `event:` field (Arcade uses `status`).
    pub event: Option<String>,
    /// The `data:` field(s), joined with `\n` when multi-line.
    pub data: String,
}

/// Incremental SSE frame parser.
///
/// Feed raw byte chunks as they arrive; complete frames are returned as soon
/// as their terminating blank line has been seen. Handles frames split across
/// chunk boundaries, multi-line `data:`, `\r\n` line endings, and `:` comment
/// lines (keep-alives).
#[derive(Debug, Default)]
pub struct SseFrameParser {
    buf: String,
    cur_id: Option<String>,
    cur_event: Option<String>,
    cur_data: Vec<String>,
    /// The frame's data so far: each data line counts its value and one
    /// for the line itself, so a frame of many short or empty data lines
    /// meets [`SSE_LINE_MAX_BYTES`] as a frame of long ones does.
    cur_data_bytes: usize,
    /// Set once a line, or a frame's data, passed [`SSE_LINE_MAX_BYTES`]:
    /// the stream's reader ends that connection and the task reconnects.
    overflowed: bool,
}

/// The event stream's bound on one line, and on one frame's data: a
/// status frame is a txid, a status word, a time and, once mined, a block
/// hash, a height and a merkle path (a few KiB of hex). The stream has no
/// total time, so this is what bounds a connection's buffer.
pub(crate) const SSE_LINE_MAX_BYTES: usize = 1024 * 1024;

impl SseFrameParser {
    /// Create a new parser.
    pub fn new() -> Self {
        Self::default()
    }

    /// A line or a frame passed [`SSE_LINE_MAX_BYTES`]; the parser keeps
    /// nothing more once it has.
    pub(crate) fn overflowed(&self) -> bool {
        self.overflowed
    }

    /// Push a chunk of bytes; returns any frames completed by this chunk.
    pub fn push(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
        if self.overflowed {
            return Vec::new();
        }
        // SSE is UTF-8; tolerate invalid sequences rather than dropping the stream.
        self.buf.push_str(&String::from_utf8_lossy(chunk));

        let mut events = Vec::new();
        // Process complete lines only; keep the trailing partial line
        // buffered. The lines are read in place and the buffer is drained
        // once, so a chunk of many lines costs its length.
        let buf = std::mem::take(&mut self.buf);
        let mut start = 0;
        while let Some(offset) = buf[start..].find('\n') {
            let line = buf[start..start + offset].trim_end_matches('\r');
            start += offset + 1;
            if !self.line(line, &mut events) {
                return events;
            }
        }
        self.buf = buf;
        self.buf.drain(..start);
        // What is left is one partial line.
        if self.buf.len() > SSE_LINE_MAX_BYTES {
            self.overflow();
        }
        events
    }

    /// One complete line, its ending stripped; false once the frame's data
    /// passed [`SSE_LINE_MAX_BYTES`] (the parser has dropped it).
    fn line(&mut self, line: &str, events: &mut Vec<SseEvent>) -> bool {
        if line.is_empty() {
            // Blank line = frame boundary.
            if !self.cur_data.is_empty() || self.cur_id.is_some() || self.cur_event.is_some() {
                events.push(SseEvent {
                    id: self.cur_id.take(),
                    event: self.cur_event.take(),
                    data: self.cur_data.join("\n"),
                });
                self.cur_data.clear();
            }
            self.cur_data_bytes = 0;
            return true;
        }
        if line.starts_with(':') {
            // Comment / keep-alive.
            return true;
        }
        let (field, value) = match line.split_once(':') {
            Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)),
            None => (line, ""),
        };
        match field {
            // Each replaces the last: one line's worth at most.
            "id" => self.cur_id = Some(value.to_string()),
            "event" => self.cur_event = Some(value.to_string()),
            "data" => {
                self.cur_data_bytes += value.len() + 1;
                if self.cur_data_bytes > SSE_LINE_MAX_BYTES {
                    self.overflow();
                    return false;
                }
                self.cur_data.push(value.to_string());
            }
            _ => {} // ignore unknown fields (retry:, etc.)
        }
        true
    }

    fn overflow(&mut self) {
        self.overflowed = true;
        self.buf = String::new();
        self.cur_data = Vec::new();
        self.cur_data_bytes = 0;
        self.cur_id = None;
        self.cur_event = None;
    }
}

/// A transaction status update from the Arcade SSE stream.
///
/// Since arcade v0.10.1 (upstream #259), MINED/IMMUTABLE frames additionally
/// carry `blockHash`, `blockHeight` and `merklePath` (BUMP hex) — the same
/// enriched shape as the webhook callback body. Enrichment is best-effort
/// (`omitempty` upstream): all three fields default to `None`, so frames from
/// older instances and non-mined frames parse unchanged.
#[derive(Debug, Clone, Deserialize)]
pub struct ArcadeStatusEvent {
    /// Transaction ID.
    pub txid: String,
    /// Arcade status (see [`statuses`]).
    #[serde(rename = "txStatus")]
    pub tx_status: String,
    /// Event timestamp.
    #[serde(default)]
    pub timestamp: Option<String>,
    /// Block hash — present on MINED/IMMUTABLE frames (arcade ≥ v0.10.1).
    #[serde(rename = "blockHash", default)]
    pub block_hash: Option<String>,
    /// Block height — present on MINED/IMMUTABLE frames (arcade ≥ v0.10.1).
    #[serde(rename = "blockHeight", default)]
    pub block_height: Option<u32>,
    /// BRC-74 BUMP merkle path (hex) — present on MINED/IMMUTABLE frames
    /// (arcade ≥ v0.10.1, best-effort). A hint, never truth: consumers must
    /// SPV-verify against their own headers before latching.
    #[serde(rename = "merklePath", default)]
    pub merkle_path: Option<String>,
    /// `extraInfo`: the rejection line on a REJECTED frame, or a reorg
    /// marker (`reorg_reanchor`, `reorg_unmined`; see
    /// [`arcade_reorg_marker`]) (arcade@1ae1208 `services/sse/
    /// manager.go:1127-1149`).
    #[serde(rename = "extraInfo", default)]
    pub extra_info: Option<String>,
    /// `status`: the ARC code on a REJECTED frame (466 a conflict, 467
    /// generic, 476 non-final and retryable). Absent on other frames.
    #[serde(rename = "status", default, deserialize_with = "arc_code_or_none")]
    pub status_code: Option<u16>,
    /// `competingTxs`: the transactions that own the inputs of a conflict.
    #[serde(rename = "competingTxs", default)]
    pub competing_txs: Option<Vec<String>>,
    /// SSE event id (for `Last-Event-ID` resume). Not part of the JSON
    /// payload; populated from the SSE frame.
    #[serde(skip)]
    pub event_id: Option<String>,
}

/// Read `status` as an ARC code when it is a number in range; anything else
/// (absent, a string, out of range) is no code.
pub(crate) fn arc_code_or_none<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<u16>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v: Option<serde_json::Value> = Option::deserialize(deserializer)?;
    Ok(v.and_then(|v| v.as_u64())
        .and_then(|c| u16::try_from(c).ok()))
}

/// SSE client for `GET /events?callbackToken=<token>`.
///
/// A fresh connect REPLAYS all non-terminal statuses for the token, so
/// connecting after submit is race-free. `Last-Event-ID` resume is supported
/// and tracked automatically across [`ArcadeSseClient::stream_once`] calls.
pub struct ArcadeSseClient {
    client: Client,
    base_url: String,
    token: String,
    /// Last observed SSE event id; sent as `Last-Event-ID` on reconnect.
    pub last_event_id: Option<String>,
}

impl ArcadeSseClient {
    /// Create a new SSE client for the given Arcade base URL and callback token.
    pub fn new(base_url: impl Into<String>, token: impl Into<String>) -> Result<Self> {
        // No total-request timeout: SSE connections are long-lived.
        let client = Client::builder()
            .connect_timeout(http_client::CONNECT_TIMEOUT)
            .build()
            .map_err(|e| Error::NetworkError(format!("Failed to create HTTP client: {}", e)))?;
        Ok(Self {
            client,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            token: token.into(),
            last_event_id: None,
        })
    }

    /// The `/events` URL this client connects to.
    pub fn events_url(&self) -> String {
        format!("{}/events?callbackToken={}", self.base_url, self.token)
    }

    /// Connect once and forward parsed status events into `tx` until the
    /// stream ends or errors. Returns the number of status events delivered.
    /// The sender is dropped on return, closing the receiver side.
    ///
    /// The caller is expected to loop with backoff around this (the fresh
    /// connect replay makes reconnects lossless for non-terminal statuses).
    pub async fn stream_once(
        &mut self,
        tx: tokio::sync::mpsc::Sender<ArcadeStatusEvent>,
    ) -> Result<u64> {
        let mut req = self
            .client
            .get(self.events_url())
            .header("Accept", "text/event-stream");
        if let Some(ref id) = self.last_event_id {
            req = req.header("Last-Event-ID", id.clone());
        }

        let resp = req
            .send()
            .await
            .map_err(|e| Error::NetworkError(format!("SSE connect failed: {}", e)))?;

        if !resp.status().is_success() {
            return Err(Error::ServiceError(format!(
                "SSE connect failed: HTTP {}",
                resp.status()
            )));
        }

        let mut parser = SseFrameParser::new();
        let mut stream = resp.bytes_stream();
        let mut delivered = 0u64;

        while let Some(chunk) = stream.next().await {
            let chunk =
                chunk.map_err(|e| Error::NetworkError(format!("SSE stream error: {}", e)))?;
            let frames = parser.push(&chunk);
            if parser.overflowed() {
                return Err(Error::NetworkError(format!(
                    "SSE stream: a line passed the stream's bound of {SSE_LINE_MAX_BYTES} bytes; the connection ends there"
                )));
            }
            for frame in frames {
                if let Some(ref id) = frame.id {
                    self.last_event_id = Some(id.clone());
                }
                // Arcade tags status frames `event: status`; be liberal and
                // accept untagged data frames too.
                if frame.data.is_empty() {
                    continue;
                }
                match serde_json::from_str::<ArcadeStatusEvent>(&frame.data) {
                    Ok(mut ev) => {
                        ev.event_id = frame.id.clone();
                        if tx.send(ev).await.is_err() {
                            // Receiver dropped — stop streaming.
                            return Ok(delivered);
                        }
                        delivered += 1;
                    }
                    Err(e) => {
                        tracing::debug!(data = %frame.data, error = %e, "Unparseable SSE data frame");
                    }
                }
            }
        }

        Ok(delivered)
    }
}

// =============================================================================
// API response types
// =============================================================================

/// Response to `POST /tx`. A missing `txStatus` reads as empty, which
/// [`arcade_verdict`] judges an invalid response.
#[derive(Debug, Deserialize)]
struct ArcadeSubmitResponse {
    #[serde(default)]
    txid: String,
    #[serde(rename = "txStatus", default)]
    tx_status: String,
    #[serde(rename = "extraInfo", default)]
    extra_info: Option<String>,
    #[serde(rename = "status", default, deserialize_with = "arc_code_or_none")]
    status_code: Option<u16>,
    #[serde(rename = "competingTxs", default, deserialize_with = "txids_or_none")]
    competing_txs: Option<Vec<String>>,
}

/// Response to `POST /txs` (summary only — no per-tx results).
#[derive(Debug, Deserialize)]
struct ArcadeBatchResponse {
    #[serde(default)]
    duplicates: u64,
    #[serde(default)]
    submitted: u64,
    #[serde(default)]
    total: u64,
}

/// Response to `GET /tx/{txid}`.
///
/// A `MINED` document additionally carries `blockHash`, `blockHeight` and
/// `merklePath` (BUMP), the same enriched shape as the MINED SSE frame and
/// the webhook callback body (arcade >= v0.10.1). Enrichment is best-effort
/// (`omitempty` upstream), so all three default to `None` and documents from
/// older instances or for unmined transactions parse unchanged.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ArcadeTxInfo {
    /// Transaction ID.
    pub txid: String,
    /// Current Arcade status.
    #[serde(rename = "txStatus")]
    pub tx_status: String,
    /// Timestamp of the last status change.
    #[serde(default)]
    pub timestamp: Option<String>,
    /// Extra info, if any.
    #[serde(rename = "extraInfo", default)]
    pub extra_info: Option<String>,
    /// Block hash, present on MINED documents (arcade >= v0.10.1).
    #[serde(rename = "blockHash", default)]
    pub block_hash: Option<String>,
    /// Block height, present on MINED documents (arcade >= v0.10.1).
    #[serde(rename = "blockHeight", default)]
    pub block_height: Option<u32>,
    /// BRC-74 BUMP merkle path, present on MINED documents (arcade >=
    /// v0.10.1, best-effort). A hint, never truth: consumers must SPV-verify
    /// against their own headers before latching.
    #[serde(rename = "merklePath", default)]
    pub merkle_path: Option<String>,
    /// `status`: the ARC code on the row. It can be an old refusal's beside
    /// a newer word, so read `tx_status` first.
    #[serde(rename = "status", default, deserialize_with = "arc_code_or_none")]
    pub status_code: Option<u16>,
    /// `competingTxs`: the transactions that own the inputs of a conflict.
    #[serde(rename = "competingTxs", default, deserialize_with = "txids_or_none")]
    pub competing_txs: Option<Vec<String>>,
}

impl ArcadeTxInfo {
    /// What the document says of the transaction: its word, its reason, its
    /// code and the competitors it names.
    pub fn said(&self) -> Said {
        arcade_said(
            &self.tx_status,
            self.extra_info.as_deref(),
            self.status_code,
            self.competing_txs.as_deref(),
        )
    }
}

impl ArcadeStatusEvent {
    /// What the pushed status says of the transaction, as
    /// [`ArcadeTxInfo::said`].
    pub fn said(&self) -> Said {
        arcade_said(
            &self.tx_status,
            self.extra_info.as_deref(),
            self.status_code,
            self.competing_txs.as_deref(),
        )
    }
}

/// The byte decodings of an Arcade merkle path worth trying, in order.
///
/// Arcade serializes the BUMP as hex. Base64 is tried as a fallback because
/// the field is an `omitempty` string upstream and has been seen base64 in
/// other ARC-family payloads. Both candidates are offered rather than the
/// first that decodes, so a base64 string that happens to be legal hex still
/// gets its second chance at the BUMP parse.
pub(crate) fn decode_bump_candidates(encoded: &str) -> Vec<Vec<u8>> {
    if encoded.is_empty() {
        return Vec::new();
    }
    let mut candidates = Vec::with_capacity(2);
    if let Ok(bytes) = hex::decode(encoded) {
        candidates.push(bytes);
    }
    if let Ok(bytes) = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded) {
        candidates.push(bytes);
    }
    candidates
}

/// The proof material in a status document: `(BUMP bytes, parsed BUMP)`.
///
/// `None` unless the merkle path is present, non-empty, decodable and parses
/// as a BUMP, AND the block height is present. Partial enrichment (upstream
/// is best-effort) falls back to the fetch path rather than latching half an
/// answer: the same rule the SSE inline-proof path applies.
pub(crate) fn status_proof(info: &ArcadeTxInfo) -> Option<(Vec<u8>, MerklePath)> {
    info.block_height?;
    for bytes in decode_bump_candidates(info.merkle_path.as_deref()?) {
        if let Ok(bump) = MerklePath::from_binary(&bytes) {
            return Some((bytes, bump));
        }
    }
    None
}

/// Map one Arcade status document onto a [`TxStatusDetail`], carrying the
/// proof when the document has one.
pub(crate) fn status_detail(txid: &str, info: &ArcadeTxInfo) -> TxStatusDetail {
    let verdict = arcade_verdict(&info.tx_status);
    if verdict == ArcadeVerdict::Mined {
        // Arcade reports MINED without a confirmation count. Depth 1 is the
        // honest floor: the transaction is in a block.
        let mut detail = TxStatusDetail::new(txid, "mined", Some(1));
        if let Some((bytes, bump)) = status_proof(info) {
            let height = info.block_height.unwrap_or(bump.block_height);
            if height == bump.block_height {
                detail.merkle_path = Some(hex::encode(&bytes));
                detail.block_height = Some(height);
                detail.block_hash = info.block_hash.clone();
            } else {
                tracing::warn!(
                    txid = %txid,
                    doc_height = height,
                    bump_height = bump.block_height,
                    "Arcade status document height disagrees with its own BUMP; proof not carried"
                );
            }
        }
        return detail;
    }
    match verdict {
        // SEEN_ON_NETWORK, SEEN_MULTIPLE_NODES, and STUMP_PROCESSING (in a
        // block, the proof not built): the network holds it, known, not yet
        // proven. The module's rule: gate spendability on SEEN_ON_NETWORK.
        ArcadeVerdict::Seen | ArcadeVerdict::InBlock => TxStatusDetail::new(txid, "known", Some(0)),
        // RECEIVED, SENT_TO_NETWORK, ACCEPTED_BY_NETWORK: Arcade holds it,
        // the network may not; a hint that promotes nothing (a "known" here
        // made a transaction the network never held `unproven` and its
        // change spendable: bsv-low #831, bsv-wallet-toolbox-rs #42 point
        // 2). UNKNOWN / PENDING_RETRY (no network verdict), REJECTED /
        // DOUBLE_SPEND_ATTEMPTED, an undefined word: no proof
        // is coming from here, and the transaction is not known to be in a
        // mempool.
        // An ORPHAN word: Arcade holds it and lacks its parent.
        ArcadeVerdict::Orphan => TxStatusDetail::new(txid, TX_STATUS_ORPHAN, None),
        _ => TxStatusDetail::new(txid, "unknown", None),
    }
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_status_rank_ordering() {
        assert!(
            arcade_status_rank(statuses::RECEIVED) < arcade_status_rank(statuses::SENT_TO_NETWORK)
        );
        assert!(
            arcade_status_rank(statuses::SEEN_ON_NETWORK)
                < arcade_status_rank(statuses::SEEN_MULTIPLE_NODES)
        );
        assert!(
            arcade_status_rank(statuses::SEEN_MULTIPLE_NODES) < arcade_status_rank(statuses::MINED)
        );
        assert_eq!(arcade_status_rank(statuses::REJECTED), 0);
        assert_eq!(arcade_status_rank("UNKNOWN_FUTURE_STATUS"), 0);
    }

    /// Every word Arcade defines (the vector's table, cited to
    /// arcade@1ae1208 `models/transaction.go:89-114`) has the verdict of its
    /// class, in any letter case; no defined word is an invalid answer.
    #[test]
    fn every_arcade_word_has_the_verdict_of_its_class() {
        let v: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/vectors/arcade_status_verdicts.json"
        ))
        .unwrap();
        let words = v["words"].as_array().unwrap();
        assert_eq!(words.len(), 12, "Arcade defines twelve statuses");
        for w in words {
            let word = w["word"].as_str().unwrap();
            let want = match w["class"].as_str().unwrap() {
                "pending" if word == "UNKNOWN" || word == "PENDING_RETRY" => ArcadeVerdict::Parked,
                "pending" => ArcadeVerdict::Pending,
                "seen" if word == "STUMP_PROCESSING" => ArcadeVerdict::InBlock,
                "seen" => ArcadeVerdict::Seen,
                "mined" => ArcadeVerdict::Mined,
                "rejected" => ArcadeVerdict::Rejected,
                "conflict" => ArcadeVerdict::Conflict,
                other => panic!("unexpected class {other}"),
            };
            assert_eq!(arcade_verdict(word), want, "{word}");
            assert_eq!(
                arcade_verdict(&word.to_ascii_lowercase()),
                want,
                "{word} lower"
            );
        }
        assert_eq!(
            arcade_verdict("SEEN_IN_ORPHAN_MEMPOOL"),
            ArcadeVerdict::Orphan
        );
        assert_eq!(
            arcade_verdict("MINED_IN_STALE_BLOCK"),
            ArcadeVerdict::Invalid
        );
        assert_eq!(arcade_verdict(""), ArcadeVerdict::Invalid);
        assert_eq!(
            arcade_reorg_marker(Some("reorg_unmined")),
            Some(ArcadeReorgMarker::Unmined)
        );
        assert_eq!(
            arcade_reorg_marker(Some(" reorg_reanchor ")),
            Some(ArcadeReorgMarker::Reanchor)
        );
        assert_eq!(arcade_reorg_marker(Some("UTXO_SPENT (70)")), None);
    }

    #[test]
    fn test_fatal_statuses() {
        assert!(is_fatal_status(statuses::REJECTED));
        assert!(is_fatal_status(statuses::DOUBLE_SPEND_ATTEMPTED));
        assert!(!is_fatal_status(statuses::MINED));
        assert!(!is_fatal_status(statuses::SEEN_ON_NETWORK));
    }

    #[test]
    fn test_sse_parser_single_frame() {
        let mut p = SseFrameParser::new();
        let events = p.push(
            b"id: 1751884800000000000\nevent: status\ndata: {\"txid\":\"aa\",\"txStatus\":\"SEEN_ON_NETWORK\"}\n\n",
        );
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].id.as_deref(), Some("1751884800000000000"));
        assert_eq!(events[0].event.as_deref(), Some("status"));
        assert!(events[0].data.contains("SEEN_ON_NETWORK"));
    }

    #[test]
    fn test_sse_parser_split_across_chunks() {
        let mut p = SseFrameParser::new();
        let events = p.push(b"id: 1\nevent: stat");
        assert!(events.is_empty());
        let events = p.push(b"us\ndata: {\"txid\":\"bb\",\"txStatus\":\"MINED\"}\n");
        assert!(events.is_empty()); // no blank line yet
        let events = p.push(b"\n");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event.as_deref(), Some("status"));
        assert!(events[0].data.contains("MINED"));
    }

    #[test]
    fn test_sse_parser_multiple_frames_and_comments() {
        let mut p = SseFrameParser::new();
        let raw = b": keep-alive\n\nid: 1\nevent: status\ndata: {\"a\":1}\n\nid: 2\nevent: status\ndata: {\"a\":2}\n\n";
        let events = p.push(raw);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].id.as_deref(), Some("1"));
        assert_eq!(events[1].id.as_deref(), Some("2"));
    }

    #[test]
    fn test_sse_parser_crlf_and_multiline_data() {
        let mut p = SseFrameParser::new();
        let events = p.push(b"data: line1\r\ndata: line2\r\n\r\n");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, "line1\nline2");
    }

    #[test]
    fn test_events_url() {
        let c = ArcadeSseClient::new("https://example.test/", "tok123").unwrap();
        assert_eq!(
            c.events_url(),
            "https://example.test/events?callbackToken=tok123"
        );
    }

    #[test]
    fn test_config_builders() {
        let cfg = ArcadeConfig::with_callback_token("t").with_callback_url("https://cb.example");
        assert_eq!(cfg.callback_token.as_deref(), Some("t"));
        assert_eq!(cfg.callback_url.as_deref(), Some("https://cb.example"));
    }

    #[test]
    fn a_configured_value_no_header_can_carry_is_refused_when_arcade_is_built() {
        let extra = |name: &str, value: &str| ArcadeConfig {
            headers: Some(HashMap::from([(name.to_string(), value.to_string())])),
            ..Default::default()
        };
        let url = |v: &str| ArcadeConfig::default().with_callback_url(v);
        let mut taken = Vec::new();
        for bad in ["value-7f\n", "value\r\n-7f", "\0value-7f", "value-7f\u{e9}"] {
            for (config, told) in [
                (
                    ArcadeConfig::with_callback_token(bad),
                    "the configured callback token ",
                ),
                (url(bad), "the configured callback URL "),
                (
                    extra("X-Extra", bad),
                    "the configured extra header x-extra ",
                ),
                (
                    extra(bad, "value-7f"),
                    "the name of a configured extra header ",
                ),
            ] {
                match Arcade::new("https://arcade.example", Some(config), None).map(|_| ()) {
                    Err(Error::InvalidArgument(why)) => {
                        assert!(why.contains(told), "{why}");
                        assert!(!why.contains("7f"), "the value is printed: {why}");
                    }
                    other => taken.push(format!("{told}{bad:?}: {other:?}")),
                }
            }
        }
        assert!(taken.is_empty(), "{taken:#?}");
    }

    #[test]
    fn test_arcade_url_trailing_slash_trimmed() {
        let a = Arcade::new("https://example.test/", None, None).unwrap();
        assert_eq!(a.url(), "https://example.test");
        assert_eq!(a.name(), "ArcadeV2");
    }

    // =========================================================================
    // Status document -> proof / triage
    // =========================================================================

    fn mined_doc(txid: &str, height: u32) -> ArcadeTxInfo {
        ArcadeTxInfo {
            status_code: None,
            competing_txs: None,
            txid: txid.to_string(),
            tx_status: statuses::MINED.to_string(),
            block_hash: Some("bb".repeat(32)),
            block_height: Some(height),
            merkle_path: Some(
                MerklePath::from_coinbase_txid(crate::tid(txid), height)
                    .to_hex()
                    .unwrap(),
            ),
            ..Default::default()
        }
    }

    #[test]
    fn test_decode_bump_candidates_hex_and_base64() {
        let txid = "aa".repeat(32);
        let bytes = MerklePath::from_coinbase_txid(crate::tid(&txid), 850_000)
            .to_binary()
            .unwrap();

        let from_hex = decode_bump_candidates(&hex::encode(&bytes));
        assert!(from_hex.contains(&bytes), "hex encoding must decode");

        let b64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &bytes);
        let from_b64 = decode_bump_candidates(&b64);
        assert!(from_b64.contains(&bytes), "base64 encoding must decode");

        assert!(decode_bump_candidates("").is_empty());
    }

    #[test]
    fn test_status_proof_needs_height_and_parseable_path() {
        let txid = "aa".repeat(32);
        let height = 850_000u32;

        let (bytes, bump) = status_proof(&mined_doc(&txid, height)).expect("proof");
        assert_eq!(bump.block_height, height);
        assert_eq!(
            bytes,
            MerklePath::from_coinbase_txid(crate::tid(&txid), height)
                .to_binary()
                .unwrap()
        );

        // Partial enrichment: height missing.
        let mut no_height = mined_doc(&txid, height);
        no_height.block_height = None;
        assert!(status_proof(&no_height).is_none());

        // Partial enrichment: path missing.
        let mut no_path = mined_doc(&txid, height);
        no_path.merkle_path = None;
        assert!(status_proof(&no_path).is_none());

        // Garbage that is legal hex but not a BUMP.
        let mut garbage = mined_doc(&txid, height);
        garbage.merkle_path = Some("dead".to_string());
        assert!(status_proof(&garbage).is_none());
    }

    #[test]
    fn test_status_proof_accepts_a_base64_merkle_path() {
        let txid = "cc".repeat(32);
        let height = 851_000u32;
        let bytes = MerklePath::from_coinbase_txid(crate::tid(&txid), height)
            .to_binary()
            .unwrap();

        let mut doc = mined_doc(&txid, height);
        doc.merkle_path = Some(base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            &bytes,
        ));

        let (decoded, bump) = status_proof(&doc).expect("base64 proof");
        assert_eq!(decoded, bytes);
        assert_eq!(bump.block_height, height);
    }

    #[test]
    fn test_status_detail_mined_carries_the_proof() {
        let txid = "aa".repeat(32);
        let height = 850_000u32;
        let detail = status_detail(&txid, &mined_doc(&txid, height));

        assert_eq!(detail.status, "mined");
        assert_eq!(detail.depth, Some(1));
        assert_eq!(detail.block_height, Some(height));
        assert_eq!(detail.block_hash.as_deref(), Some("bb".repeat(32).as_str()));
        assert_eq!(
            detail.merkle_path.as_deref(),
            Some(
                MerklePath::from_coinbase_txid(crate::tid(&txid), height)
                    .to_hex()
                    .unwrap()
                    .as_str()
            )
        );
    }

    #[test]
    fn test_status_detail_height_mismatch_drops_the_proof() {
        let txid = "aa".repeat(32);
        let mut doc = mined_doc(&txid, 850_000);
        doc.block_height = Some(850_001); // disagrees with its own BUMP

        let detail = status_detail(&txid, &doc);
        assert_eq!(detail.status, "mined");
        assert!(
            detail.merkle_path.is_none(),
            "an incoherent document must not carry a proof"
        );
    }

    #[test]
    fn test_status_detail_seen_is_known_holding_and_fatal_are_unknown() {
        let txid = "aa".repeat(32);

        for status in [
            statuses::SEEN_ON_NETWORK,
            statuses::SEEN_MULTIPLE_NODES,
            statuses::STUMP_PROCESSING,
        ] {
            let doc = ArcadeTxInfo {
                txid: txid.clone(),
                tx_status: status.to_string(),
                ..Default::default()
            };
            let detail = status_detail(&txid, &doc);
            assert_eq!(detail.status, "known", "{} is held by the network", status);
            assert_eq!(detail.depth, Some(0));
            assert!(detail.merkle_path.is_none());
        }

        // Arcade holds it, the network may not: a hint that promotes
        // nothing (bsv-wallet-toolbox-rs #42 point 2).
        for status in [
            statuses::RECEIVED,
            statuses::SENT_TO_NETWORK,
            statuses::ACCEPTED_BY_NETWORK,
            statuses::REJECTED,
            statuses::DOUBLE_SPEND_ATTEMPTED,
            "SOME_FUTURE_STATUS",
        ] {
            let doc = ArcadeTxInfo {
                txid: txid.clone(),
                tx_status: status.to_string(),
                ..Default::default()
            };
            assert_eq!(status_detail(&txid, &doc).status, "unknown", "{}", status);
        }
    }
}
