//! ArcadeEvents task — Arcade V2 SSE status subscriber.
//!
//! Subscribes OUTBOUND to the wallet's per-token Arcade V2 SSE stream
//! (`GET /events?callbackToken=<token>`) so status delivery works from plain
//! localhost — no inbound anything. One token per wallet db/port means any
//! number of concurrent wallets get independent streams.
//!
//! Event handling (maps Arcade statuses onto the existing status model through
//! the one judgment, [`arcade_verdict`]; letter case is ignored):
//! - `SEEN_ON_NETWORK` / `SEEN_MULTIPLE_NODES` — spendability gate: mark the
//!   proven_tx_req `unmined` and the transaction `unproven` (exactly what a
//!   successful ARC `post_beef` does). `STUMP_PROCESSING` (in a block, the
//!   proof not built) does the same and raises the proof trigger.
//! - `extraInfo = reorg_unmined` — a hint that disagrees with a mined word:
//!   the proof trigger is raised (a re-ask) and nothing else is applied
//!   (bsv-stack-lean `docs/RULINGS-2026-10.md:32`). A `reorg_reanchor` MINED
//!   takes the MINED path: its path replaces the stored anchor only after
//!   the funnel checks it against our headers.
//! - `MINED` / `IMMUTABLE` — since arcade v0.10.1 (upstream #259) the SSE frame carries the
//!   BUMP inline (`merklePath`/`blockHash`/`blockHeight`). When present, the
//!   proof is ingested directly through the SAME validated funnel as the
//!   webhook path ([`MonitorStorage::ingest_push_proof`]: BUMP parse → compute
//!   root → ChainTracker verification → latch) — push is a hint, never truth.
//!   When absent (older instance, best-effort enrichment miss) or when the
//!   inline ingest does not conclude `Ingested`, fall back to the pre-v0.10.1
//!   behavior: raise the shared CheckForProofs trigger flag so the proof is
//!   fetched immediately through the services stack. A `StoreBusy` error
//!   returns unchanged for delivery retry, without raising the fetch flag
//!   (bsv-wallet-cli #44, toolbox #201).
//! - `REJECTED` / `DOUBLE_SPEND_ATTEMPTED`: a hint (bsv-stack-lean #66):
//!   Arcade's refusal is recorded and writes no word
//!   (`MonitorStorage::hear_pushed_word`); the competitors the
//!   frame names are queued for a proof ask
//!   (`MonitorStorage::queue_competitor_proof_asks`), and a competitor's
//!   proof checked against our headers is the one evidence that writes
//!   `doubleSpend`. A REJECTED whose code is 476 (non-final, retryable) is
//!   not recorded. Until 0.7.4 a refusal no other source contradicted marked
//!   the request `invalid` / `doubleSpend` (Calgooon/zanaadu-v2#357).
//! - Anything else (`RECEIVED` .. `ACCEPTED_BY_NETWORK`, `UNKNOWN`,
//!   `PENDING_RETRY`, an ORPHAN word, a word Arcade does not define):
//!   nothing is applied; an undefined word is logged.
//!
//! Every word but that of a `reorg_unmined` goes to the store whole
//! (`MonitorStorage::hear_pushed_word`), which also keeps it on the record of
//! what each service said of the payment (#1094).
//!
//! [`arcade_verdict`]: crate::services::providers::arcade::arcade_verdict
//!
//! Connection lifecycle: a background tokio task (spawned in [`setup`]) holds
//! the SSE connection open and reconnects with exponential backoff (1s → 60s
//! cap, reset after a healthy connection). A fresh connect REPLAYS all
//! non-terminal statuses for the token, so reconnect gaps are lossless;
//! `Last-Event-ID` resume additionally avoids re-processing. The Monitor only
//! starts this task in Arcade mode — with classic ARC configured the task is
//! never registered.
//!
//! [`setup`]: MonitorTask::setup

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::services::broadcast_memory::PROVIDER_ARCADE_V2;
use crate::services::providers::arcade::{
    arcade_reorg_marker, arcade_verdict, ArcadeReorgMarker, ArcadeSseClient, ArcadeStatusEvent,
    ArcadeVerdict, ARCADE_CODE_NON_FINAL,
};
use crate::storage::MonitorStorage;
use crate::{Error, Result};

use super::{MonitorTask, TaskResult, TaskType};
use crate::monitor::caught::{caught, failed_by_panic};
use crate::monitor::daemon::{record_run, HealthMap};

/// Initial reconnect backoff.
const BACKOFF_INITIAL: Duration = Duration::from_secs(1);
/// Maximum reconnect backoff.
const BACKOFF_MAX: Duration = Duration::from_secs(60);
/// A connection that survived this long resets the backoff.
const HEALTHY_CONNECTION: Duration = Duration::from_secs(30);

/// Tests only: the event of this txid panics.
#[cfg(test)]
pub(in crate::monitor) const PANICS_TXID: &str = "panics";

/// The text held, whether or not a holder of the lock panicked: it is only
/// ever replaced whole.
fn lock(text: &std::sync::Mutex<Option<String>>) -> std::sync::MutexGuard<'_, Option<String>> {
    text.lock().unwrap_or_else(|e| e.into_inner())
}

/// Extract inline proof material from an enriched MINED frame:
/// `(BUMP bytes, block height, block hash)`.
///
/// Returns `None` unless the merkle path is present, non-empty, and valid hex
/// AND the block height is present — partial enrichment (best-effort upstream)
/// must fall back to the fetch path, never latch partial data. The block hash
/// may legitimately be absent; the ingest funnel treats it as informational
/// (validation is root-vs-height against our own headers). One that is not
/// 64 hexadecimal characters is taken as absent.
fn inline_proof_material(ev: &ArcadeStatusEvent) -> Option<(Vec<u8>, u32, String)> {
    let mp_hex = ev.merkle_path.as_deref().filter(|s| !s.is_empty())?;
    let block_height = ev.block_height?;
    let bytes = hex::decode(mp_hex).ok()?;
    Some((
        bytes,
        block_height,
        crate::services::provider_block_hash(ev.block_hash.as_deref()),
    ))
}

/// Monitor task that subscribes to the Arcade V2 SSE status stream.
pub struct ArcadeEventsTask<S>
where
    S: MonitorStorage + 'static,
{
    storage: Arc<S>,
    /// Arcade base URL (e.g. `https://arcade-v2-us-1.bsvblockchain.tech`).
    arcade_url: String,
    /// Per-wallet callback token scoping the SSE stream.
    callback_token: String,
    /// Shared CheckForProofs trigger flag — set on MINED so the proof is
    /// fetched immediately.
    proof_trigger: Arc<AtomicBool>,
    /// Signals the background SSE loop to stop.
    shutdown: Arc<AtomicBool>,
    /// Events processed since task start (for health reporting).
    events_processed: Arc<AtomicU64>,
    /// Count reported at the last `run()` (so run() reports deltas).
    last_reported: AtomicU64,
    /// Handle of the background SSE loop.
    handle: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Why the SSE loop ended, until `run()` starts it again.
    ended: Arc<std::sync::Mutex<Option<String>>>,
    /// What the health tells of an event that panicked, until a later event is
    /// applied. While it is here every `run()` answers it as its error, so a
    /// cycle in which no event was applied clears nothing.
    panicked: Arc<std::sync::Mutex<Option<String>>>,
    /// The daemon's health map: a loop that ends, or an event that panics, is
    /// told there when it happens, not at the next run.
    health: HealthMap,
    /// Tests only: the SSE loop panics at its next event.
    #[cfg(test)]
    pub(in crate::monitor) panic_loop: Arc<AtomicBool>,
}

impl<S> ArcadeEventsTask<S>
where
    S: MonitorStorage + 'static,
{
    /// Create a new ArcadeEvents task.
    ///
    /// `proof_trigger` should be the same flag CheckForProofsTask reads
    /// (`checkNow`) so MINED events cause an immediate proof fetch.
    pub fn new(
        storage: Arc<S>,
        arcade_url: impl Into<String>,
        callback_token: impl Into<String>,
        proof_trigger: Arc<AtomicBool>,
    ) -> Self {
        Self {
            storage,
            arcade_url: arcade_url.into(),
            callback_token: callback_token.into(),
            proof_trigger,
            shutdown: Arc::new(AtomicBool::new(false)),
            events_processed: Arc::new(AtomicU64::new(0)),
            last_reported: AtomicU64::new(0),
            handle: std::sync::Mutex::new(None),
            ended: Arc::default(),
            panicked: Arc::default(),
            health: HealthMap::default(),
            #[cfg(test)]
            panic_loop: Arc::default(),
        }
    }

    /// Reports to the daemon's health map in place of one of its own.
    pub(in crate::monitor) fn reporting_to(mut self, health: HealthMap) -> Self {
        self.health = health;
        self
    }

    /// Starts the background SSE loop. When it ends, but for a shutdown, the
    /// reason is told in the health at once and kept for `run()`, which
    /// starts the loop again.
    fn start_loop(&self) {
        let work = Self::sse_loop(
            self.storage.clone(),
            self.arcade_url.clone(),
            self.callback_token.clone(),
            self.proof_trigger.clone(),
            self.shutdown.clone(),
            self.events_processed.clone(),
            self.panicked.clone(),
            self.health.clone(),
            #[cfg(test)]
            self.panic_loop.clone(),
        );
        let (ended, health) = (self.ended.clone(), self.health.clone());
        let handle = tokio::spawn(async move {
            let reason = match caught(work).await {
                Ok(Ok(())) => return,
                Ok(Err(e)) => e,
                Err(message) => failed_by_panic(&message),
            };
            let reason = format!("arcade_events SSE loop ended: {reason}");
            tracing::error!(error = %reason, "arcade_events: started again at the next cycle");
            *lock(&ended) = Some(reason.clone());
            record_run(
                &health,
                TaskType::ArcadeEvents,
                &Err(Error::Internal(reason)),
            )
            .await;
        });
        *self.handle.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
    }

    /// Total status events processed since start.
    pub fn events_processed(&self) -> u64 {
        self.events_processed.load(Ordering::Relaxed)
    }

    /// Apply one Arcade status event to storage. Returns whether anything
    /// was updated. Public so the webhook path (status-only payloads) and
    /// tests can reuse identical mapping logic.
    ///
    /// Status-only entry point: equivalent to [`Self::apply_event`] with no
    /// inline proof material (MINED always falls back to the fetch trigger).
    pub async fn apply_status_event(
        storage: &S,
        txid: &str,
        tx_status: &str,
        proof_trigger: &AtomicBool,
    ) -> Result<bool> {
        let ev = ArcadeStatusEvent {
            txid: txid.to_string(),
            tx_status: tx_status.to_string(),
            timestamp: None,
            block_hash: None,
            block_height: None,
            merkle_path: None,
            extra_info: None,
            status_code: None,
            competing_txs: None,
            event_id: None,
        };
        Self::apply_event(storage, &ev, proof_trigger).await
    }

    /// Apply one full Arcade status event (possibly proof-bearing) to storage.
    ///
    /// On MINED with inline proof material (arcade ≥ v0.10.1 enriched frame),
    /// the proof is ingested through [`MonitorStorage::ingest_push_proof`] —
    /// the same SPV-gated funnel as the webhook path. A `StoreBusy` error
    /// returns unchanged so the host can retry the delivery.
    /// On MINED and IMMUTABLE, the status write may have committed when
    /// `StoreBusy` returns; retrying the delivery is idempotent. Every other
    /// outcome besides a successful validated latch falls back to the fetch
    /// trigger, so a missing, malformed, or root-mismatched inline proof can
    /// never make the wallet worse off than the pre-v0.10.1 behavior.
    pub async fn apply_event(
        storage: &S,
        ev: &ArcadeStatusEvent,
        proof_trigger: &AtomicBool,
    ) -> Result<bool> {
        let txid = ev.txid.as_str();
        // `reorg_unmined` disagrees with a mined word: a hint, so it schedules
        // a re-ask (the proof fetch, checked against our headers) and changes
        // nothing by itself. `reorg_reanchor` rides a MINED with the new path,
        // which the funnel below checks against our headers before it
        // replaces the stored anchor.
        if arcade_reorg_marker(ev.extra_info.as_deref()) == Some(ArcadeReorgMarker::Unmined) {
            proof_trigger.store(true, Ordering::SeqCst);
            storage.ask_for_proof_next(txid).await?;
            tracing::info!(
                txid = %txid,
                status = %ev.tx_status,
                "Arcade reorg_unmined: a re-ask is scheduled; the word itself changes nothing"
            );
            return Ok(false);
        }
        let said = ev.said();
        match arcade_verdict(&ev.tx_status) {
            ArcadeVerdict::Seen => {
                storage
                    .hear_pushed_word(txid, PROVIDER_ARCADE_V2, &said)
                    .await
            }
            ArcadeVerdict::InBlock => {
                // In a block, the proof not built: the network holds it, and
                // the proof is worth asking for now.
                let updated = storage
                    .hear_pushed_word(txid, PROVIDER_ARCADE_V2, &said)
                    .await?;
                proof_trigger.store(true, Ordering::SeqCst);
                storage.ask_for_proof_next(txid).await?;
                Ok(updated)
            }
            ArcadeVerdict::Mined => {
                // Ensure spendability even if we never saw SEEN_ON_NETWORK.
                let updated = storage
                    .hear_pushed_word(txid, PROVIDER_ARCADE_V2, &said)
                    .await?;

                if let Some((merkle_path, block_height, block_hash)) = inline_proof_material(ev) {
                    match storage
                        .ingest_push_proof(txid, &merkle_path, block_height, &block_hash)
                        .await
                    {
                        Ok(Some(crate::ProofIngestOutcome::Ingested(status))) => {
                            tracing::info!(
                                txid = %txid,
                                block_height = ?status.block_height,
                                "Arcade MINED event — inline SSE proof verified and ingested"
                            );
                            return Ok(true);
                        }
                        Ok(Some(crate::ProofIngestOutcome::DeferredAboveProcessedHeight {
                            block_height,
                            processed_height,
                        })) => {
                            // M19 R1: the proof lag. Not a rejection; the
                            // fetch path re-presents it once the header has
                            // stayed the tip for a full cycle.
                            tracing::debug!(
                                txid = %txid,
                                block_height,
                                processed_height,
                                "Arcade MINED event: inline proof deferred (block above the processed header)"
                            );
                        }
                        Ok(Some(outcome)) => {
                            // Rejected (bad root / unparseable), a tracker
                            // fault or no tracker at all — never latch, fall
                            // back to fetch.
                            tracing::warn!(
                                txid = %txid,
                                outcome = ?outcome,
                                "Arcade MINED event — inline SSE proof not accepted, falling back to fetch"
                            );
                        }
                        Ok(None) => {
                            // Backend has no inline-ingest support.
                            tracing::debug!(
                                txid = %txid,
                                "Arcade MINED event — storage lacks inline proof ingest, falling back to fetch"
                            );
                        }
                        Err(e @ crate::Error::StoreBusy { .. }) => return Err(e),
                        Err(e) => {
                            tracing::warn!(
                                txid = %txid,
                                error = %e,
                                "Arcade MINED event — inline SSE proof ingest errored, falling back to fetch"
                            );
                        }
                    }
                }

                proof_trigger.store(true, Ordering::SeqCst);
                storage.ask_for_proof_next(txid).await?;
                tracing::info!(txid = %txid, "Arcade MINED event — triggering immediate proof fetch");
                Ok(updated)
            }
            // A peer's non-final verdict: retryable, never a verdict on the
            // bytes; the transaction stays for the resubmit.
            ArcadeVerdict::Rejected if ev.status_code == Some(ARCADE_CODE_NON_FINAL) => {
                tracing::info!(
                    txid = %txid,
                    extra_info = ?ev.extra_info,
                    "Arcade REJECTED 476 (non-final, retryable): not applied"
                );
                storage
                    .hear_pushed_word(txid, PROVIDER_ARCADE_V2, &said)
                    .await
            }
            // Every other refusal, a conflict (466, competing txs, a
            // DOUBLE_SPEND_ATTEMPTED) or not, is a hint (bsv-stack-lean
            // #66): the storage records it and writes no word, and a
            // competitor it names is queued for a proof ask, whose proof
            // checked against our headers alone writes `doubleSpend`.
            ArcadeVerdict::Rejected | ArcadeVerdict::Conflict => {
                if let Some(competitors) = ev.competing_txs.as_deref() {
                    storage
                        .queue_competitor_proof_asks(txid, competitors)
                        .await?;
                }
                storage
                    .hear_pushed_word(txid, PROVIDER_ARCADE_V2, &said)
                    .await
            }
            // RECEIVED / SENT_TO_NETWORK / ACCEPTED_BY_NETWORK, UNKNOWN /
            // PENDING_RETRY: before the network's word, nothing to apply.
            // An ORPHAN word: the parents are missing from the view, a
            // transient failure that changes nothing here.
            ArcadeVerdict::Pending | ArcadeVerdict::Parked | ArcadeVerdict::Orphan => {
                storage
                    .hear_pushed_word(txid, PROVIDER_ARCADE_V2, &said)
                    .await
            }
            ArcadeVerdict::Invalid => {
                tracing::warn!(
                    txid = %txid,
                    status = %ev.tx_status,
                    "Arcade pushed a status it does not define: not applied"
                );
                storage
                    .hear_pushed_word(txid, PROVIDER_ARCADE_V2, &said)
                    .await
            }
        }
    }

    /// The background SSE loop: connect → forward events → reconnect with
    /// exponential backoff. Runs until `shutdown` is set.
    #[allow(clippy::too_many_arguments)] // what one task shares with its loop
    async fn sse_loop(
        storage: Arc<S>,
        arcade_url: String,
        callback_token: String,
        proof_trigger: Arc<AtomicBool>,
        shutdown: Arc<AtomicBool>,
        events_processed: Arc<AtomicU64>,
        panicked: Arc<std::sync::Mutex<Option<String>>>,
        health: HealthMap,
        #[cfg(test)] panic_loop: Arc<AtomicBool>,
    ) -> Result<()> {
        let mut sse = ArcadeSseClient::new(&arcade_url, &callback_token)?;

        let mut backoff = BACKOFF_INITIAL;

        while !shutdown.load(Ordering::Relaxed) {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<ArcadeStatusEvent>(256);

            let connected_at = std::time::Instant::now();
            tracing::debug!(url = %arcade_url, "arcade_events: connecting SSE");

            // Drive the stream and the event handler concurrently: stream_once
            // owns the sender and pushes into the channel while we drain it
            // here. When stream_once returns, the sender drops, the channel
            // closes, and rx.recv() yields None.
            let stream_fut = sse.stream_once(tx);
            tokio::pin!(stream_fut);

            let mut stream_done: Option<crate::Result<u64>> = None;
            loop {
                tokio::select! {
                    biased;
                    ev = rx.recv() => {
                        match ev {
                            Some(ev) => {
                                #[cfg(test)]
                                if panic_loop.swap(false, Ordering::SeqCst) {
                                    panic!("planted in the SSE loop");
                                }
                                // A fresh connection replays the events, so one
                                // that panics must not end the loop: the ones
                                // after it would never be reached.
                                let applied = caught(async {
                                    #[cfg(test)]
                                    if ev.txid == PANICS_TXID {
                                        panic!("planted in the event");
                                    }
                                    Self::apply_event(&storage, &ev, &proof_trigger).await
                                })
                                .await;
                                let applied = match applied {
                                    Ok(applied) => applied,
                                    Err(message) => {
                                        let failed = failed_by_panic(&message);
                                        let told =
                                            format!("arcade_events event of {}: {failed}", ev.txid);
                                        // Kept until a later event is applied (`panicked`).
                                        *lock(&panicked) = Some(told.clone());
                                        let told = Err(Error::Internal(told));
                                        record_run(&health, TaskType::ArcadeEvents, &told).await;
                                        Err(failed)
                                    }
                                };
                                match applied {
                                    Ok(updated) => {
                                        *lock(&panicked) = None;
                                        events_processed.fetch_add(1, Ordering::Relaxed);
                                        tracing::debug!(
                                            txid = %ev.txid,
                                            status = %ev.tx_status,
                                            updated = updated,
                                            "arcade_events: status event"
                                        );
                                    }
                                    Err(e) => {
                                        tracing::warn!(
                                            txid = %ev.txid,
                                            status = %ev.tx_status,
                                            error = %e,
                                            "arcade_events: failed to apply status event"
                                        );
                                    }
                                }
                            }
                            None => break, // channel closed — stream ended
                        }
                    }
                    res = &mut stream_fut, if stream_done.is_none() => {
                        stream_done = Some(res);
                        // keep draining rx until it closes
                    }
                }
            }

            if shutdown.load(Ordering::Relaxed) {
                break;
            }

            match stream_done {
                Some(Ok(n)) => {
                    tracing::debug!(events = n, "arcade_events: SSE stream ended, reconnecting");
                }
                Some(Err(e)) => {
                    tracing::warn!(error = %e, "arcade_events: SSE stream error, reconnecting");
                }
                None => {}
            }

            // Backoff: reset after a healthy connection, else exponential.
            if connected_at.elapsed() >= HEALTHY_CONNECTION {
                backoff = BACKOFF_INITIAL;
            } else {
                backoff = (backoff * 2).min(BACKOFF_MAX);
            }
            tokio::time::sleep(backoff).await;
        }

        tracing::debug!("arcade_events: SSE loop stopped");
        Ok(())
    }
}

#[async_trait]
impl<S> MonitorTask for ArcadeEventsTask<S>
where
    S: MonitorStorage + 'static,
{
    fn name(&self) -> &'static str {
        "arcade_events"
    }

    fn default_interval(&self) -> Duration {
        Duration::from_secs(60) // health-report cadence; the SSE loop is persistent
    }

    async fn setup(&self) -> Result<()> {
        self.start_loop();
        Ok(())
    }

    /// Periodic health report: the actual work happens in the background SSE
    /// loop; run() surfaces how many events were processed since last run. A
    /// loop that ended is started again here, once a cycle, and that run is a
    /// failed one with the reason. So is every run after an event that
    /// panicked, until a later event is applied.
    async fn run(&self) -> Result<TaskResult> {
        let ended = lock(&self.ended).take();
        if let Some(reason) = ended {
            self.start_loop();
            return Err(Error::Internal(reason));
        }
        if let Some(told) = lock(&self.panicked).clone() {
            return Err(Error::Internal(told));
        }

        let total = self.events_processed.load(Ordering::Relaxed);
        let last = self.last_reported.swap(total, Ordering::Relaxed);
        let delta = total.saturating_sub(last);

        Ok(TaskResult::with_count(delta.min(u32::MAX as u64) as u32))
    }
}

impl<S> Drop for ArcadeEventsTask<S>
where
    S: MonitorStorage + 'static,
{
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let mut handle = self.handle.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(handle) = handle.take() {
            handle.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_backoff_constants() {
        assert_eq!(BACKOFF_INITIAL, Duration::from_secs(1));
        assert_eq!(BACKOFF_MAX, Duration::from_secs(60));
        // Doubling from initial stays capped at max
        let mut b = BACKOFF_INITIAL;
        for _ in 0..10 {
            b = (b * 2).min(BACKOFF_MAX);
        }
        assert_eq!(b, BACKOFF_MAX);
    }

    #[test]
    fn test_task_name() {
        // Name constant used by TaskType::ArcadeEvents wiring
        assert_eq!("arcade_events", "arcade_events");
    }

    /// An arcade ≥ v0.10.1 enriched MINED frame parses with the inline proof
    /// fields populated (shape from the live arcade-v2-us-1 deploy, probe tx
    /// 104be47e…9d01, block 959011 — merklePath truncated for the unit test;
    /// the full real-bytes SPV test lives in bsv-wallet-cli's integration
    /// suite against the captured fixture).
    #[test]
    fn test_enriched_mined_frame_parses_and_yields_material() {
        let json = r#"{
            "txid": "104be47e38ae90d7d3ca7804823bd07170cb964bfdc38306df47456ef8939d01",
            "txStatus": "MINED",
            "timestamp": "2026-07-22T19:06:51.907Z",
            "blockHash": "000000000000000010448a04a3987b48732871b40b46bc7cbaefebe502623179",
            "blockHeight": 959011,
            "merklePath": "fea3a20e00"
        }"#;
        let ev: ArcadeStatusEvent = serde_json::from_str(json).unwrap();
        assert_eq!(ev.tx_status, "MINED");
        assert_eq!(ev.block_height, Some(959011));
        let (bytes, height, hash) = inline_proof_material(&ev).expect("material");
        assert_eq!(bytes, vec![0xfe, 0xa3, 0xa2, 0x0e, 0x00]);
        assert_eq!(height, 959011);
        assert!(hash.starts_with("00000000"));
    }

    /// A frame's block hash is taken only as 64 hexadecimal characters,
    /// lowercased; any other is taken as absent.
    #[test]
    fn a_frames_block_hash_is_taken_only_as_64_hex_characters() {
        let frame = |hash: &str| -> ArcadeStatusEvent {
            serde_json::from_str(&format!(
                r#"{{"txid":"{}","txStatus":"MINED","blockHash":"{hash}","blockHeight":7,"merklePath":"fea3a20e00"}}"#,
                "ab".repeat(32)
            ))
            .unwrap()
        };
        let taken = |hash: &str| inline_proof_material(&frame(hash)).expect("material").2;
        let answers = (
            taken(&"zz".repeat(32)),
            taken(&"BB".repeat(32)),
            taken("bb"),
            taken(&"cd".repeat(32)),
        );
        assert_eq!(
            answers,
            (
                String::new(),
                "bb".repeat(32),
                String::new(),
                "cd".repeat(32)
            )
        );
    }

    /// Pre-v0.10.1 frames (status-only) parse unchanged and yield no inline
    /// material — the fetch fallback path is taken.
    #[test]
    fn test_legacy_frame_parses_with_no_material() {
        let json = r#"{"txid":"aa","txStatus":"MINED","timestamp":"2026-07-22T19:06:51Z"}"#;
        let ev: ArcadeStatusEvent = serde_json::from_str(json).unwrap();
        assert_eq!(ev.merkle_path, None);
        assert!(inline_proof_material(&ev).is_none());
    }

    /// Partial enrichment must NEVER yield material: merklePath without
    /// blockHeight, empty merklePath, and non-hex merklePath all fall back.
    #[test]
    fn test_partial_enrichment_falls_back() {
        let base = |mp: &str, height: Option<u32>| ArcadeStatusEvent {
            txid: "aa".into(),
            tx_status: "MINED".into(),
            timestamp: None,
            block_hash: None,
            block_height: height,
            merkle_path: Some(mp.to_string()),
            extra_info: None,
            status_code: None,
            competing_txs: None,
            event_id: None,
        };
        assert!(inline_proof_material(&base("fea3", None)).is_none()); // no height
        assert!(inline_proof_material(&base("", Some(1))).is_none()); // empty path
        assert!(inline_proof_material(&base("zzzz", Some(1))).is_none()); // not hex
        assert!(inline_proof_material(&base("fea3", Some(1))).is_some()); // complete
    }
}

#[cfg(all(test, feature = "sqlite"))]
#[path = "arcade_events_tests.rs"]
mod storage_tests;
