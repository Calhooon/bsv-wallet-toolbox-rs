//! Check no-sends task: completes 'nosend' transactions that were mined.
//!
//! The wallet does not broadcast a 'nosend' transaction; the application may
//! (to an overlay, in a batch of its own), and it is then mined like any
//! other. This task asks a provider for its merkle path and hands a found one
//! to the store, which checks it against its own headers and completes the
//! transaction, as the reference's `TaskCheckNoSends` does.
//!
//! When it asks (ts-stack `TaskCheckNoSends.ts:81-180`): at each processed
//! block, by the request's age ([`due_at_block`]), and once a day, the first
//! pass included, about every request.

use async_trait::async_trait;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bsv_rs::transaction::MerklePath;

use super::{MonitorTask, TaskResult};
use crate::services::{GetMerklePathResult, WalletServices};
use crate::storage::entities::ProvenTxReqStatus;
use crate::storage::{
    FindProvenTxReqsArgs, FindSincePagedArgs, MonitorStorage, Paged, ProofIngestOutcome,
};
use crate::Result;

/// The time between two passes over every request, whatever its age.
const FULL_PASS_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

/// Requests read at a time: each row carries its transaction's bytes.
const PAGE: u32 = 100;

/// The time from one provider ask to the next, as in the proof pass (the reference's
/// `msecsWaitPerMerkleProofServiceReq`): two a second, under the three a
/// second WhatsOnChain allows.
const ASK_INTERVAL: Duration = Duration::from_millis(500);

/// Whether a request of this age is asked about at the block `height`: none
/// under five minutes (a batch may still be in the making), every block up to
/// an hour, then one block in 6 up to a day, in 144 up to a week, in 1008
/// after it. The request's id spreads those of one age over the blocks.
fn due_at_block(age: chrono::Duration, height: u32, req_id: i64) -> bool {
    let every = match age.num_minutes() {
        ..=4 => return false,
        5..=59 => return true,
        60..=1_439 => 6,
        1_440..=10_079 => 144,
        _ => 1_008,
    };
    (i64::from(height) + req_id) % every == 0
}

/// Task that completes 'nosend' transactions the chain has mined.
pub struct CheckNoSendsTask<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    storage: Arc<S>,
    services: Arc<V>,
    /// Raised at each processed header: the next run is a block's pass.
    pub check_now: Arc<AtomicBool>,
    /// The height of the last header the header task processed, 0 before one.
    processed_height: Arc<AtomicU32>,
    /// When the last pass over every request began.
    last_full_pass: Mutex<Option<Instant>>,
}

impl<S, V> CheckNoSendsTask<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    /// Create a new check no-sends task.
    pub fn new(storage: Arc<S>, services: Arc<V>) -> Self {
        Self::with_trigger(storage, services, Arc::default(), Arc::default())
    }

    /// Create the task on the header task's flag and height
    /// (`NewHeaderTask::no_sends_trigger`).
    pub fn with_trigger(
        storage: Arc<S>,
        services: Arc<V>,
        check_now: Arc<AtomicBool>,
        processed_height: Arc<AtomicU32>,
    ) -> Self {
        Self {
            storage,
            services,
            check_now,
            processed_height,
            last_full_pass: Mutex::new(None),
        }
    }

    /// Make the next run a block's pass.
    pub fn trigger_check(&self) {
        self.check_now.store(true, Ordering::SeqCst);
    }

    fn full_pass_due(&self) -> bool {
        self.last_full_pass
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_none_or(|at| at.elapsed() >= FULL_PASS_INTERVAL)
    }

    /// The txids to ask about: every `nosend` request's, or those due at the
    /// block `at_block`. All are read before the first ask, so a completed
    /// request does not shift the pages after it.
    async fn due(&self, at_block: Option<u32>) -> Result<Vec<String>> {
        let now = chrono::Utc::now();
        let mut due = Vec::new();
        let mut offset = 0;
        loop {
            let page = self
                .storage
                .find_proven_tx_reqs(FindProvenTxReqsArgs {
                    base: FindSincePagedArgs {
                        paged: Some(Paged {
                            offset: Some(offset),
                            limit: Some(PAGE),
                        }),
                        ..Default::default()
                    },
                    status: Some(vec![ProvenTxReqStatus::NoSend]),
                    ..Default::default()
                })
                .await?;
            let read = page.len() as u32;
            due.extend(
                page.into_iter()
                    .filter(|req| {
                        at_block.is_none_or(|height| {
                            due_at_block(now - req.created_at, height, req.proven_tx_req_id)
                        })
                    })
                    .map(|req| req.txid),
            );
            if read < PAGE {
                return Ok(due);
            }
            offset += read;
        }
    }

    /// Hand a found path to the store, which checks its root against its own
    /// headers before it completes anything. `Ok(true)`: completed.
    async fn complete(
        &self,
        txid: &str,
        found: &GetMerklePathResult,
    ) -> std::result::Result<bool, String> {
        let Some(path) = &found.merkle_path else {
            return Ok(false);
        };
        let path = hex::decode(path).map_err(|e| format!("the path is not hex: {e}"))?;
        // The path's own height is the one its root is checked at.
        let height = MerklePath::from_binary(&path)
            .map_err(|e| format!("the path does not parse: {e}"))?
            .block_height;
        let hash = found.header.as_ref().map_or("", |h| h.hash.as_str());
        match self
            .storage
            .ingest_push_proof(txid, &path, height, hash)
            .await
        {
            Ok(Some(ProofIngestOutcome::Ingested(_))) => {
                tracing::info!(
                    task = "check_no_sends",
                    txid = txid,
                    block_height = height,
                    "A nosend transaction was mined: completed with its proof"
                );
                Ok(true)
            }
            // Its block is not processed yet: a later pass asks again.
            Ok(Some(ProofIngestOutcome::DeferredAboveProcessedHeight { .. })) => Ok(false),
            Ok(Some(refused)) => Err(format!("the proof was not stored: {refused:?}")),
            Ok(None) => Err("this storage takes no proof (ingest_push_proof)".to_string()),
            Err(e) => Err(e.to_string()),
        }
    }
}

#[async_trait]
impl<S, V> MonitorTask for CheckNoSendsTask<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    fn name(&self) -> &'static str {
        "check_no_sends"
    }

    fn default_interval(&self) -> Duration {
        Duration::from_secs(60) // the look for a new block
    }

    async fn run(&self) -> Result<TaskResult> {
        let mut result = TaskResult::new();
        let full = self.full_pass_due();
        if !full && !self.check_now.load(Ordering::SeqCst) {
            return Ok(result);
        }
        // No proof is stored before a header is processed, so nothing is
        // asked and the pass is still due. A remote store keeps its own gate:
        // there the header task's height answers.
        let height = match self.storage.max_acceptable_proof_height().await {
            Ok(gate) => gate.max(self.processed_height.load(Ordering::SeqCst)),
            Err(e) => {
                result.add_error(format!("could not read the proof gate: {e}"));
                return Ok(result);
            }
        };
        if height == 0 {
            return Ok(result);
        }
        // Lowered before the read: a header processed during this pass starts
        // the next one.
        self.check_now.store(false, Ordering::SeqCst);
        let due = match self.due((!full).then_some(height)).await {
            Ok(due) => due,
            Err(e) => {
                self.trigger_check(); // the same pass, at the next run
                result.add_error(format!("Failed to query nosend transactions: {e}"));
                return Ok(result);
            }
        };
        if full {
            *self
                .last_full_pass
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        }
        tracing::debug!(
            task = "check_no_sends",
            full,
            count = due.len(),
            "Asking about nosend transactions"
        );

        let mut pace = tokio::time::interval(ASK_INTERVAL);
        pace.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        for txid in &due {
            pace.tick().await;
            let answer = match self.services.get_merkle_path(txid, false).await {
                Ok(found) => self.complete(txid, &found).await,
                Err(e) => Err(e.to_string()),
            };
            match answer {
                Ok(true) => result.items_processed += 1,
                Ok(false) => {}
                Err(e) => result.add_error(format!("Error checking {txid}: {e}")),
            }
        }

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEIGHT: u32 = 880_000;

    fn asked(minutes: i64, height: u32, ids: std::ops::Range<i64>) -> usize {
        ids.filter(|id| due_at_block(chrono::Duration::minutes(minutes), height, *id))
            .count()
    }

    #[test]
    fn a_request_is_asked_about_by_its_age() {
        const HOUR: i64 = 60;
        const DAY: i64 = 24 * HOUR;
        for (minutes, asked_of_1008) in [
            (0, 0),
            (4, 0),
            (5, 1_008),
            (HOUR - 1, 1_008),
            (HOUR, 168),
            (DAY - 1, 168),
            (DAY, 7),
            (7 * DAY - 1, 7),
            (7 * DAY, 1),
            (365 * DAY, 1),
        ] {
            assert_eq!(asked(minutes, HEIGHT, 0..1_008), asked_of_1008, "{minutes}");
        }
        // One request, over a week of blocks: about hourly, daily, weekly.
        for (minutes, times) in [(HOUR, 168), (DAY, 7), (7 * DAY, 1)] {
            let blocks = (HEIGHT..HEIGHT + 1_008).filter(|h| asked(minutes, *h, 41..42) == 1);
            assert_eq!(blocks.count(), times, "{minutes}");
        }
    }

    /// 1,000 requests, 200 of each age: 234 to 237 asks in a block's
    /// pass, two minutes at two a second.
    #[test]
    fn a_blocks_pass_over_a_thousand_mixed_ages_is_bounded() {
        let ages = [2, 30, 5 * 60, 3 * 24 * 60, 30 * 24 * 60];
        let asks = |height| -> usize {
            (0..5)
                .map(|n| asked(ages[n as usize], height, n * 200..(n + 1) * 200))
                .sum()
        };
        let counts: Vec<usize> = (HEIGHT..HEIGHT + 1_008).map(asks).collect();
        assert_eq!(counts.iter().min(), Some(&234));
        assert_eq!(counts.iter().max(), Some(&237));
    }
}
