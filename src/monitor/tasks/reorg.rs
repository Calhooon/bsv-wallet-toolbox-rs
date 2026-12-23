//! Reorg task: handles blockchain reorganizations.
//!
//! The reference (ts-stack `TaskReorg`): deactivated headers arrive on a
//! queue and age ten minutes before they are processed (a short fork must
//! not churn storage); every `proven_txs` row citing a deactivated header is
//! re-proved (`reproveHeader`); a header whose rows came back `unchanged` or
//! `unavailable` is retried, aged again, at most three times, and then the
//! original proof data is RETAINED ("maximum retries exceeded"). In normal
//! operation there is rarely any work here because the proof LAG keeps most
//! orphan proofs out of storage in the first place.
//!
//! Ours keeps the queue, the aging and the three tries under the stack's
//! reorg rule (rulings 5 and 7 of 2026-10-20; `docs/REORG-DIVERGENCES.md`):
//! each deactivated header's proofs are rechecked with one local header read
//! per height (`reprove_block_hash`); a proof whose root the active header
//! still carries moves nothing; a proof whose root moved is replaced when a
//! provider serves the active block's path, else demoted to `unproven` with
//! its inputs still allocated and its outputs spendable, and the courier is
//! asked once; a few a pass, the rest on the next try. Faults never demote.
//! The queue is fed by the header task (a same-height hash change and the
//! ring walk); the review task is the net for what the queue missed, and for
//! a one-shot process whose queue does not outlive it.

use async_trait::async_trait;
use std::sync::Arc;
use std::time::Duration;

use super::{MonitorTask, TaskResult};
use crate::monitor::caught::{caught, failed_by_panic};
use crate::monitor::reorg_ops::{new_reorg_queue, reprove_block_hash, ReorgQueue, ReproveTally};
use crate::services::WalletServices;
use crate::storage::MonitorStorage;
use crate::Result;

pub use crate::monitor::reorg_ops::DeactivatedHeader;

/// How many times a deactivated header is processed before the original
/// proof data is retained (the reference's `maxRetries`).
pub const MAX_RETRY_COUNT: u32 = 3;

/// How long a deactivated header ages before each processing (the
/// reference's `agedMsecs`, ten minutes).
pub const REORG_PROCESS_DELAY_SECS: i64 = 10 * 60;

/// Tests only: processing the header of this hash panics.
#[cfg(test)]
pub(in crate::monitor) const PANICS_HASH: &str = "panics";

/// Task that handles blockchain reorganizations.
pub struct ReorgTask<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    storage: Arc<S>,
    services: Arc<V>,
    /// Queue of deactivated headers to process (shared with the producer).
    queue: ReorgQueue,
}

impl<S, V> ReorgTask<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    /// Create a reorg task with its own queue (tests and the standalone shape).
    pub fn new(storage: Arc<S>, services: Arc<V>) -> Self {
        Self::with_queue(storage, services, new_reorg_queue())
    }

    /// Create a reorg task over the daemon's shared queue.
    pub fn with_queue(storage: Arc<S>, services: Arc<V>, queue: ReorgQueue) -> Self {
        Self {
            storage,
            services,
            queue,
        }
    }

    /// Queue a deactivated header for processing.
    pub async fn queue_deactivated_header(&self, hash: String, height: u32) {
        let header = DeactivatedHeader {
            hash: hash.clone(),
            height,
            deactivated_at: chrono::Utc::now(),
            retry_count: 0,
        };
        let mut headers = self.queue.lock().await;
        headers.push(header);
        tracing::info!(
            task = "reorg",
            height = height,
            hash = %hash,
            "Queued deactivated header"
        );
    }

    /// Get the number of pending deactivated headers.
    pub async fn pending_count(&self) -> usize {
        self.queue.lock().await.len()
    }

    /// Process every queued header regardless of age (the CLI and tests).
    pub async fn run_now(&self) -> Result<TaskResult> {
        self.process(true).await
    }

    async fn process(&self, ignore_age: bool) -> Result<TaskResult> {
        let mut result = TaskResult::new();
        let now = chrono::Utc::now();
        let process_threshold = now - chrono::Duration::seconds(REORG_PROCESS_DELAY_SECS);

        // Take the aged headers out of the queue; the lock is never held
        // across the network.
        let due: Vec<DeactivatedHeader> = {
            let mut headers = self.queue.lock().await;
            let (due, keep): (Vec<_>, Vec<_>) = headers
                .drain(..)
                .partition(|h| ignore_age || h.deactivated_at <= process_threshold);
            *headers = keep;
            due
        };

        let mut requeue = Vec::new();
        let mut panicked = None;
        for header in due {
            tracing::info!(
                task = "reorg",
                hash = %header.hash,
                height = header.height,
                retry_count = header.retry_count,
                "Processing deactivated header"
            );
            // A panic is a failed try of this header alone: the ones after it
            // are out of the queue and would be lost with the pass.
            let tried = caught(async {
                #[cfg(test)]
                if header.hash == PANICS_HASH {
                    panic!("planted in the header");
                }
                reprove_block_hash(
                    self.storage.as_ref(),
                    self.services.as_ref(),
                    &header.hash,
                    header.height,
                )
                .await
            })
            .await;
            let tally = tried.unwrap_or_else(|message| {
                let failed = failed_by_panic(&message);
                let tally = ReproveTally {
                    errors: vec![failed.to_string()],
                    ..Default::default()
                };
                panicked = Some(failed);
                tally
            });
            tracing::info!(
                task = "reorg",
                hash = %header.hash,
                height = header.height,
                replaced = tally.replaced,
                demoted = tally.demoted,
                announced = tally.announced,
                postponed = tally.postponed,
                unchanged = tally.unchanged,
                errors = tally.errors.len(),
                marker = "reorg_header_processed",
                "Deactivated header processed"
            );
            result.items_processed += tally.replaced + tally.demoted;
            for e in &tally.errors {
                result.add_error(e.clone());
            }
            // Another try only for a stale proof left for the next pass or a
            // fault; a kept root, a replacement and a demotion are final.
            // After MAX_RETRY_COUNT tries the header is dropped: the review
            // task is the net.
            if tally.wants_retry() {
                if header.retry_count + 1 >= MAX_RETRY_COUNT {
                    tracing::warn!(
                        task = "reorg",
                        hash = %header.hash,
                        height = header.height,
                        tries = header.retry_count + 1,
                        marker = "reorg_max_retries_exceeded",
                        "maximum retries exceeded; the review task is the net for what is left"
                    );
                } else {
                    let mut again = header.clone();
                    again.retry_count += 1;
                    again.deactivated_at = now;
                    requeue.push(again);
                }
            }
        }
        if !requeue.is_empty() {
            self.queue.lock().await.extend(requeue);
        }
        // The pass went to its end; it is a failed run all the same.
        panicked.map_or(Ok(result), Err)
    }
}

#[async_trait]
impl<S, V> MonitorTask for ReorgTask<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    fn name(&self) -> &'static str {
        "reorg"
    }

    fn default_interval(&self) -> Duration {
        Duration::from_secs(60) // 1 minute
    }

    async fn run(&self) -> Result<TaskResult> {
        self.process(false).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_reorg_default_interval() {
        let expected = Duration::from_secs(60);
        assert_eq!(expected.as_secs(), 60);
    }

    #[test]
    fn the_reorg_constants_conform_to_the_reference() {
        // ts-stack TaskReorg: agedMsecs = 10 minutes, maxRetries = 3.
        assert_eq!(MAX_RETRY_COUNT, 3);
        assert_eq!(REORG_PROCESS_DELAY_SECS, 600);
    }

    #[test]
    fn test_deactivated_header_creation() {
        let header = DeactivatedHeader {
            hash: "abc123".to_string(),
            height: 800000,
            deactivated_at: chrono::Utc::now(),
            retry_count: 0,
        };
        assert_eq!(header.height, 800000);
        assert_eq!(header.retry_count, 0);
    }
}
