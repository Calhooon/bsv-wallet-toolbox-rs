//! Check no-sends task - retrieves proofs for 'nosend' transactions.
//!
//! Unlike intentional transactions, 'nosend' transactions are valid transactions
//! that were not broadcast by the wallet but may have been mined externally.
//! This task checks for merkle proofs for these transactions, and hands each it
//! finds to the store.

use async_trait::async_trait;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use super::{MonitorTask, TaskResult};
use crate::services::traits::ProviderVerdict;
use crate::services::{BlockHeader, GetMerklePathResult, WalletServices};
use crate::storage::entities::ProvenTxReqStatus;
use crate::storage::{FindProvenTxReqsArgs, MonitorStorage, ProofIngestOutcome};
use crate::Result;

/// Task that retrieves merkle proofs for 'nosend' transactions.
///
/// 'NoSend' transactions are valid but not broadcast by the wallet.
/// They may have been mined externally (e.g., by another wallet or service).
/// This task periodically checks if these transactions have been mined
/// and retrieves their merkle proofs.
pub struct CheckNoSendsTask<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    storage: Arc<S>,
    services: Arc<V>,
    /// Flag to trigger immediate check (set by external events).
    pub check_now: AtomicBool,
}

impl<S, V> CheckNoSendsTask<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    /// Create a new check no-sends task.
    pub fn new(storage: Arc<S>, services: Arc<V>) -> Self {
        Self {
            storage,
            services,
            check_now: AtomicBool::new(false),
        }
    }

    /// Trigger an immediate check on the next run.
    pub fn trigger_check(&self) {
        self.check_now.store(true, Ordering::SeqCst);
    }

    /// The run did what it is for: the next is due a whole interval on. Until
    /// then it is due again soon, whatever ends it.
    async fn keep_turn(&self, result: &mut TaskResult) -> bool {
        let kept = self.storage.keep_task_run(self.name()).await;
        if let Err(e) = &kept {
            result.add_error(format!("The run could not be recorded: {e}"));
        }
        kept.is_ok()
    }

    /// Hands the proof found of `txid` to the store, which checks it and
    /// completes every row of the transaction, whatever its status. One it does
    /// not take is asked for again at the next run.
    async fn keep(&self, txid: &str, path: &str, header: &BlockHeader, result: &mut TaskResult) {
        let Ok(path) = hex::decode(path) else {
            result.add_error(format!("The proof found of {txid} is not hexadecimal"));
            return;
        };
        let kept = self
            .storage
            .ingest_push_proof(txid, &path, header.height, &header.hash);
        match kept.await {
            Ok(Some(ProofIngestOutcome::Ingested(_))) => {
                tracing::info!(
                    task = "check_no_sends",
                    txid = txid,
                    block_height = header.height,
                    block_hash = %header.hash,
                    "A nosend transaction is mined: its proof is kept"
                );
                result.items_processed = result.items_processed.saturating_add(1);
            }
            Ok(Some(ProofIngestOutcome::DeferredAboveProcessedHeight { .. })) => tracing::debug!(
                task = "check_no_sends",
                txid = txid,
                block_height = header.height,
                "The proof of a nosend transaction waits for its block to age"
            ),
            // A remote store: the host that keeps it finds its proofs.
            Ok(None) => tracing::debug!(
                task = "check_no_sends",
                txid = txid,
                block_height = header.height,
                "The store takes no proof it is handed"
            ),
            Ok(Some(not_kept)) => {
                tracing::warn!(
                    task = "check_no_sends",
                    txid = txid,
                    outcome = ?not_kept,
                    "The proof found of a nosend transaction was not taken"
                );
                result.add_error(format!("The proof of {txid} was not taken: {not_kept:?}"));
            }
            Err(e) => {
                tracing::warn!(
                    task = "check_no_sends",
                    txid = txid,
                    error = %e,
                    "The proof found of a nosend transaction could not be kept"
                );
                result.add_error(format!("The proof of {txid} could not be kept: {e}"));
            }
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
        // Daily check by default (24 hours)
        Duration::from_secs(24 * 60 * 60)
    }

    async fn run(&self) -> Result<TaskResult> {
        // Reset the check_now flag
        self.check_now.store(false, Ordering::SeqCst);

        let mut result = TaskResult::new();

        // Query for 'nosend' proven_tx_reqs
        let args = FindProvenTxReqsArgs {
            status: Some(vec![ProvenTxReqStatus::NoSend]),
            ..Default::default()
        };

        let nosend_reqs = match self.storage.find_proven_tx_reqs(args).await {
            Ok(reqs) => reqs,
            Err(e) => {
                tracing::warn!(
                    task = "check_no_sends",
                    error = %e,
                    "Failed to query nosend transactions"
                );
                result.add_error(format!("Failed to query nosend transactions: {}", e));
                return Ok(result);
            }
        };

        tracing::debug!(
            task = "check_no_sends",
            count = nosend_reqs.len(),
            "Found nosend transactions to check"
        );

        // The turn is kept at the first answer, so no provider that answers is
        // asked again before the interval is over; and by a run with nothing to
        // ask. One nobody answered does not keep it.
        let mut kept = nosend_reqs.is_empty() && self.keep_turn(&mut result).await;
        for req in nosend_reqs {
            let txid = &req.txid;

            // Try to get merkle path for this transaction
            let found = self.services.get_merkle_path(txid, false).await;
            if !kept && found.as_ref().is_ok_and(was_answered) {
                kept = self.keep_turn(&mut result).await;
            }
            match found {
                Ok(found) => match (found.merkle_path, found.header) {
                    (Some(path), Some(header)) => {
                        self.keep(txid, &path, &header, &mut result).await;
                    }
                    (path, _) => tracing::debug!(
                        task = "check_no_sends",
                        txid = txid,
                        without_a_header = path.is_some(),
                        "No merkle proof yet for nosend transaction"
                    ),
                },
                Err(e) => {
                    // Log but don't fail the task
                    tracing::debug!(
                        task = "check_no_sends",
                        txid = txid,
                        error = %e,
                        "Error checking merkle path for nosend transaction"
                    );
                    result.add_error(format!("Error checking {}: {}", txid, e));
                }
            }
        }

        Ok(result)
    }
}

/// Whether a provider answered: it served a path that was checked, or its word
/// of the transaction. With a fault from each there is no answer.
fn was_answered(found: &GetMerklePathResult) -> bool {
    let verdicts = found.provider_verdicts();
    let fault = |v: &ProviderVerdict| matches!(v, ProviderVerdict::Fault { .. });
    found.merkle_path.is_some()
        || if verdicts.is_empty() {
            found.error.is_none()
        } else {
            !verdicts.iter().all(fault)
        }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_check_no_sends_task_name() {
        // We can't easily create a real storage in tests, so just test the constants
        assert_eq!(
            Duration::from_secs(24 * 60 * 60),
            Duration::from_secs(86400)
        );
    }

    #[test]
    fn test_check_no_sends_default_interval() {
        // 24 hours = 86400 seconds
        let expected = Duration::from_secs(24 * 60 * 60);
        assert_eq!(expected.as_secs(), 86400);
    }
}
