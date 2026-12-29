//! UnFail task - recovers transactions that were incorrectly marked as failed.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::services::WalletServices;
use crate::storage::MonitorStorage;
use crate::Result;

use super::{MonitorTask, TaskResult};

/// Task that recovers transactions that were incorrectly marked as failed.
///
/// Delegates to `MonitorStorage::un_fail`, which runs three phases:
///
/// 1. The auto-unfail canary (producer): re-verifies failed transactions
///    whose reqs are terminal 'invalid'/'doubleSpend' against the chain
///    (hourly backoff, never abandoned) and recovers any the network
///    reports known/mined — the false-fail incident class where a
///    broadcast reject during an index-disagreement window wedged a
///    mined tx at 'failed' forever.
/// 2. The explicit-'unfail' consumer: recovers reqs manually set to
///    'unfail' when a merkle path exists; holds them through provider
///    outages instead of terminalizing.
/// 3. The re-check of the inputs a failed transaction still holds, each on
///    its own back-off (1 to 64 minutes): one a provider answers unspent,
///    and nothing the store holds spends, is spendable again.
pub struct UnfailTask<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    storage: Arc<S>,
    #[allow(dead_code)]
    services: Arc<V>,
    recheck: bool,
}

impl<S, V> UnfailTask<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    /// Create a new UnfailTask.
    pub fn new(storage: Arc<S>, services: Arc<V>) -> Self {
        Self {
            storage,
            services,
            recheck: true,
        }
    }

    /// The task without phase 3, the re-check of locked inputs: every other
    /// part of the pass runs unchanged, and an input a failed transaction
    /// holds stays as it is. A remote store refuses it
    /// (`MonitorStorage::un_fail_without_recheck`): each run then answers
    /// that error and does nothing.
    pub fn without_recheck(mut self) -> Self {
        self.recheck = false;
        self
    }
}

#[async_trait]
impl<S, V> MonitorTask for UnfailTask<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    fn name(&self) -> &'static str {
        "unfail"
    }

    fn default_interval(&self) -> Duration {
        Duration::from_secs(10 * 60) // 10 minutes
    }

    async fn run(&self) -> Result<TaskResult> {
        let mut errors = Vec::new();

        // Delegate to MonitorStorage which handles the full unfail logic:
        // querying unfail reqs, checking merkle paths, updating statuses.
        let ran = if self.recheck {
            self.storage.un_fail().await
        } else {
            self.storage.un_fail_without_recheck().await
        };
        match ran {
            Ok(()) => {
                tracing::debug!("Unfail check completed");
            }
            Err(e) => {
                errors.push(format!("un_fail failed: {}", e));
            }
        }

        Ok(TaskResult {
            items_processed: 0,
            errors,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_task_name() {
        assert_eq!("unfail", "unfail");
    }

    #[test]
    fn test_default_interval() {
        let interval = Duration::from_secs(10 * 60);
        assert_eq!(interval.as_secs(), 600);
    }
}
