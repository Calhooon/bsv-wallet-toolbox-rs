//! Check no-sends task: completes 'nosend' transactions that were mined.
//!
//! The wallet does not broadcast a 'nosend' transaction; the application may
//! (to an overlay, in a batch of its own), and it is then mined like any
//! other. This task asks a provider for its merkle path and hands a found one
//! to the store, which checks it against its own headers and completes the
//! transaction, as the reference's `TaskCheckNoSends` does.
//!
//! When it asks: at each processed block, about the requests due by their age
//! and their last ask ([`is_due`]). The last ask is kept on the request
//! ([`NoSendAsk`]), so a one-shot run asks no more than a daemon does. The
//! ages are the reference's (`TaskCheckNoSends.ts`), which keeps no last ask.

use async_trait::async_trait;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bsv_rs::transaction::MerklePath;
use chrono::{DateTime, TimeDelta, Utc};

use super::{MonitorTask, TaskResult};
use crate::services::{GetMerklePathResult, WalletServices};
use crate::storage::entities::ProvenTxReqStatus;
use crate::storage::{
    FindProvenTxReqsArgs, FindSincePagedArgs, MonitorStorage, NoSendAsk, Paged, ProofIngestOutcome,
};
use crate::Result;

/// The task's interval, and the longest a pass goes on asking unless
/// [`CheckNoSendsTask::with_pass_limit`] says otherwise.
const INTERVAL: Duration = Duration::from_secs(60);

/// Requests read at a time: each row carries its transaction's bytes.
const PAGE: u32 = 100;

/// The time by which a request's age and its last ask are read.
fn now() -> DateTime<Utc> {
    #[cfg(all(test, feature = "sqlite"))]
    let ahead = one_shot_tests::AHEAD.get();
    #[cfg(not(all(test, feature = "sqlite")))]
    let ahead = TimeDelta::zero();
    Utc::now() + ahead
}

/// Whether a request made at `made` and last asked about at `last` is due at
/// the processed `height`: never under five minutes (a batch may still be in
/// the making) nor twice at one height; else at each block up to an hour old,
/// hourly up to a day, daily up to a week, weekly after it. An ask that was
/// not answered is made again after an hour, however old the request is.
fn is_due(made: DateTime<Utc>, last: Option<&NoSendAsk>, height: u32, now: DateTime<Utc>) -> bool {
    let age = now - made;
    if age < TimeDelta::minutes(5) {
        return false;
    }
    let Some(last) = last else {
        return true;
    };
    let wait = if age < TimeDelta::hours(1) {
        TimeDelta::zero()
    } else if age < TimeDelta::days(1) || !last.answered {
        TimeDelta::hours(1)
    } else if age < TimeDelta::weeks(1) {
        TimeDelta::days(1)
    } else {
        TimeDelta::weeks(1)
    };
    let since = now - last.at;
    // A last ask in the future is a clock set back: it holds nothing up.
    height != last.height && (since >= wait || since < TimeDelta::zero())
}

/// Task that completes 'nosend' transactions the chain has mined.
pub struct CheckNoSendsTask<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    storage: Arc<S>,
    services: Arc<V>,
    /// Flag to look for due requests at the next run, with no new block.
    pub check_now: AtomicBool,
    /// The height of the last header the header task processed, 0 before one.
    processed_height: Arc<AtomicU32>,
    /// The height the last pass was made at, 0 before one.
    last_pass: AtomicU32,
    /// How long a pass goes on asking.
    pass_limit: Duration,
    /// The last asks the storage did not keep, by txid.
    not_kept: Mutex<HashMap<String, NoSendAsk>>,
}

impl<S, V> CheckNoSendsTask<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    /// Create a new check no-sends task.
    pub fn new(storage: Arc<S>, services: Arc<V>) -> Self {
        Self::with_processed_height(storage, services, Arc::default())
    }

    /// Create the task on the header task's height
    /// (`NewHeaderTask::processed_height`), the one it goes by where the
    /// storage keeps no proof gate of its own.
    pub fn with_processed_height(
        storage: Arc<S>,
        services: Arc<V>,
        processed_height: Arc<AtomicU32>,
    ) -> Self {
        Self {
            storage,
            services,
            check_now: AtomicBool::new(false),
            processed_height,
            last_pass: AtomicU32::new(0),
            pass_limit: INTERVAL,
            not_kept: Mutex::default(),
        }
    }

    /// Let a pass ask for `limit`; the next run goes on with what is left.
    /// The daemon gives its interval, half the life of the task's lock.
    pub fn with_pass_limit(mut self, limit: Duration) -> Self {
        self.pass_limit = limit;
        self
    }

    /// Whether a pass that `began` then and made `asked` asks is at its limit.
    fn is_spent(&self, began: Instant, asked: usize) -> bool {
        #[cfg(all(test, feature = "sqlite"))]
        let at_cap = asked >= one_shot_tests::ASKS_A_PASS.get();
        #[cfg(not(all(test, feature = "sqlite")))]
        let at_cap = asked == usize::MAX;
        at_cap || began.elapsed() >= self.pass_limit
    }

    /// Look for due requests at the next run, with no new block.
    pub fn trigger_check(&self) {
        self.check_now.store(true, Ordering::SeqCst);
    }

    fn not_kept(&self) -> MutexGuard<'_, HashMap<String, NoSendAsk>> {
        self.not_kept.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The txids due at `height`, each with its last ask: the never asked
    /// first, then the longest since theirs. All are read before the first
    /// ask, so a completed request does not shift the pages after it.
    async fn due(&self, height: u32) -> Result<Vec<(String, Option<NoSendAsk>)>> {
        let now = now();
        let mut due = Vec::new();
        let mut held = HashSet::new();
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
            let mut not_kept = self.not_kept();
            for req in page {
                let kept = NoSendAsk::of(&req.history);
                let last = not_kept.get(&req.txid).or(kept.as_ref());
                if is_due(req.created_at, last, height, now) {
                    due.push((req.txid.clone(), last.cloned()));
                }
                held.insert(req.txid);
            }
            if read < PAGE {
                not_kept.retain(|txid, _| held.contains(txid));
                due.sort_by_key(|(_, last)| last.as_ref().map(|last| last.at));
                return Ok(due);
            }
            offset += read;
        }
    }

    /// Put `ask` in place of the request's `last` one: on the request, or
    /// here where the storage keeps none. `Ok(false)`: another run has asked
    /// since `last`, and nothing is written.
    async fn note(&self, txid: &str, last: Option<&NoSendAsk>, ask: &NoSendAsk) -> Result<bool> {
        let kept = self.storage.note_no_send_ask(txid, last, ask).await?;
        if kept.is_some() {
            self.not_kept().remove(txid);
        } else {
            self.not_kept().insert(txid.to_string(), ask.clone());
        }
        Ok(kept.unwrap_or(true))
    }

    /// Hand a found path to the store, which checks its root against its own
    /// headers before it completes anything. `Ok(true)`: completed.
    async fn complete(
        &self,
        txid: &str,
        found: &GetMerklePathResult,
    ) -> std::result::Result<bool, String> {
        let Some(path) = &found.merkle_path else {
            if let Some(error) = &found.error {
                return Err(error.clone());
            }
            // An earlier provider's failure, or its proof that the headers
            // refuted, is in the notes alone. With none of these, the chain
            // has not mined it.
            let mut failed = found.faults();
            let refuted = found.refuted_witnesses().into_iter();
            failed.extend(refuted.map(|name| format!("{name}: the headers refute its proof")));
            return if failed.is_empty() {
                Ok(false)
            } else {
                Err(failed.join("; "))
            };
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
        INTERVAL // the look for a new block
    }

    async fn run(&self) -> Result<TaskResult> {
        let mut result = TaskResult::new();
        // No proof is stored before a header is processed, so nothing is
        // asked. A remote store keeps its own gate: there the header task's
        // height answers.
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
        let triggered = self.check_now.swap(false, Ordering::SeqCst);
        let new_block = self.last_pass.swap(height, Ordering::SeqCst) != height;
        if !triggered && !new_block {
            return Ok(result);
        }
        let due = match self.due(height).await {
            Ok(due) => due,
            Err(e) => {
                self.trigger_check(); // the same pass, at the next run
                result.add_error(format!("Failed to query nosend transactions: {e}"));
                return Ok(result);
            }
        };
        tracing::debug!(
            task = "check_no_sends",
            height,
            count = due.len(),
            "Asking about nosend transactions"
        );

        let began = Instant::now();
        for (asked, (txid, last)) in due.iter().enumerate() {
            if asked > 0 && self.is_spent(began, asked) {
                self.trigger_check(); // the rest, at the next run
                tracing::debug!(
                    task = "check_no_sends",
                    asked,
                    left = due.len() - asked,
                    "The pass is at its limit: the next run goes on"
                );
                break;
            }
            // Claimed before it is made, as one not answered: another run
            // leaves it, and one cut short is made again after an hour.
            let mut ask = NoSendAsk {
                at: now(),
                height,
                answered: false,
            };
            match self.note(txid, last.as_ref(), &ask).await {
                Ok(true) => {}
                Ok(false) => continue, // another run has just asked
                Err(e) => {
                    result.add_error(format!("not asked about {txid}: {e}"));
                    continue;
                }
            }
            let answer = match self.services.get_merkle_path(txid, false).await {
                Ok(found) => self.complete(txid, &found).await,
                Err(e) => Err(e.to_string()),
            };
            match answer {
                Ok(true) => result.items_processed += 1,
                Ok(false) => {
                    let claim = ask.clone();
                    ask.answered = true;
                    if let Err(e) = self.note(txid, Some(&claim), &ask).await {
                        result.add_error(format!("could not keep the answer about {txid}: {e}"));
                    }
                }
                Err(e) => result.add_error(format!("Error checking {txid}: {e}")),
            }
        }

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: i64 = 60;
    const DAY: i64 = 24 * HOUR;

    #[test]
    fn a_request_is_due_by_its_age_and_its_last_ask() {
        let now = Utc::now();
        let ago = |minutes| now - TimeDelta::minutes(minutes);
        let due = |age, since: Option<i64>, blocks: u32, answered| {
            let last = since.map(|since| NoSendAsk {
                at: ago(since),
                height: 880_000,
                answered,
            });
            is_due(ago(age), last.as_ref(), 880_000 + blocks, now)
        };
        assert!(!due(4, None, 1, true));
        for age in [5, HOUR, DAY, 7 * DAY, 365 * DAY] {
            assert!(due(age, None, 0, true), "{age}: never asked");
            assert!(!due(age, Some(8 * DAY), 0, true), "{age}: no new block");
            assert!(due(age, Some(-1), 1, true), "{age}: the clock set back");
        }
        assert!(due(5, Some(0), 1, true));
        assert!(due(HOUR - 1, Some(0), 1, true));
        for (from, to, wait) in [
            (HOUR, DAY - 1, HOUR),
            (DAY, 7 * DAY - 1, DAY),
            (7 * DAY, 365 * DAY, 7 * DAY),
        ] {
            for age in [from, to] {
                assert!(!due(age, Some(wait - 1), 1, true), "{age}");
                assert!(due(age, Some(wait), 1, true), "{age}");
                assert!(!due(age, Some(HOUR - 1), 1, false), "{age}: not answered");
                assert!(due(age, Some(HOUR), 1, false), "{age}: not answered");
            }
        }
    }
}

#[cfg(all(test, feature = "sqlite"))]
#[path = "check_no_sends_tests.rs"]
mod one_shot_tests;
