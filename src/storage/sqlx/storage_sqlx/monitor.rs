// =============================================================================
// MonitorStorage Implementation
// =============================================================================

use crate::services::broadcast_memory::BROADCAST_STATUS_SEEN;

use super::{
    async_trait, Duration, HeaderTrackerState, MonitorStorage, ProofIngestOutcome, ProvenTxAnchor,
    ProvenTxReqStatus, PurgeParams, PurgeResults, Result, ReviewStatusResult,
    StorageProcessActionResults, StorageSqlx, TxSynchronizedStatus,
};

#[async_trait]
impl MonitorStorage for StorageSqlx {
    fn set_offer_pace(&self, pace: crate::services::cadence::OfferPace) -> Result<()> {
        self.refuse_shared()?;
        self.set_offer_pace_impl(pace)
    }

    fn reask_is_due(&self) -> bool {
        StorageSqlx::reask_is_due(self)
    }

    async fn ask_for_proof_next(&self, txid: &str) -> Result<()> {
        self.refuse_second().await?;
        self.ask_for_proof_next_impl(txid).await
    }

    async fn max_acceptable_proof_height(&self) -> Result<u32> {
        let mut conn = self.pool().acquire().await?;
        let height = super::monitor_state::read_proof_gate_on(&mut conn).await?;
        drop(conn);
        self.refuse_second().await?;
        Ok(height)
    }

    async fn set_max_acceptable_proof_height(&self, height: u32) -> Result<()> {
        let mut tx = self.write_tx().await?;
        super::monitor_state::write_proof_gate_on(&mut tx, height).await?;
        super::commit(tx).await
    }

    async fn load_header_tracker_state(&self) -> Result<Option<HeaderTrackerState>> {
        let mut conn = self.pool().acquire().await?;
        let state = super::monitor_state::read_header_tracker_on(&mut conn).await?;
        drop(conn);
        self.refuse_second().await?;
        Ok(state)
    }

    async fn save_header_tracker_state(&self, state: &HeaderTrackerState) -> Result<()> {
        let mut tx = self.write_tx().await?;
        super::monitor_state::write_header_tracker_on(&mut tx, state).await?;
        super::commit(tx).await
    }

    async fn set_proven_tx_block_hash_if_empty(
        &self,
        txid: &str,
        block_hash: &str,
    ) -> Result<bool> {
        self.refuse_second().await?;
        self.set_proven_tx_block_hash_if_empty_impl(txid, block_hash)
            .await
    }

    async fn find_proven_txs_by_block_hash(&self, block_hash: &str) -> Result<Vec<ProvenTxAnchor>> {
        let found = self.find_proven_txs_by_block_hash_impl(block_hash).await?;
        self.refuse_second().await?;
        Ok(found)
    }

    async fn find_proven_txs_in_heights(
        &self,
        min_height: u32,
        max_height: u32,
    ) -> Result<Vec<ProvenTxAnchor>> {
        let found = self
            .find_proven_txs_in_heights_impl(min_height, max_height)
            .await?;
        self.refuse_second().await?;
        Ok(found)
    }

    async fn demote_stale_proof(&self, txid: &str) -> Result<bool> {
        self.refuse_second().await?;
        self.demote_stale_proof_impl(txid).await
    }

    async fn announce_lost_proof(&self, txid: &str) -> Result<crate::storage::BroadcastOutcome> {
        self.refuse_second().await?;
        self.announce_lost_proof_impl(txid).await
    }

    async fn note_lost_proof_refusal(&self, txid: &str, verdict: &str) -> Result<()> {
        self.refuse_second().await?;
        self.note_lost_proof_refusal_impl(txid, verdict).await
    }

    async fn synchronize_transaction_statuses(&self) -> Result<Vec<TxSynchronizedStatus>> {
        self.refuse_second().await?;
        if let Err(e) = self.return_change_left_closed().await {
            tracing::warn!(error = %e, "the change an earlier version left closed was not looked at; the next pass does");
        }
        // A competitor a broadcaster's word named is asked for first: its
        // checked proof is the one evidence for the double-spend word
        // (bsv-stack-lean #66). Then this wallet's own requests.
        let mut results = self.ask_queued_competitor_proofs().await?;
        results.extend(self.synchronize_own_reqs().await?);
        Ok(results)
    }

    async fn send_waiting_transactions(
        &self,
        min_transaction_age: Duration,
    ) -> Result<Option<StorageProcessActionResults>> {
        self.refuse_second().await?;
        self.send_waiting_transactions_impl(min_transaction_age)
            .await
    }

    async fn abort_abandoned(&self, timeout: Duration) -> Result<()> {
        self.refuse_second().await?;
        self.abort_abandoned_impl(timeout).await
    }

    async fn un_fail(&self) -> Result<()> {
        self.refuse_second().await?;
        self.un_fail_impl().await
    }

    async fn review_status(&self) -> Result<ReviewStatusResult> {
        self.refuse_second().await?;
        self.review_status_impl().await
    }

    async fn purge_data(&self, params: PurgeParams) -> Result<PurgeResults> {
        self.refuse_second().await?;
        self.purge_data_impl(params).await
    }

    async fn compact_input_beefs(&self) -> Result<u32> {
        self.refuse_second().await?;
        self.compact_input_beefs_impl().await
    }

    async fn try_acquire_task_lock(
        &self,
        task_name: &str,
        instance_id: &str,
        ttl: Duration,
    ) -> Result<bool> {
        self.refuse_second().await?;
        let now = std::time::Instant::now();
        let mut locks = self.task_locks.write().await;

        // Check if there's an existing lock
        if let Some((holder, expiry)) = locks.get(task_name) {
            if *expiry > now {
                // Lock is still valid
                if holder == instance_id {
                    // We already hold it - extend the TTL
                    locks.insert(task_name.to_string(), (instance_id.to_string(), now + ttl));
                    return Ok(true);
                }
                // Another instance holds it
                return Ok(false);
            }
            // Lock has expired - fall through to acquire
        }

        // Acquire the lock
        locks.insert(task_name.to_string(), (instance_id.to_string(), now + ttl));
        Ok(true)
    }

    async fn release_task_lock(&self, task_name: &str, instance_id: &str) -> Result<()> {
        self.refuse_second().await?;
        let mut locks = self.task_locks.write().await;
        if let Some((holder, _)) = locks.get(task_name) {
            if holder == instance_id {
                locks.remove(task_name);
            }
        }
        Ok(())
    }

    async fn update_proven_tx_req_status(
        &self,
        proven_tx_req_id: i64,
        new_status: ProvenTxReqStatus,
    ) -> Result<()> {
        self.refuse_second().await?;
        self.update_proven_tx_req_status_impl(proven_tx_req_id, new_status)
            .await
    }

    async fn mark_transaction_seen_on_network(&self, txid: &str) -> Result<bool> {
        self.mark_transaction_seen_on_network_by(
            txid,
            crate::services::broadcast_memory::BROADCAST_PROVIDER_NETWORK,
        )
        .await
    }

    async fn mark_transaction_seen_on_network_by(
        &self,
        txid: &str,
        provider: &str,
    ) -> Result<bool> {
        // A frame that says the network has seen or mined the transaction is
        // a take, through the one write that applies a take
        // (`competitor_proof::apply_take_on`), and the frame's lift is ONE
        // store write with nothing awaited ahead of it: no service, no
        // tracker and no read from the reader pool comes before the writer,
        // so a held store answers after the writer's one wait. The stored
        // competitors are read on the writer's own connection
        // (`recorded_check_on`): one with its root-check record refuses the
        // lift (`takeNotCounted`); a stored proof with no record makes it
        // wait (`takeNotCounted`, why `storedProofNotChecked`), nothing
        // raised, and the send-waiting pass, which asks the tracker before
        // its own take, applies or refuses it; with none the write lifts
        // the request to `unmined` and every row of the txid neither
        // `failed` nor `completed` to `unproven`, and records the
        // provider's `seen` beside them.
        let mut tx = self.write_tx().await?;
        let check = super::super::competitor_proof::recorded_check_on(&mut tx, txid).await?;
        let now = chrono::Utc::now();
        let (rows, reqs, failed, held) = seen_counts_on(&mut tx, txid).await?;
        if held > 0 && rows == 0 && reqs == 0 && failed == 0 {
            // The store holds the txid and nothing of it is left for a take
            // to read (a replayed frame, a txid another take lifted): the
            // provider's take is recorded unless a competitor stands or
            // waits beside it, and nothing else is written. A `failed`
            // outgoing row is the take write's to judge by its state.
            if check.standing.is_none() && check.undecided.is_none() {
                super::super::held_receipts::record_take_on(
                    &mut tx,
                    txid,
                    provider,
                    BROADCAST_STATUS_SEEN,
                )
                .await?;
                super::record_last_take_on(&mut tx, txid, &[(provider, BROADCAST_STATUS_SEEN)])
                    .await?;
            }
            super::commit(tx).await?;
            return Ok(false);
        }
        let applied = super::super::competitor_proof::apply_take_on(
            &mut tx,
            &check,
            &[(provider, BROADCAST_STATUS_SEEN)],
            super::super::competitor_proof::TakeRows::Held,
            now,
        )
        .await?;
        let recovered = failed > 0 && seen_counts_on(&mut tx, txid).await?.2 < failed;
        super::commit(tx).await?;
        let updated = applied.applied() && (rows > 0 || reqs > 0 || recovered);
        if updated {
            tracing::info!(txid = %txid, provider = %provider, "seen on the network: the take applied");
        } else if !applied.applied() {
            tracing::info!(txid = %txid, provider = %provider, applied = ?applied, "seen on the network: the take raised nothing");
        }
        Ok(updated)
    }

    async fn mark_transaction_rejected(&self, txid: &str, double_spend: bool) -> Result<bool> {
        self.refuse_second().await?;
        self.mark_transaction_rejected_impl(txid, double_spend)
            .await
    }

    async fn mark_transaction_rejected_by(
        &self,
        txid: &str,
        provider: &str,
        double_spend: bool,
    ) -> Result<bool> {
        self.refuse_second().await?;
        // A broadcaster's word is a hint (bsv-stack-lean #66; its tracker
        // charter, section 2): `rejected` is the node's rules run locally
        // and `conflicted` a mined competitor's checked proof, neither of
        // which this word is. The refusing broadcaster is remembered (it
        // never skips this txid as an ancestor again), the word goes on the
        // request's history, and the transaction keeps its word: the re-ask
        // and the proof task decide. A competitor the word names is queued
        // by `queue_competitor_proof_asks`. Until 0.7.4 the refusal was
        // final when no other source held the transaction (#357).
        self.record_broadcast_status_quiet(
            txid,
            provider,
            crate::services::broadcast_memory::BROADCAST_STATUS_REJECTED,
        )
        .await;
        self.note_on_req_history(
            txid,
            serde_json::json!({
                "when": chrono::Utc::now().to_rfc3339(),
                "what": "broadcasterRefusalHint",
                "provider": provider,
                "doubleSpend": double_spend,
            }),
        )
        .await?;
        tracing::warn!(
            txid = %txid,
            provider = %provider,
            double_spend = double_spend,
            marker = "broadcaster_refusal_hint",
            "a broadcaster refused the transaction: a hint, no word written; the re-ask and the proof task decide"
        );
        Ok(false)
    }

    async fn queue_competitor_proof_asks(&self, txid: &str, competitors: &[String]) -> Result<()> {
        self.refuse_second().await?;
        self.queue_competitors(txid, competitors).await.map(|_| ())
    }

    async fn ingest_push_proof(
        &self,
        txid: &str,
        merkle_path: &[u8],
        block_height: u32,
        block_hash: &str,
    ) -> Result<Option<ProofIngestOutcome>> {
        self.refuse_second().await?;
        self.ingest_push_proof_impl(txid, merkle_path, block_height, block_hash)
            .await
    }
}
/// Of `txid`: its rows a take would lift, its requests a take would raise,
/// its `failed` outgoing rows, which a take reads by their state
/// (`abort_recovery`), and every row and request the store holds of it.
async fn seen_counts_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
) -> Result<(i64, i64, i64, i64)> {
    Ok(sqlx::query_as(
        "SELECT \
           (SELECT COUNT(*) FROM transactions WHERE txid = ?1 \
              AND status NOT IN ('failed', 'completed', 'unproven')), \
           (SELECT COUNT(*) FROM proven_tx_reqs WHERE txid = ?1 \
              AND status NOT IN ('completed', 'unmined')), \
           (SELECT COUNT(*) FROM transactions WHERE txid = ?1 \
              AND status = 'failed' AND is_outgoing = 1), \
           (SELECT COUNT(*) FROM transactions WHERE txid = ?1) \
             + (SELECT COUNT(*) FROM proven_tx_reqs WHERE txid = ?1)",
    )
    .bind(txid)
    .fetch_one(&mut *conn)
    .await?)
}

#[cfg(test)]
mod tests {
    use super::super::{Duration, MonitorStorage, StorageSqlx};

    // =========================================================================
    // Task Lock Tests
    // =========================================================================

    #[tokio::test]
    async fn test_task_lock_acquire_and_release() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        let ttl = Duration::from_secs(60);

        // Acquire should succeed
        let acquired = storage
            .try_acquire_task_lock("test_task", "instance_a", ttl)
            .await
            .unwrap();
        assert!(acquired);

        // Release should succeed
        storage
            .release_task_lock("test_task", "instance_a")
            .await
            .unwrap();

        // After release, another instance can acquire
        let acquired = storage
            .try_acquire_task_lock("test_task", "instance_b", ttl)
            .await
            .unwrap();
        assert!(acquired);
    }

    #[tokio::test]
    async fn test_task_lock_contention() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        let ttl = Duration::from_secs(60);

        // Instance A acquires the lock
        let acquired = storage
            .try_acquire_task_lock("test_task", "instance_a", ttl)
            .await
            .unwrap();
        assert!(acquired);

        // Instance B should fail to acquire
        let acquired = storage
            .try_acquire_task_lock("test_task", "instance_b", ttl)
            .await
            .unwrap();
        assert!(!acquired);

        // Instance A can re-acquire (extend TTL)
        let acquired = storage
            .try_acquire_task_lock("test_task", "instance_a", ttl)
            .await
            .unwrap();
        assert!(acquired);
    }

    #[tokio::test]
    async fn test_task_lock_expiry() {
        let storage = StorageSqlx::in_memory().await.unwrap();

        // Acquire with a very short TTL
        let ttl = Duration::from_millis(1);
        let acquired = storage
            .try_acquire_task_lock("test_task", "instance_a", ttl)
            .await
            .unwrap();
        assert!(acquired);

        // Wait for TTL to expire
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Instance B should now be able to acquire the expired lock
        let acquired = storage
            .try_acquire_task_lock("test_task", "instance_b", Duration::from_secs(60))
            .await
            .unwrap();
        assert!(acquired);
    }

    #[tokio::test]
    async fn test_task_lock_different_tasks() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        let ttl = Duration::from_secs(60);

        // Different tasks should have independent locks
        let acquired_a = storage
            .try_acquire_task_lock("task_one", "instance_a", ttl)
            .await
            .unwrap();
        assert!(acquired_a);

        let acquired_b = storage
            .try_acquire_task_lock("task_two", "instance_a", ttl)
            .await
            .unwrap();
        assert!(acquired_b);

        // Another instance should be blocked on task_one but not task_three
        let blocked = storage
            .try_acquire_task_lock("task_one", "instance_b", ttl)
            .await
            .unwrap();
        assert!(!blocked);

        let ok = storage
            .try_acquire_task_lock("task_three", "instance_b", ttl)
            .await
            .unwrap();
        assert!(ok);
    }
}
