use super::{
    commit, parse_input_txids, rebuild_beef_for_broadcast, Error, Result, StorageSqlx,
    WalletStorageReader,
};

/// Demote one stored proof on an open connection: REVERT TO THE PRE-PROOF
/// STATE with the bytes preserved, inside the caller's transaction, in this
/// order (steps 1 and 2 clear the foreign keys the delete in step 4 needs
/// cleared):
///
/// 1. `proven_tx_reqs`: the row goes back to `unmined`, attempts 0, no proof
///    link; when the completed row had been purged, a new `unmined` row is
///    inserted with the raw bytes taken from the proof row, so the bytes
///    survive even after the 30-day purge cleared `transactions.raw_tx`;
///    a txid with no transaction row (a competitor's proof row alone) gets
///    no request.
/// 2. `transactions`: every row linked to the proof but a `failed` one
///    and a held receipt (a received row reading `sending`, which stays
///    `sending`), and a `completed` row for the txid left without a link,
///    goes back to `unproven`, its
///    `raw_tx` restored from the proof row when the purge had cleared it.
///    `unproven` is in every spendable set (coin selection, `list_outputs`,
///    `list_actions`, the adoption pass), so the coins stay visible.
/// 3. `broadcast_seen`: the terminal `mined` rows are forgotten
///    ([`super::broadcast_seen::forget_mined_on`], the one sanctioned
///    downgrade), so reduced sends carry the transaction again.
/// 4. the `proven_txs` row is deleted.
/// 5. a `failed` row of the txid stays `failed`, its outputs closed: a
///    refuted proof is no evidence that the transaction lives. Its request
///    reads `unmined` only for a live row of the txid; else `unfail`, the
///    unfail task's to ask a provider about, for the wallet's own row
///    released on no evidence, and `invalid` for any other
///    (`refuted_recovery`).
///
/// Returns whether a proof row existed. The BEEF walk calls this only for a
/// row that was never checked (no `proof_root_checks` record) and that the
/// tracker refutes (`check_unchecked_stored_proof_on`); a checked row's
/// refuted bump is skipped there and demoted by the reorg or review task
/// when the local header read finds its root gone (ruling 5 of 2026-10-20).
/// No input is released and no status is failed: the action is `unproven`
/// ("confirming") until its transaction is proven again.
pub(in crate::storage::sqlx) async fn demote_stale_proof_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
) -> Result<bool> {
    let now = chrono::Utc::now();
    let existing: Option<(i64, Vec<u8>)> =
        sqlx::query_as("SELECT proven_tx_id, raw_tx FROM proven_txs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    let Some((proven_tx_id, raw_tx)) = existing else {
        return Ok(false);
    };
    // 1. the request: back to unmined with its bytes.
    let updated = ask_again_on(&mut *conn, txid, &raw_tx, now).await?;
    // A request is made only for a txid the store holds a transaction row
    // of: a competitor's proof row alone (the competitor ask's) is no
    // transaction of this store's to ask after.
    let held: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM transactions WHERE txid = ?)")
            .bind(txid)
            .fetch_one(&mut *conn)
            .await?;
    if updated == 0 && held {
        make_request_on(&mut *conn, txid, &raw_tx, now).await?;
    }
    // 2. the transactions: back to unproven, bytes restored.
    sqlx::query(
        "UPDATE transactions SET status = 'unproven', proven_tx_id = NULL, raw_tx = COALESCE(raw_tx, ?), updated_at = ? \
         WHERE (proven_tx_id = ? AND status <> 'failed' \
                AND NOT (status = 'sending' AND is_outgoing = 0)) \
            OR (txid = ? AND status = 'completed' AND proven_tx_id IS NULL)",
    )
    .bind(&raw_tx)
    .bind(now)
    .bind(proven_tx_id)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    // A `failed` row linked to the proof keeps its word and its coins, and
    // a held receipt (a received row reading `sending`: no instance has
    // taken it) stays held, not counted on a proof just refuted; only the
    // link goes with the proof row.
    sqlx::query(
        "UPDATE transactions SET proven_tx_id = NULL, updated_at = ? \
         WHERE proven_tx_id = ? \
           AND (status = 'failed' OR (status = 'sending' AND is_outgoing = 0))",
    )
    .bind(now)
    .bind(proven_tx_id)
    .execute(&mut *conn)
    .await?;
    // 3 and 4. the mined memory, the proof row and its root-check record.
    let forgotten = remove_proof_row_on(&mut *conn, txid, proven_tx_id).await?;
    // 5. a `failed` row of the txid stays so; the unfail task may be asked.
    crate::storage::sqlx::refuted_recovery::ask_beside_refuted_proof_on(&mut *conn, txid, now)
        .await?;
    tracing::warn!(
        txid = %txid,
        proven_tx_id,
        request_recreated = updated == 0 && held,
        mined_rows_forgotten = forgotten,
        marker = "stale_proof_demoted",
        "demote_stale_proof: the stored proof is gone; the transaction is unproven again with its bytes in the request and will be re-proved"
    );
    Ok(true)
}

/// The request of `txid` back to `unmined`, attempts 0, no proof link, its
/// bytes kept. Returns how many rows it wrote.
async fn ask_again_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    raw_tx: &[u8],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<u64> {
    Ok(sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'unmined', attempts = 0, proven_tx_id = NULL, raw_tx = COALESCE(raw_tx, ?), updated_at = ? WHERE txid = ?",
    )
    .bind(raw_tx)
    .bind(now)
    .bind(txid)
    .execute(&mut *conn)
    .await?
    .rows_affected())
}

/// A new `unmined` request for `txid`, with the proof row's bytes.
async fn make_request_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    raw_tx: &[u8],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO proven_tx_reqs (txid, status, attempts, notified, history, notify, raw_tx, input_beef, created_at, updated_at) \
         VALUES (?, 'unmined', 0, 0, '{}', '{}', ?, NULL, ?, ?)",
    )
    .bind(txid)
    .bind(raw_tx)
    .bind(now)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Forget the mined memory of `txid` (the one sanctioned downgrade), then
/// delete its proof row, whose links are cleared, and its root-check record.
/// Returns how many memory rows were forgotten.
async fn remove_proof_row_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    proven_tx_id: i64,
) -> Result<u64> {
    let forgotten = super::broadcast_seen::forget_mined_on(&mut *conn, txid).await?;
    sqlx::query("DELETE FROM proven_txs WHERE proven_tx_id = ?")
        .bind(proven_tx_id)
        .execute(&mut *conn)
        .await?;
    super::proof_root_checks::forget_root_check_on(&mut *conn, txid).await?;
    Ok(forgotten)
}

/// How many rows of `txid` do not read `failed`.
async fn live_rows_on(conn: &mut sqlx::SqliteConnection, txid: &str) -> Result<i64> {
    Ok(sqlx::query_scalar(
        "SELECT COUNT(*) FROM transactions WHERE txid = ? AND status <> 'failed'",
    )
    .bind(txid)
    .fetch_one(&mut *conn)
    .await?)
}

/// The demotion of a refuted proof that a row links beside a request no
/// task asks, or beside none (the status review's LINKED kind,
/// `review_proofs`), in the caller's write. The proof row and its record go,
/// as in [`demote_stale_proof_on`], and the link of every row that named it
/// is cleared; what differs is the words. A row keeps its status (a
/// `completed` one reads `unproven`: its proof is gone). A request the txid
/// holds keeps its word; where it holds none, one that asks (`unmined`) is
/// made for a row that is not `failed`. The wallet's own `failed` row stays
/// `failed`; released on no evidence, its request reads `unfail`, the unfail
/// task's to ask a provider about (`refuted_recovery`), unless the request
/// reads `doubleSpend`, which that task asks about as it reads.
pub(in crate::storage::sqlx) async fn demote_linked_proof_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
) -> Result<bool> {
    let now = chrono::Utc::now();
    let existing: Option<(i64, Vec<u8>)> =
        sqlx::query_as("SELECT proven_tx_id, raw_tx FROM proven_txs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    let Some((proven_tx_id, raw_tx)) = existing else {
        return Ok(false);
    };
    let word: Option<String> =
        sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    sqlx::query(
        "UPDATE proven_tx_reqs SET proven_tx_id = NULL, updated_at = ? \
         WHERE txid = ? AND proven_tx_id = ?",
    )
    .bind(now)
    .bind(txid)
    .bind(proven_tx_id)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "UPDATE transactions SET proven_tx_id = NULL, raw_tx = COALESCE(raw_tx, ?), updated_at = ?, \
           status = CASE status WHEN 'completed' THEN 'unproven' ELSE status END \
         WHERE proven_tx_id = ? OR (txid = ? AND status = 'completed' AND proven_tx_id IS NULL)",
    )
    .bind(&raw_tx)
    .bind(now)
    .bind(proven_tx_id)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    remove_proof_row_on(&mut *conn, txid, proven_tx_id).await?;
    if word.is_none() {
        // Made ahead of the question, which is written on it.
        make_request_on(&mut *conn, txid, &raw_tx, now).await?;
    }
    let asked = word.as_deref() != Some("doubleSpend")
        && crate::storage::sqlx::refuted_recovery::ask_beside_refuted_proof_on(
            &mut *conn, txid, now,
        )
        .await?;
    if word.is_none() && !asked && live_rows_on(&mut *conn, txid).await? == 0 {
        // `failed` rows alone, not asked about: nothing asks.
        sqlx::query("DELETE FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .execute(&mut *conn)
            .await?;
    }
    tracing::warn!(
        txid = %txid,
        proven_tx_id,
        request = word.as_deref().unwrap_or("none"),
        asked,
        marker = "linked_proof_demoted",
        "review_status: the chain tracker refutes a linked proof that was never checked; the link is cleared, the proof row and its record removed"
    );
    Ok(true)
}

impl StorageSqlx {
    pub(super) async fn demote_stale_proof_impl(&self, txid: &str) -> Result<bool> {
        // One transaction: either every step of the revert lands or none.
        let mut tx = self.write_tx().await?;
        let existed = demote_stale_proof_on(&mut tx, txid).await?;
        commit(tx).await?;
        Ok(existed)
    }

    pub(super) async fn announce_lost_proof_impl(
        &self,
        txid: &str,
    ) -> Result<crate::storage::BroadcastOutcome> {
        use crate::storage::{classify_broadcast_results, BroadcastOutcome};
        let services = self.get_services()?;
        // A transaction whose every row is `failed` is not posted: its
        // inputs are offered again, and only a provider's word brings it back.
        let ended: bool = sqlx::query_scalar(
            "SELECT COUNT(*) > 0 AND COUNT(*) = COUNT(CASE WHEN status = 'failed' THEN 1 END) \
             FROM transactions WHERE txid = ?",
        )
        .bind(txid)
        .fetch_one(self.pool())
        .await?;
        if ended {
            return Err(Error::InvalidOperation(format!(
                "transaction {txid} is failed: not announced"
            )));
        }
        let raw: Option<(Vec<u8>,)> = sqlx::query_as(
            "SELECT raw_tx FROM proven_tx_reqs WHERE txid = ? AND raw_tx IS NOT NULL \
             UNION ALL SELECT raw_tx FROM transactions WHERE txid = ? AND raw_tx IS NOT NULL LIMIT 1",
        )
        .bind(txid)
        .bind(txid)
        .fetch_optional(self.pool())
        .await?;
        let Some((raw_tx,)) = raw else {
            return Err(Error::NotFound {
                entity: "transaction bytes".to_string(),
                id: txid.to_string(),
            });
        };
        let input_txids = parse_input_txids(&raw_tx)?;
        let mut beef = {
            let mut conn = self.pool().acquire().await?;
            rebuild_beef_for_broadcast(&mut conn, self.writer(), &input_txids, Some(self)).await?
        };
        beef.merge_raw_tx(raw_tx, None)?;
        let results = services
            .post_beef(&beef.to_binary()?, &[txid.to_string()])
            .await?;
        let outcome = classify_broadcast_results(&results);
        let word = match &outcome {
            BroadcastOutcome::Success => "accepted",
            BroadcastOutcome::OrphanMempool { .. } => "orphanMempool",
            BroadcastOutcome::ServiceError { .. } => "serviceError",
            BroadcastOutcome::DoubleSpend { .. } => "doubleSpend",
            BroadcastOutcome::InvalidTx { .. } => "rejected",
        };
        if let BroadcastOutcome::DoubleSpend { competing_txs, .. } = &outcome {
            self.queue_competitors(txid, competing_txs).await?;
        }
        self.note_on_req_history(
            txid,
            serde_json::json!({
                "when": chrono::Utc::now().to_rfc3339(),
                "what": "lostProofAnnounce",
                "word": word,
                "detail": outcome.error_message(txid),
            }),
        )
        .await?;
        tracing::info!(
            txid = %txid,
            word,
            marker = "lost_proof_announced",
            "lost proof: no broadcaster knew the transaction; announced once"
        );
        Ok(outcome)
    }

    pub(super) async fn note_lost_proof_refusal_impl(
        &self,
        txid: &str,
        verdict: &str,
    ) -> Result<()> {
        self.note_on_req_history(
            txid,
            serde_json::json!({
                "when": chrono::Utc::now().to_rfc3339(),
                "what": "lostProofRefusal",
                "verdict": verdict,
            }),
        )
        .await?;
        tracing::warn!(
            txid = %txid,
            verdict,
            marker = "lost_proof_refused",
            "lost proof: a broadcaster refuses the transaction; written, no status moves, a competitor's checked proof decides"
        );
        Ok(())
    }
}
