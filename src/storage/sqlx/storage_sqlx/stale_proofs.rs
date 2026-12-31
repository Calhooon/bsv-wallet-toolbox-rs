use super::history_off_schedule;
use super::{commit, Error, Result, StorageSqlx, WalletStorageReader};
use crate::storage::entities::ProvenTxReqStatus as Word;
use crate::storage::sqlx::held_receipts::{keep_block_word_on, settle_received_on};
use crate::storage::sqlx::post_record::PostStart;
use crate::storage::sqlx::recovery_records::record_posted_of_proof_on;
use crate::storage::sqlx::request_words;
use crate::storage::sqlx::unread_bytes::{bytes_of_on, right_on};

/// A row a broadcaster may have taken: the one definition, as the SQL
/// condition on `transactions` that [`live_rows_on`] counts, the demotion
/// turns `unproven` and the status review's check 1 fails beside an
/// `invalid` request.
macro_rules! may_be_taken {
    () => {
        "status IN ('unproven', 'sending', 'completed')"
    };
}
pub(super) use may_be_taken;

/// A stored proof about to go.
struct ProofRow {
    proven_tx_id: i64,
    /// Its transaction's own bytes, from this row or another of the txid, and
    /// none where no row holds them: what the rows left behind are given.
    raw_tx: Option<Vec<u8>>,
    height: Option<i64>,
    merkle_root: Option<String>,
}

impl ProofRow {
    async fn read_on(conn: &mut sqlx::SqliteConnection, txid: &str) -> Result<Option<Self>> {
        type Columns = (i64, Vec<u8>, Option<i64>, Option<String>);
        // A height or a root that is none is no reason to keep the proof.
        let row: Option<Columns> = sqlx::query_as(
            "SELECT proven_tx_id, raw_tx, iif(typeof(height) = 'integer', height, NULL), \
               iif(typeof(merkle_root) = 'text', lower(merkle_root), NULL) \
             FROM proven_txs WHERE txid = ?",
        )
        .bind(txid)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((proven_tx_id, raw_tx, height, merkle_root)) = row else {
            return Ok(None);
        };
        Ok(Some(Self {
            proven_tx_id,
            raw_tx: bytes_of_on(conn, txid, Some(raw_tx)).await?,
            height,
            merkle_root,
        }))
    }

    /// Ahead of every step: no row left behind holds other bytes where the
    /// right copy is at hand.
    async fn right_the_rows_on(&self, conn: &mut sqlx::SqliteConnection, txid: &str) -> Result<()> {
        match &self.raw_tx {
            Some(raw_tx) => right_on(conn, txid, raw_tx).await,
            None => Ok(()),
        }
    }

    /// The proof row has gone: where it held the store's last copy of the
    /// transaction, a rival's, the copy is kept in `spenders`, with where the
    /// proof stood. A person whose payment lost to it goes back on it. A proof
    /// of it checked again takes the row's place
    /// (`proof_root_checks::record_root_checked_on`).
    async fn keep_last_copy_on(&self, conn: &mut sqlx::SqliteConnection, txid: &str) -> Result<()> {
        let last = self.raw_tx.is_some()
            && super::proven_txs::hashing_copy_on(&mut *conn, txid, None)
                .await?
                .is_none();
        if last {
            sqlx::query(
                "INSERT INTO spenders (txid, raw_tx, status, proven, height, merkle_root) \
                 VALUES (lower(?), ?, 'refuted', 0, ?, ?) \
                 ON CONFLICT(txid) DO UPDATE SET raw_tx = excluded.raw_tx, \
                   prior_status = status, status = excluded.status, proven = 0, \
                   height = excluded.height, merkle_root = excluded.merkle_root",
            )
            .bind(txid)
            .bind(&self.raw_tx)
            .bind(self.height)
            .bind(&self.merkle_root)
            .execute(conn)
            .await?;
        }
        Ok(())
    }
}

/// Demote one stored proof on an open connection: REVERT TO THE PRE-PROOF
/// STATE with the bytes preserved, inside the caller's transaction, in this
/// order (steps 1 and 2 clear the foreign keys the delete in step 4 needs
/// cleared):
///
/// 0. a row of the txid that holds another transaction's bytes, or empty ones,
///    takes the right copy where any row holds one.
/// 1. `proven_tx_reqs`: the row goes back to `unmined`, attempts 0, no proof
///    link; when the completed row had been purged, a new `unmined` row is
///    inserted with the raw bytes taken from the proof row, so the bytes
///    survive even after the 30-day purge cleared `transactions.raw_tx`;
///    a txid with no transaction row (a competitor's proof row alone) gets
///    no request.
/// 2. `transactions`: every row linked to the proof that a broadcaster may
///    have taken (`unproven`, `sending`, `completed`) but a held receipt (a
///    received row reading `sending`, which stays `sending`), and a
///    `completed` row for the txid left without a link, goes back to
///    `unproven`, its `raw_tx` restored from the proof row when the purge
///    had cleared it. Any other linked row, `failed` or never broadcast,
///    keeps its word and loses the link alone.
///    `unproven` is in every spendable set (coin selection, `list_outputs`,
///    `list_actions`, the adoption pass), so the coins stay visible. That is
///    the wallet's own payment: a received row is then written by what a
///    received payment is taken on (step 4).
/// 3. `broadcast_seen`: the terminal `mined` rows are forgotten
///    ([`super::broadcast_seen::forget_mined_on`], the one sanctioned
///    downgrade), so reduced sends carry the transaction again. Of a checked
///    proof the store keeps that a block held the payment, received or the
///    wallet's own, a node's word of it under a name no send reads (`held_receipts::keep_block_word_on`).
/// 4. the `proven_txs` row is deleted, and the received rows of the txid read
///    `unproven` or, held, `sending`, by the one definition
///    (`held_receipts::settle_received_on`).
/// 5. a `failed` row of the txid stays `failed`, its outputs closed: a
///    refuted proof is no evidence that the transaction lives. Its request
///    reads `unmined` only for a live row of the txid ([`live_rows_on`]);
///    else `unfail`, the unfail task's to ask a provider about, for the
///    wallet's own row released on no evidence, and `invalid` for any other,
///    a row never broadcast included (`refuted_recovery`). Where step 1
///    made the request, the unfail task is not asked and the only rows that
///    are not `failed` were never broadcast, the request goes again: the
///    txid held none, and those rows have none to hold.
/// 6. where nothing else the store holds has the transaction's bytes (a
///    rival's, known by its proof alone), they are kept in `spenders`
///    ([`ProofRow::keep_last_copy_on`]).
///
/// Returns whether a proof row existed. The BEEF walk calls this only for a
/// row that was never checked (no `proof_root_checks` record) and that the
/// tracker refutes (`check_unchecked_stored_proof_on`); a checked row's
/// refuted bump is skipped there and demoted by the reorg or review task
/// when the local header read finds its root gone (ruling 5 of 2026-10-20).
/// No input is released and no status is failed: the wallet's own action is
/// `unproven` ("confirming") until its transaction is proven again.
pub(in crate::storage::sqlx) async fn demote_stale_proof_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
) -> Result<bool> {
    let now = chrono::Utc::now();
    let Some(proof) = ProofRow::read_on(&mut *conn, txid).await? else {
        return Ok(false);
    };
    proof.right_the_rows_on(&mut *conn, txid).await?;
    let ProofRow {
        proven_tx_id,
        raw_tx,
        ..
    } = &proof;
    let proven_tx_id = *proven_tx_id;
    // 1. the request: back to unmined with its bytes.
    let updated = ask_again_on(&mut *conn, txid, raw_tx.as_deref(), now).await?;
    // A request is made only for a txid the store holds a transaction row
    // of: a competitor's proof row alone (the competitor ask's) is no
    // transaction of this store's to ask after.
    let (rows, not_failed): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*), COUNT(CASE WHEN status <> 'failed' THEN 1 END) \
         FROM transactions WHERE txid = ?",
    )
    .bind(txid)
    .fetch_one(&mut *conn)
    .await?;
    let mut created = updated == 0 && rows > 0;
    if created {
        make_request_on(&mut *conn, txid, raw_tx.as_deref(), now).await?;
    }
    // 2. the transactions: back to unproven, bytes restored.
    sqlx::query(concat!(
        "UPDATE transactions SET status = 'unproven', proven_tx_id = NULL, raw_tx = COALESCE(raw_tx, ?), updated_at = ? \
         WHERE (proven_tx_id = ? AND ",
        may_be_taken!(),
        " AND NOT (status = 'sending' AND is_outgoing = 0)) \
            OR (txid = ? AND status = 'completed' AND proven_tx_id IS NULL)",
    ))
    .bind(raw_tx)
    .bind(now)
    .bind(proven_tx_id)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    // The rows still linked keep their word and their coins, only the link
    // goes with the proof row: a `failed` one, a held receipt (a received
    // row reading `sending`: no instance has taken it), and one never
    // broadcast, since a refuted proof is no evidence that it was.
    sqlx::query(
        "UPDATE transactions SET proven_tx_id = NULL, updated_at = ? WHERE proven_tx_id = ?",
    )
    .bind(now)
    .bind(proven_tx_id)
    .execute(&mut *conn)
    .await?;
    // 3 and 4. the mined memory, the proof row and its root-check record.
    let forgotten = remove_proof_row_on(&mut *conn, txid, proven_tx_id).await?;
    // 5. a `failed` row of the txid stays so; the unfail task may be asked.
    let asked =
        crate::storage::sqlx::refuted_recovery::ask_beside_refuted_proof_on(&mut *conn, txid, now)
            .await?;
    if created && !asked && not_failed > 0 && live_rows_on(&mut *conn, txid).await? == 0 {
        // Only rows never broadcast beside the `failed` ones, if any.
        remove_request_on(&mut *conn, txid).await?;
        created = false;
    }
    proof.keep_last_copy_on(&mut *conn, txid).await?;
    tracing::warn!(
        txid = %txid,
        proven_tx_id,
        request_recreated = created,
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
    raw_tx: Option<&[u8]>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<u64> {
    Ok(sqlx::query(
        concat!("UPDATE proven_tx_reqs SET status = 'unmined', attempts = 0, proven_tx_id = NULL, raw_tx = COALESCE(raw_tx, ?), updated_at = ?, history = ",
            history_off_schedule!(), " WHERE txid = ?"),
    )
    .bind(raw_tx)
    .bind(now)
    .bind(txid)
    .execute(&mut *conn)
    .await?
    .rows_affected())
}

/// A new `unmined` request for `txid`, with its bytes, or empty ones (the
/// column takes no NULL).
async fn make_request_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    raw_tx: Option<&[u8]>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO proven_tx_reqs (txid, status, attempts, notified, history, notify, raw_tx, input_beef, created_at, updated_at) \
         VALUES (?, 'unmined', 0, 0, '{}', '{}', ?, NULL, ?, ?)",
    )
    .bind(txid)
    .bind(raw_tx.unwrap_or_default())
    .bind(now)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Remove the request of `txid` that this write made: nothing asks.
async fn remove_request_on(conn: &mut sqlx::SqliteConnection, txid: &str) -> Result<()> {
    sqlx::query("DELETE FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Forget the mined memory of `txid` (the one sanctioned downgrade), then
/// delete its proof row, whose links are cleared, and its root-check record.
/// What the proof said of a post, and that a block held the payment,
/// is recorded first; the received rows are then written by what is left
/// ([`settle_received_on`]). The one step of every demotion that ends a proof.
/// Returns how many memory rows were forgotten.
async fn remove_proof_row_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    proven_tx_id: i64,
) -> Result<u64> {
    record_posted_of_proof_on(&mut *conn, txid).await?;
    keep_block_word_on(&mut *conn, txid).await?;
    let forgotten = super::broadcast_seen::forget_mined_on(&mut *conn, txid).await?;
    sqlx::query("DELETE FROM proven_txs WHERE proven_tx_id = ?")
        .bind(proven_tx_id)
        .execute(&mut *conn)
        .await?;
    super::proof_root_checks::forget_root_check_on(&mut *conn, txid).await?;
    settle_received_on(&mut *conn, txid).await?;
    Ok(forgotten)
}

/// How many rows of `txid`, any user's, keep its request asking for a proof
/// and let a lost one be announced: those a broadcaster may have taken. A row never broadcast has no proof to
/// ask for, and beside an `unmined` request it could not be aborted.
pub(in crate::storage::sqlx) async fn live_rows_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
) -> Result<i64> {
    Ok(sqlx::query_scalar(concat!(
        "SELECT COUNT(*) FROM transactions WHERE txid = ? AND ",
        may_be_taken!(),
    ))
    .bind(txid)
    .fetch_one(&mut *conn)
    .await?)
}

/// Does a request reading `word` take the unfail task's word beside a
/// refuted proof a `failed` row links? Only one that asks nothing and holds
/// no verdict.
const fn gives_way_to_unfail(word: Word) -> bool {
    match word {
        // Ended by this store: asks nothing, names no cause.
        Word::Invalid => true,
        // Verdicts: a proven competitor, a source's answer, a failure.
        Word::DoubleSpend | Word::NotFound | Word::Failed => false,
        // A host is still to send it.
        Word::NoSend | Word::NonFinal | Word::Unprocessed => false,
        // Another writer's work not ended.
        Word::Pending | Word::InProgress => false,
        // The send task's.
        Word::Unsent | Word::Sending => false,
        // The proof task's.
        Word::Unmined | Word::Unknown | Word::Callback | Word::Unconfirmed => false,
        // Proven: its own demotion is `demote_stale_proof_on`.
        Word::Completed => false,
        // The unfail task's already.
        Word::Unfail => false,
    }
}

/// The demotion of a refuted proof that a row links beside a request no
/// task asks, or beside none (the status review's LINKED kind,
/// `review_proofs`), in the caller's write. The proof row and its record go,
/// as in [`demote_stale_proof_on`], and the link of every row that named it
/// is cleared; what differs is the words. A row keeps its status (a
/// `completed` one reads `unproven`: its proof is gone), but a received one
/// is written by what it is taken on. For a live row of
/// the txid ([`live_rows_on`]) an `invalid` request asks again (`unmined`),
/// and one that asks is made where the txid holds none; a request of any
/// other word keeps it. The wallet's own `failed` row stays `failed`; released on
/// no evidence and with no live row beside it, its request reads `unfail`,
/// the unfail task's to ask a provider about (`refuted_recovery`), where its
/// word gives way to that one ([`gives_way_to_unfail`]) or none was held.
pub(in crate::storage::sqlx) async fn demote_linked_proof_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
) -> Result<bool> {
    let now = chrono::Utc::now();
    let Some(proof) = ProofRow::read_on(&mut *conn, txid).await? else {
        return Ok(false);
    };
    proof.right_the_rows_on(&mut *conn, txid).await?;
    let ProofRow {
        proven_tx_id,
        raw_tx,
        ..
    } = &proof;
    let proven_tx_id = *proven_tx_id;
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
    .bind(raw_tx)
    .bind(now)
    .bind(proven_tx_id)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    remove_proof_row_on(&mut *conn, txid, proven_tx_id).await?;
    let live = live_rows_on(&mut *conn, txid).await? > 0;
    let gives_way = word
        .as_deref()
        .is_none_or(|w| gives_way_to_unfail(request_words::read(w)));
    if word.is_none() {
        // Made ahead of the question, which is written on it.
        make_request_on(&mut *conn, txid, raw_tx.as_deref(), now).await?;
    } else if gives_way && live {
        // The live row's: only a request that asks can complete it.
        ask_again_on(&mut *conn, txid, raw_tx.as_deref(), now).await?;
    }
    let asked = gives_way
        && crate::storage::sqlx::refuted_recovery::ask_beside_refuted_proof_on(
            &mut *conn, txid, now,
        )
        .await?;
    if word.is_none() && !asked && !live {
        // No live row, and the unfail task not asked: nothing asks.
        remove_request_on(&mut *conn, txid).await?;
    }
    proof.keep_last_copy_on(&mut *conn, txid).await?;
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
        // Only a transaction a broadcaster may have taken is posted. The
        // inputs of a `failed` one are offered again, and one never broadcast
        // is its owner's to send: a lost proof is no word to post either.
        let live = {
            let mut conn = self.pool().acquire().await?;
            live_rows_on(&mut conn, txid).await?
        };
        if live == 0 {
            return Err(Error::InvalidOperation(format!(
                "transaction {txid} has no row a broadcaster may have taken: not announced"
            )));
        }
        let (beef, carried) = self.beef_to_announce(txid).await?;
        // In flight until the announce's words are written.
        let in_flight = self.in_flight(&carried);
        let own = in_flight.own();
        // The start reads the standing in its own write: one aborted since
        // the read above is not announced.
        if let PostStart::Refused(ended) =
            self.start_post(own, &[txid.to_string()], &carried).await?
        {
            return Err(Error::InvalidOperation(format!(
                "transaction {txid} carries {ended}, which has ended: not announced"
            )));
        }
        let results = services.post_beef(&beef, &[txid.to_string()]).await?;
        self.record_post_answers(own, txid, &results).await;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::sqlx::request_words::{spellings, ALL};
    use crate::storage::WalletStorageWriter;

    const RAW: &str = "0100000001c997a5e56e104102fa209c6a852dd90660a20b2d9c352423edce25857fcd3704000000004847304402204e45e16932b8af514961a1d3a1a25fdf3f4f7732e9d624c6c61548ab5fb8cd410220181522ec8eca07de4860a4acdd12909d831cc56cbbac4622082221a8768d1d0901ffffffff0200ca9a3b00000000434104ae1a62fe09c5f51b13905f07f06b99a2f7159b2225f374cd378d71302fa28414e7aab37397f554a7df5f142c21c1b7303b8a0626f1baded5c72a704f7e6cd84cac00286bee0000000043410411db93e1dcdb8a016b49840f8c53bc1eb68a382e97b1482ecad7b148a6909a5cb2e0eaddfb84ccf9744464f82e160bfa9b8b64f9d4c03f999b8643f656b412a3ac00000000";

    /// A store with the wallet's own `failed` row of `raw` and the proof it
    /// links, no request; and the txid.
    async fn failed_beside_a_proof(raw: &[u8]) -> (StorageSqlx, String) {
        let txid = bsv_rs::transaction::Transaction::from_binary(raw)
            .unwrap()
            .id();
        let store = StorageSqlx::in_memory().await.unwrap();
        store.migrate("words", &"0".repeat(64)).await.unwrap();
        store.make_available().await.unwrap();
        let (user, _) = store.find_or_insert_user(&"a".repeat(66)).await.unwrap();
        let mut tx = store.write_tx().await.unwrap();
        let proof = sqlx::query(
            "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
             VALUES (?, 100, 0, '', '', X'00', ?)",
        )
        .bind(&txid)
        .bind(raw)
        .execute(&mut *tx)
        .await
        .unwrap()
        .last_insert_rowid();
        sqlx::query(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, \
               lock_time, description, txid, raw_tx, proven_tx_id, created_at, updated_at) \
             VALUES (?, 'failed', 'r', 1, -1, 1, 0, 'a payment', ?, ?, ?, \
               CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
        )
        .bind(user.user_id)
        .bind(&txid)
        .bind(raw)
        .bind(proof)
        .execute(&mut *tx)
        .await
        .unwrap();
        commit(tx).await.unwrap();
        (store, txid)
    }

    /// The request's word after a linked proof is demoted beside the
    /// wallet's own `failed` row, released on no evidence; `word` before.
    async fn after(word: Option<&str>) -> String {
        let raw = hex::decode(RAW).unwrap();
        let (store, txid) = failed_beside_a_proof(&raw).await;
        let mut tx = store.write_tx().await.unwrap();
        if let Some(word) = word {
            make_request_on(&mut tx, &txid, Some(&raw), chrono::Utc::now())
                .await
                .unwrap();
            sqlx::query("UPDATE proven_tx_reqs SET status = ?")
                .bind(word)
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        assert!(demote_linked_proof_on(&mut tx, &txid).await.unwrap());
        sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(&txid)
            .fetch_one(&mut *tx)
            .await
            .unwrap()
    }

    /// Every request word, in each spelling a store may hold, beside a
    /// `failed` row whose linked proof is refuted: `invalid` alone is put to
    /// the unfail task, as a request made there is; every other stands. The
    /// table is of a txid with no live row: beside one, `invalid` reads
    /// `unmined` instead (`tests/refuted_failed_row_tests.rs`).
    #[tokio::test]
    async fn only_an_ended_request_takes_the_unfail_tasks_word() {
        let mut wrong = Vec::new();
        for status in ALL {
            for word in spellings(status) {
                let want = if status == Word::Invalid {
                    "unfail"
                } else {
                    word
                };
                let got = after(Some(word)).await;
                if got != want {
                    wrong.push(format!("{word}: got {got}, want {want}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        assert_eq!(after(None).await, "unfail", "a request made for the row");
    }

    /// A linked proof is taken back beside rows that hold another's bytes, or
    /// none, under a request whose word stands: both rows hold the right copy.
    #[tokio::test]
    async fn the_rows_of_a_linked_proof_taken_back_hold_the_right_copy() {
        let raw = hex::decode(RAW).unwrap();
        for wrong in [vec![1, 2, 3], Vec::new()] {
            let (store, txid) = failed_beside_a_proof(&raw).await;
            let mut tx = store.write_tx().await.unwrap();
            make_request_on(&mut tx, &txid, Some(&wrong), chrono::Utc::now())
                .await
                .unwrap();
            for sql in [
                "UPDATE proven_tx_reqs SET status = 'doubleSpend' WHERE raw_tx = ?",
                "UPDATE transactions SET raw_tx = ?",
            ] {
                let write = sqlx::query(sql).bind(&wrong);
                write.execute(&mut *tx).await.unwrap();
            }
            assert!(demote_linked_proof_on(&mut tx, &txid).await.unwrap());
            let read =
                "SELECT raw_tx FROM transactions UNION ALL SELECT raw_tx FROM proven_tx_reqs";
            let held: Vec<Vec<u8>> = sqlx::query_scalar(read).fetch_all(&mut *tx).await.unwrap();
            assert_eq!(held, [raw.clone(), raw.clone()], "over {wrong:?}");
        }
    }

    /// A rival held by its proof alone: refuted, its bytes are kept; checked
    /// again, the proof row holds them and nothing else does.
    #[tokio::test]
    async fn the_kept_bytes_go_once_a_checked_proof_holds_them() {
        let raw = vec![1, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        let mut id = bsv_rs::primitives::sha256d(&raw);
        id.reverse();
        let txid = hex::encode(id);
        let store = StorageSqlx::in_memory().await.unwrap();
        store.migrate("rival", &"0".repeat(64)).await.unwrap();
        let mut tx = store.write_tx().await.unwrap();
        for _ in 0..2 {
            let proof = "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, \
                         merkle_path, raw_tx) VALUES (?, 7, 0, '', 'AB', X'00', ?)";
            let proof = sqlx::query(proof).bind(&txid).bind(&raw);
            proof.execute(&mut *tx).await.unwrap();
            let kept = "SELECT raw_tx, proven, height, merkle_root FROM spenders";
            crate::storage::sqlx::proof_root_checks::record_root_checked_on(
                &mut tx, &txid, 7, "ab",
            )
            .await
            .unwrap();
            type Kept = (Vec<u8>, i64, i64, String);
            let held: Option<Kept> = sqlx::query_as(kept).fetch_optional(&mut *tx).await.unwrap();
            assert_eq!(held, None);
            assert!(demote_stale_proof_on(&mut tx, &txid).await.unwrap());
            let held: Option<Kept> = sqlx::query_as(kept).fetch_optional(&mut *tx).await.unwrap();
            assert_eq!(held, Some((raw.clone(), 0, 7, "ab".into())));
        }
    }
}
