//! The removal of a refuted proof in a store of several users: the request
//! asks for a proof again only on a cause (`unmined_cause`).

use super::{keep_request_on, rest_request_on, unlink_request_on, unmined_cause_on};
use crate::storage::sqlx::request_words;
use crate::storage::sqlx::storage_sqlx::live_rows_on;
use crate::storage::sqlx::storage_sqlx::stale_proofs::{
    ask_again_on, gives_way_to_unfail, make_request_on, may_be_taken, remove_proof_row_on,
    remove_request_on,
};
use crate::Result;

/// Demote one stored proof on an open connection: REVERT TO THE PRE-PROOF
/// STATE with the bytes preserved, inside the caller's transaction, in this
/// order (steps 1 and 2 clear the foreign keys the delete in step 4 needs
/// cleared):
///
/// 0. what says the transaction was taken is read (`unmined_cause`): a
///    checked proof, a take on record, a row or a request past the post. With
///    none beside a row still to be sent (`sending`), nobody took it: that
///    row keeps its word, and its request asks for no proof, it is one the
///    monitor sends ([`serve_request_on`]). With none and no such row the
///    request asks nothing, and a `nosend` one stays so
///    ([`keep_request_on`]).
/// 1. `proven_tx_reqs`: the row goes back to `unmined`, its cause noted,
///    attempts 0, no proof link; when the completed row had been purged, a
///    new `unmined` row is inserted with the raw bytes taken from the proof row, so the bytes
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
///    `list_actions`, the adoption pass), so the coins stay visible.
/// 3. `broadcast_seen`: the terminal `mined` rows are forgotten
///    (`broadcast_seen::forget_mined_on`, the one sanctioned
///    downgrade), so reduced sends carry the transaction again.
/// 4. the `proven_txs` row is deleted.
/// 5. a `failed` row of the txid stays `failed`, its outputs closed: a
///    refuted proof is no evidence that the transaction lives. Its request
///    reads `unmined` only for a live row of the txid ([`live_rows_on`]);
///    else `unfail`, the unfail task's to ask a provider about, for the
///    wallet's own row released on no evidence, and `invalid` for any other,
///    a row never broadcast included (`refuted_recovery`). Where step 1
///    made the request, the unfail task is not asked and the only rows that
///    are not `failed` were never broadcast, the request goes again: the
///    txid held none, and those rows have none to hold.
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
    let cause = unmined_cause_on(&mut *conn, txid).await?;
    let to_send = cause.is_none() && live_rows_on(&mut *conn, txid).await? > 0;
    // 1. the request: back to unmined with its bytes, on a cause alone.
    let updated = if cause.is_some() {
        ask_again_on(&mut *conn, txid, &raw_tx, now).await?
    } else {
        if !to_send {
            keep_request_on(&mut *conn, txid).await?;
        }
        unlink_request_on(&mut *conn, txid, &raw_tx, now).await?
    };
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
        make_request_on(&mut *conn, txid, &raw_tx, now).await?;
    }
    // 2. the transactions: back to unproven, bytes restored.
    sqlx::query(concat!(
        "UPDATE transactions SET status = 'unproven', proven_tx_id = NULL, raw_tx = COALESCE(raw_tx, ?), updated_at = ? \
         WHERE (proven_tx_id = ? AND ",
        may_be_taken!(),
        " AND NOT (status = 'sending' AND (is_outgoing = 0 OR ?))) \
            OR (txid = ? AND status = 'completed' AND proven_tx_id IS NULL)",
    ))
    .bind(&raw_tx)
    .bind(now)
    .bind(proven_tx_id)
    .bind(to_send)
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
    rest_request_on(&mut *conn, txid, cause.as_ref(), now).await?;
    tracing::warn!(
        txid = %txid,
        proven_tx_id,
        request_recreated = created,
        mined_rows_forgotten = forgotten,
        marker = "stale_proof_demoted",
        to_send,
        "demote_stale_proof: the stored proof is gone; the bytes stay in the request, which asks for a proof again, or is sent where nobody took the transaction"
    );
    Ok(true)
}

/// The demotion of a refuted proof that a row links beside a request no
/// task asks, or beside none (the status review's LINKED kind,
/// `review_proofs`), in the caller's write. The proof row and its record go,
/// as in [`demote_stale_proof_on`], and the link of every row that named it
/// is cleared; what differs is the words. A row keeps its status (a
/// `completed` one reads `unproven`: its proof is gone). For a live row of
/// the txid ([`live_rows_on`]) an `invalid` request asks again (`unmined`,
/// its cause noted; with none it is one to send, as there),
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
    let cause = unmined_cause_on(&mut *conn, txid).await?;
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
    let live = live_rows_on(&mut *conn, txid).await? > 0;
    let gives_way = word
        .as_deref()
        .is_none_or(|w| gives_way_to_unfail(request_words::read(w)));
    if word.is_none() {
        // Made ahead of the question, which is written on it.
        make_request_on(&mut *conn, txid, &raw_tx, now).await?;
    } else if gives_way && live && cause.is_some() {
        // The live row's: only a request that asks can complete it.
        ask_again_on(&mut *conn, txid, &raw_tx, now).await?;
    }
    let asked = gives_way
        && crate::storage::sqlx::refuted_recovery::ask_beside_refuted_proof_on(
            &mut *conn, txid, now,
        )
        .await?;
    if word.is_none() && !asked && !live {
        // No live row, and the unfail task not asked: nothing asks.
        remove_request_on(&mut *conn, txid).await?;
    } else if gives_way {
        rest_request_on(&mut *conn, txid, cause.as_ref(), now).await?;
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
