use super::{
    commit, parse_input_txids, rebuild_beef_for_broadcast, Error, Result, StorageSqlx,
    WalletStorageReader,
};
use crate::storage::entities::ProvenTxReqStatus as Word;
use crate::storage::sqlx::request_words;
use crate::storage::sqlx::unmined_cause::{unmined_cause_on, UnminedCause};

/// A row a broadcaster may have taken: the one definition, as the SQL
/// condition on `transactions` that [`live_rows_on`] counts, the demotion
/// turns `unproven` and the status review's check 1 fails beside an
/// `invalid` request.
macro_rules! may_be_taken {
    () => {
        "status IN ('unproven', 'sending', 'completed')"
    };
}
pub(in crate::storage::sqlx) use may_be_taken;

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
///    attempts 0, no proof link; when the completed row had been purged, a new `unmined` row is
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
///    `list_actions`, the adoption pass), so the coins stay visible.
/// 3. `broadcast_seen`: the terminal `mined` rows are forgotten
///    ([`super::broadcast_seen::forget_mined_on`], the one sanctioned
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

/// The proof link of the request of `txid` cleared, its bytes kept, its word
/// left. Returns how many rows it wrote.
async fn unlink_request_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    raw_tx: &[u8],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<u64> {
    Ok(sqlx::query(
        "UPDATE proven_tx_reqs SET proven_tx_id = NULL, raw_tx = COALESCE(raw_tx, ?), updated_at = ? WHERE txid = ?",
    )
    .bind(raw_tx)
    .bind(now)
    .bind(txid)
    .execute(&mut *conn)
    .await?
    .rows_affected())
}

/// The request of `txid` where nothing says it was taken and no row of it is
/// to be sent: one that would be sent or asked about asks nothing, `nosend`
/// beside a row never broadcast, which its user may still send, else
/// `invalid`. One that asks nothing keeps its word.
async fn keep_request_on(conn: &mut sqlx::SqliteConnection, txid: &str) -> Result<()> {
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = CASE WHEN EXISTS (SELECT 1 FROM transactions t \
             WHERE t.txid = ?1 AND t.status <> 'failed') THEN 'nosend' ELSE 'invalid' END \
         WHERE txid = ?1 AND status IN ('unsent', 'sending', 'unprocessed', 'unknown', 'unfail')",
    )
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The end of a demotion: a request that reads `unmined` names its cause;
/// with none, beside a live row, nobody took the transaction and the request
/// is made one to send. Nor does one stay past its post, `completed` say, on
/// a word nothing bears out.
async fn rest_request_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    cause: Option<&UnminedCause>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let word: Option<String> =
        sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    if let Some(cause) = cause {
        if word.as_deref() == Some("unmined") {
            super::super::abort_recovery::note_request_on(conn, txid, cause.note(now)).await?;
        }
    } else if word.as_deref().is_some_and(is_past_the_post)
        || live_rows_on(&mut *conn, txid).await? > 0
    {
        let input_beef: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT input_beef FROM transactions WHERE txid = ? AND input_beef IS NOT NULL LIMIT 1",
        )
        .bind(txid)
        .fetch_optional(&mut *conn)
        .await?;
        serve_request_on(conn, txid, input_beef.as_deref(), now).await?;
    }
    Ok(())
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

/// Whose rows of a txid a write is about: it asks what the others need.
#[derive(Debug, Clone, Copy)]
pub(in crate::storage::sqlx) enum Beside {
    /// The one row the write ends or signs.
    Row(i64),
    /// Every row of the user whose call it is.
    User(i64),
}

/// What the other rows of a txid need of the request its users share.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::storage::sqlx) enum RequestNeed {
    /// Nothing: there is no other row, or each is `failed`.
    Nothing,
    /// That it stands and asks nothing: each is kept from sending
    /// (`nosend`, `nonfinal`, `unsigned`) until its user sends it.
    Kept,
    /// That it goes on asking: one is sent, proven, or on its way.
    Asked,
}

/// THE ONE DEFINITION of another transaction needing the request of its
/// txid: a row beside `beside`, any user's, needs it in every status but
/// `failed`. No call of one user takes from the request the word another's
/// row needs: the abort and its walk, the signing, the send, and the two
/// calls after a post ask here. A request that asks nothing beside a row
/// that needs it asked is made one the monitor sends ([`serve_request_on`]):
/// the receive door for the receipt it holds, and a success that names no
/// taker.
pub(in crate::storage::sqlx) async fn request_need_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    beside: Beside,
) -> Result<RequestNeed> {
    let (row, user) = match beside {
        Beside::Row(id) => (Some(id), None),
        Beside::User(id) => (None, Some(id)),
    };
    let (others, kept): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*), COUNT(CASE WHEN status IN ('nosend', 'nonfinal', 'unsigned') THEN 1 END) \
         FROM transactions WHERE txid = ? AND status <> 'failed' \
           AND transaction_id IS NOT ? AND user_id IS NOT ?",
    )
    .bind(txid)
    .bind(row)
    .bind(user)
    .fetch_one(&mut *conn)
    .await?;
    Ok(match others {
        0 => RequestNeed::Nothing,
        n if n == kept => RequestNeed::Kept,
        _ => RequestNeed::Asked,
    })
}

/// The words of a request past its post: a broadcaster took the
/// transaction, and no act of one user turns the request back.
pub(in crate::storage::sqlx) fn is_past_the_post(word: &str) -> bool {
    matches!(word, "unmined" | "callback" | "unconfirmed" | "completed")
}

/// The request of `txid` made to serve a row of it that needs it asked. Where
/// transactions of more than one user name the txid it is written by the one
/// rule of a shared request (`shared_request`). Else:
/// `unsent`, for the monitor to send, `unmined` where a take is on record.
/// Left as it is: one on its way or `completed`; one past its post beside a
/// row that reads so too; and one ended (`invalid`, `doubleSpend`) with a
/// checked proof against the transaction on record. Any other word is
/// another user's act (an abort, a `noSend`) or one nothing bears out, and
/// no evidence about the transaction. Its attempts and its clock start
/// again, and it takes `input_beef` where it holds none. Whether it moved.
pub(in crate::storage::sqlx) async fn serve_request_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    input_beef: Option<&[u8]>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    use super::super::shared_request::{is_shared_on, settle_shared_request_on};
    use super::super::word_scope::{word_evidence_on, WordEvidence};
    if is_shared_on(&mut *conn, txid).await? {
        return settle_shared_request_on(conn, txid, input_beef, now).await;
    }
    let word: Option<String> =
        sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    let taken = super::super::held_receipts::was_taken(&mut *conn, txid).await?;
    let serves = match word.as_deref() {
        None | Some("completed" | "unsent" | "sending" | "unprocessed") => false,
        Some(word) if is_past_the_post(word) => {
            let borne_out: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM transactions \
                 WHERE txid = ? AND status IN ('unproven', 'completed'))",
            )
            .bind(txid)
            .fetch_one(&mut *conn)
            .await?;
            !taken && !borne_out
        }
        Some("invalid" | "doubleSpend") => {
            let unasked = super::super::competitor_proof::WordAsk::default();
            word_evidence_on(&mut *conn, txid, &unasked).await? != Some(WordEvidence::Checked)
        }
        Some(_) => true,
    };
    if !serves {
        return Ok(false);
    }
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = ?, attempts = 0, updated_at = ?, \
           input_beef = COALESCE(input_beef, ?) WHERE txid = ?",
    )
    .bind(if taken { "unmined" } else { "unsent" })
    .bind(now)
    .bind(input_beef)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(true)
}

/// On whose word a row is ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::storage::sqlx) enum EndedOn {
    /// Its user's: the abort, and the walk of what was built on it.
    TheUsersWord,
    /// The store's: a refusal or a competitor's proof the monitor acts on.
    Evidence,
}

/// The request of `txid` once the row `transaction_id` is ended: `ended`
/// where no other row needs it, `nosend` where the others are kept from
/// sending, and as it is where one asks. One a broadcaster took (its record,
/// or beside another row its word) keeps its word whatever the other rows
/// are; with none, only evidence ends it. Whether it ended.
pub(in crate::storage::sqlx) async fn end_request_beside_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    transaction_id: i64,
    ended: &str,
    on: EndedOn,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    let need = request_need_on(&mut *conn, txid, Beside::Row(transaction_id)).await?;
    let sql = match need {
        RequestNeed::Asked => return Ok(false),
        RequestNeed::Nothing if on == EndedOn::Evidence => ENDED,
        _ if super::super::held_receipts::was_taken(&mut *conn, txid).await? => return Ok(false),
        RequestNeed::Nothing => ENDED,
        RequestNeed::Kept => {
            "UPDATE proven_tx_reqs SET status = 'nosend', updated_at = ?2 \
             WHERE txid = ?3 AND ?1 IS NOT NULL \
               AND status NOT IN ('completed', 'unmined', 'callback', 'unconfirmed')"
        }
    };
    sqlx::query(sql)
        .bind(ended)
        .bind(now)
        .bind(txid)
        .execute(&mut *conn)
        .await?;
    Ok(need == RequestNeed::Nothing)
}

const ENDED: &str =
    "UPDATE proven_tx_reqs SET status = ?1, attempts = attempts + 1, updated_at = ?2 \
     WHERE txid = ?3 AND status <> 'completed'";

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::sqlx::request_words::{spellings, ALL};
    use crate::storage::WalletStorageWriter;

    const RAW: &str = "0100000001c997a5e56e104102fa209c6a852dd90660a20b2d9c352423edce25857fcd3704000000004847304402204e45e16932b8af514961a1d3a1a25fdf3f4f7732e9d624c6c61548ab5fb8cd410220181522ec8eca07de4860a4acdd12909d831cc56cbbac4622082221a8768d1d0901ffffffff0200ca9a3b00000000434104ae1a62fe09c5f51b13905f07f06b99a2f7159b2225f374cd378d71302fa28414e7aab37397f554a7df5f142c21c1b7303b8a0626f1baded5c72a704f7e6cd84cac00286bee0000000043410411db93e1dcdb8a016b49840f8c53bc1eb68a382e97b1482ecad7b148a6909a5cb2e0eaddfb84ccf9744464f82e160bfa9b8b64f9d4c03f999b8643f656b412a3ac00000000";

    /// The request's word after a linked proof is demoted beside the
    /// wallet's own `failed` row, released on no evidence; `word` before.
    async fn after(word: Option<&str>) -> String {
        let raw = hex::decode(RAW).unwrap();
        let txid = bsv_rs::transaction::Transaction::from_binary(&raw)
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
        .bind(&raw)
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
        .bind(&raw)
        .bind(proof)
        .execute(&mut *tx)
        .await
        .unwrap();
        if let Some(word) = word {
            make_request_on(&mut tx, &txid, &raw, chrono::Utc::now())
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
}
