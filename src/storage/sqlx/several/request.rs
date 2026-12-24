//! The proof request the users of one txid share: what the others need of it,
//! and the writes that keep to it.

use sqlx::SqliteConnection;

use super::unmined_cause::UnminedCause;
use crate::storage::sqlx::abort_recovery::note_request_on;
use crate::storage::sqlx::held_receipts::{checked_proof_condition, was_taken};
use crate::storage::sqlx::storage_sqlx::{history_off_schedule, live_rows_on};
use crate::Result;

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
    conn: &mut SqliteConnection,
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

/// The request of `txid` made to serve a row of it that needs it asked:
/// `unsent`, for the monitor to send, `unmined` where a take is on record.
/// Left as it is: one on its way or `completed`; one past its post beside a
/// row that reads so too; and one ended (`invalid`, `doubleSpend`) with a
/// checked proof against the transaction on record. Any other word is
/// another user's act (an abort, a `noSend`) or one nothing bears out, and
/// no evidence about the transaction. Its attempts, its offers and its clock
/// start again, and it takes `input_beef` where it holds none. Whether it moved.
pub(in crate::storage::sqlx) async fn serve_request_on(
    conn: &mut SqliteConnection,
    txid: &str,
    input_beef: Option<&[u8]>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    use crate::storage::sqlx::word_scope::{word_evidence_on, WordEvidence};
    let word: Option<String> =
        sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    let taken = was_taken(&mut *conn, txid).await?;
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
            let unasked = crate::storage::sqlx::competitor_proof::WordAsk::default();
            word_evidence_on(&mut *conn, txid, &unasked).await? != Some(WordEvidence::Checked)
        }
        Some(_) => true,
    };
    if !serves {
        return Ok(false);
    }
    sqlx::query(concat!(
        "UPDATE proven_tx_reqs SET status = ?, attempts = 0, updated_at = ?, \
               input_beef = COALESCE(input_beef, ?), history = ",
        history_off_schedule!(),
        " WHERE txid = ?"
    ))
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
    /// Its user's, of a transaction not yet posted: no attempt was made.
    BeforeThePost,
    /// The store's: a refusal or a competitor's proof the monitor acts on.
    Evidence,
}

/// The request of `txid` once the row `transaction_id` is ended: `ended`
/// where no other row needs it, `nosend` where the others are kept from
/// sending, and as it is where one asks. One a broadcaster took (its record,
/// or beside another row its word) keeps its word whatever the other rows
/// are; with none, only evidence ends it. In a store of one user the first
/// give-up of a posted transaction ends it, whatever else reads. Whether it
/// ended.
pub(in crate::storage::sqlx) async fn end_request_beside_on(
    conn: &mut SqliteConnection,
    txid: &str,
    transaction_id: i64,
    ended: &str,
    on: EndedOn,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    let several = super::holds_several_users_on(&mut *conn).await?;
    let need = if several || on == EndedOn::BeforeThePost {
        request_need_on(&mut *conn, txid, Beside::Row(transaction_id)).await?
    } else {
        // Its rows are one user's: it ends with the first of them.
        RequestNeed::Nothing
    };
    let sql = match need {
        RequestNeed::Asked => return Ok(false),
        RequestNeed::Nothing if on == EndedOn::Evidence || !several => ENDED,
        _ if was_taken(&mut *conn, txid).await? => return Ok(false),
        RequestNeed::Nothing => ENDED,
        RequestNeed::Kept => {
            concat!(
                "UPDATE proven_tx_reqs SET status = 'nosend', updated_at = ?2, history = ",
                history_off_schedule!(),
                " WHERE txid = ?3 AND ?1 IS NOT NULL AND ?4 IS NOT NULL \
                   AND status NOT IN ('completed', 'unmined', 'callback', 'unconfirmed')"
            )
        }
    };
    sqlx::query(sql)
        .bind(ended)
        .bind(now)
        .bind(txid)
        .bind(i64::from(on != EndedOn::BeforeThePost))
        .execute(&mut *conn)
        .await?;
    Ok(need == RequestNeed::Nothing)
}

const ENDED: &str =
    "UPDATE proven_tx_reqs SET status = ?1, attempts = attempts + ?4, updated_at = ?2 \
     WHERE txid = ?3 AND status <> 'completed'";

/// The proof link of the request of `txid` cleared, its bytes kept, its word
/// left. Returns how many rows it wrote.
pub(in crate::storage::sqlx) async fn unlink_request_on(
    conn: &mut SqliteConnection,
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
pub(in crate::storage::sqlx) async fn keep_request_on(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<()> {
    sqlx::query(concat!(
        "UPDATE proven_tx_reqs SET status = CASE WHEN EXISTS (SELECT 1 FROM transactions t \
                 WHERE t.txid = ?1 AND t.status <> 'failed') THEN 'nosend' ELSE 'invalid' END, \
               history = ",
        history_off_schedule!(),
        " WHERE txid = ?1 AND status IN ('unsent', 'sending', 'unprocessed', 'unknown', 'unfail')"
    ))
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The end of a demotion: a request that reads `unmined` names its cause;
/// with none, beside a live row, nobody took the transaction and the request
/// is made one to send.
pub(in crate::storage::sqlx) async fn rest_request_on(
    conn: &mut SqliteConnection,
    txid: &str,
    cause: Option<&UnminedCause>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    if let Some(cause) = cause {
        let word: Option<String> =
            sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_optional(&mut *conn)
                .await?;
        if let (Some("unmined"), Some(note)) = (word.as_deref(), cause.note(now)) {
            note_request_on(conn, txid, note).await?;
        }
    } else if live_rows_on(&mut *conn, txid).await? > 0 {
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

/// Is `txid`'s request still to be sent while the transaction of a user
/// other than `user_id` needs it (`request_need_on`)?
pub(in crate::storage::sqlx) async fn waits_for_another_on(
    conn: &mut SqliteConnection,
    txid: &str,
    user_id: i64,
) -> Result<bool> {
    let waits: i64 = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM proven_tx_reqs \
         WHERE txid = ? AND status IN ('unsent', 'sending'))",
    )
    .bind(txid)
    .fetch_one(&mut *conn)
    .await?;
    if waits == 0 {
        return Ok(false);
    }
    let need = request_need_on(&mut *conn, txid, Beside::User(user_id)).await?;
    Ok(need != RequestNeed::Nothing)
}

/// Does the store hold a proof of `txid` it checked
/// ([`checked_proof_condition`])?
pub(in crate::storage::sqlx) async fn has_checked_proof_on(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<bool> {
    let sql = format!("SELECT {}", checked_proof_condition("?1"));
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(txid)
        .fetch_one(&mut *conn)
        .await?)
}
