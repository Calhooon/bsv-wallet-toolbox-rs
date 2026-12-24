//! A take in a store of several users, heard by one user's call: it moves that
//! user's rows alone.

use sqlx::SqliteConnection;

use super::{holds_several_users_on, request_need_on, serve_request_on, Beside, RequestNeed};
use crate::storage::sqlx::abort_recovery::{FailedRow, FailedState};
use crate::storage::sqlx::competitor_proof::TakeRows;
use crate::Result;

/// The rows a take lifts, and the one user they are of where it names one: a
/// user's own call names that user in a store of several users, and lifts
/// every row in a store of one, where they are all that user's.
pub(in crate::storage::sqlx) async fn rows_of_take_on(
    conn: &mut SqliteConnection,
    rows: TakeRows,
) -> Result<(TakeRows, Option<i64>)> {
    let TakeRows::HeldOf(user_id) = rows else {
        return Ok((rows, None));
    };
    if holds_several_users_on(conn).await? {
        Ok((rows, Some(user_id)))
    } else {
        Ok((TakeRows::Held, None))
    }
}

/// Evidence against any row of the txid is evidence against the txid; the
/// rest of a take reads the rows it is to move, `owner`'s where one is named.
pub(in crate::storage::sqlx) fn failed_rows_of(
    mut failed: Vec<FailedRow>,
    owner: Option<i64>,
) -> Vec<FailedRow> {
    failed.retain(|r| {
        r.state == FailedState::Evidence || owner.is_none_or(|owner| owner == r.user_id)
    });
    failed
}

/// The rows of `txid` of one user lifted, as a take lifts every row in a
/// store of one.
pub(in crate::storage::sqlx) async fn lift_rows_of_on(
    conn: &mut SqliteConnection,
    txid: &str,
    user_id: i64,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    sqlx::query(
        "UPDATE transactions SET status = 'unproven', updated_at = ? \
         WHERE txid = ? AND user_id = ? AND status NOT IN ('failed', 'completed')",
    )
    .bind(now)
    .bind(txid)
    .bind(user_id)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// A word that names no taker (a host's bare success) is no take beside
/// another user's row that needs the request: `unmined` on it would end the
/// send that row waits for. The request is left to its send, or made one to
/// send, and the answer is `true`.
pub(in crate::storage::sqlx) async fn serves_another_on(
    conn: &mut SqliteConnection,
    txid: &str,
    takers: &[(&str, &str)],
    rows: TakeRows,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    let (true, TakeRows::HeldOf(user_id)) = (takers.is_empty(), rows) else {
        return Ok(false);
    };
    if request_need_on(conn, txid, Beside::User(user_id)).await? == RequestNeed::Nothing {
        return Ok(false);
    }
    serve_request_on(conn, txid, None, now).await?;
    Ok(true)
}
