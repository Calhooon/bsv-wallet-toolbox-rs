//! THE READ OF WHERE A RECEIVED PAYMENT STANDS, for a host. Which action may spend its coin, and why not, is
//! `received_rule.rs`' answer, asked in the same statement. It reads only.
//!
//! The bound values are written `+?`: SQLite plans `= ?` by the value bound
//! and compiles the statement again at every call, which here costs more than
//! the read.

use sqlx::sqlite::{SqliteConnection, SqliteRow};

use super::beaten::beaten_condition;
use super::held_receipts::{checked_proof_condition, node_condition, take_of, RECEIVED_TAKE_KEY};
use super::received_rule::{spend_columns, spends_of};
use super::stored_rows::get;
use crate::storage::{ReceivedStanding, ReceivedState, ReceivedTake, ReceivedWord};
use crate::Result;

/// What [`standing_of`] reads of a received row `t`.
fn columns() -> String {
    format!(
        "t.transaction_id, t.status, {} AS proven, {} AS node, \
         EXISTS (SELECT 1 FROM broadcast_seen \
                 WHERE txid = t.txid AND status = 'accepted') AS accepted, \
         {} AS beaten, \
         (SELECT value FROM monitor_state WHERE key = '{RECEIVED_TAKE_KEY}') AS least, {}",
        checked_proof_condition("t.txid"),
        node_condition("t.txid"),
        beaten_condition("t.txid"),
        spend_columns()
    )
}

fn standing_of(row: &SqliteRow) -> Result<ReceivedStanding> {
    let least = take_of(get(row, "least")?);
    let beaten: bool = get(row, "beaten")?;
    let word = match (
        get(row, "proven")?,
        get(row, "node")?,
        get(row, "accepted")?,
    ) {
        (true, _, _) => ReceivedWord::CheckedProof,
        (_, true, _) => ReceivedWord::Node,
        (_, _, true) => ReceivedWord::Broadcaster,
        _ => ReceivedWord::NoBroadcaster,
    };
    let (plain, named) = spends_of(row, least, word)?;
    Ok(ReceivedStanding {
        state: match get::<&str>(row, "status")? {
            "failed" => ReceivedState::Ended,
            "unproven" | "completed" => ReceivedState::Taken,
            _ => ReceivedState::Held,
        },
        word,
        taken_on: if beaten {
            ReceivedTake::CheckedProof
        } else {
            least
        },
        plain,
        named,
    })
}

/// Where the user's received payment `txid` stands; `None` where the user
/// holds no received row of it.
pub(super) async fn standing_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    txid: &str,
) -> Result<Option<ReceivedStanding>> {
    let sql = format!(
        "SELECT {} FROM transactions t \
         WHERE t.user_id = +? AND t.txid = +? AND t.is_outgoing = 0 \
         ORDER BY t.status = 'failed', t.transaction_id DESC LIMIT 1",
        columns()
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(user_id)
        .bind(txid)
        .fetch_optional(&mut *conn)
        .await?;
    row.as_ref().map(standing_of).transpose()
}
