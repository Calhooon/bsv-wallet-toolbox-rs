//! WHAT `unmined` RESTS ON WHERE NO BROADCASTER IS HEARD (#915).
//!
//! `unmined` says a broadcaster took the transaction, and the abort and the
//! retire refuse on it. A write that hears a take records it
//! (`held_receipts::record_take_on`). A host's success after its post that
//! names no broadcaster writes it with no take and no note, as it always
//! has. Three writes of the monitor's hear none: the adoption of a
//! transaction that has no request, the removal of a refuted proof, and the
//! end of a received payment beside another user's `unproven` row. Each names
//! what it rests on in the same write, a note on the request's history:
//! `what` [`NOTE`], `why` one of [`UnminedCause`]'s, `read` the word where it
//! rests on one. With no cause the word is not written.

use sqlx::SqliteConnection;

use super::is_past_the_post;
use crate::storage::sqlx::abort_recovery::note_request_on;
use crate::storage::sqlx::held_receipts::{checked_proof_condition, was_taken};
use crate::Result;

/// The note's `what`.
const NOTE: &str = "unminedOn";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum UnminedCause {
    /// A proof of it this store checked once stood: a block held it.
    ProvenOnce,
    /// A record of a take (`broadcast_seen`).
    TakeOnRecord,
    /// A transaction row of the txid read this word, past the post.
    RowRead(String),
    /// The request itself read this word, past the post.
    RequestRead(String),
}

impl UnminedCause {
    /// The note of this cause.
    pub(crate) fn note(&self, now: chrono::DateTime<chrono::Utc>) -> serde_json::Value {
        let (why, read) = match self {
            Self::ProvenOnce => ("provenOnce", None),
            Self::TakeOnRecord => ("takeOnRecord", None),
            Self::RowRead(word) => ("rowRead", Some(word)),
            Self::RequestRead(word) => ("requestRead", Some(word)),
        };
        let mut note = serde_json::json!({"what": NOTE, "when": now.to_rfc3339(), "why": why});
        if let Some(word) = read {
            note["read"] = word.as_str().into();
        }
        note
    }
}

/// What the store holds that says `txid` was taken, the strongest first.
/// Read ahead of the write that takes any of it away.
pub(crate) async fn unmined_cause_on(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<Option<UnminedCause>> {
    let sql = format!("SELECT {}", checked_proof_condition("?1"));
    let checked: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(txid)
        .fetch_one(&mut *conn)
        .await?;
    if checked {
        return Ok(Some(UnminedCause::ProvenOnce));
    }
    if was_taken(&mut *conn, txid).await? {
        return Ok(Some(UnminedCause::TakeOnRecord));
    }
    if let Some(word) = row_read_on(&mut *conn, txid).await? {
        return Ok(Some(UnminedCause::RowRead(word)));
    }
    let word: Option<String> =
        sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    Ok(word
        .filter(|word| is_past_the_post(word))
        .map(UnminedCause::RequestRead))
}

/// The word past the post of a transaction row of `txid`, any user's.
pub(crate) async fn row_read_on(conn: &mut SqliteConnection, txid: &str) -> Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "SELECT status FROM transactions \
         WHERE txid = ? AND status IN ('completed', 'unproven') ORDER BY status LIMIT 1",
    )
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?)
}

/// The word a row of `txid` reads, noted as what its `unmined` request rests on.
pub(in crate::storage::sqlx) async fn note_row_read_on(
    conn: &mut SqliteConnection,
    txid: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    if let Some(word) = row_read_on(&mut *conn, txid).await? {
        note_request_on(conn, txid, UnminedCause::RowRead(word).note(now)).await?;
    }
    Ok(())
}

/// Why, on a request's `history`: the latest cause noted, for a door that
/// refuses on the word.
pub(crate) fn cause_noted(history: &str) -> Option<String> {
    let history: serde_json::Value = serde_json::from_str(history).ok()?;
    let mut notes = history["notes"].as_array()?.iter().rev();
    let note = notes.find(|note| note["what"] == NOTE)?;
    let why = note["why"].as_str()?;
    Some(match note["read"].as_str() {
        Some(word) => format!("{why} '{word}'"),
        None => why.to_string(),
    })
}
