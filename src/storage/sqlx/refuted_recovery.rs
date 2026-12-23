//! A REFUTED PROOF BESIDE A `failed` ROW: THE STORE ASKS, AND ACTS ON THE
//! ANSWER ALONE (#913).
//!
//! A proof the tracker refutes is no evidence that the transaction lives,
//! and `unmined` is the word of a request a broadcaster took. So the
//! demotion of a refuted proof (`storage_sqlx::demote_stale_proof_on` and
//! `demote_linked_proof_on`) never brings a `failed` row back: the row stays
//! `failed`, its outputs closed, and what is written here is the word of its
//! request, by the row's state as a take reads it
//! (`abort_recovery::failed_outgoing_rows`):
//!
//! - RELEASED (no output spent by it, no evidence): `unfail`, attempts 0,
//!   the word the unfail task asks a provider about at its next pass. A
//!   provider that serves the transaction's path brings it back by that
//!   task's own recovery; none, and the task writes `invalid`, which its
//!   hourly check of an ended request goes on reading, so a transaction a
//!   reorg displaced comes back once a status source knows it.
//! - LOCKED (an input still spent by it, all of them or some), or RELEASED
//!   with an input spent by another action the store holds that is not
//!   `failed` ([`input_taken_on`]): not asked about here; the request reads
//!   `invalid`.
//! - EVIDENCE (a competitor's checked proof on record against it), or no
//!   held copy of the transaction that hashes to its txid (its inputs cannot
//!   be read): the request reads `invalid`, and a `refutedProofNotRecovered`
//!   note says why.
//! - a RECEIVED row alone: the request reads `invalid`.
//!
//! With no `failed` row and none a broadcaster may have taken, nothing is
//! written here: the demotion keeps the request of a row never broadcast at
//! `nosend`, which its user may still send (`stale_proofs::keep_request_on`).
//!
//! Beside a live row of the txid (`storage_sqlx::live_rows_on`: one a
//! broadcaster may have taken) the request stays that row's in every case
//! above: it goes on asking for the proof, which completes every row, or,
//! where nothing says a broadcaster took it (`unmined_cause`), it is one the
//! monitor sends.
//!
//! No coin changes here: a refuted proof proves no spend. An input the row
//! holds stays held (the locked-input re-check gives it back on the chain's
//! word), a free one stays free; a provider's word that brings the
//! transaction back marks its inputs in its own write.

use sqlx::SqliteConnection;

use super::abort_recovery::{
    failed_outgoing_rows, held_transaction_on, note_request_on, FailedState,
};
use super::storage_sqlx::live_rows_on;
use crate::Result;

/// The cause on the request's history: why the row was not recovered.
async fn note_on(
    conn: &mut SqliteConnection,
    txid: &str,
    why: &str,
    evidence: &[i64],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    note_request_on(
        conn,
        txid,
        serde_json::json!({
            "what": "refutedProofNotRecovered",
            "when": now.to_rfc3339(),
            "why": why,
            "evidenceOnRecord": evidence,
        }),
    )
    .await
}

/// The request at the ended row's word, on the demotion's write, unless a
/// live row of the txid needs it asking.
async fn end_request_on(
    conn: &mut SqliteConnection,
    txid: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    if live_rows_on(&mut *conn, txid).await? > 0 {
        return Ok(());
    }
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'invalid', updated_at = ? \
         WHERE txid = ? AND status = 'unmined'",
    )
    .bind(now)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Does a transaction the store holds, not `txid` and not `failed`, spend an
/// output row at one of `outpoints`? One with no txid yet counts. The coin's
/// txid is read as `abort_recovery::remark_inputs_spent_on` reads it: from
/// its own row, else from its transaction's, in any case.
async fn input_taken_on(
    conn: &mut SqliteConnection,
    txid: &str,
    outpoints: &[(String, u32)],
) -> Result<bool> {
    for (source_txid, vout) in outpoints {
        let taken: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM outputs o \
             JOIN transactions t ON t.transaction_id = o.spent_by \
             WHERE o.vout = ? AND t.status <> 'failed' AND lower(t.txid) IS NOT lower(?) \
               AND lower(COALESCE(NULLIF(o.txid, ''), (SELECT s.txid FROM transactions s \
                     WHERE s.transaction_id = o.transaction_id))) = lower(?))",
        )
        .bind(i64::from(*vout))
        .bind(txid)
        .bind(source_txid)
        .fetch_one(&mut *conn)
        .await?;
        if taken {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The rule of the module, on the demotion's write, after its own steps (the
/// proof row and every link to it gone). Returns whether the unfail task is
/// asked about the transaction.
pub(crate) async fn ask_beside_refuted_proof_on(
    conn: &mut SqliteConnection,
    txid: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    let (rows, outgoing): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*), \
                COUNT(CASE WHEN status = 'failed' AND is_outgoing = 1 THEN 1 END) \
         FROM transactions WHERE txid = ?",
    )
    .bind(txid)
    .fetch_one(&mut *conn)
    .await?;
    if outgoing == 0 {
        if rows > 0 {
            end_request_on(conn, txid, now).await?;
        }
        return Ok(false);
    }
    let Some(tx) = held_transaction_on(conn, txid).await? else {
        note_on(conn, txid, "noHeldBytesHashToTxid", &[], now).await?;
        end_request_on(conn, txid, now).await?;
        return Ok(false);
    };
    let outpoints = super::internalize_action::extract_input_outpoints(&tx);
    let rows = failed_outgoing_rows(conn, txid, &outpoints).await?;
    let evidence: Vec<i64> = rows
        .iter()
        .filter(|r| r.state == FailedState::Evidence)
        .map(|r| r.transaction_id)
        .collect();
    if !evidence.is_empty() {
        note_on(conn, txid, "evidenceOnRecord", &evidence, now).await?;
        end_request_on(conn, txid, now).await?;
        return Ok(false);
    }
    let taken = input_taken_on(conn, txid, &outpoints).await?;
    if live_rows_on(&mut *conn, txid).await? > 0 {
        return Ok(false);
    }
    if taken || rows.iter().all(|r| r.state == FailedState::Locked) {
        end_request_on(conn, txid, now).await?;
        return Ok(false);
    }
    note_on(conn, txid, "askedOfTheUnfailTask", &[], now).await?;
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'unfail', attempts = 0, updated_at = ? WHERE txid = ?",
    )
    .bind(now)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(true)
}
