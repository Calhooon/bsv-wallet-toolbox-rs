//! A PAYMENT THAT STANDS AND WHOSE STORED BYTES CANNOT BE READ (#967).
//!
//! Who spends a coin is read from the transactions' bytes (`spends`). Bytes
//! that are no transaction, or another's, say nothing, and a release must not
//! take that for "nobody spends it". So:
//!
//! 1. The index NOTES such a txid where it would have put its inputs
//!    ([`note_on`]): a row of `tx_inputs` with no source ([`NO_SOURCE`]).
//! 2. A write that asks who spends a coin LOOKS FOR ANOTHER COPY that hashes
//!    to the txid ([`settle_on`]): the transaction's other rows, and once, as
//!    it passes over every bundle, the bundles. One found is indexed.
//! 3. Where there is none, a coin an abort or a release opens while that
//!    payment stands IS HELD FOR THE REVIEW that asks a provider before it
//!    opens one ([`hold_beside_on`]), and nothing else is held.
//!
//! A row with no bytes at all is none of these: an action not signed, or one
//! whose bytes a purge left to its proof.

use std::collections::HashSet;

use bsv_rs::transaction::{Beef, Transaction};
use futures::TryStreamExt;
use sqlx::SqliteConnection;

use super::abort_recovery::{held_transaction_on, note_request_on, transaction_of};
use super::recovery_records::record_inputs_on;
use crate::error::Result;

/// `tx_inputs.source_txid` of a note. Its `source_vout`: 0 until the bundles
/// were looked through, then 1.
const NO_SOURCE: &str = "";

/// Whether the store holds a note: one seek of the index's key.
pub(crate) const ANY_NOTE: &str = "EXISTS (SELECT 1 FROM tx_inputs WHERE source_txid = '')";

/// The most unreadable payments a request's note names.
const NAMED: usize = 8;

/// Notes that the bytes held of `txid` (lower case) could not be read, once.
pub(crate) async fn note_on(conn: &mut SqliteConnection, txid: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO tx_inputs (source_txid, source_vout, txid) SELECT ?1, 0, ?2 \
         WHERE NOT EXISTS (SELECT 1 FROM tx_inputs \
           WHERE source_txid = ?1 AND source_vout IN (0, 1) AND txid = ?2)",
    )
    .bind(NO_SOURCE)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Reads each noted payment that stands from another copy, where the store
/// holds one; answers the txids of those it could not.
pub(crate) async fn settle_on(conn: &mut SqliteConnection) -> Result<Vec<String>> {
    let noted: Vec<(String, bool)> = sqlx::query_as(
        "SELECT i.txid, MAX(i.source_vout) FROM tx_inputs i WHERE i.source_txid = ?1 \
           AND EXISTS (SELECT 1 FROM transactions t \
                       WHERE t.txid IN (i.txid, upper(i.txid)) AND t.status <> 'failed') \
         GROUP BY i.txid",
    )
    .bind(NO_SOURCE)
    .fetch_all(&mut *conn)
    .await?;
    let mut unread = Vec::new();
    for (txid, looked) in noted {
        let mut copy = held_transaction_on(conn, &txid).await?;
        if copy.is_none() && !looked {
            copy = carried_on(conn, &txid).await?;
            if let Some(tx) = &copy {
                // Its row holds its own bytes again, for every other reader.
                sqlx::query("UPDATE transactions SET raw_tx = ? WHERE txid IN (?, upper(?))")
                    .bind(tx.to_binary())
                    .bind(&txid)
                    .bind(&txid)
                    .execute(&mut *conn)
                    .await?;
            }
        }
        let end = match &copy {
            Some(tx) => {
                record_inputs_on(conn, &txid, &tx.to_binary()).await?;
                "DELETE FROM tx_inputs WHERE source_txid = ? AND txid = ?"
            }
            None => "UPDATE tx_inputs SET source_vout = 1 WHERE source_txid = ? AND txid = ?",
        };
        if copy.is_some() || !looked {
            sqlx::query(end)
                .bind(NO_SOURCE)
                .bind(&txid)
                .execute(&mut *conn)
                .await?;
        }
        if copy.is_none() {
            unread.push(txid);
        }
    }
    Ok(unread)
}

/// `txid` out of a stored bundle: its own rows', that of a transaction whose
/// bytes name it, or one that names it.
async fn carried_on(conn: &mut SqliteConnection, txid: &str) -> Result<Option<Transaction>> {
    let Ok(mut name) = hex::decode(txid) else {
        return Ok(None);
    };
    name.reverse();
    let mut bundles = sqlx::query_scalar::<_, Vec<u8>>(
        "SELECT input_beef FROM transactions WHERE length(input_beef) > 0 \
           AND (lower(txid) = ?1 OR instr(raw_tx, ?2) > 0 OR instr(input_beef, ?2) > 0) \
         UNION ALL SELECT input_beef FROM proven_tx_reqs WHERE length(input_beef) > 0 \
           AND (lower(txid) = ?1 OR instr(raw_tx, ?2) > 0 OR instr(input_beef, ?2) > 0)",
    )
    .bind(txid)
    .bind(name)
    .fetch(&mut *conn);
    while let Some(bundle) = bundles.try_next().await? {
        let Ok(bundle) = Beef::from_binary(&bundle) else {
            continue;
        };
        let entries = bundle.txs().iter().filter_map(|entry| entry.raw_tx());
        if let Some(tx) = entries
            .into_iter()
            .find_map(|raw| transaction_of(txid, raw))
        {
            return Ok(Some(tx));
        }
    }
    Ok(None)
}

/// HOLDS FOR THE REVIEW each of `outputs`, just opened and still open, whose
/// user has a payment of `unread` that stands, and says so on the request of
/// the transaction that held it. Opened by the end of `ended`, it stays spent
/// by that one, as a refused payment's coins do (`locked_inputs`); an output
/// of a payment that came back (no `ended`) is recorded as the unfail task
/// records those it leaves closed. Returns the outputs held.
pub(crate) async fn hold_beside_on(
    conn: &mut SqliteConnection,
    unread: &[String],
    outputs: &[i64],
    ended: Option<i64>,
) -> Result<HashSet<i64>> {
    if unread.is_empty() || outputs.is_empty() {
        return Ok(HashSet::new());
    }
    // Held: the output, and the txid whose request says so.
    let held: Vec<(i64, Option<String>)> = sqlx::query_as(
        "SELECT o.output_id, (SELECT txid FROM transactions \
                              WHERE transaction_id = COALESCE(?3, o.transaction_id)) \
         FROM json_each(?1) asked CROSS JOIN outputs o ON o.output_id = asked.value \
         WHERE o.spendable = 1 AND EXISTS (SELECT 1 FROM json_each(?2) u \
           CROSS JOIN transactions t ON t.txid IN (u.value, upper(u.value)) \
           WHERE +t.user_id = o.user_id AND t.status <> 'failed' \
             AND t.transaction_id IS NOT ?3 AND t.transaction_id <> o.transaction_id)",
    )
    .bind(serde_json::to_string(outputs)?)
    .bind(serde_json::to_string(unread)?)
    .bind(ended)
    .fetch_all(&mut *conn)
    .await?;
    let now = chrono::Utc::now();
    let ids: Vec<i64> = held.iter().map(|(id, _)| *id).collect();
    sqlx::query(
        "UPDATE outputs SET spendable = 0, spent_by = ? \
         WHERE output_id IN (SELECT value FROM json_each(?))",
    )
    .bind(ended)
    .bind(serde_json::to_string(&ids)?)
    .execute(&mut *conn)
    .await?;
    let named = &unread[..unread.len().min(NAMED)];
    let of: HashSet<&str> = held.iter().filter_map(|(_, t)| t.as_deref()).collect();
    for txid in of {
        if ended.is_none() {
            super::stored_spenders::record_withheld_of(conn, txid, now).await?;
        }
        let note = serde_json::json!({
            "what": "heldBesideUnreadable",
            "when": now.to_rfc3339(),
            "outputs": ids,
            "unreadable": named,
        });
        note_request_on(conn, txid, note).await?;
    }
    if !ids.is_empty() {
        tracing::warn!(
            outputs = ?ids,
            unreadable = ?named,
            marker = "held_beside_unreadable",
            "the stored bytes of a payment that stands cannot be read, so it may spend these coins: each is asked of before it opens"
        );
    }
    Ok(ids.into_iter().collect())
}
