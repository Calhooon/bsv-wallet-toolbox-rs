//! A PAYMENT THAT STANDS AND WHOSE STORED BYTES CANNOT BE READ (#967).
//!
//! Who spends a coin is read from the transactions' bytes (`spends`). Bytes
//! that are no transaction, or another's, say nothing, and a release must not
//! take that for "nobody spends it". So:
//!
//! 1. The index NOTES such a txid where it would have put its inputs
//!    ([`note_on`]): a row of `tx_inputs` with no source ([`NO_SOURCE`]). So is
//!    one a sync brought with no bytes, or with others, and no proof
//!    ([`note_brought_on`]).
//! 2. A write that asks who spends a coin LOOKS FOR ANOTHER COPY that hashes
//!    to the txid ([`settle_on`]): the transaction's other rows, and once, as
//!    it passes over every bundle, the bundles. One found is the payment's
//!    ([`read_on`]).
//! 3. Where there is none, a coin of that user an abort or a release opens
//!    while the payment stands IS HELD ([`hold_beside_on`]): closed, with no
//!    spender on its row, its record in `locked_input_checks` saying why.
//! 4. THE HOLD ENDS ([`end_holds_on`]) in the write in which the user's last
//!    such payment is read or ends, however it ends: the coin opens as the
//!    release would have opened it. The unfail task asks the services for the
//!    bytes (`storage_sqlx/unreadable.rs`); nothing ends the payment for them.
//!
//! BYTES AN OPENING HAS YET TO LOOK AT ([`WRITTEN`]), those of a version that
//! writes no index, are noted in the same place while it runs (`whole_index`).
//!
//! An action that names no txid, not signed, is none of these, and nor is one
//! whose bytes a purge left to its proof.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use bsv_rs::transaction::{Beef, Transaction};
use chrono::{DateTime, Utc};
use futures::TryStreamExt;
use sqlx::SqliteConnection;

use super::abort_recovery::{note_request_on, transaction_of};
use super::contested_change::record_brought_on;
use super::locked_inputs::{LOCKED_VERDICT_BESIDE_UNREADABLE, LOCKED_VERDICT_SPENT_PROVEN};
use super::recovery_records::record_inputs_on;
use super::stored_spenders::close_released_on;
use crate::error::Result;
use crate::proof_leaf::hashes_to;
use crate::storage::sqlx::stored_rows::fits;

/// `tx_inputs.source_txid` of a note. Its `source_vout`: 0 until the bundles
/// were looked through, then 1; or [`WRITTEN`].
const NO_SOURCE: &str = "";

/// `tx_inputs.source_vout` of the note that bytes of the txid are held and not
/// looked at: an opening makes it and reads it ([`read_written_on`]), and one
/// that was stopped leaves it to the next.
pub(crate) const WRITTEN: i64 = 2;

/// Whether the store holds a note: one seek of the index's key.
pub(crate) const ANY_NOTE: &str =
    "SELECT EXISTS (SELECT 1 FROM tx_inputs WHERE source_txid = '' AND source_vout < 2)";

/// The noted payments of the user `o.user_id` that stand, but the maker of the
/// output `o`: the rest of a query, over the row `noted`.
const BESIDE: &str = "FROM tx_inputs noted CROSS JOIN transactions u \
      ON u.txid IN (noted.txid, upper(noted.txid)) \
    WHERE noted.source_txid = '' AND noted.source_vout < 2 AND +u.user_id = o.user_id AND u.status <> 'failed' \
      AND u.transaction_id <> o.transaction_id";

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

/// Notes that the bytes held of `txid` (lower case) are to be looked at
/// ([`read_written_on`]).
pub(crate) async fn note_written_on(conn: &mut SqliteConnection, txid: &str) -> Result<()> {
    sqlx::query(
        "INSERT OR IGNORE INTO tx_inputs (source_txid, source_vout, txid) VALUES (?, ?, ?)",
    )
    .bind(NO_SOURCE)
    .bind(WRITTEN)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The actions of `?1` that stand, name a txid, and are noted or have no proof:
/// whether they are noted, and the bytes their own row holds.
const MAY_BE_NOTED: &str = "\
    SELECT t.txid, EXISTS (SELECT 1 FROM tx_inputs i WHERE i.source_txid = '' \
        AND i.source_vout IN (0, 1) AND i.txid = lower(t.txid)) AS noted, \
      CASE WHEN typeof(t.raw_tx) = 'blob' THEN t.raw_tx END \
    FROM json_each(?1) brought CROSS JOIN transactions t ON t.transaction_id = brought.value \
    WHERE t.status <> 'failed' AND t.txid <> '' AND (noted OR t.proven_tx_id IS NULL)";

/// The rows of a chunk are written, `actions` those it brought: each that
/// stands with a right copy in no row, and with no proof, is noted, whether the
/// chunk brought others' bytes of it or none; one noted whose right copy a row
/// holds now is read from it.
pub(super) async fn note_brought_on(
    conn: &mut SqliteConnection,
    actions: &BTreeSet<i64>,
) -> Result<()> {
    let asked: Vec<(String, bool)> = {
        let mut rows = sqlx::query_as::<_, (String, bool, Option<Vec<u8>>)>(MAY_BE_NOTED)
            .bind(serde_json::to_string(actions)?)
            .fetch(&mut *conn);
        let mut asked = Vec::new();
        while let Some((txid, noted, raw)) = rows.try_next().await? {
            if noted || !raw.is_some_and(|raw| hashes_to(&raw, &txid)) {
                asked.push((txid.to_ascii_lowercase(), noted));
            }
        }
        asked
    };
    for (txid, noted) in asked {
        match copy_of_on(conn, &txid).await? {
            Some(tx) if noted => read_at(conn, &txid, tx, None).await?,
            None if !noted => note_on(conn, &txid).await?,
            _ => {}
        }
    }
    Ok(())
}

/// The bytes held of `txid` (lower case) were looked at.
async fn was_read_on(conn: &mut SqliteConnection, txid: &str) -> Result<()> {
    sqlx::query("DELETE FROM tx_inputs WHERE source_txid = ? AND source_vout = ? AND txid = ?")
        .bind(NO_SOURCE)
        .bind(WRITTEN)
        .bind(txid)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// THE BYTES THIS STORE HOLDS FOR `txid`: `read`, what the caller read with a
/// row of it, where they hash to it, else the first right copy any row of the
/// txid holds (the request's, the action's, the proof's). `None`: no row holds
/// one, whatever else stands there, and the transaction is not stored. It only
/// reads, and where the row's own copy is right it asks the store nothing.
///
/// THE CASE OF A TXID. This crate writes one in lower case, and a sync's rows
/// as the peer spelled them, so a row may hold it in upper case; a caller that
/// read `txid` from such a row (`beef_compaction.rs`) passes it so. Either
/// finds the other. A row in mixed case is found by its own spelling alone: a
/// match without case would read each table whole.
pub(crate) async fn bytes_of_on(
    conn: &mut SqliteConnection,
    txid: &str,
    read: Option<Vec<u8>>,
) -> Result<Option<Vec<u8>>> {
    Ok(match stored_on(conn, txid, read).await? {
        Stored::Own(raw) => Some(raw),
        Stored::Anothers | Stored::NotOne | Stored::Nothing => None,
    })
}

/// The same of a row as it was read, `read` its bytes. One that names no txid
/// (an action not signed) has the bytes it holds: no other row has any for it.
pub(crate) async fn bytes_of_row_on(
    conn: &mut SqliteConnection,
    txid: Option<&str>,
    read: Option<Vec<u8>>,
) -> Result<Option<Vec<u8>>> {
    match txid.filter(|txid| !txid.is_empty()) {
        Some(txid) => bytes_of_on(conn, txid, read).await,
        None => Ok(read),
    }
}

/// What the rows of a txid hold where its bytes belong.
pub(crate) enum Stored {
    /// Its own bytes, in one row at least.
    Own(Vec<u8>),
    /// Not its own, and another transaction's in one row at least.
    Anothers,
    /// Bytes, and no transaction's.
    NotOne,
    /// No bytes in any row.
    Nothing,
}

/// The copies the rows of the txid `?1` hold, those that spell it so.
const COPIES: &str = "\
    SELECT raw_tx FROM proven_tx_reqs WHERE txid = ?1 AND length(raw_tx) > 0 \
    UNION ALL SELECT raw_tx FROM transactions WHERE txid = ?1 AND length(raw_tx) > 0 \
    UNION ALL SELECT raw_tx FROM proven_txs WHERE txid = ?1 AND length(raw_tx) > 0";

/// The same, in capitals and in small letters too.
const COPIES_HOWEVER_SPELLED: &str = "\
    SELECT raw_tx FROM proven_tx_reqs \
      WHERE txid IN (?1, lower(?1), upper(?1)) AND length(raw_tx) > 0 \
    UNION ALL SELECT raw_tx FROM transactions \
      WHERE txid IN (?1, lower(?1), upper(?1)) AND length(raw_tx) > 0 \
    UNION ALL SELECT raw_tx FROM proven_txs \
      WHERE txid IN (?1, lower(?1), upper(?1)) AND length(raw_tx) > 0";

/// The same read ([`bytes_of_on`]), for a caller that must say why it has none.
pub(crate) async fn stored_on(
    conn: &mut SqliteConnection,
    txid: &str,
    read: Option<Vec<u8>>,
) -> Result<Stored> {
    if let Some(read) = read.filter(|raw| hashes_to(raw, txid)) {
        return Ok(Stored::Own(read));
    }
    // By the spelling given, which is nearly every row's; by each one where no
    // such row holds the right copy.
    let mut others = Stored::Nothing;
    for ask in [COPIES, COPIES_HOWEVER_SPELLED] {
        let copies: Vec<Vec<u8>> = sqlx::query_scalar(ask)
            .bind(txid)
            .fetch_all(&mut *conn)
            .await?;
        for raw in copies {
            if hashes_to(&raw, txid) {
                return Ok(Stored::Own(raw));
            }
            if Transaction::from_binary(&raw).is_ok() {
                others = Stored::Anothers;
            } else if matches!(others, Stored::Nothing) {
                others = Stored::NotOne;
            }
        }
    }
    Ok(others)
}

/// [`bytes_of_on`] in the caller's write, `read` the copy its row holds: where
/// that is not the one answered, the wrong copies are written over.
pub(crate) async fn bytes_righted_on(
    conn: &mut SqliteConnection,
    txid: &str,
    read: Vec<u8>,
) -> Result<Option<Vec<u8>>> {
    if hashes_to(&read, txid) {
        return Ok(Some(read));
    }
    let own = bytes_of_on(conn, txid, None).await?;
    if let Some(own) = &own {
        right_on(conn, txid, own).await?;
    }
    Ok(own)
}

/// The transaction those bytes are ([`bytes_of_on`]).
pub(crate) async fn copy_of_on(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<Option<Transaction>> {
    let bytes = bytes_of_on(conn, txid, None).await?;
    // They hash to the txid: read as they stand, or not at all.
    Ok(bytes.and_then(|raw| {
        let tx = Transaction::from_binary(&raw).ok()?;
        (tx.to_binary() == raw).then_some(tx)
    }))
}

/// The transactions noted as unreadable that a row holds whole now.
pub(crate) async fn noted_and_held_on(conn: &mut SqliteConnection) -> Result<Vec<String>> {
    let noted: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT txid FROM tx_inputs WHERE source_txid = ? AND source_vout < 2",
    )
    .bind(NO_SOURCE)
    .fetch_all(&mut *conn)
    .await?;
    let mut held = Vec::new();
    for txid in noted {
        if copy_of_on(conn, &txid).await?.is_some() {
            held.push(txid);
        }
    }
    Ok(held)
}

/// Reads at most `most` of the transactions whose bytes were written and not
/// looked at, whatever their word, each from any copy that hashes to its txid;
/// how many there were. What none does is noted, and what no row holds the
/// bytes of any more is none.
pub(crate) async fn read_written_on(conn: &mut SqliteConnection, most: i64) -> Result<usize> {
    let written: Vec<String> = sqlx::query_scalar(
        "SELECT txid FROM tx_inputs WHERE source_txid = ? AND source_vout = ? LIMIT ?",
    )
    .bind(NO_SOURCE)
    .bind(WRITTEN)
    .bind(most)
    .fetch_all(&mut *conn)
    .await?;
    for txid in &written {
        if let Some(tx) = copy_of_on(conn, txid).await? {
            read_on(conn, txid, tx).await?;
            continue;
        }
        let any: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM transactions \
                            WHERE txid IN (?1, upper(?1)) AND length(raw_tx) > 0) \
                 OR EXISTS (SELECT 1 FROM proven_txs \
                            WHERE txid IN (?1, upper(?1)) AND length(raw_tx) > 0) \
                 OR EXISTS (SELECT 1 FROM proven_tx_reqs \
                            WHERE txid IN (?1, upper(?1)) AND length(raw_tx) > 0)",
        )
        .bind(txid)
        .fetch_one(&mut *conn)
        .await?;
        was_read_on(conn, txid).await?;
        if any {
            note_on(conn, txid).await?;
        }
    }
    Ok(written.len())
}

/// Reads each noted payment that stands from another copy, where the store
/// holds one; answers the txids of those it could not.
pub(crate) async fn settle_on(conn: &mut SqliteConnection) -> Result<Vec<String>> {
    let noted: Vec<(String, bool)> = sqlx::query_as(
        "SELECT i.txid, MAX(i.source_vout) FROM tx_inputs i \
           WHERE i.source_txid = ?1 AND i.source_vout < 2 \
           AND EXISTS (SELECT 1 FROM transactions t \
                       WHERE t.txid IN (i.txid, upper(i.txid)) AND t.status <> 'failed') \
         GROUP BY i.txid",
    )
    .bind(NO_SOURCE)
    .fetch_all(&mut *conn)
    .await?;
    let mut unread = Vec::new();
    for (txid, looked) in noted {
        let mut copy = copy_of_on(conn, &txid).await?;
        if copy.is_none() && !looked {
            copy = carried_on(conn, &txid).await?;
        }
        if let Some(tx) = copy {
            read_on(conn, &txid, tx).await?;
            tracing::info!(txid = %txid, "the bytes of a payment that could not be read are found");
            continue;
        }
        if !looked {
            sqlx::query(
                "UPDATE tx_inputs SET source_vout = 1 WHERE source_txid = ? AND source_vout = 0 \
                 AND txid = ?",
            )
            .bind(NO_SOURCE)
            .bind(&txid)
            .execute(&mut *conn)
            .await?;
        }
        unread.push(txid);
    }
    Ok(unread)
}

/// THE ONE PLACE A WRONG COPY IS WRITTEN OVER: every row of `txid` that holds
/// other bytes than `raw`, or empty ones, holds `raw`, which hashes to `txid`:
/// the caller has seen to that. A row that holds none (NULL) is left so.
///
/// The next sync carries what was written: its proof's row is stamped, and its
/// actions that did not fail, whichever row was righted, since an action is sent
/// with the right copy of any row. Its request's stamp does not move: the
/// offers and the unfail pass read from it when they last acted.
pub(crate) async fn right_on(conn: &mut SqliteConnection, txid: &str, raw: &[u8]) -> Result<()> {
    right_at(conn, txid, raw, Some(Utc::now())).await
}

/// [`right_on`], the stamps moved to `stamp`; with none they stay, as where a
/// chunk brought the bytes: its peer has them, and what the peer writes of the
/// row next is newer than the stamp the chunk gave it.
async fn right_at(
    conn: &mut SqliteConnection,
    txid: &str,
    raw: &[u8],
    stamp: Option<DateTime<Utc>>,
) -> Result<()> {
    let mut righted = 0u64;
    for (table, stamped) in [
        ("transactions", ""),
        ("proven_tx_reqs", ""),
        ("proven_txs", ", updated_at = COALESCE(?3, updated_at)"),
    ] {
        let store = format!(
            "UPDATE {table} SET raw_tx = ?1{stamped} \
             WHERE txid IN (?2, lower(?2), upper(?2)) AND raw_tx <> ?1"
        );
        let mut store = sqlx::query(sqlx::AssertSqlSafe(store)).bind(raw).bind(txid);
        if !stamped.is_empty() {
            store = store.bind(stamp);
        }
        let done = store.execute(&mut *conn).await?;
        righted = righted.saturating_add(done.rows_affected());
    }
    if let Some(stamp) = stamp.filter(|_| righted > 0) {
        sqlx::query(
            "UPDATE transactions SET updated_at = ?1 \
             WHERE txid IN (?2, lower(?2), upper(?2)) AND status <> 'failed'",
        )
        .bind(stamp)
        .bind(txid)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// THE BYTES OF A NOTED TRANSACTION ARE HELD: `tx`, which hashes to `txid`. Every
/// row that held others holds them, and its actions that stand with no proof
/// where they held none; what they spend is indexed and is spent from here on,
/// and what was held for the payment opens.
pub(crate) async fn read_on(
    conn: &mut SqliteConnection,
    txid: &str,
    tx: Transaction,
) -> Result<()> {
    read_at(conn, txid, tx, Some(Utc::now())).await
}

/// [`read_on`], the stamps moved as [`right_at`] moves them.
async fn read_at(
    conn: &mut SqliteConnection,
    txid: &str,
    tx: Transaction,
    stamp: Option<DateTime<Utc>>,
) -> Result<()> {
    let raw = tx.to_binary();
    right_at(conn, txid, &raw, stamp).await?;
    sqlx::query(
        "UPDATE transactions SET raw_tx = ?1, updated_at = COALESCE(?3, updated_at) \
         WHERE txid IN (?2, upper(?2)) \
           AND raw_tx IS NULL AND proven_tx_id IS NULL AND status <> 'failed'",
    )
    .bind(&raw)
    .bind(txid)
    .bind(stamp)
    .execute(&mut *conn)
    .await?;
    record_inputs_on(conn, txid, &raw).await?;
    sqlx::query("DELETE FROM tx_inputs WHERE source_txid = ? AND txid = ?")
        .bind(NO_SOURCE)
        .bind(txid)
        .execute(&mut *conn)
        .await?;
    let rows: Vec<(i64, i64, String, String)> = sqlx::query_as(
        "SELECT user_id, transaction_id, txid, status FROM transactions \
         WHERE txid IN (?1, upper(?1)) AND status <> 'failed'",
    )
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?;
    let now = Utc::now();
    for (user_id, id, txid, status) in rows {
        record_brought_on(conn, user_id, vec![(id, txid, status)], now).await?;
    }
    end_holds_on(conn).await
}

/// Opens every coin held for a user none of whose payments is unreadable any
/// more, as the release that would have opened it does: not one that a
/// transaction which stands spends, or that took a spender meanwhile.
pub(crate) async fn end_holds_on(conn: &mut SqliteConnection) -> Result<()> {
    let over: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT c.output_id FROM locked_input_checks c \
           CROSS JOIN outputs o ON o.output_id = c.output_id \
         WHERE c.last_verdict = ? AND NOT EXISTS (SELECT 1 {BESIDE})"
    )))
    .bind(LOCKED_VERDICT_BESIDE_UNREADABLE)
    .fetch_all(&mut *conn)
    .await?;
    if over.is_empty() {
        return Ok(());
    }
    let ids = serde_json::to_string(&over)?;
    sqlx::query(
        "DELETE FROM locked_input_checks WHERE output_id IN (SELECT value FROM json_each(?))",
    )
    .bind(&ids)
    .execute(&mut *conn)
    .await?;
    let opened: Vec<i64> = sqlx::query_scalar(
        "UPDATE outputs SET spendable = 1, updated_at = ?1 \
         WHERE output_id IN (SELECT value FROM json_each(?2)) \
           AND spendable = 0 AND spent_by IS NULL \
           AND transaction_id IN (SELECT transaction_id FROM transactions WHERE status <> 'failed') \
         RETURNING output_id",
    )
    .bind(Utc::now())
    .bind(&ids)
    .fetch_all(&mut *conn)
    .await?;
    close_released_on(conn, &opened, None).await?;
    tracing::info!(outputs = ?opened, "no payment of theirs is unreadable any more: these coins are held no longer");
    Ok(())
}

/// A payment ended: [`end_holds_on`], where the store holds a note at all.
pub(crate) async fn one_ended_on(conn: &mut SqliteConnection) -> Result<()> {
    if sqlx::query_scalar(ANY_NOTE).fetch_one(&mut *conn).await? {
        end_holds_on(conn).await?;
    }
    Ok(())
}

/// How many payments beside the output `output_id` could not be read.
pub(crate) async fn beside_on(conn: &mut SqliteConnection, output_id: i64) -> Result<u64> {
    let beside: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT (SELECT COUNT(DISTINCT u.txid) {BESIDE}) FROM outputs o WHERE o.output_id = ?"
    )))
    .bind(output_id)
    .fetch_optional(&mut *conn)
    .await?
    .unwrap_or(0);
    fits("the unread payments", "count", beside)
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

/// HOLDS each of `outputs`, just opened and still open, whose user has a
/// payment of `unread` that stands: closed until [`end_holds_on`], which the
/// request of the transaction that gave it back says (`ended`, else the coin's
/// own, that came back). Returns the outputs held.
pub(crate) async fn hold_beside_on(
    conn: &mut SqliteConnection,
    unread: &[String],
    outputs: &[i64],
    ended: Option<i64>,
) -> Result<HashSet<i64>> {
    if unread.is_empty() || outputs.is_empty() {
        return Ok(HashSet::new());
    }
    // Held: the output, the txid whose request says so, and beside what.
    let held: Vec<(i64, Option<String>, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT o.output_id, (SELECT txid FROM transactions \
                              WHERE transaction_id = COALESCE(?3, o.transaction_id)), \
                (SELECT json_group_array(DISTINCT noted.txid) {BESIDE} \
                   AND u.transaction_id IS NOT ?3 \
                   AND noted.txid IN (SELECT value FROM json_each(?2))) AS beside \
         FROM json_each(?1) asked CROSS JOIN outputs o ON o.output_id = asked.value \
         WHERE o.spendable = 1 AND beside <> '[]'"
    )))
    .bind(serde_json::to_string(outputs)?)
    .bind(serde_json::to_string(unread)?)
    .bind(ended)
    .fetch_all(&mut *conn)
    .await?;
    let now = Utc::now();
    let mut said: BTreeMap<String, (Vec<i64>, Vec<String>)> = BTreeMap::new();
    for (output, txid, beside) in &held {
        sqlx::query("UPDATE outputs SET spendable = 0, spent_by = NULL WHERE output_id = ?")
            .bind(output)
            .execute(&mut *conn)
            .await?;
        sqlx::query(
            "INSERT INTO locked_input_checks \
               (output_id, attempts, last_verdict, last_checked_at, next_check_at) \
             VALUES (?1, 0, ?2, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP) \
             ON CONFLICT(output_id) DO UPDATE SET last_verdict = excluded.last_verdict \
             WHERE last_verdict IS NOT ?3",
        )
        .bind(output)
        .bind(LOCKED_VERDICT_BESIDE_UNREADABLE)
        .bind(LOCKED_VERDICT_SPENT_PROVEN)
        .execute(&mut *conn)
        .await?;
        if let Some(txid) = txid {
            let mut beside: Vec<String> = serde_json::from_str(beside)?;
            beside.truncate(NAMED);
            let one = said.entry(txid.clone()).or_insert((Vec::new(), beside));
            one.0.push(*output);
        }
    }
    for (txid, (outputs, unreadable)) in said {
        tracing::warn!(
            ?outputs,
            ?unreadable,
            marker = "held_beside_unreadable",
            "the stored bytes of a payment that stands cannot be read, so it may spend these coins: they are held until it is read or ends, as by its abort"
        );
        let note = serde_json::json!({
            "what": "heldBesideUnreadable",
            "when": now.to_rfc3339(),
            "outputs": outputs,
            "unreadable": unreadable,
            "endsWith": "the bytes of each unreadable payment, or its end, as by its abortAction",
        });
        note_request_on(conn, &txid, note).await?;
    }
    Ok(held.into_iter().map(|(id, ..)| id).collect())
}
