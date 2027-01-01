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
//!    ([`end_note_on`]).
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
//! A ROW WHOSE TXID IS STORED AS BYTES (`unread_rows`) is such a payment while it
//! stands, with no note: each question here asks for it by itself.
//!
//! An action that names no txid, not signed, is none of these, and nor is one
//! whose bytes a purge left to its proof.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use bsv_rs::transaction::{Beef, Transaction};
use chrono::Utc;
use futures::TryStreamExt;
use sqlx::SqliteConnection;

use super::abort_recovery::{note_request_on, transaction_of};
use super::contested_change::record_brought_on;
use super::locked_inputs::{LOCKED_VERDICT_BESIDE_UNREADABLE, LOCKED_VERDICT_SPENT_PROVEN};
use super::recovery_records::record_inputs_on;
use super::stored_spenders::close_released_on;
use super::unread_rows::{stands, LEFT};
use crate::error::Result;
use crate::proof_leaf::hashes_to;
use crate::storage::sqlx::stored_rows::fits;
use crate::storage::SyncChunk;

/// `tx_inputs.source_txid` of a note. Its `source_vout`: 0 until the bundles
/// were looked through, then 1; or [`WRITTEN`].
const NO_SOURCE: &str = "";

/// `tx_inputs.source_vout` of the note that bytes of the txid are held and not
/// looked at: an opening makes it and reads it ([`read_written_on`]), and one
/// that was stopped leaves it to the next.
pub(crate) const WRITTEN: i64 = 2;

/// Whether the store may hold a payment it cannot read: a note, one seek of the
/// index's key, or a row that stands whose txid is bytes, one of the txids'.
pub(crate) const ANY_NOTE: &str = concat!(
    "SELECT EXISTS (SELECT 1 FROM tx_inputs WHERE source_txid = '' AND source_vout < 2) \
       OR EXISTS (SELECT 1 ",
    stands!(),
    ")"
);

/// The payments of the user `o.user_id` that stand and cannot be read, but the
/// maker of the output `o`: the rest of a query, over the row `unread`, whose
/// `name` is the txid of a noted one and [`row_name`] of one whose txid is bytes.
const BESIDE: &str = concat!(
    "FROM (SELECT noted.txid AS name, u.transaction_id, u.user_id \
        FROM tx_inputs noted CROSS JOIN transactions u ON u.txid IN (noted.txid, upper(noted.txid)) \
        WHERE noted.source_txid = '' AND noted.source_vout < 2 AND u.status <> 'failed' \
      UNION ALL SELECT 'the transaction ' || transaction_id, transaction_id, user_id ",
    stands!(),
    ") unread WHERE +unread.user_id = o.user_id AND +unread.transaction_id <> o.transaction_id"
);

fn row_name(id: i64) -> String {
    format!("the transaction {id}")
}

/// The payments that stand and that the store cannot read.
#[derive(Default)]
pub(crate) struct Unread {
    /// By txid, those no copy of whose bytes is held.
    pub txids: Vec<String>,
    /// By row, those whose txid is stored as bytes.
    pub rows: Vec<i64>,
}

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

/// The actions of `?1` that stand, name a txid and have no proof, and the bytes
/// their own row holds.
const MAY_BE_NOTED: &str = "\
    SELECT t.txid, CASE WHEN typeof(t.raw_tx) = 'blob' THEN t.raw_tx END \
    FROM json_each(?1) brought CROSS JOIN transactions t ON t.transaction_id = brought.value \
    WHERE t.status <> 'failed' AND t.txid <> '' AND t.proven_tx_id IS NULL";

/// THE ONE PLACE A SYNC NOTES, once every row of `chunk` is written: of
/// `actions`, those it moved, each that stands with a right copy in no row, and
/// with no proof, is noted, whether the chunk brought others' bytes of it or
/// none. The note of each transaction the chunk names whose right copy a row
/// holds now ends after that, as what it opens is asked of every note.
pub(super) async fn note_brought_on(
    conn: &mut SqliteConnection,
    actions: &BTreeSet<i64>,
    chunk: &SyncChunk,
) -> Result<()> {
    let without: Vec<String> = {
        let mut rows = sqlx::query_as::<_, (String, Option<Vec<u8>>)>(MAY_BE_NOTED)
            .bind(serde_json::to_string(actions)?)
            .fetch(&mut *conn);
        let mut without = Vec::new();
        while let Some((txid, raw)) = rows.try_next().await? {
            if !raw.is_some_and(|raw| hashes_to(&raw, &txid)) {
                without.push(txid.to_ascii_lowercase());
            }
        }
        without
    };
    for txid in without {
        if copy_of_on(conn, &txid).await?.is_none() {
            note_on(conn, &txid).await?;
        }
    }
    let noted = notes_on(conn).await?.unread;
    if noted.is_empty() {
        return Ok(());
    }
    let actions = chunk.transactions.iter().flatten();
    let actions = actions.filter_map(|row| row.txid.as_ref());
    let requests = chunk.proven_tx_reqs.iter().flatten().map(|row| &row.txid);
    let proofs = chunk.proven_txs.iter().flatten().map(|row| &row.txid);
    let named = actions.chain(requests).chain(proofs);
    let named: HashSet<String> = named.map(|txid| txid.to_ascii_lowercase()).collect();
    for txid in noted.iter().filter(|txid| named.contains(*txid)) {
        if let Some(raw) = bytes_of_on(conn, txid, None).await? {
            record_inputs_on(conn, txid, &raw).await?;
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

/// Every note, by what it says.
#[derive(Default)]
pub(crate) struct Notes {
    /// The transactions noted as unreadable.
    pub unread: BTreeSet<String>,
    /// Whether bytes wait to be looked at ([`WRITTEN`]).
    pub written: bool,
    /// The rows an opening left ([`LEFT`]).
    pub left: BTreeSet<String>,
}

pub(crate) async fn notes_on(conn: &mut SqliteConnection) -> Result<Notes> {
    let mut rows = sqlx::query_as::<_, (String, i64)>(
        "SELECT txid, source_vout FROM tx_inputs WHERE source_txid = ''",
    )
    .fetch(&mut *conn);
    let mut notes = Notes::default();
    while let Some((txid, what)) = rows.try_next().await? {
        match what {
            WRITTEN => notes.written = true,
            LEFT => drop(notes.left.insert(txid)),
            _ => drop(notes.unread.insert(txid)),
        }
    }
    Ok(notes)
}

/// Those of `noted` that a row holds whole now.
pub(crate) async fn held_of_on(
    conn: &mut SqliteConnection,
    noted: &BTreeSet<String>,
) -> Result<Vec<String>> {
    let mut held = Vec::new();
    for txid in noted {
        if copy_of_on(conn, txid).await?.is_some() {
            held.push(txid.clone());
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
            record_inputs_on(conn, txid, &tx.to_binary()).await?;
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
/// holds one; answers those it could not, and the rows whose txid is bytes.
pub(crate) async fn settle_on(conn: &mut SqliteConnection) -> Result<Unread> {
    let noted: Vec<(Option<String>, i64)> = sqlx::query_as(concat!(
        "SELECT i.txid, MAX(i.source_vout) FROM tx_inputs i \
           WHERE i.source_txid = ?1 AND i.source_vout < 2 \
           AND EXISTS (SELECT 1 FROM transactions t \
                       WHERE t.txid IN (i.txid, upper(i.txid)) AND t.status <> 'failed') \
         GROUP BY i.txid \
         UNION ALL SELECT NULL, transaction_id ",
        stands!()
    ))
    .bind(NO_SOURCE)
    .fetch_all(&mut *conn)
    .await?;
    let mut unread = Unread::default();
    for (txid, looked) in noted {
        let Some(txid) = txid else {
            unread.rows.push(looked);
            continue;
        };
        let looked = looked > 0;
        let mut copy = copy_of_on(conn, &txid).await?;
        if copy.is_none() && !looked {
            copy = carried_on(conn, &txid).await?;
        }
        if let Some(tx) = copy {
            record_inputs_on(conn, &txid, &tx.to_binary()).await?;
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
        unread.txids.push(txid);
    }
    Ok(unread)
}

/// THE ONE PLACE A WRONG COPY IS WRITTEN OVER: every row of `txid` that holds
/// other bytes than `raw`, or empty ones, holds `raw`, which hashes to `txid`:
/// the caller has seen to that. A row that holds none (NULL) is left so. Where
/// one is written, what `raw` spends is indexed and the note of its transaction
/// ends; where none is, nothing changes.
///
/// No stamp moves: a stamp says when a row's other columns were written, and a
/// sync takes those of the newer row. A sync's row gives its bytes to the row
/// it meets whatever the two stamps are (`brought_bytes`).
pub(crate) async fn right_on(conn: &mut SqliteConnection, txid: &str, raw: &[u8]) -> Result<()> {
    if write_over_on(conn, txid, raw).await? {
        record_inputs_on(conn, txid, raw).await?;
    }
    Ok(())
}

/// The rows [`right_on`] writes: whether there was one.
async fn write_over_on(conn: &mut SqliteConnection, txid: &str, raw: &[u8]) -> Result<bool> {
    let mut written = false;
    for table in ["transactions", "proven_tx_reqs", "proven_txs"] {
        let store = format!(
            "UPDATE {table} SET raw_tx = ?1 WHERE txid IN (?2, lower(?2), upper(?2)) AND raw_tx <> ?1"
        );
        let store = sqlx::query(sqlx::AssertSqlSafe(store)).bind(raw).bind(txid);
        written |= store.execute(&mut *conn).await?.rows_affected() > 0;
    }
    Ok(written)
}

/// THE BYTES OF A NOTED TRANSACTION ARE HELD: `raw`, which hash to `txid` (lower
/// case, as a note has it) and whose inputs are indexed. The note goes, its rows
/// that held others hold them, and so do its actions that stand with no proof
/// where they held none; what they spend is spent from here on, and what was
/// held for the payment opens. Of one that is not noted, nothing.
pub(super) async fn end_note_on(conn: &mut SqliteConnection, txid: &str, raw: &[u8]) -> Result<()> {
    let note = "DELETE FROM tx_inputs \
                WHERE source_txid = ? AND source_vout IN (0, 1, 2) AND txid = ?";
    let note = sqlx::query(note).bind(NO_SOURCE).bind(txid);
    if note.execute(&mut *conn).await?.rows_affected() == 0 {
        return Ok(());
    }
    write_over_on(conn, txid, raw).await?;
    sqlx::query(
        "UPDATE transactions SET raw_tx = ?1 WHERE txid IN (?2, upper(?2)) \
           AND raw_tx IS NULL AND proven_tx_id IS NULL AND status <> 'failed'",
    )
    .bind(raw)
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
        "SELECT (SELECT COUNT(DISTINCT unread.name) {BESIDE}) FROM outputs o WHERE o.output_id = ?"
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

/// What ends a hold, for the note of it: where a row's txid is bytes (`rows`) no
/// abort ends its payment.
fn ends_with(rows: bool) -> &'static str {
    match rows {
        false => "the bytes of each unreadable payment, or its end, as by its abortAction",
        true => "the bytes of each unreadable payment, or its end, as by its abortAction; of one named by its row, a txid that is text in that row",
    }
}

/// HOLDS each of `outputs`, just opened and still open, whose user has a
/// payment of `unread` that stands: closed until [`end_holds_on`], which the
/// request of the transaction that gave it back says (`ended`, else the coin's
/// own, that came back). Returns the outputs held.
pub(crate) async fn hold_beside_on(
    conn: &mut SqliteConnection,
    unread: &Unread,
    outputs: &[i64],
    ended: Option<i64>,
) -> Result<HashSet<i64>> {
    let rows = unread.rows.iter().map(|id| row_name(*id));
    let names: Vec<String> = unread.txids.iter().cloned().chain(rows).collect();
    if names.is_empty() || outputs.is_empty() {
        return Ok(HashSet::new());
    }
    // Held: the output, the txid whose request says so, and beside what.
    let held: Vec<(i64, Option<String>, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT o.output_id, (SELECT txid FROM transactions \
                              WHERE transaction_id = COALESCE(?3, o.transaction_id)), \
                (SELECT json_group_array(DISTINCT unread.name) {BESIDE} \
                   AND unread.transaction_id IS NOT ?3 \
                   AND unread.name IN (SELECT value FROM json_each(?2))) AS beside \
         FROM json_each(?1) asked CROSS JOIN outputs o ON o.output_id = asked.value \
         WHERE o.spendable = 1 AND beside <> '[]'"
    )))
    .bind(serde_json::to_string(outputs)?)
    .bind(serde_json::to_string(&names)?)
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
            "a payment that stands cannot be read, by its stored bytes or by its row, so it may spend these coins: they are held until it is read or ends, as by its abort"
        );
        let note = serde_json::json!({
            "what": "heldBesideUnreadable",
            "when": now.to_rfc3339(),
            "outputs": outputs,
            "unreadable": unreadable,
            "endsWith": ends_with(!unread.rows.is_empty()),
        });
        note_request_on(conn, &txid, note).await?;
    }
    Ok(held.into_iter().map(|(id, ..)| id).collect())
}
