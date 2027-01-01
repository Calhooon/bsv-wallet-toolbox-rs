//! Migration 010: the records a wallet needs to get going again by itself
//! (`migrations/010_recovery_records.sql` says what each means), and the
//! feeding of the two this version writes: what a transaction spends
//! (`tx_inputs`), in the write that stores its bytes, and that its bytes were
//! given to a broadcaster (`action_records.posted`), in the last write ahead
//! of the post. `spends.rs` reads `tx_inputs`, and writes and reads the coins an
//! action not signed names in `action_relations`; no rule reads the others,
//! whose reads are `recovery_reads.rs`.
//!
//! ONLY WHAT STAYS TRUE WHATEVER ELSE WRITES THE STORE is written. That bytes
//! did not leave is not: an earlier version posts and hands them out and
//! leaves no trace, and a call that only reads cannot record that it did.

use sqlx::{Pool, Sqlite, SqliteConnection};

use crate::error::Result;

use super::broadcast_seen::{migration_error, migration_statements};

/// The schema statements of migration 010.
pub(crate) const MIGRATION_010_RECOVERY_RECORDS_SQL: &str =
    include_str!("migrations/010_recovery_records.sql");

/// Name of migration 010, as `StorageSqlx::migrate` reports it.
pub(crate) const MIGRATION_010_RECOVERY_RECORDS_NAME: &str = "010_recovery_records";

/// The tables migration 010 makes, the floor's last.
pub(crate) const RECOVERY_TABLES: [&str; 6] = [
    "tx_inputs",
    "spenders",
    "action_relations",
    "output_marks",
    "action_records",
    "writer_floor",
];

/// Run migration 010 on `pool` (the writer) unless the store holds it. The
/// floor is read ahead of any write, so a store that has it is opened with no
/// write; otherwise the tables, the indexes and the floor are written in one
/// `BEGIN IMMEDIATE` transaction, so a floor says all of them are there.
pub(crate) async fn run(pool: &Pool<Sqlite>) -> Result<()> {
    let name = MIGRATION_010_RECOVERY_RECORDS_NAME;
    {
        let mut conn = super::storage_sqlx::acquire_writer(pool).await?;
        let floor = super::writer_floor::floor_on(&mut conn).await?;
        if floor.is_some_and(|floor| floor >= super::writer_floor::WRITER_GENERATION) {
            return Ok(());
        }
    }
    let mut tx = super::storage_sqlx::begin_immediate(pool).await?;
    for statement in migration_statements(MIGRATION_010_RECOVERY_RECORDS_SQL) {
        sqlx::query(sqlx::AssertSqlSafe(statement.as_str()))
            .execute(&mut *tx)
            .await
            .map_err(|e| migration_error(name, &e, &statement))?;
    }
    super::writer_floor::stamp_on(&mut tx).await?;
    super::storage_sqlx::commit(tx).await
}

/// Inputs one statement of [`write_inputs_on`] writes.
const INPUTS_A_STATEMENT: usize = 200;

/// A row of `tx_inputs`: the coin, the spender's txid in lower case, and the
/// input's place in its bytes.
pub(crate) type InputRow = (String, u32, String, i64);

/// What `txid` (lower case) spends, a coinbase nothing, and whether it is a
/// confiscation transaction, read from `raw_tx`: `None` where the bytes are
/// not that transaction's, or where an input names no source, since the rest
/// would read as the whole.
pub(crate) fn input_rows(txid: &str, raw_tx: &[u8]) -> Option<Read> {
    let tx = super::abort_recovery::transaction_of(txid, raw_tx)?;
    if !super::competitor_proof::names_every_source(&tx) {
        return None;
    }
    let inputs = super::competitor_proof::inputs_of(&tx);
    let rows = inputs.into_iter().zip(0..);
    Some(Read {
        inputs: rows
            .map(|((source, vout), vin)| (source, vout, txid.to_string(), vin))
            .collect(),
        confiscation: crate::confiscation::is_one(&tx),
    })
}

/// What a door keeps of the bytes it stores.
pub(crate) struct Read {
    pub(crate) inputs: Vec<InputRow>,
    pub(crate) confiscation: bool,
}

/// Writes `rows`. One somebody's word made (no `vin`) gets its place.
pub(crate) async fn write_inputs_on(conn: &mut SqliteConnection, rows: &[InputRow]) -> Result<()> {
    for rows in rows.chunks(INPUTS_A_STATEMENT) {
        let mut insert = sqlx::QueryBuilder::<Sqlite>::new(
            "INSERT INTO tx_inputs (source_txid, source_vout, txid, vin) ",
        );
        insert.push_values(rows, |mut row, (source, vout, txid, vin)| {
            row.push_bind(source)
                .push_bind(i64::from(*vout))
                .push_bind(txid)
                .push_bind(vin);
        });
        insert.push(
            " ON CONFLICT(source_txid, source_vout, txid) DO UPDATE SET vin = excluded.vin \
             WHERE vin IS NULL",
        );
        insert.build().execute(&mut *conn).await?;
    }
    Ok(())
}

/// Record what `txid` spends, read from `raw_tx`; that they could not be
/// read, where the bytes are not that transaction's (`unread_bytes`); and that
/// it is a confiscation transaction, where it is one.
///
/// WHOLE OR NOT AT ALL. It is called in the write that stores the bytes, and
/// its error ends that write: a part of the inputs is never committed, and nor
/// are bytes whose inputs could not be.
///
/// Bytes that are the transaction's END ITS NOTE here, on every road that stores
/// them (`unread_bytes::end_note_on`): called once their row is written. A
/// sync's rows, which end theirs together, call [`index_inputs_on`].
pub(crate) async fn record_inputs_on(
    conn: &mut SqliteConnection,
    txid: &str,
    raw_tx: &[u8],
) -> Result<()> {
    if index_inputs_on(conn, txid, raw_tx).await? {
        super::unread_bytes::end_note_on(conn, &txid.to_ascii_lowercase(), raw_tx).await?;
    }
    Ok(())
}

/// [`record_inputs_on`] but for the end of a note: whether the bytes are the
/// transaction's.
pub(super) async fn index_inputs_on(
    conn: &mut SqliteConnection,
    txid: &str,
    raw_tx: &[u8],
) -> Result<bool> {
    if raw_tx.is_empty() || txid.is_empty() {
        return Ok(false);
    }
    let txid = txid.to_ascii_lowercase();
    match input_rows(&txid, raw_tx) {
        Some(read) => {
            if read.confiscation {
                super::held_receipts::note_confiscation_on(conn, &txid).await?;
            }
            write_inputs_on(conn, &read.inputs).await?;
            Ok(true)
        }
        None => {
            super::unread_bytes::note_on(conn, &txid).await?;
            Ok(false)
        }
    }
}

/// Record that the bytes of transactions a BEEF carries whole are about to
/// be given to a broadcaster: on each of `rows`, the wallet's rows of them
/// by their id with the txid in lower case, in a write that commits before
/// the post. A cut between the two leaves a "yes" whose post did not happen.
///
/// A path that posts does not call this: it calls
/// `StorageSqlx::start_post_on`, the one start of a post, which reads which
/// rows are not on record yet (`post_record::standings_on`), refuses the
/// post or extends its guard, writes this in the same write, then marks the
/// post open (`post_record.rs`, #945).
pub(super) async fn record_posted_on(
    conn: &mut SqliteConnection,
    rows: &[(i64, String)],
) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO action_records (transaction_id, txid, posted) \
         SELECT value ->> 0, value ->> 1, 1 FROM json_each(?) WHERE true \
         ON CONFLICT(transaction_id) DO UPDATE SET txid = excluded.txid, posted = 1",
    )
    .bind(serde_json::to_string(rows)?)
    .execute(conn)
    .await?;
    Ok(())
}

/// The checked proof of `txid` is about to be taken away, or changed for one
/// not checked: the "yes" it gave is written on the wallet's rows, in the same
/// write and ahead of it. Nothing where the proof held is not a checked one.
pub(crate) async fn record_posted_of_proof_on(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<()> {
    let proven = super::held_receipts::checked_proof_condition("lower(t.txid)");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO action_records (transaction_id, txid, posted) \
         SELECT t.transaction_id, lower(t.txid), 1 FROM transactions t \
         WHERE t.txid IN (?1, upper(?1)) AND {proven} \
         ON CONFLICT(transaction_id) DO UPDATE SET txid = excluded.txid, posted = 1 \
         WHERE posted IS NOT 1 OR txid IS NOT excluded.txid"
    )))
    .bind(txid.to_ascii_lowercase())
    .execute(conn)
    .await?;
    Ok(())
}

/// The signed bytes of `txid`, the user's own `noSend` payment, are about to
/// be given to its caller, in a write that commits before they are. Evidence
/// for a person, read by no rule: a hand-over is no take, and only a service's
/// take, a node's word or a proof says that the network has a payment.
pub(crate) async fn record_returned_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    txid: &str,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO action_records (transaction_id, txid, bytes_returned) \
         SELECT transaction_id, lower(txid), 1 FROM transactions \
         WHERE txid = ? AND +user_id = ? AND is_outgoing = 1 \
         ON CONFLICT(transaction_id) DO UPDATE SET txid = excluded.txid, bytes_returned = 1",
    )
    .bind(txid)
    .bind(user_id)
    .execute(conn)
    .await?;
    Ok(())
}

/// The transactions `beef` carries the bytes of.
pub(crate) fn carried_whole(beef: &bsv_rs::transaction::Beef) -> Vec<String> {
    beef.txs()
        .iter()
        .filter(|tx| !tx.is_txid_only())
        .map(|tx| tx.txid().to_string())
        .collect()
}
