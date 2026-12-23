//! Migration 010: the records a wallet needs to get going again by itself
//! (`migrations/010_recovery_records.sql` says what each means), and the
//! feeding of the two this version writes: what a transaction spends
//! (`tx_inputs`), in the write that stores its bytes, and that its bytes were
//! given to a broadcaster (`action_records.posted`), in the last write ahead
//! of the post. No rule of this version reads them; the reads are
//! `recovery_reads.rs`.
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

/// Inputs one statement of [`record_inputs_on`] writes.
const INPUTS_A_STATEMENT: usize = 200;

/// Record what `txid` spends, read from `raw_tx`; nothing where the bytes are
/// not that transaction's. A row somebody's word made (no `vin`) gets its place.
///
/// WHOLE OR NOT AT ALL. It is called in the write that stores the bytes, and
/// its error ends that write: a part of the inputs is never committed, and nor
/// are bytes whose inputs could not be.
pub(crate) async fn record_inputs_on(
    conn: &mut SqliteConnection,
    txid: &str,
    raw_tx: &[u8],
) -> Result<()> {
    let Some(tx) = super::abort_recovery::transaction_of(txid, raw_tx) else {
        return Ok(());
    };
    let txid = txid.to_ascii_lowercase();
    let inputs = super::competitor_proof::inputs_of(&tx);
    // An input that names no source is none this can record, and the rest
    // would read as the whole.
    if inputs.len() != tx.inputs().len() {
        return Ok(());
    }
    for (chunk, rows) in inputs.chunks(INPUTS_A_STATEMENT).enumerate() {
        let mut insert = sqlx::QueryBuilder::<Sqlite>::new(
            "INSERT INTO tx_inputs (source_txid, source_vout, txid, vin) ",
        );
        insert.push_values(rows.iter().enumerate(), |mut row, (at, (source, vout))| {
            row.push_bind(source)
                .push_bind(i64::from(*vout))
                .push_bind(&txid)
                .push_bind((chunk * INPUTS_A_STATEMENT + at) as i64);
        });
        insert.push(
            " ON CONFLICT(source_txid, source_vout, txid) DO UPDATE SET vin = excluded.vin \
             WHERE vin IS NULL",
        );
        insert.build().execute(&mut *conn).await?;
    }
    Ok(())
}

/// Record that the bytes of `txids`, the transactions a BEEF carries whole,
/// are about to be given to a broadcaster: on every row the wallet has of
/// each, in a write that commits before the post. A cut between the two
/// leaves a "yes" whose post did not happen. A txid the wallet has no row of
/// is left out, and so is one the store holds a checked proof of: the proof
/// says it (`recovery_reads::action_fact`).
pub(crate) async fn record_posted_on(conn: &mut SqliteConnection, txids: &[String]) -> Result<()> {
    write_posted_on(conn, txids, "NOT").await
}

/// The checked proof of `txid` is about to be taken away, or changed for one
/// not checked: the "yes" it gave is written on the wallet's rows, in the same
/// write and ahead of it. Nothing where the proof held is not a checked one.
pub(crate) async fn record_posted_of_proof_on(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<()> {
    write_posted_on(conn, &[txid.to_ascii_lowercase()], "").await
}

/// The SQL condition "the store holds a checked proof of the action `t`",
/// a row of `transactions`, whichever case either row spells the txid in.
pub(crate) fn proof_of_the_action() -> String {
    let of = super::held_receipts::checked_proof_condition;
    format!("({} OR {})", of("lower(t.txid)"), of("upper(t.txid)"))
}

/// The rows the store holds of `txids` in upper case are put in lower case,
/// ahead of a write that stores rows of theirs: a store took a peer's txid as
/// it was spelt, and a row stored in lower case beside those would be read as
/// another transaction's. `updated_at` stands: nothing of the row changed. A
/// row whose lower-case twin is held already stays as it is, and a proof's
/// root check stays with it.
pub(crate) async fn lower_case_rows_of(
    conn: &mut SqliteConnection,
    txids: &[String],
) -> Result<()> {
    // A txid with no letter has one spelling.
    let upper: Vec<String> = txids
        .iter()
        .filter(|txid| txid.bytes().any(|b| b.is_ascii_alphabetic()))
        .map(|txid| txid.to_ascii_uppercase())
        .collect();
    if upper.is_empty() {
        return Ok(());
    }
    let upper = serde_json::to_string(&upper)?;
    for statement in [
        // An output is found by its action's row: its txid has no index.
        "UPDATE outputs SET txid = lower(txid) WHERE txid IN (SELECT value FROM json_each(?1)) \
         AND transaction_id IN (SELECT t.transaction_id FROM json_each(?1) named \
             CROSS JOIN transactions t ON t.txid IN (named.value, lower(named.value)))",
        "UPDATE transactions SET txid = lower(txid) WHERE txid IN (SELECT value FROM json_each(?1))",
        "UPDATE OR IGNORE proven_tx_reqs SET txid = lower(txid) \
         WHERE txid IN (SELECT value FROM json_each(?1))",
        "UPDATE OR IGNORE proven_txs SET txid = lower(txid) \
         WHERE txid IN (SELECT value FROM json_each(?1))",
        "UPDATE OR IGNORE proof_root_checks SET txid = lower(txid) \
         WHERE txid IN (SELECT value FROM json_each(?1)) \
         AND txid NOT IN (SELECT p.txid FROM proven_txs p WHERE p.txid = proof_root_checks.txid)",
        "UPDATE OR IGNORE broadcast_seen SET txid = lower(txid) \
         WHERE txid IN (SELECT value FROM json_each(?1))",
    ] {
        sqlx::query(statement)
            .bind(&upper)
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

/// Write `posted` on the rows of `txids` that have a checked proof, or
/// (`negated`, a `NOT`) that have none.
async fn write_posted_on(
    conn: &mut SqliteConnection,
    txids: &[String],
    negated: &str,
) -> Result<()> {
    if txids.is_empty() {
        return Ok(());
    }
    let proven = proof_of_the_action();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO action_records (transaction_id, txid, posted) \
         SELECT t.transaction_id, lower(t.txid), 1 FROM json_each(?) carried \
         CROSS JOIN transactions t ON t.txid IN (carried.value, upper(carried.value)) \
         WHERE {negated} {proven} \
         ON CONFLICT(transaction_id) DO UPDATE SET txid = excluded.txid, posted = 1 \
         WHERE posted IS NOT 1 OR txid IS NOT excluded.txid"
    )))
    .bind(serde_json::to_string(txids)?)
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
