//! Migration 010: the records a wallet needs to get going again by itself
//! (`migrations/010_recovery_records.sql` says what each means), and the
//! feeding of the three this version writes, each in the write of the row it
//! is about: what a transaction spends (`tx_inputs`), and of an action whether
//! its signed bytes were posted and whether they were given to a caller
//! (`action_records`). No rule of this version reads them; the reads, each
//! of three answers, are `recovery_reads.rs`.
//!
//! An action's "no" is written where its row is made, before it has bytes, and
//! turned to "yes" in the last write ahead of the bytes leaving: a cut between
//! the two leaves a "yes" that did not happen, never a "no" that did.

use sqlx::{Pool, Sqlite, SqliteConnection};

use crate::error::Result;

use super::broadcast_seen::{migration_error, migration_statements};
use super::storage_sqlx::StorageSqlx;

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

/// Where an action's signed bytes are going in this write.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Leaving {
    /// To a broadcaster, once the write commits.
    pub posted: bool,
    /// To the caller of a door.
    pub returned: bool,
}

impl Leaving {
    pub(crate) const POSTED: Self = Self {
        posted: true,
        returned: false,
    };
    pub(crate) const RETURNED: Self = Self {
        posted: false,
        returned: true,
    };
}

/// Inputs one statement of [`record_inputs_on`] writes.
const INPUTS_A_STATEMENT: usize = 200;

/// Record what `txid` spends, read from `raw_tx`; nothing where the bytes are
/// not that transaction's. A row somebody's word made (no `vin`) gets its place.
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

/// The record of the action `transaction_id`, in the write that makes its row:
/// it has no bytes yet, so none were posted and none returned. A record left
/// under a row id used before spoke of another action.
pub(crate) async fn record_created_on(
    conn: &mut SqliteConnection,
    transaction_id: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT OR REPLACE INTO action_records (transaction_id, posted, bytes_returned) \
         VALUES (?, 0, 0)",
    )
    .bind(transaction_id)
    .execute(conn)
    .await?;
    Ok(())
}

/// The records of the action `transaction_id` in the write that stores its
/// signed bytes: what it spends, and the txid its record speaks for. An action
/// with no record (an earlier version made it, or it was received) gets one
/// that says nothing of its bytes, never a "no".
pub(crate) async fn record_signed_on(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    txid: &str,
    raw_tx: &[u8],
) -> Result<()> {
    record_inputs_on(&mut *conn, txid, raw_tx).await?;
    sqlx::query(
        "INSERT INTO action_records (transaction_id, txid) VALUES (?, lower(?)) \
         ON CONFLICT(transaction_id) DO UPDATE SET txid = excluded.txid, \
             updated_at = CURRENT_TIMESTAMP",
    )
    .bind(transaction_id)
    .bind(txid)
    .execute(conn)
    .await?;
    Ok(())
}

/// The request of `txid` is about to be written again by a door that does not
/// post it: a "no" another version's write has already unsettled (see
/// `request_at`) is unwritten, so [`stamp_request_on`] does not settle it anew.
pub(crate) async fn unsettled_no_on(conn: &mut SqliteConnection, txid: &str) -> Result<()> {
    sqlx::query(
        "UPDATE action_records SET posted = NULLIF(posted, 0), \
             bytes_returned = NULLIF(bytes_returned, 0), updated_at = CURRENT_TIMESTAMP \
         WHERE transaction_id IN (SELECT transaction_id FROM transactions WHERE txid = ?1) \
           AND request_at IS NOT (SELECT updated_at FROM proven_tx_reqs WHERE txid = ?1)",
    )
    .bind(txid)
    .execute(conn)
    .await?;
    Ok(())
}

/// The request of `txid` was written in this write: its records stand beside
/// it as it is now.
pub(crate) async fn stamp_request_on(conn: &mut SqliteConnection, txid: &str) -> Result<()> {
    sqlx::query(
        "UPDATE action_records SET request_at = \
             (SELECT updated_at FROM proven_tx_reqs WHERE txid = ?1) \
         WHERE transaction_id IN (SELECT transaction_id FROM transactions WHERE txid = ?1)",
    )
    .bind(txid)
    .execute(conn)
    .await?;
    Ok(())
}

/// Record that the signed bytes of `txids` leave, on every row of each, and
/// the bytes of each unproven ancestor with them: a bundle carries both.
pub(crate) async fn record_leaving_on(
    conn: &mut SqliteConnection,
    txids: &[String],
    leaving: Leaving,
) -> Result<()> {
    let mut sources = Vec::new();
    for txid in txids {
        if leaves_on(&mut *conn, txid, true, leaving).await? {
            sources.extend(stored_sources_on(&mut *conn, txid).await?);
        }
    }
    record_ancestors_leaving_on(conn, sources, leaving).await
}

/// [`record_leaving_on`] for `ancestors` and theirs. The climb ends at a
/// completed transaction, whose proof a bundle carries in place of its
/// ancestors, and at one this write did not change: its ancestors left when it
/// did.
pub(crate) async fn record_ancestors_leaving_on(
    conn: &mut SqliteConnection,
    mut ancestors: Vec<String>,
    leaving: Leaving,
) -> Result<()> {
    if leaving == Leaving::default() {
        return Ok(());
    }
    while let Some(txid) = ancestors.pop() {
        if leaves_on(&mut *conn, &txid, false, leaving).await? {
            ancestors.extend(stored_sources_on(&mut *conn, &txid).await?);
        }
    }
    Ok(())
}

/// Write the leaving on every row of `txid` (`completed` ones too with
/// `any_status`). Answers whether a record changed.
async fn leaves_on(
    conn: &mut SqliteConnection,
    txid: &str,
    any_status: bool,
    leaving: Leaving,
) -> Result<bool> {
    let changed = sqlx::query(
        "INSERT INTO action_records (transaction_id, txid, posted, bytes_returned) \
         SELECT transaction_id, lower(txid), ?2, ?3 FROM transactions \
         WHERE txid = ?1 AND (?4 OR status <> 'completed') \
         ON CONFLICT(transaction_id) DO UPDATE SET \
             posted = COALESCE(excluded.posted, posted), \
             bytes_returned = COALESCE(excluded.bytes_returned, bytes_returned), \
             updated_at = CURRENT_TIMESTAMP \
         WHERE (excluded.posted = 1 AND posted IS NOT 1) \
            OR (excluded.bytes_returned = 1 AND bytes_returned IS NOT 1)",
    )
    .bind(txid)
    .bind(leaving.posted.then_some(1))
    .bind(leaving.returned.then_some(1))
    .bind(any_status)
    .execute(conn)
    .await?;
    Ok(changed.rows_affected() > 0)
}

/// The txids the stored transaction `txid` spends from, by its bytes.
async fn stored_sources_on(conn: &mut SqliteConnection, txid: &str) -> Result<Vec<String>> {
    Ok(super::abort_recovery::held_transaction_on(conn, txid)
        .await?
        .map(|tx| {
            super::competitor_proof::inputs_of(&tx)
                .into_iter()
                .map(|(source, _)| source)
                .collect()
        })
        .unwrap_or_default())
}

/// Another store's newer row was written over the action's: what was done
/// with its bytes there is not known here, so a "no" is unwritten.
pub(crate) async fn forget_no_on(conn: &mut SqliteConnection, transaction_id: i64) -> Result<()> {
    sqlx::query(
        "UPDATE action_records SET posted = NULLIF(posted, 0), \
             bytes_returned = NULLIF(bytes_returned, 0), updated_at = CURRENT_TIMESTAMP \
         WHERE transaction_id = ?",
    )
    .bind(transaction_id)
    .execute(conn)
    .await?;
    Ok(())
}

impl StorageSqlx {
    /// A door that only reads is about to answer with the signed bytes of
    /// `txids`: recorded first. The write lock is taken only where a "no"
    /// stands to be turned; then a store that cannot be written answers as
    /// any refused write does, and the bytes do not leave unrecorded. A store
    /// above this build is read and not written, so there they do.
    pub(super) async fn record_returned(&self, txids: &[String]) -> Result<()> {
        if txids.is_empty() {
            return Ok(());
        }
        let turns_a_no: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM transactions t \
             JOIN action_records r ON r.transaction_id = t.transaction_id \
             WHERE t.txid IN (SELECT value FROM json_each(?)) AND r.bytes_returned = 0)",
        )
        .bind(serde_json::to_string(txids)?)
        .fetch_one(self.pool())
        .await?;
        if !turns_a_no || super::writer_floor::is_above_this_build(self.pool()).await? {
            return Ok(());
        }
        let mut tx = self.write_tx().await?;
        record_leaving_on(&mut tx, txids, Leaving::RETURNED).await?;
        super::storage_sqlx::commit(tx).await
    }
}

/// The transactions `beef` carries the bytes of.
pub(crate) fn carried_whole(beef: &bsv_rs::transaction::Beef) -> Vec<String> {
    beef.txs()
        .iter()
        .filter(|tx| !tx.is_txid_only())
        .map(|tx| tx.txid().to_string())
        .collect()
}
