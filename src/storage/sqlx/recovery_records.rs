//! Migration 010: the tables a wallet needs to get going again by itself
//! (`migrations/010_recovery_records.sql`), and the writer floor
//! (`writer_floor`), in one write. This version neither reads nor writes
//! the tables.

use sqlx::{Pool, Sqlite};

use crate::error::Result;

use super::broadcast_seen::{migration_error, migration_statements};

/// The schema statements of migration 010.
pub(crate) const MIGRATION_010_RECOVERY_RECORDS_SQL: &str =
    include_str!("migrations/010_recovery_records.sql");

/// Name of migration 010, as `StorageSqlx::migrate` reports it.
pub(crate) const MIGRATION_010_RECOVERY_RECORDS_NAME: &str = "010_recovery_records";

/// The tables migration 010 makes.
pub(crate) const RECOVERY_TABLES: [&str; 5] = [
    "tx_inputs",
    "spenders",
    "action_relations",
    "output_marks",
    "action_records",
];

/// Run migration 010 on `pool` (the writer) unless the store holds it
/// whole. What it holds is read ahead of any write, so a store that has it
/// is opened with no write; otherwise the tables, the triggers and the
/// floor are written in one `BEGIN IMMEDIATE` transaction.
pub(crate) async fn run(pool: &Pool<Sqlite>) -> Result<()> {
    let name = MIGRATION_010_RECOVERY_RECORDS_NAME;
    {
        let mut conn = super::storage_sqlx::acquire_writer(pool).await?;
        if super::writer_floor::is_in_place(&mut conn).await? {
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
    super::writer_floor::put_in_place(&mut tx).await?;
    super::storage_sqlx::commit(tx).await
}
