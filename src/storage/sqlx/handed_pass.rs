//! Migration 009: the broadcast memory's `accepted` rows a store holds
//! before this line read `handed`, once a store, behind a done-marker in
//! `monitor_state` (`migrations/009_broadcast_memory_handed.sql`).

use sqlx::{Pool, Sqlite};

use crate::error::Result;

/// The statements of migration 009.
pub(crate) const MIGRATION_009_BROADCAST_MEMORY_HANDED_SQL: &str =
    include_str!("migrations/009_broadcast_memory_handed.sql");

/// Name of migration 009, as `StorageSqlx::migrate` reports it.
pub(crate) const MIGRATION_009_BROADCAST_MEMORY_HANDED_NAME: &str = "009_broadcast_memory_handed";

/// Short name of [`MIGRATION_009_BROADCAST_MEMORY_HANDED_NAME`].
#[cfg(test)]
pub(crate) const MIGRATION_009_NAME: &str = MIGRATION_009_BROADCAST_MEMORY_HANDED_NAME;

/// The done-marker's `monitor_state` key: present once the pass has run.
pub(crate) const MONITOR_STATE_KEY_HANDED_PASS: &str = "broadcast_memory_handed_pass";

/// Run migration 009 on `pool` (the writer) unless the store's marker says
/// it has run. The read of the marker comes ahead of any write, so a store
/// that has run the pass is opened with no write; otherwise the turn and
/// the marker are written in one `BEGIN IMMEDIATE` transaction. A busy
/// store answers [`Error::StoreBusy`](crate::Error::StoreBusy), as every
/// migration that must write does.
pub(crate) async fn run_handed_pass(pool: &Pool<Sqlite>) -> Result<()> {
    let name = MIGRATION_009_BROADCAST_MEMORY_HANDED_NAME;
    let marker = "SELECT EXISTS (SELECT 1 FROM monitor_state WHERE key = ?)";
    {
        let mut conn = super::storage_sqlx::acquire_writer(pool).await?;
        let done: bool = sqlx::query_scalar(marker)
            .bind(MONITOR_STATE_KEY_HANDED_PASS)
            .fetch_one(&mut *conn)
            .await
            .map_err(|e| super::broadcast_seen::migration_error(name, &e, marker))?;
        if done {
            return Ok(());
        }
    }
    let mut tx = super::storage_sqlx::begin_immediate(pool).await?;
    for statement in
        super::broadcast_seen::migration_statements(MIGRATION_009_BROADCAST_MEMORY_HANDED_SQL)
    {
        sqlx::query(sqlx::AssertSqlSafe(statement.as_str()))
            .execute(&mut *tx)
            .await
            .map_err(|e| super::broadcast_seen::migration_error(name, &e, &statement))?;
    }
    super::storage_sqlx::commit(tx).await
}

#[cfg(test)]
mod tests {
    use super::{MIGRATION_009_BROADCAST_MEMORY_HANDED_SQL, MONITOR_STATE_KEY_HANDED_PASS};
    use crate::services::BROADCAST_STATUS_HANDED;
    use crate::storage::sqlx::broadcast_seen::migration_statements;

    /// Each statement of 009 turns `accepted` into the memory's `handed`
    /// word and carries the marker's absence under the marker's key.
    #[test]
    fn every_statement_names_the_marker_and_the_handed_word() {
        let statements = migration_statements(MIGRATION_009_BROADCAST_MEMORY_HANDED_SQL);
        assert_eq!(statements.len(), 2);
        for statement in &statements {
            assert!(
                statement.contains(&format!(
                    "NOT EXISTS (SELECT 1 FROM monitor_state WHERE key = '{MONITOR_STATE_KEY_HANDED_PASS}')"
                )),
                "{statement}"
            );
        }
        assert!(statements[0].contains(&format!("SET status = '{BROADCAST_STATUS_HANDED}'")));
        assert!(statements[0].contains("WHERE status = 'accepted'"));
        assert!(statements[1].starts_with("INSERT INTO monitor_state"));
    }
}
