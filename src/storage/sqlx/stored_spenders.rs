//! The index of migration 007 on `transactions(updated_at)`.

use crate::error::Result;

/// The migration of that index, by the stable line's name.
pub(crate) const MIGRATION_007_TRANSACTIONS_UPDATED_AT_NAME: &str = "007_transactions_updated_at";
/// Its one statement: an index, `IF NOT EXISTS`.
pub(crate) const MIGRATION_007_TRANSACTIONS_UPDATED_AT_SQL: &str =
    include_str!("migrations/007_transactions_updated_at.sql");

/// Makes the index of migration 007 where the store has none.
pub(crate) async fn ensure_updated_at_index(pool: &sqlx::SqlitePool) -> Result<()> {
    super::broadcast_seen::apply_migration_sql(
        pool,
        MIGRATION_007_TRANSACTIONS_UPDATED_AT_NAME,
        MIGRATION_007_TRANSACTIONS_UPDATED_AT_SQL,
    )
    .await
}
