//! The store's migration list and how each entry is applied.

use sqlx::{Pool, Sqlite};

use crate::error::Result;

/// Every schema migration, in order. Each schema statement is `IF NOT
/// EXISTS`, 006's one data statement finds nothing to move a second time,
/// and 009 runs once a store behind its marker (`handed_pass`), so the
/// whole list is idempotent on a database at any earlier schema.
///
/// The store keeps no record of a migration's name or number: whether one
/// has run is read from what it leaves (the table or index is there, no row
/// is left to move, 009's marker is present). So a store on which the
/// stable line ran `007_transactions_updated_at`, which this list does not
/// hold, opens as any other: its index stays, nothing here reads its
/// absence or presence, and 006 and 009 run on it.
pub(crate) const MIGRATIONS: &[(&str, &str)] = &[
    ("001_initial", include_str!("migrations/001_initial.sql")),
    (
        super::broadcast_seen::MIGRATION_002_BROADCAST_SEEN_NAME,
        super::broadcast_seen::MIGRATION_002_BROADCAST_SEEN_SQL,
    ),
    (
        super::locked_inputs::MIGRATION_003_LOCKED_INPUT_CHECKS_NAME,
        super::locked_inputs::MIGRATION_003_LOCKED_INPUT_CHECKS_SQL,
    ),
    (
        super::monitor_state::MIGRATION_004_MONITOR_STATE_NAME,
        super::monitor_state::MIGRATION_004_MONITOR_STATE_SQL,
    ),
    (
        super::proof_root_checks::MIGRATION_005_PROOF_ROOT_CHECKS_NAME,
        super::proof_root_checks::MIGRATION_005_PROOF_ROOT_CHECKS_SQL,
    ),
    (
        super::held_receipts::MIGRATION_006_HELD_RECEIPTS_NAME,
        super::held_receipts::MIGRATION_006_HELD_RECEIPTS_SQL,
    ),
    (
        super::handed_pass::MIGRATION_009_BROADCAST_MEMORY_HANDED_NAME,
        super::handed_pass::MIGRATION_009_BROADCAST_MEMORY_HANDED_SQL,
    ),
];

/// Apply one entry of [`MIGRATIONS`]: 009 as one write behind the read of
/// its marker (`handed_pass`), every other statement by statement behind
/// its own guard (`broadcast_seen::apply_migration_sql`).
pub(crate) async fn apply(pool: &Pool<Sqlite>, name: &str, sql: &str) -> Result<()> {
    if name == super::handed_pass::MIGRATION_009_BROADCAST_MEMORY_HANDED_NAME {
        super::handed_pass::run_handed_pass(pool).await
    } else {
        super::broadcast_seen::apply_migration_sql(pool, name, sql).await
    }
}
