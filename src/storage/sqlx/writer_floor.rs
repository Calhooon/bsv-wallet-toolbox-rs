//! The writer floor: a store a newer build of this crate has migrated is
//! not written by an older one, which may still read it.
//!
//! An older build would leave the newer build's tables unfed, and nothing
//! would say so. It cannot be asked to check a stamp it was never written to
//! know, so the store itself refuses: every table carries a trigger, which
//! runs inside the older build's own statement, whether that build opens the
//! store afterwards or had it open all along.
//!
//! - THE FLOOR is the one row of the `writer_floor` table: the lowest
//!   generation that may write. A later migration that must shut older
//!   writers out raises that one row. `destroy()` leaves the table, which
//!   the triggers of the tables it leaves read.
//! - THE GENERATION of a build is [`WRITER_GENERATION`], declared on each of
//!   its connections with `PRAGMA analysis_limit`: a setting of the
//!   connection that SQL can read, 0 where nothing sets it, that bounds
//!   `ANALYZE` alone, which this crate never runs.
//! - WHO IS REFUSED: a connection below the floor that sets
//!   `synchronous = NORMAL`, as every released version of this crate does.
//!   Any other connection (the `sqlite3` shell, an operator's script) is no
//!   older build and writes as before, unless it turns `trusted_schema`
//!   off: SQLite then runs no trigger that reads a setting, and fails the
//!   write.
//!
//! What a trigger cannot stop is `DROP TABLE`: an older build's `destroy()`
//! still deletes the store.

use sqlx::{Pool, Sqlite, SqliteConnection};

use crate::error::{Error, Result};

use super::broadcast_seen::migration_error;
use super::recovery_records::{MIGRATION_010_RECOVERY_RECORDS_NAME, RECOVERY_TABLES};

/// The generation of this build as a writer: the number of the newest
/// migration that shut older writers out.
pub(crate) const WRITER_GENERATION: i64 = 10;

/// The setting a connection declares its generation with.
pub(crate) const WRITER_GENERATION_PRAGMA: &str = "analysis_limit";

/// What an older build is told. SQLite takes it as a literal: no quote.
pub(crate) const UPGRADE_TO_WRITE: &str =
    "this wallet store was upgraded by a newer bsv-wallet-toolbox-rs: \
     upgrade this program to write to it (it can still read it)";

/// Every table of migrations 001 to 005. 010's own are [`RECOVERY_TABLES`]
/// and `writer_floor`.
const TABLES_BEFORE_010: [&str; 21] = [
    "proven_txs",
    "proven_tx_reqs",
    "users",
    "certificates",
    "certificate_fields",
    "output_baskets",
    "transactions",
    "commissions",
    "outputs",
    "output_tags",
    "output_tags_map",
    "tx_labels",
    "tx_labels_map",
    "monitor_events",
    "settings",
    "sync_states",
    "broadcast_seen",
    "broadcast_prefs",
    "locked_input_checks",
    "monitor_state",
    "proof_root_checks",
];

/// The start of every trigger's name.
const TRIGGER_PREFIX: &str = "writer_floor_";

/// Each trigger's name and statement: one a table and a kind of write.
fn triggers() -> Vec<(String, String)> {
    TABLES_BEFORE_010
        .iter()
        .chain(&RECOVERY_TABLES)
        .chain(&["writer_floor"])
        .flat_map(|table| ["INSERT", "UPDATE", "DELETE"].map(|write| (table, write)))
        .map(|(table, write)| {
            let name = format!("{TRIGGER_PREFIX}{table}_{}", write.to_ascii_lowercase());
            let sql = format!(
                "CREATE TRIGGER IF NOT EXISTS {name} BEFORE {write} ON {table} \
                 WHEN (SELECT {WRITER_GENERATION_PRAGMA} FROM pragma_{WRITER_GENERATION_PRAGMA}) \
                    < (SELECT generation FROM writer_floor WHERE id = 1) \
                  AND (SELECT synchronous FROM pragma_synchronous) = 1 \
                 BEGIN SELECT RAISE(ABORT, '{UPGRADE_TO_WRITE}'); END"
            );
            (name, sql)
        })
        .collect()
}

/// The store's floor: `None` where it has none.
async fn floor_on(conn: &mut SqliteConnection) -> Result<Option<i64>> {
    let has_floor: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'writer_floor')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !has_floor {
        return Ok(None);
    }
    Ok(
        sqlx::query_scalar("SELECT generation FROM writer_floor WHERE id = 1")
            .fetch_optional(&mut *conn)
            .await?,
    )
}

/// Whether the store behind `pool` takes no write of this build: a later
/// one has raised its floor past [`WRITER_GENERATION`].
pub(crate) async fn is_above_this_build(pool: &Pool<Sqlite>) -> Result<bool> {
    let mut conn = pool.acquire().await?;
    Ok(floor_on(&mut conn)
        .await?
        .is_some_and(|floor| floor > WRITER_GENERATION))
}

/// The refusal of a write to such a store, in the words its triggers use.
pub(crate) fn refusal() -> Error {
    Error::InvalidOperation(UPGRADE_TO_WRITE.to_string())
}

/// Whether the floor, every trigger and every table of 010 are there: one
/// read, no write.
pub(crate) async fn is_in_place(conn: &mut SqliteConnection) -> Result<bool> {
    if floor_on(conn).await?.is_none() {
        return Ok(false);
    }
    let held: std::collections::HashSet<String> =
        sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type IN ('table', 'trigger')")
            .fetch_all(&mut *conn)
            .await?
            .into_iter()
            .collect();
    Ok(RECOVERY_TABLES.iter().all(|table| held.contains(*table))
        && triggers().iter().all(|(name, _)| held.contains(name)))
}

/// Make the triggers and write the floor, inside 010's write. A floor that
/// is there is kept.
pub(crate) async fn put_in_place(conn: &mut SqliteConnection) -> Result<()> {
    let name = MIGRATION_010_RECOVERY_RECORDS_NAME;
    let floor =
        "INSERT INTO writer_floor (id, generation) VALUES (1, ?) ON CONFLICT(id) DO NOTHING";
    sqlx::query(floor)
        .bind(WRITER_GENERATION)
        .execute(&mut *conn)
        .await
        .map_err(|e| migration_error(name, &e, floor))?;
    for (_, sql) in triggers() {
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .execute(&mut *conn)
            .await
            .map_err(|e| migration_error(name, &e, &sql))?;
    }
    Ok(())
}
