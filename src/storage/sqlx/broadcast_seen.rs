//! Persisted broadcast acceptance memory: the `broadcast_seen` and
//! `broadcast_prefs` tables (migration `002_broadcast_seen`).
//!
//! See [`crate::services::broadcast_memory`] for what the memory is for, the
//! status ladder and how `Services::post_beef` uses it.

use std::sync::Arc;

use std::collections::HashSet;

use async_trait::async_trait;
use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use sqlx::{Pool, Row, Sqlite, SqliteConnection};
use tokio::sync::OnceCell;

use crate::error::{Error, Result};
use crate::services::broadcast_memory::{
    ladder_step, BroadcastMemory, BroadcastSeenRecord, BroadcastStatus, LadderStep,
    BROADCAST_PROVIDER_CHAIN, BROADCAST_PROVIDER_NETWORK, BROADCAST_STATUS_HANDED,
    BROADCAST_STATUS_REJECTED,
};

use super::storage_sqlx::StorageSqlx;

/// Migration `002_broadcast_seen` (additive, idempotent).
pub const MIGRATION_002_BROADCAST_SEEN_SQL: &str =
    include_str!("migrations/002_broadcast_seen.sql");

/// Name of migration 002, as `StorageSqlx::migrate` reports it.
pub const MIGRATION_002_BROADCAST_SEEN_NAME: &str = "002_broadcast_seen";

/// SQLite's default host-parameter cap is 32766 (999 before 3.32); `IN`
/// lists are chunked well under either.
const IN_CHUNK: usize = 500;

/// Parse a timestamp the way this database writes them: SQLite's
/// `CURRENT_TIMESTAMP` (`YYYY-MM-DD HH:MM:SS`, UTC), the same with
/// fractional seconds, or the RFC 3339 form sqlx binds a `DateTime<Utc>`
/// as. An unparseable value reads as the UNIX epoch: stale, never fresh.
pub(crate) fn parse_db_timestamp(text: &str) -> DateTime<Utc> {
    let text = text.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(text) {
        return dt.with_timezone(&Utc);
    }
    for format in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
    ] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(text, format) {
            return Utc.from_utc_datetime(&naive);
        }
    }
    Utc.timestamp_opt(0, 0).single().unwrap_or_default()
}

/// Run one migration file on `pool`, a writer pool. Shared by
/// `StorageSqlx::run_migrations`, the open path (`make_available`) and the
/// lazy schema check of [`SqlxBroadcastMemory`].
///
/// Opening a store that needs nothing writes nothing: what the file would
/// make or change is read first ([`is_needed_on`]). Where anything is needed
/// the file's statements are one write, begun where every write begins
/// (`begin_immediate`), so all of them are there or none is; a schema
/// statement is `IF NOT EXISTS`, a data statement changes only the rows it
/// names. A busy answer (the writer not acquired, SQLite's busy past the
/// ceiling) is the store's busy answer, [`Error::StoreBusy`]; any other
/// failure is [`Error::MigrationError`] naming the migration.
pub(crate) async fn apply_migration_sql(pool: &Pool<Sqlite>, name: &str, sql: &str) -> Result<()> {
    let statements = migration_statements(sql);
    {
        let mut conn = super::storage_sqlx::acquire_writer(pool).await?;
        let mut needed = false;
        for statement in &statements {
            needed = needed || is_needed_on(&mut conn, name, statement).await?;
        }
        if !needed {
            return Ok(());
        }
    }
    let mut tx = super::storage_sqlx::begin_immediate(pool).await?;
    for statement in &statements {
        sqlx::query(sqlx::AssertSqlSafe(statement.as_str()))
            .execute(&mut *tx)
            .await
            .map_err(|e| migration_error(name, &e, statement))?;
    }
    super::storage_sqlx::commit(tx).await
}

/// Whether `statement` of the migration `name` has anything to do: the table
/// or the index it makes is not there, or a row it would change is
/// ([`data_statement_guard`]). Any other statement is needed.
async fn is_needed_on(conn: &mut SqliteConnection, name: &str, statement: &str) -> Result<bool> {
    if let Some(guard) = data_statement_guard(statement) {
        return sqlx::query_scalar(sqlx::AssertSqlSafe(guard.as_str()))
            .fetch_one(&mut *conn)
            .await
            .map_err(|e| migration_error(name, &e, &guard));
    }
    let Some(made) = made_if_not_there(statement) else {
        return Ok(true);
    };
    const MISSING: &str = "SELECT NOT EXISTS (SELECT 1 FROM sqlite_master WHERE name = ?)";
    sqlx::query_scalar(MISSING)
        .bind(made)
        .fetch_one(&mut *conn)
        .await
        .map_err(|e| migration_error(name, &e, MISSING))
}

/// The name of the table or the index a `CREATE ... IF NOT EXISTS` makes.
fn made_if_not_there(statement: &str) -> Option<&str> {
    let mut words = statement.split_whitespace();
    let mut said = |word: &str| words.any(|w| w.eq_ignore_ascii_case(word));
    if !(said("CREATE") && said("IF") && said("NOT") && said("EXISTS")) {
        return None;
    }
    words.next()?.split('(').next()
}

/// The statements of one migration file, comment lines out, split on `;`,
/// each trimmed, the empty ones dropped.
pub(crate) fn migration_statements(sql: &str) -> Vec<String> {
    let sql_without_comments: String = sql
        .lines()
        .filter(|line| !line.trim().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    sql_without_comments
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// The read ahead of a data statement: for `UPDATE <table> ... WHERE <c>`
/// or `DELETE FROM <table> WHERE <c>`, the read
/// `SELECT EXISTS (SELECT 1 FROM <table> WHERE <c>)`, with the
/// statement's own condition, so the read and the
/// write cannot drift. `None` for any other statement (a schema statement
/// runs as it is). The condition is the text after the statement's earliest
/// `WHERE`; a migration's data statement keeps `WHERE` out of its `SET`
/// clause (a unit test holds every statement of the list to it).
pub(crate) fn data_statement_guard(statement: &str) -> Option<String> {
    let words: Vec<&str> = statement.split_whitespace().collect();
    let table = match words.as_slice() {
        [verb, table, ..] if verb.eq_ignore_ascii_case("UPDATE") => *table,
        [verb, from, table, ..]
            if verb.eq_ignore_ascii_case("DELETE") && from.eq_ignore_ascii_case("FROM") =>
        {
            *table
        }
        _ => return None,
    };
    let condition = where_condition(statement)?;
    Some(format!(
        "SELECT EXISTS (SELECT 1 FROM {table} WHERE {condition})"
    ))
}

/// The text after the earliest whole word `WHERE` of `statement`, trimmed.
fn where_condition(statement: &str) -> Option<&str> {
    let upper = statement.to_ascii_uppercase();
    let bytes = upper.as_bytes();
    let mut from = 0;
    while let Some(at) = upper[from..].find("WHERE") {
        let start = from + at;
        let end = start + "WHERE".len();
        let before = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
        let after = end == bytes.len() || !bytes[end].is_ascii_alphanumeric();
        if before && after {
            return Some(statement[end..].trim());
        }
        from = end;
    }
    None
}

/// A migration statement's failure: SQLite's busy is the store's busy
/// answer (`StoreBusy`, as at every door), anything else `MigrationError`
/// with the migration's name, the error and the statement.
pub(crate) fn migration_error(name: &str, err: &sqlx::Error, statement: &str) -> Error {
    match crate::error::sqlite_busy_code(err) {
        Some(code) => Error::StoreBusy {
            reason: crate::error::StoreBusyReason::SqliteBusy { code },
        },
        None => Error::MigrationError(format!("{name}: {err}: {statement}")),
    }
}

/// Apply one ladder record on an open connection (inside the caller's
/// transaction). The internalize path records a mined proof through it.
pub(crate) async fn record_broadcast_status_on(
    conn: &mut SqliteConnection,
    txid: &str,
    provider: &str,
    status: &str,
) -> Result<()> {
    if status == BROADCAST_STATUS_HANDED {
        // Off the ladder: a row of its own where there is none, a refresh
        // of a `handed` row, every other row left as it is.
        sqlx::query(
            "INSERT INTO broadcast_seen (txid, provider, status, seen_at) \
             VALUES (?, ?, 'handed', CURRENT_TIMESTAMP) \
             ON CONFLICT(txid, provider) DO UPDATE SET \
             seen_at = CURRENT_TIMESTAMP WHERE broadcast_seen.status = 'handed'",
        )
        .bind(txid)
        .bind(provider)
        .execute(&mut *conn)
        .await?;
        return Ok(());
    }
    let incoming = BroadcastStatus::parse(status)
        .ok_or_else(|| Error::InvalidArgument(format!("unknown broadcast status '{}'", status)))?;
    let existing: Option<(String,)> =
        sqlx::query_as("SELECT status FROM broadcast_seen WHERE txid = ? AND provider = ?")
            .bind(txid)
            .bind(provider)
            .fetch_optional(&mut *conn)
            .await?;
    let existing = existing.and_then(|(s,)| BroadcastStatus::parse(&s));
    match ladder_step(existing, incoming) {
        LadderStep::Keep => {}
        LadderStep::Refresh => {
            sqlx::query(
                "UPDATE broadcast_seen SET seen_at = CURRENT_TIMESTAMP \
                 WHERE txid = ? AND provider = ?",
            )
            .bind(txid)
            .bind(provider)
            .execute(&mut *conn)
            .await?;
        }
        LadderStep::Set(status) => {
            sqlx::query(
                "INSERT INTO broadcast_seen (txid, provider, status, seen_at) \
                 VALUES (?, ?, ?, CURRENT_TIMESTAMP) \
                 ON CONFLICT(txid, provider) DO UPDATE SET \
                 status = excluded.status, seen_at = CURRENT_TIMESTAMP",
            )
            .bind(txid)
            .bind(provider)
            .bind(status.as_str())
            .execute(&mut *conn)
            .await?;
        }
    }
    Ok(())
}

/// Forget the terminal `mined` rows of `txid`, on an open connection: THE
/// ONE SANCTIONED DOWNGRADE of the ladder ([`ladder_step`] never lowers a
/// positive and treats `mined` as terminal). It exists for exactly one
/// caller, the stale-proof demotion in `storage_sqlx.rs`: a proof the chain
/// positively refutes was never a `mined` fact, and a `mined` row left
/// behind would make every reduced send omit the transaction as txid-only
/// while it is unproven again. Rows of other statuses stay. Returns the
/// number of rows forgotten.
pub(crate) async fn forget_mined_on(conn: &mut SqliteConnection, txid: &str) -> Result<u64> {
    let done = sqlx::query("DELETE FROM broadcast_seen WHERE txid = ? AND status = 'mined'")
        .bind(txid)
        .execute(&mut *conn)
        .await?;
    Ok(done.rows_affected())
}

/// [`BroadcastMemory`] over a `StorageSqlx` pool.
///
/// The schema is ensured lazily, once per instance, before the first write.
/// A read takes no writer: a database with no tables yet (one created before
/// migration 002) remembers nothing. Reads are one indexed query per call
/// (`txid IN (...)`, chunked).
pub struct SqlxBroadcastMemory {
    /// Reads.
    pool: Pool<Sqlite>,
    /// Writes and write transactions (`BEGIN IMMEDIATE`).
    writer: Pool<Sqlite>,
    /// The store's, where it is seen to hold several users.
    several: Option<Arc<super::one_wallet::Several>>,
    schema: OnceCell<()>,
}

impl SqlxBroadcastMemory {
    /// Wrap one pool, used for reads and writes alike.
    pub fn new(pool: Pool<Sqlite>) -> Self {
        Self::with_pools(pool.clone(), pool)
    }

    /// Wrap a reader pool and a writer pool (`StorageSqlx`'s two pools).
    pub fn with_pools(reader: Pool<Sqlite>, writer: Pool<Sqlite>) -> Self {
        Self {
            pool: reader,
            writer,
            several: None,
            schema: OnceCell::new(),
        }
    }

    /// The memory of a `StorageSqlx`, over its two pools: a store seen to
    /// hold several users refuses its reads too.
    pub(super) fn of_store(
        reader: Pool<Sqlite>,
        writer: Pool<Sqlite>,
        several: Arc<super::one_wallet::Several>,
    ) -> Self {
        Self {
            several: Some(several),
            ..Self::with_pools(reader, writer)
        }
    }

    /// The pool of the reads.
    fn reads(&self) -> &Pool<Sqlite> {
        let refused = self.several.as_ref().and_then(|several| several.refused());
        refused.unwrap_or(&self.pool)
    }

    /// Apply migration 002 once per instance (idempotent `IF NOT EXISTS`).
    pub async fn ensure_schema(&self) -> Result<()> {
        self.schema
            .get_or_try_init(|| async {
                apply_migration_sql(
                    &self.writer,
                    MIGRATION_002_BROADCAST_SEEN_NAME,
                    MIGRATION_002_BROADCAST_SEEN_SQL,
                )
                .await
            })
            .await
            .map(|_| ())
    }

    /// Whether the tables are there to read, asked until they are.
    async fn has_schema(&self) -> Result<bool> {
        if self.schema.initialized() {
            return Ok(true);
        }
        let tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' \
             AND name IN ('broadcast_seen', 'broadcast_prefs')",
        )
        .fetch_one(self.reads())
        .await?;
        Ok(tables == 2)
    }

    /// Refuses the read just made where the store holds a second user now
    /// (`StorageSqlx::refuse_second`): a row names no user.
    async fn refuse_second(&self) -> Result<()> {
        match &self.several {
            Some(several) => several.ask(&self.pool).await,
            None => Ok(()),
        }
    }

    /// Every row of `txids` recorded under `provider` (plus the network
    /// rows), or under anyone when `provider` is `None`.
    async fn records_query(
        &self,
        provider: Option<&str>,
        txids: &[String],
    ) -> Result<Vec<BroadcastSeenRecord>> {
        let mut out = Vec::new();
        if txids.is_empty() {
            return Ok(out);
        }
        if !self.has_schema().await? {
            return Ok(out);
        }

        for chunk in txids.chunks(IN_CHUNK) {
            let placeholders = vec!["?"; chunk.len()].join(", ");
            let sql = match provider {
                Some(_) => format!(
                    "SELECT txid, provider, status, CAST(seen_at AS TEXT) AS seen_at \
                     FROM broadcast_seen WHERE provider IN (?, ?, ?) AND txid IN ({})",
                    placeholders
                ),
                None => format!(
                    "SELECT txid, provider, status, CAST(seen_at AS TEXT) AS seen_at \
                     FROM broadcast_seen WHERE txid IN ({})",
                    placeholders
                ),
            };
            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
            if let Some(provider) = provider {
                query = query
                    .bind(provider)
                    .bind(BROADCAST_PROVIDER_NETWORK)
                    .bind(BROADCAST_PROVIDER_CHAIN);
            }
            for txid in chunk {
                query = query.bind(txid);
            }
            for row in query.fetch_all(self.reads()).await? {
                let seen_at: String = row.get("seen_at");
                out.push(BroadcastSeenRecord {
                    txid: row.get("txid"),
                    provider: row.get("provider"),
                    status: row.get("status"),
                    seen_at: parse_db_timestamp(&seen_at),
                });
            }
        }

        Ok(out)
    }

    /// Every row for `txid` turns `rejected` (except `mined`), and the
    /// network pseudo-provider gets a `rejected` row of its own so no
    /// provider ever skips the txid again. The retire paths call this.
    pub async fn mark_rejected(&self, txid: &str) -> Result<()> {
        self.ensure_schema().await?;
        let mut tx = super::storage_sqlx::begin_immediate(&self.writer).await?;
        sqlx::query(
            "UPDATE broadcast_seen SET status = ?, seen_at = CURRENT_TIMESTAMP \
             WHERE txid = ? AND status NOT IN ('mined', 'rejected')",
        )
        .bind(BROADCAST_STATUS_REJECTED)
        .bind(txid)
        .execute(&mut *tx)
        .await?;
        record_broadcast_status_on(
            &mut tx,
            txid,
            BROADCAST_PROVIDER_NETWORK,
            BROADCAST_STATUS_REJECTED,
        )
        .await?;
        super::storage_sqlx::commit(tx).await?;
        Ok(())
    }
}

#[async_trait]
impl BroadcastMemory for SqlxBroadcastMemory {
    async fn broadcast_records(
        &self,
        provider: Option<&str>,
        txids: &[String],
    ) -> Result<Vec<BroadcastSeenRecord>> {
        let records = self.records_query(provider, txids).await?;
        self.refuse_second().await?;
        Ok(records)
    }

    async fn record_broadcast_status(
        &self,
        txid: &str,
        provider: &str,
        status: &str,
    ) -> Result<()> {
        self.ensure_schema().await?;
        let mut tx = super::storage_sqlx::begin_immediate(&self.writer).await?;
        record_broadcast_status_on(&mut tx, txid, provider, status).await?;
        super::storage_sqlx::commit(tx).await?;
        Ok(())
    }

    async fn record_broadcast_status_many(
        &self,
        provider: &str,
        status: &str,
        txids: &[String],
    ) -> Result<()> {
        if txids.is_empty() {
            return Ok(());
        }
        self.ensure_schema().await?;
        let mut tx = super::storage_sqlx::begin_immediate(&self.writer).await?;
        for txid in txids {
            record_broadcast_status_on(&mut tx, txid, provider, status).await?;
        }
        super::storage_sqlx::commit(tx).await?;
        Ok(())
    }

    async fn get_broadcast_pref(&self, key: &str) -> Result<Option<String>> {
        if !self.has_schema().await? {
            self.refuse_second().await?;
            return Ok(None);
        }
        let row: Option<(String,)> =
            sqlx::query_as("SELECT value FROM broadcast_prefs WHERE key = ?")
                .bind(key)
                .fetch_optional(self.reads())
                .await?;
        self.refuse_second().await?;
        Ok(row.map(|(value,)| value))
    }

    async fn set_broadcast_pref(&self, key: &str, value: &str) -> Result<()> {
        self.ensure_schema().await?;
        let mut tx = super::storage_sqlx::begin_immediate(&self.writer).await?;
        sqlx::query(
            "INSERT INTO broadcast_prefs (key, value) VALUES (?, ?) \
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        )
        .bind(key)
        .bind(value)
        .execute(&mut *tx)
        .await?;
        super::storage_sqlx::commit(tx).await
    }
}

impl StorageSqlx {
    /// Make sure the broadcast tables exist (migration 002; idempotent).
    /// Called on `make_available` and `migrate`.
    pub(crate) async fn ensure_broadcast_schema(&self) -> Result<()> {
        self.sqlx_broadcast_memory().ensure_schema().await
    }

    /// Record `status` for `(txid, provider)` through the ladder
    /// ([`crate::services::ladder_step`]): idempotent, positives never
    /// downgraded, `mined` terminal.
    pub async fn record_broadcast_status(
        &self,
        txid: &str,
        provider: &str,
        status: &str,
    ) -> Result<()> {
        self.sqlx_broadcast_memory()
            .record_broadcast_status(txid, provider, status)
            .await
    }

    /// Alias of [`StorageSqlx::record_broadcast_status`] (0.3.56 name).
    pub async fn record_broadcast_seen(
        &self,
        txid: &str,
        provider: &str,
        status: &str,
    ) -> Result<()> {
        self.record_broadcast_status(txid, provider, status).await
    }

    /// [`StorageSqlx::record_broadcast_status`] that logs instead of
    /// failing: the memory is an optimization, never a reason for a storage
    /// write to fail.
    pub(crate) async fn record_broadcast_status_quiet(
        &self,
        txid: &str,
        provider: &str,
        status: &str,
    ) {
        if let Err(e) = self.record_broadcast_status(txid, provider, status).await {
            tracing::warn!(
                txid = %txid,
                provider = %provider,
                status = %status,
                error = %e,
                "broadcast_seen: record failed"
            );
        }
    }

    /// Every memory row of `txid` turns `rejected` (except `mined`) and the
    /// network gets a `rejected` row. Logged, never failing.
    pub(crate) async fn mark_broadcast_rejected_quiet(&self, txid: &str) {
        if let Err(e) = self.sqlx_broadcast_memory().mark_rejected(txid).await {
            tracing::warn!(txid = %txid, error = %e, "broadcast_seen: mark rejected failed");
        }
    }

    /// The subset of `txids` that `provider` may skip: its own or the
    /// network's `seen` / `mined` rows, not vetoed by its own negative row.
    pub async fn broadcast_seen_for(
        &self,
        provider: &str,
        txids: &[String],
    ) -> Result<HashSet<String>> {
        self.sqlx_broadcast_memory()
            .broadcast_seen_for(provider, txids)
            .await
    }

    /// The subset of `txids` with network evidence from any provider.
    pub async fn broadcast_seen_any(&self, txids: &[String]) -> Result<HashSet<String>> {
        self.sqlx_broadcast_memory().broadcast_seen_any(txids).await
    }

    /// Every memory row of `txids` for `provider` (plus the network's), or
    /// of every provider when `None`.
    pub async fn broadcast_records(
        &self,
        provider: Option<&str>,
        txids: &[String],
    ) -> Result<Vec<BroadcastSeenRecord>> {
        self.sqlx_broadcast_memory()
            .broadcast_records(provider, txids)
            .await
    }

    /// The memory row for `(txid, provider)`, if any.
    pub async fn broadcast_status_of(
        &self,
        txid: &str,
        provider: &str,
    ) -> Result<Option<BroadcastSeenRecord>> {
        self.sqlx_broadcast_memory()
            .broadcast_status_of(txid, provider)
            .await
    }

    /// Read a broadcast preference.
    pub async fn get_broadcast_pref(&self, key: &str) -> Result<Option<String>> {
        self.sqlx_broadcast_memory().get_broadcast_pref(key).await
    }

    /// Write a broadcast preference.
    pub async fn set_broadcast_pref(&self, key: &str, value: &str) -> Result<()> {
        self.sqlx_broadcast_memory()
            .set_broadcast_pref(key, value)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::broadcast_memory::{
        BROADCAST_STATUS_ACCEPTED, BROADCAST_STATUS_MINED, BROADCAST_STATUS_SEEN,
        BROADCAST_STATUS_UNKNOWN, PREF_LAST_ACCEPTED_PROVIDER, PROVIDER_ARCADE_V2,
        PROVIDER_GORILLAPOOL_ARC, PROVIDER_TAAL_ARC,
    };
    use crate::storage::traits::{MonitorStorage, WalletStorageProvider, WalletStorageWriter};

    async fn table_exists(pool: &Pool<Sqlite>, table: &str) -> bool {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?")
                .bind(table)
                .fetch_optional(pool)
                .await
                .unwrap();
        row.is_some()
    }

    async fn migrated_in_memory() -> StorageSqlx {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-broadcast-seen", &"0".repeat(64))
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        storage
    }

    async fn row_of(storage: &StorageSqlx, txid: &str, provider: &str) -> (String, String) {
        sqlx::query_as(
            "SELECT status, CAST(seen_at AS TEXT) FROM broadcast_seen WHERE txid = ? AND provider = ?",
        )
        .bind(txid)
        .bind(provider)
        .fetch_one(storage.pool())
        .await
        .unwrap()
    }

    #[test]
    fn db_timestamps_parse_in_every_form_this_database_writes() {
        let sqlite = parse_db_timestamp("2026-09-02 23:12:00");
        assert_eq!(sqlite.to_rfc3339(), "2026-09-02T23:12:00+00:00");
        let fractional = parse_db_timestamp("2026-09-02 23:12:00.250");
        assert_eq!(fractional.timestamp_subsec_millis(), 250);
        let rfc = parse_db_timestamp("2026-09-02T23:12:00.123456+00:00");
        assert_eq!(rfc.timestamp(), sqlite.timestamp());
        assert_eq!(
            parse_db_timestamp("garbage").timestamp(),
            0,
            "unparseable is stale"
        );
    }

    #[tokio::test]
    async fn migration_002_applies_on_open_of_an_existing_001_only_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wallet.db");
        let path = path.to_str().unwrap().to_string();

        // A database at the pre-0.3.56 schema: migrated, then the 002
        // tables dropped again (exactly what a wallet created before this
        // release looks like on disk).
        {
            let storage = StorageSqlx::open(&path).await.unwrap();
            let version = storage
                .migrate("old-wallet", &"1".repeat(64))
                .await
                .unwrap();
            assert_eq!(
                version,
                super::super::recovery_records::MIGRATION_010_RECOVERY_RECORDS_NAME
            );
            sqlx::query("DROP TABLE broadcast_seen")
                .execute(storage.writer())
                .await
                .unwrap();
            sqlx::query("DROP TABLE broadcast_prefs")
                .execute(storage.writer())
                .await
                .unwrap();
            assert!(!table_exists(storage.pool(), "broadcast_seen").await);
            storage.pool().close().await;
        }

        // Re-open the way every CLI command does: open + make_available,
        // no migrate. The tables are back.
        let storage = StorageSqlx::open(&path).await.unwrap();
        assert!(!table_exists(storage.pool(), "broadcast_seen").await);
        storage.make_available().await.unwrap();
        assert!(table_exists(storage.pool(), "broadcast_seen").await);
        assert!(table_exists(storage.pool(), "broadcast_prefs").await);

        // And the memory works on it.
        let txid = "ab".repeat(32);
        storage
            .record_broadcast_status(&txid, PROVIDER_TAAL_ARC, BROADCAST_STATUS_SEEN)
            .await
            .unwrap();
        let seen = storage
            .broadcast_seen_for(PROVIDER_TAAL_ARC, std::slice::from_ref(&txid))
            .await
            .unwrap();
        assert!(seen.contains(&txid));

        // Running the full migration again on the upgraded database is a
        // no-op, not an error.
        let version = storage
            .migrate("old-wallet", &"1".repeat(64))
            .await
            .unwrap();
        assert_eq!(
            version,
            super::super::recovery_records::MIGRATION_010_RECOVERY_RECORDS_NAME
        );
        storage.pool().close().await;
    }

    #[tokio::test]
    async fn record_broadcast_status_is_idempotent_and_mined_is_terminal() {
        let storage = migrated_in_memory().await;
        let txid = "cd".repeat(32);

        storage
            .record_broadcast_status(&txid, PROVIDER_TAAL_ARC, BROADCAST_STATUS_ACCEPTED)
            .await
            .unwrap();
        storage
            .record_broadcast_status(&txid, PROVIDER_TAAL_ARC, BROADCAST_STATUS_ACCEPTED)
            .await
            .unwrap();
        storage
            .record_broadcast_status(&txid, PROVIDER_TAAL_ARC, BROADCAST_STATUS_SEEN)
            .await
            .unwrap();
        // A weaker report never downgrades.
        storage
            .record_broadcast_status(&txid, PROVIDER_TAAL_ARC, BROADCAST_STATUS_ACCEPTED)
            .await
            .unwrap();

        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT provider, status FROM broadcast_seen WHERE txid = ?")
                .bind(&txid)
                .fetch_all(storage.pool())
                .await
                .unwrap();
        assert_eq!(
            rows,
            vec![(
                PROVIDER_TAAL_ARC.to_string(),
                BROADCAST_STATUS_SEEN.to_string()
            )],
            "one row per (txid, provider), highest status"
        );

        // mined is never downgraded
        storage
            .record_broadcast_status(&txid, PROVIDER_TAAL_ARC, BROADCAST_STATUS_MINED)
            .await
            .unwrap();
        storage
            .record_broadcast_status(&txid, PROVIDER_TAAL_ARC, BROADCAST_STATUS_ACCEPTED)
            .await
            .unwrap();
        storage
            .record_broadcast_status(&txid, PROVIDER_TAAL_ARC, BROADCAST_STATUS_REJECTED)
            .await
            .unwrap();
        let (status, _) = row_of(&storage, &txid, PROVIDER_TAAL_ARC).await;
        assert_eq!(status, BROADCAST_STATUS_MINED);

        // An unknown status string is refused, not stored.
        assert!(storage
            .record_broadcast_status(&txid, PROVIDER_TAAL_ARC, "bogus")
            .await
            .is_err());
    }

    /// `handed` is off the ladder: a row of its own where the pair has
    /// none, never over a ladder word, replaced by every ladder word, and
    /// not a take.
    #[tokio::test]
    async fn a_handed_row_never_replaces_a_ladder_word_and_is_not_a_take() {
        let storage = migrated_in_memory().await;
        let taken = |txid: String| {
            let storage = storage.clone();
            async move {
                let mut conn = storage.pool().acquire().await.unwrap();
                super::super::held_receipts::was_taken(&mut conn, &txid)
                    .await
                    .unwrap()
            }
        };
        for (word, over_handed) in [
            (BROADCAST_STATUS_UNKNOWN, false),
            (BROADCAST_STATUS_REJECTED, false),
            (BROADCAST_STATUS_ACCEPTED, true),
            (BROADCAST_STATUS_SEEN, true),
            (BROADCAST_STATUS_MINED, true),
        ] {
            // Handed where there is no row: recorded, and no take.
            let txid = format!("{:064x}", word.len() * 7 + word.as_bytes()[0] as usize);
            storage
                .record_broadcast_status(&txid, PROVIDER_ARCADE_V2, BROADCAST_STATUS_HANDED)
                .await
                .unwrap();
            let (status, _) = row_of(&storage, &txid, PROVIDER_ARCADE_V2).await;
            assert_eq!(status, BROADCAST_STATUS_HANDED);
            assert!(!taken(txid.clone()).await, "a handed row is not a take");
            assert!(storage
                .broadcast_seen_for(PROVIDER_ARCADE_V2, std::slice::from_ref(&txid))
                .await
                .unwrap()
                .is_empty());
            // Every ladder word replaces it; handed never replaces that word.
            storage
                .record_broadcast_status(&txid, PROVIDER_ARCADE_V2, word)
                .await
                .unwrap();
            storage
                .record_broadcast_status(&txid, PROVIDER_ARCADE_V2, BROADCAST_STATUS_HANDED)
                .await
                .unwrap();
            let (status, _) = row_of(&storage, &txid, PROVIDER_ARCADE_V2).await;
            assert_eq!(status, word, "{word} over handed, handed not over {word}");
            assert_eq!(taken(txid).await, over_handed, "{word}");
        }
    }

    #[tokio::test]
    async fn negative_verdicts_persist_through_the_ladder_and_keep_the_absence_clock() {
        let storage = migrated_in_memory().await;
        let txid = "ee".repeat(32);
        storage
            .record_broadcast_status(&txid, PROVIDER_ARCADE_V2, BROADCAST_STATUS_SEEN)
            .await
            .unwrap();
        storage
            .record_broadcast_status(&txid, PROVIDER_ARCADE_V2, BROADCAST_STATUS_UNKNOWN)
            .await
            .unwrap();
        let (status, _) = row_of(&storage, &txid, PROVIDER_ARCADE_V2).await;
        assert_eq!(status, BROADCAST_STATUS_UNKNOWN);
        assert!(storage
            .broadcast_seen_for(PROVIDER_ARCADE_V2, std::slice::from_ref(&txid))
            .await
            .unwrap()
            .is_empty());

        // Backdate the absence, repeat it: the first observation stands.
        sqlx::query(
            "UPDATE broadcast_seen SET seen_at = datetime('now', '-45 minutes') \
             WHERE txid = ? AND provider = ?",
        )
        .bind(&txid)
        .bind(PROVIDER_ARCADE_V2)
        .execute(storage.writer())
        .await
        .unwrap();
        storage
            .record_broadcast_status(&txid, PROVIDER_ARCADE_V2, BROADCAST_STATUS_UNKNOWN)
            .await
            .unwrap();
        let record = storage
            .broadcast_status_of(&txid, PROVIDER_ARCADE_V2)
            .await
            .unwrap()
            .expect("row");
        let age = (Utc::now() - record.seen_at).num_minutes();
        assert!(
            (44..=46).contains(&age),
            "first-absent-at kept: {} min",
            age
        );

        // A fresh seen supersedes the absence and refreshes the clock.
        storage
            .record_broadcast_status(&txid, PROVIDER_ARCADE_V2, BROADCAST_STATUS_SEEN)
            .await
            .unwrap();
        let record = storage
            .broadcast_status_of(&txid, PROVIDER_ARCADE_V2)
            .await
            .unwrap()
            .expect("row");
        assert_eq!(record.status, BROADCAST_STATUS_SEEN);
        assert!((Utc::now() - record.seen_at).num_seconds() < 5);

        // A rejection overrides seen.
        storage
            .record_broadcast_status(&txid, PROVIDER_ARCADE_V2, BROADCAST_STATUS_REJECTED)
            .await
            .unwrap();
        let (status, _) = row_of(&storage, &txid, PROVIDER_ARCADE_V2).await;
        assert_eq!(status, BROADCAST_STATUS_REJECTED);
    }

    #[tokio::test]
    async fn mark_rejected_turns_every_row_and_adds_the_network_row() {
        let storage = migrated_in_memory().await;
        let txid = "ff".repeat(32);
        let mined = "fe".repeat(32);
        storage
            .record_broadcast_status(&txid, PROVIDER_ARCADE_V2, BROADCAST_STATUS_SEEN)
            .await
            .unwrap();
        storage
            .record_broadcast_status(&txid, PROVIDER_TAAL_ARC, BROADCAST_STATUS_ACCEPTED)
            .await
            .unwrap();
        storage
            .record_broadcast_status(&mined, BROADCAST_PROVIDER_NETWORK, BROADCAST_STATUS_MINED)
            .await
            .unwrap();
        storage
            .sqlx_broadcast_memory()
            .mark_rejected(&txid)
            .await
            .unwrap();
        storage
            .sqlx_broadcast_memory()
            .mark_rejected(&mined)
            .await
            .unwrap();

        let rows = storage
            .broadcast_records(None, &[txid.clone(), mined.clone()])
            .await
            .unwrap();
        let mut statuses: Vec<(String, String, String)> = rows
            .iter()
            .map(|r| (r.txid.clone(), r.provider.clone(), r.status.clone()))
            .collect();
        statuses.sort();
        assert_eq!(
            statuses,
            vec![
                (
                    mined.clone(),
                    BROADCAST_PROVIDER_NETWORK.to_string(),
                    BROADCAST_STATUS_MINED.to_string()
                ),
                (
                    txid.clone(),
                    PROVIDER_ARCADE_V2.to_string(),
                    BROADCAST_STATUS_REJECTED.to_string()
                ),
                (
                    txid.clone(),
                    PROVIDER_TAAL_ARC.to_string(),
                    BROADCAST_STATUS_REJECTED.to_string()
                ),
                (
                    txid.clone(),
                    BROADCAST_PROVIDER_NETWORK.to_string(),
                    BROADCAST_STATUS_REJECTED.to_string()
                ),
            ]
        );
        assert!(storage
            .broadcast_seen_any(std::slice::from_ref(&txid))
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn seen_for_credits_the_provider_and_the_network_only() {
        let storage = migrated_in_memory().await;
        let a = "aa".repeat(32);
        let b = "bb".repeat(32);
        let c = "cc".repeat(32);
        let d = "dd".repeat(32);
        storage
            .record_broadcast_status(&a, PROVIDER_TAAL_ARC, BROADCAST_STATUS_SEEN)
            .await
            .unwrap();
        storage
            .record_broadcast_status(&b, BROADCAST_PROVIDER_NETWORK, BROADCAST_STATUS_MINED)
            .await
            .unwrap();
        storage
            .record_broadcast_status(&d, PROVIDER_TAAL_ARC, BROADCAST_STATUS_ACCEPTED)
            .await
            .unwrap();
        let all = vec![a.clone(), b.clone(), c.clone(), d.clone()];

        let taal = storage
            .broadcast_seen_for(PROVIDER_TAAL_ARC, &all)
            .await
            .unwrap();
        assert!(taal.contains(&a) && taal.contains(&b) && !taal.contains(&c));
        assert!(!taal.contains(&d), "accepted never skips");

        let gp = storage
            .broadcast_seen_for(PROVIDER_GORILLAPOOL_ARC, &all)
            .await
            .unwrap();
        assert!(!gp.contains(&a) && gp.contains(&b) && !gp.contains(&c));

        let any = storage.broadcast_seen_any(&all).await.unwrap();
        assert_eq!(any.len(), 2);

        assert!(storage
            .broadcast_seen_for(PROVIDER_TAAL_ARC, &[])
            .await
            .unwrap()
            .is_empty());

        // The records carry the timestamps the staleness rule reads.
        let records = storage
            .broadcast_records(Some(PROVIDER_TAAL_ARC), &all)
            .await
            .unwrap();
        assert_eq!(records.len(), 3);
        for r in &records {
            assert!((Utc::now() - r.seen_at).num_seconds() < 5, "{:?}", r);
        }
    }

    #[tokio::test]
    async fn seen_queries_chunk_long_txid_lists() {
        let storage = migrated_in_memory().await;
        let txids: Vec<String> = (0..(IN_CHUNK * 2 + 7))
            .map(|i| format!("{:064x}", i))
            .collect();
        storage
            .sqlx_broadcast_memory()
            .record_broadcast_status_many(PROVIDER_TAAL_ARC, BROADCAST_STATUS_SEEN, &txids)
            .await
            .unwrap();
        let seen = storage
            .broadcast_seen_for(PROVIDER_TAAL_ARC, &txids)
            .await
            .unwrap();
        assert_eq!(seen.len(), txids.len());
        let any = storage.broadcast_seen_any(&txids).await.unwrap();
        assert_eq!(any.len(), txids.len());
    }

    #[tokio::test]
    async fn prefs_upsert() {
        let storage = migrated_in_memory().await;
        assert!(storage
            .get_broadcast_pref(PREF_LAST_ACCEPTED_PROVIDER)
            .await
            .unwrap()
            .is_none());
        storage
            .set_broadcast_pref(PREF_LAST_ACCEPTED_PROVIDER, PROVIDER_TAAL_ARC)
            .await
            .unwrap();
        storage
            .set_broadcast_pref(PREF_LAST_ACCEPTED_PROVIDER, PROVIDER_GORILLAPOOL_ARC)
            .await
            .unwrap();
        assert_eq!(
            storage
                .get_broadcast_pref(PREF_LAST_ACCEPTED_PROVIDER)
                .await
                .unwrap()
                .as_deref(),
            Some(PROVIDER_GORILLAPOOL_ARC)
        );
    }

    #[tokio::test]
    async fn storage_exposes_its_memory_and_seen_on_network_records_the_plane() {
        let storage = migrated_in_memory().await;
        let memory = WalletStorageProvider::broadcast_memory(&storage).expect("sqlx memory");

        let txid = "ef".repeat(32);
        // No tx rows: nothing to update, but the plane still gets credited.
        let updated = storage
            .mark_transaction_seen_on_network_by(&txid, PROVIDER_GORILLAPOOL_ARC)
            .await
            .unwrap();
        assert!(!updated);
        let seen = memory
            .broadcast_seen_for(PROVIDER_GORILLAPOOL_ARC, std::slice::from_ref(&txid))
            .await
            .unwrap();
        assert!(seen.contains(&txid));
        assert!(memory
            .broadcast_seen_for(PROVIDER_TAAL_ARC, std::slice::from_ref(&txid))
            .await
            .unwrap()
            .is_empty());

        // The provider-less variant credits the network (every provider).
        let other = "ee".repeat(32);
        storage
            .mark_transaction_seen_on_network(&other)
            .await
            .unwrap();
        assert!(memory
            .broadcast_seen_for(PROVIDER_TAAL_ARC, std::slice::from_ref(&other))
            .await
            .unwrap()
            .contains(&other));
    }
}
