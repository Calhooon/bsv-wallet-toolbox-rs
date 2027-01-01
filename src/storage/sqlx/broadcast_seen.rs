//! Persisted broadcast acceptance memory: the `broadcast_seen` and
//! `broadcast_prefs` tables (migration `002_broadcast_seen`).
//!
//! See [`crate::services::broadcast_memory`] for what the memory is for, the
//! status ladder and how `Services::post_beef` uses it.

use std::collections::{BTreeMap, HashSet};

use async_trait::async_trait;
use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use sqlx::{Pool, Sqlite, SqliteConnection};
use tokio::sync::OnceCell;

use crate::error::{Error, Result};
use crate::services::broadcast_memory::{
    ladder_step, refuse_kept_name, BroadcastMemory, BroadcastSeenRecord, BroadcastStatus,
    LadderStep, BROADCAST_PROVIDER_CHAIN, BROADCAST_PROVIDER_NETWORK, BROADCAST_STATUS_HANDED,
    BROADCAST_STATUS_REJECTED, BROADCAST_STATUS_SEEN,
};

use super::one_wallet::OneWallet;
use super::storage_sqlx::StorageSqlx;
use crate::storage::sent::{memory_name, result_name};
use crate::storage::sqlx::stored_rows::get;

/// Migration `002_broadcast_seen` (additive, idempotent).
pub const MIGRATION_002_BROADCAST_SEEN_SQL: &str =
    include_str!("migrations/002_broadcast_seen.sql");

/// Name of migration 002, as `StorageSqlx::migrate` reports it.
pub const MIGRATION_002_BROADCAST_SEEN_NAME: &str = "002_broadcast_seen";

pub(crate) use crate::services::broadcast_memory::KEPT_WORD;

/// The SQL condition that `provider_expr` names no kept word ([`KEPT_WORD`]).
pub(crate) fn latest_word_condition(provider_expr: &str) -> String {
    format!("{provider_expr} NOT GLOB '{KEPT_WORD}*'")
}

/// The service whose word the row under `provider` is, by its one name in the
/// memory ([`memory_name`]).
pub(crate) fn service_of(provider: &str) -> &str {
    memory_name(provider.strip_prefix(KEPT_WORD).unwrap_or(provider))
}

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

/// Run every statement of one migration file: comment lines stripped,
/// statements split on `;`. Shared by `StorageSqlx::run_migrations`, the
/// open path (`make_available`) and the lazy schema check of
/// [`SqlxBroadcastMemory`]. `pool` is a writer pool, acquired once for the
/// whole migration: the store's one writer connection, whose
/// `busy_timeout` is the store's ceiling ([`STORE_BUSY_CEILING_MS`]), the
/// equivalent of `write_tx()` for statements that each commit alone (a
/// `CREATE` cannot share a `BEGIN IMMEDIATE` with nothing to do without
/// taking the file's write lock).
///
/// Opening a store that needs nothing writes nothing: a schema statement is
/// `IF NOT EXISTS` and takes no write lock on a store that has it; a data
/// statement (`UPDATE` or `DELETE`) runs only after a read built from its
/// own `WHERE` ([`data_statement_guard`]) finds a row it would change. A
/// busy answer (the writer not acquired, SQLite's busy past the ceiling) is
/// the store's busy answer, [`Error::StoreBusy`]; any other failure is
/// [`Error::MigrationError`] naming the migration.
///
/// [`STORE_BUSY_CEILING_MS`]: super::storage_sqlx::STORE_BUSY_CEILING_MS
pub(crate) async fn apply_migration_sql(pool: &Pool<Sqlite>, name: &str, sql: &str) -> Result<()> {
    let mut conn = super::storage_sqlx::acquire_writer(pool).await?;
    for statement in migration_statements(sql) {
        if let Some(guard) = data_statement_guard(&statement) {
            let pending: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(guard.as_str()))
                .fetch_one(&mut *conn)
                .await
                .map_err(|e| migration_error(name, &e, &guard))?;
            if pending {
                // A write of rows: it asks what every one asks.
                drop(conn);
                let mut tx = super::storage_sqlx::begin_immediate(pool).await?;
                sqlx::query(sqlx::AssertSqlSafe(statement.as_str()))
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| migration_error(name, &e, &statement))?;
                super::storage_sqlx::commit(tx).await?;
                conn = super::storage_sqlx::acquire_writer(pool).await?;
            }
            continue;
        }
        sqlx::query(sqlx::AssertSqlSafe(statement.as_str()))
            .execute(&mut *conn)
            .await
            .map_err(|e| migration_error(name, &e, &statement))?;
    }

    Ok(())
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
#[expect(
    clippy::arithmetic_side_effects,
    reason = "places in a statement of this crate, each inside it"
)]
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

/// Keep the word that the row of `(txid, provider)` holds, which says that the
/// service has the transaction and is about to be written over, with the time
/// it was heard. Of two kept in turn the one that says more stands, and of two
/// that say the same the first; one that does not say so (a build that knows no
/// kept rows marked it `rejected`) gives way to both.
async fn keep_word_on(conn: &mut SqliteConnection, txid: &str, provider: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO broadcast_seen (txid, provider, status, seen_at) \
         SELECT txid, ?3 || provider, status, seen_at FROM broadcast_seen \
         WHERE txid = ?1 AND provider = ?2 \
         ON CONFLICT(txid, provider) DO UPDATE SET \
         status = excluded.status, seen_at = excluded.seen_at \
         WHERE broadcast_seen.status NOT IN ('seen', 'mined', excluded.status)",
    )
    .bind(txid)
    .bind(provider)
    .bind(KEPT_WORD)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Apply one ladder record on an open connection (inside the caller's
/// transaction). The internalize path records a mined proof through it.
///
/// A SERVICE IS WRITTEN UNDER ITS ONE NAME ([`memory_name`]), whichever of its
/// names `provider` is. The word it is met with is what all its rows say
/// ([`one_word_a_service`]); a row an earlier build wrote under another name
/// stays as it is.
///
/// A `provider` that reads as a kept word ([`KEPT_WORD`]) is refused: its row
/// would be hidden from every reader of the latest word.
pub(crate) async fn record_broadcast_status_on(
    conn: &mut SqliteConnection,
    txid: &str,
    provider: &str,
    status: &str,
) -> Result<()> {
    refuse_kept_name(provider)?;
    let service = memory_name(provider);
    let rows = rows_of_service_on(conn, txid, service).await?;
    let own = rows.iter().find(|row| row.provider == service);
    let own = own.and_then(BroadcastSeenRecord::ladder_status);
    let heard_before = rows.iter().any(|row| row.status == BROADCAST_STATUS_SEEN);
    let existing = one_word_a_service(rows).pop();
    let word = if status == BROADCAST_STATUS_HANDED {
        // Off the ladder: a row of its own where the service has none, a
        // refresh of a `handed` one, every other left as it is.
        if existing.is_some_and(|word| word.status != BROADCAST_STATUS_HANDED) {
            return Ok(());
        }
        BROADCAST_STATUS_HANDED
    } else {
        let incoming = BroadcastStatus::parse(status).ok_or_else(|| {
            Error::InvalidArgument(format!("unknown broadcast status '{}'", status))
        })?;
        let existing = existing.and_then(|word| word.ladder_status());
        if ladder_step(existing, incoming) == LadderStep::Keep {
            return Ok(());
        }
        if heard_before {
            super::held_receipts::keep_first_node_word_on(conn, txid).await?;
        }
        if incoming.is_negative() && own.is_some_and(BroadcastStatus::says_it_is_held) {
            keep_word_on(conn, txid, service).await?;
        }
        incoming.as_str()
    };
    sqlx::query(
        "INSERT INTO broadcast_seen (txid, provider, status, seen_at) \
         VALUES (?, ?, ?, CURRENT_TIMESTAMP) \
         ON CONFLICT(txid, provider) DO UPDATE SET \
         status = excluded.status, seen_at = CURRENT_TIMESTAMP",
    )
    .bind(txid)
    .bind(service)
    .bind(word)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The rows of `txid` that `service`, by its one name, was heard in, under
/// either of its names. Every take asks it: its text is fixed, and it finds the
/// few rows of the transaction by the index.
async fn rows_of_service_on(
    conn: &mut SqliteConnection,
    txid: &str,
    service: &str,
) -> Result<Vec<BroadcastSeenRecord>> {
    let rows: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT provider, status, CAST(seen_at AS TEXT) FROM broadcast_seen \
         WHERE txid = ?1 AND +provider IN (?2, ?3)",
    )
    .bind(txid)
    .bind(service)
    .bind(result_name(service))
    .fetch_all(&mut *conn)
    .await?;
    let rows = rows.into_iter().map(|(provider, status, seen_at)| {
        let seen_at = parse_db_timestamp(&seen_at);
        BroadcastSeenRecord {
            txid: txid.to_string(),
            provider,
            status,
            seen_at,
        }
    });
    Ok(rows.collect())
}

/// The rows of `txids` under each of `providers`, or under every one where it is
/// `None`: the latest word of each name, never a kept one ([`KEPT_WORD`]).
async fn rows_on(
    conn: &mut SqliteConnection,
    providers: Option<&[&str]>,
    txids: &[&str],
) -> Result<Vec<BroadcastSeenRecord>> {
    let places = |n: usize| vec!["?"; n].join(", ");
    let of = match providers {
        Some(providers) => format!("provider IN ({})", places(providers.len())),
        None => latest_word_condition("provider"),
    };
    let mut out = Vec::new();
    for chunk in txids.chunks(IN_CHUNK) {
        let sql = format!(
            "SELECT txid, provider, status, CAST(seen_at AS TEXT) AS seen_at \
             FROM broadcast_seen WHERE {of} AND txid IN ({})",
            places(chunk.len())
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for bind in providers.into_iter().flatten().chain(chunk) {
            query = query.bind(*bind);
        }
        for row in query.fetch_all(&mut *conn).await? {
            let seen_at: String = get(&row, "seen_at")?;
            out.push(BroadcastSeenRecord {
                txid: get(&row, "txid")?,
                provider: get(&row, "provider")?,
                status: get(&row, "status")?,
                seen_at: parse_db_timestamp(&seen_at),
            });
        }
    }
    Ok(out)
}

/// ONE WORD A SERVICE: `records`, each under the one name its service has in
/// the memory ([`memory_name`]). An earlier build kept the words of one service
/// under two names. Such rows are read as one: in the order they were heard,
/// through the ladder, as if each had been written over the one before. Of two
/// heard in one second a negative one is the later, so a send leaves out
/// nothing on the other.
///
/// A row does not say that its word was heard again and left as it was
/// ([`LadderStep::Keep`]), so a repeated `unknown` or `rejected` counts from
/// the first.
pub(crate) fn one_word_a_service(records: Vec<BroadcastSeenRecord>) -> Vec<BroadcastSeenRecord> {
    if records
        .iter()
        .all(|r| memory_name(&r.provider) == r.provider)
    {
        return records;
    }
    let mut services: BTreeMap<(String, String), Vec<BroadcastSeenRecord>> = BTreeMap::new();
    for record in records {
        let service = memory_name(&record.provider).to_string();
        let rows = services.entry((record.txid.clone(), service));
        rows.or_default().push(record);
    }
    let words = services.into_iter().filter_map(|((_, service), rows)| {
        let word = latest_word(rows)?;
        Some(BroadcastSeenRecord {
            provider: service,
            ..word
        })
    });
    words.collect()
}

/// What `rows`, one service's words of one transaction, come to
/// ([`one_word_a_service`]). A word off the ladder gives way to every one on it.
fn latest_word(mut rows: Vec<BroadcastSeenRecord>) -> Option<BroadcastSeenRecord> {
    rows.sort_by_key(|row| {
        let said = row.ladder_status();
        let negative = said.is_some_and(BroadcastStatus::is_negative);
        (said.is_some(), row.seen_at, negative, said)
    });
    rows.into_iter().reduce(|word, row| {
        let said = row.ladder_status();
        let step = said.map(|said| ladder_step(word.ladder_status(), said));
        if matches!(step, Some(LadderStep::Keep)) {
            word
        } else {
            row
        }
    })
}

/// The latest word of each service about each of `txids`, one a service.
pub(crate) async fn latest_words_on(
    conn: &mut SqliteConnection,
    txids: &[&str],
) -> Result<Vec<BroadcastSeenRecord>> {
    Ok(one_word_a_service(rows_on(conn, None, txids).await?))
}

/// THE PAYMENTS `txids` HAVE ENDED, on the write that ends them: no row says any
/// more that a service or a node has one. The words kept ([`KEPT_WORD`]) go,
/// every other row reads `rejected`. A `mined` one stays only beside a checked
/// proof of the transaction: with none it is a service's word as any other. A row
/// that stays says that the payment was once out
/// (`abort_recovery::never_posted_on`). One that is brought back starts with
/// the words it then hears.
pub(crate) async fn end_words_on(conn: &mut SqliteConnection, txids: &[&str]) -> Result<()> {
    let Some(over) = over_on(conn, txids).await? else {
        return Ok(());
    };
    let checked = super::held_receipts::checked_proof_condition("broadcast_seen.txid");
    end_words_of(conn, &over, &checked).await
}

/// The words of `over`, a JSON list of payments no row stands of. `checked` is
/// the SQL condition that a checked proof of the row's payment stands.
async fn end_words_of(conn: &mut SqliteConnection, over: &str, checked: &str) -> Result<()> {
    sqlx::query(
        "DELETE FROM broadcast_seen WHERE txid IN (SELECT value FROM json_each(?)) \
         AND provider GLOB ? || '*'",
    )
    .bind(over)
    .bind(KEPT_WORD)
    .execute(&mut *conn)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE broadcast_seen SET status = ?, seen_at = CURRENT_TIMESTAMP \
         WHERE txid IN (SELECT value FROM json_each(?)) AND status <> 'rejected' \
           AND NOT (status = 'mined' AND {checked})"
    )))
    .bind(BROADCAST_STATUS_REJECTED)
    .bind(over)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Whether the database holds any of the tables by which a payment's end is
/// judged: `transactions` (a row that stands), `proven_txs` and
/// `proof_root_checks` (a checked proof). With none of them it is no store but
/// the tables of a memory alone ([`SqlxBroadcastMemory::new`]).
async fn is_a_store_on(conn: &mut SqliteConnection) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' \
         AND name IN ('transactions', 'proven_txs', 'proof_root_checks'))",
    )
    .fetch_one(&mut *conn)
    .await?)
}

/// THE ONE RULE OF WHOSE WORDS END: the words are of the transaction, not of
/// one row of it, so of `txids` those that no row stands of. A JSON list;
/// `None` where there are none.
async fn over_on(conn: &mut SqliteConnection, txids: &[&str]) -> Result<Option<String>> {
    if txids.is_empty() {
        return Ok(None);
    }
    let over: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT value FROM json_each(?) WHERE value <> '' AND NOT EXISTS \
         (SELECT 1 FROM transactions t WHERE t.txid = value AND t.status <> 'failed')",
    )
    .bind(serde_json::to_string(txids)?)
    .fetch_all(&mut *conn)
    .await?;
    if over.is_empty() {
        return Ok(None);
    }
    Ok(Some(serde_json::to_string(&over)?))
}

/// The network's own `rejected` row of each of `txids` that has ended, on the
/// write that ends it: of a payment that was being sent and was aborted, retired
/// or refused, and of what ended with another. No rule reads it.
pub(crate) async fn network_rejects_on(conn: &mut SqliteConnection, txids: &[&str]) -> Result<()> {
    let Some(over) = over_on(conn, txids).await? else {
        return Ok(());
    };
    network_rejects_of(conn, &over).await
}

/// [`network_rejects_on`] of `over`, a JSON list of payments no row stands of.
async fn network_rejects_of(conn: &mut SqliteConnection, over: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO broadcast_seen (txid, provider, status, seen_at) \
         SELECT value, ?, ?, CURRENT_TIMESTAMP FROM json_each(?) WHERE true \
         ON CONFLICT(txid, provider) DO NOTHING",
    )
    .bind(BROADCAST_PROVIDER_NETWORK)
    .bind(BROADCAST_STATUS_REJECTED)
    .bind(over)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Forget the terminal `mined` rows of `txid`, on an open connection: THE
/// ONE SANCTIONED DOWNGRADE of the ladder ([`ladder_step`] treats `mined` as
/// terminal; a `seen` or `accepted` that a later word replaces is kept beside
/// it, [`KEPT_WORD`]). It exists for exactly one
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
    /// Whom that store serves: what each write asks as it begins.
    wallet: OneWallet,
    schema: OnceCell<()>,
}

impl SqlxBroadcastMemory {
    /// Wrap one pool, used for reads and writes alike.
    pub fn new(pool: Pool<Sqlite>) -> Self {
        Self::with_pools(pool.clone(), pool)
    }

    /// Wrap a reader pool and a writer pool (`StorageSqlx`'s two pools).
    pub fn with_pools(reader: Pool<Sqlite>, writer: Pool<Sqlite>) -> Self {
        Self::of(reader, writer, OneWallet::default())
    }

    /// The memory of the store `wallet` is of.
    pub(super) fn of(reader: Pool<Sqlite>, writer: Pool<Sqlite>, wallet: OneWallet) -> Self {
        Self {
            pool: reader,
            writer,
            wallet,
            schema: OnceCell::new(),
        }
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
    async fn has_schema_on(&self, conn: &mut SqliteConnection) -> Result<bool> {
        if self.schema.initialized() {
            return Ok(true);
        }
        let tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' \
             AND name IN ('broadcast_seen', 'broadcast_prefs')",
        )
        .fetch_one(&mut *conn)
        .await?;
        Ok(tables == 2)
    }

    /// The latest word of each service about `txids`, one a service: of
    /// `provider`, by any of its names, and of the network, or of everyone when
    /// it is `None`.
    pub(super) async fn records_on(
        &self,
        conn: &mut SqliteConnection,
        provider: Option<&str>,
        txids: &[String],
    ) -> Result<Vec<BroadcastSeenRecord>> {
        if txids.is_empty() || !self.has_schema_on(conn).await? {
            return Ok(Vec::new());
        }
        let txids: Vec<&str> = txids.iter().map(String::as_str).collect();
        let Some(provider) = provider else {
            return latest_words_on(conn, &txids).await;
        };
        let names = [
            memory_name(provider),
            result_name(provider),
            BROADCAST_PROVIDER_NETWORK,
            BROADCAST_PROVIDER_CHAIN,
        ];
        Ok(one_word_a_service(
            rows_on(conn, Some(&names), &txids).await?,
        ))
    }

    /// The words by which services had `txid` end, as in the write that ends a
    /// payment, where no row of it stands: beside one that does, nothing is
    /// written. Over a pool that holds no table of a store no row can stand and
    /// no proof is checked: the words end. This crate's own ends do not call it.
    pub async fn mark_rejected(&self, txid: &str) -> Result<()> {
        self.ensure_schema().await?;
        let mut tx = super::storage_sqlx::begin_for(&self.writer, &self.wallet, None).await?;
        if is_a_store_on(&mut tx).await? {
            end_words_on(&mut tx, &[txid]).await?;
            network_rejects_on(&mut tx, &[txid]).await?;
        } else {
            let over = serde_json::to_string(&[txid])?;
            end_words_of(&mut tx, &over, "false").await?;
            network_rejects_of(&mut tx, &over).await?;
        }
        super::storage_sqlx::commit(tx).await
    }
}

#[async_trait]
impl BroadcastMemory for SqlxBroadcastMemory {
    async fn broadcast_records(
        &self,
        provider: Option<&str>,
        txids: &[String],
    ) -> Result<Vec<BroadcastSeenRecord>> {
        let mut conn = self.pool.acquire().await?;
        self.records_on(&mut conn, provider, txids).await
    }

    async fn record_broadcast_status(
        &self,
        txid: &str,
        provider: &str,
        status: &str,
    ) -> Result<()> {
        self.ensure_schema().await?;
        let mut tx = super::storage_sqlx::begin_for(&self.writer, &self.wallet, None).await?;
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
        let mut tx = super::storage_sqlx::begin_for(&self.writer, &self.wallet, None).await?;
        for txid in txids {
            record_broadcast_status_on(&mut tx, txid, provider, status).await?;
        }
        super::storage_sqlx::commit(tx).await?;
        Ok(())
    }

    async fn get_broadcast_pref(&self, key: &str) -> Result<Option<String>> {
        if !self.has_schema_on(&mut *self.pool.acquire().await?).await? {
            return Ok(None);
        }
        let row: Option<(String,)> =
            sqlx::query_as("SELECT value FROM broadcast_prefs WHERE key = ?")
                .bind(key)
                .fetch_optional(&self.pool)
                .await?;
        Ok(row.map(|(value,)| value))
    }

    async fn set_broadcast_pref(&self, key: &str, value: &str) -> Result<()> {
        self.ensure_schema().await?;
        let mut tx = super::storage_sqlx::begin_for(&self.writer, &self.wallet, None).await?;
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
    /// ([`crate::services::ladder_step`]): idempotent, `mined` terminal. A
    /// negative word replaces a `seen` or an `accepted` as the service's latest;
    /// that it said it has the transaction is kept, and holds the payment as
    /// before.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] for a word that is none of the memory's, and
    /// for a `provider` that begins `kept:`, the store's own mark of a kept word.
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
    /// of every provider when `None`: the latest word of each. That an earlier
    /// one said it has the transaction is not among them.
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
    /// not a take, which for a received payment is a node's word on.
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
            (BROADCAST_STATUS_ACCEPTED, false),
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
                    BROADCAST_STATUS_REJECTED.to_string()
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

    /// A memory made by [`SqlxBroadcastMemory::new`] over a pool with no table of
    /// a store: the words of a payment that ended end there too, the kept one
    /// goes, a `mined` one is a refusal (no checked proof can stand), and the
    /// network has its row. Another payment's words stay.
    #[tokio::test]
    async fn mark_rejected_ends_the_words_over_a_pool_of_the_memory_alone() {
        let one = sqlx::sqlite::SqlitePoolOptions::new().max_connections(1);
        let pool = one.connect("sqlite::memory:").await.unwrap();
        let memory = SqlxBroadcastMemory::new(pool.clone());
        let [txid, other] = ["ca".repeat(32), "cb".repeat(32)];
        for (txid, provider, word) in [
            (&txid, PROVIDER_ARCADE_V2, "seen"),
            (&txid, PROVIDER_ARCADE_V2, "unknown"),
            (&txid, PROVIDER_TAAL_ARC, "accepted"),
            (&txid, PROVIDER_GORILLAPOOL_ARC, "mined"),
            (&other, PROVIDER_ARCADE_V2, "seen"),
        ] {
            let told = memory.record_broadcast_status(txid, provider, word);
            told.await.unwrap();
        }
        memory.mark_rejected(&txid).await.unwrap();
        let rows = "SELECT txid, provider, status FROM broadcast_seen ORDER BY txid, provider";
        let rows: Vec<(String, String, String)> =
            sqlx::query_as(rows).fetch_all(&pool).await.unwrap();
        let mut want: Vec<(String, String, String)> = [
            PROVIDER_ARCADE_V2,
            PROVIDER_TAAL_ARC,
            PROVIDER_GORILLAPOOL_ARC,
            BROADCAST_PROVIDER_NETWORK,
        ]
        .map(|by| (txid.clone(), by.to_string(), "rejected".to_string()))
        .to_vec();
        want.push((other, PROVIDER_ARCADE_V2.to_string(), "seen".to_string()));
        want.sort();
        assert_eq!(rows, want);
    }

    /// A word that says the transaction is held stays beside every later
    /// negative one, with its time; the service's own row has the later word,
    /// the one a send reads. A second round keeps the stronger of the two.
    #[tokio::test]
    async fn a_word_that_it_is_held_is_kept_beside_a_later_one() {
        let kept = format!("{KEPT_WORD}{PROVIDER_ARCADE_V2}");
        for (first, holds) in [("seen", true), ("accepted", false)] {
            for later in ["rejected", "doubleSpend", "unknown"] {
                let storage = migrated_in_memory().await;
                let txid = "ad".repeat(32);
                let told = |word| storage.record_broadcast_status(&txid, PROVIDER_ARCADE_V2, word);
                told(first).await.unwrap();
                sqlx::query("UPDATE broadcast_seen SET seen_at = '2026-01-02 03:04:05'")
                    .execute(storage.writer())
                    .await
                    .unwrap();
                told(later).await.unwrap();
                let was = (first.to_string(), "2026-01-02 03:04:05".to_string());
                assert_eq!(row_of(&storage, &txid, &kept).await, was, "{later}");
                let own = row_of(&storage, &txid, PROVIDER_ARCADE_V2).await;
                assert_eq!(own.0, later);

                // What a send and a host read is the latest word alone.
                let ids = std::slice::from_ref(&txid);
                let read = storage.broadcast_records(None, ids).await.unwrap();
                let read: Vec<_> = read.iter().map(|r| (&*r.provider, &*r.status)).collect();
                assert_eq!(read, [(PROVIDER_ARCADE_V2, later)]);
                assert!(storage.broadcast_seen_any(ids).await.unwrap().is_empty());

                let mut conn = storage.pool().acquire().await.unwrap();
                let node = super::super::held_receipts::a_node_holds(&mut conn, &txid).await;
                assert_eq!(node.unwrap(), holds);
                drop(conn);

                // Said and refused again: the first `seen` stands.
                told("seen").await.unwrap();
                told(later).await.unwrap();
                let (word, at) = row_of(&storage, &txid, &kept).await;
                assert_eq!(word, "seen");
                assert_eq!(at == was.1, holds);

                // The payment's end keeps nothing.
                let memory = storage.sqlx_broadcast_memory();
                memory.mark_rejected(&txid).await.unwrap();
                let left: Vec<String> =
                    sqlx::query_scalar("SELECT DISTINCT status FROM broadcast_seen")
                        .fetch_all(storage.pool())
                        .await
                        .unwrap();
                assert_eq!(left, ["rejected"]);
            }
        }
    }

    /// The words the hold's SQL reads are those of the one definition, and a
    /// word that was never said to be a take keeps nothing.
    #[tokio::test]
    async fn the_held_words_are_those_of_the_one_definition() {
        use crate::storage::sqlx::held_receipts::HELD_WORDS;
        let said: Vec<String> = [
            "unknown",
            "rejected",
            "doubleSpend",
            "accepted",
            "seen",
            "mined",
        ]
        .iter()
        .filter(|word| BroadcastStatus::parse(word).unwrap().says_it_is_held())
        .map(|word| format!("'{word}'"))
        .collect();
        assert_eq!(said.join(", "), HELD_WORDS);
        // The record of an end keeps each service's latest word.
        let end = include_str!("end_record.rs");
        assert!(end.contains("latest_words_on(conn, "));

        let storage = migrated_in_memory().await;
        let txid = "ae".repeat(32);
        for word in ["handed", "rejected", "unknown", "doubleSpend"] {
            let told = storage.record_broadcast_status(&txid, PROVIDER_ARCADE_V2, word);
            told.await.unwrap();
        }
        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM broadcast_seen")
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(rows, 1);
    }

    /// A build that knows no kept rows marked every row of the payment
    /// `rejected`, the kept one too. What the service says from then on is
    /// kept as if no word had been.
    #[tokio::test]
    async fn a_word_is_kept_over_a_kept_row_that_does_not_say_held() {
        let kept = format!("{KEPT_WORD}{PROVIDER_ARCADE_V2}");
        for (first, holds) in [("seen", true), ("accepted", false)] {
            for left in ["rejected", "unknown", "doubleSpend", "handed"] {
                let storage = migrated_in_memory().await;
                let txid = "af".repeat(32);
                for provider in [PROVIDER_ARCADE_V2, &kept] {
                    let row =
                        "INSERT INTO broadcast_seen (txid, provider, status) VALUES (?, ?, ?)";
                    let row = sqlx::query(row).bind(&txid).bind(provider).bind(left);
                    row.execute(storage.writer()).await.unwrap();
                }
                // A bare `accepted` lifts no negative word (the ladder).
                if first == "accepted" {
                    sqlx::query("UPDATE broadcast_seen SET status = 'accepted' WHERE provider = ?")
                        .bind(PROVIDER_ARCADE_V2)
                        .execute(storage.writer())
                        .await
                        .unwrap();
                }
                for word in [first, "rejected"] {
                    let told = storage.record_broadcast_status(&txid, PROVIDER_ARCADE_V2, word);
                    told.await.unwrap();
                }
                let case = format!("{first} over {left}");
                assert_eq!(row_of(&storage, &txid, &kept).await.0, first, "{case}");
                let mut conn = storage.pool().acquire().await.unwrap();
                let word = super::super::abort_action::stored_accepting_word(&mut conn, &txid);
                assert!(word.await.unwrap().is_some(), "{case}: the hold stands");
                let node = super::super::held_receipts::a_node_holds(&mut conn, &txid).await;
                assert_eq!(node.unwrap(), holds, "{case}");
            }
        }
    }

    /// A name that reads as a kept word is no service's: refused, by its type
    /// and with the name in the text, for every word and by every door, and
    /// nothing is written.
    #[tokio::test]
    async fn a_service_named_as_a_kept_word_is_refused() {
        let storage = migrated_in_memory().await;
        let txids = ["b0".repeat(32)];
        let memory = storage.sqlx_broadcast_memory();
        for name in ["kept:", "kept:ArcadeV2"] {
            for word in ["handed", "unknown", "rejected", "accepted", "seen", "mined"] {
                for told in [
                    storage.record_broadcast_status(&txids[0], name, word).await,
                    memory
                        .record_broadcast_status_many(name, word, &txids)
                        .await,
                ] {
                    let refused = told.unwrap_err();
                    let by_type = matches!(refused, Error::InvalidArgument(_));
                    assert!(by_type, "{name} {word}: {refused:?}");
                    assert!(
                        refused.to_string().contains(&format!("'{name}'")),
                        "{refused}"
                    );
                }
            }
        }
        let rows = "SELECT COUNT(*) FROM broadcast_seen";
        let rows: i64 = sqlx::query_scalar(rows)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(rows, 0);
        // The mark is the beginning alone.
        for name in ["Kept", "a kept:one"] {
            let told = storage.record_broadcast_status(&txids[0], name, "seen");
            told.await.unwrap();
        }
    }

    /// Of two transactions a service calls mined, ended: the word of the one
    /// whose proof this store checked stays, the other's is a refusal.
    #[tokio::test]
    async fn an_end_leaves_a_mined_word_only_beside_a_checked_proof() {
        let storage = migrated_in_memory().await;
        let [checked, unchecked] = ["c1".repeat(32), "c2".repeat(32)];
        for txid in [&checked, &unchecked] {
            let told = storage.record_broadcast_status(txid, "a service", "mined");
            told.await.unwrap();
            let proof = "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, \
                         merkle_path, raw_tx) VALUES (?1, 900000, 0, ?1, ?1, x'00', x'00')";
            let sent = sqlx::query(proof).bind(txid).execute(storage.writer());
            sent.await.unwrap();
        }
        let check = "INSERT INTO proof_root_checks (txid, height, merkle_root) \
                     VALUES (?1, 900000, ?1)";
        let sent = sqlx::query(check).bind(&checked).execute(storage.writer());
        sent.await.unwrap();

        let mut tx = storage.write_tx().await.unwrap();
        let both = [checked.as_str(), unchecked.as_str()];
        end_words_on(&mut tx, &both).await.unwrap();
        super::super::storage_sqlx::commit(tx).await.unwrap();
        for (txid, want) in [(&checked, "mined"), (&unchecked, "rejected")] {
            let word =
                "SELECT status FROM broadcast_seen WHERE txid = ? AND provider = 'a service'";
            let word: String = sqlx::query_scalar(word)
                .bind(txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
            assert_eq!(word, want);
        }
    }
}
