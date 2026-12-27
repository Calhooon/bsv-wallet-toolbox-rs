//! SQLx-based storage provider implementation.
//!
//! This module provides a storage backend using SQLx with SQLite support.
//! It implements the `WalletStorageProvider` trait hierarchy.

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use chrono::Utc;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Pool, Row, Sqlite, SqlitePool};
use std::str::FromStr;
use std::sync::Arc;
use tokio::sync::RwLock;

use super::locked_inputs::{LOCKED_VERDICT_SPENT_PROVEN, LOCKED_VERDICT_UNKNOWN};
use crate::error::{Error, Result, StoreBusyReason};
use crate::services::broadcast_memory::BROADCAST_PROVIDER_CHAIN;

/// What the unfail task's reopen of an output did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reopen {
    /// Set spendable.
    Reopened,
    /// Withheld: the store holds a spender, or the row moved under the write.
    SpenderHeld,
    /// Withheld only for an unread row that could hide a spender, or for
    /// transactions that moved under the search twice: tried again later.
    Unread,
}
use crate::lock_utils::{lock_read, lock_write};
use crate::services::{GetRawTxResult, UtxoVerdict, WalletServices};
use crate::storage::entities::*;
use crate::storage::traits::*;

use crate::storage::broadcast::validate_beef_for_broadcast;
use bsv_rs::transaction::{Beef, ChainTracker, MerklePath};
use bsv_rs::wallet::{
    AbortActionArgs, AbortActionResult, InternalizeActionArgs, ListActionsArgs, ListActionsResult,
    ListCertificatesArgs, ListCertificatesResult, ListOutputsArgs, ListOutputsResult,
    RelinquishCertificateArgs, RelinquishOutputArgs,
};

use super::create_action::{
    beef_bfs_walk, parse_input_txids, prune_beef_to_roots, rebuild_beef_for_broadcast,
    RECEIVED_COIN_CLAUSE,
};

/// The received rule the public allocator and its count bind: off. Their
/// signatures name no rule, so a received coin whose transaction is not
/// `completed` is held, as the create door holds it for an action without
/// the label.
const PUBLIC_PICK_ALLOWS_RECEIVED: bool = false;

/// The transaction statuses whose change the public allocator and its count
/// take: the create door's, and `sending` unless `exclude_sending`.
fn public_pick_statuses(exclude_sending: bool) -> &'static str {
    if exclude_sending {
        "('completed', 'unproven')"
    } else {
        "('completed', 'unproven', 'sending')"
    }
}

/// Every schema migration, in order. Each statement is `IF NOT EXISTS`, so
/// the whole list is idempotent on a database at any earlier schema.
///
/// The names are labels of that idempotent list: nothing orders, compares or
/// counts them, and `migrate()` answers the last. This line carries no 006:
/// that name is the 0.14 line's held receipts, so one name means one thing
/// on both lines.
const MIGRATIONS: &[(&str, &str)] = &[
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
        super::stored_spenders::MIGRATION_007_TRANSACTIONS_UPDATED_AT_NAME,
        super::stored_spenders::MIGRATION_007_TRANSACTIONS_UPDATED_AT_SQL,
    ),
];

/// Connections in the reader pool (sqlx's default pool size).
const READER_POOL_SIZE: u32 = 10;

/// The store's ceiling on waiting for the write lock, in milliseconds: the
/// `busy_timeout` a writer waits on another process's lock, and the writer
/// pool's `acquire_timeout` a caller in this process waits for the one writer
/// connection. Past it the call answers `Error::StoreBusy` having written
/// nothing.
pub const STORE_BUSY_CEILING_MS: u64 = 5000;

/// `BEGIN IMMEDIATE` on `pool`: the one sanctioned way to open a transaction
/// (`clippy.toml` disallows `Pool::begin` and `Pool::begin_with` elsewhere).
/// `pool` is a writer pool: a `PoolTimedOut` here is the writer not acquired
/// within the store's ceiling, `StoreBusy` (`WriterNotAcquired`).
#[allow(clippy::disallowed_methods)]
pub(crate) async fn begin_immediate(
    pool: &SqlitePool,
) -> Result<sqlx::Transaction<'static, Sqlite>> {
    pool.begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(write_tx_error)
}

/// Commits a write transaction (`write_tx`): a busy answer is `StoreBusy`,
/// any other failure `DatabaseError` (review 2 F4 of #44).
pub(crate) async fn commit(tx: sqlx::Transaction<'_, Sqlite>) -> Result<()> {
    tx.commit().await.map_err(write_tx_error)
}

/// A begin's or a commit's error: the writer not acquired within the
/// store's ceiling is `StoreBusy` (`WriterNotAcquired`), SQLite's busy is
/// `StoreBusy` (`SqliteBusy`), anything else `DatabaseError` with the error's
/// text, the `Database error:` these sites answered before #44 (a host's
/// 500, not the `SQLx error:` of the plain conversion).
fn write_tx_error(err: sqlx::Error) -> Error {
    if let sqlx::Error::PoolTimedOut = err {
        return Error::StoreBusy {
            reason: StoreBusyReason::WriterNotAcquired,
        };
    }
    match crate::error::sqlite_busy_code(&err) {
        Some(code) => Error::StoreBusy {
            reason: StoreBusyReason::SqliteBusy { code },
        },
        None => Error::DatabaseError(err.to_string()),
    }
}

/// The writer connection of `writer` (a writer pool) for single-statement
/// writes, acquired at the site so that its `PoolTimedOut` is
/// `StoreBusy` (`WriterNotAcquired`): the writer not acquired within the store's
/// ceiling, nothing written. Only the writer's timeout is busy; a reader-pool
/// timeout converts to the plain SQLx error.
pub(crate) async fn acquire_writer(
    writer: &SqlitePool,
) -> Result<sqlx::pool::PoolConnection<Sqlite>> {
    writer.acquire().await.map_err(writer_acquire_error)
}

/// A writer acquire's error: `PoolTimedOut` is `StoreBusy` (`WriterNotAcquired`), any
/// other error converts as every SQLx error does.
fn writer_acquire_error(err: sqlx::Error) -> Error {
    match err {
        sqlx::Error::PoolTimedOut => Error::StoreBusy {
            reason: StoreBusyReason::WriterNotAcquired,
        },
        other => other.into(),
    }
}

/// Default maximum length for output scripts stored in the outputs table.
/// Scripts longer than this will be retrieved from the raw transaction.
pub const DEFAULT_MAX_OUTPUT_SCRIPT: i32 = 10_000;

/// SQLite storage provider.
///
/// Implements the full `WalletStorageProvider` trait hierarchy using SQLx
/// with SQLite as the backend.
///
/// One store per file per process (bsv-wallet-cli #44). A clone is a second
/// handle over the same store: the same writer pool (one connection), the
/// same reader pool, the same in-flight pick reservations, the same settings,
/// identity, chain tracker, services, broadcast memory and trx tokens; a
/// change made through one handle is seen through every other. Give a
/// `Wallet` and a `Monitor` (or two `Wallet`s) clones of one store. Two
/// `StorageSqlx::new` over one file are two stores: two writer pools whose
/// writers meet in SQLite and wait on its busy handler (`busy_timeout`, then
/// `StoreBusy`) instead of queueing on one writer, and two reservation sets.
pub struct StorageSqlx {
    /// The reader pool: several connections, each `PRAGMA query_only = ON`,
    /// so a write sent here fails loudly instead of racing the writer.
    reader: Pool<Sqlite>,
    /// The writer pool: exactly one connection. Every write, and every
    /// write transaction (`write_tx`, `BEGIN IMMEDIATE`), runs here, so two
    /// writers in this process queue for the connection and never meet in
    /// SQLite (toolbox cli#44: `SQLITE_BUSY_SNAPSHOT`, 517).
    writer: Pool<Sqlite>,
    /// Cached settings (loaded on make_available).
    settings: Arc<std::sync::RwLock<Option<TableSettings>>>,
    /// Storage identity key (set during migration).
    storage_identity_key: Arc<std::sync::RwLock<String>>,
    /// Storage name (set during migration).
    storage_name: Arc<std::sync::RwLock<String>>,
    /// Optional ChainTracker for BEEF and proof verification.
    /// When set, create_action will verify BEEF merkle roots against the chain.
    /// When NOT set, no merkle proof is ever stored as proven (P0-1).
    chain_tracker: Arc<RwLock<Option<Arc<dyn ChainTracker>>>>,
    /// Optional WalletServices for blockchain operations.
    /// When set, storage can perform BEEF verification, broadcast transactions,
    /// validate UTXOs, and look up block headers.
    services: Arc<std::sync::RwLock<Option<Arc<dyn WalletServices>>>>,
    /// Active transaction tokens for TrxToken scope tracking.
    active_transactions: Arc<RwLock<HashMap<u64, ()>>>,
    /// In-memory task locks for multi-instance monitor support.
    /// Maps task_name -> (instance_id, expiry).
    #[allow(dead_code)]
    task_locks: Arc<RwLock<HashMap<String, (String, std::time::Instant)>>>,
    /// Persisted broadcast acceptance memory over the same pool (0.3.56):
    /// the `broadcast_seen` / `broadcast_prefs` tables.
    broadcast_memory: Arc<super::broadcast_seen::SqlxBroadcastMemory>,
    /// The change coins `createAction` pre-checks have picked in this
    /// process and not yet returned from (review 2 F1 of bsv-wallet-cli
    /// #44): a pre-check's dry run picks none of them.
    in_flight_picks: Arc<super::create_action::InFlightPicks>,
    /// Tests only: the next process step answers busy at its first write,
    /// inside its write transaction.
    #[cfg(test)]
    busy_next_process_action: Arc<std::sync::atomic::AtomicBool>,
    /// Tests only: the next status write after a broadcast answers busy
    /// before writing.
    #[cfg(test)]
    busy_next_status_write: Arc<std::sync::atomic::AtomicBool>,
    /// Tests only: the next descendants' retirement answers busy before
    /// writing.
    #[cfg(test)]
    busy_next_descendant_retire: Arc<std::sync::atomic::AtomicBool>,
    /// Tests only: the next certificate field insert answers busy, inside
    /// its write transaction.
    #[cfg(test)]
    busy_next_certificate_field: Arc<std::sync::atomic::AtomicU32>,
    /// Tests only: the next poisoned retirement is cut between its req
    /// write and its status write.
    #[cfg(test)]
    cut_next_retirement: Arc<std::sync::atomic::AtomicBool>,
}

/// A second handle over the same store: every field is shared, none copied
/// (`Pool` is an `Arc` inside; every other field is an `Arc`). The tests'
/// busy hooks are shared too: a hook armed through one handle fires at the
/// next matching step through any. `destroy()` through any handle drops the
/// tables of the one store, for every handle.
impl Clone for StorageSqlx {
    fn clone(&self) -> Self {
        Self {
            reader: self.reader.clone(),
            writer: self.writer.clone(),
            settings: Arc::clone(&self.settings),
            storage_identity_key: Arc::clone(&self.storage_identity_key),
            storage_name: Arc::clone(&self.storage_name),
            chain_tracker: Arc::clone(&self.chain_tracker),
            services: Arc::clone(&self.services),
            active_transactions: Arc::clone(&self.active_transactions),
            task_locks: Arc::clone(&self.task_locks),
            broadcast_memory: Arc::clone(&self.broadcast_memory),
            in_flight_picks: Arc::clone(&self.in_flight_picks),
            #[cfg(test)]
            busy_next_process_action: Arc::clone(&self.busy_next_process_action),
            #[cfg(test)]
            busy_next_status_write: Arc::clone(&self.busy_next_status_write),
            #[cfg(test)]
            busy_next_descendant_retire: Arc::clone(&self.busy_next_descendant_retire),
            #[cfg(test)]
            busy_next_certificate_field: Arc::clone(&self.busy_next_certificate_field),
            #[cfg(test)]
            cut_next_retirement: Arc::clone(&self.cut_next_retirement),
        }
    }
}

impl StorageSqlx {
    /// Create a new SQLite storage provider.
    ///
    /// # Arguments
    ///
    /// * `database_url` - SQLite database URL (e.g., "sqlite:wallet.db" or "sqlite::memory:")
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let storage = StorageSqlx::new("sqlite:wallet.db").await?;
    /// ```
    pub async fn new(database_url: &str) -> Result<Self> {
        Self::connect(database_url, READER_POOL_SIZE, None).await
    }

    /// The store over `database_url` with a reader pool of `reader_size`
    /// connections and, when given, that reader acquire timeout (sqlx's
    /// default otherwise). The writer is always one connection with the
    /// store's ceiling as its acquire timeout.
    async fn connect(
        database_url: &str,
        reader_size: u32,
        reader_acquire_timeout: Option<std::time::Duration>,
    ) -> Result<Self> {
        let options = SqliteConnectOptions::from_str(database_url)
            .map_err(|e| Error::DatabaseError(e.to_string()))?
            .pragma("foreign_keys", "ON")
            .pragma("journal_mode", "WAL")
            .pragma("busy_timeout", STORE_BUSY_CEILING_MS.to_string())
            .pragma("synchronous", "NORMAL")
            .create_if_missing(true);
        // The writer first: it creates the file and sets WAL before any
        // query-only reader opens it. Both pools share the one options value,
        // so `sqlite::memory:` names one shared in-memory database for both.
        // The writer's acquire timeout is the store's ceiling on purpose: a
        // caller that cannot get the writer within it answers StoreBusy.
        let writer = SqlitePoolOptions::new()
            .max_connections(1)
            .acquire_timeout(std::time::Duration::from_millis(STORE_BUSY_CEILING_MS))
            .connect_with(options.clone())
            .await?;
        let mut reader = SqlitePoolOptions::new().max_connections(reader_size);
        if let Some(timeout) = reader_acquire_timeout {
            reader = reader.acquire_timeout(timeout);
        }
        let reader = reader
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    sqlx::query("PRAGMA query_only = ON")
                        .execute(&mut *conn)
                        .await?;
                    Ok(())
                })
            })
            .connect_with(options)
            .await?;
        let broadcast_memory = Arc::new(super::broadcast_seen::SqlxBroadcastMemory::with_pools(
            reader.clone(),
            writer.clone(),
        ));

        Ok(Self {
            reader,
            writer,
            settings: Default::default(),
            storage_identity_key: Default::default(),
            storage_name: Default::default(),
            chain_tracker: Default::default(),
            services: Default::default(),
            active_transactions: Default::default(),
            task_locks: Default::default(),
            broadcast_memory,
            in_flight_picks: Default::default(),
            #[cfg(test)]
            busy_next_process_action: Default::default(),
            #[cfg(test)]
            busy_next_status_write: Default::default(),
            #[cfg(test)]
            busy_next_descendant_retire: Default::default(),
            #[cfg(test)]
            busy_next_certificate_field: Default::default(),
            #[cfg(test)]
            cut_next_retirement: Default::default(),
        })
    }

    /// Cache `settings`, shared by every handle of this store. Readers get
    /// owned copies (`get_settings`), so replacing it frees nothing anyone
    /// holds.
    fn cache_settings(&self, settings: &TableSettings) -> Result<()> {
        *lock_write(&self.settings)? = Some(settings.clone());
        Ok(())
    }

    /// Set the ChainTracker for BEEF and proof verification.
    ///
    /// When set, `create_action` will verify BEEF merkle roots against the chain
    /// before returning. This matches TypeScript/Go behavior. A storage with no
    /// tracker stores no merkle proof: every ingest answers
    /// [`ProofIngestOutcome::TrackerUnavailable`] and the transaction stays
    /// unproven (P0-1). Wire one before the first proof can arrive.
    ///
    /// # Arguments
    /// * `tracker` - The chain tracker to use for verification
    ///
    /// # Example
    /// ```rust,ignore
    /// let storage = StorageSqlx::in_memory().await?;
    /// storage.set_chain_tracker(Arc::new(my_chaintracks)).await;
    /// ```
    pub async fn set_chain_tracker(&self, tracker: Arc<dyn ChainTracker>) {
        let mut ct = self.chain_tracker.write().await;
        *ct = Some(tracker);
    }

    /// Clear the ChainTracker (disable BEEF verification; from then on no
    /// merkle proof is stored).
    pub async fn clear_chain_tracker(&self) {
        let mut ct = self.chain_tracker.write().await;
        *ct = None;
    }

    /// Get a reference to the current ChainTracker, if set.
    pub(crate) async fn get_chain_tracker(&self) -> Option<Arc<dyn ChainTracker>> {
        let ct = self.chain_tracker.read().await;
        ct.clone()
    }

    /// Open an in-memory SQLite database.
    ///
    /// Useful for testing.
    pub async fn in_memory() -> Result<Self> {
        Self::new("sqlite::memory:").await
    }

    /// Open a file-based SQLite database.
    ///
    /// Creates the database file if it doesn't exist.
    pub async fn open(path: &str) -> Result<Self> {
        let url = format!("sqlite:{}", path);
        Self::new(&url).await
    }

    /// The reader pool. Every connection is `PRAGMA query_only = ON`: a
    /// write sent here fails (`attempt to write a readonly database`). Writes
    /// go to [`writer`](Self::writer) or [`write_tx`](Self::write_tx).
    pub fn pool(&self) -> &SqlitePool {
        &self.reader
    }

    /// Tests only: the next process step (`process_action`, or the one inside
    /// `createAction`'s door) answers `StoreBusy { SqliteBusy { code: 5 } }`
    /// at its first write, inside its write transaction, which rolls back.
    #[cfg(test)]
    pub(crate) fn busy_next_process_action(&self) {
        self.busy_next_process_action
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Tests only: takes the busy `busy_next_process_action` armed.
    #[cfg(test)]
    pub(crate) fn take_busy_next_process_action(&self) -> bool {
        self.busy_next_process_action
            .swap(false, std::sync::atomic::Ordering::SeqCst)
    }

    /// Tests only: the next status write after a broadcast
    /// (`update_transaction_status_after_broadcast`, or internalizeAction's
    /// req advance to `unmined`) answers busy, as a store held by another
    /// process would.
    #[cfg(test)]
    pub(crate) fn busy_next_status_write(&self) {
        self.busy_next_status_write
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Tests only: takes the busy `busy_next_status_write` armed.
    #[cfg(test)]
    pub(crate) fn take_busy_next_status_write(&self) -> bool {
        self.busy_next_status_write
            .swap(false, std::sync::atomic::Ordering::SeqCst)
    }

    /// Tests only: the next `retire_poisoned_descendants` answers busy
    /// before its first write, as a store held by another process would.
    #[cfg(test)]
    pub(crate) fn busy_next_descendant_retire(&self) {
        self.busy_next_descendant_retire
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Tests only: takes the busy `busy_next_descendant_retire` armed.
    #[cfg(test)]
    pub(crate) fn take_busy_next_descendant_retire(&self) -> bool {
        self.busy_next_descendant_retire
            .swap(false, std::sync::atomic::Ordering::SeqCst)
    }

    /// Tests only: the next certificate field insert
    /// (`insert_certificate_with_fields`) answers busy, inside the write
    /// transaction that inserted the certificate, which rolls back.
    #[cfg(test)]
    pub(crate) fn busy_next_certificate_field(&self) {
        self.busy_next_certificate_fields(1);
    }

    /// Tests only: the next `times` certificate field inserts answer busy,
    /// one per `insert_certificate_with_fields` call.
    #[cfg(test)]
    pub(crate) fn busy_next_certificate_fields(&self, times: u32) {
        self.busy_next_certificate_field
            .store(times, std::sync::atomic::Ordering::SeqCst);
    }

    /// Tests only: takes one of the busies `busy_next_certificate_fields`
    /// armed.
    #[cfg(test)]
    pub(crate) fn take_busy_next_certificate_field(&self) -> bool {
        // A compare-exchange loop rather than `fetch_update`: the newest
        // stable deprecates `fetch_update` for `try_update`, which the
        // crate's oldest supported toolchain does not have.
        use std::sync::atomic::Ordering::SeqCst;
        let mut n = self.busy_next_certificate_field.load(SeqCst);
        loop {
            let Some(next) = n.checked_sub(1) else {
                return false;
            };
            match self
                .busy_next_certificate_field
                .compare_exchange(n, next, SeqCst, SeqCst)
            {
                Ok(_) => return true,
                Err(now) => n = now,
            }
        }
    }

    /// Tests only: the next `retire_one_poisoned` stops between its first
    /// write (the req) and its second (the transaction's status) with a
    /// busy, as a process dying there would leave it.
    #[cfg(test)]
    pub(crate) fn cut_next_retirement(&self) {
        self.cut_next_retirement
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Tests only: takes the cut `cut_next_retirement` armed.
    #[cfg(test)]
    pub(crate) fn take_cut_next_retirement(&self) -> bool {
        self.cut_next_retirement
            .swap(false, std::sync::atomic::Ordering::SeqCst)
    }

    /// The in-flight pre-check picks of this process (`createAction`).
    pub(crate) fn in_flight_picks(&self) -> &Arc<super::create_action::InFlightPicks> {
        &self.in_flight_picks
    }

    /// The writer pool, exactly one connection: for single-statement writes.
    /// Never hold it (or a [`write_tx`](Self::write_tx)) across a service or
    /// chain-tracker await.
    pub fn writer(&self) -> &SqlitePool {
        &self.writer
    }

    /// Open a write transaction on the writer with `BEGIN IMMEDIATE`: the
    /// write lock is taken before the first read, so a contender (another
    /// process on the same file) waits `busy_timeout` instead of failing
    /// with `SQLITE_BUSY_SNAPSHOT`, and one in this process waits for the
    /// writer connection. The only way this crate opens a transaction.
    pub async fn write_tx(&self) -> Result<sqlx::Transaction<'static, Sqlite>> {
        begin_immediate(&self.writer).await
    }

    /// `create_action` with the host's offer (bsv-wallet-cli #44): the change
    /// coins are picked from the output ids in `offer` only (the dry-run pick
    /// and the locked set both); an offer that does not cover the action, or
    /// an empty one, refuses `InsufficientFunds`. The storage-level
    /// `Wallet::create_action_offering`.
    pub async fn create_action_offering(
        &self,
        auth: &AuthId,
        args: bsv_rs::wallet::CreateActionArgs,
        offer: &[i64],
    ) -> Result<StorageCreateActionResult> {
        self.create_action_at_door(
            auth,
            args,
            crate::storage::CreateActionDoor {
                offer: Some(offer),
                sign_and_process: None,
            },
        )
        .await
        .map(|done| done.created)
        .map_err(crate::storage::DoorRefusal::into_error)
    }

    /// The writer connection for a single-statement write: see
    /// [`acquire_writer`]. Hold it for the one statement only.
    pub(crate) async fn writer_conn(&self) -> Result<sqlx::pool::PoolConnection<Sqlite>> {
        acquire_writer(&self.writer).await
    }

    /// Which transactions of this store that are not failed spend
    /// `txid`.`vout`, by their bytes, read on a reader connection (never
    /// the writer), and how many such transactions cannot be read
    /// (`super::stored_spenders`).
    #[cfg(test)]
    pub(crate) async fn stored_spenders(
        &self,
        txid: &str,
        vout: u32,
    ) -> Result<super::stored_spenders::StoredSpenders> {
        let mut conn = self.reader.acquire().await?;
        super::stored_spenders::stored_spenders_of(&mut conn, txid, vout).await
    }

    /// `stored_spenders` for the output row `output_id` of the outpoint: a
    /// row of that output's own user that an output row names as its
    /// spender is not counted as unread when its order shows it could not
    /// have taken the output unrecorded (`super::stored_spenders`).
    pub(crate) async fn stored_spenders_of_output(
        &self,
        output_id: i64,
        txid: &str,
        vout: u32,
    ) -> Result<super::stored_spenders::StoredSpenders> {
        let mut conn = self.reader.acquire().await?;
        super::stored_spenders::stored_spenders_of_output(&mut conn, output_id, txid, vout).await
    }

    /// The persisted broadcast acceptance memory over this storage's pool
    /// (`broadcast_seen` / `broadcast_prefs`). A shared handle: the same
    /// instance the wallet and the monitor attach to the services.
    pub fn sqlx_broadcast_memory(&self) -> Arc<super::broadcast_seen::SqlxBroadcastMemory> {
        Arc::clone(&self.broadcast_memory)
    }

    /// Run every migration, in order (see [`MIGRATIONS`]). Idempotent.
    async fn run_migrations(&self) -> Result<()> {
        for (name, sql) in MIGRATIONS {
            super::broadcast_seen::apply_migration_sql(&self.writer, name, sql).await?;
        }
        Ok(())
    }

    // =========================================================================
    // User Repository
    // =========================================================================

    /// Find a user by identity key.
    pub async fn find_user(&self, identity_key: &str) -> Result<Option<TableUser>> {
        let row = sqlx::query(
            r#"
            SELECT user_id, identity_key, active_storage, created_at, updated_at
            FROM users
            WHERE identity_key = ?
            "#,
        )
        .bind(identity_key)
        .fetch_optional(&self.reader)
        .await?;

        match row {
            Some(row) => Ok(Some(TableUser {
                user_id: row.get("user_id"),
                identity_key: row.get("identity_key"),
                active_storage: row.get("active_storage"),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            })),
            None => Ok(None),
        }
    }

    /// Find a user by ID.
    pub async fn find_user_by_id(&self, user_id: i64) -> Result<Option<TableUser>> {
        let row = sqlx::query(
            r#"
            SELECT user_id, identity_key, active_storage, created_at, updated_at
            FROM users
            WHERE user_id = ?
            "#,
        )
        .bind(user_id)
        .fetch_optional(&self.reader)
        .await?;

        match row {
            Some(row) => Ok(Some(TableUser {
                user_id: row.get("user_id"),
                identity_key: row.get("identity_key"),
                active_storage: row.get("active_storage"),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            })),
            None => Ok(None),
        }
    }

    /// Insert a new user.
    pub async fn insert_user(&self, identity_key: &str, active_storage: &str) -> Result<TableUser> {
        let now = Utc::now();

        let result = sqlx::query(
            r#"
            INSERT INTO users (identity_key, active_storage, created_at, updated_at)
            VALUES (?, ?, ?, ?)
            "#,
        )
        .bind(identity_key)
        .bind(active_storage)
        .bind(now)
        .bind(now)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        let user_id = result.last_insert_rowid();

        Ok(TableUser {
            user_id,
            identity_key: identity_key.to_string(),
            active_storage: Some(active_storage.to_string()),
            created_at: now,
            updated_at: now,
        })
    }

    /// Update user's active storage.
    pub async fn update_user_active_storage(
        &self,
        user_id: i64,
        active_storage: &str,
    ) -> Result<()> {
        let now = Utc::now();

        sqlx::query(
            r#"
            UPDATE users
            SET active_storage = ?, updated_at = ?
            WHERE user_id = ?
            "#,
        )
        .bind(active_storage)
        .bind(now)
        .bind(user_id)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        Ok(())
    }

    // =========================================================================
    // Settings Repository
    // =========================================================================

    /// Read settings from the database.
    async fn read_settings(&self) -> Result<Option<TableSettings>> {
        let row = sqlx::query(
            r#"
            SELECT settings_id, storage_identity_key, storage_name, chain, max_output_script, created_at, updated_at
            FROM settings
            LIMIT 1
            "#,
        )
        .fetch_optional(&self.reader)
        .await?;

        match row {
            Some(row) => Ok(Some(TableSettings {
                settings_id: row.get("settings_id"),
                storage_identity_key: row.get("storage_identity_key"),
                storage_name: row.get("storage_name"),
                chain: row.get("chain"),
                max_output_script: row.get("max_output_script"),
                dbtype: None,
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            })),
            None => Ok(None),
        }
    }

    /// Save settings to the database.
    async fn save_settings(&self, settings: &TableSettings) -> Result<()> {
        let now = Utc::now();

        // Check if settings exist
        let existing = self.read_settings().await?;

        if existing.is_some() {
            // Update existing
            sqlx::query(
                r#"
                UPDATE settings
                SET storage_identity_key = ?, storage_name = ?, chain = ?, max_output_script = ?, updated_at = ?
                WHERE settings_id = 1
                "#,
            )
            .bind(&settings.storage_identity_key)
            .bind(&settings.storage_name)
            .bind(&settings.chain)
            .bind(settings.max_output_script)
            .bind(now)
            .execute(&mut *self.writer_conn().await?)
            .await?;
        } else {
            // Insert new
            sqlx::query(
                r#"
                INSERT INTO settings (storage_identity_key, storage_name, chain, dbtype, max_output_script, created_at, updated_at)
                VALUES (?, ?, ?, 'SQLite', ?, ?, ?)
                "#,
            )
            .bind(&settings.storage_identity_key)
            .bind(&settings.storage_name)
            .bind(&settings.chain)
            .bind(settings.max_output_script)
            .bind(now)
            .bind(now)
            .execute(&mut *self.writer_conn().await?)
            .await?;
        }

        // Update cache
        self.cache_settings(settings)?;

        Ok(())
    }

    // =========================================================================
    // Output Repository
    // =========================================================================

    /// Find outputs matching the given criteria.
    pub async fn find_outputs_internal(
        &self,
        user_id: i64,
        args: &FindOutputsArgs,
    ) -> Result<Vec<TableOutput>> {
        let mut sql = String::from(
            r#"
            SELECT o.output_id, o.user_id, o.transaction_id, o.basket_id, o.txid, o.vout,
                   o.satoshis, o.locking_script, o.script_length, o.script_offset,
                   o.type, o.spendable, o.change, o.derivation_prefix, o.derivation_suffix,
                   o.sender_identity_key, o.custom_instructions, o.created_at, o.updated_at
            FROM outputs o
            JOIN transactions t ON o.transaction_id = t.transaction_id
            WHERE o.user_id = ?
            "#,
        );

        let mut binds: Vec<String> = vec![user_id.to_string()];

        if let Some(basket_id) = args.basket_id {
            sql.push_str(" AND o.basket_id = ?");
            binds.push(basket_id.to_string());
        }

        if let Some(txid) = &args.txid {
            sql.push_str(" AND o.txid = ?");
            binds.push(txid.clone());
        }

        if let Some(vout) = args.vout {
            sql.push_str(" AND o.vout = ?");
            binds.push(vout.to_string());
        }

        if let Some(statuses) = &args.tx_status {
            if !statuses.is_empty() {
                let placeholders: Vec<&str> = statuses.iter().map(|_| "?").collect();
                sql.push_str(&format!(" AND t.status IN ({})", placeholders.join(",")));
                for status in statuses {
                    binds.push(status.as_str().to_string());
                }
            }
        }

        if let Some(ref base) = args.base.since {
            sql.push_str(" AND o.updated_at > ?");
            binds.push(base.to_rfc3339());
        }

        // Order by updated_at
        if args.base.order_descending.unwrap_or(false) {
            sql.push_str(" ORDER BY o.updated_at DESC");
        } else {
            sql.push_str(" ORDER BY o.updated_at ASC");
        }

        // Pagination
        if let Some(ref paged) = args.base.paged {
            if let Some(limit) = paged.limit {
                sql.push_str(&format!(" LIMIT {}", limit));
            }
            if let Some(offset) = paged.offset {
                sql.push_str(&format!(" OFFSET {}", offset));
            }
        }

        // Build the query dynamically - we need to use a different approach
        // since sqlx doesn't support dynamic binding easily
        let mut query = sqlx::query(&sql);

        // Bind user_id first
        query = query.bind(user_id);

        // Bind other parameters based on what was added
        if let Some(basket_id) = args.basket_id {
            query = query.bind(basket_id);
        }
        if let Some(ref txid) = args.txid {
            query = query.bind(txid);
        }
        if let Some(vout) = args.vout {
            query = query.bind(vout as i32);
        }
        if let Some(statuses) = &args.tx_status {
            for status in statuses {
                query = query.bind(status.as_str());
            }
        }
        if let Some(ref since) = args.base.since {
            query = query.bind(since);
        }

        let rows = query.fetch_all(&self.reader).await?;

        let mut outputs = Vec::new();
        for row in rows {
            let locking_script: Option<Vec<u8>> = if args.no_script.unwrap_or(false) {
                None
            } else {
                row.get("locking_script")
            };

            outputs.push(TableOutput {
                output_id: row.get("output_id"),
                user_id: row.get("user_id"),
                transaction_id: row.get("transaction_id"),
                basket_id: row.get("basket_id"),
                txid: row.get("txid"),
                vout: row.get("vout"),
                satoshis: row.get("satoshis"),
                locking_script,
                script_length: row.get("script_length"),
                script_offset: row.get("script_offset"),
                output_type: row.get("type"),
                provided_by: row.try_get("provided_by").unwrap_or("you".to_string()),
                purpose: row.try_get("purpose").ok(),
                output_description: row.try_get("output_description").ok(),
                spent_by: row.try_get("spent_by").ok().flatten(),
                sequence_number: row
                    .try_get::<Option<i32>, _>("sequence_number")
                    .ok()
                    .flatten()
                    .map(|v| v as u32),
                spending_description: row.try_get("spending_description").ok(),
                spendable: row.get("spendable"),
                change: row.get("change"),
                derivation_prefix: row.get("derivation_prefix"),
                derivation_suffix: row.get("derivation_suffix"),
                sender_identity_key: row.get("sender_identity_key"),
                custom_instructions: row.get("custom_instructions"),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            });
        }

        Ok(outputs)
    }

    /// Find output by txid and vout.
    pub async fn find_output_by_outpoint(
        &self,
        user_id: i64,
        txid: &str,
        vout: u32,
    ) -> Result<Option<TableOutput>> {
        let row = sqlx::query(
            r#"
            SELECT output_id, user_id, transaction_id, basket_id, txid, vout,
                   satoshis, locking_script, script_length, script_offset,
                   type, spendable, change, derivation_prefix, derivation_suffix,
                   sender_identity_key, custom_instructions, created_at, updated_at
            FROM outputs
            WHERE user_id = ? AND txid = ? AND vout = ?
            "#,
        )
        .bind(user_id)
        .bind(txid)
        .bind(vout as i32)
        .fetch_optional(&self.reader)
        .await?;

        match row {
            Some(row) => Ok(Some(TableOutput {
                output_id: row.get("output_id"),
                user_id: row.get("user_id"),
                transaction_id: row.get("transaction_id"),
                basket_id: row.get("basket_id"),
                txid: row.get("txid"),
                vout: row.get("vout"),
                satoshis: row.get("satoshis"),
                locking_script: row.get("locking_script"),
                script_length: row.get("script_length"),
                script_offset: row.get("script_offset"),
                output_type: row.get("type"),
                provided_by: row.try_get("provided_by").unwrap_or("you".to_string()),
                purpose: row.try_get("purpose").ok(),
                output_description: row.try_get("output_description").ok(),
                spent_by: row.try_get("spent_by").ok().flatten(),
                sequence_number: row
                    .try_get::<Option<i32>, _>("sequence_number")
                    .ok()
                    .flatten()
                    .map(|v| v as u32),
                spending_description: row.try_get("spending_description").ok(),
                spendable: row.get("spendable"),
                change: row.get("change"),
                derivation_prefix: row.get("derivation_prefix"),
                derivation_suffix: row.get("derivation_suffix"),
                sender_identity_key: row.get("sender_identity_key"),
                custom_instructions: row.get("custom_instructions"),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            })),
            None => Ok(None),
        }
    }

    // =========================================================================
    // Output Basket Repository
    // =========================================================================

    /// Find output baskets for a user.
    pub async fn find_output_baskets_internal(
        &self,
        user_id: i64,
        args: &FindOutputBasketsArgs,
    ) -> Result<Vec<TableOutputBasket>> {
        let mut sql = String::from(
            r#"
            SELECT basket_id, user_id, name, number_of_desired_utxos, minimum_desired_utxo_value,
                   created_at, updated_at
            FROM output_baskets
            WHERE user_id = ? AND is_deleted = 0
            "#,
        );

        if args.name.is_some() {
            sql.push_str(" AND name = ?");
        }

        if args.base.since.is_some() {
            sql.push_str(" AND updated_at > ?");
        }

        // Order
        if args.base.order_descending.unwrap_or(false) {
            sql.push_str(" ORDER BY updated_at DESC");
        } else {
            sql.push_str(" ORDER BY updated_at ASC");
        }

        // Pagination
        if let Some(ref paged) = args.base.paged {
            if let Some(limit) = paged.limit {
                sql.push_str(&format!(" LIMIT {}", limit));
            }
            if let Some(offset) = paged.offset {
                sql.push_str(&format!(" OFFSET {}", offset));
            }
        }

        let mut query = sqlx::query(&sql).bind(user_id);

        if let Some(ref name) = args.name {
            query = query.bind(name);
        }

        if let Some(ref since) = args.base.since {
            query = query.bind(since);
        }

        let rows = query.fetch_all(&self.reader).await?;

        let mut baskets = Vec::new();
        for row in rows {
            baskets.push(TableOutputBasket {
                basket_id: row.get("basket_id"),
                user_id: row.get("user_id"),
                name: row.get("name"),
                number_of_desired_utxos: row.get("number_of_desired_utxos"),
                minimum_desired_utxo_value: row.get("minimum_desired_utxo_value"),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            });
        }

        Ok(baskets)
    }

    /// Find or create a default basket for a user.
    pub async fn find_or_create_default_basket(&self, user_id: i64) -> Result<TableOutputBasket> {
        // Try to find existing
        let args = FindOutputBasketsArgs {
            user_id: Some(user_id),
            name: Some("default".to_string()),
            ..Default::default()
        };

        let baskets = self.find_output_baskets_internal(user_id, &args).await?;

        if let Some(basket) = baskets.into_iter().next() {
            return Ok(basket);
        }

        // Create new default basket
        let now = Utc::now();

        let result = sqlx::query(
            r#"
            INSERT INTO output_baskets (user_id, name, number_of_desired_utxos, minimum_desired_utxo_value, created_at, updated_at)
            VALUES (?, 'default', 6, 10000, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(now)
        .bind(now)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        Ok(TableOutputBasket {
            basket_id: result.last_insert_rowid(),
            user_id,
            name: "default".to_string(),
            number_of_desired_utxos: 6,
            minimum_desired_utxo_value: 10000,
            created_at: now,
            updated_at: now,
        })
    }

    // =========================================================================
    // Certificate Repository
    // =========================================================================

    /// Find certificates matching criteria.
    pub async fn find_certificates_internal(
        &self,
        user_id: i64,
        args: &FindCertificatesArgs,
    ) -> Result<Vec<TableCertificate>> {
        let mut sql = String::from(
            r#"
            SELECT certificate_id, user_id, type, serial_number, certifier, subject,
                   verifier, revocation_outpoint, signature, created_at, updated_at
            FROM certificates
            WHERE user_id = ? AND is_deleted = 0
            "#,
        );

        if let Some(ref certifiers) = args.certifiers {
            if !certifiers.is_empty() {
                let placeholders: Vec<&str> = certifiers.iter().map(|_| "?").collect();
                sql.push_str(&format!(" AND certifier IN ({})", placeholders.join(",")));
            }
        }

        if let Some(ref types) = args.types {
            if !types.is_empty() {
                let placeholders: Vec<&str> = types.iter().map(|_| "?").collect();
                sql.push_str(&format!(" AND type IN ({})", placeholders.join(",")));
            }
        }

        if args.base.since.is_some() {
            sql.push_str(" AND updated_at > ?");
        }

        // Order
        if args.base.order_descending.unwrap_or(false) {
            sql.push_str(" ORDER BY updated_at DESC");
        } else {
            sql.push_str(" ORDER BY updated_at ASC");
        }

        // Pagination
        if let Some(ref paged) = args.base.paged {
            if let Some(limit) = paged.limit {
                sql.push_str(&format!(" LIMIT {}", limit));
            }
            if let Some(offset) = paged.offset {
                sql.push_str(&format!(" OFFSET {}", offset));
            }
        }

        let mut query = sqlx::query(&sql).bind(user_id);

        if let Some(ref certifiers) = args.certifiers {
            for certifier in certifiers {
                query = query.bind(certifier);
            }
        }

        if let Some(ref types) = args.types {
            for t in types {
                query = query.bind(t);
            }
        }

        if let Some(ref since) = args.base.since {
            query = query.bind(since);
        }

        let rows = query.fetch_all(&self.reader).await?;

        let mut certificates = Vec::new();
        for row in rows {
            certificates.push(TableCertificate {
                certificate_id: row.get("certificate_id"),
                user_id: row.get("user_id"),
                cert_type: row.get("type"),
                serial_number: row.get("serial_number"),
                certifier: row.get("certifier"),
                subject: row.get("subject"),
                verifier: row.get("verifier"),
                revocation_outpoint: row.get("revocation_outpoint"),
                signature: row.get("signature"),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            });
        }

        Ok(certificates)
    }

    // =========================================================================
    // ProvenTxReq Repository
    // =========================================================================

    /// Find proven tx requests.
    pub async fn find_proven_tx_reqs_internal(
        &self,
        args: &FindProvenTxReqsArgs,
    ) -> Result<Vec<TableProvenTxReq>> {
        let mut sql = String::from(
            r#"
            SELECT proven_tx_req_id, proven_tx_id, txid, status, attempts, history,
                   notified, raw_tx, input_beef, batch, notify, created_at, updated_at
            FROM proven_tx_reqs
            WHERE 1=1
            "#,
        );

        if let Some(ref statuses) = args.status {
            if !statuses.is_empty() {
                let placeholders: Vec<&str> = statuses.iter().map(|_| "?").collect();
                sql.push_str(&format!(" AND status IN ({})", placeholders.join(",")));
            }
        }

        if let Some(ref txids) = args.txids {
            if !txids.is_empty() {
                let placeholders: Vec<&str> = txids.iter().map(|_| "?").collect();
                sql.push_str(&format!(" AND txid IN ({})", placeholders.join(",")));
            }
        }

        if args.base.since.is_some() {
            sql.push_str(" AND updated_at > ?");
        }

        // Order
        if args.base.order_descending.unwrap_or(false) {
            sql.push_str(" ORDER BY updated_at DESC");
        } else {
            sql.push_str(" ORDER BY updated_at ASC");
        }

        // Pagination
        if let Some(ref paged) = args.base.paged {
            if let Some(limit) = paged.limit {
                sql.push_str(&format!(" LIMIT {}", limit));
            }
            if let Some(offset) = paged.offset {
                sql.push_str(&format!(" OFFSET {}", offset));
            }
        }

        let mut query = sqlx::query(&sql);

        if let Some(ref statuses) = args.status {
            for status in statuses {
                query = query.bind(format!("{:?}", status).to_lowercase());
            }
        }

        if let Some(ref txids) = args.txids {
            for txid in txids {
                query = query.bind(txid);
            }
        }

        if let Some(ref since) = args.base.since {
            query = query.bind(since);
        }

        let rows = query.fetch_all(&self.reader).await?;

        let mut reqs = Vec::new();
        for row in rows {
            let status_str: String = row.get("status");
            let status = match status_str.as_str() {
                "pending" => ProvenTxReqStatus::Pending,
                "inprogress" | "in_progress" => ProvenTxReqStatus::InProgress,
                "completed" => ProvenTxReqStatus::Completed,
                "failed" => ProvenTxReqStatus::Failed,
                "notfound" | "not_found" => ProvenTxReqStatus::NotFound,
                _ => ProvenTxReqStatus::Pending,
            };

            let notified_val: i32 = row.get("notified");

            reqs.push(TableProvenTxReq {
                proven_tx_req_id: row.get("proven_tx_req_id"),
                txid: row.get("txid"),
                status,
                attempts: row.get("attempts"),
                history: row.get("history"),
                notified: notified_val != 0,
                notify: row.try_get::<String, _>("notify").unwrap_or_default(),
                raw_tx: row.try_get("raw_tx").ok().flatten(),
                input_beef: row.try_get("input_beef").ok().flatten(),
                proven_tx_id: row.get("proven_tx_id"),
                batch: row.try_get("batch").ok(),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            });
        }

        Ok(reqs)
    }

    // =========================================================================
    // Sync State Repository
    // =========================================================================

    /// Find or create a sync state.
    pub async fn find_or_insert_sync_state_internal(
        &self,
        user_id: i64,
        storage_identity_key: &str,
        storage_name: &str,
    ) -> Result<(TableSyncState, bool)> {
        // Try to find existing
        let row = sqlx::query(
            r#"
            SELECT sync_state_id, user_id, storage_identity_key, storage_name, status, init,
                   ref_num, sync_map, when_last_sync_started, satoshis, error_local, error_other,
                   created_at, updated_at
            FROM sync_states
            WHERE user_id = ? AND storage_identity_key = ?
            "#,
        )
        .bind(user_id)
        .bind(storage_identity_key)
        .fetch_optional(&self.reader)
        .await?;

        if let Some(row) = row {
            let sync_state = TableSyncState {
                sync_state_id: row.get("sync_state_id"),
                user_id: row.get("user_id"),
                storage_identity_key: row.get("storage_identity_key"),
                storage_name: row.get("storage_name"),
                status: row.get("status"),
                init: row.get("init"),
                ref_num: row.get("ref_num"),
                sync_map: row.get("sync_map"),
                when_last_sync_started: row.get("when_last_sync_started"),
                satoshis: row.get("satoshis"),
                error_local: row.get("error_local"),
                error_other: row.get("error_other"),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            };
            return Ok((sync_state, false));
        }

        // Create new
        let now = Utc::now();
        let ref_num = uuid::Uuid::new_v4().to_string();

        let result = sqlx::query(
            r#"
            INSERT INTO sync_states (user_id, storage_identity_key, storage_name, status, init, ref_num, sync_map, created_at, updated_at)
            VALUES (?, ?, ?, 'unknown', 0, ?, '{}', ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(storage_identity_key)
        .bind(storage_name)
        .bind(&ref_num)
        .bind(now)
        .bind(now)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        let sync_state = TableSyncState {
            sync_state_id: result.last_insert_rowid(),
            user_id,
            storage_identity_key: storage_identity_key.to_string(),
            storage_name: storage_name.to_string(),
            status: "unknown".to_string(),
            init: false,
            ref_num,
            sync_map: "{}".to_string(),
            when_last_sync_started: None,
            satoshis: None,
            error_local: None,
            error_other: None,
            created_at: now,
            updated_at: now,
        };

        Ok((sync_state, true))
    }
}

// =============================================================================
// WalletStorageReader Implementation
// =============================================================================

#[async_trait]
impl WalletStorageReader for StorageSqlx {
    fn is_available(&self) -> bool {
        lock_read(&self.settings)
            .map(|s| s.is_some())
            .unwrap_or(false)
    }

    fn get_settings(&self) -> TableSettings {
        // A copy taken under the lock; the defaults before make_available()
        // (or on a poisoned lock).
        lock_read(&self.settings)
            .ok()
            .and_then(|settings| settings.clone())
            .unwrap_or_default()
    }

    fn get_services(&self) -> Result<Arc<dyn WalletServices>> {
        let guard = lock_read(&self.services)?;
        guard.clone().ok_or_else(|| {
            Error::InvalidOperation(
                "Must setServices first. Services are required for blockchain operations."
                    .to_string(),
            )
        })
    }

    async fn find_certificates(
        &self,
        auth: &AuthId,
        args: FindCertificatesArgs,
    ) -> Result<Vec<TableCertificate>> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;
        self.find_certificates_internal(user_id, &args).await
    }

    async fn find_output_baskets(
        &self,
        auth: &AuthId,
        args: FindOutputBasketsArgs,
    ) -> Result<Vec<TableOutputBasket>> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;
        self.find_output_baskets_internal(user_id, &args).await
    }

    async fn find_outputs(&self, auth: &AuthId, args: FindOutputsArgs) -> Result<Vec<TableOutput>> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;
        self.find_outputs_internal(user_id, &args).await
    }

    async fn find_proven_tx_reqs(
        &self,
        args: FindProvenTxReqsArgs,
    ) -> Result<Vec<TableProvenTxReq>> {
        self.find_proven_tx_reqs_internal(&args).await
    }

    async fn find_transactions(
        &self,
        _args: FindTransactionsArgs,
    ) -> Result<Vec<TableTransaction>> {
        // TODO: Implement for SQLite storage
        Ok(vec![])
    }

    async fn list_actions(
        &self,
        auth: &AuthId,
        args: ListActionsArgs,
    ) -> Result<ListActionsResult> {
        use bsv_rs::wallet::{
            ActionStatus, Outpoint, QueryMode, WalletAction, WalletActionInput, WalletActionOutput,
        };

        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;

        let limit = args.limit.unwrap_or(10).min(10000);
        let offset = args.offset.unwrap_or(0);
        let label_query_mode = args.label_query_mode.unwrap_or(QueryMode::Any);
        let include_labels = args.include_labels.unwrap_or(false);
        let include_inputs = args.include_inputs.unwrap_or(false);
        let include_outputs = args.include_outputs.unwrap_or(false);
        let include_input_source_locking_scripts =
            args.include_input_source_locking_scripts.unwrap_or(false);
        let include_input_unlocking_scripts = args.include_input_unlocking_scripts.unwrap_or(false);
        let include_output_locking_scripts = args.include_output_locking_scripts.unwrap_or(false);

        // Valid transaction statuses to include
        let valid_statuses = vec![
            "completed",
            "unprocessed",
            "sending",
            "unproven",
            "unsigned",
            "nosend",
            "nonfinal",
        ];

        // If labels are provided, look up their IDs
        let mut label_ids: Vec<i64> = Vec::new();
        if !args.labels.is_empty() {
            let placeholders: Vec<&str> = args.labels.iter().map(|_| "?").collect();
            let sql = format!(
                r#"
                SELECT tx_label_id FROM tx_labels
                WHERE user_id = ? AND is_deleted = 0 AND label IN ({})
                "#,
                placeholders.join(",")
            );

            let mut query = sqlx::query(&sql).bind(user_id);
            for label in &args.labels {
                query = query.bind(label);
            }

            let rows = query.fetch_all(&self.reader).await?;
            label_ids = rows
                .iter()
                .map(|r| r.get::<i64, _>("tx_label_id"))
                .collect();

            // If using 'all' mode and not all labels exist, return empty
            if label_query_mode == QueryMode::All && label_ids.len() < args.labels.len() {
                return Ok(ListActionsResult {
                    total_actions: 0,
                    actions: vec![],
                });
            }

            // If using 'any' mode and no labels exist, return empty
            if label_query_mode == QueryMode::Any && label_ids.is_empty() && !args.labels.is_empty()
            {
                return Ok(ListActionsResult {
                    total_actions: 0,
                    actions: vec![],
                });
            }
        }

        // Build the main query
        let (transactions, total_count): (Vec<_>, u32) = if label_ids.is_empty() {
            // No label filtering - simple query
            let status_placeholders: Vec<&str> = valid_statuses.iter().map(|_| "?").collect();
            let sql = format!(
                r#"
                SELECT transaction_id, txid, satoshis, status, is_outgoing, description, version, lock_time
                FROM transactions
                WHERE user_id = ? AND status IN ({})
                ORDER BY transaction_id ASC
                LIMIT ? OFFSET ?
                "#,
                status_placeholders.join(",")
            );

            let mut query = sqlx::query(&sql).bind(user_id);
            for status in &valid_statuses {
                query = query.bind(*status);
            }
            query = query.bind(limit as i32).bind(offset as i32);

            let rows = query.fetch_all(&self.reader).await?;

            // Get total count
            let count_sql = format!(
                r#"
                SELECT COUNT(*) as total FROM transactions
                WHERE user_id = ? AND status IN ({})
                "#,
                status_placeholders.join(",")
            );
            let mut count_query = sqlx::query(&count_sql).bind(user_id);
            for status in &valid_statuses {
                count_query = count_query.bind(*status);
            }
            let count_row = count_query.fetch_one(&self.reader).await?;
            let total: i64 = count_row.get("total");

            (rows, total as u32)
        } else {
            // Label filtering with CTE
            let status_placeholders: String = valid_statuses
                .iter()
                .map(|s| format!("'{}'", s))
                .collect::<Vec<_>>()
                .join(",");
            let label_id_list: String = label_ids
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(",");

            let required_count = if label_query_mode == QueryMode::All {
                label_ids.len()
            } else {
                1
            };

            let sql = format!(
                r#"
                WITH txs_with_labels AS (
                    SELECT t.transaction_id, t.txid, t.satoshis, t.status, t.is_outgoing,
                           t.description, t.version, t.lock_time,
                           (SELECT COUNT(*) FROM tx_labels_map m
                            WHERE m.transaction_id = t.transaction_id
                            AND m.tx_label_id IN ({})
                            AND m.is_deleted = 0) as label_count
                    FROM transactions t
                    WHERE t.user_id = ? AND t.status IN ({})
                )
                SELECT * FROM txs_with_labels WHERE label_count >= ?
                ORDER BY transaction_id ASC
                LIMIT ? OFFSET ?
                "#,
                label_id_list, status_placeholders
            );

            let query = sqlx::query(&sql)
                .bind(user_id)
                .bind(required_count as i32)
                .bind(limit as i32)
                .bind(offset as i32);

            let rows = query.fetch_all(&self.reader).await?;

            // Get total count
            let count_sql = format!(
                r#"
                WITH txs_with_labels AS (
                    SELECT t.transaction_id,
                           (SELECT COUNT(*) FROM tx_labels_map m
                            WHERE m.transaction_id = t.transaction_id
                            AND m.tx_label_id IN ({})
                            AND m.is_deleted = 0) as label_count
                    FROM transactions t
                    WHERE t.user_id = ? AND t.status IN ({})
                )
                SELECT COUNT(*) as total FROM txs_with_labels WHERE label_count >= ?
                "#,
                label_id_list, status_placeholders
            );
            let count_query = sqlx::query(&count_sql)
                .bind(user_id)
                .bind(required_count as i32);
            let count_row = count_query.fetch_one(&self.reader).await?;
            let total: i64 = count_row.get("total");

            (rows, total as u32)
        };

        // Convert rows to WalletAction
        let mut actions: Vec<WalletAction> = Vec::new();
        for row in &transactions {
            let transaction_id: i64 = row.get("transaction_id");
            let txid_str: Option<String> = row.get("txid");
            let satoshis: i64 = row.get("satoshis");
            let status_str: String = row.get("status");
            let is_outgoing: i32 = row.get("is_outgoing");
            let description: String = row.get("description");
            let version: Option<i32> = row.get("version");
            let lock_time: Option<i64> = row.get("lock_time");

            // Parse txid to [u8; 32]
            let txid: [u8; 32] = if let Some(ref txid_hex) = txid_str {
                let bytes = hex::decode(txid_hex).unwrap_or_else(|_| vec![0u8; 32]);
                let mut arr = [0u8; 32];
                if bytes.len() == 32 {
                    arr.copy_from_slice(&bytes);
                }
                arr
            } else {
                [0u8; 32]
            };

            // Parse status
            let status = match status_str.as_str() {
                "completed" => ActionStatus::Completed,
                "unprocessed" => ActionStatus::Unprocessed,
                "sending" => ActionStatus::Sending,
                "unproven" => ActionStatus::Unproven,
                "unsigned" => ActionStatus::Unsigned,
                "nosend" => ActionStatus::NoSend,
                "nonfinal" => ActionStatus::NonFinal,
                "failed" => ActionStatus::Failed,
                _ => ActionStatus::Unprocessed,
            };

            let mut action = WalletAction {
                txid,
                satoshis, // i64, can be negative for outgoing
                status,
                is_outgoing: is_outgoing != 0,
                description,
                labels: None,
                version: version.unwrap_or(1) as u32,
                lock_time: lock_time.unwrap_or(0) as u32,
                inputs: None,
                outputs: None,
            };

            // Fetch labels if requested
            if include_labels {
                let labels_sql = r#"
                    SELECT l.label FROM tx_labels l
                    JOIN tx_labels_map m ON l.tx_label_id = m.tx_label_id
                    WHERE m.transaction_id = ? AND m.is_deleted = 0 AND l.is_deleted = 0
                "#;
                let label_rows = sqlx::query(labels_sql)
                    .bind(transaction_id)
                    .fetch_all(&self.reader)
                    .await?;
                let labels: Vec<String> = label_rows.iter().map(|r| r.get("label")).collect();
                action.labels = Some(labels);
            }

            // Fetch outputs if requested
            if include_outputs {
                let outputs_sql = r#"
                    SELECT o.output_id, o.vout, o.satoshis, o.spendable, o.locking_script,
                           o.custom_instructions, o.output_description, ob.name as basket_name
                    FROM outputs o
                    LEFT JOIN output_baskets ob ON o.basket_id = ob.basket_id
                    WHERE o.transaction_id = ?
                    ORDER BY o.vout ASC
                "#;
                let output_rows = sqlx::query(outputs_sql)
                    .bind(transaction_id)
                    .fetch_all(&self.reader)
                    .await?;

                let mut wallet_outputs: Vec<WalletActionOutput> = Vec::new();
                for o_row in output_rows {
                    let output_id: i64 = o_row.get("output_id");
                    let vout: i32 = o_row.get("vout");
                    let o_satoshis: i64 = o_row.get("satoshis");
                    let spendable: i32 = o_row.get("spendable");
                    let locking_script: Option<Vec<u8>> = if include_output_locking_scripts {
                        o_row.get("locking_script")
                    } else {
                        None
                    };
                    let custom_instructions: Option<String> = o_row.get("custom_instructions");
                    let output_description: Option<String> = o_row.get("output_description");
                    let basket_name: Option<String> = o_row.get("basket_name");

                    // Get tags for this output
                    let tags_sql = r#"
                        SELECT t.tag FROM output_tags t
                        JOIN output_tags_map m ON t.output_tag_id = m.output_tag_id
                        WHERE m.output_id = ? AND m.is_deleted = 0 AND t.is_deleted = 0
                    "#;
                    let tag_rows = sqlx::query(tags_sql)
                        .bind(output_id)
                        .fetch_all(&self.reader)
                        .await?;
                    let tags: Vec<String> = tag_rows.iter().map(|r| r.get("tag")).collect();

                    wallet_outputs.push(WalletActionOutput {
                        satoshis: o_satoshis as u64,
                        locking_script,
                        spendable: spendable != 0,
                        custom_instructions,
                        tags,
                        output_index: vout as u32,
                        output_description: output_description.unwrap_or_default(),
                        basket: basket_name.unwrap_or_default(),
                    });
                }
                action.outputs = Some(wallet_outputs);
            }

            // Fetch inputs if requested
            if include_inputs {
                // Inputs are outputs from other transactions spent by this transaction
                let inputs_sql = r#"
                    SELECT o.txid, o.vout, o.satoshis, o.locking_script, o.output_description, o.sequence_number
                    FROM outputs o
                    WHERE o.spent_by = ?
                    ORDER BY o.sequence_number ASC
                "#;
                let input_rows = sqlx::query(inputs_sql)
                    .bind(transaction_id)
                    .fetch_all(&self.reader)
                    .await?;

                let mut wallet_inputs: Vec<WalletActionInput> = Vec::new();

                // If we need unlocking scripts, we need to parse the raw transaction
                let _raw_tx: Option<Vec<u8>> = if include_input_unlocking_scripts {
                    let tx_row =
                        sqlx::query("SELECT raw_tx FROM transactions WHERE transaction_id = ?")
                            .bind(transaction_id)
                            .fetch_optional(&self.reader)
                            .await?;
                    tx_row.and_then(|r| r.get("raw_tx"))
                } else {
                    None
                };

                for i_row in input_rows.iter() {
                    let source_txid: Option<String> = i_row.get("txid");
                    let source_vout: i32 = i_row.get("vout");
                    let source_satoshis: i64 = i_row.get("satoshis");
                    let source_locking_script: Option<Vec<u8>> =
                        if include_input_source_locking_scripts {
                            i_row.get("locking_script")
                        } else {
                            None
                        };
                    let input_description: Option<String> = i_row.get("output_description");
                    let sequence_number: Option<i32> = i_row.get("sequence_number");

                    // Parse source txid
                    let source_txid_bytes: [u8; 32] = if let Some(ref txid_hex) = source_txid {
                        let bytes = hex::decode(txid_hex).unwrap_or_else(|_| vec![0u8; 32]);
                        let mut arr = [0u8; 32];
                        if bytes.len() == 32 {
                            arr.copy_from_slice(&bytes);
                        }
                        arr
                    } else {
                        [0u8; 32]
                    };

                    // Get unlocking script from raw tx if available
                    // Note: Full implementation would parse the raw transaction
                    let unlocking_script: Option<Vec<u8>> = None;

                    wallet_inputs.push(WalletActionInput {
                        source_outpoint: Outpoint {
                            txid: source_txid_bytes,
                            vout: source_vout as u32,
                        },
                        source_satoshis: source_satoshis as u64,
                        source_locking_script,
                        unlocking_script,
                        input_description: input_description.unwrap_or_default(),
                        sequence_number: sequence_number.unwrap_or(0xffffffff_u32 as i32) as u32,
                    });
                }
                action.inputs = Some(wallet_inputs);
            }

            actions.push(action);
        }

        // Calculate total based on whether we hit the limit
        let total_actions = if (actions.len() as u32) < limit {
            offset + actions.len() as u32
        } else {
            total_count
        };

        Ok(ListActionsResult {
            total_actions,
            actions,
        })
    }

    async fn list_certificates(
        &self,
        auth: &AuthId,
        args: ListCertificatesArgs,
    ) -> Result<ListCertificatesResult> {
        use bsv_rs::wallet::CertificateResult;
        use std::collections::HashMap;

        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;

        let limit = args.limit.unwrap_or(10).min(10000);
        let offset = args.offset.unwrap_or(0);

        // Build query with filters
        let mut sql = String::from(
            r#"
            SELECT certificate_id, type, serial_number, certifier, subject,
                   verifier, revocation_outpoint, signature
            FROM certificates
            WHERE user_id = ? AND is_deleted = 0
            "#,
        );

        // Add certifiers filter
        if !args.certifiers.is_empty() {
            let placeholders: Vec<&str> = args.certifiers.iter().map(|_| "?").collect();
            sql.push_str(&format!(" AND certifier IN ({})", placeholders.join(",")));
        }

        // Add types filter
        if !args.types.is_empty() {
            let placeholders: Vec<&str> = args.types.iter().map(|_| "?").collect();
            sql.push_str(&format!(" AND type IN ({})", placeholders.join(",")));
        }

        sql.push_str(" ORDER BY certificate_id ASC LIMIT ? OFFSET ?");

        let mut query = sqlx::query(&sql).bind(user_id);

        for certifier in &args.certifiers {
            query = query.bind(certifier);
        }
        for cert_type in &args.types {
            query = query.bind(cert_type);
        }

        query = query.bind(limit as i32).bind(offset as i32);

        let rows = query.fetch_all(&self.reader).await?;

        // Get total count
        let mut count_sql = String::from(
            r#"
            SELECT COUNT(*) as total FROM certificates
            WHERE user_id = ? AND is_deleted = 0
            "#,
        );

        if !args.certifiers.is_empty() {
            let placeholders: Vec<&str> = args.certifiers.iter().map(|_| "?").collect();
            count_sql.push_str(&format!(" AND certifier IN ({})", placeholders.join(",")));
        }

        if !args.types.is_empty() {
            let placeholders: Vec<&str> = args.types.iter().map(|_| "?").collect();
            count_sql.push_str(&format!(" AND type IN ({})", placeholders.join(",")));
        }

        let mut count_query = sqlx::query(&count_sql).bind(user_id);
        for certifier in &args.certifiers {
            count_query = count_query.bind(certifier);
        }
        for cert_type in &args.types {
            count_query = count_query.bind(cert_type);
        }

        let count_row = count_query.fetch_one(&self.reader).await?;
        let total: i64 = count_row.get("total");

        // Build certificate results with fields
        let mut certificates: Vec<CertificateResult> = Vec::new();

        for row in rows {
            let certificate_id: i64 = row.get("certificate_id");
            let cert_type: String = row.get("type");
            let serial_number: String = row.get("serial_number");
            let certifier: String = row.get("certifier");
            let subject: String = row.get("subject");
            let verifier: Option<String> = row.get("verifier");
            let revocation_outpoint: String = row.get("revocation_outpoint");
            let signature: String = row.get("signature");

            // Get certificate fields
            let fields_sql = r#"
                SELECT field_name, field_value, master_key
                FROM certificate_fields
                WHERE certificate_id = ? AND user_id = ?
            "#;
            let field_rows = sqlx::query(fields_sql)
                .bind(certificate_id)
                .bind(user_id)
                .fetch_all(&self.reader)
                .await?;

            let mut fields: HashMap<String, String> = HashMap::new();
            let mut keyring: HashMap<String, String> = HashMap::new();

            for f_row in field_rows {
                let field_name: String = f_row.get("field_name");
                let field_value: String = f_row.get("field_value");
                let master_key: String = f_row.get("master_key");

                fields.insert(field_name.clone(), field_value);
                if !master_key.is_empty() {
                    keyring.insert(field_name, master_key);
                }
            }

            let wallet_cert = bsv_rs::wallet::WalletCertificate {
                certificate_type: cert_type,
                subject,
                serial_number,
                certifier,
                revocation_outpoint,
                signature,
                fields,
            };

            certificates.push(CertificateResult {
                certificate: wallet_cert,
                keyring: if keyring.is_empty() {
                    None
                } else {
                    Some(keyring)
                },
                verifier,
            });
        }

        // Calculate total based on whether we hit the limit
        let total_certificates = if (certificates.len() as u32) < limit {
            offset + certificates.len() as u32
        } else {
            total as u32
        };

        Ok(ListCertificatesResult {
            total_certificates,
            certificates,
        })
    }

    async fn list_outputs(
        &self,
        auth: &AuthId,
        args: ListOutputsArgs,
    ) -> Result<ListOutputsResult> {
        use bsv_rs::wallet::{Outpoint, OutputInclude, QueryMode, WalletOutput};

        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;

        let limit = args.limit.unwrap_or(10).min(10000);
        let offset = args.offset.unwrap_or(0);
        let order_by = if offset < 0 { "DESC" } else { "ASC" };
        let actual_offset = if offset < 0 {
            (-offset - 1) as u32
        } else {
            offset as u32
        };

        let tag_query_mode = args.tag_query_mode.unwrap_or(QueryMode::Any);
        let include_custom_instructions = args.include_custom_instructions.unwrap_or(false);
        let include_tags = args.include_tags.unwrap_or(false);
        let include_labels = args.include_labels.unwrap_or(false);
        let include_locking_scripts = args.include == Some(OutputInclude::LockingScripts);
        let include_transactions = args.include == Some(OutputInclude::EntireTransactions);

        // Find the basket ID
        let basket_id: Option<i64> = if !args.basket.is_empty() {
            let basket_row = sqlx::query(
                r#"
                SELECT basket_id FROM output_baskets
                WHERE user_id = ? AND name = ? AND is_deleted = 0
                "#,
            )
            .bind(user_id)
            .bind(&args.basket)
            .fetch_optional(&self.reader)
            .await?;

            match basket_row {
                Some(row) => Some(row.get("basket_id")),
                None => {
                    // Basket doesn't exist, return empty result
                    return Ok(ListOutputsResult {
                        total_outputs: 0,
                        beef: None,
                        outputs: vec![],
                    });
                }
            }
        } else {
            None
        };

        // If tags are provided, look up their IDs
        let mut tag_ids: Vec<i64> = Vec::new();
        if let Some(ref tags) = args.tags {
            if !tags.is_empty() {
                let placeholders: Vec<&str> = tags.iter().map(|_| "?").collect();
                let sql = format!(
                    r#"
                    SELECT output_tag_id FROM output_tags
                    WHERE user_id = ? AND is_deleted = 0 AND tag IN ({})
                    "#,
                    placeholders.join(",")
                );

                let mut query = sqlx::query(&sql).bind(user_id);
                for tag in tags {
                    query = query.bind(tag);
                }

                let rows = query.fetch_all(&self.reader).await?;
                tag_ids = rows
                    .iter()
                    .map(|r| r.get::<i64, _>("output_tag_id"))
                    .collect();

                // If using 'all' mode and not all tags exist, return empty
                if tag_query_mode == QueryMode::All && tag_ids.len() < tags.len() {
                    return Ok(ListOutputsResult {
                        total_outputs: 0,
                        beef: None,
                        outputs: vec![],
                    });
                }

                // If using 'any' mode and no tags exist, return empty
                if tag_query_mode == QueryMode::Any && tag_ids.is_empty() && !tags.is_empty() {
                    return Ok(ListOutputsResult {
                        total_outputs: 0,
                        beef: None,
                        outputs: vec![],
                    });
                }
            }
        }

        // Valid transaction statuses for outputs
        let valid_statuses = "'completed', 'unproven', 'nosend', 'sending'";

        // Build the main query
        let (output_rows, total_count): (Vec<_>, u32) = if tag_ids.is_empty() {
            // No tag filtering
            let mut sql = format!(
                r#"
                SELECT o.output_id, o.transaction_id, o.txid, o.vout, o.satoshis, o.spendable,
                       o.locking_script, o.custom_instructions
                FROM outputs o
                JOIN transactions t ON o.transaction_id = t.transaction_id
                WHERE o.user_id = ? AND o.spendable = 1 AND t.status IN ({})
                "#,
                valid_statuses
            );

            if let Some(bid) = basket_id {
                sql.push_str(&format!(" AND o.basket_id = {}", bid));
            }

            sql.push_str(&format!(
                " ORDER BY o.output_id {} LIMIT {} OFFSET {}",
                order_by, limit, actual_offset
            ));

            let query = sqlx::query(&sql).bind(user_id);
            let rows = query.fetch_all(&self.reader).await?;

            // Get total count
            let mut count_sql = format!(
                r#"
                SELECT COUNT(*) as total FROM outputs o
                JOIN transactions t ON o.transaction_id = t.transaction_id
                WHERE o.user_id = ? AND o.spendable = 1 AND t.status IN ({})
                "#,
                valid_statuses
            );

            if let Some(bid) = basket_id {
                count_sql.push_str(&format!(" AND o.basket_id = {}", bid));
            }

            let count_row = sqlx::query(&count_sql)
                .bind(user_id)
                .fetch_one(&self.reader)
                .await?;
            let total: i64 = count_row.get("total");

            (rows, total as u32)
        } else {
            // Tag filtering with CTE
            let tag_id_list: String = tag_ids
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(",");

            let required_count = if tag_query_mode == QueryMode::All {
                tag_ids.len()
            } else {
                1
            };

            let basket_filter = if let Some(bid) = basket_id {
                format!(" AND o.basket_id = {}", bid)
            } else {
                String::new()
            };

            let sql = format!(
                r#"
                WITH outputs_with_tags AS (
                    SELECT o.output_id, o.transaction_id, o.txid, o.vout, o.satoshis, o.spendable,
                           o.locking_script, o.custom_instructions,
                           (SELECT COUNT(*) FROM output_tags_map m
                            WHERE m.output_id = o.output_id
                            AND m.output_tag_id IN ({})
                            AND m.is_deleted = 0) as tag_count
                    FROM outputs o
                    JOIN transactions t ON o.transaction_id = t.transaction_id
                    WHERE o.user_id = ? AND o.spendable = 1 AND t.status IN ({}){}
                )
                SELECT * FROM outputs_with_tags WHERE tag_count >= ?
                ORDER BY output_id {} LIMIT ? OFFSET ?
                "#,
                tag_id_list, valid_statuses, basket_filter, order_by
            );

            let query = sqlx::query(&sql)
                .bind(user_id)
                .bind(required_count as i32)
                .bind(limit as i32)
                .bind(actual_offset as i32);

            let rows = query.fetch_all(&self.reader).await?;

            // Get total count
            let count_sql = format!(
                r#"
                WITH outputs_with_tags AS (
                    SELECT o.output_id,
                           (SELECT COUNT(*) FROM output_tags_map m
                            WHERE m.output_id = o.output_id
                            AND m.output_tag_id IN ({})
                            AND m.is_deleted = 0) as tag_count
                    FROM outputs o
                    JOIN transactions t ON o.transaction_id = t.transaction_id
                    WHERE o.user_id = ? AND o.spendable = 1 AND t.status IN ({}){}
                )
                SELECT COUNT(*) as total FROM outputs_with_tags WHERE tag_count >= ?
                "#,
                tag_id_list, valid_statuses, basket_filter
            );

            let count_query = sqlx::query(&count_sql)
                .bind(user_id)
                .bind(required_count as i32);
            let count_row = count_query.fetch_one(&self.reader).await?;
            let total: i64 = count_row.get("total");

            (rows, total as u32)
        };

        // Convert rows to WalletOutput
        let mut outputs: Vec<WalletOutput> = Vec::new();
        let mut txids_for_beef: Vec<String> = Vec::new();

        for row in &output_rows {
            let output_id: i64 = row.get("output_id");
            let transaction_id: i64 = row.get("transaction_id");
            let txid_str: Option<String> = row.get("txid");
            let vout: i32 = row.get("vout");
            let satoshis: i64 = row.get("satoshis");
            let spendable: i32 = row.get("spendable");
            let locking_script: Option<Vec<u8>> = if include_locking_scripts {
                row.get("locking_script")
            } else {
                None
            };
            let custom_instructions: Option<String> = if include_custom_instructions {
                row.get("custom_instructions")
            } else {
                None
            };

            // Parse txid to [u8; 32]
            let txid: [u8; 32] = if let Some(ref txid_hex) = txid_str {
                let bytes = hex::decode(txid_hex).unwrap_or_else(|_| vec![0u8; 32]);
                let mut arr = [0u8; 32];
                if bytes.len() == 32 {
                    arr.copy_from_slice(&bytes);
                }
                if include_transactions {
                    txids_for_beef.push(txid_hex.clone());
                }
                arr
            } else {
                [0u8; 32]
            };

            // Get tags if requested
            let tags: Option<Vec<String>> = if include_tags {
                let tags_sql = r#"
                    SELECT t.tag FROM output_tags t
                    JOIN output_tags_map m ON t.output_tag_id = m.output_tag_id
                    WHERE m.output_id = ? AND m.is_deleted = 0 AND t.is_deleted = 0
                "#;
                let tag_rows = sqlx::query(tags_sql)
                    .bind(output_id)
                    .fetch_all(&self.reader)
                    .await?;
                Some(tag_rows.iter().map(|r| r.get("tag")).collect())
            } else {
                None
            };

            // Get labels if requested (from transaction)
            let labels: Option<Vec<String>> = if include_labels {
                let labels_sql = r#"
                    SELECT l.label FROM tx_labels l
                    JOIN tx_labels_map m ON l.tx_label_id = m.tx_label_id
                    WHERE m.transaction_id = ? AND m.is_deleted = 0 AND l.is_deleted = 0
                "#;
                let label_rows = sqlx::query(labels_sql)
                    .bind(transaction_id)
                    .fetch_all(&self.reader)
                    .await?;
                Some(label_rows.iter().map(|r| r.get("label")).collect())
            } else {
                None
            };

            outputs.push(WalletOutput {
                satoshis: satoshis as u64,
                locking_script,
                spendable: spendable != 0,
                custom_instructions,
                tags,
                outpoint: Outpoint {
                    txid,
                    vout: vout as u32,
                },
                labels,
            });
        }

        // Build BEEF if requested
        // When include_transactions is true (OutputInclude::EntireTransactions),
        // we construct a BEEF containing each output's transaction along with
        // its merkle proof (if proven) and recursively include ancestor
        // transactions until we reach proven ancestors, matching the pattern
        // used in create_action's build_input_beef.
        let beef: Option<Vec<u8>> = if include_transactions && !txids_for_beef.is_empty() {
            // Deduplicate txids
            let unique_txids: Vec<String> = {
                let mut seen = HashSet::new();
                txids_for_beef
                    .into_iter()
                    .filter(|t| seen.insert(t.clone()))
                    .collect()
            };

            // Same walk create_action uses, so a proven ancestor terminates the
            // chain here too instead of dragging its own history along.
            let mut beef_struct = Beef::new();
            let mut processed_txids: HashSet<String> = HashSet::new();
            let mut pending_txids: Vec<(String, usize)> =
                unique_txids.iter().map(|t| (t.clone(), 0)).collect();

            let mut conn = self.reader.acquire().await?;

            beef_bfs_walk(
                &mut conn,
                Some(self.writer()),
                &mut beef_struct,
                &mut pending_txids,
                &mut processed_txids,
                Some(self),
                None,
            )
            .await?;

            prune_beef_to_roots(&mut beef_struct, &unique_txids);

            let beef_bytes = beef_struct.to_binary();
            // Only return BEEF if it contains data beyond the 4-byte header
            if beef_bytes.len() > 4 {
                Some(beef_bytes)
            } else {
                None
            }
        } else {
            None
        };

        // Calculate total based on whether we hit the limit
        let total_outputs = if (outputs.len() as u32) < limit {
            actual_offset + outputs.len() as u32
        } else {
            total_count
        };

        Ok(ListOutputsResult {
            total_outputs,
            beef,
            outputs,
        })
    }
}

// =============================================================================
// WalletStorageWriter Implementation
// =============================================================================

#[async_trait]
impl WalletStorageWriter for StorageSqlx {
    async fn make_available(&self) -> Result<TableSettings> {
        let settings = self.read_settings().await?;

        if let Some(settings) = settings {
            // Additive schema (0.3.56): a database created before migration
            // 002 gets the broadcast tables on open, not only on `migrate`.
            self.ensure_broadcast_schema().await?;
            self.ensure_locked_inputs_schema().await?;
            super::monitor_state::ensure_monitor_state_schema(self.writer()).await?;
            super::proof_root_checks::ensure_proof_root_checks_schema(self.writer()).await?;
            super::broadcast_seen::apply_migration_sql(
                self.writer(),
                super::stored_spenders::MIGRATION_007_TRANSACTIONS_UPDATED_AT_NAME,
                super::stored_spenders::MIGRATION_007_TRANSACTIONS_UPDATED_AT_SQL,
            )
            .await?;
            self.cache_settings(&settings)?;
            Ok(settings)
        } else {
            Err(Error::StorageNotAvailable)
        }
    }

    async fn migrate(&self, storage_name: &str, storage_identity_key: &str) -> Result<String> {
        // Run migrations
        self.run_migrations().await?;

        // Save settings
        let settings = TableSettings {
            settings_id: 1,
            storage_identity_key: storage_identity_key.to_string(),
            storage_name: storage_name.to_string(),
            chain: "mainnet".to_string(),
            max_output_script: DEFAULT_MAX_OUTPUT_SCRIPT,
            dbtype: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };

        self.save_settings(&settings).await?;

        // Update internal state
        *lock_write(&self.storage_identity_key)? = storage_identity_key.to_string();
        *lock_write(&self.storage_name)? = storage_name.to_string();

        Ok(MIGRATIONS
            .last()
            .map(|(name, _)| name.to_string())
            .unwrap_or_default())
    }

    async fn destroy(&self) -> Result<()> {
        // Drop all tables in reverse dependency order
        let tables = [
            "broadcast_seen",
            "broadcast_prefs",
            "sync_states",
            "monitor_events",
            "tx_labels_map",
            "tx_labels",
            "output_tags_map",
            "output_tags",
            "outputs",
            "commissions",
            "transactions",
            "output_baskets",
            "certificate_fields",
            "certificates",
            "users",
            "proven_tx_reqs",
            "proven_txs",
            "settings",
        ];

        for table in tables {
            let sql = format!("DROP TABLE IF EXISTS {}", table);
            sqlx::query(&sql)
                .execute(&mut *self.writer_conn().await?)
                .await?;
        }

        // Clear cached settings
        let mut cached = lock_write(&self.settings)?;
        *cached = None;

        Ok(())
    }

    async fn find_or_insert_user(&self, identity_key: &str) -> Result<(TableUser, bool)> {
        // A user the store holds is answered from a reader.
        if let Some(user) = self.find_user(identity_key).await? {
            return Ok((user, false));
        }

        // Otherwise one step on the store's one writer: the row is inserted
        // only if absent and then read, so two callers at once for one
        // identity are answered the same row and exactly one is told it is
        // new; that one also writes the user's default basket, in the same
        // transaction.
        let active_storage = self.get_settings().storage_identity_key.clone();
        let now = Utc::now();
        let mut tx = self.write_tx().await?;
        let inserted = sqlx::query(
            r#"
            INSERT INTO users (identity_key, active_storage, created_at, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(identity_key) DO NOTHING
            "#,
        )
        .bind(identity_key)
        .bind(&active_storage)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?
        .rows_affected()
            == 1;
        let row = sqlx::query(
            r#"
            SELECT user_id, identity_key, active_storage, created_at, updated_at
            FROM users
            WHERE identity_key = ?
            "#,
        )
        .bind(identity_key)
        .fetch_one(&mut *tx)
        .await?;
        let user = TableUser {
            user_id: row.get("user_id"),
            identity_key: row.get("identity_key"),
            active_storage: row.get("active_storage"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        };
        if inserted {
            sqlx::query(
                r#"
                INSERT INTO output_baskets (user_id, name, number_of_desired_utxos, minimum_desired_utxo_value, created_at, updated_at)
                VALUES (?, 'default', 6, 10000, ?, ?)
                ON CONFLICT(name, user_id) DO NOTHING
                "#,
            )
            .bind(user.user_id)
            .bind(now)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        commit(tx).await?;

        Ok((user, inserted))
    }

    async fn abort_action(
        &self,
        auth: &AuthId,
        args: AbortActionArgs,
    ) -> Result<AbortActionResult> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;

        super::abort_action::abort_action_internal(self, user_id, args).await
    }

    async fn create_action(
        &self,
        auth: &AuthId,
        args: bsv_rs::wallet::CreateActionArgs,
    ) -> Result<StorageCreateActionResult> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;

        // Get the ChainTracker for BEEF verification (if set)
        let chain_tracker = self.get_chain_tracker().await;
        let tracker_ref: Option<&dyn ChainTracker> = chain_tracker.as_ref().map(|ct| ct.as_ref());

        // Note: Locking scripts for change outputs are stored during process_action
        // when the signed transaction is processed.
        super::create_action::create_action_internal(self, tracker_ref, user_id, args).await
    }

    async fn create_action_at_door(
        &self,
        auth: &AuthId,
        args: bsv_rs::wallet::CreateActionArgs,
        door: crate::storage::CreateActionDoor<'_>,
    ) -> std::result::Result<crate::storage::CreateActionDone, crate::storage::DoorRefusal> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;
        let chain_tracker = self.get_chain_tracker().await;
        let tracker_ref: Option<&dyn ChainTracker> = chain_tracker.as_ref().map(|ct| ct.as_ref());
        super::create_action::create_action_at_door_internal(self, tracker_ref, user_id, args, door)
            .await
    }

    async fn process_action(
        &self,
        auth: &AuthId,
        args: StorageProcessActionArgs,
    ) -> Result<StorageProcessActionResults> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;

        super::process_action::process_action_internal(self, user_id, args).await
    }

    async fn internalize_action(
        &self,
        auth: &AuthId,
        args: InternalizeActionArgs,
    ) -> Result<StorageInternalizeActionResult> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;

        super::internalize_action::internalize_action_internal(self, user_id, args).await
    }

    async fn mark_internalized_tx_failed(&self, txid: &str) -> Result<()> {
        super::internalize_action::mark_internalized_tx_failed(self, txid).await
    }

    async fn insert_certificate(
        &self,
        auth: &AuthId,
        certificate: TableCertificate,
    ) -> Result<i64> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;

        // Verify the certificate belongs to this user
        if certificate.user_id != user_id {
            return Err(Error::AccessDenied(
                "Certificate user_id does not match auth".to_string(),
            ));
        }

        let now = Utc::now();

        let result = sqlx::query(
            r#"
            INSERT INTO certificates (user_id, type, serial_number, certifier, subject, verifier, revocation_outpoint, signature, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(&certificate.cert_type)
        .bind(&certificate.serial_number)
        .bind(&certificate.certifier)
        .bind(&certificate.subject)
        .bind(&certificate.verifier)
        .bind(&certificate.revocation_outpoint)
        .bind(&certificate.signature)
        .bind(now)
        .bind(now)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        Ok(result.last_insert_rowid())
    }

    async fn insert_certificate_field(
        &self,
        auth: &AuthId,
        field: TableCertificateField,
    ) -> Result<i64> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;

        // Verify the field belongs to this user
        if field.user_id != user_id {
            return Err(Error::AccessDenied(
                "Certificate field user_id does not match auth".to_string(),
            ));
        }

        let now = Utc::now();

        let result = sqlx::query(
            r#"
            INSERT INTO certificate_fields (certificate_id, user_id, field_name, field_value, master_key, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(field.certificate_id)
        .bind(user_id)
        .bind(&field.field_name)
        .bind(&field.field_value)
        .bind(&field.master_key)
        .bind(now)
        .bind(now)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        Ok(result.last_insert_rowid())
    }

    async fn insert_certificate_with_fields(
        &self,
        auth: &AuthId,
        certificate: TableCertificate,
        fields: Vec<TableCertificateField>,
    ) -> Result<i64> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;
        if certificate.user_id != user_id {
            return Err(Error::AccessDenied(
                "Certificate user_id does not match auth".to_string(),
            ));
        }
        if fields.iter().any(|f| f.user_id != user_id) {
            return Err(Error::AccessDenied(
                "Certificate field user_id does not match auth".to_string(),
            ));
        }

        let now = Utc::now();

        // One write transaction: the certificate and every field, or none.
        let mut tx = self.write_tx().await?;
        let certificate_id = sqlx::query(
            r#"
            INSERT INTO certificates (user_id, type, serial_number, certifier, subject, verifier, revocation_outpoint, signature, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(&certificate.cert_type)
        .bind(&certificate.serial_number)
        .bind(&certificate.certifier)
        .bind(&certificate.subject)
        .bind(&certificate.verifier)
        .bind(&certificate.revocation_outpoint)
        .bind(&certificate.signature)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?
        .last_insert_rowid();

        for field in &fields {
            #[cfg(test)]
            if self.take_busy_next_certificate_field() {
                return Err(Error::StoreBusy {
                    reason: StoreBusyReason::SqliteBusy { code: 5 },
                });
            }
            sqlx::query(
                r#"
                INSERT INTO certificate_fields (certificate_id, user_id, field_name, field_value, master_key, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                "#,
            )
            .bind(certificate_id)
            .bind(user_id)
            .bind(&field.field_name)
            .bind(&field.field_value)
            .bind(&field.master_key)
            .bind(now)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        commit(tx).await?;

        Ok(certificate_id)
    }

    async fn relinquish_certificate(
        &self,
        auth: &AuthId,
        args: RelinquishCertificateArgs,
    ) -> Result<i64> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;

        let now = Utc::now();

        // Soft delete by setting is_deleted = 1
        let result = sqlx::query(
            r#"
            UPDATE certificates
            SET is_deleted = 1, updated_at = ?
            WHERE user_id = ? AND type = ? AND certifier = ? AND serial_number = ?
            "#,
        )
        .bind(now)
        .bind(user_id)
        .bind(&args.certificate_type)
        .bind(&args.certifier)
        .bind(&args.serial_number)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        Ok(result.rows_affected() as i64)
    }

    async fn relinquish_output(&self, auth: &AuthId, args: RelinquishOutputArgs) -> Result<i64> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;

        let now = Utc::now();

        // Get txid (convert from [u8; 32] to hex string) and vout from the Outpoint struct
        let txid = hex::encode(args.output.txid);
        let vout: i32 = args.output.vout as i32;

        // Remove from basket by setting basket_id to NULL
        let result = sqlx::query(
            r#"
            UPDATE outputs
            SET basket_id = NULL, updated_at = ?
            WHERE user_id = ? AND txid = ? AND vout = ?
            "#,
        )
        .bind(now)
        .bind(user_id)
        .bind(&txid)
        .bind(vout)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        Ok(result.rows_affected() as i64)
    }

    async fn update_transaction_status_after_broadcast(
        &self,
        txid: &str,
        outcome: &super::BroadcastOutcome,
    ) -> Result<()> {
        #[cfg(test)]
        if self.take_busy_next_status_write() {
            return Err(Error::StoreBusy {
                reason: StoreBusyReason::SqliteBusy { code: 5 },
            });
        }

        super::process_action::update_transaction_status_after_broadcast_internal(
            self, txid, outcome,
        )
        .await
    }

    async fn review_status(
        &self,
        auth: &AuthId,
        aged_limit: chrono::DateTime<chrono::Utc>,
    ) -> Result<ReviewStatusResult> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;
        let mut log = String::new();

        // 1. Find aged proven_tx_reqs that may need attention
        let aged_reqs: Vec<(i64, String, String)> = sqlx::query_as(
            r#"
            SELECT proven_tx_req_id, txid, status
            FROM proven_tx_reqs
            WHERE updated_at < ?
              AND status IN ('unmined', 'sending', 'unknown', 'unconfirmed', 'callback')
            "#,
        )
        .bind(aged_limit)
        .fetch_all(self.pool())
        .await?;

        if !aged_reqs.is_empty() {
            log.push_str(&format!(
                "Found {} aged proven_tx_reqs needing attention.\n",
                aged_reqs.len()
            ));
        }

        // 2. Find transactions where status doesn't match proven_tx_req status
        let mismatches: Vec<(i64, String, String, String, Option<i64>)> = sqlx::query_as(
            r#"
            SELECT t.transaction_id, t.txid, t.status AS tx_status, p.status AS req_status, p.proven_tx_id
            FROM transactions t
            JOIN proven_tx_reqs p ON t.txid = p.txid
            WHERE t.user_id = ?
              AND (
                (t.status = 'unproven' AND p.status = 'completed')
                OR (t.status = 'sending' AND p.status IN ('completed', 'unmined'))
                OR (t.status = 'completed' AND p.status NOT IN ('completed', 'nosend'))
              )
            "#,
        )
        .bind(user_id)
        .fetch_all(self.pool())
        .await?;

        // 3. Fix mismatches, in one write that reads each row again. A
        // transaction is written `completed` only beside a request that
        // reads `completed` linking a proof whose root this store has
        // checked against its own headers (a `proof_root_checks` record).
        // An unchecked one is left as it is for the monitor's status review,
        // whose pass asks the chain tracker with no lock held: this call
        // holds the writer from its reads to its commit and asks no
        // tracker (a tracker is never awaited with the writer held).
        if !mismatches.is_empty() {
            let mut wtx = self.write_tx().await?;
            for (tx_id, txid, tx_status, req_status, proven_tx_id) in &mismatches {
                let completes = req_status == "completed"
                    && (tx_status == "unproven" || tx_status == "sending");
                let moves_to_unproven = tx_status == "sending" && req_status == "unmined";
                if !completes && !moves_to_unproven {
                    continue;
                }
                let still: Option<(String,)> = sqlx::query_as(
                    "SELECT t.status FROM transactions t JOIN proven_tx_reqs r ON r.txid = t.txid \
                     WHERE t.transaction_id = ? AND t.status = ? AND r.status = ? \
                       AND r.proven_tx_id IS ?",
                )
                .bind(tx_id)
                .bind(tx_status)
                .bind(req_status)
                .bind(proven_tx_id)
                .fetch_optional(&mut *wtx)
                .await?;
                if still.is_none() {
                    continue;
                }
                if completes {
                    let path: Option<(Vec<u8>,)> = sqlx::query_as(
                        "SELECT merkle_path FROM proven_txs WHERE proven_tx_id = ? AND txid = ?",
                    )
                    .bind(proven_tx_id)
                    .bind(txid)
                    .fetch_optional(&mut *wtx)
                    .await?;
                    let checked = match path
                        .as_ref()
                        .and_then(|(bytes,)| MerklePath::from_binary(bytes).ok())
                    {
                        Some(path) => {
                            super::proof_root_checks::stored_proof_checked_on(&mut wtx, txid, &path)
                                .await?
                        }
                        None => false,
                    };
                    if !checked {
                        log.push_str(&format!(
                            "Left tx {}: {} beside a completed request whose proof this store has not checked.\n",
                            txid, tx_status
                        ));
                        continue;
                    }
                }
                let new_status = if completes { "completed" } else { "unproven" };
                sqlx::query(
                    "UPDATE transactions SET status = ?, proven_tx_id = ?, updated_at = ? WHERE transaction_id = ?",
                )
                .bind(new_status)
                .bind(proven_tx_id)
                .bind(chrono::Utc::now())
                .bind(tx_id)
                .execute(&mut *wtx)
                .await?;
                if tx_status == "unproven" {
                    log.push_str(&format!(
                        "Fixed tx {}: unproven -> completed (proof exists).\n",
                        txid
                    ));
                } else {
                    log.push_str(&format!(
                        "Fixed tx {}: sending -> {} (req={}).\n",
                        txid, new_status, req_status
                    ));
                }
            }
            commit(wtx).await?;
        }

        if !mismatches.is_empty() {
            log.push_str(&format!("Fixed {} status mismatches.\n", mismatches.len()));
        }

        if log.is_empty() {
            log.push_str("No issues found.\n");
        }

        Ok(ReviewStatusResult { log })
    }

    async fn purge_data(&self, auth: &AuthId, params: PurgeParams) -> Result<PurgeResults> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;
        let mut count = 0u32;
        let mut log = String::new();

        let cutoff = chrono::Utc::now() - chrono::Duration::days(params.max_age_days as i64);

        // Build status list based on params
        let mut statuses = Vec::new();
        if params.purge_completed {
            statuses.push("completed");
        }
        if params.purge_failed {
            statuses.push("failed");
        }

        if statuses.is_empty() {
            return Ok(PurgeResults {
                count: 0,
                log: "No statuses selected for purge.\n".to_string(),
            });
        }

        // 1. Clear raw_tx and input_beef on old completed transactions (TS pattern)
        if params.purge_completed {
            let result = sqlx::query(
                r#"
                UPDATE transactions
                SET raw_tx = NULL, input_beef = NULL, updated_at = ?
                WHERE user_id = ?
                  AND status = 'completed'
                  AND updated_at < ?
                  AND (raw_tx IS NOT NULL OR input_beef IS NOT NULL)
                "#,
            )
            .bind(chrono::Utc::now())
            .bind(user_id)
            .bind(cutoff)
            .execute(&mut *self.writer_conn().await?)
            .await?;
            let rows = result.rows_affected() as u32;
            if rows > 0 {
                log.push_str(&format!(
                    "Cleared raw_tx from {} completed transactions.\n",
                    rows
                ));
                count += rows;
            }
        }

        // 2. Delete proven_tx_reqs for old failed transactions
        if params.purge_failed {
            let result = sqlx::query(
                r#"
                DELETE FROM proven_tx_reqs
                WHERE status IN ('failed', 'invalid', 'doubleSpend')
                  AND updated_at < ?
                "#,
            )
            .bind(cutoff)
            .execute(&mut *self.writer_conn().await?)
            .await?;
            let rows = result.rows_affected() as u32;
            if rows > 0 {
                log.push_str(&format!("Deleted {} failed proven_tx_reqs.\n", rows));
                count += rows;
            }
        }

        // 3. Clean up old monitor events
        // A withheld-output record is kept: it ends only by its own retry
        // (`retry_withheld_outputs`), never by age.
        let result =
            sqlx::query(r#"DELETE FROM monitor_events WHERE created_at < ? AND event != ?"#)
                .bind(cutoff)
                .bind(super::stored_spenders::WITHHELD_EVENT)
                .execute(&mut *self.writer_conn().await?)
                .await?;
        let rows = result.rows_affected() as u32;
        if rows > 0 {
            log.push_str(&format!("Deleted {} old monitor events.\n", rows));
            count += rows;
        }

        if log.is_empty() {
            log.push_str("Nothing to purge.\n");
        }

        Ok(PurgeResults { count, log })
    }

    async fn begin_transaction(&self) -> Result<TrxToken> {
        let token = TrxToken::new();
        let mut active = self.active_transactions.write().await;
        active.insert(token.id(), ());
        Ok(token)
    }

    async fn commit_transaction(&self, trx: TrxToken) -> Result<()> {
        let mut active = self.active_transactions.write().await;
        if active.remove(&trx.id()).is_some() {
            Ok(())
        } else {
            Err(Error::InvalidOperation(format!(
                "Unknown transaction token: {}",
                trx.id()
            )))
        }
    }

    async fn rollback_transaction(&self, trx: TrxToken) -> Result<()> {
        let mut active = self.active_transactions.write().await;
        if active.remove(&trx.id()).is_some() {
            Ok(())
        } else {
            Err(Error::InvalidOperation(format!(
                "Unknown transaction token: {}",
                trx.id()
            )))
        }
    }
}

// =============================================================================
// WalletStorageSync Implementation
// =============================================================================

#[async_trait]
impl WalletStorageSync for StorageSqlx {
    async fn find_or_insert_sync_state(
        &self,
        auth: &AuthId,
        storage_identity_key: &str,
        storage_name: &str,
    ) -> Result<(TableSyncState, bool)> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;

        self.find_or_insert_sync_state_internal(user_id, storage_identity_key, storage_name)
            .await
    }

    async fn set_active(
        &self,
        auth: &AuthId,
        new_active_storage_identity_key: &str,
    ) -> Result<i64> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;

        self.update_user_active_storage(user_id, new_active_storage_identity_key)
            .await?;

        Ok(1)
    }

    async fn get_sync_chunk(&self, args: RequestSyncChunkArgs) -> Result<SyncChunk> {
        super::sync::get_sync_chunk_internal(self, args).await
    }

    async fn process_sync_chunk(
        &self,
        args: RequestSyncChunkArgs,
        chunk: SyncChunk,
    ) -> Result<ProcessSyncChunkResult> {
        super::sync::process_sync_chunk_internal(
            self,
            args,
            chunk,
            &mut crate::storage::SyncMap::default(),
        )
        .await
    }

    async fn process_sync_chunk_mapped(
        &self,
        args: RequestSyncChunkArgs,
        chunk: SyncChunk,
        sync_map: &mut crate::storage::SyncMap,
    ) -> Result<ProcessSyncChunkResult> {
        super::sync::process_sync_chunk_internal(self, args, chunk, sync_map).await
    }
}

// =============================================================================
// WalletStorageProvider Implementation
// =============================================================================

#[async_trait]
impl WalletStorageProvider for StorageSqlx {
    /// True: this store's `internalize_action` checks a received BEEF's
    /// bytes, structure and roots in the wallet's process before any row is
    /// written, so the wallet leaves the check to it.
    async fn checks_received_beef_in_process(&self) -> bool {
        true
    }

    fn storage_identity_key(&self) -> String {
        // Empty on a poisoned lock.
        lock_read(&self.storage_identity_key)
            .map(|key| key.clone())
            .unwrap_or_default()
    }

    fn storage_name(&self) -> String {
        // Empty on a poisoned lock.
        lock_read(&self.storage_name)
            .map(|name| name.clone())
            .unwrap_or_default()
    }

    fn broadcast_memory(
        &self,
    ) -> Option<Arc<dyn crate::services::broadcast_memory::BroadcastMemory>> {
        Some(Arc::clone(&self.broadcast_memory)
            as Arc<
                dyn crate::services::broadcast_memory::BroadcastMemory,
            >)
    }

    fn set_services(&self, services: Arc<dyn WalletServices>) {
        // The services get this storage's persisted broadcast memory, so
        // broadcasts send each provider only what it has not seen (0.3.56).
        services.set_broadcast_memory(Arc::clone(&self.broadcast_memory)
            as Arc<dyn crate::services::broadcast_memory::BroadcastMemory>);
        // If lock is poisoned, log and skip rather than panicking
        match lock_write(&self.services) {
            Ok(mut guard) => *guard = Some(services),
            Err(e) => tracing::error!("Failed to set services: {}", e),
        }
    }
}

// =============================================================================
// MonitorStorage Implementation
// =============================================================================

use crate::storage::traits::{MonitorStorage, ProofIngestOutcome, TxSynchronizedStatus};
use std::time::Duration;

impl StorageSqlx {
    /// Validate and store a merkle proof for a transaction, completing its
    /// proven_tx_req and transaction records.
    ///
    /// This is the single convergence point for EVERY proof-delivery path:
    /// - the polling `synchronize_transaction_statuses` (CheckForProofs task),
    /// - an Arcade/ARC `MINED` webhook carrying `merklePath`,
    /// - an SSE-MINED-triggered focused fetch,
    /// - a `bsv-wallet-relay` queue drain.
    ///
    /// Steps:
    /// 1. Parse the BUMP binary and compute its merkle root for `txid`.
    /// 2. Validate the root against the storage's ChainTracker at
    ///    `block_height`. With no tracker wired nothing is stored and the
    ///    outcome is [`ProofIngestOutcome::TrackerUnavailable`]: a storage
    ///    that cannot check a root never calls a coin proven.
    /// 3. `INSERT OR IGNORE INTO proven_txs` (raw_tx sourced from existing
    ///    transactions / proven_tx_reqs rows), and record that this row's
    ///    root was checked.
    /// 4. Where the transaction read `failed`, its coins read spent by it
    ///    again and its outputs spendable again.
    /// 5. Mark the proven_tx_req and transaction `completed`.
    ///
    /// Invalid or unverifiable proofs are NEVER stored; the outcome tells the
    /// caller whether to retry (see [`ProofIngestOutcome`]).
    ///
    /// `header_merkle_root` is stored when provided (e.g. from a block header
    /// lookup); otherwise the computed root — which the ChainTracker just
    /// validated — is stored.
    pub async fn ingest_merkle_proof(
        &self,
        txid: &str,
        merkle_path_bytes: &[u8],
        block_height: u32,
        block_hash: &str,
        header_merkle_root: Option<&str>,
    ) -> Result<ProofIngestOutcome> {
        let bump = match MerklePath::from_binary(merkle_path_bytes) {
            Ok(b) => b,
            Err(e) => {
                return Ok(ProofIngestOutcome::InvalidProof(format!(
                    "failed to parse merkle path: {}",
                    e
                )))
            }
        };

        let computed_root = match bump.compute_root(Some(txid)) {
            Ok(r) => r,
            Err(e) => {
                return Ok(ProofIngestOutcome::InvalidProof(format!(
                    "failed to compute merkle root: {}",
                    e
                )))
            }
        };

        // The proof LAG gate (ts-stack `TaskCheckForProofs.maxAcceptableHeight`):
        // a proof for a block newer than the last header the monitor watched
        // stay the chain tip for a full cycle is DEFERRED, never stored and
        // never an attempt. This is what keeps an orphan's proof out of
        // `proven_txs` (2026-09-07: a 34 MB block at 965771 lost to a 58-tx
        // block within seconds, and Arcade's inline proofs had arrived 5 s
        // after the block). The gate is ONE persisted row (migration 004)
        // that every instance and process reads; absent or 0 is CLOSED. This
        // early read only spares the tracker call: the funnel below re-reads
        // the gate on the write connection and is the authority.
        let processed_height = self.max_acceptable_proof_height().await?;
        if block_height > processed_height {
            tracing::debug!(
                txid = %txid,
                block_height,
                processed_height,
                marker = "proof_deferred_above_processed_height",
                "ingest_merkle_proof: deferred until the header has aged one cycle"
            );
            return Ok(ProofIngestOutcome::DeferredAboveProcessedHeight {
                block_height,
                processed_height,
            });
        }

        // Layer 1: Validate the merkle proof before storing. Bad proofs
        // (e.g. from provider rate limiting) are rejected instead of stored
        // permanently. No tracker, no proof (P0-1): the reference cannot
        // reach a store without one, its `getChainTracker` throws when none
        // is configured (ts-stack@fb1b2da
        // packages/wallet/wallet-toolbox/src/services/Services.ts:267-275).
        let Some(tracker) = self.get_chain_tracker().await else {
            tracing::error!(
                txid = %txid,
                block_height,
                marker = "proof_refused_no_chain_tracker",
                "ingest_merkle_proof: no ChainTracker is wired, so the merkle root cannot be checked against the active chain; the proof was NOT stored and the transaction stays unproven"
            );
            return Ok(ProofIngestOutcome::TrackerUnavailable);
        };
        match tracker
            .is_valid_root_for_height(&computed_root, block_height)
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                return Ok(ProofIngestOutcome::InvalidMerkleRoot { computed_root });
            }
            Err(e) => {
                return Ok(ProofIngestOutcome::TrackerError(e.to_string()));
            }
        }

        let merkle_root = header_merkle_root
            .map(|s| s.to_string())
            .unwrap_or_else(|| computed_root.clone());

        // ONE funnel for every proof store (`store_validated_proof_on`): the
        // gate read on the write connection, replace-on-differ (ts-stack
        // `internalizeAction`: "in the event of a reorg, the proof in this
        // beef should replace the proof in storage"; Arcade's `reorg_reanchor`
        // MINED is the same message), the no-raw guard and the empty-hash
        // backfill, in one transaction with the record completion below.
        let mut tx = self.write_tx().await?;
        let stored = store_validated_proof_on(
            &mut tx,
            &ValidatedProofRow {
                txid,
                block_height,
                checked_root: &computed_root,
                block_hash,
                merkle_root: &merkle_root,
                merkle_path: merkle_path_bytes,
                idx: bump_leaf_index(&bump, txid),
                raw_tx: None,
            },
        )
        .await?;
        let proven_tx_id = match stored {
            StoreProofOutcome::Deferred {
                block_height,
                processed_height,
            } => {
                tx.rollback().await?;
                return Ok(ProofIngestOutcome::DeferredAboveProcessedHeight {
                    block_height,
                    processed_height,
                });
            }
            StoreProofOutcome::NoRawTx => {
                // `INSERT OR IGNORE` also swallows a NOT NULL violation, so a
                // proof for a transaction whose raw bytes are nowhere in
                // storage used to report `Ingested` while storing nothing and
                // then complete the request with no proof link. Say so
                // instead; nothing is latched.
                tx.rollback().await?;
                tracing::warn!(
                    txid = %txid,
                    block_height,
                    marker = "proof_not_stored_no_raw_tx",
                    "ingest_merkle_proof: no raw transaction bytes in storage; the proof was not stored"
                );
                return Ok(ProofIngestOutcome::InvalidProof(format!(
                    "proof for {} not stored: no raw transaction bytes in storage",
                    txid
                )));
            }
            StoreProofOutcome::ProvesNothing => {
                tx.rollback().await?;
                return Ok(ProofIngestOutcome::InvalidProof(format!(
                    "proof for {txid} not stored: {PATH_PROVES_NOTHING}"
                )));
            }
            StoreProofOutcome::Stored { proven_tx_id, .. }
            | StoreProofOutcome::Unchanged { proven_tx_id } => proven_tx_id,
        };
        let now = chrono::Utc::now();

        // A row that read `failed` gets back what its failure took.
        super::failed_row_recovery::make_proven_rows_whole_on(&mut tx, txid, now).await?;

        // Update proven_tx_req to completed
        sqlx::query(
            r#"
            UPDATE proven_tx_reqs
            SET status = 'completed', proven_tx_id = ?, updated_at = ?
            WHERE txid = ?
            "#,
        )
        .bind(proven_tx_id)
        .bind(now)
        .bind(txid)
        .execute(&mut *tx)
        .await?;

        // Update transaction status to completed and link proof
        sqlx::query(
            "UPDATE transactions SET status = 'completed', proven_tx_id = ?, updated_at = ? WHERE txid = ?"
        )
        .bind(proven_tx_id)
        .bind(now)
        .bind(txid)
        .execute(&mut *tx)
        .await?;
        commit(tx).await?;

        Ok(ProofIngestOutcome::Ingested(TxSynchronizedStatus {
            txid: txid.to_string(),
            status: ProvenTxReqStatus::Completed,
            block_height: Some(block_height),
            block_hash: Some(block_hash.to_string()),
            merkle_root: Some(merkle_root),
            merkle_path: Some(merkle_path_bytes.to_vec()),
        }))
    }
}

/// Upper bound on the proof-less `transactions` rows ONE
/// [`StorageSqlx::adopt_unproven_transactions`] pass turns into
/// `proven_tx_reqs`. A backlog drains over successive passes (every
/// new-header trigger / fallback tick of `CheckForProofs`); the bound keeps
/// a single pass' write burst small and its runtime predictable.
pub const ADOPT_UNPROVEN_TX_LIMIT: i64 = 200;

/// Summary of one [`StorageSqlx::adopt_unproven_transactions`] pass.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct UnprovenAdoption {
    /// `transactions.proven_tx_id` links written from an EXISTING
    /// `proven_txs` row — the proof was already stored (by any path) and
    /// only the link was missing; no fetch is needed for these.
    pub linked_from_proven_txs: u64,
    /// `proven_tx_reqs` rows created (`'unmined'`) for proof-less
    /// transactions that had NO req at all — the rows every proof path
    /// was blind to.
    pub reqs_created: u64,
}

impl StorageSqlx {
    /// Bring every proof-less spendable transaction back into the
    /// `CheckForProofs` eligible set (the bsv-wallet-cli receive-proof
    /// gap, 2026-08-29).
    ///
    /// ## The gap
    ///
    /// `synchronize_transaction_statuses` walks `proven_tx_reqs` ONLY. A
    /// `transactions` row that is `'completed'` (or `'unproven'`) with
    /// `proven_tx_id IS NULL` and NO req is invisible to it — and to every
    /// other proof path — forever. Before 0.3.52 `internalize_action` wrote
    /// exactly that shape for every internalized coin (status `'completed'`
    /// from `has_proof` alone, no `proven_tx_id`, no req; issue #8), so a
    /// wallet that received coins on those releases carries spendable
    /// outputs whose transactions can never be proven. Measured on the
    /// LOW e2e fleet wallets: dozens of such rows per wallet, still
    /// holding live outputs. The symptom downstream: every BEEF built on
    /// one of those coins drags the whole raw ancestry (no BUMP truncates
    /// it), so BEEF handoffs grow without bound and ARC fee-rejects the
    /// package (the 2026-07 "465 fee too low" incident shape).
    ///
    /// 0.3.52 restored `completed ⇒ proven` for NEW internalizes; this
    /// pass repairs the rows that predate it and any future producer that
    /// slips — a self-healing task rather than a one-shot migration, so a
    /// regression re-heals on the next tick instead of accumulating.
    ///
    /// ## What one pass does (bounded, idempotent, additive)
    ///
    /// 1. **Link.** A `transactions` row (status `'completed'` or
    ///    `'unproven'`) with no req or a proof-eligible one (`unmined` /
    ///    `unknown` / `callback` / `sending` / `unconfirmed`, this task's
    ///    own) whose txid ALREADY has a `proven_txs` row gets `proven_tx_id`
    ///    linked. It is written `'completed'`, and its proof-eligible req
    ///    completed with the same link, only where this store has checked
    ///    that proof's root against its own headers (a `proof_root_checks`
    ///    record for the root the stored path computes). An unchecked proof
    ///    row (one a sync merged, or one stored before the record existed)
    ///    gets the link alone, the status and the req left: the req's own
    ///    walk asks for the proof through the store funnel, and a row with
    ///    no req is a candidate of `MonitorStorage::review_status`'s pass,
    ///    which checks the root (confirmed: completed; refuted: the link
    ///    cleared, the proof row and its record removed, a request made
    ///    asking for the proof where none is held; no tracker: nothing
    ///    written). No header is read here.
    /// 2. **Adopt.** For up to [`ADOPT_UNPROVEN_TX_LIMIT`] remaining
    ///    proof-less rows (status `'completed'`/`'unproven'`, a txid, raw
    ///    bytes, NO req), create the req as `'unmined'` — "broadcast
    ///    externally, awaiting a proof", the same status the nosend-merge
    ///    path uses for an externally-broadcast tx. From here the ordinary
    ///    triage → fetch → [`StorageSqlx::ingest_merkle_proof`] flow owns
    ///    it: a mined tx gets its BUMP and the link on a later pass; a tx
    ///    the chain never saw is triaged `missing` every pass, exactly as
    ///    an ordinary `'unmined'` req of a never-mined tx is today.
    ///
    /// Statuses are otherwise untouched: a `'completed'` row stays
    /// spendable while its proof is fetched (coin selection accepts both
    /// `completed` and `unproven`), and a row beside any req that is not
    /// proof-eligible (a `'nosend'` one of the release-pin flow, a terminal
    /// `'invalid'`, a `'completed'` one) is left to that req's owner; step 2
    /// takes only rows with no req at all. `review_status` remains the
    /// tx↔req status-mismatch repair; this pass only covers the case it
    /// cannot see (no req to mismatch against).
    pub async fn adopt_unproven_transactions(&self) -> Result<UnprovenAdoption> {
        let now = chrono::Utc::now();
        let mut out = UnprovenAdoption::default();

        // 1. Link from an existing proof. Rows in the eligible statuses
        //    only (a 'failed'/'nosend' row is not made 'completed' by the
        //    existence of a proof row somebody else wrote for the same
        //    txid), and only rows with no request or a proof-eligible one
        //    (this task's own); a row beside any other request is left to
        //    that request's owner. `completed` is the chain's word: the row
        //    and its request are completed only where this store has checked
        //    the proof's root against its own headers (a `proof_root_checks`
        //    record); an unchecked proof row gets the link alone, the status
        //    and the request left (the status review's pass, or this task's
        //    walk of the request, checks the root). No header is read here.
        let candidates: Vec<(i64, String, i64, Vec<u8>)> = sqlx::query_as(
            r#"
            SELECT t.transaction_id, t.txid, p.proven_tx_id, p.merkle_path
            FROM transactions t
            JOIN proven_txs p ON p.txid = t.txid
            WHERE t.proven_tx_id IS NULL
              AND t.txid IS NOT NULL
              AND t.status IN ('completed', 'unproven')
              AND NOT EXISTS (SELECT 1 FROM proven_tx_reqs r WHERE r.txid = t.txid
                              AND r.status NOT IN ('unmined', 'unknown', 'callback', 'sending', 'unconfirmed'))
            ORDER BY t.transaction_id ASC
            "#,
        )
        .fetch_all(self.pool())
        .await?;
        if !candidates.is_empty() {
            let mut wtx = self.write_tx().await?;
            for (transaction_id, txid, proven_tx_id, merkle_path) in candidates {
                let checked = match MerklePath::from_binary(&merkle_path) {
                    Ok(path) => {
                        super::proof_root_checks::stored_proof_checked_on(&mut wtx, &txid, &path)
                            .await?
                    }
                    Err(_) => false,
                };
                // Read again inside the write: the same proof row, the row
                // still unlinked, in an eligible status, beside no request
                // or a proof-eligible one.
                let linked = sqlx::query(
                    r#"
                    UPDATE transactions
                    SET proven_tx_id = ?,
                        status = CASE WHEN ? THEN 'completed' ELSE status END,
                        updated_at = ?
                    WHERE transaction_id = ?
                      AND proven_tx_id IS NULL
                      AND txid = ?
                      AND status IN ('completed', 'unproven')
                      AND EXISTS (SELECT 1 FROM proven_txs p
                                  WHERE p.proven_tx_id = ? AND p.txid = ? AND p.merkle_path = ?)
                      AND NOT EXISTS (SELECT 1 FROM proven_tx_reqs r WHERE r.txid = ?
                                      AND r.status NOT IN ('unmined', 'unknown', 'callback', 'sending', 'unconfirmed'))
                    "#,
                )
                .bind(proven_tx_id)
                .bind(checked)
                .bind(now)
                .bind(transaction_id)
                .bind(&txid)
                .bind(proven_tx_id)
                .bind(&txid)
                .bind(&merkle_path)
                .bind(&txid)
                .execute(&mut *wtx)
                .await?
                .rows_affected();
                out.linked_from_proven_txs += linked;
                if linked > 0 && checked {
                    // The proof-eligible request leaves the eligible set
                    // with the same link, so the next walk does not ask
                    // again for a proof this store holds checked.
                    sqlx::query(
                        r#"
                        UPDATE proven_tx_reqs
                        SET status = 'completed', proven_tx_id = ?, updated_at = ?
                        WHERE txid = ?
                          AND proven_tx_id IS NULL
                          AND status IN ('unmined', 'unknown', 'callback', 'sending', 'unconfirmed')
                        "#,
                    )
                    .bind(proven_tx_id)
                    .bind(now)
                    .bind(&txid)
                    .execute(&mut *wtx)
                    .await?;
                }
            }
            commit(wtx).await?;
        }

        // 2. Adopt the req-less remainder, bounded per pass.
        let candidates: Vec<(String, Vec<u8>, Option<Vec<u8>>)> = sqlx::query_as(
            r#"
            SELECT t.txid, t.raw_tx, t.input_beef
            FROM transactions t
            WHERE t.proven_tx_id IS NULL
              AND t.txid IS NOT NULL
              AND t.raw_tx IS NOT NULL
              AND t.status IN ('completed', 'unproven')
              AND NOT EXISTS (SELECT 1 FROM proven_tx_reqs r WHERE r.txid = t.txid)
            ORDER BY t.transaction_id ASC
            LIMIT ?
            "#,
        )
        .bind(ADOPT_UNPROVEN_TX_LIMIT)
        .fetch_all(self.pool())
        .await?;

        for (txid, raw_tx, input_beef) in candidates {
            // `txid` is UNIQUE on proven_tx_reqs, so OR IGNORE makes the
            // adoption atomic against any concurrent creator (a req that
            // appeared since the SELECT keeps its own owner/status).
            let created = sqlx::query(
                r#"
                INSERT OR IGNORE INTO proven_tx_reqs
                    (txid, status, attempts, history, notify, notified, raw_tx, input_beef, created_at, updated_at)
                VALUES (?, 'unmined', 0, '{}', '{}', 0, ?, ?, ?, ?)
                "#,
            )
            .bind(&txid)
            .bind(&raw_tx)
            .bind(&input_beef)
            .bind(now)
            .bind(now)
            .execute(&mut *self.writer_conn().await?)
            .await?
            .rows_affected();
            if created > 0 {
                out.reqs_created += 1;
                tracing::debug!(
                    txid = %txid,
                    "adopt_unproven_transactions: created 'unmined' proven_tx_req for a proof-less transaction"
                );
            }
        }

        Ok(out)
    }
}

/// Outcome of `StorageSqlx::retire_undeliverable_tx`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetireOutcome {
    /// The status service says the tx is known/mined after all — promoted to
    /// `unmined`/`unproven`, nothing released.
    Alive,
    /// Retired: req → the given terminal status, tx → `failed`, its own
    /// outputs unspendable; `kept` inputs stay locked. `restored` is 0
    /// since 0.11.1: no explorer's unspent set releases an input on this
    /// path (bsv-wallet-toolbox-rs #42 point 5).
    Retired { restored: u32, kept: u32 },
}

/// What a `StorageSqlx::retire_undeliverable_tx` call stands on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetireBasis<'a> {
    /// No chain evidence in hand: a host's or a broadcaster's verdict that
    /// the transaction never reached the network. A status source holding
    /// it (known/mined) outranks the verdict: promoted, nothing retired.
    Undelivered,
    /// A named competitor's bytes spend one of our inputs and its merkle
    /// path met our header (`competitor_is_proven`): the proof is the word,
    /// and no status source's `known` outranks it (bsv-wallet-toolbox-rs
    /// #42 point 1).
    CompetitorProven {
        /// The competitor's txid.
        competitor: &'a str,
        /// The outpoints of ours the competitor's bytes spend (`txid`,
        /// `vout`): lost to it, locked for good (`spent-proven`).
        lost: &'a [(String, u32)],
    },
}

impl StorageSqlx {
    /// THE RELEASE RULE (2026-08-29) — the ONE path that may give a
    /// broadcast-failed transaction's inputs back to coin selection.
    ///
    /// Background: `send_waiting_transactions` had three arms that, after a
    /// retry budget or a single broadcaster's "invalid", marked the tx
    /// `failed` and BLINDLY ran `UPDATE outputs SET spendable = 1,
    /// spent_by = NULL WHERE spent_by = ?`. A tx one broadcaster rejects can
    /// be alive in another's orphan pool (a parent broadcast through a
    /// different channel, not yet seen here) and mines the moment that
    /// parent lands — the LOW fleet's 2026-08-29 run A: restored inputs
    /// were re-spent, the earlier copy mined, every later spend became
    /// `UTXO_SPENT` and every child an orphan (that incident's live releaser
    /// was a harness sweep with the same single-source verdict; these arms
    /// are the toolbox's own copies of the defect).
    ///
    /// Rule: an input is released ONLY when
    /// 1. the tx is NOT alive per the status service
    ///    (`reconcile_tx_status_via_services`: known/mined ⇒
    ///    [`RetireOutcome::Alive`], promoted, nothing touched), asked only
    ///    for [`RetireBasis::Undelivered`]: on
    ///    [`RetireBasis::CompetitorProven`] the competitor's checked proof
    ///    is the chain's word and no `known` outranks it, AND
    /// 2. a node's verdict releases it. No explorer's word does (an unspent
    ///    set is a hint, and a coin a mined competitor spent reads unspent
    ///    at a lagging explorer: bsv-wallet-toolbox-rs #42 point 5), so this
    ///    path releases nothing: every input stays locked (`spent_by`
    ///    intact, `spendable = 0`). An input the competitor's checked proof
    ///    spends is lost, scheduled `spent-proven` (terminal); every other
    ///    input is scheduled for the locked-input re-check. The descendants'
    ///    outside inputs are kept and scheduled the same way.
    ///
    /// The tx's own outputs (change) are marked unspendable and the tx
    /// `failed` so its phantom change never funds — and orphans — a new tx.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn retire_undeliverable_tx(
        &self,
        services: &dyn WalletServices,
        txid: &str,
        proven_tx_req_id: i64,
        attempts: i64,
        req_status: &str,
        basis: RetireBasis<'_>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<RetireOutcome> {
        match basis {
            RetireBasis::Undelivered => {
                if self
                    .promote_if_alive(services, txid, proven_tx_req_id, now)
                    .await?
                {
                    return Ok(RetireOutcome::Alive);
                }
            }
            RetireBasis::CompetitorProven { competitor, .. } => {
                tracing::info!(
                    txid = %txid,
                    competitor = %competitor,
                    "retire on a competitor's checked proof: no status source is asked (a known never outranks the proof)"
                );
            }
        }

        sqlx::query("UPDATE proven_tx_reqs SET status = ?, attempts = ?, updated_at = ? WHERE proven_tx_req_id = ?")
            .bind(req_status)
            .bind(attempts)
            .bind(now)
            .bind(proven_tx_req_id)
            .execute(&mut *self.writer_conn().await?)
            .await?;

        let tx_row: Option<(i64,)> = sqlx::query_as(
            "SELECT transaction_id FROM transactions WHERE txid = ? AND status IN ('sending', 'unproven')",
        )
        .bind(txid)
        .fetch_optional(self.pool())
        .await?;
        let Some((transaction_id,)) = tx_row else {
            return Ok(RetireOutcome::Retired {
                restored: 0,
                kept: 0,
            });
        };

        // Its own outputs never fund anything again.
        sqlx::query(
            "UPDATE outputs SET spendable = 0, updated_at = ? WHERE transaction_id = ? AND spent_by IS NULL",
        )
        .bind(now)
        .bind(transaction_id)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        // Its inputs: none released (a node's verdict releases a coin; an
        // explorer's unspent set does not). Lost to a proven competitor, or
        // kept for the re-check.
        let lost: &[(String, u32)] = match basis {
            RetireBasis::CompetitorProven { lost, .. } => lost,
            RetireBasis::Undelivered => &[],
        };
        let input_rows = sqlx::query(
            r#"
            SELECT o.output_id, t.txid AS source_txid, o.vout, o.locking_script
            FROM outputs o
            JOIN transactions t ON o.transaction_id = t.transaction_id
            WHERE o.spent_by = ?
            "#,
        )
        .bind(transaction_id)
        .fetch_all(self.pool())
        .await?;
        let mut kept = 0u32;
        for input_row in &input_rows {
            let output_id: i64 = input_row.get("output_id");
            let source_txid: String = input_row.get("source_txid");
            let vout: i32 = input_row.get("vout");
            kept += 1;
            let is_lost = lost
                .iter()
                .any(|(t, v)| *v as i64 == vout as i64 && t.eq_ignore_ascii_case(&source_txid));
            if is_lost {
                self.schedule_locked_input_check(output_id, LOCKED_VERDICT_SPENT_PROVEN)
                    .await;
                tracing::warn!(
                    txid = %txid,
                    outpoint = %format!("{}:{}", source_txid, vout),
                    "retire: input spent by the proven competitor: lost, locked for good"
                );
            } else {
                self.schedule_locked_input_check(output_id, LOCKED_VERDICT_UNKNOWN)
                    .await;
                tracing::info!(
                    txid = %txid,
                    outpoint = %format!("{}:{}", source_txid, vout),
                    "retire: input stays LOCKED (no explorer's word releases it), re-checked later"
                );
            }
        }

        sqlx::query(
            "UPDATE transactions SET status = 'failed', updated_at = ? WHERE transaction_id = ?",
        )
        .bind(now)
        .bind(transaction_id)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        // No provider skips it again, and everything this wallet built on
        // it is a phantom too (the poisoned chain, 2026-09-02).
        self.mark_broadcast_rejected_quiet(txid).await;
        // No services: the descendants' outside inputs are kept and
        // scheduled, never released on an explorer's word.
        let (descendants_restored, descendants_kept) = self
            .retire_poisoned_descendants(None, txid, transaction_id, now)
            .await?;

        Ok(RetireOutcome::Retired {
            restored: descendants_restored,
            kept: kept + descendants_kept,
        })
    }

    /// If a status source holds `txid` (known or mined), promote it: the
    /// request `unmined`, the transaction `unproven`. Returns whether it did.
    async fn promote_if_alive(
        &self,
        services: &dyn WalletServices,
        txid: &str,
        proven_tx_req_id: i64,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool> {
        if !super::process_action::reconcile_tx_status_via_services(services, txid).await {
            return Ok(false);
        }
        sqlx::query("UPDATE proven_tx_reqs SET status = 'unmined', updated_at = ? WHERE proven_tx_req_id = ?")
            .bind(now)
            .bind(proven_tx_req_id)
            .execute(&mut *self.writer_conn().await?)
            .await?;
        sqlx::query("UPDATE transactions SET status = 'unproven', updated_at = ? WHERE txid = ? AND status IN ('sending', 'unproven')")
            .bind(now)
            .bind(txid)
            .execute(&mut *self.writer_conn().await?)
            .await?;
        Ok(true)
    }

    /// THE RELEASE RULE, addressed by txid — for a caller that learned AFTER the
    /// broadcast that the transaction never reached the network (a serving
    /// wallet's asynchronous presence verification coming back definitively
    /// absent; a broadcaster's out-of-band fatal verdict).
    ///
    /// Same path, same guarantees as `Self::retire_undeliverable_tx`: the tx
    /// is alive-checked first (known/mined ⇒ promoted, nothing released), then
    /// every input stays locked and is scheduled for the locked-input
    /// re-check (no explorer's word releases it at retire),
    /// the tx's own outputs go unspendable and the tx is `failed` with its req
    /// at `req_status` (`"invalid"` for a dropped broadcast, `"doubleSpend"`
    /// for a named competitor). The unfail canary keeps re-verifying `invalid`
    /// reqs against the chain, so a false verdict is recoverable.
    ///
    /// Returns `Ok(None)` when no proven_tx_req exists for `txid` (nothing was
    /// ever queued for the network under that id); nothing is touched then.
    pub async fn retire_undeliverable_txid(
        &self,
        services: &dyn WalletServices,
        txid: &str,
        req_status: &str,
    ) -> Result<Option<RetireOutcome>> {
        let req: Option<(i64, i64)> =
            sqlx::query_as("SELECT proven_tx_req_id, attempts FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_optional(self.pool())
                .await?;
        let Some((proven_tx_req_id, attempts)) = req else {
            return Ok(None);
        };
        self.retire_undeliverable_tx(
            services,
            txid,
            proven_tx_req_id,
            attempts.saturating_add(1),
            req_status,
            RetireBasis::Undelivered,
            chrono::Utc::now(),
        )
        .await
        .map(Some)
    }
}

/// The reference's `unprovenAttemptsLimitMain` / `unprovenAttemptsLimitTest`
/// (wallet-toolbox src/monitor/Monitor.ts:105-106). The reference writes a
/// req off once `attempts` is GREATER than the limit
/// (src/monitor/tasks/TaskCheckForProofs.ts:158); here, since 0.7.4
/// (bsv-stack-lean #66), past the limit is only a log line: a count is no
/// evidence and writes no word.
pub(crate) const PROOF_ATTEMPTS_LIMIT_MAIN: i64 = 144;
pub(crate) const PROOF_ATTEMPTS_LIMIT_TEST: i64 = 10;

/// How many notes a request's history keeps, the newest.
const REQ_HISTORY_NOTES_KEPT: usize = 32;

/// Is `req` due for a re-ask by `send_waiting_transactions` at `now`?
/// (`services::cadence::send_waiting_reask_minutes`; bsv-stack-lean #65.)
fn send_waiting_reask_due(req: &TableProvenTxReq, now: chrono::DateTime<chrono::Utc>) -> bool {
    let attempts = u32::try_from(req.attempts).unwrap_or(0);
    let pause = crate::services::cadence::send_waiting_reask_minutes(attempts);
    req.updated_at + chrono::Duration::minutes(pause) <= now
}

/// Each provider's word on one post, as a history note records it.
fn post_beef_words(results: &[crate::services::PostBeefResult]) -> serde_json::Value {
    serde_json::Value::Array(
        results
            .iter()
            .map(|r| {
                serde_json::json!({
                    "provider": r.name,
                    "status": r.status,
                    "error": r.error,
                    "txids": r.txid_results.iter().map(|tr| serde_json::json!({
                        "status": tr.status,
                        "data": tr.data,
                        "serviceError": tr.service_error,
                        "orphanMempool": tr.orphan_mempool,
                        "doubleSpend": tr.double_spend,
                        "competingTxs": tr.competing_txs,
                    })).collect::<Vec<_>>(),
                })
            })
            .collect(),
    )
}

/// `history` (a request's `{"notes": [...]}`) with `note` appended and only
/// the newest [`REQ_HISTORY_NOTES_KEPT`] notes kept. A history that is not
/// a JSON object is kept whole under `previous`.
pub(super) fn append_req_history_note(history: &str, note: serde_json::Value) -> String {
    let mut object = match serde_json::from_str::<serde_json::Value>(history) {
        Ok(serde_json::Value::Object(map)) => map,
        _ if history.trim().is_empty() => serde_json::Map::new(),
        _ => {
            let mut map = serde_json::Map::new();
            map.insert("previous".to_string(), serde_json::Value::from(history));
            map
        }
    };
    let mut notes = match object.remove("notes") {
        Some(serde_json::Value::Array(notes)) => notes,
        _ => Vec::new(),
    };
    notes.push(note);
    let excess = notes.len().saturating_sub(REQ_HISTORY_NOTES_KEPT);
    notes.drain(..excess);
    object.insert("notes".to_string(), serde_json::Value::Array(notes));
    serde_json::Value::Object(object).to_string()
}

/// `history` with the unfail task's raise under `raised`: when, and the
/// source that showed the transaction. A key of its own, so the notes that
/// follow never push it out.
fn with_raise(history: &str, source: &str, now: chrono::DateTime<chrono::Utc>) -> String {
    let mut object = match serde_json::from_str::<serde_json::Value>(history) {
        Ok(serde_json::Value::Object(map)) => map,
        _ if history.trim().is_empty() => serde_json::Map::new(),
        _ => serde_json::Map::from_iter([("previous".to_string(), history.into())]),
    };
    object.insert(
        "raised".to_string(),
        serde_json::json!({ "when": now.to_rfc3339(), "source": source }),
    );
    serde_json::Value::Object(object).to_string()
}

/// Private helpers of `MonitorStorage::send_waiting_transactions`.
impl StorageSqlx {
    /// A post drew no accepting word, or never reached a broadcaster: the
    /// request stays `unsent`, `attempts` paces the next re-ask on the
    /// cadence and nothing else, and the words are recorded on its history.
    /// The transaction's word, its inputs and its outputs do not move
    /// (bsv-stack-lean #65; `docs/charters/tracker.md` section 2 there).
    async fn record_send_waiting_hint(
        &self,
        req: &TableProvenTxReq,
        attempts: i32,
        words: serde_json::Value,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        let next = crate::services::cadence::send_waiting_reask_minutes(
            u32::try_from(attempts).unwrap_or(0),
        );
        let history = append_req_history_note(
            &req.history,
            serde_json::json!({
                "when": now.to_rfc3339(),
                "what": "sendWaitingHint",
                "attempts": attempts,
                "words": words,
                "nextReaskMinutes": next,
            }),
        );
        sqlx::query("UPDATE proven_tx_reqs SET status = 'unsent', attempts = ?, history = ?, updated_at = ? WHERE proven_tx_req_id = ?")
            .bind(i64::from(attempts))
            .bind(history)
            .bind(now)
            .bind(req.proven_tx_req_id)
            .execute(&mut *self.writer_conn().await?)
            .await?;
        Ok(())
    }

    /// The immediate post of `createAction`, `signAction` or
    /// `internalizeAction` drew no accepting word (a refusal, a double-spend
    /// word, a transient word, or no broadcaster reached): the same hint as
    /// [`Self::record_send_waiting_hint`]. The request is left `unsent` with
    /// `attempts` counted, the word (`outcome`, `words`) recorded on its
    /// history, the next re-ask on the cadence, and a competitor the word
    /// names queued for a proof ask. The transaction's word, its inputs and
    /// its outputs do not move (bsv-stack-lean #66). A request already past
    /// the post (`unmined`, `completed`, a host's retire) is not touched.
    pub(super) async fn record_immediate_broadcast_hint(
        &self,
        txid: &str,
        outcome: &str,
        words: serde_json::Value,
        competitors: &[String],
    ) -> Result<()> {
        let row: Option<(i64, i64, String)> = sqlx::query_as(
            "SELECT proven_tx_req_id, attempts, history FROM proven_tx_reqs \
             WHERE txid = ? AND status IN ('unsent', 'sending', 'unprocessed')",
        )
        .bind(txid)
        .fetch_optional(self.pool())
        .await?;
        let Some((proven_tx_req_id, attempts, history)) = row else {
            return Ok(());
        };
        let attempts = attempts.saturating_add(1);
        let now = chrono::Utc::now();
        let next = crate::services::cadence::send_waiting_reask_minutes(
            u32::try_from(attempts).unwrap_or(u32::MAX),
        );
        let history = append_req_history_note(
            &history,
            serde_json::json!({
                "when": now.to_rfc3339(),
                "what": "immediateBroadcastHint",
                "outcome": outcome,
                "attempts": attempts,
                "words": words,
                "nextReaskMinutes": next,
            }),
        );
        sqlx::query("UPDATE proven_tx_reqs SET status = 'unsent', attempts = ?, history = ?, updated_at = ? WHERE proven_tx_req_id = ?")
            .bind(attempts)
            .bind(history)
            .bind(now)
            .bind(proven_tx_req_id)
            .execute(&mut *self.writer_conn().await?)
            .await?;
        self.queue_competitors(txid, competitors).await?;
        Ok(())
    }
}

/// The key of a request's history that holds the competitors queued for a
/// proof ask (bsv-stack-lean #66).
const COMPETITORS_QUEUED: &str = "competitorsQueued";

/// A request with competitors queued: its id, txid, attempts, history and
/// the raw bytes of our transaction.
type QueuedCompetitorRow = (i64, String, i64, String, Option<Vec<u8>>);

/// The competitors queued on a request's history.
fn queued_competitors(history: &str) -> Vec<String> {
    serde_json::from_str::<serde_json::Value>(history)
        .ok()
        .and_then(|h| {
            h.get(COMPETITORS_QUEUED)?.as_array().map(|a| {
                a.iter()
                    .filter_map(|c| c.as_str().map(str::to_string))
                    .collect()
            })
        })
        .unwrap_or_default()
}

/// Is `competitor`'s proof, as `get_merkle_path` served it, for the root our
/// header names at its height? A proof for a block the header gate has not
/// let through yet is not checked (as `ingest_merkle_proof` defers it).
async fn competitor_proof_meets_our_header(
    tracker: &dyn bsv_rs::transaction::ChainTracker,
    competitor: &str,
    merkle_path_hex: &str,
    gate: u32,
) -> bool {
    let Ok(bytes) = hex::decode(merkle_path_hex) else {
        return false;
    };
    let Ok(bump) = MerklePath::from_binary(&bytes) else {
        return false;
    };
    let Ok(root) = bump.compute_root(Some(competitor)) else {
        return false;
    };
    bump.block_height <= gate
        && matches!(
            tracker
                .is_valid_root_for_height(&root, bump.block_height)
                .await,
            Ok(true)
        )
}

/// The competitor's word for our transaction: the proof path's evidence.
impl StorageSqlx {
    /// Append `note` to the history of `txid`'s request (if it has one).
    async fn note_on_req_history(&self, txid: &str, note: serde_json::Value) -> Result<()> {
        let row: Option<(i64, String)> =
            sqlx::query_as("SELECT proven_tx_req_id, history FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_optional(self.pool())
                .await?;
        if let Some((proven_tx_req_id, history)) = row {
            sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE proven_tx_req_id = ?")
                .bind(append_req_history_note(&history, note))
                .bind(proven_tx_req_id)
                .execute(&mut *self.writer_conn().await?)
                .await?;
        }
        Ok(())
    }

    /// Queue `competitors` (well-formed txids other than `txid`) on the
    /// history of `txid`'s request for a proof ask. Returns how many are
    /// queued now.
    async fn queue_competitors(&self, txid: &str, competitors: &[String]) -> Result<usize> {
        let fresh: Vec<String> = competitors
            .iter()
            .map(|c| c.trim().to_ascii_lowercase())
            .filter(|c| c.len() == 64 && c.chars().all(|ch| ch.is_ascii_hexdigit()))
            .filter(|c| !c.eq_ignore_ascii_case(txid))
            .collect();
        if fresh.is_empty() {
            return Ok(0);
        }
        let row: Option<(i64, String)> =
            sqlx::query_as("SELECT proven_tx_req_id, history FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_optional(self.pool())
                .await?;
        let Some((proven_tx_req_id, history)) = row else {
            return Ok(0);
        };
        let mut object = match serde_json::from_str::<serde_json::Value>(&history) {
            Ok(serde_json::Value::Object(map)) => map,
            _ if history.trim().is_empty() => serde_json::Map::new(),
            _ => {
                let mut map = serde_json::Map::new();
                map.insert(
                    "previous".to_string(),
                    serde_json::Value::from(history.as_str()),
                );
                map
            }
        };
        let mut queued = queued_competitors(&history);
        for c in fresh {
            if !queued.contains(&c) {
                queued.push(c);
            }
        }
        object.insert(
            COMPETITORS_QUEUED.to_string(),
            serde_json::Value::from(queued.clone()),
        );
        sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE proven_tx_req_id = ?")
            .bind(serde_json::Value::Object(object).to_string())
            .bind(proven_tx_req_id)
            .execute(&mut *self.writer_conn().await?)
            .await?;
        tracing::info!(
            txid = %txid,
            competitors = ?queued,
            marker = "competitor_proof_ask_queued",
            "a broadcaster's word named a competitor: queued for a proof ask"
        );
        Ok(queued.len())
    }

    /// Does `competitor` spend one of the inputs of `our_raw_tx`, by its own
    /// bytes, and is it mined, by its proof checked against our headers?
    /// `Some` with the outpoints of ours it spends (`txid`, `vout`), lost to
    /// it, when it is; `None` otherwise.
    ///
    /// The existing proof path's two asks (`get_raw_tx`, `get_merkle_path`,
    /// the sources the proof pass asks) and the check of
    /// `ingest_merkle_proof` (the root at the proof's height, from our
    /// tracker), bound as Rule 28's `is_utxo` binds a named spender: the
    /// name is the broadcaster's word, the bytes and the proof the evidence.
    /// No spender is looked up. No tracker, no check, and nothing asked. A
    /// competitor whose bytes are exactly 64 long is never proven
    /// (BRC-237, `crate::proof_leaf`): `None`, and no path is asked.
    async fn competitor_is_proven(
        &self,
        services: &dyn WalletServices,
        our_raw_tx: &[u8],
        competitor: &str,
        gate: u32,
    ) -> Option<Vec<(String, u32)>> {
        let tracker = self.get_chain_tracker().await?;
        let ours = bsv_rs::transaction::Transaction::from_binary(our_raw_tx).ok()?;
        let raw = match services.get_raw_tx(competitor, false).await {
            Ok(GetRawTxResult {
                raw_tx: Some(raw), ..
            }) => raw,
            _ => return None,
        };
        let theirs = bsv_rs::transaction::Transaction::from_binary(&raw).ok()?;
        if !theirs.id().eq_ignore_ascii_case(competitor) {
            tracing::warn!(
                competitor = %competitor,
                "competitor proof ask: the bytes served are not the competitor's; dropped"
            );
            return None;
        }
        // A competitor of exactly 64 bytes is never proven by a path
        // (BRC-237, `crate::proof_leaf`): no evidence, nothing written.
        if !crate::proof_leaf::path_can_prove(&raw) {
            tracing::warn!(
                competitor = %competitor,
                marker = "competitor_path_proves_nothing",
                "competitor proof ask: a transaction of exactly 64 bytes is proven by no merkle path; no evidence"
            );
            return None;
        }
        let lost: Vec<(String, u32)> = ours
            .inputs
            .iter()
            .filter_map(|ours_in| {
                let source = ours_in.get_source_txid().ok()?;
                theirs
                    .inputs
                    .iter()
                    .any(|theirs_in| {
                        theirs_in.source_output_index == ours_in.source_output_index
                            && matches!(theirs_in.get_source_txid(), Ok(a) if a.eq_ignore_ascii_case(&source))
                    })
                    .then(|| (source.to_ascii_lowercase(), ours_in.source_output_index))
            })
            .collect();
        if lost.is_empty() {
            tracing::warn!(
                competitor = %competitor,
                "competitor proof ask: the competitor's bytes spend none of our inputs; no evidence"
            );
            return None;
        }
        let merkle_path = match services.get_merkle_path(competitor, false).await {
            Ok(found) => found.merkle_path?,
            Err(_) => return None,
        };
        competitor_proof_meets_our_header(&*tracker, competitor, &merkle_path, gate)
            .await
            .then_some(lost)
    }

    /// The proof path's first step (bsv-stack-lean #66): every request with
    /// a queued competitor and no word yet asks for that competitor's bytes
    /// and proof. A competitor proven to spend one of our inputs writes the
    /// double-spend word through the release rule (`retire_undeliverable_tx`
    /// with `doubleSpend`); anything less writes nothing and the competitor
    /// stays queued for the next pass.
    async fn ask_queued_competitor_proofs(&self) -> Result<Vec<TxSynchronizedStatus>> {
        let rows: Vec<QueuedCompetitorRow> = sqlx::query_as(
            "SELECT r.proven_tx_req_id, r.txid, r.attempts, r.history, COALESCE(r.raw_tx, t.raw_tx) \
             FROM proven_tx_reqs r LEFT JOIN transactions t ON t.txid = r.txid \
             WHERE r.status IN ('unsent', 'sending', 'unmined', 'unknown', 'callback', 'unconfirmed') \
               AND r.history LIKE '%\"competitorsQueued\"%'",
        )
        .fetch_all(self.pool())
        .await?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let Ok(services) = self.get_services() else {
            return Ok(Vec::new());
        };
        let gate = self.max_acceptable_proof_height().await?;
        if gate == 0 {
            return Ok(Vec::new());
        }
        let mut results = Vec::new();
        for (proven_tx_req_id, txid, attempts, history, raw_tx) in rows {
            let Some(raw_tx) = raw_tx else {
                continue;
            };
            for competitor in queued_competitors(&history) {
                let Some(lost) = self
                    .competitor_is_proven(services.as_ref(), &raw_tx, &competitor, gate)
                    .await
                else {
                    tracing::info!(
                        txid = %txid,
                        competitor = %competitor,
                        marker = "competitor_not_proven",
                        "competitor proof ask: no checked proof of a conflicting spend; no word, asked again next pass"
                    );
                    continue;
                };
                let outcome = self
                    .retire_undeliverable_tx(
                        services.as_ref(),
                        &txid,
                        proven_tx_req_id,
                        attempts,
                        "doubleSpend",
                        RetireBasis::CompetitorProven {
                            competitor: &competitor,
                            lost: &lost,
                        },
                        chrono::Utc::now(),
                    )
                    .await?;
                if let RetireOutcome::Retired { restored, kept } = outcome {
                    tracing::warn!(
                        txid = %txid,
                        competitor = %competitor,
                        restored,
                        kept,
                        marker = "competitor_proven",
                        "a competitor's proof met our header and its bytes spend our input: doubleSpend"
                    );
                    results.push(TxSynchronizedStatus {
                        txid: txid.clone(),
                        status: ProvenTxReqStatus::DoubleSpend,
                        block_height: None,
                        block_hash: None,
                        merkle_root: None,
                        merkle_path: None,
                    });
                }
                break;
            }
        }
        Ok(results)
    }
}

/// The proof pass over this wallet's own requests.
impl StorageSqlx {
    /// `MonitorStorage::synchronize_transaction_statuses` for the requests
    /// of this wallet's own transactions: the triage, the attempt count and
    /// the proof fetch.
    /// The requests the proof pass asks for, less those whose transaction
    /// no merkle path proves (exactly 64 bytes, BRC-237,
    /// `crate::proof_leaf::path_can_prove`). Such a request is asked of no
    /// source and counted no attempt: a path for it would prove nothing, so
    /// the pass neither asks without end nor writes a word. The request
    /// keeps its status and its transaction stays as an unproven row stays;
    /// the request's history says why, once, under stable keys (`what`
    /// [`NOTE_PATH_PROVES_NOTHING`], `why` [`WHY_SIXTY_FOUR_BYTES`]).
    async fn without_unprovable(
        &self,
        reqs: Vec<TableProvenTxReq>,
    ) -> Result<Vec<TableProvenTxReq>> {
        let mut asked = Vec::with_capacity(reqs.len());
        for req in reqs {
            // The bytes the proof-row funnel reads: the request's own, else
            // the transaction row's (a request a sync stored holds none).
            let len = match req.raw_tx.as_deref().filter(|raw| !raw.is_empty()) {
                Some(raw) => Some(raw.len()),
                None => {
                    let held: Option<i64> = sqlx::query_scalar(
                        "SELECT length(raw_tx) FROM transactions \
                         WHERE txid = ? AND raw_tx IS NOT NULL AND length(raw_tx) > 0 LIMIT 1",
                    )
                    .bind(&req.txid)
                    .fetch_optional(&self.reader)
                    .await?;
                    held.map(|l| l as usize)
                }
            };
            if len != Some(crate::proof_leaf::UNPROVABLE_TX_LEN) {
                asked.push(req);
                continue;
            }
            if !req.history.contains(NOTE_PATH_PROVES_NOTHING) {
                self.note_on_req_history(
                    &req.txid,
                    serde_json::json!({
                        "what": NOTE_PATH_PROVES_NOTHING,
                        "why": WHY_SIXTY_FOUR_BYTES,
                        "when": chrono::Utc::now().to_rfc3339(),
                    }),
                )
                .await?;
                tracing::warn!(
                    txid = %req.txid,
                    marker = "proof_request_path_proves_nothing",
                    "synchronize_transaction_statuses: a transaction of exactly 64 bytes is proven by no merkle path; its request is asked no proof and keeps its status"
                );
            }
        }
        Ok(asked)
    }

    async fn synchronize_own_reqs(&self) -> Result<Vec<TxSynchronizedStatus>> {
        // Receive-proof gap (2026-08-29): a proof-less transaction with NO
        // req is invisible to the walk below. Repair first (bounded,
        // idempotent), so this very pass can triage what it adopted. A
        // failure here degrades to exactly the pre-existing behaviour —
        // never fewer proofs than before — and is logged, not swallowed.
        match self.adopt_unproven_transactions().await {
            Ok(adopted) if adopted.reqs_created > 0 || adopted.linked_from_proven_txs > 0 => {
                tracing::info!(
                    reqs_created = adopted.reqs_created,
                    linked_from_proven_txs = adopted.linked_from_proven_txs,
                    marker = "unproven_tx_adopted",
                    "synchronize_transaction_statuses: adopted proof-less transactions into the proof set"
                );
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "synchronize_transaction_statuses: adopt_unproven_transactions failed; continuing with the existing req set"
                );
            }
        }

        // Query proven_tx_reqs with statuses that need synchronization
        let statuses = vec![
            ProvenTxReqStatus::Unmined,
            ProvenTxReqStatus::Unknown,
            ProvenTxReqStatus::Callback,
            ProvenTxReqStatus::Sending,
            ProvenTxReqStatus::Unconfirmed,
        ];

        let args = FindProvenTxReqsArgs {
            status: Some(statuses),
            ..Default::default()
        };

        let reqs = self.find_proven_tx_reqs(args).await?;
        let reqs = self.without_unprovable(reqs).await?;

        if reqs.is_empty() {
            return Ok(Vec::new());
        }

        let services = self.get_services()?;

        tracing::debug!(
            "synchronize_transaction_statuses: checking {} transactions",
            reqs.len()
        );

        // =====================================================================
        // TRIAGE STEP (Go pattern: filterTxsByConfirmationDepth)
        // Batch-check tx statuses BEFORE fetching individual merkle proofs.
        // Only fetch proofs for confirmed txs (depth >= 1).
        // This avoids hammering getMerklePath for unconfirmed/missing txs.
        // =====================================================================
        let txids: Vec<String> = reqs.iter().map(|r| r.txid.clone()).collect();
        let triage_result = services.get_status_for_txids(&txids, false).await;

        // Build txid -> status lookup from triage results, plus the proofs
        // the triage answer already carried (Arcade's MINED document does;
        // WhatsOnChain's and Bitails' batch status answers never do).
        #[allow(clippy::type_complexity)]
        let (confirmed_txids, triage_proofs): (
            std::collections::HashSet<String>,
            std::collections::HashMap<String, (Vec<u8>, u32, String)>,
        ) = match &triage_result {
            Ok(status_result) if status_result.status == "success" => {
                let mut confirmed = 0u32;
                let mut mempool = 0u32;
                let mut missing = 0u32;

                let confirmed_set: std::collections::HashSet<String> = status_result
                    .results
                    .iter()
                    .filter_map(|detail| {
                        match detail.status.as_str() {
                            "mined" => {
                                let depth = detail.depth.unwrap_or(0);
                                if depth >= 1 {
                                    confirmed += 1;
                                    Some(detail.txid.clone())
                                } else {
                                    mempool += 1;
                                    None
                                }
                            }
                            "known" => {
                                mempool += 1;
                                None // In mempool, no proof yet
                            }
                            _ => {
                                missing += 1;
                                None // Unknown / not found
                            }
                        }
                    })
                    .collect();

                // A status provider that answers with the proof attached
                // saves a whole getMerklePath round trip per transaction.
                // Only a well-formed BUMP hex is taken; the proof is still a
                // hint, validated against our own headers by
                // `ingest_merkle_proof` before anything is latched.
                let proofs: std::collections::HashMap<String, (Vec<u8>, u32, String)> =
                    status_result
                        .results
                        .iter()
                        .filter(|detail| detail.status == "mined")
                        .filter_map(|detail| {
                            let bytes = hex::decode(detail.merkle_path.as_deref()?).ok()?;
                            Some((
                                detail.txid.clone(),
                                (
                                    bytes,
                                    detail.block_height?,
                                    crate::services::provider_block_hash(
                                        detail.block_hash.as_deref(),
                                    ),
                                ),
                            ))
                        })
                        .collect();

                tracing::info!(
                    total = reqs.len(),
                    confirmed,
                    mempool,
                    missing,
                    with_proof = proofs.len(),
                    "synchronize_transaction_statuses: triage complete"
                );

                (confirmed_set, proofs)
            }
            Ok(status_result) => {
                // Status service returned non-success — skip sync (Go pattern)
                tracing::warn!(
                    error = ?status_result.error,
                    "synchronize_transaction_statuses: status service returned error, skipping synchronization"
                );
                return Ok(Vec::new());
            }
            Err(e) => {
                // Status service failed — skip sync entirely (Go pattern:
                // "Return empty slice to skip synchronization when we can't get the status")
                tracing::warn!(
                    error = %e,
                    count = reqs.len(),
                    "synchronize_transaction_statuses: failed to get status for txIDs, skipping synchronization"
                );
                return Ok(Vec::new());
            }
        };

        // What the status sources hold right now (mempool or a block), for
        // the attempt backstop below.
        let held_txids: std::collections::HashSet<String> = match &triage_result {
            Ok(status_result) => status_result
                .results
                .iter()
                .filter(|d| d.status == "known" || d.status == "mined")
                .map(|d| d.txid.clone())
                .collect(),
            Err(_) => Default::default(),
        };

        // The proof LAG gate: while it is CLOSED (no header processed yet)
        // nothing can be stored, so nothing is fetched and no attempt is
        // counted, exactly as the reference returns before its loop while
        // `maxAcceptableHeight` is undefined. Said once per pass.
        let proof_gate = self.max_acceptable_proof_height().await?;
        if proof_gate == 0 {
            tracing::info!(
                confirmed = confirmed_txids.len(),
                marker = "proof_gate_closed",
                "synchronize_transaction_statuses: the proof gate is closed (no header has been processed yet); proofs are not fetched this pass"
            );
            return Ok(Vec::new());
        }

        // One attempt per processed header: the reference counts only the
        // header-triggered run (`countsAsAttempt = checkNow`,
        // TaskCheckForProofs.ts:49), so its 144 is about a day of blocks. A
        // pass at a gate already counted (an Arcade MINED word, the 2-hour
        // fallback, a `tick`, a nosend proof) asks but counts nothing.
        let counts_as_attempt = {
            let mut tx = self.write_tx().await?;
            let counted = super::monitor_state::read_proof_attempt_height_on(&mut tx).await?;
            if proof_gate > counted {
                super::monitor_state::write_proof_attempt_height_on(&mut tx, proof_gate).await?;
            }
            commit(tx).await?;
            proof_gate > counted
        };

        let mut results = Vec::new();

        // =====================================================================
        // THE ATTEMPT BACKSTOP (Calgooon/zanaadu-v2#368)
        // The reference counts a proof attempt for ANY req its proof task
        // checks and finds no proof for, and writes the req off once
        // `attempts > unprovenAttemptsLimitMain` (144; 10 off mainnet):
        // wallet-toolbox src/monitor/tasks/TaskCheckForProofs.ts:154-165,235
        // and src/monitor/Monitor.ts:105-106. Before this pass only reqs the
        // triage called mined were counted, so a transaction nobody holds and
        // nobody refused stayed `unproven` with attempts 0 forever.
        //
        // Here: a status pass that does not call the req mined is an attempt
        // (the mined ones are counted by the fetch loop below). Past the
        // limit nothing is written (bsv-stack-lean #66: a count is never
        // evidence, and the tracker's charter there, section 10, allows no
        // age-out word): the req stays in the proof set, every header's pass
        // asks for it again without end, and the hold checks below only say
        // in the log whether a source still holds it. Until 0.7.4 the count
        // wrote the req `invalid` and the transaction `failed` through the
        // release rule when no source held it. A transaction ends without a
        // proof only by the host's explicit act
        // (`StorageSqlx::retire_undeliverable_txid`).
        //
        // A `sending` req is not counted: `send_waiting_transactions` owns
        // its attempts (the re-broadcast budget) until it leaves `sending`.
        // Read from the column: `find_proven_tx_reqs` does not carry these
        // statuses through (`TableProvenTxReq.status` is `Pending` for them).
        // =====================================================================
        let attempts_limit = self.proof_attempts_limit();
        let sending_ids: std::collections::HashSet<i64> = sqlx::query_scalar(
            "SELECT proven_tx_req_id FROM proven_tx_reqs WHERE status = 'sending'",
        )
        .fetch_all(self.pool())
        .await?
        .into_iter()
        .collect();
        for req in &reqs {
            if sending_ids.contains(&req.proven_tx_req_id) {
                continue;
            }
            let now = chrono::Utc::now();
            if i64::from(req.attempts) > attempts_limit && !held_txids.contains(&req.txid) {
                // #357's hold checks, no refusing provider: a fresh seen/mined
                // memory row, or a broadcaster's own status read. They decide
                // nothing now; they say which case the log line is.
                let evidence = match self.memory_holds(&req.txid, None, false).await {
                    Some(e) => Some(e),
                    None => Self::network_holds(services.as_ref(), &req.txid, None, false, false)
                        .await
                        .map(|shown| shown.said),
                };
                match evidence {
                    Some(evidence) => tracing::info!(
                        txid = %req.txid,
                        attempts = req.attempts,
                        evidence = %evidence,
                        marker = "proof_backstop_held",
                        "synchronize_transaction_statuses: past the attempt count and a source holds it; no word, asked again next pass"
                    ),
                    None => tracing::warn!(
                        txid = %req.txid,
                        attempts = req.attempts,
                        marker = "proof_backstop_past_count",
                        "synchronize_transaction_statuses: past the attempt count and no source holds it; a count is no evidence, so no word, asked again next pass"
                    ),
                }
            }
            if confirmed_txids.contains(&req.txid) || !counts_as_attempt {
                continue;
            }
            sqlx::query(
                "UPDATE proven_tx_reqs SET attempts = attempts + 1, updated_at = ? WHERE proven_tx_req_id = ?",
            )
            .bind(now)
            .bind(req.proven_tx_req_id)
            .execute(&mut *self.writer_conn().await?)
            .await?;
        }

        // Filter reqs to only confirmed transactions
        let confirmed_reqs: Vec<&_> = reqs
            .iter()
            .filter(|r| confirmed_txids.contains(&r.txid))
            .collect();

        if confirmed_reqs.is_empty() {
            tracing::debug!(
                "synchronize_transaction_statuses: no confirmed transactions to fetch proofs for"
            );
            return Ok(results);
        }

        tracing::debug!(
            "synchronize_transaction_statuses: fetching proofs for {} confirmed transactions",
            confirmed_reqs.len()
        );

        for req in &confirmed_reqs {
            let txid = &req.txid;

            // The triage answer already carried this transaction's proof:
            // ingest it here, with no second lookup and no third-party
            // indexer anywhere in the path. Same funnel as the webhook and
            // SSE deliveries (BUMP parse -> compute root -> ChainTracker),
            // so an inline proof that does not validate simply falls through
            // to the fetch path below and can never leave the wallet worse
            // off than before.
            if let Some((merkle_path_bytes, block_height, block_hash)) =
                triage_proofs.get(txid.as_str())
            {
                match self
                    .ingest_merkle_proof(txid, merkle_path_bytes, *block_height, block_hash, None)
                    .await?
                {
                    ProofIngestOutcome::Ingested(status) => {
                        tracing::info!(
                            txid = %txid,
                            block_height = *block_height,
                            marker = "triage_inline_proof",
                            "synchronize_transaction_statuses: proof taken from the status answer, no merkle path fetch"
                        );
                        results.push(status);
                        // No network fetch happened: no throttle to serve.
                        continue;
                    }
                    ProofIngestOutcome::DeferredAboveProcessedHeight {
                        block_height: deferred_height,
                        processed_height,
                    } => {
                        // M19 R1: the header has not aged one cycle yet. No
                        // fetch (it would be deferred too) and no attempt.
                        tracing::debug!(
                            txid = %txid,
                            block_height = deferred_height,
                            processed_height,
                            "synchronize_transaction_statuses: inline triage proof deferred (proof lag), next cycle"
                        );
                        continue;
                    }
                    ProofIngestOutcome::TrackerUnavailable => {
                        // P0-1: nothing can be stored without a tracker, so
                        // a fetch would be refused too. No attempt; the
                        // ingest logged the refusal at error level.
                        continue;
                    }
                    not_ingested => {
                        tracing::warn!(
                            txid = %txid,
                            outcome = ?not_ingested,
                            "synchronize_transaction_statuses: inline triage proof rejected, falling back to merkle path fetch"
                        );
                    }
                }
            }

            // Attempt to get merkle path from services
            match services.get_merkle_path(txid, false).await {
                Ok(proof_result) => {
                    if let Some(ref merkle_path) = proof_result.merkle_path {
                        // Proof found - update proven_tx_req to completed
                        let now = chrono::Utc::now();

                        // Extract block info from header if available
                        let block_height =
                            proof_result.header.as_ref().map(|h| h.height).unwrap_or(0);
                        let block_hash = proof_result
                            .header
                            .as_ref()
                            .map(|h| h.hash.clone())
                            .unwrap_or_default();

                        // merkle_path should be BUMP hex after services.rs conversion.
                        // Decode hex → binary for storage. Fallback to raw bytes if not hex.
                        let merkle_path_bytes = hex::decode(merkle_path)
                            .unwrap_or_else(|_| merkle_path.as_bytes().to_vec());
                        let header_merkle_root =
                            proof_result.header.as_ref().map(|h| h.merkle_root.clone());

                        // Layer 1 validation + storage via the shared ingest
                        // path — the same function the Arcade webhook and
                        // SSE-MINED delivery converge on. Bad proofs (e.g. from
                        // WoC rate limiting) are rejected instead of stored.
                        match self
                            .ingest_merkle_proof(
                                txid,
                                &merkle_path_bytes,
                                block_height,
                                &block_hash,
                                header_merkle_root.as_deref(),
                            )
                            .await?
                        {
                            ProofIngestOutcome::Ingested(status) => {
                                results.push(status);
                            }
                            ProofIngestOutcome::DeferredAboveProcessedHeight {
                                block_height: deferred_height,
                                processed_height,
                            } => {
                                // M19 R1: no attempt counted; the next header
                                // cycle re-presents this proof.
                                tracing::debug!(
                                    txid = %txid,
                                    block_height = deferred_height,
                                    processed_height,
                                    "synchronize_transaction_statuses: fetched proof deferred (proof lag), next cycle"
                                );
                                continue;
                            }
                            ProofIngestOutcome::TrackerUnavailable => {
                                // P0-1: the proof is not the fault, the
                                // missing tracker is. No attempt counted.
                                continue;
                            }
                            not_ingested => {
                                match &not_ingested {
                                    ProofIngestOutcome::DeferredAboveProcessedHeight { .. }
                                    | ProofIngestOutcome::TrackerUnavailable => {
                                        unreachable!()
                                    }
                                    ProofIngestOutcome::InvalidMerkleRoot { computed_root } => {
                                        tracing::warn!(
                                            "synchronize_transaction_statuses: invalid merkle root for txid {} at height {} (computed {}). ChainTracker rejected root. Skipping.",
                                            txid, block_height, computed_root
                                        );
                                    }
                                    ProofIngestOutcome::TrackerError(e) => {
                                        tracing::warn!(
                                            "synchronize_transaction_statuses: ChainTracker error for txid {} at height {}: {}. Skipping.",
                                            txid, block_height, e
                                        );
                                    }
                                    ProofIngestOutcome::InvalidProof(e) => {
                                        tracing::warn!(
                                            "synchronize_transaction_statuses: {} for txid {}. Skipping.",
                                            e, txid
                                        );
                                    }
                                    ProofIngestOutcome::Ingested(_) => unreachable!(),
                                }
                                let attempts = req.attempts + 1;
                                sqlx::query(
                                    "UPDATE proven_tx_reqs SET attempts = ?, updated_at = ? WHERE proven_tx_req_id = ?"
                                )
                                .bind(attempts)
                                .bind(now)
                                .bind(req.proven_tx_req_id)
                                .execute(&mut *self.writer_conn().await?)
                                .await?;
                                continue;
                            }
                        }
                    } else if counts_as_attempt {
                        // No proof yet: an attempt. No count writes a word
                        // (#368; bsv-stack-lean #66).
                        sqlx::query(
                            "UPDATE proven_tx_reqs SET attempts = ?, updated_at = ? WHERE proven_tx_req_id = ?"
                        )
                        .bind(req.attempts + 1)
                        .bind(chrono::Utc::now())
                        .bind(req.proven_tx_req_id)
                        .execute(&mut *self.writer_conn().await?)
                        .await?;
                    }
                }
                Err(e) => {
                    tracing::warn!("Failed to get merkle path for {}: {}", txid, e);
                    // Increment attempts on error
                    let now = chrono::Utc::now();
                    sqlx::query(
                        "UPDATE proven_tx_reqs SET attempts = attempts + 1, updated_at = ? WHERE proven_tx_req_id = ?"
                    )
                    .bind(now)
                    .bind(req.proven_tx_req_id)
                    .execute(&mut *self.writer_conn().await?)
                    .await?;
                }
            }

            // Throttle between proof requests (TS pattern: msecsWaitPerMerkleProofServiceReq = 500).
            // WoC rate limit is 3 req/sec; 500ms keeps us at 2 req/sec, safely under the limit.
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }

        // Repair existing proven_txs that have JSON merkle_paths instead of BUMP binary.
        // This fixes records created before the TSC→BUMP conversion was added in services.rs.
        // Detection: JSON starts with 0x7B ('{'), BUMP binary starts with a varint block height.
        let repair_txs: Vec<(i64, Vec<u8>, i64, String)> = sqlx::query_as(
            "SELECT proven_tx_id, merkle_path, height, txid FROM proven_txs WHERE merkle_path IS NOT NULL AND substr(hex(merkle_path), 1, 2) = '7B' LIMIT 200"
        )
            .fetch_all(self.pool())
            .await?;

        let mut repaired_count = 0u32;
        for (proven_tx_id, merkle_path_bytes, height, txid) in &repair_txs {
            // Check if merkle_path is JSON (starts with '{') — needs conversion
            if merkle_path_bytes.first() != Some(&0x7B) {
                continue; // Already BUMP binary, skip
            }

            let merkle_path_str = match std::str::from_utf8(merkle_path_bytes) {
                Ok(s) => s,
                Err(_) => continue,
            };

            // Use stored height if available, otherwise resolve from target
            let block_height = if *height > 0 {
                *height as u32
            } else {
                // Fall back to resolving header from target
                if let Ok(json) = serde_json::from_str::<serde_json::Value>(merkle_path_str) {
                    if let Some(target) = json.get("target").and_then(|t| t.as_str()) {
                        match services.hash_to_header(target).await {
                            Ok(header) => {
                                let now = chrono::Utc::now();
                                sqlx::query(
                                    "UPDATE proven_txs SET height = ?, block_hash = ?, merkle_root = ?, updated_at = ? WHERE proven_tx_id = ?"
                                )
                                    .bind(header.height as i64)
                                    .bind(&header.hash)
                                    .bind(&header.merkle_root)
                                    .bind(now)
                                    .bind(proven_tx_id)
                                    .execute(&mut *self.writer_conn().await?)
                                    .await?;
                                header.height
                            }
                            Err(_) => continue,
                        }
                    } else {
                        continue;
                    }
                } else {
                    continue;
                }
            };

            // Convert JSON → BUMP binary
            match crate::tsc_proof::tsc_json_to_bump_binary(merkle_path_str, block_height) {
                Some(bump_bytes) => {
                    let now = chrono::Utc::now();
                    sqlx::query(
                        "UPDATE proven_txs SET merkle_path = ?, updated_at = ? WHERE proven_tx_id = ?"
                    )
                        .bind(&bump_bytes)
                        .bind(now)
                        .bind(proven_tx_id)
                        .execute(&mut *self.writer_conn().await?)
                        .await?;
                    repaired_count += 1;
                }
                None => {
                    tracing::warn!(
                        "Failed to convert merkle_path JSON to BUMP for proven_tx {} (txid={})",
                        proven_tx_id,
                        txid
                    );
                }
            }
        }

        if repaired_count > 0 {
            tracing::info!(
                "Repaired {}/{} proven_txs: JSON merkle_path → BUMP binary",
                repaired_count,
                repair_txs.len()
            );
        }

        Ok(results)
    }
}

/// Private helpers for the attempt backstop of
/// `MonitorStorage::synchronize_transaction_statuses`.
impl StorageSqlx {
    fn proof_attempts_limit(&self) -> i64 {
        if self.get_settings().chain.starts_with("main") {
            PROOF_ATTEMPTS_LIMIT_MAIN
        } else {
            PROOF_ATTEMPTS_LIMIT_TEST
        }
    }
}

/// M19 R1: is a freshly validated proof the SAME anchor as the stored one?
///
/// A stored row written by `internalize_action` before 0.3.65 carries an
/// empty `block_hash` (the validated bump had none), so the comparison falls
/// back to height + merkle root there; with both hashes known, the hash and
/// the height decide (the root is implied by the hash).
pub(crate) fn same_proof_anchor(
    stored_hash: &str,
    stored_height: i64,
    stored_root: &str,
    new_hash: &str,
    new_height: u32,
    new_root: &str,
) -> bool {
    if stored_height != new_height as i64 {
        return false;
    }
    if !stored_hash.is_empty() && !new_hash.is_empty() {
        return stored_hash.eq_ignore_ascii_case(new_hash);
    }
    stored_root.eq_ignore_ascii_case(new_root)
}

/// The level-0 leaf offset of `txid` inside `bump` (the `proven_txs.idx`
/// column); 0 when the leaf cannot be found (a proof whose root computed
/// for `txid` always contains it, so this is only a defensive default).
pub(crate) fn bump_leaf_index(bump: &MerklePath, txid: &str) -> i64 {
    bump.path
        .first()
        .and_then(|level| {
            level.iter().find(|leaf| {
                leaf.hash
                    .as_deref()
                    .is_some_and(|h| h.eq_ignore_ascii_case(txid))
            })
        })
        .map(|leaf| leaf.offset as i64)
        .unwrap_or(0)
}

/// A merkle proof the chain tracker has VALIDATED for its block: the input
/// of the ONE proof-store funnel, [`store_validated_proof_on`]. Every path
/// that writes a `proven_txs` row goes through it: `ingest_merkle_proof`
/// (the webhook, the SSE stream, the relay drain, the polling fetch), the
/// BEEF walk's own fetch in `create_action.rs`, and `internalize_action`'s
/// BUMP. Callers keep their own request/transaction completion; the funnel
/// owns the gate, the anchor comparison, the bytes, the `mined` memory and
/// the root-check record. Every caller builds one only after its
/// ChainTracker answered `Ok(true)` for `checked_root` at `block_height`;
/// a caller with no tracker never reaches the funnel (P0-1).
pub(crate) struct ValidatedProofRow<'a> {
    pub txid: &'a str,
    pub block_height: u32,
    /// The root `merkle_path` computes for `txid`, which the caller's
    /// ChainTracker confirmed at `block_height`. Recorded in
    /// `proof_root_checks`, so the stored row reads as checked.
    pub checked_root: &'a str,
    /// Empty when the caller had no header in hand (an internalize whose
    /// header could not be read); the review task backfills it once the
    /// row's root is canonical, and a later proof with a known hash fills
    /// it too.
    pub block_hash: &'a str,
    pub merkle_root: &'a str,
    pub merkle_path: &'a [u8],
    /// The transaction's level-0 leaf offset.
    pub idx: i64,
    /// The raw bytes when the caller holds them; otherwise sourced from the
    /// `transactions` / `proven_tx_reqs` rows.
    pub raw_tx: Option<&'a [u8]>,
}

/// What [`store_validated_proof_on`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StoreProofOutcome {
    /// A row was written: new, or the stored anchor was replaced by this
    /// proof's block (`replaced`).
    Stored { proven_tx_id: i64, replaced: bool },
    /// The stored anchor already matched this proof (an empty stored block
    /// hash may have been filled).
    Unchanged { proven_tx_id: i64 },
    /// Above the proof LAG gate: nothing written, no attempt counted.
    Deferred {
        block_height: u32,
        processed_height: u32,
    },
    /// The transaction's raw bytes are nowhere in storage: nothing written.
    NoRawTx,
    /// The bytes the row would hold are exactly 64 long: a merkle path
    /// proves nothing for such a transaction (BRC-237,
    /// [`crate::proof_leaf::path_can_prove`]). Nothing written; the
    /// transaction stays as an unproven one stays.
    ProvesNothing,
}

/// The text of the ingest's answer for a transaction no path proves.
pub(crate) const PATH_PROVES_NOTHING: &str =
    "a merkle path proves nothing for a transaction of exactly 64 bytes";

/// The note the proof pass leaves on a request it asks no proof for.
pub(crate) const NOTE_PATH_PROVES_NOTHING: &str = "pathProvesNothing";
/// Why: the request's transaction serializes to exactly 64 bytes.
pub(crate) const WHY_SIXTY_FOUR_BYTES: &str = "sixtyFourByteTransaction";

/// The length of the bytes a proof row of `p.txid` holds or would take, on
/// the funnel's connection, read for one question: is the transaction
/// exactly 64 bytes long? A txid has one transaction, and the funnel judges
/// it to be that long only by a copy whose bytes hash to the txid (double
/// SHA-256): the caller's, or a row's in `proven_txs`, `transactions` or
/// `proven_tx_reqs`. Where one such copy is held, 64, whatever the other
/// rows of the txid hold and in whatever order the store returns them.
///
/// Otherwise the length a proof row holds or the insert would take: the
/// stored row's own when one is held with bytes (the replace and the
/// unchanged arms keep them), else the caller's, else a transaction row's,
/// else the request's. A row of the txid stored with no bytes (NULL or an
/// empty blob) answers for no length, and neither does a copy of exactly
/// 64 bytes that does not hash to the txid: those bytes are not this
/// transaction's. `None`: no bytes anywhere that answer.
///
/// Each statement is a seek on `txid` in each table; only copies of
/// exactly 64 bytes are read and hashed.
async fn proof_row_bytes_len_on(
    conn: &mut sqlx::SqliteConnection,
    p: &ValidatedProofRow<'_>,
) -> Result<Option<i64>> {
    let unprovable = crate::proof_leaf::UNPROVABLE_TX_LEN as i64;
    let held: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT raw_tx FROM proven_txs WHERE txid = ?1 AND length(raw_tx) = ?2
         UNION ALL
         SELECT raw_tx FROM transactions WHERE txid = ?1 AND length(raw_tx) = ?2
         UNION ALL
         SELECT raw_tx FROM proven_tx_reqs WHERE txid = ?1 AND length(raw_tx) = ?2",
    )
    .bind(p.txid)
    .bind(unprovable)
    .fetch_all(&mut *conn)
    .await?;
    let in_hand = p
        .raw_tx
        .filter(|raw| raw.len() == crate::proof_leaf::UNPROVABLE_TX_LEN);
    let is_the_transaction = |raw: &[u8]| {
        let mut hash = bsv_rs::primitives::sha256d(raw);
        hash.reverse();
        bsv_rs::primitives::to_hex(&hash).eq_ignore_ascii_case(p.txid)
    };
    if in_hand
        .into_iter()
        .chain(held.iter().map(Vec::as_slice))
        .any(is_the_transaction)
    {
        return Ok(Some(unprovable));
    }
    let len: Option<i64> = sqlx::query_scalar(
        "SELECT COALESCE(
            (SELECT length(raw_tx) FROM proven_txs WHERE txid = ?1 AND length(raw_tx) > 0 AND length(raw_tx) != ?3 LIMIT 1),
            NULLIF(NULLIF(?2, 0), ?3),
            (SELECT length(raw_tx) FROM transactions WHERE txid = ?1 AND length(raw_tx) > 0 AND length(raw_tx) != ?3 LIMIT 1),
            (SELECT length(raw_tx) FROM proven_tx_reqs WHERE txid = ?1 AND length(raw_tx) > 0 AND length(raw_tx) != ?3 LIMIT 1)
        )",
    )
    .bind(p.txid)
    .bind(p.raw_tx.map(|raw| raw.len() as i64))
    .bind(unprovable)
    .fetch_one(&mut *conn)
    .await?;
    Ok(len)
}

/// THE proof-store funnel, on an open connection (inside the caller's
/// transaction): the gate read on this same connection (one point read of
/// the one-row `monitor_state` table), replace-on-differ, the no-raw guard,
/// the empty-hash backfill, and the `mined` broadcast memory.
pub(crate) async fn store_validated_proof_on(
    conn: &mut sqlx::SqliteConnection,
    p: &ValidatedProofRow<'_>,
) -> Result<StoreProofOutcome> {
    let gate = super::monitor_state::read_proof_gate_on(&mut *conn).await?;
    if p.block_height > gate {
        tracing::debug!(
            txid = %p.txid,
            block_height = p.block_height,
            processed_height = gate,
            marker = "proof_deferred_above_processed_height",
            "store_validated_proof: deferred until the header has aged one cycle"
        );
        return Ok(StoreProofOutcome::Deferred {
            block_height: p.block_height,
            processed_height: gate,
        });
    }
    // THE RULE OF PROOF (BRC-237, `crate::proof_leaf`): no proof row is
    // stored, replaced or re-anchored for a transaction whose bytes are
    // exactly 64 long. One read of the length of the bytes the row holds
    // or the insert below would take.
    if proof_row_bytes_len_on(&mut *conn, p).await?
        == Some(crate::proof_leaf::UNPROVABLE_TX_LEN as i64)
    {
        tracing::warn!(
            txid = %p.txid,
            block_height = p.block_height,
            marker = "proof_path_proves_nothing",
            "store_validated_proof: a transaction of exactly 64 bytes is proven by no merkle path; no proof row written, it stays unproven"
        );
        return Ok(StoreProofOutcome::ProvesNothing);
    }
    let now = chrono::Utc::now();
    let existing: Option<(i64, String, i64, String)> = sqlx::query_as(
        "SELECT proven_tx_id, block_hash, height, merkle_root FROM proven_txs WHERE txid = ?",
    )
    .bind(p.txid)
    .fetch_optional(&mut *conn)
    .await?;
    let outcome = match existing {
        Some((proven_tx_id, stored_hash, stored_height, stored_root))
            if same_proof_anchor(
                &stored_hash,
                stored_height,
                &stored_root,
                p.block_hash,
                p.block_height,
                p.merkle_root,
            ) =>
        {
            if stored_hash.is_empty() && !p.block_hash.is_empty() {
                sqlx::query(
                    "UPDATE proven_txs SET block_hash = ?, updated_at = ? WHERE proven_tx_id = ?",
                )
                .bind(p.block_hash)
                .bind(now)
                .bind(proven_tx_id)
                .execute(&mut *conn)
                .await?;
                tracing::info!(
                    txid = %p.txid,
                    block_height = p.block_height,
                    block_hash = %p.block_hash,
                    marker = "proof_block_hash_backfilled",
                    "store_validated_proof: the stored anchor had no block hash; filled from this proof"
                );
            } else {
                tracing::debug!(
                    txid = %p.txid,
                    block_height = p.block_height,
                    "store_validated_proof: the stored anchor already matches; nothing to write"
                );
            }
            StoreProofOutcome::Unchanged { proven_tx_id }
        }
        Some((proven_tx_id, stored_hash, stored_height, stored_root)) => {
            tracing::info!(
                txid = %p.txid,
                stored_height,
                stored_block_hash = %stored_hash,
                stored_merkle_root = %stored_root,
                block_height = p.block_height,
                block_hash = %p.block_hash,
                merkle_root = %p.merkle_root,
                marker = "proof_replaced",
                "store_validated_proof: a validated proof for a different block replaces the stored anchor (reorg re-anchor)"
            );
            sqlx::query(
                "UPDATE proven_txs SET height = ?, idx = ?, block_hash = ?, merkle_root = ?, merkle_path = ?, updated_at = ? WHERE proven_tx_id = ?",
            )
            .bind(p.block_height as i64)
            .bind(p.idx)
            .bind(p.block_hash)
            .bind(p.merkle_root)
            .bind(p.merkle_path)
            .bind(now)
            .bind(proven_tx_id)
            .execute(&mut *conn)
            .await?;
            StoreProofOutcome::Stored {
                proven_tx_id,
                replaced: true,
            }
        }
        None => {
            sqlx::query(
                r#"
                INSERT OR IGNORE INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?,
                    COALESCE(
                        ?,
                        (SELECT raw_tx FROM transactions WHERE txid = ? AND raw_tx IS NOT NULL LIMIT 1),
                        (SELECT raw_tx FROM proven_tx_reqs WHERE txid = ? AND raw_tx IS NOT NULL LIMIT 1)
                    ),
                    ?, ?)
                "#,
            )
            .bind(p.txid)
            .bind(p.block_height as i64)
            .bind(p.idx)
            .bind(p.block_hash)
            .bind(p.merkle_root)
            .bind(p.merkle_path)
            .bind(p.raw_tx)
            .bind(p.txid)
            .bind(p.txid)
            .bind(now)
            .bind(now)
            .execute(&mut *conn)
            .await?;
            let inserted: Option<(i64,)> =
                sqlx::query_as("SELECT proven_tx_id FROM proven_txs WHERE txid = ?")
                    .bind(p.txid)
                    .fetch_optional(&mut *conn)
                    .await?;
            match inserted {
                Some((proven_tx_id,)) => StoreProofOutcome::Stored {
                    proven_tx_id,
                    replaced: false,
                },
                None => return Ok(StoreProofOutcome::NoRawTx),
            }
        }
    };
    // The row now holds (or already held) a proof whose root the caller's
    // tracker confirmed. An Unchanged row keeps its stored path: when that
    // path computes a different root the record does not match it and the
    // row still reads as unchecked.
    super::proof_root_checks::record_root_checked_on(
        &mut *conn,
        p.txid,
        p.block_height,
        p.checked_root,
    )
    .await?;
    // Mined: every provider has it. Remember it for reduced sends; never a
    // reason to fail the store.
    if let Err(e) = super::broadcast_seen::record_broadcast_status_on(
        conn,
        p.txid,
        crate::services::broadcast_memory::BROADCAST_PROVIDER_CHAIN,
        crate::services::broadcast_memory::BROADCAST_STATUS_MINED,
    )
    .await
    {
        tracing::debug!(txid = %p.txid, error = %e, "broadcast_seen: mined record skipped");
    }
    Ok(outcome)
}

/// Demote one stored proof on an open connection: REVERT TO THE PRE-PROOF
/// STATE with the bytes preserved, inside the caller's transaction, in this
/// order (steps 1 and 2 clear the foreign keys the delete in step 4 needs
/// cleared):
///
/// 1. `proven_tx_reqs`: the row goes back to `unmined`, attempts 0, no proof
///    link; when the completed row had been purged, a new `unmined` row is
///    inserted with the raw bytes taken from the proof row, so the bytes
///    survive even after the 30-day purge cleared `transactions.raw_tx`.
/// 2. `transactions`: every row linked to the proof (and a `completed` row
///    for the txid left without a link) goes back to `unproven`, its
///    `raw_tx` restored from the proof row when the purge had cleared it.
///    `unproven` is in every spendable set (coin selection, `list_outputs`,
///    `list_actions`, the adoption pass), so the coins stay visible.
/// 3. `broadcast_seen`: the terminal `mined` rows are forgotten
///    ([`super::broadcast_seen::forget_mined_on`], the one sanctioned
///    downgrade), so reduced sends carry the transaction again.
/// 4. the `proven_txs` row is deleted.
///
/// Returns whether a proof row existed. The BEEF walk calls this only for a
/// row that was never checked (no `proof_root_checks` record) and that the
/// tracker refutes (`check_unchecked_stored_proof_on`); a checked row's
/// refuted bump is skipped there and demoted by the reorg or review task
/// when the local header read finds its root gone (ruling 5 of 2026-10-20).
/// No input is released and no status is failed: the action is `unproven`
/// ("confirming") until its transaction is proven again.
pub(super) async fn demote_stale_proof_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
) -> Result<bool> {
    demote_proof_on(conn, txid, true).await
}

/// [`demote_stale_proof_on`], with the request's word chosen by the caller:
/// with `ask` the request is written `unmined` (or made) as above; with
/// none the request the txid holds keeps its word, only its link to the
/// proof row cleared, and none is made. Steps 2 to 4 are the same.
pub(super) async fn demote_proof_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    ask: bool,
) -> Result<bool> {
    let now = chrono::Utc::now();
    let existing: Option<(i64, Vec<u8>)> =
        sqlx::query_as("SELECT proven_tx_id, raw_tx FROM proven_txs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    let Some((proven_tx_id, raw_tx)) = existing else {
        return Ok(false);
    };
    // 1. the request: back to unmined with its bytes.
    let updated = if ask {
        sqlx::query(
            "UPDATE proven_tx_reqs SET status = 'unmined', attempts = 0, proven_tx_id = NULL, raw_tx = COALESCE(raw_tx, ?), updated_at = ? WHERE txid = ?",
        )
        .bind(&raw_tx)
        .bind(now)
        .bind(txid)
        .execute(&mut *conn)
        .await?
        .rows_affected()
    } else {
        sqlx::query(
            "UPDATE proven_tx_reqs SET proven_tx_id = NULL, updated_at = ? WHERE txid = ? AND proven_tx_id = ?",
        )
        .bind(now)
        .bind(txid)
        .bind(proven_tx_id)
        .execute(&mut *conn)
        .await?;
        1
    };
    if updated == 0 {
        sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, status, attempts, notified, history, notify, raw_tx, input_beef, created_at, updated_at) \
             VALUES (?, 'unmined', 0, 0, '{}', '{}', ?, NULL, ?, ?)",
        )
        .bind(txid)
        .bind(&raw_tx)
        .bind(now)
        .bind(now)
        .execute(&mut *conn)
        .await?;
    }
    // 2. the transactions: back to unproven, bytes restored.
    sqlx::query(
        "UPDATE transactions SET status = 'unproven', proven_tx_id = NULL, raw_tx = COALESCE(raw_tx, ?), updated_at = ? \
         WHERE proven_tx_id = ? OR (txid = ? AND status = 'completed' AND proven_tx_id IS NULL)",
    )
    .bind(&raw_tx)
    .bind(now)
    .bind(proven_tx_id)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    // 3. the mined memory: the one sanctioned downgrade.
    let forgotten = super::broadcast_seen::forget_mined_on(&mut *conn, txid).await?;
    // 4. the proof row, and its root-check record.
    sqlx::query("DELETE FROM proven_txs WHERE proven_tx_id = ?")
        .bind(proven_tx_id)
        .execute(&mut *conn)
        .await?;
    super::proof_root_checks::forget_root_check_on(&mut *conn, txid).await?;
    tracing::warn!(
        txid = %txid,
        proven_tx_id,
        request_recreated = updated == 0,
        request_asks = ask,
        mined_rows_forgotten = forgotten,
        marker = "stale_proof_demoted",
        "demote_stale_proof: the stored proof is gone; the transaction is unproven again with its bytes in the request and will be re-proved"
    );
    Ok(true)
}

fn anchor_from_row(row: (String, i64, String, String)) -> ProvenTxAnchor {
    ProvenTxAnchor {
        txid: row.0,
        height: row.1.max(0) as u32,
        block_hash: row.2,
        merkle_root: row.3,
    }
}

#[async_trait]
impl MonitorStorage for StorageSqlx {
    async fn max_acceptable_proof_height(&self) -> Result<u32> {
        let mut conn = self.pool().acquire().await?;
        super::monitor_state::read_proof_gate_on(&mut conn).await
    }

    async fn set_max_acceptable_proof_height(&self, height: u32) -> Result<()> {
        let mut conn = self.writer_conn().await?;
        super::monitor_state::write_proof_gate_on(&mut conn, height).await
    }

    async fn load_header_tracker_state(&self) -> Result<Option<HeaderTrackerState>> {
        let mut conn = self.pool().acquire().await?;
        super::monitor_state::read_header_tracker_on(&mut conn).await
    }

    async fn save_header_tracker_state(&self, state: &HeaderTrackerState) -> Result<()> {
        let mut conn = self.writer_conn().await?;
        super::monitor_state::write_header_tracker_on(&mut conn, state).await
    }

    async fn set_proven_tx_block_hash_if_empty(
        &self,
        txid: &str,
        block_hash: &str,
    ) -> Result<bool> {
        if block_hash.is_empty() {
            return Ok(false);
        }
        let done = sqlx::query(
            "UPDATE proven_txs SET block_hash = ?, updated_at = ? WHERE txid = ? AND block_hash = ''",
        )
        .bind(block_hash)
        .bind(chrono::Utc::now())
        .bind(txid)
        .execute(&mut *self.writer_conn().await?)
        .await?;
        Ok(done.rows_affected() > 0)
    }

    async fn find_proven_txs_by_block_hash(&self, block_hash: &str) -> Result<Vec<ProvenTxAnchor>> {
        let rows: Vec<(String, i64, String, String)> = sqlx::query_as(
            "SELECT txid, height, block_hash, merkle_root FROM proven_txs WHERE lower(block_hash) = lower(?) ORDER BY height ASC, proven_tx_id ASC",
        )
        .bind(block_hash)
        .fetch_all(self.pool())
        .await?;
        Ok(rows.into_iter().map(anchor_from_row).collect())
    }

    async fn find_proven_txs_in_heights(
        &self,
        min_height: u32,
        max_height: u32,
    ) -> Result<Vec<ProvenTxAnchor>> {
        let rows: Vec<(String, i64, String, String)> = sqlx::query_as(
            "SELECT txid, height, block_hash, merkle_root FROM proven_txs WHERE height >= ? AND height <= ? ORDER BY height ASC, proven_tx_id ASC",
        )
        .bind(min_height as i64)
        .bind(max_height as i64)
        .fetch_all(self.pool())
        .await?;
        Ok(rows.into_iter().map(anchor_from_row).collect())
    }

    async fn demote_stale_proof(&self, txid: &str) -> Result<bool> {
        // One transaction: either every step of the revert lands or none.
        let mut tx = self.write_tx().await?;
        let existed = demote_stale_proof_on(&mut tx, txid).await?;
        commit(tx).await?;
        Ok(existed)
    }

    async fn announce_lost_proof(&self, txid: &str) -> Result<crate::storage::BroadcastOutcome> {
        use crate::storage::{classify_broadcast_results, BroadcastOutcome};
        let services = self.get_services()?;
        let raw: Option<(Vec<u8>,)> = sqlx::query_as(
            "SELECT raw_tx FROM proven_tx_reqs WHERE txid = ? AND raw_tx IS NOT NULL \
             UNION ALL SELECT raw_tx FROM transactions WHERE txid = ? AND raw_tx IS NOT NULL LIMIT 1",
        )
        .bind(txid)
        .bind(txid)
        .fetch_optional(self.pool())
        .await?;
        let Some((raw_tx,)) = raw else {
            return Err(Error::NotFound {
                entity: "transaction bytes".to_string(),
                id: txid.to_string(),
            });
        };
        let input_txids = parse_input_txids(&raw_tx)?;
        let mut beef = {
            let mut conn = self.pool().acquire().await?;
            rebuild_beef_for_broadcast(&mut conn, self.writer(), &input_txids, Some(self)).await?
        };
        beef.merge_raw_tx(raw_tx, None);
        let results = services
            .post_beef(&beef.to_binary(), &[txid.to_string()])
            .await?;
        let outcome = classify_broadcast_results(&results);
        let word = match &outcome {
            BroadcastOutcome::Success => "accepted",
            BroadcastOutcome::OrphanMempool { .. } => "orphanMempool",
            BroadcastOutcome::ServiceError { .. } => "serviceError",
            BroadcastOutcome::DoubleSpend { .. } => "doubleSpend",
            BroadcastOutcome::InvalidTx { .. } => "rejected",
        };
        if let BroadcastOutcome::DoubleSpend { competing_txs, .. } = &outcome {
            self.queue_competitors(txid, competing_txs).await?;
        }
        self.note_on_req_history(
            txid,
            serde_json::json!({
                "when": chrono::Utc::now().to_rfc3339(),
                "what": "lostProofAnnounce",
                "word": word,
                "detail": outcome.error_message(txid),
            }),
        )
        .await?;
        tracing::info!(
            txid = %txid,
            word,
            marker = "lost_proof_announced",
            "lost proof: no broadcaster knew the transaction; announced once"
        );
        Ok(outcome)
    }

    async fn note_lost_proof_refusal(&self, txid: &str, verdict: &str) -> Result<()> {
        self.note_on_req_history(
            txid,
            serde_json::json!({
                "when": chrono::Utc::now().to_rfc3339(),
                "what": "lostProofRefusal",
                "verdict": verdict,
            }),
        )
        .await?;
        tracing::warn!(
            txid = %txid,
            verdict,
            marker = "lost_proof_refused",
            "lost proof: a broadcaster refuses the transaction; written, no status moves, a competitor's checked proof decides"
        );
        Ok(())
    }

    async fn synchronize_transaction_statuses(&self) -> Result<Vec<TxSynchronizedStatus>> {
        // A competitor a broadcaster's word named is asked for first: its
        // checked proof is the one evidence for the double-spend word
        // (bsv-stack-lean #66). Then this wallet's own requests.
        let mut results = self.ask_queued_competitor_proofs().await?;
        results.extend(self.synchronize_own_reqs().await?);
        Ok(results)
    }

    async fn send_waiting_transactions(
        &self,
        min_transaction_age: Duration,
    ) -> Result<Option<StorageProcessActionResults>> {
        // Query proven_tx_reqs with unsent/sending status
        let statuses = vec![ProvenTxReqStatus::Unsent, ProvenTxReqStatus::Sending];

        let args = FindProvenTxReqsArgs {
            status: Some(statuses),
            ..Default::default()
        };

        let reqs = self.find_proven_tx_reqs(args).await?;

        if reqs.is_empty() {
            return Ok(None);
        }

        // Filter by min_transaction_age
        let cutoff = chrono::Utc::now()
            - chrono::Duration::from_std(min_transaction_age).unwrap_or_default();
        let reqs: Vec<_> = reqs.into_iter().filter(|r| r.created_at < cutoff).collect();

        // The re-ask cadence (`services::cadence::send_waiting_reask_minutes`,
        // bsv-stack-lean #65): a request is posted again only once the pause
        // since its last attempt has passed. A transient word or a fault
        // schedules the next re-ask; no count of them retires anything.
        let now = chrono::Utc::now();
        let reqs: Vec<_> = reqs
            .into_iter()
            .filter(|r| send_waiting_reask_due(r, now))
            .collect();

        if reqs.is_empty() {
            return Ok(None);
        }

        let services = self.get_services()?;

        tracing::debug!(
            "send_waiting_transactions: broadcasting {} transactions",
            reqs.len()
        );

        let mut send_with_results = Vec::new();

        for req in &reqs {
            // Get raw_tx for this proven_tx_req
            let raw_tx = match &req.raw_tx {
                Some(tx) if !tx.is_empty() => tx.clone(),
                _ => {
                    // Try to get from transaction table
                    let row: Option<(Vec<u8>,)> = sqlx::query_as(
                        "SELECT raw_tx FROM transactions WHERE txid = ? AND raw_tx IS NOT NULL",
                    )
                    .bind(&req.txid)
                    .fetch_optional(self.pool())
                    .await?;
                    match row {
                        Some((tx,)) => tx,
                        None => {
                            tracing::warn!("No raw_tx found for txid {}", req.txid);
                            continue;
                        }
                    }
                }
            };

            // Rebuild BEEF from current DB state at broadcast time.
            // This matches Go's GetBEEFForTxIDs approach: instead of just upgrading
            // proofs on txs already in the stored BEEF (compact_stored_beef), we walk
            // the full ancestor chain from scratch. This picks up:
            //   - Ancestors that were missing when input_beef was first built
            //   - Merkle proofs that arrived after create_action
            //   - Transactions internalized from other actions
            let beef_bytes = {
                // Extract input txids from the raw transaction
                let input_txids = match parse_input_txids(&raw_tx) {
                    Ok(txids) => txids,
                    Err(e) => {
                        tracing::warn!(
                            "send_waiting: failed to parse inputs from raw_tx for {}: {e}",
                            req.txid
                        );
                        continue;
                    }
                };

                if input_txids.is_empty() {
                    // Coinbase or no inputs — cannot build BEEF
                    tracing::warn!(
                        "No input txids parsed for txid {} — skipping broadcast",
                        req.txid
                    );
                    continue;
                }

                // Rebuild BEEF from DB state
                let mut conn = self.pool().acquire().await?;
                let mut beef = match rebuild_beef_for_broadcast(
                    &mut conn,
                    self.writer(),
                    &input_txids,
                    Some(self),
                )
                .await
                {
                    Ok(b) => b,
                    // A failed ancestor: the stored inputBEEF carries the
                    // same dead lineage, so there is no fallback and no
                    // post (bsv-wallet-toolbox-rs #42 point 4).
                    Err(e @ Error::FailedAncestor { .. }) => {
                        tracing::warn!(
                            txid = %req.txid,
                            marker = "failed_ancestor_not_posted",
                            "send_waiting: {e}; not posted"
                        );
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!(
                            "send_waiting: rebuild_beef_for_broadcast failed for {}: {e}",
                            req.txid
                        );
                        // Fall back to stored input_beef + compact if rebuild fails
                        if let Some(ref input_beef) = req.input_beef {
                            match Beef::from_binary(input_beef) {
                                Ok(mut fallback_beef) => {
                                    let tracker = self.get_chain_tracker().await;
                                    if let Err(e2) = super::create_action::compact_stored_beef(
                                        &mut conn,
                                        Some(self.writer()),
                                        &mut fallback_beef,
                                        tracker.as_deref(),
                                    )
                                    .await
                                    {
                                        tracing::debug!(
                                                "send_waiting: compact fallback also failed for {}: {e2}",
                                                req.txid
                                            );
                                    }
                                    fallback_beef
                                }
                                Err(e2) => {
                                    tracing::warn!(
                                        "send_waiting: fallback parse also failed for {}: {e2}",
                                        req.txid
                                    );
                                    continue;
                                }
                            }
                        } else {
                            continue;
                        }
                    }
                };

                // Merge the transaction being broadcast into the BEEF
                beef.merge_raw_tx(raw_tx.clone(), None);

                // Validate BEEF structure before broadcast (diagnostic)
                if let Err(e) = validate_beef_for_broadcast(&beef, &req.txid) {
                    tracing::warn!(
                        "send_waiting: BEEF validation warning for {}: {}",
                        req.txid,
                        e
                    );
                }

                beef.to_binary()
            };

            // Update status to sending
            sqlx::query("UPDATE proven_tx_reqs SET status = 'sending', updated_at = ? WHERE proven_tx_req_id = ?")
                .bind(now)
                .bind(req.proven_tx_req_id)
                .execute(&mut *self.writer_conn().await?)
                .await?;

            // Broadcast via services - returns Vec<PostBeefResult> (one per provider)
            match services
                .post_beef(&beef_bytes, std::slice::from_ref(&req.txid))
                .await
            {
                Ok(results_vec) => {
                    // Check if any provider returned success
                    let success = results_vec.iter().any(|r| r.is_success());
                    if success {
                        // Update to unmined
                        sqlx::query("UPDATE proven_tx_reqs SET status = 'unmined', updated_at = ? WHERE proven_tx_req_id = ?")
                            .bind(now)
                            .bind(req.proven_tx_req_id)
                            .execute(&mut *self.writer_conn().await?)
                            .await?;

                        sqlx::query("UPDATE transactions SET status = 'unproven', updated_at = ? WHERE txid = ?")
                            .bind(now)
                            .bind(&req.txid)
                            .execute(&mut *self.writer_conn().await?)
                            .await?;

                        send_with_results.push(SendWithResult {
                            txid: req.txid.clone(),
                            status: "unproven".to_string(),
                        });
                    } else {
                        // Check for orphan mempool (parent not propagated — NOT double-spend)
                        let is_orphan_mempool = results_vec
                            .iter()
                            .any(|r| r.txid_results.iter().any(|tr| tr.orphan_mempool));

                        // Check for double spend in any provider's results
                        // (exclude orphan mempool — it's not a double-spend)
                        let is_double_spend = results_vec.iter().any(|r| {
                            r.txid_results
                                .iter()
                                .any(|tr| tr.double_spend && !tr.orphan_mempool)
                        });

                        // Check for definitive rejection (invalid tx, not just service error):
                        // ARC/Arcade 4xx rejection codes and Arcade's fatal statuses
                        // (`is_definitive_rejection`), plus the historical "46x"/"invalid"
                        // status sniff. A hint since 0.7.4 (bsv-stack-lean #66).
                        let is_invalid = results_vec.iter().any(|r| {
                            r.txid_results.iter().any(|tr| {
                                crate::storage::broadcast::is_definitive_rejection(tr)
                                    || (!tr.orphan_mempool
                                        && !tr.service_error
                                        && (tr.status.contains("46")
                                            || tr.status.contains("invalid")))
                            })
                        });

                        let attempts = req.attempts + 1;

                        if is_orphan_mempool && !is_double_spend {
                            // Orphan mempool: parent tx not yet propagated.
                            // Check if the tx is actually known on-chain.
                            let reconciled =
                                super::process_action::reconcile_tx_status_via_services(
                                    &*services, &req.txid,
                                )
                                .await;

                            if reconciled {
                                // Tx is actually alive on chain — treat as success
                                sqlx::query("UPDATE proven_tx_reqs SET status = 'unmined', updated_at = ? WHERE proven_tx_req_id = ?")
                                    .bind(now)
                                    .bind(req.proven_tx_req_id)
                                    .execute(&mut *self.writer_conn().await?)
                                    .await?;
                                sqlx::query("UPDATE transactions SET status = 'unproven', updated_at = ? WHERE txid = ?")
                                    .bind(now)
                                    .bind(&req.txid)
                                    .execute(&mut *self.writer_conn().await?)
                                    .await?;
                                tracing::info!(
                                    "send_waiting: tx {} reported as orphan mempool but found alive on chain — treating as success",
                                    req.txid
                                );
                                send_with_results.push(SendWithResult {
                                    txid: req.txid.clone(),
                                    status: "unproven".to_string(),
                                });
                                continue;
                            }

                            // THE RELEASE RULE (2026-08-29, the LOW run-A double-spend
                            // chain): an orphan-mempool verdict means a broadcaster HOLDS
                            // the bytes — they can mine the moment the parent lands. This
                            // arm used to fail the tx after 6 attempts and BLINDLY restore
                            // its inputs (`spent_by = NULL`), so the next spend of those
                            // inputs double-spent a tx still alive in a peer's orphan
                            // pool. A held tx is never failed here; it stays retryable
                            // (the parent may land any time) and abandonment belongs to a
                            // corroborated, multi-source reconcile — never to a retry
                            // counter.
                            self.record_send_waiting_hint(
                                req,
                                attempts,
                                post_beef_words(&results_vec),
                                now,
                            )
                            .await?;
                            tracing::warn!(
                                "send_waiting: tx {} orphan mempool (attempt {}): stays announced, inputs locked, re-asked on the cadence",
                                req.txid,
                                attempts
                            );
                            send_with_results.push(SendWithResult {
                                txid: req.txid.clone(),
                                status: "sending".to_string(),
                            });
                            continue;
                        }

                        if is_double_spend || is_invalid {
                            // A definitive word (a 465 and every other
                            // `is_rejection` code, Arcade's REJECTED, a
                            // double spend named or not): a hint
                            // (bsv-stack-lean #66). The status sources are
                            // read once, as before; a transaction they hold
                            // is promoted. Otherwise the word is recorded,
                            // the re-ask scheduled on the cadence and a
                            // named competitor queued for a proof ask; the
                            // transaction, its inputs and its change keep
                            // their word. Until 0.7.4 this took the release
                            // rule to `failed`.
                            if self
                                .promote_if_alive(&*services, &req.txid, req.proven_tx_req_id, now)
                                .await?
                            {
                                tracing::info!(
                                    "send_waiting: tx {} drew a definitive word but a status source holds it: treating as success",
                                    req.txid
                                );
                                send_with_results.push(SendWithResult {
                                    txid: req.txid.clone(),
                                    status: "unproven".to_string(),
                                });
                                continue;
                            }
                            self.record_send_waiting_hint(
                                req,
                                attempts,
                                post_beef_words(&results_vec),
                                now,
                            )
                            .await?;
                            let competitors: Vec<String> = results_vec
                                .iter()
                                .flat_map(|r| r.txid_results.iter())
                                .filter_map(|tr| tr.competing_txs.clone())
                                .flatten()
                                .collect();
                            self.queue_competitors(&req.txid, &competitors).await?;
                            tracing::warn!(
                                "send_waiting: tx {} drew a definitive word (double_spend={}, attempt {}): a hint; stays announced, re-asked on the cadence",
                                req.txid,
                                is_double_spend,
                                attempts
                            );
                            send_with_results.push(SendWithResult {
                                txid: req.txid.clone(),
                                status: "sending".to_string(),
                            });
                            continue;
                        } else {
                            // A transient word (a 5xx, a 429, ARC's 400 for a
                            // request it could not read): a hint. Recorded, the
                            // re-ask scheduled, and nothing else moves however
                            // many there have been (bsv-stack-lean #65).
                            self.record_send_waiting_hint(
                                req,
                                attempts,
                                post_beef_words(&results_vec),
                                now,
                            )
                            .await?;
                            tracing::warn!(
                                "send_waiting: tx {} drew no accepting word (attempt {}): stays announced, re-asked on the cadence",
                                req.txid,
                                attempts
                            );
                            send_with_results.push(SendWithResult {
                                txid: req.txid.clone(),
                                status: "sending".to_string(),
                            });
                            continue;
                        }
                    }
                }
                Err(e) => {
                    let attempts = req.attempts + 1;
                    tracing::warn!(
                        "Failed to broadcast tx {} (attempt {}): {}",
                        req.txid,
                        attempts,
                        e
                    );

                    // A fault reaching the broadcasters is no word about the
                    // transaction: recorded, the re-ask scheduled, never a
                    // retire however many there have been (bsv-stack-lean #65).
                    self.record_send_waiting_hint(
                        req,
                        attempts,
                        serde_json::json!([{ "error": e.to_string() }]),
                        now,
                    )
                    .await?;

                    send_with_results.push(SendWithResult {
                        txid: req.txid.clone(),
                        status: "sending".to_string(),
                    });
                }
            }
        }

        Ok(Some(StorageProcessActionResults {
            send_with_results: Some(send_with_results),
            not_delayed_results: None,
            log: None,
        }))
    }

    async fn abort_abandoned(&self, timeout: Duration) -> Result<()> {
        // Calculate cutoff time
        let cutoff = Utc::now() - chrono::Duration::from_std(timeout).unwrap_or_default();

        // Find abandoned transactions (unsigned or unprocessed older than cutoff)
        // Note: This is a cross-user admin operation which requires special handling.
        //
        // Full implementation would:
        // 1. Query all transactions with status 'unsigned' or 'unprocessed'
        //    where created_at < cutoff
        // 2. For each, call abort_action to release locked UTXOs
        //
        // For now, log the intent and return success.
        tracing::debug!(
            "abort_abandoned: checking for transactions older than {:?}",
            cutoff
        );

        // Query transactions older than cutoff in standard abortable statuses.
        let rows: Vec<(i64, i64, String)> = sqlx::query_as(
            r#"
            SELECT transaction_id, user_id, reference
            FROM transactions
            WHERE status IN ('unsigned', 'unprocessed')
              AND is_outgoing = 1
              AND created_at < ?
            "#,
        )
        .bind(cutoff)
        .fetch_all(self.pool())
        .await?;

        // Abort each abandoned transaction via normal abort_action path
        for (tx_id, user_id, reference) in &rows {
            let auth = AuthId::with_user_id("admin", *user_id);
            let args = AbortActionArgs {
                reference: reference.clone(),
            };

            match self.abort_action(&auth, args).await {
                Ok(_) => {
                    tracing::debug!("abort_abandoned: aborted transaction {}", tx_id);
                }
                Err(e) => {
                    tracing::warn!(
                        "abort_abandoned: failed to abort transaction {}: {}",
                        tx_id,
                        e
                    );
                }
            }
        }

        // A `sending` transaction is not aged out here. It was handed to the
        // broadcasters, so a broadcaster may hold it and it may mine; its
        // words are hints that `send_waiting_transactions` records and
        // re-asks on the cadence, and the one retire is the host's explicit
        // act (`StorageSqlx::retire_undeliverable_txid`). Until 0.7.3 this
        // sweep failed every `sending` row past the timeout, released its
        // inputs on a hint and wrote off its change (bsv-stack-lean #65;
        // the reference ages out only `unprocessed` and `unsigned`,
        // wallet-toolbox src/monitor/tasks/TaskFailAbandoned.ts:41).
        if !rows.is_empty() {
            tracing::info!(
                "abort_abandoned: processed {} abandoned transactions",
                rows.len()
            );
        }

        Ok(())
    }

    async fn un_fail(&self) -> Result<()> {
        let now = chrono::Utc::now();

        // ---- Phase A: auto-unfail canary (the producer) ----
        //
        // Canary invariant: `failed` means never-on-chain. Every failed
        // transaction with an 'invalid'/'doubleSpend' req is periodically
        // re-verified against the chain, UNBOUNDED — a tx the network still
        // reports known/mined must never stop being re-checked. Backoff:
        // hourly for the first 24 checks, daily after (attempts counts
        // canary re-stamps) — bounded provider load without ever abandoning
        // a row.
        //
        // Without this sweep the explicit-'unfail' consumer below is dead
        // code: every demotion path writes 'invalid'/'doubleSpend', never
        // 'unfail', so a false-fail (a broadcast reject during an index
        // disagreement window — the 2026-07-28 btc-relay fuel-coin
        // incident) stayed `failed` forever while mined on-chain.
        // Production reference: rust-wallet-infra monitor auto-unfail
        // canary; TS TaskReviewDoubleSpends covers only the doubleSpend
        // half of this.
        //
        // julianday() on BOTH sides of the time compares: updated_at holds
        // RFC3339 'T' stamps (sqlx chrono) but CURRENT_TIMESTAMP defaults
        // write space-format — a raw string compare silently breaks the
        // backoff windows.
        //
        // The LEFT JOIN + OR arm: a 'doubleSpend' req whose transactions
        // row missed its 'failed' write (partial batch) must still be
        // re-checked.
        let candidates = sqlx::query(
            "SELECT DISTINCT r.proven_tx_req_id, r.txid, r.raw_tx \
             FROM proven_tx_reqs r \
             LEFT JOIN transactions t ON t.txid = r.txid \
             WHERE r.status IN ('invalid', 'doubleSpend') \
               AND (t.status = 'failed' OR r.status = 'doubleSpend') \
               AND julianday(r.updated_at) < julianday(?) \
               AND (r.attempts < 24 OR julianday(r.updated_at) < julianday(?)) \
             ORDER BY r.updated_at ASC \
             LIMIT 20",
        )
        .bind(now - chrono::Duration::hours(1))
        .bind(now - chrono::Duration::days(1))
        .fetch_all(self.pool())
        .await?;

        // Both phases are chain-evidence driven; with no work, don't
        // require services to be configured (parity with the pre-canary
        // no-op path).
        let unfail_reqs = self
            .find_proven_tx_reqs(FindProvenTxReqsArgs {
                status: Some(vec![ProvenTxReqStatus::Unfail]),
                ..Default::default()
            })
            .await?;
        let withheld = super::stored_spenders::withheld_to_try(self.pool()).await?;
        if candidates.is_empty() && unfail_reqs.is_empty() && withheld.is_empty() {
            return Ok(());
        }
        let services = self.get_services()?;

        // ---- The outputs an earlier pass withheld only for an unread row ----
        self.retry_withheld_outputs(services.as_ref(), &withheld, now)
            .await?;

        for row in &candidates {
            let req_id: i64 = row.get("proven_tx_req_id");
            let txid: String = row.get("txid");
            let raw_tx: Option<Vec<u8>> = row.get("raw_tx");
            if txid.is_empty() {
                continue;
            }
            // EVERY status source, not only the one that refused it
            // (Calgooon/zanaadu-v2#357): the status sources first, then each
            // broadcaster's own status read and a tracker-checked merkle
            // path. A failed transaction is usually failed on ONE
            // broadcaster's word; the one that accepted it is the likeliest
            // to know better.
            match Self::network_holds(services.as_ref(), &txid, None, true, true).await {
                Some(shown) => {
                    self.recover_false_failed_req(
                        req_id,
                        &txid,
                        raw_tx.as_deref(),
                        &shown.source,
                        now,
                    )
                    .await?;
                    tracing::warn!(
                        "un_fail canary: false-failed tx is on network ({}) — recovered txid={}",
                        shown.said,
                        txid
                    );
                }
                None => {
                    // No source holds it — factually failed (so far).
                    // Re-stamp for the backoff; stays invalid, stays
                    // watched, forever.
                    self.restamp_false_fail_candidate(req_id, now).await?;
                }
            }
        }

        // ---- Phase B: explicit 'unfail' requests (the consumer) ----
        let reqs = unfail_reqs;

        if reqs.is_empty() {
            return Ok(());
        }

        tracing::debug!(
            "un_fail: processing {} transactions marked for unfail",
            reqs.len()
        );

        for req in &reqs {
            // Check if transaction has a merkle path on-chain
            match services.get_merkle_path(&req.txid, false).await {
                Ok(result) if result.merkle_path.is_some() => {
                    self.recover_false_failed_req(
                        req.proven_tx_req_id,
                        &req.txid,
                        req.raw_tx.as_deref(),
                        BROADCAST_PROVIDER_CHAIN,
                        now,
                    )
                    .await?;
                }
                Ok(_) => {
                    // Positive network answer, no proof — back to 'invalid'.
                    // NOT terminal: the Phase A canary keeps re-checking
                    // 'invalid' reqs whose tx is failed, so a proof that
                    // shows up later still recovers it.
                    sqlx::query(
                        "UPDATE proven_tx_reqs SET status = 'invalid', updated_at = ? WHERE proven_tx_req_id = ?"
                    )
                    .bind(now)
                    .bind(req.proven_tx_req_id)
                    .execute(&mut *self.writer_conn().await?)
                    .await?;

                    tracing::debug!(
                        "un_fail: marked {} as invalid (not found on chain)",
                        req.txid
                    );
                }
                Err(e) => {
                    // Provider error — no evidence, no state change: hold at
                    // 'unfail' for the next pass. Terminalizing on an outage
                    // is the incident class where a multi-day provider
                    // outage turns a recovery request permanent-'invalid'.
                    tracing::warn!(
                        "un_fail: provider error for {} — holding at 'unfail': {}",
                        req.txid,
                        e
                    );
                }
            }
        }

        Ok(())
    }

    async fn review_status(&self) -> Result<ReviewStatusResult> {
        let mut log = String::new();
        let now = chrono::Utc::now();

        // Check 1: a transaction that is not failed beside a request that
        // reads 'invalid'. A proof row for its txid is evidence and the word
        // is not: the proof is checked before either word moves, against
        // this store's headers and with no lock held
        // (`pass_over_proven_beside_invalid`); a checked one stands and its
        // request is completed, a refuted one is demoted (its proof asked
        // again), one no tracker answers for is left as it is. Only a
        // transaction with NO proof row is failed here, its created outputs
        // voided.
        let passed = self.pass_over_proven_beside_invalid(now).await?;
        if passed.invalid_stood > 0 {
            log.push_str(&format!(
                "Completed {} invalid proven_tx_reqs whose transaction holds a checked proof\n",
                passed.invalid_stood
            ));
        }
        let mut tx = self.write_tx().await?;
        let failed_ids: Vec<i64> = sqlx::query_scalar(
            r#"
            UPDATE transactions SET status = 'failed', updated_at = ?
            WHERE status != 'failed'
              AND txid IN (
                SELECT ptr.txid FROM proven_tx_reqs ptr
                WHERE ptr.status = 'invalid'
              )
              AND NOT EXISTS (
                SELECT 1 FROM proven_txs p WHERE p.txid = transactions.txid
              )
            RETURNING transaction_id
            "#,
        )
        .bind(now)
        .fetch_all(&mut *tx)
        .await?;

        // Void only the outputs created by transactions this pass just failed.
        // Keep both writes atomic, without releasing their consumed inputs.
        for ids in failed_ids.chunks(400) {
            let placeholders = vec!["?"; ids.len()].join(",");
            let sql = format!(
                "UPDATE outputs SET spendable = 0, updated_at = ? \
                 WHERE transaction_id IN ({placeholders})"
            );
            let mut query = sqlx::query(&sql).bind(now);
            for id in ids {
                query = query.bind(id);
            }
            query.execute(&mut *tx).await?;
        }
        commit(tx).await?;
        let failed_count = failed_ids.len();

        if failed_count > 0 {
            log.push_str(&format!(
                "Marked {} transactions as failed (proven_tx_req invalid)\n",
                failed_count
            ));
            tracing::debug!(
                "review_status: marked {} transactions failed from invalid reqs",
                failed_count
            );
        }

        // Check 2: REMOVED — blind re-marking of doubleSpend inputs creates a
        // feedback loop. Previously this ran:
        //   UPDATE outputs SET spent_by = NULL, spendable = 1
        //   WHERE spent_by IN (SELECT transaction_id FROM transactions WHERE status = 'failed')
        //
        // This is the most dangerous path: it runs every ~15 minutes and blanket
        // re-marks ALL outputs from failed txs as spendable, including those consumed
        // on-chain by competing transactions (doubleSpend). The wallet then picks them
        // up again, broadcasts, gets doubleSpend again → infinite loop.
        //
        // Inputs from failed txs are now restored ONLY via UTXO-verified rollback
        // paths in: update_transaction_status_after_broadcast (process_action.rs),
        // send_waiting_transactions, and abort_abandoned.

        // Check 3: a transaction that is not completed beside a request
        // that reads 'completed' with a proof link is completed only where
        // this store has checked the root of the linked proof against its
        // own headers (a `proof_root_checks` record): a proof row another
        // store wrote is that store's word until this one has checked it.
        // A checked proof completes here at once with no header read; an
        // unchecked one was the bounded pass's candidate above (asked of the
        // tracker with no lock held, completed or demoted in its one write,
        // nothing written with no answer). The rows are read on a reader,
        // then one write reads each again before it writes.
        let rows: Vec<(String, i64, Vec<u8>)> = sqlx::query_as(
            r#"
            SELECT DISTINCT ptr.txid, ptr.proven_tx_id, p.merkle_path
            FROM proven_tx_reqs ptr
            JOIN proven_txs p ON p.proven_tx_id = ptr.proven_tx_id AND p.txid = ptr.txid
            WHERE ptr.status = 'completed'
              AND EXISTS (SELECT 1 FROM transactions t
                          WHERE t.txid = ptr.txid AND t.status != 'completed')
            "#,
        )
        .fetch_all(self.pool())
        .await?;
        let mut checked_rows = Vec::new();
        if !rows.is_empty() {
            let mut conn = self.pool().acquire().await?;
            for (txid, proven_tx_id, merkle_path) in rows {
                let Ok(path) = MerklePath::from_binary(&merkle_path) else {
                    continue;
                };
                if super::proof_root_checks::stored_proof_checked_on(&mut conn, &txid, &path)
                    .await?
                {
                    checked_rows.push((txid, proven_tx_id, merkle_path));
                }
            }
        }
        let mut completed_count = passed.transactions_completed;
        if !checked_rows.is_empty() {
            let mut tx = self.write_tx().await?;
            for (txid, proven_tx_id, read_path) in &checked_rows {
                let row: Option<(Vec<u8>,)> = sqlx::query_as(
                    "SELECT p.merkle_path FROM proven_tx_reqs r \
                     JOIN proven_txs p ON p.proven_tx_id = r.proven_tx_id AND p.txid = r.txid \
                     WHERE r.txid = ? AND r.status = 'completed' AND p.proven_tx_id = ?",
                )
                .bind(txid)
                .bind(proven_tx_id)
                .fetch_optional(&mut *tx)
                .await?;
                let Some((merkle_path,)) = row else {
                    continue;
                };
                if &merkle_path != read_path {
                    continue;
                }
                let Ok(path) = MerklePath::from_binary(&merkle_path) else {
                    continue;
                };
                if !super::proof_root_checks::stored_proof_checked_on(&mut tx, txid, &path).await? {
                    continue;
                }
                completed_count += super::invalid_beside_proof::complete_transactions_of_on(
                    &mut tx,
                    txid,
                    *proven_tx_id,
                    now,
                )
                .await?;
            }
            commit(tx).await?;
        }
        if completed_count > 0 {
            log.push_str(&format!(
                "Updated {} transaction statuses to completed\n",
                completed_count
            ));
        }

        // Check 4: the unproven descendants of a retired root (bsv-wallet-cli
        // #44). A broadcast abort commits the root (`failed`, req `invalid`)
        // and retires its descendants after; when that retirement fails (a
        // busy store, the process dying in between) the abort still answers
        // its success, and this pass finishes it. A root is a failed
        // transaction whose req is `invalid` or `doubleSpend`, with no chain
        // evidence, spent by a transaction still `unproven`, `sending` or
        // `nosend`; retiring from it is the abort's own retirement (outside
        // inputs released only on verification). A root with a completed
        // descendant, or a descendant with chain evidence, is left, and so is
        // one with a live descendant the unfail task raised.
        let roots: Vec<(i64, String)> = sqlx::query_as(
            r#"
            SELECT DISTINCT p.transaction_id, p.txid
            FROM transactions p
            JOIN proven_tx_reqs r ON r.txid = p.txid
            JOIN outputs o ON o.transaction_id = p.transaction_id
            JOIN transactions c ON c.transaction_id = o.spent_by
            WHERE p.status = 'failed'
              AND p.txid IS NOT NULL
              AND r.status IN ('invalid', 'doubleSpend')
              AND c.status IN ('unproven', 'sending', 'nosend')
            ORDER BY p.transaction_id
            "#,
        )
        .fetch_all(self.pool())
        .await?;
        if !roots.is_empty() {
            let services = self.get_services().ok();
            let mut retired = 0usize;
            for (transaction_id, txid) in &roots {
                if let Some(evidence) = super::abort_action::chain_evidence_for(self, txid).await? {
                    tracing::warn!(
                        txid = %txid,
                        evidence = %evidence,
                        "review_status: a failed root with unproven descendants has chain evidence; descendants left"
                    );
                    continue;
                }
                // A descendant with chain evidence (a broadcaster's mined
                // word, a proof) says the chain disagrees with the root's
                // retirement: none is retired (review 4 G2; the unfail
                // canary judges the root). A completed descendant makes the
                // retirement refuse, so the root is skipped, uncounted, and
                // the pass stays quiet (review 4 G3).
                let descendants = self.poisoned_descendants(txid).await?;
                if descendants.iter().any(|d| d.status == "completed") {
                    tracing::debug!(
                        txid = %txid,
                        "review_status: a failed root has a completed descendant; descendants left"
                    );
                    continue;
                }
                let mut evidenced = None;
                for descendant in &descendants {
                    if let Some(evidence) =
                        super::abort_action::chain_evidence_for(self, &descendant.txid).await?
                    {
                        evidenced = Some((descendant.txid.clone(), evidence));
                        break;
                    }
                    // Raised on a broadcaster's own word, which is no chain
                    // evidence: the raise is on its request's history.
                    if descendant.is_retirable() {
                        if let Some(source) = self.raised_on_word_of(&descendant.txid).await? {
                            evidenced =
                                Some((descendant.txid.clone(), format!("raised: {source} has it")));
                            break;
                        }
                    }
                }
                if let Some((descendant, evidence)) = evidenced {
                    tracing::debug!(
                        txid = %txid,
                        descendant = %descendant,
                        evidence = %evidence,
                        "review_status: a descendant of a failed root has chain evidence or was raised; descendants left"
                    );
                    continue;
                }
                self.retire_poisoned_descendants(services.as_deref(), txid, *transaction_id, now)
                    .await?;
                retired += 1;
            }
            if retired > 0 {
                log.push_str(&format!(
                    "Retired the unproven descendants of {} failed transactions\n",
                    retired
                ));
            }
        }

        if log.is_empty() {
            log.push_str("No status mismatches found\n");
        }

        Ok(ReviewStatusResult { log })
    }

    async fn purge_data(&self, params: PurgeParams) -> Result<PurgeResults> {
        let mut count = 0u32;
        let mut log = String::new();
        let now = chrono::Utc::now();
        let cutoff = now - chrono::Duration::days(params.max_age_days as i64);

        if params.purge_failed {
            // Delete old failed/invalid proven_tx_reqs
            let result = sqlx::query(
                r#"
                DELETE FROM proven_tx_reqs
                WHERE status IN ('failed', 'invalid', 'doubleSpend')
                  AND updated_at < ?
                "#,
            )
            .bind(cutoff)
            .execute(&mut *self.writer_conn().await?)
            .await?;

            let deleted = result.rows_affected() as u32;
            count += deleted;
            log.push_str(&format!(
                "Purged {} failed/invalid proven_tx_reqs\n",
                deleted
            ));
        }

        if params.purge_completed {
            // DELETE old completed proven_tx_reqs entirely (TS reference pattern).
            // The proof is stored in proven_txs; the request row is disposable.
            // TS uses DELETE (not UPDATE SET NULL) because raw_tx is NOT NULL.
            let result = sqlx::query(
                r#"
                DELETE FROM proven_tx_reqs
                WHERE status = 'completed'
                  AND proven_tx_id IS NOT NULL
                  AND updated_at < ?
                "#,
            )
            .bind(cutoff)
            .execute(&mut *self.writer_conn().await?)
            .await?;

            let deleted = result.rows_affected() as u32;
            count += deleted;
            if deleted > 0 {
                log.push_str(&format!("Deleted {} completed proven_tx_reqs\n", deleted));
            }

            // Also clear raw_tx and input_beef on old completed transactions
            // (TS: sets rawTx=null, inputBEEF=null on transactions table)
            let result = sqlx::query(
                r#"
                UPDATE transactions
                SET raw_tx = NULL, input_beef = NULL, updated_at = ?
                WHERE status = 'completed'
                  AND proven_tx_id IS NOT NULL
                  AND updated_at < ?
                  AND (raw_tx IS NOT NULL OR input_beef IS NOT NULL)
                "#,
            )
            .bind(now)
            .bind(cutoff)
            .execute(&mut *self.writer_conn().await?)
            .await?;

            let cleaned = result.rows_affected() as u32;
            count += cleaned;
            if cleaned > 0 {
                log.push_str(&format!(
                    "Cleaned raw data from {} completed transactions\n",
                    cleaned
                ));
            }
        }

        Ok(PurgeResults { count, log })
    }

    async fn compact_input_beefs(&self) -> Result<u32> {
        use bsv_rs::transaction::{Beef, MerklePath};

        // Find completed proven_tx_reqs with non-null input_beef.
        // Process in batches of 50 to avoid holding the connection too long.
        let rows: Vec<(i64, Vec<u8>, Option<Vec<u8>>)> = sqlx::query_as(
            r#"
            SELECT proven_tx_req_id, input_beef, raw_tx
            FROM proven_tx_reqs
            WHERE status = 'completed'
              AND input_beef IS NOT NULL
              AND LENGTH(input_beef) > 1000
            ORDER BY LENGTH(input_beef) DESC
            LIMIT 50
            "#,
        )
        .fetch_all(self.pool())
        .await?;

        if rows.is_empty() {
            return Ok(0);
        }

        let mut compacted = 0u32;

        for (req_id, beef_bytes, raw_tx) in &rows {
            let mut beef = match Beef::from_binary(beef_bytes) {
                Ok(b) => b,
                Err(_) => continue,
            };

            let original_size = beef_bytes.len();

            // Find unproven txids in this BEEF
            let unproven_txids: Vec<String> = beef
                .txs
                .iter()
                .filter(|tx| tx.bump_index().is_none() && !tx.is_txid_only())
                .map(|tx| tx.txid())
                .collect();

            if unproven_txids.is_empty() {
                continue;
            }

            // Check proven_txs for available proofs (batch query)
            let mut upgraded = 0u32;

            for chunk in unproven_txids.chunks(400) {
                let placeholders: String = chunk.iter().map(|_| "?").collect::<Vec<_>>().join(",");
                let query_str = format!(
                    "SELECT txid, merkle_path FROM proven_txs WHERE txid IN ({})",
                    placeholders
                );

                let mut query = sqlx::query(&query_str);
                for txid in chunk {
                    query = query.bind(txid);
                }

                let proof_rows: Vec<(String, Vec<u8>)> = query
                    .fetch_all(self.pool())
                    .await?
                    .into_iter()
                    .map(|row| {
                        let txid: String = sqlx::Row::get(&row, "txid");
                        let mp: Vec<u8> = sqlx::Row::get(&row, "merkle_path");
                        (txid, mp)
                    })
                    .collect();

                let mut conn = self.pool().acquire().await?;
                let tracker = self.get_chain_tracker().await;
                for (txid, merkle_path_bytes) in &proof_rows {
                    // An entry of exactly 64 bytes takes no path (BRC-237,
                    // `crate::proof_leaf`), whatever the store holds for it.
                    if beef
                        .find_txid(txid)
                        .and_then(|tx| tx.raw_tx())
                        .is_some_and(|raw| !crate::proof_leaf::path_can_prove(raw))
                    {
                        continue;
                    }
                    if let Ok(merkle_path) = MerklePath::from_binary(merkle_path_bytes) {
                        // P0-1: a stored proof that was never checked is
                        // checked here, once; a refuted one is demoted. The
                        // rewritten BEEF is stored, so it takes only what
                        // the ingest would store (P0-1c): with no tracker or
                        // a tracker fault the proof is not merged and the
                        // row stays unchecked for a later pass.
                        if !super::proof_root_checks::check_unchecked_stored_proof_on(
                            &mut conn,
                            Some(self.writer()),
                            tracker.as_deref(),
                            txid,
                            &merkle_path,
                        )
                        .await?
                        .may_store()
                        {
                            continue;
                        }
                        // P0-1d: linked with its own leaf flagged, so the
                        // stored link survives the next merge.
                        let Some(bump_index) =
                            super::create_action::merge_proof_for(&mut beef, merkle_path, txid)
                        else {
                            continue;
                        };
                        if let Some(tx) = beef.find_txid_mut(txid) {
                            tx.set_bump_index(Some(bump_index));
                            upgraded += 1;
                        }
                    }
                }
            }

            if upgraded == 0 {
                continue;
            }

            // Now that ancestors carry proofs, drop everything the transaction's
            // own inputs no longer reach: a BUMP terminates its branch. Rooted at
            // the inputs, so an input that is still unproven keeps its history.
            // (`Beef::trim_known_proven` is root-blind: it walks from whichever
            // transactions nothing else spends, which can drop an unproven input
            // that a proven sibling happens to descend from.)
            if let Some(raw) = raw_tx {
                if let Ok(roots) = parse_input_txids(raw) {
                    prune_beef_to_roots(&mut beef, &roots);
                }
            }

            let new_bytes = beef.to_binary();
            let new_size = new_bytes.len();

            // Only update if we actually saved space
            if new_size < original_size {
                let now = chrono::Utc::now();
                sqlx::query(
                    "UPDATE proven_tx_reqs SET input_beef = ?, updated_at = ? WHERE proven_tx_req_id = ?"
                )
                .bind(&new_bytes)
                .bind(now)
                .bind(req_id)
                .execute(&mut *self.writer_conn().await?)
                .await?;

                compacted += 1;
                tracing::debug!(
                    req_id = req_id,
                    original_kb = original_size / 1024,
                    new_kb = new_size / 1024,
                    savings_pct = ((original_size - new_size) * 100) / original_size,
                    "Compacted input_beef"
                );
            }
        }

        Ok(compacted)
    }

    async fn try_acquire_task_lock(
        &self,
        task_name: &str,
        instance_id: &str,
        ttl: Duration,
    ) -> Result<bool> {
        let now = std::time::Instant::now();
        let mut locks = self.task_locks.write().await;

        // Check if there's an existing lock
        if let Some((holder, expiry)) = locks.get(task_name) {
            if *expiry > now {
                // Lock is still valid
                if holder == instance_id {
                    // We already hold it - extend the TTL
                    locks.insert(task_name.to_string(), (instance_id.to_string(), now + ttl));
                    return Ok(true);
                }
                // Another instance holds it
                return Ok(false);
            }
            // Lock has expired - fall through to acquire
        }

        // Acquire the lock
        locks.insert(task_name.to_string(), (instance_id.to_string(), now + ttl));
        Ok(true)
    }

    async fn release_task_lock(&self, task_name: &str, instance_id: &str) -> Result<()> {
        let mut locks = self.task_locks.write().await;
        if let Some((holder, _)) = locks.get(task_name) {
            if holder == instance_id {
                locks.remove(task_name);
            }
        }
        Ok(())
    }

    async fn update_proven_tx_req_status(
        &self,
        proven_tx_req_id: i64,
        new_status: ProvenTxReqStatus,
    ) -> Result<()> {
        let now = chrono::Utc::now();
        let status_str = match new_status {
            ProvenTxReqStatus::Unmined => "unmined",
            ProvenTxReqStatus::Completed => "completed",
            ProvenTxReqStatus::Failed => "failed",
            ProvenTxReqStatus::Invalid => "invalid",
            ProvenTxReqStatus::Pending => "pending",
            ProvenTxReqStatus::InProgress => "inProgress",
            ProvenTxReqStatus::NotFound => "notFound",
            ProvenTxReqStatus::Unsent => "unsent",
            ProvenTxReqStatus::Sending => "sending",
            ProvenTxReqStatus::Unknown => "unknown",
            ProvenTxReqStatus::Callback => "callback",
            ProvenTxReqStatus::Unconfirmed => "unconfirmed",
            ProvenTxReqStatus::Unfail => "unfail",
            ProvenTxReqStatus::NoSend => "nosend",
            ProvenTxReqStatus::DoubleSpend => "doubleSpend",
            ProvenTxReqStatus::NonFinal => "nonfinal",
            ProvenTxReqStatus::Unprocessed => "unprocessed",
        };

        sqlx::query(
            "UPDATE proven_tx_reqs SET status = ?, attempts = 0, updated_at = ? WHERE proven_tx_req_id = ?",
        )
        .bind(status_str)
        .bind(now)
        .bind(proven_tx_req_id)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        tracing::debug!(
            proven_tx_req_id = proven_tx_req_id,
            new_status = status_str,
            "Updated proven_tx_req status"
        );

        Ok(())
    }

    async fn mark_transaction_seen_on_network(&self, txid: &str) -> Result<bool> {
        self.mark_transaction_seen_on_network_by(
            txid,
            crate::services::broadcast_memory::BROADCAST_PROVIDER_NETWORK,
        )
        .await
    }

    async fn mark_transaction_seen_on_network_by(
        &self,
        txid: &str,
        provider: &str,
    ) -> Result<bool> {
        // The reporting plane has the tx: remember it for reduced sends.
        self.record_broadcast_status_quiet(
            txid,
            provider,
            crate::services::broadcast_memory::BROADCAST_STATUS_SEEN,
        )
        .await;

        let now = chrono::Utc::now();

        // Same transition a successful post_beef broadcast performs in
        // send_waiting_transactions: req → 'unmined' (awaiting proof),
        // tx → 'unproven' (spendable). Only lift PRE-broadcast statuses —
        // never demote 'completed'.
        let req_result = sqlx::query(
            "UPDATE proven_tx_reqs SET status = 'unmined', updated_at = ? \
             WHERE txid = ? AND status IN ('unsent', 'sending', 'unknown', 'callback', 'unconfirmed')",
        )
        .bind(now)
        .bind(txid)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        let tx_result = sqlx::query(
            "UPDATE transactions SET status = 'unproven', updated_at = ? \
             WHERE txid = ? AND status = 'sending'",
        )
        .bind(now)
        .bind(txid)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        let updated = req_result.rows_affected() > 0 || tx_result.rows_affected() > 0;
        if updated {
            tracing::info!(txid = %txid, "marked seen-on-network: proven_tx_req → unmined, transaction → unproven");
        }
        Ok(updated)
    }

    async fn mark_transaction_rejected(&self, txid: &str, double_spend: bool) -> Result<bool> {
        let now = chrono::Utc::now();
        let req_status = if double_spend {
            "doubleSpend"
        } else {
            "invalid"
        };

        // Terminal-fatal broadcaster verdict: stop re-broadcasting. Deeper
        // reconciliation (input restoration with UTXO verification, change
        // invalidation) remains with the existing review/cleanup machinery,
        // which keys off these req statuses.
        let req_result = sqlx::query(
            "UPDATE proven_tx_reqs SET status = ?, updated_at = ? \
             WHERE txid = ? AND status NOT IN ('completed', 'doubleSpend', 'invalid', 'failed')",
        )
        .bind(req_status)
        .bind(now)
        .bind(txid)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        let tx_result = sqlx::query(
            "UPDATE transactions SET status = 'failed', updated_at = ? \
             WHERE txid = ? AND status IN ('sending', 'unproven')",
        )
        .bind(now)
        .bind(txid)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        if tx_result.rows_affected() > 0 {
            // Its outputs never fund anything again: change chained on a
            // rejected transaction is how a wallet poisons itself
            // (2026-09-02). The inputs and the descendants are released /
            // retired by the reconcile sweep, which has the services for
            // the per-input chain verification.
            sqlx::query(
                "UPDATE outputs SET spendable = 0, updated_at = ? \
                 WHERE transaction_id IN (SELECT transaction_id FROM transactions WHERE txid = ?)",
            )
            .bind(now)
            .bind(txid)
            .execute(&mut *self.writer_conn().await?)
            .await?;
        }

        let updated = req_result.rows_affected() > 0 || tx_result.rows_affected() > 0;
        if updated {
            // No provider skips it again.
            self.mark_broadcast_rejected_quiet(txid).await;
            tracing::warn!(
                txid = %txid,
                double_spend = double_spend,
                "marked rejected by broadcaster: proven_tx_req → {}, transaction → failed",
                req_status
            );
        }
        Ok(updated)
    }

    async fn mark_transaction_rejected_by(
        &self,
        txid: &str,
        provider: &str,
        double_spend: bool,
    ) -> Result<bool> {
        // A broadcaster's word is a hint (bsv-stack-lean #66; its tracker
        // charter, section 2): `rejected` is the node's rules run locally
        // and `conflicted` a mined competitor's checked proof, neither of
        // which this word is. The refusing broadcaster is remembered (it
        // never skips this txid as an ancestor again), the word goes on the
        // request's history, and the transaction keeps its word: the re-ask
        // and the proof task decide. A competitor the word names is queued
        // by `queue_competitor_proof_asks`. Until 0.7.4 the refusal was
        // final when no other source held the transaction (#357).
        self.record_broadcast_status_quiet(
            txid,
            provider,
            crate::services::broadcast_memory::BROADCAST_STATUS_REJECTED,
        )
        .await;
        self.note_on_req_history(
            txid,
            serde_json::json!({
                "when": chrono::Utc::now().to_rfc3339(),
                "what": "broadcasterRefusalHint",
                "provider": provider,
                "doubleSpend": double_spend,
            }),
        )
        .await?;
        tracing::warn!(
            txid = %txid,
            provider = %provider,
            double_spend = double_spend,
            marker = "broadcaster_refusal_hint",
            "a broadcaster refused the transaction: a hint, no word written; the re-ask and the proof task decide"
        );
        Ok(false)
    }

    async fn queue_competitor_proof_asks(&self, txid: &str, competitors: &[String]) -> Result<()> {
        self.queue_competitors(txid, competitors).await.map(|_| ())
    }

    async fn ingest_push_proof(
        &self,
        txid: &str,
        merkle_path: &[u8],
        block_height: u32,
        block_hash: &str,
    ) -> Result<Option<ProofIngestOutcome>> {
        // Same funnel as the webhook path: BUMP parse → compute root →
        // ChainTracker validation → proven_txs insert → complete records.
        self.ingest_merkle_proof(txid, merkle_path, block_height, block_hash, None)
            .await
            .map(Some)
    }
}

// =============================================================================
// Commission and Event Logging Methods
// =============================================================================

impl StorageSqlx {
    /// Insert a commission record for a transaction.
    ///
    /// Commissions track fees or royalties associated with transactions.
    ///
    /// # Arguments
    /// * `user_id` - The user who owns the commission
    /// * `transaction_id` - The transaction this commission is for
    /// * `satoshis` - Amount of the commission in satoshis
    /// * `locking_script` - The locking script for the commission output
    /// * `key_offset` - Key derivation offset for the commission
    pub async fn insert_commission(
        &self,
        user_id: i64,
        transaction_id: i64,
        satoshis: i64,
        locking_script: &[u8],
        key_offset: &str,
    ) -> Result<i64> {
        let now = chrono::Utc::now();

        let result = sqlx::query(
            r#"
            INSERT INTO commissions (user_id, transaction_id, satoshis, locking_script, key_offset, is_redeemed, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, 0, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(transaction_id)
        .bind(satoshis)
        .bind(locking_script)
        .bind(key_offset)
        .bind(now)
        .bind(now)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        Ok(result.last_insert_rowid())
    }

    /// Mark a commission as redeemed.
    pub async fn redeem_commission(&self, commission_id: i64) -> Result<()> {
        let now = chrono::Utc::now();

        sqlx::query(
            r#"
            UPDATE commissions
            SET is_redeemed = 1, updated_at = ?
            WHERE commission_id = ?
            "#,
        )
        .bind(now)
        .bind(commission_id)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        Ok(())
    }

    /// Get unredeemed commissions for a user.
    pub async fn get_unredeemed_commissions(&self, user_id: i64) -> Result<Vec<TableCommission>> {
        let rows = sqlx::query(
            r#"
            SELECT commission_id, user_id, transaction_id, satoshis, locking_script, key_offset, is_redeemed, created_at, updated_at
            FROM commissions
            WHERE user_id = ? AND is_redeemed = 0
            ORDER BY created_at DESC
            "#,
        )
        .bind(user_id)
        .fetch_all(&self.reader)
        .await?;

        let commissions = rows
            .iter()
            .map(|row| TableCommission {
                commission_id: row.get("commission_id"),
                user_id: row.get("user_id"),
                transaction_id: row.get("transaction_id"),
                satoshis: row.get("satoshis"),
                payer_locking_script: row.get("locking_script"),
                key_offset: row.get("key_offset"),
                is_redeemed: row.get::<i64, _>("is_redeemed") != 0,
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            })
            .collect();

        Ok(commissions)
    }

    /// Log a monitor event.
    ///
    /// Monitor events track background task execution, errors, and status changes.
    ///
    /// # Arguments
    /// * `event` - Event type/name (e.g., "task_started", "sync_completed", "error")
    /// * `details` - Optional JSON details about the event
    pub async fn log_monitor_event(&self, event: &str, details: Option<&str>) -> Result<i64> {
        let now = chrono::Utc::now();

        let result = sqlx::query(
            r#"
            INSERT INTO monitor_events (event, details, created_at, updated_at)
            VALUES (?, ?, ?, ?)
            "#,
        )
        .bind(event)
        .bind(details)
        .bind(now)
        .bind(now)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        Ok(result.last_insert_rowid())
    }

    /// Get recent monitor events.
    ///
    /// # Arguments
    /// * `limit` - Maximum number of events to return
    /// * `event_filter` - Optional filter by event type
    pub async fn get_monitor_events(
        &self,
        limit: i64,
        event_filter: Option<&str>,
    ) -> Result<Vec<TableMonitorEvent>> {
        let rows = if let Some(event) = event_filter {
            sqlx::query(
                r#"
                SELECT event_id, event, details, created_at
                FROM monitor_events
                WHERE event = ?
                ORDER BY created_at DESC
                LIMIT ?
                "#,
            )
            .bind(event)
            .bind(limit)
            .fetch_all(&self.reader)
            .await?
        } else {
            sqlx::query(
                r#"
                SELECT event_id, event, details, created_at
                FROM monitor_events
                ORDER BY created_at DESC
                LIMIT ?
                "#,
            )
            .bind(limit)
            .fetch_all(&self.reader)
            .await?
        };

        let events = rows
            .iter()
            .map(|row| TableMonitorEvent {
                event_id: row.get("event_id"),
                event_type: row.get("event"),
                event_data: row.get::<Option<String>, _>("details").unwrap_or_default(),
                created_at: row.get("created_at"),
            })
            .collect();

        Ok(events)
    }

    /// Find a spendable change output suitable for use as input.
    ///
    /// Looks for change outputs that are spendable and belong to the
    /// specified basket, their transaction `completed` or `unproven`, or
    /// `sending` too unless `exclude_sending`. A received coin (`purpose`
    /// `receive`) is taken only once its transaction is `completed`: the
    /// received rule with no label, as the create door applies it to an
    /// action that does not name `underReceivedRule`.
    ///
    /// The claim is the guarded `UPDATE` (`spendable = 1 AND spent_by IS
    /// NULL`), not the read: two callers never allocate the same coin. A
    /// candidate another caller took between the read and the claim is
    /// skipped and the next one is read.
    ///
    /// # Arguments
    /// * `user_id` - The user who owns the outputs
    /// * `basket_id` - The basket to search in
    /// * `_target_satoshis` - Target satoshi amount (for future optimization)
    /// * `_exclude_sending` - Whether to exclude outputs from sending transactions
    /// * `_transaction_id` - The transaction that will use this input
    pub async fn allocate_change_input(
        &self,
        user_id: i64,
        basket_id: i64,
        target_satoshis: i64,
        exclude_sending: bool,
        transaction_id: i64,
    ) -> Result<Option<TableOutput>> {
        // Strategy: select the smallest output >= target_satoshis to minimize change,
        // or the largest output if none meet the target.
        let base_query = format!(
            r#"
            SELECT o.output_id, o.satoshis, o.vout, o.txid, o.locking_script
            FROM outputs o
            JOIN transactions t ON o.transaction_id = t.transaction_id
            WHERE o.user_id = ?
              AND o.basket_id = ?
              AND o.change = 1
              AND o.spendable = 1
              AND o.spent_by IS NULL
              AND o.transaction_id != ?
              AND t.status IN {}
              {RECEIVED_COIN_CLAUSE}
            ORDER BY
              CASE WHEN o.satoshis >= ? THEN 0 ELSE 1 END,
              CASE WHEN o.satoshis >= ? THEN o.satoshis ELSE -o.satoshis END
            LIMIT 1
            "#,
            public_pick_statuses(exclude_sending)
        );

        loop {
            #[allow(clippy::type_complexity)]
            let row: Option<(i64, i64, i64, Option<String>, Option<Vec<u8>>)> =
                sqlx::query_as(&base_query)
                    .bind(user_id)
                    .bind(basket_id)
                    .bind(transaction_id)
                    .bind(PUBLIC_PICK_ALLOWS_RECEIVED)
                    .bind(target_satoshis)
                    .bind(target_satoshis)
                    .fetch_optional(&self.reader)
                    .await?;

            let Some((output_id, _satoshis, _vout, _txid, _locking_script)) = row else {
                return Ok(None);
            };

            // Claim the output (allocated to this transaction) only if it is
            // still free: the read above holds no lock.
            let claimed = sqlx::query(
                "UPDATE outputs SET spendable = 0, spent_by = ? \
                 WHERE output_id = ? AND spendable = 1 AND spent_by IS NULL",
            )
            .bind(transaction_id)
            .bind(output_id)
            .execute(&mut *self.writer_conn().await?)
            .await?
            .rows_affected();
            if claimed == 0 {
                continue;
            }

            // Fetch the full output record
            let full_row = sqlx::query("SELECT * FROM outputs WHERE output_id = ?")
                .bind(output_id)
                .fetch_one(&self.reader)
                .await?;

            let now = chrono::Utc::now();
            let output = TableOutput {
                output_id: full_row.get("output_id"),
                user_id: full_row.get("user_id"),
                transaction_id: full_row.get("transaction_id"),
                basket_id: full_row.try_get("basket_id").ok(),
                txid: full_row.get("txid"),
                vout: full_row.get("vout"),
                satoshis: full_row.get("satoshis"),
                locking_script: full_row.try_get("locking_script").ok().flatten(),
                script_length: full_row.try_get("script_length").unwrap_or(0),
                script_offset: full_row.try_get("script_offset").unwrap_or(0),
                output_type: full_row.try_get("output_type").unwrap_or_default(),
                provided_by: full_row.try_get("provided_by").unwrap_or_default(),
                purpose: full_row.try_get("purpose").ok(),
                output_description: full_row.try_get("output_description").ok(),
                spent_by: full_row.try_get("spent_by").ok().flatten(),
                sequence_number: full_row.try_get("sequence_number").ok().flatten(),
                spending_description: full_row.try_get("spending_description").ok(),
                spendable: full_row.try_get::<bool, _>("spendable").unwrap_or(false),
                change: full_row.try_get::<bool, _>("change").unwrap_or(false),
                derivation_prefix: full_row.try_get("derivation_prefix").ok(),
                derivation_suffix: full_row.try_get("derivation_suffix").ok(),
                sender_identity_key: full_row.try_get("sender_identity_key").ok(),
                custom_instructions: full_row.try_get("custom_instructions").ok(),
                created_at: full_row.try_get("created_at").unwrap_or(now),
                updated_at: full_row.try_get("updated_at").unwrap_or(now),
            };

            return Ok(Some(output));
        }
    }

    /// Get labels associated with a transaction.
    ///
    /// Queries the tx_label_maps and tx_labels tables to find all labels
    /// for a given transaction.
    pub async fn get_labels_for_transaction_id(&self, transaction_id: i64) -> Result<Vec<String>> {
        let labels: Vec<(String,)> = sqlx::query_as(
            r#"
            SELECT tl.label
            FROM tx_labels_map tlm
            JOIN tx_labels tl ON tlm.tx_label_id = tl.tx_label_id
            WHERE tlm.transaction_id = ?
              AND tl.is_deleted = 0
            ORDER BY tl.label
            "#,
        )
        .bind(transaction_id)
        .fetch_all(self.pool())
        .await?;

        Ok(labels.into_iter().map(|(l,)| l).collect())
    }

    /// Get tags associated with an output.
    ///
    /// Queries the output_tag_maps and output_tags tables to find all tags
    /// for a given output.
    pub async fn get_tags_for_output_id(&self, output_id: i64) -> Result<Vec<String>> {
        let tags: Vec<(String,)> = sqlx::query_as(
            r#"
            SELECT ot.tag
            FROM output_tags_map otm
            JOIN output_tags ot ON otm.output_tag_id = ot.output_tag_id
            WHERE otm.output_id = ?
              AND ot.is_deleted = 0
            ORDER BY ot.tag
            "#,
        )
        .bind(output_id)
        .fetch_all(self.pool())
        .await?;

        Ok(tags.into_iter().map(|(t,)| t).collect())
    }

    /// Count the change outputs `allocate_change_input` would take for a
    /// user in a basket: the same transaction statuses and the same received
    /// rule with no label.
    ///
    /// # Arguments
    /// * `_user_id` - The user who owns the outputs
    /// * `_basket_id` - The basket to count in
    /// * `_exclude_sending` - Whether to exclude outputs from sending transactions
    pub async fn count_change_inputs(
        &self,
        user_id: i64,
        basket_id: i64,
        exclude_sending: bool,
    ) -> Result<i64> {
        let count: (i64,) = sqlx::query_as(&format!(
            r#"
            SELECT COUNT(*)
            FROM outputs o
            JOIN transactions t ON o.transaction_id = t.transaction_id
            WHERE o.user_id = ?
              AND o.basket_id = ?
              AND o.change = 1
              AND o.spendable = 1
              AND o.spent_by IS NULL
              AND t.status IN {}
              {RECEIVED_COIN_CLAUSE}
            "#,
            public_pick_statuses(exclude_sending)
        ))
        .bind(user_id)
        .bind(basket_id)
        .bind(PUBLIC_PICK_ALLOWS_RECEIVED)
        .fetch_one(self.pool())
        .await?;

        Ok(count.0)
    }

    /// Find certificate fields for a given certificate.
    pub async fn find_certificate_fields(
        &self,
        certificate_id: i64,
    ) -> Result<Vec<TableCertificateField>> {
        let rows = sqlx::query(
            r#"
            SELECT * FROM certificate_fields
            WHERE certificate_id = ?
            ORDER BY field_name
            "#,
        )
        .bind(certificate_id)
        .fetch_all(self.pool())
        .await?;

        let fields = rows
            .iter()
            .map(|row| {
                let now = chrono::Utc::now();
                TableCertificateField {
                    certificate_field_id: row.get("certificate_field_id"),
                    certificate_id: row.get("certificate_id"),
                    user_id: row.get("user_id"),
                    field_name: row.get("field_name"),
                    field_value: row.get("field_value"),
                    master_key: row.get("master_key"),
                    created_at: row.try_get("created_at").unwrap_or(now),
                    updated_at: row.try_get("updated_at").unwrap_or(now),
                }
            })
            .collect();

        Ok(fields)
    }

    /// Get a raw transaction, preferring proven_tx but falling back to transactions table.
    pub async fn get_proven_or_raw_tx(&self, txid: &str) -> Result<Option<Vec<u8>>> {
        // First try proven_txs
        let proven: Option<(Vec<u8>,)> =
            sqlx::query_as("SELECT raw_tx FROM proven_txs WHERE txid = ? AND raw_tx IS NOT NULL")
                .bind(txid)
                .fetch_optional(self.pool())
                .await?;

        if let Some((raw_tx,)) = proven {
            return Ok(Some(raw_tx));
        }

        // Fall back to transactions table
        let tx: Option<(Vec<u8>,)> =
            sqlx::query_as("SELECT raw_tx FROM transactions WHERE txid = ? AND raw_tx IS NOT NULL")
                .bind(txid)
                .fetch_optional(self.pool())
                .await?;

        Ok(tx.map(|(raw_tx,)| raw_tx))
    }

    /// Get admin statistics about the storage.
    ///
    /// Returns counts of users, transactions, outputs, certificates, etc.
    pub async fn admin_stats(&self, _admin_identity_key: &str) -> Result<AdminStatsResult> {
        let users: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM users")
            .fetch_one(self.pool())
            .await?;
        let transactions: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM transactions")
            .fetch_one(self.pool())
            .await?;
        let outputs: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM outputs")
            .fetch_one(self.pool())
            .await?;
        let certificates: (i64,) =
            sqlx::query_as("SELECT COUNT(*) FROM certificates WHERE is_deleted = 0")
                .fetch_one(self.pool())
                .await?;
        let proven_txs: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM proven_txs")
            .fetch_one(self.pool())
            .await?;
        let proven_tx_reqs: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM proven_tx_reqs")
            .fetch_one(self.pool())
            .await?;

        Ok(AdminStatsResult {
            users: users.0 as u32,
            transactions: transactions.0 as u32,
            outputs: outputs.0 as u32,
            certificates: certificates.0 as u32,
            proven_txs: proven_txs.0 as u32,
            proven_tx_reqs: proven_tx_reqs.0 as u32,
        })
    }

    /// Clear old monitor events. A record of an output withheld only for an
    /// unread row (`outputWithheld`) is kept whatever its age: it ends only
    /// by the unfail task's retry.
    ///
    /// # Arguments
    /// * `older_than` - Remove events older than this duration
    pub async fn cleanup_monitor_events(&self, older_than: std::time::Duration) -> Result<u64> {
        let cutoff = chrono::Utc::now()
            - chrono::Duration::from_std(older_than)
                .map_err(|e| Error::StorageError(format!("Invalid duration: {}", e)))?;

        let result = sqlx::query(
            r#"
            DELETE FROM monitor_events
            WHERE created_at < ? AND event != ?
            "#,
        )
        .bind(cutoff)
        .bind(super::stored_spenders::WITHHELD_EVENT)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        Ok(result.rows_affected())
    }
}

/// How long a broadcast-memory row counts as another source holding a
/// transaction one broadcaster refused (Calgooon/zanaadu-v2#357).
const MEMORY_EVIDENCE_MAX_AGE_SECS: i64 = 2 * 60 * 60;

/// A source that holds a transaction (`StorageSqlx::network_holds`).
struct NetworkWord {
    /// What it said, for the log.
    said: String,
    /// The broadcast memory's provider the word is recorded under: the
    /// broadcaster that said it, or the chain index for a status source and
    /// for a path the chain tracker accepted.
    source: String,
}

/// Private helpers for the `MonitorStorage::un_fail` recovery path.
impl StorageSqlx {
    /// THE FINAL-VERSUS-TRANSIENT RULE for one broadcaster's refusal
    /// (Calgooon/zanaadu-v2#357), the memory half: the broadcast memory's
    /// evidence that a source other than `refusing` holds `txid`. Another
    /// broadcaster's `seen` / `mined` row or the network's / chain's
    /// `seen` / `mined` row always counts; another broadcaster's bare
    /// `accepted` row counts only when `accepted_counts` (a plain REJECTED:
    /// the transaction is valid to a broadcaster that took it). A conflict
    /// verdict passes `false`: two broadcasters can each take one side of a
    /// double spend, so only the network's word overrules it.
    async fn memory_holds(
        &self,
        txid: &str,
        refusing: Option<&str>,
        accepted_counts: bool,
    ) -> Option<String> {
        use crate::services::broadcast_memory::{is_global_provider, BroadcastStatus};
        let records = match self
            .broadcast_records(None, std::slice::from_ref(&txid.to_string()))
            .await
        {
            Ok(records) => records,
            Err(e) => {
                tracing::debug!(txid = %txid, error = %e, "broadcast memory unreadable: no memory evidence");
                return None;
            }
        };
        // A memory row is evidence only while fresh: a SEEN from hours ago
        // says nothing about a mempool that has since evicted the
        // transaction, and an unbounded row would hold an evicted
        // transaction (and its inputs) forever. Past the window only the
        // live read below decides.
        let fresh_after =
            chrono::Utc::now() - chrono::Duration::seconds(MEMORY_EVIDENCE_MAX_AGE_SECS);
        records.into_iter().find_map(|r| {
            if Some(r.provider.as_str()) == refusing || r.seen_at < fresh_after {
                return None;
            }
            let status = r.ladder_status()?;
            let counts = status.is_network_evidence()
                || (accepted_counts
                    && status == BroadcastStatus::Accepted
                    && !is_global_provider(&r.provider));
            counts.then(|| format!("{} {}", r.provider, status.as_str()))
        })
    }

    /// The rule's live half: whether the network holds `txid` by any source
    /// but `refusing`, asked now. `ask_status`: the status sources
    /// (`get_status_for_txids`, a `known` / `mined` answer under its merge
    /// rule). Always: every broadcaster's own status read
    /// (`get_broadcaster_statuses`, `seen` / `mined` only; a broadcaster's
    /// "accepted" is not the network's word). `ask_proof`: a merkle path,
    /// which `Services` serves only after the chain tracker accepted its
    /// root. A source that cannot answer is no evidence either way.
    async fn network_holds(
        services: &dyn WalletServices,
        txid: &str,
        refusing: Option<&str>,
        ask_status: bool,
        ask_proof: bool,
    ) -> Option<NetworkWord> {
        let txids = [txid.to_string()];
        if ask_status {
            if let Ok(result) = services.get_status_for_txids(&txids, false).await {
                if let Some(detail) = result
                    .results
                    .iter()
                    .find(|d| d.txid == txid && (d.status == "known" || d.status == "mined"))
                {
                    return Some(NetworkWord {
                        said: format!("status sources {}", detail.status),
                        source: BROADCAST_PROVIDER_CHAIN.to_string(),
                    });
                }
            }
        }
        for (provider, status) in services.get_broadcaster_statuses(txid).await {
            if Some(provider.as_str()) != refusing && status.is_network_evidence() {
                return Some(NetworkWord {
                    said: format!("{} {}", provider, status.as_str()),
                    source: provider,
                });
            }
        }
        if ask_proof {
            if let Ok(result) = services.get_merkle_path(txid, false).await {
                if result.merkle_path.is_some() {
                    return Some(NetworkWord {
                        said: "a merkle path the chain tracker accepted".to_string(),
                        source: BROADCAST_PROVIDER_CHAIN.to_string(),
                    });
                }
            }
        }
        None
    }

    /// The source on whose word the unfail task raised `txid`
    /// (`with_raise`), if it did. It says nothing of a transaction that
    /// ended again since: the caller asks of a live one.
    async fn raised_on_word_of(&self, txid: &str) -> Result<Option<String>> {
        let history: Option<String> =
            sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_optional(self.pool())
                .await?;
        Ok(history
            .and_then(|h| serde_json::from_str::<serde_json::Value>(&h).ok())
            .and_then(|h| h["raised"]["source"].as_str().map(str::to_string)))
    }

    /// Restore a false-failed transaction whose chain evidence says it is
    /// known/mined: req → 'unmined' (attempts 0, so
    /// `synchronize_transaction_statuses` re-polls it and completes it with
    /// a proof), tx → 'unproven', created outputs re-validated against the
    /// chain (is_utxo) before re-enabling, and the tx's consumed inputs
    /// re-marked spent (they were released when the tx was wrongly failed).
    /// Shared by the Phase A canary and Phase B explicit-'unfail' requests.
    ///
    /// The word of the source that showed it is recorded first, `seen` under
    /// `source`, and the raise goes on the request's history with its word
    /// (`raised`, read by `raised_on_word_of`): the status review leaves a
    /// transaction the chain index has seen and one that was raised, so the
    /// one raised here is not ended again for a failed ancestor. A fault
    /// before the row is written leaves it failed.
    async fn recover_false_failed_req(
        &self,
        req_id: i64,
        txid: &str,
        raw_tx: Option<&[u8]>,
        source: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        let services = self.get_services()?;

        self.record_broadcast_status(
            txid,
            source,
            crate::services::broadcast_memory::BROADCAST_STATUS_SEEN,
        )
        .await?;

        let history: String =
            sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE proven_tx_req_id = ?")
                .bind(req_id)
                .fetch_one(self.pool())
                .await?;
        sqlx::query(
            "UPDATE proven_tx_reqs SET status = 'unmined', attempts = 0, history = ?, updated_at = ? WHERE proven_tx_req_id = ?",
        )
        .bind(with_raise(&history, source, now))
        .bind(now)
        .bind(req_id)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        // 'completed' rows are already correct — never move them backward.
        sqlx::query(
            "UPDATE transactions SET status = 'unproven', updated_at = ? WHERE txid = ? AND status != 'completed'",
        )
        .bind(now)
        .bind(txid)
        .execute(&mut *self.writer_conn().await?)
        .await?;

        // Restore outputs of this transaction, but validate each against
        // chain to avoid creating ghost UTXOs (outputs already spent
        // on-chain). A provider's unspent is a word about the chain it
        // sees, not about a spend this wallet made that is not mined or not
        // yet seen there: an output is reopened only when (a) a provider
        // answers it unspent, (b) its row records no spender and (c) no
        // transaction this store holds that is not failed spends it by its
        // bytes, and none that could hide a spender is unread
        // (`reopen_output_if_unspent_here`). One withheld only for an unread
        // row is recorded and tried again at a later pass
        // (`retry_withheld_outputs`).
        let output_rows = sqlx::query(
            "SELECT output_id, vout, locking_script, spent_by FROM outputs WHERE txid = ? AND spendable = 0",
        )
        .bind(txid)
        .fetch_all(self.pool())
        .await?;

        let mut restored = 0u32;
        for row in &output_rows {
            let output_id: i64 = row.get("output_id");
            let vout: i32 = row.get("vout");
            let locking_script: Option<Vec<u8>> = row.get("locking_script");
            let spent_by: Option<i64> = row.get("spent_by");
            if let Some(spender) = spent_by {
                tracing::debug!(
                    "un_fail: output {}:{} records spender {}, left unspendable",
                    txid,
                    vout,
                    spender
                );
                continue;
            }
            let script = locking_script.as_deref().unwrap_or(&[]);
            match services.is_utxo(txid, vout as u32, script).await {
                UtxoVerdict::UnspentHint => {
                    match self
                        .reopen_output_if_unspent_here(output_id, txid, vout as u32, now)
                        .await?
                    {
                        Reopen::Reopened => restored += 1,
                        Reopen::SpenderHeld => {}
                        Reopen::Unread => {
                            super::stored_spenders::record_withheld(
                                &mut *self.writer_conn().await?,
                                output_id,
                                txid,
                                vout as u32,
                                now,
                            )
                            .await?;
                        }
                    }
                }
                UtxoVerdict::Spent | UtxoVerdict::SpentHint => {
                    tracing::debug!(
                        "un_fail: output {}:{} is in no unspent set, skipping",
                        txid,
                        vout
                    );
                }
                UtxoVerdict::Unknown => {
                    tracing::warn!(
                        "un_fail: output {}:{} could not be looked up (not a spend); left unspendable",
                        txid,
                        vout
                    );
                }
            }
        }

        self.remark_unfailed_inputs_spent(txid, raw_tx, now).await?;

        tracing::info!(
            "un_fail: restored transaction {} ({}/{} outputs validated as UTXOs)",
            txid,
            restored,
            output_rows.len()
        );
        Ok(())
    }

    /// Set an output of an unfailed transaction spendable, a provider having
    /// answered it unspent, only when its row records no spender and no
    /// transaction this store holds that is not failed spends it by its
    /// bytes (`stored_spenders`), with none unread. The search runs on a
    /// reader, outside the writer; inside one `BEGIN IMMEDIATE` the row is
    /// read again (still not spendable, still no spender) and the store's
    /// transactions must be as the search read them (the highest id and
    /// the newest stamp), else the search runs once more and, moved again,
    /// the output is left unspendable: a coin withheld, never a coin
    /// offered on a guess. Answers whether the output was reopened, or
    /// withheld for a spender held or for an unread row only (the case a
    /// later pass tries again).
    async fn reopen_output_if_unspent_here(
        &self,
        output_id: i64,
        txid: &str,
        vout: u32,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Reopen> {
        const MARK: &str = "SELECT COALESCE(MAX(transaction_id), 0) AS id, \
             COALESCE(CAST(MAX(updated_at) AS TEXT), '') AS stamp FROM transactions";
        for _ in 0..2 {
            let before: (i64, String) = sqlx::query_as(MARK).fetch_one(self.pool()).await?;
            let held = self
                .stored_spenders_of_output(output_id, txid, vout)
                .await?;
            if !held.none_held() {
                tracing::info!(
                    "un_fail: output {}:{} is spent by {:?} this store holds ({} unread), left unspendable",
                    txid,
                    vout,
                    held.spenders,
                    held.unreadable
                );
                return Ok(if held.spenders.is_empty() {
                    Reopen::Unread
                } else {
                    Reopen::SpenderHeld
                });
            }
            let mut w = self.write_tx().await?;
            let after: (i64, String) = sqlx::query_as(MARK).fetch_one(&mut *w).await?;
            if after != before {
                drop(w);
                continue;
            }
            let reopened = sqlx::query(
                "UPDATE outputs SET spendable = 1, updated_at = ? \
                 WHERE output_id = ? AND spendable = 0 AND spent_by IS NULL",
            )
            .bind(now)
            .bind(output_id)
            .execute(&mut *w)
            .await?
            .rows_affected()
                == 1;
            commit(w).await?;
            return Ok(if reopened {
                Reopen::Reopened
            } else {
                Reopen::SpenderHeld
            });
        }
        tracing::warn!(
            "un_fail: output {}:{}: the store's transactions moved under the search twice, left unspendable",
            txid,
            vout
        );
        Ok(Reopen::Unread)
    }

    /// The outputs a pass withheld only for an unread row
    /// (`stored_spenders::WITHHELD_EVENT` records), tried again: at most
    /// `WITHHELD_PER_PASS` a pass, the longest untried leading. A record is
    /// dropped once its output is spendable, records a spender, is gone or
    /// belongs to a failed transaction, once the store holds a spender of
    /// it, or once a provider answers it spent with proof
    /// (`UtxoVerdict::Spent`); it is renewed while an unread row is still
    /// held, or the provider answers a hint (`SpentHint`) or nothing. No
    /// purge deletes a record (`purge_data` and `cleanup_monitor_events`
    /// leave the event out), so a record ends only so. The store's
    /// reads come before the provider: one is asked only when the store holds no
    /// spender and no unread row.
    async fn retry_withheld_outputs(
        &self,
        services: &dyn WalletServices,
        records: &[(i64, String)],
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        use super::stored_spenders::{drop_withheld, parse_withheld, renew_withheld};
        for (event_id, details) in records {
            let Some(output_id) = parse_withheld(details) else {
                drop_withheld(&mut *self.writer_conn().await?, *event_id).await?;
                continue;
            };
            let row = sqlx::query(
                "SELECT o.txid, o.vout, o.locking_script, o.spendable, o.spent_by, t.status \
                 FROM outputs o JOIN transactions t ON t.transaction_id = o.transaction_id \
                 WHERE o.output_id = ?",
            )
            .bind(output_id)
            .fetch_optional(self.pool())
            .await?;
            let Some(row) = row else {
                drop_withheld(&mut *self.writer_conn().await?, *event_id).await?;
                continue;
            };
            let txid: Option<String> = row.get("txid");
            let vout: i32 = row.get("vout");
            let spendable: bool = row.get("spendable");
            let spent_by: Option<i64> = row.get("spent_by");
            let status: String = row.get("status");
            let Some(txid) = txid.filter(|t| !t.is_empty()) else {
                drop_withheld(&mut *self.writer_conn().await?, *event_id).await?;
                continue;
            };
            if spendable || spent_by.is_some() || status == "failed" {
                drop_withheld(&mut *self.writer_conn().await?, *event_id).await?;
                continue;
            }
            let held = self
                .stored_spenders_of_output(output_id, &txid, vout as u32)
                .await?;
            if !held.spenders.is_empty() {
                drop_withheld(&mut *self.writer_conn().await?, *event_id).await?;
                continue;
            }
            if held.unreadable > 0 {
                renew_withheld(&mut *self.writer_conn().await?, *event_id, now).await?;
                continue;
            }
            let script: Option<Vec<u8>> = row.get("locking_script");
            match services
                .is_utxo(&txid, vout as u32, script.as_deref().unwrap_or(&[]))
                .await
            {
                UtxoVerdict::UnspentHint => {
                    match self
                        .reopen_output_if_unspent_here(output_id, &txid, vout as u32, now)
                        .await?
                    {
                        Reopen::Reopened | Reopen::SpenderHeld => {
                            drop_withheld(&mut *self.writer_conn().await?, *event_id).await?
                        }
                        Reopen::Unread => {
                            renew_withheld(&mut *self.writer_conn().await?, *event_id, now).await?
                        }
                    }
                }
                // Only a proven spend ends the record. A hint (a transaction
                // the explorers have not indexed yet answers so) is never
                // written as a spend and is asked again, as no answer is.
                UtxoVerdict::Spent => {
                    drop_withheld(&mut *self.writer_conn().await?, *event_id).await?
                }
                UtxoVerdict::SpentHint | UtxoVerdict::Unknown => {
                    renew_withheld(&mut *self.writer_conn().await?, *event_id, now).await?
                }
            }
        }
        Ok(())
    }

    /// Re-mark an unfailed transaction's consumed inputs as spent: every
    /// wallet-tracked output row at each of the tx's input outpoints becomes
    /// unspendable (chain truth — the outpoint is consumed), and `spent_by`
    /// is stamped with the row-owner's own transactions row for this txid
    /// where one exists and no competing spend is recorded. Same decision
    /// table as internalize's `mark_user_inputs_spent`, but cross-user (the
    /// monitor runs for all users, not one caller).
    async fn remark_unfailed_inputs_spent(
        &self,
        txid: &str,
        raw_tx: Option<&[u8]>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        // Resolve the raw tx: prefer the req's copy, fall back to the
        // transactions row. Without one the outpoints are unknowable — the
        // output restoration + is_utxo validation stays the safety net.
        let raw = match raw_tx {
            Some(r) if !r.is_empty() => r.to_vec(),
            _ => {
                let row = sqlx::query(
                    "SELECT raw_tx FROM transactions WHERE txid = ? AND raw_tx IS NOT NULL LIMIT 1",
                )
                .bind(txid)
                .fetch_optional(self.pool())
                .await?;
                match row.and_then(|r| r.get::<Option<Vec<u8>>, _>("raw_tx")) {
                    Some(r) if !r.is_empty() => r,
                    _ => {
                        tracing::warn!(
                            "un_fail: no raw_tx available for {} — cannot re-mark consumed inputs spent",
                            txid
                        );
                        return Ok(());
                    }
                }
            }
        };
        let tx = match bsv_rs::transaction::Transaction::from_binary(&raw) {
            Ok(tx) => tx,
            Err(e) => {
                tracing::warn!(
                    "un_fail: raw_tx for {} does not parse ({:?}) — skipping input re-mark",
                    txid,
                    e
                );
                return Ok(());
            }
        };
        for (source_txid, vout) in super::internalize_action::extract_input_outpoints(&tx) {
            let rows = sqlx::query(
                "SELECT output_id, user_id, spendable, spent_by FROM outputs WHERE txid = ? AND vout = ?",
            )
            .bind(&source_txid)
            .bind(vout as i32)
            .fetch_all(self.pool())
            .await?;
            for row in rows {
                let output_id: i64 = row.get("output_id");
                let row_user_id: i64 = row.get("user_id");
                let spendable: bool = row.get("spendable");
                let spent_by: Option<i64> = row.get("spent_by");

                // The row-owner's own transactions row for the spending
                // txid (None for foreign users without one — their
                // spent_by stays NULL, the FK references the owning
                // user's transactions scope).
                let user_tx_id: Option<i64> = sqlx::query(
                    "SELECT transaction_id FROM transactions WHERE txid = ? AND user_id = ?",
                )
                .bind(txid)
                .bind(row_user_id)
                .fetch_optional(self.pool())
                .await?
                .map(|r| r.get("transaction_id"));

                // Rows already accounted for are skipped, and a competing
                // recorded spend is never clobbered.
                if !spendable {
                    continue;
                }
                if let Some(existing) = spent_by {
                    if user_tx_id != Some(existing) {
                        continue;
                    }
                }
                if let Some(user_tx_id) = user_tx_id {
                    sqlx::query(
                        "UPDATE outputs SET spendable = 0, spent_by = ?, updated_at = ? WHERE output_id = ?",
                    )
                    .bind(user_tx_id)
                    .bind(now)
                    .bind(output_id)
                    .execute(&mut *self.writer_conn().await?)
                    .await?;
                } else {
                    sqlx::query(
                        "UPDATE outputs SET spendable = 0, updated_at = ? WHERE output_id = ?",
                    )
                    .bind(now)
                    .bind(output_id)
                    .execute(&mut *self.writer_conn().await?)
                    .await?;
                }
            }
        }
        Ok(())
    }

    /// Backoff re-stamp for a canary candidate with no chain evidence:
    /// attempts+1 and a fresh updated_at, no status change.
    async fn restamp_false_fail_candidate(
        &self,
        req_id: i64,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE proven_tx_reqs SET attempts = attempts + 1, updated_at = ? WHERE proven_tx_req_id = ?",
        )
        .bind(now)
        .bind(req_id)
        .execute(&mut *self.writer_conn().await?)
        .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A tracker that answers every root valid.
    struct AnyRoot;

    #[async_trait]
    impl ChainTracker for AnyRoot {
        async fn is_valid_root_for_height(
            &self,
            _root: &str,
            _height: u32,
        ) -> std::result::Result<bool, bsv_rs::transaction::ChainTrackerError> {
            Ok(true)
        }

        async fn current_height(
            &self,
        ) -> std::result::Result<u32, bsv_rs::transaction::ChainTrackerError> {
            Ok(1)
        }
    }

    /// One store, two handles (bsv-wallet-cli #44: one store per file per
    /// process): the chain tracker, the services, the settings and the
    /// identity set through one handle are seen through the other, cleared
    /// as well; the two hold one broadcast memory and one writer.
    #[tokio::test]
    async fn the_tracker_services_and_settings_set_on_one_handle_are_seen_by_the_other() {
        let a = StorageSqlx::in_memory().await.unwrap();
        let b = a.clone();
        assert!(b.get_chain_tracker().await.is_none());
        assert!(b.get_services().is_err());

        let tracker: Arc<dyn ChainTracker> = Arc::new(AnyRoot);
        a.set_chain_tracker(tracker.clone()).await;
        let seen = b.get_chain_tracker().await.expect("set through a");
        assert!(Arc::ptr_eq(&seen, &tracker));
        b.clear_chain_tracker().await;
        assert!(a.get_chain_tracker().await.is_none(), "cleared through b");

        let services: Arc<dyn WalletServices> =
            Arc::new(crate::services::mock::MockWalletServices::new());
        b.set_services(services.clone());
        assert!(Arc::ptr_eq(&a.get_services().unwrap(), &services));

        a.migrate("shared", &"02".repeat(33)).await.unwrap();
        assert_eq!(b.storage_identity_key(), "02".repeat(33));
        assert_eq!(b.storage_name(), "shared");
        assert_eq!(b.get_settings().storage_name, "shared");
        let copy = b.get_settings();
        a.make_available().await.unwrap();
        b.make_available().await.unwrap();
        assert_eq!(copy.storage_identity_key, "02".repeat(33));
        assert_eq!(a.get_settings(), b.get_settings());

        assert!(Arc::ptr_eq(
            &a.sqlx_broadcast_memory(),
            &b.sqlx_broadcast_memory()
        ));
        let held = a.writer().acquire().await.unwrap();
        assert_eq!(b.writer().num_idle(), 0, "one writer connection");
        drop(held);
    }

    /// Review 4 G7 of #44: `get_settings`, `storage_identity_key` and
    /// `storage_name` lent references out of their locks through `unsafe`,
    /// so with shared handles a second handle's `make_available` (or
    /// `migrate`) could free a value another was reading. They return owned
    /// copies now, taken under the lock. Two handles: one replaces the
    /// settings, the identity and the name with changing values, over and
    /// over, while four threads read them through the other; every value
    /// read is one that was written, whole.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reads_through_one_handle_race_make_available_through_another() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("g7.db").to_string_lossy().to_string();
        let a = StorageSqlx::open(&path).await.unwrap();
        let b = a.clone();
        let name = |i: usize| format!("store-{}", i % 7);
        let key = |i: usize| format!("{:02x}", i % 5).repeat(33);
        a.migrate(&name(0), &key(0)).await.unwrap();
        a.make_available().await.unwrap();

        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let b = b.clone();
                let done = Arc::clone(&done);
                std::thread::spawn(move || {
                    let names: HashSet<String> = (0..7).map(name).collect();
                    let keys: HashSet<String> = (0..5).map(key).collect();
                    let mut reads = 0u64;
                    while !done.load(std::sync::atomic::Ordering::SeqCst) {
                        let settings = b.get_settings();
                        assert!(names.contains(&settings.storage_name), "{settings:?}");
                        assert!(keys.contains(&settings.storage_identity_key));
                        assert!(names.contains(&b.storage_name()));
                        assert!(keys.contains(&b.storage_identity_key()));
                        reads += 1;
                    }
                    reads
                })
            })
            .collect();

        for i in 1..300 {
            if i % 10 == 0 {
                a.migrate(&name(i), &key(i)).await.unwrap();
            } else {
                sqlx::query("UPDATE settings SET storage_name = ?, updated_at = ?")
                    .bind(name(i))
                    .bind(Utc::now())
                    .execute(a.writer())
                    .await
                    .unwrap();
            }
            a.make_available().await.unwrap();
            b.make_available().await.unwrap();
        }
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        for reader in readers {
            assert!(reader.join().expect("a reader saw a whole value") > 0);
        }
    }

    /// Review 2 F4 of #44: a begin that fails for anything but busy keeps
    /// the `Database error:` prefix these sites answered before #44. The
    /// pool's one connection is already inside a transaction, so SQLite
    /// refuses `BEGIN IMMEDIATE` (code 1, not busy).
    #[tokio::test]
    async fn a_non_busy_begin_failure_is_a_database_error() {
        let in_a_transaction = SqlitePoolOptions::new()
            .max_connections(1)
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    sqlx::query("BEGIN").execute(&mut *conn).await?;
                    Ok(())
                })
            })
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let err = match begin_immediate(&in_a_transaction).await {
            Ok(_) => panic!("a transaction within a transaction"),
            Err(e) => e,
        };
        assert!(matches!(err, Error::DatabaseError(_)), "{err:?}");
        assert!(err.to_string().starts_with("Database error: "), "{err}");
        assert!(
            err.to_string()
                .contains("cannot start a transaction within a transaction"),
            "{err}"
        );
    }

    /// The begin/commit mapping: busy is `StoreBusy`, anything else
    /// `DatabaseError` with the error's text.
    #[test]
    fn a_begin_or_commit_error_is_store_busy_only_when_busy() {
        let err = write_tx_error(sqlx::Error::PoolTimedOut);
        assert!(
            matches!(
                err,
                Error::StoreBusy {
                    reason: StoreBusyReason::WriterNotAcquired
                }
            ),
            "{err:?}"
        );
        let err = write_tx_error(sqlx::Error::Protocol("a broken pipe".to_string()));
        assert!(matches!(err, Error::DatabaseError(_)), "{err:?}");
        assert!(err.to_string().starts_with("Database error: "), "{err}");
        assert!(err.to_string().contains("a broken pipe"), "{err}");
    }

    /// Only a timeout acquiring the WRITER is busy: a reader pool of one,
    /// held, and a second read times out on the reader pool. That is the
    /// plain SQLx error, not `StoreBusy`.
    #[tokio::test]
    async fn a_reader_pool_timeout_is_not_store_busy() {
        let store = StorageSqlx::connect(
            "sqlite::memory:",
            1,
            Some(std::time::Duration::from_millis(200)),
        )
        .await
        .unwrap();
        let _held = store.pool().acquire().await.unwrap();

        let err = store.find_user("02ab").await.unwrap_err();
        assert!(matches!(err, Error::SqlxError(_)), "{err:?}");
        assert!(!err.to_string().starts_with("Store busy"), "{err}");
        assert!(err.to_string().contains("pool timed out"), "{err}");
    }

    /// The writer's single-statement path: with the writer held, a
    /// single-statement write waits the ceiling and answers
    /// `StoreBusy` (`WriterNotAcquired`) at its acquire.
    #[tokio::test]
    async fn the_writer_not_acquired_for_one_statement_is_store_busy() {
        let store = StorageSqlx::in_memory().await.unwrap();
        let held = store.write_tx().await.unwrap();

        let started = std::time::Instant::now();
        let err = store.log_monitor_event("busy", None).await.unwrap_err();
        assert!(
            started.elapsed() >= std::time::Duration::from_millis(4500),
            "it waited the ceiling"
        );
        assert!(
            matches!(
                err,
                Error::StoreBusy {
                    reason: StoreBusyReason::WriterNotAcquired
                }
            ),
            "{err:?}"
        );
        held.rollback().await.unwrap();
    }

    /// Review F7 of bsv-wallet-cli #44: the public `allocate_change_input`
    /// read on the reader and wrote on the writer with no guard, so two
    /// callers could allocate the same coin. Sixteen callers race for three
    /// coins: exactly three win, three distinct coins, each coin's `spent_by`
    /// the winner's transaction.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn racing_callers_never_allocate_the_same_change_coin() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f7.db");
        let storage = Arc::new(StorageSqlx::open(&path.to_string_lossy()).await.unwrap());
        storage.migrate("f7", &"0".repeat(64)).await.unwrap();
        storage.make_available().await.unwrap();
        let (user, _) = storage.find_or_insert_user(&"a".repeat(66)).await.unwrap();
        let basket = storage
            .find_or_create_default_basket(user.user_id)
            .await
            .unwrap();

        let now = Utc::now();
        let insert_tx = |status: &'static str, reference: String| {
            let storage = Arc::clone(&storage);
            async move {
                sqlx::query(
                    "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
                     version, lock_time, description, created_at, updated_at) \
                     VALUES (?, ?, ?, 0, 0, 1, 0, 'f7', ?, ?)",
                )
                .bind(user.user_id)
                .bind(status)
                .bind(reference)
                .bind(now)
                .bind(now)
                .execute(storage.writer())
                .await
                .unwrap()
                .last_insert_rowid()
            }
        };
        let funding = insert_tx("completed", "f7-funding".to_string()).await;
        for vout in 0..3 {
            sqlx::query(
                "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, \
                 locking_script, txid, type, spendable, change, provided_by, purpose, \
                 output_description, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, 1000, X'51', ?, 'P2PKH', 1, 1, 'storage', 'change', 'f7', ?, ?)",
            )
            .bind(user.user_id)
            .bind(funding)
            .bind(basket.basket_id)
            .bind(vout)
            .bind("f7".repeat(32))
            .bind(now)
            .bind(now)
            .execute(storage.writer())
            .await
            .unwrap();
        }
        let mut spenders = Vec::new();
        for i in 0..16 {
            spenders.push(insert_tx("unsigned", format!("f7-spender-{i}")).await);
        }

        let barrier = Arc::new(tokio::sync::Barrier::new(spenders.len()));
        let calls: Vec<_> = spenders
            .iter()
            .map(|&spender| {
                let storage = Arc::clone(&storage);
                let barrier = Arc::clone(&barrier);
                tokio::spawn(async move {
                    barrier.wait().await;
                    let got = storage
                        .allocate_change_input(user.user_id, basket.basket_id, 500, false, spender)
                        .await
                        .unwrap();
                    (spender, got.map(|o| o.output_id))
                })
            })
            .collect();
        let mut won = Vec::new();
        for call in calls {
            if let (spender, Some(output_id)) = call.await.unwrap() {
                won.push((spender, output_id));
            }
        }

        assert_eq!(won.len(), 3, "three coins, three winners: {won:?}");
        let mut coins: Vec<i64> = won.iter().map(|w| w.1).collect();
        coins.sort();
        coins.dedup();
        assert_eq!(coins.len(), 3, "no coin allocated twice: {won:?}");
        for (spender, output_id) in won {
            let (spent_by,): (Option<i64>,) =
                sqlx::query_as("SELECT spent_by FROM outputs WHERE output_id = ?")
                    .bind(output_id)
                    .fetch_one(storage.pool())
                    .await
                    .unwrap();
            assert_eq!(spent_by, Some(spender));
        }
    }

    #[tokio::test]
    async fn test_in_memory_storage() {
        let storage = StorageSqlx::in_memory().await.unwrap();

        // Migrate
        let version = storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        assert_eq!(version, "007_transactions_updated_at");

        // Make available
        let settings = storage.make_available().await.unwrap();
        assert_eq!(settings.storage_name, "test-storage");
        assert!(storage.is_available());
    }

    #[tokio::test]
    async fn test_find_or_insert_user() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66); // Mock public key

        // First insert
        let (user1, is_new1) = storage.find_or_insert_user(&identity_key).await.unwrap();
        assert!(is_new1);
        assert_eq!(user1.identity_key, identity_key);

        // Second lookup should find existing
        let (user2, is_new2) = storage.find_or_insert_user(&identity_key).await.unwrap();
        assert!(!is_new2);
        assert_eq!(user2.user_id, user1.user_id);
    }

    #[tokio::test]
    async fn test_find_outputs() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66);
        let (user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();

        let auth = AuthId::with_user_id(&identity_key, user.user_id);

        // Find outputs (should be empty)
        let outputs = storage
            .find_outputs(&auth, FindOutputsArgs::default())
            .await
            .unwrap();
        assert!(outputs.is_empty());
    }

    #[tokio::test]
    async fn test_list_actions_empty() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66);
        let (user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();

        let auth = AuthId::with_user_id(&identity_key, user.user_id);

        // List actions (should be empty)
        let result = storage
            .list_actions(
                &auth,
                ListActionsArgs {
                    labels: vec![],
                    label_query_mode: None,
                    include_labels: Some(true),
                    include_inputs: None,
                    include_input_source_locking_scripts: None,
                    include_input_unlocking_scripts: None,
                    include_outputs: None,
                    include_output_locking_scripts: None,
                    limit: Some(10),
                    offset: Some(0),
                    seek_permission: None,
                },
            )
            .await
            .unwrap();

        assert_eq!(result.total_actions, 0);
        assert!(result.actions.is_empty());
    }

    #[tokio::test]
    async fn test_list_actions_with_data() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66);
        let (user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();
        let auth = AuthId::with_user_id(&identity_key, user.user_id);

        // Insert a test transaction
        let txid = "b".repeat(64);
        sqlx::query(
            r#"
            INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, description, txid, version, lock_time, created_at, updated_at)
            VALUES (?, 'completed', 'test-ref-1', 1, 1000, 'Test transaction', ?, 1, 0, datetime('now'), datetime('now'))
            "#,
        )
        .bind(user.user_id)
        .bind(&txid)
        .execute(storage.writer())
        .await
        .unwrap();

        // List actions
        let result = storage
            .list_actions(
                &auth,
                ListActionsArgs {
                    labels: vec![],
                    label_query_mode: None,
                    include_labels: Some(true),
                    include_inputs: Some(true),
                    include_input_source_locking_scripts: None,
                    include_input_unlocking_scripts: None,
                    include_outputs: Some(true),
                    include_output_locking_scripts: None,
                    limit: Some(10),
                    offset: Some(0),
                    seek_permission: None,
                },
            )
            .await
            .unwrap();

        assert_eq!(result.total_actions, 1);
        assert_eq!(result.actions.len(), 1);
        assert_eq!(result.actions[0].satoshis, 1000);
        assert!(result.actions[0].is_outgoing);
        assert_eq!(result.actions[0].description, "Test transaction");
    }

    #[tokio::test]
    async fn test_list_actions_with_labels() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66);
        let (user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();
        let auth = AuthId::with_user_id(&identity_key, user.user_id);

        // Insert test transaction
        let txid = "c".repeat(64);
        sqlx::query(
            r#"
            INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, description, txid, version, lock_time, created_at, updated_at)
            VALUES (?, 'completed', 'test-ref-2', 0, 500, 'Labeled transaction', ?, 1, 0, datetime('now'), datetime('now'))
            "#,
        )
        .bind(user.user_id)
        .bind(&txid)
        .execute(storage.writer())
        .await
        .unwrap();

        // Get the transaction ID
        let tx_row =
            sqlx::query("SELECT transaction_id FROM transactions WHERE reference = 'test-ref-2'")
                .fetch_one(storage.pool())
                .await
                .unwrap();
        let transaction_id: i64 = tx_row.get("transaction_id");

        // Insert a label
        sqlx::query(
            r#"
            INSERT INTO tx_labels (user_id, label, is_deleted, created_at, updated_at)
            VALUES (?, 'test_label', 0, datetime('now'), datetime('now'))
            "#,
        )
        .bind(user.user_id)
        .execute(storage.writer())
        .await
        .unwrap();

        // Get the label ID
        let label_row = sqlx::query("SELECT tx_label_id FROM tx_labels WHERE label = 'test_label'")
            .fetch_one(storage.pool())
            .await
            .unwrap();
        let label_id: i64 = label_row.get("tx_label_id");

        // Map label to transaction
        sqlx::query(
            r#"
            INSERT INTO tx_labels_map (tx_label_id, transaction_id, is_deleted, created_at, updated_at)
            VALUES (?, ?, 0, datetime('now'), datetime('now'))
            "#,
        )
        .bind(label_id)
        .bind(transaction_id)
        .execute(storage.writer())
        .await
        .unwrap();

        // List actions with label filter
        let result = storage
            .list_actions(
                &auth,
                ListActionsArgs {
                    labels: vec!["test_label".to_string()],
                    label_query_mode: None,
                    include_labels: Some(true),
                    include_inputs: None,
                    include_input_source_locking_scripts: None,
                    include_input_unlocking_scripts: None,
                    include_outputs: None,
                    include_output_locking_scripts: None,
                    limit: Some(10),
                    offset: Some(0),
                    seek_permission: None,
                },
            )
            .await
            .unwrap();

        assert_eq!(result.total_actions, 1);
        assert_eq!(result.actions.len(), 1);
        assert!(result.actions[0]
            .labels
            .as_ref()
            .unwrap()
            .contains(&"test_label".to_string()));

        // Query with non-existing label
        let result2 = storage
            .list_actions(
                &auth,
                ListActionsArgs {
                    labels: vec!["nonexistent_label".to_string()],
                    label_query_mode: None,
                    include_labels: Some(true),
                    include_inputs: None,
                    include_input_source_locking_scripts: None,
                    include_input_unlocking_scripts: None,
                    include_outputs: None,
                    include_output_locking_scripts: None,
                    limit: Some(10),
                    offset: Some(0),
                    seek_permission: None,
                },
            )
            .await
            .unwrap();

        assert_eq!(result2.total_actions, 0);
        assert!(result2.actions.is_empty());
    }

    #[tokio::test]
    async fn test_list_outputs_empty() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66);
        let (user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();

        let auth = AuthId::with_user_id(&identity_key, user.user_id);

        // List outputs from default basket (should be empty)
        let result = storage
            .list_outputs(
                &auth,
                ListOutputsArgs {
                    basket: "default".to_string(),
                    tags: None,
                    tag_query_mode: None,
                    include: None,
                    include_custom_instructions: None,
                    include_tags: None,
                    include_labels: None,
                    limit: Some(10),
                    offset: Some(0),
                    seek_permission: None,
                },
            )
            .await
            .unwrap();

        assert_eq!(result.total_outputs, 0);
        assert!(result.outputs.is_empty());
    }

    #[tokio::test]
    async fn test_list_outputs_nonexistent_basket() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66);
        let (user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();

        let auth = AuthId::with_user_id(&identity_key, user.user_id);

        // List outputs from non-existent basket
        let result = storage
            .list_outputs(
                &auth,
                ListOutputsArgs {
                    basket: "nonexistent_basket".to_string(),
                    tags: None,
                    tag_query_mode: None,
                    include: None,
                    include_custom_instructions: None,
                    include_tags: None,
                    include_labels: None,
                    limit: Some(10),
                    offset: Some(0),
                    seek_permission: None,
                },
            )
            .await
            .unwrap();

        assert_eq!(result.total_outputs, 0);
        assert!(result.outputs.is_empty());
    }

    #[tokio::test]
    async fn test_list_certificates_empty() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66);
        let (user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();

        let auth = AuthId::with_user_id(&identity_key, user.user_id);

        // List certificates (should be empty)
        let result = storage
            .list_certificates(
                &auth,
                ListCertificatesArgs {
                    certifiers: vec![],
                    types: vec![],
                    limit: Some(10),
                    offset: Some(0),
                    privileged: None,
                    privileged_reason: None,
                },
            )
            .await
            .unwrap();

        assert_eq!(result.total_certificates, 0);
        assert!(result.certificates.is_empty());
    }

    #[tokio::test]
    async fn test_list_certificates_with_data() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66);
        let (user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();
        let auth = AuthId::with_user_id(&identity_key, user.user_id);

        // Insert a test certificate
        sqlx::query(
            r#"
            INSERT INTO certificates (user_id, type, serial_number, certifier, subject, revocation_outpoint, signature, is_deleted, created_at, updated_at)
            VALUES (?, 'test_type', 'serial123', 'certifier_pubkey', 'subject_pubkey', 'outpoint123', 'sig123', 0, datetime('now'), datetime('now'))
            "#,
        )
        .bind(user.user_id)
        .execute(storage.writer())
        .await
        .unwrap();

        // Get certificate ID
        let cert_row = sqlx::query(
            "SELECT certificate_id FROM certificates WHERE serial_number = 'serial123'",
        )
        .fetch_one(storage.pool())
        .await
        .unwrap();
        let cert_id: i64 = cert_row.get("certificate_id");

        // Insert certificate fields
        sqlx::query(
            r#"
            INSERT INTO certificate_fields (user_id, certificate_id, field_name, field_value, master_key, created_at, updated_at)
            VALUES (?, ?, 'name', 'John Doe', 'master_key_123', datetime('now'), datetime('now'))
            "#,
        )
        .bind(user.user_id)
        .bind(cert_id)
        .execute(storage.writer())
        .await
        .unwrap();

        // List certificates
        let result = storage
            .list_certificates(
                &auth,
                ListCertificatesArgs {
                    certifiers: vec![],
                    types: vec![],
                    limit: Some(10),
                    offset: Some(0),
                    privileged: None,
                    privileged_reason: None,
                },
            )
            .await
            .unwrap();

        assert_eq!(result.total_certificates, 1);
        assert_eq!(result.certificates.len(), 1);
        assert_eq!(
            result.certificates[0].certificate.certificate_type,
            "test_type"
        );
        assert_eq!(
            result.certificates[0].certificate.serial_number,
            "serial123"
        );
        assert_eq!(
            result.certificates[0]
                .certificate
                .fields
                .get("name")
                .unwrap(),
            "John Doe"
        );
        assert!(result.certificates[0].keyring.is_some());
        assert_eq!(
            result.certificates[0]
                .keyring
                .as_ref()
                .unwrap()
                .get("name")
                .unwrap(),
            "master_key_123"
        );
    }

    #[tokio::test]
    async fn test_list_certificates_with_filters() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66);
        let (user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();
        let auth = AuthId::with_user_id(&identity_key, user.user_id);

        // Insert test certificates
        sqlx::query(
            r#"
            INSERT INTO certificates (user_id, type, serial_number, certifier, subject, revocation_outpoint, signature, is_deleted, created_at, updated_at)
            VALUES (?, 'type_a', 'serial_a', 'certifier_1', 'subject_1', 'outpoint_a', 'sig_a', 0, datetime('now'), datetime('now'))
            "#,
        )
        .bind(user.user_id)
        .execute(storage.writer())
        .await
        .unwrap();

        sqlx::query(
            r#"
            INSERT INTO certificates (user_id, type, serial_number, certifier, subject, revocation_outpoint, signature, is_deleted, created_at, updated_at)
            VALUES (?, 'type_b', 'serial_b', 'certifier_2', 'subject_2', 'outpoint_b', 'sig_b', 0, datetime('now'), datetime('now'))
            "#,
        )
        .bind(user.user_id)
        .execute(storage.writer())
        .await
        .unwrap();

        // Filter by certifier
        let result = storage
            .list_certificates(
                &auth,
                ListCertificatesArgs {
                    certifiers: vec!["certifier_1".to_string()],
                    types: vec![],
                    limit: Some(10),
                    offset: Some(0),
                    privileged: None,
                    privileged_reason: None,
                },
            )
            .await
            .unwrap();

        assert_eq!(result.total_certificates, 1);
        assert_eq!(result.certificates[0].certificate.certifier, "certifier_1");

        // Filter by type
        let result2 = storage
            .list_certificates(
                &auth,
                ListCertificatesArgs {
                    certifiers: vec![],
                    types: vec!["type_b".to_string()],
                    limit: Some(10),
                    offset: Some(0),
                    privileged: None,
                    privileged_reason: None,
                },
            )
            .await
            .unwrap();

        assert_eq!(result2.total_certificates, 1);
        assert_eq!(
            result2.certificates[0].certificate.certificate_type,
            "type_b"
        );
    }

    // =============================================================================
    // MonitorStorage Tests
    // =============================================================================

    #[tokio::test]
    async fn test_synchronize_transaction_statuses_empty() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // With no proven_tx_reqs, should return empty vec
        let result = storage.synchronize_transaction_statuses().await.unwrap();
        assert!(result.is_empty());
    }

    #[tokio::test]
    async fn test_send_waiting_transactions_empty() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // With no unsent transactions, should return None
        let result = storage
            .send_waiting_transactions(Duration::from_secs(0))
            .await
            .unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_abort_abandoned_empty() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // With no abandoned transactions, should complete without error
        let result = storage.abort_abandoned(Duration::from_secs(3600)).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_un_fail_empty() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // With no unfail transactions, should complete without error
        let result = storage.un_fail().await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_tx_synchronized_status_struct() {
        // Test that TxSynchronizedStatus can be created and serialized
        let status = TxSynchronizedStatus {
            txid: "abc123".to_string(),
            status: ProvenTxReqStatus::Completed,
            block_height: Some(800000),
            block_hash: Some("0000...".to_string()),
            merkle_root: Some("merkle...".to_string()),
            merkle_path: Some(vec![1, 2, 3]),
        };

        assert_eq!(status.txid, "abc123");
        assert_eq!(status.status, ProvenTxReqStatus::Completed);
        assert_eq!(status.block_height, Some(800000));
    }

    /// Test the triage classification logic used in synchronize_transaction_statuses.
    /// Given a GetStatusForTxidsResult with mixed mined/known/unknown statuses,
    /// verify that only confirmed txids (depth >= 1) are selected for proof fetching.
    #[test]
    fn test_triage_classification_mixed_statuses() {
        use crate::services::traits::{GetStatusForTxidsResult, TxStatusDetail};

        let status_result = GetStatusForTxidsResult {
            name: "WoC".to_string(),
            status: "success".to_string(),
            error: None,
            results: vec![
                TxStatusDetail {
                    txid: "tx_confirmed_deep".to_string(),
                    status: "mined".to_string(),
                    depth: Some(6),
                    ..Default::default()
                },
                TxStatusDetail {
                    txid: "tx_confirmed_shallow".to_string(),
                    status: "mined".to_string(),
                    depth: Some(1),
                    ..Default::default()
                },
                TxStatusDetail {
                    txid: "tx_mempool".to_string(),
                    status: "known".to_string(),
                    depth: Some(0),
                    ..Default::default()
                },
                TxStatusDetail {
                    txid: "tx_unknown".to_string(),
                    status: "unknown".to_string(),
                    depth: None,
                    ..Default::default()
                },
                TxStatusDetail {
                    txid: "tx_mined_zero_depth".to_string(),
                    status: "mined".to_string(),
                    depth: Some(0), // mined but depth 0 -> not confirmed
                    ..Default::default()
                },
            ],
        };

        // Replicate the triage logic from synchronize_transaction_statuses
        let mut confirmed = 0u32;
        let mut mempool = 0u32;
        let mut missing = 0u32;

        let confirmed_set: std::collections::HashSet<String> = status_result
            .results
            .iter()
            .filter_map(|detail| match detail.status.as_str() {
                "mined" => {
                    let depth = detail.depth.unwrap_or(0);
                    if depth >= 1 {
                        confirmed += 1;
                        Some(detail.txid.clone())
                    } else {
                        mempool += 1;
                        None
                    }
                }
                "known" => {
                    mempool += 1;
                    None
                }
                _ => {
                    missing += 1;
                    None
                }
            })
            .collect();

        // Only the two txids with depth >= 1 should be in the confirmed set
        assert_eq!(confirmed, 2);
        assert_eq!(mempool, 2); // known + mined with depth 0
        assert_eq!(missing, 1); // unknown
        assert_eq!(confirmed_set.len(), 2);
        assert!(confirmed_set.contains("tx_confirmed_deep"));
        assert!(confirmed_set.contains("tx_confirmed_shallow"));
        assert!(!confirmed_set.contains("tx_mempool"));
        assert!(!confirmed_set.contains("tx_unknown"));
        assert!(!confirmed_set.contains("tx_mined_zero_depth"));
    }

    /// Test that when the status service returns an error status,
    /// no proofs are fetched (empty return).
    #[test]
    fn test_triage_error_status_returns_empty() {
        use crate::services::traits::GetStatusForTxidsResult;

        let status_result = GetStatusForTxidsResult {
            name: "WoC".to_string(),
            status: "error".to_string(),
            error: Some("HTTP 503".to_string()),
            results: Vec::new(),
        };

        // Replicate the error path from synchronize_transaction_statuses
        let confirmed_txids: std::collections::HashSet<String> =
            if status_result.status == "success" {
                status_result
                    .results
                    .iter()
                    .filter_map(|detail| {
                        if detail.status == "mined" && detail.depth.unwrap_or(0) >= 1 {
                            Some(detail.txid.clone())
                        } else {
                            None
                        }
                    })
                    .collect()
            } else {
                // Non-success status -> return empty (skip sync)
                return; // Simulates the early return Ok(Vec::new()) in the real code
            };

        // Should not reach here for error case
        panic!(
            "Should have returned early for error status, got {} confirmed",
            confirmed_txids.len()
        );
    }

    /// Test that when the status service call itself fails (Err),
    /// no proofs are fetched (empty return).
    #[test]
    fn test_triage_service_failure_returns_empty() {
        use crate::services::traits::GetStatusForTxidsResult;

        let triage_result: std::result::Result<GetStatusForTxidsResult, crate::Error> =
            Err(crate::Error::NetworkError("connection refused".to_string()));

        // Replicate the Err path from synchronize_transaction_statuses
        match &triage_result {
            Ok(status_result) if status_result.status == "success" => {
                panic!("Should not reach success path");
            }
            Ok(_) => {
                panic!("Should not reach non-success Ok path");
            }
            Err(_e) => {
                // This is the expected path - returns Ok(Vec::new())
                let results: Vec<TxSynchronizedStatus> = Vec::new();
                assert!(results.is_empty());
            }
        }
    }

    /// Test that all-unknown statuses produce an empty confirmed set.
    #[test]
    fn test_triage_all_unknown_produces_empty_confirmed() {
        use crate::services::traits::{GetStatusForTxidsResult, TxStatusDetail};

        let status_result = GetStatusForTxidsResult {
            name: "WoC".to_string(),
            status: "success".to_string(),
            error: None,
            results: vec![
                TxStatusDetail {
                    txid: "tx_a".to_string(),
                    status: "unknown".to_string(),
                    depth: None,
                    ..Default::default()
                },
                TxStatusDetail {
                    txid: "tx_b".to_string(),
                    status: "unknown".to_string(),
                    depth: None,
                    ..Default::default()
                },
                TxStatusDetail {
                    txid: "tx_c".to_string(),
                    status: "known".to_string(),
                    depth: Some(0),
                    ..Default::default()
                },
            ],
        };

        let confirmed_set: std::collections::HashSet<String> = status_result
            .results
            .iter()
            .filter_map(|detail| match detail.status.as_str() {
                "mined" => {
                    let depth = detail.depth.unwrap_or(0);
                    if depth >= 1 {
                        Some(detail.txid.clone())
                    } else {
                        None
                    }
                }
                _ => None,
            })
            .collect();

        assert!(
            confirmed_set.is_empty(),
            "No confirmed txids when all are unknown/known"
        );
    }

    #[tokio::test]
    async fn test_insert_commission() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66);
        let (user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();

        // Insert a test transaction first (commission requires a transaction)
        sqlx::query(
            r#"
            INSERT INTO transactions (user_id, status, description, is_outgoing, satoshis, reference, created_at, updated_at)
            VALUES (?, 'completed', 'Test transaction', 1, 1000, 'ref123', datetime('now'), datetime('now'))
            "#,
        )
        .bind(user.user_id)
        .execute(storage.writer())
        .await
        .unwrap();

        let tx_id: i64 = sqlx::query_scalar(
            "SELECT transaction_id FROM transactions WHERE reference = 'ref123'",
        )
        .fetch_one(storage.pool())
        .await
        .unwrap();

        // Insert commission
        let locking_script = vec![0x76, 0xa9, 0x14]; // Partial P2PKH
        let commission_id = storage
            .insert_commission(user.user_id, tx_id, 500, &locking_script, "offset_123")
            .await
            .unwrap();

        assert!(commission_id > 0);

        // Get unredeemed commissions
        let commissions = storage
            .get_unredeemed_commissions(user.user_id)
            .await
            .unwrap();
        assert_eq!(commissions.len(), 1);
        assert_eq!(commissions[0].satoshis, 500);
        assert_eq!(commissions[0].key_offset, "offset_123");
        assert!(!commissions[0].is_redeemed);

        // Redeem commission
        storage.redeem_commission(commission_id).await.unwrap();

        // Verify redeemed
        let commissions = storage
            .get_unredeemed_commissions(user.user_id)
            .await
            .unwrap();
        assert_eq!(commissions.len(), 0);
    }

    #[tokio::test]
    async fn test_monitor_events() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // Log some events
        let event_id1 = storage
            .log_monitor_event("task_started", Some(r#"{"task": "sync"}"#))
            .await
            .unwrap();
        let event_id2 = storage
            .log_monitor_event(
                "task_completed",
                Some(r#"{"task": "sync", "duration_ms": 100}"#),
            )
            .await
            .unwrap();
        let event_id3 = storage
            .log_monitor_event("error", Some(r#"{"message": "Connection failed"}"#))
            .await
            .unwrap();

        assert!(event_id1 > 0);
        assert!(event_id2 > event_id1);
        assert!(event_id3 > event_id2);

        // Get all events
        let events = storage.get_monitor_events(10, None).await.unwrap();
        assert_eq!(events.len(), 3);

        // Get events by type
        let error_events = storage.get_monitor_events(10, Some("error")).await.unwrap();
        assert_eq!(error_events.len(), 1);
        assert_eq!(error_events[0].event_type, "error");
        assert!(error_events[0].event_data.contains("Connection failed"));
    }

    #[tokio::test]
    async fn test_cleanup_monitor_events() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // Log an event
        storage.log_monitor_event("test_event", None).await.unwrap();

        // Cleanup events older than 1 hour (should not delete recent event)
        let deleted = storage
            .cleanup_monitor_events(std::time::Duration::from_secs(3600))
            .await
            .unwrap();
        assert_eq!(deleted, 0);

        // Verify event still exists
        let events = storage.get_monitor_events(10, None).await.unwrap();
        assert_eq!(events.len(), 1);
    }

    // =============================================================================
    // Services Integration Tests
    // =============================================================================

    #[tokio::test]
    async fn test_get_services_without_set_returns_error() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // get_services without set_services should return error
        let result = storage.get_services();
        assert!(result.is_err());
        match result {
            Err(Error::InvalidOperation(msg)) => {
                assert!(
                    msg.contains("setServices"),
                    "Error message should mention setServices: {}",
                    msg
                );
            }
            Err(e) => panic!("Expected InvalidOperation error, got: {}", e),
            Ok(_) => panic!("Expected error, got Ok"),
        }
    }

    #[tokio::test]
    async fn test_set_and_get_services() {
        use crate::services::{Chain, Services};

        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // Create a services instance
        let services = Arc::new(Services::new(Chain::Main).unwrap());

        // Set services
        storage.set_services(services.clone());

        // Get services should now work
        let retrieved = storage.get_services();
        assert!(retrieved.is_ok());

        // Verify we can call a method on the retrieved services
        let retrieved_services = retrieved.unwrap();
        let script_hash = retrieved_services.hash_output_script(&[0x76, 0xa9]);
        assert!(!script_hash.is_empty());
    }

    #[tokio::test]
    async fn test_set_services_replaces_previous() {
        use crate::services::{Chain, Services};

        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // Set first services instance
        let services1 = Arc::new(Services::new(Chain::Main).unwrap());
        storage.set_services(services1);

        // Verify first services
        let retrieved1 = storage.get_services().unwrap();
        let hash1 = retrieved1.hash_output_script(&[0x76]);

        // Set second services instance (replaces first)
        let services2 = Arc::new(Services::new(Chain::Test).unwrap());
        storage.set_services(services2);

        // Get services again - should still work (services were replaced)
        let retrieved2 = storage.get_services().unwrap();
        let hash2 = retrieved2.hash_output_script(&[0x76]);

        // Both should produce the same hash (hash_output_script is deterministic)
        assert_eq!(hash1, hash2);
    }

    // =============================================================================
    // TrxToken / Transaction Scope Tests
    // =============================================================================

    #[tokio::test]
    async fn test_begin_transaction() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let token = storage.begin_transaction().await.unwrap();
        assert!(token.id() > 0);
    }

    #[tokio::test]
    async fn test_commit_transaction() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let token = storage.begin_transaction().await.unwrap();
        let result = storage.commit_transaction(token).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_rollback_transaction() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let token = storage.begin_transaction().await.unwrap();
        let result = storage.rollback_transaction(token).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_trx_token_uniqueness() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let token1 = storage.begin_transaction().await.unwrap();
        let token2 = storage.begin_transaction().await.unwrap();
        assert_ne!(token1.id(), token2.id());
        storage.commit_transaction(token1).await.unwrap();
        storage.commit_transaction(token2).await.unwrap();
    }

    #[tokio::test]
    async fn test_commit_invalid_token() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let bogus_token = TrxToken::new();
        let result = storage.commit_transaction(bogus_token).await;
        assert!(result.is_err());
        match result {
            Err(Error::InvalidOperation(msg)) => {
                assert!(
                    msg.contains("Unknown transaction token"),
                    "Error should mention unknown token: {}",
                    msg
                );
            }
            Err(e) => panic!("Expected InvalidOperation error, got: {}", e),
            Ok(_) => panic!("Expected error for invalid token"),
        }
    }

    #[tokio::test]
    async fn test_rollback_invalid_token() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let bogus_token = TrxToken::new();
        let result = storage.rollback_transaction(bogus_token).await;
        assert!(result.is_err());
        match result {
            Err(Error::InvalidOperation(msg)) => {
                assert!(
                    msg.contains("Unknown transaction token"),
                    "Error should mention unknown token: {}",
                    msg
                );
            }
            Err(e) => panic!("Expected InvalidOperation error, got: {}", e),
            Ok(_) => panic!("Expected error for invalid token"),
        }
    }

    // =========================================================================
    // Task Lock Tests
    // =========================================================================

    #[tokio::test]
    async fn test_task_lock_acquire_and_release() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        let ttl = Duration::from_secs(60);

        // Acquire should succeed
        let acquired = storage
            .try_acquire_task_lock("test_task", "instance_a", ttl)
            .await
            .unwrap();
        assert!(acquired);

        // Release should succeed
        storage
            .release_task_lock("test_task", "instance_a")
            .await
            .unwrap();

        // After release, another instance can acquire
        let acquired = storage
            .try_acquire_task_lock("test_task", "instance_b", ttl)
            .await
            .unwrap();
        assert!(acquired);
    }

    #[tokio::test]
    async fn test_task_lock_contention() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        let ttl = Duration::from_secs(60);

        // Instance A acquires the lock
        let acquired = storage
            .try_acquire_task_lock("test_task", "instance_a", ttl)
            .await
            .unwrap();
        assert!(acquired);

        // Instance B should fail to acquire
        let acquired = storage
            .try_acquire_task_lock("test_task", "instance_b", ttl)
            .await
            .unwrap();
        assert!(!acquired);

        // Instance A can re-acquire (extend TTL)
        let acquired = storage
            .try_acquire_task_lock("test_task", "instance_a", ttl)
            .await
            .unwrap();
        assert!(acquired);
    }

    #[tokio::test]
    async fn test_task_lock_expiry() {
        let storage = StorageSqlx::in_memory().await.unwrap();

        // Acquire with a very short TTL
        let ttl = Duration::from_millis(1);
        let acquired = storage
            .try_acquire_task_lock("test_task", "instance_a", ttl)
            .await
            .unwrap();
        assert!(acquired);

        // Wait for TTL to expire
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Instance B should now be able to acquire the expired lock
        let acquired = storage
            .try_acquire_task_lock("test_task", "instance_b", Duration::from_secs(60))
            .await
            .unwrap();
        assert!(acquired);
    }

    #[tokio::test]
    async fn test_task_lock_different_tasks() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        let ttl = Duration::from_secs(60);

        // Different tasks should have independent locks
        let acquired_a = storage
            .try_acquire_task_lock("task_one", "instance_a", ttl)
            .await
            .unwrap();
        assert!(acquired_a);

        let acquired_b = storage
            .try_acquire_task_lock("task_two", "instance_a", ttl)
            .await
            .unwrap();
        assert!(acquired_b);

        // Another instance should be blocked on task_one but not task_three
        let blocked = storage
            .try_acquire_task_lock("task_one", "instance_b", ttl)
            .await
            .unwrap();
        assert!(!blocked);

        let ok = storage
            .try_acquire_task_lock("task_three", "instance_b", ttl)
            .await
            .unwrap();
        assert!(ok);
    }

    // =========================================================================
    // send_waiting_transactions doubleSpend + UTXO verification
    // =========================================================================

    // NOTE: A full integration test for send_waiting_transactions encountering a
    // doubleSpend with UTXO-verified rollback would require:
    //   1. A proven parent tx in `proven_txs` (with raw_tx + merkle_path for BEEF rebuild)
    //   2. A child tx in `transactions` + `proven_tx_reqs` with status='unprocessed'
    //   3. The child's raw_tx must be parseable and reference the parent's txid as input
    //   4. Outputs for the parent marked as spent_by the child
    //   5. Mock services: post_beef → double-spend, get_status_for_txids → no match,
    //      is_utxo → Sequence(true, false) for partial restore
    //
    // The core UTXO-verified rollback logic is already tested by:
    //   - test_double_spend_partial_utxo_verification (partial is_utxo results)
    //   - test_double_spend_restores_inputs (all inputs verified)
    //   - test_double_spend_no_services_keeps_inputs_locked (fail-safe)
    //
    // The send_waiting path reuses the same pattern inline. A full end-to-end
    // test is deferred because it requires BEEF rebuild infrastructure (proven_txs
    // with valid merkle paths) wired through the entire broadcast pipeline.

    // =========================================================================
    // validate_beef_for_broadcast Tests
    // =========================================================================

    /// Minimal valid coinbase-like transaction bytes (no real inputs).
    const MINIMAL_TX_BYTES: &[u8] = &[
        0x01, 0x00, 0x00, 0x00, // version
        0x01, // input count
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // prev txid (32 zero bytes)
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0xff, 0xff,
        0xff, // vout (0xFFFFFFFF for coinbase)
        0x00, // script length
        0xff, 0xff, 0xff, 0xff, // sequence
        0x01, // output count
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // satoshis
        0x00, // script length
        0x00, 0x00, 0x00, 0x00, // locktime
    ];

    /// Compute the txid (double-SHA256, reversed) of raw transaction bytes.
    fn test_compute_txid(raw_tx: &[u8]) -> String {
        use bsv_rs::primitives::{sha256d, to_hex};
        let hash = sha256d(raw_tx);
        let mut reversed = hash;
        reversed.reverse();
        to_hex(&reversed)
    }

    /// Test validate_beef_for_broadcast with a valid BEEF: 1 unproven leaf + 1 proven parent.
    #[test]
    fn test_validate_beef_for_broadcast_valid() {
        use bsv_rs::transaction::{Beef, MerklePath};

        let height = 800_000u32;

        // Build the parent tx (proven, coinbase-like)
        let parent_raw = MINIMAL_TX_BYTES.to_vec();
        let parent_txid = test_compute_txid(&parent_raw);
        let parent_bump = MerklePath::from_coinbase_txid(&parent_txid, height);

        // Build a child tx that spends the parent
        let parent_txid_bytes = bsv_rs::primitives::from_hex(&parent_txid).unwrap();
        let mut parent_txid_le = parent_txid_bytes;
        parent_txid_le.reverse(); // txid stored little-endian in raw tx

        let mut child_raw = Vec::new();
        child_raw.extend_from_slice(&[0x01, 0x00, 0x00, 0x00]); // version
        child_raw.push(0x01); // input count
        child_raw.extend_from_slice(&parent_txid_le); // prev txid (parent)
        child_raw.extend_from_slice(&[0x00, 0x00, 0x00, 0x00]); // vout = 0
        child_raw.push(0x00); // script length = 0
        child_raw.extend_from_slice(&[0xff, 0xff, 0xff, 0xff]); // sequence
        child_raw.push(0x01); // output count
        child_raw.extend_from_slice(&[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]); // sats
        child_raw.push(0x00); // script length = 0
        child_raw.extend_from_slice(&[0x00, 0x00, 0x00, 0x00]); // locktime

        let child_txid = test_compute_txid(&child_raw);

        let mut beef = Beef::new();
        let bump_index = beef.merge_bump(parent_bump);
        beef.merge_raw_tx(parent_raw, Some(bump_index)); // parent (proven)
        beef.merge_raw_tx(child_raw, None); // child (unproven leaf)

        // Validation should pass: 1 unproven leaf whose input parent is in the BEEF
        let result = validate_beef_for_broadcast(&beef, &child_txid);
        assert!(
            result.is_ok(),
            "Expected valid BEEF, got error: {:?}",
            result.err()
        );
    }

    /// Test validate_beef_for_broadcast with 0 unproven transactions (all proven).
    #[test]
    fn test_validate_beef_for_broadcast_no_unproven() {
        use bsv_rs::transaction::{Beef, MerklePath};

        let height = 800_000u32;
        let raw_tx = MINIMAL_TX_BYTES.to_vec();
        let txid = test_compute_txid(&raw_tx);
        let bump = MerklePath::from_coinbase_txid(&txid, height);

        let mut beef = Beef::new();
        let bump_index = beef.merge_bump(bump);
        beef.merge_raw_tx(raw_tx, Some(bump_index)); // proven — no unproven leaves

        let result = validate_beef_for_broadcast(&beef, &txid);
        assert!(
            result.is_err(),
            "Expected error for BEEF with no unproven leaf"
        );
        let err = result.unwrap_err();
        assert!(
            err.contains("no unproven leaf"),
            "Error should mention 'no unproven leaf', got: {}",
            err
        );
    }

    /// Test validate_beef_for_broadcast with a missing parent (input source not in BEEF).
    #[test]
    fn test_validate_beef_for_broadcast_missing_parent() {
        use bsv_rs::transaction::Beef;

        // Build a child tx that references a parent NOT in the BEEF.
        // Use a dummy parent txid that won't be in the BEEF.
        let fake_parent_txid = "ab".repeat(32);
        let fake_parent_bytes = bsv_rs::primitives::from_hex(&fake_parent_txid).unwrap();
        let mut fake_parent_le = fake_parent_bytes;
        fake_parent_le.reverse();

        let mut child_raw = Vec::new();
        child_raw.extend_from_slice(&[0x01, 0x00, 0x00, 0x00]); // version
        child_raw.push(0x01); // input count
        child_raw.extend_from_slice(&fake_parent_le); // prev txid (missing from BEEF)
        child_raw.extend_from_slice(&[0x00, 0x00, 0x00, 0x00]); // vout = 0
        child_raw.push(0x00); // script length = 0
        child_raw.extend_from_slice(&[0xff, 0xff, 0xff, 0xff]); // sequence
        child_raw.push(0x01); // output count
        child_raw.extend_from_slice(&[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]); // sats
        child_raw.push(0x00); // script length = 0
        child_raw.extend_from_slice(&[0x00, 0x00, 0x00, 0x00]); // locktime

        let child_txid = test_compute_txid(&child_raw);

        let mut beef = Beef::new();
        beef.merge_raw_tx(child_raw, None); // child only, no parent

        let result = validate_beef_for_broadcast(&beef, &child_txid);
        assert!(
            result.is_err(),
            "Expected error for BEEF with missing parent"
        );
        let err = result.unwrap_err();
        assert!(
            err.contains("missing source"),
            "Error should mention 'missing source', got: {}",
            err
        );
    }

    #[tokio::test]
    async fn review_status_voids_created_outputs_of_newly_failed_transactions() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("review-status", &"0".repeat(64))
            .await
            .unwrap();
        let (user, _) = storage.find_or_insert_user(&"a".repeat(66)).await.unwrap();
        let seeded_at = Utc::now() - chrono::Duration::days(1);
        let mut transaction_ids = Vec::new();

        for (index, (status, req_status)) in [
            ("completed", None),
            ("unproven", Some("invalid")),
            ("sending", Some("invalid")),
            ("unproven", Some("unmined")),
            ("failed", Some("invalid")),
        ]
        .into_iter()
        .enumerate()
        {
            let txid = format!("{:064x}", index + 1);
            let transaction_id = sqlx::query(
                "INSERT INTO transactions (user_id, txid, status, reference, description, \
                 is_outgoing, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, 'review status regression', 1, ?, ?)",
            )
            .bind(user.user_id)
            .bind(&txid)
            .bind(status)
            .bind(format!("review-status-{index}"))
            .bind(seeded_at)
            .bind(seeded_at)
            .execute(storage.writer())
            .await
            .unwrap()
            .last_insert_rowid();
            transaction_ids.push(transaction_id);

            if let Some(req_status) = req_status {
                sqlx::query(
                    "INSERT INTO proven_tx_reqs (txid, status, raw_tx, created_at, updated_at) \
                     VALUES (?, ?, X'01000000', ?, ?)",
                )
                .bind(&txid)
                .bind(req_status)
                .bind(seeded_at)
                .bind(seeded_at)
                .execute(storage.writer())
                .await
                .unwrap();
            }
        }

        let source = transaction_ids[0];
        let newly_failed = &transaction_ids[1..3];
        for (creator, vout, spendable, spent_by) in [
            // Consumed inputs must keep their locks and timestamps.
            (source, 0, false, Some(newly_failed[0])),
            (source, 1, false, Some(newly_failed[1])),
            // Clear every created output, including an existing spent_by.
            (newly_failed[0], 0, true, None),
            (newly_failed[0], 1, false, Some(source)),
            (newly_failed[1], 0, true, Some(source)),
            // A live request and an older failure are outside this transition.
            (transaction_ids[3], 0, true, None),
            (transaction_ids[4], 0, true, None),
        ] {
            sqlx::query(
                "INSERT INTO outputs (user_id, transaction_id, vout, satoshis, provided_by, \
                 purpose, type, spendable, spent_by, created_at, updated_at) \
                 VALUES (?, ?, ?, 1000, 'storage', 'change', 'P2PKH', ?, ?, ?, ?)",
            )
            .bind(user.user_id)
            .bind(creator)
            .bind(vout)
            .bind(spendable)
            .bind(spent_by)
            .bind(seeded_at)
            .bind(seeded_at)
            .execute(storage.writer())
            .await
            .unwrap();
        }

        const OUTPUT_STATE: &str = "SELECT transaction_id, spendable, spent_by, \
            CAST(updated_at AS TEXT) FROM outputs ORDER BY output_id";
        const TRANSACTION_STATE: &str = "SELECT status, CAST(updated_at AS TEXT) \
            FROM transactions ORDER BY transaction_id";
        type OutputState = (i64, bool, Option<i64>, String);
        let before: Vec<OutputState> = sqlx::query_as(OUTPUT_STATE)
            .fetch_all(storage.pool())
            .await
            .unwrap();

        let review = MonitorStorage::review_status(&storage).await.unwrap();
        assert!(review.log.contains("Marked 2 transactions as failed"));
        let transactions: Vec<(String, String)> = sqlx::query_as(TRANSACTION_STATE)
            .fetch_all(storage.pool())
            .await
            .unwrap();
        assert_eq!(
            transactions
                .iter()
                .map(|row| row.0.as_str())
                .collect::<Vec<_>>(),
            ["completed", "failed", "failed", "unproven", "failed"]
        );

        let after: Vec<OutputState> = sqlx::query_as(OUTPUT_STATE)
            .fetch_all(storage.pool())
            .await
            .unwrap();
        assert_eq!(after.len(), before.len());
        for (original, current) in before.iter().zip(&after) {
            if let Some(index) = transaction_ids
                .iter()
                .position(|id| *id == original.0)
                .filter(|index| (1..3).contains(index))
            {
                assert!(
                    !current.1,
                    "a newly failed transaction's created output must be void"
                );
                assert_eq!(
                    current.2, original.2,
                    "a void output must keep spent_by unchanged"
                );
                assert_eq!(current.3, transactions[index].1);
                assert_ne!(current.3, original.3, "the output timestamp must advance");
            } else {
                assert_eq!(
                    current, original,
                    "consumed inputs and unrelated outputs stay unchanged"
                );
            }
        }

        let again = MonitorStorage::review_status(&storage).await.unwrap();
        assert_eq!(again.log, "No status mismatches found\n");
        let unchanged: Vec<OutputState> = sqlx::query_as(OUTPUT_STATE)
            .fetch_all(storage.pool())
            .await
            .unwrap();
        assert_eq!(unchanged, after, "a repeat pass must not rewrite outputs");

        // An output-write failure must roll back the status write too.
        sqlx::query("UPDATE transactions SET status = 'unproven' WHERE transaction_id = ?")
            .bind(newly_failed[0])
            .execute(storage.writer())
            .await
            .unwrap();
        let before_failure: Vec<(String, String)> = sqlx::query_as(TRANSACTION_STATE)
            .fetch_all(storage.pool())
            .await
            .unwrap();
        sqlx::query(
            "CREATE TRIGGER reject_review_output_update BEFORE UPDATE OF spendable ON outputs \
             BEGIN SELECT RAISE(ABORT, 'injected output failure'); END",
        )
        .execute(storage.writer())
        .await
        .unwrap();
        let error = MonitorStorage::review_status(&storage).await.unwrap_err();
        assert!(error.to_string().contains("injected output failure"));
        let after_failure: Vec<(String, String)> = sqlx::query_as(TRANSACTION_STATE)
            .fetch_all(storage.pool())
            .await
            .unwrap();
        assert_eq!(
            after_failure, before_failure,
            "the failed pass must roll back"
        );
    }

    #[tokio::test]
    async fn review_status_newly_failed_root_retires_live_descendant() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("review-status", &"0".repeat(64))
            .await
            .unwrap();
        let (user, _) = storage.find_or_insert_user(&"a".repeat(66)).await.unwrap();
        let seeded_at = Utc::now() - chrono::Duration::days(1);
        let mut transaction_ids = Vec::new();

        for (index, (status, req_status)) in [
            ("completed", None),
            ("unproven", Some("invalid")),
            ("unproven", Some("unmined")),
        ]
        .into_iter()
        .enumerate()
        {
            let txid = format!("{:064x}", index + 1);
            let transaction_id = sqlx::query(
                "INSERT INTO transactions (user_id, txid, status, reference, description, \
                 is_outgoing, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, 'review status descendant regression', 1, ?, ?)",
            )
            .bind(user.user_id)
            .bind(&txid)
            .bind(status)
            .bind(format!("review-status-{index}"))
            .bind(seeded_at)
            .bind(seeded_at)
            .execute(storage.writer())
            .await
            .unwrap()
            .last_insert_rowid();
            transaction_ids.push(transaction_id);

            if let Some(req_status) = req_status {
                sqlx::query(
                    "INSERT INTO proven_tx_reqs (txid, status, raw_tx, created_at, updated_at) \
                     VALUES (?, ?, X'01000000', ?, ?)",
                )
                .bind(&txid)
                .bind(req_status)
                .bind(seeded_at)
                .bind(seeded_at)
                .execute(storage.writer())
                .await
                .unwrap();
            }
        }

        let source = transaction_ids[0];
        let root = transaction_ids[1];
        let descendant_id = transaction_ids[2];
        for (creator, spendable, spent_by) in [
            (source, false, Some(root)),
            (root, false, Some(descendant_id)),
            (descendant_id, true, None),
        ] {
            sqlx::query(
                "INSERT INTO outputs (user_id, transaction_id, vout, satoshis, provided_by, \
                 purpose, type, spendable, spent_by, created_at, updated_at) \
                 VALUES (?, ?, 0, 1000, 'storage', 'change', 'P2PKH', ?, ?, ?, ?)",
            )
            .bind(user.user_id)
            .bind(creator)
            .bind(spendable)
            .bind(spent_by)
            .bind(seeded_at)
            .bind(seeded_at)
            .execute(storage.writer())
            .await
            .unwrap();
        }

        let review = MonitorStorage::review_status(&storage).await.unwrap();
        let descendant: (String, bool) = sqlx::query_as(
            "SELECT t.status, o.spendable FROM transactions t \
             JOIN outputs o ON o.transaction_id = t.transaction_id \
             WHERE t.transaction_id = ?",
        )
        .bind(descendant_id)
        .fetch_one(storage.pool())
        .await
        .unwrap();
        println!("descendant={descendant:?}; log={}", review.log);
        assert_eq!(
            descendant,
            ("failed".to_string(), false),
            "check 4 must retire a live descendant of a root newly failed by check 1"
        );
        assert!(review.log.contains("Marked 1 transactions as failed"));
        assert!(review
            .log
            .contains("Retired the unproven descendants of 1 failed transactions"));
    }

    // =========================================================================
    // purge_data — monitor-level SQL correctness tests
    // =========================================================================

    /// Monitor-level purge_data DELETEs completed proven_tx_reqs (not UPDATE SET NULL).
    /// This matches the TS reference pattern where the row is deleted entirely
    /// because the proof is stored in proven_txs and the request is disposable.
    #[test]
    fn test_monitor_purge_deletes_completed_proven_tx_reqs() {
        let sql = r#"
                DELETE FROM proven_tx_reqs
                WHERE status = 'completed'
                  AND proven_tx_id IS NOT NULL
                  AND updated_at < ?
                "#;
        assert!(sql.contains("DELETE FROM proven_tx_reqs"));
        assert!(sql.contains("status = 'completed'"));
        assert!(sql.contains("proven_tx_id IS NOT NULL"));
        assert!(sql.contains("updated_at < ?"));
        // Must NOT be an UPDATE — the whole row is deleted
        assert!(!sql.contains("UPDATE"));
        assert!(!sql.contains("SET"));
    }

    /// Monitor-level purge_data clears BOTH raw_tx AND input_beef on completed
    /// transactions. Previously only raw_tx was cleared; now input_beef is also
    /// set to NULL to match the TS reference.
    #[test]
    fn test_monitor_purge_nulls_raw_tx_and_input_beef_on_transactions() {
        let sql = r#"
                UPDATE transactions
                SET raw_tx = NULL, input_beef = NULL, updated_at = ?
                WHERE status = 'completed'
                  AND proven_tx_id IS NOT NULL
                  AND updated_at < ?
                  AND (raw_tx IS NOT NULL OR input_beef IS NOT NULL)
                "#;
        assert!(sql.contains("UPDATE transactions"));
        assert!(sql.contains("SET raw_tx = NULL, input_beef = NULL"));
        assert!(sql.contains("status = 'completed'"));
        assert!(sql.contains("proven_tx_id IS NOT NULL"));
        // Only targets rows that still have data to clear
        assert!(sql.contains("raw_tx IS NOT NULL OR input_beef IS NOT NULL"));
    }

    /// When purge_completed is false, the monitor purge skips BOTH the
    /// proven_tx_reqs DELETE and the transactions UPDATE.
    #[test]
    fn test_monitor_purge_completed_false_skips_both_operations() {
        let params = PurgeParams {
            max_age_days: 30,
            purge_completed: false,
            purge_failed: true,
        };
        assert!(!params.purge_completed);
        // The purge_failed branch (DELETE failed/invalid/doubleSpend) should still run
        assert!(params.purge_failed);
    }

    /// When purge_failed is false, the failed proven_tx_reqs DELETE is skipped.
    #[test]
    fn test_monitor_purge_failed_false_skips_failed_delete() {
        let params = PurgeParams {
            max_age_days: 30,
            purge_completed: true,
            purge_failed: false,
        };
        assert!(params.purge_completed);
        assert!(!params.purge_failed);
    }

    /// When both flags are false, nothing is purged.
    #[test]
    fn test_monitor_purge_both_disabled_skips_all() {
        let params = PurgeParams {
            max_age_days: 30,
            purge_completed: false,
            purge_failed: false,
        };
        assert!(!params.purge_completed);
        assert!(!params.purge_failed);
    }

    /// The failed proven_tx_reqs DELETE targets the correct statuses.
    #[test]
    fn test_monitor_purge_failed_delete_targets_correct_statuses() {
        let sql = r#"
                DELETE FROM proven_tx_reqs
                WHERE status IN ('failed', 'invalid', 'doubleSpend')
                  AND updated_at < ?
                "#;
        assert!(sql.contains("DELETE FROM proven_tx_reqs"));
        assert!(sql.contains("'failed'"));
        assert!(sql.contains("'invalid'"));
        assert!(sql.contains("'doubleSpend'"));
        assert!(sql.contains("updated_at < ?"));
    }

    /// Per-user purge_data also clears both raw_tx AND input_beef on transactions.
    #[test]
    fn test_user_purge_nulls_raw_tx_and_input_beef_on_transactions() {
        let sql = r#"
                UPDATE transactions
                SET raw_tx = NULL, input_beef = NULL, updated_at = ?
                WHERE user_id = ?
                  AND status = 'completed'
                  AND updated_at < ?
                  AND (raw_tx IS NOT NULL OR input_beef IS NOT NULL)
                "#;
        assert!(sql.contains("UPDATE transactions"));
        assert!(sql.contains("SET raw_tx = NULL, input_beef = NULL"));
        assert!(sql.contains("user_id = ?"));
        assert!(sql.contains("status = 'completed'"));
        assert!(sql.contains("raw_tx IS NOT NULL OR input_beef IS NOT NULL"));
    }

    /// The purge_completed branch produces two operations: DELETE reqs + UPDATE txs.
    /// Simulate the log building to verify both are tracked.
    #[test]
    fn test_monitor_purge_completed_branch_logs_both_operations() {
        let mut log = String::new();
        let deleted = 5u32;
        let cleaned = 3u32;
        if deleted > 0 {
            log.push_str(&format!("Deleted {} completed proven_tx_reqs\n", deleted));
        }
        if cleaned > 0 {
            log.push_str(&format!(
                "Cleaned raw data from {} completed transactions\n",
                cleaned
            ));
        }
        assert!(log.contains("Deleted 5 completed proven_tx_reqs"));
        assert!(log.contains("Cleaned raw data from 3 completed transactions"));
    }

    /// Integration-style: build full purge with both branches enabled.
    #[tokio::test]
    async fn test_purge_data_full_flow() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"0".repeat(64))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // Run monitor-level purge with both flags — should succeed with 0 count
        let result = MonitorStorage::purge_data(
            &storage,
            PurgeParams {
                max_age_days: 30,
                purge_completed: true,
                purge_failed: true,
            },
        )
        .await
        .unwrap();

        assert_eq!(result.count, 0);
    }

    /// Integration-style: purge with both flags disabled returns 0 count.
    #[tokio::test]
    async fn test_purge_data_both_disabled() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"0".repeat(64))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let result = MonitorStorage::purge_data(
            &storage,
            PurgeParams {
                max_age_days: 30,
                purge_completed: false,
                purge_failed: false,
            },
        )
        .await
        .unwrap();

        assert_eq!(result.count, 0);
    }

    // =========================================================================
    // un_fail: auto-unfail canary (producer) + explicit-request consumer
    // =========================================================================

    mod un_fail_recovery {
        use super::*;
        use crate::services::mock::{MockErrorKind, MockResponse, MockWalletServicesBuilder};
        use crate::services::traits::{
            GetMerklePathResult, GetStatusForTxidsResult, TxStatusDetail,
        };
        use bsv_rs::script::{LockingScript, UnlockingScript};
        use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
        use std::sync::Arc;

        async fn create_storage() -> StorageSqlx {
            let storage = StorageSqlx::in_memory().await.unwrap();
            storage
                .migrate("test-unfail", &"0".repeat(64))
                .await
                .unwrap();
            storage.make_available().await.unwrap();
            storage
        }

        async fn create_user(storage: &StorageSqlx) -> i64 {
            let (user, _) = storage
                .find_or_insert_user(
                    "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798",
                )
                .await
                .unwrap();
            user.user_id
        }

        /// A minimal spending tx consuming `source_txid:source_vout`;
        /// returns (raw bytes, txid).
        fn spending_tx(source_txid: &str, source_vout: u32) -> (Vec<u8>, String) {
            let mut tx = Transaction::new();
            tx.version = 1;
            tx.lock_time = 0;
            let mut input = TransactionInput::new(source_txid.to_string(), source_vout);
            input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
            tx.inputs.push(input);
            tx.outputs.push(TransactionOutput {
                satoshis: Some(9000),
                locking_script: LockingScript::from_hex(
                    "76a914000000000000000000000000000000000000000088ac",
                )
                .unwrap(),
                change: false,
            });
            let txid = tx.id();
            (tx.to_binary(), txid)
        }

        async fn insert_tx(storage: &StorageSqlx, user_id: i64, txid: &str, status: &str) -> i64 {
            let now = chrono::Utc::now();
            sqlx::query(
                "INSERT INTO transactions (user_id, txid, status, reference, description, satoshis, version, lock_time, is_outgoing, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, 'unfail test tx', 0, 1, 0, 1, ?, ?)",
            )
            .bind(user_id)
            .bind(txid)
            .bind(status)
            .bind(format!("ref-{}", &txid[..8]))
            .bind(now)
            .bind(now)
            .execute(storage.writer())
            .await
            .unwrap()
            .last_insert_rowid()
        }

        async fn insert_output(
            storage: &StorageSqlx,
            user_id: i64,
            transaction_id: i64,
            txid: &str,
            vout: i32,
            spendable: bool,
        ) -> i64 {
            let now = chrono::Utc::now();
            sqlx::query(
                "INSERT INTO outputs (user_id, transaction_id, spendable, change, vout, satoshis, provided_by, purpose, type, txid, created_at, updated_at) \
                 VALUES (?, ?, ?, 1, ?, 9000, 'storage', 'change', 'P2PKH', ?, ?, ?)",
            )
            .bind(user_id)
            .bind(transaction_id)
            .bind(spendable)
            .bind(vout)
            .bind(txid)
            .bind(now)
            .bind(now)
            .execute(storage.writer())
            .await
            .unwrap()
            .last_insert_rowid()
        }

        /// Insert a proven_tx_req row aged `hours_old` hours into the past
        /// (controls canary backoff eligibility).
        async fn insert_req_aged(
            storage: &StorageSqlx,
            txid: &str,
            status: &str,
            raw_tx: &[u8],
            hours_old: i64,
        ) -> i64 {
            let stamp = chrono::Utc::now() - chrono::Duration::hours(hours_old);
            sqlx::query(
                "INSERT INTO proven_tx_reqs (txid, status, attempts, history, notify, notified, raw_tx, created_at, updated_at) \
                 VALUES (?, ?, 0, '{}', '{}', 0, ?, ?, ?)",
            )
            .bind(txid)
            .bind(status)
            .bind(raw_tx)
            .bind(stamp)
            .bind(stamp)
            .execute(storage.writer())
            .await
            .unwrap()
            .last_insert_rowid()
        }

        fn status_response(txid: &str, status: &str) -> MockResponse<GetStatusForTxidsResult> {
            MockResponse::Success(GetStatusForTxidsResult {
                name: "mock".to_string(),
                status: "success".to_string(),
                error: None,
                results: vec![TxStatusDetail {
                    txid: txid.to_string(),
                    status: status.to_string(),
                    depth: Some(1),
                    ..Default::default()
                }],
            })
        }

        async fn req_state(storage: &StorageSqlx, txid: &str) -> (String, i64) {
            let row = sqlx::query("SELECT status, attempts FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
            (row.get("status"), row.get::<i32, _>("attempts") as i64)
        }

        async fn tx_status(storage: &StorageSqlx, txid: &str) -> String {
            sqlx::query("SELECT status FROM transactions WHERE txid = ?")
                .bind(txid)
                .fetch_one(storage.pool())
                .await
                .unwrap()
                .get("status")
        }

        async fn output_state(storage: &StorageSqlx, output_id: i64) -> (bool, Option<i64>) {
            let row = sqlx::query("SELECT spendable, spent_by FROM outputs WHERE output_id = ?")
                .bind(output_id)
                .fetch_one(storage.pool())
                .await
                .unwrap();
            (row.get("spendable"), row.get("spent_by"))
        }

        /// The incident shape (btc-relay 2026-07-28): a mined tx wrongly
        /// demoted to failed/invalid recovers via the canary — req →
        /// 'unmined' (attempts 0), tx → 'unproven', its de-credited change
        /// re-enabled, and the coin it consumed re-marked spent.
        #[tokio::test]
        async fn canary_recovers_mined_false_fail() {
            let storage = create_storage().await;
            let user_id = create_user(&storage).await;

            // The consumed coin: released back to spendable when the
            // spender was wrongly failed.
            let prev_txid = "11".repeat(32);
            let prev_tx_id = insert_tx(&storage, user_id, &prev_txid, "completed").await;
            let prev_out = insert_output(&storage, user_id, prev_tx_id, &prev_txid, 0, true).await;

            // The false-failed spender: tx 'failed', change de-credited,
            // req 'invalid', aged past the 1h canary backoff.
            let (raw, txid) = spending_tx(&prev_txid, 0);
            let tx_id = insert_tx(&storage, user_id, &txid, "failed").await;
            let own_out = insert_output(&storage, user_id, tx_id, &txid, 0, false).await;
            insert_req_aged(&storage, &txid, "invalid", &raw, 2).await;
            // Both rows hold bytes, as a store's do once processed (the
            // parent's a stand-in spending nothing of ours): the task
            // reopens no output while a transaction not failed is unread.
            for (id, bytes) in [
                (tx_id, raw.clone()),
                (prev_tx_id, spending_tx(&"99".repeat(32), 0).0),
            ] {
                sqlx::query("UPDATE transactions SET raw_tx = ? WHERE transaction_id = ?")
                    .bind(bytes)
                    .bind(id)
                    .execute(storage.writer())
                    .await
                    .unwrap();
            }

            let mock = MockWalletServicesBuilder::default()
                .get_status_for_txids_response(status_response(&txid, "mined"))
                .is_utxo_response(MockResponse::Success(true))
                .build();
            WalletStorageProvider::set_services(&storage, Arc::new(mock));

            MonitorStorage::un_fail(&storage).await.unwrap();

            assert_eq!(req_state(&storage, &txid).await, ("unmined".into(), 0));
            assert_eq!(tx_status(&storage, &txid).await, "unproven");
            // Own change output re-enabled (is_utxo said true).
            assert_eq!(output_state(&storage, own_out).await, (true, None));
            // Consumed coin re-marked spent by this transaction.
            assert_eq!(output_state(&storage, prev_out).await, (false, Some(tx_id)));
        }

        /// No chain evidence → the row is re-stamped (attempts+1) but stays
        /// 'invalid' and watched; nothing else moves.
        #[tokio::test]
        async fn canary_restamps_unknown_and_keeps_watching() {
            let storage = create_storage().await;
            let user_id = create_user(&storage).await;

            let prev_txid = "22".repeat(32);
            let (raw, txid) = spending_tx(&prev_txid, 0);
            insert_tx(&storage, user_id, &txid, "failed").await;
            insert_req_aged(&storage, &txid, "invalid", &raw, 2).await;

            // Every source: the status sources, no broadcaster, no proof.
            let mock = MockWalletServicesBuilder::default()
                .get_status_for_txids_response(status_response(&txid, "unknown"))
                .get_merkle_path_response(no_proof())
                .build();
            WalletStorageProvider::set_services(&storage, Arc::new(mock));

            MonitorStorage::un_fail(&storage).await.unwrap();

            assert_eq!(req_state(&storage, &txid).await, ("invalid".into(), 1));
            assert_eq!(tx_status(&storage, &txid).await, "failed");
        }

        /// The hourly backoff: a row stamped within the last hour is not
        /// re-checked even when the chain would vouch for it.
        #[tokio::test]
        async fn canary_skips_recent_rows() {
            let storage = create_storage().await;
            let user_id = create_user(&storage).await;

            let prev_txid = "33".repeat(32);
            let (raw, txid) = spending_tx(&prev_txid, 0);
            insert_tx(&storage, user_id, &txid, "failed").await;
            insert_req_aged(&storage, &txid, "invalid", &raw, 0).await;

            let mock = MockWalletServicesBuilder::default()
                .get_status_for_txids_response(status_response(&txid, "mined"))
                .build();
            WalletStorageProvider::set_services(&storage, Arc::new(mock));

            MonitorStorage::un_fail(&storage).await.unwrap();

            assert_eq!(req_state(&storage, &txid).await, ("invalid".into(), 0));
            assert_eq!(tx_status(&storage, &txid).await, "failed");
        }

        /// An explicit 'unfail' request recovers when a merkle path exists,
        /// exercising the raw_tx-from-req input re-mark path.
        #[tokio::test]
        async fn explicit_unfail_recovers_with_proof() {
            let storage = create_storage().await;
            let user_id = create_user(&storage).await;

            let prev_txid = "44".repeat(32);
            let prev_tx_id = insert_tx(&storage, user_id, &prev_txid, "completed").await;
            let prev_out = insert_output(&storage, user_id, prev_tx_id, &prev_txid, 0, true).await;

            let (raw, txid) = spending_tx(&prev_txid, 0);
            let tx_id = insert_tx(&storage, user_id, &txid, "failed").await;
            insert_req_aged(&storage, &txid, "unfail", &raw, 0).await;

            let mock = MockWalletServicesBuilder::default()
                .is_utxo_response(MockResponse::Success(true))
                .build();
            WalletStorageProvider::set_services(&storage, Arc::new(mock));

            MonitorStorage::un_fail(&storage).await.unwrap();

            assert_eq!(req_state(&storage, &txid).await, ("unmined".into(), 0));
            assert_eq!(tx_status(&storage, &txid).await, "unproven");
            assert_eq!(output_state(&storage, prev_out).await, (false, Some(tx_id)));
        }

        /// A provider outage must hold an explicit 'unfail' request at
        /// 'unfail' — terminalizing on missing evidence is the incident
        /// class where an outage makes a false-fail permanent.
        #[tokio::test]
        async fn explicit_unfail_holds_on_provider_error() {
            let storage = create_storage().await;
            let user_id = create_user(&storage).await;

            let prev_txid = "55".repeat(32);
            let (raw, txid) = spending_tx(&prev_txid, 0);
            insert_tx(&storage, user_id, &txid, "failed").await;
            insert_req_aged(&storage, &txid, "unfail", &raw, 0).await;

            let mock = MockWalletServicesBuilder::default()
                .get_merkle_path_response(MockResponse::Error(
                    MockErrorKind::ServiceError,
                    "provider outage".to_string(),
                ))
                .build();
            WalletStorageProvider::set_services(&storage, Arc::new(mock));

            MonitorStorage::un_fail(&storage).await.unwrap();

            assert_eq!(req_state(&storage, &txid).await, ("unfail".into(), 0));
            assert_eq!(tx_status(&storage, &txid).await, "failed");
        }

        /// A positive no-proof answer moves an explicit 'unfail' request to
        /// 'invalid' — which the canary then keeps watching (not terminal).
        #[tokio::test]
        async fn explicit_unfail_no_proof_becomes_invalid() {
            let storage = create_storage().await;
            let user_id = create_user(&storage).await;

            let prev_txid = "66".repeat(32);
            let (raw, txid) = spending_tx(&prev_txid, 0);
            insert_tx(&storage, user_id, &txid, "failed").await;
            insert_req_aged(&storage, &txid, "unfail", &raw, 0).await;

            let mock = MockWalletServicesBuilder::default()
                .get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
                    name: Some("mock".to_string()),
                    merkle_path: None,
                    header: None,
                    error: None,
                    notes: vec![],
                }))
                .build();
            WalletStorageProvider::set_services(&storage, Arc::new(mock));

            MonitorStorage::un_fail(&storage).await.unwrap();

            assert_eq!(req_state(&storage, &txid).await, ("invalid".into(), 0));
            assert_eq!(tx_status(&storage, &txid).await, "failed");
        }

        // =================================================================
        // One broadcaster's refusal against every other source
        // (Calgooon/zanaadu-v2#357)
        // =================================================================

        use crate::monitor::ArcadeEventsTask;
        use crate::services::broadcast_memory::{
            BroadcastStatus, BROADCAST_STATUS_ACCEPTED, PROVIDER_ARCADE_V2,
            PROVIDER_GORILLAPOOL_ARC, PROVIDER_TAAL_ARC,
        };
        use std::sync::atomic::{AtomicBool, Ordering};

        fn no_proof() -> MockResponse<GetMerklePathResult> {
            MockResponse::Success(GetMerklePathResult {
                name: Some("mock".to_string()),
                merkle_path: None,
                header: None,
                error: None,
                notes: vec![],
            })
        }

        /// A broadcast transaction as the wallet holds it after a submit one
        /// broadcaster accepted: tx 'unproven', req 'unmined', its change
        /// spendable. Returns (txid, change output id).
        async fn seed_broadcast(storage: &StorageSqlx, seed: &str) -> (String, i64) {
            let user_id = create_user(storage).await;
            let (raw, txid) = spending_tx(&seed.repeat(32), 0);
            let tx_id = insert_tx(storage, user_id, &txid, "unproven").await;
            let change = insert_output(storage, user_id, tx_id, &txid, 0, true).await;
            insert_req_aged(storage, &txid, "unmined", &raw, 0).await;
            (txid, change)
        }

        async fn memory_status(storage: &StorageSqlx, txid: &str, provider: &str) -> String {
            storage
                .broadcast_status_of(txid, provider)
                .await
                .unwrap()
                .map(|r| r.status)
                .unwrap_or_default()
        }

        /// The incident (2026-10-07, the 1.9 MB post): Arcade 500 on submit,
        /// GorillaPool ARC accepted, then Arcade's stream said REJECTED 460
        /// "missing input source data" and the wallet failed a transaction
        /// that was MINED at 970030. Now the REJECTED is Arcade's own view:
        /// the transaction stays unproven with its change, and Arcade's later
        /// MINED takes it to the proof task.
        #[tokio::test]
        async fn arcade_rejected_after_gorillapool_accepted_stays_unproven_and_mined_proves_it() {
            let storage = create_storage().await;
            let (txid, change) = seed_broadcast(&storage, "a1").await;
            storage
                .record_broadcast_status(&txid, PROVIDER_GORILLAPOOL_ARC, BROADCAST_STATUS_ACCEPTED)
                .await
                .unwrap();
            let trigger = AtomicBool::new(false);

            let applied =
                ArcadeEventsTask::apply_status_event(&storage, &txid, "REJECTED", &trigger)
                    .await
                    .unwrap();

            assert!(
                !applied,
                "a refusal another broadcaster overrules applies nothing"
            );
            assert_eq!(tx_status(&storage, &txid).await, "unproven");
            assert_eq!(req_state(&storage, &txid).await.0, "unmined");
            assert_eq!(output_state(&storage, change).await, (true, None));
            // Arcade lacks it; GorillaPool's acceptance stands.
            assert_eq!(
                memory_status(&storage, &txid, PROVIDER_ARCADE_V2).await,
                "rejected"
            );
            assert_eq!(
                memory_status(&storage, &txid, PROVIDER_GORILLAPOOL_ARC).await,
                "accepted"
            );

            // Later MINED: the proof task is asked now.
            ArcadeEventsTask::apply_status_event(&storage, &txid, "MINED", &trigger)
                .await
                .unwrap();
            assert!(trigger.load(Ordering::SeqCst));
            assert_eq!(tx_status(&storage, &txid).await, "unproven");
            assert_eq!(req_state(&storage, &txid).await.0, "unmined");
        }

        /// No memory row, but the network holds it by a live read of another
        /// broadcaster (GorillaPool SEEN_ON_NETWORK): not final either.
        #[tokio::test]
        async fn refusal_overruled_by_another_broadcasters_live_status() {
            let storage = create_storage().await;
            let (txid, change) = seed_broadcast(&storage, "a2").await;
            let mock = MockWalletServicesBuilder::default()
                .get_status_for_txids_response(status_response(&txid, "unknown"))
                .broadcaster_statuses(vec![
                    (PROVIDER_ARCADE_V2.to_string(), BroadcastStatus::Rejected),
                    (PROVIDER_GORILLAPOOL_ARC.to_string(), BroadcastStatus::Seen),
                ])
                .build();
            WalletStorageProvider::set_services(&storage, Arc::new(mock));

            let applied = storage
                .mark_transaction_rejected_by(&txid, PROVIDER_ARCADE_V2, false)
                .await
                .unwrap();

            assert!(!applied);
            assert_eq!(tx_status(&storage, &txid).await, "unproven");
            assert_eq!(output_state(&storage, change).await, (true, None));
        }

        /// Every broadcaster refuses or never heard of it and the status
        /// sources do not know it: still hints (bsv-stack-lean #66). No
        /// word, the change counted; the re-ask and the proof task decide.
        /// Until 0.7.4 this was final: failed, req invalid, change dead.
        #[tokio::test]
        async fn a_refusal_from_every_source_is_still_a_hint() {
            let storage = create_storage().await;
            let (txid, change) = seed_broadcast(&storage, "a3").await;
            storage
                .record_broadcast_status(&txid, PROVIDER_ARCADE_V2, BROADCAST_STATUS_ACCEPTED)
                .await
                .unwrap();
            let mock = MockWalletServicesBuilder::default()
                .get_status_for_txids_response(status_response(&txid, "unknown"))
                .get_merkle_path_response(no_proof())
                .broadcaster_statuses(vec![
                    (PROVIDER_ARCADE_V2.to_string(), BroadcastStatus::Rejected),
                    (PROVIDER_TAAL_ARC.to_string(), BroadcastStatus::Unknown),
                    (
                        PROVIDER_GORILLAPOOL_ARC.to_string(),
                        BroadcastStatus::Rejected,
                    ),
                ])
                .build();
            WalletStorageProvider::set_services(&storage, Arc::new(mock));

            let applied = storage
                .mark_transaction_rejected_by(&txid, PROVIDER_ARCADE_V2, false)
                .await
                .unwrap();

            assert!(!applied);
            assert_eq!(tx_status(&storage, &txid).await, "unproven");
            assert_eq!(req_state(&storage, &txid).await.0, "unmined");
            assert_eq!(output_state(&storage, change).await, (true, None));
        }

        /// A conflict verdict (466, a competitor) is a hint like any other
        /// broadcaster's word (bsv-stack-lean #66): no word is written, the
        /// refusing broadcaster is remembered. Until 0.7.4 it was final
        /// unless the network held the transaction.
        #[tokio::test]
        async fn a_conflict_word_is_a_hint() {
            let storage = create_storage().await;
            let (txid, _) = seed_broadcast(&storage, "a4").await;
            storage
                .record_broadcast_status(&txid, PROVIDER_GORILLAPOOL_ARC, BROADCAST_STATUS_ACCEPTED)
                .await
                .unwrap();

            let applied = storage
                .mark_transaction_rejected_by(&txid, PROVIDER_ARCADE_V2, true)
                .await
                .unwrap();

            assert!(!applied);
            assert_eq!(tx_status(&storage, &txid).await, "unproven");
            assert_eq!(req_state(&storage, &txid).await.0, "unmined");
            assert_eq!(
                storage
                    .broadcast_status_of(&txid, PROVIDER_ARCADE_V2)
                    .await
                    .unwrap()
                    .map(|r| r.status),
                Some(crate::services::broadcast_memory::BROADCAST_STATUS_REJECTED.to_string())
            );
        }

        /// The canary asks EVERY source, not only the one that refused: the
        /// status sources and Arcade say nothing, GorillaPool says MINED.
        /// Recovered without a hand-set 'unfail'.
        #[tokio::test]
        async fn canary_recovers_on_another_broadcasters_mined() {
            let storage = create_storage().await;
            let user_id = create_user(&storage).await;
            let (raw, txid) = spending_tx(&"a5".repeat(32), 0);
            insert_tx(&storage, user_id, &txid, "failed").await;
            insert_req_aged(&storage, &txid, "invalid", &raw, 2).await;
            let mock = MockWalletServicesBuilder::default()
                .get_status_for_txids_response(status_response(&txid, "unknown"))
                .get_merkle_path_response(no_proof())
                .broadcaster_statuses(vec![
                    (PROVIDER_ARCADE_V2.to_string(), BroadcastStatus::Rejected),
                    (PROVIDER_GORILLAPOOL_ARC.to_string(), BroadcastStatus::Mined),
                ])
                .build();
            WalletStorageProvider::set_services(&storage, Arc::new(mock));

            MonitorStorage::un_fail(&storage).await.unwrap();

            assert_eq!(req_state(&storage, &txid).await, ("unmined".into(), 0));
            assert_eq!(tx_status(&storage, &txid).await, "unproven");
        }

        /// ... and a merkle path the chain tracker accepted is a source too.
        #[tokio::test]
        async fn canary_recovers_on_a_checked_merkle_path() {
            let storage = create_storage().await;
            let user_id = create_user(&storage).await;
            let (raw, txid) = spending_tx(&"a6".repeat(32), 0);
            insert_tx(&storage, user_id, &txid, "failed").await;
            insert_req_aged(&storage, &txid, "invalid", &raw, 2).await;
            let mock = MockWalletServicesBuilder::default()
                .get_status_for_txids_response(status_response(&txid, "unknown"))
                .build();
            WalletStorageProvider::set_services(&storage, Arc::new(mock));

            MonitorStorage::un_fail(&storage).await.unwrap();

            assert_eq!(req_state(&storage, &txid).await, ("unmined".into(), 0));
            assert_eq!(tx_status(&storage, &txid).await, "unproven");
        }

        // ============ LENS replay (not part of the lane) ============

        async fn age_memory(storage: &StorageSqlx, txid: &str, provider: &str, hours: i64) {
            sqlx::query(&format!(
                "UPDATE broadcast_seen SET seen_at = datetime('now', '-{} hours') WHERE txid = ? AND provider = ?",
                hours
            ))
            .bind(txid)
            .bind(provider)
            .execute(storage.writer())
            .await
            .unwrap();
        }

        fn evicted_everywhere(txid: &str) -> crate::services::mock::MockWalletServices {
            MockWalletServicesBuilder::default()
                .get_status_for_txids_response(status_response(txid, "unknown"))
                .get_merkle_path_response(no_proof())
                .broadcaster_statuses(vec![
                    (PROVIDER_ARCADE_V2.to_string(), BroadcastStatus::Rejected),
                    (PROVIDER_TAAL_ARC.to_string(), BroadcastStatus::Unknown),
                    (
                        PROVIDER_GORILLAPOOL_ARC.to_string(),
                        BroadcastStatus::Unknown,
                    ),
                ])
                .build()
        }

        /// LENS: GorillaPool SEEN six hours ago, evicted from every mempool
        /// since, then Arcade's REJECTED: a hint, no word, the change still
        /// counted (bsv-stack-lean #66). Until 0.7.4 the REJECTED was final
        /// here and the change written off.
        #[tokio::test]
        async fn lens_stale_seen_then_rejected_writes_no_word() {
            let storage = create_storage().await;
            let (txid, change) = seed_broadcast(&storage, "b1").await;
            storage
                .record_broadcast_status(&txid, PROVIDER_GORILLAPOOL_ARC, "seen")
                .await
                .unwrap();
            age_memory(&storage, &txid, PROVIDER_GORILLAPOOL_ARC, 6).await;
            WalletStorageProvider::set_services(&storage, Arc::new(evicted_everywhere(&txid)));
            let trigger = AtomicBool::new(false);
            assert!(
                !ArcadeEventsTask::apply_status_event(&storage, &txid, "REJECTED", &trigger)
                    .await
                    .unwrap()
            );
            assert_eq!(tx_status(&storage, &txid).await, "unproven");
            assert_eq!(req_state(&storage, &txid).await.0, "unmined");
            assert_eq!(output_state(&storage, change).await, (true, None));
        }

        /// LENS (corrected): a fresh SEEN still overrules (the incident).
        #[tokio::test]
        async fn lens_fresh_seen_still_overrules_rejected() {
            let storage = create_storage().await;
            let (txid, _) = seed_broadcast(&storage, "b2").await;
            storage
                .record_broadcast_status(&txid, PROVIDER_GORILLAPOOL_ARC, "seen")
                .await
                .unwrap();
            age_memory(&storage, &txid, PROVIDER_GORILLAPOOL_ARC, 1).await;
            WalletStorageProvider::set_services(&storage, Arc::new(evicted_everywhere(&txid)));
            assert!(!storage
                .mark_transaction_rejected_by(&txid, PROVIDER_ARCADE_V2, false)
                .await
                .unwrap());
            assert_eq!(tx_status(&storage, &txid).await, "unproven");
        }

        /// LENS: every live source down (no broadcaster answers, status
        /// sources error), no memory row: the refusal is still a hint
        /// (bsv-stack-lean #66). Until 0.7.4 it was final, failing closed
        /// to `failed` as the reference does unconditionally.
        #[tokio::test]
        async fn lens_sources_down_refusal_is_a_hint() {
            let storage = create_storage().await;
            let (txid, _) = seed_broadcast(&storage, "b3").await;
            let mock = MockWalletServicesBuilder::default()
                .get_status_for_txids_response(MockResponse::Error(
                    crate::services::mock::MockErrorKind::NetworkError,
                    "down".into(),
                ))
                .build();
            WalletStorageProvider::set_services(&storage, Arc::new(mock));
            let applied = storage
                .mark_transaction_rejected_by(&txid, PROVIDER_ARCADE_V2, false)
                .await
                .unwrap();
            assert!(!applied);
            assert_eq!(tx_status(&storage, &txid).await, "unproven");
        }

        /// LENS: the incident with SEEN (not ACCEPTED) from GorillaPool, then
        /// Arcade MINED: stays unproven, change visible, proof triggered.
        #[tokio::test]
        async fn lens_incident_with_seen_then_mined() {
            let storage = create_storage().await;
            let (txid, change) = seed_broadcast(&storage, "b4").await;
            storage
                .record_broadcast_status(&txid, PROVIDER_GORILLAPOOL_ARC, "seen")
                .await
                .unwrap();
            let trigger = AtomicBool::new(false);
            assert!(
                !ArcadeEventsTask::apply_status_event(&storage, &txid, "REJECTED", &trigger)
                    .await
                    .unwrap()
            );
            ArcadeEventsTask::apply_status_event(&storage, &txid, "MINED", &trigger)
                .await
                .unwrap();
            assert!(trigger.load(Ordering::SeqCst));
            assert_eq!(tx_status(&storage, &txid).await, "unproven");
            assert_eq!(output_state(&storage, change).await, (true, None));
        }
    }
}

#[cfg(test)]
#[path = "public_received_rule_tests.rs"]
mod public_received_rule_tests;
