//! Wallet Storage Manager
//!
//! Provides multi-storage synchronization with active/backup semantics and
//! concurrency control through lock queues.
//!
//! The `WalletStorageManager` manages multiple `WalletStorageProvider` instances:
//! - One is designated as "active" for all write operations
//! - Others serve as backups for redundancy
//! - Conflicting actives are detected when storage providers disagree on which should be active
//!
//! # Lock Hierarchy
//!
//! The manager implements a lock queue system to prevent concurrent access issues:
//! - **Reader Lock**: For read-only operations (multiple readers allowed)
//! - **Writer Lock**: For write operations (exclusive with readers)
//! - **Sync Lock**: For synchronization operations (exclusive with all)
//! - **Provider Lock**: For StorageProvider-level operations (highest precedence)

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::RwLock;

use crate::lock_utils::{lock_read, lock_write};

use bsv_rs::wallet::{
    AbortActionArgs, AbortActionResult, CreateActionArgs, InternalizeActionArgs, ListActionsArgs,
    ListActionsResult, ListCertificatesArgs, ListCertificatesResult, ListOutputsArgs,
    ListOutputsResult, RelinquishCertificateArgs, RelinquishOutputArgs,
};

use crate::error::{Error, Result};
use crate::services::cadence::OfferPace;
use crate::services::post_answer::Said;
use crate::services::WalletServices;
use chrono::{DateTime, Utc};

use crate::storage::{
    entities::{
        TableCertificate, TableCertificateField, TableOutput, TableOutputBasket, TableProvenTxReq,
        TableSettings, TableSyncState, TableTransaction, TableUser,
    },
    AuthId, FindCertificatesArgs, FindOutputBasketsArgs, FindOutputsArgs, FindProvenTxReqsArgs,
    FindTransactionsArgs, MonitorStorage, ProcessSyncChunkResult, PurgeParams, PurgeResults,
    RequestSyncChunkArgs, ReviewStatusResult, StorageCreateActionResult,
    StorageInternalizeActionResult, StorageProcessActionArgs, StorageProcessActionResults,
    SyncChunk, SyncMap, SyncOffset, TrxToken, TxSynchronizedStatus, WalletStorageInfo,
    WalletStorageProvider, WalletStorageReader, WalletStorageSync, WalletStorageWriter,
};

/// A wrapper around a storage provider with cached state.
#[derive(Clone)]
pub struct ManagedStorage {
    /// The underlying storage provider (also implements MonitorStorage).
    pub storage: Arc<dyn MonitorStorage>,
    /// Whether the storage is available and initialized.
    pub is_available: bool,
    /// Whether the storage supports full StorageProvider interface.
    pub is_storage_provider: bool,
    /// Cached settings from the storage.
    pub settings: Option<TableSettings>,
    /// Cached user record from the storage.
    pub user: Option<TableUser>,
}

impl ManagedStorage {
    /// Creates a new managed storage wrapper.
    pub fn new(storage: Arc<dyn MonitorStorage>) -> Self {
        let is_storage_provider = storage.is_storage_provider();
        Self {
            storage,
            is_available: false,
            is_storage_provider,
            settings: None,
            user: None,
        }
    }

    /// Whether the manager has opened this store: it answered
    /// `make_available` and the wallet's user row, both held here.
    fn is_open(&self) -> bool {
        self.is_available && self.settings.is_some() && self.user.is_some()
    }
}

/// Whether the active is enabled, the one answer of `is_active_enabled` and
/// of `is_enabled` in `get_stores`: an active is held, its row names it, no
/// store conflicts, every open store's row names it (a store pushed and not
/// yet open holds no row and no role), and no `set_active` transition is
/// unfinished.
fn active_enabled(
    stores: &[ManagedStorage],
    active_index: Option<usize>,
    conflicting: &[usize],
    unfinished: bool,
) -> bool {
    let Some(key) = active_index
        .and_then(|idx| stores.get(idx))
        .filter(|s| s.is_open())
        .and_then(|s| s.settings.as_ref())
        .map(|settings| &settings.storage_identity_key)
    else {
        return false;
    };
    !unfinished
        && conflicting.is_empty()
        && stores
            .iter()
            .filter(|s| s.is_open())
            .all(|s| s.user.as_ref().and_then(|u| u.active_storage.as_ref()) == Some(key))
}

/// A store's answers to its open: itself, its settings and its row of the
/// wallet's user.
type Opened = (Arc<dyn MonitorStorage>, TableSettings, TableUser);

/// Marks the stores that answered open, each found by its object.
fn mark_open(stores: &mut [ManagedStorage], opened: Vec<Opened>) {
    for (storage, settings, user) in opened {
        if let Some(store) = stores
            .iter_mut()
            .find(|s| Arc::ptr_eq(&s.storage, &storage))
        {
            store.settings = Some(settings);
            store.user = Some(user);
            store.is_available = true;
        }
    }
}

/// Default lock acquisition timeout in seconds.
const LOCK_TIMEOUT_SECS: u64 = 30;

/// Lock queue for managing concurrent access.
/// Uses a Semaphore(1) for FIFO mutual exclusion with automatic release on drop.
/// This ensures locks are released even when tasks are aborted or panic.
type LockQueue = Arc<tokio::sync::Semaphore>;

/// Manages multiple storage providers with active/backup semantics.
///
/// # Features
///
/// - **Multi-storage**: Manages one active and multiple backup storage providers
/// - **Synchronization**: Syncs state from active to backups
/// - **Conflict detection**: Detects when providers disagree on active selection
/// - **Concurrency control**: Lock queues for reader/writer/sync operations
///
/// # Example
///
/// ```rust,ignore
/// use bsv_wallet_toolbox_rs::managers::WalletStorageManager;
///
/// // Create manager with active and backup storages
/// let manager = WalletStorageManager::new(
///     identity_key.to_string(),
///     Some(active_storage),
///     Some(vec![backup_storage]),
/// );
///
/// // Initialize and make available
/// let settings = manager.make_available().await?;
///
/// // Use with locking
/// let result = manager.run_as_writer(|writer| async {
///     writer.create_action(&auth, args).await
/// }).await?;
/// ```
pub struct WalletStorageManager {
    /// All configured stores including active, backups, and conflicting,
    /// each object listed once (`new`, `list_once`); two objects are two
    /// stores, whatever their storage identity keys. Stores are only
    /// appended, so an index names one store.
    stores: RwLock<Vec<ManagedStorage>>,

    /// Whether makeAvailable has been called and storage is ready.
    is_available: RwLock<bool>,

    /// The current active store index (in stores vec).
    active_index: RwLock<Option<usize>>,

    /// Indices of backup stores.
    backup_indices: RwLock<Vec<usize>>,

    /// Indices of stores with conflicting active selection.
    conflicting_indices: RwLock<Vec<usize>>,

    /// Authentication identifier for the user.
    auth_id: RwLock<AuthId>,

    /// The configured services, shared with the stores.
    services_sync: std::sync::RwLock<Option<Arc<dyn WalletServices>>>,

    /// The stores the services go to. `set_services` is a sync trait method
    /// that a caller may run on a runtime's thread, where waiting on an
    /// async lock panics: it reads this and never `stores`. Held by
    /// `set_services` and by an added store's hand-over, so no store is left
    /// with services older than the manager's; never across an await.
    service_stores: std::sync::Mutex<ServiceStores>,

    /// Cached settings from the active store for synchronous
    /// `WalletStorageReader::get_settings()`. Updated when `make_available()` completes.
    cached_settings: std::sync::RwLock<Option<TableSettings>>,

    /// Lock queue for reader operations.
    reader_locks: LockQueue,

    /// Lock queue for writer operations.
    writer_locks: LockQueue,

    /// Lock queue for sync operations.
    sync_locks: LockQueue,

    /// Lock queue for storage provider operations.
    #[allow(dead_code)]
    provider_locks: LockQueue,

    /// One `set_active` transition at a time; no other operation waits on it.
    set_active_lock: tokio::sync::Mutex<()>,

    /// The receive doors share it and a switch of the active holds it alone:
    /// a door leaves the queues while it waits for a broadcaster
    /// (`storage/door_wait.rs`) and writes its answer on the store it began
    /// on. Taken ahead of the queues.
    doors: tokio::sync::RwLock<()>,

    /// One open (`make_available` past its answer when every store is
    /// open) at a time: a second open waits for the one running and then
    /// finds the stores it opened open. Never taken while a state lock is
    /// held; taken under the transition lock when a `set_active` opens.
    open_lock: tokio::sync::Mutex<()>,

    /// A `set_active` transition has begun and is neither finished nor
    /// undone. Set before any call of one that can write a store's row;
    /// cleared by the partition that ends it (`partition_on`). While set the
    /// manager answers its active as not enabled, and a row that names the
    /// switch's other side is no conflict (`partition`).
    switch_unfinished: std::sync::atomic::AtomicBool,

    /// The least word a received payment is taken on, once a wallet has
    /// named it (`set_received_take`): handed to each store as it opens, so
    /// it holds on whichever becomes the active. `None`, as in
    /// `WalletOptions`: nobody has, and each store keeps its own.
    received_take: std::sync::Mutex<Option<crate::storage::ReceivedTake>>,
}

/// The stores the services go to, and the one whose broadcast memory they
/// use.
struct ServiceStores {
    /// Every store, in the order of the manager's `stores`: a store joins
    /// both in one step.
    all: Vec<Arc<dyn MonitorStorage>>,
    /// The active; before the earliest open, the store ahead in the order.
    active: Option<Arc<dyn MonitorStorage>>,
    /// The host's offer pace, for a store that joins later.
    pace: Option<OfferPace>,
}

/// The synced entities in the order the reference's reader takes their
/// offsets (`getSyncChunk.ts`, "in dependency order"): it refuses another.
const ENTITY_NAMES: [&str; 12] = [
    "provenTx",
    "outputBasket",
    "outputTag",
    "txLabel",
    "transaction",
    "output",
    "txLabelMap",
    "outputTagMap",
    "certificate",
    "certificateField",
    "commission",
    "provenTxReq",
];

fn entity_row_count(chunk: &SyncChunk, entity: &str) -> u32 {
    // The length of a list this process holds.
    let len = |n: usize| u32::try_from(n).unwrap_or(u32::MAX);
    match entity {
        "outputBasket" => chunk.output_baskets.as_ref().map(|v| len(v.len())),
        "provenTx" => chunk.proven_txs.as_ref().map(|v| len(v.len())),
        "provenTxReq" => chunk.proven_tx_reqs.as_ref().map(|v| len(v.len())),
        "txLabel" => chunk.tx_labels.as_ref().map(|v| len(v.len())),
        "outputTag" => chunk.output_tags.as_ref().map(|v| len(v.len())),
        "transaction" => chunk.transactions.as_ref().map(|v| len(v.len())),
        "output" => chunk.outputs.as_ref().map(|v| len(v.len())),
        "txLabelMap" => chunk.tx_label_maps.as_ref().map(|v| len(v.len())),
        "outputTagMap" => chunk.output_tag_maps.as_ref().map(|v| len(v.len())),
        "certificate" => chunk.certificates.as_ref().map(|v| len(v.len())),
        "certificateField" => chunk.certificate_fields.as_ref().map(|v| len(v.len())),
        "commission" => chunk.commissions.as_ref().map(|v| len(v.len())),
        _ => None,
    }
    .unwrap_or(0)
}

/// Which `active_storage` a drained chunk's user row carries to the writer.
enum UserActiveStorage {
    /// The reader's: a push from the active store (backups, set_active).
    FromReader,
    /// The writer's own: merging state from a reader cannot change which
    /// store the wallet treats as active (the reference's syncFromReader).
    /// `None` (the manager holds no active for the writer's row) hands the
    /// writer no user row: the writer's row of the user is left as it was.
    Keep(Option<String>),
}

/// Whether two declared chains are one chain: this crate's stores and the
/// reference's declare `main` (or `test`), a store of 0.13 `mainnet` (or
/// `testnet`) (ts-stack 11faa7d16 `storage/sync/syncFailure.ts` 6); every
/// other word is one chain with itself alone.
fn same_chain(a: &str, b: &str) -> bool {
    fn canonical(chain: &str) -> &str {
        match chain {
            "mainnet" => "main",
            "testnet" => "test",
            other => other,
        }
    }
    canonical(a) == canonical(b)
}

/// A row that names the caller's user by the number the caller holds for it
/// names it by the active's (a caller that holds none, by the active's
/// already); one that names another user is refused, in the store's words.
fn renumber(what: &str, user_id: &mut i64, caller: &AuthId, on_active: &AuthId) -> Result<()> {
    let to = on_active.user_id.ok_or(Error::AuthenticationRequired)?;
    if *user_id != caller.user_id.unwrap_or(to) {
        return Err(Error::AccessDenied(format!(
            "{what} user_id does not match auth"
        )));
    }
    *user_id = to;
    Ok(())
}

async fn drain_sync_chunks(
    reader: Arc<dyn MonitorStorage>,
    writer: Arc<dyn MonitorStorage>,
    identity_key: &str,
    user_active: UserActiveStorage,
) -> Result<(u32, u32)> {
    let reader_settings = reader.make_available().await?;
    let drain = drain_chunks(reader, reader_settings, writer, identity_key, user_active);
    crate::storage::sync_scope::scope(drain).await
}

/// `sum` and `more`; where that is past what a count holds, an error that names
/// the chunk of this sync that brought `more`, by its place from 1.
fn added(sum: u32, more: u32, what: &str, chunk: u64) -> Result<u32> {
    sum.checked_add(more).ok_or_else(|| {
        Error::SyncError(format!(
            "chunk {chunk} of the sync: {what}, {more}, are past what a count holds beside the {sum} before it"
        ))
    })
}

async fn drain_chunks(
    reader: Arc<dyn MonitorStorage>,
    reader_settings: TableSettings,
    writer: Arc<dyn MonitorStorage>,
    identity_key: &str,
    user_active: UserActiveStorage,
) -> Result<(u32, u32)> {
    let writer_settings = writer.make_available().await?;
    // Stores of one chain alone, before the writer's user or any chunk (the
    // reference's assertSyncNetwork).
    if !same_chain(&reader_settings.chain, &writer_settings.chain) {
        return Err(Error::SyncError(
            "Live sync requires matching declared network chains on both storage providers."
                .to_string(),
        ));
    }
    // A chunk never creates its user on the writer: the manager makes the
    // writer's user before any chunk, as the reference's
    // loadSyncRequest does with findOrInsertUser.
    writer.find_or_insert_user(identity_key).await?;

    let mut offsets: Vec<SyncOffset> = ENTITY_NAMES
        .iter()
        .map(|name| SyncOffset {
            name: (*name).to_string(),
            offset: 0,
        })
        .collect();

    let mut inserts = 0u32;
    let mut updates = 0u32;
    let mut sync_map = SyncMap::default();

    for chunk_number in 1u64.. {
        let args = RequestSyncChunkArgs {
            from_storage_identity_key: reader_settings.storage_identity_key.clone(),
            to_storage_identity_key: writer_settings.storage_identity_key.clone(),
            identity_key: identity_key.to_string(),
            since: None,
            max_rough_size: 100_000,
            max_items: 1000,
            offsets: offsets.clone(),
        };

        let mut chunk = reader.get_sync_chunk(args.clone()).await?;
        // A sync writes into the writer's user row only an active the
        // manager itself holds. While it holds none (a row it could not
        // read) the chunk goes with no user row: neither an empty active
        // nor the reader's reaches the writer, and every other row of the
        // chunk is merged as before.
        match &user_active {
            UserActiveStorage::Keep(Some(local)) => {
                if let Some(user) = chunk.user.as_mut() {
                    user.active_storage = Some(local.clone());
                }
            }
            UserActiveStorage::Keep(None) => chunk.user = None,
            UserActiveStorage::FromReader => {}
        }

        let mut carried = 0u32;
        for off in offsets.iter_mut() {
            let rows = entity_row_count(&chunk, &off.name);
            let of = "the rows it carries";
            off.offset = added(off.offset, rows, of, chunk_number)?;
            carried = added(carried, rows, of, chunk_number)?;
        }

        let result = writer
            .process_sync_chunk_mapped(args, chunk, &mut sync_map)
            .await?;
        // A failure the writer returns is read ahead of its counts and its
        // `done` (the reference's throwSyncResultError).
        if let Some(error) = result.error {
            return Err(Error::SyncError(error));
        }
        // An unfinished answer must advance the offsets: a chunk that carried
        // no row cannot be followed by another (the reference's
        // assertSyncProgress).
        if !result.done && carried == 0 {
            return Err(Error::InvalidOperation(
                "Sync provider reported an unfinished page without advancing its durable checkpoint."
                    .to_string(),
            ));
        }
        // The writer's own numbers, a remote store's among them.
        let of = "the inserts its answer counts";
        inserts = added(inserts, result.inserts, of, chunk_number)?;
        let of = "the updates its answer counts";
        updates = added(updates, result.updates, of, chunk_number)?;

        if result.done {
            break;
        }
    }

    Ok((inserts, updates))
}

impl WalletStorageManager {
    /// Creates a new storage manager.
    ///
    /// # Arguments
    ///
    /// * `identity_key` - The user's identity public key
    /// * `active` - Optional active storage provider
    /// * `backups` - Optional list of backup storage providers
    ///
    /// Stores are told apart by the object: one given twice is listed once,
    /// at its earliest place, and two objects are two stores, whatever their
    /// storage identity keys. Give each store once.
    pub fn new(
        identity_key: String,
        active: Option<Arc<dyn MonitorStorage>>,
        backups: Option<Vec<Arc<dyn MonitorStorage>>>,
    ) -> Self {
        // The active first (if provided), then the backups.
        let mut stores: Vec<ManagedStorage> = Vec::new();
        for storage in active.into_iter().chain(backups.into_iter().flatten()) {
            if !stores.iter().any(|s| Arc::ptr_eq(&s.storage, &storage)) {
                stores.push(ManagedStorage::new(storage));
            }
        }

        let service_stores = ServiceStores {
            active: stores.first().map(|s| s.storage.clone()),
            all: stores.iter().map(|s| s.storage.clone()).collect(),
            pace: None,
        };
        Self {
            stores: RwLock::new(stores),
            is_available: RwLock::new(false),
            active_index: RwLock::new(None),
            backup_indices: RwLock::new(Vec::new()),
            conflicting_indices: RwLock::new(Vec::new()),
            auth_id: RwLock::new(AuthId::new(identity_key)),
            services_sync: std::sync::RwLock::new(None),
            service_stores: std::sync::Mutex::new(service_stores),
            cached_settings: std::sync::RwLock::new(None),
            reader_locks: Arc::new(tokio::sync::Semaphore::new(1)),
            writer_locks: Arc::new(tokio::sync::Semaphore::new(1)),
            sync_locks: Arc::new(tokio::sync::Semaphore::new(1)),
            provider_locks: Arc::new(tokio::sync::Semaphore::new(1)),
            set_active_lock: tokio::sync::Mutex::new(()),
            doors: tokio::sync::RwLock::new(()),
            open_lock: tokio::sync::Mutex::new(()),
            switch_unfinished: std::sync::atomic::AtomicBool::new(false),
            received_take: std::sync::Mutex::new(None),
        }
    }

    /// Returns whether storage is available and ready.
    pub async fn is_available(&self) -> bool {
        *self.is_available.read().await
    }

    /// Returns whether at least one storage provider is configured.
    pub fn can_make_available(&self) -> bool {
        // Note: This needs to be synchronous for the trait impl
        // We'll check the stores length which is set at construction
        true // Will fail in make_available if no stores
    }

    /// Returns whether the active storage is enabled.
    ///
    /// The active is enabled only if:
    /// 1. An active storage is selected
    /// 2. Its storageIdentityKey matches the user's activeStorage selection
    /// 3. There are no conflicting actives
    /// 4. Every store's row of the wallet's user, as the manager holds it,
    ///    names it (a `set_active` that failed part way leaves them apart)
    /// 5. No `set_active` transition has begun to write without being
    ///    finished or undone (a failure part way, a call dropped at an await)
    pub async fn is_active_enabled(&self) -> bool {
        let stores = self.stores.read().await;
        let active_index = self.active_index.read().await;
        let conflicting = self.conflicting_indices.read().await;
        active_enabled(
            &stores,
            *active_index,
            &conflicting,
            self.switch_unfinished(),
        )
    }

    /// The least word a wallet has named, to hand to a store that opens.
    fn named_received_take(&self) -> Option<crate::storage::ReceivedTake> {
        *self
            .received_take
            .lock()
            .unwrap_or_else(|held| held.into_inner())
    }

    fn switch_unfinished(&self) -> bool {
        self.switch_unfinished
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn set_switch_unfinished(&self, unfinished: bool) {
        self.switch_unfinished
            .store(unfinished, std::sync::atomic::Ordering::SeqCst);
    }

    /// The stores that are open (`ManagedStorage::is_open`), each with its
    /// index, copied out under the stores read lock: a store pushed by
    /// `add_wallet_storage_provider` and not yet opened is not one of the
    /// manager's stores for a transition, and its open calls it alone.
    async fn open_storages(&self) -> Vec<(usize, Arc<dyn MonitorStorage>)> {
        self.stores
            .read()
            .await
            .iter()
            .enumerate()
            .filter(|(_, s)| s.is_open())
            .map(|(i, s)| (i, s.storage.clone()))
            .collect()
    }

    /// Reads each open store's row of the wallet's user again into the
    /// manager's cached rows: a sync may have moved a backup's row since the
    /// manager read it.
    async fn refresh_user_rows(&self) -> Result<()> {
        let identity_key = self.auth_id.read().await.identity_key.clone();
        let storages = self.open_storages().await;
        let mut users = Vec::with_capacity(storages.len());
        for (i, storage) in &storages {
            users.push((*i, storage.find_or_insert_user(&identity_key).await?.0));
        }
        let mut stores = self.stores.write().await;
        for (i, user) in users {
            if let Some(store) = stores.get_mut(i) {
                store.user = Some(user);
            }
        }
        Ok(())
    }

    /// Whether `key` is an open store's.
    async fn is_open_store(&self, key: &str) -> bool {
        self.stores.read().await.iter().any(|s| {
            s.is_open()
                && s.settings
                    .as_ref()
                    .is_some_and(|t| t.storage_identity_key == key)
        })
    }

    /// Refuses a key more than one listed store carries: `set_active` could
    /// not tell which is meant. A store not open answers by the settings it
    /// holds in memory (its open may have failed after it read them), so the
    /// look awaits no store.
    async fn refuse_shared_key(&self, key: &str) -> Result<()> {
        let stores = self.stores.read().await;
        let active_idx = *self.active_index.read().await;
        let names: Vec<String> = stores
            .iter()
            .enumerate()
            .filter_map(|(i, s)| {
                let settings = s
                    .settings
                    .clone()
                    .unwrap_or_else(|| s.storage.get_settings());
                let active = if active_idx == Some(i) {
                    " (active)"
                } else {
                    ""
                };
                (settings.storage_identity_key == key)
                    .then(|| format!("{:?}{active}", settings.storage_name))
            })
            .collect();
        if names.len() < 2 {
            return Ok(());
        }
        Err(Error::InvalidArgument(format!(
            "Storage {key} is the key of {} managed stores: {}. set_active chooses a store by \
             its storage identity key: give each store a key of its own",
            names.len(),
            names.join(", ")
        )))
    }

    /// Whether every open store's cached row of the wallet's user names `key`.
    async fn every_row_names(&self, key: &str) -> bool {
        self.stores
            .read()
            .await
            .iter()
            .filter(|s| s.is_open())
            .all(|s| s.user.as_ref().and_then(|u| u.active_storage.as_deref()) == Some(key))
    }

    /// The active's settings when the manager is available and every store
    /// has been opened: `make_available` then calls no store.
    async fn opened_settings(&self) -> Option<TableSettings> {
        if !*self.is_available.read().await {
            return None;
        }
        let stores = self.stores.read().await;
        let active_idx = self.active_index.read().await;
        if !stores.iter().all(ManagedStorage::is_open) {
            return None;
        }
        (*active_idx)
            .and_then(|idx| stores.get(idx))
            .and_then(|store| store.settings.clone())
    }

    /// Initializes and makes the storage available.
    ///
    /// This method:
    /// 1. Validates all storage providers
    /// 2. Partitions them into active, backups, and conflicting
    /// 3. Sets up the user authentication
    ///
    /// # Returns
    ///
    /// The settings from the active storage.
    pub async fn make_available(&self) -> Result<TableSettings> {
        if let Some(settings) = self.opened_settings().await {
            return Ok(settings);
        }
        // One open at a time: the open lock is held across the stores'
        // calls (no state lock is), so a second open waits here and then
        // finds every store the open ahead of it opened open.
        let _open = self.open_lock.lock().await;
        self.open_locked().await
    }

    /// The open's body, called with the open lock held (`make_available`):
    /// answers at once when
    /// every store is open, else opens the stores still to open.
    async fn open_locked(&self) -> Result<TableSettings> {
        if let Some(settings) = self.opened_settings().await {
            return Ok(settings);
        }

        // No role is reset here: the roles change only through the
        // partition at the open's end, from the rows it read, so every call
        // meanwhile answers on the roles the manager had (none before its
        // earliest open).
        let identity_key = self.auth_id.read().await.identity_key.clone();
        // The stores to initialize, copied out: no state lock is held while
        // a store answers.
        let pending: Vec<Arc<dyn MonitorStorage>> = {
            let stores = self.stores.read().await;
            if stores.is_empty() {
                return Err(Error::InvalidArgument(
                    "Must add at least one storage provider".to_string(),
                ));
            }
            stores
                .iter()
                .filter(|s| !s.is_open())
                .map(|s| s.storage.clone())
                .collect()
        };

        // Initialize each store and find/create its user; the answers of the
        // stores that answered are kept even when a later store fails.
        let mut answered = Vec::with_capacity(pending.len());
        let mut outcome = Ok(());
        for storage in pending {
            let settings = match storage.make_available().await {
                Ok(settings) => settings,
                Err(e) => {
                    outcome = Err(e);
                    break;
                }
            };
            let user = match storage.find_or_insert_user(&identity_key).await {
                Ok((user, _)) => match self.named_received_take() {
                    Some(least) => storage.set_received_take(least).await.map(|()| user),
                    None => Ok(user),
                },
                Err(e) => Err(e),
            };
            match user {
                Ok(user) => answered.push((storage, settings, user)),
                Err(e) => {
                    outcome = Err(e);
                    break;
                }
            }
        }
        // A store of an available manager is marked open and given its role
        // in one step, the partition's: a call dropped before it leaves the
        // store not open, for the next open to take in. A manager not yet
        // available takes no role from an open that failed: every entry
        // opens it again, and that open's partition reads every row.
        if let Err(e) = outcome {
            if !*self.is_available.read().await {
                mark_open(&mut self.stores.write().await, answered);
            } else if !answered.is_empty() {
                self.partition_roles(None, answered).await?;
            }
            return Err(e);
        }
        self.partition_roles(None, answered).await
    }

    /// Partitions the stores into active, backups and conflicting from the
    /// rows of the wallet's user the manager holds, and answers the active's
    /// settings. At the open that finds no active held the rows choose it;
    /// after that the active held stays, whatever the rows name: only
    /// `set_active` moves it (`partition_on`). The other stores are backups
    /// when their rows name the active, else conflicting. While a switch is
    /// unfinished the backups held stay backups, and so is a store whose row
    /// names what the active's row or a backup's names (the switch's two
    /// sides): `set_active` can then still finish or undo the switch.
    async fn partition(&self) -> Result<TableSettings> {
        self.partition_roles(None, Vec::new()).await
    }

    /// The partition that ends a `set_active`: the active is the open store
    /// `key`, a store whose row names another is conflicting, and no switch
    /// is unfinished.
    async fn partition_on(&self, key: &str) -> Result<TableSettings> {
        self.partition_roles(Some(key), Vec::new()).await
    }

    /// The body of `partition` (`to` is `None`) and `partition_on`; an open
    /// hands it the stores that answered (`opened`), marked open here and
    /// nowhere else once the manager is available, so an open store always
    /// has a role.
    ///
    /// All or nothing against a dropped or panicking call: everything it
    /// reads and writes is under the stores write lock and then, taken in this
    /// order, `active_index`, `backup_indices`, `conflicting_indices`,
    /// `auth_id` and `is_available` (each for write): it computes the roles
    /// and writes every field with no await, so an add's partition and a
    /// `set_active`'s never write from roles the other has replaced. A call
    /// dropped while it waits on a lock has changed none of the manager's
    /// fields; once it holds them all it has no await left.
    /// The services take the new active's broadcast memory after them all.
    /// It holds the stores lock from its read of the rows through its
    /// last write: a cached row is written only under that
    /// lock, so no row moves between a partition's read and its writes, and
    /// a partition that read older rows cannot write after one that read
    /// newer. It cannot wait on itself: no caller holds a state lock when it
    /// calls (`make_available` releases the stores before, `set_active` and
    /// the transition hold only the transition lock), it takes the stores
    /// ahead of the five as every other taker does, and a writer queued on
    /// the stores holds no other state lock while it waits.
    ///
    /// The manager's locks, in their one order: the transition lock
    /// (`set_active_lock`, one `set_active` at a time), then `doors` (the
    /// receive doors share it, a transition holds it alone), then the queues'
    /// permits (reader, then writer, then sync: `run_as_*`, and a transition
    /// from its backup to its partition), then the open lock (`open_lock`, one open of
    /// the stores at a time, taken by `make_available` only while the
    /// manager is not available or a store is not yet open), then the state
    /// locks. The transition lock, the permits and the open lock are held
    /// across store calls, by design; none is ever taken while a state lock
    /// is held, an open takes no permit and never the transition lock, and
    /// an open changes the roles only through this partition. A state lock (`stores`, `active_index`, `backup_indices`,
    /// `conflicting_indices`, `auth_id`, `is_available`) is held
    /// only to copy out what a function needs (the stores it will call,
    /// cloned; the indices; the auth) or to write the manager's own fields:
    /// never across a store's call, and never across a call that takes one
    /// of the manager's locks again. A taker of two state locks takes
    /// `stores` ahead of the five above and these in the order above
    /// (`is_active_enabled`, `get_stores`, `get_settings`, `get_active`,
    /// `get_backup_stores`, `get_conflicting_stores`, `auth_on`,
    /// `make_available`'s answer when available,
    /// `checks_received_beef_in_process`, this function), and while it holds
    /// one awaits nothing but the next in that order. So every holder of a
    /// state lock releases it without waiting on a store or on a holder of an
    /// earlier lock in that order, a writer queued on a lock included.
    async fn partition_roles(
        &self,
        to: Option<&str>,
        opened: Vec<Opened>,
    ) -> Result<TableSettings> {
        let mut stores = self.stores.write().await;
        // Every lock, in the order above, the stores still held; no await
        // after them.
        let mut active_index = self.active_index.write().await;
        let mut backup_indices = self.backup_indices.write().await;
        let mut conflicting_indices = self.conflicting_indices.write().await;
        let mut auth = self.auth_id.write().await;
        let mut is_available = self.is_available.write().await;
        mark_open(&mut stores, opened);
        // Only the stores the manager has opened: a store pushed by
        // `add_wallet_storage_provider` whose open has not ended is not yet
        // one of the stores the partition answers for.
        let open: Vec<(usize, &TableUser, &TableSettings)> = stores
            .iter()
            .enumerate()
            .filter_map(|(i, s)| match (s.is_available, &s.user, &s.settings) {
                (true, Some(user), Some(settings)) => Some((i, user, settings)),
                _ => None,
            })
            .collect();
        let names_itself = |user: &TableUser, settings: &TableSettings| {
            user.active_storage.as_ref() == Some(&settings.storage_identity_key)
        };

        let held = match to {
            Some(key) => Some(
                open.iter()
                    .find(|(_, _, settings)| settings.storage_identity_key == key)
                    .map(|&(i, _, _)| i)
                    .ok_or(Error::StorageNotAvailable)?,
            ),
            None => *active_index,
        };
        // With no active held, the store ahead in the order is the default
        // active; a later store whose row names it becomes the active while
        // the current one's row does not name the current one.
        let mut active = match held {
            Some(idx) => open.iter().find(|(i, _, _)| *i == idx).copied(),
            None => open.first().copied(),
        };
        if held.is_none() {
            for &(i, user, settings) in &open {
                if active.is_some_and(|(_, u, s)| !names_itself(u, s))
                    && names_itself(user, settings)
                {
                    active = Some((i, user, settings));
                }
            }
        }
        let active_idx = active.map(|(idx, _, _)| idx);

        // The other stores: backups or conflicting.
        let unfinished = to.is_none() && self.switch_unfinished();
        let was_backup = |i: usize| unfinished && backup_indices.contains(&i);
        let mut agreed: Vec<&String> = Vec::new();
        if let Some((_, user, settings)) = active {
            agreed.push(&settings.storage_identity_key);
            if unfinished {
                agreed.extend(&user.active_storage);
            }
        }
        for (i, user, _) in &open {
            if was_backup(*i) {
                agreed.extend(&user.active_storage);
            }
        }
        let (backups, conflicting): (Vec<_>, Vec<_>) = open
            .into_iter()
            .filter(|(i, _, _)| Some(*i) != active_idx)
            .partition(|(i, user, _)| {
                was_backup(*i)
                    || user
                        .active_storage
                        .as_ref()
                        .is_some_and(|key| agreed.contains(&key))
            });
        let backups: Vec<usize> = backups.into_iter().map(|(i, _, _)| i).collect();
        let conflicting: Vec<usize> = conflicting.into_iter().map(|(i, _, _)| i).collect();

        let active = active.map(|(_, user, settings)| {
            let is_active = (names_itself(user, settings) || unfinished) && conflicting.is_empty();
            (user.user_id, is_active, settings.clone())
        });

        // The writes.
        *active_index = active_idx;
        *backup_indices = backups;
        *conflicting_indices = conflicting;
        if let Some((user_id, is_active, _)) = &active {
            auth.user_id = Some(*user_id);
            auth.is_active = Some(*is_active);
        }
        *is_available = true;
        if to.is_some() {
            self.set_switch_unfinished(false);
        }
        let mut service_stores = self.lock_service_stores();
        service_stores.active = active_idx.map(|idx| stores[idx].storage.clone());

        // Return active settings and update cached_settings for sync access
        match active {
            Some((_, _, settings)) => {
                if let Ok(mut guard) = lock_write(&self.cached_settings) {
                    *guard = Some(settings.clone());
                }
                self.attach_active_memory(&service_stores);
                Ok(settings)
            }
            None => Err(Error::StorageNotAvailable),
        }
    }

    /// Gets the authentication identifier, initializing if needed.
    pub async fn get_auth(&self, must_be_active: bool) -> Result<AuthId> {
        if !*self.is_available.read().await {
            self.make_available().await?;
        }

        let auth = self.auth_id.read().await.clone();

        if must_be_active && !auth.is_active.unwrap_or(false) {
            return Err(Error::AccessDenied(
                "Operation requires active storage".to_string(),
            ));
        }

        Ok(auth)
    }

    /// Gets a reference to the active storage provider.
    async fn get_active(&self) -> Result<Arc<dyn MonitorStorage>> {
        let stores = self.stores.read().await;
        let active_idx = self.active_index.read().await;

        if let Some(idx) = *active_idx {
            if *self.is_available.read().await {
                return Ok(stores[idx].storage.clone());
            }
        }

        Err(Error::InvalidOperation(
            "Active storage not available. Call make_available first.".to_string(),
        ))
    }

    /// The caller's auth as `active` numbers its user. The manager acts for
    /// its own identity alone, as the reference's hands its writer its own
    /// auth: another's is refused. The number is the one the active holds
    /// for that identity, never the caller's: stores number their users
    /// independently, and a caller (a `Wallet`) keeps the number of the
    /// store it was built on.
    async fn auth_on(&self, active: &Arc<dyn MonitorStorage>, auth: &AuthId) -> Result<AuthId> {
        self.check_identity(&auth.identity_key).await?;
        let user_id = self
            .stores
            .read()
            .await
            .iter()
            .find(|s| Arc::ptr_eq(&s.storage, active))
            .and_then(|s| s.user.as_ref())
            .map(|user| user.user_id)
            .ok_or(Error::StorageNotAvailable)?;
        Ok(AuthId {
            user_id: Some(user_id),
            ..auth.clone()
        })
    }

    /// Acquires a lock from the specified queue with a timeout.
    ///
    /// Returns an error if the lock cannot be acquired within `LOCK_TIMEOUT_SECS` seconds.
    async fn acquire_lock(
        queue: &LockQueue,
        lock_name: &str,
    ) -> Result<tokio::sync::OwnedSemaphorePermit> {
        match tokio::time::timeout(
            Duration::from_secs(LOCK_TIMEOUT_SECS),
            Arc::clone(queue).acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_closed)) => Err(Error::LockTimeout(format!(
                "Semaphore closed for {} lock",
                lock_name
            ))),
            Err(_elapsed) => Err(Error::LockTimeout(format!(
                "Timed out after {}s waiting for {} lock",
                LOCK_TIMEOUT_SECS, lock_name
            ))),
        }
    }

    /// `lock`, had within `LOCK_TIMEOUT_SECS` seconds.
    async fn in_time<L>(lock: impl Future<Output = L>, lock_name: &str) -> Result<L> {
        tokio::time::timeout(Duration::from_secs(LOCK_TIMEOUT_SECS), lock)
            .await
            .map_err(|_elapsed| {
                Error::LockTimeout(format!(
                    "Timed out after {LOCK_TIMEOUT_SECS}s waiting for {lock_name} lock"
                ))
            })
    }

    /// Runs a closure with reader lock.
    pub async fn run_as_reader<F, Fut, R>(&self, f: F) -> Result<R>
    where
        F: FnOnce(Arc<dyn MonitorStorage>) -> Fut,
        Fut: Future<Output = Result<R>>,
    {
        let _reader_permit = Self::acquire_lock(&self.reader_locks, "reader").await?;

        if !*self.is_available.read().await {
            self.make_available().await?;
        }

        let active = self.get_active().await?;
        f(active).await
        // _reader_permit drops here — lock released automatically, even on abort/panic
    }

    /// Runs a closure with writer lock.
    pub async fn run_as_writer<F, Fut, R>(&self, f: F) -> Result<R>
    where
        F: FnOnce(Arc<dyn MonitorStorage>) -> Fut,
        Fut: Future<Output = Result<R>>,
    {
        let _permits =
            Self::writer_permits(self.reader_locks.clone(), self.writer_locks.clone()).await?;

        if !*self.is_available.read().await {
            self.make_available().await?;
        }

        let active = self.get_active().await?;
        f(active).await
        // permits drop here — locks released automatically, even on abort/panic
    }

    /// The two permits of the writer lock, in their order.
    async fn writer_permits(
        readers: LockQueue,
        writers: LockQueue,
    ) -> Result<Vec<tokio::sync::OwnedSemaphorePermit>> {
        let reader = Self::acquire_lock(&readers, "reader").await?;
        let writer = Self::acquire_lock(&writers, "writer").await?;
        Ok(vec![reader, writer])
    }

    /// The three permits of the sync lock: while they are held no other call
    /// of the manager reads or writes a store under a lock.
    async fn sync_permits(&self) -> Result<[tokio::sync::OwnedSemaphorePermit; 3]> {
        Ok([
            Self::acquire_lock(&self.reader_locks, "reader").await?,
            Self::acquire_lock(&self.writer_locks, "writer").await?,
            Self::acquire_lock(&self.sync_locks, "sync").await?,
        ])
    }

    /// Runs a closure with sync lock.
    pub async fn run_as_sync<F, Fut, R>(&self, f: F) -> Result<R>
    where
        F: FnOnce(Arc<dyn MonitorStorage>) -> Fut,
        Fut: Future<Output = Result<R>>,
    {
        let _permits = self.sync_permits().await?;

        if !*self.is_available.read().await {
            self.make_available().await?;
        }

        let active = self.get_active().await?;
        f(active).await
        // permits drop here — locks released automatically, even on abort/panic
    }

    /// Sets the wallet services for all storage providers.
    pub async fn set_services(&self, services: Arc<dyn WalletServices>) {
        WalletStorageProvider::set_services(self, services);
    }

    /// Gets the wallet services.
    pub async fn get_services(&self) -> Result<Arc<dyn WalletServices>> {
        lock_read(&self.services_sync)?
            .clone()
            .ok_or_else(|| Error::InvalidOperation("Must call set_services first".to_string()))
    }

    /// The stores the services go to (`service_stores`). A panic of a store
    /// taking its services leaves the list whole, so a poisoned lock is read.
    fn lock_service_stores(&self) -> std::sync::MutexGuard<'_, ServiceStores> {
        self.service_stores
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Hands the services the active's broadcast memory. The stores share
    /// one services object and each store that takes it attaches its own
    /// memory, so this runs after any store took it and after the active
    /// changed: a broadcast is recorded on the active, and a store that is
    /// not active holds the services alone. An active with no memory of its
    /// own (a store that is not local) leaves the last local store's
    /// attached: that a broadcaster took a transaction is true wherever the
    /// record is kept.
    fn attach_active_memory(&self, service_stores: &ServiceStores) {
        let services = lock_read(&self.services_sync)
            .ok()
            .and_then(|services| services.clone());
        let memory = service_stores
            .active
            .as_ref()
            .and_then(|active| active.broadcast_memory());
        if let (Some(services), Some(memory)) = (services, memory) {
            services.set_broadcast_memory(memory);
        }
    }

    /// Adds a new storage provider. It never moves the active store of a
    /// manager that has one: the store joins as a backup when its row of the
    /// wallet's user names the active (or, while a `set_active` is
    /// unfinished, either side of that switch), else as a conflicting store.
    /// When every row names the store added, `set_active` to it moves there.
    /// A call dropped or failed part way leaves the store out, or listed and
    /// not open: the next `make_available`, or `set_active` to it, opens it.
    ///
    /// Stores are told apart by the object: an add of one already listed
    /// lists nothing, finishes what an earlier add left (opens it, gives it
    /// its role) and answers as that add would have. Another object is
    /// another store, whatever its storage identity key. Give each store
    /// once.
    pub async fn add_wallet_storage_provider(
        &self,
        provider: Arc<dyn MonitorStorage>,
    ) -> Result<()> {
        provider.make_available().await?;
        self.list_once(provider).await?;

        // A store listed not open holds no role until this open ends with a
        // partition that takes it in. The manager stays available on the
        // roles it had meanwhile, and after an open that fails, which the
        // next open (`make_available`) tries again.
        self.make_available().await?;
        Ok(())
    }

    /// Lists the store and hands it the services, unless the object is
    /// listed. The look and the writes of both lists are one step under the
    /// stores write lock, with no await: two adds of one store list it once,
    /// and a dropped add leaves it in both lists or in neither.
    async fn list_once(&self, provider: Arc<dyn MonitorStorage>) -> Result<()> {
        let mut stores = self.stores.write().await;
        if stores.iter().any(|s| Arc::ptr_eq(&s.storage, &provider)) {
            return Ok(());
        }
        let mut service_stores = self.lock_service_stores();
        let services = lock_read(&self.services_sync)?.clone();
        if let Some(services) = services {
            provider.set_services(services);
        }
        if let Some(pace) = service_stores.pace {
            // A store that takes no pace is paced by the host that keeps it.
            let _ = provider.set_offer_pace(pace);
        }
        service_stores.all.push(provider.clone());
        stores.push(ManagedStorage::new(provider));
        self.attach_active_memory(&service_stores);
        Ok(())
    }

    /// Gets information about all configured stores.
    pub async fn get_stores(&self) -> Vec<WalletStorageInfo> {
        let stores = self.stores.read().await;
        let active_idx = self.active_index.read().await;
        let backup_indices = self.backup_indices.read().await;
        let conflicting_indices = self.conflicting_indices.read().await;
        let enabled = active_enabled(
            &stores,
            *active_idx,
            &conflicting_indices,
            self.switch_unfinished(),
        );

        let mut result = Vec::new();

        for (i, store) in stores.iter().enumerate() {
            let is_active = active_idx.map(|idx| idx == i).unwrap_or(false);
            let is_backup = backup_indices.contains(&i);
            let is_conflicting = conflicting_indices.contains(&i);

            let is_enabled = is_active && enabled;

            result.push(WalletStorageInfo {
                is_active,
                is_enabled,
                is_backup,
                is_conflicting,
                user_id: store.user.as_ref().map(|u| u.user_id).unwrap_or(0),
                storage_identity_key: store
                    .settings
                    .as_ref()
                    .map(|s| s.storage_identity_key.clone())
                    .unwrap_or_default(),
                storage_name: store
                    .settings
                    .as_ref()
                    .map(|s| s.storage_name.clone())
                    .unwrap_or_default(),
                storage_class: "WalletStorageProvider".to_string(),
                endpoint_url: None,
            });
        }

        result
    }

    /// Gets the active storage's settings.
    pub async fn get_settings(&self) -> Result<TableSettings> {
        let stores = self.stores.read().await;
        let active_idx = self.active_index.read().await;

        if let Some(idx) = *active_idx {
            if let Some(settings) = &stores[idx].settings {
                return Ok(settings.clone());
            }
        }

        Err(Error::StorageNotAvailable)
    }

    /// Gets the active store's identity key.
    pub async fn get_active_store(&self) -> Result<String> {
        Ok(self.get_settings().await?.storage_identity_key)
    }

    /// Gets the backup store identity keys.
    pub async fn get_backup_stores(&self) -> Vec<String> {
        let stores = self.stores.read().await;
        let backup_indices = self.backup_indices.read().await;

        backup_indices
            .iter()
            .filter_map(|&idx| {
                stores
                    .get(idx)
                    .and_then(|s| s.settings.as_ref())
                    .map(|s| s.storage_identity_key.clone())
            })
            .collect()
    }

    /// Gets the conflicting store identity keys.
    pub async fn get_conflicting_stores(&self) -> Vec<String> {
        let stores = self.stores.read().await;
        let conflicting_indices = self.conflicting_indices.read().await;

        conflicting_indices
            .iter()
            .filter_map(|&idx| {
                stores
                    .get(idx)
                    .and_then(|s| s.settings.as_ref())
                    .map(|s| s.storage_identity_key.clone())
            })
            .collect()
    }

    /// The manager serves its own identity alone, as the reference's
    /// StorageSyncReader and syncToWriter refuse another: every sync entry
    /// that takes an identity calls this before anything else, and every
    /// call that carries an auth by `auth_on`.
    async fn check_identity(&self, identity_key: &str) -> Result<()> {
        if identity_key != self.auth_id.read().await.identity_key {
            return Err(Error::AccessDenied("Identity key mismatch".to_string()));
        }
        Ok(())
    }

    /// The active store's user row's `active_storage`, as this manager holds it.
    async fn active_user_active_storage(&self) -> Option<String> {
        let idx = (*self.active_index.read().await)?;
        let stores = self.stores.read().await;
        stores.get(idx)?.user.as_ref()?.active_storage.clone()
    }

    /// Synchronizes from a reader storage to the active storage.
    pub async fn sync_from_reader(
        &self,
        identity_key: &str,
        reader: Arc<dyn MonitorStorage>,
    ) -> Result<SyncResult> {
        self.check_identity(identity_key).await?;
        self.get_auth(false).await?;

        let reader_settings = reader.make_available().await?;
        let mut log = String::new();

        self.run_as_sync(|active| async move {
            // Read under the sync lock, as the reference does: a switch that
            // ran while this call waited has moved the active.
            let local_active = self.active_user_active_storage().await;
            let writer_settings = active.get_settings();
            log.push_str(&format!(
                "syncFromReader from {} to {}\n",
                reader_settings.storage_name, writer_settings.storage_name
            ));

            let (inserts, updates) = drain_sync_chunks(
                reader.clone(),
                active,
                identity_key,
                UserActiveStorage::Keep(local_active),
            )
            .await?;

            log.push_str(&format!(
                "syncFromReader complete: {} inserts, {} updates\n",
                inserts, updates
            ));

            Ok(SyncResult {
                inserts,
                updates,
                log,
            })
        })
        .await
    }

    /// The backups, copied out: no state lock is held while one syncs.
    async fn backups(&self) -> Vec<Arc<dyn MonitorStorage>> {
        let stores = self.stores.read().await;
        let backup_indices = self.backup_indices.read().await;
        backup_indices
            .iter()
            .filter_map(|&idx| stores.get(idx).map(|s| s.storage.clone()))
            .collect()
    }

    /// Updates all backup storages from the active storage.
    pub async fn update_backups(&self) -> Result<String> {
        // Under the sync lock: a switch this call waited behind has moved the
        // backups.
        let (auth, backups) = self
            .run_as_sync(|_| async { Ok((self.get_auth(true).await?, self.backups().await)) })
            .await?;
        let mut log = String::new();
        log.push_str(&format!(
            "BACKUP CURRENT ACTIVE TO {} STORES\n",
            backups.len()
        ));

        // A `set_active` from another task can run between two of these
        // syncs: each backup is synced only while it is still a backup, as
        // read under the sync lock.
        for backup in backups {
            match self
                .sync_to_writer_from_active(&auth.identity_key, backup.clone(), true)
                .await?
            {
                Some(sync_result) => log.push_str(&sync_result.log),
                None => log.push_str(&format!(
                    "syncToWriter passes over {}: no longer a backup\n",
                    backup.storage_name()
                )),
            }
        }

        Ok(log)
    }

    /// Synchronizes from the active storage to a writer storage.
    pub async fn sync_to_writer(
        &self,
        identity_key: &str,
        writer: Arc<dyn MonitorStorage>,
    ) -> Result<SyncResult> {
        self.sync_to_writer_from_active(identity_key, writer, false)
            .await
            .and_then(|synced| synced.ok_or(Error::StorageNotAvailable))
    }

    /// The body of `sync_to_writer`; with `backups_only`, `None` (no sync)
    /// when the writer is not one of the manager's backups once the sync lock
    /// is held.
    async fn sync_to_writer_from_active(
        &self,
        identity_key: &str,
        writer: Arc<dyn MonitorStorage>,
        backups_only: bool,
    ) -> Result<Option<SyncResult>> {
        self.check_identity(identity_key).await?;
        let writer_settings = writer.make_available().await?;

        self.run_as_sync(|active| async move {
            if backups_only
                && !self
                    .backups()
                    .await
                    .iter()
                    .any(|backup| Arc::ptr_eq(backup, &writer))
            {
                return Ok(None);
            }
            Self::push_to(active, writer, &writer_settings, identity_key)
                .await
                .map(Some)
        })
        .await
    }

    /// Syncs `active` to `writer`, the caller holding the sync lock.
    async fn push_to(
        active: Arc<dyn MonitorStorage>,
        writer: Arc<dyn MonitorStorage>,
        writer_settings: &TableSettings,
        identity_key: &str,
    ) -> Result<SyncResult> {
        let mut log = format!(
            "syncToWriter from {} to {}\n",
            active.get_settings().storage_name,
            writer_settings.storage_name
        );
        let (inserts, updates) =
            drain_sync_chunks(active, writer, identity_key, UserActiveStorage::FromReader).await?;
        log.push_str(&format!(
            "syncToWriter complete: {} inserts, {} updates\n",
            inserts, updates
        ));
        Ok(SyncResult {
            inserts,
            updates,
            log,
        })
    }

    /// Sets a new active storage from among the current stores, chosen by its
    /// storage identity key. A key more than one listed store carries is
    /// refused, `Error::InvalidArgument`, and no store's row or role changes.
    ///
    /// One transition at a time: a second call waits for the one running, on a
    /// lock no other operation of the manager takes. The call answers
    /// unchanged only when the store is the manager's active and every
    /// store's row of the wallet's user, read again from the store, names
    /// it; otherwise it backs up the active and writes the store's key to
    /// every store whose row does not name it. A transition that fails part
    /// way leaves the manager available on the active it had: the stores
    /// whose call succeeded already name the new active, in their rows and
    /// in the manager's cached rows, so while the rows disagree the manager
    /// does not answer its active as enabled, and a retry of the call, or a
    /// call back to the old active, runs the transition again. After an
    /// error the manager reads every store's row again (a store may have
    /// written its row and lost its answer); the row of a store that cannot
    /// be read is held as naming no active until a later call reads it.
    /// A store added meanwhile joins beside the active (`partition`). Refused
    /// while a store conflicts, or while the active's own row names another
    /// store, but for the one store every row names (`follow_the_rows`).
    /// A call dropped once its transition has begun (a host's timeout), or
    /// one whose store panics, leaves the manager answering not enabled
    /// until a later call completes or reads every store's row again.
    ///
    /// The sync lock is held from the backup to the partition, as the
    /// reference runs its setActive inside runAsSync: a call accepted before
    /// is in the backup, and one made meanwhile waits and is answered by the
    /// active the transition left. A caller waits `LOCK_TIMEOUT_SECS` at
    /// most and is then answered `Error::LockTimeout`, nothing written.
    pub async fn set_active(&self, storage_identity_key: &str) -> Result<String> {
        let _transition = self.set_active_lock.lock().await;
        // A manager not yet available is opened (the open lock, then the
        // stores). An available one is not: no open changes its roles but
        // through a partition, so the no-op is decided over the open stores
        // without waiting for an add's open, and a store pushed meanwhile
        // is not open and is not read.
        if !*self.is_available.read().await {
            self.make_available().await?;
        }

        // A key no open store has may be that of a store whose add was
        // dropped or failed: the stores still to open are opened, for this
        // key alone. One that fails is the answer unless the target opened.
        if !self.is_open_store(storage_identity_key).await {
            let opened = self.make_available().await;
            if !self.is_open_store(storage_identity_key).await {
                opened?;
                return Err(Error::InvalidArgument(format!(
                    "Storage {} not found in managed stores",
                    storage_identity_key
                )));
            }
        }

        self.refuse_shared_key(storage_identity_key).await?;

        // The no-op is decided from the stores' rows, read again, and not
        // from the manager's own view of its active alone.
        self.refresh_user_rows().await?;
        let current_active = self.get_active_store().await?;
        if storage_identity_key == current_active
            && self.every_row_names(storage_identity_key).await
        {
            // Every row names the active: a partition over those rows keeps
            // it and answers it as enabled. While a switch is unfinished the
            // partition runs whatever the manager's fields say, so what a
            // dropped call left of them is rebuilt from the rows just read.
            if self.switch_unfinished() || !self.auth_id.read().await.is_active.unwrap_or(false) {
                self.partition_on(storage_identity_key).await?;
            }
            return Ok(format!("setActive to {} unchanged\n", storage_identity_key));
        }

        // No receive door is between its writes.
        let _doors = Self::in_time(self.doors.write(), "door").await?;
        // Held until the manager's active is decided, an error's reread and
        // partition included. A lock not had in time has begun nothing.
        let _permits = self.sync_permits().await?;

        // The active is not one to switch from as the roles stand (a store
        // conflicts, or the active's own row names another): the rows, read
        // again under the lock, may have settled that.
        if !self.auth_id.read().await.is_active.unwrap_or(false) {
            self.refresh_user_rows().await?;
            self.partition().await?;
            let settled = self.auth_id.read().await.is_active.unwrap_or(false);
            if !settled && self.every_row_names(storage_identity_key).await {
                return self.follow_the_rows(storage_identity_key).await;
            }
        }
        self.get_auth(true).await?;

        // From here a store's row may be written (the backups' syncs carry
        // the active's row): until a partition ends the switch the manager
        // answers not enabled. A call dropped at any await below, or a
        // store's panic, leaves the mark set; the lock above is released
        // with the dropped future.
        self.set_switch_unfinished(true);
        let mut backing_up = false;
        let outcome = self
            .set_active_transition(storage_identity_key, &mut backing_up)
            .await;
        if outcome.is_err() {
            // A store may have written its row and then failed to answer
            // (a storage client whose reply was lost): no cached row is
            // trusted after an error inside the transition. When every
            // store was read and every row names one store, the manager is
            // partitioned on that store: it is its
            // active (the target, when the switch in fact completed and one
            // answer was lost; the old active, when nothing was written).
            // Otherwise it stays on the active it had, not enabled. The
            // condition that every store was read cannot by itself decide
            // the outcome: the row of a store that cannot be read is held as
            // naming no active, so `store_every_row_names` is already none
            // then. It is kept as a safety net, should that hold ever change.
            // A backup that began and did not end leaves the manager on the
            // active it had whatever the rows name: a sync writes the row
            // ahead of the rest, so the store named may lack what the
            // active holds.
            let every_read = self.reread_user_rows_after_error().await;
            let whole = !backing_up || self.every_row_names(&current_active).await;
            if every_read && whole {
                if let Some(key) = self.store_every_row_names().await {
                    // The partition reads no store; it fails only when `key`
                    // is not an open store's, which was just read.
                    let _ = self.partition_on(&key).await;
                }
            }
        }
        outcome
    }

    /// The switch to a store every row already names, the active's own row
    /// among them, called with the sync lock held: no row is written. What
    /// the active holds is synced to that store, then the manager moves to
    /// it. No role changes before the end: a failure leaves the manager as it
    /// was, and refuses a call back to an active that may lack what the store
    /// the rows name holds.
    async fn follow_the_rows(&self, key: &str) -> Result<String> {
        let identity_key = self.auth_id.read().await.identity_key.clone();
        let active = self.get_active().await?;
        let target = self
            .stores
            .read()
            .await
            .iter()
            .filter(|s| s.is_open())
            .find(|s| {
                s.settings
                    .as_ref()
                    .is_some_and(|t| t.storage_identity_key == key)
            })
            .map(|s| s.storage.clone())
            .ok_or(Error::StorageNotAvailable)?;
        let settings = target.make_available().await?;
        let synced = Self::push_to(active, target, &settings, &identity_key).await?;
        self.partition_on(key).await?;
        Ok(format!("setActive to {key}\n{}", synced.log))
    }

    /// Reads each store's row of the wallet's user again into the manager's
    /// cached rows, store by store; the row of a store that cannot be read
    /// is held as naming no active, so the manager does not answer its
    /// active as enabled until a later call reads it. Answers whether every
    /// store was read.
    async fn reread_user_rows_after_error(&self) -> bool {
        let identity_key = self.auth_id.read().await.identity_key.clone();
        let storages = self.open_storages().await;
        let mut users = Vec::with_capacity(storages.len());
        for (i, storage) in &storages {
            users.push((*i, storage.find_or_insert_user(&identity_key).await.ok()));
        }
        let every_read = users.iter().all(|(_, user)| user.is_some());
        let mut stores = self.stores.write().await;
        for (i, user) in users {
            let Some(store) = stores.get_mut(i) else {
                continue;
            };
            match user {
                Some((user, _)) => store.user = Some(user),
                None => {
                    if let Some(user) = store.user.as_mut() {
                        user.active_storage = None;
                    }
                }
            }
        }
        every_read
    }

    /// The open store every open store's held row names, if there is one.
    async fn store_every_row_names(&self) -> Option<String> {
        let stores = self.stores.read().await;
        let mut open = stores.iter().filter(|s| s.is_open());
        let key = open.next()?.user.as_ref()?.active_storage.clone()?;
        let managed = stores.iter().filter(|s| s.is_open()).any(|s| {
            s.settings
                .as_ref()
                .is_some_and(|t| t.storage_identity_key == key)
        });
        drop(stores);
        (managed && self.every_row_names(&key).await).then_some(key)
    }

    /// The transition's body, called with the sync lock held. `backing_up`
    /// is set while the active's rows are on their way to the backups.
    async fn set_active_transition(
        &self,
        storage_identity_key: &str,
        backing_up: &mut bool,
    ) -> Result<String> {
        let mut log = format!("setActive to {}\n", storage_identity_key);

        // Update backups first, then switch active
        log.push_str("BACKUP CURRENT ACTIVE STATE THEN SET NEW ACTIVE\n");
        let identity_key = self.get_auth(false).await?.identity_key;
        let active = self.get_active().await?;
        let backups = self.backups().await;
        log.push_str(&format!(
            "BACKUP CURRENT ACTIVE TO {} STORES\n",
            backups.len()
        ));
        *backing_up = true;
        for backup in backups {
            let settings = backup.make_available().await?;
            let synced = Self::push_to(active.clone(), backup, &settings, &identity_key).await?;
            log.push_str(&synced.log);
        }
        *backing_up = false;
        // The backups' rows as the backup left them.
        self.refresh_user_rows().await?;

        // Update the user record of every store whose row does not name the
        // new active, each by that store's own row of the wallet's user:
        // stores number their users independently. Each store and its
        // cached row are copied out under the stores read lock, which is
        // released before any store answers; the cached rows of the stores
        // whose call succeeded are written after, under the write lock, as
        // the reference's setActive sets each store's cached row (the
        // re-partition below reads them). Only the open stores: a store
        // being added is opened by its own open, which `set_active` neither
        // calls nor waits for.
        let calls: Vec<(usize, Arc<dyn MonitorStorage>, Option<TableUser>)> = self
            .stores
            .read()
            .await
            .iter()
            .enumerate()
            .filter(|(_, s)| s.is_open())
            .map(|(i, s)| (i, s.storage.clone(), s.user.clone()))
            .collect();
        let mut done = Vec::with_capacity(calls.len());
        let mut outcome = Ok(());
        for (i, storage, row) in calls {
            let Some(user) = row else {
                outcome = Err(Error::StorageNotAvailable);
                break;
            };
            if user.active_storage.as_deref() == Some(storage_identity_key) {
                continue;
            }
            let store_auth = AuthId::with_user_id(&identity_key, user.user_id);
            if let Err(e) = storage.set_active(&store_auth, storage_identity_key).await {
                outcome = Err(e);
                break;
            }
            done.push(i);
        }

        let mut stores = self.stores.write().await;
        for i in done {
            if let Some(user) = stores.get_mut(i).and_then(|s| s.user.as_mut()) {
                user.active_storage = Some(storage_identity_key.to_string());
            }
        }
        drop(stores);
        outcome?;

        // Every store's row now names the new active: the manager moves to
        // it.
        self.partition_on(storage_identity_key).await?;

        Ok(log)
    }
}

/// Result from synchronization operations.
#[derive(Debug, Clone)]
pub struct SyncResult {
    /// Number of records inserted.
    pub inserts: u32,
    /// Number of records updated.
    pub updates: u32,
    /// Log of operations performed.
    pub log: String,
}

// Implement WalletStorageReader for WalletStorageManager (delegate to active)
#[async_trait]
impl WalletStorageReader for WalletStorageManager {
    fn is_available(&self) -> bool {
        // Sync check - will be properly checked in async methods
        true
    }

    fn get_settings(&self) -> TableSettings {
        // Settings are behind an async RwLock in the managed stores; a
        // std::sync::RwLock cache is populated when make_available()
        // completes. A copy taken under the lock; the defaults before.
        lock_read(&self.cached_settings)
            .ok()
            .and_then(|settings| settings.clone())
            .unwrap_or_default()
    }

    fn get_services(&self) -> Result<Arc<dyn WalletServices>> {
        let guard = lock_read(&self.services_sync)?;
        guard.clone().ok_or_else(|| {
            Error::InvalidOperation(
                "Must call set_services first. Services are required for blockchain operations."
                    .to_string(),
            )
        })
    }

    async fn find_certificates(
        &self,
        auth: &AuthId,
        mut args: FindCertificatesArgs,
    ) -> Result<Vec<TableCertificate>> {
        self.run_as_reader(|active| async move {
            let on_active = self.auth_on(&active, auth).await?;
            args.user_id = args.user_id.and(on_active.user_id);
            active.find_certificates(&on_active, args).await
        })
        .await
    }

    async fn find_output_baskets(
        &self,
        auth: &AuthId,
        mut args: FindOutputBasketsArgs,
    ) -> Result<Vec<TableOutputBasket>> {
        self.run_as_reader(|active| async move {
            let on_active = self.auth_on(&active, auth).await?;
            args.user_id = args.user_id.and(on_active.user_id);
            active.find_output_baskets(&on_active, args).await
        })
        .await
    }

    async fn find_outputs(
        &self,
        auth: &AuthId,
        mut args: FindOutputsArgs,
    ) -> Result<Vec<TableOutput>> {
        self.run_as_reader(|active| async move {
            let on_active = self.auth_on(&active, auth).await?;
            args.user_id = args.user_id.and(on_active.user_id);
            active.find_outputs(&on_active, args).await
        })
        .await
    }

    async fn post_record(&self, auth: &AuthId, of: &str) -> Result<crate::storage::PostRecord> {
        self.run_as_reader(|active| async move {
            let on_active = self.auth_on(&active, auth).await?;
            active.post_record(&on_active, of).await
        })
        .await
    }

    async fn received_standing(
        &self,
        auth: &AuthId,
        txid: &str,
    ) -> Result<Option<crate::storage::ReceivedStanding>> {
        self.run_as_reader(|active| async move {
            let on_active = self.auth_on(&active, auth).await?;
            active.received_standing(&on_active, txid).await
        })
        .await
    }

    async fn sent_standing(
        &self,
        auth: &AuthId,
        of: &str,
    ) -> Result<Option<crate::storage::SentStanding>> {
        self.run_as_reader(|active| async move {
            let on_active = self.auth_on(&active, auth).await?;
            active.sent_standing(&on_active, of).await
        })
        .await
    }

    async fn received_payments(
        &self,
        auth: &AuthId,
    ) -> Result<Vec<crate::storage::ReceivedPayment>> {
        self.run_as_reader(|active| async move {
            let on_active = self.auth_on(&active, auth).await?;
            active.received_payments(&on_active).await
        })
        .await
    }

    async fn find_proven_tx_reqs(
        &self,
        args: FindProvenTxReqsArgs,
    ) -> Result<Vec<TableProvenTxReq>> {
        self.run_as_reader(|active| async move { active.find_proven_tx_reqs(args).await })
            .await
    }

    async fn find_transactions(&self, args: FindTransactionsArgs) -> Result<Vec<TableTransaction>> {
        self.run_as_reader(|active| async move { active.find_transactions(args).await })
            .await
    }

    async fn list_actions(
        &self,
        auth: &AuthId,
        args: ListActionsArgs,
    ) -> Result<ListActionsResult> {
        self.run_as_reader(|active| async move {
            let auth = &self.auth_on(&active, auth).await?;
            active.list_actions(auth, args).await
        })
        .await
    }

    async fn list_certificates(
        &self,
        auth: &AuthId,
        args: ListCertificatesArgs,
    ) -> Result<ListCertificatesResult> {
        self.run_as_reader(|active| async move {
            let auth = &self.auth_on(&active, auth).await?;
            active.list_certificates(auth, args).await
        })
        .await
    }

    async fn list_outputs(
        &self,
        auth: &AuthId,
        args: ListOutputsArgs,
    ) -> Result<ListOutputsResult> {
        self.run_as_reader(|active| async move {
            let auth = &self.auth_on(&active, auth).await?;
            active.list_outputs(auth, args).await
        })
        .await
    }
}

#[async_trait]
impl WalletStorageWriter for WalletStorageManager {
    async fn make_available(&self) -> Result<TableSettings> {
        WalletStorageManager::make_available(self).await
    }

    async fn migrate(&self, storage_name: &str, storage_identity_key: &str) -> Result<String> {
        self.run_as_writer(|active| async move {
            active.migrate(storage_name, storage_identity_key).await
        })
        .await
    }

    /// Every store of the manager's, for its identity. Where one of them
    /// holds another's wallet it is `Error::SharedStore`, and none is
    /// destroyed: all are asked first. Each asks again in the write that
    /// deletes it, so one another comes to hold meanwhile is left, and those
    /// ahead of it are gone.
    async fn destroy(&self) -> Result<()> {
        let identity_key = self.auth_id.read().await.identity_key.clone();
        let storages: Vec<_> = self
            .stores
            .read()
            .await
            .iter()
            .map(|s| s.storage.clone())
            .collect();
        if storages.len() > 1 {
            for storage in &storages {
                let asked = storage.find_or_insert_user(&identity_key).await;
                if let Err(refusal @ Error::SharedStore { .. }) = asked {
                    return Err(refusal);
                }
            }
        }
        for storage in storages {
            storage.destroy_for(&identity_key).await?;
        }
        Ok(())
    }

    async fn destroy_for(&self, identity_key: &str) -> Result<()> {
        self.check_identity(identity_key).await?;
        self.destroy().await
    }

    async fn find_or_insert_user(&self, identity_key: &str) -> Result<(TableUser, bool)> {
        let auth = self.get_auth(false).await?;
        if identity_key != auth.identity_key {
            return Err(Error::AccessDenied("Identity key mismatch".to_string()));
        }

        self.run_as_writer(|active| async move { active.find_or_insert_user(identity_key).await })
            .await
    }

    async fn abort_action(
        &self,
        auth: &AuthId,
        args: AbortActionArgs,
    ) -> Result<AbortActionResult> {
        self.run_as_writer(|active| async move {
            let auth = &self.auth_on(&active, auth).await?;
            active.abort_action(auth, args).await
        })
        .await
    }

    async fn create_action(
        &self,
        auth: &AuthId,
        args: CreateActionArgs,
    ) -> Result<StorageCreateActionResult> {
        self.run_as_writer(|active| async move {
            let auth = &self.auth_on(&active, auth).await?;
            active.create_action(auth, args).await
        })
        .await
    }

    async fn create_action_at_door(
        &self,
        auth: &AuthId,
        args: CreateActionArgs,
        door: crate::storage::CreateActionDoor<'_>,
    ) -> std::result::Result<crate::storage::CreateActionDone, crate::storage::DoorRefusal> {
        // The active storage's own door (one transaction on the SQL storage).
        self.run_as_writer(|active| async move {
            let auth = &self.auth_on(&active, auth).await?;
            Ok(active.create_action_at_door(auth, args, door).await)
        })
        .await?
    }

    async fn process_action(
        &self,
        auth: &AuthId,
        args: StorageProcessActionArgs,
    ) -> Result<StorageProcessActionResults> {
        self.run_as_writer(|active| async move {
            let auth = &self.auth_on(&active, auth).await?;
            active.process_action(auth, args).await
        })
        .await
    }

    async fn internalize_action(
        &self,
        auth: &AuthId,
        args: InternalizeActionArgs,
    ) -> Result<StorageInternalizeActionResult> {
        // Under the writer lock, as `run_as_writer`, but for the door's post:
        // no other call waits for the network (`storage/door_wait.rs`).
        let _door = Self::in_time(self.doors.read(), "door").await?;
        let (readers, writers) = (self.reader_locks.clone(), self.writer_locks.clone());
        let take = move || Self::writer_permits(readers.clone(), writers.clone());
        let permits = take().await?;
        if !*self.is_available.read().await {
            self.make_available().await?;
        }
        let queues =
            crate::storage::door_wait::Queues::new(Box::new(move || Box::pin(take())), permits);
        let door = async {
            let active = self.get_active().await?;
            let auth = &self.auth_on(&active, auth).await?;
            active.internalize_action(auth, args).await
        };
        queues.around(door).await
    }

    async fn mark_internalized_tx_failed(&self, txid: &str) -> Result<()> {
        let txid_owned = txid.to_string();
        self.run_as_writer(
            |active| async move { active.mark_internalized_tx_failed(&txid_owned).await },
        )
        .await
    }

    async fn insert_certificate(
        &self,
        auth: &AuthId,
        mut certificate: TableCertificate,
    ) -> Result<i64> {
        self.run_as_writer(|active| async move {
            let on_active = self.auth_on(&active, auth).await?;
            renumber("Certificate", &mut certificate.user_id, auth, &on_active)?;
            active.insert_certificate(&on_active, certificate).await
        })
        .await
    }

    async fn insert_certificate_field(
        &self,
        auth: &AuthId,
        mut field: TableCertificateField,
    ) -> Result<i64> {
        self.run_as_writer(|active| async move {
            let on_active = self.auth_on(&active, auth).await?;
            renumber("Certificate field", &mut field.user_id, auth, &on_active)?;
            active.insert_certificate_field(&on_active, field).await
        })
        .await
    }

    async fn insert_certificate_with_fields(
        &self,
        auth: &AuthId,
        mut certificate: TableCertificate,
        mut fields: Vec<TableCertificateField>,
    ) -> Result<i64> {
        self.run_as_writer(|active| async move {
            let on_active = self.auth_on(&active, auth).await?;
            renumber("Certificate", &mut certificate.user_id, auth, &on_active)?;
            for field in &mut fields {
                renumber("Certificate field", &mut field.user_id, auth, &on_active)?;
            }
            active
                .insert_certificate_with_fields(&on_active, certificate, fields)
                .await
        })
        .await
    }

    async fn relinquish_certificate(
        &self,
        auth: &AuthId,
        args: RelinquishCertificateArgs,
    ) -> Result<i64> {
        self.run_as_writer(|active| async move {
            let auth = &self.auth_on(&active, auth).await?;
            active.relinquish_certificate(auth, args).await
        })
        .await
    }

    async fn relinquish_output(&self, auth: &AuthId, args: RelinquishOutputArgs) -> Result<i64> {
        self.run_as_writer(|active| async move {
            let auth = &self.auth_on(&active, auth).await?;
            active.relinquish_output(auth, args).await
        })
        .await
    }

    async fn update_transaction_status_after_broadcast(
        &self,
        txid: &str,
        outcome: &crate::storage::broadcast::BroadcastOutcome,
    ) -> Result<()> {
        let txid_owned = txid.to_string();
        let outcome_owned = outcome.clone();
        self.run_as_writer(|active| async move {
            active
                .update_transaction_status_after_broadcast(&txid_owned, &outcome_owned)
                .await
        })
        .await
    }

    async fn update_transaction_status_after_post(
        &self,
        txid: &str,
        outcome: &crate::storage::broadcast::BroadcastOutcome,
        words: &[crate::services::PostBeefResult],
        service_error: Option<&str>,
    ) -> Result<()> {
        let txid_owned = txid.to_string();
        let outcome_owned = outcome.clone();
        let words_owned = words.to_vec();
        let fault_owned = service_error.map(str::to_string);
        self.run_as_writer(|active| async move {
            active
                .update_transaction_status_after_post(
                    &txid_owned,
                    &outcome_owned,
                    &words_owned,
                    fault_owned.as_deref(),
                )
                .await
        })
        .await
    }

    async fn review_status(
        &self,
        auth: &AuthId,
        aged_limit: DateTime<Utc>,
    ) -> Result<ReviewStatusResult> {
        self.run_as_writer(|active| async move {
            let auth = &self.auth_on(&active, auth).await?;
            WalletStorageWriter::review_status(active.as_ref(), auth, aged_limit).await
        })
        .await
    }

    async fn purge_data(&self, auth: &AuthId, params: PurgeParams) -> Result<PurgeResults> {
        self.run_as_writer(|active| async move {
            let auth = &self.auth_on(&active, auth).await?;
            WalletStorageWriter::purge_data(active.as_ref(), auth, params).await
        })
        .await
    }
    async fn begin_transaction(&self) -> Result<TrxToken> {
        self.run_as_writer(|active| async move { active.begin_transaction().await })
            .await
    }

    async fn commit_transaction(&self, trx: TrxToken) -> Result<()> {
        self.run_as_writer(|active| async move { active.commit_transaction(trx).await })
            .await
    }

    async fn rollback_transaction(&self, trx: TrxToken) -> Result<()> {
        self.run_as_writer(|active| async move { active.rollback_transaction(trx).await })
            .await
    }
}

#[async_trait]
impl WalletStorageSync for WalletStorageManager {
    async fn find_or_insert_sync_state(
        &self,
        auth: &AuthId,
        storage_identity_key: &str,
        storage_name: &str,
    ) -> Result<(TableSyncState, bool)> {
        self.check_identity(&auth.identity_key).await?;
        self.run_as_sync(|active| async move {
            let auth = &self.auth_on(&active, auth).await?;
            active
                .find_or_insert_sync_state(auth, storage_identity_key, storage_name)
                .await
        })
        .await
    }

    async fn set_active(
        &self,
        auth: &AuthId,
        new_active_storage_identity_key: &str,
    ) -> Result<i64> {
        self.check_identity(&auth.identity_key).await?;
        self.run_as_sync(|active| async move {
            let auth = &self.auth_on(&active, auth).await?;
            active
                .set_active(auth, new_active_storage_identity_key)
                .await
        })
        .await
    }

    async fn get_sync_chunk(&self, args: RequestSyncChunkArgs) -> Result<SyncChunk> {
        self.check_identity(&args.identity_key).await?;
        self.run_as_sync(|active| async move { active.get_sync_chunk(args).await })
            .await
    }

    async fn process_sync_chunk(
        &self,
        args: RequestSyncChunkArgs,
        chunk: SyncChunk,
    ) -> Result<ProcessSyncChunkResult> {
        self.check_identity(&args.identity_key).await?;
        self.run_as_sync(|active| async move { active.process_sync_chunk(args, chunk).await })
            .await
    }
}

#[async_trait]
impl WalletStorageProvider for WalletStorageManager {
    fn is_storage_provider(&self) -> bool {
        false // Manager is not a direct storage provider
    }

    /// The active store's answer, since its `internalize_action` is the one
    /// called; false with no active store chosen yet (the wallet checks).
    async fn checks_received_beef_in_process(&self) -> bool {
        let active = {
            let stores = self.stores.read().await;
            let active = *self.active_index.read().await;
            active.and_then(|idx| stores.get(idx).map(|store| store.storage.clone()))
        };
        match active {
            Some(store) => store.checks_received_beef_in_process().await,
            None => false,
        }
    }

    /// The active store's guard, taken under no lock of the manager's: it
    /// waits for no call in progress. One that holds nothing with no active
    /// store.
    async fn post_in_flight(&self, txids: &[String]) -> crate::storage::PostInFlight {
        match self.get_active().await {
            Ok(active) => active.post_in_flight(txids).await,
            Err(_) => crate::storage::PostInFlight::inert(),
        }
    }

    /// The active store's, its start written and its words reported under
    /// this manager's writer lock, as the wallet's own post is.
    async fn host_post(
        &self,
        beef: &[u8],
        txids: &[String],
    ) -> Result<crate::storage::HostPost<'_>> {
        self.run_as_writer(|active| async move {
            let post = active.host_post(beef, txids).await?;
            Ok(post.reporting_to(self))
        })
        .await
    }

    /// Every store's, not the active's alone: a backup that becomes the
    /// active takes a received payment on the same word. A store that
    /// refuses it (a remote one, for the stricter word) is the call's error.
    async fn set_received_take(&self, least: crate::storage::ReceivedTake) -> Result<()> {
        WalletStorageManager::make_available(self).await?;
        // No store opens meanwhile, so none is passed over.
        let _open = self.open_lock.lock().await;
        for (_, storage) in self.open_storages().await {
            storage.set_received_take(least).await?;
        }
        *self
            .received_take
            .lock()
            .unwrap_or_else(|held| held.into_inner()) = Some(least);
        Ok(())
    }

    /// The active store's: the one that takes the next payment.
    async fn received_take(&self) -> Result<crate::storage::ReceivedTake> {
        self.run_as_reader(|active| async move { active.received_take().await })
            .await
    }

    async fn report_host_post(
        &self,
        named: &[String],
        carried: &[String],
        words: &[crate::services::PostBeefResult],
    ) -> Result<()> {
        self.run_as_writer(
            |active| async move { active.report_host_post(named, carried, words).await },
        )
        .await
    }

    /// The active store's; before the first open, the store ahead in the
    /// order. Empty with no store, as a store answers before `migrate`.
    fn storage_identity_key(&self) -> String {
        self.lock_service_stores()
            .active
            .as_ref()
            .map(|active| active.storage_identity_key())
            .unwrap_or_default()
    }

    /// As [`Self::storage_identity_key`].
    fn storage_name(&self) -> String {
        self.lock_service_stores()
            .active
            .as_ref()
            .map(|active| active.storage_name())
            .unwrap_or_default()
    }

    fn broadcast_memory(
        &self,
    ) -> Option<Arc<dyn crate::services::broadcast_memory::BroadcastMemory>> {
        // A sync trait method: `service_stores` names the active with no
        // async lock.
        self.lock_service_stores()
            .active
            .as_ref()
            .and_then(|active| active.broadcast_memory())
    }

    fn set_services(&self, services: Arc<dyn WalletServices>) {
        let service_stores = self.lock_service_stores();
        if let Ok(mut guard) = lock_write(&self.services_sync) {
            *guard = Some(services.clone());
        }
        for storage in &service_stores.all {
            storage.set_services(services.clone());
        }
        self.attach_active_memory(&service_stores);
    }
}

// =============================================================================
// MonitorStorage Implementation
// =============================================================================

#[async_trait]
impl MonitorStorage for WalletStorageManager {
    /// Every store takes the pace, for whichever is active; one that takes
    /// none (a remote store: its own host paces it) is an error only where
    /// no store takes it.
    fn set_offer_pace(&self, pace: OfferPace) -> Result<()> {
        pace.check()?;
        let mut service_stores = self.lock_service_stores();
        service_stores.pace = Some(pace);
        let mut refused = None;
        let mut taken = false;
        for storage in &service_stores.all {
            match storage.set_offer_pace(pace) {
                Ok(()) => taken = true,
                Err(e) => refused = Some(e),
            }
        }
        refused.filter(|_| !taken).map_or(Ok(()), Err)
    }

    fn reask_is_due(&self) -> bool {
        self.lock_service_stores()
            .active
            .as_ref()
            .is_some_and(|active| active.reask_is_due())
    }

    async fn ask_for_proof_next(&self, txid: &str) -> Result<()> {
        let txid = txid.to_string();
        self.run_as_writer(|active| async move { active.ask_for_proof_next(&txid).await })
            .await
    }

    async fn synchronize_transaction_statuses(&self) -> Result<Vec<TxSynchronizedStatus>> {
        self.run_as_writer(|active| async move { active.synchronize_transaction_statuses().await })
            .await
    }

    // The reorg-resilience surface (0.3.66) forwards to the active storage,
    // so a monitor over the manager drives the same persisted proof gate,
    // tracker state and anchors the active storage's own funnel reads.
    async fn max_acceptable_proof_height(&self) -> Result<u32> {
        self.run_as_writer(|active| async move { active.max_acceptable_proof_height().await })
            .await
    }

    async fn set_max_acceptable_proof_height(&self, height: u32) -> Result<()> {
        self.run_as_writer(
            |active| async move { active.set_max_acceptable_proof_height(height).await },
        )
        .await
    }

    async fn load_header_tracker_state(
        &self,
    ) -> Result<Option<crate::storage::HeaderTrackerState>> {
        self.run_as_writer(|active| async move { active.load_header_tracker_state().await })
            .await
    }

    async fn save_header_tracker_state(
        &self,
        state: &crate::storage::HeaderTrackerState,
    ) -> Result<()> {
        let state = state.clone();
        self.run_as_writer(|active| async move { active.save_header_tracker_state(&state).await })
            .await
    }

    async fn claim_task_run(
        &self,
        task: &str,
        every: std::time::Duration,
        again: std::time::Duration,
    ) -> Result<crate::storage::TaskTurn> {
        let task = task.to_string();
        self.run_as_writer(|active| async move { active.claim_task_run(&task, every, again).await })
            .await
    }

    async fn keep_task_run(&self, task: &str) -> Result<()> {
        let task = task.to_string();
        self.run_as_writer(|active| async move { active.keep_task_run(&task).await })
            .await
    }

    async fn find_proven_txs_by_block_hash(
        &self,
        block_hash: &str,
    ) -> Result<Vec<crate::storage::ProvenTxAnchor>> {
        let block_hash = block_hash.to_string();
        self.run_as_writer(|active| async move {
            active.find_proven_txs_by_block_hash(&block_hash).await
        })
        .await
    }

    async fn find_proven_txs_in_heights(
        &self,
        min_height: u32,
        max_height: u32,
    ) -> Result<Vec<crate::storage::ProvenTxAnchor>> {
        self.run_as_writer(|active| async move {
            active
                .find_proven_txs_in_heights(min_height, max_height)
                .await
        })
        .await
    }

    async fn demote_stale_proof(&self, txid: &str) -> Result<bool> {
        let txid = txid.to_string();
        self.run_as_writer(|active| async move { active.demote_stale_proof(&txid).await })
            .await
    }

    async fn announce_lost_proof(&self, txid: &str) -> Result<crate::storage::BroadcastOutcome> {
        let txid = txid.to_string();
        self.run_as_writer(|active| async move { active.announce_lost_proof(&txid).await })
            .await
    }

    async fn note_lost_proof_refusal(&self, txid: &str, verdict: &str) -> Result<()> {
        let txid = txid.to_string();
        let verdict = verdict.to_string();
        self.run_as_writer(
            |active| async move { active.note_lost_proof_refusal(&txid, &verdict).await },
        )
        .await
    }

    async fn set_proven_tx_block_hash_if_empty(
        &self,
        txid: &str,
        block_hash: &str,
    ) -> Result<bool> {
        let txid = txid.to_string();
        let block_hash = block_hash.to_string();
        self.run_as_writer(|active| async move {
            active
                .set_proven_tx_block_hash_if_empty(&txid, &block_hash)
                .await
        })
        .await
    }

    async fn send_waiting_transactions(
        &self,
        min_transaction_age: Duration,
    ) -> Result<Option<StorageProcessActionResults>> {
        self.run_as_writer(|active| async move {
            active.send_waiting_transactions(min_transaction_age).await
        })
        .await
    }

    async fn abort_abandoned(&self, timeout: Duration) -> Result<()> {
        self.run_as_writer(|active| async move { active.abort_abandoned(timeout).await })
            .await
    }

    async fn un_fail(&self) -> Result<()> {
        self.run_as_writer(|active| async move { active.un_fail().await })
            .await
    }

    async fn review_status(&self) -> Result<ReviewStatusResult> {
        self.run_as_writer(
            |active| async move { MonitorStorage::review_status(active.as_ref()).await },
        )
        .await
    }

    async fn un_fail_without_recheck(&self) -> Result<()> {
        self.run_as_writer(|active| async move { active.un_fail_without_recheck().await })
            .await
    }

    async fn review_status_without_give_back(&self) -> Result<ReviewStatusResult> {
        self.run_as_writer(|active| async move { active.review_status_without_give_back().await })
            .await
    }

    async fn purge_data(&self, params: PurgeParams) -> Result<PurgeResults> {
        self.run_as_writer(|active| async move {
            MonitorStorage::purge_data(active.as_ref(), params).await
        })
        .await
    }

    async fn compact_input_beefs(&self) -> Result<u32> {
        self.run_as_writer(|active| async move {
            MonitorStorage::compact_input_beefs(active.as_ref()).await
        })
        .await
    }

    async fn try_acquire_task_lock(
        &self,
        task_name: &str,
        instance_id: &str,
        ttl: std::time::Duration,
    ) -> Result<bool> {
        let tn = task_name.to_string();
        let iid = instance_id.to_string();
        self.run_as_writer(
            |active| async move { active.try_acquire_task_lock(&tn, &iid, ttl).await },
        )
        .await
    }

    async fn release_task_lock(&self, task_name: &str, instance_id: &str) -> Result<()> {
        let tn = task_name.to_string();
        let iid = instance_id.to_string();
        self.run_as_writer(|active| async move { active.release_task_lock(&tn, &iid).await })
            .await
    }

    // What a status frame says of a transaction goes to the active storage,
    // each form as itself, so the provider a `_by` form names is kept. The
    // reader and writer permits are held for the whole call; a switch of the
    // active takes both (`sync_permits`), so it lands before or after it.
    async fn mark_transaction_seen_on_network(&self, txid: &str) -> Result<bool> {
        let txid = txid.to_string();
        self.run_as_writer(
            |active| async move { active.mark_transaction_seen_on_network(&txid).await },
        )
        .await
    }

    async fn mark_transaction_seen_on_network_by(
        &self,
        txid: &str,
        provider: &str,
    ) -> Result<bool> {
        let txid = txid.to_string();
        let provider = provider.to_string();
        self.run_as_writer(|active| async move {
            active
                .mark_transaction_seen_on_network_by(&txid, &provider)
                .await
        })
        .await
    }

    async fn mark_transaction_rejected(&self, txid: &str, double_spend: bool) -> Result<bool> {
        let txid = txid.to_string();
        self.run_as_writer(|active| async move {
            active.mark_transaction_rejected(&txid, double_spend).await
        })
        .await
    }

    async fn mark_transaction_rejected_by(
        &self,
        txid: &str,
        provider: &str,
        double_spend: bool,
    ) -> Result<bool> {
        let txid = txid.to_string();
        let provider = provider.to_string();
        self.run_as_writer(|active| async move {
            active
                .mark_transaction_rejected_by(&txid, &provider, double_spend)
                .await
        })
        .await
    }

    async fn hear_pushed_word(&self, txid: &str, provider: &str, said: &Said) -> Result<bool> {
        let txid = txid.to_string();
        let provider = provider.to_string();
        let said = said.clone();
        self.run_as_writer(|active| async move {
            active.hear_pushed_word(&txid, &provider, &said).await
        })
        .await
    }

    async fn queue_competitor_proof_asks(&self, txid: &str, competitors: &[String]) -> Result<()> {
        let txid = txid.to_string();
        let competitors = competitors.to_vec();
        self.run_as_writer(|active| async move {
            active
                .queue_competitor_proof_asks(&txid, &competitors)
                .await
        })
        .await
    }

    async fn ingest_push_proof(
        &self,
        txid: &str,
        merkle_path: &[u8],
        block_height: u32,
        block_hash: &str,
    ) -> Result<Option<crate::storage::ProofIngestOutcome>> {
        let txid = txid.to_string();
        let merkle_path = merkle_path.to_vec();
        let block_hash = block_hash.to_string();
        self.run_as_writer(|active| async move {
            active
                .ingest_push_proof(&txid, &merkle_path, block_height, &block_hash)
                .await
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_managed_storage_new() {
        // Basic construction test - full tests require mock storage
    }

    #[test]
    fn test_sync_result() {
        let result = SyncResult {
            inserts: 10,
            updates: 5,
            log: "test".to_string(),
        };
        assert_eq!(result.inserts, 10);
        assert_eq!(result.updates, 5);
    }

    #[test]
    fn test_get_settings_returns_default_before_make_available() {
        // Before make_available() is called, get_settings() should return a
        // default TableSettings (via OnceLock fallback) instead of panicking.
        let manager = WalletStorageManager::new("02dummy_identity_key".to_string(), None, None);
        let settings = WalletStorageReader::get_settings(&manager);
        // Should return the OnceLock default rather than panicking
        assert_eq!(settings.settings_id, 1);
        assert_eq!(settings.chain, "main");
        assert!(settings.storage_identity_key.is_empty());
    }

    /// A panic while the manager's settings or services are held: both are
    /// answered as before.
    #[test]
    fn the_settings_and_the_services_are_answered_after_a_panic_with_them_held() {
        fn panics_while_held<T: Send + Sync>(lock: &std::sync::RwLock<T>) {
            std::thread::scope(|threads| {
                let holder = threads.spawn(|| {
                    let _held = lock.write().unwrap();
                    panic!("planted with the lock held");
                });
                assert!(holder.join().is_err());
            });
        }

        let manager = WalletStorageManager::new("02dummy_identity_key".to_string(), None, None);
        *lock_write(&manager.cached_settings).unwrap() = Some(TableSettings {
            settings_id: 42,
            ..TableSettings::default()
        });
        let services = Arc::new(crate::services::mock::MockWalletServices::builder().build());
        WalletStorageProvider::set_services(&manager, services);
        panics_while_held(&manager.cached_settings);
        panics_while_held(&manager.services_sync);
        assert_eq!(WalletStorageReader::get_settings(&manager).settings_id, 42);
        assert!(WalletStorageReader::get_services(&manager).is_ok());
    }

    #[test]
    fn test_get_settings_returns_cached_settings() {
        // When cached_settings is manually populated, get_settings() should
        // return the cached value.
        let manager = WalletStorageManager::new("02dummy_identity_key".to_string(), None, None);
        // Manually populate the cache (simulating what make_available does)
        {
            let mut guard =
                lock_write(&manager.cached_settings).expect("lock_write should succeed");
            *guard = Some(TableSettings {
                settings_id: 42,
                storage_identity_key: "cached_key".to_string(),
                storage_name: "cached_name".to_string(),
                chain: "testnet".to_string(),
                ..TableSettings::default()
            });
        }
        let settings = WalletStorageReader::get_settings(&manager);
        assert_eq!(settings.settings_id, 42);
        assert_eq!(settings.storage_identity_key, "cached_key");
        assert_eq!(settings.storage_name, "cached_name");
        assert_eq!(settings.chain, "testnet");
    }

    #[test]
    fn test_get_services_returns_error_before_set() {
        // Before set_services() is called, get_services() should return an
        // error instead of panicking.
        let manager = WalletStorageManager::new("02dummy_identity_key".to_string(), None, None);
        let result = WalletStorageReader::get_services(&manager);
        assert!(result.is_err());
        match result {
            Err(ref e) => {
                let err_msg = format!("{}", e);
                assert!(
                    err_msg.contains("set_services"),
                    "Error message should mention set_services, got: {}",
                    err_msg
                );
            }
            Ok(_) => panic!("Expected error but got Ok"),
        }
    }
}

#[cfg(all(test, feature = "sqlite"))]
#[path = "storage_manager_partition_tests.rs"]
mod partition_tests;
