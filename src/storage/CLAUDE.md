# Storage Module
> Abstractions and implementations for persisting BSV wallet state

## Overview

This module provides the storage layer for the wallet toolbox, defining traits for reading, writing, and synchronizing wallet data. It mirrors the TypeScript `@bsv/wallet-toolbox` storage architecture, enabling cross-SDK compatibility. The module supports multiple storage backends through a layered trait hierarchy, allowing both local (SQLite) and remote (JSON-RPC) storage implementations.

## Files

| File | Purpose |
|------|---------|
| `mod.rs` | Module root; exports traits and conditionally compiles storage backends |
| `beef_verification.rs` | BEEF verification; `beef_verification/received.rs` is the one check of a received BEEF both `internalizeAction` doors call |
| `door_wait.rs` | The receive door's wait for a broadcaster (`apart`) holds none of a manager's queues: they are left for the wait and taken again after it; a switch of the active waits for the doors |
| `received.rs` | What a received payment is taken on (`ReceivedTake`) and the typed read of one (`ReceivedStanding`: `ReceivedState`, `ReceivedWord`, and for an action whose word does not cover the payment and one whose word does a `ReceivedSpend`: from which word its coin is spent, and the `ReceivedWait` that says why it waits; of one that ended a `ReceivedEnd`: the cause, as `sent.rs` names it, the rival with its proof's height, the payment it was built on, and when); and what `internalize_action` answered of one (`ReceivedAnswer`: taken, held, failed, one kind for each word of a send result), read by `StorageInternalizeActionResult::answer`, the one reader of the send results' status strings |
| `sent.rs` | Where a payment the wallet sent stands, as `sent_standing` answers it (`SentStanding`: the action's reference, its `SentState`, the one `SentMay`, `SentBecause`, a `ServiceSaid` for each service; only `SentMay::PayAgain` says that a second payment is safe, on a checked proof alone), and what a person may be shown of a word a service said of it (#1094): `HeardWord`, its `HeardKind` (one closed list), the service's text where the kind allows one, and the one table of the names services are shown by (a host's own cleaned and cut). A text is one line; of the rivals a service names no more are read than the four kept. `Unclear` wherever a refusal cannot be told from a timeout, with no text. Witness `sent_tests.rs`, with the word of each of 277 answers beside the one it had at `539997b3` (`tests/vectors/sent_kinds.json`); and `sent_verdict_tests.rs`, over 94,162 answers on the sixteen surfaces it walks, where ARC or Arcade speaks (a post of several transactions and one of several tries among them): no answer that ends a payment is `Unclear`, and none that states a verdict is a fault |
| `fees.rs` | The size of a transaction and the fee this build charges for it, under every feature set: the store's change, the wallet's draft check and a host's read (#1014) |
| `in_flight.rs`, `host_post.rs` | The guard of a post in flight (`PostInFlight`), and the handle of a host's own post (`HostPost`) |
| `traits.rs` | Core trait definitions, associated types, and `TrxToken` (921 lines) |

## Submodules

| Submodule | Feature Flag | Purpose |
|-----------|--------------|---------|
| `entities/` | Always | Database entity structs for the wallet schema (16 table types) |
| `sqlx/` | `sqlite` (`mysql` implies it and adds sqlx's MySQL driver; no MySQL store exists, #684) | Local database storage using SQLx |
| `client/` | `remote` | Remote storage via JSON-RPC to storage.babbage.systems |

## Trait Hierarchy

The storage system uses a layered trait design where each level extends the previous:

```text
WalletStorageReader     - Read-only operations (find, list)
        ↑
WalletStorageWriter     - Read + write operations (create, insert, abort)
        ↑
WalletStorageSync       - Read + write + sync operations (get/process chunks)
        ↑
WalletStorageProvider   - Full provider interface with identity
        ↑
MonitorStorage          - Background monitoring operations
```

### WalletStorageReader

Read-only operations for querying wallet state:

| Method | Description |
|--------|-------------|
| `is_available()` | Check if storage is ready |
| `get_settings()` | Get current `TableSettings` |
| `get_services()` | Get `WalletServices` instance (for BEEF verification, broadcasting, etc.) |
| `find_certificates()` | Query certificates with filters, each with its `fields` where `include_fields` is true |
| `find_output_baskets()` | Query output baskets |
| `find_outputs()` | Query UTXOs with filters |
| `find_proven_tx_reqs()` | Query proof requests |
| `find_transactions()` | Query transactions by status; the call names nobody, as the one before it |
| `received_standing()` | Where a received payment stands (held, taken, ended), on which word, on which it is taken, and whether an action may spend its coin, from which word, and why not; of an ended one, how it ended (`received.rs`); a remote store refuses |
| `received_payments()` | The same of every received payment that has not ended, with its txid, the amount `list_outputs` counts of it once it is taken, and the wallet's own change that waits for it; a remote store refuses |
| `sent_standing()` | Where a payment the wallet made stands (by its reference or its txid; `None` for one it did not make), what its person may do, why no more, and what each service said of it (`sent.rs`); a remote store refuses |
| `list_actions()` | List transactions for a user |
| `list_certificates()` | List certificates for a user |
| `list_outputs()` | List outputs for a user |

### WalletStorageWriter

Write operations (extends `WalletStorageReader`):

| Method | Description |
|--------|-------------|
| `make_available()` | Initialize storage, return settings |
| `migrate()` | Run database migrations |
| `destroy()` | Delete all storage data, whoever's: for the one who owns the store |
| `destroy_for()` | The same for an identity: refused (`SharedStore`), nothing deleted, where another user holds the store's wallet. What `Wallet::destroy` and the manager's call |
| `find_or_insert_user()` | Get a user, or make it; a store holds one wallet, and where another user holds it the identity is refused (`SharedStore`) |
| `abort_action()` | Cancel an in-progress action |
| `create_action()` | Create a new transaction action |
| `process_action()` | Process action after signing |
| `internalize_action()` | Import an external transaction. Whether the payment was taken, is held or failed is the result's `answer()`, never `accepted`, which is `true` for each |
| `insert_certificate()` | Add a certificate |
| `insert_certificate_field()` | Add a certificate field value |
| `relinquish_certificate()` | Verify one match by user, type, certifier and serial, then soft-delete it in one write transaction; zero or multiple matches refuse with `BadRequest` and `Result must exist and be unique.` (#430) |
| `relinquish_output()` | Release an output |
| `update_transaction_status_after_broadcast()` | Update tx/proven_tx_req status after broadcast attempt; `NotFound` for a txid the store holds no transaction of |
| `review_status()` | Review storage status, clean up aged items |
| `purge_data()` | Remove what is old and held twice, never the last copy of a transaction's bytes nor what an ended payment left (`sqlx/storage_sqlx/last_copy.rs`) |
| `begin_transaction()` | Start a new transaction scope, returns `TrxToken` |
| `commit_transaction()` | Commit all operations under a `TrxToken` |
| `rollback_transaction()` | Discard all operations under a `TrxToken` |

### WalletStorageSync

Synchronization operations (extends `WalletStorageWriter`):

| Method | Description |
|--------|-------------|
| `find_or_insert_sync_state()` | Get or create sync state record |
| `set_active()` | Set active storage for a user |
| `get_sync_chunk()` | Get data chunk for sync |
| `process_sync_chunk()` | Apply received sync chunk |

### WalletStorageProvider

Full provider interface (extends `WalletStorageSync`):

| Method | Description |
|--------|-------------|
| `is_storage_provider()` | Always returns `true` |
| `storage_identity_key()` | Get storage's identity key |
| `storage_name()` | Get storage's display name |
| `checks_received_beef_in_process()` | Whether this storage's own `internalize_action` checks a received BEEF in the wallet's process (default false: the wallet checks it first; `StorageSqlx` true; `WalletStorageManager` answers for its active store) |
| `host_post()` | The start of a post the host makes itself by the chain services alone (#1020): the guard and the start over what its bytes carry whole, refused (`FailedAncestor`) where a payment it names or carries has ended, and (`ValidationError`) where it names a txid the store holds anything of and does not carry its bytes; answers a `HostPost`, whose `report(&words)` writes what the store's own post writes, about the payments the store held at the start and no other (by `report_host_post()`, which a host does not call). `StorageSqlx` real, the manager its active store's, a remote store and the default a refusal (`InvalidOperation`) |
| `set_services()` | Set `WalletServices` instance (required before blockchain operations) |
| `set_received_take()` | The least word a received payment is taken on (`WalletOptions::received_take`, called only where the host names one); a change of the stored value is one warning, marker `received_take_changed`; a remote store takes the default alone |
| `received_take()` | The value in force, for a host to show: the store's, `Node` where none was ever given; the manager answers its active store's, a remote store `Node` |

### MonitorStorage

Background monitoring operations (extends `WalletStorageProvider`). Used by the monitor daemon for transaction lifecycle management:

| Method | Description |
|--------|-------------|
| `synchronize_transaction_statuses()` | Fetch merkle proofs for unmined/pending transactions |
| `send_waiting_transactions()` | Broadcast transactions in unsent/sending status |
| `abort_abandoned()` | Cancel stale unsigned/unprocessed transactions |
| `un_fail()` | Attempt recovery of incorrectly failed transactions |
| `review_status()` | Monitor-level status review (no AuthId required); an invalid request fails its transaction, unless it was never broadcast, and voids its created outputs atomically, leaving consumed inputs unchanged; every terminal failed creator's outputs still `spendable = 1` are voided each pass, so a store from 0.13.0 heals on the pass after upgrade (#175) |
| `un_fail_without_recheck()`, `review_status_without_give_back()` | The same two passes without the re-check of locked inputs, and giving no coin back (#1085); refused by the default and by a remote store |
| `purge_data()` | Monitor-level purge (no AuthId required), by the same rule |
| `try_acquire_task_lock()` | Acquire distributed lock for multi-instance support (default: always acquires) |
| `release_task_lock()` | Release a previously acquired task lock (default: no-op) |
| `claim_task_run()`, `keep_task_run()` | Take the next run of a task that runs once in an interval however often its host restarts (`TaskTurn`; the daily `nosend` task alone asks): due again after `again`, an hour, unless the run is then kept, which it is at the first answer of a provider. `StorageSqlx` keeps the last run in `monitor_state`, the manager asks its active store; the default and a remote store keep none |
| `update_proven_tx_req_status()` | Update proven_tx_req status (used by reorg task; default: logs warning) |

This trait mirrors Go's `MonitoredStorage` interface and encapsulates the full logic for each operation: querying, calling external services, and updating records. Note that `review_status()` and `purge_data()` here are monitor-level variants that operate without an `AuthId`, unlike the per-user versions on `WalletStorageWriter`. The `try_acquire_task_lock` / `release_task_lock` methods enable multi-instance monitor support where only one daemon executes each task at a time; they default to single-instance mode (always acquire, no-op release).

## Key Types

### Transaction Token

```rust
pub struct TrxToken { id: u64 }

impl TrxToken {
    pub(crate) fn new() -> Self;  // Unique ID via AtomicU64
    pub fn id(&self) -> u64;
}
```

Opaque token for grouping storage operations into a single database transaction. Obtained via `WalletStorageWriter::begin_transaction()`, closed with `commit_transaction()` or `rollback_transaction()`. Mirrors TypeScript's `TrxToken` interface.

### Authentication

```rust
pub struct AuthId {
    pub identity_key: String,      // User's identity public key (hex)
    pub user_id: Option<i64>,      // Database user ID (after lookup)
    pub is_active: Option<bool>,   // Whether user is active
}

impl AuthId {
    pub fn new(identity_key: impl Into<String>) -> Self;
    pub fn with_user_id(identity_key: impl Into<String>, user_id: i64) -> Self;
}
```

Every storage operation requires an `AuthId` to identify the authenticated user. It is the pair one store gave (`find_or_insert_user`, or the manager's `get_auth`); `StorageSqlx` serves one identity once it holds something: another is refused with `SharedStore`, and a number that is not its user's, or none, with `AuthenticationRequired`.

### Storage Info

```rust
pub struct WalletStorageInfo {
    pub is_active: bool,
    pub is_enabled: bool,
    pub is_backup: bool,
    pub is_conflicting: bool,
    pub user_id: i64,
    pub storage_identity_key: String,
    pub storage_name: String,
    pub storage_class: String,
    pub endpoint_url: Option<String>,
}
```

Provides metadata about a configured storage provider instance.

### Query Arguments

| Type | Purpose |
|------|---------|
| `Paged` | Pagination with `offset` and `limit` |
| `FindSincePagedArgs` | Base for paginated queries with `since` timestamp |
| `FindCertificatesArgs` | Filter by certifiers, types, include fields |
| `FindOutputBasketsArgs` | Filter by user, name |
| `FindOutputsArgs` | Filter by basket, txid, vout, tx_status |
| `FindProvenTxReqsArgs` | Filter by status, txids |

### Result Types

| Type | Purpose |
|------|---------|
| `StorageCreateActionResult` | Result of creating a transaction action |
| `StorageCreateTransactionInput` | Input details for transaction creation |
| `StorageCreateTransactionOutput` | Output details for transaction creation |
| `StorageProcessActionResults` | Results after processing signed action |
| `StorageInternalizeActionResult` | Result of importing external transaction; `answer()` reads it as a `ReceivedAnswer`, held for anything it cannot read, failed wherever a send result of the payment reads `failed`, and the one reader of it, the wallet's own call included. A local store answers a received payment as taken only where it then holds it as taken. The answer beside what the store holds, road by road: `tests/received_door_answer_tests.rs` |
| `SendWithResult` | Status of a sent transaction |
| `ReviewActionResult` | Result of non-delayed broadcast |
| `ReviewStatusResult` | Log output from `review_status()` |
| `PurgeParams` | Parameters for `purge_data()` (max_age_days, purge_completed, purge_failed) |
| `PurgeResults` | Count and log from `purge_data()` |
| `AdminStatsResult` | Aggregate statistics (users, transactions, outputs, etc.) |

### Sync Types

| Type | Purpose |
|------|---------|
| `RequestSyncChunkArgs` | Parameters for requesting sync data |
| `SyncOffset` | Offset tracking for each entity type |
| `SyncChunk` | Data payload for synchronization |
| `ProcessSyncChunkResult` | Result with insert/update counts |

### Enums

| Enum | Values | Purpose |
|------|--------|---------|
| `StorageProvidedBy` | `You`, `Storage`, `YouAndStorage` | Who provided an input/output |
| `ReviewActionResultStatus` | `Success`, `DoubleSpend`, `ServiceError`, `InvalidTx` | Broadcast result |
| `BeefVerificationMode` | `Strict`, `TrustKnown`, `Disabled` | BEEF merkle proof verification mode |

### BEEF Verification

`internalize_action` verifies the AtomicBEEF's structure, roots, spends and mining context before writing: `InvalidBeef` names invalid bytes, `SpendRefused` preserves the verifier's spend reason, and a header fault holds the call with `ServiceError` and nothing stored.

```rust
pub enum BeefVerificationMode {
    Strict,     // Verify all BEEF merkle proofs (default)
    TrustKnown, // Skip verification for known transactions
    Disabled,   // Disable verification entirely
}
```

Controls how BEEF (Background Evaluation Extended Format) transactions are verified against the blockchain when internalizing or creating actions.

### Monitor Types

| Type | Purpose |
|------|---------|
| `TxSynchronizedStatus` | Result from `synchronize_transaction_statuses` with txid, status, and optional merkle proof data |

## Storage Implementations

### StorageSqlx (feature: `sqlite`; `mysql` implies it)

Local database storage using SQLx, SQLite-typed throughout (`Pool<Sqlite>`,
`SqliteConnection`). The `mysql` feature adds sqlx's MySQL driver and implies
`sqlite`; no MySQL store exists (#684).

```rust
use bsv_wallet_toolbox::storage::StorageSqlx;

// File-based SQLite
let storage = StorageSqlx::open("wallet.db").await?;

// In-memory for testing
let storage = StorageSqlx::in_memory().await?;

// Initialize
storage.migrate("my-wallet", &storage_identity_key).await?;
let settings = storage.make_available().await?;
```

See `sqlx/CLAUDE.md` for detailed documentation.

A host's services object may write through the store's writer: no store
write (neither the writer connection nor a write transaction) is held across
a `post_beef` call on any road, so a `WalletServices` that takes `write_tx()`
on a clone of the same `StorageSqlx` before it passes a post on does not wait
on the door that posts. It must use a clone of the one store, never a second
open of the file, and take the writer only through `write_tx()` on that
clone: a `WalletStorageManager`'s own lock is held across the stored post,
the internalize post, the send-waiting pass and the lost-proof announce, and
the wallet's spend lock across `signAction`'s and `internalizeAction`'s
posts, so a host's `post_beef` neither goes through the manager nor calls a
`Wallet` door. Witnesses: `tests/post_holds_no_write_tests.rs`.

### StorageClient (feature: `remote`)

Remote storage via JSON-RPC to `storage.babbage.systems`. Uses BRC-31 (Authrite) authentication.

```rust
use bsv_wallet_toolbox::storage::StorageClient;
use bsv_sdk::wallet::ProtoWallet;

let wallet = ProtoWallet::new(Some(private_key));
let client = StorageClient::new(wallet, StorageClient::MAINNET_URL);

let settings = client.make_available().await?;
```

See `client/CLAUDE.md` for detailed documentation.

### WalletStorageManager (in `managers/` module)

Orchestrates multiple storage providers with active/backup semantics. Implemented in `src/managers/storage_manager.rs`, not in the `storage/` submodule. Implements all storage traits by delegating via `run_as_writer`.

## Entities

The `entities` submodule defines structs for the wallet schema (16 table types):

### Core Tables

| Entity | Purpose |
|--------|---------|
| `TableUser` | User identity and active storage |
| `TableSettings` | Storage configuration (singleton) |
| `TableTransaction` | Transaction records |
| `TableOutput` | UTXOs with locking scripts |
| `TableOutputBasket` | Output organization groups |
| `TableOutputTag` | Labels for outputs |
| `TableOutputTagMap` | Output-to-tag mapping |
| `TableTxLabel` | Labels for transactions |
| `TableTxLabelMap` | Transaction-to-label mapping |

### Proof Tables

| Entity | Purpose |
|--------|---------|
| `TableProvenTx` | Transactions with Merkle proofs (height, block_hash, merkle_path) |
| `TableProvenTxReq` | Proof requests with status tracking, attempts, history, and optional batch grouping |

### Certificate Tables

| Entity | Purpose |
|--------|---------|
| `TableCertificate` | Identity certificates; `fields` is filled by `find_certificates` alone, where `include_fields` is true; no insert stores it, and a sync chunk carries fields in `certificate_fields` alone |
| `TableCertificateField` | Encrypted certificate field values |

### Sync Tables

| Entity | Purpose |
|--------|---------|
| `TableSyncState` | Sync state between storages (tracks init, ref_num, sync_map, errors) |

### Other Tables

| Entity | Purpose |
|--------|---------|
| `TableCommission` | Commission tracking with payer locking script and key offset |
| `TableMonitorEvent` | Event log for monitoring (event_type, event_data) |

### Status Enums

```rust
pub enum TransactionStatus {
    Completed,    // Confirmed on chain
    Unprocessed,  // Not yet signed/broadcast
    Sending,      // Being broadcast
    Unproven,     // Broadcast but no proof yet
    Unsigned,     // Awaiting signature
    NoSend,       // Intentionally not broadcast
    NonFinal,     // Has future nLockTime
    Failed,       // Failed to process
    Unfail,       // Marked for retry after failure
}

pub enum ProvenTxReqStatus {
    Pending,      // Awaiting processing
    InProgress,   // Being processed
    Completed,    // Proof obtained
    Failed,       // Proof failed
    NotFound,     // Transaction not found
    Unsent,       // Waiting to be sent
    Sending,      // Currently being sent
    Unmined,      // Sent but not yet mined
    Unknown,      // Status is unknown
    Callback,     // Waiting for callback confirmation
    Unconfirmed,  // Unconfirmed on chain
    Unfail,       // Marked for unfail processing
    NoSend,       // Should not be sent
    Invalid,      // Transaction is invalid
    DoubleSpend,  // Transaction is a double spend
}
```

## Usage Patterns

### Basic Read Operations

```rust
use bsv_wallet_toolbox::storage::{AuthId, FindOutputsArgs, WalletStorageReader};

// The pair the store gives for the user
let (user, _) = storage.find_or_insert_user("02abc123...").await?;
let auth = AuthId::with_user_id(&user.identity_key, user.user_id);

// Find spendable outputs
let args = FindOutputsArgs {
    user_id: Some(user.user_id),
    tx_status: Some(vec![TransactionStatus::Completed]),
    ..Default::default()
};
let outputs = storage.find_outputs(&auth, args).await?;
```

### Creating Transactions

```rust
use bsv_wallet_toolbox::storage::{WalletStorageWriter, StorageProcessActionArgs};
use bsv_sdk::wallet::CreateActionArgs;

// Create action (returns unsigned transaction template)
let create_result = storage.create_action(&auth, CreateActionArgs {
    description: "Payment".to_string(),
    outputs: vec![/* ... */],
    ..Default::default()
}).await?;

// After signing externally...
let process_result = storage.process_action(&auth, StorageProcessActionArgs {
    is_new_tx: true,
    reference: Some(create_result.reference),
    txid: Some(signed_txid),
    raw_tx: Some(signed_tx_bytes),
    ..Default::default()
}).await?;
```

### Synchronizing Between Storages

```rust
use bsv_wallet_toolbox::storage::{WalletStorageSync, RequestSyncChunkArgs};

// Get chunk from source storage
let args = RequestSyncChunkArgs {
    from_storage_identity_key: source.storage_identity_key().to_string(),
    to_storage_identity_key: dest.storage_identity_key().to_string(),
    identity_key: auth.identity_key.clone(),
    since: None,
    max_rough_size: 100_000,
    max_items: 1000,
    offsets: vec![],
};

let chunk = source.get_sync_chunk(args.clone()).await?;

// Apply to destination (a chunk never creates its user)
dest.find_or_insert_user(&auth.identity_key).await?;
let result = dest.process_sync_chunk(args, chunk).await?;
println!("Synced {} inserts, {} updates", result.inserts, result.updates);
```

### Transaction Scopes

```rust
use bsv_wallet_toolbox::storage::WalletStorageWriter;

// Begin a transaction scope
let trx = storage.begin_transaction().await?;

// Operations under this token execute atomically
// (pass trx to storage operations that accept it)

// Commit or rollback
storage.commit_transaction(trx).await?;
// OR: storage.rollback_transaction(trx).await?;
```

### Monitor Operations

```rust
use bsv_wallet_toolbox::storage::MonitorStorage;
use std::time::Duration;

// Synchronize transaction statuses (fetch merkle proofs)
let statuses = storage.synchronize_transaction_statuses().await?;
for status in &statuses {
    println!("TX {} -> {:?}", status.txid, status.status);
}

// Send waiting transactions (older than 30 seconds)
let results = storage.send_waiting_transactions(Duration::from_secs(30)).await?;

// Abort abandoned transactions (older than 1 hour)
storage.abort_abandoned(Duration::from_secs(3600)).await?;

// Attempt to recover incorrectly failed transactions
storage.un_fail().await?;

// Monitor-level review (no AuthId needed)
let review = storage.review_status().await?;
println!("{}", review.log);

// Monitor-level purge (no AuthId needed)
let purge_result = storage.purge_data(PurgeParams {
    max_age_days: 30,
    purge_completed: true,
    purge_failed: true,
}).await?;
```

## Feature Flags

| Flag | Description |
|------|-------------|
| `sqlite` | Enable SQLite storage via StorageSqlx |
| `mysql` | Enables sqlx's MySQL driver and implies `sqlite` (#684); StorageSqlx is SQLite-typed, no MySQL store exists |
| `remote` | Enable remote storage via StorageClient |

## Related

- `sqlx/CLAUDE.md` - SQLx storage implementation details
- `client/CLAUDE.md` - Remote storage client details
- `../monitor/CLAUDE.md` - Monitor daemon using MonitorStorage trait
