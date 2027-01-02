# src/monitor/ - Background Task Scheduler
> Background daemon for monitoring and managing BSV wallet transaction lifecycle

## Overview

The monitor module provides a daemon-based task scheduler for running recurring background operations on wallet storage. It handles transaction lifecycle management including proof verification, transaction broadcasting, abandoned transaction cleanup, recovery of incorrectly failed transactions, blockchain reorganization handling, and database maintenance. The module is designed to run alongside a wallet instance, performing maintenance tasks at configurable intervals. It supports multi-instance deployments via distributed task locking.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         Monitor<S, V>                            │
│  (S: MonitorStorage, V: WalletServices)                         │
├─────────────────────────────────────────────────────────────────┤
│  start() / stop() / run_once() / is_running() / health()        │
│  instance_id() - unique per Monitor for distributed locking     │
│  Manages task lifecycle, scheduling, and health tracking        │
├─────────────────────────────────────────────────────────────────┤
│                        TasksConfig (12 tasks)                    │
│  enabled | interval | start_immediately (per task)              │
├─────────────────┬─────────────────┬─────────────────────────────┤
│  Core Tasks     │  Extended Tasks │  Maintenance Tasks          │
├─────────────────┼─────────────────┼─────────────────────────────┤
│ CheckForProofs  │ CheckNoSends    │ Purge (1 hour)              │
│   (1 min)       │   (24 hours)    │ ReviewStatus (15 min)       │
│ SendWaiting     │ NewHeader       │ MonitorCallHistory (12 min) │
│   (5 min)       │   (1 min)       │ SyncWhenIdle (1 min)        │
│ FailAbandoned   │ Reorg           │                             │
│   (5 min)       │   (1 min)       │                             │
│ Unfail          │ Clock           │                             │
│   (10 min)      │   (1 sec)       │                             │
└─────────────────┴─────────────────┴─────────────────────────────┘
                                │
                    ┌───────────┴───────────┐
                    ▼                       ▼
              MonitorStorage         WalletServices
            (find_proven_tx_reqs,    (get_merkle_path,
             try_acquire_task_lock,   get_height,
             release_task_lock)       post_beef)
```

### Multi-Instance Support

Each `Monitor` generates a random 16-byte hex `instance_id` on creation, drawn from the OS CSPRNG (#191). Before each task run, the daemon acquires a distributed task lock via `storage.try_acquire_task_lock(task_name, instance_id, ttl)`. The TTL is set to 2x the task interval so locks auto-expire if an instance crashes. After the task completes, the lock is released via `storage.release_task_lock()`.

### Callbacks

`MonitorOptions` supports optional event callbacks:
- `on_tx_broadcasted` - Invoked when a transaction has been broadcast
- `on_tx_proven` - Invoked when a transaction proof has been obtained

Both receive a `TransactionStatusUpdate` with txid, status, and optional proof data.

## Files

| File | Purpose |
|------|---------|
| `mod.rs` | Module root with re-exports of `Monitor`, `MonitorHealth`, `TaskHealth`, `MonitorOptions`, `TaskConfig`, `TransactionStatusUpdate`, `MonitorTask`, and `TaskResult` |
| `config.rs` | Configuration types: `MonitorOptions`, `TasksConfig`, `TaskConfig`, and `TransactionStatusUpdate` |
| `daemon.rs` | Main `Monitor` struct with health tracking, distributed locking, and background task execution via tokio |

## Submodules

| Submodule | Purpose |
|-----------|---------|
| `tasks/` | Individual task implementations, each implementing `MonitorTask` trait (12 task files + `mod.rs` with trait/types) |

## Key Types

### Monitor

The main daemon struct that schedules and runs background tasks.

```rust
pub struct Monitor<S, V>
where
    S: MonitorStorage + 'static,
    V: WalletServices + 'static,
{
    storage: Arc<S>,
    services: Arc<V>,
    options: MonitorOptions,
    running: Arc<AtomicBool>,
    task_handles: RwLock<HashMap<TaskType, JoinHandle<()>>>,
    task_health: Arc<RwLock<HashMap<TaskType, TaskHealth>>>,
    instance_id: String,
}
```

**Methods:**
- `new(storage, services)` - Create with default options
- `with_options(storage, services, options)` - Create with custom configuration
- `with_offer_pace(storage, services, options, pace)` - The same with the host's threshold, cap and count for offering a payment again (`offer_pace.rs`, #943); refuses a wait below one second
- `unfail_without_recheck()` - This monitor with the `unfail` task run without the re-check of locked inputs; `review_status_without_give_back()` - with the `review_status` task giving no coin back. Each is chained on a constructor, holds for `start()` and `run_once()`, and is no field of `MonitorOptions`, which hosts write out in full (#1085)
- `start()` - Spawn all 12 enabled tasks as background tokio tasks
- `stop()` - Cancel all running tasks, wait until each is over and release its lock
- `is_running()` - Check daemon status
- `run_once()` - Execute all enabled tasks once (useful for testing)
- `health()` - Returns `MonitorHealth` snapshot with per-task health info
- `instance_id()` - Get the unique instance identifier

### MonitorHealth

Aggregate health status for the entire monitor daemon.

```rust
pub struct MonitorHealth {
    pub running: bool,
    pub task_count: usize,
    pub tasks: HashMap<TaskType, TaskHealth>,
}
```

**Methods:**
- `all_tasks_healthy()` - Returns `true` if all tasks have run at least once with zero consecutive errors

### TaskHealth

Health status for an individual monitor task.

```rust
pub struct TaskHealth {
    pub last_run: Option<Instant>,
    pub last_result: Option<TaskResult>,
    pub last_error: Option<String>,
    pub consecutive_errors: u32,
}
```

Implements `Default` (all `None`/zero). Updated after each task run: success resets `consecutive_errors` to 0, failure increments it.

### MonitorOptions

Configuration for the daemon.

```rust
pub struct MonitorOptions {
    pub tasks: TasksConfig,
    pub fail_abandoned_timeout: Duration,  // Default: 5 minutes
    pub on_tx_broadcasted: Option<Arc<dyn Fn(TransactionStatusUpdate) + Send + Sync>>,
    pub on_tx_proven: Option<Arc<dyn Fn(TransactionStatusUpdate) + Send + Sync>>,
}
```

Has a custom `Debug` impl that prints `"Some(<callback>)"` for non-None callbacks.

### TransactionStatusUpdate

Status update payload passed to monitor event callbacks.

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TransactionStatusUpdate {
    pub txid: String,
    pub status: String,
    pub merkle_root: Option<String>,
    pub merkle_path: Option<String>,
    pub block_height: Option<u32>,
    pub block_hash: Option<String>,
}
```

### TasksConfig

Configuration for all 12 tasks with individual `TaskConfig` entries.

```rust
pub struct TasksConfig {
    pub check_for_proofs: TaskConfig,    // Default: 1 min, not immediate
    pub send_waiting: TaskConfig,         // Default: 5 min, starts immediately
    pub fail_abandoned: TaskConfig,       // Default: 5 min, not immediate
    pub unfail: TaskConfig,               // Default: 10 min, not immediate
    pub clock: TaskConfig,                // Default: 1 sec, starts immediately
    pub new_header: TaskConfig,           // Default: 1 min, not immediate
    pub reorg: TaskConfig,                // Default: 1 min, not immediate
    pub check_no_sends: TaskConfig,       // Default: 24 hours, not immediate
    pub review_status: TaskConfig,        // Default: 15 min, not immediate
    pub purge: TaskConfig,                // Default: 1 hour, not immediate
    pub monitor_call_history: TaskConfig, // Default: 12 min, not immediate
    pub sync_when_idle: TaskConfig,       // Default: 1 min, not immediate
}
```

### TaskConfig

Configuration for a single task.

```rust
pub struct TaskConfig {
    pub enabled: bool,
    pub interval: Duration,
    pub start_immediately: bool,
}
```

**Constructors:**
- `TaskConfig::new(interval)` - Create enabled task with given interval
- `TaskConfig::disabled()` - Create disabled task

### MonitorTask Trait

Interface for background tasks.

```rust
#[async_trait]
pub trait MonitorTask: Send + Sync {
    fn name(&self) -> &'static str;
    fn default_interval(&self) -> Duration;
    async fn setup(&self) -> Result<()> { Ok(()) }  // optional, called before first run
    async fn run(&self) -> Result<TaskResult>;
}
```

The `setup()` method is called once before the first `run()` invocation. It has a default no-op implementation. Tasks can override it to perform async initialization (e.g., loading state from storage). If `setup()` returns an error, the task is not started.

### TaskResult

Result of a task execution.

```rust
#[derive(Debug, Clone, Default)]
pub struct TaskResult {
    pub items_processed: u32,
    pub errors: Vec<String>,  // Non-fatal errors
}
```

**Constructors:**
- `TaskResult::new()` - Create empty result
- `TaskResult::with_count(count)` - Create result with processed count

**Methods:**
- `add_error(error)` - Add a non-fatal error to the result

### TaskType

Enum identifying each of the 12 task types for tracking. Implements `Display` (delegates to `as_str()`).

```rust
pub enum TaskType {
    CheckForProofs,
    SendWaiting,
    FailAbandoned,
    UnFail,
    Clock,
    CheckNoSends,
    MonitorCallHistory,
    NewHeader,
    Purge,
    Reorg,
    ReviewStatus,
    SyncWhenIdle,
}
```

## Tasks

### Core Tasks

#### CheckForProofsTask

Fetches merkle proofs for unconfirmed transactions. Runs its pass on a new block, when a payment is due to be asked after again (`MonitorStorage::reask_is_due`), or two hours after the last one.

| Property | Value |
|----------|-------|
| Default interval | 1 minute |
| Storage queries | `find_proven_tx_reqs` with status: unmined, unknown, callback, sending, unconfirmed |
| Service calls | `get_merkle_path()` for each txid |

**Workflow:**
1. Query proven_tx_reqs with pending confirmation statuses
2. For each transaction, call `services.get_merkle_path()`
3. If proof found, update status to 'completed'
4. If not found, increment attempts counter
5. Continue on errors, collecting them in `TaskResult.errors`

#### SendWaitingTask

Broadcasts transactions waiting to be sent.

| Property | Value |
|----------|-------|
| Default interval | 5 minutes |
| Starts immediately | Yes |
| Storage queries | `find_proven_tx_reqs` with status: unsent, sending |
| Service calls | `post_beef()` in full implementation |

**Workflow:**
1. Query proven_tx_reqs with unsent/sending status
2. Group transactions by `batch` field (or use txid as key if no batch)
3. For each batch, build BEEF and broadcast
4. On success: update status to 'unmined'
5. On double-spend: mark as 'failed'
6. On error: log and retry next cycle

#### ArcadeEventsTask

`apply_event` serves the SSE and webhook paths. The SEEN, IN_BLOCK
(`STUMP_PROCESSING`) and MINED arms all take
`mark_transaction_seen_on_network_by`'s write. Every word reaches the store
whole, through `MonitorStorage::hear_pushed_word`, which also keeps it on the
record of what each service said (#1094); a `reorg_unmined` alone is not
passed on. A frame that says the network has
seen or mined a transaction is a take: the SQLx implementation asks the
competitor lookup before the writer (`competitor_check`), then applies it
through the one take write (`competitor_proof::apply_take_on`) in one
`BEGIN IMMEDIATE` transaction: refused beside a competitor's checked proof
(`takeNotCounted`), waiting beside a stored competitor proof whose root no
tracker answered (`trackerNotAnswered`), else the request `unmined`, every
row of the txid neither `failed` nor `completed` `unproven` (each user's,
as the door's take lifts them) and the provider's `seen` recorded. A
replayed frame on a txid with nothing left to lift writes nothing.
Cancellation or a write error before commit rolls back the group, the take's
record included (witnesses `src/storage/sqlx/stream_take_tests.rs`). A MINED
frame's own proof goes the proof road, unchanged.

Under a held writer, each status path waits one `busy_timeout` and returns
typed `StoreBusy` with nothing written and no proof-fetch flag (#44).
Previously the hint write and status write waited separately, risking a
reply after the Arcade webhook sender's 10 s timeout at the default 5 s
store timeout. The real-store `seen_status_busy_waits_once_without_writes`,
`in_block_status_busy_waits_once_without_writes` and
`mined_status_busy_waits_once_without_writes` tests count, for both known
and unknown txids, exactly one writer acquisition (one `BEGIN IMMEDIATE`,
so one busy wait) by a test-only counter on the store's writer pool, not by
a clock (#244).

On MINED and IMMUTABLE, inline proof ingestion follows the committed status
transaction. The tracker check holds no writer, and the later ingest has its
own write transaction. An ingest `StoreBusy` can therefore follow committed
status changes; it returns unchanged, skips the fetch fallback, and retrying
the delivery is idempotent (#201). Other missed ingests raise the fetch flag.
The CLI's #249 host deadline still bounds the callback as a whole.

#### FailAbandonedTask

Marks abandoned transactions as failed to release locked UTXOs.

| Property | Value |
|----------|-------|
| Default interval | 5 minutes |
| Timeout | Configurable via `MonitorOptions.fail_abandoned_timeout` (default 5 minutes) |

**Workflow:**
1. Calculate cutoff time based on configured timeout
2. Query transactions with status 'unsigned' or 'unprocessed' older than cutoff
3. For each abandoned transaction, call `storage.abort_action()` to release UTXOs
4. Log results

#### UnfailTask

Recovers transactions that were incorrectly marked as failed.

| Property | Value |
|----------|-------|
| Default interval | 10 minutes |
| Storage queries | `find_proven_tx_reqs` with status: unfail |
| Service calls | `get_merkle_path()` for each txid |

**Workflow:**
1. Query proven_tx_reqs with 'unfail' status
2. For each transaction, check if it has a merkle path on chain
3. If proof found: update status to 'unmined', restore UTXOs
4. If not found: mark as 'invalid'
5. Open the withheld outputs of a recovered payment, and ask for the bytes of a payment that cannot be read
6. Re-check the inputs a failed transaction still holds, each on its own 1 to 64 minute back-off; one a provider answers unspent, and nothing the store holds spends, is spendable again

`UnfailTask::new(storage, services).without_recheck()` leaves step 6 out and nothing else (`MonitorStorage::un_fail_without_recheck`; a remote store refuses it). The default is the whole pass.

Beside `purge`: a host may leave it on. It leaves the request of a payment that stands or ended, whatever it reads, and every request steps 1 to 4 may ask about, however old and whether a pass has reached it or not (#1097, #1000): one reading `invalid` whose transaction reads `failed`, or reading `doubleSpend`. Both read one definition (`unfail.rs`, `asked_about_by_unfail`). It deletes at its age (30 days) an ended request whose transaction is `completed`, or has no row, where its proof holds the bytes. The records of withheld outputs and the notes of unreadable payments are left by it. Witnesses: `tests/unfail_without_recheck_tests.rs`, `tests/evidence_kept_tests.rs`.

### Extended Tasks

#### ClockTask

Tracks minute-level clock events for scheduling purposes.

| Property | Value |
|----------|-------|
| Default interval | 1 second |
| Starts immediately | Yes |
| State | `last_minute: AtomicU64` |

**Workflow:**
1. Run every second to check if a new minute has started
2. On minute boundary crossing, log the event and return count of elapsed minutes
3. Primarily used for scheduling minute-granularity events

#### NewHeaderTask

Polls for new blockchain block headers.

| Property | Value |
|----------|-------|
| Default interval | 1 minute |
| Service calls | `get_height()` |
| State | `last_height`, `last_hash`, `stable_cycles`, `new_header_received` flag |

**Workflow:**
1. Query current chain height from services
2. Compare with last known height
3. If new blocks detected, set `new_header_received` flag for proof checking
4. If height decreased, log potential reorg warning
5. Track stable cycles without new blocks

**Public Methods:**
- `has_new_header()` - Check if new header since last check
- `clear_new_header_flag()` - Reset the flag after processing
- `last_known_height()` - Get last recorded chain height

#### CheckNoSendsTask

Retrieves proofs for 'nosend' transactions (carried by no post of this wallet, but may be mined externally; one a post carried whole reads `sending` and is the send-waiting pass's).

| Property | Value |
|----------|-------|
| Default interval | 24 hours |
| Storage queries | `find_proven_tx_reqs` with status: nosend |
| Service calls | `get_merkle_path()` for each txid |
| State | `check_now: AtomicBool` flag for immediate trigger |

**Workflow:**
1. Query proven_tx_reqs with 'nosend' status
2. Ask the services for one merkle path of each
3. Hand a path found to `MonitorStorage::ingest_push_proof`, which checks it and completes the request and every row of the txid, a `failed` one included. A payment aborted here whose request reads `nosend` heals by this alone (#942)
4. A proof of a block that has not aged is asked for again at the next run; one the store does not take, and an error, go in the result

Its last run is kept in the store (`MonitorStorage::claim_task_run`, `monitor_state`): five minutes after `start()` it runs where that is absent or a day old, else once the day is over, so a host that restarts every hour runs it once a day. The run is kept (`keep_task_run`) at the first answer of a provider, or where there is nothing to ask; one in which no provider answered or the headers could not be asked, or that was cut short, is due again in an hour; a proof the headers refute is an answer. Over a store that keeps none (a remote one) the first run comes 24 hours after `start()`; a proof found there is handed to nobody, and that is no error. `run_once()` runs it whatever the store keeps. Witness `tests/restarted_host_tests.rs`.

#### ReorgTask

Handles blockchain reorganizations by processing deactivated headers.

| Property | Value |
|----------|-------|
| Default interval | 1 minute |
| Process delay | 10 minutes (to avoid temporary fork disruption) |
| Max retry count | 3 |
| State | `deactivated_headers: RwLock<Vec<DeactivatedHeader>>` |

**Types:**
```rust
pub struct DeactivatedHeader {
    pub hash: String,
    pub height: u32,
    pub deactivated_at: DateTime<Utc>,
    pub retry_count: u32,
}
```

**Workflow:**
1. Process queued deactivated headers that have aged past the delay threshold
2. Query transactions that may reference the reorg'd block
3. Re-verify merkle proofs for affected transactions
4. Update transaction status if proof no longer valid
5. Requeue with incremented retry count if under max retries

**Public Methods:**
- `queue_deactivated_header(hash, height)` - Add header to processing queue
- `pending_count()` - Get number of pending headers

### Maintenance Tasks

#### PurgeTask

Database maintenance that deletes transient/expired data.

| Property | Value |
|----------|-------|
| Default interval | 1 hour |
| Failed tx age | 7 days (configurable) |
| Completed data age | 30 days (configurable) |
| State | `check_now: AtomicBool` flag |

**Configuration:**
```rust
pub struct PurgeConfig {
    pub purge_failed: bool,           // Default: true
    pub purge_completed_data: bool,   // Default: true
    pub failed_age: Duration,         // Default: 7 days
    pub completed_data_age: Duration, // Default: 30 days
}
```

**Workflow:**
1. Delete the ended requests older than the age, but of a payment that stands or ended and those the unfail task may ask about (`UnfailTask`, above)
2. Query completed transactions older than `completed_data_age`
3. Remove their raw_tx and input_beef. Every step removes a transaction's bytes only where its proof holds a copy that hashes to its txid (#1000)

**Constructors:**
- `PurgeTask::new(storage)` - Create with default config
- `PurgeTask::with_config(storage, config)` - Create with custom config

#### ReviewStatusTask

Synchronizes transaction status with ProvenTxReq status.

| Property | Value |
|----------|-------|
| Default interval | 15 minutes |
| Age threshold | 5 minutes (configurable) |
| State | `check_now: AtomicBool` flag |

**Workflow** (`MonitorStorage::review_status`, `storage_sqlx/maintenance.rs`):
1. Check 1, one `write_tx()`: a transaction a broadcaster may have taken (`unproven`, `sending`, `completed`) whose request is `invalid` and that has no proof row is marked `failed` and its created outputs voided; then every output still `spendable = 1` whose creator is `failed` with no request that could still reconcile (none, or `invalid` / `doubleSpend`) is voided (`spendable = 0`, `spent_by` kept, `updated_at` advanced), so a store from 0.13.0 heals its failed-beside-spendable rows on the pass after upgrade (#175; the reference's `reviewStatus.ts:93-119` at ts-stack edf6e03). Unbounded, as the reference's; a repeat pass writes nothing. Consumed inputs are never released here (check 2 was removed).
2. Check 3: a transaction beside a proof row of its txid (its request `completed` or `invalid`, or one no task asks, or none) is marked `completed` once that proof's root is checked; 100 header reads and 1,000 proof rows a pass at most
3. Check 4: the unproven descendants of a failed root (request `invalid` / `doubleSpend`, no chain evidence) are retired

Check 1 ends a received payment only on checked evidence against it: beside a stored proof of another spender whose root no tracker has confirmed the payment stands, and the next pass asks again. Checks 1 and 4 then ask an explorer about the coins that what they ended held from outside, and give back those it lists unspent.

`ReviewStatusTask::new(storage).without_give_back()` leaves that asking out and nothing else (`MonitorStorage::review_status_without_give_back`; a remote store refuses it): those coins wait for the re-check of locked inputs. The default is the whole review. Witnesses: `tests/review_without_give_back_tests.rs`.

**Constructors:**
- `ReviewStatusTask::new(storage)` - Create with default threshold
- `ReviewStatusTask::with_age_threshold(storage, threshold)` - Custom threshold

#### MonitorCallHistoryTask

Logs service call history for monitoring and diagnostics.

| Property | Value |
|----------|-------|
| Default interval | 12 minutes |

**Workflow:**
1. Call `services.get_services_call_history(true)` to get and reset counters
2. Log success/failure/error counts for each service type:
   - `get_merkle_path`
   - `get_raw_tx`
   - `post_beef`
   - `get_utxo_status`
3. Log total summary

#### SyncWhenIdleTask

Triggers storage synchronization after idle periods. Mirrors the TypeScript `TaskSyncWhenIdle`.

| Property | Value |
|----------|-------|
| Default interval | 1 minute |
| Idle threshold | 2 minutes (configurable) |
| State | `last_activity: AtomicU64` |

**Workflow:**
1. Track last wallet activity timestamp via `notify_activity()`
2. Each run, check if idle threshold has been exceeded
3. If idle, log sync trigger and return `items_processed = 1`
4. If active, return empty result (no-op)

**Constructors:**
- `SyncWhenIdleTask::new()` - Create with default 2-minute threshold
- `SyncWhenIdleTask::with_threshold(duration)` - Create with custom idle threshold

**Public Methods:**
- `notify_activity()` - Reset idle timer (call on wallet activity)
- `last_activity_timestamp()` - Get last activity unix timestamp

## Usage

### Basic Usage with Default Options

```rust
use bsv_wallet_toolbox::monitor::{Monitor, MonitorOptions};
use std::sync::Arc;

// Create monitor with wallet storage and services
let monitor = Monitor::new(
    Arc::new(storage),
    Arc::new(services),
);

// Start all 12 background tasks
monitor.start().await?;

// Check health
let health = monitor.health().await;
assert!(health.running);

// Later, stop the monitor
monitor.stop().await?;
```

### Custom Configuration with Callbacks

```rust
use bsv_wallet_toolbox::monitor::{Monitor, MonitorOptions, TaskConfig};
use std::sync::Arc;
use std::time::Duration;

let options = MonitorOptions {
    tasks: {
        let mut t = TasksConfig::default();
        t.unfail.enabled = false;
        t.check_for_proofs.interval = Duration::from_secs(30);
        t
    },
    fail_abandoned_timeout: Duration::from_secs(12 * 60 * 60), // 12 hours
    on_tx_broadcasted: Some(Arc::new(|update| {
        println!("Broadcast: {} -> {}", update.txid, update.status);
    })),
    on_tx_proven: Some(Arc::new(|update| {
        println!("Proven: {} at height {:?}", update.txid, update.block_height);
    })),
};

let monitor = Monitor::with_options(
    Arc::new(storage),
    Arc::new(services),
    options,
);
```

### Testing with run_once

```rust
// Run all enabled tasks once without starting the daemon
let results = monitor.run_once().await?;

for (task_type, result) in results {
    println!("{}: processed {} items, {} errors",
        task_type, result.items_processed, result.errors.len());
}
```

## Default Task Intervals

| Task | Interval | Start Immediately |
|------|----------|-------------------|
| clock | 1 second | Yes |
| check_for_proofs | 1 minute | No |
| new_header | 1 minute | No |
| reorg | 1 minute | No |
| sync_when_idle | 1 minute | No |
| send_waiting | 5 minutes | Yes |
| fail_abandoned | 5 minutes | No |
| unfail | 10 minutes | No |
| monitor_call_history | 12 minutes | No |
| review_status | 15 minutes | No |
| purge | 1 hour | No |
| check_no_sends | 24 hours, by the store's record of its last run | No (five minutes after a start at the soonest) |

## Dependencies

- `tokio` - Async runtime for task spawning and scheduling
- `async_trait` - Async trait support for `MonitorTask`
- `chrono` - Time calculations for abandoned transaction detection and age thresholds
- `tracing` - Structured logging for task execution
- `serde` - Serialization for `TransactionStatusUpdate`
- `rand` - CSPRNG for generating unique instance IDs
- `hex` - Encoding instance IDs as hex strings

## Logging

The monitor uses `tracing` for structured logging:

- `info` level: Task completion with items processed, new blocks detected, transaction recovery
- `warn` level: Non-fatal errors, chain height decrease (potential reorg), proof invalidation, lock acquisition failures
- `error` level: Fatal task failures, task setup failures
- `debug` level: Detailed task progress, individual transaction processing, no-op cycles, lock skips (held by another instance)

## Implementation Notes

### Thread Safety

The `Monitor` struct uses:
- `Arc<AtomicBool>` for the running flag, shared with spawned tasks for lock-free status checks
- `RwLock<HashMap>` for task handles and health tracking to allow concurrent reads with exclusive writes
- `Arc<RwLock<HashMap<TaskType, TaskHealth>>>` for per-task health, updated after each run

Individual tasks use:
- `AtomicBool` for `check_now` flags (immediate trigger)
- `AtomicU32`/`AtomicU64` for counters and heights
- `RwLock` for queued data (e.g., deactivated headers in ReorgTask)

### Graceful Shutdown

When `stop()` is called:
1. The `running` flag is set to `false`
2. All spawned task handles are aborted: a run ends at the point it waits at
3. Each is waited for, and the lock it held is released, so a monitor started next over the same store runs the task

A `Monitor` that is dropped does 1 alone: each task ends at its next look at the flag.

### Task Lifecycle

Each spawned task follows this lifecycle:
1. `setup()` is called; one that fails is recorded in the health and tried again at the next cycle
2. If `start_immediately` is false, wait for the configured interval
3. Enter run loop:
   a. Acquire distributed task lock (skip run if held by another instance)
   b. Call `run()`, update health tracking
   c. Release task lock
   d. Sleep for interval, repeat

### Error Handling

Tasks distinguish between:
- **Fatal errors**: Returned as `Err(Error)`, logged at error level, increments `consecutive_errors` in health
- **Panics**: Caught (`caught.rs`) and recorded as a failed run, `last_error` reading `Internal error: panicked: <message>`; the task runs again at its next cycle. `run_once()` goes on to the later tasks, and the task's `TaskResult` carries the message as its one error. A build with `panic = "abort"` has nothing to catch
- **Non-fatal errors**: Added to `TaskResult.errors`, logged at warn level, task continues, resets `consecutive_errors`

This allows the monitor to continue operating even when individual transactions fail to process.

### Task Coordination

Some tasks coordinate via shared flags:
- `NewHeaderTask.new_header_received` - Signals proof checking tasks that new blocks arrived
- `ArcadeEventsTask` reports to the daemon's health itself when its SSE loop ends or an event panics; `run()` starts an ended loop again, once a cycle, and answers an event's panic as its error until a later event is applied
- `ReorgTask` takes a header whose processing panics as one failed try of that header: it is queued again, the ones after it are processed, and the run is a failed one
- `CheckForProofsTask` raises its trigger again when a pass panics, so the next cycle makes the pass
- `PurgeTask.check_now` / `ReviewStatusTask.check_now` / `CheckNoSendsTask.check_now` - Allow external triggering

## Related Documentation

- [../CLAUDE.md](../CLAUDE.md) - Main source directory overview
- [../storage/CLAUDE.md](../storage/CLAUDE.md) - Storage layer and `WalletStorageProvider` trait
- [../services/CLAUDE.md](../services/CLAUDE.md) - Services layer and `WalletServices` trait
