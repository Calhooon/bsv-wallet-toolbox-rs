# SQLx Storage Module
> SQLite-based persistent storage implementation for wallet state.

## Overview

This module provides a production-ready storage backend for BSV wallet state using SQLx with SQLite. It implements the full `WalletStorageProvider` trait hierarchy, enabling persistent storage of transactions, outputs, certificates, and synchronization state. The implementation mirrors the TypeScript `@bsv/wallet-toolbox` storage architecture.

## Files

| File | Purpose |
|------|---------|
| `mod.rs` | Module definition and public exports (97 lines) |
| `storage_sqlx.rs` | Complete `StorageSqlx` implementation (10733 lines) |
| `create_action.rs` | Transaction creation implementation (11483 lines); a refused BEEF graph is described in its error text (`describe_invalid_beef`) and written to no file |
| `process_action.rs` | Signed transaction processing (3266 lines) |
| `abort_action.rs` | Transaction abort/cancellation; since 0.3.60 a broadcast (`unproven` / `sending`) transaction with NO chain evidence (no `chain|seen`, no `mined` row, no proof) is aborted too: inputs released, own outputs dead, memory `rejected`, the unproven descendants no broadcaster took retired |
| `internalize_action.rs` | External transaction internalization (3904 lines) |
| `sync.rs` | Multi-storage synchronization: the chunk reader and the chunk writer |
| `invalid_beside_proof.rs` | The status review's pass over proof rows beside an `invalid` request, beside a `completed` request with a row not `completed`, and linked by a row not `completed` (678 lines) |
| `failed_row_recovery.rs` | The recovery of the wallet's own released `failed` row beside a refuted proof, and the request's word beside `failed` rows alone; and `make_proven_rows_whole_on`, called in each write that completes a `failed` row on a checked proof (the proof ingest, the status review, the BEEF walk): its coins spent by it, its outputs spendable. The sync door's merge does not call it |
| `sync_proof.rs` | A chunk's proof rows decided before the writer is taken: identifiers checked, every row not held as the same proof validated (`validateSyncProof`), new rows too, unless the chunk comes through a manager drain whose reader answered local before and after that chunk was read; one root check and one header call of the services per height (`validate_rows`, eight in flight, the per-drain answers in `crate::storage::sync_scope`, per chunk outside a drain) |
| `beef_verification.rs` | BEEF merkle proof verification (985 lines) |
| `stored_spenders.rs` | (600 lines) `stored_spenders_of_output` (`StorageSqlx::stored_spenders_of_output`, on a reader, for an output row; `stored_spenders_of` and `StorageSqlx::stored_spenders`, the same with no output row, are the tests'): which transactions of this store that are not failed spend an outpoint, by their bytes (`transactions.raw_tx`, else the linked `proven_txs.raw_tx`): a byte search for the outpoint as an input carries it (the txid's 32 bytes reversed, the index four bytes little-endian), each candidate parsed and its inputs compared; a spender recorded as `spent_by` on any row of the outpoint (another user's row included); and a count of the rows that could hide a spender and cannot be read (bytes carrying the outpoint that do not parse; or neither failed nor completed, no bytes in either table, and an `input_beef` carrying the outpoint's own transaction whole or its txid's 32 bytes, or NULL or empty, or any such row when the store does not hold the outpoint's transaction's bytes); asked for an output row (`stored_spenders_of_output`, the unfail reopen, its retry and the release of a sent change), a row of that output's own user that an output row names as its spender is not counted, whatever its `input_beef`, only when the output's row has a lower `output_id` than every output row of the action's own (`createAction` looks up the caller's inputs and writes its outputs in one write, and records itself on every coin of the store it takes), or the output's transaction is an outgoing action with a higher `transaction_id` and a `created_at` not older than the action's (that arm trusts the stamp, which a sync carries from its reader; the other arm reads a row written before the action as held then, which an output row of the user's own action not yet signed, with no txid to be looked up by, was not: #864); an action made before the user's row of the output was written, an action with no output row of its own, another user's row and a row a sync brought (no output names it) are. Also the record of an output withheld only for such a row (`monitor_events`, event `outputWithheld`, details `outputId=<id> <txid>.<vout>`; no purge deletes it) and `release_sent_change`, which sets the outputs a `nosend` transaction's state held back (its change and each output in a basket, recording no spender) spendable when it is sent, the transaction's own row reading `nosend` and the caller's; its byte search runs before the write on a reader (`search_sent_change`), and inside the write the store's mark (`SentChangeSearch::still_read`, only for a search that named a txid), the rows, the recorded spenders and the signed action's own bytes are read again. The byte search is a scan, no index: about 5 ms at 10,000 transactions and 55 ms at 100,000 in the test profile; in a release build about 24 ms a search at 100,000 (`stored_spenders_cost`). The mark (`MARK`, `mark_of`) is read by seeks on the primary key and on `idx_transactions_updated_at` (migration 007), so its cost does not grow with the store; it answers what `MAX(transaction_id), MAX(updated_at) ... WHERE transaction_id != ?` answered (`store_mark_tests.rs`: the plan, every kind of write of a transaction row, the edges) |
| `migrations/001_initial.sql` | Initial schema with 16 tables (284 lines) |
| `migrations/002_broadcast_seen.sql` | `broadcast_seen` + `broadcast_prefs` (broadcast acceptance memory, 0.3.56); applied on `migrate()` AND `make_available()` |
| `migrations/003_locked_input_checks.sql` | `locked_input_checks` (inputs THE RELEASE RULE kept locked, re-checked with backoff, 0.3.59); applied on `migrate()` AND `make_available()` |
| `migrations/007_transactions_updated_at.sql` | `idx_transactions_updated_at` (the release search's mark read by seeks); applied on `migrate()` AND `make_available()`; `migrate()` answers `007_transactions_updated_at`; this line carries no 006 (that name is the 0.14 line's held receipts) |
| `broadcast_seen.rs` | `SqlxBroadcastMemory` (`BroadcastMemory` over the pool), `StorageSqlx::{record_broadcast_seen, broadcast_seen_for, broadcast_seen_any, get/set_broadcast_pref}` |

## Key Exports

### `StorageSqlx`
The main storage provider struct implementing all wallet storage traits.

```rust
// impl Clone by hand: every field shared, none copied
pub struct StorageSqlx {
    reader: Pool<Sqlite>,                            // several connections, PRAGMA query_only = ON
    writer: Pool<Sqlite>,                            // exactly one connection: every write
    settings: Arc<std::sync::RwLock<Option<TableSettings>>>,
    storage_identity_key: Arc<std::sync::RwLock<String>>,
    storage_name: Arc<std::sync::RwLock<String>>,
    chain_tracker: Arc<RwLock<Option<Arc<dyn ChainTracker>>>>,  // For BEEF verification
    services: Arc<std::sync::RwLock<Option<Arc<dyn WalletServices>>>>,
    active_transactions: Arc<RwLock<HashMap<u64, ()>>>,         // TrxToken scope tracking
    task_locks: Arc<RwLock<HashMap<String, (String, Instant)>>>, // Multi-instance task locking
    broadcast_memory: Arc<SqlxBroadcastMemory>,
    in_flight_picks: Arc<InFlightPicks>,             // createAction's in-flight reservations
    // #[cfg(test)] busy hooks: Arc<AtomicBool> each
}
```

**One store per file per process (the CLI review of 2026-10-21).** `StorageSqlx` is `Clone`: a clone is a second handle over the same store, the same writer pool (one connection), the same reader pool, and every other field behind the same `Arc` (settings, identity key and name, chain tracker, services, broadcast memory, in-flight reservations, trx tokens, task locks, the tests' busy hooks), so a change through one handle is seen through every other. Give a `Wallet` and a `Monitor` (or two `Wallet`s) clones of ONE store: `let monitor_store = Arc::new(store.clone()); Wallet::new(key, store, services)`. Never `StorageSqlx::open` the same file twice in one process: that is two stores, two writer pools whose writers meet in SQLite and wait on its busy handler (`busy_timeout`, then `StoreBusy { SqliteBusy }`) instead of queueing on one writer, and two reservation sets, so a coin one reserves is not held for the other's pick (the bounded re-check catches the collision, `StoreBusy { MovedUnderUs }` the second time). A new field must be shared the same way (an `Arc`, cloned in `impl Clone`). The cached settings, identity key and name are written only when the value differs (`cache_settings`, `replace_if_changed`): `get_settings`, `storage_identity_key` and `storage_name` lend references out of their locks, shared by every handle.

**Constructor methods:**
- `new(database_url: &str)` - Create from SQLite URL (e.g., `"sqlite:wallet.db"`)
- `in_memory()` - Create in-memory database (useful for testing)
- `open(path: &str)` - Open file-based database (creates if not exists)
- `pool()` - The READER pool (`query_only`: a write here fails `attempt to write a readonly database`)
- `writer()` - The writer pool, one connection: single-statement writes
- `write_tx()` - A write transaction on the writer, `BEGIN IMMEDIATE`; the only way to open one (`clippy.toml` disallows `Pool::begin`, `Pool::begin_with`, `Connection::begin`, `Acquire::begin`)

**Write lock rules (bsv-wallet-cli #44):** every write goes to `writer()` or a `write_tx()`. Nothing awaits a service or a chain tracker while holding either: ask the network first, then write. The BEEF walk reads on a reader connection and writes (a fetched proof, a read check) through the `writer` it is passed; never call it with the writer held (the pool has one connection: it would wait on itself). `create_action` is one step (option B): before the lock it checks the caller's `inputBEEF` roots, picks the change coins on a reader as the allocation would (`ChangePick::DryRun`, marking nothing, never a coin another call of this process has reserved: `InFlightPicks` / `PickReservation`, released when the call returns) and assembles their BEEF once (a coin whose BEEF cannot be built is skipped and the coins picked again; none left that covers is `Error::UnspendableCoin`, `Unspendable coin: txid.vout: ...`), every stored root read against the tracker (`RecordingTracker`); then one `BEGIN IMMEDIATE` transaction writes the action, allocates only those coins (`ChangePick::Within`) and assembles the BEEF from stored bytes with the answers in hand (`CachedTracker`, `writer` `None`). A coin taken or a root unread meanwhile rolls back and the pre-check runs once more; the second time a coin taken refuses `StoreBusy { MovedUnderUs }`, never `InsufficientFunds`, and a root unread refuses `ServiceError` naming its height (the header service was not read; the store did not move). With `signAndProcess` the door is ONE transaction (`create_action_at_door` / `create_action_at_door_internal`, `CreateActionDoor { offer, sign_and_process }`): after the create step's rows, the wallet's signer (`DoorSigner`, local CPU, nothing awaited) and `process_action_writes` (processAction's writes on the same connection) run before the one commit; any refusal (`DoorRefusal::{Create, Sign, Process}`) rolls everything back, so a busy anywhere wrote nothing. `process_action_internal` is begin, `process_action_writes`, commit (its own one transaction, for `signAction`). The broadcast comes after the commit; a status write after a post that fails is never the call's error (`storage::broadcast::post_broadcast_status_write_failed`, marker `post_broadcast_status_write_failed`): the row stays `sending` / `unsent` and `send_waiting_transactions` heals it. A broadcast `abort_action` commits the root, then retires its descendants; an error there is logged (`abort_action::post_commit_retire_failed`, marker `post_commit_retire_failed`) and the call answers its success: `MonitorStorage::review_status` (check 4) retires the unproven descendants of a failed root whose req is `invalid` / `doubleSpend` with no chain evidence. Every retire of descendants (`retire_poisoned_descendants`, `retire_poisoned_chain`) leaves what a broadcaster took (`poisoned_chain::TAKEN`: a memory row at `accepted` / `seen` / `mined`, or the own request at `unmined` with no `rejected` row) and everything built on it, except the one that stands on a competitor's checked proof (`Reach::Everything`). Never return `StoreBusy` after a committed write. A pre-check uncovered only because other calls hold the coins (`InFlightPicks`; planned again with a private `PickReservation`, covered) refuses `StoreBusy { InFlight }` at once, never `InsufficientFunds`. The BEEF the door assembles ends at a stored proof; its raw segment is the wallet's own unmined chain (the host offers unmined own change by default), bounded only by that chain's length: no size gate on purpose (fix the cause, never gate on size); the monitor bounds the chain by fetching proofs. The host's offer (`CreateActionDoor::offer`, `StorageSqlx::create_action_offering`): `ChangePick::DryRun { offer }` picks only offered output ids, `ChangePick::Within` takes the pre-checked coins intersected with the offer; an offer that does not cover, or an empty one, is `InsufficientFunds`. The action writes nothing on a refusal (the pre-check's root-check records, demotions and the default basket may be written). No undo exists. `create_action` asks no provider (`build_input_beef` takes no storage): an ancestor not stored is a refusal naming it; the broadcast rebuild and `list_outputs` with whole transactions still fetch. A sqlx error with SQLite primary code 5 (517 included) converts to `Error::StoreBusy { reason: SqliteBusy { code } }` ("Store busy: sqlite code N"); code 6 does not. The writer not acquired within `STORE_BUSY_CEILING_MS` (the writer pool's `acquire_timeout`) is `StoreBusy { reason: WriterNotAcquired }` at the acquire site only: `begin_immediate` (every `write_tx`) and `acquire_writer` / `writer_conn()` (every single-statement write: `.execute(&mut *self.writer_conn().await?)`, never `.execute(self.writer())` in production code). A reader-pool `PoolTimedOut` stays the plain `SqlxError`. A begin or commit (`begin_immediate`, `commit()`) that fails for anything but busy is `DatabaseError`.

**ChainTracker methods:**
- `set_chain_tracker(tracker)` - Set ChainTracker for BEEF and proof verification. Without one NO merkle proof is stored: `ingest_merkle_proof` returns `ProofIngestOutcome::TrackerUnavailable`, the BEEF walk fetches none, `internalize_action` tracks the txid as unproven (P0-1)
- `clear_chain_tracker()` - Remove the ChainTracker (from then on no proof is stored)
- `get_chain_tracker()` - Internal: get current ChainTracker if set

**The rule of proof (`crate::proof_leaf`, BRC-237):** a transaction that serializes to exactly 64 bytes is never taken as proven by a merkle path. `store_validated_proof_on` reads the length of the bytes the row holds or would take and stores, replaces or re-anchors nothing at 64 (`StoreProofOutcome::ProvesNothing`; the ingest answers `InvalidProof` with `PATH_PROVES_NOTHING`); the proof task leaves such a request out of its asks with one history note (`pathProvesNothing`, `sixtyFourByteTransaction`), its status kept, read by the request's own bytes, else the transaction row's (`without_unprovable`); `stored_proof_checked_on` and `check_unchecked_stored_proof_on` read `length(proven_txs.raw_tx)` and take a 64-byte row as no checked proof (no tracker asked, no record, `ReadCheck::Undecided`), and the review's pass takes no place for it; `sync_proof::preflight` leaves a peer's 64-byte proof row out of the chunk when its bytes hash to its txid (a row whose bytes do not stays for `check_row`, which refuses it as at any length), its rows then stored with no link (`completed` read as `unproven`, its request `unmined`), and the sync door's insert of a transaction row or a request whose own bytes are 64 long writes `unproven` / `unmined` for a `completed` word, whichever chunk brings the proof row; the walk and both compactions attach no path for such an entry, the create door's linkers (`link_txids_carried_by_bumps` after every merge and the prune, the walk's branch for a path already in the bundle) never link one and take off a link the library's merge gave it (`unlink_unprovable`, also at the walk's end), and the prune (`needed_by_roots`) walks into its parents, so it rides with its source; the competitor ask takes none as evidence; the receive door refuses such a subject (`received_beef::SIXTY_FOUR_BYTE_SUBJECT`) and reads such an ancestor as unproven; `process_action_writes` refuses such a signed transaction (`SIXTY_FOUR_BYTE_ACTION`). A proof row whose bytes are not held is judged by its record and its root alone.

**Proof root checks (migration 005, `proof_root_checks.rs`):** every proof the store funnel writes is recorded as checked. A `proven_txs` row with no record (stored before 005, or merged by sync) is checked once when a BEEF read needs it (the walk, stored-BEEF compaction) and demoted when the tracker refutes it; compaction attaches it only once a tracker confirmed it (no tracker or a tracker fault: not attached, as the ingest refuses); a checked row is demoted only by the reorg and review tasks. One shape for a refuted unchecked proof row on this line, the demotion (`demote_stale_proof_on`; `demote_proof_on` is the same write with the request's word chosen by the caller): the proof row and its record removed, the links cleared. The status review's pass demotes in each of its three kinds, as the BEEF walk does.

**Services methods:**
- `set_services(services)` - Set WalletServices for blockchain operations (required before operations needing chain access)
- `get_services()` - Get WalletServices (returns error if not set via `set_services`)

### `DEFAULT_MAX_OUTPUT_SCRIPT`
Constant defining maximum script length stored inline (10,000 bytes). Scripts longer than this are retrieved from raw transactions.

### `entity_names`
Module containing entity name constants for sync operations (exported from `sync.rs`).

### BEEF Verification Functions
Exported from `beef_verification.rs`:
- `verify_beef_merkle_proofs(beef, chain_tracker, mode, known_txids)` - Verify all merkle proofs in a BEEF
- `verify_txid_merkle_proof(beef, txid, chain_tracker)` - Verify a single transaction's merkle proof

## Trait Implementations

`StorageSqlx` implements the full trait hierarchy defined in `src/storage/traits.rs`:

```
WalletStorageReader     - Read operations
        ↑
WalletStorageWriter     - Write operations (+ TrxToken scopes)
        ↑
WalletStorageSync       - Sync operations
        ↑
WalletStorageProvider   - Full provider interface
        +
MonitorStorage          - Background monitoring operations (+ task locking)
```

### WalletStorageReader Methods
| Method | Description |
|--------|-------------|
| `is_available()` | Check if storage is initialized |
| `get_settings()` | Get cached settings (OnceLock fallback to default) |
| `get_services()` | Get WalletServices instance (error if not set) |
| `find_certificates()` | Query certificates by certifier/type |
| `find_output_baskets()` | Query output baskets by name |
| `find_outputs()` | Query outputs with filters |
| `find_proven_tx_reqs()` | Query proof requests by status |
| `list_actions()` | List transactions with labels, inputs, outputs (label ANY/ALL filtering via CTE) |
| `list_certificates()` | List certificates with field values and keyring |
| `list_outputs()` | List spendable outputs with tags and labels (tag ANY/ALL filtering via CTE) |

### WalletStorageWriter Methods
| Method | Description |
|--------|-------------|
| `make_available()` | Initialize and load settings |
| `migrate()` | Run schema migrations |
| `destroy()` | Drop all tables |
| `find_or_insert_user()` | Get or create user by identity key: a held user from a reader; otherwise one `write_tx` inserts the row only if absent (`ON CONFLICT(identity_key) DO NOTHING`), reads it, and writes the default basket only for the caller whose insert made it, so callers at once are answered one row and exactly one `true` |
| `insert_certificate()` | Insert new certificate |
| `insert_certificate_field()` | Insert certificate field with keyring |
| `relinquish_certificate()` | Soft-delete certificate |
| `relinquish_output()` | Remove output from basket |
| `abort_action()` | Abort pending transaction, release locked outputs (delegates to abort_action.rs) |
| `create_action()` | Create new transaction with inputs/outputs (delegates to create_action.rs) |
| `process_action()` | Process signed transaction (delegates to process_action.rs) |
| `internalize_action()` | Internalize external transaction into wallet (delegates to internalize_action.rs) |
| `update_transaction_status_after_broadcast()` | Update tx status after broadcast success/failure (delegates to process_action.rs) |
| `review_status()` | Per-user mismatch repair, in one `write_tx` that reads each row again: `unproven` / `sending` beside a `completed` request is completed only where the request's proof has this store's `proof_root_checks` record (no tracker asked: the call holds the writer; an unchecked one is left, `Left tx <txid>` in the log, for `MonitorStorage::review_status`); `sending` beside `unmined` becomes `unproven` |
| `purge_data()` | Purge old failed/invalid proven_tx_reqs, clean completed raw data |
| `begin_transaction()` | Begin a TrxToken transaction scope; returns opaque u64 token |
| `commit_transaction()` | Commit a TrxToken transaction scope |
| `rollback_transaction()` | Rollback a TrxToken transaction scope |

### WalletStorageSync Methods
| Method | Description |
|--------|-------------|
| `find_or_insert_sync_state()` | Get or create sync state |
| `set_active()` | Set user's active storage |
| `get_sync_chunk()` | Get data chunk for synchronization |
| `process_sync_chunk()` | Apply received sync chunk with upsert logic |

### WalletStorageProvider Methods
| Method | Description |
|--------|-------------|
| `storage_identity_key()` | Get storage identity key |
| `storage_name()` | Get storage name |
| `set_services()` | Set WalletServices for blockchain operations |

### MonitorStorage Methods
| Method | Description |
|--------|-------------|
| `synchronize_transaction_statuses()` | At its head adopt proof-less transactions (`adopt_unproven_transactions`: a row reading `completed` / `unproven` beside no req or a proof-eligible one is linked to an existing `proven_txs` row of its txid, and written `completed` with its req only where that proof has this store's `proof_root_checks` record, else the link alone, no header read; a row beside any other req is that req's owner's; a row with no req and no proof row gets an `unmined` req, bounded per pass); the link step takes every candidate in one write a pass), then query unmined/unknown/callback/sending/unconfirmed proven_tx_reqs, call `services.get_merkle_path()`, update proven_txs/proven_tx_reqs/transactions on proof found; every pass that finds no proof is an attempt; past the reference's limit (144 mainnet, 10 otherwise) the count writes no word and the req is asked again every pass (bsv-stack-lean #66; the reference writes it off, zanaadu-v2#368) |
| `send_waiting_transactions()` | Query unsent/sending proven_tx_reqs older than min age, build BEEF from raw_tx + input_beef, broadcast via `services.post_beef()`; every word short of an acceptance is a hint recorded on the request and re-asked on the cadence, a named competitor queued for a proof ask (bsv-stack-lean #65, #66) |
| `abort_abandoned()` | Query unsigned/unprocessed outgoing transactions older than timeout, abort each via `abort_action` |
| `un_fail()` | Query unfail proven_tx_reqs, check chain for merkle path via services, restore to unmined/unproven if found, mark invalid if not. A raise first records `seen` in the broadcast memory under the source that showed it (`chain` for a status source or a checked path), which the status review honours. A recovered transaction's output is reopened only when a provider answers it unspent, its row records no spender, and no transaction this store holds that is not failed spends it (by its bytes or a recorded spender), none that could hide a spender unread (`stored_spenders`); else it stays not spendable. One withheld only for an unread row is recorded and tried again at each later pass (`retry_withheld_outputs`, at most 20 a pass) until reopened, a spender found, a provider answers a proven spend or its transaction failed; a hint or no answer renews it |
| `review_status()` | Monitor-level status review (no AuthId required). Check 1: a transaction not failed beside an `invalid` request is failed (its created outputs voided) only when the store holds NO proof row for its txid; with one, the row is checked before either word moves (`invalid_beside_proof.rs`: a reader, the store's chain tracker with no lock held and nothing written while it answers, then ONE write per pass that reads each row again (no `failed` row of the txid, the request still `invalid`, the same proof row and path) before ANY arm writes: the root record, the completion and the demotion; a candidate that changed meanwhile is left for the next pass; at most `INVALID_BESIDE_PROOF_PER_PASS` = 100 candidates per pass, taken by the proof row's number after the `monitor_state` cursor `invalid_beside_proof_cursor` and coming round, nothing of a request left `invalid` written (not its `updated_at`): a candidate behind N others, counting those put ahead meanwhile, is looked at within ceil((N + 1) / 100) passes; a txid with any `failed` transaction row is not a candidate of this kind, no header read for it, left to the unfail task and its services, unless that row links the proof: the third kind below): a root the store checked (a `proof_root_checks` record, or the tracker confirms it now) stands, the request is `completed` with the history note `invalidRequestProofStands` and the transaction linked; a refuted unchecked row is demoted (`demote_stale_proof_on`: unproven / unmined, asked again); no tracker or no answer writes nothing. Check 3: a transaction not `completed` beside a `completed` request with a proof link is completed (the status and the link, every row of the txid) only where the linked proof has this store's `proof_root_checks` record, with no header read, in one write that reads each row again; an unchecked one is a candidate of the same pass, cursor and bound (both kinds by the proof row's number): confirmed, recorded and completed in the pass's write after its re-read (the request still `completed` with the same link and path, a row still not `completed`); refuted, demoted, the request `unmined` (the wallet's own released `failed` row of the txid `unproven` again, `failed_row_recovery.rs`, `recover_failed_rows_on`: only an outgoing row, the request not `doubleSpend`, its own bytes hashing to the txid, an output row of its user's free at one of its input outpoints; those free rows of that user spent by it again, its own outputs as the failure left them, the history note `refutedProofRecoversFailedRow`; any other `failed` row stays `failed` with its link cleared and nothing re-marked, and where every row of the txid then reads `failed` the request is written `invalid` with the note `refutedProofBesideFailedRow`); no answer, nothing written. A third kind in the same pass, cursor and bound: a transaction not `completed` linking a proof row (whether it is checked is read by the root its path computes, in the write, never by the `merkle_root` column: a checked one completes with no header read, and beside a `failed` row of the txid is left to the unfail task), beside no request or one whose word no proof, send or unfail task asks (`invalid` beside a `failed` row, `doubleSpend`, `nosend`, `notFound`, ...): confirmed, recorded, every row of the txid `completed` and linked and the request `completed` with the link and the history note `linkedProofCompletesRequest` (marker `linked_proof_completes_request`); refuted, demoted as everywhere on this line (`demote_proof_on`: the proof row and its record removed), those rows' links cleared, their status left (a `failed` row recovered as above, the request then `unmined`), an `unmined` request made where the txid holds none and a row of it does not read `failed`, a request the txid holds keeping its word (beside `nosend` the check of `noSend` transactions asks; beside `doubleSpend`, `notFound` or `invalid` nothing asks and the row keeps its status until a proof comes by another road); no answer, nothing written. A row that never leaves the candidates takes none of the pass's 100 places (a path that does not parse or computes no root; a linked row whose proof is checked beside a `failed` row of the txid): the pass reads past it, page by page from the cursor and round once, with no header read |
| `purge_data()` | Monitor-level purge (no AuthId required) |
| `try_acquire_task_lock()` | Acquire in-memory task lock for multi-instance monitor support (lock TTL = 2x task interval) |
| `release_task_lock()` | Release a previously acquired task lock |
| `update_proven_tx_req_status()` | Update proven_tx_req status directly |

### Utility Methods (on `StorageSqlx` directly)
| Method | Description |
|--------|-------------|
| `find_user()` | Find user by identity key |
| `find_user_by_id()` | Find user by ID |
| `insert_user()` | Insert a new user |
| `update_user_active_storage()` | Update user's active storage |
| `find_outputs_internal()` | Internal output query (no auth) |
| `find_output_by_outpoint()` | Find output by txid + vout |
| `allocate_change_input()` | Allocate a change input for transaction |
| `count_change_inputs()` | Count available change inputs |
| `find_output_baskets_internal()` | Internal basket query |
| `find_or_create_default_basket()` | Find or create the "default" basket |
| `find_certificates_internal()` | Internal certificate query |
| `find_certificate_fields()` | Get fields for a certificate |
| `find_proven_tx_reqs_internal()` | Internal proven_tx_req query |
| `get_proven_or_raw_tx()` | Get proven tx or raw tx bytes |
| `find_or_insert_sync_state_internal()` | Internal sync state lookup |
| `get_labels_for_transaction_id()` | Get labels for a transaction |
| `get_tags_for_output_id()` | Get tags for an output |
| `admin_stats()` | Get administrative statistics |

## Commission Tracking

The storage provides commission tracking for monitoring redeemable outputs:

| Method | Description |
|--------|-------------|
| `insert_commission(user_id, transaction_id, satoshis, locking_script, key_offset)` | Record a new commission output |
| `get_unredeemed_commissions(user_id)` | Query all unredeemed commissions for a user |
| `redeem_commission(commission_id)` | Mark a commission as redeemed |

## Monitor Events

Event logging for background task monitoring and debugging:

| Method | Description |
|--------|-------------|
| `log_monitor_event(event, details)` | Record monitor event with optional JSON data |
| `get_monitor_events(limit, event_filter)` | Query events by type with limit |
| `cleanup_monitor_events(older_than)` | Remove events older than retention period, never an `outputWithheld` record (the unfail task's retry ends those) |

## Abort Action Implementation

The `abort_action.rs` module cancels pending transactions and releases locked UTXOs:

### Core Function
```rust
pub async fn abort_action_internal(
    storage: &StorageSqlx,
    user_id: i64,
    args: AbortActionArgs,
) -> Result<AbortActionResult>
```

### Functionality
| Feature | Description |
|---------|-------------|
| Transaction lookup | Finds by reference or txid (if 64 hex chars) |
| Status validation | Only abortable statuses: unsigned, unprocessed, nosend, nonfinal, unfail |
| Outgoing check | Must be an outgoing transaction |
| Output protection | Fails if transaction outputs have been spent |
| UTXO release | Sets `spendable=true`, `spent_by=NULL` for locked inputs |
| Status update | Sets transaction status to 'failed' |
| Request | A `noSend` transaction's request is set `invalid` in the same write (the broadcast abort's word), unless another row of its txid that is not failed stands beside it |

### Abortable vs Non-Abortable Statuses
| Abortable | Non-Abortable |
|-----------|---------------|
| unsigned, unprocessed, nosend, nonfinal, unfail | completed, failed, sending, unproven |

## Process Action Implementation

The `process_action.rs` module handles signed transactions after `create_action`:

### Core Function
```rust
pub async fn process_action_internal(
    storage: &StorageSqlx,
    user_id: i64,
    args: StorageProcessActionArgs,
) -> Result<StorageProcessActionResults>
```

### Functionality (1:1 Parity with Go/TypeScript)
- Args validation (reference, txid, raw_tx)
- txid validation via double SHA256 hash
- Transaction lookup by reference with isOutgoing validation
- inputBEEF validation (ensures not already processed)
- Status validation (must be 'unsigned' or 'unprocessed')
- Script verification and offset parsing from raw_tx
- DB updates: transaction, outputs, proven_tx_req
- Status determination: nosend/delayed/immediate modes
- Batch support and re-broadcast (is_new_tx=false)
- A `nosend` transaction sent through `sendWith` (or re-broadcast), its own row still reading `nosend` and the caller's: its change and each output in a basket that record no spender become spendable in the same write (`stored_spenders::release_sent_change`, the byte search on a reader before the write), unless the store holds a spender or an unread row that could hide one; internalize of an existing `nosend` row does the same. A txid named in `sendWith` (or the txid of a re-send) is sent only when the caller's own transaction row of it reads `nosend`; for any other nothing is written (no request, no transaction row, no output) and its `sendWithResults` entry answers from the caller's row (`named_txid_not_sent`: `sending` for `sending`, `unproven` for `unproven` or `completed`, else `failed`, a txid the caller holds no row of included, whatever the store holds of it). An aborted `noSend` action named in a later `sendWith` is answered `failed` and nothing of it is written or released, whether its request reads `invalid` (this line's abort) or still `nosend` (an earlier release's)

### Status Determination
| Condition | Transaction Status | ProvenTxReq Status |
|-----------|-------------------|-------------------|
| is_no_send && !is_send_with | nosend | nosend |
| is_delayed | sending | unsent |
| immediate (SendWithResult) | sending | unsent |
| already sent | unproven | (existing) |
| immediate post accepted | unproven | unmined |
| immediate post refused, a double-spend word, or a fault (a hint, bsv-stack-lean #66) | sending | unsent (the word on its history, the re-ask on the cadence) |

Note: Immediate broadcast uses `"sending"` status (not `"unproven"`). The wallet layer calls `update_transaction_status_after_broadcast()` AFTER broadcast to finalize status; if that write fails it is logged (`post_broadcast_status_write_failed`) and the call still succeeds, the send-waiting task healing the row.

`process_action_internal` opens its own `write_tx`, runs `process_action_writes(storage, conn, user_id, &args)` and commits; `createAction`'s door calls `process_action_writes` on its own transaction instead.

## Internalize Action Implementation

The `internalize_action.rs` module allows a wallet to take ownership of outputs in external transactions:

### Core Function
```rust
pub async fn internalize_action_internal(
    storage: &StorageSqlx,
    user_id: i64,
    args: InternalizeActionArgs,
) -> Result<StorageInternalizeActionResult>
```

### Protocols
| Protocol | Description |
|----------|-------------|
| `wallet payment` | Adds output value to wallet's change balance in "default" basket |
| `basket insertion` | Custom output in specified basket, no balance effect |

### Functionality
- AtomicBEEF parsing with atomic_txid validation
- The received-BEEF check (`storage::received_beef`): structure, every transaction whole, every root against the store's tracker or the services', then every input of every transaction the BEEF does not prove (the subject and each unproven ancestor) run against the output it spends, under the calling wallet's network or else the store's `chain` setting (`spend refused at offset <n>, input <i> of <txid>: <why>`), all before the writer is taken
- Output extraction (satoshis, locking scripts)
- Merge support for existing transactions (completed/unproven/nosend)
- Balance tracking with net satoshi change calculation
- Label and tag support for transaction/output organization
- ProvenTxReq creation for unproven transactions

### Merge Behavior
| Scenario | Balance Change |
|----------|---------------|
| New wallet payment | +satoshis |
| Existing change output -> wallet payment | 0 (ignored) |
| Existing non-change -> wallet payment | +satoshis |
| Wallet-managed change -> basket insertion | refused (`output <n> is wallet-managed change ...`) |
| Output in an application basket -> another basket | refused (`output <n> is already assigned to a different basket ...`) |
| Custom output in no basket or in "default" -> named basket | swept, 0 |

A basket insertion naming the default basket (any spelling that trims and lowercases to `default`) is refused before any row or basket is written: `The insertionRemittance.basket parameter must be a non-default basket`.

## Sync Implementation

The `sync.rs` module enables multi-storage synchronization:

### Core Functions
```rust
pub async fn get_sync_chunk_internal(
    storage: &StorageSqlx,
    args: RequestSyncChunkArgs,
) -> Result<SyncChunk>

pub async fn process_sync_chunk_internal(
    storage: &StorageSqlx,
    args: RequestSyncChunkArgs,
    chunk: SyncChunk,
) -> Result<ProcessSyncChunkResult>
```

### Entity Names
Constants for sync offsets (exported as `entity_names` module):
- `OUTPUT_BASKET`, `PROVEN_TX`, `PROVEN_TX_REQ`, `TX_LABEL`, `OUTPUT_TAG`
- `TRANSACTION`, `OUTPUT`, `TX_LABEL_MAP`, `OUTPUT_TAG_MAP`
- `CERTIFICATE`, `CERTIFICATE_FIELD`, `COMMISSION`

### Key Features
- **get_sync_chunk**: Dependency-ordered entity processing, offset-based resumption, size/item limiting, since filtering. A user's chunk carries the proofs its transactions are linked to and the requests whose txid one of its transactions has, nothing of another user. A transaction's proof link travels in `proofTxid` as the linked proof's txid.
- **process_sync_chunk**: A chunk whose source, destination or user identity key differs from its request's is refused (`The chunk parameter must be bound to this sync source, destination and wallet identity`). Upsert logic (INSERT/UPDATE by updated_at), ID translation for foreign keys, empty detection, change tracking. One chunk is one `write_tx` with its sync state row: a refused or failing chunk writes nothing and the threaded `SyncMap` returns to what it was. Before the transaction, `sync_proof::preflight` checks every proof row's identifiers and validates every row the store does not hold as the same proof, a new row and a replacement (the services' tracker and header: never read with the writer held), unless the chunk comes through a manager drain whose reader answered local before and after that chunk was read (`sync_scope::current()` with `local_reader()`), whose new rows are taken as given. A direct caller of the door therefore needs services for new proof rows. A validated new row without a block hash takes the header's. Inside the write transaction the held row a replacement was validated against must be unchanged (`sync_proof::unchanged`), else `proof changed during sync preparation; retry synchronization`; a replacement is stamped max(now, the chunk row's stamp, the held row's + 1 ms). The reader sends a held block hash that is not 64 hex characters as empty (`crate::services::provider_block_hash`, which also guards the block hash of a status answer, an Arcade document and an Arcade event before it is stored). An empty block hash, which this line's own stores hold, is admitted, matches a held row agreeing in every other field, and a replacement without one stores the hash of the header its validation read. The user must exist (`User not found`); a user row whose identity key is not the chunk's is refused. Proofs are applied ahead of every other row and requests last; a request's and a transaction's proof link name the proof of the row's own txid, which the store must hold (whichever chunk brought it), any other link is stored empty, and a source id mapped to two local rows refuses the chunk. An existing request keeps its status, attempts, proof link and bytes (history notes and notify ids unioned, a batch taken where none is held, a different batch refused); a new request's status is the reference's word. An older transaction row carrying a proof link where the held row has none merges its status and link alone. A held transaction is written `completed` by the merge only on a proof this store has checked (`proof_checked_here`: a `proof_root_checks` record for the root its stored path computes): where the chunk's row reads `completed` on an unchecked proof, the older row's merge takes the link (and the bytes) and the newer row's its link and other properties, each leaving the held status for the monitor review's pass; any other status, and a checked proof, merge as before. A merge that brings no link the store resolves (no proof txid, or not the row's own) never clears the held link of the row's txid, and a newer `completed` row with no such link reads `completed` only where that held link is a proof this store checked, else the held status stays. The INSERT of a row the store does not hold takes the chunk's status and link as they are, its proof's root not checked here (a limit). A row is `completed` on a checked proof only where that proof row is of the row's own txid; where the chunk's row of the same reference carries another txid, nothing of it is written over such a row (its txid, bytes, status, link and other properties stay, both merges), and the older row's merge takes a link only for the txid the held row carries. A held output's update never writes its satoshis or derivation. An output naming a basket the sync has not mapped refuses the chunk.
- **What it does not do** (parity with the reference, the 0.14 line's work): the reference's field names, deletions, the output columns beyond `provided_by` / `purpose`, a checkpoint between syncs (pages ordered by `updated_at`: a row updated between two pages can be missed until the next sync), matching a transaction by txid (it is matched by reference). A newer commission row replaces its amount and script; an unknown transaction status travels as `unprocessed`; an output in a soft-deleted basket refuses the chunk (the reader leaves the basket out). A certificate's deletion flag is not merged (`TableCertificate` has no field for it).
- **A host that exposes the sync reader or writer** checks that `args.identity_key` is the identity its caller authenticated as: neither takes a caller identity.

## BEEF Verification Implementation

The `beef_verification.rs` module provides BEEF (Background Evaluation Extended Format) merkle proof verification:

### Core Functions
```rust
pub async fn verify_beef_merkle_proofs(
    beef: &mut Beef,
    chain_tracker: &dyn ChainTracker,
    mode: BeefVerificationMode,
    known_txids: &HashSet<String>,
) -> Result<bool>

pub async fn verify_txid_merkle_proof(
    beef: &Beef,
    txid: &str,
    chain_tracker: &dyn ChainTracker,
) -> Result<bool>
```

### Verification Modes
| Mode | Description |
|------|-------------|
| `Strict` | Verify all merkle roots against chain (default) |
| `TrustKnown` | Skip verification for known txids |
| `Disabled` | Skip all verification |

### Usage
- Called by `internalize_action` to verify incoming transaction proofs
- Called by `create_action` to verify user-provided inputBEEF
- Requires `ChainTracker` to be set via `storage.set_chain_tracker()`
- Returns `Ok(true)` if valid, `Ok(false)` if no proofs to verify, `Err` if invalid

## Create Action Implementation

The `create_action.rs` module provides full transaction creation functionality:

### Core Function
```rust
pub async fn create_action_internal(
    storage: &StorageSqlx,
    chain_tracker: Option<&dyn ChainTracker>,
    user_id: i64,
    args: CreateActionArgs,
) -> Result<StorageCreateActionResult>
```

`create_action_internal` is the door with no sign step and no offer. The door itself:

```rust
pub async fn create_action_at_door_internal(
    storage: &StorageSqlx,
    chain_tracker: Option<&dyn ChainTracker>,
    user_id: i64,
    args: CreateActionArgs,
    door: CreateActionDoor<'_>,          // { offer, sign_and_process }
) -> std::result::Result<CreateActionDone, DoorRefusal>
```

With `sign_and_process` the template is signed and processed inside the create step's `BEGIN IMMEDIATE`, committed once (bsv-wallet-cli #44); the caller broadcasts after.

### Constants
| Constant | Value | Description |
|----------|-------|-------------|
| `MAX_SATOSHIS` | 2,100,000,000,000,000 | Total BTC supply in satoshis |
| `MAX_POSSIBLE_SATOSHIS` | 2,099,999,999,999,999 | Sentinel for "use max" |
| `DEFAULT_FEE_RATE_SAT_PER_KB` | 101 | Default fee rate |
| `P2PKH_LOCKING_SCRIPT_LENGTH` | 25 | Standard P2PKH output size |
| `P2PKH_UNLOCKING_SCRIPT_LENGTH` | 107 | Standard P2PKH input size |
| `MIN_DESCRIPTION_LENGTH` | 5 | Minimum description chars |
| `MAX_DESCRIPTION_LENGTH` | 2000 | Maximum description chars |
| `MAX_LABEL_LENGTH` | 300 | Maximum label chars |

### Features
- Validation: description, labels, inputs, outputs, noSendChange
- Fee calculation with accurate transaction size estimation
- Change generation with automatic UTXO management
- The spendable rule: both selection queries (`count_change_inputs_under_rule`, `allocate_change_input_by`, every pick: `DryRun`, `Within`, the host's offer) take only a coin with `spendable = 1`, and the pick only one with no spender, whether or not the action accepts delayed broadcast (the reference's `allocateChangeInput`, ts-stack 11faa7d16 `StorageKnex.ts` 4668-4690, whose delayed flag only widens the statuses to `sending`; this line's door never takes `sending`). A coin a store holds not spendable with no spender (a coin the other store spent, after a sync, since the spender does not travel; another user's coin an internalized transaction spent) is offered to no action: `tests/switched_store_selection_tests.rs`.
- The received rule (a coin the wallet received in a payment is taken by the wallet's own selection only once its transaction has a proof, unless the action carries the label `underReceivedRule`): both selection queries (`count_change_inputs_under_rule`, `allocate_change_input_by`) carry `RECEIVED_COIN_CLAUSE`, so a received coin (purpose `receive`) whose transaction is not `completed` is counted and picked only when one of the action's labels, trimmed (`insertion_basket::js_trim`, JavaScript's `trim`) and lowercased, is `underreceivedrule`; the door reads it once per action (`Door::allow_received`). The tests' `allocate_change_input` binds it off, and so do `StorageSqlx::allocate_change_input` and `count_change_inputs` (public, no door calls them), which also take change only of a transaction `completed` or `unproven` (and `sending` unless `exclude_sending`). It is the local store's selection: over a `StorageClient` the storage server selects. Sync (`upsert_output`) stores an output with its source row's `provided_by` and `purpose`, so a synced received coin is held as in its source; a chunk that carries no `purpose` is inserted with purpose `''` (selected as change), and on the update of a newer row it leaves both columns as stored (`COALESCE`); a row an earlier sync stored as `you` / `change` is left so by a second sync of an unchanged source row and takes the source's columns from a newer one
- Full input/output database state management
- Labels and tags for transaction/output organization

### BEEF Building (1:1 Parity with Go/TypeScript)
- User inputBEEF merging, recursive ancestor lookup until proven transactions
- knownTxids trimming to txid-only format, returnTXIDOnly support

## Database Schema

The module creates 16 tables via `migrations/001_initial.sql`:

| Category | Tables |
|----------|--------|
| Core | `settings`, `users`, `transactions`, `outputs`, `output_baskets` |
| Proofs | `proven_txs`, `proven_tx_reqs` |
| Certificates | `certificates`, `certificate_fields` |
| Labels/Tags | `tx_labels`, `tx_labels_map`, `output_tags`, `output_tags_map` |
| Other | `commissions`, `sync_states`, `monitor_events` |

## Usage

```rust
use bsv_wallet_toolbox::storage::sqlx::StorageSqlx;
use bsv_wallet_toolbox::services::{Services, Chain};

// Setup
let storage = StorageSqlx::open("wallet.db").await?;  // or in_memory()
storage.migrate("my-wallet", &storage_identity_key).await?;
storage.make_available().await?;

// Set services for blockchain operations (required for MonitorStorage methods)
let services = Arc::new(Services::new(Chain::Main)?);
storage.set_services(services);

let identity_key = "03abc..."; // 66-char hex public key
let (user, is_new) = storage.find_or_insert_user(&identity_key).await?;
let auth = AuthId::with_user_id(&identity_key, user.user_id);

// Transaction operations
let result = storage.create_action(&auth, CreateActionArgs { ... }).await?;
storage.abort_action(&auth, AbortActionArgs { reference: "ref".to_string() }).await?;
storage.internalize_action(&auth, InternalizeActionArgs { tx: beef_bytes, ... }).await?;

// TrxToken scopes
let token = storage.begin_transaction().await?;
// ... perform operations within scope ...
storage.commit_transaction(token).await?;  // or rollback_transaction(token)

// Query operations
let actions = storage.list_actions(&auth, ListActionsArgs { ... }).await?;
let outputs = storage.list_outputs(&auth, ListOutputsArgs { basket: "default".to_string(), ... }).await?;
let certs = storage.find_certificates(&auth, FindCertificatesArgs { ... }).await?;

// Commission tracking
let commission_id = storage.insert_commission(user.user_id, tx_id, 500, &script, "offset").await?;
let unredeemed = storage.get_unredeemed_commissions(user.user_id).await?;
storage.redeem_commission(commission_id).await?;

// Monitor events
storage.log_monitor_event("sync_started", Some(r#"{"block": 800000}"#)).await?;
let events = storage.get_monitor_events(100, Some("sync_started")).await?;
storage.cleanup_monitor_events(Duration::from_secs(86400)).await?;

// Multi-instance task locking
let acquired = storage.try_acquire_task_lock("check_proofs", "instance-1", ttl).await?;
if acquired {
    // ... run task ...
    storage.release_task_lock("check_proofs", "instance-1").await?;
}
```

## Feature Flags

Feature `sqlite` (default) enables SQLite support. MySQL is planned but not yet implemented.

## Implementation Notes

### Lock Utilities
All `std::sync::RwLock` access goes through `lock_utils::{lock_read, lock_write}` helpers (from `src/lock_utils.rs`), which convert poisoned lock errors into `crate::Error` instead of panicking.

### Owned Settings
`get_settings`, `storage_identity_key` and `storage_name` return owned copies (`TableSettings`, `String`) taken under their `RwLock`s; there is no `unsafe` in the crate. Every handle of a store shares these caches, so a reference lent out of a lock could be freed by another handle's `make_available` (review 4 G7 of bsv-wallet-cli #44). Before `make_available()`, `get_settings()` returns `TableSettings::default()`.

### TrxToken Scope Tracking
The `active_transactions` field tracks in-flight transaction scopes using opaque `u64` token IDs generated by `AtomicU64`. `begin_transaction()` registers a token, `commit_transaction()` and `rollback_transaction()` remove it. This enables grouping multiple storage operations into logical units.

### Multi-Instance Task Locking
The `task_locks` field provides in-memory task locking for multi-instance monitor support. `try_acquire_task_lock()` checks if a task is already locked by another instance (with TTL = 2x task interval). `release_task_lock()` removes the lock. This prevents duplicate task execution across monitor instances.

### Soft Deletes
Certificates and baskets use `is_deleted` flag for soft deletes rather than actual row removal. This preserves history for sync operations.

### Dynamic Query Building
The `find_*` and `list_*` methods build SQL dynamically based on provided filter arguments. Parameters are bound safely to prevent SQL injection.

### Settings Caching
Settings are loaded once via `make_available()` and cached in an `RwLock`. The `get_settings()` method returns a reference to cached data.

### MonitorStorage Integration
All MonitorStorage methods are fully implemented:
- `synchronize_transaction_statuses` - queries chain via services, updates proof records
- `send_waiting_transactions` - broadcasts via `services.post_beef()`; a refusal or a double-spend word is a hint (bsv-stack-lean #66)
- `abort_abandoned` - queries and aborts stale unsigned/unprocessed transactions
- `un_fail` - checks chain via services, restores or invalidates failed transactions
- `try_acquire_task_lock` / `release_task_lock` - multi-instance coordination
- `update_proven_tx_req_status` - direct status updates

The `review_status` and `purge_data` methods on `WalletStorageWriter` are also fully implemented:
- `review_status` - syncs completed proven_tx_req status to associated transactions
- `purge_data` - deletes old failed/invalid proven_tx_reqs, cleans raw data from completed ones

### Services Dependency
Operations requiring blockchain access (BEEF verification, broadcasting, header lookups, MonitorStorage methods) require `WalletServices` to be set via `set_services()`. Calling `get_services()` before setting returns an error.

## Tests

Total: 176 tests across all modules.

| Module | Tests | Key Coverage |
|--------|-------|--------------|
| `create_action.rs` | 45 | Validation, fee calculation, BEEF building, Go test parity |
| `process_action.rs` | 35 | txid computation, VarInt parsing, script offsets, Go test parity |
| `storage_sqlx.rs` | 32 | CRUD, list methods, certificate filters, monitor ops, TrxToken, task locks |
| `beef_verification.rs` | 25 | Merkle proof verification, verification modes, edge cases |
| `abort_action.rs` | 19 | Status validation, UTXO release, lookup by txid |
| `internalize_action.rs` | 11 | Wallet payment, basket insertion, merge scenarios |
| `sync.rs` | 9 | Chunk retrieval, upsert logic, ID translation, roundtrip |

Run with:
```bash
cargo test --features sqlite storage::sqlx
```

## Related

- `../traits.rs` - Trait definitions (`WalletStorageReader`, `WalletStorageWriter`, `MonitorStorage`)
- `../entities/` - Table entity structs (`TableUser`, `TableOutput`, `TransactionStatus`)
- `../client/` - Remote storage client (alternative implementation)
