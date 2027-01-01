# src/services/ - Blockchain Services Layer
> Multi-provider blockchain API abstraction with automatic failover

## Overview

The services module provides a unified interface for interacting with BSV blockchain services. It coordinates multiple service providers (WhatsOnChain, ARC, Bitails, BHS) with automatic failover and call tracking. The system uses a collection-based pattern where each operation type maintains an ordered list of providers that are tried sequentially until one succeeds.

## Test and bench isolation (#182, #248, #263)

Every toolbox-owned HTTP client is imported from private `providers/http_client.rs`. Under
`cfg(test)` or `feature = "bench-support"`, it checks the built request URL
before execution and permits only `127.0.0.1`, `localhost`, and `::1`.
Other hosts return `Error::NetworkError` naming the host, #182, and rule 28.
Redirects pass the same check, proxy configuration is disabled, and
`localhost` resolution is pinned to loopback addresses. The guard covers
all providers, the explorer header fallback, Arcade SSE, fiat rates, all three
lookup resolver constructors, certificate issuance, and the unauthenticated
storage client's HTTP path. Changing a URL or post mode cannot disable it.
The shared HTTP module stays in services because wallet and storage already
depend on services. The authenticated storage
path uses a separate wrapper around the SDK's `SimplifiedFetchTransport`
under the same cfgs (#263). It calls the shared `check_url` on the peer's
configured base URL before every SDK send, including through `peer()`.
This covers the default authenticated branch without an opt-in flag.
Since the bsv-rs 0.9.0-beta.2 pin the wrapper builds the SDK transport with
`SimplifiedFetchTransport::with_client` (bsv-rs #320) and the policy's client
(`sdk_transport_client`: no proxy, `localhost` pinned, no redirect followed,
the SDK's own 30 s and 10 s timeouts), so the SDK's connections come under
the policy too and a redirect status is refused by the SDK before its body.

Constructors can still describe production defaults in these builds, so
configuration and ordering tests keep their existing assertions. A request
to those defaults is refused before any connection. Use `MockWalletServices`
for pure wallet tests, or give the existing fixture seams loopback URLs.
The production configuration (neither test nor `bench-support`) re-exports
the original reqwest types and keeps their behavior and public API.

`network_isolation_tests.rs` captures a default request without sending it
and checks the URL policy and redirects. `network_post_tests.rs` exercises
both post modes, configured providers, and hostile proxy environments in
child processes. `tests/network_isolation_tests.rs` runs those witnesses
against the library compiled as an external dependency with `bench-support`.
Cargo does not set `cfg(test)` on that dependency, so integration isolation
coverage must enable the feature. Keep the lane's proxy prefix on every
`cargo test` as well.

The loopback table (#683, `providers/loopback_table.rs`, same cfgs) answers
the explorer rungs from a test's own rows with no socket: build the
`Services` inside `LoopbackTable::building(|| ...)` and every client built
there answers from the table, at any host (nothing leaves the process, so
`check_url` is not asked); an unmatched request reads the socket's send
fault, `error sending request for url (<url>)`. The ladders' failover,
pacing and call history run unchanged over it (`collection.rs` has no
hook). The texts a host sees through it are the socket transport's for the
same answer, and each difference is named in the table at the head of
`providers/loopback_table.rs`. Clients built at call time (fiat rates,
Arcade SSE, the BRC-104 peer) stay on the socket and #182.

The `*_network_isolation_tests.rs` files beside lookup, certificate issuance,
and the storage client check remote refusals and redirects plus successful
loopback requests with the existing request headers and bodies. Lookup keeps
its graceful failover behavior, so its refusal witness inspects the client's
typed error directly. Storage's witnesses also check authenticated remote
refusals and a loopback handshake, and run in the integration target with
`sqlite,remote,bench-support`. Production builds the same wrapper over reqwest
(see Outward bounds); lookup's per-request timeouts and issuance headers are unchanged.

## Outward bounds

Every door's client is `providers/http_client.rs`'s `Client` in every build (production wraps reqwest; test and bench builds add #182's check and the loopback table). A door's builder sets `connect_timeout(CONNECT_TIMEOUT)` (10 s), its total time (`timeout`) and `answer_limit(<door's bound>)`; `Response::bytes`, `text` and `json` read chunk by chunk and stop past the bound with `RequestError::TooLarge` (a declared length past it stops before any read), which converts to `Error::NetworkError` (transient in the ladders, as a timeout). A door's own read closure is applied through `AnswerRead::or_door`, which keeps the door's mapping for every other fault and hands an answer past the bound on as that network fault, never a parse or "invalid" error. The bounds (`http_client.rs` constants): `TX_ANSWER_MAX_BYTES` 64 MiB (WhatsOnChain, Bitails, BananaBlocks: one 32 MiB transaction as hex), `STATUS_ANSWER_MAX_BYTES` 8 MiB (ARC, Arcade REST), `HEADER_ANSWER_MAX_BYTES` 4 MiB (BHS, Chaintracks, the explorer header fallback), `RATES_ANSWER_MAX_BYTES` 256 KiB (fiat rates), `STORAGE_ANSWER_MAX_BYTES` 16 MiB (the storage client's unauthenticated door). The Arcade event stream has a connect time and no total time; `SseFrameParser` caps a line and a frame's data at `SSE_LINE_MAX_BYTES` (1 MiB), after which `stream_once` ends that connection with `NetworkError` and `arcade_events`' loop reconnects. A provider posts with `posting_client`: the same bounds, no redirect followed and no second try by reqwest itself, so a call is one request. A client built with no `answer_limit` reads whole (the lookups, which have their own bounds). Witnesses: `outward_bounds_tests.rs` (a raw loopback listener that stalls, streams without end and counts what it wrote, or answers at the bound).

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         Services                                 │
│  (Main orchestrator implementing WalletServices trait)          │
├─────────────────────────────────────────────────────────────────┤
│                    ServiceCollection<T>                          │
│  (Per-operation failover with call history + adaptive timeouts) │
├───────────────┬───────────────┬───────────────┬─────────────────┤
│ WhatsOnChain  │     ARC       │    Bitails    │      BHS        │
│ - Raw TX      │ - BEEF Post   │ - Raw TX      │ - Height        │
│ - Merkle Path │ - Merkle Path │ - Merkle Path │ - Header by Ht  │
│ - UTXO Status │ - Tx Status   │ - Tx Status   │ - Merkle Root   │
│ - Script Hist │               │ - Script Hist │   Validation    │
│ - Exchange $  │               │ - Height      │ - Chain Tip     │
│ - Chain Info  │               │               │                 │
└───────────────┴───────────────┴───────────────┴─────────────────┘
```

## Files

| File | Lines | Purpose |
|------|-------|---------|
| `mod.rs` | 183 | Module root with re-exports, `ServicesOptions` config, `Chain` re-export |
| `post_answer.rs` | - | What a broadcaster answered to a post and to a question by the id, as typed values |
| `traits.rs` | 884 | `WalletServices` trait, `NLockTimeInput`, all result types, helper functions |
| `services.rs` | 1210 | `Services` struct implementing `WalletServices` with multi-provider orchestration |
| `collection.rs` | 762 | `ServiceCollection<S>` failover container with call history and adaptive timeouts |
| `mock.rs` | 1396 | `MockWalletServices` for testing with configurable responses and call tracking |
| `providers/` | - | Individual provider implementations (WhatsOnChain, ARC, Bitails, BHS) |

## Key Types

### Chain (mod.rs)

`Chain` has `Main` (the default), `Test` and `Regtest`; `as_str()` and lowercase serde use `main`, `test` and `regtest`. `Regtest` is the port's extension beyond the reference's two stored values. It uses the Test arm for service options, provider URLs, discovery resolvers and the wallet `Network` mapping until its own services follow. Its script eras are bsv-rs's `ChainParams::regtest()` (the SV node's 10,000 Genesis and 15,000 Chronicle) since the beta.4 re-pin, and the chaintracks verifier tip answers for it with the node's regtest CSV height 576 (`chainparams.cpp:1470`); the hold of #439 (`REGTEST_TIP_HELD`) is lifted. A host on other regtest heights (Teranode's 100 and 200, `ChainParams::regtest().with_activation_heights(100, 200)`) has no store option for them yet.

### Services (services.rs:71)

Main orchestrator coordinating all blockchain operations:

```rust
pub struct Services {
    pub chain: Chain,
    pub options: ServicesOptions,
    pub whatsonchain: StdArc<WhatsOnChain>,
    pub arc_taal: Option<StdArc<Arc>>,        // classic mode only; None in Arcade mode (#317)
    pub arc_gorillapool: Option<StdArc<Arc>>, // classic mode with a URL only; None in Arcade mode
    pub arcade: Option<StdArc<Arcade>>,       // Arcade mode only
    pub bitails: StdArc<Bitails>,
    pub bhs: Option<StdArc<BlockHeaderService>>,
    pub post_beef_mode: PostBeefMode,
    // Internal RwLock-protected service collections for each operation...
    // Cached exchange rates (BSV and fiat)...
}
```

**Factory Methods (all return `Result<Self>`):**
- `Services::new(chain)` - Create with chain-appropriate defaults: Arcade at `ARCADE_V2_MAINNET` on main; refuses on test, which names no Arcade endpoint (#317)
- `Services::mainnet()` - Create with mainnet defaults (Arcade at `ARCADE_V2_MAINNET`)
- `Services::testnet()` - Create with testnet configuration (refuses: the crate has no Arcade testnet constant)
- `Services::with_options(chain, options)` - Create with custom options; refuses Arcade mode with an empty `arc_url`

**Key Methods:**
- `get_raw_tx(txid, use_next)` - Retrieve raw transaction bytes
- `get_merkle_path(txid, use_next)` - Get merkle proof for SPV verification; it proves a txid alone. Where the services hold the transaction's bytes (`bind_spender`, `get_beef`) the served path is bound to them by `served_path_proves` (`crate::proof_leaf`, BRC-237): bytes that hash to the txid and are not 64 long, else the spender is bound, not proven, and the bundle carries no path
- `get_beef(txid, known_txids)` - Build BEEF from raw tx and merkle path
- `post_beef(beef, txids)` - Broadcast BEEF-format transaction
- `get_utxo_status(output, format, outpoint, use_next)` - Check if output is unspent
- `get_utxo_leads(script_hash, format)` - The union of every explorer's unspent list for a script: leads for discovery, never a verdict (0.12.0)
- `get_status_for_txids(txids, use_next)` - Check confirmation status of transactions
- `get_script_hash_history(hash, use_next)` - Get transaction history for script (feature `break-glass-script-history`, off by default: a chain scan)
- `get_bsv_exchange_rate()` - Get cached USD/BSV rate (via WhatsOnChain)
- `get_fiat_exchange_rate(currency, base)` - Get fiat exchange rate (auto-refreshes from API)
- `get_height()` - Get current blockchain height (BHS -> WoC -> Bitails failover)
- `hash_to_header(hash)` - Get block header by hash from the Chaintracks header service; WoC -> Bitails only under `break_glass_explorer_headers` (off by default, every call logged at warn)
- `n_lock_time_is_final(n_lock_time)` - Check if raw nLockTime value allows mining
- `n_lock_time_is_final_for_tx(input)` - Check nLockTime finality with sequence info
- `get_services_call_history(reset)` - Get diagnostics for all service calls
- `set_post_beef_mode(mode)` - Configure broadcast behavior

**Provider Count Methods:**
- `get_merkle_path_count()` - Number of merkle path providers
- `get_raw_tx_count()` - Number of raw tx providers
- `post_beef_count()` - Number of post beef providers
- `get_utxo_status_count()` - Number of UTXO status providers

### A host's services object and the store's writer

No store write is held across a `post_beef` call on any road (`createAction`,
`signAction`, `internalizeAction`'s held body, the stored-action door, the
send-waiting task, the lost-proof announce): every door commits before it
posts; the stored post, the send-waiting pass and the lost-proof announce
rebuild their BEEF on a reader. A host's `WalletServices` may therefore
write to the store through the store's writer (`write_tx()`) before it passes
a post on. It must take the writer through a clone of the same `StorageSqlx`
it gave the `Wallet` and the `Monitor`, and must not open the file a second
time. It takes the writer only through `write_tx()` on that clone: not
through a `WalletStorageManager`, whose own lock (`run_as_writer`) is held
across the stored post, the internalize post, the send-waiting pass and the
lost-proof announce; and it never calls a `Wallet` door from inside
`post_beef`, since the wallet's spend lock is held across `signAction`'s and
`internalizeAction`'s posts. Witnesses: `tests/post_holds_no_write_tests.rs`
(the acquire under a tenth of `STORE_BUSY_CEILING_MS`, one witness a road).

### WalletServices Trait (traits.rs:117)

Core trait that `Services` implements:

```rust
#[async_trait]
pub trait WalletServices: Send + Sync {
    async fn get_chain_tracker(&self) -> Result<&dyn ChainTracker>;
    async fn get_height(&self) -> Result<u32>;
    async fn get_header_for_height(&self, height: u32) -> Result<Vec<u8>>;
    async fn hash_to_header(&self, hash: &str) -> Result<BlockHeader>;
    async fn get_raw_tx(&self, txid: &str, use_next: bool) -> Result<GetRawTxResult>;
    async fn get_merkle_path(&self, txid: &str, use_next: bool) -> Result<GetMerklePathResult>;
    // The served path's root asked of the caller's tracker; default: get_merkle_path
    async fn get_merkle_path_checked_by(&self, txid: &str, use_next: bool, tracker: &dyn ChainTracker) -> Result<GetMerklePathResult>;
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>>;
    async fn get_utxo_status(&self, output: &str, format: Option<GetUtxoStatusOutputFormat>,
                             outpoint: Option<&str>, use_next: bool) -> Result<GetUtxoStatusResult>;
    async fn get_status_for_txids(&self, txids: &[String], use_next: bool) -> Result<GetStatusForTxidsResult>;
    #[cfg(feature = "break-glass-script-history")]
    async fn get_script_hash_history(&self, hash: &str, use_next: bool) -> Result<GetScriptHashHistoryResult>;
    async fn get_bsv_exchange_rate(&self) -> Result<f64>;
    async fn get_fiat_exchange_rate(&self, currency: FiatCurrency, base: Option<FiatCurrency>) -> Result<f64>;
    fn hash_output_script(&self, script: &[u8]) -> String;
    async fn is_utxo(&self, txid: &str, vout: u32, locking_script: &[u8]) -> UtxoVerdict; // UnspentHint (two explorers say unspent, no bound spender) | Spent (by proof only) | SpentHint (two explorers agree, unproven) | Unknown (could not look)
    async fn is_utxo_with_spender(&self, txid: &str, vout: u32, locking_script: &[u8]) -> (UtxoVerdict, Option<BoundSpender>); // the same pass, the spender spend_evidence bound by bytes { txid, confirmed } beside the verdict (#44); a named spender its bytes cannot bear out is (Unknown, None), and the binding needs no header service: bytes alone give (SpentHint, Some { confirmed: false }) (#96); default None
    async fn get_utxo_leads(&self, script_hash: &str, format: Option<GetUtxoStatusOutputFormat>) -> Result<UtxoLeads>; // leads, not a verdict; `partial` names a list cut short (10 pages of 1000 an explorer); default Err(NoExplorerAnswered)
    async fn n_lock_time_is_final(&self, n_lock_time: u32) -> Result<bool>;
    async fn n_lock_time_is_final_for_tx(&self, input: NLockTimeInput) -> Result<bool>;
    async fn get_beef(&self, txid: &str, known_txids: &[String]) -> Result<GetBeefResult>;
    fn get_services_call_history(&self, _reset: bool) -> ServicesCallHistory { .. } // default impl
}
```

**`use_next` Parameter:** Several methods accept a `use_next: bool` parameter. When `true`, the service collection skips to the next provider before starting the failover cycle. This is useful for retrying with alternate providers when the current one returned incomplete results.

### NLockTimeInput (traits.rs:28)

Pre-extracted data for nLockTime finality checks:

```rust
pub struct NLockTimeInput {
    pub lock_time: u32,
    pub all_sequences_final: bool,
}
```

**Factory Methods:**
- `NLockTimeInput::from_lock_time(u32)` - From raw nLockTime value
- `NLockTimeInput::from_transaction(&Transaction)` - From Transaction reference
- `NLockTimeInput::from_raw_tx(&[u8])` - From raw transaction bytes; exactly one transaction since the bsv-rs beta.8 pin (bytes after it, or an output of 2^53 satoshis or more, are `InvalidArgument`, bsv-rs #840, #844; `nlock_time_reader_tests.rs`)
- `NLockTimeInput::from_hex_tx(&str)` - From hex-encoded transaction

**Finality Rules:**
1. If all inputs have sequence = 0xFFFFFFFF, transaction is immediately final
2. If nLockTime >= 500,000,000: Unix timestamp, final if in the past
3. If nLockTime < 500,000,000: block height, final if current height > nLockTime

### ServiceCollection (collection.rs:47)

Generic failover container maintaining ordered providers with adaptive timeout support:

```rust
pub struct ServiceCollection<S> {
    pub service_name: String,
    services: Vec<NamedService<S>>,
    index: usize,
    since: DateTime<Utc>,
    history_by_provider: HashMap<String, ProviderCallHistoryInternal>,
    timeout_config: AdaptiveTimeoutConfig,
    avg_response_ms: AtomicU64,  // EMA of response times
}
```

**Key Methods:**
- `new(name)` - Create new collection with default timeout config
- `with_timeout_config(name, config)` - Create with custom adaptive timeout
- `add(name, service)` / `with(name, service)` - Add provider to collection
- `remove(name)` - Remove provider by name
- `count()` / `is_empty()` - Collection size queries
- `current_name()` / `current_service()` - Get current provider
- `next()` - Advance to next provider (wraps around)
- `reset()` - Return to first provider
- `move_to_last(name)` - De-prioritize failing provider
- `service_to_call()` / `get_service_to_call(index)` - Get service with call metadata
- `all_services_to_call()` - Get all services for parallel operations
- `all_services_owned()` - Get owned copies (avoids lock contention, requires `S: Clone`)
- `all_services_from_current()` - Get services in round-robin order from current index (requires `S: Clone`)
- `clone_collection()` - Clone with fresh history (requires `S: Clone`)
- `add_call_success/failure/error(provider, call)` - Record call outcome
- `get_call_history(reset)` - Get statistics, optionally reset counters

**Adaptive Timeout Methods:**
- `timeout_config()` / `set_timeout_config(config)` - Get/set timeout config
- `get_current_timeout()` - Compute timeout from EMA (clamped to min/max)
- `record_response_time(elapsed_ms)` - Update EMA (0.7 old + 0.3 new)
- `avg_response_ms()` - Get current average response time (None if no data)

### AdaptiveTimeoutConfig (collection.rs:21)

Configuration for dynamic timeout adjustment based on response times:

```rust
pub struct AdaptiveTimeoutConfig {
    pub min_timeout_ms: u64,       // Default: 5,000
    pub max_timeout_ms: u64,       // Default: 60,000
    pub multiplier: f64,           // Default: 2.0
    pub initial_timeout_ms: u64,   // Default: 30,000
}
```

Timeout = clamp(avg_response_ms * multiplier, min, max). Uses `initial_timeout_ms` when no response data is available.

### SharedServiceCollection (collection.rs:587)

Thread-safe wrapper for concurrent access:

```rust
pub struct SharedServiceCollection<S>(pub Arc<RwLock<ServiceCollection<S>>>);
```

Methods: `new(collection)`, `read()` -> `Result<RwLockReadGuard>`, `write()` -> `Result<RwLockWriteGuard>`. Uses `lock_utils::lock_read/lock_write` for safe locking. Implements `Clone`.

### ServicesOptions (mod.rs:61)

Configuration for service providers:

```rust
pub struct ServicesOptions {
    pub whatsonchain_api_key: Option<String>,
    pub bitails_api_key: Option<String>,
    pub bananablocks_base: Option<String>, // None = the chain's default, "" = off
    pub arc_url: String,                // the Arcade endpoint; "" by default
    pub arc_config: Option<ArcConfig>,  // classic mode only
    pub arc_gorillapool_url: Option<String>, // classic mode only; None by default
    pub arc_gorillapool_config: Option<ArcConfig>,
    pub arcade_v2: bool,                // true by default (#317)
    pub arcade_config: Option<ArcadeConfig>,
    pub bhs_url: Option<String>,
    pub bhs_api_key: Option<String>,
    pub bsv_update_msecs: u64,       // 15 min default
    pub fiat_update_msecs: u64,      // 24 hour default
    pub fiat_exchange_rates: FiatExchangeRates,
    pub timeout_config: AdaptiveTimeoutConfig,
}
```

**Builder Methods:**
- `ServicesOptions::mainnet()` / `default()` - Create with defaults: Arcade mode at the crate's public `ARCADE_V2_MAINNET`, no GorillaPool (#317, the keeper's reading on PR #342)
- `ServicesOptions::testnet()` - The same with no Arcade endpoint (the crate has no Arcade testnet constant): name one with `with_arcade` before construction
- `with_woc_api_key(key)` - Set WhatsOnChain API key
- `with_bitails_api_key(key)` - Set Bitails API key
- `with_bananablocks_base(url)` - BananaBlocks API base (default per chain; empty = off)
- `without_bananablocks()` - Leave BananaBlocks out of every ladder
- `with_arcade(url, config)` - Arcade mode: `arc_url` is the Arcade endpoint (another than the default `ARCADE_V2_MAINNET`, or on testnet); no classic ARC provider is built
- `with_classic_arc(url, config)` - **Deprecated** (0.14.0): classic mode (`arcade_v2 = false`), TAAL ARC from `url`; serves the CLI's hermetic stub until it speaks Arcade. An empty or blank `url` refuses at construction (`NO_CLASSIC_ARC_URL`, #345)
- `with_arc(url, config)` - **Deprecated** (0.14.0): the same as `with_classic_arc`
- `with_gorillapool(url, config)` - Set GorillaPool ARC configuration (classic mode only)
- `with_bhs_url(url)` - Set Block Header Service URL
- `with_bhs_api_key(key)` - Set Block Header Service API key
- `with_bhs(url, api_key)` - Set BHS URL and API key together
- `with_timeout_config(config)` - Set adaptive timeout configuration

### FiatCurrency (traits.rs:701)

Supported fiat currencies for exchange rate conversions:

```rust
pub enum FiatCurrency { USD, GBP, EUR }
```

**Methods:**
- `FiatCurrency::parse(s)` - Parse from string (case-insensitive)
- `as_str()` - Get currency code as string
- Implements `FromStr` and `Display`

### FiatExchangeRates (traits.rs:747)

Fiat exchange rates with USD as base:

```rust
pub struct FiatExchangeRates {
    pub timestamp: DateTime<Utc>,
    pub base: FiatCurrency,
    pub rates: HashMap<FiatCurrency, f64>,
}
```

**Methods:**
- `FiatExchangeRates::new(rates)` - Create with given rates
- `FiatExchangeRates::default()` - Create with default rates (USD=1.0, EUR=0.85, GBP=0.79)
- `is_stale(max_age_msecs)` - Check if rates need refresh
- `get_rate(currency, base)` - Get exchange rate between currencies

## MockWalletServices (mock.rs:161)

Full `WalletServices` implementation for testing with configurable responses, call tracking, and sequence support.

```rust
pub struct MockWalletServices {
    chain_tracker: MockChainTracker,
    height: u32,
    post_beef_response: Mutex<MockResponse<Vec<PostBeefResult>>>,
    get_raw_tx_response: Mutex<MockResponse<GetRawTxResult>>,
    get_merkle_path_response: Mutex<MockResponse<GetMerklePathResult>>,
    // ... responses for each method
    call_history: Mutex<Vec<MockCallRecord>>,
    call_counts: Mutex<HashMap<String, usize>>,
}
```

**Construction:**
- `MockWalletServices::new()` - All-success defaults (height=880,000)
- `MockWalletServices::builder()` - Builder pattern for custom responses

**Builder Methods (MockWalletServicesBuilder):**
- `height(u32)` - Set blockchain height
- `post_beef_success()` / `post_beef_network_error(msg)` / `post_beef_double_spend(txid, competing)` / `post_beef_already_known(txid)` / `post_beef_service_unavailable()` / `post_beef_rate_limited()` - Preset post_beef responses
- `post_beef_response(MockResponse)` / `get_raw_tx_response(MockResponse)` / `get_merkle_path_response(MockResponse)` / `get_utxo_status_response(MockResponse)` / `get_status_for_txids_response(MockResponse)` / `get_script_hash_history_response(MockResponse)` - Custom responses
- `get_raw_tx_error(kind, msg)` - Shorthand for error response

**Call Inspection:**
- `call_history()` - Get all `MockCallRecord` entries
- `call_count(method)` - Count calls to a specific method
- `total_calls()` - Total calls across all methods
- `reset_history()` - Clear call records and counters

**MockResponse Enum:**
- `MockResponse::Success(T)` - Return value directly
- `MockResponse::Error(MockErrorKind, String)` - Return an error
- `MockResponse::Sequence(Vec<MockResponse<T>>)` - Ordered responses; repeats last when exhausted

**MockErrorKind:** `NetworkError`, `ServiceError`, `BroadcastFailed`, `NoServicesAvailable`, `ValidationError`, `InvalidArgument`, `NotFound`, `TransactionError`, `Internal`

**Helper Constructors:**
- `success_post_beef_result(name, txids)` - Create successful PostBeefResult
- `error_post_beef_result(name, error_msg)` - Create failed PostBeefResult
- `double_spend_post_beef_result(name, txid, competing_tx)` - Create double-spend result
- `already_known_post_beef_result(name, txid)` - Create "already known" result

## Result Types (traits.rs)

| Type | Purpose |
|------|---------|
| `GetRawTxResult` | Raw transaction bytes with provider name |
| `GetMerklePathResult` | Merkle proof in TSC/BUMP format with optional header |
| `GetBeefResult` | BEEF data with txid, proof status, and error info |
| `PostBeefResult` | Broadcast result with per-txid status (`is_success()` helper) |
| `PostTxResultForTxid` | Single transaction broadcast result with double-spend detection (`is_success()` helper) |
| `GetUtxoStatusResult` | UTXO check with details list |
| `UtxoDetail` | Individual UTXO info (txid, index, satoshis, height) |
| `GetStatusForTxidsResult` | Batch transaction status check |
| `TxStatusDetail` | Single transaction status (unknown/known/mined with depth) |
| `GetScriptHashHistoryResult` | Transaction history for address |
| `ScriptHistoryItem` | Single history entry (txid, height) |
| `BlockHeader` | Parsed block header with all fields and `to_binary()` method |
| `BsvExchangeRate` | Cached exchange rate with `is_stale()` check |
| `GetUtxoStatusOutputFormat` | Enum: `HashLE` (default), `HashBE`, `Script` |

## Call Tracking Types (collection.rs)

| Type | Purpose |
|------|---------|
| `ServiceCall` | Individual call metadata (timing, success, error) |
| `ServiceCallError` | Error details (message, code) |
| `ServiceToCall` | Service reference with call metadata for operations |
| `CallCounts` | Statistics (success/failure/error counts with time range) |
| `ProviderCallHistory` | Per-provider call history and statistics |
| `ServiceCallHistory` | Complete history for a service collection |
| `ServicesCallHistory` | Aggregated history across all service types (traits.rs:91) |

## Provider Priority by Operation

The `Services` constructor sets up provider priority for each operation:

| Operation | Provider Order |
|-----------|----------------|
| `get_merkle_path` | ArcadeV2 (opt-in, first) -> WhatsOnChain -> BananaBlocks -> Bitails |
| `get_raw_tx` | WhatsOnChain -> BananaBlocks -> Bitails |
| `post_beef` | Arcade mode (`arcade_v2`): ArcadeV2 -> Bitails -> WhatsOnChain, no classic ARC (#317). Classic mode: TAAL ARC -> GorillaPool ARC (when configured) -> Bitails -> WhatsOnChain. With a `BroadcastMemory` attached, the last accepting provider is tried first (never ahead of Arcade unless it is Arcade) |
| `get_utxo_status` | WhatsOnChain -> BananaBlocks -> Bitails, a rotating start, asked until two agree or none is left; an unspent only from two, a not-listed only from two, anything else `status: "error"` (could not look); BananaBlocks answers an outpoint only (not asked a script's question), and its `spent: false` counts only for an output whose script is the asked one |
| `get_status_for_txids` | ArcadeV2 (opt-in, first) -> WhatsOnChain -> Bitails -> BananaBlocks; each provider after the first is asked about every txid no earlier one placed as `mined`, those nobody has placed first; `mined` stands against `known`, `known` against `unknown`, in any order (`StatusWords`); `unknown` is the answer only when EVERY provider answered cleanly that it does not know the transaction, and `orphan` when every provider answered, none placed it and Arcade holds it as an orphan (no absence: nothing is retired or ended on it); anything else (a fault, a batch stopped early, a document about another txid, WhatsOnChain's entry with another error word or none, Arcade holding it with no network word or answering a word it does not define) is no answer: the txid is left out and `error` says `could not look: not every status source answered for <txids>` |
| `get_script_hash_history` | WhatsOnChain -> Bitails (feature `break-glass-script-history`, off by default: a chain scan) |
| `get_height` | Chaintracks tip header -> BHS -> error; no explorer (not via ServiceCollection) |

**The ladder's rule (0.12.0; the owner's word of 2026-10-22, bsv-wallet-cli#50).** Every chain question that leaves our services asks WhatsOnChain, BananaBlocks and Bitails as each other's fallbacks, because each scanner has its own rate limits. A fault (a 429, a timeout, a 5xx, a malformed body, bytes that do not hash to the txid) is "could not look": it moves the question to the next rung within the same call, before any retry round, and is never read as "unspent" or "absent". A negative, "unspent" as much as "not listed", needs a second provider's clean answer (`UTXO_POSITIVE_PROVIDERS = UTXO_NEGATIVE_PROVIDERS = 2`: two of the three), because the callers that act on an unspent (`un_fail`, `poisoned_chain`, `locked_inputs`, bsv-wallet-cli's `probe_input_spend`) restore or release coins; a spender named and bound by its own bytes stands on one, and `is_utxo` asks for one even after two unspent answers. No provider sleeps on a 429: it is `Error::RateLimited` at once, carrying the Retry-After, recorded in the call history with code `RATE_LIMITED`, and that rung is skipped without a request until Retry-After passes (the utxo ladder's retry round, the only one, re-asks only a transient fault: a 5xx, a 408, a timeout or a transport failure, never a 429, a 404 that is an answer, a malformed body or a script mismatch; `FaultKind`). Rate gates are the process's, one per host and key (`RateGate::shared`), so several `Services` in one process share one budget; Bitails has one too (0.12.0, a 429 is never slept on; not exposed, unlike WhatsOnChain's and BananaBlocks' `rate_gate()`). The header services pass the same gate (#148, the keeper's reading of rule 28 on 2026-10-31 22:0xZ: a 429 with Retry-After is the server's own word on its load, and T1 scales with our use, our own header service included): Chaintracks and BHS each hold a process `RateGate` (one per base and key, a 1 s window when no Retry-After is sent, no pace of their own), so after a 429 the header rung is `Error::RateLimited` without a request until Retry-After passes and the header ladder asks the next rung; the header ladders keep no call history, so a closed rung shows in the ladder's error text (`chaintracks: Rate limited: Chaintracks: retry after <n>s`). BananaBlocks paces itself per process with a token bucket, a burst of 30 refilled at 0.5/s, so 60 in the opening minute and 30 a minute sustained, under BananaBlocks' 80; `ServicesOptions::with_bananablocks_base(url)` moves it, `without_bananablocks()` (or an empty base) turns it off. `spend_evidence` asks WhatsOnChain's `/tx/{txid}/{vout}/spent` and then BananaBlocks' `/txo/{txid}/{vout}` `spent_txid`, each name bound by the spender's own bytes; a `/txo` the utxo ladder already read is reused, not asked again, so an unspent verdict costs one BananaBlocks request when it answers; after a fault `spend_evidence` asks it once more (up to three with a 5xx retried in the ladder). WhatsOnChain's and Bitails' unspent-set reads report a body cut short as `NetworkError` (transient) and a malformed body as `ServiceError` (deterministic).

**Leads vs verdicts (0.12.0, bsv-wallet-cli's `sync`, its review's M1).** `get_utxo_status` and `is_utxo` give a VERDICT ("this output is unspent"), which callers act on by restoring or releasing coins, so an unspent needs two explorers' clean answers and a gap is "could not look". `get_utxo_leads(script_hash, format)` answers a different question, discovery: which outputs might pay this script. A lead (`UtxoLead { txid, vout, satoshis, listed_by }`) is acted on only after the caller verifies the output by its transaction's bytes and its proof against the header service (bsv-wallet-cli's receive does), so one explorer's list is enough to look and the union of every explorer's list, keyed by outpoint, is the fullest look. Every lead source is asked through its shared rate gate, every page of it (WhatsOnChain `/script/{hash}/unspent/all`, then `?token=` its `nextPageToken`; Bitails `/scripthash/{hash}/unspent?limit=1000&from=N`, read on while a page is full; and BananaBlocks `/address/{address}/utxos?limit=1000`, then `&cursor=` while `hasMore`, only when the script is the exact P2PKH template `76a914<20>88ac` handed as itself, `GetUtxoStatusOutputFormat::Script`: BananaBlocks lists by address, never by script hash, and an item whose `script_type` is given and is not `p2pkh` is left out). The limits: 1000 outputs a page, at most `LEAD_PAGES_MAX` = 10 pages (10,000 outputs) an explorer; an explorer cut short (the cap reached while it had more, or a later page that could not be read: a transport fault, a 429, a status) keeps the pages it gave, stays in `answered` and is named in `partial`. `answered` means "answered", never "listed everything"; `partial` means "cut short": an output past its pages may exist. A list holding a txid that is not 64 hex characters, on any page, is that explorer's malformed answer (a deterministic fault, none of its leads taken), as is a later page that was read and does not parse; a fault moves on at once and is recorded in `faults` (a transient one is asked once more after the 2 s retry round; a 429 or a deterministic one is not); `answered` names who answered (an empty list is an answer); `Error::NoExplorerAnswered { faults }` ("Could not look: no explorer answered: ...") only when none did. A lead is never `UtxoVerdict::UnspentHint`, and nothing in the crate stores, releases or spends on one.

**Ladder replay timing (#194).** The fixture host's private `services_at`
returns its `Services` and the held `Clock` shared by all three explorer
gates and the two header services' gates (#148). Ordinary replays leave
that clock still. The status fixture for a 429 without Retry-After also
runs with explicit clock advances: closed at
999 ms, open at 1000 ms, with the recorded results and request bodies
unchanged before the deadline. The boundary test sleeps nowhere. Production
still uses `Clock::default()` and real time; WhatsOnChain's default window
remains one second. This test seam changes no public constructor or wire field.

Note: `get_height` asks the header service only (Rule 28): the Chaintracks tip header's height, then BHS, then an error. No explorer is asked. Every header-service request passes that service's Retry-After gate (#148).

Note: when Arcade is configured (`ServicesOptions::with_arcade`), a wallet's
own broadcaster is also its proof and status source. Arcade's `GET /tx/{txid}`
answers `MINED` with `merklePath`, `blockHeight` and `blockHash`, so ONE call
per txid serves both the batch triage and the proof, and the third-party
indexers are only reached for what Arcade cannot answer. Ordering is unchanged
when Arcade is not configured.

Note: Arcade mode is the default and has no classic ARC provider (the
owner's word of 2026-10-27, "arc is just deprecated, arcade is the
standard", #317): `arc_taal` and `arc_gorillapool` are `None` whatever
`arc_gorillapool_url` says, the post ladder is ArcadeV2, Bitails,
WhatsOnChain, and `get_broadcaster_statuses` asks Arcade alone. `default()`
and `mainnet()` name the crate's public `ARCADE_V2_MAINNET`; options whose
`arc_url` is empty (a caller emptied it, or `testnet()`: the crate has no
Arcade testnet constant) name no Arcade endpoint, and `Services::with_options` refuses them with
`Invalid argument: ServicesOptions names no Arcade endpoint: Arcade is the
default mode (#317); set one with ServicesOptions::with_arcade(url, config)`
(`NO_ARCADE_URL`; the reference has no counterpart). The classic ladder
stays behind the deprecated `with_classic_arc` for the CLI's hermetic stub
until it speaks Arcade; given an empty `url` it refuses as Arcade mode does
(#345), with `Invalid argument: ServicesOptions names no classic ARC
endpoint: with_classic_arc(url) was given an empty url; name the TAAL ARC
endpoint, or use ServicesOptions::with_arcade(url, config)`
(`NO_CLASSIC_ARC_URL`, the port's own text: the reference has no classic
knob). Pinned by `arcade_ladder_tests.rs`. Unit tests build
read-side `Services` from `arcade_test_options()` (Arcade at a loopback port
nothing listens on).

## Providers

### WhatsOnChain (providers/whatsonchain.rs)

Primary data provider for most operations:
- **Mainnet:** `https://api.whatsonchain.com/v1/bsv/main`
- **Testnet:** `https://api.whatsonchain.com/v1/bsv/test`
- Optional API key for rate limit bypass (sent as `woc-api-key` and `Authorization`)
- A 429 is `Error::RateLimited` at once, never slept on; the rung is skipped until Retry-After passes
- With no API key, at most three requests a second: each waits for its turn (`RateGate::turn`, 3 s at most, further away `RateLimited` at once); a keyed provider has no pace. Witnesses: `whatsonchain_pace_tests.rs`
- Exchange rate caching
- Chain info for height queries

### ARC (providers/arc.rs)

Transaction broadcast service (mAPI), classic mode only (#317):
- **TAAL Mainnet:** `https://arc.taal.com`
- **TAAL Testnet:** `https://arc-test.taal.com`
- **GorillaPool:** `https://arc.gorillapool.io`
- Native BEEF v1 support with automatic V2-to-V1 conversion
- Callback URLs for proof delivery
- Double-spend detection
- Merkle path retrieval (implements `MerklePathService` via `get_tx_data`)
- One status verdict (`arc_status_verdict`) for the single submit, a batch
  item and an ancestor's status: REJECTED / INVALID / MALFORMED definitive,
  DOUBLE_SPEND_ATTEMPTED a double spend, any ORPHAN word an orphan wait,
  MINED_IN_STALE_BLOCK and an undefined word transient, every other ARC or
  Arcade word accepted; a 2xx never decides by itself
- What a refusal says, by where it stands (`refused_by_http`; the converse,
  that no verdict is a fault, is held over every surface by
  `src/storage/sent_verdict_tests.rs`):

  | The answer | Definitive | A fault (`service_error`) |
  |---|---|---|
  | a 2xx, or a batch's item with a word | a refusing word, whatever is beside it | one that names a transaction the post did not, a double spend of such a one too (the status of each it did is read) |
  | HTTP 422, 460 to 469, 471 to 473; an item's `status` the same | every one but those beside | a text that tells of a timeout, with no refusing word (469: with one too) |
  | the same, of a batch refused whole | the one it names by its `txid` | it names none |
  | any other status | none | every one; 400 is a request ARC could not read |

### Arcade V2 (providers/arcade.rs)

Teranode broadcaster, and (when configured) the wallet's first-party read
path:
- EF-only submit, always-async, per-token SSE stream (see the module docs)
- One judgment of a status word, `arcade_verdict`, for the submit answer,
  the status document and the SSE frame / webhook body alike (arcade@1ae1208
  `models/transaction.go:89-114`, all twelve words, any letter case):
  REJECTED, DOUBLE_SPEND_ATTEMPTED and any ORPHAN word fail; every other
  defined word is accepted as its hint; an undefined word is an invalid
  answer (transient). `REJECTED` is definitive whatever code or text is
  beside it, but where it names a transaction the post did not. With
  no such word a refusal is definitive only as Arcade's own (`states_a_verdict`):
  a 400 whose body gives a code from 460 to 475 and tells of no timeout; every
  other 400, 476 (non-final) too, and every other status is a fault.
  `reorg_unmined` / `reorg_reanchor` (`arcade_reorg_marker`) are
  re-asks, never a status change by themselves. Pinned by
  `tests/vectors/arcade_status_verdicts.json`
- `GET /tx/{txid}` status document: `txStatus` plus, on `MINED` /
  `IMMUTABLE`, `merklePath` (BUMP), `blockHeight` and `blockHash`
  (arcade >= v0.10.1)
- Merkle path retrieval (implements `MerklePathService`): a `MINED` or
  `IMMUTABLE` document serves the proof; anything else is a soft "no proof
  yet" so the collection moves on
- Batch triage (implements `StatusForTxidsService`): one `GET /tx/{txid}` per
  txid, `ARCADE_STATUS_CONCURRENCY` in flight, the proof carried on each
  `mined` detail. A 404 is reported `unknown`; a single failed call is left
  out, never a failed batch; only a batch where every call failed comes back
  as an error
- Reads send the same auth as submits (`X-CallbackToken` plus configured
  headers)

### Bitails (providers/bitails.rs)

Alternative provider:
- **Mainnet:** `https://api.bitails.io/`
- **Testnet:** `https://test-api.bitails.io/`
- TSC merkle proofs
- Multi-transaction broadcast
- Script hash history
- Block header by hash and by height
- Current height endpoint

### BananaBlocks (providers/bananablocks.rs, 0.12.0)

GorillaPool's explorer, the third rung of the read ladders:
- **Mainnet:** `https://bananablocks.com/api/v1`
- **Testnet:** `https://test.bananablocks.com/api/v1`
- Raw tx (`/tx/{txid}/hex`, bound to the txid), output and spend (`/txo/{txid}/{vout}`, bound to the asked script by its hash), TSC proof (`/tx/{txid}/proof`, target the merkle root), tx status (`/tx/{txid}`), an address's unspent list (`/address/{address}/utxos?limit=1000`, paged by `cursor`, leads only: `list_address_unspent`)
- No key; a token bucket per process, a burst of 30 refilled at 0.5/s, so 60 in the opening minute and 30 a minute sustained, under BananaBlocks' 80; a 429 closes the rung for its Retry-After
- Probe notes (shapes, the mempool gap): `docs/providers/bananablocks.md`

### BlockHeaderService (providers/bhs.rs)

Dedicated block header lookup service:
- **Mainnet:** `https://bhs.babbage.systems`
- **Testnet:** `https://bhs-test.babbage.systems`
- Current chain height
- Header by height
- Merkle root validation
- Chain tip header
- Optional Bearer token authentication
- A 429 closes the rung for its Retry-After (1 s when none is sent), as Chaintracks' does (#148)

## Helper Functions (traits.rs)

The hashes are bsv-rs's (`bsv_rs::primitives::{sha256, sha256d}`); the crate keeps no copy.

```rust
pub fn txid_from_raw_tx(raw_tx: &[u8]) -> String;
pub fn validate_txid(raw_tx: &[u8], expected: &str) -> Result<()>;
pub fn validate_script_hash(hash: &str) -> Result<()>;
pub fn convert_script_hash(output: &str, format: Option<GetUtxoStatusOutputFormat>) -> Result<String>;
```

## PostBeefMode (services.rs:30)

Controls broadcast behavior:

```rust
pub enum PostBeefMode {
    UntilSuccess,  // Opt-in: try providers until one succeeds
    PromiseAll,    // Default: post to every provider in parallel
}
```

## Internal Service Traits (services.rs)

The `Services` struct uses internal traits to abstract provider capabilities:

```rust
trait MerklePathService { async fn get_merkle_path(&self, txid: &str) -> Result<GetMerklePathResult>; }
trait RawTxService { async fn get_raw_tx(&self, txid: &str) -> Result<GetRawTxResult>; }
trait PostBeefService { async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<PostBeefResult>; }
trait UtxoStatusService { async fn get_utxo_status(...) -> Result<GetUtxoStatusResult>; }
trait StatusForTxidsService { async fn get_status_for_txids(&self, txids: &[String]) -> Result<GetStatusForTxidsResult>; }
trait ScriptHashHistoryService { async fn get_script_hash_history(&self, hash: &str) -> Result<GetScriptHashHistoryResult>; }
```

These are implemented by the provider types and used via type-erased `Arc<dyn Trait>` in service collections.

**Trait implementations by provider:**

| Trait | WhatsOnChain | ARC | Arcade | Bitails | BananaBlocks |
|-------|:---:|:---:|:---:|:---:|:---:|
| `MerklePathService` | Y | Y | Y | Y | Y |
| `RawTxService` | Y | - | - | Y | Y |
| `PostBeefService` | Y | Y | Y | Y | - |
| `UtxoStatusService` | Y | - | - | Y | Y (outpoint only) |
| `StatusForTxidsService` | Y | - | Y | Y | Y |
| `ScriptHashHistoryService` | Y | - | - | Y | - |

## Error Handling

All methods return `Result<T>` with these error variants:
- `Error::NoServicesAvailable` - No providers configured for operation
- `Error::RateLimited { provider, retry_after_secs }` - A provider's 429 (or its own pace): a fault, never an answer
- `Error::NetworkError` - HTTP request failed
- `Error::ServiceError` - Provider returned error
- `Error::BroadcastFailed` - Transaction broadcast explicitly failed
- `Error::ValidationError` - Invalid txid, script hash, etc.
- `Error::NotFound` - Resource not found (block header, etc.)
- `Error::InvalidArgument` - Invalid input parameter
- `Error::TransactionError` - Transaction parsing/processing error
- `Error::Internal` - Internal error

## What an entry under a txid means

A `PostBeefResult`'s entry (`PostTxResultForTxid`) under a txid is what the
broadcaster said of that txid, and nothing else: every caller reads a take
only from an entry that names the txid with an accepting word
(`internalize_answer::accepting_instances`, `broadcast::classify_for_txid`),
and a txid with no entry has its own status read once. An entry of any
instance that names the txid a double spend stands against every acceptance
of the same post (`broadcast::named_double_spend`, the reference's rule):
the txid's own status is read once and decides. Per provider:

- **Arcade** (`arcade.rs`): `POST /tx` answers with one `txid` and its
  `txStatus`; the entry is written under the txid the answer names (the
  subject's only when the answer names the subject). `POST /txs` answers with
  a summary of the batch (`submitted`, `duplicates`, `total`) and no status
  per transaction: an accepted batch has the summary in its notes, and
  right after it the provider reads each posted member's own status from
  Arcade (`read_members`, `member_entry`: `GET /tx/{txid}`, one read a
  member, no retry, `ARCADE_STATUS_CONCURRENCY` (8) at once, all of them
  ended at `ARCADE_MEMBER_READ_DEADLINE` (5 s), so a caller waits at most
  five seconds after Arcade took the batch; an ancestor the memory holds as
  this Arcade's `accepted` is not read again) and
  writes an entry under that txid from that word by the submit word table
  (`submit_outcome_for_word`): accepting `success`, `REJECTED` /
  `DOUBLE_SPEND_ATTEMPTED` `rejected` (and the result's `status` `error`),
  an orphan word an orphan fault, a word Arcade does not define a fault. A
  member whose read fails or is not answered by the deadline, that Arcade
  does not hold (404), or whose
  document names another txid has NO entry, and the caller reads its status
  once. A BEEF whose every transaction carries a proof submits nothing: the
  result's status is `nothingSent` (`PostBeefResult::sent_nothing`), no
  success and no failure, with no entry, no memory row and no sticky
  provider (note `postBeefAllProven`; the caller's proof road decides).
  A refused `/tx` carried one
  transaction: its refusal, by its code. A refused `/txs` batch does not say
  which transaction it refuses: one entry for the subject, a fault
  (`status: "error"`, `service_error: true`), never its rejection. A 2xx
  answer whose word is fatal or orphan and that names no txid is a fault for
  the subject too.
- **Classic ARC** (`arc.rs`): the submit answers for one txid (the entry is
  under the txid the answer names); the status of every other posted txid is
  read from ARC itself (`GET /v1/tx/{txid}`) and its entry is that read's
  word (a 404, a document naming another txid or a failed read a fault
  entry). A `/v1/txs` item that names
  no txid (or cannot be read) is no entry: never attributed to a posted
  transaction by its position (`ArcBatchPost::unnamed`, read only as a
  missing-parent word about the batch).
- **WhatsOnChain, Bitails**: each transaction of the bundle is broadcast
  alone, so an entry is that transaction's own answer (WhatsOnChain's
  single post answers every HTTP outcome as `Ok`; an `Err` there is a
  fault, its text not read).

Witnesses: `provider_entry_tests.rs` (each real client against a local mock
server, a bundle of an unproven ancestor and its child),
`tests/bundle_provider_tests.rs` (the receive door through `Services` in
Arcade mode) and `tests/batch_member_read_tests.rs` (Arcade's member reads
through the provider and the create door).

## Whether the broadcaster holds it

Every entry also says whether its broadcaster holds the transaction after the
answer: `PostTxResultForTxid::holding` (`Holds`, `DoesNotHold`, `NotKnown`, the
default; #1021). It is the one thing the post record reads
(`storage/sqlx/post_record.rs`), apart from `status`, which decides the
outcome. A provider sets `DoesNotHold` only from its service's own refusal of
the transaction, read from a text that is one (an empty text, a cut one or a
code it does not know says nothing), and leaves what it cannot place
`NotKnown`. The table by
provider: `docs/ARCHITECTURE.md`. The explorers' two readers share
`providers/node_word.rs`, the node's `sendrawtransaction` texts; no answer of
Bitails with `-26` is recorded. The node's "I have it" is read twice: loosely
for `Holds` (`has_it`, the words anywhere), strictly for a take (`takes`, below).
Witnesses: `holding_tests.rs`.

## What a broadcaster answered to a post, and to a question by the id

`post_answer.rs`: facts as typed values, beside the entries, which decide the
outcome and are read as before. A provider that does not say leaves
"not known"; nothing here says what follows from an answer.

`PostBeefResult::answers`, read by `answer_to(txid)`, has one `TxAnswer` for
each transaction the post named and each unproven one of its bundle:

| `PostAnswer` | When |
|---|---|
| `NeverLeft` | the request was never built or no connection was made (`RequestError::NotSent`, set where the error is made, by a `posting_client` alone); the provider gave up ahead of its request (a bundle that does not convert or parse, a rung closed by an earlier 429); every transaction proven; the transaction left out of what was sent (an explorer is sent the named ones alone, Arcade's and ARC's reduced sends leave out what they have seen) |
| `Refused` | the post itself refused and nothing kept: Arcade's 400 to `/tx` (not where its body tells of a timeout or gives a 5xx) and ARC's 422, 460 to 469 and 471 to 473 (not where it tells of a timeout, nor a batch's that does not name the transaction), a refusing word in either's body too, an explorer's node's refusal, a conflict and missing inputs included |
| `Has` | an orphan or a double-spend word, `UNKNOWN`, `MINED_IN_STALE_BLOCK`, a refusing word inside a 2xx, a member of an accepted batch |
| `Took` | every other word the broadcaster defines; an explorer's success, already known included |
| `NotKnown` | everything else: a 5xx, a 429, a timeout, a refused batch, an answer that does not parse or is about another transaction (its word is that one's answer, where the post named it) |

`said` is the answer's word (`StatusWord`), reason text and code, three values,
none made from another, and the competitors it named; read the word first.
`heard` is what a question right after the post answered (a batch member's
status read), and is no answer to the post. Over several tries of one post
(`Tally`), a later one closes nothing an earlier one left open.
`answers.not_called` names the instances after one that ended the post.
`StatusWord::says_a_node_holds_it` and `TakenBy` are two questions: an orphan
word and `ACCEPTED_BY_NETWORK` say that a node holds it, and are no node's take.

`GetStatusForTxidsResult::heard`, read by `answer_by_id(instance, txid)`, keeps
each source's `ByIdAnswer`: `DoesNotHaveIt` (a 404; at WhatsOnChain the entry's
error `unknown` or `not found`), `Says` its word, or `CannotSay`. The services
keep it for a txid their one answer leaves out too. ARC is no status source:
`Arc::ask_by_id`.

`WalletServices::post_instances` lists the instances a post goes to, once each,
by the name their results carry (`ArcadeV2`, `arcTaal`, `arcGorillaPool`,
`Bitails`, `WoC`), with their kind; `None` is "not known" and closes nothing.
The memory's rows and the call history keep the collection's names
(`WhatsOnChain`, `TaalArcBeef`, `GorillaPoolArcBeef`); the memory takes either
and keeps one row a service (`storage::sent::memory_name`). Witnesses:
`post_answer_tests.rs`.

## Whose word a success is

`PostTxResultForTxid::taken_by` (`TakenBy`) says beside a success whose word it
is, and `broadcast_seen` keeps it: `Broadcaster` (the default) `accepted`,
`Node` `seen`, `Block` `mined`. The wallet's own payment is taken on each; a
received one on a node's or a block's alone.

| Provider | A node's | A block's | The broadcaster's receipt |
|---|---|---|---|
| ARC, Arcade (`arc::taken_by_word`) | `SEEN_ON_NETWORK`, `SEEN_MULTIPLE_NODES` | `STUMP_PROCESSING`, `MINED`, `IMMUTABLE` | every other accepted word: `UNKNOWN`, `QUEUED`, `RECEIVED`, `STORED`, `ANNOUNCED_TO_NETWORK`, `REQUESTED_BY_NETWORK`, `SENT_TO_NETWORK`, `ACCEPTED_BY_NETWORK`, `PENDING_RETRY` |
| WhatsOnChain, Bitails | every success, already known included: the answer is their node's | | |
| a status source | `known` | `mined` (recorded `seen`; the proof is what completes) | |

`WalletServices::post_beef_to_a_node`, which the internalize door calls, posts
to every broadcaster at once and answers at the first node's word, the other
posts going on behind it. ARC is asked to wait for `SEEN_ON_NETWORK`. From the
first receipt of the bytes on, the status sources are read beside the posts
still out, and five seconds after it (`NODE_WORD_WAIT`, one limit over the
posts and every read) the post is over with what is known. While no
broadcaster has the bytes each post has its own time. The default is
`post_beef`. Witnesses:
`tests/taken_by_tests.rs`, `tests/node_word_post_tests.rs`.

## The already-known answers

A broadcaster's own answer that it already holds the transaction (in its
node's mempool, known to it, or mined) is a take: an accepting entry under
the txid. A status source's word is not a take. A double-spend word, a
conflict and a script or policy failure stay refusals.

| Provider | The answer for a transaction it already holds | Classed |
|----------|-----------------------------------------------|---------|
| Arcade | `POST /tx` 2xx with the current word (`SEEN_ON_NETWORK`, `MINED`, ...); `POST /txs` 202 counts it in `duplicates` | `/tx`: a take under the named txid; `/txs`: the member's own status read (above) |
| Classic ARC | `POST /v1/tx` 200 with the current word | a take |
| WhatsOnChain | non-2xx, body `unexpected response code 500: Transaction already in the mempool`; `Transaction already in block chain`. The text whole (`node_word::takes`): a longer one that contains it is a fault that `Holds`. The node's `257: txn-already-known` is a fault, as at the reference | a take (`data` `already-in-mempool` or `already-known`), read after `mempool-conflict` (double spend) and `Missing inputs` (orphan) |
| Bitails | 201 with `[{"error":{"code":-27,"message":"already-in-mempool"}}]`, the code a JSON number or a string; or `-26` or `-25` with the node's word that it has it (`node_word::takes`: its own text whole, or its code 257 with a reason, `257: txn-already-known`), whichever code carries it (#1020) | a take (`data` `already-in-mempool`); any other `-25` a double spend or an orphan by its message, any other `-26` a fault |

Witnesses: `already_known_tests.rs`.

## Call History Tracking

Each `ServiceCollection` tracks:
- Recent calls (up to 32) with timing and outcomes
- Total counts (success/failure/error) since creation
- Reset interval counts for monitoring windows
- Provider-specific statistics
- Adaptive timeout EMA for response times

Constants:
- `MAX_CALL_HISTORY = 32` - Maximum recent calls per provider
- `MAX_RESET_COUNTS = 32` - Maximum reset intervals to keep

Use `get_services_call_history(reset)` to retrieve and optionally reset counters.

## Tests

- `services.rs`: 5 unit tests (creation, options, fiat rates, currency parsing)
- `collection.rs`: 11 unit tests (basic operations, remove, move_to_last, call history, adaptive timeouts, EMA convergence)
- `mock.rs`: 15 integration tests (failover, double-spend, sequences, error categorization, call tracking)
- Bench seam: `benchmark_support::local_explorer_services` builds the real ladders (`Services::with_explorers`) with every explorer at a fixture URL; it and the `with_base_url` constructors it uses outside tests compile only under the non-default `bench-support` feature.

## The ladder replay (#53, #194, #292)

`ladder_fixtures_replay` (`tests/fixtures/ladders.rs`, a lib test included by `ladder_fixtures_tests.rs`; `cargo test --lib ladder_fixtures`) replays each scene under `tests/fixtures/data/ladders/` against local mocks, the explorers' clients giving up after 2 s (`CLIENT_TIMEOUT_SECS`), and compares each call's result and each provider's requests to the fixture's `expected`.

- **What a mismatch prints** (`tests/fixtures/ladder_stall.rs`): the fixture's `about`; a runner-stall line when it is one (below); a request body difference; the ladder's call history, one rung a line in the order asked, `call <n>: <Provider> (<collection>, <ms> ms) answered | fault <CODE>: <message> | failed: <result>` (`RATE_LIMITED` for a 429 or a closed rung); the requests per provider (`BananaBlocks 1 (1 unscripted), Bitails 2, WhatsOnChain 1`); then both sides as JSON. The history is every call the `Services`' collections recorded, so the header ladders print `none recorded`. For the status ladder, a result's `error` is the ladder's `last_error`, the last rung's fault only (other ladders, `get_raw_tx` among them, name every rung's fault in `error`): read the history for each rung's fault.
- **What a stall means**: a line opening `RUNNER STALL, not a ladder verdict` says a rung's call faulted at or past 1900 ms (the client's 2000 ms deadline less `LATE_SLACK_MS`, with no upper bound: a 3.0 s fault counts) where the fixture scripts no late answer (`delay_ms`), whatever the ladder did after (a later request no route scripts is named when there is one; #194 widened it after runs 40515505707 and 40522857063 faulted one rung at 2.2 to 3.0 s with nothing unscripted after, on hosted runners where ordinary answers took 1.2 to 1.5 s; an ordinary answer costs at most 138 ms where it was measured, 19 ms under `cargo llvm-cov`). A scene that differs and reads a stall is replayed on the same servers (`stall::replay_scene`) as many extra times as `LADDER_FIXTURES_STALL_REPLAYS` allows (`stall::stall_replays`: one when unset, so the local run is unchanged; CI sets two on the steps that run the ladders, #513) and judged on the replay that reads no stall; each stall and its stalled attempt's history are written to stderr past the test harness's capture (`stall::name_the_retry`), so a passing run names it in its log. A stall past the last replay fails the scene with `RUNNER STALL, not a ladder verdict` at the head of the message: re-run before reading the ladder or blessing the fixture. A fixture that scripts the late answer (`timeout_moves_on`) is a verdict, never a stall, never retried. `ladder_fixtures_a_fault_at_the_deadline_is_replayed_once_more` holds one Bitails answer 2050 ms against the 2000 ms deadline in two recorded scenes and asserts each agrees on the retry and names the stall.
- **The deadline and the held clock**: the client deadline is reqwest's own timer, set from `timeout_secs` in the providers' constructors; `Clock::held` (`providers/pace.rs`) drives only the rate gates, and a paused tokio clock would fire every client timeout while a mock answers. So the late-second-answer scene (`ladder_fixtures_a_late_second_answer_reads_as_a_runner_stall`: run 40310320187, WhatsOnChain 429 then Bitails 200, Bitails's second answer 2100 ms late) holds the answer back on the mock's side; past the deadline by 100 ms, the client times out on every runner.
- **Delayed answers and mockito's lock** (`tests/fixtures/ladder_lock.rs`, #292): a mockito 1.7.2 server answers on its own thread holding its state's write lock, and a `delay_ms` answer sleeps inside that lock; the fixtures' 3000 ms answers outlive the 2000 ms deadline by a second. `Server::reset`, mock creation and the server's drop take the same lock, so the replay runs them under `spawn_blocking` (`lock::script` around `script_blocking`, and `Servers`'s drop): a scene after a sleeping answer waits out its remainder on a blocking thread, never on a runtime worker, so the other scenes' timers and I/O keep running. The worker pool is `tests/fixtures/ladder_pool.rs` (`replay_queue`, `WORKERS` = 8 on 4 threads). `ladder_fixtures_server_locks_and_disposals_stay_off_runtime_workers` replays the late-second-answer scene in its sorted place among every fixture on the default workers and alone on one. A task-local marker follows each replay worker while it is polled, and `LockWitness` counts reset/mock-creation and server-disposal batches at their synchronous entry. The pool awaits disposal of each whole `Servers` instance on a blocking thread. At `Drop` entry the witness records its thread ID and worker marker, before any lock work can move threads. The witness travels into `spawn_blocking`, the worker marker does not: both replays assert that every created instance entered disposal off runtime workers, every script and disposal registered its lock batch, and no lock batch ran on a runtime worker. Automatic cleanup outside the pool still offloads lock release. A new lock call outside `script_blocking` must register with `record_server_locks` at its synchronous entry to be witnessed. Bitails's fault timings are printed as diagnostics, with no wall-clock comparison (#410): run 40671013907 measured 2587 against 2001 ms from runner load alone. A registered synchronous lock call still fails even if its wait is too short to affect those readings.
- **A body cut short, in a fixed order** (`tests/fixtures/ladder_cut.rs`, #479): mockito hands a chunked body to hyper over a one-slot channel and hyper's h1 dispatcher returns a body fault before flushing, so a bare `cut` raced the flush and, when the fault won, the client read "error sending request" for "error decoding response body" (one red in a loaded `--lib` run). `cut_short` sends padding past hyper's write-buffer bounds after the body, so the head and body are flushed before the fault is polled: the order is the fixture's, not the clock's. `ladder_fixtures_a_cut_answer_always_reaches_the_client_as_a_body_cut_short` counts a thousand cuts, each a head then a body fault.
- **Arcade mode** (`tests/fixtures/ladder_arcade.rs`, #367): the scenes above replay classic mode (`arcade::classic_options`), which builds no Arcade rung. `ladder_fixtures_replay_in_arcade_mode` replays the scenes under `tests/fixtures/data/ladders_arcade/` (`get_status_for_txids` and `get_merkle_path`, the two read ladders Arcade is a rung of) on the same servers, pool, stall reading and comparison; a scene that names `ArcadeV2` gets `ServicesOptions::with_arcade` at that provider's local server, its client giving up at the same 2 s (`arcade::options`). `ArcadeV2` answers Arcade's `GET /tx/{txid}` status documents (`txStatus`; on `MINED`, `blockHash`, `blockHeight`, `merklePath`). `ARCADE_LADDERS` is each ladder's order (`ArcadeV2`, then the classic order, as `arcade_mode_keeps_the_read_ladders` pins on the collections), and the replay checks each call's rungs in the call history against it, Arcade asked ahead of every explorer.

## Related Documentation

- [../CLAUDE.md](../CLAUDE.md) - Parent module overview
- [providers/CLAUDE.md](./providers/CLAUDE.md) - Provider implementation details

## Broadcast Acceptance Memory (broadcast_memory.rs, 0.3.56)

`BroadcastMemory` (persisted by `StorageSqlx`, `InMemoryBroadcastMemory` for tests) remembers per
postBeef provider which txids it was handed / accepted / saw / mined. `Services::post_beef` consults it
when one is attached (`WalletServices::set_broadcast_memory`; the `Wallet`, the `Monitor` and
`StorageSqlx::set_services` attach the storage's memory automatically):

- Classic ARC (`arc.rs`, `reduced_send_plan`): every unproven ancestor seen -> subject alone as EF
  (`/v1/tx`); some seen -> JSON EF batch of the unseen ancestors + subject (`/v1/txs`); none seen
  -> full BEEF, exactly as before. A reduced send refused for what reads as a missing parent
  (`missing_parent_hint`, orphan verdict, rejected ancestor, unsupported batch endpoint) is retried
  ONCE with the full BEEF. `469` bodies saying the verification timed out are transient.
- Arcade (`arcade.rs`, `beef_to_ef_batch_skipping`): seen unproven txs stay out of the EF batch
  (the subject is always sent); a missing-parent refusal / `REJECTED` retries once with the full batch.
- On success the accepting provider becomes the sticky provider
  (`broadcast_prefs.last_accepted_provider`) and its delivery is recorded per transaction
  (`remember_acceptance`, `accepted_and_handed`): `accepted`, or the word
  its `taken_by` gives (`seen`, `mined`), for a txid only from an accepting entry
  of the answer that names it, `handed` (`BROADCAST_STATUS_HANDED`) for every other transaction of
  the delivery (the delivery's own list, else the requested txids). `accepted` is a word about that
  transaction. `handed` records that the bytes went to that provider and nothing more: it is not a
  rung of the ladder (`BroadcastStatus::parse` answers `None`), it is written only where the pair
  has no row (a `handed` row refreshes), every ladder word replaces it, and it is neither a take
  nor network evidence, so the seen set (`seen_set_from_records`: `seen` and `mined` alone, as
  before) leaves no bytes out on it, as it leaves none out on `accepted`. Arcade's accepted `/txs`
  batch names no transaction, so a member is `accepted` only from its own
  status read's accepting entry and `handed` otherwise; a classic ARC package records the subject
  its answer names `accepted` and the package's other transactions `handed`. Witnesses:
  `tests/memory_word_tests.rs`, `tests/broadcast_memory_tests.rs`. SSE/webhook seen reports record `seen` for
  the reporting plane; proofs record `mined` for `network` (counts for every provider).
- A double-spend word of a status read, or pushed by an event stream
  (`MonitorStorage::hear_pushed_word`), is `doubleSpend` in the memory, neither `rejected` nor a
  take: the broadcaster keeps both transactions, and the ancestor goes back into the package
  beside it. A `REJECTED` is `rejected`, with code 466 too. The answer to a post writes no
  negative word here: it is on the post record (`storage/sqlx/post_record.rs`), and a pushed
  double spend is there too.
- A provider's row is its latest word, and only what a send may leave out goes by it. A word that
  says it has the transaction (`BroadcastStatus::says_it_is_held`) is not lost when a refusal, a
  double spend or an "unknown" takes its place: `StorageSqlx` keeps it beside the row under
  `kept:<provider>`, which no record of this trait shows, and what holds a payment reads it.
- No memory attached = full package, static order: nothing changes for existing callers.
