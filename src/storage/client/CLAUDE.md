# Storage Client

> Remote wallet storage via JSON-RPC over HTTPS with BRC-31/BRC-104 authentication.

## Overview

This module provides `StorageClient`, a remote storage implementation that communicates with
BSV wallet storage servers (e.g., `storage.babbage.systems`) using JSON-RPC 2.0 over HTTPS.
It implements the full `WalletStorageProvider` + `MonitorStorage` trait hierarchy, enabling
wallets to persist state to remote infrastructure with BRC-104 mutual authentication via `Peer`.

The client is the recommended approach for production wallet applications that need reliable,
persistent storage without managing local databases.

## Wire contract

The storage wire follows the reference's `StorageServer` field names at the pin
recorded in [the storage-wire audit](../../../docs/STORAGE-WIRE.md). Add every
new RPC method or field to that table with its request witness under
`tests/fixtures/data/storage-wire/`; `tests/storage_wire.rs` captures the real
client's JSON against loopback mockito. Review fixture diffs, including any
change brought by a bsv-rs pin. Local storage fixtures are a separate format.

`wire.rs` adapts toolbox-owned entity and filter names only at the RPC boundary
and accepts reference result aliases. `ValidCreateActionArgs` explicitly sends
`inputBEEF`. Embedded bsv-rs types retain their own serialization, but for what
`wire.rs` rewrites (#318); the audit marks their #105 changes and the remaining
decisions that need the owner.

`wire.rs` also holds the server's side: a host over a store of this crate reads
`createAction` with `read_create_action_args` and `listOutputs` with
`read_list_outputs_args`, which take the reference's shape alone and refuse an
earlier client's, or a flag that contradicts the arguments, by the field's name;
and each find call with its own `read_find_*_args`, which lift `partial` and refuse,
by its name, a filter the store does not find by (#999). A filter added to a find
call goes in `filters_in_partial` or in its reader's list, and in
`tests/find_over_the_client_tests.rs`.
`list_outputs` fails with `StorageError` where the answer lacks what `include` asked for.
A txid that is not there yet (empty, null or absent, of an unsigned action) is read as
this crate's store answers it, in one place, `txid_not_there` (#1004): 64 zeros in
`listActions`, empty in an output's row. A transaction's row is read as it came: an
empty txid stays an empty text, since a sync chunk's rows are written to a store.

## Files

| File | Lines | Purpose |
|------|-------|---------|
| `mod.rs` | 77 | Module exports and usage documentation |
| `auth.rs` | 969 | BRC-31 authentication: nonce creation, request signing, response verification |
| `json_rpc.rs` | 520 | JSON-RPC 2.0 protocol types (`JsonRpcRequest`, `JsonRpcResponse`, `JsonRpcError`) and the server's WalletError reader (#436) |
| `storage_client.rs` | 2713 | `StorageClient` implementation of `WalletStorageProvider` + `MonitorStorage` |
| `wire.rs` | 619 | Request shapes, reference result aliases, and a server's reading of a request |
| `wire_tests.rs` | 885 | Reference responses and outgoing-name regressions |
| `brc104_bounds_tests.rs` | 161 | beta.3's BRC-104 response bounds through the authenticated client (#423) |
| `volunteered_certificate_tests.rs` | 178 | A certificateResponse volunteered to the policyless client, refused in bsv-rs's words (#488) |
| `refusal_class_tests.rs` | 352 | A server refusal per class through loopback mockito, and through a `Wallet` (#436) |

## Key Exports

### Types

| Type | Description |
|------|-------------|
| `StorageClient<W>` | Main client, generic over wallet type `W: WalletInterface` |
| `ValidCreateActionArgs` | Validated CreateAction args with internal state flags (see below) |
| `JsonRpcRequest` | JSON-RPC 2.0 request structure with `new()` constructor |
| `JsonRpcResponse` | JSON-RPC 2.0 response with `into_result()` and `is_success()` methods |
| `JsonRpcError` | JSON-RPC error with code, message, optional data, and factory methods |
| `json_rpc::WalletError` | The server's WalletError read from the JSON-RPC `error` object (crate-private; `name`, `message`, the class's members) |
| `UpdateProvenTxReqWithNewProvenTxArgs` | Arguments for updating proven tx requests |
| `UpdateProvenTxReqWithNewProvenTxResult` | Result containing `txs_updated`, `reqs_updated`, `proven_tx_id` |
| `AuthHeaders` | Authentication headers for a BRC-31 request |
| `ResponseAuthHeaders` | Parsed auth headers from server response |
| `AuthVerificationResult` | Result of verifying server response authentication |

### ValidCreateActionArgs

The `ValidCreateActionArgs` struct wraps SDK's `CreateActionArgs` and adds internal state flags
required by the storage server. This mirrors TypeScript's `ValidCreateActionArgs` class.

**Important**: The server expects these flags to be present. Without them, it returns "internal error".

| Field | Type | Description |
|-------|------|-------------|
| `is_new_tx` | `bool` | Inputs or outputs are named, or `is_remix_change` |
| `is_no_send` | `bool` | `options.noSend` (default false) |
| `is_delayed` | `bool` | `options.acceptDelayedBroadcast` (default false, this crate's own) |
| `is_send_with` | `bool` | `options.sendWith` has items |
| `is_remix_change` | `bool` | No inputs, no outputs and no `sendWith` |
| `is_sign_action` | `bool` | A new transaction a `signAction` completes: `signAndProcess` false, or an input with no unlocking script |
| `include_all_source_transactions` | `bool` | True to include all ancestor transactions in BEEF |

The conversion also fills every default the reference's `validateCreateActionArgs`
fills, but one: an absent `acceptDelayedBroadcast` goes as false, with `isDelayed`
false, since a wallet of this crate posts at once there and its `processAction`
says the same. It differs from the reference (docs/STORAGE-WIRE.md).

**Usage**: The `create_action` method automatically converts `CreateActionArgs` to `ValidCreateActionArgs`:

```rust
// This happens automatically inside StorageClient::create_action
let valid_args = ValidCreateActionArgs::from(args);

// Or with custom flag overrides:
let valid_args = ValidCreateActionArgs::with_flags(args, is_new_tx, is_no_send, is_delayed, is_send_with);
```

### Constants

| Constant | Value | Description |
|----------|-------|-------------|
| `MAINNET_URL` | `https://storage.babbage.systems` | Production storage endpoint |
| `TESTNET_URL` | `https://staging-storage.babbage.systems` | Testnet storage endpoint |
| `JSON_RPC_VERSION` | `"2.0"` | JSON-RPC protocol version (in `json_rpc` module) |
| `AUTH_VERSION` | `"0.1"` | BRC-31 authentication protocol version |
| `AUTH_PROTOCOL_ID` | `"storage auth"` | Protocol ID for BRC-31 request signatures |
| `NONCE_PROTOCOL_ID` | `"storage nonce"` | Protocol ID for nonce HMAC computation |

### JSON-RPC Error Codes

Standard codes in `json_rpc::error_codes`:

| Constant | Value | Meaning |
|----------|-------|---------|
| `PARSE_ERROR` | -32700 | Invalid JSON |
| `INVALID_REQUEST` | -32600 | Not a valid Request object |
| `METHOD_NOT_FOUND` | -32601 | Method does not exist |
| `INVALID_PARAMS` | -32602 | Invalid method parameters |
| `INTERNAL_ERROR` | -32603 | Internal JSON-RPC error |
| `SERVER_ERROR_START` | -32000 | Server error range start |
| `SERVER_ERROR_END` | -32099 | Server error range end |

Wallet-specific codes in `json_rpc::wallet_error_codes`:

| Constant | Value |
|----------|-------|
| `INVALID_OPERATION` | `ERR_INVALID_OPERATION` |
| `BAD_REQUEST` | `ERR_BAD_REQUEST` |
| `UNAUTHORIZED` | `ERR_UNAUTHORIZED` |
| `NOT_FOUND` | `ERR_NOT_FOUND` |
| `INTERNAL` | `ERR_INTERNAL` |
| `INSUFFICIENT_FUNDS` | `ERR_INSUFFICIENT_FUNDS` |
| `INVALID_TX` | `ERR_INVALID_TX` |

### JsonRpcError Factory Methods

`JsonRpcError` provides convenient constructors:

| Method | Creates |
|--------|---------|
| `new(code, message)` | Basic error |
| `with_data(code, message, data)` | Error with additional JSON data |
| `parse_error(details)` | Parse error (-32700) |
| `invalid_request(details)` | Invalid request error (-32600) |
| `method_not_found(method)` | Method not found error (-32601) |
| `invalid_params(details)` | Invalid params error (-32602) |
| `internal_error(details)` | Internal error (-32603) |
| `is_server_error()` | Returns true if code is in server error range |

### Server refusals (#436)

The reference's server answers a thrown `WalletError` with
`WalletError.unknownToJson`'s object as the JSON-RPC `error` itself
(`{ isError, name, message, ...the class's members }`, `StorageServer.ts:857-867`
at ts-stack edf6e03; every fault masked to `WERR_INTERNAL`, `:122-127`), and its
client rebuilds the class by `name` (`StorageClient.ts:178-181`,
`WalletErrorFromJson.ts`). `parse_rpc_response` does the same through
`json_rpc::WalletError::from_rpc_error` and `into_error`, with the reference's
bounds: at most 64 members, the name at most 128 in `[A-Za-z0-9._:-]+` (a string
`code` stands for a missing `name`), the message at most 4096 UTF-16 units with
no control character but tab, line feed and carriage return. The reference's
object has no numeric `code` (`WalletError.ts:145-149`): `JsonRpcError.code`
reads absent, a string or anything but an `i32` as `-32000`, so the object
parses and the string `code` reaches the mapper.

A refusal of a spend (any method) or of the signed transaction (`processAction`
alone) is read first, from its own sentence in the message, whatever the name,
code or prefix (`error::from_wire`, #980; `WERR_REVIEW_ACTIONS` excepted):
`Error::SpendRefused`, a budget's decline apart from a verdict
(`why.is_decline()`), and `Error::TransactionRefused`, the one store refusal
that ends an action. A sentence changed in the store is changed there too
(`a_client_reads_each_transaction_refusal_back`). Everything else:

| Server `name` | Toolbox error | At the boundary |
|---------------|---------------|-----------------|
| `WERR_BAD_REQUEST`, `WERR_INVALID_PARAMETER`, `WERR_INVALID_OPERATION`, `WERR_INSUFFICIENT_FUNDS`, `WERR_MISSING_PARAMETER`, `WERR_UNAUTHORIZED`, `WERR_NOT_ACTIVE`, `WERR_NOT_IMPLEMENTED`, `WERR_NETWORK_CHAIN`, `WERR_INVALID_PUBLIC_KEY`, `WERR_BROADCAST_UNAVAILABLE`, `WERR_ACTION_BATCH_STATE`, `WERR_UTXO_REVIEW_INCONCLUSIVE` | `SdkError(WalletRefusal { class, message })`, the class `WalletRefusalClass::from_name` reads, the server's message byte for byte | the same refusal |
| `WERR_REVIEW_ACTIONS` with the reference's results (`reviewActionsEnvelope`) | `ReviewActions` with its results and the server's message | `WalletReviewActions` |
| `WERR_INTERNAL`, any other name, a malformed error, a plain JSON-RPC error | `StorageError("RPC error <code>: <message>")` (the code `-32000` when the error has no numeric one) | `WalletError` |

## Architecture

### StorageClient Structure

```
StorageClient<W: WalletInterface>
├── endpoint_url: String              # Server URL
├── peer: Arc<Peer<W, SimplifiedFetchTransport>>  # SDK transport in production; guarded wrapper under test and bench-support (#263)
├── wallet: W                          # Wallet for auth and signing
├── http_client: http_client::Client  # shared transport: reqwest in production, loopback-only under test and bench-support (#248)
├── next_id: AtomicU64                # Request ID counter
├── settings: Arc<RwLock<...>>        # Cached TableSettings
├── use_auth: bool                     # Enable/disable BRC-104 auth
└── server_identity_key: Arc<RwLock<..>> # Cached server identity key
```

### Trait Implementation Hierarchy

`StorageClient` implements the full trait hierarchy from `crate::storage::traits`:

```
WalletStorageReader     ← find_certificates, find_outputs, list_actions, etc.
        ↑
WalletStorageWriter     ← make_available, create_action, process_action, begin/commit/rollback_transaction, etc.
        ↑
WalletStorageSync       ← get_sync_chunk, process_sync_chunk, set_active
        ↑
WalletStorageProvider   ← Full provider interface

MonitorStorage          ← synchronize_transaction_statuses, send_waiting, task locking, etc.
```

### JSON-RPC Methods Called

The client calls these remote methods via `rpc_call()`:

| Method | Trait | Description |
|--------|-------|-------------|
| `makeAvailable` | Writer | Initialize connection, get settings |
| `migrate` | Writer | Run database migrations |
| `destroy` | Writer | Delete all user data |
| `findOrInsertUser` | Writer | Find/create user by identity key |
| `findCertificatesAuth` | Reader | Query certificates, each with the `fields` the answer carries where `include_fields` is true; where it is not, that key is dropped unread |
| `findOutputBaskets` | Reader | Query output baskets |
| `findOutputsAuth` | Reader | Query transaction outputs |
| `findProvenTxReqs` | Reader | Query proven tx requests |
| `listActions` | Reader | List user transactions |
| `listCertificates` | Reader | List user certificates |
| `listOutputs` | Reader | List user outputs |
| `abortAction` | Writer | Cancel in-progress action |
| `createAction` | Writer | Start new transaction |
| `processAction` | Writer | Process signed transaction |
| `internalizeAction` | Writer | Import external transaction |
| `insertCertificateAuth` | Writer | Add certificate |
| `insertCertificateFieldAuth` | Writer | Add certificate field |
| `relinquishCertificate` | Writer | Release certificate |
| `relinquishOutput` | Writer | Release output |
| `updateTransactionStatusAfterBroadcast` | Writer | A broadcaster took the wallet's own post; sent for a take alone (#1015) |
| `reviewStatus` | Writer | Review aged transaction statuses |
| `purgeData` | Writer | Purge old/completed data |
| `beginStorageTransaction` | Writer | Begin a storage transaction, returns `TrxToken` |
| `commitStorageTransaction` | Writer | Commit a storage transaction |
| `rollbackStorageTransaction` | Writer | Rollback a storage transaction |
| `findOrInsertSyncStateAuth` | Sync | Find/create sync state |
| `setActive` | Sync | Set active storage |
| `getSyncChunk` | Sync | Get sync data chunk |
| `processSyncChunk` | Sync | Apply sync data chunk |
| `synchronizeTransactionStatuses` | Monitor | Synchronize tx statuses across storages |
| `sendWaitingTransactions` | Monitor | Send transactions waiting to be broadcast |
| `abortAbandoned` | Monitor | Abort transactions abandoned beyond timeout |
| `unFail` | Monitor | Reset failed transactions for retry |
| `monitorReviewStatus` | Monitor | Review transaction statuses (monitor variant) |
| `monitorPurgeData` | Monitor | Purge old data (monitor variant) |
| `tryAcquireTaskLock` | Monitor | Acquire distributed task lock (multi-instance) |
| `releaseTaskLock` | Monitor | Release distributed task lock |
| `updateProvenTxReqWithNewProvenTx` | Helper | Update proven tx request |

### StorageClient Helper Methods

Beyond trait implementations, `StorageClient` provides these convenience methods:

| Method | Description |
|--------|-------------|
| `new(wallet, endpoint_url)` | Create client with BRC-104 auth via Peer |
| `new_unauthenticated(wallet, url)` | Create client without auth (testing) |
| `mainnet(wallet)` | Create client for mainnet |
| `testnet(wallet)` | Create client for testnet |
| `endpoint_url()` | Get the server URL |
| `peer()` | Get reference to BRC-104 Peer |
| `wallet()` | Get reference to wallet |
| `get_identity_key()` | Get wallet's identity key (hex) |
| `get_settings_async()` | Get cached settings or fetch if needed |
| `is_available_async()` | Check if make_available() has succeeded |
| `create_auth_id()` | Create AuthId for current wallet |
| `create_auth_id_with_user(user_id)` | Create AuthId with user ID |
| `get_storage_info(user_id, is_active)` | Build WalletStorageInfo for this client |
| `set_server_identity_key(key)` | Set server's identity key for signing |
| `get_server_identity_key()` | Get cached server identity key |
| `update_proven_tx_req_with_new_proven_tx(args)` | Update proven tx request with proof |

## Usage

### Basic Connection

```rust
use bsv_wallet_toolbox::storage::client::StorageClient;
use bsv_sdk::wallet::ProtoWallet;
use bsv_sdk::primitives::PrivateKey;

// Create wallet for authentication
let private_key = PrivateKey::from_wif("...")?;
let wallet = ProtoWallet::new(Some(private_key));

// Connect to mainnet storage
let client = StorageClient::mainnet(wallet);

// Or use testnet
// let client = StorageClient::testnet(wallet);

// Or specify custom endpoint
// let client = StorageClient::new(wallet, "https://custom.storage.example");

// Initialize connection
let settings = client.make_available().await?;
println!("Connected to: {} (chain: {})", settings.storage_name, settings.chain);
```

### User Authentication Flow

```rust
// Get wallet's identity key
let identity_key = client.get_identity_key().await?;

// Find or create user
let (user, is_new) = client.find_or_insert_user(&identity_key).await?;
if is_new {
    println!("Created new user: {}", user.user_id);
}

// Create authenticated ID for subsequent operations
let auth = client.create_auth_id_with_user(user.user_id).await?;
```

### Unauthenticated Mode (Testing)

```rust
// For testing without BRC-104 authentication
let client = StorageClient::new_unauthenticated(wallet, "http://localhost:8080");
```

## Error Handling

The client converts JSON-RPC errors to `crate::error::Error`:

```rust
match client.make_available().await {
    Ok(settings) => { /* success */ }
    Err(Error::SdkError(e)) if e.transport_fault().is_some() => {
        // The peer's transport fault, bsv-rs's class kept (bsv-rs #87):
        // NEVER_SENT, MAY_HAVE_BEEN_RECEIVED, or RATE_LIMITED with its wait
    }
    Err(Error::NetworkError(msg)) => {
        // Any other send failure, or the response wait timed out
        eprintln!("Network error: {}", msg);
    }
    Err(Error::SdkError(bsv_rs::Error::WalletRefusal { class, message })) => {
        // A server refusal with its class (#436)
    }
    Err(Error::StorageError(msg)) => {
        // Any other JSON-RPC error from the server
        eprintln!("Storage error: {}", msg);
    }
    Err(Error::AuthenticationRequired) => {
        // Failed to get identity key
    }
    Err(Error::InvalidOperation(msg)) => {
        // E.g., calling get_services() on remote client
    }
    Err(e) => { /* other errors */ }
}
```

bsv-rs beta.3's BRC-104 response bounds (#416; the payloads are in
`src/wallet/CLAUDE.md`'s issuance table) refuse inside the `NetworkError`
arm as `Network error: Failed to send request: authentication error: <payload>`,
`WalletError` through the boundary. `brc104_bounds_tests.rs` drives each
through the client (#423): the handshake body cap on a client with no
session, the rest on a seeded session's general message, with the
issuance door's cases past each bound (a 2,050-character signature, a
33-byte request id). An answer typed
`certificateRequest` without a requested-certificates header is refused by
the Peer at its nonce, `certificateRequest.nonce must be canonical base64.`
(bsv-rs #445; at beta.3 `requestedCertificates must be an object.`). The
client's Peer carries no certificate policy, so a certificateResponse a
server volunteers on its session is refused before any listener,
`Certificates do not match a locally requested set for this session.`
(bsv-rs #445, `Peer.ts:1229-1241`; at beta.3 the certificate was validated
and the handshake waited out): `volunteered_certificate_tests.rs`. The signed-header
count bound is not reached over the client's HTTP/1 transport: hyper's
100-header limit answers before it, as the `MAY_HAVE_BEEN_RECEIVED` transport
fault above.

## BRC-104 Peer-Based Authentication

### Overview

When `use_auth` is enabled (the default), all requests are sent through a `Peer<W, SimplifiedFetchTransport>`
which handles BRC-104 mutual authentication automatically. This replaces the older direct
HTTP + BRC-31 header approach with proper session management.

Under `cfg(test)` or `feature = "bench-support"`, the Peer instead holds a
wrapper around the SDK's `SimplifiedFetchTransport`. Every `Transport::send`
checks the configured base URL with the shared #182 `check_url` before
delegating to the SDK, including sends through the public `peer()` accessor.
Non-loopback destinations return the existing rule 28 refusal. Construction
stays infallible and `use_auth` remains enabled by default. Production keeps
the SDK transport and the existing public types. The wrapper lives in
`src/services/providers/http_client.rs` (`SimplifiedFetchTransport`, through a
`use` here), shared with certificate issuance's BRC-104 client (#315); its
URL check builds under `any(test, feature = "bench-support")`, not only with
`remote`.

Since the bsv-rs 0.9.0-beta.2 pin the wrapper hands the SDK the policy's
reqwest client through `SimplifiedFetchTransport::with_client` (bsv-rs #320):
no proxy, `localhost` pinned, no redirect followed; the SDK refuses a redirect
status before its body (`redirect refused: <status>`), in production too.
The Peer's originator, and the one its wallet calls carry, is
`Some("bsv-wallet-toolbox")`. The HTTP wallet substrates' originator rule
(bsv-rs #323) does not reach this client: it constructs neither substrate.
The shared isolation witnesses cover both ordinary authenticated calls and
the `peer()` accessor, and a mockito handshake proves delegation to the SDK.
They run as unit tests with `remote` and as integration tests with
`sqlite,remote,bench-support`.

### Authenticated Request Flow

1. `rpc_call<T>()` increments request ID atomically
2. Creates `JsonRpcRequest` with method and params, serializes to JSON
3. Wraps in `HttpRequest` with 32 random bytes as request nonce
4. Converts to payload via `http_request.to_payload()`
5. Registers a `oneshot` channel listener via `peer.listen_for_general_messages()`
6. Sends payload via `peer.to_peer()` with 30s timeout and server identity key
7. Listener matches response by comparing the leading 32 bytes (request nonce); the
   Peer has verified the answer's nonce, session and signature (bsv-rs #353) and
   an unsigned answer is refused by the transport in the reference's words
   (bsv-rs #354), so the matched sender becomes the cached server identity key,
   as `AuthFetch.ts:441-445` records it
8. Parses `HttpResponse` from payload, checks HTTP status
9. Deserializes `JsonRpcResponse`, validates response ID matches
10. Returns deserialized result `T`, or the server's refusal with its class (see Server refusals), else `Error::StorageError`

### Unauthenticated Fallback

When `use_auth` is false, `rpc_call_unauthenticated()` sends plain HTTP POST via the shared transport `services::providers::http_client::Client` (reqwest in production; loopback-only under test and `bench-support`, #248)
without any BRC-104 headers. Used for testing. Its client has a 10 s connect time and reads at most `STORAGE_ANSWER_MAX_BYTES` (16 MiB, the authenticated door's application bound in bsv-rs's transport); each call has the client's total time (`set_timeout`, 30 s by default), so a server that never answers returns `NetworkError` within it, and an answer past the bound is `Network error: the answer passed this door's bound of 16777216 bytes; the read stopped there`. The authenticated door keeps bsv-rs's own bounds (30 s, 10 s connect, 16 MiB application and 1 MiB handshake answers).

A storage answer is JSON, in which a transaction's bytes (`rawTx`) and an input BEEF (`inputBEEF`) travel as arrays of numbers, about three and a half bytes of JSON a byte. So a sync chunk is bounded by the answer's JSON, not by `max_rough_size` (100,000, the manager's ask): a chunk holding one item of about 4.5 MiB of raw bytes passes the 16 MiB bound. The caller of the sync (`sync_from_reader`, `sync_to_writer`, `update_backups`) then sees that call's `Network error: the answer passed this door's bound of 16777216 bytes; the read stopped there` and the sync stops there; the next sync asks for the same chunk again and meets the same bound, so it does not pass that item. The authenticated door has answered such a chunk the same way (its own transport's fault, at the same 16 MiB) since its transport's bound.

### Settings Caching

`make_available()` caches `TableSettings` in an `RwLock` to avoid repeated
server calls. Also caches the server's identity key from settings for future
request signing. Use `get_settings_async()` for safe async access.
The remote client passes the server's chain word through unchanged; the local SQLx legacy-word map does not run here.

### Thread Safety

`StorageClient` uses:
- `AtomicU64` for request IDs (lock-free)
- `Arc<RwLock<...>>` for cached settings and server identity key
- `Arc<Peer<...>>` for shared peer access
- All methods take `&self` (immutable borrows)

This allows sharing across async tasks safely.

## Auth Module (auth.rs)

The `auth` module provides lower-level BRC-31 authentication primitives. While `StorageClient`
now uses `Peer` for transport-level auth, these functions remain available for custom usage.

### Request Headers (BRC-104)

| Header | Description |
|--------|-------------|
| `x-bsv-auth-version` | Protocol version ("0.1") |
| `x-bsv-auth-identity-key` | Client's 33-byte compressed public key (hex) |
| `x-bsv-auth-nonce` | Random 32-byte nonce (base64) |
| `x-bsv-auth-timestamp` | Unix timestamp in milliseconds |
| `x-bsv-auth-signature` | Signature over canonical request data (hex) |

### Signature Format

The signature covers: `method || path || SHA256(body) || timestamp || nonce`

### Nonce Creation

| Method | Use Case |
|--------|----------|
| `create_simple_nonce()` | Simple random 32-byte nonce (sync) |
| `create_nonce()` | HMAC-verified nonce for mutual auth (async) |

The HMAC nonce format is: `base64(random_16_bytes || hmac_16_bytes)` where HMAC uses BRC-42 key derivation.

Every random byte here (both nonces' random parts and the request nonce) comes from the OS CSPRNG through `crate::rng::os_fill` (`rand::rngs::OsRng`), as the reference's `Random(n)`; no constructor or option seeds them (#191).

### Timestamp Validation

- Must be within 5 minutes of current time (300,000 ms)
- Slight future timestamps (up to 1 minute) allowed for clock skew

### Auth Module Exports

| Export | Description |
|--------|-------------|
| `AuthHeaders` | Struct containing all auth header values |
| `ResponseAuthHeaders` | Parsed auth headers from server response; `get_identity_key()` reads the identity-key header through bsv-rs's `auth::assert_auth_identity_key` (bsv-rs #579, the reference's `assertAuthIdentityKey`, `AuthMessageValidation.ts:81-90`): `02`/`03` and 64 lowercase hex digits, untrimmed, a valid point, refused as `Error::AuthError` in its two sentences; since the beta.6 re-pin an upper-case or uncompressed key, which the beta.5 read (hex, then `PublicKey::from_bytes`) took, is refused |
| `AuthVerificationResult` | Result of response verification |
| `create_auth_headers()` | Create signed auth headers for a request (async) |
| `create_nonce()` | Create HMAC-verified nonce for BRC-31 (async) |
| `create_simple_nonce()` | Generate random 32-byte nonce (base64) |
| `current_timestamp_ms()` | Get current Unix timestamp in milliseconds |
| `validate_timestamp()` | Validate timestamp is within acceptable range |
| `create_signing_data()` | Create canonical signing data |
| `sign_request()` | Sign a request using wallet identity key (async) |
| `verify_response()` | Verify a response signature from server (async) |
| `verify_response_auth()` | Full response auth verification with header checking (async) |
| `AUTH_VERSION` | Protocol version constant ("0.1") |
| `AUTH_PROTOCOL_ID` | Protocol ID for request signatures |
| `NONCE_PROTOCOL_ID` | Protocol ID for nonce HMAC computation |
| `headers::*` | Header name constants |

## Testing

The module includes comprehensive unit tests across all three source files:

### Test Categories (104 total)

| Category | File | Count | Coverage |
|----------|------|-------|----------|
| JSON-RPC serialization | `json_rpc.rs` | 5 | Request/response format, error codes |
| Nonce creation | `auth.rs` | 3 | Uniqueness, base64 encoding, bulk uniqueness |
| Timestamp validation | `auth.rs` | 6 | Current, old, future, edge-of-expiry, slight future, monotonicity |
| Signing data | `auth.rs` | 8 | Determinism, body/method/path/timestamp/nonce inclusion, empty/large body |
| Auth headers | `auth.rs` | 2 | Tuple conversion, header name constants |
| Response headers | `auth.rs` | 8 | Completeness checks (each missing field), valid/invalid/none identity key |
| Replay protection | `auth.rs` | 2 | Different nonces, same nonce different timestamps |
| Auth integration | `auth.rs` | 2 | Full header creation flow, verification result creation |
| Constants | `auth.rs` | 4 | AUTH_VERSION, AUTH_PROTOCOL_ID, NONCE_PROTOCOL_ID, MAX_TIMESTAMP_AGE |
| Basic format/types | `storage_client.rs` | 12 | Endpoint URLs, request format, response parsing, AuthId, entity deserialization |
| Storage client BRC-31 | `storage_client.rs` | 9 | Header names, version, nonce, timestamps, signing data, headers struct, replay |
| Method formats | `storage_client.rs` | 22 | All 22 JSON-RPC method request/response formats |
| Entity/result types | `storage_client.rs` | 15 | Table entity and result type serialization/deserialization |
| ValidCreateActionArgs | `storage_client.rs` | 7 | Default flags, noSend, delayed, sendWith, remix, serialization, custom flags |

### Running Tests

```bash
# Run all storage client tests
cargo test --features remote storage::client::

# Run auth module tests specifically
cargo test --features remote storage::client::auth::

# Run BRC-31 integration tests
cargo test --features remote brc31
```

## Related

- `../traits.rs` - `WalletStorageProvider` trait hierarchy and related types
- `../entities/` - Table entity types (`TableUser`, `TableOutput`, etc.)
- `../mod.rs` - Parent storage module with trait re-exports
- `../sqlx/` - Alternative local SQLite/MySQL storage implementation

## Feature Flag

This module requires the `remote` feature:

```toml
[dependencies]
bsv-wallet-toolbox = { version = "...", features = ["remote"] }
```
