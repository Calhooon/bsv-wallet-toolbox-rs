# BSV Wallet Toolbox (Rust)

Rust implementation of the BSV wallet toolbox (`@bsv/wallet-toolbox` / `go-wallet-toolbox`).
Provides storage, services, and monitoring for BSV wallets, built on top of `bsv-sdk`.

**The plan:** two GitHub milestones, [0.14.0, the one line](https://github.com/Calhooon/bsv-wallet-toolbox-rs/milestone/8) then [After 0.14.0](https://github.com/Calhooon/bsv-wallet-toolbox-rs/milestone/11): epics with sub-issues and "blocked by" links. An issue is open only if it can lose money, keys or stored data, gives a wrong answer, or breaks one of our consumers.

**Crate:** `bsv-wallet-toolbox` v0.1.0 | **Edition:** 2021 | **License:** MIT
**Stats:** 69 source files, ~51k lines of Rust

## Build & Test

```bash
cargo build                          # Default (sqlite feature)
cargo build --features full          # All features (sqlite + mysql + remote)
cargo test --lib                     # 533 unit tests
cargo test --test services_tests     # 58 services integration tests (169 total across 9 test files)
cargo test                           # All tests (702 total: 533 unit + 169 integration)
cargo test -- --test-threads=1       # If tests conflict on shared resources
cargo clippy -- -D warnings          # Lint (0 warnings, 0 errors)
cargo fmt --all -- --check           # Format check
cargo doc --no-deps --open           # Generate docs
CARGO_TARGET_DIR=~/bsv/targets/<name> DOOR_BENCH_SAMPLES=10 cargo bench --bench door --features bench-support  # Door/explorer p50/p99; the bench needs CARGO_TARGET_DIR or CRITERION_HOME in its own env (benches/README.md)
cd fuzz && cargo +nightly fuzz run <target> -- -max_total_time=60 -timeout=10  # One of thirteen fuzz targets on outside bytes, with a budget, in the foreground (docs/FUZZ.md)
```

**Feature flags:** `sqlite` (default), `mysql`, `remote`, `full` (all three)

**bsv-rs dependency:** crates.io `bsv-rs` at the requirement `"0.10"` on beta, a caret range from the registry (0.10.0 resolved when it moved, #905), so `cargo update -p bsv-rs` takes the library's patches. Before it beta required `"0.9"` (#900), and before that pinned exactly (`=0.9.0-beta.10` from the beta.10 re-pin (#533), which carries the stable line's 0.8.13 fix of GHSA-j4w5-4g84-q3f4; `=0.9.0-beta.9` from the beta.9 re-pin, which carries the stable line's 0.8.12 fix of GHSA-33fm-jcm5-4m3m; `=0.9.0-beta.8` from the beta.8 re-pin, which carries the stable line's 0.8.6 to 0.8.11 security fixes; `=0.9.0-beta.7` from #812, `=0.9.0-beta.6` from #566, `=0.9.0-beta.3` from #419, `=0.9.0-beta.1` from #184; main asks `0.8.13`, a caret range, until beta merges into it) with `full` and `http` features. The requirement is the owner's word (epic #80).

## Architecture

```
src/
├── lib.rs                  # Public API re-exports (159 lines)
├── error.rs                # thiserror Error enum (166 lines)
├── storage/                # Persistence layer
│   ├── traits.rs           # WalletStorageReader → Writer → Sync → Provider → MonitorStorage (892 lines)
│   ├── entities/mod.rs     # 18 table entity structs (single file, camelCase serde)
│   ├── sqlx/               # SQLite/MySQL impl (StorageSqlx)
│   │   ├── storage_sqlx/   # Provider core, entity repositories, monitor routines
│   │   ├── create_action/ (the door in mod.rs; allocation, change, fees, signing, validation, inputs, outputs, tracker, beef* and broadcast modules; #61), process_action.rs, abort_action.rs
│   │   ├── internalize_action.rs, beef_verification.rs, sync.rs
│   │   └── mod.rs
│   └── client/             # Remote JSON-RPC impl (StorageClient)
│       ├── storage_client.rs, auth.rs, json_rpc.rs
│       └── mod.rs
├── services/               # Blockchain service abstraction
│   ├── services.rs         # Services orchestrator (WoC, ARC, Bitails, BHS)
│   ├── traits.rs           # WalletServices trait
│   ├── collection.rs       # ServiceCollection<S> with failover
│   └── providers/          # WhatsOnChain, ARC, Bitails, BHS
├── wallet/                 # Full WalletInterface (28 methods)
│   ├── wallet.rs           # Wallet<S, V> generic struct (3314 lines)
│   ├── signer.rs           # BIP-143 sighash + P2PKH/P2PK signing (993 lines)
│   ├── certificate_issuance.rs  # BRC-104 protocol (1090 lines)
│   ├── lookup.rs           # OverlayLookupResolver trait + HttpLookupResolver (610 lines)
│   └── mod.rs
├── monitor/                # Background task daemon
│   ├── daemon.rs           # Monitor<S, V> task scheduler
│   ├── config.rs           # MonitorOptions, TaskConfig
│   └── tasks/              # 15 recurring tasks
│       ├── check_for_proofs.rs, send_waiting.rs, fail_abandoned.rs
│       ├── unfail.rs, clock.rs, new_header.rs, reorg.rs
│       ├── check_no_sends.rs, review_status.rs, purge.rs
│       ├── monitor_call_history.rs, arcade_events.rs, compact_beef.rs
│       ├── review_proven_txs.rs
│       └── sync_when_idle.rs
└── managers/               # Higher-level orchestration
    ├── mod.rs              # WalletLogger, setup_wallet() helper
    ├── storage_manager.rs  # Multi-storage sync with lock hierarchy (1311 lines)
    ├── cwi_style_wallet_manager.rs  # PBKDF2 multi-profile (760 lines)
    ├── simple_wallet_manager.rs     # 2FA auth (336 lines)
    ├── settings_manager.rs          # Persistent settings (354 lines)
    ├── permissions_manager.rs       # BRC-98/99 full enforcement with DPACP/DBAP/DCAP/DSAP (1978 lines)
    └── auth_manager.rs              # WAB integration wrapper (58 lines)
```

Each subdirectory has its own `CLAUDE.md` with detailed API docs. The dataflow across the machines (the doors, the writer, the ladders, the proof path, the monitor, the status words) is `docs/ARCHITECTURE.md`.

## Key Patterns

**Trait hierarchy (storage):** Reader < Writer < Sync < Provider < MonitorStorage.
Adding methods to any storage trait requires updating ALL 3 implementors:
- `StorageSqlx` (src/storage/sqlx/storage_sqlx/mod.rs) - SQL queries
- `WalletStorageManager` (src/managers/storage_manager.rs) - delegates via `run_as_writer`
- `StorageClient` (src/storage/client/storage_client.rs) - uses `rpc_call`

**Async everywhere:** All I/O is async (tokio). Traits use `#[async_trait]`.

**Entity wire format:** All entity structs use `#[serde(rename_all = "camelCase")]` for cross-SDK compatibility with TypeScript/Go implementations. All 18 entities defined in a single file: `src/storage/entities/mod.rs`.

**Service failover:** `ServiceCollection<S>` wraps multiple providers, tries each in order, tracks call history.

**Error handling:** `thiserror`-based `Error` enum in `error.rs`, crate-wide `Result<T>` alias. At the `WalletInterface` boundary, request refusals become bsv-rs's `WalletRefusal { class, message }`; hosts match `WalletRefusalClass`, never the message. The message keeps the toolbox Display text, and the SDK displays that message alone. `StoreBusy` stays `WalletBusy`, `ReviewActions` stays `WalletReviewActions`, and `SdkError` passes through. Other faults stay `WalletError`. The response-wait timeout carries `TransportFault::MayHaveBeenReceived`; BEEF verification preserves typed tracker transport faults, including status and rate-limit wait. Direct sign, internalize and certificate-lookup guards also retain their reference classes; the abort reference guards override the shared transaction-status class without changing their text. The variant, reference class, text table and remaining direct SDK faults are in `src/wallet/CLAUDE.md`.

**Generic types:** `Wallet<S, V>` where `S: WalletStorageProvider`, `V: WalletServices`. `Monitor<S, V>` where `S: MonitorStorage`, `V: WalletServices`.

## Critical Status Values

Transaction lifecycle: `nosend` | `unsigned` | `unprocessed` | `sending` | `unproven` | `completed` | `failed`
- Immediate broadcast uses `"sending"` status (not `"unproven"`)
- ProvenTxReq uses `"unprocessed"` (not `"unmined"`) for immediate broadcast

## Known Issues / Gotchas

- `bsv-rs` is required as `"0.10"` from crates.io, nothing pinned exactly; a move of the requirement is the owner's word
- The live internalize verifier's word per input (#422) is the spend era's transaction-level bits (`ScriptFlags::standard`, minus the UTXO bits) with the coin era's `UTXO_AFTER_GENESIS`/`UTXO_AFTER_CHRONICLE`, joined by `from_bits` (`input_eras`, `input_word`); mainnet: every unmined spend at tip+1, the block it would be mined in, a mined parent's coin at its proof height's era for the UTXO bits, an unproven parent's coin at tip+1's; testnet/regtest use the spend's era for the coin pending bsv-rs #440. Keep the interim second evaluation's structural/proof and non-script refusals intact when replacing it with #440's hook.
- `StorageSqlx::pool()` is the READER pool (`query_only`): writes go to `writer()` (one connection) or `write_tx()` (`BEGIN IMMEDIATE`); never await a service or tracker while holding either. `clippy.toml` bans every other `begin` (bsv-wallet-cli #44)
- One store per file per process: give a `Wallet` and a `Monitor` clones of ONE `StorageSqlx` (`impl Clone` shares the pools and every field); never open the same file twice in one process (two writer pools meet on SQLite's busy handler)
- Since the beta.8 pin bsv-rs's linking doors (`Transaction::from_beef`, `from_atomic_beef`, `Beef::find_atomic_transaction`) refuse a BEEF whose shared parents would re-materialize past 16 MiB of wire (`BeefLinkLimits`, GHSA-gvmh-f5gf-5vjj), and since the beta.9 pin past 56 MiB of heap beside it (`max_link_heap_bytes`, GHSA-33fm-jcm5-4m3m): a plain single-parent sweep links at 616 outputs and is refused at 617 at bsv-rs 0.9.1, whose meter weighs 0.9's smaller types (586 and 587 at the beta.9 and beta.10 pins; `tests/beef_link_onset_tests.rs`). No library door of this crate links with them. A reader of one output reads the subject unlinked (`Transaction::from_beef_subject`, or the entry's own `tx()`), as the SLAP host reader and the permission token reader do; `BeefLinkLimits::unbounded` only on the wallet's own stored bytes, with the reason at the site
- `ChainTrackerError` must be imported separately: `use bsv_sdk::transaction::ChainTrackerError;`
- `target >= u128::MAX` triggers clippy `absurd_extreme_comparisons` - use `==` instead
- `WalletPermissionsManager` provides full BRC-98/99 permission enforcement (1978 lines)
- `WalletAuthenticationManager` provides WAB integration (58 lines)
- Doc tests are `ignored` (need runtime setup); real tests are in lib + `tests/`
- 0 clippy warnings with `-D warnings` flag
- CI uses `-D warnings` (deny) for clippy - passes clean

## Test Vectors

Cross-implementation test vectors live in `test_vectors/`:
- `storage/` - create_action, list_outputs, list_actions validation
- `transactions/` - merkle_path verification
- `keys/` - BRC-29 derivation, test users (Alice/Bob with known keys)

Key constants: `MaxPaginationLimit: 10000`, `DefaultLimit: 100`, `MaxSatoshis: 2_100_000_000_000_000`

## CI/CD

GitHub Actions (`.github/workflows/ci.yml`), on a pull request, a push to `main`/`beta`, a merge-queue group (`merge_group`, every job reporting, #614) and a tag (through `release.yml`); the OS and toolchain matrix is `matrix.yml`, dispatch-only:
- **Test Suite (ubuntu-latest, stable):** `sqlite,remote` unit and `sqlite,remote,bench-support` integration tests, each built with `cargo test --no-run` and run with `cargo nextest run`, then `tools/arch-doc-tests.sh` and `cargo test --doc`. On a PR the runs take `tools/affected-tests`' nextest filters (the tests the changed paths reach; docs-only reaches none, `.github/`, `tools/`, the manifests and any unmapped path reach everything); on `merge_group`, a push and a tag every test (#618)
- **Test Suite (remote only):** `--lib --tests --no-default-features --features remote`, the same build-then-nextest shape, beside the Test Suite (#429, #612)
- **lint:** Rustfmt, `locks` (one `bsv-rs` per committed lock, the reusable call's grants), Clippy with `-D warnings` on `sqlite,remote` and `remote` alone, and `tools/ratchet --check` on 1.98.1, each its own step, the last step naming each gate's outcome (#617)
- **checks:** `scoreboard`, the affected-tests map's cases (`tools/affected-tests-test`, #618), `vectors`, `fixtures` (`--locked`) and Documentation (`-Dwarnings`), each its own step, the same gate table (#617)
- **semver:** its own job, the one with `pull-requests: read`; never on a tag; on `merge_group` it reads the PR number from the group's head ref (`gh-readonly-queue/beta/pr-<n>-<sha>`), that PR's label live, and checks against the group's parent (#614). Beta's five required contexts are these five job names
- The build: `Swatinem/rust-cache` keyed on the resolved lock, rustc and the `CARGO*`/`RUST*` env, one `shared-key` per job, saved by a push to a line; `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_INCREMENTAL=0` in the workflow env. semver reads the `api-break` label live, so the trigger has no `labeled` type (`docs/census/ci-speed-2026-11-02.md`)
- **A docs-only PR** (`docs/` and any `*.md`, except `docs/ARCHITECTURE.md`, `docs/architecture/`, `docs/NORTH-STAR.md` and a `*.md` under `tests/`, `fuzz/`, `test_vectors/`, `tools/` or `.github/`, which gates read or tests walk) exits every required job green in seconds: a `scope` step (`tools/docs-only`, its cases in `tools/docs-only-test`, #632) at the head of each of the five jobs, every later step conditioned on it; a pull request is judged against `HEAD^1`, a merge group against `merge_group.base_sha`; a push or a tag's call never short-circuits

## Cross-SDK Parity

This crate maintains compatibility with:
- TypeScript: `@bsv/wallet-toolbox` (reference implementation)
- Go: `go-wallet-toolbox`

Shared: test vectors, entity field names (camelCase), API method signatures, status enums.

## Key Dependencies

| Crate | Version | Purpose |
|-------|---------|---------|
| `bsv-rs` | 0.10 (crates.io caret, `full` + `http`; 0.10.0 resolved) | Primitives, transactions, WalletInterface trait |
| `tokio` | 1 | Async runtime (full features) |
| `sqlx` | 0.9.1 (crates.io caret) | SQLite/MySQL database |
| `reqwest` | 0.12 | HTTP client |
| `serde` / `serde_json` | 1 | Serialization |
| `thiserror` | 1.0 | Error derive |
| `async-trait` | 0.1 | Async trait methods |
| `ring` | 0.17 | PBKDF2 (CWI manager) |
| `hex` | various | Hex encoding (hashing is bsv-rs's) |

## Workflow Tips

- Run `cargo test --lib` for fast iteration (5s) vs full `cargo test` (slower with integration tests)
- Each `src/` subdirectory has its own `CLAUDE.md` - check those before modifying a module
- When adding a new storage method, grep for an existing similar method to see the pattern in all 3 implementors
- The `tests/services_tests.rs` file (31KB) contains integration tests that use `mockito` for HTTP mocking
- `examples/basic_wallet.rs` is a minimal skeleton showing ProtoWallet creation
