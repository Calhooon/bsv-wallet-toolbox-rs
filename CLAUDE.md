# BSV Wallet Toolbox (Rust)

The Rust wallet toolbox: storage, chain services and a monitor for BSV wallets, built on `bsv-rs`.
Its answers are kept to those of the TypeScript reference (`@bsv/wallet-toolbox`) and the Go one (`go-wallet-toolbox`).
Two programs of ours build on it: the wallet CLI, whose daemon is how our hosts and test fleets run a wallet, and an agent fleet's operator tool, through the remote client. The Cloudflare wallet server links none of it: it serves the storage wire that client speaks.

**The plan:** one GitHub milestone, [0.14.0, the one line](https://github.com/Calhooon/bsv-wallet-toolbox-rs/milestone/8), holds the next release: epics with sub-issues and "blocked by" links. An open issue with no milestone waits until after it. An issue is open only if it can lose money, keys or stored data, gives a wrong answer, or breaks one of our consumers. Who this is for and what winning looks like: `docs/NORTH-STAR.md`.

## Commands

```bash
cargo build                                                        # the default feature, sqlite
cargo test --lib --features sqlite,remote                          # unit tests
cargo test --test '*' --features sqlite,remote,bench-support       # integration tests
cargo test --lib --tests --no-default-features --features remote   # remote only, no SQL store
cargo fmt --all -- --check
cargo clippy --all-targets --features sqlite,remote -- -D warnings
cargo clippy --all-targets --no-default-features --features remote -- -D warnings
```

The run before a hand-over, with the prefix that keeps tests off the network: `docs/lanes/README.md`.

CI runs five jobs on a pull request: `Test Suite (ubuntu-latest, stable)`, `Test Suite (remote only)`, `lint`, `checks` and `semver`.
They run the tests, fmt and Clippy, the shared vectors and fixtures, and the mysql build; `semver` does its work only on a push to `main` or `beta` and on a tag.

## Where things are

Each folder has its own `CLAUDE.md` with the detail; read it before changing the folder. How data moves between them: `docs/ARCHITECTURE.md`.

- `src/storage/`: the storage traits, the table entities, the SQLite store (`sqlx/`) and the client of a remote store (`client/`).
- `src/services/`: the chain providers (explorers, broadcasters, header services) and the failover between them.
- `src/wallet/`: `Wallet`, the full `WalletInterface`: signing, certificates and overlay lookup.
- `src/monitor/`: the background tasks: proofs, resends, reorgs and clean-up.
- `src/managers/`: several stores kept in sync, permissions, settings and sign-in.

## Rules no check can hold

- The reference decides a wire form and an answer. Where this crate differs, the CHANGELOG says so.
- A method added to a storage trait is added in all three implementors: `StorageSqlx`, `WalletStorageManager` and `StorageClient`.
- `StorageSqlx::pool()` only reads. Writes go through `write_tx()`, or `.write_on(self)` for one statement; never await a service or a tracker while holding either.
- One store per file per process: give a `Wallet` and a `Monitor` clones of one `StorageSqlx`, and never open the same file twice.
- A transaction is `nosend`, `unsigned`, `unprocessed`, `sending`, `unproven`, `completed`, `failed`, `nonfinal` or `unfail`. An immediate broadcast writes the transaction `sending` (not `unproven`) and its request `unsent` (not `unprocessed`, which the resend task does not read).
- A security defect is never an issue, a commit message or a public note before its fix is released. It goes in a private draft advisory on this repository, never to RustSec.
- A limit on the size of a bundle or a request is never the fix: find the cause.
- `bsv-rs` is asked as `"0.11.3"`, and sqlx as the manifest says. For versions read `Cargo.toml`, not this page.

History is in `CHANGELOG.md`, `docs/` and git.
