# Rust Wallet Toolbox

[![CI](https://github.com/Calhooon/bsv-wallet-toolbox-rs/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Calhooon/bsv-wallet-toolbox-rs/actions/workflows/ci.yml?query=branch%3Amain) [![Dependents](https://github.com/Calhooon/bsv-wallet-toolbox-rs/actions/workflows/dependents.yml/badge.svg?branch=main)](https://github.com/Calhooon/bsv-wallet-toolbox-rs/actions/workflows/dependents.yml?query=branch%3Amain) [![Mutants](https://github.com/Calhooon/bsv-wallet-toolbox-rs/actions/workflows/mutants.yml/badge.svg?branch=main)](https://github.com/Calhooon/bsv-wallet-toolbox-rs/actions/workflows/mutants.yml?query=branch%3Amain) [![Fuzz](https://github.com/Calhooon/bsv-wallet-toolbox-rs/actions/workflows/fuzz.yml/badge.svg?branch=main)](https://github.com/Calhooon/bsv-wallet-toolbox-rs/actions/workflows/fuzz.yml?query=branch%3Amain)

The CI badge is the required set on `main`, the gate every pull request and push runs; the others are started by hand before a release, never on a push, each its own workflow.

Storage, signing, services and monitoring for BSV wallets. The published version
is **0.13.10** on crates.io, the tag **v0.13.10**; the repository's Releases
page carries a Release per tag. It requires **bsv-rs 0.8.13** by caret, the
Rust SDK published by this project. The toolbox
implements wallet operations over local SQLite storage or a remote
JSON-RPC storage service.

## Install and architecture

```toml
[dependencies]
bsv-wallet-toolbox-rs = { version = "0.13.10", features = ["sqlite"] }
```

[Cargo.toml](Cargo.toml) declares features and dependencies: `sqlite`
(default), `mysql` (it enables sqlx's MySQL driver and implies `sqlite`;
`StorageSqlx` is SQLite only, no MySQL storage exists), `remote` (`StorageClient`), `full` (the
three), and `break-glass-script-history`, off by default and not part of
`full`. The Rust library name is `bsv_wallet_toolbox_rs`. [src](src) contains
the wallet, signer, storage, services, monitor and managers; [tests](tests)
contains integration witnesses. `StorageSqlx` supplies SQLite storage and
`StorageClient` (feature `remote`) connects to a remote wallet storage service.
The wallet uses the SDK's keys, hashes, transaction and BEEF types. It keeps no
header store of its own: every header question is asked of the header service
(`ServicesOptions::chaintracks_url`) and fails closed without one, and
[tests/rule_28_header_store_tests.rs](tests/rule_28_header_store_tests.rs)
fails if an embedded store comes back.

## The local tracker rule

A broadcaster's refusal, a mempool conflict and a retry count are hints, not
proof that a transaction is invalid. On the immediate post and in the monitor,
a refusal records the hint and schedules another check without releasing the
transaction's inputs or writing off change. Named competitors are queued for
proof checks. A caller can still receive errors for its own bad arguments,
signing, storage or funding failures. The host's explicit retire,
`StorageSqlx::retire_undeliverable_txid`, is a separate act, not a conclusion
derived from a broadcaster's word.

The witnesses include [tests/immediate_broadcast_hint_tests.rs](tests/immediate_broadcast_hint_tests.rs)
and [tests/monitor_tests.rs](tests/monitor_tests.rs). Header and merkle-proof
checks determine chain evidence; stored broadcaster acceptance is not mining.

## Known ancestors

When a caller declares a known ancestor, the result BEEF represents that
ancestor by txid only. This applies to createAction and signAction and is the
known-ancestor rule exercised for ts-stack issue 660 parity. It does not turn
an unknown, unproven input into trusted ancestry: input validation and the
wallet's own known-transaction resolution remain separate obligations.
[tests/known_ancestor_tests.rs](tests/known_ancestor_tests.rs) records both paths.

## Build and gate

```sh
cargo build --features sqlite
cargo test --features sqlite --test known_ancestor_tests --test immediate_broadcast_hint_tests
cargo fmt --all -- --check
```

[.github/workflows/ci.yml](.github/workflows/ci.yml) runs SQLite unit, integration
and doc tests, formatting, clippy, named vectors and documentation on pull
requests and pushes, the required set and nothing more (the owner's word of
2026-10-27); the dependents check, mutants and fuzz are workflows started by
hand before a release, with their own badges above. The vector job checks
broadcast-body, status-word and cross-SDK fixtures. [deny.toml](deny.toml) is
the dependency policy: the `lint` job checks its bans, licences and sources on
every pull request, and a release reads the advisory list before it publishes.
The `checks` job scans every commit's history for secrets. Dependabot moves the stack's crates daily at 18:00Z under
[.github/dependabot.yml](.github/dependabot.yml).

## Reorgs

A reorg is absorbed below the user and the app. A stored proof is stale when,
and only when, its root is not the active header's root at its height in the
wallet's own headers; the monitor rechecks the proofs a reorg touches with a
local header read and re-proves only those whose root moved, a few a pass. A
transaction whose proof was lost reads `unproven` ("confirming"): its inputs
stay allocated to it, its outputs stay spendable as an unproven creator's are,
and nothing is failed until a competitor's checked proof arrives. The courier
is asked once for it and told once only when it does not know it. A BEEF never
carries a stored path whose root the wallet's headers do not hold: that
ancestor goes in as raw bytes and the walk continues to proven ancestors.

## Records and releases

[RELEASING.md](RELEASING.md) defines the machine gate and trusted publishing
from release tags. [CHANGELOG.md](CHANGELOG.md) holds changes and migration
notes; [docs/REORG-DIVERGENCES.md](docs/REORG-DIVERGENCES.md) records where the
reorg rule above differs from the reference. Licensed under MIT, as declared in [Cargo.toml](Cargo.toml).
