# The money paths

A fault in any of these can lose money, leak a secret or corrupt stored data. A change that touches one takes two clean reads in a row before it lands, the second on another vendor's model (`HANDOFF.md`, step 4).

**The list is all of `src/`, its tests aside, and the few files outside it named in the second table.** A new file under `src/` is on it without an edit here. This crate is a wallet's storage, signing, chain reading and background passes: it has no part that holds none of the three.

What a fault costs, by place, so a reader knows what to look for:

| where | what a fault there can do |
|---|---|
| `src/storage/sqlx/create_action/`, `src/storage/sqlx/storage_sqlx/output_selection.rs`, `src/storage/sqlx/received_rule.rs`, `src/storage/sqlx/arrivals.rs`, `src/storage/sqlx/stored_spenders.rs`, `src/storage/sqlx/spends.rs` | give one coin to two payments, or offer a coin that is not there, a received one no node holds and the change built on one among them |
| `src/storage/sqlx/internalize_action.rs`, `src/storage/sqlx/held_receipts.rs`, `src/storage/beef_verification/`, `src/proof_leaf.rs`, `src/tsc_proof.rs` | count a payment that was not made, or accept a proof our headers do not hold |
| `src/storage/sqlx/process_action.rs`, `src/storage/sqlx/post_record.rs`, `src/storage/host_post.rs`, `src/storage/in_flight.rs`, `src/storage/broadcast.rs`, `src/services/` | read a broadcaster's or an explorer's answer as more than it says |
| `src/storage/sqlx/abort_action.rs`, `src/storage/sqlx/abort_recovery.rs`, `src/storage/sqlx/locked_inputs.rs`, `src/storage/sqlx/poisoned_chain.rs`, `src/storage/sqlx/competitor_proof.rs`, `src/storage/sqlx/storage_sqlx/retirement.rs`, `src/storage/sqlx/storage_sqlx/unfail.rs`, `src/storage/sqlx/storage_sqlx/maintenance.rs`, `src/monitor/` | end a payment the network holds, free a coin it spends, or leave a payment nothing can end |
| `src/wallet/`, `src/storage/draft_sources.rs` | sign what the caller did not ask for, or trust a certificate or an overlay answer that was not checked |
| `src/managers/`, `src/storage/client/auth.rs`, `src/rng.rs`, `src/utils.rs` | lose a key, show one, or grant what was not granted |
| `src/storage/sqlx/sync.rs`, `src/storage/sqlx/migrations/`, `src/storage/sqlx/one_wallet.rs`, `src/storage/sqlx/storage_sqlx/maintenance.rs`, `src/storage/client/`, `src/managers/storage_manager.rs` | corrupt, delete or lose stored rows, on this machine or a remote store |

Outside `src/`:

| where | what a fault there can do |
|---|---|
| `Cargo.toml` | switch every host to other code without a line of it changing: the default features, what each feature turns on (`bench-support` relaxes checks that a build for hosts must keep), and the versions asked of the signing code, the store's driver and the password KDF |
| `.github/workflows/release.yml`, `tools/release-tag-check.sh`, `tools/release-guards.sh` | publish a commit that was not landed, or a wrong one, to every host; a published version cannot be replaced |
| `.github/workflows/dependabot-automerge.yml` | land a change of the key library's version on `main` with no read at all (it is switched off; switching it on is a change to this path) |
| `deny.toml`, `clippy.toml`, `.gitleaks.toml`, `.gitleaksignore` | let through what each exists to stop: a second copy of a crypto crate or an unapproved source, a write begun outside the store's one writer, a real key in the public history |

**Not on it:** `tests/`, `benches/`, `fuzz/`, `examples/`, `docs/`, the rest of `tools/` and the other workflows; and inside `src/`, a file of tests (`*_tests.rs`, a `tests/` folder, `architecture_tests.rs` and its folder), a `CLAUDE.md`, and a change to comments alone. A test's expected answer that changes with a change of behaviour is read with that change.
