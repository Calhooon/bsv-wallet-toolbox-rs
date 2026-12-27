# The money paths

A fault in any of these can lose money, leak a secret or corrupt stored data. A change that touches one takes two clean reads in a row before it lands, the second on another vendor's model (`HANDOFF.md`, step 4).

**The list is all of `src/`, its tests aside.** A new file under `src/` is on it without an edit here. This crate is a wallet's storage, signing, chain reading and background passes: it has no part that holds none of the three.

What a fault costs, by place, so a reader knows what to look for:

| where | what a fault there can do |
|---|---|
| `src/storage/sqlx/create_action/`, `src/storage/sqlx/storage_sqlx/output_selection.rs`, `src/storage/sqlx/stored_spenders.rs`, `src/storage/sqlx/spends.rs` | give one coin to two payments, or offer a coin that is not there |
| `src/storage/sqlx/internalize_action.rs`, `src/storage/sqlx/held_receipts.rs`, `src/storage/beef_verification/`, `src/proof_leaf.rs`, `src/tsc_proof.rs` | count a payment that was not made, or accept a proof our headers do not hold |
| `src/storage/sqlx/process_action.rs`, `src/storage/sqlx/post_record.rs`, `src/storage/host_post.rs`, `src/storage/in_flight.rs`, `src/storage/broadcast.rs`, `src/services/` | read a broadcaster's or an explorer's answer as more than it says |
| `src/storage/sqlx/abort_action.rs`, `src/storage/sqlx/abort_recovery.rs`, `src/storage/sqlx/locked_inputs.rs`, `src/storage/sqlx/poisoned_chain.rs`, `src/storage/sqlx/competitor_proof.rs`, `src/storage/sqlx/storage_sqlx/retirement.rs`, `src/storage/sqlx/storage_sqlx/unfail.rs`, `src/storage/sqlx/storage_sqlx/maintenance.rs`, `src/monitor/` | end a payment the network holds, free a coin it spends, or leave a payment nothing can end |
| `src/wallet/`, `src/storage/draft_sources.rs` | sign what the caller did not ask for, or trust a certificate or an overlay answer that was not checked |
| `src/managers/`, `src/storage/client/auth.rs`, `src/rng.rs`, `src/utils.rs` | lose a key, show one, or grant what was not granted |
| `src/storage/sqlx/sync.rs`, `src/storage/sqlx/migrations/`, `src/storage/sqlx/one_wallet.rs`, `src/storage/client/`, `src/managers/storage_manager.rs` | corrupt or lose stored rows, on this machine or a remote store |

**Not on it:** `tests/`, `benches/`, `fuzz/`, `examples/`, `tools/`, `docs/` and the workflows; and inside `src/`, a file of tests (`*_tests.rs`, a `tests/` folder, `architecture_tests.rs` and its folder), a `CLAUDE.md`, and a change to comments alone. A test's expected answer that changes with a change of behaviour is read with that change.
