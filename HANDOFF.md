# HANDOFF: bsv-wallet-toolbox-rs

Current state, as of 2026-12-29. This page is one screen: it is replaced, never added to. What changed is in `changelog.d/` and, for a released version, `CHANGELOG.md`; the record of the landings to 2026-12-22 is in git (`git show 1d909fbf:HANDOFF.md`).

## The lines

- `beta` is the line under work. It is `0.14.0-beta.10` plus what has landed since, on `bsv-rs` `"0.12"` and sqlx 0.9.1 from crates.io, and it becomes `main` at the cut of 0.14.0.
- `main` is the published stable line, `v0.13.10`. It is closed but for an emergency.

## Where the work is

- **On `beta` since 2026-12-23:** a store holds one wallet (#981) and closes (`StorageSqlx::close`); the storage wire's create and list arguments take the reference's shape (#318); an abort and a post of one payment exclude each other (#945); each broadcaster's answer says whether it holds the transaction (#1021); the wallet checks a store's draft before it signs it (#1014); a host's own post is one the store knows (#1020); a storage server's fee up to a limit the host sets (#1025); a payment the network forgot is offered again (#943); a payment that ends takes what was built on it and nobody took with it in the same write, what a broadcaster may hold ends only on a checked proof of a competing transaction, and a host retires exactly the set it judged (#944's first part, #1027); a received payment is taken on the word of a node, and one a broadcaster only has the bytes of is held (#1074); the crate asks `bsv-rs` `"0.12"`, and a coin made before Genesis is answered as before at every door (#1077); the amounts a store reads and adds are checked, and a stored row that holds no amount is no coin; the monitor's `unfail` task and its status review can each run without the road that gives coins back (#1085); a payment a wallet receives is spent by any action once a node holds it, with `ReceivedTake::NodeCounted` as a host's stricter setting (#1088).
- **Being built or read:** what `createAction`'s double-spend review carries (#1095); a `createAction` that cannot reach its header service answers a fault, not a refused argument (#1091); the door's checks of a received bundle (#1086); a checked proof completes the transaction it proves on every road (#942); a coin of a payment the store knows can never be mined comes back without an explorer (#989); each broadcaster's answer to a post says what kind of answer it was, and the abort's decision can be asked without aborting (the first two slices of #944's third part); a stored row's bytes are used only where they hash to its txid (#977, in three slices).
- **Next, in the milestone's order:** the rest of #944's third part, of which #1094 asks the owner whether telling a host where a sent payment stands is in the release; a received payment that is presented again (#1008, #1010); two unproven transactions in one store that spend one coin (#1090); the sync answers as 0.13.10 does (#839); the remote-store set (#1004, #983, #1005).
- **Decided by the owner on 2026-12-28 (#1072, closed):** the person's own replacement of a stuck payment (#960) and the way back after a reorganisation (#959) ship after 0.14.0. The other coins of a payment that a competing transaction's checked proof has beaten come back on that same proof.
- **Decided by the owner on 2026-12-28 (#1078, closed):** 0.14.0 is cut when everything a user or a host can meet is in. The lint bar and the estate standard's hardening, which change no answer, ship in 0.14.1 right after it.
- **The checks:** `tools/gate all` runs every check a pull request's jobs run, and the jobs call the same script. Since 2026-12-27 they also hold the dependency rules, a secrets scan of every commit's history, the documentation build, Clippy on every feature slice, the changelog folder's form, a replay of the saved fuzz inputs where a change touches them, and, on a release's pull request, the package as the registry would take it. What is still open of that standard is under #1043.

## The plan

Two GitHub milestones, and nothing else, hold the order of work: [0.14.0, the one line](https://github.com/Calhooon/bsv-wallet-toolbox-rs/milestone/8), the next release, and [0.14.1, right after the cut](https://github.com/Calhooon/bsv-wallet-toolbox-rs/milestone/12), the lint bar and the hardening that follow it. An open issue with no milestone waits until after both.

## How a change lands

1. A branch from `origin/beta`, one concern, with one new file under `changelog.d/` when behaviour or the public surface changes (`tools/changelog name <slug>` prints its path, `changelog.d/README.md` its form); `CHANGELOG.md` itself is written at a release alone.
2. The run before the hand-over: `docs/lanes/README.md`.
3. A pull request into `beta`. It waits on five jobs: `Test Suite (ubuntu-latest, stable)`, `Test Suite (remote only)`, `lint`, `checks` and `semver` (which passes at once here and checks the public API on a push to a line and on a tag). A change to documents alone passes all five in seconds.
4. One review of the finished work; a second, on another model, for code that can lose money, leak a secret or corrupt stored data: `docs/MONEY-PATHS.md` says which code that is.
5. `gh pr merge <n>`, with no strategy flag, puts it in the merge queue, which runs the whole suite and merges it. The queue rebases: a branch that holds a merge commit is refused as a conflict, so the branch is linear on `origin/beta` (one commit, or several with no merge commit among them) before it is queued.
6. `Closes #n` fires only on `main`: an issue landed on `beta` is closed by hand, naming the pull request.

A release is a tag: `RELEASING.md`.
