# HANDOFF: bsv-wallet-toolbox-rs

Current state, as of 2026-12-28. This page is one screen: it is replaced, never added to. What changed is in `changelog.d/` and, for a released version, `CHANGELOG.md`; the record of the landings to 2026-12-22 is in git (`git show 1d909fbf:HANDOFF.md`).

## The lines

- `beta` is the line under work. It is `0.14.0-beta.10` plus what has landed since, on `bsv-rs` `"0.12"` and sqlx 0.9.1 from crates.io, and it becomes `main` at the cut of 0.14.0.
- `main` is the published stable line, `v0.13.10`. It is closed but for an emergency.

## Where the work is

- **On `beta` since 2026-12-23:** a store holds one wallet (#981) and closes (`StorageSqlx::close`); the storage wire's create and list arguments take the reference's shape (#318); an abort and a post of one payment exclude each other (#945); each broadcaster's answer says whether it holds the transaction (#1021); the wallet checks a store's draft before it signs it (#1014); a host's own post is one the store knows (#1020); a storage server's fee up to a limit the host sets (#1025); a payment the network forgot is offered again (#943); a payment that ends takes what was built on it and nobody took with it in the same write, what a broadcaster may hold ends only on a checked proof of a competing transaction, and a host retires exactly the set it judged (#944's first part, #1027); a received payment is taken on the word of a node, and one a broadcaster only has the bytes of is held (#1074); the crate asks `bsv-rs` `"0.12"`, and a coin made before Genesis is answered as before at every door (#1077).
- **Built next:** a checked proof completes the transaction it proves on every road (#942); the first slice of #944's third part (the door for a transaction the wallet made with `noSend` and has not sent): each broadcaster's answer to a post says what kind of answer it was, with a refusal's word, text and code.
- **Next, in the milestone's order:** the rest of #944's third part (the record of every post and the gate that keeps a schedule from sending what its user never said to send; then the abort and the coins: a payment a broadcaster may hold is held, sent again as the same bytes and ended only by a proof, and one that every broadcaster asked refuses for what it is fails and its coins come back) and its second part; a received payment that is presented again (#1008, #1010); the sync answers as 0.13.10 does (#839); the remote-store set (#1004, #983, #1005).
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
