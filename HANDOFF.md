# HANDOFF: bsv-wallet-toolbox-rs

Current state, as of 2026-12-28. This page is one screen: it is replaced, never added to. What changed is in `changelog.d/` and, for a released version, `CHANGELOG.md`; the record of the landings to 2026-12-22 is in git (`git show 1d909fbf:HANDOFF.md`).

## The lines

- `beta` is the line under work. It is `0.14.0-beta.10` plus what has landed since, on `bsv-rs` `"0.11.3"` and sqlx 0.9.1 from crates.io, and it becomes `main` at the cut of 0.14.0.
- `main` is the published stable line, `v0.13.10`. It is closed but for an emergency.

## Where the work is

- **On `beta` since 2026-12-23:** a store holds one wallet (#981) and closes (`StorageSqlx::close`); the storage wire's create and list arguments take the reference's shape (#318); an abort and a post of one payment exclude each other (#945); each broadcaster's answer says whether it holds the transaction (#1021); the wallet checks a store's draft before it signs it (#1014); a host's own post is one the store knows (#1020); a storage server's fee up to a limit the host sets (#1025); a payment the network forgot is offered again (#943); a payment that ends takes what was built on it and nobody took with it in the same write, what a broadcaster may hold ends only on a checked proof of a competing transaction, and a host retires exactly the set it judged (#944's first part, #1027).
- **Being built:** the first slice of #944's third part (the door for a transaction the wallet made with `noSend` and has not sent): each broadcaster's answer to a post says what kind of answer it was.
- **Next, in the milestone's order:** the rest of #944's third part and its second part; a received payment that is presented again (#1008, #1010); the remote-store set (#1004, #983, #1005); the lint tables (#941, #949 to #954); the pin of `bsv-rs`'s next minor.
- **Waits for the owner (#1072):** whether the person's own replacement of a stuck payment (#960) and the way back after a reorganisation (#959) ship in 0.14.0. Both are in the milestone as proposals. Since #944's first part, a payment a broadcaster accepted and that is never mined ends only on a proof: 0.14.0 does not ship that rule without #960, or keeps the published release in its place.
- **The checks:** `tools/gate all` runs every check a pull request's jobs run, and the jobs call the same script. Since 2026-12-27 they also hold the dependency rules, a secrets scan of every commit's history, the documentation build, Clippy on every feature slice, the changelog folder's form, a replay of the saved fuzz inputs where a change touches them, and, on a release's pull request, the package as the registry would take it. What is still open of that standard is under #1043.

## The plan

One GitHub milestone, and nothing else, holds the order of work: [0.14.0, the one line](https://github.com/Calhooon/bsv-wallet-toolbox-rs/milestone/8). An open issue with no milestone waits until after it.

## How a change lands

1. A branch from `origin/beta`, one concern, with one new file under `changelog.d/` when behaviour or the public surface changes (`tools/changelog name <slug>` prints its path, `changelog.d/README.md` its form); `CHANGELOG.md` itself is written at a release alone.
2. The run before the hand-over: `docs/lanes/README.md`.
3. A pull request into `beta`. It waits on five jobs: `Test Suite (ubuntu-latest, stable)`, `Test Suite (remote only)`, `lint`, `checks` and `semver` (which passes at once here and checks the public API on a push to a line and on a tag). A change to documents alone passes all five in seconds.
4. One review of the finished work; a second, on another model, for code that can lose money, leak a secret or corrupt stored data: `docs/MONEY-PATHS.md` says which code that is.
5. `gh pr merge <n>`, with no strategy flag, puts it in the merge queue, which runs the whole suite and merges it. The queue rebases: a branch that holds a merge commit is refused as a conflict, so the branch is one commit on `origin/beta` before it is queued.
6. `Closes #n` fires only on `main`: an issue landed on `beta` is closed by hand, naming the pull request.

A release is a tag: `RELEASING.md`.
