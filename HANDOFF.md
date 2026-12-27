# HANDOFF: bsv-wallet-toolbox-rs

Current state, as of 2026-12-23. This page is one screen: it is replaced, never added to. What changed is in `CHANGELOG.md`; the record of the landings to 2026-12-22 is in git (`git show 1d909fbf:HANDOFF.md`).

## The lines

- `beta` is the line under work. It is `0.14.0-beta.10` plus what has landed since, on `bsv-rs` `"0.11"` and sqlx 0.9.1 from crates.io, and it becomes `main` at the cut of 0.14.0. Of the milestone's pieces, the moves to `bsv-rs` 0.10 (#905) and 0.11 (#972), the move to sqlx 0.9.1 (#821) and the cut of what a change waits on (#904) are on it; the 64-byte rule (#911) and then the take per transaction (#912) come next.
- `main` is the published stable line, `v0.13.10`. It is closed but for an emergency.

## The plan

One GitHub milestone, and nothing else, holds the order of work: [0.14.0, the one line](https://github.com/Calhooon/bsv-wallet-toolbox-rs/milestone/8). An open issue with no milestone waits until after it.

## How a change lands

1. A branch from `origin/beta`, one concern, with one new file under `changelog.d/` when behaviour or the public surface changes (`tools/changelog name <slug>` prints its path, `changelog.d/README.md` its form); `CHANGELOG.md` itself is written at a release alone.
2. The run before the hand-over: `docs/lanes/README.md`.
3. A pull request into `beta`. It waits on five jobs: `Test Suite (ubuntu-latest, stable)`, `Test Suite (remote only)`, `lint`, `checks` and `semver` (which passes at once here and checks the public API on a push to a line and on a tag). A change to documents alone passes all five in seconds.
4. One review of the finished work; a second, on another model, for code that can lose money, leak a secret or corrupt stored data: `docs/MONEY-PATHS.md` says which code that is.
5. `gh pr merge <n>` puts it in the merge queue, which runs the whole suite and merges it.
6. `Closes #n` fires only on `main`: an issue landed on `beta` is closed by hand, naming the pull request.

A release is a tag: `RELEASING.md`.
