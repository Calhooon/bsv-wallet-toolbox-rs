# Releasing bsv-wallet-toolbox-rs

1. Every change reaches `main` through a pull request; `main` is protected, admins included, linear history.
2. The PR merges (rebase-merge) once its required checks are green (into `beta` through the merge queue once its ruleset is on, #614: the captain enqueues with a bare `gh pr merge <n>`, no strategy flag, and the queue rebases the PR onto beta and every PR queued ahead, runs the five checks on that commit with the whole suite, and merges it when they are green; a PR's own run runs the tests its change reaches, #618): on `main` the six `Test Suite (ubuntu-latest, stable)`, `Clippy`, `Rustfmt`, `vectors`, `locks`, `Documentation`; on `beta` the five `Test Suite (ubuntu-latest, stable)`, `Test Suite (remote only)`, `lint`, `checks`, `semver` (`lint` holds Rustfmt and Clippy, `checks` the vectors, the golden fixtures and the mysql-alone build; `semver` passes at once on a PR and in the queue, and checks the public API on a push to a line and on a tag).
3. A release is a PR like any other: bump `version` in `Cargo.toml`, run `tools/changelog fold <version> <YYYY-MM-DD>` (it writes the version's section of `CHANGELOG.md` from the entries under `changelog.d/` and empties the folder), merge it green. Because it changes the version, its `checks` job builds the package as the registry would take it (`cargo publish --dry-run`) and prints the package's size: read both there, before any tag.
4. Tag the merged commit on `main`: `git tag vX.Y.Z <sha> && git push origin vX.Y.Z` (the tag must equal `Cargo.toml`'s version).
5. The tag runs `.github/workflows/release.yml`: `tools/release-tag-check.sh` checks the tag against the manifest and that the commit is on the tag's line (below); `tools/release-guards.sh` checks that the CHANGELOG holds a section for the version with something in it and that the registry does not hold the version yet; `cargo deny check advisories` reads the advisory list (`deny.toml` names any exception, with its reason); the workflow then re-runs the CI jobs, then `cargo publish --dry-run` and `cargo publish`.
6. Nothing publishes from a laptop; no crates.io token is stored anywhere, in this repository or its secrets.
7. Publishing uses crates.io trusted publishing: the crate's Trusted Publishing setting names owner `Calhooon`, repository `bsv-wallet-toolbox-rs`, workflow `release.yml`, no environment.
8. A failed release job publishes nothing; fix through a PR, then the owner moves the tag to the fixed commit, or tags the next patch.
9. A published version is never re-published; a bad release is yanked on crates.io and superseded by the next patch.
10. Without the trusted-publishing setting on crates.io the publish step fails closed.
11. The mutation run (`mutants.yml`, dispatched once before a tag) and the `semver` check are steps of a release, not of a pull request.

## The two lines

- `main` is the stable line, for quick fixes another project can take while the programme runs; its tags are plain `vX.Y.Z`.
- `beta` is the programme's line (epic #80); its tags are `vX.Y.Z-beta.N` or `vX.Y.Z-beta.N.M`, published as prereleases on crates.io (semver) and on GitHub. `beta.N` carried the number of the bsv-rs prerelease the line pinned while it pinned one exactly (through `=0.9.0-beta.10`); the line now requires `bsv-rs` `"0.10"` from the registry, so `N` is the line's own count. `beta.N.M` is a later prerelease on the same `N`, which semver orders after `beta.N` and before `beta.N+1`.
- Both are protected with the same rules; each requires the checks its own `ci.yml` runs (step 2), and `main` takes beta's five when beta merges into it. `ci.yml` runs on pull requests and pushes into either, and on beta's merge-queue groups (`merge_group`).
- `main` takes a change only for an emergency, and ends at the cut of 0.14.0.
- `beta` merges into `main` at the cut of 0.14.0, when the milestone [0.14.0, the one line](https://github.com/Calhooon/bsv-wallet-toolbox-rs/milestone/8) is closed. Its exit: a host on 0.13.10 moves to 0.14.0 and loses no fix, its store opens with no manual step, and `main` is the only line. The door's speed and the memory of receiving a 10 MB bundle are measured once before it (#910, #908). This is the owner's word of 2026-12-22; it replaces his word of 2026-10-27, which made the merge wait on every row of a scoreboard this repository no longer keeps (as it last stood: `git show c2cf9c92:docs/NORTH-STAR.md`). After the cut there is one line, `main`.
- The release check refuses a plain tag on a commit beta holds but main does not, a beta tag on a commit beta does not hold, a tag that differs from `Cargo.toml`, and any other prerelease shape (`-rc.N`, a third part after `-beta.N.M`, a part with a leading zero, and the like); it takes `-beta.N` and `-beta.N.M` alike as beta's.
- A tag of any kind is the owner's word.

The order at the cut is the rows of [#910](https://github.com/Calhooon/bsv-wallet-toolbox-rs/issues/910): the release commit rehearsed in CI a day early, the merge, the tag, and every consumer moved the same week. The mutation run and the `semver` check are steps of a release, not of a pull request.

Rollback is the previous pin: the CLI returns to the version it pinned before, and the toolbox supersedes the bad version with the next patch (step 9).

Who holds each word: the owner tags; the captain lands PRs into `main` and `beta`; the stack keeper holds the line (a beta tag is never admitted to the stack's line).
