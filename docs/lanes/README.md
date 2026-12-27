# Lanes

A lane is one issue, worked in its own worktree on a branch from `origin/beta`; the captain lands it by a pull request into `beta`. The rules every brief assumes:

1. **Where you work.** The worktree cca gives you, on branch `lane/<name>` from `origin/beta` (never `main`). `CARGO_TARGET_DIR` as cca set it under `~/bsv/targets/`, never inside the checkout and never a literal `/tmp`; scratch in a folder of your lane's own name under `$TMPDIR`, which every lane on the host shares. Never the repository's own checkout, never a secrets file, never `~/vault/`. Never `cargo install` into `~/.cargo/bin`: a tool goes under `~/bsv/targets/<tool>-tools` with `cargo install --root`, first on your `PATH`.
2. **The proof.** Every claim in the report comes with its command and the last lines of its output. A test you did not run is not a test. A fix's test fails without the fix: show it.
3. **No network except reads.** Fetching crates, `git fetch`, reading a page. No POST, no publish, no GitHub write, no explorer call from a test (tests use `MockWalletServices` and `mockito`). Nothing is signed, broadcast or paid.
4. **One concern per pull request.** A refactor never carries a behaviour change; a behaviour change changes its fixture in its own commit. Only the lane the brief names edits `Cargo.toml` or a lock; a move of `bsv-rs` moves `fuzz/Cargo.toml` with it.
5. **Before you hand over,** on the tree rebased onto `origin/beta`, with `RUSTFLAGS=-Dwarnings` as the checks set it (the build of the tests then catches what Clippy does not see in the files gated on `bench-support`), each `cargo test` with rule 10's prefix:

   ```bash
   cargo fmt --all -- --check
   python3 -B tools/changelog check
   cargo clippy --all-targets --features sqlite,remote -- -D warnings
   cargo clippy --all-targets --no-default-features --features remote -- -D warnings
   cargo clippy --all-targets --no-default-features --features sqlite -- -D warnings
   cargo clippy --all-targets --all-features -- -D warnings
   RUSTDOCFLAGS=-Dwarnings cargo doc --no-deps --features sqlite,remote
   cargo test --lib --features sqlite,remote
   cargo test --test '*' --features sqlite,remote,bench-support   # the vectors and the fixtures among them
   cargo test --lib --tests --no-default-features --features remote
   ```

6. **Never push, never a pull request, never a tag, never `git stash`.** Commit on your lane branch; the captain lands. A public API shape, the schema, a pin, a version: the owner's word; stop and say so, do the rest.
7. **Public text.** No hostname of a deployment, no token shape, no account id. Where this crate differs from the reference, say what this crate does and that it differs, with the reference's file; never what another implementation does. When behaviour or the public surface changes: one new file under `changelog.d/` (`tools/changelog name <slug>` prints its path, `changelog.d/README.md` its form), never an edit of `CHANGELOG.md`.
8. **The report** opens with `REPORT: STATUS done|blocked|walled`, then your commits, what you ran, what you did not run and why, and what the captain must do at landing.
9. **Bounds.** The brief's limit is the limit; past it, `STATUS blocked` with what remains and what is committed.
10. **Test isolation.** Every `cargo test` runs as `env HTTP_PROXY=http://127.0.0.1:9 HTTPS_PROXY=http://127.0.0.1:9 ALL_PROXY=http://127.0.0.1:9 NO_PROXY=127.0.0.1,localhost,::1 no_proxy=127.0.0.1,localhost,::1 cargo test ...`, so nothing reaches a provider while the loopback mock servers stay reachable (without the two `NO_PROXY` variables every test against a local mock fails). Never set the proxy variables for `git` or `gh`. Run `cargo fetch` once without them: the prefix also proxies cargo's index fetch. A `cargo test` that prints no `Compiling` line for a tree you just changed ran another worktree's binary and is not a run.
