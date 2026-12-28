# The toolbox north star

## Who it is for

Our own hosts, and through them a person paying or being paid: the wallet CLI and every daemon run from its binary, an agent fleet's operator tool that works wallets on the Cloudflare wallet server through this crate's remote client, and that server at the other end of the wire. Who builds on it, each by a check: "The road to 1.0" below.

## What winning looks like

- A payment a host accepted is never lost or counted twice, and a store opens after any upgrade with no manual step.
- The wallet's answers are the reference's (`@bsv/wallet-toolbox`), so wallets on different stacks can trade.
- Creating and receiving a payment feel instant, shown by the measured rows below.
- A change lands in minutes.

## The measured rows

Kept by hand. A row is added only for something a user feels, with its date and where it was measured.
A coin is an output the wallet can spend. p50 is the middle time of the runs; 99 of 100 runs are at or under p99.

| What | Measured | When and where |
|---|---|---|
| Create a payment (the create door), wallet of 10,000 coins | p50 5.6 ms, p99 6.1 ms | 2026-12-23, a loaded build host, `beta` before the sqlx move |
| Create from the coins a host offers: 1,000 coins, 100 offered | p50 0.78 ms | the same |
| Create from the coins a host offers: 10,000 coins, all offered | p50 7.9 ms | the same; the newer SQLite that comes with the sqlx move makes it about 12% slower |
| Peak memory of receiving a 10 MB bundle as a payment, above the caller's own copy | 46 MB (a payment of 14,000 proven inputs), 53 MB (one large transaction), 75 MB (a chain of 52,000 small ones): 4.6 to 7.5 times the bundle, and the multiple does not grow from 1 MB to 30 MB. SQLite's own memory is beside it, 22 to 55 MB | 2026-12-24, a loaded build host, `beta` on `bsv-rs` 0.11.0; `cargo bench --bench bundle_memory` ([#908](https://github.com/Calhooon/bsv-wallet-toolbox-rs/issues/908)) |
| Time to receive that 10 MB bundle | 0.34 s (one large transaction); 2.5 s (14,000 proven inputs, or the chain of 52,000) | the same |
| A small code change, from its last edit to merged | about 17 minutes: 5.5 before the push, 4 to 5 of checks, about 7 in the merge queue | 2026-12-23, a build host and GitHub's CI (#917, #918) |

## The plan

One GitHub milestone holds the next release: [0.14.0, the one line](https://github.com/Calhooon/bsv-wallet-toolbox-rs/milestone/8). An open issue with no milestone waits until after it.
Nothing else on this page orders work.

## The road to 1.0

A version of this crate is called 1.0 when these three hold. Each is a check; none is a date.

**Who must run on it** (the owner's word of 2026-12-27, read against each host's own check):

| who | how it takes this crate | the check |
|---|---|---|
| the wallet CLI ([Calhooon/bsv-wallet-cli](https://github.com/Calhooon/bsv-wallet-cli)), and every daemon run from its binary, our hosts' and the test fleets' | builds on it | the lock at its release's tag: `git show <tag>:Cargo.lock \| grep -A1 '^name = "bsv-wallet-toolbox-rs"'`. For a running daemon: `bsv-wallet --version` on its host, then the same command at `v<version>` |
| an agent fleet's operator tool (a private repository) | builds on it, the `remote` feature alone | in its checkout: `grep -A1 '^name = "bsv-wallet-toolbox-rs"' manage/Cargo.lock` |
| the Cloudflare wallet server ([Calhooon/bsv-wallet-infra-cloudflare](https://github.com/Calhooon/bsv-wallet-infra-cloudflare)) | links none of it: it serves the storage wire this crate's remote client speaks | its health route's `.build.crates` names the version production runs; one real payment by this crate's remote client through that version, recorded with the route's answer of that day |

**Every one of them on that line in production.** Each check above shows a release of the line that is to be called 1.0, and not the line before it.

**Quiet days.** A day is quiet when every row above is on that line and no issue opened against this crate that day can lose money, keys or stored data, gives a wrong answer, or breaks one of the rows above. The count starts again at such an issue, and at a release that changes an answer. It is read from this repository's issues by their opening dates. How many quiet days are enough is the owner's word at the tag.

## What needs the owner's word

- A migration that rewrites rows in a store.
- A spend from a wallet.
- Deleting data.
