# The toolbox north star

## Who it is for

Our own hosts (the wallet CLI, the Cloudflare wallet server and its operator tool, a game's wallet daemons), and through them a person paying or being paid.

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

Two GitHub milestones: [0.14.0, the one line](https://github.com/Calhooon/bsv-wallet-toolbox-rs/milestone/8), then [After 0.14.0](https://github.com/Calhooon/bsv-wallet-toolbox-rs/milestone/11).
Nothing else on this page orders work.

## What needs the owner's word

- A migration that rewrites rows in a store.
- A spend from a wallet.
- Deleting data.
