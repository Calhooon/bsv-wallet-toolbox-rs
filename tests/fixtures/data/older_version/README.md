# Stores an older version wrote to

Each `.sql` is the `.dump` of a store after the published
`bsv-wallet-toolbox-rs` 0.13.10, built from crates.io, wrote to it
(`tests/older_version_writes_tests.rs` reads them, #967). In each, this line
made the store first: one received coin of 9500 satoshis (`remade.sql`: six),
for the root key `11` repeated 32 times. Nothing was edited but what is said.

- `payments.sql`: 0.13.10 opened it, paid X (1000 satoshis, `noSend`) from the
  coin, aborted X, and paid Y (3000 satoshis, `noSend`) from the same coin.
- `pull.sql`: 0.13.10 made an action on a second store of the wallet and synced
  it here not signed, signed it there, and, after this line had opened this
  store again, synced it here a second time: the bytes went into the row that
  was there, under the other store's stamp, and came with a new request.
- `aborted.sql`: this line paid X (1000 satoshis, `noSend`) from the coin,
  aborted X, paid Y (3000 satoshis, `noSend`) from the same coin, and saw X on
  the network. 0.13.10 then aborted Y, which opened the coin.
- `remade.sql`: 0.13.10 paid from one coin and this line opened the store, which
  set its marks at row 7. 0.13.10 then called `destroy()`, made the store again
  and synced back a second store of the wallet, which held a coin and a payment
  of its own beside these. Those two were stamped an hour earlier by hand in the
  second store, as if made before the first, so they come as rows 1 and 2.

Stores a second key once read (`tests/one_wallet_by_holding_tests.rs`, #1016),
each written by the published 0.13.10 alone. The owner's root key is `11`
repeated 32 times and the other's `12`, but for `second_key_once.sql`.

- `second_key_once.sql`: the published `bsv-wallet` 0.18.14 (0.13.10 under it)
  made the store, read its balance once with another key and then once with the
  folder's own. Neither holds anything, and the other key is `user_id` 1.
- `other_after.sql`: the owner received 9500 satoshis, paid 1000 (`noSend`) and
  received 9500 twice more; then one balance read with the other key.
- `other_first.sql`: the same, the other key's read made before the owner's
  first call, so the other key is `user_id` 1.
- `other_only.sql`: the store made for the owner, then one balance read with the
  other key and nothing else: its one user, `user_id` 1, is the other key.
- `two_wallets.sql`: each key received 9500 satoshis and paid 1000 (`noSend`).

Stores with a payment built on an ended one
(`tests/ended_parent_at_opening_tests.rs`), each written by the published
0.13.10 alone for the root key `11` repeated 32 times. It received FUND (20,000
satoshis, proven), paid 1,000 at once (P) and then 1,100 at once from P's change
(C), was told by a status frame of the broadcaster `arc` that the network has
seen each, received G (4,000 satoshis), and was told by the host that P is
rejected (`mark_transaction_rejected`), which in 0.13.10 ends P alone.

- `ended_parent_proven.sql`: G is proven.
- `ended_parent_waiting.sql`: G is not mined, and `arc` has seen it.
