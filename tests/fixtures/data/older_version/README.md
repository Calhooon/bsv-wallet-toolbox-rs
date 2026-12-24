# Stores an older version wrote to

Each `.sql` is the `.dump` of a store after the published
`bsv-wallet-toolbox-rs` 0.13.10, built from crates.io, wrote to it
(`tests/older_version_writes_tests.rs` reads them, #967). In each, this line
made the store first: one received coin of 9500 satoshis, for the root key
`11` repeated 32 times. Nothing else was edited.

- `payments.sql`: 0.13.10 opened it, paid X (1000 satoshis, `noSend`) from the
  coin, aborted X, and paid Y (3000 satoshis, `noSend`) from the same coin.
- `pull.sql`: 0.13.10 made an action on a second store of the wallet and synced
  it here not signed, signed it there, and, after this line had opened this
  store again, synced it here a second time: the bytes went into the row that
  was there, under the other store's stamp, and came with a new request.
- `aborted.sql`: this line paid X (1000 satoshis, `noSend`) from the coin,
  aborted X, paid Y (3000 satoshis, `noSend`) from the same coin, and saw X on
  the network. 0.13.10 then aborted Y, which opened the coin.
