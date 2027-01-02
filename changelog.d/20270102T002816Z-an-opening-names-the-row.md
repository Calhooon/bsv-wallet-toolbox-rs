### Fixed

- **An opening refused for a row whose `txid` is not text names the row (#1116).**
  - The first opening of a store, by `make_available` or `migrate`, reads every row of `transactions`, `proven_txs` and `proven_tx_reqs`. Where a row's `txid` is stored as bytes it answers `Error::SqlxError`, whose text ends with the table, the row's number and its column: `the txid of transactions row 3 (transaction_id) is not text`. Where there are several such rows the first one read is named, and the text says how many the three tables hold.
  - The rows the store held stay as they are. Once the named row's `txid` is text the store opens, or the next such row is named.
