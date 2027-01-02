### Fixed

- An output that a backup took before its action was signed has its outpoint
  once the action is (#1001). `listOutputs` on the backup answers the
  transaction's txid, with locking scripts and with entire transactions, as the
  first store does, and a backup made the active store spends the coin.
  - A sync writes the `txid` of an output's row that has none: its
    transaction's. A row that names a txid keeps it, whichever row is the newer,
    and the row's `updated_at` does not move.
  - A store that holds such rows is put right once, at its first opening by this
    version, before a call is served; one log line says how many rows were
    written. No host has to do anything. A store with no such row is read once
    and waits for no other process.
  - Where an earlier version syncs into a store after that opening,
    `StorageSqlx::index_inputs_again` looks for such rows again.
