### Fixed

- An output that a backup took before its action was signed has its outpoint
  once the action is (#1001). `listOutputs` on the backup answers the
  transaction's txid, with locking scripts and with entire transactions, as the
  first store does, and a backup made the active store spends the coin.
  - A sync writes the `txid` of an output's row that has none: its
    transaction's. A row that names a txid keeps it, whichever row is the newer,
    and the row's `updated_at` does not move.
  - A store that holds such rows answers the right outpoint before any sync, by
    the transaction the row belongs to, and the next sync mends them. No host
    has to do anything.
