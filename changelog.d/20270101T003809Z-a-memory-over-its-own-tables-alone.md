### Fixed

- `SqlxBroadcastMemory::mark_rejected` over a pool that holds none of a store's tables (`transactions`, `proven_txs`, `proof_root_checks`) ends the payment's words, a service's `mined` among them since no proof can be checked there, where it answered an error.
