### Hosts

- A retire whose alive check could not be settled answers `Error::RetireUnsettled { txid, why }` (new): nothing is retired, ask again. Match on it to leave the payment to the next pass; a fault of the store is another variant.
  - It is answered where a status source or the header service did not answer, where the store lacks the payment's bytes, and where a node holds it as an orphan; by `StorageSqlx::retire_undeliverable_txid`, `retire_poisoned_chain`, `retire_poisoned_chain_from`, `retire_judged_chain` and `raise_if_held`. A host that matched `Error::ServiceError` there matches this one. `txid` is the payment asked about, for a chain its root; `why` is for a log.
  - The text a log shows begins `Service error: ` and ends `nothing retired, ask again`, and at the wallet's boundary the error is a fault of the family `Service`. `Error` is `#[non_exhaustive]`, so no `match` gains an arm it must name; `RetireOutcome` has the values it had.
  - Where a status source has a chain's root and no header service answers for a stored transaction that spends its coin, the three chain calls answer the outcome `PoisonOutcome::Held`, and `raise_if_held` answers `false`: nothing is retired.
  - These are calls on a local store. The storage wire has none of them, and its form does not change.
