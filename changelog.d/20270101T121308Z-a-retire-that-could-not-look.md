### Fixed

- A retire that could not look ends nothing. Where a status source has a payment that a host retires, and the store holds another transaction that spends its coin, whose proof no header service answers for, `StorageSqlx::retire_undeliverable_txid` writes nothing of the payment's state, notes why on its request and answers `Error::RetireUnsettled`, as where a status source did not answer: ask again. Once the header service answers, the next call ends the payment where that proof stands and answers `Alive` where it does not.
  - The same where the store lacks the bytes of a payment of that txid that failed before, which the source's word would bring back.
  - The text of that error is now `whether <txid> is alive could not be settled (a status or a header service did not answer, or the store lacks its bytes): nothing retired, ask again`, for each of these; `retire_poisoned_chain`, `retire_judged_chain` and `raise_if_held` answer it where a status source did not answer.
