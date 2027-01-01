### Changed

- The other coins of a payment that a competing transaction's checked proof has beaten come back in the write that ends it, on that same proof (#989). They are listed, in the balance and spendable when that write commits, and no service is asked about them, then or later. Before, they were held until an explorer listed them as unspent, at the Monitor's next pass of the re-check, ten minutes later; while no explorer answered they stayed held.
  - It is so on each road of that end: a stranger's transaction that a broadcaster named, a payment received with its proof or proven later, and a payment of this wallet that had failed and is completed by its proof. What is built on the ended payment ends with it, as before, and gives its other coins back the same way.
  - What does not come back so:
    - a coin that the proof spends: it stays closed;
    - a coin that another payment of this store spends, one that stands: it is that one's;
    - a coin that a transaction which ended here, or a stranger's the store knows, spends too, with no checked proof that it can never be mined: it may still be mined, so the coin waits for the re-check, as before. One given up before it was ever sent is among them, since its caller may hold its bytes;
    - any coin while the store holds bytes of a transaction that it cannot read: it does not then know all that is spent, and the re-check asks, as before.
  - Unchanged: a payment that ended on anything less than such a proof (a broadcaster's refusal, a host's retire), whose coins wait for the re-check; an abort, which gives its payment's coins back itself; what ends a payment; and the depth a proof must have.
  - `RetireOutcome::Retired`: `restored` counts the inputs given back on a competitor's proof, and `kept` those still held. `retire_undeliverable_txid`, which a host calls, retires on no such proof and restores none, as before.
