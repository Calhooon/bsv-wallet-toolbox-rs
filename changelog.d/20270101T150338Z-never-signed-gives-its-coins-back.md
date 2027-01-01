### Changed

- An action that was never signed and ends because what it is built on ended gives its other coins back in the write that ends it (#989). They are listed, in the balance and spendable when that write commits, and no service is asked about them, then or later.
  - It is so on each road that ends the payment it is built on: `abortAction`, a broadcaster's refusal, a host's retire, the retires of a chain, a competing transaction's checked proof, the end of a received payment nobody took, the internalize door's refusal, and the status review.
  - Never signed is read from the action's own row, in that write: it reads `unsigned` and holds no txid, no bytes and no proof. Signing writes the txid and the bytes before the call answers or anything is posted, and an action that has ended is not signed any more.
  - What does not come back so, and waits for the re-check or stays closed, as before:
    - the coins of one that was signed: made with `noSend`, queued, or posted;
    - a coin that another payment of this store spends, one that stands: it is that one's;
    - a coin that a checked proof spends; one that a payment which ended here spends too, with no checked proof that it can never be mined; and any coin while the store holds bytes of a transaction that it cannot read;
    - the coins of an action that a sync ends: the other store may have signed it.
  - `abortAction` of the ended action is refused by its status, as before, and has nothing left to free.
  - `RetireOutcome::Retired` and `PoisonReport`: `restored` (and `restored_sats`) count these coins too.
