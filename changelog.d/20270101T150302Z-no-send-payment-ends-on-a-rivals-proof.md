### Changed

- A payment signed with `noSend` ends on a competing transaction's checked proof as any other payment does (#989). Its caller holds its bytes, and they can never be mined. In the write that stores that proof the payment reads `failed` and its request `doubleSpend`, what is built on it ends with it, the coin the proof spends stays closed, and its other coins are listed, in the balance and spendable, with no service asked about them.
  - `sent_standing` then answers of it what it answers of any payment such a proof has ended: ended by a proven rival, which it names, and a second payment is safe (`PayAgain`). `abortAction` refuses it, since it has ended, and its coins need no abort.
  - Unchanged: one that no proven transaction competes with keeps its coins until its caller aborts it, however long that is; one that is `completed`, or that a completed one is built on, stands.
