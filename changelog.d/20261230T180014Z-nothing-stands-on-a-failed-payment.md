### Fixed

- Nothing built on a payment that is `failed` in this wallet is signed, handed to a caller, queued or posted, whatever the options of the call.
  - `createAction` and `signAction` answer `Error::FailedAncestor`, which names the failed payment, with nothing written and no coin held: with `noSend`, `signAndProcess: false`, `acceptDelayedBroadcast` or `sendWith`, for a coin named in `inputs` and for one that must be spent (where the store has a record that withholds that one, the refusal names the coin, as before). A later `sendWith` of such an action answers the same.
  - The pick leaves such a coin out, whether or not the store has a record that withholds it, and pays from a good one. Where the good coins do not cover the action the answer is `InsufficientFunds`.
  - A payment with a proof needs nothing of what it was built on, so its change is spent as any other. No other word outranks `failed`: neither a broadcaster's `mined` nor a `completed` row with no proof.
  - What a host sees of an action an earlier version left waiting, unsigned or queued to be sent, on a failed payment: the next status review ends it (`failed`) and frees its other coins, unless something `completed` stands between the two: then it waits for that one's proof. One made with `noSend` stays, neither signed nor sent, until the host aborts it.
