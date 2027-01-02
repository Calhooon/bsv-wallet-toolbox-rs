### Fixed

- A received payment that has ended, presented again to `internalizeAction` while the checked proof of another transaction that spends its coin stands, is answered with the transaction that beat it (#1008). The answer is the one a first presentation against that proof gets: `ReceivedAnswer::Failed`, a double spend that names the other transaction, and from `Wallet::internalize_action` the review-actions refusal with the same names. No row is written and nothing is posted.
  - It is so whatever ended the payment, and after a later word that a broadcaster or a node took it, for as long as the headers carry the other's block. Over the storage wire the result has the fields it has for a first presentation (`isMerge` false, `satoshis` 0, `sendWithResults` `failed`, `notDelayedResults` `doubleSpend` with `competingTxs`).
  - Every other ended payment presented again with no proof of its own is refused by its status, as is an action of the wallet's own that failed.
