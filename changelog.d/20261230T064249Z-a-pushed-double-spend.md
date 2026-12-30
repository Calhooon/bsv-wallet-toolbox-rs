### Changed

- A `DOUBLE_SPEND_ATTEMPTED` that an event stream pushes is `doubleSpend` in the
  broadcast memory, as the same word in a post's answer is, where it read
  `rejected`; `mark_transaction_rejected_by` with `double_spend` keeps the same
  word. A pushed `REJECTED` is `rejected`, with code 466 too.
