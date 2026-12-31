### Fixed

- A later word of a service no longer takes back that it said it has a payment.
  Where a refusal, a double spend or an "unknown" follows a service's `seen` or
  `accepted`, the first word is kept with its time and holds the payment as it
  did: `abortAction` stays refused, a received payment stays spendable, and the
  status review does not end it. A checked proof of another transaction that
  spends the payment's coin ends it as before.
  - The later word is read where it was: `broadcast_records`, one row a service,
    its latest word, and `sent_standing` for one that was pushed or answered a
    post. What a send leaves out goes by it: a parent the service now says it
    lacks is still sent with its child. No schema: the kept word is a row of
    `broadcast_seen` under `kept:<service>`, for a host that reads the table.
    A word written over by an earlier version is not restored.
  - A block that held a payment of the wallet's own and left the chain is kept
    as a node's word of it, as a received one's is: `sent_standing` reads it as
    seen by a node, and an abort is refused. It is offered again as before.
  - A `DOUBLE_SPEND_ATTEMPTED` that an event stream pushes (and
    `mark_transaction_rejected_by` with `double_spend`) is kept on the post
    record as the same word in a post's answer is: `abortAction` is refused
    until that service answers a later post, out alone, that it does not keep
    the payment.
  - A received payment that a service accepted and then refused, with no node's
    word, waits for a node's word or its proof: `sending`, in no balance, holding
    none of the wallet's coins. It is offered again until eight offers were refused,
    and then posted no more; an offer that no broadcaster answered counts for none.
  - New: `BroadcastStatus::says_it_is_held`.
