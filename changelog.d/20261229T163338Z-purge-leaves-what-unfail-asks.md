### Fixed

- The purge no longer deletes the request of a failed payment that the `unfail` task may still ask about (#1097). The task asks about twenty payments a pass, so in a store with more than twenty old ones the purge deleted the others' requests unasked, and one that was mined after all stayed `failed` with its change closed. The request of a failed payment is now kept, however old, for as long as the task may ask about it: one that reads `invalid` beside a `failed` transaction, or `doubleSpend`. The purge and `purgeData` still delete at their age one that reads `invalid` beside a `completed` transaction.
  - Hosts: a purge that was kept off for this can be turned on. A request an earlier version deleted does not come back.
