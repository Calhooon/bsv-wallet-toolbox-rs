### Added

- `MonitorStorage::hear_pushed_word(txid, provider, said)`: a status that a
  broadcaster pushed, whole: its word, its reason text, its code and the
  transactions it named. The record of what each service said of a sent payment
  keeps it (a refusal a second after the take, a take after a cancel), where the
  service is on that record. A pushed word that changes no status is written
  only where it is of another kind than that service's last word, and at most
  eight times for one service and one payment, however many are pushed; the
  eighth write says that more came than are kept (`moreCame`). The eight do not
  cover a pushed refusal, which writes its note on the request's history each
  time, as before; and they are of one store's own writes: a sync that brings a
  newer copy of the history brings that copy's count with it. It keeps too that a service which has the payment on
  record answers the proof pass "I do not have it", from the status answer that
  pass already asked for. Neither moves the request's `updated_at`, and neither
  changes a status.
- Hosts: a host that feeds pushed statuses by itself calls it with
  `ArcadeStatusEvent::said()` for every word, in place of
  `mark_transaction_seen_on_network_by` and `mark_transaction_rejected_by`.
  `ArcadeEventsTask::apply_event` does so already. The default calls those two,
  so a storage of the host's own is as it was.
