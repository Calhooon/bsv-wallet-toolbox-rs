### Fixed

- `listActions` over a remote store (`StorageClient`) answers when an action on
  the page has no txid yet, as an unsigned one has none: a txid that is empty,
  null or absent is read as 64 zeros, what a local store's list answers for
  such an action (#1004). A text that is no txid is still refused.
  - Of the rows of `find_outputs` and of a sync chunk, an output whose txid is
    null or absent reads as one with an empty txid, and of a sync chunk and
    `find_transactions` a transaction whose txid is empty reads as one with
    none: what a local store answers of each.
  - What a store of this crate sends does not change.
