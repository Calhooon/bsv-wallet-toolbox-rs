### Fixed

- The broadcast memory keeps one row a service for a transaction, under the
  name of its place in the list (`TaalArcBeef`, `GorillaPoolArcBeef`,
  `WhatsOnChain`), whichever name a word comes by (`arcTaal`, `arcGorillaPool`,
  `WoC`). A send, the proof pass's schedule, `broadcast_records` and the record
  of why a payment ended read one word a service.
  - Rows an earlier build wrote under the other name stay as they are and are
    read as that service's: in the order they were heard, through the ladder. A
    kept word under either name still holds its payment.
  - `broadcast_records`, `broadcast_status_of`, `broadcast_seen_for` and
    `record_broadcast_status` take a service by any of its names and answer under
    the one. A host that reads the table itself finds new rows under that name
    alone. No schema, and no stored row is rewritten.
