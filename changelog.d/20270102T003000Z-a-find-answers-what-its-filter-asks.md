### Added

- A host's server reads the arguments of the find calls by this crate's own
  readers, beside the two for `createAction` and `listOutputs`:
  `storage::client::read_find_certificates_args`,
  `read_find_output_baskets_args`, `read_find_outputs_args`,
  `read_find_proven_tx_reqs_args` and `read_find_transactions_args` (#999).
  - The wire holds `userId`, `basketId`, `txid`, `vout` and `name` in
    `partial`. A server that reads a request straight as the trait's type loses
    them without a word and answers every row; the readers lift them, and the
    client is answered the rows a local store answers for the same call.
  - Refused with `ValidationError`, by its name: a filter the store does not
    find by, and a filter that an earlier client of this crate sends outside
    `partial`. Without it the answer would be more rows than were asked for.
  - Hosts: read `params[1]` of `findCertificatesAuth`, `findOutputBaskets` and
    `findOutputsAuth`, and `params[0]` of `findProvenTxReqs` and
    `findTransactions`, with them. The form of the wire does not change.
