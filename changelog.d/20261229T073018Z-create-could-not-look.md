### Fixed

- `createAction` answers a header service that could not be reached as a fault,
  no longer as a refused argument (#1091). Where a merkle root of the caller's
  `inputBEEF`, or of the bundle the call assembles, could not be looked up, a
  caller of the `Wallet` receives `TransportFault` with its status and detail
  where the chain tracker gives one, and a `WalletFault` of the `Service` family
  otherwise; it was a `WalletRefusal` of class `InvalidParameter`. A caller of
  the storage receives `SdkError` or `ServiceError` where it was
  `ValidationError`. Nothing is written and no coin is taken, so a host may make
  the same call again, unchanged, after a wait. A root the headers refuse is
  still the refusal it was, its text unchanged. This answer is this crate's own:
  it differs here from the reference (`storage/methods/createAction.ts`).
  One case is not covered: an unproven coin whose ancestor's bytes and proof are
  only in its stored bundle is still answered `Unspendable coin` while the
  header service does not answer.
