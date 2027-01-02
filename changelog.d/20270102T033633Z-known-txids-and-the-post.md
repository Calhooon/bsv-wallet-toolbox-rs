### Fixed

- **A payment under `knownTxids` is posted whole, and every transaction its post carries has its record (#1033, #991).** `knownTxids` says what the caller of `createAction` already holds. It names those transactions by txid alone in the caller's answer, and has no other effect, over this crate's own store (`StorageSqlx`, alone or under `WalletStorageManager`) and over a remote one, for an action signed in the call or by `signAction`:
  - What goes to a broadcaster carries the bytes of every source and its ancestry up to the proven ones, each with its proof, whatever `knownTxids` names: the bytes an action with no option posts.
  - Each transaction the post carries whole with no proof is written as leaving ahead of the post, one that `knownTxids` names and the action itself among them. `abortAction`, `post_record` and the recovery after a cut read that record.
  - What a host does: nothing. A store of a host's own that signs in its `create_action_at_door` is called without `knownTxids`, and the wallet trims the caller's answer.
