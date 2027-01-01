### Fixed

- **A sync stores a transaction's bytes only if they hash to its txid (#977).**
  - `process_sync_chunk` stores an action's or a request's row whose bytes do not hash to its txid with every other column as the chunk gives it and its bytes empty. Nothing is read from those bytes: no input is recorded and no proof is judged by them. The rest of the chunk is stored, and the chunk is answered with the counts and the offsets of any other. The log names each such row by its txid and its table, the marker `sync_row_bytes_not_its_own`; the wire has no field for it.
  - The right copy a row holds stays, where a chunk brings other bytes for it and where it brings none.
  - A proof's row is stored only where its path proves its own bytes: one with other bytes is left out, its transaction stands `unproven`, and the store asks for its proof.
  - A transaction left so with no right copy in any row is one whose bytes cannot be read: a coin it may spend is not given back while it stands, it is not posted, and the unfail task asks the services for its bytes and keeps those that hash.
  - `get_sync_chunk` sends each proof, action and request with the bytes that hash to its txid, from whichever of its rows holds them, and with none where no row does. An action whose own row holds no bytes, and whose proof's row does, is sent with them. An action that names no txid is sent as it stands.
  - The review of what waits over a failed payment reads what an action spends from the action's own bytes, and from the coins it holds where no row has them. The copy a proof is judged by, and the copy an ended or a proven payment's inputs are read from, are found whichever way a row spells the txid, in capitals or in small letters.
  - This crate differs from the reference here (`storage/methods/getSyncChunk.ts`, `processSyncChunk` and the entities' `mergeNew` and `mergeExisting`).
