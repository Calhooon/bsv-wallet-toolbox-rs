### Fixed

- A success reported for a received payment that has ended, or a pushed word that a node has it, brings the payment back whole, or changes nothing where a checked proof of another transaction has beaten it (#992). No request is asked about for ever beside rows that have all ended.
  - It stands as the same payment would, first presented with that word, at the store's `received_take`. On a node's word it is taken: its row `unproven`, its request `unmined` and on the schedule of a taken payment, its coins counted. On a broadcaster's receipt of its bytes, or a success that names no broadcaster, it is held (`sending`), in no balance, and the status sources are asked about it. The record of its end goes.
  - It gains no new round of posts. One that ended because its eight offers were refused is offered no more: held again, it ends again where every status source says it is absent, and is taken where one has it. One whose post failed before that has the offers it had left.
  - Beaten by a checked proof, as deep as the store asks or not yet, every row stays as it is, and the word is a note on its request (`takeNotCounted`). The unfail pass reads the same rule: it brings back no received payment that a checked proof not yet at that depth has beaten.
  - A received payment none of whose stored bytes hash to its txid stays ended, with its request (`takeNotRecovered`), on a word and in the unfail pass.
  - Where the store also holds a row of the wallet's own of that transaction, and that row comes back, the received one stays ended, so an output is counted once.
  - A store that an earlier version left with such a request waiting beside the ended row: the next such word brings the payment back. Nothing else is written there.
