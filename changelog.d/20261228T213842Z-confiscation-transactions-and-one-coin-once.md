### Changed

- A confiscation transaction (one whose first output script the key library reads as that) is taken with its proof, and not judged without it. A node takes one only from a list it holds, and this wallet does not hold that list. Each refusal below is a "not judged", never "invalid": nothing is stored and nothing is ended, and the same transaction presented with its proof is taken as any proven payment is.
  - UNPROVEN, `internalizeAction` refuses it, over a local store and a remote one, and `createAction` refuses it as a transaction of the caller's `inputBEEF`. The text, after the offset, the input and the txid: `input 0 not judged: this is a confiscation transaction, valid only on the node's confiscation whitelist.`
  - ITS COIN, spent by an unproven transaction fewer than 1,000 blocks after the block that holds it, is refused at the same places with the same sentence, the input named being the one that spends the coin. From the 1,000th block on it is taken. With no mining tip to count from the call is held: `the supplied mining context could not answer ConfiscationMaturity`.
  - A client of a remote store reads that refusal as itself (`SpendRefusal::NotJudged`, `NotJudgedCause::Confiscation`).
  - The wallet's own signing leaves both to the node.
  - A PROVEN payment of this kind is counted, listed and offered to an action as every proven payment is, within the 1,000 blocks too: the node answers a spend that comes before them.
  - ITS PROOF TAKEN BACK (a reorganisation), it stays counted, and no action reaches its coin until it is proven again, under `underReceivedRule` neither: `Payment held: <txid> ... Its coin can be spent once its proof is checked`.
- One coin is spent once in a bundle: an unproven transaction that spends a coin another transaction of the bundle spends, proven or not, is refused, in any order, and also where the bundle names the coin's maker by its txid alone. A proven spender has the coin; of two unproven ones, the first. The refusal is `the parent has no unspent output at vout <n>`, at the input that spends it second, and nothing is written.
  - The doors: `internalizeAction`, over a local store and a remote one, and `createAction`, for its caller's `inputBEEF` together with what the store adds to it, and alone where the store adds nothing.
  - A transaction is proven here where the path its entry names holds its txid; an entry that names a path of other transactions is an unproven spender.
- Nothing proven moves: no answer about a transaction with its proof changes.
