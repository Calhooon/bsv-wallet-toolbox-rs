### Fixed

- The write that ends a payment ends the words by which services had it. On every
  road, a sync's too, the kept words (`kept:<service>`) go and every other row of
  `broadcast_seen` about it reads `rejected`, in that write. A service's `mined`
  goes with the others unless the store holds a checked proof of the payment: an
  ended payment read as one a node has (`received_standing`,
  `broadcast_seen_any`), and a send left it out.
  The abort of a payment never sent, the status review, the end of a received
  payment nobody took, a received payment whose post failed and a sync left them
  for the payment itself. While another row of the same transaction stands, the
  words stay, whatever ended the first, a sync or a posted payment's abort, and
  after a broadcaster's refusal that ends no row. Nothing is written about them
  after that write, so a word pushed right behind an abort stays. A payment that is
  brought back starts with the words it then hears.
  - A `seen` or an `accepted` that is then refused is kept also where the store
    holds a kept row that does not say so: a version that knows no kept rows marks
    it `rejected` with the others.
  - Hosts: a provider's name that begins `kept:` is refused where its word is
    written to the broadcast memory, a store's or a process's
    (`InMemoryBroadcastMemory`): `InvalidArgument`, with the name in the text. A
    pushed word, a post's answer or an answer by the id under such a name leaves no
    row either.
