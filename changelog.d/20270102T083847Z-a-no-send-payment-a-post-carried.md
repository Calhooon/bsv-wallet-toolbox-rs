### Changed

- **A `noSend` payment whose bytes a post carries whole is a sent payment from the start of that post (#1024).** A payment made with `noSend` is its caller's to send. Where another payment built on it is posted, the bundle carries its bytes too, and from then on the store treats it as any payment it sent:
  - `listActions` shows it `sending` where it showed `nosend`, and `list_no_send_actions` no longer names it. This is written ahead of the post, so it reads so whatever the post is answered. Its outputs, labels and baskets stay as they were: its change is listed and counted, and given to no action until the payment is taken. Its request reads `unsent`, with a note, `noSendCarried`, that names the payment whose post carried it.
  - The Monitor offers it alone to the broadcasters, on the schedule of every waiting payment, and reads its status. One that a broadcaster takes, or a status source has, reads `unproven`, and its proof completes it.
  - `abortAction` decides it as any sent payment: refused while a broadcaster may hold it, granted after a post of it alone that every broadcaster refused, and its input is then free.
  - `sendWith` naming it alone posts it. Beside a new action its entry answers `sending` and the Monitor's next pass posts it, as for every payment already `sending`.
  - A host's own post (`host_post`) of it, or of a bundle that carries it, does the same.
  - Not changed: a `noSend` payment no post has carried (never offered, aborted at once), one that a bundle names by txid alone, one with a checked proof, and a post the store refuses, which marks nothing.
  - What a host does: nothing. One that lists its `nosend` actions to find what it has not sent yet no longer finds those that left inside another payment's post.
