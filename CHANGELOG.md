# Changelog

## [Unreleased]

### Changed

- A payment that ends takes what was built on it with it, in the same write (#944). A coin of an ended payment does not exist, so nothing that spends one can be sent.
  - ONE FUNCTION, on every road that writes a transaction `failed`: the abort, the pass that ages out old actions, a broadcaster's fatal verdict, a retire on a competitor's checked proof or by a host, the end of a received payment nobody took, the internalize door's refusal, the review, and a sync chunk that brings a `failed` one. Each one built on it, unsigned ones included, is `failed` with its free outputs closed and its request ended. Before, some roads ended the payment alone and the others ended the rest in a later write, which a fault or a crash could cut off.
  - WHAT A BROADCASTER MAY HOLD ENDS ON EVIDENCE ALONE, whatever road asks. One rule says what is held, the one `abortAction` refuses by: a take or a proof on record, or a post that is in flight, not reported, or answered by anything short of a refusal; and a payment is held with one built on it, whose post carried it. The evidence is a checked proof, at the depth the store asks (the proof gate), of another transaction that spends a coin it spends or a coin something it is built on spends: on it everything built on the dead payment ends, held or not. A broadcaster's word, a status source that does not know it, a request that reads `invalid`, a host's word, an age or a count is none.
    - So a held payment is left by the review, a rejection, a status source's "absent", `retire_undeliverable_txid`, `retire_poisoned_chain` and `retire_poisoned_chain_from`, `retire_judged_chain`, an internalize refusal and an abort. What each says of it:
      - `abortAction` and `retire_undeliverable_txid` answer a refusal that names who is held and why.
      - The retires of a chain answer `PoisonOutcome::Held`, or name each one left and why in the report (`left`).
      - A broadcaster's refusal answers `false` and is noted in the request's history (`broadcasterRefusalHint`).
      - The end of a received payment nobody took writes in the history when it was asked (`offers`, `endAskedAt`), not why it was left.
      - The internalize door's refusal, the pass that ages out old actions, the review and a sync chunk write no reason a host can read: at most a line in the log. The review's first check puts the request back to work, and that status is what shows; its answer does not name the payment.
    - A payment a `completed` one is built on is held, whether this store checked that one's proof or not. Before, `abortAction` of one that reads `nosend`, `unprocessed`, `nonfinal` or `unfail` ended it and freed its coins where the store knew the `completed` one by its bytes alone; of a `sending` one the refusal is now the typed one, as of every held payment.
    - A payment that was sent (`sending` or `unproven`) and that the evidence has beaten is ended by `abortAction` and by `retire_undeliverable_txid` whatever a broadcaster said of it, with everything built on it in the same write. Before, both refused, and no pass ended it. This differs from the reference's `StorageProvider.ts` (`abortAction`).
    - One that reads `nosend`, `unprocessed`, `nonfinal` or `unfail` with a take on record is refused by `retire_undeliverable_txid`, beaten or not, as before; the retire of its chain ends a beaten one.
    - The coin that proof spends is marked lost (`spent-proven`) in the write that ends the payment, on every road: it is not given back by that end, nor later on an explorer's word.
    - A status source's word raises no beaten payment, itself beaten or through what it is built on, whichever road hears it, and an old one keeps no beaten line standing in the review.
    - What nobody holds ends with what it is built on; one that is held stands, its change withheld from every new action, until its own proof (which raises what it is built on with it) or a competitor's.
    - An `invalid` request beside a payment that is held goes back to work: `unmined`, its proof asked for, where a take is on record; `unsent`, to be offered again, where none is.
    - Where one of the line is `completed`, none built on the ended one is ended. The monitor's review asks no status source about a descendant.
    - A limit: a host that posts by the services alone, with neither `host_post` nor a store set on them, leaves no record, and such a payment is not known to be held. A sync chunk that brings a payment `failed` is still copied.
  - A request that reads `doubleSpend` keeps the word; before, most of these ends wrote `invalid` over it.
  - `abortAction` of a broadcast payment: a fault while what is built on it ends is the call's error, with nothing written. Before, the call answered `aborted` and the rest was left to the monitor. The abort may be asked again.
  - No coin is freed that was not before: the coins the ended ones held from outside are asked after once the write is committed, as they were. Where the proof of one built on them comes while they are asked after, they are not given back.
- The send-waiting pass ends a request that waits beside a transaction already `failed`, in one write, with the note `endedWithItsTransaction` and the result `failed`; it does not meet it again (#944). Before, the request was read on every pass for ever.
- A payment the send-waiting pass does not offer because one it is built on has ended says so once in its request's history, the note `notOfferedOverEnded` with the `ancestor` (#944). Before, it was passed over in silence.
- A host retires exactly the set it judged (#1027). New: `StorageSqlx::retire_judged_chain`. It reads the set again in the write that retires it, and where that holds a transaction the host did not name, one built since the listing, nothing is retired and the answer is `Error::ChainNotJudged { root, others }`: list again, judge again. `retire_poisoned_chain` and `retire_poisoned_chain_from` read the set themselves, as they did.
  - A member a broadcaster may hold is LEFT, named or not, and the answer says which and why: `PoisonReport::left`, a list of the new `LeftTx { txid, transaction_id, why }`, on a dry run too. Where the root itself is held, or held through one built on it, nothing is retired and the outcome is the new `PoisonOutcome::Held`. A host that matches on `PoisonOutcome` adds the arm; one that builds a `PoisonReport` adds the field.
  - What a host writes:
    1. `let listed = store.retire_poisoned_chain_from(&services, &txid, "invalid", false, minutes).await?;`
    2. judge `listed.chain`
    3. `store.retire_judged_chain(&services, &listed.root, "invalid", &listed.chain).await?;`
  - New: `StorageSqlx::raise_if_held(&services, &txid)`: what a retire's real run writes for a root a status source holds (the source's word applied as every take is: the request `unmined`, the row `unproven`, one the wallet gave up taken back with its coins), as a call of its own that retires nothing. It answers `true` where that was applied. Where the word is refused or cannot be judged (a competitor's proof short of the depth, a header service that does not answer, no bytes held) it answers `false` and no word of the source is recorded.
  - The retire of a chain whose root a status source holds, where that word is not applied, retires nothing and answers `Held` with the root in `left`; it answered `Alive` and recorded the word, which refused every later abort. A dry run records no word of the root, and the climb (`poisoned_root_of`) records one of a parent only where it can be applied.
- A host may let a storage server take a fee from an action, up to a limit it names (#1006). `WalletOptions::max_server_fee` is the most satoshis a server may take from one action as an output of its own; it is `None` by default, and then no server fee is taken, as before. No call changes shape.
  - With the limit set, an output the server added is signed only where it carries the storage's mark (provided by `storage`, with the purpose `storage-commission`), the draft holds one of it, and its amount is at or under the limit. Every other added output is refused, as before. It is no part of the miner's fee, which keeps its own limits beside it.
  - The refusal is typed. An added output answers `Error::DraftRefused` with `DraftRefusal::AddedOutput { vout, satoshis, mark, limit }`: what the server asked, how it marked it (`OutputMark`: `ServerFee`, `SecondServerFee`, `Change`, `Other`) and the host's limit. An output asked for that is not in the draft answers `DraftRefusal::MissingOutputs`. `DraftRefusal::from_message` reads both back, and the error says the action is released only where the store rolled it back or its abort answered that it aborted. Before, both were an internal fault of the text `GHSA-36f9-7rg5-cpf8: storage injected ...`, which at the door that signs in the call said released whatever the abort answered (a row of #983).
  - What the action paid: `listActions` counts the server's fee in the action's amount, beside the payment and the miner's fee, and the action's outputs hold it under its mark (`find_outputs`: `provided_by`, `purpose`). The spending permission asked before the action is built counts the outputs the caller asked for, as before.
  - What a host does: nothing, unless its server charges: then it sets `max_server_fee`. One that writes `WalletOptions` out field by field adds the field or `..Default::default()`, and one that matched the text `GHSA-36f9-7rg5-cpf8` reads the refusal instead.
  - This differs from the reference's `signer/methods/buildSignableTransaction.ts`.
- `createAction` checks a store's draft before it signs it, one way for every store, local or remote (#1014). THE RULE: the wallet signs only what it can derive again from the caller's own request and its own keys; everything else in a draft is held to a limit the wallet computes itself. The outputs are checked as before.
  - The version and the lock time are the request's, 1 and 0 where it names none.
  - A draft is read once, into one order: its inputs are numbered (`vin`) from 0 and its outputs (`vout`) from 0, none missing and none twice, whatever the order of its arrays. The check, the unsigned bytes and the signer read that. The request's inputs are the first, in its order; what follows is the store's addition, which the wallet signs, whatever `providedBy` says of it. An outpoint is spent once. A draft that is not so is refused (`InputNumber`, `OutputNumber`, `Input`, `SpentTwice`).
  - With `randomizeOutputs: false` the outputs the request asks for are the draft's first, in its order (`OutputOrder`). Otherwise each is in the draft once, at any place.
  - The value and the locking script of every input, the wallet's own coins and the caller's inputs, are read from its source transaction's bytes, whose hash is the outpoint's txid: beside the draft's input, in its BEEF, or in the caller's `inputBEEF`. The fee and the signature use those, never what the draft states. Where none are in hand the draft is refused and the refusal names the outpoint (`DraftRefusal::Source`).
  - The fee, the inputs' values less every output's, is not negative and at most `ceil(size * max_fee_rate / 1000) + max_fee_extra`, the size the wallet's own figure. A transaction wholly the caller's own, every input unlocked by the caller and nothing added, keeps the fee the caller gave it.
  - Three limits, fields of `WalletOptions` and the host's to set: `max_fee_rate` (500 satoshis per 1,000 bytes), `max_fee_extra` (100 satoshis) and `max_change_outputs` (1,000). There is no limit on the count of inputs.
  - A refused draft is the new `Error::DraftRefused`, class `InvalidOperation`: `Draft refused: the fee 1240 is above the limit 196 for 191 bytes; the action is released`. Nothing is signed. It says the action is released only where the store rolled it back or its abort answered `aborted: true`, and otherwise names the action. `DraftRefusal::from_message` gives a host behind `WalletInterface` the check, the figure and the limit.
  - A deferred `createAction` whose draft cannot be built or handed back, for any reason (an `inputBeef` that cannot be read among them), releases the action and keeps nothing of it; it left it reserved.
  - `createAction`'s answer carries `sourceTransaction` beside every input whose source is not in the answer's BEEF: left out by `returnTXIDOnly` or `knownTxids`, or named in the caller's `inputBEEF` by its txid with its merkle path. A field the wire already had.
  - What a host does: nothing, unless it writes `WalletOptions` out field by field (add the three, or `..Default::default()`), its store charges above 500 satoshis per 1,000 bytes, or its default basket asks for more than 500 outputs (`number_of_desired_utxos`): then it raises `max_change_outputs`, to twice the count. A store of its own that answers `create_action_at_door` calls `Error::released` on a signer's refusal once the action is rolled back or aborted.
  - A host over a remote store: where neither the server nor the caller's `inputBEEF` gives the bytes of the source of an input, the draft is refused. What the wallet asks of the server for them is the next entry's (#1025).
  - This differs from the reference's `signer/methods/buildSignableTransaction.ts` and `signer/methods/completeSignedTransaction.ts`.
- Over a storage server that leaves an input's source bytes out of its answer, a payment under `returnTXIDOnly`, under `knownTxids`, or that names a stored coin is signed in the call (#1025). THE RULE: the wallet asks the store for what it must check, and applies the two options itself to the answer it gives its caller. Before, such a payment was refused (`DraftRefusal::Source`).
  - What goes to a store that signs in steps (`StorageClient`, and a store of a host's own that takes the default `create_action_at_door`) says `returnTXIDOnly: false` and `knownTxids: []` whatever the caller asked. Both members were always sent; nothing is added to the wire. The answer is larger there by the bytes the options left out.
  - The caller's answer is what its options ask, at both doors and from `signAction`: no BEEF under `returnTXIDOnly` (the deferred ones hold the transaction alone), and each transaction of `knownTxids` by its txid alone. Over a server the answers are, byte for byte, those this crate's own store gives.
  - What the wallet posts is whole: every input's source with its bytes, up to the proven ones, where it was posted without the known transactions' bytes. After a `returnTXIDOnly` call it no longer reads the stored BEEF back from such a server.
  - Where a named coin's source is not whole in the server's answer (no bytes, its txid alone, or bytes without its ancestry), the wallet puts in what it has in hand (the bytes beside the input, the caller's `inputBEEF`) and, where that is not enough, asks for it once, by `findProvenTxReqs` with its txid, the one call of the storage wire that answers a transaction's bytes by txid. Where the server's answer is whole nothing is asked. The server has it where this wallet made the transaction, or received it before it was mined.
  - The one exception: where the server answers nothing for it (a coin received with its merkle proof). With the source's bytes in hand the payment is signed and posted, as before, with that source's own ancestry missing from the BEEF, and its caller is answered as for any other. With no bytes in hand the draft is refused by the outpoint, as before, and the action released. The caller gives the source's BEEF in `inputBEEF` and neither happens.
  - Over this crate's own store in the process (`StorageSqlx`, alone or under `WalletStorageManager`) an action signed in the call is asked, answered, kept and posted as before. An action signed later (`signAndProcess: false`, or an input whose script comes at `signAction`) is now kept and posted whole: under `returnTXIDOnly` `signAction` refused to post it (`No input_beef available for broadcast`) and aborted it, and under `knownTxids` it was posted without the known transactions' bytes. Its answers do not change.
  - `signAction` reads its own `returnTXIDOnly`: its answer then holds the transaction alone, and where it differs from the one `createAction` was given, `signAction`'s counts. Before, it was dropped and the whole BEEF came back. This differs from the reference's `signer/methods/signAction.ts`.
  - What a host does: nothing. A store of its own that takes the default `create_action_at_door` sees `create_action` called without the two options and answers `created` whole.
  - This differs from the reference's `signer/methods/createAction.ts`.
- `sendWithResults` of `createAction` and `signAction` says what the wallet's own post did (#1015). The wallet posts an action it signed after the store has answered `processAction`, and the entry of that action, and of each named transaction sent with it, is now the word of that post: `unproven` where a broadcaster took it, `sending` after a refusal, a fault or a timeout (it is sent again). Before, over a remote store that answered `unproven`, a post that failed was answered `unproven`, as if it had gone out; and where the store's answer had no list, or none for the action, a post that was taken was not told at all. Where the store gives no entry the wallet adds one. Over a local store nothing changes. This differs from the reference, whose server posts the action itself and whose wallet passes its answer on.
- `StorageClient` tells the server of the wallet's own post only where a broadcaster took it (#1015): `updateTransactionStatusAfterBroadcast` goes out with `true`, and after a refusal, a fault or a timeout nothing is sent. Before, each of those sent `false`, though the bytes may have been with a broadcaster. The server keeps the transaction `sending`. A server that answers this client and read the `false` receives it from earlier versions alone.
- Bitails: its node saying that it already has the transaction is a take whichever code carries it (#1020): `-26` or `-25` with `257: txn-already-known` or another of the node's own texts for it answers `success`, `data` `already-in-mempool`, as `-27` does. Before, the entry said that the broadcaster holds the transaction and was an error, under `-26` with the service-error mark and under `-25` with the missing-parent one (`orphan_mempool`), so a payment that was out stayed `sending`.
- Bitails and WhatsOnChain: "already known" is a take only as the node writes it (#1020): one of its texts whole, and at Bitails its code 257 with a reason too (at WhatsOnChain that code stays a fault that holds, as it was). Before, WhatsOnChain read a take from any longer text that contains the words (`Transaction already in the mempool: check timed out`), and the payment moved to `unproven`. Such a text is now an error that still says the broadcaster may hold the transaction, so the payment stays held and is offered again.
- New: `storage::fees::calculate_transaction_size` and `fee_for_size`, public under every feature set: the size and the fee `createAction` builds by, for a host that names a fee before an action is built (#1014).
- `abortAction` refuses a payment whose bytes may be with a broadcaster (#945). Before every post the store writes that the transaction's bytes are leaving, and after it each broadcaster's word about the payment the post was made for and about every other transaction the post carried whole that an abort could still end: its answer, or that it was silent (its call erred, or its answer had no entry for the transaction). A carried transaction a broadcaster has already taken (`unproven`, `completed`, and no request of it still waiting to be sent) gets no word: its abort is refused by its status. From then an abort is refused, with the typed refusal an abort of a taken payment gives (`AbortAccepted`, class `InvalidOperation`, the reason in `accepting_word`), and two rules say until when. Every post that starts, of the payment or carrying it, marks the payment, and any word about it but one that says the broadcaster does not hold it, from any post, holds the broadcaster that said it, silence among them. Only a post of the payment itself that was out alone (no other post that carries the payment in flight in the process, from its start to its report) takes either back: its report clears the mark, and a broadcaster's definitive refusal in it lets that broadcaster go. The abort is granted where no post is in flight, the mark is clear, and every broadcaster on record (there must be one) has refused. So a payment every broadcaster refuses when it is posted alone is aborted and its coins freed; refusals heard while two posts of it were out together keep it held until its next post alone. A post that reported no words at all (the call erred, or the process ended in it) holds the abort until that next post too, and the broadcasters that post names then decide: who received the bytes of a post that never reported is not known to the store. Nobody is asked at the time of the abort, and no passing of time ends the refusal. `WalletStorageReader::post_record` reads the record: `PostRecord { written_as_leaving, unanswered, in_flight, answers }`, each broadcaster once with the word kept of it, `PostAnswer::answer` `None` for a silent one.
  - Before, a `sending` payment with no take on record was aborted at once and its coins offered: one whose answer was lost (a timeout, a failed call, a process that ended before the answer was written), and one a broadcaster held without saying so. The next payment that spent the coin was refused by the network, and the balance was wrong until the first one was mined.
  - Which answers free a payment (#1021). Each entry of a post's answer says whether its broadcaster holds the transaction, `PostTxResultForTxid::holding` (`Holding::Holds`, `DoesNotHold` or `NotKnown`), set by the provider, which alone knows what its service's answer means. A broadcaster keeps nothing where every entry that names the transaction reads `DoesNotHold`; the record reads this and no status word, and what a post's outcome is does not change. So a conflict or an orphan an explorer's node refuses keeps nothing, where ARC and Arcade keep both.

    | Broadcaster | It keeps nothing: the abort is free | It holds it, or nobody knows: the abort is refused |
    |---|---|---|
    | ARC, Arcade | a rejection code (422, 460 to 469, 471 to 473; Arcade's 400 too) or the word `REJECTED` | holds: a take, "already known", a double-spend word, an orphan word. Not known: every other code (ARC's 400, 429 and 5xx among them), a 469 whose text says the check timed out, a word it does not define |
    | WhatsOnChain | `unexpected response code 500: ` and then a refusal of the node's that the crate knows: `Missing inputs` (or `missing-inputs`), a conflict's reason alone (`txn-mempool-conflict`), or a reject code of 16, 64, 65, 66 or 258 with its reason (a script or policy failure, a conflict), under a status that is not 5xx. The service answers it as a JSON string, in quotes | holds: a take, "already in the mempool" or "in block chain", `txn-already-known`, a reject code of 257. Not known: a 5xx, a 429, any other code or text, a body that is not the node's word about the transaction |
    | Bitails | an entry with the node's error code `-25` or `-26` AND a text that is a refusal the crate knows: `missing-inputs`, a conflict's reason (`txn-mempool-conflict`, alone or as `txn-mempool-conflict: double spend`), or a reject code of 16, 64, 65, 66 or 258 with its reason | holds: a take, `-27`, a text that says the node has it. Not known: `-25` or `-26` with no text or any other text, any other code (`ECONNREFUSED`, `ECONNRESET`), a status other than 200 or 201, a body that does not read |
    | any | | not known: a timeout, a failed call, an answer that does not name the transaction |

  - A host's own `WalletServices` sets `holding` in each entry it answers: one that leaves it out reads `NotKnown`, and a payment it refused stays held. A transaction that left inside the bundle of another, which no answer names, counts as left, also where a post of its own was out at the same time and was refused, in whichever order the two reported: which of them the broadcaster heard last is not known, so the word that holds the most stands until a post of it that starts with no other out reports.
  - Two posts of one payment can be out at once (the wallet's own beside a stored `sendWith` or the send-waiting pass, two passes, the lost-proof announce beside any, a received bundle that carries the payment whole). The store keeps, in memory, the posts in flight in its process: each post is counted, for the payment it is made for, from before its start is written, and for every other transaction its bundle carries whole from inside the write of that start (so before that write commits), until its words are written, or until its call ends in an error or is dropped. While one is in flight the abort is refused and `post_record` reads `unanswered`, whatever the others reported; no post waits for another. A post and an abort of one payment exclude each other: the start of a post is one write on the store's one writer, and in it the store reads whether any transaction of the wallet's that the bundle carries whole has ended (aborted, failed); where one has, the post is refused its start, nothing is marked and nothing is sent (the send-waiting pass, the offer of a forgotten payment and the receive door go on without that post and log it; the lost-proof announce answers `InvalidOperation`; a stored `sendWith`, `createAction` and `signAction` answer `FailedAncestor` with nothing written). The abort reads the posts in flight and the record inside its own write. Whichever write commits first, the other reads it: an abort first, and no bytes leave; a start first, and the abort is refused. The receive door reads the store's services once, and posts only with those it decided its guard with. One answer moves with it: a transaction whose only rows read `failed` beside a request that still waits (`unsent`, `sending`; an abort ends the request, so such a pair comes from a sync or an earlier version) was posted by the send-waiting pass and, where a broadcaster took it, recovered; it is no longer posted (16 cells of `one_user_states_named.json`). On disk is one mark, `dirty`, and the words: the start of any post that carries the transaction sets the mark, and only the report of a post of it that was out alone clears it. That is what a kill leaves, and after one the next post of the payment alone settles it. In memory is which posts are in flight and which of them were out together: a second process on the same file knows nothing of the first's posts, and this crate's rule is one store a file a process.
  - What does not change: a payment a broadcaster took is refused as before; one never posted (`unsigned`, `unprocessed`, `nosend`, a delayed one the monitor has not posted yet) is aborted as before; one every broadcaster refused definitively is aborted as before. A payment with no such record, made or posted by an earlier version, is answered by its status, as before.
  - What a host does: nothing. A payment the refusal holds is offered again by the send-waiting task; to end one no node holds, `retire_undeliverable_txid` and `retire_poisoned_chain` ask the status sources, as before.
  - New, for a host that posts a stored payment itself, outside the store: `WalletStorageProvider::post_in_flight(txids)` answers a `PostInFlight`, taken before the bytes leave and dropped after the words are reported; `PostInFlight::cover` adds what the bundle carries, and `PostInFlight::present(call)` makes a call to the storage as that post's own: the host makes the call that writes the start (`process_action`) and the one that reports the words inside it. A post that starts with no guard presented was beside every post then in flight that carries the same transaction, and one that reports with none was never alone: its words can hold the payment and never free it, and the payment waits for its next post alone. `Wallet` does all this for its own posts. A storage type of a host's own takes the default, a guard that holds nothing, as `StorageClient` does (a remote store keeps its own record); `WalletStorageManager` asks its active store.
  - New, for a host that posts by the chain services alone (#1020): its post now counts as the store's own, in three lines. Before, it could hold a payment and never free one, left no mark after a kill, and still sent a payment that had ended.

    ```rust
    let post = store.host_post(&beef, &[txid.clone()]).await?;     // an error: send nothing
    let words = services.post_beef(&beef, &[txid.clone()]).await?; // an error: the post is dropped, unreported
    post.report(&words).await?;
    ```

    `WalletStorageProvider::host_post` takes the bytes, reads what they carry whole, and writes the start the store's own posts write. It is refused with `Error::FailedAncestor { txid }`, nothing marked, where a payment of the wallet's that it names or carries has ended (`txid` says which). The post is about exactly the payments the store held when its start was written, those it names and those its bundle carries whole, and its report writes about those alone. So a named transaction the store does not hold marks nothing and is no error, the payments its bundle carries still get each broadcaster's word, and one that enters the store while the post is out is not reported on. A txid may be given in either case. `HostPost::report` writes the note, the record and the statuses as after the wallet's own post. An error it answers is a store's fault, and no payment of the post is then freer than before the report: each stays held until a post of it alone reports. What could be written is: where the words could not, the statuses have still moved (a take makes the payment `unproven`), and where a status could not, the words are on record. A payment is let go last, in one write, and only where every other write of the report went well. A `HostPost` dropped with no report leaves nothing in flight and the payment held until the next post of it alone that reports. So a payment whose post by the host, alone, every broadcaster it reached refused is abortable with no `Monitor` running. `StorageSqlx` answers it, `WalletStorageManager` through its active store; a remote store and a storage type that does not implement it answer `InvalidOperation`, and nothing is sent. `report` makes its writes by `WalletStorageProvider::report_host_post`, which a host does not call itself; a storage that hands `host_post` on to another hands that on too. `post_in_flight` stays for a host that makes the storage's post calls itself.
  - New, for a host: `WalletStorageReader::post_record(auth, txid or reference)` answers a `PostRecord`: `written_as_leaving`, `unanswered` (a post in flight, or one with no answer on record), `in_flight` (a post of it is out in this process now: its words are still to come; `unanswered` without it is settled only by a later post) and, of each broadcaster on record, the word kept of it (a definitive refusal takes the place of a word that holds only where a post of the payment out alone reports it) with `keeps_nothing`; `PostRecord::left()` is the reason the abort would give, or none. It reads only. `StorageSqlx` and `WalletStorageManager` answer it; a remote store does not (`StorageClient` answers `InvalidOperation`, and sends nothing: the storage wire has no method for it).
  - A `PostRecord` tells a stale answer from a current one (#1020): `unreported`, a post has started and no post of the payment alone has reported since, so `answers` may be those of an earlier post; `last_started_at`, when that post started; and of each answer `recorded_at`, when it was recorded. Before, a post answered "does not hold" by one broadcaster and nothing by another read the same after a second post that failed whole. The times are for a reader: no rule of the store reads one, and they are `None` for what an earlier version recorded.
  - The record is `action_records.posted` (migration 010, unchanged) and, on the request's history, the reference's own note `submissionStarted` (written once, as `StorageReqWrite.markSubmission` writes it) with a `posts` key beside the notes: `dirty`, the mark, and `words`, one word for each broadcaster on record and whether it keeps nothing. Which posts are in flight, which were out together and which other transactions each start marked are kept in memory alone. No schema changes. Every write of the mark or of a word moves the request's `updated_at`, so the history goes with the next sync, and a store that later holds the payment refuses the same (a payment carried in another's bundle and never posted itself, whose request's age is that stamp, may be offered up to about a minute later for it), and a reference store reads the note.
- `WriteOne::write_on` is public: a host's write of one statement (`sqlx::query(..).bind(..).write_on(&store).await`), run and committed in a transaction of its own that reads, as it begins, what every write of this store reads. `StorageSqlx::writer()` leaves the public surface before 0.14.0: a host writes through `write_tx()` or `write_on`, and reads on `pool()`, which sees every committed write; a read that a write depends on goes inside one `write_tx` with that write. `StorageSqlx::close()` closes a store's readers and then its writer, each waited for, through every handle, and the file alone then holds everything written: for a host that opens a file to look and opens it again to serve.
- Breaking: what `StorageClient` sends a remote store, and what a server over a store of this crate reads, takes the reference's shape (#318), read at `ts-stack@7adb8746`. No public type of `bsv-rs` moves, and the wallet's own BRC-100 calls keep their form.
  - `createAction`: `inputs[].outpoint` and each entry of `options.noSendChange` go as `{"txid": ..., "vout": ...}`, where they went as the text `txid.vout`.
  - `createAction`: every array, option and number goes with the reference's default where the caller left it out (`signAndProcess` and `randomizeOutputs` true; `noSend` and `returnTXIDOnly` false; `lockTime` 0, `version` 1, `sequenceNumber` 0xffffffff; the arrays empty), and the flags are derived from the filled arguments: `isNewTx` is true for a remix of change, and `isSignAction` is true only where a `signAction` completes the action. `ValidCreateActionArgs::from` answers so. When a wallet of this crate posts does not change. Labels, baskets and tags still go as the caller spells them, where the reference's client trims and lowercases them.
  - `acceptDelayedBroadcast` left out by the caller: this crate sends `createAction` with `options.acceptDelayedBroadcast: false` and `isDelayed: false`, and `processAction` (unchanged) with `isDelayed: false`, for a new action signed at once, one signed through `signAction` and a `sendWith` alone: one action says one thing, what a wallet of this crate does, which is to post at once. It differs from the reference there (`packages/sdk/src/wallet/validationHelpers.ts`, `packages/wallet/wallet-toolbox/src/signer/methods/createAction.ts`). Given by the caller, both calls carry what the caller gave.
  - `listOutputs`: `includeLockingScripts`, `includeTransactions` and `knownTxids` (empty) go in place of `include`, and every option with the reference's default. An answer that lacks what was asked is now an error and no list: `StorageError`, `the store did not answer the locking script asked for of output <outpoint>: it may read an older storage wire and need an upgrade`, or the same of `the transactions asked for of <n> outputs`. An answer without outputs is whole, and so is a script of no bytes. An output whose script the answering store cannot read back (#997) is that store's own error, which names the output.
  - The order of upgrade: first a storage server reads both shapes; then its clients move to this line; the server drops the old shape only when no client of 0.13 is left. To read both, a server reads `createAction` as `CreateActionArgs`, which takes either form of an outpoint, and `listOutputs` with `read_list_outputs_args` where `includeLockingScripts` is there and as `ListOutputsArgs` where it is not. It answers the transactions of a `listOutputs` under the name its client reads: a client of 0.13 reads `beef`, one hex string; a client of this line reads `BEEF`, an array of byte numbers, which is what `ListOutputsResult` serializes to.
  - What a host that calls a storage server does: nothing in its code, but its server goes first, as above. Before that, a `listOutputs` that asks for scripts or transactions fails with the error above wherever the server reads `include` alone, a server of 0.13 or of an earlier prerelease among them. A reference server needs nothing.
  - What a host that runs a storage server does, once no client of 0.13 is left: it reads the arguments (`params[1]`) of `createAction` with the new `storage::client::read_create_action_args` and of `listOutputs` with `read_list_outputs_args` (feature `remote`), where it read them as `CreateActionArgs` and `ListOutputsArgs`, and answers their error as `WERR_INVALID_PARAMETER`. The shape a client of 0.13 or of an earlier prerelease of this line sends is refused with an error that names the field: `Validation error: The inputs[0].outpoint parameter must be an object {txid, vout}; a client before 0.14.0 sends another form and must be upgraded`. So a client of 0.13 creates no action and lists no outputs on such a server until it is upgraded: it leaves out `options`, or a field of it, and is refused by that name (`must be an object; a client before 0.14.0 may leave it out and must be upgraded`). A flag that contradicts the arguments (`isNewTx`, `isNoSend`, `isDelayed`, `isSendWith`, `isRemixChange`, `isSignAction`) is refused by its name too, and the store acts on none of them; `isSignAction` is read as either value where a new transaction signs at once and no input carries its script. A `listOutputs` with both flags true is refused, since `ListOutputsArgs` holds one; no reference client sends it.
- A store holds one wallet (#981, #915, #1016). Hosts that keep one file a wallet do nothing.
  - THE RULE: a user that holds nothing is never counted. A user holds a wallet where a row of `transactions`, `outputs`, `certificates`, `certificate_fields`, `commissions` or `sync_states` is its own; a basket, a label or a tag makes none. WHILE NO USER OF A STORE HOLDS ANYTHING, whatever `users` rows it has, it is nobody's yet: it opens for and serves every identity that asks, and `findOrInsertUser` writes each its row. IT BECOMES X'S in the write that first makes X hold something: every write of a caller's reads, inside its own transaction on the store's one writer, whether another user holds a wallet, so of two identities that both try the first to commit has the store and the other is `Error::SharedStore`, nothing written. From then on every other identity is refused at every call that names its caller, by every handle of the store; a handle of another process learns it at its next such call.
  - WHAT OF THE STORES OF 0.13. A version before this one wrote a `users` row and its default basket at ONE READ with another key (a balance read with a mistyped key, once), and that row may be the first one, or the only one: it counts for nothing and stays as it is. A store whose owner holds something serves its owner. One made and read once with another key, before its owner ever used it, is its owner's as soon as the owner receives into it. ONE KIND DOES NOT OPEN: a store two or more users of which hold something.
  - HOW A HOST CHECKS A STORE before it moves to this version, with any SQLite tool: `SELECT user_id, identity_key FROM users WHERE user_id IN (SELECT user_id FROM transactions UNION SELECT user_id FROM outputs UNION SELECT user_id FROM certificates UNION SELECT user_id FROM certificate_fields UNION SELECT user_id FROM commissions UNION SELECT user_id FROM sync_states)`. No row or one: it opens. Two or more: each is a wallet to copy out first, as below.
  - A SECOND WALLET IS REFUSED. Where one user of a store holds a wallet, `findOrInsertUser` for another identity, and a sync chunk of one, answer `Error::SharedStore`, over a remote store too, and nothing is written: `Shared store: "<name>" (<storage identity key>) holds another wallet, and a store holds one: give each wallet a store of its own. A store that holds several is not opened: with the version that wrote it, copy each wallet into a fresh store (getSyncChunk out of the one, sync_to_writer into the other), then open the copies with this version`. At `WalletInterface` its class is `InvalidOperation`. Before, a store took in every identity it was asked for (the chunk answered `UserNotFound`). A host opens a store for each wallet.
  - EVERY CALL THAT NAMES ITS CALLER ANSWERS THROUGH THAT ONE RULE, `findUser` among them, which a host may ask straight after the opening: another identity than the one that holds the store is `Error::SharedStore`; it was `AuthenticationRequired`, `UserNotFound` or no user. While nobody holds anything `findUser` refuses nobody and answers the identity's row, or none. A number that is not its identity's is `AuthenticationRequired`, as before.
  - A STORE THAT HOLDS SEVERAL WALLETS, made by 0.13 or a beta of this version, IS NOT OPENED: every constructor of `StorageSqlx` answers the same error, a read-only one and one by a link to the file among them, and it says how many: `"<name>" (<storage identity key>; 2 of its 3 users hold a wallet)`. They are counted before any statement that could change the file, so no journal mode is set, no table made and no row written. What SQLite itself does to read the file may still happen: it undoes a write that a crash cut short in a rollback journal (a read-only opening leaves it), and makes its index, `-shm`, beside a `-wal` (for a store named as a `file:` URI, an empty `-wal` too). A file another program holds past the store's wait is `StoreBusy`, not opened. What a host does, before it moves to this version: with the version that wrote the store, for each of its wallets, `migrate` a fresh store, make a `WalletStorageManager` of that wallet's identity key over the shared one and call its `sync_to_writer(identity_key, fresh)`; then it opens each copy with this version, and keeps the shared file.
  - AN OPEN STORE INTO WHICH ANOTHER PROGRAM WRITES A SECOND WALLET: the store's next write is refused with nothing written, and it answers nothing after. What that write reads is a row ADDED to any table that makes a user a wallet (the six of the rule) since this handle's last look, found by its id. It does not see a row whose `user_id` an update changes, nor a row written under an id at or below one already seen; nothing in this crate writes either. The full rule is asked at every opening. A write that names no user (a migration, a proof's root check) asks whether the store holds several wallets, and is refused only there. Until such a write, a read of a table that holds no user may answer a row the other program wrote. Two programs on one file is what this crate's rule forbids; the store does not act on it and does not hide it. The refusal is the same error. The calls that touch no row (`is_available`, `get_settings`, a scope's token, a task's lock) answer as they do on any store.
  - `destroy()` is one write: a store is removed whole or not at all. Before, each table went in a write of its own, and one cut short left some. The next store made in the file is nobody's yet.
  - `Wallet::destroy` and `WalletStorageManager::destroy` delete no wallet of another's: where another identity holds the store they are `Error::SharedStore` and nothing is deleted (a manager of several stores asks them all before it deletes one). They call the new `WalletStorageWriter::destroy_for(identity_key)`, which `StorageSqlx` answers in the one write that deletes. A host with a storage type of its own that forwards to a store forwards `destroy_for` as it does `destroy`; one that leaves it out gets `findOrInsertUser`, then `destroy`. A storage server answers a client's `destroy` with `destroy_for` of the session's identity. `StorageSqlx::destroy` on the store itself names nobody and deletes whoever's it is, as before.
  - This differs from the reference, whose store holds several users.
- What a store of one wallet does otherwise than before (#915):
  - An abort ends the request, and the monitor's pass that ages out old actions leaves a waiting send alone (#975). After `abortAction` answers `aborted`, nothing sends the transaction, whatever word its request read, unless the wallet holds another transaction of the same txid that is not `failed`. An old action whose request waits to be sent (`unsent` or `sending`) is not aged out: it keeps its coins and is sent. Before, each gave the coins back and the payment was still posted: one not yet broadcast whose request waited to be sent, as a sync can bring it (`unprocessed` with `unsent`). A host does nothing; to give such a payment up it calls `abortAction`.
  - The record that a broadcaster took a payment is kept however many posts of it follow. A request keeps 32 notes; the oldest are cut, and now never the newest of a kind that a rule reads: a take, a post, that no path proves it. Before, a take followed by 32 notes of refused posts was cut, and where the services keep no broadcast memory `abortAction` then gave back the coins of a payment a broadcaster had taken. It is refused, as after the first refusal. A host does nothing; a take already cut is not brought back.
  - `update_transaction_status_after_broadcast` and `update_transaction_status_after_post` for a txid the store holds no transaction of are refused, `Entity not found: Transaction with id <txid>`, and nothing is written. Before, they recorded the take and moved the request.
  - A signed transaction's inputs are its action's. `processAction` refuses one that leaves out a coin the action holds, spends a coin twice, or spends any output but those and the outputs of transactions the action's input BEEF carries: `Validation error: The rawTx parameter must be the transaction of its action: ...`, `Error::TransactionRefused`, over a remote store too. Nothing is written, and the wallet ends the action and gives its coins back. One case is apart: an action with no `inputBEEF` answers `processAction`'s own refusal (`... has no inputBEEF ...`), and is not ended. Before, it was taken, and the store recorded one set of coins as spent while the transaction spent another. This differs from the reference. A host that signs for itself passes `processAction` the transaction `createAction` answered, with its inputs. This is asked ahead of every other question of the transaction's inputs, its scripts' verdict (`SpendRefused`, which leaves the action as it was) among them. `Validation error: the input <txid>.<vout> is spent by another action of this wallet (reference <r>)` is the answer for the action's own transaction where another took one of its coins since it was made, or for an output of a transaction its input BEEF carries that another action has: that action is not ended, and `abortAction` ends it.
- `bsv-rs` is required as `"0.11.3"` from crates.io, a caret range, where this line asked `"0.10"` (#972). 0.11.3 is the floor: it raises the library's own minimums of `ecdsa` (0.17.1) and `serde_json` (1.0.157), so every build of this line holds at least those; this crate's own requirement of `serde_json` is `"1.0.157"` too, where it was `"1"`. A host whose lock holds an older `serde_json` or `ecdsa` moves it with `cargo update -p serde_json` and `cargo update -p ecdsa`. Before it, 0.11.2: it carries the library's fix to its streaming BEEF reader (the library's advisory GHSA-wfch-f29m-cpq4 and its changelog's 0.11.2 section say what; this crate's receive and create doors read a BEEF through that reader), and a host that resolved 0.11.0 or 0.11.1 takes it with `cargo update -p bsv-rs`. Before it, 0.11.1: its interpreter measures a signature check's script from the bytes it holds, and asks its memory budget cheaply where a run is nowhere near it (0.11.0 cost about a sixth more on script work); no answer of this crate moves between the two. What a host does: its own `bsv-rs` requirement moves to `"0.11"`, and beside this crate it resolves 0.11.1 or later. What a host sees:
  - The doors' memory budget for a script stays 100,000,000 bytes, and the library now counts more in it: beside the two stacks, 32 bytes for each opcode or push of the two scripts, and what a step holds, a signature check's own copies of the script among them (about three times its length). So a spend of a script past about 33 MB with a signature check, or one whose stacks come close to the budget, is refused where it got a verdict. `internalizeAction`, `createAction` and `signAction` answer `spend refused at offset <n>, input <i> of <txid>: Stack memory usage has exceeded 100000000 bytes`, class `InvalidParameter`. The spend was not judged, so nothing is written, posted, failed or released: an action refused at `signAction` stays `unsigned` and can be signed again, over a remote store too (#980, below). 1,000 stack elements of 100,000 bytes are refused with the same text as before, `Stack size limit exceeded: 100032000 bytes, the stack memory policy is 100000000 bytes.`
  - Identity discovery takes nothing from an overlay's answer that holds a spend past its script memory (16 MiB) or work budget, and logs the budget by name. It dropped that one output as if its evidence were invalid and answered the rest. Under the 16 MiB, `bsv-rs` 0.11 counts each stack element's bytes and 32 bytes more for each element and each opcode, both stacks together. The figure of the same name in the reference (`scriptMemoryBytes`, `TransactionEvidence.ts`) is counted differently, so a spend near the figure can be kept by one and refused by the other, and an answer the last version of this line kept can be refused now. Here, one element of 100 bytes copied 80,000 times is kept and copied 100,000 times is refused; a spend of large elements is refused near 16.7 MB.
  - `bsv-rs`'s own calls run with 32,000,000 bytes of script memory where a host names no budget, and its `BeefIndex::held_bytes` answers a larger figure; this crate reads that figure nowhere and sets no bound on the streaming readers. A host that calls them reads the library's `docs/MIGRATION-0.11.md`.
- Over a remote store, and at every door that signs, only a refusal of the signed transaction itself ends an action (#980). Any other error of the store's `processAction` ended it: the wallet aborted the action and gave its coins back, though the store had judged nothing or had taken the transaction. What a host sees from `signAction` now:
  - A script past the memory budget, or a spend the store refused as invalid: `spend refused at offset <n>, input <i> of <txid>: <why>`, class `InvalidParameter`, as over a local store, where it was `Process action failed: ... Transaction aborted and UTXOs released.` The action stays `unsigned` with its coins, and the same reference can be signed again.
  - A 503 or any other HTTP fault: `Network error: HTTP error 503 ...`, family `Transport`. The action is as the server holds it, `unsigned` where the call did not reach the store, and can be signed again.
  - A lost answer (a timeout, a closed connection): the transport's own error. The server may have taken the action: it is then `nosend`, `sending` or `unproven` there with its coins, and a second `signAction` answers `Validation error: transaction with reference (<r>) has no inputBEEF. This suggests the transaction may have already been processed. ...` and ends nothing. `listActions` says which it is.
  - A busy store: over a remote store the server's own text in a storage fault (`Storage error: RPC error <code>: ...`), over a local one `WalletBusy` as before. The action stays `unsigned` and can be signed again.
  - Any other error keeps its class and text, a server's masked fault included (`Storage error: RPC error <code>: <message>`); a local store's `NotFound` or status refusal is answered so too, where it was an internal fault after an abort.
  - What still ends the action, with the answer it had: bytes that are not one whole transaction or do not hash to the txid, a transaction of exactly 64 bytes, and an output that is not the stored action's, with the reference server's own three sentences for them; and a failure of the wallet's own signer.
  - An action left `unsigned` that nobody signs is ended by the abandoned-action task, or by `abortAction`.
  - `createAction` with `signAndProcess` over a remote store does the same: the store's error comes with its own class, a spend refusal as `InvalidParameter` where it was an internal fault, and the action the server holds stays with its coins. The error does not name its reference (#983): `listActions` lists the action, with its txid once the server took it; one left `unsigned` shows no reference, so a host cannot end it with `abortAction`, and the server's abandoned-action task ends it. So a call repeated after such an error builds a second action on other coins; where the server had taken the first and not yet posted it, the last version sent one payment (it aborted the first) and this one sends two.
  - `Error::TransactionRefused` is new: the store's refusal of the signed transaction itself, where it was `Error::ValidationError`, its text and class unchanged. `StorageClient` answers it, and `Error::SpendRefused` with a budget's refusal told from a verdict (`why.is_decline()`), read from the server's message whatever name, code or prefix the server puts around it; it answered a class with the text, or `Error::StorageError`.
- Breaking: a status source reads a transaction absent only when every one of them answered and none knows it (#943). `WalletServices::get_status_for_txids` answered `unknown` once WhatsOnChain and Bitails both did, though Arcade or BananaBlocks had not answered, or answered that it holds the transaction; the retire calls (`retire_undeliverable_txid`, `retire_poisoned_chain`) then ended a payment that was alive and gave its coins back.
  - What a host sees: `unknown` where every configured source answered that it does not know the transaction; `known` or `mined` where any source says so; `orphan`, a new word (`TX_STATUS_ORPHAN`), where every source answered, none has it in a mempool or a block, and Arcade holds it as an orphan (its parent is missing); for anything else the txid is not in `results`, and `error` reads `could not look: not every status source answered for <txids>`. The retire calls then answer `Service error: not every status source answered for <txid>: nothing retired, ask again`, or for an orphan `Service error: a status source holds <txid> as an orphan: nothing retired, ask again`, and end nothing: a node that holds an orphan holds it. An orphan raises no transaction to `unproven`. While one source is down a retire waits for it; a host that runs without BananaBlocks turns it off (`without_bananablocks`).
  - Not an answer: an error, a timeout, a rate limit, a batch cut short, a document about another transaction, a WhatsOnChain entry with an error word other than `unknown` or `not found`, or a txid its list leaves out. Nor is Arcade's word that it holds the transaction and has no word of the network (`RECEIVED`, `SENT_TO_NETWORK`, `ACCEPTED_BY_NETWORK`, `PENDING_RETRY`).
  - `Arcade::get_status_for_txids` answers `orphan` for `SEEN_IN_ORPHAN_MEMPOOL`, where it answered `unknown`. `chain_knowledge` answers `Unavailable` for an orphan, so the search for the root of a dead chain does not pass through one.
  - `Arcade`, `WhatsOnChain` and `Bitails::get_status_for_txids` leave such a txid out where they answered `unknown`; Bitails keeps the answers it had before a fault, where it dropped them all.
- Breaking: a payment the network forgot is offered to the broadcasters again, and one nobody took keeps the same pace (#943). A payment a broadcaster took could be forgotten by every node before a block held it; it then read `unproven` for good, and nothing handed its bytes to a broadcaster again.
  - The pace: an hour, then 2, 4, 8 and 16 hours, then once a day, each wait from the last try. `services::cadence::next_act` is the whole of it, held to fifty-three rows shared with other implementations (`tests/vectors/reoffer_pace_vectors.json`). An offer is the payment's bytes with the unproven ancestors the store holds, each of the wallet's recorded as given to a broadcaster before the post (`action_records.posted`, below), posted as any payment is: to every configured broadcaster at once, or, on a host that chose `PostBeefMode::UntilSuccess`, to one after another until one takes it.
  - A payment a broadcaster took: when its wait has passed, the status sources are asked about it, and where every one answers that it does not know it, or holds it only as an orphan, it is offered again: an offer carries the ancestors an orphan lacks. No end. A word that the network holds it (a push, a status read, a take) starts the wait again and leaves the count of tries as it is.
  - When its status is read: at each of the first six new blocks after its last take, unless the broadcaster that took it then has pushed its word on it to this host since, and else when its wait has passed, with or without a new block. A push from before that take, one from another broadcaster, and a `seen` that a status read recorded skip no block. It was read at every block. A payment said to be in a block is asked for its proof at every pass until the proof is stored; a pass runs when that word comes, at each new block, and when any payment's wait has passed. So the proof of a payment that sat in a mempool past its sixth block, and whose broadcaster pushes nothing, can come up to a day after its block.
  - An offer taken leaves the payment `unproven` and records the taker. An offer refused changes nothing: the payment keeps its status, its coins and the record that a broadcaster took it, the refusal is one note on the request's history (`offeredAgain`), and a competitor the refusal names is queued for a proof ask: a payment whose coin a stranger spent in a block is so found out at its first offer, where it waited for a person. `abortAction` and the two retire calls answer for it as before.
  - A payment of the wallet's own that no broadcaster has taken, which reads `sending`, is offered at the same pace with no end, where it was posted after 1, 2, 4 and up to every 64 minutes.
  - A received payment no broadcaster takes is offered eight times after its first post, over four days and seven hours, and may then end, where it stayed `sending` for good. It ends only on answers: a broadcaster answered each of those offers and none took it, every configured status source answers that it does not know it, and the store has no record that it was taken. The transaction then reads `failed` and is no longer listed, its request `invalid`, with a `holdEnded` note (why `noBroadcasterTookIt`). Where a status source has it in a mempool or a block, it is taken. Where a source could not answer or holds it as an orphan, or a take is on record, it stays `sending`, is not offered again, and the sources are asked again after a day. No coin of the wallet moves. A limit: where one broadcaster takes the payment while another names a rival spend of its coin, that is an answer and no take, as at every post; eight such offers, with every status source answering that it does not know it, end the payment.
  - A host sets its own three figures with `Monitor::with_offer_pace(storage, services, options, OfferPace { threshold, cap, received_offers })`; every other constructor keeps an hour, a day and eight. A threshold or a cap below one second is refused. The pace is the store's. A remote store takes none: the host that keeps it sets it.
  - When no broadcaster answers at all, the broadcasters are left alone, for 1, 2, 4 and up to 64 minutes, and one payment is tried after each pause. The first answer lets every payment that is due go. Such a try does not count for the payment. Nor does an offer that met only silence (an error, a rate limit, a timeout) while the broadcasters answered for another payment in the same pass: the count stays, and the payment is offered again after the wait it already had. So a payment no broadcaster ever answers for is offered at the wait it has reached, an hour at first, and never ends.
  - The cost, the first post included: a payment that never settles is posted to each broadcaster 5 times in its first day, 11 in its first week and 34 in thirty days; a received one nobody takes 9 times in all. The status sources are asked less than before.
  - Where this line differs from the reference: the reference stops looking for a proof after 144 tries on mainnet, 100 elsewhere, and then posts the transaction again; this line offers by the times above, whatever the count of tries.
  - No migration. The counts and times are in the request's `history`, under `offers` before a take, and `reasks` and `lastTake` (who took it last, and whether that broadcaster has pushed since) after one; the broadcasters' silence is the `monitor_state` row `broadcasters_silent`. New in `services::cadence`: `next_act`, `OfferPace`, `Whose`, `Standing`, `NextAct`, `OPENING_BLOCKS`. New on `MonitorStorage`, each with a default: `set_offer_pace` (refuses), `reask_is_due` (false), `ask_for_proof_next` (nothing). `send_waiting_reask_minutes` keeps its name and its numbers and is now the broadcasters' pause.
- A SQLite store gets migration 010 (#957): five tables of records (`tx_inputs`, `spenders`, `action_relations`, `output_marks`, `action_records`) and one row in `writer_floor`. No row a store holds is touched, and no answer changes. What a host does: nothing, `make_available()` and `migrate()` both bring it. The first of them takes longer on a large store, once: the entry of #967 below.
  - This version writes two records from now on, each only a thing that stays true whatever else writes the store: what every transaction whose bytes it stores spends, found by coin (`tx_inputs`); and that a transaction of the wallet's was given to a broadcaster (`action_records.posted`), written before the post for each one the posted BEEF carries whole, unless the store holds a checked proof of it: the proof says it. The entry of #967 below reads the first. A record is written only beside bytes or a proof the store takes in, or ahead of a post: `listOutputs` with entire transactions records inputs where it fetches a missing ancestor and stores it, as it did before, and nothing otherwise. The inputs of a transaction are recorded whole, in the write that stores its bytes, or neither is stored.
  - A limit: a transaction a store holds under a txid not in lower case may read not known through these records, and never a false no.
  - What the records cost a store, over 10,000 payments of one input each: a posted payment takes 3,155 bytes of file where it took 2,810, a payment kept with `noSend` 2,241 where it took 2,066.
  - What was done with an action's bytes reads yes or not known, never no: an earlier version leaves no record, and a call that gives bytes out does not write that it did.
  - `outputs` gets an index on `spent_by`, over the spent coins alone. In a store of 100,000 coins `abortAction` goes from 5.9 ms to 0.4 ms, and `listActions` with inputs, a page of 100, from 596 ms to 46 ms.
  - The floor is a stamp: the generation of the newest version that migrated the store. This version writes its own when it migrates. A store with a higher one it opens without migrating it, reads, and refuses to write, with `Invalid operation: this wallet store was upgraded by a newer bsv-wallet-toolbox-rs: upgrade this program to write to it (it can still read it)`. A version older than this one does not read the stamp and is not stopped: it writes to the store as before, and leaves no records. A store already open notices a raised floor at its next open. The broadcast memory is read without the writer, so it is read on a store above the floor too.
- `StorageSqlx` answers an `AuthId` only when its `users` row of `user_id` carries `identity_key`, at every method that takes one. Any other pair, and a number no row has, is refused with `Error::AuthenticationRequired` (`Authentication required`), as an `AuthId` with no number already was, and nothing is written. A user's identity key is read from the store once and then held in memory. What a host does: an `AuthId` is the pair the store gave you, from that store's `find_or_insert_user` or the manager's `get_auth`; a number from another store, or an identity key made up beside a right number, is now refused.
- The status review answers as 0.13.10 does beside a proof the store holds (#913, the rows that follow the receive door's):
  - The status review fails no transaction whose request reads `invalid` while the store holds a proof row of it. The proof is asked of the store's chain tracker: confirmed, the transaction and the request are `completed` and its outputs stay; refuted, the proof row goes and the proof is asked for again; not answered, nothing moves. A transaction that links a proof beside a request no task asks (`nosend`, `doubleSpend`, `notFound`), or beside no request, is read the same way; refuted, the proof row and its check record go and the link is cleared.
  - A refuted proof beside a `failed` transaction does not bring it back: it stays `failed`, its outputs closed. The proof row and its check record go and the link is cleared, whether a `completed` request or the transaction itself linked it. The request of the wallet's own such transaction, where it read `completed` or `invalid` or there was none, reads `unfail`, and the unfail task asks a provider about it at its next pass: one that serves its merkle path brings it back (`unproven`, its inputs spent by it, each output open once a provider answers it unspent); with none the request reads `invalid`, which that task checks hourly as it does any ended one, so a transaction a reorganisation displaced comes back once a status source knows it. The status review leaves a request with any other word (`nosend`, `doubleSpend`, `notFound`) as it reads. No coin of the wallet moves on a refuted proof. It is not asked about where one of its inputs is still spent by it, or is spent by another transaction the store holds that is not `failed`: its request reads `invalid`; an input it still holds stays held, for the locked-input re-check to give back on the chain's word, and a free one stays free. Beside a transaction of the txid that a broadcaster may have taken (`unproven`, `sending` or `completed`, any user's) the request goes on asking for the proof, one that read `invalid` asks for it again, whatever the `failed` one reads and whether or not the store holds the transaction's bytes. One never broadcast (`nosend`, `unsigned`, `unprocessed`, `nonfinal`) keeps its own status, whether or not it links the proof, and keeps no request asking: the request reads as it does with no such transaction (`invalid` where no `failed` one is asked about, none where there was none), and `abortAction` ends it and gives its inputs back. After its proof is lost, a transaction is announced again only where a row of it, any user's, is one a broadcaster may have taken; one whose rows are all `failed` or never broadcast is not (`announce_lost_proof` answers `InvalidOperation`).
  - The status review fails a transaction beside an `invalid` request only where a broadcaster may have taken it (`unproven`, `sending` or `completed`). One never broadcast (`nosend`, `unsigned`, `unprocessed`, `nonfinal`) keeps its status at every pass, its inputs stay its own, and `abortAction` ends it and gives them back (it is refused, as before, while the request reads `unfail`, until the unfail task has asked a provider). The removal of a refuted proof makes no `invalid` request where the only transactions of the txid that are not `failed` were never broadcast. This differs from the reference, whose review fails every transaction beside an `invalid` request and frees its inputs at once: this line holds the inputs of a `failed` transaction until the chain says they are unspent, and the chain has no word on one it was never given.
  - A pass of that review reads at most 100 headers, since each is a call to the header service, and looks at 1,000 proof rows at most, since a row whose path computes no root never leaves the set and costs a read at every pass. It goes on from where the last bounded pass stopped (the `monitor_state` row `invalid_beside_proof_cursor`). On a store of 20,000 transactions, 10,000 of them such rows, a pass took 0.1 s.
  - Where this line differs from 0.13.10: a transaction beside a proof the store has not checked is not linked to it until the check; the wallet's own `failed` transaction beside a refuted proof waits for a provider's word, where 0.13.10 recovers it on the refuted proof, and each of its outputs then opens on a provider's unspent answer, where 0.13.10 leaves them closed; with several inputs, one spent by another transaction, it is not asked about, where 0.13.10 recovers it if another input is free; a transaction never broadcast is not failed beside an `invalid` request, below; the 1,000-row bound is this line's own.
- The receive door and a provider's block hash answer as 0.13.10 does (#913, the first three rows):
  - A block hash a provider gives with a proof is stored only as 64 hexadecimal characters, in lower case; any other is stored empty.
  - `internalizeAction` refuses a BEEF that names a transaction by its txid without its bytes, whether or not the store holds it: `Validation error: The tx parameter must be valid AtomicBEEF: transaction <txid> is carried by txid alone`. Send each ancestor whole, with its proof.
  - A wallet whose storage is not a local store (a `StorageClient`, a `WalletStorageManager` whose active store is one, a host's own type) checks a received BEEF itself, with its own services' chain tracker, before storage is called, by the check a local store runs and with its answers. Such a wallet needs a header service on its services. New provided method `WalletStorageProvider::checks_received_beef_in_process`, false by default; a host's own storage type answers true only when its `internalize_action` runs that check in the wallet's process. `MockWalletServices` takes `roots_valid(bool)`.
  - Where this line differs from 0.13.10: the texts of an invalid BEEF, a refuted root and a missing header service are this line's.
- `bsv-rs` moved to `"0.10"` first (to `"0.11"` since, above), a caret range (0.10.0 resolved), where this line's last prerelease pinned `=0.9.0-beta.10` exactly; built and tested at 0.10.0. A finite script work budget now also counts the bytes a script writes onto its stacks, so the same script spends more of it. The doors' own budget stays 2^31 units an input and 2^31 a transaction: the costliest spend the test corpus accepts, a stack of 99.9 MB, uses 4.7% of it, and a P2PKH input of a 10 MB transaction 0.5%, as before. What a host does: a host that sets a finite script work budget of its own measures and tunes it again.
- The create door's double-spend review (a caller-named input whose stored spender has a txid) answers its review result with no txid (`None`, the empty text in JSON, the reference's `''`) where it carried 32 zero bytes: bsv-rs 0.9's `ReviewActionResult::txid` is an `Option<Txid>`.
- Identity discovery drops an overlay output whose `txid` names a transaction other than the one its BEEF holds as the output's (the Atomic subject, else the last), as the reference does: the output's certificate is not answered, and the rest of the answer is read as before. The `txid` is compared in lower case, so the subject's txid in upper case keeps the output; an empty `txid`, or a text that is no txid, drops it; an output with no `txid` is read as before.
- A transaction that serializes to exactly 64 bytes is never taken as proven by a merkle path (BRC-237), at every place this crate judges a path itself, as `bsv-rs` reads such an entry in a BEEF. It is unproven, never failed for its length, and judged as any unproven transaction is. The store writes no proof row for it, moves none it holds, and takes none it holds as a checked proof; a transaction is judged to be that long only by a copy whose bytes hash to its txid, and a proof row is written with that copy where one is held. The proof task asks no source for its request, which keeps its status with one history note (`pathProvesNothing`, why `sixtyFourByteTransaction`). It is no evidence against another transaction and no proven spender (`SpentHint`, not `Spent`), and it rides a bundle this crate builds (`createAction`'s, a post's, the double-spend review's, `get_beef`'s) with no path, in the first with its parents. Two calls are refused by name, with nothing of it stored or posted: `internalizeAction` of such a subject, whether its BEEF claims a merkle path for it or not, `Validation error: a transaction of exactly 64 bytes cannot be received: a merkle path can never complete it`, and `createAction` or `signAction` whose signed transaction is that long, `Validation error: a transaction of exactly 64 bytes cannot be created: a merkle path can never complete it` (the action is aborted and its inputs released; one more byte in an output's script makes it one a path can prove). The sync door stores a peer's proof row only when its path proves its own bytes with its root, and takes the rest of the chunk; a transaction or request that names a proof row is linked to the one this store holds for its txid, and with none held, or of exactly 64 bytes, a `completed` one is stored `unproven` (a request `unmined`) for the proof task to ask. The proof task completes a row from a proof row already held only where this store has checked that proof, as the stable line does; beside an unchecked one the row's request asks for the proof. A transaction whose bytes this store does not hold is judged by its proof's checked root alone, as the stable line judges it: its request completes it, a row without bytes and without a request is given none, and the bytes are asked of no service. An `unproven` row with no request beside a proof row this store never checked is the status review's: it checks that proof's root and, confirmed, links and completes the row, as the stable line does. A `completed` request that names no proof row, or one whose path is another transaction's, beside a row that is not completed, asks again. The per-user `review_status` completes a row only beside a proof this store checked, so on a host with no monitor and no tracker a row whose synced proof was never checked stays `unproven`, its coins spendable as an unproven row's are. Rows a store already holds are not rewritten when it opens: a `completed` transaction and a proof row an earlier version stored for one of 64 bytes stay through the reviews and the proof task (a newer copy of the row synced from a peer is stored `unproven`), and a bundle built over it carries it with no path and its parents, which the store must hold.
- Every outward request of the crate has a connect time, a total time and a bound on the answer it reads: the chain providers (WhatsOnChain, Bitails, BananaBlocks, ARC, Arcade V2, the block header service, Chaintracks and its explorer header fallback), the fiat rates and the storage client's unauthenticated JSON-RPC. One client in `services/providers/http_client.rs` sets them for every door; an answer past its door's bound stops being read there and is a network fault of that call, as a timeout is, never an invalid answer and never "not found". The Arcade event stream keeps no total time and caps a line, and a frame's data, instead; past it that connection ends and the task reconnects. No honest answer changes, and the redirect policy and proxy reading are unchanged.
- Six answers of the 0.13.10 release that this line lacked:
  - `createAction` picks as change, and counts when it sizes the change,
    only a coin the store holds as spendable, whether or not the action
    accepts delayed broadcast.
  - The unfail task opens an output of a transaction it recovers only when a
    provider answers it unspent, its row records no spender, and no
    transaction the store holds that is not failed spends it. The write that
    recovers the transaction records each output it leaves closed as an
    `outputWithheld` monitor event, which no purge deletes. The event goes
    when the output opens, when a completed transaction the store holds
    spends it, or when a provider answers it spent with proof. Until then
    each pass tries the output again, at most 20 a pass: after a pass no
    provider answered,
    after one that found the store busy, and after a process that stopped
    before the output was opened. 0.13.10 and the reference try it once.
  - An `unfail` request the task finds no proof of goes back to `invalid`
    only if it still reads `unfail`: a word written while the service was
    asked stands.
  - `find_or_insert_user` answers every simultaneous call for one new
    identity with the same row: one call is told the user is new, and that
    call writes the default basket. A call could answer a unique-constraint
    error.
  - `signAction`'s failure text says the coins were released only when its
    own abort answered. After an abort that found the store busy or erred it
    says that instead.
  - The migration `007_transactions_updated_at`, an index, is in the list. It
    runs at the next open of a store that lacks the index, so that one open
    writes, and answers busy if another process holds the store.

### Hosts

- The take per transaction, closed at seven places. What a host sees:
  - After an accepted Arcade `/txs` batch the caller waits at most five
    seconds more for the members' own statuses: eight are read at once
    (`ARCADE_STATUS_CONCURRENCY`) under one deadline for the whole batch
    (`ARCADE_MEMBER_READ_DEADLINE`). A member not answered by then has no
    entry, as one whose read failed. An ancestor the broadcast memory holds
    as `accepted` by this Arcade is not read again; a caller's own txids
    always are.
  - A bundle whose every transaction carries its merkle path is answered by
    Arcade with `status: "nothingSent"` (`POST_BEEF_NOTHING_SENT`,
    `PostBeefResult::sent_nothing`), where it answered `"success"`: it is no
    success, it does not make Arcade the provider asked ahead of the others,
    and no memory row is written. A host that matches on `status` reads the
    new word.
  - `WhatsOnChain`'s body `txn-already-known` is a fault again, so the
    transaction waits for another word; `already in the mempool` and
    `already in block chain` stay acceptances.
  - A transaction one instance accepts by name and another names a double
    spend is not taken on that answer: its own status is read once, and it
    is `unproven` only where a status source holds it. The broadcast memory
    records such an acceptance as `handed`.
  - A `WhatsOnChain` status entry with an error word, confirmations or not,
    and a Bitails, Arcade or ARC status document about another txid, read
    `unknown` where they read `known` or `mined`: `Arcade::get_tx_status`
    and `Arc::get_tx_data` answer `None` for such a document, so it credits
    no transaction, gives no merkle path and is `Unknown` in
    `get_broadcaster_statuses`.
  - The send-waiting pass posts a request only while it still reads `unsent`
    or `sending`. Its take never reopens a `completed` request, and reopens
    an `invalid` or `doubleSpend` one only where a row of the transaction is
    live.
    `sendWithResults` of `send_waiting_transactions` answers `failed` or
    `completed` for a row the take left alone, where it answered `unproven`.
    A row released on no evidence is still recovered by a take, as before.
  - `find_proven_tx_reqs` returns each request's stored word as its status
    and filters by it. It answered `Pending` for every word but five, and a
    filter by `InProgress`, `NotFound` or `DoubleSpend` missed the rows this
    crate wrote. A synced request is stored in the spelling every query
    reads (`inProgress`, `notFound`, `doubleSpend`); rows an earlier sync
    left in lower case are found too. No variant was added.
- A coin that a transaction of the wallet still standing spends is opened by
  no `abortAction`, no abandoned-action pass and no retired chain, and of the
  transactions that share a coin the change of one is offered (#967). "Stands"
  is any status but `failed`. What an application sees: `listOutputs`, the
  balance and `createAction` leave change out in the cases below, and offer it
  again by themselves when the case ends.
  - Who spends a coin, and what is built on a transaction, is read from the
    transactions' bytes, whatever clock stamped them and whichever store
    brought them: `outputs.spent_by` names one spender of a coin that can
    have several. Every write that opens a coin or brings one asks it (an
    abort, a release, a sync, `internalizeAction`), from an index of what
    each transaction spends (`tx_inputs`, migration 010), which each write
    that stores a transaction's bytes keeps.
  - For operators: the first start after the upgrade takes longer, once, and
    needs no step of yours. The store reads the bytes of the transactions it
    already holds into that index before it serves its first call
    (`make_available`). A store of 10,000 transactions of ten inputs each
    took under half a second, 100,000 took 4 to 5 seconds, and 1,000,000 took
    3.5 to 4 minutes, its file growing from 4.5 to 6.1 GB. It logs how far it is every 5
    seconds, writes in batches, and goes on from the last one if it is
    stopped. A host with a start deadline should allow for it.
  - A host does not run an older version (0.13) on a store this one has
    opened; if it has, `StorageSqlx::index_inputs_again()`, called once by this
    version after `make_available()`, reads the whole index in again and mends
    it. Every opening looks for what an older version left by itself, before it
    serves a call: the rows it added, and those of `transactions` it stamped
    since, are indexed, and a coin it left open that a payment which stands
    spends is closed. One thing leaves no trace to look for: bytes that the
    older version's sync put in a row the store already had, stamped by the
    other store with a time from before this version's last look, where that
    store sent neither a request nor a proof of the transaction with them. No
    trigger, table, index or column is added for this. A start with nothing
    new pays under 2 ms, at 100,000 transactions as at 10,000, and looks at
    each open coin: 11 ms with 10,000 of them, 0.2 s with 100,000, and 0.3 s
    and 3 s where the disk has not been read since the machine started. What
    this version wrote since its marks is read again, 2 s for 100,000 transactions,
    and the marks move once that is over 1,000 rows.
  - A coin that arrives after the payment that spends it, by
    `internalizeAction` or a sync, is stored closed, held by that payment.
    It was listed, and `createAction` took it.
  - An action made with `signAndProcess: false` holds the coins it names from
    the moment `createAction` answers, those the wallet does not hold yet
    included: one that arrives before the action is signed is stored closed,
    held by the action. It was listed, and a second action could take it.
    `signAction` refuses an input that another action of the wallet has taken
    meanwhile: `the input <txid>.<vout> is spent by another action of this
    wallet (reference <reference>)`. The refused action stays as it was, and
    can be aborted.
  - A coin of a payment that a word ended (`doubleSpend`, or an abort the
    network then took back) stays closed at a later abort, until the
    `Monitor`'s re-check of locked inputs hears from a provider that it is
    unspent. It opened at once, though the network could hold that payment.
  - A payment that stands and whose stored bytes cannot be read may spend any
    coin, so what an abort or a release would open for its user stays closed
    while that lasts; the ended payment's request carries a note,
    `heldBesideUnreadable`, that names the unreadable one and says that
    aborting it ends the hold. The coins open when the bytes are found: in
    another copy the store holds, else from the services, which the
    `Monitor`'s unfail task asks by the txid; bytes that hash to it are
    stored. Or when the payment ends as any other does: by `abortAction`, a
    competitor's checked proof, or the end of a received payment nobody took.
    No wait ends it, and no answer that it is not known: a `noSend` payment's
    caller may hold a good copy and send it later. A store with no such
    payment asks nobody.
  - Two transactions that stand and spend one coin cannot both be mined. The
    change of the mined one is offered, else of the one the coin's row names,
    else of the oldest; the others', and that of what is built on them, is
    withheld. What is withheld is kept between two listings, and read again
    after a write that can change it or any write of another connection. It
    takes no connection of its own.
  - A payment kept with `noSend` and aborted, which the network takes after
    all, has its change back also where the status review ran in between: the
    review closed it, the abort's mark did not name it, and it stayed closed
    for good. The mark of an abort made by an earlier version names no
    output, which is read as "not known which": its change comes back by the
    payment's own output rows. Where an earlier version had already taken
    such a payment back and left its change closed, the `Monitor`'s first
    proof pass after the upgrade records that change, once a store, and its
    unfail task opens it when a provider answers that it is unspent.
  - The change of a transaction built on one that is `failed` is withheld
    while that one is, to any depth, though another built on it is mined.
    What is built on a `completed` transaction is offered. A transaction
    keeps its own coins while it stands.
  - A transaction with one built on it `completed` on a checked proof is in
    the chain, whatever the wallet did to it: none of its inputs is offered,
    `abortAction`, a broadcaster's refusal, the status review and the end of
    a hold do not end it, its child's change is offered, and its own proof is
    asked for until it is stored (a fetch, never a post; not where the store
    holds no bytes of it). It says nothing of the others built on it.
  - A sync that brings a transaction closes the free coins it spends, and
    asks the chain tracker of a proof it brings where that proof shows such a
    parent. Where the tracker cannot answer, the next read of the proof asks.
  - A retired chain ends the transactions built on it that were not signed or
    not sent yet too, and gives a coin back only in the write that ends the
    transaction it was held for.
  - Limits. The coins an unsigned action names from outside the wallet do
    not travel by a sync; the store that signs it closes them then. A pair of
    payments over one coin made before this version is not known until one
    of the two changes status. What is withheld is change:
    an output in another basket is listed as before. The transaction that
    lost its coin to a mined one is not ended here (#944).
- A closed coin comes back by the `Monitor` alone, and only while its
  transaction stands:
  - For hosts: the Monitor now runs the re-check of the inputs a failed
    transaction still holds (`recheck_locked_inputs`), as the last step of
    the `unfail` task, at most 20 of those due a pass, on the re-check's own
    back-off of 1 to 64 minutes. A host that calls it itself may stop or go
    on: an input is asked about only when it is due. A host that had turned
    the `unfail` task off keeps its own call.
  - The re-check returns a coin only when no transaction the store holds
    that is not failed spends it, the rule the unfail task has for an output
    it opens. While one does, a provider's unspent answer reads `Unknown`
    and the coin waits on the back-off.
  - The write that opens a coin, in either, reads the store itself: the
    coin's transaction has not failed, its row names no spender or a failed
    one, no transaction the store holds that is not failed spends it, and no
    proven spend is on record at it. A write that recovers or completes a
    transaction is stamped with its own time, not the time its pass began.
  - Two callers of the re-check at once keep one record right: a
    `spent-proven` verdict is never written over by another, and a record's
    count of attempts never goes down.
  - An output withheld because the store holds a spender of it is tried
    again until that spender completes, so it comes back, on a provider's
    word, when the spender fails.
  - A pass of the unfail task tries at most 20 withheld outputs, those of
    the transactions it has just recovered included, 700 ms between any two
    asks, as the re-check now pauses too (`STRANGER_SPEND_LOOKUP_PACE`, 350 ms
    before). The outputs of one large transaction may take several passes.
- For hosts: `WhatsOnChain` with no API key sends at most three requests in
  any one second, whoever asks: one gate a process gives each request its
  turn, the break-glass header read included. A call beyond the three waits
  for its turn, at most three seconds; one whose turn is further away answers
  `RateLimited` at once with no request sent, and the ladder asks the next
  explorer. With an API key nothing waits, as before: a key's rate is its
  plan's, and a 429 closes the gate for its Retry-After. Processes that share
  one address each count their own three.
- For hosts: a call that builds a BEEF (`listOutputs` with whole transactions,
  the BEEF rebuilt for a broadcast) no longer waits at that gate for proofs it
  can answer without. Its asks for the merkle paths of transactions the store
  holds share one second; one not answered by then is dropped, unsent where
  its turn had not come, and the transaction travels without its proof, its
  ancestors with it, as when no provider has the proof. A transaction asked
  about is not asked about again by any such call for 90 seconds, unless its
  proof was stored; one that second, or a call's eight asks, did not reach
  waits as long, and the next call after that begins with those, the longest
  waiting first, so eight that wait for their block are all asked about within
  three such intervals, and twelve within two where the provider answers at
  once. The proof task keeps its own schedule and its proofs are read from the
  store at once. `listOutputs` with eight transactions waiting for their block,
  beside a pass of the unfail task: the first call 1.0 s (4.0 s before), the
  next 3 ms with no request (4.4 s), three at once 1.0 s (9.0 to 10.1 s).
- sqlx is required as `"0.9.1"`, a caret range, where this line asked `"0.8"`; it takes the bundled SQLite that RUSTSEC-2026-0459 asks for (`libsqlite3-sys` 0.39.0 or later). A host that names sqlx's types (`StorageSqlx::pool()`, `writer()` and `write_tx()` hand them out) moves its own sqlx to 0.9, and builds with Rust 1.94 or later. A host that keeps a lock runs `cargo update -p libsqlite3-sys` as well: a lock made before the move can keep the older SQLite, which sqlx 0.9.1 still accepts. A store written before the move opens unchanged.
- Nothing is pinned exactly: a host of this line builds against `bsv-rs` 0.11.x from the registry (0.11.3 or later), and `cargo update -p bsv-rs` takes the library's patches. A host built on this crate's published prerelease moves its own `bsv-rs` requirement to `"0.11"`: a host still asking `=0.9.0-beta.10`, any other 0.9.0 prerelease, `"0.9"` or `"0.10"` does not share this crate's `bsv-rs`. The key library's types this crate hands out changed with it: `Outpoint::txid` and the action and output txids are `Txid`, `ListOutputsResult::total_outputs` is a `u64`, `ReviewActionResult::txid` is an `Option<Txid>`, and the certificate field maps are `SeededIndexMap`. The library's `docs/MIGRATION-0.9.md`, then its `docs/MIGRATION-0.10.md` and `docs/MIGRATION-0.11.md`, is the guide to each and to a host's own call sites; two of its answers a host of this crate may meet: the default BEEF link bound takes a plain single-parent sweep of 616 outputs (587 was refused at `=0.9.0-beta.10`), and `Transaction::from_ef` holds each input's spent output aside (`input.spent_output()`) rather than linking a source transaction.
- The storage client reads a remote store's double-spend review whose result names no txid (the empty text, the reference's `''`, as this crate's own create door now writes it) as the review, `ReviewActions` (`WalletReviewActions` at the boundary), in the reference's bounded case: one `doubleSpend` result with its competing txids and competing BEEF, no send results and no transaction beside it. It answered the generic storage error. A result of 64 zeros, as a store on the 0.9.0 prereleases writes it, still reads as the review, its txid 32 zero bytes; a txid neither empty nor 64 hex digits, or the empty text outside that case, is refused as before.
- A command that opens a store another process holds no longer answers a migration error: it opens, and its next write answers busy. A store that still holds a row a migration must move answers busy at the open itself, and the next open moves the row.
- A transaction posted in a bundle whose answer accepts the bundle with no
  entry naming that transaction stays `sending` until its own word: its
  status is read once, it moves to `unproven` only when a status source
  holds it, and otherwise the send-waiting pass asks again. The create
  door's `sendWithResults` answers `sending` for it. A host's own
  `WalletServices` whose acceptance names no txid is read the same way;
  `MockWalletServices`' configured success that names no transaction now
  answers for each posted txid by name, and its configured status success
  answers `unknown` by name for each asked txid it names nothing of.
- A pass that could not look ends nothing: the host's undelivered retire
  (`retire_undeliverable_txid`) and the poisoned-chain retire
  (`retire_poisoned_chain`) answer `ServiceError` ("no status source
  answered for <txid>: nothing retired, ask again") with nothing written
  when no status source answered for the transaction or the status call
  erred; the host asks again.
- An event-stream seen frame (`mark_transaction_seen_on_network_by`, the
  callback's status write) is one store write with nothing awaited ahead of
  it: no service, no tracker and no reader-pool read comes before the
  writer, so a held store answers `StoreBusy` after the writer's one wait.
  A frame the take refuses (a stored competitor proof with its root-check
  record) or that waits (a stored competitor proof with no record: the
  note `takeNotCounted`, why `storedProofNotChecked`) lifts no row and
  answers `false`; the send-waiting pass applies or refuses a waiting lift
  once the tracker has answered for the stored proof. A failure of the
  take's record rolls the lift back and the frame answers the error.
- A `PostBeefResult` entry under a txid is the broadcaster's answer for
  that txid. Right after an accepted Arcade `/txs` batch (its summary is
  in the result's notes), the provider reads each posted member's own
  status from Arcade (`GET /tx/{txid}`: one read a member, no retry)
  and writes an entry under that txid from that
  word: accepting, `rejected` (the result's `status` is then `error`), or
  a fault for a word Arcade does not define; a member whose read fails or
  that Arcade does not hold has no entry, and its status is read as
  before. Its `/tx` answer is an entry under the txid it names; a refused
  `/txs` batch is one fault entry for the subject (`service_error`), not a
  rejection; a BEEF whose every transaction carries a proof submits
  nothing and carries no entry (`nothingSent`, the note
  `postBeefAllProven`). Classic ARC
  reads the status of every posted txid its submit did not answer, and an
  item of its `/v1/txs` answer that names no txid is no entry.
- At its next open a store turns every broadcast-memory row that reads
  `accepted` into `handed`, once: migration `009_broadcast_memory_handed`,
  behind the `monitor_state` row `broadcast_memory_handed_pass`, written in
  the same write (`migrate()` now reports `009_broadcast_memory_handed`).
  A store another process holds answers busy at that one open; every
  later open writes nothing. An old receipt presented again whose only
  record is such a row is not read as taken: the door posts it and holds
  it until a word names it. The pass runs ahead of `006_held_receipts`, so
  that one open also moves to `sending` a received `unproven` row whose
  request is still `unsent` or `sending` and whose only record of a take is
  such a row.

- The bounds: a 10 s connect time on every door; explorers 64 MiB (one transaction of 32 MiB as hex), ARC and Arcade REST 8 MiB, the block header service, Chaintracks and the header fallback 4 MiB, the fiat rates 256 KiB, the unauthenticated storage door 16 MiB (the authenticated door's own application bound) with a 30 s total time per call (`StorageClient::set_timeout`; it had none), the Arcade event stream 1 MiB a line and 1 MiB a frame's data, where each data line counts its value and one for the line itself (a frame of many short or empty data lines meets the cap as a frame of long ones does). The existing total times stand (30 s for the providers by default, 15 s for the header fallback, 10 s for the fiat rates). When an answer meets a bound the host sees `Network error: ... the answer passed this door's bound of <n> bytes; the read stopped there` for that call (an explorer ladder asks its next rung), and on the event stream `SSE stream: a line passed the stream's bound of 1048576 bytes; the connection ends there` in the task's log before it reconnects.

### Fixed

- An output's locking script is answered whole, whatever its length (#997). `createAction` and `signAction` keep a script longer than 10,000 bytes (`max_output_script`) out of the output's row. `createAction` read it back when the caller spent such an output; every other reader answered the row as it is. Every reader now reads it back from the transaction's bytes the store holds. What a host sees
  - `listOutputs` with locking scripts, `listActions` with output or input source scripts, `find_outputs` and `find_output_by_outpoint` answer the script where they answered none. A sync chunk carries it, so a backup's row holds it whole.
  - The monitor's reviews of a coin (the locked inputs' re-check, the withheld outputs, the walk of a dead chain) ask the services about it with its whole script, where they asked with an empty one.
  - The script is the output's by the bytes themselves: a stored copy that hashes to the txid is parsed, and the answer is the locking script of its output `vout`. The row's `script_offset` and `script_length` stay as stored and decide nothing, in `createAction` too, so a wrong place in a row never answers other bytes. A call reads a transaction's bytes once, however many of its outputs it answers and in whatever order.
  - Where the store holds neither the script nor such a copy, the transaction has no output `vout`, or the row's own `txid` is not that of the transaction it links to, the call answers `Storage error: the locking script of output <txid>.<vout> is not held: ...`. `listOutputs` asked for locking scripts is one such call. A sync chunk is not: it carries that output's row as stored, without the script, and every other row whole. `createAction` over such an input keeps its text, which names the output. A review asks nobody about the coin and tries it again later.
  - An output of an action not signed yet may still carry no script: there is no transaction yet.
  - A newer output row that a sync brings without its script leaves the script the receiving store holds for that txid and vout.
  - A synced output row with a value out of its range (a `script_length` past 32 bits, for example) ends the chunk with `Storage error: the row of output <id> cannot be read: ...`, where it panicked.
  - No schema change, and nothing for a host to do. A row that holds its script costs no further read.
- `WalletSigner::sign_transaction`, `sign_input` and `apply_templates`, and `set_input_sequence`, take exactly one whole transaction, with or without inputs or templates to act on. Any other bytes are `Error::ValidationError`, `not one whole transaction: <reason>`.
- `WalletSigner::sign_input` answers `Error::ValidationError` for an input index the transaction does not have, as `set_input_sequence` does, and so does placing an unlocking script. The signer reads a transaction with `bsv-rs`'s `Reader`, each count and length against the bytes that are there.
- `WalletStorageManager` answers `storage_identity_key()` and `storage_name()` for its active store; before the first open for the store ahead in its order, and with no store the empty text.
- `n_lock_time_is_final` compares a lock time in seconds with the whole clock, past 2106 too, and answers an error where the system clock reads a time before 1970.
- `Arc::new`, `Arcade::new`, `WhatsOnChain::new` and `Bitails::new`, and so `Services`, answer `Error::InvalidArgument` for a configured API key, deployment id, callback URL, callback token, wait-for status or extra header that a header cannot carry (a line end or another character that is not printable ASCII). `Services` answers the same for the block header service's API key. The error names the provider and the field, never the value. The headers are built once, with the provider.
- A stored transaction whose bytes do not read as one whole transaction costs its own chain, not the pass or the wallet:
  - The send-waiting task sends another stored copy whose bytes hash to the txid, where there is one. With none it asks a status source about the txid: one the network holds is `unproven`, one it does not know ends by the rule of a request that can never be sent (the request `invalid`, the transaction `failed`, its inputs still held by it), and with no answer it is asked again later. A request with a broadcaster's acceptance on record is not asked about: it stays as it is, its coins held, each pass names it in the health, and a frame that says the network has seen it moves it on, as for whole bytes that keep being refused. The pass goes on to the next request, and the task's result and the monitor's health name the txid.
  - `createAction` answers `the stored bytes of <txid> are not a transaction: <reason>` for a coin whose ancestry holds it, and spends every other coin as before.
- `processAction` takes a `rawTx` that is exactly one whole transaction, read by `bsv-rs`'s `Transaction::parse_script_offsets`. Any other bytes are refused with `Validation error: raw_tx is not one whole transaction: <reason>` before the action is looked up, and the action stays as it was.
- After a panic while one of them is held, the provider lists, rates and broadcast memory of `Services`, the store's settings, services, name, identity key and known users, the manager's settings and services, and `InMemoryBroadcastMemory` answer as before it. `lock_utils::lock_read` and `lock_write` take the value back and never answer an error; the module says what each lock holds and why its value stands.
- A panic in a monitor task costs that task one cycle. It is caught and recorded as a failed run under the task's name, and the task runs again at its next cycle. `Monitor::health()` says so until a run of the task succeeds: `all_tasks_healthy()` is false, `consecutive_errors` counts it and `last_error` reads `Internal error: panicked: <message>`. A `setup()` that fails is recorded the same way and tried again at the next cycle.
  - `Monitor::run_once()` goes on past a task that panics: that task's `TaskResult` has no items and the message as its one error. It now records each task's run in the health. A task that answers an error still ends the run with that error.
  - The Arcade event loop is started again at the task's next cycle when it ends, and the health says that it ended when it ends. An event whose handling panics is recorded in the health and the events after it are applied. The health tells of it until a later event is applied; a cycle in which none was clears nothing.
  - A reorged header whose processing panics counts one of its tries and goes back in the queue, and the headers after it are processed in the same pass.
  - A proof pass that panics is made again at the next cycle, not at the next block header.
- The storage sync's reader (`get_sync_chunk`) answers for a store that
  holds a transaction linked to its proof, where the call failed and such a
  store could not be backed up (#839). The link travels as the proof's txid.
  A user's chunk carries the proofs and the requests of that user's
  transactions alone. The rows are sent in the reference's order, proofs
  first and requests last, whatever order the offsets are listed in, so in a
  sync of several chunks a request follows the transactions its `notify`
  names. A stored block hash that is not 64 hexadecimal characters is sent
  empty. `listActions` with `includeInputs` reads a stored transaction of
  empty bytes as none, where it answered a reader underflow. For hosts: a
  store on 0.13.9 or 0.13.10 takes a chunk in this order and links the
  proof; one on 0.13.8 or earlier, or on 0.14.0-beta.1 to beta.10, takes the
  order but refuses a chunk with a linked transaction (it writes the link
  into its integer column, a foreign key failure), so update the receiving
  store first (`tests/sync_rows_tests.rs`).

- A `Monitor` over a `WalletStorageManager` works as one over its active store
  (#839): the manager passes `mark_transaction_seen_on_network`,
  `mark_transaction_rejected`, the `_by` form of each,
  `queue_competitor_proof_asks` and `ingest_push_proof` to it, where the
  trait's defaults answered, so a status frame is taken and a proof it
  carries is checked and stored (`tests/manager_monitor_calls_tests.rs`).

- `WalletStorageManager` answers as 0.13.10 does (#839), and in seven places
  where 0.13.10 does not:
  - After `set_active` the running manager acts on the new active at once:
    `get_active_store` names it and the next `createAction` writes there.
    `set_active` holds the sync lock from its backup to its end, as the
    reference does: an action accepted beside it is on the new active, and a
    call made meanwhile waits for it (30 seconds at most, then
    `Error::LockTimeout`; the lock is held about 6 seconds on a store of
    10,000 transactions with one empty backup, and 3.5 with one that holds
    them). A switch whose backup did not end leaves the manager on the active
    it had. A sync that waited behind a switch acts on the active and the
    backups the switch left.
  - Only `set_active` moves the active of a running manager:
    `add_wallet_storage_provider` never does, where the reference's chooses
    again from the rows. The store added joins as a backup when its row names
    the active, or either side of a switch not finished, and as a conflicting
    store otherwise. An add dropped or failed part way leaves the store with
    no role until the next `make_available`, or a `set_active` to it, opens
    it and gives it one; that `set_active` then copies the active's rows to
    it before it moves there.
  - The manager tells stores apart by the object it is given: give it each
    store once. An object already listed is not listed again, by
    `WalletStorageManager::new` or by an add, which finishes what an earlier
    add left (opens it, gives it its role); two objects are two stores, one
    storage identity key or not (`tests/manager_added_again_tests.rs`).
  - The manager acts for its own identity alone: a call whose `AuthId` names
    another is refused, `Access denied: Identity key mismatch`. For its own
    it sets the user number the active store holds, whatever number the
    caller gives or none, so a `Wallet` built before the switch keeps working
    after it; a certificate row that names another user is refused. A held
    payment's refusal quotes the words of this wallet's own post after a
    switch too.
  - The services the stores share record broadcasts in the active store's
    memory, after a switch and after a store is added too; they used the last
    store's. A backup holds the services alone.
  - `Wallet::new` over a manager runs on a tokio runtime of either flavour,
    where it panicked (#855).
  - A sync asks its reader by the offsets in the reference's order, the only
    order a reference server takes.
  - From 0.13.9: every sync entry refuses an identity that is not the
    manager's; a sync refuses two stores of different chains (`mainnet` is
    `main`, `testnet` is `test`), a writer's answer that carries an error,
    and an unfinished answer to a chunk of no rows; a pull keeps the
    wallet's own active store whatever the reader's row names; `set_active`
    runs one at a time, writes each store's row by that store's own user id,
    and after a failure part way is finished by the same call or undone by a
    call back, the active answered as not enabled meanwhile; no state lock is
    held while a store answers, stores are opened once, and a store being
    added takes no role from the others until it is open.
  - For hosts: `set_active` chooses by storage identity key, so each store a
    manager holds needs a key of its own; a key two of them carry is refused.
  - For hosts: gate writes on `is_active_enabled`; a call that failed part
    way or was dropped may have moved some stores' rows. A store added then
    leaves the manager on the active it had, not enabled, until `set_active`;
    so does one added to a manager whose active's row names it: call
    `set_active` with its key to move there (when every store's row
    already names that store the call answers ok and moves there, where it
    answered a refusal and the manager had moved on its own)
    (`tests/sync_set_active_tests.rs`, `tests/manager_running_tests.rs`,
    `tests/manager_switch_tests.rs`, `tests/manager_open_roles_tests.rs`,
    `tests/manager_identity_tests.rs`).

- The storage sync's writer (`process_sync_chunk`) stores a chunk whole or
  not at all: its rows, its user row, its sync state and its id map go in
  one write (#839).
  - A chunk finds the rows an earlier chunk of the same sync brought when
    each is a call of its own, as a remote peer makes them (#297): an output
    keeps its basket and its spender, and labels, tags, certificate fields
    and commissions are stored, where they were left out. The ids are kept
    in `sync_states.sync_map` in the reference's form, with the counts a
    peer takes its next offsets from; a sync with no `since` and every
    offset 0 starts with none. A new request's `notify` names this store's
    transactions.
  - A request's word that another write sets while a chunk waits for the
    writer is compared with the chunk's, not overwritten unread.
  - Refused, with nothing stored, as 0.13.10 refuses them: a chunk whose
    source, destination or user is not its request's; a user row of another
    identity; a user the store does not hold; an output whose basket the
    sync has not mapped; one source id for two rows.
  - The reader sends a block hash in lower case.
  - For hosts: a chunk no longer creates its user, so a host that calls
    `process_sync_chunk` directly calls `find_or_insert_user` on that store
    first (`tests/sync_writer_tests.rs`).

- Opening a store that needs no migration takes no write: a migration's
  data statement (006's `UPDATE`) runs only after a read built from its own
  condition finds a row it would change, so `make_available()` on a store
  another process holds opens at once. A busy store at open, when a
  migration must write, answers the store's busy word (`StoreBusy`, the
  wallet's `wallet busy`), never `MigrationError`; any other failure of a
  migration stays `MigrationError` with its name
  (`tests/open_writes_nothing_tests.rs`).

- A take is recorded for a transaction only from a status word about that
  transaction, through the one take write. An event-stream frame that says
  the network has seen or mined a transaction lifts its rows through
  `apply_take_on`, as every other take does: refused beside a competitor's
  checked proof, waiting beside an unchecked stored one, the request
  `unmined` and every row of the txid neither `failed` nor `completed`
  `unproven`, the provider's take recorded in the same write. At every post
  of a bundle a row is lifted only on a result entry that names its txid
  with an accepting word (the receive door, the wallet's own post, the
  stored post, the send-waiting pass); an overall success or an entry about
  another transaction of the bundle lifts nothing of it.
  The broadcast memory's `accepted` is a word about that transaction:
  `Services` records it for a txid only from an accepting entry that names
  the txid, and records every other transaction of a delivery a provider
  took as `handed` (`BROADCAST_STATUS_HANDED`), a word that is neither a
  take nor network evidence, that no ladder word yields to and that the
  abort guard reads as it reads an acceptance.
- A batch whose answer names no transaction no longer leaves its members
  waiting for a status pass: right after an accepted Arcade batch each
  posted member's own word is read from Arcade, so a child posted with an
  unproven parent is counted in the call when Arcade's word for it
  accepts, and its change funds the next action at once.
- The hint an immediate post leaves on its request (`createAction`,
  `signAction`, `internalizeAction`) is written only while the request
  still reads `unsent`, `sending` or `unprocessed`: a word another write
  sets meanwhile stands. So does one set beside the note `internalizeAction`
  leaves for a post no instance took, and a history note another write
  adds beside either, or beside the send-waiting task's hint, is kept, as
  is one added while a named competitor is queued or a broadcaster's
  refusal is noted.
- An event-stream seen frame recovers a `failed` outgoing row released on
  no evidence (`unproven` again, its free inputs spent by it) also where
  the transaction has no live row and its request is `unmined`, `completed`
  or purged, and records no `seen` beside a `failed` row with a proven
  spend of its input on record, as every other take answers.
- No entry is written that no broadcaster gave: an ARC batch item that
  names no txid is not attributed to a posted transaction by its
  position, and Arcade's arm for a BEEF whose every transaction carries a
  proof writes no entry under the requested txids.
- Rows written by earlier versions for the members of a batch hold
  `accepted` for every member; the pass above turns them `handed` once a
  store, so no reader takes them as a word about that transaction. A row
  written `accepted` after the pass is never touched.
- A broadcaster's own answer that it already holds the transaction is a
  take. Bitails' error code is read as a JSON number or a string, so its
  `-27` (already in the mempool) is the accepting entry and its `-25`
  the double spend or orphan it names; WhatsOnChain's `already in block
  chain` body is an accepting entry beside `already in the mempool`.
- A question that could not be asked is not an answer: the alive check
  answers alive, not alive (a status source that answered does not know
  the transaction) or could not look (no source answered, or the call
  erred), and none of its callers retires, fails or releases anything on
  could not look.
- A mark written on a checked proof is lowered only by evidence about that
  same proof. A `spent-proven` verdict is kept, with its schedule, when a
  later write brings `unknown` or a hint, and a coin that carries one is
  never released on an explorer's unspent set; the descendants' walk keeps
  a transaction already ended on a checked double spend (its inputs'
  verdicts and its request's `doubleSpend`). The proof task's competitor
  ask keeps the competitor's proof row and the store's root-check record
  for it in the write that retires the action, walks the descendants of
  every row it ends (a received row's own spends included), and asks and
  retires once a request however many rows of the txid the store holds.
  Evidence against a transaction beside a word is a proof this store
  checked: a stored competitor proof counts with its root-check record;
  one with none is asked of the tracker before the word is written
  (confirmed, its root is recorded and the received row ends; refuted, the
  row keeps its word; with no tracker, or one that errs, the row ends and
  the request records it as ended beside a proof this store had not
  checked, `endedBesideUncheckedProof`, why `trackerNotAnswered`, with the
  competitor's txid); and a `spent-proven` check at one of its input outpoints counts unless
  its recorded spender (a proof row this store checked whose bytes spend
  the outpoint, found by the outpoint) is the transaction itself, or none
  is on record and the transaction holds a proof this store checked. The
  competitor ask reads our inputs from bytes that hash to our txid, and a
  demoted proof makes a request only for a txid the store holds a
  transaction row of (`src/storage/sqlx/checked_mark_tests.rs`,
  `checked_evidence_tests.rs`, `checked_walk_tests.rs`,
  `checked_spender_tests.rs`, `checked_word_ask_tests.rs`).
  Hosts: a coin a checked proof showed spent stays withheld through later
  retires of the transactions around it. A take beside a stored competitor
  proof asks the tracker of its root: confirmed, the take is refused (for
  a proof row with no root-check record the take's write records it);
  refuted, the take is applied; with no tracker, or one that errs, the
  take waits, nothing raised and a `takeNotCounted` note on the request,
  until a later take finds a tracker answering.
- A held receipt ends on evidence about its transaction, not on a
  request's word alone. Where several users of one store hold a row of
  one txid, a request's word (the sender's abort, a host's retire, a
  broadcaster's refusal of the sender's post) ends the sender's own
  outgoing rows; a received row beside it keeps its word (held `sending`,
  or `unproven` where an instance took it), its outputs and its count,
  and ends on its proof (`completed`) or on a competitor's checked proof
  (`failed`, its outputs voided). Evidence the store holds on record (a
  stored competitor whose bytes spend one of the transaction's input
  outpoints, or a `spent-proven` check at one) ends every row of the
  txid. The status review's check 1, the retire write, the
  broadcaster's fatal verdict (`mark_transaction_rejected`) and the
  `sendWith` send of a named txid (which now moves the caller's own rows
  of it alone) follow the rule
  (`src/storage/sqlx/held_receipt_scope_tests.rs`).

- `signAction` sends the transactions named in `sendWith` with the
  action in the call. A named transaction that is the caller's own
  `noSend` action is posted with the signed action in one post, and each
  reads `unproven` when a broadcaster takes them (`sending` when none
  does, a hint the send-waiting task asks again), as the reference's
  wallet posts `[...sendWith, txid]` in one post (ts-stack 57c5f130
  `storage/methods/processAction.ts` 124, 148). It was queued `sending`
  and left for the send-waiting task while the action was posted alone.
  `createAction` with `signAndProcess` beside a new action now posts the
  same way, through the same function (`src/wallet/send_set.rs`). A named
  txid that is not the caller's `noSend` action (unknown, another
  user's, ended, or already on its way) is answered as before and not
  carried (`tests/sign_door_send_with_tests.rs`).

### Changed

- An action that is `noSend` beside a non-empty `sendWith` is refused at
  both doors, `createAction` (with `signAndProcess` or deferred) and
  `signAction` (its `noSend` said at the sign or kept from its create),
  with `Validation error: noSend and sendWith cannot be combined: a
  noSend action is not sent, and sendWith sends the named transactions
  with this action` (`InvalidParameter`), before anything is built,
  signed, written, reserved or queued; a deferred action stays unsigned
  with its session. Both were queued `sending` for the send-waiting task
  to post, a transaction its caller said not to send. The reference
  throws before its commit (`processAction.ts` 429-443). A `sendWith`
  alone, with no inputs and no outputs, builds no action and keeps
  sending the named transactions (`the_create_door_refuses_no_send_beside_send_with`,
  `the_sign_door_refuses_no_send_beside_send_with`).

- The published crate carries the source, the tests, the test vectors, the
  examples, the bench sources and the documents a host reads
  (`docs/ARCHITECTURE.md`, the two divergence registers, the storage wire
  audit, the key-file format, the provider notes, the README, this file and
  the license), by an `include` list in `Cargo.toml`. It no longer carries
  the repository's own working files: the per-folder `CLAUDE.md` notes, the
  audit, handoff, lane and census documents, `.github`, `tools`, `scripts`,
  the lint and release configuration. They stay in the repository; nothing a
  build, a test in the package or docs.rs reads moves.

- `internalizeAction` holds a received transaction that carries no
  checked proof and that no broadcaster took (the owner's ruling of
  2026-11-17): the door writes its transaction `sending` (it wrote
  `unproven`), its request `unsent` as before, and keeps the transaction,
  its request and its output rows. Held, every output it gives the wallet
  (a wallet payment or an application's basket insertion) is not listed,
  not counted and not offered by any rule. When an instance takes it (the
  door's own post, the send-waiting task's post, an Arcade SEEN frame, a
  status source holding it) it is `unproven`, counted, and offered under
  the action's `underReceivedRule` label as before; a proof makes it
  `completed`. A proof the door checked and the proof gate deferred is
  `unproven` with an `unmined` request as before. How often and to whom
  the monitor posts a held transaction is unchanged (one post at the door,
  one per due send-waiting tick).
- What makes a new receipt taken at the door: a broadcaster's take the
  store recorded (an instance accepting it, a status source or push seeing
  it, a block mining it), the door's own post drawing an acceptance, or a
  stored proof whose root was checked (a chain tracker confirmed its root
  at its height before it was stored, or when a read checked it). A
  request's word alone does not, nor does a proof row no tracker checked,
  such as one a sync chunk merged: a receipt beside any request with no
  recorded take and no stored proof whose root was checked is held. The
  per-user `review_status` moves a held receipt to `unproven` only on the
  same evidence, and to `completed` only with its proof linked; the
  wallet's own outgoing `sending` row heals on its request's word as
  before (to `completed` only with its proof linked).
- These paths record the take they see in `broadcast_seen` in the same
  write that moves the transaction to `unproven`, whichever services a
  host built (a host's own `WalletServices` records nothing): the door's
  post and the send-waiting task's post (each accepting instance's name,
  `accepted`), and a status source holding it at the door, at send-waiting,
  at the retire path and in the unfail task (`chain`, `seen`). The push
  path (an Arcade SEEN frame) writes its record beside its row in the same
  write, and a failure of that record rolls the row back with it.
- Migration 006 (`006_held_receipts`, one data statement, no schema
  change), applied on `migrate()` and on `make_available()`, so on every
  open and not once: a store of any release is read by the same rule each
  time it opens. The balance falls on open by every held receipt. Its
  rule is its own, for rows
  written before the door recorded every take, and keeps the request's
  word for them: a received transaction a store holds as `unproven` with
  no proof whose request is `unmined`, `callback`, `unconfirmed` or
  `completed`, whose take is recorded, or whose txid has a stored proof
  whose root was checked, is left as it is; one whose request carries any
  other word (`unsent`, `sending`, another user's `nosend`, ...), no
  recorded take and no such proof moves to `sending`. `migrate()`
  reports `006_held_receipts`.
- `internalizeAction` answers the review-actions refusal when no
  broadcaster takes a received transaction that carries no checked proof
  (the owner's ruling of 2026-11-17; what `accepted: true` means is the
  Hosts line on it, below). Taken by nobody, the
  transaction stays held (`sending`), nothing is undone, and the call
  answers `Error::ReviewActions` (bsv-rs's `WalletReviewActions`, wire
  code 5) with the txid, one send result `{txid, sending}` (never
  `failed`: no broadcaster's word writes `failed` at this door) and one
  review result whose status is `doubleSpend` when any refusal named a
  competitor (the competitors in `competing_txs`), `invalidTx` only when
  every named instance said no and none named a competitor, and
  `serviceError` otherwise (no instance answered, or some said no and some
  did not answer). Its message is the reference's sentence, then each
  instance's line from this call's own door notes (the entry on the
  message's words, below): `Undelayed createAction or signAction results
  require review. arcade: "error [DOUBLE_SPEND_ATTEMPTED]"; bitails:
  "rejected [bitails refuses the body]"` (from a run of
  `tests/internalize_held_answer_tests.rs`). The storage result carries
  the two fields (`send_with_results` and `not_delayed_results`, on the
  wire `sendWithResults` and `notDelayedResults`); the wallet's answer is
  witnessed over a local store, a `StorageClient` and a
  `WalletStorageManager` (`tests/internalize_held_answer_cells_tests.rs`).
- A competitor's checked proof stands against any take (the keeper's
  ruling of 2026-11-18). A competitor's checked proof is a transaction the
  store records as spending an outpoint this one spends (an output row of
  the store whose `spent_by` names it), whose stored bytes spend that
  outpoint, and whose stored merkle path checks against our headers at the
  time of asking. With one held and checking, the door gives the answer for
  a refuted payment and posts nothing: the review-actions refusal with
  `doubleSpend` naming the competitor and the send result `failed`, and
  no row of this user written. Every writer of a take (the door, the
  send-waiting task, the retire path's status source, the unfail task and
  the wallet's own post) applies it through one write that raises nothing
  while such a proof stands, or while one is on record as a verdict
  against a `failed` transaction of the wallet's own for that txid (no
  request moved to `unmined`, no row to `unproven`, no take recorded; a
  `takeNotCounted` note on the request); when a reorg has taken the
  competitor's root away, a take heard after counts. That write has one
  rule: the request to `unmined` from every word but `completed`, every
  row of the txid neither `failed` nor `completed` to `unproven` (the
  unfail task's recovery also lifts `failed`), except that a `failed`
  transaction of the wallet's own for that txid is read by its state
  in that write (below): one that stays ended keeps the request's word unless
  another user's live row of the txid needs it raised. So the wallet's own
  accepted post now moves another user's `invalid` or `doubleSpend`
  request with no competitor's proof behind it to `unmined`, where it left
  it (`tests/internalize_competitor_proof_tests.rs`: six standing requests by
  three proofs by five acts). Its load: one indexed read per input and one
  header read per competitor found, none when none is held, asked before
  any writer is held; no post at all for a refuted presentation
  (`the_door_posts_nothing_for_a_refuted_presentation`); a send-waiting
  post whose take counts for nothing is an attempt on the re-ask cadence,
  never a re-post at every pass (`a_refused_take_is_an_attempt_on_the_cadence`). The store holds a
  competitor's proof only where the spent outpoint is one of its own
  output rows: the proof path's competitor ask checks a fetched proof and
  keeps its verdict, not the competitor's bytes or path.
- A take is read per txid at the door, by the send-waiting task and in
  the wallet's own post, by one reader: an instance whose answer says
  success for another txid did not take this one, so send-waiting neither
  raises its request nor records a take under its name
  (`a_success_for_another_txid_is_no_take_at_send_waiting`).
- A release made on no evidence does not stand against a take (the
  keeper's readings 18 and 20 of section 30; the broadcaster charter's B4
  (d), a template already handed to an instance is never abandoned). The
  rule is by the row's state, not by which act released it. When an
  instance's take is heard (the post's answer, the send-waiting task, the
  retire path's status source, the unfail task, or another user's
  presentation at the door), the one write that applies it reads each
  `failed` transaction of the wallet's own for that txid, behind the
  competitor guard (nothing moves while a competitor's checked proof
  stands, stored or on record as a verdict):
  - its inputs released and no competitor's checked proof on record
    against it (an abort landing while the post was in flight, an end by
    count, a fail on a broadcaster's word): the action is put back, the
    transaction `unproven`, its request `unmined`, each input still free
    marked spent by it again, its own outputs that nothing spent
    spendable again, and the cause on the request's history naming the
    instances: `takenAfterAbort` where the abort's mark (the request's
    history key `abort`, written by the abort: the transaction it failed
    and the outputs it closed) names the outputs, `takenAfterRelease`
    where no mark is there and the outputs are read from the row;
  - an input still locked by it (the retire path's `failed`, all of its
    inputs or some, the locked-input re-check having given the others
    back): it stays ended, every input of it still free is marked spent by
    it again, the take is recorded as a hint (`takeHeldAsHint`), and the
    request keeps its word unless another user's live row of the txid
    needs it raised;
  - a competitor's checked proof on record against it (a `spent-proven`
    check at one of its input outpoints): the take is refused as a stored
    competitor's standing proof refuses it: nothing recovered, no row of
    the txid lifted (another user's held receipt keeps `sending`), no take
    recorded, the request keeps its word, a `takeNotCounted` note naming
    the rows; at the internalize door the answer is `doubleSpend` with the
    send result `failed`, naming no competitor where only the verdict is
    kept.
  A refusal of the wallet's own run leaves no `failed` row: the signing
  check refuses before anything is written. So no take leaves a request
  `unmined` beside a `failed` transaction with an input free. The
  inputs are read from the store's own copy of the transaction that
  hashes to its txid: with none (no copy, or every copy naming other
  bytes) the take writes nothing but a `takeNotRecovered` note, and at
  the door answers `serviceError`. An input another action of the wallet
  spent meanwhile stays with that action: the two are competitors, and
  the recovery queues the recovered txid on that action's request as its
  competitor (`competitorsQueued`), so the competitor proof ask retires
  that action as `doubleSpend` when the recovered transaction's proof
  meets our headers; the recovered transaction reads `unproven`
  meanwhile (`tests/held_answer_recovered_loser_tests.rs`). A received
  transaction's `failed` is not recovered by a take (its failure released
  no coin of the store); the unfail task's recovery on chain evidence is
  unchanged, and it marks the inputs in the same write as its take. The
  descendants an abort ended stay ended when their root is recovered. A
  root's output an ended descendant spent follows that descendant's own
  end, in the write that recovers the root, and the release needs a
  positive ground that the descendant was never posted; a missing record
  is not one. A descendant whose request records no post (its whole
  history reads, with none of the post notes `doorPost`,
  `processActionPost`, `immediateBroadcastHint`, `sendWaitingHint`,
  `broadcasterRefusalHint` and `lostProofAnnounce` on it, and no
  recorded word of an instance for its txid), or a descendant with no
  request whose own row was never signed (`transactions.txid` and
  `transactions.raw_tx` both empty; the signed bytes reach the row in
  the write that makes the request): the output is released, spendable
  as the root's other outputs are (`givenUpSpends` on the recovery's
  note). A record of a post, a signed descendant with no request (the
  purge task deletes an ended request with its history after its age),
  a history holding a `previous` key or one that does not parse, or as
  many notes as a history keeps: the store cannot tell, and the output
  stays spent by the descendant, which returns it by its own take, its
  proof or a competitor's proof against it. An output with a
  `spent-proven` check recorded at its own outpoint is never released.
  Only the root's own outputs are read. The window the store cannot
  see: a post is recorded after the bytes leave, so a descendant whose
  post was cut off between the two (a crash, or the write after the
  post failing, the row left as it was sent) carries a request with no
  post on it and reads never posted; a post whose statuses moved is
  recorded in that same write (each accepting instance's take, or the
  hint's note), except a bare success that names no instance. A mark
  written ahead of the post would close it and is not part of this
  change (`tests/held_answer_descendant_take_tests.rs`). At 0.14.0-beta.10 the
  wallet's own post's take after such an abort left the request `invalid`
  and the transaction `failed` with its inputs released and offered
  (`test_race_broadcast_status_vs_abort`;
  `tests/held_answer_abort_take_tests.rs`, five writers by six causes;
  `tests/held_answer_release_take_tests.rs`, five writers by five states,
  one with an input given back and one locked, by another user's live row
  present or not, and the evidence cells through a status review pass).
- A checked proof completes every row of its txid in the store, a
  `failed` one included (the keeper's readings 19 and 20 of section 30):
  the proof path, the create door's broadcast with a proof in hand and
  the status review mark the row `completed` with its proof and, for a
  row that read `failed`, its inputs spent by it (they are, on chain), its
  own outputs that nothing spent spendable and counted again, and the
  cause on the request's history (`provenOverFailed`). An input another
  action of the wallet spent meanwhile stays with that action, the loser
  of a proven conflict: the proven txid is queued on its request as its
  competitor and the competitor proof ask retires it through the release
  rule. The inputs and the losers are read from the store's own copy of
  the transaction that hashes to its txid; with none, the completion
  marks no input and queues no loser, and its note says so
  (`inputsMarked: false`; `tests/held_answer_bytes_tests.rs`). At
  0.14.0-beta.10 the proof completed a `failed` row the host's abort had
  released and left its inputs free and offered and its change closed; a
  `failed` row the retire path had ended, its inputs still spent by it,
  it completed with its change closed
  (`tests/held_answer_proof_failed_row_tests.rs`, one cell per state).
  The create door's broadcast with a proof in hand commits the proof and
  the completion as one write: an error in either rolls both back and
  the walk continues with the raw leg (`src/storage/sqlx/proof_fetch_tests.rs`).
- The status review (the monitor's `ReviewStatusTask`) completes a
  transaction beside a request `completed` with a proof linked only on a
  proof this store checked (the keeper's reading 23 of section 30): the
  store's record of a root check for the root the linked proof row's
  own path computes. Otherwise the review asks the chain tracker, with no
  lock held, and then writes once, reading every row again: confirmed,
  the record and the completion; refuted, the stored proof is demoted as
  an unchecked proof is everywhere else (the request `unmined` with no
  link, the proof row and its record gone, each other row linked to it
  `unproven`); no tracker, a tracker fault, or a row moved meanwhile,
  nothing written and the same at the next pass. The rule is the
  store's own, whatever wrote the rows: a request reading `completed`
  beside a proof this store has not checked
  (`tests/held_answer_review_proof_tests.rs`).
- A refuted proof beside the wallet's own `failed` transaction recovers
  toward caution (the keeper's reading 26 of section 30). The demotion
  leaves the request `unmined`, the store's word for a transaction the
  network may hold, and a root the headers refute does not unsay a
  request that read `completed` (a reorg, or headers not held yet,
  refute a true proof too). So in the demotion's own write, whichever
  caller makes it (the status review, the read check of an unchecked
  stored proof, the reorg path and a host's `demote_stale_proof`), the
  `failed` outgoing row of the txid is read by its state, as a take
  reads it. Released with no evidence on record: recovered by the one
  recovery, the transaction `unproven`, each free input marked spent by
  it again, an input another action spent meanwhile left with that
  action and the txid queued as that action's competitor, its own
  outputs that nothing spent opened, the cause
  `recoveredOnRefutedProof` on the request's history, the request
  asking for its proof. An input still spent by it (all of them, or
  some): it stays ended and keeps them, every free input of it is
  marked spent by it again, and the request reads `invalid`, the ended
  row's word, unless a live row of the txid needs it asking. A
  competitor's checked proof on record against it (a `spent-proven`
  check at one of its inputs): not recovered, that evidence outranks
  the word; the request reads `invalid` and a `refutedProofNotRecovered`
  note names the rows; the same with no stored copy of the transaction
  that hashes to its txid. So no demotion leaves a request asking
  beside a `failed` transaction with a free input. A transaction
  recovered this way does not end by a count: on this line the proof
  task's attempt count writes no word for any request, so it ends by
  its proof, by a competitor's checked proof, or by the host's own
  `retire_undeliverable_txid` (`tests/held_answer_refuted_proof_tests.rs`,
  six states by another user's live row present or not).
- The demotion of a refuted proof leaves a held receipt held: a received
  transaction reading `sending` (no instance has taken it) that is
  linked to the proof keeps `sending`, its link gone with the proof
  row, where every other linked row but a `failed` one reads `unproven`. Its load: one reader query
  a pass; one header read of the tracker for each txid in that state
  whose proof is not yet checked, and one short write; a checked or
  refuted txid leaves the state in its pass, so a pass over 500 such rows
  asks 500 header reads once, and only those the tracker could not answer
  again at the next pass.
- The load of the take and the proof over `failed` rows, by scan
  (`outputs` has no index on its txid or spender): a recovery of a
  released row reads `outputs` three times per input of the txid (the
  state's read for a verdict on record, the re-mark, and the read of
  the actions holding an input), and once more per `failed` row for its
  locked inputs and for its outputs a descendant spent; a proof over a
  `failed` row reads it twice per input (the re-mark and the losers).
  The figures on record, 11.3 ms and 34.2 ms at 10,000 transactions and
  20,000 outputs under the test profile, were measured with one read
  per input, ahead of the holders' read, and were not measured again;
  the cost is bounded by the txid's `failed` rows times their inputs; a proof with no `failed` row does one indexed
  read. The indexes are their own change. Each read of a transaction's
  stored copy adds one double hash per copy read and no query.
- A send-waiting hint (a post drawing no take that counts) keeps a
  request another write moved during the post: an abort's `invalid` stays
  `invalid`, so an aborted action is not queued to be posted again.
- The door's note of a post nobody took is its own (`doorPost`), names the
  presenting user and the instance, and is kept once per instance per
  request (the newest replaces the door's older one), so presentations
  never crowd a request's own notes out of its 32. The request's sending
  clock (`attempts`, which paces the send-waiting task's re-ask; nothing
  ends a request on a count) moves only for a request the presentation
  created: other users' presentations never slow a request's own sending.
- An instance's words are outside bytes: each note's words are cleaned
  (control characters out) and cut to 256 bytes where they are written,
  and cleaned and cut again where the wallet reads them into the message,
  each instance's line its name then its words in quotes with each quote
  and backslash escaped, so one instance's words cannot read as another
  instance's line; the message is cut to 1024 bytes.
- The message's words come from this user's own door notes: the storage
  result has no field for them (a field there would change the public
  result), so the wallet reads back only the door notes that name its own
  user; a call that made no post answers the reference's sentence alone.
- A store with a chain tracker and no services has no instance to ask:
  every receipt with no checked proof is held and answers the
  review-actions refusal with `serviceError`, where 0.14.0-beta.9
  answered `accepted: true`; the door's note says so (`*: "no services
  configured: nothing was posted"`).
- The door posts a received transaction for each user's presentation of
  it: a new row of this user with no checked proof and no recorded take
  is posted once to each named instance whatever request the store
  already holds for the txid (another user's `nosend`, `unsent`,
  `sending` or `unmined` request, or an `invalid` or `doubleSpend` word).
  Before, the door posted only a request the call created, and such a
  receipt was posted by nobody at the door. A take moves every row of the
  txid that is neither `failed` nor `completed` to `unproven` and the
  request to `unmined` from every word but `completed`, the take recorded
  in the same write, except beside a `failed` transaction of the wallet's
  own that stays ended (above); a post nobody took writes each
  instance's words on the request's history, leaves a request `unsent`,
  `sending` or `unprocessed` as `unsent`, and leaves any other request word (`nosend`, `unmined`,
  `invalid`, `doubleSpend`) and its attempts as they were
  (`tests/internalize_door_post_tests.rs`, the matrix of seven standing
  requests by three outcomes).
- The load of this change (the owner's load clause of 2026-11-17): what
  starts it is a user's presentation of a received transaction the store
  holds no checked proof of and no recorded take for; the act is one POST
  to each named instance, once per presentation; a repeat by the same
  user (the merge path) posts nothing; asserted by
  `one_post_per_presentation_none_per_repeat`. The door adds no clock and
  no act of the send-waiting task: a post nobody took moves the request's
  re-ask clock only for a request the presentation created (no test
  counts the send-waiting task's later posts).
- The wallet's own accepted post of a signed transaction
  (`process_action`'s success arm) records its take in the same write
  that moves the rows: each accepting instance's name with `accepted`,
  or `chain` with `seen` when a status source holds a refused
  transaction. With a host's own `WalletServices`, which records nothing,
  a later receipt of that txid by another user of the store now reads it
  taken (`unproven`, counted, no post) where it was held
  (`tests/internalize_own_post_take_tests.rs`). The three door fixtures
  (`door_build_then_post`, `door_composition`, `door_post_twice`) record
  that row.
- A txid named in `sendWith` is sent only when the caller's own transaction of that txid reads `nosend`. For every other named txid the call writes nothing, and its `sendWithResults` answer that txid from what the caller's transaction reads: `failed`, not sent, for one the wallet ended (an action its owner aborted) or not yet signed; `sending` for one an earlier call sent that still waits to be posted; `unproven` for one already posted or mined; and `failed` for a txid the caller holds no transaction of, as for an unknown txid. `abortAction` of a `noSend` action ends its broadcast request in the same write as its transaction (`invalid`, the word the abort of a broadcast action writes), so the send-waiting task and the check of `noSend` transactions no longer take it for one still to send; an action an earlier release aborted, whose request still reads `nosend`, is not sent either. Before, on 0.13.8, a host's own aborted `noSend` action named in a later action's `sendWith` was answered `sending`, moved to `sending` and posted by the send-waiting task, though the abort had released its inputs: in that run the action naming it had itself spent the coin the abort released (`an_aborted_no_send_action_named_in_a_later_send_with_is_not_sent`, `an_aborted_no_send_action_whose_request_still_reads_nosend_is_not_sent`, `a_txid_sent_by_an_earlier_call_named_again_is_answered_from_its_word`).
- `createAction` with a `sendWith` naming at least one txid and no inputs and no outputs builds no transaction, as the reference's wallet does (ts-stack 57c5f130 `validationHelpers.ts` 805-807, `signer/methods/createAction.ts` 87 and 132-140): no coin is taken, no transaction row is added and nothing is signed; the named transactions are sent through the stored post, the path `Wallet::process_action` takes, and the answer carries `sendWithResults` alone, one entry a named txid, with no `txid`, `tx` or `noSendChange`. With `acceptDelayedBroadcast: false` and a broadcaster that takes it, a named `noSend` action of the caller's reads `unproven`; with `acceptDelayedBroadcast: true` it is queued and reads `sending`; when the broadcaster refuses, faults or times out it reads `sending` and waits to be sent again. This is the second call of the reference SDK's paying client (`AuthFetch`: a `noSend` payment, then a `sendWith` of its txid alone), which requires exactly one entry, of that txid, reading `unproven`. With a permissions manager the call asks no spending authorization. Before, on 0.14.0-beta.10, the call was funded from the wallet's coins as an empty action: with a spare coin it built and posted a change-only transaction of the wallet's own (one input, the wallet's change outputs, a fee of 34 satoshis in the run) and answered two entries, the named txid `sending` and the new transaction `unproven`, the broadcaster sent the new transaction's txid alone; with no other spendable coin it answered `Insufficient funds: need 2, have 0`. The empty call with no `sendWith` stays a new transaction (`tests/send_with_alone_tests.rs`: `the_payers_two_calls_send_exactly_the_payment`, `the_payers_two_calls_with_no_spare_coin_send_exactly_the_payment`, `the_cells_of_a_send_with_alone`, `a_permissions_manager_is_asked_nothing_for_a_send_with_alone`).

### Hosts

- A host that set `noSend: true` beside a non-empty `sendWith` gets the
  refusal above. To build an action and keep it with the named
  transactions unsent, create it `noSend` with no `sendWith` and name all
  of them in a later call's `sendWith` (a `createAction` with no inputs
  and no outputs sends them in one post); to send them with the action,
  drop `noSend`.
- A host that read a named payment `sending` after `signAction`, or after
  `createAction` beside a new action, and waited for the send-waiting
  task reads it `unproven` in the answer when a broadcaster took it.
- No store write is held across a post on any road: `createAction`'s and
  `signAction`'s posts, `internalizeAction`'s post of a held body, the
  stored-action door (`Wallet::process_action`), the send-waiting task and
  the lost-proof announce (the reorg task's and a host's re-proof). A
  host's services object may therefore write to the store through the
  store's writer (`write_tx()`) before it passes a post on; it must take
  the writer through a clone of the same `StorageSqlx` and must not open
  the file a second time. It takes the writer only through `write_tx()` on
  that clone: not through a `WalletStorageManager`, whose own lock is held
  across the stored post, the internalize post, the send-waiting pass and
  the lost-proof announce; and it never calls a `Wallet` door from inside
  `post_beef`, since the wallet's spend lock is held across `signAction`'s
  and `internalizeAction`'s posts. Witnesses:
  `tests/post_holds_no_write_tests.rs`.
- A store shared by several users: a held receipt is ended by evidence
  about its transaction, not by another row's request word.

Each read from a run (`tests/internalize_held_receipt_tests.rs`,
`tests/internalize_held_word_tests.rs`,
`tests/internalize_taken_record_tests.rs`), at this change and at
0.14.0-beta.8.1 (0.14.0-beta.9 and 0.14.0-beta.10 moved the `bsv-rs` pin
alone, so their answers here are 0.14.0-beta.8.1's):
- `Wallet::balance`, `balance_and_utxos` and `listOutputs` no longer count
  or list a received payment no broadcaster has taken: a 4500-satoshi
  payment every instance refused, or that no instance answered, read 4500
  and one output before and 0 and no output now. The balance falls by
  every held receipt.
- An application's basket insertion in a held transaction is not listed
  under its basket until a broadcaster takes the transaction or a proof
  arrives; `listActions` lists the action `sending` with its output; one
  instance taking it lists it. At an upgrade the outputs of received
  transactions that nobody took leave their baskets' listings until a
  broadcaster takes the transaction or a proof arrives; nothing is
  deleted. The reference, by commit: at ts-stack@4d0ea63c8 it listed
  such an output at once (it wrote a received transaction with no proof
  `unproven` and listed `unproven` outputs,
  `storage/methods/internalizeAction.ts:473`, `listOutputsKnex.ts:104`);
  at its main of 2026-11-16 (ts-stack@11faa7d1,
  `storage/methods/internalizeActionCore.ts:944-978`) it posts the
  transaction at its door and stores a recipient's outputs only after
  that post succeeds, so it does not list one either. What stays this
  line's own, by the owner's ruling, is that the transaction is held and
  sent again where the reference undoes it.
- `listActions` lists the held transaction's action with status `sending`
  (before, `unproven`).
- A held coin is offered by no rule: `createAction` with or without the
  `underReceivedRule` label answers `Insufficient funds` when it is the
  only coin (before, the label took it), and `Wallet::create_action_offering`
  naming it as a must-spend answers `mustSpend[0]: output <txid>.0 is not
  spendable: its transaction is sending` (before, taken).
- Once an instance takes it or a proof arrives, the payment is counted
  (4500) and offered under the action's `underReceivedRule` label, as
  before. In this change a proof arrives through the monitor's proof path
  once a broadcaster has taken the transaction: the path asks requests in
  `unmined`, `unknown`, `callback`, `sending` or `unconfirmed`, and a held
  receipt's request is `unsent` between posts. A repeated
  `internalizeAction` bringing a proof is not yet read (the transaction
  stays `sending`, no proof stored).
- A store written by 0.14.0-beta.8, 0.14.0-beta.8.1, 0.14.0-beta.9 or
  0.14.0-beta.10 (the last two carry the pin alone) moves each held
  receipt from `unproven` to `sending` on open; a receipt an instance took
  is not touched; opening again changes nothing.
- A coin already spent by the wallet's own action stays spent, and that
  action keeps its status and its change stays counted: a store from
  0.14.0-beta.8 may hold such a spend of a held receipt made under the
  label, and the migration moves only the receipt's word.
- The wallet's own `sending` action is listed and counted as before, every
  output it carries: its change, and a wallet payment merged into it
  (its change and a 1000-satoshi merged payment read the change plus
  1000, and two outputs).
- The call's answer: `internalizeAction` answers the review-actions
  refusal for a held receipt (the entry on the answer, above, and the
  Hosts lines below).
- What `accepted: true` means, said once. On a presentation (a call that
  writes this user's row for the transaction) it means a checked proof or
  a broadcaster's take. A later call for a transaction the wallet already
  holds for this user answers from the merge path, and today that answer
  is `accepted: true` whatever was taken: it does NOT mean taken, a host
  must not rely on it, and it changes when the repeat's own answer lands.
  A host that ignores the class and calls again with the same body meets
  exactly that: `accepted: true`, nothing posted, the row still `sending`
  (pinned in
  `after_the_refusal_the_held_rows_read_as_held_and_a_repeat_answers_todays_merge`).
- A host's `internalizeAction` may now answer `WalletReviewActions`
  (wire code 5). With the send result `sending` a payee reads it as
  VALID, HELD, STILL BEING SENT, never as refused: the bytes, the request
  and the rows are kept, the transaction is `sending`, out of the balance
  and `listOutputs`. With the send result `failed` and `doubleSpend`
  naming a competitor, a competitor's checked proof refutes the payment
  and nothing was written; a reorg can take that proof back, so a host
  that acts on it irreversibly waits for its own depth. Before this change
  the same call answered `accepted: true`: a 4500-satoshi payment no
  instance answered read `accepted: true` at 0.14.0-beta.9 and
  `WalletReviewActions` with `sending` and `serviceError` now.
- Who keeps sending a held payment: the door posts it once to each named
  instance at each user's presentation; after that the send-waiting task
  posts only requests whose word is `unsent` or `sending`, on its re-ask
  clock. A receipt held beside another user's `nosend`, `unmined`,
  `invalid` or `doubleSpend` request is posted at the door and then by no
  task until the clock piece.
- What each substrate delivers. A host in process reads the class and the
  statuses (the send result `sending` or `failed`; the review status
  `doubleSpend`, `invalidTx` or `serviceError`), never the message. Over
  bsv-rs's wallet wire the processor frames code 5 with its words and
  without its results (`wire/validation.rs`, `explicit_wallet_code`), so a
  wire host reads the class and the message and no statuses. A host
  behind bsv-rs's HTTP JSON client reads `Invalid internalizeAction
  wallet error code`: that client, as the reference's, reads code 5 with
  its results for `createAction` and `signAction` alone (bsv-rs issue
  1058; ts-stack@11faa7d1 `HTTPWalletJSON.ts` 272 to 275).
- A host that aborted an action an instance then took reads its abort
  undone: `listActions` lists the action `unproven` again, its inputs are
  spent by it again (not offered, not in the balance), its change is
  counted again, and the request's history names the cause
  (`takenAfterAbort`, with the instances). The `abortAction` call itself
  answered `aborted: true`; nothing else tells the host, so a host that
  must know reads the action's status after a later take. A host that
  re-spent an input meanwhile keeps that spend; the proof decides which
  of the two is mined. A host whose action was aborted under an earlier
  release (no mark on its request) sees the same when a take is heard
  for it on this version (another user's presentation, the unfail task,
  a status source, a post): the action `unproven`, its inputs spent by it
  again, its change counted, the cause `takenAfterRelease`; and a proof
  for it makes it `completed` with the same rows.
- The door's post writes a `doorPost` note on the request's history
  where 0.14.0-beta.10 wrote `immediateBroadcastHint`; a host that reads
  the history for the door's words reads the new name.
- A host whose action an abort ended as a descendant of the aborted
  action, and whose request records no post (or which was never signed
  and has no request), reads the coin it spent back in its balance when
  the aborted action is taken after all; the descendant itself stays
  `failed`. A post cut off ahead of its record (a crash after the bytes
  leave) is the window the store cannot see: such a descendant reads
  never posted. A descendant whose ended request the purge deleted
  keeps the coin withheld.
- A host that reads a `failed` action of its own back as `unproven`
  with a `recoveredOnRefutedProof` note: the store held a request
  reading `completed` for it beside a proof its headers refuted, and
  recovered it toward caution; it ends by a proof, a competitor's
  checked proof or the host's own retire.
- A store a host opens with a chain tracker and no services: every
  received payment with no checked proof is held and answers
  `serviceError`, with the door's note saying no services were
  configured, until the store is given services.
- The reference, by commit: at its main of 2026-11-16 (ts-stack@11faa7d1,
  `storage/methods/internalizeActionCore.ts:944-968`, `Wallet.ts:1604-1612`,
  `utility/aggregateResults.ts`) it posts a new transaction with no proof
  at its door and, on any result but success, restores the inputs it
  marked spent, stores no output of the recipient's, writes the
  transaction `failed` on a double-spend or invalid word (`sending` on a
  service error), and throws `WERR_REVIEW_ACTIONS` with `sendWithResults`
  `failed` or `sending`. The owner's ruling keeps this line apart: it
  holds everything and answers `sending` always, never `failed` on a
  broadcaster's word, and classes the review status by every instance's
  word (`invalidTx` only when every instance said no) where the
  reference's aggregate answers `invalidTx` on any status error.

## [0.14.0-beta.10] - 2026-11-18

The version moves for the `bsv-rs` `=0.9.0-beta.10` pin, the 0.9.0
prerelease that carries the fix of GHSA-j4w5-4g84-q3f4 (`bsv-rs`'s
0.8.13 fix on its stable line): GHSA-j4w5-4g84-q3f4 names every `bsv-rs` prerelease through
0.9.0-beta.9, so every 0.14.0 prerelease through 0.14.0-beta.9 pins an
affected version exactly. This prerelease carries the pin alone.

### Security
- [GHSA-j4w5-4g84-q3f4](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-j4w5-4g84-q3f4)
  (medium): `bsv-rs`'s `GlobalKVStore` selector reads (`query`,
  `get_by_controller`, `get_by_tags`) returned an overlay lookup host's
  answer without re-checking the selector, so a lookup host could answer
  with another controller's, another protocol's or other tags' token; 0.9.0-beta.10 drops such
  an entry. This crate names `GlobalKVStore` nowhere and calls no `bsv-rs`
  module that reaches it (`bsv-rs` changed `src/kvstore/` alone since
  0.9.0-beta.9), so none of its doors was reached.

### Changed
- #533 (the owner's word of 2026-11-18): `bsv-rs` pinned at `=0.9.0-beta.10`
  in `Cargo.toml` and `fuzz/Cargo.toml`. Its note states no public item
  changed shape since 0.9.0-beta.9; this tree built with no error and every
  test kept its answer.

### Hosts
- A host that does not use `bsv-rs`'s `GlobalKVStore` selector reads in its
  own code moves its pin and changes nothing: no answer of this crate
  changes.
- A host that calls `GlobalKVStore::query`, `get_by_controller` or
  `get_by_tags` in its own code, through the `bsv-rs` this crate brings in,
  now gets only the entries that match its selector; an honest lookup host's
  answer is unchanged. `set` and `remove` answer as before on this line:
  by `bsv-rs`'s note their lookup of the caller's existing token already
  re-checked each returned entry's controller and protocol, so the three
  read doors alone were affected.

## [0.14.0-beta.9] - 2026-11-17

The version moves for the `bsv-rs` `=0.9.0-beta.9` pin, the 0.9.0
prerelease that carries the fix of GHSA-33fm-jcm5-4m3m, the completion of
GHSA-gvmh-f5gf-5vjj's fix: GHSA-33fm-jcm5-4m3m names every `bsv-rs`
prerelease through 0.9.0-beta.8, so every 0.14.0 prerelease through
0.14.0-beta.8.1 pins an affected version exactly. This prerelease carries
the pin alone, and its number again says which `bsv-rs` prerelease the
line sits on.

### Security
- [GHSA-33fm-jcm5-4m3m](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-33fm-jcm5-4m3m)
  (high): memory exhaustion while linking a BEEF whose shared parents or
  shared proof re-materialize more heap than their wire bytes show. No
  library door of this crate links a BEEF with `bsv-rs`'s linking doors
  (each reads its subject or its entry unlinked), so the fix moves nothing
  at this crate's doors; a host that links BEEFs in its own code with
  `bsv-rs`'s default doors is bounded by it once on this pin.

### Changed
- #533 (the owner's word of 2026-11-17): `bsv-rs` pinned at `=0.9.0-beta.9`
  in `Cargo.toml` and `fuzz/Cargo.toml`. Its note states no public item
  changed shape since 0.9.0-beta.8; this tree built with no error and every
  test kept its answer.

### Hosts
- Nothing changes at this crate's own doors: no answer of `createAction`,
  `internalizeAction`, the signer, the overlay lookups or the permission
  token reader moves.
- A host that links BEEFs with `bsv-rs`'s default doors in its own code
  (`Transaction::from_beef`, `from_atomic_beef`,
  `Beef::find_atomic_transaction`, `Beef::find_transaction_for_signing`)
  meets a heap bound of 56 MiB beside the 16 MiB wire bound (`bsv-rs`'s
  figures). Measured here: a child spending every output of one proven
  parent of P2PKH outputs links up to 586 outputs and is refused from 587
  with `Error::BeefResourceLimit`,
  `BEEF link resource
  limit: linking would hold more than 58720256 heap bytes of re-materialized
  shared-parent stubs and proofs at once (bsv-rs #749). Raise or disable the
  bound with Transaction::from_beef_with_limits /
  BeefLinkLimits::with_max_link_heap_bytes / BeefLinkLimits::unbounded.`
  (`tests/beef_link_onset_tests.rs`); `bsv-rs`'s note gives 702 as the
  figure at 0.9.0-beta.8. By that note the two `Beef::find_` doors answer
  `None` past the bound, and a BEEF of hundreds of distinct proven
  ancestors sharing one BUMP is refused by default as well. A host that
  trusts its source uses the setters the text names.

## [0.14.0-beta.8.1] - 2026-11-17

This prerelease stays on `bsv-rs` `=0.9.0-beta.8` and says so by its
number: `beta.8.1` is a later prerelease on the pin `beta.8` named. It is
the `internalizeAction` door read whole against the reference: the
permissions manager asked for each insertion basket and each label, a
wallet payment merge leaving a spent row spent, an empty `outputs` and a
repeated `outputIndex` refused, and a stored empty sender signing as the
wallet's own. A host of the beta line moves to it from 0.14.0-beta.8.

### Fixed

- `internalizeAction` with a permissions manager configured asks it, as the
  reference's manager does, for each basket insertion's basket (insertion
  usage) and then each label (the level-1 protocol `action label <label>`),
  the request's description the reason, before the arguments are validated
  and the permission modules run. A basket or label starting `admin` (and
  the basket `default`) is refused as admin-only whatever the config; the
  admin originator is admitted; a `p <scheme>` basket or label stays its
  module's. Nothing changes with no manager.
- `internalizeAction`'s wallet payment merge leaves the output's
  `spendable` flag as the row has it: an existing custom output the store
  holds as spent becomes managed change and stays spent, out of the
  balance. An unspent one becomes spendable managed change as before.
  Before, the merge set the row spendable.
- `internalizeAction` refuses an empty outputs list at both doors, before
  anything is recorded or broadcast. Before, it was admitted.
- `internalizeAction` refuses a request whose `outputs` name one
  `outputIndex` more than once, whatever the protocols, on a new
  transaction and on one the store holds, at both doors, before anything is
  written or broadcast (`one_output_named_twice_is_refused_whatever_the_protocols`,
  `tests/internalize_merge_tests.rs`). Before, on a transaction the store
  held, two payments of one output were admitted and reported its
  satoshis twice (9000 for a 4500-satoshi output), and two insertions of
  one output were admitted; on a new transaction every pair failed with a
  store error. The reference answers a payment and an insertion of one
  existing output with this sentence and every other pair with a store
  error: on a transaction it holds nothing is written; on a new
  transaction it meets the outputs table's unique key only after it
  recorded the transaction (with its proven-transaction row where the
  BEEF carried a proof and its proof request where it did not, and the
  inputs it spends marked spent). The one sentence for every pair,
  ahead of any record or broadcast, is this port's choice.
  The check reads the request alone, before the BEEF is read, so a
  request that repeats an index answers this sentence ahead of the
  door's refusals that need the BEEF (an index out of range, a BEEF that
  does not parse or verify).
- `createAction` and `signAction` sign a stored coin whose sender identity
  key is an empty string as the wallet's own coin, the wallet itself the
  counterparty, as for a coin whose row holds no sender. Before, the call
  answered `wallet error: Signing failed: Validation error: Invalid sender
  key: invalid public key: ... Transaction aborted and UTXOs released.` for
  every action that selected it. A stored key that is not empty and does
  not parse is refused as before; `internalizeAction` still refuses an
  empty sender on a new request (`tests/internalize_restore_spend_tests.rs`).

### Hosts

The new refusals, each read from a run here and at the base:
- with a permissions manager, an originator with no grant, the handler
  refusing every prompt (`each_flag_decides_whether_its_name_is_asked`,
  `tests/internalize_permission_tests.rs`): under
  `WalletPermissionsManagerConfig::default()` (both flags below off) an
  insertion into a named basket with a label is admitted unasked, as
  before; with `seek_basket_insertion_permissions` on, the basket is asked
  and the call refused, `WalletRefusal` of class `Unauthorized`, the
  handler's refusal as `createAction`'s basket check answers it (`Access
  denied: refused by the user` for a handler refusing with
  `Error::AccessDenied("refused by the user")`), nothing stored; with
  `seek_permission_when_applying_action_labels` on, the label is asked as
  `action label <label>` and refused the same way. Whatever the flags, an
  `admin ...` basket answers `Access denied: Basket "admin secrets" is
  admin-only.`, an `admin ...` label `Access denied: Label "admin label" is
  admin-only.`, and an insertion into `default` `Access denied: Basket
  "default" is admin-only.`, each `Unauthorized` with no prompt
  (`an_insertion_into_default_under_a_manager_is_admin_only`); a wallet with
  no manager answers `default` with `Validation error: The
  insertionRemittance.basket parameter must be a non-default basket`, class
  `InvalidParameter`. Before, a named or `admin ...` basket and any label
  were admitted with no prompt and stored, and `default` answered the
  validator's sentence. A host whose handler grants sees one more prompt
  per new basket with `seek_basket_insertion_permissions` on, and per new
  label with `seek_permission_when_applying_action_labels` on.
- `outputs: []`: `Validation error: The outputs parameter must be at least
  one output to internalize from the transaction`, class
  `InvalidParameter`, at both doors. Before, admitted.
- one `outputIndex` named more than once, any two protocols in either
  order, on a new transaction or one the store holds: `Validation error:
  The outputs parameter must be unique outputIndex values`, class
  `InvalidParameter` through the wallet, the storage door's
  `Error::ValidationError` with the same text when reached without the
  wallet. Before, on a held transaction a payment and an insertion
  answered the same sentence and two payments or two insertions were
  admitted; on a new transaction every pair answered `UNIQUE constraint
  failed: outputs.transaction_id, outputs.vout, outputs.user_id` (through
  the wallet a `WalletFault` of family `Storage`).

What a host holds from before. A spent output a wallet payment merge made
spendable is managed change in the default basket with `spendable = 1`.
Where the store recorded its spender, the row's `spent_by` is set, and the
storage reader finds it with `spendable = 1 AND spent_by IS NOT NULL`;
`Wallet::balance` counts it, and `relinquishOutput` with `basket:
"default"` and its outpoint takes it out of the balance
(`a_host_finds_and_relinquishes_a_spendable_row_whose_spender_is_set`,
`tests/internalize_insertion_host_tests.rs`: 4500 before, 0 after). A row
spent where the store recorded no spender carries no such mark: only a
check of the outpoint on chain finds it. An internalize of `outputs: []`
admitted before left, at either door, a transaction row (`unproven`, 0
satoshis) with no `outputs` row, a proof request (`unmined`) and one
broadcast: a host finds it as a transaction row with no `outputs` row.

Restoring a reclassified row, each step read from a run that ends in a
signed spend whose unlocking script is checked against the coin's P2PKH
(`tests/internalize_restore_spend_tests.rs`). The wallet's own change an
earlier basket insertion reclassified (`custom`, `change = 0`, its
derivation prefix, suffix and sender NULL): internalize the transaction
again as a wallet payment of that output with the prefix and suffix the
row held and the wallet's own identity key (`Wallet::identity_key`) as
`senderIdentityKey`; the row returns to `default` as `P2PKH` change,
purpose `receive`, with that key stored as its sender. An action selects
it once its transaction is completed, or while unproven only under the
action's `underReceivedRule` label: an action without the label answers
`Insufficient funds: need 1005, have 0` where the coin is the wallet's
only one. An empty `senderIdentityKey`, the stable line's 0.13.3 restore,
is refused on this line with `Validation error: The senderIdentityKey
parameter must be hexadecimal string.`, class `InvalidParameter`, nothing
stored. A received payment reclassified the same way: the prefix, the
suffix and the sender identity key the row held, which the host must have
kept, since the reclassification cleared all three; the same prefix and
suffix under the wallet's own key answers `Derivation mismatch for output
<vout>: derived <hash> != script <hash>`
(`a_restored_received_payment_with_its_sender_is_spent`); restored, it is
selected as any received coin (an unproven one only under the action's
`underReceivedRule` label). Correction of 0.14.0-beta.8's Hosts section:
its restore of the wallet's own change was not run through a spend there,
and for the wallet's own change the sender is the wallet's own identity
key.

A store holding a coin whose sender identity key is an empty string (the
stable line's door stores an empty sender as given, the 0.13.3 restore
among them, as can a sync from such a store): the balance counts the coin
and `createAction` selects it. Before this change the action that selected
it answered `wallet error: Signing failed: Validation error: Invalid
sender key: invalid public key: ... Transaction aborted and UTXOs
released.`; through `createAction` with signing nothing was recorded and
the coin stayed spendable, and through a deferred action `signAction`
answered the same text, the action aborted and the coin released. After
this change the coin signs with the wallet as its counterparty; the row is
not rewritten. Where the coin was derived for another counterparty (a
received payment's row whose stored sender is empty), the signer refuses
it: `wallet error: Signing failed: Signing error: Derived pubkey hash160
<hash> does not match locking script hash160 <hash>. Transaction aborted
and UTXOs released.`, nothing broadcast, the coin spendable with no
spender; through `createAction` nothing is recorded, through a deferred
action `signAction` fails the action
(`a_received_coin_with_an_empty_sender_is_refused_by_create_action`,
`..._by_sign_action`).

## [0.14.0-beta.8] - 2026-11-17

The version moves for the `bsv-rs` `=0.9.0-beta.8` pin, the 0.9.0
prerelease that carries the stable line's 0.8.6 to 0.8.11 security fixes,
so this is the prerelease a host of the beta line moves to: 0.14.0-beta.6
and earlier pin `bsv-rs` prereleases the published advisories name. It
also carries two `internalizeAction` rules as the reference has them,
each also on the stable line (0.13.2 and 0.13.3). The wallet payment rule:
an output that carries a payment remittance is admitted only when it is
locked by the P2PKH of the key the remittance derives, read from the
BEEF's subject unlinked. The basket insertion rules: no insertion into the
default basket, wallet-managed change never reclassified, and no move
between application baskets. This prerelease also carries everything
under `## [0.14.0-beta.7]` below, which was never tagged or published.

### Changed
- #533 (the owner's word of 2026-11-16): `bsv-rs` pinned at `=0.9.0-beta.8`
  in `Cargo.toml` and `fuzz/Cargo.toml`, the 0.9.0 prerelease that carries
  the stable line's 0.8.6 to 0.8.11 security fixes. Five of its ten
  breaking changes reach the toolbox's own code: `Transaction`'s accessors
  (bsv-rs #843), the BEEF and merkle path writers' `Result`, carried into
  the toolbox's error at each site (bsv-rs #817), `PeerOptions::new` and its
  setters (bsv-rs #843d8a), `WalletRefusalClass::ALL` as a slice (bsv-rs
  #843dall), `OutputListItem.txid` (bsv-rs #735). No item the toolbox itself
  declares changes its signature (`cargo semver-checks` against the base: no
  semver update required); what moves for a host through bsv-rs's types is
  the opening line under Hosts.
- A SLAP advertisement and a stored permission token whose transaction
  spends many outputs of one parent are read as at beta.7: each reader
  takes the BEEF's subject unlinked (`Transaction::from_beef_subject`, the
  BEEF entry's own transaction), so bsv-rs's default link budget
  (GHSA-gvmh-f5gf-5vjj, bsv-rs #749) does not apply to them
  (`lookup_beta8_tests.rs`, `permission_token_link_tests.rs`).

### Fixed
- `Wallet::internalize_action`'s BRC-29 check on a wallet payment output
  reads the AtomicBEEF's subject transaction with
  `Transaction::from_beef_subject`, which parses the BEEF and links none of
  its ancestry, so the check runs whatever the ancestry's size: a subject
  sweeping more outputs of one parent than bsv-rs's default link budget
  takes is checked like any other. A BEEF carrying a payment output whose
  subject cannot be read is refused before anything is stored
  (`tests/internalize_payment_subject_tests.rs`).
- `Wallet::internalize_action` admits an output that carries a payment
  remittance only when its locking script is the P2PKH of the key its
  remittance derives, byte for byte, whatever the script's shape, as the
  reference's `internalizeAction` requires (`setupWalletPaymentForOutput`).
  A script of any other shape (a P2PK lock of the derived key, an OP_RETURN
  script, the derived key's P2PKH with bytes after it, an empty script) is
  refused and nothing is stored. A basket insertion with no payment
  remittance is not held to the rule; one that carries a payment remittance
  is refused by the argument validator, as before
  (`tests/internalize_payment_lock_tests.rs`). The texts of both entries
  are under Hosts.
- `internalizeAction` refuses a basket insertion into the default basket,
  at the wallet door and at the storage door, before any row is written or
  any basket created, in every spelling the reference's basket validator
  maps to `default` (trimmed, lowercased): `default`, `DEFAULT`,
  ` Default ` among them (ts-stack@4d0ea63c8
  `signer/methods/internalizeAction.ts:93-99`,
  `storage/methods/internalizeAction.ts:282-307`). Before, the exact name
  `default` stored the output in the wallet's default basket as a custom
  output, whatever its script, and any other spelling created a basket of
  that name.
- On the merge path (the transaction already in the wallet) a basket
  insertion naming an output that is wallet-managed change (the wallet's
  own change, or a received wallet payment) is refused before any row is
  written (`validateBasketMerges`, `storage/methods/internalizeAction.ts:
  379-390`; `isManagedChangeOutput`, `managedChange.ts:27-34`). Before, the
  row became `custom`, `change = 0`, its derivation prefix, suffix and
  sender cleared, and the answer's `satoshis` was the output's value
  negated. A basket insertion no longer moves the answer's `satoshis` in any
  case. An output that is change (`P2PKH`, `change = 1`) with a derivation
  prefix and suffix is wallet-managed change here whatever its `provided_by`
  and `purpose`, so a row a wallet payment merge converted before
  0.14.0-beta.1, which kept the output's own `provided_by` and `purpose`,
  is refused too (`an_output_a_wallet_payment_merge_made_change_is_not_reclassified`).
- On the merge path a basket insertion naming an output already in another
  application basket is refused, and the requested basket is not created;
  the same basket named again is admitted, and an output in no basket or in
  the default basket without being wallet-managed change is swept into the
  requested basket, as the reference has it (`storage/methods/
  internalizeAction.ts:360-406`). Before, the output moved into the
  requested basket (`tests/internalize_insertion_tests.rs` for all three).

### Hosts
Host lines for bsv-wallet-cli#386 (the beta.8 pin intake).

What a host's own build meets:
- With this release a host's own `bsv-rs` moves to `=0.9.0-beta.8`, the
  exact pin; its ten breaking changes since beta.7 are listed on this
  repository's issue #533, the comment of 2026-11-16T22:42:51Z. Two of them
  reach a host through the toolbox's types. A host that implements
  `OverlayLookupResolver`, or writes an `OutputListItem` literal anywhere,
  adds the `txid` member (`None`, or the hint it has; bsv-rs #735). A host
  that calls `StorageClient::peer()` gets a `Peer` whose `session_manager()`
  returns `&SessionManagerHandle` (bsv-rs #843dforeign): from a compile at
  this tree, `.read().await`, `.write().await` and `.clone()` on it compile
  unchanged; a binding or argument typed
  `&Arc<tokio::sync::RwLock<SessionManager>>` and `Arc::clone(..)` of it do
  not (E0308), nor does `.try_read()` (E0599), the handle offering `read`
  and `write` alone.

Answers that move with the pin, each text from the witness run at this
tree; each witness is red at beta.7:
- `NLockTimeInput::from_raw_tx` and `from_hex_tx` read exactly one
  transaction (bsv-rs #840). Old: a transaction followed by other bytes
  answered `Ok`, its lock time read from the front. New: `Invalid argument:
  Failed to parse transaction bytes: transaction error: Serialized
  transaction contains trailing data` (`nlock_time_reader_tests.rs`).
- The same two doors refuse an output of 2^53 satoshis or more (bsv-rs
  #844); 2^53 - 1 is read. Old: `Ok`. New: `Invalid argument: Failed to
  parse transaction bytes: transaction error: Number can only safely store
  up to 53 bits`.
- `HttpLookupResolver` reads each output's `txid` hint as a string (bsv-rs
  #735). Old: a tracker's or an overlay host's answer whose `txid` member
  was not a string was read, the member ignored. New: that answer does not
  parse and is skipped as any unparseable answer is: a tracker's names no
  host, a host's gives no output (`lookup_beta8_tests.rs`). A string hint is
  carried on the output as the overlay host sent it, unchecked by the
  toolbox, which attributes no output by it; a host that reads it compares
  it with the txid of the BEEF's subject.
- `WalletPermissionsManager` reads a stored token's signature field with
  `Signature::from_der`, which reads exactly one DER signature (bsv-rs
  #842). Old: a token whose signature field was its DER signature followed
  by a byte admitted the call. New: no grant; a seek-false call answers `No
  protocol permission token found (seekPermission=false).`
  (`permission_token_lookup_tests.rs`). Only a token in the wallet's own
  admin basket reaches it; the reference's reader refuses the same bytes.

Answers of `Wallet::internalize_action` with a wallet payment output that
move with this tree's own change, each read from a run here and at the
pin's tip; each prints through the `WalletInterface` as the message alone,
class `InvalidParameter`:
- bytes that are not a BEEF (`deadbeef`): `Cannot read the BEEF's subject
  transaction to check payment outputs: BEEF error: invalid BEEF at byte 0:
  BadVersion { word: 4022250974 }` (before, `Invalid BEEF at byte 0:
  BadVersion`). A refusal on both.
- an AtomicBEEF naming a subject it does not carry: `Cannot read the BEEF's
  subject transaction to check payment outputs: transaction error:
  Transaction <txid> not found in BEEF` (before, `Invalid BEEF at byte 4:
  SubjectMissing`). A refusal on both.
- a payment output in a subject that sweeps more outputs of one parent than
  the link budget takes, whose P2PKH does not pay the derived key:
  `Derivation mismatch for output <n>: derived <hash> != script <hash>`;
  before, that output was stored. A payment output that does pay the
  derived key is stored as before, and a 25-byte P2PKH paying another key
  in a subject within the budget keeps the same `Derivation mismatch` text.
- a payment output whose locking script is not a 25-byte P2PKH: `The
  paymentRemittance parameter must be locked by script conforming to
  BRC-29`; before, it was admitted and stored.

For the same unreadable bytes the refusal's text depends on the outputs:
with an output that carries a payment remittance it is the `Cannot read the
BEEF's subject transaction to check payment outputs: ..` text above, with
basket insertions only it is storage's `Invalid BEEF at byte N: ..`; the
class is `InvalidParameter` in both.

A host that had such an output admitted before holds it in the default
basket as change whose script is not the P2PKH of the derived key that the
wallet's own change is locked by. Storage holds it as change of the default
basket (`change = 1`, `spendable = 1`), the rows `createAction`'s change
selection takes (an unproven receipt under the `underReceivedRule` label, a
completed one under any), so a later `createAction` that needs change can
select it as an input. `listOutputs` with `basket: "default"` lists it: its
`outpoint` is the txid `internalizeAction` admitted and the output's index;
with `include: Some(OutputInclude::LockingScripts)` each listed output
carries its locking script, and such an output is one whose script is not a
25-byte P2PKH, or (the sweep above) a P2PKH of a hash that is not the
derived key's. `relinquishOutput` with `basket: "default"` and that
`outpoint` takes it out of the basket, and from then on `createAction` does
not select it (`tests/internalize_payment_lock_tests.rs`,
`a_payment_output_not_the_derived_p2pkh_leaves_change_when_relinquished`:
before the relinquish the storage `createAction` selects that outpoint as its
one input; after it, the same call answers `Insufficient funds: need 1005,
have 0`).

Answers of `internalizeAction` with a basket insertion that move with this
tree, each read from a run here and at the base; through the
`WalletInterface` each is a `WalletRefusal` of class `InvalidParameter`
with the message below, and the storage door's `Error::ValidationError`
displays the same text:
- the insertion basket `default` in any spelling the reference maps to it:
  `Validation error: The insertionRemittance.basket parameter must be a
  non-default basket`. Before, `default` stored the output (a custom output
  in the default basket) and ` Default ` created a basket ` Default `.
- an existing output that is wallet-managed change: `Validation error: The
  outputs parameter must be output <vout> is wallet-managed change and
  cannot be reclassified as a basket insertion`. Before, admitted.
- an existing output in another basket: `Validation error: The outputs
  parameter must be output <vout> is already assigned to a different basket
  and cannot be reclassified as a basket insertion into <basket>`. Before,
  admitted.

The second is wider than the reference's `isManagedChangeOutput`, which
also requires `providedBy` `storage` and `purpose` `change`: a row that is
change (`P2PKH`, `change = 1`) with a derivation prefix and suffix and any
other `provided_by` or `purpose` (a wallet payment merge's row from before
0.14.0-beta.1, or a synced row) is refused here where the reference admits
it and clears its derivation, while the reference's recovery sweep, a
`custom` row with `change` false, is admitted by both.

The basket of the third is matched by its name as given, as this port
stores and finds basket names; the reference matches the trimmed,
lowercased name, so a request naming the output's own basket in another
spelling (` Tokens ` for `tokens`) is refused here and admitted there. The
same lookup skips a soft-deleted basket, where the reference's
`findOutputBaskets` reads every row of the name (ts-stack@4d0ea63c8
`StorageKnex.ts:1125-1128, 1203-1205, 1414-1418`), so an output whose own
basket is soft-deleted, named again by that basket, is refused here and
admitted there.

What a host holds from before. An output a basket insertion put into the
default basket (the name `default` exactly; any other spelling made a
basket of its own) sits there beside the wallet's change, counted by
`Wallet::balance`, which sums the default basket; `createAction` never
selects it as change (its `type` is `custom`, `change = 0`: with it the only
output in the default basket a `createAction` of 1000 satoshis answers
`Insufficient funds: need 1005, have 0`). `listOutputs` on `default` lists
it with the fields it lists for the wallet's own change (`labels`,
`lockingScript`, `outpoint`, `satoshis`, `spendable`, `tags`), none of which
sets it apart; the storage reader does: `find_outputs` with the default
basket's `basket_id` returns it with `type` `custom` and `change` false. `relinquishOutput` with `basket:
"default"` and its outpoint takes it out of the basket and the balance
(`a_host_finds_and_relinquishes_a_custom_output_in_the_default_basket`,
`tests/internalize_insertion_host_tests.rs`: 4500 before, 0 after). A
change output reclassified by a basket insertion now sits in that basket as `custom`, `change = 0`, its derivation prefix,
suffix and sender NULL: the wallet no longer selects it as change and holds
nothing to sign for it with. Internalizing the same transaction again as a
wallet payment of that output restores it (the row back in `default`,
`P2PKH`, `change = 1`, purpose `receive`, the sender the remittance's, the
balance back to its value;
`a_reclassified_change_row_is_restored_only_with_its_own_derivation`, on
the row as the base wrote it), but only with the remittance the output was
derived with: for a received payment that is the sender's
remittance, which a host may keep; for the wallet's own change it is the
prefix and suffix the reclassification erased, and the same call with any
other answers `Derivation mismatch for output <vout>: derived <hash> !=
script <hash>`. A host that holds neither (a copy of the row taken before,
or a backup store that synced the row before the reclassification, unrun
here) cannot restore the row, and the coin is lost to the wallet's own
signing.

Added after 0.14.0-beta.8: restoring a reclassified received payment, and
the wallet's own change, through to a spend is under `## [Unreleased]`,
Hosts.
A custom output also reaches the default basket through `createAction`
with an output whose basket is `default`, which this line admits, storing
the output in the default basket as `custom`, `change = 0`
(`create_action_with_an_output_into_the_default_basket`).

## [0.14.0-beta.7] - 2026-11-04

Never tagged or published: the line paused on 2026-11-04 before its tag. Its entries ship in 0.14.0-beta.8.

### Added
- #725 (the keeper's 2026-11-03 19:0xZ reading under 23.5 (c)):
  `WalletPermissionsManager::with_whitelisted_counterparties(map) -> Self`,
  the reference's `whitelistedCounterparties` (ts-stack@edf6e03
  `WalletPermissionsManager.ts:581-586`): a counterparty identity key's hex
  to the protocol names it is whitelisted for, empty by default.
  `ensure_protocol_permission` admits an everyday call whose counterparty
  is whitelisted for the protocol's name with no prompt and no grant,
  after the usage-type exemptions and the privileged flag's normalizing
  and before the cache, as the reference's `:1516` does (the helper at
  `:5731-5742`: the counterparty as passed or in either case, never
  `self` or `anyone`; the name compared case-blind). A privileged call
  under `differentiate_privileged_operations` and a level-1 call, whose
  counterparty is dropped ahead of the check, still ask. Host note
  (bsv-wallet-cli#386): a host that whitelists a counterparty for a
  protocol sees no prompt for that pair at level 2 where it did; nothing
  changes for a host that whitelists nothing.

### Fixed
- #330 (the keeper's 2026-11-03 19:0xZ reading under 23.5 (c)):
  `sign_action`'s post writes the `processActionPost` note on
  `proven_tx_reqs.history` with the broadcasters' per-instance words, or
  `serviceError` when no broadcaster answered, through
  `update_transaction_status_after_post`, as the door's post path and the
  one-call composition do (#187, the owner's ruling 18.5 (a)); the
  reference's every post goes through `shareReqsWithWorld`
  (ts-stack@edf6e03 `attemptToPostReqsToNetwork.ts:90-111`). The status
  transitions are unchanged.
- #324 (the keeper's 2026-11-03 19:0xZ reading under 23.5 (c)):
  `sendWith`'s bounds beyond the create door's 1000 (#309). `sign_action`
  validates its `sendWith` ahead of the session lookup as
  validateSignActionArgs does (ts-stack@edf6e03 `validationHelpers.ts:823`,
  validateSendWith at `:136-144`, then `:871-876`): past 1000 IDs
  `The sendWith parameter must be an array of at most 1000 items`, a
  repeated ID `The sendWith parameter must be unique transaction IDs`, and
  1000 IDs `The sendWith parameter must be at most 999 transaction IDs when
  the signed transaction joins the broadcast set`. The create validator, at
  both doors, refuses 1000 IDs when the new transaction joins the broadcast
  set (`:792-800`: inputs or outputs present) with `The sendWith parameter
  must be at most 999 transaction IDs when the new transaction joins the
  broadcast set`; a `sendWith`-only create still takes 1000. Each is
  `WalletRefusalClass::InvalidParameter`, its message prefixed
  `Validation error: ` as every `ValidationError` is. Host note
  (bsv-wallet-cli#386): the two 999 texts and the sign door's two others are
  new, and a host sees them only past 999 IDs or with a repeated ID on
  `signAction`.
- #751 step 1 (the keeper's 2026-11-03 21:2xZ word): the permissions
  manager looks up a stored token before the seek-false refusal and before
  the prompt, as the reference's `findProtocolToken`, `findBasketToken` and
  `findCertificateToken` do (ts-stack@edf6e03
  `WalletPermissionsManager.ts:1522-1566`, `:1595-1615`, `:1669-1709`,
  `:3080-3239`): `list_outputs` on the kind's admin basket
  (`admin protocol-permission`, `admin basket-access`,
  `admin certificate-access`) with the reference's tags, as the admin
  originator, each tag trimmed and lowercased as the reference's
  `validateTag` stores and queries it (sdk `validationHelpers.ts:411`,
  `:639`, `:1637`), so `protocolname <n>`, `protocolsecuritylevel <l>` and
  `type <lowercased base64>`; the PushDrop source checked against the
  wallet's token key and its signature; each field decrypted under
  `[2, 'admin permission token encryption']`; the match on the request and
  the expiry rule. A live token admits with no prompt and is cached; an
  expired protocol token refuses a seek-false call with the reference's
  `:1549` text and prompts otherwise; an absent token leaves the path as it
  was. Read only: nothing is minted, renewed or revoked, and the spending
  kind is not looked up; the port's own mint (step 2) stores the tags
  lowercased. An underlying that cannot list outputs (a `ProtoWallet`'s
  refusal) answers no token; any other list fault is returned as the
  wallet's own fault, as the reference throws (`:3092`), never the `:1533`
  absent text and never a prompt. Host note (bsv-wallet-cli#386): only a
  host whose underlying is a full wallet sees the change (no in-tree wiring
  and the CLI at beta construct the manager over one); every other host
  pays one refused `list_outputs` per uncached call. For a full wallet, a
  grant that already has a token in the wallet's admin baskets, a
  TypeScript wallet's over a synced store, now admits without a prompt
  where the port prompted or refused; the port's own grants still live in
  the cache alone until step 2; every uncached protocol, basket or
  certificate check now reads the baskets: two `list_outputs` for an
  absent token (the originator's tag and the untagged pass; three when the
  originator normalizes differently), plus, on the untagged pass, every
  other originator's token for the same protocol, basket or certificate,
  each a PushDrop decode, one signature verify and one `decrypt` (the
  reference pays the same; the absent result is not cached); one
  `list_outputs`, one `get_public_key` (once per manager) and six
  `decrypt` for a live protocol or certificate token, three for a basket.
- #589 (the keeper's 2026-11-03 19:0xZ reading under 23.5 (c)): the two
  key-linkage reveals ask the BRC-98/99 protocol permission ahead of the
  key route, as the reference's permissions manager does (ts-stack@edf6e03
  `WalletPermissionsManager.ts:5190-5221`): `reveal_counterparty_key_linkage`
  the level-2 protocol `counterparty key linkage revelation <counterparty
  hex>`, `reveal_specific_key_linkage` the level-2 protocol `specific key
  linkage revelation <protocol name> <key id>` (`all` in place of the key
  id below level 2), each for the request's verifier with its `privileged`
  and `privileged_reason`, under `PermissionUsageType::LinkageRevelation`;
  `seek_permissions_for_key_linkage_revelation` off admits it with no
  prompt (`:1851`). A privileged reveal still goes to the privileged key
  manager (#569), after the check. Before, neither reveal asked. Host note
  (bsv-wallet-cli#386): a reveal under a permissions manager now prompts
  where none did, with the protocol names above as the host's handler sees
  them, the verifier as the counterparty; the config flag turns it off.

- fuzz corpus: the four `bhs` seeds under #148's old fixture names (`get_chain_tip_header` and
  `get_header_for_height`, `429_is_an_error_asked_again` and `429_without_retry_after`, answer
  `0_0`) removed; their bytes sit under six other committed `bhs` names (one header), so the
  target loses nothing. The seeder's stale report (#743) named them; a corpus removal is its own
  commit by the captain's hand.

- #719, #720 (the keeper's 2026-11-03 19:0xZ reading under 23.5 (c)):
  `get_public_key` with `identity_key: true` asks the permissions manager
  the level-1 protocol `identity key retrieval` with usage `IdentityKey`,
  counterparty `self` (dropped at level 1) and the request's `privileged`
  and `privileged_reason`, as the reference's `getPublicKey` does
  (ts-stack@edf6e03 `WalletPermissionsManager.ts:5174-5185`); before, it
  asked nothing. Both branches of `get_public_key` pass the request's
  `seek_permission` (absent read as true, `:5169`, `:5182`, `:1487`), and
  with it false and no grant the call is refused with `Access denied: No
  protocol permission token found (seekPermission=false).`, class
  `Unauthorized`, and no prompt (`:1533`); before, the flag was ignored.
  The other six key calls keep seeking, as the reference passes no flag
  there. `ensure_protocol_permission`'s signature and answer are
  unchanged. Host note (bsv-wallet-cli#386): a host's
  `PermissionRequestHandler` now sees a prompt for an identity-key request
  where none came, unless its config turns
  `seek_permissions_for_identity_key_revelation` off; and a
  `get_public_key` request with `seekPermission` false is answered without
  a prompt: admitted under a grant the manager's cache still holds (five
  minutes, lost on a restart; the reference also finds a stored token,
  which the port does not, #751), else refused; the admin originator and a
  usage flag turned off are admitted ahead of the seek check, as before. A
  `StorageClient` over a permission-managed wallet now meets the
  identity-key prompt too.
- #735: the sync chunk's lengths (`estimate_size`'s serialized length and
  the twelve row counts into `ChunkingState::add_items` in
  `src/storage/sqlx/sync.rs`) convert to `u32` saturating at `u32::MAX`
  rather than with `as u32`, which wrapped a length past the type small, so
  a chunk that large read as having room; held at the bound it reads as
  full, as #711's sums do. Below the edge nothing changes. Found in #711's
  read.
- #711: the sync chunk's item count and rough size (`ChunkingState::add_items`
  in `src/storage/sqlx/sync.rs`) saturate at `u32::MAX` rather than adding
  plainly, so a sum past the edge holds at the bound and the chunk reads as
  full; a plain add panicked in a debug build and wrapped small in release.
  Below the edge nothing changes. Found by the #703 lane, beside #697's and
  #703's checked sums.
- #723: `fuzz/seed_corpus_test.py`, the seeder's check file: the
  three-write case of #713's held set (PR #722) on a scratch corpus, run in
  CI's checks job. The committed corpus is unchanged.
- #713: `fuzz/seed_corpus.py` takes a file's old digest out of a target's
  held set when it overwrites that file (two providers in one fixture
  writing one name), so a later seed with the replaced bytes under a new
  name is written rather than skipped; the set counts the files holding
  each digest. The committed corpus is unchanged. Found in PR #712's read.
- #581: the seven key calls (`get_public_key` with a protocol, `encrypt`,
  `decrypt`, `create_hmac`, `verify_hmac`, `create_signature`,
  `verify_signature`) pass the request's counterparty and
  `privileged_reason` to the permissions manager, as the reference passes
  `requestArgs.counterparty || 'self'` and `requestArgs.privilegedReason`
  (ts-stack@edf6e03 `WalletPermissionsManager.ts:5165-5384`); both were
  absent. The manager drops the counterparty of a level-1 protocol, as the
  reference's `:1505` does, so a level-1 grant covers every counterparty
  and its prompt carries none. Host note (bsv-wallet-cli#386): a
  `PermissionRequestHandler` sees, for a key call at level 2,
  `counterparty` filled (`self`, `anyone` or the key's hex, `self` when the
  request names none), and `reason` the request's `privilegedReason` at
  either level, where both were `None`; a level-2 grant is now cached per
  counterparty. A direct `ensure_protocol_permission` caller passing a
  counterparty at level 1 is answered without it. No type changes shape.
  A witness per call pins its usage type, which no test read (a wrong
  type left the suite green). Found in PR #579's cold read.
- #587: `tools/scoreboard-write` dates a cell from its record section's own
  `measured_at` where the section carries one (`mutation_score`,
  `fuzz_hours` in `tools/ratchet.json`), the top-level date otherwise, and
  `--check` compares with the same rule. Every cell had carried the
  top-level date `tools/ratchet --write` sets for the hygiene metrics, so
  the Mutants figure of 2026-11-02 and the fuzz hours of 2026-11-01 read
  2026-11-03; the NORTH-STAR table is re-rendered with their own dates.
  Found in PR #586's cold read.
- #582: `fuzz/seed_corpus.py` no longer writes a seed whose bytes the
  target's corpus already holds under another name, so seeding a clean tree
  leaves `git status` clean. The four `bhs` seeds it wrote for the header
  ladders' renamed 429 scenes (#148) were the same bytes as ten committed
  `bhs` seeds; the committed corpus is unchanged (bhs 897). Found by the A8
  fix lane (p5-556-a8-beef-bytes-b).
- #697: the list finders bind the offset as `i64` (as #226 made the
  limit), so an offset above `i32::MAX` no longer wraps negative.
  `list_certificates` and `list_actions` at an offset of 2^31 answered the
  head of the store (SQLite reads a negative OFFSET as 0) with a total of
  the offset plus that page, and at `u32::MAX` panicked in a debug build on
  the total's sum. They now answer an empty page: `list_certificates`
  counting the store (#686), `list_actions` the offset by its own rule
  (#674). The totals' sums are checked; one past `u32::MAX` answers the
  count. `list_outputs`' `i32` offset never wrapped (#230); its bind and sum
  take the same shape. Found by the #686 lane.
- #703: the twelve sync-chunk finders in `sync.rs` bind their `u32` limit
  and offset as `i64` (as #697 made the list finders' offset and #226 the
  limit), so a value past `i32::MAX` no longer wraps negative. A chunk asked
  at an offset of 2^31 answered the head of the table (SQLite reads a
  negative OFFSET as 0) and now answers no rows; below `i32::MAX` nothing
  changes. Found by the #697 lane.
- #686: `list_certificates`' `total_certificates` takes `list_outputs`'
  three branches (`short_page_total`, #674): a full page and an empty page
  past the start answer the stored count, every other page the offset plus
  the page. Offset 100 over three certificates answered 100 and now answers
  3; every non-empty page answers as before; limit 0 (a direct storage
  call; the wallet's door refuses it, #226) keeps answering the count, as
  the reference's own branch and the BRC both do. This is BRC-100's `totalCertificates`, "Total number of
  certificates matching the criteria" (BRCs@5119a9b wallet/0100.md:2294),
  and diverges from the reference's listCertificates.ts:67
  (ts-stack@edf6e03), which answers a short page's length alone (1 at
  offset 2 over three). The keeper's reading of 2026-11-03 takes the BRC's
  definition; `docs/ARCHITECTURE.md` D31 carries the filing.
- #674: `list_outputs`' `total_outputs` takes the reference's three branches
  (ts-stack@edf6e03 listOutputsKnex.ts `inferShortPageTotal`, 27-32): a
  full page and an empty page past the start answer the stored count,
  every other page the normalized offset plus the page. Offset 100 over
  three outputs answered 100 and now answers 3; `i32::MIN` answered
  2147483647 and now answers 3. `list_actions`' `total_actions` takes
  listActionsKnex.ts' own rule (233-238), which answers as before except at
  limit 0 (a direct storage call; the wallet's door refuses it, #226), now
  the page (0) where it was the count. Found by the #230 lane;
  the rule is the keeper's reading of 2026-11-03.
- #230: `list_outputs` at `offset: Some(i32::MIN)` no longer overflows the
  reverse-order paging arithmetic (a debug-build panic, "attempt to negate
  with overflow"; a release build wrapped to the same empty page). A
  negative offset now reads `unsigned_abs() - 1`; every other offset answers
  as before. Found by the CLI's #198 review.

### Changed
- Pin `bsv-rs =0.9.0-beta.7` (the tag at `22f03d84`) in `Cargo.toml` and
  `fuzz/Cargo.toml`, retaining `full` and `http`; the build moves no
  compile surface (bsv-rs: no api-break since beta.6; additive: #609's seven
  key-call validators, #610's `certificate_key_bytes`). The privileged key
  route judges the seven key calls with bsv-rs's public validators (#609)
  and the certificate key sites read `certificate_key_bytes` (#610), the
  port's `internalize_args::compressed_key` retired; no text moves at those
  sites. The live internalize door's verdicts and texts move at #654, #660
  and #657, and the create walk's proof at #732, #757, #765 (the host lines
  below). Host lines for bsv-wallet-cli#386 (the beta.7 pin intake):
  - The live internalize door's script word builds a signature check's
    scriptCode from the bytes as the node does (bsv-rs #654). Old: under a
    post-Chronicle word, a version-2 spend whose unlocking script is
    `<sig> <P> OP_CODESEPARATOR OP_CHECKSIG OP_RETURN 01 00` (or the same
    through `OP_CHECKMULTISIG`) over the locking script `OP_VERIFY OP_1`,
    signed as the node signs it (over `ac6a01006951`), was refused
    (`OP_VERIFY requires the top stack value to be truthy.`), and the same
    spend signed over `ac6a0100` was accepted. New: the node-signed spend is
    admitted and the other refused in those words. A payment the node
    accepts is admitted where beta.6 refused it, and the reverse.
  - The encoding check reads a key's length and prefix alone, as the node
    does; a key of the right length and prefix that is no curve point (off
    the curve, or x at or above p) is the signature check's false (bsv-rs
    #660). Old: a spend of `<key> OP_CHECKSIG OP_NOT` with an empty
    signature was refused (`The public key is in an unknown format.`), and
    of `1 <key> 1 OP_CHECKMULTISIG OP_NOT` (`OP_CHECKMULTISIG requires
    correct encoding for the public key and signature.`). New: both are
    valid, in both eras, at versions 1 and 2. A payment the door refused at
    beta.6 is admitted (`script_pin_tests/pubkey_encoding_660.rs`, the key
    `02` with x = 5, at Genesis + 100 and at Chronicle).
  - `OP_CHECKMULTISIG` and `OP_CHECKMULTISIGVERIFY` refuse a badly encoded
    key or signature in the encoding check's own words, as `OP_CHECKSIG`
    does (bsv-rs #657); the door's refusal carries the interpreter's text.
    Old: `OP_CHECKMULTISIG requires correct encoding for the public key and
    signature.` (`OP_CHECKMULTISIGVERIFY requires correct encoding for the
    public key and signature.`), whatever the fault. New: the check's
    sentence, for example `The signature format is invalid.` (a signature
    that is no DER; the witness's text at both heights),
    `The public key is in an unknown format.`, `The non-compressed public
    key must be 65 bytes.`, `The compressed public key must be 33 bytes.`,
    `The public key is too short, it must be at least 33 bytes.`,
    `Public key is empty.`. No verdict moves. The CLI's source and tests
    match neither old sentence.
  - Of two BUMPs proving one txid, the last is its proof (bsv-rs #732,
    #757, #765, #764): a BEEF carrying two proofs of one txid attaches the
    last BUMP's path and asks the tracker about its root, where beta.6 took
    the earliest; the create walk's shortcut and the carried-txid linker
    follow (`sibling_bump_tests.rs`).

  Not reaching the toolbox (grep at the pin): #631, #641 and #649
  (`MerklePath::new`'s refusal texts and the empty path): the two
  constructor sites, `src/tsc_proof.rs:115` and
  `src/services/services.rs:3052`, refuse an empty node list, build a txid
  leaf at level 0 and siblings on the path, so no moved shape reaches
  them; #625 (the P2PK and Multisig locks): no caller, the toolbox locks
  P2PKH alone; #723 (`to_asm`'s names): no caller; #616 (PushDrop's
  `canonical_refusal`): no caller, the toolbox calls `PushDrop::decode`;
  #718 (the contacts manager): no caller; #721 and #730 (the
  `IdentityClient`'s `ls_identity` parsers): the toolbox ports the
  reference wallet's discovery and builds no `IdentityClient`. #634 (the
  chunker's IF depth) reaches `script.chunks()` and `PushDrop::decode` at
  `lookup_decode.rs` and `permissions_manager.rs:1586` only on a script
  with a stray `OP_ENDIF` ahead of an `OP_RETURN`: the identity read's
  five-chunk shape and the permission token's byte-equal re-lock refuse
  one at both pins; the SLAP host read's field scan may read other fields
  on one, a token the reference's canonical read refuses (#813, the move
  onto bsv-rs's admin-token decoder).
- #332 (the keeper's 2026-11-03 19:0xZ reading under 23.5 (c)):
  certificate issuance posts to `<certifierUrl>/signCertificate`, as the
  reference's door resolves ``new URL('signCertificate', `${certifierUrl}/`)``
  (ts-stack@edf6e03 `Wallet.ts:772`, posted at `:782`) and Go posts to
  `<certifierUrl>/signCertificate` (go-wallet-toolbox `pkg/wallet/wallet.go`).
  The URL's path is kept and the segment appended after the validator's
  trailing-slash trim (`https://c.example/api/` reaches
  `https://c.example/api/signCertificate`). Served-path note (certifier
  operators, bsv-wallet-cli#386): a certifier is now reached at
  `<certifierUrl>/signCertificate` where it was reached at the URL as given,
  so a certifier served at the bare URL answers on `/signCertificate` or
  its users pass the URL above that path.
- #334 (the keeper's 2026-11-03 19:0xZ reading under 23.5 (c)): the
  production issuance client refuses, before any connection, what the
  reference's `createPublicHTTPSFetch(endpoint.origin)` refuses
  (ts-stack@edf6e03 `Wallet.ts:773`, `PublicHTTPSFetch.ts:189-204,258-271`):
  a URL with a username, password or fragment, or not HTTPS (`Restricted
  requests require a credential-free HTTPS URL`), a literal address that is
  not public (`Restricted HTTPS request targets a non-public address`), a
  hostname resolving to no address, more than 64, or any non-public one
  (`Restricted HTTPS request resolved to a non-public address`), and a
  resolution past 30 s (`Restricted HTTPS DNS resolution timed out`), each
  inside `Network error: `; the approved answer is pinned into the
  connection, no proxy is used and no redirect is followed. The ranges are
  `isPublicNetworkAddress`'s (`:112-152`). Host note (bsv-wallet-cli#386): a
  host running a local certifier on purpose (regtest, the stack's local
  oracles under rule 10) uses the policy client (the test-time or
  `bench-support` build), which admits loopback alone, so nothing of the
  stack's local harness breaks; a certifier on a LAN or docker address is
  refused by both clients, as the reference refuses it (`Wallet.ts:773` has no
  escape either); the production client now refuses what the reference
  refuses.
- #757 (the keeper's 2026-11-03 22:0xZ reading, after #726): the permission
  modules' `on_request` and `on_response` on the five basket and label
  calls, as the reference's wrappers do (ts-stack@edf6e03
  `WalletPermissionsManager.ts`). `list_outputs` and `relinquish_output`
  delegate a `p <scheme>` basket through #726's helper (`:5080-5140`): the
  basket check (listing, removal) is skipped and the module's arguments
  reach the listing or the relinquish. `create_action`, `list_actions` and
  `internalize_action` chain every module their `p ` baskets (the outputs',
  the basket insertions') and `p ` labels name, one per scheme, baskets
  then labels, `on_request` in order and `on_response` in reverse
  (`:4294-4338` with `:4500-4520`, `:4913-4961`, `:5059-5078`); a `p `
  label must be `p <scheme> <payload>` (`:920-958`); `create_action` skips
  the insertion check on a `p ` basket, and its spending check runs on the
  outputs the modules answered, after the chain, as the reference
  authorises the spend of the action they built (`getExactActionSpend`,
  `:4516`), so a module cannot lift the ceiling; the modules' arguments are
  validated again, as the reference's underlying call validates its own. The method names are `listOutputs`,
  `relinquishOutput`, `createAction`, `listActions` and
  `internalizeAction`; the JSON is bsv-rs's camelCase serde of the
  arguments and results. A host's `nosend` module is never asked, and the
  reserved name is refused alike (the keeper's 2026-11-04 reading): a `p
  nosend` basket on any of the five calls and a `p nosend <payload>` label
  on `create_action`, `list_actions` or `internalize_action`, the BRC-177
  expiry label included, are refused with `BRC-177 noSend expiry labels are
  only valid for createAction and listActions` (`:799-801`). The
  reference's built-in module (`:792-826`) parses the BRC-177 labels and
  checks label access on `listActions` (`:796-821`); the port does not run
  it (it checks no labels on `list_actions`, #786), so it refuses the name
  until the module's own row lands. No new public item. Host note
  (bsv-wallet-cli#386): the five calls now ask a registered module for a
  `p <scheme>` basket or label name, the admin originator's calls included;
  a basket grant held under a `p ` name is no longer consulted, so that call
  needs a module; an unregistered scheme is refused with
  `WalletRefusal { class: InvalidParameter }` and the message
  `Unsupported P-module scheme: p <scheme>` (the two basket calls) or
  `Unsupported P-basket scheme: p <scheme>` / `Unsupported P-label scheme:
  p <scheme>` (the three chained calls), a `p ` label outside the grammar
  with `Invalid P-label format: <label>`, a `p nosend` basket or label
  with `BRC-177 noSend expiry labels are only valid for createAction and
  listActions`, each with no prefix (with a manager, a `p nosend` label on
  `create_action` was the door's `InvalidOperation` `Invalid operation:
  Active storage does not support BRC-177 noSend expiry` or its grammar
  refusal, on `internalize_action` the door's `Validation error: ...`, and
  `list_actions` listed; a label the chain does not read as `p nosend`,
  such as `P NoSend expiry seconds 300`, stays the door's); a module's own
  refusal crosses the same way with the module's text.
- #726 (the keeper's 2026-11-03 22:0xZ reading): the permission modules'
  `on_request` and `on_response` on the seven key calls, as the reference's
  `delegateToPModuleIfNeeded` does (ts-stack@edf6e03
  `WalletPermissionsManager.ts:843-885`, the wrappers `:5142-5385`). A
  `get_public_key`, `encrypt`, `decrypt`, `create_hmac`, `verify_hmac`,
  `create_signature` or `verify_signature` whose protocol name starts
  `p ` (as passed, case-sensitive) goes to the module in
  `WalletPermissionsManagerConfig::permission_modules` under the name's
  second word: the module's `on_request` gets the method's camelCase name,
  the arguments in the reference's JSON and the originator, and answers the
  arguments the key route runs with; its `on_response` answers the result
  the caller gets. A module sees getPublicKey's `identityKey` only when it is
  true, as the reference's object has it (`identityKey?: true`,
  `Wallet.interfaces.ts:683`), and an absent key reads back false. The
  protocol check (admin, level 0, the whitelist, the
  seek flag, the prompt) is skipped for that call. `get_public_key`
  delegates only with a protocol id, ahead of the identity-key check; the
  two linkage reveals never delegate. `nosend` is the reference's built-in
  module (`:792-801`): a host's entry under it is ignored, and a key call
  under `p nosend ...` is refused with `BRC-177 noSend expiry labels are
  only valid for createAction and listActions`. No new public item. Host
  note (bsv-wallet-cli#386): a registered module is asked for a
  `p <scheme>` protocol where the ordinary check ran, the admin originator's
  calls included (an admin call under an unregistered scheme is refused where
  it passed, the reference's order: the admin is checked inside
  `ensureProtocolPermission`, after the delegation); a grant held under a
  `p ` name is no longer consulted, so that call needs a module; no config
  flag governs it; an unregistered scheme is refused with
  `WalletRefusal { class: InvalidParameter }` and the message
  `Unsupported P-module scheme: p <scheme>`, no prefix, and a module's own
  refusal crosses the same way with the module's text.
- #572 (tests and the catalogue; no code): `beef_verification/own_word.rs`
  (`verify_own`, the verifier the create door's own word calls, and
  `InputJudgements`, the dispatcher the live doors share), outside every
  catalogue at the oracle-widening lane (#535), joins
  `.cargo/mutants-doors.toml`, and `internalize_custom_instructions_tests`,
  which enters it, joins that oracle's targets. Measured there at 89.47
  percent (17 of 19, 4 unviable); its two survivors,
  `48:27: replace -= with += in read_tx` and `with /=`, are killed by a
  lib host-verifier test,
  `host_body_offsets_lie_within_the_signed_transaction`: the body a host
  `SpendVerifier` receives carries every output offset within the signed
  transaction, as its inputs' are. The file scores 100 percent (19 of 19);
  its floor is 100, the record in `docs/census/mutants-oracle-2026-11-01`
  (`issue_572` in its json).
- #604 (tests and the catalogue; no code; the floors lane #534):
  `create_action/mod.rs`, the create door itself, at 62.16 percent under
  `--lib` and 81.08 under the widened re-measure against its floor of 80,
  joins `.cargo/mutants-doors.toml` and leaves the lib set. Five of its
  seven widened survivors are killed by lib tests from the door's rules:
  the delayed route may spend a change coin not marked spendable and the
  immediate route may not (`339:9`, `is_delayed` as `false` and as `true`),
  the step counts only the coins its route may spend (`399:13: delete !`),
  with no caller tracker the step reads stored proofs against the
  storage's own (`203:47: replace || with &&`), and the door sets
  `is_new_tx` itself (`738:21`). The other two (`311:9`, `Again`'s Display;
  `713:27`, the no-input guard) are equivalent mutants (`docs/MUTANTS.md`).
  The file scores 94.59 percent (35 of 37, 2 unviable) under the door
  oracle; the floor stays 80, the record in
  `docs/census/mutants-complete-2026-11-02` (`issue_604` in its json).
- #602 (tests and the catalogue; no code; the floors lane #534):
  `services/providers/bhs.rs` (the header service's `current_height` and
  `is_valid_root_for_height`, the chain's evidence the tracker's verdict
  reads), at 66.67 percent under `--lib` and under the widened re-measure
  against its floor of 80, joins `.cargo/mutants-doors.toml` (the lib and
  the integration targets that enter it, `fixtures` among them) and leaves
  the lib set. Its four survivors are killed by lib tests from the rules:
  a failed status is the service's error, never its body read as a height
  (`123:12: delete !`), and a root is valid for a height when it is the
  merkle root of the header there and invalid otherwise (`165:9` with
  `Ok(true)` and with `Ok(false)`, `166:31: replace == with !=`). The file
  scores 100 percent (12 of 12, 5 unviable); the floor stays 80, the
  record in `docs/census/mutants-complete-2026-11-02` (`issue_602` in its
  json, and in the widened and door oracle records).
- #601 (tests and the catalogue; no code; the floors lane #534):
  `create_action/beef_walk.rs` (`beef_bfs_walk`, the BEEF walk over the
  stored BUMPs), at 72.73 percent under `--lib` and under the widened
  re-measure against its floor of 80, joins a catalogue of its own,
  `.cargo/mutants-evidence.toml`: the lib and the six integration targets
  that enter it, run by the Mutants workflow's `evidence` job. Five of its
  six survivors are killed by lib tests from the walk's rules (the proof
  budget of eight asks a walk, every input of an unproven transaction
  queued, a stored BEEF lacking its subject pruned to its inputs' closure);
  `307:29: replace && with ||` is declared equivalent (a queued copy is
  dropped at the loop's head). The file scores 95.45 percent (21 of 22,
  1 unviable); the floor stays 80, the record in
  `docs/census/mutants-paths-widened-2026-11-02` (`issue_601` in its json).
- #573 (tests; no code): `own_word.rs`'s two survivors under the door
  oracle of the oracle-widening lane (#535). `46:47: replace match guard
  text == NO_HEADER_SERVICE with true in own_word_tip` is killed by a lib
  door test, `own_word_holds_for_a_header_service_fault_other_than_not_configured`:
  only the services' not-configured answer gives the own word the latest
  era, and any other header-service fault holds the signAction route
  before the writer. `92:44: replace || with && in judge_own_tx` is
  declared equivalent (a source transaction is placed in exactly one of
  the two sets, so the mutant only repeats a read). The file scores 85.71
  percent (6 of 7) under `.cargo/mutants-doors.toml`, from 71.43; the
  floor is raised from 71 to 80, the record in
  `docs/census/mutants-oracle-2026-11-01` (`issue_573` in its json).
- #574 (tests; no code): `must_spend.rs`'s survivor under the door oracle
  of the oracle-widening lane (#535), `131:31: replace || with && in
  NamedCoin::read`, is killed by a fixtures test,
  `a_held_coin_is_refused_as_held_ahead_of_the_received_rule`: a coin
  another action holds is refused as held for a delayed action, ahead of
  the received rule. The file scores 100.00 percent (19 of 19) under
  `.cargo/mutants-doors.toml`, from 94.74; the floor stays 80, the record
  in `docs/census/mutants-oracle-2026-11-01` (`issue_574` in its json).
- #743: `python3 fuzz/seed_corpus.py --report-stale` prints each committed
  named seed the run no longer writes as `stale: <path>` and exits 1;
  hash-named files (40 lowercase hex, libFuzzer's SHA-1 name) are not
  reported. CI's seeder exit-test step runs it, so a seed left behind by a
  removed or renamed fixture fails the step; nothing is deleted. Found by
  the #737 lane.
- #737: CI's checks job runs the fuzz seeder's exit test (`python3
  fuzz/seed_corpus.py`, then `git status --porcelain` over `fuzz/corpus`
  must be empty), which `docs/FUZZ.md` named (#582) and no workflow ran; a
  fixture rename or a seeder change that rewrites the committed corpus now
  fails the step. Found by the #723 lane.
- #723: `fuzz/seed_corpus_test.py`, the seeder's check file: the
  three-write case of #713's held set (PR #722) on a scratch corpus, run in
  CI's checks job. The committed corpus is unchanged.

- #684: the `mysql` feature now implies `sqlite` (`mysql = ["sqlite",
  "sqlx/mysql"]`). `StorageSqlx` is SQLite-typed throughout and no MySQL
  store exists, so `--no-default-features --features mysql` failed with 40
  errors (unresolved `sqlx::sqlite` imports, `Sqlite` and `SqliteConnection`
  types, the SQLite busy-code error path); it now builds the SQLite store with
  the MySQL driver beside it. Found by the #658 lane; `full` and
  `--features mysql` with the default on build as before.
- #584 (tests; no code): the #546 and #530 dump witnesses read no shared
  temp folder. Found by the complete Mutants run (lane
  p5-mutants-complete-box-c, 2026-11-02, base 42559923), where the #546
  witness listed a temp folder holding 1.3 million files in 171 s, 274 of
  the run's 288 timeouts. The #546 witness drops its scan:
  the dump named its path in the refusal text, so the `names no dump`
  assertion carries the claim. The #530 witness reads one path,
  `beef-<txid8>.hex`, the old dump's fixed name. Under 1,000,000 unrelated
  files in `TMPDIR` each ran in 0.00 s and 0.02 s, against 1.70 s and
  1.65 s for the scans on the same host.
- #658 (manifest; no behaviour change): `sqlx` is built with
  `default-features = false` and `runtime-tokio`, `chrono` and `uuid`
  named. sqlx's default features `any`, `macros`, `migrate` and `json` are
  dropped (the crate uses no `query!` macro, `FromRow` derive, migrator,
  `Any` pool or `Json`), and with them `sqlx-macros`, `sqlx-macros-core`,
  `heck` and `dotenvy`; the crate's `sqlite` and `mysql` features map to
  sqlx's as before. A cold unit build at four jobs no longer builds 36
  units twice (359 units to 319; figures in
  `docs/census/ci-speed-loop-3.md`). A dependent that used those sqlx
  features through this crate's unification must now enable them itself.
  The owner's word of 2026-11-03, through the keeper.
- #651 (tests; no behaviour): the four services tests of #634's ten that
  reach no crate feature (the 81-row status table, the rule-28 utxo table,
  the ladder lock and the ladder replay) run in the `sqlite` Test Suite job
  and are ignored with their reason in the remote-only job, the ladder cut
  test's pattern; `tools/ignore-sites` (with `tools/ignore-sites-test`)
  refuses a `cfg_attr(not(feature = "sqlite"), ignore` site the
  `sqlite,remote` build does not run (`docs/census/ci-speed-loop-2.md`, loop two's cut (3); the guard's CI wiring is #656).
- #656 (CI and tools; no behaviour): each Test Suite job runs
  `tools/ignore-sites` as its last step on the test lists of its own builds
  (no new job or required context; about a second on the box), the sqlite
  job for the `cfg_attr(not(feature = "sqlite"), ignore` sites and the
  remote-only job for the symmetric `cfg_attr(feature = "sqlite", ignore`
  sites; the guard matches a site by its full module path rather than its
  function name, so a dead test sharing a running test's name is red; its
  cases (thirteen) are a `checks` gate.
- #693 (CI and tools; no behaviour): the two gaps the #691 read left in
  `tools/ignore-sites`. Each Test Suite job's lists now carry cargo's
  stderr, whose `Running` line names the binary, and a site matches a test
  of its own binary (a dead `a::slow` under `tests/t/` beside a live
  `a::slow` in the lib read ok and is now red); a site's `cfg_attr`
  predicate is parsed (`feature` leaves under `any`, `all`, `not`; `ignore`
  anywhere in the attribute's list) and read under each job's features, so
  `cfg_attr(not(feature = "sqlite"), tokio::test, ignore)` and
  `not(any(feature = "sqlite", ..))` are sites; the cases are twenty-six.
- #659 (manifest and two `use` sites; no behaviour change): the direct
  dependency on `futures-util` is removed from `Cargo.toml`; its two uses in
  `src/services/providers/arcade.rs` (`StreamExt`, `stream::iter`) read the
  same items through `futures`, already a dependency. The resolved set is
  unchanged: `cargo tree -e normal` before and after is identical (226
  packages; `futures-util` stays through `futures`, `reqwest`, `sqlx` and
  `tower`), the feature view loses only the `default` umbrella the removed
  edge requested while each feature it expands to stays enabled by the
  other dependents, and the direct edges go from 23 to 22 (the keeper's
  reading of 2026-11-03 12:0xZ: a removal that leaves the resolved set
  unchanged is the captain's hand).
- #669 (tools and docs; no code): HANDOFF.md's landing rows are a file
  per PR, `docs/handoff/<yyyy-mm>/<pr>.md` (the 25 rows of 2026-11-01 to
  2026-11-03 moved verbatim; the #538 "Landed" bullet, which has no kind
  words, stays below the markers by hand); `tools/handoff-rows`
  regenerates the Next section between two marker lines (`--write`), lists
  the rows (`--list`) and checks the page against the files (`--check`,
  `--strict` at the fold), its cases in `tools/handoff-rows-test`; the
  `checks` job runs both, `--check` on a docs-only run too. `--check`
  fails past the keeper's bound on waiting files: more than three, or the
  oldest older than six hours, counting the waiting files on the change's
  base (`--base`), its own row file outside the bound. Two open PRs' rows no
  longer conflict in the merge queue.
- #670 (docs; no code): the CI speed record
  `docs/census/ci-speed-2026-11-02.md` keeps loop one and the fleet's
  runner cap, under the 800-line bound; loops two, three and four move
  verbatim to `docs/census/ci-speed-loop-2.md`, `ci-speed-loop-3.md` and
  `ci-speed-loop-4.md`, each linked from the record's "The loops".
- #638 (tools; no code): `tools/slot-occupancy` reads the account's
  Actions runs and jobs with `gh api` (reads only, `--days`, `--repos`,
  `--from-cache`) and prints the runner-slot occupancy by hour of the day:
  runner-minutes, the peak concurrent jobs (all, non-heavy, heavy), the
  queue waits, the per-minute non-heavy percentiles, the minutes at the
  pool's 20, the heavy-held minutes and the peaks by OS, the heavy runs by
  workflow, a one-line recommendation for the heavy runs' cap and slots,
  and the cap formula's inputs on one line. Its cases are
  `tools/slot-occupancy-test` on a recorded fixture.
  The week's reading is in `docs/census/ci-speed-loop-4.md`.
- #637 (tools; no code): `tools/landing-latency` stages every landing
  into beta from the lane's DONE to the merge (the open, the read, the fix
  rounds, the PR's own run, the queue, the fold) from the PRs' timelines
  and the cca run records, reads only, with its cases on a recorded
  fixture; the night's figures and the cuts they support are in
  `docs/census/ci-speed-loop-4.md`.
- #644 (CI; no code): on a PR's own run, a `*.md` under `tests/`,
  `fuzz/`, `test_vectors/`, `tools/` or `.github/` reaches every test
  under `tools/affected-tests`, the set read from `tools/docs-only`, since
  tests walk those directories; `docs/` and a `*.md` elsewhere still run
  none (`docs/census/ci-speed-loop-2.md`).
- #660 (CI and build metadata; no code): the `a8_census` example declares
  `required-features = ["sqlite"]`, so a `--no-default-features --features
  remote` build skips it instead of failing, and the lint job's remote-only
  clippy runs `--all-targets` as the sqlite step does.
- #635 (CI and dependencies; no code): the architecture doc gate
  (`tools/arch-doc-tests.sh`) lists each test binary once, not once per
  row (345 cargo calls to 14, 63 s to 11 s on the box, the same rows
  judged); `anyhow` moves to dev-dependencies, so a dependent no longer
  compiles it, and the unused `tokio-test` dev-dependency is dropped
  (`docs/census/ci-speed-loop-3.md`).
- #652 (dev profile and tests; no behaviour): `sha2` and `hex` at
  `opt-level = 3` in the dev profile (`[profile.dev.package.*]`, the shape
  of #593's `argon2` and `blake2`), the owner's word of 2026-11-03 through
  the keeper: a census test's busy samples sat 70 to 90% in `sha2` and then
  in `hex`. The four A8 census tests read the 1, 4 and 10 MB census BEEFs
  again (`CENSUS_MEGABYTES`, cut to 1 MB by #634), 4.2 s on the box against
  13.9 s without the override; the planted faults still red
  (`docs/census/ci-speed-loop-2.md`).
- #634 (tests; no behaviour): the ten slowest tests of run 41578469987
  (583 of its 1434 test-seconds) cut: the status and utxo verdict tables
  and the ladder replays build their `Services` over clients shared under
  `cfg(test)` in the test transport (`share_clients_on_this_thread`,
  `SharedClients::building`), the busy door's soak runs 60 rounds, the four
  A8 census tests read the 1 MB census alone, and the ladder cut test runs
  in the `sqlite` build only; every test's planted fault red before and
  after (`docs/census/ci-speed-loop-2.md`).
- #632 (CI; no code): a PR or a merge-queue group whose every changed
  path is a doc (`docs/` and every `*.md`, less the documents a gate
  reads and a `*.md` under `tests/`, `fuzz/`, `test_vectors/`, `tools/`
  or `.github/`) skips every step after each job's docs-only step
  (`tools/docs-only`, its cases a `checks` gate), so the five required
  jobs report green in seconds; a push and a tag's call run everything
  (`docs/census/ci-speed-loop-2.md`).
- #614 and #618 (CI; no code): the workflow runs on beta's merge
  queue (`merge_group`), every required context reporting there, semver
  judging a group against its parent with its PR's `api-break` label;
  a PR's own Test Suite runs the tests its changed paths reach
  (`tools/affected-tests`, its cases a `checks` gate), the queue's run
  the whole suite (`docs/census/ci-speed-2026-11-02.md`).
- #617 (CI; no code): a PR run holds five jobs, not eleven: `lint`
  (Rustfmt, locks, Clippy, the ratchet) and `checks` (scoreboard,
  vectors, fixtures, Documentation) run each gate as its own step and
  name every red one in the job summary; semver stays its own job, its
  cache and the ratchet's on rust-cache; beta's required contexts become
  the five job names (`docs/census/ci-speed-2026-11-02.md`).
- #625: the argon2id memory of a UMP token's password KDF (up to 256 MiB
  inside the reference's bounds) is reserved with `try_reserve_exact`;
  an allocation the host refuses is `Error::ValidationError` naming
  argon2id and the KiB asked, where it aborted the process. No public
  shape moves; the derivation and the vectors are unchanged.
- #624: the CWI manager's password KDF runs on
  `tokio::task::spawn_blocking`. Since #593 an argon2id derivation at the
  reference's defaults (128 MiB, 7 passes, about 330 ms optimised) ran
  inline in `create_profile`, `switch_profile` and `recovery_key`,
  holding a tokio worker for its length and stalling a `current_thread`
  runtime whole; each now derives on the blocking pool over a zeroed
  copy of the password, the key back zeroed on drop, and a failed task
  is `Error::Internal`. The unlock's order (derive, build, write) and
  every method's signature are unchanged.
- #612 (CI; no code): the Test Suite's dependency build is cached by
  rust-cache on the resolved lock, the toolchain and the feature set,
  built without debuginfo or incremental state and run through
  cargo-nextest; the remote-only build is its own job, `Test Suite
  (remote only)`, beside it; and a PR opened with a label runs CI once,
  the semver job reading `api-break` live
  (`docs/census/ci-speed-2026-11-02.md`).
- #593 (stage two of #560; the owner's dependency word of 2026-11-02
  14:4xZ): the CWI key file's tokens derive argon2id, the reference's
  default password KDF, through RustCrypto's `argon2` (`=0.5.3`, no
  default features, version 0x13, in the deny gate). A token's KDF is
  read from its metadata, so an argon2id token and a pbkdf2-sha512 token
  open through one path, each at its own parameters, bounded as the
  reference's `isValidKdfConfig` bounds them; a parameter set outside
  them is refused with the reference's text (`UMP token contains
  unsupported or unsafe KDF parameters.` at derivation, `Serialized UMP
  token contains unsupported or unsafe KDF parameters.` at the reader),
  and a `hashLength` other than 32 with its `XOR length mismatch`. New
  tokens (a new profile's, the migration's, every re-seal) are written
  with argon2id at the reference's defaults (iterations 7, memoryKiB
  131072, parallelism 1, hashLength 32), as the reference's constructor
  writes them, so a token either wallet writes at its default opens in
  the other (`test_vectors/keys/ump-token-*-argon2id*.json`, both ways).
  `CWIStyleWalletManagerConfig::password_rounds` now governs the v1
  records' derivation alone. An offline guess against a new file costs
  one argon2id at 128 MiB and 7 passes where it cost one PBKDF2 of 7777
  rounds. Host note: a migrating unlock, a re-seal or a new profile
  writes an argon2id token, which needs this toolbox to open; a pbkdf2
  token that opens keeps its KDF until its next re-seal, as the
  reference's changePassword keeps it; a toolbox of #560's stage one
  refuses an argon2id profile at derivation with its named reason (`UMP
  token asks argon2id; this toolbox derives pbkdf2-sha512 only (#560
  stage two)`), and a toolbox from before #560 fails at the snapshot
  load, so a host that may roll back keeps a copy of its key file before
  upgrading. Each unlock of an argon2id token holds 128 MiB for the
  derivation, and a host's debug build derives it unoptimised (tens of
  seconds) unless the host's own dev profile carries the two overrides
  this crate's Cargo.toml sets for `argon2` and `blake2` (`opt-level =
  3`); a host's test suite copies them.
- #534 (the owner's 23.5 (c) word; the keeper's reading of 2026-11-02
  10:4xZ): `tools/mutants-floor.json` takes its floors from the complete
  Mutants record (`docs/census/mutants-complete-2026-11-02`, 59.22
  percent of 1,974 viable at base `42559923`): an entry for every
  catalogued file, `http_client.rs` among them, each the figure rounded
  down, never under an existing floor, and 80 for the files on the paths
  that judge the node's word and the chain's evidence (red by design
  until their survivors are triaged); the doors keep #571's floors.
  `docs/MUTANTS.md` states the rule and the oracle note. Measurement
  only: no host behaviour moves.

### Documentation
- #751 (the keeper's 2026-11-03 21:0xZ reading, before any lane on it):
  `docs/design/permission-token-store.md`, a design note for the owner.
  The reference's permission token lifecycle at ts-stack@edf6e03 (the four
  admin baskets, the PushDrop fields and tags, the mint on grant, the
  lookup that admits a seek-false call, renewal, listing, revocation), the
  port's five-minute cache beside it, and two shapes: parity (tokens
  through the create door) and a persisted grant table (a stated
  divergence, the CLI's `origin_grants` at its layer). The recommendation
  is parity in two steps, the read-only token lookup ahead of the mint.
  Nothing is decided; no behaviour moves.
- #769 (the keeper's 2026-11-03 22:3xZ reading on LOW's L59 row): a
  witness per cause a tracker gives the internalize door, and
  `docs/DIVERGENCES.md`, the application-layer divergence register (the rows that wait on the owner's ruling) beside the reorg one,
  with AD1: a proof at a height the header service does not have holds as
  a retryable `ServiceError` (family `Service`) and is admitted on the
  next try, where the reference refuses it as an invalid root
  (ts-stack@edf6e03 `ChaintracksChainTracker.ts:189`, the SDK's
  `MerklePath.ts:499`); the owner's ruling pending, the keeper's
  recommendation to keep the hold. Host note (bsv-wallet-cli#386): an
  unknown height answers 502 `SERVICE_ERROR` and is retried where the
  reference answers a refusal; a tracker transport fault is the SDK's
  typed `TransportFault`, 502 Service; a wrong root at a known height is
  `InvalidBeef`, `InvalidParameter`, 400 Validation. No behaviour moves.

### Fixed

- #226, bsv-wallet-cli#198 (the keeper's reading of 2026-11-03 12:0xZ):
  the three list doors clamped a limit where the reference refuses it.
  Old: `list_actions`, `list_outputs` and `list_certificates` answered a
  `limit` past 10000 with a page of 10000, and a `limit` of 0 with an
  empty page and the true total. New: both are refused before the
  storage call as `validateInteger` refuses them (`ts-stack@edf6e03`
  `validationHelpers.ts:306-324`, at 1708, 1647 and 1199), class
  `InvalidParameter`, `Validation error: The limit parameter must be at
  least 1 length.` and `Validation error: The limit parameter must be no
  more than 10000 length.`; 1 to 10000 and an absent limit answer as
  before. The storage finders no longer clamp, as the reference's storage
  does not, and bind the limit as a 64-bit integer. No offset moves; no
  public type moves. Host note: a host that relied on the clamp sends
  10000 or less; the CLI refuses these values at its own door since its
  #198.
- #576, bsv-wallet-cli#386 (the keeper's reading of 2026-11-01 21:5xZ,
  23.2): `verify_signature` asked no protocol permission. Old: under a
  `WalletPermissionsManager` it was the one key call of seven with no
  check, so any caller verified under any key, privileged or not. New:
  it asks the grant with the request's `privileged` and the signing
  usage type ahead of the route, as its six siblings do and as the
  reference's `verifySignature` does
  (`WalletPermissionsManager.ts:5359-5384`). A wallet with no
  permissions manager is unchanged; no public type moves. Host note: a
  host whose verify ran under no grant now sees the prompt, or the
  manager's `Unauthorized` refusal when the prompt is refused.
### Added

- #616 (tests only): a witness for the CWI key file's stale-sibling
  cleanup's second link-count check (#609), which the cold read of PR #611
  proved by reading alone. A `cfg(test)` hook between the sibling's open
  and its fstat, compiled out of production, hard-links the sibling to an
  outside file in that window: the outside file stays byte-identical and
  the sibling is unlinked unzeroed. With the check replaced by `true` the
  outside file is zeroed and the witness fails. No behaviour change.
- #727 (tests only): `src/wallet/privileged_keys_tests.rs` sat at 793
  lines, under the ratchet's 800 by one witness (the #581 reach read's
  risk). The permission witnesses of the seven key calls (the grant
  under `privileged`, the usage type, the prompt's counterparty and
  reason) move to `privileged_keys_permission_tests.rs` under the same
  `cfg(all(test, feature = "sqlite"))`; no test renamed or changed, the
  wallet module's 433 test names equal before and after. No behaviour
  change.
- #715 (tests only): the sync-chunk wrap-edge witness (#703) seeds a row
  in each of the twelve synced tables through the sync chunk door before
  the chunk is asked, and reads each table's head row at offset 0 and no
  row at 2^31 and `u32::MAX`. It held the default basket alone, so the
  #710 read's plant of the old `as i32` offset bind on the commissions
  finder stayed green; that plant, and the same plant on each of the other
  eleven finders, now fails it. No behaviour change.
- #683 (bench-support and tests only): a loopback transport for a host's
  tests. Under `bench-support`, `benchmark_support::LoopbackTable` and
  `LoopbackAnswer` answer every request of the clients built inside
  `LoopbackTable::building(|| ...)` from the test's own rows (method, host,
  path; status, headers, body), with no socket, TLS, DNS or timer; an
  unmatched request reads the socket's send fault, `error sending request
  for url (<url>)`. The texts a host sees through it are the socket
  transport's for the same answer, byte for byte, and each difference is
  named per fixture in `docs/census/ci-speed-loop-4.md`, the table the
  CLI's #526 moves its gate-vector, served-BEEF and wire fixtures under;
  the CLI is told the table at the landing. Production builds re-export
  reqwest's types as before.
- #631: `CWIStyleWalletManager::with_kdf_in_flight(self, permits: usize)
  -> Result<Self>` and `managers::DEFAULT_KDF_IN_FLIGHT = 4`, the
  password derivations the CWI manager runs at once (argon2id holds
  128 MiB per derivation at the token's parameters, so 512 MiB at the
  default). Since #624 each derivation runs on tokio's blocking pool, up
  to 512 threads, so N unlocks at once held N times 128 MiB; now
  `create_profile`, `switch_profile` and `recovery_key` take a permit of
  a `tokio::sync::Semaphore` before `spawn_blocking`, in the order asked,
  held until the key is back. `new` starts at the default; the method, a
  consuming builder run once before use, replaces the semaphore with one
  of `permits`. It refuses 0, and a count past tokio's
  `Semaphore::MAX_PERMITS`, with `Error::InvalidArgument("with_kdf_in_flight(0):
  kdf_in_flight must be in 1..=<max>")`, before any derivation.
  `CWIStyleWalletManagerConfig` and every existing signature are
  unchanged; the unlock's order is unchanged.
- #556 (the owner's word of 2026-11-01 14:1xZ, the keeper's reading 22.9
  (a)): the `a8-beef-bytes` cargo feature, off by default and not part of
  `full`. With it on, the internalize door reads the AtomicBEEF once for
  its subject scan, structure pass and word pass (the oracle path reads it
  four times, each reading a SHA-256 and a copy of every body in bsv-rs's
  decoder), create's judge of the caller's `inputBEEF` reads the caller's
  BEEF and the assembly once each (four readings before), and the assembly
  keeps the caller's parsed BEEF instead of cloning it. The verdicts, the
  texts and the stored rows are the oracle's (a differential test and the
  fuzz target `a8_beef_bytes` run both paths on the same bytes). With it
  off nothing changes; it turns on for a line only on the owner's word
  (A8-6). The counts and the bench are `docs/a8/cycle-1-beef-bytes.md`.

### Changed, breaking

- #569, bsv-wallet-cli#386 (the owner's word of 2026-11-02 13:2xZ),
  api-break: `reveal_counterparty_key_linkage` and
  `reveal_specific_key_linkage` with `privileged: true` derived under the
  everyday key. Old: both answered from the wallet's own `ProtoWallet`
  whatever the flag, after the seven key calls had moved to the privileged
  key manager (#186). New: both take the key route the seven take, as the
  reference's `Wallet.ts:467-490` does: the argument validators ahead of
  the route, then the manager with the caller's `privileged`,
  `privilegedReason` and originator; with no manager the reference's refusal,
  `WalletRefusal { class: NotImplemented }` with the text `Privileged
  operations require the Wallet to be configured with a privileged key
  manager.` byte for byte. An unprivileged reveal is unchanged. The public
  shape: `PrivilegedKeyManager` gains both methods as required methods (no
  default body), bsv-rs's interface argument and result types, so the
  trait is the reference's nine (`PrivilegedKeyManager.ts:343-385`); an
  implementor adds both (none exists in this repository or the CLI beyond
  the test double). Host note: a privileged reveal on a wallet with no
  manager is now this refusal where it was an everyday answer. Residue: a
  privileged reveal asks no permission of a `WalletPermissionsManager` (the
  reference asks a `linkageRevelation` permission in its wrapper,
  `WalletPermissionsManager.ts:5190-5221`), #589.
- #560, #594, bsv-wallet-cli#386 (the owner's word of 2026-11-02 13:2xZ,
  and of 14:4xZ for the migration's shape, #594 (a)), api-break: the
  `CWIStyleWalletManager` key file is the reference's UMP token format.
  Old: the toolbox's own layout (`save_snapshot`: a 32-byte key and the
  profiles' JSON under it), each profile's key `primary_pad XOR
  PBKDF2-SHA512(password, salt = the 16-byte profile id)`; `UmpToken {
  version: 1, key_encrypted, profiles_encrypted }` and `WalletSnapshot`
  were unused shapes. New: version 3, one reference UMP token per profile
  (`CWIStyleWalletManager.ts:415-498` at ts-stack edf6e03, its binary
  `serializeUMPToken` layout) with a random 32-byte `passwordSalt` from
  the OS, `passwordKdf` metadata (`pbkdf2-sha512` at the configured
  rounds, 7777 by default, with the reference's full params JSON; a
  reference token with no metadata opens at 7777), `umpVersion` 3, and
  the reference's password, presentation and recovery blobs and encrypted
  profiles around a random root; the profile's wallet key is unchanged. A
  token not on chain is written with the null txid at index 0 as its
  outpoint, which the reference's reader takes (it refuses an empty one).
  A v1 file still opens. At a v1 profile's next unlock a token joins its
  v1 record (a fresh salt and root, the pad moved so the key does not)
  and, with a key file open (`open_key_file`), the file is re-written (a
  sibling, a sync, a rename, the directory synced); the v1 record stays
  until a later unlock opens the token, whose GCM tag proves the same
  password both times, and then leaves. A token that refuses beside the
  v1 record is re-sealed under the arriving password and written, the v1
  record unchanged (#594 (ii), the keeper's reading of 2026-11-02
  19:5xZ). A failed unlock writes nothing. A
  wrong password on a token alone is `Error::AccessDenied` (v1 built
  another wallet). An interrupted write's sibling is zeroed (on unix) and removed at
  the next open; key material is zeroed on drop. The public shapes that
  move: `UmpToken` (the reference's fields, `to_bytes`/`from_bytes`, no
  `new`), `WalletSnapshot` (the reference's layout, `active_profile_id`
  and `new`'s second argument 16 bytes where they were a `String`; both
  types drop `Serialize`/`Deserialize`, their form being the reference's
  bytes), the new `PasswordKdf` and `KdfAlgorithm`, and three new
  manager methods: `open_key_file` and `save_key_file` (the migration
  re-writes the file the manager opened) and `recovery_key` (the
  reference's `getRecoveryKey`, :2356); exports carry the token.
  argon2id parsed and was refused at derivation until #593 (above).
  Design: `docs/design/ump-token-format.md`. Host note: the
  file's version moves at that unlock (or the next save), and an older
  toolbox cannot read it after; a host that may roll back keeps a copy of
  its v1 file. A wrong password while the v1 record is present (v1 has
  no password check) re-seals the token under it and changes nothing
  else; the right password opens afterwards, through v1, and re-seals.
  The v1 record leaves only when a token opens, so the same wrong
  password at two consecutive unlocks drops it and the right password is
  refused after; a host closes that in its wallet builder, which runs
  before the write, by checking the derived identity key against its
  storage's users and returning an error (design 4.3). A host that never
  unlocks a migrated profile twice keeps the profile-id salt in its file,
  and the v1 record beside the token. No host in this stack unlocks
  through this manager today.
  The file is one factor (the presentation key sits beside the token), so
  a holder of the file can test a password guess offline at one PBKDF2 of
  7777 rounds (design 4.3).

### Documentation
- #726 (the keeper's 2026-11-03 19:0xZ reading, before any lane):
  `docs/design/permission-modules.md`, the reference's permission-module
  interface and its delegation on the seven key calls (ts-stack@edf6e03
  `WalletPermissionsManager.ts:179-230`, `:843-885`, `:5142-5385`), the
  port's public `PermissionsModule` trait and `permission_modules` field
  that nothing reads, what a port needs (no new public item for the
  transform pair; one public type and a defaulted trait method for the
  reference's `handleRequest`, the owner's word) and a recommendation.
  Nothing is decided by the note; no behaviour moves.

## [0.14.0-beta.6] - 2026-11-01
### Added

- #191 (the owner's word of 2026-11-01 14:1xZ, 23.2):
  `MonitorOptions::rng_seed: Option<[u8; 32]>`, `None` the default. The
  monitor's one random draw (its instance id, the owner its task locks
  name) comes from a stream seeded by it, for replay; `None` draws from
  the OS. A struct-literal `MonitorOptions` without `..Default::default()`
  names the field.

### Changed

- #191: the remote client's auth nonces (`create_nonce`,
  `create_simple_nonce`, the request nonce), the certifier request id, the
  certificate client nonce's 16 bytes (`create_client_nonce`, #558), the
  managers' key-file bytes (the CWI profile id that salts the password,
  the pads, the snapshot keys) and the monitor's instance id (the owner
  its task locks name) draw from the OS CSPRNG (`rand::rngs::OsRng`)
  directly, as the reference's `Random(n)` draws from
  `crypto.getRandomValues`. Old: `rand::thread_rng()` (`rand::random()`
  for the client nonce). No seed reaches them through any public shape.
  Host note (bsv-wallet-cli#386): no wire or file format moves; the
  nonces, the salts and the monitor's instance id are not seedable.

- #395, #539 (the keeper's reading of 2026-11-01 10:5xZ): the doors'
  script judge names its stack memory figure. Old: `judge_input` (the
  internalize word pass, the create pre-check and the signer's
  `verify_own`) passed `memory_limit: None`, which bsv-rs 0.9.0-beta.5
  reads under the mempool word as the node's policy figure, and the
  module docs described it as uncapped. New: it passes
  `Some(100_000_000)`, the SV mainnet node's stack memory policy on the
  node's count (both stacks, 32 bytes an element over its bytes), a
  policy limit; the operator's consensus knob stays outside the door. The
  figure is explicit so a later bsv-rs reading of `None` cannot move the
  door. Verdicts unchanged: 1,000 elements of 100,000 bytes are still
  refused (`Stack size limit exceeded: 100032000 bytes, the stack memory
  policy is 100000000 bytes.`), 999 and the 33.1 MB reader witness still
  accepted. Host note (bsv-wallet-cli#386): no verdict moves at any door.

- Pin `bsv-rs =0.9.0-beta.6` (the tag at `c90299ee`) in `Cargo.toml` and
  `fuzz/Cargo.toml`, retaining `full` and `http`; the build moves no
  compile surface (bsv-rs: no api-break since beta.5). Host lines for
  bsv-wallet-cli#386 (the beta.6 pin intake):
  - The doors' per-transaction work charge is bsv-rs's public
    `WorkBudget::charge(self, &mut total, input, work)` (bsv-rs #567), called
    once per judged input in input order against the transaction's `u64`
    total; the port's copy of the rule (`InputJudgements::charge`) is
    retired. No cause and no text moves: `... input I not judged: exceeded
    transaction work budget 2147483648 units after T units of work.`
    (`TransactionWorkBudgetExceeded { input, limit, total }`) as at beta.5.
  - The compressed-key validators read through bsv-rs's public
    `wallet::validate_public_key` (bsv-rs #579, the reference's
    `validatePublicKey`): `validate_public_key_arg` (proveCertificate's and
    the certificate gates' keys, the direct and issuance acquire's
    certifier) and the internalize sender; the port's copies retired. No
    verdict and no text moves: the refusal stays `Validation error: The
    <name> parameter must be ...` in the reference's five endings. The
    issued certificate's keys and the overlay record's keys stay on the
    port's `toBinary` read (`Certificate.ts:240-254`, untrimmed, either
    case), which no public bsv-rs helper names.
  - `ResponseAuthHeaders::get_identity_key` reads the header through
    bsv-rs's public `auth::assert_auth_identity_key` (bsv-rs #579, the
    reference's `assertAuthIdentityKey`, `AuthMessageValidation.ts:81-90`).
    Old: an upper-case key and an uncompressed `04` key were read; an
    odd-length key answered `SDK error: invalid hex string: Odd number of
    digits`, a hybrid key `SDK error: invalid public key: Invalid public key
    encoding: elliptic curve point encoding error`, a `05` tag `SDK error:
    invalid public key: Invalid public key encoding: unknown point format`
    and an x off the curve `SDK error: invalid public key: Point not on
    curve`. New: each form is `SDK error: authentication error:
    Authentication identityKey must be a canonical compressed public key.`
    (a space-padded key too), and an x off the curve `SDK error:
    authentication error: Authentication identityKey must be a valid
    compressed public key.` The client's live path is bsv-rs's `Peer`,
    strict since bsv-rs #582; this is the public helper's verdict.
  - bsv-rs #582's transport row at the toolbox's two `Peer` doors: the
    storage client (`storage_client.rs:288-290`) and certificate issuance
    (`certificate_issuance_auth.rs:43-45`) build bsv-rs's `Peer` over
    `SimplifiedFetchTransport`. Old: an upper-case
    `x-bsv-auth-identity-key` on a storage server's or a certifier's
    general answer was read. New: the transport refuses it with bsv-rs's
    `Error::AuthError("Authentication identityKey must be a canonical
    compressed public key.")` and no message reaches the peer, so the
    storage call or the issuance door's `acquireCertificate` answers that
    error where beta.5 answered the call. Witness: bsv-rs's
    `a_general_answer_with_an_upper_case_identity_key_header_is_refused_582`
    (`tests/auth_header_key_strictness_498.rs`, the `upper_case` row of
    `vectors/public_key_validation_579.json`); bsv-rs's witness only, no
    toolbox witness. Host line for bsv-wallet-cli#386: a storage server or
    a certifier sending its identity key in upper case is refused at this
    pin.
  - The wallet wire's `sendWithResults` status byte is BRC-100's and the
    reference's, 1 `unproven`, 2 `sending`, 3 `failed` (bsv-rs #590; was
    0/1/2), another byte refused as `Unknown sendWith result status code:
    N`. No toolbox code moves: the toolbox maps the status by name
    (`wallet.rs`, the create and sign doors; `json_rpc.rs`, the error
    body's results). A host on the binary wire reads the right status once
    both ends are on this pin; a toolbox on beta.5 and a host on beta.6 (or
    the reverse) disagree on the byte until both take it: on beta.5's wire
    a TypeScript wallet's `sending` read as `failed` and its `failed` was
    refused, and a client at this pin reads beta.5's codes off by one
    (`00` refused, `01` as `unproven`, `02` as `sending`).
  - bsv-rs #585, #587, #588, #545, #558, #559, #566, #568 (the identity
    parsers, `get_verifiable_certificates`' certifier set, the private
    result-key copies, PushDrop's key bytes, the contact conversions) and
    #582's `validate_result_public_key`: no toolbox path calls them, and no
    toolbox site copies the result validator's key rule (the toolbox writes
    wallet results; it reads none back), so no verdict moves here.
  - bsv-rs #571: `serde_json`'s floor is 1.0.125; the toolbox's lock
    resolves 1.0.154. R56 (bsv-rs #491) is unchanged at this tag and
    ts-stack #1451 is open, so beta.5's line stands. bsv-rs #604 (an
    abort refusal's kind) is not in this tag.
  - bsv-rs #574 and #577 (the nightly Mutants jobs: the complete
    scoreboard and the shards under the memory ceiling) touch no toolbox
    path.

### Fixed

- #546, bsv-wallet-cli#386: a refused BEEF graph wrote its bytes as hex
  to the temp folder. Old: when the create door refused a graph's
  structure, `describe_invalid_beef` wrote
  `$TMPDIR/beef-rejected-<millis>-<pid>-<n>.hex` (`std::env::temp_dir()`)
  and named the path at the end of the refusal text (`; dump <path>`),
  with no option and no cleanup. New: no write; the text alone, which
  still names the roots, the missing inputs, the transactions that need
  them, the entries the sorter could not place and the sizes, and now
  ends at the byte count. The reference has no such write
  (`createAction.ts` at ts-stack@edf6e03). Host note: the host's temp
  folder stops gaining these files; a host wanting the bytes keeps the
  BEEF it passed.
- bsv-rs #553 read at the beta.6 pin: the discovery door reads an overlay
  identity record behind a leading byte-order mark, as the reference's
  `certificateRecord` reads it through `toUTF8Strict` (a fatal
  `TextDecoder`, which drops one mark; ts-stack@edf6e03
  `identityUtils.ts:88`, `primitives/utils.ts:224-228`). Old: the entry was
  dropped (`serde_json` refused the mark: `expected value at line 1 column
  1`). New: it is read and verified as any other; a second mark is the
  text's and the entry is dropped, as `JSON.parse` refuses it. Host line for
  bsv-wallet-cli#386: a discovery answer can carry one more certificate.
  Test: `a_record_behind_a_byte_order_mark_is_read_as_the_reference_reads_it`.
  Residue: a lone surrogate escape the reference keeps (bsv-rs #566) is
  still refused here.
- #554, bsv-wallet-cli#386: the tip read answered the header service's
  Retry-After window in another error class than the tracker's other two
  reads. Old: `FallbackChainTracker::mining_tip` (and the Chaintracks
  client's own `ChainTracker` root check and tip read) answered a 429
  inside the window (`Rate limited: Chaintracks: retry after <n>s`), a
  send fault or a timeout as `ChainTrackerError::Other`, where the
  fallback tracker's root check and height read answer
  `NetworkError`. New: `NetworkError` with the client's text unchanged,
  so bsv-rs's Display prefix reads `network error: ` where it read
  `chain tracker error: `; a frame or header the client refuses (header
  bytes that are not hex, a range that does not end at the tip) stays
  `Other`. Host note: a host matching `ChainTrackerError::Other` for the
  tip read's rate limit or transport fault now sees `NetworkError`; no
  verdict moves (the wallet reads a tip fault as no tip, the latest era,
  #464, and no code of ours matches on the class).
- #554, #565, bsv-wallet-cli#386: the Chaintracks reads gave one fault
  kind two error classes, by read. Old: the client's `ChainTracker` root
  check and tip read (and so `FallbackChainTracker::mining_tip`, which
  passes it through) answered every fault as `ChainTrackerError::Other`,
  a 429 inside the Retry-After window (`Rate limited: Chaintracks: retry
  after <n>s`) among them, where the client's and the fallback tracker's
  height read answered every fault, a refused frame too, as
  `NetworkError`. New: one mapping, `tracker_fault`, for the client's
  root check, height read and tip read, one class per fault kind
  whatever the route. `NetworkError`: the Retry-After window, a send
  fault, a timeout, an HTTP error status, a body that fails to decode as
  JSON. `Other`: a frame the client refuses after decoding (a status
  other than success, a missing field, header bytes that are not hex, a
  range that does not end at the tip). The fallback tracker's height
  read and `mining_tip` pass the client's class through; its root check
  is unchanged (`NetworkError` for every header-service fault). Every
  class that moved: on the root check and the tip read, the window
  (#148's gate, not in a release yet), a send fault, a timeout, an HTTP
  error status and a body that fails to decode, on every route
  (`/findHeaderHexForHeight`, `/getChain`, `/findChainTipHeaderHex`,
  `/getHeaders`), `Other` to `NetworkError`; on both height reads, a
  refused frame (`Chaintracks getPresentHeight: status=<s>`,
  `Chaintracks getPresentHeight: missing value`), `NetworkError` to
  `Other`. The texts are unchanged byte for byte (the client's public
  reads and the header ladders keep their `Error` and its text, `Service
  error: Chaintracks findChainTipHeaderHex failed: HTTP <status>` among
  them); bsv-rs's Display prefix reads `network error: ` where it read
  `chain tracker error: `, and the reverse for the height read's refused
  frame. Host note (bsv-wallet-cli#386): no verdict moves (every fault
  stays an `Err`, never `Ok(false)` or `Ok(None)`; the wallet reads a tip
  fault as no tip, the latest era, #464, and no code of ours matches on
  the class); a host matching `ChainTrackerError::Other` or
  `NetworkError` for these faults, or printing the class's prefix, sees
  the class above.

- #186, #142, bsv-wallet-cli#386 (the owner's word of 2026-11-01
  14:1xZ, the keeper's reading (6) 23.2): a privileged request was
  answered under the everyday key. Old: `get_public_key`, `encrypt`,
  `decrypt`, `create_hmac`, `verify_hmac`, `create_signature` and
  `verify_signature` with `privileged: true` were answered by the
  everyday `ProtoWallet` whether or not a `PrivilegedKeyManager` was set;
  `prove_certificate` built the verifier's keyring under the everyday
  key, and the direct `acquire_certificate` took the everyday identity
  key as subject. New: as ts-stack@edf6e03 `Wallet.ts:455-570`, each of
  the seven goes to the manager with the caller's `privileged`,
  `privileged_reason` and `seek_permission`; `prove_certificate` derives
  the keyring through it (`MasterCertificate.ts:383-401`) and the direct
  acquire takes the manager's identity key as subject and proves the
  keyring under it (`Wallet.ts:698-724`). With no manager the seven and
  the direct acquire are `WalletRefusal { class: NotImplemented, message }`,
  the message the reference's text byte for byte: `Privileged operations
  require the Wallet to be configured with a privileged key manager.`; a
  privileged `prove_certificate` with no manager has no guard of its own,
  as `signer/methods/proveCertificate.ts:31-41` has none, and answers the
  keyring helper's decrypt catch, `WalletFault { family: Internal,
  message: "Failed to decrypt certificate field!" }`
  (`MasterCertificate.ts:564-623`), an empty `fieldsToReveal` an empty
  keyring and a field the certificate lacks the subset text. No public
  type moves. Unprivileged calls are unchanged, the permission check
  stays ahead of the route, and issuance reads no privileged key, as the
  reference's does not. The permission check now judges the request's
  `privileged` (`WalletPermissionsManager.ts:5165-5350`): under a
  `WalletPermissionsManager` with `differentiate_privileged_operations`
  on (its default), a privileged key call needs a privileged grant for
  the protocol. Before this change it was judged as unprivileged, so an
  everyday grant admitted it and the everyday key answered; now an
  everyday grant prompts for a privileged one, and a refused prompt is
  the manager's `Unauthorized` refusal, the manager not asked. The two
  key-linkage reveals, `reveal_counterparty_key_linkage` and
  `reveal_specific_key_linkage`, stay under the everyday key with
  `privileged: true`; the reference routes them to its manager
  (`Wallet.ts:467-490`), a trait change on the owner's word, #569;
  `verify_signature` ran no permission check at all in this release,
  where the reference asks a signing grant
  (`WalletPermissionsManager.ts:5359-5384`); #576 closed that gap after
  it, under `[Unreleased]`. The
  argument validators run ahead of the privileged route, so an argument
  refusal (the `privilegedReason` text among them) keeps its text and
  place with and without a manager, as the reference's order has it (its
  substrates validate ahead of `Wallet.ts`); the no-manager refusal
  answers only a valid privileged request. Host note: a privileged request
  on a wallet with no manager is now this refusal where it was a silent
  everyday answer;
  the CLI's 501 mapping (its #145) reads it by its class, and a privileged
  prove with no manager is an `Internal` fault with the reference's text,
  not that refusal. A host that sets a permissions manager and held only
  everyday grants sees a privileged key call prompt for a privileged
  grant (bsv-wallet-cli#386).
- #530, bsv-wallet-cli#386: every immediate broadcast wrote its BEEF as
  hex to the temp folder. Old: the create door's broadcast wrote
  `$TMPDIR/beef-<txid8>.hex` (`std::env::temp_dir()`) on every immediate
  post, with no condition, no option and no cleanup, a debugging aid left
  in the hot path. New: no write; the BEEF is still parsed and checked
  structurally before the post, and the reference has no such write
  (`createAction.ts`, `processAction.ts` at ts-stack@edf6e03). Host note:
  the host's temp folder stops filling with these files; any tooling that
  read them reads the store's `proven_tx_reqs.input_beef` instead.
- #148, bsv-wallet-cli#386: the header services shared no Retry-After
  gate. Old: after a 429 with Retry-After from Chaintracks or BHS, the
  next call asked that header service again at once. New: Chaintracks
  and BHS pass the ladder's gate, the explorers' own (`RateGate`, one per
  base and key in the process, 1 s when no Retry-After is sent, held to
  600 s): the rung is closed for the Retry-After window, a call inside it
  is `Rate limited: <service>: retry after <n>s` without a request, and
  the next rung (BHS after Chaintracks) is asked. Rule 28 as the keeper
  read it on 2026-10-31: a 429 with Retry-After is the server's own word
  on its load, our own header service included. Host note: a host
  running its own Chaintracks sees one call per window after a 429.
- #521, bsv-wallet-cli#376: a header-service fault in discovery was
  answered as no overlay certificates. Old: any `get_chain_tracker` error
  made `discoverByIdentityKey` and `discoverByAttributes` answer an empty
  overlay part (with the identity call's local records). New: only the
  services' not-configured answer (services built with no
  `chaintracks_url`) gives the empty overlay part, as the reference's
  `queryOverlay` answers `[]` with no services; any other error is the
  discover call's answer with the services' own class and text, as the
  reference's uncaught `getChainTracker()` is (ts-stack@edf6e03
  `Wallet.ts:894-901`), and the identity call's local records are not
  answered alongside it. Host note: `CHAINTRACKS_URL=off` is the
  not-configured case and answers as before; a host whose header service
  faults now reads that fault from both discover calls, never "no
  certificates".
- #515, bsv-wallet-cli#386: with no tracker on the caller or the storage,
  the create door asked the services for a header service whenever the
  caller's `inputBEEF` was non-empty. Old: a `get_chain_tracker` error
  other than the not-configured answer refused every such create with
  `ChainTracker verification failed: ...` and the services' text, though
  a BEEF with no BUMP root carried nothing to verify. New: the services
  are asked only when the caller's BEEF carries a caller root (a BUMP whose
  root computes); a BEEF with none goes on as before #511, and one with a
  root still holds with that fault's text, or with the no-header-source
  text where no header service is configured (#511). Host note: the real
  `Services` gives no other error, so `CHAINTRACKS_URL=off` and a
  configured header service answer as before; a host with its own
  `WalletServices` whose header service faults is no longer refused by
  the caller-roots check for a create whose `inputBEEF` carries no root;
  the own-transaction tip (`own_word_tip`, every create the wallet signs,
  #450 and #506) and the pre-check's word for an unproven caller
  transaction the store does not hold (`judge_caller_beef`, #509) still
  read the services' header service and hold on its fault as before.

### CI

- #535, #534 (the owner's word of 2026-11-01 14:1xZ and 14:4xZ): the
  Mutants workflow measures the doors that judge under the node's word
  (`create_action/must_spend.rs`, `own_word.rs`, `review_beef.rs`) under
  `.cargo/mutants-doors.toml`, the lib and every integration target that
  enters a door function (`fixtures`, `caller_complete_funding_tests`,
  `immediate_broadcast_hint_tests`, `known_ancestor_tests`,
  `test_vectors`), as a `doors` shard group of two; `.cargo/mutants.toml`
  excludes them and the scores job reads both catalogues. Old: `--lib`
  alone, must_spend.rs 0.00% (0 of 19). New: 94.74% (18 of 19);
  own_word.rs 71.43% and review_beef.rs 100% under both. The three floors
  are set from the widened figure (80, 71, 80); the record is
  `docs/census/mutants-oracle-2026-11-01.md`. No behaviour changes.

## [0.14.0-beta.5] - 2026-10-31

### Added

- #505 (the owner's word 22.5 of 2026-10-31): `normalize_label` and
  `trim_ecmascript` are public, re-exported as
  `bsv_wallet_toolbox_rs::wallet::{normalize_label, trim_ecmascript}`: the
  one definition of the reference's label rule (`validateLabel`'s
  `trim().toLowerCase()`, ts-stack@edf6e03 `validationHelpers.ts:385-387`,
  `:409-418`, `:411`), ECMAScript's trim differing from `str::trim` at U+FEFF
  (stripped) and U+0085 (kept). Additive; the store and the doors already
  call both. Host line for bsv-wallet-cli#376: the CLI's spend gate replaces
  its copy of `is_ecmascript_whitespace` with these at its beta.5 pin.

### Changed

- #502 (api-break, the owner's 22.2 (a)): `OverlayLookupResolver` answers
  the overlay's outputs, each with its BEEF, never certificates, as the
  reference's resolver answers `OverlayOutputEvidence` (ts-stack@edf6e03
  `verifyOverlayOutput.ts:4`). Old:
  `async fn lookup_by_identity_key(&self, identity_key: &str, certifiers: &[String]) -> Result<Vec<OverlayCertificate>>`
  and `async fn lookup_by_attributes(&self, attributes: &IndexMap<String, String>, certifiers: &[String]) -> Result<Vec<OverlayCertificate>>`.
  New: both answer `Result<Vec<bsv_rs::overlay::OutputListItem>>`
  (`beef`, `output_index`, `context`), the items of an overlay
  `output-list` answer. `OverlayCertificate` stays the door's own type;
  `HttpLookupResolver` answers the outputs it reads. No other public item
  moves. Host note (bsv-wallet-cli#376): a host's own resolver hands over
  each output and its BEEF as the overlay answered them; a bare record can
  no longer be handed over, and an output whose evidence or token fails is
  dropped from the answer (logged at debug as `Overlay output dropped:
  <reason>`, for example `no chain evidence`, `its transaction not in its
  BEEF`, `a root the chain tracker does not hold`).
- #502 (T2: a discovery record without its output's chain evidence is a
  trusted word): `discoverByIdentityKey` and `discoverByAttributes` verify
  each overlay output's chain evidence with the services' chain tracker
  before its identity token is read and again after the certificate's
  crypto (`IdentityEvidenceVerifier.parse`, `identityUtils.ts:600-635`,
  policy `sdk-spv-overlay-graph-v1`): the BEEF's transaction (the Atomic
  subject, else its last) carries the output index; its unconfirmed graph
  is inside the BEEF; every BUMP root is one the tracker holds; a coinbase
  is 100 blocks deep; bsv-rs's stream verifier judges the structure, the
  proofs and each unproven input under the network's word with the doors'
  one work policy (`DOOR_WORK_BUDGET`: 2^31 per input and 2^31 per
  transaction); the token is read from that transaction's output; then each
  held root is asked again. Host line for bsv-wallet-cli#376: old, at the
  beta.5 pin the discovery evidence judged scripts under the per-input
  budget alone; new, under both figures of the doors' policy, so an overlay
  output whose unproven transaction's inputs together pass 2^31 units is
  dropped (`its BEEF refused`) as the doors refuse such a spend. Test:
  `an_output_past_the_transaction_work_budget_is_dropped`. Behaviour a host sees:
  with no chain tracker (`Services` built with no `chaintracks_url`, the
  CLI's `CHAINTRACKS_URL=off`) the doors ask no overlay and answer no
  overlay certificate, an empty answer where they answered before, never a
  hold, as `queryOverlay` answers `[]` (`identityUtils.ts:399-400`); the
  identity door still answers the stored certificates. An output with a
  bad or absent proof is dropped where it was decoded. An answer of more
  than 512 outputs, a BEEF over 1 MiB, 16 MiB of answer, 256 entries in a
  BEEF, or an unconfirmed graph over 4096 inputs or 256 KiB of scripts
  (`defaultTransactionEvidenceLimits`) answers no overlay certificate, where
  the reference rejects the lookup.

- Pin `bsv-rs =0.9.0-beta.5` (the tag at `3bad238c`) in `Cargo.toml` and
  `fuzz/Cargo.toml`, retaining `full` and `http`; the build moves no
  compile surface. Host lines for bsv-wallet-cli#376 (the beta.5 pin intake):
  - The live script word is bsv-rs's public
    `ChainParams::word_for_input(Word::Standard, spend, source)` (bsv-rs
    #520); the port's `refusal_cause` and its mirrored cause order are
    retired. No cause and no text moves.
  - The doors' work policy is bsv-rs's `WorkBudget` (bsv-rs #519, #527):
    `WorkBudget::new().with_per_input(Some(2147483648)).with_per_transaction(Some(2147483648))`,
    the keeper's figures of 2026-10-30 unchanged; the signer reads the
    per-input bound alone. The transaction total is charged by bsv-rs's rule
    (each input under its own bound, its work then added) and answers
    bsv-rs's cause: `spend refused at offset N, input I of <txid>: input I
    not judged: exceeded work budget 2147483648 units after W units of
    work.` (`WorkBudgetExceeded`, the total as its budget, `W` at or below
    it) becomes `... input I not judged: exceeded transaction work budget
    2147483648 units after T units of work.`
    (`TransactionWorkBudgetExceeded { input, limit, total }`, `T` the total
    with the crossing input's whole charge, above the bound). The per-input
    refusal is unchanged. A host matching `WorkBudgetExceeded` for the total
    matches the new variant (`NotJudgedCause` is non-exhaustive).
  - `PublicKey::from_hex` reads the reference's lenient key forms (bsv-rs
    #498). The toolbox keeps the reference's strict reads where it parses
    outside text: the issued certificate's keys and the response's identity
    key header (under Fixed below); the overlay record's subject and
    certifier stay refused at the record's compressed-key check, the same
    drop the reference makes at `verify()`; `validate_certificate_hex_arg`
    refuses an odd-length key ahead of bsv-rs as before. A `05` tag is
    refused at every one of these (bsv-rs #550).
  - R56 (bsv-rs #491): an `unsigned` action's input may omit
    `unlockingScript` under `includeInputUnlockingScripts`, every other
    status strict; the toolbox's `listActions` omits it as the reference
    wallet does (`listActionsIdb.ts:77-91`), unchanged. bsv-rs's HTTP client
    over the toolbox now hands that answer on, where at beta.4 it refused it
    (`Invalid listActions result actions[0].inputs[0].unlockingScript:
    expected the explicitly requested unlocking script`); CLI #371's line
    moves with it.

### Fixed

- bsv-rs #498 at the beta.5 pin: the issued certificate's subject and
  certifier are read as the reference's `toBinary` reads them (`02` or `03`
  and 64 hex digits, a compressed point; `Certificate.ts:240-254`), so
  `Wallet::reverify_stored_certificates` counts a certificate whose key text
  is an odd-length or hybrid form as failed, as the reference's
  `Certificate.verify` answers false; with `from_hex` alone at beta.5 it
  verified. The same pattern refuses an uncompressed `04` text, which
  `from_hex` read at beta.4 as at beta.5: the reference's verdict, not the
  pin's. Host line for bsv-wallet-cli#376: old, a stored certificate whose
  subject or certifier text is `04` and 128 hex digits verified; new, the
  reverify counts it in `failed` and logs `stored certificate does not
  verify under the derived key`, as the reference's `toBinary`
  (`Certificate.ts:241-251`) throws and `verify` answers false (:425-441).
  Test: `an_uncompressed_key_text_does_not_verify_as_the_reference_refuses_it`.
  At the issuance door the texts equal the request's validated keys before
  the decode, so no door answer moves.
- bsv-rs #498 at the beta.5 pin: the compressed-key validators
  (`validate_public_key_arg` for proveCertificate's and the certificate
  gates' keys, the internalize sender, the overlay record's keys) refuse an
  x at or above p as `isValidCompressedPublicKey` does
  (`Secp256k1Validation.ts:15-22`), through one strict read
  (`internalize_args::compressed_key`). With `from_hex` alone at beta.5,
  `02ffff...ff` passed the gate and proveCertificate answered `Certificate
  not found with the provided arguments` where it answers `Validation error:
  The certificate.certifier parameter must be a valid compressed secp256k1
  public key` (and `certificate.subject`, `verifier`), as at beta.4.
- bsv-rs #498 at the beta.5 pin: `ResponseAuthHeaders::get_identity_key`
  reads the identity-key header strictly (hex, then `from_bytes`), refusing
  an odd-length or hybrid key as the reference's `assertAuthIdentityKey`
  does; with `from_hex` alone at beta.5 it read them.
- #509, bsv-wallet-cli#376 and bsv-wallet-cli#372: the create pre-check of
  the caller's unproven `inputBEEF` transactions and `internalizeAction`
  with no header source hold with a text naming the proofs' want of headers
  (the keeper's T2 reading of 2026-10-31: a BEEF the wallet did not sign is
  admitted on its proofs checked against headers). Old, with no tracker and
  services built with no `chaintracks_url`: `Service error: ChainTracker
  verification failed: Service error: ChainTracker not configured in
  Services (no chaintracks_url)`; with no tracker and no services:
  `Service error: ChainTracker verification failed: no header service
  configured`. New, both: `Service error: ChainTracker verification failed:
  the merkle proofs of a BEEF the wallet did not sign need headers, and no
  header service is configured (no chain tracker, no chaintracks_url)`. The
  class is unchanged (`ServiceError`, a retryable hold). Any other
  `get_chain_tracker` error keeps its text; a tracker with no mining tip or
  a faulting tip read still judges at the latest era (#464). Host note: the
  offline setting (`CHAINTRACKS_URL=off`) covers the wallet's own spends of
  its proven coins (#506) and never an incoming or caller-supplied BEEF
  with proofs, which needs headers.
- #511, bsv-wallet-cli#376 and bsv-wallet-cli#372: with no tracker on the
  caller, a caller `inputBEEF`'s merkle roots were not checked at all and
  `createAction` admitted the BEEF on them (the CLI's
  `CHAINTRACKS_URL=off` reached this, and so did a host with a storage
  tracker or a services header service but no caller tracker;
  `createAction.ts:909` never skips the check). Old: admitted, no text.
  New: the caller's roots are verified against the caller's tracker, else
  the storage's, else the services' header service, as the create
  pre-check reads its tracker, before anything is picked or written; a
  root that tracker refuses is refused with `inputBEEF: invalid merkle
  root <root> at height <height>`. No host with a header service anywhere
  is refused for want of one; only a host with none (no tracker on the
  caller or the storage, and services built with no `chaintracks_url`, or
  no services) is refused, with the #509 text above. The store's own
  proofs, checked when they were stored, are not asked again, so the
  wallet's own spends of its proven coins under the offline setting are
  unchanged; with a caller tracker, unchanged.
- #506, bsv-wallet-cli#372: the create door's own-word tip read with
  services but no header service. 0.14.0-beta.4 held there, a defect
  against `own_word_tip`'s own doc. Old: with services built with no
  `chaintracks_url` (the CLI's `CHAINTRACKS_URL=off`) and no tracker, every
  signed `createAction` and `signAction` was refused with `Service error:
  ChainTracker verification failed: Service error: ChainTracker not
  configured in Services (no chaintracks_url)`. New: the wallet's own signed
  transaction is judged at the latest era, as a spend under a tracker with
  no mining tip or a faulting tip read is (#464, rule 22). Host note for
  bsv-wallet-cli#376 (the beta.5 pin intake; #347 closed 2026-10-31) and
  bsv-wallet-cli#372: a host's offline setting reaches allocation again; with no
  header service the word is the latest era's, so a pre-Chronicle coin's
  spend is judged post-Chronicle, as #464 says. No error text moves: the
  door matches `Services::get_chain_tracker`'s existing not-configured
  answer; any other `get_chain_tracker` error still holds with the text
  above's `ChainTracker verification failed:` prefix.
- #495, #494: the discovery doors decode, verify and decrypt each overlay
  entry as the reference's `decodeIdentityOutput` does (ts-stack@edf6e03
  `identityUtils.ts:493-557`, `VerifiableCertificate.ts:150-219`).
  `HttpLookupResolver` drops an identity token that is not the reference's
  shape (two PushDrop fields in their bounds, five chunks, minimal pushes,
  `OP_2DROP`), whose locking key is not the one derived for the record's
  subject under `[1, 'identity']` key `1`, or whose field signature is not
  the subject's; a token with no field, which panicked the parser, is
  dropped. The door then verifies every resolver entry's certificate
  signature and decrypts its fields with the keyring for `anyone`; an entry
  that fails either is dropped, and `decryptedFields` in the answer is the
  decryption's. What a host sees: attribute discovery against a real
  overlay now finds what the reference finds, where it found nothing (the
  door matched a `decrypted_fields` no overlay entry fills); identity
  discovery may answer fewer overlay certificates (a forged signature, a
  keyring that does not open). No public shape moves: `OverlayCertificate`
  keeps its nine public fields, and its `decrypted_fields` is now filled by
  the door alone. Host behaviour change for CLI #347: a host's own
  `OverlayLookupResolver` or overlay mock answers the reference's record,
  its fields encrypted by the certifier and its keyring revealed to
  `anyone` (bsv-rs's `MasterCertificate::create_keyring_for_verifier` with
  the anyone key as verifier, as `publicly_reveal_attributes` builds it);
  plaintext in `decrypted_fields` is replaced by the decryption, and an
  entry whose keyring does not open is dropped. Still open
  (`docs/ARCHITECTURE.md` D29): the overlay output's chain evidence is not
  verified, and a host resolver's records meet no locking-key or
  field-signature check.

## [0.14.0-beta.4] - 2026-10-30

### Added

- #450: add the synchronous `SpendVerifier` trait, `SpendRequest` and
  `SpendVerificationContext`, plus optional `script_verifier` fields on
  `WalletOptions` and `StorageSqlxOptions`, both defaulting to `None`.
  The storage option supplies the live internalize check, the createAction
  caller-inputBEEF pre-check, and own transaction script checks at createAction
  signing and signAction. Unselected inputs and absent verifiers keep the
  bsv-rs interpreter.
  CLI #347 host line for each complete options literal: `script_verifier: None,`
  (or use `..Default::default()`). A host backend plugs in through
  `script_verifier: Some(verifier),` with `verifier: Arc<dyn SpendVerifier>`.
  A false verdict is `Error::SpendRefused` with reason
  `host script verifier refused the spend`; at `WalletInterface` it is
  `WalletRefusalClass::InvalidParameter` with the same Display text.
  The wallet option has no in-process reader because the port's signer check
  runs in storage, where the reference's runs in the wallet; the host configures
  the storage option explicitly.

- #388: `WalletOptions.settings_manager: Option<Arc<WalletSettingsManager>>`
  supplies host trust settings for discovery. CLI #347 host line:
  `settings_manager: Some(Arc::new(WalletSettingsManager::new(Some(WalletSettingsManagerConfig { default_settings }))?))`.
  A literal listing every option gains this field; `None` uses chain defaults.

### Changed

- #488: Pin both workspaces to `bsv-rs =0.9.0-beta.4` (the tag at
  `56d12075`), retaining `full` and `http`. Host migration notes for the
  CLI's beta.4 pin (CLI #347):
  - `ChainTip.genesis_height` is deprecated (bsv-rs #451): a literal naming it
    fails `-D warnings`; the toolbox fills it from `ChainParams` in one scoped
    helper, and its verifiers read `ChainParams` alone.
  - Peer session nonces (bsv-rs #445): a 32-byte `initialNonce`/`yourNonce`
    accepted becomes `<type>.<field> must encode exactly 48 bytes.`; the
    toolbox sends 48. A certificateRequest answer with no nonce:
    `requestedCertificates must be an object.` becomes
    `certificateRequest.nonce must be canonical base64.`; a general message
    with no nonce: `Unable to verify nonce for general message from: <key>`
    becomes `general.nonce must be canonical base64.` (inside the client's
    `Network error: Failed to send request: authentication error: ` envelope).
  - The live script word (#440) is bsv-rs's `input_script_flags` from the
    store's `chain` (`main`, `test`, `regtest`): testnet and regtest judge at
    their own Genesis and Chronicle heights (1,344,302 / 1,713,168; 10,000 /
    15,000) where they read mainnet's, and a proven coin's UTXO bits follow
    its own proof height where they followed the spend's. The port's
    `input_eras`, `input_word` composition and `era_without_tip` are retired.
  - Not judged (bsv-rs #452), at internalize and the create pre-check:
    `spend refused at offset N, input 0 of <txid>: The mainnet coin height is
    before Genesis.` becomes `spend refused at offset N, input 0 of <txid>:
    input 0 not judged: coin height 620537 is before Genesis height 620538.`
    (`Error::SpendRefused` with `SpendRefusal::NotJudged { input, cause:
    PreGenesisCoin { height, genesis_height } }`, class `InvalidParameter`);
    a tip before Genesis, `The tracker tip height is before the supported
    Genesis era.` (or the mainnet coin text), becomes `input 0 not judged:
    spend height H is before Genesis height G.`; a proof height past u32,
    `The coin height has no supported script era.`, becomes `input 0 not
    judged: coin height H exceeds the supported maximum height 4294967295.`
    Hosts match `SpendRefusal::NotJudged` and `NotJudgedCause` (non-exhaustive:
    a wildcard arm), never the text.
  - At signing, a coin before Genesis is still skipped (#461, now matched on
    `PreGenesisCoin`); a tip before Genesis or an overflowing height, skipped
    before, is refused as at the doors.
  - The work budget (bsv-rs #472, the keeper's word on #487): every judged
    input runs under `work_limit: Some(2147483648)` (2^31 units) at the doors
    and the signer, and the doors bound each transaction's total at the same
    2^31. Past either, a door answers `spend refused at offset N, input I of
    <txid>: input I not judged: exceeded work budget B units after W units of
    work.` (`SpendRefusal::NotJudged` with `WorkBudgetExceeded { input,
    budget, work_done }`, `budget` the total when the total stops it); the
    signer skips the input, as a pre-Genesis coin. Before, no bound, and an
    exhausted `set_work_limit` was `SpendRefusal::Resource`. No input of the
    test corpus spends more than 661 units.
  - Internalize's preliminary stream pass (the review of #493, the keeper's
    word of 2026-10-30: structure-only, rule 22) is bsv-rs's structure pass,
    the bytes, the graph, the roots and the proofs, and runs no script; the
    word pass judges every input once, under `ChainParams` and both budgets.
    Before, it was bsv-rs's default-mode two-pass verdict, which judged the
    scripts a second time without `ChainParams` or the transaction total.
    For a BEEF with one fault no refusal moves (the word pass keeps the
    same non-script checks with the same refusals); a BEEF with a structural
    fault behind an earlier spend refusal now answers the structural fault
    (`Invalid BEEF at byte N: <kind>`), where it answered the spend refusal.
  - Typed faults (bsv-rs #439): every fault at the `WalletInterface`
    boundary that was `bsv_rs::Error::WalletError(message)` is
    `bsv_rs::Error::WalletFault(WalletFault { family, message })`, family
    `Transport` (`NetworkError`, `HttpError`), `Service`, `Storage` or
    `Internal` (the wallet's own build, parse and signing failures, and its
    28 direct sites), the message unchanged; Display and wire frame equal the
    former `WalletError`'s (`wallet error: <message>`, code 1). A host match
    on `WalletError` for these moves to `WalletFault` (non-exhaustive family).
  - Abort acceptance (bsv-rs #439, the owner's 20.4 (a)): `abortAction`
    refused because acceptance is stored is `Error::SdkError(bsv_rs::Error::
    AbortAccepted(Box<AbortAcceptance>))` with `reference`, `class`,
    `message`, and `txid`, `status`, `accepting_word` when known: the
    unproven-status guard `InvalidParameter` (was `WalletRefusal` of that
    class), the shared stored-acceptance guard `InvalidOperation` (was
    `Error::InvalidTransactionStatus` at the storage level and
    `WalletRefusal { InvalidOperation }` at the boundary). Texts unchanged,
    for example `Invalid transaction status: cannot abort action: transaction
    <txid> has a recorded acceptance (<word>); only a transaction never
    accepted can be retired`; wire codes unchanged (6, and 1 `Wallet
    operation failed`). Retirement refusals are unchanged.
  - A certificateResponse a server volunteers to the authenticated
    `StorageClient` (its Peer has no certificate policy) is refused as the
    reference refuses it (bsv-rs #445): `Network error: Failed to send
    request: authentication error: Handshake timeout` (the certificate
    validated, the handshake waited out) becomes `Network error: Failed to
    send request: authentication error: Certificates do not match a locally
    requested set for this session.` Nothing live volunteers one.
  - HMAC (bsv-rs #379): `createHmac` issues the amended BRC-56 tag, keyed by
    the ECDH X coordinate without its leading zero octets; for a key with
    leading zeros (about 1 in 256) the tag differs from beta.3's 32-byte-key
    tag. `verifyHmac` accepts both forms; at beta.3 it refused the
    minimal-length tag of such a key with `HMAC is not valid: the tag was made
    under a minimal-length key (the sender drops the N leading zero byte(s) of
    the 32-byte X coordinate; BRC-56)` (`HmacMinimalLengthKey`), now `valid:
    true`. The toolbox names neither `HmacKeyEncoding` nor `HmacVerifyPolicy`;
    a host matching `HmacMinimalLengthKey` moves to `HmacLegacyKey`, emitted
    only under `HmacVerifyPolicy::MinimalLengthOnly`.
  - `ScriptFlags::check` reasons (bsv-rs #434, #453): no toolbox text quotes
    one, and no door reaches the refusal: every word the doors and the signer
    set carries `SIGHASH_FORKID`, `GENESIS` and `UTXO_AFTER_GENESIS`.
  - The key-value store (bsv-rs #441 and its follow-ups, the beta.4 entries
    #340 to #344, #454, #470, #477 to #479, #483, #489): not a toolbox surface; the toolbox writes and reads no
    local or global key-value tokens.
  - The wallet's answers against bsv-rs's result rows (#487, #495), as a JSON
    or wire client of the wallet (the CLI's daemon among them) now reads them,
    each an uncoded `WalletError` `Invalid <call> result <field>: expected
    <expected>` that beta.3's clients accepted: the discovery answers pass
    R74, R76, R79 (the certifier name at 1-100 bytes, the settings' bound;
    the description, which the door cuts to 50 bytes and replaces below 5,
    so any setting passes; an icon URL of 1-500 bytes, the settings' bound),
    R80, R81 and R82; `proveCertificate`'s keyring is exactly the requested
    fields (R86); `createSignature` takes the `data` form. A malformed
    overlay entry is dropped from both discovery answers, as the reference
    drops it (ts-stack@edf6e03 `identityUtils.ts:87-129,493-552`,
    `VerifiableCertificate.ts:41-52`): no revocation outpoint or no
    signature, fields or keyring outside 1 to 100 entries, a keyring name
    with no field, a keyring value that is not canonical base64 of 1 to 2048
    bytes, or (at the overlay parser) properties other than the reference's
    eight. A present but malformed value is dropped as the reference's
    `Certificate.verify()` drops it before it verifies
    (`Certificate.ts:30-43,73-81,117-126,233-321,425-441`): a `type` or
    `serialNumber` not canonical base64 of 32 bytes, a subject or certifier
    not a compressed key, a revocation outpoint not `<64 hex>[.<index>]`, a
    field name empty, over 50 bytes or `__proto__`, `constructor` or
    `prototype`, a field value over 1 MiB, or a signature empty or not
    canonical DER of at most 72 bytes; the canonical DER rule is the
    reference client's, stricter than the reference's decode
    (`docs/ARCHITECTURE.md` D28). Before the re-read of #493 (`606e0618`):
    an entry with any such value reached the answer and the client refused
    the whole answer. Now: the entry is dropped and the rest are answered.
    Before the review of #493 such an entry reached the answer with
    `""` filled in and the client refused the whole answer (`Invalid <call>
    result certificates[i]: expected a canonical signed wallet certificate`,
    or `Invalid <call> result certificates[i].publiclyRevealedKeyring.<name>:
    expected 1+ UTF-8 bytes`). Host behaviour change for CLI #347: discovery
    may answer fewer certificates, `totalCertificates` counting the kept
    ones alone. The door still verifies no overlay signature and decrypts
    no field, where the reference does both. CLI #371, unchanged: under
    `includeInputUnlockingScripts` an unsigned action's input carries no
    `unlockingScript` (the faithful port of `listActionsIdb.ts:77,91`), and
    the client refuses it with `Invalid listActions result
    actions[i].inputs[j].unlockingScript: expected the explicitly requested
    unlocking script`.
  - Re-read with no toolbox change: the wire originator, header and frame
    words (bsv-rs #338, #458, #471, #473, #496; the toolbox's in-process
    originator refusal keeps its `Validation error: ` prefix before the
    transceiver's words).
  - The chaintracks verifier tip answers for `Chain::Regtest` (CSV 576) where
    it held with `REGTEST_TIP_HELD` (#439); the constant is removed.

- #388 (api-break on beta): both `OverlayLookupResolver` methods add
  `certifiers: &[String]`. A host implementing the trait adds the parameter;
  the CLI implements none today. HTTP queries include the sorted trusted keys.
- #388 (api-break on beta): `WalletSettingsManager::new(Option<Config>)`
  returns `Result<Self>`, `get()` returns `Result<WalletSettings>`, and
  `set(WalletSettings)` returns `Result<()>`. Hosts propagate or handle these
  results; the CLI calls none today. Defaults, writes and JSON loads validate
  the reference's trust bounds and refusal texts.
- #388: default descriptions now use the TypeScript texts: `Registry of
  protocols, baskets, certificate types` and `Certifies social media handles,
  phones and emails`.
- #388, CLI #347 behaviour: discovery answers the certificates of trusted
  certifiers with their `certifierInfo`, drops a stranger's, counts each
  certifier once per subject toward the current threshold, and pages after
  merging. Manager changes apply on the next call; absent settings use Main
  defaults or Test defaults for Test and Regtest. CLI #331 can close when its
  typed trust config supplies the manager; an isolated attributes fixture
  still needs an overlay fixture because only identity discovery has a local leg.

- #435: `StorageSqlxOptions` gains `chain: Chain`, defaulting to `Chain::Main`, to configure a fresh store. API break on beta; host change for CLI #347: a `StorageSqlxOptions` literal gains `chain: Chain::Main` or `..Default::default()`.
- #440: settings store `main` and `test`, matching the reference's bytes in a store synced across implementations. Local reads map legacy `mainnet` and `testnet`; the next `migrate()` rewrites them. Hosts reading the row directly see the new words after migration.
- #439: `Chain::Regtest` serializes and stores `regtest`, the port's extension. API break for exhaustive matches; Regtest uses the Test arm until its era constants follow at the bsv-rs #440 re-pin, except the chaintracks verifier tip, which holds for Regtest with a service fault naming the gap (a host reading `mining_tip` meets `Chaintracks verifier tip: regtest activation heights are not known to this client until bsv-rs #440's chain parameters; the tip is held` where base met a decoding fault; the doors treat the fault as a missing tip and judge at the latest era, as #464 made them, so no verdict moves) rather than judge under testnet's heights.

### Fixed

- #481: a `test` or `regtest` store's proof-attempt limit is 100 where it
  was 10, the reference's testnet limit (`Monitor.ts:125-126` at ts-stack
  edf6e03); a `main` store keeps 144. Host behaviour for CLI #347: on testnet
  the past-the-count hold check and its `proof_backstop_past_count` or
  `proof_backstop_held` log line start after 100 attempts, not 10; the count
  still writes no word (no `failed` status), as since 0.7.4.

- #474: a host's attribute discovery no longer returns certificates the
  overlay matched on other grounds. `discoverByAttributes` re-runs the
  reference's search on each certificate's decrypted fields before the trust
  transform and the paging, as `Wallet.ts:1078` applies
  `filterCertificatesByAttributes` (`identityUtils.ts:140-293` at ts-stack
  edf6e03, ported in `src/wallet/discovery_search.rs`): `any` as the
  overlay's all-fields text search, `userName` exactly, other named fields
  as in-order literals on one line. An empty query answers nothing. Host
  response change for CLI #347: `discoverByAttributes` may answer fewer
  certificates and a smaller `totalCertificates`; the shapes are
  unchanged. Two normal dependencies carry the rule's Unicode text:
  `regex` with exactly `std`, `unicode-bool`, `unicode-perl` and
  `unicode-gencat` (the five boolean classes the reference's tokenizer is
  defined on, `Dash`, `Pattern_Syntax`, `Quotation_Mark`,
  `Terminal_Punctuation` and `White_Space`, and the `Mn` category its fold
  removes), and `unicode-normalization` 0.1 (the NFD the fold runs on both
  sides; already in the graph through bsv-rs, so no new crate name).

- #467: the `createAction` `signAndProcess` answer omits `tx` when
  `returnTXIDOnly` is true, as the reference's signer does. Host response
  change for CLI #347: a host reading `tx` under `returnTXIDOnly` now reads
  none, including with `noSend` or `acceptDelayedBroadcast`; `txid`,
  `noSendChange` and `sendWithResults` are retained. The response with the
  option false or absent is unchanged; the field was already optional.

- #466: `createAction` with `returnTXIDOnly` and an immediate broadcast
  posts the signed transaction with the stored input BEEF, including full
  source transactions named in `knownTxids`. Host TEXT-DIFF for CLI #347:
  `No BEEF available for broadcast of txid <txid>. Transaction aborted and inputs released.`
  (`WalletError`) is gone on this path; the transaction is posted and the
  call succeeds. The wallet reads the committed proof request through the
  existing storage reader because the door's response BEEF is absent.

- #464: a tracker with no mining tip, or a tip read that faults, no longer
  holds the node's word: bsv-rs's constants name no activation height
  still ahead (Chronicle passed at 943,816), so the spend's
  transaction-level word is the latest era they know, post-Chronicle, the
  coin's bits still from its proof height and an unproven coin at the same
  latest era, as the reference reads no tip at `verifyUnlockScripts`
  (`{ consensus: true, utxoHeight }`, `verifyUnlockScripts.ts:331` at
  ts-stack edf6e03). This holds at the signer and the doors alike:
  `createAction`'s signing, `signAction`, `internalizeAction`'s live
  verifier and `createAction`'s pre-check on a caller's `inputBEEF`. A tip
  that is present still gives tip+1, and the hold returns only if the
  constants ever carry an activation height not yet reached. Host
  TEXT-DIFF for CLI #347's replay: at each of the four places the hold
  `Service error: ChainTracker verification failed: the header service supplied no mining tip`
  (`WalletError`), and for a tip read that faults
  `Service error: ChainTracker verification failed: <the tracker's error>`
  or the tracker's transport fault, is gone; a host meets the verdict
  instead: acceptance, or `spend refused at offset N, input I of <txid>: <why>`
  with bsv-rs's texts (for example `The signature must use SIGHASH_FORKID.`),
  class `InvalidParameter`. At the two doors a transaction whose mining
  rule needs the tip (a non-final lock time, a coinbase spend) holds with
  `Service error: ChainTracker verification failed: the supplied mining context could not answer Finality`
  or `... could not answer CoinbaseMaturity`, as bsv-rs's verifier reads no
  tip, and `internalizeAction` still holds when the tracker's root reads
  fault.

- #463: `createAction` with `returnTXIDOnly` assembles and stores the
  action's input BEEF as under every other option (the untrimmed assembly,
  `knownTxids` trimming nothing stored) and drops the response's BEEF
  alone, as the reference stores `storageBeef` whatever the caller asks
  back (`storage/methods/createAction.ts:725` at ts-stack edf6e03; under
  the option without the store's retrieval, :1938) and returns none under
  the option (`trimInputBeef`, :1725-1726). So a
  `returnTXIDOnly` create with inputs that signs (`signAndProcess` with
  `noSend` or `acceptDelayedBroadcast`, or a later `signAction`) is
  processed and signed, judged on the stored sources as under the other
  options (#450). Host TEXT-DIFF for CLI #347's replay: that call answered
  `Process action failed: Validation error: transaction with reference (<reference>) has no inputBEEF. This suggests the transaction may have already been processed. Try with (is_new_tx = false). Transaction aborted and UTXOs released.`
  (`WalletError`, from `process_action.rs`), and that refusal is gone on
  this path; before #466 an immediate broadcast built from the response's
  BEEF and answered
  `No BEEF available for broadcast of txid <txid>. Transaction aborted and inputs released.`
  (`WalletError`) in its place. Host BEHAVIOUR change: under
  `returnTXIDOnly` the change coins meet the assembly's rule as under the
  other options, so a coin whose stored chain reaches no proof is picked
  around, where it was spent (the port's funding rule under the option,
  ARCHITECTURE D19: the reference skips BEEF retrieval there, :1938, and
  filters no gap); and the assembly's refusals answer every
  such call with inputs, where under the option they answered only when
  the caller's BEEF brought an unproven transaction the store does not
  hold (#454). Host stored-data change: the
  action's `input_beef` (and its request's after processAction) holds the
  assembled BEEF where it was empty. The response is unchanged.

- #450: the wallet's own newly signed transaction is judged under the
  node's word at its signing, as the reference's signer judges it
  (`signer/methods/createAction.ts:120`, before `processAction` at :138;
  `signAction.ts:90`, after it at :76; ts-stack edf6e03): each input whose
  source bytes are in the action's untrimmed input BEEF (stored under
  `returnTXIDOnly` too since #463) or the store, under #422's
  two words, so a source the caller supplied and named in `knownTxids` is
  judged; the action's stored input BEEF is now the untrimmed assembly, as
  the reference stores `storageBeef`, and `knownTxids` trims the returned
  copy alone; an input without them is skipped
  (`verifyUnlockScripts.ts:316-321`), and so is an input the interim era
  policy places in no era (a mainnet coin mined before Genesis, a tip or
  network it does not read), left to the node as before. Host TEXT-DIFF for
  CLI #347's replay: a signing fault in the wallet's own transaction (a
  caller unlocking script without `SIGHASH_FORKID`, an unclean stack, a
  non-minimal push, a script that fails) is now refused before the post
  with `spend refused at offset N, input I of <txid>: <why>`, N the input's
  offset within the signed transaction, bsv-rs's texts (for example
  `The signature must use SIGHASH_FORKID.`,
  `The clean stack rule requires exactly one item to be on the stack after script execution, found 2.`,
  `Unlocking scripts can only contain push operations, and no other opcodes.`),
  class `InvalidParameter`, where the call succeeded and the broadcaster's
  answer carried the refusal. At `createAction` nothing is written or
  posted. At `signAction` nothing is written or posted and the action is
  not aborted: it stays `unsigned`, its inputs reserved and its pending
  transaction cached (the reference posts, then refuses;
  `docs/ARCHITECTURE.md` D18). Signing now reads the header tip: a tracker
  with no mining tip or a tracker fault holds `createAction` with
  `signAndProcess` and `signAction` with
  `Service error: ChainTracker verification failed: ...` (`WalletError`) or
  the tracker's transport fault, nothing written and the action kept (#464
  lifts this hold: the word then takes the latest era); a store with no
  tracker and no services reads no tip and judges nothing.
  The judgment is the node's mempool word, where the reference's is the
  consensus word: an unclean stack or a non-minimal push is refused at
  signing.
  Host stored-data and posting change: the stored input BEEF is the untrimmed
  assembly, as the reference stores `storageBeef` (`createAction.ts:725`) and
  trims only the response (`:1725`), so a stored or delayed post (`sendWith`,
  `acceptDelayedBroadcast`, a later `signAction`) now carries the full source
  bytes of transactions named in `knownTxids`, where it rebuilt them from the
  store; outside `returnTXIDOnly`, an immediate post stays trimmed as before.
- #453: `internalizeAction` derives a wallet payment's BRC-29 counterparty
  from the validated sender, as the reference's signer derives from `vargs`
  (`signer/methods/internalizeAction.ts:86` at ts-stack edf6e03, after
  validatePublicKey's trim and lowercase at `validationHelpers.ts:920,
  185-191, 524, 533`). Host BEHAVIOUR change for the CLI replay (CLI #347):
  a `senderIdentityKey` with surrounding whitespace on a P2PKH output is
  accepted with the unpadded sender's derivation, where it was refused with
  `Invalid sender_identity_key: invalid hex string: Invalid character ' ' at position 0`
  (class `InvalidParameter`); that text is gone. Host stored-data change: the
  sqlx door stores the sender trimmed and lowercased, on insert and on a
  basket conversion, the value the reference's storage writes
  (`storage/methods/internalizeAction.ts:778,804`), where it stored the
  sender as supplied.
- #426, #454: `createAction` judges the unproven transactions the caller's
  `inputBEEF` brings that the store does not hold under the node's word, as
  `internalizeAction` judges received bytes since #422, in the create
  door's pre-check after the BEEF's structure and roots and before anything
  is written, whatever the caller asks back: with `returnTXIDOnly` the
  pre-check assembles the inputs for the judgment alone when such a
  transaction is there, so a host can then also meet the BEEF-returning
  call's `inputBEEF:` structure refusal for them. Under the one-door rule
  every unproven transaction in a chain is judged at one door (received bytes at internalize, the wallet's own at
  their signing under #450, each by the node at broadcast), so neither
  posting route judges anything the store already holds: a caller
  transaction the store holds (internalized earlier, or the wallet's own) is
  not judged again at `createAction`, and `processAction` judges no script,
  since every transaction a post carries is the store's (the posted
  transactions and their stored ancestry alike). Host TEXT-DIFF for CLI
  #347's replay: at `createAction` a host can now meet
  `spend refused at offset N, input I of <txid>: <why>` with bsv-rs's
  script texts (for example `The signature must use SIGHASH_FORKID.`,
  `The signature must not use SIGHASH_CHRONICLE before Chronicle.`,
  `The mainnet coin height is before Genesis.`) and its other spend
  refusals, class `InvalidParameter`, and a tracker with no mining tip
  holds with
  `Service error: ChainTracker verification failed: the header service supplied no mining tip`
  (`WalletError`) only when a caller transaction the store does not hold is
  there to judge (#464 lifts this hold). At `processAction` a host meets no script refusal and no
  mining-tip hold: its answers are those before #426.

- #422: The live `internalizeAction` door judges each input of every
  unproven raw transaction, including parents, under the node's word: the
  transaction-level bits of `ScriptFlags::standard` for the spend's era with
  the `UTXO_AFTER_GENESIS` and `UTXO_AFTER_CHRONICLE` bits of the coin's era.
  A fork-ID-less original-digest signature now refuses with
  `The signature must use SIGHASH_FORKID.`. A valid version-1 `0x61` signature
  spent after Chronicle now passes instead of refusing with
  `The signature format is invalid.`, on a pre-Chronicle coin too; a spend
  before Chronicle refuses it with
  `The signature must not use SIGHASH_CHRONICLE before Chronicle.`. A coin
  proven before Chronicle keeps `OP_2MUL` disabled and `OP_SUBSTR` as
  `OP_NOP4` (`OP_NOP4 is discouraged by verification flags.`).
  Nonminimal numbers now say
  `Invalid script number: script execution error: Non-minimally encoded script number`
  instead of `non-minimally encoded script number`.
  On mainnet every spender takes the era of the block after the tracker tip,
  the block it would be mined in; a mined parent's coin takes its proven BUMP
  height's era for the UTXO bits and an unproven parent's coin that same next
  block's, against bsv-rs's activation constants.
  Pre-Genesis mainnet refuses with `The mainnet coin height is before Genesis.`.
  Testnet and regtest use the spend's era for the coin until bsv-rs #440
  supplies their activation heights. The interim second evaluation preserves
  the stream verifier's structural, proof and non-script refusals; #440's
  per-input hook will replace it.

- #436: `StorageClient` rebuilds the server's refusal class from the JSON-RPC
  error as the reference's client does (`WalletErrorFromJson`). Host class
  change for the CLI replay (CLI #347): a host behind the remote client now
  reads `WalletRefusal` with the class the local door answers (`BadRequest`,
  `InvalidParameter`, `InvalidOperation`, `InsufficientFunds` and the
  reference's other whitelisted `WERR_*` names) and `WalletReviewActions`
  with its results, where it read `WalletError` with
  `Storage error: RPC error <code>: <message>`. The text of each refusal is
  the server's message unchanged. `WERR_INTERNAL`, a name outside the
  whitelist and a malformed error keep the generic RPC text.
- #416: `Wallet::create_action` runs the create argument checks (description,
  inputs, outputs, labels, options, the BRC-177 grammar and capability
  refusal) after the originator check and ahead of its own work, as the
  reference's `validateCreateActionArgs` runs before storage; the sqlx door
  runs the same checks. No text changes; what moves in order, for the CLI's
  replay (CLI #347): through a wallet over `StorageClient`, a bad argument or
  a `p nosend ` label is refused by the wallet and the remote store sees no
  `createAction` (a well formed expiry label answers `Invalid operation:
  Active storage does not support BRC-177 noSend expiry`, class
  `InvalidOperation`); with a permissions manager, an argument refusal now
  precedes the spending and basket permission checks; a bad description, or
  an earlier input's check, beside an input's empty `unlockingScript` or zero
  `unlockingScriptLength` answers the earlier text where it answered
  `The unlockingScript parameter must be hexadecimal string.` or
  `The unlockingScriptLength parameter must be a positive integer.`; a
  duplicate input outpoint answers `inputs[i]: duplicate outpoint` after every
  input's, output's, label's and option's own check, as the reference's
  duplicate loop runs after them, where it answered ahead of a later input's
  or any output's, label's or option's refusal; a malformed `inputBEEF`
  answers `Invalid BEEF at byte {offset}: {kind}` after the options and ahead
  of the duplicate outpoint, as the reference parses the envelope between
  them, where it answered after the duplicate and only for an action with
  inputs to assemble (a create with no inputs, or `returnTXIDOnly`, now meets
  it too); a direct `StorageSqlx` create caller now meets those two refusals
  too.

- #430: `relinquishCertificate` now refuses an unknown or non-unique certificate
  before changing storage. Host TEXT-DIFF for CLI #344: success with
  `{ relinquished: true }` and storage count `0` becomes `WalletRefusal` with
  class `BadRequest` (`WERR_BAD_REQUEST`) and the exact message
  `Result must exist and be unique.`. One matching row is still soft-deleted;
  the storage result remains a count.

- #392: `createAction` and `internalizeAction` store labels after ECMAScript
  trim and lowercase, and `listActions` normalizes its label filters the same
  way. Host stored-data change for CLI #347: a label supplied as `  Label `
  now reads back as `label`, and a filter of `LABEL` matches it. Existing rows
  keep their stored spelling; an unfiltered listing still returns that spelling,
  while a label filter matches only rows equal to its normalized value.
  The stored `underReceivedRule` label also reads back as `underreceivedrule`;
  the action's opt-in check reads the supplied label after the same
  normalization (#437).
  `listActions` with a label filter that fails validateLabel (empty after the trim, or over 300 UTF-8 bytes) is refused with `Validation error: The label parameter must be at least 1 length.` or `... no more than 300 length.` (class `InvalidParameter`) where it answered zero actions: the reference's `validationHelpers.ts:1691`; a TEXT-DIFF for the CLI's replay (CLI #347).
- #437: `createAction` matches the received-coin opt-in label after
  validateLabel's trim and lowercase, exact on `underreceivedrule`, as every
  label is stored (#392). Host behaviour change for CLI #347: a label of any
  case or with surrounding whitespace (`UNDERRECEIVEDRULE`,
  `underReceivedRule `) now opts a create into the received-coin rule where
  only the exact spelling did; a label that normalizes to another string still
  does not. No refusal text moves.

- #389: A `createAction` double-spend refusal now carries `competingBeef`
  alongside `competingTxs` in its review result (CLI #347). The BEEF contains
  the stored competing transaction and its proof or ancestry, read from
  `proven_txs` and served `proven_tx_reqs` rows as the reference's
  `getProvenOrRawTx`, never `transactions.raw_tx`. Create asks no provider, so
  a competitor the stores lack yields a txid-only BEEF where the reference
  asks services before that fallback; a missing ancestor yields the same on
  both sides, since the reference's `getValidBeefForKnownTxid` throws
  `WERR_INVALID_PARAMETER` at once (`StorageProvider.ts:1239`) and the review
  falls back to txid-only. The result's own zero `txid` remains the D14
  filing (ts-stack #1436).

- #386: `createAction` shares the internalize door's `validateLabel` bound:
  1 to 300 UTF-8 bytes after ECMAScript trim and lowercase. Whitespace-only
  labels, including U+FEFF, now refuse before options and BRC-177 parsing;
  labels padded past 300 raw bytes are accepted when the normalized value fits.
  Host TEXT-DIFF for the CLI replay, with class `InvalidParameter` unchanged:
  `Validation error: label cannot be empty` becomes
  `Validation error: The label parameter must be at least 1 length.`;
  `Validation error: label exceeds maximum length of 300 characters` becomes
  `Validation error: The label parameter must be no more than 300 length.`.
- #435: `StorageSqlx::migrate` keeps an existing settings row's `chain`
  instead of rewriting it to `mainnet`, as the reference writes `chain` once,
  in the migration that inserts the row. A new row is still `mainnet`: no
  storage constructor takes a `Chain` yet, so a testnet or regtest host does
  not yet see its configured chain in settings (the shape is the owner's word).

### CI

- #417: Check the remote-only feature set in the Clippy job; compile RNG state and methods only for their SQL storage and test consumers.
- #429: A host running the crate's tests with `remote` alone now builds and
  passes them: `cargo test --lib --tests --no-default-features --features remote`
  went from a build failure on the lib-test helper `assert_argument_refusal`
  and on `tests/rule_28_cadence_tests.rs` (both reaching items the SQL
  features export) to 974 tests passing. The helper, that assertion,
  `tests/sync_manager_tests.rs` and the three `StorageSqlx` vector modules
  carry the feature gate their consumers have; the default and `full` builds
  run the same tests as before. CI's Test Suite job runs that remote-only
  build and test step last, so a gate a remote-only host needs cannot go
  missing again.

## [0.14.0-beta.3] - 2026-10-28

### Changed

- #419: Pin both workspaces to `bsv-rs =0.9.0-beta.3`, retaining
  `full` and `http`. Host migration notes for the CLI's beta.3 pin (CLI #338):
  - Certificate fields, keyrings and attributes: `HashMap<String, String>` becomes `IndexMap<String, String>` (bsv-rs #385/#394); literals use `IndexMap::from` or `collect()`. The toolbox's `OverlayCertificate` maps and `OverlayLookupResolver::lookup_by_attributes` follow that type.
  - Attribute lookup JSON: sorted keys such as `{"alpha":"a","zeta":"z"}` become supplied insertion order such as `{"zeta":"z","alpha":"a"}`; the request retains the typed map through HTTP serialization (bsv-rs #394).
  - Direct certificate refusal order: sorted byte order becomes supplied insertion order; D12 closes for the recorded bad-name cases. Integer-like-key ordering remains the upstream residual.
  - `WalletClient` methods: `&mut self` becomes `&self`, and the client implements `WalletInterface` under `wallet`; method-path uses can become closures such as `.map(|client| client.get_version())` (bsv-rs #404). No existing toolbox call site used the client.
  - Malformed signature: `invalid signature: DER too short`, `invalid signature: Expected sequence tag 0x30`, and other DER parser words become `The signature parameter must be a canonical DER-encoded ECDSA signature` (bsv-rs #415).
  - Signature over 72 bytes: parser error or crypto miss becomes `The signature parameter must be at most 72 bytes`.
  - Missing signing data/hash, or both supplied: `wallet error: data or hashToDirectlySign must be provided`, or acceptance of both, becomes `The data, hashToDirectlySign parameter must be exactly one value`.
  - Missing verification data/hash, or both supplied: `wallet error: data or hashToDirectlyVerify must be provided`, or acceptance of both, becomes `The data, hashToDirectlyVerify parameter must be exactly one value`.
  - Short protocol name: `protocol validation error: protocol name must be at least 5 characters` becomes `The protocolID[1] parameter must be at least 5 length.`.
  - Long protocol name: `protocol validation error: protocol name must be 400 characters or less` becomes `The protocolID[1] parameter must be no more than 400 length.`.
  - Empty key ID: `protocol validation error: key ID must be at least 1 character` (or `wallet error: keyID is required when identityKey is false` for getPublicKey) becomes `The keyID parameter must be at least 1 length.`.
  - Long key ID: `protocol validation error: key ID must be 800 characters or less` becomes `The keyID parameter must be no more than 800 length.`.
  - Missing privileged reason with privilege enabled: ignored becomes `The privilegedReason parameter must be a value when 'privileged' is true`.
  - Short privileged reason, even without privilege enabled: ignored becomes `The privilegedReason parameter must be at least 5 length.`.
  - Long privileged reason, even without privilege enabled: ignored becomes `The privilegedReason parameter must be no more than 50 length.`.
  - Both linkage calls now retain privilege arguments through ProtoWallet's trait adapter: ignored missing/short/long reasons become the three preceding refusals, with class `InvalidParameter` (bsv-rs #420).
  - Signature/HMAC data above 268435456 bytes: processed becomes `The data parameter must be at most 268435456 bytes` (bsv-rs #415).
  - Plaintext above 268435456 bytes: encrypted becomes `The plaintext parameter must be at most 268435456 bytes` (bsv-rs #420).
  - Ciphertext above 268435456 bytes: `decryption failed` becomes `The ciphertext parameter must be at most 268435456 bytes` (bsv-rs #420).
  - Missing public-key protocol/key: `wallet error: protocolID is required when identityKey is false` / `wallet error: keyID is required when identityKey is false` becomes `The protocolID parameter must be a [securityLevel, protocolName] tuple` / `The keyID parameter must be a string`; supplied arguments on the identity branch are now validated (bsv-rs #420).
  - Uncompressed encoded counterparty: accepted becomes `The counterparty parameter must be no more than 66 length.` (bsv-rs #420).
  - Odd-length encoded counterparty `a`: `invalid hex string: Odd number of digits` becomes `The counterparty parameter must be even length, not 1.` (bsv-rs #420).
  - Nonhex encoded counterparty: `invalid hex string: Invalid character 'z' at position 0` becomes `The counterparty parameter must be hexadecimal string.` (bsv-rs #420).
  - Short encoded counterparty: `invalid public key: Invalid public key encoding: elliptic curve point encoding error` becomes `The counterparty parameter must be at least 66 length.` (bsv-rs #420).
  - Compressed encoded counterparty outside the curve: `invalid public key: Point not on curve` becomes `The counterparty parameter must be a valid compressed secp256k1 public key` (bsv-rs #420).
  - The preceding ProtoWallet argument refusals now carry `WalletRefusalClass::InvalidParameter` and display their message alone; genuine cryptographic misses retain their existing words.
  - Handshake HTTP 404: `Auth endpoint returned 404 Not Found: <body>` becomes `Received HTTP 404 Not Found from <url>/.well-known/auth without valid BSV authentication (response lacked required BSV auth headers) - body preview: <body>` (bsv-rs #410).
  - Malformed handshake body `not auth`: `Failed to parse auth response: expected ident at line 1 column 2 - body: not auth` becomes `Unexpected token 'o', "not auth" is not valid JSON`.
  - Redirect: `Network error while sending authenticated request to <url>: redirect refused: 307 Temporary Redirect` becomes `Network error while sending authenticated request to <url>: fetch failed`.
  - Malformed requested-certificates header `not auth`: silently discarded becomes `Failed to parse x-bsv-auth-requested-certificates returned by <url>: not auth. Unexpected token 'o', "not auth" is not valid JSON`.
  - Requested-certificates header above 262,144 UTF-8 bytes: delivered becomes `Failed to parse x-bsv-auth-requested-certificates returned by <url>: [oversized]. header exceeds its byte limit` (bsv-rs #416).
  - Signature header, including `MAA=`: permissive decoding becomes bounded even-length hex, at most 2,048 characters; refusal is `Failed to parse x-bsv-auth-signature returned by <url>: [invalid]. signature must be bounded even-length hexadecimal`.
  - Response type: `certificateRequest` delivered as `General` becomes `CertificateRequest`; issuance certificate-response policy remains #333.
  - Handshake/application body: unbounded buffering becomes 1,048,576/16,777,216 bytes; overflow is `Authenticated response from <url> exceeds <maximum> bytes`. The two `with_max_*_response_bytes` methods are additive.
  - Response request ID: permissive decode or outgoing-ID substitution becomes optional canonical base64 of exactly 32 bytes; refusals are `Authenticated response request ID must be canonical base64` and `Authenticated response request ID must encode exactly 32 bytes`; absent stays absent.
  - Signed response headers: unbounded becomes 512 names, 1,024 bytes per name, 32,768 per value, and 262,144 total UTF-8 bytes; refusals are `Authenticated response contains an oversized signed header` and `Authenticated response signed headers exceed their limit`.
  - Transport messages retain `authentication error: ` and the toolbox's `Network error: Failed to send request: ` envelope. Requested-certificates whitespace/escape preimages remain the keeper's stated divergence: raw received text here, stringified object in the reference; bsv-rs #426 is outside this pin.
  - Default script opcodes `OP_SUBSTR`, `OP_LEFT`, `OP_RIGHT`, `OP_LSHIFTNUM` and `OP_RSHIFTNUM`: treated as NOPs before Chronicle becomes execution at every transaction version (bsv-rs #397).
  - Default script opcodes `OP_VER`, `OP_VERIF`, `OP_VERNOTIF`, `OP_2MUL` and `OP_2DIV` at version 1: reserved/disabled refusals become execution with the reference's semantics (bsv-rs #397).
  - Default non-minimal number: `Invalid script number: script execution error: Non-minimally encoded script number` becomes `non-minimally encoded script number`.
  - Version-1 Chronicle signature: accepted becomes `Script evaluation error: The signature format is invalid.`; version 2 remains accepted (bsv-rs #397).
  - Default version-1 undefined hash type `0x44`: `Script evaluation error: The signature's hash type (0x44) has no defined base type.` becomes `Script evaluation error: The signature format is invalid.` (bsv-rs #417).
  - Default version-1 high-S signature: `Script evaluation error: The signature must have a low S value.` becomes `Script evaluation error: The signature format is invalid.` (bsv-rs #417).
  - Default no-fork-ID signature over the original digest: `The signature must use SIGHASH_FORKID.` becomes acceptance; the wrong digest still fails (bsv-rs #429). The live internalize verifier uses this default through `verify_stream_two_pass`, so this change reaches it. Selecting an explicit script word requires a separate ruling; no toolbox signer changes its `0x41` hash type. The mode at the door is #422 (the stack's rule: the node's word per input, one lane after the beta.3 tag; D15).
  - Default substring operands: full sign-magnitude reading becomes signed interpretation of the leading eight bytes for longer operands, clamped to the int32 range; `OP_LEFT` on `aabbcc` with length bytes `020000000000000001` changes from `OP_LEFT length (-1) must be in range [0, 3]` to the bytes `aabb` (bsv-rs #382).
  - Default negative `OP_NUM2BIN` size: `It's not currently possible to push data larger than 1073741824 bytes or negative size.` becomes `It's not currently possible to push data larger than Infinity bytes or negative size.` (bsv-rs #382).
  - Default `OP_NUM2BIN` size above INT32_MAX: `It's not currently possible to push data larger than 1073741824 bytes or negative size.` becomes `OP_NUM2BIN size exceeds the node int32 push limit.` (bsv-rs #382).
  - Default numeric left shift above INT_MAX: acceptance for zero, a resource decline, or `Maximum BigInt size exceeded` becomes `OP_LSHIFTNUM shift count exceeds INT_MAX.` (bsv-rs #383).
  - Default numeric right shift above INT_MAX: acceptance becomes `OP_RSHIFTNUM shift count exceeds INT_MAX.` (bsv-rs #383).
  - Numbers above 64 bytes in remaining interpreter error texts: decimal expansion becomes `a N-byte number`; the arithmetic working set stays outside the stack-memory budget (bsv-rs #348/#349).
  - Specific linkage: inherent `self` / `anyone` aliases become the wallet's identity / scalar-1 compressed keys; the toolbox now reads the returned key, correcting its `Anyone` result (bsv-rs #427). Both wire linkage calls are available through the transceiver (#406); existing storage JSON-RPC fixtures contain neither call.
  - Direct `HttpWalletJson` users gain the reference's success-byte normalization, including numeric-key objects and byte-valued `1.0` / `-0`; malformed success JSON uses serde's parse text instead of reqwest's decoding text (bsv-rs #365). Toolbox storage uses its own JSON-RPC reader, so none of its recorded replies change for this item.
  - Internalize output protocol `foo`: with description `x`, `Validation error: The description parameter must be at least 5 length.` becomes `Validation error: The protocol parameter must be 'basket insertion' or 'wallet payment'`; with a valid description, `Validation error: Unknown protocol: foo` becomes the same protocol refusal (bsv-rs #384). With an empty label and the same protocol, `Validation error: The label parameter must be at least 1 length.` becomes the same protocol refusal.
  - Streaming `set_memory_limit` is additive (bsv-rs #373); the toolbox still passes no memory cap. The pin introduces no new budget policy. Diagnostic allocation fixes (#348/#349) and test-only changes (#401/#407) require no additional toolbox shape changes.
  - bsv-rs #408 (HTTP JSON result-value checks), #426 (requested-certificates preimage) and #379 (HMAC issuance inversion) are not in beta.3.

- #376: `Wallet::internalize_action` validates arguments before the BRC-29
  derivation check with both local and remote storage; the sqlx door shares
  the validator. D13 is closed. Host TEXT-DIFF for the CLI replay: a valid
  remittance with a bad derivation and a `p nosend ` label changes from
  `Derivation mismatch for output <i>: derived <hash> != script <hash>` to
  `Validation error: The labels parameter must be BRC-177 noSend expiry labels only on outgoing createAction requests`.
  A labels-bound breach beside a bad derivation now reads
  `Validation error: The labels parameter must be an array of at most 100000 items`.
  Empty derivation values gain the existing validator's `Validation error: `
  prefix; a malformed or empty sender now reads
  `Validation error: The senderIdentityKey parameter must be <mustBe>` where
  a malformed sender read `Invalid sender_identity_key: <detail>` and an empty
  sender on a P2PKH output paying another key read the derivation mismatch
  text above.
  Refusals remain `WalletRefusal` with class `InvalidParameter`.
  The CLI captain must re-record these replies when taking this change.
- #412: an explicit dependents `--line` (including `cli_ref`) must name an
  existing branch; a missing branch fails without cloning and names the branch
  and repository URL in its failure row. Implicit CI lines
  retain the noted default-branch fallback. The workflow grants check accepts
  callee jobs with no permission override as inheriting the caller's grant.

- #410: the ladder replay checks that mock server locks are taken off runtime
  workers with a task-local witness; elapsed timings are diagnostics, so runner
  load alone cannot fail the lock regression check.

- #383: createAction's description refusal text now matches the reference.
  Through `WalletInterface`, `WalletRefusalClass::InvalidParameter` retains
  its class but its message changes from
  `Validation error: description length must be between 5 and 2000, got N`
  to `Validation error: The description parameter must be at least 5 length.`
  below the bound, or
  `Validation error: The description parameter must be no more than 2000 length.`
  above it. The bound remains 5 to 2000 untrimmed UTF-8 bytes. The two shared
  description vectors carry the reference text. CLI replay is a TEXT-DIFF
  until re-recorded at the updated toolbox pin.

- #404, #185: toolbox request refusals converted at the `WalletInterface`
  boundary now carry `bsv_rs::Error::WalletRefusal { class, message }`.
  Hosts that matched `WalletError(text)` must match `WalletRefusalClass`;
  invalid BEEF and spend refusals share `InvalidParameter`. The toolbox
  message is unchanged; the SDK's Display prints it without the former
  generic `wallet error: ` wrapper. Busy, review and SDK errors retain their
  existing typed forms, and other faults stay faults. The mapping and nearest
  reference classes are documented in `src/wallet/CLAUDE.md`. CLI #330 must
  take this migration with the next published toolbox beta; no version or pin
  is changed here. Direct SDK guards at signAction (empty reference, missing
  or expired pending action), internalizeAction (derivation values, output
  index, sender and derivation mismatch) and proveCertificate (absent or
  ambiguous match) now carry their reference class too, with the same message
  bytes and without the generic Display wrapper. Missing or expired sign
  sessions are `NotImplemented`; the other listed guards are `InvalidParameter`.
  The abort door's non-outgoing and unabortable-status guards are
  `InvalidParameter`; process-action status guards remain `InvalidOperation`.
  At the storage trait, those four abort guards now return
  `Error::SdkError(WalletRefusal { class: InvalidParameter, .. })` where they
  returned `Error::InvalidTransactionStatus(text)`, with the text unchanged.
  The port-only stored-acceptance guards, including retirement, retain
  `Error::InvalidTransactionStatus(text)`.
  An SDK `WalletRefusal` inside the toolbox's `SdkError` now displays its
  message directly, preserving the abort storage texts; other SDK errors
  keep their `SDK error: ` prefix.
  The remaining direct SDK errors are local faults or the reference's plain
  helper errors, documented with their reasons under #185.

- #374: Direct `Wallet::acquire_certificate` now refuses a certificate whose
  signature does not verify, a keyring this wallet cannot open, and a field
  value over bsv-rs's 1 MiB bound, before any storage write. It previously
  stored these after argument validation. The refusal is
  `bsv_rs::Error::WalletRefusal { class: InvalidParameter, message }`, with
  `message` equal to `Validation error: The args parameter must be valid encrypted and signed certificate and keyring from revealer. WERR_UNKNOWN: <message>`.
  A false signature ends in `WERR_UNKNOWN: Certificate verification failed`;
  an undecryptable keyring in `WERR_UNKNOWN: Failed to decrypt all master certificate fields.`
  A 1,048,577-byte `name` field ends in
  `WERR_UNKNOWN: Certificate field name must use canonical base64 encoding`.
  Constructor and decryption suffixes use the reference's `WERR_UNKNOWN`
  name and inner message without bsv-rs's Display prefix. The proof uses the
  wallet's internal crypto with no caller originator, so an attached
  permissions manager raises no protocol prompt or permission refusal.
  Stored encrypted fields and keyring entries retain their input values.
  Hosts, including the CLI, must
  supply signed certificates and usable keyrings on direct acquisition.

- #185: the authenticated storage client's response-wait timeout now carries
  `Error::SdkError(bsv_rs::Error::TransportFault)` with
  `MayHaveBeenReceived`, no status and the existing `Request timed out` detail.
  Storage-level hosts now receive that SDK wrapper where they received
  `Error::NetworkError("Request timed out")`.
  Through the SDK its Display moves from
  `wallet error: Network error: Request timed out` to
  `transport fault MAY_HAVE_BEEN_RECEIVED: Request timed out`.
  The internalize door and BEEF proof helpers also retain a tracker's
  `TransportFault` class, status and detail, including a rate-limit wait.
  Their SDK Display loses `wallet error: Service error: ChainTracker
  verification failed: ` and keeps the tracker's own Display. Other tracker
  errors and missing mining context retain their existing service-fault text.
  CLI #330 and other hosts read the typed fault; a response-wait timeout
  promises nothing about whether the request acted.

- CI: `release.yml`'s call of the reusable `ci.yml` grants `pull-requests: read`
  beside `contents: read`, the permission the semver job reads on a push run
  since #398; the tag v0.14.0-beta.2's release run failed at startup without it
  (a called workflow's permissions must fit the caller's), publishing nothing.

### CI

- #403: The required `locks` job checks that `release.yml` grants every permission requested by the reusable `ci.yml`, with fixture coverage for the permission levels and fallbacks.
- #405: The Dependents dispatch accepts an optional `cli_ref` branch and passes it as `--line`; an empty input keeps the branch named like this line.

## [0.14.0-beta.2] - 2026-10-28

### Changed
- #315, the owner's ruling 19.2 (a): certificate issuance speaks BRC-104
  mutual auth to the certifier through bsv-rs's `Peer`, as the reference's
  `AuthFetch` does (`Wallet.ts:773-795`). The wire moves: a
  `POST /.well-known/auth` handshake from the wallet's identity key, then the
  issuance request as a signed general message carrying the six
  `x-bsv-auth-*` headers; the answer's signature and session are verified
  before its body is read, and its signed sender is the key compared with
  the certifier. The client no longer writes `x-bsv-auth-version` or
  `x-bsv-identity-key` itself, and no longer reads an
  `x-bsv-auth-identity-key` header a server wrote. The texts that change,
  each through `WalletInterface` inside `wallet error: `: a certifier
  signing with another key is `Validation error: Invalid certifier!
  Expected: <certifier>, Received: <its key>`; a server that does not
  answer the handshake, or answers unsigned, is `Network error: Failed to
  send request: <bsv-rs's refusal>` (`Auth endpoint returned 404 ...`,
  `Failed to parse auth response: ...`, `... without valid BSV
  authentication (missing headers: ...)`, `Signature is not valid`,
  `redirect refused: <status>`; all but the missing-headers text are
  bsv-rs's own words, not the reference's: bsv-rs #407 and #410); a signed non-2xx answer is read as a body,
  so `Certifier returned HTTP <status>: <body>` is gone; no answer within
  30 s is `Network error: Timed out waiting for authenticated response.`; a
  bsv-rs transport fault keeps its class (`Error::SdkError`). For the CLI's
  captain and certifier operators: a certifier behind the reference
  middleware is expected to answer (it refused the old request as
  `400 ERR_AUTH_MALFORMED`); this crate shows it against its own fixture
  of the middleware, and the run against the middleware itself is the
  interop lane's (the design's section 5, steps 1 to 4). A certifier that read the
  `x-bsv-identity-key` request header stops receiving it. No public shape
  moves: the issuance module is private, `Wallet<S, V>` gains no bound,
  `Error` no variant.

- #199, the pin: `bsv-rs` `=0.9.0-beta.2` (was `=0.9.0-beta.1`), the
  owner's standing word of 2026-10-27, in `Cargo.toml` and in the fuzz
  workspace's `fuzz/Cargo.toml` (was a caret `0.8.0`; #243). A dependent
  that builds against this crate re-pins `bsv-rs` to the same version.
  The host note for beta.2, one line each (the CLI's captain reads this
  list):
  - Every `WalletInterface` method takes `originator: Option<&str>` (bsv-rs
    #329), and so do `Wallet::process_action`, `Wallet::create_action_offering`
    and the public `storage::client::auth` helpers (`create_nonce`,
    `sign_request`, `verify_response`, `create_auth_headers`,
    `verify_response_auth`). `None` is absence and passes; `Some("")` is
    refused with `The originator parameter must be at least 1 length.`; a
    supplied string follows the reference's hostname-and-port rule (#284,
    PR #290's texts), where it had to be non-empty and at most 253 bytes.
  - The create door's double spend (a caller-named input whose spender has a
    txid) answers the new `Error::ReviewActions`, bsv-rs's
    `Error::WalletReviewActions` through `WalletInterface`, with the
    reference's words `Undelayed createAction or signAction results require
    review.` and one `doubleSpend` result naming the competing txid; it was
    `Error::InvalidOperation` with a `doubleSpend: <txid>` suffix (#264).
  - Certificate issuance refuses a certificate bsv-rs's `verify` answers
    false to (absent, non-DER or wrong-signer signature, BRC-52's derived
    key) with `Certificate verification failed`; an unsigned or non-DER one
    passed before (#188, bsv-rs #251, #299).
  - New `Wallet::reverify_stored_certificates`, answering
    `StoredCertificateReverification { checked, failed }`: one read of every
    stored certificate through the same check, logged, nothing deleted; a
    host runs it once after taking the pin (#188, the owner's word).
  - `discover_by_identity_key` and `discover_by_attributes` answer no
    certificates: BRC-100 requires each entry's `certifierInfo` and this
    wallet holds no trust settings (bsv-rs #105).
    `OverlayCertificate::to_identity_certificate` takes the
    `IdentityCertifier`.
  - `StorageClient::set_verify_responses` is gone: bsv-rs's `Peer` verifies
    every answer (#335, bsv-rs #353); an unsigned general answer is refused
    in the reference's words (bsv-rs #354) and a redirect status before its
    body (bsv-rs #320); the verified sender becomes the cached server
    identity key.
  - The storage wire sends the reference's `StorageServer` form for
    createAction's `options.knownTxids` and `options.sendWith` (hex),
    `options.returnTXIDOnly`, internalizeAction's `tx` (a byte array) and
    relinquishCertificate's `type` (bsv-rs #105).
  - bsv-rs's JSON moved under the wallet's types: `SignableTransaction.reference`
    is base64 (edfc535), `InternalizeActionArgs.tx` a byte array,
    `IdentityCertificate`'s keyring and decrypted fields required maps,
    `Certificate.fields` base64 strings (bsv-rs #105, #261).
  - A TSC proof or BUMP with a duplicate at an even offset is read as the
    reference reads it, where it was refused (bsv-rs #167).
  - A spend-verifier verdict this crate does not read holds as
    `Error::ServiceError`, never passes (bsv-rs #240).
  - The internalize door's BEEF stream verification (`verify_stream_two_pass`,
    `beef_verification.rs`) runs scripts with no memory cap: bsv-rs #331
    removed beta.1's 32,000,000-byte cap and asks a door that verifies
    untrusted transactions to pass its own figure, which the stream readers
    take through bsv-rs #373 at beta.3 (#395); until then an untrusted BEEF's
    scripts run uncapped as the reference's default does.
  - A BEEF whose children precede their parents is accepted at the internalize
    door where beta.1 refused it (bsv-rs #240); the two reader changes have no
    toolbox witness yet (#396).

- CI: a push to `main` or `beta` runs exactly the required set, the same as a
  pull request (the owner's word of 2026-10-27, through the stack keeper:
  "sick of seeing all these CI failures"). The door bench, coverage, the
  dependents check and the full OS and toolchain matrix left `ci.yml` for their
  own dispatched workflows (`bench.yml`, `coverage.yml`, `dependents.yml`,
  `matrix.yml`), run once before a tag and when a reading asks, each with its
  own README badge; `nightly-mutants.yml` is `mutants.yml` (`Mutants`). A
  cancelled push run (a newer landing's push supersedes it) is never a red.
  The required contexts and release.yml's tag run are unchanged.
- CI: the semver job compares a pull request against its base branch's tip
  (the PR's own breaks alone) and a push against the line's last tag; its
  api-break switch reads, on a push run, whether any
  pull request merged into the branch since the baseline tag carried the
  `api-break` label (a line collects its owner-worded breaks until its next
  tag, and every push run compares the whole tree against that tag); it
  read the pull request's own label alone, so beta's push run at the pin
  a3cc155 went red on breaks the landed PR #391 carried the label for.
- CI: the Test Suite job runs `tools/arch-doc-tests.sh` after the unit and
  integration tests, the `--lib` rows with the unit-test step's features and
  the `--test` rows with the integration step's (`ARCH_DOC_LIB_FEATURES`,
  `ARCH_DOC_TEST_FEATURES`), so cargo lists from the builds already made; a
  test named in an invariants table of `docs/ARCHITECTURE.md` that does not
  exist, or a D7 citation that goes missing, fails the required set. The
  script ran locally alone before.
- #317, public defaults: Arcade is the default broadcaster mode, the
  owner's word of 2026-10-27 ("arc is just deprecated, arcade is the
  standard"). The public lines that move:
  - `ServicesOptions::default()`, `mainnet()` and `testnet()`: `arcade_v2`
    is `true` (was `false`), `arc_gorillapool_url` is `None` (was
    GorillaPool's classic ARC URL on mainnet). `arc_url` (was the TAAL
    classic ARC URL of each chain) is the crate's public
    `ARCADE_V2_MAINNET` in `default()` and `mainnet()` (the keeper's
    reading on PR #342: the reference defaults its broadcaster to a hosted
    endpoint, ts-stack `DefaultBroadcaster.ts`) and empty in `testnet()`,
    since the crate has no Arcade testnet constant. Every field keeps its
    name and type.
  - `Services::with_options` refuses options in Arcade mode whose `arc_url`
    is empty, with `Invalid argument: ServicesOptions names no Arcade
    endpoint: Arcade is the default mode (#317); set one with
    ServicesOptions::with_arcade(url, config)`; the reference has no
    counterpart. `Services::new(Chain::Main)` and `Services::mainnet()`
    build Arcade at `ARCADE_V2_MAINNET`; `Services::new(Chain::Test)` and
    `Services::testnet()` refuse with that text, as does an `arc_url` a
    caller emptied.
  - New `ServicesOptions::with_classic_arc(url, config)`, deprecated since
    0.14.0: sets `arc_url` and `arc_config` and `arcade_v2 = false`, the
    classic ladder (TAAL ARC, GorillaPool ARC when `with_gorillapool` set
    it, Bitails, WhatsOnChain). It serves the CLI's hermetic stub until it
    speaks Arcade.
  - `ServicesOptions::with_arc(url, config)` is deprecated since 0.14.0 and
    is now the same as `with_classic_arc`: it also sets `arcade_v2 = false`
    (it left the mode alone before).

  What a dependent does: nothing on mainnet for the standard Arcade
  endpoint (`Services::mainnet()` and bare default options build it);
  another endpoint, or any on testnet, is
  `ServicesOptions::mainnet().with_arcade(url, config)` (or `testnet()`)
  before `Services::with_options`; a classic ARC stub moves onto `with_classic_arc`
  under `#[allow(deprecated)]`. A struct literal over `..mainnet()` that
  means classic ARC sets `arcade_v2: false` itself. For the CLI's captain
  (its beta at the time of writing): `services_env::services_options` calls
  `with_arcade` in Arcade mode, unchanged; its classic branch calls
  `with_arc(settings.arc_url or opts.arc_url)`, which now warns as
  deprecated and, with `ARC_URL` unset, gets where it had the TAAL URL
  `ARCADE_V2_MAINNET` on mainnet (a classic ARC provider at the Arcade
  endpoint) and an empty `arc_url` on testnet, so the CLI names its
  classic URL itself or moves to Arcade; `test_support::mock_services` and the tests building
  `Services::with_options(Chain::Main, ServicesOptions::mainnet())` now
  build Arcade mode at `ARCADE_V2_MAINNET` (the stub speaks classic ARC);
  `config/knobs.rs` shows `ARCADE_V2_MAINNET` as the `ARC_URL` default in
  classic mode on mainnet, empty on testnet;
  `services_env`'s GorillaPool default reads `None` on mainnet. CLI #300
  pins this version.
- #317: in Arcade mode (`ServicesOptions::arcade_v2`, set by `with_arcade`)
  no classic ARC provider is built, whatever `arc_gorillapool_url` says. The
  post ladder is `ArcadeV2`, then `Bitails`, then `WhatsOnChain`; TAAL's and
  GorillaPool's classic ARC are no longer failovers, and the
  broadcaster-status read (`get_broadcaster_statuses`) asks Arcade alone.
  The owner's word of 2026-10-27: "we use arcade now". Classic mode
  (`arcade_v2` false) is unchanged: TAAL from `arc_url`, GorillaPool when
  configured, then Bitails and WhatsOnChain; the entry above makes Arcade
  the default and classic mode the deprecated `with_classic_arc`.
- #317, public field: `Services::arc_taal` is `Option<StdArc<Arc>>` (was
  `StdArc<Arc>`), `None` in Arcade mode. A dependent that read
  `services.arc_taal` matches on the option (`if let Some(arc) =
  &services.arc_taal`) and treats `None` as Arcade mode, where
  `services.arcade` holds the broadcaster.
### Added

- #353 (bsv-wallet-cli #313): the offering call takes a must-spend list
  beside the offer, output ids the action spends ahead of the pick. The
  public lines that move: `Wallet::create_action_offering(args,
  originator, offer, must_spend: &[i64])` and
  `StorageSqlx::create_action_offering(auth, args, offer, must_spend:
  &[i64])` each gain the last parameter (a caller passes `&[]` for the
  former behaviour), and `storage::CreateActionDoor` gains the field
  `must_spend: &'a [i64]` (a struct literal adds `must_spend: &[]`). Each
  named coin is allocated as a picked coin (storage-provided change, signed
  with the wallet's derivation) and counts toward the target; the pick funds
  the remainder and the fee from the rest of the offer by the unchanged
  formula, and change returns as always. A named coin outside the offer,
  named twice, not this user's, not wallet-managed change, spent or
  reserved, a received coin whose transaction is not `completed` when the
  action does not carry `underReceivedRule` (R1 (d)), or a coin whose
  transaction is neither `completed` nor `unproven`, is refused with
  `Validation error: mustSpend[i]: output ...` naming it, nothing written.
  `createAction`'s `inputs`, the served `WalletInterface::create_action`
  and the refusal of a named change input are unchanged. A storage on the
  trait's default door refuses a non-empty list. The CLI's `--from` flag
  wraps this call (its captain told).
  The migration (the keeper's ruling of 2026-10-28 under 19.3: the three
  lines move as one): a `CreateActionDoor` literal written with
  `..Default::default()` builds as before, a full literal adds `must_spend: &[]`,
  and every caller of `create_action_offering` passes `&[]` where it names no
  coin.
- #187: `WalletStorageWriter::update_transaction_status_after_post`, a
  defaulted method taking the broadcasters' per-instance results
  (`WalletServices::post_beef`'s `Vec<PostBeefResult>`) or the post's own
  fault, under the owner's ruling 18.5 (a). `StorageSqlx` and
  `WalletStorageManager` write the post note and then move the statuses;
  the default (and `StorageClient`) moves the statuses only.

### Fixed

- #371: `internalize_action` refuses a `wallet payment` with no
  `paymentRemittance` and a `basket insertion` with no `insertionRemittance`
  at step 0, in the same check as #337 and with its texts, as the reference
  does (ts-stack@edf6e03 `validationHelpers.ts:972, 975`): ahead of the
  remittances' fields, the later outputs and any BEEF. A served text moves and
  comes earlier: `Wallet payment at index <i> missing paymentRemittance` and
  `Basket insertion at index <i> missing insertionRemittance`, answered after
  BEEF verification (an undecodable BEEF answered `Invalid BEEF ...`), are now
  `The output remittance parameter must be only paymentRemittance for wallet payment`
  and `The output remittance parameter must be only insertionRemittance for basket insertion`,
  served through `WalletInterface` as `Validation error: <text>`. The CLI's
  captain is told.

- #379: both doors trim a label with ECMAScript's whitespace (the
  WhiteSpace and LineTerminator productions), as the SDK's validateLabel
  trims it (ts-stack@edf6e03 `validationHelpers.ts:385-387, 411`), where
  they used Rust's `str::trim` (Unicode White_Space). The two sets differ
  at U+FEFF and U+0085 only. At internalizeAction a label of U+FEFF alone
  is refused with `The label parameter must be at least 1 length.` (it was
  stored), a label of U+0085 alone is stored (it was refused with that
  text), `\u{FEFF}p nosend ...` meets the BRC-177 refusal and
  `\u{0085}p nosend ...` is an ordinary label. At createAction
  `\u{FEFF}p nosend ...` meets the BRC-177 grammar and capability texts
  (it was an ordinary label) and `\u{0085}p nosend ...` is an ordinary
  label (it was refused). Every other label answers as before.

- #377: internalizeAction runs the reference's validateWalletPayment
  (ts-stack@edf6e03 `validationHelpers.ts:914-923`) on every wallet payment,
  per output in order, after the one-remittance check and ahead of the
  description and labels: a `derivationPrefix` or `derivationSuffix` that is
  not base64 (trimmed, not empty, the base64 alphabet, `=` only in the last
  two places, a length that is a multiple of 4) is refused with
  `The derivationPrefix parameter must be valid base64 string` or
  `The derivationSuffix parameter must be valid base64 string`, and a
  `senderIdentityKey` that is not a compressed secp256k1 key in hex with
  `The senderIdentityKey parameter must be ` and one of
  `even length, not <n>.`, `hexadecimal string.`, `at least 66 length.`,
  `no more than 66 length.`, `a valid compressed secp256k1 public key`
  (through `WalletInterface`, a `WalletError` reading `Validation error: `
  and that text). A non-base64 derivation or a sender such as `sender_key`
  was stored before; these are new refusals of input that succeeded before.
  The wallet's own refusal of an empty derivation, still ahead of the store
  (D13, #376), now reads the reference's text above, the prefix ahead of
  the suffix, in
  place of `Wallet payment outputs require non-empty derivation_prefix and
  derivation_suffix`. Both checks trim as ECMAScript's `trim()` does
  (`label.rs`): a value behind U+FEFF is read without it, and U+0085 is
  kept, so `cHJlZml4` followed by U+0085 is refused with the base64 text and
  a key followed by it with `even length, not 67.`. Two cases still answer
  in the wallet's place ahead of the door (D13, #376): on a P2PKH output
  the wallet parses the sender ahead of the derivation check, so `sender_key` there answers
  `Invalid sender_identity_key: invalid hex string: Invalid character 's' at
  position 0` (on any other output, the door's
  `Validation error: The senderIdentityKey parameter must be hexadecimal string.`);
  and the wallet reads an empty sender as self, so on a P2PKH output paying
  the wallet's self-derived key it passes the derivation check and the door
  refuses it with
  `Validation error: The senderIdentityKey parameter must be hexadecimal string.`,
  while on a P2PKH output paying another key it answers the wallet's
  `Derivation mismatch for output <n>: ...`.

- #380: internalizeAction bounds the description as the reference's
  validateStringLength does (ts-stack@edf6e03 `validationHelpers.ts:1053`,
  348-356): 5 to 2000 UTF-8 bytes as given, untrimmed, refused with
  `The description parameter must be at least 5 length.` or
  `The description parameter must be no more than 2000 length.` (through
  `WalletInterface`, a `WalletError` reading `Validation error: ` and that
  text), after the outputs' checks and ahead of the labels' and the BRC-177
  refusal. A description under 5 or over 2000 bytes was stored; beside an
  over-long label it answered the label text. This is a new refusal of input
  that succeeded before. The create door already bounds its description at
  the reference's place (755), in the port's own text (#383).

- #365: internalizeAction bounds every label as the reference's validateLabel
  does (ts-stack@edf6e03 `validationHelpers.ts:385-387, 409-417`, mapped at
  1054): 1 to 300 UTF-8 bytes once trimmed and lowercased, refused with
  `The label parameter must be no more than 300 length.` or
  `The label parameter must be at least 1 length.` (through
  `WalletInterface`, a `WalletError` reading `Validation error: ` and that
  text), ahead of the BRC-177 refusal of #357 as `Wallet.ts:1248-1250` orders
  them. A request carrying a `p nosend ` label beside an over-long label
  answered the BRC-177 text; a lone over-long or empty label was stored. This
  is a new refusal of input that succeeded before. Through `WalletInterface`
  a wallet payment whose derivation locks nothing still answers the wallet's
  `Derivation mismatch for output <i>: ...` ahead of every door refusal, the
  BRC-177 text included (the divergence row D13 in `docs/ARCHITECTURE.md`).

- #337: `internalize_action` refuses an output carrying the other protocol's
  remittance ahead of the remittance's fields, as the reference does
  (ts-stack@edf6e03 `validationHelpers.ts:971-976`, one remittance per
  output). A `wallet payment` with an `insertionRemittance` answers
  `The output remittance parameter must be only paymentRemittance for wallet payment`
  (was accepted when the insertion was well formed, else its
  customInstructions or tags text); a `basket insertion` with a
  `paymentRemittance` answers
  `The output remittance parameter must be only insertionRemittance for basket insertion`
  (was accepted, the payment remittance ignored).

- #311: a direct `acquire_certificate` refuses what
  `validateAcquireDirectCertificateArgs` refuses (`ts-stack@edf6e03`
  `validationHelpers.ts:1405-1439`, called at `Wallet.ts:697`), with its texts
  in its order, before any row is written. Input stored before is refused:
  a type or serial number that is not base64 of 32 bytes, a certifier that is
  not a compressed public key, a signature that is not canonical DER, a
  `fields` name outside 1 to 50 bytes or an unsafe key, an absent
  `keyringRevealer` or `keyringForSubject`, a keyring name outside 1 to 50
  bytes or a value that is not base64, a `privilegedReason` outside 5 to 50
  bytes or `privileged` without one. Served texts through `WalletInterface`
  are `WalletError("Validation error: The <parameter> parameter must be
  <rule>")`, `<parameter>` one of `privilegedReason`, `serialNumber`,
  `signature`, `revocationOutpoint`, `keyringRevealer`, `keyringForSubject`,
  `type`, `certifier`, `fields`, `field name`,
  `keyringForSubject field name` or `keyringForSubject field value`; an
  absent serial number or signature answered `serial_number required for
  direct acquisition` or `signature required for direct acquisition` and now
  answers `The serialNumber parameter must be valid when acquisitionProtocol
  is "direct"` (likewise `signature`, `revocationOutpoint`). The stored row
  and the returned certificate carry the trimmed type and serial number and
  the lowercased certifier and signature, and `verifier` is the normalized
  certifier (was the certifier as given) or the revealer's key; a missing
  revealer stored no verifier and is now refused. Of several bad names in one
  map, the one that sorts lowest decides the text (docs/ARCHITECTURE.md D12).
  The certificate's signature verification and field decryption after the
  validator (`Wallet.ts:705-728`) stay unported: #374.
- #351: `list_actions` with `includeInputs` reads the action's raw
  transaction where `ts-stack@edf6e03` does (`getRawTxOfKnownValidTransaction`,
  `StorageKnex.ts:507-508`, through `getProvenOrRawTx` at 189-211): the
  `proven_txs` row, else a `proven_tx_reqs` row `unsent`, `unmined`,
  `unconfirmed`, `sending`, `nosend` or `completed`; no longer
  `transactions.raw_tx` (`StorageSqlx::get_proven_or_raw_tx`, its one
  caller). Served values move: an action whose request is `invalid`,
  `doubleSpend` or in any other status outside the six (a listed `sending`
  row the review pass has not yet failed, an `unprocessed` request) answers
  `sequenceNumber` 0 and no `unlockingScript` where it answered the row's
  copy; a request in the six with no copy on the action's row answers its
  sequence where it answered 0. Raw bytes that do not parse stay the call's
  error (`SdkError(ReaderUnderflow { .. })` for short bytes), now witnessed.

- #345: classic mode refuses an empty ARC endpoint at construction, as
  Arcade mode does. Before, the deprecated `with_classic_arc` given an empty
  (or blank) url built a TAAL ARC rung at "" whose every post faulted: a
  host that passed an unset endpoint got a dead rung ahead of Bitails
  and WhatsOnChain and no error at startup. `Services::with_options` now
  answers `Invalid argument: ServicesOptions names no classic ARC endpoint:
  with_classic_arc(url) was given an empty url; name the TAAL ARC endpoint,
  or use ServicesOptions::with_arcade(url, config)` (the port's own text:
  the reference has no classic knob). A host on classic mode names its URL
  or moves to Arcade.
- #357: internalizeAction refuses a request carrying a BRC-177 `p nosend `
  label (matched trimmed and lowercased, as the SDK's validateLabel leaves
  it) with `The labels parameter must be BRC-177 noSend expiry labels only on
  outgoing createAction requests`, no full stop (through `WalletInterface`, a
  `WalletError` reading `Validation error: ` and that text), the reference's
  `WERR_INVALID_PARAMETER` at ts-stack@edf6e03 `Wallet.ts:1248-1250` (the
  prefix `startsWith` at `brc177NoSendExpiry.ts:119`). The door refuses it
  after the labels bound and writes nothing. Such a request was internalized,
  the label stored as metadata on the incoming action. This is a new refusal
  of input that succeeded before. `p nosendx` and `p nosend` alone stay
  ordinary labels.
- #312: createAction refuses a request carrying a BRC-177 `p nosend ` label
  (matched trimmed and lowercased, as the SDK's validateLabel leaves it)
  with `Invalid operation: Active storage does not support BRC-177 noSend expiry`
  (through `WalletInterface`, a `WalletError` with that text), the
  reference's refusal on a store without the capability (ts-stack@edf6e03
  `createNoSendExpiryAction.ts:201-203`), as BRC-177 `0177.md:53` asks; it
  ran after every other argument check and writes nothing. Such a request
  was accepted as an ordinary action, the label stored as metadata. This is
  a new refusal of input that succeeded before; BRC-177 itself is the 0.15
  epic #352. A label the BRC-177 grammar refuses gets the grammar's own
  text ahead of it (#359, below).
- #359: the create door answers the BRC-177 label grammar's refusals ahead of
  the capability refusal, with the reference's texts. Since #312 every label
  starting `p nosend ` (trimmed and lowercased) received `Invalid operation:
  Active storage does not support BRC-177 noSend expiry`; a request the
  grammar refuses now receives `Validation error: The labels parameter must
  be <mustBe>` (the reference's `WERR_INVALID_PARAMETER('labels', mustBe)`,
  ts-stack@edf6e03 `WERR_errors.ts:105`, no full stop; through
  `WalletInterface`, a `WalletError` with that text), as
  `parseBrc177NoSendExpiryLabels` runs at `Wallet.ts:1163` ahead of
  `createNoSendExpiryAction.ts:201-203`, in its order
  (`brc177NoSendExpiry.ts:81-116`): no expiry label, two of them or two
  module labels (`p nosend batch`, `p nosend expiry`) get `exactly one
  BRC-177 noSend expiry label` (:97); no single space between mode and value
  (`p nosend expiry never`, `p nosend expiry seconds 300 extra`) gets `a
  valid BRC-177 noSend expiry label` (:104); a mode outside `seconds`,
  `timestamp`, `blockheight` gets `a supported BRC-177 expiry mode` (:109);
  a leading zero, a sign or a non-digit gets `a canonical unsigned BRC-177
  expiry value` (:83); a value past 2^53 - 1 gets `a safely supported
  BRC-177 expiry value` (:87); `seconds 0` gets `a BRC-177 seconds duration
  greater than zero` (:113). A label the grammar accepts still gets the
  capability text. Nothing is written either way.
- #313: sync writes an incoming output's `purpose` as given, on insert and on
  the newer-row update, as `ts-stack@edf6e03` `EntityOutput.mergeNew` and
  `mergeExisting` do. A chunk row without `purpose` was stored as `change`;
  it is stored as `''` now (Go's zero value, `go-wallet-toolbox@e824899`
  `wdk/table_output.go:23`; the TS reference refuses such a row against its
  NOT NULL column, a cross-SDK disagreement held by #350; the column is NOT
  NULL here), so a synced coin without purpose is no longer offered as change by
  the create door, `StorageSqlx::allocate_change_input` or
  `count_change_inputs`. Rows already synced keep their stored `change`.
- #307: `list_actions` with `includeInputs` serves each input's
  `sequenceNumber` from the action's raw transaction, parsed and matched by
  source txid and vout, as `ts-stack@edf6e03` does (`listActionsKnex.ts`
  79-89), no longer from `outputs.sequence_number`. A served value moves: an
  input whose column was NULL answered 4294967295 and now answers its raw
  nSequence; an action with no stored raw transaction (an unsigned
  template), or an input its raw transaction lacks, answers 0 where it
  answered the column. With `includeInputUnlockingScripts` each input now
  carries its unlocking script from the same parsed input (it carried none).
  The inputs come by output id (the reference's unpaged finder), no longer
  by the sequence column. The cost is one raw-transaction read and parse per
  listed action that has inputs, where it was none. The column is still
  written, synced and read by the other readers as #306 left it.
- #304: `StorageSqlx::allocate_change_input` and `count_change_inputs` no
  longer take a received coin (`purpose = 'receive'`) whose parent is not
  `completed`: an unproven or sending receipt they picked before is now
  held, as the create door holds it for an action that does not name the
  rule (the wallet charter's R1 (d), #169). The two allocators share the
  door's `RECEIVED_COIN_CLAUSE`; the public signature names no rule, so it
  is off there. The same receipt under a `completed` parent and the
  wallet's own unproven change are taken as before. No signature moves.
  Nothing in the crate calls these two in production (the door and the
  door bench use the door's allocator); a dependent that calls them sees
  fewer coins while a receipt is unmined. bsv-wallet-cli's spend gate holds
  the same coin from outside.
- #187: `create_action` with `signAndProcess` now writes the
  `processActionPost` note on `proven_tx_reqs.history`, as the door's post
  path does and as every post in `ts-stack@edf6e03` writes its notes through
  `shareReqsWithWorld` (`processAction.ts:151`). Until now its history stayed
  `{}`. A host reading the history (the CLI's spend gate) sees a note on
  this path. On both paths the note now also carries `reqStatus` and
  `attempts` as the request stands before the status writes, and the
  reference's `successCount`, `doubleSpendCount`, `statusErrorCount` and
  `serviceErrorCount` (`attemptToPostReqsToNetwork.ts` 258-271). The note
  comes ahead of the status write's hint note.

- #309: the storage doors refuse an array past the reference's bound
  (ts-stack@edf6e03 `validateArray`) before its items, with
  `Validation error: The <name> parameter must be an array of at most 100000 items`
  for createAction's `inputs`, `outputs`, an output's `tags`, `labels`,
  `knownTxids` and `noSendChange`; internalizeAction's `outputs`, an
  insertion's `tags` and `labels`; listCertificates' `certifiers` and
  `types`; listOutputs' `tags`; listActions' `labels`; and
  `Validation error: The sendWith parameter must be an array of at most 1000 items`
  for createAction's `sendWith`. The create door's checks now run inputs,
  outputs, labels, where they ran labels, outputs, inputs, as the reference
  does (validateCreateActionArgs 758, 759, 762): a request with several bad
  arguments answers the inputs' texts ahead of the outputs' and the labels',
  and the outputs' ahead of the labels'. A bad input plus a bad output
  answered `outputs[0]: locking script cannot be empty` before and answers
  `inputs[0]: unlockingScript or unlockingScriptLength required` now.

- #300: the certificate issuance client nonce is the pinned reference's
  `createNonce` (`ts-stack@edf6e03` `createNonce.ts:21-44`, as `Wallet.ts:771`
  calls it): 16 random bytes and their `[2, 'server hmac']` HMAC with the
  certifier as counterparty, keyed by the bytes' TextDecoder text, base64 of
  the 48 bytes. The `clientNonce` a certifier receives moves from 44
  characters (32 random bytes, padded) to 64 characters without padding, so a
  certifier that decodes `clientNonce + serverNonce` as one string no longer
  meets `Invalid base64 padding`, and one that checks the client nonce with
  `verifyNonce(clientNonce, wallet, subject)` accepts it. The serial check now
  decodes the two nonces as one string (`Wallet.ts:809`): a bad character in
  the server nonce is named at its index in the joined string (64 past its
  own). With a server nonce long enough that `serverNonce + clientNonce`
  passes 800 bytes, the refusal is `The keyID parameter must be no more than
  800 length.` ahead of the serial's `The hmac parameter must be exactly 32
  bytes` (`validationHelpers.ts:227` via `:1772`, before `:1774`). The
  `client_nonce: String` field keeps its type. The CLI's captain and any
  certifier operator are told: the nonce's length and these two texts move.

- #295: both change allocators (the create door's and the public
  `StorageSqlx::allocate_change_input`) and both counts take only
  wallet-managed change, as `ts-stack@edf6e03`
  `StorageKnex.allocateChangeInput` 2241-2250 does: they no longer pick a
  caller-provided coin (`provided_by` other than `storage`), a non-P2PKH
  coin, a coin whose purpose is neither `change` nor `receive`, or a coin
  with a null or empty derivation prefix or suffix. The public allocator
  and its count also no longer pick a coin whose parent is not
  `completed`, `unproven`, or (unless `exclude_sending`) `sending`.
- #301: every `StorageSqlx` output reader returns the stored
  `sequence_number` as the full u32. `find_outputs`, `find_output_by_outpoint`,
  the create door's stored inputs and internalization's existing rows returned
  a decode error for a value at or above 2^31 (0xFFFFFFFF included), and
  `list_actions` with `includeInputs` panicked on it; they now return the
  value. The sync export panicked and `allocate_change_input` returned `None`
  on a negative stored value; a negative i32 now reads as the same bits
  (-1 is 0xFFFFFFFF) in every reader. A value outside both ranges is a decode
  error (the allocator still reads it as `None`). The reference's column is
  `integer('sequenceNumber').unsigned()` (`ts-stack@edf6e03`
  `KnexMigrations.ts:766`). No schema or public shape change.
- #280: `prove_certificate` refuses more than 100000 `fields_to_reveal`
  entries with `Validation error: The fieldsToReveal parameter must be an
  array of at most 100000 items` after the signature check and ahead of the
  name checks, as `ts-stack@edf6e03` `validationHelpers.ts:1506` does through
  `validateArray` (105-114, bound at 67). Such a request previously read
  `... must be at most 100 fields`, or a name or verifier text.
- #291: a direct `acquire_certificate` validates `revocationOutpoint` and
  stores it with its txid lowercased, as `ts-stack@edf6e03`
  `packages/sdk/src/wallet/validationHelpers.ts:1435` does, so a certificate
  acquired with an uppercase txid is found by `prove_certificate` (it answered
  `Certificate not found with the provided arguments` before) and the returned
  certificate carries the stored value. A malformed outpoint is now refused
  with `Validation error: The revocationOutpoint parameter must be a 32-byte txid and canonical numeric output index joined with '.'`
  (or the `revocationOutpoint vout` texts `a safe integer` and
  `no more than 4294967295 length.`) instead of being stored. A row stored
  raw before this change with an uppercase txid stays out of
  `prove_certificate`'s reach, as it was (the reference never stores such a
  row: 1435 runs on every direct acquire).
  `prove_certificate` now checks the argument's `certificate.fields` between
  `privilegedReason` and `certificate.type` (1478-1480): an unsafe key reads
  `The fields parameter must be an object with safe string keys`, more than
  100000 keys `... an object with at most 100000 properties`, and an empty or
  overlong name `The field name parameter must be at least 1 length.` or
  `... no more than 50 length.`, all with `Validation error: `, replacing the
  helper's `Certificate field name must be a safe UTF-8 string of 1–50 bytes`
  for a bad argument name and preceding a bad type.
- #269: certificate issuance reads the certifier's identity from the
  response header `x-bsv-auth-identity-key`, as the pinned reference does,
  and requires it: a response without it refuses with `Invalid certifier!
  Expected: <certifier>, Received: null` before the body is read, where it
  passed before. The old `x-bsv-identity-key` response header is no longer
  read, so a certifier answering only under it is now refused; a non-ASCII
  value is compared and refused as a mismatch where the check was skipped;
  a repeated header's values are joined with `, ` and refused where the base
  accepted its leading value. Certifier operators must send
  `x-bsv-auth-identity-key` with the certifier's public key; the request's
  headers are unchanged.

- #287: `StorageSqlx::allocate_change_input` returns the stored `outputs.type`
  in `TableOutput.output_type` and its serialized `outputType` field instead
  of silently returning an empty string for the missing `output_type` column.
- #276: synced stores retain output descriptions, spending descriptions,
  sequence numbers, and spender references. A newer row updates the reference
  merge's columns and leaves the stored sequence number, as the reference does.
  Spender references are translated to the receiving store's transaction IDs.
- #298: a newer synced output row no longer overwrites the stored `satoshis`,
  `derivation_prefix` or `derivation_suffix`; the update writes the reference
  merge's columns and no others, as `EntityOutput.mergeExisting` does.

- #283: certificate issuance now checks privilege, direct-only arguments,
  issuer URL and field records in the pinned reference's order before protocol
  work. Response checks require certificate before server nonce, retain both
  presence errors' `!`, and use the reference's field-count, missing-field,
  serial false-result, signature-error and master-decryption texts. The
  signature step decodes type and serial as the reference's `toBinary` does:
  a non-canonical type or serial answers `Certificate verification failed`
  (the serial's HMAC still decodes leniently). The revocation outpoint follows
  `toBinary`'s grammar: an unparsable text or a `.07` index answers
  `Certificate verification failed`, and a txid-only outpoint is verified as
  vout 0 over its txid; the answered outpoint, serial and signature text are
  stored as received. The nonces are decoded before the serial's hmac length
  is checked. The server nonce verifier now runs before the serial HMAC, using the
  reference's derivation inputs and ignoring its false result as Wallet.ts does.
  An empty master keyring answers `A MasterCertificate must have a valid
  masterKeyring!` before storage; otherwise returned fields must decrypt with
  the request's master keyring before storage.
  The identity header (#269), client nonce generation (#300) and signature `Ok(false)`
  policy (#188/#199) retain their existing behavior. CLI error snapshots need
  review when this lands.
- #187: a noSend-only `process_action` on stored actions (`is_new_tx`,
  `is_send_with` false, `is_no_send` true) answers an empty
  `send_with_results` before any handle is resolved, so one naming an
  unsigned template no longer answers `InvalidTransactionStatus`. At
  `ts-stack@edf6e03` `processAction.ts:113` shares only `args.sendWith`
  (empty for such a call, `:55`) and `shareReqsWithWorld` returns
  `{ swr: [] }` at `:313`. Nothing is written or posted, as before.
  Test: `test_no_send_only_call_naming_a_template_answers_unchanged`.
- #175: `MonitorStorage::review_status` now voids, each pass and in check 1's
  `write_tx()`, every `spendable = 1` output whose creator transaction is
  `failed` with no request that could still reconcile (no request, or one that
  is `invalid` or `doubleSpend`): `spendable = 0`, `spent_by` kept for check 4,
  `updated_at` advanced. A store from 0.13.0, which holds `failed` beside
  `spendable = 1`, heals on the pass after upgrade; #164 voided only the
  outputs of the pass's own failures. This follows `ts-stack@edf6e03`
  `packages/wallet/wallet-toolbox/src/storage/methods/reviewStatus.ts:93-119`
  (unbounded, every pass), except that the reference also clears `spentBy`.
  The pass's log gains `Voided N outputs created by failed transactions`.
  A false failure stays safe: `un_fail` re-validates `spendable = 0` outputs
  through `is_utxo` on recovery. Tests:
  `review_status_heals_failed_beside_spendable_left_by_an_earlier_release`
  (the sweep, the reconcile guard, a repeat pass writes nothing) and the moved
  pin in `review_status_voids_created_outputs_of_newly_failed_transactions`.
- #271: certificate issuance validates `type` before `certifier`, sharing the
  reference's structural Base64 and 32-byte length rules with `prove_certificate`.
  Invalid types now return `Validation error: The type parameter must be <rule>`,
  where the rule is `valid base64 string`, `at least 32 bytes`, or
  `no more than 32 bytes`, replacing the late `Invalid certificate_type ...`
  and `certificate_type must be 32 bytes when decoded ...` refusals.
  ECMAScript whitespace is trimmed and accepted type text is preserved in the request.
  The response's missing revocation outpoint now reads `Invalid revocationOutpoint!`;
  a differing field value reads `Invalid field! Expected: <sent>, Received: <received>`
  without the field name. Both retain the `Validation error: ` prefix and match
  `ts-stack@edf6e03 Wallet.ts:764,744`. The internal identity-key parse is unchanged;
  the reference derives that key and has no corresponding issuance error text.
- #263: unit-test and `bench-support` authenticated storage Peers now check
  their configured base URL against the #182 loopback policy before each SDK
  transport send, including sends through `peer()`. Non-loopback destinations
  return the existing rule 28 refusal; loopback handshakes reach the SDK.
  The SDK still owns redirects and proxy handling. Production keeps its
  transport and public types; wire fields are unchanged.
- #192: output finders now return the stored `purpose` and `providedBy`,
  including received outputs marked `receive` and `storage`. These reads
  also preserve output descriptions, spender IDs, sequence numbers,
  and spending descriptions. Internalization merge reads select the same
  columns, and row decoding reports missing columns instead of supplying defaults.
  The `list_outputs` wire fields are unchanged.
- #285: Deferred `create_action` results now hold the decoded storage reference
  bytes in `SignableTransaction.reference`, replacing the UTF-8 bytes of its
  base64 text. Base64-encode this field for `SignActionArgs.reference` so the
  create/sign round trip uses the original storage handle. Storage RPC
  reference strings stay base64; the SDK byte field's type is unchanged.

- #260: `prove_certificate` now validates type, serial, certifier, subject,
  signature, requested name lengths, then verifier before the certificate
  lookup, in the ported checks' order at `ts-stack@edf6e03`
  `packages/sdk/src/wallet/validationHelpers.ts:1483-1509`. Type and serial
  require structurally valid Base64 encoding 32 bytes; subject requires a
  compressed secp256k1 key, and signature requires hexadecimal canonical DER
  with nonzero in-range scalars. Hex arguments are trimmed and lowercased;
  Base64 arguments are trimmed before lookup.
  Argument refusals use `Validation error: The <name> parameter must be <rule>`.
  Subject uses the existing public-key rules; signature uses `even length, not N.`,
  `hexadecimal string.`, or `a canonical DER-encoded ECDSA signature`.
  Type and serial use `valid base64 string`, `at least 32 bytes`, or
  `no more than 32 bytes`. These now precede a missing-certificate refusal.
  Empty and overlong UTF-8 requested names now use
  `The fieldsToReveal <name> parameter must be at least 1 length.` or
  `The fieldsToReveal <name> parameter must be no more than 50 length.`,
  ahead of verifier validation and lookup, instead of the helper's
  `Certificate field name must be a safe UTF-8 string of 1–50 bytes`.
  The helper retains its own name, map, and canonical stored-serial gates.
  Permission checks retain the raw verifier, matching
  `packages/wallet/wallet-toolbox/src/WalletPermissionsManager.ts:5424-5434`.

- #270: `prove_certificate` now checks `certificate.revocationOutpoint`
  between subject and signature, `privilegedReason` ahead of every
  certificate argument, then the requested-name count and uniqueness, as
  `ts-stack@edf6e03` `packages/sdk/src/wallet/validationHelpers.ts:1477`
  (`validatePrivilege` at 207-222), `1498-1501` and `1513-1518` do (the check
  at 1511 repeats 1477 and never fires).
  The outpoint must be a 64-hex txid and a canonical vout up to 4294967295,
  else `The certificate.revocationOutpoint parameter must be a 32-byte txid and canonical numeric output index joined with '.'`
  or, for the vout, `a safe integer` or `no more than 4294967295 length.`
  under `certificate.revocationOutpoint vout`. Its txid is lowercased before
  lookup. A present `privilegedReason` outside 5 to 50 UTF-8 bytes reads
  `at least 5 length.` or `no more than 50 length.`, and `privileged: true`
  with no reason reads
  `The privilegedReason parameter must be a value when 'privileged' is true`
  (218-220). More than 100 requested
  names now read `The fieldsToReveal parameter must be at most 100 fields`
  instead of `fieldsToReveal must be an array of at most 100 strings`, and a
  repeated name `The fieldsToReveal parameter must be unique field names`
  instead of `fieldsToReveal contains duplicate field: <name>`. All read
  `Validation error: ` at the wallet boundary and precede the lookup.
- #261: certificate issuance now shares the `prove_certificate` public-key
  validator for `certifier`, before request preparation or HTTP. Invalid
  certifiers return `Validation error: The certifier parameter must be <rule>`
  with the reference's hex, length or compressed-key rule, replacing
  `Invalid certifier public key: <detail>`. ECMAScript trimming and lowercasing
  normalize the key for encryption and response comparisons, accepting
  uppercase, space-padded and U+FEFF-padded certifiers. A differing response
  identity header now reads `Invalid certifier! Expected: <expected>, Received: <received>`
  inside `Validation error:`, matching `ts-stack@edf6e03 Wallet.ts:789-791`.
- #248: unit-test and `bench-support` clients for overlay lookup, certificate
  issuance, and unauthenticated remote storage now use the #182 loopback-only
  transport. Remote requests and redirects are refused before transport with
  the host and rule 28 in the error. Loopback fixtures retain the existing
  headers and request bodies. Production clients and the public API are unchanged.
- #249: `prove_certificate` now validates `certificate.certifier` and then
  `verifier` before the certificate lookup, as `ts-stack@edf6e03`
  `packages/sdk/src/wallet/validationHelpers.ts:1490-1493,1509` does ahead of
  `packages/wallet/wallet-toolbox/src/signer/methods/proveCertificate.ts:28`.
  Both arguments are trimmed and lowercased as the reference's
  `validateHexString` does (`validationHelpers.ts:524,533`), with ECMAScript
  whitespace semantics: U+FEFF padding is accepted and U+0085 is refused.
  The normalized certifier is bound in the lookup, so uppercase and
  space-padded arguments resolve lowercase stored certifiers; verifier keys
  are derived from the normalized argument.
  A bad key refuses with `Validation error: The <name> parameter must be <rule>`
  (`validationHelpers.ts:185-191,522-534`), where the rule is
  `even length, not N.`, `hexadecimal string.`, `at least 66 length.`,
  `no more than 66 length.`, or `a valid compressed secp256k1 public key`.
  Previously, a bad key in a request matching no certificate read
  `Certificate not found with the provided arguments`, and one matching a
  stored certificate read `Invalid verifier public key: <detail>` or
  `Invalid certifier public key: <detail>` after the lookup, including for an
  empty `fields_to_reveal`. The stored certifier is no longer parsed: with
  SQLite, `certifier IN (?)` on an uncollated TEXT column matches it to the
  normalized argument byte for byte. The remote storage server decides its
  own collation.
- #245: `create_action` refuses a caller-named unspendable stored output
  under `noSend` too, preserving its previous spender if a later action is
  aborted. The stored-input guards check change, then locking script and
  integer satoshis, then `markKnownInputsSpent` in `ts-stack@edf6e03`
  `packages/wallet/wallet-toolbox/src/storage/methods/createAction.ts:399-436`,
  called at `:503`. The `:982` gate is disabled by default at `:61`.
  Without a competing txid, an unspendable row uses `Error::ValidationError`
  with the live `:420-423` text:
  `The inputs[N] parameter must be spendable output. output <txid>:<vout> appears to have been spent (spendable=false).`
  A stored spender with a txid requires double-spend review, even when its
  status is failed; the existing `Error::InvalidOperation` carries
  `Undelayed createAction or signAction results require review. doubleSpend: <txid>`.
  A spender without a txid falls through to the output's spendability flag.
  Missing script or satoshis now uses `Error::ValidationError` with
  `The <txid>.<vout> parameter must be output with valid lockingScript and satoshis`,
  without a trailing period (`:979-980` and
  `packages/wallet/wallet-toolbox/src/sdk/WERR_errors.ts:105`). Stored
  transaction bytes can still supply a pruned script. The change guard and
  its refusal text at `:972-976` are retained.

- #240: `prove_certificate` now refuses certificate serial numbers that do not
  canonically encode exactly 32 bytes, after map-value validation and before
  the subset loop or verifier key derivation. This follows `ts-stack@edf6e03`
  `packages/sdk/src/auth/certificates/MasterCertificate.ts:365,63-78`.
  Invalid Base64 uses `Certificate serial number must use canonical base64 encoding`;
  empty or oversized values use
  `Certificate serial number is empty, oversized, or non-canonical`;
  shorter nonempty values use `Certificate serial number must encode exactly 32 bytes`.
  These refusals use `bsv_rs::Error::WalletError`, as the existing gate does
  for the reference's plain `Error`.

- #240: an empty `fields_to_reveal` now returns an empty verifier keyring,
  retaining the input validation but performing no field recovery. Previously,
  the request disclosed every stored field. The reference passes the empty
  request through unchanged at `ts-stack@edf6e03`
  `packages/sdk/src/wallet/validationHelpers.ts:1506-1508` and
  `packages/wallet/wallet-toolbox/src/signer/methods/proveCertificate.ts:31-43`;
  `MasterCertificate.ts:348,370-415` then returns an empty keyring.

- #236: `prove_certificate` now validates requested names, both field maps,
  and every map value before the subset check and field recovery, following
  `ts-stack@edf6e03`
  `packages/sdk/src/auth/certificates/MasterCertificate.ts:348-364`.
  Empty, overlong, and reserved names use
  `Certificate field name must be a safe UTF-8 string of 1–50 bytes`
  (`:23-29,49,138`); duplicate requests use
  `fieldsToReveal contains duplicate field: <name>` (`:139-142`).
  The 100-entry limits use
  `fieldsToReveal must be an array of at most 100 strings` (`:125-129`),
  `Certificate fields cannot contain more than 100 entries`, or
  `Master certificate keyring cannot contain more than 100 entries` (`:43-45`).
  Invalid Base64 uses `<label> <name> must use canonical base64 encoding`;
  empty values use `<label> <name> is empty, oversized, or non-canonical`,
  where the label is `Certificate field` or `Master certificate keyring field`
  (`:63-73,351-364`). Missing fields use
  `Fields to reveal must be a subset of the certificate fields. Missing the "<name>" field.`
  (`:370-379`). These refusals use `bsv_rs::Error::WalletError`, mapping the
  reference's plain `Error` (and its array-limit `TypeError`). An empty
  request with empty maps now returns an empty keyring. Recovery failures
  still use `Failed to decrypt certificate field!`; value size caps beyond
  canonical Base64 remain with #223.
- #193: `create_action` now refuses caller-named change with the reference's
  exact text, `The inputs[N] parameter must be an unmanaged input. Change outputs are managed by your wallet.`,
  replacing `inputs[N]: cannot spend change output <txid>:<vout> directly. Change is managed by the wallet.`
  The change guard runs before the spendability guard, so unspendable change
  receives the same change refusal instead of
  `inputs[N]: output <txid>:<vout> is not spendable`. Both guards still refuse
  the same inputs. The class remains `Error::ValidationError`, mapping the
  reference's `WERR_INVALID_PARAMETER` as in #200 and #211. Reference:
  `ts-stack@edf6e03`, `packages/wallet/wallet-toolbox/src/storage/methods/createAction.ts:868-874,972-983`
  (zero-based input index and guard order) and
  `packages/wallet/wallet-toolbox/src/sdk/WERR_errors.ts:105` (message template).
  Hosts matching the old text should match the class instead; the CLI's
  fixture for #234 must re-pin to the new text.
- #182: unit-test and `bench-support` service clients now refuse non-loopback
  requests before transport, including redirects and default-provider posts
  in every post mode. The private HTTP client ignores proxy environment
  variables and pins `localhost` to loopback; refusals name the host and
  rule 28. Production clients and the public API are unchanged.

- #233: `prove_certificate` now refuses requested field names outside 1 to 50
  UTF-8 bytes or equal to `__proto__`, `constructor`, or `prototype`, using
  `bsv_rs::Error::WalletError("Failed to decrypt certificate field!")` after
  the subset check. Previously, present overlong or reserved names could
  produce a verifier keyring. The rule and recovery error follow
  `ts-stack@edf6e03`
  `packages/sdk/src/auth/certificates/MasterCertificate.ts:23-29,573-574,621-622`
  and `packages/sdk/src/primitives/SafeRecord.ts:2-3`.

- #228: `prove_certificate` now restores omitted leading zero bytes in legacy
  field keys before wrapping them for the verifier. A 31-byte master key
  previously produced a 31-byte verifier key; it now produces the same
  32-byte key used to decrypt the field, as returned by `ts-stack@edf6e03`
  `packages/sdk/src/auth/certificates/MasterCertificate.ts:393,606-619` and
  required by `VerifiableCertificate.ts:54-60,203`.

- #229: certificate field recovery now consistently refuses with
  `bsv_rs::Error::WalletError("Failed to decrypt certificate field!")`, including
  empty or missing master entries, invalid Base64, wallet or field decryption
  failures, and decrypted plaintext that is not UTF-8. Previously, empty,
  missing or non-Base64 master entries used the port's own messages, and
  non-UTF-8 plaintext was accepted. This follows `ts-stack@edf6e03`
  `packages/sdk/src/auth/certificates/MasterCertificate.ts:573-622`, including
  strict UTF-8 decoding at `:619`. The plaintext size bound at `:614-615`
  remains with #223; this change adds no size bound.
- #205: `StorageSqlx::mark_transaction_seen_on_network_by` in
  `src/storage/sqlx/storage_sqlx/monitor.rs` now puts both status updates and
  the broadcast hint in one `write_tx()`, using `record_broadcast_status_on`
  on that connection. The SEEN, IN_BLOCK and MINED callback arms previously
  waited once for the hint write and again for the status write under
  contention; two 5 s `busy_timeout` waits could exceed the Arcade webhook
  sender's 10 s timeout. They now take one status-transaction wait and retain
  the typed `StoreBusy` required by #44, with no writes on that busy. A status
  error or cancellation before commit rolls back both statuses and the hint.
  Hint-write errors remain logged without being returned. The existing
  `mark_transaction_seen_on_network` wrapper delegates to this method; MINED
  proof ingestion still runs separately after the tracker check, preserving
  #201's idempotent retry after a committed status update. CLI #249 keeps its
  host-side deadline.

- #222: `prove_certificate` now decrypts each requested field under its
  recovered master key before wrapping that key for the verifier. Previously,
  a corrupt or mismatched master entry produced a verifier keyring and failed
  only when the verifier decrypted the field. It now fails at prove time with
  `bsv_rs::Error::WalletError("Failed to decrypt certificate field!")`, mapping
  the reference's plain JavaScript `Error`. The check follows
  `ts-stack@edf6e03`, `packages/sdk/src/auth/certificates/MasterCertificate.ts:382-393`
  and its `decryptField` refusal at `:612-622`. Valid field and keyring bytes
  keep the #203 scheme.

- #216: `sign_action` previously accepted caller spends longer than the
  `unlockingScriptLength` declared at `create_action`, which could reduce the
  effective fee below the rate used to price the transaction. It now refuses
  those spends before signing or writing, with `Error::ValidationError` and
  `The args parameter must be spend unlockingScript length N exceeds expected length M`
  (no trailing period). As in `ts-stack@edf6e03`
  `signer/methods/completeSignedTransaction.ts:25-30` and `sdk/WERR_errors.ts:105`,
  the comparison uses bytes, while `N` reports the supplied script's
  hex-character count and `M` is the declared byte length. Equal and shorter
  spends remain accepted. The declared lengths ride the wallet's private
  pending-action cache from the create args, as the reference's
  `pendingSignActions` retains those args (`signer/methods/createAction.ts:189,267`);
  restarting a wallet between create and sign loses the pending action in both
  implementations.

- #203: certificate issuance now encrypts each field with a fresh 32-byte
  symmetric key, stores the ciphertext as Base64 text, and wallet-encrypts
  that key into the master keyring. Previously it wallet-encrypted the
  plaintext and copied the same ciphertext into both the field and keyring.
  Intake now preserves the signed Base64 text (#197); Base64 decoding is
  deferred to field decryption. The scheme follows `ts-stack@edf6e03`,
  `packages/sdk/src/auth/certificates/MasterCertificate.ts:277-293,380-420`,
  with the verifier's decrypt procedure in `VerifiableCertificate.ts:180-211`.
  The pinned bsv-rs #261 fixture witnesses reference-issued and Rust-issued
  certificates through intake, storage, proof and field decryption.

  **For hosts (#203):** every certificate issued through the toolbox's own
  issuance before this change does not decrypt under the reference, Go or
  bsv-rs's corrected scheme and must be re-issued. A certificate issued by the
  reference now proves and decrypts here. This does not migrate old keyrings.
  The pinned bsv-rs 0.9.0-beta.1 still has the separate signature-verifier and
  certificate decrypt-helper differences tracked by #199; the witness uses
  the reference's verification and decryption procedures directly.

- #211: `sign_action` previously accepted caller spends on storage-allocated inputs and replaced scripts already supplied at `create_action`. It now refuses a spend unless its vin names a caller input deferred with `unlockingScriptLength`, before signing or processing, with no storage writes and the unsigned action available for completion. The reference's `WERR_INVALID_PARAMETER` maps to `Error::ValidationError` with the text `The args parameter must be spend does not correspond to prior input with valid unlockingScriptLength.` Reference: `ts-stack@edf6e03`, under `packages/wallet/wallet-toolbox/src/`, `signer/methods/completeSignedTransaction.ts:15-32` (the refusal at lines 19-24), `signer/methods/buildSignableTransaction.ts:169-189` (caller inputs), and `sdk/WERR_errors.ts:105` (the complete message).
- #212: `create_action` rejects caller inputs with `unlocking_script: Some(vec![])` or `unlocking_script_length: Some(0)` using `Error::ValidationError`, before any BEEF parse or storage call. The messages are `The unlockingScript parameter must be hexadecimal string.` and `The unlockingScriptLength parameter must be a positive integer.` The empty-script text is the reference's byte for byte (`ts-stack@edf6e03` `packages/sdk/src/wallet/validationHelpers.ts:522-530,595,758` and `packages/sdk/src/wallet/WERR_INVALID_PARAMETER.ts:14`). The length text is the port's own in the reference's sentence shape; the positive-length bound follows `BRCs@5119a9b` `wallet/0100.md:649` (the TS helper at `:598` permits zero). Hosts that sent an empty script to reserve an input must omit the script and supply a positive `unlockingScriptLength`.
- #200: `sign_action` signs only inputs allocated by storage (`provided_by = "storage"`). Previously it could sign a caller-named input whenever the stored output carried derivation metadata, and deferred actions discarded scripts supplied at `create_action`. Caller scripts supplied at either step are now preserved. This port refuses a missing or empty named-input script before signing or processing, using the reference's `The inputs[N].unlockScript parameter must be valid.` text and mapping its `WERR_INVALID_PARAMETER` to `Error::ValidationError`; `ts-stack@edf6e03` completes and processes the action before `verifyUnlockScripts` reports a missing script's refusal, and refuses an empty script earlier, at its argument gate, as not a hexadecimal string (`validationHelpers.ts:522-530`), the same class. The WalletInterface boundary renders `Validation error: The inputs[N].unlockScript parameter must be valid.`, and the action stays unsigned for completion by the caller. Reference: `ts-stack@edf6e03`, under `packages/wallet/wallet-toolbox/src/signer/methods/`, `signAction.ts:65-90`, `createAction.ts:181-189`, `buildSignableTransaction.ts:176-189`, `completeSignedTransaction.ts:15-32,50-79`, and `verifyUnlockScripts.ts:51-64`; BRCs@5119a9b `wallet/0100.md:643-649,724-729`.
- `ArcadeEventsTask::apply_event` preserves `Error::StoreBusy` from inline proof ingestion on the MINED and IMMUTABLE arms (#201), following the #44 rule that a store busy keeps its type to the caller. Previously these arms swallowed the busy, raised the monitor's proof-fetch flag and returned `Ok`, so a host could acknowledge and discard a delivery whose inline proof was not stored. The typed busy now lets the relay poller hold its cursor and the webhook door request a retry, without triggering a fetch fallback. On MINED and IMMUTABLE, the status write may have committed when `StoreBusy` returns; retrying the delivery is idempotent. The SEEN, IN_BLOCK, REJECTED and CONFLICT arms already forwarded errors returned by their storage calls. `record_broadcast_status_quiet` logs a busy and never returns it, by design, because that write records a hint for reduced sends, not a delivery. Other proof-ingest faults retain the fetch fallback.
- #202: `StorageClient` sends `ValidCreateActionArgs.input_beef` as `inputBEEF`,
  previously `inputBeef`, with byte-array encoding (`ts-stack@edf6e03`,
  SDK `wallet/validationHelpers.ts:716,756-757`; BRC-100 at `5119a9b`,
  `wallet/0100.md:676`). Local storage fixtures keep their `inputBeef` shape.
- #202: the remote wire wraps certificate `userId` and basket `userId`/`name`
  filters in `partial` (WT `sdk/WalletStorage.interfaces.ts:265,272`). Entity
  timestamps send `created_at`/`updated_at` instead of `createdAt`/`updatedAt`
  (WT `storage/schema/tables/TableUser.ts:4-5`); certificate `certType` sends
  `type` (`TableCertificate.ts:10`); transaction and proof-request `inputBeef`
  send `inputBEEF` (`TableTransaction.ts:35`, `TableProvenTxReq.ts:33`);
  output `outputType` sends `type` (`TableOutput.ts:20`). These names apply to
  the storage wire only; the shared Rust entities keep their local serialization.
- #202: sync entities send basket `numberOfDesiredUTXOs`/`minimumDesiredUTXOValue`
  instead of `numberOfDesiredUtxos`/`minimumDesiredUtxoValue`
  (`TableOutputBasket.ts:9-10`), label `txLabelId` instead of `labelId`
  (`TableTxLabel.ts:6`, `TableTxLabelMap.ts:6`), tag `outputTagId` instead of
  `tagId` (`TableOutputTag.ts:6`, `TableOutputTagMap.ts:6`), and commission
  `lockingScript` instead of `payerLockingScript` (`TableCommission.ts:12`).
  Transaction status values send `nosend`/`nonfinal` instead of
  `noSend`/`nonFinal` (WT `sdk/types.ts:84`). All TS citations here are at `edf6e03`;
  WT paths start at `packages/wallet/wallet-toolbox/src/`, SDK paths at
  `packages/sdk/src/`.
- #202: remote results accept input `type` as `input_type` (previous wire name
  `inputType`, WT `sdk/WalletStorage.interfaces.ts:295`), output `type` as
  `output_type` (`TableOutput.ts:20`), and transaction/proof-request `inputBEEF`
  as `input_beef` (`TableTransaction.ts:35`, `TableProvenTxReq.ts:33`). Sync
  state accepts `when` as `when_last_sync_started` (previous wire name
  `whenLastSyncStarted`, `TableSyncState.ts:14`); sync results accept
  `maxUpdated_at` as `max_updated_at` (previous wire name `maxUpdatedAt`,
  WT `sdk/WalletStorage.interfaces.ts:715`). Existing response spellings remain
  accepted. [The field audit](docs/STORAGE-WIRE.md) records all 40 methods,
  remaining owner decisions and bsv-rs #105 changes; 41 request witnesses under
  `tests/fixtures/data/storage-wire/` are replayed by `tests/storage_wire.rs`.

For hosts: a toolbox wallet on a reference storage server now sends `inputBEEF`.
A reference client against a toolbox server uses the same storage-wire field
contract. This crate supplies a client, so that reverse-host direction is a
contract statement, not a server run. The CLI's toolbox wallet with toolbox
storage does not use this remote wire unless configured for a reference server.

## [0.14.0-beta.1] - 2026-10-26

The programme line's (epic #80) opening prerelease, cut from beta on the owner's word of 2026-10-26 after the bsv-rs `=0.9.0-beta.1` pin. What moves for a host coming from 0.13.1: the pin itself (bsv-rs's types are shared, so a host re-pins both); the internalize door runs bsv-rs's spend verifier and needs the tracker's `mining_tip`; a received unproven coin is offered only under `underReceivedRule`; `WalletOptions::rng_seed` and `StorageSqlxOptions` for deterministic references; `PostBeefMode::PromiseAll` is the default; `Wallet::process_action` posts stored signed actions; abort and retire refuse once the store holds an accepting word. A `-beta.N` is a semver prerelease: a plain `bsv-wallet-toolbox-rs = "0.14"` never resolves to it. Phase exit merges beta into main as 0.14.0 after the CLI's gate passes on this prerelease and a day of canary (RELEASING.md).

### Added

- #106: `WalletOptions::rng_seed: Option<[u8; 32]>` and `storage::sqlx::StorageSqlxOptions { pub rng_seed: Option<[u8; 32]> }`, accepted by `StorageSqlx::new_with_options` and `open_with_options`. The same seed and call order repeat SQLx action references, change derivations and process-action batch references; cloned stores share one stream. `None` preserves OS entropy and the default behavior, and the toolbox never reads an environment variable to select a seed. The wallet holds a separate seeded stream; routing it to remote authentication, the managers and the monitor still needs an owner-approved interface. BRC-2 IVs remain bsv-rs's `SymmetricKey::encrypt` responsibility and are not controlled by these seeds.
- `Wallet::process_action(StorageProcessActionArgs, &str) -> Result<StorageProcessActionResults>` posts stored signed actions by reference or txid through `send_with` (#66). Build with `create_action_offering` and `no_send`, then post without the wallet's spending lock. The door rebuilds BEEF from storage, records each broadcaster's result, refuses unsigned templates with `InvalidTransactionStatus`, and returns `unproven` without posting again for an already posted action. The reference is `ts-stack@edf6e03` `packages/wallet/wallet-toolbox/src/storage/methods/processAction.ts` (the sendWith path, `shareReqsWithWorld`); the transitions are the wallet charter's section 5.
- `Error::SpendRefused { offset: u64, txid: String, input: Option<u32>, why: SpendRefusal }` (#103), with the verifier's byte offset, hexadecimal transaction ID, input and reason preserved; the one public addition of this change (`Error` is `#[non_exhaustive]`). `why` is bsv-rs's `beef_stream::SpendRefusal`, named through bsv-rs; the error's text is `spend refused at offset N, input I of <txid>: <why>`, where `<why>` is bsv-rs's own `Display` for the reason (bsv-rs #213, 0.9.0-beta.1): a script refusal prints the interpreter's own sentence and every other arm bsv-rs's words for its rule.

- `fuzz/`: twelve cargo-fuzz targets on the bytes from outside (the doors' BEEF, the TSC proof and BUMP intake, the broadcast-memory decoder, the Arcade SSE stream, and the WhatsOnChain, Bitails, BananaBlocks, ARC, Arcade, BHS and Chaintracks response parsers), seeded from the repository's fixtures, with a dispatch-only workflow `.github/workflows/fuzz.yml` and `docs/FUZZ.md` (#58). No production code changes.

### Changed

- `create_action` offers an unproven received wallet payment only when that call's labels contain the exact string `underReceivedRule` (#169; `wallet.md` section 2 and section 5, R1 (d)). The rule is off by default and recorded in the action's labels. Hosts that relied on the old offer receive `Insufficient funds` until they name the rule; mined (`completed`) receipts and the wallet's own change remain eligible as before. Received origin uses the existing `outputs.purpose = "receive"`, including custom outputs converted to wallet payments, with `provided_by = "storage"` for managed signing. This implements the keeper's ruling and deliberately diverges from `ts-stack@edf6e03`: `internalizeAction` writes received payments with `providedBy: "storage"`, `purpose: "change"`, `change: true` in the default basket, and `StorageKnex.allocateChangeInput` selects those fields without an action rule.
- `PostBeefMode::PromiseAll` is the default: submit to every named broadcaster in parallel and retain each result, including a named transport fault (#167, broadcaster charter B3). `UntilSuccess` remains an explicit opt-in on the 0.14 line; removal requires the owner's word.
- The wallet's spending lock is released after building and signing in `create_action_offering`, before the broadcast await (#66). Existing one-call transaction rows are preserved.
- Signed noSend actions keep every output's `spendable` flag set, matching the reference at `edf6e03`; transaction status still gates allocation and the action's inputs remain locked. The later sendWith call does not rewrite output flags (#66).
- **The pin (#144):** `bsv-rs` moves from `0.8.0` to `=0.9.0-beta.1`, the owner's word, with the same `full` and `http` features. What a host sees: a transport fault of `StorageClient`'s authenticated peer is bsv-rs's typed `Error::TransportFault` (below); `Error::SpendRefused` prints bsv-rs's `Display` for its reason (below); the internalize door's `customInstructions` refusal is bsv-rs's validator's, in its words (#143, under Fixed). bsv-rs's `Kind` and `Reason` gain `DuplicateOffset` and are `#[non_exhaustive]`, so `Error::InvalidBeef`'s `kind` may carry a kind this crate's docs no longer count; the seven key-related args types gain `privileged`, `privileged_reason` and `seek_permission`, which the toolbox's own calls leave `None`. bsv-rs 0.9.0 judges a BEEF in the order held, parents ahead of their children (BRC-62; bsv-rs #86), where 0.8 sorted before judging: `createAction`'s assembly and its change-coin check now sort before judging, so no wallet answer moves, but a host passing an in-memory `Beef` held child-first to `verify_beef_merkle_proofs` reads `BEEF structure is invalid` until it calls `sort_txs()`. A TSC proof whose `*` marks a duplicate at an even offset (a left node, which BRC-74 at 5119a9b never duplicates: the flag is a right-hand optimization, `transactions/0074.md:41`) is refused by `tsc_proof_to_merkle_path`, bsv-rs 0.9.0's stated divergence (its #167 parity note: a BUMP read alone is the BEEF reader's BUMP decoder); the reference's `MerklePath.ts:60` tolerates it only as the working hash's own sibling, and Go's converter accepts it unchecked (the `success_duplicate_marker` vector, which the toolbox's test now pins as refused and runs at index 0). A host that feeds a BIP-39 phrase to bsv-rs: 0.9.0 reads a phrase and passphrase in NFKD (bsv-rs #163), so a French, Japanese, Korean or Spanish phrase with a character NFKD changes, or a passphrase NFKD changes, seeds different bytes from 0.9.0 on (BIP-39's); read bsv-rs's migration note before re-pinning. The toolbox's managers derive from a root key and feed no phrase. A host re-pins `bsv-rs` to `=0.9.0-beta.1` with this crate, as the two share bsv-rs's types.

- `Error::SpendRefused`'s text prints bsv-rs's `Display` for `SpendRefusal` (bsv-rs #213), where the toolbox rendered each arm in its own words: the script arm is unchanged (the interpreter's sentence; the fixture `internalize_refuses_a_failing_script` re-blessed byte for byte), and the other arms now read as bsv-rs writes them (for example `the transaction is not final for mining in the next block under the supplied headers: lock_time N`, where the toolbox said `not final for the next block (lock time N)`). A host matching an arm's old text matches the `why` field instead. Test: `a_spend_refusal_prints_bsv_rs_words_for_its_reason`.

- `StorageClient`'s authenticated send keeps bsv-rs's typed transport fault (#63, #140; bsv-rs #87): a connection never made, a timeout or cut on the way, or a handshake answered 429, 502, 503 or 504 is `Error::SdkError(bsv_rs::Error::TransportFault { fault, status, detail })`, and `From<Error> for bsv_rs::Error` hands it through, so a host reads `transport_fault()` (`NEVER_SENT`, `MAY_HAVE_BEEN_RECEIVED`, `RATE_LIMITED` with the `Retry-After` wait) instead of the text. Before, every send failure was `NetworkError("Failed to send request: ...")`, a `WalletError` text to the host. Any other send failure, and the response wait's own timeout, stay `NetworkError`. Tests: `a_refused_connection_is_bsv_rs_never_sent`, `a_rate_limited_handshake_carries_its_wait`.

### Fixed

- `internalize_action` refuses a basket insertion whose `customInstructions` is over 1000 UTF-8 bytes (#138): `Error::ValidationError("customInstructions length must be at most 1000 bytes, got N")`, raised before the BEEF is read or anything is written, so nothing is stored. Bytes (`str::len`), not characters. BRC-100 wallet/0100.md:867 caps the field at 1000 bytes; divergence 1 of the BRCs recon was ruled conform on 2026-10-24, and the reference's `validateBasketInsertion` bounds it the same way. `createAction` outputs are unchanged: the reference's `validateCreateActionOutput` sets no bound there. Tests: `custom_instructions_over_1000_bytes_is_refused_and_1000_is_stored_whole`, fixtures `internalize_custom_instructions_1001_refused`, `internalize_custom_instructions_1000_stored`.
- The change pick ranks no coin by `LENGTH(input_beef)` and ends every pick on `output_id` (#105, found by bsv-wallet-cli's differential harness, CLI #70): after covering the target, `completed` before `unproven`, and the nearest value, the lower `output_id` wins, as the reference's `allocateChangeInput` ends on `outputId`. A BEEF's length moves by a byte between runs with DER signature lengths, so two coins of equal value and status were spent in a different order on the same keys and chain. Test: `equal_coins_pick_the_lower_output_id_whichever_beef_is_longer`.
- Stored action posting sorts rebuilt BEEF in BRC-62 order before validation and broadcast (#144), including ancestors restored from storage when the saved input BEEF was trimmed, so bsv-rs 0.9.0-beta.1 accepts the assembly.
- **For hosts (#103):** `internalize_action` now needs the chain tracker's `mining_tip` (bsv-rs `ChainTracker::mining_tip`, default `None`): a tracker that answers no tip makes the door hold every unproven payment with `ServiceError` ("the header service supplied no mining tip"), nothing stored, never a verdict. The toolbox's Chaintracks client and `services::mock::MockChainTracker` supply one; a host's own tracker or test mock must, or wrap one that does (as `benches/common` does).
- `internalize_action` now requires bsv-rs's streaming spend verifier to accept the submitted AtomicBEEF before storing anything (#103, wallet.md:61 and :87). It checks structure, roots, scripts and mining context; a failing spend returns `SpendRefused`, invalid bytes return `InvalidBeef`, and unavailable headers or mining context return `ServiceError` with nothing stored or broadcast. The header adapter supplies the active tip and the median time past from one eleven-header range; network activation heights come from the service's network. Proof-root transport faults also return `ServiceError`, preserving the hold instead of declaring the payment invalid. This deliberately goes beyond the reference: `internalizeAction` calls `Beef.verify`, which checks structure and roots only. Filed upstream under the owner's name as bsv-blockchain/ts-stack#1380 (2026-10-26), with the vector under `conformance/upstream/103-internalize-script/`. The two-pass verifier retains referenced output scripts until spent; the storage door retains only the subject, its proof and element metadata beside the submitted bytes.

## [0.13.8] - 2026-11-18

The stable line's patch of 2026-11-18 that moves its bsv-rs floor to 0.8.13, recorded here as `main` has it (the sync of `main` into `beta` after a stable patch, RELEASING.md); the section below is main's, verbatim. This line's pin is still `=0.9.0-beta.9`, which the same advisory names; the pin moves on the owner's word when bsv-rs's next prerelease is on the index.

A security patch on the stable line, and nothing else. The bsv-rs requirement moves from "0.8.12" to "0.8.13", which closes GHSA-j4w5-4g84-q3f4: that advisory names every 0.8 release through 0.8.12. A build of 0.13.7 with a fresh resolve already takes 0.8.13; one with a lock that holds 0.8.12 or earlier does not until `cargo update -p bsv-rs` moves it. This release makes the floor binding: a host's next build moves such a lock to 0.8.13, and a build with `--locked` asks for that update instead. No public signature of this crate moves.

### Security

- [GHSA-j4w5-4g84-q3f4](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-j4w5-4g84-q3f4) (medium): bsv-rs's `GlobalKVStore` selector reads (`query`, `get_by_controller`, `get_by_tags`) returned an overlay lookup host's answer without re-checking the selector, so a lookup host could answer with another controller's or other tags' validly signed token; 0.8.13 drops such an entry. This crate does not call `GlobalKVStore`, so none of its doors was reached.

### Hosts

- A host that does not use bsv-rs's `GlobalKVStore` selector reads in its own code takes the release and changes nothing: every test of 0.13.7 answers the same on bsv-rs 0.8.13, and no answer of this crate changes.
- A host that calls `GlobalKVStore::query`, `get_by_controller` or `get_by_tags` in its own code, through the bsv-rs this crate brings in, now gets only the entries that match its selector; an honest lookup host's answer is unchanged. By bsv-rs's note the lookup of the caller's existing token that `set` and `remove` run reads the same path, and no longer takes another controller's token for the caller's own.

## [0.13.7] - 2026-11-18

The stable line's patch of 2026-11-18, recorded here as `main` has it (the sync of `main` into `beta` after a stable patch, RELEASING.md); the section below is main's, verbatim. This line has run a received BEEF's input scripts at its door since 0.14.0-beta.1, under #422's word since 0.14.0-beta.4.

This release makes `internalizeAction` run the unlocking script of every input of every transaction of a received AtomicBEEF that the BEEF does not prove, and refuse the request, with nothing written, when one does not pass; a host that receives ordinary payments sees no answer change, only the check's cost. Before upgrading, a host looks at its tests that hand this door placeholder unlocking scripts or parents proven below Genesis, which are refused (the Hosts section gives the fixture that works), and at the payments it takes, since one spending a coin mined before Genesis is refused. A received payment that passes these checks is answered and counted as in 0.13.6. The bsv-rs requirement is unchanged at "0.8.12".

### Fixed

- `internalizeAction` runs the unlocking script of every input of every transaction of the received AtomicBEEF that the BEEF does not prove (the subject and each unproven ancestor) against the locking script and satoshis of the output it spends, and refuses the request, with nothing written, when any input does not pass: `Validation error: spend refused at offset <n>, input <i> of <txid>: <why>`. Before, no script of a received transaction was run at this door (`tests/internalize_input_scripts_tests.rs`, `tests/internalize_unproven_ancestor_scripts_tests.rs`, `tests/internalize_wallet_network_tests.rs`, `src/storage/received_beef/input_scripts_tests.rs`).

### Hosts

- **A host that receives ordinary payments** (standard spends such as P2PKH, of coins mined after Genesis or carried unmined in the BEEF) sees no answer change: the check costs it the time below and nothing else.
- **The rule.** Each input runs under the node's mempool word for it: the standard word of the era of the block after the chain tracker's mining tip (with no tip, the latest activation the network knows: on mainnet, Chronicle), with the UTXO bits of the era of the coin (the height of its parent's BUMP; an unproven parent's coin takes the spend's era). A transaction the BEEF proves (its own BUMP, or its txid in a BUMP, the root confirmed) is not run. An input spending a coin proven below the network's Genesis height (mainnet 620,538), or a spend below it, is not judged and is refused. Each input runs under 2^31 units of work and 100,000,000 bytes of stack, each transaction's inputs together under 2^31 units; past either bound the input is not judged and is refused. The refusal names `<txid>`, the transaction whose input failed (an ancestor's or the subject's), `<n>`, the byte offset of the input within the BEEF, and `<why>`, the interpreter's sentence or `input <i> not judged: <cause>`. The check runs at the door that already checks the received BEEF in the wallet's process (the wallet's for a storage that is not local, else the local store's), once, after the roots and before any row is written. A repeated `internalizeAction` of a transaction the store already holds is checked the same way, ahead of the lookup of the held transaction: a repeat whose BEEF does not pass is refused, where 0.13.6 merged it.
- **The refusal.** Read from a run, at the wallet door: `wallet error: Validation error: spend refused at offset 263, input 0 of <txid>: OP_EQUALVERIFY requires the top two stack items to be equal.` for a P2PKH coin spent by an empty push; `... OP_DUP requires at least one item to be on the stack.` for an empty unlocking script; `... input 0 not judged: coin height 600000 is before Genesis height 620538.` for a coin proven at height 600,000; `... spend refused at offset 176, input 0 of <parent txid>: OP_DROP requires at least one item to be on the stack.` for a payment whose own input passes, spending an unproven parent whose input has an empty unlocking script against `14 <20 zero bytes> 75 75 51`; `... input 0 not judged: coin height 700000 is before Genesis height 1344302.` for a testnet wallet over a local store and a coin proven at height 700,000. At the storage door it is `Error::ValidationError` with the same text after `Validation error: `; through the `WalletInterface` it is `WalletError`, as every other refusal of the received BEEF on this line.
- **What is refused that a node might still mine.** The word is the mempool's standard word, as on the 0.14 line, so a spend that consensus allows and the standard word does not is refused when it sits in the subject or in an unproven ancestor (by the standard-only flags of bsv-rs 0.8.12's word, read in its source and not from a run: a push that is not minimal, a stack left with more than one item, a multisig dummy that is not empty, a reserved NOP). A payment spending a coin mined before the network's Genesis height is refused as not judged even when the BEEF proves that coin: `input <i> not judged: coin height <h> is before Genesis height 620538.` on mainnet.
- **What passes.** A payment whose inputs spend unmined parents the BEEF carries (a chain of two unproven ancestors among them, `a_chain_of_two_unproven_ancestors_that_pass_is_admitted`), a parent locked by a script the wallet does not sign for, a transaction the wallet's own `createAction` built and the wallet then internalizes, and a sweep of 800 inputs of one parent are admitted as before (`a_spend_of_an_unmined_parent_of_a_foreign_lock_is_admitted`, `internalize_sender_spend_tests`, `beef_link_budget_tests`, `a_signed_sweep_of_800_p2pkh_inputs_passes`). A mined transaction carrying its own BUMP is admitted without its scripts run.
- **The cost.** Measured on one host, release build: 0.6 ms for the 800-input sweep of the test fixtures (60,185 bytes), 36 ms for a sweep of 800 signed P2PKH inputs of a proven parent (145,366 bytes) and 39 ms for the same sweep of an unproven parent, its parent's input run as well (145,500 bytes); a debug build 7.7 ms, 765 ms and 717 ms. The scripts run on the calling task before the store's writer is taken; nothing is awaited while they run.
- **The network.** A `Wallet` passes its `Chain` to a local store's door for the call (nothing in the store changes, no signature moves): a testnet wallet's received coins are judged under testnet's Genesis (1,344,302) and Chronicle (1,713,168). A store's door called with no wallet judges under its own `chain` setting, which `migrate` writes as `mainnet` on this line whatever the network; a host calling a testnet store's `internalize_action` directly gets mainnet's heights (`a_mainnet_wallet_and_a_store_alone_judge_under_mainnet`). `Chain` names the main and the test network alone: a wallet on regtest or another private chain is judged under the heights of the one it names, so a coin proven at a low height of such a chain is refused as not judged.
- **The reference and the 0.14 line.** The reference's internalize runs no input script at either commit read: at ts-stack 4d0ea63c8 and at its `main` (11faa7d16) the wallet's `validateAtomicBeef` (`signer/methods/internalizeAction.ts`, and `signer/methods/internalizeActionCore.ts` at 11faa7d16) and the storage's (`storage/methods/internalizeAction.ts`, and `storage/methods/internalizeActionCore.ts` at 11faa7d16) call `Beef.verify(chainTracker, false)`, which checks the BEEF's structure and its merkle roots and runs no script (`packages/sdk/src/transaction/Beef.ts`, 1020 to 1035, the same at both). The 0.14 line runs every input of every unproven transaction of the BEEF under the same word (toolbox #422, 187608fc), and so does this line, with one difference: a transaction with no BUMP index of its own whose txid a BUMP of the BEEF proves, the root confirmed, is not run here, where the 0.14 line runs it. Beyond scripts the 0.14 line also checks mining rules (no P2SH output once the next block is past Genesis, a final lock time against the tip, coinbase maturity of 100 blocks) and value rules (input values within the money range, outputs worth no more than inputs), which this line does not check.
- **Test fixtures.** A host whose tests hand `internalizeAction` a transaction with placeholder unlocking scripts (an `00` push against a P2PKH, a bare `OP_1` with a push before it) or with parents proven below Genesis, in the subject or in any unproven ancestor the BEEF carries, sees that refusal. Lock each parent with a script the placeholder satisfies under the word (this crate's tests use `14 <20 zero bytes> 75 75 51`, which the input `00` spends) and prove it after Genesis.
- **A received coin a host admits by its own proof record.** A host whose own gate admits a received coin by its own record of a proof passes the label `underReceivedRule` there too, because this crate's selection reads the received transaction's status, and a proof handed in through `ingest_merkle_proof` for a block above the proof gate is answered `DeferredAboveProcessedHeight` and leaves that status `unproven` until the gate is raised (a fresh store's gate is 0, closed; in this crate the monitor's `new_header` task alone raises it, and a host can raise it itself with `MonitorStorage::set_max_acceptable_proof_height`). In a host mode that runs no monitor and does not raise it, an action that needs such a coin answers `wallet error: Insufficient funds: need 1005, have 0` without the label (for a 1000 satoshi output), and with the label takes the coin and signs. The label opens the selection to every received coin whose transaction is not `completed`, not to that one coin alone, and it is read trimmed and lowercased (0.13.5's notes, **The label**).

## [0.13.6] - 2026-11-17

The stable line's patch of 2026-11-17 that moves its bsv-rs floor to 0.8.12, recorded here as `main` has it (the sync of `main` into `beta` after a stable patch, RELEASING.md); the section below is main's, verbatim. This line took the same fix by its pin, as 0.14.0-beta.9, and links no BEEF at its lookups.

A security patch on the stable line, and nothing else. The bsv-rs requirement moves from "0.8.11" to "0.8.12", which closes GHSA-33fm-jcm5-4m3m, the completion of GHSA-gvmh-f5gf-5vjj's fix: that advisory names every 0.8 release through 0.8.11. A build of 0.13.5 with a fresh resolve already takes 0.8.12; one with a lock that holds 0.8.11 or earlier does not until `cargo update -p bsv-rs` moves it. This release makes the floor binding: a host's next build moves such a lock to 0.8.12, and a build with `--locked` asks for that update instead. No public signature of this crate moves.

### Security

- [GHSA-33fm-jcm5-4m3m](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-33fm-jcm5-4m3m) (high): memory exhaustion while linking a BEEF. 0.8.11's link budget counted the wire bytes a shared parent re-materializes, not the heap its clones and their proofs hold; 0.8.12 adds a heap bound of 56 MiB beside it. This crate links a BEEF at the certificate lookups alone (each output of a SLAP tracker's answer and of an overlay host's answer), and the link of each is now held by the heap bound beside the wire bound; the storage and wallet doors that read a BEEF (`internalizeAction`, `createAction`) link nothing, so the bound refuses none of the wallet's own work.

### Hosts

- A host that links no BEEF in its own code takes the release and changes nothing: the storage and wallet doors answer as in 0.13.5, and every test of 0.13.5 answers the same on bsv-rs 0.8.12. The storage `internalizeAction` door still takes a sweep of 800 outputs of one parent (`tests/beef_link_budget_tests.rs`).
- The certificate lookups (`discoverByIdentityKey`, `discoverByAttributes`) link the BEEF of each output of a SLAP tracker's answer and of an overlay host's answer, with bsv-rs's default bounds (`src/wallet/lookup.rs`); they are the one place this crate links another party's BEEF. An output whose BEEF exceeds the new heap bound is skipped, as one exceeding the wire bound already was, and the call answers without it, with that answer's other outputs (read in the code, not from a run).
- A host that links a BEEF in its own code with bsv-rs's default doors (`Transaction::from_beef`, `from_atomic_beef`) has an honest sweep of P2PKH outputs of one parent refused above 586 outputs (above 702 on 0.8.11), with `BEEF link resource limit: linking would hold more than 58720256 heap bytes of re-materialized shared-parent stubs and proofs at once (bsv-rs #749). Raise or disable the bound with Transaction::from_beef_with_limits / BeefLinkLimits::with_max_link_heap_bytes / BeefLinkLimits::unbounded.` (`the_linking_door_takes_586_swept_outputs_and_refuses_587`). bsv-rs's notes for 0.8.12 name one more shape its default now refuses: a BEEF of hundreds of distinct proven ancestors sharing one BUMP. Such a host raises the heap bound in step with `max_link_bytes`, if it set a larger one, or lifts both bounds for a source it trusts, with the setters that text names.

## [0.13.5] - 2026-11-17

The stable line's patch of 2026-11-17, recorded here as `main` has it (the sync of `main` into `beta` after a stable patch, RELEASING.md); the section below is main's, verbatim. This line already carries the received-coin rule; what else of this section it does not yet carry arrives through this line's own changes, with their own entries.

From this release an action that should spend a coin the wallet received in a payment whose transaction has no proof yet carries the label `underReceivedRule`; without it a local store's selection passes that coin over and the action answers `Insufficient funds` when nothing else covers it. A host that offers such a coin under its own gate passes the label where it admits one. A payment's BEEF handed to `internalizeAction` carries every ancestor whole: a transaction the BEEF names by its id without its bytes is refused. A wallet whose storage is a storage client checks every received BEEF itself, with the chain tracker of its own services, so it needs one there (`ServicesOptions::with_chaintracks_url`). This release does not change the answer or the balance for a received payment that passes these checks: on this line `internalizeAction` still answers accepted for a received payment that carries no proof, whether or not a broadcaster has taken it, and `Wallet::balance` still counts it; what changes here is that the wallet's own selection does not spend it without the label. The bsv-rs requirement is unchanged at "0.8.11".

### Changed

- `createAction` takes a coin the wallet received in a payment (a wallet payment `internalizeAction` stored, purpose `receive`) into the action's own selection of change only once its transaction has a proof (status `completed`), unless the action carries the label `underReceivedRule`. Before, such a coin was selected as any change was. An action without the label whose only coin is such a coin now answers `wallet error: Insufficient funds: need 1005, have 0` (a 1000 satoshi output; at the storage door `Insufficient funds: need 1005, have 0`), with `createAction` and with a deferred action alike, and records nothing: the coin stays spendable and unreserved. In general the answer is `Insufficient funds: need <n>, have <m>`, `<m>` the satoshis of the change the selection may take: the wallet's own change and the received coins whose transaction has a proof. With the label the coin is taken and the spend signs. The label is read trimmed (as JavaScript's `trim` trims) and lowercased, so `underreceivedrule`, `UNDERRECEIVEDRULE` and `underReceivedRule` with a space before it and a tab after it name the same rule (`the_rule_is_read_from_the_labels_trimmed_and_lowercased`). A received coin whose transaction is `completed`, and the wallet's own change, unproven included, are selected as before; a chain of the wallet's own unconfirmed actions still builds. When both kinds are held and the wallet's own change covers the action, the change is taken and the received coin passed over. The host's offer (`create_action_offering`) is held to the same rule. A received coin the caller names by outpoint is refused as before, with the label or without: `wallet error: Validation error: inputs[0]: cannot spend change output <txid>:0 directly. Change is managed by the wallet.` (`tests/received_coin_rule_tests.rs`).
- Sync stores an output with its source row's `provided_by` and `purpose`, on insert and on the update of an existing row when the source row is newer, and the sync reader carries both in the chunk, as the reference's sync does. Before, every synced output was stored `you` / `change`. A received coin synced into another store is held there by the received rule as in the source store (without the label `wallet error: Insufficient funds: need 1005, have 0`, with it taken and signed), and the wallet's own change is stored `change` and taken with no label. A chunk that carries no `purpose` is inserted with purpose `''`, which the selection takes as the wallet's own change; on the update of a row the store holds, such a chunk leaves the row's `provided_by` and `purpose` as they are (`a_received_coin_that_came_by_sync_is_a_received_coin_there`, `the_wallets_own_change_that_came_by_sync_is_change_there`, `a_newer_received_coin_synced_over_a_change_row_is_a_received_coin_there`, `a_newer_row_whose_chunk_carries_no_purpose_keeps_the_stored_purpose`, `a_row_inserted_from_a_chunk_without_purpose_is_selected_as_change`).
- `StorageSqlx::allocate_change_input` and `count_change_inputs` take change only of a transaction `completed` or `unproven` (and `sending` unless `exclude_sending`, as before), and a received coin only once its transaction is `completed`: the received rule with no label, as the create door applies it to an action without the label. Before, they took any spendable change of the basket whatever its transaction's status. The signatures are unchanged; no door calls them (`src/storage/sqlx/public_received_rule_tests.rs`).

### Fixed

- `Wallet::internalize_action` checks a received AtomicBEEF itself, before storage is called, unless its storage says its own door checks it in the wallet's process (`WalletStorageProvider::checks_received_beef_in_process`, a new provided method whose default is false). The wallet checks for a `StorageClient`, for a `WalletStorageManager` whose active store is one, and for a storage type of the host's own unless it answers true; `StorageSqlx` answers true and a `WalletStorageManager` answers for its active store, so a wallet on a local store, directly or through a manager, leaves the check to the store's door, as in 0.13.4. The check is one, the storage door's, at either door: the bytes, the AtomicBEEF's subject, the structure, then a chain tracker, then every transaction whole, then every merkle root, with the same texts. The wallet door asks its services' tracker (`WalletServices::get_chain_tracker`) and runs where the store's door would, after the wallet's own checks of the request, as the reference's wallet verifies a BEEF before its storage is called. Before, a wallet on a storage that is not local asked no tracker and the roots were checked only by that storage, outside the wallet's process. One `internalizeAction` on a local store, directly or through a manager, reads one tracker once: the tracker installed on the store (`StorageSqlx::set_chain_tracker`) when there is one, else the services' (`tests/internalize_wallet_root_check_tests.rs`, `tests/internalize_manager_tracker_reads_tests.rs`, `tests/internalize_received_beef_texts_tests.rs`).
- `internalizeAction` refuses an AtomicBEEF that carries a transaction by txid alone (a transaction the BEEF names by its id without its bytes), at both doors, whether or not the store holds that transaction, as the reference's wallet and storage do, before any row is written. Before, on a local store, such an entry beside a BUMP proving its txid was admitted: the payment, its output and a proof request were stored and the balance counted it. A BEEF that carries every ancestor whole is admitted as before. `createAction`'s reading of its own input BEEF is unchanged: with `trustSelf: 'known'` an entry by txid alone that the store holds is still read from the store.

### Hosts

- **The label.** An action that may take a received coin whose transaction has no proof yet names the rule with the label `underReceivedRule` in `CreateActionArgs::labels`; the label is stored on the action as any label is. A host that offers a pending received coin under its own gate passes the label where it admits one. Past what the selection may take, an action without the label answers `wallet error: Insufficient funds: need <n>, have <m>` (`<m>`: the wallet's own change and the received coins whose transaction has a proof).
- **Where the rule runs.** Read the rule as the local store's selection: `StorageSqlx` applies it. A wallet whose storage is a storage client (`StorageClient`) has its coins selected by the storage server it calls, by that server's rule.
- **The rows it reaches.** Expect a wallet payment `internalizeAction` stored, as a new row or as a merge over a held output, to be held until its transaction is `completed`. A payment merged over a held output before 0.13.3 kept the purpose its row held, so it is selected as that row was (as the wallet's own change, unless the row held `receive`). A row restored by 0.13.3's procedure or by 0.13.4's is stored as a received coin, so until its transaction is completed an action selects it only under the label (`own_change_restored_by_internalizing_it_again_is_a_received_coin`). The storage's public allocator and its count hold it as an action without the label does.
- **Synced coins.** Know what each source sends, since a synced coin is stored as its source says. A source that runs this change sends the row's purpose, so a received coin is held in the store it was synced into as in its source. A source built on the reference stores a received payment with purpose `change` (ts-stack 4d0ea63c8, `storage/methods/internalizeAction.ts:781` for a new payment and `:803` for a merge), so a coin synced from it is selected as the wallet's own change. A source that does not send the two columns (0.13.4 and earlier) has its coins inserted with purpose `''` and selected as the wallet's own change, so the rule holds a synced coin only when its source runs this change; a newer row from such a source leaves the purpose this store holds.
- **A store synced before this release.** Expect every output such a store synced to be held as `provided_by` `you`, purpose `change`, so a received coin among them is selected as the wallet's own change is until its transaction is `completed`. Nothing in such a row tells the two apart with certainty: both carry `change = 1` and their derivation; a payment carries its sender's identity key where the wallet's own change carries none, but a payment internalized with an empty sender (as a restored row is) carries none either. A second sync from the same source leaves such a row as it is unless the source row is newer, since sync updates a row only then (`a_row_an_earlier_sync_stored_as_change_is_left_so_by_a_second_sync`); a newer source row that carries purpose `receive` makes it a received coin (`a_newer_received_coin_synced_over_a_change_row_is_a_received_coin_there`).
- **The remedy.** A host that wants the rule over such a store syncs a fresh store from its source, after both run this release. It holds a coin as received only where the source still holds the row as a received coin (purpose `receive`), and a fresh store lacks any row the synced store made by itself (an action it created, a payment it took in, while it was the active store).
- **A correction of 0.13.4's section.** Its entry on a repeated `outputIndex` says the reference, on a new transaction, broadcasts the transaction where its proof request was new. At the reference commit read (ts-stack 4d0ea63c8) that test is never true: `newInternalize` (`storage/methods/internalizeAction.ts`, 661 to 697) replaces its result with `StorageProvider.getProvenOrReq`'s (`StorageProvider.ts`, 1052 to 1070), which returns no `isNew`, so the reference posts nothing at that door.
- **Which storages the wallet checks for.** Expect a wallet on a storage client, on a manager whose active store is one, or on a storage type of your own to check every received BEEF itself, with its services' tracker, before storage is called; expect a wallet on a local store, directly or through a manager, to leave the check to the store's door, which reads the store's own tracker when one is installed, else the services'. The wallet door's texts are the store door's, quoted whole as they print through the `WalletInterface`, each read from a run: `wallet error: Invalid BEEF at byte <n>: <kind>` (for a wallet payment with malformed bytes the wallet reads the subject ahead of that, and answers `wallet error: Cannot read the BEEF's subject transaction to check payment outputs: <the parse error>` at either door), `wallet error: Validation error: BEEF structure is invalid`, `wallet error: Validation error: Invalid merkle root <root> at height <height>`, `wallet error: Validation error: ChainTracker verification failed at height <height>: <fault>`, and with no tracker on the services `wallet error: Validation error: No chain tracker is available to verify the BEEF: install one on the storage or configure the services' chain tracker`, which `ServicesOptions::with_chaintracks_url` ends (`ServicesOptions::mainnet()` and `testnet()` set none). A tracker installed on a store reaches a wallet on that store and a wallet on a manager over it, never a wallet on a storage client.
- **A storage type of your own.** Answer `checks_received_beef_in_process` true only when your `internalize_action` runs that check in the wallet's process before anything is stored, as a `StorageSqlx` you forward to does; the default, false, has the wallet check, so a type that forwards to a store outside the process and overrides nothing is checked at the wallet door. `is_storage_provider` and its answers are unchanged and do not decide this.
- **An entry carried by txid alone.** Build a payment's BEEF with each ancestor whole, with its proof. An entry a BUMP of the BEEF proves answers `wallet error: Validation error: The tx parameter must be valid AtomicBEEF: transaction <txid> is carried by txid alone`, at either door; nothing is written and the balance does not move. An entry no BUMP proves was and is refused earlier, as an invalid BEEF: `wallet error: Validation error: BEEF structure is invalid`. A caller that asks `createAction` for `knownTxids` gets a BEEF that carries those ancestors by txid alone, which a payee's `internalizeAction` refuses.
- **Flows that post and then internalize.** A host whose own flows post a transaction and then internalize it, with no tracker on the store or the services, has those flows refused at `internalizeAction`: give it a tracker before it runs them.

## [0.13.4] - 2026-11-17

The stable line's patch of 2026-11-17, recorded here as `main` has it (the sync of `main` into `beta` after a stable patch, RELEASING.md); the section below is main's, verbatim. On this line the same door rows arrive through this line's own change (#831), with its own entries above.

From this release `internalizeAction` checks a BEEF's merkle roots every time, so a wallet with no chain tracker on its storage (`StorageSqlx::set_chain_tracker`) and none on its services (`ServicesOptions::with_chaintracks_url`; `ServicesOptions::mainnet()` and `testnet()` set none, and a `bhs_url` alone gives none) has every `internalizeAction` refused with `wallet error: Validation error: No chain tracker is available to verify the BEEF: install one on the storage or configure the services' chain tracker`, until the host gives it one. The release is the `internalizeAction` door read whole against the reference: the roots checked with the storage's tracker or the services', a configured permissions manager asked for each basket insertion's basket with `admin` and `p ` baskets and labels refused, a payment merged over a spent output left spent, an empty `outputs` and a repeated `outputIndex` refused, a payment with an empty derivation part or a sender that is neither empty nor a compressed key refused at the storage door, and an empty sender stored as no sender so the coin signs. The bsv-rs requirement is unchanged at "0.8.11".

### Security

- The `WalletPermissionsManager` of the 0.13 line does not run every permission check the reference's manager runs on every wallet call. From this release `internalizeAction` asks it for the basket insertion permission of each basket insertion's basket and refuses basket and label names starting with `admin` or `p `; the manager's other calls are as they were. A host must not rely on the 0.13 manager to isolate one originator from another. The 0.14 line carries the manager's work against the reference.

### Fixed

- `internalizeAction` always verifies the AtomicBEEF's merkle roots before anything is stored, as the reference's `validateAtomicBeef` does: with the storage's own chain tracker when the host installed one (as before), else with the services' chain tracker (the services `Wallet::new` hands the storage); with neither the request is refused. Before, the door verified the roots only with a tracker on the storage, which `Wallet::new` never installs. From this release a wallet whose storage has no tracker and whose services have none has every `internalizeAction` refused: `ServicesOptions::mainnet()` and `testnet()` set no `chaintracks_url`, and a `bhs_url` alone gives no tracker. The host ends it with `ServicesOptions::with_chaintracks_url` or with `StorageSqlx::set_chain_tracker`. A proof is still stored only with the storage's own tracker. The check is the storage door's: a wallet whose storage is a `StorageClient` has its BEEFs checked by the storage server it calls, with that server's tracker (a server built on this crate checks from this release) (`tests/internalize_root_check_tests.rs`).
- With a permissions manager configured, `Wallet::internalize_action` asks it for the insertion permission of each basket insertion's basket (the check `createAction` makes for its output baskets), refuses a basket whose name starts with `admin`, and refuses an action label whose name starts with `admin`, to every originator but the admin originator, before anything is stored. Before, the manager was not asked. With a manager, a basket insertion's basket or an action label whose name starts with `p ` (a name of a permission module's scheme, `p <scheme> ...`) is refused to every originator but the admin originator before anything is stored: with no module of that scheme registered, with the reference's texts (the reference refuses the admin originator such a name too; this line admits the admin originator as 0.13.3 did); with one registered, as admin-only, which is stricter than the reference (the reference hands the request to the module; this line has no module path for these names). Before, such a basket was asked for as any other basket and such a label was admitted. This line's manager has no label permission grant and none is added. With no manager nothing changes (`tests/internalize_permission_tests.rs`).
- A wallet payment merged over an output the wallet already holds leaves `spendable` and `spent_by` as the row holds them, as the reference's `mergeWalletPaymentForOutput` does. Before, the merge wrote `spendable = 1`. An unspent output named by a payment becomes managed change as before (`tests/internalize_spent_merge_tests.rs`).
- `internalizeAction` with an empty `outputs` list is refused at both doors before anything is stored or broadcast, as the reference's `validateInternalizeActionArgs` refuses it. Before, the transaction was recorded and broadcast with no output stored (`tests/internalize_no_outputs_tests.rs`).
- A request whose `outputs` name one `outputIndex` more than once is refused at both doors before anything is written or broadcast, whatever the protocols, on a new transaction and on the merge path alike, with `The outputs parameter must be unique outputIndex values`. The reference fails every such request: with that sentence for a payment and an insertion of an output it holds (`linkExistingOutputs`), with a store error from the outputs table's unique key for every other pair (on a transaction it holds nothing is written; on a new transaction the error comes only after the transaction was recorded, with its proven-transaction row where the BEEF carried a proof and its proof request where it did not, the inputs it spends marked spent and, where that proof request was new, the transaction broadcast); this port answers the sentence for every pair, before anything is recorded or broadcast. The check reads the request alone and comes ahead of the door's other refusals (the BEEF's parse, its roots, the tracker, an index out of range), so a request that repeats an index answers this sentence whatever else it carries. Before, on a new transaction each pair was refused with the store's unique-key error and nothing kept, and on a transaction the wallet holds each pair was admitted (two payments answered a `satoshis` of twice the output: 19000 for a 9500 output) (`tests/internalize_output_index_tests.rs`).
- The storage door (`internalize_action` of `StorageSqlx`, so of `WalletStorageManager` and of a storage server built on this crate) refuses a wallet payment whose derivation prefix or suffix is empty, as the wallet door already does, before anything is written. Before, it wrote a change `P2PKH` row with the empty part. An empty sender identity key is admitted at both doors (`tests/internalize_payment_derivation_tests.rs`).
- A wallet payment whose sender identity key is empty (the wallet itself) is stored with no sender identity key, at a new row and at a merge over a held output, as the wallet's own change rows are. Before, the row held an empty string, and every `createAction` or `signAction` whose transaction spends that coin answered `wallet error: Signing failed: Validation error: Invalid sender key: invalid public key: Invalid public key encoding: elliptic curve point encoding error. Transaction aborted and UTXOs released.` The door's comparison is unchanged: an empty sender derives for the wallet itself (`a_self_payment_with_an_empty_sender_is_stored_with_no_sender_and_signs`, `tests/internalize_sender_spend_tests.rs`).
- The signer reads a row's sender identity key in one place for both `createAction` and `signAction`: no key, or an empty string, derives for the wallet itself; any other value is parsed as a public key and refused as before when it does not parse. A row an earlier release wrote with an empty sender is now selected and signed with no step by the host (`a_row_holding_an_empty_sender_signs`).
- The storage door refuses a wallet payment whose sender identity key is neither empty nor a compressed public key, with its validation error, before anything is written. Before, it wrote the value to the row as given. Through the wallet door, a sender that is not a point is refused by the wallet door's own parse as before, and an uncompressed public key, which that parse takes and which derives the coin's key, now reaches the storage door's refusal: `wallet error: Validation error: Wallet payment outputs require a sender_identity_key that is empty or a compressed public key`. Before, the wallet door admitted it and the row held the uncompressed key. The reference refuses it at both doors (`validatePublicKey`, 66 hex characters of a compressed key) (`the_storage_door_refuses_a_sender_that_is_not_a_key`).

### Hosts

The texts below are quoted whole as they print through the `WalletInterface`, each read from a run. At the wallet door every text carries `wallet error: `; the storage door's validation errors carry `Validation error: `, and a storage door text reached through the wallet carries both.

- a BEEF root the tracker refutes (the text of earlier releases, now reached through a wallet built with `Wallet::new`): `wallet error: Validation error: Invalid merkle root <root> at height <height>`.
- no chain tracker on the storage and none in the services (`Services` with no `chaintracks_url`): `wallet error: Validation error: No chain tracker is available to verify the BEEF: install one on the storage or configure the services' chain tracker` (at the storage door, `Validation error: No chain tracker is available to verify the BEEF: install one on the storage or configure the services' chain tracker`).
- a basket insertion's basket with no grant: the manager's refusal, the same text `createAction` prints for that basket; with no request handler, `wallet error: Access denied: No permission request handler registered. Cannot request user consent.`
- a basket whose name starts with `admin`: `wallet error: Access denied: Basket "admin vault" is admin-only.` (the basket's name quoted).
- a label whose name starts with `admin`: `wallet error: Access denied: Label "admin secret" is admin-only.` (the label quoted).
- a basket or a label whose name starts with `p `, no module of its scheme registered: `wallet error: Access denied: Unsupported P-basket scheme: p <scheme>`, `wallet error: Access denied: Unsupported P-label scheme: p <scheme>`, and for a label with no scheme or no payload `wallet error: Access denied: Invalid P-label format: <label>`; a module of its scheme registered: `wallet error: Access denied: Basket "p btms" is admin-only.`, `wallet error: Access denied: Label "p btms token1" is admin-only.` (the name quoted).
- no outputs: `wallet error: The outputs parameter must be at least one output to internalize from the transaction` (at the storage door, `Validation error: The outputs parameter must be at least one output to internalize from the transaction`).
- one `outputIndex` named more than once: `wallet error: Validation error: The outputs parameter must be unique outputIndex values` (at the storage door, `Validation error: The outputs parameter must be unique outputIndex values`). On a new transaction the answer before was the store's: `wallet error: SQLx error: error returned from database: (code: 2067) UNIQUE constraint failed: outputs.transaction_id, outputs.vout, outputs.user_id`.
- at the storage door, a wallet payment with an empty derivation prefix or suffix: `Validation error: Wallet payment outputs require non-empty derivation_prefix and derivation_suffix` (the wallet door's text is unchanged: `wallet error: Wallet payment outputs require non-empty derivation_prefix and derivation_suffix`).
- at the storage door, a wallet payment whose sender identity key is neither empty nor a compressed public key: `Validation error: Wallet payment outputs require a sender_identity_key that is empty or a compressed public key` (through the wallet, an uncompressed public key: `wallet error: Validation error: Wallet payment outputs require a sender_identity_key that is empty or a compressed public key`; a value that is not a point keeps the wallet door's text: `wallet error: Invalid sender_identity_key: <the parse error>`, for example `wallet error: Invalid sender_identity_key: invalid public key: Point not on curve`).

Requests admitted before and refused now: a BEEF whose roots the services' tracker refutes, from a wallet with no tracker on its storage; any BEEF when neither the storage nor the services has a tracker; with a manager, a basket insertion into a basket the originator holds no grant for, into a basket whose name starts with `admin` or `p `, or with a label whose name starts with `admin` or `p `; an empty `outputs`; any two treatments of one output the wallet holds; at the storage door, a payment with an empty derivation part, and a payment whose sender identity key is neither empty nor a compressed public key; at both doors, a payment whose sender identity key is an uncompressed public key. A host that built its wallet with no tracker on its storage has its BEEFs verified with the services' tracker from this release; a host with neither gets the refusal above, and ends it as the opening paragraph of this release says.

Rows written before: a spent output a payment merge made spendable. It holds `spendable = 1` with `spent_by` set and `Wallet::balance` counts it; a host finds it with `SELECT user_id, txid, vout FROM outputs WHERE spendable = 1 AND spent_by IS NOT NULL` (per `user_id` on a storage that serves several users, each user's rows relinquished by that user), and `relinquishOutput` with `basket: "default"` and that outpoint takes it out of the balance (`a_spent_row_an_earlier_merge_made_spendable_is_found_and_relinquished`).

Rows written before: a payment row with an empty derivation written through the storage door. It is a change row in the default basket that the balance counts and coin selection takes, and a transaction spending it cannot be signed; a host finds it with `SELECT txid, vout FROM outputs WHERE change = 1 AND (derivation_prefix = '' OR derivation_suffix = '')`, and `relinquishOutput` with `basket: "default"` and that outpoint takes it out of the balance and out of coin selection (`a_change_row_with_an_empty_derivation_is_found_and_relinquished`).

Restoring the wallet's own change that an earlier release reclassified as a basket insertion (a `custom` row, not change, with its derivation prefix, suffix and sender identity key cleared): internalize the transaction again with that output as a wallet payment naming the derivation prefix and suffix the row held and, as the sender identity key, the wallet's own identity key. That is what the reference's hosts give, the reference refuses an empty sender, and it is the same derivation (the wallet itself as counterparty). The row becomes change again, the balance counts it, and a `createAction` that selects it signs; the test checks the unlocking script against the coin's `P2PKH` (`own_change_restored_with_the_wallets_identity_key_signs`). From this release an empty sender also works on this crate: the row is stored with no sender and signs the same way (`own_change_restored_with_an_empty_sender_signs`, with `createAction` and with a deferred `signAction`).

Restoring a received wallet payment reclassified the same way: the derivation prefix, the suffix AND the sender identity key the row held (the payer's key). With the prefix and suffix and an empty sender the door derives another key and refuses with `wallet error: Derivation mismatch for output <n>: derived <hash> != script <hash>`; with the sender the row is change again and a spend that selects it signs (`a_reclassified_received_payment_restored_with_its_sender_signs`).

A host that applied 0.13.3's own-change restore with an empty sender on 0.13.3: the restore answered accepted, the row is change in the default basket with an empty string as its sender identity key, and the balance counts it. On 0.13.3 every `createAction` whose transaction spends that coin answers the `Invalid sender key` text above. With `signAndProcess` nothing is written: the coin stays spendable and unreserved, and the next `createAction` selects it again and fails the same way. With a deferred action, `signAction` fails the same way, the action is left `failed` with the coin released, and `abortAction` on it answers `wallet error: Invalid transaction status: cannot abort action: action with status 'failed' cannot be aborted`. A wallet payment of the wallet's own key internalized with an empty sender holds the same row and answers the same. From this release such a coin signs with no further step by the host (`a_row_holding_an_empty_sender_signs`).

Correction of 0.13.3's Hosts section: its restore of the wallet's own change with an empty sender identity key was not run through a spend; on 0.13.3 the restored coin cannot be signed (above). Give the wallet's own identity key as the sender, or restore on this release.

## [0.13.3] - 2026-11-17

The stable line's patch of 2026-11-17, recorded here as `main` has it (the sync of `main` into `beta` after a stable patch, RELEASING.md); the section below is main's, verbatim. On this line the same basket insertion rules arrive through this line's own change (#823), with its own entries above.

A patch on the stable line: `internalizeAction`'s basket insertion takes the reference's rules. No public signature of this crate moves, and the bsv-rs requirement stays at "0.8.11" (no 0.8.12 is published).

### Fixed

- `internalizeAction` refuses a basket insertion that names the default basket, in every spelling the reference's validator trims and lowercases to `default` (`Default`, `DEFAULT`, ` default `, a leading U+FEFF and so on), at the wallet door (`Wallet::internalize_action`) and at the storage door (`internalize_action` of `StorageSqlx`, so of `WalletStorageManager` and of a storage server built on this crate), before any output row is written and before any basket is created, as the reference's `setupBasketInsertionForOutput` and `getBasket` do. Only an output whose protocol is `basket insertion` is read: a wallet payment carrying a stray insertion remittance that names `default` is stored as change, as 0.13.2 stored it. Before, the basket name was matched byte for byte: a request naming exactly `default` wrote the output into the default basket under whatever script the transaction carried, counted in `Wallet::balance`, and every other spelling created a basket of that spelling (`tests/internalize_insertion_tests.rs`).
- On the merge path (the transaction is already in the wallet), a basket insertion naming an output that is wallet-managed change (a change output of an action the wallet made, a wallet payment it internalized, or an output a wallet payment merge made change) is refused, as the reference's `validateBasketMerges` refuses it. Before, the row was rewritten as a custom output: `change` cleared, its derivation prefix, suffix and sender identity key set to NULL, and its value taken off the balance. Wallet-managed change here is a `P2PKH` change row with a non-empty derivation prefix and suffix, whatever its `provided_by` and `purpose`; the reference also requires `providedBy` `storage` and `purpose` `change`.
- A wallet payment merged over an output the wallet already holds writes `provided_by` `storage` and `purpose` `receive`, the columns a new wallet payment row gets on this line (the reference's `mergeWalletPaymentForOutput` writes `storage` and `change`). Before, the row kept the `provided_by` and `purpose` it had.
- On the merge path, a basket insertion naming an output that sits in an application basket is admitted only when it names that same basket, as the reference's `validateBasketMerges` has it; the named basket is read without being created. An output in no basket, or in the default basket without being wallet-managed change, may still be swept into a named basket (the reference's legacy-recovery state). Before, the output moved into the named basket, which was created if absent.

### Hosts

The texts below are quoted whole as they print through the `WalletInterface`, each read from a run (`tests/internalize_insertion_tests.rs`). At the storage door each prints without the `wallet error: ` prefix and with `Validation error: `; at the wallet door the default-basket text carries no `Validation error: `, the two merge texts carry it after `wallet error: `.

- a basket insertion naming the default basket: `wallet error: The insertionRemittance.basket parameter must be a non-default basket` (at the storage door, `Validation error: The insertionRemittance.basket parameter must be a non-default basket`).
- a basket insertion over an output that is wallet-managed change: `wallet error: Validation error: The outputs parameter must be output <n> is wallet-managed change and cannot be reclassified as a basket insertion`.
- a basket insertion over an output in another application basket: `wallet error: Validation error: The outputs parameter must be output <n> is already assigned to a different basket and cannot be reclassified as a basket insertion into <basket>`.

A host flow that was admitted and is now refused: inserting into `default`; naming a received wallet payment or the wallet's own change by a basket insertion to file it in an application basket; moving an output from one application basket to another by internalizing its transaction again. The reference refuses each. This crate also refuses a basket insertion over a `P2PKH` change row with a full derivation whose `provided_by` is not `storage` or whose `purpose` is neither `change` nor `receive` (a row a wallet payment merge wrote before 0.13.3, or a change row a sync from another storage inserted, which carries `provided_by` `you`), where the reference would sweep it: this line's coin selection takes that row as change and signs with its derivation.

Rows written before: an output an earlier release inserted into the default basket. It is a `custom` row, not change, in the default basket: `listOutputs` with `basket: "default"` lists its `outpoint` (the txid internalized with a basket insertion naming `default`, and the output's index) beside the wallet's change, the entry itself carrying nothing that tells them apart, and `Wallet::balance` counts it; `createAction` does not select it as change. Internalizing the same transaction again with a basket insertion of that output into a named basket moves it there (the legacy-recovery sweep above), and `relinquishOutput` with `basket: "default"` and that `outpoint` takes it out of the basket; after either, the default basket no longer lists it and the balance no longer counts it (`an_output_inserted_into_the_default_basket_leaves_it_by_a_sweep_or_a_relinquish`).

Rows written before: a change row an earlier release reclassified as a basket insertion. A host cannot restore it without the derivation the row held: no call of this crate gives that derivation back, so a host restores the coin only from a copy of the row made before (a backup store synchronized before the reclassification), and without one the coin's value is out of the wallet's reach until its derivation is found. The row is a `custom` row in the named basket, not change, with no derivation prefix, suffix or sender identity key: the balance does not count it, `createAction` does not select it. Internalizing the same output again as a wallet payment with the derivation prefix and suffix the row held (and an empty sender identity key, the wallet's own change being derived for itself) makes it change again with that derivation and returns it to the balance; any other derivation is refused with `wallet error: Derivation mismatch for output <n>: derived <hash> != script <hash>` (`a_change_row_whose_derivation_was_cleared_returns_only_with_its_derivation`).

## [0.13.2] - 2026-11-17

The stable line's patch of 2026-11-17, recorded here as `main` has it (the sync of `main` into `beta` after a stable patch, RELEASING.md); the section below is main's, verbatim. On this line the bsv-rs requirement is the exact prerelease pin, and the `internalizeAction` rule arrives through this line's own change (#819), with its own entries above.

A security patch on the stable line. The bsv-rs requirement moves from "0.8.0" to "0.8.11", so no build of this crate resolves to a bsv-rs release that a published bsv-rs advisory names: 0.8.11 closes eighteen (Security, below). GHSA-82g9-h6jw-r99f has no patched version; this crate is not affected by it, since nothing in it reads Extended Format bytes with `Transaction::from_ef` or `from_hex_ef` (it only writes them). A fresh resolve of 0.13.1 already takes 0.8.11; this release makes the floor binding, for a lock that holds an older bsv-rs and for a dependent that resolves this crate's requirement. No public signature of this crate moves.

### Security

- [GHSA-cwxv-4866-5gq2](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-cwxv-4866-5gq2) (critical): Shamir backup share recovery. This crate does not call it.
- [GHSA-j8hr-pjhm-6h27](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-j8hr-pjhm-6h27) (high): transaction readers that kept trailing bytes, and BEEF verdicts on a raw entry that is not a transaction. This crate reads provider and caller transaction bytes with `Transaction::from_binary` and judges BEEFs with `verify_valid`; the provider readers already refused a raw transaction whose bytes do not hash to the asked txid, and every BEEF it judges is parsed by `Beef::from_binary`, which already refused trailing bytes, so no answer moves for a host.
- [GHSA-gvmh-f5gf-5vjj](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-gvmh-f5gf-5vjj) (high): memory exhaustion while linking a BEEF. This crate links an overlay host's answer (the SLAP host and certificate lookups); 0.8.11 bounds that work at 16 MiB. `internalizeAction`'s payment derivation check reads the AtomicBEEF's subject without linking (Fixed, below), and the storage doors that read a BEEF (`internalizeAction`, `createAction`) do not link, so the bound refuses none of the wallet's own work (`tests/beef_link_budget_tests.rs`, `tests/internalize_payment_subject_tests.rs`).
- [GHSA-h4m7-c6p8-725m](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-h4m7-c6p8-725m) (high): script verdicts on coins created before Genesis. This crate runs no script verdict door.
- [GHSA-w6jf-m9c7-6599](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-w6jf-m9c7-6599) (high): registry resolves returned unsigned definitions. This crate does not call them.
- [GHSA-89w7-x33x-6m9c](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-89w7-x33x-6m9c) (high): the KVStore interpreter returned unsigned tokens. This crate does not call it.
- [GHSA-mj2m-jxgv-r446](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-mj2m-jxgv-r446) (high): the KVStore legacy signature check answered true for every token. This crate does not call it.
- [GHSA-82g9-h6jw-r99f](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-82g9-h6jw-r99f) (high, no patched version): `Transaction::from_ef` and `from_hex_ef` allocate without a bound over the transaction. Not affected: this crate writes Extended Format bytes for ARC and Arcade and never reads them outside its tests, which read bytes they wrote. A host that reads Extended Format bytes from a party it does not trust calls `from_ef_bounded` itself.
- [GHSA-cgp9-rj5h-jxw6](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-cgp9-rj5h-jxw6) (medium): the authenticated HTTP transport's readers dropped trailing bytes. `StorageClient` (feature `remote`) reads a storage server's response through `HttpResponse::from_payload`; a response with bytes after the message is now refused (Hosts, below).
- [GHSA-9c8r-76f3-m426](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-9c8r-76f3-m426) (medium): `Signature::from_der` read malformed encodings as a valid signature. `verifySignature`, the storage client's response signature check and certificate issuance's certifier check now refuse them (Hosts, below).
- [GHSA-gg5p-wgff-v3hr](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-gg5p-wgff-v3hr) (medium): `Transaction::to_beef` wrote a BEEF that ended with another transaction. This crate does not call it.
- [GHSA-84xq-3662-pvx5](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-84xq-3662-pvx5) (medium): `Transaction::from_json` held a malformed input txid. This crate does not call it.
- [GHSA-vmgj-w2jr-c52x](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-vmgj-w2jr-c52x) (medium): script template classifiers accepted non-minimal pushes. This crate does not call them; its own P2PKH checks compare the 25 bytes exactly.
- [GHSA-fr33-7jw7-mwwh](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-fr33-7jw7-mwwh) (medium): the default script mode skipped a P2SH coin's redeem script. This crate runs no script verdict door.
- [GHSA-x3m6-jp5x-236c](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-x3m6-jp5x-236c) (medium): BIP-276 decoding and identity key abbreviation panicked on multi-byte text. This crate does not call them.
- [GHSA-67vc-6c8g-7x48](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-67vc-6c8g-7x48) (low): `sighash::parse_transaction` dropped trailing bytes. This crate does not call it.
- [GHSA-qhj8-j8mj-9cgc](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-qhj8-j8mj-9cgc) (low): bsv-rs's WhatsOnChain and ARC broadcasters reported the service's text as the txid. This crate broadcasts through its own providers, not those.
- [GHSA-crr5-gh8p-q2h2](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-crr5-gh8p-q2h2) (low): `LivePolicy::refresh` panicked on a zero fee-policy size. This crate does not call it.
- [GHSA-4mcm-g5xq-jv3r](https://github.com/Calhooon/bsv-rs/security/advisories/GHSA-4mcm-g5xq-jv3r) (low): KVStore token signatures did not bind the key. This crate does not call the KVStore.

### Fixed

- `Wallet::internalize_action`'s BRC-29 derivation check on a wallet payment output reads the AtomicBEEF's subject transaction with `Transaction::from_beef_subject`, which parses the BEEF and links none of its ancestry, so the check runs whatever the ancestry's size or shape: a subject sweeping more outputs of one parent than bsv-rs 0.8.11's link budget takes is checked like any other, and a payment output whose script does not pay the derived key is refused with the `Derivation mismatch` text. A BEEF carrying a payment output whose subject cannot be read is refused before anything is stored (`tests/internalize_payment_subject_tests.rs`).
- `Wallet::internalize_action` admits an output that carries a payment remittance only when its locking script is the P2PKH of the key its remittance derives, byte for byte, whatever the script's shape, as the reference's `internalizeAction` requires (`setupWalletPaymentForOutput`). The rule holds every output that carries a payment remittance, whatever its protocol: a wallet payment, and a basket insertion that carries one too. A 25-byte P2PKH paying another key keeps the `Derivation mismatch` text; a script of any other shape (a P2PK lock of the derived key, an OP_RETURN script, the derived key's P2PKH with bytes after it, an empty script) is refused with the reference's sentence, and nothing is stored. A basket insertion with no payment remittance is not held to the rule (`tests/internalize_payment_lock_tests.rs`).

### Hosts

Most refusals a `Wallet` answers through the `WalletInterface` print with bsv-rs's `Error::WalletError` prefix, `wallet error: `; `verifySignature`'s refusal is bsv-rs's own signature error and prints without it. The texts below are quoted whole as they print, each read from a run.

Answers that move with bsv-rs 0.8.11. Each was an acceptance on bsv-rs 0.8.3 (the version the 0.13.1 crate file's lock holds) and is a refusal on 0.8.11:

- `StorageClient` given a storage server response with one byte after the message: `Storage error: Failed to parse response: authentication error: Authenticated response contains trailing bytes.` from the `StorageClient` call, and the same text after `wallet error: ` through a `Wallet` over it (0.8.3 read the message and dropped the byte).
- `verifySignature` given a valid DER signature followed by one byte: `invalid signature: Signature DER invalid` (0.8.3 answered `valid: true`). The storage client's check of a server's response signature answers the same refusal as `Access denied: Signature verification failed: invalid signature: Signature DER invalid`, and the same text after `wallet error: ` through a `Wallet`.
- `acquireCertificate` by issuance given a certificate whose certifier signature carries one byte after it: `wallet error: Validation error: Failed to verify certificate signature: invalid signature: Signature DER invalid` (0.8.3 answered the signature valid).
- By reading and by the linking door's own run (`tests/beef_link_budget_tests.rs`), not driven through the lookup: an overlay SLAP host or certificate whose BEEF re-materializes more than 16 MiB while linking is skipped, as an unparseable answer was; an honest answer of that size sweeps more than about 702 P2PKH outputs of one parent.

Answers that move with this crate's own change. `Wallet::internalize_action` with an output that carries a payment remittance, read from a run on 0.13.2 and on 0.13.1:

- bytes that are not a BEEF (`deadbeef`): `wallet error: Cannot read the BEEF's subject transaction to check payment outputs: BEEF error: Invalid BEEF version: 0xEFBEADDE` (on 0.13.1, `wallet error: Invalid BEEF at byte 0: BadVersion`). A refusal on both.
- an AtomicBEEF naming a subject it does not carry: `wallet error: Cannot read the BEEF's subject transaction to check payment outputs: transaction error: Transaction <txid> not found in BEEF` (on 0.13.1, `wallet error: Validation error: BEEF structure is invalid`). A refusal on both.
- a payment output in a subject that sweeps more outputs of one parent than the link budget takes, whose script does not pay the derived key: `wallet error: Derivation mismatch for output <n>: derived <hash> != script <hash>`; on 0.13.1 that output was stored. A payment output that does pay the derived key is stored as before. On 0.13.1 such an output sits in the default basket as change whose script is not the P2PKH of the derived key: see the remedy below.
- a payment output whose locking script is not a 25-byte P2PKH and is not the P2PKH of the derived key: `wallet error: The paymentRemittance parameter must be locked by script conforming to BRC-29`; on 0.13.1 it was admitted and stored, in the default basket as change whose script is not the P2PKH the wallet signs its change for: see the remedy below.
- a basket insertion output that also carries a payment remittance is held to the same rule and answers the same two texts; on 0.13.1 one whose script was not a 25-byte P2PKH was stored (read from a run with an OP_RETURN script).

The remedy for an output 0.13.1 admitted that way. Storage holds it as change of the default basket (`change = 1`, `spendable = 1`), the rows `createAction`'s change selection takes, so a later `createAction` that needs change can select it as an input, though its script is not the P2PKH of the derived key that the wallet's own change is locked by. `listOutputs` with `basket: "default"` lists it: its `outpoint` is the txid `internalizeAction` admitted and the output's index. `relinquishOutput` with `basket: "default"` and that `outpoint` takes it out of the basket, and from then on `createAction` does not select it (`tests/internalize_payment_lock_tests.rs`, `a_payment_output_not_the_derived_p2pkh_leaves_change_when_relinquished`: before the relinquish the storage `createAction` selects that outpoint as its one input; after it, the same call answers `Insufficient funds: need 1005, have 0`).

### CI

- `bench.yml`, `dependents.yml` and `fuzz.yml` are registered on main as copies of
  beta's (GitHub lists a dispatchable workflow from the default branch alone,
  the lesson of #153), so `gh workflow run Bench|Dependents|Fuzz --ref beta`
  dispatches them against beta; they measure the programme's line, not main.
- A push to `main` runs exactly the required set, the same as a pull request
  (the owner's word of 2026-10-27, through the stack keeper). Coverage and the
  full OS and toolchain matrix left `ci.yml` for the dispatched `coverage.yml`
  and `matrix.yml`, run once before a tag and never on a push; the README
  carries their badges beside CI's; `nightly-mutants.yml` is `mutants.yml`
  (`Mutants`). A cancelled push run is never a red. The required contexts are
  unchanged.

## [0.13.1] - 2026-10-25

A quick fix release on the stable line: the mock's spender setter for bsv-wallet-cli, the two #96 corrections to the 0.13.0 ladder, the #161 review-pass fix that voids a failed transaction's created outputs, and the mutation nightly's workflow file, all below. No other public shape moves.

### CI

- `.github/workflows/nightly-mutants.yml` lives on `main` so GitHub registers it (#153, #154); its schedule is off and it runs on manual dispatch only, after two dispatches showed sixteen shards running past the 330 minute job limit with no scores (#157); #159 reshapes the run. `docs/MUTANTS.md` records the measurement.

### Added

- `MockWalletServicesBuilder::is_utxo_with_spender_response(MockResponse<(UtxoVerdict, Option<BoundSpender>)>)` and `MockWalletServices::set_is_utxo_with_spender_response` (the same, on a built mock), for bsv-wallet-cli: the mock's `is_utxo_with_spender` answers the set response, so a host can test a bound spender against the mock (an error answers `Unknown` and no spender; a `Sequence` is consumed by this call's own count). Every call is recorded in `call_history` as `is_utxo_with_spender`. Unset, it answers as before, `is_utxo`'s verdict and `None` (the trait's default), with that `is_utxo` call recorded beside it; no existing caller's answer moves. Tests: `the_mock_answers_a_set_spender_and_records_the_call`, `the_mock_unset_answers_is_utxos_verdict_and_no_spender`.

### Fixed

- #161: `MonitorStorage::review_status` check 1 now voids the created outputs of the transactions it marks `failed` from an `invalid` request (`spendable = 0`, `spent_by` kept, `updated_at` advanced) in the same `write_tx()`; consumed inputs remain unchanged. Keeping `spent_by` lets check 4 still find and retire live descendants of newly failed roots in the same review pass. This implements `wallet.md:22,117`: a rejected creator's coins are `void`. At `ts-stack@4d0ea63c8`, `packages/wallet/wallet-toolbox/src/storage/methods/reviewStatus.ts:54-61` writes `failed` directly, bypassing `StorageProvider.ts:1090-1099,1164-1170`, but `reviewStatus.ts:93-116` separately voids terminal failed creators' outputs (tested in `test/storage/reviewStatus.test.ts:100-113`). The toolbox was behind that output cleanup; this transition also makes the two writes atomic. Tests: `review_status_voids_created_outputs_of_newly_failed_transactions` (created outputs, preserved spender links, consumed inputs, repeat pass and output-write rollback) and `review_status_newly_failed_root_retires_live_descendant` (descendant retirement and its log in one pass).
- `abort_action` now refuses every `unproven` transaction and any transaction with a stored accepting word (#165), using `Error::InvalidTransactionStatus`. The toolbox was behind the charter: `wallet.md:98`, `tracker.md:25`, and broadcaster B4 (d) and section 6 item 2 refuse abandonment after announcement. The abort reads the request, post history, broadcast memory and tracker word under its write lock, without a header-service or explorer call. The reference at `ts-stack@edf6e03`, `StorageProvider.ts:712-718`, lists `sending` and `unproven` as unabortable; the toolbox retains the finer charter case: a `sending` transaction no instance accepted is still `built` and remains abortable, including when every named instance refused. Descendants of an honoured `sending` abort still retire; their outside inputs wait for monitor rechecks.
- `retire_undeliverable_txid` refuses a transaction with a stored accepting word (#165; the charter's rule, wallet.md:98, tracker.md:25, broadcaster.md B4 (d), the keeper's word of 2026-10-25; the reference's `StorageProvider.ts:712-718` at edf6e03 refuses `sending` and `unproven` outright, the toolbox finer on a `sending` row no instance accepted), the guard `abort_action` uses, with `Error::InvalidTransactionStatus`: it retires only a transaction no instance accepted (a `sending` row whose every named instance refused). The guard is read before the status service is asked (an accepted transaction asks no service) and again inside the one write transaction (`BEGIN IMMEDIATE`) that now writes the retire's request, own outputs and `failed` status, so an acceptance committed during the alive check refuses too. The alive check stays before the lock; the inputs' re-check schedule, broadcast memory and descendants follow the commit. A competitor's checked proof still retires without the guard. Tests: `an_accepted_tx_is_refused_with_nothing_written_and_no_service_asked`, `an_acceptance_committed_during_the_alive_check_refuses_the_retire`.
- `abort_action` and `retire_undeliverable_txid` read the request word `unfail` as an accepting word (#165): the unfail task writes it when a merkle path exists for a failed request, so the transaction is on chain and is refused with `Error::InvalidTransactionStatus`, nothing written, no service asked. The keeper's word (`tracker.md:140`, `wallet.md:32`): the evidence is the proof's presence, not the label, so a stored proof refuses too when the request says `failed` (already read from `proven_txs`, now pinned). Tests: `an_unfail_request_refuses_the_abort_and_the_retire`, `a_failed_request_with_a_stored_proof_refuses_the_abort_and_the_retire`.
- `internalize_action` refuses a basket insertion whose `customInstructions` is over 1000 UTF-8 bytes (#138): `Error::ValidationError("customInstructions length must be at most 1000 bytes, got N")`, raised before the BEEF is read or anything is written, so nothing is stored. Bytes (`str::len`), not characters. BRC-100 wallet/0100.md:867 caps the field at 1000 bytes; divergence 1 of the BRCs recon was ruled conform on 2026-10-24, and the reference's `validateBasketInsertion` bounds it the same way. `createAction` outputs are unchanged: the reference's `validateCreateActionOutput` sets no bound there. Tests: `custom_instructions_over_1000_bytes_is_refused_and_1000_is_stored_whole`, fixtures `internalize_custom_instructions_1001_refused`, `internalize_custom_instructions_1000_stored`.
- `internalize_action` refuses a basket insertion whose `customInstructions` is over 1000 UTF-8 bytes (#138): `Error::ValidationError("Invalid outputs[i].insertionRemittance.customInstructions: must be no more than 1000 bytes, got N")`, raised before the BEEF is read or anything is written, so nothing is stored. Since #143 the door asks bsv-rs's `wallet::validation::validate_internalize_action_args` (bsv-rs #117, 0.9.0-beta.1), which holds the same bound in the same bytes, and wraps its refusal as `ValidationError` in bsv-rs's words, so the two texts cannot drift; the toolbox's own check is gone. Bytes (`str::len`), not characters. BRC-100 wallet/0100.md:867 caps the field at 1000 bytes; divergence 1 of the BRCs recon was ruled conform on 2026-10-24, and the reference's `validateBasketInsertion` bounds it the same way. `createAction` outputs are unchanged: the reference's `validateCreateActionOutput` sets no bound there. Tests: `custom_instructions_over_1000_bytes_is_refused_and_1000_is_stored_whole`, fixtures `internalize_custom_instructions_1001_refused`, `internalize_custom_instructions_1000_stored`.
- The change pick ranks no coin by `LENGTH(input_beef)` and ends every pick on `output_id` (#105, found by bsv-wallet-cli's differential harness, CLI #70): after covering the target, `completed` before `unproven`, and the nearest value, the lower `output_id` wins, as the reference's `allocateChangeInput` ends on `outputId`. A BEEF's length moves by a byte between runs with DER signature lengths, so two coins of equal value and status were spent in a different order on the same keys and chain. Test: `equal_coins_pick_the_lower_output_id_whichever_beef_is_longer`.
- `is_utxo` and `is_utxo_with_spender`: two corrections to the 0.13.0 ladder (#96, found by the cold review of bsv-wallet-cli's re-pin to 0.13.0; the stack keeper's word of 2026-10-23: corrections to the words already written, not a change to the verdict rule). (1) A spender named whose bytes cannot be read (every raw-transaction rung faults or lacks them) or whose bytes do not spend the outpoint is "could not look" for the whole question: the answer is `(Unknown, None)`, logged at `warn` as a spender named that could not be read, where 0.13.0 dropped the name and answered the unspent sets' verdict, so two "unspent" answers came back `(UnspentHint, None)` and a host released the coin. BananaBlocks is still asked after an unreadable WhatsOnChain name, as before, and a spender it binds by its bytes stands. (2) With no header service configured `spend_evidence` returned before any route, so no spender was named; the bytes binding needs no header, so it now runs, and only `confirmed` waits on the header service: a bound spender answers `(SpentHint, Some(BoundSpender { confirmed: false }))`, with no header service as with one that does not answer (that case already answered so, and is now pinned). With no header service a probe now asks `/spent` and the spender's bytes, the routes it asks with one; no proof is fetched without a header service, and no new route or explorer call is added. `is_utxo` is still `is_utxo_with_spender` with the spender dropped. Request counts, both explorers listing the outpoint: bytes faulting, five (two unspent sets, `/spent`, the bytes at WhatsOnChain and at Bitails); bytes of another spend, four; no header service, four and no proof asked; a header service answering 500, four, one proof and one header ask. Fixtures that pinned the old answers now pin the new ones: `a_name_its_bytes_refuse_answers_no_spender` and `a_proven_transaction_that_does_not_name_the_outpoint_is_not_a_spend` answer `Unknown`, `without_a_header_service_no_spend_is_a_fact` (was `..._and_no_spender_is_asked`) asks the spender, and `is_utxo_gives_the_three_answers`' rows where BananaBlocks names a spender no rung holds answer `Unknown`. Tests: `a_named_spender_whose_bytes_fault_answers_unknown`, `a_named_spender_whose_bytes_spend_another_outpoint_answers_unknown`, `without_a_header_service_the_bound_spender_is_named_unconfirmed`, `a_header_service_fault_names_the_bound_spender_unconfirmed`, `is_utxo_is_the_spender_verdict_in_the_scenes_of_96` (every route counted).

## [0.13.0] - 2026-10-23

### Added

- `WalletServices::is_utxo_with_spender(txid, vout, locking_script) -> (UtxoVerdict, Option<BoundSpender>)` and `services::BoundSpender { txid, confirmed }` (#44): `is_utxo`'s verdict with the spender its ladder bound beside it. The spender is the one `spend_evidence` already binds by its own bytes; `confirmed` is `true` when its merkle path met the header service's header (the verdict is `Spent`) and `false` when no proof is held (`SpentHint`); every other verdict, and a name its bytes do not bear out, answers `None`. Same pass, same requests, same verdict: `is_utxo` is this call with the spender dropped. A caller that wanted the spender's name (bsv-wallet-cli's `probe_input_spend`) asked WhatsOnChain's `/tx/{txid}/{vout}/spent` and BananaBlocks' `/txo/{txid}/{vout}`, then read the named spender's bytes, before `is_utxo` asked the same routes again: four to six explorer requests an outpoint. On this call it drops its own step and the probe costs one ladder pass (for a bound spender over the three explorers, four requests: the unspent set, `/txo`, `/spent`, the spender's bytes). Option (b) of the issue, a new method beside `is_utxo`, not a field on `UtxoVerdict::Spent`: the enum is `Copy` and bsv-wallet-cli 0.18.0 matches `Spent` and `SpentHint` as unit patterns (`cleanup_abandoned.rs`), so a field would break it. The trait method has a default body (`None` beside `is_utxo`'s verdict), so other implementors need not write one. No new route or request; the ladder's order, the two-explorer rule, a fault's move to the next rung and every verdict's meaning are unchanged. Tests: `a_proven_spend_answers_its_spender_confirmed`, `an_unproven_bound_spender_answers_its_spender_unconfirmed`, `an_unspent_answers_no_spender`, `a_name_its_bytes_refuse_answers_no_spender`, `the_spender_costs_no_request_beyond_is_utxo` (each route counted, the same four for both calls).

## [0.12.1] - 2026-10-23

### Changed

- The header ladders `get_chain_tip_header` and `get_header_for_height` (chaintracks, then BHS) report the rungs' errors (#47): when no rung gives a header the answer is `<call>: no header service answered (chaintracks: <error>; bhs: <error>)`, naming each configured rung that failed, as `get_height` beside them already kept its last rung's error. `<call>: no header service configured` is answered only when chaintracks and BHS are both unconfigured. Before, both ladders answered "no header service configured" whenever every rung failed, so a caller (the monitor's new-header task, a spend gate's "headers unavailable") read "not configured" for "could not look" and could not tell a timeout from a reset or a 5xx. Each rung's failure is logged at `warn` (it was `debug`); a rung that answers after a failed one logs nothing new. The ladders' order and how often a rung is asked are unchanged. Tests: `header_ladder_tests` (a failing chaintracks with no BHS is its error, nothing configured is "not configured", a failing chaintracks then an answering BHS is the header, both failing names both, an answering chaintracks asks no BHS; for both ladders).

## [0.12.0] - 2026-10-22

BananaBlocks as the third explorer in the services' ladders, and a fault moves to the next rung (bsv-wallet-cli#50). The owner's word of 2026-10-22: each chain scanner has its own rate limits, so when one fails we go to the next; every chain question that leaves our services asks WhatsOnChain, BananaBlocks and Bitails as each other's fallbacks; a negative ("unspent", "absent") needs a second provider's clean answer; "could not look" is never read as "nothing there". Bitails is pruned and retired its per-output spend data, so before this an unspent verdict rested on WhatsOnChain alone. A minor, 0.12.0: a new provider, new `ServicesOptions` methods and field, new `Error` variants (`RateLimited`, `NoExplorerAnswered`; `Error` is `#[non_exhaustive]`), and a new `WalletServices` method with a default body (`get_utxo_leads`).

### Added

- `services::providers::BananaBlocks` (GorillaPool's explorer; mainnet `https://bananablocks.com/api/v1`, testnet `https://test.bananablocks.com/api/v1`, no key), live-probed 2026-10-22 (the endpoints and shapes are in the PR): `get_raw_tx` (`/tx/{txid}/hex`, the bytes must hash to the txid), `get_txo` / `get_spend` (`/txo/{txid}/{vout}`: 200 with `script_pubkey`, whose big-endian sha256 is the output's script hash (a `script_hash` beside it must agree), `spent: false` a clean unspent, `spent: true` with a 64-hex `spent_txid` the spender; a 404, 429, 5xx, malformed body, no script, or a spender that is not 64 hex is a fault), `get_utxo_status` (an outpoint only, and only for the asked script: another script, the empty one included, is a fault), `get_merkle_path` (`/tx/{txid}` then `/tx/{txid}/proof`, a TSC proof whose target is the merkle root; its nodes must fold to that root, and it is handed on with the block hash so the ladder checks it against the header service like every courier's; the probe's proof for block 972169 folds to the root two Chaintracks deployments hold; a 404 at `/tx` is "not indexed", inconclusive, never "not mined"), `get_status_for_txids` (`/tx/{txid}` each).
- `services::providers::RateGate` (`pace.rs`): a 429 is `Error::RateLimited { provider, retry_after_secs }` returned at once, never slept on, and the rung is skipped without a request until its Retry-After passes (seconds or an HTTP date, held to 600 s). A gate is the process's, one per host and key (`RateGate::shared`): a process that builds several `Services` (the daemon builds two per tenant) spends one budget per host, and a 429 one met closes the rung for all. BananaBlocks also paces itself per process with a token bucket: a burst of 30 refilled at 0.5/s, so 60 in the first minute and 30 a minute sustained, under BananaBlocks' 80. WhatsOnChain, BananaBlocks and Bitails each pass one; WhatsOnChain and BananaBlocks expose theirs (`rate_gate()`), Bitails holds its gate privately.
- `Error::RateLimited { provider, retry_after_secs }`; the ladders record it in the call history with code `RATE_LIMITED`, apart from `ERROR`.
- `ServicesOptions::bananablocks_base` (`None` = the chain's default, empty = off), `with_bananablocks_base(url)`, `without_bananablocks()`, `bananablocks_base_for(chain)`. On by default for main and test. `Services::bananablocks` holds the provider.
- `WalletServices::get_utxo_leads(script_hash, output_format) -> Result<UtxoLeads>` (`UtxoLeads { leads: Vec<UtxoLead { txid, vout, satoshis: Option<u64>, listed_by }>, answered, faults, partial }`) and `Error::NoExplorerAnswered { faults }`: discovery, not a verdict. bsv-wallet-cli's `sync` lists a deposit address's outputs to receive the payments it finds, and verifies each by its bytes and its proof against the header service before anything is stored; on this release's rule (an unspent needs two explorers) its `get_utxo_status` call stopped with "could not look" whenever WhatsOnChain or Bitails faulted, and took the first explorer's list only (the CLI review's M1, an availability regression). A listed output is a LEAD: one explorer's list is enough to look, and the union of every explorer's list, keyed by outpoint with `listed_by` naming each explorer that listed it, is the fullest look. WhatsOnChain and Bitails are asked by script hash, BananaBlocks by address (`/address/{address}/utxos`, probed 2026-10-22; no script-hash route) when the script is P2PKH and handed as itself; each through its shared rate gate, a fault recorded and moved past at once (a transient one asked once more in the retry round, a 429 or a deterministic one not); `Err(NoExplorerAnswered)` ("Could not look: no explorer answered: …") only when none answered. A lead is not `UtxoVerdict::UnspentHint`; `get_utxo_status` and `is_utxo` are unchanged. The trait method has a default body (that error), so other implementors need not write one. Each explorer's list is read page by page, each page through its gate (probed 2026-10-22, read-only and paced: WhatsOnChain's `/unspent/all` answers 1000 a page and a `nextPageToken`, `?token=` the next; Bitails' `/unspent` 1000 a page by `limit`/`from`, saying nothing of more; BananaBlocks 1000 by `limit` and `cursor` while `hasMore`), at most `LEAD_PAGES_MAX` = 10 pages (10,000 outputs) an explorer; `UtxoLeads::partial` names each explorer whose list was cut short (the cap reached, or a later page that could not be read), its pages' leads kept: `answered` means "answered", `partial` "cut short". A list holding a txid that is not 64 hex characters is that explorer's malformed answer (a deterministic fault), so `zz` or `../x` never becomes a lead. BananaBlocks is asked only for the exact P2PKH template `76a914<20>88ac` (a non-minimal push of the hash is another script), and its items whose `script_type` is given and is not `p2pkh` are left out. `UnspentPages`, `WhatsOnChain::list_script_unspent`, `Bitails::list_script_unspent` (`BITAILS_LEAD_PAGE`) and `BananaBlocks::list_address_unspent` read the pages. `MockWalletServices` answers `get_utxo_leads` (`get_utxo_leads_response`, or the leads of `get_utxo_status_response`'s details). Tests: `the_leads_are_the_union_of_every_explorers_list`, `a_429_leaves_the_other_explorers_list_without_a_sleep`, `every_explorer_faulting_is_could_not_look`, `a_malformed_list_leaves_the_good_one`, `bananablocks_lists_a_p2pkh_script_by_its_address`, `a_script_with_no_address_is_not_asked_of_bananablocks`, `the_address_list_answers_only_in_its_documented_shape`, `a_bad_txid_is_that_explorers_malformed_answer`, `bananablocks_pages_by_its_cursor`, `bananablocks_at_the_page_cap_is_partial`, `a_full_bitails_page_is_read_on_or_partial`, `whatsonchain_pages_by_its_token`, `a_closed_gate_is_skipped_without_a_request`, `the_mock_answers_leads_as_configured_or_from_the_status_response`.
- `NOTE_INCONCLUSIVE` gains `getMerklePathNotIndexed` (BananaBlocks' 404 at `/tx/{txid}`): a reorg re-prove never demotes a proof on it.

### Changed

- The ladders: `get_raw_tx` WhatsOnChain -> BananaBlocks -> Bitails; `get_merkle_path` (Arcade ->) WhatsOnChain -> BananaBlocks -> Bitails; `get_utxo_status` WhatsOnChain, BananaBlocks, Bitails with the rotating start over the three, asked until two agree or none is left (the verdict does not depend on the start): an unspent only from two (`UTXO_POSITIVE_PROVIDERS = 2`, new), a not-listed only from two (`UTXO_NEGATIVE_PROVIDERS` stays 2), anything else `status: "error"` (could not look). The owner's rule as decided: a negative, "unspent" or "absent", needs a second provider's clean answer. Before, one explorer's unspent stood; the callers that act on it restore or release coins (`un_fail`, `poisoned_chain`, `locked_inputs`, bsv-wallet-cli's `probe_input_spend`), where a wrong hint is a phantom coin, and BananaBlocks' index missed a mempool spend WhatsOnChain showed (`docs/providers/bananablocks.md`). `is_utxo` asks for a spender even after two unspent answers: a spender bound by its own bytes stands on one; `get_status_for_txids` (Arcade ->) WhatsOnChain -> Bitails -> BananaBlocks, BananaBlocks not a chain index (its index lags the mempool: its `unknown` is a gap, its `known` a word). A transaction's absence stands only when both chain indexes (WhatsOnChain and Bitails) answer `unknown`: those two answers make it `unknown` even against a broadcaster's `known` (Arcade's `SEEN_MULTIPLE_NODES` for a phantom the chain never saw, the 2026-09-02 case, which the reconciler's alive check acts on; the respend gate's own broadcaster check refuses while Arcade still answers SEEN). One chain index's `unknown` never stands alone: not as a clean answer, and not against any provider's `known` (Arcade's or BananaBlocks', in either order); BananaBlocks' 404 is a gap, never an absence vote. Every other `unknown` is left out of the answer, whose `error` says `could not look: no chain index answered <txids>` (`status: "error"` when nothing is left); a txid an earlier provider left out (it stopped early) is asked of the next. The verdict does not depend on the provider order (review 2 H1/M1 of #43; `test_the_status_verdict_is_the_same_from_either_start` covers Arcade, WhatsOnChain and Bitails each `known`, `unknown` or a fault, from both starts; review 3 of #43, `test_the_status_verdict_is_the_rule_over_all_81_rows_from_both_starts` adds BananaBlocks' `known`, 404 or fault to every row, from each of the four starting rungs, with and without `use_next`).
- BananaBlocks answers an outpoint only: for a `get_utxo_status` question without an outpoint it is not applicable, neither asked nor counted as a negative or a fault.
- A fault on one rung moves the question to the next within the same call, before any retry round. `get_utxo_status`'s retry round (one, after a 2 s pause, the only ladder with one) re-asks a transient fault only: a 5xx, a 408, a timeout or a transport failure; never a deterministic one (a 404 that is an answer, a malformed body, a BananaBlocks script mismatch, the same bytes again) and never a rate-limited rung (review 2 L2 of #43; `FaultKind`, tests `a_fault_is_transient_only_for_an_outage`, `a_deterministic_fault_is_not_asked_again`).
- `spend_evidence` (behind `is_utxo`) asks WhatsOnChain's `/tx/{txid}/{vout}/spent` and then BananaBlocks' `/txo/{txid}/{vout}` `spent_txid`, each the other's fallback, each name bound by the spender's own bytes as before. When the utxo ladder already read BananaBlocks' `/txo` for the outpoint, its `spent_txid` is carried over and `/txo` is not asked again: an unspent verdict costs one BananaBlocks request when it answers; after a fault `spend_evidence` asks it once more (up to three with a 5xx retried in the ladder) (review 2 L3, review 3 L2 of #43; `an_unspent_verdict_costs_one_bananablocks_request`).
- WhatsOnChain no longer sleeps on a 429: a GET slept 2 s and retried twice, a broadcast slept 2 s up to five times; now the 429 is `Error::RateLimited` at once (a broadcast's `PostTxResultForTxid` with `service_error: true`, note `postRawTxRateLimited`), and the rung is skipped until Retry-After passes (1 s when none is sent). No test pinned the sleeping retry. `get_status_for_txids` keeps the chunks of 20 answered before a later chunk's fault, with `error` set (`stopped early: …`), and leaves the rest out.
- WhatsOnChain's and Bitails' unspent-set reads tell a body cut short (a timeout, a dropped connection: `Error::NetworkError`, `… read failed`, transient, asked again in the retry round) from a body that arrived malformed (`Failed to parse …`, deterministic); both were a parse error before, and lost their one retry (review 3 L1 of #43; `a_whatsonchain_unspent_body_cut_short_is_transient_a_malformed_one_deterministic`, `a_bitails_unspent_body_cut_short_is_transient_a_malformed_one_deterministic`).
- Bitails passes a rate gate too: its 429 is `Error::RateLimited` at once and the utxo ladder's retry round does not re-ask it, so no explorer's 429 is slept on.
- WhatsOnChain sends a configured API key as `woc-api-key` as well as `Authorization: Bearer` (the header the WhatsOnChain docs and the overlay's production reads use).
- `cargo clippy --all-features --all-targets -D warnings` is clean on clippy 1.98 (`storage/client`: two needless borrows, `sign_request`'s eight arguments allowed, an unused test helper removed, a `vec!` that is an array).

## [0.11.2] - 2026-10-22

- The publish of 0.11.1's content: the `v0.11.1` tag fired no Release run (the push event after a rate-limited hour created no workflow run, and the tag cannot be moved or deleted under the repository's rules), so this patch carries the same tree and publishes it; no code change (RELEASING.md step 8: tag the next patch).

## [0.11.1] - 2026-10-22

A double-spend loser's descendants stayed spendable (#42, from bsv-low #818 at 0.8.0 and #831 at 0.11.0; the reading is bsv-stack-lean `docs/p0/toolbox-void-lineage.md`, sections 3 to 6 and 9). Four of #42's five points are fixed here; the reading's five witnesses land as `src/storage/sqlx/void_lineage_tests.rs`, each fix's test red at 0.11.0 and green here.

### Fixed

- A competitor's checked proof outranks a status source's `known` (#42 point 1). `ask_queued_competitor_proofs`, on a named competitor whose bytes spend our input and whose proof meets our header, called `retire_undeliverable_tx`, which began with `promote_if_alive`: one source answering `known` promoted the loser to `unproven` and retired nothing, its change and its descendants' change kept funding actions. The competitor pass now retires on the proof and asks no status source; the host's retire by txid (`retire_undeliverable_txid`) keeps the alive check. Test: `a_checked_competitor_proof_outranks_a_known_word`.
- Arcade's `known` for the network words only (#42 point 2). `status_detail` answered `known` for `RECEIVED`, `SENT_TO_NETWORK` and `ACCEPTED_BY_NETWORK` (Arcade holds it, the network may not), and the send-waiting and immediate-post reconciliations promote on `known`: a transaction the network never held became `unproven` and its change funded the next action (#831). `known` is now `SEEN_ON_NETWORK`, `SEEN_MULTIPLE_NODES` and `STUMP_PROCESSING`; the three holding words answer `unknown`, a hint that promotes nothing. `tests/vectors/arcade_status_verdicts.json` says `toolbox_status: unknown` on its three `status_*` rows. Tests: `arcade_received_alone_promotes_nothing`, `arcade_seen_on_network_promotes`.
- A failed ancestor is refused before broadcast (#42 point 4). The BEEF walk's lookup (`get_tx_with_proof`) read a transaction by txid with no status condition, so a child of a `failed` parent was assembled and posted (#831's refund); the explicit-input check read the output's `spendable` flag and not its creator. Both now refuse with `Error::FailedAncestor { txid }` (Display `Failed ancestor: <txid> ...`; `Error` is `#[non_exhaustive]`), before anything is written or posted; a stored proof still outranks a `failed` word. Send-waiting's rebuild does not fall back to the stored inputBEEF on that refusal (it carries the same lineage): nothing is posted (marker `failed_ancestor_not_posted`). Tests: the witness `a_checked_competitor_proof_retires_the_lineage` (its BEEF half), `create_action_refuses_an_input_whose_creator_is_failed`, `create_action_refuses_a_child_of_a_failed_parent`, `send_waiting_posts_nothing_over_a_failed_parent`.
- Nothing released on an explorer's word (#42 point 5). `retire_undeliverable_tx` released an input when `services.is_utxo` found it in an unspent set, so a coin a mined competitor spent, read unspent at a lagging explorer, went back to coin selection. The retire now asks no explorer: every input stays locked; an input the proven competitor's bytes spend is scheduled `spent-proven` (lost, terminal), every other input for the locked-input re-check; the descendants' outside inputs are kept and scheduled. `RetireOutcome::Retired`'s `restored` is 0 on this path. Tests: `the_hosts_retire_releases_nothing_on_an_explorers_unspent_word`, `a_coin_a_proven_competitor_spent_is_lost_whatever_an_explorer_says`; three integration tests stated the old rule and now state this one: `tests/monitor_tests.rs`'s `invalid_after_retries_keeps_an_explorers_unspent_input_locked` (was `invalid_after_retries_restores_only_verified_unspent_inputs`), `tests/retire_rejected_tests.rs`'s `absent_tx_is_failed_and_an_explorers_unspent_input_stays_locked` (was `absent_tx_with_a_verified_unspent_input_is_failed_and_the_input_released`) and `tests/poisoned_chain_tests.rs`'s `retire_undeliverable_walks_the_descendants_too` (now `restored: 0, kept: 2`).

### Open

- #42 point 3, the orphan re-ask's climb: an orphan word, a bare `REJECTED` or a 404 names no competitor, so the proof pass never asks for the mined spend of the parent's input and the lineage stays `sending` / `unproven` until the host's retire (#818). It waits on the tracker's climb statement, so the toolbox and bsv-tracker climb the same way; the witness `a_mined_competitor_no_courier_names_is_never_asked_for` states today's behaviour.
- The locked-input re-check (`recheck_locked_inputs`) still restores a kept input on an explorer's unspent hint, on its backoff; this release changes only what the retire itself releases.

## [0.11.0] - 2026-10-21

The store's write lock (bsv-wallet-cli #44). A served `createAction` answered `database is locked (code 517)`, `SQLITE_BUSY_SNAPSHOT`: its write transaction opened with a deferred `BEGIN`, read under a WAL snapshot, and wrote after another pooled connection (the monitor's proof task) had committed; `busy_timeout` never applies to 517. The fault is now impossible by construction, not retried. A minor, 0.11.0: `pool()` no longer writes, `Error` is `#[non_exhaustive]` and gains two variants (`StoreBusy`, `UnspendableCoin`) and a type (`StoreBusyReason`), and bsv-rs moves to a new line (0.8.0).

### Changed

- The minor's storage-trait break, for an implementor outside this crate: `WalletStorageWriter::insert_certificate_with_fields(auth, certificate, fields) -> Result<i64>` is a REQUIRED method (no default; see Fixed), and `get_settings`, `storage_identity_key` and `storage_name` change their return types (below). An implementor outside this crate must add the one and change the three; a caller of the three compiles unchanged unless it held the reference across statements (review 5 H1 of bsv-wallet-cli #44).
- Trait change: `WalletStorageReader::get_settings(&self) -> TableSettings` (was `&TableSettings`), `WalletStorageProvider::storage_identity_key(&self) -> String` and `storage_name(&self) -> String` (were `&str`): owned copies taken under the lock, in every implementor (`StorageSqlx`, `WalletStorageManager`, `StorageClient`); the crate has no `unsafe` left (review 4 G7 of bsv-wallet-cli #44). The three lent references out of their `RwLock`s through `unsafe` pointer casts ("effectively immutable after `make_available()`"), and with one store shared by several handles (`impl Clone for StorageSqlx`) a second handle's `make_available` or `migrate` replaced the value another handle was reading: a use-after-free. The fix5 lane's mitigation (replace only when the value differs) is gone with the unsafe: a write replaces, a reader holds its own copy. A caller that used the value in an expression (`storage.get_settings().chain`) compiles unchanged; one that held the reference across statements now holds the copy. Test: `reads_through_one_handle_race_make_available_through_another` (four threads read the settings, identity and name through one handle while the other replaces them 300 times with changing values; every value read is one written, whole).
- bsv-rs 0.8.0 by caret (`bsv-rs = "0.8.0"`, the same features; the lock carries one bsv-rs, 0.8.0). A new line, so this release is a minor. bsv-rs's `Error` is `#[non_exhaustive]` and gains `Error::WalletBusy { detail, retry_after_ms }`; this crate has no exhaustive match on it.
- What a host sees at the `WalletInterface` boundary (the typed boundary): a `StoreBusy` is `bsv_rs::Error::WalletBusy { detail: "Store busy: <the reason's words>", retry_after_ms: None }` (the store does not know the host's retry policy; the host sets its own `Retry-After`), at every door, `createAction`, `signAction`, `abortAction` and `internalizeAction` included, only when the action writes nothing, builds nothing, locks nothing and posts nothing (the pre-check's evidence records, a stored proof's root-check record, a proof the tracker refutes demoted, the default basket, may be written before some busy answers: they are idempotent and repeating is safe): the store refused before acting, and the same call may be repeated unchanged (see the one-transaction door below). Never after a committed write, never after a broadcast: a store fault there is logged with a marker and the call answers its success (the post-broadcast rule below; `abortAction` on a broadcast transaction, whose descendants are retired after the root's abort commits, below). The text of every other error is unchanged (`WalletError` with the toolbox Display, as before), except an `SdkError`, which is now its bsv-rs error itself rather than `WalletError("SDK error: ...")`. `signAction` on a busy store no longer aborts the action: the pending transaction stays cached for the repeat (its own one transaction wrote nothing; the template from the earlier `createAction` stays, as it should). Any other `processAction` error aborts as before (review 2 F5).
- `createAction` with `signAndProcess` is ONE write transaction (the captain's finding on 516195e, whose F5 answered `WalletBusy` for a busy in `createAction`'s `processAction` while the create step's rows were committed and its coins locked: a false promise, a consumer that repeats would create a second action over locked coins). The create step's rows and allocation, the transaction build, the signing (local CPU, nothing awaited) and `processAction`'s writes (the signed raw tx, the status, the `proven_tx_reqs` row) are made inside the one `BEGIN IMMEDIATE` and committed once; then the broadcast. A busy can arise only at the writer's acquire, at `BEGIN` or at the commit, and any refusal rolls the whole step back: nothing is ever left half done, so `WalletBusy` is honest there too. The plumbing: `WalletStorageWriter::create_action_at_door(auth, args, CreateActionDoor { offer, sign_and_process })` returns `CreateActionDone { created, processed }` or a `DoorRefusal` naming the step (`Create`, `Sign`, `Process`) so the wallet keeps its texts (`Signing failed: ... Transaction aborted and UTXOs released.`, `Process action failed: ...`); `SignAndProcess` carries the wallet's signer (`DoorSigner`, a sync closure over the template) and `processAction`'s flags; `StorageSqlx` runs the signer and `process_action_writes` (processAction's writes, split from `process_action_internal`, on the open transaction's connection) inside the create step. `process_action` keeps its shape (its own one transaction) for `signAction` and every other caller. `WalletStorageManager` delegates to the active storage's door; the trait's default (`StorageClient`) keeps separate steps, aborts on a sign or process refusal and answers a busy there as `Storage error: Store busy: ...` (the abort wrote: never `WalletBusy`). Deferred signing (`signAndProcess: false`, or a caller input with no unlocking script) keeps the create step as its own one transaction (the template is the step). The success response is built exactly as at c443eff: the same fields from the same values; only the transaction boundary moved.
- After the broadcast a store fault is never the call's error: the transaction is on the network and the answer says so. A status write after a post that fails, busy or not, is logged at warn with the marker `post_broadcast_status_write_failed` (the txid, the error) and the call returns its success result with the txid: `update_transaction_status_after_broadcast` in `createAction` and `signAction`, and `internalizeAction`'s writes after its post (the hint record, the request's advance to `unmined`; they failed the call before). The row stays `sending` with its request `unsent`, and the monitor's send-waiting task (`SendWaitingTask`, `send_waiting_transactions`) re-posts it and writes `unproven` / `unmined`. `internalizeAction`'s site is tested by `a_busy_status_write_after_an_internalize_broadcast_is_its_success_and_send_waiting_heals_it` (a busy at the req's advance after the post: the success, the marker, the req `unsent`, then `unmined` after the send-waiting pass; review 3 F3).
- `abortAction` on a broadcast transaction (`unproven` / `sending`) commits the root's abort (failed, inputs released, outputs dead, req `invalid`), then retires its descendants (`retire_poisoned_descendants`, one writer acquire per statement). A busy there was the call's error, `WalletBusy` after a committed write: the host repeated, the repeat refused (`failed` cannot be aborted) and the descendants stayed half retired (review 3 F1). Now an error of that retirement is logged at warn with the marker `post_commit_retire_failed` (the txid, the error) and the call answers `{ aborted: true }`: the abort is committed. The monitor's review-status pass (`ReviewStatusTask`, `MonitorStorage::review_status`) gains a check that finishes it: a failed transaction whose req is `invalid` or `doubleSpend`, with no chain evidence, spent by a transaction still `unproven`, `sending` or `nosend`, has its descendants retired (the abort's own retirement: outside inputs released only on verification, a proven descendant refuses). `retire_one_poisoned` writes the req before the status, so a retirement interrupted between the two is finished by the pass's first check then the new one. Tests: `a_busy_retirement_after_a_broadcast_abort_is_its_success_and_review_status_finishes_it` (a busy injected at the retirement after the root's commit: the success, the marker, the root `failed` / `invalid`, the descendant `unproven` until the pass, `failed` / `invalid` and its change dead after it, a second pass a no-op), `review_status_leaves_the_descendants_of_a_failed_root_with_chain_evidence`. The other doors audited for a write after a commit inside one call: `internalizeAction` (every write after its post is logged, `post_broadcast_status_write_failed`), `relinquishOutput` and `relinquishCertificate` (one statement each: a busy is before their only write), `processAction` via `signAction` (its own one transaction; after it only the post, the status write under the post-broadcast rule, and the abort of a broadcast it could not build, answered `WalletError`, never busy) and via `createAction`'s door (one transaction; after the commit the same), `StorageClient`'s default door (a busy after its create step is `Storage error:`, never busy).
- A pre-check short only because other `createAction` calls of this process hold the coins (their in-flight reservations) answered `Insufficient funds: need 1005, have 0` on a funded wallet (review 3 F2; the reviewer's probe: eight coins held, refused; released, funded). An uncovered dry run now plans once more with a private reservation, ignoring the other calls'; covered so, the refusal is `StoreBusy { reason: InFlight }` (`Store busy: coins held by calls in flight`, `WalletBusy` at the boundary), at once, with no wait: a call in flight that commits spends its coin, so after it the true answer may be a shortfall, which the host's repeat reads. Uncovered so, it stays `InsufficientFunds` (or `UnspendableCoin`). Tests: `nine_concurrent_creates_on_eight_coins_are_done_or_busy_never_insufficient_funds`, `coins_held_by_calls_in_flight_are_busy_then_done_once_released`, `a_true_shortfall_with_a_call_in_flight_stays_insufficient_funds`; `a_coin_outside_the_offer_is_never_allocated_under_concurrency` accepts the fifth call's `InFlight` as well as `InsufficientFunds`.
- A non-busy failure of the commit of `createAction`'s one-transaction door (with `signAndProcess`) reads `Database error: ...` where 0.10.0 read `Process action failed: ...` (processAction committed its own transaction then; now the door's one commit carries processAction's writes, and its failure is the commit's error). A host maps both to 500 (review 3 F5).
- The BEEF a `createAction` assembles ends at a stored proof; its raw segment (transactions without a proof, carried whole) is the wallet's own unmined chain. The host's spend guard offers unmined own change by default (bsv-wallet-cli `SPEND_OWN_CHANGE=1`), so an offered coin's raw ancestry runs back through the wallet's own unmined transactions to the first stored proof, and its length is bounded only by that chain's length: there is no size gate, on purpose (the stack's rule: fix the cause, do not gate on size). The bound on the chain is the monitor's to give (proofs fetched as blocks come); a measured guarantee is the follow-up (review 3 F6).
- Only a timeout acquiring the WRITER is `StoreBusy { reason: WriterNotAcquired }`: the conversion from `sqlx::Error` cannot tell the pools apart, so it no longer maps `PoolTimedOut`, and the writer's acquire sites do: `begin_immediate` (every `write_tx`) and `writer_conn()` (every single-statement write). A reader-pool `PoolTimedOut` is the plain `SqlxError`; `sqlite_busy_code` has no generic arm. A writer timeout in a schema migration is `StoreBusy` (it was a `MigrationError`). Tests: `a_reader_pool_timeout_is_not_store_busy`, `the_writer_not_acquired_for_one_statement_is_store_busy`; `the_writer_not_acquired_within_the_ceiling_is_store_busy` kept.
- `StorageSqlx::new` opens two pools over the one file, both with the store's pragmas (`foreign_keys`, WAL, `busy_timeout` 5000, `synchronous` NORMAL): a writer of exactly one connection and a reader of ten, every reader connection `PRAGMA query_only = ON`. `pool()` returns the reader: a write sent there fails loudly (`attempt to write a readonly database`), and the existing suite is how every misrouted write was found.
- Every transaction opens `BEGIN IMMEDIATE` on the writer through `write_tx()`: `create_action`, `process_action` (2), `internalize_action`, `abort_action` (2), `ingest_merkle_proof`, `demote_stale_proof`, the broadcast memory (3), the read check's demotion, the proof fetched during BEEF assembly, and the proof-attempt counter (a read then a write on a bare pooled connection before). A contender in this process waits for the writer connection; one in another process waits `busy_timeout` on the lock. `clippy.toml` disallows `Pool::begin`, `Pool::begin_with`, `Connection::begin` and `Acquire::begin`; the one `#[allow]` is on the function `write_tx` calls.
- Every single-statement write runs on the writer, through `writer_conn()` (its acquire is where a writer timeout becomes `StoreBusy`). The schema migrations too, one writer acquire per migration.
- A begin or a commit that fails for anything but busy keeps the `Database error: ...` prefix these sites answered before #44 (a host's 500): `begin_immediate` and `commit()` (every `write_tx` commit) map a writer timeout to `StoreBusy { WriterNotAcquired }`, SQLite busy to `StoreBusy { SqliteBusy { code } }`, anything else to `DatabaseError(e.to_string())`. Between the two, `abort_action`, `create_action`, `internalize_action` and `process_action` answered `SQLx error: ...` (a host's 400) for it (review 2 F4). Tests: `a_non_busy_begin_failure_is_a_database_error`, `a_begin_or_commit_error_is_store_busy_only_when_busy`.
- The rejected-BEEF dump (`describe_invalid_beef`) and the wallet's pre-broadcast BEEF dump are written under `std::env::temp_dir()` (`$TMPDIR`), not a literal `/tmp`.
- No write lock is held across a service or a chain-tracker await, and `createAction`'s door is one step: ok, or refused, and the action writes nothing (the captain's ruling of 2026-10-21, option B, under the stack's wallet machine `Wallet.lean` 105-109, 339-350, 568-577). Before the lock, on a reader: the roots of the caller's `inputBEEF` are read against the tracker (the reference's `validateRequiredInputs` does so before any allocation); the change coins are picked exactly as the allocation would pick them, marking nothing; and the BEEF those coins and the caller's inputs need is assembled once, every stored proof's root read against the tracker (the charter's stillConfirmed rule) and every answer kept. Then one `BEGIN IMMEDIATE` transaction writes the action, allocates only from the pre-checked coins, assembles the BEEF from stored bytes with the tracker's answers in hand (no service, no tracker awaited under the lock), stores it and commits. A coin taken meanwhile, so the pre-checked set no longer covers the action, or a root the pre-check did not read (a proof stored meanwhile), rolls the transaction back, the action unwritten, and the pre-check runs once more; the second time a coin taken refuses `StoreBusy { reason: MovedUnderUs }` (`Store busy: the store moved between the pre-check and the write lock twice`): the latest pre-check covered the action, so the refusal is transient, never `InsufficientFunds`. A root left unread the second time is not the store moving (610225e answered `MovedUnderUs` for it): the header service was not read for it, and the call refuses with the service-class error naming the height (`Service error: the header service was not read for the merkle root <root> at height <h> before the write lock, twice; nothing written`, a host's 502), never `StoreBusy`. `Insufficient funds:` is answered only when a pre-check itself does not cover the action. The coins a pre-check picks are reserved in this process until its call returns (`InFlightPicks` on `StorageSqlx`, a `Mutex<HashSet<output_id>>`; a `PickReservation` guard releases them on every return, every `?` and a panic), and `ChangePick::DryRun` picks no reserved coin, so concurrent calls in one process never pick the same coin; the bounded re-check stays for another process's writes (review 2 F1). What the action writes is nothing; the pre-check's evidence steps may write before a refusal, as they did before #44: a stored proof's root-check record, a demotion of a proof the tracker refutes, and the default basket. 02727dd's commit-then-undo (`undo_unassembled_action`, which left the label, tag and basket rows it had inserted) is gone: there is no undo and no half state. The success response is byte-identical to 0.10.0's for the same store state.
- `createAction` asks no provider: `services.get_merkle_path` and `services.get_raw_tx` are never called from it (`build_input_beef` takes no storage; the host's spend guard offers only coins whose ancestry is stored, and the monitor's backstop fetches proofs). An ancestor of the caller's inputs whose bytes are not stored, or a chain that reaches no stored proof, is a refusal naming the txid (`ancestor(s) not stored, and createAction fetches none: [...]`). A change coin whose BEEF cannot be built from what the wallet stores (a reorg-demoted received coin, `unproven`, its parents never stored) is skipped by the pre-check and the coins picked again, bounded by the number of coins (review 2 F2: before, it refused the whole action as `Validation error: inputBEEF: ...`, a host's 400, though the caller passed no `inputBEEF` and other proven coins covered it); when the coins left do not cover the action, the refusal is `Error::UnspendableCoin` (see Added). Two paths still fetch: the broadcast rebuild (`rebuild_beef_for_broadcast`) and `listOutputs` with whole transactions (`include: entire transactions`, its BEEF walk passes the storage); its fetch tests are retargeted to it (`test_the_broadcast_rebuild_has_a_network_fallback`, `test_the_broadcast_rebuild_skips_a_proof_lookup_for_a_young_transaction`, `test_the_broadcast_rebuild_fetches_a_missing_proof_and_stores_it_through_the_writer`).
- The BEEF walk (`beef_bfs_walk`, `compact_stored_beef`, `rebuild_beef_for_broadcast`, `check_unchecked_stored_proof_on`) reads on the caller's connection and writes through a `writer` it is passed, each write after the network answered; with no writer (`None`: `createAction` under its lock) a read check decides and writes nothing.

### Fixed

- The words for `StoreBusy` (review 4 G5): "wrote nothing" was absolute, while the pre-check's idempotent evidence records (a stored proof's root-check record, a demotion of a proof the tracker refutes, the proof cache) may be written before some busy answers (`createAction` refused after its pre-check; `listOutputs`). It reads now: the action writes nothing; the pre-check's evidence records are idempotent and repeating is safe. `Error::StoreBusy`'s and the `From` impl's docs say the same (the latter no longer describes the pre-door `createAction` that kept its action on a busy `processAction`).
- The req-before-status order of `retire_one_poisoned` (review 3's reorder) had no test; the reviewer's mutation m4 (the order reverted) survived (review 4 G4). Test: `a_retirement_cut_between_its_two_writes_is_finished_by_the_next_pass` (a test hook cuts the retirement after the req's write: the descendant `unproven` with its req `invalid`; the next pass fails it and its change is dead; the pass after says nothing). Reverted, the cut leaves a `failed` row with its req `unmined`, which no check revisits, and the test fails.
- A completed descendant made the descendants check count its root and log `Retired the unproven descendants of 1 failed transactions` (and the retirement's refusal at error, `a descendant is PROVEN`) on every pass, forever (review 4 G3, probe P2). The root is skipped, uncounted, when a descendant is completed: the pass is quiet. Test: `review_status_with_a_completed_descendant_is_quiet_every_pass`.
- The review-status pass's descendants check (`MonitorStorage::review_status`, check 4) read chain evidence for the root only, so a spender a broadcaster reports mined was retired, `failed` / `invalid` with its change dead, until the unfail canary recovered it (review 4 G2 of bsv-wallet-cli #44, the reviewer's probe P1). Before retiring, the pass reads `poisoned_descendants(root)` and leaves the root when any descendant has chain evidence (`chain_evidence_for`: a proof, a `mined` row, the chain's `seen`). Test: `review_status_leaves_the_descendants_when_a_descendant_has_chain_evidence`.
- `acquireCertificate` answered `WalletBusy` after a committed write (review 4 G1 of bsv-wallet-cli #44): the direct path and the issuance path inserted the certificate row, then each field as its own write, so a busy at a field left the certificate committed with no fields, and the repeat the host made on `WalletBusy` refused `UNIQUE constraint failed: certificates` (relinquishing only soft-deletes: the certificate could never be acquired again). 0.10.0 answered `WalletError` there; the `From` mapping made it `WalletBusy`. The certificate and its fields are now one write transaction, `WalletStorageWriter::insert_certificate_with_fields(auth, certificate, fields) -> Result<i64>` (the reference's `insertCertificateAuth` with a `TableCertificateX`: `StorageSqlx` one `write_tx`, `WalletStorageManager` delegates to the active store, `StorageClient` sends the certificate with its `fields` in one `insertCertificateAuth` call); `insert_certificate` and `insert_certificate_field` stay for other callers (the wallet calls neither now). The direct path: a busy writes nothing and `WalletBusy` is honest; the same call repeated stores it. The issuance path writes after the exchange with the certifier, a post to a third party that has issued: a store fault there is never `WalletBusy` (a host would repeat the exchange); it is `Storage error: Store busy: ...` (`WalletError` at the boundary, a host's 500) with nothing stored, a failure the caller must see (`not_busy`, now `pub(crate)`). Tests: `a_busy_certificate_field_insert_writes_nothing_and_is_wallet_busy`, `a_busy_store_after_the_certifier_exchange_is_never_wallet_busy`.
- The issuance path lost the certificate the certifier had issued when the store was busy, and its error did not say one was issued (review 5 H2 of bsv-wallet-cli #44). On `StoreBusy` only (the one transaction rolled back: nothing written, a repeat is safe) the insert is tried again, 3 tries in all (`CERTIFICATE_STORE_TRIES`), sleeping 250 ms then 500 ms between tries (`CERTIFICATE_STORE_BACKOFF_MS`, doubled: 750 ms of sleeps). Each try can also wait up to the writer's 5 s acquire ceiling (`STORE_BUSY_CEILING_MS`), so a call that stays busy waits about 16 s in one process (3 x 5 s + 0.75 s) and about 31 s across processes (another process's lock adds up to 5 s per try). Still busy, the error is `Storage error: Store busy: ... (the certifier issued a certificate that was not stored: serial number <base64>, certifier <hex>, type <base64>; tried 3 times)`, so an operator can recover it from the certifier; any other store error is unchanged and not retried. Tests: `a_busy_store_that_clears_on_the_second_try_stores_the_issued_certificate` (stored, success), `a_busy_store_after_the_certifier_exchange_is_never_wallet_busy` (a busy that never clears: exactly 3 tries, the storage error names the serial and the certifier, never `WalletBusy`, nothing stored).
- `create_action` with two outputs naming one new basket (review F6, predating #44): `find_or_insert_output_basket` read on the reader inside the write transaction, so it could not see its own insert; a file store failed `UNIQUE constraint failed`, an in-memory store hung. It reads on the transaction's connection now (and no longer takes the storage). Tests: `two_outputs_to_one_new_basket_on_a_file_store`, `two_outputs_to_one_new_basket_in_memory`.
- `StorageSqlx::allocate_change_input` (public; review F7, predating #44) read a candidate on the reader and marked it on the writer with no transaction and no guard, so two callers could allocate the same coin. The claim is now the `UPDATE` itself (`AND spendable = 1 AND spent_by IS NULL`, `rows_affected` checked); a coin taken meanwhile is skipped and the next candidate read. Test: `racing_callers_never_allocate_the_same_change_coin` (sixteen callers, three coins; red without the guard).

### Added

- One store per file per process: `impl Clone for StorageSqlx` (the CLI review of 2026-10-21). The host daemon (bsv-wallet-cli `daemon_tenant.rs`) opened two `StorageSqlx` over the one wallet file in one process, one for the monitor and one for the served `Wallet` (`Wallet::new` takes its storage owned): two writer pools, so the monitor's and the handlers' writers met in SQLite and waited on its busy handler (`BEGIN IMMEDIATE` up to `busy_timeout`, then `StoreBusy { SqliteBusy }`) instead of queueing on one fair in-process writer, and two in-flight reservation sets. A clone is a second handle over the SAME store: the writer pool (one connection) and the reader pool (`sqlx::Pool` is an `Arc` inside), and every other field behind one `Arc`, so a change through one handle is seen through every other: the cached settings, the storage identity key and name, the chain tracker, the services, the broadcast memory, the in-flight pick reservations (`InFlightPicks`), the trx tokens (`active_transactions`), the task locks and the tests' busy hooks. No field is copied. A host gives its `Wallet` and its `Monitor` (or two `Wallet`s) clones of one store; a host that opens the file twice gets two writers queueing on SQLite's busy handler. The cached settings, identity key and name are shared by every handle and read as owned copies (see `get_settings` under Changed); `TableSettings` derives `PartialEq`. Tests: `two_handles_of_one_store_queue_on_one_writer_and_both_commit`, `a_store_opened_twice_has_two_writers_and_a_shared_store_one` (the daemon's shape counted: opened twice, two writer connections and the second writer's `BEGIN IMMEDIATE` answers `SqliteBusy` after `busy_timeout`; shared, one writer and the second handle queues for it), `a_reservation_through_one_handle_is_seen_by_the_others_dry_run`, `the_tracker_services_and_settings_set_on_one_handle_are_seen_by_the_other`, `a_wallet_and_a_monitor_over_one_store_share_the_writer` (a `Wallet` and a `Monitor` over two handles: one writer; 300 rounds of `Monitor::run_once` beside `createAction`, every one done, never busy).
- `StorageSqlx::writer(&self) -> &SqlitePool` and `StorageSqlx::write_tx(&self) -> Result<sqlx::Transaction<'static, Sqlite>>`; `storage::sqlx::STORE_BUSY_CEILING_MS` (5000).
- `Error::StoreBusy { reason: StoreBusyReason }`, Display `Store busy: ` then the reason's words: a transient refusal; the action writes nothing; the pre-check's evidence records are idempotent and repeating is safe (review 4 G5). `StoreBusyReason` (`#[non_exhaustive]`, re-exported): `SqliteBusy { code }` (`sqlite code N`): every `sqlx::Error` whose SQLite primary code is 5 (`SQLITE_BUSY`, 517 included via the primary code), with the extended code; `WriterNotAcquired` (`the writer was not acquired within the store's ceiling`): the writer not acquired in time, at the acquire site only (see Changed); `MovedUnderUs` (`the store moved between the pre-check and the write lock twice`): `createAction`'s bounded re-check ended uncovered, a coin taken twice (see Changed; a root unread twice is a `ServiceError`); `InFlight` (`coins held by calls in flight`): `createAction`'s pre-check covered only without other in-flight calls' reservations (see Changed). For the ceiling, the writer pool's `acquire_timeout` is set on purpose to the `busy_timeout`, 5 s (`STORE_BUSY_CEILING_MS`), the store's ceiling on waiting for the write lock in this process or another. Code 6 (`SQLITE_LOCKED`, a shared-cache or same-connection conflict) is a deterministic bug, never transient, and stays `SqlxError`, as does every other code. Consumers classify on the prefix at the SDK boundary.
- `Error::UnspendableCoin { outpoint, missing }`, Display `Unspendable coin: <txid.vout>: its stored ancestry is incomplete, ancestor(s) not stored: [...]; createAction fetches none, and the wallet's other coins do not cover the action`: the coins offered covered the action only with a coin whose BEEF cannot be built. Its own prefix because it is neither a shortfall (`Insufficient funds:`, a host's 402) nor the caller's bad input (`Validation error:`, 400): the wallet's own state refuses a well-formed request, which a host maps apart (409). Tests: `a_precheck_skips_a_coin_whose_beef_cannot_be_built`, `an_unspendable_coin_refusal_names_the_coin_and_its_missing_ancestor`; `a_beef_failure_refuses_with_nothing_written` reads it.
- `Error` is `#[non_exhaustive]` (bsv-stack RULINGS-2026-10-09 section 2): a `match` on it outside this crate needs a wildcard arm. This change and `StoreBusy` are the minor's error-type break.
- `impl From<bsv_wallet_toolbox_rs::Error> for bsv_rs::Error`: `StoreBusy` is `WalletBusy { detail: its Display, retry_after_ms: None }`, `SdkError(e)` is `e`, every other variant `WalletError(e.to_string())`. The wallet's 54 erasure sites (`.map_err(|e| bsv_rs::Error::WalletError(e.to_string()))`) are now `?` through it. Tests (`src/wallet/busy_door_tests.rs`): `create_action_on_a_busy_store_is_wallet_busy`, `sign_action_on_a_busy_store_is_wallet_busy_and_keeps_the_action`, `create_action_busy_in_the_process_step_writes_nothing` (it replaces F5's `create_action_busy_in_process_action_keeps_the_action_for_a_sign_action`), `sign_action_busy_in_process_action_keeps_the_action_and_its_coins`, `sign_action_on_another_process_action_error_still_aborts`, `abort_action_on_a_busy_store_is_wallet_busy`, `internalize_action_on_a_busy_store_is_wallet_busy`, `a_store_error_that_is_not_busy_keeps_its_wallet_error_text`.
- The host's offer: `Wallet::create_action_offering(args, originator, offer: &[i64]) -> bsv_rs::Result<CreateActionResult>` (an inherent method; the `WalletInterface` `create_action` is unchanged and offers every coin) and its storage-level equivalent `StorageSqlx::create_action_offering(auth, args, offer) -> Result<StorageCreateActionResult>` (and `CreateActionDoor::offer`). The offer is the output ids of the change coins the host offers: the pre-check's dry-run pick (`ChangePick::DryRun { offer }`) and the locked set (`ChangePick::Within`, the pre-checked coins intersected with the offer) take from it only, so a coin outside it is never allocated, under concurrency too; an offer that does not cover the action, or an empty one, refuses `Insufficient funds:`. Why: bsv-wallet-cli held the coins it does not offer by flipping `outputs.change` to 0 before the call and restoring it after, a write after the broadcast (LOW's finding, bsv-low #828); with the offer the host never writes around the door. The trait's default refuses an offer it cannot enforce (`Invalid operation:`). Tests: `a_coin_outside_the_offer_is_never_allocated_under_concurrency` (eight coins, an offer of four, five concurrent calls: four funded, the fifth `InsufficientFunds`, the allocated set exactly the offer), `the_precheck_picks_within_the_offer`, `an_offer_that_does_not_cover_refuses_insufficient_funds`, `an_empty_offer_refuses_insufficient_funds`, `create_action_offering_spends_only_the_offer`.
- The door's types (`storage::traits`, re-exported): `CreateActionDoor`, `SignAndProcess`, `DoorSigner`, `CreateActionDone`, `DoorProcessed`, `DoorRefusal` (with `DoorRefusal::into_error(self) -> Error`, the refusal's error whichever step refused) and `WalletStorageWriter::create_action_at_door` (a default method: no implementor must change). Tests: `create_action_busy_in_the_process_step_writes_nothing` (a busy injected at the process step's write within `createAction`: `WalletBusy`, every row count, coin lock and `sqlite_sequence` counter unchanged, nothing cached, the same call repeated succeeds), `a_busy_status_write_after_the_broadcast_is_logged_and_healed_by_send_waiting` (the success with the txid, the marker, then the send-waiting pass sets `unproven` / `unmined`), `a_busy_status_write_after_a_sign_action_broadcast_is_its_success`, `a_root_unread_twice_refuses_as_a_service_error_naming_its_height`.
- `SqlxBroadcastMemory::with_pools(reader, writer)`; `SqlxBroadcastMemory::new(pool)` keeps one pool for both.
- Tests: `tests/store_write_lock_tests.rs` reproduces 517 on two raw connections over one file (`a_deferred_begin_that_read_first_answers_517_after_another_commit`), shows the same shape through `write_tx` waits and both commit across two stores and within one (`the_same_shape_through_write_tx_waits_and_both_commit_across_stores`, `..._in_one_store`), pins `query_only` and the pragmas (`a_write_on_pool_fails_under_query_only`, `both_pools_keep_the_pragmas`, `the_store_busy_display_prefix`), and pins `StoreBusy`'s scope (`a_unique_violation_is_not_store_busy`: 2067 converts to `SqlxError`; `the_writer_not_acquired_within_the_ceiling_is_store_busy`). In `create_action`: `the_tracker_is_never_asked_while_the_writer_is_held` (with `control_the_probe_sees_a_held_writer`), `a_caller_root_the_tracker_refuses_is_refused_before_any_allocation`, `a_beef_failure_refuses_with_nothing_written` (a missing ancestor: no provider asked, the coins, rows, labels, tags, baskets, links and the sequence counter unchanged), `a_coin_taken_after_the_precheck_is_skipped_and_the_precheck_runs_again`, `a_coin_taken_after_the_precheck_with_none_left_refuses_with_nothing_written`, `a_proof_stored_after_the_precheck_is_read_before_the_lock_on_the_second_try`; concurrency (review 2 F1, the reviewer's scratch race): `four_concurrent_creates_on_eight_coins_all_succeed` (at 87d3d43 two of four refused `Insufficient funds: need 1005, have 0`), `without_the_reservation_a_twice_lost_race_is_store_busy_never_insufficient_funds`, `a_refused_call_releases_its_reservation`. In `error.rs`: `every_store_busy_reason_is_wallet_busy_with_its_words`.

## [0.10.0] - 2026-10-20

The reorg below the user (bsv-stack-lean rulings 5 and 7 of 2026-10-20; the draft `corpus/scenarios/2026-10-20-reorg-below-the-user.md`). A minor: public monitor types change (`ReproveOutcome`, `ReproveTally`, `DEMOTION_WITNESSES` removed), `MonitorStorage` gains two methods, and an observable status changes (an action whose proof's root moved reads `unproven` on the local header read alone). This crate does not host bsv-tracker; the rule is written in its own reorg path.

### Changed

- Ruling 5: a stored proof is stale when, and only when, its root is not the active header's root at its height in the wallet's own headers. `reprove_block_hash` and `reprove_anchor` read the header at the proof's height before anything else; a kept root moves nothing and is not retried, and only proofs whose root moved are re-proved, `REPROVES_PER_PASS` (4) a pass, the rest on the next try. The review task does the same. Before, every proof citing a deactivated hash was fetched from the providers, and demotion needed the tracker's refutation and two "not mined" witnesses. Tests: `ruling_5_step_3_a_reorg_that_keeps_the_root_moves_nothing`, `ruling_5_the_root_read_decides_stale_and_an_unknown_never_does`.
- Rulings 7a and 7b: a proof whose root moved and has no replacement now is demoted: the action is `unproven` ("confirming"), its inputs stay allocated to it, its change stays spendable as an unproven creator's is, nothing is released and nothing is failed; only a competitor's checked proof fails it. Tests: `rulings_5_7a_7b_7d_steps_3_to_5_a_lost_root_keeps_the_coin_and_the_action_confirming`, `rulings_7a_7b_step_8_only_a_competitors_checked_proof_fails_the_action`.
- Ruling 7c: the BEEF walk reads every stored path, and every root of a stored BEEF, against the wallet's headers through the caller's tracker or else the storage's own, for every caller, the broadcast rebuild included. A refused path is not attached; the ancestor rides as raw bytes and the walk continues. Before, a checked stored path was merged unchecked when the caller passed no tracker. Tests: `ruling_7c_step_6_the_beef_carries_the_stale_ancestor_as_bytes` (red before this change), `ruling_7c_control_a_kept_root_merges_the_stored_path`.

### Added

- Ruling 7d: after a demotion the courier is asked once (`reask_lost_proof`, the broadcasters' status read). A broadcaster that knows the transaction ends the matter; only when none knows it is it announced, once (`MonitorStorage::announce_lost_proof`); a refusal is written on the request's history (`MonitorStorage::note_lost_proof_refusal`) and a competitor a double-spend word names is queued for the proof ask. No status moves on a courier's word. Tests: `ruling_7d_step_4_the_courier_word_announces_only_on_unknown`, `ruling_7d_step_4i_a_broadcaster_that_knows_it_is_not_told_again`, `ruling_7d_step_4_a_refusal_is_written_and_never_announced`.
- `RootRead`, `read_root`, `active_root_at`, `CourierWord`, `courier_word`, `LostProofReask`, `reprove_moved_anchor`, `reprove_moved_anchors`, `REPROVES_PER_PASS` in `monitor::reorg_ops`.

### Removed

- `ReproveOutcome::Deferred`, `ReproveTally::deferred` and `DEMOTION_WITNESSES`: a replacement above the proof gate no longer holds a stale proof in place; the proof is demoted and the proof pass stores the replacement when its header has aged.

## [0.9.0] - 2026-10-18

bsv-rs 0.7.0, whose default signing digest is the node's (the dispatch on FORKID and CHRONICLE, the SINGLE sentinel, an explicit scriptCode). caret `0.7.0` starts a new cargo compatibility line and bsv-rs types sit in this crate's public API, so this is a minor. No source change was needed: the crate builds no `SigningContext` and calls no bsv-rs signing template.

### Changed

- Declare `bsv-rs = "0.7.0"` by caret.

### Added

- `wallet::signer` computes its own BIP143 digest (ALL|FORKID over the locking script), so 0.7.0's change does not reach it. The test `the_digest_the_toolbox_signs_with_is_the_nodes_for_a_p2pkh_all_forkid_spend` pins that digest against bsv-script-lean v1.1.1 `corpus/signer/p2pkh.jsonl` row `signer-p2pkh-00001`: the digest `737019101a2340f7f56047d03ff616c4b858c6829c3fa25adac60bac72a906b3` and, signed and assembled as `sign_transaction` does, the txid `e418f32d280c6e1cc6f62d881a8db88469c3599e0eeb5d2711d6601c55c97a96`. Both are the control column of the row's record (`docs/records/20261017-020326-s3-147-signer-column-bsv-rs-s3.json`), which bitcoin-sv v1.2.3 `verifyscript` judged valid under the block and relay words. The record was cited, not re-run here.

## [0.8.0] - 2026-10-15

bsv-rs 0.6.0 is the home of the six hand-rolled primitives, and the stack's `deny.toml` is adopted. The crate keeps no hash and no varint of its own. bsv-rs types sit in this crate's public API (the `bsv_rs::wallet` re-exports, `WalletSigner::new`, `BlockHeader::from_transaction`), and caret `0.6.0` starts a new cargo compatibility line, so this is a minor.

### Changed

- Declare `bsv-rs = "0.6.0"` by caret. The six sites now call bsv-rs: `wallet::signer` `read_varint` (now `bsv_rs::primitives::from_var_int`), `double_sha256` (`sha256d`), `hash160` (`hash160`) and `write_varint` (`to_var_int`); `wallet::wallet` `write_varint` (`to_var_int`); `services::traits` `double_sha256` (`sha256d`). The copies are deleted.
- Remove the public `services::traits::sha256` and `services::traits::double_sha256`; callers use `bsv_rs::primitives::{sha256, sha256d}`. `txid_from_raw_tx`, `validate_txid` and `convert_script_hash` are unchanged.
- Move the remaining direct hashes onto bsv-rs: the txid helpers of `wallet` and `process_action`, the BRC-31 body hash of the storage client, the header hash checks, the address checksum and the tests. `sha2` and `ripemd` are no longer direct dependencies.
- The signer's transaction parser reads the node's canonical varint (bsv-rs 0.6.0 `Reader::read_var_int`, bitcoin-sv `serialize.h:315-340` at 6504a3af). A count or script length in a wider encoding than its value needs is refused, and a short varint is now a `SdkError` where it was a `TransactionError`.

### Added

- `deny.toml`, the stack's template byte for byte (bsv-stack-lean `template/deny.toml`). `cargo deny check` refuses one crate the toolbox still needs: `sha2` under `sqlx-core` and `sqlx-macros-core`, because sqlx 0.8.6 always enables `sqlx-core`'s `migrate` feature. The file is not edited locally; the wrapper is the template's ruling.

## [0.7.7] - 2026-10-12

- Declare `bsv-rs = "0.5.0"` by caret in the published libraries. The update loop can deliver compatible SDK patches to consumers without another library release; deployables keep their exact pins and committed locks.

## [0.7.6] - 2026-10-12

- Check incoming AtomicBEEF structure with or without a configured chain tracker; an incomplete stub is refused before storage in either case.
- Run the structural BEEF rule before the no-BUMP return in proof verification. Strict internalization refuses an unmined one-transaction stub before storing `input_beef`, matching [the reference's AtomicBEEF check](https://github.com/bsv-blockchain/ts-stack/blob/edf6e03/packages/wallet/wallet-toolbox/src/signer/methods/internalizeAction.ts#L113-L115).
- Validate stored BEEF structure with or without BUMPs. A body with unsourced inputs falls back to the recursive walk, carrying locally held proven parents; only a valid stored graph can end that walk. Match [the reference's missing-ancestor refusal](https://github.com/bsv-blockchain/ts-stack/blob/edf6e03/packages/wallet/wallet-toolbox/src/storage/methods/getBeefForTransaction.ts#L456-L474).
- Validate the final `build_input_beef` graph for every assembly, including bodies without BUMPs or a tracker. An invalid assembly returns an error instead of transaction data.
- Add synthetic regression pins for refusal without storage, recovery of the proven parent, and strict internalization of the wallet's own assembly, with controls for stored structure, final invalid assemblies and the tracker-less local walk. See [toolbox #23](https://github.com/Calhooon/bsv-wallet-toolbox-rs/issues/23).
- Pin `bsv-rs` to `=0.5.0`, retaining its streaming mining, lone-leaf and work-budget checks. No API or database migration; previously accepted incomplete bodies now fail validation and require complete ancestry.

## [0.7.5] - 2026-10-12

bsv-rs 0.4.5 (the lone leaf at offset 0 only; the LOCAL work bound inside one input's script); no behavior change under the defaults. The L2 re-pin of bsv-stack-lean item 2. The known-ancestor witnesses of #69 (a declared known ancestor is txid-only in the result BEEF, ts-stack #660 parity) landed before this release.

### Changed

- bsv-rs 0.4.5: the lone leaf at offset 0 only; the LOCAL work bound; no behavior change under the defaults.

## [0.7.4] - 2026-10-10

No count and no broadcaster word writes `failed` or `invalid`, in the monitor's paths and on the immediate post of `createAction`, `signAction` and `internalizeAction` (bsv-stack-lean #66, the two items #65 left open and the immediate paths; the tracker's rule, bsv-stack-lean `docs/charters/tracker.md` sections 2 and 10: every broadcaster word is a hint that schedules a re-ask, never an age-out word, and `conflicted` is a mined competitor's proof checked against our headers). A `sending` transaction ends with a proof, with a competitor's checked proof, or by the host's explicit retire, `StorageSqlx::retire_undeliverable_txid`, the only way it ends without a proof.

### Fixed

1. **A count of proof attempts writes no word.** `synchronize_transaction_statuses` wrote a request `invalid` and its transaction `failed` through the release rule once its attempts passed the limit (144 on mainnet, 10 off it; Calgooon/zanaadu-v2#368) and no source held it. Now past the limit nothing is written: the request stays in the proof set and every header's pass asks for it again, without end. The hold checks stay and only say in the log which case it is (`proof_backstop_held`, `proof_backstop_past_count`). The reference, past its limit, resets the request to `unsent` for up to `maxRebroadcastAttempts` rebroadcast cycles and then writes it `invalid` (ts-stack@edf6e03 wallet-toolbox `src/monitor/tasks/TaskCheckForProofs.ts:130-158`; its limits are 144 on main and 100 otherwise, `src/monitor/Monitor.ts:125-126`, so the toolbox's 10 off mainnet is not the reference's at this pin). Witnesses: `the_145th_proof_attempt_with_no_source_holding_it_writes_no_word_and_is_asked_again` and `the_11th_proof_attempt_off_mainnet_with_no_source_holding_it_writes_no_word`, red at 0.7.3.
2. **A broadcaster's definitive word is a hint.** In `send_waiting_transactions` a 465, every other `status_codes::is_rejection` code, Arcade's `REJECTED` and a double-spend word (a competitor named or not) took the release rule to `failed` (`invalid` or `doubleSpend`). Now the status sources are read once, as before (a transaction they hold is promoted); otherwise the word is recorded on the request's history, the re-ask waits for the cadence of 0.7.3, the transaction keeps its word, its inputs stay locked and its change is not written off. A competitor the word names (`competingTxs`) is queued on the request's history (`competitorsQueued`). Arcade's pushed `REJECTED` and `DOUBLE_SPEND_ATTEMPTED` (`MonitorStorage::mark_transaction_rejected_by`) are hints the same way: the refusing broadcaster is remembered, the word noted, the competitors queued; 476 stays unrecorded.
3. **A competitor's checked proof is the one evidence for the double-spend word.** `synchronize_transaction_statuses` first asks for every queued competitor through the proof path's sources (`get_raw_tx`, then `get_merkle_path`; no spender is looked up): the competitor's bytes must hash to its txid and spend one of our inputs, and its proof's root must meet our `ChainTracker` at its height under the proof gate (the check of `ingest_merkle_proof`; Rule 28's bind-then-prove of 0.6.0 with the name taken from the broadcaster's word). Then the existing word is written by the existing path, the release rule with `doubleSpend` (`retire_undeliverable_tx`); anything less writes nothing and the competitor stays queued. Witnesses (`src/storage/sqlx/broadcaster_hint_tests.rs`), red at 0.7.3: `a_465_naming_a_competitor_without_its_proof_writes_no_word_and_queues_it`, `a_465_naming_a_competitor_whose_proof_meets_our_header_writes_the_double_spend_word`, `every_rejection_code_is_a_hint_that_keeps_the_word`, `a_double_spend_word_naming_no_competitor_writes_no_word_and_schedules_the_reask`, `an_arcade_double_spend_or_rejected_event_is_a_hint`, `a_competitor_proof_off_our_headers_or_bytes_that_spend_nothing_of_ours_write_no_word`.
4. The vector `tests/vectors/arcade_status_verdicts.json`: `toolbox_push` for the four refusal bodies (`push_rejected_467`, `push_rejected_466_conflict`, `push_double_spend_attempted`, `push_rejected_lower_case`) is `none`, and its outcome list no longer offers `invalid` or `double_spend` for the push. Six tests that asserted the old words now assert the rule (four in `un_fail_recovery`, two in `tests/monitor_tests.rs`, which reach the release rule through the host's explicit retire), as do four of the attempt-backstop tests; one backstop test whose case `tests/retire_rejected_tests.rs` covers is removed.

5. **A refusal on the immediate post is a hint.** `createAction` and `signAction` (`update_transaction_status_after_broadcast`) and `internalizeAction` (its post of a new transaction) wrote the transaction `failed` and its request `invalid` or `doubleSpend` on a 465, any other refusal or a double-spend word, released its inputs, wrote its change (an internalized transaction's outputs) off, and returned the word as an error ("Transaction broadcast failed for txid ...", "internalized tx ... rejected by network"). Now they take the hint of item 2: the status sources are read once (a transaction they hold is `unproven`), otherwise the word is recorded on the request's history (`immediateBroadcastHint`), the request is left `unsent` for the send-waiting re-ask on the cadence, a competitor the word names is queued (`competitorsQueued`; a refusal that names a competitor now classifies as `DoubleSpend` so the competitor is carried), and the transaction keeps its word with its inputs locked. The caller receives no error for a broadcaster's word: `createAction` and `signAction` return the txid (and the signed transaction) with `sendWithResults` `sending`, BRC-100's word for a transaction not yet proven (BRCs@ed1b015 `wallet/0100.md:705-708`); `internalizeAction` returns `accepted`. A transport fault or an orphan hold on the immediate post takes the same hint (it left the request `sending` with no note). What stays an error is the caller's or the wallet's own fault: malformed arguments, a signing failure, insufficient funds, a storage failure, and a broadcast the wallet could not build (no BEEF), which nothing posted and which is now aborted through `abort_action`. The reference throws `WERR_REVIEW_ACTIONS` with `sendWithResults` `failed` and writes `failed` on these words (ts-stack@edf6e03 wallet-toolbox `src/Wallet.ts:1525-1551`, `src/utility/aggregateResults.ts:29-44`, `src/storage/methods/attemptToPostReqsToNetwork.ts:209-212`); this crate departs from it here by the tracker's rule. Witnesses (`tests/immediate_broadcast_hint_tests.rs`), red at the first half of this release: `create_action_answered_465_naming_a_competitor_is_a_hint_not_an_error`, `create_action_answered_a_double_spend_word_naming_no_competitor_schedules_the_reask`, `a_status_source_holding_it_on_the_next_pass_promotes_it`, `create_action_whose_post_reaches_no_broadcaster_is_the_same_hint`, `sign_action_answered_465_is_a_hint_not_an_error`, `internalize_action_answered_465_is_a_hint_not_an_error`. Eleven older tests that asserted the release now assert the rule (eight in `process_action`, two in `internalize_action`, one in `tests/caller_complete_funding_tests.rs`).

### Upgrading

- A host that read the immediate post's error as "the transaction failed and its inputs are released" (bsv-wallet-cli maps "Transaction broadcast failed" to `BROADCAST_REJECTED`) now receives a result: the txid with `sendWithResults` `sending`. The inputs are not released; they stay locked until a proof, a competitor's checked proof or the host's retire (`retire_undeliverable_txid`). `MonitorStorage::mark_transaction_rejected` stays a host's explicit act; no path of the crate calls it on a broadcaster's word. The remote `StorageClient` still sends `updateTransactionStatusAfterBroadcast` its legacy bool; what a remote server writes on `false` is that server's.
- Nothing stored is migrated. A request's `history` may carry `competitorsQueued`. A request an earlier release wrote off stays `invalid` and the unfail canary keeps watching it. A host that relied on the toolbox failing a refused or long-unproven transaction by itself retires it by its explicit act, `StorageSqlx::retire_undeliverable_txid`, or leaves it re-asked. One public item added: `MonitorStorage::queue_competitor_proof_asks`, with a default that queues nothing. Rollback: pin 0.7.3.

## [0.7.3] - 2026-10-10

A broadcaster's word is a hint that schedules a re-ask and writes no word (bsv-stack-lean #65; the tracker's rule, bsv-stack-lean `docs/charters/tracker.md` section 2). No number of transient words, 400s or faults retires a transaction the wallet handed to the broadcasters; the one retire is the host's explicit act, `StorageSqlx::retire_undeliverable_txid`.

### Fixed

1. `send_waiting_transactions` retired a transaction once its attempts passed six, whatever the words were (ARC's 400 for a request it could not read, a 5xx, a 429, a transport fault): the alive check, its inputs released on an `is_utxo` hint, its change written off, the transaction `failed`. Now a transient word, an orphan-mempool hold or a fault leaves the request `unsent` with every provider's word recorded on its history (`{"notes": [{"what": "sendWaitingHint", ...}]}`, the newest 32 kept), the transaction `sending`, its inputs locked, and the next re-ask waits for `services::cadence::send_waiting_reask_minutes`: 1, 2, 4, 8, 16, 32 minutes, then every 64, never ending. A pass posts only the requests that are due. The reference counts a service error and keeps the request sending (ts-stack@edf6e03 wallet-toolbox `src/storage/methods/attemptToPostReqsToNetwork.ts:213-215`). A definitive rejection (465 and the other `is_rejection` codes, Arcade's fatal words) and a double spend keep their release-rule path; the status sniff of that path no longer reads a service error as "invalid".
2. `abort_abandoned` (the `fail_abandoned` task, every five minutes with a five-minute timeout by default) failed every `sending` transaction past the timeout, with the same release of its inputs and write-off of its change: a retire by age of the transactions item 1 keeps announced. It now ages out only `unsigned` and `unprocessed`, as its trait doc said and as the reference does (`src/monitor/tasks/TaskFailAbandoned.ts:41`; `src/storage/StorageProvider.ts:712` lists `sending` as unabortable). The change of a `sending` transaction stays out of coin selection, as before.
3. `Arc::post_beef`'s doc said a V2 BEEF "will be converted automatically" to V1. The code never converted a version and need not: the pinned ARC (e7efc5b) parses V2 (bsv-stack-lean #64). The doc now says the BEEF is posted as written.
4. The witnesses: `seven_transient_words_keep_the_transaction_announced_with_a_scheduled_reask` and `fail_abandoned_never_retires_an_announced_transaction` (`tests/monitor_tests.rs`), red at 0.7.2 (`failed`) and green here; `a_beef_v2_is_posted_as_written` (`tests/arc_broadcast_body_tests.rs`) pins what `post_beef` does. Two tests that pinned the old retires now say the opposite: `transport_dead_after_retries_retires_nothing`, `test_abort_abandoned_leaves_sending_status`.

### Upgrading

- Nothing stored is migrated. A host that relied on the toolbox retiring an undeliverable transaction by itself (after seven attempts, or five minutes in `sending`) now retires it by its own explicit act, `StorageSqlx::retire_undeliverable_txid` (the alive check first, each input released only on its own chain verification), or leaves it to be re-asked. A request's `history` column now carries the notes above. One public item added: `services::cadence::send_waiting_reask_minutes` and its two constants. Rollback: pin 0.7.2.

## [0.7.2] - 2026-10-10

The ARC provider posts a BEEF in a form ARC reads, and reads ARC's 400 as a request ARC could not read, never as the transaction's rejection (bsv-stack-lean #63, finding F2 of its reading of the broadcast body at the pins).

### Fixed

1. `Arc::post_beef` on the full-BEEF path (an unproven ancestor this ARC has not seen, or an EF that could not be built) posted the bytes as handed in, hex, as `{"rawTx": hex}`. `internalizeAction` hands it the caller's AtomicBEEF, and ARC tells a BEEF by its bytes 2 and 3 and has no case for the BRC-95 prefix: at arc@e7efc5b the AtomicBEEF goes to the raw-transaction parse and is refused 400 before any validation (`internal/validator/helpers.go:36-58`, `internal/api/handler/default.go:405-414, 601-640`). The provider now strips the prefix and posts the plain BEEF as `application/octet-stream` to `/v1/tx` (`parsers.go:20-61`); the reference posts the BEEF without the prefix (ts-stack@edf6e03 wallet-toolbox `src/services/providers/ARC.ts:320-340`). Every other path is unchanged: EF when every ancestor is proven, the reduced send of 0.3.56, `/v1/txs` for a batch.
2. Classic ARC's 400 was read as a definitive rejection, so `send_waiting` retired the transaction on it. At arc@e7efc5b a 400 is a request ARC could not read (a content type, a hex error, a callback option, a body its intake does not parse: `default.go:304-309, 393-401, 631-634`), never a verdict on a parsed transaction. It is now a request fault: transient (`service_error`, note `postRawTxRequestFault`), a hint that schedules the re-ask, never the transaction's rejection. The post is retried in the other form ARC reads: the plain BEEF as bytes is re-posted once as the reference's `{"rawTx": hex}` (note `postBeefRetryJson`), and an EF or a reduced send ARC cannot read falls back to the full BEEF. `status_codes::is_request_fault` is new. `status_codes::is_rejection` still lists 400 for Arcade, whose 400 can carry a validator verdict (arcade@1ae1208 `services/api_server/handlers.go:891-896`); the Arcade provider is unchanged.
3. The witnesses: `tests/arc_broadcast_body_tests.rs`, against the six rows of the broadcast-body replay (`tests/vectors/broadcast_body/`, three AtomicBEEFs and the same three BEEFs) and a mock ARC that reads a body as its intake at e7efc5b does. At 0.7.1 two AtomicBEEF rows were refused 400 and ARC's 400 retired the transaction through `send_waiting`; at 0.7.2 every row is read and the transaction's word is unchanged. Ten tests that matched the old hex body now match the bytes and the type.

### Upgrading

- Nothing stored changes and nothing is migrated. No public item changed; one was added (`status_codes::is_request_fault`). An ARC behind a proxy that refuses `application/octet-stream` with a 400 gets the JSON form on the re-post. Rollback: pin 0.7.1.

## [0.7.1] - 2026-10-10

The crate depends on bsv-rs 0.4.3 (was 0.4.1). bsv-rs 0.4.3 reads a raw transaction with no output as invalid bytes, as one with no input has been since 0.4.1 (bsv-stack-lean #59; the node's rule, bsv-script-lean@87f0461 `lean/BsvScript/TxRules.lean:85-86`). Through it the crate also takes bsv-rs 0.4.2's whole-path rules. `createAction` honours `trustSelf: 'known'` before it verifies the caller's `inputBEEF`, as the reference does.

### Changed

1. bsv-rs 0.4.3. A caller resolving 0.7.0 fresh already got 0.4.3 by the caret; this release makes it the floor.
2. A BEEF carrying a transaction with no output is refused wherever the crate reads or verifies one: `Error::InvalidBeef { kind: NoOutputs, .. }` at `internalizeAction` (`tx`) and `createAction` (`inputBEEF`), and "BEEF structure is invalid" from `verify_valid`. `transaction::Kind` gains `NoOutputs`, so an exhaustive `match` on the `kind` of `Error::InvalidBeef` needs the arm.
3. A txid-only entry is read on its own (bsv-rs 0.4.2): valid when a BUMP of the same BEEF proves its txid, refused as `StubNotProven` otherwise, whatever `allow_txid_only` says. The crate calls `verify_valid(true)` in three places: `verify_beef_merkle_proofs` at `internalizeAction`, `validate_stored_beef` on a stored `input_beef`, and the built `inputBEEF` under a chain tracker. When the BEEF also carries a BUMP, an unproven txid-only entry was accepted at all three. Now internalize refuses it and a stored `input_beef` is discarded and the transactions are looked up again; `createAction` refuses it unless the caller sets `trustSelf: 'known'` (item 4). The reference refuses every txid-only entry at internalize, so this moves the crate toward it there.
4. `createAction` with `trustSelf: 'known'`: every txid-only entry of the caller's `inputBEEF` that an input reaches and no BUMP of that BEEF proves is resolved from the wallet's own storage before `verify_valid`: its bytes and, where storage holds it, its proof, or else its stored ancestry. The BEEF verified carries no unproven txid-only entry. The wallet honours an entry its storage holds; it refuses one storage does not know, as `ValidationError` naming the txid ("not known to this wallet"); it drops one no input reaches. Without `trustSelf` such an entry is read as in item 3. The reference: ts-stack@edf6e03 wallet-toolbox `src/storage/methods/createAction.ts:876`, `893-896`, `906-911`, `923-963`, `996-1002`. 0.7.0 on bsv-rs 0.4.1 accepted the entry unread.
5. `Wallet::create_action` passes the wallet's own `trustSelf` (`WalletOptions.trust_self`, `"known"` by default) when the caller names none, as the reference's `Wallet.ts:1150-1151` does; before this release the option was never passed to storage.
6. Two `beef_verification` tests re-read for item 3; no fixture carries a transaction with no output into a BEEF. Four `createAction` tests witness item 4 (`trust_self_known`), one `Wallet` test item 5.

### Upgrading

- Nothing stored changes and nothing is migrated. No public item changed. A caller of `Wallet::create_action` that wants a txid-only entry refused rather than resolved from storage builds the wallet with `WalletOptions { trust_self: None, .. }`. Rollback: pin 0.7.0 and bsv-rs `=0.4.1`.

## [0.7.0] - 2026-10-09

The 0.3 line of bsv-rs leaves the wallet: the crate depends on bsv-rs 0.4.1, whose streaming BEEF reader refuses a BEEF only for invalid bytes and never for its size or its counts. The wallet takes the same posture at its own doors: a valid BEEF is never refused, or cut short, for its size or its counts, anywhere in the crate; a refusal is for invalid bytes only, and names the byte and the kind.

### Changed, breaking

1. bsv-rs 0.4.1 (was 0.3.35). bsv-rs types are in this crate's public API (the re-exported `bsv_rs::wallet` arguments and results, `Error::SdkError(bsv_rs::Error)`, the `ChainTracker` and `Beef` parameters), so a caller moves its own bsv-rs to 0.4 with this release. The crate never named `BeefLimits` or `from_binary_with_limits`, so the limits' lost verdict moves nothing here.
2. `Error` gains `InvalidBeef { offset, kind }` (`Error` is not `#[non_exhaustive]`; an exhaustive `match` needs the arm). `kind` is bsv-rs's `transaction::Kind`.
3. A stranger's BEEF is read by bsv-rs's `BeefStream` before the in-memory parse, at `internalizeAction` (`tx`) and at `createAction` (`inputBEEF`), through the new `storage::sqlx::refuse_invalid_beef_bytes`. Invalid bytes are `Error::InvalidBeef` with the offset and the kind, where 0.6.0 gave a `ValidationError` with the parser's text and no offset. A transaction with no input is now refused at both doors (`NoInputs`, the node's rule): 0.6.0 internalized one when no chain tracker was set. The graph and the roots stay with each door's own verification.
4. The ancestor walk that builds a BEEF (`createAction`'s input BEEF, the broadcast rebuild, `listOutputs` with entire transactions) reaches the proven anchor at any depth. 0.6.0 skipped every unproven ancestor past depth 12, after the reference's `maxRecursionDepth` (which throws there), and the BEEF it built then missed those ancestors.

### Named, not routed around

- The two doors receive the BEEF as one byte vector (the `WalletInterface` argument, and over JSON-RPC one request body), and the in-memory `Beef` holds it whole after the stream has read it: memory is linear in the BEEF, never a refusal.
- A stored `input_beef` and a `raw_tx` are each one SQLite row, held whole when read; a sync chunk carries at least one row whole however large (`max_rough_size` pages, it never refuses).
- `MAX_PROOF_FETCHES_PER_WALK` (8) bounds the merkle-path requests of one walk; past it an ancestor rides unproven and the walk goes on, so the BEEF stays valid, only larger.

### Upgrading

- Move the caller's bsv-rs to 0.4 (0.4.1 or later) together with this crate.
- A `match` on `Error` adds `InvalidBeef`. A caller that read `ValidationError("Failed to parse AtomicBEEF: ...")` or `ValidationError("inputBEEF: invalid BEEF format: ...")` for bad bytes now reads `InvalidBeef`.
- A BEEF with an input-less transaction, internalized by 0.6.0 without a chain tracker, is refused. A transaction with no input is invalid by the node's rule; whether any sender emits one is not known.
- No stored data changes and nothing is migrated. Rollback: pin 0.6.0 (and bsv-rs 0.3.35).

(bsv-stack-lean `docs/charters/beef-of-any-size.md`; `docs/p0/align-toolbox.md`.)

## [0.6.0] - 2026-10-09

Rule 28, the second pass, from the owner's two rulings on 0.5.0's open questions: the wallet keeps no header store of its own, the header service is the one headers machine; and a positive unspent answer from an explorer is a hint and never a verdict, the wallet's shared storage is the verdict for its own devices' spends, and a stranger's spend of our output becomes a chain fact only by the spending transaction's merkle proof checked against our headers. No limit changed.

### Removed, breaking

1. The embedded header store is deleted: the `chaintracks` module (`Chaintracks`, `ChaintracksOptions`, `ChaintracksClient`, `ChaintracksManagement`, `ChaintracksInfo`, `ChaintracksStorage` and its memory and SQLite backends, `BulkIngestor`, `LiveIngestor`, `BaseBlockHeader`, `LiveBlockHeader`, `HeightRange`, `InsertHeaderResult`), its root re-exports and the `chaintracks_demo` example. Nothing in the crate built the store, and it checked no proof of work, difficulty rule, checkpoint or ancestry. Every header question goes to the header service (`chaintracks_url`, then `bhs_url`) and is an error without one. `Chain` is now defined in `services` (`bsv_wallet_toolbox_rs::Chain` and `services::Chain` are unchanged paths; `chaintracks::Chain` is gone).

### Changed, breaking

2. A stranger's spend is `Spent` only by proof. `WalletServices::is_utxo` answers `UtxoVerdict::Spent` only when a provider names the spending transaction, that transaction's own bytes have an input that is the outpoint, and `get_merkle_path` returns its path (which it does only after the root met the header service's header). Two explorers agreeing the outpoint is not in the unspent set, which was `Spent` in 0.5.0, is the new `UtxoVerdict::SpentHint`; so is a named spender whose bytes name the outpoint with no proof held. With no header service no spender is asked for and nothing is `Spent`. `UtxoVerdict::from_status` maps an explorer's negative to `SpentHint`. New: `WhatsOnChain::get_spender` (the `tx/{txid}/{vout}/spent` route, the explorer as the courier of a name that is then checked).
3. Storage writes a spend only from a proof. The terminal value of `locked_input_checks.last_verdict` is `spent-proven` (`LOCKED_VERDICT_SPENT_PROVEN`), written only for `Spent`. A hint is `spent-hint` and stays on the re-check backoff. `LockedInputVerdict` gains `SpentHint` and `LockedInputReport` gains `spent_hints`. The chain-knowledge read that made a two-explorer negative terminal is removed from `recheck_locked_inputs` and the poisoned-chain retire (one status request fewer per negative). `utxo_verdict` delegates to `is_utxo`.
4. "Unspent" from any provider is a hint, and the type says so: `UtxoVerdict::Unspent` is renamed `UtxoVerdict::UnspentHint`, `is_unspent()` is `is_unspent_hint()`. Behavior is unchanged: one provider's positive gives the answer and a locked input of a failed transaction is released on it.
5. `MockWalletServices::is_utxo` answers a negative as `SpentHint`; `MockWalletServicesBuilder::spends_are_proven(true)` makes it `Spent`. With no `is_utxo_response` configured the mock derives the answer from `get_utxo_status_response`.

### Changed

6. The cadence of the stranger's-spend check is named in one place, `services::cadence`, in the rule's words: which outpoints are asked about, how often per outpoint (`stranger_spend_recheck_minutes`: 1 minute doubling to 64), when it ends, the pace within a pass (`STRANGER_SPEND_LOOKUP_PACE`), and who starts a pass. No number changed. `locked_input_backoff_minutes` and `LOCKED_INPUT_BACKOFF_CAP_MINUTES` stay exported, defined there.

### Upgrading

- A caller of the `chaintracks` module points at a header service (`ServicesOptions::with_chaintracks_url`); there is no replacement in this crate.
- A `match` on `UtxoVerdict` renames `Unspent` to `UnspentHint` and adds a `SpentHint` arm. Treat `SpentHint` as "keep locked, ask again"; it is not a spend.
- A `WalletServices` implementation returns `Spent` from `is_utxo` only when it holds the proof described above.
- A reader of `LockedInputReport` adds `spent_hints`; a reader of `locked_input_checks.last_verdict` reads `spent-proven` as the terminal value.
- Stored data, no migration: a `locked_input_checks` row whose `last_verdict` is `spent` (written by 0.5.0 or earlier on two explorers' agreement) is no longer terminal. It is due at once and is decided again: released on an unspent hint, terminal on a proof, otherwise back on the backoff (at most one lookup per row per 64 minutes). Rolling back to 0.5.0 reads `spent-proven` and `spent-hint` as non-terminal and re-checks them; nothing is unreadable.

### Not verified against a live service

- The WhatsOnChain `tx/{txid}/{vout}/spent` route and its `txid` field were exercised against a local fixture only (the shape is the one bsv-wallet-cli reads). If the live shape differs no spender is ever named, no spend is ever `Spent`, and a spent locked input stays locked on the 64-minute backoff; nothing is released on it.
- The Bitails unspent route of 0.5.0 stays unverified, as recorded there.

(bsv-stack-lean `NORTH-STAR.md`, Rulings, 2026-10-09; `docs/p0/rule-28-toolbox-2.md`.)

## [0.5.0] - 2026-10-09

Rule 28: a third-party chain explorer is a break-glass read. The primary truth of the chain is headers and merkle proofs (the header service, a BEEF's own BUMPs, our own storage). Every explorer request in the crate was judged by one test, what header, proof or own-index answer we already hold for the question: where one exists the request is removed; where none can exist the request stays, named at the site, with the explorers as each other's fallback (a rotating start, a negative only from a second provider, "could not look" never "nothing there"). The numbering is the fix list's. No limit changed.

### Removed, breaking (the deletions)

1. `get_height` asks no explorer. The tip height is the header service's tip header's height (`chaintracks_url`), then the Block Header Service (`bhs_url`), then an error. With neither configured `get_height`, and so a block-height `n_lock_time_is_final`, is an error instead of WhatsOnChain's or Bitails' number. `WhatsOnChain::get_chain_info`, `WocChainInfo` and `Bitails::current_height` are removed.
2. The script hash history is a chain scan and is no longer built by default. `WalletServices::get_script_hash_history`, the `Services` provider collection, `WhatsOnChain::get_script_hash_history` (and its confirmed and unconfirmed halves) and `Bitails::get_script_hash_history` exist only under the new cargo feature `break-glass-script-history` (off by default, not part of `full`). Under the feature the trait method has a default body. `ServicesCallHistory::get_script_hash_history` is `None` without the feature. The result types stay.
3. The Bitails tip, header and root reads are removed: `Bitails::get_current_height`, `get_latest_block`, `get_header_by_height`, `is_valid_root_for_height`. `Bitails::get_status_for_txids` no longer reads the tip to count confirmations: a transaction Bitails places in a block is reported `mined` at `depth` 1, and a tip outage can no longer fail the status read.
4. The embedded header store's four explorer ingestors are removed: `BulkCdnIngestor`, `BulkWocIngestor`, `LivePollingIngestor`, `LiveWebSocketIngestor`, their option and wire types, and the `chaintracks::ingestor` module. They stored headers from WhatsOnChain and a CDN with no proof of work, difficulty, checkpoint or ancestry check. The store, its storage backends and the `BulkIngestor` and `LiveIngestor` traits stay; the store has no source in this crate and is documented as not a source of truth. The dependencies `tokio-tungstenite` and `url` go with the ingestors.

### Changed, breaking (the fallback shape of what stays)

5. An output's spend is asked of two explorers. `get_utxo_status` gains Bitails as a second provider, rotates its starting provider per call, returns a positive from the first provider that gives it, returns a negative only when both give it, and answers `status: "error"` with `is_utxo: None` for anything else. `WalletServices::is_utxo` returns `UtxoVerdict` (`Unspent`, `Spent`, `Unknown`) instead of `Result<bool>`: an outage is `Unknown`, where it was `false` or an error that four callers read as spent. `UtxoVerdict` now lives in `services` (its `storage` re-exports stay) and gains `from_status` and `is_unspent`. `abort_abandoned` schedules the locked-input re-check when it could not look.
6. A break-glass merkle root needs both explorers. Under `break_glass_explorer_headers`, with the header service giving no answer, `FallbackChainTracker` asks WhatsOnChain and Bitails: `true` when both name the asked root (the only explorer answer that is cached), `false` when both name one other root, an error otherwise. `with_break_glass_woc` and `break_glass_woc` are replaced by `with_break_glass_explorers` and `break_glass_explorers`.
7. The break-glass header by hash (`hash_to_header`) rotates its starting explorer, falls through to the other on a fault, answers `NotFound` only when both have no such header, and takes an answer only when its fields hash to the hash asked for. Bitails is read at `block/{hash}`, which carries the height; before, its header came back at height 0.
8. `get_merkle_path` fetches and returns no proof when no header service is configured. Before, the root check was skipped and the provider's proof was returned unchecked. The answer is `merkle_path: None` with a fault note, never "not mined".
9. `GetRawTxResult` gains `could_not_look` (and `is_not_found()`). With no bytes, "not found" is every explorer answering "no such transaction"; one that could not look makes the absence unknown. Before, a fault followed by a 404 came back with no error.

### Changed

10. Every remaining explorer request carries its reason at the site: the question, why no header, proof or own index answers it, and that it is a break-glass read. The broadcasts (a write) and the two price reads (not a chain question) are named as outside the rule's test.

### Upgrading

- Configure a header service (`ServicesOptions::with_chaintracks_url`). Without one, `get_height` is an error and `get_merkle_path` returns no proof.
- A `WalletServices` implementation changes `is_utxo` to return `UtxoVerdict`, and drops `get_script_hash_history` unless it builds with `break-glass-script-history`.
- A literal `GetRawTxResult { .. }` adds `could_not_look: false`.
- A caller of `FallbackChainTracker::with_break_glass_woc` passes the Bitails API base as well.
- A host that fed the embedded header store from the removed ingestors points at a header service instead.
- No stored data changes and there is no migration.

### Not verified against a live service

- The Bitails unspent route (`scripthash/{hash}/unspent`) and its field names are not in the TypeScript reference, which asks WhatsOnChain alone, and were exercised against a local fixture only. If the live shape differs, Bitails answers "could not look", no negative is confirmed, and locked inputs stay locked and are asked about again; nothing is released on it.

(bsv-stack-lean Rule 28, `docs/p0/rule-28-explorer-calls.md` section 1.)

## [0.4.2] - 2026-10-09

### Changed

- The `bsv-rs` floor moves from `0.3.20` to `0.3.35`, the latest on crates.io. A consumer's lock can no longer hold this crate on a `bsv-rs` older than 0.3.35. No code changed and no limit changed.

## [0.4.1] - 2026-10-08

### Fixed

- One broadcaster's refusal is final only when no other source holds the transaction. An Arcade `REJECTED` (or conflict) pushed on the status stream now goes through `MonitorStorage::mark_transaction_rejected_by`: when another broadcaster accepted the transaction (a bare acceptance does not overrule a conflict), or the network holds it by a status source or another broadcaster's own status read, nothing is failed and the transaction stays for the proof task. The 2026-10-07 oversize post (Arcade 460 "missing input source data", GorillaPool ARC accepted, mined at 970030) was failed with its 47,377-sat change hidden.
- The auto-unfail canary asks every source: the status sources, then each configured broadcaster's own status read (`WalletServices::get_broadcaster_statuses`, new, default empty) and a merkle path the chain tracker accepted, not only the source that refused the transaction.
- The proof attempt backstop reaches every req the proof task checks. `synchronize_transaction_statuses` counted an attempt only for a req the status sources called mined, so a broadcast transaction that no source holds and no broadcaster refused stayed `unproven` with attempts 0, its change spendable and its inputs locked, forever. Now a status pass that finds no proof is an attempt, as in the TypeScript `TaskCheckForProofs`, and once `attempts` is greater than the reference's limit (`unprovenAttemptsLimitMain` 144, `unprovenAttemptsLimitTest` 10) the req goes `invalid` and the transaction `failed` through the release rule (`retire_undeliverable_tx`: one more live status read, its own outputs unspendable, each input released only on its own `is_utxo`). A req a source still holds is never written off by the count alone: the status sources say known or mined, or the broadcast memory has a seen or mined row no older than 2 hours. A status source that cannot answer, a closed proof gate and a `sending` req count nothing.
- A req the status sources call mined but that no merkle path arrives for is no longer set `invalid` at 144 attempts with its transaction left `unproven`; it keeps counting and waits for its proof.
- A written-off req restarts at attempts 0, so the auto-unfail canary asks about it hourly (it reads `attempts` as its own counter and would have asked daily).

### Tests

- Pinned: `create_action` marks a caller-named input that storage holds (a pf head in its basket) `spent_by` with the wallet's change, and `list_actions` lists both inputs from storage. This was already the behavior; a caller input storage does not hold (known only from `inputBEEF`) has no row to mark, as in the TypeScript toolbox.

(Calgooon/zanaadu-v2#357, #368.)

## [0.4.0] - 2026-10-08

### Changed, breaking

- No tracker, no proof: with no chain tracker attached, every path that stores a merkle proof refuses it (`ProofIngestOutcome::TrackerUnavailable`); proofs already stored unchecked are checked once on the next read and demoted if the tracker refutes them (a new table records the checks, created on open). The BEEF builder's own proof fetch and compaction follow the same rule.
- No explorer in the proof path: WhatsOnChain is no longer asked for headers unless `break_glass_explorer_headers` is set (off by default, every call logged at warn), and never overrules the configured header service.
- One verdict per Arcade client: `txStatus` decides on a 2xx (REJECTED is a failure, an unknown word an invalid response, IMMUTABLE serves the proof, 476 is retryable, 466 is a conflict), and the reorg words `reorg_reanchor` and `reorg_unmined` schedule a re-check instead of changing a status.

(bsv-stack-lean #35, #48, #49.)
