### Changed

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
  user (the merge path) posts once more while the payment is held with no
  node's word on record, and nothing after; asserted by
  `one_post_per_presentation_and_none_once_a_node_holds_it`. The door adds no clock and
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
