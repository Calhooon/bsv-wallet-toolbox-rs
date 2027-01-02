# SQLx Storage Module
> SQLite-based persistent storage implementation for wallet state.

## Overview

The stored sendWith path in `process_action.rs` resolves user-scoped handles, rebuilds BEEF before the writer, commits `unsent`/`sending`, posts without the writer, then records every instance's word (the `processActionPost` note on `proven_tx_reqs.history`, `record_stored_post_words`: `reqStatus` and `attempts` as the request stands before the status writes, the per-instance `words`, the reference's four counts, `serviceError` when no broadcaster answered; capped at 32 notes). The one-call composition (`create_action` with `signAndProcess`) and `sign_action`'s post (#330) post from the wallet and hand the per-instance words to `update_transaction_status_after_post`, which writes the same note before the status writes (#187, the owner's ruling 18.5 (a)); signed noSend outputs retain their spendable flag as at the reference pin (#66, B3).

This module provides a production-ready storage backend for BSV wallet state using SQLx with SQLite. It implements the full `WalletStorageProvider` trait hierarchy, enabling persistent storage of transactions, outputs, certificates, and synchronization state. The implementation mirrors the TypeScript `@bsv/wallet-toolbox` storage architecture.

## Files

| File | Purpose |
|------|---------|
| `mod.rs` | Module definition and public exports (44 lines) |
| `storage_sqlx/mod.rs` | StorageSqlx, shared pools and settings, pragmas, writer discipline |
| `storage_sqlx/reader.rs`, `storage_sqlx/writer.rs`, `storage_sqlx/monitor.rs` | One implementation per storage trait, delegating to the entity modules |
| `storage_sqlx/users.rs`, `storage_sqlx/settings.rs`, `storage_sqlx/sync_state.rs` | User records, storage configuration, and synchronization state. `users.rs`' `user_id_of(auth)` is the one place an `AuthId`'s number is read: every door that takes an `AuthId` calls it, never `auth.user_id` (witness `tests/auth_number_tests.rs`, one case a door) |
| `storage_sqlx/outputs.rs`, `storage_sqlx/output_selection.rs`, `storage_sqlx/list_outputs.rs` | Output queries, allocation, and wallet output listing |
| `storage_sqlx/baskets.rs`, `storage_sqlx/labels.rs`, `storage_sqlx/tags.rs` | Output baskets and transaction/output labels |
| `storage_sqlx/transactions.rs` | Wallet action listing, `find_transactions`, raw transaction reads, and abandoned actions |
| `storage_sqlx/certificates.rs` | Certificate queries, fields, atomic insertion, and relinquishing |
| `storage_sqlx/proven_tx_reqs.rs` | Proof-request queries, adoption, and status updates |
| `storage_sqlx/proven_txs.rs`, `storage_sqlx/stale_proofs.rs` | Validated proof storage, anchors, and stale-proof demotion (a request is made only for a txid the store holds a transaction row of). A proof row that held the store's last copy of the transaction, a rival's, leaves it in `spenders` (`keep_last_copy_on`). Every demotion that ends a proof goes through `remove_proof_row_on`: of a CHECKED proof of a payment, received or the wallet's own, it keeps that a block held it (`held_receipts::keep_block_word_on`: `broadcast_seen`, `seen` by `replaced-block`, a node's word no send reads, at the time the first word was heard), and it writes the received rows by the one definition (`settle_received_on`): `unproven`, or `sending`, held. A confiscation transaction's coin then stays counted and is offered to no action until it is proven again: `held_receipts::spendable_condition` reads the note `confiscation:<txid>` (`monitor_state`), written with the bytes (`record_inputs_on`, the first reading of `whole_index.rs`) and by that demotion. Witnesses: `tests/received_proof_taken_back_tests.rs`, `tests/received_confiscation_tests.rs` |
| `storage_sqlx/proof_requests.rs`, `storage_sqlx/beef_compaction.rs` | The monitor proof-fetch pass, attempt accounting, and input BEEF compaction |
| `storage_sqlx/pass_roots.rs` | The roots the header service confirmed during one call of the proof pass, a value the call owns: a held root is not asked again, for a proof or a path the pass fetches (`get_merkle_path_checked_by`). A proof written on a root used more than once is owed one more question, noted in its own write (`monitor_state`, `proof_to_confirm:<txid>`); the pass puts it, once a root, before it offers anything, demotes what is refuted, and leaves the note to the next pass where there is no answer. An ask about a competitor, made to end a payment, has the headers asked afresh; a proof the pass completes a payment on may end a later payment of its coins on a root confirmed earlier in that pass (`proof_completion.rs`). Witnesses `proof_pass_root_tests.rs` |
| `storage_sqlx/send_waiting.rs`, `storage_sqlx/competitors.rs`, `storage_sqlx/retirement.rs` | Broadcast retries and hints, competitor proof checks, and retirement; a host's retire of one a status source holds beside a competitor whose root no header service answers for ends nothing and answers `ServiceError` (`tests/retire_that_could_not_look_tests.rs`); the retire write (`retired_rows_on`) and the broadcaster's fatal verdict (`mark_transaction_rejected`) fail the outgoing rows of the txid on a word, and none that a broadcaster may hold (`held.rs`: the retire refuses, the verdict is a hint), every `nosend`, `sending` or `unproven` row on a competitor's checked proof; on that proof the retire's write also keeps the competitor's proof row and the root-check record for it (`CheckedCompetitorProof`, `store_validated_proof_on`), and what is built on every ended row ends in the same write (`ended_line.rs`); the ask reads each request once, a `nosend` one too (one ask, one retire, however many rows of the txid), and reads our inputs from a copy that hashes to the request's txid (`held_transaction_on`). Witnesses `checked_evidence_tests.rs`, `checked_walk_tests.rs`, `checked_spender_tests.rs` |
| `word_scope.rs` | A word ends only the rows of the user whose word it is (the keeper's reading 27): `rows_a_word_ends_on` keeps an outgoing row and a received row only where `word_evidence_on` finds evidence against the txid, a proof this store checked: a stored competitor whose bytes spend one of its input outpoints and whose proof has its root-check record, or, with none, whose root the tracker confirmed when asked before the word's write (`StorageSqlx::word_ask`, recorded in the write; refuted, none; no tracker or an erring one, evidence recorded on the request as unchecked, the note `endedBesideUncheckedProof`, why `trackerNotAnswered`, the competitor; asked by the retire, `mark_transaction_rejected` and the review's check 1, by which last a received row beside an unchecked or refuted proof stands and is asked about again at the next pass, `BesideUnchecked`; the lookup `competitor_proof::spending_competitors_on`, shared with the take guard), or a `spent-proven` check at one (`spent_proven_against_on`), unless its recorded spender is the txid itself or none is on record and the txid holds a proof this store checked, or, for a received payment alone, what `held::beaten_at_depth_on` finds of it or of something it is built on (the spender: a proof row this store checked whose bytes spend the outpoint, found by the outpoint, `competitor_proof::checked_spenders_on`; a byte search of the checked rows' transactions, about 85 ms on 100,000 rows, run only where a `spent-proven` mark stands at an input); read by the status review's check 1, the retire path and the take guard's `Evidence` state. A mark with nobody named may be the transaction's own spend, which its proof alone tells: of an ended one that such marks alone hold back (`only_its_proof_tells_on`) the unfail pass asks for the proof, in the place of the word. Witnesses `held_receipt_scope_tests.rs`, `checked_evidence_tests.rs`, `checked_word_ask_tests.rs`, `standing_request_tests.rs` |
| `storage_sqlx/offers.rs` | A payment no broadcaster has taken (#943): what `cadence::next_act` is asked with, kept in the request's history under `offers` (answered posts, what the wait runs from, the last try, the last ask for its end); `Met`, how one post was met: only an answer for the payment moves its count; `end_hold`, the one write that ends a received payment nobody took, when every status source answers that it is absent and no broadcaster may hold it (`held.rs`; the pass's own finished post is let go of first); the broadcasters' own back-off (`monitor_state`, `broadcasters_silent`). A received payment a broadcaster said it has and then refused is not ended so (`kept:` in `broadcast_seen.rs`): after its eighth refused offer it is posted no more, its row `sending`, in no balance and holding none of the wallet's coins, until a node's word or its proof takes it, or a rival's checked proof ends it; an offer that no broadcaster answered counts for none, and the wait to the next is the pace's: an hour with no refusal on record, a day only after five; where nobody answers at all, one payment of the whole store is tried after each pause. Witnesses `tests/offer_again_tests.rs`, scene 8 of `tests/run_node_word_kept_tests.rs` |
| `storage_sqlx/reasks.rs` | A payment a broadcaster took, until its proof (#943): `on_schedule` picks what the proof pass asks after, `follow_schedule` writes what was heard and offers the absent ones, on that pass's own status answer; what each service answered by the id goes on its record (`said_by_id`, `heard.rs`) in the same write. Kept in the history under `reasks`; the last take beside it under `lastTake` (`record_last_take_on`, called by the take's one write and by a push that lifts nothing; a status source's first word of a received payment with no node's word on record is recorded by `record_first_node_word`, so one an older version took, or a sync brought, gets its word there): only a push since that take, by a broadcaster that made it, skips the reads at the first six blocks, never a `broadcast_seen` row alone. All of it goes only where a payment leaves the schedule (`history_off_schedule!`, `history_when_taken!`). `OfferClock` holds the host's pace and when the next re-ask is due. A refused offer moves no status and lowers no take. A received payment that is held and no node has taken (`held_and_not_taken`, its request `unsent`) is asked about on the same schedule: at the first six new blocks, then after an hour, doubled to a day; one ask reads each status source until one says mined. It is offered by `offers.rs` alone, and no answer here ends it |
| `storage_sqlx/maintenance.rs`, `storage_sqlx/unfail.rs` | Status repair, purge, and false-failure recovery. Each request the unfail pass asked about and left as it is moves its clock (`restamp_on`), in the write of its note, so none holds up another (#1104); only where it still reads as the pass read it ahead of its asks, its word and its stamp, by the condition of the write itself (`still_as_asked!`): one written meanwhile keeps its attempts and its stamp, and the pass says so (`request_changed_while_asked`). A take the network's answer gives is applied to it all the same (`recover_false_failed_req`). Witness `tests/unfail_stamp_tests.rs` |
| `storage_sqlx/last_copy.rs` | WHAT A PURGE MAY REMOVE (#1000), the one rule of both purges: a copy of a transaction's bytes, or a bundle, only where its proof row holds bytes that hash to its txid, read and hashed in the write that removes the other. Three removals, each a `Purge`: the bytes and bundle of a `completed` row, an ended request, a completed one. An ended request stays, whatever it reads, for as long as a row of its transaction reads anything but `completed`, and so does one that holds the last copy beside no row. A new removal is a fourth `Purge`. Witnesses `tests/evidence_kept_tests.rs` |
| `storage_sqlx/ended_roots.rs` | The ended payments something still stands on (`ended_roots`, `root_is_over`), read by the status review's check 4 and by the opening: `make_available` and `migrate` write the `inputHeldByAnother` records a version from before 0.14 did not (`record_what_stands_on_the_ended`, by `contested_change::record_standing_over`), so its change is withheld ahead of the first call. No service is asked, no payment ends and no coin moves; the records say what was written, so the next opening writes nothing. A help, never a condition of opening: it answers no error. An ended payment on whose way a row does not read is left and named (`ended_parent_left_unread`), the others go on. The write lock is asked for only where a record is owed, for a quarter of a second at most (and as long for the writer); a coin whose `vout` is no whole number stays owed at every opening, its record not written and the coin not named (#1116); where it is not had, or the store is read-only, nothing is written, a warning says so (`ended_parent_records_not_written`) and the handles of the store remember it (`owes_records`, an `Owed`, in memory: a number, odd while records are owed, that no change gives twice): the next `createAction` does it, with no call of a host, in its step (`write_tx_to_pick`, ahead of the pick, the must-spend list and a coin named in `inputs`), by the same pass committed for itself. The store's public allocator (`allocate_change_input`), called directly, is as it was: it runs no pass and may give a coin of that change until one has run. A whole pass lowers the number before it lets the writer go, an action's failed pass leaves it, an opening that failed raises it only where no pass ran whole since that opening began; so an action that waited behind a pass runs none, and a payment left is named by the whole pass alone, never by one cut short. The action takes `records_at` ahead of its pre-check and gives it to that write, which is `None` where the number has moved: the pre-check runs again (`Step::Recorded`), and that is not counted as its one retry. A fault of the pass is a warning, never the action's error. A read before it still counts that change. What is owed is read again under the lock, on the write's own connection. Found by neither the opening nor the review: an ended payment whose coins' rows name nobody that stands, though a standing payment's bytes spend them (`tx_inputs` alone). Witnesses `tests/ended_parent_at_opening_tests.rs`, `tests/ended_parent_at_pick_tests.rs`, `tests/ended_parent_unreadable_tests.rs`, `ended_roots_tests.rs` |
| `storage_sqlx/shared_coins.rs` | The pairs of standing transactions that spend one coin, in a store an earlier version wrote (#1090): the first opening reads the index of inputs through for a coin named twice and writes their records (`contested_change::record_shared_on`); and for one an unsigned action holds by its row beside a transaction that names it; a mark, a `monitor_events` row `sharedCoinsRecorded` beside the records it speaks of, which neither clean-up deletes, is all a later one reads. Beside a locked store it waits a quarter of a second once, and only where there is a pair. What an earlier version writes after the mark is recorded as the opening indexes it (`unread_bytes::end_note_on`), and `index_inputs_again` looks again itself. As `ended_roots.rs`, a help and never a condition of opening: a coin whose row does not read is left and named (`shared_coin_left_unread`), records that cannot be written are said (`shared_coin_records_not_written`), and in both cases the mark waits. Not found: a pair an earlier version made after the mark by bringing back a failed payment indexed before it. Witnesses `shared_coins_tests.rs` |
| `over_failed.rs` | NOTHING STANDS ON A PAYMENT THAT IS `failed` HERE, at any depth through transactions with no proof (`Error::FailedAncestor`). One function says so, `failed_in`, of a bundle pruned to what its roots need: asked by the assembly at `createAction`, ahead of any signing or write, whatever the options (ahead of the write lock, so a refusal waits for no writer and another coin may be picked, and again under it, where the payment may have failed since); by the pick and the must-spend list of each coin's own bundle once an assembly was refused, so a coin no record withholds (`contested_change.rs`) is left out too; by `signAction` and every action a `sendWith` names, of the bundle the action was stored with, in the write; by a stored post ahead of every question; and by the status review (check 5, `end_unsent_over_failed`). A bundle older than a proof the store holds is cut at that proof first (`cut_at_proofs`), and the cut one is stored, handed out and posted: `signAction` hands it to the wallet in the answer (`StorageProcessActionResults::input_beef`). A bundle of the caller's that names a failed payment by its txid alone is cut so before the store is asked for its bytes (`cut_what_is_named`), and a path the headers refuse leaves the bundle with its link. A checked proof kept for later, with no path to cut at, outranks `failed` too (`failed_below`). The review ends an action `unsigned`, `unprocessed` or `sending` that no broadcaster may hold (`held.rs`) and frees its coins, only where the failed payment is over (`root_is_over`, and no request of it that waits); else, or under something `completed`, it is left with its coins, for the send pass once the payment is back or its host's abort. One that does not read is left and named (`unsent_over_failed_left_unread`). One signed with `noSend` is check 4's, or its host's to abort. An action on a coin the store has no row of (`names:` rows) is one of them where the store holds the coin's maker. One whose maker the `inputBEEF` of its call alone brought is not: the review leaves it and names it in no warning, and it holds its other coins until its host's abort or, not signed, the age-out. One whose end cannot be written stays whole, with what is built on it, and the others have their turn, the first fault answered at the end of the review; a busy store ends the pass. Only `failed` is read: a proof outranks it, a broadcaster's word or a request's does not. In a store with no failed row an assembly asks one statement at most, and a `sendWith` that queues beside a new action reads no bundle of what it names (one named alone selects the stored bytes and parses nothing). Witnesses `tests/ended_parent_roads_tests.rs`, `tests/ended_parent_proven_tests.rs`, `tests/ended_parent_waiting_tests.rs`, `over_failed_tests.rs` |
| `storage_sqlx/commissions.rs`, `storage_sqlx/monitor_events.rs` | Commissions and monitor event persistence |
| `storage_sqlx/core_tests.rs`, `storage_sqlx/certificate_tests.rs`, `storage_sqlx/commission_tests.rs`, `storage_sqlx/monitor_event_tests.rs`, `storage_sqlx/proof_request_tests.rs`, `storage_sqlx/transaction_tests.rs`, `storage_sqlx/unfail_tests.rs`, `storage_sqlx/unfail_empty_tests.rs`, `storage_sqlx/user_tests.rs`, `storage_sqlx/validation_tests.rs` | Existing scenarios split by subject; entity modules also retain their tests |
| `create_action/mod.rs` | Private door, write transaction, signing callback, and result assembly |
| `create_action/allocation.rs` | Change-coin selection, reservations, and precheck |
| `create_action/must_spend.rs` | The offering call's must-spend list: the listed checks and the named coin's allocation ahead of the pick (#353) |
| `create_action/change_coins.rs` | The change coins of an action that spends many: the first 16 picks are a query each (`allocate_change_input_by`), then the coins on offer are read once and kept by amount and id, and each further pick is a seek among them and a read of its row by its id. That read asks what the one reading asked, what is withheld with it: a coin spent or withheld since is passed over, one whose proof was taken back since waits its turn among the unproven, a received one among the last. A coin that arrives, is let go by another call or is proven after the one reading is not seen by the pre-check, which holds no lock; under the write nothing moves, so the write's own pick is exact, among the coins the pre-check took. The same coins in the same order (`tests/change_coins.rs`) |
| `create_action/change.rs` | Change planning, funding, and starvation loop; one action makes at most `MOST_CHANGE_OUTPUTS` |
| `amounts.rs` | Every sum of amounts in `create_action/` and of a received payment, checked (`total`, `less`), and the one conversion to a row's signed amount (`signed`) and back (`of_row`); what cannot be held is a `ValidationError`. AN AMOUNT IS A WHOLE NUMBER FROM 0 TO THE SUPPLY, defined here once: `held`, in SQL `IS_AMOUNT` (a row aliased `o`), a coin, which has an index too, `IS_COIN`, a net one `net_held` and `IS_NET`, a proof's height and place `IS_PROOF` (a row aliased `p`). An amount and an index are each asked in one comparison, no `typeof`: every row a listing counts pays for it, and `amounts_tests.rs` holds the SQL to the reader's answer. A row that is no coin is in no pick and no count, in no `list_outputs`, no `find_outputs` and no action's outputs or inputs, which name it in one warning a call (`NotAmounts`), and in no copy (`left_out.rs`); a new reader of `satoshis` asks here. The outputs a request or a payment brings are held to the whole supply ahead of it (`src/wallet/create_args.rs`, `total_of_outputs`). Witnesses `create_action/tests/sums.rs`, `tests/outputs_total_tests.rs`, `tests/received_amount_tests.rs`, `tests/stored_amount_tests.rs`, `tests/stored_number_tests.rs` |
| `stored_rows.rs` | The one way a stored row is read: `get`, `read_row` and `fits` answer an error that names the row where its field cannot hold the value, never a panic (`architecture_tests` refuses `row.get(` here) and never another number in its place; `whole` is a number or none, `vout` an index. `one_more_attempt!` (SQL) and `one_more` are the only additions to a stored `attempts`, ended at `i32::MAX`. A basket's figure that is none is a new basket's (`basket`, `DESIRED_UTXOS`, `LEAST_UTXO`). A pass or a listing over several rows reads them by `readable` (`Unreadable` in a loop of its own): the row it cannot read is left out as it is, named in one warning, and the others go on; the call fails only where it is about that row. A yes or no that is none is no (`flag`), as the SQL `= 1` reads it; where a write or a delete hangs on it, it is read by `get`. The casts and sums that can change a number are refused by the lints at the head of `src/storage/mod.rs`; a site that cannot go wrong says why in an `expect`. Witnesses `stored_counter_tests.rs`, `stored_index_tests.rs`, `stored_pass_tests.rs`, `tests/stored_number_tests.rs` |
| `left_out.rs` | The one warning a copy gives of the rows it leaves out (an output that is no coin, a commission of no amount, a proof of no height) and of the figures it sends as ones not set, a coin's flags and sequence and a request's `notified` among them. Witnesses `tests/stored_amount_sync_tests.rs` |
| `create_action/signing.rs` | Caller signature commitments and funding permission |
| `create_action/validation.rs` | Calls the create-action argument validator, `src/wallet/create_args.rs` (#416), which the wallet runs ahead of storage |
| `create_action/inputs.rs` | Caller input preparation and spent-input writes |
| `create_action/review_beef.rs` | Double-spend review BEEF from `proven_txs` and served `proven_tx_reqs` bytes, proofs and ancestry, prepared on a reader before the writer (#389); of the txid alone where the bytes have not left the wallet (`has_left`) |
| `create_action/outputs.rs` | Output preparation, action records, baskets, labels, and tags |
| `create_action/tracker.rs` | Precheck tracker answers, recording tracker, and cached tracker. A root the tracker does not answer for, the caller's or an assembled one, is a fault through `beef_verification::tracker_fault` (the transport fault as given, else `ServiceError`), a refused one a `ValidationError`; a fault is remembered whole for the step under the lock (#1091). Witnesses `src/wallet/create_header_fault_tests.rs`, `create_action/tests/trust_self_known/races.rs` |
| `create_action/beef.rs` | Input BEEF assembly, known entries, and ancestry gaps. A stored bundle the walk left out because the tracker did not answer for its root (`walk_noting_unread`) is no missing ancestor: where the BEEF is whole with it, the assembly and the coin's gap (`CoinGap`) answer the tracker's fault (`fault_for_unread`), and the pre-check answers it ahead of `UnspendableCoin` (#1091). A coin named in `inputs` whose bytes neither the store nor `inputBEEF` holds is refused by its place (`not_in_hand`) |
| `create_action/beef_graph.rs` | Proof linking, graph pruning, and stored BEEF validation/compaction |
| `create_action/gathered.rs` | `Gathered`: the paths and the entries of a bundle gathered first and merged once, one map from a txid to the last path that carries it. The walk, the prune and the split add to it and ask it; the answer is that of the merges one at a time, byte for byte. A bundle merged in is taken in the order the library's `merge_beef` takes it (`as_written`: as held where it is as read, else sorted). The first 64 paths and entries (`FEW`) are merged as they come, which costs less there. After them a block's paths are kept and folded by one `MerklePath::combine_many`; where they do not fold in one pass to what they fold to one at a time, the merges one at a time answer. A path with no root is of no block: it stands alone, as it came. A walk's refusal is answered ahead of one of the build |
| `create_action/beef_storage.rs` | Stored transaction/proof lookup and raw-transaction parsing. A row's bytes are used only where they hash to its txid, else a right copy from another row (`unread_bytes::bytes_of_on`); with none the transaction is not stored, and a proof's path is kept for a copy a stored bundle carries (#977). Witness `tests/stored_bytes_tests.rs`, every road of `createAction` to a coin beside its answer |
| `create_action/beef_walk.rs` | Shared ancestor walk; its asks for the proofs of held ancestors share one second a walk, those an earlier walk did not reach first. A direct input is there with its bytes or it is not stored: a path that carries its txid, or an entry that names it, is no copy (`no_direct_input`). One whose stored path the headers refuse is walked once more as a transaction with no proof: a proof just taken back is asked for anew, one checked before is the reorg task's to replace, and its stored bundle is used, else its parents |
| `create_action/proof_asks.rs` | `ProofAsks`: the txids a walk asked a proof of in the last 90 s, not asked again meanwhile, and those still waiting for their turn; in memory, per store, bounded. `WalkAsks`: one walk's budget and its second (`PROOF_FETCH_TIME_PER_WALK`) |
| `repeat_asks.rs` | `RepeatAsks`: what the status sources last said of a held payment presented again, by txid; used again for `NODE_WORD_WAIT` from when it was heard, and shared by repeats at once; in memory, per store, at most 4096 payments |
| `create_action/broadcast.rs` | Broadcast BEEF rebuild and provider fallback |
| `create_action/tests/` | Existing unit and integration cases by concern, shared helpers, and door scenarios |
| `process_action.rs` | Signed transaction processing. A signed transaction's inputs are its action's (`ActionInputs`, asked ahead of the judge of its scripts at both signing doors), and a word about a txid the store holds no transaction of is refused (`refuse_unheld`), the two `NAMED` places |
| `post_record.rs` | THE RECORD OF A POST and the abort's rule on it (#945); the rule is stated at the module's head. START is one function, `StorageSqlx::start_post_on` (in the caller's write; `start_post` in a write of its own), called by every path that posts: `queue_sends` (the wallet's own post at `createAction` and `signAction`), `prepare_stored_posts` (a stored `sendWith`), the send-waiting pass, the receive door, a host's own post (`start_host_post`, behind `WalletStorageProvider::host_post`, #1020; its report is `storage/host_post.rs`, written by `write_host_report`: about the payments held at the start, the words, then the statuses, then the letting go), and through `start_post` the offer of a forgotten payment and the lost-proof announce. One read (`standings_on`) gives the standing of all the bundle carries whole, the rows not written as leaving yet, and whether the action's row of what the post is made for holds other bytes than its request's (the right copy is then written over the other: `unread_bytes::bytes_righted_on`); `PostStart::Refused` where a transaction of the wallet's has ended (nothing marked, the caller sends nothing), else the guard the post presents (`Own`) is extended to all of it (`PostsInFlight::extend`; a start with none sets, on every live guard of what it carries, that it was beside another), `recovery_records::record_posted_on` writes `action_records.posted` on those rows, each that reads `nosend` with no checked proof becomes `sending` and its `nosend` request `unsent`, noted `noSendCarried` with what the post is made for (`sent_from_here_on`, #1024, witness `tests/no_send_carried_tests.rs`), and the post is marked on the request of each OTHER carried transaction an abort could still end (`Standing::marked`; one taken gets no mark and no word). The mark on the payment's own request is the caller's to write, in the one write of that row (`PostMark::on`; `mark_on` for a path that writes none): the reference's note `submissionStarted` (once) and, under the history's `posts` key, `dirty` and `startedAt` (for a reader, as each word's `recordedAt`; no rule reads either). REPORT is `report_in` (on the payment's history, in the write that records the post's note: `record_stored_post_words`) and `report_carried_on` (each other transaction the start marked, which the guard keeps: `PostsInFlight::carried_with`), or `record_post_answers` in a write of its own on the other four paths. TWO RULES, each moving one way: `dirty`, set by every start that marks the payment, and a broadcaster HOLDING (its entry in `words` not `keepsNothing`), set by any word that is not "does not hold", silence included, from any post; only the report of a SOLO post of the payment, one no other post that carries it was in flight beside from its guard to its report (`PostsInFlight::alone`, a flag on the guards), clears `dirty` and replaces a holding word by a refusal. A double spend that an event stream pushes is kept as such a holding word (`double_spend_pushed`), with no start. A report presents its own guard, and one with none is never solo. Every write of a mark or of words moves the request's `updated_at` in that statement, so a sync carries it; no later write may set the stamp back. A call that erred with no words, or handed nothing over, settles nothing. `keeps_nothing`: every entry naming the txid reads `Holding::DoesNotHold`, the fact each provider sets (#1021); no status word is read. IN FLIGHT, in memory (`storage/in_flight.rs`, `StorageSqlx::posts_in_flight`, shared by the handles): each post holds a `PostInFlight` over what it carries whole, from before its start is written until its words are, or until its path ends (an error, a dropped call: the drop ends it); the wallet takes its own through `WalletStorageProvider::post_in_flight` (the store real, the manager its active store's, a remote store inert) before the store's write, and makes the calls that write the start and the words inside `PostInFlight::present`. This process's knowledge only; the mark on disk is what a kill leaves. `post_record_on` is the one read (`read_on`, and `in_flight`, so `unanswered`, while a post is in flight; a word is kept under the one name its service's results carry, `sent::result_name`: every write, `Posts::start` and `Posts::hear`, first makes one word of what an untagged build from before `2420f3db` kept under two names, one that is holding where there is one, and the read folds nothing), `PostRecord::left` (`traits.rs`) the one rule: the abort's guard, inside its own write, and `WalletStorageReader::post_record` both ask them. A new path that posts takes `self.in_flight(carried)`, passes its `own()` to `start_post_on` before (and sends nothing on a refusal), writes the mark it answers, and passes it to `record_post_answers` after, keeping the guard past that write; `record_posted_on` is never called by a path. Witnesses `tests/abort_post_record_tests.rs`, `tests/real_ladder_abort_tests.rs` (the crate's own `Services` over recorded answers), `tests/host_post_tests.rs` and `tests/host_post_held_tests.rs` (a host's own post, by the same), `post_record_names_tests.rs` (two names of one service are never freer than one, and one after the next write), the scorecard's row 8 |
| `heard.rs` | WHAT EACH SERVICE SAID OF A PAYMENT (#1094), for a reader: the key `heard` in the history of its request, beside `posts`, and no rule reads it: `said_on` is the read, one entry a service, a kind it does not know unclear, a field it does not know left. Of each service, by its shown name (`storage/sent.rs`), the first refusal, the last answer and the last take, `out` while a post is out to it (what a crash leaves) and `postedAt`. `start` is called where a start's mark is made (`post_record.rs`' `started`), `report` beside each `Posts::hear`: no write and no statement of its own. Two words heard outside a post join it, of a service on record alone, with `out` and `postedAt` as they were: one a stream pushed (`pushed`, through `hear_pushed_word`, in the write that applies the word; or `quiet`, for a word that applies nothing: a write of its own only where its kind is not that of the service's last word, and of one service at most eight for a payment, `QUIET_WRITES_MAX`, counted in `quiet`; the eighth leaves `moreCame` in its place, and no writer is taken after it) and "I do not have it" from the proof pass's own status answer (`asked`, in `write_reasks`; never over a word newer than the question). Neither moves the request's stamp (`post_record::hear_on`): the offers, the purge, the unfail pass and the sync read it. A carried transaction's `out` names no explorer, which is sent only what the post names. A service not called, or sent nothing of the payment, leaves the record unless something else is known of it. Bounded, however often it is posted and whatever a service writes or is called: at most 16 services (`SERVICES_MAX`; one more is not added, and those there go on being written), a host's own under its name without control characters, cut to 64 bytes (`clean_words`, as an instance's name in a note; two that are the same after it are one), so at most 26,625 bytes, and 6,109 for the four this crate posts to. That is what this store writes: a larger record a sync brings is not cut. `lastTake` is a take or is not there: what stands there and is none goes with the service's next answer. A sync carries it whole and merges nothing. Witnesses `heard_tests.rs`, `tests/heard_record_tests.rs`, and the abort's whole suite with and without it (`tests/common/with_and_without.rs`) |
| `abort_action.rs` | Transaction abort/cancellation (#165). Whether an action may be aborted, and how, is decided in one function, `abort_verdict_on` (the status, the hold, the spent outputs: the kind of abort and the line built on the action, or the refusal; it writes nothing, and a store that cannot be read is an error): and beside a refusal what closed it (`ClosedBy`, read of nothing more; the services are named for a reader alone, by `sent_standing.rs`): the abort asks it inside its write, `sent_standing.rs` inside a read (#1094). That the two agree is held at every abort of every test (`abort_verdict_check.rs`, compiled for tests alone); witnesses `abort_verdict_tests.rs`. The rule: refuses `unproven` and every stored accepting word, but where a checked proof has beaten the payment (`held.rs`: then the coin that proof spends stays closed, `lost_on`); `sending` stays abortable only where its bytes cannot be with a broadcaster (no post of it in flight, and never written as leaving, or not `dirty` and every broadcaster on record keeping nothing, `post_record.rs`, #945; and the same of each one built on it, `held.rs`; then inputs released, own outputs dead, and in the same write the words of services (`broadcast_seen.rs`) and what is built on it ended, `ended_line.rs`: a fault there is the call's error, with nothing written; its request ends also beside another row of the txid that stands, since the payment was given up and nothing may post it: the unfail pass still asks about it; a coin it released that such a row spends, by bytes the store holds, is closed again in that write as spent by that row, `stored_spenders.rs`); both abort paths write the abort's mark on the request in their write (`abort_recovery.rs`), so a later take undoes the abort; an abort by its user ends the request whatever word it read, and the monitor's age-out pass leaves a transaction whose request waits to be sent (#975, the two `NAMED` places); the abort makes no header-service or explorer call (`wallet.md:98`, `tracker.md:25`, broadcaster B4 (d)) |
| `sent_standing.rs` | WHERE A PAYMENT THE WALLET SENT STANDS (#1094), in one read transaction over the wallet's own outgoing actions, the row found as the abort finds it (`find_transaction`: of two rows of one txid the first) and named by its reference; nobody is asked, nothing is written. The state is the first line that fits of the row's word, the end's record, the takes on record, the posts and the services' words. What the person may do is asked, not decided: of a live payment the abort's own decision (`abort_verdict_on`), of an ended one a second payment is safe only where a checked proof beats it as the store reads now (`held::beaten_for_good_on`), and on nothing else: one never signed answers `NeverSigned`, since no record says whether its caller named an input. Witnesses `sent_standing_tests.rs`, `tests/sent_standing_tests.rs` (each row beside what the abort then does) |
| `internalize_action.rs` | External transaction internalization (1343 lines) |
| `internalize_answer.rs` | The door's post of a held presentation classified: each instance took it (`accepting_instances`, per txid: an entry that names the txid with an accepting word; an overall success or an entry about another transaction of the bundle takes nothing of it, `unnamed_success` then has the caller read the txid's own status once), said no or did not answer; the review status of reading 10, the note's word, and the storage result's two fields (a refuted presentation's too), written from a `ReceivedAnswer` (`storage/received.rs`), whose reader is the result's `answer()`. THE ANSWER FOLLOWS THE STORE (`as_the_store_holds`): after the call's last write the row's own state is read, by the definition `received_standing` reads (`received_standing::is_taken_on`), and a received payment is answered as taken when, and only when, the store holds it as taken; not taken, what the road heard, and where that was a take `doubleSpend` naming who has beaten it (`beaten::beaten_by_on`), or `serviceError` with none; one withheld beside another that holds its coin (`contested_change.rs`) is held, `doubleSpend` naming that one; a state that cannot be read is held. A new road through the door sets what it heard and nothing more |
| `competitor_proof.rs` | A competitor's checked proof stands against any take: the lookup (`competitor_check`, a stored proof read with or without its root-check record; the root asked now: stands, gone, or unanswered when no tracker answers; `recorded_check_on`, the same read on the writer's connection with no tracker asked, for a status frame's lift: a recorded proof stands, an unrecorded one waits with why `storedProofNotChecked`) and the one write that applies a take (`apply_take_on`: refused on a standing one, the root-check record written in its write for a row that had none; withheld with a `takeNotCounted` note, why `trackerNotAnswered` or `storedAfterLookup`, beside one whose root no tracker answered, asked again by a later take). Of a received payment all of whose rows have ended, a node's word (`seen` or `mined`, `held_receipts::is_a_nodes_word`) brings it back in that write (`abort_recovery.rs`), refused where a checked proof has beaten it, at the proof gate's depth or not yet; beside a `failed` row of the wallet's own either ground sets the received rows aside alone, and the word is judged for the own row; a broadcaster's receipt, or a success that names nobody, is a `takeNotCounted` note (why `endedAndNoNodesWord`) and no more: no request waits beside rows that are all ended |
| `abort_recovery.rs` | A take heard after a release made on no evidence, by the row's state (the keeper's readings 18, 20 and 24): `failed_outgoing_rows` reads each `failed` or `unfail` outgoing row of the txid released (no output spent by it, no evidence), locked (an input spent by it) or with evidence (a `spent-proven` check at an input outpoint), and `ended_rows` the received rows of a txid all of whose rows have ended, never locked; such a payment comes back by the same recovery on a node's word alone, and stands as one first presented with that word would (`unproven`, or `sending` in a store that takes one on its proof, by `held_receipts::write_by_definition_on`, its request `unmined`, its end's record cleared), but beside a row of the wallet's own that comes back it stays ended, so that an output is counted once; witnesses `tests/ended_received_take_tests.rs`. `recover_released_on` recovers a released one in the take's write (the transaction `unproven`, its own outputs that nothing spent opened, from the abort's mark (`AbortMark`, `write_abort_mark`: who gave the payment up, the action by its reference, and by their indexes the outputs the abort closed, or left open for the review to close; a mark of an earlier version names rows; the write moves the request's stamp) where there is one that names any, else from the row; `return_change_left_closed` records once a store the change an earlier version's recovery left closed; an output a `failed` descendant spent released only on a positive ground that the descendant was never posted, `release_given_up_spends_on` and `post_record_on`: a request whose whole history reads and shows no post, or no request beside a row never signed (`transactions.txid` and `raw_tx` empty); a signed row with no request, a `previous` history, or a `spent-proven` check at the output's own outpoint, withheld; the recovered txid queued as the competitor of a live action holding one of its inputs; the cause `takenAfterAbort` or `takenAfterRelease`); under the unfail task (`RecoveryCause::Unfail`) the row's own outputs stay closed in that write and the task opens them, below; the one recovery of a failed transaction's inputs (`remark_inputs_spent_on`), shared with the take beside a locked row, unfail's `LiftFailed` and the proof's completion; and the store's copy of a transaction read only when it hashes to its txid (`transaction_of`, `held_transaction_on`) |
| `proof_completion.rs` | A checked proof completes every row of its txid, whatever its status, a `failed` one included, and its request. THE KEEPING COMPLETES: `complete_stored_on` is called by the one funnel that stores a checked proof, `store_validated_proof_on` (`storage_sqlx/proven_txs.rs`), so no road keeps one without completing (the proof pass, a push, the stream, the daily `nosend` task, `internalizeAction`, a bundle's walk, a retire on a competitor's proof); `complete_on_proof`, readings 19 and 20, is its write, which the status review's check 3 calls itself. Written only with a `CheckedProof`: the root-check record of the root the proof row's own path computes, read on the completing write. Of a row that read `failed` or `unfail`, whose coins are read from a copy of the transaction that hashes to the txid (with none the row stays, the proof kept and the request as it was: `Completion::NoBytes`, marker `proof_kept_without_bytes`; a row that did not fail completes on the proof alone): the inputs are marked spent by it, its own outputs that nothing spent counted, the cause `provenOverFailed`. A row that is completed on the proof is not written again. WHAT IT BEATS ENDS IN THE SAME WRITE (`end_what_it_beats_on`): each action of the wallet that spends a coin of it and reads `unsigned`, `unprocessed`, `nosend`, `sending` or `unproven`, by the road of a competitor's checked proof (`StorageSqlx::end_beaten_on`), with what is built on it; no provider is asked, and its other coins are free in that write (`ended_line::give_back_on`). A checked proof of its own does not keep one that is not completed yet, though the status review's check 3 completes it again where its row or its completed request links that proof. One that is `completed`, or that something `completed` is built on (`shown_mined_on`), stays. Witnesses `tests/proof_of_every_status_tests.rs`, `tests/kept_proof_tests.rs`, `tests/unchecked_proof_tests.rs`, `proof_completion_tests.rs` |
| `storage_sqlx/review_proofs.rs` | The status review's check 3 (reading 23), the pass over held proofs: a word beside a proof row moves only on a proof this store checked, the tracker asked with no lock held, then one write a txid with everything read again. Three kinds: a request `invalid` beside no `failed` row (check 1 passes over a txid with a proof row; confirmed, the rows and the request complete, the note `invalidRequestProofStands`); a request `completed` with the proof linked beside a row that is not; a row that links the proof beside a request no task asks, or an `unproven`, `failed` or `unfail` row with no request, one that ended only at the proof gate's depth (`linkedProofCompletesRequest`). Refuted: `demote_stale_proof_on`, or for the linked kind `demote_linked_proof_on`; undecided, nothing. A pass reads at most 100 headers (each a call to the header service) and looks at 1,000 proof rows (one that can never leave the set costs a read each pass: 1,000 of 10,000 such rows, 0.1 s), from where the last bounded pass stopped (`monitor_state`, `invalid_beside_proof_cursor`). Witnesses `tests/review_status_proof_tests.rs`, `review_status_completed_tests.rs`, `review_status_failed_row_tests.rs`, `candidate_filter_root_tests.rs`, `refuted_proof_removed_tests.rs` |
| `refuted_recovery.rs` | A refuted proof beside a `failed` row (#913), step 5 of `demote_stale_proof_on` for every caller (check 3, the read check `check_unchecked_stored_proof_on`, `demote_stale_proof` from the reorg path and a host) and a step of `demote_linked_proof_on` (there only beside no request or one reading `invalid`; every other word stands, `gives_way_to_unfail`): a refuted proof is no evidence that the transaction lives, so the row stays `failed`, its outputs closed, and only the word of its request is written (`ask_beside_refuted_proof_on`). The wallet's own row released on no evidence: `unfail`, attempts 0, the note `refutedProofNotRecovered` with why `askedOfTheUnfailTask`; the unfail task asks at its next pass, recovers it on a provider's path, else writes `invalid` and goes on reading it as any ended request. An input still locked, or spent by another action the store holds that is not `failed` (`input_taken_on`, the coin named by its own row's txid or its transaction's, in any case): the request `invalid`. Evidence on record or no held copy that hashes: `invalid` and the note. A received row alone: `invalid`. Beside a live row of the txid, any user's, the request reads `unmined`, that row's, in every one of these cases (`end_request_on`; the linked kind's `invalid` request is set asking again first). Live is `stale_proofs.rs`' `live_rows_on`, the one definition: `unproven`, `sending` or `completed`; a row never broadcast is none, and alone its request reads `invalid`, or none where there was none; the status review's check 1 fails by the same definition, so it keeps its word beside that request at every pass. `abortAction` gives its inputs back where the proof had never been checked; where it had, that a block held it is a node's word on record (`replaced-block`), and the abort is refused, the inputs held, until its proof comes again or a rival's ends it. No coin changes: a held input stays held (the locked-input re-check's), a free one free. The reorg path's one announce posts only a transaction with a live row (`announce_lost_proof_impl`). Witnesses `tests/refuted_failed_row_ask_tests.rs` (the wallet's doors and the monitor's passes), `tests/refuted_failed_row_tests.rs`, `held_answer_refuted_proof_tests.rs`. The demotion leaves a held receipt (`sending`, received) at `sending` and a row never broadcast at its own word, its link cleared |
| `storage_sqlx/door_notes.rs` | The door's notes on a request: one per instance, naming the presenter, off the clock of a request that stood before |
| `sync.rs` | Multi-storage synchronization: the chunk reader, and the writer (checks, then one write) |
| `brought_bytes.rs` | WHAT A CHUNK'S ROW BRINGS WHERE ITS TXID'S BYTES BELONG (#977), asked once a row, ahead of anything read from them (`Brought::by`): an action's or a request's row whose bytes do not hash to its txid is stored with its bytes empty and every other column as given, the right copy the row holds stays (`over`, read by the statement that finds the row). A row merges by its stamp and its bytes by themselves: a held row no older than the chunk's that lacks the bytes brought of its txid (`lacks`; an action that leaves them to its proof's row does not) takes those alone (`store_alone_on`), its word, its proof, its end's record and its stamp as they were. A row that names no txid is merged whole by its stamp. What cannot be read is noted once, at the end of the chunk's rows (`unread_bytes::note_brought_on`). The chunk's answer does not say so; the log does (`sync_row_bytes_not_its_own`). A proof row with other bytes is no proof and is left out (`sync::row_proves_its_bytes`). Witnesses `tests/synced_bytes_tests.rs`, `tests/sync_sixty_four_tests.rs` |
| `received_rule.rs` | MAY THIS ACTION SPEND THIS RECEIVED COIN: the one predicate (`ReceivedRule`), as SQL for the picks and counts (`offered_clause`) and as an answer for a named coin (`ask_on`), and `Named`, what the labels of an action say of it, whole or by payment; the table is under "Both allocators" below. A new road to a coin asks here |
| `received_standing.rs` | THE TWO READS OF WHERE A RECEIVED PAYMENT STANDS, on a reader, after the withheld change, and for an ended one a further statement, how it ended (`recovery_reads::end_of`, shown as a `ReceivedEnd`): `standing_on` (one txid) and `payments_on` (every one not ended, with the amount a listing counts of it, by the listing's own `list_outputs::listed_coin`, and, where the setting or a lost payment keeps any waiting, the wallet's own change built on it: the rule's own walk, `received_rule::stands`, with who spends whom, in a second statement of one read transaction). Which action may spend the coin, from which word and why not is `ReceivedRule`'s own condition, asked as the store stands and as it would were a node's word on record (`spend_columns`, `spends_of`); nothing of the rule is written again here: asked for an action that names it and for one that names none, whose answers part for a payment over a parent with no proof. What the store withholds (`contested_change.rs`, read as a listing has it, `withheld_change_of`), change or a coin kept in a basket, is the reason `Withheld`, ahead of every one that a node's word or the setting would end, and out of the amount; and the payment's state is held, whatever its row's word. Values are bound as `+?`, else SQLite compiles the statement at every call. Witness `tests/received_standing_tests.rs`: the read beside what each road to the coin does, every cell; `tests/received_amounts_tests.rs`: the amount beside the listing, each allocator, the change that waits |
| `arrivals.rs` | How a received payment arrived: over a parent its bundle carried with no proof, or not (`action_records.over_unproven`, 010). Written by the receive door with a row that waits for its proof; read from the row's kept bundle at the opening of the store (nothing written where there is nothing to read; a store opened read-only reads none, and the payment waits there), in a sync's write and in the write that takes a proof away. A bundle that cannot be read is recorded as over an unproven parent, so it is read once. No record is "not known", which counts as over one. Such a payment waits for its proof for every action but one that names the rule (`received_rule.rs`) |
| `sync_map.rs` | The ids a sync has mapped and the rows it has counted, stored in `sync_states.sync_map` in the reference's form |
| `../beef_verification.rs`, `../beef_verification/` | BEEF verification, outside this folder since #913: `received.rs`' `check_received_beef` is the one check of a received BEEF, run by this store's internalize door and by a wallet whose storage is not local, so it compiles with no SQL store |
| `migrations/001_initial.sql` | Initial schema with 16 tables (284 lines) |
| `migrations/002_broadcast_seen.sql` | `broadcast_seen` + `broadcast_prefs` (broadcast acceptance memory, 0.3.56); applied on `migrate()` AND `make_available()` |
| `migrations/003_locked_input_checks.sql` | `locked_input_checks` (inputs THE RELEASE RULE kept locked, re-checked with backoff, 0.3.59); applied on `migrate()` AND `make_available()` |
| `beaten.rs` | A RECEIVED PAYMENT ANOTHER'S CHECKED PROOF HAS BEATEN (`is_beaten_at`, of one that has ended, for the judgement of a take): a transaction the index of inputs (`tx_inputs`) names at a coin the payment spends, whose proof was checked here. It is held (`sending`), its coin reached by no action, in the write that records the proof (`proven_on`), in the write that stores the payment (`withhold_on`) or takes its own proof back (`withhold_held_on`), and for rows a sync or an earlier version wrote ahead of the proof pass (`hold_beaten_received`, every live received payment at each pass: a read of its bytes and of each coin once, whoever else spends it); the pair is one `action_relations` row, `beatenBy`. A proof above the gate that beats a payment here is checked and that is recorded, with no proof row. Once the proof is stored at the gate's depth the proof pass ends the payment (`end_beaten_received`, `RetireBasis::CompetitorProven`), the root asked of the headers first. One with no checked proof means nothing here; the wallet's own payments are not read. Witnesses: `tests/received_beside_proven_tests.rs` |
| `migrations/006_held_receipts.sql`, `held_receipts.rs` | one data statement, no schema: its own rule, apart from the door's, for rows written before the door recorded every take: a received transaction (`is_outgoing = 0`) a store wrote `unproven` with no proof row whose request is `unmined`, `callback`, `unconfirmed` or `completed`, whose take `broadcast_seen` records, or whose txid has a stored proof whose root was checked (the door's join, `CHECKED_PROOF_JOIN`; 005 runs ahead of 006 on `migrate()` and `make_available()`), is left; one whose request carries any other word and neither moves to `sending` (the held word, DECISIONS 29.1); applied on `migrate()` AND `make_available()`, guarded: the runner (`broadcast_seen::apply_migration_sql`) reads `SELECT EXISTS (SELECT 1 FROM transactions WHERE <the statement's own condition>)` ahead of it (`data_statement_guard`) and writes only when a row matches, so an open with nothing to move takes no write lock (an `UPDATE` takes it even when no row matches); every other statement of the list is `IF NOT EXISTS` schema and takes none on a current store (`every_migration_statement_is_if_not_exists_or_guarded`); a busy answer of any migration is `StoreBusy`, any other failure `MigrationError` with its name; a second run moves nothing; outputs, requests and spent coins untouched. Witnesses: `tests/open_writes_nothing_tests.rs` |
| `migrations/007_transactions_updated_at.sql` | the index `idx_transactions_updated_at` on `transactions(updated_at)`, the stable line's migration with its statement unchanged, kept so a store of either line holds the same index (no read of this line seeks it); `IF NOT EXISTS`, applied on `migrate()` AND `make_available()`; it has run where the index is there, whichever line made it (no version row). Witnesses: `tests/handed_pass_tests.rs` over `stores/v0_13_10.bin`, a store this line made before it, and one it makes now |
| `kept_script.rs` | The one place a script kept out of its output's row is read back (#997): `processAction` leaves a script past `max_output_script` in the transaction's bytes. The copy that hashes to the txid is parsed and output `vout`'s script answered; the row's `script_offset` and `script_length` decide nothing. Every reader of `outputs.locking_script` that answers it, signs against it or asks a service with it goes through here (`whole_script` on a reader, `KeptScripts` on a connection, `script_to_ask_with` for the monitor's reviews); a row that holds its script costs no read, and one `KeptScripts` a call reads each transaction's bytes once. Not held (no such copy, no such output in it, or a row whose own `txid` is not its transaction's): an error naming the output; a sync chunk carries the row as stored; a review asks nobody and the verdict is `Unknown`. Witnesses `src/wallet/long_script_tests.rs`, `long_script_spend_tests.rs` |
| `stored_spenders.rs` | Which transactions of the store that are not failed spend an output: read from their bytes (`transactions.raw_tx`, else the linked `proven_txs.raw_tx`, each candidate parsed) or recorded as `spent_by` on any row of the outpoint, and a count of the rows with no bytes that could hide a spender (`stored_spenders_of_output`); the `outputWithheld` monitor events of the outputs the unfail task's recovery left closed, written in the recovery's own write (`record_withheld_of`) and tried at each pass until answered (`withheld_to_try`, at most 20 a pass; left by both purges); the one opening of a closed output (`open_if_unspent_here`), which runs the search and opens inside one write. Read by the unfail task and the locked inputs' re-check. Witnesses `stored_spenders_tests.rs`, `tests/unfail_reopen_spender_tests.rs`; `close_if_spent_here`, called in every write that opens a coin with no provider asked (both aborts, the poisoned chain's release, a recovery's own outputs), closes again each one a standing transaction of the user spends, as `spends.rs` answers (`close_inserted_if_spent` for a coin just inserted), or that an action with no bytes yet holds by a record (`unsigned_holders_on`), and each one whose row cannot say which output it is, which it records as withheld; a sync calls `close_spent_on` for the coins it brought and those its rows spend. A coin that a `failed` payment ended by a word spends by its bytes (its request `doubleSpend`, or a take after its abort; no checked proof against it) stays that payment's at another's abort, for the locked-input re-check (`close_for_word_on`, witness `tests/ended_by_a_word_tests.rs`). A `failed` transaction a mined child shows counts as standing. Witnesses `tests/coin_two_spenders_tests.rs`, `tests/standing_payments_tests.rs` |
| `spends.rs` | WHO SPENDS A COIN (`who_spends`) and WHAT IS BUILT ON A TRANSACTION (`built_on`, a `Line`), each one function, answered from the index of inputs alone (`tx_inputs`, 010), and with it the coins an unsigned action names that the store holds no row of (`record_named_on`, `action_relations`, kind `names:<vout>`, until the action is signed): of `built_on` such a name is one more way to spend an output (`named_unsigned!`, the one text of it), for the order of the payments that share a coin, though it ends nothing. Every door that stores a transaction's bytes indexes them in the same write (`recovery_records::record_inputs_on`). A completion asks `touched` first: a "no" is that nothing else touches the coins it spends and there is nothing to record. A rule that needs the whole truth of a coin asks here; `outputs.spent_by` is one row's word. A coinbase's input names no coin (`NO_TRANSACTION`), and is indexed as none. A payment carried in a bundle alone, with no row of its own, is not in the index: what is built through it is not known here. Witnesses `spends_tests.rs`, `tests/spent_by_bytes_tests.rs`, `tests/unsigned_inputs_tests.rs` |
| `whole_index.rs` | The index of inputs is whole at every opening, whoever wrote. A door that stores bytes calls `record_inputs_on`; a version from before 010 does not, so `make_available` and `migrate` read what it may have left before a call is served. The first opening reads every row once, in batches of a write each that a stopped one goes on from (`monitor_state`: a mark a table, `tx_inputs_read_to:<table>`, and `tx_inputs_whole`, 1 once it is over, whose `updated_at` is when the opening that set the marks began). A later one reads the rows past each mark and the rows of `transactions` stamped since (the one index on stamps; the other two tables have none), and writes only where the index lacks something or `RE_READ` rows were read. A table made anew since the marks (0.13's `destroy()`: the store's `settings` row is newer, or the mark is past the last row) is read from the start, and an empty one keeps no mark. Every opening then looks, on a reader, for an open coin that a payment which stands spends, and closes it: 0.13 opens one and stores no bytes with it. Nothing of the schema is for it. Not seen: bytes 0.13's sync puts in a row that was there under a stamp from before the marks, with no new request or proof beside them; `StorageSqlx::index_inputs_again` reads the whole index in again. A store opened read-only is left as it is. A row whose `txid` is not text refuses the first opening, and the error names its table and number (`not_text_on`; `tests/opening_names_the_row_tests.rs`). AN OUTPUT'S ROW NAMES ITS TRANSACTION'S TXID (#1001), so a read of an outpoint asks the row alone: a row is made with none while its action is not signed, and `name_outputs_on`, one statement, gives it where its transaction has one (the row's stamp stays, a row that names a txid is not written): in a sync's write, for the transactions the chunk brought that were here already, and once a store at its opening, behind the mark `outputs_named` (`monitor_state`), which a store with no output does not get yet. With no such row the opening writes the mark alone, and only where the writer is free at once; with one, its wait and its error are the opening's. A version without this statement that syncs into a marked store may leave such a row: `index_inputs_again` looks again, no opening does. A new write that gives a transaction its txid gives it to its outputs. Witness `tests/synced_output_txid_tests.rs`. Witnesses `whole_index_tests.rs`, `tests/older_version_writes_tests.rs` (stores the published 0.13.10 wrote to), `tests/whole_index_histories_tests.rs` (random histories over two syncing stores: after each step the index holds what every held transaction spends) |
| `unread_bytes.rs`, `storage_sqlx/unreadable.rs` | THE BYTES THE STORE HOLDS FOR A TXID, one read (`bytes_of_on`): what the caller read with a row where that hashes to the txid, else the first copy of any row that does; it writes nothing. A place that builds a bundle from stored rows, keeps a row's bytes or posts them asks it: every road that posts sends a txid's own bytes or nothing of it, and `bytes_righted_on` is the read in the write that starts a post, which writes the right copy over the others (#977; `tests/posted_bytes_tests.rs`, every road). `right_on` is the one place a wrong copy, or an empty one, is written over with the right one: a proof taken back, a fetch, a noted payment read, a post. NO REPAIR OF BYTES MOVES A STAMP, since a sync takes every column of the newer row: a sync that asks for every row (the manager's: `since` none) carries the bytes, and one that asks since a time carries them once the row is written again. TO THE STORE A TXID SPELLED IN TWO WAYS IS TWO ROWS: a write names the row by the spelling it is given, and the one read of a right copy alone looks in any (so `right_on` and the end of a note, by a note's small letters, give a row of either its bytes, and nothing else). A chunk is sent by the one read too (`bytes_of_row_on`). And a payment that stands and whose bytes cannot be read: noted in `tx_inputs` with an empty `source_txid` (`note_on`, by `record_inputs_on`, and of a sync in one place, at the end of a chunk's rows, by `note_brought_on`: an action it brought that stands with no proof and a right copy in no row, whether it came with other bytes or none), read from another row or a bundle that hashes to its txid (`settle_on`), else a coin an abort or a release opens beside it is held (`hold_beside_on`: `locked_input_checks.last_verdict` `beside-unreadable`, which the provider re-check passes over, and the note `heldBesideUnreadable`). The note ends in the write that stores a right copy, on every road, by the one call each makes there (`record_inputs_on`, `end_note_on`; a sync's rows together, after what the chunk leaves unread is noted): the transaction's other rows take the copy. The hold ends in the write in which the user's last such payment is read or ends (`end_holds_on`). The unfail pass asks the services for the bytes (`see_to_unreadable`), kept where they hash to the txid (`record_inputs_on`). No clock and no absence ends the payment: a `noSend` one's caller may hold a good copy. An action that names no txid is not one, nor is one whose bytes a purge left to its proof. Witnesses `tests/unreadable_payment_tests.rs`, `tests/standing_late_tests.rs` |
| `held.rs` | WHAT A BROADCASTER MAY HOLD, AND WHAT SHOWS IT DEAD (#944), the one definition: `held_on` over a `Line` (of each a take or proof on record, `stored_accepting_word`; else a mined one built on it; else `PostRecord::left`), read by `abortAction` and by every road that writes `failed`, and `held_request_on` by a host's retire, which ends the request too: each itself, or through one built on it, whose post carried it. Not held: one not signed, one that ended before, and one `beaten_at_depth_on` finds dead, the only evidence: a proof this store checked, no higher than the proof gate, of another transaction that spends a coin it spends, or a coin of something it is built on. A bare `spent-proven` mark is none; a closed gate shows nothing. Over a line each payment is looked at once (`Beaten`, kept for one read). `lost_on` names the coins the same evidence keeps closed. A host's retire does not end a row never sent, so `held_request_on` holds one by its own record though it is beaten. A status source's word alone raises no beaten one (`competitor_proof::judge_take_on`, the one judgement of a take: the write that applies one asks it, and a dry run of a chain's retire with nothing written). No service is asked. A new road that ends a payment asks here first. Witnesses `held_tests.rs`, `tests/held_descendant_tests.rs`, `tests/held_at_the_doors_tests.rs` |
| `ended_line.rs` | The one end of a payment and of what is built on it (#944): `end_on`, called on the caller's write by every road that writes a transaction `failed` (the abort of a pending and of a broadcast action, the age-out pass through the first, a broadcaster's fatal verdict, a retire on a checked competitor's proof or by a host, `retire_poisoned_chain` and `retire_judged_chain`, `end_hold`, the internalize door's refusal, the review's checks 1 and 4, a sync chunk). `With::All` (a competitor's checked proof): every descendant. `With::WhatNobodyHolds` (every other road): not one a broadcaster may hold (`held.rs`); its change stays withheld until a proof settles it. The road asks of the payment itself before it calls. One of the line `completed`: none of what is built on it, marker `ended_below_a_proven_one`. Each ended one: row `failed`, free outputs closed, request `invalid` unless `doubleSpend` or `completed`, and stamped with the end's time whatever it read, once no row of its txid is live (the purge's age runs from there; witness `standing_request_tests.rs`), the record that it ended and why (`end_record.rs`; the road hands in its `Why`), the `spent-proven` mark of each coin it held from outside the line that `held::lost_on` shows lost to another (`mark_lost_on`), and, for the payment itself too, the end of the words by which services had it, once no row of its txid stands (`broadcast_seen::end_words_on`): in the same write, so no cut and no later ask offers it. `give_back_on`, called by the one end on a competing spend's checked proof (`StorageSqlx::end_beaten_on`) in that write, sets free every other coin the ended ones held from outside the line, on that proof, nobody asked (#989): but one that a transaction which does not stand spends too, and no checked proof shows dead, and none at all beside bytes the store cannot read; one that a standing transaction spends is that one's. AN ACTION NEVER SIGNED that ends with what it is built on, on every road but a sync's, gives its other coins back in that write by the same question (`free_others_on`), on no proof: its row reads `unsigned` with no txid, no bytes and no proof (`never_signed_on`, read in that write), so no bytes of it were handed out; a sync (`With::WhatNobodyHoldsBySync`) takes none for that, since the other store may have signed it. `settle_ended`, after the commit, asks after the coins still held. Witnesses `tests/ends_with_its_ancestor_tests.rs`, `tests/coins_of_an_ended_payment_tests.rs` |
| `end_record.rs` | WHY A PAYMENT ENDED (#948), beside its row in `action_records` (010): `ended_from`, `end_cause` (`EndCause`), the rival's txid and its proof's height, `ended_at`, and in `end_detail`, as JSON, each service's last word (taken before the end writes `rejected` over it), the outputs an abort closed, and of one built on another the txid of that one and the first cause. Written by `ended_line::end_rows_on` alone (`record_ends_on`: one statement a line; what is built on one that ended in an earlier write has the story on record of that one, whatever the road that ends it) and by a sync for the `failed` rows it brings (`ended_by_sync_on`; the cause from the abort's mark its request carries, `name_aborts_on`, else what this store knows at that write, `name_by_store_on`: a rival's checked proof, or the payment it is built on that ended no later; else `notKnown`, since no field of a sync says why). A RIVAL IS NAMED ONLY WHILE ITS PROOF IS CHECKED AND STANDS at that write (`beaten::proof_checked`), whoever names it: the road, the `beatenBy` row, the story of the payment it is built on; the height is that check's. A PAYMENT IS NAMED AS THE ONE ANOTHER IS BUILT ON ONLY WHERE IT IS OVER (`over_failed::ended_among`): with another row of it that stands, or a checked proof, the cause is `notKnown`. A write that turns a `failed` row to another word calls `brought_back_on`: a take or the unfail pass, a proof, a sync. Read by `recovery_reads::end_of`, for the two reads of a standing (`sent_standing.rs`, `received_standing.rs`), and by no rule but the story of the next end of its line. Witnesses `end_record_tests.rs`, `tests/ended_record_tests.rs` |
| `contested_change.rs` | Which coins are withheld from both allocators, both counts, the must-spend read and `list_outputs`: every free coin of a transaction that waits, the wallet's own or received, kept in a basket or not. So is a coin named in `inputs`, refused by name: it is asked about by its maker, with a row of the coin or without, and by what the maker is built on in the call's bundle where the store holds nothing of the maker, and by who in the store spends the coins of these: a mined one, and it is refused as never to be mined; an offered one, as one that waits. A maker whose proof was checked bars nothing (`WithheldOnce::bars`, one read for all the coins of a call, `Bars::of`, #1128). WHICH, one definition (`withheld_of_line`, #1090): of the standing transactions that share coins, whether the store holds a row of the coin or the index of inputs alone names it, each is offered once what it is built on is offered and each one ahead of it at its coins is withheld: the mined ones (`completed`, one a mined one is built on, one whose checked proof waits for the gate); ONE A STANDING ACTION OF THE WALLET IS BUILT ON, by the place it keeps; the wallet's own; the received ones, by when a node's word of each stood first (`held_receipts::first_node_word`: the earliest `seen` or `mined` row of `broadcast_seen`, or the time kept under `first_node_word:<txid>` where another word wrote over it), those with none last, between equals the lower row. One that finds a coin held is withheld with what is built on it, and holds no coin from another; so is what is built on an ended one, to any depth and no further than a `completed` one. What is built on one goes by `spends.rs` alone: over a coin of the wallet's, an output that was never its own, or one an action not signed yet names. The walk (`Walk`) looks at each again only when what it waited for is settled, and the records of a write are written at once (`write_records_on`): the work is as long as the payments, what is built on them and the pairs. THE PLACE KEPT is a row of `monitor_state`, `kept_place:<txid>`, the greater the later kept and the further ahead: written by the write in which a transaction comes to stand (`settle_places_on`: of what stood before it and is built on, and of the mined ones, whose proof may be taken back) and by `createAction`'s over what it was given (`WithheldOnce::built_on`), read while an action is built on the payment, and gone when the payment ends or shares no coin any more. It names no user: a store holds one wallet (`one_wallet.rs`), so no two rows of one txid are of two. It is written because nothing else says which of two was offered when an action was built. A road that builds an action, or makes a payment stand, and asks neither, leaves the place to the next that does (the public allocator). A write in which a transaction comes to stand or completes calls `record_standing_on`, one in which it ends goes through `ended_line.rs` and so calls `record_ended_with`, a sync `record_brought_on` and `record_displaced_on`: they keep the `inputHeldByAnother` monitor events (by `outputId`, or by `coin` where the store holds no row of it), left by both purges. No payment ends by it: that is `beaten.rs`' on a checked proof. The pick knows nothing of rivals. `WithheldOnce` reads them (one index seek where there are none), once a pass over an action's coins, the pre-check's and the write's, and `leaving_out` makes the clause; `drop_settled_on` removes the records of a pair in the write that decides it; `storage_sqlx/withheld.rs` keeps the answer for the readers until a write that can change it: the writer's update hook tells of each row (`Changes`), `ReadFrom::holds` says whether the answer read those it wrote, and SQLite's `data_version` moving (another connection's write) drops all (a write reads it on its own connection). `take_inputs_on`: an action being signed takes the free coins its bytes spend, and is refused by name for one another action that stands has taken. `record_started_on`: an action not signed that names a coin from outside the store, refused by name where a mined transaction of the wallet spends it. `shown_mined_on`: a transaction with a descendant `completed` on a checked proof counts as mined; asked by the abort guard, the refusal, the retire, the review's check 1, `end_hold` and `stored_spenders.rs`. Witnesses `contested_change_tests.rs`, `tests/coin_two_spenders_tests.rs`, `tests/one_spender_offered_tests.rs`, `tests/one_spender_over_time_tests.rs`, `contested_change_over_time_tests.rs` (made sequences of events, the invariant and the whole order, `which_wait.rs`, read after each), `tests/standing_payments_tests.rs`, `tests/spent_by_bytes_tests.rs`, and over 3,000 made groups `create_action/tests/stored_spenders.rs` |
| `migrations/009_broadcast_memory_handed.sql`, `handed_pass.rs` | one pass a store, no schema: every `broadcast_seen` row that reads `accepted` is turned `handed` (rows written by earlier versions for the members of a batch hold `accepted` for every member; this line reads `accepted` as a take), behind a done-marker, the `monitor_state` row `broadcast_memory_handed_pass` (004's key and value table). `run_handed_pass` reads the marker on the writer ahead of any write: present, nothing is written (an open under another process's held lock succeeds); absent, the `UPDATE` and the marker's `INSERT` run in one `BEGIN IMMEDIATE` (`begin_immediate`), a store with no such row marked too; each statement also carries the marker's absence. Never again after it: a row written `accepted` later is this line's own and is never touched. Runs ahead of 006, from the migration list (`run_migrations` dispatches 009 to it; `migrate()` reports the highest name) and at every `make_available()`: 006 spares a row whose memory reads `accepted`, so the turn comes first and one open settles both; busy is `StoreBusy`, as every migration that must write. No migration is recorded by name or number: whether one has run is read from what it leaves, so a store 0.13.10 opened and one this line made both open with no manual step. Witnesses: `tests/handed_pass_tests.rs` |
| `migrations/010_recovery_records.sql`, `recovery_records.rs` | five tables of records for #938, the floor's, and the index `idx_outputs_spent_by` (the spent coins alone: an abort, a retire and `listActions` with inputs read by it; a read of the unspent ones is not planned over it): `tx_inputs` (what a transaction spends, by coin; there is no index by txid, the inputs being in the transaction's own bytes), `spenders` (a stranger's transaction that spends a coin of ours), `action_relations` (what an action does to another transaction, and the caller's word), `output_marks` (why a coin is out of offer), `action_records` (one row an action). What each column means, and when a row is written: the head of the `.sql`. Three things were settled after that file landed, and a landed file is not edited: `spends.rs` reads `tx_inputs` and one kind of `action_relations`, `names:<vout>`, a coin of the other transaction that an action not signed yet names and the store held no row of; and a row of `tx_inputs` with an empty `source_txid` is no input but a note that the bytes of its `txid` could not be read, or are not read yet (`unread_bytes.rs`, `whole_index.rs`). Written in one `BEGIN IMMEDIATE`, last of the list, on `migrate()` AND `make_available()`; the floor is read first, so an open that needs nothing writes nothing. FED BY THIS VERSION, and only with what stays true whatever else writes the store: `tx_inputs`, in the write that stores a transaction's bytes (`record_inputs_on`: whole, or its error ends the write and neither is stored), `action_records.over_unproven` of a received row (`arrivals.rs`), and `action_records.posted`, a "yes" for every transaction of the wallet's the posted BEEF carries whole and the store holds no checked proof of, in the last write ahead of the post (`record_posted_on`, given by `StorageSqlx::start_post_on` the rows of that BEEF's `carried_whole` not on record yet). A checked proof is itself the "yes": a write that takes one away, or puts one not checked in its place, first calls `record_posted_of_proof_on`. KEPT SMALL, since every payment pays for it: no row carries a time, a column that is mostly empty is indexed `WHERE ... IS NOT NULL`, and no index repeats what the bytes or the key hold. Over 10,000 payments of one input each, a posted one takes 3,155 bytes of file where it took 2,810 before 010, a kept one 2,241 where it took 2,066: `tx_inputs` 161, the row of `action_records` 92 and its index by txid 82 (a posted one alone), `idx_outputs_spent_by` 12. No "no" is written of an action. `bytes_returned` is written for a `noSend` payment in the write that signs it (`record_returned_on`), but where `returnTXIDOnly` hands `createAction`'s caller no bytes: evidence for a person, which no rule reads. `spenders` holds a transaction whose refuted proof held the last copy of its bytes (`stale_proofs.rs`), until a proof of it is checked again. A read writes a record only where it stores what it fetched (the walk's missing ancestor, `store_fetched_bytes`). A record's own txid is in lower case; a limit: a row whose txid is not may read `Unknown` through these records, and never a false `No`. A new door that stores bytes calls `record_inputs_on`; one that posts calls `StorageSqlx::start_post_on`. Witnesses: `recovery_records_tests.rs`, `tests/recovery_records_fed_tests.rs`, `tests/recovery_records_whole_tests.rs` |
| `recovery_reads.rs` | the reads of those records, each answering `Recorded::{Yes, No, Unknown}`: `spends`, `spender_proven`, `related`, `held_out`, `action_fact`; and `end_of`, how a payment ended, `None` where its row does not read `failed` whatever is on record, the cause `NotKnown` where nothing is. No rule calls one yet (`spends.rs` reads `tx_inputs` and the coins an unsigned action names). A rule asks these, never the tables, since a version from before 010 writes to the store and leaves no record. `action_fact` answers `Yes` or `Unknown`, never `No`; whether bytes left is found by txid, so a row made again for the same transaction reads what the one before it did, and `Posted` is `Yes` for a transaction with a checked proof, from the proof. `spends` answers from the transaction's bytes where the store holds them, `Yes` or `No` with no record read; where it does not, a row of `tx_inputs` is a `Yes` and no row `Unknown`. Witnesses: `recovery_reads_tests.rs`, over two stores 0.13.1 and 0.14.0-beta.10 wrote to after this version migrated them |
| `one_wallet.rs` | A STORE HOLDS ONE WALLET (#981), and a user that holds nothing is never counted (#1016). While no user holds anything it serves each identity that asks and keeps nobody in memory; it becomes X's in the write that first makes X hold something, and every other identity is `Error::SharedStore` from then on, resolved in one place (`storage_sqlx/users.rs`: `serves`, `user_id_of`). A door that writes for its caller does so through `caller(auth)` or `of_user(user_id)`, a handle whose every write asks, inside its own transaction, whether another user holds (`OneWallet::ask`). WHO HOLDS: one with a row of a table of `HOLDINGS` (transactions, outputs, certificates and their fields, commissions, sync states); a `users` row with its baskets, labels and tags is no wallet, and stays; a new table with a `user_id` takes its place there or in `each_table_says_whether_its_user_is_a_wallet`. A FILE THAT HOLDS SEVERAL IS NOT OPENED: `connect_with_options` first counts its wallets (`read_ahead`), ahead of any statement that could change it, through a connection that cannot write; where that one cannot read past a crash's rollback journal, through one of the caller's mode whose first statement is the count. A file whose users cannot be read is that error, not opened. What SQLite itself does to read may still happen: it undoes the cut transaction, and makes its index, `-shm`, beside a `-wal` (for a `file:` name, an empty `-wal` too). EVERY WRITE of a store that serves X asks inside its own transaction whether a row of another user was added to any table of `HOLDINGS` (`OneWallet::another_on`, in `begin_for`): one step where there is no second user, else each table's rows past the last id read (`Served::read_to`), so not a row whose `user_id` an update changes nor one under an id already passed; a migration or a proof's read check holds a pool alone, names no user, and is refused only where several hold (`begin_immediate`). One that finds a second wallet writes nothing and ends the store (`end`), after which the reader pool hands out no connection to any handle and every call that reads is the refusal. No read asks. A new write goes through `write_tx()` or `.write_on(self)`, never `acquire_writer`. `destroy_for(identity)`, which a `Wallet` and a manager call, reads the holder of the file in the write that drops the tables; `destroy()` names nobody. A history is cut in one place, `keep_newest_notes`, which keeps the newest of each kind a rule reads however old it is (`READ_BY_A_RULE`, beside it). A new trait method takes its place in `answered` of `tests/one_wallet_tests.rs` |
| `writer_floor.rs` | the stamp a store carries, the one row of `writer_floor`: the generation of the newest build that migrated it (`WRITER_GENERATION`; a migration an older writer must not miss raises it). Read when the writer connection opens and by `make_available()` and `migrate()`: where it is above this build's the store is opened without its migrations, the writer connection is `query_only`, and every write is refused at `begin_immediate` or `acquire_writer`; reads take no writer, the broadcast memory's among them. A build from before 010 does not read it and is not stopped. Witnesses: `writer_floor_tests.rs` |
| `broadcast_seen.rs` | `SqlxBroadcastMemory` (`BroadcastMemory` over the pool), `StorageSqlx::{record_broadcast_seen, broadcast_seen_for, broadcast_seen_any, get/set_broadcast_pref}`. ONE NAME A SERVICE: a word is written under the service's name in the chain services' list (`TaalArcBeef`), whichever of its names the writer gives (`storage::sent::memory_name`); rows an earlier build left under its results' name (`arcTaal`) are read as that service's, never rewritten, and the next word is met with what both say (`one_word_a_service`). Who asks for a service's latest word reads it through that (`records_on`, `latest_words_on`, the re-ask schedule); who asks whether anyone holds a payment reads every row. Witnesses `storage_sqlx/one_name_tests.rs`. NO LATER WORD OF A SERVICE TAKES BACK THAT IT SAID IT HAS THE PAYMENT: where a negative word takes the place of a `seen` or an `accepted`, the replaced one is kept with its time in a second row, `kept:<service>` (`KEPT_WORD`), in the same write. The rules that hold a payment read every row (the abort, `held.rs`, `held_receipts.rs`); those that ask for a service's latest word read none of the kept (`latest_word_condition`: the memory's records, so what a send leaves out, the unfail pass, the re-asks, the words of an end). A kept row that does not say so (a build that knows no kept rows marked it) gives way to one that does. THE PAYMENT'S END takes the words with it, in the write that ends it and in no later one (`end_words_on`, from `ended_line.rs`, and from a broadcaster's fatal verdict that ended the request alone): the kept rows go, every other reads `rejected`, a `mined` one too unless a checked proof of the transaction stands; nothing of it while another row of the txid stands. One brought back starts with the words it then hears. A service's name that begins `kept:` is refused (`InvalidArgument`) in the one write of a service's row, `record_broadcast_status_on`, as in the memory of a process (`services::broadcast_memory::refuse_kept_name`), so no door writes such a row (`tests/kept_name_doors_tests.rs`). A new reader of the table says which of the two it is. Witnesses `tests/run_node_word_kept_tests.rs` |

## Key Exports

### `StorageSqlx`
The main storage provider struct implementing all wallet storage traits.
`storage::sqlx::StorageSqlxOptions { chain: Chain, rng_seed: Option<[u8; 32]>, script_verifier: Option<Arc<dyn SpendVerifier>> }` configures `new_with_options` and `open_with_options`. `chain` defaults to `Chain::Main` and supplies a fresh settings row; an existing row keeps its stored network. `Chain::Regtest` is the port's extension beyond the reference's stored `main` and `test` values. For `rng_seed`, `None` uses OS entropy, and `Some(seed)` repeats references and change derivations from the store's shared stream; no environment variable supplies the seed.

```rust
// impl Clone by hand: every field shared, none copied
pub struct StorageSqlx {
    reader: Pool<Sqlite>,                            // several connections, PRAGMA query_only = ON
    writer: Pool<Sqlite>,                            // exactly one connection: every write
    settings: Arc<std::sync::RwLock<Option<TableSettings>>>,
    storage_identity_key: Arc<std::sync::RwLock<String>>,
    storage_name: Arc<std::sync::RwLock<String>>,
    one_wallet: OneWallet,                            // the user that holds it (users.rs), its readers
    chain_tracker: Arc<RwLock<Option<Arc<dyn ChainTracker>>>>,  // For BEEF verification
    services: Arc<std::sync::RwLock<Option<Arc<dyn WalletServices>>>>,
    active_transactions: Arc<RwLock<HashMap<u64, ()>>>,         // TrxToken scope tracking
    task_locks: Arc<RwLock<HashMap<String, (String, Instant)>>>, // Multi-instance task locking
    broadcast_memory: Arc<SqlxBroadcastMemory>,
    in_flight_picks: Arc<InFlightPicks>,             // createAction's in-flight reservations
    proof_asks: Arc<ProofAsks>,                      // proofs the BEEF walks asked for a moment ago
    repeat_asks: Arc<RepeatAsks>,                    // what the sources last said of a held payment presented again
    posts_in_flight: Arc<PostsInFlight>,             // the posts in flight in this process (#945)
    // #[cfg(test)] busy hooks: Arc<AtomicBool> each
    // #[cfg(test)] writer_acquires: Arc<AtomicUsize>, one per store, shared by clones; counts writer handouts (#244)
}
```

**One store per file per process (the CLI review of 2026-10-21).** `StorageSqlx` is `Clone`: a clone is a second handle over the same store, the same writer pool (one connection), the same reader pool, and every other field behind the same `Arc` (settings, identity key and name, chain tracker, services, broadcast memory, in-flight reservations, trx tokens, task locks, the tests' busy hooks), so a change through one handle is seen through every other. Give a `Wallet` and a `Monitor` (or two `Wallet`s) clones of ONE store: `let monitor_store = Arc::new(store.clone()); Wallet::new(key, store, services)`. Never `StorageSqlx::open` the same file twice in one process: that is two stores, two writer pools whose writers meet in SQLite and wait on its busy handler (`busy_timeout`, then `StoreBusy { SqliteBusy }`) instead of queueing on one writer, and two reservation sets, so a coin one reserves is not held for the other's pick (the bounded re-check catches the collision, `StoreBusy { MovedUnderUs }` the second time). A new field must be shared the same way (an `Arc`, cloned in `impl Clone`). The cached settings, identity key and name are written only when the value differs (`cache_settings`, `replace_if_changed`): `get_settings`, `storage_identity_key` and `storage_name` lend references out of their locks, shared by every handle.

**Constructor methods:**
- `new(database_url: &str)` - Create from SQLite URL (e.g., `"sqlite:wallet.db"`)
- `in_memory()` - Create in-memory database (useful for testing)
- `open(path: &str)` - Open file-based database (creates if not exists)
- `pool()` - The READER pool (`query_only`: a write here fails `attempt to write a readonly database`)
- `writer()` - The writer pool, one connection. This crate's writes do not name it: one statement is `.write_on(self)`, which asks for a second wallet as `write_tx()` does
- `write_tx()` - A write transaction on the writer, `BEGIN IMMEDIATE`; the only way to open one (`clippy.toml` disallows `Pool::begin`, `Pool::begin_with`, `Connection::begin`, `Acquire::begin`)

**Write lock rules (bsv-wallet-cli #44):** every write goes through `write_tx()` or `.write_on(self)`. Nothing awaits a service or a chain tracker while holding either: ask the network, then write. The BEEF walk reads on a reader connection and writes (a fetched proof, a read check) through the `writer` it is passed; never call it with the writer held (the pool has one connection: it would wait on itself). `create_action` is one step (option B): before the lock it checks the caller's `inputBEEF` roots, picks the change coins on a reader as the allocation would (`ChangePick::DryRun`, marking nothing, never a coin another call of this process has reserved: `InFlightPicks` / `PickReservation`, released when the call returns) and assembles their BEEF once (a coin whose BEEF cannot be built is skipped and the coins picked again; none left that covers is `Error::UnspendableCoin`, `Unspendable coin: txid.vout: ...`), every stored root read against the tracker (`RecordingTracker`); then one `BEGIN IMMEDIATE` transaction writes the action, allocates only those coins (`ChangePick::Within`) and assembles the BEEF from stored bytes with the answers in hand (`CachedTracker`, `writer` `None`). A coin taken or a root unread meanwhile rolls back and the pre-check runs once more; the second time a coin taken refuses `StoreBusy { MovedUnderUs }`, never `InsufficientFunds`, and a root unread refuses `ServiceError` naming its height (the header service was not read; the store did not move). With `signAndProcess` the door is ONE transaction (`create_action_at_door` / `create_action_at_door_internal`, `CreateActionDoor { offer, must_spend, sign_and_process }`): after the create step's rows, the wallet's signer (`DoorSigner`, local CPU, nothing awaited) and `process_action_writes` (processAction's writes on the same connection) run before the one commit; any refusal (`DoorRefusal::{Create, Sign, Process}`) rolls everything back, so a busy anywhere wrote nothing. `process_action_internal` is begin, `process_action_writes`, commit (its own one transaction, for `signAction`). The broadcast comes after the commit; a status write after a post that fails is never the call's error (`storage::broadcast::post_broadcast_status_write_failed`, marker `post_broadcast_status_write_failed`): the row stays `sending` / `unsent` and `send_waiting_transactions` heals it. A payment that ends takes what is built on it with it in the same write (`ended_line.rs`, #944); only the coins the ended ones held are settled after the commit, and a fault there is logged (marker `ended_coins_not_settled`), the locked-input re-check adopting them. `MonitorStorage::review_status` (check 4) ends what an older store, or a sync, left standing on a failed root whose req is `invalid` / `doubleSpend`, but what a broadcaster may hold (`held.rs`). Never return `StoreBusy` after a committed write. A pre-check uncovered only because other calls hold the coins (`InFlightPicks`; planned again with a private `PickReservation`, covered) refuses `StoreBusy { InFlight }` at once, never `InsufficientFunds`. The BEEF the door assembles ends at a stored proof; its raw segment is the wallet's own unmined chain (the host offers unmined own change by default), bounded only by that chain's length: no size gate on purpose (fix the cause, never gate on size); the monitor bounds the chain by fetching proofs. The host's offer (`CreateActionDoor::offer`, `StorageSqlx::create_action_offering`): `ChangePick::DryRun { offer }` picks only offered output ids, `ChangePick::Within` takes the pre-checked coins intersected with the offer; an offer that does not cover, or an empty one, is `InsufficientFunds`. The must-spend list (`CreateActionDoor::must_spend`, the last parameter of `StorageSqlx::create_action_offering`, #353): `must_spend::check_listed` refuses a named id outside the offer or named twice before anything is read; `generate_change`'s funding loop takes each named coin ahead of the pick (`allocate_named_change_input`: the row read, refused by name when not the user's, not wallet-managed change of the default basket under `MANAGED_CHANGE_CLAUSE`, spent or reserved, a received coin no node holds yet, or, for an action that names no rule, that arrived over a parent with no proof and is not proven itself (`Error::PaymentHeld`, with the word it stands on; `inputs` naming one kept in a basket meets the same), a received coin, or change that stands on one, that `received_rule.rs` does not give the action, or a parent neither `completed` nor `unproven` (nor a receipt a node holds that waits, `sending`, for its proof); the dry run reserves it in `PickReservation`, `StoreBusy { InFlight }` when another call holds it; under the lock it is marked `spent_by` as a picked coin), each counted as a picked coin, then the pick while the action is short, the formula unchanged; with no list the loop is the reference's `while fee_excess < 0`. A named coin whose BEEF cannot be built is `UnspendableCoin`, never picked around. A caller-complete transaction takes the list only when its signatures permit funding, else `mustSpend: a caller input is signed over the whole transaction`. Every `mustSpend` text is the port's own: the reference names a transaction's inputs through `inputs` alone, and the offering call with its list is the port's composition. The action writes nothing on a refusal (the pre-check's root-check records, demotions and the default basket may be written). No undo exists. `create_action` asks no provider (`build_input_beef` takes no storage): an ancestor not stored is a refusal naming it; the broadcast rebuild and `list_outputs` with whole transactions still fetch. A sqlx error with SQLite primary code 5 (517 included) converts to `Error::StoreBusy { reason: SqliteBusy { code } }` ("Store busy: sqlite code N"); code 6 does not. The writer not acquired within `STORE_BUSY_CEILING_MS` (the writer pool's `acquire_timeout`) is `StoreBusy { reason: WriterNotAcquired }` at the acquire site only: `begin_immediate` (every `write_tx`, and every single-statement write: `.write_on(self)`, a checked transaction of its own, never `.execute(self.writer())` in production code) and `acquire_writer` (a read on the writer, a setting of the connection). A reader-pool `PoolTimedOut` stays the plain `SqlxError`. A begin or commit (`begin_immediate`, `commit()`) that fails for anything but busy is `DatabaseError`.

**Arcade callback status writes (#205), reached by `hear_pushed_word`:** `mark_transaction_seen_on_network_by`
in `storage_sqlx/monitor.rs` is a take through the one take write
(`competitor_proof::apply_take_on`), and a status frame's lift is ONE store
write on the one writer with nothing awaited ahead of it: the call opens
`write_tx()` and nothing else comes before it, no service, no tracker and no
read from the reader pool. Inside the write, on the writer's own connection,
the stored competitors of the transaction are read
(`competitor_proof::recorded_check_on`): one whose proof row has its
root-check record and whose bytes spend one of the transaction's inputs
refuses the lift on the record (the take's refusal note, `takeNotCounted`
naming it); a stored competitor proof with no record makes the lift wait: no
row raised, no take recorded, the note `takeNotCounted` with why
`storedProofNotChecked`; with no competitor the request goes to `unmined`
from every word but `completed`, every row of the txid neither `failed` nor
`completed` to `unproven`, and the provider's `seen` is recorded in the same
write. A `failed` outgoing row is read by its state there as at every take,
whatever its request reads or with the request gone: released on no evidence
it is recovered, beside a `spent-proven` verdict the frame is refused and
records nothing. A replayed frame with nothing to lift and no such row records the provider's take and
writes nothing else, and a record failure rolls the group back. The wrapper
`mark_transaction_seen_on_network` delegates to it. WHERE A WAITING LIFT
HEALS: in the send-waiting pass (`send_waiting_transactions`, the monitor's
`SendWaitingTask`), never in the frame's call. The waiting request keeps its
word; where that is `unsent` or `sending` the pass posts it again on its
cadence, and its take (an accepting entry that names the txid, or a status source holding
it, `promote_taken` and `promote_if_alive`) goes through
`StorageSqlx::competitor_check`, which asks the tracker of the unrecorded
stored proof with no lock held: confirmed, the take is refused and the root
recorded in that write; refuted, the take is applied. A waiting lift whose
request carries any other word is read by the proof pass, whose checked
proof completes every row of the txid. The SEEN, IN_BLOCK and MINED arms
therefore acquire one writer and take one `busy_timeout`, returning typed
`StoreBusy` without writes when the lock is held (#44), whatever the reader
pool can do (`stream_frame_writer_tests.rs`: the writer held by another
connection, and the reader pool unusable, each answering busy after the
writer's one wait; `stream_take_tests.rs`: the three cells under a tracker
and services that panic when called on the frame's path). A write error or
cancellation before commit rolls back the group. A MINED frame's own proof
keeps its road: after the seen write commits, the proof it carries is
checked by the tracker outside any writer (`ingest_merkle_proof`), then
stored in a transaction of its own; that root check is the one tracker call
a frame makes, and a busy there can follow committed statuses, a delivery's
retry being idempotent. The timing tests cover known and unknown txids below
1.5 times a 200 ms timeout. The host deadline remains CLI #249's job.

**The alive check (`process_action::reconcile_tx_status_via_services`, `AliveCheck`):** four answers, read in one place (`AliveCheck::of`, and `from_detail` for a pass over many): alive (a status detail for the txid reads `known` or `mined`), not alive (one reads `unknown`, every status source's answer), orphan (one reads `orphan`: a node holds it without its parent; no retire and no end, an offer may be made), could not look (no detail for the txid, any other word, an error, or no services; and, from `promote_if_alive`, a source's word that waits: a stored competitor's root is not answered for, or the store lacks the bytes; a refused one is not alive). Its callers and each one's wait on could not look or orphan: the undelivered retire (`promote_if_alive` in `retire_undeliverable_tx`) and the poisoned-chain retire's root answer `ServiceError` with nothing written (`refuse_unless_answered`), the host asks again; `end_hold` ends nothing and asks again after its wait; send-waiting's orphan arm, its definitive-word arm and its unnamed-success arm record the hint, re-asked on the cadence; the receive door's failure path leaves the receipt held (`sending`, `serviceError`), the send-waiting pass asks again; the wallet's wrapper (`reconcile_tx_status`, the after-post write) records the hint, the row `sending`. Witnesses `alive_check_tests.rs`; the word's ask through the retire and the review's check 1, `checked_word_route_tests.rs`. A post's word is read per txid (`broadcast::classify_for_txid`, `bundle_take_tests.rs`).

**ChainTracker methods:**
- `set_chain_tracker(tracker)` - Set ChainTracker for BEEF and proof verification. Without one NO merkle proof is stored: `ingest_merkle_proof` returns `ProofIngestOutcome::TrackerUnavailable`, the BEEF walk fetches none, `internalize_action` holds (`ServiceError`, nothing stored): since #103 the door needs the tracker for the verifier's roots (a missing mining tip gives the latest era, #464), and a missing tracker is could-not-look, never a verdict; with no tracker and services built with no `chaintracks_url`, or no services, it holds with `no_header_source`'s text, the proofs' want of headers (#509); the create door holds a caller's `inputBEEF` root with the same text (#511), and asks the services for a header service only when that BEEF carries a root to verify (#515)
- `clear_chain_tracker()` - Remove the ChainTracker (from then on no proof is stored)
- `get_chain_tracker()` - Internal: get current ChainTracker if set

**The rule of proof (`src/proof_leaf.rs`, BRC-237):** a transaction that serializes to exactly 64 bytes is never taken as proven by a merkle path. `proof_leaf::proven_by(raw_tx, txid, path)` answers the root the path computes, or no where the bytes are 64 long or do not hash to the txid; the no demotes (the caller goes the way of a transaction with no path), it never fails a row. The funnel `store_validated_proof_on` (`StoreProofOutcome::ProvesNothing`), the read check and the checked-proof read (`proof_root_checks::provable_root_on`, `ReadCheck::ProvesNothing`) ask the length alone, of the one copy that hashes to the txid (`proven_txs::hashing_copy_on`: the stored row's, else the caller's, else the store's; the row takes it); with no such copy held a proof is judged by its checked root, as on the stable line, its row holds empty bytes, and the bytes are asked of no service. A stored proof marked checked (`confirm_held_root_on`) holds the same copy, or empty bytes, by the same write (`proven_txs::hold_own_bytes_on`). The callers of `proven_by`: the sync door (`sync::row_proves_its_bytes`, the row's root compared; the chain's answer stays the read check's), the competitor ask and the stored competitors (`competitor_proof::spends`), the bundle walk (`beef_bfs_walk`: a BUMP already in the bundle ends the walk at no 64-byte transaction), the receive door (`internalize_action`: a 64-byte subject refused by name before any verdict or row; `live_word`: a 64-byte ancestor keeps no height) and `process_action_writes` (a signed transaction of 64 bytes refused by name). An entry of a BEEF is the library's answer (bsv-rs `BeefTx::bump_index`, `BeefStream`: none for one of 64 bytes), read as it comes. The proof pass leaves such a request out (`without_unprovable`: no ask, no attempt, one `pathProvesNothing` note). A held proof row of one is no evidence of a take or of the chain (`held_receipts::CHECKED_PROOF_JOIN`, migration 006, `abort_action::chain_evidence_on`), and the sync door judges a row that carries no bytes by the copy the store holds (`held_proof_link`). A bundle this crate builds names no path for such an entry in its written bytes either (`proof_leaf::unlink_unprovable`, in the linker and the prune, and last, after every merge, in the compaction, the stored post, the send-waiting post and the send set), and such a proof row does not hide that its transaction reads `failed` (`get_tx_with_proof`). A place that holds a txid alone (`ingest_merkle_proof`'s arguments, `get_merkle_path`, `verify_txid_merkle_proof`, the unfail read, the status-review joiners) proves a txid alone; the funnel or the read check binds the bytes. Witnesses: `proof_leaf_tests.rs`, `proof_leaf_walk_tests.rs`, `script_pin_tests/sixty_four.rs`, and `tests/`' `proof_leaf_tests.rs`, `sync_sixty_four_tests.rs`, `internalize_sixty_four_tests.rs`, `create_sixty_four_tests.rs`, `held_proof_row_tests.rs`.

**Proof root checks (migration 005, `proof_root_checks.rs`):** every proof the store funnel writes is recorded as checked. A `proven_txs` row with no record (stored before 005, or merged by sync) is checked once when a BEEF read needs it (the walk, stored-BEEF compaction) and demoted when the tracker refutes it; compaction attaches it only once a tracker confirmed it (no tracker or a tracker fault: not attached, as the ingest refuses); a checked row is demoted only by the reorg and review tasks.

**Services methods:**
- `set_services(services)` - Set WalletServices for blockchain operations (required before operations needing chain access)
- `get_services()` - Get WalletServices (returns error if not set via `set_services`)

### `DEFAULT_MAX_OUTPUT_SCRIPT`
Constant defining maximum script length stored inline (10,000 bytes). `processAction` keeps a longer one out of the row; `kept_script.rs` reads it back.

### `entity_names`
Module containing entity name constants for sync operations (exported from `sync.rs`).

### BEEF Verification Functions
Exported from `beef_verification.rs`:
- `verify_beef_merkle_proofs(beef, chain_tracker, mode, known_txids)` - Verify all merkle proofs in a BEEF
- `verify_txid_merkle_proof(beef, txid, chain_tracker)` - Verify a single transaction's merkle proof

## Trait Implementations

`StorageSqlx` implements the full trait hierarchy defined in `src/storage/traits.rs`:

```
WalletStorageReader     - Read operations
        ↑
WalletStorageWriter     - Write operations (+ TrxToken scopes)
        ↑
WalletStorageSync       - Sync operations
        ↑
WalletStorageProvider   - Full provider interface
        +
MonitorStorage          - Background monitoring operations (+ task locking)
```

### WalletStorageReader Methods
| Method | Description |
|--------|-------------|
| `is_available()` | Check if storage is initialized |
| `get_settings()` | Get cached settings (OnceLock fallback to default) |
| `get_services()` | Get WalletServices instance (error if not set) |
| `find_certificates()` | Query certificates by certifier/type |
| `find_output_baskets()` | Query output baskets by name |
| `find_outputs()` | Query outputs with filters |
| `find_proven_tx_reqs()` | Query proof requests by status, the stored word read and bound through the one map (`request_words.rs`, shared with the sync's read and write) |
| `find_transactions()` | Query transactions by status, every user's as the store holds one wallet (`storage_sqlx/transactions.rs`); the bytes and the bundle left out under `no_raw_tx`, else the txid's own by the one read (`unread_bytes.rs`) |
| `received_standing()`, `received_payments()` | Where one received payment stands, and how it ended, and every one that has not ended (`received_standing.rs`) |
| `sent_standing()` | Where one payment the wallet made stands, and what its person may do (`sent_standing.rs`) |
| `list_actions()` | List transactions with labels, inputs, outputs (label ANY/ALL filtering via CTE); inputs by output id, each `sequenceNumber` and `unlockingScript` from the action's parsed raw transaction (#307) |
| `list_certificates()` | List certificates with field values and keyring |
| `list_outputs()` | List spendable outputs with tags and labels (tag ANY/ALL filtering via CTE); every output of a received transaction (`is_outgoing = 0`) that is `sending` (held) is left out, a basket insertion included, and so is out of `Wallet::balance`; the wallet's own `sending` action (`is_outgoing = 1`) is listed with every output, a payment merged into it included |

### WalletStorageWriter Methods
| Method | Description |
|--------|-------------|
| `make_available()` | Initialize and load settings |
| `migrate()` | Run schema migrations |
| `destroy()`, `destroy_for()` | Drop all tables in one write; the second asks in that write whose the store is |
| `find_or_insert_user()` | Get a user, or make it; refused where another holds a wallet (`one_wallet.rs`) |
| `insert_certificate()` | Insert new certificate |
| `insert_certificate_field()` | Insert certificate field with keyring |
| `relinquish_certificate()` | Soft-delete certificate |
| `relinquish_output()` | Remove output from basket |
| `abort_action()` | Abort pending transaction, release locked outputs (delegates to abort_action.rs) |
| `create_action()` | Create new transaction with inputs/outputs (delegates to create_action/mod.rs) |
| `process_action()` | Process signed transaction (delegates to process_action.rs) |
| `internalize_action()` | Internalize external transaction into wallet (delegates to internalize_action.rs) |
| `update_transaction_status_after_broadcast()` | Update tx status after broadcast success/failure (delegates to process_action.rs) |
| `update_transaction_status_after_post()` | The wallet's post (the composition's, and `sign_action`'s since #330): the `processActionPost` note with the per-instance words, then the statuses as `update_transaction_status_after_broadcast()` (#187) |
| `review_status()` | Sync proven_tx_req completion status to transaction table |
| `purge_data()` | Remove what is old and held twice, by `last_copy.rs` |
| `begin_transaction()` | Begin a TrxToken transaction scope; returns opaque u64 token |
| `commit_transaction()` | Commit a TrxToken transaction scope |
| `rollback_transaction()` | Rollback a TrxToken transaction scope |

### WalletStorageSync Methods
| Method | Description |
|--------|-------------|
| `find_or_insert_sync_state()` | Get or create sync state |
| `set_active()` | Set user's active storage |
| `get_sync_chunk()` | Get data chunk for synchronization |
| `process_sync_chunk()` | Apply received sync chunk with upsert logic |

### WalletStorageProvider Methods
| Method | Description |
|--------|-------------|
| `storage_identity_key()` | Get storage identity key |
| `storage_name()` | Get storage name |
| `set_services()` | Set WalletServices for blockchain operations |

### MonitorStorage Methods
| Method | Description |
|--------|-------------|
| `synchronize_transaction_statuses()` | Adopt proof-less transactions that have no req (`adopt_unproven_transactions`: link and complete beside a `proven_txs` row this store has checked, `CheckedProof::read_on`; else create an `unmined` req, bounded per pass; a `completed` req that names no proof row, or one without its transaction's bytes, asks again), settle each request that waits for a proof beside a received payment all of whose rows are `failed`, as an older version or a sync leaves it (`settle_asked_beside_ended_received`: the status sources asked once, the payment back where one has it, else the request `invalid`), THEN query unmined/unknown/callback/sending/unconfirmed proven_tx_reqs, keep those the schedule asks after now (`reasks.rs`), with the received payments that are held and due, call `services.get_merkle_path()`, update proven_txs/proven_tx_reqs/transactions on proof found; every pass that finds no proof is an attempt; past the reference's limit (144 mainnet, 100 otherwise (the reference's testnet limit, #481)) the count writes no word and the req stays in the proof set (bsv-stack-lean #66; the reference writes it off, zanaadu-v2#368); then the payments absent and due are offered again (`reasks.rs`) |
| `send_waiting_transactions()` | Query unsent/sending proven_tx_reqs older than min age, build BEEF from its own bytes, whichever row holds them (none that hash to the txid, or none that read: `end_unreadable`, by a status source's word; no bytes in any row: it waits), + input_beef, broadcast via `services.post_beef()`; every word short of an acceptance is a hint recorded on the request and offered again by the schedule (`offers.rs`), which also ends the hold of a received payment nobody took, a named competitor queued for a proof ask (bsv-stack-lean #65, #66) |
| `abort_abandoned()` | Query unsigned/unprocessed outgoing transactions older than timeout, abort each via `abort_action` |
| `un_fail()` | Re-check failed transactions and `unfail` requests against the chain; found, restore to unmined/unproven; an `unfail` request with no proof goes to `invalid` only while it still reads `unfail`. An output of a recovered transaction opens only when a provider answers it unspent, its row records no spender and `stored_spenders` finds none (read inside the write that opens it). Each output the recovery leaves closed is recorded as withheld in the recovery's own write; the record goes in the write that opens the output, or once a completed spender is held or a provider answers it spent with proof; with no answer, a hint, any other spender, an unread row, an output's row that cannot be read or a busy store it stays and a later pass tries again (`try_withheld_outputs`, one call and at most 20 records a pass). The pass ends with the re-check of the inputs a failed transaction still holds (`recheck_locked_inputs`, at most 20 of those due) |
| `review_status()` | Monitor-level status review (no AuthId required); an invalid request fails its outgoing rows that no broadcaster may hold (`held.rs`; beside a held one the request goes back to `unmined`, or to `unsent` where no take is on record, and a row never broadcast keeps its word; a received row only on evidence against its transaction on record, `word_scope.rs`) and voids their created outputs atomically, leaving consumed inputs unchanged; every terminal failed creator's outputs still `spendable = 1` are voided each pass, so a store from 0.13.0 heals on the pass after upgrade (#175) |
| `purge_data()` | Monitor-level purge (no AuthId required), by the same rule as the user's (`last_copy.rs`); every request the unfail pass asks about stays, however old: `unfail::asked_about_by_unfail`, the one definition both read (#1097). Witnesses `tests/unfail_without_recheck_tests.rs`, `tests/evidence_kept_tests.rs` |
| `try_acquire_task_lock()` | Acquire in-memory task lock for multi-instance monitor support (lock TTL = 2x task interval) |
| `release_task_lock()` | Release a previously acquired task lock |
| `update_proven_tx_req_status()` | Update proven_tx_req status directly |
| `mark_transaction_seen_on_network()` / `mark_transaction_seen_on_network_by()` | One transaction for both statuses and the provider hint; one busy wait on the SEEN, IN_BLOCK and MINED callback status paths (#205) |

### Utility Methods (on `StorageSqlx` directly)
| Method | Description |
|--------|-------------|
| `find_user()` | Find user by identity key |
| `find_user_by_id()` | Find user by ID |
| `insert_user()` | Insert a user; refused where another holds a wallet (`one_wallet.rs`) |
| `update_user_active_storage()` | Update user's active storage |
| `find_outputs_internal()` | User-scoped full output rows, including stored origin and spending metadata (no auth) |
| `find_output_by_outpoint()` | User-scoped full output row by txid + vout |
| `allocate_change_input()` | Allocate a change input for transaction |
| `count_change_inputs()` | Count available change inputs |
| `find_output_baskets_internal()` | Internal basket query |
| `find_or_create_default_basket()` | Find or create the "default" basket |
| `find_certificates_internal()` | Internal certificate query |
| `find_certificate_fields()` | Get fields for a certificate |
| `find_proven_tx_reqs_internal()` | Internal proven_tx_req query |
| `get_proven_or_raw_tx()` | Raw tx bytes from `proven_txs`, else a `proven_tx_reqs` row in the reference's six statuses; never for `transactions.raw_tx` alone (#351); the bytes are the copy that hashes to the txid, from that row or another, whatever that row holds, or none (#977) |
| `find_or_insert_sync_state_internal()` | Internal sync state lookup |
| `get_labels_for_transaction_id()` | Get labels for a transaction |
| `get_tags_for_output_id()` | Get tags for an output |
| `admin_stats()` | Get administrative statistics |

`StorageSqlx::allocate_change_input()` in `storage_sqlx/output_selection.rs`
returns the claimed row's `type` column as `TableOutput.output_type`.
The create door uses the separate allocator in `create_action/allocation.rs`,
whose inputs are returned with the `P2PKH` type.

Both allocators and both counts take only a row that is a coin
(`amounts::IS_COIN`) and only wallet-managed change, the
reference's filters (`StorageKnex.allocateChangeInput` 2241-2250 at
ts-stack edf6e03; `MANAGED_CHANGE_CLAUSE`, #295): `change = 1`,
`type = 'P2PKH'`, `provided_by = 'storage'`, `purpose` `change` or
`receive` (the port's spelling of a received wallet payment, #169), a
non-empty `derivation_prefix` and `derivation_suffix`, spendable and
`spent_by` null. The door takes a `completed` or `unproven` parent; the
public allocator takes those and `sending` unless `exclude_sending`
(2230-2231, 2256). A caller-provided coin, a non-P2PKH coin, a coin with
any other purpose (a synced row without one is stored `''`, #313) or no
derivation fields is never picked as change.

Which RECEIVED coins an action may spend is `received_rule.rs`' to say, the
one predicate, asked by both allocators and both counts, the must-spend list
and a coin named in `inputs` (#1088, #169, #304). A received coin is known by
its transaction (`is_outgoing = 0`), whatever its basket or purpose. One whose
transaction is `completed` is any coin; below a node's word no action reaches
one, the label or not (`held_receipts::spendable_condition`,
`Error::PaymentHeld`). Between the two, by the store's value of
`WalletOptions::received_take` (`held_receipts.rs`, `keep_received_take`: written only
where a host names one, a change said once by the marker
`received_take_changed`, read by `received_take()`; a wallet given none leaves
it, #1101):

| setting | counted and listed from | spent by an action that names no rule from | by one that names `underReceivedRule` from |
|---|---|---|---|
| `Node` (the default) | a node's word | a node's word (*) | a node's word |
| `NodeCounted` | a node's word | its checked proof | a node's word |
| `CheckedProof` | its checked proof | its checked proof | a node's word (the coin named: the pick takes only what is counted) |

(*) Where the payment arrived over a parent with no proof (`arrivals.rs`), or
its arrival is not known, an action that names no rule waits for its checked
proof at every setting (`Error::PaymentHeld`); one that names it does not.
A confiscation transaction's coin waits for its checked proof in every cell,
the rule named or not (`spendable_condition`); the reads have no reason of its
own for it and answer `OverUnproven`, or `ArrivalNotKnown` where the arrival is
not known.

At the default the action given such a coin has the label written on it by the
store (`record_received_rule`), whether it named it or not; the pick takes
proven coins and the wallet's own change first and such a coin only while they
do not cover the action; what the action makes is the wallet's own change. At
the other two settings change that stands on such a coin, back to a
`completed` transaction (`tx_inputs`), is taken under the rule alone, and is
counted and listed meanwhile; a coin of the wallet's own action, kept in a
basket and named in `inputs`, asks for no label at any setting. At every
setting, named or not, what stands on a
payment that another's checked proof has beaten, or that is held (`sending`)
with no node's word, is taken by no action (`built_on_no_ground`), and is
counted and listed meanwhile, but where the other is a transaction of the
store that stands: then `contested_change.rs` holds it back. The word and
the setting are asked when a coin is picked or named, and by the public
allocator again in the write that claims it: an action already prepared is
sent as it was built. `broadcast_seen` is not synced, so a coin
that came by a sync waits for the first word heard in its new store. The label
is matched after `normalize_label` (`underreceivedrule`, #437); the public
allocator and its count name no rule.

THE WORD FOR ONE PAYMENT (#1122): the label has a second form, one a payment,
`underReceivedRule:<txid>`. An action that carries that form alone reads the
last column for the payments it names, and the one before it for every other;
the wallet's own change it is given, at the two settings that wait, where every
received payment below its proof under it, at any depth, is named. With the
plain label beside it the word is for the whole action. A txid the store holds
no received payment of names nothing; the form with anything but 64 hexadecimal
digits after it is refused by the argument check (`create_args.rs`), nothing
written. The two forms are read once a call (`received_rule::Named`). The label
the store writes on an action given a received coin is the plain one, whichever
form its caller used: a record, not the caller's word. Witnesses:
`tests/received_named_payments_tests.rs`, `tests/received_table_tests.rs`
(the table), `tests/received_ground_tests.rs` (what is built on one),
`tests/received_spend_tests.rs`, `tests/received_coin_rule_tests.rs`. The
reference's `action_batch_outputs` exclusion (2252-2255) has no port
equivalent: the port has no action batches.

Bench seam: `benchmark_allocate_change_input()` (create_action/allocation.rs) wraps the test-only allocator for the door bench; it and `benchmark_support::allocate_change_input` compile only under the non-default `bench-support` feature.

## Commission Tracking

The storage provides commission tracking for monitoring redeemable outputs:

| Method | Description |
|--------|-------------|
| `insert_commission(user_id, transaction_id, satoshis, locking_script, key_offset)` | Record a new commission output |
| `get_unredeemed_commissions(user_id)` | Query all unredeemed commissions for a user |
| `redeem_commission(commission_id)` | Mark a commission as redeemed |

## Monitor Events

Event logging for background task monitoring and debugging:

| Method | Description |
|--------|-------------|
| `log_monitor_event(event, details)` | Record monitor event with optional JSON data |
| `get_monitor_events(limit, event_filter)` | Query events by type with limit |
| `cleanup_monitor_events(older_than)` | Remove events older than retention period, but for `outputWithheld` (the unfail task ends those) |

## Abort Action Implementation

The `abort_action.rs` module cancels pending transactions and releases locked UTXOs:

### Core Function
```rust
pub async fn abort_action_internal(
    storage: &StorageSqlx,
    user_id: i64,
    args: AbortActionArgs,
) -> Result<AbortActionResult>
```

### Functionality
| Feature | Description |
|---------|-------------|
| Transaction lookup | Finds by reference or txid (if 64 hex chars) |
| Status validation | Only abortable statuses: unsigned, unprocessed, nosend, nonfinal, unfail |
| Outgoing check | Must be an outgoing transaction |
| Output protection | Fails if transaction outputs have been spent |
| UTXO release | Sets `spendable=true`, `spent_by=NULL` for locked inputs |
| Status update | Sets transaction status to 'failed' |
| Request | A `noSend` transaction's request is set `invalid` in the same write (the broadcast abort's word), unless another row of its txid that is not failed stands beside it |

### Abortable vs Non-Abortable Statuses
| Abortable | Non-Abortable |
|-----------|---------------|
| unsigned, unprocessed, nosend, nonfinal, unfail | completed, failed, sending, unproven |

## Process Action Implementation

The `process_action.rs` module handles signed transactions after `create_action`:

### Core Function
```rust
pub async fn process_action_internal(
    storage: &StorageSqlx,
    user_id: i64,
    args: StorageProcessActionArgs,
) -> Result<StorageProcessActionResults>
```

### Functionality (1:1 Parity with Go/TypeScript)
- Args validation (reference, txid, raw_tx: exactly one whole transaction, before any lookup)
- txid validation via double SHA256 hash
- Transaction lookup by reference with isOutgoing validation
- inputBEEF validation (ensures not already processed)
- Status validation (must be 'unsigned' or 'unprocessed')
- Script verification and offset parsing from raw_tx
- DB updates: transaction, outputs, proven_tx_req
- Status determination: nosend/delayed/immediate modes
- Batch support and re-broadcast (is_new_tx=false)
- A txid named in `sendWith` beside a new action is sent only when the caller's own transaction row of it reads `nosend`, and the send moves the caller's own rows of it alone (`update_transaction_status_by_txid` takes the user); the wallet then posts it with the action in one post (`src/wallet/send_set.rs`, both doors); for any other nothing is written (no request, no transaction row, no output) and its `sendWithResults` entry answers from the caller's row (`named_txid_not_sent`: `sending` for `sending`, `unproven` for `unproven` or `completed`, else `failed`, a txid the caller holds no row of included, whatever the store holds of it). Each named txid is judged alone. An aborted `noSend` action (its transaction `failed`) named in a later `sendWith` is not sent and stays `failed` (`tests/send_with_named_txid_tests.rs`). Named alone (`is_new_tx` false, the stored post, `find_stored_post`), a txid resolves within the caller's rows only and an ended (`failed`) row answers `failed`; a row already `sending` is posted again by that door, and a set with a `failed` member is not sent at all (`tests/send_with_alone_tests.rs`). By either road one of which no row holds the bytes answers `failed` with nothing written: it stays `nosend`, for its person to abort (#977)

### Status Determination
| Condition | Transaction Status | ProvenTxReq Status |
|-----------|-------------------|-------------------|
| is_no_send && !is_send_with | nosend | nosend |
| that one, once a post carries it whole (`start_post_on`) | sending | unsent |
| is_delayed | sending | unsent |
| immediate (SendWithResult) | sending | unsent |
| already sent | unproven | (existing) |
| immediate post accepted | unproven | unmined |
| immediate post refused, a double-spend word, or a fault (a hint, bsv-stack-lean #66) | sending | unsent (the word on its history, the re-ask on the cadence) |

Note: Immediate broadcast uses `"sending"` status (not `"unproven"`). The wallet layer calls `update_transaction_status_after_broadcast()` AFTER broadcast to finalize status; if that write fails it is logged (`post_broadcast_status_write_failed`) and the call still succeeds, the send-waiting task healing the row.

`process_action_internal` opens its own `write_tx`, runs `process_action_writes(storage, conn, user_id, &args, inputs)` and commits; `createAction`'s door calls `process_action_writes` on its own transaction instead.

## Internalize Action Implementation

The `internalize_action.rs` module allows a wallet to take ownership of outputs in external transactions:

### Core Function
```rust
pub async fn internalize_action_internal(
    storage: &StorageSqlx,
    user_id: i64,
    args: InternalizeActionArgs,
) -> Result<StorageInternalizeActionResult>
```

### Protocols
| Protocol | Description |
|----------|-------------|
| `wallet payment` | Adds output value to wallet's change balance in "default" basket |
| `basket insertion` | Custom output in specified basket, no balance effect |

### Functionality
- AtomicBEEF parsing with atomic_txid validation
- An entry the BEEF names by its txid alone is refused once the structure passed, whether or not the store holds the transaction (`The tx parameter must be valid AtomicBEEF: transaction <txid> is carried by txid alone`); one no BUMP proves is an invalid BEEF ahead of it (#913, `tests/internalize_txid_alone_tests.rs`)
- BEEF verification against ChainTracker (if set)
- Output extraction (satoshis, locking scripts); what is taken totals at most the supply (`total_of_outputs`), which the structure pass has held the whole transaction to
- Merge support for existing transactions: with a proof this store checks, one of any status, which it completes; with none, or one the gate defers, `completed`, `unproven`, `sending` or `nosend`, any other refused by its status (#942), but a received one that is `failed` while a competitor's checked proof stands: answered as a first presentation against that proof, by the same code, nothing written or posted (#1008, `tests/presented_again_beaten_tests.rs`)
- Balance tracking with net satoshi change calculation
- Label and tag support for transaction/output organization
- Received wallet payments carry `outputs.purpose = "receive"`, including converted custom outputs; which action may spend one before its proof is `received_rule.rs`' to say (above).
- ProvenTxReq creation for unproven transactions
- The held word (the owner's ruling of 2026-11-17, DECISIONS 29.1): a new transaction with no checked proof that was not taken is written `transactions.status = 'sending'` with its request `unsent`. Taken at the door is a recorded take or a stored proof whose root was checked (`held_receipts::was_taken`, `taken_condition`, `checked_proof_condition`, `node_condition`): `broadcast_seen` holds a node's word, `seen` or `mined`, for the txid (`accepted`, a broadcaster's receipt of the bytes, takes no received payment; the wallet's own are taken on it as before; a host may ask for the checked proof alone, `WalletOptions::received_take`, kept in `monitor_state` under `received_take`), and no other's checked proof has beaten it (`beaten.rs`), or a `proven_txs` row is stored for it that `proof_root_checks` records at its height with its root (a checked row, migration 005; a row with no record is not evidence); a request's word alone is not read, so a receipt beside any request with neither is held. Migration 006 keeps its own rule for rows written before (above). The door's post (`post_beef_to_a_node`), when any instance answers with a node's word (or a status source holds it), moves the request to `unmined` and the transaction to `unproven` and records the take in the same write (`held_receipts::record_take_on`: each accepting instance's name with the word its `taken_by` gives, else `chain` with `seen`), so the row's word and the record agree whichever services a host built (the crate's `Services` records an acceptance itself, `accepted` only for a txid an accepting entry names and `handed` for every other transaction of the delivery; `handed` is no node's word, so neither the door nor the per-user review reads a take from it, and unfail's `memory_holds` and the seen set do not count it; the abort guard `memory_accepting_word` reads it as it reads an acceptance, the bytes having left, and `post_record_on` counts it as any instance's row; a host's `WalletServices` and the mocks record none); every other word, no answer and no services leave it `sending`. The door posts each presentation (the keeper's reading 11 of section 30): whenever it writes a new row held (no checked proof, no recorded take) it posts once to each named instance, whatever request stands for the txid; a merge (a repeat) posts nothing. A competitor's checked proof stands against any take (`competitor_proof.rs`, the keeper's ruling of 2026-11-18): `StorageSqlx::competitor_check(txid, bytes)` finds a transaction the store records as spending an outpoint this one spends (an `outputs` row at the outpoint whose `spent_by` names it) with a `proven_txs` row (with or without its root-check record) whose bytes spend it, and asks the tracker whether its path's root checks now (confirmed beside a row with no record, the take's write records it) (one indexed read per input, one header read per competitor found; asked before any writer is held; a tracker that cannot answer leaves it undecided, and a take beside it waits). The door asks before its rows and its post: one standing, it writes nothing, posts nothing and answers `doubleSpend` naming it with the send result `failed`. Every writer of a take (`record_door_take`, send-waiting's `promote_taken`, `promote_if_alive` for send-waiting and the retire path, unfail's `recover_false_failed_req`, `process_action`'s success arm) reaches `competitor_proof::apply_take_on` on its own write transaction: the request to `unmined` from every word but `completed`, every row of the txid neither `failed` nor `completed` to `unproven` (`TakeRows::LiftFailed`, unfail's, every row but `completed`), each take recorded; while a competitor's checked proof stands (or one was stored after the lookup, the indexed read run again in the write), or one is on record as a `spent-proven` verdict against a `failed` outgoing row of the txid, nothing is raised, no row lifted and a `takeNotCounted` note goes on the request (`TakeApplied::Refused`; the door answers `doubleSpend`, naming no competitor for a verdict alone). In the same write, behind that guard, each `failed` outgoing row of the txid is read by its state, not by who released it (`abort_recovery`, the keeper's readings 18 and 20): released (no output spent by it) with no competitor's checked proof on record, it is recovered (`recover_released_on`): the transaction `unproven`, each input still free (or consumed with no spender recorded) marked spent by it again, its own outputs that nothing spent opened (named by the abort's mark, the request's history key `abort`, where it is there, else read from the row), a `takenAfterAbort` or `takenAfterRelease` note naming the takers, the mark recovered once; an input another action spends stays with it (the proof decides). An input still locked by it (the retire path's `failed`, all of its inputs or some): it stays ended, every input of it still free is marked spent by it again, a `takeHeldAsHint` note, the request keeps its word unless a live row of the txid needs it raised. A `spent-proven` check at one of its input outpoints (on the wallet's row of the coin spent by it or by nothing): the take is refused, above. The inputs are read from a stored copy that hashes to the txid (`held_transaction_on`); with none the take writes only a `takeNotRecovered` note (`TakeApplied::Withheld`, the door's answer `serviceError`). A refusal of the wallet's own run leaves no `failed` row (the signing check refuses before any write), and a received row that has ended is recovered as the wallet's own is by a node's word alone, where every row of its txid has ended (`ended_rows`); `LiftFailed` (unfail) marks the inputs in the same write through the same `remark_inputs_spent_on` (witnesses `tests/held_answer_abort_take_tests.rs`, five writers by six causes; `tests/held_answer_release_take_tests.rs`, five writers by four states). A checked proof completes every row of its txid, a `failed` one included, in its own write (`proof_completion::complete_on_proof`): its inputs marked spent by it, its own outputs counted, another action that spends one of them ended in that write (`tests/held_answer_proof_failed_row_tests.rs`). The descendants an abort ended stay ended when the root is recovered; the root's output a `failed` descendant spent is released in the recovery's write only on a positive ground that the descendant was never posted (a request whose whole history reads, with no `previous` key and no `doorPost`, `processActionPost`, `immediateBroadcastHint`, `sendWaitingHint`, `broadcasterRefusalHint`, `lostProofAnnounce` or `submissionStarted` note on its history, no `broadcast_seen` row naming an instance, no network row but `rejected`; `attempts` is not read, the abort and the release count on it too; or no request beside a row never signed, `transactions.txid` and `raw_tx` empty), else it stays spent by the descendant: a signed row whose request is gone (the purge deletes an ended request) is one the store cannot tell, and an output with a `spent-proven` check at its own outpoint is never released. A post cut off between the bytes leaving and its answer's record is seen since #945: the `submissionStarted` note is written ahead of the post and counts as one of those notes; a post an earlier version made and was cut off in is the window the store cannot see (`tests/held_answer_descendant_take_tests.rs`). An input of the recovered row another live action holds stays with it, the recovered txid queued on that action's request as its competitor (`tests/held_answer_recovered_loser_tests.rs`). The status review's check 3 completes only on a proof this store checked (`storage_sqlx/review_proofs.rs`, `tests/held_answer_review_proof_tests.rs`). A send-waiting hint never rewrites a request another write moved during its post (`AND status IN ('unsent', 'sending')`), and its flip to `sending` ahead of the post carries the same condition: a request another write moved since the pass picked it is not posted. Its take (`TakeRows::HeldAndOpen`) reopens no `invalid` or `doubleSpend` request unless a row of the txid is live after the lift, and the caller hears what the row reads (`after_take`; `tests/send_waiting_guard_tests.rs`). A take is read per txid (`internalize_answer::accepting_instances`) at the door, by send-waiting and in the wallet's own post. A post nobody took writes the door's note (`door_notes.rs`, `record_door_post_note`: `what` `doorPost`, `door` `internalize`, the presenting `user`, the `instance`, its cleaned words, at most 256 bytes; one per instance per request, the newest replacing the door's older one, `*` when no instance answered or no services were configured), leaves a request `unsent`, `sending` or `unprocessed` as `unsent`, and leaves any other word (`nosend`, `unmined`, `invalid`, `doubleSpend`); `attempts` moves only for a request this presentation created, and so does `updated_at` (the send-waiting re-ask clock) but for the writes of the post's mark and words (`post_record.rs`). Before, the door posted only a request it created. Held, every output it gives the wallet (a payment or a basket insertion) is out of `listOutputs` and the balance and offered by no allocator, `underReceivedRule` included (a named must-spend: `is not spendable: its transaction is sending`); `listActions` lists it `sending` with its outputs. Without a host's call, `sending` moves to `unproven` by the send-waiting task's success, an Arcade SEEN frame, `promote_if_alive` (send-waiting and the retire path), the unfail task's recovery of a transaction a status source knows (`recover_false_failed_req`, every row of the txid not `completed`) and a proof (`completed`); each records its take in the same write (send-waiting's post each accepting instance with `accepted`; its status-source success, `promote_if_alive` and unfail `chain` with `seen`; the SEEN frame its provider with `seen`, written beside its row in the same write, a failure of the record rolling the row back with it, #201). The wallet's own successful post of a signed transaction (`process_action.rs`, the success arm of the broadcast outcome, `update_transaction_status_after_post_words`) applies the same one write: every row of the txid that is not `failed` or `completed` to `unproven`, the request to `unmined` from every word but `completed` (an `invalid` or `doubleSpend` request with no competitor's proof included, which it once left), and records the take in the same write: each accepting instance's name with `accepted` (from the post's per-instance words), or `chain` with `seen` when a status source holds a refused transaction; a bare success with no words records nothing. Witness `tests/internalize_own_post_take_tests.rs`. The monitor's `ReviewStatusTask` runs `review_status_impl`, which has no such arm: the heal of `sending` with an `unmined` or `completed` request is the per-user `WalletStorageWriter::review_status` (`maintenance.rs`), a host's call, and it heals a received row only on a recorded take or a stored proof whose root was checked (`taken_condition`), to `completed` only with the proof linked; the wallet's own outgoing `sending` row (`is_outgoing = 1`) heals on its request's word, as before the held word (to `completed` only with its proof linked). A checked proof the proof gate deferred is `unproven` with an `unmined` request, never posted. A repeated call bringing the checked proof of a received payment proves it in that write (`completed`, the proof linked; `unproven` where the proof gate defers it). A receipt a node holds under a host that asks for the proof is `sending` with its request `unmined`, the proof pass's. `StorageSqlx::received_standing` is the typed read of where a received payment stands and on which word. The call's answer (`internalize_answer.rs`, readings 1 and 10 of section 30), of what the store holds of the received payment once the call's last write is over: taken, `accepted: true` with no send result; held, a take whose write failed included, the storage result carries `send_with_results` `[{txid, sending}]` (never `failed`) and `not_delayed_results` `[{txid, status}]`, the status `doubleSpend` when any refusal named a competitor, or where the call heard a take and another's checked proof has beaten the payment (the competitors in `competing_txs`), `invalidTx` only when every named instance said no, otherwise `serviceError` (no services, no instance answered, or some said no and some did not answer), the request's note recording the same word (`internalize_answer::status_word`); a refuted presentation carries `[{txid, failed}]` and `doubleSpend` naming the competitor; the wallet raises `Error::ReviewActions` from them (`src/wallet/CLAUDE.md`). A repeat by the same user (the merge path) posts nothing and is answered by what is then known: held with no node's word on record, the status sources are asked about its id (`ask_of_held`: one read, or the last one's answer while it is younger than `NODE_WORD_WAIT`, `repeat_asks.rs`; over within the same, no write open and no manager's queue held), it is taken by that call where one holds it (`chain` with `seen`) and held again otherwise. Witnesses: `tests/internalize_held_receipt_tests.rs`, `tests/internalize_held_word_tests.rs`, `tests/internalize_taken_record_tests.rs`, `tests/internalize_door_post_tests.rs`, `tests/internalize_held_answer_tests.rs`, `tests/internalize_held_answer_cells_tests.rs`, `tests/internalize_competitor_proof_tests.rs`, `tests/internalize_door_words_tests.rs`, `tests/received_again_tests.rs`
- Remittance exclusivity (#337, #371): one remittance per output. At step 0, per output in order and ahead of the remittance's fields (its customInstructions, its tags bound) and of any BEEF, a `wallet payment` with no `paymentRemittance` or carrying an `insertionRemittance` refuses `Error::ValidationError("The output remittance parameter must be only paymentRemittance for wallet payment")` and a `basket insertion` with no `insertionRemittance` or carrying a `paymentRemittance` refuses `Error::ValidationError("The output remittance parameter must be only insertionRemittance for basket insertion")`, the reference's `WERR_INVALID_PARAMETER` (ts-stack@edf6e03 `validationHelpers.ts:972, 975`, before `validateBasketInsertion` at 981-982). An earlier output's refusal answers ahead of a later one's. Step 9's missing-remittance check is defensive only, unreachable behind step 0. Witnesses: `internalize_remittance_tests.rs`
- validateWalletPayment (#377): at step 0, per output in order, after remittance exclusivity and ahead of the description and labels, a wallet payment's `derivationPrefix`, then `derivationSuffix`, must be base64 as validateBase64String reads it (trimmed with ECMAScript's whitespace by `label.rs`, as the key below is, so U+FEFF is stripped and U+0085 kept; not empty, the alphabet, `=` only in the last two places, a length that is a multiple of 4), else `Error::ValidationError("The derivationPrefix parameter must be valid base64 string")` (or `derivationSuffix`); then `senderIdentityKey` must be a compressed secp256k1 key in hex, else `Error::ValidationError("The senderIdentityKey parameter must be <mustBe>")` with validateHexString's `even length, not <n>.`, `hexadecimal string.`, `at least 66 length.`, `no more than 66 length.` or `a valid compressed secp256k1 public key` (ts-stack@edf6e03 `validationHelpers.ts:914-923`, 488-498, 185-191, 522-534). `Wallet::internalize_action` runs this shared validator before the BRC-29 derivation check (#376), so an empty derivation or invalid sender now answers this argument text through `WalletRefusal` with class `InvalidParameter`. The validator returns each payment's sender as the key it parsed from the trimmed value (#453); the wallet derives from it and this door stores its hex, trimmed and lowercased as validateHexString returns it (533), on insert and on a basket conversion, the value the reference's storage writes from `this.vargs` (`storage/methods/internalizeAction.ts:240,778,804`). Witnesses: `internalize_payment_tests.rs`, `src/wallet/nosend_label_tests.rs`, `padded_sender_is_stored_as_validated_on_insert_and_basket_conversion`
- validateLabel (#365): after the labels bound and ahead of the BRC-177 refusal, every label, trimmed with ECMAScript's whitespace and lowercased (`label.rs`, #379: U+FEFF is stripped and U+0085 kept, as `String.prototype.trim` does and Rust's `str::trim` does not), is 1 to 300 UTF-8 bytes, else `Error::ValidationError("The label parameter must be at least 1 length.")` or `("The label parameter must be no more than 300 length.")`, the reference's texts (ts-stack@edf6e03 `validationHelpers.ts:385-387, 409-417`, mapped at 1054 before `Wallet.ts:1248-1250`). The step 0 order: the outputs bound; per output, remittance exclusivity, the wallet payment's fields, customInstructions, the tags bound; the description; the labels bound; each label; BRC-177. The shared validator lives in `src/wallet/internalize_args.rs`, called here at step 0 and by `Wallet::internalize_action` before BRC-29 derivation checks, including with remote storage (#376, `docs/ARCHITECTURE.md` D13 closed). Witnesses: `internalize_nosend_tests.rs`, `src/wallet/nosend_label_tests.rs`
- The description (#380): after the outputs' step 0 checks and ahead of the labels bound, the description is 5 to 2000 UTF-8 bytes as given, untrimmed, else `Error::ValidationError("The description parameter must be at least 5 length.")` or `("The description parameter must be no more than 2000 length.")`, the reference's validateStringLength (ts-stack@edf6e03 `validationHelpers.ts:1053`, 348-356); bsv-rs's validator reads only the outputs' customInstructions. Witnesses: `internalize_description_tests.rs`, `src/wallet/nosend_label_tests.rs`
- BRC-177 (#357): after the labels bound, ahead of any write, a label starting `p nosend ` (trimmed with ECMAScript's whitespace and lowercased by `label.rs`, as the SDK's validateLabel leaves it at `validationHelpers.ts:1054`, #379; `startsWith`, ts-stack@edf6e03 `brc177NoSendExpiry.ts:5,119`) refuses `Error::ValidationError("The labels parameter must be BRC-177 noSend expiry labels only on outgoing createAction requests")`, the reference's `WERR_INVALID_PARAMETER` on internalizeAction (`Wallet.ts:1248-1250`). The create door's refusal is #312 (Create Action, Features). `p nosendx` and `p nosend` alone are ordinary labels. The match is `label::is_brc177_no_send_label`, the one matcher the create door also calls (#363). Witnesses: `internalize_nosend_tests.rs`, `src/wallet/nosend_label_tests.rs`

### Merge Behavior
| Scenario | Balance Change |
|----------|---------------|
| New wallet payment | +satoshis |
| Existing change output -> wallet payment | 0 (ignored) |
| Existing non-change -> wallet payment | +satoshis |
| Wallet-managed change -> basket insertion | refused (`output <vout> is wallet-managed change ...`), nothing written |
| Output in another basket -> basket insertion | refused (`output <vout> is already assigned to a different basket ...`), no basket created; the same basket: 0 |
| Output in no basket, or in the default basket and not wallet-managed change -> basket insertion | 0, swept into the requested basket |

Basket insertion rules (ts-stack@4d0ea63c8 `storage/methods/internalizeAction.ts:282-307, 360-406`): at step 0 the shared validator refuses `default` as the insertion basket in every spelling validateBasket maps to it (trimmed with ECMAScript's whitespace, lowercased), `Error::ValidationError("The insertionRemittance.basket parameter must be a non-default basket")`, before any read or write. At step 5, before any row is written, `validate_basket_merge` refuses an existing output that is wallet-managed change (`is_managed_change_output`: the reference's `isManagedChangeOutput`, `managedChange.ts:27-34`, without its `providedBy` and `purpose` terms, so a row that is `P2PKH` change with a derivation prefix and suffix is refused whatever those two say, as a wallet payment merge before 0.14.0-beta.1 left them; the reference's recovery sweep of a `custom` row stays admitted) and an existing output in a basket other than the default basket unless the requested basket, looked up without being created (the user, the name as given, not deleted), is that basket. The requested basket's lookup and `get_or_create_basket_id` share `find_basket_id`. A basket insertion moves no balance. Witnesses: `tests/internalize_insertion_tests.rs`, `tests/internalize_insertion_host_tests.rs`.

## Sync Implementation

The `sync.rs` module enables multi-storage synchronization:

### Core Functions
```rust
pub async fn get_sync_chunk_internal(
    storage: &StorageSqlx,
    args: RequestSyncChunkArgs,
) -> Result<SyncChunk>

pub async fn process_sync_chunk_internal(
    storage: &StorageSqlx,
    args: RequestSyncChunkArgs,
    chunk: SyncChunk,
    sync_map: &mut crate::storage::SyncMap,
) -> Result<ProcessSyncChunkResult>
```

### Entity Names
Constants for sync offsets (exported as `entity_names` module):
- `OUTPUT_BASKET`, `PROVEN_TX`, `PROVEN_TX_REQ`, `TX_LABEL`, `OUTPUT_TAG`
- `TRANSACTION`, `OUTPUT`, `TX_LABEL_MAP`, `OUTPUT_TAG_MAP`
- `CERTIFICATE`, `CERTIFICATE_FIELD`, `COMMISSION`

### Key Features
- **get_sync_chunk**: the reference's order whatever order the offsets are listed in (proofs first, requests last, so a request's `notify` ids name transactions already sent), the user's own proofs and requests alone, a transaction's proof link sent as the proof's txid, a block hash that is not 64 hexadecimal characters sent empty, each row with its txid's own bytes by the one read, else none (`unread_bytes.rs`); offset-based resumption, size/item limiting, since filtering (`tests/sync_rows_tests.rs`)
- **process_sync_chunk**: `check_chunk` judges what needs no store (whatever asks a service or a tracker goes there, ahead of the writer), then `apply_chunk` writes the user row and every row on one `write_tx`, with the sync state and the id map: a chunk is stored whole or not at all. INSERT/UPDATE by `updated_at`, compared inside that write, but for a transaction's bytes, which a newer held row without them takes alone; requests last, their `notify` ids mapped. Bytes are stored only under the txid they hash to (`brought_bytes.rs`). The user must exist (`find_or_insert_user` first). Refused: a chunk not bound to its request, a user row of another identity, an output whose basket is not mapped, one source id for two rows (`tests/sync_writer_tests.rs`), an output, a commission, an action, a proof, a basket or a request whose figure is out of its range (`check_amounts`, `tests/stored_amount_tests.rs`)
- **The stored map** (`sync_map.rs`): each chunk starts with the ids the last one stored, so a peer that calls `process_sync_chunk` chunk by chunk finds its parents; a run with no `since` and every offset 0 starts with none. The counts are the offsets a peer asks next, 0 again when the run ends. `process_sync_chunk_mapped`'s own map is added to it

Output sync preserves all 25 `TableOutput` columns, including
`output_description`, `spent_by`, `sequence_number`, `spending_description`,
`purpose`, and `provided_by` (#276). The exporter selects each column explicitly
and decodes nullable metadata without hiding missing columns. Sequence numbers
retain the full `u32` range. Inserts write the whole row. Both the insert and
the newer-row update write `purpose` as given: a missing one is `''` (Go's
zero value; the TS reference refuses the row, #350 holds the pick; the column
is `TEXT NOT NULL`), never `change`, so a synced coin without purpose is never
offered as change (#313).
Newer-row updates
write the reference `mergeExisting` columns (`output_description`, `spent_by`,
`spending_description` among them) and no others: `transaction_id` (the match
key), `satoshis`, `derivation_prefix`, `derivation_suffix` and `sequence_number`
stay as stored (#276, #298); an incoming null clears a written value. Equal or older rows keep the existing
values. `spent_by`, like the parent transaction,
uses the session's transaction ID map, including transactions from earlier
chunks; an unmapped spender becomes null, matching the reference merge.
The witness module is `sync_output_tests.rs`; the complete wire column list and
the pinned reference's merge details are in `docs/STORAGE-WIRE.md`.

## BEEF Verification Implementation

The `../beef_verification.rs` module provides BEEF (Background Evaluation Extended Format) merkle proof verification:

### Core Functions
```rust
pub async fn verify_beef_merkle_proofs(
    beef: &mut Beef,
    chain_tracker: &dyn ChainTracker,
    mode: BeefVerificationMode,
    known_txids: &HashSet<String>,
) -> Result<bool>

pub async fn verify_txid_merkle_proof(
    beef: &Beef,
    txid: &str,
    chain_tracker: &dyn ChainTracker,
) -> Result<bool>
```

### Verification Modes
| Mode | Description |
|------|-------------|
| `Strict` | Verify all merkle roots against chain (default) |
| `TrustKnown` | Skip verification for known txids |
| `Disabled` | Skip all verification |

### Usage
- Called by `internalize_action` to verify incoming transaction proofs
- Called by `create_action` to verify user-provided inputBEEF
- Requires `ChainTracker` to be set via `storage.set_chain_tracker()`
- Returns `Ok(true)` if valid, `Ok(false)` if no proofs to verify, `Err` if invalid

### Live script word (#422)

The live `internalize_action` door passes `get_settings().chain` to
`verify_beef_spends`. Each input of each unique unproven raw transaction,
including parents, runs through `Spend::set_flags(word)`, where the word is
bsv-rs's `ChainParams::word_for_input(Word::Standard, ..)` (bsv-rs #520 at the
beta.5 re-pin; `script::input_script_flags` from beta.4, #440) from the store network's
`ChainParams` (`beef_verification::chain_params`: `main` mainnet, `test`
testnet, `regtest` the SV node's regtest, 10,000 and 15,000): the
transaction-level bits of the spend's era and the coin era's
`UTXO_AFTER_GENESIS` and `UTXO_AFTER_CHRONICLE` bits. The 0x61 hash-type gate
reads `CHRONICLE`; the Chronicle opcodes and the number bound read
`UTXO_AFTER_CHRONICLE`. Proven raw entries supply outputs; txid-only entries
supply proof identity. Neither has its own scripts rejudged, and duplicate
raw entries are not rejudged.

The port keeps its own per-input pass (`live_word.rs`) beside bsv-rs's
streaming verifier: the host `SpendVerifier` (D27), the create pre-check's
judged set (#426) each need
the inputs one at a time, which `StreamVerifier::with_chain_params` does not
expose. The door's preliminary pass is bsv-rs's `verify_stream_structure`
(`structure_pass`: the bytes, the graph, the roots, the proofs), which runs
no script: the SDK's default script mode is a parity mode, never a live
verdict (the keeper's word of 2026-10-30, structure-only, rule 22), so every
input is judged once, by the word pass. The word pass keeps the mining,
outpoint, resource and value checks the structure pass leaves; its P2SH
output check reads Genesis from the network's `ChainParams`, which alone
decide it since beta.4 (bsv-rs #451). It retains only referenced outputs,
shares one sighash cache per transaction, and releases transactions waiting
for parents in wire order.

The `a8-beef-bytes` feature (#556, the A8 cycle of the BEEF path's bytes,
off by default) chooses a second path beside this one, the oracle:
`beef_verification/read_once.rs` reads a BEEF once with bsv-rs's stream
reader and hands the elements by reference to every pass (`read_incoming_once`
and `verify_spends` with the reading at internalize: the subject scan, the structure pass
folded into a structure-only `BeefIndex` as `StreamVerifier` folds it, the
word pass through `live_word::verify_elements`; `judge_read_caller_beef` and
`verify_beef_word` with the reading at create's judge), where the oracle reads the same bytes
four times and bsv-rs's decoder hashes and copies every body each time.
`a8_beef_bytes()` chooses (a test chooses either path on its thread,
`A8_PATH`); the differential (`a8_differential.rs`, `a8_beef_bytes_tests.rs`,
`create_action/tests/beef_read_once.rs`, the fuzz target `a8_beef_bytes`)
refuses any difference in value, error, refusal or stored row. The read-once
path holds the reading until the verdict (about the BEEF's size again); the
oracle keeps only referenced outputs. Counts and bench:
`docs/a8/cycle-1-beef-bytes.md`.

`live_word::input_word(network, tip, proven_height)` is the one place the word
is chosen, and bsv-rs composes it: every spender takes tip+1, the block it
would be mined in; a mined parent's coin its verified BUMP height, an unproven
parent's coin the spend's. With no mining tip, or a tip read that faults, the
spend takes the latest activation the parameters know (bsv-rs's no-tip rule,
the keeper's clause of 2026-10-29, #464; the reference reads no tip at
`verifyUnlockScripts.ts:331`), so `mining_tip` never holds; the mining rules
that need a tip then answer as bsv-rs's verifier does without one: P2SH outputs
refused, a non-final lock time or a coinbase spend held (`the supplied mining
context could not answer Finality`, `... CoinbaseMaturity`). Witnesses:
`no_tip_word.rs` (create's pre-check and the signAction route),
`internalize_verifier_judges_at_the_latest_era_without_a_tip`.

Since the bsv-rs 0.9.0-beta.7 re-pin (bsv-rs #654) a signature check's
scriptCode is the node's bytes (bitcoin-sv v1.2.3 `interpreter.cpp:1470-1484`):
under a post-Chronicle word a check in the unlocking script past a
data-carrying top-level `OP_RETURN` keeps the locking script, so the door
accepts the node-signed spend it refused at beta.6 and refuses the one signed
over the scriptCode without the locking script, which it accepted
(`script_pin_tests/scriptcode_654.rs`: U2 and M2 moved, U3 and P1 did not;
P1's pre-Chronicle case is the transaction-level word's push-only refusal at
both pins).

Of two BUMPs holding one txid at level 0 (two blocks after a reorg, two roots
at one height) the LAST is its proof, as the reference's index answers
(ts-stack@edf6e03 `Beef.ts:576-585`). Since the beta.7 re-pin bsv-rs's
`find_bump`, `from_beef`, `merge_raw_tx` and the merges take it (#732, #757,
#765, the last as any level-0 leaf, flagged), and the toolbox's own two
indexes follow: the one map of a bundle being gathered
(`create_action/gathered.rs`), which the create walk's "a BUMP already proves
this" shortcut asks, and the carried-txid linker
(`beef_graph::link_txids_carried_by_bumps`), one look at each path, each the
last where it was the earliest (`sibling_bump_tests.rs`, `_732` and `_765`).
Every other proof read
(`beef_storage.rs`, `beef_verification.rs`, `lookup_evidence.rs`) is
`find_bump`'s. Since the same pin `merge_transaction` merges a transaction's
merkle path as a BUMP and walks the sources its inputs link (bsv-rs #764,
`Beef.ts:849-901`); the two rebuilds that re-merge an in-memory entry meant
to stand alone (the prune, `beef_graph::prune_beef_to_roots`, and the
caller's txid-only split, `create_action/beef.rs`) add its bytes alone
(`Gathered::add_entry`), so neither puts back an
ancestor (`_764` in `tests/beef_graph.rs` and `tests/beef_ancestry.rs`).

A BUNDLE IS ASSEMBLED IN WORK THAT GROWS WITH THE COUNT OF ITS COINS AND
PROOFS. In a walk or a rebuild nothing is merged into a bundle that grows, no
path is searched for a txid, and no query lists the coins once a coin.
`tests/bundle_work.rs` holds it (four times the count is at most five times the
work, counted in paths looked at, in what stands in a bundle at each merge into
it and each link of it, and, on macOS, in CPU instructions; the statements over
a whole basket and those of what is withheld are counted beside them), and
`tests/bundle_bytes.rs` holds the bytes, the order and the refusals, against
its record and against the merges one at a time, run beside it. Read a failure
of the second as a change of what is sent.

The judge passes `memory_limit: Some(100_000_000)`
(`spend_verifier::DOOR_STACK_MEMORY_BYTES`, #395): the SV mainnet node's stack
memory policy on the node's count, one budget over both stacks with 32 bytes an
element over its bytes, a policy limit; the operator's consensus knob
(`-maxstackmemoryusageconsensus`) judges a mined spend and stays outside the
door (the keeper's reading of 2026-11-01 10:5xZ). It is always named: from
bsv-rs 0.11 `None` is 32,000,000 bytes (#972). The mempool word's policy verdict
at the same figure is tested first, on the stacks alone; the budget also counts
the two scripts' chunk headers (32 bytes a chunk) and what a step holds, a
signature check's scriptCode and preimage among them (about three times the
script's length). A spend past it was not judged: `SpendRefusal::Resource`,
`Stack memory usage has exceeded 100000000 bytes`, which refuses the call at the
receive door, the create pre-check and the signer, writes nothing and ends
nothing (`*_past_the_memory_budget`, one a place; `memory_decline.rs`).
It passes `work_limit: Some(2^31)` units per input
(#487: one unit per opcode reached plus each byte hashed and, since bsv-rs
0.10, each byte written onto either stack; at 0.12.0 the costliest input the
corpus accepts spends 99,901,997, 4.7% of the figure, and a P2PKH input of a
10 MB transaction 10,000,681); at the doors the transaction's inputs share a total
of the same 2^31. Both bounds are bsv-rs's one policy type since the beta.5
re-pin, `spend_verifier::DOOR_WORK_BUDGET =
WorkBudget::new().with_per_input(Some(2^31)).with_per_transaction(Some(2^31))`
(bsv-rs #519, #527), charged by bsv-rs's rule: each input runs under the
per-input bound alone, its `work_spent` is then added to the total, and a
total above the transaction bound is
`NotJudgedCause::TransactionWorkBudgetExceeded { input, limit, total }` at the
crossing input (`exceeded transaction work budget {limit} units after {total}
units of work.`). bsv-rs's stream verifier has no host hook, so the word pass
judges input by input and charges each input, in input order against the
transaction's `u64` total, through bsv-rs's own `WorkBudget::charge` (public
since the beta.6 re-pin, bsv-rs #567); the port's own sum
(`InputJudgements::charge`, the beta.5 copy of the rule) is retired with no
cause or text moved. An input past its own bound is
`NotJudgedCause::WorkBudgetExceeded`; either is refused at a door, and the
signer, which reads `per_input` alone, skips an input past it. Before the
beta.5 re-pin the port summed the total itself, ran the crossing input under
what the total left and answered `WorkBudgetExceeded` with the total as its
budget. The door's structure
pass runs no script and spends no budget (ARCHITECTURE P1); before the
review of #493 it was a default-mode script pass under the per-input bound.

An input bsv-rs cannot judge is `Error::SpendRefused` with
`SpendRefusal::NotJudged { input, cause }` (bsv-rs #452), never a script
verdict: `PreGenesisCoin { height, genesis_height }` (a coin proven before the
network's Genesis), `PreGenesisSpend` (a tip before it), `TipHeightOverflow`,
`SourceHeightOverflow`, `ZeroActivationHeight`, and the work budget's
`WorkBudgetExceeded`; and `Confiscation`, asked of the library's `check_inputs`
ahead of the inputs (`live_word.rs`, `WordPass::confiscations`): an unproven
confiscation transaction, and an unproven spend of a proven one's coin fewer
than 1,000 blocks after it. With no tip that spend is held (`the supplied mining
context could not answer ConfiscationMaturity`); with its own proof either is a
proven payment as any other; the signer leaves both to the node. Witnesses
`script_pin_tests/unjudged_form.rs`, `tests/create_unjudged_parent.rs`,
`tests/internalize_wallet_check_tests.rs`. Since the beta.5 re-pin bsv-rs composes the word and
names the cause (`word_for_input`: a zero Genesis, a zero Chronicle, a
pre-Genesis spend); `input_word` keeps the two conversions ahead of it, the
tip's overflow then the coin height's, and one test after it, the coin's height
against the network's Genesis: bsv-rs has a word for a pre-Genesis coin since
0.12, and `PreGenesisCoin` is this crate's own answer (#1076). At beta.4
bsv-rs's typed composition was crate-private and `input_word` named the cause
from bsv-rs's era table in the same order (`refusal_cause`, retired with
the same causes and texts). `NotJudgedCause` is non-exhaustive: every match carries a
wildcard arm. Before beta.4 these were script refusals (`The mainnet coin
height is before Genesis.`, `The tracker tip height is before the supported
Genesis era.`, `The coin height has no supported script era.`). A network the
policy does not read keeps its script refusal, `The storage network has no
script era policy.`; the network is read as the stored `main`, `test` or
`regtest` alone (a legacy `mainnet`/`testnet` refuses as unknown, and the
proof attempts limit takes the test limit for it; no change for a store that
has run `migrate()` once since #471, #472). Before beta.4 testnet and regtest
read mainnet's heights and gave the coin the spend's era. The
`script_pin_tests` witnesses pin the fork-ID refusal, version-1 `0x61`
acceptance after Chronicle on post- and pre-Chronicle coins, the coin era's
`OP_2MUL` and `OP_SUBSTR` refusals, the era refusal on a regtest tip between
its Genesis and Chronicle, each network's own heights, and the stored network
read before any write. D15 is closed by #422; the create and process routes
are below (#426).

### The routes' script verdicts (#426, the one-door rule #454)

The one-door rule (the keeper's reading of #454, 2026-10-29): every unproven
transaction in a chain has one judging door. Bytes the wallet received are
judged at internalize under the node's word (#422); bytes the wallet made are
judged at their own signing (#450, the reference's `verifyUnlockScripts` on
the transaction being signed, not its ancestry); the node judges each at
broadcast. An input not judged for its coin's era
(`NotJudgedCause::PreGenesisCoin`) or for the work budget
(`WorkBudgetExceeded`) is the one difference between the two kinds of door
(the keeper's reading of #461 as amended at the beta.4 re-pin, CLAUDE.md rule
22): the signer skips it, the node's verdict at broadcast the backstop; a door
that judges bytes it did not make refuses it, not judged, never invalid. The posting routes judge nothing a second time: the set at create
is the caller's `inputBEEF` transactions the store does not hold, and at
process nothing the store holds is judged, the posted roots and their stored
ancestry alike, whatever format the caller asks back. The roots and the
structure of every chain stay the structural passes'. A BEEF the wallet did not
sign needs headers for its proofs (T2): with no header source (no tracker on the
caller or the storage and services built with no `chaintracks_url`, or no
services) the pre-check holds with `no_header_source`'s text
(`beef_verification::proofs_tracker`, #509). The caller's roots are verified
against the same tracker, the caller's, else the storage's, else the services'
header service (`reachable_tracker`, read before the write lock; the
pre-check's `assemble_input_beef` asks each caller root in the
assembly), and only a host with none anywhere holds a caller root with that
text rather than skip it (#511). The services are asked only when the
caller's BEEF carries a caller root (a BUMP whose root computes,
`caller_beef_roots`): a BEEF with none asks nothing, so a services fault
other than not-configured holds, on this check, only a create with a root to
verify, with `header_fault`'s text (#515; the own-transaction tip and the
pre-check's word for an unproven caller transaction still read the services'
header service, #450, #506, #509); the store's own proofs, checked when stored,
are not asked again. The set is stated once, on `judged_set`
(`create_action/beef.rs`). Create calls the one verifier through the
`verify_beef_word` seam (`beef_verification.rs`): the tracker's tip
(`mining_tip`; a missing tip or a tip fault gives the latest era, #464, as at
internalize), the storage's `chain`, then `live_word::verify_judging`,
whose `judge` names the transactions to judge (internalize's `verify` passes
every unproven one). Same era rule, same bsv-rs refusal texts
(`Error::SpendRefused`), same class at the boundary (`InvalidParameter`).
A missing ancestor fetched from a provider while a post-BEEF's ancestry is
rebuilt (`try_network_fallback`) is the network's own bytes under the same rule
(the keeper's reading of #459): asked for by its txid, bytes that hash to it are
the transaction the network already holds and the node has judged; the txid
match, asked of whatever any services object gives, is the identity witness (bytes
that do not hash to it are not written, #977) and the merkle proof, when mined, the
structural pass's; no door.

| Route | Judged before #426 | The reference (ts-stack@edf6e03) | The verdict |
|---|---|---|---|
| create, the caller's `inputBEEF` | structure (`verify_valid(true)`) and roots (`confirm_caller_beef_roots`, `build_input_beef`); no interpreter | `createAction.ts:909` `beef.verify(chainTracker, true)`: `Beef.ts:1020-1034`, `verifyValid` and `isValidRootForHeight`, no `Spend` | judged once: the action stores the caller's unproven transactions in its input BEEF and broadcasts them. The pre-check (no lock held) builds the BEEF without trimming `knownTxids` (its bytes are judged, never returned), then `judge_caller_beef` (`CallerWord`) judges the set: each unproven raw transaction the caller's BEEF brings that the assembly does not prove and the store does not hold (`store_holds`: a row in `transactions`, `proven_tx_reqs` or `proven_txs`, read on the pre-check's reader; a confiscation transaction whose proof was taken back is judged as one not held). An empty set asks no word and no tip. One coin is spent once: of the assembly and the caller's BEEF as one, no unproven transaction spends a coin another one spends, proven or not, in any order and whatever form the coin's maker is carried in, where one of the two is the call's: the caller's BEEF carries its bytes, or a coin of it is in the call's `inputs`, though the store holds it too. Nor does anything the action is built on spend a coin the call names in `inputs`: the action spends it itself. Two that are both the store's own rows are not looked at (a coin of the must-spend list is one), so what a store holds beside a call refuses nothing, and a call that brings no BEEF and names no input is not read for it; which of them is counted and offered is #1090's. Where nothing was assembled the caller's BEEF is asked alone. Proven is an entry whose named BUMP holds its txid as a leaf, the verifier's own test; one that names another transaction's BUMP is an unproven spender (`beef_verification/coin_spends.rs`, the check the receive doors make too, in `check_received_beef`). Witnesses `tests/two_spenders.rs`, `create_action/tests/stored_spenders.rs` (the answers over stored pairs beside the recorded ones of the version ahead of this check), `tests/one_coin_once_tests.rs`. The write-locked step assembles the same caller bytes without the word. The set is independent of the returned format (#454): every option assembles the inputs, `returnTXIDOnly` too (#463: the option drops the door's response BEEF alone), so it judges the same set with the same texts (`create_refuses_a_caller_unproven_parent_without_forkid`, `create_txid_only_refuses_a_caller_unproven_parent_without_forkid`, `create_accepts_a_caller_parent_the_store_holds`) |
| process, the stored post-BEEF (`sendWith`, `verify_stored_post_beef`), a new signed transaction's post and the `sendWith` members its call joins, sent now or queued | structure and roots (`verify_beef_merkle_proofs`, `Strict`) | `processAction.ts:257` `r.beef.verify(chainTracker)`, no `Spend` | not judged: every transaction a post carries is the store's (the posted roots are the wallet's own, their stored ancestry was judged at create or internalize), so no word is asked of them; the structure and roots stay (`process_post_accepts_a_stored_unproven_parent_without_forkid`, `process_new_tx_accepts_a_stored_unproven_parent_without_forkid`, `process_new_tx_accepts_a_joined_members_stored_parent_without_forkid`, their queued twins). A new signed transaction's own inputs are its signing's, the row below |
| the wallet's own signed transaction (the create door's `signAndProcess`, `signAction`'s `process_action_internal`) | `process_action_writes` checks the txid and the requested outputs' scripts; the signer ran no interpreter on what it signed | `signer/methods/createAction.ts:116-121` `verifyUnlockScripts` before `processAction` (:138); `signAction.ts:86-91` after it (:76); `verifyUnlockScripts.ts:316-321,329-331` skips an input whose source is absent and runs the rest under `{ consensus: true, utxoHeight }` | judged at its signing (#450, the section below): each input whose source bytes are at hand, under the two words; a stored action's later `sendWith` post judges it no second time (`process_post_leaves_the_posted_actions_inputs_to_the_node`) |
| proof recording (the monitor's ingest, review, reorg) | proofs only | proofs only | not re-judged |


### The wallet's own signed transaction (#450)

Under the one-door rule the door of the wallet's own transaction is its
signing. The reference judges it there (ts-stack@edf6e03,
`signer/methods/`): `createAction.ts:120` calls
`verifyUnlockScripts(r.txid!, beef, wallet.scriptVerifier)` before
`processAction` at :138, and `signAction.ts:90` calls it after
`processAction` at :76. `verifyUnlockScripts.ts:316-321` skips an input
whose source transaction is absent; :329-331 judges the rest with
`{ consensus: true, utxoHeight }`, the source's merkle path height when it
has one. `wallet.scriptVerifier` is an optional host verifier
(`Wallet.ts:308, 366, 422`). The port's `SpendVerifier` trait has synchronous
`verify_spend`, `should_verify_spend` (default true), `is_ready` (default true)
and `verify_spends_batch` (default per-input calls), where the reference's
verification methods return promises. `StorageSqlxOptions.script_verifier`
feeds every storage script judgement: the live internalize door, the create
caller-inputBEEF pre-check, and `verify_own` at createAction signing and the
signAction route in `process_action_internal`.
The storage options are shared by every cloned handle. `SpendRequest` carries
`txid`, `body`, `vin`, `satoshis` and `script`; `SpendVerificationContext` carries
`word` from `input_word` (bsv-rs's composition) and `proven_height`. A selected input's host verdict is
authoritative; false refuses with `host script verifier refused the spend`.
Selected inputs go through one batch call per verification; an error or wrong
verdict count refuses the batch. Unselected inputs and `None` keep the existing
interpreter. `WalletOptions.script_verifier` has no in-process reader because
the port's signer check runs in storage, where the reference's runs in the
wallet. `Wallet` accepts an existing generic provider with no verifier
configuration hook; the host configures the storage option explicitly.

The port judges at the same two places through the one verifier,
`beef_verification::verify_own` (`beef_verification/own_word.rs`). It reads
the signed transaction with bsv-rs's streaming reader and judges each
input with `live_word::judge_input`, the per-input judge internalize's word
pass uses, under `input_word` (bsv-rs's `word_for_input`): the spend at
tip+1 (the latest activation with no tip, #464), the coin's UTXO bits from
its proof height, the spend's era for a coin without one.
The sources (`create_action/own_word.rs`, `judge_own_tx`) are untrimmed:
the action's input BEEF as assembled, before `knownTxids` trims the
caller's copy (the store keeps it whole, as the reference keeps
`storageBeef`, `storage/methods/createAction.ts:725`, and trims the
response alone, `trimInputBeef` at :1725; under every option, the door
storing it under `returnTXIDOnly` too and returning none, #463; the
reference stores the caller's BEEF there without the store's retrieval,
`createAction.ts:1938`, and filters no gap coin, ARCHITECTURE D19); then
the store's bytes (`get_tx_with_proof`). So no response
option (`knownTxids`, `returnTXIDOnly`, `noSend`, `noSendChange`,
`acceptDelayedBroadcast`) shrinks the judged set
(`create_judges_supplied_sources_under_every_response_option`,
`sign_action_judges_a_supplied_source_named_known`). A source is read
for its one output, so a mined coinbase without its BUMP still supplies the
coin. An input with neither is skipped, as the reference skips it, and so
is an input whose coin was made before Genesis (the match is on
`NotJudgedCause::PreGenesisCoin`, which `input_word` answers by the height): under the
keeper's reading of #461 (2026-10-29, amended at the beta.4 re-pin) the
signer skips it and the node's verdict at broadcast is the backstop, as the
reference skips what it cannot verify, while the doors refuse it (a skip
there could hold a phantom coin)
(`a_coin_mined_before_genesis_is_left_to_the_node`). Any other not-judged
cause at the signer (a tip before Genesis, an overflow) is refused as at a
door; before beta.4 the signer skipped those too.
Only scripts are judged: no mining, finality or value rule, as the
reference runs none there. A refusal is `Error::SpendRefused`, its offset
within the signed transaction, bsv-rs's text, class `InvalidParameter`.

| Place | The port | Order |
|---|---|---|
| create (`signAndProcess`) | the tip is read before the lock (`own_word_tip`: the caller's tracker, else the storage's, else the services' header service; services with no header service, `Services` built with no `chaintracks_url`, take the latest era as a tracker with no tip does, #506; no services object at all, no word; any other `get_chain_tracker` error holds); after the door's signer and before `process_action_writes`, inside the write transaction (local CPU and reads on its connection, nothing awaited on a provider) | the reference's: before processAction and the post; a refusal rolls the step back, nothing written, nothing posted (`create_refuses_its_own_fork_id_less_input_before_the_post`) |
| `signAction` (`process_action_internal`, `is_new_tx`) | before the writer: the tip, the action's stored input BEEF (untrimmed; an `unsigned` or `unprocessed` action this call finds; otherwise processAction's own refusal answers), the store | the reference's is after processAction, so after its post; the port's processAction writes in one transaction and the wallet posts after it, so the refusal precedes both: nothing written, nothing posted, the action still `unsigned` and its inputs reserved, and the wallet answers it without aborting, the caller free to sign again (`process_new_tx_refuses_its_own_input_without_forkid`, `sign_action_refuses_its_own_fork_id_less_input`; `docs/ARCHITECTURE.md` D18) |

The word is the node's mempool word (`ScriptFlags::standard`, the #422
rule), where the reference's is the consensus word: a transaction the
standard word refuses and consensus admits (an unclean stack, a
non-minimal push) is refused at signing, where the broadcaster's policy
refused it before. A tracker
with no mining tip, or a tip read that faults, gives the spend the latest
era, as at the doors (#464,
`process_new_tx_judges_its_own_input_at_the_latest_era_without_a_tip`),
and so do services with no header service (#506, `Header::Off` in
`create_refuses_its_own_fork_id_less_input_before_the_post`,
`create_accepts_its_own_input_valid_under_the_word`,
`sign_action_refuses_its_own_fork_id_less_input`).
Witnesses: `own_word_tests.rs` beside each place, the seam's in
`beef_verification/own_word_tests.rs`.

Two witnesses in `script_pin_tests/reader_witnesses.rs` (#396) pin bsv-rs
0.9.0-beta.2's reader changes at the full door (`internalize_action_internal`,
mainnet, the parent proven at Chronicle's height): a BEEF with a child ahead
of its parent is accepted through the stream and the live word with the
output rows of its in-order twin (bsv-rs #240; beta.1 refused it `InputNamesNoElement`), and
a spend holding 33,100,000 bytes on its stack (33,110,592 on the node's count)
is accepted under the door's stack memory figure
(`internalize_accepts_a_33_mb_stack_under_the_node_policy_figure`; bsv-rs #331
undid beta.1's 32,000,000-byte decline). Beside them (#395, #539),
`internalize_judges_the_stack_at_the_node_policy_figure` holds the line at the
door: 999 elements of 100,000 bytes (99,931,968) accepted, 1,000 (100,032,000)
refused with `Stack size limit exceeded: 100032000 bytes, the stack memory
policy is 100000000 bytes.`; `the_door_memory_figure_declines_the_stack_past_it`
lifts bsv-rs's policy verdict at the `Spend` the door builds and shows the
figure declining the 1,000-element stack at 100,095,968 bytes, the elements
and the headers of the scripts' 1,999 chunks.

## Create Action Implementation

The private `create_action/` module provides full transaction creation functionality:

### Core Function
```rust
pub async fn create_action_internal(
    storage: &StorageSqlx,
    chain_tracker: Option<&dyn ChainTracker>,
    user_id: i64,
    args: CreateActionArgs,
) -> Result<StorageCreateActionResult>
```

`create_action_internal` is the door with no sign step and no offer. The door itself:

```rust
pub async fn create_action_at_door_internal(
    storage: &StorageSqlx,
    chain_tracker: Option<&dyn ChainTracker>,
    user_id: i64,
    args: CreateActionArgs,
    door: CreateActionDoor<'_>,          // { offer, must_spend, sign_and_process }
) -> std::result::Result<CreateActionDone, DoorRefusal>
```

With `sign_and_process` the template is signed and processed inside the create step's `BEGIN IMMEDIATE`, committed once (bsv-wallet-cli #44); the caller broadcasts after.

### Constants
| Constant | Value | Description |
|----------|-------|-------------|
| `MAX_SATOSHIS` | 2,100,000,000,000,000 | Total BTC supply in satoshis |
| `MAX_POSSIBLE_SATOSHIS` | 2,099,999,999,999,999 | Sentinel for "use max" |
| `DEFAULT_FEE_RATE_SAT_PER_KB` | 101 | Default fee rate |
| `P2PKH_LOCKING_SCRIPT_LENGTH` | 25 | Standard P2PKH output size |
| `P2PKH_UNLOCKING_SCRIPT_LENGTH` | 107 | Standard P2PKH input size |
| `MIN_DESCRIPTION_LENGTH` | 5 | Minimum output-description bytes |
| `MAX_DESCRIPTION_LENGTH` | 2000 | The output-description refusal text's figure (the description bound itself is `validate_description`'s 5 and 2000, #383) |

### Features
- Double-spend review (#389): the locked input check still decides which
  competing txid is returned. Before taking the writer, `review_beef` reads
  that input's spender and prepares its BEEF from the sources of the
  reference's `getProvenOrRawTx` (ts-stack@edf6e03 `StorageKnex.ts:189-210`),
  as `get_proven_or_raw_tx` reads them: `proven_txs` raw bytes and merkle path,
  else a `proven_tx_reqs` row in `RAW_TX_REQ_STATUSES` with its `input_beef`,
  walking stored ancestry; `transactions.raw_tx` is not read (#351). It awaits
  no provider or tracker and writes nothing. If the locked check finds a
  different competitor, the action rolls back and repeats the pre-check;
  another change answers `StoreBusy { MovedUnderUs }`.
  `ReviewActionResult.competing_beef` is always there. It carries the
  competitor's bytes with their ancestry where they have left the wallet
  (`has_left`, asked of every transaction the bundle carries whole): written
  as leaving (`post_record.rs`), or a node's word or a proof whose root this
  store checked on record (`held_receipts::was_taken`; a proof's mark in the
  bundle counts for nothing); no status is read for it, and no record is a no.
  Else it is a BEEF of the txid alone, as it is where the stores lack the
  competitor or an ancestor. This crate differs from the reference here. The second case also
  differs from `getCompetingBeefForReview` (`createAction.ts:528-539`): with
  options `{}`, `resolveBeefForTransaction` (`getBeefForTransaction.ts:436-476`)
  asks services through `getProvenOrRawTxFromServices` (:465) when storage
  misses, and answers txid-only (INVALID_PARAMETER) only after services also
  miss. Create asks no provider, so the port answers txid-only where the
  reference would have asked services. A stored competitor with a missing
  ancestor agrees: `getValidBeefForKnownTxid` throws INVALID_PARAMETER and the
  reference falls back to txid-only too. The result's own zero txid stays
  under D14 / ts-stack #1436. Door witnesses: `create_action/tests/review.rs`,
  `tests/kept_payment_review_tests.rs`.
- Validation (`src/wallet/create_args.rs` since #416, compiled under every feature set; `Wallet::create_action` runs the same function before any storage call, as `Wallet.ts:1154` does, and the door runs it again here; the constants `MAX_SATOSHIS`, `MAX_POSSIBLE_SATOSHIS`, `MIN_DESCRIPTION_LENGTH` and `MAX_DESCRIPTION_LENGTH` live there) in ts-stack@edf6e03 validateCreateActionArgs order (749-808): description, inputs, outputs (each output's tags last), labels, options (knownTxids, noSendChange and its duplicates, sendWith); before #309 it ran labels, outputs, inputs, so a request with several bad arguments now answers the inputs' texts ahead of the outputs' and the labels'. After the options it checks every supplied `inputBEEF`'s envelope (`refuse_invalid_beef_bytes`, `Invalid BEEF at byte {offset}: {kind:?}`, an empty one included) ahead of the duplicate input outpoints; `build_input_beef` has no envelope call of its own since #451, as every door path runs the validator on the same args ahead of it (witnesses `test_create_action_refuses_invalid_user_beef_at_its_version` and `test_create_action_refuses_a_transaction_with_no_input_at_its_offset`, `create_action/tests/beef_options.rs`)
- The description (#383) uses `validate_description` from `src/wallet/internalize_args.rs`,
  shared with the internalize door: 5 to 2000 untrimmed UTF-8 bytes, as
  `validateStringLength(args.description, 'description', 5, 2000)` at
  ts-stack@edf6e03 `validationHelpers.ts:755, 348-356`. A shorter value answers
  `The description parameter must be at least 5 length.`; a longer one answers
  `The description parameter must be no more than 2000 length.`. At
  `WalletInterface` these are `WalletRefusal { class: InvalidParameter, message }`,
  with `Validation error: ` before the text. The check precedes inputs and every
  write. Witnesses: `create_action/tests/validation_description.rs` (exact
  messages, both byte boundaries, multibyte strings, whitespace retained in
  storage, and an invalid output beside a short description).
- The labels (#386) use `validate_label` from `src/wallet/internalize_args.rs`,
  shared with the internalize door: each normalized label must contain 1 to 300
  UTF-8 bytes after ECMAScript trim and lowercase (`label.rs`, #379), as
  `validateLabel` does at ts-stack@edf6e03 `validationHelpers.ts:385-387, 409-417`.
  It runs after the labels array bound at 762 and before options, the BRC-177
  grammar and the capability refusal. Empty normalized labels answer
  `The label parameter must be at least 1 length.`; oversized ones answer
  `The label parameter must be no more than 300 length.`. At `WalletInterface`
  both carry class `InvalidParameter` and the `Validation error: ` prefix.
  Both action doors store the normalized value; `listActions` uses normalized
  filters against those stored values (#392). Witnesses:
  `create_action/tests/validation_labels.rs` (exact refusals, byte boundaries,
  normalization, stored and listed form, and BRC-177 precedence).
- BRC-177 (#312): after every other check, a label starting `p nosend ` (trimmed with ECMAScript's whitespace and lowercased by `label.rs`, as the SDK's validateLabel leaves it, #379: `\u{FEFF}p nosend batch` meets the grammar and `\u{0085}p nosend ...` is an ordinary label; `startsWith`, ts-stack@edf6e03 `brc177NoSendExpiry.ts:5,119`) refuses `Error::InvalidOperation("Active storage does not support BRC-177 noSend expiry")`, the reference's text on a store without the capability (`createNoSendExpiryAction.ts:201-203`; the reference routes the label there at `Wallet.ts:1162-1165`). The port has no capability, so every such label is refused, ahead of any write; the label grammar's checks run ahead of it, as `parseBrc177NoSendExpiryLabels` does at `Wallet.ts:1163` (`brc177NoSendExpiry.ts:81-116`, in its order), each refusing `Error::ValidationError("The labels parameter must be <mustBe>")` with the reference's `WERR_INVALID_PARAMETER` text (`WERR_errors.ts:105`, no full stop): exactly one expiry label and one module label, one space between mode and value, the mode `seconds`/`timestamp`/`blockheight`, a canonical unsigned value within 2^53 - 1, `seconds` above zero (#359). A label the grammar accepts meets the capability text. `p nosendx` and `p nosend` alone are ordinary labels. The match is `label::is_brc177_no_send_label` (`src/wallet/label.rs`), the one matcher the internalize door also calls (#363); the grammar stays in `create_args.rs`. Witnesses: `create_action/tests/validation_nosend.rs`, `create_action/tests/validation_nosend_grammar.rs`, `src/wallet/nosend_label_tests.rs`; the sync divergences are ARCHITECTURE D7. Since #416 a `Wallet` over `StorageClient` (`remote`) refuses the label itself, before any storage call, as the reference parses in `Wallet` ahead of storage; the door keeps the same checks for direct storage callers (`create_nosend_labels_refused_before_remote_storage`).
- Fee calculation with accurate transaction size estimation
- Change generation with automatic UTXO management
- Full input/output database state management
- Labels and tags for transaction/output organization

### Stored labels (#392)

The create and internalize label writers use `normalize_label` before lookup
and insertion, so equivalent spellings share a label row and a transaction map.
This follows ts-stack@edf6e03 `validationHelpers.ts:762,1054`,
`createAction.ts:741-745`, `internalizeAction.ts:742-744` and
`StorageReaderWriter.ts:267-281`. `listActions` validates and normalizes each
filter as `validationHelpers.ts:1691` does, then compares it to the stored string
as `listActionsKnex.ts:127-140` does. Existing rows retain their spelling and
match only if equal to the normalized filter; an unfiltered listing returns them
unchanged. The wire fixtures carry `  LaBeL ` to pin the client request spelling.
The SQL behavior is covered by `create_stored_labels_are_normalized_and_reused`,
`internalize_label_tests.rs` and the storage fixture replays. The two label-error
vectors use the reference's current texts and are executed by `test_vectors`.

### Array bounds (#309)

`validate_array_bound` (`src/wallet/internalize_args.rs`, re-exported by `internalize_action.rs` and shared by the storage doors)
is validateArray's bound (ts-stack@edf6e03 validationHelpers.ts:105-114):
past it the door refuses `Error::ValidationError` with
`The <name> parameter must be an array of at most <maximum> items`
(WERR_INVALID_PARAMETER.ts:14). The maximum is 100000
(`MAXIMUM_WALLET_COLLECTION_ITEMS`, 67) except sendWith's 1000
(`MAXIMUM_SEND_WITH_TRANSACTIONS`, 69). Each bound runs where the reference
calls validateArray, ahead of the array's items: an over-long array of valid
items is refused by the bound, a bad item under it by the item's text.

| Door | Array (reference line) | Place in the port |
|------|------------------------|-------------------|
| create (`src/wallet/create_args.rs`, at both doors, #416) | `inputs` (758), `outputs` (759), an output's `tags` (639), `labels` (762), `knownTxids` (662), `noSendChange` (667), `sendWith` (137, 1000) | after description, in that order |
| sign (`Wallet::sign_action`, `create_args::validate_sign_action_send_with`, #324) | `sendWith` (823, its bound at 137, 1000) | after the reference, ahead of the session lookup; then its duplicates (140) |
| internalize (`internalize_action.rs`) | `outputs` (1052), an insertion's `tags` (948), `labels` (1054) | step 0; tags after the same output's remittance exclusivity and `customInstructions` and every earlier output's |
| listCertificates (`storage_sqlx/certificates.rs`) | `certifiers` (1195), `types` (1198) | after the auth check, ahead of any query |
| listOutputs (`storage_sqlx/list_outputs.rs`) | `tags` (1637) | after the auth check, ahead of the basket lookup |
| listActions (`storage_sqlx/transactions.rs`) | `labels` (1691) | after the auth check, ahead of the label lookup |

`Wallet::list_*` delegates to the finders unchanged, so a default call
through `WalletInterface` and one through the storage trait meet the same
bound. Under the bound the finders bind one SQL placeholder per item: past
SQLite's 32766 they answer `too many SQL variables` (a finding of #309).

The 999 rule (#324): with `sendWith` at 1000 the create validator refuses
when the new transaction joins the broadcast set (validationHelpers.ts:792-800,
inputs or outputs present; after the duplicate input outpoints) and the sign
door always (871-876), each `The sendWith parameter must be at most 999
transaction IDs when the <new|signed> transaction joins the broadcast set`.

### BEEF Building (1:1 Parity with Go/TypeScript)
- User inputBEEF merging, recursive ancestor lookup until proven transactions
- knownTxids trimming to txid-only format, returnTXIDOnly support (the response's BEEF alone: the input BEEF is assembled and stored under every option, #463)

## Database Schema

The module creates 16 tables via `migrations/001_initial.sql`:

| Category | Tables |
|----------|--------|
| Core | `settings`, `users`, `transactions`, `outputs`, `output_baskets` |
| Proofs | `proven_txs`, `proven_tx_reqs` |
| Certificates | `certificates`, `certificate_fields` |
| Labels/Tags | `tx_labels`, `tx_labels_map`, `output_tags`, `output_tags_map` |
| Other | `commissions`, `sync_states`, `monitor_events` |

Migrations 002 to 005 and 010 add eleven more (see the files above).

## Usage

```rust
use bsv_wallet_toolbox::storage::sqlx::StorageSqlx;
use bsv_wallet_toolbox::services::{Services, Chain};

// Setup
let storage = StorageSqlx::open("wallet.db").await?;  // or in_memory()
storage.migrate("my-wallet", &storage_identity_key).await?;
storage.make_available().await?;

// Set services for blockchain operations (required for MonitorStorage methods)
let services = Arc::new(Services::new(Chain::Main)?);
storage.set_services(services);

let identity_key = "03abc..."; // 66-char hex public key
let (user, is_new) = storage.find_or_insert_user(&identity_key).await?;
let auth = AuthId::with_user_id(&identity_key, user.user_id);

// Transaction operations
let result = storage.create_action(&auth, CreateActionArgs { ... }).await?;
storage.abort_action(&auth, AbortActionArgs { reference: "ref".to_string() }).await?;
storage.internalize_action(&auth, InternalizeActionArgs { tx: beef_bytes, ... }).await?;

// TrxToken scopes
let token = storage.begin_transaction().await?;
// ... perform operations within scope ...
storage.commit_transaction(token).await?;  // or rollback_transaction(token)

// Query operations
let actions = storage.list_actions(&auth, ListActionsArgs { ... }).await?;
let outputs = storage.list_outputs(&auth, ListOutputsArgs { basket: "default".to_string(), ... }).await?;
let certs = storage.find_certificates(&auth, FindCertificatesArgs { ... }).await?;

// Commission tracking
let commission_id = storage.insert_commission(user.user_id, tx_id, 500, &script, "offset").await?;
let unredeemed = storage.get_unredeemed_commissions(user.user_id).await?;
storage.redeem_commission(commission_id).await?;

// Monitor events
storage.log_monitor_event("sync_started", Some(r#"{"block": 800000}"#)).await?;
let events = storage.get_monitor_events(100, Some("sync_started")).await?;
storage.cleanup_monitor_events(Duration::from_secs(86400)).await?;

// Multi-instance task locking
let acquired = storage.try_acquire_task_lock("check_proofs", "instance-1", ttl).await?;
if acquired {
    // ... run task ...
    storage.release_task_lock("check_proofs", "instance-1").await?;
}
```

## Feature Flags

Feature `sqlite` (default) enables SQLite support. MySQL is planned but not yet implemented.

## Implementation Notes

### Lock Utilities
All `std::sync::RwLock` access goes through `lock_utils::{lock_read, lock_write}` helpers (from `src/lock_utils.rs`), which convert poisoned lock errors into `crate::Error` instead of panicking.

### Owned Settings
`get_settings`, `storage_identity_key` and `storage_name` return owned copies (`TableSettings`, `String`) taken under their `RwLock`s; there is no `unsafe` in the crate. Every handle of a store shares these caches, so a reference lent out of a lock could be freed by another handle's `make_available` (review 4 G7 of bsv-wallet-cli #44). Before `make_available()`, `get_settings()` returns `TableSettings::default()`.

### TrxToken Scope Tracking
The `active_transactions` field tracks in-flight transaction scopes using opaque `u64` token IDs generated by `AtomicU64`. `begin_transaction()` registers a token, `commit_transaction()` and `rollback_transaction()` remove it. This enables grouping multiple storage operations into logical units.

### Multi-Instance Task Locking
The `task_locks` field provides in-memory task locking for multi-instance monitor support. `try_acquire_task_lock()` checks if a task is already locked by another instance (with TTL = 2x task interval). `release_task_lock()` removes the lock. This prevents duplicate task execution across monitor instances.

### Soft Deletes
Certificates and baskets use `is_deleted` flag for soft deletes rather than actual row removal. This preserves history for sync operations.

### Dynamic Query Building
The `find_*` and `list_*` methods build SQL dynamically based on provided filter arguments. Parameters are bound safely to prevent SQL injection.

`find_outputs_internal` (called by the authenticated `find_outputs`) and
`find_output_row_by_outpoint` (called by `find_output_by_outpoint` and the
create-action stored-input path), together with internalization's
`load_existing_outputs`, select every `TableOutput` column by name. Every
reader using the shared `output_from_row` decoder must select this full row,
including `provided_by`, `purpose`,
`output_description`, `spent_by`, `sequence_number`, and
`spending_description`. The decoder is strict: every column uses
`try_get(...)?`, so a missing or invalid column returns an error instead of
a default. SQL NULL remains `None` for nullable fields. `sequence_number` is read
only through `sequence_number_from_row` (`storage_sqlx/outputs.rs`), shared by
`output_from_row`, the sync export and the allocator: the INTEGER column
decodes as i64 and converts to the full u32 the writers store; a negative
i32 an earlier writer left keeps its bits (-1 is 0xFFFFFFFF), anything outside both ranges is a `ColumnDecode` error (#301,
witnesses in `sequence_number_tests.rs`). A received output reads
back as `providedBy: "storage"`, `purpose: "receive"` when those are stored.
The default finder includes the locking script; `no_script: true` suppresses
only the returned script and retains the origin and spending metadata.
The allocation reader also names every column in its full-output SELECT.

`list_actions` with `includeInputs` does not read `sequence_number` (#307):
as `enrichActionInputs` (ts-stack@edf6e03 `listActionsKnex.ts:66-95`), it
reads the action's raw transaction once when the action has inputs, whatever
`includeInputUnlockingScripts` says, through `get_proven_or_raw_tx`, as the
reference's `getRawTxOfKnownValidTransaction` (`StorageKnex.ts:507-508`)
through `getProvenOrRawTx` (189-211): the `proven_txs` row, else a
`proven_tx_reqs` row `unsent`, `unmined`, `unconfirmed`, `sending`, `nosend`
or `completed` (`RAW_TX_REQ_STATUSES`); such a row says the transaction is held and
its bytes are the copy that hashes to the txid, whichever row holds it
(#977); `transactions.raw_tx` alone is no such row, so
an `invalid` or `doubleSpend` request serves 0 though the row keeps its copy
(#351). It parses the bytes with bsv-rs (a raw transaction that does not
parse is the call's error, `SdkError(ReaderUnderflow { .. })` for short
bytes, as `fromBinary` throws), matches each
input by source txid and vout and serves its `sequence`, 0 when there is no
raw transaction or no such input (`input?.sequence || 0`, :89), and its
unlocking script under `includeInputUnlockingScripts` (:93). The inputs come
by `output_id`, the unpaged finder's order (:73, no ORDER BY). Witnesses in
`storage_sqlx/list_action_inputs_tests.rs`.

`list_outputs` uses a separate `WalletOutput` projection whose existing wire
fields do not include `providedBy` or `purpose`. The sync export has its own
query and already selects those two origin columns.

### Settings Caching
Settings are loaded via `make_available()` and cached in an `RwLock`. The `get_settings()` method returns an owned copy of cached data.

When `migrate()` creates the settings row, `chain` comes from `options.chain.as_str()`: `main`, `test` or `regtest` (#435, #439, #440). The default constructors create a mainnet store with the word `main`. Local reads map legacy `mainnet` to `main` and `testnet` to `test`, including `make_available()` and its cached `get_settings()` result; reading alone leaves the database row untouched. The next `migrate()` writes that mapped word back, keeps the existing network even if the constructor chose another, and rewrites the other columns: the name, identity key, `max_output_script` (back to its default) and `updated_at`. A store synced across implementations thus carries the reference's `main` or `test` bytes (ts-stack edf6e03, `KnexMigrations.ts`); `regtest` is the port's extension. The era policy still handles Regtest like Test pending the per-network activation heights at the bsv-rs #440 re-pin. Since #472 both readers (`input_eras` and `proof_attempts_limit`) read the three stored words alone; a legacy word, which the read-map keeps from reaching them, takes the unknown-word path. `proof_attempts_limit` gives `main` 144 and `test` 100, the reference's `unprovenAttemptsLimitMain` and `unprovenAttemptsLimitTest` (ts-stack edf6e03, `monitor/Monitor.ts:125-126`, chosen main against other at `monitor/tasks/TaskCheckForProofs.ts:138-140`), and `regtest` the test limit as the port's extension (#481).

### MonitorStorage Integration
All MonitorStorage methods are fully implemented:
- `synchronize_transaction_statuses` - queries chain via services, updates proof records
- `send_waiting_transactions` - broadcasts via `services.post_beef()`; a refusal or a double-spend word is a hint (bsv-stack-lean #66)
- `abort_abandoned` - queries and aborts stale unsigned/unprocessed transactions
- `un_fail` - checks chain via services, restores or invalidates failed transactions
- `try_acquire_task_lock` / `release_task_lock` - multi-instance coordination
- `update_proven_tx_req_status` - direct status updates

The `review_status` and `purge_data` methods on `WalletStorageWriter` are also fully implemented:
- `review_status` - syncs completed proven_tx_req status to associated transactions
- `purge_data` - deletes old ended proven_tx_reqs, as the monitor's does, cleans raw data from completed ones

### Services Dependency
Operations requiring blockchain access (BEEF verification, broadcasting, header lookups, MonitorStorage methods) require `WalletServices` to be set via `set_services()`. Calling `get_services()` before setting returns an error.

## Tests

The create-action tests are grouped by concern under `create_action/tests/`.

| Module | Tests | Key Coverage |
|--------|-------|--------------|
| `create_action/` | 131 | Validation, fee calculation, BEEF building, allocation, and door scenarios |
| `process_action.rs` | 35 | txid computation, VarInt parsing, script offsets, Go test parity |
| `storage_sqlx/` | 73 | CRUD, list methods, certificate filters, monitor ops, TrxToken, task locks |
| `beef_verification.rs` | 25 | Merkle proof verification, verification modes, edge cases |
| `abort_action.rs` | 19 | Status validation, UTXO release, lookup by txid |
| `internalize_action.rs` | 11 | Wallet payment, basket insertion, merge scenarios |
| `sync.rs` | 9 | Chunk retrieval, upsert logic, ID translation, roundtrip |

Run with:
```bash
cargo test --features sqlite storage::sqlx
```

## Related

- `../traits.rs` - Trait definitions (`WalletStorageReader`, `WalletStorageWriter`, `MonitorStorage`)
- `../entities/` - Table entity structs (`TableUser`, `TableOutput`, `TransactionStatus`)
- `../client/` - Remote storage client (alternative implementation)
