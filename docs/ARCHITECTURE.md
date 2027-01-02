# Architecture: the storage machine, the ladders, the proof path, the monitor

One dataflow for the crate, read from the code at beta `901d72c` (2026-10-25).
The charters cited below are the stack's at `bsv-stack-lean` commit `36d2d6b`
(`origin/main`, 2026-10-25), read with `git show 36d2d6b:docs/charters/<file>`:
`wallet.md`, `storage.md`, `broadcaster.md`, `tracker.md`. A citation
`wallet.md section 2` is that file's section at that commit.

Each machine's section ends with an invariants table: `invariant | charter |
test`. The test column names a test in this repository. A lib test is proved
with `cargo test --lib <name> -- --list`; an integration test, written
`` `name` (`--test file`) ``, with `cargo test --test <file> <name> -- --list`;
each shows one test whose path ends in the name (a lib test is listed with its
module path). `tools/arch-doc-tests.sh`, run by hand, checks that for every
row; no CI job runs it. A row whose test column reads `(no test)` is listed again at the end: those rows and
the divergences are the findings of the lane that wrote this (#64).

Monitor tasks are counted from `src/monitor/tasks/`: fifteen task files (the
issue said thirteen and the root `CLAUDE.md` twelve until #64 corrected it; the
directory is the truth).

## 0. The dataflow

```
               application (BRC-100)                           couriers and hints
  createAction   signAction   internalizeAction   abortAction   Arcade SSE, webhooks
       |             |              |                 |                 |
       v             v              v                 v                 |
 +---------------------------------------------------------------+      |
 |  Wallet<S, V>   src/wallet/wallet.rs                           |      |
 |  spend_lock, permissions, the local signer (DoorSigner)        |      |
 +------+-------------+--------------+----------------+-----------+      |
        |             |              |                |                  |
   the doors: one BEGIN IMMEDIATE each; nothing but the store awaited    |
   while it is held; the broadcast comes after the commit                |
        |             |              |                |                  |
 +------v-------------v--------------v----------------v-----------+      |
 |  StorageSqlx   src/storage/sqlx/                               |      |
 |   pool()    readers, PRAGMA query_only            (every read) |      |
 |   writer()  one connection; write_tx() BEGIN IMMEDIATE (writes)|      |
 |   tables: transactions, outputs, proven_tx_reqs, proven_txs,   |      |
 |     proof_root_checks, broadcast_seen, locked_input_checks,    |      |
 |     monitor_state                                              |      |
 |   the proof funnel: ingest_merkle_proof                        |<-----+
 |     (root checked against the tracker, then the gate, then    |
 |      one transaction)                                          |
 +------+---------------------------------------------+-----------+
        | post_beef, after the commit         reads   ^  writes through
        v                                             |  MonitorStorage
 +-------------------------------+   +----------------+------------------------+
 |  Services   src/services/     |   |  Monitor<S, V>   src/monitor/           |
 |  the read ladders over the    |<--|  fifteen tasks on a clock, one task     |
 |   explorers: WhatsOnChain,    |   |   lock each (TTL twice the interval)    |
 |   BananaBlocks, Bitails       |   |  new_header       -> the proof gate     |
 |  RateGate, one per host       |   |  check_for_proofs -> the funnel         |
 |  the header service:          |   |  reorg, review_proven_txs -> demote     |
 |   chaintracks, then BHS,      |   |  send_waiting     -> post_beef (hints)  |
 |   never a courier             |   |  fail_abandoned   -> abort_action       |
 |  the broadcasters: Arcade     |   +-----------------------------------------+
 |   (the default), Bitails, WoC |
 |   (deprecated classic knob:   |
 |   TAAL, GorillaPool ARC ahead)|
 +---------------+---------------+
                 ^
                 | headers: the one source of a chain word (fail closed)
        the header service (chaintracks; BHS as its fallback)
```

The words: a transaction's word comes only from a merkle path whose root our
header at its height carries (`tracker.md section 2`); every broadcaster word
and every explorer answer is a hint (`broadcaster.md section 1 B1`,
`wallet.md section 2`); the wallet writes one word of its own about a coin, the
lock (`wallet.md section 1`). The sections below follow a transaction through
the code: the doors, the store's writer, the ladders the monitor asks, the
proof funnel, the monitor's tasks, and the status words.

## 1. The doors

The wallet layer (`src/wallet/wallet.rs`) takes the spend lock for building and
permission checks; the stored post door takes no wallet lock. Each write uses
`write_tx()` on the writer (`BEGIN IMMEDIATE`); nothing but the store is awaited
while it is held, and a refusal rolls it back. A broadcast comes after the
commit. The files are `src/storage/sqlx/create_action/mod.rs`,
`process_action.rs`, `internalize_action.rs`, `abort_action.rs`.

| door | before the lock (reader, nothing held) | inside the one transaction | after the commit |
|---|---|---|---|
| `createAction` (`create_action_at_door_internal`) | arguments validated in the reference's order (description, inputs, outputs, labels, options), each array's bound ahead of its items (#309); the caller's `inputBEEF` roots read against the tracker (`RecordingTracker`); the change coins picked as a dry run (`ChangePick::DryRun`) from wallet-managed change (`change = 1`, `P2PKH`, `provided_by = 'storage'`, purpose `change` or `receive`, a non-empty derivation prefix and suffix, #295; sync stores a missing purpose as `''`, never `change`, #313) of `completed` and `unproven` transactions in the change basket, within the host's offer, never a coin another call of this process has reserved (`InFlightPicks`); the BEEF assembled from stored bytes, every stored proof's root read against the tracker and the answers kept; a stored proof with no `proof_root_checks` record is checked once and demoted when refuted (a short write through the writer) | `transactions` row (`unsigned`), labels, the inputs, the allocation among the pre-checked coins only (`ChangePick::Within`: `outputs.spendable = 0`, `spent_by`), the new outputs and tags, the BEEF rebuilt from the kept answers (`CachedTracker`); with `sign_and_process` the signer (`DoorSigner`, local CPU) and `process_action_writes` on the same connection; one commit | `post_beef`; the outcome classified; `update_transaction_status_after_broadcast`; a busy on that write is logged (`post_broadcast_status_write_failed`) and the call still succeeds, `send_waiting` heals the row |
| `processAction` (`Wallet::process_action`, #66) | user-scoped references or txids resolved; templates refused; signed BEEF rebuilt and roots checked | request `unsent`, transaction `sending`, result `sending`; one short commit | no wallet lock or writer across the post; every named instance's word recorded; acceptance writes `unmined`/`unproven` in short writes; a repeat answers `unproven` without posting |
| `signAction` (`process_action_internal`) | the signature, local CPU (`src/wallet/signer.rs`) | `transactions` row: txid, `raw_tx`, status (`nosend`, `sending`, or `unproven` when already sent); `outputs` script offsets; the `proven_tx_reqs` row (`nosend`, `unsent`); one commit | as `createAction`: post, classify, status write |
| `internalizeAction` (`internalize_action_internal`) | arguments validated (the outputs' bound, then each output's `customInstructions` at most 1,000 bytes and its insertion `tags` bound, then the labels' bound, #309); the bytes refused on shape (`refuse_invalid_beef_bytes`); parsed; the structure checked; with a tracker every BUMP root checked (`verify_beef_merkle_proofs`, `Strict`); the subject's own BUMP checked against the tracker and the gate (`validate_bump_claim`); the default basket read; a competitor's checked proof looked up (`competitor_check`: the store's spend record of each input, the competitor's stored bytes and path, its root asked of the tracker), and one standing answers `doubleSpend` naming it with `failed`, nothing written, nothing posted | `transactions` row inserted, or merged into an existing `completed`, `unproven` or `nosend` one; `outputs` (a wallet payment goes to the change basket with `change = 1`; a basket insertion to its basket); labels and tags; the inputs it consumes that are ours marked spent; the `proven_txs` link when the BUMP checked (`completed`), else a `proven_tx_reqs` row (`unmined` when the gate deferred a checked BUMP, the transaction `unproven`; `unsent` for a new transaction with no proof, the transaction `sending`: held, not counted, not offered, DECISIONS 29.1); one commit | a held row (this user's new row, no checked proof, no recorded take) is posted once to each named instance whatever request stands for the txid (`broadcast_new_internalized_req`, reading 11 of DECISIONS 30); a take (read per txid) moves every row of the txid not `failed` or `completed` to `unproven` and the request to `unmined`, the take recorded, through the one write every writer of a take reaches (`competitor_proof::apply_take_on`), which raises nothing while a competitor's checked proof stands or is on record against a `failed` row of the txid, recovers a `failed` row of the wallet's own released on no evidence and, on a node's word alone, a received payment all of whose rows have ended, and keeps the request's word beside one that stays ended (its free inputs marked spent by it again) unless another user's live row needs it raised; every other word is the door's note on the request (one per instance, naming the presenter, the words cleaned and bounded; the re-ask clock moved only for a request this call created), the transaction left `sending`, and the call answers the review-actions refusal with `sending` and the review status of reading 10, its message this user's notes alone; a row this user presents again, held still with no node's word on record, is posted to nobody: the status sources are asked about its id (one read, five seconds at most; a repeat within five seconds of the answer uses it and asks nobody, `repeat_asks.rs`), and it is taken through the same write where one holds it |
| `abortAction`, a template (`unsigned`, `unprocessed`, `nosend`, `nonfinal`, `unfail`) | the transaction read on the pool | the outputs checked unspent; the inputs released (`spendable = 1`, `spent_by = NULL`); status `failed`; one commit | nothing |
| `abortAction`, a broadcast transaction (`sending`, `unproven`) | the chain evidence read on the pool: a `chain|seen` or `mined` row in the broadcast memory, or a `completed` descendant, refuses; so does the record of a post (#945, `post_record.rs`): bytes written as leaving, unless a post of them that was out alone has reported since the last one started, a broadcaster is on record and each on record keeps nothing (which answers do, by broadcaster: the table below, #1021); and either of one built on it (`held.rs`, #944) | the inputs released; its own outputs `spendable = 0`; status `failed`; the request `invalid`; everything built on it ended with it (`ended_line.rs`, #944); one commit | the memory records `rejected`; the coins the ended ones held from outside are scheduled for the locked-input re-check, but for those of an action never signed, free in the abort's own commit (`ended_line.rs`, #989) |

Which answers free a payment that was posted (#1021): each entry of a post's
answer carries `PostTxResultForTxid::holding`, set by its provider, and the
abort is granted once a post of the payment made alone was answered "keeps
nothing" by every broadcaster it reached.

| Broadcaster | It keeps nothing: the abort is free | It holds it, or nobody knows: the abort is refused |
|---|---|---|
| ARC, Arcade | a rejection code (422, 460 to 469, 471 to 473; Arcade's 400 too) or the word `REJECTED` | holds: a take, "already known", a double-spend word, an orphan word. Not known: every other code (ARC's 400, 429 and 5xx among them), a 469 whose text says the check timed out, a word it does not define |
| WhatsOnChain | `unexpected response code 500: ` and then a refusal of the node's that the crate knows: `Missing inputs` (or `missing-inputs`), a conflict's reason alone (`txn-mempool-conflict`), or a reject code of 16, 64, 65, 66 or 258 with its reason (a script or policy failure, a conflict), under a status that is not 5xx. The service answers it as a JSON string, in quotes | holds: a take, "already in the mempool" or "in block chain", `txn-already-known`, a reject code of 257. Not known: a 5xx, a 429, any other code or text, a body that is not the node's word about the transaction |
| Bitails | an entry with the node's error code `-25` or `-26` AND a text that is a refusal the crate knows: `missing-inputs`, a conflict's reason (`txn-mempool-conflict`, alone or as `txn-mempool-conflict: double spend`), or a reject code of 16, 64, 65, 66 or 258 with its reason | holds: a take, `-27`, a text that says the node has it. Not known: `-25` or `-26` with no text or any other text, any other code (`ECONNREFUSED`, `ECONNRESET`), a status other than 200 or 201, a body that does not read |
| any | | not known: a timeout, a failed call, an answer that does not name the transaction |

`holding` is what the abort reads. Beside it each result says what the
broadcaster answered to that very post (`PostBeefResult::answers`,
`src/services/post_answer.rs`): never left, refused, has, took, or not known.
No rule of the store reads it yet.

A host reads the state with `WalletStorageReader::post_record`: `in_flight`, a
post is out in this process now and its words will come; `unanswered` without
it, only the next post settles the payment; `answers`, each broadcaster's word,
whether it keeps nothing and when it was recorded (`recorded_at`);
`unreported`, a post has started and none alone has reported since, so the
words may be those of an earlier post; `last_started_at`, when that post
started. No rule reads a time.

A host that posts by the chain services alone makes that post one the store
knows (#1020): `WalletStorageProvider::host_post(&beef, &[txid])` before it,
which writes the start and is refused where a payment has ended, and
`HostPost::report(&words)` after it. The post is about the payments the store
held at its start, named or carried whole, and its report writes about no
other; an error of the report leaves each of them held.

The pre-check and the step can disagree: a coin taken, or a root unread,
between them rolls the step back and the pre-check runs once more; the second
time a coin taken refuses `StoreBusy { MovedUnderUs }` (never
`InsufficientFunds`) and a root unread refuses `ServiceError` naming its
height. A busy answer promises nothing was written (`wallet.md section 6`, R8).
No `createAction` asks a provider: an ancestor not stored is a refusal naming
it (`UnspendableCoin`).

| invariant | charter | test |
|---|---|---|
| the door is one transaction: a busy in the process step writes nothing | `storage.md section 2 S9` | `create_action_busy_in_the_process_step_writes_nothing` |
| a contended store answers busy or done, never `InsufficientFunds` | `storage.md section 2 S9`; `wallet.md section 6` R8 | `nine_concurrent_creates_on_eight_coins_are_done_or_busy_never_insufficient_funds` |
| a coin taken after the pre-check refuses with nothing written | `storage.md section 2 S9` | `a_coin_taken_after_the_precheck_with_none_left_refuses_with_nothing_written` |
| a root unread twice refuses as a service error naming its height | `wallet.md section 2` (the guard re-reads a stored proof now) | `a_root_unread_twice_refuses_as_a_service_error_naming_its_height` |
| a caller's root the tracker refuses is refused before any allocation | `wallet.md section 2` (a body is credited only when its roots check) | `a_caller_root_the_tracker_refuses_is_refused_before_any_allocation` |
| a caller's root is read against the caller's tracker, else the storage's, else the services' header service, as the pre-check reads its tracker; with none anywhere it is held, never admitted unchecked | `wallet.md section 2` (a body is credited only when its roots check); `tracker.md section 2` (fail closed); toolbox #511 | `create_reads_a_caller_root_against_the_services_header_service`; `create_reads_a_caller_root_against_the_storage_tracker`; `create_holds_a_caller_root_no_tracker_can_check` |
| a root the tracker does not answer for, the caller's, an assembled one or one in a coin's stored bundle alone, is a fault with nothing written, never a refused argument | `tracker.md section 2` (fail closed); toolbox #1091 | `create_answers_a_fault_for_a_caller_root_nobody_could_look_up`; `create_answers_a_fault_for_an_assembled_root_nobody_could_look_up`; `create_answers_a_fault_for_a_bundled_root_nobody_could_look_up`; `a_fault_remembered_under_the_write_lock_keeps_its_class` |
| with no header source the create pre-check holds for its proofs' want of headers | `tracker.md section 2` (fail closed); toolbox #509, the keeper's T2 reading of 2026-10-31 | `create_pre_check_holds_for_the_proofs_want_of_headers` |
| with no header source internalize holds for its proofs' want of headers | `tracker.md section 2` (fail closed); toolbox #509, the keeper's T2 reading of 2026-10-31 | `internalize_holds_for_the_proofs_want_of_headers` |
| the `a8-beef-bytes` path (off by default; one reading of the BEEF for internalize's subject scan, structure pass and word pass, one reading each of the caller's BEEF and the assembly for create's judge) answers every value, error, refusal and stored row the oracle path answers: the BEEF door corpus, the census's 1, 4 and 10 MB scenes and their refusals, both paths in one binary (#556) | the stack's `auto-research.md` A8-2 (the oracle stays in the tree, a differential target refuses any difference) and A8-3 (behind a flag, off) | `the_census_internalizes_the_same_rows_on_both_paths`; `the_corpus_reads_the_same_on_both_paths`; `the_census_creates_the_same_rows_on_both_paths`; `the_judge_reads_the_corpus_the_same_on_both_paths`; the fuzz target `a8_beef_bytes` |
| the door spends only the host's offer | `wallet.md section 2` (the rule the host names) | `create_action_offering_spends_only_the_offer` |
| the offering call's must-spend list: a named coin outside the offer, named twice, not the user's, not wallet-managed change, or spent or reserved is refused by name, nothing written (#353) | `wallet.md section 2` (the rule the host names) | `a_named_coin_outside_the_offer_is_refused_by_name` (`--test fixtures`); `a_coin_named_twice_is_refused_by_name`; `a_named_coin_that_is_not_managed_change_is_refused_by_name`; `a_named_spent_or_reserved_coin_is_refused_by_name` |
| the list does not bypass R1 (d): a named received coin meets the same predicate as a picked one (`received_rule.rs`): refused by name where the store's setting asks for the proof and the action does not carry `underReceivedRule`, or `underReceivedRule:<txid>` for that payment, where the payment arrived over a parent with no proof and the action does not carry it, at every setting (`Error::PaymentHeld`), and where a coin of the wallet's own is built on a received payment that is beaten or held again (#353, #1088) | `wallet.md section 2` and `section 5` (R1 (d)) | `a_named_received_unproven_coin_without_the_rule_is_refused_by_name` (`--test fixtures`) |
| under the rule a named receipt is spent ahead of the pick, signed by the wallet as a picked coin, and the proven coin the pick prefers is left (bsv-wallet-cli #313, #353) | `wallet.md section 3` (`create(t, inputs, outputs, signed, allowReceived)`) and `section 5` (R1 (d)) | `under_the_rule_the_named_receipt_is_spent_and_the_proven_coin_left` (`--test fixtures`) |
| named coins count toward the target; the pick funds the remainder and the fee by the unchanged formula, change returned; an empty list is the offer alone (#353) | `wallet.md section 2` (the rule the host names) | `the_fee_and_change_are_the_formulas` (`--test fixtures`); `an_empty_list_is_the_offer_alone` |
| the public allocator and its count read the door's predicate for an action that names no rule (`received_rule.rs`, #304): a received coin no node holds is held, and one a node holds is given at the default alone (#1088) | `wallet.md section 2` and `section 5` (R1 (d)) | `the_public_allocator_holds_an_unproven_received_coin`; `the_public_allocator_holds_a_received_coin_whose_parent_is_sending`; `the_public_allocator_takes_a_received_coin_once_its_parent_is_completed`; `the_public_allocator_still_takes_the_wallets_own_unproven_change` |
| a child of a failed parent is refused at the door | `wallet.md section 12`, the lineage rule | `create_action_refuses_a_child_of_a_failed_parent` |
| a status write that is busy after the broadcast is the call's success; the monitor heals it | `storage.md section 2 S9` (never a busy after a committed write) | `a_busy_status_write_after_the_broadcast_is_logged_and_healed_by_send_waiting` |
| `signAction` busy in the process step keeps the action and its coins | `storage.md section 2 S9` | `sign_action_busy_in_process_action_keeps_the_action_and_its_coins` |
| an empty caller unlocking script or zero unlocking script length is refused at the create door before BEEF parsing or storage, naming the parameter bare as `unlockingScript` or `unlockingScriptLength`, with nothing stored | `ts-stack@edf6e03 sdk/validationHelpers.ts:522-530,595,758` and `sdk/WERR_INVALID_PARAMETER.ts:14`; `BRCs@5119a9b wallet/0100.md:649` | `create_action_refuses_empty_caller_unlocking_script`, `create_action_refuses_zero_caller_unlocking_script_length` |
| the create door refuses an array past the reference's bound with its text (`The <name> parameter must be an array of at most 100000 items`) ahead of the array's items: inputs, outputs, an output's tags, labels, knownTxids, noSendChange | `ts-stack@edf6e03 validationHelpers.ts:67,105-114,639,662,667,758,759,762`; `WERR_INVALID_PARAMETER.ts:14`; toolbox #309 | `inputs_over_the_bound_are_refused_by_the_bound` |
| the create door bounds sendWith at 1000 (`The sendWith parameter must be an array of at most 1000 items`) | `ts-stack@edf6e03 validationHelpers.ts:69,136-144,670`; toolbox #309 | `send_with_over_its_bound_is_refused_by_the_bound` |
| the create door checks inputs, outputs, labels in the reference's order (it checked labels, outputs, inputs): a bad input and a bad output answer the input's text (`inputs[0]: unlockingScript or unlockingScriptLength required`, where `outputs[0]: locking script cannot be empty` answered before) | `ts-stack@edf6e03 validationHelpers.ts:758,759`; toolbox #309 | `an_input_item_runs_ahead_of_the_outputs_bound` |
| the create door checks outputs ahead of labels, as the reference does: a bad output and a bad label answer the output's text | `ts-stack@edf6e03 validationHelpers.ts:759,762`; toolbox #309 | `an_output_item_runs_ahead_of_the_labels` |
| the internalize door refuses more than 100000 outputs before anything is read | `ts-stack@edf6e03 validationHelpers.ts:105-114,1052`; toolbox #309 | `outputs_over_the_bound_are_refused_at_the_storage_door` |
| the internalize door maps outputs in order: an earlier insertion's tags bound ahead of a later one's customInstructions | `ts-stack@edf6e03 validationHelpers.ts:942-948,1052`; toolbox #309 | `an_earlier_outputs_tags_bound_runs_ahead_of_a_later_outputs_instructions` |
| with a permissions manager, `Wallet::internalize_action` asks it, ahead of validation and the module chain, for each basket insertion's basket that is not a `p ` basket (insertion usage; `admin ...` and `default` refused as admin-only) and then each label that is not a `p ` label (the level-1 protocol `action label <label>`; an `admin ...` label refused as admin-only), the description the reason; the admin originator is admitted; nothing is asked with no manager | `ts-stack@4d0ea63c8 WalletPermissionsManager.ts:1586-1590,1786-1835,4991-5021,5056-5072,5600-5621` | `an_insertion_into_a_basket_with_no_grant_is_refused` (`--test internalize_permission_tests`), `a_label_with_no_grant_and_an_admin_label_are_refused` (`--test internalize_permission_tests`) |
| the internalize door refuses an empty outputs list at both doors, `The outputs parameter must be at least one output to internalize from the transaction`, nothing recorded or posted | `ts-stack@4d0ea63c8 sdk validationHelpers.ts:1061-1066` | `an_empty_outputs_list_is_refused_at_both_doors` (`--test internalize_empty_outputs_tests`) |
| a request naming one `outputIndex` more than once, whatever the protocols, on a new transaction or the merge path, is refused by the validator both doors run before anything is written or broadcast, `The outputs parameter must be unique outputIndex values` | `ts-stack@4d0ea63c8 storage/methods/internalizeAction.ts:345-359` (the mixed pair's sentence; every other pair fails on `KnexMigrations.ts:765`'s unique key: on a merge with nothing written; on a new transaction only after the reference recorded the transaction, with its proven-transaction row where the BEEF carried a proof and its proof request where it did not, and the inputs it spends marked spent, `:663-739`) | `one_output_named_twice_is_refused_whatever_the_protocols` (`--test internalize_merge_tests`) |
| a wallet payment merge leaves the output's `spendable` as the row has it: a spent row stays spent and out of the balance | `ts-stack@4d0ea63c8 storage/methods/internalizeAction.ts:795-810` | `a_payment_merge_over_a_spent_row_leaves_it_spent` (`--test internalize_merge_tests`) |
| listCertificates bounds certifiers ahead of types | `ts-stack@edf6e03 validationHelpers.ts:1195,1198`; toolbox #309 | `certifiers_bound_runs_ahead_of_the_types_bound` |
| listOutputs bounds tags ahead of the basket lookup | `ts-stack@edf6e03 validationHelpers.ts:1636-1637`; toolbox #309 | `tags_over_the_bound_are_refused_for_a_basket_not_held` |
| listActions with `includeInputs` serves each input's `sequenceNumber` from the action's parsed raw transaction, matched by source txid and vout, never from `outputs.sequence_number` | `ts-stack@edf6e03 listActionsKnex.ts:79-84,89`; toolbox #307 | `a_column_that_disagrees_is_served_the_raw_sequence` |
| listActions serves `sequenceNumber` 0 and no unlocking script for an input with no raw transaction, or one the raw transaction lacks (`input?.sequence \|\| 0`) | `ts-stack@edf6e03 listActionsKnex.ts:84,89,93`; toolbox #307 | `no_raw_transaction_serves_zero` |
| listActions serves the inputs by output id (the unpaged finder's order), each `unlockingScript` from its own raw input | `ts-stack@edf6e03 listActionsKnex.ts:73-76,93`; `StorageKnex.ts:1226-1227`; toolbox #307 | `inputs_come_by_output_id_each_matched_by_outpoint` |
| a caller-named stored change output is refused before missing script or satoshis and before spendability, including under `noSend` | `ts-stack@edf6e03 packages/wallet/wallet-toolbox/src/storage/methods/createAction.ts:972-980` | `caller_named_change_precedes_missing_fields` |
| a stored input with no locking script after recovery from stored transaction bytes is refused after change and before spendability, including under `noSend` | `ts-stack@edf6e03 packages/wallet/wallet-toolbox/src/storage/methods/createAction.ts:979-980`; `sdk/WERR_errors.ts:105` | `caller_named_missing_locking_script_uses_reference_refusal` |
| a stored input with missing satoshis is refused after change and before spendability, including under `noSend`; zero satoshis remain valid | `ts-stack@edf6e03 packages/wallet/wallet-toolbox/src/storage/methods/createAction.ts:979-980`; `sdk/WERR_errors.ts:105` | `caller_named_missing_satoshis_uses_reference_refusal` |
| `noSend` also refuses a caller-named unspendable stored output without a competing txid after the change and script/satoshis guards, with no action writes and the live text `The inputs[N] parameter must be spendable output. output <txid>:<vout> appears to have been spent (spendable=false).` | `ts-stack@edf6e03 packages/wallet/wallet-toolbox/src/storage/methods/createAction.ts:61,399-436,420-423,503`: `markKnownInputsSpent` decides; `:982` is disabled by default | `caller_named_no_send_unspendable_is_refused_without_writes` |
| the same live spendability refusal applies when `noSend` is false or absent | `ts-stack@edf6e03 packages/wallet/wallet-toolbox/src/storage/methods/createAction.ts:419-423,503` | `caller_named_unspendable_uses_live_refusal` |
| an existing spender with a txid requires double-spend review under every send mode; the refusal and a later abort preserve the original spender | `ts-stack@edf6e03 packages/wallet/wallet-toolbox/src/storage/methods/createAction.ts:412-417,503-509` | `caller_named_completed_spender_is_preserved_after_refusal_and_abort` |
| a failed spender with a txid still requires double-spend review; its status is not an exemption | `ts-stack@edf6e03 packages/wallet/wallet-toolbox/src/storage/methods/createAction.ts:412-417`; `storage/StorageReaderWriter.ts:144-151` | `caller_named_failed_spender_with_txid_requires_review` |
| a spender without a txid falls through to the stored output's spendability flag, even for a failed reservation | `ts-stack@edf6e03 packages/wallet/wallet-toolbox/src/storage/methods/createAction.ts:412-429` | `caller_named_spender_without_txid_follows_spendable_flag` |
| a later unspendable input names its own index and rolls back an earlier input's reservation | `storage.md section 2 S9`; `ts-stack@edf6e03 packages/wallet/wallet-toolbox/src/storage/methods/createAction.ts:405-434` | `caller_named_later_unspendable_rolls_back_earlier_input` |
| `signAction` signs only storage-allocated inputs and preserves the caller's script on a named input, whatever its derivation metadata | `BRCs@5119a9b wallet/0100.md:643-649`; `ts-stack@edf6e03 signer/methods/buildSignableTransaction.ts:176-189` | `sign_action_refuses_empty_caller_script_for_named_input_with_derivation`, `sign_action_requires_caller_script_for_named_input_with_derivation` |
| `signAction` refuses a caller spend on a storage-allocated input before signing or writing; the unsigned action remains available to complete | `ts-stack@edf6e03 signer/methods/completeSignedTransaction.ts:19-24`; `sdk/WERR_errors.ts:105` | `sign_action_refuses_caller_spend_for_allocated_input` |
| `signAction` refuses a caller spend longer than the byte length declared at `createAction` before signing or writing; equal and shorter scripts remain accepted | `ts-stack@edf6e03 signer/methods/completeSignedTransaction.ts:25-30`; `sdk/WERR_errors.ts:105` | `sign_action_refuses_caller_spend_over_declared_length`, `sign_action_accepts_caller_spend_at_or_below_declared_length` |
| a missing named-input script is refused before signing; the unsigned action remains available to its caller | `BRCs@5119a9b wallet/0100.md:724-729`; `ts-stack@edf6e03 signer/methods/verifyUnlockScripts.ts:51-64` | `sign_action_requires_caller_script_for_named_input_with_derivation` |
| a broadcaster's refusal at the door is a hint, never the call's error | `broadcaster.md section 1 B5`; `wallet.md section 5` (the hint row) | `create_action_answered_465_naming_a_competitor_is_a_hint_not_an_error` (`--test immediate_broadcast_hint_tests`) |
| a refusal keeps the inputs locked and the change | `wallet.md section 2` (from a broadcaster: a refusal moves no coin) | `test_broadcast_refusal_is_a_hint_that_keeps_inputs_and_change` |
| an invalid BEEF stores nothing | `wallet.md section 5` (internalize, not valid: unchanged, refused) | `test_internalize_invalid_beef` |
| a courier's stub is refused without storing | `wallet.md section 2` (from a courier) | `l2_23_pin_i_internalize_refuses_stub_without_storing` |
| a checked BUMP the gate defers lands `unproven` with an `unmined` request | `wallet.md section 2` (the host's depth); `tracker.md section 3` (no new `mined` until the tip is fresh) | `a_validated_bump_the_gate_defers_lands_unproven_with_an_unmined_request` |
| `customInstructions` over 1,000 bytes is refused; 1,000 is stored whole | `wallet.md section 3` (the bound, ruled 2026-10-24) | `custom_instructions_over_1000_bytes_is_refused_and_1000_is_stored_whole` (`--test internalize_custom_instructions_tests`) |
| an internalize whose post is refused keeps the consumed coin spent | `wallet.md section 2` (a hint moves no coin) | `test_internalize_broadcast_refusal_keeps_the_consumed_coin_spent` |
| an abort of a template releases its inputs | `wallet.md section 5` (abort `t`, `t` unknown or built: released) | `test_abort_unsigned_transaction_success` |
| an abort of a broadcast transaction with chain evidence is refused | `wallet.md section 5` (abort `t`, `t` announced or later: refused) | `test_abort_unproven_with_chain_seen_row_is_refused` |
| a broadcaster's status is never chain evidence, however often refreshed | `broadcaster.md section 1 B1` | `test_a_broadcaster_status_never_counts_as_chain_evidence_however_often_refreshed` |
| a proven descendant refuses the abort | `wallet.md section 12`, the lineage rule | `test_abort_sending_with_a_proven_descendant_is_refused` |
| a busy retirement after a broadcast abort is its success; `review_status` finishes it | `storage.md section 2 S9` | `a_busy_retirement_after_a_broadcast_abort_is_its_success_and_review_status_finishes_it` |
| exactly one of a concurrent abort and process wins | `storage.md section 2 S9` (one writer) | `test_concurrent_abort_and_process_exactly_one_wins` (`--test concurrent_tests`) |
| certificate issuance encrypts each field with an independent symmetric key and wraps that key in the master keyring; its fields and verifier keyring decrypt by the reference's procedure | `ts-stack@edf6e03 MasterCertificate.ts:277-293,380-420`; `VerifiableCertificate.ts:180-211`; bsv-rs #261 fixture at `2e4b477` | `toolbox_issued_certificate_decrypts_like_reference` |
| an invalid issuance type refuses with the reference's Base64 structure or 32-byte length text before any protocol request | `ts-stack@edf6e03 validationHelpers.ts:439-497,1338`; `Wallet.ts:607,617,770`; toolbox #271 | `test_issuance_bad_type_refuses_before_protocol` |
| an invalid issuance type takes precedence over an invalid certifier | `ts-stack@edf6e03 validationHelpers.ts:1338-1339`; `Wallet.ts:770`; toolbox #271 | `test_issuance_bad_type_precedes_certifier` |
| issuance trims the type with ECMAScript whitespace rules and accepts the reference's structural Base64 boundaries through the request | `ts-stack@edf6e03 validationHelpers.ts:439-497,1338`; `Wallet.ts:784`; toolbox #271 | `test_issuance_type_normalizes_before_protocol` |
| an invalid issuance certifier refuses with the reference's argument text before any protocol request | `ts-stack@edf6e03 validationHelpers.ts:1339,185-191,522-534`; `Wallet.ts:770-778`; toolbox #261 | `test_issuance_bad_certifier_refuses_before_protocol` |
| issuance validates the certifier before internal identity parsing and request preparation | `ts-stack@edf6e03 Wallet.ts:770-778`; toolbox #261 | `test_issuance_bad_certifier_precedes_identity` |
| an uppercase issuance certifier matches canonical certifier keys in the response's signed sender and body | `ts-stack@edf6e03 validationHelpers.ts:533,1339`; `Wallet.ts:789-791,815`; toolbox #261, #315 | `test_issuance_uppercase_certifier_reaches_response_checks` |
| space and ECMAScript U+FEFF padding around an issuance certifier are normalized through the response checks | `ts-stack@edf6e03 validationHelpers.ts:524,1339`; toolbox #261 | `test_issuance_padded_certifier_reaches_response_checks` |
| issuance speaks BRC-104 to the certifier: a handshake, then the request signed by the wallet's key; a signing certifier is answered and its certificate stored | `ts-stack@edf6e03 Wallet.ts:773-824`; `AuthFetch.ts:644-675`; BRC-103, BRC-104; toolbox #315 | `a_signing_certifier_is_answered_and_its_certificate_stored` |
| a signing server with another key meets the reference's certifier mismatch text, the received key the session's signed sender | `ts-stack@edf6e03 Wallet.ts:789-791`; `AuthFetch.ts:479`; toolbox #261, #315 | `a_signing_server_with_another_key_is_refused_with_the_reference_text` |
| a plain server writing `x-bsv-auth-identity-key` is refused at the handshake, before any body, and no keyring is sent past it | `ts-stack@edf6e03 SimplifiedFetchTransport.ts:136-173`; `Peer.ts:886-930`; toolbox #315 | `a_plain_server_writing_the_identity_header_is_refused_before_the_body` |
| an unsigned answer to the signed request is refused before its body, in the reference's `without valid BSV authentication` words | `ts-stack@edf6e03 SimplifiedFetchTransport.ts:220-232`; bsv-rs #354; toolbox #315 | `an_unsigned_answer_to_the_signed_request_is_refused_before_the_body` |
| a bad response signature is refused with the body unread | `ts-stack@edf6e03 Peer.ts:1303-1305`; bsv-rs #353; toolbox #315 | `a_bad_response_signature_is_refused_with_the_body_unread` |
| a handshake answered `404` is refused and no general request is sent | `ts-stack@edf6e03 SimplifiedFetchTransport.ts:143-150`; toolbox #315 | `a_handshake_answered_404_is_refused_with_no_general_request` |
| the issuance request carries none of the caller's `x-bsv-*` headers (`x-bsv-identity-key` is gone), only the transport's six `x-bsv-auth-*` | `ts-stack@edf6e03 AuthFetch.ts:582-601`; `SimplifiedFetchTransport.ts:189-194`; toolbox #315 | `the_request_carries_no_caller_bsv_header` |
| a signed `400` with an error body reaches the envelope check: no status gate | `ts-stack@edf6e03 Wallet.ts:779-795`; toolbox #315 | `a_signed_400_with_an_error_body_reaches_the_envelope_check` |
| a redirect on the issuance handshake is refused, never followed | `ts-stack@edf6e03 SimplifiedFetchTransport.ts:128`; bsv-rs #320; toolbox #315 | `a_redirect_on_the_handshake_is_refused` |
| a redirect on the signed issuance request is refused, never followed | `ts-stack@edf6e03 SimplifiedFetchTransport.ts:212`; bsv-rs #320; toolbox #315 | `a_redirect_on_the_signed_request_is_refused` |
| no answer within 30 s is the reference's `Timed out waiting for authenticated response.` | `ts-stack@edf6e03 AuthFetch.ts:90,298-300`; toolbox #315 | `an_answer_past_the_deadline_is_the_reference_timeout` |
| after a valid serial HMAC, a missing issuance response revocation outpoint uses `Invalid revocationOutpoint!` | `ts-stack@edf6e03 Wallet.ts:763-764,807-815`; toolbox #271 | `test_issuance_revocation_outpoint_uses_reference_text` |
| after a valid serial HMAC, a differing issuance response field value uses `Invalid field! Expected: <sent>, Received: <received>` without the field name | `ts-stack@edf6e03 Wallet.ts:744,766,807-815`; toolbox #271 | `test_issuance_field_mismatch_uses_reference_text` |
| issuance privilege requires a reason before direct-only fields | `ts-stack@edf6e03 validationHelpers.ts:1308,207-219`; toolbox #283 | `privilege_reason_required_before_direct_fields` |
| issuance reason minimum precedes protocol validation | `ts-stack@edf6e03 validationHelpers.ts:1308-1311,348-355`; toolbox #283 | `privilege_reason_minimum_before_protocol` |
| issuance reason maximum counts UTF-8 bytes | `ts-stack@edf6e03 validationHelpers.ts:1308,348-355`; toolbox #283 | `privilege_reason_maximum_before_direct_fields` |
| the issuance helper refuses a direct protocol before serial validation | `ts-stack@edf6e03 validationHelpers.ts:1309-1313`; toolbox #283 | `issuance_protocol_before_serial_number` |
| issuance refuses a serial before a signature | `ts-stack@edf6e03 validationHelpers.ts:1312-1315`; toolbox #283 | `serial_number_before_signature` |
| issuance refuses a signature before a revocation outpoint | `ts-stack@edf6e03 validationHelpers.ts:1314-1316`; toolbox #283 | `signature_before_revocation_outpoint` |
| issuance refuses a revocation outpoint before a revealer | `ts-stack@edf6e03 validationHelpers.ts:1316-1322`; toolbox #283 | `revocation_outpoint_before_keyring_revealer` |
| issuance refuses a revealer before a subject keyring | `ts-stack@edf6e03 validationHelpers.ts:1322-1328`; toolbox #283 | `keyring_revealer_before_subject_keyring` |
| even an empty subject keyring refuses before URL presence | `ts-stack@edf6e03 validationHelpers.ts:1328-1335`; toolbox #283 | `empty_subject_keyring_before_missing_url` |
| missing or empty issuer URL refuses before type | `ts-stack@edf6e03 validationHelpers.ts:1334-1338`; toolbox #283 | `missing_or_empty_url_before_type` |
| issuer URL byte length precedes whitespace | `ts-stack@edf6e03 validationHelpers.ts:1355-1357`; toolbox #283 | `url_byte_limit_before_whitespace` |
| issuer URL whitespace precedes parsing | `ts-stack@edf6e03 validationHelpers.ts:1356-1363`; toolbox #283 | `url_exact_whitespace_before_parse` |
| issuer URL must be absolute | `ts-stack@edf6e03 validationHelpers.ts:1359-1363`; toolbox #283 | `url_absolute_before_scheme` |
| issuer URL HTTPS precedes credentials | `ts-stack@edf6e03 validationHelpers.ts:1365-1369`; toolbox #283 | `url_https_before_credentials` |
| issuer URL credentials precede query checks | `ts-stack@edf6e03 validationHelpers.ts:1368-1372`; toolbox #283 | `url_credentials_before_query` |
| issuer URL query and fragment precede hostname checks | `ts-stack@edf6e03 validationHelpers.ts:1371-1382`; toolbox #283 | `url_query_or_fragment_before_hostname` |
| issuer URL needs a public DNS hostname before fields are checked | `ts-stack@edf6e03 validationHelpers.ts:1374-1391,1340-1341`; toolbox #283 | `url_public_dns_before_fields` |
| issuance field count precedes unsafe keys | `ts-stack@edf6e03 validationHelpers.ts:89-95,1235`; toolbox #283 | `fields_count_before_unsafe_key` |
| issuance field key safety precedes name length | `ts-stack@edf6e03 validationHelpers.ts:93-99,1235-1237`; toolbox #283 | `fields_safe_keys_before_field_length` |
| issuance field names must be nonempty | `ts-stack@edf6e03 validationHelpers.ts:1237,348-355`; toolbox #283 | `field_name_minimum_bytes` |
| issuance field names are limited by UTF-8 bytes | `ts-stack@edf6e03 validationHelpers.ts:1237,348-355`; toolbox #283 | `field_name_maximum_bytes` |
| issuance requires the certificate before server nonce and retains the exclamation mark | `ts-stack@edf6e03 Wallet.ts:794-795`; toolbox #283 | `certificate_presence_precedes_nonce_presence` |
| omitted server nonce reaches the reference presence refusal | `ts-stack@edf6e03 Wallet.ts:795`; toolbox #283 | `omitted_nonce_uses_presence_text` |
| the serial false-result refusal precedes type equality | `ts-stack@edf6e03 Wallet.ts:807-815`; toolbox #283 | `serial_hmac_precedes_certificate_type` |
| serial decoding and width use the earlier helper texts | `ts-stack@edf6e03 Wallet.ts:808; validationHelpers.ts:1774; primitives/utils.ts:150-165`; toolbox #283 | `invalid_serial_encoding_and_length_use_reference_text` |
| issuance response type precedes subject and certifier | `ts-stack@edf6e03 Wallet.ts:754-761`; toolbox #283 | `type_precedes_subject_and_certifier` |
| issuance response subject precedes certifier | `ts-stack@edf6e03 Wallet.ts:757-761`; toolbox #283 | `subject_precedes_certifier` |
| issuance response certifier precedes revocation presence | `ts-stack@edf6e03 Wallet.ts:760-764`; toolbox #283 | `certifier_precedes_revocation` |
| issuance response field count uses the reference text | `ts-stack@edf6e03 Wallet.ts:737`; toolbox #283 | `field_count_uses_reference_text` |
| issuance response missing field uses the reference text | `ts-stack@edf6e03 Wallet.ts:741`; toolbox #283 | `missing_field_uses_reference_text` |
| issuance signature errors use the reference text without changing the false-result policy | `ts-stack@edf6e03 Wallet.ts:816; toolbox #188/#199`; toolbox #283 | `verification_error_uses_reference_text` |
| master fields must decrypt before an issued certificate is stored | `ts-stack@edf6e03 Wallet.ts:817; MasterCertificate.ts:559-560`; toolbox #283 | `decrypt_all_fields_uses_reference_text` |
| a non-canonical response type is refused at the signature step | `ts-stack@edf6e03 Wallet.ts:816; Certificate.ts:30-43,233,425-441; WalletByteEncoding.ts:39-52`; toolbox #283 | `noncanonical_type_is_refused_at_verify` |
| a non-canonical serial passes the lenient HMAC decode and is refused at the signature step | `ts-stack@edf6e03 Wallet.ts:808,816; Certificate.ts:237`; toolbox #283 | `noncanonical_serial_passes_hmac_and_is_refused_at_verify` |
| an empty master keyring is refused before storage | `ts-stack@edf6e03 Wallet.ts:817; MasterCertificate.ts:522-524`; toolbox #283 | `empty_master_keyring_is_refused_before_storage` |
| the nonce decode precedes the serial's hmac length | `ts-stack@edf6e03 Wallet.ts:808-809; validationHelpers.ts:1774; primitives/utils.ts:150-155`; toolbox #283 | `nonce_decode_precedes_hmac_length` |
| the issuance client nonce is `createNonce`'s: 16 random bytes and their `[2, 'server hmac']` HMAC with the certifier, 64 base64 characters without padding, accepted by `verifyNonce`'s reading | `ts-stack@edf6e03 createNonce.ts:21-44; verifyNonce.ts:26-57; Wallet.ts:771`; toolbox #300 | `client_nonce_is_create_nonce_and_passes_verify_nonce` |
| `clientNonce + serverNonce` decodes as one string, the client nonce carrying no padding | `ts-stack@edf6e03 Wallet.ts:809; primitives/utils.ts:143-157`; toolbox #300 | `client_nonce_concatenates_as_the_reference_decodes` |
| a bad server nonce character is named at its index in the joined nonces | `ts-stack@edf6e03 Wallet.ts:809; primitives/utils.ts:159-166`; toolbox #300 | `nonces_decode_as_one_string` |
| the serial check names the keyID's 800-byte bound before the hmac's length | `ts-stack@edf6e03 Wallet.ts:811; validationHelpers.ts:227,1772-1774`; toolbox #300 | `key_id_length_precedes_hmac_length` |
| a nonce key ID is TextDecoder's text: one U+FFFD per maximal subpart | `ts-stack@edf6e03 primitives/utils.ts:211-213; createNonce.ts:32; verifyNonce.ts:51`; toolbox #300 | `nonce_key_id_is_textdecoder_lossy_utf8` |
| a truthy unparsable outpoint passes the revocation-presence guard | `ts-stack@edf6e03 Wallet.ts:763-766`; toolbox #283 | `unparsable_truthy_outpoint_reaches_field_checks` |
| the revocation outpoint follows toBinary's grammar (unparsable and `.07` refused at verify, txid-only is vout 0 over its txid, asserted on the parse) and its text is stored as answered | `ts-stack@edf6e03 Certificate.ts:260-276,425-441; Wallet.ts:816-822`; toolbox #283, #300 | `outpoint_grammar_is_to_binary_grammar` |
| the server nonce helper runs before the serial HMAC with the reference derivation inputs | `ts-stack@edf6e03 Wallet.ts:806; verifyNonce.ts:42-55`; toolbox #283 | `server_nonce_verification_precedes_serial_and_uses_reference_derivation` |
| the issuance caller ignores a false server nonce result | `ts-stack@edf6e03 Wallet.ts:806; verifyNonce.ts:57`; toolbox #283 | `false_server_nonce_result_is_ignored_as_in_reference` |
| the nonce key ID matches TextDecoder's leading-BOM removal | `ts-stack@edf6e03 primitives/utils.ts:211-212; verifyNonce.ts:51`; toolbox #283 | `server_nonce_key_id_matches_textdecoder_bom_handling` |
| the server nonce HMAC is checked against the requested certifier | `ts-stack@edf6e03 Wallet.ts:806; verifyNonce.ts:46-55`; toolbox #283 | `server_nonce_uses_the_requested_certifier_key` |
| certificate intake preserves the signed Base64 field text byte for byte | `BRCs@5119a9b peer-to-peer/0052.md:97`; toolbox #197 and #203 | `reference_issued_certificate_survives_intake` |
| a stored reference-issued or Rust-issued certificate proves to the verifier and decrypts to the fixture's plaintexts | `conformance/upstream/261-certificate-field-value/` (bsv-rs #261); toolbox #203 | `reference_issued_certificate_proves_and_decrypts` |
| a corrupt master keyring entry is refused at prove time before a verifier keyring is returned | `ts-stack@edf6e03 MasterCertificate.ts:382-393,612-622`; toolbox #222 | `prove_certificate_rejects_corrupt_master_keyring_entry` |
| a legacy 31-byte field key is restored to the exact 32-byte key required by the verifier | `ts-stack@edf6e03 MasterCertificate.ts:393,606-619`; `VerifiableCertificate.ts:54-60,203`; toolbox #228 | `test_create_keyring_pads_legacy_field_key_for_verifier` |
| an empty master keyring refuses with the field recovery WalletError and the reference's exact text | `ts-stack@edf6e03 MasterCertificate.ts:573-622`; toolbox #229 | `test_create_keyring_empty_master_keyring_fails` |
| a missing master entry refuses with the field recovery WalletError and the reference's exact text | `ts-stack@edf6e03 MasterCertificate.ts:573-622`; toolbox #229 | `test_create_keyring_field_not_in_master_keyring_fails` |
| a non-Base64 master entry refuses before recovery with the canonical Base64 WalletError and the reference's exact text | `ts-stack@edf6e03 MasterCertificate.ts:63-69,358-364`; toolbox #229 and #236 | `test_create_keyring_invalid_base64_master_key_fails` |
| non-UTF-8 field plaintext is refused before returning a verifier keyring | `ts-stack@edf6e03 MasterCertificate.ts:619-622`; toolbox #229 | `test_create_keyring_rejects_non_utf8_field` |
| a requested field name over 50 UTF-8 bytes refuses before the subset check with the safe-name WalletError and its exact text; the recovery's own name check remains | `ts-stack@edf6e03 MasterCertificate.ts:23-29,138,348,573-574`; toolbox #233 and #236 | `test_create_keyring_rejects_overlong_field_names` |
| the requested field names `__proto__`, `constructor`, and `prototype` refuse before recovery with the safe-name error | `ts-stack@edf6e03 MasterCertificate.ts:23-29,138,348`; `SafeRecord.ts:2-3`; toolbox #233 and #236 | `test_create_keyring_rejects_unsafe_field_names` |
| valid names at 50 UTF-8 bytes, Unicode names, and safe lookalikes of reserved names still produce a verifier keyring | `ts-stack@edf6e03 MasterCertificate.ts:23-29`; `SafeRecord.ts:2-3`; toolbox #233 | `test_create_keyring_accepts_valid_field_names` |
| an invalid requested name absent from the certificate refuses with the safe-name error ahead of the subset check | `ts-stack@edf6e03 MasterCertificate.ts:138,348,370-379`; toolbox #236 | `test_create_keyring_invalid_missing_field_uses_name_gate` |
| a valid requested name absent from the certificate uses the reference's exact subset WalletError | `ts-stack@edf6e03 MasterCertificate.ts:370-379`; toolbox #236 | `test_create_keyring_field_not_in_certificate_fails` |
| overlong requested names use the helper's safe-name text directly and the argument length text at the prove door before lookup | `ts-stack@edf6e03 MasterCertificate.ts:23-29,138,348`; toolbox #236 | `test_create_keyring_preloop_overlong_requested_name` |
| reserved requested names refuse through both the helper and prove door | `ts-stack@edf6e03 MasterCertificate.ts:23-29,138,348`; toolbox #236 | `test_create_keyring_preloop_reserved_requested_name` |
| an empty requested name uses the safe-name text in the helper and the argument minimum-length text before the prove lookup | `ts-stack@edf6e03 MasterCertificate.ts:23-29,138,348`; toolbox #236 | `test_create_keyring_preloop_empty_requested_name` |
| duplicate requested names refuse with the exact duplicate-name WalletError through both doors | `ts-stack@edf6e03 MasterCertificate.ts:139-142,348`; toolbox #236 | `test_create_keyring_preloop_duplicate_requested_name` |
| every field-map key is validated, including keys not requested for disclosure | `ts-stack@edf6e03 MasterCertificate.ts:49,349`; toolbox #236 | `test_create_keyring_preloop_invalid_field_key` |
| every master-keyring key is validated, including keys absent from the field map | `ts-stack@edf6e03 MasterCertificate.ts:49,350`; toolbox #236 | `test_create_keyring_preloop_invalid_master_key` |
| 101 requested names refuse before inspecting the maps, through both doors | `ts-stack@edf6e03 MasterCertificate.ts:125-129,348`; toolbox #236 | `test_create_keyring_preloop_requested_entry_limit` |
| 101 certificate fields refuse through both doors | `ts-stack@edf6e03 MasterCertificate.ts:43-45,349`; toolbox #236 | `test_create_keyring_preloop_field_entry_limit` |
| 101 master entries refuse even when no fields are requested | `ts-stack@edf6e03 MasterCertificate.ts:43-45,350`; toolbox #236 | `test_create_keyring_preloop_master_entry_limit` |
| non-canonical field values refuse before recovery, including values not requested for disclosure | `ts-stack@edf6e03 MasterCertificate.ts:63-69,351-357`; toolbox #236 | `test_create_keyring_preloop_noncanonical_field_value` |
| non-canonical master values refuse before recovery, including values not requested for disclosure | `ts-stack@edf6e03 MasterCertificate.ts:63-69,358-364`; toolbox #236 | `test_create_keyring_preloop_noncanonical_master_value` |
| empty field values refuse with the reference's value-check text before its empty-value subset arm | `ts-stack@edf6e03 MasterCertificate.ts:70-71,351-357,375`; toolbox #236 | `test_create_keyring_preloop_empty_field_value` |
| empty raw master values refuse with the reference's value-check text | `ts-stack@edf6e03 MasterCertificate.ts:70-71,358-364`; toolbox #236 | `test_create_keyring_preloop_empty_master_value` |
| requested names precede map validation, and both maps' keys precede values | `ts-stack@edf6e03 MasterCertificate.ts:348-364`; toolbox #236 | `test_create_keyring_preloop_order` |
| 100 entries pass the gate, and empty requests with empty maps return an empty keyring | `ts-stack@edf6e03 MasterCertificate.ts:43-45,125-129,348-415`; toolbox #236 | `test_create_keyring_preloop_accepts_limits_and_empty_request` |
| a noncanonical serial refuses with the exact canonical-Base64 WalletError (its place before the subset loop and the verifier key is pinned by the row on `test_create_keyring_serial_before_subset_and_recovery`) | `ts-stack@edf6e03 MasterCertificate.ts:63-78,365`; toolbox #240 | `test_create_keyring_serial_noncanonical` |
| structural serial errors refuse before lookup; trimmed serials must match the stored row; nonzero pad bits reach the stored-serial canonical gate | `ts-stack@edf6e03 MasterCertificate.ts:365`; `signer/methods/proveCertificate.ts:31-43`; toolbox #240 | `test_prove_certificate_serial_noncanonical` |
| serial numbers encoding zero, fewer than 32, or more than 32 bytes use distinct argument and helper length refusals | `ts-stack@edf6e03 MasterCertificate.ts:70-78,365`; toolbox #240 | `test_create_keyring_serial_length` |
| argument serial validation precedes lookup; helper serial validation precedes subset checks and recovery, including empty requests | `ts-stack@edf6e03 MasterCertificate.ts:365-393`; toolbox #240 | `test_create_keyring_serial_before_subset_and_recovery` |
| helper map values precede its stored-serial check; the prove argument serial check precedes lookup and map validation | `ts-stack@edf6e03 MasterCertificate.ts:351-365`; toolbox #240 | `test_create_keyring_serial_after_map_values` |
| canonical serials encoding exactly 32 bytes still produce verifier keyrings through both doors | `ts-stack@edf6e03 MasterCertificate.ts:76-78,365`; toolbox #240 | `test_create_keyring_serial_accepts_32_bytes` |
| an empty disclosure request for a populated certificate returns an empty verifier keyring | `ts-stack@edf6e03 validationHelpers.ts:1506-1508`; `signer/methods/proveCertificate.ts:31-43`; `MasterCertificate.ts:348,370-415`; toolbox #240 | `test_prove_certificate_empty_request_reveals_nothing` |
| an empty disclosure request performs no field recovery | `ts-stack@edf6e03 MasterCertificate.ts:370-415`; toolbox #240 | `test_prove_certificate_empty_request_skips_recovery` |
| an empty disclosure request still validates the maps and serial number | `ts-stack@edf6e03 MasterCertificate.ts:348-365`; toolbox #240 | `test_prove_certificate_empty_request_validates_inputs` |
| type and serial arguments require structural Base64 encoding 32 bytes before lookup | `ts-stack@edf6e03 validationHelpers.ts:439-497,1483-1489`; toolbox #260 | `test_prove_certificate_type_and_serial_before_lookup` |
| an invalid subject uses the exact public-key argument text before lookup | `ts-stack@edf6e03 validationHelpers.ts:185-191,522-534,1494-1497`; toolbox #260 | `test_prove_certificate_bad_subject_before_lookup` |
| an invalid signature uses the exact hex or canonical DER argument text before lookup | `ts-stack@edf6e03 validationHelpers.ts:522-541,1502-1505`; `Secp256k1Validation.ts:33-50`; toolbox #260 | `test_prove_certificate_bad_signature_before_lookup` |
| empty and overlong UTF-8 requested names use the argument length texts before lookup | `ts-stack@edf6e03 validationHelpers.ts:348-355,1506-1508`; toolbox #260 | `test_prove_certificate_field_name_before_lookup` |
| a bad requested name precedes a bad verifier | `ts-stack@edf6e03 validationHelpers.ts:1506-1509`; toolbox #260 | `test_prove_certificate_field_name_before_verifier` |
| the ported argument checks run in type, serial, certifier, subject, signature, requested-name, verifier order | `ts-stack@edf6e03 validationHelpers.ts:1483-1509`; `wallet-toolbox/src/Wallet.ts:601-617,852-858`; toolbox #260 | `test_prove_certificate_argument_order` |
| a revocation outpoint that is not a 64-hex txid and canonical vout up to 4294967295 refuses with the reference's text before lookup | `ts-stack@edf6e03 validationHelpers.ts:306-324,1083-1116,1498-1501`; toolbox #270 | `test_prove_certificate_bad_revocation_outpoint_before_lookup` |
| the revocation outpoint is checked after the subject and before the signature | `ts-stack@edf6e03 validationHelpers.ts:1494-1505`; toolbox #270 | `test_prove_certificate_outpoint_between_subject_and_signature` |
| an uppercase outpoint txid matches the stored lowercase row; the largest vout reaches lookup | `ts-stack@edf6e03 validationHelpers.ts:522-534,1113-1115`; `signer/methods/proveCertificate.ts:12-28`; toolbox #270 | `test_prove_certificate_valid_outpoint_args` |
| a privilegedReason outside 5 to 50 UTF-8 bytes refuses before lookup | `ts-stack@edf6e03 validationHelpers.ts:212-217,247-255,348-355,1477`; toolbox #270 | `test_prove_certificate_privileged_reason_length` |
| privilegedReason precedes certificate.type, the certifier, the verifier, the count and uniqueness (validatePrivilege at 1477; the check at 1511 repeats it and never fires) | `ts-stack@edf6e03 validationHelpers.ts:207-222,1477-1518`; toolbox #270 | `test_prove_certificate_privileged_reason_order` |
| privileged with no privilegedReason refuses before any certificate argument, after the length rule | `ts-stack@edf6e03 validationHelpers.ts:211-220,1477`; toolbox #270 | `test_prove_certificate_privileged_without_reason` |
| a privileged prove derives the verifier's keyring through the privileged key manager, the caller's `privileged` and `privilegedReason` on each decrypt and encrypt | `ts-stack@edf6e03 MasterCertificate.ts:325-411`; `signer/methods/proveCertificate.ts:31-41`; toolbox #142 | `privileged_prove_derives_the_keyring_through_the_manager` |
| a privileged prove with no privileged key manager answers the helper's decrypt catch, `Failed to decrypt certificate field!` (an `Internal` fault), never a keyring under the everyday key | `ts-stack@edf6e03 signer/methods/proveCertificate.ts:31-41`; `MasterCertificate.ts:564-623`; toolbox #142 | `privileged_prove_without_a_manager_is_the_decrypt_catch` |
| a privileged prove of no field with no privileged key manager answers an empty keyring | `ts-stack@edf6e03 MasterCertificate.ts:348-415`; toolbox #142 | `privileged_prove_of_no_field_without_a_manager_is_an_empty_keyring` |
| a privileged prove of a field the certificate lacks, with no privileged key manager, answers the subset text ahead of any key | `ts-stack@edf6e03 MasterCertificate.ts:370-380`; toolbox #142 | `privileged_prove_of_a_missing_field_without_a_manager_is_the_subset_refusal` |
| a privileged direct acquire takes the manager's identity key as subject and proves the keyring under it | `ts-stack@edf6e03 Wallet.ts:698-724`; toolbox #142 | `privileged_direct_acquire_takes_the_managers_subject_and_proof` |
| a privileged direct acquire with no privileged key manager is the reference's refusal and stores nothing | `ts-stack@edf6e03 Wallet.ts:460-461,698-704`; toolbox #142 | `privileged_direct_acquire_without_a_manager_is_the_references_refusal` |
| more than 100 requested names, then a repeated name, refuse before lookup and the helper | `ts-stack@edf6e03 validationHelpers.ts:70,1513-1518`; toolbox #270 | `test_prove_certificate_fields_to_reveal_count_and_uniqueness` |
| the count and uniqueness follow every vargs check | `ts-stack@edf6e03 validationHelpers.ts:1483-1518`; toolbox #270 | `test_prove_certificate_count_and_uniqueness_after_vargs` |
| more than 100000 requested names refuse with the array bound's text after the signature and ahead of the names, the verifier, the count and uniqueness; 100000 pass it | `ts-stack@edf6e03 validationHelpers.ts:67,105-114,1502-1518`; toolbox #280 | `test_prove_certificate_fields_to_reveal_item_limit` |
| a direct acquire stores the outpoint with its txid lowercased, so an uppercase acquire proves under either case | `ts-stack@edf6e03 validationHelpers.ts:522-534,1099-1116,1435`; `Wallet.ts:697`; `signer/methods/acquireDirectCertificate.ts:23,47`; toolbox #291 | `test_direct_acquire_uppercase_outpoint_proves` |
| a direct acquire refuses a malformed outpoint with the validator's texts under `revocationOutpoint` and stores nothing | `ts-stack@edf6e03 validationHelpers.ts:306-324,1099-1116,1435`; toolbox #291 | `test_direct_acquire_refuses_malformed_outpoint` |
| an empty, overlong or unsafe `certificate.fields` name refuses after the privilege gate and ahead of `certificate.type`, stored row or not | `ts-stack@edf6e03 validationHelpers.ts:81-103,207-222,348-355,1232-1241,1477-1483`; `Wallet.ts:857`; toolbox #291 | `test_prove_certificate_fields_before_type` |
| the `certificate.fields` record bound, then its safe keys, precede the names | `ts-stack@edf6e03 validationHelpers.ts:67,81-103,1236-1237`; toolbox #291 | `test_prove_certificate_fields_record_bound` |
| trimmed Base64 and trimmed lowercase subject and signature arguments match canonical stored rows | `ts-stack@edf6e03 validationHelpers.ts:490,524,533,1483-1505`; `signer/methods/proveCertificate.ts:12-28`; toolbox #260 | `test_prove_certificate_normalized_args_match_row` |
| name bounds count UTF-8 bytes without trimming, reserved names reach the helper, and canonical high-S DER remains accepted | `ts-stack@edf6e03 validationHelpers.ts:348-355,536-541,1506-1509`; `Secp256k1Validation.ts:33-50`; `MasterCertificate.ts:348`; toolbox #260 | `test_prove_certificate_valid_arg_boundaries` |
| a verifier that is not a compressed public key refuses with the reference's argument text before the certificate lookup | `ts-stack@edf6e03 validationHelpers.ts:185-191,522-534,1509`; `signer/methods/proveCertificate.ts:28`; toolbox #249 | `test_prove_certificate_bad_verifier_refuses_before_lookup` |
| a certifier that is not a compressed public key refuses with the reference's argument text before the certificate lookup | `ts-stack@edf6e03 validationHelpers.ts:185-191,522-534,1490-1493`; `signer/methods/proveCertificate.ts:28`; toolbox #249 | `test_prove_certificate_bad_certifier_refuses_before_lookup` |
| an empty disclosure request with a bad verifier refuses by the same text, though its certificate is stored | `ts-stack@edf6e03 validationHelpers.ts:1506-1509`; toolbox #249 | `test_prove_certificate_empty_request_bad_verifier` |
| an empty disclosure request with a bad certifier refuses by the same text, though a certificate is stored under it | `ts-stack@edf6e03 validationHelpers.ts:1490-1493,1506-1508`; toolbox #249 | `test_prove_certificate_empty_request_bad_certifier` |
| the certifier is checked before the verifier | `ts-stack@edf6e03 validationHelpers.ts:1490-1493,1509`; toolbox #249 | `test_prove_certificate_certifier_before_verifier` |
| with SQLite, the stored certifier is not parsed: `certifier IN (?)` on an uncollated TEXT column matches the normalized argument byte for byte; a remote storage server decides its own collation | `ts-stack@edf6e03 signer/methods/proveCertificate.ts:12-33`; `MasterCertificate.ts:383-392,592-597`; toolbox #249 | `test_prove_certificate_stored_certifier_matches_args` |
| an uppercase certifier argument resolves a lowercase SQLite row | `ts-stack@edf6e03 validationHelpers.ts:533`; `signer/methods/proveCertificate.ts:16`; toolbox #249 | `test_prove_certificate_uppercase_certifier_resolves_lowercase_row` |
| a space-padded certifier argument resolves a lowercase SQLite row | `ts-stack@edf6e03 validationHelpers.ts:524`; `signer/methods/proveCertificate.ts:16`; toolbox #249 | `test_prove_certificate_space_padded_certifier_resolves_lowercase_row` |
| an uppercase verifier argument produces a keyring decryptable by the normalized key's wallet | `ts-stack@edf6e03 validationHelpers.ts:533,1509`; toolbox #249 | `test_prove_certificate_uppercase_verifier_uses_normalized_key` |
| a space-padded verifier argument produces a keyring decryptable by the normalized key's wallet | `ts-stack@edf6e03 validationHelpers.ts:524,1509`; toolbox #249 | `test_prove_certificate_space_padded_verifier_uses_normalized_key` |
| ECMAScript trimming accepts U+FEFF around either key argument | `ts-stack@edf6e03 validationHelpers.ts:524`; toolbox #249 | `test_prove_certificate_ecmascript_trim_accepts_feff` |
| ECMAScript trimming retains U+0085 around either key argument, which refuses with the reference's hexadecimal-string text | `ts-stack@edf6e03 validationHelpers.ts:524,527-528`; toolbox #249 | `test_prove_certificate_ecmascript_trim_rejects_0085` |
| equal and empty plaintext fields receive distinct 32-byte keys across fields and issuances | `ts-stack@edf6e03 MasterCertificate.ts:277-293`; toolbox #203 | `issuance_uses_fresh_keys_for_equal_and_empty_plaintexts` |

### The CWI key file (#560)

`CWIStyleWalletManager`'s key file holds one reference UMP token per
profile (`docs/design/ump-token-format.md`); the vectors are
`test_vectors/keys/ump-token-reference.json` (written by the reference
under Node) and `ump-token-rust.json` with the reference's reading of it
in `ump-token-rust.result.json`.

| invariant | charter | test |
|-----------|---------|------|
| a new profile's token carries a 32-byte OS-drawn `passwordSalt` distinct from the profile id, `umpVersion` 3 and `pbkdf2-sha512` at 7777; a wrong password is `AccessDenied` | `ts-stack@edf6e03 CWIStyleWalletManager.ts:1832-1876`; toolbox #560, #191 | `a_new_profile_carries_a_random_32_byte_salt_and_ump_version_3` |
| a v1 file (salted with the profile id) opens with its key unchanged; its unlock writes a token beside the kept v1 record (sibling, then rename); a later unlock the token opens drops v1, the file the token alone at a 32-byte salt | toolbox #560, #594 (a) | `a_v1_file_gains_a_token_and_a_later_unlock_that_opens_it_drops_v1` |
| a wrong password at the migrating unlock keeps the v1 record; the right one opens through v1 and re-seals the token on disk around the right root; the next right unlock drops v1 | toolbox #594 (ii) | `a_typo_at_the_migrating_unlock_is_resealed_on_disk_by_the_right_password` |
| a wrong password beside the v1 record re-seals the token on disk under it, the v1 record and the rest unchanged; the right one then opens through v1 | toolbox #594 (ii) | `a_wrong_password_beside_v1_reseals_the_token_and_changes_nothing_else` |
| a migrated file derives at its new salt alone: PBKDF2 at the profile id opens no blob and the clear pad yields no key; the new salt opens the token to the v1 primary key | toolbox #560 | `a_migrated_file_derives_at_its_new_salt_alone` |
| a failed unlock (no privileged key manager at either migration step, a wrong password on a token alone) leaves the file byte-identical | toolbox #560 | `a_failed_unlock_leaves_the_file_byte_identical` |
| a profile deleted or replaced while its unlock ran refuses the commit and writes nothing | toolbox #560 | `a_profile_replaced_or_deleted_during_its_unlock_refuses_the_commit` |
| an interrupted write's `<name>.tmp-<16 hex>` sibling is zeroed and removed at the next open | toolbox #560 | `opening_a_key_file_removes_a_stale_write_sibling` |
| one changed byte of a v3 token's salt refuses the right password | toolbox #560 | `one_changed_byte_of_a_v3_salt_refuses_the_password` |
| the records' key material is zeroed on drop | toolbox #560 | `the_records_key_material_is_zeroed_on_drop` |
| the token is the reference's binary layout, its v3 form re-serializing byte for byte; a token not on chain carries the null-txid placeholder outpoint, and the pbkdf2 params JSON is the reference's four keys | `ts-stack@edf6e03 CWIStyleWalletManager.ts:2648-2716`; toolbox #560 | `a_v3_token_round_trips_in_the_reference_layout` |
| the reader refuses what the reference's refuses: version, zero-length field, non-minimal varint, malformed or empty outpoint, unsafe KDF params | `ts-stack@edf6e03 CWIStyleWalletManager.ts:103-122,2721-2817`; toolbox #560 | `the_reference_bounds_refuse_what_its_reader_refuses` |
| a reference-written v3 token opens to its recorded root primary and privileged keys, recovery key and profile key | `ts-stack@edf6e03 CWIStyleWalletManager.ts:303-358,1805-1830`; toolbox #560 | `the_reference_written_v3_token_opens_to_its_recorded_root_keys` |
| a reference legacy token (no KDF metadata) opens at 7777 rounds and not at another count | `ts-stack@edf6e03 CWIStyleWalletManager.ts:83,319-328`; toolbox #560 | `the_reference_legacy_token_opens_at_7777_rounds` |
| a reference-written token opens through `switch_profile`, the pad read from the token | `ts-stack@edf6e03 CWIStyleWalletManager.ts:2267-2316`; toolbox #560 | `a_reference_written_token_opens_through_switch_profile` |
| the Rust-written vector the reference opened under Node, with no locator set, still opens in Rust | toolbox #560; `test_vectors/keys/ump-token-rust.result.json` | `the_rust_written_vector_still_opens_in_rust` |
| an argon2id token derives at its own parameters (Argon2id, version 0x13, the token's iterations, memoryKiB, parallelism and hashLength), as the reference's hash-wasm call | `ts-stack@edf6e03 CWIStyleWalletManager.ts:330-350`; toolbox #593 | `an_argon2id_token_opens_at_its_own_parameters` |
| a KDF parameter set outside the reference's `isValidKdfConfig` bounds is refused with the reference's text | `ts-stack@edf6e03 CWIStyleWalletManager.ts:88-122, :316`; toolbox #593 | `argon2id_outside_the_reference_bounds_is_refused_with_its_text` |

## 2. The writer and the pool

`StorageSqlx` (`src/storage/sqlx/storage_sqlx.rs`) holds two pools over one
SQLite file. `pool()` is the reader pool: ten connections, each
`PRAGMA query_only = ON`, so a write sent there fails with
`attempt to write a readonly database`. `writer()` is the writer pool: exactly
one connection; a single-statement write goes through `write_on(store)`, a
write transaction of its own.
`write_tx()` opens a write transaction on the writer with `BEGIN IMMEDIATE`
(`begin_immediate`): the write lock is taken before any read, so a
contender in another process waits `busy_timeout` instead of failing with
`SQLITE_BUSY_SNAPSHOT` (517), and a contender in this process waits for the one
writer connection. It is the only way this crate opens a transaction:
`clippy.toml` disallows `sqlx::Pool::begin`, `Pool::begin_with`,
`Connection::begin` and `Acquire::begin`, and CI runs clippy with
`-D warnings`.

Both waits share one ceiling, `STORE_BUSY_CEILING_MS` (5,000 ms): the writer
pool's `acquire_timeout` and SQLite's `busy_timeout`. Past it the call answers
`Error::StoreBusy` having written nothing: `WriterNotAcquired` at the acquire
site (`begin_immediate`, `acquire_writer`), `SqliteBusy { code }` for SQLite's
primary code 5 (517 included). A busy on a begin or a commit is `StoreBusy`;
any other failure there is `DatabaseError`. A reader-pool timeout stays the
plain SQLx error. Never a `StoreBusy` after a committed write: a write that
fails after the commit (the status write after a post, the retirement after a
broadcast abort) is logged and the call answers its success.

The Arcade SEEN, IN_BLOCK and MINED status paths all use
`mark_transaction_seen_on_network_by` in `storage_sqlx/monitor.rs`, a take
through the one take write (`competitor_proof::apply_take_on`): the
competitor lookup (`recorded_check_on`, on the writer's own connection, no
tracker asked), the request, the rows and the
provider's take record in one `write_tx()`: one writer acquisition and one
`busy_timeout` (#205), with rollback on a write error or cancellation
before commit, the record included. Previously the hint write's wait was
followed by the status write's wait, risking the Arcade webhook sender's 10 s
timeout with the default 5 s store timeout. MINED's later proof-ingest
transaction stays separate (#201): it checks the tracker outside the writer,
and a busy there can follow committed statuses; a delivery retry is
idempotent. CLI #249 retains the deadline for the whole callback.

Nothing awaits a service or a chain tracker while holding the writer or a
`write_tx`: ask the network, then write. The BEEF walk reads on a reader
connection and writes its read checks through the writer it is passed, never
with the writer held (one connection would wait on itself). The services and
the tracker hang on the store (`set_services`, `set_chain_tracker`) and are
asked before the lock (`create_action`'s pre-check, `internalize_action`'s
verification, the monitor's fetches).

One store per file per process. `StorageSqlx` is `Clone`: a clone is a second
handle over the same writer pool, reader pool, settings, tracker, services,
broadcast memory, in-flight reservations and task locks. A `Wallet` and a
`Monitor` get clones of one store. Two `StorageSqlx::open` over one file are
two stores whose writers meet in SQLite's busy handler and two reservation sets.

| invariant | charter | test |
|---|---|---|
| a write on `pool()` fails under `query_only` | `storage.md section 2 S9` (one writer per store) | `a_write_on_pool_fails_under_query_only` (`--test store_write_lock_tests`) |
| a deferred `BEGIN` that read before writing answers 517 after another commit | `storage.md section 2 S9` (the lock before the read) | `a_deferred_begin_that_read_first_answers_517_after_another_commit` (`--test store_write_lock_tests`) |
| the same shape through `write_tx` waits and both commit, across two stores | `storage.md section 2 S9` (the lock before the read) | `the_same_shape_through_write_tx_waits_and_both_commit_across_stores` (`--test store_write_lock_tests`) |
| two handles of one store queue on one writer and both commit | `storage.md section 2 S9` | `two_handles_of_one_store_queue_on_one_writer_and_both_commit` (`--test store_write_lock_tests`) |
| a store opened twice has two writers; a shared store one | `storage.md section 2 S9` | `a_store_opened_twice_has_two_writers_and_a_shared_store_one` (`--test store_write_lock_tests`) |
| a wallet and a monitor over one store share the writer | `storage.md section 2 S9` | `a_wallet_and_a_monitor_over_one_store_share_the_writer` |
| the writer not acquired within the ceiling is `StoreBusy` | `storage.md section 2 S9` (a typed busy that promises nothing was written) | `the_writer_not_acquired_within_the_ceiling_is_store_busy` (`--test store_write_lock_tests`) |
| Arcade SEEN status contention makes one writer acquisition (one busy wait, counted), returns typed busy and writes nothing (#44, #205) | `storage.md section 2 S9`; `wallet.md section 6` R8 | `seen_status_busy_waits_once_without_writes` |
| Arcade IN_BLOCK status contention makes one writer acquisition (one busy wait, counted), returns typed busy and writes nothing (#44, #205) | `storage.md section 2 S9`; `wallet.md section 6` R8 | `in_block_status_busy_waits_once_without_writes` |
| Arcade MINED status contention makes one writer acquisition (one busy wait, counted), returns typed busy and writes nothing (#44, #205) | `storage.md section 2 S9`; `wallet.md section 6` R8 | `mined_status_busy_waits_once_without_writes` |
| Arcade status updates and their hint commit once per callback | `storage.md section 2 S9` | `status_delivery_commits_statuses_and_hint_once` |
| cancellation during an Arcade status write leaves both statuses and the hint unchanged | `storage.md section 2 S9`; `wallet.md section 6` R8 | `cancelled_status_delivery_rolls_back_statuses_and_hint` |
| an Arcade transaction-status failure rolls back its request status too | `storage.md section 2 S9` | `seen_status_updates_roll_back_together` |
| a failure of the seen frame's take record rolls the lift back with it | `broadcaster.md section 1 B1`; toolbox #201 | `a_take_record_error_rolls_the_lift_back` |
| an Arcade MINED or IMMUTABLE proof-ingest busy keeps its type and skips the fetch fallback (#44, #201) | `storage.md section 2 S9`; `wallet.md section 6` R8 | `replayed_mined_inline_proof_keeps_store_busy_without_fetch`, `mined_inline_proof_busy_after_sending_status_commit_retries_idempotently` |
| a unique violation is not `StoreBusy` | `storage.md section 2 S9` | `a_unique_violation_is_not_store_busy` (`--test store_write_lock_tests`) |
| both pools keep their pragmas | `storage.md section 2 S9` | `both_pools_keep_the_pragmas` (`--test store_write_lock_tests`) |
| the door's busy answer is typed at the wallet | `wallet.md section 6` R8 | `create_action_on_a_busy_store_is_wallet_busy` |
| every other `begin` is banned (`clippy.toml`) | `storage.md section 2 S9` | (no test) |
| no service or tracker await while the writer or a `write_tx` is held | `storage.md section 2 S9` | (no test) |
| SQL stays in `src/storage/sqlx/` | (no charter; #56) | `sql_stays_in_storage_sqlx` |

## 3. The services ladders

`Services` (`src/services/services.rs`) asks the explorers (WhatsOnChain,
BananaBlocks, Bitails) as couriers and the header service (chaintracks, then
BHS) for headers. The rules are the owner's word of 2026-10-22 (bsv-wallet-cli
#50) and Rule 28; the fixtures under `tests/fixtures/data/ladders/` replay each
ladder's scenes (`ladder_fixtures_replay`, a lib test: `tests/fixtures/ladders.rs`
is included by `src/services/ladder_fixtures_tests.rs` through `#[path]`, not
declared in `tests/fixtures/main.rs`, so it runs under
`cargo test --lib ladder_fixtures` and not under the `fixtures` integration
binary). A replay that differs prints the ladder's call history and the
requests per provider, and a fault at the client's deadline followed by an
unscripted rung reads as a runner stall, not a verdict
(`tests/fixtures/ladder_stall.rs`, #194). The replay takes a mock server's
lock, which a delayed answer holds while it sleeps, only on a blocking thread,
so a scene after a delayed answer never blocks a runtime worker
(`tests/fixtures/ladder_lock.rs`, #292).

**The verdict rules.** A negative needs two clean answers: `get_utxo_status`
returns "not in the unspent set" only when `UTXO_NEGATIVE_PROVIDERS` (two)
explorers each say so, and "unspent" (a negative too: "no spender") only when
`UTXO_POSITIVE_PROVIDERS` (two) each say so. The start rotates one explorer on
per call; the ladder keeps asking until two agree or no rung is left. A fault
(a 429, a timeout, a 5xx, a malformed body, a BananaBlocks output whose script
is not the asked one, a rung closed by an earlier 429) is "could not look": it
moves the question to the next rung in the same call. One retry round, after a
two second pause, re-asks only a transient fault (`FaultKind::Transient`: a
5xx, a 408, a timeout, a transport failure); a deterministic fault would come
back the same and a rate-limited rung is closed. Anything else (an outage, one
unspent beside one not listed, a lone answer) is `status: "error"` with
`is_utxo: None`: could not look, never "nothing there". BananaBlocks answers an
outpoint only: for a script's question it is neither asked nor counted.
`get_raw_tx` is "not found" only when every explorer says no such
transaction; one fault makes the absence unknown (`could_not_look`).
`get_status_for_txids` is `unknown` only when every configured source
answered that it does not know the transaction; one that holds it makes it
`known`, and one that could not look makes it could-not-look. With every
source answering and none placing it, Arcade's orphan word makes it `orphan`:
held, so nothing is retired or ended on it, and not on the network, so nothing
is raised; an offer may be made.

**The spender words (#96).** `is_utxo` binds, then proves (`spend_evidence`):
a provider names the spender (WhatsOnChain's spent route, BananaBlocks' txo
route, each the other's fallback); the named transaction's bytes, fetched by
`get_raw_tx` and bound to the txid, must have an input naming the outpoint;
`get_merkle_path` then gives a path only after its root met the header
service's header. The verdicts: `Spent` (bound and proven), `SpentHint` (bound,
no proof held, or two explorers agreeing not unspent), `UnspentHint` (two
unspent answers and no spender), `Unknown` otherwise. A spender named whose
bytes could not be read or do not spend the outpoint is `Unreadable`: `Unknown`
for the whole question, whatever the unspent sets say, so a host holds the coin
and asks again. A spender its bytes bind stands on one provider, even against
two unspent answers. `is_utxo_with_spender` returns the bound name beside the
verdict (`BoundSpender { txid, confirmed }`).

**The `RateGate` and its clock** (`src/services/providers/pace.rs`). A provider
never sleeps on a 429. It is `Error::RateLimited` at once, carrying
the Retry-After seconds (delta-seconds or an HTTP date; the provider's default
when absent: one second for WhatsOnChain and Bitails, sixty for BananaBlocks;
held to `MAX_RETRY_AFTER_SECS`, 600), and the rung is closed until it passes: a
call inside the window is the same fault without a request. BananaBlocks also
paces itself with a token bucket (`BANANABLOCKS_PER_MINUTE`, 60: a burst of 30
refilled at 0.5 a second, so 60 in the opening minute and 30 a minute
sustained); an empty bucket is the fault too. WhatsOnChain with no API key
sends at most three requests a second: its gate gives each its turn
(`RateGate::turn`, three in any 1.1 s, first come first served), a call waits
for its turn up to three seconds, and one further away is the fault at once,
without a request; a keyed provider has no pace. A gate is the process's, not a
`Services`'s: `RateGate::shared` hands every provider built for one host key
the same gate, so several `Services` in one process spend one budget and a 429
one of them met closes the rung for all. The gate reads now from its `Clock`:
the wall clock in production, an instant held still in a test
(`RateGate::with_clock`), so a replay's calls land at one instant of the gate's
time. The fixture host returns that controlled clock with its services. The
status scene's boundary test advances it to 999 ms and then 1000 ms: the
WhatsOnChain rung stays closed before its one-second default deadline and
opens at the deadline, without sleeping or changing the recorded fixture.
Every ladder records a rate limit in its call history as `RATE_LIMITED`, apart
from every other fault.

**The header ladder.** `get_height` and `get_chain_tip_header` read chaintracks,
then BHS, never an explorer; with none reachable the answer is an error, never
an explorer's number. `hash_to_header` reads the header service; with the
header service down it answers an error naming the setting and asks no
explorer, unless `ServicesOptions::break_glass_explorer_headers` is set (off by
default): then it asks WhatsOnChain and Bitails, each the other's fallback, and
binds the answer to the hash. The default tracker never takes an explorer's
root.

**The proof ladder.** `get_merkle_path` fetches nothing with no header service
configured: the answer is `merkle_path: None` with a note, never an unchecked
proof and never "not mined". A served path must resolve its header (else it is
dropped and the next rung asked) and its computed root must meet the tracker at
that height: a definite false is `NOTE_REFUTED` (a refutation, retained for the
re-prove) and the next rung is asked; a tracker error is a fault. Every
per-provider verdict rides in the answer's notes.

**The broadcast ladder.** Arcade mode (`ServicesOptions::arcade_v2`) is the
default: the named broadcasters are Arcade, then the Bitails and WhatsOnChain
fallbacks, and no classic ARC provider is built (the owner's word of
2026-10-27, "arc is just deprecated, arcade is the standard", #317). The
defaults name no Arcade endpoint, so options without one refuse at
construction with a text naming `ServicesOptions::with_arcade`. Classic mode,
set only by the deprecated `ServicesOptions::with_classic_arc` for the CLI's
hermetic stub until it speaks Arcade, names TAAL ARC, GorillaPool ARC when
configured, Bitails and WhatsOnChain. `post_beef` submits to every named broadcaster in
parallel by default (`PostBeefMode::PromiseAll`, B3), retaining named transport
faults alongside answers. Explicit `UntilSuccess` keeps the ordered path and
its broadcast memory (`broadcast_seen`); the public post door records every
instance's result on the request. What comes back is classified
(`classify_broadcast_results`) and handed to the store as a hint: an acceptance
moves the request to `unmined` and the transaction to `unproven`; every other
word (a refusal, a 465, a double-spend word named or not, an orphan-mempool
hold, a transient word, no broadcaster reached) is written on the request's
history, the request stays `unsent` for the next offer by the schedule
(`services::cadence::next_act`: an hour, doubling, capped at a day; the hold of
a received payment nobody took ends at its eighth offer), and
a competitor the word names is queued for a proof ask. Only a competitor's
proof checked against our headers writes `doubleSpend`.

| invariant | charter | test |
|---|---|---|
| unit-test and `bench-support` HTTP requests from services cannot leave loopback (#182); destinations and redirect hops are checked before execution | Rule 28; lane rule 10 | `default_post_modes_never_leave_loopback` |
| a client built under the loopback table answers from the test's rows with no socket at any host, an unmatched request reads the socket's send fault, a client built outside keeps #182, and the texts a host sees are the socket transport's for the same answer (#683) | Rule 28; lane rule 10; the CLI's #526 | `the_bitails_rung_answers_after_two_send_faults`; `a_client_built_outside_the_table_keeps_the_check`; `a_raw_tx_every_rung_500_reads_the_same`; `the_socket_faults_are_one_text_and_the_table_gives_it` |
| a host's tests reach the loopback table through `benchmark_support` with the library compiled as an external dependency, and the production ladders at their production hosts answer from it (#683) | Rule 28; the CLI's #526 | `a_host_answers_the_explorer_rungs_from_its_table` (`--test loopback_table_tests`) |
| the lookup resolver's requests cannot leave loopback under test and `bench-support` (#248) | Rule 28; lane rule 10 | `lookup_clients_refuse_non_loopback_before_transport` |
| certificate issuance and unauthenticated storage requests stay on loopback (#248); authenticated storage checks its configured peer URL before every SDK send (#263), under test and `bench-support` | Rule 28; lane rule 10 | `issuance_client_refuses_non_loopback_before_transport`; `storage_client_refuses_non_loopback_before_transport`; `authenticated_storage_client_refuses_non_loopback_before_transport`; `authenticated_storage_client_peer_accessor_refuses_non_loopback`; `authenticated_storage_client_accepts_loopback_handshake` (storage requires `--features remote`; integration requires `sqlite,remote,bench-support`) |
| Arcade mode names Arcade, Bitails and WhatsOnChain and no classic ARC; classic mode keeps TAAL, GorillaPool, Bitails, WhatsOnChain (#317) | the owner's word of 2026-10-27 (#317: Arcade is the standard, ARC deprecated), which supersedes `broadcaster.md` B3's default ladder in Arcade mode; classic mode keeps B3 | `arcade_mode_post_ladder_is_arcade_bitails_whatsonchain`, `arcade_mode_broadcaster_statuses_carry_no_classic_row`, `classic_mode_post_ladder_is_unchanged` |
| Arcade is the default mode: `default()` and `mainnet()` name the crate's public `ARCADE_V2_MAINNET`; `testnet()` names none (no Arcade testnet constant) and, like an `arc_url` a caller emptied, refuses at construction naming `with_arcade`; GorillaPool defaults to none; classic ARC only behind the deprecated `with_classic_arc` (#317) | the owner's word of 2026-10-27 (#317: "arc is just deprecated, arcade is the standard"); the default endpoint is the keeper's reading on PR #342, the reference defaulting its broadcaster to a hosted endpoint (`DefaultBroadcaster.ts:8-9`); the refusal is the port's own | `mainnet_alone_builds_the_arcade_ladder_at_the_public_endpoint`, `an_arc_url_emptied_by_the_caller_refuses_construction`, `testnet_names_no_arcade_endpoint_and_refuses`, `the_deprecated_classic_knob_builds_the_classic_ladder`, `gorillapool_defaults_to_none` |
| a negative needs two of the three explorers | `wallet.md section 2` (from an explorer: a hint); Rule 28 | `a_negative_needs_two_of_the_three` |
| a lone unspent is never the answer | `wallet.md section 2` | `a_lone_unspent_is_never_the_answer` |
| one negative and two faults is could not look | `tracker.md section 2` (fail closed) | `one_negative_and_two_faults_is_could_not_look` |
| an outage is could not look, never spent | `tracker.md section 2` | `an_outage_is_could_not_look_never_spent` |
| a raw-tx fault is not erased by the others' not found | `tracker.md section 2` | `a_raw_tx_fault_is_not_erased_by_the_other_explorers_not_found` |
| a raw-tx both explorers lack is not found | `tracker.md section 2` | `a_raw_tx_both_explorers_lack_is_not_found` |
| a fault is transient only for an outage; the retry round asks nothing else | `tracker.md section 2` | `a_fault_is_transient_only_for_an_outage` |
| a 429 is not asked again in the retry round | `tracker.md section 2` | `a_bitails_429_is_not_asked_again_in_the_retry_round` |
| BananaBlocks is not asked a script's question | `tracker.md section 2` | `bananablocks_is_not_asked_a_scripts_question` |
| `is_utxo` is the spender verdict in the scenes of #96 | `wallet.md section 2` (a stranger's spend is a chain fact only by its proof) | `is_utxo_is_the_spender_verdict_in_the_scenes_of_96` |
| a named spender whose bytes fault answers unknown | `wallet.md section 2` | `a_named_spender_whose_bytes_fault_answers_unknown` |
| a named spender whose bytes spend another outpoint answers unknown | `wallet.md section 2` | `a_named_spender_whose_bytes_spend_another_outpoint_answers_unknown` |
| a named spender without a proof is not a spend | `wallet.md section 2`; `storage.md section 2 S3` | `a_named_spender_without_a_proof_is_not_a_spend` |
| a proven spend answers its spender confirmed | `storage.md section 2 S3` | `a_proven_spend_answers_its_spender_confirmed` |
| a header-service fault names the bound spender unconfirmed | `tracker.md section 2` (fail closed) | `a_header_service_fault_names_the_bound_spender_unconfirmed` |
| no site names an explorer's unspent as a verdict | `wallet.md section 2` | `no_site_names_an_explorers_unspent_as_a_verdict` (`--test rule_28_unspent_hint_tests`) |
| WhatsOnChain gets at most three keyless requests in any one second, a pass of the unfail task and a door's own read together | (no charter; #927) | `a_pass_sends_whatsonchain_at_most_three_requests_a_second` |
| a door that builds a BEEF asks for the proofs of ancestors it holds for one second at most, and for each once in 90 seconds | (no charter; #927) | `a_door_does_not_queue_for_proofs_beside_a_pass` |
| the ancestors that second did not reach are asked about first in the next interval, the longest waiting first | (no charter; #927) | `a_walks_asks_take_turns_across_intervals` |
| so are those a walk's budget of eight asks left out | (no charter; #927) | `those_the_budget_leaves_out_go_first_in_the_next_interval` |
| a 429 closes the rung for its Retry-After and is the fault returned | `wallet.md section 4` (the re-ask is the tracker's, never a sleep) | `a_429_closes_the_rung_for_its_retry_after` |
| a 429 without Retry-After uses the default; huge values are held | `wallet.md section 4` | `a_429_without_retry_after_uses_the_default_and_huge_values_are_held` |
| a 429 is a fault at once and the rung is skipped until Retry-After | `wallet.md section 4` | `a_429_is_a_fault_at_once_and_the_rung_is_skipped_until_retry_after` |
| the bucket lets at most its budget through in any minute | (no charter; the owner's word of 2026-10-22) | `the_bucket_lets_at_most_its_budget_through_in_any_minute` |
| providers for one base share one gate | (no charter; the owner's word of 2026-10-22) | `providers_for_one_base_share_one_gate` |
| a held clock keeps the default window closed; the default clock is the wall clock | (no charter; #53) | `the_default_clock_is_the_wall_clock` |
| `get_height` is the header service's tip and asks no explorer | `wallet.md section 6` (the header service is the one headers machine) | `get_height_is_the_header_services_tip_and_asks_no_explorer` |
| `hash_to_header` with the header service down and the setting off asks no explorer; the error names the setting | `wallet.md section 6` | `hash_to_header_asks_no_explorer_when_the_header_service_fails` |
| the tracker holds no explorer unless `break_glass_explorer_headers` is set, and the default is off | `wallet.md section 6` | `the_tracker_holds_no_explorer_unless_break_glass_is_set` |
| the default tracker never takes an explorer's root | `tracker.md section 2` | `the_default_tracker_never_takes_an_explorers_root` |
| no proof is fetched from an explorer without a header service | `tracker.md section 2` | `no_proof_is_fetched_from_an_explorer_without_a_header_service` |
| a served path the tracker refuted is a refutation, not a proof | `tracker.md section 4` (`proofFailed`) | `a_served_path_the_tracker_refuted_is_a_refutation_not_a_proof` |
| absent is every status source's clean answer, and any source that holds the transaction ends the question | `broadcaster.md section 1 B1` | `test_the_status_verdict_is_the_rule_over_all_81_rows_from_both_starts`, `tests/absent_tests.rs` |
| every rejection code is a hint that keeps the word | `broadcaster.md section 1 B5` | `every_rejection_code_is_a_hint_that_keeps_the_word` |
| a 465 naming a competitor without its proof writes no word and queues it | `broadcaster.md section 1 B5`; `tracker.md section 1` (`conflicted`) | `a_465_naming_a_competitor_without_its_proof_writes_no_word_and_queues_it` |
| a 465 naming a competitor whose proof meets our header writes `doubleSpend` | `tracker.md section 1` (`conflicted`) | `a_465_naming_a_competitor_whose_proof_meets_our_header_writes_the_double_spend_word` |
| a double-spend word naming no competitor writes no word and schedules the re-ask | `tracker.md section 2` | `a_double_spend_word_naming_no_competitor_writes_no_word_and_schedules_the_reask` |
| a refusal from every source is still a hint | `broadcaster.md section 1 B3` (instances never vote) | `a_refusal_from_every_source_is_still_a_hint` |
| the broadcasters, when none answers, are left alone for one to sixty-four minutes, doubling | `wallet.md section 4` (the age re-ask on the host's clock) | `the_cadence_is_one_to_sixty_four_minutes_doubling` (`--test rule_28_cadence_tests`) |
| the sticky provider never moves ahead of a configured Arcade | (no charter) | `sticky_never_moves_ahead_of_a_configured_arcade` |
| every ladder scene under `tests/fixtures/data/ladders/` replays from its fixture | (no charter; #53) | `ladder_fixtures_replay` (a lib test, included from `src/services/ladder_fixtures_tests.rs`; not in the `fixtures` integration binary) |
| the status scene's 429 without Retry-After closes the rung at 999 ms and reopens it at 1000 ms on a controlled clock | (no charter window; #194, WhatsOnChain's one-second default) | `ladder_status_429_without_retry_after_uses_the_controlled_clock` |
| a ladder replay that differs prints the call history and the requests per provider | (no charter; #194) | `ladder_fixtures_a_mismatch_prints_the_call_history` |
| a late second answer (WhatsOnChain 429, Bitails 200, then Bitails past the client's deadline) falls to the unscripted rung and reads as a runner stall, not a ladder verdict | (no charter; #194) | `ladder_fixtures_a_late_second_answer_reads_as_a_runner_stall` |
| the replay of every fixture on the default workers takes no mock server's lock and disposes no server on a runtime worker, and the servers created equal the servers disposed: no worker waits on a server's lock behind a sleeping answer (the late fault's timing is a diagnostic, not the assertion, since #410) | (no charter; #292) | `ladder_fixtures_server_locks_and_disposals_stay_off_runtime_workers` |
| a service answer is built only by services | (no charter; #56) | `service_answers_are_only_built_by_services` |
| provider requests stay in providers | (no charter; #56) | `provider_requests_stay_in_providers` |

## 4. The proof path

A proof is checked against the header service before anything is stored.
Every delivery path meets one funnel, `StorageSqlx::ingest_merkle_proof`
(`src/storage/sqlx/storage_sqlx.rs`): the polling task
(`synchronize_transaction_statuses` through `get_merkle_path`), an Arcade or
ARC MINED webhook carrying `merklePath`, an SSE MINED frame with its inline
BUMP (`ingest_push_proof`), a relay drain, and the reorg task's re-prove.
`internalize_action`'s own BUMP claim passes the same check
(`validate_bump_claim`). The steps:

1. Parse the BUMP and compute its root for the txid (`InvalidProof` otherwise).
2. Ask the store's tracker `is_valid_root_for_height(root, height)`. No tracker
   wired: `TrackerUnavailable`, nothing stored, no attempt counted. A definite
   false: `InvalidMerkleRoot`, nothing stored. A tracker error:
   `TrackerError`, nothing stored, asked again later.
3. The gate: `max_acceptable_proof_height`, one row of `monitor_state` every
   process on the file reads, set by the header task once a header stayed the
   tip for a full cycle. Zero is closed. A proof above the gate is
   `DeferredAboveProcessedHeight`: not stored, never an attempt, re-presented
   once the header has aged. This is what keeps an orphan's proof out of
   `proven_txs`.
4. One transaction: `INSERT OR IGNORE INTO proven_txs` with the raw bytes from
   the request or the transaction row, the `proof_root_checks` record (the row
   is a checked row), the request and the transaction `completed`.

`synchronize_transaction_statuses` asks a queued competitor's proof before the
wallet's own requests (a competitor's checked proof is the one evidence for
`doubleSpend`), then adopts proof-less transactions that have no request
(`adopt_unproven_transactions`, at most `ADOPT_UNPROVEN_TX_LIMIT` a pass), then
asks the courier for every `unmined`, `unknown`, `callback`, `sending` and
`unconfirmed` request. Every pass that finds no proof is an attempt; past
`PROOF_ATTEMPTS_LIMIT_MAIN` (144 on mainnet, 100 elsewhere, the reference's testnet limit, #481) the count writes no
word and the request is asked again every pass.

A `proven_txs` row with no `proof_root_checks` record (written before migration
005, or merged by sync) is checked once when a BEEF read needs it and demoted
when the tracker refutes it; a checked row is demoted only by the reorg and
review tasks, when a local header read finds its root gone.

Demotion (`demote_stale_proof_on`) is the funnel in reverse, in one
transaction: the request back to `unmined` (attempts 0, no proof link;
re-created with the proof row's bytes when the purge had deleted it), every
linked transaction back to `unproven` (still spendable, still listed:
"confirming"), the terminal `mined` broadcast memory forgotten, the
`proven_txs` row deleted last. No input is released, nothing is failed.

| invariant | charter | test |
|---|---|---|
| a proof stored through the funnel is a checked row | `tracker.md section 2` (only headers and proofs are evidence) | `a_proof_stored_through_the_funnel_is_a_checked_row` |
| a trackerless store refuses a BUMP and the row stays `unproven` | `tracker.md section 2` (fail closed) | `a_trackerless_storage_refuses_a_bump_and_the_row_stays_unproven` |
| a closed gate defers every proof | `wallet.md section 2` (the host's depth); `tracker.md section 3` (no new `mined` until the tip is fresh) | `a_closed_gate_defers_every_proof` |
| the gate is closed until the second observation of a tip | `tracker.md section 2` | `the_gate_is_closed_until_the_second_observation` |
| a header is processed only after a full cycle as tip | `tracker.md section 2` | `a_header_is_processed_only_after_a_full_cycle_as_tip` |
| a tracker outage keeps the stored BUMP and mutates nothing | `tracker.md section 4` (`recheck`: a header the service cannot answer is re-read later) | `a_tracker_outage_keeps_the_stored_bump_and_mutates_nothing` |
| an unchecked stored proof is demoted on read when its root is not active | `wallet.md section 2` (a stored proof is re-read by the guard, never trusted by age) | `an_unchecked_stored_proof_is_demoted_on_read_when_its_root_is_not_active` |
| an unchecked stored proof is kept when no tracker can decide | `tracker.md section 4` (`recheck`) | `an_unchecked_stored_proof_is_kept_when_no_tracker_can_decide` |
| the BEEF walk skips a refuted stored BUMP and demotes nothing | `wallet.md section 12` 7c | `the_beef_walk_skips_a_refuted_stored_bump_and_demotes_nothing` |
| break-glass asks the explorer only when the header service is down | `wallet.md section 6` | `break_glass_asks_the_explorer_only_when_the_header_service_is_down` |
| the root read decides stale; an unknown never does | `tracker.md section 1` (`stale`); ruling 5 | `ruling_5_the_root_read_decides_stale_and_an_unknown_never_does` |
| a proof whose root the active header still carries moves nothing | `tracker.md section 4` (a word whose root stands keeps its word) | `a_proof_whose_root_the_active_header_still_carries_moves_nothing` (`--test reorg_tests`) |
| demotion is one transaction | `storage.md section 2 S9` | `demotion_is_one_transaction` |
| demotion reverts to the pre-proof state and keeps the coins visible | `wallet.md section 12` 7b | `demoting_a_stale_proof_reverts_to_the_pre_proof_state_and_keeps_the_coins_visible` |
| a checked replacement proof for another block replaces the stored anchor | `tracker.md section 4` (`Reask.reorg`) | `a_validated_proof_for_a_different_block_replaces_the_stored_anchor` |
| a provider error does not hold a proof whose root moved | `tracker.md section 2` | `a_provider_error_does_not_hold_a_proof_whose_root_moved` (`--test reorg_tests`) |
| an unreadable header never demotes | `tracker.md section 4` (no header: the word stands with `recheck`) | `an_unreadable_header_never_demotes` (`--test reorg_tests`) |
| the courier's word announces only on unknown (7d) | `wallet.md section 12` 7d | `ruling_7d_step_4_the_courier_word_announces_only_on_unknown` |
| a never-held, never-mined request is counted past the limit and never written off | `wallet.md section 4` (#66: no count writes a word) | `a_never_held_never_mined_req_is_counted_past_the_limit_and_never_written_off` |
| a request the status sources hold is not failed past the limit | `wallet.md section 4` | `a_req_the_status_sources_hold_is_not_failed_past_the_limit` |
| a checked competitor proof retires the lineage | `wallet.md section 12`, the lineage rule | `a_checked_competitor_proof_retires_the_lineage` |
| a checked competitor proof outranks a known word | `wallet.md section 12`, the lineage rule (#42) | `a_checked_competitor_proof_outranks_a_known_word` |
| a `spent-proven` verdict stays through every later retire of an ancestor (a second competitor's proof, an undelivered retire, a poisoned root): the coin stays withheld and is not asked again | `wallet.md section 12`, the lineage rule | `a_spent_proven_verdict_stays_through_every_later_retire` |
| the locked-input schedule writes no weaker verdict over `spent-proven` | `wallet.md section 12`, the lineage rule | `the_schedule_keeps_a_spent_proven_verdict_over_a_weaker_one` |
| the descendants' walk keeps a row ended on a checked double spend, its verdicts and its request's word | `wallet.md section 12`, the lineage rule | `the_walk_keeps_a_descendant_ended_on_a_checked_double_spend` |
| a competitor's checked proof walks the descendants of every row it ends, a received row's own child included | `wallet.md section 12`, the lineage rule | `a_checked_proof_walks_the_descendants_of_every_ended_row` |
| the proof task asks for a competitor and retires the request once, however many rows of the txid | `wallet.md section 12`, the lineage rule | `the_ask_retires_once_a_request` |
| a coin a proven competitor spent is lost, whatever an explorer says | `wallet.md section 5` (competitor `c`, proof `p`: `lost(c)`) | `a_coin_a_proven_competitor_spent_is_lost_whatever_an_explorer_says` |
| adoption never touches a transaction that already has a request | (no charter) | `adoption_never_touches_a_tx_that_already_has_a_req` (`--test monitor_tests`) |
| the crate carries no header store of its own | `wallet.md section 6` | `the_crate_carries_no_header_store_of_its_own` (`--test rule_28_header_store_tests`) |

## 5. The monitor

`Monitor<S, V>` (`src/monitor/daemon.rs`) spawns one tokio task per enabled
`TaskConfig` (`src/monitor/config.rs`): `setup()` once, then `run()` every
`interval`, the opening run delayed by one interval unless `start_immediately`.
Before each run the task takes the store's task lock
(`try_acquire_task_lock`, TTL twice the interval, in memory per store) and
skips the run when another instance holds it. A `Monitor` holds a clone of the
wallet's store, so its writes queue on the same writer. The fifteen tasks, from
`src/monitor/tasks/`:

| task | interval | reads | may write |
|---|---|---|---|
| `clock` | 1 s | the wall clock | nothing |
| `new_header` | 60 s | the header service's tip (height and hash), never a courier | `monitor_state`: the ring of recent tips and the proof gate (`set_max_acceptable_proof_height`) once a header stayed the tip a full cycle; a remembered hash the service no longer carries is queued for the reorg task |
| `reorg` | 60 s | queued deactivated headers aged ten minutes (`REORG_PROCESS_DELAY_SECS`), the stored anchors citing them, one local header read per height | a moved root replaced from a checked provider proof, or demoted (`demote_stale_proof`), at most `REPROVES_PER_PASS` (4) a pass; a header unreadable three times (`MAX_RETRY_COUNT`) is dropped |
| `review_proven_txs` | 10 min | the anchors in the last `REVIEW_HEIGHTS` (12) heights below the gate, one canonical header per height | an empty stored block hash filled when its root is canonical; a moved anchor re-proved or demoted, a few a pass |
| `check_for_proofs` | 60 s (runs on the header flag, when a re-ask is due, or on a two hour fallback) | the requests owed a proof, the courier | the funnel (section 4): `proven_txs`, `proof_root_checks`, request and transaction `completed`; attempts on the request; adoption of proof-less transactions; a payment a broadcaster took is asked after by the schedule (`next_act`), and offered again where every status source answered that it does not know it (`storage_sqlx/reasks.rs`, #943) |
| `arcade_events` | 60 s health cadence; the SSE stream is persistent | Arcade's status frames on the wallet's own stream | SEEN words: request `unmined`, transaction `unproven`; MINED with an inline BUMP through the funnel; a busy returns as `StoreBusy`, other missed ingests raise the proof flag; REJECTED and DOUBLE_SPEND_ATTEMPTED recorded as hints, the named competitors queued; every word kept on the record of what each service said of the payment; `reorg_unmined` raises the flag and changes nothing |
| `send_waiting` | 5 min (minimum age 30 s; a local try-lock beside the task lock) | `unsent` and `sending` requests due by the schedule, their stored bytes | the BEEF rebuilt and posted; an acceptance: request `unmined`, transaction `unproven`; every other word a hint on the history, the request left `unsent`, a competitor queued; a received payment whose eighth offer nobody took: transaction `failed`, request `invalid` (`storage_sqlx/offers.rs`, #943); stored bytes that are no transaction, or another's, with no right copy held: ended by `retire_undeliverable_txid`, and told |
| `fail_abandoned` | 5 min (timeout 5 min) | `unsigned` and `unprocessed` outgoing transactions older than the timeout | `abort_action` on each: inputs released, status `failed` |
| `unfail` | 10 min | `failed` transactions whose request is `invalid` or `doubleSpend` (hourly backoff), and `unfail` requests; the courier | a transaction the network knows: request `unmined`, transaction `unproven`; an `unfail` request with no proof back to `invalid`; a provider error holds it |
| `check_no_sends` | 24 h, by its last run kept in the store (`monitor_state`, `claim_task_run`); an hour after a run in which no provider answered or the headers could not be asked (a proof they refute is an answer); after a start, five minutes at the soonest | `nosend` requests (a payment no post has carried), the courier, one proof asked of each | a proof found goes through the funnel (`ingest_push_proof`): the request and every row of the txid `completed`, a `failed` one included, and a later payment on its way that spends a coin of it `failed`, one with a checked proof of its own included (#942) |
| `review_status` | 15 min | transactions beside their requests; the outputs of failed creators | check 1: a transaction a broadcaster may have taken (`unproven`, `sending`, `completed`) whose request is `invalid` is `failed` when it is outgoing (the request's word ends the rows of the user whose word it is; one never broadcast keeps its own), a received one only on evidence against its transaction (a stored competitor whose proof this store checked, or whose unrecorded proof the tracker, asked before the write, confirmed; where the tracker could not answer or refuted it the payment stands and the next review asks again; or a `spent-proven` check at an input outpoint, unless its recorded spender is the transaction itself or none is on record and the transaction holds a checked proof; `word_scope.rs`), and every `spendable` output of a `failed` creator with no request that could still reconcile is voided each pass, `spent_by` kept (#175); check 2: a `completed` request's transaction is `completed`; the descendants of a failed root whose request is `invalid` or `doubleSpend` with no chain evidence retired (check 4) |
| `purge` | 1 h | aged rows (default 30 days) | ended requests deleted where every row of their transaction is `completed`, or there is none, and the `unfail` task does not ask about them; `raw_tx` and `input_beef` cleared from completed ones; each only where the proof row holds bytes that hash to the txid (`last_copy.rs`) |
| `compact_beef` | 15 min | completed requests' `input_beef` blobs | the blobs compacted: a proven ancestor replaced by its checked BUMP, never an unchecked one |
| `sync_when_idle` | 60 s | the wallet's activity clock | nothing in this crate (a hook for the host's sync) |
| `monitor_call_history` | 12 min | the services' call history (reset on read) | nothing; the history is logged |

Every write above goes through `MonitorStorage` on the one writer; every fetch
is made before the write, never under it. The daemon's `run_once` runs each
task once for a one-shot process.

| invariant | charter | test |
|---|---|---|
| an unreadable tip observes nothing | `tracker.md section 2` (fail closed) | `an_unreadable_tip_observes_nothing` |
| a tip decrease is an old header, never a reorg | `tracker.md section 3` (a reorg is the header service's) | `a_tip_decrease_is_an_old_header_and_changes_nothing` |
| a same-height hash change queues the old hash; the replacement is processed later | `tracker.md section 4` (a reorg: a local header read) | `a_same_height_hash_change_queues_the_old_hash_and_the_replacement_is_processed_later` |
| a replaced previous tip under a new tip is deactivated by the ring walk | `tracker.md section 4` | `a_replaced_previous_tip_under_a_new_tip_is_deactivated_by_the_ring_walk` |
| the header task's state survives a new task instance | (no charter) | `the_tracker_state_survives_a_new_task_instance` |
| an unreadable header is processed three times, then dropped | `tracker.md section 4` (`recheck`) | `an_unreadable_header_is_processed_three_times_then_dropped` (`--test reorg_tests`) |
| a closed gate audits nothing; an open gate finds the stale row | `tracker.md section 2` | `a_closed_gate_audits_nothing_and_an_open_gate_finds_the_stale_row` |
| an Arcade double-spend or rejected event is a hint | `broadcaster.md section 1 B1`, B5 | `an_arcade_double_spend_or_rejected_event_is_a_hint` |
| seven transient words keep the transaction announced with a scheduled re-ask | `broadcaster.md section 1 B4` (a) | `seven_transient_words_keep_the_transaction_announced_with_a_scheduled_reask` (`--test monitor_tests`) |
| an orphan-mempool word never releases inputs, whatever the attempt count | `wallet.md section 2` (from a broadcaster; from a count) | `orphan_mempool_never_releases_inputs_whatever_the_attempt_count` (`--test monitor_tests`) |
| `send_waiting` posts nothing over a failed parent | `wallet.md section 12`, the lineage rule | `send_waiting_posts_nothing_over_a_failed_parent` |
| `fail_abandoned` never retires an announced transaction | `broadcaster.md section 1 B4` (d); `tracker.md section 1` (`abandoned`) | `fail_abandoned_never_retires_an_announced_transaction` (`--test monitor_tests`) |
| an explicit `unfail` holds on a provider error | `tracker.md section 2` (fail closed) | `explicit_unfail_holds_on_provider_error` |
| `review_status` leaves the descendants of a failed root that have chain evidence | `wallet.md section 12`, the lineage rule | `review_status_leaves_the_descendants_of_a_failed_root_with_chain_evidence` |
| `review_status` completes a transaction whose request completed | `wallet.md section 5` (a proof `p` of `t`: `mined`) | `test_review_status_syncs_completed_proof` (`--test review_status_tests`) |
| a `sending` transaction's change is excluded from selection under the delayed rule | `wallet.md section 2` (the host's rule for `made` change) | `test_sending_tx_change_outputs_excluded_from_utxo_selection` (`--test review_status_tests`) |
| purge leaves the last copy of a transaction's bytes, and all that sits on the request of a payment that ended | (no charter; #1000) | `no_purge_removes_the_last_copy_of_a_transactions_bytes`, `both_purges_leave_the_request_of_an_ended_payment_whole` (`--test evidence_kept_tests`) |
| purge leaves every request the unfail pass asks about | (no charter; #1097) | `the_purge_leaves_what_the_pass_asks_about_and_what_a_failed_payment_has` (`--test unfail_without_recheck_tests`) |
| compaction attaches no unchecked proof without a tracker answer | `tracker.md section 2` | `compaction_attaches_no_unchecked_proof_without_a_tracker_answer` |
| adoption is bounded per pass and drains | (no charter) | `adoption_is_bounded_per_pass_and_drains` (`--test monitor_tests`) |
| a kept locked input is re-checked and restored on a later pass | `wallet.md section 4` (a stranger's spend on a cadence) | `a_kept_locked_input_is_rechecked_and_restored_on_a_later_pass` (`--test poisoned_chain_tests`) |
| an opening that waited behind a recovery reads the store in its own write and opens nothing a live transaction spends | (no charter; #927) | `an_opening_behind_a_recovery_with_an_older_stamp_opens_nothing` (`--test unfail_reopen_spender_tests`) |
| a Monitor pass returns an input a failed action holds | `wallet.md section 4` (a stranger's spend on a cadence) | `a_monitor_pass_returns_an_input_a_failed_action_holds` (`--test unfail_reopen_spender_tests`) |
| an outside input the chain cannot vouch for stays locked | `wallet.md section 2` (the lock moves only on evidence) | `an_outside_input_the_chain_cannot_vouch_for_stays_locked` (`--test poisoned_chain_tests`) |
| `sync_when_idle` runs only when idle | (no charter) | `test_sync_when_idle_skips_when_active` |
| a found `nosend` proof is stored through the funnel | `wallet.md section 5` (a proof of the creator: `confirmed`) | `the_daily_task_asks_once_a_day_and_keeps_what_it_finds` (`--test kept_proof_tests`) |
| a checked proof of a `failed` transaction with no copy that hashes to its txid is kept, and completes nothing | (no charter; #942) | `a_proof_is_kept_and_nothing_is_completed_from_other_bytes` (`--test kept_proof_tests`) |
| a task runs under its lock; a held lock skips the run | (no charter) | `test_task_lock_acquire_and_release` |

## 6. The status words and their transitions

`TransactionStatus` (`src/storage/entities/mod.rs`): `unsigned`,
`unprocessed`, `nosend`, `nonfinal`, `sending`, `unproven`, `completed`,
`failed`, `unfail`. `ProvenTxReqStatus`: `unprocessed`, `nosend`, `nonfinal`,
`unsent`, `sending`, `unmined`, `unknown`, `callback`, `unconfirmed`,
`completed`, `invalid`, `doubleSpend`, `unfail`, and the generic `pending`,
`inProgress`, `failed`, `notFound`. The stack's words (`tracker.md section 1`)
map onto them: `built` is `unsigned` to `unprocessed`; `announced` and `seen`
are `sending` and `unproven`; `mined(h)` is `completed`; `stale` is a demoted
`unproven` ("confirming"); `conflicted` is `doubleSpend`; `abandoned` and the
host's retire are `failed` with `invalid`. The transitions, with who writes each:

| from | to | written by | on |
|---|---|---|---|
| (none) | `unsigned`, request none | `create_action` | the template |
| `unsigned`, `unprocessed` | `nosend` / `nosend` | `process_action` | `noSend` |
| `nosend` / `nosend` | `sending` / `unsent` | `start_post_on`, in the write of the start | a post whose bundle carries it whole, its own or another's (#1024) |
| `unsigned`, `unprocessed` | `sending` / `unsent` | `process_action` | delayed or immediate send |
| `unsigned`, `unprocessed` | `unproven` / (kept) | `process_action` | already sent (`is_new_tx` false) |
| `sending` / `unsent` | `unproven` / `unmined` | the after-broadcast write, the internalize door's post, `send_waiting`, an Arcade SEEN frame, a status source holding it | an acceptance in an entry naming the txid, or a status source's `known`/`mined` for it (a hint; the hint tier only; through `apply_take_on`); of a received payment, a node's word alone (`PostTxResultForTxid::taken_by`: a node holds it, or a block does), a broadcaster's receipt of the bytes leaving it held |
| `failed` / `invalid`, a received payment | `unproven` / `unmined`, or `sending` / `unmined` in a store that takes one on its proof | a post's answer, a pushed SEEN, a status source holding it | a node's word; none on a broadcaster's receipt or a success that names nobody, nor where a checked proof has beaten it |
| `failed` / `unmined`, a received payment, where a store holds the two so | as the row above, else `failed` / `invalid` | the proof pass | the status sources' answer, asked once |
| `sending` / `unsent` | unchanged | the after-broadcast write, the internalize door's post, `send_waiting` | a bundle accepted with no entry naming the txid and its own status not holding it, or the alive check could not look |
| `sending` / `unsent` | unchanged; the word on the history | the after-broadcast write, `send_waiting` | a refusal, a double-spend word, an orphan hold, a transient word |
| `unproven` / `unmined` | `completed` / `completed` | the funnel | a proof checked against the tracker, inside the gate |
| `completed` / `completed` | `unproven` / `unmined` | `demote_stale_proof` (the reorg and review tasks, the BEEF walk for an unchecked row) | the stored root gone from our header at its height |
| `nosend`, `sending`, `unproven` / `nosend`, `unsent`, `unmined` | `failed` / `doubleSpend` | the competitor path (`retirement.rs`; `proof_completion.rs` where the competitor is a transaction of this store; what is built on it in the same write: `ended_line.rs`) | a competitor's checked proof spending an input: evidence, every row of the txid, a received one included; its other inputs free in that write, on that proof (`ended_line::give_back_on`) |
| `unsigned`, `unprocessed`, `nosend`, `nonfinal`, `unfail` | `failed` | `abort_action`, `fail_abandoned` | the host's abort; inputs released |
| `sending`, `unproven` / any | `failed` / `invalid` | `abort_action` (broadcast kind), `retire_undeliverable_txid`, `mark_transaction_rejected` | the host's or a broadcaster's word with no chain evidence: the outgoing rows of the txid, a received row only on evidence on record (`word_scope.rs`); inputs released |
| `unproven`, `sending`, `completed`, outgoing / `invalid` | `failed` | `review_status` check 1 | the request already `invalid`; a row never broadcast (`nosend`, `unsigned`, `unprocessed`, `nonfinal`) keeps its word, for `abort_action` or a competitor's checked proof to end; a received row beside it keeps its word (held `sending`, or `unproven`) unless evidence against its transaction is on record, and ends on its proof (`completed`) or a competitor's checked proof (`failed`) |
| `failed` / `invalid`, `doubleSpend` | `unproven` / `unmined` | `un_fail` | the network knows the transaction |
| (none) | `completed`; `unproven` / `unmined`; `sending` / `unsent` | `internalize_action` | a received transaction: its BUMP checked and stored; checked and deferred by the proof gate; no proof, held until a broadcaster takes it or a proof arrives (DECISIONS 29.1) |
| `unproven` / any word but `unmined`, `callback`, `unconfirmed`, `completed` (a received transaction, `is_outgoing = 0`, no proof row, no `accepted`, `seen` or `mined` in `broadcast_seen`) | `sending` | migration 006 on `migrate()` and `make_available()` | a held receipt a store from 0.14.0-beta.8 or 0.14.0-beta.8.1 wrote `unproven` |
| any / any | `completed` / `completed` | the funnel, whoever keeps the proof | a proof checked against the tracker, inside the gate; for a `failed` or `unfail` one, where the store holds bytes of it that hash to its txid (`proof_completion::complete_stored_on`, #942) |
| `completed`, `unproven`, `sending`, `nosend` | merged | `internalize_action` | a known txid with no such proof: outputs not yet held added; any other word is refused, but a received `failed` one against which a competitor's checked proof stands, answered `failed` by that proof with nothing written (#1008) |

| invariant | charter | test |
|---|---|---|
| an immediate send writes `sending` | `wallet.md section 5` (create `t`: `built` if signed) | `test_process_action_immediate_broadcast` |
| immediate and delayed sends write the request `unsent`; `noSend` writes `nosend` | `wallet.md section 5` | `test_process_action_proven_tx_req_status_modes` |
| an acceptance racing an abort never lifts the `failed` transaction, never reopens the `invalid` request | `tracker.md section 1` (a hint moves only the hint tier) | `test_race_broadcast_status_vs_abort` (`--test concurrent_tests`) |
| an acceptance never lifts a `completed` transaction, never reopens a `doubleSpend` request | `tracker.md section 1` | (no test): the `NOT IN` guards of the after-broadcast write (`src/storage/sqlx/process_action.rs`) hold it; no test seeds a `completed` or `doubleSpend` row before an acceptance |
| a double-spend word releases no input | `wallet.md section 2` | `test_double_spend_word_releases_no_input` |
| a service error keeps the inputs locked | `wallet.md section 2` | `test_service_error_keeps_inputs_locked` |
| a transaction the status service knows is promoted, not retired | `broadcaster.md section 1 B1` | `a_tx_the_status_service_knows_is_promoted_not_retired` (`--test retire_rejected_tests`) |
| an absent transaction retired keeps an explorer's unspent input locked | `wallet.md section 2` (from an explorer) | `absent_tx_is_failed_and_an_explorers_unspent_input_stays_locked` (`--test retire_rejected_tests`) |
| an already failed root still retires its descendants | `wallet.md section 12`, the lineage rule | `an_already_failed_root_still_retires_its_descendants` (`--test poisoned_chain_tests`) |
| a `nosend` merge with a checked BUMP links the proof | `wallet.md section 5` (internalize rows) | `test_merge_nosend_validated_bump_links_proven_tx` |
| a `nosend` merge without headers refuses and leaves the action unchanged | `tracker.md section 2` (fail closed) | `test_merge_nosend_without_headers_is_unchanged` |
| a transaction's status is read from the request by the review pass | `wallet.md section 5` | `test_review_status_marks_tx_failed_when_req_invalid` (`--test review_status_tests`) |
| a received payment no broadcaster took is held `sending`: not in the balance, not in `listOutputs`, listed by `listActions` as `sending` | `wallet.md section 14` (DECISIONS 29.1) | `internalize_refused_by_every_instance_is_held_sending_and_not_in_the_balance` (`--test internalize_held_receipt_tests`) |
| taken is a request `unmined`, `callback`, `unconfirmed` or `completed`, or a recorded take; a `nosend` or `invalid` request leaves the receipt held | `wallet.md section 14` (DECISIONS 29.1) | `receipt_beside_a_nosend_request_is_held` (`--test internalize_held_word_tests`) |
| every output of a held transaction, a basket insertion included, is out of its basket's listing until taken | `wallet.md section 14` (the keeper's reading 4 of 2026-11-17) | `held_basket_insertion_leaves_its_basket_until_an_instance_takes_it` (`--test internalize_held_word_tests`) |
| the wallet's own `sending` action is listed and counted, a payment merged into it included | `wallet.md section 5` | `own_sending_action_with_a_merged_payment_is_listed_and_counted` (`--test internalize_held_word_tests`) |
| a held coin is offered by no rule, `underReceivedRule` included, and a named must-spend of it is refused | `wallet.md section 2` and `section 14` (DECISIONS 29.1) | `internalize_with_no_answer_is_held_sending_and_not_offered_even_under_the_label` (`--test internalize_held_receipt_tests`) |
| one instance's take makes the receipt `unproven`, counted, offered under the label | `wallet.md section 14` (DECISIONS 29.1) | `internalize_taken_by_one_instance_is_unproven_and_counted` (`--test internalize_held_receipt_tests`) |
| the wallet's own outgoing change under `sending` stays counted | `wallet.md section 5` | `own_change_of_a_sending_action_is_still_counted` (`--test internalize_held_receipt_tests`) |
| the door posts a held presentation whatever request stands for the txid; a take moves the row and the request, a post nobody took leaves the word of a request that stood before | `wallet.md section 14` (DECISIONS 29.1, reading 11 of section 30) | `door_posts_each_presentation_whatever_request_stands_every_instance_refuses` (`--test internalize_door_post_tests`) |
| one post to each named instance per presentation, none per repeat | the load clause of 2026-11-17 (DECISIONS 28.11) | `one_post_per_presentation_none_per_repeat` (`--test internalize_door_post_tests`) |
| a held payment no instance answered is the review-actions refusal, `sending`, `serviceError` | `wallet.md section 14` (DECISIONS 29.1, reading 10 of section 30) | `internalize_no_door_answered_is_review_actions_sending_service_error` (`--test internalize_held_answer_tests`) |
| a refusal naming a competitor is `doubleSpend` with it in `competing_txs`, each instance's words in the message and on the history, the row still `sending` | `wallet.md section 14` (readings 1 and 10 of section 30) | `internalize_every_door_said_no_names_each_reason_and_the_competitor_still_sending` (`--test internalize_held_answer_tests`) |
| `invalidTx` only when every named instance said no | `wallet.md section 14` (reading 10 of section 30) | `internalize_every_door_said_no_and_none_named_a_competitor_is_invalid_tx` (`--test internalize_held_answer_tests`) |
| a checked proof is accepted with no post | `wallet.md section 14` (DECISIONS 29.1) | `a_stored_root_checked_proof_is_accepted_with_no_post` (`--test internalize_held_answer_cells_tests`) |
| the wallet's own accepted post records its take | `wallet.md section 14` (DECISIONS 29.1) | `the_wallets_own_post_records_its_take` (`--test internalize_own_post_take_tests`) |
| a competitor's checked proof stands against any take: the door, send-waiting, the retire path, unfail and the wallet's own post raise nothing while it checks, and count a take once its root is gone | the tracker charter's section 12 item 3 (DECISIONS 30, reading 15) | `a_competitors_checked_proof_stands_against_the_door` (`--test internalize_competitor_proof_tests`) |
| a received payment that ended, presented again while a competitor's checked proof stands, is answered as a first presentation against it, the competitor named; any other ended one is refused by its status | (no charter; #1008) | `a_payment_a_standing_proof_beats_is_answered_with_the_one_that_beat_it` (`--test presented_again_beaten_tests`) |
| no post for a presentation a checking competitor's proof refutes | the load clause (DECISIONS 28.11) | `the_door_posts_nothing_for_a_refuted_presentation` (`--test internalize_competitor_proof_tests`) |
| the competitor ask keeps the competitor's proof row and this store's root-check record in the write that retires ours | the tracker charter's section 12 item 3 | `the_ask_keeps_the_competitors_checked_proof` |
| a proof row this store has not checked beside an `invalid` request is asked of the tracker before the status review's write: refuted or unanswered, the review leaves the received row standing and the next one asks again; a take beside it asks the tracker, waits while none answers, counts once the root is refuted | the tracker charter's section 12 item 3 | `a_stored_proof_no_check_saw_is_no_evidence` |
| a word beside a proof row with no root-check record asks the tracker: confirmed, the received row ends and the record is written in the word's write | the tracker charter's section 12 item 3 | `a_word_beside_an_unrecorded_proof_the_tracker_confirms_ends_the_row` |
| a word beside a proof row the tracker refutes leaves the received row its word | the tracker charter's section 12 item 3 | `a_word_beside_an_unrecorded_proof_the_tracker_refutes_keeps_the_row` |
| a broadcaster's word or a host's retire beside a proof row no tracker answers for ends the received row (the status review leaves it standing and asks again: `a_review_ends_a_received_payment_only_beside_a_checked_proof`), recorded on the request as beside a proof this store had not checked (`endedBesideUncheckedProof`, `trackerNotAnswered`, the competitor), no record and no mark written; its own proof completes it | the tracker charter's section 12 item 3 | `a_word_beside_an_unrecorded_proof_no_tracker_answers_ends_the_row_unchecked` |
| a received row failed on a word completes on its own checked proof, its payment counted and its input coin spent by it | the tracker charter's section 12 item 3 | `a_row_failed_on_a_word_completes_on_its_own_proof` |
| a take beside a proof row with no root-check record asks the tracker: confirmed, refused and the record written in the take's write; refuted, counted | the tracker charter's section 12 item 3 | `a_take_asks_the_tracker_of_a_proof_row_with_no_record` |
| a `spent-proven` mark with no spender on record refuses a take beside a transaction that holds no checked proof | the tracker charter's section 12 item 3 | `a_mark_with_no_spender_on_record_refuses_a_take` |
| the spender of a marked outpoint is found by the outpoint: a purged request leaves it on record | the tracker charter's section 12 item 3 | `a_purged_request_leaves_the_checked_spender_on_record` |
| a second spender of a marked outpoint ends on the checked proof | the tracker charter's section 12 item 3 | `a_second_spender_of_a_marked_outpoint_ends_on_the_evidence` |
| the competitor ask reads our inputs from bytes that hash to our txid | the tracker charter's section 12 item 3 | `the_ask_reads_our_inputs_from_bytes_that_hash_to_our_txid` |
| a competitor's stale proof is demoted with no request made for its txid; the mark it bound stays | the tracker charter's section 12 item 3 | `a_stale_competitor_proof_makes_no_request_for_its_txid` |
| a take beside a checked competitor proof waits while no tracker answers, refused on the root's confirmation, counted once the root is gone | the tracker charter's section 12 item 3 | `a_take_beside_a_checked_competitor_waits_for_the_tracker` |
| a transaction's own spend of its input is no evidence against it once it holds a checked proof: retired as undelivered and then mined, its received row completes and a word does not fail it | the tracker charter's section 12 item 3 | `an_undelivered_transaction_that_mines_is_not_evidence_against_itself` |
| an instance's words are cleaned and bounded where written and where read, and quoted in the message | `wallet.md section 14` (reading 1 of section 30) | `an_instances_words_are_cleaned_and_bounded_at_both_ends` (`--test internalize_door_words_tests`) |
| the wallet's answer over a `WalletStorageManager` | `wallet.md section 14` (DECISIONS 29.1) | `a_wallet_over_a_manager_answers_held` (`--test internalize_held_answer_cells_tests`) |
| a held receipt a store wrote `unproven` moves to `sending` on open; a taken one and a coin the wallet's own action spent do not move | `wallet.md section 14` (the keeper's reading 5 of 2026-11-17) | `held_receipt_from_beta8_is_moved_to_sending_on_open_and_a_taken_one_is_not` (`--test internalize_held_receipt_tests`) |

## 7. Divergences

Where the code and a charter at `36d2d6b` disagree, both cited; nothing judged. D7, D10, D11, D12, D13, D14, D15, D17, D18, D19, D21 to D25, D29, D30 and D31 are against the reference, not a charter, and say so in their third cell. D12 is closed by #419 at the beta.3 pin; D13 is closed by #376; D15 is closed by #422 under the keeper's node-word rule; D29 is closed by #502. Their rows keep the reference readings.

The `filing` column (#343) says where each row is logged: `<repo> #<n>` for the other SDK's issue on its repository; `ours: ` (or `ours (#<n>): `, naming the toolbox's issue) with one sentence of the reading and the charter line that rules it, when the divergence is the port's or the stack's own and asks nothing of another SDK; or `to file: <repo>` with the finding in one sentence, while the filing waits (the keeper files under the owner's name; the captain asks). Every open `divergence` issue has a row; `tools/arch-doc-tests.sh` refuses an empty cell.

| # | the code | the charter | filing |
|---|---|---|---|
| D1 | `abort_action` honours an abort of a broadcast transaction (`sending`, `unproven`) when the store holds no chain evidence: inputs released, outputs dead, request `invalid`, descendants retired (`src/storage/sqlx/abort_action.rs`, module doc; `test_abort_sending_transaction_without_chain_evidence_succeeds`); `retire_undeliverable_txid` is the same host's word | `wallet.md section 5`: abort `t`, `t` announced or later: unchanged, refused; `tracker.md section 1`: `abandoned` refused once the word left `built`; `broadcaster.md section 1 B4` (d): a template already announced is never abandoned; the exit is the replacement spend (B4 (c), #67) | ours: the code honoured an abort the charter refuses; closed by #165, where the code follows `wallet.md section 5` (the row below) |
| D1 (closed) | the code follows the charter since #165: `abort_action` and `retire_undeliverable_txid` refuse once the store holds an accepting word for the transaction, honour a `sending` row no instance accepted (since #945 only one never posted, or one every broadcaster answered it keeps nothing of), and ask no chain or explorer on the abort path | the row above, kept as the record of the reading | ours: no divergence since #165 (since #944 one that another transaction's checked proof has beaten is ended by either, whatever was said of it); `wallet.md section 5` and `broadcaster.md section 1 B4` (d) rule it |
| D2 | `review_proven_txs` audits a fresh window of the last 12 heights below the gate every ten minutes (`REVIEW_HEIGHTS`, `src/monitor/tasks/review_proven_txs.rs`; `docs/REORG-DIVERGENCES.md` R4 against the reference) | `tracker.md section 4`, "Never a schedule over every transaction": the 12-height review every ten minutes is named as what the rule replaces; `wallet.md section 4`, "Never a sweep" | ours (#166): the keeper's reading is that the window audit goes when #67 and #70 land, removed not disabled, with no backstop row; `tracker.md:94` and `wallet.md:79` ("Never a sweep") rule it |
| D3, closed (#66, #167) | `post_beef` defaults to `PromiseAll`, one pass over every named instance with every result retained; the post door records those words per instance | `broadcaster.md` B3, ruled in section 6; `UntilSuccess` is an explicit opt-in on the 0.14 line pending the owner's removal word | ours: closed by #66 and #167, the default follows `broadcaster.md` B3 |
| D4 | `process_sync_chunk_internal` takes the incoming row when `chunk.updated_at > local.updated_at` (`src/storage/sqlx/sync.rs`; `test_process_sync_chunk_upsert_existing`) | `storage.md section 2 S4`: no timestamp is a word; a merge never compares `updated_at` (a draft row, not yet ruled, as `storage.md section 2` says after its table) | ours (#168): the code merges by `updated_at` as the reference does (`EntityOutput.ts:332-361`), so it asks nothing of another SDK; `storage.md:32` S4 is a draft row and its ruling is the stack's item (`storage.md:38`) |
| D5, closed (#169) | `internalize_action` marks received origin as `outputs.purpose = "receive"`; which action may spend one before its proof is one predicate, `received_rule.rs`, read by the door's roads and by the public `StorageSqlx::allocate_change_input` and `count_change_inputs`: a received coin is known there by its transaction (`is_outgoing = 0`), whatever its purpose; it is spent from a node's word on at the default, the label `underReceivedRule` written on the action by the store; only under that label, supplied by the action, where the host sets `NodeCounted` or `CheckedProof`; and, before its own proof, only under that label at every setting where it arrived over a parent with no proof (#304, #1088) | `wallet.md section 2` and `section 5` (R1 (d)): received pending coins require the action's rule at the door, off by default and recorded on the action | ours: closed by #169 and #304; since #1088 the rule is on by default from a node's word on, still recorded on the action, and `NodeCounted` is the charter's reading |
| D6 | the `WalletStorageManager` and `StorageClient` keep the reference's active-and-backups shape; no push of an action to a second store before the broadcast | `storage.md section 2 S1`: two instances either share one store or the spending instance pushes its action to the other's store before it broadcasts (ruled); `storage.md section 6` records that S1's push is not implemented by the CLI | ours (#170): the keeper's reading is no divergence for the shapes shipped, since one store or active-and-backups meets S1's shared-store arm, and the push is owed the day two spending instances sit on separate stores; `storage.md:29` S1 rules it |
| D7 | a port store that imports a TS store's BRC-177 rows can offer a held reclaim coin and release an exposed anchor on abort (`docs/design/brc177-nosend-expiry.md` section 2, divergences 1 and 2): sync's output INSERT binds the incoming `spendable` (`src/storage/sqlx/sync.rs:2003`) and its newer-row UPDATE does the same (`:1945`, `:1957`); its transaction UPDATE carries no expiry state (`:1799-1801`); `abort_action` accepts `nosend` (`src/storage/sqlx/abort_action.rs:53-59`) and releases every input it locked (`:648-664`). The port writes no BRC-177 row itself: since #312 the create door refuses any `p nosend ` label (`src/wallet/create_args.rs`, run by the wallet before storage and by the sqlx door since #416). Filing: ours (0.15 epic #352) | ts-stack@edf6e03, not a charter (the charters name no expiry or reclaim word): `EntityOutput.ts:11-26` holds a synced reclaim output unspendable until its target is `reclaimed`; `EntityTransaction.ts:125-141,555-561` quarantines it when the target's proof wins; `StorageProvider.ts:148-151,1101-1118` answers an abort with the BRC-177 codes and keeps a reclaim's anchor on failure; BRC-177 `0177.md:294` (sync alone is not proof) and `:275` (an abort starts the reclaim) | ours: the port writes no BRC-177 row and refuses the label since #312, and the import gap is the 0.15 epic #352's; no charter names the word, the reference's quarantine (third cell) is the rule |
| D8 (#40) | no measured bound on a held coin's unmined ancestry: the create door assembles a coin's BEEF from stored bytes only, ending at a stored proof (bsv-wallet-cli #44), and its raw segment runs back through the wallet's own unmined chain; the monitor's check-for-proofs, new-header and send-waiting passes carry no stated or measured N within which every own unmined ancestor gets a stored proof | `tracker.md:96`: one proof per transaction we care about, fetched once, nothing grows with the chain; `beef-of-any-size.md:5`: never a 413 or a count refusal of what the network accepts, so the bound comes from the monitor and never a size gate | ours (#40): a guarantee the port's monitor owes and has not measured, asking nothing of another SDK; `tracker.md:96` rules it |
| D9 (#42) | a double-spend loser's descendants stay spendable: a `known` outranks a competitor's checked proof in `retire_undeliverable_tx` (`promote_if_alive`), Arcade's `RECEIVED` promotes, an orphan word never reaches the competitor, the BEEF walk carries a `failed` ancestor, and the host's retire releases an input on an explorer's `is_utxo` (#42 points 1 to 5, at 0.8.0 and 0.11.0) | `wallet.md:22`: `void` when the creator or an ancestor of ours is `abandoned`, `rejected` or `conflicted` (the lineage rule of 2026-10-22); `wallet.md:253` names this crate's gap; `tracker.md:20`: `seen` only on a mempool word (`SEEN_ON_NETWORK`); `wallet.md:41`: an explorer's unspent answer is a hint | ours (#42): the lineage rule is the stack's, stricter than the reference, which moves outputs only on `failed` (`wallet.md:118`); `wallet.md:22` rules it |
| D10 (#212) | the create door refuses a caller input's `unlockingScriptLength` of 0 with `The unlockingScriptLength parameter must be a positive integer.` (`src/wallet/create_args.rs:79-84`, at both doors since #416; `src/wallet/named_input_tests.rs:261-269`) | ts-stack@edf6e03, not a charter: `validateCreateActionInput` accepts 0 (`validationHelpers.ts:596-598`, minimum 0) where the field's type is `PositiveInteger` (`:574`) and BRC-100 types it positive (BRCs@5119a9b `wallet/0100.md:649`); the port follows the BRC | bsv-blockchain/ts-stack #1410 |
| D11 (#350) | sync stores a chunk output with no `purpose` as `''` on insert and on the newer-row update (`src/storage/sqlx/sync.rs:1962`, `:2010`; #313, PR #348), Go's zero value (go-wallet-toolbox@e824899 `wdk/table_output.go:23`, `chunk_processor.go:389`) and the reference writer's convention | ts-stack@edf6e03, not a charter: the reference's own writer stores an absent purpose as `''` (`actionBatch.ts:917`), while its sync merge keeps it `undefined` (`EntityOutput.ts:315`), writes `null` (`StorageKnex.ts:1795-1796`) and meets the NOT NULL column (`KnexMigrations.ts:757`), refusing the row and the chunk | bsv-blockchain/ts-stack #1421 |
| D12, closed (#311, #419) | certificate fields, keyrings and attributes use `IndexMap<String, String>` at the beta.3 pin (bsv-rs #385, #394); `validate_record_arg` keeps insertion order, so several bad names are judged in the supplied order (`several_bad_names_refuse_in_insertion_order`) | ts-stack@edf6e03, not a charter: `validateCertificateFields` and `validateKeyringForSubject` walk `Object.keys` (`validationHelpers.ts:1236,1254`): integer-like names ascending, then the rest in insertion order | ours (#419): closed for the recorded bad-name refusals; the map shape now preserves the supplied order. bsv-rs #385/#394 still state the integer-like-key ordering difference of `IndexMap`; no charter line names a map's walk order |
| D13, closed (#365, #376) | `Wallet::internalize_action` runs the shared, feature-independent `src/wallet/internalize_args.rs` validator before BRC-29 derivation checks; the sqlx door calls the same validator at step 0. A `p nosend ` label or labels-bound breach beside a bad derivation answers the argument text as `WalletRefusal { class: InvalidParameter, message }` (`nosend_refusal_precedes_bad_derivation_through_wallet_interface`, `labels_bound_precedes_bad_derivation_through_wallet_interface`; the remote boundary is pinned by `internalize_refusal_order_wire_fixture` in `tests/storage_wire.rs`) | ts-stack@edf6e03, not a charter: `Wallet.ts:1245-1252` runs validateInternalizeActionArgs, then the BRC-177 refusal, then internalizeAction; `validationHelpers.ts:1052-1054` validates outputs, description and labels in that order | ours (#376): closed; the argument order follows the reference for local and remote storage, with the existing BRC-29 mismatch text retained for otherwise valid arguments; `wallet.md:52` and `wallet.md:61` require the internalize door to refuse invalid input without storing it |
| D14 (#389) | the create door's double-spend refusal (`Error::ReviewActions`, bsv-rs #339's shape since the beta.2 pin) writes zeros for the result's own `txid` (`src/storage/sqlx/create_action/`, the double-spend branch; the #264 text witness) | ts-stack@edf6e03, not a charter: the reference's storage `createAction` throws the review with `txid: ''` before the action has one (`storage/methods/createAction.ts:504-510`) and its own HTTP JSON client reader refuses any txid that is not 64 hex (`HTTPWalletJSON.ts:138-140`; `Wallet.interfaces.ts:327-328` requires it), so no published client reads that body; the reference disagrees with itself | bsv-blockchain/ts-stack #1436 |
| D15, closed (#422) | the live internalize verifier (`src/storage/beef_verification.rs` and `beef_verification/live_word.rs`) runs `Spend::set_flags` for each input of each unique unproven raw transaction, including parents, under the node's two words: the spend era's transaction-level bits of `ScriptFlags::standard` with the coin era's UTXO bits, joined by `from_bits`. A fork-ID-less original-digest signature refuses; a valid version-1 `0x61` signature passes when spent after Chronicle, on a pre-Chronicle coin too, and returns the era refusal before Chronicle; the coin's era gates the Chronicle opcodes (`script_pin_tests`). With no header source (no tracker on the storage and services built with no `chaintracks_url`, or no services) the door holds with `no_header_source`'s text, the incoming proofs needing headers whatever the era; a tracker with no tip or a faulting tip read still judges at the latest era (#509, #464: `internalize_holds_for_the_proofs_want_of_headers`, `internalize_verifier_judges_at_the_latest_era_without_a_tip`) | ts-stack@edf6e03, not a charter: the reference's internalize calls `ab.verify(chainTracker, false)` (`signer/methods/internalizeAction.ts:113`), and `Beef.verify` checks structure and roots alone (`packages/sdk/src/transaction/Beef.ts:1020-1034`: `verifyValid(allowTxidOnly)`, then `isValidRootForHeight` for each root), running no `Spend`; the keeper's 2026-10-28 20:0xZ readings, corrected at 22:0xZ, require the node's word per input. Since the beta.4 re-pin the word is bsv-rs's from the store network's `ChainParams` (#440), and since the beta.5 re-pin bsv-rs composes it and names its cause through the public `ChainParams::word_for_input(Word::Standard, spend, source)` (bsv-rs #520; the port's `refusal_cause` and its mirrored order retired): every spender takes tip+1, the block it would be mined in, a mined parent's coin its proven BUMP height for the UTXO bits and an unproven parent's coin tip+1, on mainnet, testnet and regtest alike, each at its own heights. A pre-Genesis coin or spend is not judged (`SpendRefusal::NotJudged`, bsv-rs #452) | ours (#422): closed under the keeper's rule. The caller supplies `get_settings().chain`. The door's preliminary pass is bsv-rs's structure pass (`verify_stream_structure`: the bytes, the graph, the roots, the proofs), which runs no script (the keeper's word of 2026-10-30, structure-only, rule 22); the port's per-input word pass then judges every input once under `ChainParams` and both work budgets, with the mining, outpoint, resource and value refusals; before the review fix the preliminary pass was bsv-rs's default-mode two-pass verdict, which judged the scripts a second time without `ChainParams` or the transaction total. The word pass stays beside bsv-rs's `with_chain_params` stream verifier because the host `SpendVerifier` and the create pre-check's judged set need the inputs one at a time (bsv-rs's per-transaction `WorkBudget` is charged there by bsv-rs's rule since the beta.5 re-pin); create/process are D17 (#426) |
| D17 (#426, #454) | the create door's pre-check judges each input of every unproven raw transaction the caller's `inputBEEF` brings that the store does not hold (`judged_set`: a row in `transactions`, `proven_tx_reqs` or `proven_txs` was judged at its own door), under the node's two words through the internalize verifier (`verify_beef_word`, `live_word::verify_judging`), after the route's own structure and roots; a fork-ID-less signature refuses `The signature must use SIGHASH_FORKID.` (`src/storage/sqlx/tests/script_word_routes.rs`). With no header source (no tracker on the caller or the storage and services built with no `chaintracks_url`, or no services) the pre-check holds with `no_header_source`'s text, the caller's proofs needing headers whatever the era (#509: `create_pre_check_holds_for_the_proofs_want_of_headers`), and the caller's roots are verified against the caller's tracker, else the storage's, else the services' header service, the pre-check's own order, so only a host with no header source anywhere holds a caller root, where the base skipped its check (#511: `create_reads_a_caller_root_against_the_services_header_service`, `create_reads_a_caller_root_against_the_storage_tracker`, `create_holds_a_caller_root_no_tracker_can_check`); a tracker with no tip or a faulting tip read still judges at the latest era (#464: `create_pre_check_judges_at_the_latest_era_without_a_tip`). processAction judges no script under the one-door rule: every transaction a post carries is the store's (`process_post_accepts_a_stored_unproven_parent_without_forkid`) | ts-stack@edf6e03, not a charter: `createAction.ts:909` and `processAction.ts:257` call `Beef.verify`, which checks structure and roots only (`Beef.ts:1020-1034`) and judges no input's script at either route; the keeper's rule 9 (2026-10-28) judges every input a route accepts into the wallet's state, and the keeper's one-door reading of #454 (2026-10-29 05:0xZ) judges each unproven transaction once, at the door its bytes came through | ours (#426): the reference judges no scripts at create or process; ours judges the caller's new `inputBEEF` transactions once, at create, and process matches the reference. The wallet's own signed transactions, which the reference's signer judges under the consensus word (`signer/methods/createAction.ts:120`, `signAction.ts:90`, `verifyUnlockScripts.ts:331`), are #450's, at their signing |
| D18 (#450) | the wallet's own signed transaction is judged at its signing under the node's two words (`beef_verification::verify_own`, through `live_word::judge_input`), each input whose source bytes are in the action's untrimmed input BEEF (the stored assembly, before `knownTxids` trims the caller's copy, stored under `returnTXIDOnly` too since #463) or the store; an input without them is skipped, and so is one whose coin bsv-rs places before Genesis (`NotJudgedCause::PreGenesisCoin`) or whose evaluation exhausts the work budget (`WorkBudgetExceeded`), left to the node under the keeper's amended #461 rule; another not-judged cause is refused. At `createAction` the word runs inside the door after the signer and before processAction's writes, as the reference orders it. At `signAction` it runs in `process_action_internal` before the writer, so its refusal precedes the writes and the post: nothing written or posted, the action not aborted and still `unsigned`, the caller free to sign again (`process_new_tx_refuses_its_own_input_without_forkid`, `sign_action_refuses_its_own_fork_id_less_input`). The word is `ScriptFlags::standard`'s (the mempool word of #422), so an unclean stack or a non-minimal push the consensus word admits is refused at signing | ts-stack@edf6e03, not a charter: `signer/methods/signAction.ts:76` runs `processAction` (its writes and its post) and `:90` then `verifyUnlockScripts`, so the reference posts and then refuses; `verifyUnlockScripts.ts:329-331` judges under `{ consensus: true, utxoHeight }`, the consensus word, and reads a pre-Genesis coin through `utxoHeight`; `createAction.ts:120` judges before `processAction` at :138, the order the port keeps | ours (#450): the port's processAction is one write transaction and the wallet posts after it, so judging before both refuses with nothing posted where the reference has already posted; the mempool word is #422's node-word rule; no charter line names the signer's check. Signing reads the header tip for the spend, tip+1; with no mining tip or a tip read that faults, the spend takes the latest activation the network's `ChainParams` know, inside bsv-rs's resolver (the keeper's clause of 2026-10-29, #464), the coin's bits from its proof height and an unproven coin at the spend's, which is what the reference's `verifyUnlockScripts` does by reading no tip (`{ consensus: true, utxoHeight }`, :331), at the signer and the doors alike (`create_judges_its_own_input_at_the_latest_era_without_a_tip`, `sign_action_judges_its_own_input_at_the_latest_era_without_a_tip`). Services with no header service (`Services` built with no `chaintracks_url`, the CLI's `CHAINTRACKS_URL=off`) and no tracker take the same latest era, where beta.4 held every signed action, a defect against `own_word_tip`'s doc (#506: `create_refuses_its_own_fork_id_less_input_before_the_post`, `create_accepts_its_own_input_valid_under_the_word`, `sign_action_refuses_its_own_fork_id_less_input`, each over `Header::Off`); no services object at all reads no word, and any other `get_chain_tracker` error holds. That latest era is the wallet's own transaction's alone: the create pre-check of the caller's unproven transactions and internalize judge a BEEF the wallet did not sign, whose proofs need headers, and hold there (#509, D17 and D15). Before the beta.4 re-pin the port composed the word itself (`input_eras`, `input_word`, `era_without_tip`) and held a missing tip when an activation lay ahead; bsv-rs's resolver replaces all three. Since the beta.5 re-pin bsv-rs composes the word and names every not-judged cause of it, the no-tip rule included (`ChainParams::word_for_input(Word::Standard, ..)`, bsv-rs #520): `live_word::input_word` keeps the tip's and the coin height's conversions alone, and the beta.4 port's `refusal_cause` (the causes named from bsv-rs's era table in bsv-rs's order) is retired with no cause or text moved |
| D19 (#463) | under `returnTXIDOnly` the create door assembles the input BEEF with the store's ancestry as under every other option, stores it untrimmed and returns none; a change coin whose stored chain reaches no proof is skipped as under the other options (`create_action/allocation.rs`) | ts-stack@edf6e03, not a charter: `storage/methods/createAction.ts:1938` returns `{ inputBeef: undefined, preparations: [] }` under the option, skipping the store's BEEF retrieval, and its candidate query filters no ancestry gap; `:725` stores `storageBeef` either way and `:1726` returns none | ours (#463): one assembly and one funding rule under every option, so a later signing and the signer's self-check (#450) read the stored sources; the gap-coin skip under the option is the port's funding policy, not the reference's |
| D20 (#439) | `services::Chain` includes `Regtest`, serialized and stored as `regtest`, beside `Main` and `Test` (`main` and `test`); Regtest currently uses the Test arm for service options, provider URLs, discovery resolvers and the wallet Network mapping; its script eras are bsv-rs's `ChainParams::regtest()` (the SV node's 10,000 Genesis and 15,000 Chronicle, PARAMETERS.md:171) since the beta.4 re-pin, and the chaintracks verifier tip answers for it with the node's regtest CSV 576 (`chainparams.cpp:1470`): the hold of #439 (`REGTEST_TIP_HELD`) is lifted. Heights overridden by `-genesisactivationheight` and `-chronicleactivationheight` (Teranode go-chaincfg v1.6.2's 100 and 200, `with_activation_heights(100, 200)`) have no store option yet | ts-stack@edf6e03, not a charter: `packages/wallet/wallet-toolbox/src/sdk/types.ts:17` names six words (`main`, `test`, `stn`, `ttn`, `tstn`, `mock`), of which the toolbox stores `main` or `test`; Go `pkg/defs/network.go:12-13` likewise names those two stored values | ours (#439): Regtest is the port's extension for its regtest hosts and fixtures, authorized by the owner's 19.11 ruling of 2026-10-29; its era constants are bsv-rs's since the beta.4 re-pin, none added here |
| D16, closed (#392) | Both action doors store labels after ECMAScript trim and lowercase; `listActions` validates and normalizes its filters before comparing the stored string (`create_stored_labels_are_normalized_and_reused`, `internalize_label_tests.rs`). Existing non-normalized rows retain their spelling and do not match a normalized filter | ts-stack@edf6e03, a reference rule: `validationHelpers.ts:409-417,762,1054,1691` returns normalized labels; `createAction.ts:741-745`, `internalizeAction.ts:742-744` and `StorageReaderWriter.ts:267-281` store them; `listActionsKnex.ts:127-140` compares filters against stored labels | ours (#392): closed for new writes and filters; the schema and existing rows are unchanged; no charter defines label spelling |
| D21 (#388) | `WalletOptions.settings_manager` holds an optional in-memory `Arc<WalletSettingsManager>`, read afresh per discovery; JSON persistence is host-managed | ts-stack@edf6e03, not a charter: `WalletSettingsManager.ts:211-245` reads and writes an encrypted token in the wallet's `wallet settings` basket through LocalKVStore; Go at e824899 `wallet_settings_manager.go:73-96` holds settings in memory | ours (#388): the owner's (b2) now; the 0.14.0 parity target is `WalletSettingsManager::over_store(...)` after bsv-rs #441, using the same handle; no store-backed manager is built here |
| D22 (#388) | A TypeScript wallet over the same synced or restored store neither sees the host's in-memory settings nor supplies the Rust manager's settings | ts-stack@edf6e03, not a charter: `WalletSettingsManager.ts:226-245` and `SDK/kvstore/LocalKVStore.ts:112-125,172-180` persist and read the settings token in that store | ours (#388): shared-store settings parity follows with the decided constructor after bsv-rs #441; empty-store defaults already apply |
| D23 (#388) | Identity discovery retains stored certificates whose subject matches, merges them with the overlay, then applies one trust transform and page | ts-stack@edf6e03, not a charter: `Wallet.ts:977-1017,1035-1083` has contacts and overlay, no wallet-certificate storage leg; Go e824899 `wallet.go:1129-1141` queries the overlay | ours (#388): the owner keeps the local leg; both sources meet identical trust, dedupe and threshold rules (`discovery_pages_after_merging_and_deduplicating_both_legs`) |
| D24 (#388) | Each trusted certifier contributes once per subject; duplicate type/serial/certifier entries contribute no certificate; results are stably ordered by descending trust | ts-stack@edf6e03, not a charter: `identityUtils.ts:313-384` counts distinct certifiers and deduplicates; Go e824899 `mapping_verifiable_certificates_with_trust.go:76-100` sums per certificate | ours (#388): follows TS under the owner's word, witnessed by `discovery_sums_distinct_certifiers_once_and_deduplicates_per_subject` |
| D25 (#388) | Main uses `DEFAULT_SETTINGS`; Test and Regtest use `TESTNET_DEFAULT_SETTINGS` when no manager is supplied; the existing TS name mapping only matches SocialCert and its key equals mainnet's at the pin | ts-stack@edf6e03, not a charter: `Wallet.ts:401` defaults to main settings on every chain, `WalletSettingsManager.ts:184-202` maps test keys by name; Go e824899 `wallet_settings_manager.go:98-124` chooses defaults by chain | ours (#388): follows Go's chain selection; Regtest using the test defaults is the port's extension (`discovery_uses_chain_defaults_without_a_manager`) |
| D26 (#374) | `acquireCertificate` with `acquisitionProtocol: 'direct'` verifies the certificate's signature and proves every field decryptable through the acquiring wallet's internal crypto before storage (`src/wallet/direct_acquire.rs:174-197`, `verify_acquire_direct`), so an unverifiable certificate, an unopenable keyring or a field whose plaintext exceeds 64 KiB is refused at acquisition (`WERR_UNKNOWN` `Certificate verification failed`; bsv-rs's `MasterCertificate::decrypt_fields` bound at `master.rs:325-329`, 0.9.0-beta.3) | ts-stack@edf6e03, not a charter: `validateAcquireDirectCertificateArgs` (`packages/sdk/src/wallet/validationHelpers.ts:1401`) runs `validateCertificateFields` (`:1232-1240`: the field name 1 to 50 bytes, the value a string check) and `signer/methods/acquireDirectCertificate.ts:28-40` stores the fields and keyring as given, with no signature check and no proof; the 64 KiB bound (`sdk/auth/certificates/MasterCertificate.ts:21`) bites at issuance (`:271-276`) and at decryption (`:615`) only | ours (#374): landed 2026-10-28; a certificate the wallet cannot open or verify never enters its store, where the reference stores it and refuses only when a plaintext is created or decrypted; the CLI's fixtures 155, 173 and 174 keep the behaviour and cite this row at its beta.4 pin (CLI #347) |
| D27 (#450) | `SpendVerifier` with `SpendRequest` (`txid`, `body`, `vin`, `satoshis`, `script`) and `SpendVerificationContext` (`word`, `proven_height`); `WalletOptions.script_verifier` and `StorageSqlxOptions.script_verifier` are additive and default to `None`. The storage field feeds every storage script judgement: the live internalize check, the create caller-inputBEEF pre-check, and `verify_own` at createAction signing and signAction. Selected inputs use one batch per verification, unselected inputs and `None` keep bsv-rs's interpreter; false is `SpendRefused` with `host script verifier refused the spend`; a batch override answering the wrong number of verdicts is refused as `SpendRefused` where the reference throws a plain `Error` (`verifyUnlockScripts.ts:96`), stricter by the port's choice | ts-stack@edf6e03 `SpendVerifierInterface.ts:13-43` names `verifySpend`, optional `shouldVerifySpend`, `isReady`, `verifySpendsBatch`; `verifyUnlockScripts.ts:56-59,73-99,329-331` gives fallback, selection, batch verdicts and context; `Wallet.ts:308,366,422` and `StorageProvider.ts:167,206,1932` hold the options | ours (#450): the methods are synchronous where the reference's verification methods return promises; the wallet field has no in-process reader because the port's signer check runs in storage, where the reference's runs in the wallet. `Wallet` accepts an existing generic provider with no verifier configuration hook, so the host sets the storage option explicitly; the existing word rules are unchanged |
| D28 (#488) | the discovery filter drops an overlay entry whose signature is not canonical DER (`OverlayCertificate::is_reference_record`, `signature_bytes` and `der_integer` in `src/wallet/lookup_record.rs`): strict DER of at most 72 bytes, each integer 1 to 33 bytes, minimally encoded, no sign bit, in 1..n, the reference client's rule; an integer whose high bit is set without its zero pad is dropped (`a_signature_without_its_zero_pad_is_dropped`) | ts-stack@edf6e03, not a charter: the decode keeps such an entry, since `decodeIdentityOutput` (`wallet-toolbox/src/utility/identityUtils.ts:540-554`) keeps what `Certificate.verify()` accepts (`sdk/src/auth/certificates/Certificate.ts:425-441`), whose parse is `Signature.fromDER` (`sdk/src/primitives/Signature.ts:44-97`: an integer's leading byte is checked only when it is zero), and the preimage verifies under the unpadded integer; the client refuses it, since `validateCertificate` (`sdk/src/wallet/WalletResultValidation.ts:1529-1531`) wants `isCanonicalDERSignature` (`sdk/src/wallet/Secp256k1Validation.ts:33-51`: an integer with its high bit set is refused), so one such entry makes the reference's own client refuse the whole discovery answer (bsv-rs's row at v0.9.0-beta.4, `result_values/certificate.rs:59-64`, the same) | to file: ts-stack (the keeper), the reference's decode keeps an overlay entry its own client row refuses; ours: the toolbox drops it, since the client's canon is what reaches a host; since #495 the door also verifies the signature, with bsv-rs's `Certificate::verify`, which reads such a DER as `fromDER` reads it, so the drop stays this filter's |
| D29, closed (#495, #502, #521) | the discovery door reads each overlay output as the reference's `IdentityEvidenceVerifier.parse` does, for every resolver: `OverlayLookupResolver` answers outputs with their BEEF (`bsv_rs::overlay::OutputListItem`, #502's api-break), never certificates; the door reads the services' chain tracker and, with none (the services' not-configured answer, `NO_HEADER_SERVICE`), asks no resolver and answers no overlay certificate, and any other `get_chain_tracker` error is the discover call's answer with the services' class and text (#521); for each output (`src/wallet/lookup_evidence.rs`) the BEEF's transaction (the Atomic subject, else its last) is the one the output's `txid` names when it has one (read in lower case, as `TransactionEvidence.ts:123-125` at ts-stack@a970d46 reads it; an empty or other text drops the output) and holds the output index, its unconfirmed graph is inside the BEEF and the limits, every BUMP root is one the tracker holds, a coinbase is 100 deep, and bsv-rs's stream verifier judges the structure, the proofs and each unproven input under the network's word with both figures of the doors' one policy, `spend_verifier::DOOR_WORK_BUDGET` (2^31 per input, 2^31 per transaction); no output beside an unproven spend of a coin made before Genesis is kept, whichever way the BEEF is written (#1076); then the token from that transaction's output (`decode_identity_output`), the certificate verified and decrypted (`verified_and_decrypted`), and the fence, each held root asked again; a failure drops the output, an answer past the limits or a budget answers none. Tests: `lookup_evidence_tests.rs` (`an_output_whose_root_the_tracker_refuses_is_dropped`, `an_output_without_its_chain_in_its_beef_is_dropped`, `an_output_whose_transaction_is_not_in_its_beef_is_dropped`, `an_output_index_past_the_outputs_is_dropped`, `an_output_whose_txid_names_another_transaction_is_dropped`, `an_outputs_txid_is_read_as_the_reference_reads_it`, `an_output_whose_root_is_gone_at_the_fence_is_dropped`, `a_coinbase_output_is_kept_only_100_blocks_deep`, `an_answer_past_the_output_limit_is_refused`, `an_unproven_output_is_kept_only_when_its_spend_verifies`), `discovery_evidence_tests.rs` (`with_no_chain_tracker_the_doors_answer_no_overlay_certificate`, `a_faulting_header_service_is_the_discover_calls_answer`, `a_host_resolvers_outputs_meet_the_evidence`), `lookup_decode_tests.rs`, `discovery_decrypt_tests.rs` | ts-stack@edf6e03, not a charter: `queryOverlay` answers `[]` without a `ChainTracker` (`wallet-toolbox/src/utility/identityUtils.ts:395-400`) and the wallet reads `services.getChainTracker()` with no catch, answering `undefined` only with no services (`Wallet.ts:894-911`); `IdentityEvidenceVerifier.parse` (`identityUtils.ts:600-635`) verifies each output through `TransactionEvidenceCoordinator` (policy `sdk-spv-overlay-graph-v1`, `:580`; `sdk/src/transaction/TransactionEvidence.ts:62-67,110-177`, `TransactionEvidenceCoordinator.ts:289-394,505-533`) before `decodeIdentityOutput` and again after it (`:603,612`); the intake bounds 512 outputs (`:422`) | ours (#502): closed at the reference's parity, with four port readings: the tracker is the services' alone, as the reference's, where the create pre-check also reads the storage's (the generic `WalletStorageProvider` exposes none); an answer past a limit answers no overlay certificate where the reference rejects the lookup (the door's overlay failures answer none, as the HTTP resolver's network failures do); every BUMP root of the BEEF is asked, where `tx.verify` asks those it reaches, and the live-door word (mining, value and the doors' two budget figures) judges the unproven inputs, where the reference bounds no work; the per-transaction figure is passed to the stream verifier too (`with_transaction_work_budget`), and a spend that passes either figure is not judged: the answer is declined whole, naming the budget (`EVIDENCE_LIMIT`), and its output is not dropped as one that failed |
| D30 (#502) | the discovery door keeps no cache: every call asks the resolver and verifies every output's evidence, its token and its certificate afresh | ts-stack@edf6e03, not a charter: three caches, each read after the chain evidence is verified again or before untrusted bytes are verified: the verified certificate by outpoint, 60 s, 128 entries, 2 MiB (`identityUtils.ts:568,600-635`), served only after `coordinator.verify` passes on that call; the coordinator's positive verdicts (`cacheEntries` 128, `cacheAgeMs` 60 s, `TransactionEvidence.ts:61-77`), whose hit asks every anchor again (`recheck`, `TransactionEvidenceCoordinator.ts:505-533`); the wallet's overlay answer, untrusted bytes for 2 minutes, 32 entries, 16 MiB, dropped when any output fails (`Wallet.ts:922-957`) | ours (#502): performance alone, no code: the certificate at an outpoint is a function of the transaction its txid fixes, so a cached decode answers what a fresh one answers; a fresh verification asks the tracker what the recheck asks; the answer cache changes no verdict, only how fresh the overlay's answer is, and the port reads it on every call |
| D31 (#686) | `list_certificates`' `totalCertificates` takes `list_outputs`' three branches (`short_page_total`, `src/storage/sqlx/storage_sqlx/list_outputs.rs`, called from `certificates.rs`): a full page and an empty page past the start answer the stored count, every other page the offset plus the page, and limit 0 the stored count, BRC-100's total in every branch (`test_list_certificates_total_per_page_shape`) | ts-stack@edf6e03, not a charter: `listCertificates.ts:67` answers a short page's length alone, the offset ignored (1 at offset 2 over three certificates, 0 past the end), against BRC-100's `totalCertificates`, "Total number of certificates matching the criteria" (BRCs@5119a9b `wallet/0100.md:2294`), which counts 3 in both; the keeper's reading of 2026-11-03 takes the BRC's definition, a defined field of the protocol | to file: ts-stack, listCertificates.ts:67 answers a short page's length alone where BRC-100 defines the total as every matching certificate, and adopting its own listOutputsKnex.ts `resolveKnexListTotal` (27-41) answers the BRC's total with no change of shape |
| D32 (#915, #981) | a store holds one wallet: a store none of whose users holds anything serves each identity that asks, and is the one's whose write first makes it hold something; another identity is then refused `Error::SharedStore` at every door and in every write of its own, a file several of whose users hold something is not opened, its wallets counted before any statement that could change it (a user that holds nothing is none, #1016), and every write reads inside its own transaction whether a row that makes another user a wallet was added (`src/storage/sqlx/one_wallet.rs`; `a_second_identity_is_refused_and_nothing_is_written`, `a_file_that_holds_several_is_not_opened_and_not_changed`, `the_first_write_after_a_second_user_is_added_is_refused`, `--test one_wallet_tests`; `--test one_wallet_by_holding_tests`) | this differs from the reference, whose store holds several users | ours (#981): one wallet a store, by the owner's word; asks nothing of another SDK |
| P1 (#487) | the work budget per input at the doors (the internalize word pass, the create pre-check's word pass) and the signer (`verify_own`): `work_limit: Some(2^31)`, 2,147,483,648 units, bsv-rs's unit (one per opcode reached plus each byte fed to a hash, signature preimages and cold BIP-143 midstates included, and since bsv-rs 0.10 each byte written onto either stack); and per transaction at the doors, the same 2^31; both are bsv-rs's one policy type since the beta.5 re-pin (`spend_verifier::DOOR_WORK_BUDGET = WorkBudget::new().with_per_input(Some(2^31)).with_per_transaction(Some(2^31))`, bsv-rs #519, #527), charged by bsv-rs's rule: each input runs under the per-input bound alone and its `work_spent` is then added; the input whose charge carries the total past the bound is not judged, `TransactionWorkBudgetExceeded { input, limit, total }`; the signer reads `per_input` alone. Measured at the beta.3 pin on the toolbox's test corpus (1,119 inputs): the costliest input 661, the costliest P2PKH 546, median 3; a P2PKH input of a 10 MB standard transaction 10,000,235; re-measured at the beta.4 pin over `cargo test --features sqlite,remote,bench-support` (1,198 judged inputs): the same 661, 546 and 3; re-measured at bsv-rs 0.10.0 over the unit and integration suites (4,057 inputs judged at 2^31, none refused by the budget): the costliest accepted input 99,901,997 (999 stack elements of 100,000 bytes; 1,997 at 0.9.15), a P2PKH input of a 10 MB transaction 10,000,681 (10,000,501 at 0.9.15), median 26 (5 at 0.9.15); re-measured at 0.12.0 over the same suites (30,139 distinct inputs judged at 2^31): no verdict moves from 0.11.5, 7 inputs are charged more (at most 1.38 times), the same 99,901,997, 10,000,681 and 26 | no work bound in the TypeScript or Go toolbox; the node bounds mempool validation by CPU time (3 ms standard, 1 s non-standard per transaction, `txn_validation_config.h:39-43` at v1.2.3), not by a count; bsv-rs's budget with no default (#472) | ours (#487): 2^31, 21 times the costliest input the corpus accepts at bsv-rs 0.10.0 (about 3.2 million times it at the beta.4 pin) and 214 times a maximal standard P2PKH input, about 1 s of hashing at the measured release throughput, anchored on the node's 1 s limit; the per-transaction total is the keeper's amendment from the node's shape (a 16 MiB frame holds about 160 scripts that could each burn 2^31); an input past either is not judged (`WorkBudgetExceeded`): a door refuses, the signer skips (#461 as amended), the node the backstop; the keeper's word of 2026-10-30 09:4xZ. bsv-rs's stream verifier has no host-verifier hook, so the word pass judges input by input and charges each input through bsv-rs's own `WorkBudget::charge` (public since the beta.6 re-pin, bsv-rs #567, the keeper's shape (a)), in input order against the transaction's `u64` total; the beta.5 port's copy of the rule (`InputJudgements::charge`) is retired with no cause or text moved; before the beta.5 re-pin the port's own sum ran the crossing input under what the total left and answered `WorkBudgetExceeded` with the total as its budget; the door's stream pass reads the structure alone and runs no script, so it spends no budget (the keeper's word of 2026-10-30, structure-only; before the review fix it was a default-mode script pass under the per-input bound alone); bsv-rs's per-transaction budget landed for beta.5 (#519) |
| P2 (#395) | the stack memory figure at the doors (the internalize word pass, the create pre-check's word pass) and the signer (`verify_own`), all through `live_word::judge_input`: `memory_limit: Some(DOOR_STACK_MEMORY_BYTES)`, 100,000,000 bytes on the node's count, one budget over the main and the alt stack with 32 bytes an element over its bytes (`spend_verifier::DOOR_STACK_MEMORY_BYTES`, pinned by `the_door_stack_memory_figure_is_the_node_policy`); before #395 the judge passed `memory_limit: None`, which bsv-rs 0.9.0-beta.5 reads under a word as the same figure. Under the mempool word bsv-rs's policy verdict at the same figure is tested before it, so no verdict moved: 999 elements of 100,000 bytes (99,931,968) are accepted at the live door and 1,000 (100,032,000) refused with `Stack size limit exceeded: 100032000 bytes, the stack memory policy is 100000000 bytes.` (`internalize_judges_the_stack_at_the_node_policy_figure`); the 33.1 MB reader witness (33,110,592) is accepted (`internalize_accepts_a_33_mb_stack_under_the_node_policy_figure`); with the policy verdict lifted at the `Spend` the door builds, the figure declines the 1,000-element stack (`the_door_memory_figure_declines_the_stack_past_it`), at 100,095,968 bytes. From bsv-rs 0.11 (#972) `None` is 32,000,000 bytes, and the budget counts the scripts' chunk headers and what a step holds beside the stacks, a signature check's scriptCode and preimage among them; a spend past it is not judged (`SpendRefusal::Resource`), which refuses the call, writes nothing and is never read as invalid. The overlay evidence runs under the reference's 16 MiB (`SCRIPT_MEMORY_BYTES`), and a spend past it refuses the overlay's answer | the SV node's default `-maxstackmemoryusagepolicy`, 100,000,000 on that count (`src/policy/policy.h:153`; `limitedstack.cpp:194-209`, `ELEMENT_OVERHEAD = 32`), a policy limit; Teranode's 104,857,600; the operator's mandatory `-maxstackmemoryusageconsensus` (0 is INT64_MAX) judges a mined spend; go-sdk's `DefaultMaxStackMemory` is the same 100,000,000; ts-sdk's `Spend` has none by default (per stack, bytes alone), and the TypeScript and Go toolboxes' internalize paths run no script | ours (#395): the figure is the stricter mainnet node's policy, since a door judges an unmined spend under the node's word at tip+1, the policy era (rule 22); explicit, so a later bsv-rs reading of `None` cannot move the door; the consensus knob stays outside the door; the keeper's reading of 2026-11-01 10:5xZ, which the owner may overrule |


## 8. Rows with no test

| row | section |
|---|---|
| every other `begin` is banned (`clippy.toml`); the gate is clippy with `-D warnings`, not a test | 2 |
| no service or tracker await while the writer or a `write_tx` is held | 2 |
| an acceptance never lifts a `completed` transaction, never reopens a `doubleSpend` request (the `NOT IN` guards of the after-broadcast write) | 6 |
