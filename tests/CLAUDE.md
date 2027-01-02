# Integration Tests

> End-to-end and cross-SDK integration tests for the BSV Wallet Toolbox.

## Overview

This directory contains 9 integration test files (~6,700 lines total) covering concurrent storage safety, chain reorganizations, monitor daemon lifecycle, service error handling, BEEF format edge cases, double-spend detection, error type construction, and cross-SDK test vector validation. Tests use in-memory SQLite databases for speed and isolation, with `mockito` for HTTP mocking and `MockWalletServices` for service layer stubs.

## Running Tests

```bash
cargo test                           # All tests (unit + integration)
cargo test --test services_tests     # Single integration test file
cargo test --test concurrent_tests   # Concurrent storage tests
cargo test --test test_vectors       # Cross-SDK test vector tests
cargo test -- --test-threads=1       # Serialize tests sharing resources
cargo test -- --ignored              # Run network-dependent tests only
```

Most integration tests require the `sqlite` feature (default). The `valid_create_action_args` module in `test_vectors.rs` requires the `remote` feature. A test that opens a `StorageSqlx` carries a `sqlite` gate (the file's `#![cfg]`, or the module's or statement's), so `cargo test --lib --tests --no-default-features --features remote` builds and runs; CI's `Test Suite (remote only)` job runs it (#429, #612).

## Files

| File | Lines | Tests | Feature Gate | Purpose |
|------|-------|-------|--------------|---------|
| `concurrent_tests.rs` | 1053 | 10 | `sqlite` | Thread safety and concurrent access to `StorageSqlx` |
| `reorg_tests.rs` | 765 | 10 | `sqlite` | Chain reorganization handling via `ReorgTask` |
| `monitor_tests.rs` | 527 | 8 | `sqlite` | Monitor daemon lifecycle, task execution, callbacks |
| `error_recovery_tests.rs` | 590 | 10 | none (one test under `bench-support`) | Service layer HTTP errors, adaptive timeouts, EMA |
| `services_tests.rs` | 949 | ~58 | none | Service creation, provider config, result types, nLockTime |
| `test_vectors.rs` | 2059 | ~40 | none/`sqlite`/`remote` | Cross-SDK test vector validation (7 vector files) |
| `storage_wire.rs` | 617 | 42 | `remote` | Recorded JSON-RPC request witnesses for every remote storage method |
| `list_actions_no_txid_tests.rs` | 313 | 5 | `sqlite`, `remote` | An action with no txid over the storage client (#1004): its txid as this crate's store writes it, empty, null or absent, by a label and with none, beside the store's own list; the same of the rows of `find_outputs` and of a sync chunk, where a transaction's empty txid stays an empty text and is stored as one; a text that is no txid is refused |
| `find_over_the_client_tests.rs` | 881 | 6 | `sqlite`, `remote` | EVERY `find_*` CALL OVER THE STORAGE CLIENT beside the same call of the store behind the server (#999): each filter it takes alone and together, each status, the time, the order and the pages, the same rows whole and the ids each is to answer, a line a case; and the whole row `find_transactions` answers. A new filter is a case there |
| `beef_edge_cases.rs` | 309 | 5 | none | BEEF format edge cases and serialization roundtrips |
| `double_spend_tests.rs` | 309 | 5 | none | Double-spend detection data structures and status enums |
| `error_path_tests.rs` | 250 | 5 | none | Error variant construction, Display, conversions |
| `arcade_status_vector_tests.rs` | 443 | 5 | none/`sqlite` | Arcade's status words through every toolbox surface (`tests/vectors/arcade_status_verdicts.json`: 59 recorded bodies and the latch sequence) |
| `run_node_word_kept_tests.rs` | 1530 | 23 | `sqlite`, `bench-support` | WHAT A LATER WORD LEAVES OF A NODE'S WORD, step by step, a line a step: a payment of the wallet's own (posted, or known by the memory alone) beside a received one, first `seen` or `accepted`, then a refusal, a double spend or an "unknown" of the same service or of another, told, pushed, in a post's answer, or read by the id ahead of a child's post; a block that leaves; a pushed double spend beside one in a post's answer; what frees or ends a payment all the same; a received one refused after `accepted`, over twelve days: offered eight times where each is refused and then no more, each day where nobody answers, with no coin of the wallet's held; and which presentation says how a received payment arrived. The scenes of a received payment run beside each other (`side_by_side`), so the services' wait for a node's word is waited out once a test |
| `received_take_tests.rs` | 227 | 8 | `sqlite` | What a received payment is taken on: held on a broadcaster's receipt, taken by each later word of a node, and the typed read of each standing; how often each pass asks about a held one no source knows |
| `received_take_option_tests.rs` | 137 | 4 | `sqlite` (one more with `remote`) | `WalletOptions::received_take`: each value at the receive door, over a store, a manager and a remote store |
| `received_take_kept_tests.rs` | 236 | 4 | `sqlite` | The store's value of `received_take` is the truth (#1101): a second process builds a wallet with no value named over the file of an open one, and the value, the payment's row and what a plain spend through each is offered stay, at each of the three; a value named is written and a change said once; a store never given one reads `Node`. The second process is this binary, `the_second_process` |
| `received_again_tests.rs` | 124 | 6 | `sqlite` | A held payment presented again: the status sources are asked about its id, once in five seconds, and nothing is posted, by what the broadcaster and the source received; the send-waiting pass offers it still |
| `received_answer_tests.rs` | 127 | 2 | `sqlite` | The held answer word for word: on a broadcaster's receipt, a node's word, a checked proof, and presented again |
| `received_door_answer_tests.rs` | 671 | 5 | `sqlite` | THE TABLE of what the storage trait's `internalize_action` answers (#1010): 30 roads of the receive door at the three settings, each the two fields as answered, what `answer()` reads them as, and what the store says of the payment right after: a take is answered of a payment held as taken, of the wallet's own action, and of nothing else. On the six where the call hears of a take, or a source has one, and the store holds the payment (a deferred proof beside a proven rival among them), the wallet's refusal, and the presentation or the pass that takes it; and a state that cannot be read, answered as held at each setting |
| `received_answer_wire_tests.rs`, `vectors/received_answer_wire.json` | 124 | 2 | none/`sqlite` | The same answer across the storage wire: a local store's JSON byte for byte, and those bytes, with answers other stores give, read back by the call |
| `received_beside_proven_tests.rs` | 408 | 6 | `sqlite` | A received payment beside another transaction that spends its coin: with a checked proof, held and then ended at the depth; with none, as it was; the same when its own proof is taken back |
| `one_coin_once_tests.rs` | 795 | 11 | `sqlite` | One coin is spent once in a bundle: every cell of the coin's maker (with a proof, without, by txid alone), its two spenders (proven or not), what is built on them, the order of the rows and what the store holds, at the store's receive door, the wallet's own and `createAction`; the same with two coins, with two proven spenders, and with one of the two in the store alone, which refuses no payment, and an action over a coin of the one with no proof; the same where a spender names a path that does not hold it, where no input of the action reaches either, and with one transaction that names a coin in two inputs, all refused; and an action over a coin the store holds free and over what spends it, refused. Pairs the store alone holds: `src/storage/sqlx/create_action/tests/stored_spenders.rs` over `fixtures/data/stored_spenders.txt`, 1,618 recorded answers (`UPDATE_STORED_SPENDERS=<folder>` writes those of the version under test) |
| `one_spender_over_time_tests.rs`, `common/spenders.rs` | 1349 | 24 | `sqlite` | The one offered of several that spend one coin stays the one offered once an action is built on it (#1090): an own action started or brought back, a received one brought back, its word written over, a sync, a proof taken back, a coin of the other named; an action over an output of the payment that was never the wallet's, signed or not, beside a rival, and where the payment ended; a proof the status review checks; an action refused over a coin that what pays for it spends; what the receive door and the wallet's own answer of the other, held by the name of the one offered, or by none before that one is signed, and the two ways it is taken; the time and the place kept, and their end; every road that makes a payment stand. The same over made sequences of events: `src/storage/sqlx/contested_change_over_time_tests.rs` |
| `named_coin_tests.rs` | 502 | 9 | `sqlite` | A coin an action names is asked about by its maker (#1128): of a payment that waits, that ended, or that is built on one of these, with a row of the coin or without, or the maker known by the call's bundle alone; never sent, not signed and sent: refused by name, nothing written. One whose maker has a checked proof here is given, whatever it was built on. One whose maker the call alone brings, beside a mined transaction that spends its coin, or an offered one, is refused, and given where it shares no coin with these. One that waits and stands on an ended payment has one refusal, that of a coin that waits |
| `one_spender_offered_tests.rs` | 407 | 13 | `sqlite` | Of the payments of a store that spend one coin, one is counted and offered (#1090): two, three linked, rings and chains, in every order of their words, the first word taken back by its node among them; the mined one, a deferred proof among them; what is built on a withheld one; the wallet's own action; no word at all; a basket's coin; two coinbases; and a call that names a coin of one that waits, refused by name |
| `immature_coin_tests.rs` | 170 | 1 | `sqlite` | Today's answer for a coin the chain does not let be spent yet (#1087): counted, listed, offered, its payment refused by the node and failed, and the coin offered again |
| `received_proof_taken_back_tests.rs` | 379 | 6 | `sqlite` | What a received payment reads as after the store takes its proof back (the pass, a reorganisation, a review), by what else is known and by the word the store asks, and what the change of an action over it may do |
| `received_confiscation_tests.rs` | 269 | 6 | `sqlite` | A payment received in a confiscation transaction: refused unproven, a proven payment as any other before and after 1,000 blocks, counted and not offered once its proof is taken back, over a store an earlier version wrote and one a sync filled; then reached by no road at any setting, the label or not, and read as waiting for its proof (120 cells) |
| `received_table_tests.rs`, `common/received_roads.rs` | 992 | 14 | `sqlite` | THE TABLE of a received coin (#1088): each value of `ReceivedTake` by the payment's word, the road to its coin (picked, must-spend, named in `inputs` from a basket or the default one, the public allocator) and what the action names of the rule (nothing, whole, this payment, another): 300 cells, each what is counted, what the action does and whether it then carries the label. Beside it one test for each thing the default does: a person paid pays on and on again, the pick's order, a payment over an unproven parent, or of unknown arrival, on every road at every setting under each word (360 cells: spent before its proof under the label alone, from a node's word on), a row a sync or an earlier version wrote, a store opened read-only that has no record of an arrival, a synced coin whatever its purpose, a basket insertion over a held row, a coin of the wallet's own action |
| `received_standing_tests.rs`, `common/received_scenes.rs` | 623 | 6 | `sqlite` | THE READ TELLS THE TRUTH (#1102): `received_standing` and `received_payments` beside what an action is given, 780 cells: the three settings by 13 scenes (each word, over an unproven parent, no record of the arrival or one that says nothing, beaten, held again, built on a held one, mined unchecked) by the five roads, with the label in each form and without; a payment whose change is withheld beside an own action over one coin, until that action is over; and the call through a manager and a remote store. The scenes file is shared with the table's and the ground's tests |
| `received_amounts_tests.rs` | 357 | 6 | `sqlite` | What `received_payments` says of the coins (#1114): the amount beside what `listOutputs` counts over every basket, for a coin relinquished, one whose basket was deleted and a payment held back; `pick_waits` and `allocator_waits` beside each allocator between a node's word and the row's move; and the wallet's own change beside each payment it waits for, at every setting |
| `received_named_payments_tests.rs` | 880 | 7 | `sqlite` | The word for one payment (`underReceivedRule:<txid>`): two received payments below their proofs, the wallet's own change on each and on both, and a proven coin, under six sets of labels at every setting, over proven parents and over one with no proof (576 cells); a form with no txid after it refused with nothing written; change over several payments; beside a payment no node holds; a label that names an action of the wallet's own, a proven payment or a txid not held answers as none does; and of two payments that spend one coin, the label of the one that waits opens no coin of it, by the pick, the must-spend list and by name, and that of the one offered gives its own (540 cells); and of a payment made on one that is `failed` in this wallet no label opens a coin, by any road (60 cells) |
| `received_ground_tests.rs` | 360 | 4 | `sqlite` | What is built on a received payment that another's checked proof has beaten, or that is held again with no node's word: offered to no action, on every road at every setting; the same of such a payment over an unproven parent, its own coin and what is built on it |
| `received_spend_tests.rs` | 350 | 7 | `sqlite` | What may be done with a received coin at each word, and with the change of an action that spent it |
| `taken_by_tests.rs` | 135 | 2 | `sqlite`, `bench-support` | Whose word each provider's success is, from recorded answers |
| `node_word_post_tests.rs` | 494 | 9 | `sqlite`, `bench-support` | The receive door's post ends on the first word of a node, or five seconds after a receipt of the bytes, and holds no other call; a repeat's ask is one read of each source, and ends and holds the same; timed |
| `absent_tests.rs` | 588 | 5 | `sqlite`, `bench-support` | "Absent" is every status source's clean answer (#943): the real ladder over twenty-five tables of answers, read by the ladder's answer, the offer of a forgotten payment, the two retire calls and the end of a received payment; a batch cut short; and a payment a broadcaster may hold, which no absence ends |
| `offer_again_tests.rs` | 1122 | 28 | `sqlite` | The offer-again schedule over a store (#943): when a payment is read, asked after and offered, what an offer may change, the end of a received payment nobody took, what resets a count, the host's pace, `abortAction` and the retire calls at every step, silent broadcasters. The function's own rows are `tests/vectors/reoffer_pace_vectors.json`, read by `cadence.rs`. The clock is moved by `common/offer_clock.rs` |
| `scorecard/` (`main.rs`, `world.rs`, `net.rs`) | 2463 | 27 | `sqlite`, macOS | The scorecard: eleven things that go wrong for a payment, each row a real wallet and monitor over a simulated week, asserting from which minute the balance and the statuses are the truth again. With `SCORECARD_SKIP_STEP=1` each row's own step is left out and every row fails; `SCORECARD_DAYS=30` prints a month's posts. Every row is `#[ignore]`d (about a minute each): `cargo test --release --test scorecard -- --ignored --nocapture`. `net.rs` stands in for the process's clock and for the network |
| `standing_payments_tests.rs`, `common/standing.rs` | 997 | 22 | `sqlite` | WHAT STANDS HOLDS ITS COINS, AND ONE COIN IS COUNTED ONCE (#967): no date opens a spent coin; each way back of an ended payment is recorded beside the one that holds its coin; of several on one coin one is offered; a payment built on an ended one is withheld, and a mined child shows its parents. A kept payment the network takes after its abort, reviewed or not, taken or proven: its change is listed, counted once, and funds the next action by its outpoint (#969). A success reported, naming no broadcaster, for a payment its abort ended (#992): back whole where its coin is free, nothing changed where a block holds another spend of it, never a request that waits beside ended rows; and the status reads the Monitor's proof task makes of it over twelve blocks: none where nothing changed, those of a payment posted and taken where it is back, none once proven |
| `older_version_writes_tests.rs` | 130 | 4 | `sqlite` | Stores this version opened and the published 0.13.10 then wrote to (`fixtures/data/older_version/*.sql`, its README says how each was made): opened again, no input is missing, and a coin a payment that stands spends stays closed (#967) |
| `ended_parent_at_opening_tests.rs`, `common/ended_parent.rs` | 509 | 11 | `sqlite` | A store the published 0.13.10 left with a payment that stands built on an ended one: after the opening alone, with no service asked and no monitor pass, an action at once takes the good coin beside it; the opening writes the two records and moves no other row, the next one writes nothing, nor does one of a store this version made, one read-only, or one where a broadcaster calls the payment mined; beside a process that holds the write lock it opens at once, the records left to the next opening, and asks for no lock where none is owed; two processes at one moment write them once; `migrate` alone writes them; and which of the payments the index of inputs alone shows is found |
| `ended_parent_at_pick_tests.rs` | 316 | 8 | `sqlite` | The same stores opened beside a process that holds the write lock, so that the opening left its records: with no second opening, review or call of a host, the first action takes the good coin and writes them; a coin that must be spent is refused, and the refusal writes nothing; a listing and the balance before it write nothing and count that change still; at a fault of the records the action pays from the good coin and none is left in part; a payment that does not read is named once, by the first pass that runs whole and by none cut short; and two processes that both left them pay at one moment, each record there once |
| `ended_parent_roads_tests.rs`, `common/ended_parent_roads.rs` | 1353 | 17 | `sqlite` | What every road of an action answers where C stands on the ended P, recorded or not (a fault of the write, a row that does not read, no ended request, chain evidence, a spend `tx_inputs` alone shows): it pays from the good coin or is short, and an output of C that is named or must be spent is refused; where P's row is not `failed`, C is spent as any other. `noSend`, unsigned, by default, delayed, a later `sendWith`, must-spend, each followed by the passes, the abort and the next action, a row a step with the bytes handed out, the coins held and every service call. The same for D two links below P. What was left over C: neither signed nor sent, ended by the review where P is over and left where it is not, and sent once C is proven |
| `ended_parent_proven_tests.rs` | 236 | 5 | `sqlite` | C has a proof in the store and P is `failed`: C's coin named with an `inputBEEF` older than the proof is spent on every road, and what was made before the proof came is signed, queued and posted, each bundle handed out or posted without P; the caller's bundle with P by its txid alone; a stored proof nobody has checked; and the store says in its answer that it cut the bundle, the wallet reading no request, over a store of this process and of another (`common/forwarding.rs`) |
| `ended_parent_waiting_tests.rs` | 542 | 16 | `sqlite` | What the review does of an action that waits over the failed P, and its coins: left while P may come back (three ways), posted or signed once it is back, ended once it is over, aborted by its host at any time; one that does not read, or whose end cannot be written, stops no other, and what is built on that one is left with it; of two faults of one review the first is answered; a busy store ends the pass and the next begins again; one that names an output the store holds no row of is ended, and one whose maker the call's bundle alone brought is left until its host's abort or, not signed, the age-out; a send at once asks nobody; a posted one is not ended; one two links below is; one named beside a new action refuses the call; and a queued send reads no bundle of what it names where no payment failed |
| `ended_parent_unreadable_tests.rs` | 303 | 3 | `sqlite` | The same stores with a row on the opening's way damaged (a status, a txid, a word, a transaction's bytes, the proof gate's height): each opens by `make_available` and by `migrate`, names the payment it left once, pays from the good coin, and records the good pair beside a damaged one |
| `opening_names_the_row_tests.rs` | 217 | 3 | `sqlite` | A store the published 0.13.10 left with one row's `txid` stored as bytes, in each of the three tables the first opening reads: `make_available` and `migrate` refuse it with an error that names the table and the row's number, and of several rows the first and how many; the store's rows stay as they are and the next opening writes nothing; once the row is text the store opens with that row's inputs in the index |
| `one_wallet_by_holding_tests.rs` | 582 | 17 | `sqlite`, `remote` | A user that holds nothing is not a second wallet (#1016): stores the published 0.13.10 left after one read with another key, before the owner's first call or after it, open for their owner; one nobody holds anything in, its one user a stranger's among them, serves every key that asks and is the first's to hold, by clones or by two openings, a write that waited refused by what it reads; two wallets are refused and counted; every table with a `user_id` is decided here; an open store's write is refused once another program adds another user's row to any table that makes it a wallet; a wallet or a manager destroys no store of another's |
| `one_wallet_tests.rs`, `common/several.rs` | 1177 | 11 | `sqlite`, `remote` | A store holds one wallet (#981): a second identity is refused at every door; a file of two wallets with history is not opened by any constructor, its bytes compared, after a write a crash cut short, while another program holds it and by a link among them; where a second user is added to an open store, its first write is refused with nothing written and it answers nothing after (`answered`: a new method is added there, and to the lists of those that answer) |
| `one_user_signing_tests.rs`, `one_user/` | 2639 | 7 (3 ignored) | `sqlite` | The answers of the store before #915's named changes, kept (`fixtures/data/one_user_*.json`): the doors of a signed transaction over a request in every word and shape of bytes, what follows each outcome, what meets each state, and what a signed transaction spends beside its action's coins. The three whole sweeps are ignored, a sample beside each; where this version must differ is kept apart (`*_named.json`) with its reason. `UPDATE_ONE_USER=<folder>` writes the answers of the version under test |
| `one_user_named_tests.rs` | 198 | 3 | `sqlite`, `remote` | The named changes, one test each: the age-out pass leaves a payment that waits to be sent, a signed transaction spends its action's inputs, a word about a transaction not held is refused |
| `outputs_total_tests.rs` | 291 | 5 | `sqlite` | A request's outputs total at most the whole supply: refused by name at the four doors, with an input of the caller's own or none, no row written and no permission asked; the supply itself, with no coin, is short of funds with its figures right. Also run with `--release` |
| `stored_amount_sync_tests.rs` | 446 | 5 | `sqlite` | A store that holds a row whose amount, index or height is none, copied by each of the four calls: everything else arrives, a basket's figure as a new basket's, and one warning a copy says what was left out |
| `stored_amount_tests.rs` | 448 | 7 | `sqlite` | A stored output row that holds no amount: not in `listOutputs`, its total or the balance, left out of its action in `listActions`, named in one warning a call; and a sync chunk whose output, commission, action, proof, basket or request holds a figure out of its range is refused by the row's name, nothing stored |
| `stored_bytes_tests.rs`, `common/kept_net.rs`, `common/recorded.rs`, `vectors/stored_bytes.txt` | 1293 | 21 | `sqlite` | A stored transaction's bytes are used only if they hash to its txid (#977): a coin whose maker is stored with no bytes, with another transaction's, or with its own in one row of three, by every road of `createAction` to it, signed at once and later, each answer recorded beside what the call left; the same of a coin mined in one block with another, whichever is walked first, and of the parent of an unproven coin, which a listing and a queued post ask the services for; services that give another transaction's bytes; what a fetch leaves beside a held proof and what a bundle is over one the headers refuse; an action whose rows spell its txid differently; and what a listing's bundle, a listing of actions, a review, the compaction and a proof taken back make of such rows. `UPDATE_STORED_BYTES=<folder>` writes the answers of the version under test |
| `posted_bytes_tests.rs` | 712 | 22 | `sqlite` | What leaves where a payment's rows hold other bytes than its txid's (#977): nine roads that post (the send pass, a `sendWith` alone, beside a new action and beside a signed one, queued by either, a payment offered again, a lost proof's announce, a host's own post) by ten states of its two rows: what the broadcaster was handed and for which txid, what the store then holds and has heard, the payment's coin and change, what its person reads and what an abort answers, recorded in `vectors/stored_bytes.txt` too; two sent together, one of them so; and a host's post that names a transaction its bundle does not carry, by what the store holds of it |
| `proof_of_every_status_tests.rs`, `common/mined_net.rs`, `vectors/proof_of_every_status.txt` | 198 | 10 | `sqlite` | A CHECKED PROOF OF A TRANSACTION THE STORE HOLDS, WHATEVER ITS STATUS (#942): eight statuses by six requests by five roads (handed to the store, the proof task, the event stream, `internalizeAction`, two simulated days of the Monitor): the transaction's status after, its change, who spends its input; and what becomes of a later payment of a coin the failure gave back. `UPDATE_PROOF_OF_EVERY_STATUS=<folder>` writes the answers of the version under test |
| `kept_proof_tests.rs`, `common/mined_scene.rs` | 619 | 15 | `sqlite` | What follows a payment that failed here and is mined (#942): the daily task asks once a day and keeps what it finds; a proof is kept and completes nothing from other bytes; its input, its change counted once, `listActions` and `sent_standing`; the same proof again; a later payment of its coin ended in the write that completes it, what is built on that one, and one with a checked proof of its own, which a status review and the proof task then leave ended; a stored proof of the same block with another root; a coin marked spent with nobody named; the proof that ends a later payment; and `internalizeAction` naming it, with a checked proof, a deferred one and none, and naming a received one |
| `unchecked_proof_tests.rs` | 298 | 9 | `sqlite` | A proof the headers refute, and one of a block that has not aged, complete nothing and open nothing, by every road that brings one, each beside the same cell with a checked one (#942) |
| `restarted_host_tests.rs` | 261 | 7 | `sqlite` | The daily task of `nosend` requests on a host stopped and started every hour for two days, on one never stopped, and over a store that keeps no last run, on a clock moved by hand (tokio's `test-util`): when each proof is asked for, with the providers down, and after a stop in the middle of a run (#942) |
| `synced_bytes_tests.rs` | 1020 | 19 | `sqlite` | What a sync makes of a row whose bytes are not its txid's (#977): another transaction's in a mined coin's action, request, proof or all three and in a waiting payment's action, request or both, and none in any, each by what the receiving store held (no row, the right copy, another's, none): the rows after, what the sender is told, what an action, a listing, a send pass, an abort and the unfail pass then do; and what a chunk carries from rows that hold such bytes, recorded in `vectors/stored_bytes.txt` too; a payment no store holds the bytes of, over three stores; bytes a service gave one store, at the next after a sync that asks for every row, the copy's stamps and every other column as they were, by an action completed or failed since, and a newer held row that takes them from an older one of the chunk; what notes a payment (other bytes on a request alone do not where another row holds the right ones) and the writes that end the note (a chunk of requests alone, a listing's fetch); an action that names no txid, and a row of none or an empty one, merged whole by its stamp; and every other column of a row stored without its bytes |
| `synced_output_txid_tests.rs` | 508 | 8 | `sqlite` | The outpoint of a synced output (#1001): an action a backup took before it was signed, by whole syncs and a row a chunk, its rows' `txid` and `listOutputs` (alone, with locking scripts, with entire transactions) beside the first store's; a held row with no `txid`, read by its transaction's before a sync, mended by the next with its stamp unmoved, and found by its outpoint; the backup made active, and its coins spent by name and by the pick |
| `stored_number_tests.rs` | 318 | 4 | `sqlite` | A stored output of no amount or no index, a fraction or a text among them: in no listing, no count and no pick, named in one warning a call; an action's figures that are none, listed as ones not set; and every listing, copy and pass answers whatever a number of one row holds |
| `received_amount_tests.rs` | 158 | 3 | `sqlite` | The amounts a received payment brings: above the supply, one or in total, refused with nothing written, by a proof or none; the supply itself taken whole |
| `abort_post_record_tests.rs` | 2715 | 31 | `sqlite` | `abortAction` beside the record of a post (#945): the table of what it answers and frees for a payment in each state a post leaves it (never posted, `noSend`, taken, refused, the answer lost, one broadcaster silent, by `signAction`, a `sendWith`, the Monitor, an earlier version); which answers mean "keeps nothing"; what the next post's words settle (a post with no words, one cut off, a parent and child sent together, a payment carried in another's bundle) and what keeps the refusal (a post not reported, a silent broadcaster no later post names, a later word that keeps something); each of the six paths that post recording every broadcaster it tried; the `post_record` read with the reference's `submissionStarted` note; and the posts in flight: thirteen pairs of posts of one payment in both orders of report (refused while either is out and after both reported a refusal, granted once a post alone is refused), a post dropped or erred holding nothing, and an abort that reaches the writer ahead of the last post's words; and the rule that excludes an abort and a post (round 4): an abort of the payment, or of an unproven ancestor carried whole, that commits after a path read its request ends that post (nothing posted, by path), the wallet's post holds a grandparent from the write of its start, and the receive door given its services after each of its wakes in turn posts only what is written as leaving and in flight; and round 6: a refusal heard beside another post of the payment, or in a bundle's post that carried it, undoes no word, a carrying post's report is kept whatever started since, and a stored `sendWith` with nothing left to send writes no start; and round 7: a post that presents no guard is never alone and leaves none alone, and the record goes with a sync to a backup |
| `real_ladder_abort_tests.rs`, `common/real_ladder.rs` | 533 | 5 | `sqlite`, `bench-support` | `abortAction` after posts through the crate's own `Services` and provider types over recorded answers, nothing leaving the process (#1021): every rung refused, one silent, one took it, the first says double spend; each ladder and both `PostBeefMode`s, by the wallet's door and the monitor's pass |
| `heard_record_tests.rs`, `common/with_and_without.rs` | 936 | 15 | `sqlite`, `bench-support` | The record of what each service said of a payment (#1094) as the posts of a store leave it: named before the bytes leave, after a cut, not called, carried, synced, not listed; and as a word heard outside a post leaves it: each word Arcade pushes, of another transaction, after a take, after a cancel, "I do not have it" from the proof pass, and no stamp moved; `sent_standing` reads each as it is kept. The second file runs every scene of the abort's suite (the eight files of `the_abort_answers_the_same_with_and_without_the_record`, and `abort_action.rs`' own) with the record, without it and with one that says all, by a trigger of the scene's store: a scene added there is added to its file's list |
| `sent_standing_tests.rs` | 1444 | 26 | `sqlite`, `bench-support` (one with `remote`) | WHERE A SENT PAYMENT STANDS, row by row (#1094): what `sent_standing` answers of a payment not signed, queued, kept, out, refused, unanswered, taken, built on, ended by each cause (each way one never signed ends among them), brought back by a take, beaten (by the depth of the rival's proof, and beside its own), mined, with two rows of one txid, with a service kept under two names and with two shown by one, with a word kept beside its service's later one, kept (`noSend`) with its block gone, and beside every row the abort: granted, on a copy of the store, where the read says it is open, refused on the store itself where it does not. A new state or a new reason is a row there |
| `host_post_tests.rs` | 604 | 14 | `sqlite`, `bench-support` | A host's own post (`host_post`, `HostPost::report`, #1020) through the same ladder (`common/real_ladder.rs`): alone and refused frees, taken moves the status, one rung silent holds, beside the send-waiting pass or a wallet's `sendWith` it frees nothing, an ended payment is not posted; each beside what the calls before it did; and what another process on the file reads (two openings of it), with its limit: two processes posting one payment at once; and a read after a post that failed whole, which says that its words are older |
| `host_post_held_tests.rs` | 507 | 7 | `sqlite`, `bench-support` | What a host's own post is about (#1020): the payments held at its start. A named transaction not held still has its words recorded on what it carries; one that enters while the post is out (received, `noSend`, a sync) is not reported on; a txid in upper case; one held with no request; and a fault in each write of the report, which frees nothing |
| `abort_ends_the_send_tests.rs` | 145 | 4 | `sqlite`, `remote` | An aborted payment is never posted, over a local and a remote store (#975) |
| `ends_with_its_ancestor_tests.rs`, `common/end_roads.rs` | 728 | 9 | `sqlite` | A payment that ends takes what is built on it with it in the same write (#944): twelve roads, each with a `sending` child and an unsigned grandchild, whose own coin is free in the write on every road but a sync's, a fault between the two ends leaving neither, `doubleSpend` kept, a request that waits beside a `failed` row ended once, and the reason of a request the pass does not offer written once |
| `kept_name_doors_tests.rs` | 130 | 4 | `sqlite` | A service whose name begins `kept:` has no row of `broadcast_seen`, by each door that hears a service: a pushed take, a pushed refusal, a post's answer, an answer by the id |
| `ended_record_tests.rs` | 1487 | 29 | `sqlite` | Why a payment ended, on record beside its row (#948): over the twelve roads of `common/end_roads.rs`, the abort and the age-out signed or not, a received payment that lost, a sync with and without the abort's mark; the services' words kept; cleared by each of the four roads back; left by both purges and a reopening. And the words by which services had it, gone in the write that ends it on every road, a cut proving the one write; what one brought back starts with; a kept word that keeps a received payment's hold; the words of a row that still stands left by a posted payment's abort, a sync and a refusal that ends no row, and a word pushed right behind an abort; a `mined` word with no checked proof read by nothing once its payment ended; and the request an abort ends beside a standing row, posted by nobody and still asked about. And what a host reads of it: each way a received payment ends, by `received_standing`, none of one that stands; a line left standing on a payment a rival beat, ended by the review or a host's retire; and the end of a line that a sync brings, by what the receiving store knows, an abort's mark that comes a chunk later among it. And what a record names: a rival while its proof stands and none once its block left, each other way the payment ends and for what is built on it; no payment that another row of it keeps, by every road and a sync; and no cause of a received payment for one sent |
| `unfail_stamp_tests.rs` | 202 | 2 | `sqlite` | The unfail pass's attempt and time on a request (#948): written where it still reads as asked; where a proof completed it, it ended again or it is gone while the services answered (`common/abort_take.rs` writes that ahead of the answer), it is as that write left it, and the pass says so once |
| `coins_of_an_ended_payment_tests.rs`, `common/coins_back.rs` | 1199 | 29 | `sqlite` | WHERE THE COINS OF A PAYMENT GO WHEN IT ENDS (#989), each coin, the balance and every service call read in the write that ends it, at the Monitor's next pass and a day later: on a competing spend's checked proof, by each road (a stranger's, a payment in, one of this wallet completed), the other coins are free in that write with nobody asked, an explorer down or not, and those of what is built on it; not one that a standing payment or the proof spends, nor one that an ended payment a node has spends too; ended on a name, a refusal, a retire or an abort, as the store does for each; and an action never signed that ends with its aborted parent, whose other coin is free in that write, beside a signed child, which keeps its own, and a coin another payment spends; and a payment signed with `noSend`: it ends on that proof too, a rival an event names has its proof asked for, its abort is closed meanwhile, also where the headers refute that proof, and with no rival it stands until its abort |
| `evidence_kept_tests.rs` | 677 | 7 | `sqlite` | What both purges leave, in both orders, at thirty days and at none (#1000): the request of an ended payment whole, a copy that hashes to its txid of every transaction the store held bytes for (one payment of every kind, and a store shaped as an old one is, its rows without bytes), what each payment paid and its proof; the record of a hand-over decides nothing; a rival's bytes outlive its proof |
| `held_descendant_tests.rs` | 494 | 8 | `sqlite`, `bench-support` | A payment a broadcaster may hold ends on evidence alone (#944), through the real ladder over replayed answers: a held child under each road that ends its parent, by who wrote the take, by each answer of the status sources; a competitor's proof at the depth ends it, one short of it does not; its own proof or its parent's raises the parent; one held through its child is refused by the abort and the retire |
| `held_at_the_doors_tests.rs` | 903 | 16 | `sqlite`, `bench-support` | The abort and the host's retire read `held.rs` alone (#944): a payment a `completed` one is built on is not aborted, that one's proof checked or not; one another's checked proof has beaten ends by either door with what is built on it, in one write, and the lost coin stays closed; a taken request beside an ended row is not retired; no coin is given back once a mined grandchild shows it spent, nor on an explorer's word where a proof shows it lost; an old word of a status source keeps no beaten line; `raise_if_held` applies a take as every other, a word not applied is not recorded and changes no later answer, and none raises a beaten payment; no cut of any road that ends a line leaves the lost coin to be offered; a beaten payment never sent, with a take on record, is refused by the retire |
| `retire_that_could_not_look_tests.rs`, `common/coins_back.rs` | 105 | 3 | `sqlite` | A host retires a payment a status source has, beside a stored rival whose root no header service answers for: nothing ends and the answer says so; asked again, it ends where the root stands and is alive where it does not. The kit is a wallet over services that answer each transaction and coin by name, and reads the coins, the balance and who was asked |
| `judged_chain_tests.rs` | 314 | 6 | `sqlite` | A host retires exactly the set it judged (#1027): a child built since the listing, by the same store or by a second opening of the file, refuses the retire by name; a root a source holds is raised and nothing retired; a held member is left and named, with its root where that stood |
| `whole_index_histories_tests.rs` | 157 | 1 | `sqlite` | The index of inputs (`tx_inputs`) stays whole over random histories of two syncing stores (#967) |
| `fixtures/` (`main.rs`) | 2850 | 17 | `sqlite` | Recorded storage fixtures (`fixtures/data/storage/*.json`, `fixtures/README.md`); `fixtures/storage/must_spend.rs` holds the twelve must-spend list tests of the offering call (#353, a fixture per rule and the consumers' case of bsv-wallet-cli #313); `fixtures/storage/door.rs` holds the eleven post-door tests (#66; the composition's post note, #187) and the four door fixtures `door_build_then_post.json`, `door_composition.json`, `door_post_twice.json`, `door_template_refused.json` |

The services ladder replay (`fixtures/ladders.rs` with `ladder_stall.rs`, `ladder_pool.rs`, `ladder_lock.rs`, `ladder_cut.rs` (a cut answer's head flushed before its fault, #479; its thousand cuts reach no crate feature, so they run where `sqlite` is on and are ignored in the remote-only build, #634); scenes under `fixtures/data/ladders/`) runs as a lib test, `cargo test --lib ladder_fixtures`, hosted by `src/services/ladder_fixtures_tests.rs`, whose `services_at` builds each scene's `Services` over one process set of shared clients (`SharedClients::building`, #634: a client build is a TLS context on the ubuntu runner); its rules (the 2000 ms client deadline, `delay_ms` past it a scripted timeout, a fault at the deadline where the scene scripts an answer read as a runner stall and the scene replayed once more, named on stderr) are in `src/services/CLAUDE.md`. How many replays a stalled scene gets is `LADDER_FIXTURES_STALL_REPLAYS` (`ladder_stall.rs`, `stall_replays`): one when unset, the local run; CI's two steps that run the lib tests set two (#513, push run 41183213380 stalled one scene 2001 ms then 2106 ms). The margin is `LATE_SLACK_MS` (100 ms) against the 2000 ms deadline, which does not move. A stall past the last replay fails with `RUNNER STALL, not a ladder verdict` at the head of the message; a ladder's difference is never replayed. Under #651 the same pattern covers the four slow services tests that reach no crate feature (the 81-row status table and the rule-28 utxo table in `src/services`, the ladder lock and the ladder replay here): they run in the `sqlite` Test Suite job and are ignored with their reason in the remote-only job, and `tools/ignore-sites` (its cases in `tools/ignore-sites-test`) refuses a confined site the `sqlite,remote` build does not run, matching the site by its full module path (through `#[path]` and inline mods) against the tests of its own binary, not its name alone nor another binary's test of the same path (#693). A site is a `cfg_attr` whose parsed predicate (`feature` leaves under `any`, `all`, `not`, spacing aside) is false under the job's features and true under the other job's, with `ignore` anywhere in its list (`cfg_attr(not(feature = "sqlite"), tokio::test, ignore)` counts); the accepted shapes are in the tool's docstring. It is a tool a person may run on the two builds' `--list`; no job runs it (#904).

## Test Categories

### Concurrent Storage Tests (`concurrent_tests.rs`)

Tests thread safety of `StorageSqlx` and `WalletStorageManager` under concurrent access. All tests use `StorageSqlx::in_memory()` with a migrated schema.

**Helper functions:**
- `setup_storage()` - Creates in-memory storage with a test user, returns `(Arc<StorageSqlx>, AuthId)`
- `insert_transaction()` - Direct SQL insert into `transactions` table
- `insert_output()` - Direct SQL insert into `outputs` table (includes NOT NULL `provided_by`, `purpose`)
- `insert_proven_tx_req()` - Direct SQL insert into `proven_tx_reqs` (includes NOT NULL `raw_tx`)

**Key tests:**
- `test_concurrent_create_action_both_succeed` - Two threads inserting transactions + outputs simultaneously; verifies no data corruption
- `test_concurrent_list_outputs_during_create_action` - 4 concurrent `list_outputs` calls return consistent results
- `test_concurrent_internalize_action_graceful_failure` - Two threads race to insert same txid; verifies idempotency
- `test_concurrent_abort_and_process_exactly_one_wins` - Racing `abort_action` calls; exactly one succeeds
- `test_race_broadcast_status_vs_abort` - `update_transaction_status_after_broadcast` vs `abort_action` on "sending" tx
- `test_storage_manager_lock_queue_fifo_ordering` - 5 concurrent `insert_certificate` calls succeed; SQLite serializes writes
- `test_concurrent_certificate_insert_and_relinquish` - Races certificate insert vs `relinquish_certificate`; verifies soft-delete
- `test_parallel_create_action_competing_for_same_utxo` - Atomic `UPDATE ... WHERE spent_by IS NULL` prevents double-spend
- `test_lock_queue_concurrent_operations_complete` - `WalletStorageManager::run_as_writer` serializes access; second writer blocked
- `test_reader_writer_interleaving` - 5 readers + 5 writers complete without blocking

### Reorg Tests (`reorg_tests.rs`)

Tests `ReorgTask` behavior when blockchain blocks are deactivated. Uses a custom `MockServices` with configurable merkle path responses.

**Mock setup:**
- `MockServices::with_valid_proof()` - Returns a valid `GetMerklePathResult`
- `MockServices::with_no_proof()` - Returns empty merkle path (simulates proof gone after reorg)
- Implements full `WalletServices` trait with stub methods

**Helper functions:**
- `setup_monitor_storage()` - Creates in-memory storage with test user
- `insert_proven_tx_req()` - Direct SQL insert into `proven_tx_reqs`
- `insert_transaction()` - Direct SQL insert into `transactions`
- `insert_proven_tx()` - Direct SQL insert into `proven_txs` with block hash/height

**Key tests:**
- `test_reorg_single_block_at_tip` - Queues one deactivated header; verifies 10-minute delay before processing
- `test_reorg_depth_3_blocks` - Three deactivated headers at different heights
- `test_reorg_transaction_proof_reverification` - Completed tx in reorged block; verifies `FindProvenTxReqsArgs` query
- `test_reorg_transaction_in_both_chains_no_status_change` - Tx confirmed in both old and new chain stays "completed"
- `test_reorg_delay_is_respected` - Confirms recently queued headers are not processed (10-min delay)
- `test_reorg_retry_count_mechanism` - `DeactivatedHeader.retry_count` increments; max 3 retries
- `test_reorg_pending_count_accuracy` - Verifies `pending_count()` increments correctly for 5 queued headers
- `test_reorg_empty_queue_noop` - Empty queue produces 0 items processed, 0 errors, 0 service calls
- `test_reorg_concurrent_queue_access` - 20 concurrent `queue_deactivated_header` calls; verifies thread safety
- `test_reorg_completed_proof_reverification_setup` - 5 txs with proofs, queue 3-block reorg; verifies task metadata (`name()`, `default_interval()`)

### Monitor Tests (`monitor_tests.rs`)

Integration tests for `Monitor<S, V>` lifecycle and task execution. Uses `MockWalletServices` from the `services::mock` module.

**Helper functions:**
- `setup_storage_and_services()` - Creates in-memory storage + mock services, calls `set_services()`
- `all_tasks_disabled()` - `MonitorOptions` with all 11 tasks disabled via `TaskConfig::disabled()`

**Key tests:**
- `start_stop_lifecycle` - `Monitor::start()` sets `is_running`, `Monitor::stop()` clears it
- `double_start_error` - Second `start()` returns error containing "already running"
- `run_once_empty_storage` - All tasks run on empty DB with 0 items processed, no errors; expects >= 10 task results
- `fail_abandoned_integration` - Inserts old "unsigned" tx (1 hour ago), runs `FailAbandonedTask` with 1s timeout, verifies status becomes "failed"
- `check_for_proofs_integration` - Inserts "unmined" `ProvenTxReq`, mock returns merkle path, verifies `items_processed > 0`
- `send_waiting_integration` - Inserts "unsent" `ProvenTxReq`, mock returns broadcast success; verifies no fatal errors
- `custom_task_config` - Enables only `clock` task; verifies only that task appears in results
- `monitor_options_callbacks` - Wires `on_tx_broadcasted` and `on_tx_proven` callbacks; verifies invocation via `TransactionStatusUpdate`

### Error Recovery Tests (`error_recovery_tests.rs`)

Tests service layer error handling, adaptive timeouts, and EMA convergence. Uses `mockito` for HTTP mocking and `MockWalletServices` for mock providers.

**Key tests:**
- `test_service_500_error` - ARC provider wraps HTTP 500 as `PostBeefResult` with `service_error: true`
- `test_service_429_rate_limit` - 429 response wrapped similarly
- `test_connection_error_on_closed_loopback_port` - a loopback port with nothing listening produces the transport's connection error, in every build
- `test_non_loopback_host_refused_by_guard_before_transport` - an unreachable host (RFC 5737 TEST-NET) is refused by the #182 guard before transport, under `bench-support`
- `test_json_error_response` - ARC-specific status 465 (FEE_TOO_LOW)
- `test_all_providers_fail_collection` - 3 mock providers all fail; verifies `ServiceCollection` failover + call history
- `test_adaptive_timeout_defaults` - `AdaptiveTimeoutConfig` defaults: min=5s, max=60s, multiplier=2.0, initial=30s
- `test_adaptive_timeout_calculation` - EMA-based timeout: first sample, then 70/30 weighted updates
- `test_timeout_bounds` - Min/max clamping enforced
- `test_ema_calculation` - EMA convergence: 50 samples of 500ms converges within 5ms of target
- `test_partial_truncated_response` - Truncated JSON body handled gracefully (no panic)

### Services Tests (`services_tests.rs`)

Broad integration tests for service creation, provider configuration, collection behavior, result type serialization, and nLockTime finality logic.

**Categories:**
- **Service creation:** `Services::mainnet()`, `Services::testnet()`, `Services::with_options()`
- **Provider config:** `WhatsOnChain`, `Arc` (Taal/GorillaPool), `Bitails` construction and API key setup
- **Collection ops:** `ServiceCollection` add/next/reset/remove/move_to_last, call tracking
- **Result types:** Serialization of `GetRawTxResult`, `GetMerklePathResult`, `PostBeefResult`, `GetUtxoStatusResult`, `GetStatusForTxidsResult`, `GetScriptHashHistoryResult`, `GetBeefResult`
- **Services options:** `ServicesOptions::default()`, `mainnet()`, `testnet()`, builder pattern with `with_woc_api_key`, `with_classic_arc`, `with_gorillapool`
- **nLockTime:** Block height vs timestamp threshold (500,000,000), sequence finality, `NLockTimeInput::from_hex_tx` parsing real BSV transactions, `NLockTimeInput::from_lock_time`, `n_lock_time_is_final_for_tx` with final/non-final sequences
- **Network tests (ignored):** `test_whatsonchain_get_exchange_rate`, `test_services_get_beef_*`

### Test Vectors (`test_vectors.rs`)

Cross-SDK test vector validation ensuring Rust implementation matches TypeScript (`@bsv/wallet-toolbox`) and Go (`go-wallet-toolbox`).

**Vector files used (from `test_vectors/`):**

| File | Module | Tests |
|------|--------|-------|
| `storage/create_action/validation.json` | `create_action_validation` | 14 validation error cases (description, labels, outputs, inputs, duplicates) |
| `storage/create_action/defaults.json` | `create_action_defaults` | Default args structure, P2PKH script, BRC-29 custom instructions |
| `storage/list_outputs/validation.json` | `list_outputs_validation` | Empty basket, valid paging, full args, non-existent basket |
| `storage/list_actions/validation.json` | `list_actions_validation` | Labels, max pagination, default wallet args, all includes |
| `keys/brc29.json` | `brc29_key_derivation` | Key pair consistency, ECDH symmetry, mainnet/testnet addresses |
| `keys/test_users.json` | `test_users` | Alice/Bob key pairs, storage config keys, pagination defaults |
| `transactions/merkle_path.json` | `merkle_path` | TSC proof to MerklePath conversion (even/odd index, duplicate marker, errors) |

**Key cross-vector tests:**
- `tv_brc29_self_and_counterparty_produce_same_address` - BRC-29 symmetry: sender(forCounterparty) == recipient(forSelf)
- `tv_alice_is_brc29_sender` - Alice's keys in `test_users.json` match sender in `brc29.json`
- `tv_create_action_defaults_match_validation_valid_case` - Default args from `defaults.json` match valid case in `validation.json`
- `tv_pagination_constants_consistent` - `MaxPaginationLimit: 10000` consistent across all vector files

**Feature-gated module:**
- `valid_create_action_args` (requires `remote` feature) - Verifies `ValidCreateActionArgs::from()` flag derivation matches test vectors

### BEEF Edge Cases (`beef_edge_cases.rs`)

Tests `GetBeefResult`, `PostBeefResult`, `PostTxResultForTxid`, and `BeefVerificationMode` data structures. Covers serialization roundtrips, optional field handling (`skip_serializing_if`), and all verification modes (`Strict`, `TrustKnown`, `Disabled`).

**Key tests:**
- `test_beef_empty_bytes` - `GetBeefResult` with `beef: None`, error message, serialization roundtrip
- `test_beef_invalid_version` - Invalid BEEF version byte (0x99), bytes preserved through serde
- `test_beef_result_types` - Full success, overall error, partial success (mixed txid results), already-mined result
- `test_atomic_beef_missing_fields` - Three cases: no proof, failed retrieval, successful with proof; all serialize cleanly
- `test_beef_broadcast_result_serialization` - `PostBeefResult` with notes, `GetBeefResult` `skip_serializing_if` for error, `BeefVerificationMode` all 3 variants roundtrip, default is `Strict`

### Double-Spend Tests (`double_spend_tests.rs`)

Tests double-spend detection structures: `PostTxResultForTxid.double_spend`, `competing_txs`, `TransactionStatus` enum variants, and `ProvenTxReqStatus::DoubleSpend`. Verifies serde roundtrips for all status variants.

**Key tests:**
- `test_post_beef_result_double_spend_fields` - Double-spend flag, competing_txs populated, `service_error` is false
- `test_post_beef_result_success` - Successful broadcast with no double-spend
- `test_post_beef_result_serialization` - JSON roundtrip preserving `doubleSpend` and `competingTxs` fields
- `test_transaction_status_values` - All 9 `TransactionStatus` variants roundtrip (`nosend`..`unfail`); all 15 `ProvenTxReqStatus` variants roundtrip
- `test_double_spend_result_handling` - Mixed result (success + double-spend + service error); pattern-matching to filter each category

### Error Path Tests (`error_path_tests.rs`)

Verifies all `Error` enum variants can be constructed and produce useful `Display` messages. Tests `Error::from` conversions for `serde_json::Error` and `std::io::Error`. Confirms `Error` is `Send + Sync`.

**Key tests:**
- `test_error_variants_exist` - Constructs all expected variants: `StorageNotAvailable`, `StorageError`, `DatabaseError`, `MigrationError`, `NotFound`, `Duplicate`, `AuthenticationRequired`, `InvalidIdentityKey`, `UserNotFound`, `AccessDenied`, `ServiceError`, `NetworkError`, `BroadcastFailed`, `NoServicesAvailable`, `TransactionError`, `InvalidTransactionStatus`, `InsufficientFunds`, `ValidationError`, `InvalidArgument`, `InvalidOperation`, `SyncError`, `SyncConflict`, `LockTimeout`, `HttpError`, `Internal`
- `test_error_display` - `NotFound` includes entity+id, `InsufficientFunds` includes both amounts, Debug works
- `test_error_conversion_from_sdk` - `Error::Internal` implements `std::error::Error`, can be matched
- `test_error_conversion_from_json` - `serde_json::Error` converts to `Error::JsonError`
- `test_validation_error_construction` - `ValidationError`, `InvalidArgument`, `InvalidOperation` messages; `Error` is `Send + Sync`; `std::io::Error` converts to `Error::IoError`

## Common Patterns

**In-memory storage setup:**
```rust
let storage = StorageSqlx::in_memory().await.unwrap();
storage.migrate("test-storage", &"0".repeat(64)).await.unwrap();
storage.make_available().await.unwrap();
let (user, _) = storage.find_or_insert_user(&"a".repeat(66)).await.unwrap();
let auth = AuthId::with_user_id(&"a".repeat(66), user.user_id);
```

**Direct SQL inserts:** Many tests bypass the storage API and insert directly via `sqlx::query()` to set up specific database states. Required NOT NULL columns: `outputs.provided_by`, `outputs.purpose`, `proven_tx_reqs.raw_tx`.

**Mock services:** Two approaches are used:
1. `MockWalletServices::builder()` - Builder pattern from `services::mock` module (monitor/error recovery tests)
2. Custom `MockServices` struct implementing `WalletServices` trait directly (reorg tests)

**Test vector loading:** `load_test_vectors()` reads JSON from `test_vectors/` relative to `CARGO_MANIFEST_DIR`.

## Related

- [Root CLAUDE.md](../CLAUDE.md) - Project overview, build commands, architecture
- [Storage CLAUDE.md](../src/storage/CLAUDE.md) - Storage trait hierarchy and entity details
- [Services CLAUDE.md](../src/services/CLAUDE.md) - Service providers and collection failover
- [Monitor CLAUDE.md](../src/monitor/CLAUDE.md) - Monitor daemon and task types
- [Test vectors](../test_vectors/) - Shared cross-SDK validation data
