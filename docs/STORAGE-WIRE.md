# Storage JSON-RPC wire audit (#202)

This audits every literal `rpc_call` in `src/storage/client/storage_client.rs`
against `ts-stack@edf6e03dad39bd7bc4fc6e73e64de3a2b6f805c9`. There are 41 call
sites and 40 distinct method names. `insertCertificateAuth` has two callers.
The 43 request witnesses are `tests/fixtures/data/storage-wire/<method>.json`,
plus `insertCertificateAuth_with_fields.json`, and `createAction_defaults.json` and
`listOutputs_defaults.json` (calls that leave the options out), read by `tests/storage_wire.rs`.
`findCertificatesAuth_answer.json` there is the one witness of an answer: a certificate with its fields, this
crate's own recorded certificate and not a capture from another server. The folder's last file,
`internalizeAction.validationOrder.json`, is the order of a call's refusals, read by `tests/fixtures/internalize_order.rs`.
They exercise the real client against loopback mockito without authentication,
signing, payment, broadcasting, or explorer calls. A null mock response is only
a terminator for request capture; it makes no claim about result compatibility.

The rows marked `differs and fixed (#318)` were read again at
`ts-stack@7adb874651059388195df550611fa05f13d1a674` (2026-12-19), and their `V`
lines are of that commit; every other line number is of the older pin above.

The table was drawn at the beta.1 dependency (`bsv-rs =0.9.0-beta.1`). Fields
owned by bsv-rs are not rewritten here. Its #105 / PR #271 reached this wire at
the `=0.9.0-beta.2` pin: D1-D3, D5 and D6 now send the reference's form, and
the createAction, internalizeAction and relinquishCertificate witnesses were
re-recorded with it (#199). The ordinary storage fixtures under `tests/fixtures/data/storage/`
are local storage arguments, including `inputBeef`, and are not wire fixtures.

## Sources and notation

All TS paths below are at the pin above. `WT` means
`packages/wallet/wallet-toolbox/src/`; `SDK` means `packages/sdk/src/wallet/`.

* `C`: WT `storage/remoting/StorageClientBase.ts`, which owns the methods;
  `StorageClient.ts:114-194` serializes their parameters and reads results.
* `S`: WT `storage/remoting/StorageServer.ts:71-111` is the allowlist;
  `:629-670` decodes and dispatches; `:891-945` invokes the storage method
  with positional parameters. Its auth binding is at `:1033-1163`.
* `I`: WT `sdk/WalletStorage.interfaces.ts` supplies storage argument/result
  names to both sides. `V`: SDK `validationHelpers.ts` supplies validated args.
* `T/X`: WT `storage/schema/tables/TableX.ts`; `W`: SDK `Wallet.interfaces.ts`.
* BRC-100: `BRCs@5119a9b`, `wallet/0100.md:676` names `inputBEEF`.
  Issue #202 and every comment were read; there were no comments.
* Stack context: `bsv-stack-lean@91d7b9839a828ee2be38fed28c9b515eeaf5d3a0`,
  `docs/charters/{wallet,storage,broadcaster,tracker}.md`, `lean/Wallet.lean`,
  `docs/lanes/l2-README.md`. CLI rules: `origin/beta:docs/lanes/README.md`.

`H` is a hex string, `B` a base64 string, `A` a JSON array of byte numbers,
`N` a JSON number, `S` a string, `F` a boolean, `D` an RFC3339 date string,
`O` an object, and `[]` an array. `?` means optional. Rust options without
`skip_serializing_if` produce explicit null; TS undefined properties are absent.
Both are absence at these reference readers unless a row says otherwise.
Named groups below expand every field in a method cell; fields sharing a row
share its verdict. Counts count these auditable field groups once, not once per
reuse. Method-only differences are counted as one group per method.

Counts for the two field tables plus the 17 toolbox-only method rows: same 42;
differs and fixed 21; differs 3; moves with bsv-rs #105 6; owner's word 6;
reference-only 12; toolbox-only 20. The 16 reference-only allowlist names below
are a separate capability inventory, not additional field groups.

The reference also negotiates optional binary JSON: C `:888-890`,
`StorageClient.ts:130-155`, `BinaryJson.ts:234-260`, S `:630-635`. Plain JSON
encodes binary as A. Opted-in binary JSON uses `{$bsvBinary:"base64",data:B}`.
The toolbox does not request that protocol. Plain A remains accepted, so this
is a reference-only capability, not a reason to convert the toolbox to base64.

## A server over a store of this crate

This crate has no server; a host writes one over `StorageSqlx`. It reads
`params[1]` of `createAction` with `storage::client::read_create_action_args` and of
`listOutputs` with `read_list_outputs_args` (feature `remote`). Each takes the reference's shape and refuses the one an
earlier client of this crate sends, naming the field. Reading the request as
bsv-rs's own type does not refuse the older shape and drops the two `listOutputs`
flags unread. `tests/storage_wire_coin_tests.rs` is such a server over a real store.

The find calls have a reader each: `read_find_certificates_args`,
`read_find_output_baskets_args` and `read_find_outputs_args` for `params[1]`,
`read_find_proven_tx_reqs_args` and `read_find_transactions_args` for `params[0]`.
They lift the filters that the wire holds in `partial`, which a reading of the
request as the trait's own type drops: the answer is then every row. A filter the
store does not find by, in `partial` or beside it, is refused by its name, and so is
one of `partial`'s own that stands outside it (#999).
`tests/find_over_the_client_tests.rs` is such a server: each call and filter beside
the same call of its store.

A `createAction` flag that contradicts the arguments is refused by its name, and
none is handed to the store, which acts on the arguments alone: `isNoSend` is
`options.noSend`; `isDelayed` is `options.acceptDelayedBroadcast`; `isSendWith` is
that `options.sendWith` has items; `isRemixChange` is no inputs, no outputs and no
`sendWith`; `isNewTx` is inputs, outputs or a remix; `isSignAction` is a new
transaction whose `signAndProcess` is false or that has inputs with an unlocking
script beside inputs without. Where a new transaction signs at once and no input
of it carries a script, `isSignAction` is read as either value: a client may send
the lengths alone of scripts it holds.

## An answer that lacks what was asked

`StorageClient::list_outputs` returns `Error::StorageError` and no list where it
asked for locking scripts and an output of the answer has none, absent or null, or
where it asked for transactions and an answer with outputs has no `BEEF`: `the store
did not answer the locking script asked for of output <outpoint>: it may read an
older storage wire and need an upgrade`. These are whole answers: one without
outputs (no such basket, no such tag, a balance or another sum), and a
locking script of no bytes.
An action with no txid yet, an unsigned one, is no such lack. Where its txid is
empty, null or absent the client reads 64 zeros in `listActions` and an empty text in
an output's row (`findOutputsAuth`, `getSyncChunk`): what a store of this crate
answers there, and the form it sends. In a transaction's row (`findTransactions`,
`getSyncChunk`) null and absent are none and an empty text stays an empty text,
which a sync stores as it came. `tests/list_actions_no_txid_tests.rs`.
A store of this crate answers a locking script whole, whatever its length: one
longer than its `max_output_script` (10,000 bytes by default) is not kept in the
output's row and is read back from the transaction's bytes. Where those bytes do
not give it, the answer is the store's own error, which names the output.

## Method inventory

Each row's toolbox, reference client, and server cells describe positional
`params`, not an enclosing named argument. Group verdicts are below. All
requests also carry `jsonrpc:"2.0"`, `method:S`, `params:[]`, `id:N`.

| Method (witness filename stem) | Toolbox request | Reference client sends | Reference server reads | Result and verdict groups |
|---|---|---|---|---|
| `makeAvailable` | `[]` | `[]` C398-410 | `[]` S99 | Settings; same |
| `migrate` | `[storageName:S]` | same C434-435 | ignored S1040-1043 | Reference returns no result; Rust expects S; owner M1 |
| `destroy` | `[]` | same C423-424 | ignored S1040-1043 | Rust discards Value; same |
| `findOrInsertUser` | `[identityKey:H]` | same C632-633 | same S1046-1050 | `{user:User,isNew:F}`; same |
| `findCertificatesAuth` | `[Auth, FindCertificates]` | `[Auth,{Base,partial:{userId:N?},certifiers:H[]?,types:B[]?,includeFields:F?}]` C730-737 | same I264-269 | `Certificate[]`; Q1 and entity groups |
| `findOutputBaskets` | `[Auth, FindBaskets]` | method `findOutputBasketsAuth`, `[Auth,{Base,partial:{userId:N?,name:S?}}]` C751-754 | both method spellings accepted S87-88,900-902 | `Basket[]`; Q2; method alias same |
| `findOutputsAuth` | `[Auth,{Base,partial:{userId:N?,basketId:N?,txid:H?,vout:N?},noScript:F?,txStatus:S[]?}]` | same C767-771, I275-279 | same | `Output[]`; Q3 and entity groups |
| `findProvenTxReqs` | `[{Base,partial:{},status:S[]?,txids:H[]?}]` | same C783-787, I505-509 | same; server supplies Auth S1054-1060 | `ProvenTxReq[]`; same and E4 |
| `findTransactions` | `[{Base,partial:{},status:S[]?,noRawTx:F?}]` | absent | absent S71-111 | `Transaction[]`; toolbox-only |
| `listActions` | `[Auth,ListActions]` | `[Auth,ValidListActions]` C690-693 | same V1656-1670 | bsv-rs `ListActionsResult`; L1, D7 and wallet result fields below |
| `listOutputs` | `[Auth,ListOutputs]` | `[Auth,ValidListOutputs]` C702-705 | same V1589-1603 | bsv-rs `ListOutputsResult`; L2, D8 |
| `listCertificates` | `[Auth,ListCertificates]` | same fields C714-717 | V1166-1180 | bsv-rs `ListCertificatesResult`; L3, D6 |
| `abortAction` | `[Auth,{reference:B}]` | same C622-623 | same | `{aborted:F}`; same |
| `createAction` | `[Auth,Create]` | `[Auth,ValidCreateActionArgs]` C478-508 | I190, V714-733 | `CreateResult`; C1-C6, D1-D4, R1 |
| `processAction` | `[Auth,Process]` | same C521-522 | I352-362 | `ProcessResult`; same names; `isDelayed` differs where `acceptDelayedBroadcast` is left out (the row of that name) |
| `internalizeAction` | `[Auth,Internalize]` | same names C467-468 | W601-607, I364-377 | `InternalizeResult`; D5 |
| `markInternalizedTxFailed` | `[txid:H]` | absent | absent | null; toolbox-only; method-not-found ignored |
| `insertCertificateAuth` | `[Auth,Certificate]`; second caller adds `fields:CertificateField[]`, removes `certificateFieldId` | `[Auth,CertificateX]` C678-680 | I217, T/Certificate | `N`; E1-E3 and reference-only deletion field |
| `insertCertificateFieldAuth` | `[Auth,CertificateField]` | absent | absent | N; toolbox-only, entity naming still audited |
| `relinquishCertificate` | `[Auth,{certificateType:B,serialNumber:B,certifier:H}]` | `[Auth,{type:B,serialNumber:B,certifier:H}]` C799-800 | same W936-940 | N; D6 |
| `relinquishOutput` | `[Auth,{basket:S,output:S}]` | same C812-813 | W648-651 | N; same (output is `H.N`) |
| `updateTransactionStatusAfterBroadcast` | `[txid:H,success:F]` | absent | absent | null; toolbox-only; method-not-found ignored. The client sends it only where a broadcaster took the transaction, so `success` is always `true`; after a refusal, a fault or a timeout it sends nothing (#1015). An earlier client sends `false` there |
| `reviewStatus` | `[Auth,agedLimit:D]` | absent | absent | `{log:S}`; toolbox-only |
| `purgeData` | `[Auth,{maxAgeDays:N,purgeCompleted:F,purgeFailed:F}]` | absent | absent | `{count:N,log:S}`; toolbox-only; I414-434 uses separate millisecond ages and `purgeSpent` locally |
| `beginStorageTransaction` | `[]` | absent | absent | Value discarded; toolbox-only |
| `commitStorageTransaction` | `[]` | absent | absent | Value discarded; toolbox-only |
| `rollbackStorageTransaction` | `[]` | absent | absent | Value discarded; toolbox-only |
| `findOrInsertSyncStateAuth` | `[Auth,storageIdentityKey:H,storageName:S]` | same C657-668 | same | `{syncState:SyncState,isNew:F}`; E12 |
| `setActive` | `[Auth,newActiveStorageIdentityKey:H]` | same C1056-1057 | same | N; same |
| `getSyncChunk` | `[SyncArgs]` | same core C849-884, optional transfer fields | same I596-660 | `SyncChunk`; Y1, entity groups |
| `processSyncChunk` | `[SyncArgs,SyncChunk]` | same C825-840, binary conversion per `syncChunkBinary.ts` | same I687-723, S1061-1065 | `{done:F,maxUpdated_at:D?,updates:N,inserts:N,error:O?}`; Y2-Y3 and entity groups |
| `synchronizeTransactionStatuses` | `[]` | absent | absent | `{txid:H,status:S,blockHeight:N?,blockHash:H?,merkleRoot:H?,merklePath:A?}[]`; toolbox-only |
| `sendWaitingTransactions` | `[minTransactionAge:N milliseconds]` | absent | absent | `ProcessResult?`; toolbox-only |
| `abortAbandoned` | `[timeout:N milliseconds]` | absent | absent | null; toolbox-only |
| `unFail` | `[]` | absent | absent | null; toolbox-only |
| `monitorReviewStatus` | `[]` | absent | absent | `{log:S}`; toolbox-only |
| `monitorPurgeData` | `[{maxAgeDays:N,purgeCompleted:F,purgeFailed:F}]` | absent | absent | `{count:N,log:S}`; toolbox-only |
| `tryAcquireTaskLock` | `[taskName:S,instanceId:S,ttl:N milliseconds]` | absent | absent | F; toolbox-only |
| `releaseTaskLock` | `[taskName:S,instanceId:S]` | absent | absent | null; toolbox-only |
| `updateProvenTxReqWithNewProvenTx` | `[{provenTxReqId:N,provenTx:ProvenTx}]` | flat object C1040-1044, I552-563 | flat object; server supplies Auth S1054-1060 | M2-M3; existing shape cannot supply the reference's arguments |

The reference-only method names in the storage allowlist are `abortActionBatch`,
`activateNoSendExpiry`, `adminStats`, `armNoSendExpiry`, `beginActionBatch`,
`commitActionBatch`, `commitActionBatchByDigest`, `extendActionBatch`,
`findOutputBasketsAuth` (the accepted alias of our spelling), `getCapabilities`,
`getSettings`, `getSyncCheckpoint`, `prepareActionBatchCommit`,
`prepareNoSendExpiry`, `renewActionBatch`, and `resumeActionBatch`. The reference
also dispatches optional sync-transfer methods outside that allowlist. These
are reference-only capabilities, not calls missing a toolbox witness.

## Shared arguments and results, field by field

Status `differs and fixed` marks a toolbox-owned wire correction committed
with its changed witness. `differs` is a difference this crate keeps for now,
beside the issue that tracks it. `moves with bsv-rs #105` was left at beta.1; the rows
marked `moved with bsv-rs #105 at beta.2` carry the reference's form since the pin.
`owner's word` requires information or a shape the current public type does not
hold, or a validation/encoding decision beyond renaming this storage wire.

| Group | Toolbox names and encoding | Reference client sends / reads | Reference server reads / returns | Verdict |
|---|---|---|---|---|
| Auth | `identityKey:H,userId:N?,isActive:F?` | same I239-243 | binds identity and replaces user fields S1121-1147 | same |
| Base | `since:D?,paged:{offset:N?,limit:N?}?,orderDescending:F?` | same I245-254 | same; normalizes pagination S761-771 | same |
| Base extra | absent | `trx:O?` I248 | local transaction handle, optional | reference-only |
| Q1 | `userId:N?` at root | `partial:{userId:N?}` I264-269 | `partial` object | differs and fixed |
| Q1 common | `certifiers:H[]?,types:B[]?,includeFields:F?` | same | same | same |
| Q2 | `userId:N?,name:S?` at root | `partial:{userId:N?,name:S?}` I271-273 | `partial` object | differs and fixed |
| Q1/Q2 extra filters | absent | `partial:Partial<Certificate/Basket>` | all table columns can filter | reference-only |
| Q3 | `txStatus:["noSend","nonFinal"]` for these Rust variants | `["nosend","nonfinal"]` I278, WT sdk/types.ts | same | differs and fixed |
| C1 | `inputBeef:A?` | `inputBEEF:A?` V716,C479-505 | `inputBEEF:A?` V756-757 | differs and fixed |
| C2 | `description:S,lockTime:N?,version:N?,labels:S[]?` | same names, validated values populated V714-725 | same | same |
| C3 | `isNewTx:F,isNoSend:F,isDelayed:F,isSendWith:F,isRemixChange:F,isSignAction:F,includeAllSourceTransactions:F` | same names V699-733 | same | same |
| C4 | `inputs[].inputDescription:S,unlockingScript:H?,unlockingScriptLength:N?,sequenceNumber:N?` | same names V569-576 | same | same |
| C4 outpoint | `inputs[].outpoint:{txid:H,vout:N}` | same V583,621 | validated OutPoint object | differs and fixed (#318); was `S (H.N)`, bsv-rs's public form, which is not changed |
| C5 | `outputs[].lockingScript:H,satoshis:N,outputDescription:S,basket:S?,customInstructions:S?,tags:S[]?` | same names V615-622 | same | same |
| C6 | `options.signAndProcess:F?,acceptDelayedBroadcast:F?,trustSelf:"known"?,noSend:F?,randomizeOutputs:F?` | same names V658-688 | same | same |
| D1 | `options.knownTxids:A[]?` | `H[]` V662-664 | H[] | moved with bsv-rs #105 at beta.2 |
| D2 | `options.sendWith:A[]?` | `H[]` V670 | H[] | moved with bsv-rs #105 at beta.2 |
| D3 | `options.returnTxidOnly:F?` | `returnTXIDOnly:F` V665 | same | moved with bsv-rs #105 at beta.2 |
| D4 | `options.noSendChange:{txid:H,vout:N}[]` | same V682-684,702 | validated OutPoint objects | differs and fixed (#318); was `S[] (H.N)`, #105's public BRC form, which is not changed |
| C missing defaults | every array, option and number, defaults filled: `inputs,outputs,labels,tags,knownTxids,noSendChange,sendWith` `[]`, `lockTime` 0, `version` 1, `sequenceNumber` 0xffffffff, `unlockingScriptLength` the script's, `signAndProcess,randomizeOutputs` true, `returnTXIDOnly,noSend` false, `acceptDelayedBroadcast` false (the row `acceptDelayedBroadcast left out`); flags derived from the filled arguments | same V602-829 but `acceptDelayedBroadcast` | uses validated values | differs and fixed (#318), `acceptDelayedBroadcast` apart; an absent option was left out, `isNewTx` false for a remix of change, and `isSignAction` was `signAndProcess` |
| C names | labels, baskets and tags in the caller's spelling | trimmed and lowercased V409-419 | as sent | differs; #995; the list, internalize and relinquish calls send the caller's spelling too, so one call alone cannot move, and rows already stored keep theirs |
| Create extra | absent | `isTestWerrReviewActions:F,randomVals:N[]?,logger:O?` V710,728,565 | optional behavior/test hooks | reference-only |
| Process | `isNewTx:F,isSendWith:F,isNoSend:F,isDelayed:F,reference:B?,txid:H?,rawTx:A?,sendWith:H[]` | same names I352-361 | same | same names; `isDelayed` differs where `acceptDelayedBroadcast` is left out, the next row |
| `acceptDelayedBroadcast` left out | every call of the action says false, as a wallet of this crate posts at once: `createAction` carries `options.acceptDelayedBroadcast:false` and `isDelayed:false`; `processAction` carries `isDelayed:false`, for a new action signed at once, one signed through `signAction`, and a `sendWith` alone (which sends no `createAction`). Given by the caller, every call carries what the caller gave | another `acceptDelayedBroadcast` and `isDelayed`, V `validationHelpers.ts`, WT `signer/methods/createAction.ts` | as sent | differs; #318; when a wallet of this crate posts is not changed; `tests/send_with_alone_tests.rs` |
| `returnTXIDOnly`, `knownTxids` of `createAction` | through a wallet `false` and `[]`, whatever its caller asked: the wallet checks every input's source bytes and trims its own answer | the caller's, WT `signer/methods/createAction.ts` | as sent | differs; #1025; `src/storage/draft_sources.rs` |
| Process extra | absent | `logger:O?` I361 | remote logging object | reference-only |
| ProcessResult | `sendWithResults:{txid:H,status:S}[]?,notDelayedResults:{txid:H,status:S,competingTxs:H[]?,competingBeef:A?}[]?,log:S?` | same I384-406 | same; statuses `success,doubleSpend,serviceError,invalidTx` | same |
| Process logger | `log:S?` | configured remote logger may return `{logs:O[]}` StorageClient.ts25-72 | S1110-1119 can replace log with object | owner's word; String slot cannot preserve structured logs |
| D5 | `Internalize.tx:H` | `tx:A` W602, C467-468 | A | moved with bsv-rs #105 at beta.2 |
| Internalize | `description:S,labels:S[]?,seekPermission:F?,outputs[].{outputIndex:N,protocol:S,paymentRemittance:{derivationPrefix:B,derivationSuffix:B,senderIdentityKey:H}?,insertionRemittance:{basket:S,customInstructions:S?,tags:S[]?}?}` | same W564-607 | same | same |
| InternalizeResult | `accepted:F,isMerge:F,txid:H,satoshis:N,sendWithResults:[]?,notDelayedResults:[]?` | same I364-377 | same | same |
| L1 | `labels:S[],labelQueryMode:S?,includeLabels:F?,includeInputs:F?,includeInputSourceLockingScripts:F?,includeInputUnlockingScripts:F?,includeOutputs:F?,includeOutputLockingScripts:F?,limit:N?,offset:N?,seekPermission:F?` | same names, defaults populated V1656-1670 | same | same |
| L2 common | `basket:S,tags:S[]?,tagQueryMode:S?,includeCustomInstructions:F?,includeTags:F?,includeLabels:F?,limit:N?,offset:N?,seekPermission:F?` | same names V1589-1603 | same | same |
| L2 include | `includeLockingScripts:F,includeTransactions:F,knownTxids:H[]` (always `[]`), and every L2 common field with its default: `tags` `[]`, `tagQueryMode` `any`, `limit` 10, `offset` 0, `seekPermission` true, the rest false | same V1652-1669 | those validated flags | differs and fixed (#318); was `include:S?`; an answer that lacks what was asked is an error (above) |
| L3 | `certifiers:H[],types:B[],limit:N?,offset:N?,privileged:F?,privilegedReason:S?` | same names V1166-1180 | same | same |
| L3 partial | absent | `partial:{type:B?,serialNumber:B?,certifier:H?,subject:H?,revocationOutpoint:S?,signature:H?}?` V1167-1174 | same | reference-only |
| D6 | `relinquishCertificate.certificateType:B`; `listCertificates.certificates[].certificate:O` with `certificateType:B` | `type:B`; flat certificate entries | W936-940, W905-908 | moved with bsv-rs #105 at beta.2 |
| D7 | `ListActionsResult.totalActions:N,actions:[]` with `actions[].txid:H` | same W540-557; beta.1 already uses `hex_txid` | same | same |
| D8 | `ListOutputsResult.totalOutputs:N,outputs:[],beef:H?` | `totalOutputs:N,outputs:[],BEEF:A?` W644 | same | moves with bsv-rs #105 |
| WalletAction fields | `txid:H,satoshis:N,status:S,isOutgoing:F,description:S,labels:S[]?,version:N,lockTime:N,inputs:[]?,outputs:[]?` | same W540-552 | same | same |
| WalletActionInput fields | `sourceOutpoint:S,sourceSatoshis:N,sourceLockingScript:H?,unlockingScript:H?,inputDescription:S,sequenceNumber:N` | same W499-507 | same | same |
| WalletActionOutput fields | `satoshis:N,lockingScript:H?,spendable:F,customInstructions:S?,tags:S[],outputIndex:N,outputDescription:S,basket:S` | same W509-524 | same | same |
| WalletOutput fields | `satoshis:N,lockingScript:H?,spendable:F,customInstructions:S?,tags:S[]?,outpoint:S,labels:S[]?` | same W526-538 | same | same |
| Certificate result fields | `subject:H,serialNumber:B,certifier:H,revocationOutpoint:S,signature:H,fields:{fieldName:S},keyring:{fieldName:B}?,verifier:S?` under the certificate wrapper except keyring/verifier | same names, flat W851-868,900-908; wrapper/type difference is D6 | same | same |
| R1 | `CreateResult.inputs[].inputType:S` | `type:S` I295 | `type:S` | differs and fixed, accept reference alias |
| CreateResult common | `inputBeef:A?,inputs:[],outputs:[],noSendChangeOutputVouts:N[]?,derivationPrefix:B,version:N,lockTime:N,reference:B` | same I309-318; result really is `inputBeef` | same | same; `reference` stays base64 text across storage RPC, decoded to SDK result bytes at the wallet door (#285) |
| CreateResult input | `vin:N,sourceTxid:H,sourceVout:N,sourceSatoshis:N,sourceLockingScript:H,sourceTransaction:A?,unlockingScriptLength:N,providedBy:S,spendingDescription:S?,derivationPrefix:B?,derivationSuffix:B?,senderIdentityKey:H?` | same I283-300 | same | same |
| CreateResult output | `vout:N,satoshis:N,lockingScript:H,providedBy:S,purpose:S?,derivationSuffix:B?,basket:S?,tags:S[],outputDescription:S?,customInstructions:S?` | same I302-307,V615-622 | same | same |
| Y1 | `fromStorageIdentityKey:H,toStorageIdentityKey:H,identityKey:H,since:D?,maxRoughSize:N,maxItems:N,offsets:{name:S,offset:N}[]` | same I606-660 | same | same |
| Y1 extras | absent | `includeNextCheckpoint:F?,syncStateId:N?,requireMatchingCheckpoint:F?,includeTotals:F?,syncTransferVersion:N?` I596-660,C851-852 | supported as optional | reference-only |
| SyncChunk | `fromStorageIdentityKey:H,toStorageIdentityKey:H,userIdentityKey:H,user:User?,provenTxs:ProvenTx[]?,provenTxReqs:ProvenTxReq[]?,outputBaskets:Basket[]?,txLabels:Label[]?,outputTags:Tag[]?,transactions:Transaction[]?,txLabelMaps:LabelMap[]?,commissions:Commission[]?,outputs:Output[]?,outputTagMaps:TagMap[]?,certificates:Certificate[]?,certificateFields:CertificateField[]?` | same containers I687-708 | same, entity fields below | same |
| SyncChunk extras | absent | `totals:{totalRecords:N,records:O}?` I662-680 | same | reference-only |
| Y2 | `ProcessSyncChunkResult.maxUpdatedAt:D?` | `maxUpdated_at:D?` I710-719 | `maxUpdated_at:D?` | differs and fixed, accept reference alias |
| Y2 common | `done:F,updates:N,inserts:N` | same | same | same |
| Y3 | `error:S?` | `error:WalletError?` I718 | error object | owner's word; cannot preserve error object in current String slot |
| Y2 extra | absent | `nextCheckpoint:O?` I712 | same | reference-only |
| M1 | `migrate` expects S | void from ignored migration | S1040-1043 | owner's word; lifecycle behavior, not field name |
| M2 | `{provenTxReqId:N,provenTx:ProvenTx}` | `{provenTxReqId:N,txid:H,attempts:N,status:S,history:S,height:N,index:N,blockHash:H,merkleRoot:H,merklePath:A}` I552-563 | same | owner's word; missing attempts/status/history, no inferred values |
| M3 | `{txsUpdated:N,reqsUpdated:N,provenTxId:N}` | `{status:S,history:S,provenTxId:N,notified:F?,notify:S?,log:S?}` I565-576 | same | owner's word; counts are not status/history aliases |

The storage `reference` is base64 text of 12 random bytes, created by WT
`storage/methods/createAction.ts:721` and returned unchanged at `:303`.
WT `signer/methods/createAction.ts:250,267` returns it and keys the pending
action by it; `signer/methods/signAction.ts:57` looks up that same text.
The storage adapter preserves it on create, process, and abort. The wallet
decodes it into `SignableTransaction.reference: Vec<u8>`; callers base64-encode
those bytes for `SignActionArgs.reference`. SDK
`substrates/WalletWireProcessor.ts:638-643` writes the decoded bytes after
their varint length, and `WalletWireTransceiver.ts:263-266` reconstructs the
base64 text. The reference's JSON uses that same text, and so does bsv-rs's
serde since the `=0.9.0-beta.2` pin (edfc535; `hex_bytes` at beta.1),
including through `HttpWalletJson`; its binary reader returns raw bytes.

## Entity fields (requests and results)

These are toolbox-owned types. The response aliases already present in
`entities/mod.rs` remain accepted. Wire-only adapters translate requests
without changing those types or their local serialization.

| Group | Toolbox names and encoding | Reference client sends / reads | Reference server reads / returns | Verdict |
|---|---|---|---|---|
| E1 all entities | `createdAt:D,updatedAt:D` | `created_at:D,updated_at:D` T/* | same; old Rust already accepts those aliases | differs and fixed, outbound only |
| E2 Certificate | `certType:B` | `type:B` T/Certificate:10 | same; incoming alias already present | differs and fixed, outbound only |
| Certificate common | `certificateId:N,userId:N,serialNumber:B,certifier:H,subject:H,verifier:H?,revocationOutpoint:S,signature:H` | same T/Certificate:8-17 | same | same |
| Certificate result fields | `fields:CertificateField[]?` on `TableCertificate`, answered where `includeFields` is true and left out otherwise; the client drops the key unread where it did not ask, and in a sync chunk's certificates both ways | `fields:CertificateField[]?` on `TableCertificateX`, T/Certificate:21; C730-736 reads them for `includeFields` | same | differs and fixed (#1174); witness `findCertificatesAuth_answer.json` |
| E3 CertificateField | `userId:N,certificateId:N,fieldName:S,fieldValue:S,masterKey:B` | same T/CertificateField:8-12 | same | same |
| E4 Transaction, ProvenTxReq | `inputBeef:A?` | `inputBEEF:A?` T/Transaction:35,T/ProvenTxReq:33 | same | differs and fixed, outbound rename and inbound alias |
| E5 Transaction | status `"noSend","nonFinal"` | `"nosend","nonfinal"` WT sdk/types.ts:54-84 | same; incoming aliases already present | differs and fixed, outbound only |
| E6 Output | `outputType:S` | `type:S` T/Output:20 | same | differs and fixed, both directions |
| E7 Basket | `numberOfDesiredUtxos:N,minimumDesiredUtxoValue:N` | `numberOfDesiredUTXOs:N,minimumDesiredUTXOValue:N` T/OutputBasket:9-10 | same; incoming aliases already present | differs and fixed, outbound only |
| E8 Label, LabelMap | `labelId:N` | `txLabelId:N` T/TxLabel:6,T/TxLabelMap:6 | same; incoming aliases already present | differs and fixed, outbound only |
| E9 Tag, TagMap | `tagId:N` | `outputTagId:N` T/OutputTag:6,T/OutputTagMap:6 | same; incoming aliases already present | differs and fixed, outbound only |
| E10 Commission | `payerLockingScript:A` | `lockingScript:A` T/Commission:12 | same; incoming alias already present | differs and fixed, outbound only |
| E11 User | `userId:N,identityKey:H,activeStorage:H?` | same T/User | same | same |
| E12 SyncState | `whenLastSyncStarted:D?` | `when:D?` T/SyncState:14,C667 | same | differs and fixed, inbound alias |
| SyncState common | `syncStateId:N,userId:N,storageIdentityKey:H,storageName:S,status:S,init:F,refNum:S,syncMap:S,satoshis:N?,errorLocal:S?,errorOther:S?` | same T/SyncState | same | same |
| Settings | `storageIdentityKey:H,storageName:S,chain:S,dbtype:S?,maxOutputScript:N` | same T/Settings | same | same |
| Settings extension | `settingsId:N` | absent | absent | toolbox-only |
| Settings capabilities | absent | `syncCheckpointVersion:N?,syncTransfer:O?` S927-936 | advertised | reference-only |
| Transaction common | `transactionId:N,userId:N,txid:H?,reference:B,description:S,satoshis:N,version:N,lockTime:N,rawTx:A?,isOutgoing:F` | same T/Transaction | same | same |
| Transaction proof | `proofTxid:H?` | `provenTxId:N?` T/Transaction:10 | same | owner's word; different value and relationship, not a rename |
| Transaction expiry | absent | `noSendExpiryMode:S?,noSendExpiryValue:N?,noSendExpiryDeadline:N?,noSendExpiryState:S?,noSendExpiryAnchorTxid:H?,noSendExpiryAnchorVout:N?,noSendExpiryReleasedAt:N?,noSendExpiryObservedAt:N?,noSendExpiryReclaimTxid:H?,noSendExpiryReclaimRawTx:A?,noSendExpiryReclaimDerivationPrefix:B?,noSendExpiryReclaimDerivationSuffix:B?,noSendExpiryReclaimSatoshis:N?` T/Transaction:40-54 | same | reference-only |
| ProvenTx | `provenTxId:N,txid:H,height:N,index:N,blockHash:H,merkleRoot:H,merklePath:A,rawTx:A` | same T/ProvenTx | same | same |
| ProvenTxReq common | `provenTxReqId:N,provenTxId:N?,txid:H,status:S,attempts:N,history:S,notified:F,notify:S,rawTx:A?,batch:S?` | same T/ProvenTxReq | same | same |
| ProvenTxReq status extras | `pending,inProgress,failed,notFound` | absent from WT sdk/types.ts:54-67 | absent | toolbox-only |
| ProvenTxReq extras | absent | `wasBroadcast:F?,rebroadcastAttempts:N?` T/ProvenTxReq:43-48 | same | reference-only |
| Output common | `outputId:N,userId:N,transactionId:N,basketId:N?,txid:H,vout:N,satoshis:N,lockingScript:A?,scriptLength:N,scriptOffset:N,providedBy:S,purpose:S?,outputDescription:S?,spentBy:N?,sequenceNumber:N?,spendingDescription:S?,spendable:F,change:F,derivationPrefix:B?,derivationSuffix:B?,senderIdentityKey:H?,customInstructions:S?` | same T/Output | same | same |
| Basket common | `basketId:N,userId:N,name:S` | same T/OutputBasket | same | same |
| Label common | `userId:N,label:S` | same T/TxLabel | same | same |
| Tag common | `userId:N,tag:S` | same T/OutputTag | same | same |
| LabelMap common | `transactionId:N` | same T/TxLabelMap | same | same |
| TagMap common | `outputId:N` | same T/OutputTagMap | same | same |
| Commission common | `commissionId:N,userId:N,transactionId:N,satoshis:N,keyOffset:S,isRedeemed:F` | same T/Commission | same | same |
| Deletion markers | absent on Basket, Label, Tag, LabelMap, TagMap, Certificate | `isDeleted:F` respective tables | needed to replicate deletion | reference-only; owner must provide storage/schema support |
| Synthetic row IDs | `certificateFieldId:N,txLabelMapId:N,outputTagMapId:N` | absent on composite-key tables | ignored unknown fields | toolbox-only; fields caller already omits certificateFieldId |

### Output rows in sync (#276)

The SQLx exporter and importer preserve the 25 columns of `T/Output:6-31`:
`created_at`, `updated_at`, `outputId`, `userId`, `transactionId`, `basketId`,
`spendable`, `change`, `outputDescription`, `vout`, `satoshis`, `providedBy`,
`purpose`, `type`, `txid`, `senderIdentityKey`, `derivationPrefix`,
`derivationSuffix`, `customInstructions`, `spentBy`, `sequenceNumber`,
`spendingDescription`, `scriptLength`, `scriptOffset`, and `lockingScript`.
These are the existing wire names; E1 and E6 describe the client conversion.
The public Rust entity and schema do not change.

`purpose` lands as given on insert (`EntityOutput.mergeNew` 320-330 inserts
the chunk row) and on a newer-row update (`mergeExisting` 347,
`this.purpose = ei.purpose`). A row without `purpose` is stored `''`, Go's
zero value (`go-wallet-toolbox@e824899` `wdk/table_output.go:23`,
`chunk_processor.go:389`); the TS reference refuses such a row (a missing
field stays `undefined`, `serialiseForKnex` writes `null`, `StorageKnex.ts:1795-1796`,
against `string('purpose', 20).notNullable()`, `KnexMigrations.ts:757`), so the
two references disagree and #350 holds the owner's pick. The column is `TEXT NOT
NULL` with no default here. It was `change` until #313, which the allocators'
managed-change filter offered as change.

At `edf6e03`, WT `storage/methods/getSyncChunk.ts:165-179` pushes the
`TableOutput` returned by `findOutputs` without selecting a smaller shape;
`I:704` declares `outputs?: TableOutput[]`. No output column is deliberately
omitted from default sync. `T/Output:39-65` omits `lockingScript` only for
`noScript` queries (`StorageKnex.ts:1290-1293`); sync does not set that flag.
The related `basket` and `tags` objects belong to `TableOutputX`
(`T/Output:34-37`), not the row.

`EntitySyncState.processSyncChunk` delegates outputs to `MergeEntity`
(`storage/schema/entities/EntitySyncState.ts:387,414-415`), which calls
`EntityOutput.mergeNew` for a missing row or `mergeExisting` for a found row
(`MergeEntity.ts:55-62`). `EntityOutput.ts:320-329` inserts the whole row and
translates its user, basket, parent transaction, and spender IDs.
`:340-357` updates only when the incoming timestamp is newer, translating
`spentBy` again and writing both descriptions. Its update assignment list
does not include `transactionId`, `satoshis`, `derivationPrefix`, `derivationSuffix`
or `sequenceNumber`; #276 preserves the received metadata on newer SQLx rows, and
since #298 the SQLx update writes the reference's columns and no others, leaving
those five as stored. `transactionId` is the match key (`EntityOutput.ts:306-311`),
so an incoming row on another transaction is another output. Null metadata clears the stored value; equal or older rows
leave it alone. This adds no validation guard. The existing timestamp check
runs in `upsert_output`, called by `process_sync_chunk_internal`; no earlier
helper compares incoming and local output timestamps.

The existing `processSyncChunk.json` request witness already contains all four
metadata fields plus `purpose` and `providedBy`; `getSyncChunk.json` records
only request arguments. Neither recorded an output-column omission, so neither
fixture changes. `sync_output_tests.rs` checks the stored columns after JSON
round trips, with different local IDs, full-range sequence numbers, newer and
null metadata, stale replays, and a spender sent in an earlier chunk.

## Boundaries and follow-up

The request audit covers the forty methods, including unsupported extensions.
Fixed scenes contain synthetic metadata and byte sentinels; they pin JSON
serialization and do not claim the supplied transaction, certificate, or key
offset would pass the storage provider's semantic validation.
It is not a claim that every remote operation works against the reference:
owner rows, unvalidated storage arguments, deletion markers, and beta.1's
embedded SDK types remain material interoperability limits. No public type,
schema, pin, SQL implementation, or local storage fixture is changed.

The captain should file separate findings for the owner groups: validated
storage names (the spelling of labels, baskets and tags); proof-update request/result shape; sync deletion/proof/expiry metadata;
structured sync errors and logs; lifecycle and unsupported remote methods.
The CLI uses a toolbox wallet against toolbox storage, so these wire renames
are invisible unless it points at a reference server. Tell the bsv-rs captain
that D1-D3, D5-D6 and D8 move with #105. Re-run and review the witnesses when
the dependency pin changes; do not auto-bless a mismatch.

T1: work is limited to a request/result's fields, without a chain query.
T2/T4: no proof or coin verdict is changed. T3: no extra network round trip.
T5: the server's pinned field contract replaces an undocumented assumption.
T6: every called method has an executable request witness; alias tests exercise
reference-shaped responses. No TS server deployment is exercised by this audit.

## CI landing requirement

Done at landing (commit 9652e2e on this branch): the required `Test Suite (ubuntu-latest, stable)` steps (lib, integration, doc) and the `Clippy` step build `--features sqlite,remote` (`.github/workflows/ci.yml` lines 15, 133, 138, 141, 167), so `tests/storage_wire.rs` (42 witnesses) and the lib `wire_tests` run on every pull request under contexts branch protection already requires. No new context was added; the required set stays as the workflow header names it.
