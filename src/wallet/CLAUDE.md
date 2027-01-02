# src/wallet/ - Wallet Implementation
> Full WalletInterface implementation combining storage, services, and cryptography

## Overview

`Wallet::process_action(StorageProcessActionArgs, &str)` posts the references or txids in `send_with` without `spend_lock`; `create_action_offering` with `no_send` builds, and its one-call form releases that lock before posting (#66).

`create_action` with a `sendWith` naming at least one txid and no inputs and no outputs builds nothing (`create_args::is_send_with_alone`, `Wallet::send_with_alone`): the reference's `isNewTx` false (ts-stack 57c5f130 `validationHelpers.ts` 805-807; `signer/methods/createAction.ts` 87 skips `createNewTx`, 132-140 processes the named set). After the validator and the permission checks (no output: no spending authorization asked) it calls the storage's `process_action` with `is_new_tx: false`, `is_send_with: true`, `is_no_send` and `is_delayed` from the options, without the spend lock, and answers `sendWithResults` alone (no `txid`, `tx`, `noSendChange`). The entries are the stored post's: `unproven` once a broadcaster takes it or for one already posted, `sending` when queued (`acceptDelayedBroadcast: true`) or when the post is refused, faults or times out, `failed` for a txid that is not a signed action of the caller's or that the caller aborted; a set with a `failed` member is not sent at all. The reference raises `WERR_REVIEW_ACTIONS` when an undelayed entry is not `unproven` (`Wallet.ts` 1300, 1667-1674); this door answers the entries, as its other posts do. The empty call with no `sendWith` stays a new transaction (the reference's remix of change). Witnesses: `tests/send_with_alone_tests.rs`.

Beside a signed action (`create_action` with `signAndProcess`, and `sign_action`) the named transactions go with the action: `send_set::post_action_with_named`, one function for both doors, posts the action's broadcast BEEF with each named transaction the process step moved in this call (the caller's own `noSend` action, queued `sending` under the action's batch) merged in, one post naming them and the action, as the reference's storage `processAction` shares `[...sendWith, txid]` in one `postBeef` (ts-stack 57c5f130 `storage/methods/processAction.ts` 124, 148; `attemptToPostReqsToNetwork.ts` 51); each txid's word is recorded through `update_transaction_status_after_post` (`broadcast::classify_for_txid`, the stored post's per-txid reading). An action that is `noSend` (said at create, at sign, or kept from its create) beside a non-empty `sendWith` is refused at both doors before anything is built, signed or written (`create_args::refuse_no_send_beside_send_with`); a `sendWith` alone is not that pair. The cells, this line by run (`tests/sign_door_send_with_tests.rs`, `tests/send_with_alone_tests.rs`), the reference by its lines:

| Cell (a deferred action with nothing of the caller's, or a new action, beside `sendWith: [P]`, P the caller's `noSend` payment) | This line | Reference (ts-stack 57c5f130) | |
|---|---|---|---|
| a broadcaster takes the post (S1; the create twin) | one post `[P, own]`; both `unproven`, `unproven`/`unmined` | one `postBeef` of `[P, own]`, both `unproven` (`processAction.ts` 124, 148, 418) | MATCH |
| no broadcaster takes it (a refusal, a fault, a timeout) | one post `[P, own]`; both `sending`, `sending`/`unsent`, the send-waiting task asks again | `WERR_REVIEW_ACTIONS` for an undelayed entry not `unproven` (`Wallet.ts` 1300, 1667-1674) | DIFFER (this line answers the entries) |
| a double-spend word on P | one post; both `sending`, a hint | review actions, `doubleSpend` | DIFFER (the same rule) |
| `acceptDelayedBroadcast: true` (S3) | nothing posted; both `sending`/`unsent` | both queued, nothing posted (`processAction.ts` 289-323, 370-395) | MATCH |
| `sendWith: []` (S4) | the action alone posted; P stays `nosend` | the action alone | MATCH |
| P unknown to the store (S5) | P `failed`, nothing written for it, the action posted alone | every entry `failed`, nothing posted (`processAction.ts` 242-251, 364) | DIFFER |
| P another user's (S5) | P `failed`, the other user's rows untouched, the action posted alone | `WERR_UNAUTHORIZED` after the new transaction's commit (`processAction.ts` 366) | DIFFER |
| P already `sending` from an earlier call | P `sending`, not carried; the action posted alone | a ready request joins the post (`StorageProvider.ts` 1196-1212, its status reading not read here) | DIFFER |
| the action `noSend` (S2; the create door with an output) | refused, `noSend and sendWith cannot be combined: ...`, nothing written | `WERR_INTERNAL('logic error')` before its commit (`processAction.ts` 429-443) | DIFFER (the same outcome, by name) |

With `returnTXIDOnly`, an immediate `create_action` post reads the untrimmed
`input_beef` from the committed `proven_tx_reqs` row by txid (#466).
`processAction` moved it there from the transaction row; the door's response
deliberately carries none. The wallet merges the signed transaction and keeps
its ancestor closure before posting. This uses the existing storage reader,
with no new result field. The reference stores `inputBEEF: storageBeef`
(`ts-stack@edf6e03`, `storage/methods/createAction.ts:725`); its signer passes
the signed bytes to `processAction`, whose immediate path reads the stored
request and calls `attemptToPostReqsToNetwork` (`processAction.ts:315-349`).

The `signAndProcess` answer omits `tx` under `returnTXIDOnly`, including with
`noSend` or `acceptDelayedBroadcast` (#467). It keeps `txid`, `noSendChange`
and `sendWithResults`. The field is already optional; with the option false
or absent the response is unchanged. The reference sets `r.txid`, maps
`r.noSendChange`, assigns `r.tx` only inside `if (!vargs.options.returnTXIDOnly)`,
and then sets `r.sendWithResults` (`signer/methods/createAction.ts:101-142`).
Its storage helper returns `undefined` under the option
(`storage/methods/createAction.ts:1725-1726`).

`create_action` refuses an empty caller `unlocking_script` or a zero `unlocking_script_length` with `Error::ValidationError` before BEEF parsing or storage (#212), at each input in `create_args`, ahead of its length match (#416); the sqlx door meets the same texts. The texts name the parameters bare: `The unlockingScript parameter must be hexadecimal string.` is the reference's byte for byte (`ts-stack@edf6e03` `validationHelpers.ts:522-530,595,758` and `WERR_INVALID_PARAMETER.ts:14`); `The unlockingScriptLength parameter must be a positive integer.` is the port's own in the reference's sentence shape. Hosts reserving a caller input must omit its script and supply a positive length.

For a caller-named stored input, the create door checks change, then the presence of a locking script and integer satoshis, then the live spendability check, including under `options.no_send = true` (#245). In `ts-stack@edf6e03` `packages/wallet/wallet-toolbox/src/storage/methods/createAction.ts`, the `:982` gate is disabled by default at `:61`; `markKnownInputsSpent` (`:399-436`, called at `:503`) decides. The port re-reads the stored output under the write lock before marking it spent. A spender with a txid requires double-spend review regardless of its status, including failed; it answers `Error::ReviewActions` (#264, the owner's ruling 18.4), the reference's `WERR_REVIEW_ACTIONS` text `Undelayed createAction or signAction results require review.` with one `doubleSpend` `ReviewActionResult` whose `competing_txs` names the spender (`:503-509`); its `txid` is `None`, the reference's `''` (the empty text in JSON), and `competing_beef` is the competing spend's BEEF: its bytes with their ancestry where they have left the wallet, else its txid alone. Through `WalletInterface` it is bsv-rs's `Error::WalletReviewActions`. A spender without a txid falls through to the output's `spendable` flag. Without a competing txid, an unspendable row uses `Error::ValidationError` with the live `:420-423` text: `The inputs[N] parameter must be spendable output. output <txid>:<vout> appears to have been spent (spendable=false).` Refusal preserves the original spender through a later abort. A pruned script can still be recovered from stored transaction bytes; zero satoshis and an empty stored script count as present. Missing data uses `Error::ValidationError` with `The <txid>.<vout> parameter must be output with valid lockingScript and satoshis`, without a trailing period (`:979-980`, `sdk/WERR_errors.ts:105`). The change guard and its `:972-976` text remain, and the failed-creator guard still applies.

`internalize_action` runs `internalize_args::validate_internalize_action_args` after originator validation and before the spend lock or BRC-29 derivation check (#376). The module is declared without a feature gate in `mod.rs`; the sqlx door calls the same validator at step 0. Outputs and their remittances, customInstructions and tags precede the description, labels bound, each normalized label and the BRC-177 incoming refusal (`ts-stack@edf6e03` `validationHelpers.ts:1052-1054`, `Wallet.ts:1245-1252`). `Error::ValidationError` still crosses the boundary as `WalletRefusal` of class `InvalidParameter`, with `Validation error: ` in its message. The module uses the `label.rs` normalization module, declared without a feature gate beside it; sqlx imports both, so local and remote storage use the same checks. After the BRC-177 refusal it refuses a basket insertion into the default basket, in every spelling the reference's validateBasket maps to `default`, with `The insertionRemittance.basket parameter must be a non-default basket` (ts-stack@4d0ea63c8 `signer/methods/internalizeAction.ts:93-99`); it validates again on the arguments a permission module chain returns (`wallet.rs`, after `chain_request`), so the rule holds there too, and the storage door's step 0 refuses the same set (`module_arguments_naming_the_default_basket_are_refused`, `permission_modules_basket_tests.rs`, a module rewriting the basket to `default`: refused with the sentence, nothing stored; it stays green with the wallet's second validation removed, the storage door refusing, so it pins the rule on the chain's arguments, not which door answers). The set is `names_default_basket`'s: ECMAScript's `trim` (U+FEFF stripped, U+0085 kept) and lowercasing, `validationHelpers.ts:411`. The ordering and unchanged storage are covered in `nosend_label_tests.rs`; `tests/storage_wire.rs` also pins the messages through a wallet over remote storage. The validator returns each wallet payment's sender as the key it parsed from the trimmed value (#453), and the BRC-29 check derives from that key, as the reference's signer derives from `vargs` (`signer/methods/internalizeAction.ts:56,86`): a sender with surrounding whitespace is accepted with the unpadded sender's derivation, where it was refused with `Invalid sender_identity_key: ...`. That refusal is gone; a 66-hex value off the curve is refused earlier, by the validator's `a valid compressed secp256k1 public key`. Witness: `padded_sender_on_p2pkh_derives_from_the_validated_sender`.

With a permissions manager configured, `internalize_action` asks it before the validator and the module chain, as the reference's manager asks before the underlying call (ts-stack@4d0ea63c8 `WalletPermissionsManager.ts:5056-5072`): each basket insertion's basket that is not a `p ` basket through `ensure_basket_access` at insertion usage, then each label that is not a `p ` label through the crate-private `ensure_label_apply_access` (the reference's `ensureLabelAccess`, `:1786-1835`: the admin originator admitted, an `admin` or `p ` label refused as admin-only, admitted with `seek_permission_when_applying_action_labels` off, else the level-1 protocol `action label <label>` for `self`), the request's description the reason for both (`:4991-5021`). A `p ` basket or label stays its module's. The other calls ask no label (`create_action`, `list_actions`, #786). Before, an originator with no grant inserted into any basket, an `admin ...` one included, and applied any label. Witnesses: `tests/internalize_permission_tests.rs`. The validator refuses an empty outputs list after the labels and ahead of the BRC-177 refusal (`validationHelpers.ts:1061-1066`), at both doors (`tests/internalize_empty_outputs_tests.rs`).

`create_action` runs `create_args::validate_create_action_args` after originator validation and ahead of its own work: the spend lock, the permission checks, the trust-self default and every storage call (#416). It is the module the sqlx door calls where it ran its checks, declared without a feature gate in `mod.rs` beside `internalize_args`, whose description, label and array-bound helpers it shares, so a `remote`-only build runs it too. Its order is `validateCreateActionArgs`'s (`ts-stack@edf6e03` `validationHelpers.ts:755-763`: description, inputs, outputs, labels, options), then the BRC-177 grammar and the capability refusal (`Wallet.ts:1154`, then 1161-1165), every text unchanged. Both doors match a BRC-177 module label with `label::is_brc177_no_send_label`, the prefix and its `startsWith` in one place (#363). `Error::ValidationError` crosses the boundary as `InvalidParameter` and the capability's `Error::InvalidOperation` as `InvalidOperation`. Before #416 a wallet over `StorageClient` handed these requests to the remote store, and the caller-input script texts of #212 answered ahead of the description. Witnesses: `create_nosend_labels_refused_before_remote_storage`, `create_description_refused_before_input_script` and `create_input_script_refused_before_output` (`tests/fixtures/internalize_order.rs`, through `tests/storage_wire.rs`), whose storage mock sees no `createAction`.

This module provides the main `Wallet<S, V>` struct that implements the complete `WalletInterface` trait from `bsv_sdk::wallet`. The Wallet orchestrates three components: `ProtoWallet` for cryptographic operations (key derivation, signing, encryption), a storage backend for persistent state (UTXOs, transactions, certificates), and a services backend for blockchain interaction (broadcasting, merkle proofs, chain height).

## Error boundary (#404, #185)

`From<crate::Error> for bsv_rs::Error` preserves a request refusal as
`WalletRefusal { class, message }`. A host matches the class, never its words.
`message` is the existing toolbox Display, including its prefix. The SDK
displays the message alone; the former generic `wallet error: ` wrapper is
absent. No toolbox variant or argument type changes.

For example, `ValidationError("bad input")` formerly displayed through the
SDK as `wallet error: Validation error: bad input`; it now displays as
`Validation error: bad input`. Every row below loses exactly the same
`wallet error: ` prefix, with the payload preserved byte for byte. The two
originator Display assertions reflect that move; the other legacy refusal
checks keep their existing payload text and assert the class beside it.

The reference is `ts-stack@edf6e03`,
`packages/wallet/wallet-toolbox/src/sdk/WERR_errors.ts`; the typed classes are
from `bsv-rs =0.9.0-beta.2`'s `src/error.rs`.

| Toolbox variant | `WalletRefusalClass` | Reference class | Message / Display |
|---|---|---|---|
| `ValidationError(detail)` | `InvalidParameter` | `WERR_INVALID_PARAMETER` | `Validation error: {detail}` |
| `TransactionRefused(detail)` (`processAction` refused the signed transaction itself, #980) | `InvalidParameter` | `WERR_INVALID_PARAMETER` | `Validation error: {detail}` |
| Direct acquire proof (`ValidationError`, #374) | `InvalidParameter` | `WERR_INVALID_PARAMETER` (`Wallet.ts:716-728`) | `Validation error: The args parameter must be valid encrypted and signed certificate and keyring from revealer. WERR_UNKNOWN: <message>` |
| List limit (`ValidationError`, #226) | `InvalidParameter` | `WERR_INVALID_PARAMETER` (`validationHelpers.ts:306-324`) | `Validation error: The limit parameter must be at least 1 length.` or `Validation error: The limit parameter must be no more than 10000 length.` |
| `InvalidArgument(detail)` | `InvalidParameter` | `WERR_INVALID_PARAMETER` | `Invalid argument: {detail}` |
| `InvalidBeef { offset, kind }` | `InvalidParameter` | `WERR_INVALID_PARAMETER` | `Invalid BEEF at byte {offset}: {kind:?}` |
| `SpendRefused { offset, txid, input, why }` | `InvalidParameter` | `WERR_INVALID_PARAMETER` | `spend refused at offset {offset}, input {input or none} of {txid}: {why}` |
| `NotFound { entity, id }` | `InvalidParameter` | `WERR_INVALID_PARAMETER` (nearest) | `Entity not found: {entity} with id {id}` |
| `UserNotFound(detail)` | `InvalidParameter` | `WERR_INVALID_PARAMETER` (nearest) | `User not found: {detail}` |
| `InvalidOperation(detail)` | `InvalidOperation` | `WERR_INVALID_OPERATION` | `Invalid operation: {detail}` |
| `InvalidTransactionStatus(detail)` | `InvalidOperation` | `WERR_INVALID_OPERATION` (`processAction.ts:477-478`; nearest for port-only guards) | `Invalid transaction status: {detail}` |
| `UnspendableCoin { outpoint, missing }` | `InvalidOperation` | `WERR_INVALID_OPERATION` (nearest) | `Unspendable coin: {outpoint}: its stored ancestry is incomplete, ancestor(s) not stored: [{missing joined with commas}]; createAction fetches none, and the wallet's other coins do not cover the action` |
| `DraftRefused { why, held }` | `InvalidOperation` | none; the port's own | `Draft refused: {why}; the action is released`, or `; the action {reference} is not released: abortAction on its reference releases its coins` |
| `FailedAncestor { txid }` | `InvalidOperation` | `WERR_INVALID_OPERATION` (nearest) | `Failed ancestor: {txid} is failed in this wallet; nothing built on it is assembled or broadcast` (`createAction`, `signAction` and a `sendWith`, whatever their options: `storage/sqlx/over_failed.rs`) |
| `PaymentHeld { txid, word }` (an action names the coin of a received payment no node holds yet, or that waits for its proof: it arrived over a parent with none and the action names no rule, or it is beaten, or it is a confiscation transaction) | `InvalidOperation` | none; the port's own | `Payment held: {txid} is valid and held: {word}. Its coin can be spent once a node holds it` (`... once its proof is checked` where it waits for that) |
| `ChainNotJudged { root, others }` (`StorageSqlx::retire_judged_chain`, #1027) | `InvalidOperation` | none; the port's own | `Chain not judged: ...`, naming `others`; nothing retired |
| `Duplicate { entity, id }` | `InvalidOperation` | `WERR_INVALID_OPERATION` (nearest) | `Duplicate entity: {entity} with id {id}` |
| `AccessDenied(detail)` | `Unauthorized` | `WERR_UNAUTHORIZED` | `Access denied: {detail}` |
| `AuthenticationRequired` | `Unauthorized` | `WERR_UNAUTHORIZED` | `Authentication required` |
| `InvalidIdentityKey(detail)` | `InvalidPublicKey` | `WERR_INVALID_PUBLIC_KEY` | `Invalid identity key: {detail}` |
| `InsufficientFunds { needed, available }` | `InsufficientFunds` | `WERR_INSUFFICIENT_FUNDS` | `Insufficient funds: need {needed}, have {available}` |
| `StorageNotAvailable` | `NotActive` | `WERR_NOT_ACTIVE` (nearest) | `Storage not available` |
| Permission module, unregistered scheme (#726) | `InvalidParameter` | plain `Error` (`WalletPermissionsManager.ts:859`); the keeper's reading | `Unsupported P-module scheme: p <scheme>` |
| Permission module, `p nosend` on a key call (#726) | `InvalidParameter` | plain `Error` (`WalletPermissionsManager.ts:800`) | `BRC-177 noSend expiry labels are only valid for createAction and listActions` |
| Permission module, unregistered basket or label scheme on a chained call (#757) | `InvalidParameter` | plain `Error` (`WalletPermissionsManager.ts:890-901`) | `Unsupported P-basket scheme: p <scheme>` or `Unsupported P-label scheme: p <scheme>` |
| Permission module, a `p ` label outside the grammar (#757) | `InvalidParameter` | plain `Error` (`WalletPermissionsManager.ts:920-958`) | `Invalid P-label format: <label>` |
| Permission module, a `p nosend` basket or label on a chained call (#757) | `InvalidParameter` | plain `Error` (`WalletPermissionsManager.ts:800`); the built-in module not ported, the keeper's 2026-11-04 reading | `BRC-177 noSend expiry labels are only valid for createAction and listActions` |
| Permission module's own refusal or unparsable answer (#726) | `InvalidParameter` | the module's `Error`, unwrapped | the module's text, or `P-module <key> for <method> is invalid` / `must be an object`, no prefix |
| `internalize_action` basket or label permission (`AccessDenied`) | `Unauthorized` | plain `Error` (ts-stack@4d0ea63c8 `WalletPermissionsManager.ts:1589,1807`), or the user's refusal | `Access denied: Basket "<basket>" is admin-only.`, `Access denied: Label "<label>" is admin-only.`, or the handler's refusal as `create_action`'s basket check answers it |
| `create_action` (a new action) and `sign_action`, `noSend` beside a non-empty `sendWith` (`ValidationError`, `create_args.rs`), both doors | `InvalidParameter` | `WERR_INTERNAL` (`storage/methods/processAction.ts:429-443`, ts-stack 57c5f130), before its commit | `Validation error: noSend and sendWith cannot be combined: a noSend action is not sent, and sendWith sends the named transactions with this action` |
| `internalize_action` empty outputs (`ValidationError`), both doors | `InvalidParameter` | `WERR_INVALID_PARAMETER` (sdk `validationHelpers.ts:1061-1066`) | `Validation error: The outputs parameter must be at least one output to internalize from the transaction` |
| `internalize_action`, one `outputIndex` named more than once, any protocols, new or merge (`ValidationError`, `internalize_args.rs`), both doors | `InvalidParameter` | `WERR_INVALID_PARAMETER` for the mixed pair on a merge (`storage/methods/internalizeAction.ts:345-359`); a store error for every other pair | `Validation error: The outputs parameter must be unique outputIndex values` |
| `internalize_action`, a received transaction with no checked proof that no named instance took (`ReviewActions`, `internalize_answer.rs`; DECISIONS 29.1, readings 1, 7, 10 and 15 of section 30) | `WalletReviewActions` (wire code 5), not a refusal class: valid, held, still being sent (`sending`), or refuted by a competitor's checked proof (`failed`) | `WERR_REVIEW_ACTIONS` (ts-stack@11faa7d1 `Wallet.ts:1604-1612`), whose send results there are `failed` or `sending`; here `sending`, and `failed` only on a competitor's checked proof, never on a broadcaster's word; a remote store's `failed` is passed on as it answered it | `Undelayed createAction or signAction results require review.`, then for a held one (`held_sentence`) `The payment is valid and held: <the word it stands on>. It is still being sent and will be counted once a node holds it; the payer has nothing more to do.`, or, of one held beside another of the wallet's that spends the same coin (#1090), `another transaction that spends a coin it spends is counted in its place`, taken once that one ends or its own proof is checked (no word over a remote store; `once its proof is checked` where the host asks for it), then each instance's line from the door notes on the request that name this wallet's user (`door_words_for`; none when this call made no post, the sentence alone), `name: "words"` with control characters out and each quote and backslash escaped, `; ` between them, each instance's words cut to 256 bytes, the whole to 1024; the txid, one send result `sending`, one review result `doubleSpend` (competitors in `competing_txs`), `invalidTx` (every instance said no) or `serviceError` (no instance answered, no services); a presentation a competitor's checked proof refutes: the send result `failed` and `doubleSpend` naming it, nothing written, nothing posted |

Neither reference supplies dedicated not-found, duplicate, unspendable-coin,
failed-ancestor or storage-not-available classes. The nearest classes describe
an invalid requested identifier or an operation unavailable in the wallet's
state. They do not provide distinct host status codes for those subcases.
`InvalidBeef` and `SpendRefused` are argument refusals, not separate BEEF classes.

Faults are bsv-rs's typed `WalletFault { family, message }` (#439, since the
beta.4 re-pin), the message the toolbox Display unchanged; its display and
its wire frame (code 1) equal the `WalletError` of the same message, byte for
byte, so no host text moves. `WalletFaultFamily` is non-exhaustive: a host
match carries a wildcard arm.

| Family | Toolbox variants |
|---|---|
| `Transport` | `NetworkError`, `HttpError` |
| `Service` | `ServiceError`, `RetireUnsettled`, `BroadcastFailed`, `NoServicesAvailable`, `RateLimited`, `NoExplorerAnswered` |
| `Storage` | `StorageError`, `DatabaseError`, `SqlxError`, `MigrationError`, `SyncError`, `SyncConflict`, `LockTimeout` |
| `Internal` | `TransactionError`, `SigningError`, `JsonError`, `IoError`, `Internal`, and the wallet's 28 direct sites below (`internal_fault`) |

These variants do not establish a classed request refusal. A provider
outage must not become a refusal by matching a phrase in its detail.

`StoreBusy` keeps `WalletBusy { detail, retry_after_ms: None }` for every
`StoreBusyReason`, and `ReviewActions` keeps `WalletReviewActions` with its
results (`WERR_REVIEW_ACTIONS`). `SdkError` passes its SDK error through,
including an existing refusal or transport fault.

The SDK's binary wallet wire frames only classes with `wire_code()`:
`InvalidParameter` uses 6 and `InsufficientFunds` uses 7. `ReviewActions`
continues to use 5. Other mapped classes have no binary code and the SDK
frames them as code 1, `Wallet operation failed`; its HTTP JSON client can
read their named class. The storage JSON-RPC fixtures exercise a separate
protocol and require no changes for this boundary conversion.

The authenticated storage client's response-wait timeout carries an SDK
`TransportFault` with `MayHaveBeenReceived`, no status and the original
`Request timed out` detail. Storage-level hosts receive
`Error::SdkError(bsv_rs::Error::TransportFault { .. })` instead of
`Error::NetworkError("Request timed out")`. Its SDK Display is now
`transport fault MAY_HAVE_BEEN_RECEIVED: Request timed out`, formerly
`wallet error: Network error: Request timed out`. The response-channel closure
remains a local `NetworkError`; it supplies no remote outcome.

BEEF verification retains a `ChainTrackerError::TransportFault` as
`Error::SdkError`, so the internalize door and proof helpers preserve its
class, status, detail and rate-limit wait. SDK Display loses the former
`wallet error: Service error: ChainTracker verification failed: ` prefix.
Missing mining context and untyped tracker errors keep the service-fault text.
The service-factory lookup in the internalize door still wraps errors from a
custom `WalletServices::get_chain_tracker`; built-in Services only reports
missing configuration there. That custom-provider erasure remains under #185.

Per tracker cause at the internalize door (#769): a typed transport fault is
the SDK's `TransportFault` (bsv-wallet-cli's Service, 502); a proof at a
height the header service does not have holds as `ServiceError`, family
`Service` (Service, 502, retryable), where the reference refuses it as an
invalid root, a kept divergence pending the owner's word
(`docs/DIVERGENCES.md` AD1); a wrong root at a known height is `InvalidBeef`,
`InvalidParameter` (Validation, 400). Witnesses in
`src/storage/sqlx/internalize_no_header_tests.rs`.

Three of the four reference/status guards in `validate_transaction_for_abort`
use `Error::into_invalid_parameter`: it wraps the variant's unchanged Display
in `SdkError(WalletRefusal { class: InvalidParameter, message })`. This is a
site-specific override, not a change to every `InvalidTransactionStatus`.
Storage-level hosts receive that SDK wrapper where these guards returned
`Error::InvalidTransactionStatus(text)`. The fourth, the unproven-status
guard, carries the same class and text in the acceptance record below.

An abort refused because acceptance is stored carries bsv-rs's typed record
(#439, the owner's 20.4 (a)): `Error::SdkError(bsv_rs::Error::AbortAccepted(
Box<AbortAcceptance>))` with `reference` (the caller's), `class` (the
guard's own), `message` (the guard's whole Display), and `txid`, `status` and
`accepting_word` when the guard knows them (`Error::abort_accepted`). The
unproven-status guard keeps `InvalidParameter` (wire code 6), its status
`unproven`; the shared stored-acceptance guard (`refuse_if_accepted`'s text)
keeps `InvalidOperation` (wire code 1, `Wallet operation failed`), its
accepting word named. The record displays the guard's text at the storage
level and through the SDK, exactly as the `WalletRefusal` of the same class
and message, and never reaches the wire. Retirement guards keep
`Error::InvalidTransactionStatus(text)` (`InvalidOperation` at the wallet
boundary) and build no record.
The `SdkError` Display is transparent for an SDK `WalletRefusal`, so the
storage caller sees the same message too; other SDK errors retain their
`SDK error: ` prefix.
`StorageProvider.ts:716-720` raises `WERR_INVALID_PARAMETER` for non-outgoing
and unabortable actions. The process door instead raises
`WERR_INVALID_OPERATION` (`storage/methods/processAction.ts:477-478`). The
port-only missing-txid, proven-descendant, stored-acceptance, unknown-status
and spent-output guards retain the nearest `InvalidOperation` judgement.
The reference's on-chain abort answers `aborted: false`
(`StorageProvider.ts:878-889`); a dedicated abort-on-chain variant remains
an owner's public API decision under #185.

An honoured abort of an action whose post was in flight is undone by a
take heard after it (the keeper's readings 18 and 20 of section 30): a
release made on no evidence does not stand against a take, whichever act
released it. The one write that applies the take (any of its five
writers) reads each `failed` row of the wallet's own by its state:
released with no competitor's checked proof on record, it puts the action
back `unproven`, its free inputs spent by it again, its own outputs that
nothing spent spendable, with a `takenAfterAbort` note naming the
instances where the abort's mark is on the request (`takenAfterRelease`
where an earlier release wrote none); an input still locked by it, or a
`spent-proven` check on record, recovers nothing and the request keeps
its word (`src/storage/sqlx/abort_recovery.rs`). The call answered
`aborted: true` and is not answered again: the host reads the undo from
`listActions` (the action `unproven`) and the balance. A checked proof
completes the action, a `failed` one included, with its inputs spent by
it and its change counted, and a later action that spends one of them ends
in that write (`src/storage/sqlx/proof_completion.rs`). The
descendants the abort ended stay ended when the root is recovered.

The direct SDK guards below carry classed refusals too, with their
message bytes unchanged. Hosts matching `WalletError` at these doors must
read `WalletRefusalClass`; SDK Display loses the generic `wallet error: `
prefix, as for the variant mapping above:

- `sign_action`'s empty reference is `InvalidParameter`
  (`validationHelpers.ts:439-441,861`). Missing pending data is
  `NotImplemented`, the reference's `WERR_NOT_IMPLEMENTED`
  (`signer/methods/signAction.ts:57-60`). The port's expired-cache refusal
  uses that missing-session class as a judgement: the reference has no TTL.
- `internalize_action`'s output index and derivation mismatch are
  `InvalidParameter` (`signer/methods/internalizeAction.ts:57-58,88-89`).
  Its invalid-sender guard is gone (#453): the validator's sender reaches
  the derivation already parsed. A payment output's script must equal the
  derived key's P2PKH byte for byte: a 25-byte P2PKH paying another key
  answers `Derivation mismatch for output <n>: derived <hash> != script
  <hash>`, any other script the reference's `The paymentRemittance
  parameter must be locked by script conforming to BRC-29` (ts-stack
  4d0ea63c8 `internalizeAction.ts:79-91`), both `InvalidParameter`. The
  check reads the subject unlinked (`Transaction::from_beef_subject`); a
  BEEF with a payment output whose subject cannot be read answers `Cannot
  read the BEEF's subject transaction to check payment outputs: <bsv-rs
  error>`, `InvalidParameter`, before storage
  (`tests/internalize_payment_subject_tests.rs`,
  `tests/internalize_payment_lock_tests.rs`).
- `prove_certificate`'s absent and ambiguous certificate matches are
  `InvalidParameter` (`signer/methods/proveCertificate.ts:28-29`).
- A privileged request on a wallet with no privileged key manager (the
  seven key calls, the direct `acquire_certificate`; `prove_certificate`
  answers its decrypt catch instead, see Privileged key route)
  is `NotImplemented` with the reference's text, `Privileged operations
  require the Wallet to be configured with a privileged key manager.`
  (`Wallet.ts:460-461`, a plain `Error` there; #186, #142).

The remaining direct constructors are faults or the SDK reference's plain
`Error`/`TypeError` paths. They carry no WERR class to preserve. Since the
beta.4 re-pin they are `WalletFault` of family `Internal` (`internal_fault`,
the former `WalletError` with the same text). This table accounts for every
retained site in `wallet.rs` (line numbers as of beta.3):

| Site in `wallet.rs` | Fault and reason for an `Internal` fault |
|---|---|
| `create_action_at`, signing and processing (1390, 1402) | The wallet's atomic build failed and rolled back; not a caller-argument guard. |
| `create_action_at`, missing broadcast BEEF (1635) | The wallet failed to assemble its own broadcast bytes. |
| `create_action_at`, txid decode (1670) | The wallet produced a malformed txid. |
| `create_action_at`, unsigned build (1724) | Local transaction assembly failed. |
| `create_action_at`, reference decode (1729) | Storage returned malformed reference bytes, not the caller's reference. |
| `create_action_at`, BEEF parse/encode (1829, 1840) | Parsing stored ancestry or encoding the wallet's result failed. |
| Key-linkage methods (2015, 2019, 2056) | A key returned by the SDK failed to parse. |
| `sign_action`, sequence patch (2185) | The wallet's cached transaction could not be patched after the caller input was validated. |
| `sign_action`, signing/processing (2218, 2284) | Local signing or processing failed; the text says the coins were released only when the door's own abort answered (`release_after_failure`), and otherwise what the abort answered. A processing error is wrapped and aborts only when it is `Error::TransactionRefused`, at `create_action`'s process step too; every other keeps its class and the action is as the store holds it (#980). |
| `sign_action`, broadcast preparation (2379) | Cached ancestry could not produce the wallet's broadcast bytes. |
| `sign_action`, txid decode (2415) | The signed transaction's own txid failed to decode. |
| `sign_action`, BEEF parse/encode (2433, 2443) | Parsing cached ancestry or encoding the wallet's result failed. |
| `internalize_action`, key derivation (2420) | The SDK failed to derive a key from the validated sender. |
| `internalize_action`, payment remittance with no validated sender | The validator pairs a sender with every payment remittance (`internalize_args.rs:94-101`), so the arm is not reached; were the pairing to break, the door stops with `internalize output <n> carries a payment remittance with no validated sender` and the derivation check is never skipped. |
| `prove_certificate`, missing stored keyring (2925) | Incomplete stored certificate data; `MasterCertificate.ts:35-37,350` raises plain `Error` for a missing record. |
| Field name helper (3469) | The SDK reference raises plain `Error`, `MasterCertificate.ts:23-29`. |
| Reveal array limit (3478) | The SDK reference raises plain `TypeError`, `MasterCertificate.ts:125-129`. |
| Duplicate reveal name (3486) | The SDK reference raises plain `Error`, `MasterCertificate.ts:138-140`. |
| Record entry limit (3499) | The SDK reference raises plain `Error`, `MasterCertificate.ts:43-45`. |
| Field/keyring base64 helpers (3519, 3522) | The SDK reference raises plain `Error`, `MasterCertificate.ts:63-73,351-364`. |
| Serial base64/length helpers (3859, 3864, 3869) | The SDK reference raises plain `Error`, `MasterCertificate.ts:63-78,365`. |
| Field recovery (3875) | Decryption/UTF-8 recovery failed; the reference catches these as plain `Error`, `MasterCertificate.ts:573-622`. |
| Missing reveal field (3888) | The SDK reference raises plain `Error`, `MasterCertificate.ts:370-379`. |

`direct_refusal_tests.rs` checks the direct sign, abort and certificate
lookups; `nosend_label_tests.rs` checks the internalize guards. The BEEF
proof-helper tests exercise all three transport classes, status and detail.
For #185, the custom `get_chain_tracker` factory erasure and the local
response-channel closure remain; neither is reclassified by matching text.

## ProtoWallet refusal words at beta.3 (#419 item 4)

The delegated signature and HMAC methods validate their arguments before
cryptography (bsv-rs #415). These messages are `WalletRefusal` with class
`InvalidParameter`, displayed without a prefix. Valid cryptographic misses
retain `wallet error: Signature is not valid` and `wallet error: HMAC is not valid`.

| Condition | Before beta.3 | At beta.3 |
|---|---|---|
| Noncanonical signature | `invalid signature: DER too short`, `invalid signature: Expected sequence tag 0x30`, or the DER parser's other words | `The signature parameter must be a canonical DER-encoded ECDSA signature` |
| Signature over 72 bytes | DER parser error or crypto miss | `The signature parameter must be at most 72 bytes` |
| Missing signing data/hash; both supplied | `wallet error: data or hashToDirectlySign must be provided`; both accepted | `The data, hashToDirectlySign parameter must be exactly one value` |
| Missing verification data/hash; both supplied | `wallet error: data or hashToDirectlyVerify must be provided`; both accepted | `The data, hashToDirectlyVerify parameter must be exactly one value` |
| Protocol name below 5 / above 400 bytes | `protocol validation error: protocol name must be at least 5 characters` / `protocol validation error: protocol name must be 400 characters or less` | `The protocolID[1] parameter must be at least 5 length.` / `The protocolID[1] parameter must be no more than 400 length.` |
| Empty / oversized key ID | `protocol validation error: key ID must be at least 1 character` / `protocol validation error: key ID must be 800 characters or less` | `The keyID parameter must be at least 1 length.` / `The keyID parameter must be no more than 800 length.` |
| Privileged operation without a reason | Ignored | `The privilegedReason parameter must be a value when 'privileged' is true` |
| Reason below 5 / above 50 bytes | Ignored | `The privilegedReason parameter must be at least 5 length.` / `The privilegedReason parameter must be no more than 50 length.` |
| Data over 268435456 bytes | Processed | `The data parameter must be at most 268435456 bytes` |

`tests/proto_validator_pin.rs` exercises the delegated methods and their
class and message together. The table's large data bound is the upstream
entry's reading; the toolbox witnesses do not allocate that input.

The same checks reach `get_public_key`, `encrypt`, `decrypt` and the
inherent linkage methods at beta.3 (bsv-rs #420). The identity-key branch
now checks supplied arguments too. Missing `protocolID` changes from
`wallet error: protocolID is required when identityKey is false` to
`The protocolID parameter must be a [securityLevel, protocolName] tuple`;
missing `keyID` changes from `wallet error: keyID is required when identityKey is false`
to `The keyID parameter must be a string`. An empty `keyID` uses the
length refusal in the table. `Counterparty::from_hex` now refuses a valid
uncompressed key with `The counterparty parameter must be no more than 66 length.`
where beta.2 parsed and accepted it. Oversized plaintext and ciphertext
use `The plaintext parameter must be at most 268435456 bytes` and
`The ciphertext parameter must be at most 268435456 bytes` where beta.2
processed them. The public-key, cipher and encoded-counterparty cases are
also pinned in `tests/proto_validator_pin.rs`.

Both linkage methods delegate through ProtoWallet's `WalletInterface`
adapter (through the key route since #569), retaining `privileged` and
`privilegedReason` for its beta.3 validator. The inherent argument types
omit those fields. Missing, short and long reasons use the same three refusal texts above, before any
linkage cryptography; the returned counterparty keys remain compressed.

## HMAC and the result rows at beta.4 (#488)

`create_hmac` and `verify_hmac` delegate to bsv-rs's `ProtoWallet`, so since
the beta.4 re-pin (bsv-rs #379) the wallet issues the amended BRC-56 tag,
keyed by the ECDH X coordinate without its leading zero octets, and accepts
both that tag and the 32-byte-key tag (the named, counted legacy form). At
beta.3 it issued the 32-byte-key tag and refused the minimal-length one with
`HmacMinimalLengthKey`. Witness: `hmac_key_tests.rs` (bsv-rs's two
leading-zero vectors).

A JSON or wire client of the wallet (bsv-rs's `HttpWalletJson` and
`WalletWireTransceiver`, the CLI's daemon among the hosts) applies the
reference client's result rows since beta.4 (bsv-rs #487, #495). The
wallet's answers read back through `HttpWalletJson` against a loopback mock:
`discovery_rows_tests.rs` (the nine discovery rows; an overlay entry the
reference drops, `OverlayCertificate::is_reference_record`, is dropped from
the answer, so an unsigned one, an empty keyring value or a value
`Certificate.verify()` refuses before it verifies (an empty or non-canonical
DER signature, a malformed outpoint, type, serial or field name; D28) no
longer reaches R74 or R80; since #495 the door also verifies each overlay
signature and decrypts the fields, see Discovery trust) and `result_rows_tests.rs` (R86's keyring,
the `createSignature` data form, and CLI #371's unsigned input recorded in
today's words).

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         Wallet<S, V>                            │
│  (Implements WalletInterface with full storage and services)    │
├─────────────────────────────────────────────────────────────────┤
│  ProtoWallet     │    Storage (S)     │    Services (V)         │
│  - Key derivation│    - UTXOs         │    - Broadcasting       │
│  - Signing       │    - Transactions  │    - Merkle proofs      │
│  - Encryption    │    - Certificates  │    - UTXO status        │
│  - HMAC          │    - Labels/Tags   │    - Chain height       │
├──────────────────┴───────────────────┴──────────────────────────┤
│                       WalletSigner                              │
│  - BIP-143 sighash computation                                  │
│  - P2PKH / P2PK unlocking script generation                     │
│  - Key derivation via BRC-29 protocol + counterparty            │
│  - Unlocking script templates for deferred signing              │
├─────────────────────────────────────────────────────────────────┤
│                    PendingTransaction Cache                     │
│  - Caches unsigned transactions for deferred signing            │
│  - 24-hour TTL with automatic cleanup                           │
├─────────────────────────────────────────────────────────────────┤
│              BRC-98/99 Permission Enforcement                   │
│  - Protocol access control (DPACP)                              │
│  - Basket access control (DBAP)                                 │
│  - Certificate access control (DCAP)                            │
│  - Spending authorization (DSAP)                                │
├─────────────────────────────────────────────────────────────────┤
│              Balance & Sweep Helpers (P3-07)                    │
│  - balance() / balance_and_utxos() for UTXO summaries           │
│  - sweep_to_address() for full-wallet sweeps                    │
├─────────────────────────────────────────────────────────────────┤
│                  Certificate Issuance Protocol                  │
│  - BRC-104 mutual auth with certifiers via bsv-rs Peer (#315)   │
│  - Field encryption and master keyring creation                 │
│  - HMAC-based serial number verification                        │
├─────────────────────────────────────────────────────────────────┤
│              Overlay Service Discovery (lookup.rs)              │
│  - OverlayLookupResolver trait for SLAP/SHIP queries            │
│  - HttpLookupResolver with endpoint failover                    │
│  - BEEF/PushDrop certificate parsing                            │
├─────────────────────────────────────────────────────────────────┤
│              Scaffolding Types                                  │
│  - PrivilegedKeyManager trait (two-factor auth, wired in)       │
│  - LookupResolver (legacy stub in wallet.rs)                    │
│  - WalletLogger (operation diagnostics)                         │
└─────────────────────────────────────────────────────────────────┘
```

## Files

| File | Lines | Purpose |
|------|-------|---------|
| `mod.rs` | ~102 | Module declaration with documentation, exports `Wallet`, `WalletOptions`, `WalletSigner`, `PendingTransaction`, `SignerInput`, `ScriptType`, `UnlockingScriptTemplate`, `WalletBalance`, `UtxoInfo`, `HttpLookupResolver`, `OverlayCertificate`, `OverlayLookupResolver` |
| `wallet.rs` | ~3547 | Main `Wallet<S, V>` struct implementing `WalletInterface` with 28 methods, plus `PendingTransaction`, `WalletBalance`, `UtxoInfo`, `PrivilegedKeyManager`, `LookupResolver`, `WalletLogger`, balance/sweep helpers, permission checks, and helper functions |
| `draft.rs` | ~480 | What the wallet checks of a store's draft before it signs; `DraftRefusal`, the check with its figure and limit; `OutputMark`, how an added output is marked |
| `send_set.rs` | ~210 | The post of a signed action with the named transactions its call queued, one function for `create_action` and `sign_action` (`post_action_with_named`), and the ancestor closure the create door's BEEF is pruned to (`keep_ancestor_closure`) |
| `signer.rs` | ~993 | `WalletSigner` for transaction signing with BIP-143 sighash, `UnlockingScriptTemplate` for deferred signing, transaction parsing, and script generation |
| `certificate_issuance.rs` | ~1430 | Certificate issuance protocol implementation (BRC-104) for acquiring certificates from certifier services |
| `certificate_issuance_public.rs` | ~200 | The production issuance client's refusals at connect, the address ranges and the pinned no-redirect client (#334) |
| `certificate_issuance_auth.rs` | ~140 | The issuance request over BRC-104 mutual auth: a Peer per call over the wallet's `ProtoWallet`, the answer verified and its sender returned (#315) |
| `key_route.rs` | ~190 | The key route (#186, #142, #569): a key call or a key-linkage reveal with `privileged: true` to the `PrivilegedKeyManager`, its arguments intact, else the reference's refusal; every other call to the everyday `ProtoWallet`; the route as a `WalletInterface` for bsv-rs's certificate helpers |
| `direct_acquire.rs` | ~210 | Direct `acquire_certificate` argument validation and normalization, signature verification and keyring decryption proof before storage (#311, #374) |
| `internalize_answer.rs` | ~270 | The review-actions refusal of an internalize the storage door holds: raised for every storage result `StorageInternalizeActionResult::answer` does not read as a take, over a local store and a remote one, so a result that call cannot read is refused as held: one `sending`, without the sentence that the payment is valid and held, which its store did not say; one its store answered `failed` is refused with that store's results as given; witness `internalize_reader_tests.rs`, the one storage-to-SDK send-result mapping (`send_result`, also createAction's and signAction's), the message (the reference's sentence, this user's door notes, cleaned, quoted, bounded 256 and 1024 bytes; `clean_words`, which the door writes its notes with) |
| `label.rs` | ~110 | Label normalization as validateLabel leaves a label, ECMAScript's trim and lowercase, for both doors and list filters (#379, #392), and the BRC-177 module-label matcher both doors call (#363); declared without a feature gate, the sqlx folder imports it as `label` (#420); `normalize_label` and `trim_ecmascript` are public since #505, re-exported as `bsv_wallet_toolbox_rs::wallet::{normalize_label, trim_ecmascript}`, the one definition of the reference's label rule for every host (bsv-wallet-cli#376's spend gate); `is_ecmascript_whitespace` stays private |
| `discovery_search.rs` | ~320 | The reference's attribute matcher (`identityUtils.ts:140-280`): search normalization, legacy `/gi` literals, the five-class tokenizer and stop words, the NFD and Mn fold (#474) |
| `lookup.rs` | ~760 | Overlay service discovery: `OverlayLookupResolver` trait, `HttpLookupResolver` implementation, SLAP host parsing (the token read by `lookup_decode.rs`'s `slap_token`, which keeps refusing a key-only and a no-CHECKSIG token in the beta.6 words where bsv-rs #618's `PushDrop::decode` reads them since beta.7, as the reference's `decodeCanonicalPushDrop` refuses both; the reference site's helper is bsv-rs's `overlay::decode_and_verify_overlay_admin_token`, and the one corner where `slap_token` differs from beta.6's words is a 33- or 65-byte key that fails to parse with no `OP_CHECKSIG` second: `Expected OP_CHECKSIG after pubkey`, where beta.6's decode parsed the key ahead of the CHECKSIG check and gave the key's error; the move onto the helper is #813's, no code here; since the beta.8 pin the advertisement's transaction is read from its BEEF's subject unlinked, `Transaction::from_beef_subject`, as bsv-rs's own resolver reads it, so the default link budget of GHSA-gvmh-f5gf-5vjj never drops a host, and an answer whose `txid` hint is not a string no longer parses, bsv-rs #735: `lookup_beta8_tests.rs`), deduplication |
| `lookup_decode.rs` | ~175 | The overlay output read as the reference's `decodeIdentityOutput` (`decode_identity_output`), and the door's signature check and decryption (`OverlayCertificate::verified_and_decrypted`) (#495) |
| `lookup_evidence.rs` | ~360 | Each overlay output's chain evidence verified with the wallet's tracker before its token is read and fenced after the certificate's crypto, the reference's `IdentityEvidenceVerifier` and its limits (`overlay_certificates`, #502) |
| `lookup_record.rs` | ~230 | The reference's bounds on the overlay record (`certificateRecord`, `is_reference_record`) |
| `lookup_fixture.rs` | ~130 | Test only: the reference's identity record, its keyring for `anyone` and its token, as `publicly_reveal_attributes` builds them |

## Key Exports

### Wallet Struct

```rust
pub struct Wallet<S, V>
where
    S: WalletStorageProvider + Send + Sync,
    V: WalletServices + Send + Sync,
{
    proto_wallet: ProtoWallet,
    storage: Arc<S>,
    services: Arc<V>,
    identity_key: String,
    chain: Chain,
    options: WalletOptions,
    signer: WalletSigner,
    pending_transactions: Arc<RwLock<HashMap<String, PendingSignAction>>>,
    user_id: i64,
    privileged_key_manager: Option<Arc<dyn PrivilegedKeyManager>>,
    permissions_manager: Option<Arc<WalletPermissionsManager>>,
}
```

Generic wallet implementation parameterized by:
- `S` - Storage backend (e.g., `StorageSqlx`, `StorageClient`)
- `V` - Services backend (e.g., `Services`)

The `user_id` field is resolved during construction via `storage.find_or_insert_user()` and used to build `AuthId` for all storage calls.

The `privileged_key_manager` field is optional; when set via `set_privileged_key_manager()`, a key call with `privileged: true` is routed through it (see Privileged key route below).

The `permissions_manager` field is optional; when set via `set_permissions_manager()`, wallet operations check BRC-98/99 permissions (protocol, basket, certificate, spending) before proceeding.

### PendingTransaction

```rust
pub struct PendingTransaction {
    pub reference: String,              // Unique reference for this pending transaction
    pub raw_tx: Vec<u8>,                // The unsigned transaction bytes
    pub inputs: Vec<SignerInput>,       // Input metadata for signing
    pub input_beef: Option<Vec<u8>>,    // BEEF data for broadcasting
    pub is_no_send: bool,               // Whether to skip broadcast
    pub is_delayed: bool,               // Whether delayed broadcast was requested
    pub send_with: Vec<String>,         // TXIDs to send with
    pub created_at: DateTime<Utc>,      // When this pending transaction was created
}
```

Cached transaction awaiting signature via `sign_action`. Created when `create_action` is called with `sign_and_process = false`. Expires after 24 hours (configurable via `PENDING_TRANSACTION_TTL_SECS`).

`SignableTransaction.reference` holds the storage reference's decoded bytes: 12 random bytes, not the UTF-8 bytes of its base64 text (#285). Base64-encode that field for `SignActionArgs.reference`; the pending cache and storage RPC use the original base64 string. A malformed base64 storage reference fails the deferred create result before caching with `WalletError("Invalid storage reference: ...")`.

The binary wallet wire carries the raw bytes after their varint length. Since the `bsv-rs =0.9.0-beta.2` pin (bsv-rs edfc535) direct JSON serde writes this field as base64, the reference's JSON string, which is the stored reference text byte for byte; at beta.1 it was hex.

### WalletBalance & UtxoInfo

```rust
pub struct WalletBalance {
    pub total: u64,              // Total satoshis across spendable outputs
    pub utxos: Vec<UtxoInfo>,    // Individual UTXOs (empty for balance(), populated for balance_and_utxos())
}

pub struct UtxoInfo {
    pub satoshis: u64,           // Satoshi value of this output
    pub outpoint: String,        // Outpoint in "txid.vout" format
}
```

Returned by `balance()` and `balance_and_utxos()`. Both use `#[serde(rename_all = "camelCase")]` for cross-SDK wire compatibility.

### WalletOptions

```rust
pub struct WalletOptions {
    pub script_verifier: Option<Arc<dyn SpendVerifier>>, // Default: None
    pub rng_seed: Option<[u8; 32]>,              // Default: None (OS entropy); separate from the storage seed
    pub include_all_source_transactions: bool,  // Default: true
    pub auto_known_txids: bool,                 // Default: false
    pub trust_self: Option<String>,             // Default: Some("known")
    pub settings_manager: Option<Arc<WalletSettingsManager>>, // Default: None
    pub max_fee_rate: u64,                       // Default: 500 satoshis per 1,000 bytes
    pub max_fee_extra: u64,                      // Default: 100 satoshis
    pub max_change_outputs: u32,                 // Default: 1000
    pub max_server_fee: Option<u64>,             // Default: None, no server fee is taken
    pub received_take: Option<ReceivedTake>,     // Default: None, the store's value stands
}
```

`SpendVerifier`, `SpendRequest` and `SpendVerificationContext` are exported
at the crate root beside `WalletOptions`. The methods are synchronous where
`SpendVerifierInterface.ts:13-43` at ts-stack@edf6e03 returns promises.
`create_args.rs` validates argument shape, and `signer.rs` constructs signatures;
neither evaluates spending scripts. The wallet field has no in-process reader:
the port's signer check runs in storage, where the reference's runs in the wallet.
`Wallet` receives an existing generic storage provider and has no verifier
configuration hook on that trait. Set `StorageSqlxOptions.script_verifier` when
constructing the store to use the host backend at the live internalize door,
the createAction caller-inputBEEF pre-check, and own transaction checks at
createAction signing and signAction. Both options default to `None`; unselected
inputs and absent verifiers keep the bsv-rs interpreter.

Configuration for wallet behavior:
- `include_all_source_transactions` - Include source transactions for all inputs in signable transactions
- `auto_known_txids` - TXIDs known to wallet's party beef don't need to be returned from storage
- `trust_self` - Input BEEF validation behavior ("known" = trust wallet's known TXIDs)
- `settings_manager` - Shared host trust settings, read on every discovery call; absent means Main defaults or Test defaults for Test and Regtest

- `received_take` - from which word a received payment is counted, and from which any action spends it: `ReceivedTake::Node` (both once a node holds it, the default), `NodeCounted` (counted then, spent by an action that names no rule once its proof is checked) or `CheckedProof` (both on its checked proof); the table is in `src/storage/sqlx/CLAUDE.md`, and a payment that arrived over a parent with no proof is spent at every value on its checked proof, or once a node holds it by an action labelled `underReceivedRule`, for every payment, or `underReceivedRule:<txid>`, for that one. No value takes a payment on a broadcaster's receipt of the bytes. The store keeps it and its value is the truth: `None`, the default, writes nothing (a store never given one reads `Node`), `Some` writes it for every wallet, monitor and process on the store (#1101, `tests/received_take_kept_tests.rs`). A remote store refuses all but `Node`, and with `None` is asked nothing
- `max_fee_rate`, `max_fee_extra`, `max_change_outputs`, `max_server_fee` - The limits on a store's draft (What the wallet checks before it signs)

### WalletSigner

```rust
pub struct WalletSigner {
    root_key: Option<PrivateKey>,
}
```

Handles transaction signing using key derivation from `ProtoWallet`. The wallet authorizes automatic signing only for storage-allocated inputs, using their derivation prefix/suffix and BRC-29 protocol (`"3241645161d8"` at SecurityLevel::Counterparty). Caller-named inputs use the caller's unlocking scripts, even when their stored outputs carry derivation metadata.

**Methods:**
- `new(root_key: Option<PrivateKey>)` - Create a new signer (uses "anyone" key if None)
- `sign_transaction(&self, unsigned_tx, inputs, proto_wallet) -> Result<Vec<u8>>` - Sign inputs without unlocking scripts using their derivation metadata, and insert supplied scripts; the wallet checks signing authority before calling it
- `sign_input(&self, tx_data, input_index, input, proto_wallet) -> Result<Vec<u8>>` - Sign a single input, returns unlocking script bytes
- `create_unlock_template(&self, prefix, suffix, script_type, satoshis) -> UnlockingScriptTemplate` - Create a template for deferred signing
- `apply_templates(&self, raw_tx, templates, proto_wallet) -> Result<Vec<u8>>` - Apply unlocking script templates to sign inputs

### UnlockingScriptTemplate & ScriptType

```rust
pub struct UnlockingScriptTemplate {
    pub derivation_prefix: String,
    pub derivation_suffix: String,
    pub script_type: ScriptType,
    pub satoshis: u64,
}

pub enum ScriptType {
    P2PKH,
    P2PK,
}
```

Templates for deferred signing where the wallet controls the keys. Captures BRC-29 key derivation parameters, script type, and satoshi value (required for BIP-143 sighash) for later unlocking script generation.

### SignerInput

```rust
pub struct SignerInput {
    pub vin: u32,
    pub source_txid: String,
    pub source_vout: u32,
    pub satoshis: u64,
    pub source_locking_script: Option<Vec<u8>>,
    pub unlocking_script: Option<Vec<u8>>,
    pub derivation_prefix: Option<String>,
    pub derivation_suffix: Option<String>,
    pub sender_identity_key: Option<String>,
}
```

Input metadata required for signing. Passed from storage results to the signer.

## Scaffolding Types (wallet.rs)

### PrivilegedKeyManager Trait

```rust
#[async_trait]
pub trait PrivilegedKeyManager: Send + Sync {
    async fn get_public_key(...) -> Result<GetPublicKeyResult>;
    async fn reveal_counterparty_key_linkage(...) -> Result<RevealCounterpartyKeyLinkageResult>;
    async fn reveal_specific_key_linkage(...) -> Result<RevealSpecificKeyLinkageResult>;
    async fn encrypt(...) -> Result<EncryptResult>;
    async fn decrypt(...) -> Result<DecryptResult>;
    async fn create_hmac(...) -> Result<CreateHmacResult>;
    async fn verify_hmac(...) -> Result<VerifyHmacResult>;
    async fn create_signature(...) -> Result<CreateSignatureResult>;
    async fn verify_signature(...) -> Result<VerifySignatureResult>;
}
```

The privileged keyring of BRC-100's `privileged` flag, the reference's nine
methods (ts-stack@edf6e03 `PrivilegedKeyManager.ts:343-385`), every one
required (the two reveals since #569). The wallet stores an optional `Arc<dyn PrivilegedKeyManager>` and provides `set_privileged_key_manager()` / `privileged_key_manager()` accessors.

#### Privileged key route (#186, #142, #569)

As ts-stack@edf6e03 `Wallet.ts:455-570`: `get_public_key`, `encrypt`,
`decrypt`, `create_hmac`, `verify_hmac`, `create_signature`,
`verify_signature` and the two reveals, `reveal_counterparty_key_linkage`
and `reveal_specific_key_linkage` (`:467-490`, #569), with
`privileged: Some(true)` go to the manager with the
caller's arguments intact (`privileged`, `privileged_reason`,
`seek_permission`; the reveals' arguments carry no `seek_permission`, in
the reference as in bsv-rs) and the caller's originator (`""` when absent); with
none configured each is `WalletRefusal { class: NotImplemented, message }`,
the message `Privileged operations require the Wallet to be configured with
a privileged key manager.` byte for byte (`:460-461`). `None` or
`Some(false)` is the everyday `ProtoWallet`, as before. The BRC-98/99
protocol check runs ahead of it with the request's flag
(`args.privileged == Some(true)`), as the reference passes
`requestArgs.privileged` to `ensureProtocolPermission`
(`WalletPermissionsManager.ts:5165-5350`): under a manager with
`differentiate_privileged_operations` on, a privileged key call needs a
privileged grant and an everyday grant does not admit it (before #568's
fix round it judged every request as unprivileged). All seven ask it:
`get_public_key` (PublicKey, when it names a protocol; IdentityKey under
`[1, 'identity key retrieval']` for the identity key, #719), `encrypt` and
`decrypt` (Encrypting), `create_hmac` and `verify_hmac` (Hmac),
`create_signature` and `verify_signature` (Signing; `verify_signature`
since #576, as the reference's `:5359-5384`).
The argument validators run ahead of the privileged route,
so an argument refusal (the `privilegedReason` text among them) keeps its
text and place with and without a manager, as the reference's order has
it: its substrates run `validateWalletArgs` ahead of `Wallet.ts`
(`WalletArgumentValidation.ts`, from `HTTPWalletJSON.ts:48`,
`WalletWireProcessor.ts:21`). The seven key calls are judged by bsv-rs's
public validators, one per reference site (`validate_get_public_key_args`
through `validate_verify_signature_args`, `validationHelpers.ts:1717-1804`,
bsv-rs #609 since 0.9.0-beta.7), where the toolbox ran the everyday
ProtoWallet's call only to keep its refusal. The no-manager refusal answers
only a valid privileged request; the reveals' validators are reached through the
ProtoWallet's `WalletInterface` adapter, which checks the `privileged` and
`privilegedReason` its inherent types omit. `key_route.rs` holds the route;
the wallet's nine calls and the certificate paths share it. The reveals ask
the BRC-98/99 check ahead of the route, as the reference's permissions
manager does (`WalletPermissionsManager.ts:5190-5221`, #589): the level-2
protocol `counterparty key linkage revelation <counterparty hex>` or
`specific key linkage revelation <protocol name> <key id, or all below
level 2>`, the verifier as counterparty, the request's `privileged` and
reason, `LinkageRevelation` (exempt with
`seek_permissions_for_key_linkage_revelation` off, `:1851`), through
`linkage_permission!` beside `key_permission!`.

`prove_certificate` with `privileged: true` derives the verifier's keyring
through the manager (`create_keyring_for_verifier` decrypts and encrypts
with the caller's `privileged` and `privileged_reason`, as
`MasterCertificate.ts:383-401` does). With no manager the prove has no
guard of its own, as `signer/methods/proveCertificate.ts:31-41` has none:
the helper runs, the route's refusal is thrown inside the field's decrypt
and its catch answers, so the host sees `WalletFault { family: Internal,
message: "Failed to decrypt certificate field!" }`, the reference's text
(`MasterCertificate.ts:564-623`); an empty `fieldsToReveal` answers an
empty keyring and a field the certificate lacks the subset text, both
ahead of any key (`:370-380`). Before #568's fix round the prove answered
the `NotImplemented` refusal there. The direct `acquire_certificate` takes its subject from
`get_public_key { identity_key: true }` with the caller's fields and proves
the keyring under the same route (`Wallet.ts:698-724`), so with no manager
it is the refusal before the proof, nothing stored. The issuance path reads
no privileged key, as the reference's does not (`Wallet.ts:769-824`).
The two linkage calls no longer stay with the everyday key: the gap #569
named closed with the trait's two reveal methods. Witnesses:
`privileged_keys_tests.rs`, `privileged_keys_permission_tests.rs` (the
grant separation among them),
`privileged_linkage_tests.rs`, `privileged_certificate_tests.rs`.

### LookupResolver (legacy stub)

Overlay certificate discovery via HTTP in wallet.rs. Has `new(hosts)` and `query(attributes)` methods. Returns empty results with a `tracing::debug!` log. Superseded by the `OverlayLookupResolver` trait in `lookup.rs`.

### WalletLogger

Structured operation logger with indented groups, timestamps, and log levels. Provides `group()`/`group_end()`, `log()`, `error()`, and `to_log_string()` methods.

## Overlay Service Discovery (lookup.rs)

The `lookup.rs` module provides trait-based overlay service lookups for `discover_by_identity_key` and `discover_by_attributes`. Exported via `mod.rs` as `HttpLookupResolver`, `OverlayCertificate`, and `OverlayLookupResolver`.

### OverlayCertificate

Wire format for certificates returned from overlay SLAP/SHIP services. Fields: `type_id`, `serial_number`, `subject`, `certifier`, `revocation_outpoint`, `fields`, `keyring`, `signature`, `decrypted_fields`. The overlay record is the leading eight; `decrypted_fields` is filled by the discovery door from the keyring's decryption, never from the wire (a record carrying `decryptedFields` is dropped by the parser) nor from a resolver (#495, #494). Provides:
- `to_identity_certificate()` - Convert to SDK's `IdentityCertificate` format
- `dedup_key()` - Returns `(type_id, serial_number)` tuple for deduplication

The beta.3 pin uses `IndexMap<String, String>` at these public sites (bsv-rs #385/#394). Insertion order follows the reference's `Object.keys` order for non-integer keys; integer-like keys retain the upstream ordering difference noted below.

| Public site | Reason for `IndexMap` |
|---|---|
| `OverlayCertificate.fields` | Copies directly into bsv-rs's `WalletCertificate.fields`, whose type is `IndexMap`, retaining certificate field order. |
| `OverlayCertificate.keyring` | Copies directly into bsv-rs's `IdentityCertificate.publicly_revealed_keyring`, whose type is `IndexMap`, retaining keyring order. |
| `OverlayCertificate.decrypted_fields` | Copies directly into bsv-rs's `IdentityCertificate.decrypted_fields`, whose type is `IndexMap`, retaining decrypted field order. |
| `OverlayLookupResolver::lookup_by_attributes` | Receives bsv-rs's `DiscoverByAttributesArgs.attributes`, whose type is `IndexMap`, retaining attribute order through lookup JSON serialization. |

### OverlayLookupResolver Trait

```rust
#[async_trait]
pub trait OverlayLookupResolver: Send + Sync {
    async fn lookup_by_identity_key(&self, identity_key: &str, certifiers: &[String]) -> Result<Vec<OutputListItem>>;
    async fn lookup_by_attributes(&self, attributes: &IndexMap<String, String>, certifiers: &[String]) -> Result<Vec<OutputListItem>>;
}
```

Since #502 (api-break) a resolver answers the overlay's outputs, each with
its BEEF and index (bsv-rs's `OutputListItem`, the items of an
`output-list` answer), never certificates: the door verifies each output's
chain evidence and reads its token (Discovery trust, below).

The wallet supplies the sorted trusted keys on both calls. Implementors add
the `certifiers` parameter; the CLI implements no resolver today (#347).
`HttpLookupResolver` includes the array in both query bodies. Discovery still
applies the wallet's trust settings to the returned certificates.

Read at the bsv-rs 0.9.0-beta.7 re-pin against bsv-rs's `IdentityClient`
filters (#737, #739, #744, #746, #752, #754): the toolbox ports the reference
wallet's discovery (ts-stack@edf6e03 `Wallet.ts:966-1080`), not the SDK's
identity client, and agrees with it: `discover_by_identity_key` asks
`ls_identity` `{identityKey, certifiers}` and keeps the asked subject's
certificates alone, case-blind (`filter_by_identity_key`, the reference's
`filterCertificatesByIdentityKey`, `identityUtils.ts:247-255`);
`discover_by_attributes` asks `{attributes, certifiers}` and keeps what
`filterCertificatesByAttributes` keeps; the wallet asks no type question.
The evidence graph (`lookup_evidence.rs`) reads raw entries alone, so a
txid-only parent before an unproven subject is dropped (`a parent not in its
BEEF`), as the reference's `assertUnconfirmedGraph` skips it: the residue
bsv-rs stated before #730 does not arise here. No row.

### HttpLookupResolver

Default implementation that queries overlay `/lookup` endpoints via HTTP POST. Features:
- `new(endpoint)` / `with_endpoints(endpoints)` - Single or multi-endpoint
- `for_network(preset)` / `mainnet()` / `testnet()` - Network preset constructors
- Endpoint failover: tries each endpoint in order, skips on error
- Answers the outputs of the overlay's `output-list` answer as it read them (`answer_outputs`); the door verifies and decodes them
- Default hosts: `https://lookup.babbage.systems` (mainnet), `https://staging-lookup.babbage.systems` (testnet)
- 10-second request timeout per endpoint
- No host reputation (read at the bsv-rs 0.9.0-beta.7 re-pin against bsv-rs
  #760, #762, #768): the resolver asks the SLAP hosts in order and returns
  the earliest answering host's parsed `LookupAnswer` (serde, `bsv_rs::overlay::types`,
  unchanged at beta.7), an empty output list and a freeform answer (no
  outputs) included; a transport fault, a non-2xx status, an `error` body or
  an unparseable answer moves to the next host. It records nothing per host
  and never backs one off; bsv-rs's `LookupResolver`, its process-global
  `HostReputationTracker` and its JSON facilitator parse are not on any
  toolbox path, so their beta.7 accounting (any output list a success, a
  freeform answer neutral, as ts-stack@edf6e03 `LookupResolver.ts:2395-2402`
  keeps it; `ts-sdk@9e3ede6` records a freeform answer a failure) reaches no
  toolbox call. Parity row (pre-existing, not moved by the pin): the
  reference queries every competent host and keeps each host's reputation;
  this resolver stops at the earliest answer.

### Helper Functions

- `answer_outputs(answer)` - The outputs of an `output-list` answer; any other answer has none
- `overlay_certificates(outputs, tracker, chain)` - The door's reading of a resolver's outputs: each output's chain evidence, its token, its certificate, the fence (`lookup_evidence.rs`, #502)
- `decode_identity_output(script)` - The reference's checks on the token: two fields in their bounds, five chunks with each push opcode its length asks and `OP_2DROP`, the record's bounds, the locking key and the field signature (#495)
- `dedup_certificates(certs)` - Deduplicate by `(type_id, serial_number)`, keeping first occurrence

## WalletInterface Methods

The `Wallet` implements all 28 methods from `WalletInterface`:

### Cryptographic Operations (the everyday ProtoWallet, or the privileged key manager for `privileged: true`)

| Method | Description |
|--------|-------------|
| `get_public_key` | Get identity or derived public key |
| `encrypt` / `decrypt` | AES-GCM encryption with derived keys |
| `create_hmac` / `verify_hmac` | HMAC-SHA256 operations |
| `create_signature` / `verify_signature` | ECDSA signatures |
| `reveal_counterparty_key_linkage` | Reveal key linkage to verifier for counterparty |
| `reveal_specific_key_linkage` | Reveal specific protocol/key_id linkage |

### Action Operations (coordinated with storage and services)

| Method | Description |
|--------|-------------|
| `create_action` | Create Bitcoin transaction with automatic or deferred signing/broadcast |
| `sign_action` | Sign previously created transaction from pending cache |
| `abort_action` | Cancel transaction in progress |
| `list_actions` | List transactions matching labels |
| `internalize_action` | Import external transaction into wallet (validates BRC-29 derivation params; checks the received BEEF itself, with the services' chain tracker, unless the storage's `checks_received_beef_in_process` is true) |

### Output Operations (delegated to storage)

| Method | Description |
|--------|-------------|
| `list_outputs` | List spendable outputs in a basket |
| `relinquish_output` | Remove output from basket tracking |

### Certificate Operations (delegated to storage)

| Method | Description |
|--------|-------------|
| `acquire_certificate` | Acquire identity certificate (direct or issuance protocol); direct acquisition validates and normalizes arguments, verifies the signature and proves the keyring by decrypting every field before storing the encrypted values (#291, #311, #374) |
| `list_certificates` | List certificates by certifier/type |
| `prove_certificate` | Prove certificate fields to verifier by creating a verifier-specific keyring |
| `relinquish_certificate` | Remove certificate from wallet |

### Discovery Operations

| Method | Description |
|--------|-------------|
| `discover_by_identity_key` | Merge stored and overlay certificates, bind the subject, apply current trust settings, then page |
| `discover_by_attributes` | Query the overlay with trusted keys, keep the certificates whose decrypted fields match the attributes, apply current trust settings, then page |

### Chain/Status Operations

| Method | Description |
|--------|-------------|
| `is_authenticated` | Always returns true (wallet has key) |
| `wait_for_authentication` | Always returns true |
| `get_height` | Current blockchain height from services |
| `get_header_for_height` | Block header at height from services |
| `get_network` | Network (mainnet/testnet) |
| `get_version` | Returns "bsv-wallet-toolbox-0.1.0" |

## Additional Wallet Methods (beyond WalletInterface)

| Method | Description |
|--------|-------------|
| `set_privileged_key_manager(manager)` | Set the privileged key manager for 2FA |
| `privileged_key_manager()` | Get reference to privileged key manager |
| `set_permissions_manager(manager)` | Set BRC-98/99 permissions manager |
| `permissions_manager()` | Get reference to permissions manager |
| `balance()` | Total spendable satoshis from default basket (paginated) |
| `balance_and_utxos()` | Total + individual `UtxoInfo` list from default basket |
| `sweep_to_address(address)` | Sweep all funds to a BSV address via `create_action` |
| `list_failed_actions()` | List txids with Failed status |
| `list_no_send_actions()` | List txids with NoSend status |
| `get_known_txids()` | List txids with Completed/Unproven/Sending status |
| `destroy()` | Destroy wallet storage (`storage.destroy_for(identity)`); refused where it holds another's wallet |
| `get_identity_key()` | Identity key as owned String |
| `get_storage_identity()` | Returns `(storage_identity_key, storage_name)` tuple |

### Permission Check Helpers (internal)

When `permissions_manager` is set, operations automatically check permissions:
- `check_protocol_permission(originator, privileged, protocol, counterparty, reason, usage_type, seek_permission)` - DPACP enforcement, `privileged`, the counterparty (`self` when absent) and the `privileged_reason` the request's, as the reference passes them (#581); `seek_permission` the request's in `get_public_key` alone, else `true`, as the reference passes it (#720). `get_public_key` with `identity_key: true` asks `[1, 'identity key retrieval']`, usage `IdentityKey`, counterparty `self` (#719)
- `check_basket_permission(originator, basket, usage_type)` - DBAP enforcement
- `check_spending_permission(originator, satoshis)` - DSAP enforcement
- `check_certificate_permission(originator, privileged, verifier, cert_type, fields, usage_type)` - DCAP enforcement

All check helpers return `Ok(())` if no permissions manager is set.

## Constants

| Constant | Value | Description |
|----------|-------|-------------|
| `WALLET_VERSION` | "bsv-wallet-toolbox-0.1.0" | Version string returned by `get_version` |
| `PENDING_TRANSACTION_TTL_SECS` | 86400 (24 hours) | TTL for pending transactions in cache |
| `CERTIFICATE_FIELD_ENCRYPTION_PROTOCOL` | "certificate field encryption" | Protocol for BRC-52/53 field encryption |

## What the wallet checks before it signs

`build_unsigned_transaction(result, key_deriver, request, options)` builds every draft, at the door's signer and at the deferred create, and is the one place a draft is checked. The wallet signs only what it can derive again from the request and its own keys; everything else is held to a limit it computes itself (`draft.rs`). A draft is read once, into `draft::View`: inputs by `vin` and outputs by `vout`, each numbered from 0 with none missing and none twice, the request's inputs first in its order, each outpoint once; the check, the unsigned bytes and the signer's inputs (`Built`) read that view and nothing else of the draft, and what follows the request's inputs is the wallet's to sign whatever `providedBy` says. The version and the lock time are the request's; under `randomizeOutputs: false` the outputs asked for are the view's first, in order, and otherwise each is in it once at any place. Every input's value and locking script are read from bytes that hash to its outpoint's txid (`draft::sources`: beside the input, in the draft's BEEF, in the caller's `inputBEEF`), for the fee and for the signature; the draft's `sourceSatoshis` and `sourceLockingScript` are not read, and a draft with no such bytes is refused by the outpoint. So a store answers `sourceTransaction` beside every input whose source its BEEF leaves out (`attach_sources`, `create_action/mod.rs`). A store that signs in steps (`create_action_at_door`'s default: `StorageClient`), and every store at a deferred create, is asked for the bytes whole (`storage/draft_sources.rs`): `returnTXIDOnly` and `knownTxids` are left off the request, and `LeftOut` (`wallet.rs`) applies the two options to the caller's answer, never to the post (#1025). `knownTxids` is left off every request, so this crate's own store, which signs in its one write, answers whole too and the wallet posts that (`without_known_txids`, #1033); `signAction`'s own `returnTXIDOnly` counts over the create's. Over a store that signs in steps each source not whole in the draft's BEEF is completed there from the bytes in hand, then by one `findProvenTxReqs`; what nobody answers leaves the post short of that source's ancestry. The change outputs are at most `max_change_outputs`; the fee is not negative and at most `ceil(size * max_fee_rate / 1000) + max_fee_extra`, the size by `storage::fees` with each unlocking length the draft's, never longer than the one the wallet knows. The caller's own complete transaction, nothing added, has no fee limit. `signAction` signs the cached bytes and asks the store for nothing, so nothing is checked again there. A refusal is `Error::DraftRefused { why, held }`; `held` is cleared by `Error::released`, called only where the store rolled back or its abort answered `aborted: true`. A deferred draft that cannot be built or handed back is aborted (`refuse_deferred`). An output the request did not ask for is change the wallet derives itself, or the storage's fee (`draft::take_added`: `providedBy` `storage`, `purpose` `storage-commission`, once in a draft, up to `max_server_fee`, none by default); any other is `DraftRefusal::AddedOutput` with its amount, its mark and the limit, and one asked for and absent is `MissingOutputs`. Witnesses: `draft_tests.rs`, `remote_draft_tests.rs`, `honest_draft_tests.rs` (no draft of this crate's own store is refused), `reference_server_tests.rs`, `own_server_tests.rs`, `whole_bundle_tests.rs` (every option, posts and answers against this crate's own store), `known_post_tests.rs` (under `knownTxids` and `returnTXIDOnly`, each store and door: the post whole, and its record ahead of it), `server_fee_tests.rs`, `tests/fee_read_tests.rs`.

## Transaction Signing Flow

### Immediate Signing (sign_and_process = true, default)

```
CreateActionArgs → storage.create_action_at_door(args, CreateActionDoor { offer, must_spend, sign_and_process })
    ├─ one write transaction: the create step's rows
    │     → the signer closure: build_unsigned_transaction(result, key_deriver, request, options)
    │                           → WalletSigner.sign_transaction()
    │     → processAction's writes → ONE commit
    → services.post_beef() (if not no_send/delayed)
    → storage.update_transaction_status_after_broadcast() (a failure is logged, never the call's error)
    → CreateActionResult { txid, tx unless returnTXIDOnly, ... }
```

For each storage-allocated input: derive the signing key from the BRC-29 protocol/counterparty, compute the BIP-143 sighash, sign and build the unlocking script. Caller-named inputs retain their supplied scripts.

**The signed transaction's word (#450).** The wallet's own transaction is judged at its signing, as the reference's signer judges it (`signer/methods/createAction.ts:120`, before `processAction` at :138; `signAction.ts:90`, after it at :76; ts-stack@edf6e03). Inside the door, after the signer and before processAction's writes, each input whose source bytes are at hand (the untrimmed input BEEF, before `knownTxids` trims the caller's copy, or the caller's as supplied; else the store) runs under the node's word (`beef_verification::verify_own`, the #422 seam); an input without source bytes is skipped (`verifyUnlockScripts.ts:316-321`). A failing input refuses the call with bsv-rs's `Error::SpendRefused`, `spend refused at offset N, input I of <txid>: <why>` (for example `The signature must use SIGHASH_FORKID.`), class `InvalidParameter`, before the post: nothing written, nothing posted. `signAction` meets the same refusal from `process_action_internal`, before its writer and the post (the reference's comes after its post; `docs/ARCHITECTURE.md` D18); the wallet does not abort the action for it, so the action stays unsigned, its inputs reserved and its pending transaction cached, and the caller may sign again. The word reads the header tip before it judges, the spend's era at tip+1; a tracker with no mining tip, or a tip read that faults, no longer holds the call (#464, the keeper's clause of 2026-10-29): bsv-rs's constants name no activation height still ahead, so the spend's word is the latest era, post-Chronicle, the coin's bits from its proof height, as the reference reads no tip (`verifyUnlockScripts.ts:331`), and the hold `Service error: ChainTracker verification failed: the header service supplied no mining tip` returns only if the constants carry an activation not yet reached (`create_judges_its_own_input_at_the_latest_era_without_a_tip`, `sign_action_judges_its_own_input_at_the_latest_era_without_a_tip`). The details and the word's limits are in `src/storage/sqlx/CLAUDE.md` (The wallet's own signed transaction).

**What ends an action (#980):** of all `process_action` can answer, `Error::TransactionRefused` alone (not one whole transaction, not the txid's, 64 bytes, not the stored action's outputs). A spend refused or not judged, a busy store, a fault, a lost answer and any error the wallet cannot name end nothing and release nothing: the store may have taken the action, or it is `unsigned` and signed again, or the abandoned-action task ends it. The rule holds in `sign_action` and in `create_action_at_door`'s default. A failure of the wallet's own signer, before the store is asked, aborts. Witnesses: `remote_refusal_tests.rs`, over `StorageClient` and a server with a real store.

**Error recovery:** a refusal inside the door (the create step, the signer, processAction's writes) rolls the one transaction back: nothing was written, so a busy is `WalletBusy` and any other refusal keeps its text (`Signing failed: ...`, `Process action failed: ...`). After the broadcast a store fault is logged with the marker `post_broadcast_status_write_failed` and the call answers its success with the txid; the monitor's send-waiting task heals the row (bsv-wallet-cli #44). `abort_action` on a broadcast transaction ends what is built on it in its own write (#944): a fault there is the call's error with nothing written, and the abort may be asked again. Coins held only by other calls in flight are `WalletBusy` (`Store busy: coins held by calls in flight`), never `Insufficient funds`. `create_action_offering(args, originator, offer, must_spend)` is the same call with the change coins limited to the host's offered output ids. `must_spend: &[i64]` (#353, bsv-wallet-cli #313; the CLI's `--from` wraps it) names output ids the action spends ahead of the pick: each counts toward the target and is signed as a picked coin (storage-provided change, the wallet's derivation; one path for the door's signer, `sign_action` and the door bench), the pick funds the remainder and the fee from the rest of the offer, change returns as always. Each must be wallet-managed change inside the offer, the user's and unspent, and a received coin whose transaction is not `completed` is one the store's `received_take` gives this action (R1 (d); the table in `src/storage/sqlx/CLAUDE.md`); below a node's word nothing reaches a received coin (`Error::PaymentHeld`); any other is refused by name (`Validation error: mustSpend[i]: output ...`: `is outside the offer`, `is named twice`, `is not this user's`, `is not wallet-managed change`, `is spent or reserved`, `is a received coin whose transaction is <status>, not completed; the action does not name underReceivedRule`, `stands on a received coin not yet proven, its own transaction <status>, not completed; the action does not name underReceivedRule`, `is not spendable: its transaction is <status>`), nothing written. Every `mustSpend[i]` text is the port's own: the reference names a transaction's inputs through `inputs` alone, and the offering call with its list is the port's composition. `&[]` is the offer alone; `inputs` and the served `create_action` do not move.

### Deferred Signing (sign_and_process = false or a named input lacks a script)

```
CreateActionArgs → storage.create_action() → build_unsigned_transaction()
    → Cache in pending_transactions → CreateActionResult { signable_transaction }

Later via sign_action:
SignActionArgs → Lookup from cache → Merge and require caller unlocking scripts
    → WalletSigner.sign_transaction() → storage.process_action()
    → services.post_beef() (the action and its queued named transactions, one post)
    → storage.update_transaction_status_after_post() (each txid)
    → SignActionResult { txid, tx, ... }
```

`sign_action`'s post hands the broadcasters' per-instance words, or the post's own fault when no broadcaster answered, to `update_transaction_status_after_post`, which writes the `processActionPost` note on `proven_tx_reqs.history` the door's post path and the one-call composition write, then moves the statuses as before (#330; the reference's `signAction.ts:76` runs `processAction`, whose post goes through `shareReqsWithWorld` at `processAction.ts:151` and transfers the notes at `attemptToPostReqsToNetwork.ts:90-111`, ts-stack@edf6e03).

The private cache retains which inputs storage allocated (`provided_by = "storage"`), separately from the public `PendingTransaction` data. A caller-named input is never authorized for wallet signing. Its non-empty script from `create_action` or `sign_action` is preserved. This port refuses a missing or empty named-input script before signing or processing, using the reference's `The inputs[N].unlockScript parameter must be valid.` text and mapping its `WERR_INVALID_PARAMETER` to `Error::ValidationError`; `ts-stack@edf6e03` completes and processes the action before `verifyUnlockScripts` reports a missing script's refusal, and refuses an empty script earlier, at its argument gate, as not a hexadecimal string (`validationHelpers.ts:522-530`), the same class. The WalletInterface boundary carries this as `WalletRefusal` of class `InvalidParameter`, with `Validation error: ...` as its message. The action stays unsigned and its inputs stay reserved, so the caller can supply the script on a later call. Reference: `ts-stack@edf6e03`'s `signer/methods/signAction.ts:65-90`, `buildSignableTransaction.ts:176-189`, `completeSignedTransaction.ts:15-32,50-79`, and `verifyUnlockScripts.ts:51-64`.

For #211, `sign_action` accepts spends only for caller inputs deferred with `unlockingScriptLength`, refusing storage-allocated or absent vins and replacements for scripts supplied at `create_action` with `Error::ValidationError` and the text `The args parameter must be spend does not correspond to prior input with valid unlockingScriptLength.`, without changing storage or the pending action, as in `ts-stack@edf6e03`'s `completeSignedTransaction.ts:19-24` and `WERR_errors.ts:105`.

For #216, the private pending-action cache also retains each caller's declared `unlockingScriptLength` from the create args and `sign_action` refuses a longer script before signing or writing with `Error::ValidationError`, while accepting equal or shorter scripts (`ts-stack@edf6e03` `completeSignedTransaction.ts:25-30`, whose rendered message has no trailing period).

### Broadcast Flow

When broadcasting (not no_send, not delayed):
1. Parse `input_beef` into BEEF structure
2. Merge signed transaction into BEEF (`merge_raw_tx`)
3. Downgrade BEEF V2 to V1 for ARC compatibility (if all txs have full data)
4. Broadcast via `services.post_beef()`
5. Check results: at least one provider must return "success"
6. Call `storage.update_transaction_status_after_post()` with the per-instance words, or the post's fault, to write the `processActionPost` note and update the status (#330; the same note the door's post writes)
7. Write what the post did into `sendWithResults` (`record_post`, #1015): each posted txid's entry is `unproven` after a take and `sending` after any other outcome, over whatever the store answered ahead of the post, and added where the store gave none. A post nobody took is no error of the call's: the send-waiting task sends it again. Witness `remote_send_results_tests.rs`, over a remote store's every answer

### Change Output Locking Scripts

`build_unsigned_transaction` accepts an optional `KeyDeriverApi` reference. For outputs with an empty `locking_script` but a `derivation_suffix`, it derives the P2PKH locking script using BRC-29 key derivation (protocol `"3241645161d8"`, key_id `"{prefix} {suffix}"`, counterparty Self).

## Sighash Computation

The signer implements BIP-143 style sighash (required for BSV) in `signer.rs`:

```rust
fn compute_sighash(
    tx_data: &[u8],
    input_index: u32,
    locking_script: &[u8],
    satoshis: u64,
) -> Result<[u8; 32]>
```

Computes:
1. `hashPrevouts` - Double SHA256 of all outpoints (txid + vout pairs)
2. `hashSequence` - Double SHA256 of all sequences
3. `hashOutputs` - Double SHA256 of all outputs (satoshis + script for each)
4. Preimage construction: version (4 bytes) + hashPrevouts + hashSequence + outpoint (36 bytes) + scriptCode + value (8 bytes) + sequence (4 bytes) + hashOutputs + locktime (4 bytes) + sighash type (4 bytes)
5. Final hash: Double SHA256 of preimage
6. SIGHASH_ALL | SIGHASH_FORKID (0x41)

## Script Types Supported

The signer recognizes and signs (implemented in `build_unlocking_script`):

| Script Type | Detection | Unlocking Script |
|-------------|-----------|------------------|
| P2PKH | 25 bytes: `76 a9 14 <20-byte hash> 88 ac` (OP_DUP OP_HASH160 PUSH20 \<hash\> OP_EQUALVERIFY OP_CHECKSIG) | `<sig+0x41> <pubkey>` |
| P2PK | >=35 bytes, starts with pubkey length (33 or 65), ends with `ac` (OP_CHECKSIG) | `<sig+0x41>` |

Note: Signature includes SIGHASH_ALL \| SIGHASH_FORKID (0x41) appended.

## Usage

### Creating a Wallet

```rust
use bsv_wallet_toolbox::{Wallet, StorageSqlx, Services};
use bsv_sdk::primitives::PrivateKey;

let storage = StorageSqlx::open("wallet.db").await?;
storage.migrate("my-wallet", &storage_identity_key).await?;
storage.make_available().await?;

let services = Services::mainnet();
let wallet = Wallet::new(Some(PrivateKey::random()), storage, services).await?;

// Use WalletInterface methods
let result = wallet.create_action(args, "app.example.com").await?;
```

### Testnet / Custom Options

```rust
// With custom options
let wallet = Wallet::with_options(root_key, storage, services, WalletOptions {
    include_all_source_transactions: false,
    auto_known_txids: true,
    trust_self: Some("known".to_string()),
}).await?;

// With specific chain
let wallet = Wallet::with_chain(root_key, storage, services, WalletOptions::default(), Chain::Test).await?;
```

## Accessor Methods

| Method | Returns |
|--------|---------|
| `identity_key()` | `&str` - Wallet's identity public key (hex) |
| `chain()` | `Chain` - Network (Main/Test) |
| `storage()` | `&S` - Reference to storage backend |
| `services()` | `&V` - Reference to services backend |
| `options()` | `&WalletOptions` - Configuration options |
| `auth()` | `AuthId` - Creates an AuthId for the current user (internal) |

## Wallet Constructors

| Constructor | Description |
|-------------|-------------|
| `new(root_key, storage, services)` | Default options, mainnet |
| `with_options(root_key, storage, services, options)` | Custom options, mainnet |
| `with_chain(root_key, storage, services, options, chain)` | Full control over all parameters |

Initialization flow: Creates `ProtoWallet` -> gets identity key -> creates `WalletSigner` -> verifies storage is available -> ensures user exists via `find_or_insert_user` -> stores `user_id` -> sets `privileged_key_manager` and `permissions_manager` to None.

## Originator Validation

All `WalletInterface` methods take `originator: Option<&str>` (bsv-rs #329,
from the `=0.9.0-beta.2` pin), as do `Wallet::process_action` and
`Wallet::create_action_offering`. `None` is the reference's `undefined` and is
accepted (`validationHelpers.ts:1003-1004`); `Some("")` is a supplied string
and is refused by the length rule at `:1006` (#284). The permission checks
receive an absent originator as `""`.

Supplied strings are checked after ECMAScript trimming and lowercasing, using
`ts-stack@edf6e03` `packages/sdk/src/wallet/validationHelpers.ts:1005-1036`:

- The normalized string has 1 to 250 UTF-8 bytes.
- An optional port has 1 to 5 ASCII digits and is at most 65535.
- The hostname has 1 to 250 bytes; each dot-separated label has 1 to 63 bytes
  and contains lowercase ASCII letters, digits or internal hyphens.
- Single-label hostnames are accepted. Validation leaves the caller's original
  string for downstream permission checks, as the reference wallet doors do.

An empty or whitespace-only string is refused with
`The originator parameter must be at least 1 length.` inside `Validation error:`.
Other length errors name `originator`, `originator hostname` or `originator part`.
Malformed hostnames and ports use
`The originator parameter must be a canonical DNS hostname with an optional port`.

The storage client's BRC-31 peer passes a fixed internal originator,
`Some("bsv-wallet-toolbox")`.

## List limit validation (#226)

`list_actions`, `list_outputs` and `list_certificates` check `limit` as
`validateInteger(args.limit, 'limit', 10, 1, 10000)` does
(`ts-stack@edf6e03` `validationHelpers.ts:306-324`, called at 1708, 1647
and 1199), after the originator and before the storage call
(`validate_list_limit`): `Some(0)` is refused with
`The limit parameter must be at least 1 length.` and a value past 10000
with `The limit parameter must be no more than 10000 length.`, each inside
`Validation error: `, class `InvalidParameter`. `None` passes and storage
reads it as 10. `list_outputs` checks after its basket permission, as the
reference's permissions manager asks before the wallet validates
(`WalletPermissionsManager.ts:5101-5105`). Before #226 the storage clamped a
larger limit to 10000 and ran `LIMIT 0` for 0, answering an empty page; the
storage now passes the limit through, as the reference's does
(`listActionsKnex.ts:102`, `listOutputsKnex.ts:254`, `listCertificates.ts:14`).
The door's check runs ahead of what the storage validates (#309's array
bounds, the labels and tags, the certifiers and types, the privilege),
so a request with both an out-of-range limit and an array past its bound
or an element the storage validates is answered the limit's text, where
the reference answers the array's or the element's (1637, 1691, 1192,
1195, 1198 run before 1647, 1708, 1199).

No offset is refused: `listOutputs`' offset line (1648) carries no minimum,
since BRC-100's reverse paging reads `-1` as the newest output
(`wallet/0100.md:911`), and the other two offsets are `u32` in bsv-rs.
Witnesses: `wallet::wallet::tests::list_limit_226`.

## Implementation Notes

### Discovery trust

`discovery_trust.rs` applies the TS transform (`identityUtils.ts:313-384`):
up to 256 input certificates, trusted certifiers only, each certifier counted
once per subject, certificates deduplicated by type, serial and certifier
within that subject, the subject's combined trust threshold, then a stable
sort by descending certifier trust. Descriptions are cut at a UTF-8 boundary
to 50 bytes, trimmed as ECMAScript, and use `Trusted certifier` below 5 bytes.
An absent icon uses the reference's fallback. Pagination follows the merge
and transform, with default limit 10; `totalCertificates` is the full count.

The local identity leg is the port's extension. With a host manager, changing
its threshold or certifiers applies on the next call. With no manager the
chain defaults still discover trusted certificates. Attributes use only the
overlay, so a proxy-isolated CLI fixture needs an overlay fixture to answer
that call; host trust settings alone enable its local identity leg.

Every overlay output's chain evidence is verified before its token is read
(#502; `IdentityEvidenceVerifier.parse`, `identityUtils.ts:600-635` at
ts-stack@edf6e03). The door reads the services' chain tracker
(`overlay_tracker`, as `Wallet.ts:894-911` reads `getChainTracker()`); with
none (the services' not-configured answer, `NO_HEADER_SERVICE`) it asks no
resolver and both paths answer no overlay certificate, as `queryOverlay`
answers `[]` (`:399-400`). Any other `get_chain_tracker` error is the
discover call's answer, class and text unchanged, as the reference's
uncaught `getChainTracker()` is; the identity path's local records are not
answered alongside it (#521). Every resolver answers outputs
with their BEEF; for each (`lookup_evidence.rs`): the BEEF's transaction,
the Atomic subject or else its last, is the one the output's `txid`
names when it has one (read in lower case; empty or another text drops
the output, ts-stack@a970d46 `TransactionEvidence.ts:123-125`) and holds
the output index; its
unconfirmed graph is inside the BEEF, its inputs and scripts inside
`defaultTransactionEvidenceLimits`; every BUMP root is one the tracker
holds; a transaction at its block's offset 0 is 100 blocks deep; bsv-rs's
stream verifier judges the structure, the proofs and each unproven input
under the network's `ChainParams` with the doors' 2^31 work budget per
input and the reference's 16 MiB of stack memory. Before it runs, a BEEF
that holds an unproven spend of a coin made below the network's Genesis is
a failure, wherever the spend stands and whatever else the BEEF holds, a
spend past a budget included (`spends_a_pre_genesis_coin`, #1076): the
coin's height is that of the last BUMP that carries its txid, and a
transaction of 64 bytes has none. A failure drops the
output; an answer past 512 outputs, 1 MiB of one BEEF or 16 MiB in all
answers none, and so does one with a spend that stopped at the memory or the
work budget, which was not judged (#972; `evidenceError`,
`TransactionEvidence.ts:35-40`): the refusal names the budget. Then the reference's decode
(#495; `identityUtils.ts:493-557`) of the token read from that
transaction's output (`decode_identity_output`): the PushDrop's two
fields, the record of 1 byte to 256 KiB and the field signature of 8 to 80,
exactly five chunks (the 33-byte key, `OP_CHECKSIG`, each field under the
push opcode its length asks, `OP_2DROP`), the record's eight properties and
bounds, the locking key equal to the one an `anyone` `ProtoWallet` derives
for the subject under `[1, 'identity']` key `1`, and the subject's field
signature over the record's bytes. Then the door, for every resolver's
entry (`OverlayCertificate::verified_and_decrypted`): bsv-rs's
`VerifiableCertificate::verify`, then `decrypt_fields` with the `anyone`
wallet, its keyring values canonical base64 of 1 to 2048 bytes, each field
opened under the certificate field protocol with the subject as
counterparty. A failure, or an empty decryption, drops the entry;
`decrypted_fields` is the decryption's. Then the fence: each root the
earlier pass held is asked again (the reference's second `verify`, `:612`),
and a second output at the same outpoint is dropped (`:700`). Before #495 the door matched the
`decrypted_fields` a resolver supplied, which no real overlay entry fills, so
attribute discovery against a real overlay found nothing (#494). No cache is kept (`docs/ARCHITECTURE.md` D30). Witnesses:
`lookup_evidence_tests.rs`, `lookup_pre_genesis_tests.rs`, `discovery_evidence_tests.rs`,
`discovery_decrypt_tests.rs`, `lookup_decode_tests.rs`.

The attribute path binds the overlay's answer to the query before the
transform, as `Wallet.ts:1078` does: `filter_certificates_by_attributes`
(`identityUtils.ts:283-293`) keeps a certificate only when its decrypted
fields satisfy the search. Its helpers are `discovery_search.rs`, each
ported at its reference line (`:140-280`): `any` is the overlay's
all-fields search (two UTF-16 units: in-order literals; longer: complete
tokens outside `\p{Dash}`, `\p{Pattern_Syntax}`, `\p{Quotation_Mark}`,
`\p{Terminal_Punctuation}` and `\p{White_Space}` with the ASCII apostrophe
kept, stop words dropped, `-term` and `"phrase"` parts), `userName` matches
exactly after normalization, other fields as in-order literals on one line
under legacy `RegExp` `/gi` case folding (per character `to_uppercase`,
kept when the uppercase is two units or maps non-ASCII to ASCII). The text
search runs `foldIdentityText` on both sides (`:218-223`): NFD
(`unicode-normalization`), every `\p{Mn}` removed (regex `unicode-gencat`),
lowercase. An empty query answers nothing.

### Pending Transaction Cache

The wallet maintains an in-memory cache of unsigned transactions:
- Keyed by `reference` string from `StorageCreateActionResult`
- Automatically cleaned up: expired transactions (>24 hours) removed on access
- Thread-safe via `Arc<RwLock<HashMap<...>>>`

### Thread Safety

`Wallet<S, V>` uses `Arc<S>` and `Arc<V>` for storage/services. `WalletInterface` impl requires `S: WalletStorageProvider + Send + Sync + 'static` and `V: WalletServices + Send + Sync + 'static`.

### ProtoWallet Delegation

The seven key methods and the two key-linkage reveals answer through `key_route(originator)` (`key_route.rs`, #569): the everyday `ProtoWallet` with the caller's arguments intact, or the privileged key manager for `privileged: true`.
- Key linkage methods parse hex public keys back to `PublicKey` for result structs

## Helper Functions (wallet.rs)

Internal helper functions in `wallet.rs`:

| Function | Purpose |
|----------|---------|
| `validate_originator(originator: Option<&str>)` | `None` passes; a supplied string follows the pinned reference's hostname-and-port rules |
| `validate_list_limit(limit: Option<u32>)` | The list doors' `limit` in 1..=10000, the reference's texts (#226) |
| `compute_txid(raw_tx: &[u8])` | Computes txid (double SHA256, reversed) from raw transaction |
| `build_unsigned_transaction(result, key_deriver, request, options)` | Checks the draft (`draft.rs`) and builds unsigned transaction bytes from storage result; optionally derives P2PKH locking scripts for change outputs via BRC-29 |
| `direct_acquire::validate_acquire_direct_args(args)` | The direct acquire's argument checks (`validationHelpers.ts:1405-1439`) and the normalized certificate, verifier and keyring (#311) |
| `direct_acquire::verify_acquire_direct(keys, certificate, keyring, args)` | Builds a `MasterCertificate`, verifies its signature and decrypts all fields through the key route before storage (`Wallet.ts:705-731`), the privileged key manager for `privileged: true` (#142); no caller protocol permission is needed; discards the plaintext (#374) |
| `create_keyring_for_verifier(keys, ..., privileged, privileged_reason)` | Creates verifier-specific keyring for selective field disclosure (BRC-52/53), under the key route (#142) |
| `address_to_p2pkh_script(address: &str)` | Decodes Base58Check BSV address to P2PKH locking script bytes (used by `sweep_to_address`) |

### Certificate Field Encryption (prove_certificate)

The `prove_certificate` method implements BRC-52/53 selective attribute disclosure:

Each field's Base64 text encodes ciphertext under an independent 32-byte
`SymmetricKey`. The master keyring holds the wallet-encrypted field key, under
protocol `[2, "certificate field encryption"]` and key ID `field_name`.
The verifier unwraps that key under `"{serial_number_base64} {field_name}"`,
Base64-decodes the field ciphertext, decrypts it with the recovered key, and
reads the plaintext as UTF-8. The keyring does not carry the field plaintext.

1. **Validate arguments** - After permission, check privilegedReason, the `certificate.fields` names (1478-1480), type, serial, certifier, subject, revocation outpoint, signature, the 100000-item array bound, requested name lengths, verifier, then the 100-name count and uniqueness before the lookup (`ts-stack@edf6e03 validationHelpers.ts:1477-1518`)
2. **Query certificate** - Finds unique certificate matching normalized args via `list_certificates`
3. **Validate keyring** - Ensures storage has master keyring for decryption
4. **Create verifier keyring** - Under the key route: the privileged key manager for `privileged: true`, else the everyday key; with `privileged: true` and no manager the decrypt catch's `Failed to decrypt certificate field!` (#142). For each field to reveal:
   - Decrypts master symmetric key using certifier as counterparty with key_id = field_name
   - Re-encrypts for verifier using key_id = "{serial_number} {field_name}"
5. **Return keyring** - Field names mapped to base64-encoded encrypted symmetric keys

**Encryption Protocol:**
- Security Level: Counterparty (level 2)
- Master Key ID: `"{field_name}"` (decryption from certifier)
- Verifiable Key ID: `"{serial_number_base64} {field_name}"` (encryption for verifier)

## Signer Helper Functions (signer.rs)

Internal helper functions in `signer.rs` (the varint, sha256d and hash160 are bsv-rs's: `bsv_rs::primitives::{from_var_int, to_var_int, sha256d, hash160}`):

| Function | Purpose |
|----------|---------|
| `compute_sighash(tx_data, input_index, locking_script, satoshis)` | Computes BIP-143 sighash for input |
| `parse_transaction(tx_data)` | Parses transaction into (version, inputs, outputs, locktime) |
| `build_unlocking_script(locking_script, signature, pubkey)` | Builds P2PKH/P2PK unlocking script |
| `insert_unlocking_script(tx_data, input_index, unlocking_script)` | Inserts unlocking script into transaction |

## Certificate Issuance Protocol (certificate_issuance.rs)

The `certificate_issuance` module implements the BRC-104 certificate issuance
protocol for acquiring identity certificates from certifier services. Its
field scheme follows `ts-stack@edf6e03`,
`MasterCertificate.ts:277-293,380-420`: draw a fresh `SymmetricKey` per field,
encrypt the plaintext with it, and wallet-encrypt the key to the certifier.
Both ciphertexts are Base64 text in the request and storage. Intake preserves
that text's bytes for the signed representation (BRC-52 `0052.md:97`, #197);
bsv-rs 0.9.0-beta.2's `set_field` takes the Base64 string as received (#261).
Decode a field's Base64 only when decrypting it.

For #283, `Wallet::acquire_certificate` selects the issuance helper and its
argument guards follow `ts-stack@edf6e03 validationHelpers.ts:1307-1349`:
privilege/reason (5-50 UTF-8 bytes), issuance protocol, direct-only serial,
signature, revocation outpoint, revealer and subject keyring, URL presence,
type, certifier, URL syntax, then fields. Empty direct-only strings pass;
even an empty subject keyring refuses. Rust's typed struct supplies the
record/boolean/string shape guarantees. The later privilege validators at
1342-1348 repeat the earlier check and cannot refuse an otherwise valid call.

The shared `validate_certificate_base64_arg` and `validate_public_key_arg`
retain #261/#271's type-before-certifier order, ECMAScript trimming and
canonical public-key text. Since the beta.6 re-pin `validate_public_key_arg`
and the internalize sender's check read the key through bsv-rs's public
`wallet::validate_public_key` (bsv-rs #579, the reference's `validatePublicKey`,
`validationHelpers.ts:185-191`), the port's copy retired; its words are kept
as the toolbox's `ValidationError`, so no verdict or text moves. The issued
certificate's keys (`certificate_key`) and the overlay record's keys
(`lookup_record.rs`) read bsv-rs's `auth::certificates::certificate_key_bytes`
(#610 since the beta.7 re-pin), `toBinary`'s rule (`Certificate.ts:240-254`:
untrimmed, either case), with `"subject"` or `"certifier"`; the toolbox's own
`internalize_args::compressed_key` retired. The issued certificate holds the
key (`PublicKey::from_bytes` on the bytes), so an x at or above p whose
reduction is a point (`02ff..fefffffc30`, x = p + 1) is refused there as
before; the overlay record holds none, so it keeps that text as `toBinary`
writes it and the entry is dropped at `verify()`, as the reference's is. The new guards share the argument error constructor
and UTF-8 length helper. URL validation requires exact whitespace, an absolute
HTTPS URL, no credentials/query/fragment and a public DNS hostname, in that
order, then removes trailing slashes. Fields permit at most 100000 entries,
reject unsafe record keys before checking names, and require 1-50 UTF-8 bytes
per name. Every argument guard runs before identity parsing, encryption or
HTTP. Both `Wallet.ts:607` (ordinary telemetry-disabled execution) and `:617`
call the same validator via `:770`.

Response guards follow `Wallet.ts:794-817`: certificate presence before nonce
presence, the server nonce helper, the serial HMAC, type, subject, certifier,
truthy revocation outpoint, field count, missing field, field value, signature,
then master-field decryption. Certificate and nonce presence errors end in `!`.
The parser retains the supplied strings; decoding for the SDK occurs only
after metadata checks, and the stored outpoint keeps its supplied text.
The signature step decodes as `Certificate.verify` does (`Certificate.ts:425-441`
over `toBinary`): type and serial through the strict decoder
(`:233,237`; `WalletByteEncoding.ts:39-52`), so a non-canonical type, admitted
by the argument gate, or a non-canonical serial, admitted by the lenient HMAC
decode at `Wallet.ts:808`, answers `Certificate verification failed`. The
outpoint follows `toBinary`'s grammar (`:260-270`): `txid` or `txid.vout`,
64 hex digits, a decimal index without leading zeros up to `0xffffffff`; a
txid-only text is vout 0 over its txid, and `unparsable` or `<txid>.07`
answers `Certificate verification failed`. The subject and certifier are
read as `toBinary` reads them (`:240-254`, `certificate_key`): `02` or `03`
and 64 hex digits, then a compressed point through `PublicKey::from_bytes`,
so a key text in one of the reference's lenient `fromString` forms that
bsv-rs's `PublicKey::from_hex` reads since 0.9.0-beta.5 (bsv-rs #498: the
odd-length string padded, a hybrid key) answers `Certificate verification
failed` as the reference's `verify` answers false; a `05` tag too (bsv-rs
#550). Only `reverify_stored_certificates` can meet such a text: at the door
the subject and certifier equal the request's validated keys ahead of it
(`a_lenient_key_text_does_not_verify_as_the_reference_refuses_it`). The
overlay record's subject and certifier are refused in those forms at the
record's own compressed-key check (`lookup_record.rs`), where the reference
drops the entry at `verify()`
(`a_lenient_subject_text_is_dropped_as_the_reference_drops_it`). Read
against bsv-rs #553/#585/#566 at the beta.6 re-pin (the identity client's
parsers of the same record): the eight properties, the field and keyring
bounds, `type`/`serialNumber`'s canonical base64, the outpoint grammar, the
field values as strings and the keys under `toBinary`'s rule agree. The
record's text is read as `toUTF8Strict` reads it, one leading byte-order mark
dropped (`primitives/utils.ts:224-228`), where before beta.6 the record
behind one was dropped
(`a_record_behind_a_byte_order_mark_is_read_as_the_reference_reads_it`). One
stated residue: a lone surrogate escape (`\ud800` unpaired), which
`JSON.parse` keeps (`identityUtils.ts:88`) and bsv-rs reads since #566, is
refused by `serde_json` here, so such a record is dropped where the reference
reads it. So does a signature bsv-rs's
`Certificate::verify` answers `Ok(false)` to (absent, non-DER, wrong signer;
bsv-rs #299, BRC-52's derived key from #251), as `Wallet.ts:816` (#188).
`Wallet::reverify_stored_certificates` re-reads every stored certificate
through the same check once, logs each failure and answers
`StoredCertificateReverification { checked, failed }`; it deletes nothing
(the owner's word on #188). An empty master keyring answers `A MasterCertificate
must have a valid masterKeyring!` before decryption and storage
(`MasterCertificate.ts:522-524`, outside the decrypt try).

The server nonce helper matches `verifyNonce.ts:26-57`, using the requested
certifier, `[2, 'server hmac']`, and the UTF-8-decoded random part as key ID, including TextDecoder's leading-BOM removal.
As at `Wallet.ts:806`, its false return is ignored; an error propagates before
the serial HMAC. This differs from the pinned SDK nonce helper (security
level 1, a base64 key ID), so that helper cannot be substituted.

For #300, the client nonce is `createNonce.ts:21-44` as `Wallet.ts:771` calls
it: 16 random bytes, their HMAC through the wallet's `create_hmac` with
`[2, 'server hmac']`, the certifier as counterparty and the bytes'
TextDecoder text as key ID (`nonce_key_id`, shared with the server nonce
check: `from_utf8_lossy`, one U+FFFD per maximal subpart, then one leading
BOM removed), base64 of the 48 bytes. A certifier receives a 64-character
`clientNonce` without padding (it was 44, padded, with no HMAC), which
`verifyNonce(clientNonce, wallet, subject)` accepts and which joins a server
nonce as one base64 string. Tests: `certificate_issuance_nonce_tests.rs`.
Serial decoding and length errors follow the earlier Base64/HMAC validators:
the serial, then `clientNonce + serverNonce` decoded as one string
(`Wallet.ts:808-809`, so a bad server nonce character is named at its index
in the joined text), then the keyID `serverNonce + clientNonce` past 800
UTF-8 bytes (`The keyID parameter must be no more than 800 length.`,
`validationHelpers.ts:227` via `:1772`), then the hmac length
(`validationHelpers.ts:1774`);
the ordinary verifier throws `HMAC is not valid` on a bad tag. A verifier's
false return uses exactly `Invalid serialNumber` at `:814`.

Response field errors are `Fields mismatch! Objects have different numbers
of keys.`, `Missing field: <field> in certificate.fields`, and
`Invalid field! Expected: <sent>, Received: <received>`. Signature errors use
`Certificate verification failed`; decryption errors use
`Failed to decrypt all master certificate fields.` (`MasterCertificate.ts:560`).
The existing error envelope is retained; the internal identity-key parse is
unchanged.

For #315 (the owner's ruling 19.2 (a)), the issuance request goes over
BRC-104 mutual auth, as `Wallet.ts:773-795` sends it through `AuthFetch`
(design: `docs/design/issuance-mutual-auth.md`). `certificate_issuance_auth.rs`
builds a bsv-rs `Peer` per call, as the reference builds an AuthFetch per
call, over the wallet's `ProtoWallet` (the same root key; `Peer` needs an
owned wallet, so `Wallet<S, V>` gains no bound, and the port's BRC-98/99
check does not run on the handshake signatures, as the reference's Wallet
makes none). At bsv-rs `=0.9.0-beta.2` `Peer::start` is the verifying path
(bsv-rs #353): the initial response's nonce and signature, then the general
answer's session, sender and signature. The transport is the shared guarded
one (`services/providers/http_client.rs`): bsv-rs's `SimplifiedFetchTransport`
in production, its redirect refused on both paths (bsv-rs #320); under test
and `bench-support` the #182 wrapper, which checks every send and hands the
SDK the policy's client through `with_client`. The base URL is the
endpoint's origin and the request path its path (`signCertificate` is not
appended: #332). The request is an `HttpRequest`: 32 random bytes, `POST`,
the path, `content-type: application/json` only, the JSON body; it is sent
with `to_peer` and no pinned identity, as a fresh AuthFetch has none. A
general-message listener takes the answer whose leading 32 bytes are the
request id. Then, in the reference's order: the signed sender must equal the
normalized certifier, else `Invalid certifier! Expected: <certifier>,
Received: <sender hex>` (`Wallet.ts:789-791`); then the body as JSON, with no
status gate (a signed `400` reaches `No certificate received from
certifier!`). A 30 s deadline answers `Timed out waiting for authenticated
response.` (`AuthFetch.ts:298-300`). A bsv-rs transport fault keeps its
class (`Error::SdkError`); any other refusal is `Error::NetworkError` with
`Failed to send request: <bsv-rs text>`, as the storage client's. Not
ported, each its own issue: the 402 payment (#328), the certifier's
certificate request (#333).

For #334 the production client is the reference's `createPublicHTTPSFetch(endpoint.origin)`
(`Wallet.ts:773`; `certificate_issuance_public.rs`): before any connection it
refuses a URL with credentials or a fragment, or not HTTPS, with `Restricted
requests require a credential-free HTTPS URL` (`PublicHTTPSFetch.ts:193-200`),
a non-public literal with `Restricted HTTPS request targets a non-public
address` (`:201-204`), and a hostname whose resolved answer is empty, past 64
addresses or holds a non-public one with `Restricted HTTPS request resolved to
a non-public address` (`:262-271`), a resolution past 30 s with `Restricted
HTTPS DNS resolution timed out` (`:171`), each a `NetworkError`. The ranges are
`isPublicNetworkAddress` (`:112-152`) over `std::net`, the textual
`::ffff:a.b.c.d` form under the IPv4 rule. The approved answer is pinned into a
reqwest client (`resolve_to_addrs`) with no proxy and `Policy::none()`, handed
to bsv-rs's transport through `with_client`. The resolver is a crate-private
seam. Under test and `bench-support` the #182 policy client stands in its
place, unchanged, so a host running a local certifier on purpose uses that
build. Witnesses: `certificate_issuance_public_tests.rs` (the reference's own
vectors, a stub resolver, a mockito redirect not followed).

What a certifier behind the reference middleware is expected to see, per
issuance (read from `index.ts`, not yet run against it): a
`POST /.well-known/auth` `initialRequest` from the wallet's identity key,
then `POST <path>` with the six `x-bsv-auth-*` headers (version, identity
key, nonce, your nonce, signature, request id), its handler called with
`req.auth.identityKey` the wallet's key. Before #315 it saw one request
carrying `x-bsv-auth-version` with no request id, which the middleware
answers `400 ERR_AUTH_MALFORMED` (`index.ts:1099-1102`). A certifier that
read the `x-bsv-identity-key` request header stops receiving it.

What the wallet's caller sees (through `WalletInterface`, each inside
`wallet error: `):

| situation | before #315 | after |
|---|---|---|
| a reference certifier | `Network error: Certifier returned HTTP 400 Bad Request: {...ERR_AUTH_MALFORMED...}` | the certificate, expected: shown against this crate's fixture, not yet run against the reference middleware (the interop lane, the design's section 5, steps 1 to 4) |
| a certifier signing with another key | (no handshake; its header compared) | `Validation error: Invalid certifier! Expected: <certifier>, Received: <its key>` |
| a plain server answering the handshake with malformed JSON | the header compared, `Received: null` or the body's | `Network error: Failed to send request: authentication error: Unexpected token 'o', "not auth" is not valid JSON` for `not auth`, the reference's syntax words (bsv-rs #410) |
| a server answering the handshake `404` | (no handshake) | `Network error: Failed to send request: authentication error: Received HTTP 404 Not Found from <url>/.well-known/auth without valid BSV authentication (response lacked required BSV auth headers) - body preview: <body>` (bsv-rs #410) |
| an unsigned answer to the signed request | n/a | `Network error: Failed to send request: authentication error: Received HTTP <status> from <url> without valid BSV authentication (missing headers: ...)` |
| a bad answer signature | n/a | `Network error: Failed to send request: wallet error: Signature is not valid`; unchanged for a canonical signature from another key (bsv-rs #407) |
| a redirect | refused by the policy client under test, followed by reqwest in production | `Network error: Failed to send request: authentication error: Network error while sending authenticated request to <url>: fetch failed` (bsv-rs #410) |
| malformed requested-certificates header | previously discarded | `Network error: Failed to send request: authentication error: Failed to parse x-bsv-auth-requested-certificates returned by <url>: not auth. Unexpected token 'o', "not auth" is not valid JSON` for `not auth` (bsv-rs #410) |
| a non-2xx signed answer | `Network error: Certifier returned HTTP <status>: <body>` | the body read: its envelope checks name it |
| no answer within 30 s | reqwest's timeout text | `Network error: Timed out waiting for authenticated response.` |

The bsv-rs #410 witnesses pin the complete new messages, including the
existing toolbox envelope, and show that redirects and a failed handshake
send no later request. The malformed-header witness uses the signed
issuance path and refuses before the envelope is read.

At beta.3 the transport also applies bsv-rs #416's bounds before delivery.
Every refusal below has the existing `authentication error: ` prefix, then
the issuance caller's `Network error: Failed to send request: ` envelope.
`tests/brc104_bounds.rs` replays 55 recorded reference cases with mockito.

| Input | Accepted limit or mapping | Refusal payload |
|---|---|---|
| Requested-certificates header | 262,144 UTF-8 bytes | `Failed to parse x-bsv-auth-requested-certificates returned by <url>: [oversized]. header exceeds its byte limit` |
| Signature header | Nonempty even-length hexadecimal, at most 2,048 characters; `MAA=` is refused | `Failed to parse x-bsv-auth-signature returned by <url>: [invalid]. signature must be bounded even-length hexadecimal` |
| Message type | Exact `certificateRequest` remains `CertificateRequest`, formerly `General` | No refusal at the transport layer; issuance certificate-response policy remains #333 |
| Handshake / application body | 1,048,576 / 16,777,216 bytes | `Authenticated response from <url> exceeds <maximum> bytes` |
| Optional request ID | Canonical padded base64 for exactly 32 bytes; absent stays absent | `Authenticated response request ID must be canonical base64` or `Authenticated response request ID must encode exactly 32 bytes` |
| Signed headers | 512 distinct headers; names at most 1,024 bytes, values 32,768 bytes, sum 262,144 UTF-8 bytes | `Authenticated response contains an oversized signed header` or `Authenticated response signed headers exceed their limit` |

`certificate_issuance_bounds_tests.rs` drives the vector's refused cases
through this door (#423): the fixture certifier's server answers them after
its handshake, or on the handshake path, and each refusal is the payload
above, byte for byte, inside `Network error: Failed to send request: authentication error: `
as `WalletError`. Each bound has a case past it: the 2,050-character
signature past the 2,048 cap (`response_bounds.rs:47`, beside `MAA=`'s
shape), and the 33-byte request id beside the 31-byte one, both answering
`must encode exactly 32 bytes` (`:65-76`). At the door the kept type is visible: an answer typed
`certificateRequest` with no requested-certificates header reaches the Peer
as a certificate request and is refused with
`requestedCertificates must be an object.`; the vector's `CertificateRequest`
spelling stays general and meets the Peer's nonce check. The signed-header
count bound is not reachable here: the door's HTTP/1 client fails at hyper's
100-header limit, as `TransportFault` `MAY_HAVE_BEEN_RECEIVED` with
`HTTP request failed: error sending request for url (<url>)`, before 512
signed headers arrive; `tests/brc104_bounds.rs` replays it over HTTP/2.
The cases are shared with the storage client from
`tests/common/brc104_door_cases.rs`.

The requested-certificates preimage remains the keeper's stated divergence:
bsv-rs verifies the received header text; the reference verifies the parsed
object's stringified form. Whitespace and redundant escapes can therefore
give opposite verdicts. This pin does not resolve that difference; bsv-rs
#426 is outside beta.3.

Tests: `certificate_issuance_auth_tests.rs` (the design's witnesses),
`certificate_issuance_auth.rs` (the deadline), the fixture certifier
`certificate_issuance_peer_fixture.rs` (the handshake and the signed answer
as `index.ts:931-968,1005-1031` send them, and a request whose session or
signature fails refused as `index.ts:1380-1395` refuses it: `401`, none of
the six headers, `{"status":"error","code":"ERR_AUTH_FAILED","description":"Authentication failed."}`,
the handler not called; its self-check in
`certificate_issuance_peer_fixture_tests.rs`). The fixture is this crate's
reading of the middleware; the recorded shapes and the live loopback run
against the middleware itself are the interop lane's (the design's
section 5, steps 1 to 4). The #269 header witnesses are
gone with the header they read.

`certificate_issuance_guard_tests.rs` checks the representable argument guards
and their precedence. `certificate_issuance_response_tests.rs` exercises the
response order, texts, nonce calls, raw storage and the verify-time decode through
loopback HTTP. A task-scoped test transport override routes an already
validated public URL to the local fixture; production has no override.

The bsv-rs #261 fixture is pinned byte for byte under
`conformance/upstream/261-certificate-field-value/`. The four tests in
`certificate_issuance_tests.rs` cover intake bytes and reference signature
verification, the stored certificate's `prove_certificate` path, local
issuance through preparation/validation/storage/proof, and fresh keys for
equal and empty plaintexts. They implement the reference's verifier and
decrypt procedures because the pinned SDK's helpers still use the older
signature and field schemes; #199 owns that dependency update.

Hosts must re-issue every certificate produced by the toolbox's own issuance
before #203: those fields and keyrings do not decrypt with the reference, Go
or bsv-rs's corrected scheme. Stored certificates from the reference now
prove and decrypt through the toolbox.
For #222, `prove_certificate` decrypts each requested field under its recovered
master key before wrapping it for the verifier, refusing a mismatched pair with
`bsv_rs::Error::WalletError("Failed to decrypt certificate field!")` as the
reference's plain `Error` does (`ts-stack@edf6e03`,
`MasterCertificate.ts:382-393,612-622`).
For #228 and #229, this recovery restores legacy keys to 32 bytes before wrapping them for the verifier and uses the same `WalletError` for every recovery failure, including non-UTF-8 plaintext (`ts-stack@edf6e03`, `MasterCertificate.ts:573-622`, `VerifiableCertificate.ts:54-60,203`); the plaintext size bound remains with #223.
For #233, the requested name must contain 1 to 50 UTF-8 bytes and differ from
`__proto__`, `constructor`, and `prototype`. The check inside recovery remains
(`ts-stack@edf6e03`, `MasterCertificate.ts:23-29,573-574,621-622`,
`SafeRecord.ts:2-3`). For #236, the gate is here too: before the subset loop,
`create_keyring_for_verifier` checks the requested names, then the keys of
`fields` and the master keyring, then every value in `fields` and the master
keyring, in that order (`MasterCertificate.ts:348-364`). The helper's invalid names
read `Certificate field name must be a safe UTF-8 string of 1–50 bytes`;
duplicate requests read `fieldsToReveal contains duplicate field: <name>`.
Requests and maps are limited to 100 entries (`:43-45,125-142`). Non-canonical
Base64 reads `<label> <name> must use canonical base64 encoding`, and empty
values read `<label> <name> is empty, oversized, or non-canonical`, with
`Certificate field` or `Master certificate keyring field` as the label
(`:63-73,351-364`). The subset check includes the empty-value condition and
uses `Fields to reveal must be a subset of the certificate fields. Missing the "<name>" field.`
(`:370-379`); empty values are refused by the earlier value check.
The gate's plain JavaScript `Error` maps to `WalletError`, as does the
requested-array limit's `TypeError`. Empty requests with empty maps return an empty
keyring. Failures reached inside recovery keep its one sentence; the value
size caps beyond canonical Base64 remain with #223.

For #240, the helper validates the stored serial number after the map values and before the
subset loop (`ts-stack@edf6e03`, `MasterCertificate.ts:365,63-78`). It must be
canonical Base64 encoding exactly 32 bytes. Invalid encoding reads
`Certificate serial number must use canonical base64 encoding`; empty or
oversized values read `Certificate serial number is empty, oversized, or non-canonical`;
shorter nonempty values read `Certificate serial number must encode exactly 32 bytes`.
Each is a `WalletError`, following the gate's mapping of the reference's `Error`.

An empty `fields_to_reveal` is passed unchanged to the helper: it returns an
empty verifier keyring even for a populated certificate, without recovering
any field. Requested names, both maps, and the serial still pass through the
gate. The reference preserves the empty array at
`validationHelpers.ts:1506-1508` and `signer/methods/proveCertificate.ts:31-43`;
`MasterCertificate.ts:348,370-415` runs no field iterations. The serial and
empty-request tests in `wallet.rs::prove_certificate_tests::preloop_gate`
cover both the helper and the storage-backed prove call.

For #249 and #260, `prove_certificate` checks type, serial, certifier,
subject, signature, each requested name's UTF-8 length, then verifier after
permission and before lookup. This is the ported checks' order in
`ts-stack@edf6e03 validationHelpers.ts:1483-1509`, called by
`Wallet.ts:852-858` before `signer/methods/proveCertificate.ts:28`. The
validator runs in both telemetry branches (`Wallet.ts:601-617`); default
telemetry is disabled (`sdk/src/telemetry/Telemetry.ts:601-609`). All Rust
argument checks run without a feature flag. Each key is trimmed with the ECMAScript
WhiteSpace and LineTerminator set and lowercased, as `validateHexString`
does at `validationHelpers.ts:524,533`. This accepts U+FEFF padding but
retains U+0085, which fails the hexadecimal string check. The normalized
value must be 66 hex characters encoding a compressed secp256k1 key; the
refusals are the reference's
`WERR_INVALID_PARAMETER` texts (`validationHelpers.ts:185-191,522-534`),
`The <name> parameter must be <rule>` with `<name>` one of
`certificate.certifier`, `certificate.subject`, or `verifier` and `<rule>` one of `even length, not N.`,
`hexadecimal string.`, `at least 66 length.`, `no more than 66 length.` or
`a valid compressed secp256k1 public key`, as `Error::ValidationError`, so the
WalletInterface reads `Validation error: ...`. An empty request refuses the
same way. The lookup binds the normalized certifier, as
`signer/methods/proveCertificate.ts:16` does. In SQLite, `certifier IN (?)`
on an uncollated TEXT column matches the stored certifier to that value byte
for byte; the remote storage server decides its own collation. The stored
certifier is not parsed, and `create_keyring_for_verifier` receives the keys
parsed from the normalized arguments, as the reference passes the stored
certifier unparsed to `decrypt` (`MasterCertificate.ts:383-392,592-597`). Tests:
`wallet.rs::prove_certificate_tests::preloop_gate::key_gate`.

For #260, type and serial use the reference's structural Base64 check and
32-byte bound (`validationHelpers.ts:439-497,1483-1489`), with rules
`valid base64 string`, `at least 32 bytes`, or `no more than 32 bytes`.
They are trimmed before lookup; the helper still checks the stored serial's
canonical encoding at `MasterCertificate.ts:365`. Subject uses the same
compressed-key check as certifier. Signature uses the hex rules above,
without the key length bounds, then requires canonical DER with in-range
nonzero scalars (`validationHelpers.ts:536-541,1502-1505`,
`Secp256k1Validation.ts:33-50`); high S remains accepted. Its DER refusal is
`The certificate.signature parameter must be a canonical DER-encoded ECDSA signature`.
Subject and signature are normalized before matching stored rows.
The argument name gate (`validationHelpers.ts:348-355,1506-1508`) uses
`The fieldsToReveal <name> parameter must be at least 1 length.` or
`The fieldsToReveal <name> parameter must be no more than 50 length.`.
All these argument refusals use `Validation error: ` at the wallet boundary;
invalid subject or signature previously fell through to the lookup, and
empty or overlong requested names previously reached the helper's safe-name
text. The helper's own name, map and serial gates remain in their existing
order. The permission check still receives the raw verifier, just as
`wallet-toolbox/src/WalletPermissionsManager.ts:5424-5434,1659-1686` does;
that manager normalizes only the originator before checking permission.
Tests: `key_gate::arg_gate` under the same `preloop_gate` module.

For #270, `certificate.revocationOutpoint` is checked after subject and before
signature (`validationHelpers.ts:1498-1501`, its validator at 1083-1116): an
untrimmed 64-hex txid, `.`, and a canonical ASCII-digit vout, else
`The certificate.revocationOutpoint parameter must be a 32-byte txid and canonical numeric output index joined with '.'`.
A vout past 2^53 - 1 reads `The certificate.revocationOutpoint vout parameter must be a safe integer`;
one past 4294967295 reads `... vout parameter must be no more than 4294967295 length.`
(`validateInteger` at 306-324). The txid is lowercased and the lookup
matches that normalized outpoint (`signer/methods/proveCertificate.ts:18`).
Ahead of `certificate.type`, `validatePrivilege(args, false)` runs
(`validationHelpers.ts:1477`, its body at 207-222): a present
`privileged_reason` must be 5 to 50 UTF-8 bytes (212-217, via 247-255 and
348-355), `The privilegedReason parameter must be at least 5 length.` or
`... must be no more than 50 length.`; then `privileged: Some(true)` with no
reason reads
`The privilegedReason parameter must be a value when 'privileged' is true`
(218-220). The check at 1511 repeats 1477 on the same value and never fires.
After every vargs check, more
than 100 requested names read
`The fieldsToReveal parameter must be at most 100 fields` and a repeated name
`The fieldsToReveal parameter must be unique field names` (1513-1518, the
bound at 70). These precede the helper's own entry-limit and duplicate texts,
which its direct tests still assert.

For #280, after signature and ahead of the requested names, more than 100000
requested names read
`The fieldsToReveal parameter must be an array of at most 100000 items`
(`validateArray` at 105-114, its default bound at 67, called at 1506); 100000
pass it and meet the count above. No earlier helper bounds the array.
The reference's other `validateArray` callers (createAction's inputs, outputs,
labels, output tags, knownTxids and noSendChange; listCertificates' certifiers and types;
listOutputs' tags; listActions' labels) validate outside `wallet.rs` in this
port and are not bounded here; createAction's are bounded at both doors by
`create_args` (#416). `sendWith` (137) carries its own bound,
`MAXIMUM_SEND_WITH_TRANSACTIONS` (1000), and is #309's. `sign_action` validates its own `sendWith` ahead of the session lookup (823: the bound at 137, the duplicates at 140, the 999 rule at 871-876), and the create validator refuses 1000 IDs when the new transaction joins the broadcast set (795-800); both are #324's, texts in `src/storage/sqlx/CLAUDE.md`. InternalizeAction's outputs, insertion tags and labels are bounded at both wallet and storage doors by `internalize_args` (#376).

For #291, a direct `acquire_certificate` passes `revocationOutpoint` through
the same outpoint validator before storing, as `validateAcquireDirectCertificateArgs`
does at `validationHelpers.ts:1435` (called by `Wallet.ts:697` through
`validateAuthAndArgs` in both telemetry branches, 601-617): the txid is
lowercased (533) and the stored row and the returned certificate carry that
value (`signer/methods/acquireDirectCertificate.ts:23,47`). A row acquired
with an uppercase txid now proves; before, it answered
`Certificate not found with the provided arguments` under any argument. A
malformed outpoint is refused with the #270 texts under the bare name:
`The revocationOutpoint parameter must be a 32-byte txid and canonical numeric output index joined with '.'`,
`The revocationOutpoint vout parameter must be a safe integer` or
`... must be no more than 4294967295 length.`, and nothing is stored.

For #311, the direct acquire runs the whole of
`validateAcquireDirectCertificateArgs` (`validationHelpers.ts:1401-1450`)
before any write, in `direct_acquire.rs` (`validate_acquire_direct_args`), in
this order: `validatePrivilege(args, false)` (1405, as `prove_certificate`'s);
the presence of `serialNumber`, `signature` and `revocationOutpoint` (absent
or empty), `keyringRevealer` and `keyringForSubject` (absent; an empty
keyring is present), each `The <name> parameter must be valid when
acquisitionProtocol is "direct"` (1409-1430); `type` and `serialNumber` as
base64 of 32 bytes (1432-1433, `valid base64 string`, `at least 32 bytes`,
`no more than 32 bytes`); `certifier` as a compressed key (1434, the key texts
above); `revocationOutpoint` (1435); `fields` (1436, the record and name
texts below); `signature` as hex then canonical DER (1437); then the keyring
(1439, `validateKeyringForSubject` at 1248-1259): `The keyringForSubject
parameter must be an object with at most 100000 properties` or `... an object
with safe string keys`, then per name `The keyringForSubject field name
parameter must be at least 1 length.` or `... no more than 50 length.` and
`The keyringForSubject field value parameter must be valid base64 string`
(structure only, no size bound). The revealer's key (1438) is a parsed
`PublicKey` in the typed arguments and cannot fail; 1440-1446 repeat 1405.
The row stores the normalized values (type and serial trimmed, certifier and
signature lowercased) and `verifier` is the normalized certifier for
`Certifier`, else the revealer's key (`acquireDirectCertificate.ts:19`).
A map's names retain insertion order at the beta.3 pin (bsv-rs #385/#394),
closing the recorded bad-name refusals in `docs/ARCHITECTURE.md` D12.
Integer-like keys retain `IndexMap` order; bsv-rs records that residual
difference from JavaScript's numeric-key order.

For #374, after validation and before storage, the direct arm builds bsv-rs's
`MasterCertificate` from those normalized values, requires `verify()` to
succeed, then calls `decrypt_fields` through the key route (the everyday
`ProtoWallet`, or the privileged key manager for `privileged: true`, #142),
with the certificate's certifier, `privileged`, `privilegedReason` and the
originator omitted. The proof uses the subject's identity key and the SDK's
certificate field encryption protocol without a caller protocol prompt or
permission refusal, including with a permissions manager attached.
This is the reference's `Wallet.ts:705-731` proof: every
field must open with this wallet's keys. The plaintext is discarded; the
stored encrypted fields, keyring entries and verifier retain their values.
No storage write lock is held during the proof. The constructor's field and
keyring checks and `verify`'s serialized field bound apply: a field value
over 1 MiB is refused before storage.

The wrapper returns a `ValidationError`, which crosses `WalletInterface` as
`bsv_rs::Error::WalletRefusal { class: InvalidParameter, message }` for the
reference's `WERR_INVALID_PARAMETER('args', ...)`, with the exact message prefix
`Validation error: The args parameter must be valid encrypted and signed certificate and keyring from revealer. `
(`Wallet.ts:716-728`, `sdk/WERR_errors.ts:100-105`). A false signature ends in
`WERR_UNKNOWN: Certificate verification failed`, as the reference's
`WalletError.fromUnknown(new Error(...))` does. Constructor and decrypt
failures likewise use `WERR_UNKNOWN: <message>` and preserve the message
without bsv-rs's `certificate validation failed: ` Display prefix.
An undecryptable keyring ends in
`WERR_UNKNOWN: Failed to decrypt all master certificate fields.`
A 1,048,577-byte `name` field ends in
`WERR_UNKNOWN: Certificate field name must use canonical base64 encoding`.
An empty keyring with a `name` field ends in
`WERR_UNKNOWN: Master keyring must contain a value for every field. Missing or empty key for field: "name".`
Conversion faults use `WERR_UNKNOWN` with their inner message; other SDK
faults use that name and their Display text. The tests build encrypted, signed
certificates with `MasterCertificate::issue_for_subject`, the SDK equivalent
of `issueCertificateForSubject`. Tests: `direct_acquire_tests.rs`.

`prove_certificate` checks the argument's `certificate.fields` after
`validatePrivilege` and ahead of `certificate.type`
(`validationHelpers.ts:1478-1480`, `validateCertificateFields` at 1232-1241):
more than 100000 keys reads
`The fields parameter must be an object with at most 100000 properties` and a
`__proto__`, `constructor` or `prototype` key
`The fields parameter must be an object with safe string keys`
(`validateRecord` at 81-103), then each name must be 1 to 50 UTF-8 bytes,
`The field name parameter must be at least 1 length.` or
`... must be no more than 50 length.` (348-355); names are checked in sorted
order since a map keeps no insertion order. The helper's own map check on
the stored row stays (`MasterCertificate.ts:349-350`, which the reference
runs on `storageCert.fields`, `signer/methods/proveCertificate.ts:35`).

### Protocol Flow

1. **PrepareIssuanceActionData**: Create the client nonce as `createNonce` (16 random bytes and their 32-byte HMAC, 64 base64 characters), encrypt fields under independent symmetric keys, wrap the keys from subject to certifier, build JSON request body
2. **BRC-104 request**: A handshake with the certifier, then the request as a signed general message through bsv-rs's `Peer` (#315), posted to `<certifierUrl>/signCertificate` as ts-stack@edf6e03 `Wallet.ts:772` resolves ``new URL('signCertificate', `${certifierUrl}/`)``: the URL's path kept, the segment appended (`sign_certificate_endpoint`, #332)
3. **Signed sender**: Require the answer's verified sender equal to the certifier before the body is read
4. **ParseCertificateResponse**: Require the certificate, then nonce, and retain the supplied certificate text
5. **VerifyCertificateIssuance**: Run the nonce helper, verify the serial HMAC, validate metadata and fields, verify the signature, then decrypt every master field
6. **StoreCertificate**: Save certificate to storage with encrypted fields and master keyring

### Key Types

```rust
// Request sent to certifier
pub struct ProtocolIssuanceRequest {
    pub cert_type: String,           // Certificate type (base64)
    pub client_nonce: String,        // createNonce's 48 bytes (64 base64 chars, no padding)
    pub fields: HashMap<String, String>,      // Encrypted field values
    pub master_keyring: HashMap<String, String>, // Master keyring
}

// Response from certifier
pub struct ProtocolIssuanceResponse {
    pub protocol: String,
    pub certificate: Option<CertificateResponse>,
    pub server_nonce: String,        // Server nonce (base64)
    pub timestamp: String,
    pub version: String,
}
```

### Constants

| Constant | Value | Description |
|----------|-------|-------------|
| `auth::RESPONSE_DEADLINE` | 30 s | The answer's deadline (`AuthFetch.ts:90`) |
| `CERTIFICATE_ISSUANCE_PROTOCOL` | "certificate issuance" | Protocol for HMAC verification |
| `NONCE_HMAC_SIZE` | 32 | Expected HMAC/serial number size |
| `NONCE_SIZE` | 16 | The client nonce's random part in bytes (`createNonce.ts:27`) |
| `MAX_KEY_ID_BYTES` | 800 | verifyHmac's keyID bound (`validationHelpers.ts:227`) |

### Main Entry Point

```rust
pub async fn acquire_certificate_issuance<W, S>(
    wallet: &W,
    peer_wallet: ProtoWallet,   // the wallet's own, the BRC-104 Peer's signer
    storage: &S,
    auth: &AuthId,
    args: AcquireCertificateArgs,
    identity_key: &str,
    originator: &str,
) -> Result<WalletCertificate>
where
    W: WalletInterface + Send + Sync,
    S: WalletStorageProvider + Send + Sync,
```

Called by `Wallet::acquire_certificate` when `acquisition_protocol` is `Issuance`.

### HMAC Verification

The serial number is verified via HMAC:
- **Data**: `clientNonce + serverNonce` decoded as one base64 string
- **Key ID**: `serverNonce + clientNonce` (concatenated base64 strings)
- **Protocol**: "certificate issuance" at SecurityLevel::Counterparty
- **Counterparty**: The certifier's public key

## Related Documentation

- [../CLAUDE.md](../CLAUDE.md) - Main crate documentation
- [../storage/CLAUDE.md](../storage/CLAUDE.md) - Storage layer details, `WalletStorageProvider` trait
- [../services/CLAUDE.md](../services/CLAUDE.md) - Services layer, `WalletServices` trait
