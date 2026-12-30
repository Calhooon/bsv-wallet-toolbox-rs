//! WHAT EVERY ROAD OF AN ACTION ANSWERS over a store in which C stands on the
//! ended P, whether or not the pass that records it (`ended_roots.rs`) did:
//! what the caller is handed, what the store then says, every service call,
//! what the monitor's passes, an abort and the next action do after
//! (`common/ended_parent_roads.rs`).
//!
//! NOTHING IS SIGNED, HANDED OUT OR QUEUED OVER C while P reads `failed` with
//! no proof, whatever else the store or a service says of P or of C: an action
//! pays from the good coin G, or is short of funds. Where P's own row does not
//! read `failed` C's change is spent as any other, though its request ended.
//!
//! A row is `road: answer | the actions and the coins they hold | calls`.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/ended_parent.rs"]
mod ended_parent;
#[path = "common/ended_parent_roads.rs"]
mod roads;
#[path = "common/standing.rs"]
mod standing;

use ended_parent::*;
use roads::*;
use sqlx::Connection;

const ROADS: [&str; 9] = [
    "noSend",
    "noSend, sendWith",
    "noSend, sendWith later",
    "unsigned noSend",
    "unsigned",
    "default",
    "delayed",
    "must spend noSend",
    "must spend",
];

const KEPT_ROADS: [&str; 5] = [
    "kept noSend",
    "kept unsigned noSend",
    "kept",
    "kept unsigned",
    "kept delayed",
];

/// The records of P's second coin cannot be written.
const FAULT: &str = "CREATE TRIGGER planted BEFORE INSERT ON monitor_events \
     WHEN json_extract(NEW.details, '$.outputId') = 4 \
     BEGIN SELECT RAISE(ABORT, 'planted'); END;";

/// What the review answers under [`FAULT`].
const PLANTED: &str = "SQLx error: error returned from database: (code: 1811) planted";

/// A word of C's that is no text.
const UNREAD: &str = "UPDATE broadcast_seen SET status = X'01' \
     WHERE txid = (SELECT txid FROM transactions WHERE transaction_id = 3);";

/// What the review answers over [`UNREAD`].
const NOT_READ: &str = "Storage error: the row of txid C cannot be read: error occurred while \
     decoding column \"status\": mismatched types; Rust type \
     `alloc::string::String` (as SQL type `TEXT`) is not compatible with SQL \
     type `BLOB`";

/// The words of the refusal where a transaction carried has ended.
const ENDED: &str = "InvalidOperation: Failed ancestor: P is failed in this wallet; \
     nothing built on it is assembled or broadcast";

/// The words of the refusal of a coin whose change is withheld.
const WITHHELD: &str = "InvalidParameter: Validation error: mustSpend[0]: output C.2 is not \
     spendable: another action of the wallet spends an input its transaction \
     spends, or its transaction is built on one that ended";

/// The words of the refusal to abort what a broadcaster took.
const TAKEN: &str = "AbortAccepted InvalidParameter: Invalid transaction status: cannot \
     abort action: action with status 'unproven' records an acceptance and \
     cannot be aborted";

/// The named coin of C's refused, whether or not C is recorded: nothing is
/// made, so nothing is signed, queued or posted after it.
const NAMED_REFUSED: &str = "
    kept noSend: {ended} | no action | no call
    - sendWith: nothing to send | no action | no call
    - send pass: nothing due | no action | no call
    - send pass: nothing due | no action | no call
    - review: {review} | no action | no call
    - age-out: aged out | no action | no call
    - abort: nothing to abort | no action | no call
    kept unsigned noSend: {ended} | no action | no call
    - sign: nothing to sign | no action | no call
    - abort: nothing to abort | no action | no call
    kept: {ended} | no action | no call
    - abort: nothing to abort | no action | no call
    kept unsigned: {ended} | no action | no call
    - sign: nothing to sign | no action | no call
    - abort: nothing to abort | no action | no call
    kept delayed: {ended} | no action | no call
    - send pass: nothing due | no action | no call
    - send pass: nothing due | no action | no call
    - review: {review} | no action | no call
    - age-out: aged out | no action | no call
    - abort: nothing to abort | no action | no call
";

/// No record, and P's own row does not say `failed`: C's change is offered as
/// any other, and what is built on it is handed out and posted.
const NOT_FAILED: &str = "
    noSend: SIGNED BYTES of T1, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - send pass: nothing due | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - send pass: nothing due | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - review: {review} | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - age-out: aged out | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T2 | T1 failed/invalid holds nothing; T2 nosend/nosend holds C.1 C.2 G.0 | no call
    noSend, sendWith: SIGNED BYTES of T1, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - sendWith: no bytes, sendWith unproven | T1 unproven/unmined holds C.1 C.2 G.0 | post_beef 1
    - abort: {taken} | T1 unproven/unmined holds C.1 C.2 G.0 | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T1+T2 | T1 unproven/unmined holds C.1 C.2 G.0; T2 nosend/nosend holds T1.1 T1.2 | no call
    noSend, sendWith later: SIGNED BYTES of T1, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - sendWith: no bytes, sendWith sending | T1 sending/unsent holds C.1 C.2 G.0 | no call
    - send pass: sent [unproven] | T1 unproven/unmined holds C.1 C.2 G.0 | get_merkle_path 1, post_beef 1
    - send pass: nothing due | T1 unproven/unmined holds C.1 C.2 G.0 | no call
    - review: {review} | T1 unproven/unmined holds C.1 C.2 G.0 | no call
    - age-out: aged out | T1 unproven/unmined holds C.1 C.2 G.0 | no call
    - abort: {taken} | T1 unproven/unmined holds C.1 C.2 G.0 | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T1+T2 | T1 unproven/unmined holds C.1 C.2 G.0; T2 nosend/nosend holds T1.1 T1.2 | no call
    unsigned noSend: an unsigned template | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign: SIGNED BYTES, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T2 | T1 failed/invalid holds nothing; T2 nosend/nosend holds C.1 C.2 G.0 | no call
    unsigned: an unsigned template | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign: SIGNED BYTES, a BEEF of C+FUND+G+P+T1, sendWith unproven | T1 unproven/unmined holds C.1 C.2 G.0 | post_beef 1
    - abort: {taken} | T1 unproven/unmined holds C.1 C.2 G.0 | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T1+T2 | T1 unproven/unmined holds C.1 C.2 G.0; T2 nosend/nosend holds T1.1 T1.2 | no call
    default: SIGNED BYTES of T1, a BEEF of C+FUND+G+P+T1, sendWith unproven | T1 unproven/unmined holds C.1 C.2 G.0 | post_beef 1
    - abort: {taken} | T1 unproven/unmined holds C.1 C.2 G.0 | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T1+T2 | T1 unproven/unmined holds C.1 C.2 G.0; T2 nosend/nosend holds T1.1 T1.2 | no call
    delayed: SIGNED BYTES of T1, a BEEF of C+FUND+G+P+T1, sendWith sending | T1 sending/unsent holds C.1 C.2 G.0 | no call
    - send pass: sent [unproven] | T1 unproven/unmined holds C.1 C.2 G.0 | get_merkle_path 1, post_beef 1
    - send pass: nothing due | T1 unproven/unmined holds C.1 C.2 G.0 | no call
    - review: {review} | T1 unproven/unmined holds C.1 C.2 G.0 | no call
    - age-out: aged out | T1 unproven/unmined holds C.1 C.2 G.0 | no call
    - abort: {taken} | T1 unproven/unmined holds C.1 C.2 G.0 | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T1+T2 | T1 unproven/unmined holds C.1 C.2 G.0; T2 nosend/nosend holds T1.1 T1.2 | no call
    must spend noSend: SIGNED BYTES of T1, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T2 | T1 failed/invalid holds nothing; T2 nosend/nosend holds C.1 C.2 G.0 | no call
    must spend: SIGNED BYTES of T1, a BEEF of C+FUND+G+P+T1, sendWith unproven | T1 unproven/unmined holds C.1 C.2 G.0 | post_beef 1
    - abort: {taken} | T1 unproven/unmined holds C.1 C.2 G.0 | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T1+T2 | T1 unproven/unmined holds C.1 C.2 G.0; T2 nosend/nosend holds T1.1 T1.2 | no call
";

const NOT_FAILED_KEPT: &str = "
    kept noSend: SIGNED BYTES of T1, a BEEF of C+FUND+P+T1 | T1 nosend/nosend holds C.1 | no call
    - sendWith: no bytes, sendWith sending | T1 sending/unsent holds C.1 | no call
    - send pass: sent [unproven] | T1 unproven/unmined holds C.1 | get_merkle_path 1, post_beef 1
    - send pass: nothing due | T1 unproven/unmined holds C.1 | no call
    - review: {review} | T1 unproven/unmined holds C.1 | no call
    - age-out: aged out | T1 unproven/unmined holds C.1 | no call
    - abort: {taken} | T1 unproven/unmined holds C.1 | no call
    kept unsigned noSend: an unsigned template | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign: SIGNED BYTES, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    kept: SIGNED BYTES of T1, a BEEF of C+FUND+P+T1, sendWith unproven | T1 unproven/unmined holds C.1 | post_beef 1
    - abort: {taken} | T1 unproven/unmined holds C.1 | no call
    kept unsigned: an unsigned template | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign: SIGNED BYTES, a BEEF of C+FUND+G+P+T1, sendWith unproven | T1 unproven/unmined holds C.1 C.2 G.0 | post_beef 1
    - abort: {taken} | T1 unproven/unmined holds C.1 C.2 G.0 | no call
    kept delayed: SIGNED BYTES of T1, a BEEF of C+FUND+P+T1, sendWith sending | T1 sending/unsent holds C.1 | no call
    - send pass: sent [unproven] | T1 unproven/unmined holds C.1 | get_merkle_path 1, post_beef 1
    - send pass: nothing due | T1 unproven/unmined holds C.1 | no call
    - review: {review} | T1 unproven/unmined holds C.1 | no call
    - age-out: aged out | T1 unproven/unmined holds C.1 | no call
    - abort: {taken} | T1 unproven/unmined holds C.1 | no call
";

/// P `failed`, an action the good coin covers: it pays from that coin, whether
/// or not C is recorded. `{refused}` is the refusal of C's change where it must
/// be spent: by the record where there is one, else by what it stands on.
const FROM_G: &str = "
    noSend: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    - send pass: nothing due | T1 nosend/nosend holds G.0 | no call
    - send pass: nothing due | T1 nosend/nosend holds G.0 | no call
    - review: {review} | T1 nosend/nosend holds G.0 | no call
    - age-out: aged out | T1 nosend/nosend holds G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    - next: SIGNED BYTES of T2, a BEEF of G+T2 | T1 failed/invalid holds nothing; T2 nosend/nosend holds G.0 | no call
    noSend, sendWith: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    - sendWith: no bytes, sendWith unproven | T1 unproven/unmined holds G.0 | post_beef 1
    - abort: {taken} | T1 unproven/unmined holds G.0 | no call
    - next: SIGNED BYTES of T2, a BEEF of G+T1+T2 | T1 unproven/unmined holds G.0; T2 nosend/nosend holds T1.1 | no call
    noSend, sendWith later: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    - sendWith: no bytes, sendWith sending | T1 sending/unsent holds G.0 | no call
    - send pass: sent [unproven] | T1 unproven/unmined holds G.0 | post_beef 1
    - send pass: nothing due | T1 unproven/unmined holds G.0 | no call
    - review: {review} | T1 unproven/unmined holds G.0 | no call
    - age-out: aged out | T1 unproven/unmined holds G.0 | no call
    - abort: {taken} | T1 unproven/unmined holds G.0 | no call
    - next: SIGNED BYTES of T2, a BEEF of G+T1+T2 | T1 unproven/unmined holds G.0; T2 nosend/nosend holds T1.1 | no call
    unsigned noSend: an unsigned template | T1 unsigned/none holds G.0 | no call
    - sign: SIGNED BYTES, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    - next: SIGNED BYTES of T2, a BEEF of G+T2 | T1 failed/invalid holds nothing; T2 nosend/nosend holds G.0 | no call
    unsigned: an unsigned template | T1 unsigned/none holds G.0 | no call
    - sign: SIGNED BYTES, a BEEF of G+T1, sendWith unproven | T1 unproven/unmined holds G.0 | post_beef 1
    - abort: {taken} | T1 unproven/unmined holds G.0 | no call
    - next: SIGNED BYTES of T2, a BEEF of G+T1+T2 | T1 unproven/unmined holds G.0; T2 nosend/nosend holds T1.1 | no call
    default: SIGNED BYTES of T1, a BEEF of G+T1, sendWith unproven | T1 unproven/unmined holds G.0 | post_beef 1
    - abort: {taken} | T1 unproven/unmined holds G.0 | no call
    - next: SIGNED BYTES of T2, a BEEF of G+T1+T2 | T1 unproven/unmined holds G.0; T2 nosend/nosend holds T1.1 | no call
    delayed: SIGNED BYTES of T1, a BEEF of G+T1, sendWith sending | T1 sending/unsent holds G.0 | no call
    - send pass: sent [unproven] | T1 unproven/unmined holds G.0 | post_beef 1
    - send pass: nothing due | T1 unproven/unmined holds G.0 | no call
    - review: {review} | T1 unproven/unmined holds G.0 | no call
    - age-out: aged out | T1 unproven/unmined holds G.0 | no call
    - abort: {taken} | T1 unproven/unmined holds G.0 | no call
    - next: SIGNED BYTES of T2, a BEEF of G+T1+T2 | T1 unproven/unmined holds G.0; T2 nosend/nosend holds T1.1 | no call
    must spend noSend: {refused} | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    must spend: {refused} | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
";

/// The same, an action that only C's change could cover.
const SHORT: &str = "
    noSend: InsufficientFunds: Insufficient funds: need 5020, have 4000 | no action | no call
    - send pass: nothing due | no action | no call
    - send pass: nothing due | no action | no call
    - review: {review} | no action | no call
    - age-out: aged out | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    noSend, sendWith: InsufficientFunds: Insufficient funds: need 5020, have 4000 | no action | no call
    - sendWith: nothing to send | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    noSend, sendWith later: InsufficientFunds: Insufficient funds: need 5020, have 4000 | no action | no call
    - sendWith: nothing to send | no action | no call
    - send pass: nothing due | no action | no call
    - send pass: nothing due | no action | no call
    - review: {review} | no action | no call
    - age-out: aged out | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    unsigned noSend: InsufficientFunds: Insufficient funds: need 5020, have 4000 | no action | no call
    - sign: nothing to sign | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    unsigned: InsufficientFunds: Insufficient funds: need 5020, have 4000 | no action | no call
    - sign: nothing to sign | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    default: InsufficientFunds: Insufficient funds: need 5020, have 4000 | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    delayed: InsufficientFunds: Insufficient funds: need 5020, have 4000 | no action | no call
    - send pass: nothing due | no action | no call
    - send pass: nothing due | no action | no call
    - review: {review} | no action | no call
    - age-out: aged out | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    must spend noSend: {refused} | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    must spend: {refused} | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
";

/// What was made over C's change before P failed, or by an earlier version: the
/// pass ends what waits and frees its coins; what a caller holds with `noSend`
/// is its host's to abort, and is neither signed nor sent.
const LEFT_OVER_C: &str = "
    delayed: left | T1 sending/unsent holds C.1 C.2 G.0 | no call
    - review: {review} | T1 failed/invalid holds nothing | is_utxo 3
    - next: SIGNED BYTES of T2, a BEEF of G+T2 | T1 failed/invalid holds nothing; T2 nosend/nosend holds G.0 | no call
    unsigned: left | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign: {ended} | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign noSend: {ended} | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign delayed: {ended} | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - review: {review} | T1 failed/none holds nothing | is_utxo 3
    - next: SIGNED BYTES of T2, a BEEF of G+T2 | T1 failed/none holds nothing; T2 nosend/nosend holds G.0 | no call
    noSend: left | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - sendWith later: {ended} | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - review: {review} | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    - next: SIGNED BYTES of T2, a BEEF of G+T2 | T1 failed/invalid holds nothing; T2 nosend/nosend holds G.0 | no call
";

/// The same where C reads `completed` with no proof held: what is built on it
/// is neither signed nor sent, and no road ends it. It holds its coins until
/// C's proof is here, or until its host aborts it.
const LEFT_BELOW_A_COMPLETED: &str = "
    delayed: left | T1 sending/unsent holds C.1 C.2 G.0 | no call
    - review: {review} | T1 sending/unsent holds C.1 C.2 G.0 | no call
    - next: {short} | T1 sending/unsent holds C.1 C.2 G.0 | no call
    unsigned: left | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign: {ended} | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign noSend: {ended} | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign delayed: {ended} | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - review: {review} | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - next: {short} | T1 unsigned/none holds C.1 C.2 G.0 | no call
    noSend: left | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - sendWith later: {ended} | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - review: {review} | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    - next: SIGNED BYTES of T2, a BEEF of G+T2 | T1 failed/invalid holds nothing; T2 nosend/nosend holds G.0 | no call
";

/// The store with an action over C, made with these three words while P stood,
/// which holds C's change and G; then P reads `failed` and `sql` is run over
/// it. A signed one is met by the next opening, as an earlier version left it;
/// a template by the process that made it, which alone can sign it.
async fn left(sql: &str, no_send: bool, sign: bool, delayed: bool) -> (File, Run, Made) {
    let (file, run) =
        scene("UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2").await;
    let made = run.create(args(SMALL, no_send, sign, delayed)).await;
    let failed = "UPDATE transactions SET status = 'failed' WHERE transaction_id = 2;";
    self::run(&file, &format!("{failed}{sql}")).await;
    if !sign {
        return (file, run, made);
    }
    close(run.store).await;
    let run = Run::over(file.opened().await).await;
    (file, run, made)
}

/// Each action left over C, what its host and the pass do of it, and the next
/// action, are as `expected` has them.
async fn left_over_c(sql: &str, review: &str, expected: &str) {
    let mut rows = Vec::new();
    for (road, no_send, sign, delayed) in [
        ("delayed", false, true, true),
        ("unsigned", false, false, false),
        ("noSend", true, true, false),
    ] {
        let (_file, run, made) = left(sql, no_send, sign, delayed).await;
        rows.push(run.row(road, "left").await);
        if road == "unsigned" {
            for (words, no_send, delayed) in [
                ("- sign", None, None),
                ("- sign noSend", Some(true), None),
                ("- sign delayed", None, Some(true)),
            ] {
                let signed = run.sign(&made, no_send, delayed, None).await;
                rows.push(run.row(words, &signed).await);
            }
        }
        if road == "noSend" {
            let sent = run.send_with(&made, true).await;
            rows.push(run.row("- sendWith later", &sent).await);
        }
        let reviewed = run.review().await;
        rows.push(run.row("- review", &reviewed).await);
        if road == "noSend" {
            let ended = run.abort_last().await;
            rows.push(run.row("- abort", &ended).await);
        }
        let next = run.create(args(SMALL, true, true, false)).await.answer;
        rows.push(run.row("- next", &next).await);
        close(run.store).await;
    }
    let short = "InsufficientFunds: Insufficient funds: need 1005, have 0";
    same(&rows, review, &expected.replace("{short}", short));
}

/// The store with no record and `sql` run over it, opened again.
async fn scene(sql: &str) -> (File, Run) {
    let file = File::left_as(PROVEN).await;
    let store = file.opened().await;
    let delete = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
    sqlx::query(delete).execute(store.writer()).await.unwrap();
    close(store).await;
    run(&file, sql).await;
    let run = Run::over(file.opened().await).await;
    (file, run)
}

async fn run(file: &File, sql: &str) {
    let mut raw = file.raw().await;
    let sql = sqlx::AssertSqlSafe(sql.to_string());
    sqlx::raw_sql(sql).execute(&mut raw).await.unwrap();
    raw.close().await.unwrap();
}

/// Every road over `sql`'s store is as `expected` has it, and leaves `records`.
async fn picked(sql: &str, satoshis: u64, records: usize, review: &str, expected: &str) {
    let refused = if records == 0 { ENDED } else { WITHHELD };
    let expected = &expected.replace("{refused}", refused);
    let mut rows = Vec::new();
    for road in ROADS {
        let (_file, run) = scene(sql).await;
        assert_eq!(
            self::records(&run.store).await.len(),
            records,
            "at the opening"
        );
        rows.extend(run.road(road, satoshis).await);
        assert_eq!(self::records(&run.store).await.len(), records, "{road}");
        close(run.store).await;
    }
    same(&rows, review, expected);
}

/// The same of the roads that name C's kept coin.
async fn named(sql: &str, review: &str, expected: &str) {
    let mut rows = Vec::new();
    for road in KEPT_ROADS {
        let (_file, run) = scene(&format!("{KEEP}{sql}")).await;
        rows.extend(run.kept_road(road).await);
        close(run.store).await;
    }
    same(&rows, review, expected);
}

fn same(rows: &[String], review: &str, expected: &str) {
    let expected = expected
        .replace("{review}", review)
        .replace("{ended}", ENDED)
        .replace("{taken}", TAKEN);
    let expected: Vec<&str> = expected.trim().lines().map(str::trim).collect();
    for (at, row) in rows.iter().enumerate() {
        assert_eq!(row, expected.get(at).unwrap_or(&""), "row {at}");
    }
    assert_eq!(rows.len(), expected.len());
}

/// A scene with no record: the two sizes and the kept coin, as where there is
/// one, and what an earlier version left over C.
async fn not_recorded(sql: &str, review: &str) {
    paid_from_g(sql, review).await;
    left_over_c(sql, review, LEFT_OVER_C).await;
}

async fn paid_from_g(sql: &str, review: &str) {
    picked(sql, SMALL, 0, review, FROM_G).await;
    picked(sql, LARGE, 0, review, SHORT).await;
    named(sql, review, NAMED_REFUSED).await;
}

/// `sql` with P's txid for `{P}` and C's for `{C}`.
fn of(sql: &str) -> String {
    let txid = |id| format!("(SELECT txid FROM transactions WHERE transaction_id = {id})");
    sql.replace("{P}", &txid(2)).replace("{C}", &txid(3))
}

#[tokio::test]
async fn where_the_records_cannot_be_written_every_road_pays_from_the_good_coin() {
    not_recorded(FAULT, PLANTED).await;
    let short = SHORT.replace("need 5020", "need 20020");
    picked(FAULT, ALL, 0, PLANTED, &short).await;
}

#[tokio::test]
async fn where_a_row_does_not_read_every_road_pays_from_the_good_coin() {
    not_recorded(UNREAD, NOT_READ).await;
}

/// The pass that left the payment is over: no later action of the process
/// records it, nor does the next process, nor the same one once the row reads
/// again. The opening after that does.
#[tokio::test]
async fn a_row_that_did_not_read_is_recorded_by_the_next_opening_that_reads_it() {
    let (file, mut run) = scene(UNREAD).await;
    for (action, reads) in [(1, false), (2, false), (3, false), (4, true)] {
        if action == 3 {
            close(run.store).await;
            run = Run::over(file.opened().await).await;
        }
        if reads {
            let read = of("UPDATE broadcast_seen SET status = 'seen' WHERE txid = {C}");
            self::run(&file, &read).await;
        }
        let made = run.create(args(SMALL, true, true, false)).await.answer;
        let from_g = format!("SIGNED BYTES of T{action}, a BEEF of G+T{action}");
        assert_eq!(made, from_g);
        assert!(records(&run.store).await.is_empty());
        assert_eq!(run.abort_last().await, "granted");
    }
    close(run.store).await;
    let run = Run::over(file.opened().await).await;
    assert_eq!(records(&run.store).await.len(), 2);
    let made = run.create(args(SMALL, true, true, false)).await.answer;
    assert_eq!(made, "SIGNED BYTES of T5, a BEEF of G+T5");
    close(run.store).await;
}

/// Of P's two coins with no whole number each, one is recorded, by the row
/// that names C: it withholds C's change as two do.
#[tokio::test]
async fn a_coin_whose_index_is_no_whole_number_is_recorded_by_its_spender() {
    let sql = "UPDATE outputs SET vout = 'x' || vout WHERE output_id IN (3, 4);";
    picked(sql, SMALL, 1, "reviewed", FROM_G).await;
    picked(sql, LARGE, 1, "reviewed", SHORT).await;
    named(sql, "reviewed", NAMED_REFUSED).await;
}

/// The records withhold C's change; its output that is no change, which no
/// record withholds, is refused to the action that names it.
#[tokio::test]
async fn what_is_recorded_withholds_the_change_and_an_output_named_is_refused() {
    picked("", SMALL, 2, "reviewed", FROM_G).await;
    picked("", LARGE, 2, "reviewed", SHORT).await;
    named("", "reviewed", NAMED_REFUSED).await;
}

#[tokio::test]
async fn nothing_stands_on_an_ended_payment_with_no_request() {
    not_recorded(
        &of("DELETE FROM proven_tx_reqs WHERE txid = {P}"),
        "reviewed",
    )
    .await;
}

#[tokio::test]
async fn nothing_stands_on_an_ended_payment_whose_request_has_not_ended() {
    let sql = of("UPDATE proven_tx_reqs SET status = 'unmined' WHERE txid = {P}");
    not_recorded(&sql, "reviewed").await;
}

/// Only P's request says that it ended: what is built on C is posted.
#[tokio::test]
async fn where_the_request_alone_has_ended_what_is_built_on_it_is_posted() {
    for sql in [
        "UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2",
        "UPDATE transactions SET status = 'sending' WHERE transaction_id = 2; \
         UPDATE proven_tx_reqs SET status = 'doubleSpend' WHERE txid = {P}",
    ] {
        let sql = of(sql);
        for satoshis in [SMALL, LARGE] {
            picked(&sql, satoshis, 0, "reviewed", NOT_FAILED).await;
        }
        named(&sql, "reviewed", NOT_FAILED_KEPT).await;
    }
}

#[tokio::test]
async fn nothing_stands_on_an_ended_payment_with_a_mined_word() {
    let sql = of("UPDATE broadcast_seen SET status = 'mined' \
                  WHERE provider = 'arc' AND txid = {P}");
    not_recorded(&sql, "reviewed").await;
}

#[tokio::test]
async fn nothing_stands_on_an_ended_payment_under_one_with_a_mined_word() {
    let sql = of("UPDATE broadcast_seen SET status = 'mined' WHERE txid = {C}");
    not_recorded(&sql, "reviewed").await;
}

#[tokio::test]
async fn nothing_stands_on_an_ended_payment_under_a_completed_one() {
    let sql = "UPDATE transactions SET status = 'completed' WHERE transaction_id = 3";
    paid_from_g(sql, "reviewed").await;
    left_over_c(sql, "reviewed", LEFT_BELOW_A_COMPLETED).await;
}

#[tokio::test]
async fn nothing_stands_on_an_ended_payment_whose_spend_the_index_of_inputs_alone_shows() {
    let sql = "UPDATE outputs SET spent_by = NULL WHERE output_id IN (3, 4)";
    not_recorded(sql, "reviewed").await;
}

#[tokio::test]
async fn nothing_stands_on_an_ended_payment_the_chain_was_seen_to_hold() {
    let sql = of("INSERT INTO broadcast_seen (txid, provider, status) \
                  VALUES ({P}, 'chain', 'seen')");
    not_recorded(&sql, "reviewed").await;
}

/// The fault goes: the next action writes both records, whether or not one an
/// earlier version made holds every coin; that one the review ends.
#[tokio::test]
async fn once_the_records_can_be_written_the_next_action_writes_them_or_the_review() {
    let (file, run) = scene(FAULT).await;
    self::run(&file, "DROP TRIGGER planted").await;
    let next = run.create(plain(SMALL)).await.answer;
    let good = "SIGNED BYTES of T1, a BEEF of G+T1, sendWith unproven";
    assert_eq!(next, good);
    assert_eq!(records(&run.store).await.len(), 2);
    close(run.store).await;

    for (no_send, sign, delayed) in [
        (true, true, false),
        (false, true, true),
        (false, false, false),
    ] {
        let (file, run, _) = left(FAULT, no_send, sign, delayed).await;
        self::run(&file, "DROP TRIGGER planted").await;
        let next = run.create(plain(SMALL)).await.answer;
        let short = "InsufficientFunds: Insufficient funds: need 1005, have 0";
        assert_eq!(next, short);
        // Owed by the opening that met the fault, where there was one.
        let written = if sign { 2 } else { 0 };
        assert_eq!(records(&run.store).await.len(), written);
        assert_eq!(run.review().await, "reviewed");
        let request = if sign { "invalid" } else { "none" };
        let ended = format!("T1 failed/{request} holds nothing");
        assert_eq!(run.stands().await, ended);
        assert_eq!(records(&run.store).await.len(), 2);
        let next = run.create(args(SMALL, true, true, false)).await.answer;
        assert_eq!(next, "SIGNED BYTES of T2, a BEEF of G+T2");
        close(run.store).await;
    }
}

/// An action left unsigned over C is ended by the age-out, its coins freed.
#[tokio::test]
async fn an_action_left_unsigned_is_aged_out() {
    let (_file, run, _) = left(FAULT, false, false, false).await;
    let held = "T1 unsigned/none holds C.1 C.2 G.0";
    assert_eq!(run.stands().await, held);
    assert_eq!(run.age_out().await, "aged out");
    assert_eq!(run.stands().await, "T1 failed/none holds nothing");
    close(run.store).await;
}

/// A PROOF OUTRANKS THE WORD: C is mined, so what is built on it needs nothing
/// of P. The review leaves the action, its template is signed, and C's change
/// pays the next one.
#[tokio::test]
async fn what_is_built_on_a_proven_payment_needs_nothing_of_the_failed_one() {
    for (sign, delayed) in [(false, false), (true, true)] {
        let sql = of("DELETE FROM proven_tx_reqs WHERE txid = {P}");
        let (_file, run, made) = left(&sql, false, sign, delayed).await;
        let c = "SELECT txid FROM transactions WHERE transaction_id = 3";
        let c: String = sqlx::query_scalar(c)
            .fetch_one(run.store.pool())
            .await
            .unwrap();
        standing::mined_at(&run.store, &c, standing::HEIGHT + 3).await;
        run.review().await;
        let stands = run.stands().await;
        if sign {
            assert_eq!(stands, "T1 sending/unsent holds C.1 C.2 G.0");
            assert_eq!(run.send_pass().await, "sent [unproven]");
        } else {
            assert_eq!(stands, "T1 unsigned/none holds C.1 C.2 G.0");
            let signed = run.sign(&made, Some(true), None, None).await;
            assert_eq!(signed, "SIGNED BYTES, a BEEF of C+FUND+G+P+T1");
        }
        close(run.store).await;
    }
}
