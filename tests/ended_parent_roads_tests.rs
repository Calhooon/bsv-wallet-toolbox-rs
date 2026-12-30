//! WHAT EVERY ROAD OF AN ACTION ANSWERS TODAY over a store in which C stands
//! on the ended P and the pass that records it (`ended_roots.rs`) did not, or
//! did and C has an output that is no change: what the caller is handed, what
//! the store then says, every service call, what the monitor's passes, an
//! abort and the next action do after (`common/ended_parent_roads.rs`).
//!
//! A row is `road: answer | the actions and the coins they hold | calls`. The
//! answers are kept as they are, not as they should be: a row that holds
//! SIGNED BYTES over C hands out a transaction no node takes while P is over.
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

/// No record, C's change offered as any other: every pick takes it, at each
/// size. `{review}` is what the status review answers, which ends nothing.
const NOT_RECORDED: &str = "
    noSend: SIGNED BYTES of T1, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - send pass: nothing due | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - send pass: nothing due | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - review: {review} | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - age-out: aged out | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T2 | T1 failed/invalid holds nothing; T2 nosend/nosend holds C.1 C.2 G.0 | no call
    noSend, sendWith: SIGNED BYTES of T1, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - sendWith: {ended} | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T2 | T1 failed/invalid holds nothing; T2 nosend/nosend holds C.1 C.2 G.0 | no call
    noSend, sendWith later: SIGNED BYTES of T1, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - sendWith: no bytes, sendWith sending | T1 sending/unsent holds C.1 C.2 G.0 | no call
    - send pass: sent [] | T1 sending/unsent holds C.1 C.2 G.0 | get_merkle_path 1
    - send pass: sent [] | T1 sending/unsent holds C.1 C.2 G.0 | no call
    - review: {review} | T1 sending/unsent holds C.1 C.2 G.0 | no call
    - age-out: aged out | T1 sending/unsent holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T2 | T1 failed/invalid holds nothing; T2 nosend/nosend holds C.1 C.2 G.0 | no call
    unsigned noSend: an unsigned template | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign: SIGNED BYTES, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T2 | T1 failed/invalid holds nothing; T2 nosend/nosend holds C.1 C.2 G.0 | no call
    unsigned: an unsigned template | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign: {ended} | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/none holds nothing | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T2 | T1 failed/none holds nothing; T2 nosend/nosend holds C.1 C.2 G.0 | no call
    default: {ended} | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    delayed: SIGNED BYTES of T1, a BEEF of C+FUND+G+P+T1, sendWith sending | T1 sending/unsent holds C.1 C.2 G.0 | no call
    - send pass: sent [] | T1 sending/unsent holds C.1 C.2 G.0 | get_merkle_path 1
    - send pass: sent [] | T1 sending/unsent holds C.1 C.2 G.0 | no call
    - review: {review} | T1 sending/unsent holds C.1 C.2 G.0 | no call
    - age-out: aged out | T1 sending/unsent holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T2 | T1 failed/invalid holds nothing; T2 nosend/nosend holds C.1 C.2 G.0 | no call
    must spend noSend: SIGNED BYTES of T1, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    - next: SIGNED BYTES of T2, a BEEF of C+FUND+G+P+T2 | T1 failed/invalid holds nothing; T2 nosend/nosend holds C.1 C.2 G.0 | no call
    must spend: {ended} | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
";

const NOT_RECORDED_KEPT: &str = "
    kept noSend: SIGNED BYTES of T1, a BEEF of C+FUND+P+T1 | T1 nosend/nosend holds C.1 | no call
    - sendWith: no bytes, sendWith sending | T1 sending/unsent holds C.1 | no call
    - send pass: sent [] | T1 sending/unsent holds C.1 | get_merkle_path 1
    - send pass: sent [] | T1 sending/unsent holds C.1 | no call
    - review: {review} | T1 sending/unsent holds C.1 | no call
    - age-out: aged out | T1 sending/unsent holds C.1 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    kept unsigned noSend: an unsigned template | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign: SIGNED BYTES, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    kept: {ended} | no action | no call
    - abort: nothing to abort | no action | no call
    kept unsigned: an unsigned template | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign: {ended} | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/none holds nothing | no call
    kept delayed: SIGNED BYTES of T1, a BEEF of C+FUND+P+T1, sendWith sending | T1 sending/unsent holds C.1 | no call
    - send pass: sent [] | T1 sending/unsent holds C.1 | get_merkle_path 1
    - send pass: sent [] | T1 sending/unsent holds C.1 | no call
    - review: {review} | T1 sending/unsent holds C.1 | no call
    - age-out: aged out | T1 sending/unsent holds C.1 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
";

/// No record, and P's own row does not say `failed`: nothing refuses the post.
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

/// C recorded, an action the good coin covers.
const RECORDED: &str = "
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
    must spend noSend: {withheld} | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    must spend: {withheld} | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
";

/// C recorded, an action that only C's change could cover.
const RECORDED_SHORT: &str = "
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
    must spend noSend: {withheld} | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
    must spend: {withheld} | no action | no call
    - abort: nothing to abort | no action | no call
    - next: SIGNED BYTES of T1, a BEEF of G+T1 | T1 nosend/nosend holds G.0 | no call
";

/// C recorded, its output that is no change named in `inputs`.
const RECORDED_KEPT: &str = "
    kept noSend: SIGNED BYTES of T1, a BEEF of C+FUND+P+T1 | T1 nosend/nosend holds C.1 | no call
    - sendWith: no bytes, sendWith sending | T1 sending/unsent holds C.1 | no call
    - send pass: sent [] | T1 sending/unsent holds C.1 | get_merkle_path 1
    - send pass: sent [] | T1 sending/unsent holds C.1 | no call
    - review: {review} | T1 failed/invalid holds nothing | is_utxo 1
    - age-out: aged out | T1 failed/invalid holds nothing | no call
    - abort: InvalidParameter: Invalid transaction status: cannot abort action: action with status 'failed' cannot be aborted | T1 failed/invalid holds nothing | no call
    kept unsigned noSend: an unsigned template | T1 unsigned/none holds C.1 G.0 | no call
    - sign: SIGNED BYTES, a BEEF of C+FUND+G+P+T1 | T1 nosend/nosend holds C.1 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    kept: {ended} | no action | no call
    - abort: nothing to abort | no action | no call
    kept unsigned: an unsigned template | T1 unsigned/none holds C.1 G.0 | no call
    - sign: {ended} | T1 unsigned/none holds C.1 G.0 | no call
    - abort: granted | T1 failed/none holds nothing | no call
    kept delayed: SIGNED BYTES of T1, a BEEF of C+FUND+P+T1, sendWith sending | T1 sending/unsent holds C.1 | no call
    - send pass: sent [] | T1 sending/unsent holds C.1 | get_merkle_path 1
    - send pass: sent [] | T1 sending/unsent holds C.1 | no call
    - review: {review} | T1 failed/invalid holds nothing | is_utxo 1
    - age-out: aged out | T1 failed/invalid holds nothing | no call
    - abort: InvalidParameter: Invalid transaction status: cannot abort action: action with status 'failed' cannot be aborted | T1 failed/invalid holds nothing | no call
";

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
        .replace("{withheld}", WITHHELD)
        .replace("{taken}", TAKEN);
    let expected: Vec<&str> = expected.trim().lines().map(str::trim).collect();
    for (at, row) in rows.iter().enumerate() {
        assert_eq!(row, expected.get(at).unwrap_or(&""), "row {at}");
    }
    assert_eq!(rows.len(), expected.len());
}

/// A scene with no record: the two sizes and the kept coin.
async fn not_recorded(sql: &str, review: &str) {
    for satoshis in [SMALL, LARGE] {
        picked(sql, satoshis, 0, review, NOT_RECORDED).await;
    }
    named(sql, review, NOT_RECORDED_KEPT).await;
}

/// `sql` with P's txid for `{P}` and C's for `{C}`.
fn of(sql: &str) -> String {
    let txid = |id| format!("(SELECT txid FROM transactions WHERE transaction_id = {id})");
    sql.replace("{P}", &txid(2)).replace("{C}", &txid(3))
}

#[tokio::test]
async fn records_that_cannot_be_written_leave_the_change_to_every_pick() {
    not_recorded(FAULT, PLANTED).await;
    picked(FAULT, ALL, 0, PLANTED, NOT_RECORDED).await;
}

#[tokio::test]
async fn a_row_that_does_not_read_leaves_the_change_to_every_pick() {
    not_recorded(UNREAD, NOT_READ).await;
}

/// The pass that left the payment is over: no later action of the process
/// records it, nor does the next process, nor the same one once the row reads
/// again. The opening after that does.
#[tokio::test]
async fn a_row_that_did_not_read_is_recorded_by_the_next_opening_that_reads_it() {
    const OVER_C: &str = "a BEEF of C+FUND+G+P+T";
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
        assert!(made.ends_with(&format!("{OVER_C}{action}")), "{made}");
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
    picked(sql, SMALL, 1, "reviewed", RECORDED).await;
    picked(sql, LARGE, 1, "reviewed", RECORDED_SHORT).await;
    named(sql, "reviewed", RECORDED_KEPT).await;
}

/// The records withhold C's change alone: its output that is no change is
/// spent by the action that names it.
#[tokio::test]
async fn what_is_recorded_withholds_the_change_and_not_an_output_named() {
    picked("", SMALL, 2, "reviewed", RECORDED).await;
    picked("", LARGE, 2, "reviewed", RECORDED_SHORT).await;
    named("", "reviewed", RECORDED_KEPT).await;
}

#[tokio::test]
async fn an_ended_payment_with_no_request_is_not_recorded() {
    not_recorded(
        &of("DELETE FROM proven_tx_reqs WHERE txid = {P}"),
        "reviewed",
    )
    .await;
}

#[tokio::test]
async fn an_ended_payment_whose_request_has_not_ended_is_not_recorded() {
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
async fn an_ended_payment_with_a_mined_word_is_not_recorded() {
    let sql = of("UPDATE broadcast_seen SET status = 'mined' \
                  WHERE provider = 'arc' AND txid = {P}");
    not_recorded(&sql, "reviewed").await;
}

#[tokio::test]
async fn an_ended_payment_under_one_with_a_mined_word_is_not_recorded() {
    let sql = of("UPDATE broadcast_seen SET status = 'mined' WHERE txid = {C}");
    not_recorded(&sql, "reviewed").await;
}

#[tokio::test]
async fn an_ended_payment_under_a_completed_one_is_not_recorded() {
    let sql = "UPDATE transactions SET status = 'completed' WHERE transaction_id = 3";
    not_recorded(sql, "reviewed").await;
}

#[tokio::test]
async fn a_spend_the_index_of_inputs_alone_shows_is_not_recorded() {
    let sql = "UPDATE outputs SET spent_by = NULL WHERE output_id IN (3, 4)";
    not_recorded(sql, "reviewed").await;
}

#[tokio::test]
async fn an_ended_payment_the_chain_was_seen_to_hold_is_not_recorded() {
    let sql = of("INSERT INTO broadcast_seen (txid, provider, status) \
                  VALUES ({P}, 'chain', 'seen')");
    not_recorded(&sql, "reviewed").await;
}

/// The fault goes: with nothing in the way the next action writes both records
/// and pays from the good coin. Behind an action that holds every coin it is
/// short of funds and writes none, until the review ends that action.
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
        let (file, run) = scene(FAULT).await;
        let made = run.create(args(SMALL, no_send, sign, delayed)).await;
        self::run(&file, "DROP TRIGGER planted").await;
        let next = run.create(plain(SMALL)).await.answer;
        let short = "InsufficientFunds: Insufficient funds: need 1005, have 0";
        assert_eq!(next, short);
        assert!(records(&run.store).await.is_empty());
        if !sign {
            let signed = run.sign(&made, Some(true), None, None).await;
            assert_eq!(signed, "SIGNED BYTES, a BEEF of C+FUND+G+P+T1");
        }
        assert_eq!(run.review().await, "reviewed");
        assert_eq!(run.stands().await, "T1 failed/invalid holds nothing");
        assert_eq!(records(&run.store).await.len(), 2);
        let next = run.create(args(SMALL, true, true, false)).await.answer;
        assert_eq!(next, "SIGNED BYTES of T2, a BEEF of G+T2");
        close(run.store).await;
    }
}

/// An action left unsigned over C is ended by the age-out, its coins freed.
#[tokio::test]
async fn an_action_left_unsigned_is_aged_out() {
    let (_file, run) = scene(FAULT).await;
    run.create(args(SMALL, false, false, false)).await;
    let held = "T1 unsigned/none holds C.1 C.2 G.0";
    assert_eq!(run.stands().await, held);
    assert_eq!(run.age_out().await, "aged out");
    assert_eq!(run.stands().await, "T1 failed/none holds nothing");
    close(run.store).await;
}
