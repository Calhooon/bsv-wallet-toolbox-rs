//! What a node's own word about a transaction it was handed says of whether
//! the node holds it (#1021), for the explorers that relay that word
//! (`WhatsOnChain`, Bitails).
//!
//! The node's `sendrawtransaction` (bitcoin-sv v1.2.3,
//! `src/rpc/rawtransaction.cpp`) ends in one of these, and it refuses only
//! after it looked and found the transaction in neither of its pools:
//!
//! | the node | code | text | it |
//! |---|---|---|---|
//! | it has it | -27 | `Transaction already in the mempool` | holds it |
//! | it has it, seen by its validation | -26 | `257: txn-already-known`, `257: txn-already-in-mempool` | holds it |
//! | its inputs are not there | -25 | `Missing inputs` | does not hold it |
//! | its validation refused it | -26 | `<reject code>: <reason>`, the code one of [`REFUSAL_CODES`] | does not hold it |
//!
//! It keeps no orphan that came by this road. Any other error of the call
//! (warming up, a full work queue) is no word about the transaction, and
//! neither is a text this module does not know: a refusal is read only from
//! a text that is one. The node can answer `-25` with no reason at all for a
//! transaction it took, and a cut or foreign body can look like a code with
//! a reason; neither says the node holds nothing.

/// The reject code with which the node says it has the transaction already
/// (already known, 257), whatever is left of the reason.
const HAS_IT_CODE: &str = "257";

/// The reject codes with which the node's validation refuses a transaction
/// and keeps nothing of it: invalid (16), non-standard (64), dust (65), a fee
/// too low (66), a conflict with a transaction in its pool (258). A code that
/// is none of these is no refusal this crate knows.
const REFUSAL_CODES: [&str; 5] = ["16", "64", "65", "66", "258"];

/// The texts with which the node says a transaction's inputs are not there.
const MISSING_INPUTS: [&str; 2] = ["Missing inputs", "missing-inputs"];

/// The reason of a conflict with a transaction in the node's pool, as a
/// service relays it with no code ahead of it: these texts, whole. A
/// sentence that only starts with the reason is no refusal.
const CONFLICTS: [&str; 2] = ["txn-mempool-conflict", "txn-mempool-conflict: double spend"];

/// The reject code at the head of `text`, where a reason follows it
/// (`16: mandatory-script-verify-flag-failed`).
fn reject_code(text: &str) -> Option<&str> {
    let (code, reason) = text.split_once(": ")?;
    let is_code = !code.is_empty() && code.bytes().all(|b| b.is_ascii_digit());
    (is_code && !reason.trim().is_empty()).then_some(code)
}

/// Does the node's `text` say that it has the transaction already?
pub(super) fn has_it(text: &str) -> bool {
    [
        "already in the mempool",
        "already-in-mempool",
        "already in block chain",
        "already-known",
    ]
    .iter()
    .any(|known| text.contains(known))
        || reject_code(text) == Some(HAS_IT_CODE)
}

/// Is `text` the node's refusal of the transaction, as it writes one: its
/// missing inputs, a conflict, or one of [`REFUSAL_CODES`] with its reason
/// (`16: mandatory-script-verify-flag-failed`)? Any other text is not.
pub(super) fn refuses(text: &str) -> bool {
    let text = text.trim();
    !has_it(text)
        && (MISSING_INPUTS.contains(&text)
            || CONFLICTS.contains(&text)
            || reject_code(text).is_some_and(|code| REFUSAL_CODES.contains(&code)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_nodes_words() {
        for (text, has, no) in [
            ("Transaction already in the mempool", true, false),
            ("257: txn-already-known", true, false),
            ("257: txn-already-in-mempool", true, false),
            ("Transaction already in block chain", true, false),
            ("Missing inputs", false, true),
            ("258: txn-mempool-conflict", false, true),
            ("16: mandatory-script-verify-flag-failed", false, true),
            ("missing-inputs", false, true),
            ("txn-mempool-conflict: double spend", false, true),
            ("txn-mempool-conflict", false, true),
            // A sentence that starts with the conflict's reason is not one.
            ("txn-mempool-conflict check timed out", false, false),
            (
                "txn-mempool-conflict: double spend check failed",
                false,
                false,
            ),
            ("64: scriptpubkey", false, true),
            ("66: mempool min fee not met", false, true),
            // The code says the node has it, whatever is left of the reason.
            ("257: txn-alre", true, false),
            // A code that is neither: nothing is said.
            ("18: txn-double-spend-detected", false, false),
            // A code this crate does not know as a refusal, a fault's text,
            // no text: not a refusal.
            ("502: Bad Gateway", false, false),
            ("429: Too Many Requests", false, false),
            ("256: absurdly-high-fee", false, false),
            ("request timed out", false, false),
            ("Bad Gateway", false, false),
            ("Missing inp", false, false),
            ("257: ", false, false),
            // Not a word about the transaction.
            ("Work queue depth exceeded", false, false),
            ("Loading block index...", false, false),
            ("error: 16", false, false),
            (": no code", false, false),
            ("16: ", false, false),
            ("", false, false),
        ] {
            assert_eq!((has_it(text), refuses(text)), (has, no), "{text:?}");
        }
    }
}
