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
//! | its validation refused it | -26 | `<reject code>: <reason>` | does not hold it |
//!
//! It keeps no orphan that came by this road. Any other error of the call
//! (warming up, a full work queue) is no word about the transaction.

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
}

/// Is `text` the node's refusal of the transaction, as it writes one: its
/// missing inputs, or a reject code with its reason
/// (`16: mandatory-script-verify-flag-failed`)?
pub(super) fn refuses(text: &str) -> bool {
    let rejected = |(code, reason): (&str, &str)| {
        !code.is_empty() && code.bytes().all(|b| b.is_ascii_digit()) && !reason.trim().is_empty()
    };
    !has_it(text) && (text == "Missing inputs" || text.split_once(": ").is_some_and(rejected))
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
