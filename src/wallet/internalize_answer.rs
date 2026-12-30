//! The wallet's answer to an internalize the storage door holds (the
//! owner's ruling of 2026-11-17, DECISIONS 29.1, and the keeper's readings
//! 1 and 10 of section 30).
//!
//! The storage result's `send_with_results` and `not_delayed_results`
//! (the reference's `sendWithResults` and `notDelayedResults`) come back
//! filled when no broadcaster took the transaction. Whenever they do not read
//! as a take, the wallet raises the review-actions refusal
//! (`Error::ReviewActions`, bsv-rs's `WalletReviewActions`, wire code 5)
//! with the results and the txid, as the reference's
//! `throwIfUnsuccessfulInternalizeAction` does (ts-stack@11faa7d1
//! `Wallet.ts:1604-1612`). The message is the reference's sentence, then,
//! for a payment that is held, this crate's own ([`held_sentence`]: valid
//! and held, on which word, nothing asked of the payer), then
//! each instance's words as the door recorded them, bounded: each
//! instance's words to [`MAX_INSTANCE_WORDS_BYTES`], the message to
//! [`MAX_MESSAGE_BYTES`]. A host reads the class and the statuses, never
//! the message.
//!
//! What a storage result says is read in one place, the call a host on the
//! storage trait reads (`StorageInternalizeActionResult::answer`): the refusal
//! is raised for everything it does not read as a take. The reference asks
//! whether any send result is not `unproven`; the call also holds a result it
//! cannot read (a word it does not know, one for another transaction, a review
//! with no send result), and so does this refusal, which then says `sending`
//! and leaves out the sentence that the payment is valid and held: its store
//! did not say so. A payment its store answered `failed` is refused with the
//! store's results as given, whatever its review says.

use crate::storage::{
    ReceivedAnswer, ReceivedTake, ReceivedWord, ReviewActionResult, ReviewActionResultStatus,
    SendWithResult, Sends, StorageInternalizeActionResult,
};

/// The bound on one instance's words in the refusal's message, in bytes.
pub const MAX_INSTANCE_WORDS_BYTES: usize = 256;

/// The bound on the refusal's whole message, in bytes.
pub const MAX_MESSAGE_BYTES: usize = 1024;

/// `text` cut to at most `max` bytes on a character boundary.
fn cut(text: &str, max: usize) -> &str {
    if text.len() <= max {
        return text;
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// The bound on an instance's name in a note and in the message, in bytes.
pub(crate) const MAX_INSTANCE_NAME_BYTES: usize = 64;

/// Text an instance chose (or its name), cleaned and bounded: every
/// control character out (a newline, a carriage return, an escape), at most
/// `max` bytes, cut on a character boundary. The door writes its notes with
/// it and the wallet reads them with it again, so a storage server's words
/// are bounded and cleaned on arrival too.
pub(crate) fn clean_words(text: &str, max: usize) -> String {
    let cleaned: String = text.chars().filter(|c| !c.is_control()).collect();
    cut(&cleaned, max).to_string()
}

/// One instance's line of the message: its name cleaned, its words cleaned
/// and quoted, each `"` and `\` escaped, so no instance's words can read as
/// another instance's line; the words bounded to
/// [`MAX_INSTANCE_WORDS_BYTES`] before the quotes.
fn instance_line(instance: &str, word: &str) -> String {
    let mut quoted = String::new();
    for c in clean_words(word, MAX_INSTANCE_WORDS_BYTES).chars() {
        if c == '"' || c == '\\' {
            quoted.push('\\');
        }
        quoted.push(c);
    }
    format!(
        "{}: \"{quoted}\"",
        clean_words(instance, MAX_INSTANCE_NAME_BYTES)
    )
}

/// A hex txid as the SDK's 32 bytes (all zeros for a malformed one, as the
/// create door's send results read it).
fn txid_bytes(txid: &str) -> bsv_rs::Txid {
    bsv_rs::Txid::from_hex(txid).unwrap_or(bsv_rs::Txid::from_wire_bytes([0u8; 32]))
}

/// A storage send result as the SDK's: `unproven`, `sending`, else
/// `failed`, the txid's 32 bytes (zeros for a malformed one). The one
/// mapping `createAction`, `signAction` and `internalizeAction` answer with.
pub(crate) fn send_result(r: &SendWithResult) -> bsv_rs::wallet::SendWithResult {
    use bsv_rs::wallet::SendWithResultStatus as Send;
    bsv_rs::wallet::SendWithResult {
        txid: txid_bytes(&r.txid),
        status: match r.word() {
            Sends::Unproven => Send::Unproven,
            Sends::Sending => Send::Sending,
            Sends::Failed | Sends::Unknown => Send::Failed,
        },
    }
}

fn review_result(r: &ReviewActionResult) -> bsv_rs::wallet::ReviewActionResult {
    use bsv_rs::wallet::ReviewActionResultStatus as Review;
    bsv_rs::wallet::ReviewActionResult {
        txid: Some(txid_bytes(&r.txid)),
        status: match r.status {
            ReviewActionResultStatus::Success => Review::Success,
            ReviewActionResultStatus::DoubleSpend => Review::DoubleSpend,
            ReviewActionResultStatus::ServiceError => Review::ServiceError,
            ReviewActionResultStatus::InvalidTx => Review::InvalidTx,
        },
        competing_txs: r
            .competing_txs
            .as_ref()
            .map(|txids| txids.iter().map(|t| txid_bytes(t)).collect()),
        competing_beef: r.competing_beef.clone(),
    }
}

/// The door's notes on a request's history (`doorPost`, one per instance)
/// that name `user`, the user whose call this is, each instance's line
/// ([`instance_line`]). The storage result carries no words (a field there
/// would change the public result), so the words are read back from the
/// request: only this user's notes are read, never another user's
/// presentation's, and a call that made no post (no services, a
/// competitor's checked proof) finds none of its own and the message is
/// the reference's sentence alone. This user's earlier note for an
/// instance this call's post did not reach can still be read.
pub(crate) fn door_words_for(history: &str, user: i64) -> Vec<String> {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(history) else {
        return Vec::new();
    };
    value
        .get("notes")
        .and_then(|n| n.as_array())
        .map(|notes| {
            notes
                .iter()
                .filter(|n| n.get("what").and_then(|w| w.as_str()) == Some("doorPost"))
                .filter(|n| n.get("user").and_then(|u| u.as_i64()) == Some(user))
                .map(|n| {
                    let text = |k: &str| n.get(k).and_then(|v| v.as_str()).unwrap_or("");
                    instance_line(text("instance"), text("word"))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The refusal's message: `sentence` (the reference's, and a held
/// payment's own after it), then each instance's
/// line ([`instance_line`], already bounded), the whole bounded to
/// [`MAX_MESSAGE_BYTES`].
pub(crate) fn message(sentence: &str, lines: &[String]) -> String {
    let mut message = sentence.to_string();
    for (i, line) in lines.iter().enumerate() {
        message.push_str(if i == 0 { " " } else { "; " });
        message.push_str(line);
    }
    cut(&message, MAX_MESSAGE_BYTES).to_string()
}

/// What a held payment's answer says beside the reference's sentence: that it
/// is valid and held, on which word it stands (left out where the store does
/// not say), what takes it (`least`, the host's), and that nothing is left to
/// the payer. One the store withholds has [`withheld_sentence`] instead.
pub(crate) fn held_sentence(word: Option<ReceivedWord>, least: ReceivedTake) -> String {
    let on = word.map_or(String::new(), |word| format!(": {}", word.said()));
    let sending = match word {
        Some(ReceivedWord::Node | ReceivedWord::CheckedProof) => "",
        _ => "is still being sent and ",
    };
    let until = match least {
        ReceivedTake::Node | ReceivedTake::NodeCounted => "a node holds it",
        ReceivedTake::CheckedProof => "its proof is checked",
    };
    format!(
        "The payment is valid and held{on}. It {sending}will be counted once {until}; \
         the payer has nothing more to do."
    )
}

/// What the answer of a held payment says where the store withholds it: what
/// it waits for, and no node's word, which would not take it.
pub(crate) fn withheld_sentence(answer: &ReceivedAnswer) -> String {
    let double_spend = ReviewActionResultStatus::DoubleSpend;
    match answer {
        ReceivedAnswer::Held { status, .. } if *status == double_spend => {
            "The payment is valid and held: another transaction is counted in its place, which \
             spends a coin that it, or a payment it is built on, spends. It will be counted \
             once that one ends or its own proof is checked; the payer has nothing more to do."
        }
        _ => {
            "The payment is held: a transaction it is built on, or one that spends a coin of \
             it, stands in its way. It will be counted once that is decided or its own proof \
             is checked; the payer has nothing more to do."
        }
    }
    .to_string()
}

/// The review-actions refusal for a storage result that reads as `answer`,
/// `None` where that is a take (the call answers `accepted: true`); `told` is
/// [`held_sentence`] or [`withheld_sentence`] for a payment its store says is held. The results are the
/// store's as given; of a payment that is held the send result is one,
/// `sending`, whatever word its store wrote, and the review a service fault
/// where the store gave none.
pub(crate) fn refusal_of(
    result: &StorageInternalizeActionResult,
    answer: &ReceivedAnswer,
    told: Option<String>,
    words: &[String],
) -> Option<bsv_rs::wallet::ReviewActionsRefusal> {
    use bsv_rs::wallet::SendWithResultStatus as Send;
    let txid = txid_bytes(&result.txid);
    let reviews = result.not_delayed_results.iter().flatten();
    let mut reviews: Vec<_> = reviews.map(review_result).collect();
    let sends = match answer {
        ReceivedAnswer::Taken => return None,
        ReceivedAnswer::Held { status, .. } => {
            if reviews.is_empty() {
                reviews.push(review_result(&ReviewActionResult {
                    txid: result.txid.clone(),
                    status: *status,
                    competing_txs: None,
                    competing_beef: None,
                }));
            }
            vec![bsv_rs::wallet::SendWithResult {
                txid,
                status: Send::Sending,
            }]
        }
        ReceivedAnswer::Failed { .. } => {
            let sends = result.send_with_results.iter().flatten();
            sends.map(send_result).collect()
        }
    };
    let mut refusal =
        bsv_rs::wallet::ReviewActionsRefusal::with_members(reviews, sends, Some(txid), None, None);
    if let Some(told) = told {
        refusal.message = format!("{} {told}", refusal.message);
    }
    refusal.message = message(&refusal.message, words);
    Some(refusal)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_message_is_bounded() {
        let long = "x".repeat(4 * MAX_INSTANCE_WORDS_BYTES);
        let lines: Vec<String> = (0..8)
            .map(|i| instance_line(&format!("i{i}"), &long))
            .collect();
        let text = message("The sentence.", &lines);
        assert_eq!(text.len(), MAX_MESSAGE_BYTES);
        assert!(text.starts_with("The sentence. i0: \"xxx"));
        let one = instance_line("a", &"é".repeat(300));
        assert!(one.len() <= "a: \"\"".len() + MAX_INSTANCE_WORDS_BYTES);
    }

    #[test]
    fn an_instances_words_are_cleaned_and_quoted() {
        let line = instance_line("a\nb", "no\r\n\u{7}; b: \"success\" \\ [ok]");
        assert_eq!(line, "ab: \"no; b: \\\"success\\\" \\\\ [ok]\"");
        assert!(!line.chars().any(char::is_control));
        let lossy = String::from_utf8_lossy(&[0xff, 0xfe, 0x07, b'o', b'k']).to_string();
        assert_eq!(clean_words(&lossy, 256), "\u{fffd}\u{fffd}ok");
    }

    #[test]
    fn the_door_notes_are_read() {
        let history = r#"{"notes":[{"what":"immediateBroadcastHint","words":["a: old"]},{"what":"doorPost","user":7,"instance":"a","word":"rejected [no]"},{"what":"other"},{"what":"doorPost","user":8,"instance":"c","word":"theirs"},{"what":"doorPost","user":7,"instance":"b","word":"465 []"}]}"#;
        assert_eq!(
            door_words_for(history, 7),
            vec![
                "a: \"rejected [no]\"".to_string(),
                "b: \"465 []\"".to_string()
            ]
        );
        assert!(door_words_for("{}", 7).is_empty());
        assert!(door_words_for(history, 9).is_empty());
    }
}
