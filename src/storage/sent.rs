//! What a person may be shown of a word a service said of a payment they
//! sent (#1094). This is the one place that decides it: the kind of the word,
//! and whether the service's own text may be shown as a reason beside it.
//!
//! The input is what the services typed (`services::post_answer`). Read the
//! word first, then the code: a broadcaster can leave an old refusal's code
//! beside a newer accepting word. Wherever a refusal cannot be told from a
//! fault or a timeout the kind is [`HeardKind::Unclear`], which carries no
//! text. Nothing here reads or writes a store, and no rule reads a kind.

use std::borrow::Cow;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::services::post_answer::{ByIdAnswer, PostAnswer, PostInstanceKind, Said, StatusWord};
use crate::services::providers::arc::status_codes::is_transient_beef_validation_timeout;
use crate::services::providers::node_word;
use crate::services::traits::{PostBeefResult, TakenBy};
use crate::txid_text::txid_of;
use crate::wallet::internalize_answer::{clean_words, MAX_INSTANCE_NAME_BYTES};

/// The most bytes of a service's text that is kept, cut at a character's end.
const TEXT_MAX_BYTES: usize = 256;

/// The most rivals that are kept of those a service named.
const RIVALS_MAX: usize = 4;

/// Every service this crate posts to or asks: the name a person is shown, its
/// kind, and each name it goes by. A result carries the first of them; the
/// broadcast memory and the call history may use another. Two services may be
/// shown by one name: TAAL's test network is not its main one.
const SERVICES: [(&str, PostInstanceKind, &[&str]); 8] = [
    ("Arcade", PostInstanceKind::Arcade, &["ArcadeV2"]),
    (
        "TAAL",
        PostInstanceKind::ClassicArc,
        &["arcTaal", "TaalArcBeef"],
    ),
    ("TAAL", PostInstanceKind::ClassicArc, &["arcTaalTest"]),
    (
        "GorillaPool",
        PostInstanceKind::ClassicArc,
        &["arcGorillaPool", "GorillaPoolArcBeef"],
    ),
    ("ARC", PostInstanceKind::ClassicArc, &["ARC"]),
    (
        "WhatsOnChain",
        PostInstanceKind::Explorer,
        &["WoC", "WhatsOnChain"],
    ),
    ("Bitails", PostInstanceKind::Explorer, &["Bitails"]),
    (
        "BananaBlocks",
        PostInstanceKind::Explorer,
        &["BananaBlocks"],
    ),
];

/// The name a person is shown for the service `name`, and its kind. A name
/// this crate does not know is a host's own service.
fn service(name: &str) -> (&str, PostInstanceKind) {
    SERVICES
        .iter()
        .find(|(_, _, names)| names.contains(&name))
        .map_or((name, PostInstanceKind::Host), |(shown, kind, _)| {
            (*shown, *kind)
        })
}

/// The one name of the service `name`, whichever of its names that is. A
/// host's own is cleaned and cut as an instance's name in a note is.
pub(crate) fn shown_name(name: &str) -> Cow<'_, str> {
    match service(name) {
        (own, PostInstanceKind::Host) => clean_words(own, MAX_INSTANCE_NAME_BYTES).into(),
        (shown, _) => shown.into(),
    }
}

/// The name the results of the service `name` carry, whichever of its names
/// that is: the one its word is kept under in the record of a post. One this
/// crate does not know is a service of its own, by that name as it is.
pub(crate) fn result_name(name: &str) -> &str {
    let names = SERVICES.iter().map(|(_, _, names)| *names);
    let mut of_it = names.filter(|names| names.contains(&name));
    of_it
        .next()
        .and_then(|names| names.first())
        .unwrap_or(&name)
}

/// Is `name` an explorer's? It is sent the transactions a post names, each
/// alone, and none its bundle only carries.
pub(crate) fn is_explorer(name: &str) -> bool {
    service(name).1 == PostInstanceKind::Explorer
}

/// The kinds of a word a service said of a payment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum HeardKind {
    /// The service says that it has the bytes: its own receipt.
    Taken,
    /// A node holds it.
    SeenByANode,
    /// The service says that it is in a block. No proof was checked here.
    Mined,
    /// Refused, or held as contending, since another transaction spends a
    /// coin of it.
    DoubleSpend,
    /// Refused: the transaction breaks a rule.
    Invalid,
    /// Refused: the fee, or the service's own policy.
    FeeOrPolicy,
    /// The service does not know a coin the payment spends.
    MissingInputs,
    /// A clear refusal whose ground the service does not say.
    Refused,
    /// Asked by the id, the service says that it does not have it.
    NotHere,
    /// Not to be told from a fault: a refusal may be in it, or a timeout.
    Unclear,
    /// Nothing went to the service, or its answer did not speak of this
    /// payment.
    NoAnswer,
}

impl HeardKind {
    /// How much a take says: more of a node's than of a service's receipt,
    /// and of a block's than of both. 0 is no take.
    pub(crate) fn takes(self) -> u8 {
        match self {
            Self::Taken => 1,
            Self::SeenByANode => 2,
            Self::Mined => 3,
            _ => 0,
        }
    }
}

/// A service's word about a payment, as far as a person may be shown it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct HeardWord {
    /// What its word says.
    pub kind: HeardKind,
    /// Its status word, where it gave one that is defined.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub word: Option<StatusWord>,
    /// Its own text, for a refusal alone: at most [`TEXT_MAX_BYTES`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Its code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<i32>,
    /// The transactions it named as spending the same coins, of a
    /// [`HeardKind::DoubleSpend`] alone: at most [`RIVALS_MAX`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rivals: Vec<String>,
    /// When it was heard, by this wallet's clock.
    pub at: DateTime<Utc>,
}

impl HeardWord {
    /// What `result`, one service's answer to a post, says of `txid`.
    ///
    /// A word the service gave at the question right after the post is read
    /// ahead of the answer to the post itself: it is the later one.
    pub(crate) fn of_post(result: &PostBeefResult, txid: &str, at: DateTime<Utc>) -> Self {
        let service = service(&result.name);
        let tx = result.answers.of(txid);
        if let Some(heard) = tx.and_then(|tx| tx.heard.as_ref()) {
            return Self::new(txid, kind_of(service.1, heard, false), heard.into(), at);
        }
        let answer = result.answer_to(txid);
        if let Some(said) = tx.and_then(|tx| tx.said.as_ref()) {
            let kind = match answer {
                PostAnswer::NeverLeft => HeardKind::NoAnswer,
                PostAnswer::NotKnown => HeardKind::Unclear,
                PostAnswer::Has | PostAnswer::Took => kind_of(service.1, said, false),
                PostAnswer::Refused => kind_of(service.1, said, true),
            };
            return Self::new(txid, kind, said.into(), at);
        }
        // Nothing said beside the answer: a host's own service, or a post
        // whose answer gives no word of this transaction.
        let entry = result.txid_results.iter().find(|r| r.txid == txid);
        let kind = match (answer, entry) {
            (PostAnswer::Took, _) => match result.taken_by(txid) {
                Some(TakenBy::Block) => HeardKind::Mined,
                Some(TakenBy::Node) => HeardKind::SeenByANode,
                Some(TakenBy::Broadcaster) | None => HeardKind::Taken,
            },
            (PostAnswer::Refused, Some(entry)) if entry.double_spend => HeardKind::DoubleSpend,
            (PostAnswer::Refused, Some(entry)) if entry.orphan_mempool => HeardKind::MissingInputs,
            (PostAnswer::Refused, _) => HeardKind::Refused,
            (PostAnswer::NotKnown, _) if tx.is_some() || entry.is_some() => HeardKind::Unclear,
            (PostAnswer::Has | PostAnswer::NeverLeft | PostAnswer::NotKnown, _) => {
                HeardKind::NoAnswer
            }
        };
        let written = entry.map_or(Written::default(), |entry| Written {
            text: entry.data.as_deref(),
            competing_txs: entry.competing_txs.as_deref().unwrap_or_default(),
            ..Written::default()
        });
        Self::new(txid, kind, written, at)
    }

    /// Is it a refusal? An orphan the service keeps is none.
    pub(crate) fn is_refusal(&self) -> bool {
        match self.kind {
            HeardKind::DoubleSpend
            | HeardKind::Invalid
            | HeardKind::FeeOrPolicy
            | HeardKind::Refused => true,
            HeardKind::MissingInputs => self.word != Some(StatusWord::Orphan),
            HeardKind::Taken
            | HeardKind::SeenByANode
            | HeardKind::Mined
            | HeardKind::NotHere
            | HeardKind::Unclear
            | HeardKind::NoAnswer => false,
        }
    }

    /// What `instance` answered to a question by the payment's id.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "its caller is #1094's next slice, the ask by the id"
        )
    )]
    pub(crate) fn of_question(
        instance: &str,
        txid: &str,
        answer: &ByIdAnswer,
        at: DateTime<Utc>,
    ) -> Self {
        let service = service(instance);
        let (kind, written) = match answer {
            ByIdAnswer::DoesNotHaveIt => (HeardKind::NotHere, Written::default()),
            ByIdAnswer::CannotSay => (HeardKind::Unclear, Written::default()),
            ByIdAnswer::Says(said) => (kind_of(service.1, said, false), said.into()),
        };
        Self::new(txid, kind, written, at)
    }

    /// The one place that lets a service's text and its rivals through, of a
    /// word about `txid`.
    fn new(txid: &str, kind: HeardKind, said: Written<'_>, at: DateTime<Utc>) -> Self {
        let rivals = if kind == HeardKind::DoubleSpend {
            rivals(txid, said.competing_txs)
        } else {
            Vec::new()
        };
        let mut word = Self {
            kind,
            // A word nobody defines is a text of the service's own.
            word: said
                .word
                .filter(|word| !matches!(word, StatusWord::Undefined(_)))
                .cloned(),
            text: None,
            code: said.code,
            rivals,
            at,
        };
        if word.is_refusal() {
            word.text = said.text.filter(|text| !text.is_empty()).map(cut);
        }
        word
    }
}

/// What a service wrote beside its answer, borrowed: it can be of any length,
/// and only what is kept of it is copied.
#[derive(Clone, Copy, Default)]
struct Written<'a> {
    word: Option<&'a StatusWord>,
    text: Option<&'a str>,
    code: Option<i32>,
    competing_txs: &'a [String],
}

impl<'a> From<&'a Said> for Written<'a> {
    fn from(said: &'a Said) -> Self {
        Self {
            word: said.word.as_ref(),
            text: said.text.as_deref(),
            code: said.code,
            competing_txs: &said.competing_txs,
        }
    }
}

/// The rivals of `txid` among those a service `named`, which may be anything:
/// only a transaction's id is one, once and in one letter case, and the
/// payment is none of its own. The list is as long as the service made it: it
/// is read no further than the last one kept.
fn rivals<'a>(txid: &str, named: impl IntoIterator<Item = &'a String>) -> Vec<String> {
    let mut kept = Vec::new();
    for rival in named.into_iter().filter_map(|named| txid_of(named)) {
        let rival = rival.to_string();
        if !rival.eq_ignore_ascii_case(txid) && !kept.contains(&rival) {
            kept.push(rival);
            if kept.len() == RIVALS_MAX {
                break;
            }
        }
    }
    kept
}

/// `text` on one line, cut at a character's end to the [`TEXT_MAX_BYTES`] it
/// takes where it is kept: a quote and a backslash are two there.
fn cut(text: &str) -> String {
    let mut room = TEXT_MAX_BYTES;
    // The separators of lines and of paragraphs are no control characters.
    let ends_a_line = |c: char| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}');
    let in_line = |c: char| if ends_a_line(c) { ' ' } else { c };
    text.chars()
        .map(in_line)
        .map_while(|c| {
            let escaped = usize::from(matches!(c, '"' | '\\'));
            room = room.checked_sub(c.len_utf8().saturating_add(escaped))?;
            Some(c)
        })
        .collect()
}

/// The kind of what a service of `family` said. `refused`: its answer was the
/// refusal of the very post.
fn kind_of(family: PostInstanceKind, said: &Said, refused: bool) -> HeardKind {
    use StatusWord as W;
    match &said.word {
        Some(
            W::Received
            | W::Stored
            | W::Queued
            | W::AnnouncedToNetwork
            | W::RequestedByNetwork
            | W::SentToNetwork
            | W::PendingRetry
            | W::AcceptedByNetwork,
        ) => HeardKind::Taken,
        Some(W::SeenOnNetwork | W::SeenMultipleNodes | W::ExplorerTook | W::ExplorerHasIt) => {
            HeardKind::SeenByANode
        }
        Some(W::InABlock | W::Mined | W::Immutable | W::ExplorerMined) => HeardKind::Mined,
        Some(W::Orphan) => HeardKind::MissingInputs,
        Some(W::DoubleSpend) => HeardKind::DoubleSpend,
        // The post was refused, so its code or its node's text is a ground.
        _ if refused && family == PostInstanceKind::Explorer => ground_of_a_node(said),
        _ if refused => ground_of_a_code(said),
        Some(W::Rejected | W::Invalid | W::Malformed) => match said.code {
            Some(460..=475) => ground_of_a_code(said),
            // ARC refuses with the word alone. Arcade's word with no code of
            // a verdict (0, its retries over; 476, not final yet) can stand
            // where no node answered.
            None | Some(..=399) if family == PostInstanceKind::ClassicArc => HeardKind::Refused,
            _ => HeardKind::Unclear,
        },
        Some(W::Unknown | W::MinedInStaleBlock | W::Undefined(_)) | None => HeardKind::Unclear,
    }
}

/// The ground of a refusal, by ARC's code.
fn ground_of_a_code(said: &Said) -> HeardKind {
    let text = said.text.as_deref().unwrap_or_default();
    match said.code {
        // An HTTP 400 whose body names neither a code, a word nor a reason is
        // in no form of the service's: a gateway's page reads the same.
        Some(400) if said.word.is_none() && text.is_empty() => HeardKind::Unclear,
        Some(461..=464) => HeardKind::Invalid,
        Some(465 | 471..=473) => HeardKind::FeeOrPolicy,
        Some(466) => HeardKind::DoubleSpend,
        Some(469) if is_transient_beef_validation_timeout(469, text) => HeardKind::Unclear,
        // 460 speaks of the form it was sent in, 468 and 469 of the bundle.
        _ => HeardKind::Refused,
    }
}

/// The ground of a refusal that an explorer relays, by its node's text.
fn ground_of_a_node(said: &Said) -> HeardKind {
    let text = said.text.as_deref().unwrap_or_default().trim();
    if node_word::MISSING_INPUTS.contains(&text) {
        return HeardKind::MissingInputs;
    }
    if node_word::CONFLICTS.contains(&text) {
        return HeardKind::DoubleSpend;
    }
    match node_word::reject_code(text) {
        Some("16") => HeardKind::Invalid,
        Some("64" | "65" | "66") => HeardKind::FeeOrPolicy,
        Some("258") => HeardKind::DoubleSpend,
        _ => HeardKind::Unclear,
    }
}

#[cfg(test)]
#[path = "sent_tests.rs"]
mod tests;
