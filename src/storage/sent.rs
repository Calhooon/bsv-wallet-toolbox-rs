//! Where a payment the wallet sent stands, as a host reads it
//! ([`SentStanding`], #1094), and what a person may be shown of a word a
//! service said of it. This is the one place that decides the second: the
//! kind of the word, and whether the service's own text may be shown as a
//! reason beside it.
//!
//! The input is what the services typed (`services::post_answer`). Read the
//! word first, then the code: a broadcaster can leave an old refusal's code
//! beside a newer accepting word. Wherever a refusal cannot be told from a
//! fault or a timeout the kind is [`HeardKind::Unclear`], which carries no
//! text. Nothing here reads or writes a store, and no rule reads a kind.

use std::borrow::Cow;

use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::services::post_answer::{
    rivals, ByIdAnswer, PostAnswer, PostInstanceKind, Said, StatusWord,
};
use crate::services::providers::node_word;
use crate::services::traits::{PostBeefResult, TakenBy};
use crate::storage::broadcast::is_definitive_rejection;
use crate::wallet::internalize_answer::{clean_words, MAX_INSTANCE_NAME_BYTES};

/// The most bytes of a service's text that is kept, cut at a character's end.
const TEXT_MAX_BYTES: usize = 256;

/// What a store answers of one payment the wallet sent, or made to send
/// (`WalletStorageReader::sent_standing`): where it stands, what its person
/// may do, why no more than that, and what each service said of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct SentStanding {
    /// The action it is, by its reference: what `abortAction` is called with
    /// to abort exactly this one. A store can hold two rows of one txid.
    pub reference: String,
    /// Its transaction; `None` while it is not signed.
    pub txid: Option<String>,
    /// Where it stands.
    pub state: SentState,
    /// What its person may do now.
    pub may: SentMay,
    /// Why [`Self::may`] is not more. `None` where the abort is open, where a
    /// second payment is safe, and where the store reads a word of the payment
    /// that this version does not know.
    pub because: Option<SentBecause>,
    /// What each service said of it, by name. Empty where nothing is on
    /// record: it was not posted, an earlier version posted it, or its
    /// request was purged.
    pub services: Vec<ServiceSaid>,
}

/// Where a payment the wallet made stands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum SentState {
    /// No post of it is on record, and none is due: it is not signed yet, or
    /// it is kept.
    NotSent,
    /// It waits for its first post.
    Queued,
    /// It was posted and is still being sent: it is out now, or a service gave
    /// a clear word of it, a refusal or a take. It is posted again. One
    /// service's take beside another's refusal does not end that: who took it
    /// is in [`SentStanding::services`].
    Trying,
    /// It was posted, and nothing on record says what became of it.
    Unclear,
    /// A service took it. No node's word is known.
    Taken,
    /// A node holds it, or it is said to be mined and that is not checked
    /// here.
    SeenByANode,
    /// Mined.
    Mined,
    /// Over in this wallet: see [`SentEnd::beaten`] for whether the network
    /// can still mine it.
    Ended(SentEnd),
}

/// How a payment the wallet made ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct SentEnd {
    /// Why, as recorded when it ended.
    pub cause: SentEndCause,
    /// The transaction whose checked proof spends a coin of it, or of the
    /// payment it is built on, and that proof's height, where the proof stood
    /// when it ended: one mined since is told by [`Self::beaten`] alone.
    pub rival: Option<(String, Option<u32>)>,
    /// The payment it was built on, which ended first.
    pub over: Option<String>,
    /// When it ended.
    pub at: Option<DateTime<Utc>>,
    /// Whether it can never be mined, as the store reads now: a checked proof
    /// of another transaction, as deep as the store asks, spends a coin of it
    /// or of a payment it is built on. A proof that leaves with its block
    /// makes it `false` again.
    pub beaten: bool,
}

/// Why a payment ended: one the wallet made ([`SentEnd`]), or one it received
/// (`ReceivedEnd`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum SentEndCause {
    /// Its person gave it up (`abortAction`).
    AbortedByUser,
    /// Never sent, the monitor gave it up at its age.
    AgedOut,
    /// It was given up; the record does not say by whom.
    Aborted,
    /// The checked proof of another transaction spends a coin of it.
    RivalProven,
    /// A host retired it.
    Retired,
    /// A service refused it for good.
    Refused,
    /// The status review found its request ended.
    RequestInvalid,
    /// It was built on a payment that ended ([`SentEnd::over`]).
    BuiltOnEnded,
    /// A received payment that no broadcaster and no node took, offered as
    /// often as the store offers one: the money never arrived. Not answered of
    /// one the wallet made.
    NobodyTookIt,
    /// A received payment whose post failed as it came in. Not answered of one
    /// the wallet made.
    PostFailed,
    /// Nothing says why: an earlier version ended it, another store did, or it
    /// ended with one row of a transaction that another row of it keeps.
    NotKnown,
}

/// What the person who made a payment may do.
/// ONLY [`Self::PayAgain`] says that a second payment is safe.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum SentMay {
    /// Nothing: the payment stands and cannot be aborted now.
    Wait,
    /// Abort it: `abortAction` is open now.
    Abort,
    /// It is over in this wallet, and could still be mined: a second payment
    /// may pay its payee twice.
    DoNotPayAgain,
    /// It is over and can never be mined: a checked proof of another
    /// transaction, as deep as the store asks, spends a coin of it or of a
    /// payment it is built on. Nothing else is answered so.
    PayAgain,
}

/// Why a person may do no more than [`SentStanding::may`] says.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum SentBecause {
    /// A post of it is out now.
    PostOut,
    /// These services, by the names they are shown by and in that order, may
    /// hold it. None is named where the store cannot tell which.
    #[non_exhaustive]
    MayBeHeld {
        /// The services.
        by: Vec<String>,
    },
    /// A payment built on it, whose post carried it whole, may be held.
    BuiltOnItMayBeHeld,
    /// It was never sent, and another action spends an output of it.
    OutputSpent,
    /// It was aborted after it was signed. If its bytes get out after its
    /// person paid from other coins, its payee is paid twice.
    BytesMayBeOut,
    /// It ended and the wallet made no signature of it. Whether its caller
    /// named an input, and could complete it alone, is not on record: a host
    /// that knows it named none can tell its person that nothing was sent.
    NeverSigned,
    /// It ended, and no checked proof as deep as the store asks spends a coin
    /// of it.
    NotBeaten,
    /// It is mined.
    NothingToDo,
}

/// What one service said of a payment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ServiceSaid {
    /// The name it is shown by: one entry a service, whatever names its words
    /// were kept under.
    pub service: String,
    /// The start of the last post known to have gone to it.
    pub posted_at: Option<DateTime<Utc>>,
    /// Whether a post to it has started and not reported: it is out now, or
    /// was cut off.
    pub out: bool,
    /// Its last answer, silence included.
    pub last: Option<HeardWord>,
    /// Its first refusal.
    pub first_refusal: Option<HeardWord>,
    /// The take of it that says the most, the last of those.
    pub last_take: Option<HeardWord>,
}

/// Every service this crate posts to or asks: the name a person is shown, its
/// kind, and each name it goes by. A result carries the first of them; the
/// broadcast memory and the call history use the last. Two services may be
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
    names_of(name).first().copied().unwrap_or(name)
}

/// The names the service `name` goes by, whichever of them that is: at most two
/// (its results', its place in the list), and none for one this crate does not
/// know.
fn names_of(name: &str) -> &'static [&'static str] {
    let mut names = SERVICES.iter().map(|(_, _, names)| *names);
    names.find(|names| names.contains(&name)).unwrap_or(&[])
}

/// The name the service `name` has in the broadcast memory, whichever of its
/// names that is: its place in the list of the chain services
/// (`broadcast_memory::PROVIDER_TAAL_ARC` and the others), the last in
/// [`SERVICES`]. One this crate does not know is a service of its own, by that
/// name as it is.
pub(crate) fn memory_name(name: &str) -> &str {
    names_of(name).last().copied().unwrap_or(name)
}

/// Is `name` an explorer's? It is sent the transactions a post names, each
/// alone, and none its bundle only carries.
pub(crate) fn is_explorer(name: &str) -> bool {
    service(name).1 == PostInstanceKind::Explorer
}

/// The kinds of a word a service said of a payment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum HeardKind {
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
#[non_exhaustive]
pub struct HeardWord {
    /// What its word says.
    pub kind: HeardKind,
    /// Its status word, where it gave one that is defined.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub word: Option<StatusWord>,
    /// Its own text, for a refusal alone: one line of at most 256
    /// bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// Its code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<i32>,
    /// The transactions it named as spending the same coins, of a
    /// [`HeardKind::DoubleSpend`] alone: at most four.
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
        let entry = result.txid_results.iter().find(|r| r.txid == txid);
        // A try before it may have left something with the service, so the
        // post is not refused; what the service said last is a refusal.
        let answer = if entry.is_some_and(is_definitive_rejection) {
            PostAnswer::Refused
        } else {
            result.answer_to(txid)
        };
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

    /// Is it a refusal of the payment? True of [`HeardKind::DoubleSpend`],
    /// [`HeardKind::Invalid`], [`HeardKind::FeeOrPolicy`] and
    /// [`HeardKind::Refused`], and of [`HeardKind::MissingInputs`] unless the
    /// service's word is that it keeps the payment as an orphan. A take, a
    /// service that does not have it, an unclear word and no answer are none:
    /// a fault, a timeout and silence are never a refusal.
    pub fn is_refusal(&self) -> bool {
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
    pub(crate) fn of_question(
        instance: &str,
        txid: &str,
        answer: &ByIdAnswer,
        at: DateTime<Utc>,
    ) -> Self {
        let kind = match answer {
            ByIdAnswer::DoesNotHaveIt => HeardKind::NotHere,
            ByIdAnswer::CannotSay => HeardKind::Unclear,
            ByIdAnswer::Says(said) => return Self::of_status(instance, txid, said, at),
        };
        Self::new(txid, kind, Written::default(), at)
    }

    /// The word `said` by `instance` about a transaction that it was not just
    /// sent: pushed, or read by the id.
    pub(crate) fn of_status(instance: &str, txid: &str, said: &Said, at: DateTime<Utc>) -> Self {
        let kind = kind_of(service(instance).1, said, false);
        Self::new(txid, kind, said.into(), at)
    }

    /// The word a store kept as `record` of `txid`, field by field. One of a
    /// kind this version does not know is unclear, and as every unclear one
    /// shows no text and no rivals; one with no time that reads is none.
    pub(crate) fn of_record(record: &Value, txid: &str) -> Option<Self> {
        fn field<T: DeserializeOwned>(record: &Value, key: &str) -> Option<T> {
            T::deserialize(record.get(key)?).ok()
        }
        let (word, text) = (field(record, "word"), field::<String>(record, "text"));
        let rivals: Vec<String> = field(record, "rivals").unwrap_or_default();
        let written = Written {
            word: word.as_ref(),
            text: text.as_deref(),
            code: field(record, "code"),
            competing_txs: &rivals,
        };
        let kind = field(record, "kind").unwrap_or(HeardKind::Unclear);
        Some(Self::new(txid, kind, written, field(record, "at")?))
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
        _ if refused => ground_of_a_code(family, said),
        // Words of ARC's that Arcade does not define.
        Some(W::Invalid | W::Malformed) if family == PostInstanceKind::Arcade => HeardKind::Unclear,
        // The word is the refusal; a code beside it is its ground.
        Some(W::Rejected | W::Invalid | W::Malformed) => ground_of_a_code(family, said),
        Some(W::Unknown | W::MinedInStaleBlock | W::Undefined(_)) | None => HeardKind::Unclear,
    }
}

/// The ground of a refusal, by ARC's code.
fn ground_of_a_code(family: PostInstanceKind, said: &Said) -> HeardKind {
    let text = said.text.as_deref().unwrap_or_default();
    match said.code {
        // An HTTP 400 whose body names neither a code, a word nor a reason is
        // in no form of the service's: a gateway's page reads the same. ARC's
        // own refusal is told by its HTTP status, whatever its body says.
        Some(400)
            if family != PostInstanceKind::ClassicArc && said.word.is_none() && text.is_empty() =>
        {
            HeardKind::Unclear
        }
        Some(461..=464) => HeardKind::Invalid,
        Some(465 | 471..=473) => HeardKind::FeeOrPolicy,
        Some(466) => HeardKind::DoubleSpend,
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

// Its answers come from the table of the test builds that have the store.
#[cfg(all(test, feature = "sqlite"))]
#[path = "sent_verdict_tests.rs"]
mod verdict_tests;
