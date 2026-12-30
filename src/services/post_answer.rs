//! What one broadcaster answered to one post, and to a question by a
//! transaction's id, as typed values: the provider that read the answer
//! says what it knows, and nothing here decides what follows from it.
//!
//! The entries of a post (`PostTxResultForTxid`) decide the post's outcome
//! and are read as they always were. [`PostAnswers`] is beside them: one
//! [`TxAnswer`] for each transaction the post was about, whether or not the
//! broadcaster named it.

use serde::{Deserialize, Serialize};

use super::traits::Holding;
use crate::txid_text::txid_of;

/// The most bytes of a reason text that [`Said::text`] keeps, cut at a
/// character's end.
pub const SAID_TEXT_MAX_BYTES: usize = 512;

/// The most rivals that are kept of those a broadcaster named, where they are
/// kept for a person or put together of several tries.
pub(crate) const RIVALS_MAX: usize = 4;

/// What a broadcaster answered to THIS post of a transaction. An answer that
/// no rule of its provider places is [`Self::NotKnown`], which proves
/// nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PostAnswer {
    /// No answer, or one that does not say.
    #[default]
    NotKnown,
    /// This process knows that no byte of the transaction left for the
    /// broadcaster: it was not in what was sent, or no connection was made.
    NeverLeft,
    /// The broadcaster refused this very post and keeps nothing of it.
    Refused,
    /// It holds the transaction or may, and did not say that it took it: an
    /// orphan, a double spend it keeps, a refusing word inside an answer
    /// that accepted the post, a member of a batch it accepted.
    Has,
    /// It took the transaction.
    Took,
}

/// A word of a broadcaster about a transaction, as a value of its own. The
/// first group is ARC's and Arcade's status words; the last three are an
/// explorer's, which gives no word and whose answer is its node's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum StatusWord {
    /// `UNKNOWN`.
    Unknown,
    /// `RECEIVED`.
    Received,
    /// `STORED`.
    Stored,
    /// `QUEUED`.
    Queued,
    /// `ANNOUNCED_TO_NETWORK`.
    AnnouncedToNetwork,
    /// `REQUESTED_BY_NETWORK`.
    RequestedByNetwork,
    /// `SENT_TO_NETWORK`.
    SentToNetwork,
    /// `PENDING_RETRY`.
    PendingRetry,
    /// `ACCEPTED_BY_NETWORK`.
    AcceptedByNetwork,
    /// `SEEN_ON_NETWORK`.
    SeenOnNetwork,
    /// `SEEN_MULTIPLE_NODES`.
    SeenMultipleNodes,
    /// `SEEN_IN_ORPHAN_MEMPOOL`, and any other word that contains `ORPHAN`:
    /// held, its parent missing.
    Orphan,
    /// `STUMP_PROCESSING`: in a block, the proof not built yet.
    InABlock,
    /// `MINED`.
    Mined,
    /// `IMMUTABLE`.
    Immutable,
    /// `MINED_IN_STALE_BLOCK`.
    MinedInStaleBlock,
    /// `DOUBLE_SPEND_ATTEMPTED`: it keeps both transactions, so this is
    /// neither a take nor a refusal.
    DoubleSpend,
    /// `REJECTED`.
    Rejected,
    /// `INVALID`.
    Invalid,
    /// `MALFORMED`.
    Malformed,
    /// A word the provider does not define, as it was written.
    Undefined(String),
    /// An explorer's plain success: its node took the transaction.
    ExplorerTook,
    /// An explorer's answer that its node, or its index, has it already.
    ExplorerHasIt,
    /// An explorer's answer that it is in a block.
    ExplorerMined,
}

impl StatusWord {
    /// The value of an ARC or Arcade status word, letter case aside; `None`
    /// where the answer carries none.
    pub fn of(word: &str) -> Option<Self> {
        let word = word.trim().to_ascii_uppercase();
        Some(match word.as_str() {
            "" => return None,
            w if w.contains("ORPHAN") => Self::Orphan,
            "UNKNOWN" => Self::Unknown,
            "RECEIVED" => Self::Received,
            "STORED" => Self::Stored,
            "QUEUED" => Self::Queued,
            "ANNOUNCED_TO_NETWORK" => Self::AnnouncedToNetwork,
            "REQUESTED_BY_NETWORK" => Self::RequestedByNetwork,
            "SENT_TO_NETWORK" => Self::SentToNetwork,
            "PENDING_RETRY" => Self::PendingRetry,
            "ACCEPTED_BY_NETWORK" => Self::AcceptedByNetwork,
            "SEEN_ON_NETWORK" => Self::SeenOnNetwork,
            "SEEN_MULTIPLE_NODES" => Self::SeenMultipleNodes,
            "STUMP_PROCESSING" => Self::InABlock,
            "MINED" => Self::Mined,
            "IMMUTABLE" => Self::Immutable,
            "MINED_IN_STALE_BLOCK" => Self::MinedInStaleBlock,
            "DOUBLE_SPEND_ATTEMPTED" => Self::DoubleSpend,
            "REJECTED" => Self::Rejected,
            "INVALID" => Self::Invalid,
            "MALFORMED" => Self::Malformed,
            w => Self::Undefined(bounded(w)),
        })
    }

    /// Does this word say that a node holds the transaction? `Some(false)`
    /// for a word about the broadcaster's own acts (it has the bytes, it
    /// handed them on), `None` for one that says nothing of it.
    ///
    /// It is not whose word a success is (`TakenBy`), which a received
    /// payment is taken on: `ACCEPTED_BY_NETWORK` and an orphan word say
    /// that a node holds it and are no node's own take.
    pub fn says_a_node_holds_it(&self) -> Option<bool> {
        match self {
            Self::AcceptedByNetwork
            | Self::SeenOnNetwork
            | Self::SeenMultipleNodes
            | Self::Orphan
            | Self::InABlock
            | Self::Mined
            | Self::Immutable
            | Self::ExplorerTook
            | Self::ExplorerHasIt
            | Self::ExplorerMined => Some(true),
            Self::Received
            | Self::Stored
            | Self::Queued
            | Self::AnnouncedToNetwork
            | Self::RequestedByNetwork
            | Self::SentToNetwork
            | Self::PendingRetry => Some(false),
            Self::Unknown
            | Self::MinedInStaleBlock
            | Self::DoubleSpend
            | Self::Rejected
            | Self::Invalid
            | Self::Malformed
            | Self::Undefined(_) => None,
        }
    }

    /// Is it a word of refusal? A double spend is not: the broadcaster keeps
    /// both transactions.
    pub fn is_refusal(&self) -> bool {
        matches!(self, Self::Rejected | Self::Invalid | Self::Malformed)
    }

    /// What an accepted post that gives this word answers to the post.
    /// `UNKNOWN` is no word, so it is not a take.
    pub(crate) fn answers_a_post(&self) -> PostAnswer {
        match self {
            Self::Undefined(_) => PostAnswer::NotKnown,
            Self::Unknown
            | Self::Orphan
            | Self::MinedInStaleBlock
            | Self::DoubleSpend
            | Self::Rejected
            | Self::Invalid
            | Self::Malformed => PostAnswer::Has,
            _ => PostAnswer::Took,
        }
    }
}

/// What a broadcaster said of a transaction: its word, its reason text and
/// its code, each as it gave it and none made from another, and the
/// transactions it named as spending the same coins. Read the word first: a
/// broadcaster can leave an old refusal's code beside a newer word.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Said {
    /// Its status word; `None` where it gave none.
    pub word: Option<StatusWord>,
    /// Its reason text, at most [`SAID_TEXT_MAX_BYTES`].
    pub text: Option<String>,
    /// Its code: ARC's in the body's `status`, else the answer's own HTTP
    /// status, or an explorer's node's.
    pub code: Option<i32>,
    /// The competing transactions it named.
    #[serde(default)]
    pub competing_txs: Vec<String>,
}

impl Said {
    /// An ARC-family status document's word, reason, code and competitors.
    pub(crate) fn of_status(
        word: &str,
        text: Option<&str>,
        code: Option<u16>,
        competing_txs: Option<&[String]>,
    ) -> Self {
        Self {
            word: StatusWord::of(word),
            text: text.filter(|t| !t.is_empty()).map(bounded),
            code: code.map(i32::from),
            competing_txs: competing_txs.unwrap_or_default().to_vec(),
        }
    }

    /// An ARC-family HTTP refusal: what the body says, field by field. A body
    /// that is no document, or gives no reason, has no text: it can be
    /// anybody's.
    pub(crate) fn of_refusal(http_code: u16, body: &str) -> Self {
        let document = serde_json::from_str::<serde_json::Value>(body).unwrap_or_default();
        let field = |name: &str| {
            document
                .get(name)
                .and_then(|v| v.as_str())
                .filter(|v| !v.is_empty())
        };
        let text = ["extraInfo", "detail", "error", "reason", "title"]
            .into_iter()
            .find_map(field);
        let code = document
            .get("status")
            .and_then(serde_json::Value::as_u64)
            .and_then(|c| u16::try_from(c).ok());
        let competing = document
            .get("competingTxs")
            .and_then(txids_of)
            .unwrap_or_default();
        Self::of_status(
            field("txStatus").unwrap_or_default(),
            text,
            Some(code.unwrap_or(http_code)),
            Some(&competing),
        )
    }

    /// What a store does with a status that a broadcaster pushed. A refusal
    /// with 476 is not final yet: the transaction stays for the next post.
    pub(crate) fn pushed(&self) -> Pushed {
        match self.word {
            Some(
                StatusWord::SeenOnNetwork
                | StatusWord::SeenMultipleNodes
                | StatusWord::InABlock
                | StatusWord::Mined
                | StatusWord::Immutable,
            ) => Pushed::Take,
            Some(StatusWord::DoubleSpend) => Pushed::Refusal { conflict: true },
            Some(StatusWord::Rejected) if self.code != Some(476) => Pushed::Refusal {
                conflict: self.code == Some(466) || !self.competing_txs.is_empty(),
            },
            _ => Pushed::Nothing,
        }
    }

    /// An explorer's word, with its node's text and code where it gave them.
    pub(crate) fn of_explorer(
        word: Option<StatusWord>,
        text: Option<&str>,
        code: Option<&str>,
    ) -> Self {
        Self {
            word,
            text: text.filter(|t| !t.is_empty()).map(bounded),
            code: code.and_then(|c| c.parse().ok()),
            competing_txs: Vec::new(),
        }
    }
}

/// The strings of a JSON list; `None` for anything else.
pub(crate) fn txids_of(value: &serde_json::Value) -> Option<Vec<String>> {
    let list = value.as_array()?;
    let txids = list.iter().filter_map(|v| v.as_str().map(str::to_string));
    Some(txids.collect())
}

/// A list of competing transactions that never fails the document it is in:
/// what is no list reads as none.
pub(crate) fn txids_or_none<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value: Option<serde_json::Value> = Option::deserialize(deserializer)?;
    Ok(value.as_ref().and_then(txids_of))
}

fn bounded(text: &str) -> String {
    let mut end = text.len().min(SAID_TEXT_MAX_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_string()
}

/// What a pushed status is for the store that hears it ([`Said::pushed`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Pushed {
    /// The network holds the transaction, or a block does.
    Take,
    /// A broadcaster's refusal: a hint, which writes no status.
    Refusal {
        /// Another transaction spends a coin of it.
        conflict: bool,
    },
    /// It applies nothing.
    Nothing,
}

#[cfg(test)]
thread_local! {
    /// How many names [`rivals`] has read on this thread.
    static RIVALS_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The rivals of `txid` among those a service `named`, which may be anything:
/// only a transaction's id is one, once and in one letter case, and the
/// payment is none of its own. The list is as long as the service made it: it
/// is read no further than the last one kept.
pub(crate) fn rivals<'a>(txid: &str, named: impl IntoIterator<Item = &'a String>) -> Vec<String> {
    let mut kept = Vec::new();
    #[cfg(test)]
    let named = named
        .into_iter()
        .inspect(|_| RIVALS_READ.with(|read| read.set(read.get() + 1)));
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

/// One transaction of a post, and what the broadcaster answered of it.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TxAnswer {
    /// The transaction.
    pub txid: String,
    /// The answer to the post itself.
    pub answer: PostAnswer,
    /// What the answer to the post said of it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub said: Option<Said>,
    /// What the broadcaster said of it at a question by its id right after
    /// the post. It is no answer to the post: a row it wrote for an earlier
    /// post can stand there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heard: Option<Said>,
}

/// What one broadcaster answered to one post, a transaction at a time.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PostAnswers {
    /// Each transaction the post named, and each one its bundle carried
    /// with no proof. A transaction left out of what went to this
    /// broadcaster is here as [`PostAnswer::NeverLeft`]. Empty where the
    /// provider does not say.
    #[serde(default)]
    pub txs: Vec<TxAnswer>,
    /// The instances after this one that were not called, since the post was
    /// over: nothing of it left for them. Their names are those of
    /// `WalletServices::post_instances`.
    #[serde(default)]
    pub not_called: Vec<String>,
}

impl PostAnswers {
    /// Does the provider say nothing?
    pub fn is_empty(&self) -> bool {
        self.txs.is_empty() && self.not_called.is_empty()
    }

    /// The answer about `txid`, where the provider gives one.
    pub fn of(&self, txid: &str) -> Option<&TxAnswer> {
        self.txs.iter().find(|t| t.txid.eq_ignore_ascii_case(txid))
    }

    /// Nothing of `txids` left.
    pub(crate) fn never_left<'a>(txids: impl IntoIterator<Item = &'a String>) -> Self {
        Tally::default().finish(txids)
    }
}

/// The answer to one try of a post.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct Posted {
    pub answer: PostAnswer,
    pub said: Option<Said>,
    /// What the answer said of another transaction than the one it was read
    /// for, which it names.
    pub of_another: Option<(String, Said)>,
}

impl Posted {
    pub(crate) fn new(answer: PostAnswer, said: Option<Said>) -> Self {
        Self {
            answer,
            said,
            of_another: None,
        }
    }

    /// A post that got no HTTP answer.
    pub(crate) fn unanswered(never_left: bool) -> Self {
        Self::from(if never_left {
            PostAnswer::NeverLeft
        } else {
            PostAnswer::NotKnown
        })
    }

    /// An accepted post whose answer about the transaction is `said`.
    pub(crate) fn of_word(said: Said) -> Self {
        let answer = said
            .word
            .as_ref()
            .map_or(PostAnswer::NotKnown, StatusWord::answers_a_post);
        Self::new(answer, Some(said))
    }

    /// The same, of `txid`, where the answer names the transaction `named`:
    /// of another one it says nothing of `txid`, and of none it says nothing.
    pub(crate) fn of_word_about(named: &str, txid: &str, said: Said) -> Self {
        if named.eq_ignore_ascii_case(txid) {
            return Self::of_word(said);
        }
        Self {
            of_another: (!named.is_empty()).then(|| (named.to_string(), said)),
            ..Self::default()
        }
    }

    /// An explorer's answer to a post, by what its node does with the
    /// transaction. `took`: the word of a take. A node that refuses keeps
    /// nothing, a double spend and missing inputs included.
    pub(crate) fn of_explorer(
        holding: Holding,
        took: Option<StatusWord>,
        text: Option<&str>,
        code: Option<&str>,
    ) -> Self {
        let answer = match holding {
            _ if took.is_some() => PostAnswer::Took,
            Holding::Holds => PostAnswer::Has,
            Holding::DoesNotHold => PostAnswer::Refused,
            Holding::NotKnown => PostAnswer::NotKnown,
        };
        Self::new(answer, Some(Said::of_explorer(took, text, code)))
    }

    /// What this answer to a post of several says of a member it does not
    /// name.
    pub(crate) fn of_a_member(&self) -> Self {
        Self::from(match self.answer {
            PostAnswer::Took | PostAnswer::Has => PostAnswer::Has,
            PostAnswer::NeverLeft => PostAnswer::NeverLeft,
            PostAnswer::Refused | PostAnswer::NotKnown => PostAnswer::NotKnown,
        })
    }
}

impl From<PostAnswer> for Posted {
    fn from(answer: PostAnswer) -> Self {
        Self::new(answer, None)
    }
}

/// The answers of one post that may take several tries (a reduced send, then
/// the whole package). A later try closes nothing an earlier one left open.
#[derive(Debug, Default)]
pub(crate) struct Tally {
    /// The transactions the post named.
    named: Vec<String>,
    /// The transactions of the post that its whole package carries.
    whole: Vec<String>,
    txs: Vec<TxAnswer>,
    /// The transactions whose tries so far the broadcaster could not read.
    unread: std::collections::HashSet<String>,
}

impl Tally {
    /// Of a post that named `named`, whose whole package carries `whole`.
    pub(crate) fn of_package(named: &[String], whole: Vec<String>) -> Self {
        Self {
            named: named.to_vec(),
            whole,
            ..Self::default()
        }
    }

    /// The answer to a try that sent the whole package, about its `subject`.
    pub(crate) fn hear_whole(&mut self, subject: Option<&String>, posted: &Posted, unread: bool) {
        for txid in self.whole.clone() {
            let posted = if Some(&txid) == subject {
                posted.clone()
            } else {
                posted.of_a_member()
            };
            self.hear(&txid, posted, unread);
        }
        self.hear_of_another(posted);
    }

    /// The word a try's answer gave of another transaction than the try's
    /// own is that one's, where the post named it, as the entry under it is.
    pub(crate) fn hear_of_another(&mut self, posted: &Posted) {
        let Some((txid, said)) = &posted.of_another else {
            return;
        };
        let named = self.named.iter().find(|t| t.eq_ignore_ascii_case(txid));
        if let Some(txid) = named.cloned() {
            self.hear(&txid, Posted::of_word(said.clone()), false);
        }
    }

    /// One try's answer about `txid`, which that try carried. `unread`: the
    /// broadcaster said that it could not read the request at all, so this
    /// try left nothing with it.
    pub(crate) fn hear(&mut self, txid: &str, posted: Posted, unread: bool) {
        let Some(tx) = self
            .txs
            .iter_mut()
            .find(|t| t.txid.eq_ignore_ascii_case(txid))
        else {
            self.txs.push(TxAnswer {
                txid: txid.to_string(),
                answer: posted.answer,
                said: posted.said,
                heard: None,
            });
            if unread {
                self.unread.insert(txid.to_ascii_lowercase());
            }
            return;
        };
        use PostAnswer::{Has, NeverLeft, NotKnown, Refused, Took};
        let was_unread = self.unread.contains(&txid.to_ascii_lowercase());
        let answer = match (tx.answer, posted.answer) {
            (_, Took) => Took,
            (_, Has) | (Has | Took, _) => Has,
            (earlier, NeverLeft) => earlier,
            (NotKnown, Refused) if !was_unread => NotKnown,
            (_, Refused) => Refused,
            (_, NotKnown) => NotKnown,
        };
        // Only bytes the broadcaster could not read keep a try "unread".
        if !(unread || posted.answer == NeverLeft) {
            self.unread.remove(&txid.to_ascii_lowercase());
        }
        tx.answer = answer;
        if let Some(mut said) = posted.said {
            let earlier = tx.said.take().map(|s| s.competing_txs).unwrap_or_default();
            if !earlier.is_empty() {
                said.competing_txs = rivals(txid, said.competing_txs.iter().chain(&earlier));
            }
            tx.said = Some(said);
        }
    }

    /// The post's answers: of what the tries carried, and of `about`, the
    /// other transactions of the post, which no try did.
    pub(crate) fn finish<'a>(self, about: impl IntoIterator<Item = &'a String>) -> PostAnswers {
        let mut txs = self.txs;
        for txid in about {
            // A caller may name in capitals what a try carried.
            if !txs.iter().any(|t| t.txid.eq_ignore_ascii_case(txid)) {
                txs.push(TxAnswer {
                    txid: txid.clone(),
                    answer: PostAnswer::NeverLeft,
                    said: None,
                    heard: None,
                });
            }
        }
        PostAnswers {
            txs,
            not_called: Vec::new(),
        }
    }
}

/// What an instance answered to a question about a transaction by its id.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ByIdAnswer {
    /// It cannot say now: a fault, a 429, a 5xx, a timeout, an answer that
    /// does not parse, that is about another transaction, or whose word is
    /// none (`UNKNOWN`, or one it does not define).
    #[default]
    CannotSay,
    /// It says that it does not have it.
    DoesNotHaveIt,
    /// It has a word about it, a refusal among them.
    Says(Said),
}

impl ByIdAnswer {
    /// A status document's answer.
    pub(crate) fn of_said(said: Said) -> Self {
        match said.word {
            None | Some(StatusWord::Unknown | StatusWord::Undefined(_)) => Self::CannotSay,
            Some(_) => Self::Says(said),
        }
    }

    /// An explorer's word.
    pub(crate) fn of_explorer(word: StatusWord) -> Self {
        Self::Says(Said::of_explorer(Some(word), None, None))
    }
}

/// One instance's answer to a question by a transaction's id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Heard {
    /// The transaction asked about.
    pub txid: String,
    /// The instance, as `PostBeefResult::name` names it.
    pub instance: String,
    /// Its answer.
    pub answer: ByIdAnswer,
}

/// What kind of broadcaster an instance is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PostInstanceKind {
    /// Arcade, the association's broadcaster.
    Arcade,
    /// The classic broadcaster, ARC.
    ClassicArc,
    /// An explorer that broadcasts.
    Explorer,
    /// A service of the host's own.
    Host,
}

/// An instance that a post of a transaction goes to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PostInstance {
    /// Its one name, which the result of a post to it carries
    /// (`PostBeefResult::name`).
    pub name: String,
    /// Its kind.
    pub kind: PostInstanceKind,
}

impl PostInstance {
    /// An instance of `kind`, by its one name.
    pub fn new(name: impl Into<String>, kind: PostInstanceKind) -> Self {
        Self {
            name: name.into(),
            kind,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A post of several tries keeps the rivals of all of them, the last
    /// one's first, and of a broadcaster's lists it reads no more names than
    /// it takes to have the four that are kept.
    #[test]
    fn the_rivals_of_several_tries_are_read_no_further_than_the_fourth() {
        let ids: Vec<String> = (1..=100_000).map(|n| format!("{n:064x}")).collect();
        let (own, many) = ids.split_first().unwrap();
        let (one, two) = (&many[..1], &many[..2]);
        for (first, then, kept, read) in [
            (many, many, &many[..4], 4),
            (many, one, &many[..4], 5),
            (two, one, two, 3),
            (many, &[][..], &many[..4], 4),
        ] {
            RIVALS_READ.set(0);
            let mut tally = Tally::default();
            for named in [first, then] {
                let said = Said {
                    code: Some(466),
                    competing_txs: named.to_vec(),
                    ..Said::default()
                };
                tally.hear(own, Posted::new(PostAnswer::Refused, Some(said)), false);
            }
            let answers = tally.finish([]);
            let said = answers.of(own).unwrap().said.as_ref().unwrap();
            assert_eq!(said.competing_txs, kept);
            assert_eq!(RIVALS_READ.get(), read);
        }
        // One try's list is handed on as it was named, and not read.
        RIVALS_READ.set(0);
        let said = Said {
            competing_txs: many.to_vec(),
            ..Said::default()
        };
        let mut tally = Tally::default();
        tally.hear(own, Posted::new(PostAnswer::Refused, Some(said)), false);
        let answers = tally.finish([]);
        let named = &answers
            .of(own)
            .unwrap()
            .said
            .as_ref()
            .unwrap()
            .competing_txs;
        assert_eq!((named.len(), RIVALS_READ.get()), (many.len(), 0));
    }
}
