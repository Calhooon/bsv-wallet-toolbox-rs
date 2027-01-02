//! What a received payment is taken on, and what a host reads of one that
//! waits: declared without a feature gate, so a wallet over a remote store
//! names the same types.

use bsv_rs::transaction::Txid;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::sent::SentEndCause;
use super::traits::{ReviewActionResultStatus, SendWithResult, StorageInternalizeActionResult};

/// When a received payment is counted, and when any action may spend it
/// (`WalletOptions`' `received_take`). Until it is counted it is held:
/// `sending`, in no balance and no list, and not offered. No value takes one
/// on a broadcaster's own receipt of its bytes.
///
/// An action that names the rule for the payment may spend the coin once a node
/// holds it, whatever the value: by the label `underReceivedRule`, for every
/// payment, or by `underReceivedRule:<txid>`, one label a payment, for those
/// alone and the wallet's own change that stands on no other below its proof.
/// One that arrived over a transaction with no proof is spent by no action that
/// does not name the rule for it before its own proof is checked, and the coin of a confiscation transaction
/// by none at all before that. The word and the value are asked when a coin is
/// named or picked: a prepared action is sent as it was built.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ReceivedTake {
    /// A payment is shown and can be spent once a node has it.
    ///
    /// A node has it on a word that follows a node's own validation, or on a
    /// proof this wallet checked.
    #[default]
    Node,
    /// A payment is shown once a node has it, and can be spent once it is
    /// mined, with a proof this wallet checked.
    NodeCounted,
    /// A payment is shown and can be spent once it is mined, with a proof this
    /// wallet checked.
    CheckedProof,
}

/// Where a received payment stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ReceivedState {
    /// Valid and kept, and not counted yet: a later word takes it, with
    /// nothing asked of the payer. So is one the store holds back, whatever
    /// word it stands on ([`ReceivedWait::Withheld`]).
    Held,
    /// Counted in the balance and listed.
    Taken,
    /// Over: another transaction took its coins, or no node ever had it.
    Ended,
}

/// The strongest word a received payment stands on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ReceivedWord {
    /// No broadcaster has said that it has the bytes.
    NoBroadcaster,
    /// A broadcaster has the bytes; no node's word is known.
    Broadcaster,
    /// A node holds it, or it is said to be mined and no proof was checked.
    Node,
    /// Mined, with a proof this wallet checked.
    CheckedProof,
}

/// What a store answers of one received payment
/// (`WalletStorageReader::received_standing`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ReceivedStanding {
    /// Held, taken or ended.
    pub state: ReceivedState,
    /// The word it stands on.
    pub word: ReceivedWord,
    /// The least word the store takes it on: the one every wallet of the
    /// store asks ([`ReceivedTake`]), or its checked proof alone where the
    /// store holds the checked proof of another transaction that spends a
    /// coin it spends.
    pub taken_on: ReceivedTake,
    /// Its coin, for an action whose word does not cover this payment: it names
    /// no rule, or names it for other payments alone.
    pub plain: ReceivedSpend,
    /// Its coin, for an action that names the rule for this payment: labelled
    /// `underReceivedRule`, or `underReceivedRule:<txid>` with this one's txid.
    /// The two are given the payment's own coin alike.
    pub named: ReceivedSpend,
    /// Whether its row reads `sending`, which the store's public allocator
    /// takes and the wallet's own pick passes over
    /// ([`Self::allocator_waits`]).
    #[serde(default)]
    pub(crate) sending: bool,
    /// How it ended; `None` for one that has not ([`ReceivedState::Ended`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<ReceivedEnd>,
}

/// How a received payment ended, as recorded when it did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ReceivedEnd {
    /// Why. [`SentEndCause::NotKnown`] where the store has no reason on
    /// record.
    pub cause: SentEndCause,
    /// The transaction whose checked proof spends a coin of it, or of the
    /// payment it is built on, and that proof's height, where the proof stood
    /// when it ended: the money went elsewhere.
    #[serde(with = "rival_text")]
    pub rival: Option<(Txid, Option<u32>)>,
    /// The payment it was built on, which ended first.
    #[serde(with = "txid_text")]
    pub over: Option<Txid>,
    /// When it ended.
    pub at: Option<DateTime<Utc>>,
}

/// A txid as its 64 hexadecimal digits, or none.
mod txid_text {
    use super::Txid;
    use serde::{de::Error, Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(txid: &Option<Txid>, to: S) -> Result<S::Ok, S::Error> {
        txid.map(|txid| txid.to_string()).serialize(to)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<Option<Txid>, D::Error> {
        let text = Option::<String>::deserialize(from)?;
        text.map(|text| Txid::from_hex(&text))
            .transpose()
            .map_err(D::Error::custom)
    }
}

/// The same beside a height.
mod rival_text {
    use super::Txid;
    use serde::{de::Error, Deserialize, Deserializer, Serialize, Serializer};

    type Rival = Option<(Txid, Option<u32>)>;

    pub fn serialize<S: Serializer>(rival: &Rival, to: S) -> Result<S::Ok, S::Error> {
        rival
            .map(|(txid, height)| (txid.to_string(), height))
            .serialize(to)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<Rival, D::Error> {
        let rival = Option::<(String, Option<u32>)>::deserialize(from)?;
        rival
            .map(|(text, height)| Ok((Txid::from_hex(&text)?, height)))
            .transpose()
            .map_err(|why: bsv_rs::Error| D::Error::custom(why))
    }
}

/// May an action spend the coin of a received payment, and from which word:
/// what the store's own rule answers now, for one kind of action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ReceivedSpend {
    /// The least word such an action spends it from. While the payment waits
    /// it is the word it waits for. Once the payment's own proof is checked
    /// nothing waits, and this is the word the store's setting names for such
    /// an action, with no account of how the payment arrived.
    pub from: ReceivedWord,
    /// Why such an action is refused the coin now. `None`: it may spend it.
    pub waits: Option<ReceivedWait>,
}

/// Why the coin of a received payment waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub enum ReceivedWait {
    /// The host's setting ([`ReceivedTake`]) alone: it asks for the checked
    /// proof, and an action that names the rule for the payment does not wait
    /// for it.
    Setting,
    /// It is held and not counted yet, which the wallet's own pick passes
    /// over; an action that names the coin may spend it
    /// ([`ReceivedStanding::pick_waits`],
    /// [`ReceivedStanding::allocator_waits`]).
    NotCounted,
    /// It arrived over a transaction with no proof: for an action that does not
    /// name the rule for it, it waits for its own checked proof, whatever the
    /// setting. One that does spends it once a node holds it. Said also, and to
    /// both, of a confiscation transaction whose proof was taken back.
    OverUnproven,
    /// The store cannot tell how it arrived, and it waits the same way.
    ArrivalNotKnown,
    /// The checked proof of another transaction has beaten it.
    Beaten,
    /// No node's word of it is known: it is held, or held again.
    NoNode,
    /// It is built on another received payment that is beaten, or that no
    /// node holds.
    BuiltOnLost,
    /// The store holds its coins back, from every action, out of the balance
    /// and out of the list, those kept in a basket too: another transaction
    /// of the wallet that stands spends a coin that it spends, or that a
    /// payment it is built on spends, so one of the two is lost; or a payment
    /// it is built on is over. Of those that spend one coin the one an action
    /// of the wallet is built on already is offered, then an action of the
    /// wallet's own, then the payment a node had first. It is offered once the
    /// other ends or its own proof completes it.
    Withheld,
    /// It is over ([`ReceivedState::Ended`]).
    Ended,
}

/// A received payment that stands
/// (`WalletStorageReader::received_payments`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ReceivedPayment {
    /// Its transaction.
    pub txid: String,
    /// The amount of its coins that `listOutputs` counts, over every basket of
    /// the wallet, once the payment is taken: those not spent and in a basket.
    /// One that was relinquished is in none. 0 where none is left, or where
    /// the store holds them back ([`ReceivedWait::Withheld`]).
    pub satoshis: u64,
    /// Where it stands.
    pub standing: ReceivedStanding,
    /// The wallet's own change that waits for it: made by an action that is
    /// built on this payment, at any depth, listed and in the balance, and
    /// passed over by the wallet's own pick for an action that names no rule.
    /// None of a payment whose own proof is checked. Change built on several
    /// payments is beside each one it waits for, so the amounts of two
    /// payments are not to be added up.
    #[serde(default)]
    pub change: Vec<WaitingChange>,
}

/// Change of the wallet's own that waits for a received payment
/// ([`ReceivedPayment::change`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WaitingChange {
    /// The transaction that made it.
    pub txid: String,
    /// The amount of it that waits.
    pub satoshis: u64,
    /// Why: [`ReceivedWait::Setting`], until the payment's proof is checked,
    /// which an action that names the rule for every payment the change waits
    /// for does not wait for; or [`ReceivedWait::BuiltOnLost`], for every
    /// action, where the payment is beaten or no node holds it.
    pub waits: ReceivedWait,
}

impl ReceivedStanding {
    /// Why the wallet's own pick does not offer the coin to an action (the
    /// store's public allocator is [`Self::allocator_waits`]' to answer), one
    /// that names the rule for this payment ([`Self::named`]) or one that does
    /// not ([`Self::plain`]); `None`: it is offered. The
    /// pick takes only what is counted, so beside [`ReceivedSpend::waits`],
    /// which answers for an action that names the coin, this one has
    /// [`ReceivedWait::NotCounted`].
    pub fn pick_waits(&self, names_the_rule: bool) -> Option<ReceivedWait> {
        let spend = if names_the_rule {
            self.named
        } else {
            self.plain
        };
        let held = self.state == ReceivedState::Held;
        spend.waits.or(held.then_some(ReceivedWait::NotCounted))
    }

    /// The same of the store's public allocator
    /// (`StorageSqlx::allocate_change_input`, and its count), called with
    /// `exclude_sending`; `None`: it gives the coin. Its signature names no
    /// rule, so it is [`Self::plain`]'s answer. It takes a payment that is not
    /// counted yet where its row reads `sending`, unless that is excluded: one
    /// a node holds, until the write that counts it.
    pub fn allocator_waits(&self, exclude_sending: bool) -> Option<ReceivedWait> {
        let passed_over = self.state == ReceivedState::Held && (exclude_sending || !self.sending);
        let not_counted = passed_over.then_some(ReceivedWait::NotCounted);
        self.plain.waits.or(not_counted)
    }
}

impl ReceivedWait {
    /// The reason in a sentence, for a message a person reads.
    pub fn said(self) -> &'static str {
        match self {
            Self::Setting => "this wallet is set to spend a payment once its proof is checked",
            Self::NotCounted => {
                "it is not counted yet, so only an action that names its coin may spend it"
            }
            Self::OverUnproven => {
                "it arrived over a transaction with no proof, so it waits for its own proof"
            }
            Self::ArrivalNotKnown => "how it arrived is not known, so it waits for its own proof",
            Self::Beaten => {
                "the proof of another transaction that spends the same coin has beaten it"
            }
            Self::NoNode => "no node is known to hold it",
            Self::BuiltOnLost => {
                "it is built on a received payment that no node holds, or that another has beaten"
            }
            Self::Withheld => {
                "another payment of this wallet spends the same coin, or a payment it is built on \
                 waits for that or is over, so it may never be mined"
            }
            Self::Ended => "it is over",
        }
    }
}

impl ReceivedWord {
    /// The word in a sentence, for a message a person reads.
    pub fn said(self) -> &'static str {
        match self {
            Self::NoBroadcaster => "no broadcaster has answered for it yet",
            Self::Broadcaster => {
                "a broadcaster has received its bytes and no node has answered yet"
            }
            Self::Node => "a node holds it",
            Self::CheckedProof => "it is mined and its proof is checked",
        }
    }
}

/// What a store's `internalize_action` answered of the payment presented to
/// it ([`StorageInternalizeActionResult::answer`]): one kind for each word a
/// send result has. Goods are handed over on [`Self::Taken`] alone.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReceivedAnswer {
    /// The payment was taken (`unproven`, or no send result): it is counted
    /// and listed.
    Taken,
    /// It is not counted (`sending`). Beside another transaction of the wallet
    /// that spends a coin it spends and is offered in its place it is held on
    /// `DoubleSpend`, though a node has it, by that one's txid, or by none
    /// where that one is an action not signed yet: it is taken once that one
    /// ends or its own proof is checked. As this crate's store answers it, it
    /// is valid and kept, and a later word takes it with nothing asked of the
    /// payer. An answer the call cannot read is held too.
    Held {
        /// What the broadcasters said, as the answer's review has it;
        /// `ServiceError` where the answer carries no review of the payment.
        status: ReviewActionResultStatus,
        /// The transactions named as spending a coin it spends, by txid; none
        /// on a `DoubleSpend` beside an action that is not signed yet.
        competitors: Vec<String>,
    },
    /// The store answered that it failed (`failed`): it is not counted, and
    /// nothing says that a later word takes it. This crate's store answers it
    /// where the checked proof of another transaction that spends a coin it
    /// spends stands against it; another store may on a broadcaster's word.
    Failed {
        /// Why, as the answer's review has it: a double spend, an invalid
        /// transaction, a service's fault; `ServiceError` where the answer
        /// carries no review of the payment.
        status: ReviewActionResultStatus,
        /// Every transaction named as spending a coin it spends, by txid.
        competitors: Vec<String>,
    },
}

/// The word of a send result: the one place its status string is read. Of
/// several about one payment, the greatest is what they say together.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Sends {
    Unproven,
    Sending,
    /// A word this crate does not know.
    Unknown,
    Failed,
}

impl SendWithResult {
    pub(crate) fn word(&self) -> Sends {
        match self.status.as_str() {
            "unproven" => Sends::Unproven,
            "sending" => Sends::Sending,
            "failed" => Sends::Failed,
            _ => Sends::Unknown,
        }
    }
}

impl StorageInternalizeActionResult {
    /// WHAT HAPPENED TO THE PAYMENT: taken, held or failed. It reads
    /// `send_with_results` and `not_delayed_results` alone, so a result that
    /// crossed the storage wire answers as it did where it was made.
    ///
    /// It answers [`ReceivedAnswer::Failed`] wherever a send result of this
    /// payment reads `failed`, whatever stands beside it, and
    /// [`ReceivedAnswer::Taken`] only for what a take is written as: no send
    /// result and no review, or one send result, `unproven`, and at most one
    /// review, `success`, both of this payment. Anything else, what it cannot
    /// read included (a word it does not know, a result for another
    /// transaction, more than one, a review with no send result), is
    /// [`ReceivedAnswer::Held`].
    ///
    /// It is what the call answered, and a local store answers a received
    /// payment as taken only where it holds it as taken once the call's last
    /// write is over. Where the store stands since is
    /// `WalletStorageReader::received_standing`'s to say.
    pub fn answer(&self) -> ReceivedAnswer {
        use ReviewActionResultStatus::{ServiceError, Success};
        let sends = self.send_with_results.as_deref().unwrap_or_default();
        let reviews = self.not_delayed_results.as_deref().unwrap_or_default();
        let own = || reviews.iter().filter(|r| r.txid == self.txid);
        let said = own().next().map(|r| r.status);
        let named = own().flat_map(|r| r.competing_txs.iter().flatten());
        let competitors: Vec<String> = named.cloned().collect();
        let status = said.unwrap_or(ServiceError);
        let word = self.own_send();
        if word == Some(Sends::Failed) {
            return ReceivedAnswer::Failed {
                status,
                competitors,
            };
        }
        let is_a_take = match (sends, reviews) {
            ([], []) => true,
            ([_], []) => word == Some(Sends::Unproven),
            ([_], [_]) => {
                word == Some(Sends::Unproven) && said == Some(Success) && competitors.is_empty()
            }
            _ => false,
        };
        if is_a_take {
            ReceivedAnswer::Taken
        } else {
            ReceivedAnswer::Held {
                status,
                competitors,
            }
        }
    }

    /// What the send results of this payment say; `None` where there is none
    /// of it.
    pub(crate) fn own_send(&self) -> Option<Sends> {
        let sends = self.send_with_results.iter().flatten();
        let own = sends.filter(|r| r.txid == self.txid);
        own.map(SendWithResult::word).max()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::ReviewActionResult;
    use bsv_rs::wallet::InternalizeActionResult;
    use ReviewActionResultStatus::{DoubleSpend, InvalidTx, ServiceError, Success};

    fn result(
        send_with_results: Option<Vec<SendWithResult>>,
        not_delayed_results: Option<Vec<ReviewActionResult>>,
    ) -> StorageInternalizeActionResult {
        StorageInternalizeActionResult {
            base: InternalizeActionResult { accepted: true },
            is_merge: false,
            txid: "aa".to_string(),
            satoshis: 1,
            send_with_results,
            not_delayed_results,
        }
    }

    fn send(txid: &str, status: &str) -> SendWithResult {
        SendWithResult {
            txid: txid.to_string(),
            status: status.to_string(),
        }
    }

    fn review(
        txid: &str,
        status: ReviewActionResultStatus,
        named: Option<&[&str]>,
    ) -> ReviewActionResult {
        ReviewActionResult {
            txid: txid.to_string(),
            status,
            competing_txs: named.map(|n| n.iter().map(|c| c.to_string()).collect()),
            competing_beef: None,
        }
    }

    fn held(status: ReviewActionResultStatus, competitors: &[&str]) -> ReceivedAnswer {
        ReceivedAnswer::Held {
            status,
            competitors: competitors.iter().map(|c| c.to_string()).collect(),
        }
    }

    /// The fields a take is written as, whole: an absent list and an empty one
    /// say the same.
    fn takes() -> Vec<String> {
        let sent = || Some(vec![send("aa", "unproven")]);
        let mut takes = Vec::new();
        for reviews in [None, Some(vec![])] {
            for sends in [None, Some(vec![]), sent()] {
                takes.push(format!("{:?}", result(sends, reviews.clone())));
            }
        }
        for named in [None, Some(&[][..])] {
            let reviews = Some(vec![review("aa", Success, named)]);
            takes.push(format!("{:?}", result(sent(), reviews)));
        }
        takes
    }

    #[test]
    fn what_cannot_be_read_is_held_and_says_under_which_status() {
        let one = |status| Some(vec![send("aa", status)]);
        let says = |status| Some(vec![review("aa", status, None)]);
        let cases = [
            // A word not known, or none.
            (one("mined"), None, held(ServiceError, &[])),
            (one(""), says(Success), held(Success, &[])),
            (one("Unproven"), None, held(ServiceError, &[])),
            // A result for another transaction, alone or beside.
            (
                Some(vec![send("bb", "unproven")]),
                None,
                held(ServiceError, &[]),
            ),
            (
                Some(vec![send("bb", "failed")]),
                says(DoubleSpend),
                held(DoubleSpend, &[]),
            ),
            (
                one("unproven"),
                Some(vec![review("bb", Success, None)]),
                held(ServiceError, &[]),
            ),
            // Several results.
            (
                Some(vec![send("aa", "unproven"), send("aa", "unproven")]),
                None,
                held(ServiceError, &[]),
            ),
            (
                one("unproven"),
                Some(vec![
                    review("aa", Success, None),
                    review("aa", Success, None),
                ]),
                held(Success, &[]),
            ),
            // A review with no send result.
            (None, says(InvalidTx), held(InvalidTx, &[])),
            (None, says(Success), held(Success, &[])),
            // The two fields disagree.
            (one("unproven"), says(DoubleSpend), held(DoubleSpend, &[])),
            (
                one("unproven"),
                Some(vec![review("aa", Success, Some(&["cc"]))]),
                held(Success, &["cc"]),
            ),
            // `sending`, with no review of the payment.
            (one("sending"), None, held(ServiceError, &[])),
        ];
        for (sends, reviews, answer) in cases {
            let result = result(sends, reviews);
            assert_eq!(result.answer(), answer, "{result:?}");
        }
    }

    /// Whatever stands beside a `failed` of the payment: the review's status
    /// and every competitor named, however many.
    #[test]
    fn a_failed_send_result_is_read_as_neither_held_nor_taken() {
        let one = || vec![send("aa", "failed")];
        let says = |status, named| Some(vec![review("aa", status, named)]);
        let cases = [
            (one(), says(InvalidTx, None), InvalidTx, &[][..]),
            (
                one(),
                says(DoubleSpend, Some(&["cc", "dd"])),
                DoubleSpend,
                &["cc", "dd"],
            ),
            (
                one(),
                says(DoubleSpend, Some(&["cc"])),
                DoubleSpend,
                &["cc"],
            ),
            (one(), says(DoubleSpend, None), DoubleSpend, &[]),
            (one(), says(ServiceError, None), ServiceError, &[]),
            (one(), says(Success, None), Success, &[]),
            (one(), None, ServiceError, &[]),
            // The review is of another transaction.
            (
                one(),
                Some(vec![review("bb", DoubleSpend, Some(&["cc"]))]),
                ServiceError,
                &[],
            ),
            // Several reviews: the first's status, the names of all.
            (
                one(),
                Some(vec![
                    review("aa", DoubleSpend, Some(&["cc"])),
                    review("aa", InvalidTx, Some(&["dd"])),
                ]),
                DoubleSpend,
                &["cc", "dd"],
            ),
            // Beside other send results.
            (
                vec![send("aa", "unproven"), send("aa", "failed")],
                None,
                ServiceError,
                &[],
            ),
            (
                vec![send("aa", "failed"), send("aa", "mined")],
                None,
                ServiceError,
                &[],
            ),
            (
                vec![send("aa", "failed"), send("bb", "sending")],
                None,
                ServiceError,
                &[],
            ),
        ];
        for (sends, reviews, status, competitors) in cases {
            let result = result(Some(sends), reviews);
            let competitors = competitors.iter().map(|c| c.to_string()).collect();
            let failed = ReceivedAnswer::Failed {
                status,
                competitors,
            };
            assert_eq!(result.answer(), failed, "{result:?}");
        }
    }

    /// Results of made-up fields, from a fixed seed; each kind comes up.
    #[test]
    fn over_made_up_fields_a_take_alone_is_taken_and_a_failed_result_is_always_failed() {
        const RESULTS: u32 = 20_000;
        let mut state = 0x1010_u64;
        // splitmix64
        let mut below = |n: usize| {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            let of = u64::try_from(n).unwrap();
            usize::try_from((z ^ (z >> 31)) % of).unwrap()
        };
        let txids = ["aa", "aa", "aa", "bb", "AA", ""];
        let words = [
            "unproven",
            "unproven",
            "sending",
            "failed",
            "",
            "mined",
            "UNPROVEN",
            " unproven",
            "\u{0}",
            "caf\u{e9}",
        ];
        let statuses = [Success, DoubleSpend, ServiceError, InvalidTx];
        let named: [Option<&[&str]>; 5] =
            [None, None, Some(&[]), Some(&["cc"]), Some(&["cc", "dd"])];
        let takes = takes();
        let mut seen = [0_u32; 3];
        for _ in 0..RESULTS {
            let sends = (below(4) > 0).then(|| {
                let of = [0, 1, 1, 1, 2, 3][below(6)];
                let each = (0..of).map(|_| send(txids[below(6)], words[below(10)]));
                each.collect::<Vec<_>>()
            });
            let reviews = (below(4) > 0).then(|| {
                let of = [0, 1, 1, 1, 2, 3][below(6)];
                let each =
                    (0..of).map(|_| review(txids[below(6)], statuses[below(4)], named[below(5)]));
                each.collect::<Vec<_>>()
            });
            let result = result(sends, reviews);
            let answer = result.answer();
            let is_a_take = takes.contains(&format!("{result:?}"));
            assert_eq!(answer == ReceivedAnswer::Taken, is_a_take, "{result:?}");
            let sends = result.send_with_results.iter().flatten();
            let failed = sends
                .filter(|r| r.txid == "aa")
                .any(|r| r.status == "failed");
            let read_failed = matches!(answer, ReceivedAnswer::Failed { .. });
            assert_eq!(read_failed, failed, "{result:?}");
            seen[match answer {
                ReceivedAnswer::Taken => 0,
                ReceivedAnswer::Held { .. } => 1,
                ReceivedAnswer::Failed { .. } => 2,
            }] += 1;
        }
        println!("taken, held, failed of {RESULTS}: {seen:?}");
        assert!(seen.iter().all(|n| *n > 0), "{seen:?}");
    }
}
