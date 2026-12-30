//! What a received payment is taken on, and what a host reads of one that
//! waits: declared without a feature gate, so a wallet over a remote store
//! names the same types.

use serde::{Deserialize, Serialize};

use super::traits::{ReviewActionResultStatus, SendWithResult, StorageInternalizeActionResult};

/// When a received payment is counted, and when any action may spend it
/// (`WalletOptions`' `received_take`). Until it is counted it is held:
/// `sending`, in no balance and no list, and not offered. No value takes one
/// on a broadcaster's own receipt of its bytes.
///
/// An action that names the rule (the label `underReceivedRule`) may spend the
/// coin once a node holds the payment, whatever the value. One that arrived
/// over a transaction with no proof is spent by no action that names no rule
/// before its own proof is checked. The word and the value are asked when a
/// coin is named or picked: a prepared action is sent as it was built.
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
    /// nothing asked of the payer.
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
    /// Its coin, for an action that names no rule.
    pub plain: ReceivedSpend,
    /// Its coin, for an action that names the rule (`underReceivedRule`).
    pub named: ReceivedSpend,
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
    /// proof, and an action that names the rule does not wait for it.
    Setting,
    /// It is held and not counted yet, which the wallet's own pick passes
    /// over; an action that names the coin may spend it
    /// ([`ReceivedStanding::pick_waits`]).
    NotCounted,
    /// It arrived over a transaction with no proof: for an action that names
    /// no rule it waits for its own checked proof, whatever the setting. One
    /// that names the rule spends it once a node holds it.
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
    /// The store holds its change back, from every action and out of the
    /// balance and the list: another transaction of the wallet that stands
    /// spends a coin that it spends, or that a payment it is built on spends,
    /// so one of the two is lost; or a payment it is built on is over. It is
    /// offered again once the other ends or its own proof completes it. Said
    /// of the payment's change alone: a coin of it kept in a basket and named
    /// by an action is not held back.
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
    /// The amount of its coins the wallet holds, in every basket: those not
    /// spent, as a listing counts them once the payment is taken. 0 where all
    /// are spent, or held back ([`ReceivedWait::Withheld`]).
    pub satoshis: u64,
    /// Where it stands.
    pub standing: ReceivedStanding,
}

impl ReceivedStanding {
    /// Why the wallet's own pick does not offer the coin to an action, one
    /// that names the rule or one that names none; `None`: it is offered. The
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
                 is over, so it may never be mined"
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
/// it ([`StorageInternalizeActionResult::answer`]). Goods are handed over on
/// [`Self::Taken`] alone.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReceivedAnswer {
    /// The payment was taken: it is counted and listed.
    Taken,
    /// It is not counted. As this crate's store answers it, it is valid and
    /// kept, and a later word takes it with nothing asked of the payer. An
    /// answer the call cannot read is held too.
    Held {
        /// What the broadcasters said, as the answer's review has it;
        /// `ServiceError` where the answer carries no review of the payment.
        status: ReviewActionResultStatus,
        /// The transactions named as spending a coin it spends, by txid.
        competitors: Vec<String>,
    },
    /// The checked proof of another transaction that spends a coin it spends
    /// stands against it.
    Refuted {
        /// That transaction's txid, where the answer names one.
        competitor: Option<String>,
    },
}

/// The word of a send result: the one place its status string is read. Of
/// several, the greatest is what they say together.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Sends {
    Unproven,
    Sending,
    Failed,
    /// A word this crate does not know.
    Unknown,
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
    /// WHAT HAPPENED TO THE PAYMENT: taken, held or refuted. It reads
    /// `send_with_results` and `not_delayed_results` alone, so a result that
    /// crossed the storage wire answers as it did where it was made.
    ///
    /// It answers [`ReceivedAnswer::Taken`] only for what a take is written
    /// as: no send result and no review, or one send result, `unproven`, and
    /// at most one review, `success`, both of this payment. Anything it cannot
    /// read (a word it does not know, a result for another transaction, more
    /// than one, a review with no send result) is [`ReceivedAnswer::Held`].
    ///
    /// It is what the call answered, and a local store answers a received
    /// payment as taken only where it holds it as taken once the call's last
    /// write is over. Where the store stands since is
    /// `WalletStorageReader::received_standing`'s to say.
    pub fn answer(&self) -> ReceivedAnswer {
        use ReviewActionResultStatus::{DoubleSpend, ServiceError, Success};
        let sends = self.send_with_results.as_deref().unwrap_or_default();
        let reviews = self.not_delayed_results.as_deref().unwrap_or_default();
        let one = matches!(sends, [one] if one.txid == self.txid);
        let review = reviews.iter().find(|r| r.txid == self.txid);
        let status = review.map(|r| r.status);
        let named = review.and_then(|r| r.competing_txs.as_deref());
        let named = named.unwrap_or_default();
        match (self.sends(), reviews) {
            (Sends::Unproven, []) if one || sends.is_empty() => ReceivedAnswer::Taken,
            (Sends::Unproven, [_]) if one && status == Some(Success) && named.is_empty() => {
                ReceivedAnswer::Taken
            }
            (Sends::Failed, [_]) if one && status == Some(DoubleSpend) && named.len() <= 1 => {
                ReceivedAnswer::Refuted {
                    competitor: named.first().cloned(),
                }
            }
            _ => ReceivedAnswer::Held {
                status: status.unwrap_or(ServiceError),
                competitors: named.to_vec(),
            },
        }
    }

    /// What the send results say together, whichever transactions they name;
    /// `Unproven` where there is none.
    pub(crate) fn sends(&self) -> Sends {
        let sends = self.send_with_results.iter().flatten();
        sends
            .map(SendWithResult::word)
            .max()
            .unwrap_or(Sends::Unproven)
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
            // `failed` on anything but one competitor's proof.
            (one("failed"), None, held(ServiceError, &[])),
            (one("failed"), says(InvalidTx), held(InvalidTx, &[])),
            (
                one("failed"),
                Some(vec![review("aa", DoubleSpend, Some(&["cc", "dd"]))]),
                held(DoubleSpend, &["cc", "dd"]),
            ),
        ];
        for (sends, reviews, answer) in cases {
            let result = result(sends, reviews);
            assert_eq!(result.answer(), answer, "{result:?}");
        }
    }

    /// Results of made-up fields, from a fixed seed; each kind comes up.
    #[test]
    fn over_made_up_fields_it_says_taken_only_for_what_a_take_is_written_as() {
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
            seen[match answer {
                ReceivedAnswer::Taken => 0,
                ReceivedAnswer::Held { .. } => 1,
                ReceivedAnswer::Refuted { .. } => 2,
            }] += 1;
        }
        println!("taken, held, refuted of {RESULTS}: {seen:?}");
        assert!(seen.iter().all(|n| *n > 0), "{seen:?}");
    }
}
