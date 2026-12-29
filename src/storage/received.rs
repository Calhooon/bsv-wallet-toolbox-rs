//! What a received payment is taken on, and what a host reads of one that
//! waits: declared without a feature gate, so a wallet over a remote store
//! names the same types.

use serde::{Deserialize, Serialize};

/// When a received payment is counted, and when any action may spend it
/// (`WalletOptions`' `received_take`). Until it is counted it is held:
/// `sending`, in no balance and no list, and not offered. No value takes one
/// on a broadcaster's own receipt of its bytes.
///
/// An action that names the rule (the label `underReceivedRule`) may spend the
/// coin once a node holds the payment, whatever the value. One that arrived
/// over a transaction with no proof is spent by no action that names no rule
/// before its own proof is checked, and the coin of a confiscation transaction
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
    /// that names the rule spends it once a node holds it. Said also, and to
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
