//! What a received payment is taken on, and what a host reads of one that
//! waits: declared without a feature gate, so a wallet over a remote store
//! names the same types.

use serde::{Deserialize, Serialize};

/// The least word a received payment is taken on (`WalletOptions`'
/// `received_take`). Below it the payment is held: `sending`, in no balance
/// and no list, and not offered. No value takes one on a broadcaster's own
/// receipt of its bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ReceivedTake {
    /// A node holds it: a word that follows a node's own validation, or a
    /// proof this wallet checked. The earliest such word is enough.
    #[default]
    Node,
    /// It is mined, with a proof this wallet checked.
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
