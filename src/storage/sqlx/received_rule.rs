//! MAY THIS ACTION SPEND THIS RECEIVED COIN: the one answer, asked by the
//! pick and its count, the must-spend list, a coin named in `inputs`, and the
//! public allocator and its count.
//!
//! A received coin is one whose transaction the wallet did not make. Once
//! that transaction is `completed` it is any coin. Before, the answer is the
//! store's setting ([`ReceivedTake`]), the payment's word, whether the action
//! names the rule (the label `underReceivedRule`), and how the payment
//! arrived:
//!
//! - below a node's word no action reaches it
//!   ([`super::held_receipts::refuse_unreachable`], asked first);
//! - from a node's word on, an action that names the rule spends it;
//! - one that names none spends it from a node's word on where the setting is
//!   `Node`, but not a payment that arrived over a parent with no proof
//!   (`arrivals.rs`), which waits for its own proof; at the other two settings
//!   it waits for its proof.
//!
//! At `Node` a received coin below its proof is picked last, only while the
//! proven coins and the wallet's own change do not cover the action, and the
//! action given one has the label written on it. What it makes is the
//! wallet's own change. At the other two settings what is built on such a
//! coin is held to the label too, to any depth.

use sqlx::SqliteConnection;

use super::held_receipts::{checked_proof_condition, reachable_condition, received_take};
use super::stored_rows::get;
use crate::storage::ReceivedTake;
use crate::Result;

/// The label as it is stored, by which an action names the rule.
pub(super) const RECEIVED_RULE: &str = "underreceivedrule";

/// The SQL condition "the coin `o` of the transaction `t` is a received coin
/// below its proof", as the pick knows one: by the output's `purpose`. A
/// payment merged into the wallet's own action is that action's to answer for.
pub(super) const RECEIVED_BELOW_PROOF: &str =
    "(t.status <> 'completed' AND t.is_outgoing = 0 AND COALESCE(o.purpose, '') = 'receive')";

/// The txids of what is built on a received coin whose transaction is not
/// `completed`, to any depth and no further than a `completed` one.
const STANDS_ON_A_RECEIVED_COIN: &str = "\
    WITH RECURSIVE stands(txid) AS ( \
        SELECT i.txid FROM transactions r \
        JOIN outputs c ON c.transaction_id = r.transaction_id AND c.purpose = 'receive' \
        JOIN tx_inputs i ON i.source_txid = lower(r.txid) AND i.source_vout = c.vout \
        WHERE r.status IN ('unproven', 'sending') \
        UNION \
        SELECT i.txid FROM stands s JOIN tx_inputs i ON i.source_txid = s.txid \
        WHERE NOT EXISTS (SELECT 1 FROM transactions d \
                          WHERE d.txid = s.txid AND d.status = 'completed') \
    ) SELECT txid FROM stands";

/// The rule one action is read under.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ReceivedRule {
    /// What the store asks.
    pub(super) least: ReceivedTake,
    /// The action names the rule.
    pub(super) named: bool,
}

impl ReceivedRule {
    /// The rule of an action that names it or not, at the store's setting now.
    pub(super) async fn read_on(conn: &mut SqliteConnection, named: bool) -> Result<Self> {
        let least = received_take(conn).await?;
        Ok(Self { least, named })
    }

    pub(super) fn is_default(self) -> bool {
        self.least == ReceivedTake::Node
    }

    /// THE PREDICATE, in SQL: "the action may spend a coin of the received
    /// transaction `t`, which is not `completed`".
    fn may_spend(self) -> String {
        let reachable = reachable_condition("t.txid");
        match (self.named, self.least) {
            (true, _) => reachable,
            // Not known how it arrived (no record) is not offered either.
            (false, ReceivedTake::Node) => format!(
                "({reachable} AND (EXISTS (SELECT 1 FROM action_records a \
                 WHERE a.transaction_id = t.transaction_id AND a.over_unproven = 0) OR {}))",
                checked_proof_condition("t.txid")
            ),
            (false, ReceivedTake::NodeCounted | ReceivedTake::CheckedProof) => "0".to_string(),
        }
    }

    /// The clause "the action may be offered the coin `o` of `t`", for a query
    /// that joins the two: every coin of a `completed` transaction, the
    /// wallet's own change, and the received coins the predicate gives.
    pub(super) fn offered_clause(self) -> String {
        if self.named || self.is_default() {
            return format!("AND (NOT {RECEIVED_BELOW_PROOF} OR {})", self.may_spend());
        }
        format!(
            "AND (t.status = 'completed' OR (COALESCE(o.purpose, '') <> 'receive' \
             AND lower(t.txid) NOT IN ({STANDS_ON_A_RECEIVED_COIN})))"
        )
    }

    /// The first term of the pick's order: at the default a received coin
    /// below its proof comes after every other coin.
    pub(super) fn received_last(self) -> String {
        if self.is_default() {
            format!("{RECEIVED_BELOW_PROOF},")
        } else {
            String::new()
        }
    }

    /// Once the action itself is `covered`, and only its wish for more change
    /// is not, the default takes no received coin below its proof.
    pub(super) fn covered_clause(self, covered: bool) -> String {
        if covered && self.is_default() {
            format!("AND NOT {RECEIVED_BELOW_PROOF}")
        } else {
            String::new()
        }
    }

    /// Why the predicate refuses a coin a node holds, for the message that
    /// names the coin.
    pub(super) fn refusal(self, status: &str) -> String {
        if self.is_default() {
            format!(
                "is a received coin whose transaction is {status}, not completed, and arrived \
                 over a transaction with no proof; the action does not name underReceivedRule"
            )
        } else {
            format!(
                "is a received coin whose transaction is {status}, not completed; \
                 the action does not name underReceivedRule"
            )
        }
    }

    /// May the action spend a coin of the received row `transaction_id`, not
    /// `completed`, that a node holds? `Err` is why not.
    pub(super) async fn ask_on(
        self,
        conn: &mut SqliteConnection,
        transaction_id: i64,
    ) -> Result<std::result::Result<(), String>> {
        let sql = format!(
            "SELECT t.transaction_id, t.status, {} AS may \
             FROM transactions t WHERE t.transaction_id = ?",
            self.may_spend()
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(transaction_id)
            .fetch_one(&mut *conn)
            .await?;
        Ok(if get(&row, "may")? {
            Ok(())
        } else {
            Err(self.refusal(get(&row, "status")?))
        })
    }
}
