//! MAY THIS ACTION SPEND THIS RECEIVED COIN: the one answer, asked by the
//! pick and its count, the must-spend list, a coin named in `inputs`, and the
//! public allocator and its count.
//!
//! A received coin is one whose transaction the wallet did not make
//! (`transactions.is_outgoing = 0`), whatever purpose its row holds: a sync
//! stores the purpose its source sent. A payment merged into the wallet's own
//! action is that action's. Once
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
//! WHAT IS BUILT ON A PAYMENT THAT IS LOST OR HELD ([`built_on_no_ground`]):
//! from the moment another's checked proof has beaten the payment, and while
//! it is held (`sending`) with no node's word, no action is offered the change
//! of an action that spent its coin, nor what is built on that, whatever the
//! setting and the label. The balance and `listOutputs` count it still.
//!
//! At `Node` a received coin below its proof is picked last, only while the
//! proven coins and the wallet's own change do not cover the action, and the
//! action given one has the label written on it. What it makes is the
//! wallet's own change. At the other two settings what is built on such a
//! coin is held to the label too, to any depth.

use sqlx::SqliteConnection;

use super::beaten::beaten_condition;
use super::held_receipts::{checked_proof_condition, reachable_condition, received_take};
use super::stored_rows::get;
use crate::storage::ReceivedTake;
use crate::Result;

/// The label as it is stored, by which an action names the rule.
pub(super) const RECEIVED_RULE: &str = "underreceivedrule";

/// The SQL condition "a coin of the transaction `t` is a received coin below
/// its proof".
pub(super) const RECEIVED_BELOW_PROOF: &str = "(t.status <> 'completed' AND t.is_outgoing = 0)";

/// The txids of what is built on a coin of a received payment `r` of which
/// `which` holds, to any depth and no further than a `completed` one.
fn built_on(which: &str) -> String {
    format!(
        "WITH RECURSIVE stands(txid) AS ( \
            SELECT i.txid FROM transactions r \
            JOIN outputs c ON c.transaction_id = r.transaction_id \
            JOIN tx_inputs i ON i.source_txid = lower(r.txid) AND i.source_vout = c.vout \
            WHERE r.is_outgoing = 0 AND r.status IN ('unproven', 'sending') AND {which} \
            UNION \
            SELECT i.txid FROM stands s JOIN tx_inputs i ON i.source_txid = s.txid \
            WHERE NOT EXISTS (SELECT 1 FROM transactions d \
                              WHERE d.txid = s.txid AND d.status = 'completed') \
        ) SELECT txid FROM stands"
    )
}

/// The SQL condition "`t` is built on a received payment that another's
/// checked proof has beaten, or that is held with no node's word".
fn built_on_no_ground() -> String {
    let lost_or_held = format!(
        "(r.status = 'sending' OR {}) AND NOT {}",
        beaten_condition("r.txid"),
        reachable_condition("r.txid")
    );
    format!(
        "(t.status NOT IN ('completed', 'failed') AND lower(t.txid) IN ({}))",
        built_on(&lost_or_held)
    )
}

/// Why a coin of what [`built_on_no_ground`] tells is refused by name.
const BUILT_ON_NO_GROUND: &str = "is built on a received payment that no node holds, \
     or that the proof of another transaction has beaten";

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
            return format!(
                "AND (NOT {RECEIVED_BELOW_PROOF} OR {}) AND NOT {}",
                self.may_spend(),
                built_on_no_ground()
            );
        }
        format!(
            "AND (t.status = 'completed' OR (t.is_outgoing <> 0 \
             AND lower(t.txid) NOT IN ({})))",
            built_on("1")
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

    /// May the action spend a coin of the row `transaction_id`, one a node
    /// holds where it is a received payment's? `Err` is why not.
    pub(super) async fn ask_on(
        self,
        conn: &mut SqliteConnection,
        transaction_id: i64,
    ) -> Result<std::result::Result<(), String>> {
        let sql = format!(
            "SELECT t.transaction_id, t.status, COALESCE({}, 0) AS no_ground, \
             (NOT {RECEIVED_BELOW_PROOF} OR {}) AS may \
             FROM transactions t WHERE t.transaction_id = ?",
            built_on_no_ground(),
            self.may_spend()
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(transaction_id)
            .fetch_one(&mut *conn)
            .await?;
        if get(&row, "no_ground")? {
            return Ok(Err(BUILT_ON_NO_GROUND.to_string()));
        }
        Ok(if get(&row, "may")? {
            Ok(())
        } else {
            Err(self.refusal(get(&row, "status")?))
        })
    }
}
