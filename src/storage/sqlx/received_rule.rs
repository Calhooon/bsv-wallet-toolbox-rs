//! MAY THIS ACTION SPEND THIS RECEIVED COIN: the one answer, asked by the
//! pick and its count, the must-spend list, a coin named in `inputs`, and the
//! public allocator and its count.
//!
//! A received coin is one whose transaction the wallet did not make
//! (`transactions.is_outgoing = 0`), whatever purpose its row holds: a sync
//! stores the purpose its source sent. A payment merged into the wallet's own
//! action is that action's. Once that transaction is `completed` it is any
//! coin. Before, the answer is the store's setting ([`ReceivedTake`]), the
//! payment's word, whether the action names the rule (the label
//! `underReceivedRule`), and how the payment arrived:
//!
//! - below a node's word no action reaches it
//!   ([`super::held_receipts::spendable_condition`]);
//! - from a node's word on, an action that names the rule spends it, however
//!   the payment arrived and whatever the setting;
//! - so does one that names none where the setting is `Node`, unless the
//!   payment arrived over a parent with no proof, or its arrival is not known
//!   (`arrivals.rs`): that one, and every one at the other two settings, waits
//!   for the payment's own proof;
//! - the coin of a confiscation transaction waits for its own proof whatever
//!   the action names and whatever the setting.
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
//! wallet's own change. At the other two settings the change built on such a
//! coin is held to the label too, to any depth: by the pick, its count and the
//! must-spend list ([`ReceivedRule::offered_clause`]). A coin of the wallet's
//! own action kept in a basket and named in `inputs` is no change and asks for
//! no label at any setting: [`ReceivedRule::ask_on`] asks of it only that what
//! it is built on is neither lost nor held.
//!
//! A HOST'S READ OF IT (`received_standing.rs`) is this predicate too:
//! [`spend_columns`] asks it of a payment, and [`spends_of`] says why not.

use sqlx::sqlite::{SqliteConnection, SqliteRow};

use super::beaten::{beaten_condition, BEATEN_BY};
use super::held_receipts::{
    no_confiscation_condition, reachable_condition, received_take, spendable_condition,
    spendable_on_a_nodes_word,
};
use super::stored_rows::get;
use crate::storage::{ReceivedSpend, ReceivedTake, ReceivedWait, ReceivedWord};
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

/// The SQL condition "another's checked proof has beaten the received payment
/// `r`, or it is held with no node's word".
fn lost_or_held() -> String {
    format!(
        "(r.status = 'sending' OR {}) AND NOT {}",
        beaten_condition("r.txid"),
        reachable_condition("r.txid")
    )
}

/// The SQL condition "`t` is built on a received payment that is
/// [`lost_or_held`]".
fn built_on_no_ground() -> String {
    format!(
        "(t.status NOT IN ('completed', 'failed') AND lower(t.txid) IN ({}))",
        built_on(&lost_or_held())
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
    /// A received payment is [`lost_or_held`], so what is built on one is
    /// asked of each coin: nearly every wallet holds none and pays nothing.
    pub(super) any_lost_or_held: bool,
    /// The store holds no confiscation transaction, so no coin is asked.
    pub(super) no_confiscation: bool,
}

impl ReceivedRule {
    /// The rule of an action that names it or not, at the store's setting now.
    pub(super) async fn read_on(conn: &mut SqliteConnection, named: bool) -> Result<Self> {
        let least = received_take(conn).await?;
        let sql = format!(
            "SELECT EXISTS (SELECT 1 FROM transactions r WHERE r.is_outgoing = 0 \
             AND r.status IN ('unproven', 'sending') AND {}), {}",
            lost_or_held(),
            no_confiscation_condition()
        );
        let (any_lost_or_held, no_confiscation) = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .fetch_one(&mut *conn)
            .await?;
        Ok(Self {
            least,
            named,
            any_lost_or_held,
            no_confiscation,
        })
    }

    pub(super) fn is_default(self) -> bool {
        self.least == ReceivedTake::Node
    }

    /// Does the action spend a received coin from a node's word on?
    fn spends_on_a_nodes_word(self) -> bool {
        self.named || self.is_default()
    }

    /// The clause "the action may be offered the coin `o` of `t`", for a query
    /// that joins the two: every coin of a `completed` transaction, the
    /// wallet's own change, and the received coins the predicate gives.
    pub(super) fn offered_clause(self) -> String {
        format!(
            "AND {}",
            self.offers(&spendable_condition(self.named, self.no_confiscation))
        )
    }

    /// The condition of [`Self::offered_clause`]; `spendable` says of a
    /// received coin below its proof that an action may reach it.
    fn offers(self, spendable: &str) -> String {
        if self.spends_on_a_nodes_word() {
            return format!(
                "(NOT {RECEIVED_BELOW_PROOF} OR {spendable}) {}",
                if self.any_lost_or_held {
                    format!("AND NOT {}", built_on_no_ground())
                } else {
                    String::new()
                }
            );
        }
        format!(
            "(t.status = 'completed' OR (t.is_outgoing <> 0 \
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

    /// May the action spend a coin of the row `transaction_id`, asked after
    /// [`super::held_receipts::refuse_unreachable`]? `Err` is why not.
    pub(super) async fn ask_on(
        self,
        conn: &mut SqliteConnection,
        transaction_id: i64,
    ) -> Result<std::result::Result<(), String>> {
        let sql = format!(
            "SELECT t.transaction_id, t.status, COALESCE({}, 0) AS no_ground, \
             t.is_outgoing = 0 AND t.status IN ('unproven', 'sending') AS waits \
             FROM transactions t WHERE t.transaction_id = ?",
            if self.any_lost_or_held {
                built_on_no_ground()
            } else {
                "0".to_string()
            }
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(transaction_id)
            .fetch_one(&mut *conn)
            .await?;
        if get(&row, "no_ground")? {
            return Ok(Err(BUILT_ON_NO_GROUND.to_string()));
        }
        if !get::<bool>(&row, "waits")? || self.spends_on_a_nodes_word() {
            return Ok(Ok(()));
        }
        let status: String = get(&row, "status")?;
        Ok(Err(format!(
            "is a received coin whose transaction is {status}, not completed; \
             the action does not name underReceivedRule"
        )))
    }
}

/// Whether any payment can be [`lost_or_held`]: one is held, or a proof has
/// beaten one. Without either, a read of one payment does not walk the others.
fn may_be_lost_or_held() -> String {
    format!(
        "(EXISTS (SELECT 1 FROM transactions h WHERE h.status = 'sending' AND h.is_outgoing = 0) \
         OR EXISTS (SELECT 1 FROM action_relations WHERE kind = '{BEATEN_BY}'))"
    )
}

/// The columns by which [`spends_of`] says who may spend the coin of the
/// received payment `t`: [`ReceivedRule::offers`] itself, for an action that
/// names no rule and for one that names it where each spends on a node's word,
/// asked again as it would answer were a node's word on record, and for one
/// that waits for the proof.
pub(super) fn spend_columns() -> String {
    let on_a_nodes_word = |named| ReceivedRule {
        named,
        ..ReceivedRule::default()
    };
    let (plain, named) = (on_a_nodes_word(false), on_a_nodes_word(true));
    let on_its_proof = ReceivedRule {
        least: ReceivedTake::NodeCounted,
        ..ReceivedRule::default()
    };
    // A condition that tells nothing (NULL) is a no, as in a WHERE.
    let told = |condition: String| format!("CASE WHEN {condition} THEN 1 ELSE 0 END");
    format!(
        "{} AS plain_offered, {} AS plain_were_it_held, \
         {} AS named_offered, {} AS named_were_it_held, \
         {} AS offered_on_its_proof, {} AS no_ground, \
         (SELECT a.over_unproven FROM action_records a \
          WHERE a.transaction_id = t.transaction_id) AS over_unproven",
        told(plain.offers(&spendable_condition(false, false))),
        told(plain.offers(&spendable_on_a_nodes_word(false))),
        told(named.offers(&spendable_condition(true, false))),
        told(named.offers(&spendable_on_a_nodes_word(true))),
        told(on_its_proof.offers(&spendable_condition(false, false))),
        told(format!(
            "t.status <> 'completed' AND {} AND {}",
            may_be_lost_or_held(),
            built_on_no_ground()
        )),
    )
}

/// What `row` ([`spend_columns`], with `status`, `beaten` and `withheld`, the
/// store holding its change back, `contested_change.rs`) says of a
/// payment that stands on `word`, where the store asks `least`: for an action
/// that names no rule, and for one that names it.
pub(super) fn spends_of(
    row: &SqliteRow,
    least: ReceivedTake,
    word: ReceivedWord,
) -> Result<(ReceivedSpend, ReceivedSpend)> {
    let ended = get::<&str>(row, "status")? == "failed";
    let beaten: bool = get(row, "beaten")?;
    let no_ground: bool = get(row, "no_ground")?;
    let over_unproven: Option<bool> = get(row, "over_unproven")?;
    let reached = !ended && !no_ground;
    let withheld = reached && !beaten && get(row, "withheld")?;
    let on_its_proof: bool = get(row, "offered_on_its_proof")?;
    let spend = |named, offered: bool, were_it_held: bool| {
        let rule = ReceivedRule {
            least,
            named,
            any_lost_or_held: no_ground,
            ..ReceivedRule::default()
        };
        let on_a_nodes_word = rule.spends_on_a_nodes_word();
        let waits = if ended {
            Some(ReceivedWait::Ended)
        } else if withheld {
            Some(ReceivedWait::Withheld)
        } else if reached && offered {
            (!on_a_nodes_word && !on_its_proof).then_some(ReceivedWait::Setting)
        } else if beaten {
            Some(ReceivedWait::Beaten)
        } else if no_ground {
            Some(ReceivedWait::BuiltOnLost)
        } else if were_it_held {
            Some(ReceivedWait::NoNode)
        } else if over_unproven.is_some() {
            Some(ReceivedWait::OverUnproven)
        } else {
            Some(ReceivedWait::ArrivalNotKnown)
        };
        let from = if on_a_nodes_word && reached && were_it_held && !withheld {
            ReceivedWord::Node
        } else {
            ReceivedWord::CheckedProof
        };
        ReceivedSpend {
            // One that is spent now is spent on the word it stands on, a mined
            // one whose proof was not checked here too.
            from: if waits.is_none() {
                from.min(word)
            } else {
                from
            },
            waits,
        }
    };
    Ok((
        spend(
            false,
            get(row, "plain_offered")?,
            get(row, "plain_were_it_held")?,
        ),
        spend(
            true,
            get(row, "named_offered")?,
            get(row, "named_were_it_held")?,
        ),
    ))
}
