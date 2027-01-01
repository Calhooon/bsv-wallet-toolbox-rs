//! MAY THIS ACTION SPEND THIS RECEIVED COIN: the one answer, asked by the
//! pick and its count, the must-spend list, a coin named in `inputs`, and the
//! public allocator and its count.
//!
//! A received coin is one whose transaction the wallet did not make
//! (`transactions.is_outgoing = 0`), whatever purpose its row holds: a sync
//! stores the purpose its source sent. A payment merged into the wallet's own
//! action is that action's. Once that transaction is `completed` it is any
//! coin. Before, the answer is the store's setting ([`ReceivedTake`]), the
//! payment's word, whether the action names the rule for it ([`Named`]: the
//! label `underReceivedRule`, for every payment, or `underReceivedRule:<txid>`,
//! for that one), and how the payment arrived:
//!
//! - below a node's word no action reaches it
//!   ([`super::held_receipts::spendable_condition`]);
//! - from a node's word on, an action that names the rule for it spends it,
//!   however the payment arrived and whatever the setting;
//! - so does one that does not where the setting is `Node`, unless the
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
//! must-spend list ([`ReceivedRule::offered_clause`]). A label for some payments
//! opens the change under which every such payment is named. A coin of the
//! wallet's own action kept in a basket and named in `inputs` is no change and
//! asks for no label at any setting: [`ReceivedRule::ask_on`] asks of it only
//! that what it is built on is neither lost nor held.
//!
//! A HOST'S READ OF IT (`received_standing.rs`) is this predicate too:
//! [`spend_columns`] asks it of a payment, and [`spends_of`] says why not.

use sqlx::sqlite::{SqliteConnection, SqliteRow};

use super::beaten::{beaten_condition, BEATEN_BY};
use super::create_action::is_free_change;
use super::held_receipts::{
    no_confiscation_condition, reachable_condition, received_take, spendable_condition,
    spendable_on_a_nodes_word,
};
use super::stored_rows::get;
use crate::storage::{ReceivedSpend, ReceivedTake, ReceivedWait, ReceivedWord};
use crate::wallet::label::{is_txid, normalize_label, received_rule_names, RECEIVED_RULE};
use crate::Result;

/// What the labels of an action say of the rule, read once, by [`Self::of`].
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) enum Named {
    /// No label of it.
    #[default]
    Nothing,
    /// `underReceivedRule`: the word is for the whole action, whatever other
    /// form stands beside it.
    Whole,
    /// `underReceivedRule:<txid>`, one label a payment: the word is for these,
    /// by their txids in lower case, and for no other. One the store holds no
    /// received payment of names nothing.
    Payments(Vec<String>),
}

impl Default for &Named {
    fn default() -> Self {
        &Named::Nothing
    }
}

impl Named {
    /// The labels of a call whose arguments are validated: a form with no txid
    /// after it was refused there (`src/wallet/create_args.rs`).
    pub(super) fn of(labels: &[String]) -> Self {
        let mut payments = Vec::new();
        for label in labels.iter().map(|label| normalize_label(label)) {
            if label == RECEIVED_RULE {
                return Self::Whole;
            }
            payments.extend(
                received_rule_names(&label)
                    .filter(|txid| is_txid(txid))
                    .map(str::to_string),
            );
        }
        if payments.is_empty() {
            Self::Nothing
        } else {
            Self::Payments(payments)
        }
    }

    /// Does the word cover the received payment `txid`?
    pub(super) fn covers(&self, txid: &str) -> bool {
        match self {
            Self::Nothing => false,
            Self::Whole => true,
            Self::Payments(payments) => payments.iter().any(|p| p.eq_ignore_ascii_case(txid)),
        }
    }
}

/// The SQL condition "a coin of the transaction `t` is a received coin below
/// its proof".
pub(super) const RECEIVED_BELOW_PROOF: &str = "(t.status <> 'completed' AND t.is_outgoing = 0)";

/// The txids of what is built on a coin of a received payment `r` of which
/// `which` holds, to any depth and no further than a `completed` one.
fn built_on(which: &str) -> String {
    format!("{} SELECT txid FROM stands", stands(false, which))
}

/// The walk of [`built_on`], the table `stands`: each txid once, or, with its
/// `sources`, each beside every transaction whose coin it spends.
fn stands(sources: bool, which: &str) -> String {
    let (source, of_it) = if sources {
        ("source, ", "i.source_txid, ")
    } else {
        ("", "")
    };
    format!(
        "WITH RECURSIVE stands({source}txid) AS ( \
            SELECT {of_it}i.txid FROM transactions r \
            JOIN outputs c ON c.transaction_id = r.transaction_id \
            JOIN tx_inputs i ON i.source_txid = lower(r.txid) AND i.source_vout = c.vout \
            WHERE r.is_outgoing = 0 AND r.status IN ('unproven', 'sending') AND {which} \
            UNION \
            SELECT {of_it}i.txid FROM stands s JOIN tx_inputs i ON i.source_txid = s.txid \
            WHERE NOT EXISTS (SELECT 1 FROM transactions d \
                              WHERE d.txid = s.txid AND d.status = 'completed') \
        )"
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

/// The SQL value of what is asked of the received payment `t` for the change
/// built on it ([`waits_on`]): `NULL` where its proof keeps none waiting, else
/// whether it is [`lost_or_held`].
pub(super) fn keeps_change_waiting() -> String {
    format!(
        "CASE WHEN t.status IN ('unproven', 'sending') THEN EXISTS ( \
           SELECT 1 FROM transactions r WHERE r.transaction_id = t.transaction_id AND {}) END",
        lost_or_held()
    )
}

/// Why change built on a received payment, of which [`keeps_change_waiting`]
/// says `lost`, waits for it, for an action that names no rule where the store
/// asks `least`: what [`ReceivedRule::offers`] asks of such change.
pub(super) fn waits_on(lost: Option<bool>, least: ReceivedTake) -> Option<ReceivedWait> {
    let rule = ReceivedRule {
        least,
        ..ReceivedRule::default()
    };
    match lost? {
        true => Some(ReceivedWait::BuiltOnLost),
        false => (!rule.spends_on_a_nodes_word()).then_some(ReceivedWait::Setting),
    }
}

/// Every transaction built on a received payment below its proof, beside each
/// one whose coin it spends (`source`), and the amount of the wallet's own
/// change of it that the pick would take but for the received rule, 0 where
/// there is none. Bound: the user.
/// `not_withheld` is `contested_change::leaving_out`'s clause.
pub(super) fn own_change_built_on_received(not_withheld: &str) -> String {
    format!(
        "{} SELECT s.source, s.txid, \
           (SELECT COALESCE(SUM(o.satoshis), 0) FROM transactions t \
            CROSS JOIN outputs o ON o.transaction_id = t.transaction_id \
            WHERE t.txid IN (s.txid, upper(s.txid)) AND o.user_id = +?1 AND o.basket_id IN \
                (SELECT basket_id FROM output_baskets WHERE user_id = +?1 AND name = 'default') \
              AND t.is_outgoing <> 0 AND t.status <> 'completed' \
              AND {} {not_withheld}) AS satoshis \
         FROM stands s ORDER BY s.txid",
        stands(true, "1"),
        is_free_change()
    )
}

/// Why a coin of what [`built_on_no_ground`] tells is refused by name.
const BUILT_ON_NO_GROUND: &str = "is built on a received payment that no node holds, \
     or that the proof of another transaction has beaten";

/// The rule one action is read under.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ReceivedRule<'a> {
    /// What the store asks.
    pub(super) least: ReceivedTake,
    /// What the action names of the rule.
    pub(super) named: &'a Named,
    /// A received payment is [`lost_or_held`], so what is built on one is
    /// asked of each coin: nearly every wallet holds none and pays nothing.
    pub(super) any_lost_or_held: bool,
    /// The store holds no confiscation transaction, so no coin is asked.
    pub(super) no_confiscation: bool,
}

impl<'a> ReceivedRule<'a> {
    /// The rule of an action by what it names, at the store's setting now.
    pub(super) async fn read_on(conn: &mut SqliteConnection, named: &'a Named) -> Result<Self> {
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

    /// Does the action spend any received coin from a node's word on, whichever
    /// payment it is of?
    pub(super) fn spends_on_a_nodes_word(self) -> bool {
        *self.named == Named::Whole || self.is_default()
    }

    /// Why a coin is refused by name where the word does not cover it.
    pub(super) fn not_named(self) -> &'static str {
        match self.named {
            Named::Payments(_) => "the action names underReceivedRule for other payments",
            _ => "the action does not name underReceivedRule",
        }
    }

    /// The payments the action names, as SQL's list. Each is 64 hexadecimal
    /// digits ([`Named::of`]).
    fn payments(self) -> Option<String> {
        match self.named {
            Named::Payments(payments) => Some(format!("'{}'", payments.join("','"))),
            _ => None,
        }
    }

    /// The clause "the action may be offered the coin `o` of `t`", for a query
    /// that joins the two: every coin of a `completed` transaction, the
    /// wallet's own change, and the received coins the predicate gives.
    pub(super) fn offered_clause(self) -> String {
        let on = |named| spendable_condition(named, self.no_confiscation);
        let spendable = match self.payments() {
            None => on(*self.named == Named::Whole),
            Some(payments) => {
                let named = format!("(lower(t.txid) IN ({payments}) AND {})", on(true));
                if self.is_default() {
                    format!("({named} OR {})", on(false))
                } else {
                    named
                }
            }
        };
        format!("AND {}", self.offers(&spendable))
    }

    /// The condition of [`Self::offered_clause`]; `spendable` says of a
    /// received coin below its proof that an action may reach it, and of one
    /// whose payment the action names, where it names payments.
    ///
    /// THE WORD FOR SOME PAYMENTS, at the two settings that wait for the proof:
    /// the coins of those, and the wallet's own change where every received
    /// payment below its proof that it is built on, at any depth, is one of
    /// them.
    fn offers(self, spendable: &str) -> String {
        let on_ground = if self.any_lost_or_held {
            format!("AND NOT {}", built_on_no_ground())
        } else {
            String::new()
        };
        if self.spends_on_a_nodes_word() {
            return format!("(NOT {RECEIVED_BELOW_PROOF} OR {spendable}) {on_ground}");
        }
        if let Some(payments) = self.payments() {
            return format!(
                "(t.status = 'completed' OR (t.is_outgoing = 0 AND {spendable}) \
                 OR (t.is_outgoing <> 0 AND lower(t.txid) NOT IN ({}))) {on_ground}",
                built_on(&format!("lower(r.txid) NOT IN ({payments})"))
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

    /// May the action spend a coin of `txid`, the row `transaction_id`, asked
    /// after [`super::held_receipts::refuse_unreachable`]? `Err` is why not.
    pub(super) async fn ask_on(
        self,
        conn: &mut SqliteConnection,
        transaction_id: i64,
        txid: &str,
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
        let spends = self.spends_on_a_nodes_word() || self.named.covers(txid);
        if !get::<bool>(&row, "waits")? || spends {
            return Ok(Ok(()));
        }
        let status: String = get(&row, "status")?;
        Ok(Err(format!(
            "is a received coin whose transaction is {status}, not completed; {}",
            self.not_named()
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
/// received payment `t`: [`ReceivedRule::offers`] itself, for an action whose
/// word does not cover the payment and for one whose word does (of the
/// payment's own coin the two forms of it answer the same) where each spends on
/// a node's word, asked again as it would answer were a node's word on record,
/// and for one that waits for the proof.
pub(super) fn spend_columns() -> String {
    let on_a_nodes_word = |named| ReceivedRule {
        named,
        ..ReceivedRule::default()
    };
    let (plain, named) = (
        on_a_nodes_word(&Named::Nothing),
        on_a_nodes_word(&Named::Whole),
    );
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
/// whose word does not cover the payment, and for one whose word does.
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
            &Named::Nothing,
            get(row, "plain_offered")?,
            get(row, "plain_were_it_held")?,
        ),
        spend(
            &Named::Whole,
            get(row, "named_offered")?,
            get(row, "named_were_it_held")?,
        ),
    ))
}
