//! The offering call's must-spend list (#353, bsv-wallet-cli #313): coins
//! the action spends ahead of the pick. Each is a wallet-managed change coin
//! inside the offer, the user's and unspent, under the same filters as the
//! pick (#295's managed-change clause, R1 (d)'s received rule), or the call
//! refuses it by name. A named coin is allocated as a picked coin is, so the
//! signer sees one path: storage-provided change, the wallet's derivation.

use super::allocation::{coin_script, AllocatedChangeInput, ChangePick, MANAGED_CHANGE_CLAUSE};
use crate::error::{Error, Result, StoreBusyReason};
use crate::storage::sqlx::amounts;
use crate::storage::sqlx::contested_change::withheld_change_on;
use crate::storage::sqlx::held_receipts::refuse_unreachable;
use crate::storage::sqlx::kept_script::KeptScripts;
use crate::storage::sqlx::received_rule::ReceivedRule;
use crate::storage::sqlx::stored_rows::{self, get};
use chrono::Utc;
use sqlx::sqlite::SqliteConnection;

fn refusal(index: usize, coin: impl std::fmt::Display, why: impl std::fmt::Display) -> Error {
    Error::ValidationError(format!("mustSpend[{index}]: output {coin} {why}"))
}

/// Before anything is read: every named coin inside the offer (with one),
/// and none named twice.
pub(super) fn check_listed(offer: Option<&[i64]>, must_spend: &[i64]) -> Result<()> {
    for (index, id) in must_spend.iter().enumerate() {
        if offer.is_some_and(|offer| !offer.contains(id)) {
            return Err(refusal(index, id, "is outside the offer"));
        }
        if must_spend[..index].contains(id) {
            return Err(refusal(index, id, "is named twice"));
        }
    }
    Ok(())
}

/// Takes the named coin `must_spend[index]` as `pick` says: a dry run
/// reserves it, an allocation marks it spent by `transaction_id`, after
/// `read_named_coin`'s checks.
#[allow(clippy::too_many_arguments)]
pub(super) async fn allocate_named_change_input(
    conn: &mut SqliteConnection,
    user_id: i64,
    basket_id: i64,
    transaction_id: i64,
    pick: &mut ChangePick<'_>,
    index: usize,
    output_id: i64,
    scripts: &mut KeptScripts,
) -> Result<AllocatedChangeInput> {
    let named = NamedCoin {
        index,
        output_id,
        user_id,
        basket_id,
        rule: pick.rule(),
    };
    let input = named.read(conn, scripts).await?;
    if let ChangePick::DryRun { reserved, .. } = pick {
        // Another call of this process holds it: transient, as the pick's
        // own coins held by calls in flight.
        if !reserved.try_take(output_id) {
            return Err(Error::StoreBusy {
                reason: StoreBusyReason::InFlight,
            });
        }
    } else {
        let marked = sqlx::query(
            "UPDATE outputs SET spendable = 0, spent_by = ?, updated_at = ? \
             WHERE output_id = ? AND spent_by IS NULL",
        )
        .bind(transaction_id)
        .bind(Utc::now())
        .bind(output_id)
        .execute(&mut *conn)
        .await?;
        if marked.rows_affected() == 0 {
            let outpoint = format!("{}.{}", input.txid, input.vout);
            return Err(refusal(index, outpoint, "is spent or reserved"));
        }
    }
    Ok(input)
}

/// One named coin and the rules it is read under.
struct NamedCoin<'a> {
    index: usize,
    output_id: i64,
    user_id: i64,
    basket_id: i64,
    rule: ReceivedRule<'a>,
}

impl NamedCoin<'_> {
    /// The coin's row, its parent's status and whether it is managed change
    /// of the default basket (#295's clause) that this action's received rule
    /// offers.
    fn sql(rule: ReceivedRule<'_>) -> String {
        let received = rule.offered_clause();
        format!(
            r"
            SELECT o.output_id, o.transaction_id, o.user_id, o.satoshis, o.txid, o.vout, o.locking_script,
                   o.derivation_prefix, o.derivation_suffix, o.sender_identity_key,
                   o.spendable, o.spent_by, t.status AS tx_status,
                   t.is_outgoing = 0 AS received,
                   (1 = 1 {received}) AS offered,
                   COALESCE((o.change = 1 AND o.basket_id = ? {MANAGED_CHANGE_CLAUSE}), 0) AS managed
            FROM outputs o
            JOIN transactions t ON o.transaction_id = t.transaction_id
            WHERE o.output_id = ?
            "
        )
    }

    /// Reads the coin, refusing by name one that is not this user's, not
    /// wallet-managed change of the default basket, spent or reserved, a
    /// received coin whose transaction no node holds yet, or that waits for
    /// its proof, the action not naming the rule for it (`Error::PaymentHeld`), one whose
    /// transaction is not `completed`, or change that stands on one, when the
    /// action does not name the rule for each payment under it, one whose transaction is neither `completed` nor `unproven` (nor a held
    /// receipt a node holds), or withheld change (the pick's own set).
    async fn read(
        &self,
        conn: &mut SqliteConnection,
        scripts: &mut KeptScripts,
    ) -> Result<AllocatedChangeInput> {
        let row = sqlx::query(sqlx::AssertSqlSafe(Self::sql(self.rule)))
            .bind(self.basket_id)
            .bind(self.output_id)
            .fetch_optional(&mut *conn)
            .await?;
        let index = self.index;
        let Some(row) = row else {
            return Err(refusal(index, self.output_id, "is not this user's"));
        };
        if get::<i64>(&row, "user_id")? != self.user_id {
            return Err(refusal(index, self.output_id, "is not this user's"));
        }
        let txid: String = get(&row, "txid")?;
        let vout = stored_rows::vout(&row)?;
        let outpoint = format!("{txid}.{vout}");
        if !get::<bool>(&row, "managed")? {
            return Err(refusal(index, outpoint, "is not wallet-managed change"));
        }
        let spent_by: Option<i64> = get(&row, "spent_by")?;
        if spent_by.is_some() || !get::<bool>(&row, "spendable")? {
            return Err(refusal(index, outpoint, "is spent or reserved"));
        }
        let status: String = get(&row, "tx_status")?;
        // R1 (d): the list names a coin; it does not bypass the received rule.
        // A payment merged into the wallet's own action is that action's.
        let received: bool = get(&row, "received")?;
        let below_proof = received && (status == "unproven" || status == "sending");
        let of = get(&row, "transaction_id")?;
        if below_proof {
            refuse_unreachable(conn, of, &txid, self.rule.named.covers(&txid)).await?;
        }
        if let Err(why) = self.rule.ask_on(conn, of, &txid).await? {
            return Err(refusal(index, outpoint, why));
        }
        // A coin of the wallet's own that waits, at the settings that ask it.
        let waits = !received && !self.rule.spends_on_a_nodes_word();
        if waits && !get::<bool>(&row, "offered")? {
            return Err(refusal(
                index,
                outpoint,
                format!(
                    "stands on a received coin not yet proven, its own transaction {status}, \
                     not completed; {}",
                    self.rule.not_named()
                ),
            ));
        }
        // A received payment a node holds is spent by the action that names
        // it while the host still waits for its proof (`sending`).
        if status != "completed" && status != "unproven" && !(received && status == "sending") {
            return Err(refusal(
                index,
                outpoint,
                format!("is not spendable: its transaction is {status}"),
            ));
        }
        if withheld_change_on(conn, self.user_id)
            .await?
            .contains(&self.output_id)
        {
            return Err(refusal(
                index,
                outpoint,
                "is not spendable: another action of the wallet spends an input its transaction spends, or its transaction is built on one that ended",
            ));
        }
        let satoshis =
            amounts::of_row(format_args!("mustSpend[{index}]: output {outpoint}"), &row)?;
        let locking_script: Option<Vec<u8>> = get(&row, "locking_script")?;
        Ok(AllocatedChangeInput {
            output_id: self.output_id,
            satoshis,
            txid,
            vout,
            locking_script: coin_script(conn, self.output_id, locking_script, scripts).await?,
            derivation_prefix: get(&row, "derivation_prefix")?,
            derivation_suffix: get(&row, "derivation_suffix")?,
            sender_identity_key: get(&row, "sender_identity_key")?,
            received: below_proof,
        })
    }
}
