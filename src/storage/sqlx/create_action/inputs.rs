use super::StorageSqlx;
use crate::error::{Error, Result};
use crate::storage::entities::TableOutput;
use crate::storage::sqlx::amounts;
use crate::storage::sqlx::contested_change::{Barred, WithheldOnce, WITHHELD};
use crate::storage::sqlx::held_receipts::refuse_unreachable;
use crate::storage::sqlx::kept_script::{KeptScript, KeptScripts};
use crate::storage::sqlx::received_rule::ReceivedRule;
use crate::storage::sqlx::storage_sqlx::output_from_row;
use crate::storage::sqlx::stored_rows::{counted, get, read_row};
use crate::storage::sqlx::sync::entity_names;
use crate::txid_text::BeefText;
use chrono::Utc;
use sqlx::sqlite::{SqliteConnection, SqliteRow};
use sqlx::{Row, ValueRef};

// =============================================================================
// Internal Types
// =============================================================================

/// Extended input with additional context for transaction creation.
#[derive(Debug, Clone)]
pub(super) struct ExtendedInput {
    pub(super) vin: u32,
    pub(super) txid: String,
    pub(super) vout: u32,
    pub(super) satoshis: u64,
    pub(super) locking_script: Vec<u8>,
    pub(super) unlocking_script_length: u32,
    pub(super) input_description: Option<String>,
    /// A received coin below its proof.
    pub(super) received: bool,
    /// Associated output record if this input spends a known output.
    pub(super) output: Option<TableOutput>,
}

/// Validates and extends input specifications, looking up associated outputs.
/// For external inputs not in storage, looks up source output info from the input_beef.
pub(super) async fn validate_and_extend_inputs(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    user_id: i64,
    args: &bsv_rs::wallet::CreateActionArgs,
    rule: ReceivedRule<'_>,
    scripts: &mut KeptScripts,
    withheld: &mut WithheldOnce,
) -> Result<Vec<ExtendedInput>> {
    use bsv_rs::transaction::Beef;

    let mut extended = Vec::new();
    // Parse input_beef if provided (needed for external inputs)
    let input_beef = if let Some(ref beef_bytes) = args.input_beef {
        Beef::from_binary(beef_bytes).ok()
    } else {
        None
    };

    // Asked of all their makers at once, whether or not the store holds a coin.
    let named = args.inputs.iter().flatten();
    let named = named.map(|input| input.outpoint.txid.to_string()).collect();
    let bars = withheld.bars(conn, user_id, named, input_beef.as_ref());
    let mut bars = bars.await?;

    if let Some(ref inputs) = args.inputs {
        for (i, input) in inputs.iter().enumerate() {
            let txid = input.outpoint.txid.to_string();
            let vout = input.outpoint.vout;

            // Keep nullable fields until the stored-input guards have run;
            // TableOutput represents satoshis as a required integer.
            let output_row = storage
                .find_output_row_by_outpoint(user_id, &txid, vout)
                .await?;

            // A received payment's coin, by its transaction and not by the
            // output's `purpose`: a coin kept in a basket of its own, or an
            // insertion over a row held before, is one too. Below a node's
            // word no action reaches it, nor, over an unproven parent, one that
            // does not name the rule for it.
            let mut received = false;
            if let Some(ref row) = output_row {
                let transaction_id: i64 = get(row, "transaction_id")?;
                received = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM transactions WHERE transaction_id = ? \
                     AND is_outgoing = 0 AND status IN ('unproven', 'sending'))",
                )
                .bind(transaction_id)
                .fetch_one(&mut *conn)
                .await?;
                if received {
                    refuse_unreachable(conn, transaction_id, &txid, rule.named.covers(&txid))
                        .await?;
                }
            }

            let (satoshis, locking_script, output) = if let Some(ref row) = output_row {
                let script = apply_stored_input_script(conn, row, i, &txid, vout, scripts).await?;
                let satoshis = amounts::of_row(format_args!("inputs[{i}]: {txid}.{vout}"), row)?;
                let output = read_row(row, entity_names::OUTPUT, "output_id", output_from_row)?;
                (satoshis, script, Some(output))
            } else if let Some(ref beef) = input_beef {
                // Output not in storage - look it up in the input_beef
                if let Some(beef_tx) = beef.find_txid_text(&txid) {
                    if let Some(tx) = beef_tx.tx() {
                        if let Some(out) = tx.outputs().get(vout as usize) {
                            let sats = out.satoshis.unwrap_or(0);
                            let script = out.locking_script.to_binary();
                            (sats, script, None)
                        } else {
                            return Err(Error::ValidationError(format!(
                                "inputs[{}]: output {}:{} not found in BEEF transaction",
                                i, txid, vout
                            )));
                        }
                    } else {
                        return Err(Error::ValidationError(format!(
                            "inputs[{}]: transaction {} found in BEEF but has no parsed data",
                            i, txid
                        )));
                    }
                } else {
                    return Err(Error::ValidationError(format!(
                        "inputs[{}]: output {}:{} not found in storage or input_beef",
                        i, txid, vout
                    )));
                }
            } else {
                // No beef provided and output not in storage
                return Err(Error::ValidationError(format!(
                    "inputs[{}]: output {}:{} not found in storage. Provide input_beef for external inputs.",
                    i, txid, vout
                )));
            };

            // A failed creator's output is a phantom, whatever its flag says
            // (bsv-wallet-toolbox-rs #42 point 4).
            let barred = bars.of(&txid);
            match &barred {
                Some(Barred::Ended(txid)) => {
                    let txid = txid.clone();
                    return Err(Error::FailedAncestor { txid });
                }
                Some(Barred::Spent((source, at), by)) => {
                    return Err(Error::ValidationError(format!(
                        "inputs[{i}]: output {txid}.{vout} is not spendable: the input \
                         {source}.{at} of its transaction, or of one it is built on, \
                         is spent by {by}, which is mined"
                    )));
                }
                Some(Barred::Waits) | None => {}
            }
            if let Some(ref out) = output {
                if let Err(why) = rule.ask_on(conn, out.transaction_id, &txid).await? {
                    return Err(Error::ValidationError(format!(
                        "inputs[{i}]: output {txid}.{vout} {why}"
                    )));
                }
            }
            // One spent already is refused by its own review (`update_output_spent`).
            let open = output.as_ref().is_none_or(|out| out.spendable);
            if barred.is_some() && open {
                return Err(Error::ValidationError(format!(
                    "inputs[{i}]: output {txid}.{vout} {WITHHELD}"
                )));
            }

            let unlocking_script_length = input
                .unlocking_script_length
                .or_else(|| input.unlocking_script.as_ref().map(|s| counted(s.len())))
                .ok_or_else(|| {
                    Error::ValidationError(format!(
                        "inputs[{}]: unlockingScript or unlockingScriptLength required",
                        i
                    ))
                })?;

            extended.push(ExtendedInput {
                vin: counted(i),
                txid,
                vout,
                satoshis,
                locking_script,
                unlocking_script_length,
                input_description: Some(input.input_description.clone()),
                received,
                output,
            });
        }
    }

    Ok(extended)
}

// ts-stack@edf6e03 createAction.ts:972-980: change, then stored data.
// Spendability is checked when marking inputs spent (:399-436, called at :503).
// Convert to TableOutput after checking presence.
async fn apply_stored_input_script(
    conn: &mut SqliteConnection,
    row: &SqliteRow,
    vin: usize,
    txid: &str,
    vout: u32,
    scripts: &mut KeptScripts,
) -> Result<Vec<u8>> {
    if get::<bool>(row, "change")? {
        return Err(Error::ValidationError(format!(
            "The inputs[{}] parameter must be an unmanaged input. Change outputs are managed by your wallet.",
            vin
        )));
    }
    let script = match get(row, "locking_script")? {
        Some(script) => Some(script),
        None => match scripts.read_back(conn, get(row, "output_id")?).await? {
            KeptScript::Whole(script) => Some(script),
            KeptScript::NotSigned | KeptScript::NotHeld(_) => None,
        },
    };
    // Missing, not another value than an amount: the caller names that.
    let missing = row.try_get_raw("satoshis")?.is_null();
    let Some(script) = script.filter(|_| !missing) else {
        return Err(Error::ValidationError(format!(
            "The {txid}.{vout} parameter must be output with valid lockingScript and satoshis"
        )));
    };
    Ok(script)
}

// createAction.ts:503-509: `new WERR_REVIEW_ACTIONS([{ txid: '', status:
// 'doubleSpend', competingTxs: [doubleSpendTxid], competingBeef }], [])`.
// bsv-rs's result txid is an `Option<Txid>` since 0.9.0, so the
// reference's '' is `None` here (MIGRATION-0.9 row 15). The door attaches the competing BEEF prepared by review_beef before
// the write lock; a newly observed spend rolls back and repeats that read.
fn double_spend_review(competing_txid: &str) -> Error {
    let competing_txs = hex::decode(competing_txid)
        .ok()
        .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
        .map(|txid| vec![bsv_rs::Txid::from_display_bytes(txid)]);
    Error::ReviewActions(Box::new(bsv_rs::wallet::ReviewActionsRefusal::new(vec![
        bsv_rs::wallet::ReviewActionResult {
            txid: None,
            status: bsv_rs::wallet::ReviewActionResultStatus::DoubleSpend,
            competing_txs,
            competing_beef: None,
        },
    ])))
}

// ts-stack@edf6e03 createAction.ts:399-436 re-reads known inputs before
// marking them spent. The :982 gate is disabled by default at :61, so this
// live check has no noSend exemption. A txid names a competing spend even
// when its transaction is failed; a reservation without a txid falls through.
async fn check_stored_input_spendable(
    conn: &mut SqliteConnection,
    input: &ExtendedInput,
    output_id: i64,
) -> Result<()> {
    let (spendable, spent_by): (bool, Option<i64>) =
        sqlx::query_as("SELECT spendable, spent_by FROM outputs WHERE output_id = ?")
            .bind(output_id)
            .fetch_optional(&mut *conn)
            .await?
            .ok_or_else(|| Error::Internal(format!("missing outputId {output_id}")))?;
    if let Some(spender) = spent_by {
        let competing_txid: Option<String> =
            sqlx::query_scalar("SELECT txid FROM transactions WHERE transaction_id = ?")
                .bind(spender)
                .fetch_optional(&mut *conn)
                .await?
                .flatten();
        if let Some(txid) = competing_txid.filter(|txid| !txid.is_empty()) {
            // :503-509 throws WERR_REVIEW_ACTIONS with one doubleSpend result
            // naming the competing txid (#264, ruling 18.4).
            return Err(double_spend_review(&txid));
        }
    }
    if !spendable {
        return Err(Error::ValidationError(format!(
            "The inputs[{}] parameter must be spendable output. output {}:{} appears to have been spent (spendable=false).",
            input.vin, input.txid, input.vout
        )));
    }
    Ok(())
}

/// Checks a known input's current reservation, then marks it spent.
pub(super) async fn update_output_spent(
    conn: &mut SqliteConnection,
    input: &ExtendedInput,
    spent_by: i64,
) -> Result<()> {
    let Some(output) = input.output.as_ref() else {
        return Ok(());
    };
    check_stored_input_spendable(conn, input, output.output_id).await?;
    let now = Utc::now();

    sqlx::query(
        r#"
        UPDATE outputs
        SET spendable = 0, spent_by = ?, spending_description = ?, updated_at = ?
        WHERE output_id = ?
        "#,
    )
    .bind(spent_by)
    .bind(input.input_description.as_deref())
    .bind(now)
    .bind(output.output_id)
    .execute(&mut *conn)
    .await?;

    Ok(())
}
#[cfg(test)]
#[path = "tests/inputs.rs"]
mod tests;
