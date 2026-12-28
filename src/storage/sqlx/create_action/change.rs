use super::allocation::{allocate_change_input_by, release_change_input, ChangePick};
use super::inputs::ExtendedInput;
use super::must_spend::allocate_named_change_input;
use super::outputs::ExtendedOutput;
use super::signing::caller_inputs_permit_funding;
use super::AllocatedChangeInput;
use crate::error::{Error, Result};
use crate::rng::RandomSource;
use crate::storage::entities::TableOutputBasket;
use crate::storage::fees::{
    calculate_transaction_size, fee_at_rate, DEFAULT_FEE_RATE_SAT_PER_KB,
    P2PKH_UNLOCKING_SCRIPT_LENGTH,
};
use crate::storage::sqlx::amounts;
use crate::storage::sqlx::kept_script::KeptScripts;
use crate::storage::sqlx::stored_rows::{counted, fits};
use sqlx::sqlite::SqliteConnection;

/// What a sum that cannot be held is named by.
const INPUTS: &str = "the action's inputs";
const OUTPUTS: &str = "the action's outputs";

/// P2PKH locking script length (25 bytes).
pub(super) const P2PKH_LOCKING_SCRIPT_LENGTH: u32 = 25;

/// The most change outputs one action makes, whatever its basket asks. Below
/// it they end where the action's coins do; above it the later actions make
/// the rest. A wallet signs a draft of this many by default
/// (`WalletOptions::max_change_outputs`). This crate's own bound, where it
/// differs from the reference's `generateChangeSdk.ts`.
const MOST_CHANGE_OUTPUTS: usize = 1_000;

/// A fixed input for fee calculation.
#[derive(Debug, Clone)]
pub(super) struct FixedInput {
    pub(super) satoshis: u64,
    pub(super) unlocking_script_length: u32,
}

/// A fixed output for fee calculation.
#[derive(Debug, Clone)]
pub(super) struct FixedOutput {
    pub(super) satoshis: u64,
    pub(super) locking_script_length: u32,
}

/// Parameters for change generation.
pub(super) struct GenerateChangeParams {
    pub(super) fixed_inputs: Vec<FixedInput>,
    pub(super) fixed_outputs: Vec<FixedOutput>,
    pub(super) fee_rate: u64,
    pub(super) change_initial_satoshis: u64,
    pub(super) change_first_satoshis: u64,
    pub(super) change_locking_script_length: u32,
    pub(super) change_unlocking_script_length: u32,
    pub(super) target_net_count: Option<i64>,
}

/// A count of rows or of things in memory, never below 0: the difference of
/// two is held.
fn count(things: usize) -> i64 {
    i64::try_from(things).unwrap_or(i64::MAX)
}

/// The index of the output of change after `made`, which come after the ones
/// the caller asked for.
fn next_vout(params: &GenerateChangeParams, made: &[ChangeOutput]) -> u32 {
    counted(params.fixed_outputs.len().saturating_add(made.len()))
}

/// How many coins of change are wanted beside the `held` ones by a basket that
/// asks `desired`; a count below nothing asks for none.
fn change_wanted(desired: i32, held: usize) -> i64 {
    i64::from(desired.max(0)) - count(held)
}

/// Result of change generation.
pub(super) struct GenerateChangeResult {
    pub(super) allocated_change_inputs: Vec<AllocatedChangeInput>,
    pub(super) change_outputs: Vec<ChangeOutput>,
}

/// A generated change output.
#[derive(Debug, Clone)]
pub(super) struct ChangeOutput {
    pub(super) satoshis: u64,
    #[allow(dead_code)]
    pub(super) vout: u32,
    pub(super) derivation_prefix: String,
    pub(super) derivation_suffix: String,
}

/// Fees and change for the action: the caller-complete plan, else
/// `generate_change`, the coins taken as `pick` says. Returns the change and
/// the derivation prefix of its outputs.
#[allow(clippy::too_many_arguments)]
pub(super) async fn plan_change(
    conn: &mut SqliteConnection,
    user_id: i64,
    change_basket: &TableOutputBasket,
    transaction_id: i64,
    args: &bsv_rs::wallet::CreateActionArgs,
    extended_inputs: &[ExtendedInput],
    extended_outputs: &[ExtendedOutput],
    available_change_count: usize,
    pick: &mut ChangePick<'_>,
    rng: &RandomSource,
    scripts: &mut KeptScripts,
) -> Result<(GenerateChangeResult, String)> {
    let fee_rate = DEFAULT_FEE_RATE_SAT_PER_KB;
    let minimum = change_basket.minimum_desired_utxo_value;
    let minimum: u64 = fits(
        format_args!("outputBasket {}", change_basket.basket_id),
        "minimum_desired_utxo_value",
        minimum,
    )?;

    let params = GenerateChangeParams {
        fixed_inputs: extended_inputs
            .iter()
            .map(|i| FixedInput {
                satoshis: i.satoshis,
                unlocking_script_length: i.unlocking_script_length,
            })
            .collect(),
        fixed_outputs: extended_outputs
            .iter()
            .map(|o| FixedOutput {
                satoshis: o.satoshis,
                locking_script_length: counted(o.locking_script.len()),
            })
            .collect(),
        fee_rate,
        // An output of change holds something, whatever its basket asks.
        change_initial_satoshis: std::cmp::max(1, minimum),
        change_first_satoshis: std::cmp::max(1, minimum / 4),
        change_locking_script_length: P2PKH_LOCKING_SCRIPT_LENGTH,
        change_unlocking_script_length: P2PKH_UNLOCKING_SCRIPT_LENGTH,
        target_net_count: Some(change_wanted(
            change_basket.number_of_desired_utxos,
            available_change_count,
        )),
    };

    let derivation_prefix = rng.base64(16);

    // A caller-complete transaction — every provided input already carries a full
    // unlocking script — is decided by two questions (see `caller_complete_plan`):
    //
    // 1. Is it SELF-SUFFICIENT (inputs cover outputs plus the fee the caller
    //    fixed as inputs − outputs)? Then it is byte-frozen and MUST be broadcast
    //    verbatim: no funding input, no change, no re-signing (the signer already
    //    skips inputs that carry an unlocking script). This is the b23a960 path —
    //    a SIGHASH_ALL multi-party covenant spend, an OP_PUSH_TX commit/settle —
    //    where appending anything invalidates every provided signature
    //    (consensus NULLFAIL, ARC 461) and breaks the covenant preimage.
    // 2. Otherwise, do the provided SIGNATURES permit funding? An input signed
    //    ANYONECANPAY|SINGLE (0xc3) or ANYONECANPAY|NONE (0xc2) commits only to
    //    its own input (and, for SINGLE, its same-index output) — precisely so a
    //    wallet can ADD a funding input and a change output afterwards. That is
    //    the Zanaadu V3 publish shape (one covenant input signed 0xc3, 1 sat in,
    //    1,001 sats out: the wallet pays the 1,000-sat platform fee plus the
    //    miner fee), and it is what MetaNet's TS toolbox does with it. When every
    //    provided input is such an input (or carries no signature at all), the
    //    shortfall is funded by `generate_change`, which only APPENDS: provided
    //    inputs keep their indices and order, provided outputs keep theirs, so
    //    every own-index commitment still verifies. A SIGHASH_ALL input
    //    (0x41/0x43, or ALL|ANYONECANPAY 0xc1 whose output set is sealed) can
    //    never be funded — adding an input or an output breaks it — so a
    //    shortfall there stays a hard InsufficientFunds, exactly as before.
    let caller_complete = args
        .inputs
        .as_ref()
        .map(|ins| !ins.is_empty() && ins.iter().all(|i| i.unlocking_script.is_some()))
        .unwrap_or(false);

    let change_result = if caller_complete {
        let in_sats = amounts::total(INPUTS, extended_inputs.iter().map(|i| i.satoshis))?;
        let out_sats = amounts::total(OUTPUTS, extended_outputs.iter().map(|o| o.satoshis))?;
        let fundable = caller_inputs_permit_funding(args.inputs.as_deref().unwrap_or(&[]));
        let fee_required = caller_fixed_fee_required(&params);
        let plan = caller_complete_plan(in_sats, out_sats, fee_required, fundable);
        match with_named_coins(plan, fundable, !pick.must_spend().is_empty())? {
            CallerCompletePlan::Verbatim => {
                // Inputs - outputs is the (caller-fixed) miner fee. No change.
                tracing::debug!(
                    in_sats,
                    out_sats,
                    fundable,
                    "caller-complete tx is self-sufficient — broadcasting verbatim (no funding, no change)"
                );
                GenerateChangeResult {
                    allocated_change_inputs: Vec::new(),
                    change_outputs: Vec::new(),
                }
            }
            CallerCompletePlan::Unfundable => {
                tracing::warn!(
                    in_sats,
                    out_sats,
                    "caller-complete tx has a shortfall but every provided input is signed \
                     SIGHASH_ALL (no ANYONECANPAY): the wallet cannot add a funding input \
                     without invalidating the caller's signatures"
                );
                return Err(Error::InsufficientFunds {
                    needed: out_sats,
                    available: in_sats,
                });
            }
            CallerCompletePlan::Fund => {
                tracing::debug!(
                    in_sats,
                    out_sats,
                    fee_required,
                    "caller-complete tx signed ANYONECANPAY has a shortfall — appending a funding input and change"
                );
                generate_change(
                    &mut *conn,
                    user_id,
                    change_basket.basket_id,
                    transaction_id,
                    &params,
                    &derivation_prefix,
                    pick,
                    rng,
                    scripts,
                )
                .await?
            }
        }
    } else {
        generate_change(
            &mut *conn,
            user_id,
            change_basket.basket_id,
            transaction_id,
            &params,
            &derivation_prefix,
            pick,
            rng,
            scripts,
        )
        .await?
    };

    Ok((change_result, derivation_prefix))
}

// =============================================================================
// Caller-complete funding rule
// =============================================================================

/// What `create_action` does with a caller-complete transaction (every provided
/// input already carries a full unlocking script).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CallerCompletePlan {
    /// Self-sufficient: broadcast the caller's bytes verbatim. No funding input,
    /// no change output. `inputs − outputs` is the miner fee the caller fixed.
    Verbatim,
    /// Short of funds, but every provided signature permits the wallet to append
    /// inputs and outputs: run `generate_change` to fund the shortfall (and the
    /// miner fee) and to collect change. Provided inputs and outputs keep their
    /// indices and order.
    Fund,
    /// Short of funds and at least one provided signature commits to the whole
    /// transaction: appending anything would invalidate it, so the shortfall is
    /// a hard `InsufficientFunds`.
    Unfundable,
}

/// The miner fee the wallet would require for the transaction exactly as the
/// caller provided it (its fixed inputs and outputs only, no change).
fn caller_fixed_fee_required(params: &GenerateChangeParams) -> u64 {
    let input_script_lengths: Vec<u32> = params
        .fixed_inputs
        .iter()
        .map(|i| i.unlocking_script_length)
        .collect();
    let output_script_lengths: Vec<u32> = params
        .fixed_outputs
        .iter()
        .map(|o| o.locking_script_length)
        .collect();
    let size = calculate_transaction_size(&input_script_lengths, &output_script_lengths);
    fee_at_rate(size, params.fee_rate)
}
/// Named coins (#353) are appended as funding is: only where every provided
/// signature permits it, and never dropped.
fn with_named_coins(
    plan: CallerCompletePlan,
    fundable: bool,
    named: bool,
) -> Result<CallerCompletePlan> {
    match (named, fundable) {
        (false, _) => Ok(plan),
        (true, true) => Ok(CallerCompletePlan::Fund),
        (true, false) => Err(Error::ValidationError(
            "mustSpend: a caller input is signed over the whole transaction; \
             the wallet cannot add the named coins"
                .to_string(),
        )),
    }
}

/// The rule, as a pure function.
///
/// * `fee_required` is the wallet's own fee for the transaction AS PROVIDED
///   (provided inputs and outputs only), so a fundable transaction whose surplus
///   is below it gets a funding input instead of a "fee too low" rejection.
/// * A transaction whose signatures forbid funding is self-sufficient whenever
///   inputs cover outputs: the fee is the caller's to fix, not ours to judge.
fn caller_complete_plan(
    in_sats: u64,
    out_sats: u64,
    fee_required: u64,
    fundable: bool,
) -> CallerCompletePlan {
    let covers_outputs = in_sats >= out_sats;
    let self_sufficient = covers_outputs && (!fundable || in_sats - out_sats >= fee_required);
    if self_sufficient {
        CallerCompletePlan::Verbatim
    } else if fundable {
        CallerCompletePlan::Fund
    } else {
        CallerCompletePlan::Unfundable
    }
}

// =============================================================================
// Change Generation
// =============================================================================

/// Generates change outputs and allocates change inputs to fund the transaction.
///
/// This follows the TypeScript logic:
/// 1. Create change outputs based on targetNetCount first (even if underfunded)
/// 2. Allocate inputs to fund the transaction
/// 3. If can't fund, remove change outputs one at a time
/// 4. Distribute excess to change outputs
#[allow(clippy::too_many_arguments)]
async fn generate_change(
    conn: &mut SqliteConnection,
    user_id: i64,
    basket_id: i64,
    transaction_id: i64,
    params: &GenerateChangeParams,
    derivation_prefix: &str,
    pick: &mut ChangePick<'_>,
    rng: &RandomSource,
    scripts: &mut KeptScripts,
) -> Result<GenerateChangeResult> {
    let mut allocated_inputs: Vec<AllocatedChangeInput> = Vec::new();
    let mut change_outputs: Vec<ChangeOutput> = Vec::new();

    // Calculate initial funding requirement
    let fixed_inputs = params.fixed_inputs.iter().map(|i| i.satoshis);
    let fixed_input_sats = amounts::total(INPUTS, fixed_inputs)?;
    let fixed_outputs = params.fixed_outputs.iter().map(|o| o.satoshis);
    let fixed_output_sats = amounts::total(OUTPUTS, fixed_outputs)?;

    // Helper closure to calculate current state
    let calculate_state = |alloc_inputs: &[AllocatedChangeInput],
                           change_outs: &[ChangeOutput]|
     -> Result<(u64, u64, u64, i64)> {
        let coins = alloc_inputs.iter().map(|i| i.satoshis);
        let input_sats = amounts::total(INPUTS, coins.chain([fixed_input_sats]))?;
        let change = change_outs.iter().map(|o| o.satoshis);
        let output_sats = amounts::total(OUTPUTS, change.chain([fixed_output_sats]))?;

        let input_script_lengths: Vec<u32> = params
            .fixed_inputs
            .iter()
            .map(|i| i.unlocking_script_length)
            .chain(std::iter::repeat_n(
                params.change_unlocking_script_length,
                alloc_inputs.len(),
            ))
            .collect();

        let output_script_lengths: Vec<u32> = params
            .fixed_outputs
            .iter()
            .map(|o| o.locking_script_length)
            .chain(std::iter::repeat_n(
                params.change_locking_script_length,
                change_outs.len(),
            ))
            .collect();

        let size = calculate_transaction_size(&input_script_lengths, &output_script_lengths);
        let fee_required = fee_at_rate(size, params.fee_rate);

        let fee_excess =
            i128::from(input_sats) - i128::from(output_sats) - i128::from(fee_required);
        let fee_excess = amounts::signed("what the action has over or lacks", fee_excess)?;

        Ok((input_sats, output_sats, fee_required, fee_excess))
    };

    let target_net = params.target_net_count.unwrap_or(0);
    let has_target_net_count = params.target_net_count.is_some();

    // Calculate current net change (outputs created - inputs consumed)
    let net_change_count = |outputs: &[ChangeOutput], inputs: &[AllocatedChangeInput]| -> i64 {
        count(outputs.len()) - count(inputs.len())
    };
    // Whether an action of that net change and `made` change outputs wants
    // one more.
    let wants_more = |net: i64, made: usize| {
        has_target_net_count && made < MOST_CHANGE_OUTPUTS && net < target_net
    };

    // Initial state calculation
    let (_, _, _, mut fee_excess) = calculate_state(&allocated_inputs, &change_outputs)?;

    // Step 1: Create change outputs based on targetNetCount first
    // "If we'd like to have more change outputs create them now.
    //  They may be removed if it turns out we can't fund them."
    while wants_more(
        net_change_count(&change_outputs, &allocated_inputs),
        change_outputs.len(),
    ) || (change_outputs.is_empty() && fee_excess > 0)
    {
        let satoshis = if change_outputs.is_empty() {
            params.change_first_satoshis
        } else {
            params.change_initial_satoshis
        };

        change_outputs.push(ChangeOutput {
            satoshis,
            vout: next_vout(params, &change_outputs),
            derivation_prefix: derivation_prefix.to_string(),
            derivation_suffix: rng.base64(16),
        });

        // Recalculate fee_excess with new output
        let (_, _, _, new_excess) = calculate_state(&allocated_inputs, &change_outputs)?;
        fee_excess = new_excess;
    }

    // Step 2: Fund the transaction (starvation loop with funding loop)
    // This is the outer "for (;;)" loop in TypeScript
    #[allow(clippy::never_loop)]
    loop {
        // Release all allocated inputs (TypeScript: releaseAllocatedChangeInputs)
        for input in allocated_inputs.drain(..) {
            release_change_input(&mut *conn, input.output_id, pick).await?;
        }

        // Recalculate after releasing
        let (_, _, _, initial_excess) = calculate_state(&allocated_inputs, &change_outputs)?;
        fee_excess = initial_excess;

        // Funding loop: add one change input at a time, the coins the
        // action must spend ahead of the pick (#353), each counted as a picked coin;
        // then the pick while the action is short. With no list this is
        // the reference's `while fee_excess < 0`.
        let mut named = pick.must_spend().iter().enumerate();
        loop {
            // Check if we should add an output to balance a new input
            let add_output = wants_more(
                net_change_count(&change_outputs, &allocated_inputs) - 1,
                change_outputs.len(),
            );

            let allocated = if let Some((index, output_id)) = named.next() {
                Some(
                    allocate_named_change_input(
                        &mut *conn,
                        user_id,
                        basket_id,
                        transaction_id,
                        pick,
                        index,
                        *output_id,
                        scripts,
                    )
                    .await?,
                )
            } else if fee_excess < 0 {
                let extra_for_output = if add_output {
                    params.change_initial_satoshis
                } else {
                    0
                };
                let target_sats = amounts::total(
                    "what the action lacks and its next change",
                    [
                        fee_excess.unsigned_abs(),
                        extra_for_output,
                        extra_for_output,
                    ],
                )?;

                allocate_change_input_by(
                    &mut *conn,
                    user_id,
                    basket_id,
                    transaction_id,
                    target_sats,
                    pick,
                    scripts,
                )
                .await?
            } else {
                break;
            };

            if let Some(input) = allocated {
                allocated_inputs.push(input);
                let (_, _, _, new_excess) = calculate_state(&allocated_inputs, &change_outputs)?;
                fee_excess = new_excess;

                // If we have excess and should add output (or need at least one)
                if fee_excess > 0 && (add_output || change_outputs.is_empty()) {
                    let satoshis = std::cmp::min(
                        fee_excess.unsigned_abs(),
                        if change_outputs.is_empty() {
                            params.change_first_satoshis
                        } else {
                            params.change_initial_satoshis
                        },
                    );
                    change_outputs.push(ChangeOutput {
                        satoshis,
                        vout: next_vout(params, &change_outputs),
                        derivation_prefix: derivation_prefix.to_string(),
                        derivation_suffix: rng.base64(16),
                    });
                    let (_, _, _, new_excess) =
                        calculate_state(&allocated_inputs, &change_outputs)?;
                    fee_excess = new_excess;
                }
            } else {
                // No more change inputs available
                break;
            }
        }

        // Check if we're done (balanced/overbalanced or impossible)
        if fee_excess >= 0 || change_outputs.is_empty() {
            break;
        }

        // Remove change outputs one at a time (starvation)
        while !change_outputs.is_empty() && fee_excess < 0 {
            change_outputs.pop();
            let (_, _, _, new_excess) = calculate_state(&allocated_inputs, &change_outputs)?;
            fee_excess = new_excess;
        }

        if fee_excess < 0 {
            // Not enough available funding even with no change outputs
            break;
        }

        // Starvation removed all desired change outputs but we have excess sats.
        // Try to create a single change output to capture the excess instead of
        // donating it all to miners. The change output itself costs extra bytes,
        // so verify we still have a positive excess after adding it.
        if change_outputs.is_empty() && fee_excess > 0 {
            change_outputs.push(ChangeOutput {
                satoshis: 1, // Minimum; Step 3 will distribute the real excess
                vout: next_vout(params, &[]),
                derivation_prefix: derivation_prefix.to_string(),
                derivation_suffix: rng.base64(16),
            });
            let (_, _, _, new_excess) = calculate_state(&allocated_inputs, &change_outputs)?;
            if new_excess >= 0 {
                fee_excess = new_excess;
            } else {
                // Can't afford a change output; excess goes to miners
                change_outputs.pop();
            }
        }

        break;
    }

    // Check if we still can't fund the transaction
    if fee_excess < 0 {
        let (input_sats, output_sats, fee_required, _) =
            calculate_state(&allocated_inputs, &change_outputs)?;

        return Err(Error::InsufficientFunds {
            needed: amounts::total("the outputs and the fee", [output_sats, fee_required])?,
            available: input_sats,
        });
    }

    // Step 3: Distribute excess fee across change outputs. The outputs, the
    // fee and the excess are the inputs' total, so no output passes it.
    let mut excess = fee_excess.unsigned_abs();
    while !change_outputs.is_empty() && excess > 0 {
        if change_outputs.len() == 1 {
            // Give all excess to the single change output
            change_outputs[0].satoshis += excess;
            excess = 0;
        } else if change_outputs[0].satoshis < params.change_initial_satoshis {
            // Fill first output up to initial amount
            let add = std::cmp::min(
                excess,
                params.change_initial_satoshis - change_outputs[0].satoshis,
            );
            change_outputs[0].satoshis += add;
            excess -= add;
        } else {
            // Distribute randomly (simplified: just add to first output)
            let add = std::cmp::max(1, excess / 2);
            change_outputs[0].satoshis += add;
            excess -= add;
        }
    }

    Ok(GenerateChangeResult {
        allocated_change_inputs: allocated_inputs,
        change_outputs,
    })
}
#[cfg(test)]
#[path = "tests/change.rs"]
mod tests;

#[cfg(test)]
#[path = "tests/sums.rs"]
mod sums_tests;
