//! Create Action Implementation
//!
//! This module contains the full implementation of the `create_action` method
//! for the `StorageSqlx` wallet storage backend.

mod allocation;
mod beef;
mod beef_graph;
mod beef_storage;
mod beef_walk;
mod broadcast;
mod change;
mod change_coins;
mod gathered;
mod inputs;
mod must_spend;
mod outputs;
mod own_word;
mod proof_asks;
mod review_beef;
mod signing;
mod tracker;
mod validation;

use crate::error::{Error, Result, StoreBusyReason};
use crate::storage::entities::TableOutputBasket;
use crate::storage::fees::P2PKH_UNLOCKING_SCRIPT_LENGTH;
use crate::storage::traits::{
    CreateActionDone, CreateActionDoor, DoorProcessed, DoorRefusal, SignAndProcess,
    StorageCreateActionResult, StorageCreateTransactionInput, StorageCreateTransactionOutput,
    StorageProcessActionArgs, StorageProvidedBy, WalletStorageReader,
};
use bsv_rs::transaction::ChainTracker;
use chrono::Utc;

use super::kept_script::KeptScripts;
use super::received_rule::{ReceivedRule, RECEIVED_RULE};
use super::stored_rows::counted;
use super::{amounts, beef_verification, proof_root_checks, StorageSqlx};
#[cfg(test)]
use beef::build_input_beef;
use beef::{assemble_input_beef, caller_roots_tracker, AssemblyTrackers, CallerWord};
use change::plan_change;
use inputs::{update_output_spent, validate_and_extend_inputs};
use outputs::{
    create_transaction_record, find_or_insert_output_tag, find_or_insert_output_tag_map,
    find_or_insert_tx_label, find_or_insert_tx_label_map, get_transaction_reference, insert_output,
    update_transaction_satoshis, validate_and_extend_outputs,
};
use tracker::{confirm_caller_beef_roots, CachedTracker, TrackerAnswers};
use validation::validate_create_action_args;

#[cfg(feature = "bench-support")]
pub(crate) use allocation::benchmark_allocate_change_input;
pub(super) use allocation::*;
pub(crate) use allocation::{InFlightPicks, PickReservation};
pub(super) use beef_graph::*;
pub(super) use beef_storage::*;
pub(super) use beef_walk::*;
pub(super) use broadcast::rebuild_beef_for_broadcast;
pub(super) use outputs::{find_or_insert_output_basket, record_received_rule};
pub(super) use own_word::{judge_own_tx, own_word_tip, OwnTip};
pub(crate) use proof_asks::ProofAsks;

#[cfg(test)]
use super::{internalize_action, reorg_tests, sibling_bump_tests};
#[cfg(test)]
use bsv_rs::transaction::{Beef, MerklePath};
#[cfg(test)]
use inputs::ExtendedInput;
#[cfg(test)]
use std::collections::HashSet;
#[cfg(test)]
#[path = "tests/support.rs"]
mod test_support;
#[cfg(test)]
use test_support::{
    backdate_tx, beef_txids, build_test_beef_with_bump, caller_complete_storage, covenant_input,
    create_spending_tx, fake_der_signature, l2_23_args, l2_23_assembly, l2_23_input, l2_23_storage,
    linked_in_memory_entry, p2pkh_output, p2pkh_unlock, seed_change_output,
    seed_change_output_with_status, seed_custom_output, seed_proven_chain_tx, seed_proven_tx,
    seed_raw_tx, seed_tagged_change_output, seed_true_change_output, seed_tx_with_input_beef,
    seed_unproven_tx, synth_bump, synth_chain, txid_of,
};

// =============================================================================
// Main Implementation
// =============================================================================

/// Internal implementation of create_action.
///
/// # Arguments
/// * `storage` - The storage backend
/// * `chain_tracker` - Optional chain tracker for BEEF verification. If None, skips verification.
/// * `user_id` - The user ID
/// * `args` - The create action arguments
///
/// The door is one step (bsv-wallet-cli #44; the stack's wallet machine,
/// `Wallet.lean`: ok or refused, and on a refusal the action writes nothing;
/// the pre-check's evidence steps, a root-check record, a demotion of a
/// refuted proof and the default basket, may be written first). Before the
/// write lock, on a reader: the caller's `inputBEEF` roots are read against
/// the tracker, the change coins are picked as the allocation would pick them
/// (marking nothing), and the BEEF those coins need is assembled once so that
/// every stored proof's root is read against the tracker (stillConfirmed).
/// Then, under one `BEGIN IMMEDIATE` transaction: the action is written, the
/// allocation takes only pre-checked coins, and the BEEF is assembled from
/// stored bytes with the tracker's answers already in hand: no service and no
/// tracker is awaited under the lock. A coin taken meanwhile, or a root the
/// pre-check did not read, rolls the transaction back (nothing written) and
/// the pre-check runs once more; the second time a coin taken refuses
/// `StoreBusy` (`MovedUnderUs`): the latest pre-check covered the action,
/// so the refusal is transient, never `InsufficientFunds`; a root unread the
/// second time refuses `ServiceError` naming its height (the header service
/// was not read for it; the store did not move). The coins a
/// pre-check picks are reserved in this process until the call returns
/// (`PickReservation`), so concurrent calls here never pick the same coin;
/// the re-check is for another process's writes. No provider is asked: an
/// ancestor this wallet does not store is a refusal naming it.
///
/// Note: Change outputs are created with empty locking scripts. The locking scripts
/// are derived during transaction signing and stored via process_action when the
/// signed transaction is processed.
pub async fn create_action_internal(
    storage: &StorageSqlx,
    chain_tracker: Option<&dyn ChainTracker>,
    user_id: i64,
    args: bsv_rs::wallet::CreateActionArgs,
) -> Result<StorageCreateActionResult> {
    create_action_at_door_internal(
        storage,
        chain_tracker,
        user_id,
        args,
        CreateActionDoor::default(),
    )
    .await
    .map(|done| done.created)
    .map_err(DoorRefusal::into_error)
}

/// `create_action_internal` with the door's `sign_and_process`: the template
/// is signed by the caller's signer (local CPU, nothing awaited) and
/// processAction's writes (the signed raw tx, the status, the
/// `proven_tx_reqs` row) are made inside the create step's own
/// `BEGIN IMMEDIATE` transaction, committed once with the action's rows
/// (bsv-wallet-cli #44). A busy can arise only at the writer's acquire, at
/// `BEGIN` or at the commit, and every refusal rolls the whole step back:
/// nothing of the action is ever written half. The caller broadcasts after.
pub async fn create_action_at_door_internal(
    storage: &StorageSqlx,
    chain_tracker: Option<&dyn ChainTracker>,
    user_id: i64,
    args: bsv_rs::wallet::CreateActionArgs,
    door_with: CreateActionDoor<'_>,
) -> std::result::Result<CreateActionDone, DoorRefusal> {
    // Step 1: Validate all inputs
    validate_create_action_args(&args)?;
    must_spend::check_listed(door_with.offer, door_with.must_spend)?;

    // Step 2: Get or create default output basket
    // NOTE: This uses its own pool connection (known limitation for first pass).
    let change_basket = storage.find_or_create_default_basket(user_id).await?;

    // With no caller tracker the walk reads stored proofs against the
    // storage's own, and the assembled roots are not verified.
    let storage_tracker = match chain_tracker {
        Some(_) => None,
        None => storage.get_chain_tracker().await,
    };
    // The caller's unproven transactions are judged under the node's word in
    // the pre-check (#426): the tip from the caller's tracker, else the
    // storage's own, else its services' header service, as internalize's.
    let network = storage.get_settings().chain;
    let services = storage.get_services().ok();
    // The caller's inputBEEF proofs are facts independent of this action:
    // their roots are read here, before the write lock (as the reference's
    // `validateRequiredInputs` does, before any allocation), against the
    // pre-check's tracker (#511); a refused root is refused before any pick.
    let caller = chain_tracker.or(storage_tracker.as_deref());
    let input_beef = args.input_beef.as_deref();
    let roots_tracker = caller_roots_tracker(caller, services.as_deref(), input_beef).await?;
    let answers = TrackerAnswers::confirmed(
        confirm_caller_beef_roots(roots_tracker, args.input_beef.as_deref()).await?,
    );
    // The tip the wallet's own signed transaction is judged at (#450), read
    // before the write lock; the word itself awaits nothing.
    let own_tip = match door_with.sign_and_process {
        Some(_) => {
            own_word_tip(
                chain_tracker.or(storage_tracker.as_deref()),
                services.clone(),
            )
            .await?
        }
        None => None,
    };
    let door = Door {
        storage,
        word: CallerWord {
            tracker: chain_tracker.or(storage_tracker.as_deref()),
            services: services.clone(),
            network: &network,
            verifier: storage.script_verifier(),
        },
        own_tip,
        verify_roots: chain_tracker.is_some(),
        roots_tracker,
        reads_proofs: chain_tracker.is_some() || storage_tracker.is_some(),
        answers: &answers,
        user_id,
        args: &args,
        change_basket: &change_basket,
        then: door_with.sign_and_process.as_ref(),
        offer: door_with.offer,
        must_spend: door_with.must_spend,
    };

    // This call's pre-check picks, reserved until it returns (review 2 F1):
    // a concurrent call of this process never pre-checks the same coin.
    let mut reserved = PickReservation::new(storage.in_flight_picks().clone());
    // The scripts read back for this call, the pre-check's and the step's.
    let mut scripts = KeptScripts::default();
    let mut again = None;
    loop {
        let seen = storage.records_at();
        let prechecked = door
            .precheck(
                chain_tracker,
                storage_tracker.as_deref(),
                &mut reserved,
                &mut scripts,
            )
            .await;
        let prechecked = match prechecked {
            Ok(prechecked) => prechecked,
            Err(refusal) => {
                // Refused for its coins while records are owed, which its step
                // would write: they are written, and what they say is met.
                let for_its_coins = matches!(
                    refusal,
                    Error::FailedAncestor { .. }
                        | Error::InsufficientFunds { .. }
                        | Error::StoreBusy {
                            reason: StoreBusyReason::InFlight
                        }
                );
                if for_its_coins && matches!(storage.record_what_was_left().await, Ok(true)) {
                    continue;
                }
                return Err(refusal.into());
            }
        };
        let mut reviews = review_beef::PreparedReviews::read(storage, user_id, &args).await?;
        let step = match door.step(&prechecked, seen, &mut scripts).await {
            Err(DoorRefusal::Create(Error::ReviewActions(mut refusal))) => {
                if reviews.attach(&mut refusal)? {
                    return Err(DoorRefusal::Create(Error::ReviewActions(refusal)));
                }
                Step::Again(Again::CompetingSpend)
            }
            result => result?,
        };
        match step {
            Step::Done(result) => return Ok(*result),
            Step::Recorded => {}
            Step::Again(why) => {
                if again.is_some() {
                    return Err(DoorRefusal::Create(match why {
                        // A root the header service was not read for before
                        // the lock, twice: the store did not move, the header
                        // service's answer is missing. A service refusal,
                        // naming the height, never StoreBusy.
                        Again::NotPrechecked { height, root } => Error::ServiceError(format!(
                            "the header service was not read for the merkle root {root} at height {height} before the write lock, twice; nothing written"
                        )),
                        // The latest pre-check covered the action and the
                        // store moved under it again: transient, never a
                        // shortfall.
                        Again::Uncovered(_) | Again::CompetingSpend => Error::StoreBusy {
                            reason: StoreBusyReason::MovedUnderUs,
                        },
                    }));
                }
                tracing::info!(
                    reason = %why,
                    marker = "create_action_precheck_again",
                    "create_action: the store moved between the pre-check and the write lock; nothing written, checking once more"
                );
                again = Some(why);
            }
        }
    }
}

/// One `createAction` call's door: its arguments and the tracker answers
/// gathered before the write lock.
struct Door<'a> {
    storage: &'a StorageSqlx,
    /// The node's word for the caller's `inputBEEF`, judged in the pre-check.
    word: CallerWord<'a>,
    /// The tip the signed transaction is judged at (#450); `None` without
    /// a sign step or a header source.
    own_tip: Option<OwnTip>,
    /// The caller passed a tracker: the assembled BEEF's roots are verified.
    verify_roots: bool,
    /// The caller's own roots' tracker (#511, `caller_roots_tracker`).
    roots_tracker: Option<&'a dyn ChainTracker>,
    /// A tracker (the caller's, else the storage's own) reads stored proofs.
    reads_proofs: bool,
    answers: &'a TrackerAnswers,
    user_id: i64,
    args: &'a bsv_rs::wallet::CreateActionArgs,
    change_basket: &'a TableOutputBasket,
    /// Sign and process in the step's own transaction.
    then: Option<&'a SignAndProcess<'a>>,
    /// The host's offered change coins: nothing outside them is picked.
    offer: Option<&'a [i64]>,
    /// The offered coins the action must spend, ahead of the pick (#353).
    must_spend: &'a [i64],
}

/// What the write-locked step did.
enum Step {
    /// Committed: the response.
    Done(Box<CreateActionDone>),
    /// Rolled back, nothing written: the pre-check must run again.
    Again(Again),
    /// What an opening left owed was recorded since the pre-check, by this
    /// call or by another, and of the action nothing is written: the pre-check
    /// runs again and meets the records. It is not the store moving under the
    /// action, for which it runs again once.
    Recorded,
}

/// Why the write-locked step rolled back.
enum Again {
    /// The pre-checked coins no longer cover the action (one was taken
    /// meanwhile, by another process): the allocation's own shortfall.
    Uncovered(Error),
    /// The assembly needed a root the pre-check did not read (a proof
    /// stored meanwhile).
    NotPrechecked { height: u32, root: String },
    /// An input acquired a competing spend after the review data was read.
    CompetingSpend,
}

impl std::fmt::Display for Again {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Again::Uncovered(e) => write!(f, "the pre-checked coins were taken: {e}"),
            Again::CompetingSpend => {
                f.write_str("a competing spend was not read before the write lock")
            }
            Again::NotPrechecked { height, root } => write!(
                f,
                "the merkle root {root} at height {height} was not read before the write lock"
            ),
        }
    }
}

impl Door<'_> {
    /// The received-coin rule (R1 (d)) this action is read under: the store's
    /// setting, and whether the action names the rule, its label read as every
    /// label is stored (#437).
    async fn received_rule(&self, conn: &mut sqlx::SqliteConnection) -> Result<ReceivedRule> {
        let mut labels = self.args.labels.iter().flatten();
        let named = labels.any(|label| super::label::normalize_label(label) == RECEIVED_RULE);
        ReceivedRule::read_on(conn, named).await
    }

    fn options(&self) -> Option<&bsv_rs::wallet::CreateActionOptions> {
        self.args.options.as_ref()
    }

    fn return_txid_only(&self) -> bool {
        self.options()
            .and_then(|o| o.return_txid_only)
            .unwrap_or(false)
    }

    fn known_txids(&self) -> Vec<String> {
        self.options()
            .and_then(|o| o.known_txids.as_ref())
            .map(|txids| txids.iter().map(bsv_rs::Txid::to_string).collect())
            .unwrap_or_default()
    }

    fn trust_self(&self) -> bool {
        self.options().and_then(|o| o.trust_self) == Some(bsv_rs::wallet::TrustSelf::Known)
    }

    /// The door's one step, under one `BEGIN IMMEDIATE` transaction: the
    /// action's rows, the allocation from the `prechecked` coins only (read at
    /// `seen`, `StorageSqlx::records_at`), and
    /// the BEEF from stored bytes, the tracker answered from the pre-check's
    /// answers, and, with `then`, the signing and processAction's writes.
    /// Nothing but the database is awaited while the lock is held.
    /// Every error, and every `Again`, drops the transaction: rolled back,
    /// nothing written.
    async fn step(
        &self,
        prechecked: &Prechecked,
        seen: u64,
        scripts: &mut KeptScripts,
    ) -> std::result::Result<Step, DoorRefusal> {
        let user_id = self.user_id;
        let args = self.args;
        let change_basket = self.change_basket;
        let is_no_send = self.options().and_then(|o| o.no_send).unwrap_or(false);
        // The coins the allocation may take: the pre-checked ones, within
        // the host's offer.
        let allowed: Vec<i64> = prechecked
            .coins
            .iter()
            .copied()
            .filter(|id| self.offer.is_none_or(|offer| offer.contains(id)))
            .collect();

        // `BEGIN IMMEDIATE` on the writer (bsv-wallet-cli #44). If the
        // function returns an error (via `?`), `tx` is dropped and sqlx
        // rolls back.
        let Some(mut tx) = self.storage.write_tx_to_pick(seen).await? else {
            return Ok(Step::Recorded);
        };

        let mut withheld = super::contested_change::WithheldOnce::default();

        // Step 3: Process caller-provided outputs
        let extended_outputs = validate_and_extend_outputs(args)?;

        // Step 4: Process caller-provided inputs
        let rule = self.received_rule(&mut tx).await?;
        let extended_inputs = validate_and_extend_inputs(
            self.storage,
            &mut tx,
            user_id,
            args,
            rule,
            scripts,
            &mut withheld,
        )
        .await?;

        // Step 5: Count available change outputs for targeting
        let available_change_count = count_change_inputs_under_rule(
            &mut tx,
            user_id,
            change_basket.basket_id,
            rule,
            &mut withheld,
            &prechecked.over_failed,
        )
        .await?;

        // Step 6: Create transaction record in DB
        let transaction_id =
            create_transaction_record(&mut tx, user_id, args, &self.storage.rng).await?;

        // Step 7: Create transaction labels
        if let Some(ref labels) = args.labels {
            for label in labels {
                let tx_label = find_or_insert_tx_label(&mut tx, user_id, label).await?;
                find_or_insert_tx_label_map(&mut tx, transaction_id, tx_label.label_id).await?;
            }
        }

        // Step 8: Calculate fees and generate change, from the pre-checked
        // coins only. A shortfall here is a coin taken since the pre-check
        // (which funded the same action from the same coins).
        let (change_result, derivation_prefix) = match plan_change(
            &mut tx,
            user_id,
            change_basket,
            transaction_id,
            args,
            &extended_inputs,
            &extended_outputs,
            available_change_count,
            &mut ChangePick::Within {
                allowed: &allowed,
                rule,
                must_spend: self.must_spend,
            },
            &self.storage.rng,
            scripts,
            &mut withheld,
        )
        .await
        {
            Ok(planned) => planned,
            Err(e @ Error::InsufficientFunds { .. }) => {
                return Ok(Step::Again(Again::Uncovered(e)))
            }
            Err(e) => return Err(e.into()),
        };

        // Step 9: Re-read each known input under the write lock, refuse an
        // existing spend, then reserve it (ts-stack@edf6e03 createAction.ts:399-436).
        let mut outside = Vec::new();
        for input in &extended_inputs {
            update_output_spent(&mut tx, input, transaction_id).await?;
            if input.output.is_none() {
                let coin = (input.txid.to_ascii_lowercase(), input.vout);
                outside.push(coin);
            }
            // A coin from outside has no row to mark: where the action is not
            // signed in this write, whose bytes would say it, the action is
            // recorded as naming it.
            if input.output.is_none() && self.then.is_none() {
                super::spends::record_named_on(&mut tx, transaction_id, &input.txid, input.vout)
                    .await?;
            }
        }
        withheld
            .built_on(&mut tx, user_id, transaction_id, &outside)
            .await?;
        let now = Utc::now();
        super::contested_change::record_started_on(&mut tx, user_id, transaction_id, outside, now)
            .await?;

        // The record: an action given a received coin below its proof carries
        // the rule's label, whether or not its caller named it.
        let mut picked = change_result.allocated_change_inputs.iter();
        if picked.any(|i| i.received) || extended_inputs.iter().any(|i| i.received) {
            record_received_rule(&mut tx, user_id, transaction_id).await?;
        }

        // Step 10: Calculate net satoshis (change received - change spent)
        let received = change_result.change_outputs.iter().map(|o| o.satoshis);
        let received = amounts::total("the change outputs", received)?;
        let coins = change_result.allocated_change_inputs.iter();
        let spent = amounts::total("the coins picked", coins.map(|i| i.satoshis))?;
        let satoshis = amounts::less(received, [spent]);
        let satoshis = amounts::signed("the change less the coins picked", satoshis)?;

        // Update transaction with calculated satoshis
        update_transaction_satoshis(&mut tx, transaction_id, satoshis).await?;

        // Step 11: Create output records
        let mut result_outputs = Vec::new();
        let mut change_vouts = Vec::new();

        // First, handle user-specified outputs
        for xo in &extended_outputs {
            let basket_id = if let Some(ref basket_name) = xo.basket {
                let basket = find_or_insert_output_basket(&mut tx, user_id, basket_name).await?;
                Some(basket.basket_id)
            } else {
                None
            };

            let output_id = insert_output(
                &mut tx,
                user_id,
                transaction_id,
                basket_id,
                xo.vout,
                amounts::signed("an output", xo.satoshis)?,
                &xo.locking_script,
                &xo.output_description,
                &xo.provided_by,
                xo.purpose.as_deref().unwrap_or(""),
                xo.custom_instructions.as_deref(),
                None, // derivation_prefix for user outputs
                xo.derivation_suffix.as_deref(),
                false, // not change
                // spendable = true is CORRECT and INTENTIONAL — do NOT "fix" it.
                // createAction records every output it builds, INCLUDING payments to
                // third parties, with spendable = true. This matches the reference
                // (ts-stack wallet-toolbox createAction.ts makeDefaultOutput defaults
                // spendable: true; the user-output branch does not override it).
                // `spendable = true` does NOT mean "this wallet can spend it" —
                // that is gated by the BASKET (coin selection is basket-scoped;
                // a basket_id = NULL payment is never selected). A usable balance is
                // Σ spendable in the change/default basket, never SUM(spendable=1).
                // See docs/reading-a-balance.md (bsv-wallet-cli). Changing this to a
                // basket-conditional would DIVERGE from the reference — a parity bug.
                true, // spendable (see the note above before touching this)
            )
            .await?;

            // Create tag associations
            for tag in &xo.tags {
                let output_tag = find_or_insert_output_tag(&mut tx, user_id, tag).await?;
                find_or_insert_output_tag_map(&mut tx, output_id, output_tag.tag_id).await?;
            }

            result_outputs.push(StorageCreateTransactionOutput {
                vout: xo.vout,
                satoshis: xo.satoshis,
                locking_script: hex::encode(&xo.locking_script),
                provided_by: xo.provided_by,
                purpose: xo.purpose.clone(),
                derivation_suffix: xo.derivation_suffix.clone(),
                basket: xo.basket.clone(),
                tags: xo.tags.clone(),
                output_description: Some(xo.output_description.clone()),
                custom_instructions: xo.custom_instructions.clone(),
            });
        }

        // Then, handle change outputs
        // Note: Change outputs are created with empty locking scripts here.
        // The locking scripts are derived during transaction signing and stored
        // in process_action when the signed transaction is processed.
        let vouts = counted(extended_outputs.len())..;
        for (vout, co) in vouts.zip(&change_result.change_outputs) {
            let _output_id = insert_output(
                &mut tx,
                user_id,
                transaction_id,
                Some(change_basket.basket_id),
                vout,
                amounts::signed("a change output", co.satoshis)?,
                &[], // Locking script stored in process_action after signing
                "",
                &StorageProvidedBy::Storage,
                "change",
                None,
                Some(&co.derivation_prefix),
                Some(&co.derivation_suffix),
                true,  // is change
                false, // not spendable until confirmed
            )
            .await?;

            change_vouts.push(vout);

            result_outputs.push(StorageCreateTransactionOutput {
                vout,
                satoshis: co.satoshis,
                locking_script: String::new(), // Filled in by process_action
                provided_by: StorageProvidedBy::Storage,
                purpose: Some("change".to_string()),
                derivation_suffix: Some(co.derivation_suffix.clone()),
                basket: Some("default".to_string()),
                tags: vec![],
                output_description: None,
                custom_instructions: None,
            });
        }

        // Step 12: Build result inputs
        let mut result_inputs = Vec::new();

        // First, user-specified inputs
        for xi in &extended_inputs {
            let (provided_by, d_prefix, d_suffix, sender_identity_key, input_type) =
                if let Some(ref output) = xi.output {
                    let pb = if output.change {
                        StorageProvidedBy::YouAndStorage
                    } else {
                        StorageProvidedBy::You
                    };
                    (
                        pb,
                        output.derivation_prefix.clone(),
                        output.derivation_suffix.clone(),
                        output.sender_identity_key.clone(),
                        output.output_type.clone(),
                    )
                } else {
                    (
                        StorageProvidedBy::You,
                        None,
                        None,
                        None,
                        "custom".to_string(),
                    )
                };

            result_inputs.push(StorageCreateTransactionInput {
                vin: xi.vin,
                source_txid: xi.txid.clone(),
                source_vout: xi.vout,
                source_satoshis: xi.satoshis,
                source_locking_script: hex::encode(&xi.locking_script),
                source_transaction: None,
                unlocking_script_length: xi.unlocking_script_length,
                provided_by,
                input_type,
                spending_description: xi.input_description.clone(),
                derivation_prefix: d_prefix,
                derivation_suffix: d_suffix,
                sender_identity_key,
            });
        }

        // Then, allocated change inputs
        let vins = counted(extended_inputs.len())..;
        for (vin, aci) in vins.zip(&change_result.allocated_change_inputs) {
            result_inputs.push(StorageCreateTransactionInput {
                vin,
                source_txid: aci.txid.clone(),
                source_vout: aci.vout,
                source_satoshis: aci.satoshis,
                source_locking_script: hex::encode(&aci.locking_script),
                source_transaction: None,
                unlocking_script_length: P2PKH_UNLOCKING_SCRIPT_LENGTH,
                provided_by: StorageProvidedBy::Storage,
                input_type: "P2PKH".to_string(),
                spending_description: None,
                derivation_prefix: aci.derivation_prefix.clone(),
                derivation_suffix: aci.derivation_suffix.clone(),
                sender_identity_key: aci.sender_identity_key.clone(),
            });
        }

        // Get the transaction reference
        let reference = get_transaction_reference(&mut tx, transaction_id).await?;

        // Build input BEEF containing all input transactions with their
        // merkle proofs, from stored bytes, on this transaction's
        // connection; the tracker answers from the pre-check, and the walk
        // writes nothing (its read checks were recorded by the pre-check).
        let cached = CachedTracker::new(self.answers);
        let tracker = Some(&cached as &dyn ChainTracker);
        let (verify, read_check) = match (self.verify_roots, self.reads_proofs) {
            (true, _) => (tracker, None),
            (false, true) => (None, tracker),
            (false, false) => (None, None),
        };
        let trackers = AssemblyTrackers {
            verify,
            read_check,
            roots: self.roots_tracker.and(tracker),
        };
        let built = assemble_input_beef(
            &mut tx,
            None,
            trackers,
            &extended_inputs,
            &change_result.allocated_change_inputs,
            args.input_beef.as_deref(),
            &[],
            self.trust_self(),
        )
        .await;
        if let Some((height, root)) = cached.missed() {
            return Ok(Step::Again(Again::NotPrechecked { height, root }));
        }
        // Untrimmed: the store and the signing check read every source the
        // caller supplied whatever the caller asks back; `knownTxids` trims
        // the caller's copy alone, and `returnTXIDOnly` returns none (#463).
        let assembled = built?;
        let input_beef = match &assembled {
            Some(_) if self.return_txid_only() => None,
            Some(bytes) => Some(trim_known_txids(bytes, &self.known_txids())?),
            None => None,
        };

        // Store input_beef in the transaction record (required for process_action)
        // This matches the TypeScript behavior which stores inputBEEF at transaction creation
        if let Some(ref beef_bytes) = assembled {
            sqlx::query(
                "UPDATE transactions SET input_beef = ?, updated_at = ? WHERE transaction_id = ?",
            )
            .bind(beef_bytes)
            .bind(Utc::now())
            .bind(transaction_id)
            .execute(&mut *tx)
            .await
            .map_err(Error::from)?;
        }

        // The wallet reads the value and the locking script of every input
        // from its source's bytes: where the caller's copy of the BEEF leaves
        // them out (`returnTXIDOnly`, `knownTxids`), they go beside the input.
        // So do those of a source the caller's own BEEF names by its txid
        // with its merkle path, which stays an entry by txid alone.
        if let Some(bytes) = &assembled {
            let known = self.known_txids();
            let all = self.return_txid_only();
            let left_out = |txid: &String| all || known.iter().any(|known| known == txid);
            let by_caller = args.input_beef.is_some();
            attach_sources(&mut tx, &mut result_inputs, bytes, left_out, by_caller).await?;
        }

        // Build final result
        let created = StorageCreateActionResult {
            reference,
            version: args.version.unwrap_or(1),
            lock_time: args.lock_time.unwrap_or(0),
            inputs: result_inputs,
            outputs: result_outputs,
            derivation_prefix,
            input_beef,
            no_send_change_output_vouts: if is_no_send { Some(change_vouts) } else { None },
        };

        // Sign and process inside this same transaction: the signer is local
        // CPU, and processAction's writes go on this connection. A refusal
        // here drops `tx`: the action's rows go with it.
        // A template with no inputs is not signed (the caller signs it).
        let processed = match self.then {
            Some(then) if !created.inputs.is_empty() => {
                let raw_tx = (then.sign)(&created).map_err(|e| DoorRefusal::Sign(e.released()))?;
                let txid = {
                    let mut hash = bsv_rs::primitives::sha256d(&raw_tx);
                    hash.reverse();
                    hex::encode(hash)
                };
                let inputs = super::process_action::ActionInputs::made(&created.inputs);
                // The signed transaction under the node's word before
                // processAction's writes and the post (#450): local CPU and
                // reads on this connection, no provider awaited. Its sources
                // are untrimmed: the assembly (every option, #463), then the
                // store. That its inputs are the action's is asked first.
                if let Some(tip) = self.own_tip {
                    inputs.check_bytes(&raw_tx).map_err(DoorRefusal::Process)?;
                    let read = assembled
                        .as_deref()
                        .map(bsv_rs::transaction::Beef::from_binary);
                    judge_own_tx(
                        &mut tx,
                        read.and_then(|read| read.ok()).as_ref(),
                        &raw_tx,
                        tip,
                        self.word.network,
                        self.storage.script_verifier(),
                    )
                    .await
                    .map_err(DoorRefusal::Create)?;
                }
                let process = StorageProcessActionArgs {
                    is_new_tx: true,
                    reference: Some(created.reference.clone()),
                    txid: Some(txid.clone()),
                    raw_tx: Some(raw_tx.clone()),
                    ..then.process.clone()
                };
                // The wallet posts the copy this answer carries, and with
                // none (`returnTXIDOnly`) the stored one, untrimmed.
                let trimmed = if self.return_txid_only() {
                    Vec::new()
                } else {
                    self.known_txids()
                };
                let results = super::process_action::process_action_writes(
                    self.storage,
                    &mut tx,
                    user_id,
                    &process,
                    inputs,
                    &trimmed,
                )
                .await
                .map_err(DoorRefusal::Process)?;
                // `returnTXIDOnly` hands no bytes back.
                if process.returned_unsent().is_some() && !self.return_txid_only() {
                    super::recovery_records::record_returned_on(&mut tx, user_id, &txid).await?;
                }
                Some(DoorProcessed {
                    txid,
                    raw_tx,
                    results,
                })
            }
            _ => None,
        };

        super::storage_sqlx::commit(tx).await?;

        Ok(Step::Done(Box::new(CreateActionDone {
            created,
            processed,
        })))
    }
}

/// The caller's copy of an untrimmed assembly: `known_txids` made
/// txid-only. The store keeps the assembly whole, as the reference keeps
/// `storageBeef` (ts-stack@edf6e03 `storage/methods/createAction.ts:725`)
/// and trims the response alone (`trimInputBeef`, :1725), so a response
/// option never shrinks what signing judges (#450).
fn trim_known_txids(untrimmed: &[u8], known_txids: &[String]) -> Result<Vec<u8>> {
    if known_txids.is_empty() {
        return Ok(untrimmed.to_vec());
    }
    let mut beef = bsv_rs::transaction::Beef::from_binary(untrimmed)?;
    crate::txid_text::BeefText::make_txids_only(&mut beef, known_txids);
    Ok(beef.to_binary()?)
}

/// The bytes of a source beside each input whose copy the caller does not get
/// in the BEEF: where `left_out` says so of its txid, and, with `by_caller`
/// (the caller gave a BEEF of its own), where the assembled BEEF holds the
/// source by its txid alone. They come from the assembled BEEF, else from the
/// store; a source neither holds stays absent.
async fn attach_sources(
    conn: &mut sqlx::SqliteConnection,
    inputs: &mut [StorageCreateTransactionInput],
    untrimmed: &[u8],
    left_out: impl Fn(&String) -> bool,
    by_caller: bool,
) -> Result<()> {
    if !by_caller && !inputs.iter().any(|input| left_out(&input.source_txid)) {
        return Ok(());
    }
    // Read before any await: no borrow of a `BeefTx` may live across one.
    let mut by_txid_alone = Vec::new();
    {
        let beef = bsv_rs::transaction::Beef::from_binary(untrimmed)?;
        for (at, input) in inputs.iter_mut().enumerate() {
            let txid = bsv_rs::Txid::from_hex(&input.source_txid)?;
            let raw = beef.find_txid(txid).and_then(|t| t.raw_tx_or_compute());
            match raw {
                None => by_txid_alone.push(at),
                raw if left_out(&input.source_txid) => input.source_transaction = raw,
                Some(_) => {}
            }
        }
    }
    for at in by_txid_alone {
        let input = &mut inputs[at];
        let held = beef_storage::get_tx_with_proof(&mut *conn, &input.source_txid).await?;
        input.source_transaction = held.map(|held| held.raw_tx).filter(|raw| !raw.is_empty());
    }
    Ok(())
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
#[path = "tests/door.rs"]
mod tests;

#[cfg(test)]
#[path = "tests/seed.rs"]
mod seed_tests;

#[cfg(test)]
#[path = "tests/review.rs"]
mod review_tests;

#[cfg(test)]
#[path = "tests/stored_spenders.rs"]
mod stored_spenders_tests;
