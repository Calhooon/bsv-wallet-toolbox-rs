//! Internalize Action Implementation
//!
//! This module implements the `internalize_action` method for the `StorageSqlx`
//! wallet storage backend. It allows a wallet to take ownership of outputs in
//! a pre-existing transaction.
//!
//! Two types of outputs are handled:
//! - "wallet payment" - Adds output value to wallet's change balance in "default" basket
//! - "basket insertion" - Custom output in specified basket, no effect on balance

use crate::error::{Error, Result};
use crate::storage::entities::{TableOutput, TableTransaction, TransactionStatus};
use crate::storage::traits::{StorageInternalizeActionResult, WalletStorageReader};
use bsv_rs::transaction::{Beef, Transaction};
use bsv_rs::wallet::{
    BasketInsertion, InternalizeActionArgs, InternalizeActionResult, WalletPayment,
};
use chrono::Utc;
use sqlx::{Row, SqliteConnection};
use std::collections::{HashMap, HashSet};

use super::storage_sqlx::{store_validated_proof_on, StoreProofOutcome, ValidatedProofRow};
use super::StorageSqlx;

// =============================================================================
// Constants
// =============================================================================

/// Protocol identifier for wallet payments.
const WALLET_PAYMENT_PROTOCOL: &str = "wallet payment";

/// Protocol identifier for basket insertions.
const BASKET_INSERTION_PROTOCOL: &str = "basket insertion";

/// The refusal of a request with no output to internalize (the reference's
/// `validateInternalizeActionArgs`).
pub(crate) const NO_OUTPUTS_REFUSAL: &str =
    "The outputs parameter must be at least one output to internalize from the transaction";

/// The refusal of a request whose outputs name one output index more than
/// once, whatever the protocols, on a new transaction and on the merge path
/// (the reference's `linkExistingOutputs` sentence).
pub(crate) const REPEATED_OUTPUT_INDEX_REFUSAL: &str =
    "The outputs parameter must be unique outputIndex values";

/// The refusal of a wallet payment whose derivation prefix or suffix is
/// empty: the wallet door's text, at the storage door.
pub(crate) const EMPTY_DERIVATION_REFUSAL: &str =
    "Wallet payment outputs require non-empty derivation_prefix and derivation_suffix";

/// The refusal of a wallet payment whose sender identity key is neither
/// empty (the wallet itself) nor a compressed public key.
pub(crate) const INVALID_SENDER_REFUSAL: &str =
    "Wallet payment outputs require a sender_identity_key that is empty or a compressed public key";

/// The refusal of an AtomicBEEF when neither the storage nor its services
/// has a chain tracker to verify its merkle roots (one sentence, the wallet
/// door's and the storage door's).
pub(crate) use crate::storage::received_beef::NO_CHAIN_TRACKER_REFUSAL;

// =============================================================================
// Internal Types
// =============================================================================

/// Extracted output data for processing.
#[derive(Debug, Clone)]
struct OutputData {
    vout: u32,
    satoshis: u64,
    locking_script: Vec<u8>,
    protocol: String,
    payment: Option<WalletPayment>,
    insertion: Option<BasketInsertion>,
    existing_output_id: Option<i64>,
    existing_basket_id: Option<i64>,
    existing_is_change: bool,
}

/// A recorded spendability transition applied by [`mark_user_inputs_spent`].
///
/// TS parity: wallet-toolbox storage/methods/internalizeAction.ts:33-37
/// (`SpentInputTransition`). Each entry captures exactly what was changed on
/// one outputs row so that [`restore_inputs_to_spendable`] can revert ONLY
/// those changes if the internalize is rolled back after a failed broadcast.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SpentInputTransition {
    /// The `outputs.output_id` whose spendability was cleared.
    output_id: i64,
    /// `true` when `spent_by` was also set (same-user row); `false` when only
    /// `spendable` was cleared (other-user row — `spent_by` untouched).
    set_spent_by: bool,
}

// =============================================================================
// Main Implementation
// =============================================================================

/// Internal implementation of internalize_action.
pub async fn internalize_action_internal(
    storage: &StorageSqlx,
    user_id: i64,
    args: InternalizeActionArgs,
) -> Result<StorageInternalizeActionResult> {
    // Step 0: The arguments refused before anything else: no output at all,
    // one output index named more than once (the reference fails every such
    // request: `linkExistingOutputs` for a payment and an insertion of a
    // held output, the outputs table's unique key for every other pair,
    // which on a new transaction it meets only after recording the
    // transaction), a wallet payment with an empty derivation prefix or
    // suffix (a change row nothing could sign), and a wallet payment whose
    // sender is neither empty nor a compressed key. The request alone is
    // read: it comes before any tracker, service or row is asked.
    if args.outputs.is_empty() {
        return Err(Error::ValidationError(NO_OUTPUTS_REFUSAL.to_string()));
    }
    let mut named = HashSet::new();
    if !args.outputs.iter().all(|o| named.insert(o.output_index)) {
        return Err(Error::ValidationError(
            REPEATED_OUTPUT_INDEX_REFUSAL.to_string(),
        ));
    }
    for output in &args.outputs {
        if output.protocol != WALLET_PAYMENT_PROTOCOL {
            continue;
        }
        if let Some(ref payment) = output.payment_remittance {
            if payment.derivation_prefix.is_empty() || payment.derivation_suffix.is_empty() {
                return Err(Error::ValidationError(EMPTY_DERIVATION_REFUSAL.to_string()));
            }
            if !sender_is_empty_or_a_key(&payment.sender_identity_key) {
                return Err(Error::ValidationError(INVALID_SENDER_REFUSAL.to_string()));
            }
        }
    }

    // Steps 1 to 1b: the received-BEEF check's steps 1 to 3
    // (`crate::storage::received_beef`, the wallet door's as well): the
    // bytes through the streaming reader (a refusal is for invalid bytes
    // only, with the offset and the kind, never for a size or a count), the
    // parse and the subject, and the structure, checked even when no chain
    // tracker is configured: an incomplete ancestry is never stored as
    // input_beef.
    let received = crate::storage::received_beef::read_received_beef(&args.tx)?;
    let txid = received.txid.clone();

    // Step 1c: The incoming merkle roots are always verified before anything
    // is stored (the reference's `validateAtomicBeef`, `ab.verify` with the
    // services' chain tracker). The tracker is the storage's own when the
    // host installed one, else the services' tracker; with neither the
    // request is refused. Every tracker call here comes before the writer or
    // a write transaction is taken (the write lock rule).
    let own_tracker = storage.get_chain_tracker().await;
    let services = match own_tracker {
        Some(_) => None,
        None => storage.get_services().ok(),
    };
    let services_tracker = match services.as_ref() {
        Some(s) => s.get_chain_tracker().await.ok(),
        None => None,
    };
    let chain_tracker: &dyn bsv_rs::transaction::ChainTracker =
        match own_tracker.as_deref().or(services_tracker) {
            Some(t) => t,
            None => {
                return Err(Error::ValidationError(NO_CHAIN_TRACKER_REFUSAL.to_string()));
            }
        };
    // Every transaction the BEEF carries must be whole (an entry carried by
    // txid alone is refused whether or not this store holds it), then every
    // root the tracker confirms: the received-BEEF check's steps 5 and 6,
    // before any row is written.
    let roots = received.whole_roots()?;
    crate::storage::received_beef::check_roots(&roots, chain_tracker).await?;
    // Step 7: every input of each transaction the BEEF does not prove run
    // against the output it spends, the tracker's tip asked and the
    // scripts run before the writer is taken. The network is the calling
    // wallet's when a wallet called, else the store's own word.
    crate::storage::received_beef::check_input_scripts(
        &args.tx,
        &crate::storage::received_beef::door_network(storage.get_settings().chain),
        chain_tracker,
    )
    .await?;
    let beef = received.beef;

    // Find the target transaction
    let beef_tx = beef.find_txid(&txid).ok_or_else(|| {
        Error::ValidationError(format!("Could not find transaction {} in AtomicBEEF", txid))
    })?;

    // Extract ALL data from the transaction before any await points.
    // This is necessary because Transaction contains RefCell which is not Send.
    let (tx_outputs_count, tx_version, tx_lock_time, raw_tx, extracted_outputs, input_outpoints) = {
        let tx = beef_tx.tx().ok_or_else(|| {
            Error::ValidationError(format!("Transaction {} is txid-only in BEEF", txid))
        })?;

        // Extract all output data from the transaction
        let outputs: Vec<(u64, Vec<u8>)> = tx
            .outputs
            .iter()
            .map(|o| (o.satoshis.unwrap_or(0), o.locking_script.to_binary()))
            .collect();

        // Extract the input outpoints — the coins this transaction CONSUMES.
        // Needed to mark any wallet-tracked UTXOs among them as spent
        // (TS parity: internalizeAction.ts:73-97 markUserInputsSpent).
        let input_outpoints = extract_input_outpoints(tx);

        (
            tx.outputs.len(),
            tx.version,
            tx.lock_time,
            tx.to_binary(),
            outputs,
            input_outpoints,
        )
    };
    // tx is now dropped, safe to await

    // Step 1c: Extract the BUMP that proves `txid` (if the BEEF carries one).
    //
    // Done here, synchronously, because `Beef` holds `RefCell`-bearing
    // transactions and must not be borrowed across an await point.
    let bump_claim = extract_bump_claim(&beef, &txid, &raw_tx);

    // Step 1d: VALIDATE that claimed proof against the wallet's ChainTracker.
    // `Some` means the proof is safe to store as a `proven_txs` row; `None`
    // means it must not be trusted and the txid needs a `proven_tx_req` so the
    // CheckForProofs backstop re-derives the proof from a service.
    let validated_bump = validate_bump_claim(storage, &txid, bump_claim).await;

    // Step 1e: The default basket is never a basket insertion's basket, in
    // any spelling the reference's validator trims and lowercases to
    // `default` (the reference's `classifyRequestedOutput` and `getBasket`).
    // Refused before any row is written and before any basket is created.
    if crate::insertion_basket::inserts_into_default_basket(&args.outputs) {
        return Err(Error::ValidationError(
            crate::insertion_basket::DEFAULT_BASKET_INSERTION_REFUSAL.to_string(),
        ));
    }

    // Step 2: Get the user's default (change) basket
    // NOTE: This uses its own connection (known limitation).
    let change_basket = storage.find_or_create_default_basket(user_id).await?;

    // The caller's own `noSend` transaction internalized as sent: its
    // release searches the store's bytes here, on a reader, before the
    // write (`stored_spenders::search_sent_change`; nothing for any other).
    let sent_change = super::stored_spenders::search_sent_change(
        storage,
        user_id,
        std::slice::from_ref(&txid),
        None,
    )
    .await?;

    // Begin a SQL transaction to ensure atomicity of all subsequent DB operations.
    // If any step fails or the function returns early, sqlx will auto-rollback on drop.
    let mut tx = storage.write_tx().await?;
    let sent_change = sent_change.still_read(&mut tx, None).await?;

    // Step 3: Check for existing transaction
    let existing_tx = find_existing_transaction(&mut tx, user_id, &txid).await?;
    let is_merge = existing_tx.is_some();

    // Validate existing transaction status if merging
    if let Some(ref etx) = existing_tx {
        validate_merge_status(&etx.status)?;
    }

    // Step 4: Extract output specifications and validate
    let mut outputs_data: Vec<OutputData> = Vec::new();
    for output_spec in &args.outputs {
        let vout = output_spec.output_index;

        if vout as usize >= tx_outputs_count {
            return Err(Error::ValidationError(format!(
                "Output index {} is out of range (transaction has {} outputs)",
                vout, tx_outputs_count
            )));
        }

        let (satoshis, locking_script) = extracted_outputs[vout as usize].clone();

        let (payment, insertion) = match output_spec.protocol.as_str() {
            WALLET_PAYMENT_PROTOCOL => {
                let p = output_spec.payment_remittance.clone().ok_or_else(|| {
                    Error::ValidationError(format!(
                        "Wallet payment at index {} missing paymentRemittance",
                        vout
                    ))
                })?;
                (Some(p), None)
            }
            BASKET_INSERTION_PROTOCOL => {
                let i = output_spec.insertion_remittance.clone().ok_or_else(|| {
                    Error::ValidationError(format!(
                        "Basket insertion at index {} missing insertionRemittance",
                        vout
                    ))
                })?;
                (None, Some(i))
            }
            _ => {
                return Err(Error::ValidationError(format!(
                    "Unknown protocol: {}",
                    output_spec.protocol
                )));
            }
        };

        outputs_data.push(OutputData {
            vout,
            satoshis,
            locking_script,
            protocol: output_spec.protocol.clone(),
            payment,
            insertion,
            existing_output_id: None,
            existing_basket_id: None,
            existing_is_change: false,
        });
    }

    // Step 5: If merging, load existing outputs
    if is_merge {
        // Each output index is named once (Step 0), so each existing row
        // takes at most one treatment.
        let existing_outputs = load_existing_outputs(&mut tx, user_id, &txid).await?;
        for od in &mut outputs_data {
            if let Some(eo) = existing_outputs.iter().find(|o| o.vout == od.vout as i32) {
                od.existing_output_id = Some(eo.output_id);
                od.existing_basket_id = eo.basket_id;
                od.existing_is_change = eo.change;
                if let Some(ref insertion) = od.insertion {
                    validate_basket_merge(
                        &mut tx,
                        user_id,
                        change_basket.basket_id,
                        od.vout,
                        &insertion.basket,
                        eo,
                    )
                    .await?;
                }
            }
        }
    }

    // Step 6: Calculate satoshi changes
    let mut net_satoshis: i64 = 0;
    let change_basket_id = change_basket.basket_id;

    // A basket insertion has no balance effect: wallet-managed change is
    // never reclassified as one (`validate_basket_merge`, Step 5).
    for od in &outputs_data {
        if od.protocol == WALLET_PAYMENT_PROTOCOL {
            // Check if already a change output (ignore if so)
            if od.existing_output_id.is_some()
                && od.existing_basket_id == Some(change_basket_id)
                && od.existing_is_change
            {
                // Already a change output, ignore (0 satoshi change)
            } else if od.existing_output_id.is_some() {
                // Converting non-change output to change
                net_satoshis += od.satoshis as i64;
            } else {
                // New output
                net_satoshis += od.satoshis as i64;
            }
        }
    }

    // Step 7: Process the internalization
    //
    // `has_proof` = the BEEF CLAIMS the tx is mined (it carries a BUMP for it).
    // `validated_bump` = that claim was CONFIRMED against the ChainTracker and
    // is therefore storable. Only a confirmed proof may produce a 'completed'
    // transaction, because 'completed' means "proven" — see the
    // `proven_tx_id` linkage below.
    //
    // TS parity: wallet-toolbox storage/methods/internalizeAction.ts:423-427
    // (`findOrInsertTargetTransaction`) derives status from whether a
    // provenTx row exists — `(provenTx != null) ? 'completed' : 'unproven'` —
    // and writes `provenTxId` in the same record. 'completed' therefore
    // implies a linked provenTx BY CONSTRUCTION. This port previously set
    // 'completed' from `has_proof` alone while never writing `proven_tx_id`
    // and never creating a req, so the tx was unreachable by every
    // proof-linking path forever (Calgooon/bsv-wallet-toolbox-rs#8).
    // A 64-byte transaction carries no path whatever the BEEF says
    // (BRC-237, `crate::proof_leaf`); the door refused such a subject
    // already (`received_beef::SIXTY_FOUR_BYTE_SUBJECT`).
    let has_proof = crate::proof_leaf::path_can_prove(&raw_tx) && beef.find_bump(&txid).is_some();
    // Whether a `proven_txs` row was actually WRITTEN for this transaction
    // (a validated proof the LAG gate defers writes none): the status and
    // the request below follow the row, never the claim.
    let mut proof_stored = false;

    let transaction_id = if is_merge {
        let etx = existing_tx
            .as_ref()
            .expect("is_merge guarantees existing_tx is Some");
        let tx_id = etx.transaction_id;

        // Update description
        let now = Utc::now();
        sqlx::query(
            "UPDATE transactions SET description = ?, updated_at = ? WHERE transaction_id = ?",
        )
        .bind(&args.description)
        .bind(now)
        .bind(tx_id)
        .execute(&mut *tx)
        .await?;

        // Lifecycle advance when merging into a 'nosend' transaction.
        // TS parity: wallet-toolbox storage/methods/internalizeAction.ts:526-554
        // (mergedInternalize, the `wasNoSend` block).
        //
        // An internalizeAction call against an existing tx in 'nosend' status
        // is the caller asserting the tx has now been externally broadcast
        // (and mined, if the BEEF carries a BUMP). Without this advance the
        // tx stays 'nosend' forever: coin selection requires
        // t.status IN ('completed','unproven') (create_action.rs
        // allocate_change_input), so the merged outputs would be permanently
        // unselectable — 'nosend' has no other retirement path.
        //
        // With a VALIDATED BUMP: record the proven_txs row, promote tx ->
        // 'completed' WITH `proven_tx_id` linked, and retire req 'nosend' ->
        // 'completed' (also carrying `proven_tx_id`). TS parity:
        // internalizeAction.ts:547-556 — `findOrInsertProvenTxFromBump` then
        // `updateTransaction({ provenTxId, status: 'completed' })` and
        // `req.provenTxId = proven.provenTxId; req.status = 'completed'`.
        // Retiring the req to 'completed' takes it out of the CheckForProofs
        // eligible set, so the proof MUST be linked here or it never will be.
        // Without a validated BUMP (no BUMP at all, or one the ChainTracker
        // would not confirm): promote tx -> 'unproven' and advance the req to
        // 'unmined' (creating it if absent) so CheckForProofs owns it.
        //
        // Other statuses are intentionally left alone ('sending' is owned by
        // SendWaiting; 'unproven'/'completed' by CheckForProofs) — this
        // mirrors the TS `wasNoSend` gate exactly.
        if etx.status == TransactionStatus::NoSend {
            // Broadcast, by the caller's word: the change of this store's
            // own `noSend` action becomes a coin, as when it is sent
            // through `sendWith`.
            super::stored_spenders::release_sent_change(
                &mut tx,
                user_id,
                &txid,
                now,
                sent_change,
                None,
            )
            .await?;
            let stored_proof = match validated_bump {
                Some(ref vb) => insert_proven_tx_from_bump(&mut tx, &txid, &raw_tx, vb).await?,
                None => None,
            };
            proof_stored = stored_proof.is_some();
            if let Some(proven_tx_id) = stored_proof {
                sqlx::query(
                    "UPDATE transactions SET status = 'completed', proven_tx_id = ?, updated_at = ? WHERE transaction_id = ?",
                )
                .bind(proven_tx_id)
                .bind(now)
                .bind(tx_id)
                .execute(&mut *tx)
                .await?;

                sqlx::query(
                    "UPDATE proven_tx_reqs SET status = 'completed', proven_tx_id = ?, updated_at = ? WHERE txid = ? AND status = 'nosend'",
                )
                .bind(proven_tx_id)
                .bind(now)
                .bind(&txid)
                .execute(&mut *tx)
                .await?;
            } else {
                sqlx::query(
                    "UPDATE transactions SET status = 'unproven', updated_at = ? WHERE transaction_id = ?",
                )
                .bind(now)
                .bind(tx_id)
                .execute(&mut *tx)
                .await?;

                let advanced = sqlx::query(
                    "UPDATE proven_tx_reqs SET status = 'unmined', updated_at = ? WHERE txid = ? AND status = 'nosend'",
                )
                .bind(now)
                .bind(&txid)
                .execute(&mut *tx)
                .await?
                .rows_affected();

                if advanced == 0 {
                    // No 'nosend' req to advance. If a req exists in another
                    // status its current owner keeps it (create is a no-op);
                    // if none exists, create one as 'unmined' so
                    // CheckForProofs tracks this now-broadcast txid.
                    create_proven_tx_req(&mut tx, &txid, &raw_tx, &args.tx, "unmined").await?;
                }
            }
        }

        tx_id
    } else {
        // Create new transaction
        let now = Utc::now();
        let reference = uuid::Uuid::new_v4().to_string();

        // Store the complete incoming BEEF in input_beef column.
        // This is critical for spending - when building output BEEF, we need
        // access to ancestor transactions and any available merkle proofs.
        // Even if the transaction is unconfirmed (no merkle proof), storing
        // the BEEF allows us to construct valid BEEFs for spending by chaining
        // raw transactions together.
        let input_beef_bytes = &args.tx;

        // Record the proven_txs row FIRST so the transaction row can be born
        // already linked to it. TS parity: internalizeAction.ts:586-588 —
        // `findOrInsertProvenTxFromBump` runs before
        // `findOrInsertTargetTransaction`, which then carries `provenTxId`.
        // Same SQL transaction, so 'completed' and the link commit together
        // (no window where a 'completed' tx has a NULL proven_tx_id). A
        // validated proof the LAG gate defers stores no row: the transaction
        // is then born 'unproven' with an 'unmined' request (below).
        let new_proven_tx_id = match validated_bump {
            Some(ref vb) => insert_proven_tx_from_bump(&mut tx, &txid, &raw_tx, vb).await?,
            None => None,
        };
        proof_stored = new_proven_tx_id.is_some();
        let status = if proof_stored {
            "completed"
        } else {
            "unproven"
        };

        let result = sqlx::query(
            r#"
            INSERT INTO transactions (
                user_id, txid, status, reference, description, satoshis,
                version, lock_time, raw_tx, input_beef, is_outgoing, proven_tx_id, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(&txid)
        .bind(status)
        .bind(&reference)
        .bind(&args.description)
        .bind(net_satoshis)
        .bind(tx_version as i32)
        .bind(tx_lock_time as i64)
        .bind(&raw_tx)
        .bind(input_beef_bytes)
        .bind(new_proven_tx_id)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        result.last_insert_rowid()
    };

    // Step 8: Add labels
    if let Some(ref labels) = args.labels {
        for label in labels {
            add_label(&mut tx, user_id, transaction_id, label).await?;
        }
    }

    // Step 9: Process each output
    let mut baskets_cache: HashMap<String, i64> = HashMap::new();

    for od in &outputs_data {
        match od.protocol.as_str() {
            WALLET_PAYMENT_PROTOCOL => {
                let payment = od.payment.as_ref().ok_or(Error::ValidationError(
                    "wallet payment missing paymentRemittance".into(),
                ))?;

                // Skip if already a change output
                if od.existing_output_id.is_some()
                    && od.existing_basket_id == Some(change_basket_id)
                    && od.existing_is_change
                {
                    continue;
                }

                if let Some(output_id) = od.existing_output_id {
                    // Update existing output: managed change, with the
                    // `provided_by` and `purpose` the new wallet payment row
                    // below gets (the reference's `mergeWalletPaymentForOutput`
                    // writes `providedBy` `storage`, `purpose` `change`;
                    // this store spells the purpose `receive`). `spendable`
                    // and `spent_by` stay as the row holds them, as the
                    // reference's update leaves them: a spent output stays
                    // spent.
                    let now = Utc::now();
                    sqlx::query(
                        r#"
                        UPDATE outputs
                        SET basket_id = ?, type = 'P2PKH', change = 1,
                            derivation_prefix = ?, derivation_suffix = ?,
                            sender_identity_key = ?, custom_instructions = NULL,
                            provided_by = 'storage', purpose = 'receive', updated_at = ?
                        WHERE output_id = ?
                        "#,
                    )
                    .bind(change_basket_id)
                    .bind(&payment.derivation_prefix)
                    .bind(&payment.derivation_suffix)
                    .bind(stored_sender(&payment.sender_identity_key))
                    .bind(now)
                    .bind(output_id)
                    .execute(&mut *tx)
                    .await?;
                } else {
                    // Create new output
                    let now = Utc::now();
                    sqlx::query(
                        r#"
                        INSERT INTO outputs (
                            user_id, transaction_id, basket_id, txid, vout, satoshis,
                            locking_script, script_length, type, spendable, change,
                            derivation_prefix, derivation_suffix, sender_identity_key,
                            provided_by, purpose, created_at, updated_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'P2PKH', 1, 1, ?, ?, ?, 'storage', 'receive', ?, ?)
                        "#,
                    )
                    .bind(user_id)
                    .bind(transaction_id)
                    .bind(change_basket_id)
                    .bind(&txid)
                    .bind(od.vout as i32)
                    .bind(od.satoshis as i64)
                    .bind(&od.locking_script)
                    .bind(od.locking_script.len() as i32)
                    .bind(&payment.derivation_prefix)
                    .bind(&payment.derivation_suffix)
                    .bind(stored_sender(&payment.sender_identity_key))
                    .bind(now)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                }
            }
            BASKET_INSERTION_PROTOCOL => {
                let insertion = od.insertion.as_ref().ok_or(Error::ValidationError(
                    "basket insertion missing insertionRemittance".into(),
                ))?;

                // Get or create basket
                let basket_id = if let Some(id) = baskets_cache.get(&insertion.basket) {
                    *id
                } else {
                    let id = get_or_create_basket_id(&mut tx, user_id, &insertion.basket).await?;
                    baskets_cache.insert(insertion.basket.clone(), id);
                    id
                };

                if let Some(output_id) = od.existing_output_id {
                    // Update existing output
                    let now = Utc::now();
                    sqlx::query(
                        r#"
                        UPDATE outputs
                        SET basket_id = ?, type = 'custom', change = 0,
                            custom_instructions = ?, derivation_prefix = NULL,
                            derivation_suffix = NULL, sender_identity_key = NULL, updated_at = ?
                        WHERE output_id = ?
                        "#,
                    )
                    .bind(basket_id)
                    .bind(&insertion.custom_instructions)
                    .bind(now)
                    .bind(output_id)
                    .execute(&mut *tx)
                    .await?;

                    // Add tags
                    if let Some(ref tags) = insertion.tags {
                        for tag in tags {
                            add_tag_to_output(&mut tx, user_id, output_id, tag).await?;
                        }
                    }
                } else {
                    // Create new output
                    let now = Utc::now();
                    let result = sqlx::query(
                        r#"
                        INSERT INTO outputs (
                            user_id, transaction_id, basket_id, txid, vout, satoshis,
                            locking_script, script_length, type, spendable, change,
                            custom_instructions, provided_by, purpose, created_at, updated_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'custom', 1, 0, ?, 'storage', 'receive', ?, ?)
                        "#,
                    )
                    .bind(user_id)
                    .bind(transaction_id)
                    .bind(basket_id)
                    .bind(&txid)
                    .bind(od.vout as i32)
                    .bind(od.satoshis as i64)
                    .bind(&od.locking_script)
                    .bind(od.locking_script.len() as i32)
                    .bind(&insertion.custom_instructions)
                    .bind(now)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;

                    let output_id = result.last_insert_rowid();

                    // Add tags
                    if let Some(ref tags) = insertion.tags {
                        for tag in tags {
                            add_tag_to_output(&mut tx, user_id, output_id, tag).await?;
                        }
                    }
                }
            }
            _ => {}
        }
    }

    // Step 9b: Mark the wallet coins consumed by this transaction's INPUTS as
    // spent, inside the ambient SQL transaction.
    // TS parity: wallet-toolbox storage/methods/internalizeAction.ts:589-595
    // (newInternalize — after the transactions insert so transaction_id is
    // known, before the broadcast attempt) and :496-504 (mergedInternalize —
    // idempotent re-mark after labels; the merge path never restores).
    // Without this, an internalized tx that spends the wallet's own UTXO
    // (e.g. a payment built externally against wallet change) left the
    // consumed coin spendable=1 / spent_by NULL, so coin selection
    // (create_action.rs allocate_change_input) kept re-picking a
    // provably-spent coin — the live incident Calgooon/btc-relay-rs#16.
    mark_user_inputs_spent(&mut tx, user_id, transaction_id, &input_outpoints).await?;

    // Step 10: Create a proven_tx_req unless the tx is already PROVEN.
    // Store the complete BEEF in proven_tx_reqs so it can be used when building
    // output BEEFs for spending. This is especially important for unconfirmed
    // transactions where we need the ancestor chain.
    //
    // The gate is `!proof_stored`, not `!has_proof`: a BEEF that merely
    // CLAIMS a proof we could not confirm (or one the proof LAG gate
    // deferred) must still get a req, or
    // nothing will ever link its `proven_tx_id`. `transactions.proven_tx_id`
    // is written by exactly one code path — `ingest_merkle_proof` — and that
    // path is only ever reached over `proven_tx_reqs` rows, so a transaction
    // with no req is permanently unprovable (issue #8).
    //
    // Req status depends on WHY we are creating it:
    // - no BUMP at all  -> 'unsent': the tx may not be on the network yet, so
    //   hand it to the broadcast path below (SendWaiting is the backstop).
    // - unconfirmable BUMP -> 'unmined': the payer asserts it is already
    //   mined, so do NOT re-broadcast; let CheckForProofs chain-verify it and
    //   fetch a proof from a service (a bogus BUMP simply fails triage there).
    let mut new_req_created = false;
    if !proof_stored && !is_merge {
        let req_status = if has_proof { "unmined" } else { "unsent" };
        let created = create_proven_tx_req(&mut tx, &txid, &raw_tx, &args.tx, req_status).await?;
        // Only an 'unsent' req is ours to broadcast.
        new_req_created = created && req_status == "unsent";
    }

    // Commit the SQL transaction. All DB operations above are now atomically persisted.
    super::storage_sqlx::commit(tx).await?;

    // Step 11: Synchronous broadcast for a brand-new req.
    // TS parity: wallet-toolbox storage/methods/internalizeAction.ts:598-623
    // (newInternalize), which calls shareReqsWithWorld inline when `pr.isNew`
    // and aborts the internalize on hard rejection. Deferring the broadcast
    // to the SendWaiting task (previous behavior) meant a minutes-later
    // RE-broadcast of a tx the payer already put on the network, which could
    // be scored as orphan/double-spend and zero the outputs' spendability.
    // Committing the state import first is crash-safe: if we die before the
    // broadcast, the req is 'unsent' and SendWaiting remains the backstop.
    // Every error of the broadcast step is a write after the post: never the
    // call's error, the transaction is on the network (bsv-wallet-cli #44);
    // the req stays 'unsent' and the send-waiting task heals it.
    if new_req_created {
        if let Err(e) = broadcast_new_internalized_req(storage, &txid, &args.tx).await {
            crate::storage::broadcast::post_broadcast_status_write_failed(&txid, &e);
        }
    }

    Ok(StorageInternalizeActionResult {
        base: InternalizeActionResult { accepted: true },
        is_merge,
        txid,
        satoshis: net_satoshis,
        send_with_results: None,
        not_delayed_results: None,
    })
}

// =============================================================================
// Helper Functions
// =============================================================================

/// Whether a wallet payment's sender identity key is empty (the wallet
/// itself) or a compressed public key in hex.
fn sender_is_empty_or_a_key(sender_identity_key: &str) -> bool {
    sender_identity_key.is_empty()
        || (sender_identity_key.len() == 66
            && bsv_rs::primitives::PublicKey::from_hex(sender_identity_key).is_ok())
}

/// The sender identity key a wallet payment's row holds: none for an empty
/// sender (the wallet itself), as the wallet's own change rows hold none,
/// else the key as given.
fn stored_sender(sender_identity_key: &str) -> Option<&str> {
    Some(sender_identity_key).filter(|key| !key.is_empty())
}

/// Finds an existing transaction by user and txid.
async fn find_existing_transaction(
    conn: &mut SqliteConnection,
    user_id: i64,
    txid: &str,
) -> Result<Option<TableTransaction>> {
    let row = sqlx::query(
        r#"
        SELECT transaction_id, user_id, txid, status, reference, description,
               satoshis, version, lock_time, raw_tx, input_beef, is_outgoing,
               proven_tx_id, created_at, updated_at
        FROM transactions
        WHERE user_id = ? AND txid = ?
        "#,
    )
    .bind(user_id)
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;

    match row {
        Some(row) => {
            let status_str: String = row.get("status");
            let status = parse_transaction_status(&status_str);
            // Note: proven_tx_id is a foreign key ID, but proof_txid in the struct
            // represents a txid string. For this query we only need the transaction,
            // not the proof details, so we set proof_txid to None.
            let _proven_tx_id: Option<i64> = row.get("proven_tx_id");

            Ok(Some(TableTransaction {
                transaction_id: row.get("transaction_id"),
                user_id: row.get("user_id"),
                txid: row.get("txid"),
                status,
                reference: row.get("reference"),
                description: row.get("description"),
                satoshis: row.get("satoshis"),
                version: row.get("version"),
                lock_time: row.get("lock_time"),
                raw_tx: row.get("raw_tx"),
                input_beef: row.get("input_beef"),
                is_outgoing: row.get("is_outgoing"),
                proof_txid: None, // Would need to join with proven_txs table to get actual txid
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            }))
        }
        None => Ok(None),
    }
}

fn parse_transaction_status(status: &str) -> TransactionStatus {
    match status {
        "completed" => TransactionStatus::Completed,
        "unprocessed" => TransactionStatus::Unprocessed,
        "sending" => TransactionStatus::Sending,
        "unproven" => TransactionStatus::Unproven,
        "unsigned" => TransactionStatus::Unsigned,
        "nosend" => TransactionStatus::NoSend,
        "nonfinal" => TransactionStatus::NonFinal,
        "failed" => TransactionStatus::Failed,
        "unfail" => TransactionStatus::Unfail,
        _ => TransactionStatus::Unprocessed,
    }
}

/// Validates that a pre-existing transaction may be merged into.
///
/// TS parity: wallet-toolbox storage/methods/internalizeAction.ts:327-332 —
/// statuses outside completed/unproven/sending/nosend are rejected.
fn validate_merge_status(status: &TransactionStatus) -> Result<()> {
    match status {
        TransactionStatus::Completed
        | TransactionStatus::Unproven
        | TransactionStatus::Sending
        | TransactionStatus::NoSend => Ok(()),
        _ => Err(Error::ValidationError(format!(
            "Target transaction of internalizeAction has invalid status: {:?}",
            status
        ))),
    }
}

/// Loads existing outputs for a transaction.
async fn load_existing_outputs(
    conn: &mut SqliteConnection,
    user_id: i64,
    txid: &str,
) -> Result<Vec<TableOutput>> {
    let rows = sqlx::query(
        r#"
        SELECT output_id, user_id, transaction_id, basket_id, txid, vout,
               satoshis, locking_script, script_length, script_offset,
               type, spendable, change, derivation_prefix, derivation_suffix,
               sender_identity_key, custom_instructions, provided_by, purpose,
               created_at, updated_at
        FROM outputs
        WHERE user_id = ? AND txid = ?
        "#,
    )
    .bind(user_id)
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?;

    let mut outputs = Vec::new();
    for row in rows {
        outputs.push(TableOutput {
            output_id: row.get("output_id"),
            user_id: row.get("user_id"),
            transaction_id: row.get("transaction_id"),
            basket_id: row.get("basket_id"),
            txid: row.get("txid"),
            vout: row.get("vout"),
            satoshis: row.get("satoshis"),
            locking_script: row.get("locking_script"),
            script_length: row.get("script_length"),
            script_offset: row.get("script_offset"),
            output_type: row.get("type"),
            provided_by: row.try_get("provided_by").unwrap_or("you".to_string()),
            purpose: row.try_get("purpose").ok(),
            output_description: row.try_get("output_description").ok(),
            spent_by: row.try_get("spent_by").ok().flatten(),
            sequence_number: row
                .try_get::<Option<i32>, _>("sequence_number")
                .ok()
                .flatten()
                .map(|v| v as u32),
            spending_description: row.try_get("spending_description").ok(),
            spendable: row.get("spendable"),
            change: row.get("change"),
            derivation_prefix: row.get("derivation_prefix"),
            derivation_suffix: row.get("derivation_suffix"),
            sender_identity_key: row.get("sender_identity_key"),
            custom_instructions: row.get("custom_instructions"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        });
    }

    Ok(outputs)
}

/// Whether `output` is wallet-managed change: it carries everything the
/// wallet's BRC-29 signing path needs, a `P2PKH` type, `change`, and a
/// non-empty derivation prefix and suffix. The reference's
/// `isManagedChangeOutput` (wallet-toolbox `src/storage/methods/managedChange.ts`,
/// ts-stack 4d0ea63c8) also requires `providedBy` `storage` and `purpose`
/// `change`. This store's coin selection takes every `change` row of the
/// default basket whatever its `provided_by` and `purpose`, and a wallet
/// payment merged over an existing output kept that output's `provided_by`
/// and `purpose` before 0.13.3, so a change row with a full derivation is
/// managed change here whatever those two columns hold.
fn is_managed_change_output(output: &TableOutput) -> bool {
    let non_empty = |v: &Option<String>| v.as_deref().is_some_and(|s| !s.is_empty());
    output.output_type == "P2PKH"
        && output.change
        && non_empty(&output.derivation_prefix)
        && non_empty(&output.derivation_suffix)
}

/// A basket insertion over an output the transaction already holds: the
/// reference's `validateBasketMerges` (wallet-toolbox storage
/// `internalizeAction.ts`, ts-stack 4d0ea63c8). Wallet-managed change is
/// never reclassified as a basket insertion. An output in an application
/// basket stays in it: naming any other basket is refused. An output in no
/// basket, or in the default basket without being wallet-managed change,
/// may be swept into the named basket. The named basket is looked up without
/// inserting it, so a refused request creates no basket.
async fn validate_basket_merge(
    conn: &mut SqliteConnection,
    user_id: i64,
    change_basket_id: i64,
    vout: u32,
    basket: &str,
    existing: &TableOutput,
) -> Result<()> {
    if is_managed_change_output(existing) {
        return Err(Error::ValidationError(format!(
            "The outputs parameter must be output {} is wallet-managed change and cannot be reclassified as a basket insertion",
            vout
        )));
    }
    let current = match existing.basket_id {
        Some(id) if id != change_basket_id => id,
        _ => return Ok(()),
    };
    let requested: Option<i64> = sqlx::query_scalar(
        "SELECT basket_id FROM output_baskets WHERE user_id = ? AND name = ? AND is_deleted = 0",
    )
    .bind(user_id)
    .bind(basket)
    .fetch_optional(&mut *conn)
    .await?;
    if requested != Some(current) {
        return Err(Error::ValidationError(format!(
            "The outputs parameter must be output {} is already assigned to a different basket and cannot be reclassified as a basket insertion into {}",
            vout, basket
        )));
    }
    Ok(())
}

/// Gets or creates a basket and returns its ID.
async fn get_or_create_basket_id(
    conn: &mut SqliteConnection,
    user_id: i64,
    name: &str,
) -> Result<i64> {
    // Try to find existing
    let row = sqlx::query(
        "SELECT basket_id FROM output_baskets WHERE user_id = ? AND name = ? AND is_deleted = 0",
    )
    .bind(user_id)
    .bind(name)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = row {
        return Ok(row.get("basket_id"));
    }

    // Create new basket
    let now = Utc::now();
    let result = sqlx::query(
        r#"
        INSERT INTO output_baskets (user_id, name, number_of_desired_utxos, minimum_desired_utxo_value, created_at, updated_at)
        VALUES (?, ?, 6, 10000, ?, ?)
        "#,
    )
    .bind(user_id)
    .bind(name)
    .bind(now)
    .bind(now)
    .execute(&mut *conn)
    .await?;

    Ok(result.last_insert_rowid())
}

/// Adds a label to a transaction.
async fn add_label(
    conn: &mut SqliteConnection,
    user_id: i64,
    transaction_id: i64,
    label: &str,
) -> Result<()> {
    let now = Utc::now();

    // Find or create label
    let label_row = sqlx::query(
        "SELECT tx_label_id FROM tx_labels WHERE user_id = ? AND label = ? AND is_deleted = 0",
    )
    .bind(user_id)
    .bind(label)
    .fetch_optional(&mut *conn)
    .await?;

    let label_id = match label_row {
        Some(row) => row.get::<i64, _>("tx_label_id"),
        None => {
            let result = sqlx::query(
                "INSERT INTO tx_labels (user_id, label, created_at, updated_at) VALUES (?, ?, ?, ?)",
            )
            .bind(user_id)
            .bind(label)
            .bind(now)
            .bind(now)
            .execute(&mut *conn)
            .await?;

            result.last_insert_rowid()
        }
    };

    // Check if mapping exists
    let existing = sqlx::query(
        "SELECT tx_label_map_id FROM tx_labels_map WHERE transaction_id = ? AND tx_label_id = ?",
    )
    .bind(transaction_id)
    .bind(label_id)
    .fetch_optional(&mut *conn)
    .await?;

    if existing.is_none() {
        sqlx::query(
            "INSERT INTO tx_labels_map (transaction_id, tx_label_id, created_at, updated_at) VALUES (?, ?, ?, ?)",
        )
        .bind(transaction_id)
        .bind(label_id)
        .bind(now)
        .bind(now)
        .execute(&mut *conn)
        .await?;
    }

    Ok(())
}

/// Adds a tag to an output.
async fn add_tag_to_output(
    conn: &mut SqliteConnection,
    user_id: i64,
    output_id: i64,
    tag: &str,
) -> Result<()> {
    let now = Utc::now();

    // Find or create tag
    let tag_row = sqlx::query(
        "SELECT output_tag_id FROM output_tags WHERE user_id = ? AND tag = ? AND is_deleted = 0",
    )
    .bind(user_id)
    .bind(tag)
    .fetch_optional(&mut *conn)
    .await?;

    let tag_id = match tag_row {
        Some(row) => row.get::<i64, _>("output_tag_id"),
        None => {
            let result = sqlx::query(
                "INSERT INTO output_tags (user_id, tag, created_at, updated_at) VALUES (?, ?, ?, ?)",
            )
            .bind(user_id)
            .bind(tag)
            .bind(now)
            .bind(now)
            .execute(&mut *conn)
            .await?;

            result.last_insert_rowid()
        }
    };

    // Check if mapping exists
    let existing = sqlx::query(
        "SELECT output_tag_map_id FROM output_tags_map WHERE output_id = ? AND output_tag_id = ?",
    )
    .bind(output_id)
    .bind(tag_id)
    .fetch_optional(&mut *conn)
    .await?;

    if existing.is_none() {
        sqlx::query(
            "INSERT INTO output_tags_map (output_id, output_tag_id, created_at, updated_at) VALUES (?, ?, ?, ?)",
        )
        .bind(output_id)
        .bind(tag_id)
        .bind(now)
        .bind(now)
        .execute(&mut *conn)
        .await?;
    }

    Ok(())
}

// =============================================================================
// Proof linkage (proof-bearing internalize)
// =============================================================================

/// An unverified merkle-proof claim lifted out of an incoming BEEF's BUMP.
///
/// "Claim" is deliberate: nothing here has been checked against a block header
/// yet. Only [`validate_bump_claim`] may turn one of these into a
/// [`ValidatedBump`].
struct BumpClaim {
    /// Block height the BUMP asserts.
    height: u32,
    /// Position of `txid` in the block's transaction order, taken from the
    /// BUMP's level-0 leaf (TS parity: `bump.path[0].find(p => p.hash === txid).offset`).
    idx: i64,
    /// Merkle root computed from the BUMP for this txid — the value the
    /// ChainTracker must confirm.
    computed_root: String,
    /// Canonical BUMP binary, stored verbatim once validated.
    merkle_path: Vec<u8>,
}

/// A merkle proof that a ChainTracker has CONFIRMED for its claimed height,
/// and is therefore safe to persist as a `proven_txs` row.
struct ValidatedBump {
    height: u32,
    idx: i64,
    merkle_root: String,
    merkle_path: Vec<u8>,
    /// The block hash at `height` from the header service when it could be
    /// read; empty otherwise (the review task backfills it once the root is
    /// canonical).
    block_hash: String,
}

/// The block hash at `height` from the storage's services (chaintracks
/// first), or empty when no services are wired or the header cannot be
/// read. Best effort: an internalize never fails on it.
async fn block_hash_at_height(storage: &StorageSqlx, height: u32) -> String {
    let Ok(services) = storage.get_services() else {
        return String::new();
    };
    match services.get_header_for_height(height).await {
        Ok(bytes) => crate::monitor::reorg_ops::block_hash_of_header(&bytes).unwrap_or_default(),
        Err(e) => {
            tracing::debug!(height, error = %e, "internalize: header unreadable; the proof row is stored without a block hash");
            String::new()
        }
    }
}

/// Lifts the BUMP proving `txid` out of a BEEF, if it carries one.
///
/// Synchronous by design: `Beef` owns `RefCell`-bearing transactions and must
/// not be held across an await point, so every field is copied out here.
/// Returns `None` when there is no BUMP for `txid`, when the root cannot be
/// computed from it, when `txid` is absent from the BUMP's level-0 leaves,
/// or when `raw_tx` (the subject's bytes) is exactly 64 bytes long: no path
/// proves such a transaction (BRC-237, `crate::proof_leaf::proven_by`).
fn extract_bump_claim(beef: &Beef, txid: &str, raw_tx: &[u8]) -> Option<BumpClaim> {
    let bump = beef.find_bump(txid)?;

    // compute_root(Some(txid)) fails unless txid is actually in the path, so a
    // malformed or unrelated BUMP is rejected right here.
    let computed_root = crate::proof_leaf::proven_by(raw_tx, txid, bump)?;

    // TS parity: internalizeAction.ts:465-472 — the leaf index comes from the
    // level-0 entry whose hash IS the txid; TS throws when it is missing.
    let idx = bump
        .path
        .first()?
        .iter()
        .find(|leaf| {
            leaf.hash
                .as_deref()
                .is_some_and(|h| h.eq_ignore_ascii_case(txid))
        })?
        .offset as i64;

    Some(BumpClaim {
        height: bump.block_height,
        idx,
        computed_root,
        merkle_path: bump.to_binary(),
    })
}

/// Validates a [`BumpClaim`] against the storage's ChainTracker.
///
/// This is the SAME check `StorageSqlx::ingest_merkle_proof` performs before it
/// stores any proof (`is_valid_root_for_height` at the claimed height) — an
/// incoming BEEF's BUMP gets no more trust than a proof pulled from a service.
///
/// Returns `None` — meaning "do not store this proof" — when:
/// - there is no claim,
/// - no ChainTracker is wired (we cannot verify, so we must not assert),
/// - the tracker says the root is not the one at that height, or
/// - the tracker errored (unknown, not proven).
///
/// A `None` result is not fatal: the caller records the txid as 'unproven' with
/// a `proven_tx_req`, and the CheckForProofs backstop obtains a proof the
/// normal way.
async fn validate_bump_claim(
    storage: &StorageSqlx,
    txid: &str,
    claim: Option<BumpClaim>,
) -> Option<ValidatedBump> {
    let claim = claim?;

    let Some(tracker) = storage.get_chain_tracker().await else {
        tracing::debug!(
            txid = %txid,
            height = claim.height,
            "internalize_action: BEEF carries a BUMP but no ChainTracker is wired — \
             not trusting it; txid will be tracked as unproven"
        );
        return None;
    };

    match tracker
        .is_valid_root_for_height(&claim.computed_root, claim.height)
        .await
    {
        Ok(true) => {
            let block_hash = block_hash_at_height(storage, claim.height).await;
            Some(ValidatedBump {
                height: claim.height,
                idx: claim.idx,
                merkle_root: claim.computed_root,
                merkle_path: claim.merkle_path,
                block_hash,
            })
        }
        Ok(false) => {
            tracing::warn!(
                txid = %txid,
                height = claim.height,
                computed_root = %claim.computed_root,
                "internalize_action: incoming BEEF's BUMP does NOT match the merkle root \
                 at its claimed height — proof rejected, txid tracked as unproven"
            );
            None
        }
        Err(e) => {
            tracing::warn!(
                txid = %txid,
                height = claim.height,
                error = %e,
                "internalize_action: ChainTracker could not confirm the incoming BEEF's BUMP \
                 — proof not stored, txid tracked as unproven"
            );
            None
        }
    }
}

/// Stores the `proven_txs` row for a ChainTracker-validated BUMP through the
/// ONE proof-store funnel (`store_validated_proof_on`) and returns its
/// `proven_tx_id`, or `None` when the proof was DEFERRED above the proof LAG
/// gate (the block's header has not stayed the chain tip for a full cycle,
/// or no header has been processed yet). The caller then lands the
/// transaction exactly where an unconfirmable BUMP lands it: `unproven` with
/// an `unmined` request carrying its bytes, re-proved by `check_for_proofs`
/// once the header has aged. The payment is never rejected.
///
/// TS parity: wallet-toolbox storage/methods/internalizeAction.ts:462-489
/// (`findOrInsertProvenTxFromBump`), find-or-insert keyed on txid, with the
/// replacement the reference performs on a reorg ("in the event of a reorg,
/// we CAN assume that the proof contained in this beef should replace the
/// proof in storage"): a stored anchor for a DIFFERENT block is replaced by
/// this validated one. The block hash is the header service's when it could
/// be read, else empty (the review task backfills it).
///
/// Runs on the caller's connection so it commits atomically with the
/// transaction row that links to it.
async fn insert_proven_tx_from_bump(
    conn: &mut SqliteConnection,
    txid: &str,
    raw_tx: &[u8],
    vb: &ValidatedBump,
) -> Result<Option<i64>> {
    match store_validated_proof_on(
        conn,
        &ValidatedProofRow {
            txid,
            block_height: vb.height,
            checked_root: &vb.merkle_root,
            block_hash: &vb.block_hash,
            merkle_root: &vb.merkle_root,
            merkle_path: &vb.merkle_path,
            idx: vb.idx,
            raw_tx: Some(raw_tx),
        },
    )
    .await?
    {
        StoreProofOutcome::Stored { proven_tx_id, .. }
        | StoreProofOutcome::Unchanged { proven_tx_id } => Ok(Some(proven_tx_id)),
        StoreProofOutcome::Deferred {
            block_height,
            processed_height,
        } => {
            tracing::info!(
                txid = %txid,
                block_height,
                processed_height,
                marker = "proof_deferred_above_processed_height",
                "internalize: the BEEF's proof is above the proof gate; the transaction is tracked as unproven until the header has aged"
            );
            Ok(None)
        }
        StoreProofOutcome::NoRawTx | StoreProofOutcome::ProvesNothing => {
            tracing::warn!(
                txid = %txid,
                "internalize: the proof row could not be written; the transaction is tracked as unproven"
            );
            Ok(None)
        }
    }
}

/// Creates a proven transaction request for an internalized transaction.
///
/// On the non-merge path the req is created `'unsent'` and then immediately
/// broadcast by `broadcast_new_internalized_req` (TS parity: newInternalize's
/// shareReqsWithWorld). If the broadcast is transiently unavailable, the
/// `'unsent'` status keeps `send_waiting_transactions` as the retry backstop.
/// The nosend merge path creates it `'unmined'` (already broadcast externally)
/// so CheckForProofs owns it.
///
/// Stores both the raw transaction and the complete incoming BEEF.
/// The input_beef is crucial for spending — it contains ancestor transactions
/// that are needed to construct valid BEEFs for outputs of this transaction.
///
/// Returns `true` if a new req was created, `false` if one already existed
/// (in which case its current status/owner is left untouched — TS parity
/// with `pr.isNew`).
async fn create_proven_tx_req(
    conn: &mut SqliteConnection,
    txid: &str,
    raw_tx: &[u8],
    input_beef: &[u8],
    status: &str,
) -> Result<bool> {
    let now = Utc::now();

    // Check if already exists
    let existing = sqlx::query("SELECT proven_tx_req_id FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_optional(&mut *conn)
        .await?;

    if existing.is_some() {
        return Ok(false);
    }

    sqlx::query(
        r#"
        INSERT INTO proven_tx_reqs (
            txid, status, attempts, history, notify, notified, raw_tx, input_beef, created_at, updated_at
        )
        VALUES (?, ?, 0, '{}', '{}', 0, ?, ?, ?, ?)
        "#,
    )
    .bind(txid)
    .bind(status)
    .bind(raw_tx)
    .bind(input_beef)
    .bind(now)
    .bind(now)
    .execute(&mut *conn)
    .await?;

    Ok(true)
}

// =============================================================================
// Spent-Input Parity (mark inputs spent / restore on failed broadcast)
// =============================================================================

/// Extracts the `(source_txid, vout)` outpoints consumed by a transaction's
/// inputs.
///
/// TS parity: wallet-toolbox storage/methods/internalizeAction.ts:73-97 —
/// only inputs that carry a source txid participate; inputs without one are
/// skipped (they cannot name an outpoint to look up).
pub(crate) fn extract_input_outpoints(tx: &Transaction) -> Vec<(String, u32)> {
    tx.inputs
        .iter()
        .filter_map(|i| {
            i.source_txid
                .clone()
                .map(|txid| (txid, i.source_output_index))
        })
        .collect()
}

/// Marks the wallet-tracked coins consumed by an internalized transaction's
/// inputs as spent. Runs inside the ambient SQL transaction.
///
/// TS parity: wallet-toolbox storage/methods/internalizeAction.ts:73-97
/// (`markUserInputsSpent`); the outpoint lookup at :39-56 is deliberately NOT
/// filtered by user — an externally-built payment can consume coins tracked by
/// any user of this storage, and every stale row at the outpoint must stop
/// matching coin selection (create_action.rs `allocate_change_input`).
///
/// Per matching row the mark applies ONLY IF the row is currently `spendable`
/// AND its `spent_by` is NULL or already this transaction (merge-path
/// idempotency). A row claimed by a competing transaction is left untouched
/// and is NOT recorded as a transition.
///
/// - Same-user row: `spendable = 0` AND `spent_by = transaction_id`.
/// - Other-user row: `spendable = 0` only — `spent_by` FK-references the
///   OWNING user's transactions table rows, so it stays untouched.
///
/// `spending_description` is never written (TS parity: `markUserInputsSpent`
/// writes none — unlike createAction's spend path, create_action.rs
/// `update_output_spent`).
///
/// An empty `input_outpoints` returns an empty transition list with no DB
/// work. Returns the applied transitions for [`restore_inputs_to_spendable`].
async fn mark_user_inputs_spent(
    conn: &mut SqliteConnection,
    user_id: i64,
    transaction_id: i64,
    input_outpoints: &[(String, u32)],
) -> Result<Vec<SpentInputTransition>> {
    let mut transitions: Vec<SpentInputTransition> = Vec::new();
    if input_outpoints.is_empty() {
        return Ok(transitions);
    }

    let now = Utc::now();
    for (source_txid, vout) in input_outpoints {
        let rows = sqlx::query(
            "SELECT output_id, user_id, spendable, spent_by FROM outputs WHERE txid = ? AND vout = ?",
        )
        .bind(source_txid)
        .bind(*vout as i32)
        .fetch_all(&mut *conn)
        .await?;

        for row in rows {
            let output_id: i64 = row.get("output_id");
            let row_user_id: i64 = row.get("user_id");
            let spendable: bool = row.get("spendable");
            let spent_by: Option<i64> = row.get("spent_by");

            // Only currently-spendable rows not claimed by a COMPETING
            // transaction transition (spent_by == this transaction_id is the
            // idempotent merge re-mark).
            if !spendable || !(spent_by.is_none() || spent_by == Some(transaction_id)) {
                continue;
            }

            if row_user_id == user_id {
                sqlx::query(
                    "UPDATE outputs SET spendable = 0, spent_by = ?, updated_at = ? WHERE output_id = ?",
                )
                .bind(transaction_id)
                .bind(now)
                .bind(output_id)
                .execute(&mut *conn)
                .await?;
                transitions.push(SpentInputTransition {
                    output_id,
                    set_spent_by: true,
                });
            } else {
                sqlx::query("UPDATE outputs SET spendable = 0, updated_at = ? WHERE output_id = ?")
                    .bind(now)
                    .bind(output_id)
                    .execute(&mut *conn)
                    .await?;
                transitions.push(SpentInputTransition {
                    output_id,
                    set_spent_by: false,
                });
            }
        }
    }

    Ok(transitions)
}

/// Reverts the spendability transitions recorded by [`mark_user_inputs_spent`].
///
/// TS parity: wallet-toolbox storage/methods/internalizeAction.ts:120-128
/// (`restoreInputsToSpendable`), invoked ONLY on broadcast non-success
/// (:626-636). Reverts ONLY the recorded transitions — rows skipped at mark
/// time (e.g. already spent by a competing transaction) are not in the list,
/// so a competing `spent_by` is never clobbered. An empty list is a no-op;
/// applying the same list twice is harmless (the restore is idempotent).
///
/// Since 0.7.4 no broadcaster's word reaches this: a refusal of the
/// internalize's post is a hint and the coins stay spent by the transaction
/// (bsv-stack-lean #66). Kept with its tests as the transitions' inverse.
#[cfg_attr(not(test), allow(dead_code))]
async fn restore_inputs_to_spendable(
    pool: &sqlx::Pool<sqlx::Sqlite>,
    transitions: &[SpentInputTransition],
) -> Result<()> {
    if transitions.is_empty() {
        return Ok(());
    }

    let now = Utc::now();
    for t in transitions {
        if t.set_spent_by {
            sqlx::query(
                "UPDATE outputs SET spendable = 1, spent_by = NULL, updated_at = ? WHERE output_id = ?",
            )
            .bind(now)
            .bind(t.output_id)
            .execute(pool)
            .await?;
        } else {
            sqlx::query("UPDATE outputs SET spendable = 1, updated_at = ? WHERE output_id = ?")
                .bind(now)
                .bind(t.output_id)
                .execute(pool)
                .await?;
        }
    }

    Ok(())
}

// =============================================================================
// Synchronous Broadcast (new-path internalize)
// =============================================================================

/// Synchronously broadcast a newly internalized (proof-less, non-merge)
/// transaction.
///
/// TS reference (ts-stack@edf6e03): wallet-toolbox
/// src/storage/methods/internalizeAction.ts:700-720 (newInternalize →
/// shareReqsWithWorld; the reference restores the spent inputs and throws
/// WERR_REVIEW_ACTIONS on any non-success, which this crate no longer does
/// since 0.7.4, bsv-stack-lean #66).
/// Posts the already-validated AtomicBEEF as-is — TS: "Skip looking up txids
/// and building an aggregate beef, just this one txid and the already
/// validated atomic beef."
///
/// Outcome classes (as in `send_waiting_transactions` in storage_sqlx.rs):
///
/// - SUCCESS: accepted OR "already known / seen on network". The payer
///   usually broadcast this tx already, so a duplicate-submission ack is the
///   normal case (providers report it with status "success"). The req is
///   advanced 'unsent' -> 'unmined'; the transaction stays 'unproven' and
///   CheckForProofs owns it from here.
/// - EVERY OTHER WORD (a 465 and every other refusal, a double-spend word
///   named or not, an orphan-mempool hold, a transient word, no broadcaster
///   reached): a hint (bsv-stack-lean #66). A refusal is first checked
///   against the status sources (a tx they hold is a success). Otherwise the
///   internalize succeeds, the word is recorded on the req's history, the
///   req stays 'unsent' for the re-ask on the send-waiting cadence, and a
///   competitor the word names is queued for a proof ask. The transaction,
///   its outputs and the coins it spends keep their words. Until 0.7.4 a
///   refusal marked the tx 'failed', its outputs unspendable and its req
///   'invalid', and returned an error.
/// - No services configured: the internalize succeeds and the req stays
///   'unsent' for SendWaiting.
async fn broadcast_new_internalized_req(
    storage: &StorageSqlx,
    txid: &str,
    atomic_beef: &[u8],
) -> Result<()> {
    let services = match storage.get_services() {
        Ok(s) => s,
        Err(_) => {
            tracing::debug!(
                txid = %txid,
                "internalize: no services configured — send_waiting will broadcast"
            );
            return Ok(());
        }
    };

    let txids = [txid.to_string()];
    let results_vec = match services.post_beef(atomic_beef, &txids).await {
        Ok(r) => r,
        Err(e) => {
            storage
                .record_immediate_broadcast_hint(
                    txid,
                    "serviceError",
                    serde_json::json!([{ "error": e.to_string() }]),
                    &[],
                )
                .await?;
            tracing::warn!(
                txid = %txid,
                error = %e,
                "internalize: transient broadcast error — req stays 'unsent', send_waiting will retry"
            );
            return Ok(());
        }
    };

    let success = results_vec.iter().any(|r| r.is_success());

    if !success {
        // Same classification as send_waiting_transactions.
        let is_orphan_mempool = results_vec
            .iter()
            .any(|r| r.txid_results.iter().any(|tr| tr.orphan_mempool));
        let is_double_spend = results_vec.iter().any(|r| {
            r.txid_results
                .iter()
                .any(|tr| tr.double_spend && !tr.orphan_mempool)
        });
        let is_invalid = results_vec.iter().any(|r| {
            r.txid_results.iter().any(|tr| {
                crate::storage::broadcast::is_definitive_rejection(tr)
                    || (!tr.orphan_mempool
                        && !tr.service_error
                        && (tr.status.contains("46") || tr.status.contains("invalid")))
            })
        });
        let refusal = is_double_spend || is_invalid;
        let word = if is_double_spend {
            "doubleSpend"
        } else if is_invalid {
            "invalidTx"
        } else if is_orphan_mempool {
            "orphanMempool"
        } else {
            "serviceError"
        };

        // A refusal: the payer may have already broadcast this tx; a status
        // source that holds it makes it a success.
        let alive = refusal
            && super::process_action::reconcile_tx_status_via_services(&*services, txid).await;

        if !alive {
            let competitors: Vec<String> = results_vec
                .iter()
                .flat_map(|r| r.txid_results.iter())
                .filter_map(|tr| tr.competing_txs.clone())
                .flatten()
                .collect();
            let words = serde_json::Value::from(
                results_vec
                    .iter()
                    .flat_map(|r| {
                        r.txid_results.iter().map(move |tr| {
                            format!(
                                "{}: {} [{}]",
                                r.name,
                                tr.status,
                                tr.data.as_deref().unwrap_or("")
                            )
                        })
                    })
                    .collect::<Vec<_>>(),
            );
            storage
                .record_immediate_broadcast_hint(txid, word, words, &competitors)
                .await?;
            tracing::warn!(
                txid = %txid,
                outcome = word,
                "internalize: broadcast drew no accepting word: a hint; req stays 'unsent', send_waiting will re-ask"
            );
            return Ok(());
        }
        // Refused but held by a status source: fall through to success.
    }

    // Success (accepted, already known, or reconciled-alive): advance the
    // req to 'unmined' so send_waiting never re-broadcasts it and
    // CheckForProofs takes ownership. Matches the send_waiting success
    // transition (req -> 'unmined', tx stays 'unproven').
    #[cfg(test)]
    if storage.take_busy_next_status_write() {
        return Err(crate::error::Error::StoreBusy {
            reason: crate::error::StoreBusyReason::SqliteBusy { code: 5 },
        });
    }
    let now = Utc::now();
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'unmined', updated_at = ? WHERE txid = ? AND status = 'unsent'",
    )
    .bind(now)
    .bind(txid)
    .execute(&mut *storage.writer_conn().await?)
    .await?;

    tracing::info!(
        txid = %txid,
        "internalize: tx broadcast/acknowledged — req advanced to 'unmined'"
    );

    Ok(())
}

// =============================================================================
// Failed Broadcast Cleanup
// =============================================================================

/// Mark an internalized transaction as failed after broadcast failure.
///
/// Unlike outgoing transactions (which restore spent inputs on failure),
/// internalized transactions are *incoming* — their created outputs need to be
/// marked unspendable so they don't poison future transactions.
///
/// This function:
/// 1. Sets the transaction status to 'failed'
/// 2. Marks all outputs created by this transaction as unspendable (spendable = 0)
/// 3. Sets the proven_tx_req status to 'invalid'
///
/// NOTE: restoring the INPUT coins this internalize marked spent (Step 9b,
/// `mark_user_inputs_spent`) is NOT done here — it is transition-scoped and
/// the transitions are only known to the internalize call itself, so the
/// broadcast failure path (`broadcast_new_internalized_req`) calls
/// `restore_inputs_to_spendable` alongside this function. Callers reaching
/// this via the storage trait (txid only) cannot restore inputs.
pub async fn mark_internalized_tx_failed(storage: &StorageSqlx, txid: &str) -> Result<()> {
    let now = Utc::now();

    // 1. Mark transaction as failed
    sqlx::query("UPDATE transactions SET status = 'failed', updated_at = ? WHERE txid = ?")
        .bind(now)
        .bind(txid)
        .execute(&mut *storage.writer_conn().await?)
        .await?;

    // 2. Mark created outputs as unspendable
    // Use a subquery to find the transaction_id, then update outputs for that tx.
    sqlx::query(
        r#"
        UPDATE outputs SET spendable = 0, updated_at = ?
        WHERE txid = ?
        "#,
    )
    .bind(now)
    .bind(txid)
    .execute(&mut *storage.writer_conn().await?)
    .await?;

    // 3. Mark proven_tx_req as invalid
    sqlx::query("UPDATE proven_tx_reqs SET status = 'invalid', updated_at = ? WHERE txid = ?")
        .bind(now)
        .bind(txid)
        .execute(&mut *storage.writer_conn().await?)
        .await?;

    tracing::info!(
        txid = %txid,
        "Marked internalized transaction as failed: tx=failed, outputs=unspendable, proven_tx_req=invalid"
    );

    Ok(())
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::sqlx::StorageSqlx;
    use crate::storage::traits::WalletStorageWriter;
    use bsv_rs::script::{LockingScript, UnlockingScript};
    use bsv_rs::transaction::{
        Beef, MerklePath, MockChainTracker, Transaction, TransactionInput, TransactionOutput,
    };
    use bsv_rs::wallet::{BasketInsertion, InternalizeOutput, WalletPayment};

    /// A sender identity key: a compressed public key (the generator's).
    const SENDER: &str = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798";

    /// Helper to create test storage.
    async fn create_test_storage() -> StorageSqlx {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate(
                "test-wallet",
                "0000000000000000000000000000000000000000000000000000000000000000",
            )
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        // The proof LAG gate is CLOSED on a fresh database (nothing is
        // stored before a header has aged a cycle); these tests exercise the
        // storage of a validated proof, so the gate is open here. The
        // deferral itself is pinned by
        // `a_validated_bump_the_gate_defers_lands_unproven_with_an_unmined_request`.
        crate::storage::MonitorStorage::set_max_acceptable_proof_height(&storage, u32::MAX)
            .await
            .unwrap();
        storage
    }

    /// Test storage with mock services whose chain tracker confirms every
    /// merkle root and no chain tracker of its own: the door verifies an
    /// AtomicBEEF's roots with the services' tracker when the storage has
    /// none, and stores a proof only with the storage's own.
    async fn create_test_storage_with_services() -> StorageSqlx {
        let storage = create_test_storage().await;
        storage.set_services(std::sync::Arc::new(
            crate::services::mock::MockWalletServices::new(),
        ));
        storage
    }

    /// A row with every condition of `is_managed_change_output`: P2PKH,
    /// change, a non-empty derivation prefix and suffix; `provided_by` and
    /// `purpose` as a `createAction` output holds them.
    fn managed_row() -> TableOutput {
        TableOutput {
            output_id: 1,
            user_id: 1,
            transaction_id: 1,
            basket_id: Some(1),
            txid: "00".repeat(32),
            vout: 0,
            satoshis: 1_000,
            locking_script: None,
            script_length: 25,
            script_offset: 0,
            output_type: "P2PKH".to_string(),
            provided_by: "you".to_string(),
            purpose: Some(String::new()),
            output_description: None,
            spent_by: None,
            sequence_number: None,
            spending_description: None,
            spendable: true,
            change: true,
            derivation_prefix: Some("prefix".to_string()),
            derivation_suffix: Some("suffix".to_string()),
            sender_identity_key: None,
            custom_instructions: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    /// The row with every condition is managed change (refused as a basket
    /// insertion), whatever its `provided_by` and `purpose`.
    #[test]
    fn change_with_a_full_derivation_is_managed_whatever_its_provider_and_purpose() {
        assert!(is_managed_change_output(&managed_row()));
        for (provided_by, purpose) in [
            ("storage", Some("change")),
            ("storage", Some("receive")),
            ("you", None),
        ] {
            let mut row = managed_row();
            row.provided_by = provided_by.to_string();
            row.purpose = purpose.map(str::to_string);
            assert!(is_managed_change_output(&row), "{provided_by} {purpose:?}");
        }
    }

    /// A row that is not `P2PKH`, and only that, is not managed change.
    #[test]
    fn a_row_not_p2pkh_is_not_managed_change() {
        let mut row = managed_row();
        row.output_type = "custom".to_string();
        assert!(!is_managed_change_output(&row));
    }

    /// A row that is not change, and only that, is not managed change.
    #[test]
    fn a_row_not_change_is_not_managed_change() {
        let mut row = managed_row();
        row.change = false;
        assert!(!is_managed_change_output(&row));
    }

    /// A row with no derivation prefix (none or empty), and only that, is
    /// not managed change.
    #[test]
    fn a_row_without_a_derivation_prefix_is_not_managed_change() {
        for prefix in [None, Some(String::new())] {
            let mut row = managed_row();
            row.derivation_prefix = prefix.clone();
            assert!(!is_managed_change_output(&row), "{prefix:?}");
        }
    }

    /// A row with no derivation suffix (none or empty), and only that, is
    /// not managed change.
    #[test]
    fn a_row_without_a_derivation_suffix_is_not_managed_change() {
        for suffix in [None, Some(String::new())] {
            let mut row = managed_row();
            row.derivation_suffix = suffix.clone();
            assert!(!is_managed_change_output(&row), "{suffix:?}");
        }
    }

    /// Helper to create a test user.
    async fn create_test_user(storage: &StorageSqlx) -> i64 {
        let (user, _) = storage
            .find_or_insert_user(
                "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798",
            )
            .await
            .unwrap();
        user.user_id
    }

    /// Helper to create a simple test transaction and AtomicBEEF.
    fn create_test_atomic_beef() -> (Vec<u8>, String, u64) {
        create_test_atomic_beef_spending(&test_parent().1, 0)
    }

    /// Locally generated funding parent with a matching raw body and txid,
    /// its output locked by `anyone_lock`, which the input `00` spends.
    fn test_parent() -> (Vec<u8>, String) {
        raw_tx_locked(&[(&"11".repeat(32), 0)], 20_000, &anyone_lock())
    }

    fn merge_test_parent(beef: &mut Beef) {
        let (raw, txid) = test_parent();
        let bump = beef.merge_bump(MerklePath::from_coinbase_txid(&txid, PROVEN_HEIGHT));
        beef.merge_raw_tx(raw, Some(bump));
    }

    /// Variant of `create_test_atomic_beef` whose single input spends the
    /// given outpoint — used to build an externally-authored tx that consumes
    /// a SEEDED wallet UTXO (the Calgooon/btc-relay-rs#16 incident shape).
    fn create_test_atomic_beef_spending(
        source_txid: &str,
        source_vout: u32,
    ) -> (Vec<u8>, String, u64) {
        // Create a simple transaction
        let mut tx = Transaction::new();
        tx.version = 1;
        tx.lock_time = 0;

        // Add the input spending the requested outpoint
        let mut input = TransactionInput::new(source_txid.to_string(), source_vout);
        input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        tx.inputs.push(input);

        // Add a P2PKH output with 10000 satoshis
        let satoshis = 10000u64;
        let output = TransactionOutput {
            satoshis: Some(satoshis),
            locking_script: LockingScript::from_hex(
                "76a914000000000000000000000000000000000000000088ac",
            )
            .unwrap(),
            change: false,
        };
        tx.outputs.push(output);

        let txid = tx.id();

        // Create BEEF with this transaction
        let mut beef = Beef::new();
        // The unmined subject spends a full parent anchored by a synthetic
        // single-leaf proof. The subject itself has no BUMP.
        merge_test_parent(&mut beef);
        beef.merge_transaction(tx);

        // Use to_binary_atomic to create AtomicBEEF format with embedded txid
        let beef_bytes = beef.to_binary_atomic(&txid).unwrap();

        (beef_bytes, txid, satoshis)
    }

    #[test]
    fn test_parse_transaction_status() {
        assert_eq!(
            parse_transaction_status("completed"),
            TransactionStatus::Completed
        );
        assert_eq!(
            parse_transaction_status("unproven"),
            TransactionStatus::Unproven
        );
        assert_eq!(
            parse_transaction_status("nosend"),
            TransactionStatus::NoSend
        );
    }

    #[test]
    fn test_validate_merge_status_allowed() {
        // TS parity (internalizeAction.ts:327-332): completed / unproven /
        // sending / nosend are the valid merge targets.
        assert!(validate_merge_status(&TransactionStatus::Completed).is_ok());
        assert!(validate_merge_status(&TransactionStatus::Unproven).is_ok());
        assert!(validate_merge_status(&TransactionStatus::Sending).is_ok());
        assert!(validate_merge_status(&TransactionStatus::NoSend).is_ok());
    }

    #[test]
    fn test_validate_merge_status_not_allowed() {
        assert!(validate_merge_status(&TransactionStatus::Unsigned).is_err());
        assert!(validate_merge_status(&TransactionStatus::Failed).is_err());
    }

    #[tokio::test]
    async fn test_internalize_wallet_payment_happy_path() {
        let storage = create_test_storage_with_services().await;
        let user_id = create_test_user(&storage).await;

        let (beef_bytes, txid, satoshis) = create_test_atomic_beef();

        let args = InternalizeActionArgs {
            tx: beef_bytes,
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                payment_remittance: Some(WalletPayment {
                    derivation_prefix: "test_prefix".to_string(),
                    derivation_suffix: "test_suffix".to_string(),
                    sender_identity_key: SENDER.to_string(),
                }),
                insertion_remittance: None,
            }],
            description: "Test wallet payment".to_string(),
            labels: Some(vec!["payment".to_string()]),
            seek_permission: None,
        };

        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        assert!(result.base.accepted);
        assert!(!result.is_merge);
        assert_eq!(result.txid, txid);
        assert_eq!(result.satoshis, satoshis as i64);
    }

    #[tokio::test]
    async fn test_internalize_basket_insertion_happy_path() {
        let storage = create_test_storage_with_services().await;
        let user_id = create_test_user(&storage).await;

        let (beef_bytes, txid, _satoshis) = create_test_atomic_beef();

        let args = InternalizeActionArgs {
            tx: beef_bytes,
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: BASKET_INSERTION_PROTOCOL.to_string(),
                payment_remittance: None,
                insertion_remittance: Some(BasketInsertion {
                    basket: "custom_basket".to_string(),
                    custom_instructions: Some("custom instructions".to_string()),
                    tags: Some(vec!["tag1".to_string(), "tag2".to_string()]),
                }),
            }],
            description: "Test basket insertion".to_string(),
            labels: None,
            seek_permission: None,
        };

        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        assert!(result.base.accepted);
        assert!(!result.is_merge);
        assert_eq!(result.txid, txid);
        assert_eq!(result.satoshis, 0);
    }

    // =========================================================================
    // The door's refusals name invalid bytes (bsv-rs 0.4.1's streaming reader)
    //
    // A refusal is for invalid bytes only, with the offset of the byte and the
    // kind; a valid BEEF is never refused for its size or its counts.
    // =========================================================================

    /// One output, OP_TRUE, and the inputs given: the raw bytes and the txid.
    fn raw_tx_spending(inputs: &[(&str, u32)], satoshis: u64) -> (Vec<u8>, String) {
        raw_tx_locked(inputs, satoshis, &[0x51])
    }

    /// A lock the input `00` spends under the node's word: push 20 bytes,
    /// drop them, drop the empty push, push one (the 0.14 line's fixture
    /// lock).
    fn anyone_lock() -> Vec<u8> {
        let mut script = vec![0x14];
        script.extend([0u8; 20]);
        script.extend([0x75, 0x75, 0x51]);
        script
    }

    /// `raw_tx_spending` with its one output locked by `lock`.
    fn raw_tx_locked(inputs: &[(&str, u32)], satoshis: u64, lock: &[u8]) -> (Vec<u8>, String) {
        let mut raw: Vec<u8> = Vec::new();
        raw.extend_from_slice(&1u32.to_le_bytes());
        raw.push(inputs.len() as u8);
        for (txid, vout) in inputs {
            let mut prev = hex::decode(txid).unwrap();
            prev.reverse();
            raw.extend_from_slice(&prev);
            raw.extend_from_slice(&vout.to_le_bytes());
            raw.push(0);
            raw.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
        }
        raw.push(1);
        raw.extend_from_slice(&satoshis.to_le_bytes());
        raw.push(lock.len() as u8);
        raw.extend_from_slice(lock);
        raw.extend_from_slice(&0u32.to_le_bytes());
        let mut h = bsv_rs::primitives::hash::sha256d(&raw);
        h.reverse();
        (raw, hex::encode(h))
    }

    fn insert_output_zero() -> Vec<InternalizeOutput> {
        vec![InternalizeOutput {
            output_index: 0,
            protocol: BASKET_INSERTION_PROTOCOL.to_string(),
            payment_remittance: None,
            insertion_remittance: Some(BasketInsertion {
                basket: "door-witness".to_string(),
                custom_instructions: None,
                tags: None,
            }),
        }]
    }

    #[tokio::test]
    async fn a_transaction_with_no_input_is_refused_at_its_offset() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;

        let (raw, txid) = raw_tx_spending(&[], 1_000);
        let mut beef = Beef::new();
        beef.merge_raw_tx(raw, None);
        let bytes = beef.to_binary_atomic(&txid).unwrap();

        let err = internalize_action_internal(
            &storage,
            user_id,
            InternalizeActionArgs {
                tx: bytes,
                outputs: insert_output_zero(),
                description: "a transaction with no input".to_string(),
                labels: None,
                seek_permission: None,
            },
        )
        .await
        .expect_err("a transaction with no input is invalid bytes");
        // The Atomic prefix (36), the version (4), the two counts (1 + 1),
        // the format byte (1): the raw transaction's leading byte is 43.
        assert_eq!(err.to_string(), "Invalid BEEF at byte 43: NoInputs");
        assert!(matches!(
            err,
            Error::InvalidBeef {
                offset: 43,
                kind: bsv_rs::transaction::Kind::NoInputs
            }
        ));
    }

    #[tokio::test]
    async fn a_cut_beef_is_refused_at_the_field_that_ran_out() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;

        let (mut bytes, _txid, _sats) = create_test_atomic_beef();
        let full = bytes.len();
        bytes.pop();

        let err = internalize_action_internal(
            &storage,
            user_id,
            InternalizeActionArgs {
                tx: bytes,
                outputs: insert_output_zero(),
                description: "a cut BEEF".to_string(),
                labels: None,
                seek_permission: None,
            },
        )
        .await
        .expect_err("a cut BEEF is invalid bytes");
        // The last field is the lock time, four bytes from the end.
        assert_eq!(
            err.to_string(),
            format!("Invalid BEEF at byte {}: Truncated", full - 4)
        );
        assert!(matches!(
            err,
            Error::InvalidBeef { offset, kind: bsv_rs::transaction::Kind::Truncated }
                if offset == (full - 4) as u64
        ));
    }

    /// No former bound: an Atomic BEEF of 1,001 transactions (an anchor its
    /// BUMP proves and 1,000 unproven links) is read and internalized. Over
    /// the reference's depth of 12 and the middleware's former 128.
    #[tokio::test]
    async fn a_deep_valid_beef_is_internalized() {
        let storage = create_test_storage_with_services().await;
        let user_id = create_test_user(&storage).await;

        let (anchor, anchor_txid) = raw_tx_spending(&[(&"00".repeat(32), 0xffff_ffff)], 50_000);
        let mut beef = Beef::new();
        let bump = beef.merge_bump(MerklePath::from_coinbase_txid(&anchor_txid, 900_000));
        beef.merge_raw_tx(anchor, Some(bump));
        let mut parent = anchor_txid;
        for i in 0..1_000u64 {
            let (raw, txid) = raw_tx_spending(&[(&parent, 0)], 49_000 - i);
            beef.merge_raw_tx(raw, None);
            parent = txid;
        }
        let bytes = beef.to_binary_atomic(&parent).unwrap();

        let result = internalize_action_internal(
            &storage,
            user_id,
            InternalizeActionArgs {
                tx: bytes,
                outputs: insert_output_zero(),
                description: "a deep valid BEEF".to_string(),
                labels: None,
                seek_permission: None,
            },
        )
        .await
        .expect("a valid BEEF is never refused for its counts");
        assert!(result.base.accepted);
        assert_eq!(result.txid, parent);
    }

    #[tokio::test]
    async fn test_internalize_invalid_beef() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;

        let args = InternalizeActionArgs {
            tx: vec![0x00, 0x01, 0x02, 0x03],
            outputs: vec![],
            description: "Invalid BEEF test".to_string(),
            labels: None,
            seek_permission: None,
        };

        let result = internalize_action_internal(&storage, user_id, args).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_internalize_output_index_out_of_range() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;

        let (beef_bytes, _txid, _satoshis) = create_test_atomic_beef();

        let args = InternalizeActionArgs {
            tx: beef_bytes,
            outputs: vec![InternalizeOutput {
                output_index: 999,
                protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                payment_remittance: Some(WalletPayment {
                    derivation_prefix: "prefix".to_string(),
                    derivation_suffix: "suffix".to_string(),
                    sender_identity_key: SENDER.to_string(),
                }),
                insertion_remittance: None,
            }],
            description: "Out of range test".to_string(),
            labels: None,
            seek_permission: None,
        };

        let result = internalize_action_internal(&storage, user_id, args).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_internalize_existing_transaction_merge() {
        let storage = create_test_storage_with_services().await;
        let user_id = create_test_user(&storage).await;

        let (beef_bytes, _txid, satoshis) = create_test_atomic_beef();

        // First internalization
        let args1 = InternalizeActionArgs {
            tx: beef_bytes.clone(),
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                payment_remittance: Some(WalletPayment {
                    derivation_prefix: "prefix1".to_string(),
                    derivation_suffix: "suffix1".to_string(),
                    sender_identity_key: SENDER.to_string(),
                }),
                insertion_remittance: None,
            }],
            description: "First internalization".to_string(),
            labels: Some(vec!["label1".to_string()]),
            seek_permission: None,
        };

        let result1 = internalize_action_internal(&storage, user_id, args1)
            .await
            .unwrap();

        assert!(!result1.is_merge);
        assert_eq!(result1.satoshis, satoshis as i64);

        // Second internalization (merge)
        let args2 = InternalizeActionArgs {
            tx: beef_bytes,
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                payment_remittance: Some(WalletPayment {
                    derivation_prefix: "prefix2".to_string(),
                    derivation_suffix: "suffix2".to_string(),
                    sender_identity_key: SENDER.to_string(),
                }),
                insertion_remittance: None,
            }],
            description: "Second internalization".to_string(),
            labels: Some(vec!["label2".to_string()]),
            seek_permission: None,
        };

        let result2 = internalize_action_internal(&storage, user_id, args2)
            .await
            .unwrap();

        assert!(result2.is_merge);
        // Already a change output, so ignored (0 satoshi change)
        assert_eq!(result2.satoshis, 0);
    }

    /// A wallet payment is wallet-managed change: a basket insertion naming
    /// it again is refused with the reference's sentence and the row keeps
    /// its change, type and derivation (wallet-toolbox storage
    /// `internalizeAction.ts`, `validateBasketMerges`, ts-stack 4d0ea63c8).
    #[tokio::test]
    async fn a_wallet_payment_named_again_as_a_basket_insertion_is_refused() {
        let storage = create_test_storage_with_services().await;
        let user_id = create_test_user(&storage).await;

        let (beef_bytes, _txid, satoshis) = create_test_atomic_beef();

        // First as wallet payment
        let args1 = InternalizeActionArgs {
            tx: beef_bytes.clone(),
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                payment_remittance: Some(WalletPayment {
                    derivation_prefix: "prefix".to_string(),
                    derivation_suffix: "suffix".to_string(),
                    sender_identity_key: SENDER.to_string(),
                }),
                insertion_remittance: None,
            }],
            description: "First - as change".to_string(),
            labels: None,
            seek_permission: None,
        };

        let result1 = internalize_action_internal(&storage, user_id, args1)
            .await
            .unwrap();

        assert!(!result1.is_merge);
        assert_eq!(result1.satoshis, satoshis as i64);

        // Second - the same output named by a basket insertion
        let args2 = InternalizeActionArgs {
            tx: beef_bytes,
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: BASKET_INSERTION_PROTOCOL.to_string(),
                payment_remittance: None,
                insertion_remittance: Some(BasketInsertion {
                    basket: "custom_basket".to_string(),
                    custom_instructions: None,
                    tags: None,
                }),
            }],
            description: "Second - switch to custom".to_string(),
            labels: None,
            seek_permission: None,
        };

        let row = |storage: &StorageSqlx| {
            let pool = storage.writer().clone();
            async move {
                sqlx::query_as::<_, (i64, String, Option<String>, Option<String>, Option<String>, Option<i64>)>(
                    "SELECT change, type, derivation_prefix, derivation_suffix, sender_identity_key, basket_id FROM outputs WHERE vout = 0",
                )
                .fetch_one(&pool)
                .await
                .unwrap()
            }
        };
        let before = row(&storage).await;

        let refused = internalize_action_internal(&storage, user_id, args2).await;
        match refused {
            Err(e @ Error::ValidationError(_)) => assert_eq!(
                e.to_string(),
                "Validation error: The outputs parameter must be output 0 is wallet-managed change and cannot be reclassified as a basket insertion"
            ),
            other => panic!("not refused: {:?}", other.map(|r| r.satoshis)),
        }
        assert_eq!(row(&storage).await, before, "the row is untouched");
        assert_eq!(before.0, 1, "still change");
    }

    #[tokio::test]
    async fn test_internalize_add_labels_during_merge() {
        let storage = create_test_storage_with_services().await;
        let user_id = create_test_user(&storage).await;

        let (beef_bytes, txid, _satoshis) = create_test_atomic_beef();

        // First with one label
        let args1 = InternalizeActionArgs {
            tx: beef_bytes.clone(),
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                payment_remittance: Some(WalletPayment {
                    derivation_prefix: "prefix".to_string(),
                    derivation_suffix: "suffix".to_string(),
                    sender_identity_key: SENDER.to_string(),
                }),
                insertion_remittance: None,
            }],
            description: "First".to_string(),
            labels: Some(vec!["initial_label".to_string()]),
            seek_permission: None,
        };

        internalize_action_internal(&storage, user_id, args1)
            .await
            .unwrap();

        // Second with another label
        let args2 = InternalizeActionArgs {
            tx: beef_bytes,
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                payment_remittance: Some(WalletPayment {
                    derivation_prefix: "prefix".to_string(),
                    derivation_suffix: "suffix".to_string(),
                    sender_identity_key: SENDER.to_string(),
                }),
                insertion_remittance: None,
            }],
            description: "Second".to_string(),
            labels: Some(vec!["added_label".to_string()]),
            seek_permission: None,
        };

        let result2 = internalize_action_internal(&storage, user_id, args2)
            .await
            .unwrap();

        assert!(result2.is_merge);

        // Verify both labels exist
        let labels: Vec<String> = sqlx::query_scalar(
            r#"
            SELECT l.label FROM tx_labels l
            JOIN tx_labels_map m ON l.tx_label_id = m.tx_label_id
            JOIN transactions t ON m.transaction_id = t.transaction_id
            WHERE t.txid = ? AND t.user_id = ?
            ORDER BY l.label
            "#,
        )
        .bind(&txid)
        .bind(user_id)
        .fetch_all(storage.pool())
        .await
        .unwrap();

        assert_eq!(labels.len(), 2);
        assert!(labels.contains(&"added_label".to_string()));
        assert!(labels.contains(&"initial_label".to_string()));
    }

    #[tokio::test]
    async fn test_internalize_multiple_outputs() {
        let storage = create_test_storage_with_services().await;
        let user_id = create_test_user(&storage).await;

        // Create a transaction with multiple outputs
        let mut tx = Transaction::new();
        tx.version = 1;
        tx.lock_time = 0;

        let mut input = TransactionInput::new(test_parent().1, 0);
        input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        tx.inputs.push(input);

        tx.outputs.push(TransactionOutput {
            satoshis: Some(10000),
            locking_script: LockingScript::from_hex(
                "76a914000000000000000000000000000000000000000088ac",
            )
            .unwrap(),
            change: false,
        });

        tx.outputs.push(TransactionOutput {
            satoshis: Some(5000),
            locking_script: LockingScript::from_hex(
                "76a914010101010101010101010101010101010101010188ac",
            )
            .unwrap(),
            change: false,
        });

        let txid = tx.id();

        let mut beef = Beef::new();
        // The unmined subject spends a full parent anchored by a synthetic
        // single-leaf proof. The subject itself has no BUMP.
        merge_test_parent(&mut beef);
        beef.merge_transaction(tx);
        // Use to_binary_atomic to create AtomicBEEF format
        let beef_bytes = beef.to_binary_atomic(&txid).unwrap();

        let args = InternalizeActionArgs {
            tx: beef_bytes,
            outputs: vec![
                InternalizeOutput {
                    output_index: 0,
                    protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                    payment_remittance: Some(WalletPayment {
                        derivation_prefix: "prefix0".to_string(),
                        derivation_suffix: "suffix0".to_string(),
                        sender_identity_key: SENDER.to_string(),
                    }),
                    insertion_remittance: None,
                },
                InternalizeOutput {
                    output_index: 1,
                    protocol: BASKET_INSERTION_PROTOCOL.to_string(),
                    payment_remittance: None,
                    insertion_remittance: Some(BasketInsertion {
                        basket: "custom".to_string(),
                        custom_instructions: None,
                        tags: Some(vec!["multi_tag".to_string()]),
                    }),
                },
            ],
            description: "Multiple outputs test".to_string(),
            labels: None,
            seek_permission: None,
        };

        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        assert!(result.base.accepted);
        assert!(!result.is_merge);
        // Only wallet payment adds to satoshis
        assert_eq!(result.satoshis, 10000);

        // Verify both outputs were created
        let output_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM outputs WHERE user_id = ? AND txid = ?")
                .bind(user_id)
                .bind(&txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();

        assert_eq!(output_count, 2);
    }

    // =========================================================================
    // Fix 1/Fix 2 parity tests: synchronous broadcast + merge lifecycle
    // =========================================================================

    use crate::services::mock::MockWalletServicesBuilder;
    use crate::storage::traits::WalletStorageProvider;
    use std::sync::Arc;

    fn wallet_payment_args(beef_bytes: Vec<u8>, description: &str) -> InternalizeActionArgs {
        InternalizeActionArgs {
            tx: beef_bytes,
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                payment_remittance: Some(WalletPayment {
                    derivation_prefix: "test_prefix".to_string(),
                    derivation_suffix: "test_suffix".to_string(),
                    sender_identity_key: SENDER.to_string(),
                }),
                insertion_remittance: None,
            }],
            description: description.to_string(),
            labels: None,
            seek_permission: None,
        }
    }

    /// Test height used by every proof-bearing internalize fixture.
    const PROVEN_HEIGHT: u32 = 800_123;

    /// Builds an AtomicBEEF for a single tx that CARRIES a BUMP proving it,
    /// plus a `MockChainTracker` that confirms that BUMP's root at its height.
    ///
    /// The BUMP is a single-leaf (coinbase-shaped) path, so its computed root
    /// is the txid itself and the leaf offset is 0 — both deterministic.
    fn create_proven_atomic_beef() -> (Vec<u8>, String, u64, MerklePath, MockChainTracker) {
        let mut tx = Transaction::new();
        tx.version = 1;
        tx.lock_time = 0;

        let mut input = TransactionInput::new(
            "0000000000000000000000000000000000000000000000000000000000000000".to_string(),
            0,
        );
        input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        tx.inputs.push(input);

        let satoshis = 10000u64;
        tx.outputs.push(TransactionOutput {
            satoshis: Some(satoshis),
            locking_script: LockingScript::from_hex(
                "76a914000000000000000000000000000000000000000088ac",
            )
            .unwrap(),
            change: false,
        });

        let txid = tx.id();
        let raw_tx = tx.to_binary();

        let bump = MerklePath::from_coinbase_txid(&txid, PROVEN_HEIGHT);
        let merkle_root = bump.compute_root(Some(&txid)).unwrap();

        let mut beef = Beef::new();
        let bump_index = beef.merge_bump(bump.clone());
        beef.merge_raw_tx(raw_tx, Some(bump_index));

        let beef_bytes = beef.to_binary_atomic(&txid).unwrap();

        let mut tracker = MockChainTracker::new(PROVEN_HEIGHT + 6);
        tracker.add_root(PROVEN_HEIGHT, merkle_root);

        (beef_bytes, txid, satoshis, bump, tracker)
    }

    /// The whole `proven_txs` row recorded for a txid, if any.
    async fn proven_tx_row(
        storage: &StorageSqlx,
        txid: &str,
    ) -> Option<(i64, i64, i64, String, Vec<u8>, Vec<u8>)> {
        sqlx::query_as(
            "SELECT proven_tx_id, height, idx, merkle_root, merkle_path, raw_tx \
             FROM proven_txs WHERE txid = ?",
        )
        .bind(txid)
        .fetch_optional(storage.pool())
        .await
        .unwrap()
    }

    async fn tx_proven_tx_id(storage: &StorageSqlx, txid: &str) -> Option<i64> {
        sqlx::query_scalar("SELECT proven_tx_id FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_one(storage.pool())
            .await
            .unwrap()
    }

    async fn req_proven_tx_id(storage: &StorageSqlx, txid: &str) -> Option<i64> {
        sqlx::query_scalar("SELECT proven_tx_id FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_one(storage.pool())
            .await
            .unwrap()
    }

    /// The invariant issue #8 restores, asserted against the whole DB:
    /// a `completed` transaction ALWAYS has a linked `proven_tx_id`.
    async fn assert_completed_implies_proven(storage: &StorageSqlx) {
        let unlinked: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM transactions WHERE status = 'completed' AND proven_tx_id IS NULL",
        )
        .fetch_one(storage.pool())
        .await
        .unwrap();
        assert_eq!(
            unlinked, 0,
            "'completed' must imply a linked proven_tx_id (issue #8)"
        );
    }

    /// Every tx that is not yet proven must have a req in a status the
    /// CheckForProofs backstop actually queries, or a status that hands off to
    /// one (`unsent` -> SendWaiting -> `unmined`). A tx with NO req at all is
    /// permanently unprovable.
    async fn assert_unproven_is_reachable(storage: &StorageSqlx) {
        let orphaned: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM transactions t \
             WHERE t.proven_tx_id IS NULL \
               AND NOT EXISTS (SELECT 1 FROM proven_tx_reqs r WHERE r.txid = t.txid)",
        )
        .fetch_one(storage.pool())
        .await
        .unwrap();
        assert_eq!(
            orphaned, 0,
            "an unproven tx with no proven_tx_req can never be proven (issue #8)"
        );
    }

    async fn req_status(storage: &StorageSqlx, txid: &str) -> Option<String> {
        sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(storage.pool())
            .await
            .unwrap()
    }

    async fn tx_status(storage: &StorageSqlx, user_id: i64, txid: &str) -> Option<String> {
        sqlx::query_scalar("SELECT status FROM transactions WHERE user_id = ? AND txid = ?")
            .bind(user_id)
            .bind(txid)
            .fetch_optional(storage.pool())
            .await
            .unwrap()
    }

    /// Replicates the coin-selection predicate from create_action.rs
    /// `allocate_change_input`: default basket, change=1, spendable=1,
    /// spent_by IS NULL, t.status IN ('completed','unproven').
    async fn count_selectable_coins(storage: &StorageSqlx, user_id: i64) -> i64 {
        sqlx::query_scalar(
            r#"
            SELECT COUNT(*)
            FROM outputs o
            JOIN transactions t ON o.transaction_id = t.transaction_id
            JOIN output_baskets b ON o.basket_id = b.basket_id
            WHERE o.user_id = ?
              AND b.name = 'default'
              AND o.change = 1
              AND o.spendable = 1
              AND o.spent_by IS NULL
              AND t.status IN ('completed', 'unproven')
            "#,
        )
        .bind(user_id)
        .fetch_one(storage.pool())
        .await
        .unwrap()
    }

    /// Inserts a pre-existing transaction row (fixture for merge tests).
    async fn insert_existing_tx(
        storage: &StorageSqlx,
        user_id: i64,
        txid: &str,
        status: &str,
    ) -> i64 {
        let now = Utc::now();
        let result = sqlx::query(
            r#"
            INSERT INTO transactions (
                user_id, txid, status, reference, description, satoshis,
                version, lock_time, is_outgoing, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, 'pre-existing tx', 0, 1, 0, 1, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(txid)
        .bind(status)
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .unwrap();
        result.last_insert_rowid()
    }

    /// Inserts a pre-existing proven_tx_req row (fixture for merge tests).
    async fn insert_req(storage: &StorageSqlx, txid: &str, status: &str) {
        let now = Utc::now();
        sqlx::query(
            r#"
            INSERT INTO proven_tx_reqs (
                txid, status, attempts, history, notify, notified, raw_tx, created_at, updated_at
            )
            VALUES (?, ?, 0, '{}', '{}', 0, X'00', ?, ?)
            "#,
        )
        .bind(txid)
        .bind(status)
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .unwrap();
    }

    /// New-path internalize + broadcast success: req advances 'unsent' ->
    /// 'unmined' (send_waiting will never re-broadcast), tx stays 'unproven',
    /// and the coin is immediately selectable.
    #[tokio::test]
    async fn test_new_internalize_broadcast_success_advances_req() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, _satoshis) = create_test_atomic_beef();

        let mock = MockWalletServicesBuilder::default()
            .post_beef_success()
            .build();
        WalletStorageProvider::set_services(&storage, Arc::new(mock));

        let args = wallet_payment_args(beef_bytes, "broadcast success");
        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        assert!(result.base.accepted);
        assert_eq!(
            req_status(&storage, &txid).await.as_deref(),
            Some("unmined")
        );
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("unproven")
        );
        assert_eq!(count_selectable_coins(&storage, user_id).await, 1);
    }

    /// New-path internalize + "already known" broadcast response: the payer
    /// usually broadcast this tx already — a duplicate-submission ack counts
    /// as success exactly like an acceptance.
    #[tokio::test]
    async fn test_new_internalize_already_known_counts_as_success() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, _satoshis) = create_test_atomic_beef();

        let mock = MockWalletServicesBuilder::default()
            .post_beef_already_known(&txid)
            .build();
        WalletStorageProvider::set_services(&storage, Arc::new(mock));

        let args = wallet_payment_args(beef_bytes, "already known");
        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        assert!(result.base.accepted);
        assert_eq!(
            req_status(&storage, &txid).await.as_deref(),
            Some("unmined")
        );
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("unproven")
        );
        assert_eq!(count_selectable_coins(&storage, user_id).await, 1);
    }

    /// New-path internalize + transient broadcast error: the internalize
    /// still succeeds, the req stays 'unsent' (SendWaiting is the documented
    /// retry backstop), and the coin is selectable.
    #[tokio::test]
    async fn test_new_internalize_transient_error_defers_to_send_waiting() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, _satoshis) = create_test_atomic_beef();

        let mock = MockWalletServicesBuilder::default()
            .post_beef_network_error("connection refused")
            .build();
        WalletStorageProvider::set_services(&storage, Arc::new(mock));

        let args = wallet_payment_args(beef_bytes, "transient error");
        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        assert!(result.base.accepted);
        assert_eq!(req_status(&storage, &txid).await.as_deref(), Some("unsent"));
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("unproven")
        );
        assert_eq!(count_selectable_coins(&storage, user_id).await, 1);
    }

    /// New-path internalize + a double-spend word no status source
    /// contradicts: a hint (bsv-stack-lean #66). The internalize succeeds,
    /// the req stays 'unsent' for the re-ask with the word on its history,
    /// and the tx and its outputs keep their words. Until 0.7.4 it errored
    /// and wrote the tx 'failed', its outputs unspendable.
    #[tokio::test]
    async fn test_new_internalize_double_spend_word_is_a_hint() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, _satoshis) = create_test_atomic_beef();

        // Default get_status_for_txids mock returns no results: no status
        // source holds the tx.
        let mock = MockWalletServicesBuilder::default()
            .post_beef_double_spend(&txid, "competing_txid")
            .build();
        WalletStorageProvider::set_services(&storage, Arc::new(mock));

        let args = wallet_payment_args(beef_bytes, "double spend");
        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        assert!(result.base.accepted);
        assert_eq!(req_status(&storage, &txid).await.as_deref(), Some("unsent"));
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("unproven")
        );
        assert_eq!(count_selectable_coins(&storage, user_id).await, 1);
    }

    /// Merge into a pre-existing 'nosend' tx without proof: tx is promoted
    /// to 'unproven' and the 'nosend' req is advanced to 'unmined'
    /// (TS mergedInternalize wasNoSend parity, internalizeAction.ts:526-554).
    /// The merged coin becomes selectable.
    #[tokio::test]
    async fn test_merge_nosend_promotes_tx_and_advances_req() {
        let storage = create_test_storage_with_services().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, _satoshis) = create_test_atomic_beef();

        insert_existing_tx(&storage, user_id, &txid, "nosend").await;
        insert_req(&storage, &txid, "nosend").await;

        let args = wallet_payment_args(beef_bytes, "merge into nosend");
        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        assert!(result.is_merge);
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("unproven")
        );
        assert_eq!(
            req_status(&storage, &txid).await.as_deref(),
            Some("unmined")
        );
        assert_eq!(count_selectable_coins(&storage, user_id).await, 1);
    }

    /// Merge into a 'nosend' tx that has no proven_tx_req at all: a req is
    /// created directly as 'unmined' so CheckForProofs tracks the
    /// externally-broadcast txid.
    #[tokio::test]
    async fn test_merge_nosend_without_req_creates_unmined_req() {
        let storage = create_test_storage_with_services().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, _satoshis) = create_test_atomic_beef();

        insert_existing_tx(&storage, user_id, &txid, "nosend").await;

        let args = wallet_payment_args(beef_bytes, "merge into nosend, no req");
        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        assert!(result.is_merge);
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("unproven")
        );
        assert_eq!(
            req_status(&storage, &txid).await.as_deref(),
            Some("unmined")
        );

        // The created req must carry the raw tx for later BEEF building.
        let raw_tx: Vec<u8> =
            sqlx::query_scalar("SELECT raw_tx FROM proven_tx_reqs WHERE txid = ?")
                .bind(&txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        assert!(!raw_tx.is_empty());
        assert_eq!(count_selectable_coins(&storage, user_id).await, 1);
    }

    /// Merge into a 'sending' tx is accepted (TS status validation allows
    /// it) but NOT advanced — SendWaiting owns the in-flight broadcast
    /// (TS parity: the advance is gated on `wasNoSend`).
    #[tokio::test]
    async fn test_merge_sending_accepted_but_not_advanced() {
        let storage = create_test_storage_with_services().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, _satoshis) = create_test_atomic_beef();

        insert_existing_tx(&storage, user_id, &txid, "sending").await;
        insert_req(&storage, &txid, "sending").await;

        let args = wallet_payment_args(beef_bytes, "merge into sending");
        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        assert!(result.is_merge);
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("sending")
        );
        assert_eq!(
            req_status(&storage, &txid).await.as_deref(),
            Some("sending")
        );
    }

    /// Merge into a tx with a status outside completed/unproven/sending/
    /// nosend is an error (TS parity, internalizeAction.ts:327-332).
    #[tokio::test]
    async fn test_merge_invalid_preexisting_status_errors() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, _satoshis) = create_test_atomic_beef();

        insert_existing_tx(&storage, user_id, &txid, "failed").await;

        let args = wallet_payment_args(beef_bytes, "merge into failed");
        let result = internalize_action_internal(&storage, user_id, args).await;

        assert!(result.is_err(), "merging into a 'failed' tx must error");
    }

    // =========================================================================
    // Proof-linkage tests — issue #8.
    //
    // TS parity target: internalizeAction.ts:586-588 (newInternalize) and
    // :547-556 (mergedInternalize) both call `findOrInsertProvenTxFromBump`
    // before writing the transaction, so 'completed' implies a linked provenTx
    // BY CONSTRUCTION (:423-427 findOrInsertTargetTransaction).
    // =========================================================================

    /// A proof-bearing internalize whose BUMP the ChainTracker CONFIRMS must
    /// record a `proven_txs` row and link it from the transaction. Before the
    /// fix this produced `status='completed'` with `proven_tx_id` NULL and no
    /// `proven_tx_req` at all — permanently unprovable, because
    /// `transactions.proven_tx_id` is only ever written by
    /// `ingest_merkle_proof`, which is only reached over req rows.
    #[tokio::test]
    async fn test_new_internalize_validated_bump_links_proven_tx() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, satoshis, bump, tracker) = create_proven_atomic_beef();
        storage.set_chain_tracker(Arc::new(tracker)).await;

        let args = wallet_payment_args(beef_bytes, "proof-bearing internalize");
        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        assert!(result.base.accepted);
        assert!(!result.is_merge);
        assert_eq!(result.satoshis, satoshis as i64);

        // 'completed' is only legitimate WITH the link.
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("completed")
        );
        let linked = tx_proven_tx_id(&storage, &txid).await;
        assert!(
            linked.is_some(),
            "a 'completed' internalized tx must link proven_tx_id"
        );

        // ...and the row it links to must be the BEEF's own BUMP.
        let (proven_tx_id, height, idx, merkle_root, merkle_path, raw_tx) =
            proven_tx_row(&storage, &txid)
                .await
                .expect("proven_txs row must exist");
        assert_eq!(Some(proven_tx_id), linked);
        assert_eq!(height, PROVEN_HEIGHT as i64);
        assert_eq!(idx, 0, "single-leaf BUMP puts the txid at offset 0");
        assert_eq!(merkle_root, bump.compute_root(Some(&txid)).unwrap());
        assert_eq!(merkle_path, bump.to_binary());
        assert!(!raw_tx.is_empty(), "proven_txs.raw_tx must be populated");

        // A proven tx needs no req (nothing left to fetch) — TS parity:
        // the `if (pr.proven == null)` gate at internalizeAction.ts:597.
        assert_eq!(req_status(&storage, &txid).await, None);

        assert_completed_implies_proven(&storage).await;
        assert_eq!(count_selectable_coins(&storage, user_id).await, 1);
    }

    /// F8 of the reorg review: a VALIDATED BUMP the proof LAG gate defers
    /// (the block is newer than the last processed header, or no header has
    /// been processed yet) stores no proof row and lands the transaction
    /// exactly where an unconfirmable BUMP lands it: 'unproven', reachable,
    /// with an 'unmined' request carrying its bytes. The payment is never
    /// rejected, and the coin is selectable.
    #[tokio::test]
    async fn a_validated_bump_the_gate_defers_lands_unproven_with_an_unmined_request() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, satoshis, _bump, tracker) = create_proven_atomic_beef();
        storage.set_chain_tracker(Arc::new(tracker)).await;
        // The gate sits one block below the proof's height.
        crate::storage::MonitorStorage::set_max_acceptable_proof_height(
            &storage,
            PROVEN_HEIGHT - 1,
        )
        .await
        .unwrap();

        let args = wallet_payment_args(beef_bytes, "proof above the gate");
        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();
        assert!(result.base.accepted, "never rejected");
        assert_eq!(result.satoshis, satoshis as i64);
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("unproven")
        );
        assert_eq!(tx_proven_tx_id(&storage, &txid).await, None);
        assert!(
            proven_tx_row(&storage, &txid).await.is_none(),
            "a deferred proof is never stored"
        );
        assert_eq!(
            req_status(&storage, &txid).await.as_deref(),
            Some("unmined"),
            "re-proved by check_for_proofs once the header has aged"
        );
        let raw_tx: Vec<u8> =
            sqlx::query_scalar("SELECT raw_tx FROM proven_tx_reqs WHERE txid = ?")
                .bind(&txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        assert!(!raw_tx.is_empty(), "the request carries the bytes");
        assert_completed_implies_proven(&storage).await;
        assert_unproven_is_reachable(&storage).await;
        assert_eq!(count_selectable_coins(&storage, user_id).await, 1);
    }

    /// With NO ChainTracker on the storage (the services' tracker verifies
    /// the roots) the BUMP is not stored or asserted. The tx stays 'unproven' and
    /// gets a req the CheckForProofs backstop will actually reach — the txid is
    /// never left in a state nothing can advance.
    #[tokio::test]
    async fn test_new_internalize_bump_not_trusted_without_chaintracker() {
        let storage = create_test_storage_with_services().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, _satoshis, _bump, _tracker) = create_proven_atomic_beef();
        // Deliberately no set_chain_tracker.

        let args = wallet_payment_args(beef_bytes, "unverifiable proof claim");
        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        assert!(result.base.accepted);
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("unproven"),
            "an unverifiable BUMP must not produce a 'completed' tx"
        );
        assert_eq!(tx_proven_tx_id(&storage, &txid).await, None);
        assert!(
            proven_tx_row(&storage, &txid).await.is_none(),
            "an unverified BUMP must never be stored as a proven_txs row"
        );

        // 'unmined' IS in the CheckForProofs eligible set
        // (storage_sqlx.rs synchronize_transaction_statuses), and because the
        // payer asserts the tx is already mined we must not re-broadcast it.
        assert_eq!(
            req_status(&storage, &txid).await.as_deref(),
            Some("unmined"),
            "a claimed-but-unverified proof must hand the txid to CheckForProofs"
        );

        assert_completed_implies_proven(&storage).await;
        assert_unproven_is_reachable(&storage).await;
        assert_eq!(count_selectable_coins(&storage, user_id).await, 1);
    }

    /// A ChainTracker that rejects the claimed root must not yield a stored
    /// proof. (`verify_beef_merkle_proofs` in Strict mode already refuses the
    /// whole internalize for a bad root; this pins that a rejected proof is
    /// never persisted either way.)
    #[tokio::test]
    async fn test_new_internalize_rejected_bump_stores_no_proof() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, _satoshis, _bump, _good) = create_proven_atomic_beef();

        // A tracker that knows the height but has a DIFFERENT root there.
        let mut liar = MockChainTracker::new(PROVEN_HEIGHT + 6);
        liar.add_root(PROVEN_HEIGHT, "aa".repeat(32));
        storage.set_chain_tracker(Arc::new(liar)).await;

        let args = wallet_payment_args(beef_bytes, "bogus proof claim");
        let result = internalize_action_internal(&storage, user_id, args).await;

        // Either the internalize is refused outright, or it is accepted as
        // unproven — but never as a stored proof.
        assert!(
            proven_tx_row(&storage, &txid).await.is_none(),
            "a root the ChainTracker rejects must never be stored"
        );
        if result.is_ok() {
            assert_eq!(
                tx_status(&storage, user_id, &txid).await.as_deref(),
                Some("unproven")
            );
            assert_eq!(tx_proven_tx_id(&storage, &txid).await, None);
            assert_unproven_is_reachable(&storage).await;
        }
        assert_completed_implies_proven(&storage).await;
    }

    /// Merge into a 'nosend' tx with a VALIDATED BUMP: the req is retired to
    /// 'completed', which removes it from the CheckForProofs eligible set — so
    /// the proof must be linked on BOTH the transaction and the req right here,
    /// or nothing ever will. TS parity: internalizeAction.ts:547-556.
    #[tokio::test]
    async fn test_merge_nosend_validated_bump_links_proven_tx() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, _satoshis, _bump, tracker) = create_proven_atomic_beef();
        storage.set_chain_tracker(Arc::new(tracker)).await;

        insert_existing_tx(&storage, user_id, &txid, "nosend").await;
        insert_req(&storage, &txid, "nosend").await;

        let args = wallet_payment_args(beef_bytes, "merge nosend with proof");
        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        assert!(result.is_merge);
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("completed")
        );
        assert_eq!(
            req_status(&storage, &txid).await.as_deref(),
            Some("completed")
        );

        let (proven_tx_id, height, ..) = proven_tx_row(&storage, &txid)
            .await
            .expect("proven_txs row must exist");
        assert_eq!(height, PROVEN_HEIGHT as i64);
        assert_eq!(tx_proven_tx_id(&storage, &txid).await, Some(proven_tx_id));
        assert_eq!(
            req_proven_tx_id(&storage, &txid).await,
            Some(proven_tx_id),
            "a retired 'completed' req must carry the proof it was retired for"
        );

        assert_completed_implies_proven(&storage).await;
        assert_eq!(count_selectable_coins(&storage, user_id).await, 1);
    }

    /// Merge into a 'nosend' tx whose BUMP is not stored (no ChainTracker on
    /// the storage; the services' tracker verifies the roots): fall back to the unproven hand-off rather than retiring
    /// the req to a terminal 'completed' with nothing linked.
    #[tokio::test]
    async fn test_merge_nosend_unverifiable_bump_falls_back_to_unmined() {
        let storage = create_test_storage_with_services().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, _satoshis, _bump, _tracker) = create_proven_atomic_beef();
        // Deliberately no set_chain_tracker.

        insert_existing_tx(&storage, user_id, &txid, "nosend").await;
        insert_req(&storage, &txid, "nosend").await;

        let args = wallet_payment_args(beef_bytes, "merge nosend, unverifiable proof");
        internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();

        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("unproven")
        );
        assert_eq!(
            req_status(&storage, &txid).await.as_deref(),
            Some("unmined"),
            "must stay in the CheckForProofs eligible set, not retire to 'completed'"
        );
        assert!(proven_tx_row(&storage, &txid).await.is_none());
        assert_completed_implies_proven(&storage).await;
        assert_unproven_is_reachable(&storage).await;
    }

    /// A no-BUMP stub has missing ancestry and must be refused without writes.
    #[tokio::test]
    async fn test_new_internalize_without_bump_refuses_stub_without_req() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (bytes, txid, _) = create_test_atomic_beef();
        let beef = Beef::from_binary(&bytes).unwrap();
        let mut stub = Beef::new();
        stub.merge_raw_tx(
            beef.find_txid(&txid).unwrap().tx().unwrap().to_binary(),
            None,
        );
        let args = wallet_payment_args(stub.to_binary_atomic(&txid).unwrap(), "missing ancestry");
        let result = internalize_action_internal(&storage, user_id, args).await;
        assert!(
            matches!(result, Err(Error::ValidationError(ref e)) if e.contains("structure is invalid"))
        );
        assert_eq!(tx_status(&storage, user_id, &txid).await, None);
        assert_eq!(req_status(&storage, &txid).await, None);
        assert!(proven_tx_row(&storage, &txid).await.is_none());
    }

    /// `extract_bump_claim` returns `None` for a BEEF with no BUMP, and the
    /// txid's own level-0 offset for one that has it.
    #[test]
    fn test_extract_bump_claim() {
        let (beef_bytes, txid, _satoshis, bump, _tracker) = create_proven_atomic_beef();
        let beef = Beef::from_binary(&beef_bytes).unwrap();
        let raw = beef.find_txid(&txid).unwrap().tx().unwrap().to_binary();
        let claim = extract_bump_claim(&beef, &txid, &raw).expect("BUMP present");
        assert_eq!(claim.height, PROVEN_HEIGHT);
        assert_eq!(claim.idx, 0);
        assert_eq!(claim.computed_root, bump.compute_root(Some(&txid)).unwrap());
        assert_eq!(claim.merkle_path, bump.to_binary());

        let (plain_bytes, plain_txid, _s) = create_test_atomic_beef();
        let complete = Beef::from_binary(&plain_bytes).unwrap();
        let mut plain = Beef::new();
        plain.merge_raw_tx(
            complete
                .find_txid(&plain_txid)
                .unwrap()
                .tx()
                .unwrap()
                .to_binary(),
            None,
        );
        let plain_raw = plain
            .find_txid(&plain_txid)
            .unwrap()
            .tx()
            .unwrap()
            .to_binary();
        assert!(extract_bump_claim(&plain, &plain_txid, &plain_raw).is_none());
    }

    /// A BUMP that does not actually contain the target txid yields no claim —
    /// an unrelated proof can never be attached to a txid.
    #[test]
    fn test_extract_bump_claim_rejects_unrelated_bump() {
        let (beef_bytes, txid, ..) = create_proven_atomic_beef();
        let mut beef = Beef::from_binary(&beef_bytes).unwrap();
        let raw = beef.find_txid(&txid).unwrap().tx().unwrap().to_binary();
        // Replace the BUMP with one proving a DIFFERENT txid at the same height.
        let other = MerklePath::from_coinbase_txid(&"7c".repeat(32), PROVEN_HEIGHT);
        beef.bumps = vec![other];
        assert!(
            extract_bump_claim(&beef, &txid, &raw).is_none(),
            "a BUMP that does not contain the txid must not be usable as its proof"
        );
    }

    /// A 64-byte transaction's BUMP yields no claim even where it carries
    /// the txid (BRC-237); its 65-byte twin's yields one.
    #[test]
    fn extract_bump_claim_reads_no_path_for_a_64_byte_transaction() {
        for (len, claimed) in [(64, false), (65, true)] {
            let raw = crate::proof_leaf::tx_of_len(len, 0x64);
            let txid = crate::proof_leaf::txid_of(&raw);
            let (path, _) = crate::proof_leaf::honest_path(&txid, PROVEN_HEIGHT);
            let mut beef = Beef::new();
            let bump = beef.merge_bump(path);
            beef.merge_raw_tx(raw.clone(), Some(bump));
            assert_eq!(
                extract_bump_claim(&beef, &txid, &raw).is_some(),
                claimed,
                "{len} bytes"
            );
        }
    }

    // =========================================================================
    // Spent-input parity tests (TS: internalizeAction.ts markUserInputsSpent /
    // restoreInputsToSpendable; ts test suite
    // test/storage/internalizeActionMarkInputsSpent.test.ts)
    // =========================================================================

    /// Creates a second test user (cross-user outpoint tests).
    async fn create_second_user(storage: &StorageSqlx) -> i64 {
        let (user, _) = storage
            .find_or_insert_user(
                "03b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8b9c0d1e2f3a4b5c6d7e8f9a0b1c2",
            )
            .await
            .unwrap();
        user.user_id
    }

    /// Seeds a confirmed wallet coin: a 'completed' transactions row plus a
    /// default-basket change output (spendable = 1, spent_by NULL) at
    /// (txid, vout). Returns (transaction_id, output_id).
    async fn seed_change_coin(
        storage: &StorageSqlx,
        user_id: i64,
        txid: &str,
        vout: u32,
        satoshis: i64,
    ) -> (i64, i64) {
        let tx_id = insert_existing_tx(storage, user_id, txid, "completed").await;
        let basket = storage
            .find_or_create_default_basket(user_id)
            .await
            .unwrap();
        let now = Utc::now();
        let result = sqlx::query(
            r#"
            INSERT INTO outputs (
                user_id, transaction_id, basket_id, txid, vout, satoshis,
                locking_script, script_length, type, spendable, change,
                provided_by, purpose, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, X'00', 1, 'P2PKH', 1, 1, 'storage', 'change', ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(tx_id)
        .bind(basket.basket_id)
        .bind(txid)
        .bind(vout as i32)
        .bind(satoshis)
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .unwrap();
        (tx_id, result.last_insert_rowid())
    }

    /// Reads (spendable, spent_by, spending_description) for an output row.
    async fn output_state(
        storage: &StorageSqlx,
        output_id: i64,
    ) -> (bool, Option<i64>, Option<String>) {
        let row = sqlx::query(
            "SELECT spendable, spent_by, spending_description FROM outputs WHERE output_id = ?",
        )
        .bind(output_id)
        .fetch_one(storage.pool())
        .await
        .unwrap();
        (
            row.get("spendable"),
            row.get("spent_by"),
            row.get("spending_description"),
        )
    }

    /// ts case 1: an owned spendable coin at a consumed outpoint is marked
    /// spendable = 0 + spent_by = the internalizing transaction, and the
    /// transition records set_spent_by = true. spending_description is never
    /// written (TS parity: markUserInputsSpent writes none).
    #[tokio::test]
    async fn test_mark_inputs_spent_owned_coin() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let coin_txid = "11".repeat(32);
        let (_coin_tx_id, output_id) =
            seed_change_coin(&storage, user_id, &coin_txid, 0, 5000).await;
        let spender_tx_id =
            insert_existing_tx(&storage, user_id, &"22".repeat(32), "unproven").await;

        let mut conn = storage.writer().acquire().await.unwrap();
        let transitions =
            mark_user_inputs_spent(&mut conn, user_id, spender_tx_id, &[(coin_txid.clone(), 0)])
                .await
                .unwrap();
        drop(conn);

        assert_eq!(
            transitions,
            vec![SpentInputTransition {
                output_id,
                set_spent_by: true
            }]
        );
        let (spendable, spent_by, desc) = output_state(&storage, output_id).await;
        assert!(!spendable);
        assert_eq!(spent_by, Some(spender_tx_id));
        assert_eq!(
            desc, None,
            "internalize must never write spending_description"
        );
    }

    /// ts case 2: an unknown outpoint yields no transitions and no error;
    /// an empty outpoint list is likewise a no-op.
    #[tokio::test]
    async fn test_mark_inputs_spent_unknown_outpoint_noop() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let spender_tx_id =
            insert_existing_tx(&storage, user_id, &"22".repeat(32), "unproven").await;

        let mut conn = storage.pool().acquire().await.unwrap();
        let transitions =
            mark_user_inputs_spent(&mut conn, user_id, spender_tx_id, &[("33".repeat(32), 7)])
                .await
                .unwrap();
        assert!(transitions.is_empty());

        let transitions = mark_user_inputs_spent(&mut conn, user_id, spender_tx_id, &[])
            .await
            .unwrap();
        assert!(transitions.is_empty());
    }

    /// ts case 3: a coin already claimed by a COMPETING transaction is
    /// skipped — no overwrite, no transition. Covers both the
    /// spendable = 0 + spent_by = competing shape and the pathological
    /// spendable = 1 + spent_by = competing shape.
    #[tokio::test]
    async fn test_mark_inputs_spent_skips_competing_spent_by() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let coin_txid = "11".repeat(32);
        let (_c1, out1) = seed_change_coin(&storage, user_id, &coin_txid, 0, 5000).await;
        let (_c2, out2) = seed_change_coin(&storage, user_id, &"55".repeat(32), 1, 6000).await;
        let competing_tx_id =
            insert_existing_tx(&storage, user_id, &"66".repeat(32), "unproven").await;
        let spender_tx_id =
            insert_existing_tx(&storage, user_id, &"22".repeat(32), "unproven").await;

        sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE output_id = ?")
            .bind(competing_tx_id)
            .bind(out1)
            .execute(storage.writer())
            .await
            .unwrap();
        sqlx::query("UPDATE outputs SET spendable = 1, spent_by = ? WHERE output_id = ?")
            .bind(competing_tx_id)
            .bind(out2)
            .execute(storage.writer())
            .await
            .unwrap();

        let mut conn = storage.pool().acquire().await.unwrap();
        let transitions = mark_user_inputs_spent(
            &mut conn,
            user_id,
            spender_tx_id,
            &[(coin_txid.clone(), 0), ("55".repeat(32), 1)],
        )
        .await
        .unwrap();
        drop(conn);

        assert!(transitions.is_empty(), "competing claims must be skipped");
        let (spendable, spent_by, _) = output_state(&storage, out1).await;
        assert!(!spendable);
        assert_eq!(spent_by, Some(competing_tx_id), "no overwrite");
        let (spendable, spent_by, _) = output_state(&storage, out2).await;
        assert!(spendable);
        assert_eq!(spent_by, Some(competing_tx_id), "no overwrite");
    }

    /// ts case 4: the outpoint lookup is cross-user (TS :39-56). Both users'
    /// rows at the outpoint flip spendable = 0, but ONLY the internalizing
    /// user's row gets spent_by — the other user's spent_by FK-references
    /// THEIR transactions and stays untouched.
    #[tokio::test]
    async fn test_mark_inputs_spent_cross_user_rows() {
        let storage = create_test_storage().await;
        let user_a = create_test_user(&storage).await;
        let user_b = create_second_user(&storage).await;
        let coin_txid = "11".repeat(32);
        let (_ta, out_a) = seed_change_coin(&storage, user_a, &coin_txid, 0, 5000).await;
        let (_tb, out_b) = seed_change_coin(&storage, user_b, &coin_txid, 0, 5000).await;
        let spender_tx_id =
            insert_existing_tx(&storage, user_a, &"22".repeat(32), "unproven").await;

        let mut conn = storage.writer().acquire().await.unwrap();
        let transitions =
            mark_user_inputs_spent(&mut conn, user_a, spender_tx_id, &[(coin_txid.clone(), 0)])
                .await
                .unwrap();
        drop(conn);

        assert_eq!(transitions.len(), 2);
        assert!(
            transitions
                .iter()
                .any(|t| t.output_id == out_a && t.set_spent_by),
            "owner row records set_spent_by = true"
        );
        assert!(
            transitions
                .iter()
                .any(|t| t.output_id == out_b && !t.set_spent_by),
            "other-user row records set_spent_by = false"
        );

        let (spendable, spent_by, _) = output_state(&storage, out_a).await;
        assert!(!spendable);
        assert_eq!(spent_by, Some(spender_tx_id));
        let (spendable, spent_by, _) = output_state(&storage, out_b).await;
        assert!(!spendable);
        assert_eq!(spent_by, None, "cross-user spent_by must stay untouched");
    }

    /// ts case 5: restore reverses both transition shapes — set_spent_by
    /// rows get spendable = 1 + spent_by = NULL; spendable-only rows get
    /// spendable = 1 with spent_by untouched.
    #[tokio::test]
    async fn test_restore_reverses_transitions() {
        let storage = create_test_storage().await;
        let user_a = create_test_user(&storage).await;
        let user_b = create_second_user(&storage).await;
        let coin_txid = "11".repeat(32);
        let (_ta, out_a) = seed_change_coin(&storage, user_a, &coin_txid, 0, 5000).await;
        let (_tb, out_b) = seed_change_coin(&storage, user_b, &coin_txid, 0, 5000).await;
        let spender_tx_id =
            insert_existing_tx(&storage, user_a, &"22".repeat(32), "unproven").await;

        let mut conn = storage.writer().acquire().await.unwrap();
        let transitions =
            mark_user_inputs_spent(&mut conn, user_a, spender_tx_id, &[(coin_txid.clone(), 0)])
                .await
                .unwrap();
        drop(conn);
        assert_eq!(transitions.len(), 2);

        restore_inputs_to_spendable(storage.writer(), &transitions)
            .await
            .unwrap();

        let (spendable, spent_by, _) = output_state(&storage, out_a).await;
        assert!(spendable);
        assert_eq!(spent_by, None);
        let (spendable, spent_by, _) = output_state(&storage, out_b).await;
        assert!(spendable);
        assert_eq!(spent_by, None);
    }

    /// ts case 6: restore never clobbers a pre-existing COMPETING spent_by —
    /// rows skipped at mark time are not in the transition list, so they are
    /// untouched. Double-restore of the recorded list is harmless.
    #[tokio::test]
    async fn test_restore_does_not_clobber_competing_spent_by() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (_c1, out_marked) =
            seed_change_coin(&storage, user_id, &"11".repeat(32), 0, 5000).await;
        let (_c2, out_competing) =
            seed_change_coin(&storage, user_id, &"55".repeat(32), 0, 6000).await;
        let competing_tx_id =
            insert_existing_tx(&storage, user_id, &"66".repeat(32), "unproven").await;
        let spender_tx_id =
            insert_existing_tx(&storage, user_id, &"22".repeat(32), "unproven").await;

        sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE output_id = ?")
            .bind(competing_tx_id)
            .bind(out_competing)
            .execute(storage.writer())
            .await
            .unwrap();

        let mut conn = storage.writer().acquire().await.unwrap();
        let transitions = mark_user_inputs_spent(
            &mut conn,
            user_id,
            spender_tx_id,
            &[("11".repeat(32), 0), ("55".repeat(32), 0)],
        )
        .await
        .unwrap();
        drop(conn);
        assert_eq!(transitions.len(), 1, "competing row not in transitions");

        restore_inputs_to_spendable(storage.writer(), &transitions)
            .await
            .unwrap();
        // Double-restore is harmless.
        restore_inputs_to_spendable(storage.writer(), &transitions)
            .await
            .unwrap();

        let (spendable, spent_by, _) = output_state(&storage, out_marked).await;
        assert!(spendable);
        assert_eq!(spent_by, None);
        let (spendable, spent_by, _) = output_state(&storage, out_competing).await;
        assert!(!spendable, "competing row untouched by restore");
        assert_eq!(spent_by, Some(competing_tx_id));
    }

    /// ts case 7: restoring an empty transition list is a no-op.
    #[tokio::test]
    async fn test_restore_empty_list_noop() {
        let storage = create_test_storage().await;
        restore_inputs_to_spendable(storage.writer(), &[])
            .await
            .unwrap();
    }

    /// ts case 8: inputs without a source txid are ignored by the outpoint
    /// extraction (they cannot name an outpoint to look up).
    #[test]
    fn test_extract_input_outpoints_skips_missing_source_txid() {
        let mut tx = Transaction::new();
        tx.inputs.push(TransactionInput::new("aa".repeat(32), 3));
        let mut missing = TransactionInput::new("bb".repeat(32), 1);
        missing.source_txid = None;
        tx.inputs.push(missing);

        let outpoints = extract_input_outpoints(&tx);
        assert_eq!(outpoints, vec![("aa".repeat(32), 3)]);
    }

    /// Incident regression (Calgooon/btc-relay-rs#16, success path): a
    /// default-basket change UTXO consumed by an externally-built
    /// internalized tx must stop matching coin selection — the selectable
    /// count DROPS (the stale-UTXO loop is dead). Basket insertion is used so
    /// the internalized output lands OUTSIDE the default basket, leaving the
    /// seeded coin as the only candidate.
    #[tokio::test]
    async fn test_internalize_spending_wallet_utxo_marks_it_spent() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let coin_txid = test_parent().1;
        let (_coin_tx_id, coin_output_id) =
            seed_change_coin(&storage, user_id, &coin_txid, 0, 20000).await;
        assert_eq!(count_selectable_coins(&storage, user_id).await, 1);

        let (beef_bytes, txid, _satoshis) = create_test_atomic_beef_spending(&coin_txid, 0);
        let mock = MockWalletServicesBuilder::default()
            .post_beef_success()
            .build();
        WalletStorageProvider::set_services(&storage, Arc::new(mock));

        let args = InternalizeActionArgs {
            tx: beef_bytes,
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: BASKET_INSERTION_PROTOCOL.to_string(),
                payment_remittance: None,
                insertion_remittance: Some(BasketInsertion {
                    basket: "external".to_string(),
                    custom_instructions: None,
                    tags: None,
                }),
            }],
            description: "externally-built spend of wallet change".to_string(),
            labels: None,
            seek_permission: None,
        };

        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();
        assert!(result.base.accepted);

        // The consumed coin no longer matches the coin-selection predicate.
        assert_eq!(
            count_selectable_coins(&storage, user_id).await,
            0,
            "consumed coin must drop out of coin selection"
        );

        let internalized_tx_id: i64 = sqlx::query_scalar(
            "SELECT transaction_id FROM transactions WHERE user_id = ? AND txid = ?",
        )
        .bind(user_id)
        .bind(&txid)
        .fetch_one(storage.pool())
        .await
        .unwrap();

        let (spendable, spent_by, desc) = output_state(&storage, coin_output_id).await;
        assert!(!spendable);
        assert_eq!(spent_by, Some(internalized_tx_id));
        assert_eq!(desc, None);
    }

    /// A refusal of the internalized tx's post (until 0.7.4 the internalize
    /// errored, restored the consumed coin and wrote the outputs off): a
    /// hint (bsv-stack-lean #66). The consumed coin stays spent by the tx,
    /// whose outputs keep their words, until a proof, a competitor's checked
    /// proof or the host's retire.
    #[tokio::test]
    async fn test_internalize_broadcast_refusal_keeps_the_consumed_coin_spent() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let coin_txid = test_parent().1;
        let (_coin_tx_id, coin_output_id) =
            seed_change_coin(&storage, user_id, &coin_txid, 0, 20000).await;
        assert_eq!(count_selectable_coins(&storage, user_id).await, 1);

        let (beef_bytes, txid, _satoshis) = create_test_atomic_beef_spending(&coin_txid, 0);
        // Default get_status_for_txids mock returns no results: no status
        // source holds the tx.
        let mock = MockWalletServicesBuilder::default()
            .post_beef_double_spend(&txid, "competing_txid")
            .build();
        WalletStorageProvider::set_services(&storage, Arc::new(mock));

        let args = wallet_payment_args(beef_bytes, "refused spend of wallet change");
        let result = internalize_action_internal(&storage, user_id, args)
            .await
            .unwrap();
        assert!(result.base.accepted);

        let internalized_tx_id: i64 = sqlx::query_scalar(
            "SELECT transaction_id FROM transactions WHERE user_id = ? AND txid = ?",
        )
        .bind(user_id)
        .bind(&txid)
        .fetch_one(storage.pool())
        .await
        .unwrap();
        let (spendable, spent_by, _) = output_state(&storage, coin_output_id).await;
        assert!(!spendable, "the consumed coin stays spent");
        assert_eq!(spent_by, Some(internalized_tx_id));
        assert_eq!(req_status(&storage, &txid).await.as_deref(), Some("unsent"));

        let spendable_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM outputs WHERE user_id = ? AND txid = ? AND spendable = 1",
        )
        .bind(user_id)
        .bind(&txid)
        .fetch_one(storage.pool())
        .await
        .unwrap();
        assert_eq!(spendable_count, 1, "the tx's output is not written off");
    }
}
