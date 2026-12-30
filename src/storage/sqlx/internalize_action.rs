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
use crate::services::broadcast_memory::{BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_SEEN};
use crate::storage::entities::{TableOutput, TableTransaction, TransactionStatus};
use crate::storage::sqlx::amounts;
use crate::storage::sqlx::stored_rows::{
    counted, flag, get, read_row, read_rows, DESIRED_UTXOS, LEAST_UTXO,
};
use crate::storage::sqlx::sync::entity_names;
use crate::storage::traits::{StorageInternalizeActionResult, WalletStorageReader};
use crate::storage::ReceivedAnswer;
use crate::wallet::create_args::{past_the_supply, total_of_outputs, MAX_SATOSHIS};
pub(super) use crate::wallet::internalize_args::{
    validate_array_bound, MAXIMUM_WALLET_COLLECTION_ITEMS,
};
use crate::wallet::internalize_args::{
    validate_internalize_action_args, BASKET_INSERTION_PROTOCOL, WALLET_PAYMENT_PROTOCOL,
};
use bsv_rs::transaction::beef_stream::display_hex;
use bsv_rs::transaction::{MerklePath, Transaction};
use bsv_rs::wallet::{
    BasketInsertion, InternalizeActionArgs, InternalizeActionResult, WalletPayment,
};
use chrono::Utc;
use sqlx::{Row, SqliteConnection};
use std::collections::HashMap;

use super::beef_verification::check_received_beef;
#[cfg(test)]
use super::beef_verification::{extract_bump_claim, read_incoming_payment};
use super::internalize_answer;
use super::post_record::PostStart;
use super::recovery_records;
use super::storage_sqlx::{
    history_when_taken, store_validated_proof_on, InstanceNote, StoreProofOutcome,
    ValidatedProofRow,
};
use super::StorageSqlx;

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
    // Step 0: Validate the arguments before anything is read or written. Each
    // wallet payment stores its validated sender (#453).
    let senders = validate_internalize_action_args(&args)?;

    // A valid verdict is required even for an unproven payment, before any
    // basket, transaction, coin, request or broadcast can be created. The
    // check is the one the wallet runs itself for a storage outside its
    // process (`beef_verification::received`); the incoming BEEF's proofs
    // need headers (T2, #509): with no header source it holds.
    let configured_tracker = storage.get_chain_tracker().await;
    let services = storage.get_services().ok();
    let incoming = check_received_beef(
        &args.tx,
        configured_tracker.as_deref(),
        services.as_deref(),
        &storage.get_settings().chain,
        storage.script_verifier(),
    )
    .await?;
    let txid = incoming.txid;
    let body = incoming
        .body
        .ok_or_else(|| Error::Internal("verified subject has no raw body".into()))?;
    let tx_outputs_count = body.outputs.len();
    let tx_version = body.version;
    let tx_lock_time = body.lock_time;
    let extracted_outputs: Vec<_> = body
        .outputs
        .iter()
        .map(|o| (o.satoshis, body.raw[o.script.clone()].to_vec()))
        .collect();
    let input_outpoints: Vec<_> = body
        .inputs
        .iter()
        .map(|i| (display_hex(&i.prev), i.vout))
        // A coinbase spends no coin.
        .filter(|(source, _)| source != super::spends::NO_TRANSACTION)
        .collect();
    let raw_tx = body.raw;
    let over_unproven = incoming.over_unproven;
    let carried_whole: Vec<_> = incoming.whole.iter().map(display_hex).collect();
    // The spend verifier already checked this root. Only obtain the optional
    // block-hash metadata for storage; never ask the root question again.
    // The subject's path is its proof only by the subject's own bytes
    // (`proof_leaf::proven_by`); otherwise the receipt is an unproven one.
    let bump_claim = incoming.bump_claim.filter(|claim| {
        MerklePath::from_binary(&claim.merkle_path)
            .ok()
            .and_then(|path| crate::proof_leaf::proven_by(&raw_tx, &txid, &path))
            .is_some()
    });
    let validated_bump = match bump_claim {
        Some(claim) => Some(ValidatedBump {
            block_hash: block_hash_at_height(storage, claim.height).await,
            height: claim.height,
            idx: claim.idx,
            merkle_root: claim.computed_root,
            merkle_path: claim.merkle_path,
        }),
        None => None,
    };

    // A competitor's checked proof stands against any take (the keeper's
    // ruling of 2026-11-18): asked before any writer and before the post,
    // for a transaction the BEEF does not prove (`competitor_proof.rs`).
    let competitor = match validated_bump {
        None => Some(storage.competitor_check(&txid, Some(&raw_tx)).await?),
        Some(_) => None,
    };

    // Step 2: Get the user's default (change) basket
    // NOTE: This uses its own connection (known limitation).
    let change_basket = storage.find_or_create_default_basket(user_id).await?;

    // Begin a SQL transaction to ensure atomicity of all subsequent DB operations.
    // If any step fails or the function returns early, sqlx will auto-rollback on drop.
    let mut tx = storage.write_tx().await?;

    // Step 3: Check for existing transaction
    let existing_tx = find_existing_transaction(&mut tx, user_id, &txid).await?;
    let is_merge = existing_tx.is_some();

    // Validate existing transaction status if merging
    if let Some(ref etx) = existing_tx {
        validate_merge_status(&etx.status)?;
    }

    let is_refuted = competitor.as_ref().is_some_and(|c| c.standing.is_some());

    // A presentation a competitor's checked proof refutes (reading 11's
    // second case): reading 7's answer, the competitor and `failed`; no
    // post and no row written. A merge (this user's repeat) is the repeat
    // piece's.
    if let Some(standing) = competitor.as_ref().and_then(|c| c.standing.clone()) {
        if !is_merge {
            drop(tx);
            tracing::warn!(
                txid = %txid,
                competitor = %standing.txid,
                marker = "internalize_refuted_by_competitor_proof",
                "internalize: a competitor's checked proof stands: no post, nothing written"
            );
            let (send_with_results, not_delayed_results) =
                ReceivedAnswer::refuted(Some(standing.txid)).results(&txid);
            return Ok(StorageInternalizeActionResult {
                base: InternalizeActionResult { accepted: true },
                is_merge,
                txid,
                satoshis: 0,
                send_with_results,
                not_delayed_results,
            });
        }
    }

    // Step 4: Extract output specifications and validate
    let mut outputs_data: Vec<OutputData> = Vec::new();
    for (output_spec, sender) in args.outputs.iter().zip(senders) {
        let vout = output_spec.output_index;

        if vout as usize >= tx_outputs_count {
            return Err(Error::ValidationError(format!(
                "Output index {} is out of range (transaction has {} outputs)",
                vout, tx_outputs_count
            )));
        }

        let (satoshis, locking_script) = extracted_outputs[vout as usize].clone();
        // As the door of an action holds the outputs it is asked for.
        if satoshis > MAX_SATOSHIS {
            return Err(past_the_supply(vout));
        }

        // Step 0 refused a missing remittance (#371, validationHelpers.ts:972, 975).
        let (payment, insertion) = match output_spec.protocol.as_str() {
            WALLET_PAYMENT_PROTOCOL => {
                let payment = output_spec
                    .payment_remittance
                    .clone()
                    .map(|payment| WalletPayment {
                        sender_identity_key: sender
                            .map_or(payment.sender_identity_key, |key| key.to_hex()),
                        ..payment
                    });
                (payment, None)
            }
            BASKET_INSERTION_PROTOCOL => (None, output_spec.insertion_remittance.clone()),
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

    total_of_outputs(outputs_data.iter().map(|od| od.satoshis))?;

    // Step 5: If merging, load existing outputs
    if is_merge {
        let existing_outputs = load_existing_outputs(&mut tx, user_id, &txid).await?;
        // Each output is named once (the validator at step 0 refuses a
        // repeated `outputIndex`), so each existing row meets one entry.
        for od in &mut outputs_data {
            if let Some(eo) = existing_outputs
                .iter()
                .find(|o| i64::from(o.vout) == i64::from(od.vout))
            {
                od.existing_output_id = Some(eo.output_id);
                od.existing_basket_id = eo.basket_id;
                od.existing_is_change = eo.change;
                if let Some(insertion) = &od.insertion {
                    validate_basket_merge(
                        &mut tx,
                        user_id,
                        change_basket.basket_id,
                        od.vout,
                        eo,
                        insertion,
                    )
                    .await?;
                }
            }
        }
    }

    // Step 6: Calculate satoshi changes
    let mut net_satoshis = 0u64;
    let change_basket_id = change_basket.basket_id;

    for od in &outputs_data {
        // A basket insertion moves no balance (ts-stack@4d0ea63c8
        // storage/methods/internalizeAction.ts:169, the merge rule 3;
        // computeWalletPaymentBalance at 408-420 counts payments alone).
        if od.protocol != WALLET_PAYMENT_PROTOCOL {
            continue;
        }
        // Check if already a change output (ignore if so)
        let already_change = od.existing_output_id.is_some()
            && od.existing_basket_id == Some(change_basket_id)
            && od.existing_is_change;
        if !already_change {
            // A new output, or one that was not change and is now.
            net_satoshis = amounts::total("the payments", [net_satoshis, od.satoshis])?;
        }
    }
    let net_satoshis = amounts::signed("the payments", net_satoshis)?;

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
    let has_proof = validated_bump.is_some();
    // Whether a `proven_txs` row was actually WRITTEN for this transaction
    // (a validated proof the LAG gate defers writes none): the status and
    // the request below follow the row, never the claim.
    let mut proof_stored = false;
    // Whether the door posts this presentation (DECISIONS 30, reading 11): a
    // new row of this user written held (no checked proof, no recorded
    // take), whatever request the store already holds for the txid.
    let mut door_posts = false;
    // Whether this is a repeat of a received payment that is held still, and
    // whether the status sources are asked about it: no node's word of it is
    // on record.
    let mut held_again = false;
    let mut door_asks = false;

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
                    create_proven_tx_req(&mut tx, &txid, (&raw_tx, &args.tx, None), "unmined")
                        .await?;
                }
            }
        } else if !etx.is_outgoing
            && matches!(
                etx.status,
                TransactionStatus::Sending | TransactionStatus::Unproven
            )
        {
            // A received payment presented again with its checked proof: the
            // proof is taken in this write, whatever word the payment stood
            // on. The reference moves a `nosend` target alone
            // (`storage/methods/internalizeAction.ts:547-556`).
            if let Some(vb) = &validated_bump {
                proof_stored = take_repeated_proof(&mut tx, &txid, &raw_tx, vb, now).await?;
            } else if etx.status == TransactionStatus::Sending {
                // Answered by what is known now: a word on record that takes
                // it lifts it in this write. Short of a node's word the
                // status sources are asked about it below, and it is taken by
                // this call where one holds it. Nothing is posted for a
                // repeat: the send-waiting pass offers it at its own pace.
                let lifted = super::held_receipts::was_taken(&mut tx, &txid).await?
                    && super::competitor_proof::apply_take_on(
                        &mut tx,
                        &competitor.clone().unwrap_or_default(),
                        &[],
                        super::competitor_proof::TakeRows::Held,
                        now,
                    )
                    .await?
                        == super::competitor_proof::TakeApplied::Applied;
                held_again = !lifted;
                door_asks = held_again
                    && !is_refuted
                    && !super::held_receipts::a_node_holds(&mut tx, &txid).await?;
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
        // The owner's ruling of 2026-11-17 (DECISIONS 29.1): with no checked
        // proof and no broadcaster's take the transaction is HELD, written
        // `sending`, the word the wallet's own untaken transaction carries:
        // the balance and `listOutputs` leave its received outputs out and
        // no allocator offers them. Taken is a node's word or a stored
        // proof whose root was checked (`held_receipts::was_taken`):
        // `broadcast_seen` holds `seen` or `mined` for the txid,
        // or a `proven_txs` row is stored for it that `proof_root_checks`
        // records (`checked_proof_condition`); a request's word alone is
        // not read. The door's own post records its take when it draws one
        // (below). The paths that move `sending` to `unproven` are listed
        // in `src/storage/sqlx/CLAUDE.md`. A proof the LAG gate deferred
        // (`has_proof`, request `unmined`) stays `unproven`.
        let status = if proof_stored {
            "completed"
        } else if !has_proof && !super::held_receipts::was_taken(&mut tx, &txid).await? {
            "sending"
        } else {
            "unproven"
        };
        door_posts = status == "sending";
        if has_proof && !proof_stored {
            record_deferred_proof(&mut tx, &txid).await?;
        }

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
        .bind(tx_version.cast_signed())
        .bind(i64::from(tx_lock_time))
        .bind(&raw_tx)
        .bind(input_beef_bytes)
        .bind(new_proven_tx_id)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        let id = result.last_insert_rowid();
        if !proof_stored {
            super::arrivals::record_on(&mut tx, id, Some(&txid), over_unproven).await?;
        }
        id
    };

    // Step 8: Add labels
    if let Some(ref labels) = args.labels {
        for label in labels {
            add_label(&mut tx, user_id, transaction_id, label).await?;
        }
    }

    // Step 9: Process each output
    let mut baskets_cache: HashMap<String, i64> = HashMap::new();
    let mut inserted: Vec<i64> = Vec::new();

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
                    // Conversion keeps the same received origin as a new payment.
                    // `spendable` stays as the row has it: a row this store
                    // holds as spent stays spent, as the reference's
                    // `mergeWalletPaymentForOutput` leaves it
                    // (ts-stack@4d0ea63c8 storage/methods/internalizeAction.ts:795-810).
                    let now = Utc::now();
                    sqlx::query(
                        r#"
                        UPDATE outputs
                        SET basket_id = ?, type = 'P2PKH', change = 1,
                            provided_by = 'storage', purpose = 'receive',
                            derivation_prefix = ?, derivation_suffix = ?,
                            sender_identity_key = ?, custom_instructions = NULL, updated_at = ?
                        WHERE output_id = ?
                        "#,
                    )
                    .bind(change_basket_id)
                    .bind(&payment.derivation_prefix)
                    .bind(&payment.derivation_suffix)
                    .bind(&payment.sender_identity_key)
                    .bind(now)
                    .bind(output_id)
                    .execute(&mut *tx)
                    .await?;
                } else {
                    // Create new output
                    let now = Utc::now();
                    let result = sqlx::query(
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
                    .bind(i64::from(od.vout))
                    .bind(amounts::signed("an output", od.satoshis)?)
                    .bind(&od.locking_script)
                    .bind(counted(od.locking_script.len()))
                    .bind(&payment.derivation_prefix)
                    .bind(&payment.derivation_suffix)
                    .bind(&payment.sender_identity_key)
                    .bind(now)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                    inserted.push(result.last_insert_rowid());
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
                    .bind(i64::from(od.vout))
                    .bind(amounts::signed("an output", od.satoshis)?)
                    .bind(&od.locking_script)
                    .bind(counted(od.locking_script.len()))
                    .bind(&insertion.custom_instructions)
                    .bind(now)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;

                    let output_id = result.last_insert_rowid();
                    inserted.push(output_id);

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

    // The door's post, the BEEF as it came, follows the commit, where there
    // are services to post with.
    // In flight from before the start is written until the door has
    // written what the post was answered (`post_record.rs`).
    // ONE READ OF THE SERVICES decides the guard and the post: those this
    // call read at its start. With none then, or the start refused (the
    // bundle carries whole a transaction of the wallet's that has ended),
    // the door posts nothing and the receipt is held.
    let mut post_with = None;
    let mut mark = None;
    let mut in_flight = None;
    if let (true, Some(services)) = (door_posts, &services) {
        let own = in_flight.insert(storage.in_flight(&carried_whole)).own();
        let posted_for = std::slice::from_ref(&txid);
        match storage
            .start_post_on(&mut tx, own, posted_for, &carried_whole)
            .await?
        {
            PostStart::Started(started) => {
                post_with = Some((services.clone(), own));
                mark = Some(started);
            }
            PostStart::Refused(ended) => {
                in_flight = None;
                tracing::warn!(txid = %txid, ended = %ended, marker = "ended_ancestor_not_posted", "internalize: the bundle carries a transaction that has ended: nothing posted, the payment is held");
            }
        }
    }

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
    // Whether this presentation created the request: only then does the
    // door's post count on its sending clock (`door_notes.rs`).
    let mut own_request = false;
    if !proof_stored && !is_merge {
        let req_status = if has_proof { "unmined" } else { "unsent" };
        // A request another user's act wrote for this txid keeps its word;
        // it is no verdict for this user's presentation (reading 11).
        // The post's mark goes in with a request this call writes, and on
        // one that stands.
        let marked = mark.as_ref().and_then(|mark| mark.on(&txid, "{}"));
        let request = (&raw_tx[..], &args.tx[..], marked.as_deref());
        own_request = create_proven_tx_req(&mut tx, &txid, request, req_status).await?;
        if let (false, Some(mark)) = (own_request, &mark) {
            storage.mark_on(&mut tx, mark).await?;
        }
    }

    recovery_records::record_inputs_on(&mut tx, &txid, &raw_tx).await?;
    super::beaten::withhold_on(&mut tx, &txid, &input_outpoints).await?;
    // A payment that stands may have spent one of them before it came here.
    super::stored_spenders::close_inserted_if_spent(&mut tx, &inserted).await?;
    super::contested_change::record_standing_on(&mut tx, &txid, Utc::now()).await?;

    // Commit the SQL transaction. All DB operations above are now atomically persisted.
    super::storage_sqlx::commit(tx).await?;

    // Step 11: Synchronous broadcast of a held presentation.
    // The door posts once to each named instance for EACH USER'S
    // presentation of a transaction the store holds no checked proof of
    // and no node's word for (DECISIONS 29.1 and 30, reading 11),
    // whatever request already stands for the txid: another user's
    // `nosend`, `unsent`, `sending` or `unmined` request, or an `invalid` or
    // `doubleSpend` word, is no verdict for this user. A merge (a repeat by
    // this user) posts nothing: one held short of a node's word is asked
    // about (`ask_of_held`). Before this the door posted only a request
    // this call created.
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
    // What this road heard of the payment; the answer is the store's, below.
    let heard = if door_posts {
        let check = competitor.unwrap_or_default();
        let (heard, written) = broadcast_new_internalized_req(
            storage,
            &txid,
            post_with,
            &args.tx,
            &check,
            (user_id, own_request),
        )
        .await;
        if let Err(e) = written {
            crate::storage::broadcast::post_broadcast_status_write_failed(&txid, &e);
        }
        heard
    } else if let (true, Some(services)) = (door_asks, &services) {
        let check = competitor.unwrap_or_default();
        ask_of_held(storage, &**services, &txid, &check).await
    } else if held_again {
        match competitor.and_then(|c| c.standing) {
            Some(standing) => ReceivedAnswer::refuted(Some(standing.txid)),
            None => ReceivedAnswer::no_answer(),
        }
    } else {
        ReceivedAnswer::Taken
    };
    drop(in_flight);

    // The answer (reading 10 of section 30): held as taken by the store, no
    // send result; else the txid `sending` and its review status, from which
    // the wallet raises the review-actions refusal. The wallet's own action
    // is no received payment: a merge into it is answered as it was heard.
    let answer = if existing_tx.is_some_and(|own| own.is_outgoing) {
        heard
    } else {
        internalize_answer::as_the_store_holds(storage, (user_id, transaction_id), &txid, heard)
            .await
    };
    let (send_with_results, not_delayed_results) = answer.results(&txid);

    Ok(StorageInternalizeActionResult {
        base: InternalizeActionResult { accepted: true },
        is_merge,
        txid,
        satoshis: net_satoshis,
        send_with_results,
        not_delayed_results,
    })
}

// =============================================================================
// Helper Functions
// =============================================================================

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
            let status_str: String = get(&row, "status")?;
            let status = parse_transaction_status(&status_str);
            let read = read_row(&row, entity_names::TRANSACTION, "transaction_id", |row| {
                Ok(TableTransaction {
                    transaction_id: row.try_get("transaction_id")?,
                    user_id: row.try_get("user_id")?,
                    txid: row.try_get("txid")?,
                    status,
                    reference: row.try_get("reference")?,
                    description: row.try_get("description")?,
                    satoshis: row.try_get("satoshis")?,
                    version: row.try_get("version")?,
                    lock_time: row.try_get("lock_time")?,
                    raw_tx: row.try_get("raw_tx")?,
                    input_beef: row.try_get("input_beef")?,
                    is_outgoing: row.try_get("is_outgoing")?,
                    // The row links its proof by id, which this read does not follow.
                    proof_txid: None,
                    created_at: row.try_get("created_at")?,
                    updated_at: row.try_get("updated_at")?,
                })
            })?;
            Ok(Some(read))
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
               type, provided_by, purpose, output_description, spent_by, sequence_number,
               spending_description, spendable, change, derivation_prefix, derivation_suffix,
               sender_identity_key, custom_instructions, created_at, updated_at
        FROM outputs
        WHERE user_id = ? AND txid = ?
        "#,
    )
    .bind(user_id)
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?;

    read_rows(
        &rows,
        entity_names::OUTPUT,
        "output_id",
        super::storage_sqlx::output_from_row,
    )
}

/// Wallet-managed change, which a basket insertion never reclassifies: the
/// reference's `isManagedChangeOutput` (ts-stack@4d0ea63c8
/// `storage/methods/managedChange.ts:10-34`: `type` `P2PKH`, `change`,
/// `providedBy` `storage`, `purpose` `change`, and a non-empty derivation
/// prefix and suffix) without its `providedBy` and `purpose` terms. A row
/// that is change with its full derivation holds what the wallet signs it
/// with, whatever those two say: the wallet payment merge before
/// 0.14.0-beta.1 (815b9f97) left them as they were (`provided_by` `you`,
/// `purpose` empty on an output of the wallet's own `createAction`), and a
/// synced row may carry a purpose of its own (#313). The reference's legacy recovery sweep
/// (`internalizeActionManagedChangePolicy.test.ts`) names a `custom` row,
/// `change` false, which this predicate still admits.
fn is_managed_change_output(output: &TableOutput) -> bool {
    let non_empty = |value: &Option<String>| value.as_deref().is_some_and(|v| !v.is_empty());
    output.output_type == "P2PKH"
        && output.change
        && non_empty(&output.derivation_prefix)
        && non_empty(&output.derivation_suffix)
}

/// The reference's `validateBasketMerges` (ts-stack@4d0ea63c8
/// `storage/methods/internalizeAction.ts:360-406`) for one basket insertion
/// naming an output the wallet already holds, before any row is written:
/// wallet-managed change is never reclassified, and an output in a basket
/// other than the default basket stays in it. An output in no basket, or in
/// the default basket without being wallet-managed change (the legacy
/// recovery state), may be swept into the requested basket. The requested
/// basket is looked up without being created, so a refused request creates
/// none.
async fn validate_basket_merge(
    conn: &mut SqliteConnection,
    user_id: i64,
    change_basket_id: i64,
    vout: u32,
    existing: &TableOutput,
    insertion: &BasketInsertion,
) -> Result<()> {
    if is_managed_change_output(existing) {
        return Err(Error::ValidationError(format!(
            "The outputs parameter must be output {vout} is wallet-managed change and cannot be \
             reclassified as a basket insertion"
        )));
    }
    let Some(current) = existing.basket_id else {
        return Ok(());
    };
    if current == change_basket_id {
        return Ok(());
    }
    let requested = find_basket_id(conn, user_id, &insertion.basket).await?;
    if requested != Some(current) {
        return Err(Error::ValidationError(format!(
            "The outputs parameter must be output {vout} is already assigned to a different \
             basket and cannot be reclassified as a basket insertion into {}",
            insertion.basket
        )));
    }
    Ok(())
}

/// The user's basket named `name` (as given, not deleted), without
/// creating it.
async fn find_basket_id(
    conn: &mut SqliteConnection,
    user_id: i64,
    name: &str,
) -> Result<Option<i64>> {
    Ok(sqlx::query_scalar(
        "SELECT basket_id FROM output_baskets WHERE user_id = ? AND name = ? AND is_deleted <> 1",
    )
    .bind(user_id)
    .bind(name)
    .fetch_optional(&mut *conn)
    .await?)
}

/// Gets or creates a basket and returns its ID.
async fn get_or_create_basket_id(
    conn: &mut SqliteConnection,
    user_id: i64,
    name: &str,
) -> Result<i64> {
    if let Some(basket_id) = find_basket_id(conn, user_id, name).await? {
        return Ok(basket_id);
    }

    // Create new basket
    let now = Utc::now();
    let result = sqlx::query(
        r#"
        INSERT INTO output_baskets (user_id, name, number_of_desired_utxos, minimum_desired_utxo_value, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?)
        "#,
    )
    .bind(user_id)
    .bind(name)
    .bind(DESIRED_UTXOS)
    .bind(LEAST_UTXO)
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
    let normalized = super::label::normalize_label(label);
    let label = normalized.as_str();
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
        Some(row) => get::<i64>(&row, "tx_label_id")?,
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
        Some(row) => get::<i64>(&row, "output_tag_id")?,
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

/// Take the checked proof a received payment is presented again with, on the
/// call's own write: the proof stored, every row of the txid `completed` with
/// it linked and the request with them. Returns whether it is stored. One the
/// proof gate defers is not: its root was checked all the same, so the payment
/// is `unproven` and its request `unmined`, as a payment first presented with
/// it is, and the proof pass stores the proof once the header has aged.
async fn take_repeated_proof(
    conn: &mut SqliteConnection,
    txid: &str,
    raw_tx: &[u8],
    vb: &ValidatedBump,
    now: chrono::DateTime<Utc>,
) -> Result<bool> {
    use super::proof_completion::{complete_on_proof, CheckedProof};
    let checked = match insert_proven_tx_from_bump(conn, txid, raw_tx, vb).await? {
        Some(id) => CheckedProof::read_on(conn, txid, id)
            .await?
            .map(|p| (id, p)),
        None => None,
    };
    if let Some((proven_tx_id, proof)) = checked {
        sqlx::query(
            "UPDATE proven_tx_reqs SET status = 'completed', proven_tx_id = ?, updated_at = ? WHERE txid = ?",
        )
        .bind(proven_tx_id)
        .bind(now)
        .bind(txid)
        .execute(&mut *conn)
        .await?;
        complete_on_proof(conn, &proof, now).await?;
        return Ok(true);
    }
    sqlx::query(
        "UPDATE transactions SET status = 'unproven', updated_at = ? \
         WHERE txid = ? AND is_outgoing = 0 AND status = 'sending'",
    )
    .bind(now)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    sqlx::query(concat!(
        "UPDATE proven_tx_reqs SET status = 'unmined', updated_at = ?, history = ",
        history_when_taken!(),
        " WHERE txid = ? AND status <> 'completed'"
    ))
    .bind(now)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    record_deferred_proof(conn, txid).await?;
    Ok(false)
}

/// The word a checked proof the proof gate defers is until it is stored: a
/// block holds it, so a node does (`chain`, `seen`).
async fn record_deferred_proof(conn: &mut SqliteConnection, txid: &str) -> Result<()> {
    super::held_receipts::record_take_on(
        conn,
        txid,
        BROADCAST_PROVIDER_CHAIN,
        BROADCAST_STATUS_SEEN,
    )
    .await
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
/// Stores both the raw transaction and the complete incoming BEEF, and
/// `history` where the caller has one to begin it with.
/// The input_beef is crucial for spending — it contains ancestor transactions
/// that are needed to construct valid BEEFs for outputs of this transaction.
///
/// Returns `true` if a new req was created, `false` if one already existed
/// (in which case its current status/owner is left untouched — TS parity
/// with `pr.isNew`).
async fn create_proven_tx_req(
    conn: &mut SqliteConnection,
    txid: &str,
    (raw_tx, input_beef, history): (&[u8], &[u8], Option<&str>),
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
        VALUES (?, ?, 0, coalesce(?, '{}'), '{}', 0, ?, ?, ?, ?)
        "#,
    )
    .bind(txid)
    .bind(status)
    .bind(history)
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
/// skipped (they cannot name an outpoint to look up), and so is a coinbase's,
/// which names no coin.
pub(crate) fn extract_input_outpoints(tx: &Transaction) -> Vec<(String, u32)> {
    tx.inputs()
        .iter()
        .filter_map(|i| {
            i.source_txid
                .map(|txid| (txid.to_string(), i.source_output_index))
        })
        .filter(|(source, _)| source != super::spends::NO_TRANSACTION)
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
        .bind(i64::from(*vout))
        .fetch_all(&mut *conn)
        .await?;

        for row in rows {
            let output_id: i64 = get(&row, "output_id")?;
            let row_user_id: i64 = get(&row, "user_id")?;
            let spendable = flag(&row, "spendable")?;
            let spent_by: Option<i64> = get(&row, "spent_by")?;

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

/// Synchronously broadcast a held presentation (a new row of this user
/// with no checked proof and no recorded take) once to each named
/// instance, and classify the answer (DECISIONS 29.1; readings 10 and 11
/// of section 30). Returns the classification, which the call then holds to
/// what the store says (`internalize_answer::as_the_store_holds`), and the
/// result of the status write after the post, which is never the call's error.
///
/// Posts the already-validated AtomicBEEF as-is (the reference's "Skip
/// looking up txids and building an aggregate beef, just this one txid and
/// the already validated atomic beef", ts-stack@edf6e03
/// `storage/methods/internalizeAction.ts:700-720`).
///
/// - TAKEN: an instance's answer is a node's word (an "already known" ack of
///   an explorer included), or the status sources hold it after a refusal. The take is written as
///   [`record_door_take`] writes it; the answer is `ReceivedAnswer::Taken`,
///   and held where that write failed: the store does not count the payment.
/// - RECEIVED BY A BROADCASTER, no node's word beside it: recorded, and the
///   payment is held (`TakeApplied::Short`), the answer `ReceivedAnswer::Held`.
/// - TAKEN BY NOBODY (every refusal, a double-spend word named or not, an
///   orphan-mempool hold, a transient word, no broadcaster reached, no
///   services configured): a hint (bsv-stack-lean #66). Each instance's
///   words go on the request's history (`record_door_post_hint`), a
///   competitor named is queued for a proof ask, nothing is undone, the
///   row stays `sending`, and the answer is `ReceivedAnswer::Held` with the
///   review status of reading 10. Unlike the reference (ts-stack@11faa7d1
///   `internalizeActionCore.ts:958-968`) no input is restored and no
///   `failed` is written on a broadcaster's word.
async fn broadcast_new_internalized_req(
    storage: &StorageSqlx,
    txid: &str,
    services: Option<(
        std::sync::Arc<dyn crate::services::WalletServices>,
        crate::storage::Own,
    )>,
    atomic_beef: &[u8],
    check: &super::competitor_proof::CompetitorCheck,
    (user, own_request): (i64, bool),
) -> (ReceivedAnswer, Result<()>) {
    // The services the door decided its guard with, never read again here,
    // and that guard.
    let (services, own) = match services {
        Some(s) => s,
        None => {
            // No instance to ask: held, `serviceError`, and the door's note
            // says why (0.14.0-beta.9 answered accepted here). The
            // send-waiting task posts it once a host gives the store
            // services.
            tracing::warn!(
                txid = %txid,
                "internalize: no services read at the door, or its post refused its start: nothing posted, the payment is held"
            );
            let written = storage
                .record_door_post_note(
                    txid,
                    user,
                    own_request,
                    false,
                    "serviceError",
                    &[door_note(NO_INSTANCE, NO_SERVICES)],
                    &[],
                )
                .await;
            return (ReceivedAnswer::no_answer(), written);
        }
    };

    let txids = [txid.to_string()];
    // Everything that waits on others is asked here, with no queue of a
    // manager held, and no write is open.
    let asked = async {
        let answer = services.post_beef_to_a_node(atomic_beef, &txids).await;
        // A refusal: the payer may have already broadcast this tx; a status
        // source that holds it makes it a success. An acceptance that
        // carries no entry for this transaction (a bundle accepted with no
        // word about it) is read the same way.
        let ask = answer.as_ref().is_ok_and(|results| {
            internalize_answer::takes_of(results, txid).is_empty()
                && (internalize_answer::any_refusal(results, txid)
                    || internalize_answer::unnamed_success(results, txid))
        });
        let alive = ask
            && super::process_action::reconcile_tx_status_via_services(&*services, txid)
                .await
                .is_alive();
        (answer, alive)
    };
    let ((answer, alive), back) = crate::storage::door_wait::apart(asked).await;
    if let Err(e) = back {
        return (ReceivedAnswer::no_answer(), Err(e));
    }
    let results_vec = match answer {
        Ok(r) => r,
        Err(e) => {
            let written = storage
                .record_door_post_note(
                    txid,
                    user,
                    own_request,
                    false,
                    "serviceError",
                    &[door_note(
                        NO_INSTANCE,
                        &format!("no instance answered: {e}"),
                    )],
                    &[],
                )
                .await;
            tracing::warn!(
                txid = %txid,
                error = %e,
                "internalize: transient broadcast error — req stays 'unsent', send_waiting will retry"
            );
            return (ReceivedAnswer::no_answer(), written);
        }
    };

    // What each broadcaster answered of it (`post_record.rs`).
    storage.record_post_answers(own, txid, &results_vec).await;

    // A take is read per txid (`internalize_answer::accepting_instances`):
    // an instance whose success names another txid did not take this one.
    let accepting = internalize_answer::takes_of(&results_vec, txid);
    let success = !accepting.is_empty();

    // Refused but held by a status source is a success.
    if !success && !alive {
        let status = internalize_answer::held_status(&results_vec, txid);
        let competitors = internalize_answer::named_competitors(&results_vec);
        // The history's word is the answer's status (one rule,
        // `internalize_answer::held_status`).
        let word = internalize_answer::status_word(status);
        let instances: Vec<InstanceNote> =
            results_vec.iter().map(|r| instance_note(r, txid)).collect();
        let written = storage
            .record_door_post_note(
                txid,
                user,
                own_request,
                internalize_answer::answered(&results_vec, txid),
                word,
                &instances,
                &competitors,
            )
            .await;
        tracing::warn!(
            txid = %txid,
            outcome = word,
            "internalize: broadcast drew no accepting word: a hint; the transaction stays held"
        );
        return (
            ReceivedAnswer::Held {
                status,
                competitors,
            },
            written,
        );
    }

    // Success (accepted, already known, or reconciled-alive).
    let takers: Vec<(&str, &str)> = if success {
        accepting
    } else {
        vec![(BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_SEEN)]
    };
    match record_door_take(storage, check, &takers).await {
        Ok(super::competitor_proof::TakeApplied::Short) => {
            // A broadcaster has the bytes, or a node holds it where the host
            // asks for the proof: valid, held, and asked after.
            let instances: Vec<InstanceNote> =
                results_vec.iter().map(|r| instance_note(r, txid)).collect();
            let written = storage
                .record_door_post_note(
                    txid,
                    user,
                    own_request,
                    true,
                    "serviceError",
                    &instances,
                    &[],
                )
                .await;
            (ReceivedAnswer::no_answer(), written)
        }
        Ok(super::competitor_proof::TakeApplied::Refused { competitor }) => {
            (ReceivedAnswer::refuted(competitor), Ok(()))
        }
        Ok(super::competitor_proof::TakeApplied::Applied) => (ReceivedAnswer::Taken, Ok(())),
        Ok(super::competitor_proof::TakeApplied::Withheld) => (ReceivedAnswer::no_answer(), Ok(())),
        Err(e) => (ReceivedAnswer::no_answer(), Err(e)),
    }
}

/// Ask the status sources about a held payment presented again, by its id:
/// one read, or the answer of the last one while that is young
/// (`repeat_asks.rs`), over within the door's wait for a node's word, with no
/// write open and no queue of a manager held. Where one holds it the payment is
/// taken as a take of the door's post is; any other answer, and none in time,
/// leaves it held. No broadcaster is handed anything.
async fn ask_of_held(
    storage: &StorageSqlx,
    services: &dyn crate::services::WalletServices,
    txid: &str,
    check: &super::competitor_proof::CompetitorCheck,
) -> ReceivedAnswer {
    let read = super::process_action::reconcile_tx_status_via_services(services, txid);
    let asked = storage.repeat_asks().said_of(txid, read);
    let (said, back) = crate::storage::door_wait::apart(asked).await;
    if !said.is_alive() {
        return ReceivedAnswer::no_answer();
    }
    let source = [(BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_SEEN)];
    let taken = match back {
        Ok(()) => record_door_take(storage, check, &source).await,
        Err(e) => Err(e),
    };
    use super::competitor_proof::TakeApplied;
    match taken {
        Ok(TakeApplied::Applied) => ReceivedAnswer::Taken,
        Ok(TakeApplied::Refused { competitor }) => ReceivedAnswer::refuted(competitor),
        Ok(TakeApplied::Short | TakeApplied::Withheld) => ReceivedAnswer::no_answer(),
        Err(e) => {
            // Not counted, and answered so: a later word takes it.
            tracing::warn!(
                txid = %txid,
                error = %e,
                marker = "held_payment_take_not_written",
                "internalize: a status source holds the payment and the take was not written: it is held"
            );
            ReceivedAnswer::no_answer()
        }
    }
}

/// The refusal predicate: not an orphan hold, not a service error, and a
/// double-spend word, a definitive rejection or an invalid word
/// (`internalize_answer` reads every instance's word by it).
pub(super) fn is_refusal(tr: &crate::services::PostTxResultForTxid) -> bool {
    !tr.orphan_mempool
        && !tr.service_error
        && (tr.double_spend
            || crate::storage::broadcast::is_definitive_rejection(tr)
            || tr.status.contains("46")
            || tr.status.contains("invalid"))
}

/// The instance name of the door's note when no instance answered (the
/// post itself faulted) or none could be asked.
const NO_INSTANCE: &str = "*";

/// The door's words when the store has no services: no instance to ask.
const NO_SERVICES: &str = "no services configured: nothing was posted";

/// One instance's note: its name, and its status and the data it sent for
/// `txid` (each result for `txid`, else its overall status and error).
fn instance_note(r: &crate::services::PostBeefResult, txid: &str) -> InstanceNote {
    let mine: Vec<String> = r
        .txid_results
        .iter()
        .filter(|tr| tr.txid == txid)
        .map(|tr| format!("{} [{}]", tr.status, tr.data.as_deref().unwrap_or("")))
        .collect();
    let word = if mine.is_empty() {
        format!("{} [{}]", r.status, r.error.as_deref().unwrap_or(""))
    } else {
        mine.join(", ")
    };
    door_note(&r.name, &word)
}

/// An instance's note, its name and words cleaned and bounded where they
/// are written (`wallet::internalize_answer::clean_words`, 256 bytes a
/// word): an instance's text is outside bytes.
fn door_note(instance: &str, word: &str) -> InstanceNote {
    use crate::wallet::internalize_answer as answer;
    InstanceNote {
        instance: answer::clean_words(instance, answer::MAX_INSTANCE_NAME_BYTES),
        word: answer::clean_words(word, answer::MAX_INSTANCE_WORDS_BYTES),
    }
}

/// A take of the door's post, through the one write that applies a take
/// (`competitor_proof::apply_take_on`): the request to `unmined` from every
/// word but `completed`, every row of the txid that is neither `failed` nor
/// `completed` to `unproven`, each take recorded; nothing raised while a
/// competitor's checked proof stands.
async fn record_door_take(
    storage: &StorageSqlx,
    check: &super::competitor_proof::CompetitorCheck,
    takers: &[(&str, &str)],
) -> Result<super::competitor_proof::TakeApplied> {
    #[cfg(test)]
    storage.busy_status_write()?;
    let mut tx = storage.write_tx().await?;
    let applied = super::competitor_proof::apply_take_on(
        &mut tx,
        check,
        takers,
        super::competitor_proof::TakeRows::Held,
        Utc::now(),
    )
    .await?;
    super::storage_sqlx::commit(tx).await?;
    tracing::info!(
        txid = %check.txid(),
        applied = applied.applied(),
        "internalize: tx broadcast/acknowledged: the take applied unless a competitor's proof stands"
    );
    Ok(applied)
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
/// 3. Sets the proven_tx_req status to 'invalid' (a 'doubleSpend' stays)
/// 4. Ends what the wallet built on it, but what a broadcaster may hold
///    (`ended_line`), all in one write
///
/// One a broadcaster may hold, itself or through one built on it, is left as
/// it is (`held.rs`).
///
/// NOTE: restoring the INPUT coins this internalize marked spent (Step 9b,
/// `mark_user_inputs_spent`) is NOT done here — it is transition-scoped and
/// the transitions are only known to the internalize call itself, so the
/// broadcast failure path (`broadcast_new_internalized_req`) calls
/// `restore_inputs_to_spendable` alongside this function. Callers reaching
/// this via the storage trait (txid only) cannot restore inputs.
pub async fn mark_internalized_tx_failed(storage: &StorageSqlx, txid: &str) -> Result<()> {
    let now = Utc::now();
    let mut tx = storage.write_tx().await?;

    // 1. Mark transaction as failed, with what is built on it
    let ids: Vec<i64> =
        sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_all(&mut *tx)
            .await?;
    if let Some(held) = storage.held_txid_on(&mut tx, txid).await? {
        // A broadcaster may hold it, or one built on it: a proof settles it.
        tracing::warn!(
            txid = %txid,
            why = %held.why(),
            marker = "held_payment_not_ended",
            "a received payment a broadcaster may hold is not ended: nothing written"
        );
        return Ok(());
    }
    let mut line = super::spends::built_on(&mut tx, &ids).await?;
    let with = super::ended_line::With::WhatNobodyHolds;
    let why = super::end_record::Why::of(super::end_record::EndCause::PostFailed);
    let ended =
        super::ended_line::end_on(storage, &mut tx, &mut line, &ids, with, why, now).await?;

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
    .execute(&mut *tx)
    .await?;

    // 3. Mark proven_tx_req as invalid
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'invalid', updated_at = ? \
         WHERE txid = ? AND status <> 'doubleSpend'",
    )
    .bind(now)
    .bind(txid)
    .execute(&mut *tx)
    .await?;
    super::storage_sqlx::commit(tx).await?;
    storage.settle_ended(None, &ended).await;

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

    /// A valid compressed public key for the payments' senderIdentityKey.
    const PAYER: &str = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798";

    /// Helper to create test storage.
    pub(super) async fn create_test_storage() -> StorageSqlx {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate(
                "test-wallet",
                "0000000000000000000000000000000000000000000000000000000000000000",
            )
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let mut tracker = MockChainTracker::new(PROVEN_HEIGHT + 6);
        tracker.add_root(PROVEN_HEIGHT, test_parent().1);
        storage
            .set_chain_tracker(Arc::new(CountingTracker::new(tracker)))
            .await;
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

    /// Helper to create a test user.
    pub(super) async fn create_test_user(storage: &StorageSqlx) -> i64 {
        create_test_auth(storage).await.user_id.unwrap()
    }

    /// The test user as the pair the store gave.
    pub(super) async fn create_test_auth(storage: &StorageSqlx) -> crate::storage::AuthId {
        let (user, _) = storage
            .find_or_insert_user(
                "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798",
            )
            .await
            .unwrap();
        crate::storage::AuthId::with_user_id(user.identity_key, user.user_id)
    }

    /// Helper to create a simple test transaction and AtomicBEEF.
    pub(super) fn create_test_atomic_beef() -> (Vec<u8>, String, u64) {
        create_test_atomic_beef_spending(&test_parent().1, 0)
    }

    /// Locally generated funding parent with a matching raw body and txid.
    fn test_parent() -> (Vec<u8>, String) {
        raw_tx_spending(&[(&"11".repeat(32), 0)], 20_000)
    }

    fn merge_test_parent(beef: &mut Beef) {
        let (raw, txid) = test_parent();
        let bump = beef.merge_bump(MerklePath::from_coinbase_txid(
            crate::tid(&txid),
            PROVEN_HEIGHT,
        ));
        beef.merge_raw_tx(raw, Some(bump)).unwrap();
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
        tx.set_version(1);
        tx.set_lock_time(0);

        // Add the input spending the requested outpoint
        let mut input = TransactionInput::new(crate::tid(source_txid), source_vout);
        input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        tx.inputs_mut().push(input);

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
        tx.outputs_mut().push(output);

        let txid = tx.id();

        // Create BEEF with this transaction
        let mut beef = Beef::new();
        // The unmined subject spends a full parent anchored by a synthetic
        // single-leaf proof. The subject itself has no BUMP.
        merge_test_parent(&mut beef);
        beef.merge_transaction(tx);

        // Use to_binary_atomic to create AtomicBEEF format with embedded txid
        let beef_bytes = beef.to_binary_atomic(crate::tid(&txid)).unwrap();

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
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;

        let (beef_bytes, txid, satoshis) = create_test_atomic_beef();

        let args = InternalizeActionArgs {
            tx: beef_bytes,
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                payment_remittance: Some(WalletPayment {
                    derivation_prefix: "dGVzdF9wcmVmaXg=".to_string(),
                    derivation_suffix: "dGVzdF9zdWZmaXg=".to_string(),
                    sender_identity_key: PAYER.to_string(),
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

    /// `payment`'s output 0 as a basket insertion into `assets`.
    fn as_insertion(payment: &InternalizeActionArgs) -> InternalizeActionArgs {
        let mut insertion = payment.clone();
        insertion.outputs[0] = InternalizeOutput {
            output_index: 0,
            protocol: BASKET_INSERTION_PROTOCOL.to_string(),
            payment_remittance: None,
            insertion_remittance: Some(BasketInsertion {
                basket: "assets".to_string(),
                custom_instructions: None,
                tags: None,
            }),
        };
        insertion
    }

    #[tokio::test]
    async fn wallet_payment_origin_is_marked_on_insert_and_basket_conversion() {
        for convert_basket in [false, true] {
            let storage = create_test_storage().await;
            let user_id = create_test_user(&storage).await;
            let (bytes, txid, satoshis) = create_test_atomic_beef();
            let payment = wallet_payment_args(bytes, "received origin");
            if convert_basket {
                internalize_action_internal(&storage, user_id, as_insertion(&payment))
                    .await
                    .unwrap();
                // Caller-managed or synced custom rows can lack the origin mark.
                sqlx::query("UPDATE outputs SET purpose = '', provided_by = 'you' WHERE txid = ?")
                    .bind(&txid)
                    .execute(storage.writer())
                    .await
                    .unwrap();
            }
            for expected_satoshis in [satoshis as i64, 0] {
                let result = internalize_action_internal(&storage, user_id, payment.clone())
                    .await
                    .unwrap();
                assert_eq!(result.satoshis, expected_satoshis);
                let mark: (String, String, bool) = sqlx::query_as(
                    "SELECT purpose, provided_by, change FROM outputs WHERE txid = ?",
                )
                .bind(&txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
                assert_eq!(mark, ("receive".to_string(), "storage".to_string(), true));
            }
        }
    }

    /// #453: the door stores the validated sender, the value the reference's
    /// storage writes on insert and on a basket conversion (ts-stack@edf6e03
    /// storage/methods/internalizeAction.ts:778, 804, from `this.vargs` at 240
    /// and 425): validateHexString's trimmed, lowercased key (validationHelpers.ts
    /// 524, 533), not the sender as supplied.
    #[tokio::test]
    async fn padded_sender_is_stored_as_validated_on_insert_and_basket_conversion() {
        for convert_basket in [false, true] {
            let storage = create_test_storage().await;
            let user_id = create_test_user(&storage).await;
            let (bytes, txid, _) = create_test_atomic_beef();
            let mut payment = wallet_payment_args(bytes, "padded sender");
            if let Some(remittance) = payment.outputs[0].payment_remittance.as_mut() {
                remittance.sender_identity_key = format!(" \u{FEFF}{}\n", PAYER.to_uppercase());
            }
            if convert_basket {
                internalize_action_internal(&storage, user_id, as_insertion(&payment))
                    .await
                    .unwrap();
            }
            internalize_action_internal(&storage, user_id, payment)
                .await
                .unwrap();
            let (stored,): (Option<String>,) =
                sqlx::query_as("SELECT sender_identity_key FROM outputs WHERE txid = ?")
                    .bind(&txid)
                    .fetch_one(storage.pool())
                    .await
                    .unwrap();
            assert_eq!(
                stored.as_deref(),
                Some(PAYER),
                "conversion: {convert_basket}"
            );
        }
    }

    #[tokio::test]
    async fn test_internalize_basket_insertion_happy_path() {
        let storage = create_test_storage().await;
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
        let mut raw: Vec<u8> = Vec::new();
        raw.extend_from_slice(&1u32.to_le_bytes());
        raw.push(inputs.len() as u8);
        for (txid, vout) in inputs {
            let mut prev = hex::decode(txid).unwrap();
            prev.reverse();
            raw.extend_from_slice(&prev);
            raw.extend_from_slice(&vout.to_le_bytes());
            raw.extend_from_slice(&[1, 0]); // OP_0, consumed by OP_DROP
            raw.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
        }
        raw.push(1);
        raw.extend_from_slice(&satoshis.to_le_bytes());
        raw.extend_from_slice(&[2, 0x75, 0x51]); // OP_DROP OP_1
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
        beef.merge_raw_tx(raw, None).unwrap();
        let bytes = beef.to_binary_atomic(crate::tid(&txid)).unwrap();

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
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;

        let (anchor, anchor_txid) = raw_tx_spending(&[(&"11".repeat(32), 0)], 50_000);
        let mut beef = Beef::new();
        let bump = beef.merge_bump(MerklePath::from_coinbase_txid(
            crate::tid(&anchor_txid),
            900_000,
        ));
        beef.merge_raw_tx(anchor, Some(bump)).unwrap();
        let mut tracker = MockChainTracker::new(900_006);
        tracker.add_root(900_000, anchor_txid.clone());
        storage
            .set_chain_tracker(Arc::new(CountingTracker::new(tracker)))
            .await;
        let mut parent = anchor_txid;
        for i in 0..1_000u64 {
            let (raw, txid) = raw_tx_spending(&[(&parent, 0)], 49_000 - i);
            beef.merge_raw_tx(raw, None).unwrap();
            parent = txid;
        }
        let bytes = beef.to_binary_atomic(crate::tid(&parent)).unwrap();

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
                    derivation_prefix: "cHJlZml4".to_string(),
                    derivation_suffix: "c3VmZml4".to_string(),
                    sender_identity_key: PAYER.to_string(),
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
    async fn test_load_existing_outputs_preserves_origin_and_metadata() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let txid = "93".repeat(32);
        let (transaction_id, output_id) = seed_change_coin(&storage, user_id, &txid, 0, 42).await;
        let mut conn = storage.writer().acquire().await.unwrap();
        sqlx::query(
            "UPDATE outputs SET provided_by = 'storage', purpose = 'receive',
             output_description = 'Received payment', spent_by = ?, sequence_number = -1,
             spending_description = 'Spent payment' WHERE output_id = ?",
        )
        .bind(transaction_id)
        .bind(output_id)
        .execute(&mut *conn)
        .await
        .unwrap();

        let outputs = load_existing_outputs(&mut conn, user_id, &txid)
            .await
            .unwrap();
        assert_eq!(outputs.len(), 1);
        let output = &outputs[0];
        assert_eq!(output.output_id, output_id);
        assert_eq!(output.provided_by, "storage");
        assert_eq!(output.purpose.as_deref(), Some("receive"));
        assert_eq!(
            output.output_description.as_deref(),
            Some("Received payment")
        );
        assert_eq!(output.spent_by, Some(transaction_id));
        assert_eq!(output.sequence_number, Some(u32::MAX));
        assert_eq!(
            output.spending_description.as_deref(),
            Some("Spent payment")
        );

        sqlx::query(
            "UPDATE outputs SET output_description = NULL, spent_by = NULL,
             sequence_number = NULL, spending_description = NULL WHERE output_id = ?",
        )
        .bind(output_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let outputs = load_existing_outputs(&mut conn, user_id, &txid)
            .await
            .unwrap();
        assert_eq!(outputs.len(), 1);
        let output = &outputs[0];
        assert_eq!(output.provided_by, "storage");
        assert_eq!(output.purpose.as_deref(), Some("receive"));
        assert_eq!(output.output_description, None);
        assert_eq!(output.spent_by, None);
        assert_eq!(output.sequence_number, None);
        assert_eq!(output.spending_description, None);
    }

    #[tokio::test]
    async fn test_internalize_existing_transaction_merge() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;

        let (beef_bytes, _txid, satoshis) = create_test_atomic_beef();

        // First internalization
        let args1 = InternalizeActionArgs {
            tx: beef_bytes.clone(),
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                payment_remittance: Some(WalletPayment {
                    derivation_prefix: "cHJlZml4MQ==".to_string(),
                    derivation_suffix: "c3VmZml4MQ==".to_string(),
                    sender_identity_key: PAYER.to_string(),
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
                    derivation_prefix: "cHJlZml4Mg==".to_string(),
                    derivation_suffix: "c3VmZml4Mg==".to_string(),
                    sender_identity_key: PAYER.to_string(),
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

    #[tokio::test]
    async fn test_internalize_received_payment_stays_change_under_a_basket_insertion() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;

        let (beef_bytes, _txid, satoshis) = create_test_atomic_beef();

        // First as wallet payment
        let args1 = InternalizeActionArgs {
            tx: beef_bytes.clone(),
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                payment_remittance: Some(WalletPayment {
                    derivation_prefix: "cHJlZml4".to_string(),
                    derivation_suffix: "c3VmZml4".to_string(),
                    sender_identity_key: PAYER.to_string(),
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

        // Second - switch to custom basket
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

        // The reference refuses wallet-managed change named by a basket
        // insertion (ts-stack@4d0ea63c8 storage/methods/internalizeAction.ts:
        // 385-390): the received payment stays change.
        let refused = internalize_action_internal(&storage, user_id, args2)
            .await
            .unwrap_err();
        assert_eq!(
            refused.to_string(),
            "Validation error: The outputs parameter must be output 0 is wallet-managed change \
             and cannot be reclassified as a basket insertion"
        );
        let (kind, change): (String, i64) =
            sqlx::query_as("SELECT type, change FROM outputs WHERE vout = 0")
                .fetch_one(storage.writer())
                .await
                .unwrap();
        assert_eq!((kind.as_str(), change), ("P2PKH", 1));
    }

    #[tokio::test]
    async fn test_internalize_add_labels_during_merge() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;

        let (beef_bytes, txid, _satoshis) = create_test_atomic_beef();

        // First with one label
        let args1 = InternalizeActionArgs {
            tx: beef_bytes.clone(),
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                payment_remittance: Some(WalletPayment {
                    derivation_prefix: "cHJlZml4".to_string(),
                    derivation_suffix: "c3VmZml4".to_string(),
                    sender_identity_key: PAYER.to_string(),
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
                    derivation_prefix: "cHJlZml4".to_string(),
                    derivation_suffix: "c3VmZml4".to_string(),
                    sender_identity_key: PAYER.to_string(),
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
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;

        // Create a transaction with multiple outputs
        let mut tx = Transaction::new();
        tx.set_version(1);
        tx.set_lock_time(0);

        let mut input = TransactionInput::new(crate::tid(&test_parent().1), 0);
        input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        tx.inputs_mut().push(input);

        tx.outputs_mut().push(TransactionOutput {
            satoshis: Some(10000),
            locking_script: LockingScript::from_hex(
                "76a914000000000000000000000000000000000000000088ac",
            )
            .unwrap(),
            change: false,
        });

        tx.outputs_mut().push(TransactionOutput {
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
        let beef_bytes = beef.to_binary_atomic(crate::tid(&txid)).unwrap();

        let args = InternalizeActionArgs {
            tx: beef_bytes,
            outputs: vec![
                InternalizeOutput {
                    output_index: 0,
                    protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                    payment_remittance: Some(WalletPayment {
                        derivation_prefix: "cHJlZml4MA==".to_string(),
                        derivation_suffix: "c3VmZml4MA==".to_string(),
                        sender_identity_key: PAYER.to_string(),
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

    pub(super) fn wallet_payment_args(
        beef_bytes: Vec<u8>,
        description: &str,
    ) -> InternalizeActionArgs {
        InternalizeActionArgs {
            tx: beef_bytes,
            outputs: vec![InternalizeOutput {
                output_index: 0,
                protocol: WALLET_PAYMENT_PROTOCOL.to_string(),
                payment_remittance: Some(WalletPayment {
                    derivation_prefix: "dGVzdF9wcmVmaXg=".to_string(),
                    derivation_suffix: "dGVzdF9zdWZmaXg=".to_string(),
                    sender_identity_key: PAYER.to_string(),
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
    fn create_proven_atomic_beef() -> (Vec<u8>, String, u64, MerklePath, CountingTracker) {
        let mut tx = Transaction::new();
        tx.set_version(1);
        tx.set_lock_time(0);

        let mut input = TransactionInput::new(
            crate::tid("0000000000000000000000000000000000000000000000000000000000000000"),
            0,
        );
        input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        tx.inputs_mut().push(input);

        let satoshis = 10000u64;
        tx.outputs_mut().push(TransactionOutput {
            satoshis: Some(satoshis),
            locking_script: LockingScript::from_hex(
                "76a914000000000000000000000000000000000000000088ac",
            )
            .unwrap(),
            change: false,
        });

        let txid = tx.id();
        let raw_tx = tx.to_binary();

        let bump = MerklePath::from_coinbase_txid(crate::tid(&txid), PROVEN_HEIGHT);
        let merkle_root = bump.compute_root(Some(crate::tid(&txid))).unwrap();

        let mut beef = Beef::new();
        let bump_index = beef.merge_bump(bump.clone());
        beef.merge_raw_tx(raw_tx, Some(bump_index)).unwrap();

        let beef_bytes = beef.to_binary_atomic(crate::tid(&txid)).unwrap();

        let mut tracker = MockChainTracker::new(PROVEN_HEIGHT + 6);
        tracker.add_root(PROVEN_HEIGHT, merkle_root.to_string());

        (
            beef_bytes,
            txid,
            satoshis,
            bump,
            CountingTracker::new(tracker),
        )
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
    /// retry backstop), and the transaction is held `sending`: the coin is
    /// not selectable (DECISIONS 29.1).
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
        // Held (DECISIONS 29.1): no proof and no take is `sending`, offered
        // by no rule.
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("sending")
        );
        assert_eq!(count_selectable_coins(&storage, user_id).await, 0);
    }

    /// New-path internalize + a double-spend word no status source
    /// contradicts: a hint (bsv-stack-lean #66). The internalize succeeds,
    /// the req stays 'unsent' for the re-ask with the word on its history,
    /// the tx is held `sending` and its outputs keep their words
    /// (DECISIONS 29.1). Until 0.7.4 it errored and wrote the tx 'failed',
    /// its outputs unspendable.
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
        // Held (DECISIONS 29.1): no proof and no take is `sending`, offered
        // by no rule.
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("sending")
        );
        assert_eq!(count_selectable_coins(&storage, user_id).await, 0);
    }

    /// Merge into a pre-existing 'nosend' tx without proof: tx is promoted
    /// to 'unproven' and the 'nosend' req is advanced to 'unmined'
    /// (TS mergedInternalize wasNoSend parity, internalizeAction.ts:526-554).
    /// The merged coin becomes selectable.
    #[tokio::test]
    async fn test_merge_nosend_promotes_tx_and_advances_req() {
        let storage = create_test_storage().await;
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
        let storage = create_test_storage().await;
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
        let storage = create_test_storage().await;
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
        assert_eq!(
            merkle_root,
            bump.compute_root(Some(crate::tid(&txid)))
                .unwrap()
                .to_string()
        );
        assert_eq!(merkle_path, bump.to_binary().unwrap());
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

    /// A missing header service holds the payment and writes nothing.
    #[tokio::test]
    async fn test_new_internalize_holds_without_chaintracker() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (bytes, txid, ..) = create_proven_atomic_beef();
        storage.clear_chain_tracker().await;
        let result = internalize_action_internal(
            &storage,
            user_id,
            wallet_payment_args(bytes, "no header service"),
        )
        .await;
        assert!(matches!(result, Err(Error::ServiceError(_))));
        assert_eq!(tx_status(&storage, user_id, &txid).await, None);
        assert_eq!(req_status(&storage, &txid).await, None);
        assert!(proven_tx_row(&storage, &txid).await.is_none());
        assert_eq!(count_selectable_coins(&storage, user_id).await, 0);
    }

    /// A ChainTracker that rejects the claimed root must not yield a stored
    /// proof. (Since #103 the spend verifier refuses the whole internalize for
    /// a bad root, `Error::InvalidBeef { RootNotCarried }`; this pins that a
    /// rejected proof is never persisted either way.)
    #[tokio::test]
    async fn test_new_internalize_rejected_bump_stores_no_proof() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (beef_bytes, txid, _satoshis, _bump, _good) = create_proven_atomic_beef();

        // A tracker that knows the height but has a DIFFERENT root there.
        let mut liar = MockChainTracker::new(PROVEN_HEIGHT + 6);
        liar.add_root(PROVEN_HEIGHT, "aa".repeat(32));
        storage
            .set_chain_tracker(Arc::new(CountingTracker::new(liar)))
            .await;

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

    /// Missing headers leave a pre-existing nosend action unchanged.
    #[tokio::test]
    async fn test_merge_nosend_without_headers_is_unchanged() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (bytes, txid, ..) = create_proven_atomic_beef();
        storage.clear_chain_tracker().await;
        insert_existing_tx(&storage, user_id, &txid, "nosend").await;
        insert_req(&storage, &txid, "nosend").await;
        let result = internalize_action_internal(
            &storage,
            user_id,
            wallet_payment_args(bytes, "merge without headers"),
        )
        .await;
        assert!(matches!(result, Err(Error::ServiceError(_))));
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("nosend")
        );
        assert_eq!(req_status(&storage, &txid).await.as_deref(), Some("nosend"));
        assert!(proven_tx_row(&storage, &txid).await.is_none());
        assert_eq!(count_selectable_coins(&storage, user_id).await, 0);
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
            beef.find_txid(crate::tid(&txid))
                .unwrap()
                .tx()
                .unwrap()
                .to_binary(),
            None,
        )
        .unwrap();
        let args = wallet_payment_args(
            stub.to_binary_atomic(crate::tid(&txid)).unwrap(),
            "missing ancestry",
        );
        let result = internalize_action_internal(&storage, user_id, args).await;
        assert!(matches!(
            result,
            Err(Error::InvalidBeef {
                kind: bsv_rs::transaction::Kind::InputNamesNoElement,
                ..
            })
        ));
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
        let claim =
            extract_bump_claim(beef.find_bump(crate::tid(&txid)), &txid).expect("BUMP present");
        assert_eq!(claim.height, PROVEN_HEIGHT);
        assert_eq!(claim.idx, 0);
        assert_eq!(
            claim.computed_root,
            bump.compute_root(Some(crate::tid(&txid)))
                .unwrap()
                .to_string()
        );
        assert_eq!(claim.merkle_path, bump.to_binary().unwrap());

        let (plain_bytes, plain_txid, _s) = create_test_atomic_beef();
        let complete = Beef::from_binary(&plain_bytes).unwrap();
        let mut plain = Beef::new();
        plain
            .merge_raw_tx(
                complete
                    .find_txid(crate::tid(&plain_txid))
                    .unwrap()
                    .tx()
                    .unwrap()
                    .to_binary(),
                None,
            )
            .unwrap();
        assert!(
            extract_bump_claim(plain.find_bump(crate::tid(&plain_txid)), &plain_txid).is_none()
        );
    }

    /// A BUMP that does not actually contain the target txid yields no claim —
    /// an unrelated proof can never be attached to a txid.
    #[test]
    fn test_extract_bump_claim_rejects_unrelated_bump() {
        let (beef_bytes, txid, ..) = create_proven_atomic_beef();
        let mut beef = Beef::from_binary(&beef_bytes).unwrap();
        // Replace the BUMP with one proving a DIFFERENT txid at the same height.
        let other = MerklePath::from_coinbase_txid(crate::tid(&"7c".repeat(32)), PROVEN_HEIGHT);
        beef.edit_bump(0, |b| *b = other).unwrap();
        assert!(
            extract_bump_claim(beef.find_bump(crate::tid(&txid)), &txid).is_none(),
            "a BUMP that does not contain the txid must not be usable as its proof"
        );
    }

    // =========================================================================
    // Spent-input parity tests (TS: internalizeAction.ts markUserInputsSpent /
    // restoreInputsToSpendable; ts test suite
    // test/storage/internalizeActionMarkInputsSpent.test.ts)
    // =========================================================================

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

    /// ts case 5: restore reverses a transition: spendable = 1 and
    /// spent_by = NULL.
    #[tokio::test]
    async fn test_restore_reverses_transitions() {
        let storage = create_test_storage().await;
        let user_a = create_test_user(&storage).await;
        let coin_txid = "11".repeat(32);
        let (_ta, out_a) = seed_change_coin(&storage, user_a, &coin_txid, 0, 5000).await;
        let spender_tx_id =
            insert_existing_tx(&storage, user_a, &"22".repeat(32), "unproven").await;

        let mut conn = storage.writer().acquire().await.unwrap();
        let transitions =
            mark_user_inputs_spent(&mut conn, user_a, spender_tx_id, &[(coin_txid.clone(), 0)])
                .await
                .unwrap();
        drop(conn);
        assert_eq!(transitions.len(), 1);

        restore_inputs_to_spendable(storage.writer(), &transitions)
            .await
            .unwrap();

        let (spendable, spent_by, _) = output_state(&storage, out_a).await;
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
        tx.inputs_mut()
            .push(TransactionInput::new(crate::tid(&"aa".repeat(32)), 3));
        let mut missing = TransactionInput::new(crate::tid(&"bb".repeat(32)), 1);
        missing.source_txid = None;
        tx.inputs_mut().push(missing);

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

    // =========================================================================
    // #103: the paying transaction's unlocking scripts
    // =========================================================================

    /// The parent's output 0 is `PUSH(abcd) OP_EQUAL`: an unlocking script
    /// that pushes `abcd` spends it, any other push fails it.
    const ABCD_EQUAL: &str = "02abcd87";

    /// A header service that counts the requests it answers (Rule 28: the
    /// door asks for roots, never an explorer).
    struct CountingTracker {
        inner: MockChainTracker,
        requests: std::sync::atomic::AtomicUsize,
    }

    impl CountingTracker {
        fn new(inner: MockChainTracker) -> Self {
            Self {
                inner,
                requests: std::sync::atomic::AtomicUsize::new(0),
            }
        }
    }

    #[async_trait::async_trait]
    impl bsv_rs::transaction::ChainTracker for CountingTracker {
        async fn is_valid_root_for_height(
            &self,
            root: &str,
            height: u32,
        ) -> std::result::Result<bool, bsv_rs::transaction::ChainTrackerError> {
            self.requests
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.is_valid_root_for_height(root, height).await
        }

        async fn current_height(
            &self,
        ) -> std::result::Result<u32, bsv_rs::transaction::ChainTrackerError> {
            self.requests
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.current_height().await
        }

        async fn mining_tip(
            &self,
        ) -> std::result::Result<
            Option<bsv_rs::transaction::beef_stream::ChainTip>,
            bsv_rs::transaction::ChainTrackerError,
        > {
            self.requests
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Some(crate::services::chain_tip(
                &bsv_rs::block::ChainParams::mainnet(),
                self.inner.height,
                1_700_000_000,
                419_328,
                None,
            )))
        }
    }

    /// A BRC-29 wallet payment whose unproven paying transaction spends a
    /// proven parent's `ABCD_EQUAL` output with `unlocking`. Returns the
    /// AtomicBEEF, the payment's txid, and a tracker that carries the
    /// parent's root.
    fn payment_spending_abcd(unlocking: &str) -> (Vec<u8>, String, MockChainTracker) {
        let mut parent = Transaction::new();
        parent.set_version(1);
        let mut funding = TransactionInput::new(crate::tid(&"11".repeat(32)), 0);
        funding.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        parent.inputs_mut().push(funding);
        parent.outputs_mut().push(TransactionOutput {
            satoshis: Some(20_000),
            locking_script: LockingScript::from_hex(ABCD_EQUAL).unwrap(),
            change: false,
        });
        let parent_txid = parent.id();

        let mut payment = Transaction::new();
        payment.set_version(1);
        let mut input = TransactionInput::new(crate::tid(&parent_txid), 0);
        input.unlocking_script = Some(UnlockingScript::from_hex(unlocking).unwrap());
        payment.inputs_mut().push(input);
        payment.outputs_mut().push(TransactionOutput {
            satoshis: Some(10_000),
            locking_script: LockingScript::from_hex(
                "76a914000000000000000000000000000000000000000088ac",
            )
            .unwrap(),
            change: false,
        });
        let txid = payment.id();

        let bump = MerklePath::from_coinbase_txid(crate::tid(&parent_txid), PROVEN_HEIGHT);
        let root = bump.compute_root(Some(crate::tid(&parent_txid))).unwrap();
        let mut beef = Beef::new();
        let bump_index = beef.merge_bump(bump);
        beef.merge_raw_tx(parent.to_binary(), Some(bump_index))
            .unwrap();
        beef.merge_transaction(payment);
        let bytes = beef.to_binary_atomic(crate::tid(&txid)).unwrap();

        let mut tracker = MockChainTracker::new(PROVEN_HEIGHT + 6);
        tracker.add_root(PROVEN_HEIGHT, root.to_string());
        (bytes, txid, tracker)
    }

    /// bsv-rs's verifier on the two payments: the valid one is `Valid`, the
    /// failing one is `SpendRefused` at its input with the interpreter's
    /// reason. The failing spend is not `Invalid`: it is none of the
    /// byte kinds `Error::InvalidBeef` carries (#103).
    #[test]
    fn the_verifier_refuses_the_failing_spend_and_takes_the_valid_one() {
        use bsv_rs::transaction::beef_stream::SpendRefusal;
        use bsv_rs::transaction::{verify_stream, Verdict};

        let (bytes, _, tracker) = payment_spending_abcd("02abcd");
        let verdict = verify_stream(&bytes[..], &tracker, None).unwrap();
        assert!(verdict.is_valid(), "the valid payment: {verdict:?}");

        let (bytes, txid, tracker) = payment_spending_abcd("02abce");
        let verdict = verify_stream(&bytes[..], &tracker, None).unwrap();
        match verdict {
            Verdict::SpendRefused {
                offset,
                txid: spender,
                input,
                why: SpendRefusal::Script(reason),
            } => {
                assert_eq!(
                    bsv_rs::transaction::beef_stream::display_hex(&spender),
                    txid
                );
                assert_eq!(input, Some(0));
                assert_eq!(offset, 156, "the payment's input 0");
                assert_eq!(
                    reason,
                    "The top stack element must be truthy after script evaluation."
                );
            }
            other => panic!("expected a refused spend, got {other:?}"),
        }
    }

    /// Rule 28's pin: the valid unproven payment over a proven parent costs
    /// the tracker one root request and one mining-context request.
    #[tokio::test]
    async fn a_valid_unproven_payment_checks_one_root_and_one_mining_context() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (bytes, txid, inner) = payment_spending_abcd("02abcd");
        let tracker = Arc::new(CountingTracker {
            inner,
            requests: std::sync::atomic::AtomicUsize::new(0),
        });
        storage.set_chain_tracker(tracker.clone()).await;

        let result = internalize_action_internal(
            &storage,
            user_id,
            wallet_payment_args(bytes, "a valid unproven payment"),
        )
        .await
        .unwrap();

        assert!(result.base.accepted);
        // No services, no post, no take: held (DECISIONS 29.1).
        assert_eq!(
            tx_status(&storage, user_id, &txid).await.as_deref(),
            Some("sending")
        );
        assert_eq!(
            tracker.requests.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "one root and one mining context, each asked once"
        );
    }

    /// #103: a BRC-29 wallet payment whose unproven paying transaction
    /// carries an unlocking script that fails is refused before anything is
    /// stored: no transaction row, no received coin, no request.
    #[tokio::test]
    async fn a_payment_whose_unlocking_script_fails_is_refused() {
        let storage = create_test_storage().await;
        let user_id = create_test_user(&storage).await;
        let (bytes, txid, tracker) = payment_spending_abcd("02abce");
        storage
            .set_chain_tracker(Arc::new(CountingTracker::new(tracker)))
            .await;

        let result = internalize_action_internal(
            &storage,
            user_id,
            wallet_payment_args(bytes, "a payment whose script fails"),
        )
        .await;

        match result.expect_err("a failing unlocking script is refused") {
            Error::SpendRefused {
                offset,
                txid: spender,
                input,
                why,
            } => {
                assert_eq!(offset, 156);
                assert_eq!(spender, txid);
                assert_eq!(input, Some(0));
                assert_eq!(
                    why,
                    bsv_rs::transaction::beef_stream::SpendRefusal::Script(
                        "The top stack element must be truthy after script evaluation.".into()
                    )
                );
            }
            other => panic!("expected the verifier's spend refusal, got {other:?}"),
        }
        assert_eq!(tx_status(&storage, user_id, &txid).await, None);
        assert_eq!(req_status(&storage, &txid).await, None);
        assert_eq!(count_selectable_coins(&storage, user_id).await, 0);
    }

    struct UnavailableHeaders(u8);

    #[tokio::test]
    async fn mining_finality_uses_both_tip_height_and_median_time() {
        for (lock_time, accepted) in [
            (PROVEN_HEIGHT + 6, true),
            (PROVEN_HEIGHT + 7, false),
            (1_699_999_999, true),
            (1_700_000_000, false),
        ] {
            let (bytes, _, tracker) = payment_spending_abcd("02abcd");
            let incoming = read_incoming_payment(&bytes).unwrap();
            let mut payment = Transaction::from_binary(&incoming.body.unwrap().raw).unwrap();
            payment.set_lock_time(lock_time);
            payment.inputs_mut()[0].sequence = 0;
            let txid = payment.id();
            let parent_id = payment.inputs()[0].source_txid.as_ref().unwrap();
            let original = Beef::from_binary(&bytes).unwrap();
            let parent = original
                .find_txid(*parent_id)
                .unwrap()
                .tx()
                .unwrap()
                .to_binary();
            let mut beef = Beef::new();
            let bump = beef.merge_bump(original.bumps()[0].clone());
            beef.merge_raw_tx(parent, Some(bump)).unwrap();
            beef.merge_transaction(payment);
            let bytes = beef.to_binary_atomic(crate::tid(&txid)).unwrap();
            let storage = create_test_storage().await;
            let user_id = create_test_user(&storage).await;
            storage
                .set_chain_tracker(Arc::new(CountingTracker::new(tracker)))
                .await;
            let result = internalize_action_internal(
                &storage,
                user_id,
                wallet_payment_args(bytes, "mining finality"),
            )
            .await;
            if accepted {
                assert!(result.unwrap().base.accepted);
            } else {
                assert!(
                    matches!(result, Err(Error::SpendRefused {
                    txid: ref refused, input: None, why: bsv_rs::transaction::beef_stream::SpendRefusal::NonFinal { lock_time: refused_time }, ..
                }) if refused == &txid && refused_time == lock_time),
                    "{result:?}"
                );
                assert_eq!(tx_status(&storage, user_id, &txid).await, None);
                assert_eq!(req_status(&storage, &txid).await, None);
            }
        }
    }

    #[async_trait::async_trait]
    impl bsv_rs::transaction::ChainTracker for UnavailableHeaders {
        async fn current_height(
            &self,
        ) -> std::result::Result<u32, bsv_rs::transaction::ChainTrackerError> {
            panic!("the verifier needs mining context, not a height alone")
        }

        async fn mining_tip(
            &self,
        ) -> std::result::Result<
            Option<bsv_rs::transaction::beef_stream::ChainTip>,
            bsv_rs::transaction::ChainTrackerError,
        > {
            match self.0 {
                0 => Ok(None),
                1 => Err(bsv_rs::transaction::ChainTrackerError::NetworkError(
                    "tip unavailable".into(),
                )),
                3..=5 => Err(typed_header_fault(self.0)),
                _ => {
                    CountingTracker::new(MockChainTracker::new(PROVEN_HEIGHT + 6))
                        .mining_tip()
                        .await
                }
            }
        }

        async fn is_valid_root_for_height(
            &self,
            _: &str,
            _: u32,
        ) -> std::result::Result<bool, bsv_rs::transaction::ChainTrackerError> {
            if self.0 >= 6 {
                return Err(typed_header_fault(self.0));
            }
            Err(bsv_rs::transaction::ChainTrackerError::NetworkError(
                "root unavailable".into(),
            ))
        }
    }

    fn typed_header_fault(mode: u8) -> bsv_rs::transaction::ChainTrackerError {
        use bsv_rs::TransportFault;
        let (fault, status) = match mode % 3 {
            0 => (TransportFault::NeverSent, None),
            1 => (TransportFault::MayHaveBeenReceived, Some(503)),
            _ => (
                TransportFault::RateLimited {
                    retry_after_ms: Some(7_000),
                },
                Some(429),
            ),
        };
        bsv_rs::transaction::ChainTrackerError::TransportFault {
            fault,
            status,
            detail: "header fixture unavailable".into(),
        }
    }

    #[tokio::test]
    async fn a_header_fault_or_missing_tip_holds_even_a_failing_spend_without_writes() {
        for fault in 0..9 {
            let storage = create_test_storage().await;
            let user_id = create_test_user(&storage).await;
            let (bytes, txid, _) = payment_spending_abcd("02abce");
            storage
                .set_chain_tracker(Arc::new(UnavailableHeaders(fault)))
                .await;
            let services = Arc::new(crate::services::mock::MockWalletServices::new());
            storage.set_services(services.clone());
            let tables = [
                "output_baskets",
                "outputs",
                "proven_txs",
                "proof_root_checks",
                "broadcast_seen",
            ];
            let mut before = Vec::new();
            for table in tables {
                before.push(
                    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                        "SELECT COUNT(*) FROM {table}"
                    )))
                    .fetch_one(storage.pool())
                    .await
                    .unwrap(),
                );
            }
            let result = internalize_action_internal(
                &storage,
                user_id,
                wallet_payment_args(bytes, "unavailable headers"),
            )
            .await;
            // #464: a missing tip or a tip fault (modes 0, 1, 3 to 5) no
            // longer holds by itself; the call holds at the root read, which
            // faults in every mode, typed in modes 6 to 8.
            if fault < 6 {
                assert!(
                    matches!(result, Err(Error::ServiceError(ref text)) if text.ends_with("root unavailable")),
                    "{result:?}"
                );
            } else {
                let bsv_rs::transaction::ChainTrackerError::TransportFault {
                    fault: expected_fault,
                    status: expected_status,
                    detail: expected_detail,
                } = typed_header_fault(fault)
                else {
                    unreachable!("the fixture supplies a typed transport fault")
                };
                let sdk = bsv_rs::Error::from(result.unwrap_err());
                assert!(
                    matches!(&sdk, bsv_rs::Error::TransportFault { fault, status, detail }
                    if *fault == expected_fault && *status == expected_status && detail == &expected_detail),
                    "{sdk:?}"
                );
                assert_eq!(sdk.transport_fault(), Some(expected_fault));
            }
            assert_eq!(tx_status(&storage, user_id, &txid).await, None);
            assert_eq!(req_status(&storage, &txid).await, None);
            for (table, expected) in tables.into_iter().zip(before) {
                let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT COUNT(*) FROM {table}"
                )))
                .fetch_one(storage.pool())
                .await
                .unwrap();
                assert_eq!(count, expected, "{table} unchanged on header fault {fault}");
            }
            assert_eq!(services.total_calls(), 0, "no broadcaster or tracker word");
        }
    }

    /// A real HTTP adapter costs one network metadata read for its lifetime,
    /// one tip, one range and one root per call, for acceptance and refusal.
    #[tokio::test]
    async fn the_door_reads_the_tip_range_and_root_once_and_never_an_explorer() {
        use crate::services::{BlockHeader, ChaintracksServiceClient};
        use serde_json::json;

        let mut server = crate::services::mock_server().await;
        let mut range_bytes = Vec::new();
        let mut tip = BlockHeader::default();
        for i in 0..11 {
            let mut header = BlockHeader {
                version: 1,
                height: 900_000 + i,
                previous_hash: tip.hash,
                merkle_root: "11".repeat(32),
                time: 1_700_000_000 + i,
                bits: 0x1d00ffff,
                nonce: i,
                hash: String::new(),
            };
            let raw = header.to_binary();
            header.hash = display_hex(&bsv_rs::primitives::sha256d(&raw));
            range_bytes.extend(raw);
            tip = header;
        }
        let (valid, _, tracker) = payment_spending_abcd("02abcd");
        let (invalid, _, _) = payment_spending_abcd("02abce");
        let root = &tracker.roots[&PROVEN_HEIGHT];
        let frames = [
            ("/getChain".to_string(), json!("main"), 1),
            (
                "/findChainTipHeaderHex".to_string(),
                json!({
                    "version": tip.version, "height": tip.height, "previousHash": tip.previous_hash,
                    "merkleRoot": tip.merkle_root, "time": tip.time, "bits": tip.bits,
                    "nonce": tip.nonce, "hash": tip.hash
                }),
                2,
            ),
            (
                "/getHeaders?height=900000&count=11".to_string(),
                json!(hex::encode(range_bytes)),
                2,
            ),
            (
                format!("/findHeaderHexForHeight?height={PROVEN_HEIGHT}"),
                json!({
                    "version": 1, "height": PROVEN_HEIGHT, "previousHash": "00".repeat(32),
                    "merkleRoot": root, "time": 1_700_000_000, "bits": 0x1d00ffff,
                    "nonce": 0, "hash": "11".repeat(32)
                }),
                2,
            ),
        ];
        let mut requests = Vec::new();
        for (route, value, count) in frames {
            requests.push(
                server
                    .mock("GET", route.as_str())
                    .with_status(200)
                    .with_header("content-type", "application/json")
                    .with_body(json!({"status":"success", "value":value}).to_string())
                    .expect(count)
                    .create_async()
                    .await,
            );
        }
        let no_height = server
            .mock("GET", "/getPresentHeight")
            .expect(0)
            .create_async()
            .await;
        let headers = Arc::new(ChaintracksServiceClient::from_url(&server.url()));
        for (bytes, accepted) in [(valid, true), (invalid, false)] {
            let storage = create_test_storage().await;
            let user_id = create_test_user(&storage).await;
            storage.set_chain_tracker(headers.clone()).await;
            let result = internalize_action_internal(
                &storage,
                user_id,
                wallet_payment_args(bytes, "counted header reads"),
            )
            .await;
            if accepted {
                let result = result.unwrap();
                assert!(result.base.accepted);
                assert_eq!(
                    tx_status(&storage, user_id, &result.txid).await.as_deref(),
                    // No services, no post, no take: held (DECISIONS 29.1).
                    Some("sending")
                );
            } else {
                assert!(
                    matches!(result, Err(Error::SpendRefused { .. })),
                    "{result:?}"
                );
                assert_eq!(count_selectable_coins(&storage, user_id).await, 0);
            }
        }
        for request in requests {
            request.assert_async().await;
        }
        no_height.assert_async().await;
    }
}

#[cfg(test)]
#[path = "internalize_bounds_tests.rs"]
mod bounds_tests;

#[cfg(test)]
#[path = "internalize_nosend_tests.rs"]
mod nosend_tests;

#[cfg(test)]
#[path = "internalize_remittance_tests.rs"]
mod remittance_tests;

#[cfg(test)]
#[path = "internalize_description_tests.rs"]
mod description_tests;

#[cfg(test)]
#[path = "internalize_payment_tests.rs"]
mod payment_tests;

#[cfg(test)]
#[path = "internalize_label_tests.rs"]
mod stored_label_tests;

#[cfg(test)]
#[path = "internalize_no_header_tests.rs"]
mod no_header_tests;

#[cfg(any(test, feature = "a8-beef-bytes"))]
#[path = "a8_differential.rs"]
pub(super) mod a8_differential;

#[cfg(test)]
#[path = "a8_beef_bytes_tests.rs"]
pub(super) mod a8_beef_bytes_tests;

#[cfg(test)]
#[path = "internalize_sixty_four_tests.rs"]
mod sixty_four_tests;
