//! Sync chunk operations for multi-storage synchronization.
//!
//! This module implements `get_sync_chunk` and `process_sync_chunk` methods
//! that enable synchronization of wallet data between storage providers.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::sqlite::SqliteRow;
use sqlx::{Row, SqliteConnection};
use std::collections::{BTreeSet, HashMap, HashSet};

use crate::error::{Error, Result};
use crate::storage::entities::*;
use crate::storage::traits::*;

use super::amounts::{self, IS_INDEX, IS_PROOF};
use super::brought_bytes::{lacks, Brought};
use super::kept_script::{KeptScript, KeptScripts};
use super::left_out;
use super::recovery_records::record_posted_of_proof_on;
use super::storage_sqlx::output_from_row;
use super::stored_rows::{self, get, read_row, read_rows, whole};
use super::unread_bytes::{bytes_of_on, bytes_of_row_on};
use super::StorageSqlx;

#[cfg(test)]
#[path = "sync_output_tests.rs"]
mod output_tests;

#[cfg(test)]
#[path = "sync_bounds_tests.rs"]
mod bounds_tests;
#[cfg(test)]
#[path = "sync_refused_proof_tests.rs"]
mod sync_refused_proof_tests;

// =============================================================================
// Entity Names (for offsets)
// =============================================================================

/// Entity name constants for sync offsets
pub mod entity_names {
    pub const OUTPUT_BASKET: &str = "outputBasket";
    pub const PROVEN_TX: &str = "provenTx";
    pub const PROVEN_TX_REQ: &str = "provenTxReq";
    pub const TX_LABEL: &str = "txLabel";
    pub const OUTPUT_TAG: &str = "outputTag";
    pub const TRANSACTION: &str = "transaction";
    pub const OUTPUT: &str = "output";
    pub const TX_LABEL_MAP: &str = "txLabelMap";
    pub const OUTPUT_TAG_MAP: &str = "outputTagMap";
    pub const CERTIFICATE: &str = "certificate";
    pub const CERTIFICATE_FIELD: &str = "certificateField";
    pub const COMMISSION: &str = "commission";
}

// =============================================================================
// Sync State Tracking
// =============================================================================

/// Tracks state during chunk building
struct ChunkingState {
    items_count: u32,
    rough_size: u32,
    max_items: u32,
    max_rough_size: u32,
}

impl ChunkingState {
    fn new(max_items: u32, max_rough_size: u32) -> Self {
        Self {
            items_count: 0,
            rough_size: 0,
            max_items,
            max_rough_size,
        }
    }

    fn can_add(&self) -> bool {
        self.items_count < self.max_items && self.rough_size < self.max_rough_size
    }

    // Saturating (#711): a sum at `u32::MAX` keeps `can_add` false, since
    // neither bound passes `u32::MAX`, where a plain add panicked in a debug
    // build and wrapped small in release.
    fn add_items(&mut self, count: u32, size: u32) {
        self.items_count = self.items_count.saturating_add(count);
        self.rough_size = self.rough_size.saturating_add(size);
    }

    fn remaining_items(&self) -> u32 {
        self.max_items.saturating_sub(self.items_count)
    }
}

/// Lookup for offsets by entity name
type OffsetsLookup = HashMap<String, u32>;

fn make_offsets_lookup(offsets: &[SyncOffset]) -> OffsetsLookup {
    offsets.iter().map(|o| (o.name.clone(), o.offset)).collect()
}

// =============================================================================
// Sync Map for ID Translation
// =============================================================================

/// Tracks entity sync state including ID mappings
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncMapEntity {
    pub count: u64,
    pub max_updated_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub id_map: HashMap<i64, i64>,
}

/// Complete sync map for all entities
#[allow(dead_code)]
pub type SyncMap = HashMap<String, SyncMapEntity>;

// =============================================================================
// get_sync_chunk Implementation
// =============================================================================

/// Get a chunk of data for synchronization.
///
/// This function queries each entity type with:
/// - `updated_at > since` filter
/// - `LIMIT max_items` constraint
/// - Tracks rough size to stay under `max_rough_size`
/// - Uses offsets to resume from previous chunk
///
/// A row is sent with the bytes that hash to its txid, from whichever row of it
/// holds them, and with none where no row does (`unread_bytes`).
///
/// The rows are sent in the reference's order (`getSyncChunk.ts`), whatever
/// order the offsets are listed in: proofs ahead of the transactions that
/// name them, requests last, so that in a sync of several chunks a row is
/// sent after the rows it names.
pub async fn get_sync_chunk_internal(
    storage: &StorageSqlx,
    args: RequestSyncChunkArgs,
) -> Result<SyncChunk> {
    // Find the user
    let user = storage
        .find_user(&args.identity_key)
        .await?
        .ok_or_else(|| Error::UserNotFound(args.identity_key.clone()))?;

    let user_id = user.user_id;

    // Initialize result
    let mut chunk = SyncChunk {
        from_storage_identity_key: args.from_storage_identity_key.clone(),
        to_storage_identity_key: args.to_storage_identity_key.clone(),
        user_identity_key: args.identity_key.clone(),
        ..Default::default()
    };

    // Include user if updated since last sync
    if args.since.is_none() || user.updated_at > args.since.unwrap() {
        chunk.user = Some(user.clone());
    }

    // Build offsets lookup
    let offsets = make_offsets_lookup(&args.offsets);

    // Early return if no offsets provided
    if offsets.is_empty() {
        return Ok(chunk);
    }

    // A copy's first ask is the one with nothing sent yet.
    if offsets.values().all(|sent| *sent == 0) {
        left_out::warn(storage, user_id, args.since).await?;
    }

    // Initialize chunking state
    let mut state = ChunkingState::new(args.max_items, args.max_rough_size);

    // Process entities in dependency order
    // Each chunker processes one entity type

    // 1. Proven Txs (no dependencies)
    if state.can_add() {
        if let Some(&offset) = offsets.get(entity_names::PROVEN_TX) {
            let proven_txs = fetch_proven_txs_for_sync(
                storage,
                user_id,
                args.since,
                offset,
                state.remaining_items(),
            )
            .await?;
            if !proven_txs.is_empty() {
                let size = estimate_size(&proven_txs);
                state.add_items(len_u32(proven_txs.len()), size);
                chunk.proven_txs = Some(proven_txs);
            }
        }
    }

    // 2. Output Baskets (no dependencies)
    if state.can_add() {
        if let Some(&offset) = offsets.get(entity_names::OUTPUT_BASKET) {
            let baskets = fetch_baskets_for_sync(
                storage,
                user_id,
                args.since,
                offset,
                state.remaining_items(),
            )
            .await?;
            if !baskets.is_empty() {
                let size = estimate_size(&baskets);
                state.add_items(len_u32(baskets.len()), size);
                chunk.output_baskets = Some(baskets);
            }
        }
    }

    // 3. Output Tags (depends on user)
    if state.can_add() {
        if let Some(&offset) = offsets.get(entity_names::OUTPUT_TAG) {
            let tags = fetch_output_tags_for_sync(
                storage,
                user_id,
                args.since,
                offset,
                state.remaining_items(),
            )
            .await?;
            if !tags.is_empty() {
                let size = estimate_size(&tags);
                state.add_items(len_u32(tags.len()), size);
                chunk.output_tags = Some(tags);
            }
        }
    }

    // 4. Tx Labels (depends on user)
    if state.can_add() {
        if let Some(&offset) = offsets.get(entity_names::TX_LABEL) {
            let labels = fetch_tx_labels_for_sync(
                storage,
                user_id,
                args.since,
                offset,
                state.remaining_items(),
            )
            .await?;
            if !labels.is_empty() {
                let size = estimate_size(&labels);
                state.add_items(len_u32(labels.len()), size);
                chunk.tx_labels = Some(labels);
            }
        }
    }

    // 5. Transactions (depends on user)
    if state.can_add() {
        if let Some(&offset) = offsets.get(entity_names::TRANSACTION) {
            let txs = fetch_transactions_for_sync(
                storage,
                user_id,
                args.since,
                offset,
                state.remaining_items(),
            )
            .await?;
            if !txs.is_empty() {
                let size = estimate_size(&txs);
                state.add_items(len_u32(txs.len()), size);
                chunk.transactions = Some(txs);
            }
        }
    }

    // 6. Outputs (depends on transactions)
    if state.can_add() {
        if let Some(&offset) = offsets.get(entity_names::OUTPUT) {
            let outputs = fetch_outputs_for_sync(
                storage,
                user_id,
                args.since,
                offset,
                state.remaining_items(),
            )
            .await?;
            if !outputs.is_empty() {
                let size = estimate_size(&outputs);
                state.add_items(len_u32(outputs.len()), size);
                chunk.outputs = Some(outputs);
            }
        }
    }

    // 7. Tx Label Maps (depends on transactions and labels)
    if state.can_add() {
        if let Some(&offset) = offsets.get(entity_names::TX_LABEL_MAP) {
            let maps = fetch_tx_label_maps_for_sync(
                storage,
                user_id,
                args.since,
                offset,
                state.remaining_items(),
            )
            .await?;
            if !maps.is_empty() {
                let size = estimate_size(&maps);
                state.add_items(len_u32(maps.len()), size);
                chunk.tx_label_maps = Some(maps);
            }
        }
    }

    // 8. Output Tag Maps (depends on outputs and tags)
    if state.can_add() {
        if let Some(&offset) = offsets.get(entity_names::OUTPUT_TAG_MAP) {
            let maps = fetch_output_tag_maps_for_sync(
                storage,
                user_id,
                args.since,
                offset,
                state.remaining_items(),
            )
            .await?;
            if !maps.is_empty() {
                let size = estimate_size(&maps);
                state.add_items(len_u32(maps.len()), size);
                chunk.output_tag_maps = Some(maps);
            }
        }
    }

    // 9. Certificates (depends on user)
    if state.can_add() {
        if let Some(&offset) = offsets.get(entity_names::CERTIFICATE) {
            let certs = fetch_certificates_for_sync(
                storage,
                user_id,
                args.since,
                offset,
                state.remaining_items(),
            )
            .await?;
            if !certs.is_empty() {
                let size = estimate_size(&certs);
                state.add_items(len_u32(certs.len()), size);
                chunk.certificates = Some(certs);
            }
        }
    }

    // 10. Certificate Fields (depends on certificates)
    if state.can_add() {
        if let Some(&offset) = offsets.get(entity_names::CERTIFICATE_FIELD) {
            let fields = fetch_certificate_fields_for_sync(
                storage,
                user_id,
                args.since,
                offset,
                state.remaining_items(),
            )
            .await?;
            if !fields.is_empty() {
                let size = estimate_size(&fields);
                state.add_items(len_u32(fields.len()), size);
                chunk.certificate_fields = Some(fields);
            }
        }
    }

    // 11. Commissions (depends on transactions)
    if state.can_add() {
        if let Some(&offset) = offsets.get(entity_names::COMMISSION) {
            let commissions = fetch_commissions_for_sync(
                storage,
                user_id,
                args.since,
                offset,
                state.remaining_items(),
            )
            .await?;
            if !commissions.is_empty() {
                let size = estimate_size(&commissions);
                state.add_items(len_u32(commissions.len()), size);
                chunk.commissions = Some(commissions);
            }
        }
    }

    // 12. Proven Tx Reqs (a request names its transactions by id: `notify`)
    if state.can_add() {
        if let Some(&offset) = offsets.get(entity_names::PROVEN_TX_REQ) {
            let reqs = fetch_proven_tx_reqs_for_sync(
                storage,
                user_id,
                args.since,
                offset,
                state.remaining_items(),
            )
            .await?;
            if !reqs.is_empty() {
                let size = estimate_size(&reqs);
                state.add_items(len_u32(reqs.len()), size);
                chunk.proven_tx_reqs = Some(reqs);
            }
        }
    }

    Ok(chunk)
}

// =============================================================================
// process_sync_chunk Implementation
// =============================================================================

/// Process a received sync chunk: the checks ([`check_chunk`]), then every row
/// in one write ([`apply_chunk`]) with the sync state, so a chunk is stored
/// whole or not at all and no other write lands between two of its rows.
///
/// Whatever asks a service or a tracker belongs to the checks, ahead of the
/// writer. The ids the chunk's rows were mapped to are stored in the same
/// write for the next chunk (`sync_map`, the module); the caller's map moves
/// only with the commit.
pub async fn process_sync_chunk_internal(
    storage: &StorageSqlx,
    args: RequestSyncChunkArgs,
    chunk: SyncChunk,
    sync_map: &mut crate::storage::SyncMap,
) -> Result<ProcessSyncChunkResult> {
    let checked = check_chunk(&args, chunk)?;
    // A chunk never creates its user, as in the reference: who syncs to a
    // store calls `find_or_insert_user` there first.
    let user = storage
        .find_user(&args.identity_key)
        .await?
        .ok_or_else(|| Error::UserNotFound(args.identity_key.clone()))?;

    let mut write = storage.of_user(user.user_id).write_tx().await?;
    let (state, _) = super::storage_sqlx::find_or_insert_sync_state_on(
        &mut write,
        user.user_id,
        &args.from_storage_identity_key,
        "sync",
    )
    .await?;
    let mut ids = super::sync_map::ids_before(&state.sync_map, &args, sync_map)?;
    let (result, after) =
        apply_chunk(storage, &mut write, user.user_id, &checked, &mut ids).await?;
    super::arrivals::read_unread_on(&mut write).await?;
    let stored = super::sync_map::stored_after(ids.clone(), &args, &checked.chunk, result.done)?;
    sqlx::query("UPDATE sync_states SET sync_map = ?, updated_at = ? WHERE sync_state_id = ?")
        .bind(stored)
        .bind(Utc::now())
        .bind(state.sync_state_id)
        .execute(&mut *write)
        .await?;
    super::storage_sqlx::commit(write).await?;
    *sync_map = ids;
    // The chunk is stored whatever becomes of these.
    storage.settle_ended(None, &after.ended).await;
    for txid in &after.to_check {
        if let Err(e) = check_brought_proof(storage, txid).await {
            tracing::warn!(txid = %txid, error = %e, "sync: a proof brought was not checked; the next read of it checks it");
        }
    }
    Ok(result)
}

/// Asks the tracker of the proof a chunk brought for `txid`, which is built
/// on a transaction not `completed` here: checked, it shows that one in the
/// chain (`contested_change`). Every other proof waits for the first read
/// that needs it.
async fn check_brought_proof(storage: &StorageSqlx, txid: &str) -> Result<()> {
    let tracker = storage.get_chain_tracker().await;
    let mut conn = storage.pool().acquire().await?;
    let path: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT merkle_path FROM proven_txs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    let path = path.and_then(|p| bsv_rs::transaction::MerklePath::from_binary(&p).ok());
    if let Some(path) = path {
        super::proof_root_checks::check_unchecked_stored_proof_on(
            &mut conn,
            Some(storage.writer()),
            tracker.as_deref(),
            txid,
            &path,
            None,
        )
        .await?;
    }
    Ok(())
}

/// A chunk that passed its checks.
struct CheckedChunk {
    chunk: SyncChunk,
    /// For each row of `chunk.proven_txs`, whether it proves its own bytes;
    /// one that does not is not stored and not counted.
    proves: Vec<bool>,
}

/// What can be judged of a chunk without the store.
fn check_chunk(args: &RequestSyncChunkArgs, chunk: SyncChunk) -> Result<CheckedChunk> {
    // A chunk is bound to its request: its source, its destination, its user.
    if chunk.from_storage_identity_key != args.from_storage_identity_key
        || chunk.to_storage_identity_key != args.to_storage_identity_key
        || chunk.user_identity_key != args.identity_key
    {
        return Err(Error::SyncError(
            "The chunk parameter must be bound to this sync source, destination and wallet identity"
                .to_string(),
        ));
    }
    // Its user row is merged into that user's, so it is no other's.
    if (chunk.user.as_ref()).is_some_and(|user| user.identity_key != args.identity_key) {
        return Err(Error::SyncError(
            "sync chunk user row names an identity other than the chunk's".to_string(),
        ));
    }
    check_amounts(&chunk)?;
    let proves = chunk
        .proven_txs
        .iter()
        .flatten()
        .map(|ptx| {
            let proves = row_proves_its_bytes(ptx);
            if !proves {
                tracing::warn!(
                    txid = %ptx.txid,
                    height = ptx.height,
                    raw_tx_len = ptx.raw_tx.len(),
                    marker = "sync_proof_row_proves_nothing",
                    "sync: a proof row whose path does not prove its own bytes is not stored"
                );
            }
            proves
        })
        .collect();
    Ok(CheckedChunk { chunk, proves })
}

/// The figures of a chunk's rows that a later call adds to or pays with: the
/// amount of an output, of a commission and of a basket's least coin is an
/// amount ([`amounts::held`]), an action's net amount is one either way, a
/// count, an output's index or a transaction's place in its block is not below
/// 0, and a block's height or a lock time is one a transaction can hold. The
/// first row that differs is named and the chunk refused.
fn check_amounts(chunk: &SyncChunk) -> Result<()> {
    let judge = |holds: bool, entity: &str, id: i64, held: String| {
        if holds {
            return Ok(());
        }
        Err(Error::SyncError(format!(
            "sync chunk {entity} {id} holds {held}"
        )))
    };
    for basket in chunk.output_baskets.iter().flatten() {
        let (id, desired) = (basket.basket_id, basket.number_of_desired_utxos);
        judge(
            desired >= 0,
            entity_names::OUTPUT_BASKET,
            id,
            format!("{desired} as numberOfDesiredUtxos, which is below nothing"),
        )?;
        let least = basket.minimum_desired_utxo_value;
        judge(
            amounts::held(least).is_some(),
            entity_names::OUTPUT_BASKET,
            id,
            format!("{least} as minimumDesiredUtxoValue, which is not an amount"),
        )?;
    }
    for proof in chunk.proven_txs.iter().flatten() {
        let (id, height, index) = (proof.proven_tx_id, proof.height, proof.index);
        judge(
            u32::try_from(height).is_ok(),
            entity_names::PROVEN_TX,
            id,
            format!("{height} as height, which is no block's"),
        )?;
        judge(
            index >= 0,
            entity_names::PROVEN_TX,
            id,
            format!("{index} as index, which is below nothing"),
        )?;
    }
    for tx in chunk.transactions.iter().flatten() {
        judge(
            u32::try_from(tx.lock_time).is_ok(),
            entity_names::TRANSACTION,
            tx.transaction_id,
            format!("{} as lockTime, which is no lock time", tx.lock_time),
        )?;
        judge(
            amounts::net_held(tx.satoshis).is_some(),
            entity_names::TRANSACTION,
            tx.transaction_id,
            format!("{} satoshis, more than an amount can be", tx.satoshis),
        )?;
    }
    for output in chunk.outputs.iter().flatten() {
        judge(
            output.vout >= 0,
            entity_names::OUTPUT,
            output.output_id,
            format!("{} as vout, which is below nothing", output.vout),
        )?;
    }
    let outputs = chunk.outputs.iter().flatten();
    let outputs = outputs.map(|row| (entity_names::OUTPUT, row.output_id, row.satoshis));
    let commissions = chunk.commissions.iter().flatten();
    let commissions =
        commissions.map(|row| (entity_names::COMMISSION, row.commission_id, row.satoshis));
    for (entity, id, satoshis) in outputs.chain(commissions) {
        judge(
            amounts::held(satoshis).is_some(),
            entity,
            id,
            format!("{satoshis} satoshis, which is not an amount"),
        )?;
    }
    for req in chunk.proven_tx_reqs.iter().flatten() {
        judge(
            req.attempts >= 0,
            entity_names::PROVEN_TX_REQ,
            req.proven_tx_req_id,
            format!("{} as attempts, which is below nothing", req.attempts),
        )?;
    }
    Ok(())
}

/// One more row of the chunk stored, a new one or not.
fn count(result: &mut ProcessSyncChunkResult, is_new: bool) {
    let rows = if is_new {
        &mut result.inserts
    } else {
        &mut result.updates
    };
    *rows = rows.saturating_add(1);
}

/// Records that the source's row `from` of `entity` is this store's row `to`.
/// One id for two rows is refused, as the reference's `updateSyncMap` does.
fn remap(map: &mut HashMap<i64, i64>, entity: &str, from: i64, to: i64) -> Result<()> {
    match map.insert(from, to) {
        Some(held) if held != to => Err(Error::SyncError(format!(
            "sync chunk {entity} id {from} maps to local id {held} and {to}"
        ))),
        _ => Ok(()),
    }
}

/// Writes a checked chunk on `conn`, the caller's open write. For each row:
/// inserted when this store holds none of its key, else updated when the
/// chunk's `updated_at` is newer than the stored one.
async fn apply_chunk(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    user_id: i64,
    checked: &CheckedChunk,
    sync_map: &mut crate::storage::SyncMap,
) -> Result<(ProcessSyncChunkResult, Moved)> {
    let chunk = &checked.chunk;
    let mut result = ProcessSyncChunkResult {
        done: false,
        max_updated_at: None,
        updates: 0,
        inserts: 0,
        error: None,
    };

    // The ids mapped so far, earlier chunks' included (disjoint field
    // borrows), so a child row resolves a parent an earlier chunk brought.
    let basket_id_map = &mut sync_map.basket;
    let label_id_map = &mut sync_map.label;
    let tag_id_map = &mut sync_map.tag;
    let transaction_id_map = &mut sync_map.transaction;
    let output_id_map = &mut sync_map.output;
    let certificate_id_map = &mut sync_map.certificate;
    // Rows link to a proof by txid, not by these ids: they only refuse a
    // chunk that gives two proofs one id.
    let mut proof_id_map = HashMap::new();

    // Check if chunk is empty (sync complete)
    let chunk_is_empty = super::sync_map::row_counts(chunk)
        .iter()
        .all(|(_, rows)| *rows == 0);

    // Process user if included
    if let Some(ref chunk_user) = chunk.user {
        let merge_result = merge_user(&mut *conn, user_id, chunk_user).await?;
        if merge_result.updated {
            count(&mut result, false);
        }
        update_max_updated_at(&mut result.max_updated_at, chunk_user.updated_at);
    }

    if chunk_is_empty {
        result.done = true;
        return Ok((result, Moved::default()));
    }

    // Process output baskets
    if let Some(baskets) = &chunk.output_baskets {
        for basket in baskets {
            let upsert_result = upsert_basket(&mut *conn, user_id, basket).await?;
            remap(
                basket_id_map,
                entity_names::OUTPUT_BASKET,
                basket.basket_id,
                upsert_result.local_id,
            )?;
            count(&mut result, upsert_result.is_new);
            update_max_updated_at(&mut result.max_updated_at, basket.updated_at);
        }
    }

    // Process proven txs ahead of the rows that name them.
    if let Some(proven_txs) = &chunk.proven_txs {
        for (ptx, proves) in proven_txs.iter().zip(&checked.proves) {
            if *proves {
                let upsert_result = upsert_proven_tx(&mut *conn, ptx).await?;
                remap(
                    &mut proof_id_map,
                    entity_names::PROVEN_TX,
                    ptx.proven_tx_id,
                    upsert_result.local_id,
                )?;
                count(&mut result, upsert_result.is_new);
            }
            update_max_updated_at(&mut result.max_updated_at, ptx.updated_at);
        }
    }

    // Process tx labels
    if let Some(labels) = &chunk.tx_labels {
        for label in labels {
            let upsert_result = upsert_tx_label(&mut *conn, user_id, label).await?;
            remap(
                label_id_map,
                entity_names::TX_LABEL,
                label.label_id,
                upsert_result.local_id,
            )?;
            count(&mut result, upsert_result.is_new);
            update_max_updated_at(&mut result.max_updated_at, label.updated_at);
        }
    }

    // Process output tags
    if let Some(tags) = &chunk.output_tags {
        for tag in tags {
            let upsert_result = upsert_output_tag(&mut *conn, user_id, tag).await?;
            remap(
                tag_id_map,
                entity_names::OUTPUT_TAG,
                tag.tag_id,
                upsert_result.local_id,
            )?;
            count(&mut result, upsert_result.is_new);
            update_max_updated_at(&mut result.max_updated_at, tag.updated_at);
        }
    }

    // The transactions whose coins this chunk may have moved, for the last
    // step ahead of the requests.
    let mut moved = BTreeSet::new();
    // Those of them that were here before it.
    let mut here = BTreeSet::new();
    let mut coins = Vec::new();
    let mut after = Moved::default();

    // Process transactions
    if let Some(transactions) = &chunk.transactions {
        for tx in transactions {
            let mut tx = tx.clone();
            let (txid, raw) = (tx.txid.clone(), tx.raw_tx.take());
            let brought = Brought::by("transactions", txid.as_deref(), raw.as_deref());
            let named = tx.proof_txid.is_some();
            match held_proof_link(&mut *conn, named, txid.as_deref(), brought.own()).await? {
                ProofLink::Held(id) => tx.proof_txid = id.map(|id| id.to_string()),
                ProofLink::NotHeld => {
                    tx.proof_txid = None;
                    if tx.status == TransactionStatus::Completed {
                        tx.status = TransactionStatus::Unproven;
                    }
                }
            }
            let tx = &tx;
            let upsert_result = upsert_transaction(&mut *conn, user_id, tx, &brought).await?;
            moved.insert(upsert_result.local_id);
            if !upsert_result.is_new {
                here.insert(upsert_result.local_id);
            }
            remap(
                transaction_id_map,
                entity_names::TRANSACTION,
                tx.transaction_id,
                upsert_result.local_id,
            )?;
            count(&mut result, upsert_result.is_new);
            update_max_updated_at(&mut result.max_updated_at, tx.updated_at);
        }
    }

    // Process outputs (need transaction ID translation).
    //
    // Resolve the parent transaction's LOCAL FK in three steps before
    // calling `upsert_output`:
    //
    //   1. Try this session's threaded `transaction_id_map` (populated
    //      by `upsert_transaction` for transactions delivered earlier
    //      in this run).
    //   2. Fall back to a local-DB lookup by `(user_id, txid)`.
    //      `output.txid` is the parent transaction's on-chain txid;
    //      previously-synced parent transactions may live in local DB
    //      without appearing in this session's map (the chunk's
    //      `transactions` section only carries since-deltas).
    //   3. If still unresolvable, the output is orphan — skip,
    //      consistent with the skip-on-missing-parent pattern used by
    //      `tx_label_maps`, `output_tag_maps`, `commissions`, and
    //      `certificate_fields` below.
    //
    // The prior `local_tx_id.unwrap_or(output.transaction_id)` fallback
    // inside `upsert_output` silently substituted the REMOTE numerical
    // FK in place of a missing local one, which then collided on
    // `UNIQUE(transaction_id, vout, user_id)` and surfaced as
    // `rc=19 UNIQUE constraint failed: outputs.transaction_id,
    // outputs.vout, outputs.user_id` on apply. Making `tx_id` mandatory
    // at the call site makes that substitution structurally impossible.
    if let Some(outputs) = &chunk.outputs {
        for output in outputs {
            // An output is never stored without the basket it names.
            let local_basket_id = match output.basket_id {
                None => None,
                Some(bid) => Some(basket_id_map.get(&bid).copied().ok_or_else(|| {
                    Error::SyncError(format!(
                        "sync chunk output {} names basket {bid}, which the chunk does not map",
                        output.output_id
                    ))
                })?),
            };
            let local_tx_id = match transaction_id_map.get(&output.transaction_id).copied() {
                Some(tid) => Some(tid),
                None => find_transaction_id_for_sync(&mut *conn, user_id, &output.txid).await?,
            };
            let Some(tx_id) = local_tx_id else { continue };
            // Like EntityOutput.mergeNew/mergeExisting, a spend references the
            // receiving store's transaction ID, including earlier chunks.
            let local_spent_by = output
                .spent_by
                .and_then(|id| transaction_id_map.get(&id).copied());
            let upsert_result = upsert_output(
                &mut *conn,
                user_id,
                output,
                tx_id,
                local_basket_id,
                local_spent_by,
            )
            .await?;
            coins.push(upsert_result.local_id);
            remap(
                output_id_map,
                entity_names::OUTPUT,
                output.output_id,
                upsert_result.local_id,
            )?;
            count(&mut result, upsert_result.is_new);
            update_max_updated_at(&mut result.max_updated_at, output.updated_at);
        }
    }

    // Their outputs may be here since before the action was signed, and the
    // chunk need not bring them. A new one's are all stored by the loop above.
    if !here.is_empty() {
        super::whole_index::name_outputs_on(&mut *conn, &here).await?;
    }

    // Process tx label maps (need transaction and label ID translation)
    if let Some(maps) = &chunk.tx_label_maps {
        for map in maps {
            let local_tx_id = transaction_id_map.get(&map.transaction_id).copied();
            let local_label_id = label_id_map.get(&map.label_id).copied();
            if let (Some(tx_id), Some(label_id)) = (local_tx_id, local_label_id) {
                let upsert_result = upsert_tx_label_map(&mut *conn, map, tx_id, label_id).await?;
                count(&mut result, upsert_result.is_new);
                update_max_updated_at(&mut result.max_updated_at, map.updated_at);
            }
        }
    }

    // Process output tag maps (need output and tag ID translation)
    if let Some(maps) = &chunk.output_tag_maps {
        for map in maps {
            let local_output_id = output_id_map.get(&map.output_id).copied();
            let local_tag_id = tag_id_map.get(&map.tag_id).copied();
            if let (Some(output_id), Some(tag_id)) = (local_output_id, local_tag_id) {
                let upsert_result =
                    upsert_output_tag_map(&mut *conn, map, output_id, tag_id).await?;
                count(&mut result, upsert_result.is_new);
                update_max_updated_at(&mut result.max_updated_at, map.updated_at);
            }
        }
    }

    // Process certificates
    if let Some(certs) = &chunk.certificates {
        for cert in certs {
            let upsert_result = upsert_certificate(&mut *conn, user_id, cert).await?;
            remap(
                certificate_id_map,
                entity_names::CERTIFICATE,
                cert.certificate_id,
                upsert_result.local_id,
            )?;
            count(&mut result, upsert_result.is_new);
            update_max_updated_at(&mut result.max_updated_at, cert.updated_at);
        }
    }

    // Process certificate fields (need certificate ID translation)
    if let Some(fields) = &chunk.certificate_fields {
        for field in fields {
            let local_cert_id = certificate_id_map.get(&field.certificate_id).copied();
            if let Some(cert_id) = local_cert_id {
                let upsert_result =
                    upsert_certificate_field(&mut *conn, user_id, field, cert_id).await?;
                count(&mut result, upsert_result.is_new);
                update_max_updated_at(&mut result.max_updated_at, field.updated_at);
            }
        }
    }

    // Process commissions (need transaction ID translation)
    if let Some(commissions) = &chunk.commissions {
        for comm in commissions {
            let local_tx_id = transaction_id_map.get(&comm.transaction_id).copied();
            if let Some(tx_id) = local_tx_id {
                let upsert_result = upsert_commission(&mut *conn, user_id, comm, tx_id).await?;
                count(&mut result, upsert_result.is_new);
                update_max_updated_at(&mut result.max_updated_at, comm.updated_at);
            }
        }
    }

    // Process proven tx reqs last: `notify` names transactions by id.
    if let Some(reqs) = &chunk.proven_tx_reqs {
        for req in reqs {
            let mut req = req.clone();
            let raw = req.raw_tx.take();
            let brought = Brought::by("proven_tx_reqs", Some(&req.txid), raw.as_deref());
            let named = req.proven_tx_id.is_some();
            match held_proof_link(&mut *conn, named, Some(&req.txid), brought.own()).await? {
                ProofLink::Held(id) => req.proven_tx_id = id,
                ProofLink::NotHeld => {
                    req.proven_tx_id = None;
                    if req.status == ProvenTxReqStatus::Completed {
                        req.status = ProvenTxReqStatus::Unmined;
                    }
                }
            }
            if let Some(notify) = mapped_notify(&req.notify, transaction_id_map) {
                req.notify = notify;
            }
            let upsert_result = upsert_proven_tx_req(&mut *conn, &req, &brought).await?;
            count(&mut result, upsert_result.is_new);
            update_max_updated_at(&mut result.max_updated_at, req.updated_at);
        }
        let txids: Vec<&str> = reqs.iter().map(|req| req.txid.as_str()).collect();
        super::end_record::name_aborts_on(&mut *conn, user_id, &txids).await?;
        moved.extend(standing_by_requests(&mut *conn, user_id, reqs).await?);
    }

    // After the requests: one may carry bytes no other row does. What cannot be
    // read is noted ahead of what opens a coin.
    super::unread_bytes::note_brought_on(&mut *conn, &moved, chunk).await?;
    if !moved.is_empty() || !coins.is_empty() {
        after = record_moved(storage, &mut *conn, user_id, &moved, &coins).await?;
    }

    Ok((result, after))
}

/// The transactions of `user_id` that stand and whose bytes `reqs` alone
/// bring: the reference sends those of a payment not proven on its request,
/// which may come a chunk after its row and after the coins it spends.
async fn standing_by_requests(
    conn: &mut SqliteConnection,
    user_id: i64,
    reqs: &[TableProvenTxReq],
) -> Result<Vec<i64>> {
    let txids: Vec<&str> = reqs.iter().map(|req| req.txid.as_str()).collect();
    Ok(sqlx::query_scalar(
        "SELECT t.transaction_id FROM json_each(?1) brought \
         CROSS JOIN transactions t ON t.txid = brought.value \
         WHERE +t.user_id = ?2 AND t.status <> 'failed' AND COALESCE(length(t.raw_tx), 0) = 0",
    )
    .bind(serde_json::to_string(&txids)?)
    .bind(user_id)
    .fetch_all(&mut *conn)
    .await?)
}

/// What is left to do of a chunk's rows once it is stored.
#[derive(Default)]
struct Moved {
    /// The `completed` ones whose proof, not checked here yet, would show a
    /// parent.
    to_check: Vec<String>,
    /// What ended with the ones it brought `failed`.
    ended: super::ended_line::Ended,
}

/// What a chunk's rows do to the coins and to the change offered, read once
/// its transactions and its outputs are written (`contested_change`): each
/// of `moved`, the transactions it brought, that ended or stands; each that
/// stands and spends one of `coins`, the outputs it brought, since a
/// transaction comes in a chunk ahead of the coins it spends; and each
/// `completed` one built on one it brought. A coin that reads free and that
/// one of them spends is closed as spent by it.
async fn record_moved(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    user_id: i64,
    moved: &BTreeSet<i64>,
    coins: &[i64],
) -> Result<Moved> {
    super::stored_spenders::close_if_spent_here(conn, coins, None).await?;
    let outpoints: Vec<(String, u32)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT lower(COALESCE(NULLIF(o.txid, ''), t.txid)) AS source, o.vout \
         FROM json_each(?) brought CROSS JOIN outputs o ON o.output_id = brought.value \
         CROSS JOIN transactions t ON t.transaction_id = o.transaction_id \
         WHERE source IS NOT NULL AND {IS_INDEX}",
    )))
    .bind(serde_json::to_string(coins)?)
    .fetch_all(&mut *conn)
    .await?;
    let mut touched = moved.clone();
    let named = super::spends::named_at(conn, user_id, &outpoints).await?;
    touched.extend(named.into_iter().flatten().map(|(id, _)| id));
    let brought: Vec<i64> = moved.iter().copied().collect();
    let mut line = super::spends::built_on(conn, &brought).await?;
    super::end_record::name_by_store_on(conn, user_id, &line, &brought).await?;
    let mined = line.members.iter().filter(|(_, m)| m.status == "completed");
    touched.extend(mined.map(|(id, _)| *id));

    let rows: Vec<(i64, Option<String>, String)> = sqlx::query_as(
        "SELECT transaction_id, txid, status FROM json_each(?2) \
         CROSS JOIN transactions ON transaction_id = value \
         WHERE user_id = ?1 ORDER BY transaction_id",
    )
    .bind(user_id)
    .bind(serde_json::to_string(&touched)?)
    .fetch_all(&mut *conn)
    .await?;
    let now = Utc::now();
    // What the chunk brought `failed` ends what is built on it here, but what
    // a broadcaster may hold: another store's word is no evidence.
    let failed = |status: &str| status == "failed";
    let brought = rows.iter().filter(|(id, ..)| moved.contains(id));
    let roots: Vec<i64> = brought
        .filter(|(.., status)| failed(status))
        .map(|(id, ..)| *id)
        .collect();
    let with = super::ended_line::With::WhatNobodyHoldsBySync;
    // The rows it brought were recorded as they were written.
    let why = super::end_record::Why::of(super::end_record::EndCause::NotKnown);
    let ended = super::ended_line::end_on(storage, conn, &mut line, &roots, with, why, now).await?;
    let with_them: HashSet<i64> = ended.with_it.iter().copied().collect();
    let mut standing = Vec::new();
    for (id, txid, status) in rows {
        if failed(&status) || with_them.contains(&id) {
            continue;
        }
        if let Some(txid) = txid.filter(|t| !t.is_empty()) {
            standing.push((id, txid, status));
        }
    }
    let to_check = super::contested_change::record_brought_on(conn, user_id, standing, now).await?;
    Ok(Moved { to_check, ended })
}

// =============================================================================
// Helper Functions for Fetching Entities
// =============================================================================
//
// Every finder binds its `u32` limit and offset as `i64` (#703, as #226 and
// #697 did for the list finders): bound as `i32`, a value past `i32::MAX`
// wrapped negative, and SQLite reads a negative OFFSET as 0 and a negative
// LIMIT as none.

fn estimate_size<T: Serialize>(items: &[T]) -> u32 {
    serde_json::to_string(items)
        .map(|s| len_u32(s.len()))
        .unwrap_or(0)
}

// A length into the chunk's `u32` sums saturates (#735): past `u32::MAX` an
// `as u32` wrapped small, so a chunk that large read as having room; held at
// the bound it keeps `can_add` false, as `add_items` does for the sums (#711).
fn len_u32(len: usize) -> u32 {
    u32::try_from(len).unwrap_or(u32::MAX)
}

fn update_max_updated_at(max: &mut Option<DateTime<Utc>>, updated_at: DateTime<Utc>) {
    match max {
        Some(current) if updated_at > *current => *max = Some(updated_at),
        None => *max = Some(updated_at),
        _ => {}
    }
}

async fn fetch_baskets_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableOutputBasket>> {
    let mut sql = String::from(
        r#"
        SELECT basket_id, user_id, name, number_of_desired_utxos, minimum_desired_utxo_value,
               created_at, updated_at
        FROM output_baskets
        WHERE user_id = ? AND is_deleted <> 1
        "#,
    );

    if since.is_some() {
        sql.push_str(" AND updated_at > ?");
    }

    sql.push_str(" ORDER BY updated_at ASC LIMIT ? OFFSET ?");

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
    if let Some(s) = since {
        query = query.bind(s);
    }
    query = query.bind(i64::from(limit)).bind(i64::from(offset));

    let rows = query.fetch_all(storage.pool()).await?;

    rows.iter().map(stored_rows::basket).collect()
}

/// A proof row's block hash as it is sent, in lower case: one that is not 64
/// hexadecimal characters names no block and is sent empty.
fn sent_block_hash(held: String) -> String {
    if held.len() == 64 && held.bytes().all(|b| b.is_ascii_hexdigit()) {
        held.to_ascii_lowercase()
    } else {
        String::new()
    }
}

/// The proofs the user's transactions are linked to, and no other's; none
/// whose height or place in its block is none ([`IS_PROOF`]).
async fn fetch_proven_txs_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableProvenTx>> {
    let mut sql = format!(
        r#"
        SELECT p.proven_tx_id, p.txid, p.height, p.idx, p.block_hash, p.merkle_root,
               p.merkle_path, p.raw_tx, p.created_at, p.updated_at
        FROM proven_txs p
        WHERE p.proven_tx_id IN (SELECT proven_tx_id FROM transactions WHERE user_id = ?)
          AND {IS_PROOF}
        "#,
    );

    if since.is_some() {
        sql.push_str(" AND p.updated_at > ?");
    }

    sql.push_str(" ORDER BY p.updated_at ASC LIMIT ? OFFSET ?");

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
    if let Some(s) = since {
        query = query.bind(s);
    }
    query = query.bind(i64::from(limit)).bind(i64::from(offset));

    let mut conn = storage.pool().acquire().await?;
    let rows = query.fetch_all(&mut *conn).await?;

    let mut proofs = read_rows(&rows, entity_names::PROVEN_TX, "proven_tx_id", |row| {
        Ok(TableProvenTx {
            proven_tx_id: row.try_get("proven_tx_id")?,
            txid: row.try_get("txid")?,
            height: row.try_get("height")?,
            index: row.try_get("idx")?,
            block_hash: sent_block_hash(row.try_get("block_hash")?),
            merkle_root: row.try_get("merkle_root")?,
            merkle_path: row.try_get("merkle_path")?,
            raw_tx: row.try_get("raw_tx")?,
            created_at: row.try_get("created_at")?,
            updated_at: row.try_get("updated_at")?,
        })
    })?;
    for proof in &mut proofs {
        let held = std::mem::take(&mut proof.raw_tx);
        let bytes = bytes_of_on(&mut conn, &proof.txid, Some(held)).await?;
        proof.raw_tx = bytes.unwrap_or_default();
    }
    Ok(proofs)
}

/// The requests of the user's transactions, and no other's.
async fn fetch_proven_tx_reqs_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableProvenTxReq>> {
    let mut sql = String::from(
        r#"
        SELECT proven_tx_req_id, IIF(typeof(proven_tx_id) = 'integer', proven_tx_id, NULL)
               AS proven_tx_id, txid, status, attempts, history,
               IIF(typeof(notified) = 'integer', notified, 0) AS notified, notify, batch, raw_tx, input_beef, created_at, updated_at
        FROM proven_tx_reqs
        WHERE txid IN (SELECT txid FROM transactions WHERE user_id = ?)
        "#,
    );

    if since.is_some() {
        sql.push_str(" AND updated_at > ?");
    }

    sql.push_str(" ORDER BY updated_at ASC LIMIT ? OFFSET ?");

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
    if let Some(s) = since {
        query = query.bind(s);
    }
    query = query.bind(i64::from(limit)).bind(i64::from(offset));

    let mut conn = storage.pool().acquire().await?;
    let rows = query.fetch_all(&mut *conn).await?;

    let mut requests = Vec::with_capacity(rows.len());
    for row in &rows {
        let mut request = stored_rows::request(row)?;
        let bytes = bytes_of_on(&mut conn, &request.txid, request.raw_tx.take()).await?;
        // The reference's request always has the field: none is sent empty.
        request.raw_tx = Some(bytes.unwrap_or_default());
        requests.push(request);
    }
    Ok(requests)
}

async fn fetch_tx_labels_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableTxLabel>> {
    let mut sql = String::from(
        r#"
        SELECT tx_label_id, user_id, label, created_at, updated_at
        FROM tx_labels
        WHERE user_id = ? AND is_deleted = 0
        "#,
    );

    if since.is_some() {
        sql.push_str(" AND updated_at > ?");
    }

    sql.push_str(" ORDER BY updated_at ASC LIMIT ? OFFSET ?");

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
    if let Some(s) = since {
        query = query.bind(s);
    }
    query = query.bind(i64::from(limit)).bind(i64::from(offset));

    let rows = query.fetch_all(storage.pool()).await?;

    read_rows(&rows, entity_names::TX_LABEL, "tx_label_id", |row| {
        Ok(TableTxLabel {
            label_id: row.try_get("tx_label_id")?,
            user_id: row.try_get("user_id")?,
            label: row.try_get("label")?,
            created_at: row.try_get("created_at")?,
            updated_at: row.try_get("updated_at")?,
        })
    })
}

async fn fetch_output_tags_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableOutputTag>> {
    let mut sql = String::from(
        r#"
        SELECT output_tag_id, user_id, tag, created_at, updated_at
        FROM output_tags
        WHERE user_id = ? AND is_deleted = 0
        "#,
    );

    if since.is_some() {
        sql.push_str(" AND updated_at > ?");
    }

    sql.push_str(" ORDER BY updated_at ASC LIMIT ? OFFSET ?");

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
    if let Some(s) = since {
        query = query.bind(s);
    }
    query = query.bind(i64::from(limit)).bind(i64::from(offset));

    let rows = query.fetch_all(storage.pool()).await?;

    read_rows(&rows, entity_names::OUTPUT_TAG, "output_tag_id", |row| {
        Ok(TableOutputTag {
            tag_id: row.try_get("output_tag_id")?,
            user_id: row.try_get("user_id")?,
            tag: row.try_get("tag")?,
            created_at: row.try_get("created_at")?,
            updated_at: row.try_get("updated_at")?,
        })
    })
}

async fn fetch_transactions_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableTransaction>> {
    let mut sql = format!(
        r#"
        SELECT t.transaction_id, t.user_id, t.txid, t.status, t.reference, t.description,
               t.satoshis, t.version, t.lock_time, t.raw_tx, t.input_beef, t.is_outgoing,
               p.txid AS proof_txid, t.created_at, t.updated_at
        FROM transactions t
        LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id AND {IS_PROOF}
        WHERE t.user_id = ?
        "#,
    );

    if since.is_some() {
        sql.push_str(" AND t.updated_at > ?");
    }

    sql.push_str(" ORDER BY t.updated_at ASC LIMIT ? OFFSET ?");

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
    if let Some(s) = since {
        query = query.bind(s);
    }
    query = query.bind(i64::from(limit)).bind(i64::from(offset));

    let mut conn = storage.pool().acquire().await?;
    let rows = query.fetch_all(&mut *conn).await?;

    let transaction = |row: &SqliteRow| {
        // A figure that is none is sent as one not set: the action goes with
        // it, and the coins it made with the action.
        let net = whole(row, "satoshis")?.and_then(amounts::net_held);
        let version = whole(row, "version")?.and_then(|held| i32::try_from(held).ok());
        let lock_time = whole(row, "lock_time")?.filter(|held| u32::try_from(*held).is_ok());
        read_row(row, entity_names::TRANSACTION, "transaction_id", |row| {
            let status_str: String = row.try_get("status")?;
            let status = match status_str.as_str() {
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
            };

            Ok(TableTransaction {
                transaction_id: row.try_get("transaction_id")?,
                user_id: row.try_get("user_id")?,
                txid: row.try_get("txid")?,
                status,
                reference: row.try_get("reference")?,
                description: row.try_get("description")?,
                satoshis: net.unwrap_or(0),
                version: version.unwrap_or(1),
                lock_time: lock_time.unwrap_or(0),
                raw_tx: row.try_get("raw_tx")?,
                input_beef: row.try_get("input_beef")?,
                is_outgoing: stored_rows::flag(row, "is_outgoing")?,
                // The link is this store's own row id; it travels as the
                // proof's txid, by which any store finds its own row.
                proof_txid: row.try_get("proof_txid")?,
                created_at: row.try_get("created_at")?,
                updated_at: row.try_get("updated_at")?,
            })
        })
    };
    let mut actions = Vec::with_capacity(rows.len());
    for row in &rows {
        let mut action: TableTransaction = transaction(row)?;
        let (txid, held) = (action.txid.as_deref(), action.raw_tx.take());
        action.raw_tx = bytes_of_row_on(&mut conn, txid, held).await?;
        actions.push(action);
    }
    Ok(actions)
}

async fn fetch_outputs_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableOutput>> {
    let mut sql = format!(
        r#"
        SELECT output_id, user_id, transaction_id,
               IIF({basket}, basket_id, NULL) AS basket_id, txid, vout,
               satoshis, locking_script, script_length, script_offset, type, provided_by, purpose, spendable, change,
               derivation_prefix, derivation_suffix, sender_identity_key, custom_instructions,
               output_description,
               IIF(typeof(spent_by) = 'integer', spent_by, NULL) AS spent_by, IIF({sequence}, sequence_number, NULL)
               AS sequence_number, spending_description, created_at, updated_at
        FROM outputs o
        WHERE user_id = ?
        "#,
        basket = left_out::HAS_BASKET,
        sequence = left_out::HAS_SEQUENCE,
    );
    // Left out in the read, so a peer's offset counts the rows it was sent.
    sql.push_str(" AND ");
    sql.push_str(amounts::IS_COIN);

    if since.is_some() {
        sql.push_str(" AND updated_at > ?");
    }

    sql.push_str(" ORDER BY updated_at ASC LIMIT ? OFFSET ?");

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
    if let Some(s) = since {
        query = query.bind(s);
    }
    query = query.bind(i64::from(limit)).bind(i64::from(offset));

    let rows = query.fetch_all(storage.pool()).await?;

    let mut outputs = read_rows(&rows, entity_names::OUTPUT, "output_id", output_from_row)?;

    // The other store gets each script whole, as this one answers it. A row
    // whose script is not held goes as it is stored: one damaged output never
    // stops the copy of the rest (#997).
    let mut scripts = KeptScripts::default();
    for output in &mut outputs {
        if output.locking_script.is_some() {
            continue;
        }
        let mut conn = storage.pool().acquire().await?;
        match scripts.read_back(&mut conn, output.output_id).await? {
            KeptScript::Whole(script) => output.locking_script = Some(script),
            KeptScript::NotSigned => {}
            KeptScript::NotHeld(outpoint) => tracing::warn!(
                %outpoint,
                marker = "synced_script_not_held",
                "the output's locking script is not held: its row is synced as stored"
            ),
        }
    }

    Ok(outputs)
}

async fn fetch_tx_label_maps_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableTxLabelMap>> {
    let mut sql = String::from(
        r#"
        SELECT m.tx_label_map_id, m.transaction_id, m.tx_label_id, m.created_at, m.updated_at
        FROM tx_labels_map m
        JOIN transactions t ON m.transaction_id = t.transaction_id
        WHERE t.user_id = ? AND m.is_deleted = 0
        "#,
    );

    if since.is_some() {
        sql.push_str(" AND m.updated_at > ?");
    }

    sql.push_str(" ORDER BY m.updated_at ASC LIMIT ? OFFSET ?");

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
    if let Some(s) = since {
        query = query.bind(s);
    }
    query = query.bind(i64::from(limit)).bind(i64::from(offset));

    let rows = query.fetch_all(storage.pool()).await?;

    read_rows(
        &rows,
        entity_names::TX_LABEL_MAP,
        "tx_label_map_id",
        |row| {
            Ok(TableTxLabelMap {
                tx_label_map_id: row.try_get("tx_label_map_id")?,
                transaction_id: row.try_get("transaction_id")?,
                label_id: row.try_get("tx_label_id")?,
                created_at: row.try_get("created_at")?,
                updated_at: row.try_get("updated_at")?,
            })
        },
    )
}

async fn fetch_output_tag_maps_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableOutputTagMap>> {
    let mut sql = String::from(
        r#"
        SELECT m.output_tag_map_id, m.output_id, m.output_tag_id, m.created_at, m.updated_at
        FROM output_tags_map m
        JOIN outputs o ON m.output_id = o.output_id
        WHERE o.user_id = ? AND m.is_deleted = 0
        "#,
    );
    // A tag of an output that is not sent is not sent.
    sql.push_str(" AND ");
    sql.push_str(amounts::IS_COIN);

    if since.is_some() {
        sql.push_str(" AND m.updated_at > ?");
    }

    sql.push_str(" ORDER BY m.updated_at ASC LIMIT ? OFFSET ?");

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
    if let Some(s) = since {
        query = query.bind(s);
    }
    query = query.bind(i64::from(limit)).bind(i64::from(offset));

    let rows = query.fetch_all(storage.pool()).await?;

    read_rows(
        &rows,
        entity_names::OUTPUT_TAG_MAP,
        "output_tag_map_id",
        |row| {
            Ok(TableOutputTagMap {
                output_tag_map_id: row.try_get("output_tag_map_id")?,
                output_id: row.try_get("output_id")?,
                tag_id: row.try_get("output_tag_id")?,
                created_at: row.try_get("created_at")?,
                updated_at: row.try_get("updated_at")?,
            })
        },
    )
}

async fn fetch_certificates_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableCertificate>> {
    let mut sql = String::from(
        r#"
        SELECT certificate_id, user_id, type, serial_number, certifier, subject, verifier,
               revocation_outpoint, signature, created_at, updated_at
        FROM certificates
        WHERE user_id = ? AND is_deleted = 0
        "#,
    );

    if since.is_some() {
        sql.push_str(" AND updated_at > ?");
    }

    sql.push_str(" ORDER BY updated_at ASC LIMIT ? OFFSET ?");

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
    if let Some(s) = since {
        query = query.bind(s);
    }
    query = query.bind(i64::from(limit)).bind(i64::from(offset));

    let rows = query.fetch_all(storage.pool()).await?;

    read_rows(&rows, entity_names::CERTIFICATE, "certificate_id", |row| {
        Ok(TableCertificate {
            certificate_id: row.try_get("certificate_id")?,
            user_id: row.try_get("user_id")?,
            cert_type: row.try_get("type")?,
            serial_number: row.try_get("serial_number")?,
            certifier: row.try_get("certifier")?,
            subject: row.try_get("subject")?,
            verifier: row.try_get("verifier")?,
            revocation_outpoint: row.try_get("revocation_outpoint")?,
            signature: row.try_get("signature")?,
            created_at: row.try_get("created_at")?,
            updated_at: row.try_get("updated_at")?,
            fields: None,
        })
    })
}

async fn fetch_certificate_fields_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableCertificateField>> {
    let mut sql = String::from(
        r#"
        SELECT certificate_field_id, certificate_id, user_id, field_name, field_value, master_key,
               created_at, updated_at
        FROM certificate_fields
        WHERE user_id = ?
        "#,
    );

    if since.is_some() {
        sql.push_str(" AND updated_at > ?");
    }

    sql.push_str(" ORDER BY updated_at ASC LIMIT ? OFFSET ?");

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
    if let Some(s) = since {
        query = query.bind(s);
    }
    query = query.bind(i64::from(limit)).bind(i64::from(offset));

    let rows = query.fetch_all(storage.pool()).await?;

    read_rows(
        &rows,
        entity_names::CERTIFICATE_FIELD,
        "certificate_field_id",
        |row| {
            Ok(TableCertificateField {
                certificate_field_id: row.try_get("certificate_field_id")?,
                certificate_id: row.try_get("certificate_id")?,
                user_id: row.try_get("user_id")?,
                field_name: row.try_get("field_name")?,
                field_value: row.try_get("field_value")?,
                master_key: row.try_get("master_key")?,
                created_at: row.try_get("created_at")?,
                updated_at: row.try_get("updated_at")?,
            })
        },
    )
}

async fn fetch_commissions_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableCommission>> {
    let mut sql = String::from(
        r#"
        SELECT commission_id, user_id, transaction_id, satoshis, locking_script,
               key_offset, is_redeemed, created_at, updated_at
        FROM commissions o
        WHERE user_id = ?
        "#,
    );
    sql.push_str(" AND ");
    sql.push_str(amounts::IS_OWED);

    if since.is_some() {
        sql.push_str(" AND updated_at > ?");
    }

    sql.push_str(" ORDER BY updated_at ASC LIMIT ? OFFSET ?");

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(user_id);
    if let Some(s) = since {
        query = query.bind(s);
    }
    query = query.bind(i64::from(limit)).bind(i64::from(offset));

    let rows = query.fetch_all(storage.pool()).await?;

    rows.iter().map(stored_rows::commission).collect()
}

// =============================================================================
// Upsert Helper Functions
// =============================================================================

struct UpsertResult {
    local_id: i64,
    is_new: bool,
}

struct MergeResult {
    updated: bool,
}

async fn merge_user(
    conn: &mut SqliteConnection,
    user_id: i64,
    chunk_user: &TableUser,
) -> Result<MergeResult> {
    let held: DateTime<Utc> = sqlx::query_scalar("SELECT updated_at FROM users WHERE user_id = ?")
        .bind(user_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or_else(|| Error::UserNotFound(user_id.to_string()))?;

    // Only update if chunk is newer
    if chunk_user.updated_at > held {
        if let Some(ref active_storage) = chunk_user.active_storage {
            sqlx::query("UPDATE users SET active_storage = ?, updated_at = ? WHERE user_id = ?")
                .bind(active_storage)
                .bind(Utc::now())
                .bind(user_id)
                .execute(&mut *conn)
                .await?;
        }
        return Ok(MergeResult { updated: true });
    }

    Ok(MergeResult { updated: false })
}

async fn upsert_basket(
    conn: &mut SqliteConnection,
    user_id: i64,
    basket: &TableOutputBasket,
) -> Result<UpsertResult> {
    // Check if exists by name (unique per user)
    let existing = sqlx::query(
        r#"
        SELECT basket_id, updated_at FROM output_baskets
        WHERE user_id = ? AND name = ?
        "#,
    )
    .bind(user_id)
    .bind(&basket.name)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = existing {
        let local_id: i64 = get(&row, "basket_id")?;
        let local_updated: DateTime<Utc> = get(&row, "updated_at")?;

        // Update if chunk is newer
        if basket.updated_at > local_updated {
            sqlx::query(
                r#"
                UPDATE output_baskets
                SET number_of_desired_utxos = ?, minimum_desired_utxo_value = ?, updated_at = ?
                WHERE basket_id = ?
                "#,
            )
            .bind(basket.number_of_desired_utxos)
            .bind(basket.minimum_desired_utxo_value)
            .bind(basket.updated_at)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
        }

        Ok(UpsertResult {
            local_id,
            is_new: false,
        })
    } else {
        // Insert new
        let result = sqlx::query(
            r#"
            INSERT INTO output_baskets (user_id, name, number_of_desired_utxos, minimum_desired_utxo_value, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(&basket.name)
        .bind(basket.number_of_desired_utxos)
        .bind(basket.minimum_desired_utxo_value)
        .bind(basket.created_at)
        .bind(basket.updated_at)
        .execute(&mut *conn)
        .await?;

        Ok(UpsertResult {
            local_id: result.last_insert_rowid(),
            is_new: true,
        })
    }
}

/// Does a proof row prove its own transaction? The root its path computes
/// for its txid by its own bytes ([`crate::proof_leaf::proven_by`]: bytes
/// that hash to the txid and are not 64 long, BRC-237) is the row's root.
fn row_proves_its_bytes(ptx: &TableProvenTx) -> bool {
    bsv_rs::transaction::MerklePath::from_binary(&ptx.merkle_path)
        .ok()
        .and_then(|path| crate::proof_leaf::proven_by(&ptx.raw_tx, &ptx.txid, &path))
        .is_some_and(|root| same_root_bytes(&root, &ptx.merkle_root))
}

/// Are two worded roots the same 32 bytes? Compared as bytes, so the case
/// of the hex does not part them; a word that is not 32 bytes of hex is no
/// root.
fn same_root_bytes(computed: &str, worded: &str) -> bool {
    match (hex::decode(computed), hex::decode(worded)) {
        (Ok(a), Ok(b)) => a.len() == 32 && a == b,
        _ => false,
    }
}

/// What a synced row's link to a proof row becomes here.
enum ProofLink {
    /// The link to write: the local id of the proof row of the row's txid
    /// this store holds, or none where the row named none.
    Held(Option<i64>),
    /// No proof this store can hold for the row: it names a proof row and
    /// none of its txid is held (the door refused it, or it was never sent),
    /// or its transaction is exactly 64 bytes long, which no path proves
    /// (BRC-237, `crate::proof_leaf`), by its own bytes or, where the row
    /// carries none, by the copy this store holds. The row is written without a link and without
    /// a word that says completed.
    NotHeld,
}

/// The link a synced transaction or request of `txid` takes here, `raw_tx` the
/// bytes of its txid it brought ([`Brought::own`]), `named` when the peer's row
/// names a proof row. The peer's id is its own store's; the row is found here
/// by its txid, whichever chunk or session brought it.
async fn held_proof_link(
    conn: &mut SqliteConnection,
    named: bool,
    txid: Option<&str>,
    raw_tx: Option<&[u8]>,
) -> Result<ProofLink> {
    // The row's own bytes are every copy that hashes: the store is asked for one
    // only where the row brought none.
    let proves = match (raw_tx, txid) {
        (Some(raw), _) => crate::proof_leaf::path_can_prove(raw),
        (None, Some(txid)) => super::storage_sqlx::hashing_copy_on(&mut *conn, txid, None)
            .await?
            .is_none_or(|copy| crate::proof_leaf::path_can_prove(&copy.raw_tx)),
        (None, None) => true,
    };
    if !proves {
        return Ok(ProofLink::NotHeld);
    }
    if !named {
        return Ok(ProofLink::Held(None));
    }
    let held: Option<i64> =
        sqlx::query_scalar("SELECT proven_tx_id FROM proven_txs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    Ok(match held {
        Some(id) => ProofLink::Held(Some(id)),
        None => ProofLink::NotHeld,
    })
}

/// Writes a synced proof row [`check_chunk`] found to prove its own bytes, so
/// bytes that hash to its txid.
/// The chain's answer for the root is not asked here: a row stored by sync
/// carries no root-check record and is checked by the stored-proof read
/// check when it is used (`proof_root_checks`).
async fn upsert_proven_tx(
    conn: &mut SqliteConnection,
    ptx: &TableProvenTx,
) -> Result<UpsertResult> {
    let brought = Brought::Own(&ptx.raw_tx);
    // Check if exists by txid
    let existing = sqlx::query(concat!(
        "SELECT proven_tx_id, height, merkle_root, updated_at, ",
        lacks!(),
        " AS lacks FROM proven_txs t WHERE txid = ?2",
    ))
    .bind(brought.own())
    .bind(&ptx.txid)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = existing {
        let local_id: i64 = get(&row, "proven_tx_id")?;
        let local_updated: DateTime<Utc> = get(&row, "updated_at")?;

        // Update if chunk is newer
        if ptx.updated_at > local_updated {
            let root: String = get(&row, "merkle_root")?;
            if stored_rows::whole(&row, "height")? != Some(ptx.height)
                || !root.eq_ignore_ascii_case(&ptx.merkle_root)
            {
                record_posted_of_proof_on(conn, &ptx.txid).await?;
            }
            sqlx::query(
                r#"
                UPDATE proven_txs
                SET height = ?, idx = ?, block_hash = ?, merkle_root = ?, merkle_path = ?, raw_tx = ?, updated_at = ?
                WHERE proven_tx_id = ?
                "#,
            )
            .bind(ptx.height)
            .bind(ptx.index)
            .bind(&ptx.block_hash)
            .bind(&ptx.merkle_root)
            .bind(&ptx.merkle_path)
            .bind(&ptx.raw_tx)
            .bind(ptx.updated_at)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
            brought.index_on(conn, Some(&ptx.txid)).await?;
        } else if get(&row, "lacks")? {
            let held = ("proven_txs", local_id);
            brought.store_alone_on(conn, held, &ptx.txid).await?;
        }

        Ok(UpsertResult {
            local_id,
            is_new: false,
        })
    } else {
        // Insert new
        let result = sqlx::query(
            r#"
            INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&ptx.txid)
        .bind(ptx.height)
        .bind(ptx.index)
        .bind(&ptx.block_hash)
        .bind(&ptx.merkle_root)
        .bind(&ptx.merkle_path)
        .bind(&ptx.raw_tx)
        .bind(ptx.created_at)
        .bind(ptx.updated_at)
        .execute(&mut *conn)
        .await?;
        brought.index_on(conn, Some(&ptx.txid)).await?;

        Ok(UpsertResult {
            local_id: result.last_insert_rowid(),
            is_new: true,
        })
    }
}

/// A request's `notify` with the transactions it names by the source's ids
/// named by this store's; one this sync has not mapped is left out. `None`
/// where it names none.
fn mapped_notify(notify: &str, transactions: &HashMap<i64, i64>) -> Option<String> {
    let mut notify: serde_json::Value = serde_json::from_str(notify).ok()?;
    let ids = notify.get_mut("transactionIds")?.as_array_mut()?;
    *ids = ids
        .iter()
        .filter_map(|id| transactions.get(&id.as_i64()?))
        .map(|id| serde_json::json!(id))
        .collect();
    Some(notify.to_string())
}

async fn upsert_proven_tx_req(
    conn: &mut SqliteConnection,
    req: &TableProvenTxReq,
    brought: &Brought<'_>,
) -> Result<UpsertResult> {
    // Check if exists by txid. The bytes it holds are read only where the
    // chunk brings none that are the txid's.
    let existing = sqlx::query(concat!(
        "SELECT proven_tx_req_id, updated_at, ",
        lacks!(),
        " AS lacks, \
           CASE WHEN ?1 IS NULL AND typeof(raw_tx) = 'blob' THEN raw_tx END AS held \
         FROM proven_tx_reqs t WHERE txid = ?2",
    ))
    .bind(brought.own())
    .bind(&req.txid)
    .fetch_optional(&mut *conn)
    .await?;

    let status_str = super::request_words::stored(req.status);

    if let Some(row) = existing {
        let local_id: i64 = get(&row, "proven_tx_req_id")?;
        let local_updated: DateTime<Utc> = get(&row, "updated_at")?;

        // Update if chunk is newer. Mirror the INSERT column set: canonical
        // process_action can mutate notify / raw_tx / input_beef / batch
        // post-creation (attempts append, post-broadcast metadata, multi-tx
        // batch regroup), so the UPDATE must refresh those alongside
        // status/attempts/history/notified/proven_tx_id or a newer-wins
        // replacement on an existing local row silently keeps the older
        // mutable state. raw_tx is BLOB NOT NULL: none is written empty.
        if req.updated_at > local_updated {
            let bytes = brought.over(Some(&req.txid), get(&row, "held")?);
            sqlx::query(
                r#"
                UPDATE proven_tx_reqs
                SET status = ?, attempts = ?, history = ?, notified = ?,
                    notify = ?, raw_tx = ?, input_beef = ?, proven_tx_id = ?,
                    batch = ?, updated_at = ?
                WHERE proven_tx_req_id = ?
                "#,
            )
            .bind(status_str)
            .bind(req.attempts)
            .bind(&req.history)
            .bind(req.notified as i32)
            .bind(&req.notify)
            .bind(bytes.as_deref().unwrap_or_default())
            .bind(&req.input_beef)
            .bind(req.proven_tx_id)
            .bind(&req.batch)
            .bind(req.updated_at)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
            brought.index_on(conn, Some(&req.txid)).await?;
        } else if get(&row, "lacks")? {
            let held = ("proven_tx_reqs", local_id);
            brought.store_alone_on(conn, held, &req.txid).await?;
        }

        Ok(UpsertResult {
            local_id,
            is_new: false,
        })
    } else {
        // Insert new. raw_tx is BLOB NOT NULL (no default) — it MUST be in the
        // INSERT or applying a pulled chunk carrying a proven_tx_req fails the
        // NOT NULL constraint (sqlite rc=19), aborting the sync. Also carry
        // input_beef/notify/batch for re-broadcast fidelity (notify drives the
        // monitor's notification state; batch groups multi-tx broadcasts in
        // send_waiting). A missing raw_tx is written as an empty blob.
        let bytes = brought.over(Some(&req.txid), None);
        let result = sqlx::query(
            r#"
            INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, raw_tx, input_beef, proven_tx_id, batch, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&req.txid)
        .bind(status_str)
        .bind(req.attempts)
        .bind(&req.history)
        .bind(req.notified as i32)
        .bind(&req.notify)
        .bind(bytes.as_deref().unwrap_or_default())
        .bind(&req.input_beef)
        .bind(req.proven_tx_id)
        .bind(&req.batch)
        .bind(req.created_at)
        .bind(req.updated_at)
        .execute(&mut *conn)
        .await?;
        brought.index_on(conn, Some(&req.txid)).await?;

        Ok(UpsertResult {
            local_id: result.last_insert_rowid(),
            is_new: true,
        })
    }
}

async fn upsert_tx_label(
    conn: &mut SqliteConnection,
    user_id: i64,
    label: &TableTxLabel,
) -> Result<UpsertResult> {
    // Check if exists by label name (unique per user)
    let existing = sqlx::query(
        r#"
        SELECT tx_label_id, updated_at FROM tx_labels
        WHERE user_id = ? AND label = ?
        "#,
    )
    .bind(user_id)
    .bind(&label.label)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = existing {
        let local_id: i64 = get(&row, "tx_label_id")?;
        let local_updated: DateTime<Utc> = get(&row, "updated_at")?;

        // Update if chunk is newer
        if label.updated_at > local_updated {
            sqlx::query(
                r#"
                UPDATE tx_labels SET updated_at = ? WHERE tx_label_id = ?
                "#,
            )
            .bind(label.updated_at)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
        }

        Ok(UpsertResult {
            local_id,
            is_new: false,
        })
    } else {
        // Insert new
        let result = sqlx::query(
            r#"
            INSERT INTO tx_labels (user_id, label, created_at, updated_at)
            VALUES (?, ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(&label.label)
        .bind(label.created_at)
        .bind(label.updated_at)
        .execute(&mut *conn)
        .await?;

        Ok(UpsertResult {
            local_id: result.last_insert_rowid(),
            is_new: true,
        })
    }
}

async fn upsert_output_tag(
    conn: &mut SqliteConnection,
    user_id: i64,
    tag: &TableOutputTag,
) -> Result<UpsertResult> {
    // Check if exists by tag name (unique per user)
    let existing = sqlx::query(
        r#"
        SELECT output_tag_id, updated_at FROM output_tags
        WHERE user_id = ? AND tag = ?
        "#,
    )
    .bind(user_id)
    .bind(&tag.tag)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = existing {
        let local_id: i64 = get(&row, "output_tag_id")?;
        let local_updated: DateTime<Utc> = get(&row, "updated_at")?;

        // Update if chunk is newer
        if tag.updated_at > local_updated {
            sqlx::query(
                r#"
                UPDATE output_tags SET updated_at = ? WHERE output_tag_id = ?
                "#,
            )
            .bind(tag.updated_at)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
        }

        Ok(UpsertResult {
            local_id,
            is_new: false,
        })
    } else {
        // Insert new
        let result = sqlx::query(
            r#"
            INSERT INTO output_tags (user_id, tag, created_at, updated_at)
            VALUES (?, ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(&tag.tag)
        .bind(tag.created_at)
        .bind(tag.updated_at)
        .execute(&mut *conn)
        .await?;

        Ok(UpsertResult {
            local_id: result.last_insert_rowid(),
            is_new: true,
        })
    }
}

/// `tx` arrived `failed` on the row `local_id`, which read `from` here.
async fn ended_by_sync_on(
    conn: &mut SqliteConnection,
    local_id: i64,
    from: Option<&str>,
    tx: &TableTransaction,
) -> Result<()> {
    let (txid, at) = (tx.txid.as_deref(), tx.updated_at);
    super::end_record::ended_by_sync_on(conn, local_id, txid, from, at).await
}

async fn upsert_transaction(
    conn: &mut SqliteConnection,
    user_id: i64,
    tx: &TableTransaction,
    brought: &Brought<'_>,
) -> Result<UpsertResult> {
    let txid = tx.txid.as_deref();
    // Check if exists by reference (unique per user). The bytes it holds are
    // read only where the chunk brings none that are the txid's.
    let existing = sqlx::query(concat!(
        "SELECT transaction_id, updated_at, status, ",
        lacks!(action),
        " AS lacks, \
           CASE WHEN ?1 IS NULL AND typeof(raw_tx) = 'blob' THEN raw_tx END AS held \
         FROM transactions t WHERE user_id = ?3 AND reference = ?4",
    ))
    .bind(brought.own())
    .bind(txid)
    .bind(user_id)
    .bind(&tx.reference)
    .fetch_optional(&mut *conn)
    .await?;

    let status_str = tx.status.as_str();

    if let Some(row) = existing {
        let local_id: i64 = get(&row, "transaction_id")?;
        let local_updated: DateTime<Utc> = get(&row, "updated_at")?;

        // Update if chunk is newer
        if tx.updated_at > local_updated {
            let bytes = brought.over(txid, get(&row, "held")?);
            sqlx::query(
                r#"
                UPDATE transactions
                SET txid = ?, status = ?, description = ?, satoshis = ?, version = ?, lock_time = ?,
                    raw_tx = ?, input_beef = ?, is_outgoing = ?, proven_tx_id = ?, updated_at = ?
                WHERE transaction_id = ?
                "#,
            )
            .bind(&tx.txid)
            .bind(status_str)
            .bind(&tx.description)
            .bind(tx.satoshis)
            .bind(tx.version)
            .bind(tx.lock_time)
            .bind(bytes.as_deref())
            .bind(&tx.input_beef)
            .bind(tx.is_outgoing)
            .bind(&tx.proof_txid)
            .bind(tx.updated_at)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
            brought.index_on(conn, txid).await?;
            let read: String = get(&row, "status")?;
            match (read.as_str(), status_str) {
                ("failed", "failed") => {}
                ("failed", _) => {
                    super::end_record::brought_back_on(conn, &[local_id], Utc::now()).await?;
                }
                (from, "failed") => ended_by_sync_on(conn, local_id, Some(from), tx).await?,
                _ => {}
            }
        } else if let (Some(txid), true) = (txid, get(&row, "lacks")?) {
            let held = ("transactions", local_id);
            brought.store_alone_on(conn, held, txid).await?;
        }

        Ok(UpsertResult {
            local_id,
            is_new: false,
        })
    } else {
        // Insert new
        let bytes = brought.over(txid, None);
        let result = sqlx::query(
            r#"
            INSERT INTO transactions (user_id, txid, status, reference, description, satoshis, version, lock_time, raw_tx, input_beef, is_outgoing, proven_tx_id, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(&tx.txid)
        .bind(status_str)
        .bind(&tx.reference)
        .bind(&tx.description)
        .bind(tx.satoshis)
        .bind(tx.version)
        .bind(tx.lock_time)
        .bind(bytes.as_deref())
        .bind(&tx.input_beef)
        .bind(tx.is_outgoing)
        .bind(&tx.proof_txid)
        .bind(tx.created_at)
        .bind(tx.updated_at)
        .execute(&mut *conn)
        .await?;
        brought.index_on(conn, txid).await?;

        let local_id = result.last_insert_rowid();
        if status_str == "failed" {
            ended_by_sync_on(conn, local_id, None, tx).await?;
        }

        Ok(UpsertResult {
            local_id,
            is_new: true,
        })
    }
}

/// Resolve a parent transaction's local FK by its on-chain txid.
///
/// Used by the outputs apply-loop when the session's
/// `transaction_id_map` does not record the remote→local mapping —
/// typically because the parent transaction landed in local storage
/// during a prior sync session or via a local `createAction`, and the
/// current chunk's `transactions` section did not re-deliver it.
///
/// Returns `None` only when the parent is genuinely absent locally;
/// the orchestrator then treats the output as orphan and skips it,
/// consistent with the skip-on-missing-parent pattern already used by
/// `tx_label_maps`, `output_tag_maps`, `commissions`, and
/// `certificate_fields`.
async fn find_transaction_id_for_sync(
    conn: &mut SqliteConnection,
    user_id: i64,
    txid: &str,
) -> Result<Option<i64>> {
    let row = sqlx::query(
        r#"
        SELECT transaction_id FROM transactions
        WHERE user_id = ? AND txid = ?
        LIMIT 1
        "#,
    )
    .bind(user_id)
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;
    row.map(|r| get(&r, "transaction_id")).transpose()
}

/// Writes an output's row by its stamp: a newer one gives its columns, an
/// older or an equal one none. Its `txid` goes by neither stamp: a row that
/// names one keeps it, and one that names none takes its transaction's, or,
/// while that one has none here, the chunk's row's, and keeps its own stamp.
async fn upsert_output(
    conn: &mut SqliteConnection,
    user_id: i64,
    output: &TableOutput,
    tx_id: i64,
    local_basket_id: Option<i64>,
    local_spent_by: Option<i64>,
) -> Result<UpsertResult> {
    // The SELECT key must match the schema's UNIQUE constraint exactly.
    // `outputs` is declared `UNIQUE(transaction_id, vout, user_id)`.
    // The prior SELECT used `(user_id, txid, vout)` — the denormalized
    // natural key — which can diverge from the UNIQUE key under either
    // of the following:
    //
    //   * Local storage already contains a row whose `txid` column is
    //     stale relative to its `transaction_id` FK (possible from a
    //     past sync attempt under the buggy `unwrap_or(remote_fk)`
    //     fallback). SELECT-by-txid matches the stale row; the
    //     subsequent UPDATE rewrites its `transaction_id` to the
    //     resolved value, colliding with a DIFFERENT existing row
    //     whose `(transaction_id, vout, user_id)` already matches.
    //
    //   * A freshly synced chunk re-resolves a parent transaction to
    //     a new local `transaction_id` (cross-chunk re-resolution);
    //     SELECT-by-txid misses and INSERT fires, colliding with the
    //     same logical UTXO already present at the UNIQUE key.
    //
    // Keying the SELECT on `(user_id, transaction_id, vout)` removes
    // the divergence. This also matches the canonical TS storage layer
    // (`EntityOutput.mergeFind` keys on
    // `partial: { userId, transactionId, vout }`).
    let existing = sqlx::query(
        r#"
        SELECT output_id, spent_by, updated_at, COALESCE(txid, '') <> '' AS named FROM outputs
        WHERE user_id = ? AND transaction_id = ? AND vout = ?
        "#,
    )
    .bind(user_id)
    .bind(tx_id)
    .bind(output.vout)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = existing {
        let local_id: i64 = get(&row, "output_id")?;
        let local_updated: DateTime<Utc> = get(&row, "updated_at")?;

        // Update if chunk is newer. EntityOutput.mergeExisting (ts-stack
        // edf6e03, :340-357) assigns these columns and no others: it leaves
        // transaction_id (the match key), satoshis, derivation_prefix,
        // derivation_suffix and sequence_number as stored (#276, #298).
        //
        // A row that carries no script leaves the one held for the same txid
        // and vout, which the sender may have lost since it sent it (#997); a
        // row that came before its action was signed names no txid yet.
        if output.updated_at > local_updated {
            sqlx::query(
                r#"
                UPDATE outputs
                SET basket_id = ?,
                    locking_script = COALESCE(?,
                        CASE WHEN COALESCE(txid, '') IN ('', ?) THEN locking_script END),
                    script_length = ?, script_offset = ?, type = ?, spendable = ?, change = ?,
                    sender_identity_key = ?, custom_instructions = ?, provided_by = ?, purpose = ?,
                    output_description = ?, spent_by = ?, spending_description = ?,
                    updated_at = ?
                WHERE output_id = ?
                "#,
            )
            .bind(local_basket_id)
            .bind(&output.locking_script)
            .bind(&output.txid)
            .bind(output.script_length)
            .bind(output.script_offset)
            .bind(&output.output_type)
            .bind(output.spendable)
            .bind(output.change)
            .bind(&output.sender_identity_key)
            .bind(&output.custom_instructions)
            .bind(&output.provided_by)
            .bind(output.purpose.as_deref().unwrap_or(""))
            .bind(&output.output_description)
            .bind(local_spent_by)
            .bind(&output.spending_description)
            .bind(output.updated_at)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
            // The spender the row named is not named any more, and spends
            // the coin still.
            let named: Option<i64> = get(&row, "spent_by")?;
            if let Some(named) = named.filter(|_| named != local_spent_by) {
                super::contested_change::record_displaced_on(conn, named, local_id, Utc::now())
                    .await?;
            }
        } else if let Some(holder) = {
            let named: Option<i64> = get(&row, "spent_by")?;
            local_spent_by.filter(|by| Some(*by) != named)
        } {
            // The row held here is the newer and does not name the spender
            // the chunk's does.
            super::contested_change::record_displaced_on(conn, holder, local_id, Utc::now())
                .await?;
        }
        if !get::<bool>(&row, "named")? {
            name_output(conn, local_id, &output.txid).await?;
        }

        Ok(UpsertResult {
            local_id,
            is_new: false,
        })
    } else {
        // Insert new - provided_by and purpose are required columns. A missing
        // purpose is written as '' (Go's zero value, go-wallet-toolbox e824899
        // wdk/table_output.go:23 and chunk_processor.go:389; the TS reference
        // refuses the row instead: undefined to null against the NOT NULL
        // column, StorageKnex.ts:1795-1796, KnexMigrations.ts:757; #350 holds
        // the pick), never 'change', which MANAGED_CHANGE_CLAUSE would offer
        // as change (#313).
        let result = sqlx::query(
            r#"
            INSERT INTO outputs (user_id, transaction_id, basket_id, txid, vout, satoshis, locking_script,
                script_length, script_offset, type, spendable, change, derivation_prefix, derivation_suffix,
                sender_identity_key, custom_instructions, provided_by, purpose,
                output_description, spent_by, sequence_number, spending_description, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(tx_id)
        .bind(local_basket_id)
        .bind(&output.txid)
        .bind(output.vout)
        .bind(output.satoshis)
        .bind(&output.locking_script)
        .bind(output.script_length)
        .bind(output.script_offset)
        .bind(&output.output_type)
        .bind(output.spendable)
        .bind(output.change)
        .bind(&output.derivation_prefix)
        .bind(&output.derivation_suffix)
        .bind(&output.sender_identity_key)
        .bind(&output.custom_instructions)
        .bind(&output.provided_by)
        .bind(output.purpose.as_deref().unwrap_or(""))
        .bind(&output.output_description)
        .bind(local_spent_by)
        .bind(output.sequence_number)
        .bind(&output.spending_description)
        .bind(output.created_at)
        .bind(output.updated_at)
        .execute(&mut *conn)
        .await?;

        let local_id = result.last_insert_rowid();
        if output.txid.is_empty() {
            name_output(conn, local_id, "").await?;
        }

        Ok(UpsertResult {
            local_id,
            is_new: true,
        })
    }
}

/// Gives the output's row `local_id`, which names no txid, its transaction's,
/// or, while that one has none here, `brought`, the chunk's row's.
async fn name_output(conn: &mut SqliteConnection, local_id: i64, brought: &str) -> Result<()> {
    sqlx::query(
        "UPDATE outputs AS o SET txid = COALESCE( \
           (SELECT NULLIF(t.txid, '') FROM transactions t \
            WHERE t.transaction_id = o.transaction_id), ?) \
         WHERE o.output_id = ?",
    )
    .bind(brought)
    .bind(local_id)
    .execute(conn)
    .await?;
    Ok(())
}

async fn upsert_tx_label_map(
    conn: &mut SqliteConnection,
    map: &TableTxLabelMap,
    local_tx_id: i64,
    local_label_id: i64,
) -> Result<UpsertResult> {
    // Check if exists
    let existing = sqlx::query(
        r#"
        SELECT tx_label_map_id, updated_at FROM tx_labels_map
        WHERE transaction_id = ? AND tx_label_id = ?
        "#,
    )
    .bind(local_tx_id)
    .bind(local_label_id)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = existing {
        let local_id: i64 = get(&row, "tx_label_map_id")?;
        let local_updated: DateTime<Utc> = get(&row, "updated_at")?;

        // Update if chunk is newer
        if map.updated_at > local_updated {
            sqlx::query(
                r#"
                UPDATE tx_labels_map SET updated_at = ? WHERE tx_label_map_id = ?
                "#,
            )
            .bind(map.updated_at)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
        }

        Ok(UpsertResult {
            local_id,
            is_new: false,
        })
    } else {
        // Insert new
        let result = sqlx::query(
            r#"
            INSERT INTO tx_labels_map (transaction_id, tx_label_id, created_at, updated_at)
            VALUES (?, ?, ?, ?)
            "#,
        )
        .bind(local_tx_id)
        .bind(local_label_id)
        .bind(map.created_at)
        .bind(map.updated_at)
        .execute(&mut *conn)
        .await?;

        Ok(UpsertResult {
            local_id: result.last_insert_rowid(),
            is_new: true,
        })
    }
}

async fn upsert_output_tag_map(
    conn: &mut SqliteConnection,
    map: &TableOutputTagMap,
    local_output_id: i64,
    local_tag_id: i64,
) -> Result<UpsertResult> {
    // Check if exists
    let existing = sqlx::query(
        r#"
        SELECT output_tag_map_id, updated_at FROM output_tags_map
        WHERE output_id = ? AND output_tag_id = ?
        "#,
    )
    .bind(local_output_id)
    .bind(local_tag_id)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = existing {
        let local_id: i64 = get(&row, "output_tag_map_id")?;
        let local_updated: DateTime<Utc> = get(&row, "updated_at")?;

        // Update if chunk is newer
        if map.updated_at > local_updated {
            sqlx::query(
                r#"
                UPDATE output_tags_map SET updated_at = ? WHERE output_tag_map_id = ?
                "#,
            )
            .bind(map.updated_at)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
        }

        Ok(UpsertResult {
            local_id,
            is_new: false,
        })
    } else {
        // Insert new
        let result = sqlx::query(
            r#"
            INSERT INTO output_tags_map (output_id, output_tag_id, created_at, updated_at)
            VALUES (?, ?, ?, ?)
            "#,
        )
        .bind(local_output_id)
        .bind(local_tag_id)
        .bind(map.created_at)
        .bind(map.updated_at)
        .execute(&mut *conn)
        .await?;

        Ok(UpsertResult {
            local_id: result.last_insert_rowid(),
            is_new: true,
        })
    }
}

async fn upsert_certificate(
    conn: &mut SqliteConnection,
    user_id: i64,
    cert: &TableCertificate,
) -> Result<UpsertResult> {
    // Check if exists by type + certifier + serial_number (unique per user)
    let existing = sqlx::query(
        r#"
        SELECT certificate_id, updated_at FROM certificates
        WHERE user_id = ? AND type = ? AND certifier = ? AND serial_number = ?
        "#,
    )
    .bind(user_id)
    .bind(&cert.cert_type)
    .bind(&cert.certifier)
    .bind(&cert.serial_number)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = existing {
        let local_id: i64 = get(&row, "certificate_id")?;
        let local_updated: DateTime<Utc> = get(&row, "updated_at")?;

        // Update if chunk is newer
        if cert.updated_at > local_updated {
            sqlx::query(
                r#"
                UPDATE certificates
                SET subject = ?, verifier = ?, revocation_outpoint = ?, signature = ?, updated_at = ?
                WHERE certificate_id = ?
                "#,
            )
            .bind(&cert.subject)
            .bind(&cert.verifier)
            .bind(&cert.revocation_outpoint)
            .bind(&cert.signature)
            .bind(cert.updated_at)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
        }

        Ok(UpsertResult {
            local_id,
            is_new: false,
        })
    } else {
        // Insert new
        let result = sqlx::query(
            r#"
            INSERT INTO certificates (user_id, type, serial_number, certifier, subject, verifier, revocation_outpoint, signature, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(&cert.cert_type)
        .bind(&cert.serial_number)
        .bind(&cert.certifier)
        .bind(&cert.subject)
        .bind(&cert.verifier)
        .bind(&cert.revocation_outpoint)
        .bind(&cert.signature)
        .bind(cert.created_at)
        .bind(cert.updated_at)
        .execute(&mut *conn)
        .await?;

        Ok(UpsertResult {
            local_id: result.last_insert_rowid(),
            is_new: true,
        })
    }
}

async fn upsert_certificate_field(
    conn: &mut SqliteConnection,
    user_id: i64,
    field: &TableCertificateField,
    local_cert_id: i64,
) -> Result<UpsertResult> {
    // Check if exists by certificate_id + field_name
    let existing = sqlx::query(
        r#"
        SELECT certificate_field_id, updated_at FROM certificate_fields
        WHERE certificate_id = ? AND field_name = ?
        "#,
    )
    .bind(local_cert_id)
    .bind(&field.field_name)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = existing {
        let local_id: i64 = get(&row, "certificate_field_id")?;
        let local_updated: DateTime<Utc> = get(&row, "updated_at")?;

        // Update if chunk is newer
        if field.updated_at > local_updated {
            sqlx::query(
                r#"
                UPDATE certificate_fields
                SET field_value = ?, master_key = ?, updated_at = ?
                WHERE certificate_field_id = ?
                "#,
            )
            .bind(&field.field_value)
            .bind(&field.master_key)
            .bind(field.updated_at)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
        }

        Ok(UpsertResult {
            local_id,
            is_new: false,
        })
    } else {
        // Insert new
        let result = sqlx::query(
            r#"
            INSERT INTO certificate_fields (certificate_id, user_id, field_name, field_value, master_key, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(local_cert_id)
        .bind(user_id)
        .bind(&field.field_name)
        .bind(&field.field_value)
        .bind(&field.master_key)
        .bind(field.created_at)
        .bind(field.updated_at)
        .execute(&mut *conn)
        .await?;

        Ok(UpsertResult {
            local_id: result.last_insert_rowid(),
            is_new: true,
        })
    }
}

async fn upsert_commission(
    conn: &mut SqliteConnection,
    user_id: i64,
    comm: &TableCommission,
    local_tx_id: i64,
) -> Result<UpsertResult> {
    // Check if exists by transaction_id (one commission per transaction)
    let existing = sqlx::query(
        r#"
        SELECT commission_id, updated_at FROM commissions
        WHERE user_id = ? AND transaction_id = ?
        "#,
    )
    .bind(user_id)
    .bind(local_tx_id)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = existing {
        let local_id: i64 = get(&row, "commission_id")?;
        let local_updated: DateTime<Utc> = get(&row, "updated_at")?;

        // Update if chunk is newer
        if comm.updated_at > local_updated {
            sqlx::query(
                r#"
                UPDATE commissions
                SET satoshis = ?, locking_script = ?, key_offset = ?, is_redeemed = ?, updated_at = ?
                WHERE commission_id = ?
                "#,
            )
            .bind(comm.satoshis)
            .bind(&comm.payer_locking_script)
            .bind(&comm.key_offset)
            .bind(comm.is_redeemed)
            .bind(comm.updated_at)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
        }

        Ok(UpsertResult {
            local_id,
            is_new: false,
        })
    } else {
        // Insert new
        let result = sqlx::query(
            r#"
            INSERT INTO commissions (user_id, transaction_id, satoshis, locking_script, key_offset, is_redeemed, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(local_tx_id)
        .bind(comm.satoshis)
        .bind(&comm.payer_locking_script)
        .bind(&comm.key_offset)
        .bind(comm.is_redeemed)
        .bind(comm.created_at)
        .bind(comm.updated_at)
        .execute(&mut *conn)
        .await?;

        Ok(UpsertResult {
            local_id: result.last_insert_rowid(),
            is_new: true,
        })
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn make_test_offsets() -> Vec<SyncOffset> {
        vec![
            SyncOffset {
                name: entity_names::OUTPUT_BASKET.to_string(),
                offset: 0,
            },
            SyncOffset {
                name: entity_names::PROVEN_TX.to_string(),
                offset: 0,
            },
            SyncOffset {
                name: entity_names::PROVEN_TX_REQ.to_string(),
                offset: 0,
            },
            SyncOffset {
                name: entity_names::TX_LABEL.to_string(),
                offset: 0,
            },
            SyncOffset {
                name: entity_names::OUTPUT_TAG.to_string(),
                offset: 0,
            },
            SyncOffset {
                name: entity_names::TRANSACTION.to_string(),
                offset: 0,
            },
            SyncOffset {
                name: entity_names::OUTPUT.to_string(),
                offset: 0,
            },
            SyncOffset {
                name: entity_names::TX_LABEL_MAP.to_string(),
                offset: 0,
            },
            SyncOffset {
                name: entity_names::OUTPUT_TAG_MAP.to_string(),
                offset: 0,
            },
            SyncOffset {
                name: entity_names::CERTIFICATE.to_string(),
                offset: 0,
            },
            SyncOffset {
                name: entity_names::CERTIFICATE_FIELD.to_string(),
                offset: 0,
            },
            SyncOffset {
                name: entity_names::COMMISSION.to_string(),
                offset: 0,
            },
        ]
    }

    #[tokio::test]
    async fn test_get_sync_chunk_empty_user() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"a".repeat(66))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "b".repeat(66);
        let (_user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();

        let args = RequestSyncChunkArgs {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            identity_key: identity_key.clone(),
            since: None,
            max_rough_size: 100_000,
            max_items: 1000,
            offsets: make_test_offsets(),
        };

        let chunk = get_sync_chunk_internal(&storage, args).await.unwrap();

        assert_eq!(chunk.from_storage_identity_key, "a".repeat(66));
        assert_eq!(chunk.to_storage_identity_key, "c".repeat(66));
        assert_eq!(chunk.user_identity_key, identity_key);
        assert!(chunk.user.is_some()); // User is always included when no since

        // Default basket should be present
        assert!(chunk.output_baskets.as_ref().is_some_and(|b| !b.is_empty()));
    }

    #[tokio::test]
    async fn test_get_sync_chunk_no_offsets() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"a".repeat(66))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "b".repeat(66);
        let (_user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();

        let args = RequestSyncChunkArgs {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            identity_key: identity_key.clone(),
            since: None,
            max_rough_size: 100_000,
            max_items: 1000,
            offsets: vec![], // No offsets
        };

        let chunk = get_sync_chunk_internal(&storage, args).await.unwrap();

        // With no offsets, only user should be included
        assert!(chunk.user.is_some());
        assert!(chunk.output_baskets.is_none());
        assert!(chunk.transactions.is_none());
    }

    #[tokio::test]
    async fn test_get_sync_chunk_with_since_future() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"a".repeat(66))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "b".repeat(66);
        let (_user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();

        // Set since to future - should return empty
        let future_time = Utc::now() + chrono::Duration::hours(1);

        let args = RequestSyncChunkArgs {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            identity_key: identity_key.clone(),
            since: Some(future_time),
            max_rough_size: 100_000,
            max_items: 1000,
            offsets: make_test_offsets(),
        };

        let chunk = get_sync_chunk_internal(&storage, args).await.unwrap();

        // User should not be included since updated_at < since
        assert!(chunk.user.is_none());
        // Baskets should be empty since all created before since
        assert!(chunk.output_baskets.as_ref().is_none_or(|b| b.is_empty()));
    }

    #[tokio::test]
    async fn test_get_sync_chunk_max_items() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"a".repeat(66))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "b".repeat(66);
        let (_user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();

        // Very small max_items
        let args = RequestSyncChunkArgs {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            identity_key: identity_key.clone(),
            since: None,
            max_rough_size: 100_000,
            max_items: 1,
            offsets: make_test_offsets(),
        };

        let chunk = get_sync_chunk_internal(&storage, args).await.unwrap();

        // Should only return 1 item (the basket)
        let basket_count = chunk.output_baskets.as_ref().map_or(0, |b| b.len());
        assert!(basket_count <= 1);
    }

    #[tokio::test]
    async fn test_process_sync_chunk_empty() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"a".repeat(66))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "b".repeat(66);
        storage.find_or_insert_user(&identity_key).await.unwrap();

        let args = RequestSyncChunkArgs {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            identity_key: identity_key.clone(),
            since: None,
            max_rough_size: 100_000,
            max_items: 1000,
            offsets: vec![],
        };

        let chunk = SyncChunk {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            user_identity_key: identity_key.clone(),
            ..Default::default()
        };

        let result = process_sync_chunk_internal(&storage, args, chunk, &mut Default::default())
            .await
            .unwrap();

        assert!(result.done); // Empty chunk = sync complete
        assert_eq!(result.inserts, 0);
        assert_eq!(result.updates, 0);
    }

    #[tokio::test]
    async fn test_process_sync_chunk_with_baskets() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"a".repeat(66))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "b".repeat(66);
        storage.find_or_insert_user(&identity_key).await.unwrap();
        let now = Utc::now();

        let args = RequestSyncChunkArgs {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            identity_key: identity_key.clone(),
            since: None,
            max_rough_size: 100_000,
            max_items: 1000,
            offsets: vec![],
        };

        let chunk = SyncChunk {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            user_identity_key: identity_key.clone(),
            output_baskets: Some(vec![TableOutputBasket {
                basket_id: 100, // Source ID
                user_id: 1,
                name: "custom_basket".to_string(),
                number_of_desired_utxos: 10,
                minimum_desired_utxo_value: 5000,
                created_at: now,
                updated_at: now,
            }]),
            ..Default::default()
        };

        let result = process_sync_chunk_internal(&storage, args, chunk, &mut Default::default())
            .await
            .unwrap();

        assert!(!result.done); // Not empty chunk
        assert_eq!(result.inserts, 1);
        assert_eq!(result.updates, 0);
    }

    #[tokio::test]
    async fn test_process_sync_chunk_upsert_existing() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"a".repeat(66))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "b".repeat(66);
        let (_user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();

        let now = Utc::now();
        let later = now + chrono::Duration::seconds(10);

        let args = RequestSyncChunkArgs {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            identity_key: identity_key.clone(),
            since: None,
            max_rough_size: 100_000,
            max_items: 1000,
            offsets: vec![],
        };

        // First sync - create basket
        let chunk1 = SyncChunk {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            user_identity_key: identity_key.clone(),
            output_baskets: Some(vec![TableOutputBasket {
                basket_id: 100,
                user_id: 1,
                name: "custom_basket".to_string(),
                number_of_desired_utxos: 10,
                minimum_desired_utxo_value: 5000,
                created_at: now,
                updated_at: now,
            }]),
            ..Default::default()
        };

        let result1 =
            process_sync_chunk_internal(&storage, args.clone(), chunk1, &mut Default::default())
                .await
                .unwrap();
        assert_eq!(result1.inserts, 1); // basket only (user already exists)

        // Second sync - update basket with newer timestamp
        let chunk2 = SyncChunk {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            user_identity_key: identity_key.clone(),
            output_baskets: Some(vec![TableOutputBasket {
                basket_id: 100,
                user_id: 1,
                name: "custom_basket".to_string(),
                number_of_desired_utxos: 20,       // Updated value
                minimum_desired_utxo_value: 10000, // Updated value
                created_at: now,
                updated_at: later, // Newer timestamp
            }]),
            ..Default::default()
        };

        let result2 = process_sync_chunk_internal(&storage, args, chunk2, &mut Default::default())
            .await
            .unwrap();
        assert_eq!(result2.inserts, 0);
        assert_eq!(result2.updates, 1); // basket updated
    }

    #[tokio::test]
    async fn test_process_sync_chunk_id_translation() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"a".repeat(66))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "b".repeat(66);
        storage.find_or_insert_user(&identity_key).await.unwrap();
        let now = Utc::now();

        let args = RequestSyncChunkArgs {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            identity_key: identity_key.clone(),
            since: None,
            max_rough_size: 100_000,
            max_items: 1000,
            offsets: vec![],
        };

        // Chunk with transaction and output - tests ID translation
        let chunk = SyncChunk {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            user_identity_key: identity_key.clone(),
            transactions: Some(vec![TableTransaction {
                transaction_id: 999, // Source ID
                user_id: 1,
                txid: Some("a".repeat(64)),
                status: TransactionStatus::Completed,
                reference: "test_ref".to_string(),
                description: "Test transaction".to_string(),
                satoshis: 10000,
                version: 1,
                lock_time: 0,
                raw_tx: Some(vec![1, 2, 3]),
                input_beef: None,
                is_outgoing: true,
                proof_txid: None,
                created_at: now,
                updated_at: now,
            }]),
            outputs: Some(vec![TableOutput {
                output_id: 888, // Source ID
                user_id: 1,
                transaction_id: 999, // References source transaction ID
                basket_id: None,
                txid: "a".repeat(64),
                vout: 0,
                satoshis: 5000,
                locking_script: Some(vec![0x76, 0xa9]),
                script_length: 25,
                script_offset: 0,
                output_type: "P2PKH".to_string(),
                provided_by: "you".to_string(),
                purpose: None,
                output_description: None,
                spent_by: None,
                sequence_number: None,
                spending_description: None,
                spendable: true,
                change: false,
                derivation_prefix: None,
                derivation_suffix: None,
                sender_identity_key: None,
                custom_instructions: None,
                created_at: now,
                updated_at: now,
            }]),
            ..Default::default()
        };

        let result = process_sync_chunk_internal(&storage, args, chunk, &mut Default::default())
            .await
            .unwrap();

        // The transaction and the output.
        assert_eq!(result.inserts, 2);

        // Verify output was created with correct local transaction_id
        let auth = AuthId::with_user_id(&identity_key, 1);
        let outputs = storage
            .find_outputs(
                &auth,
                FindOutputsArgs {
                    txid: Some("a".repeat(64)),
                    vout: Some(0),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        assert_eq!(outputs.len(), 1);
        // transaction_id should be 1 (local ID), not 999 (source ID)
        assert_eq!(outputs[0].transaction_id, 1);
    }

    #[tokio::test]
    async fn test_process_sync_chunk_output_resolves_parent_via_natural_key() {
        // Cross-session re-resolution: a parent transaction landed
        // locally during an earlier sync run, the current chunk's
        // `transactions` section does not re-deliver it, but the
        // chunk's `outputs` section references the same logical UTXO
        // with a remote (sender-local) FK that has no entry in the
        // current session's `transaction_id_map`.
        //
        // Pre-fix: `local_tx_id` resolved to `None`, the orchestrator
        // passed it through to `upsert_output`, and `upsert_output`
        // fell back to `output.transaction_id` — the sender's local
        // FK — and either wrote it into the row's `transaction_id`
        // column (silently corrupting the schema) or collided on
        // `UNIQUE(transaction_id, vout, user_id)` if a row already
        // existed at that FK.
        //
        // Post-fix: the orchestrator falls through to
        // `find_transaction_id_for_sync`, resolves the parent by
        // `(user_id, txid)`, and either passes the correct local FK
        // to `upsert_output` (which then SELECTs on the matching
        // UNIQUE key) or skips the output as orphan if the parent is
        // genuinely absent.
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"a".repeat(66))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "b".repeat(66);
        storage.find_or_insert_user(&identity_key).await.unwrap();
        let now = Utc::now();
        let later = now + chrono::Duration::seconds(10);
        let txid_hex = "a".repeat(64);

        let args = RequestSyncChunkArgs {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            identity_key: identity_key.clone(),
            since: None,
            max_rough_size: 100_000,
            max_items: 1000,
            offsets: vec![],
        };

        // First chunk: deliver the parent transaction together with its
        // output. After this, the local schema holds `transactions`
        // row with `transaction_id = 1` and `outputs` row with
        // `(user_id = 1, transaction_id = 1, vout = 0)`.
        let chunk1 = SyncChunk {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            user_identity_key: identity_key.clone(),
            transactions: Some(vec![TableTransaction {
                transaction_id: 999, // sender-local
                user_id: 1,
                txid: Some(txid_hex.clone()),
                status: TransactionStatus::Completed,
                reference: "test_ref".to_string(),
                description: "first chunk parent".to_string(),
                satoshis: 10_000,
                version: 1,
                lock_time: 0,
                raw_tx: Some(vec![1, 2, 3]),
                input_beef: None,
                is_outgoing: true,
                proof_txid: None,
                created_at: now,
                updated_at: now,
            }]),
            outputs: Some(vec![TableOutput {
                output_id: 888,
                user_id: 1,
                transaction_id: 999, // references sender-local parent
                basket_id: None,
                txid: txid_hex.clone(),
                vout: 0,
                satoshis: 5_000,
                locking_script: Some(vec![0x76, 0xa9]),
                script_length: 25,
                script_offset: 0,
                output_type: "P2PKH".to_string(),
                provided_by: "you".to_string(),
                purpose: None,
                output_description: None,
                spent_by: None,
                sequence_number: None,
                spending_description: None,
                spendable: true,
                change: false,
                derivation_prefix: None,
                derivation_suffix: None,
                sender_identity_key: None,
                custom_instructions: None,
                created_at: now,
                updated_at: now,
            }]),
            ..Default::default()
        };
        let result1 =
            process_sync_chunk_internal(&storage, args.clone(), chunk1, &mut Default::default())
                .await
                .unwrap();
        assert!(
            result1.inserts >= 2,
            "first chunk must insert at least the parent transaction and the output"
        );

        // Capture the local transaction_id assigned to the parent so
        // the post-state assertion can compare against it.
        let auth = AuthId::with_user_id(&identity_key, 1);
        let outputs_after_chunk1 = storage
            .find_outputs(
                &auth,
                FindOutputsArgs {
                    txid: Some(txid_hex.clone()),
                    vout: Some(0),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(outputs_after_chunk1.len(), 1);
        let local_parent_id = outputs_after_chunk1[0].transaction_id;

        // Second chunk: re-deliver the same logical output, but the
        // sender now uses a different remote FK (its own autoincrement
        // counter has moved on) AND the chunk's `transactions` section
        // does not re-deliver the parent — the parent is already
        // local from the prior session. This chunk's
        // `transaction_id_map` therefore has no entry for the output's
        // `transaction_id`.
        let chunk2 = SyncChunk {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            user_identity_key: identity_key.clone(),
            transactions: None, // parent already local; chunk does not re-deliver
            outputs: Some(vec![TableOutput {
                output_id: 888,
                user_id: 1,
                transaction_id: 12_345, // unrelated to local; not in map
                basket_id: None,
                txid: txid_hex.clone(),
                vout: 0,
                satoshis: 5_000,
                locking_script: Some(vec![0x76, 0xa9]),
                script_length: 25,
                script_offset: 0,
                output_type: "P2PKH".to_string(),
                provided_by: "you".to_string(),
                purpose: None,
                output_description: None,
                spent_by: None,
                sequence_number: None,
                spending_description: None,
                spendable: true,
                change: false,
                derivation_prefix: None,
                derivation_suffix: None,
                sender_identity_key: None,
                custom_instructions: None,
                created_at: now,
                updated_at: later, // newer to trigger UPDATE branch
            }]),
            ..Default::default()
        };

        // Pre-fix, this call would either error with the `rc=19`
        // UNIQUE constraint message or silently overwrite the row's
        // `transaction_id` column with the remote `12_345`. Post-fix,
        // it must succeed without disturbing the local FK.
        let result2 = process_sync_chunk_internal(&storage, args, chunk2, &mut Default::default())
            .await
            .expect("second chunk apply must not error on unmapped parent");

        assert!(
            result2.inserts == 0,
            "no new row must be inserted for the same logical output"
        );

        let outputs_after_chunk2 = storage
            .find_outputs(
                &auth,
                FindOutputsArgs {
                    txid: Some(txid_hex.clone()),
                    vout: Some(0),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            outputs_after_chunk2.len(),
            1,
            "no duplicate row must be created"
        );
        assert_eq!(
            outputs_after_chunk2[0].transaction_id, local_parent_id,
            "the row's transaction_id must remain the local FK; \
             pre-fix this column could be overwritten with the chunk's remote FK \
             (or trigger an `rc=19 UNIQUE constraint failed: outputs...` error \
             if a row already existed at the resulting key)"
        );
    }

    #[tokio::test]
    async fn test_sync_roundtrip() {
        // Create source storage with data
        let source = StorageSqlx::in_memory().await.unwrap();
        source
            .migrate("source-storage", &"a".repeat(66))
            .await
            .unwrap();
        source.make_available().await.unwrap();

        let identity_key = "b".repeat(66);
        let (user, _) = source.find_or_insert_user(&identity_key).await.unwrap();

        // Add a custom basket to source
        let now = Utc::now();
        sqlx::query(
            r#"
            INSERT INTO output_baskets (user_id, name, number_of_desired_utxos, minimum_desired_utxo_value, created_at, updated_at)
            VALUES (?, 'payments', 5, 1000, ?, ?)
            "#,
        )
        .bind(user.user_id)
        .bind(now)
        .bind(now)
        .execute(source.writer())
        .await
        .unwrap();

        // Get sync chunk from source
        let get_args = RequestSyncChunkArgs {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            identity_key: identity_key.clone(),
            since: None,
            max_rough_size: 100_000,
            max_items: 1000,
            offsets: make_test_offsets(),
        };

        let chunk = get_sync_chunk_internal(&source, get_args).await.unwrap();

        // Verify chunk has data
        assert!(chunk.user.is_some());
        assert!(chunk.output_baskets.as_ref().is_some_and(|b| b.len() >= 2)); // default + payments

        // Create destination storage
        let dest = StorageSqlx::in_memory().await.unwrap();
        dest.migrate("dest-storage", &"c".repeat(66)).await.unwrap();
        dest.make_available().await.unwrap();
        dest.find_or_insert_user(&identity_key).await.unwrap();

        // Process chunk on destination
        let process_args = RequestSyncChunkArgs {
            from_storage_identity_key: "a".repeat(66),
            to_storage_identity_key: "c".repeat(66),
            identity_key: identity_key.clone(),
            since: None,
            max_rough_size: 100_000,
            max_items: 1000,
            offsets: vec![],
        };

        let result =
            process_sync_chunk_internal(&dest, process_args, chunk, &mut Default::default())
                .await
                .unwrap();

        // The payments basket is new; the default one came with the user.
        assert_eq!((result.inserts, result.updates), (1, 1));

        // Verify destination has the data
        let dest_auth = AuthId::with_user_id(&identity_key, 1);
        let dest_baskets = dest
            .find_output_baskets(&dest_auth, FindOutputBasketsArgs::default())
            .await
            .unwrap();

        assert!(
            dest_baskets.iter().any(|b| b.name == "payments"),
            "payments basket not found in destination"
        );
    }
}
