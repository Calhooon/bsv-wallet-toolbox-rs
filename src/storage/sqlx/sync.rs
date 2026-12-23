//! Sync chunk operations for multi-storage synchronization.
//!
//! This module implements `get_sync_chunk` and `process_sync_chunk` methods
//! that enable synchronization of wallet data between storage providers.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Row, SqliteConnection};
use std::collections::HashMap;

use crate::error::{Error, Result};
use crate::storage::entities::*;
use crate::storage::traits::*;

use super::storage_sqlx::sequence_number_from_row;
use super::sync_spends::{merged, Held, Merged, Named};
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

    let mut write = storage.write_tx().await?;
    let (state, _) = super::storage_sqlx::find_or_insert_sync_state_on(
        &mut write,
        user.user_id,
        &args.from_storage_identity_key,
        "sync",
    )
    .await?;
    let mut ids = super::sync_map::ids_before(&state.sync_map, &args, sync_map)?;
    let elsewhere =
        super::sync_map::elsewhere(&mut write, user.user_id, state.sync_state_id).await?;
    elsewhere.add_closings(&mut ids.waits);
    let result = apply_chunk(&mut write, user.user_id, &checked, &mut ids).await?;
    elsewhere.settle(&mut write, &ids.waits).await?;
    let stored = super::sync_map::stored_after(
        ids.clone(),
        user.user_id,
        &args,
        &checked.chunk,
        result.done,
    )?;
    sqlx::query("UPDATE sync_states SET sync_map = ?, updated_at = ? WHERE sync_state_id = ?")
        .bind(stored)
        .bind(Utc::now())
        .bind(state.sync_state_id)
        .execute(&mut *write)
        .await?;
    super::storage_sqlx::commit(write).await?;
    *sync_map = ids.rows;
    Ok(result)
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
/// chunk's `updated_at` is newer than the stored one. A transaction and a
/// request are merged field by field ([`upsert_transaction`],
/// [`upsert_proven_tx_req`]).
async fn apply_chunk(
    conn: &mut SqliteConnection,
    user_id: i64,
    checked: &CheckedChunk,
    ids: &mut super::sync_map::Ids,
) -> Result<ProcessSyncChunkResult> {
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
    let sync_map = &mut ids.rows;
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
        ids.sender = Some(chunk_user.user_id);
        let merge_result = merge_user(&mut *conn, user_id, chunk_user).await?;
        if merge_result.updated {
            result.updates += 1;
        }
        update_max_updated_at(&mut result.max_updated_at, chunk_user.updated_at);
    }

    if chunk_is_empty {
        super::sync_spends::settle_waiting(&mut *conn, user_id, &mut ids.waits).await?;
        result.done = true;
        return Ok(result);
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
            if upsert_result.is_new {
                result.inserts += 1;
            } else {
                result.updates += 1;
            }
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
                if upsert_result.is_new {
                    result.inserts += 1;
                } else {
                    result.updates += 1;
                }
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
            if upsert_result.is_new {
                result.inserts += 1;
            } else {
                result.updates += 1;
            }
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
            if upsert_result.is_new {
                result.inserts += 1;
            } else {
                result.updates += 1;
            }
            update_max_updated_at(&mut result.max_updated_at, tag.updated_at);
        }
    }

    // Process transactions
    let mut brought: Vec<(i64, &TableTransaction)> = Vec::new();
    if let Some(transactions) = &chunk.transactions {
        let awaiting = super::sync_spends::by_spender(&ids.waits.awaited);
        for tx in transactions {
            let raw = tx.raw_tx.as_deref();
            let named = tx.proof_txid.is_some();
            let link = held_proof_link(&mut *conn, named, said_txid(tx), raw).await?;
            let (upsert_result, status) = upsert_transaction(&mut *conn, user_id, tx, link).await?;
            if tx.status == TransactionStatus::Failed {
                (ids.failed).insert(tx.transaction_id, upsert_result.local_id);
            } else {
                ids.failed.remove(&tx.transaction_id);
            }
            super::sync_spends::settle_named(
                &mut *conn,
                (tx.transaction_id, upsert_result.local_id),
                &status,
                &awaiting,
                &mut ids.waits,
            )
            .await?;
            brought.push((upsert_result.local_id, tx));
            remap(
                transaction_id_map,
                entity_names::TRANSACTION,
                tx.transaction_id,
                upsert_result.local_id,
            )?;
            if upsert_result.is_new {
                result.inserts += 1;
            } else {
                result.updates += 1;
            }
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
            let named = match output.spent_by {
                None => Named::Nobody,
                Some(id) => match transaction_id_map.get(&id).copied() {
                    None => Named::Unmapped(id),
                    Some(id) => Named::Here {
                        id,
                        failed: transaction_failed(&mut *conn, id).await?,
                    },
                },
            };
            let (upsert_result, spending) = upsert_output(
                &mut *conn,
                user_id,
                output,
                (tx_id, local_basket_id),
                named,
                &mut ids.waits,
            )
            .await?;
            super::sync_spends::keep_awaited(
                &mut ids.waits,
                upsert_result.local_id,
                spending,
                ids.failed.contains_key(&output.transaction_id),
            );
            remap(
                output_id_map,
                entity_names::OUTPUT,
                output.output_id,
                upsert_result.local_id,
            )?;
            if upsert_result.is_new {
                result.inserts += 1;
            } else {
                result.updates += 1;
            }
            update_max_updated_at(&mut result.max_updated_at, output.updated_at);
        }
    }

    // What the chunk's transactions spend, now that its coins are in.
    for (here, tx) in brought {
        super::sync_spends::settle_spends(&mut *conn, user_id, here, tx, &mut ids.waits).await?;
    }

    // Process tx label maps (need transaction and label ID translation)
    if let Some(maps) = &chunk.tx_label_maps {
        for map in maps {
            let local_tx_id = transaction_id_map.get(&map.transaction_id).copied();
            let local_label_id = label_id_map.get(&map.label_id).copied();
            if let (Some(tx_id), Some(label_id)) = (local_tx_id, local_label_id) {
                let upsert_result = upsert_tx_label_map(&mut *conn, map, tx_id, label_id).await?;
                if upsert_result.is_new {
                    result.inserts += 1;
                } else {
                    result.updates += 1;
                }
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
                if upsert_result.is_new {
                    result.inserts += 1;
                } else {
                    result.updates += 1;
                }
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
            if upsert_result.is_new {
                result.inserts += 1;
            } else {
                result.updates += 1;
            }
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
                if upsert_result.is_new {
                    result.inserts += 1;
                } else {
                    result.updates += 1;
                }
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
                if upsert_result.is_new {
                    result.inserts += 1;
                } else {
                    result.updates += 1;
                }
                update_max_updated_at(&mut result.max_updated_at, comm.updated_at);
            }
        }
    }

    // Process proven tx reqs last: `notify` names transactions by id.
    if let Some(reqs) = &chunk.proven_tx_reqs {
        for req in reqs {
            let raw = req.raw_tx.as_deref();
            let named = req.proven_tx_id.is_some();
            let link = held_proof_link(&mut *conn, named, Some(&req.txid), raw).await?;
            let history = super::sync_merge::mapped_history(&req.history, ids.sender, user_id);
            let upsert_result =
                upsert_proven_tx_req(&mut *conn, req, link, &history, transaction_id_map).await?;
            // The transaction's own row was judged before these bytes came,
            // in this chunk or an earlier one: requests are sent last.
            if link == ProofLink::Unprovable {
                sqlx::query(
                    "UPDATE transactions SET status = 'unproven', proven_tx_id = NULL WHERE user_id = ? AND txid = ? AND status = 'completed'",
                )
                .bind(user_id)
                .bind(&req.txid)
                .execute(&mut *conn)
                .await?;
            }
            if upsert_result.is_new {
                result.inserts += 1;
            } else {
                result.updates += 1;
            }
            update_max_updated_at(&mut result.max_updated_at, req.updated_at);
        }
    }

    Ok(result)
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

    let baskets = rows
        .iter()
        .map(|row| TableOutputBasket {
            basket_id: row.get("basket_id"),
            user_id: row.get("user_id"),
            name: row.get("name"),
            number_of_desired_utxos: row.get("number_of_desired_utxos"),
            minimum_desired_utxo_value: row.get("minimum_desired_utxo_value"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
        .collect();

    Ok(baskets)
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

/// The proofs the user's transactions are linked to, and no other's.
async fn fetch_proven_txs_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableProvenTx>> {
    let mut sql = String::from(
        r#"
        SELECT proven_tx_id, txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx,
               created_at, updated_at
        FROM proven_txs
        WHERE proven_tx_id IN (SELECT proven_tx_id FROM transactions WHERE user_id = ?)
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

    let proven_txs = rows
        .iter()
        .map(|row| TableProvenTx {
            proven_tx_id: row.get("proven_tx_id"),
            txid: row.get("txid"),
            height: row.get("height"),
            index: row.get("idx"),
            block_hash: sent_block_hash(row.get("block_hash")),
            merkle_root: row.get("merkle_root"),
            merkle_path: row.get("merkle_path"),
            raw_tx: row.get("raw_tx"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
        .collect();

    Ok(proven_txs)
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
        SELECT proven_tx_req_id, proven_tx_id, txid, status, attempts, history, notified,
               notify, batch, raw_tx, input_beef, created_at, updated_at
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

    let rows = query.fetch_all(storage.pool()).await?;

    let reqs = rows
        .iter()
        .map(|row| {
            let status_str: String = row.get("status");
            let status = super::request_words::read(&status_str);
            let notified_val: i32 = row.get("notified");

            TableProvenTxReq {
                proven_tx_req_id: row.get("proven_tx_req_id"),
                txid: row.get("txid"),
                status,
                attempts: row.get("attempts"),
                history: row.get("history"),
                notified: notified_val != 0,
                notify: row.try_get::<String, _>("notify").unwrap_or_default(),
                raw_tx: row.try_get("raw_tx").ok().flatten(),
                input_beef: row.try_get("input_beef").ok().flatten(),
                proven_tx_id: row.get("proven_tx_id"),
                batch: super::sync_merge::said(row.get("batch")),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            }
        })
        .collect();

    Ok(reqs)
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

    let labels = rows
        .iter()
        .map(|row| TableTxLabel {
            label_id: row.get("tx_label_id"),
            user_id: row.get("user_id"),
            label: row.get("label"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
        .collect();

    Ok(labels)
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

    let tags = rows
        .iter()
        .map(|row| TableOutputTag {
            tag_id: row.get("output_tag_id"),
            user_id: row.get("user_id"),
            tag: row.get("tag"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
        .collect();

    Ok(tags)
}

async fn fetch_transactions_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableTransaction>> {
    let mut sql = String::from(
        r#"
        SELECT t.transaction_id, t.user_id, t.txid, t.status, t.reference, t.description,
               t.satoshis, t.version, t.lock_time, t.raw_tx, t.input_beef, t.is_outgoing,
               p.txid AS proof_txid, t.created_at, t.updated_at
        FROM transactions t
        LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id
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

    let rows = query.fetch_all(storage.pool()).await?;

    let transactions = rows
        .iter()
        .map(|row| {
            let status_str: String = row.get("status");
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

            TableTransaction {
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
                // The link is this store's own row id; it travels as the
                // proof's txid, by which any store finds its own row.
                proof_txid: row.get("proof_txid"),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            }
        })
        .collect();

    Ok(transactions)
}

async fn fetch_outputs_for_sync(
    storage: &StorageSqlx,
    user_id: i64,
    since: Option<DateTime<Utc>>,
    offset: u32,
    limit: u32,
) -> Result<Vec<TableOutput>> {
    let mut sql = String::from(
        r#"
        SELECT output_id, user_id, transaction_id, basket_id, txid, vout, satoshis,
               locking_script, script_length, script_offset, type, provided_by, purpose, spendable, change,
               derivation_prefix, derivation_suffix, sender_identity_key, custom_instructions,
               output_description, spent_by, sequence_number, spending_description,
               created_at, updated_at
        FROM outputs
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

    let outputs = rows
        .iter()
        .map(|row| {
            Ok(TableOutput {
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
                provided_by: row.get("provided_by"),
                purpose: row.get("purpose"),
                output_description: row.get("output_description"),
                spent_by: row.get("spent_by"),
                sequence_number: sequence_number_from_row(row)?,
                spending_description: row.get("spending_description"),
                spendable: row.get("spendable"),
                change: row.get("change"),
                derivation_prefix: row.get("derivation_prefix"),
                derivation_suffix: row.get("derivation_suffix"),
                sender_identity_key: row.get("sender_identity_key"),
                custom_instructions: row.get("custom_instructions"),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            })
        })
        .collect::<std::result::Result<Vec<_>, sqlx::Error>>()?;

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

    let maps = rows
        .iter()
        .map(|row| TableTxLabelMap {
            tx_label_map_id: row.get("tx_label_map_id"),
            transaction_id: row.get("transaction_id"),
            label_id: row.get("tx_label_id"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
        .collect();

    Ok(maps)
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

    let maps = rows
        .iter()
        .map(|row| TableOutputTagMap {
            output_tag_map_id: row.get("output_tag_map_id"),
            output_id: row.get("output_id"),
            tag_id: row.get("output_tag_id"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
        .collect();

    Ok(maps)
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

    let certs = rows
        .iter()
        .map(|row| TableCertificate {
            certificate_id: row.get("certificate_id"),
            user_id: row.get("user_id"),
            cert_type: row.get("type"),
            serial_number: row.get("serial_number"),
            certifier: row.get("certifier"),
            subject: row.get("subject"),
            verifier: row.get("verifier"),
            revocation_outpoint: row.get("revocation_outpoint"),
            signature: row.get("signature"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
        .collect();

    Ok(certs)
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

    let fields = rows
        .iter()
        .map(|row| TableCertificateField {
            certificate_field_id: row.get("certificate_field_id"),
            certificate_id: row.get("certificate_id"),
            user_id: row.get("user_id"),
            field_name: row.get("field_name"),
            field_value: row.get("field_value"),
            master_key: row.get("master_key"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
        .collect();

    Ok(fields)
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
        FROM commissions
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

    let commissions = rows
        .iter()
        .map(|row| TableCommission {
            commission_id: row.get("commission_id"),
            user_id: row.get("user_id"),
            transaction_id: row.get("transaction_id"),
            satoshis: row.get("satoshis"),
            payer_locking_script: row.get("locking_script"),
            key_offset: row.get("key_offset"),
            is_redeemed: row.get("is_redeemed"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
        .collect();

    Ok(commissions)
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
        let local_id: i64 = row.get("basket_id");
        let local_updated: DateTime<Utc> = row.get("updated_at");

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
#[derive(Clone, Copy, PartialEq)]
enum ProofLink {
    /// The local id of the proof row of the row's txid this store holds, or
    /// none where the row named none.
    Held(Option<i64>),
    /// The row names a proof row and none of its txid is held (the door
    /// refused it, or it was never sent).
    NotHeld,
    /// The transaction is exactly 64 bytes long, which no path proves
    /// (BRC-237, `crate::proof_leaf`), by the row's own bytes or by the copy
    /// this store holds, whichever hash to its txid.
    Unprovable,
}

impl ProofLink {
    /// The link to write.
    fn id(self) -> Option<i64> {
        match self {
            ProofLink::Held(id) => id,
            ProofLink::NotHeld | ProofLink::Unprovable => None,
        }
    }

    /// May a new row be written with a word that says completed?
    fn may_complete(self) -> bool {
        matches!(self, ProofLink::Held(_))
    }
}

/// The link a synced transaction or request of `txid` and bytes `raw_tx`
/// takes here, `named` when the peer's row names a proof row. The peer's id
/// is its own store's; the row is found here by its txid, whichever chunk or
/// session brought it.
async fn held_proof_link(
    conn: &mut SqliteConnection,
    named: bool,
    txid: Option<&str>,
    raw_tx: Option<&[u8]>,
) -> Result<ProofLink> {
    if let Some(txid) = txid {
        let copy = super::storage_sqlx::hashing_copy_on(&mut *conn, txid, raw_tx).await?;
        if copy.is_some_and(|copy| !crate::proof_leaf::path_can_prove(&copy.raw_tx)) {
            return Ok(ProofLink::Unprovable);
        }
    }
    if raw_tx.is_some_and(|raw| !crate::proof_leaf::path_can_prove(raw)) {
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

/// Writes a synced proof row [`check_chunk`] found to prove its own bytes.
/// The chain's answer for the root is not asked here: a row stored by sync
/// carries no root-check record and is checked by the stored-proof read
/// check when it is used (`proof_root_checks`). A held proof whose root this
/// store has checked is not written over.
async fn upsert_proven_tx(
    conn: &mut SqliteConnection,
    ptx: &TableProvenTx,
) -> Result<UpsertResult> {
    // Check if exists by txid
    let existing = sqlx::query(
        r#"
        SELECT proven_tx_id, updated_at FROM proven_txs
        WHERE txid = ?
        "#,
    )
    .bind(&ptx.txid)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = existing {
        let local_id: i64 = row.get("proven_tx_id");
        let local_updated: DateTime<Utc> = row.get("updated_at");

        // Update if chunk is newer
        if ptx.updated_at > local_updated
            && !(proof_row_of(&mut *conn, local_id).await?).is_some_and(|(_, checked)| checked)
        {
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

        Ok(UpsertResult {
            local_id: result.last_insert_rowid(),
            is_new: true,
        })
    }
}

/// Writes a synced request, `history` its notes with this store's user
/// numbers.
///
/// A held request is merged as the reference's
/// `EntityProvenTxReq.mergeExisting` merges it, whichever row is newer: its
/// status, attempts, proof link and bytes are this store's own account of
/// the transaction and stay; the notes and the notify ids are united. The
/// newer row's batch stands, or the one row's that names one: a request
/// posted again in another group send has a new batch (the reference refuses
/// the chunk).
async fn upsert_proven_tx_req(
    conn: &mut SqliteConnection,
    req: &TableProvenTxReq,
    link: ProofLink,
    history: &str,
    transactions: &HashMap<i64, i64>,
) -> Result<UpsertResult> {
    use super::sync_merge::{mapped_notify_ids, merged_history, notify_ids, notify_naming, said};
    let existing = sqlx::query(
        r#"
        SELECT proven_tx_req_id, history, notify, notified, batch, updated_at
        FROM proven_tx_reqs WHERE txid = ?
        "#,
    )
    .bind(&req.txid)
    .fetch_optional(&mut *conn)
    .await?;
    let batch = said(req.batch.clone());
    let named = mapped_notify_ids(&req.notify, transactions);
    // Naming a transaction to notify makes the request one to notify again.
    let names_some = named.as_ref().is_some_and(|ids| !ids.is_empty());

    if let Some(row) = existing {
        let local_id: i64 = row.get("proven_tx_req_id");
        let local_updated: DateTime<Utc> = row.get("updated_at");
        let mut notify: String = row.get("notify");
        let notified: bool = row.get("notified");
        let held_batch = said(row.get("batch"));
        let batch = if req.updated_at > local_updated {
            batch.or(held_batch)
        } else {
            held_batch.or(batch)
        };
        if let Some(mut ids) = named.filter(|_| names_some) {
            ids.extend(notify_ids(&notify));
            notify = notify_naming(&notify, &ids);
        }
        sqlx::query(
            r#"
            UPDATE proven_tx_reqs
            SET history = ?, notify = ?, notified = ?, batch = ?, updated_at = ?
            WHERE proven_tx_req_id = ?
            "#,
        )
        .bind(merged_history(row.get("history"), history))
        .bind(notify)
        .bind(notified && !names_some)
        .bind(batch)
        .bind(req.updated_at.max(local_updated))
        .bind(local_id)
        .execute(&mut *conn)
        .await?;

        Ok(UpsertResult {
            local_id,
            is_new: false,
        })
    } else {
        let status = match req.status {
            ProvenTxReqStatus::Completed if !link.may_complete() => ProvenTxReqStatus::Unmined,
            status => status,
        };
        let notify = match named {
            Some(ids) => notify_naming(&req.notify, &ids),
            None => req.notify.clone(),
        };
        // raw_tx is NOT NULL: a request that carries none is stored with
        // empty bytes.
        let result = sqlx::query(
            r#"
            INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, raw_tx, input_beef, proven_tx_id, batch, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&req.txid)
        .bind(super::request_words::stored(status))
        .bind(req.attempts)
        .bind(history)
        .bind(req.notified && !names_some)
        .bind(notify)
        .bind(req.raw_tx.clone().unwrap_or_default())
        .bind(&req.input_beef)
        .bind(link.id())
        .bind(batch)
        .bind(req.created_at)
        .bind(req.updated_at)
        .execute(&mut *conn)
        .await?;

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
        let local_id: i64 = row.get("tx_label_id");
        let local_updated: DateTime<Utc> = row.get("updated_at");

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
        let local_id: i64 = row.get("output_tag_id");
        let local_updated: DateTime<Utc> = row.get("updated_at");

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

/// The txid of the proof row `proven_tx_id`, and whether this store has
/// checked its root against its own headers (`proof_root_checks`).
async fn proof_row_of(
    conn: &mut SqliteConnection,
    proven_tx_id: i64,
) -> Result<Option<(String, bool)>> {
    let row: Option<(String, Vec<u8>)> =
        sqlx::query_as("SELECT txid, merkle_path FROM proven_txs WHERE proven_tx_id = ?")
            .bind(proven_tx_id)
            .fetch_optional(&mut *conn)
            .await?;
    let Some((txid, path)) = row else {
        return Ok(None);
    };
    let checked = match bsv_rs::transaction::MerklePath::from_binary(&path) {
        Ok(path) => {
            super::proof_root_checks::stored_proof_checked_on(&mut *conn, &txid, &path).await?
        }
        Err(_) => false,
    };
    Ok(Some((txid, checked)))
}

/// The txid a synced transaction names. An empty one is none: a sender may
/// write a transaction not signed yet so.
fn said_txid(tx: &TableTransaction) -> Option<&str> {
    tx.txid.as_deref().filter(|txid| !txid.is_empty())
}

/// The row of `tx` this store holds, as the reference's
/// `EntityTransaction.mergeFind` finds it: by the user and the txid, which
/// every store knows the transaction by, then by the reference, which the
/// store that first held it gave it, for a row that has not learned its
/// txid. Of two held rows of one txid, the one of the reference, else the
/// first.
async fn held_transaction(
    conn: &mut SqliteConnection,
    user_id: i64,
    tx: &TableTransaction,
) -> Result<Option<sqlx::sqlite::SqliteRow>> {
    if let Some(txid) = said_txid(tx) {
        let held = sqlx::query(
            "SELECT transaction_id, updated_at, proven_tx_id, status, txid FROM transactions \
             WHERE user_id = ? AND txid = ? ORDER BY reference = ? DESC, transaction_id LIMIT 1",
        )
        .bind(user_id)
        .bind(txid)
        .bind(&tx.reference)
        .fetch_optional(&mut *conn)
        .await?;
        if held.is_some() {
            return Ok(held);
        }
    }
    Ok(sqlx::query(
        "SELECT transaction_id, updated_at, proven_tx_id, status, txid FROM transactions \
         WHERE user_id = ? AND reference = ?",
    )
    .bind(user_id)
    .bind(&tx.reference)
    .fetch_optional(&mut *conn)
    .await?)
}

/// Writes a synced transaction, `link` its proof here; the status its row
/// reads after.
///
/// A held transaction is merged as the reference's
/// `EntityTransaction.mergeExisting` merges it: a newer row brings its
/// fields (never the reference: the held one stands); an older one that links a proof where the
/// held row links none brings that link and the bytes the held row lacks,
/// never a status ([`super::sync_merge::merged_status`]). What this store
/// has proved stands against both:
///
/// - `completed` is written only beside a proof whose root this store has
///   checked; without one the held status stays, and the status review
///   completes the row once it has checked the proof;
/// - a row held `completed` on such a proof stays `completed` on that link,
///   and a row of the same reference and another txid, which is another
///   transaction, changes nothing of it; held `completed` on no such proof,
///   the row takes the newer one's txid and is `unproven` where that one
///   reads `completed`;
/// - a row that brings no link leaves the held link to the proof of its
///   txid, and one that brings no bytes leaves the bytes held of its txid.
///
/// A transaction no path proves ([`ProofLink::Unprovable`]) is never written
/// `completed`, and keeps no link.
async fn upsert_transaction(
    conn: &mut SqliteConnection,
    user_id: i64,
    tx: &TableTransaction,
    link: ProofLink,
) -> Result<(UpsertResult, String)> {
    let existing = held_transaction(&mut *conn, user_id, tx).await?;
    let said_txid = said_txid(tx);

    if let Some(row) = existing {
        let local_id: i64 = row.get("transaction_id");
        let local_updated: DateTime<Utc> = row.get("updated_at");
        let held_link: Option<i64> = row.get("proven_tx_id");
        let held_txid: Option<String> = row.get("txid");
        let held_status: String = row.get("status");
        let completed = TransactionStatus::Completed.as_str();
        let merged = UpsertResult {
            local_id,
            is_new: false,
        };

        let same_txid = said_txid.is_some() && said_txid == held_txid.as_deref();
        let held_proof = match held_link {
            Some(id) => proof_row_of(&mut *conn, id).await?,
            None => None,
        };
        let proved_here = held_status == completed
            && held_proof
                .as_ref()
                .is_some_and(|(txid, checked)| *checked && held_txid.as_ref() == Some(txid));
        if proved_here && !same_txid {
            return Ok((merged, held_status));
        }
        let held_link_is_of_the_row = held_proof
            .as_ref()
            .is_some_and(|(txid, _)| said_txid == Some(txid));
        let kept_link = match link {
            _ if proved_here => held_link,
            ProofLink::Unprovable => None,
            ProofLink::Held(Some(id)) => Some(id),
            _ => held_link.filter(|_| held_link_is_of_the_row),
        };
        let checked = match kept_link {
            Some(id) if Some(id) == held_link => held_proof.is_some_and(|(_, checked)| checked),
            Some(id) => (proof_row_of(&mut *conn, id).await?).is_some_and(|(_, checked)| checked),
            None => false,
        };
        let newer = tx.updated_at > local_updated;
        let status =
            super::sync_merge::merged_status(&held_status, tx.status.as_str(), newer, checked);
        let status = match link {
            ProofLink::Unprovable if status == completed => TransactionStatus::Unproven.as_str(),
            // The held `completed` was of the held txid, not of this one.
            _ if newer && !same_txid && status == completed && !checked => {
                TransactionStatus::Unproven.as_str()
            }
            _ => status,
        };

        if newer {
            sqlx::query(
                r#"
                UPDATE transactions
                SET txid = ?1, status = ?2, description = ?3,
                    satoshis = ?4, version = ?5, lock_time = ?6,
                    raw_tx = COALESCE(?7, CASE WHEN ?8 THEN raw_tx END),
                    input_beef = COALESCE(?9, CASE WHEN ?8 THEN input_beef END),
                    is_outgoing = ?10, proven_tx_id = ?11, updated_at = ?12
                WHERE transaction_id = ?13
                "#,
            )
            .bind(said_txid)
            .bind(status)
            .bind(&tx.description)
            .bind(tx.satoshis)
            .bind(tx.version)
            .bind(tx.lock_time)
            .bind(tx.raw_tx.as_ref().filter(|raw| !raw.is_empty()))
            .bind(same_txid)
            .bind(tx.input_beef.as_ref().filter(|beef| !beef.is_empty()))
            .bind(tx.is_outgoing)
            .bind(kept_link)
            .bind(tx.updated_at)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
        } else if link.id().is_some() && held_link.is_none() && same_txid {
            sqlx::query(
                r#"
                UPDATE transactions
                SET proven_tx_id = ?,
                    raw_tx = COALESCE(raw_tx, ?), input_beef = COALESCE(input_beef, ?)
                WHERE transaction_id = ?
                "#,
            )
            .bind(link.id())
            .bind(&tx.raw_tx)
            .bind(&tx.input_beef)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
        }

        let status = if newer { status } else { &held_status };
        Ok((merged, status.to_string()))
    } else {
        // A new row says `completed` only where its proof can be held here.
        let status = match tx.status {
            TransactionStatus::Completed if !link.may_complete() => TransactionStatus::Unproven,
            status => status,
        };
        let result = sqlx::query(
            r#"
            INSERT INTO transactions (user_id, txid, status, reference, description, satoshis, version, lock_time, raw_tx, input_beef, is_outgoing, proven_tx_id, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(said_txid)
        .bind(status.as_str())
        .bind(&tx.reference)
        .bind(&tx.description)
        .bind(tx.satoshis)
        .bind(tx.version)
        .bind(tx.lock_time)
        .bind(&tx.raw_tx)
        .bind(&tx.input_beef)
        .bind(tx.is_outgoing)
        .bind(link.id())
        .bind(tx.created_at)
        .bind(tx.updated_at)
        .execute(&mut *conn)
        .await?;

        let new = UpsertResult {
            local_id: result.last_insert_rowid(),
            is_new: true,
        };
        Ok((new, status.as_str().to_string()))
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
/// Returns `None` only when the parent is genuinely absent locally, or the
/// output names no txid (an empty one);
/// the orchestrator then treats the output as orphan and skips it,
/// consistent with the skip-on-missing-parent pattern already used by
/// `tx_label_maps`, `output_tag_maps`, `commissions`, and
/// `certificate_fields`.
async fn find_transaction_id_for_sync(
    conn: &mut SqliteConnection,
    user_id: i64,
    txid: &str,
) -> Result<Option<i64>> {
    if txid.is_empty() {
        return Ok(None);
    }
    let row = sqlx::query(
        r#"
        SELECT transaction_id FROM transactions
        WHERE user_id = ? AND txid = ?
        ORDER BY transaction_id
        LIMIT 1
        "#,
    )
    .bind(user_id)
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|r| r.get::<i64, _>("transaction_id")))
}

/// Does this store's transaction `id` read `failed`?
async fn transaction_failed(conn: &mut SqliteConnection, id: i64) -> Result<bool> {
    let failed: Option<bool> =
        sqlx::query_scalar("SELECT status = 'failed' FROM transactions WHERE transaction_id = ?")
            .bind(id)
            .fetch_optional(&mut *conn)
            .await?;
    Ok(failed.unwrap_or(false))
}

/// Writes a synced output of this store's transaction `tx_id`, `named` the
/// spender its row names; the coin's spending after
/// ([`super::sync_spends::merged`]).
async fn upsert_output(
    conn: &mut SqliteConnection,
    user_id: i64,
    output: &TableOutput,
    (tx_id, local_basket_id): (i64, Option<i64>),
    named: Named,
    waits: &mut super::sync_spends::Waits,
) -> Result<(UpsertResult, Merged)> {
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
        SELECT o.output_id, o.updated_at, o.spendable, o.spent_by,
               COALESCE(t.status <> 'failed', 0) AS spent
        FROM outputs o LEFT JOIN transactions t ON t.transaction_id = o.spent_by
        WHERE o.user_id = ? AND o.transaction_id = ? AND o.vout = ?
        "#,
    )
    .bind(user_id)
    .bind(tx_id)
    .bind(output.vout)
    .fetch_optional(&mut *conn)
    .await?;

    if let Some(row) = existing {
        let local_id: i64 = row.get("output_id");
        let local_updated: DateTime<Utc> = row.get("updated_at");

        let held = Held {
            spendable: row.get("spendable"),
            spent_by: row.get("spent_by"),
            spent: row.get("spent"),
        };
        // A coin whose spender failed since the sender's row was stored takes
        // that row again: the row offers it.
        let reopens = output.updated_at == local_updated
            && output.spendable
            && held.spent_by.is_some()
            && !held.spendable
            && !held.spent;
        // One closed by a row older than this store's opens for a row newer
        // than that one, though this store's own is newer still.
        let follows = matches!(named, Named::Nobody)
            && output.spendable
            && !held.spendable
            && !held.spent
            && waits.follows_closing(local_id, local_updated, output.updated_at)
            && !super::sync_spends::spent_by_a_live_one(conn, local_id, waits).await?;
        let newer = output.updated_at > local_updated;
        let spending = merged(
            Some(held),
            newer || reopens || follows,
            output.spendable,
            named,
        );

        // Update if chunk is newer. EntityOutput.mergeExisting (ts-stack
        // edf6e03, :340-357) assigns these columns and no others: it leaves
        // transaction_id (the match key), satoshis, derivation_prefix,
        // derivation_suffix and sequence_number as stored (#276, #298). A
        // store that sends no `purpose`, or `''`, says nothing of it, nor of
        // `provided_by`: both stay, so a received coin is still one.
        let purpose = super::sync_merge::said(output.purpose.clone());
        if newer {
            sqlx::query(
                r#"
                UPDATE outputs
                SET basket_id = ?, locking_script = ?,
                    script_length = ?, script_offset = ?, type = ?, spendable = ?, change = ?,
                    sender_identity_key = ?, custom_instructions = ?,
                    provided_by = COALESCE(?, provided_by), purpose = COALESCE(?, purpose),
                    output_description = ?, spent_by = ?, spending_description = ?,
                    updated_at = ?
                WHERE output_id = ?
                "#,
            )
            .bind(local_basket_id)
            .bind(&output.locking_script)
            .bind(output.script_length)
            .bind(output.script_offset)
            .bind(&output.output_type)
            .bind(spending.spendable)
            .bind(output.change)
            .bind(&output.sender_identity_key)
            .bind(&output.custom_instructions)
            .bind(purpose.as_ref().map(|_| &output.provided_by))
            .bind(&purpose)
            .bind(&output.output_description)
            .bind(spending.spent_by)
            .bind(&output.spending_description)
            .bind(output.updated_at)
            .bind(local_id)
            .execute(&mut *conn)
            .await?;
        } else if (spending.spendable, spending.spent_by) != (held.spendable, held.spent_by) {
            sqlx::query("UPDATE outputs SET spendable = ?, spent_by = ? WHERE output_id = ?")
                .bind(spending.spendable)
                .bind(spending.spent_by)
                .bind(local_id)
                .execute(&mut *conn)
                .await?;
            if !spending.spendable {
                waits.close(local_id, local_updated, output.updated_at, held.spendable);
            }
        }
        if newer || (spending.spendable && !held.spendable) {
            waits.reopen(local_id);
        }

        let merged = UpsertResult {
            local_id,
            is_new: false,
        };
        Ok((merged, spending))
    } else {
        let spending = merged(None, true, output.spendable, named);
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
        .bind(spending.spendable)
        .bind(output.change)
        .bind(&output.derivation_prefix)
        .bind(&output.derivation_suffix)
        .bind(&output.sender_identity_key)
        .bind(&output.custom_instructions)
        .bind(&output.provided_by)
        .bind(output.purpose.as_deref().unwrap_or(""))
        .bind(&output.output_description)
        .bind(spending.spent_by)
        .bind(output.sequence_number)
        .bind(&output.spending_description)
        .bind(output.created_at)
        .bind(output.updated_at)
        .execute(&mut *conn)
        .await?;

        let new = UpsertResult {
            local_id: result.last_insert_rowid(),
            is_new: true,
        };
        Ok((new, spending))
    }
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
        let local_id: i64 = row.get("tx_label_map_id");
        let local_updated: DateTime<Utc> = row.get("updated_at");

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
        let local_id: i64 = row.get("output_tag_map_id");
        let local_updated: DateTime<Utc> = row.get("updated_at");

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
        let local_id: i64 = row.get("certificate_id");
        let local_updated: DateTime<Utc> = row.get("updated_at");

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
        let local_id: i64 = row.get("certificate_field_id");
        let local_updated: DateTime<Utc> = row.get("updated_at");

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
        let local_id: i64 = row.get("commission_id");
        let local_updated: DateTime<Utc> = row.get("updated_at");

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
