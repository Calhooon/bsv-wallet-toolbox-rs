use super::super::recovery_records::record_inputs_on;
use super::super::several::holds_several_users_on;
use super::super::storage_sqlx::{
    bump_leaf_index, commit, store_validated_proof_on, StoreProofOutcome, ValidatedProofRow,
};
use super::beef_graph::prune_beef_to_roots;
use super::beef_storage::BeefTxData;
use super::beef_storage::Whose;
use super::beef_walk::beef_walk_for;
use super::proof_asks::Turn;
use super::StorageSqlx;
use crate::error::Result;
use crate::services::broadcast_memory::{BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_SEEN};
use crate::services::traits::{BlockHeader, WalletServices};
use crate::storage::traits::WalletStorageReader;
use bsv_rs::transaction::{Beef, ChainTracker, MerklePath};
use chrono::Utc;
use sqlx::sqlite::{SqliteConnection, SqlitePool};
use std::collections::HashSet;
use tokio::time::Instant;

/// Do not ask the chain for a proof of a transaction this wallet only just
/// recorded. Mining is monotonic along a chain (an ancestor is older than
/// its descendant), so skipping a young ancestor costs nothing: if it were
/// mined, the next hop back is mined too and answers there instead.
pub(super) const MIN_AGE_FOR_PROOF_LOOKUP_SECS: i64 = 90;

/// Seconds since this wallet first recorded the transaction, if it knows it.
pub(super) async fn local_record_age_secs(conn: &mut SqliteConnection, txid: &str) -> Option<i64> {
    let row: Option<(chrono::DateTime<Utc>,)> = sqlx::query_as(
        r#"
        SELECT created_at FROM transactions WHERE txid = ?
        UNION ALL
        SELECT created_at FROM proven_tx_reqs WHERE txid = ?
        ORDER BY created_at ASC
        LIMIT 1
        "#,
    )
    .bind(txid)
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await
    .ok()
    .flatten();

    row.map(|(created,)| (Utc::now() - created).num_seconds())
}

/// Asks services for a transaction's merkle path and records it.
///
/// A BEEF only ever gets smaller by acquiring bumps and proofs. The broadcast
/// rebuild (`rebuild_beef_for_broadcast`) asks; `create_action` does not
/// (bsv-wallet-cli #44: its door is one step and awaits no service; the
/// monitor's backstop fetches proofs). This is the same fall-through the
/// TypeScript builder takes when storage cannot prove a transaction, and it
/// records the result so the cost is paid once per ancestor rather than on
/// every rebuild.
///
/// The providers and the tracker are asked with no lock held; the store is
/// then one `BEGIN IMMEDIATE` transaction on the writer (the walk runs on a
/// reader and never holds the writer). [`StorageSqlx::ingest_merkle_proof`]
/// does the same and is the path every other proof source uses; this is its
/// twin through the SAME store funnel (`store_validated_proof_on`: the proof LAG
/// gate read on this connection, replace-on-differ, the no-raw guard). A proof
/// the gate DEFERS (the header has not aged one cycle) is not stored and the
/// walk continues raw, exactly as before the fetch existed.
///
/// For an ancestor the store holds the bytes of, the walk gives a `turn`: the
/// providers and the tracker are asked until its deadline and no longer, an
/// ask still waiting its turn at a provider's gate is dropped unsent, and one
/// asked within the interval is not asked again (`ProofAsks`). One the walk's
/// time or budget did not reach is not asked about within the interval
/// either, and is among the first after it.
/// The store's write is outside the deadline, so a checked proof is kept.
///
/// Returns the BUMP bytes only when the proof validated and was stored.
pub(super) async fn fetch_held_ancestors_proof(
    storage: &StorageSqlx,
    txid: &str,
    turn: Turn,
) -> Option<Vec<u8>> {
    fetch_and_store_merkle_path(storage, txid, Some(turn)).await
}

/// [`fetch_held_ancestors_proof`], with no `turn` for an ancestor just
/// fetched from the network: without its proof the walk would go on to fetch
/// its parents, and theirs.
async fn fetch_and_store_merkle_path(
    storage: &StorageSqlx,
    txid: &str,
    turn: Option<Turn>,
) -> Option<Vec<u8>> {
    // No tracker, no proof (P0-1): a path nobody can check is never stored,
    // so there is nothing to ask the providers for.
    let Some(tracker) = storage.get_chain_tracker().await else {
        tracing::error!(
            txid = %txid,
            marker = "proof_refused_no_chain_tracker",
            "beef walk: no ChainTracker is wired, so a fetched proof could not be checked; none is fetched or stored and the raw-tx leg is walked"
        );
        return None;
    };
    let services = storage.get_services().ok()?;

    let ask = ask_for_checked_proof(services.as_ref(), tracker.as_ref(), txid);
    let proof = match turn {
        None => ask.await,
        Some(turn) => {
            let asks = storage.proof_asks();
            if !asks.take(txid, turn.began) || Instant::now() >= turn.deadline {
                return None;
            }
            let answer = tokio::time::timeout_at(turn.deadline, ask).await;
            // Cut short after a part of the walk's time, it may never have
            // left the gate and waits on. With the whole of that time it had
            // its turn: a slow provider does not keep it before the others.
            if answer.is_ok() || turn.first {
                asks.asked(txid);
            }
            answer.ok().flatten()
        }
    }?;
    let CheckedAnswer {
        bytes,
        header,
        bump,
        computed_root,
    } = proof;

    let mut wtx = match storage.write_tx().await {
        Ok(wtx) => wtx,
        Err(e) => {
            tracing::debug!(txid = %txid, error = %e, "could not open the write transaction for the proof");
            return None;
        }
    };
    let stored = match store_validated_proof_on(
        &mut wtx,
        &ValidatedProofRow {
            txid,
            block_height: header.height,
            checked_root: &computed_root.to_string(),
            block_hash: &header.hash,
            merkle_root: &header.merkle_root,
            merkle_path: &bytes,
            idx: bump_leaf_index(&bump, txid),
            raw_tx: None,
        },
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(e) => {
            tracing::debug!(txid = %txid, error = %e, "could not record proven tx");
            return None;
        }
    };
    let proven_tx_id = match stored {
        StoreProofOutcome::Stored { proven_tx_id, .. }
        | StoreProofOutcome::Unchanged { proven_tx_id } => proven_tx_id,
        StoreProofOutcome::Deferred {
            block_height,
            processed_height,
        } => {
            tracing::debug!(
                txid = %txid,
                block_height,
                processed_height,
                marker = "proof_deferred_above_processed_height",
                "beef walk: the fetched proof is above the proof gate; not stored, the raw-tx leg is walked"
            );
            return None;
        }
        StoreProofOutcome::NoRawTx | StoreProofOutcome::ProvesNothing => {
            tracing::debug!(txid = %txid, "beef walk: no raw bytes in storage for the proof; not stored");
            return None;
        }
    };
    let now = Utc::now();

    // A proven transaction is completed by definition. Same two updates
    // ingest_merkle_proof makes, so a later monitor pass finds nothing to do.
    // Each runs in this one write: an error, or a stored row whose own path
    // is not the one checked, rolls the whole write back (the proof is not
    // stored) and the walk continues raw, as on any failed write here.
    if let Err(e) = complete_fetched_proof(&mut wtx, txid, proven_tx_id, now).await {
        tracing::warn!(
            txid = %txid,
            error = %e,
            marker = "fetched_proof_completion_failed",
            "beef walk: the fetched proof's completion failed; nothing stored, the raw-tx leg is walked"
        );
        drop(wtx);
        return None;
    }

    if let Err(e) = wtx.commit().await {
        tracing::debug!(txid = %txid, error = %e, "could not commit the proven tx");
        return None;
    }

    storage.proof_asks().answered(txid);
    tracing::info!(
        txid = %txid,
        height = header.height,
        "recorded merkle proof during BEEF assembly, the ancestor chain terminates here"
    );

    Some(bytes)
}

/// A provider's proof whose root the tracker confirmed.
struct CheckedAnswer {
    bytes: Vec<u8>,
    header: BlockHeader,
    bump: MerklePath,
    computed_root: bsv_rs::transaction::MerkleHash,
}

/// Ask the providers for `txid`'s merkle path, and the tracker for its root.
async fn ask_for_checked_proof(
    services: &dyn WalletServices,
    tracker: &dyn ChainTracker,
    txid: &str,
) -> Option<CheckedAnswer> {
    let result = match services.get_merkle_path(txid, false).await {
        Ok(r) => r,
        Err(e) => {
            tracing::debug!(txid = %txid, error = %e, "merkle path lookup failed");
            return None;
        }
    };

    let bytes = hex::decode(result.merkle_path.as_deref()?).ok()?;
    let header = result.header?;

    let bump = match MerklePath::from_binary(&bytes) {
        Ok(b) => b,
        Err(e) => {
            tracing::debug!(txid = %txid, error = %e, "merkle path did not parse");
            return None;
        }
    };
    let computed_root = match bsv_rs::Txid::from_hex(txid).and_then(|t| bump.compute_root(Some(t)))
    {
        Ok(r) => r,
        Err(e) => {
            tracing::debug!(txid = %txid, error = %e, "merkle root did not compute");
            return None;
        }
    };

    // Never store a proof the chain rejects. Matches ingest_merkle_proof.
    match tracker
        .is_valid_root_for_height(&computed_root.to_string(), header.height)
        .await
    {
        Ok(true) => {}
        Ok(false) => {
            tracing::warn!(
                txid = %txid,
                height = header.height,
                "ChainTracker rejected the merkle root, proof discarded"
            );
            return None;
        }
        Err(e) => {
            tracing::debug!(txid = %txid, error = %e, "ChainTracker error, proof not stored");
            return None;
        }
    }

    Some(CheckedAnswer {
        bytes,
        header,
        bump,
        computed_root,
    })
}

/// The request and every row of `txid` completed on the proof just stored
/// and checked, on the walk's write (`proof_completion`).
async fn complete_fetched_proof(
    wtx: &mut sqlx::SqliteConnection,
    txid: &str,
    proven_tx_id: i64,
    now: chrono::DateTime<Utc>,
) -> crate::Result<()> {
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'completed', proven_tx_id = ?, updated_at = ? WHERE txid = ?",
    )
    .bind(proven_tx_id)
    .bind(now)
    .bind(txid)
    .execute(&mut *wtx)
    .await?;
    let proof = super::super::proof_completion::CheckedProof::read_on(wtx, txid, proven_tx_id)
        .await?
        .ok_or_else(|| {
            crate::Error::StorageError(format!("the stored proof of {txid} is not the one checked"))
        })?;
    super::super::proof_completion::complete_on_proof(wtx, &proof, now).await?;
    Ok(())
}

/// Rebuild BEEF from current DB state for the given input txids.
///
/// Used by `send_waiting_transactions` to build fresh BEEF at broadcast time,
/// matching Go's `GetBEEFForTxIDs` approach. Instead of just upgrading proofs
/// on txs already in the stored BEEF (compact_stored_beef), this rebuilds the
/// full ancestor chain from scratch using current DB state.
///
/// # Arguments
/// * `conn` - SQLite connection
/// * `whose` - Whose payment is posted: the words that stop it are that user's
/// * `input_txids` - Input txids extracted from the raw transaction being broadcast
/// * `storage` - Optional storage backend for network fallback
///
/// # Returns
/// A fully-built `Beef` containing all ancestors with their merkle proofs.
pub(in crate::storage::sqlx) async fn rebuild_beef_for(
    conn: &mut SqliteConnection,
    whose: Whose,
    writer: &SqlitePool,
    input_txids: &[String],
    storage: Option<&StorageSqlx>,
) -> Result<Beef> {
    let mut beef = Beef::new();
    let mut processed_txids: HashSet<String> = HashSet::new();
    let mut pending_txids: Vec<(String, usize)> = Vec::new();

    for txid in input_txids {
        if !processed_txids.contains(txid) && !pending_txids.iter().any(|(t, _)| t == txid) {
            pending_txids.push((txid.clone(), 0));
        }
    }

    if pending_txids.is_empty() {
        return Ok(beef);
    }

    let root_txids: Vec<String> = pending_txids.iter().map(|(t, _)| t.clone()).collect();

    beef_walk_for(
        conn,
        whose,
        Some(writer),
        &mut beef,
        &mut pending_txids,
        &mut processed_txids,
        storage,
        None, // the walk reads every stored root through the storage's own tracker
    )
    .await?;

    prune_beef_to_roots(&mut beef, &root_txids)?;

    Ok(beef)
}

/// The ancestry of `txid`, whose inputs are `input_txids`, for a post of it:
/// built for one user after another who pays with it (a row of it that is
/// neither given up nor kept from sending) until one's words allow it. A
/// parent one payer gave up stops that payer's payment alone. With no payer
/// it is the store's own work.
pub(in crate::storage::sqlx) async fn rebuild_beef_for_post(
    conn: &mut SqliteConnection,
    writer: &SqlitePool,
    txid: &str,
    input_txids: &[String],
    storage: &StorageSqlx,
) -> Result<Beef> {
    let payers: Vec<i64> = sqlx::query_scalar(
        "SELECT DISTINCT user_id FROM transactions WHERE txid = ? \
           AND status NOT IN ('failed', 'nosend', 'nonfinal', 'unsigned') ORDER BY user_id",
    )
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?;
    let mut payers = payers.into_iter().map(Whose::Payment);
    let mut whose = payers.next().unwrap_or(Whose::Store);
    loop {
        let built = rebuild_beef_for(&mut *conn, whose, writer, input_txids, Some(storage)).await;
        whose = match (built, payers.next()) {
            (Err(crate::Error::FailedAncestor { .. }), Some(next)) => next,
            (built, _) => return built,
        };
    }
}

/// [`rebuild_beef_for`] the store's own work.
#[cfg(test)]
pub(in crate::storage::sqlx) async fn rebuild_beef_for_broadcast(
    conn: &mut SqliteConnection,
    writer: &SqlitePool,
    input_txids: &[String],
    storage: Option<&StorageSqlx>,
) -> Result<Beef> {
    rebuild_beef_for(conn, Whose::Store, writer, input_txids, storage).await
}

/// Keep a transaction a provider served: its request `unmined`, the
/// network's hold of it and what it spends on record in the same write, all or
/// none. A request the store has is left.
async fn keep_fetched_tx(storage: &StorageSqlx, txid: &str, raw_tx: &[u8]) -> Result<()> {
    let now = Utc::now();
    let mut tx = storage.write_tx().await?;
    let made = sqlx::query(
        "INSERT OR IGNORE INTO proven_tx_reqs \
           (txid, status, raw_tx, history, notify, created_at, updated_at) \
         VALUES (?, 'unmined', ?, '{}', '{}', ?, ?)",
    )
    .bind(txid)
    .bind(raw_tx)
    .bind(now)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    // In a store of one user nobody shares the request: its word needs no take.
    if made.rows_affected() > 0 && holds_several_users_on(&mut tx).await? {
        super::super::held_receipts::record_take_on(
            &mut tx,
            txid,
            BROADCAST_PROVIDER_CHAIN,
            BROADCAST_STATUS_SEEN,
        )
        .await?;
    }
    record_inputs_on(&mut tx, txid, raw_tx).await?;
    commit(tx).await
}

/// Attempts to fetch a missing transaction from the network via wallet services.
///
/// This is the network fallback for BEEF construction. When a transaction is not
/// found in local storage (proven_txs, transactions, or proven_tx_reqs), we try
/// to fetch it from WoC/ARC via the WalletServices trait. If found, the raw tx
/// is stored locally for future use.
///
/// This matches the Go toolbox's `TxGetterFcn` callback and the TS toolbox's
/// `getProvenOrRawTxFromServices()` behavior.
///
/// # Arguments
/// * `storage` - Optional storage backend (provides services access; the
///   fetched tx is stored through its writer, after the fetch)
/// * `txid` - The transaction ID to fetch
///
/// # Returns
/// * `Ok(Some(BeefTxData))` - If the tx was fetched from the network
/// * `Ok(None)` - If services are unavailable or the tx was not found
pub(super) async fn try_network_fallback(
    storage: Option<&StorageSqlx>,
    txid: &str,
) -> Result<Option<BeefTxData>> {
    let storage = match storage {
        Some(s) => s,
        None => return Ok(None),
    };

    let services: std::sync::Arc<dyn WalletServices> = match storage.get_services() {
        Ok(s) => s,
        Err(_) => {
            tracing::debug!(txid = %txid, "No services available for network fallback");
            return Ok(None);
        }
    };

    tracing::info!(txid = %txid, "Attempting network fallback for missing transaction");

    // Try to get the raw transaction from the network
    match services.get_raw_tx(txid, false).await {
        Ok(result) => {
            if let Some(ref raw_tx) = result.raw_tx {
                tracing::info!(
                    txid = %txid,
                    provider = %result.name,
                    size = raw_tx.len(),
                    "Fetched raw tx from network"
                );

                // Store locally for future use: the walk goes on over the
                // bytes where a busy writer or a failed write stores nothing.
                if let Err(e) = keep_fetched_tx(storage, txid, raw_tx).await {
                    tracing::debug!(txid = %txid, error = %e, "the fetched raw tx was not stored");
                }

                // Also try to get the merkle proof from the network, and record
                // it: a proof fetched and thrown away has to be fetched again on
                // every later spend.
                let merkle_path = fetch_and_store_merkle_path(storage, txid, None).await;

                return Ok(Some(BeefTxData {
                    raw_tx: raw_tx.clone(),
                    merkle_path,
                }));
            }

            if result.could_not_look {
                tracing::warn!(
                    txid = %txid,
                    error = ?result.error,
                    "Network fallback could not look (not a 'no such transaction')"
                );
            } else {
                tracing::debug!(txid = %txid, "Network fallback: no explorer has the transaction");
            }
        }
        Err(e) => {
            tracing::debug!(txid = %txid, error = %e, "Network fallback failed");
        }
    }

    Ok(None)
}
#[cfg(test)]
#[path = "tests/broadcast.rs"]
mod tests;
