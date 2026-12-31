use super::beef_graph::{compact_stored_beef, prune_beef_to_roots, validate_stored_beef};
use super::beef_storage::{get_stored_beef, get_tx_with_proof, parse_input_txids, BeefTxData};
use super::broadcast::{
    fetch_held_ancestors_proof, local_record_age_secs, try_network_fallback,
    MIN_AGE_FOR_PROOF_LOOKUP_SECS,
};
use super::gathered::Gathered;
use super::proof_asks::WalkAsks;
use super::StorageSqlx;
use crate::error::{Error, Result};
use crate::txid_text::BeefText;
use bsv_rs::transaction::{Beef, ChainTracker, ChainTrackerError, MerklePath};
use sqlx::sqlite::{SqliteConnection, SqlitePool};
use std::collections::{HashMap, HashSet, VecDeque};

/// Core BFS ancestor walk for BEEF construction.
///
/// Given a queue of `(txid, depth)` pairs, walks the ancestor chain using:
/// - Stored BEEFs (`get_stored_beef`) — merged and compacted
/// - Individual tx+proof lookups (`get_tx_with_proof`)
/// - Network fallback (`try_network_fallback`) when local lookup fails
///
/// For unproven transactions, recurses into their inputs until each line of
/// ancestry reaches a proven transaction, at any depth: a valid BEEF is never
/// refused, or cut short, for its counts. The reference stops at 12 and
/// throws (ts-stack@edf6e03 StorageProvider.ts:199,
/// getBeefForTransaction.ts:156-157); this walk does not. It ends because each
/// txid is walked once (`processed_txids`) and an ancestor is older than its
/// descendant, so the walk is linear in the transactions it carries.
/// Direct inputs (depth 0) that cannot be found cause an error; deeper ancestors just warn.
///
/// This is the shared core used by both `build_input_beef` (create_action) and
/// `rebuild_beef_for_broadcast` (send_waiting_transactions). Only a walk given
/// `storage` asks a provider (the rebuild); `build_input_beef` passes none.
/// With no `writer` (create_action under its write lock) the walk's read
/// checks decide and write nothing.
/// Does the chain tracker DEFINITELY refute a stored bump for `txid`?
///
/// Only `Ok(false)` from the tracker refutes; no tracker, a tracker fault
/// (`Err`, since 0.3.66 what the fallback tracker answers when both header
/// sources fail), or a bump whose root cannot be computed keeps the bump
/// attached and lets the final BEEF verification decide, as before the
/// reorg work. An unknown never reads as a stale proof, and the walk never
/// mutates storage on this answer.
pub(in crate::storage::sqlx) async fn stored_bump_refuted(
    chain_tracker: Option<&dyn ChainTracker>,
    merkle_path: &MerklePath,
    txid: &str,
) -> bool {
    let Some(tracker) = chain_tracker else {
        return false;
    };
    let Ok(root) = bsv_rs::Txid::from_hex(txid).and_then(|t| merkle_path.compute_root(Some(t)))
    else {
        return false;
    };
    matches!(
        tracker
            .is_valid_root_for_height(&root.to_string(), merkle_path.block_height)
            .await,
        Ok(false)
    )
}

/// Ask first for the proofs an earlier walk's asks did not reach, the longest
/// waiting first. A proof found is stored, and the walk reads it when it comes
/// to its transaction.
async fn ask_for_the_waiting(
    conn: &mut SqliteConnection,
    roots: &[(String, usize)],
    storage: &StorageSqlx,
    asks: &mut WalkAsks,
) {
    let mut waiting = waiting_ancestors(conn, roots, storage).await.into_iter();
    while let (true, Some(txid)) = (asks.any_left(), waiting.next()) {
        let turn = asks.next();
        let proof = fetch_held_ancestors_proof(storage, &txid, turn).await;
        if proof.is_some() {
            // The walk now ends there: what lies behind it is not needed.
            waiting = waiting_ancestors(conn, roots, storage).await.into_iter();
        }
    }
}

/// Of the transactions waiting to be asked about, those the store leads to
/// from `roots` through transactions without a proof, the longest waiting
/// first. Reads the store only, and only when some wait. A row that cannot be
/// read is passed over: the walk comes to it and answers for it.
async fn waiting_ancestors(
    conn: &mut SqliteConnection,
    roots: &[(String, usize)],
    storage: &StorageSqlx,
) -> Vec<String> {
    let mut waiting = storage.proof_asks().waiting();
    let mut sought: HashSet<String> = waiting.iter().cloned().collect();
    let mut seen = HashSet::new();
    let mut next: Vec<String> = roots.iter().map(|(txid, _)| txid.clone()).collect();
    while let (false, Some(txid)) = (sought.is_empty(), next.pop()) {
        if !seen.insert(txid.clone()) {
            continue;
        }
        if let Ok(Some(data)) = get_tx_with_proof(&mut *conn, &txid).await {
            if data.merkle_path.is_none() {
                sought.remove(&txid);
                next.extend(parse_input_txids(&data.raw_tx).unwrap_or_default());
            }
        }
    }
    waiting.retain(|txid| !sought.contains(txid));
    waiting
}

/// The refusal of a direct input whose bytes are nowhere to be had.
pub(super) fn no_direct_input(txid: &str) -> Error {
    Error::TransactionError(format!(
        "Cannot find raw tx for direct input {txid} — BEEF will be incomplete"
    ))
}

/// The stored bundles a walk left out because the tracker did not answer for
/// a root of theirs, each with the tracker's fault (#1091).
pub(super) type Unread = Vec<(Beef, ChainTrackerError)>;

pub(in crate::storage::sqlx) async fn beef_bfs_walk(
    conn: &mut SqliteConnection,
    writer: Option<&SqlitePool>,
    beef: &mut Beef,
    pending_txids: &mut Vec<(String, usize)>,
    processed_txids: &mut HashSet<String>,
    storage: Option<&StorageSqlx>,
    chain_tracker: Option<&dyn ChainTracker>,
) -> Result<()> {
    let mut gathered = Gathered::of(std::mem::take(beef));
    let walked = walk_noting_unread(
        conn,
        writer,
        &mut gathered,
        pending_txids,
        processed_txids,
        storage,
        chain_tracker,
        None,
    )
    .await;
    // The walk's own refusal ahead of the build's.
    let built = gathered.build();
    walked?;
    *beef = built?;
    Ok(())
}

/// `beef_bfs_walk`, the bundles it left out for want of the tracker's answer
/// kept in `unread`: createAction reads there whether what it lacks is the
/// answer or the ancestor (`beef::fault_for_unread`).
///
/// What the walk meets is gathered, and merged once by its caller, after it
/// (`gathered.rs`): its work grows with the coins and the proofs it carries.
#[allow(clippy::too_many_arguments)]
pub(super) async fn walk_noting_unread(
    conn: &mut SqliteConnection,
    writer: Option<&SqlitePool>,
    gathered: &mut Gathered,
    pending_txids: &mut Vec<(String, usize)>,
    processed_txids: &mut HashSet<String>,
    storage: Option<&StorageSqlx>,
    chain_tracker: Option<&dyn ChainTracker>,
    mut unread: Option<&mut Unread>,
) -> Result<()> {
    let mut proof_asks = WalkAsks::new();
    if let Some(storage) = storage {
        ask_for_the_waiting(conn, pending_txids, storage, &mut proof_asks).await;
    }
    // The tracker for the one-time check of a stored proof that was never
    // checked (P0-1): the caller's, else the storage's own, so the broadcast
    // rebuild and the BEEF-for-txids path (which pass none) check it too.
    let storage_tracker = match (chain_tracker, storage) {
        (None, Some(s)) => s.get_chain_tracker().await,
        _ => None,
    };
    let read_check_tracker: Option<&dyn ChainTracker> =
        chain_tracker.or(storage_tracker.as_deref());

    // Those whose stored path the headers refuse, each walked once more as a
    // transaction with no proof: whether the store took the proof back, and
    // the bytes, which the proof's row alone may have held.
    let mut refused: HashMap<String, (bool, Vec<u8>)> = HashMap::new();
    let mut queued: HashSet<String> = pending_txids.iter().map(|(t, _)| t.clone()).collect();
    let mut pending = VecDeque::from(std::mem::take(pending_txids));
    while let Some((txid, depth)) = pending.pop_front() {
        if processed_txids.contains(&txid) {
            continue;
        }
        processed_txids.insert(txid.clone());

        // A BUMP already in the BEEF proves this transaction regardless of what
        // our own proven_txs table knows: the merkle path is the evidence. Carry
        // its raw bytes if they are still missing, LINK the transaction to that
        // BUMP, and stop: no ancestor of a proven transaction belongs in the BEEF.
        //
        // The link is explicit on purpose. `find_bump` matches any level-0 leaf
        // whose hash is this txid, flagged or not, but a merged BUMP built from a
        // sibling's proof carries this txid as a plain sibling hash (`txid:
        // false`), and the merge's own linker only accepts flagged leaves. Left
        // unlinked, the transaction reads as unproven, the sorter demands its
        // parent, the parent was never walked, and the whole BEEF is refused:
        // LOW seat p25, five roots, two of them siblings in block 964422,
        // "missing inputs [2617c486…]" (2026-09-04).
        //
        // Of two BUMPs holding the txid the LAST is the proof, as the
        // reference's index answers (ts-stack@edf6e03 `Beef.ts:576-585`) and
        // bsv-rs's merge takes it since 0.9.0-beta.7 (#732, #765).
        //
        // Not for a transaction of exactly 64 bytes (BRC-237,
        // `crate::proof_leaf`): no path proves it, so it is never linked
        // here and takes the legs below, as an unproven one does.
        //
        // Asked of the one map from a txid to the last path that carries it
        // (`gathered.rs`): no path is searched.
        let id = crate::txid_text::txid_of(&txid);
        let mut path_in_hand = None;
        if let Some((id, bump_idx)) = id.and_then(|id| Some((id, gathered.path_of(id)?))) {
            // Decide from a copy: no borrow of `gathered` may live across the await.
            let existing = gathered
                .find(id)
                .map(|held| (held.proven, held.raw.map(<[u8]>::to_vec)));
            let whole_already = matches!(existing, Some((true, Some(_))));
            // An ancestor the bundle itself names by its txid is proven so.
            let named = depth > 0 && matches!(existing, Some((_, None)));
            let raw = match existing {
                Some((_, Some(raw))) => Some(raw),
                _ if named => None,
                _ => get_tx_with_proof(&mut *conn, &txid)
                    .await?
                    .map(|data| data.raw_tx),
            };
            // What is walked is spent by its bytes, a direct input or an
            // unproven transaction's parent, and the path of a transaction
            // beside it in its block is no copy of them: with none it takes
            // the legs below, as one not stored.
            path_in_hand = Some(bump_idx);
            let ends_here = match raw.as_deref() {
                Some(raw) => crate::proof_leaf::path_can_prove(raw),
                None => named,
            };
            if ends_here {
                gathered.flag(bump_idx, id);
                if let (false, Some(raw)) = (whole_already, raw) {
                    gathered.add_raw(raw, Some(bump_idx))?;
                }
                continue;
            }
        }

        // Check if already in BEEF (from user inputBEEF or previously merged),
        // a direct input with its bytes.
        let is_whole = |gathered: &Gathered| {
            let held = id.and_then(|id| gathered.find(id));
            held.is_some_and(|held| depth > 0 || held.raw.is_some())
        };
        if is_whole(gathered) {
            continue;
        }

        // Individual transaction lookup — check for proof FIRST.
        // TS/Go pattern: if a tx has a merkle proof, add tx + BUMP and STOP.
        // Do NOT merge stored input_beef for proven txs — the BUMP terminates
        // the chain and ancestors are irrelevant.
        let (taken_back, mut tx_data_opt) = match refused.get(&txid) {
            None => (None, get_tx_with_proof(&mut *conn, &txid).await?),
            Some((taken_back, raw)) => {
                let data = BeefTxData {
                    raw_tx: raw.clone(),
                    merkle_path: None,
                };
                (Some(*taken_back), Some(data))
            }
        };

        // We hold the ancestor but not its proof. Ask the chain for the merkle
        // path once and record it: a BUMP terminates the walk here instead of
        // dragging this ancestor's whole unproven history into the BEEF. Not
        // again within the interval, and never past the walk's deadline or
        // its budget: one they leave out waits for the next interval.
        // `conn` stays held across the ask: a reader connection in every
        // caller that passes `storage`, never the writer.
        if let (Some(data), Some(storage)) = (tx_data_opt.as_mut(), storage) {
            // A stored proof that was checked is the reorg task's to replace.
            let is_asked = data.merkle_path.is_none() && taken_back != Some(false);
            if is_asked && storage.proof_asks().due(&txid) {
                // One whose proof was just taken back was mined once.
                let old_enough = taken_back.is_some()
                    || local_record_age_secs(&mut *conn, &txid)
                        .await
                        .map(|age| age >= MIN_AGE_FOR_PROOF_LOOKUP_SECS)
                        .unwrap_or(true);
                if old_enough {
                    let turn = proof_asks.next();
                    data.merkle_path = fetch_held_ancestors_proof(storage, &txid, turn).await;
                }
            }
        }

        // Only merge stored input_beef for UNPROVEN transactions.
        // TS: "if (r.inputBEEF) beef.mergeBeef(r.inputBEEF)" — only when no proof.
        // Go: merges inputBEEF then checks "if subjectTx.MerklePath != nil { return }".
        // Both skip stored BEEF when a proof exists.
        let has_proof = tx_data_opt
            .as_ref()
            .map(|d| d.merkle_path.is_some())
            .unwrap_or(false);

        if !has_proof {
            if let Some(mut stored_beef) = get_stored_beef(&mut *conn, &txid).await? {
                if taken_back == Some(false) {
                    // Compacted, it would carry the refused path again.
                    crate::proof_leaf::unlink_unprovable(&mut stored_beef);
                } else {
                    compact_stored_beef(&mut *conn, writer, &mut stored_beef, read_check_tracker)
                        .await?;
                }

                // A stored input_beef is whatever the chain looked like when the
                // transaction was built; ancestors proven since then make most of
                // it dead weight. Keep only the subject's closure, or, when the
                // stored BEEF holds only ancestors, the closure of its inputs.
                let mut stored_roots = vec![txid.clone()];
                if stored_beef.find_txid_text(&txid).is_none() {
                    if let Some(data) = tx_data_opt.as_ref() {
                        if let Ok(inputs) = parse_input_txids(&data.raw_tx) {
                            if !inputs.is_empty() {
                                stored_roots = inputs;
                            }
                        }
                    }
                }
                prune_beef_to_roots(&mut stored_beef, &stored_roots)?;

                // Every root a stored BEEF carries is read against the
                // wallet's headers of the moment, whoever called the walk
                // (ruling 7c): the caller's tracker, else the storage's own.
                let stored_beef_valid = if let Some(tracker) = read_check_tracker {
                    validate_stored_beef(&mut stored_beef, tracker, &txid).await
                } else {
                    Ok(stored_beef.verify_valid(true).valid)
                };

                let stored_beef_valid = match stored_beef_valid {
                    Ok(valid) => valid,
                    Err(fault) => {
                        if let Some(unread) = unread.as_deref_mut() {
                            let left_out = std::mem::replace(&mut stored_beef, Beef::new());
                            unread.push((left_out, fault));
                        }
                        false
                    }
                };

                if stored_beef_valid {
                    gathered.merge(&stored_beef)?;

                    // One named by its txid is walked still where it is a
                    // direct input, which needs its bytes.
                    for beef_tx in stored_beef.txs().iter().filter(|tx| !tx.is_txid_only()) {
                        processed_txids.insert(beef_tx.txid().to_string());
                    }

                    // Only a structurally complete stored graph can end the
                    // walk. An unsourced stored body is discarded above and
                    // its raw subject takes the recursive input path below.
                    if is_whole(gathered) {
                        continue;
                    }
                }
            }
        }

        // Fix 3: Network fallback — if not found locally, try fetching from services
        let tx_data_opt = if tx_data_opt.is_none() {
            try_network_fallback(&mut *conn, storage, &txid).await?
        } else {
            tx_data_opt
        };

        if let Some(tx_data) = tx_data_opt {
            // If we have a merkle proof, add both tx and proof - no need to recurse
            let mut bump_index = if let Some(merkle_path_bytes) = &tx_data.merkle_path {
                match MerklePath::from_binary(merkle_path_bytes) {
                    Ok(merkle_path) => {
                        // P0-1: a stored proof that was never checked
                        // against a tracker (written before migration 005,
                        // or merged by sync) is checked once, here, and
                        // demoted when the tracker refutes it; it carries
                        // no evidence, so the refutation alone decides.
                        let read_check = super::proof_root_checks::check_unchecked_stored_proof_on(
                            &mut *conn,
                            writer,
                            read_check_tracker,
                            &txid,
                            &merkle_path,
                            Some(&tx_data.raw_tx),
                        )
                        .await?;
                        // The stack's ruling 7c (2026-10-20): a stored bump
                        // enters the BEEF only when the wallet's headers of
                        // the moment carry its root, read for every walk
                        // through the caller's tracker or else the storage's
                        // own, never merged as stored. A bump whose root the
                        // headers DEFINITELY refuse (a reorg moved the block)
                        // is not attached: the transaction rides as raw
                        // bytes (BRC-62) and what is above it comes as for any
                        // transaction with no proof: a fresh path where one is
                        // asked for, else its stored bundle, else its parents
                        // one level deeper.
                        // The reference merges a stored bump unchecked unless
                        // its caller passes a `chainTracker`
                        // (ts-stack@edf6e03 getBeefForTransaction.ts:103-105,
                        // 270-272). A CHECKED row is never mutated here, and
                        // a tracker fault keeps the bump (the final BEEF
                        // verification decides); the stale row is demoted by
                        // the reorg or review task on the local header read.
                        use super::proof_root_checks::ReadCheck;
                        if read_check == ReadCheck::ProvesNothing {
                            // A path that proves nothing for the row's own
                            // bytes (a 64-byte transaction, BRC-237): the
                            // raw leg, as with no path.
                            None
                        } else if read_check == ReadCheck::Demoted {
                            if !refused.contains_key(&txid) {
                                refused.insert(txid.clone(), (true, tx_data.raw_tx));
                                processed_txids.remove(&txid);
                                pending.push_front((txid, depth));
                                continue;
                            }
                            None
                        } else if read_check != ReadCheck::Confirmed
                            && stored_bump_refuted(read_check_tracker, &merkle_path, &txid).await
                        {
                            tracing::warn!(
                                txid = %txid,
                                height = merkle_path.block_height,
                                marker = "stale_proof_skipped",
                                "beef walk: the stored merkle proof no longer matches the chain; walking the raw-tx leg instead"
                            );
                            if !refused.contains_key(&txid) {
                                refused.insert(txid.clone(), (false, tx_data.raw_tx));
                                processed_txids.remove(&txid);
                                pending.push_front((txid, depth));
                                continue;
                            }
                            None
                        } else {
                            // P0-1d: merged with this txid's own leaf
                            // flagged, so the link survives the bytes.
                            let bump_index = match id {
                                Some(id) => gathered.add_proof(merkle_path, id)?,
                                None => None,
                            };
                            if bump_index.is_none() {
                                tracing::warn!(
                                    txid = %txid,
                                    marker = "stored_proof_not_for_txid",
                                    "beef walk: the stored merkle path does not carry this txid; walking the raw-tx leg instead"
                                );
                            }
                            bump_index
                        }
                    }
                    Err(e) => {
                        // Continue without proof - will need to recurse to ancestors
                        tracing::warn!(
                            txid = %txid,
                            error = %e,
                            "Failed to parse merkle path — will recurse to ancestors"
                        );
                        None
                    }
                }
            } else {
                None
            };

            // The bytes just fetched of one whose path was in hand all along.
            let path_in_hand =
                path_in_hand.filter(|_| crate::proof_leaf::path_can_prove(&tx_data.raw_tx));
            if let (None, Some(at), Some(id)) = (bump_index, path_in_hand, id) {
                gathered.flag(at, id);
                bump_index = Some(at);
            }

            // Add the raw transaction to BEEF. Bytes that are not a
            // transaction end the walk: nothing that spends it can be built.
            let not_a_transaction = |e: String| {
                Error::TransactionError(format!(
                    "the stored bytes of {txid} are not a transaction: {e}"
                ))
            };
            gathered
                .add_raw(tx_data.raw_tx.clone(), bump_index)
                .map_err(|e| not_a_transaction(e.to_string()))?;

            // If no merkle proof, we need to recurse to this transaction's inputs
            // so the recipient can trace back to proven transactions
            if bump_index.is_none() {
                // Parse the transaction to get its input txids
                // Children are one level deeper in the chain
                let input_txids = parse_input_txids(&tx_data.raw_tx)
                    .map_err(|e| not_a_transaction(e.to_string()))?;
                for input_txid in input_txids {
                    // One queued before is waiting, or was walked.
                    if !processed_txids.contains(&input_txid) && queued.insert(input_txid.clone()) {
                        pending.push_back((input_txid, depth.saturating_add(1)));
                    }
                }
            }
        } else {
            // Fix 2: Direct inputs (depth 0) MUST be found — error if missing.
            // Deeper ancestors may be proven elsewhere, so just warn.
            if depth == 0 {
                return Err(no_direct_input(&txid));
            }
            tracing::warn!(
                txid = %txid,
                depth = depth,
                "Cannot find raw tx for ancestor — BEEF may be incomplete"
            );
        }
    }

    Ok(())
}
#[cfg(test)]
#[path = "tests/beef_walk_stored.rs"]
mod beef_walk_stored;

#[cfg(test)]
#[path = "tests/beef_walk_ancestry.rs"]
mod beef_walk_ancestry;
#[cfg(test)]
#[path = "tests/beef_walk_held_path.rs"]
mod beef_walk_held_path;
