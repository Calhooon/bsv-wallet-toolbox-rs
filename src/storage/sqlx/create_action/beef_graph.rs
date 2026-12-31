use super::beef_storage::parse_input_txids;
use super::gathered::{carried_by, few, flag_leaves, go_over, look_at, size, Gathered};
use crate::error::Result;
use crate::storage::sqlx::stored_rows::get;
use bsv_rs::transaction::{Beef, ChainTracker, ChainTrackerError, MerklePath, Txid};
use sqlx::sqlite::{SqliteConnection, SqlitePool};
use std::collections::{HashMap, HashSet};

/// Validate a stored BEEF's merkle proofs against ChainTracker.
///
/// Returns `true` if the stored BEEF is valid (safe to merge), `false` if any
/// merkle root is invalid or the BEEF structure is corrupt, and the tracker's
/// fault where it did not answer for a root (#1091). Only a valid one is
/// merged; any other is discarded so the caller can fall through to individual
/// tx+proof lookup and network fallback paths.
///
/// Matches Go's `VerifyBeef()` call in `create_process_inputs.go:144-150`.
pub(super) async fn validate_stored_beef(
    stored_beef: &mut Beef,
    tracker: &dyn ChainTracker,
    txid: &str,
) -> std::result::Result<bool, ChainTrackerError> {
    let validation = stored_beef.verify_valid(true);
    if !validation.valid {
        tracing::warn!(
            txid = %txid,
            detail = %describe_invalid_beef(stored_beef, &[txid.to_string()]),
            "Discarding stored input_beef: BEEF structure is invalid. \
             Will fall through to individual tx lookup / network fallback."
        );
        return Ok(false);
    }

    for (height, root) in &validation.roots {
        match tracker.is_valid_root_for_height(root, *height).await {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!(
                    txid = %txid,
                    height = %height,
                    root = %root,
                    "Discarding stored input_beef: invalid merkle root at height {}. \
                     Will fall through to individual tx lookup / network fallback.",
                    height,
                );
                return Ok(false);
            }
            Err(e) => {
                tracing::warn!(
                    txid = %txid,
                    height = %height,
                    error = %e,
                    "Discarding stored input_beef: ChainTracker error at height {}. \
                     Will fall through to fallback.",
                    height,
                );
                return Err(e);
            }
        }
    }

    Ok(true)
}

/// Mark the level-0 leaf whose hash is `txid` as a txid leaf. A BUMP merged
/// from a sibling's proof carries our transaction as a plain hash; flagging
/// it is what lets the BEEF's own linker and validator treat it as proven.
pub(in crate::storage::sqlx) fn flag_txid_leaf(bump: &mut MerklePath, txid: &str) {
    if let Ok(txid) = Txid::from_hex(txid) {
        bump.contains_and_mark(txid);
    }
}

/// Merge `txid`'s merkle path into `beef` with `txid`'s own leaf flagged, and
/// return the BUMP's index; `None` when the path does not carry `txid` at
/// level 0 (it is not this transaction's proof).
///
/// A stored path can carry its own transaction as a plain hash and its
/// sibling as the txid leaf: the provider's path for one of two transactions
/// mined side by side (P0-1d, the beta write soak of 2026-10-08: the row for
/// 65e78b0a flagged 867358fe). Linked by index alone, the link lives only in
/// memory: bsv-rs's `verify_valid` accepts it (it checks `contains`), the
/// bytes leave the wallet, and the next `merge_beef`'s strict linker drops it.
/// The reference flags the leaf it links (ts-stack@edf6e03
/// packages/sdk/src/transaction/Beef.ts:812-821, :1329-1341).
pub(in crate::storage::sqlx) fn merge_proof_for(
    beef: &mut Beef,
    mut merkle_path: MerklePath,
    txid: &str,
) -> Option<usize> {
    if !Txid::from_hex(txid).is_ok_and(|t| merkle_path.contains(t)) {
        return None;
    }
    flag_txid_leaf(&mut merkle_path, txid);
    // Two paths for one block combine and keep every flag set in either.
    Some(beef.merge_bump(merkle_path))
}

/// Link every transaction in `beef` that has no BUMP to a BUMP whose level-0
/// leaves carry its txid, and flag that leaf, as the reference's merge does
/// (ts-stack@edf6e03 packages/sdk/src/transaction/Beef.ts:1329-1341). bsv-rs
/// links only flagged leaves, so a BEEF that carries a proven transaction as
/// a sibling hash (the template BEEF of P0-1d, handed back as `inputBEEF`)
/// arrives with that transaction unproven and its parent demanded. Every
/// level-0 hash of a merkle path is a transaction of that block, so the link
/// claims nothing the path does not prove; the roots are still checked. Of
/// two BUMPs holding the txid the last is taken, as the reference's index
/// answers (`Beef.ts:576-585`). Since bsv-rs 0.9.0-beta.7 (#765) its merges
/// link so themselves; this pass keeps the rule for an entry they did not.
///
/// A transaction of exactly 64 bytes is never linked, and a link the merges
/// gave it is taken off (BRC-237, `crate::proof_leaf::unlink_unprovable`).
pub(in crate::storage::sqlx) fn link_txids_carried_by_bumps(beef: &mut Beef) {
    go_over(size(beef));
    crate::proof_leaf::unlink_unprovable(beef);
    let unlinked: Vec<Txid> = beef
        .txs()
        .iter()
        .filter(|tx| tx.bump_index().is_none())
        .filter(|tx| tx.raw_tx().is_none_or(crate::proof_leaf::path_can_prove))
        .map(|tx| tx.txid())
        .collect();
    if unlinked.is_empty() {
        return;
    }
    let paths = beef.bumps().len();
    let looks = unlinked.len().saturating_mul(paths);
    // A few looks cost less than the maps below.
    if looks <= few() {
        look_at(looks);
        let mut linked = false;
        for txid in unlinked {
            if let Some(i) = beef.bumps().iter().rposition(|b| b.contains(txid)) {
                let _ = beef.edit_bump(i, |b| b.contains_and_mark(txid));
                linked |= beef.set_bump_index(txid, Some(i)).is_ok();
            }
        }
        if linked {
            beef.sort_txs();
        }
        return;
    }
    // One look at each path, whatever the count of the entries: the last that
    // carries each of them.
    look_at(paths);
    let unlinked: HashSet<Txid> = unlinked.into_iter().collect();
    let mut last: HashMap<Txid, usize> = HashMap::new();
    for (i, bump) in beef.bumps().iter().enumerate() {
        last.extend(
            carried_by(bump)
                .filter(|t| unlinked.contains(t))
                .map(|t| (t, i)),
        );
    }
    let mut of_path: HashMap<usize, HashSet<Txid>> = HashMap::new();
    for (txid, i) in last {
        of_path.entry(i).or_default().insert(txid);
    }
    let mut linked = false;
    for (i, txids) in of_path {
        for txid in &txids {
            linked |= beef.set_bump_index(*txid, Some(i)).is_ok();
        }
        let _ = beef.edit_bump(i, |bump| flag_leaves(bump, txids));
    }
    if linked {
        // A transaction that became proven moves ahead of its children.
        beef.sort_txs();
    }
}

/// `merge_beef`, then the reference's link of carried txids.
pub(super) fn merge_beef_linked(beef: &mut Beef, other: &Beef) -> Result<()> {
    go_over(size(beef));
    beef.merge_beef(other)?;
    link_txids_carried_by_bumps(beef);
    Ok(())
}

/// A list of transaction ids as their display text.
fn texts(txids: &[Txid]) -> Vec<String> {
    txids.iter().map(Txid::to_string).collect()
}

/// Why a BEEF failed structural validation, in one line. "BEEF structure is
/// invalid" alone cost a seat a day of diagnosis (LOW p25, 2026-09-04): the
/// sorter knows exactly which inputs are missing and which entries it could
/// not place, so say so. Nothing is written to disk (#546; the reference has
/// no such write, `createAction.ts` at ts-stack@edf6e03): the repro is this
/// text and the caller's own bytes.
pub(in crate::storage::sqlx) fn describe_invalid_beef(beef: &mut Beef, roots: &[String]) -> String {
    let sr = beef.sort_txs();
    let short = |v: &[String]| -> String {
        if v.is_empty() {
            "none".to_string()
        } else {
            v.iter()
                .map(|t| t.chars().take(16).collect::<String>())
                .collect::<Vec<_>>()
                .join(",")
        }
    };
    format!(
        "roots [{}]; missing inputs [{}]; transactions with missing inputs [{}]; \
         not valid [{}]; txid-only [{}]; {} tx(s), {} bump(s), {}",
        short(roots),
        short(&texts(&sr.missing_inputs)),
        short(&texts(&sr.with_missing_inputs)),
        short(&texts(&sr.not_valid)),
        short(&texts(&sr.txid_only)),
        beef.txs().len(),
        beef.bumps().len(),
        beef.to_binary().map_or_else(
            |e| format!("not writable: {e}"),
            |bytes| format!("{} bytes", bytes.len())
        )
    )
}

/// The indices of `beef.txs` the `roots` reach: each root, and the parents of
/// every unproven transaction reached, stopping at a proven or a txid-only
/// entry. `txids` is `beef.txs`' txids, in order.
pub(super) fn needed_by_roots(beef: &Beef, txids: &[String], roots: &[String]) -> HashSet<usize> {
    let mut index: std::collections::HashMap<&str, usize> =
        std::collections::HashMap::with_capacity(txids.len());
    for (i, t) in txids.iter().enumerate() {
        index.insert(t.as_str(), i);
    }

    let mut needed: HashSet<usize> = HashSet::new();
    let mut queue: std::collections::VecDeque<usize> = roots
        .iter()
        .filter_map(|r| index.get(r.as_str()).copied())
        .collect();

    while let Some(i) = queue.pop_front() {
        if !needed.insert(i) {
            continue;
        }
        let tx = &beef.txs()[i];
        // Proven, or nothing to walk into: this branch terminates here.
        if tx.bump_index().is_some() || tx.is_txid_only() {
            continue;
        }
        let raw = match tx.raw_tx() {
            Some(r) => r.to_vec(),
            None => continue,
        };
        if let Ok(parents) = parse_input_txids(&raw) {
            for parent in parents {
                if let Some(&pi) = index.get(parent.as_str()) {
                    if !needed.contains(&pi) {
                        queue.push_back(pi);
                    }
                }
            }
        }
    }

    needed
}

/// Prunes a BEEF down to the transactions the given roots actually need.
///
/// A transaction that carries a BUMP is self-proving: its merkle path
/// establishes it is in a block, so none of its ancestors belong in the BEEF.
/// This walks the dependency graph from `roots` and stops at every proven
/// transaction, keeping the artifact to one root transaction plus only its
/// recursive proof dependencies, which is what the TypeScript builder emits.
///
/// Unused BUMPs are dropped with the transactions that referenced them and the
/// surviving bump indices are rediscovered on merge, so the result always
/// serializes with consistent indices.
///
/// An entry no path proves leaves the prune naming none, whether the bundle
/// is rebuilt or kept whole (`crate::proof_leaf::unlink_unprovable`): every
/// bundle the ancestor walk builds passes here.
///
/// Roots that are absent from `beef` are ignored. If that leaves nothing to
/// keep, `beef` is left untouched: pruning must never empty a BEEF.
pub(in crate::storage::sqlx) fn prune_beef_to_roots(
    beef: &mut Beef,
    roots: &[String],
) -> Result<()> {
    if beef.txs().is_empty() || roots.is_empty() {
        return Ok(());
    }

    crate::proof_leaf::unlink_unprovable(beef);

    // `BeefTx::txid()` re-hashes the raw bytes on every call, so index once.
    let txids: Vec<String> = beef.txs().iter().map(|tx| tx.txid().to_string()).collect();
    let needed = needed_by_roots(beef, &txids, roots);

    if needed.is_empty() || needed.len() == beef.txs().len() {
        return Ok(());
    }

    let mut kept: Vec<usize> = needed.into_iter().collect();
    kept.sort_unstable();
    rebuild_of(beef, kept)
}

/// Drops each path of `beef` that no entry names: a receiver asks the headers
/// for the root of every path a bundle carries.
pub(in crate::storage::sqlx) fn drop_unnamed_paths(beef: &mut Beef) -> Result<()> {
    let all = (0..beef.txs().len()).collect();
    rebuild_of(beef, all)
}

/// `beef` of its entries `kept`, in their order, and the paths these name.
fn rebuild_of(beef: &mut Beef, kept: Vec<usize>) -> Result<()> {
    let mut bump_indices: Vec<usize> = kept
        .iter()
        .filter_map(|&i| beef.txs()[i].bump_index())
        .collect();
    bump_indices.sort_unstable();
    bump_indices.dedup();
    // Rebuild: the paths first, so each entry finds its own among them.
    let count = bump_indices.len().saturating_add(kept.len());
    let mut pruned = Gathered::for_count(beef.version, beef.atomic_txid, count);
    for bi in bump_indices {
        if let Some(bump) = beef.bumps().get(bi) {
            pruned.add_path(bump.clone())?;
        }
    }
    for i in kept {
        pruned.add_entry(&beef.txs()[i])?;
    }
    let mut pruned = pruned.build()?;
    // The rebuild links strictly; keep every link the original carried.
    link_txids_carried_by_bumps(&mut pruned);

    *beef = pruned;
    Ok(())
}

/// Compacts a stored BEEF by upgrading unproven transactions with current
/// merkle proofs from the `proven_txs` table, then trimming unnecessary
/// ancestor transactions.
///
/// When a stored BEEF was created, some of its transactions may have been
/// unproven (awaiting mining). Over time, those transactions get mined and
/// their proofs are stored in `proven_txs`. This function:
///
/// 1. Finds unproven transactions in the BEEF
/// 2. Checks `proven_txs` for newly-available merkle proofs
/// 3. Upgrades those transactions with their BUMPs
/// 4. Trims ancestor transactions that are no longer needed (because their
///    dependents are now self-proving via BUMPs)
///
/// This can dramatically reduce BEEF size: a 200KB stored BEEF with long
/// unproven ancestor chains can shrink to a few KB once ancestors are proven.
pub(in crate::storage::sqlx) async fn compact_stored_beef(
    conn: &mut SqliteConnection,
    writer: Option<&SqlitePool>,
    beef: &mut Beef,
    chain_tracker: Option<&dyn ChainTracker>,
) -> Result<()> {
    // Collect unproven txids in the BEEF
    let unproven_txids: Vec<String> = beef
        .txs()
        .iter()
        .filter(|tx| tx.bump_index().is_none() && !tx.is_txid_only())
        .map(|tx| tx.txid().to_string())
        .collect();

    if unproven_txids.is_empty() {
        return Ok(());
    }

    // Batch query proven_txs for all unproven txids
    // SQLite bind param limit is 999, batch in chunks of 400
    for chunk in unproven_txids.chunks(400) {
        let placeholders: String = chunk.iter().map(|_| "?").collect::<Vec<_>>().join(",");
        let query_str = format!(
            "SELECT txid, merkle_path FROM proven_txs WHERE txid IN ({})",
            placeholders
        );

        let mut query = sqlx::query(sqlx::AssertSqlSafe(query_str));
        for txid in chunk {
            query = query.bind(txid);
        }

        let rows = query.fetch_all(&mut *conn).await?;

        for row in &rows {
            let txid: String = get(row, "txid")?;
            let merkle_path_bytes: Vec<u8> = get(row, "merkle_path")?;

            if let Ok(merkle_path) = MerklePath::from_binary(&merkle_path_bytes) {
                // P0-1: a stored proof that was never checked is checked
                // here, once, as in the walk; one the tracker refutes is
                // demoted. Compaction attaches only what the ingest would
                // store (P0-1c): with no tracker or a tracker fault the
                // ancestor stays a raw leg (its own ancestors are still in
                // the stored BEEF) and the row stays unchecked.
                if !super::proof_root_checks::check_unchecked_stored_proof_on(
                    &mut *conn,
                    writer,
                    chain_tracker,
                    &txid,
                    &merkle_path,
                    None,
                )
                .await?
                .may_store()
                {
                    continue;
                }
                // P0-1d: linked with its own leaf flagged.
                let Some(bump_index) = merge_proof_for(beef, merkle_path, &txid) else {
                    continue;
                };
                if let Ok(txid) = Txid::from_hex(&txid) {
                    let _ = beef.set_bump_index(txid, Some(bump_index));
                }
            }
        }
    }

    // Trimming is deliberately left to the caller: only the caller knows which
    // transactions the BEEF has to prove. `prune_beef_to_roots` takes those
    // roots and stops at every BUMP. `Beef::trim_known_proven` is not used:
    // it walks from whichever transactions nothing else spends, so an unproven
    // input can be dropped merely because a proven sibling descends from it.

    // Last: the stored bundle or a merge above may name a path on an entry
    // no path proves. (With nothing unproven, above, there is no such entry.)
    crate::proof_leaf::unlink_unprovable(beef);
    Ok(())
}
#[cfg(test)]
#[path = "tests/beef_graph.rs"]
mod tests;
