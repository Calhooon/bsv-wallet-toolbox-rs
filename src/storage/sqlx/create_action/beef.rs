use super::beef_graph::{describe_invalid_beef, needed_by_roots, prune_beef_to_roots};
use super::beef_storage::get_tx_with_proof;
use super::beef_verification::{one_coin_once, read_once, tracker_fault, Named, ReadOnce};
use super::beef_walk::{no_direct_input, walk_noting_unread, Unread};
use super::gathered::{carried_by, Gathered};
use super::inputs::ExtendedInput;
use super::AllocatedChangeInput;
use crate::error::{Error, Result};
use crate::storage::sqlx::held_receipts::unproven_confiscation_condition;
use crate::storage::sqlx::over_failed::{cut_what_is_named, failed_in, Proofs};
use crate::txid_text::BeefText;
use bsv_rs::transaction::beef_stream::{display_hex, Element, Hash32};
use bsv_rs::transaction::{Beef, BeefTx, ChainTracker};
use bsv_rs::Txid;
use sqlx::sqlite::{SqliteConnection, SqlitePool};
use std::collections::HashSet;

/// `trustSelf: 'known'`: a txid-only entry of the caller's `inputBEEF` that
/// names a transaction this wallet's storage holds is the wallet's own
/// evidence, so storage answers for it before `verify_valid` (ts-stack@edf6e03
/// wallet-toolbox `src/storage/methods/createAction.ts:876`, `906-911`,
/// `923-963`; the bytes and the proof from storage, `996-1002`). bsv-rs 0.4.2
/// reads a txid-only entry as valid only when the BEEF proves it; that is the
/// rule for a stranger's BEEF at a door, not for the wallet's known inputs.
///
/// Returns the caller's BEEF without the entries storage will answer for, and
/// their txids for the ancestor walk, which supplies each one's bytes and,
/// where storage holds it, its proof (or, for an unproven one, its stored
/// ancestry). An entry a BUMP of the caller's BEEF proves is kept as it came.
/// An entry no input reaches is dropped, as the reference's `beefForTxids`
/// drops it (`createAction.ts:893-896`). An entry an input reaches that
/// storage does not know is refused (`createAction.ts:934-937` for an
/// ancestor, `996-1000` for an input).
async fn resolve_known_txid_only_entries(
    conn: &mut SqliteConnection,
    user_beef: Beef,
    roots: &[String],
) -> Result<(Beef, Vec<String>)> {
    // With no txid-only entry the split keeps a clone of the whole BEEF;
    // under `a8-beef-bytes` (#556) the caller's is kept, no body copied.
    if super::beef_verification::a8_beef_bytes()
        && !user_beef.txs().iter().any(BeefTx::is_txid_only)
    {
        return Ok((user_beef, Vec::new()));
    }
    // Decided before any await: no borrow of a `BeefTx` (not `Sync`) may
    // live across one.
    let (kept, from_storage) = split_txid_only_entries(&user_beef, roots)?;
    for txid in &from_storage {
        if get_tx_with_proof(&mut *conn, txid).await?.is_none() {
            return Err(Error::ValidationError(format!(
                "inputBEEF: the txid-only entry {} is not known to this wallet: \
                 trustSelf 'known' vouches only for a transaction the wallet's \
                 storage holds; the BEEF must carry its bytes and its proof",
                txid
            )));
        }
    }
    Ok((kept, from_storage))
}

/// The caller's BEEF without the txid-only entries storage must answer for,
/// and their txids (`resolve_known_txid_only_entries`).
fn split_txid_only_entries(user_beef: &Beef, roots: &[String]) -> Result<(Beef, Vec<String>)> {
    if !user_beef.txs().iter().any(|tx| tx.is_txid_only()) {
        return Ok((user_beef.clone(), Vec::new()));
    }

    let txids: Vec<String> = user_beef
        .txs()
        .iter()
        .map(|tx| tx.txid().to_string())
        .collect();
    let needed = needed_by_roots(user_beef, &txids, roots);

    let count = user_beef.bumps().len().saturating_add(txids.len());
    let mut kept = Gathered::for_count(user_beef.version, None, count);
    for bump in user_beef.bumps() {
        kept.add_path(bump.clone())?;
    }
    let proven: HashSet<Txid> = user_beef.bumps().iter().flat_map(carried_by).collect();
    let mut from_storage = Vec::new();
    for (i, tx) in user_beef.txs().iter().enumerate() {
        if !tx.is_txid_only() || proven.contains(&tx.txid()) {
            kept.add_entry(tx)?;
        } else if needed.contains(&i) {
            from_storage.push(txids[i].clone());
        }
    }
    Ok((kept.build()?, from_storage))
}

/// Builds input BEEF containing all input transactions with their merkle proofs.
///
/// Collects unique input txids from both user-provided inputs and allocated change inputs,
/// then recursively fetches all ancestor transactions until we reach transactions with
/// merkle proofs or can't find any more ancestors in storage.
///
/// This matches the TypeScript/Go `validateRequiredInputs` and `getBeefForTransaction` behavior:
/// 1. First merges user-provided inputBEEF (contains proofs for external inputs)
/// 2. Then adds storage transactions for known inputs
/// 3. Verifies BEEF against ChainTracker (merkle roots match block headers)
/// 4. Finally trims known_txids to txid-only format to reduce BEEF size
///
/// # Arguments
/// * `storage` - The storage backend to query
/// * `trackers` - the `AssemblyTrackers` the assembly's roots are read against
/// * `extended_inputs` - User-provided inputs
/// * `change_inputs` - Allocated change inputs from storage
/// * `user_input_beef` - Optional user-provided BEEF with proofs for external inputs
/// * `known_txids` - TXIDs the recipient already has (will be trimmed to txid-only)
/// * `trust_self` - `trustSelf: 'known'`: the caller's txid-only entries are
///   resolved from storage (`resolve_known_txid_only_entries`)
///
/// The BEEF is assembled from stored bytes only: no provider is asked
/// (`createAction` fetches nothing, bsv-wallet-cli #44). An ancestor whose
/// bytes are not stored, or a chain that reaches no stored proof, is refused,
/// naming the txid. `writer` is where the walk records its read checks; `None`
/// under the write lock (they were recorded by the pre-check).
///
/// # Returns
/// * `Ok(Some(beef_bytes))` - BEEF binary data if there are inputs
/// * `Ok(None)` - If there are no inputs
///
/// # Errors
/// * `ValidationError` - If BEEF structure is invalid or merkle roots don't match chain
/// * `ServiceError`, or the tracker's own transport fault - If the tracker could not answer for a root
/// * `ValidationError` - `inputs[i]`: a coin the caller named whose transaction is
///   neither stored nor carried by `user_input_beef`
/// * `TransactionError` - If a change coin's transaction is not stored
/// * `FailedAncestor` - If an input stands on a payment `failed` in this wallet
///   (`over_failed`)
#[allow(clippy::too_many_arguments)]
pub(super) async fn assemble_input_beef(
    conn: &mut SqliteConnection,
    writer: Option<&SqlitePool>,
    trackers: AssemblyTrackers<'_>,
    extended_inputs: &[ExtendedInput],
    change_inputs: &[AllocatedChangeInput],
    user_input_beef: Option<&[u8]>,
    known_txids: &[String],
    trust_self: bool,
) -> Result<Option<Vec<u8>>> {
    let AssemblyTrackers {
        verify: chain_tracker,
        read_check: read_check_tracker,
        roots: roots_tracker,
    } = trackers;
    let proofs = Proofs {
        writer,
        tracker: chain_tracker.or(read_check_tracker),
    };
    // Collect unique input txids with their chain depth.
    // Depth tracks how far each txid is from the direct inputs (depth 0).
    // This matches the TypeScript reference which uses actual recursion depth,
    // not a flat counter — a tx with 10 inputs at depth 0 doesn't count as depth 10.
    let mut pending_txids: Vec<(String, usize)> = Vec::new();
    let mut processed_txids: HashSet<String> = HashSet::new();

    for input in extended_inputs {
        if !processed_txids.contains(&input.txid) {
            pending_txids.push((input.txid.clone(), 0));
        }
    }

    let mut queued: HashSet<String> = pending_txids.iter().map(|(t, _)| t.clone()).collect();
    for input in change_inputs {
        if queued.insert(input.txid.clone()) {
            pending_txids.push((input.txid.clone(), 0));
        }
    }

    if pending_txids.is_empty() {
        return Ok(None);
    }

    // What the BEEF will hold (V2 format), merged once, after the walk.
    let mut gathered = Gathered::of(Beef::new());
    // The roots of the caller's own BUMPs: proofs of a BEEF the wallet did
    // not sign, which need headers (T2, #511).
    let mut caller_roots: HashSet<(u32, String)> = HashSet::new();

    // Gap #1: Merge user-provided inputBEEF FIRST
    // This contains proofs for external inputs not in our storage
    if let Some(input_beef_bytes) = user_input_beef {
        if !input_beef_bytes.is_empty() {
            // The caller's envelope was checked by the create validator
            // before any storage call (#416, #451).
            match Beef::from_binary(input_beef_bytes) {
                Ok(mut user_beef) => {
                    if trust_self {
                        let roots: Vec<String> =
                            pending_txids.iter().map(|(t, _)| t.clone()).collect();
                        cut_what_is_named(&mut *conn, proofs, &mut user_beef, &roots).await?;
                        let (kept, from_storage) =
                            resolve_known_txid_only_entries(&mut *conn, user_beef, &roots).await?;
                        user_beef = kept;
                        // The walk supplies each from storage; a root is
                        // already queued at depth 0.
                        for txid in from_storage {
                            if !pending_txids.iter().any(|(t, _)| t == &txid) {
                                pending_txids.push((txid, 1));
                            }
                        }
                    }
                    // P0-1d: a proven transaction the BEEF carries as a
                    // sibling hash is linked here; the walk never revisits
                    // a txid the caller's BEEF supplied.
                    gathered.merge(&user_beef)?;
                    caller_roots.extend(user_beef.bumps().iter().filter_map(|bump| {
                        let root = bump.compute_root(None).ok()?;
                        Some((bump.block_height, root.to_string()))
                    }));
                    // Mark txids from user BEEF as already processed
                    for tx in user_beef.txs() {
                        processed_txids.insert(tx.txid().to_string());
                    }
                }
                Err(e) => {
                    return Err(Error::ValidationError(format!(
                        "inputBEEF: invalid BEEF format: {}",
                        e
                    )));
                }
            }
        }
    }

    // The roots this BEEF has to prove: every direct input of the new
    // transaction. Captured before the walk drains the queue.
    let root_txids: Vec<String> = pending_txids.iter().map(|(t, _)| t.clone()).collect();

    // Delegate the BFS ancestor walk to the shared core function. No
    // storage: the walk asks no provider and finds no tracker of its own.
    let mut unread = Unread::new();
    let walked = walk_noting_unread(
        &mut *conn,
        writer,
        &mut gathered,
        &mut pending_txids,
        &mut processed_txids,
        None,
        chain_tracker.or(read_check_tracker),
        Some(&mut unread),
    )
    .await;
    let mut beef = match (walked, gathered.build()) {
        (Ok(()), built) => built?,
        (Err(refusal), Ok(beef)) => {
            let refusal = fault_for_refusal(refusal, &beef, &unread, &root_txids);
            // A root the walk found no bytes of: the caller's own is named.
            let named = match refusal {
                Error::TransactionError(_) => bodiless(&beef, extended_inputs),
                _ => Vec::new(),
            };
            return Err(not_in_hand(&mut *conn, named).await?.unwrap_or(refusal));
        }
        // The walk's refusal came first, and is the call's.
        (Err(refusal), Err(_)) => return Err(refusal),
    };

    // One root transaction plus only its recursive proof dependencies: drop
    // everything a merged BEEF dragged along that no root reaches through an
    // unproven transaction.
    prune_beef_to_roots(&mut beef, &root_txids)?;

    // Nothing is assembled over a payment that failed here. The walk refuses
    // one it reads by itself; one that came in a stored bundle, or in the
    // caller's, it does not read, so all that is left is asked once.
    // One proven since that bundle was written ends what it needs.
    if let Some(txid) = failed_in(&mut *conn, proofs, &mut beef, &root_txids).await? {
        let refusal = Error::FailedAncestor { txid };
        return Err(fault_for_refusal(refusal, &beef, &unread, &root_txids));
    }

    // Validate every assembly before trimming known txids, including bodies
    // without BUMPs and calls with no tracker. Missing ancestry is an error,
    // and an ancestor this wallet does not store is named: createAction
    // fetches none (the monitor's backstop fetches proofs). The walk merges
    // children ahead of their parents; bsv-rs judges the order held
    // (BRC-62, parents ahead of their children, since 0.9.0), so the assembly is judged in the
    // order `to_binary` writes it.
    beef.sort_txs();
    let validation = beef.verify_valid(true);
    if !validation.valid {
        if let Some(fault) = fault_for_unread(&beef, &unread, &root_txids) {
            return Err(fault);
        }
        let missing = beef.sort_txs().missing_inputs;
        let not_stored = if missing.is_empty() {
            String::new()
        } else {
            format!(
                "ancestor(s) not stored, and createAction fetches none: [{}]; ",
                crate::txid_text::texts(&missing).join(",")
            )
        };
        return Err(Error::ValidationError(format!(
            "inputBEEF: BEEF structure is invalid: {}{}",
            not_stored,
            describe_invalid_beef(&mut beef, &root_txids)
        )));
    }

    // A coin the caller's BEEF names by its txid and a path alone is signed
    // over bytes the store must hold.
    let named = bodiless(&beef, extended_inputs);
    if let Some(refusal) = not_in_hand(&mut *conn, named).await? {
        return Err(refusal);
    }
    // So is a change coin that BEEF names so: another may be picked.
    for txid in without_body(&beef, change_inputs.iter().map(|coin| &coin.txid)) {
        if get_tx_with_proof(&mut *conn, &txid).await?.is_none() {
            return Err(no_direct_input(&txid));
        }
    }

    // With no caller tracker the caller's own roots are verified against
    // the resolved one; with none reachable anywhere the call holds rather
    // than admit unchecked roots, as the reference's
    // `beef.verify(chainTracker, true)` never skips (createAction.ts:909;
    // T2, #511). The store's own proofs were checked when stored, and a
    // BEEF with no caller root has nothing here to verify.
    let roots = validation
        .roots
        .iter()
        .map(|(height, root)| (*height, root.clone()))
        .filter(|key| chain_tracker.is_some() || caller_roots.contains(key));
    let roots: Vec<(u32, String)> = roots.collect();
    match chain_tracker.or(roots_tracker) {
        Some(tracker) => verify_roots(tracker, &roots).await?,
        None if !roots.is_empty() => return Err(super::beef_verification::no_header_source()),
        None => {}
    }

    // Gap #2: Trim known_txids to txid-only format
    // This reduces BEEF size when the recipient already has these transactions
    beef.make_txids_only(known_txids);

    // Serialize BEEF to binary
    let beef_bytes = beef.to_binary()?;

    // Only return BEEF if it contains data beyond the header
    // BEEF V2 header is 4 bytes (0x0100EFBE for V1 or 0x0200EFBE for V2)
    if beef_bytes.len() > 4 {
        Ok(Some(beef_bytes))
    } else {
        Ok(None)
    }
}

/// The trackers an assembly reads.
#[derive(Clone, Copy, Default)]
pub(super) struct AssemblyTrackers<'a> {
    /// Every assembled root is verified against it.
    pub(super) verify: Option<&'a dyn ChainTracker>,
    /// With no `verify`, the walk's tracker (the storage's own): stored
    /// proofs are read against it, the assembled roots are not.
    pub(super) read_check: Option<&'a dyn ChainTracker>,
    /// With no `verify`, the roots of the caller's own BUMPs are verified
    /// against it (`caller_roots_tracker`, #511), the store's own proofs
    /// unasked; with neither, a caller root holds with `no_header_source`.
    pub(super) roots: Option<&'a dyn ChainTracker>,
}

/// `assemble_input_beef` with no roots tracker.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) async fn build_input_beef(
    conn: &mut SqliteConnection,
    writer: Option<&SqlitePool>,
    chain_tracker: Option<&dyn ChainTracker>,
    extended_inputs: &[ExtendedInput],
    change_inputs: &[AllocatedChangeInput],
    user_input_beef: Option<&[u8]>,
    known_txids: &[String],
    trust_self: bool,
    read_check_tracker: Option<&dyn ChainTracker>,
) -> Result<Option<Vec<u8>>> {
    let trackers = AssemblyTrackers {
        verify: chain_tracker,
        read_check: read_check_tracker,
        roots: None,
    };
    let (inputs, beef) = (extended_inputs, user_input_beef);
    assemble_input_beef(
        conn,
        writer,
        trackers,
        inputs,
        change_inputs,
        beef,
        known_txids,
        trust_self,
    )
    .await
}

/// The tracker the caller's own roots are read against (#511): `tracker`
/// (the caller's, else the storage's), else the `services`' header service,
/// as the pre-check reads its tracker; `None` where no header source is
/// reachable. The services are asked only when the caller's BEEF carries a
/// root to verify (`caller_beef_roots`, #515): with none, `tracker`, unasked.
pub(super) async fn caller_roots_tracker<'a>(
    tracker: Option<&'a dyn ChainTracker>,
    services: Option<&'a dyn crate::services::WalletServices>,
    input_beef: Option<&[u8]>,
) -> Result<Option<&'a dyn ChainTracker>> {
    if tracker.is_some() || super::tracker::caller_beef_roots(input_beef).is_empty() {
        return Ok(tracker);
    }
    super::beef_verification::reachable_tracker(tracker, services).await
}

/// Verify each merkle root against `tracker`.
async fn verify_roots(tracker: &dyn ChainTracker, roots: &[(u32, String)]) -> Result<()> {
    for (height, root) in roots {
        match tracker.is_valid_root_for_height(root, *height).await {
            Ok(true) => {
                // Root is valid, continue
            }
            Ok(false) => {
                return Err(Error::ValidationError(format!(
                    "inputBEEF: invalid merkle root {} at height {}",
                    root, height
                )));
            }
            // Nobody looked the root up: a fault the caller may ask again
            // after, never a refusal of its argument (#1091).
            Err(e) => return Err(tracker_fault(e)),
        }
    }
    Ok(())
}

/// The node's word for the caller's `inputBEEF` (#426): its tip comes from
/// `tracker`, else the `services`' header service, asked only when an
/// unproven caller transaction is there to judge; its era policy from the
/// storage's `network`.
pub(super) struct CallerWord<'a> {
    pub(super) tracker: Option<&'a dyn ChainTracker>,
    pub(super) services: Option<std::sync::Arc<dyn crate::services::WalletServices>>,
    pub(super) network: &'a str,
    pub(super) verifier: Option<&'a dyn crate::SpendVerifier>,
}

/// The judged set of a posting route under the one-door rule (#426, #454).
/// Every unproven transaction in a chain has one judging door: bytes the
/// wallet received are judged at internalize under the node's word (#422),
/// bytes the wallet made at their own signing (#450), and the node judges
/// each at broadcast. So the posting routes judge nothing a second time:
///
/// - `createAction` judges the unproven raw transactions the caller's
///   `inputBEEF` brings that the assembly does not prove and the store does
///   not hold (`held`: a transaction with a row in `transactions`,
///   `proven_tx_reqs` or `proven_txs` was judged at its own door), the
///   same set whatever the caller asks back (every option assembles the
///   inputs, `returnTXIDOnly` too, #454, #463);
/// - `processAction` judges none: every transaction a post carries is the
///   store's, the posted roots (the wallet's own) and their stored ancestry
///   alike (the caller's bytes judged here at create, the wallet's earlier
///   transactions, what internalize received).
///
/// The roots and the structure of each chain stay the routes' structural
/// passes', unchanged.
fn judged_set(caller: &Beef, assembled: &Beef, held: &HashSet<String>) -> HashSet<String> {
    caller
        .txs()
        .iter()
        .filter(|tx| !tx.is_txid_only())
        .map(BeefTx::txid)
        .filter(|txid| !held.contains(&txid.to_string()))
        .filter(|txid| {
            assembled
                .find_txid(*txid)
                .is_some_and(|tx| !tx.is_txid_only() && tx.bump_index().is_none())
        })
        .map(|txid| txid.to_string())
        .collect()
}

/// The txids of `txids` the store holds: a row in `transactions`,
/// `proven_tx_reqs` or `proven_txs`, read on the pre-check's reader. A
/// confiscation transaction whose proof was taken back is not one of them: it
/// was taken on that proof, and is judged as any unproven one is.
async fn store_holds(conn: &mut SqliteConnection, txids: &[String]) -> Result<HashSet<String>> {
    let mut held = HashSet::new();
    let sql = format!(
        "SELECT (EXISTS(SELECT 1 FROM transactions WHERE txid = ?1) \
         OR EXISTS(SELECT 1 FROM proven_tx_reqs WHERE txid = ?1) \
         OR EXISTS(SELECT 1 FROM proven_txs WHERE txid = ?1)) AND NOT {}",
        unproven_confiscation_condition("?1")
    );
    for txid in txids {
        let holds: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(txid)
            .fetch_one(&mut *conn)
            .await?;
        if holds {
            held.insert(txid.clone());
        }
    }
    Ok(held)
}

/// Judge each input of every transaction in create's judged set
/// (`judged_set`) under the node's word (#426), on `assembled`: the BEEF
/// `build_input_beef` assembled for the pre-check, its structure and roots
/// already verified and no known txid trimmed, so every judged
/// transaction's ancestry is whole. An empty set asks no word and no tip.
///
/// Whoever judged them, of two transactions that spend one coin the second is
/// refused where one of the two is the call's: `caller` carries its bytes, or
/// a coin of it is among the `named`, those in the call's `inputs`; and a
/// transaction the action is built on that spends one of them the store does not
/// hold as spent refuses it. Two that are both the store's own rows are not looked at
/// (`one_coin_once`).
pub(super) async fn judge_caller_beef(
    conn: &mut SqliteConnection,
    assembled: Option<&[u8]>,
    caller: Option<&[u8]>,
    named: &Named,
    word: &CallerWord<'_>,
) -> Result<()> {
    if let (Some(assembled), Some(caller)) = (assembled, caller) {
        judge_brought(conn, assembled, caller, word).await?;
    }
    one_coin_once(assembled, caller, named)
}

/// The word on what `caller` brings to `assembled`.
async fn judge_brought(
    conn: &mut SqliteConnection,
    assembled: &[u8],
    caller: &[u8],
    word: &CallerWord<'_>,
) -> Result<()> {
    // Under `a8-beef-bytes` (#556) each BEEF is read once; bytes either
    // stream refuses take the oracle below, its texts and its verdict.
    if super::beef_verification::a8_beef_bytes() {
        if let (Ok(caller), Ok(read)) = (read_once(caller), read_once(assembled)) {
            return judge_read_caller_beef(conn, &caller, assembled, &read, word).await;
        }
    }
    // The assembly parsed the caller's bytes already.
    let Ok(caller) = Beef::from_binary(caller) else {
        return Ok(());
    };
    let beef = Beef::from_binary(assembled)?;
    let raw: Vec<String> = judged_set(&caller, &beef, &HashSet::new())
        .into_iter()
        .collect();
    if raw.is_empty() {
        return Ok(());
    }
    let held = store_holds(conn, &raw).await?;
    let judged = judged_set(&caller, &beef, &held);
    if judged.is_empty() {
        return Ok(());
    }
    judge_word(word, assembled, None, &|txid| {
        judged.contains(&display_hex(txid))
    })
    .await
}

/// The word on the judged set of `bytes`, from the bytes (`read` `None`,
/// the oracle) or from their reading in hand (`a8-beef-bytes`, #556). A
/// BEEF the wallet did not sign needs headers for its proofs (T2, #509):
/// with no header source the pre-check holds whatever the era.
async fn judge_word(
    word: &CallerWord<'_>,
    bytes: &[u8],
    read: Option<&ReadOnce>,
    judge: &(dyn Fn(&Hash32) -> bool + Sync),
) -> Result<()> {
    let tracker =
        super::beef_verification::proofs_tracker(word.tracker, word.services.as_deref()).await?;
    super::beef_verification::verify_beef_word(
        bytes,
        read,
        tracker,
        word.network,
        judge,
        word.verifier,
    )
    .await
}

/// `judged_set` on readings of the two BEEFs (the `a8-beef-bytes` path,
/// #556): the caller's raw transactions not `held` that the assembly carries
/// raw with no BUMP, each judged by its last entry in the assembly, as a
/// parsed `Beef` finds it.
fn judged_read_set(
    caller: &ReadOnce,
    assembled: &ReadOnce,
    held: &HashSet<Hash32>,
) -> HashSet<Hash32> {
    let raw_unproven = assembled.raw_unproven();
    let mut judged = HashSet::new();
    for element in &caller.elements {
        if let Element::Tx { txid, .. } = element {
            if !held.contains(txid) && raw_unproven.get(txid) == Some(&true) {
                judged.insert(*txid);
            }
        }
    }
    judged
}

/// `judge_caller_beef` on one reading of each BEEF (the `a8-beef-bytes`
/// path, #556): the same set, the same store read and the same word, the
/// word pass fed the assembly's elements in hand (`assembled`, the
/// reading of `bytes`).
async fn judge_read_caller_beef(
    conn: &mut SqliteConnection,
    caller: &ReadOnce,
    bytes: &[u8],
    assembled: &ReadOnce,
    word: &CallerWord<'_>,
) -> Result<()> {
    let raw: Vec<String> = judged_read_set(caller, assembled, &HashSet::new())
        .iter()
        .map(display_hex)
        .collect();
    if raw.is_empty() {
        return Ok(());
    }
    let held: HashSet<Hash32> = store_holds(conn, &raw)
        .await?
        .iter()
        .filter_map(|txid| caller_hash(txid))
        .collect();
    let judged = judged_read_set(caller, assembled, &held);
    if judged.is_empty() {
        return Ok(());
    }
    judge_word(word, bytes, Some(assembled), &|txid| judged.contains(txid)).await
}

/// The wire-order hash of a display txid `store_holds` answered.
fn caller_hash(txid: &str) -> Option<Hash32> {
    let mut hash = [0u8; 32];
    hex::decode_to_slice(txid, &mut hash).ok()?;
    hash.reverse();
    Some(hash)
}

/// Those of `txids` that `beef` holds no bytes of.
fn without_body<'a>(beef: &Beef, txids: impl Iterator<Item = &'a String>) -> Vec<String> {
    let mut txids = txids.peekable();
    if txids.peek().is_none() {
        return Vec::new();
    }
    let bodies = beef.txs().iter().filter(|tx| !tx.is_txid_only());
    let bodies: HashSet<Txid> = bodies.map(BeefTx::txid).collect();
    let held = |txid: &str| crate::txid_text::txid_of(txid).is_some_and(|id| bodies.contains(&id));
    txids.filter(|txid| !held(txid)).cloned().collect()
}

/// The coins named in `inputs` whose transaction `beef` holds no bytes of.
fn bodiless(beef: &Beef, inputs: &[ExtendedInput]) -> Vec<(u32, String)> {
    let without = without_body(beef, inputs.iter().map(|input| &input.txid));
    let bodiless = inputs.iter().filter(|input| without.contains(&input.txid));
    bodiless.map(|i| (i.vin, i.txid.clone())).collect()
}

/// The refusal of the first of `named` whose bytes the store does not hold.
async fn not_in_hand(
    conn: &mut SqliteConnection,
    named: Vec<(u32, String)>,
) -> Result<Option<Error>> {
    for (vin, txid) in named {
        if get_tx_with_proof(&mut *conn, &txid).await?.is_none() {
            return Ok(Some(Error::ValidationError(format!(
                "inputs[{vin}]: the bytes of transaction {txid} are not stored: inputBEEF may carry them"
            ))));
        }
    }
    Ok(None)
}

/// The fault that stands where the walk's BEEF for `roots` is not whole: with
/// the stored bundles the tracker did not answer for (`unread`) it would be,
/// so what is missing is the tracker's answer, never an ancestor (#1091).
/// `None` where it lacks something whatever the headers say.
fn fault_for_unread(beef: &Beef, unread: &Unread, roots: &[String]) -> Option<Error> {
    let (_, fault) = unread.first()?;
    let mut whole = Gathered::of(beef.clone());
    for (bundle, _) in unread {
        whole.merge(bundle).ok()?;
    }
    let mut whole = whole.build().ok()?;
    let holds = |root: &String| whole.find_txid_text(root).is_some();
    if !roots.iter().all(holds) {
        return None;
    }
    prune_beef_to_roots(&mut whole, roots).ok()?;
    whole.sort_txs();
    let whole = whole.verify_valid(true).valid;
    whole.then(|| tracker_fault(fault.clone()))
}

/// `fault_for_unread` in place of a walk's refusal of a row it came to only
/// because a bundle was left out: a `failed` ancestor, or bytes it cannot
/// use. Any other error stands.
fn fault_for_refusal(refusal: Error, beef: &Beef, unread: &Unread, roots: &[String]) -> Error {
    match refusal {
        Error::FailedAncestor { .. } | Error::TransactionError(_) => {
            fault_for_unread(beef, unread, roots).unwrap_or(refusal)
        }
        other => other,
    }
}

/// Why a change coin cannot be spent now (`change_coin_gap`).
pub(super) struct CoinGap {
    /// The ancestors not stored.
    missing: Vec<String>,
    /// The tracker's fault, where its answer is all the coin lacks (#1091).
    fault: Option<Error>,
    /// The payment `failed` in this wallet it stands on.
    failed: Option<String>,
}

impl CoinGap {
    pub(super) fn missing(&self) -> &[String] {
        &self.missing
    }

    /// Is the tracker's answer all the coin lacks?
    pub(super) fn is_fault(&self) -> bool {
        self.fault.is_some()
    }

    /// The failed payment the coin stands on, where that is its gap.
    pub(super) fn failed(&self) -> Option<&String> {
        self.failed.as_ref()
    }

    /// The call's error where `coin` alone covers the action.
    pub(super) fn into_error(self, coin: &AllocatedChangeInput) -> Error {
        if let Some(txid) = self.failed {
            return Error::FailedAncestor { txid };
        }
        self.fault.unwrap_or_else(|| Error::UnspendableCoin {
            outpoint: format!("{}.{}", coin.txid, coin.vout),
            missing: self.missing,
        })
    }
}

/// The gap in a change coin's stored ancestry: the BEEF for `txid` alone,
/// walked from stored bytes as `build_input_beef` walks it, is invalid.
/// Returns the ancestors it lacks (the coin's own txid when its bytes are
/// not stored, or when the walk reaches no proof with no input missing), with
/// the tracker's fault where that is all it lacks, the failed payment it stands
/// on (`over_failed`), or `None` when the coin's BEEF is complete.
pub(super) async fn change_coin_gap(
    conn: &mut SqliteConnection,
    writer: Option<&SqlitePool>,
    tracker: Option<&dyn ChainTracker>,
    txid: &str,
) -> Result<Option<CoinGap>> {
    let roots = [txid.to_string()];
    let gap = |missing, fault| {
        let failed = None;
        Ok(Some(CoinGap {
            missing,
            fault,
            failed,
        }))
    };
    let stands_on = |failed| {
        Ok(Some(CoinGap {
            missing: Vec::new(),
            fault: None,
            failed: Some(failed),
        }))
    };
    let mut unread = Unread::new();
    let mut gathered = Gathered::of(Beef::new());
    let mut pending = vec![(txid.to_string(), 0)];
    let mut processed = HashSet::new();
    let walked = walk_noting_unread(
        &mut *conn,
        writer,
        &mut gathered,
        &mut pending,
        &mut processed,
        None,
        tracker,
        Some(&mut unread),
    )
    .await;
    let mut beef = match (walked, gathered.build()) {
        (Ok(()), built) => built?,
        // The coin's own transaction is not stored.
        (Err(Error::TransactionError(_)), built) => {
            let fault = built
                .ok()
                .and_then(|b| fault_for_unread(&b, &unread, &roots));
            return gap(roots.to_vec(), fault);
        }
        // Over a failed payment, or come to its row only for want of the
        // tracker's answer: another coin may pay either way.
        (Err(Error::FailedAncestor { txid }), built) => {
            let fault = built
                .ok()
                .and_then(|b| fault_for_unread(&b, &unread, &roots));
            return match fault {
                Some(fault) => gap(roots.to_vec(), Some(fault)),
                None => stands_on(txid),
            };
        }
        (Err(e), _) => return Err(e),
    };
    prune_beef_to_roots(&mut beef, &roots)?;
    let proofs = Proofs { writer, tracker };
    if let Some(txid) = failed_in(&mut *conn, proofs, &mut beef, &roots).await? {
        return match fault_for_unread(&beef, &unread, &roots) {
            Some(fault) => gap(roots.to_vec(), Some(fault)),
            None => stands_on(txid),
        };
    }
    // Judged in the order `to_binary` writes, as the assembly above is.
    beef.sort_txs();
    if beef.verify_valid(true).valid {
        return Ok(None);
    }
    let fault = fault_for_unread(&beef, &unread, &roots);
    let missing = beef.sort_txs().missing_inputs;
    if missing.is_empty() {
        return gap(roots.to_vec(), fault);
    }
    gap(crate::txid_text::texts(&missing), fault)
}
#[cfg(test)]
#[path = "tests/beef_inputs.rs"]
mod beef_inputs;

#[cfg(test)]
#[path = "tests/beef_options.rs"]
mod beef_options;

#[cfg(test)]
#[path = "tests/beef_ancestry.rs"]
mod beef_ancestry;

#[cfg(test)]
#[path = "tests/beef_stubs.rs"]
mod beef_stubs;

#[cfg(test)]
#[path = "tests/beef_read_once.rs"]
mod beef_read_once;

#[cfg(test)]
#[path = "tests/bundle_bytes.rs"]
mod bundle_bytes;
#[cfg(test)]
#[path = "tests/bundle_shapes.rs"]
mod bundle_shapes;
#[cfg(test)]
#[path = "tests/bundle_work.rs"]
mod bundle_work;
#[cfg(test)]
#[path = "tests/gathered.rs"]
mod gathered_tests;
