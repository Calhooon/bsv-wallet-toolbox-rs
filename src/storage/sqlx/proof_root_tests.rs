//! The proof root is required (P0-1, bsv-stack-lean #35): no merkle proof is
//! stored as proven unless a chain tracker confirmed its root at its height,
//! the reference's `validateCanonicalMerklePathResult`
//! (ts-stack@fb1b2da packages/wallet/wallet-toolbox/src/services/getCanonicalMerklePath.ts:17-55),
//! and a stored proof that was never checked is checked once, on the next
//! read that puts it into a BEEF, and demoted when the tracker refutes it.

use std::sync::Arc;

use bsv_rs::transaction::{Beef, MockChainTracker};
use chrono::{Duration, Utc};

use super::create_action::{beef_bfs_walk, compact_stored_beef};
use super::reorg_tests::{
    child_spending, insert_proven, insert_req, open_gate, proven_row, req_state, seed_completed_tx,
    seed_user, single_leaf_bump, storage, tx_state, txid_of, ErrTracker, COINBASE_HEX,
    COINBASE_TXID,
};
use super::StorageSqlx;
use crate::services::mock::{MockResponse, MockWalletServices};
use crate::services::{BlockHeader, GetMerklePathResult, WalletServices};
use crate::storage::traits::{WalletStorageProvider, WalletStorageWriter};
use crate::storage::{MonitorStorage, ProofIngestOutcome};

/// A tracker that knows the given `(height, root)` pairs and nothing else.
fn tracker_with(roots: &[(u32, &str)]) -> MockChainTracker {
    let mut t = MockChainTracker::new(1000);
    for (h, r) in roots {
        t.add_root(*h, r.to_string());
    }
    t
}

/// Store `txid`'s single-leaf proof at `height` through the ingest funnel
/// with a tracker that confirms it, then drop the tracker again. The row is
/// one the wallet checked.
async fn ingest_checked(s: &StorageSqlx, txid: &str, raw: &[u8], height: u32) {
    if req_state(s, txid).await.is_none() {
        insert_req(s, txid, raw, "unmined", 0, None, Utc::now()).await;
    }
    s.set_chain_tracker(Arc::new(tracker_with(&[(height, txid)])))
        .await;
    let out = s
        .ingest_merkle_proof(
            txid,
            &single_leaf_bump(height, txid),
            height,
            &"c".repeat(64),
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(out, ProofIngestOutcome::Ingested(_)),
        "precondition: stored through the funnel, got {out:?}"
    );
    s.clear_chain_tracker().await;
}

pub(super) async fn walk(s: &StorageSqlx, root: &str, tracker: Option<&MockChainTracker>) -> Beef {
    let mut conn = s.pool().acquire().await.unwrap();
    let mut beef = Beef::new();
    let mut pending = vec![(root.to_string(), 0usize)];
    let mut processed = std::collections::HashSet::new();
    beef_bfs_walk(
        &mut conn,
        Some(s.writer()),
        &mut beef,
        &mut pending,
        &mut processed,
        Some(s),
        tracker.map(|t| t as &dyn bsv_rs::transaction::ChainTracker),
    )
    .await
    .unwrap();
    beef
}

// =============================================================================
// Ingest: no tracker, no proof
// =============================================================================

/// The witness of the gap. A storage with no chain tracker receives a BUMP
/// for a transaction it holds: the proof is refused with a named outcome,
/// nothing is written, the request stays unmined. Before the fix the proof
/// was stored and the request completed (`[SRC] bsv-wallet-toolbox-rs@00c1634
/// src/storage/sqlx/storage_sqlx.rs:2677-2695`).
#[tokio::test]
async fn a_trackerless_storage_refuses_a_bump_and_the_row_stays_unproven() {
    let s = storage().await;
    let txid = COINBASE_TXID;
    insert_req(
        &s,
        txid,
        &hex::decode(COINBASE_HEX).unwrap(),
        "unmined",
        0,
        None,
        Utc::now(),
    )
    .await;
    open_gate(&s, 100).await;

    // A root no chain has: any header the sender likes.
    let out = s
        .ingest_merkle_proof(
            txid,
            &single_leaf_bump(100, txid),
            100,
            &"f".repeat(64),
            None,
        )
        .await
        .unwrap();

    // Compared by name so this witness compiles, and fails on behavior,
    // against the crate before the fix.
    assert_eq!(
        format!("{out:?}"),
        "TrackerUnavailable",
        "a storage that cannot verify refuses"
    );
    assert!(
        proven_row(&s, txid).await.is_none(),
        "nothing is stored as proven"
    );
    let (status, attempts, linked, _) = req_state(&s, txid).await.unwrap();
    assert_eq!(status, "unmined", "the request stays unproven");
    assert_eq!(attempts, 0, "a refusal is not an attempt");
    assert!(linked.is_none());
}

/// The second door of the same gap: the BEEF walk's own proof fetch
/// (`create_action.rs` `fetch_and_store_merkle_path`) stored a provider's
/// path unchecked when no tracker was wired. Refused the same way.
#[tokio::test]
async fn the_walks_own_fetch_with_no_tracker_stores_nothing() {
    let s = storage().await;
    let txid = COINBASE_TXID;
    let raw = hex::decode(COINBASE_HEX).unwrap();
    insert_req(
        &s,
        txid,
        &raw,
        "unmined",
        0,
        None,
        Utc::now() - Duration::hours(1),
    )
    .await;
    let services = MockWalletServices::builder()
        .get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
            name: Some("mock".to_string()),
            merkle_path: Some(hex::encode(single_leaf_bump(100, txid))),
            header: Some(BlockHeader {
                version: 0x20000000,
                previous_hash: "p".repeat(64),
                merkle_root: txid.to_string(),
                time: 1_700_000_000,
                bits: 0,
                nonce: 0,
                hash: "a".repeat(64),
                height: 100,
            }),
            error: None,
            notes: vec![],
        }))
        .build();
    s.set_services(Arc::new(services) as Arc<dyn WalletServices>);
    open_gate(&s, 100).await;

    let beef = walk(&s, txid, None).await;

    let subject = beef
        .find_txid(crate::tid(txid))
        .expect("the subject rides in the BEEF");
    assert!(
        subject.bump_index().is_none(),
        "an unverifiable fetched proof is not attached"
    );
    assert!(
        proven_row(&s, txid).await.is_none(),
        "an unverifiable fetched proof is never stored"
    );
    assert_eq!(req_state(&s, txid).await.unwrap().0, "unmined");
}

/// With a tracker: a BUMP whose root is in the active chain is stored; one
/// whose root is not is refused and nothing is written. The reference keeps
/// a path only when `isValidRootForHeight` answers true
/// (getCanonicalMerklePath.ts:39).
#[tokio::test]
async fn with_a_tracker_an_active_root_is_stored_and_an_inactive_one_refused() {
    let s = storage().await;
    let raw = hex::decode(COINBASE_HEX).unwrap();
    let txid = COINBASE_TXID;
    insert_req(&s, txid, &raw, "unmined", 0, None, Utc::now()).await;
    open_gate(&s, 200).await;
    s.set_chain_tracker(Arc::new(tracker_with(&[(100, txid)])))
        .await;

    // Not in the active chain: the tracker knows no such root at 150.
    let out = s
        .ingest_merkle_proof(
            txid,
            &single_leaf_bump(150, txid),
            150,
            &"f".repeat(64),
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(out, ProofIngestOutcome::InvalidMerkleRoot { .. }),
        "got {out:?}"
    );
    assert!(proven_row(&s, txid).await.is_none());
    assert_eq!(req_state(&s, txid).await.unwrap().0, "unmined");

    // In the active chain: stored and completed.
    let out = s
        .ingest_merkle_proof(
            txid,
            &single_leaf_bump(100, txid),
            100,
            &"a".repeat(64),
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(out, ProofIngestOutcome::Ingested(_)),
        "got {out:?}"
    );
    assert_eq!(proven_row(&s, txid).await.unwrap().0, 100);
    assert_eq!(req_state(&s, txid).await.unwrap().0, "completed");
}

// =============================================================================
// Stored before the fix: checked once on read
// =============================================================================

/// A row stored as proven without a check (written before this fix, or
/// merged by sync) whose root the tracker refutes is demoted on the next
/// read that puts it into a BEEF: the transaction is unproven again, its
/// request unmined with its bytes, and the BEEF carries the raw leg.
#[tokio::test]
async fn an_unchecked_stored_proof_is_demoted_on_read_when_its_root_is_not_active() {
    let s = storage().await;
    let (user_id, _) = seed_user(&s).await;
    let parent_raw = hex::decode(COINBASE_HEX).unwrap();
    let child_raw = child_spending(COINBASE_TXID);
    let child_txid = txid_of(&child_raw);
    open_gate(&s, 1000).await;
    ingest_checked(&s, COINBASE_TXID, &parent_raw, 1).await;
    // Stored as proven at 500 with no check: the gap's own residue.
    let ptx = insert_proven(
        &s,
        &child_txid,
        500,
        &"o".repeat(64),
        &child_raw,
        &single_leaf_bump(500, &child_txid),
    )
    .await;
    seed_completed_tx(&s, user_id, &child_txid, Some(ptx), Some(&child_raw)).await;
    s.set_chain_tracker(Arc::new(tracker_with(&[(1, COINBASE_TXID)])))
        .await;

    let tracker = tracker_with(&[(1, COINBASE_TXID)]);
    let beef = walk(&s, &child_txid, Some(&tracker)).await;

    let child = beef
        .find_txid(crate::tid(&child_txid))
        .expect("the child rides");
    assert!(
        child.bump_index().is_none(),
        "the refuted bump is not attached"
    );
    assert!(
        beef.find_txid(crate::tid(COINBASE_TXID))
            .and_then(|t| t.bump_index())
            .is_some(),
        "the parent's checked proof terminates the walk"
    );
    assert!(
        proven_row(&s, &child_txid).await.is_none(),
        "the never-checked refuted proof is demoted"
    );
    let (status, linked, _) = tx_state(&s, &child_txid).await;
    assert_eq!(status, "unproven");
    assert!(linked.is_none());
    let (req_status, _, _, req_raw) = req_state(&s, &child_txid).await.unwrap();
    assert_eq!(req_status, "unmined", "re-proved the normal way");
    assert_eq!(req_raw, child_raw, "the bytes survive");
}

/// The same of a received payment: a proof nobody checked says of no block
/// that it held the payment, so it is held where the store knows no other
/// word of it, and counted where it knows a node's.
#[tokio::test]
async fn an_unchecked_proof_refuted_on_read_leaves_a_received_payment_to_its_other_words() {
    use crate::storage::{ReceivedState, ReceivedWord, WalletStorageReader};
    for (word, status, state, stands_on) in [
        (
            None,
            "sending",
            ReceivedState::Held,
            ReceivedWord::NoBroadcaster,
        ),
        (
            Some("seen"),
            "unproven",
            ReceivedState::Taken,
            ReceivedWord::Node,
        ),
    ] {
        let s = storage().await;
        let (user_id, auth) = seed_user(&s).await;
        let raw = child_spending(COINBASE_TXID);
        let txid = txid_of(&raw);
        open_gate(&s, 1000).await;
        let parent = hex::decode(COINBASE_HEX).unwrap();
        ingest_checked(&s, COINBASE_TXID, &parent, 1).await;
        let path = single_leaf_bump(500, &txid);
        let proof = insert_proven(&s, &txid, 500, &"o".repeat(64), &raw, &path).await;
        seed_completed_tx(&s, user_id, &txid, Some(proof), Some(&raw)).await;
        sqlx::query("UPDATE transactions SET is_outgoing = 0 WHERE txid = ?")
            .bind(&txid)
            .execute(s.writer())
            .await
            .unwrap();
        s.record_broadcast_seen(&txid, "chain", "mined")
            .await
            .unwrap();
        if let Some(word) = word {
            s.record_broadcast_seen(&txid, "arc", word).await.unwrap();
        }
        let tracker = tracker_with(&[(1, COINBASE_TXID)]);
        s.set_chain_tracker(Arc::new(tracker_with(&[(1, COINBASE_TXID)])))
            .await;

        walk(&s, &txid, Some(&tracker)).await;

        assert!(proven_row(&s, &txid).await.is_none());
        assert_eq!(tx_state(&s, &txid).await.0, status, "{word:?}");
        assert_eq!(req_state(&s, &txid).await.unwrap().0, "unmined");
        let standing = s.received_standing(&auth, &txid).await.unwrap().unwrap();
        assert_eq!((standing.state, standing.word), (state, stands_on));
    }
}

/// The same read with no tracker anywhere cannot decide: the row is kept
/// and the bump attached as before (the recipient verifies the BEEF), and
/// it stays unchecked for the next read that has a tracker.
#[tokio::test]
async fn an_unchecked_stored_proof_is_kept_when_no_tracker_can_decide() {
    let s = storage().await;
    let raw = hex::decode(COINBASE_HEX).unwrap();
    insert_proven(
        &s,
        COINBASE_TXID,
        500,
        &"o".repeat(64),
        &raw,
        &single_leaf_bump(500, COINBASE_TXID),
    )
    .await;

    let beef = walk(&s, COINBASE_TXID, None).await;
    assert!(beef
        .find_txid(crate::tid(COINBASE_TXID))
        .and_then(|t| t.bump_index())
        .is_some());
    assert!(proven_row(&s, COINBASE_TXID).await.is_some());

    // A later read with a tracker that refutes it: now it is demoted.
    let tracker = tracker_with(&[]);
    walk(&s, COINBASE_TXID, Some(&tracker)).await;
    assert!(proven_row(&s, COINBASE_TXID).await.is_none());
}

/// An unchecked row whose root IS active is checked once and kept; after
/// that it is a checked row, and a later refutation (a reorg) is the reorg
/// and review tasks' business: the walk skips the bump and demotes nothing.
#[tokio::test]
async fn an_unchecked_active_proof_is_checked_once_then_treated_as_checked() {
    let s = storage().await;
    let raw = hex::decode(COINBASE_HEX).unwrap();
    insert_proven(
        &s,
        COINBASE_TXID,
        500,
        &"o".repeat(64),
        &raw,
        &single_leaf_bump(500, COINBASE_TXID),
    )
    .await;

    let confirms = tracker_with(&[(500, COINBASE_TXID)]);
    let beef = walk(&s, COINBASE_TXID, Some(&confirms)).await;
    assert!(beef
        .find_txid(crate::tid(COINBASE_TXID))
        .and_then(|t| t.bump_index())
        .is_some());
    assert!(proven_row(&s, COINBASE_TXID).await.is_some());

    let refutes = tracker_with(&[]);
    let beef = walk(&s, COINBASE_TXID, Some(&refutes)).await;
    assert!(
        beef.find_txid(crate::tid(COINBASE_TXID))
            .and_then(|t| t.bump_index())
            .is_none(),
        "a refuted bump is never attached"
    );
    assert!(
        proven_row(&s, COINBASE_TXID).await.is_some(),
        "a checked row is demoted only on positive network evidence"
    );
}

/// A row the funnel wrote with a tracker's confirmation is a checked row:
/// a later refutation on read does not demote it.
#[tokio::test]
async fn a_proof_stored_through_the_funnel_is_a_checked_row() {
    let s = storage().await;
    let raw = hex::decode(COINBASE_HEX).unwrap();
    open_gate(&s, 100).await;
    ingest_checked(&s, COINBASE_TXID, &raw, 100).await;

    let refutes = tracker_with(&[]);
    walk(&s, COINBASE_TXID, Some(&refutes)).await;
    assert!(proven_row(&s, COINBASE_TXID).await.is_some());
}

/// The walk's read falls back to the storage's own tracker when its caller
/// passes none (the broadcast rebuild and the BEEF-for-txids path do): an
/// unchecked refuted row is demoted there too.
#[tokio::test]
async fn the_read_check_uses_the_storages_tracker_when_the_caller_passes_none() {
    let s = storage().await;
    let raw = hex::decode(COINBASE_HEX).unwrap();
    insert_proven(
        &s,
        COINBASE_TXID,
        500,
        &"o".repeat(64),
        &raw,
        &single_leaf_bump(500, COINBASE_TXID),
    )
    .await;
    s.set_chain_tracker(Arc::new(tracker_with(&[]))).await;

    walk(&s, COINBASE_TXID, None).await;
    assert!(proven_row(&s, COINBASE_TXID).await.is_none());
}

/// Compaction of a stored input BEEF (the walk's, the broadcast fallback's
/// and the monitor's) is a read that needs the proof: an unchecked stored
/// proof is checked there once, as in the walk. Refuted: demoted and the
/// ancestor stays a raw leg. Confirmed: attached and recorded. No tracker:
/// not attached, left unchecked (P0-1c).
#[tokio::test]
async fn compaction_checks_an_unchecked_proof_once() {
    let raw = hex::decode(COINBASE_HEX).unwrap();
    let stored_beef = || {
        let mut b = Beef::new();
        b.merge_raw_tx(raw.clone(), None).unwrap();
        b
    };
    let attached = |b: &Beef| {
        b.find_txid(crate::tid(COINBASE_TXID))
            .and_then(|t| t.bump_index())
            .is_some()
    };
    async fn seeded(raw: &[u8]) -> StorageSqlx {
        let s = storage().await;
        insert_proven(
            &s,
            COINBASE_TXID,
            500,
            &"o".repeat(64),
            raw,
            &single_leaf_bump(500, COINBASE_TXID),
        )
        .await;
        s
    }
    async fn compact(s: &StorageSqlx, beef: &mut Beef, tracker: Option<&MockChainTracker>) {
        let mut conn = s.pool().acquire().await.unwrap();
        compact_stored_beef(
            &mut conn,
            Some(s.writer()),
            beef,
            tracker.map(|t| t as &dyn bsv_rs::transaction::ChainTracker),
        )
        .await
        .unwrap();
    }

    // Refuted: not attached, demoted.
    let s = seeded(&raw).await;
    let mut beef = stored_beef();
    compact(&s, &mut beef, Some(&tracker_with(&[]))).await;
    assert!(
        !attached(&beef),
        "a refuted unchecked proof is not attached"
    );
    assert!(
        proven_row(&s, COINBASE_TXID).await.is_none(),
        "and is demoted"
    );

    // No tracker: not attached (the ingest would refuse it), kept.
    let s = seeded(&raw).await;
    let mut beef = stored_beef();
    compact(&s, &mut beef, None).await;
    assert!(!attached(&beef));
    assert!(proven_row(&s, COINBASE_TXID).await.is_some());

    // Confirmed: attached, and from then on a checked row (a refutation
    // later does not demote it).
    let s = seeded(&raw).await;
    let mut beef = stored_beef();
    compact(&s, &mut beef, Some(&tracker_with(&[(500, COINBASE_TXID)]))).await;
    assert!(attached(&beef));
    let mut beef = stored_beef();
    compact(&s, &mut beef, Some(&tracker_with(&[]))).await;
    assert!(proven_row(&s, COINBASE_TXID).await.is_some());
}

// =============================================================================
// Compaction refuses what the ingest refuses (P0-1c)
// =============================================================================

/// Compaction writes a proof into a BEEF the wallet keeps or sends; it is a
/// store, so it refuses an unchecked stored proof exactly where the ingest
/// refuses one: no tracker (`TrackerUnavailable`) and a tracker fault
/// (`TrackerError`) attach nothing. The row is kept, unchecked, for a read
/// that has a tracker. Before P0-1c compaction skipped only a refuted proof
/// (`[SRC] bsv-wallet-toolbox-rs@786f401 src/storage/sqlx/storage_sqlx.rs:5097-5118`,
/// `create_action.rs:3261-3270`), so an undecided one was merged unchecked.
#[tokio::test]
async fn compaction_attaches_no_unchecked_proof_without_a_tracker_answer() {
    let raw = hex::decode(COINBASE_HEX).unwrap();
    let err = ErrTracker;
    for (case, tracker) in [
        ("no tracker", None),
        (
            "a tracker fault",
            Some(&err as &dyn bsv_rs::transaction::ChainTracker),
        ),
    ] {
        let s = storage().await;
        insert_proven(
            &s,
            COINBASE_TXID,
            500,
            &"o".repeat(64),
            &raw,
            &single_leaf_bump(500, COINBASE_TXID),
        )
        .await;
        let mut beef = Beef::new();
        beef.merge_raw_tx(raw.clone(), None).unwrap();
        let mut conn = s.pool().acquire().await.unwrap();
        compact_stored_beef(&mut conn, Some(s.writer()), &mut beef, tracker)
            .await
            .unwrap();
        drop(conn);
        assert!(
            beef.find_txid(crate::tid(COINBASE_TXID))
                .and_then(|t| t.bump_index())
                .is_none(),
            "{case}: an unchecked proof is not attached by compaction"
        );
        assert!(
            proven_row(&s, COINBASE_TXID).await.is_some(),
            "{case}: the row is kept for a read that can decide it"
        );
    }
}

/// A raw transaction no input of the subject reaches, padded past the
/// monitor's 1000-byte threshold: dead weight the monitor's compaction
/// prunes once it has upgraded something.
pub(super) fn unreached_filler() -> Vec<u8> {
    let mut raw = Vec::new();
    raw.extend_from_slice(&1u32.to_le_bytes()); // version
    raw.push(1); // vin count
    raw.extend_from_slice(&[0x11; 32]); // prev txid, no such transaction
    raw.extend_from_slice(&0u32.to_le_bytes()); // vout
    raw.push(0); // script len
    raw.extend_from_slice(&0xffff_ffffu32.to_le_bytes()); // sequence
    raw.push(1); // vout count
    raw.extend_from_slice(&0u64.to_le_bytes()); // value
    let script_len: u16 = 1200;
    raw.push(0xfd);
    raw.extend_from_slice(&script_len.to_le_bytes());
    raw.push(0x6a); // OP_RETURN
    raw.extend(vec![0u8; script_len as usize - 1]);
    raw.extend_from_slice(&0u32.to_le_bytes()); // locktime
    raw
}

/// The monitor's compaction (`MonitorStorage::compact_input_beefs`, the
/// `CompactBeef` task and `bsv-wallet compact`) on a storage with no
/// tracker: a completed request's stored input BEEF holds its parent as a
/// raw leg, and `proven_txs` holds an unchecked proof for that parent. The
/// stored BEEF is not rewritten with the proof; the row stays unchecked.
#[tokio::test]
async fn the_monitors_compaction_with_no_tracker_stores_no_unchecked_proof() {
    let s = storage().await;
    let parent_raw = hex::decode(COINBASE_HEX).unwrap();
    let child_raw = child_spending(COINBASE_TXID);
    let child_txid = txid_of(&child_raw);
    insert_proven(
        &s,
        COINBASE_TXID,
        500,
        &"o".repeat(64),
        &parent_raw,
        &single_leaf_bump(500, COINBASE_TXID),
    )
    .await;
    insert_req(
        &s,
        &child_txid,
        &child_raw,
        "completed",
        0,
        None,
        Utc::now(),
    )
    .await;
    let mut stored = Beef::new();
    stored.merge_raw_tx(parent_raw.clone(), None).unwrap();
    stored.merge_raw_tx(unreached_filler(), None).unwrap();
    let stored_bytes = stored.to_binary().unwrap();
    assert!(
        stored_bytes.len() > 1000,
        "precondition: above the threshold"
    );
    sqlx::query("UPDATE proven_tx_reqs SET input_beef = ? WHERE txid = ?")
        .bind(&stored_bytes)
        .bind(&child_txid)
        .execute(s.writer())
        .await
        .unwrap();
    assert!(
        s.get_chain_tracker().await.is_none(),
        "precondition: no tracker"
    );

    let compacted = MonitorStorage::compact_input_beefs(&s).await.unwrap();

    let (after,): (Vec<u8>,) =
        sqlx::query_as("SELECT input_beef FROM proven_tx_reqs WHERE txid = ?")
            .bind(&child_txid)
            .fetch_one(s.pool())
            .await
            .unwrap();
    let after = Beef::from_binary(&after).unwrap();
    assert!(
        after
            .find_txid(crate::tid(COINBASE_TXID))
            .and_then(|t| t.bump_index())
            .is_none(),
        "no unchecked proof is written into a stored BEEF"
    );
    assert_eq!(compacted, 0, "nothing was compacted");
    assert!(proven_row(&s, COINBASE_TXID).await.is_some());

    // With a tracker that confirms the root, the same pass attaches it,
    // records the check and prunes the dead weight.
    s.set_chain_tracker(Arc::new(tracker_with(&[(500, COINBASE_TXID)])))
        .await;
    assert_eq!(MonitorStorage::compact_input_beefs(&s).await.unwrap(), 1);
    let (after,): (Vec<u8>,) =
        sqlx::query_as("SELECT input_beef FROM proven_tx_reqs WHERE txid = ?")
            .bind(&child_txid)
            .fetch_one(s.pool())
            .await
            .unwrap();
    let after = Beef::from_binary(&after).unwrap();
    assert!(after
        .find_txid(crate::tid(COINBASE_TXID))
        .and_then(|t| t.bump_index())
        .is_some());
    assert!(after.txs().len() == 1, "the unreached filler is pruned");
}

// =============================================================================
// No explorer in the proof path (P0-1c)
// =============================================================================

/// The ingest with the tracker `Services` builds by default
/// (`FallbackChainTracker::new(primary, None)` at `services.rs:495` before
/// P0-1c, witnessed with the explorer's URL pointed at a local mock that
/// names the root; `FallbackChainTracker::new(primary)` after, which holds
/// no explorer). The header service is unreachable: the proof is refused
/// as unverifiable (`TrackerError`) and nothing stored. Before P0-1c the
/// explorer's root was taken and the proof stored.
#[tokio::test]
async fn with_the_header_service_down_a_proof_is_refused_never_checked_against_an_explorer() {
    use crate::services::{ChaintracksServiceClient, FallbackChainTracker};

    let s = storage().await;
    let txid = COINBASE_TXID;
    insert_req(
        &s,
        txid,
        &hex::decode(COINBASE_HEX).unwrap(),
        "unmined",
        0,
        None,
        Utc::now(),
    )
    .await;
    open_gate(&s, 100).await;
    let mut woc = mockito::Server::new_async().await;
    let _woc = woc
        .mock("GET", "/block/height/100")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(format!(
            r#"{{"merkleroot":"{txid}","hash":"{}","height":100,"confirmations":100}}"#,
            "0".repeat(64)
        ))
        .create_async()
        .await;
    let primary = ChaintracksServiceClient::from_url("http://127.0.0.1:9");
    let tracker = FallbackChainTracker::new(primary);
    assert!(
        !tracker.break_glass_explorers(),
        "the explorer is unreachable from it"
    );
    s.set_chain_tracker(Arc::new(tracker)).await;

    let out = s
        .ingest_merkle_proof(
            txid,
            &single_leaf_bump(100, txid),
            100,
            &"f".repeat(64),
            None,
        )
        .await
        .unwrap();

    assert!(
        matches!(out, ProofIngestOutcome::TrackerError(_)),
        "unable to verify, never an explorer's word: {out:?}"
    );
    assert!(proven_row(&s, txid).await.is_none(), "nothing is stored");
    assert_eq!(req_state(&s, txid).await.unwrap().0, "unmined");
}

/// The same through `Services` as a wallet builds it (the CLI's
/// `context.rs` wires `services.chaintracks` into storage): the header
/// service unreachable, no break-glass, the proof is refused as
/// unverifiable and nothing is stored. No explorer is reachable from the
/// tracker; the run is offline.
#[tokio::test]
async fn the_services_tracker_with_its_header_service_down_refuses_the_proof() {
    use crate::services::{Chain, Services};

    let s = storage().await;
    let txid = COINBASE_TXID;
    insert_req(
        &s,
        txid,
        &hex::decode(COINBASE_HEX).unwrap(),
        "unmined",
        0,
        None,
        Utc::now(),
    )
    .await;
    open_gate(&s, 100).await;
    let services = Services::with_options(
        Chain::Main,
        crate::services::arcade_test_options().with_chaintracks_url("http://127.0.0.1:9"),
    )
    .unwrap();
    let tracker = services.chaintracks.clone().expect("a tracker");
    assert!(!tracker.break_glass_explorers());
    s.set_chain_tracker(tracker).await;

    let out = s
        .ingest_merkle_proof(
            txid,
            &single_leaf_bump(100, txid),
            100,
            &"f".repeat(64),
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(out, ProofIngestOutcome::TrackerError(_)),
        "got {out:?}"
    );
    assert!(proven_row(&s, txid).await.is_none());
}

/// Break-glass, set on purpose: with the header service down, WhatsOnChain
/// and Bitails are each asked (once) and their agreement decides; the call
/// is the documented, logged exception, never the default.
#[tokio::test]
async fn break_glass_asks_the_explorer_only_when_the_header_service_is_down() {
    use crate::services::{ChaintracksServiceClient, FallbackChainTracker};

    let s = storage().await;
    let txid = COINBASE_TXID;
    insert_req(
        &s,
        txid,
        &hex::decode(COINBASE_HEX).unwrap(),
        "unmined",
        0,
        None,
        Utc::now(),
    )
    .await;
    open_gate(&s, 100).await;
    let mut woc = mockito::Server::new_async().await;
    let asked = woc
        .mock("GET", "/block/height/100")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(format!(r#"{{"merkleroot":"{txid}"}}"#))
        .expect(1)
        .create_async()
        .await;
    // Bitails' block at the height: an 80-byte header carrying the root.
    let mut header = vec![0u8; 80];
    let mut root = hex::decode(txid).unwrap();
    root.reverse();
    header[36..68].copy_from_slice(&root);
    let mut hash = { bsv_rs::primitives::sha256d(&header).to_vec() };
    hash.reverse();
    let confirmed = woc
        .mock("GET", "/bitails/block/height/100")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(format!(
            r#"{{"hash":"{}","height":100,"header":"{}"}}"#,
            hex::encode(hash),
            hex::encode(header)
        ))
        .expect(1)
        .create_async()
        .await;
    let tracker = FallbackChainTracker::with_break_glass_explorers(
        ChaintracksServiceClient::from_url("http://127.0.0.1:9"),
        woc.url(),
        format!("{}/bitails", woc.url()),
    );
    s.set_chain_tracker(Arc::new(tracker)).await;

    let out = s
        .ingest_merkle_proof(
            txid,
            &single_leaf_bump(100, txid),
            100,
            &"f".repeat(64),
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(out, ProofIngestOutcome::Ingested(_)),
        "got {out:?}"
    );
    asked.assert_async().await;
    confirmed.assert_async().await;
}

/// A deployed wallet opened by `make_available()` alone (the way every CLI
/// command opens one) gets migration 005 before its first proof store, and
/// every proof row it held before reads as unchecked.
#[tokio::test]
async fn migration_005_applies_on_open_of_an_existing_004_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wallet.db");
    let path = path.to_str().unwrap().to_string();
    let raw = hex::decode(COINBASE_HEX).unwrap();
    {
        let s = StorageSqlx::open(&path).await.unwrap();
        s.migrate("old-wallet", &"1".repeat(64)).await.unwrap();
        sqlx::query("DROP TABLE proof_root_checks")
            .execute(s.writer())
            .await
            .unwrap();
        // A proof the old code stored unchecked.
        sqlx::query(
            "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx, created_at, updated_at) VALUES (?, 500, 0, ?, ?, ?, ?, ?, ?)",
        )
        .bind(COINBASE_TXID)
        .bind("o".repeat(64))
        .bind(COINBASE_TXID)
        .bind(single_leaf_bump(500, COINBASE_TXID))
        .bind(&raw)
        .bind(Utc::now())
        .bind(Utc::now())
        .execute(s.writer())
        .await
        .unwrap();
        s.pool().close().await;
    }
    let s = StorageSqlx::open(&path).await.unwrap();
    s.make_available().await.unwrap();
    let table: Option<(String,)> = sqlx::query_as(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'proof_root_checks'",
    )
    .fetch_optional(s.pool())
    .await
    .unwrap();
    assert!(table.is_some(), "005 lands on open");

    // The old row is unchecked: the first read with a refuting tracker
    // demotes it.
    walk(&s, COINBASE_TXID, Some(&tracker_with(&[]))).await;
    assert!(proven_row(&s, COINBASE_TXID).await.is_none());

    // And the funnel writes into the new table without error.
    open_gate(&s, 600).await;
    ingest_checked(&s, COINBASE_TXID, &raw, 600).await;
    walk(&s, COINBASE_TXID, Some(&tracker_with(&[]))).await;
    assert!(
        proven_row(&s, COINBASE_TXID).await.is_some(),
        "a funnel-written row is checked"
    );
}
