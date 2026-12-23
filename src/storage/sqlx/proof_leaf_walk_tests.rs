//! ITEM 6: the create walk's and the compaction's own readings carry no
//! path for a transaction of exactly 64 bytes into a bundle this crate
//! builds (BRC-237, `crate::proof_leaf`), whatever proof row the store
//! holds for it; its 65-byte twin's path rides as today.

use std::collections::HashSet;

use bsv_rs::transaction::{Beef, ChainTracker, MerklePath, MockChainTracker};

use super::create_action::{beef_bfs_walk, compact_stored_beef};
use super::StorageSqlx;
use crate::proof_leaf::{tx_of_len, txid_of};
use crate::storage::traits::WalletStorageWriter;
use crate::tid;

const HEIGHT: u32 = 850_000;

/// A transaction of `len` bytes (61 plus its output script) spending
/// `parent`:0 with a one-byte unlocking script.
fn child_of_len(parent: &str, len: usize) -> Vec<u8> {
    let mut prev = hex::decode(parent).unwrap();
    prev.reverse();
    let mut raw = Vec::new();
    raw.extend_from_slice(&1u32.to_le_bytes());
    raw.push(1);
    raw.extend_from_slice(&prev);
    raw.extend_from_slice(&0u32.to_le_bytes());
    raw.push(1);
    raw.push(0x00);
    raw.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
    raw.push(1);
    raw.extend_from_slice(&1u64.to_le_bytes());
    raw.push((len - 61) as u8);
    raw.extend(std::iter::repeat_n(0x51, len - 61));
    raw.extend_from_slice(&0u32.to_le_bytes());
    assert_eq!(raw.len(), len);
    raw
}

async fn proof_row(s: &StorageSqlx, raw: &[u8], height: u32) {
    let txid = txid_of(raw);
    let path = MerklePath::from_coinbase_txid(tid(&txid), height);
    sqlx::query(
        "INSERT INTO proven_txs (txid,height,idx,block_hash,merkle_root,merkle_path,raw_tx,created_at,updated_at) \
         VALUES (?,?,0,?,?,?,?,datetime('now'),datetime('now'))",
    )
    .bind(&txid)
    .bind(height as i64)
    .bind("e".repeat(64))
    .bind(&txid)
    .bind(path.to_binary().unwrap())
    .bind(raw)
    .execute(s.writer())
    .await
    .unwrap();
}

/// A store holding a proven parent and a child of `len` bytes, both with
/// a stored proof row; the child's txid and the parent's.
async fn store(len: usize) -> (StorageSqlx, String, String, Vec<u8>) {
    let s = StorageSqlx::in_memory().await.unwrap();
    s.migrate("proof-leaf-walk", &"0".repeat(64)).await.unwrap();
    s.make_available().await.unwrap();
    let parent = tx_of_len(100, 0x41);
    let parent_txid = txid_of(&parent);
    let child = child_of_len(&parent_txid, len);
    proof_row(&s, &parent, HEIGHT).await;
    proof_row(&s, &child, HEIGHT + 1).await;
    (s, txid_of(&child), parent_txid, child)
}

#[tokio::test]
async fn the_walk_carries_no_path_for_a_64_byte_transaction() {
    for (len, proven) in [(64, false), (65, true)] {
        let (s, child, parent, _) = store(len).await;
        let tracker = MockChainTracker::always_valid(1_000_000);
        let mut beef = Beef::new();
        let mut pending = vec![(child.clone(), 0usize)];
        let mut processed = HashSet::new();
        let mut conn = s.pool().acquire().await.unwrap();
        beef_bfs_walk(
            &mut conn,
            Some(s.writer()),
            &mut beef,
            &mut pending,
            &mut processed,
            None,
            Some(&tracker as &dyn ChainTracker),
        )
        .await
        .unwrap();
        let entry = beef.find_txid(tid(&child)).expect("the child rides");
        assert_eq!(entry.bump_index().is_some(), proven, "{len} bytes");
        // A 64-byte child rides as raw bytes and its parent is walked, as
        // an unproven one's is.
        assert_eq!(
            beef.find_txid(tid(&parent)).is_some(),
            !proven,
            "{len} bytes"
        );
    }
}

#[tokio::test]
async fn compaction_attaches_no_path_for_a_64_byte_transaction() {
    for (len, proven) in [(64, false), (65, true)] {
        let (s, child, _, raw) = store(len).await;
        let tracker = MockChainTracker::always_valid(1_000_000);
        let mut beef = Beef::new();
        beef.merge_raw_tx(raw, None).unwrap();
        let mut conn = s.pool().acquire().await.unwrap();
        compact_stored_beef(
            &mut conn,
            Some(s.writer()),
            &mut beef,
            Some(&tracker as &dyn ChainTracker),
        )
        .await
        .unwrap();
        let entry = beef.find_txid(tid(&child)).unwrap();
        assert_eq!(entry.bump_index().is_some(), proven, "{len} bytes");
    }
}

/// The prune keeps the parents of a transaction of exactly 64 bytes that a
/// bundle (a stored one, read as it was written) carries linked to a path:
/// no path proves it, so it is walked into as an unproven entry is, and it
/// leaves the prune unlinked. Its 65-byte twin's parent is pruned as today.
#[test]
fn the_prune_keeps_the_parent_of_a_64_byte_entry_a_bundle_carries_linked() {
    for (len, proven) in [(64, false), (65, true)] {
        let parent = tx_of_len(100, 0x42);
        let parent_txid = txid_of(&parent);
        let child = child_of_len(&parent_txid, len);
        let child_txid = txid_of(&child);
        let mut beef = Beef::new();
        let p = beef.merge_bump(MerklePath::from_coinbase_txid(tid(&parent_txid), HEIGHT));
        let c = beef.merge_bump(MerklePath::from_coinbase_txid(tid(&child_txid), HEIGHT + 1));
        beef.merge_raw_tx(parent, Some(p)).unwrap();
        beef.merge_raw_tx(child, Some(c)).unwrap();
        // A third entry no root reaches, so the prune rebuilds.
        beef.merge_raw_tx(tx_of_len(100, 0x43), None).unwrap();
        super::create_action::prune_beef_to_roots(&mut beef, std::slice::from_ref(&child_txid))
            .unwrap();
        let entry = beef.find_txid(tid(&child_txid)).expect("the root rides");
        assert_eq!(entry.bump_index().is_some(), proven, "{len} bytes");
        assert_eq!(
            beef.find_txid(tid(&parent_txid)).is_some(),
            !proven,
            "{len} bytes"
        );
    }
}
