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

/// How the bytes of `beef` carry the entry of `txid`: does it name a path?
/// Read as written, not through the library's own rule
/// (`BeefTx::bump_index`), since another reader of the bytes may not apply
/// it.
fn names_a_path(bytes: &[u8], txid: &str) -> bool {
    Beef::from_binary(bytes)
        .unwrap()
        .find_txid(tid(txid))
        .expect("the entry rides")
        .bump_index_as_written()
        .is_some()
}

/// The create door's linker writes no path on an entry of exactly 64 bytes
/// that a merged bundle's path carries, and the prune takes off one a
/// bundle brought, whether it rebuilds the bundle or keeps it whole.
#[test]
fn the_linker_and_the_prune_write_no_path_on_a_64_byte_entry() {
    for (len, proven) in [(64, false), (65, true)] {
        let parent = tx_of_len(100, 0x44);
        let parent_txid = txid_of(&parent);
        let child = child_of_len(&parent_txid, len);
        let child_txid = txid_of(&child);
        // Unlinked beside a path that carries it as a plain hash.
        let hash = bsv_rs::transaction::MerkleHash::from_hex(&child_txid).unwrap();
        let path = MerklePath::new(
            HEIGHT,
            vec![vec![
                bsv_rs::transaction::MerklePathLeaf::new(0, hash),
                bsv_rs::transaction::MerklePathLeaf::new_txid(1, tid(&"11".repeat(32))),
            ]],
        )
        .unwrap();
        let mut beef = Beef::new();
        beef.merge_raw_tx(parent.clone(), None).unwrap();
        beef.merge_raw_tx(child.clone(), None).unwrap();
        beef.merge_bump(path);
        super::create_action::link_txids_carried_by_bumps(&mut beef);
        let linked = names_a_path(&beef.to_binary().unwrap(), &child_txid);
        println!("PLACE 3 linker, {len} bytes: names a path {linked}");
        assert_eq!(linked, proven, "the linker, {len} bytes");

        for extra in [false, true] {
            let mut beef = Beef::new();
            let index = beef.merge_bump(MerklePath::from_coinbase_txid(tid(&child_txid), HEIGHT));
            beef.merge_raw_tx(parent.clone(), None).unwrap();
            beef.merge_raw_tx(child.clone(), Some(index)).unwrap();
            if extra {
                beef.merge_raw_tx(tx_of_len(100, 0x45), None).unwrap();
            }
            super::create_action::prune_beef_to_roots(&mut beef, std::slice::from_ref(&child_txid))
                .unwrap();
            let linked = names_a_path(&beef.to_binary().unwrap(), &child_txid);
            println!("PLACE 3 prune, {len} bytes, rebuilt {extra}: names a path {linked}");
            assert_eq!(linked, proven, "the prune, {len} bytes, rebuilt {extra}");
        }
    }
}

/// Compaction takes the path off a 64-byte entry a stored bundle was written
/// with: the bundle the send task falls back to is posted as it leaves here.
#[tokio::test]
async fn compaction_takes_a_written_path_off_a_64_byte_entry() {
    for (len, proven) in [(64, false), (65, true)] {
        let (s, child, _, raw) = store(len).await;
        let mut beef = Beef::new();
        let index = beef.merge_bump(MerklePath::from_coinbase_txid(tid(&child), HEIGHT + 1));
        beef.merge_raw_tx(raw, Some(index)).unwrap();
        let mut conn = s.pool().acquire().await.unwrap();
        compact_stored_beef(&mut conn, None, &mut beef, None)
            .await
            .unwrap();
        let named = names_a_path(&beef.to_binary().unwrap(), &child);
        println!("PLACE 3 compaction, {len} bytes: names a path {named}");
        assert_eq!(named, proven, "{len} bytes");
    }
}

/// A held proof row of a transaction of exactly 64 bytes does not hide that
/// its row reads `failed`: the walk refuses the lineage by name, as with no
/// proof row. Its 65-byte twin's proof outranks the word, as before; so does
/// a row of the txid that is not failed.
#[tokio::test]
async fn a_64_byte_proof_row_does_not_hide_a_failed_row() {
    for (len, words, refused) in [
        (64, &["failed"][..], true),
        (64, &["failed", "unproven"][..], false),
        (65, &["failed"][..], false),
    ] {
        let (s, child, _, raw) = store(len).await;
        for (i, word) in words.iter().enumerate() {
            let (user, _) = s
                .find_or_insert_user(&format!("02{:064}", 0))
                .await
                .unwrap();
            sqlx::query(
                "INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,raw_tx,created_at,updated_at) \
                 VALUES (?,?,?,1,0,1,0,'a witness',?,?,datetime('now'),datetime('now'))",
            )
            .bind(user.user_id)
            .bind(word)
            .bind(format!("ref-{i}"))
            .bind(&child)
            .bind(&raw)
            .execute(s.writer())
            .await
            .unwrap();
        }
        let tracker = MockChainTracker::always_valid(1_000_000);
        let mut conn = s.pool().acquire().await.unwrap();
        let walked = beef_bfs_walk(
            &mut conn,
            Some(s.writer()),
            &mut Beef::new(),
            &mut vec![(child.clone(), 0usize)],
            &mut HashSet::new(),
            None,
            Some(&tracker as &dyn ChainTracker),
        )
        .await;
        println!("B6, {len} bytes, rows {words:?}: {walked:?}");
        let named = matches!(&walked, Err(crate::Error::FailedAncestor { txid }) if *txid == child);
        assert_eq!(named, refused, "{len} bytes, rows {words:?}");
        assert_eq!(walked.is_err(), refused, "{len} bytes, rows {words:?}");
    }
}

/// The end of the compaction: a proof merged for one entry of a block names
/// no path on a 64-byte entry of the same block that the path carries.
#[tokio::test]
async fn compaction_ends_with_no_path_on_a_64_byte_entry_a_merge_names() {
    for (len, proven) in [(64, false), (65, true)] {
        let s = StorageSqlx::in_memory().await.unwrap();
        s.migrate("proof-leaf-walk", &"0".repeat(64)).await.unwrap();
        s.make_available().await.unwrap();
        let (entry, sibling) = (tx_of_len(len, 0x46), tx_of_len(100, 0x47));
        let (entry_txid, sibling_txid) = (txid_of(&entry), txid_of(&sibling));
        proof_row(&s, &sibling, HEIGHT).await;
        let path = path_of_two(&entry_txid, &sibling_txid);
        sqlx::query("UPDATE proven_txs SET merkle_path = ?")
            .bind(path.to_binary().unwrap())
            .execute(s.writer())
            .await
            .unwrap();
        let tracker = MockChainTracker::always_valid(1_000_000);
        let mut beef = Beef::new();
        beef.merge_raw_tx(entry, None).unwrap();
        beef.merge_raw_tx(sibling, None).unwrap();
        let mut conn = s.pool().acquire().await.unwrap();
        compact_stored_beef(
            &mut conn,
            Some(s.writer()),
            &mut beef,
            Some(&tracker as &dyn ChainTracker),
        )
        .await
        .unwrap();
        let bytes = beef.to_binary().unwrap();
        assert!(names_a_path(&bytes, &sibling_txid), "the sibling is proven");
        let named = names_a_path(&bytes, &entry_txid);
        println!("B5 compaction, {len} bytes: names a path {named}");
        assert_eq!(named, proven, "{len} bytes");
    }
}

/// The path of a block of two transactions, both flagged.
fn path_of_two(first: &str, second: &str) -> MerklePath {
    MerklePath::new(
        HEIGHT,
        vec![vec![
            bsv_rs::transaction::MerklePathLeaf::new_txid(0, tid(first)),
            bsv_rs::transaction::MerklePathLeaf::new_txid(1, tid(second)),
        ]],
    )
    .unwrap()
}

/// Bytes just fetched for a transaction of 64 bytes whose proof row holds
/// none, and that the store could not keep: its path proves nothing by the
/// bytes in hand, so its parent is carried, and it carries no path.
#[tokio::test]
async fn bytes_in_hand_that_the_store_did_not_keep_judge_the_held_path() {
    use crate::services::mock::{MockResponse, MockWalletServices};
    for (len, proven) in [(64, false), (65, true)] {
        for kept in [true, false] {
            let (s, child, parent, raw) = store(len).await;
            let mut statements = vec![
                "UPDATE proven_txs SET raw_tx = x'' WHERE height = 850001",
                "INSERT INTO proof_root_checks (txid, height, merkle_root, checked_at) \
                 SELECT txid, height, merkle_root, datetime('now') FROM proven_txs",
            ];
            if !kept {
                statements.push(
                    "CREATE TRIGGER no_request BEFORE INSERT ON proven_tx_reqs \
                     BEGIN SELECT RAISE(ABORT, 'not kept'); END",
                );
                statements.push(
                    "CREATE TRIGGER no_bytes BEFORE UPDATE ON proven_txs \
                     BEGIN SELECT RAISE(ABORT, 'not kept'); END",
                );
            }
            for statement in statements {
                sqlx::query(statement).execute(s.writer()).await.unwrap();
            }
            let answer = crate::services::GetRawTxResult {
                name: "one".into(),
                txid: child.clone(),
                raw_tx: Some(raw),
                error: None,
                could_not_look: false,
            };
            let services = MockWalletServices::builder()
                .get_raw_tx_response(MockResponse::Success(answer))
                .build();
            crate::storage::WalletStorageProvider::set_services(&s, std::sync::Arc::new(services));
            let tracker = MockChainTracker::always_valid(HEIGHT + 100);
            let mut beef = Beef::new();
            let mut conn = s.pool().acquire().await.unwrap();
            beef_bfs_walk(
                &mut conn,
                Some(s.writer()),
                &mut beef,
                &mut vec![(child.clone(), 0)],
                &mut HashSet::new(),
                Some(&s),
                Some(&tracker as &dyn ChainTracker),
            )
            .await
            .unwrap();
            let entry = beef.find_txid(tid(&child)).unwrap();
            assert_eq!(
                entry.bump_index().is_some(),
                proven,
                "{len} bytes, kept {kept}"
            );
            let above = beef.find_txid(tid(&parent)).is_some();
            assert_eq!(above, !proven, "{len} bytes, kept {kept}: its parent");
        }
    }
}
