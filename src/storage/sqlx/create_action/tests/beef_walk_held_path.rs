//! A path the store holds only inside a transaction's stored bundle (no
//! proof row of the txid) is judged by the bytes beside it
//! (`proof_leaf::proven_by`): attached for a transaction of 65 bytes, as
//! before the rule; for its 64-byte twin the path proves nothing and the
//! transaction rides as raw bytes.
use super::super::*;
use super::*;
use crate::proof_leaf::{tx_of_len, txid_of};
use crate::storage::traits::WalletStorageWriter;
use bsv_rs::transaction::AlwaysValidChainTracker;

/// The walk of a transaction of `len` bytes whose stored bundle carries
/// its path and whose proof row is not stored: does its entry carry a path?
async fn walked_with_path(len: usize) -> bool {
    let storage = StorageSqlx::in_memory().await.unwrap();
    storage.migrate("held-path", "000000").await.unwrap();
    storage.make_available().await.unwrap();
    let raw = tx_of_len(len, 0x42);
    let txid = txid_of(&raw);
    let mut stored = Beef::new();
    let index = stored.merge_bump(MerklePath::from_coinbase_txid(crate::tid(&txid), 900_000));
    stored.merge_raw_tx(raw.clone(), Some(index)).unwrap();
    seed_tx_with_input_beef(&storage, &txid, &stored.to_binary().unwrap(), &raw).await;

    let tracker = AlwaysValidChainTracker::new(950_000);
    let mut beef = Beef::new();
    let mut pending = vec![(txid.clone(), 0)];
    let mut processed = HashSet::new();
    let mut conn = storage.pool().acquire().await.unwrap();
    beef_bfs_walk(
        &mut conn,
        Some(storage.writer()),
        &mut beef,
        &mut pending,
        &mut processed,
        None,
        Some(&tracker as &dyn ChainTracker),
    )
    .await
    .unwrap();
    let proof_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM proven_txs")
        .fetch_one(storage.pool())
        .await
        .unwrap();
    assert_eq!(proof_rows, 0, "no proof row is held");
    beef.find_txid(crate::tid(&txid))
        .expect("the transaction rides")
        .bump_index()
        .is_some()
}

#[tokio::test]
async fn a_path_held_in_a_stored_bundle_is_attached_by_its_bytes() {
    assert!(walked_with_path(65).await);
}

#[tokio::test]
async fn a_path_held_in_a_stored_bundle_proves_nothing_for_64_bytes() {
    assert!(!walked_with_path(64).await);
}
