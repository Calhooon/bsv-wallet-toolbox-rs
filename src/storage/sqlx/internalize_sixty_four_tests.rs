//! The receive door refuses a SUBJECT that serializes to exactly 64 bytes
//! by name, before anything is stored (BRC-237, `crate::proof_leaf`): no
//! merkle path is ever taken as its proof, so the receipt could never
//! complete. The same shape at 65 bytes is received and proven as before.

use super::internalize_action_internal;
use super::tests::{create_test_user, wallet_payment_args};
use crate::proof_leaf::{tx_of_len, txid_of};
use crate::storage::beef_verification::SIXTY_FOUR_BYTE_SUBJECT;
use crate::storage::sqlx::StorageSqlx;
use crate::storage::traits::WalletStorageWriter;
use crate::Error;
use bsv_rs::transaction::{Beef, MerklePath, MockChainTracker};
use std::sync::Arc;

const HEIGHT: u32 = 800_123;

/// A subject of `len` bytes carrying an honest path, a store whose tracker
/// confirms its root, and the door's answer.
async fn receive(len: usize) -> (StorageSqlx, String, crate::Result<()>) {
    let raw = tx_of_len(len, 0x64);
    let txid = txid_of(&raw);
    let bump = MerklePath::from_coinbase_txid(crate::tid(&txid), HEIGHT);
    let root = bump.compute_root(Some(crate::tid(&txid))).unwrap();
    let mut beef = Beef::new();
    let index = beef.merge_bump(bump);
    beef.merge_raw_tx(raw, Some(index)).unwrap();
    let bytes = beef.to_binary_atomic(crate::tid(&txid)).unwrap();

    let storage = StorageSqlx::in_memory().await.unwrap();
    storage
        .migrate("sixty-four", &"0".repeat(64))
        .await
        .unwrap();
    storage.make_available().await.unwrap();
    let mut tracker = MockChainTracker::new(HEIGHT + 6);
    tracker.add_root(HEIGHT, root.to_string());
    storage.set_chain_tracker(Arc::new(tracker)).await;
    crate::storage::MonitorStorage::set_max_acceptable_proof_height(&storage, u32::MAX)
        .await
        .unwrap();
    let user_id = create_test_user(&storage).await;
    let answer = internalize_action_internal(
        &storage,
        user_id,
        wallet_payment_args(bytes, "a subject and its path"),
    )
    .await
    .map(|_| ());
    (storage, txid, answer)
}

async fn count(storage: &StorageSqlx, table: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
        .fetch_one(storage.pool())
        .await
        .unwrap()
}

#[tokio::test]
async fn a_64_byte_subject_is_refused_by_name_and_nothing_is_stored() {
    let (storage, _, answer) = receive(64).await;
    match answer {
        Err(Error::ValidationError(text)) => assert_eq!(text, SIXTY_FOUR_BYTE_SUBJECT),
        other => panic!("expected the refusal by name, got {other:?}"),
    }
    for table in [
        "transactions",
        "outputs",
        "proven_txs",
        "proven_tx_reqs",
        "proof_root_checks",
        "broadcast_seen",
    ] {
        assert_eq!(count(&storage, table).await, 0, "{table}");
    }
}

#[tokio::test]
async fn a_65_byte_subject_is_received_and_proven_by_its_path() {
    let (storage, txid, answer) = receive(65).await;
    answer.unwrap();
    let status: String = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(&txid)
        .fetch_one(storage.pool())
        .await
        .unwrap();
    assert_eq!(status, "completed");
    assert_eq!(count(&storage, "proven_txs").await, 1);
    assert_eq!(count(&storage, "proof_root_checks").await, 1);
}
