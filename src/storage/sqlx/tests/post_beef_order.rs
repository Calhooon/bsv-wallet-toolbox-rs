use super::{compute_txid, stored_post_beef, StoredPost};
use crate::services::mock::MockWalletServices;
use crate::storage::sqlx::StorageSqlx;
use crate::storage::traits::{WalletStorageProvider, WalletStorageWriter};
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{
    Beef, BeefTx, MerklePath, MerklePathLeaf, Transaction, TransactionInput, TransactionOutput,
    BEEF_V1,
};
use chrono::Utc;
use std::sync::Arc;

// A post-Genesis mainnet proof, where every era of the node's word lies
// (#426). processAction judges none of the post's unproven spends: they are
// the store's, judged at their own door (the one-door rule, #454).
const PROOF_HEIGHT: u32 = bsv_rs::script::ProtocolEra::MAINNET_GENESIS_HEIGHT + 100;

fn raw_spending(txid: &str) -> Vec<u8> {
    let mut transaction = Transaction::new();
    transaction
        .inputs_mut()
        .push(TransactionInput::new(crate::tid(txid), 0));
    transaction.outputs_mut().push(TransactionOutput::new(
        1_000,
        LockingScript::from_hex("51").unwrap(),
    ));
    transaction.to_binary()
}

async fn assert_restored_ancestor_order(trimmed: bool) {
    let post_storage = StorageSqlx::in_memory().await.unwrap();
    post_storage
        .migrate("post-order", "test-key")
        .await
        .unwrap();
    let post_services = Arc::new(MockWalletServices::new());
    post_storage.set_services(post_services.clone());

    let ancestor_raw = raw_spending(&"11".repeat(32));
    let ancestor_txid = compute_txid(&ancestor_raw);
    let parent_raw = raw_spending(&ancestor_txid);
    let parent_txid = compute_txid(&parent_raw);
    let child_raw = raw_spending(&parent_txid);
    let child_txid = compute_txid(&child_raw);
    let proof = MerklePath {
        block_height: PROOF_HEIGHT,
        path: vec![vec![MerklePathLeaf::new_txid(
            0,
            crate::tid(&ancestor_txid),
        )]],
    };
    let recorded_at = Utc::now();
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, \
         raw_tx, created_at, updated_at) VALUES (?, ?, 0, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&ancestor_txid)
    .bind(PROOF_HEIGHT)
    .bind("00".repeat(32))
    .bind(&ancestor_txid)
    .bind(proof.to_binary().unwrap())
    .bind(&ancestor_raw)
    .bind(recorded_at)
    .bind(recorded_at)
    .execute(post_storage.writer())
    .await
    .unwrap();

    let mut input_beef = Beef::new();
    if trimmed {
        input_beef.merge_bump(proof);
        input_beef.merge_txid_only(crate::tid(&ancestor_txid));
    }
    input_beef.merge_raw_tx(parent_raw, None).unwrap();
    let post = StoredPost {
        txid: child_txid.clone(),
        transaction_id: None,
        request_id: None,
        history: String::new(),
        status: "sending",
        raw_tx: Some(child_raw),
        input_beef: Some(input_beef.to_binary().unwrap()),
        to_right: false,
    };
    let (emitted, _) = stored_post_beef(&post_storage, &[post]).await.unwrap();
    let mut received = Beef::from_binary(&emitted).unwrap();

    // Judge the emitted order directly, without sorting in the receiver.
    assert!(received.verify_valid(false).valid);
    assert_eq!(received.version, BEEF_V1);
    assert_eq!(
        received.txs().iter().map(BeefTx::txid).collect::<Vec<_>>(),
        [ancestor_txid, parent_txid, child_txid]
    );
    assert!(received.txs().iter().all(|tx| !tx.is_txid_only()));
    assert_eq!(post_services.call_count("get_raw_tx"), 0);
    assert_eq!(post_services.call_count("get_merkle_path"), 0);
    assert_eq!(post_services.call_count("post_beef"), 0);
}

#[tokio::test]
async fn post_beef_restores_trimmed_ancestor_in_brc62_order() {
    assert_restored_ancestor_order(true).await;
}

#[tokio::test]
async fn post_beef_restores_missing_ancestor_in_brc62_order() {
    assert_restored_ancestor_order(false).await;
}

/// The posted bytes name no path on an ancestor of exactly 64 bytes, though
/// the ancestors restored after the prune bring a path that carries it; its
/// 65-byte twin keeps the path.
#[tokio::test]
async fn the_post_names_no_path_on_a_64_byte_ancestor() {
    for (len, proven) in [(64, false), (65, true)] {
        let s = StorageSqlx::in_memory().await.unwrap();
        s.migrate("post-sixty-four", "test-key").await.unwrap();
        s.set_services(Arc::new(MockWalletServices::new()));
        // One block: the grandparent and the short parent that spends it.
        let grand = raw_spending(&"11".repeat(32));
        let grand_txid = compute_txid(&grand);
        let mut parent = crate::proof_leaf::tx_of_len(len, 0);
        let mut spent = hex::decode(&grand_txid).unwrap();
        spent.reverse();
        parent[5..37].copy_from_slice(&spent);
        let parent_txid = compute_txid(&parent);
        let path = MerklePath::new(
            PROOF_HEIGHT,
            vec![vec![
                MerklePathLeaf::new_txid(0, crate::tid(&grand_txid)),
                MerklePathLeaf::new_txid(1, crate::tid(&parent_txid)),
            ]],
        )
        .unwrap();
        let root = path
            .compute_root(Some(crate::tid(&grand_txid)))
            .unwrap()
            .to_string();
        sqlx::query(
            "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, \
             raw_tx, created_at, updated_at) VALUES (?, ?, 0, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&grand_txid)
        .bind(PROOF_HEIGHT)
        .bind("00".repeat(32))
        .bind(root)
        .bind(path.to_binary().unwrap())
        .bind(&grand)
        .bind(Utc::now())
        .bind(Utc::now())
        .execute(s.writer())
        .await
        .unwrap();
        // The stored bundle holds the parent alone: the grandparent is
        // restored after the prune, with the path that carries both.
        let mut input_beef = Beef::new();
        input_beef.merge_raw_tx(parent, None).unwrap();
        let child = raw_spending(&parent_txid);
        let post = StoredPost {
            txid: compute_txid(&child),
            transaction_id: None,
            request_id: None,
            history: String::new(),
            status: "sending",
            raw_tx: Some(child),
            input_beef: Some(input_beef.to_binary().unwrap()),
            to_right: false,
        };
        let (bytes, _) = stored_post_beef(&s, &[post]).await.unwrap();
        let posted = Beef::from_binary(&bytes).unwrap();
        let entry = posted.find_txid(crate::tid(&parent_txid)).unwrap();
        let named = entry.bump_index_as_written();
        println!("B5 post, {len} bytes: names a path {named:?}");
        assert_eq!(named.is_some(), proven, "{len} bytes");
        assert!(posted.find_txid(crate::tid(&grand_txid)).is_some());
    }
}
