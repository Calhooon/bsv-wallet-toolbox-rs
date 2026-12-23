//! The sync door, when it refuses a peer's proof row (its path does not
//! prove its own bytes, BRC-237, `proof_leaf`): the chunk's transaction and
//! request that name it are stored without the link and without a word that
//! says proven or completed (the transaction `unproven`, the request
//! `unmined`), so the proof task asks for the proof as for any; nothing of
//! the chunk is lost and the sync does not fail. An honest chunk is stored
//! as sent. The door compares the row's root with the root its path
//! computes as bytes, either case.

use super::process_sync_chunk_internal;
use crate::storage::{
    RequestSyncChunkArgs, StorageSqlx, SyncChunk, SyncOffset, WalletStorageWriter,
};

const AT: &str = "2026-11-03T00:00:00Z";

fn args(identity_key: &str) -> RequestSyncChunkArgs {
    RequestSyncChunkArgs {
        offsets: Vec::<SyncOffset>::new(),
        max_items: u32::MAX,
        max_rough_size: 100_000,
        since: None,
        identity_key: identity_key.to_string(),
        from_storage_identity_key: "c".repeat(66),
        to_storage_identity_key: "a".repeat(66),
    }
}

/// A chunk of one proof row of a parsing transaction of `len` bytes (its
/// root worded by `word`), a request and a transaction naming it, both
/// `completed`.
fn chunk(identity_key: &str, len: usize, word: fn(&str) -> String) -> (SyncChunk, String) {
    let raw = crate::proof_leaf::tx_of_len(len, 0x5d);
    let txid = crate::proof_leaf::txid_of(&raw);
    let (path, root) = crate::proof_leaf::honest_path(&txid, 1);
    let chunk = serde_json::from_value(serde_json::json!({
        "fromStorageIdentityKey": "c".repeat(66),
        "toStorageIdentityKey": "a".repeat(66),
        "userIdentityKey": identity_key,
        "provenTxs": [{"provenTxId": 7, "txid": txid, "height": 1, "index": 0,
            "blockHash": "f".repeat(64), "merkleRoot": word(&root),
            "merklePath": path.to_binary().unwrap(), "rawTx": raw,
            "createdAt": AT, "updatedAt": AT}],
        "provenTxReqs": [{"provenTxReqId": 7, "provenTxId": 7, "txid": txid,
            "status": "completed", "history": "{}", "notify": "{}", "rawTx": raw,
            "createdAt": AT, "updatedAt": AT}],
        "transactions": [{"transactionId": 7, "userId": 1, "txid": txid,
            "status": "completed", "reference": "cmVmLTc=", "description": "a synced row",
            "satoshis": 1, "version": 1, "lockTime": 0, "rawTx": raw,
            "isOutgoing": false, "proofTxid": "7", "createdAt": AT, "updatedAt": AT}],
    }))
    .unwrap();
    (chunk, txid)
}

/// What the store holds after the chunk (or, `split`, after its proof row
/// alone and then its other rows, the peer's ids the store's): the sync's
/// answer, the proof rows of the txid, the transaction's status and link,
/// the request's.
async fn synced_as(len: usize, word: fn(&str) -> String, split: bool) -> String {
    let storage = StorageSqlx::in_memory().await.unwrap();
    storage.migrate("refused", &"a".repeat(66)).await.unwrap();
    storage.make_available().await.unwrap();
    let identity_key = "b".repeat(66);
    let (mut chunk, txid) = chunk(&identity_key, len, word);
    let mut chunks = vec![];
    if split {
        let mut proof = chunk.clone();
        proof.proven_tx_reqs = None;
        proof.transactions = None;
        for p in proof.proven_txs.iter_mut().flatten() {
            p.proven_tx_id = 1;
        }
        chunk.proven_txs = None;
        for r in chunk.proven_tx_reqs.iter_mut().flatten() {
            r.proven_tx_id = Some(1);
        }
        for t in chunk.transactions.iter_mut().flatten() {
            t.proof_txid = Some("1".to_string());
        }
        chunks.push(proof);
    }
    chunks.push(chunk);
    storage.find_or_insert_user(&identity_key).await.unwrap();
    let mut answer = String::new();
    for chunk in chunks {
        answer = match process_sync_chunk_internal(
            &storage,
            args(&identity_key),
            chunk,
            &mut crate::storage::SyncMap::default(),
        )
        .await
        {
            Ok(_) => "ok".to_string(),
            Err(e) => format!("error: {e}"),
        };
    }
    let proofs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM proven_txs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(storage.pool())
        .await
        .unwrap();
    let tx: Option<(String, Option<i64>)> =
        sqlx::query_as("SELECT status, proven_tx_id FROM transactions WHERE txid = ?")
            .bind(&txid)
            .fetch_optional(storage.pool())
            .await
            .unwrap();
    let req: Option<(String, Option<i64>)> =
        sqlx::query_as("SELECT status, proven_tx_id FROM proven_tx_reqs WHERE txid = ?")
            .bind(&txid)
            .fetch_optional(storage.pool())
            .await
            .unwrap();
    let cell = format!("{answer} proofs {proofs} tx {tx:?} req {req:?}");
    println!("CELL sync {len} bytes: {cell}");
    cell
}

async fn synced(len: usize, word: fn(&str) -> String) -> String {
    synced_as(len, word, false).await
}

fn as_computed(root: &str) -> String {
    root.to_string()
}

fn upper(root: &str) -> String {
    root.to_ascii_uppercase()
}

#[tokio::test]
async fn a_refused_proof_row_leaves_its_naming_rows_unproven_and_unlinked() {
    assert_eq!(
        synced(64, as_computed).await,
        r#"ok proofs 0 tx Some(("unproven", None)) req Some(("unmined", None))"#
    );
}

#[tokio::test]
async fn an_honest_chunk_is_stored_as_sent() {
    assert_eq!(
        synced(65, as_computed).await,
        r#"ok proofs 1 tx Some(("completed", Some(1))) req Some(("completed", Some(1)))"#
    );
}

/// The proof row in one chunk, the rows naming it in the next, the ids
/// lined up: stored as sent.
#[tokio::test]
async fn an_honest_chunk_after_its_proof_row_is_stored_as_sent() {
    assert_eq!(
        synced_as(65, as_computed, true).await,
        r#"ok proofs 1 tx Some(("completed", Some(1))) req Some(("completed", Some(1)))"#
    );
}

/// The refused proof row in one chunk, the rows naming it in the next.
#[tokio::test]
async fn rows_naming_a_proof_row_refused_in_an_earlier_chunk_are_unproven() {
    assert_eq!(
        synced_as(64, as_computed, true).await,
        r#"ok proofs 0 tx Some(("unproven", None)) req Some(("unmined", None))"#
    );
}

#[tokio::test]
async fn a_root_worded_in_capitals_is_the_same_root() {
    assert_eq!(
        synced(65, upper).await,
        r#"ok proofs 1 tx Some(("completed", Some(1))) req Some(("completed", Some(1)))"#
    );
}
