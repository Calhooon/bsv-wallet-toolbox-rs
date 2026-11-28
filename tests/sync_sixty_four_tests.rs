//! ITEM 5: the sync door and a transaction of exactly 64 bytes (BRC-237:
//! never taken as proven by a merkle path). A peer's proof row for such a
//! transaction is not stored; the chunk's rows that name it are stored as
//! rows whose proof this store does not hold. Its 65-byte twin's proof row
//! is validated and stored as today.
#![cfg(feature = "sqlite")]

use std::sync::Arc;

use bsv_rs::primitives::{sha256d, to_hex};
use bsv_rs::transaction::MerklePath;
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::BlockHeader;
use bsv_wallet_toolbox_rs::storage::entities::*;
use bsv_wallet_toolbox_rs::storage::*;

mod sync_support;
use sync_support::*;

mod sixty_four;

const HEIGHT: u32 = 700;

fn hash_hex(bytes: &[u8]) -> String {
    let mut h = sha256d(bytes);
    h.reverse();
    to_hex(&h)
}

/// The proof row of a transaction of `len` bytes as the only transaction
/// of a block at HEIGHT, and that block's header.
fn mined(len: usize) -> (TableProvenTx, BlockHeader) {
    let raw = sixty_four::tx_of_len(len, 0x51);
    let txid = sixty_four::txid_of(&raw);
    let path = MerklePath::from_coinbase_txid(&txid, HEIGHT);
    let root = path.compute_root(Some(&txid)).unwrap();
    let mut header = BlockHeader {
        version: 1,
        previous_hash: "00".repeat(32),
        merkle_root: root.clone(),
        time: 1_231_006_505,
        bits: 486_604_799,
        nonce: HEIGHT,
        hash: String::new(),
        height: HEIGHT,
    };
    header.hash = hash_hex(&header.to_binary());
    let mut p = proof(1, &txid);
    p.height = HEIGHT as i64;
    p.merkle_path = path.to_binary();
    p.raw_tx = raw;
    p.block_hash = header.hash.clone();
    p.merkle_root = root;
    (p, header)
}

/// A chunk of a peer's proof row of a transaction of `len` bytes, Alice's
/// `completed` transaction row linking it and its `completed` request,
/// applied to a store whose services hold the block. What the store then
/// holds: the answer, proof rows, the transaction's status and link, the
/// request's status and link.
async fn sync(len: usize) -> (String, i64, String, Option<String>, String, Option<String>) {
    let (p, header) = mined(len);
    let services = MockWalletServices::builder().roots_valid(true).build();
    services.set_header_for_height(header);
    let s = store(DST).await;
    s.set_services(Arc::new(services));
    s.find_or_insert_user(ALICE).await.unwrap();
    let mut t = transaction(1, "ref-1", Some(&p.txid));
    t.status = TransactionStatus::Completed;
    t.proof_txid = Some(p.txid.clone());
    t.raw_tx = Some(p.raw_tx.clone());
    let mut r = request(1, &p.txid, Some(1));
    r.status = ProvenTxReqStatus::Completed;
    r.raw_tx = Some(p.raw_tx.clone());
    let mut chunk = chunk_for(ALICE);
    chunk.proven_txs = Some(vec![p.clone()]);
    chunk.transactions = Some(vec![t]);
    chunk.proven_tx_reqs = Some(vec![r]);
    let answer = match s.process_sync_chunk(args_for(ALICE), chunk).await {
        Ok(_) => "ok".to_string(),
        Err(e) => e.to_string(),
    };
    let proofs = count(
        &s,
        &format!("SELECT COUNT(*) FROM proven_txs WHERE txid = '{}'", p.txid),
    )
    .await;
    let (tx_status, tx_link): (String, Option<i64>) =
        ::sqlx::query_as("SELECT status, proven_tx_id FROM transactions WHERE txid = ?")
            .bind(&p.txid)
            .fetch_optional(s.pool())
            .await
            .unwrap()
            .unwrap_or(("none".into(), None));
    let (req_status, req_link): (String, Option<i64>) =
        ::sqlx::query_as("SELECT status, proven_tx_id FROM proven_tx_reqs WHERE txid = ?")
            .bind(&p.txid)
            .fetch_optional(s.pool())
            .await
            .unwrap()
            .unwrap_or(("none".into(), None));
    let seen = (
        answer,
        proofs,
        tx_status,
        tx_link.map(|l| l.to_string()),
        req_status,
        req_link.map(|l| l.to_string()),
    );
    println!("sync, {len} bytes: {seen:?}");
    seen
}

#[tokio::test]
async fn a_peers_proof_row_of_a_64_byte_transaction_is_not_stored() {
    let (answer, proofs, tx_status, tx_link, req_status, req_link) = sync(64).await;
    assert_eq!(answer, "ok", "the chunk is taken");
    assert_eq!(proofs, 0, "no proof row");
    assert_eq!(
        tx_status, "unproven",
        "never completed without a proof here"
    );
    assert_eq!(tx_link, None);
    assert_eq!(
        req_status, "unmined",
        "the proof task's, which asks no path for it"
    );
    assert_eq!(req_link, None);
}

#[tokio::test]
async fn the_65_byte_twins_proof_row_is_stored_as_today() {
    let (answer, proofs, tx_status, tx_link, _, _) = sync(65).await;
    assert_eq!(answer, "ok");
    assert_eq!(proofs, 1);
    assert_eq!(tx_status, "completed");
    assert!(tx_link.is_some());
}
