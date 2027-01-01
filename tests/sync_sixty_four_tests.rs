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
use chrono::{DateTime, Duration, Utc};

mod sixty_four;
use sixty_four::tid;

const ALICE: &str = "02aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SRC: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const DST: &str = "2222222222222222222222222222222222222222222222222222222222222222";

async fn store(sik: &str) -> Arc<StorageSqlx> {
    let s = Arc::new(StorageSqlx::in_memory().await.unwrap());
    s.migrate("rows", sik).await.unwrap();
    s.make_available().await.unwrap();
    s
}

fn args_for(identity: &str) -> RequestSyncChunkArgs {
    RequestSyncChunkArgs {
        from_storage_identity_key: SRC.to_string(),
        to_storage_identity_key: DST.to_string(),
        identity_key: identity.to_string(),
        since: None,
        max_rough_size: 10_000_000,
        max_items: 1000,
        offsets: Vec::new(),
    }
}

fn chunk_for(identity: &str) -> SyncChunk {
    SyncChunk {
        from_storage_identity_key: SRC.to_string(),
        to_storage_identity_key: DST.to_string(),
        user_identity_key: identity.to_string(),
        ..Default::default()
    }
}

async fn count(s: &StorageSqlx, sql: &str) -> i64 {
    ::sqlx::query_scalar(::sqlx::AssertSqlSafe(sql.to_string()))
        .fetch_one(s.pool())
        .await
        .unwrap()
}

fn at(days: i64) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
        + Duration::days(days)
}

fn transaction(id: i64, reference: &str, txid: Option<&str>) -> TableTransaction {
    TableTransaction {
        transaction_id: id,
        user_id: 1,
        txid: txid.map(str::to_string),
        status: TransactionStatus::Unproven,
        reference: reference.to_string(),
        description: "synced".to_string(),
        satoshis: 0,
        version: 1,
        lock_time: 0,
        raw_tx: None,
        input_beef: None,
        is_outgoing: false,
        proof_txid: None,
        created_at: at(0),
        updated_at: at(0),
    }
}

fn proof(id: i64, txid: &str) -> TableProvenTx {
    TableProvenTx {
        proven_tx_id: id,
        txid: txid.to_string(),
        height: 1,
        index: 0,
        block_hash: "e".repeat(64),
        merkle_root: "e".repeat(64),
        merkle_path: vec![0],
        raw_tx: vec![0],
        created_at: at(0),
        updated_at: at(0),
    }
}

fn request(id: i64, txid: &str, proof_id: Option<i64>) -> TableProvenTxReq {
    TableProvenTxReq {
        proven_tx_req_id: id,
        txid: txid.to_string(),
        status: ProvenTxReqStatus::Unmined,
        attempts: 0,
        history: "{}".to_string(),
        notified: false,
        notify: "{}".to_string(),
        raw_tx: Some(vec![1]),
        input_beef: None,
        proven_tx_id: proof_id,
        batch: None,
        created_at: at(0),
        updated_at: at(0),
    }
}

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
    let path = MerklePath::from_coinbase_txid(tid(&txid), HEIGHT);
    let root = path.compute_root(Some(tid(&txid))).unwrap().to_string();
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
    p.merkle_path = path.to_binary().unwrap();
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
    let services = MockWalletServices::builder().build();
    services.set_header_for_height(header);
    let s = store(DST).await;
    s.set_services(Arc::new(services));
    s.find_or_insert_user(ALICE).await.unwrap();
    let mut t = transaction(1, "ref-1", Some(&p.txid));
    t.status = TransactionStatus::Completed;
    t.proof_txid = Some(p.proven_tx_id.to_string());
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

/// What the store holds of `txid`: the transaction's status and whether it
/// is linked, the request's status and whether it is linked, proof rows.
async fn held_rows(s: &StorageSqlx, txid: &str) -> (String, bool, String, bool, i64) {
    let (tx_status, tx_link): (String, Option<i64>) =
        ::sqlx::query_as("SELECT status, proven_tx_id FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_one(s.pool())
            .await
            .unwrap();
    let (req_status, req_link): (String, Option<i64>) =
        ::sqlx::query_as("SELECT status, proven_tx_id FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_one(s.pool())
            .await
            .unwrap();
    let proofs = count(
        s,
        &format!("SELECT COUNT(*) FROM proven_txs WHERE txid = '{txid}'"),
    )
    .await;
    (
        tx_status,
        tx_link.is_some(),
        req_status,
        req_link.is_some(),
        proofs,
    )
}

/// The peer's proof row of a transaction of `len` bytes in one chunk and
/// the rows that name it (Alice's `completed` transaction row and its
/// `completed` request, each carrying the transaction's own bytes) in
/// another, applied in the order `proof_ahead` says.
async fn sync_in_two_chunks(len: usize, proof_ahead: bool) -> (String, bool, String, bool, i64) {
    let (p, header) = mined(len);
    let services = MockWalletServices::builder().build();
    services.set_header_for_height(header);
    let s = store(DST).await;
    s.set_services(Arc::new(services));
    s.find_or_insert_user(ALICE).await.unwrap();
    let mut t = transaction(1, "ref-1", Some(&p.txid));
    t.status = TransactionStatus::Completed;
    t.proof_txid = Some(p.proven_tx_id.to_string());
    t.raw_tx = Some(p.raw_tx.clone());
    let mut r = request(1, &p.txid, Some(1));
    r.status = ProvenTxReqStatus::Completed;
    r.raw_tx = Some(p.raw_tx.clone());
    let mut proofs = chunk_for(ALICE);
    proofs.proven_txs = Some(vec![p.clone()]);
    let mut rows = chunk_for(ALICE);
    rows.transactions = Some(vec![t]);
    rows.proven_tx_reqs = Some(vec![r]);
    let order = if proof_ahead {
        [proofs, rows]
    } else {
        [rows, proofs]
    };
    for chunk in order {
        s.process_sync_chunk(args_for(ALICE), chunk).await.unwrap();
    }
    let seen = held_rows(&s, &p.txid).await;
    println!("sync in two chunks, proof row ahead {proof_ahead}, {len} bytes: {seen:?}");
    seen
}

#[tokio::test]
async fn a_64_byte_transactions_rows_are_never_stored_completed_whichever_chunk_brings_its_proof_row(
) {
    let ahead = sync_in_two_chunks(64, true).await;
    let behind = sync_in_two_chunks(64, false).await;
    for (seen, order) in [(ahead, "proof row ahead"), (behind, "proof row behind")] {
        assert_eq!(
            seen,
            ("unproven".into(), false, "unmined".into(), false, 0),
            "{order}"
        );
    }
}

#[tokio::test]
async fn the_65_byte_twins_rows_in_two_chunks_are_stored_as_before() {
    // The proof row ahead: stored, and the rows linked to it `completed`.
    assert_eq!(
        sync_in_two_chunks(65, true).await,
        ("completed".into(), true, "completed".into(), true, 1)
    );
    // The rows ahead of their proof row: this line stores a row naming a
    // proof it does not hold as unproven, for the proof task to ask (the
    // stable line inserts it as the peer wrote it), then the proof row.
    assert_eq!(
        sync_in_two_chunks(65, false).await,
        ("unproven".into(), false, "unmined".into(), false, 1)
    );
}

/// A chunk of one peer's proof row of a transaction of `len` bytes whose
/// bytes do not hash to its txid (every other field as an honest row's),
/// applied to a store whose services hold the block: the answer and the
/// proof rows the store then holds.
async fn sync_bytes_not_hashing(len: usize) -> (String, i64) {
    let (mut p, header) = mined(len);
    p.raw_tx = sixty_four::tx_of_len(len, 0x52);
    let services = MockWalletServices::builder().build();
    services.set_header_for_height(header);
    let s = store(DST).await;
    s.set_services(Arc::new(services));
    s.find_or_insert_user(ALICE).await.unwrap();
    let mut chunk = chunk_for(ALICE);
    chunk.proven_txs = Some(vec![p.clone()]);
    let answer = match s.process_sync_chunk(args_for(ALICE), chunk).await {
        Ok(_) => "ok".to_string(),
        Err(e) => e.to_string(),
    };
    let proofs = count(
        &s,
        &format!("SELECT COUNT(*) FROM proven_txs WHERE txid = '{}'", p.txid),
    )
    .await;
    println!("bytes not hashing to the txid, {len} bytes: {answer:?}, proof rows {proofs}");
    (answer, proofs)
}

#[tokio::test]
async fn a_peers_proof_row_whose_bytes_do_not_hash_to_its_txid_is_not_stored_at_every_length() {
    let twin = sync_bytes_not_hashing(65).await;
    let sixty_four = sync_bytes_not_hashing(64).await;
    for (len, (answer, proofs)) in [(65, twin), (64, sixty_four)] {
        // This line leaves such a row out and takes the rest of the chunk
        // (the stable line refuses the chunk).
        assert_eq!(answer, "ok", "{len} bytes");
        assert_eq!(proofs, 0, "{len} bytes");
    }
}

/// The peer's ids are its own: a proof row brought in one chunk under an id
/// this store gave another row is found by its txid when a later chunk
/// brings the rows that name it.
#[tokio::test]
async fn rows_naming_a_proof_row_of_an_earlier_chunk_are_linked_by_its_txid() {
    let (mut p, _) = mined(65);
    p.proven_tx_id = 41;
    let s = store(DST).await;
    s.find_or_insert_user(ALICE).await.unwrap();
    let mut first = chunk_for(ALICE);
    first.proven_txs = Some(vec![p.clone()]);
    let mut t = transaction(1, "ref-1", Some(&p.txid));
    t.status = TransactionStatus::Completed;
    t.proof_txid = Some("41".to_string());
    t.raw_tx = Some(p.raw_tx.clone());
    let mut r = request(1, &p.txid, Some(41));
    r.status = ProvenTxReqStatus::Completed;
    r.raw_tx = Some(p.raw_tx.clone());
    let mut second = chunk_for(ALICE);
    second.transactions = Some(vec![t]);
    second.proven_tx_reqs = Some(vec![r]);
    for chunk in [first, second] {
        s.process_sync_chunk(args_for(ALICE), chunk).await.unwrap();
    }
    assert_eq!(
        held_rows(&s, &p.txid).await,
        ("completed".into(), true, "completed".into(), true, 1)
    );
}

/// A peer's `completed` rows of a 64-byte transaction that name no proof
/// row at all are stored `unproven` and `unmined`.
#[tokio::test]
async fn a_64_byte_transactions_completed_rows_that_name_no_proof_row_are_stored_unproven() {
    let (p, _) = mined(64);
    let s = store(DST).await;
    s.find_or_insert_user(ALICE).await.unwrap();
    let mut t = transaction(1, "ref-1", Some(&p.txid));
    t.status = TransactionStatus::Completed;
    t.raw_tx = Some(p.raw_tx.clone());
    let mut r = request(1, &p.txid, None);
    r.status = ProvenTxReqStatus::Completed;
    r.raw_tx = Some(p.raw_tx.clone());
    let mut chunk = chunk_for(ALICE);
    chunk.transactions = Some(vec![t]);
    chunk.proven_tx_reqs = Some(vec![r]);
    s.process_sync_chunk(args_for(ALICE), chunk).await.unwrap();
    assert_eq!(
        held_rows(&s, &p.txid).await,
        ("unproven".into(), false, "unmined".into(), false, 0)
    );
}

/// What the rows of a 65-byte transaction become where the peer's action and
/// request carry another transaction's 64 bytes, beside its proof row: judged
/// by the copy the store holds, which a path can prove.
#[tokio::test]
async fn another_transactions_64_bytes_do_not_unlink_a_proof() {
    let (p, _) = mined(65);
    let s = store(DST).await;
    s.find_or_insert_user(ALICE).await.unwrap();
    let mut t = transaction(1, "r", Some(&p.txid));
    t.status = TransactionStatus::Completed;
    t.proof_txid = Some(p.txid.clone());
    t.raw_tx = Some(sixty_four::tx_of_len(64, 0x52));
    let mut r = request(1, &p.txid, Some(p.proven_tx_id));
    r.status = ProvenTxReqStatus::Completed;
    r.raw_tx = t.raw_tx.clone();
    let mut chunk = chunk_for(ALICE);
    chunk.proven_txs = Some(vec![p.clone()]);
    chunk.transactions = Some(vec![t]);
    chunk.proven_tx_reqs = Some(vec![r]);
    s.process_sync_chunk(args_for(ALICE), chunk).await.unwrap();
    assert_eq!(
        held_rows(&s, &p.txid).await,
        ("completed".into(), true, "completed".into(), true, 1)
    );
}
