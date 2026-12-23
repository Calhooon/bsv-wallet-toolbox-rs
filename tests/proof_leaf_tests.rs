//! The rule of proof at the places this crate judges a path itself
//! (BRC-237: a transaction that serializes to exactly 64 bytes is never
//! taken as proven by a merkle path), each through its real task or door,
//! each beside its 65-byte twin, proven as today.
//!
//! Real SQLite storage, mock services and trackers; nothing touches the
//! network.

#![cfg(feature = "sqlite")]

mod sixty_four;

use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::TxStatusDetail;
use bsv_wallet_toolbox_rs::{
    BlockHeader, GetMerklePathResult, GetStatusForTxidsResult, MonitorStorage, StorageSqlx,
};

use sixty_four::*;

/// Services whose status answer calls `txid` mined two deep and whose path
/// answer is its one-transaction path at [`HEIGHT`].
fn chain_holds(txid: &str) -> MockWalletServices {
    let (path, root) = path_of(txid);
    MockWalletServices::builder()
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            name: "mock".to_string(),
            status: "success".to_string(),
            error: None,
            results: vec![TxStatusDetail {
                txid: txid.to_string(),
                status: "mined".to_string(),
                depth: Some(2),
                ..Default::default()
            }],
        }))
        .get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
            name: Some("mock".to_string()),
            merkle_path: Some(hex::encode(path.to_binary().unwrap())),
            header: Some(BlockHeader {
                version: 1,
                previous_hash: "0".repeat(64),
                merkle_root: root,
                time: 1_700_000_000,
                bits: 486_604_799,
                nonce: 1,
                hash: "b".repeat(64),
                height: HEIGHT,
            }),
            error: None,
            notes: vec![],
        }))
        .build()
}

/// The proof task over a request of a transaction of `len` bytes, run
/// twice: what the store then holds and how many paths were asked.
async fn proof_task(len: usize) -> ((i64, i64, Option<String>, Option<String>, String), usize) {
    let raw = tx_of_len(len, 0x31);
    let txid = txid_of(&raw);
    let services = std::sync::Arc::new(chain_holds(&txid));
    let s = store(services.clone()).await;
    transaction_row(&s, &raw, "unproven").await;
    request_row(&s, &raw, "unmined").await;
    s.synchronize_transaction_statuses().await.unwrap();
    s.synchronize_transaction_statuses().await.unwrap();
    let held = held(&s, &txid).await;
    let asks = services.call_count("get_merkle_path");
    println!("proof task, {len} bytes: {held:?}, paths asked {asks}");
    (held, asks)
}

/// ITEM 3: the proof task asks no path for a 64-byte transaction's request
/// and stores no proof row; the request keeps its word (never failed), its
/// history says why once, and the transaction stays unproven.
#[tokio::test]
async fn the_proof_task_stores_no_proof_for_a_64_byte_transaction() {
    let ((proofs, checks, tx, req, history), asks) = proof_task(64).await;
    assert_eq!(
        (proofs, checks),
        (0, 0),
        "no proof row, no root-check record"
    );
    assert_eq!(tx.as_deref(), Some("unproven"));
    assert_eq!(
        req.as_deref(),
        Some("unmined"),
        "the request keeps its word"
    );
    assert_eq!(asks, 0, "no path asked");
    assert_eq!(
        history.matches("pathProvesNothing").count(),
        1,
        "one note: {history}"
    );
    assert!(history.contains("sixtyFourByteTransaction"));
}

#[tokio::test]
async fn the_proof_task_proves_the_65_byte_twin_as_today() {
    let ((proofs, checks, tx, req, _), asks) = proof_task(65).await;
    assert_eq!((proofs, checks), (1, 1));
    assert_eq!(tx.as_deref(), Some("completed"));
    assert_eq!(req.as_deref(), Some("completed"));
    assert!(asks >= 1);
}

/// A pushed path (Arcade's inline path, the reorg's re-anchor) for a
/// transaction of `len` bytes, through the funnel every stored proof
/// passes: with no proof row held, or with one held at [`HEIGHT`] and the
/// pushed path one block later (a re-anchor). What the answer says, the
/// proof rows and the height the row then holds.
async fn pushed(len: usize, held_row: bool) -> (String, i64, Option<i64>, Option<String>) {
    let raw = tx_of_len(len, 0x32);
    let txid = txid_of(&raw);
    let s = store(std::sync::Arc::new(MockWalletServices::new())).await;
    transaction_row(&s, &raw, "unproven").await;
    request_row(&s, &raw, "unmined").await;
    if held_row {
        proof_row(&s, &raw).await;
    }
    let path = bsv_rs::transaction::MerklePath::from_coinbase_txid(tid(&txid), HEIGHT + 1);
    let answer = s
        .ingest_push_proof(
            &txid,
            &path.to_binary().unwrap(),
            HEIGHT + 1,
            &"c".repeat(64),
        )
        .await
        .unwrap();
    let answer = format!("{answer:?}");
    let (proofs, _, tx, _, _) = held(&s, &txid).await;
    let height: Option<i64> = sqlx::query_scalar("SELECT height FROM proven_txs WHERE txid = ?")
        .bind(&txid)
        .fetch_optional(s.writer())
        .await
        .unwrap();
    println!("pushed, {len} bytes, held row {held_row}: {answer} proofs {proofs} height {height:?} tx {tx:?}");
    (answer, proofs, height, tx)
}

/// ITEM 3: the funnel stores no proof row for a 64-byte transaction.
#[tokio::test]
async fn the_funnel_stores_no_proof_row_for_a_64_byte_transaction() {
    let (answer, proofs, _, tx) = pushed(64, false).await;
    assert!(answer.contains("proves nothing"), "{answer}");
    assert_eq!(proofs, 0);
    assert_eq!(tx.as_deref(), Some("unproven"));
}

/// ITEM 3: nor re-anchors a held one.
#[tokio::test]
async fn the_funnel_re_anchors_no_proof_row_of_a_64_byte_transaction() {
    let (answer, proofs, height, _) = pushed(64, true).await;
    assert!(answer.contains("proves nothing"), "{answer}");
    assert_eq!((proofs, height), (1, Some(i64::from(HEIGHT))));
}

#[tokio::test]
async fn the_funnel_stores_and_re_anchors_the_65_byte_twin_as_today() {
    let (_, proofs, height, tx) = pushed(65, false).await;
    assert_eq!((proofs, height), (1, Some(i64::from(HEIGHT + 1))));
    assert_eq!(tx.as_deref(), Some("completed"));
    let (_, proofs, height, _) = pushed(65, true).await;
    assert_eq!((proofs, height), (1, Some(i64::from(HEIGHT + 1))));
}

/// The status review over a stored proof row of a transaction of `len`
/// bytes that was never checked (stored before migration 005, or merged by
/// a sync), its request `completed` and linked to it, its transaction
/// `unproven`, the store's tracker confirming every root; with `recorded`
/// the row also carries a root-check record (written before this rule).
async fn review(len: usize, recorded: bool) -> (i64, i64, Option<String>, Option<String>, String) {
    let raw = tx_of_len(len, 0x33);
    let txid = txid_of(&raw);
    let s = store(std::sync::Arc::new(MockWalletServices::new())).await;
    transaction_row(&s, &raw, "unproven").await;
    request_row(&s, &raw, "completed").await;
    let proof = proof_row(&s, &raw).await;
    exec(
        &s,
        &format!("UPDATE proven_tx_reqs SET proven_tx_id = {proof}"),
    )
    .await;
    if recorded {
        exec(&s, &format!("INSERT INTO proof_root_checks (txid,height,merkle_root,checked_at) VALUES ('{txid}',{HEIGHT},'{txid}',datetime('now'))")).await;
    }
    s.review_status().await.unwrap();
    let held = held(&s, &txid).await;
    println!("review, {len} bytes, recorded {recorded}: {held:?}");
    held
}

/// ITEM 4: a stored proof row of a 64-byte transaction is not a checked
/// proof: the read check asks nothing and writes no record, and nothing
/// completes on it.
#[tokio::test]
async fn the_review_takes_no_stored_proof_of_a_64_byte_transaction_as_checked() {
    let (proofs, checks, tx, _, _) = review(64, false).await;
    assert_eq!((proofs, checks), (1, 0), "no root-check record written");
    assert_eq!(tx.as_deref(), Some("unproven"));
    let (_, checks, tx, _, _) = review(64, true).await;
    assert_eq!(checks, 1);
    assert_eq!(
        tx.as_deref(),
        Some("unproven"),
        "a record does not make it checked"
    );
}

#[tokio::test]
async fn the_review_completes_the_65_byte_twin_as_today() {
    let (proofs, checks, tx, _, _) = review(65, false).await;
    assert_eq!((proofs, checks), (1, 1));
    assert_eq!(tx.as_deref(), Some("completed"));
    let (_, _, tx, _, _) = review(65, true).await;
    assert_eq!(tx.as_deref(), Some("completed"));
}

/// The proof task over a request that holds no bytes of its own (a row a
/// sync stored with none) beside a transaction row of `len` bytes, run
/// twice: what the store then holds and how many paths were asked.
async fn proof_task_request_without_bytes(
    len: usize,
) -> ((i64, i64, Option<String>, Option<String>, String), usize) {
    let raw = tx_of_len(len, 0x32);
    let txid = txid_of(&raw);
    let services = std::sync::Arc::new(chain_holds(&txid));
    let s = store(services.clone()).await;
    transaction_row(&s, &raw, "unproven").await;
    exec(
        &s,
        &format!(
            "INSERT INTO proven_tx_reqs (txid,status,attempts,history,notified,notify,raw_tx,created_at,updated_at) \
             VALUES ('{txid}','unmined',0,'{{}}',0,'{{}}',X'',datetime('now'),datetime('now'))"
        ),
    )
    .await;
    s.synchronize_transaction_statuses().await.unwrap();
    s.synchronize_transaction_statuses().await.unwrap();
    let held = held(&s, &txid).await;
    let asks = services.call_count("get_merkle_path");
    println!("proof task, request without bytes, {len} bytes: {held:?}, paths asked {asks}");
    (held, asks)
}

/// The proof task reads the bytes the proof-row funnel reads (the
/// request's, else the transaction row's): a request without bytes of its
/// own beside a 64-byte transaction row is asked no path, over two passes;
/// its 65-byte twin is asked and proven as before.
#[tokio::test]
async fn a_request_without_bytes_beside_a_64_byte_transaction_is_asked_no_path() {
    let twin = proof_task_request_without_bytes(65).await;
    let sixty_four = proof_task_request_without_bytes(64).await;
    let ((proofs, _, tx, req, _), asks) = twin;
    assert_eq!(
        (proofs, tx.as_deref(), req.as_deref()),
        (1, Some("completed"), Some("completed"))
    );
    assert!(asks >= 1);
    let ((proofs, checks, tx, req, history), asks) = sixty_four;
    assert_eq!(asks, 0, "no path asked over two passes");
    assert_eq!((proofs, checks), (0, 0));
    assert_eq!(tx.as_deref(), Some("unproven"));
    assert_eq!(
        req.as_deref(),
        Some("unmined"),
        "the request keeps its word"
    );
    assert_eq!(history.matches("pathProvesNothing").count(), 1, "{history}");
}

/// Rows a store already holds are not rewritten: a transaction of `len`
/// bytes held `completed` beside its `completed` request and a proof row
/// linked to both (as an earlier version could store them), put through
/// the status review and two passes of the proof task, the store's tracker
/// confirming every root. What the store then holds and the paths asked.
async fn held_completed(len: usize) -> ((i64, i64, Option<String>, Option<String>, String), usize) {
    let raw = tx_of_len(len, 0x34);
    let txid = txid_of(&raw);
    let services = std::sync::Arc::new(chain_holds(&txid));
    let s = store(services.clone()).await;
    transaction_row(&s, &raw, "completed").await;
    request_row(&s, &raw, "completed").await;
    let proof = proof_row(&s, &raw).await;
    exec(
        &s,
        &format!("UPDATE proven_tx_reqs SET proven_tx_id = {proof}"),
    )
    .await;
    exec(
        &s,
        &format!("UPDATE transactions SET proven_tx_id = {proof}"),
    )
    .await;
    s.review_status().await.unwrap();
    s.synchronize_transaction_statuses().await.unwrap();
    s.synchronize_transaction_statuses().await.unwrap();
    let held = held(&s, &txid).await;
    let asks = services.call_count("get_merkle_path");
    println!("held completed, {len} bytes: {held:?}, paths asked {asks}");
    (held, asks)
}

#[tokio::test]
async fn a_completed_word_and_proof_row_a_store_holds_for_a_64_byte_transaction_stay() {
    for len in [65usize, 64] {
        let ((proofs, checks, tx, req, _), asks) = held_completed(len).await;
        assert_eq!(proofs, 1, "{len} bytes: the proof row stays");
        assert_eq!(tx.as_deref(), Some("completed"), "{len} bytes");
        assert_eq!(req.as_deref(), Some("completed"), "{len} bytes");
        assert_eq!(
            asks, 0,
            "{len} bytes: nothing asked for a completed request"
        );
        if len == 64 {
            assert_eq!(checks, 0, "the read check writes no record for it");
        }
    }
}

/// One row of the txid of `raw` holding `bytes` (empty: a row stored with
/// no bytes): a transaction row of user `user`, or with `None` the request.
async fn row_holding(s: &StorageSqlx, raw: &[u8], user: Option<i64>, bytes: &[u8]) {
    let txid = txid_of(raw);
    let held = hex::encode(bytes);
    let sql = match user {
        Some(user) => format!(
            "INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,raw_tx,created_at,updated_at) \
             VALUES ({user},'unproven','ref-{user}-{txid}',1,-1000,1,0,'a witness','{txid}',X'{held}',datetime('now'),datetime('now'))"
        ),
        None => format!(
            "INSERT INTO proven_tx_reqs (txid,status,attempts,history,notified,notify,raw_tx,created_at,updated_at) \
             VALUES ('{txid}','unmined',0,'{{}}',0,'{{}}',X'{held}',datetime('now'),datetime('now'))"
        ),
    };
    exec(s, &sql).await;
}

/// The funnel reached with no bytes in hand (`ingest_merkle_proof`: an
/// inline path, the walk's fetch) for a transaction of `len` bytes, under
/// a confirming tracker, in a store whose rows of that txid are, in the
/// order written: `empty_beside_another_users` a transaction row with an
/// empty blob then another user's with the bytes; `empty_request` a
/// request with empty bytes then a transaction row with the bytes;
/// `empty_row_beside_request` a transaction row with an empty blob then
/// the request with the bytes. What the answer says and the proof rows.
async fn ingested_beside_an_empty_row(len: usize, cell: &str) -> (String, i64) {
    let raw = tx_of_len(len, 0x36);
    let txid = txid_of(&raw);
    let s = store(std::sync::Arc::new(MockWalletServices::new())).await;
    bsv_wallet_toolbox_rs::WalletStorageWriter::find_or_insert_user(&*s, &"03".repeat(33))
        .await
        .unwrap();
    match cell {
        "empty_beside_another_users" => {
            row_holding(&s, &raw, Some(1), &[]).await;
            row_holding(&s, &raw, Some(2), &raw).await;
        }
        "empty_request" => {
            row_holding(&s, &raw, None, &[]).await;
            row_holding(&s, &raw, Some(1), &raw).await;
        }
        "empty_row_beside_request" => {
            row_holding(&s, &raw, Some(1), &[]).await;
            row_holding(&s, &raw, None, &raw).await;
        }
        other => panic!("no such cell: {other}"),
    }
    let (path, _) = path_of(&txid);
    let answer = s
        .ingest_merkle_proof(
            &txid,
            &path.to_binary().unwrap(),
            HEIGHT,
            &"c".repeat(64),
            None,
        )
        .await
        .unwrap();
    let answer = format!("{answer:?}");
    let (proofs, checks, _, req, _) = held(&s, &txid).await;
    let row_len: Option<i64> =
        sqlx::query_scalar("SELECT length(raw_tx) FROM proven_txs WHERE txid = ?")
            .bind(&txid)
            .fetch_optional(s.writer())
            .await
            .unwrap();
    let words: Vec<String> =
        sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ? ORDER BY user_id")
            .bind(&txid)
            .fetch_all(s.writer())
            .await
            .unwrap();
    println!(
        "ingested, {len} bytes, {cell}: proof rows {proofs} (bytes held {row_len:?}) records {checks} transactions {words:?} request {req:?}: {answer}"
    );
    (answer, proofs)
}

/// The funnel reads a 64-byte transaction's length from a row that holds
/// its bytes: a row of the same txid stored with no bytes (a transaction
/// row or a request) does not answer for it, and no proof row is stored.
#[tokio::test]
async fn the_funnel_stores_no_proof_row_for_a_64_byte_transaction_beside_a_row_with_no_bytes() {
    let mut cells = Vec::new();
    for cell in [
        "empty_beside_another_users",
        "empty_request",
        "empty_row_beside_request",
    ] {
        cells.push((cell, ingested_beside_an_empty_row(64, cell).await));
    }
    for (cell, (answer, proofs)) in cells {
        assert_eq!(proofs, 0, "{cell}: {answer}");
        assert!(answer.contains("proves nothing"), "{cell}: {answer}");
    }
}

#[tokio::test]
async fn the_funnel_stores_the_65_byte_twin_beside_a_row_with_no_bytes_as_today() {
    for cell in [
        "empty_beside_another_users",
        "empty_request",
        "empty_row_beside_request",
    ] {
        let (answer, proofs) = ingested_beside_an_empty_row(65, cell).await;
        assert_eq!(proofs, 1, "{cell}: {answer}");
    }
}

/// The funnel reached for a transaction of `len` bytes, under a confirming
/// tracker, in a store that holds its bytes in one row and, under the same
/// txid, a second row whose bytes are another transaction's (they do not
/// hash to the txid), 64 long beside a transaction of another length and 65
/// beside one of 64. The rows, in the order written: `beside_another_users`
/// a transaction row with the bytes then another user's with the other
/// bytes; `beside_request` a transaction row with the bytes then the
/// request with the other bytes; `request_beside_row` a transaction row
/// with the other bytes then the request with the bytes. Reached with no
/// bytes in hand (`ingest_merkle_proof`) or, `in_hand`, with the
/// transaction's own (`internalize_action` of a third user, the bundle's
/// path carrying the txid). What the answer says, the proof rows and the
/// length of the bytes the proof row holds.
async fn reached_beside_bytes_of_another(
    len: usize,
    cell: &str,
    in_hand: bool,
) -> (String, i64, Option<i64>) {
    let raw = tx_of_len(len, 0x37);
    let txid = txid_of(&raw);
    let other = tx_of_len(if len == 64 { 65 } else { 64 }, 0x38);
    assert_ne!(txid_of(&other), txid);
    let s = store(std::sync::Arc::new(MockWalletServices::new())).await;
    for key in ["03", "04"] {
        bsv_wallet_toolbox_rs::WalletStorageWriter::find_or_insert_user(&*s, &key.repeat(33))
            .await
            .unwrap();
    }
    match cell {
        "beside_another_users" => {
            row_holding(&s, &raw, Some(1), &raw).await;
            row_holding(&s, &raw, Some(2), &other).await;
        }
        "beside_request" => {
            row_holding(&s, &raw, Some(1), &raw).await;
            row_holding(&s, &raw, None, &other).await;
        }
        "request_beside_row" => {
            row_holding(&s, &raw, Some(1), &other).await;
            row_holding(&s, &raw, None, &raw).await;
        }
        other => panic!("no such cell: {other}"),
    }
    let (path, _) = path_of(&txid);
    let answer = if in_hand {
        let mut beef = bsv_rs::transaction::Beef::new();
        let bump = beef.merge_bump(path);
        beef.merge_raw_tx(raw.clone(), Some(bump)).unwrap();
        let mut tx = vec![0x01, 0x01, 0x01, 0x01];
        let mut id = hex::decode(&txid).unwrap();
        id.reverse();
        tx.extend_from_slice(&id);
        tx.extend_from_slice(&beef.to_binary().unwrap());
        let args = bsv_rs::wallet::InternalizeActionArgs {
            tx,
            outputs: vec![bsv_rs::wallet::InternalizeOutput {
                output_index: 0,
                protocol: "basket insertion".to_string(),
                payment_remittance: None,
                insertion_remittance: Some(bsv_rs::wallet::BasketInsertion {
                    basket: "received".to_string(),
                    custom_instructions: None,
                    tags: None,
                }),
            }],
            description: "a received transaction".to_string(),
            labels: None,
            seek_permission: None,
        };
        let auth = bsv_wallet_toolbox_rs::AuthId::with_user_id("04".repeat(33), 3);
        let answer =
            bsv_wallet_toolbox_rs::WalletStorageWriter::internalize_action(&*s, &auth, args).await;
        match answer {
            Ok(r) => format!("accepted {}", r.base.accepted),
            Err(e) => format!("refused: {e}"),
        }
    } else {
        let answer = s
            .ingest_merkle_proof(
                &txid,
                &path.to_binary().unwrap(),
                HEIGHT,
                &"c".repeat(64),
                None,
            )
            .await
            .unwrap();
        format!("{answer:?}")
    };
    let (proofs, checks, _, req, _) = held(&s, &txid).await;
    let row_len: Option<i64> =
        sqlx::query_scalar("SELECT length(raw_tx) FROM proven_txs WHERE txid = ?")
            .bind(&txid)
            .fetch_optional(s.writer())
            .await
            .unwrap();
    let words: Vec<String> =
        sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ? ORDER BY user_id")
            .bind(&txid)
            .fetch_all(s.writer())
            .await
            .unwrap();
    println!(
        "reached, {len} bytes, {cell}, bytes in hand {in_hand}: proof rows {proofs} (bytes held {row_len:?}) records {checks} transactions {words:?} request {req:?}: {answer}"
    );
    (answer, proofs, row_len)
}

const CELLS_BESIDE_ANOTHER: [&str; 3] = [
    "beside_another_users",
    "beside_request",
    "request_beside_row",
];

/// The funnel judges a transaction to be exactly 64 bytes long only by a
/// copy whose bytes hash to its txid: 64 bytes of another transaction held
/// under the txid of a 65-byte transaction do not answer for its length,
/// and its proof row is stored, with no bytes in hand and with its own.
#[tokio::test]
async fn the_funnel_stores_the_65_byte_twin_beside_64_bytes_of_another_transaction() {
    let mut cells = Vec::new();
    for in_hand in [false, true] {
        for cell in CELLS_BESIDE_ANOTHER {
            let seen = reached_beside_bytes_of_another(65, cell, in_hand).await;
            cells.push((cell, in_hand, seen));
        }
    }
    for (cell, in_hand, (answer, proofs, row_len)) in cells {
        assert_eq!(proofs, 1, "{cell}, bytes in hand {in_hand}: {answer}");
        if in_hand {
            assert_eq!(row_len, Some(65), "{cell}: the row holds the bytes in hand");
        }
    }
}

/// The mirror: a 64-byte transaction whose bytes a row holds stays without
/// a proof row beside 65 bytes of another transaction under its txid.
#[tokio::test]
async fn the_funnel_stores_no_proof_row_for_a_64_byte_transaction_beside_bytes_of_another() {
    let mut cells = Vec::new();
    for cell in CELLS_BESIDE_ANOTHER {
        cells.push((cell, reached_beside_bytes_of_another(64, cell, false).await));
    }
    for (cell, (answer, proofs, _)) in cells {
        assert_eq!(proofs, 0, "{cell}: {answer}");
        assert!(answer.contains("proves nothing"), "{cell}: {answer}");
    }
}

/// A store file whose rows were written before this rule (a 64-byte
/// transaction `completed` on a proof row with a root-check record, as an
/// earlier version stored them) opens and keeps every one of them through
/// the review and the proof task.
#[tokio::test]
async fn a_store_file_written_before_the_rule_opens_and_keeps_its_rows() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("wallet.db");
    let file = file.to_str().unwrap();
    let raw = tx_of_len(64, 0x39);
    let txid = txid_of(&raw);
    {
        let s = StorageSqlx::open(file).await.unwrap();
        bsv_wallet_toolbox_rs::WalletStorageWriter::migrate(&s, "sixty-four", &"0".repeat(64))
            .await
            .unwrap();
        bsv_wallet_toolbox_rs::WalletStorageWriter::make_available(&s)
            .await
            .unwrap();
        bsv_wallet_toolbox_rs::WalletStorageWriter::find_or_insert_user(&s, &"02".repeat(33))
            .await
            .unwrap();
        transaction_row(&s, &raw, "completed").await;
        request_row(&s, &raw, "completed").await;
        let proof = proof_row(&s, &raw).await;
        for table in ["proven_tx_reqs", "transactions"] {
            exec(&s, &format!("UPDATE {table} SET proven_tx_id = {proof}")).await;
        }
        exec(&s, &format!("INSERT INTO proof_root_checks (txid,height,merkle_root,checked_at) VALUES ('{txid}',{HEIGHT},'{txid}',datetime('now'))")).await;
        s.writer().close().await;
        s.pool().close().await;
    }
    let s = StorageSqlx::open(file).await.unwrap();
    bsv_wallet_toolbox_rs::WalletStorageWriter::make_available(&s)
        .await
        .unwrap();
    let services = std::sync::Arc::new(chain_holds(&txid));
    bsv_wallet_toolbox_rs::WalletStorageProvider::set_services(&s, services.clone());
    s.set_chain_tracker(std::sync::Arc::new(
        bsv_rs::transaction::MockChainTracker::always_valid(1_000_000),
    ))
    .await;
    s.set_max_acceptable_proof_height(u32::MAX).await.unwrap();
    s.review_status().await.unwrap();
    s.synchronize_transaction_statuses().await.unwrap();
    let (proofs, checks, tx, req, _) = held(&s, &txid).await;
    assert_eq!((proofs, checks), (1, 1));
    assert_eq!(
        (tx.as_deref(), req.as_deref()),
        (Some("completed"), Some("completed"))
    );
    assert_eq!(services.call_count("get_merkle_path"), 0);
}
