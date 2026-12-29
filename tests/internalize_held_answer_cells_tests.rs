//! Cells of the held payment's answer that the answer's own witnesses do
//! not write (the standard read of the answer's PR, committed here as
//! witnesses), and the wallet's answer over a `WalletStorageManager`, so
//! the wallet-level answer is witnessed at all three doors (a local store,
//! a `StorageClient` in `internalize_held_answer_tests.rs`, a manager
//! here).
//!
//! Real SQLite storage, a mock broadcaster and tracker; nothing is sent.

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::wallet::{InternalizeActionArgs, WalletInterface};
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::{
    PostBeefResult, PostTxResultForTxid, StorageSqlx, Wallet, WalletStorageManager,
    WalletStorageWriter,
};

type TestWallet = Wallet<StorageSqlx, MockWalletServices>;

const PREFIX: &str = "Y2VsbHM=";
const ORIGIN: &str = "test.local";

fn no_answer() -> MockResponse<Vec<PostBeefResult>> {
    MockResponse::Error(MockErrorKind::NetworkError, "no instance answered".into())
}

async fn scalar(wallet: &TestWallet, sql: &str, txid: &str) -> Option<String> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(txid)
        .fetch_optional(wallet.storage().pool())
        .await
        .unwrap()
}

/// This user's row for `txid` (the newest).
async fn mine(wallet: &TestWallet, txid: &str) -> Option<String> {
    scalar(
        wallet,
        "SELECT status FROM transactions WHERE txid = ? ORDER BY transaction_id DESC LIMIT 1",
        txid,
    )
    .await
}

/// A payment to `root` with no BUMP of its own, the same transaction
/// carrying one, and the txid.
fn pay(root: &PrivateKey, suffix: &str) -> (InternalizeActionArgs, InternalizeActionArgs, String) {
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(root, &sender, PREFIX, suffix);
    let lock = LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap();
    let (beef, txid) = common::beef_paying(lock.clone());
    let (proven, _) = common::proven_beef_paying(lock);
    let args = common::args(beef, common::payment(&sender, PREFIX, suffix));
    let mut with_proof = args.clone();
    with_proof.tx = proven;
    (args, with_proof, txid)
}

/// A request `req` for `txid` standing with no row of the user's.
async fn standing_request(wallet: &TestWallet, txid: &str, req: &str) {
    let store = wallet.storage();
    let now = chrono::Utc::now();
    sqlx::query(
        "INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, raw_tx, \
         created_at, updated_at) VALUES (?, ?, 0, '{}', 0, '{}', X'01', ?, ?)",
    )
    .bind(txid)
    .bind(req)
    .bind(now)
    .bind(now)
    .execute(store.writer())
    .await
    .unwrap();
}

/// A stored proof whose root was checked (a `proven_txs` row that
/// `proof_root_checks` records at its height with its root): accepted, no
/// post.
#[tokio::test]
async fn a_stored_root_checked_proof_is_accepted_with_no_post() {
    let root = PrivateKey::random();
    let (args, _, txid) = pay(&root, "YQ==");
    let wallet = common::wallet_posting("cells", &root, no_answer()).await;
    standing_request(&wallet, &txid, "completed").await;
    let store = wallet.storage();
    let proof: i64 = sqlx::query_scalar(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
         VALUES (?, 100, 0, 'bh', 'ABCD', X'00', X'01') RETURNING proven_tx_id",
    )
    .bind(&txid)
    .fetch_one(store.writer())
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO proof_root_checks (txid, height, merkle_root) VALUES (?, 100, 'abcd')",
    )
    .bind(&txid)
    .execute(store.writer())
    .await
    .unwrap();
    sqlx::query("UPDATE proven_tx_reqs SET proven_tx_id = ? WHERE txid = ?")
        .bind(proof)
        .bind(&txid)
        .execute(store.writer())
        .await
        .unwrap();
    let answer = common::read_answer(wallet.internalize_action(args, Some(ORIGIN)).await);
    let posts = wallet.services().call_count("post_beef");
    let row = mine(&wallet, &txid).await;
    println!("CELL stored checked proof: answer {answer} posts {posts} mine {row:?}");
    assert_eq!(
        (answer.as_str(), posts, row.as_deref()),
        ("accepted", 0, Some("unproven"))
    );
}

/// An `unmined` request with a recorded take: accepted, no post, the row `unproven`.
#[tokio::test]
async fn a_recorded_take_beside_an_unmined_request_is_accepted_with_no_post() {
    let root = PrivateKey::random();
    let (args, _, txid) = pay(&root, "Yg==");
    let wallet = common::wallet_posting("cells", &root, no_answer()).await;
    standing_request(&wallet, &txid, "unmined").await;
    sqlx::query("INSERT INTO broadcast_seen (txid, provider, status) VALUES (?, 'arcade', 'seen')")
        .bind(&txid)
        .execute(wallet.storage().writer())
        .await
        .unwrap();
    let answer = common::read_answer(wallet.internalize_action(args, Some(ORIGIN)).await);
    let posts = wallet.services().call_count("post_beef");
    let row = mine(&wallet, &txid).await;
    println!("CELL unmined and a take: answer {answer} posts {posts} mine {row:?}");
    assert_eq!(
        (answer.as_str(), posts, row.as_deref()),
        ("accepted", 0, Some("unproven"))
    );
}

/// A BUMP the proof gate defers: accepted, no post, `unproven`.
#[tokio::test]
async fn a_deferred_proof_is_accepted_with_no_post() {
    let root = PrivateKey::random();
    let (_, with_proof, txid) = pay(&root, "ZA==");
    let wallet = common::wallet_posting("cells", &root, no_answer()).await;
    let answer = common::read_answer(wallet.internalize_action(with_proof, Some(ORIGIN)).await);
    let posts = wallet.services().call_count("post_beef");
    let row = mine(&wallet, &txid).await;
    println!("CELL deferred proof: answer {answer} posts {posts} row {row:?}");
    assert_eq!(
        (answer.as_str(), posts, row.as_deref()),
        ("accepted", 0, Some("unproven"))
    );
}

/// One instance takes it while another refuses it: a take beats a refusal
/// (reading 10), accepted, one post, `unproven`. Not a refusal that names
/// it a double spend, as at the reference: its own status decides, and with
/// no source holding it the payment is held.
#[tokio::test]
async fn a_take_beats_a_refusal_but_no_double_spend_word() {
    let held = "review [DoubleSpend] [Sending]";
    for (double_spend, want) in [
        (false, ("accepted", 1, Some("unproven"))),
        (true, (held, 1, Some("sending"))),
    ] {
        let root = PrivateKey::random();
        let (args, _, txid) = pay(&root, "ZQ==");
        let mut took = common::accepted(&txid);
        took.name = "arcade".into();
        let no = PostBeefResult {
            answers: Default::default(),
            name: "bitails".into(),
            status: "error".into(),
            txid_results: vec![PostTxResultForTxid {
                txid: txid.clone(),
                status: if double_spend { "error" } else { "465" }.into(),
                double_spend,
                orphan_mempool: false,
                competing_txs: double_spend.then(|| vec!["cc".repeat(32)]),
                data: Some("refused".into()),
                service_error: false,
                taken_by: bsv_wallet_toolbox_rs::services::TakenBy::Broadcaster,
                holding: if double_spend {
                    bsv_wallet_toolbox_rs::Holding::Holds
                } else {
                    bsv_wallet_toolbox_rs::Holding::DoesNotHold
                },
                block_hash: None,
                block_height: None,
                notes: vec![],
            }],
            error: None,
            notes: vec![],
        };
        let wallet =
            common::wallet_posting("cells", &root, MockResponse::Success(vec![no, took])).await;
        let answer = common::read_answer(wallet.internalize_action(args, Some(ORIGIN)).await);
        let posts = wallet.services().call_count("post_beef");
        let row = mine(&wallet, &txid).await;
        println!("CELL a take and a refusal: answer {answer} posts {posts} row {row:?}");
        assert_eq!((answer.as_str(), posts, row.as_deref()), want);
    }
}

/// A wallet over a `WalletStorageManager`. Nobody takes the payment: the review-actions refusal, the
/// txid `sending`, `serviceError`, the txid named.
#[tokio::test]
async fn a_wallet_over_a_manager_answers_held() {
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&root, &sender, PREFIX, "bQ==");
    let (beef, txid) =
        common::beef_paying(LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap());
    let store = Arc::new(StorageSqlx::in_memory().await.unwrap());
    store.migrate("cells", &identity).await.unwrap();
    store.make_available().await.unwrap();
    let manager = WalletStorageManager::new(identity, Some(store), None);
    manager.make_available().await.unwrap();
    let services = MockWalletServices::builder()
        .post_beef_response(no_answer())
        .build();
    let wallet = Wallet::new(Some(root), manager, services).await.unwrap();
    let args = common::args(beef, common::payment(&sender, PREFIX, "bQ=="));
    let answer = wallet.internalize_action(args, Some(ORIGIN)).await;
    let named = match &answer {
        Err(bsv_rs::Error::WalletReviewActions(r)) => r.txid.map(|t| t.to_string()),
        _ => None,
    };
    let read = common::read_answer(answer);
    println!(
        "CELL manager wallet: {read} txid named {}",
        named.as_deref() == Some(txid.as_str())
    );
    assert_eq!(read, "review [ServiceError] [Sending]");
    assert_eq!(named.as_deref(), Some(txid.as_str()));
}
