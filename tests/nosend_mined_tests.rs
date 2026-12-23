//! A `noSend` transaction the application broadcast itself and that is then
//! mined is completed by the no-sends task, with its proof (#935): over the
//! SQLite store, over a manager, and over a remote store; and it is left
//! alone where the chain does not say so.
#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/insertion.rs"]
mod insertion;

use std::sync::Arc;

use bsv_rs::primitives::{PrivateKey, PublicKey};
use bsv_rs::transaction::{MerklePath, MockChainTracker};
use bsv_rs::wallet::{
    AbortActionArgs, CreateActionArgs, CreateActionOptions, CreateActionOutput, WalletInterface,
};
use bsv_wallet_toolbox_rs::managers::WalletStorageManager;
use bsv_wallet_toolbox_rs::monitor::reorg_ops::block_hash_of_header;
use bsv_wallet_toolbox_rs::monitor::tasks::{CheckNoSendsTask, MonitorTask, TaskType};
use bsv_wallet_toolbox_rs::monitor::Monitor;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::traits::{merkle_path_note, NOTE_REFUTED};
use bsv_wallet_toolbox_rs::services::{BlockHeader, GetMerklePathResult};
use bsv_wallet_toolbox_rs::{
    MonitorStorage, StorageSqlx, Wallet, WalletStorageProvider, WalletStorageWriter,
};

type TestWallet = Wallet<StorageSqlx, MockWalletServices>;
const ORIGINATOR: Option<&str> = Some("test.local");
const HEIGHT: u32 = 879_000;
const TIP: u32 = 880_000;

/// A `noSend` payment of 1,000 satoshis; its answer is the stored txid.
async fn pay(wallet: &TestWallet) -> Result<String, String> {
    let args = CreateActionArgs {
        description: "a nosend payment".to_string(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![CreateActionOutput {
            locking_script: common::other_lock().to_binary(),
            satoshis: 1_000,
            output_description: "a payment".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: Some(vec!["underReceivedRule".to_string()]),
        options: Some(CreateActionOptions {
            no_send: Some(true),
            ..Default::default()
        }),
    };
    wallet
        .create_action(args, ORIGINATOR)
        .await
        .map_err(|e| e.to_string())?;
    Ok(
        sqlx::query_scalar("SELECT txid FROM transactions ORDER BY transaction_id DESC LIMIT 1")
            .fetch_one(wallet.storage().writer())
            .await
            .unwrap(),
    )
}

/// The header of a one-transaction block: its root is the txid.
fn header(txid: &str) -> BlockHeader {
    let mut header = BlockHeader {
        version: 1,
        previous_hash: "00".repeat(32),
        merkle_root: txid.to_string(),
        time: 1_700_000_000,
        bits: 0x1d00ffff,
        nonce: 7,
        hash: String::new(),
        height: HEIGHT,
    };
    header.hash = block_hash_of_header(&header.to_binary()).unwrap();
    header
}

/// Services whose courier serves `txid`'s path at `HEIGHT`, after another's
/// that the headers refute, or none.
fn services(txid: &str, mined: bool) -> Arc<MockWalletServices> {
    let path = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(txid).unwrap(), HEIGHT);
    let refuted = mined.then(|| merkle_path_note("another", NOTE_REFUTED, None));
    Arc::new(
        MockWalletServices::builder()
            .get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
                name: Some("mock".into()),
                merkle_path: mined.then(|| hex::encode(path.to_binary().unwrap())),
                header: mined.then(|| header(txid)),
                error: None,
                notes: refuted.into_iter().collect(),
            }))
            .build(),
    )
}

/// A wallet with one signed `noSend` transaction, half an hour old. The store's tracker
/// confirms the block of its funding coin, and its own when `confirmed`.
async fn made(confirmed: bool) -> (TestWallet, String) {
    let wallet = insertion::funded(&PrivateKey::random()).await.0;
    let txid = pay(&wallet).await.unwrap();
    let mut tracker = MockChainTracker::new(TIP);
    if confirmed {
        tracker.add_root(HEIGHT, txid.clone());
    }
    // The funding coin's parent is mined in a one-transaction block too.
    let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM proven_tx_reqs WHERE txid <> ?")
        .bind(&txid)
        .fetch_one(wallet.storage().writer())
        .await
        .unwrap();
    let mut parent = raw[5..37].to_vec();
    parent.reverse();
    for offset in [101, 103] {
        tracker.add_root(620_538 + offset, hex::encode(&parent));
    }
    wallet.storage().set_chain_tracker(Arc::new(tracker)).await;
    age(&wallet, 30).await;
    (wallet, txid)
}

/// The status and proof link of the transaction and of its request.
async fn words(wallet: &TestWallet, txid: &str) -> [(String, bool); 2] {
    let mut words = Vec::new();
    for table in ["transactions", "proven_tx_reqs"] {
        words.push(
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT status, proven_tx_id IS NOT NULL FROM {table} WHERE txid = ?"
            )))
            .bind(txid)
            .fetch_one(wallet.storage().writer())
            .await
            .unwrap(),
        );
    }
    words.try_into().unwrap()
}

fn both(word: &str, proven: bool) -> [(String, bool); 2] {
    [(word.to_string(), proven), (word.to_string(), proven)]
}

async fn abort(wallet: &TestWallet, txid: &str) -> Result<bool, String> {
    let reference: String = sqlx::query_scalar("SELECT reference FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(wallet.storage().writer())
        .await
        .unwrap();
    wallet
        .abort_action(AbortActionArgs { reference }, ORIGINATOR)
        .await
        .map(|r| r.aborted)
        .map_err(|e| e.to_string())
}

/// Every request made `minutes` ago.
async fn age(wallet: &TestWallet, minutes: i64) {
    sqlx::query("UPDATE proven_tx_reqs SET created_at = ?")
        .bind(chrono::Utc::now() - chrono::Duration::minutes(minutes))
        .execute(wallet.storage().writer())
        .await
        .unwrap();
}

#[tokio::test]
async fn one_pass_completes_a_mined_nosend_with_its_proof() {
    let (wallet, txid) = made(true).await;
    let store = Arc::new(wallet.storage().clone());
    store.set_max_acceptable_proof_height(TIP).await.unwrap();
    let task = CheckNoSendsTask::new(store, services(&txid, true));

    let result = task.run().await.unwrap();

    assert_eq!((result.items_processed, result.errors.len()), (1, 0));
    assert_eq!(words(&wallet, &txid).await, both("completed", true));
    let refusal = abort(&wallet, &txid).await.unwrap_err();
    assert!(
        refusal.contains("'completed' cannot be aborted"),
        "{refusal}"
    );
    let next = pay(&wallet).await.expect("its change can be spent");
    let spent_by: String = sqlx::query_scalar(
        "SELECT t.txid FROM outputs o JOIN transactions t ON t.transaction_id = o.spent_by \
         WHERE o.txid = ? AND o.change = 1",
    )
    .bind(&txid)
    .fetch_one(wallet.storage().writer())
    .await
    .unwrap();
    assert_eq!(spent_by, next);
}

/// The monitor as a one-shot process runs it: the second run processes the
/// header, which opens the proof gate, and completes the transaction.
#[tokio::test]
async fn a_monitor_completes_it_once_a_header_is_processed() {
    let (wallet, txid) = made(true).await;
    let services = services(&txid, true);
    services.set_header_for_height(header(&txid));
    let monitor = Monitor::new(Arc::new(wallet.storage().clone()), services.clone());

    monitor.run_once().await.unwrap();
    assert_eq!(words(&wallet, &txid).await, both("nosend", false));
    let results = monitor.run_once().await.unwrap();

    assert_eq!(results[&TaskType::CheckNoSends].items_processed, 1);
    assert_eq!(words(&wallet, &txid).await, both("completed", true));
}

#[tokio::test]
async fn a_monitor_over_a_manager_completes_it() {
    let (wallet, txid) = made(true).await;
    let manager = WalletStorageManager::new(
        wallet.identity_key().to_string(),
        Some(Arc::new(wallet.storage().clone())),
        None,
    );
    manager.make_available().await.unwrap();
    let services = services(&txid, true);
    services.set_header_for_height(header(&txid));
    let monitor = Monitor::new(Arc::new(manager), services);

    monitor.run_once().await.unwrap();
    monitor.run_once().await.unwrap();

    assert_eq!(words(&wallet, &txid).await, both("completed", true));
}

/// One-shot runs over a manager: its active store keeps the last ask.
#[tokio::test]
async fn a_manager_keeps_the_last_ask() {
    let (wallet, txid) = made(true).await;
    let store = Arc::new(wallet.storage().clone());
    store.set_max_acceptable_proof_height(TIP).await.unwrap();
    let key = wallet.identity_key().to_string();
    let manager = Arc::new(WalletStorageManager::new(key, Some(store), None));
    manager.make_available().await.unwrap();
    let services = services(&txid, false);

    for _ in 0..3 {
        let task = CheckNoSendsTask::new(manager.clone(), services.clone());
        task.run().await.unwrap();
    }

    assert_eq!(services.call_count("get_merkle_path"), 1);
}

#[tokio::test]
async fn one_that_is_not_mined_is_left_and_can_be_aborted() {
    let (wallet, txid) = made(true).await;
    let store = Arc::new(wallet.storage().clone());
    store.set_max_acceptable_proof_height(TIP).await.unwrap();
    let services = services(&txid, false);

    let result = CheckNoSendsTask::new(store, services.clone()).run().await;

    assert_eq!(result.unwrap().items_processed, 0);
    assert_eq!(services.call_count("get_merkle_path"), 1);
    assert_eq!(words(&wallet, &txid).await, both("nosend", false));
    assert_eq!(abort(&wallet, &txid).await, Ok(true));
}

#[tokio::test]
async fn a_proof_the_tracker_refutes_completes_nothing() {
    let (wallet, txid) = made(false).await;
    let store = Arc::new(wallet.storage().clone());
    store.set_max_acceptable_proof_height(TIP).await.unwrap();

    let result = CheckNoSendsTask::new(store, services(&txid, true))
        .run()
        .await;

    let result = result.unwrap();
    assert_eq!((result.items_processed, result.errors.len()), (0, 1));
    assert_eq!(words(&wallet, &txid).await, both("nosend", false));
    let proofs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM proven_txs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(wallet.storage().writer())
        .await
        .unwrap();
    assert_eq!(proofs, 0);
}

/// Nothing is asked while no header is processed; after one a pass is a
/// block's, by the request's age.
#[tokio::test]
async fn a_pass_follows_the_header_and_the_age() {
    let (wallet, txid) = made(true).await;
    age(&wallet, 4).await;
    let store = Arc::new(wallet.storage().clone());
    let services = services(&txid, false);
    let task = CheckNoSendsTask::new(store.clone(), services.clone());
    let asks = || services.call_count("get_merkle_path");

    task.run().await.unwrap();
    assert_eq!(asks(), 0, "no header processed: nothing is asked");
    store.set_max_acceptable_proof_height(TIP).await.unwrap();
    task.run().await.unwrap();
    assert_eq!(asks(), 0, "a block, the request under five minutes old");
    age(&wallet, 30).await;
    task.run().await.unwrap();
    assert_eq!(asks(), 0, "no new block");
    let next = TIP + 1;
    store.set_max_acceptable_proof_height(next).await.unwrap();
    task.run().await.unwrap();
    assert_eq!(asks(), 1, "a block, the request under an hour old");
    task.trigger_check();
    task.run().await.unwrap();
    assert_eq!(asks(), 1, "asked at this block already");
}

/// The daemon's header task starts the block's pass.
#[tokio::test]
async fn a_new_header_starts_a_pass() {
    use bsv_wallet_toolbox_rs::monitor::{MonitorOptions, TaskConfig};
    use std::time::Duration;

    let (wallet, txid) = made(true).await;
    let services = services(&txid, false);
    let tip = |height| BlockHeader {
        height,
        ..header(&txid)
    };
    services.set_tip_header(tip(TIP));
    let mut options = MonitorOptions::default();
    options.tasks.new_header = TaskConfig::new(Duration::from_millis(20));
    options.tasks.check_no_sends = TaskConfig::new(Duration::from_millis(20));
    let store = Arc::new(wallet.storage().clone());
    let monitor = Monitor::with_options(store, services.clone(), options);
    monitor.start().await.unwrap();

    let settled = |asks: usize| {
        let services = services.clone();
        async move {
            for _ in 0..500 {
                if services.call_count("get_merkle_path") >= asks {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            services.call_count("get_merkle_path")
        }
    };
    assert_eq!(settled(1).await, 1);
    services.set_tip_header(BlockHeader {
        nonce: 8,
        hash: "8".repeat(64),
        ..tip(TIP + 1)
    });
    assert_eq!(settled(2).await, 2);
    monitor.stop().await.unwrap();
}

/// A monitor over a remote store hands the proof to the server, whose own
/// store checks it.
#[cfg(feature = "remote")]
#[tokio::test]
async fn a_remote_store_is_handed_the_proof() {
    use bsv_rs::wallet::ProtoWallet;
    use bsv_wallet_toolbox_rs::storage::client::StorageClient;
    use serde_json::{json, Value};

    async fn run(txid: &str, answer: Value) -> (bsv_wallet_toolbox_rs::TaskResult, usize) {
        let mut server = mockito::Server::new_async().await;
        let request = json!([{
            "provenTxReqId": 9, "txid": txid, "status": "nosend",
            "createdAt": chrono::Utc::now() - chrono::Duration::minutes(30), "updatedAt": chrono::Utc::now()
        }]);
        let handed = Arc::new(std::sync::Mutex::new(0));
        let (count, txid) = (handed.clone(), txid.to_string());
        let services = services(&txid, true);
        server
            .mock("POST", "/")
            .with_body_from_request(move |r| {
                let body: Value = serde_json::from_slice(r.body().unwrap()).unwrap();
                let mut reply = json!({"jsonrpc": "2.0", "id": body["id"]});
                match body["method"].as_str().unwrap() {
                    "findProvenTxReqs" => reply["result"] = request.clone(),
                    "ingestPushProof" => {
                        assert_eq!(body["params"][0], json!(txid));
                        assert_eq!(body["params"][2], json!(HEIGHT));
                        *count.lock().unwrap() += 1;
                        reply
                            .as_object_mut()
                            .unwrap()
                            .extend(answer.as_object().unwrap().clone());
                    }
                    other => panic!("not asked: {other}"),
                }
                serde_json::to_vec(&reply).unwrap()
            })
            .create_async()
            .await;
        let wallet = ProtoWallet::new(Some(PrivateKey::random()));
        let client = StorageClient::new_unauthenticated(wallet, server.url());
        let headers = Arc::new(std::sync::atomic::AtomicU32::new(TIP));
        let task = CheckNoSendsTask::with_processed_height(Arc::new(client), services, headers);
        let result = task.run().await.unwrap();
        let handed = *handed.lock().unwrap();
        (result, handed)
    }

    let txid = "ab".repeat(32);
    let status = json!({"txid": txid, "status": "completed", "blockHeight": HEIGHT,
        "blockHash": null, "merkleRoot": null, "merklePath": null});
    let (done, handed) = run(&txid, json!({"result": {"ingested": status}})).await;
    assert_eq!((done.items_processed, done.errors.len(), handed), (1, 0, 1));

    let refuted = json!({"result": {"invalidMerkleRoot": {"computedRoot": txid}}});
    let (done, handed) = run(&txid, refuted).await;
    assert_eq!((done.items_processed, done.errors.len(), handed), (0, 1, 1));

    // A server without the method: nothing is completed, and the pass says so.
    let absent = json!({"error": {"code": -32601, "message": "Method not found: ingestPushProof"}});
    let (done, handed) = run(&txid, absent).await;
    assert_eq!((done.items_processed, done.errors.len(), handed), (0, 1, 1));
}

/// `txid` as an abort of an earlier version left it: the transaction
/// `failed`, its inputs free, its outputs closed, its request still `nosend`
/// and a month old.
async fn failed(wallet: &TestWallet, txid: &str) {
    let id: i64 = sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(wallet.storage().writer())
        .await
        .unwrap();
    for sql in [
        "UPDATE transactions SET status = 'failed' WHERE transaction_id = ?",
        "UPDATE outputs SET spendable = 1, spent_by = NULL WHERE spent_by = ?",
        "UPDATE outputs SET spendable = 0 WHERE transaction_id = ?",
    ] {
        sqlx::query(sql)
            .bind(id)
            .execute(wallet.storage().writer())
            .await
            .unwrap();
    }
    age(wallet, 30 * 24 * 60).await;
}

/// The wallet's change of `txid`: its index, value, and whether it can be
/// spent.
async fn change(wallet: &TestWallet, txid: &str) -> (u32, u64, bool) {
    let (vout, satoshis, spendable): (i64, i64, bool) = sqlx::query_as(
        "SELECT vout, satoshis, spendable FROM outputs WHERE txid = ? AND change = 1",
    )
    .bind(txid)
    .fetch_one(wallet.storage().writer())
    .await
    .unwrap();
    (vout as u32, satoshis as u64, spendable)
}

/// The no-sends task, then the unfail task, each once, where a provider
/// answers every output `unspent`.
async fn both_tasks(wallet: &TestWallet, txid: &str, unspent: MockResponse<bool>) {
    let store = Arc::new(wallet.storage().clone());
    store.set_max_acceptable_proof_height(TIP).await.unwrap();
    let chain = MockWalletServices::builder()
        .spends_are_proven(true)
        .is_utxo_response(unspent)
        .build();
    WalletStorageProvider::set_services(&*store, Arc::new(chain));
    let task = CheckNoSendsTask::new(store.clone(), services(txid, true));
    let result = task.run().await.unwrap();
    assert_eq!((result.items_processed, result.errors), (1, vec![]));
    store.un_fail().await.unwrap();
}

/// A mined transaction the store holds as `failed`: the task keeps its
/// proof, its inputs are spent by it and its change is the balance.
#[tokio::test]
async fn a_mined_nosend_held_as_failed_is_completed_and_its_change_counted() {
    let (wallet, txid) = made(true).await;
    failed(&wallet, &txid).await;

    both_tasks(&wallet, &txid, MockResponse::Success(true)).await;

    assert_eq!(words(&wallet, &txid).await, both("completed", true));
    let (_, satoshis, spendable) = change(&wallet, &txid).await;
    assert!(spendable);
    assert_eq!(insertion::balance(&wallet).await, satoshis);
}

/// The same transaction, its change spent on chain by a copy of the wallet
/// this store never saw: the proof is kept and the change stays closed.
#[tokio::test]
async fn the_change_of_a_failed_nosend_opens_only_where_the_chain_holds_it_unspent() {
    let (wallet, txid) = made(true).await;
    failed(&wallet, &txid).await;

    both_tasks(&wallet, &txid, MockResponse::Success(false)).await;

    assert_eq!(words(&wallet, &txid).await, both("completed", true));
    assert!(!change(&wallet, &txid).await.2, "spent on chain");
    assert_eq!(insertion::balance(&wallet).await, 0);
}

/// `internalizeAction` of the wallet's own change in `txid`, which the BEEF
/// proves when `proven`, into `basket` or as a payment.
async fn internalize(
    wallet: &TestWallet,
    txid: &str,
    proven: bool,
    basket: Option<&str>,
) -> Result<bool, String> {
    let store = wallet.storage();
    let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.writer())
        .await
        .unwrap();
    let id = bsv_rs::Txid::from_hex(txid).unwrap();
    let mut beef = bsv_rs::transaction::Beef::new();
    if proven {
        let bump = beef.merge_bump(MerklePath::from_coinbase_txid(id, HEIGHT));
        beef.merge_raw_tx(raw, Some(bump)).unwrap();
    } else {
        let stored: Vec<u8> =
            sqlx::query_scalar("SELECT input_beef FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_one(store.writer())
                .await
                .unwrap();
        beef = bsv_rs::transaction::Beef::from_binary(&stored).unwrap();
        beef.merge_raw_tx(raw, None).unwrap();
    }
    let (vout, prefix, suffix): (i64, String, String) = sqlx::query_as(
        "SELECT vout, derivation_prefix, derivation_suffix FROM outputs \
         WHERE txid = ? AND change = 1",
    )
    .bind(txid)
    .fetch_one(store.writer())
    .await
    .unwrap();
    let output = match basket {
        Some(basket) => insertion::insertion(vout as u32, basket),
        None => bsv_rs::wallet::InternalizeOutput {
            output_index: vout as u32,
            ..common::payment(
                &PublicKey::from_hex(wallet.identity_key()).unwrap(),
                &prefix,
                &suffix,
            )
        },
    };
    let args = common::args(beef.to_binary_atomic(id).unwrap(), output);
    let auth = insertion::storage_auth(wallet).await;
    store
        .internalize_action(&auth, args)
        .await
        .map(|r| r.is_merge)
        .map_err(|e| e.to_string())
}

const REFUSED: &str = "Validation error: Target transaction of internalizeAction \
                       has invalid status: Failed";

/// `internalizeAction` of a `failed` transaction with its proof: the proof
/// is kept, the call merges, and the change opens on the unfail task's ask.
#[tokio::test]
async fn internalizing_a_failed_transaction_with_its_proof_completes_it() {
    let (wallet, txid) = made(true).await;
    failed(&wallet, &txid).await;
    let store = wallet.storage().clone();
    store.set_max_acceptable_proof_height(TIP).await.unwrap();

    assert_eq!(internalize(&wallet, &txid, true, None).await, Ok(true));

    assert_eq!(words(&wallet, &txid).await, both("completed", true));
    assert_eq!(insertion::balance(&wallet).await, 0, "no one was asked yet");
    let chain = MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(true))
        .build();
    WalletStorageProvider::set_services(&store, Arc::new(chain));
    store.un_fail().await.unwrap();
    let (_, satoshis, spendable) = change(&wallet, &txid).await;
    assert!(spendable);
    assert_eq!(insertion::balance(&wallet).await, satoshis);
}

/// The proof is kept where the merge itself is refused.
#[tokio::test]
async fn a_refused_merge_keeps_the_proof() {
    let (wallet, txid) = made(true).await;
    failed(&wallet, &txid).await;
    let store = wallet.storage();
    store.set_max_acceptable_proof_height(TIP).await.unwrap();

    let refusal = internalize(&wallet, &txid, true, Some("tokens")).await;

    let refusal = refusal.unwrap_err();
    assert!(refusal.contains("wallet-managed change"), "{refusal}");
    assert_eq!(words(&wallet, &txid).await, both("completed", true));
}

/// With no proof, and with one the store does not take yet (its block is
/// above the last processed header), the call is refused and nothing moves.
#[tokio::test]
async fn internalizing_a_failed_transaction_without_a_checked_proof_is_refused() {
    let (wallet, txid) = made(true).await;
    failed(&wallet, &txid).await;
    let store = wallet.storage();
    let before = words(&wallet, &txid).await;

    for (gate, proven) in [(TIP, false), (HEIGHT - 1, true)] {
        store.set_max_acceptable_proof_height(gate).await.unwrap();
        let refusal = internalize(&wallet, &txid, proven, None).await;
        assert_eq!(refusal, Err(REFUSED.to_string()), "{gate} {proven}");
        assert_eq!(words(&wallet, &txid).await, before);
        assert!(!change(&wallet, &txid).await.2);
    }
}
