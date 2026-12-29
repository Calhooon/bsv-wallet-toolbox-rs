//! What a refuted proof beside the wallet's own `failed` transaction does to
//! the coins a user sees, through the wallet's doors: a payment made and
//! aborted, a proof of it the chain tracker refutes, the status review, then
//! every storage pass the monitor runs.
//!
//! No provider knows the transaction: it stays `failed`, `listOutputs` and
//! the balance read what they read before, `createAction` spends the coin
//! the abort returned, and the question put to the unfail task ends. A
//! provider knows it: the unfail task recovers it, its input spent by it
//! again, and its change opens on the provider's unspent answer alone. Both
//! roads to the refuted proof: linked by a `completed` request, or by the
//! row itself beside a request that reads `invalid` or none.
#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;

#[path = "common/abort_take.rs"]
mod abort_take;

use std::sync::Arc;
use std::time::Duration;

use abort_take::{ORIGIN, PREFIX, PROVEN_HEIGHT, SUFFIX};
use async_trait::async_trait;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{ChainTracker, ChainTrackerError, MerklePath};
use bsv_rs::wallet::{
    AbortActionArgs, CreateActionArgs, CreateActionOptions, CreateActionOutput, ListOutputsArgs,
    WalletInterface,
};
use bsv_wallet_toolbox_rs::monitor::{reask_lost_proof, LostProofReask};
use bsv_wallet_toolbox_rs::services::mock::{
    MockErrorKind, MockResponse, MockWalletServices, MockWalletServicesBuilder,
};
use bsv_wallet_toolbox_rs::services::{BroadcastStatus, GetMerklePathResult, TxStatusDetail};
use bsv_wallet_toolbox_rs::{
    GetStatusForTxidsResult, MonitorStorage, StorageSqlx, Wallet, WalletStorageProvider,
    WalletStorageWriter,
};

/// Refutes one root and confirms every other.
struct RefutesOne(String);

#[async_trait]
impl ChainTracker for RefutesOne {
    async fn is_valid_root_for_height(
        &self,
        root: &str,
        _height: u32,
    ) -> Result<bool, ChainTrackerError> {
        Ok(root != self.0)
    }
    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(PROVEN_HEIGHT + 100)
    }
}

/// How the refuted proof is linked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Road {
    /// By a `completed` request.
    Completed,
    /// By the row, its request `invalid`.
    Linked,
    /// By the row, the txid holding no request.
    LinkedNoRequest,
}

const ROADS: [Road; 3] = [Road::Completed, Road::Linked, Road::LinkedNoRequest];

/// The txid's proof at `height`, and that proof's root.
fn path_at(txid: &str, height: u32) -> (Vec<u8>, String) {
    let id = bsv_rs::Txid::from_hex(txid).unwrap();
    let path = MerklePath::from_coinbase_txid(id, height);
    let root = path.compute_root(Some(id)).unwrap().to_string();
    (path.to_binary().unwrap(), root)
}

fn statuses(txid: &str, word: &str) -> MockResponse<GetStatusForTxidsResult> {
    MockResponse::Success(GetStatusForTxidsResult {
        heard: Vec::new(),
        name: "status".to_string(),
        status: "success".to_string(),
        error: None,
        results: vec![TxStatusDetail {
            txid: txid.to_string(),
            status: word.to_string(),
            ..Default::default()
        }],
    })
}

/// The answer of path sources that hold no path.
fn no_path() -> MockResponse<GetMerklePathResult> {
    MockResponse::Success(GetMerklePathResult {
        name: Some("path".to_string()),
        merkle_path: None,
        header: None,
        error: None,
        notes: vec![],
    })
}

/// Providers that answer and do not know `txid`; no broadcaster is up.
fn unknown(txid: &str) -> MockWalletServicesBuilder {
    MockWalletServices::builder()
        .post_beef_service_unavailable()
        .is_utxo_response(MockResponse::Success(false))
        .get_merkle_path_response(no_path())
        .get_status_for_txids_response(statuses(txid, "unknown"))
}

/// Providers that serve a merkle path of `txid`; `unspent` is their word on
/// its outputs.
fn holds(txid: &str, unspent: bool) -> MockWalletServices {
    MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(unspent))
        .get_status_for_txids_response(statuses(txid, "mined"))
        .get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
            name: Some("path".to_string()),
            merkle_path: Some(hex::encode(path_at(txid, PROVEN_HEIGHT).0)),
            header: None,
            error: None,
            notes: vec![],
        }))
        .build()
}

async fn exec(s: &StorageSqlx, sql: &str) -> i64 {
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(s.writer())
        .await
        .unwrap()
        .last_insert_rowid()
}

fn payment_out(satoshis: u64) -> CreateActionArgs {
    CreateActionArgs {
        description: "a payment out".to_string(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![CreateActionOutput {
            locking_script: common::other_lock().to_binary(),
            satoshis,
            output_description: "a payment".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: None,
        options: Some(CreateActionOptions {
            accept_delayed_broadcast: Some(true),
            ..Default::default()
        }),
    }
}

struct Scene {
    wallet: Wallet<StorageSqlx, MockWalletServices>,
    store: StorageSqlx,
    /// The aborted payment.
    txid: String,
    t: i64,
    /// The received coin it spent.
    coin: i64,
}

/// A wallet of one proven coin that paid with it and aborted, the payment's
/// proof linked as `road` names and refuted by the tracker.
async fn scene(road: Road) -> Scene {
    let root = PrivateKey::random();
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&root, &sender, PREFIX, SUFFIX);
    let (proven, _) =
        common::proven_beef_paying(LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap());
    let store = StorageSqlx::in_memory().await.unwrap();
    store
        .migrate("refuted-ask", &root.public_key().to_hex())
        .await
        .unwrap();
    store.make_available().await.unwrap();
    store
        .set_max_acceptable_proof_height(PROVEN_HEIGHT + 50)
        .await
        .unwrap();
    let services = MockWalletServices::builder()
        .post_beef_service_unavailable()
        .build();
    let wallet = Wallet::new(Some(root), store.clone(), services)
        .await
        .unwrap();
    wallet
        .internalize_action(
            common::args(proven, common::payment(&sender, PREFIX, SUFFIX)),
            Some(ORIGIN),
        )
        .await
        .unwrap();
    let coin: i64 = sqlx::query_scalar("SELECT output_id FROM outputs")
        .fetch_one(store.pool())
        .await
        .unwrap();
    let txid = wallet
        .create_action(payment_out(1000), Some(ORIGIN))
        .await
        .unwrap()
        .txid
        .unwrap()
        .to_string();
    let (t, reference): (i64, String) =
        sqlx::query_as("SELECT transaction_id, reference FROM transactions WHERE txid = ?")
            .bind(&txid)
            .fetch_one(store.pool())
            .await
            .unwrap();
    wallet
        .abort_action(AbortActionArgs { reference }, Some(ORIGIN))
        .await
        .unwrap();
    let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM proven_tx_reqs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let (path, refuted) = path_at(&txid, PROVEN_HEIGHT);
    let p = exec(
        &store,
        &format!(
            "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
             VALUES ('{txid}', {PROVEN_HEIGHT}, 0, '{}', '{refuted}', X'{}', X'{}')",
            "bb".repeat(32),
            hex::encode(path),
            hex::encode(raw)
        ),
    )
    .await;
    if road == Road::Completed {
        exec(&store, &format!("UPDATE proven_tx_reqs SET status = 'completed', proven_tx_id = {p} WHERE txid = '{txid}'")).await;
    } else {
        exec(
            &store,
            &format!("UPDATE transactions SET proven_tx_id = {p} WHERE transaction_id = {t}"),
        )
        .await;
    }
    if road == Road::LinkedNoRequest {
        exec(
            &store,
            &format!("DELETE FROM proven_tx_reqs WHERE txid = '{txid}'"),
        )
        .await;
    }
    store.set_chain_tracker(Arc::new(RefutesOne(refuted))).await;
    Scene {
        wallet,
        store,
        txid,
        t,
        coin,
    }
}

impl Scene {
    async fn row(&self) -> String {
        sqlx::query_scalar("SELECT status FROM transactions WHERE transaction_id = ?")
            .bind(self.t)
            .fetch_one(self.store.pool())
            .await
            .unwrap()
    }
    async fn request(&self) -> Option<String> {
        sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(&self.txid)
            .fetch_optional(self.store.pool())
            .await
            .unwrap()
    }
    /// Every output row of the store: id, spendable, its spender.
    async fn coins(&self) -> Vec<(i64, bool, Option<i64>)> {
        sqlx::query_as("SELECT output_id, spendable, spent_by FROM outputs ORDER BY output_id")
            .fetch_all(self.store.pool())
            .await
            .unwrap()
    }
    /// The payment's change: spendable, its spender.
    async fn change(&self) -> (bool, Option<i64>) {
        sqlx::query_as(
            "SELECT spendable, spent_by FROM outputs WHERE transaction_id = ? AND change = 1",
        )
        .bind(self.t)
        .fetch_one(self.store.pool())
        .await
        .unwrap()
    }
    async fn coin(&self) -> (bool, Option<i64>) {
        sqlx::query_as("SELECT spendable, spent_by FROM outputs WHERE output_id = ?")
            .bind(self.coin)
            .fetch_one(self.store.pool())
            .await
            .unwrap()
    }
    /// What the user sees: `listOutputs`' coins and the balance.
    async fn seen(&self) -> (u64, Vec<u64>, u64) {
        let listed = self
            .wallet
            .list_outputs(
                ListOutputsArgs {
                    basket: "default".to_string(),
                    tags: None,
                    tag_query_mode: None,
                    include: None,
                    include_custom_instructions: None,
                    include_tags: None,
                    include_labels: None,
                    limit: None,
                    offset: None,
                    seek_permission: None,
                },
                Some(ORIGIN),
            )
            .await
            .unwrap();
        (
            listed.total_outputs,
            listed.outputs.iter().map(|o| o.satoshis).collect(),
            self.wallet.balance().await.unwrap().total,
        )
    }
    async fn review(&self) {
        MonitorStorage::review_status(&self.store).await.unwrap();
    }
    /// Every row two hours old: past the unfail task's hour.
    async fn age(&self) {
        for table in ["proven_tx_reqs", "transactions"] {
            exec(
                &self.store,
                &format!("UPDATE {table} SET created_at = strftime('%Y-%m-%dT%H:%M:%fZ','now','-2 hours'), updated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now','-2 hours')"),
            )
            .await;
        }
    }
    /// The storage passes the monitor's tasks run, `rounds` times.
    async fn passes(&self, rounds: usize) {
        for _ in 0..rounds {
            self.age().await;
            let s = &self.store;
            s.synchronize_transaction_statuses().await.unwrap();
            s.send_waiting_transactions(Duration::ZERO).await.unwrap();
            s.abort_abandoned(Duration::ZERO).await.unwrap();
            s.un_fail().await.unwrap();
            MonitorStorage::review_status(s).await.unwrap();
        }
    }
}

/// No provider knows the transaction: nothing is counted, nothing of it is
/// selected, the row is `failed` after the passes, every coin is where it
/// was, and the question ended.
#[tokio::test]
async fn a_transaction_no_provider_knows_stays_failed_and_counts_nothing() {
    for road in ROADS {
        let s = scene(road).await;
        s.store.set_services(Arc::new(unknown(&s.txid).build()));
        let coins = s.coins().await;
        let seen = s.seen().await;
        assert_eq!(seen.0, 1, "{road:?}: the returned coin alone");

        s.review().await;
        assert_eq!(s.row().await, "failed", "{road:?}: after the review");
        assert_eq!(s.request().await.as_deref(), Some("unfail"), "{road:?}");
        assert_eq!(s.coins().await, coins, "{road:?}: after the review");
        assert_eq!(s.seen().await, seen, "{road:?}: after the review");

        s.passes(12).await;
        assert_eq!(s.row().await, "failed", "{road:?}: after the passes");
        assert_eq!(s.request().await.as_deref(), Some("invalid"), "{road:?}");
        assert_eq!(s.coins().await, coins, "{road:?}: after the passes");
        assert_eq!(s.seen().await, seen, "{road:?}: after the passes");

        // The next payment spends the returned coin and nothing of the
        // failed one.
        s.wallet
            .create_action(payment_out(1000), Some(ORIGIN))
            .await
            .unwrap();
        let (_, spender) = s.coin().await;
        assert!(spender.is_some_and(|by| by != s.t), "{road:?}");
        assert_eq!(s.change().await, (false, None), "{road:?}");
    }
}

/// A provider serves the transaction's path: the unfail task's next pass
/// recovers it, its input spent by it, its change open on the unspent answer
/// and closed without one.
#[tokio::test]
async fn a_transaction_a_provider_holds_comes_back_and_its_change_opens_on_the_unspent_answer() {
    for road in ROADS {
        for unspent in [true, false] {
            let s = scene(road).await;
            s.review().await;
            assert_eq!(s.row().await, "failed", "{road:?}: no word yet");
            s.store.set_services(Arc::new(holds(&s.txid, unspent)));
            s.store.un_fail().await.unwrap();
            assert_eq!(s.row().await, "unproven", "{road:?}");
            assert_eq!(s.request().await.as_deref(), Some("unmined"), "{road:?}");
            assert_eq!(s.coin().await, (false, Some(s.t)), "{road:?}");
            assert_eq!(s.change().await, (unspent, None), "{road:?} {unspent}");
            // Withheld, it opens at the pass a provider answers it unspent.
            s.store.set_services(Arc::new(holds(&s.txid, true)));
            s.store.un_fail().await.unwrap();
            assert_eq!(s.change().await, (true, None), "{road:?} {unspent}");
        }
    }
}

/// A transaction a reorganisation displaced: no path, and a status source
/// knows it. The first pass finds no path; the task's hourly check of an
/// ended request hears the status and recovers it.
#[tokio::test]
async fn a_displaced_transaction_a_status_source_knows_comes_back() {
    for road in ROADS {
        let s = scene(road).await;
        s.review().await;
        let known = MockWalletServices::builder()
            .is_utxo_response(MockResponse::Success(true))
            .get_merkle_path_response(no_path())
            .get_status_for_txids_response(statuses(&s.txid, "known"))
            .build();
        s.store.set_services(Arc::new(known));
        s.store.un_fail().await.unwrap();
        assert_eq!(s.row().await, "failed", "{road:?}");
        s.age().await;
        s.store.un_fail().await.unwrap();
        assert_eq!(s.row().await, "unproven", "{road:?}");
        assert_eq!(s.coin().await, (false, Some(s.t)), "{road:?}");
        assert_eq!(s.change().await, (true, None), "{road:?}");
    }
}

/// A provider that does not answer ends nothing: the question stands, with
/// nothing held and nothing counted, until one answers.
#[tokio::test]
async fn a_question_no_provider_answered_stands_and_holds_nothing() {
    let s = scene(Road::Completed).await;
    let (coins, seen) = (s.coins().await, s.seen().await);
    s.review().await;
    let silent = MockWalletServices::builder()
        .get_merkle_path_response(MockResponse::Error(
            MockErrorKind::NetworkError,
            "down".to_string(),
        ))
        .build();
    s.store.set_services(Arc::new(silent));
    s.store.un_fail().await.unwrap();
    assert_eq!(s.request().await.as_deref(), Some("unfail"));
    assert_eq!(s.row().await, "failed");
    assert_eq!((s.coins().await, s.seen().await), (coins, seen));
}

/// The coin's row names its transaction in upper case, or by its
/// transaction row alone: the recovery marks it spent by the recovered row
/// all the same.
#[tokio::test]
async fn the_recovery_finds_the_input_whichever_column_and_case_name_it() {
    for write in ["txid = upper(txid)", "txid = NULL", "txid = ''"] {
        let s = scene(Road::Completed).await;
        exec(
            &s.store,
            &format!("UPDATE outputs SET {write} WHERE output_id = {}", s.coin),
        )
        .await;
        s.review().await;
        s.store.set_services(Arc::new(holds(&s.txid, true)));
        s.store.un_fail().await.unwrap();
        assert_eq!(s.row().await, "unproven", "{write}");
        assert_eq!(s.coin().await, (false, Some(s.t)), "{write}");
    }
}

/// The reorg path's one announce of a lost proof posts no transaction whose
/// every row is `failed`: its coins are the user's again.
#[tokio::test]
async fn a_failed_transaction_is_not_announced_when_its_proof_is_lost() {
    let s = scene(Road::Completed).await;
    assert!(MonitorStorage::demote_stale_proof(&s.store, &s.txid)
        .await
        .unwrap());
    let services = Arc::new(
        MockWalletServices::builder()
            .post_beef_success()
            .broadcaster_statuses(vec![("arc".to_string(), BroadcastStatus::Unknown)])
            .build(),
    );
    s.store.set_services(services.clone());
    let reask = reask_lost_proof(&s.store, services.as_ref(), &s.txid).await;
    assert!(
        matches!(reask, LostProofReask::AnnounceFailed(_)),
        "{reask:?}"
    );
    assert_eq!(services.call_count("post_beef"), 0);
    assert_eq!(s.row().await, "failed");
}
