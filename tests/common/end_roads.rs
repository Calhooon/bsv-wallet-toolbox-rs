//! Every road that writes a transaction `failed`, each taken over one line:
//! P spends a coin; C spends P's change and a second coin; U, an action not
//! signed yet, spends C's change. Shared by `ends_with_its_ancestor_tests.rs`
//! (what ends) and `ended_record_tests.rs` (what is recorded of it).
#![allow(dead_code)]

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{
    GetMerklePathResult, GetRawTxResult, GetStatusForTxidsResult, TxStatusDetail,
};
use bsv_wallet_toolbox_rs::{
    MonitorStorage, StorageSqlx, WalletServices, WalletStorageProvider, WalletStorageWriter,
};

use super::common;
use super::standing::*;

/// A road that writes a transaction `failed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Road {
    /// `retire_undeliverable_txid`: a host's word.
    Retire,
    /// A competitor's checked proof, found by the proof pass.
    Beaten,
    /// `abortAction` of a payment queued or posted.
    AbortSending,
    /// `abortAction` of a payment never sent, its child known by bytes alone.
    AbortNoSend,
    /// `retire_poisoned_chain`.
    Poisoned,
    /// `mark_transaction_rejected`: a broadcaster's word.
    Rejected,
    /// The end of a received payment nobody took.
    HoldEnds,
    /// `mark_internalized_tx_failed`.
    Internalized,
    /// The status review, check 1: a request that reads `invalid`.
    InvalidWord,
    /// The status review, check 4: a `failed` payment an older store left.
    LeftByAnOlderStore,
    /// The send-waiting pass over bytes that are no transaction.
    Unreadable,
    /// A sync that brings the payment `failed`.
    Sync,
}

pub const ROADS: [Road; 12] = [
    Road::Retire,
    Road::Beaten,
    Road::AbortSending,
    Road::AbortNoSend,
    Road::Poisoned,
    Road::Rejected,
    Road::HoldEnds,
    Road::Internalized,
    Road::InvalidWord,
    Road::LeftByAnOlderStore,
    Road::Unreadable,
    Road::Sync,
];

pub struct Line {
    pub root: PrivateKey,
    pub store: StorageSqlx,
    pub w: W,
    pub funds: Vec<String>,
    pub p: String,
    pub c: String,
    /// U's row.
    pub u: i64,
    /// A second store of the wallet, for a sync.
    pub other: Option<StorageSqlx>,
}

pub async fn set_words(store: &StorageSqlx, txid: &str, row: &str, request: &str) {
    for (statement, word) in [
        ("UPDATE transactions SET status = ? WHERE txid = ?", row),
        (
            "UPDATE proven_tx_reqs SET status = ? WHERE txid = ?",
            request,
        ),
    ] {
        let set = sqlx::query(statement).bind(word).bind(txid);
        set.execute(store.writer()).await.unwrap();
    }
}

/// P `sending`; C as `child` and `request` say; U not signed.
pub async fn line(child: &str, request: &str) -> Line {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let mut funds = vec![fund(&root, &w, SUFFIXES[0]).await];
    let p = pay(&w, 1000).await;
    set_words(&store, &p, "unproven", "unmined").await;
    funds.push(fund(&root, &w, SUFFIXES[1]).await);
    let c = pay(&w, 12_000).await;
    set_words(&store, &c, "unproven", "unmined").await;
    unsigned(&w, 3000).await;
    let of_c: i64 = sqlx::query_scalar(
        "SELECT o.spent_by FROM outputs o WHERE o.change = 1 AND o.txid = ? \
         AND o.spent_by IS NOT NULL LIMIT 1",
    )
    .bind(&c)
    .fetch_one(store.pool())
    .await
    .unwrap();
    set_words(&store, &c, child, request).await;
    set_words(&store, &p, "sending", "unsent").await;
    Line {
        root,
        store,
        w,
        funds,
        p,
        c,
        u: of_c,
        other: None,
    }
}

/// Another transaction that spends the coin P spends.
pub fn competitor(coin: &str) -> Transaction {
    let mut tx = Transaction::new();
    let mut input = TransactionInput::new(coin.parse().unwrap(), 0);
    input.unlocking_script = Some(common::anyone_unlock());
    tx.inputs_mut().push(input);
    tx.outputs_mut()
        .push(TransactionOutput::new(777, common::other_lock()));
    tx
}

pub fn nobody_knows() -> bsv_wallet_toolbox_rs::services::mock::MockWalletServicesBuilder {
    MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(false))
        .get_status_for_txids_response(MockResponse::Error(
            bsv_wallet_toolbox_rs::services::mock::MockErrorKind::ServiceError,
            "down".into(),
        ))
}

/// Every status source answers that it does not know `txid`.
pub fn absent(txid: &str) -> MockWalletServices {
    nobody_knows()
        .post_beef_response(MockResponse::Error(
            bsv_wallet_toolbox_rs::services::mock::MockErrorKind::ServiceError,
            "down".into(),
        ))
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "status".into(),
            status: "success".into(),
            error: None,
            results: vec![TxStatusDetail::new(txid, "unknown", None)],
        }))
        .build()
}

pub fn serve(store: &StorageSqlx, services: MockWalletServices) -> Arc<dyn WalletServices> {
    let services: Arc<dyn WalletServices> = Arc::new(services);
    store.set_services(services.clone());
    services
}

impl Line {
    /// What the road finds, written ahead of it.
    pub async fn ready(&mut self, road: Road) {
        let (store, p) = (&self.store, self.p.as_str());
        match road {
            Road::AbortNoSend => {
                set_words(store, p, "nosend", "nosend").await;
                // C is in the store by its bytes alone.
                let unnamed = "UPDATE outputs SET spent_by = NULL WHERE txid = ?";
                sql(store, unnamed, p).await;
            }
            Road::HoldEnds => {
                sql(
                    store,
                    "UPDATE transactions SET is_outgoing = 0 WHERE txid = ?",
                    p,
                )
                .await;
                let history = "UPDATE proven_tx_reqs SET history = \
                    '{\"offers\":{\"posts\":1000,\"lastAt\":\"2020-01-01T00:00:00Z\",\
                      \"triedAt\":\"2020-01-01T00:00:00Z\"}}' WHERE txid = ?";
                sql(store, history, p).await;
            }
            Road::InvalidWord => set_words(store, p, "sending", "invalid").await,
            Road::LeftByAnOlderStore => set_words(store, p, "failed", "invalid").await,
            Road::Unreadable => {
                for statement in [
                    "UPDATE transactions SET raw_tx = X'01' WHERE txid = ?",
                    "UPDATE proven_tx_reqs SET raw_tx = X'01' WHERE txid = ?",
                ] {
                    sql(store, statement, p).await;
                }
            }
            Road::Beaten => {
                let by = competitor(&self.funds[0]).id();
                let queued = "UPDATE proven_tx_reqs SET history = \
                    json_object('competitorsQueued', json_array(?1)) WHERE txid = ?2";
                let set = sqlx::query(queued).bind(by).bind(p);
                set.execute(store.writer()).await.unwrap();
            }
            Road::Sync => {
                let identity = self.root.public_key().to_hex();
                let (other, _) = open(&self.root, "2").await;
                sync(store, &other, &identity).await;
                tokio::time::sleep(Duration::from_millis(20)).await;
                // The other device gave P up and never knew C.
                for statement in [
                    "UPDATE transactions SET status = 'failed', \
                     updated_at = strftime('%Y-%m-%dT%H:%M:%f', 'now', '+1 minute')||'+00:00' \
                     WHERE txid = ?",
                    "UPDATE proven_tx_reqs SET status = 'invalid', \
                     updated_at = strftime('%Y-%m-%dT%H:%M:%f', 'now', '+1 minute')||'+00:00' \
                     WHERE txid = ?",
                ] {
                    sql(&other, statement, p).await;
                }
                self.other = Some(other);
            }
            Road::Retire
            | Road::AbortSending
            | Road::Poisoned
            | Road::Rejected
            | Road::Internalized => {}
        }
    }

    pub async fn take(&self, road: Road) -> Result<(), String> {
        let (store, p) = (&self.store, self.p.as_str());
        let told = |e: bsv_wallet_toolbox_rs::Error| e.to_string();
        match road {
            Road::Retire => {
                let services = absent(p);
                let done = store.retire_undeliverable_txid(&services, p, "invalid");
                done.await.map(|_| ()).map_err(told)
            }
            Road::Beaten => {
                let by = competitor(&self.funds[0]);
                let services = nobody_knows()
                    .get_raw_tx_response(MockResponse::Success(GetRawTxResult {
                        name: "mock".into(),
                        txid: by.id(),
                        raw_tx: Some(by.to_binary()),
                        error: None,
                        could_not_look: false,
                    }))
                    .get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
                        name: Some("mock".into()),
                        merkle_path: Some(hex::encode(path_of(&by.id()))),
                        header: None,
                        error: None,
                        notes: vec![],
                    }));
                serve(store, services.build());
                let done = MonitorStorage::synchronize_transaction_statuses(store).await;
                done.map(|_| ()).map_err(told)
            }
            Road::AbortSending | Road::AbortNoSend => try_abort(&self.w, p).await,
            Road::Poisoned => {
                let services = absent(p);
                let done = store.retire_poisoned_chain(&services, p, "invalid", true);
                done.await.map(|_| ()).map_err(told)
            }
            Road::Rejected => {
                let done = MonitorStorage::mark_transaction_rejected(store, p, false).await;
                done.map(|_| ()).map_err(told)
            }
            Road::HoldEnds | Road::Unreadable => {
                serve(store, absent(p));
                pass(store, 120).await;
                let done = MonitorStorage::send_waiting_transactions(store, Duration::ZERO);
                done.await.map(|_| ()).map_err(told)
            }
            Road::Internalized => {
                let done = WalletStorageWriter::mark_internalized_tx_failed(store, p).await;
                done.map_err(told)
            }
            Road::InvalidWord | Road::LeftByAnOlderStore => {
                let done = MonitorStorage::review_status(store).await;
                done.map(|_| ()).map_err(told)
            }
            Road::Sync => {
                let (from, to) = (self.other.clone().unwrap(), store.clone());
                let identity = self.root.public_key().to_hex();
                let done = tokio::spawn(async move { sync(&from, &to, &identity).await });
                done.await.map_err(|e| e.to_string())
            }
        }
    }

    /// The words of P, C and U, and of the requests of P and C.
    pub async fn words(&self) -> [String; 5] {
        let u = sqlx::query_scalar("SELECT status FROM transactions WHERE transaction_id = ?")
            .bind(self.u)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        [
            word(&self.store, &self.p).await,
            word(&self.store, &self.c).await,
            u,
            request(&self.store, &self.p).await.unwrap(),
            request(&self.store, &self.c).await.unwrap(),
        ]
    }

    /// Open outputs of C and U, and the records of a payment that stands on
    /// an ended one.
    pub async fn open_and_recorded(&self) -> (i64, i64) {
        sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM outputs o JOIN transactions t USING (transaction_id) \
                     WHERE o.spendable = 1 AND (t.txid = ?1 OR t.transaction_id = ?2)), \
                    (SELECT COUNT(*) FROM monitor_events WHERE event = 'inputHeldByAnother')",
        )
        .bind(&self.c)
        .bind(self.u)
        .fetch_one(self.store.pool())
        .await
        .unwrap()
    }

    /// A fault in the write that ends C.
    pub async fn cut(&self) {
        let trigger = format!(
            "CREATE TRIGGER cut BEFORE UPDATE OF status ON transactions \
             WHEN NEW.status = 'failed' AND OLD.txid = '{}' \
             BEGIN SELECT RAISE(ABORT, 'cut'); END",
            self.c
        );
        let made = sqlx::query(sqlx::AssertSqlSafe(trigger));
        made.execute(self.store.writer()).await.unwrap();
    }

    pub async fn uncut(&self) {
        let dropped = sqlx::query("DROP TRIGGER cut").execute(self.store.writer());
        dropped.await.unwrap();
    }

    /// The coin from outside that C spends is not free for another payment
    /// but where an explorer was asked of it.
    pub async fn outside_coin_is_held(&self) -> bool {
        coin(&self.store, &self.funds[1]).await == (false, Some(self.c.clone()))
    }
}

/// A received payment that lost its coin to another transaction, whose
/// checked proof the store holds: the store, the payment's txid.
pub async fn received_and_lost() -> (StorageSqlx, String) {
    let (store, _, funds) = funded(1).await;
    let paid = funds[0].clone();
    lose(&store, &paid).await;
    (store, paid)
}

/// The rival's transaction at a coin `txid` spends, checked and mined, and
/// `txid` ended by it. Returns the rival's txid.
pub async fn lose(store: &StorageSqlx, txid: &str) -> String {
    let rival = rival_proven(store, txid).await;
    serve(store, nobody_knows().build());
    MonitorStorage::synchronize_transaction_statuses(store)
        .await
        .unwrap();
    assert_eq!(word(store, txid).await, "failed", "the payment lost");
    rival
}

/// The checked proof of a rival's transaction at a coin `txid` spends, in the
/// store, with nothing ended by it yet. Returns the rival's txid.
pub async fn rival_proven(store: &StorageSqlx, txid: &str) -> String {
    let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let source = Transaction::from_binary(&raw).unwrap().inputs()[0]
        .get_source_txid()
        .unwrap()
        .to_string();
    let rival = competitor(&source);
    let path = path_of(&rival.id());
    let root = bsv_rs::transaction::MerklePath::from_binary(&path)
        .unwrap()
        .compute_root(None)
        .unwrap()
        .to_string();
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
         VALUES (?, ?, 0, ?, ?, ?, ?)",
    )
    .bind(rival.id())
    .bind(HEIGHT)
    .bind("bb".repeat(32))
    .bind(&root)
    .bind(path)
    .bind(rival.to_binary())
    .execute(store.writer())
    .await
    .unwrap();
    let checked = "INSERT INTO proof_root_checks (txid, height, merkle_root, checked_at) \
                   VALUES (?, ?, lower(?), CURRENT_TIMESTAMP)";
    let checked = sqlx::query(checked)
        .bind(rival.id())
        .bind(HEIGHT)
        .bind(root);
    checked.execute(store.writer()).await.unwrap();
    store.index_inputs_again().await.unwrap();
    rival.id()
}
