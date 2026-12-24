//! WHAT STANDS HOLDS ITS COINS, AND ONE COIN IS COUNTED ONCE (#967).
//!
//! The histories: no date decides whether a coin is spent; every way back
//! of a transaction that had ended is recorded; a release frees a coin only
//! in the write that ends the transaction it was held for; of two standing
//! payments that share a coin one is offered; and a payment built on an
//! ended one is not offered, unless its own proof shows the other mined.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::script::ProtocolEra;
use bsv_rs::transaction::{ChainTracker, ChainTrackerError, MerklePath};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{GetStatusForTxidsResult, TxStatusDetail};
use bsv_wallet_toolbox_rs::storage::broadcast::BroadcastOutcome;
use bsv_wallet_toolbox_rs::storage::{RequestSyncChunkArgs, SyncOffset};
use bsv_wallet_toolbox_rs::{
    MonitorStorage, ProofIngestOutcome, StorageSqlx, Wallet, WalletServices, WalletStorageProvider,
    WalletStorageSync, WalletStorageWriter,
};
use common::*;

const APP: Option<&str> = Some("test.local");
const PREFIX: &str = "dW5mYWlsLXByZWZpeA==";
const SUFFIXES: [&str; 2] = ["dW5mYWlsLXN1ZmZpeA==", "c2Vjb25kLXN1ZmZpeA=="];
const HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 150;

type W = Wallet<StorageSqlx, MockWalletServices>;

/// Headers that hold every root.
struct Headers;

#[async_trait]
impl ChainTracker for Headers {
    async fn is_valid_root_for_height(&self, _: &str, _: u32) -> Result<bool, ChainTrackerError> {
        Ok(true)
    }
    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(HEIGHT + 100)
    }
}

/// Services by which every coin reads unspent.
fn unspent() -> MockWalletServices {
    MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(true))
        .build()
}

async fn open(root: &PrivateKey, key: &str) -> (StorageSqlx, W) {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("standing", &key.repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    let w: W = Wallet::new(Some(root.clone()), store.clone(), unspent())
        .await
        .unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    MonitorStorage::set_max_acceptable_proof_height(&store, u32::MAX)
        .await
        .unwrap();
    (store, w)
}

/// One received coin of 9500 satoshis.
async fn fund(root: &PrivateKey, w: &W, suffix: &str) -> String {
    let sender = PrivateKey::random().public_key();
    let (tx, txid) = paying_derived(root, &sender, PREFIX, suffix);
    let args = InternalizeActionArgs {
        tx,
        outputs: vec![payment(0, PREFIX, suffix, &sender.to_hex())],
        description: "a payment in".into(),
        labels: None,
        seek_permission: None,
    };
    w.internalize_action(args, APP).await.unwrap();
    txid
}

/// A wallet of `coins` received coins; the store, the wallet, their txids.
async fn funded(coins: usize) -> (StorageSqlx, W, Vec<String>) {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let mut funds = Vec::new();
    for suffix in SUFFIXES.iter().take(coins) {
        funds.push(fund(&root, &w, suffix).await);
    }
    (store, w, funds)
}

fn payment_of(satoshis: u64, no_send: bool, sign: bool) -> CreateActionArgs {
    CreateActionArgs {
        description: "a payment out".into(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![CreateActionOutput {
            locking_script: other_lock().to_binary(),
            satoshis,
            output_description: "a payment".into(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: Some(vec!["underReceivedRule".into()]),
        options: Some(CreateActionOptions {
            sign_and_process: Some(sign),
            no_send: Some(no_send),
            accept_delayed_broadcast: Some(true),
            ..Default::default()
        }),
    }
}

/// A signed payment never sent; its txid.
async fn pay(w: &W, satoshis: u64) -> String {
    let paid = w.create_action(payment_of(satoshis, true, true), APP).await;
    paid.unwrap().txid.unwrap().to_string()
}

/// A payment made and not signed; its reference.
async fn unsigned(w: &W, satoshis: u64) -> Vec<u8> {
    let made = w
        .create_action(payment_of(satoshis, false, false), APP)
        .await;
    made.unwrap().signable_transaction.unwrap().reference
}

async fn try_abort(w: &W, reference: &str) -> Result<(), String> {
    let reference = reference.to_string();
    let answer = w.abort_action(AbortActionArgs { reference }, APP).await;
    answer.map(|_| ()).map_err(|e| e.to_string())
}

async fn abort(w: &W, reference: &str) {
    try_abort(w, reference).await.unwrap();
}

/// A status frame: the network has seen it.
async fn seen(store: &StorageSqlx, txid: &str) {
    MonitorStorage::mark_transaction_seen_on_network(store, txid)
        .await
        .unwrap();
}

/// A proof this store checks.
async fn mined(store: &StorageSqlx, txid: &str) {
    let path = path_of(txid);
    let stored = store
        .ingest_merkle_proof(txid, &path, HEIGHT, &"cc".repeat(32), None)
        .await
        .unwrap();
    assert!(
        matches!(stored, ProofIngestOutcome::Ingested(_)),
        "{stored:?}"
    );
}

fn path_of(txid: &str) -> Vec<u8> {
    let txid = bsv_rs::Txid::from_hex(txid).unwrap();
    MerklePath::from_coinbase_txid(txid, HEIGHT)
        .to_binary()
        .unwrap()
}

async fn sql(store: &StorageSqlx, statement: &'static str, bind: &str) {
    sqlx::query(statement)
        .bind(bind)
        .execute(store.writer())
        .await
        .unwrap();
}

async fn word(store: &StorageSqlx, txid: &str) -> String {
    sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap()
}

async fn request(store: &StorageSqlx, txid: &str) -> Option<String> {
    sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_optional(store.pool())
        .await
        .unwrap()
}

/// Output 0 of `source`: spendable, and its spender's txid.
async fn coin(store: &StorageSqlx, source: &str) -> (bool, Option<String>) {
    sqlx::query_as(
        "SELECT o.spendable, t.txid FROM outputs o \
         LEFT JOIN transactions t ON t.transaction_id = o.spent_by \
         WHERE o.txid = ? ORDER BY o.vout LIMIT 1",
    )
    .bind(source)
    .fetch_one(store.pool())
    .await
    .unwrap()
}

/// The transactions whose change `listOutputs` lists.
async fn listed(w: &W) -> BTreeSet<String> {
    let mut args: ListOutputsArgs = serde_json::from_str(r#"{"basket":"default"}"#).unwrap();
    args.limit = Some(1000);
    let listed = w.list_outputs(args, APP).await.unwrap();
    assert_eq!(listed.total_outputs as usize, listed.outputs.len());
    let txids = listed.outputs.iter().map(|o| o.outpoint.txid.to_string());
    txids.collect()
}

fn only(txids: &[&String]) -> BTreeSet<String> {
    txids.iter().map(|t| (*t).clone()).collect()
}

/// The source transactions a payment of `satoshis` would take from.
async fn sources(store: &StorageSqlx, w: &W, satoshis: u64) -> Result<BTreeSet<String>, String> {
    let made = w
        .create_action(payment_of(satoshis, false, false), APP)
        .await
        .map_err(|e| e.to_string())?;
    let taken: Vec<String> = sqlx::query_scalar(
        "SELECT txid FROM outputs WHERE spent_by = (SELECT MAX(transaction_id) FROM transactions)",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    abort(w, &to_base64(&made.signable_transaction.unwrap().reference)).await;
    Ok(taken.into_iter().collect())
}

/// The first `satoshis` of a coin of `source` that a payment would take.
async fn offered(store: &StorageSqlx, w: &W, source: &str) -> bool {
    for satoshis in [100, 3000, 6000, 8000, 12000, 15000] {
        if let Ok(taken) = sources(store, w, satoshis).await {
            if taken.contains(source) {
                return true;
            }
        }
    }
    false
}

/// The whole of `from` offered to `to`, as a first sync is.
async fn sync(from: &StorageSqlx, to: &StorageSqlx, identity: &str) {
    let names = "provenTx outputBasket outputTag txLabel transaction output txLabelMap \
                 outputTagMap certificate certificateField commission provenTxReq";
    let args = RequestSyncChunkArgs {
        from_storage_identity_key: from.storage_identity_key().to_string(),
        to_storage_identity_key: to.storage_identity_key().to_string(),
        identity_key: identity.into(),
        since: None,
        max_rough_size: 10_000_000,
        max_items: 1000,
        offsets: names
            .split_whitespace()
            .map(|n| SyncOffset {
                name: n.into(),
                offset: 0,
            })
            .collect(),
    };
    let chunk = from.get_sync_chunk(args.clone()).await.unwrap();
    to.process_sync_chunk(args, chunk).await.unwrap();
}

/// `minutes` pass: every stamp of the store is that much older.
async fn pass(store: &StorageSqlx, minutes: i64) {
    for table in ["transactions", "outputs", "proven_txs", "proven_tx_reqs"] {
        let older = |c: &str| {
            format!("{c} = strftime('%Y-%m-%dT%H:%M:%f', {c}, '-{minutes} minutes')||'+00:00'")
        };
        let statement = format!(
            "UPDATE {table} SET {}, {}",
            older("created_at"),
            older("updated_at")
        );
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(store.writer())
            .await
            .unwrap();
    }
}

// ---- no date decides

/// Two devices of one wallet, honest clocks. A gives X up; B sees it mined;
/// A pays Y with the coin `gap` minutes later; B's rows reach A; A gives Y
/// up. X spent the coin whatever the hour.
#[tokio::test]
async fn a_coin_a_synced_transaction_spent_is_opened_by_no_abort_whatever_its_date() {
    for gap in [0, 5, 30, 60, 60 * 24 * 40] {
        let root = PrivateKey::random();
        let identity = root.public_key().to_hex();
        let (a, wa) = open(&root, "1").await;
        let (b, _wb) = open(&root, "2").await;
        let fund = fund(&root, &wa, SUFFIXES[0]).await;
        let x = pay(&wa, 1000).await;
        sync(&a, &b, &identity).await;
        for store in [&a, &b] {
            pass(store, 2).await;
        }
        abort(&wa, &x).await;
        for store in [&a, &b] {
            pass(store, 2).await;
        }
        seen(&b, &x).await;
        mined(&b, &x).await;
        for store in [&a, &b] {
            pass(store, gap).await;
        }
        let y = pay(&wa, 1100).await;
        sync(&b, &a, &identity).await;
        assert_eq!(word(&a, &x).await, "completed", "gap {gap}");
        abort(&wa, &y).await;
        assert_eq!(coin(&a, &fund).await, (false, Some(x)), "gap {gap}");
        assert!(!offered(&a, &wa, &fund).await, "gap {gap}");
    }
}

/// One store whose host's clock was set back when X was mined.
#[tokio::test]
async fn a_clock_set_back_opens_no_spent_coin() {
    for back in ["-5 minutes", "-30 minutes", "-400 days"] {
        let (store, w, funds) = funded(1).await;
        let x = pay(&w, 1000).await;
        abort(&w, &x).await;
        let y = pay(&w, 1100).await;
        mined(&store, &x).await;
        sqlx::query(
            "UPDATE transactions SET created_at = datetime(created_at, ?1), \
             updated_at = datetime(updated_at, ?1) WHERE txid = ?2",
        )
        .bind(back)
        .bind(&x)
        .execute(store.writer())
        .await
        .unwrap();
        abort(&w, &y).await;
        assert_eq!(coin(&store, &funds[0]).await, (false, Some(x)), "{back}");
    }
}

// ---- every way back writes the record

/// The ways a transaction this store had ended comes to stand again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Back {
    /// A status frame.
    Frame,
    /// The answer to its own post.
    Answer,
    /// The unfail task, on a status source's word.
    Unfail,
    /// Another device's row, brought by a sync.
    Sync,
    /// A checked proof.
    Proof,
}

/// X is given up, E takes its coin and is taken by the network, X comes back
/// by each way: one of the two changes is offered. Until X is mined it is
/// E's, which holds the coin; X mined, E's is worth nothing.
#[tokio::test]
async fn every_way_back_is_recorded_beside_the_payment_that_holds_the_coin() {
    for back in [
        Back::Frame,
        Back::Answer,
        Back::Unfail,
        Back::Sync,
        Back::Proof,
    ] {
        let root = PrivateKey::random();
        let identity = root.public_key().to_hex();
        let (store, w) = open(&root, "1").await;
        let (other, _w) = open(&root, "2").await;
        let fund = fund(&root, &w, SUFFIXES[0]).await;
        let x = pay(&w, 1000).await;
        sync(&store, &other, &identity).await;
        abort(&w, &x).await;
        let e = pay(&w, 5000).await;
        seen(&store, &e).await;
        assert_eq!(listed(&w).await, only(&[&e]), "{back:?}");
        match back {
            Back::Frame => seen(&store, &x).await,
            Back::Answer => {
                store
                    .update_transaction_status_after_broadcast(&x, &BroadcastOutcome::Success)
                    .await
                    .unwrap();
            }
            Back::Unfail => {
                sql(
                    &store,
                    "UPDATE proven_tx_reqs SET status = 'unfail' WHERE txid = ?",
                    &x,
                )
                .await;
                store.set_services(Arc::new(holding(&x, "known")) as Arc<dyn WalletServices>);
                MonitorStorage::un_fail(&store).await.unwrap();
                // The unfail task opens the transaction's own outputs later.
                sql(
                    &store,
                    "UPDATE outputs SET spendable = 1 WHERE change = 1 AND txid = ?",
                    &x,
                )
                .await;
            }
            Back::Sync => {
                tokio::time::sleep(Duration::from_millis(20)).await;
                seen(&other, &x).await;
                sync(&other, &store, &identity).await;
            }
            Back::Proof => mined(&store, &x).await,
        }
        let stands = if back == Back::Proof {
            "completed"
        } else {
            "unproven"
        };
        assert_eq!(word(&store, &x).await, stands, "{back:?}");
        assert_eq!(word(&store, &e).await, "unproven", "{back:?}");
        assert_eq!(coin(&store, &fund).await, (false, Some(e.clone())));
        let offered = if back == Back::Proof { &x } else { &e };
        assert_eq!(listed(&w).await, only(&[offered]), "{back:?}");
        // Both changes together are never one payment's.
        assert!(sources(&store, &w, 10_000).await.is_err(), "{back:?}");
    }
}

/// Services whose status sources answer `word` for `txid`.
fn holding(txid: &str, word: &str) -> MockWalletServices {
    MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(true))
        .get_status_for_txids_response(MockResponse::Success(status_of(txid, word)))
        .build()
}

fn status_of(txid: &str, word: &str) -> GetStatusForTxidsResult {
    GetStatusForTxidsResult {
        name: "status".into(),
        status: "success".into(),
        error: None,
        results: vec![TxStatusDetail::new(txid, word, Some(3))],
    }
}

/// Two devices paid with one coin, neither knowing of the other: each new
/// row a sync brings is one of two standing payments too, whichever row of
/// the coin is the newer.
#[tokio::test]
async fn a_payment_a_sync_brings_is_recorded_beside_the_one_held_here() {
    for theirs_newer in [false, true] {
        let root = PrivateKey::random();
        let identity = root.public_key().to_hex();
        let (a, wa) = open(&root, "1").await;
        let (b, wb) = open(&root, "2").await;
        let fund = fund(&root, &wa, SUFFIXES[0]).await;
        sync(&a, &b, &identity).await;
        let (x, e);
        if theirs_newer {
            e = pay(&wa, 5000).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            x = pay(&wb, 1000).await;
        } else {
            x = pay(&wb, 1000).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            e = pay(&wa, 5000).await;
        }
        seen(&a, &e).await;
        seen(&b, &x).await;
        sync(&b, &a, &identity).await;
        assert_eq!(word(&a, &x).await, "unproven");
        let holder = coin(&a, &fund).await.1.unwrap();
        assert!(holder == x || holder == e);
        assert_eq!(listed(&wa).await, only(&[&holder]), "{theirs_newer}");
    }
}

// ---- a release ends what it frees

/// P is refused by a broadcaster; U, made on P's change and a coin from
/// outside, is not signed yet. U ends with the chain, in the write that
/// gives its outside coin back, and can no longer be signed.
#[tokio::test]
async fn an_unsigned_child_ends_with_the_chain_that_frees_its_coin() {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    fund(&root, &w, SUFFIXES[0]).await;
    let p = pay(&w, 1000).await;
    seen(&store, &p).await;
    let outside = fund(&root, &w, SUFFIXES[1]).await;
    let u = unsigned(&w, 12_000).await;
    assert!(!coin(&store, &outside).await.0);
    store
        .retire_poisoned_chain(&unspent(), &p, "invalid", true)
        .await
        .unwrap();
    let ended: String =
        sqlx::query_scalar("SELECT status FROM transactions ORDER BY transaction_id DESC LIMIT 1")
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(ended, "failed", "U spends an output that can never exist");
    assert_eq!(coin(&store, &outside).await, (true, None));
    let next = pay(&w, 8000).await;
    assert_eq!(coin(&store, &outside).await, (false, Some(next.clone())));
    let args = SignActionArgs {
        spends: Default::default(),
        reference: to_base64(&u),
        options: None,
    };
    assert!(w.sign_action(args, APP).await.is_err());
    assert_eq!(coin(&store, &outside).await, (false, Some(next)));
}

// ---- any two standing payments that share a coin

/// X2 and Y are given up in turn and X1 holds the coin; then X2 is mined, or
/// only seen. Then X2's block is gone.
#[tokio::test]
async fn of_three_on_one_coin_one_is_offered() {
    let (store, w, funds) = funded(1).await;
    let x2 = pay(&w, 1000).await;
    abort(&w, &x2).await;
    let y = pay(&w, 1100).await;
    abort(&w, &y).await;
    let x1 = pay(&w, 5000).await;
    seen(&store, &x1).await;
    seen(&store, &x2).await;
    assert_eq!(coin(&store, &funds[0]).await, (false, Some(x1.clone())));
    assert_eq!(listed(&w).await, only(&[&x1]), "X1 holds the coin");
    mined(&store, &x2).await;
    assert_eq!(listed(&w).await, only(&[&x2]), "X2 is mined, X1 cannot be");
    MonitorStorage::demote_stale_proof(&store, &x2)
        .await
        .unwrap();
    assert_eq!(listed(&w).await, only(&[&x1]), "both stand unproven again");
    seen(&store, &y).await;
    assert_eq!(listed(&w).await, only(&[&x1]), "a third stands");
    // X1 ends with its coin still locked: of the two left one is offered.
    MonitorStorage::mark_transaction_rejected(&store, &x1, false)
        .await
        .unwrap();
    assert_eq!(word(&store, &x1).await, "failed");
    assert_eq!(listed(&w).await.len(), 1);
}

/// T is proven, a reorganisation takes its proof back, E holds the coin T
/// spends: E's change is offered while both stand, T's once it is mined.
#[tokio::test]
async fn a_reorganisation_hands_the_offer_back_to_the_holder() {
    let (store, w, funds) = funded(1).await;
    let t = pay(&w, 1000).await;
    abort(&w, &t).await;
    let e = pay(&w, 5000).await;
    seen(&store, &e).await;
    mined(&store, &t).await;
    assert_eq!(listed(&w).await, only(&[&t]));
    MonitorStorage::demote_stale_proof(&store, &t)
        .await
        .unwrap();
    assert_eq!(word(&store, &t).await, "unproven");
    assert_eq!(coin(&store, &funds[0]).await, (false, Some(e.clone())));
    assert_eq!(listed(&w).await, only(&[&e]));
    mined(&store, &t).await;
    assert_eq!(listed(&w).await, only(&[&t]));
}

// ---- a payment built on an ended one

/// P's row and request as they read before any broadcaster answered, so that
/// `abortAction` is honoured.
async fn not_yet_answered(store: &StorageSqlx, txid: &str) {
    for statement in [
        "UPDATE transactions SET status = 'sending' WHERE txid = ?",
        "UPDATE proven_tx_reqs SET status = 'sending', history = '{}' WHERE txid = ?",
        "DELETE FROM broadcast_seen WHERE txid = ?",
    ] {
        sql(store, statement, txid).await;
    }
}

/// P spends the first coin, C spends P's change and the second coin.
async fn family() -> (StorageSqlx, W, Vec<String>, String, String) {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let first = fund(&root, &w, SUFFIXES[0]).await;
    let p = pay(&w, 1000).await;
    seen(&store, &p).await;
    let second = fund(&root, &w, SUFFIXES[1]).await;
    let c = pay(&w, 12_000).await;
    let of_p: (bool, Option<String>) = sqlx::query_as(
        "SELECT o.spendable, t.txid FROM outputs o JOIN transactions t ON t.transaction_id = o.spent_by \
         WHERE o.change = 1 AND o.txid = ? LIMIT 1",
    )
    .bind(&p)
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(of_p, (false, Some(c.clone())));
    assert_eq!(coin(&store, &second).await, (false, Some(c.clone())));
    (store, w, vec![first, second], p, c)
}

/// How P ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ended {
    Aborted,
    Retired,
    Rejected,
}

/// P ends, a broadcaster takes its child C, E holds P's coin: C's change is
/// not offered while P is ended, C's own coin stays C's, and P is not raised.
#[tokio::test]
async fn the_change_of_a_payment_built_on_an_ended_one_is_not_offered() {
    for how in [Ended::Aborted, Ended::Retired, Ended::Rejected] {
        let (store, w, funds, p, c) = family().await;
        abort(&w, &c).await;
        match how {
            Ended::Aborted => {
                not_yet_answered(&store, &p).await;
                abort(&w, &p).await;
            }
            Ended::Retired => {
                store
                    .retire_poisoned_chain(&unspent(), &p, "invalid", true)
                    .await
                    .unwrap();
            }
            Ended::Rejected => {
                MonitorStorage::mark_transaction_rejected(&store, &p, false)
                    .await
                    .unwrap();
                sql(&store, FREE_THE_COINS_OF, &p).await;
            }
        }
        assert_eq!(coin(&store, &funds[0]).await, (true, None), "{how:?}");
        seen(&store, &c).await;
        assert_eq!(word(&store, &c).await, "unproven", "{how:?}");
        assert_eq!(word(&store, &p).await, "failed", "{how:?}");
        assert_eq!(
            coin(&store, &funds[1]).await,
            (false, Some(c.clone())),
            "{how:?}"
        );
        assert_eq!(listed(&w).await, only(&[&funds[0]]), "{how:?}");
        assert!(!offered(&store, &w, &c).await, "{how:?}");
        // E takes P's coin: only its change is offered.
        let e = pay(&w, 1100).await;
        seen(&store, &e).await;
        assert_eq!(listed(&w).await, only(&[&e]), "{how:?}");
        // P stands again: E holds its coin, so P and C are withheld still.
        seen(&store, &p).await;
        assert_eq!(listed(&w).await, only(&[&e]), "{how:?}");
        // E is dead: the coin is P's and C's change is offered.
        sql(
            &store,
            "DELETE FROM broadcast_seen WHERE status <> 'rejected' AND txid = ?",
            &e,
        )
        .await;
        not_yet_answered(&store, &e).await;
        abort(&w, &e).await;
        assert_eq!(word(&store, &p).await, "unproven", "{how:?}");
        assert_eq!(listed(&w).await, only(&[&c]), "{how:?}");
    }
}

/// P ended on a proven spend of its coin by a stranger, C taken after: P is
/// not raised and C's change is not offered.
#[tokio::test]
async fn a_child_of_a_parent_a_stranger_beat_is_not_offered() {
    let (store, w, funds, p, c) = family().await;
    abort(&w, &c).await;
    not_yet_answered(&store, &p).await;
    store
        .retire_undeliverable_txid(&unspent(), &p, "doubleSpend")
        .await
        .unwrap();
    let mark = "UPDATE locked_input_checks SET last_verdict = 'spent-proven' \
                WHERE output_id = (SELECT output_id FROM outputs WHERE txid = ?)";
    sql(&store, mark, &funds[0]).await;
    seen(&store, &c).await;
    assert_eq!(word(&store, &c).await, "unproven");
    assert_eq!(word(&store, &p).await, "failed");
    assert_eq!(listed(&w).await, BTreeSet::new());
    assert!(!coin(&store, &funds[0]).await.0);
    assert_eq!(coin(&store, &funds[1]).await, (false, Some(c)));
}

const FREE_THE_COINS_OF: &str = "UPDATE outputs SET spendable = 1, spent_by = NULL \
     WHERE spent_by = (SELECT transaction_id FROM transactions WHERE txid = ?)";

/// P ends under a child that stands (a broadcaster's word ends P alone):
/// the child's change is withheld from that write on.
#[tokio::test]
async fn the_change_of_a_standing_child_is_withheld_when_its_parent_ends() {
    let (store, w, funds, p, c) = family().await;
    seen(&store, &c).await;
    assert_eq!(listed(&w).await, only(&[&c]));
    MonitorStorage::mark_transaction_rejected(&store, &p, false)
        .await
        .unwrap();
    assert_eq!(word(&store, &c).await, "unproven");
    assert_eq!(listed(&w).await, BTreeSet::new());
    assert_eq!(coin(&store, &funds[1]).await, (false, Some(c)));
}

/// C was handed to a broadcaster and not answered; or C is not sent and its
/// own child was taken. P is aborted: C's coin from outside stays held.
#[tokio::test]
async fn the_abort_of_a_parent_leaves_the_childs_coin_held() {
    for grandchild in [false, true] {
        let (store, w, funds, p, c) = family().await;
        if grandchild {
            // C is built and not sent; its change funds G, which is taken.
            sql(
                &store,
                "UPDATE transactions SET status = 'unproven' WHERE txid = ?",
                &c,
            )
            .await;
            let g = pay(&w, 1000).await;
            sql(
                &store,
                "UPDATE transactions SET status = 'nosend' WHERE txid = ?",
                &c,
            )
            .await;
            seen(&store, &g).await;
        } else {
            not_yet_answered(&store, &c).await;
            sql(
                &store,
                "INSERT INTO broadcast_seen (txid, provider, status) VALUES (?, 'arc', 'handed')",
                &c,
            )
            .await;
        }
        not_yet_answered(&store, &p).await;
        abort(&w, &p).await;
        assert_eq!(word(&store, &p).await, "failed");
        let (spendable, by) = coin(&store, &funds[1]).await;
        assert!(!spendable, "grandchild {grandchild}");
        assert_eq!(by, Some(c), "grandchild {grandchild}");
        assert!(!offered(&store, &w, &funds[1]).await);
    }
}

// ---- a child mined shows its parents

/// P is given up, its coin is free, and C, built on P, is mined: P was in
/// the chain ahead of it. No input of P is offered, C's change is, P's end
/// is no longer the user's to say, and P's own proof is asked for until it
/// is stored.
#[tokio::test]
async fn a_mined_child_shows_its_ended_parent() {
    let (store, w, funds, p, c) = family().await;
    abort(&w, &c).await;
    not_yet_answered(&store, &p).await;
    abort(&w, &p).await;
    assert_eq!(coin(&store, &funds[0]).await, (true, None));
    mined(&store, &c).await;
    assert_eq!(word(&store, &c).await, "completed");
    assert!(!coin(&store, &funds[0]).await.0, "P spent it on the chain");
    assert_eq!(listed(&w).await, only(&[&c]));
    assert!(offered(&store, &w, &c).await);
    assert!(!offered(&store, &w, &funds[0]).await);
    assert!(try_abort(&w, &p).await.is_err());

    // No pass of the monitor opens it, though a provider reads it unspent.
    for _ in 0..3 {
        sql(
            &store,
            "UPDATE locked_input_checks SET next_check_at = ?",
            "2000-01-01T00:00:00+00:00",
        )
        .await;
        MonitorStorage::un_fail(&store).await.unwrap();
        MonitorStorage::review_status(&store).await.unwrap();
    }
    assert!(!coin(&store, &funds[0]).await.0);
    assert_eq!(listed(&w).await, only(&[&c]));

    // The ask: a proof ask, kept over a fault, never a post.
    assert_eq!(request(&store, &p).await.as_deref(), Some("unmined"));
    let down = MockResponse::Error(MockErrorKind::ServiceError, "down".into());
    let services = Arc::new(
        MockWalletServices::builder()
            .is_utxo_response(MockResponse::Success(true))
            .get_status_for_txids_response(MockResponse::Sequence(vec![
                down,
                MockResponse::Success(status_of(&p, "unknown")),
                MockResponse::Success(with_proof(&p)),
            ]))
            .build(),
    );
    store.set_services(services.clone() as Arc<dyn WalletServices>);
    for ask in 0..2 {
        MonitorStorage::synchronize_transaction_statuses(&store)
            .await
            .unwrap();
        MonitorStorage::review_status(&store).await.unwrap();
        assert_eq!(
            request(&store, &p).await.as_deref(),
            Some("unmined"),
            "ask {ask}"
        );
        assert_eq!(services.call_count("get_status_for_txids"), ask + 1);
    }
    // A broadcaster's refusal of P says nothing against the chain.
    MonitorStorage::mark_transaction_rejected(&store, &p, false)
        .await
        .unwrap();
    assert_eq!(request(&store, &p).await.as_deref(), Some("unmined"));
    MonitorStorage::send_waiting_transactions(&store, Duration::ZERO)
        .await
        .unwrap();
    MonitorStorage::synchronize_transaction_statuses(&store)
        .await
        .unwrap();
    assert_eq!(word(&store, &p).await, "completed");
    assert_eq!(coin(&store, &funds[0]).await, (false, Some(p)));
    assert_eq!(services.call_count("post_beef"), 0);
    assert_eq!(listed(&w).await, only(&[&c]));
}

fn with_proof(txid: &str) -> GetStatusForTxidsResult {
    let mut answer = status_of(txid, "mined");
    let detail = &mut answer.results[0];
    detail.merkle_path = Some(hex::encode(path_of(txid)));
    detail.block_height = Some(HEIGHT);
    detail.block_hash = Some("cc".repeat(32));
    answer
}

/// P is only built (or its post is out) when C is mined: P cannot be given
/// up, by the wallet or by a host's word, and is asked for.
#[tokio::test]
async fn a_mined_child_refuses_the_abort_of_its_parent() {
    for word_of_p in ["nosend", "sending"] {
        let (store, w, funds, p, c) = family().await;
        not_yet_answered(&store, &p).await;
        sqlx::query("UPDATE transactions SET status = ? WHERE txid = ?")
            .bind(word_of_p)
            .bind(&p)
            .execute(store.writer())
            .await
            .unwrap();
        sqlx::query("UPDATE proven_tx_reqs SET status = ? WHERE txid = ?")
            .bind(word_of_p)
            .bind(&p)
            .execute(store.writer())
            .await
            .unwrap();
        mined(&store, &c).await;
        assert_eq!(request(&store, &p).await.as_deref(), Some("unmined"));
        assert!(try_abort(&w, &p).await.is_err(), "{word_of_p}");
        assert!(store
            .retire_undeliverable_txid(&unspent(), &p, "invalid")
            .await
            .is_err());
        MonitorStorage::abort_abandoned(&store, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(word(&store, &p).await, word_of_p);
        assert_eq!(coin(&store, &funds[0]).await, (false, Some(p)));
        assert_eq!(listed(&w).await, only(&[&c]));
    }
}

/// E took P's coin before C was mined: P spent it on the chain, so E's
/// change is worth nothing and C's is offered.
#[tokio::test]
async fn a_mined_child_outranks_the_payment_that_took_its_parents_coin() {
    let (store, w, funds, p, c) = family().await;
    abort(&w, &c).await;
    not_yet_answered(&store, &p).await;
    abort(&w, &p).await;
    let e = pay(&w, 1100).await;
    seen(&store, &e).await;
    let taken = coin(&store, &funds[0]).await;
    assert_eq!(taken, (false, Some(e.clone())));
    mined(&store, &c).await;
    assert_eq!(listed(&w).await, only(&[&c]));
    // E given up: the coin does not come back.
    not_yet_answered(&store, &e).await;
    abort(&w, &e).await;
    assert!(!coin(&store, &funds[0]).await.0);
    assert_eq!(listed(&w).await, only(&[&c]));
    let _ = p;
}

/// G, C's child, is mined: C and P are both shown, both ended.
#[tokio::test]
async fn a_mined_grandchild_shows_the_whole_line() {
    let (store, w, funds, p, c) = family().await;
    seen(&store, &c).await;
    let g = pay(&w, 1000).await;
    abort(&w, &g).await;
    not_yet_answered(&store, &c).await;
    abort(&w, &c).await;
    not_yet_answered(&store, &p).await;
    abort(&w, &p).await;
    assert_eq!(listed(&w).await, only(&[&funds[0], &funds[1]]));
    mined(&store, &g).await;
    assert_eq!(listed(&w).await, only(&[&g]));
    for fund in &funds {
        assert!(!coin(&store, fund).await.0);
        assert!(!offered(&store, &w, fund).await);
    }
    for txid in [&p, &c] {
        assert_eq!(request(&store, txid).await.as_deref(), Some("unmined"));
    }
}

/// A stranger's proven spend is on record at P's coin (`spent-proven`), then
/// its proof is gone, neither proven nor shown dead, and C is mined: the
/// coin is not offered. This crate never takes the mark back, so the walk in
/// which the stranger is shown dead and the coin freed has no state here; a
/// mark taken away by hand opens nothing either.
#[tokio::test]
async fn a_strangers_spend_of_a_shown_parents_coin_opens_nothing() {
    for mark_gone in [false, true] {
        let (store, w, funds, p, c) = family().await;
        abort(&w, &c).await;
        not_yet_answered(&store, &p).await;
        store
            .retire_undeliverable_txid(&unspent(), &p, "doubleSpend")
            .await
            .unwrap();
        assert_eq!(word(&store, &p).await, "failed");
        let mark = "UPDATE locked_input_checks SET last_verdict = 'spent-proven' \
                    WHERE output_id = (SELECT output_id FROM outputs WHERE txid = ?)";
        sql(&store, mark, &funds[0]).await;
        mined(&store, &c).await;
        if mark_gone {
            let gone = "DELETE FROM locked_input_checks \
                        WHERE output_id = (SELECT output_id FROM outputs WHERE txid = ?)";
            sql(&store, gone, &funds[0]).await;
        }
        for _ in 0..2 {
            sql(
                &store,
                "UPDATE locked_input_checks SET next_check_at = ?",
                "2000-01-01T00:00:00+00:00",
            )
            .await;
            MonitorStorage::un_fail(&store).await.unwrap();
        }
        assert!(!coin(&store, &funds[0]).await.0, "mark gone {mark_gone}");
        assert!(!offered(&store, &w, &funds[0]).await);
        assert_eq!(listed(&w).await, only(&[&c]));
    }
}
