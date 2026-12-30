//! A wallet over one in-memory store, its payments and what the network says
//! of them: what the tests of the coins of standing payments share.
#![allow(dead_code)]

#[path = "with_and_without.rs"]
pub mod with_and_without;

use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::script::ProtocolEra;
use bsv_rs::transaction::{ChainTracker, ChainTrackerError, MerklePath, Transaction};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::storage::{RequestSyncChunkArgs, SyncOffset};
use bsv_wallet_toolbox_rs::{
    MonitorStorage, ProofIngestOutcome, StorageSqlx, Wallet, WalletStorageProvider,
    WalletStorageSync, WalletStorageWriter,
};

use super::common::*;

pub const APP: Option<&str> = Some("test.local");
pub const PREFIX: &str = "dW5mYWlsLXByZWZpeA==";
pub const SUFFIXES: [&str; 2] = ["dW5mYWlsLXN1ZmZpeA==", "c2Vjb25kLXN1ZmZpeA=="];
pub const HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 150;

pub type W = Wallet<StorageSqlx, MockWalletServices>;

/// Headers that hold every root.
pub struct Headers;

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
pub fn unspent() -> MockWalletServices {
    MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(true))
        .build()
}

pub async fn open(root: &PrivateKey, key: &str) -> (StorageSqlx, W) {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("standing", &key.repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    with_and_without::on(store.writer()).await;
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
pub async fn fund(root: &PrivateKey, w: &W, suffix: &str) -> String {
    let sender = PrivateKey::random().public_key();
    // Payments of one wallet stand beside each other: each has its own coins.
    let (tx, txid) = paying_derived_apart(root, &sender, PREFIX, suffix);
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
pub async fn funded(coins: usize) -> (StorageSqlx, W, Vec<String>) {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let mut funds = Vec::new();
    for suffix in SUFFIXES.iter().take(coins) {
        funds.push(fund(&root, &w, suffix).await);
    }
    (store, w, funds)
}

pub fn payment_of(satoshis: u64, no_send: bool, sign: bool) -> CreateActionArgs {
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
pub async fn pay(w: &W, satoshis: u64) -> String {
    let paid = w.create_action(payment_of(satoshis, true, true), APP).await;
    paid.unwrap().txid.unwrap().to_string()
}

/// A payment made and not signed; its reference.
pub async fn unsigned(w: &W, satoshis: u64) -> Vec<u8> {
    let made = w
        .create_action(payment_of(satoshis, false, false), APP)
        .await;
    made.unwrap().signable_transaction.unwrap().reference
}

pub async fn try_abort(w: &W, reference: &str) -> Result<(), String> {
    let reference = reference.to_string();
    let answer = w.abort_action(AbortActionArgs { reference }, APP).await;
    with_and_without::heard(&answer);
    answer.map(|_| ()).map_err(|e| e.to_string())
}

pub async fn abort(w: &W, reference: &str) {
    try_abort(w, reference).await.unwrap();
}

/// A status frame: the network has seen it.
pub async fn seen(store: &StorageSqlx, txid: &str) {
    MonitorStorage::mark_transaction_seen_on_network(store, txid)
        .await
        .unwrap();
}

/// A proof this store checks.
pub async fn mined(store: &StorageSqlx, txid: &str) {
    mined_at(store, txid, HEIGHT).await;
}

/// The same in the block at `height`: one block has one root, so coins that
/// one bundle carries are each proven in a block of their own.
pub async fn mined_at(store: &StorageSqlx, txid: &str, height: u32) {
    let path = path_at(txid, height);
    let stored = store
        .ingest_merkle_proof(txid, &path, height, &"cc".repeat(32), None)
        .await
        .unwrap();
    assert!(
        matches!(stored, ProofIngestOutcome::Ingested(_)),
        "{stored:?}"
    );
}

/// The wallet's `coins`, each mined in a block of its own.
pub async fn each_mined(store: &StorageSqlx, coins: &[String]) {
    for (height, coin) in (HEIGHT + 1..).zip(coins) {
        mined_at(store, coin, height).await;
    }
}

pub fn path_of(txid: &str) -> Vec<u8> {
    path_at(txid, HEIGHT)
}

fn path_at(txid: &str, height: u32) -> Vec<u8> {
    let txid = bsv_rs::Txid::from_hex(txid).unwrap();
    MerklePath::from_coinbase_txid(txid, height)
        .to_binary()
        .unwrap()
}

pub async fn sql(store: &StorageSqlx, statement: &'static str, bind: &str) {
    sqlx::query(statement)
        .bind(bind)
        .execute(store.writer())
        .await
        .unwrap();
}

/// The store opened by this version as an earlier one left it, with nothing
/// said of what its transactions spend.
pub async fn index_again(store: &StorageSqlx) {
    for statement in [
        "DELETE FROM tx_inputs",
        "DELETE FROM monitor_state WHERE key LIKE 'tx_inputs%'",
    ] {
        sqlx::query(statement)
            .execute(store.writer())
            .await
            .unwrap();
    }
    store.make_available().await.unwrap();
}

pub async fn word(store: &StorageSqlx, txid: &str) -> String {
    sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap()
}

pub async fn request(store: &StorageSqlx, txid: &str) -> Option<String> {
    sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_optional(store.pool())
        .await
        .unwrap()
}

/// Output 0 of `source`: spendable, and its spender's txid.
pub async fn coin(store: &StorageSqlx, source: &str) -> (bool, Option<String>) {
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
pub async fn listed(w: &W) -> BTreeSet<String> {
    let mut args: ListOutputsArgs = serde_json::from_str(r#"{"basket":"default"}"#).unwrap();
    args.limit = Some(1000);
    let listed = w.list_outputs(args, APP).await.unwrap();
    assert_eq!(listed.total_outputs as usize, listed.outputs.len());
    let txids = listed.outputs.iter().map(|o| o.outpoint.txid.to_string());
    txids.collect()
}

pub fn only(txids: &[&String]) -> BTreeSet<String> {
    txids.iter().map(|t| (*t).clone()).collect()
}

/// The source transactions a payment of `satoshis` would take from.
pub async fn sources(
    store: &StorageSqlx,
    w: &W,
    satoshis: u64,
) -> Result<BTreeSet<String>, String> {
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
pub async fn offered(store: &StorageSqlx, w: &W, source: &str) -> bool {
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
pub async fn sync(from: &StorageSqlx, to: &StorageSqlx, identity: &str) {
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

/// The inputs the stored bytes name that the index does not, and how many
/// stored copies were read.
pub async fn not_indexed(store: &StorageSqlx) -> (Vec<String>, usize) {
    let held: Vec<(String, Vec<u8>)> = sqlx::query_as(
        "SELECT lower(txid), raw_tx FROM transactions WHERE length(raw_tx) > 0 \
         UNION SELECT lower(txid), raw_tx FROM proven_txs WHERE length(raw_tx) > 0 \
         UNION SELECT lower(txid), raw_tx FROM proven_tx_reqs WHERE length(raw_tx) > 0",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    let indexed: BTreeSet<(String, i64, String, i64)> = sqlx::query_as(
        "SELECT source_txid, source_vout, txid, vin FROM tx_inputs WHERE vin IS NOT NULL",
    )
    .fetch_all(store.pool())
    .await
    .unwrap()
    .into_iter()
    .collect();
    let noted: Vec<String> =
        sqlx::query_scalar("SELECT txid FROM tx_inputs WHERE source_txid = '' AND source_vout < 2")
            .fetch_all(store.pool())
            .await
            .unwrap();
    let left: Vec<String> =
        sqlx::query_scalar("SELECT 'written and not indexed: ' || txid FROM tx_inputs WHERE source_vout = 2 AND source_txid = ''")
            .fetch_all(store.pool())
            .await
            .unwrap();
    let (mut missing, mut asked) = (left, 0);
    for (txid, raw) in held {
        asked += 1;
        // Bytes a provider answered that are not the transaction's are noted.
        let own = Transaction::from_binary(&raw).ok();
        let Some(tx) = own.filter(|tx| tx.id() == txid) else {
            if !noted.contains(&txid) {
                missing.push(format!("no note of {txid}"));
            }
            continue;
        };
        for (vin, input) in tx.inputs().iter().enumerate() {
            let source = input.get_source_txid().unwrap().to_string();
            let vout = i64::from(input.source_output_index);
            let row = (source, vout, txid.clone(), vin as i64);
            if !indexed.contains(&row) {
                missing.push(format!("{row:?}"));
            }
        }
    }
    (missing, asked)
}

/// `minutes` pass: every stamp of the store is that much older.
pub async fn pass(store: &StorageSqlx, minutes: i64) {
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

/// P's row and request as they read before any broadcaster answered, so that
/// `abortAction` is honoured.
pub async fn not_yet_answered(store: &StorageSqlx, txid: &str) {
    for statement in [
        "UPDATE transactions SET status = 'sending' WHERE txid = ?",
        "UPDATE proven_tx_reqs SET status = 'sending', history = '{}' WHERE txid = ?",
        "DELETE FROM broadcast_seen WHERE txid = ?",
    ] {
        sql(store, statement, txid).await;
    }
}
