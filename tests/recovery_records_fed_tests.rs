//! The records this version writes beside its rows (migration 010): what each
//! transaction spends (`tx_inputs`), and that its bytes were given to a
//! broadcaster (`action_records.posted`). Each door is driven through a wallet
//! over a broadcaster that keeps every BEEF it is given, and after it the
//! transactions recorded as posted are the wallet's own among those the BEEFs
//! carried whole and the store holds no checked proof of: no fewer, no more,
//! and each recorded before its post. No record says that a thing did not
//! happen, and a call that only reads writes none.

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/sendwith_seed.rs"]
mod seed;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{
    Beef, ChainTracker, MerklePath, Transaction, TransactionInput, TransactionOutput,
};
use bsv_rs::wallet::{
    AbortActionArgs, CreateActionArgs, CreateActionInput, CreateActionOptions, CreateActionOutput,
    ListActionsArgs, ListOutputsArgs, Outpoint, OutputInclude, SignActionArgs, SignActionOptions,
    WalletInterface,
};
use bsv_wallet_toolbox_rs::monitor::reask_lost_proof;
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::{
    BlockHeader, BroadcastStatus, FiatCurrency, GetBeefResult, GetMerklePathResult, GetRawTxResult,
    GetUtxoStatusOutputFormat, GetUtxoStatusResult, NLockTimeInput, PostBeefResult, UtxoVerdict,
    WalletServices,
};
use bsv_wallet_toolbox_rs::storage::sqlx::entity_names;
use bsv_wallet_toolbox_rs::storage::{
    MonitorStorage, RequestSyncChunkArgs, StorageProcessActionArgs, SyncOffset,
    WalletStorageReader, WalletStorageSync,
};
use bsv_wallet_toolbox_rs::{
    GetStatusForTxidsResult, Result, StorageSqlx, TxStatusDetail, Wallet, WalletStorageWriter,
};
use sqlx::{ConnectOptions, Connection};

const ORIGIN: &str = "test.local";

/// A broadcaster that takes every post, and keeps the txids of what each BEEF
/// carried whole and which of them the store had recorded by then.
struct Posts {
    inner: MockWalletServices,
    store: StorageSqlx,
    kept: Arc<Mutex<Vec<BTreeSet<String>>>>,
}

#[async_trait]
impl WalletServices for Posts {
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        let whole: BTreeSet<String> = Beef::from_binary(beef)
            .unwrap()
            .txs()
            .iter()
            .filter(|tx| !tx.is_txid_only())
            .map(|tx| tx.txid().to_string())
            .collect();
        self.kept.lock().unwrap().push(whole.clone());
        let recorded = recorded(&self.store).await;
        let late: Vec<_> = owned(&self.store, whole)
            .await
            .difference(&recorded)
            .cloned()
            .collect();
        assert!(late.is_empty(), "posted and not recorded: {late:?}");
        self.inner.post_beef(beef, txids).await
    }
    async fn get_broadcaster_statuses(&self, txid: &str) -> Vec<(String, BroadcastStatus)> {
        self.inner.get_broadcaster_statuses(txid).await
    }
    async fn get_chain_tracker(&self) -> Result<&dyn ChainTracker> {
        self.inner.get_chain_tracker().await
    }
    async fn get_height(&self) -> Result<u32> {
        self.inner.get_height().await
    }
    async fn get_header_for_height(&self, height: u32) -> Result<Vec<u8>> {
        self.inner.get_header_for_height(height).await
    }
    async fn hash_to_header(&self, hash: &str) -> Result<BlockHeader> {
        self.inner.hash_to_header(hash).await
    }
    async fn get_raw_tx(&self, txid: &str, use_next: bool) -> Result<GetRawTxResult> {
        self.inner.get_raw_tx(txid, use_next).await
    }
    async fn get_merkle_path(&self, txid: &str, use_next: bool) -> Result<GetMerklePathResult> {
        self.inner.get_merkle_path(txid, use_next).await
    }
    async fn get_utxo_status(
        &self,
        output: &str,
        format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
        use_next: bool,
    ) -> Result<GetUtxoStatusResult> {
        self.inner
            .get_utxo_status(output, format, outpoint, use_next)
            .await
    }
    /// Every source answers that it knows none of them.
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        _use_next: bool,
    ) -> Result<GetStatusForTxidsResult> {
        let absent = |txid: &String| TxStatusDetail {
            txid: txid.clone(),
            status: "unknown".to_string(),
            ..Default::default()
        };
        Ok(GetStatusForTxidsResult {
            name: "mock".to_string(),
            status: "success".to_string(),
            error: None,
            results: txids.iter().map(absent).collect(),
        })
    }
    async fn get_bsv_exchange_rate(&self) -> Result<f64> {
        self.inner.get_bsv_exchange_rate().await
    }
    async fn get_fiat_exchange_rate(
        &self,
        currency: FiatCurrency,
        base: Option<FiatCurrency>,
    ) -> Result<f64> {
        self.inner.get_fiat_exchange_rate(currency, base).await
    }
    fn hash_output_script(&self, script: &[u8]) -> String {
        self.inner.hash_output_script(script)
    }
    async fn is_utxo(&self, txid: &str, vout: u32, lock: &[u8]) -> UtxoVerdict {
        self.inner.is_utxo(txid, vout, lock).await
    }
    async fn n_lock_time_is_final(&self, n_lock_time: u32) -> Result<bool> {
        self.inner.n_lock_time_is_final(n_lock_time).await
    }
    async fn n_lock_time_is_final_for_tx(&self, input: NLockTimeInput) -> Result<bool> {
        self.inner.n_lock_time_is_final_for_tx(input).await
    }
    async fn get_beef(&self, txid: &str, known_txids: &[String]) -> Result<GetBeefResult> {
        self.inner.get_beef(txid, known_txids).await
    }
}

/// The txids the store records as posted.
async fn recorded(store: &StorageSqlx) -> BTreeSet<String> {
    let rows: Vec<String> = sqlx::query_scalar("SELECT txid FROM action_records WHERE posted = 1")
        .fetch_all(store.pool())
        .await
        .unwrap();
    rows.into_iter().collect()
}

/// Those of `txids` the wallet has a row of and no checked proof.
async fn owned(store: &StorageSqlx, txids: BTreeSet<String>) -> BTreeSet<String> {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT lower(txid) FROM transactions WHERE txid IS NOT NULL \
         AND lower(txid) NOT IN (SELECT p.txid FROM proven_txs p JOIN proof_root_checks c \
             ON c.txid = p.txid AND c.height = p.height AND c.merkle_root = p.merkle_root)",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    rows.into_iter().filter(|t| txids.contains(t)).collect()
}

struct Scene {
    root: PrivateKey,
    store: StorageSqlx,
    wallet: Wallet<StorageSqlx, Posts>,
    posts: Arc<Mutex<Vec<BTreeSet<String>>>>,
}

async fn wallet_on(
    store: &StorageSqlx,
    root: &PrivateKey,
) -> (
    Wallet<StorageSqlx, Posts>,
    Arc<Mutex<Vec<BTreeSet<String>>>>,
) {
    let posts = Arc::new(Mutex::new(Vec::new()));
    let services = Posts {
        inner: MockWalletServices::builder()
            .post_beef_success()
            .broadcaster_statuses(vec![("arc".to_string(), BroadcastStatus::Unknown)])
            .build(),
        store: store.clone(),
        kept: posts.clone(),
    };
    let wallet = Wallet::new(Some(root.clone()), store.clone(), services)
        .await
        .unwrap();
    (wallet, posts)
}

/// A wallet with three proven coins of its own.
async fn scene_on(store: StorageSqlx) -> Scene {
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    store.migrate("fed", &identity).await.unwrap();
    store.make_available().await.unwrap();
    let (wallet, posts) = wallet_on(&store, &root).await;
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    seed::seed_coins(&store, &root, user.user_id, 3, 9500).await;
    // One change output an action, so each takes one coin.
    sqlx::query(
        "UPDATE output_baskets SET number_of_desired_utxos = 1, minimum_desired_utxo_value = 1000",
    )
    .execute(store.writer())
    .await
    .unwrap();
    Scene {
        root,
        store,
        wallet,
        posts,
    }
}

async fn scene() -> Scene {
    scene_on(StorageSqlx::in_memory().await.unwrap()).await
}

/// How an action is asked for.
#[derive(Clone, Default)]
struct Ask {
    deferred: bool,
    delayed: bool,
    no_send: bool,
    txid_only: bool,
    known: Vec<String>,
    with: Vec<String>,
}

fn txids(of: &[String]) -> Option<Vec<bsv_rs::Txid>> {
    let read = |t: &String| bsv_rs::Txid::from_hex(t).unwrap();
    (!of.is_empty()).then(|| of.iter().map(read).collect())
}

fn pay(ask: &Ask) -> CreateActionArgs {
    CreateActionArgs {
        description: "a payment from the wallet".to_string(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![CreateActionOutput {
            locking_script: common::other_lock().to_binary(),
            satoshis: 1000,
            output_description: "a payment".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: Some(vec!["fed".to_string()]),
        options: Some(CreateActionOptions {
            sign_and_process: Some(!ask.deferred),
            accept_delayed_broadcast: Some(ask.delayed),
            no_send: Some(ask.no_send),
            return_txid_only: Some(ask.txid_only),
            randomize_outputs: Some(false),
            known_txids: txids(&ask.known),
            send_with: txids(&ask.with),
            ..Default::default()
        }),
    }
}

impl Scene {
    async fn create(&self, ask: &Ask) -> String {
        let made = self
            .wallet
            .create_action(pay(ask), Some(ORIGIN))
            .await
            .expect("the action");
        made.txid.expect("the txid").to_string()
    }

    /// An action whose one input is the change of `parent`.
    async fn create_over(&self, parent: &str, ask: &Ask) -> String {
        let coin = [self.change_of(parent).await];
        let made = self
            .wallet
            .create_action_offering(pay(ask), Some(ORIGIN), &coin, &coin)
            .await
            .expect("the action");
        made.txid.expect("the txid").to_string()
    }

    /// What every door leaves: `posts` posts so far, the wallet's own of what
    /// they carried whole recorded as posted and nothing else, no record of a
    /// thing that did not happen or of bytes given to a caller, and every
    /// input of every transaction whose bytes the store holds in its place.
    async fn settled(&self, posts: usize) -> BTreeSet<String> {
        let kept = self.posts.lock().unwrap().clone();
        assert_eq!(kept.len(), posts, "the posts");
        let carried: BTreeSet<String> = kept.into_iter().flatten().collect();
        let recorded = recorded(&self.store).await;
        assert_eq!(recorded, owned(&self.store, carried).await);
        let (no, returned): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(CASE WHEN posted IS NOT 1 THEN 1 END), COUNT(bytes_returned) \
             FROM action_records",
        )
        .fetch_one(self.store.pool())
        .await
        .unwrap();
        assert_eq!((no, returned), (0, 0));
        inputs_recorded(&self.store).await;
        recorded
    }

    /// An action posted by an earlier version, which records nothing: its
    /// change may be spent, and the store does not say its bytes left.
    async fn posted_before(&self, over: Option<&str>) -> String {
        let txid = match over {
            Some(parent) => self.create_over(parent, &queued()).await,
            None => self.create(&queued()).await,
        };
        for sql in [
            "UPDATE transactions SET status = 'unproven' WHERE txid = ?",
            "UPDATE proven_tx_reqs SET status = 'unmined' WHERE txid = ?",
        ] {
            sqlx::query(sql)
                .bind(&txid)
                .execute(self.store.writer())
                .await
                .unwrap();
        }
        txid
    }

    async fn send_waiting(&self) {
        sqlx::query("UPDATE proven_tx_reqs SET created_at = ?1, updated_at = ?1")
            .bind(chrono::Utc::now() - chrono::Duration::hours(1))
            .execute(self.store.writer())
            .await
            .unwrap();
        self.store
            .send_waiting_transactions(Duration::from_secs(1))
            .await
            .unwrap();
    }

    /// The change output of `txid` the wallet may spend next.
    async fn change_of(&self, txid: &str) -> i64 {
        sqlx::query_scalar("SELECT output_id FROM outputs WHERE txid = ? AND change = 1 LIMIT 1")
            .bind(txid)
            .fetch_one(self.store.pool())
            .await
            .unwrap()
    }
}

/// Each input of each action's stored bytes is recorded, in its place.
async fn inputs_recorded(store: &StorageSqlx) {
    let made: Vec<(String, Vec<u8>)> = sqlx::query_as(
        "SELECT lower(txid), raw_tx FROM transactions \
         WHERE description <> 'seeded parent' AND txid IS NOT NULL AND raw_tx IS NOT NULL",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    for (txid, raw) in made {
        let tx = Transaction::from_binary(&raw).unwrap();
        for (vin, input) in tx.inputs().iter().enumerate() {
            let spenders: Vec<(String, i64)> = sqlx::query_as(
                "SELECT txid, vin FROM tx_inputs WHERE source_txid = ? AND source_vout = ?",
            )
            .bind(input.get_source_txid().unwrap().to_string())
            .bind(input.source_output_index)
            .fetch_all(store.pool())
            .await
            .unwrap();
            assert_eq!(spenders, [(txid.clone(), vin as i64)]);
        }
    }
}

/// Everything of `user` in `from`, for the store of the identity key `to`.
fn chunk_args(from: &StorageSqlx, to: &str, user: &PrivateKey) -> RequestSyncChunkArgs {
    RequestSyncChunkArgs {
        from_storage_identity_key: from.get_settings().storage_identity_key,
        to_storage_identity_key: to.to_string(),
        identity_key: user.public_key().to_hex(),
        since: None,
        max_rough_size: 10_000_000,
        max_items: 1000,
        offsets: [
            entity_names::PROVEN_TX,
            entity_names::TRANSACTION,
            entity_names::PROVEN_TX_REQ,
        ]
        .into_iter()
        .map(|name| SyncOffset {
            name: name.to_string(),
            offset: 0,
        })
        .collect(),
    }
}

/// The stored post of `txid`, named in `sendWith` alone.
fn send_alone(txid: &str) -> StorageProcessActionArgs {
    StorageProcessActionArgs {
        is_new_tx: false,
        is_send_with: true,
        is_no_send: false,
        is_delayed: false,
        reference: None,
        txid: None,
        raw_tx: None,
        send_with: vec![txid.to_string()],
    }
}

/// Signed and queued: not posted until the send-waiting pass.
fn queued() -> Ask {
    Ask {
        delayed: true,
        ..Ask::default()
    }
}

fn no_send() -> Ask {
    Ask {
        no_send: true,
        ..Ask::default()
    }
}

/// `createAction`: an action posted is recorded with its proven ancestor, one
/// kept or only queued is not, and says nothing.
#[tokio::test]
async fn the_create_door() {
    for txid_only in [false, true] {
        for (ask, posts, own) in [(no_send(), 0, 0), (Ask::default(), 1, 2), (queued(), 0, 0)] {
            let s = scene().await;
            s.create(&Ask { txid_only, ..ask }).await;
            assert_eq!(s.settled(posts).await.len(), own);
        }
    }
}

/// An ancestor `knownTxids` names is posted by its txid alone, and what lies
/// past it not at all: neither is recorded. Under `returnTXIDOnly` the post
/// carries both.
#[tokio::test]
async fn an_ancestor_the_caller_knows_is_not_carried() {
    for (txid_only, own) in [(false, 1), (true, 4)] {
        let s = scene().await;
        let grandparent = s.posted_before(None).await;
        let parent = s.posted_before(Some(&grandparent)).await;
        let ask = Ask {
            known: vec![parent.clone()],
            txid_only,
            ..Ask::default()
        };
        s.create_over(&parent, &ask).await;
        assert_eq!(s.settled(1).await.len(), own, "txid only: {txid_only}");
    }
}

/// `signAction`, its action alone and beside one its `sendWith` names; and
/// the same pair at `createAction`.
#[tokio::test]
async fn a_signing_and_a_send_with_beside_an_action() {
    for with in [false, true] {
        let s = scene().await;
        let named = s.create(&no_send()).await;
        let ask = Ask {
            deferred: true,
            ..Ask::default()
        };
        let made = s
            .wallet
            .create_action(pay(&ask), Some(ORIGIN))
            .await
            .unwrap();
        s.settled(0).await;
        s.wallet
            .sign_action(
                SignActionArgs {
                    spends: std::collections::HashMap::default(),
                    reference: bsv_rs::primitives::to_base64(
                        &made.signable_transaction.unwrap().reference,
                    ),
                    options: with.then(|| SignActionOptions {
                        send_with: txids(std::slice::from_ref(&named)),
                        ..Default::default()
                    }),
                },
                Some(ORIGIN),
            )
            .await
            .unwrap();
        let recorded = s.settled(1).await;
        assert_eq!((recorded.len(), recorded.contains(&named)), {
            if with {
                (4, true)
            } else {
                (2, false)
            }
        });
    }
    let s = scene().await;
    let named = s.create(&no_send()).await;
    let ask = Ask {
        with: vec![named],
        ..Ask::default()
    };
    s.create(&ask).await;
    assert_eq!(s.settled(1).await.len(), 4);
}

/// The posts that follow a door: the stored action a `sendWith` names, the
/// queued one the send-waiting pass takes, and the announce of a transaction
/// that lost its proof; the first over a parent
/// an earlier version posted,
/// which goes with it.
#[tokio::test]
async fn the_later_posts() {
    let s = scene().await;
    let parent = s.posted_before(None).await;
    let named = s.create_over(&parent, &no_send()).await;
    s.settled(0).await;
    s.wallet
        .process_action(send_alone(&named), Some(ORIGIN))
        .await
        .expect("the stored post");
    assert_eq!(s.settled(1).await.len(), 3);

    let waiting = s.create(&queued()).await;
    assert_eq!(s.settled(1).await.len(), 3);
    s.send_waiting().await;
    let recorded = s.settled(2).await;
    assert_eq!((recorded.len(), recorded.contains(&waiting)), (5, true));

    let announced = s.create(&queued()).await;
    assert_eq!(s.settled(2).await.len(), 5);
    reask_lost_proof(&s.store, s.wallet.services(), &announced).await;
    let recorded = s.settled(3).await;
    assert_eq!((recorded.len(), recorded.contains(&announced)), (7, true));
}

/// The offers (#943), each of a payment over a parent of the wallet's with no
/// proof, neither of them on record: one every node forgot, offered by the
/// proof pass, and one no broadcaster took, offered by the send-waiting pass.
#[tokio::test]
async fn an_offer_and_the_ancestors_it_carries() {
    for forgotten in [true, false] {
        let s = scene().await;
        let parent = s.posted_before(None).await;
        let payment = if forgotten {
            s.posted_before(Some(&parent)).await
        } else {
            s.create_over(&parent, &queued()).await
        };
        s.settled(0).await;
        // Its hour has passed, and not its parent's.
        sqlx::query("UPDATE proven_tx_reqs SET created_at = ?1, updated_at = ?1 WHERE txid = ?2")
            .bind(chrono::Utc::now() - chrono::Duration::hours(2))
            .bind(&payment)
            .execute(s.store.writer())
            .await
            .unwrap();
        if forgotten {
            s.store.synchronize_transaction_statuses().await.unwrap();
        } else {
            s.store
                .send_waiting_transactions(Duration::from_secs(60))
                .await
                .unwrap();
        }
        let recorded = s.settled(1).await;
        assert_eq!(recorded.len(), 3, "forgotten: {forgotten}");
        assert!(recorded.contains(&parent) && recorded.contains(&payment));
    }
}

/// The receive door posts what it was given: the payment, and an action the
/// wallet kept that lies behind a transaction that is not the wallet's.
#[tokio::test]
async fn a_payment_over_a_strangers_spend_of_a_kept_action() {
    let s = scene().await;
    // OP_DROP OP_1: anyone may spend it.
    let open = LockingScript::from_hex("7551").unwrap();
    let mut args = pay(&no_send());
    args.outputs.as_mut().unwrap()[0].locking_script = open.to_binary();
    let kept = s.wallet.create_action(args, Some(ORIGIN)).await.unwrap();
    let kept_txid = kept.txid.unwrap().to_string();
    s.settled(0).await;

    let spending = |parent: &str, satoshis: u64, lock: LockingScript| {
        let mut input = TransactionInput::new(bsv_rs::Txid::from_hex(parent).unwrap(), 0);
        input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        let output = TransactionOutput {
            satoshis: Some(satoshis),
            locking_script: lock,
            change: false,
        };
        Transaction::with_params(1, vec![input], vec![output], 0)
    };
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&s.root, &sender, "cHJl", "c3Vm");
    let lock = LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap();
    let stranger = spending(&kept_txid, 900, open);
    let payment = spending(&stranger.id(), 800, lock);
    let ancestors: Vec<u8> =
        sqlx::query_scalar("SELECT input_beef FROM proven_tx_reqs WHERE txid = ?")
            .bind(&kept_txid)
            .fetch_one(s.store.pool())
            .await
            .unwrap();
    let mut beef = Beef::from_binary(&ancestors).unwrap();
    beef.merge_raw_tx(kept.tx.unwrap(), None).unwrap();
    beef.merge_raw_tx(stranger.to_binary(), None).unwrap();
    beef.merge_raw_tx(payment.to_binary(), None).unwrap();
    let subject = bsv_rs::Txid::from_hex(&payment.id()).unwrap();
    s.wallet
        .internalize_action(
            common::args(
                beef.to_binary_atomic(subject).unwrap(),
                common::payment(&sender, "cHJl", "c3Vm"),
            ),
            Some(ORIGIN),
        )
        .await
        .unwrap();
    let recorded = s.settled(1).await;
    // The payment, the kept action, and the proven parent of that.
    assert_eq!(recorded.len(), 3);
    assert!(recorded.contains(&kept_txid) && recorded.contains(&payment.id()));
}

/// A txid stored in upper case: every door goes on as with any other, and its
/// record is found and written in lower case.
#[tokio::test]
async fn a_txid_stored_in_upper_case() {
    let s = scene().await;
    let parent = s.posted_before(None).await;
    let child = s.create_over(&parent, &no_send()).await;
    sqlx::query("UPDATE transactions SET txid = upper(txid) WHERE txid = ?")
        .bind(&parent)
        .execute(s.store.writer())
        .await
        .unwrap();
    s.wallet
        .process_action(send_alone(&child), Some(ORIGIN))
        .await
        .unwrap();
    let recorded = s.settled(1).await;
    assert_eq!((recorded.len(), recorded.contains(&parent)), (3, true));

    // The rows of one more, made and answered, abandoned, and synced.
    let kept = s.create(&no_send()).await;
    sqlx::query("UPDATE transactions SET txid = upper(txid)")
        .execute(s.store.writer())
        .await
        .unwrap();
    readings(&s.store, &s.wallet, &s.root).await;
    let backup = backup_of(&s.root).await;
    sync(&s.store, &backup, &s.root).await;
    inputs_recorded(&backup).await;
    s.create(&Ask::default()).await;
    let reference: String =
        sqlx::query_scalar("SELECT reference FROM transactions WHERE lower(txid) = ?")
            .bind(&kept)
            .fetch_one(s.store.pool())
            .await
            .unwrap();
    s.wallet
        .abort_action(AbortActionArgs { reference }, Some(ORIGIN))
        .await
        .unwrap();
    s.settled(2).await;
}

/// An abort says nothing of the bytes: they may have been given to anyone.
#[tokio::test]
async fn an_abort_writes_no_record() {
    let s = scene().await;
    let kept = s.create(&no_send()).await;
    let aborted = s
        .wallet
        .abort_action(AbortActionArgs { reference: kept }, Some(ORIGIN))
        .await;
    assert!(aborted.unwrap().aborted);
    assert!(s.settled(0).await.is_empty());
}

async fn backup_of(user: &PrivateKey) -> StorageSqlx {
    let backup = StorageSqlx::in_memory().await.unwrap();
    backup
        .migrate("backup", &PrivateKey::random().public_key().to_hex())
        .await
        .unwrap();
    backup.make_available().await.unwrap();
    backup
        .find_or_insert_user(&user.public_key().to_hex())
        .await
        .unwrap();
    backup
}

/// One chunk with everything of `user` in `from`, taken by `to`.
async fn sync(from: &StorageSqlx, to: &StorageSqlx, user: &PrivateKey) {
    let args = chunk_args(from, &to.get_settings().storage_identity_key, user);
    let chunk = from.get_sync_chunk(args.clone()).await.unwrap();
    to.process_sync_chunk(args, chunk).await.unwrap();
}

/// A sync gives the other store the bytes, and that store records what they
/// spend and nothing of what was done with them.
#[tokio::test]
async fn a_sync() {
    let s = scene().await;
    s.create(&Ask::default()).await;
    let backup = backup_of(&s.root).await;
    sync(&s.store, &backup, &s.root).await;
    inputs_recorded(&backup).await;
    assert!(recorded(&backup).await.is_empty());
    s.settled(1).await;
}

/// The answers of the three calls that read an action's bytes: `listOutputs`
/// with entire transactions, `listActions` with unlocking scripts, and a sync
/// chunk.
async fn readings(
    store: &StorageSqlx,
    wallet: &Wallet<StorageSqlx, Posts>,
    user: &PrivateKey,
) -> [String; 3] {
    let outputs = ListOutputsArgs {
        basket: "default".to_string(),
        include: Some(OutputInclude::EntireTransactions),
        tags: None,
        tag_query_mode: None,
        include_custom_instructions: None,
        include_tags: None,
        include_labels: None,
        limit: Some(100),
        offset: None,
        seek_permission: None,
    };
    let actions = ListActionsArgs {
        labels: vec!["fed".to_string()],
        include_inputs: Some(true),
        include_input_unlocking_scripts: Some(true),
        label_query_mode: None,
        include_labels: None,
        include_input_source_locking_scripts: None,
        include_outputs: None,
        include_output_locking_scripts: None,
        limit: None,
        offset: None,
        seek_permission: None,
    };
    let args = chunk_args(store, &"02".repeat(33), user);
    [
        format!(
            "{:?}",
            wallet.list_outputs(outputs, Some(ORIGIN)).await.unwrap()
        ),
        format!(
            "{:?}",
            wallet.list_actions(actions, Some(ORIGIN)).await.unwrap()
        ),
        format!("{:?}", store.get_sync_chunk(args).await.unwrap()),
    ]
}

/// The three calls answer the same on a store another process holds the write
/// lock of, on one opened read-only, and on one above this version's floor,
/// and no commit of theirs is seen by another connection.
#[tokio::test]
async fn the_calls_that_read_an_actions_bytes_only_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wallet.db");
    let path = path.to_str().unwrap();
    let s = scene_on(
        StorageSqlx::new(&format!("sqlite:{path}?mode=rwc"))
            .await
            .unwrap(),
    )
    .await;
    // Its bytes were given to nobody.
    let inside = Ask {
        txid_only: true,
        ..no_send()
    };
    s.create(&inside).await;
    let plain = sqlx::sqlite::SqliteConnectOptions::new().filename(path);
    let mut other = plain.connect().await.unwrap();
    let version = "PRAGMA data_version";
    let before: i64 = sqlx::query_scalar(version)
        .fetch_one(&mut other)
        .await
        .unwrap();
    let free = readings(&s.store, &s.wallet, &s.root).await;
    let after: i64 = sqlx::query_scalar(version)
        .fetch_one(&mut other)
        .await
        .unwrap();
    assert_eq!(before, after, "a reading call committed a write");

    s.create(&inside).await;
    let held = other.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let locked = readings(&s.store, &s.wallet, &s.root).await;
    held.rollback().await.unwrap();
    assert!(free.iter().zip(&locked).all(|(a, b)| a != b));

    for (raised, mode) in [(0, "?mode=ro"), (1, ""), (0, "?mode=ro")] {
        sqlx::query("UPDATE writer_floor SET generation = generation + ?")
            .bind(raised)
            .execute(&mut other)
            .await
            .unwrap();
        let store = StorageSqlx::open(&format!("{path}{mode}")).await.unwrap();
        store.make_available().await.unwrap();
        let (wallet, _) = wallet_on(&store, &s.root).await;
        assert_eq!(
            readings(&store, &wallet, &s.root).await,
            locked,
            "opened with {mode:?}, the floor raised by {raised}"
        );
    }
}

/// The proofs `store` holds are recorded as checked against the headers.
async fn check_proofs(store: &StorageSqlx) {
    sqlx::query(
        "INSERT OR REPLACE INTO proof_root_checks (txid, height, merkle_root) \
         SELECT txid, height, merkle_root FROM proven_txs",
    )
    .execute(store.writer())
    .await
    .unwrap();
}

/// A post carries a proven parent and one with no proof: the first gets no
/// row, for its proof says it was posted, the second does.
#[tokio::test]
async fn an_ancestor_with_a_checked_proof_gets_no_row() {
    let s = scene().await;
    check_proofs(&s.store).await;
    let unproven = s.posted_before(None).await;
    let child = s.create_over(&unproven, &Ask::default()).await;
    let carried = s.posts.lock().unwrap()[0].clone();
    assert_eq!(
        carried.len(),
        3,
        "the action, its parent and the proven one"
    );
    let recorded = s.settled(1).await;
    assert_eq!(recorded, BTreeSet::from([unproven, child]));
}

/// A sync that puts another block's proof, which this store has not checked,
/// in the place of a checked one first writes the "yes" the checked one gave;
/// one that brings the same proof again writes nothing.
#[tokio::test]
async fn a_sync_that_changes_a_checked_proof_leaves_the_yes() {
    let s = scene().await;
    // A sync carries the proofs a transaction links.
    sqlx::query(
        "UPDATE transactions SET proven_tx_id = \
         (SELECT p.proven_tx_id FROM proven_txs p WHERE p.txid = transactions.txid)",
    )
    .execute(s.store.writer())
    .await
    .unwrap();
    let backup = backup_of(&s.root).await;
    sync(&s.store, &backup, &s.root).await;
    check_proofs(&backup).await;

    let to = backup.get_settings().storage_identity_key;
    let args = chunk_args(&s.store, &to, &s.root);
    let mut chunk = s.store.get_sync_chunk(args.clone()).await.unwrap();
    let proofs = chunk.proven_txs.as_mut().unwrap();
    assert!(proofs.len() > 1);
    for proof in proofs.iter_mut() {
        proof.updated_at += chrono::Duration::hours(1);
    }
    let moved = &mut proofs[0];
    moved.height += 1;
    moved.merkle_path = bsv_rs::transaction::MerklePath::from_coinbase_txid(
        bsv_rs::Txid::from_hex(&moved.txid).unwrap(),
        u32::try_from(moved.height).unwrap(),
    )
    .to_binary()
    .unwrap();
    let moved = moved.txid.clone();
    backup.process_sync_chunk(args, chunk).await.unwrap();
    assert_eq!(recorded(&backup).await, BTreeSet::from([moved]));
}

/// A payment whose bytes the caller fixes, over a coin anyone may spend: its
/// one signature covers the whole transaction, so the wallet adds nothing and
/// each action asked for with it is of one txid.
fn fixed(ask: &Ask) -> CreateActionArgs {
    let mut coinbase = TransactionInput::new(
        bsv_rs::Txid::from_hex(&"00".repeat(32)).unwrap(),
        0xffff_ffff,
    );
    coinbase.unlocking_script = Some(UnlockingScript::from_hex("515151").unwrap());
    let coin = TransactionOutput {
        satoshis: Some(1500),
        locking_script: LockingScript::from_hex("7551").unwrap(),
        change: false,
    };
    let parent = Transaction::with_params(1, vec![coinbase], vec![coin], 0);
    let txid = bsv_rs::Txid::from_hex(&parent.id()).unwrap();
    let mut beef = Beef::new();
    let bump = beef.merge_bump(MerklePath::from_coinbase_txid(txid, 700_500));
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    let signature = format!("0220{}0220{}", "11".repeat(32), "22".repeat(32));
    CreateActionArgs {
        input_beef: Some(beef.to_binary().unwrap()),
        inputs: Some(vec![CreateActionInput {
            outpoint: Outpoint::from_string(&format!("{}.0", parent.id())).unwrap(),
            input_description: "a coin of anyone".to_string(),
            unlocking_script: Some(hex::decode(format!("473044{signature}41")).unwrap()),
            unlocking_script_length: None,
            sequence_number: None,
        }]),
        ..pay(ask)
    }
}

impl Scene {
    /// [`fixed`] at `createAction`, or at `signAction` where `ask` defers it.
    async fn create_fixed(&self, ask: &Ask) -> String {
        let made = self.wallet.create_action(fixed(ask), Some(ORIGIN)).await;
        let made = made.expect("the action");
        if !ask.deferred {
            return made.txid.unwrap().to_string();
        }
        let reference = made.signable_transaction.unwrap().reference;
        let args = SignActionArgs {
            spends: std::collections::HashMap::default(),
            reference: bsv_rs::primitives::to_base64(&reference),
            options: None,
        };
        let signed = self.wallet.sign_action(args, Some(ORIGIN)).await;
        signed.expect("the signing").txid.unwrap().to_string()
    }

    /// A second user of the store, who holds nothing.
    async fn another_user(&self) -> i64 {
        let identity = format!("02{}", "bb".repeat(32));
        let user = self.store.find_or_insert_user(&identity).await;
        user.unwrap().0.user_id
    }

    async fn run(&self, sql: String, txid: &str) {
        let done = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(txid);
        done.execute(self.store.writer()).await.unwrap();
    }
}

/// The txid of [`fixed`].
async fn fixed_txid() -> String {
    scene().await.create_fixed(&queued()).await
}

/// Each case by itself: the names of those that failed.
async fn failing<F: std::future::Future<Output = ()> + Send + 'static>(
    cases: Vec<(String, F)>,
) -> Vec<String> {
    let mut failed = Vec::new();
    for (name, case) in cases {
        if tokio::spawn(case).await.is_err() {
            failed.push(name);
        }
    }
    failed
}

/// The request of the action stood before its signing, and holds no bytes or
/// bytes that do not read, as a sync may leave one: the post is recorded, and
/// the request holds the signed bytes.
#[tokio::test]
async fn a_signing_whose_request_stood_with_no_bytes() {
    let txid = fixed_txid().await;
    let mut cases = Vec::new();
    for word in ["unmined", "callback", "unsent", "nosend", "invalid"] {
        for bytes in ["", "010203"] {
            for deferred in [false, true] {
                let txid = txid.clone();
                let case = async move {
                    let s = scene().await;
                    let sql = format!(
                        "INSERT INTO proven_tx_reqs (txid, status, raw_tx) \
                         VALUES (?, '{word}', x'{bytes}')"
                    );
                    s.run(sql, &txid).await;
                    let ask = Ask {
                        deferred,
                        ..Ask::default()
                    };
                    assert_eq!(s.create_fixed(&ask).await, txid);
                    assert!(s.settled(1).await.contains(&txid));
                    let sql = "SELECT r.raw_tx = t.raw_tx FROM proven_tx_reqs r \
                               JOIN transactions t ON t.txid = r.txid WHERE r.txid = ?";
                    let held = sqlx::query_scalar(sql).bind(&txid);
                    let held: bool = held.fetch_one(s.store.pool()).await.unwrap();
                    assert!(held, "the request's bytes");
                };
                cases.push((format!("{word}, x'{bytes}', deferred {deferred}"), case));
            }
        }
    }
    assert_eq!(failing(cases).await, [""; 0]);
}

/// The request of the action stood before its signing with an input BEEF that
/// is empty or does not read: `returnTXIDOnly`, which posts by the request's
/// copy, posts the action all the same, and the request holds the action's.
/// So it is whoever else is in the store: nobody, a user who holds nothing,
/// or one who holds the txid.
#[tokio::test]
async fn a_signing_whose_request_stood_with_no_ancestry() {
    let txid = fixed_txid().await;
    let mut cases = Vec::new();
    for beside in ["nobody", "idle", "nosend", "sending", "unproven"] {
        for word in ["unmined", "callback", "unsent", "nosend", "invalid"] {
            for beef in ["", "010203"] {
                let txid = txid.clone();
                let case = async move {
                    let s = scene().await;
                    if beside != "nobody" {
                        let other = s.another_user().await;
                        if beside != "idle" {
                            let sql = format!(
                                "INSERT INTO transactions (user_id, txid, status, reference, \
                                 is_outgoing, satoshis, version, lock_time, description) \
                                 VALUES ({other}, ?, '{beside}', 'theirs', 0, 1000, 1, 0, \
                                 'received')"
                            );
                            s.run(sql, &txid).await;
                        }
                    }
                    let sql = format!(
                        "INSERT INTO proven_tx_reqs (txid, status, raw_tx, input_beef) \
                         VALUES (?, '{word}', x'', x'{beef}')"
                    );
                    s.run(sql, &txid).await;
                    let ask = Ask {
                        txid_only: true,
                        ..Ask::default()
                    };
                    assert_eq!(s.create_fixed(&ask).await, txid);
                    assert_eq!(s.posts.lock().unwrap().len(), 1, "the posts");
                    assert!(recorded(&s.store).await.contains(&txid));
                    let sql = "SELECT input_beef FROM proven_tx_reqs WHERE txid = ?";
                    let held = sqlx::query_scalar(sql).bind(&txid);
                    let held: Vec<u8> = held.fetch_one(s.store.pool()).await.unwrap();
                    assert!(Beef::from_binary(&held).is_ok(), "the request's ancestry");
                };
                cases.push((format!("beside {beside}: {word}, x'{beef}'"), case));
            }
        }
    }
    assert_eq!(failing(cases).await, [""; 0]);
}

/// A payment queued with an action goes with the monitor's send: a second
/// action of the same txid, posted at once, that names it again does not carry
/// it, whatever became of the first action's request. One that second action is
/// the first to name goes with it.
#[tokio::test]
async fn a_payment_queued_with_an_earlier_action_of_the_txid() {
    let mut cases = Vec::new();
    for request in ["as it was", "seen", "needed by another user"] {
        for fresh in [false, true] {
            let case = async move {
                let s = scene().await;
                let named = s.create(&no_send()).await;
                let mut ask = Ask {
                    with: vec![named.clone()],
                    ..queued()
                };
                let txid = s.create_fixed(&ask).await;
                match request {
                    "seen" => {
                        s.store
                            .mark_transaction_seen_on_network(&txid)
                            .await
                            .unwrap();
                    }
                    "needed by another user" => {
                        let other = s.another_user().await;
                        let sql = format!(
                            "INSERT INTO transactions (user_id, txid, raw_tx, status, reference, \
                             is_outgoing, satoshis, version, lock_time, description) \
                             SELECT {other}, txid, raw_tx, 'sending', 'theirs', 0, 1000, 1, 0, \
                             'seeded parent' FROM transactions WHERE txid = ?"
                        );
                        s.run(sql, &txid).await;
                    }
                    _ => {}
                }
                let mut carried = vec![txid.clone()];
                if fresh {
                    let second = s.create(&no_send()).await;
                    ask.with.push(second.clone());
                    carried.push(second);
                }
                ask.delayed = false;
                assert_eq!(s.create_fixed(&ask).await, txid);
                let post = s.posts.lock().unwrap().last().cloned().unwrap();
                assert!(!post.contains(&named), "the earlier one is carried");
                assert!(
                    carried.iter().all(|t| post.contains(t)),
                    "one is not carried"
                );
                s.settled(1).await;
            };
            cases.push((format!("{request}, a fresh one {fresh}"), case));
        }
    }
    assert_eq!(failing(cases).await, [""; 0]);
}

/// `knownTxids` names the txid of the action itself: the post carries it and
/// its ancestors whole, and each of the wallet's is recorded.
#[tokio::test]
#[ignore = "states a history that is not handled yet: the post is made with no record of the action"]
async fn an_action_its_caller_names_as_known() {
    let txid = fixed_txid().await;
    let s = scene().await;
    let ask = Ask {
        known: vec![txid.clone()],
        ..Ask::default()
    };
    assert_eq!(s.create_fixed(&ask).await, txid);
    assert!(s.settled(1).await.contains(&txid));
}
