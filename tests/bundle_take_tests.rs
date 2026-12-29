//! A take per transaction at every post of a bundle. A row of txid T is
//! lifted only on a result entry that names T and carries an accepting
//! word; a bundle's overall success, or an entry about another transaction
//! of the bundle (an unproven ancestor A travelling with T), lifts nothing
//! of T. Where the answer carries no entry for T, T's own status is read
//! once; without an accepting word for T its rows stay `sending`, its
//! request left for the send-waiting pass. A rejecting word that names T
//! leaves T unlifted, never counted, its outputs never offered.
//!
//! Each cell runs through the receive door (`internalizeAction` of a
//! bundle A then T paying the wallet) and through the create door
//! (`createAction` spending the wallet's unproven receipt A, the posted
//! bundle carrying A and T). Real SQLite storage, mock services behind a
//! wrapper that answers each post by the txids it is handed; nothing is
//! sent.

#![cfg(feature = "sqlite")]

#[path = "common/bundle.rs"]
mod bundle;
#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/offer_clock.rs"]
mod offer_clock;

use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::ChainTracker;
use bsv_rs::wallet::{CreateActionArgs, CreateActionOptions, CreateActionOutput, WalletInterface};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::{
    Error, MonitorStorage, PostBeefResult, PostTxResultForTxid, Result, StorageSqlx, Wallet,
    WalletStorageWriter,
};
use bundle::bundle_paying;

const PREFIX: &str = "YnVuZGxl";
const ORIGIN: &str = "test.local";

/// What the post answers, by cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Post {
    /// (a) an accepting entry for A and one for T.
    BothByName,
    /// (b), (d) an overall success with an entry for A alone.
    AncestorAlone,
    /// (c) A accepted, T rejected by name.
    ChildRejected,
    /// (e) one instance accepts T by name, another names T a double spend
    /// with its competitor.
    AcceptedBesideDoubleSpend,
}

/// What T's status read answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Status {
    /// No source knows T.
    Unknown,
    /// A source holds T.
    Known,
    /// The read errs.
    Errs,
}

struct Bundle {
    mock: MockWalletServices,
    /// A's txid, set once it is known.
    ancestor: Mutex<String>,
    post: Mutex<Post>,
    status: Mutex<Status>,
    status_reads: Mutex<Vec<Vec<String>>>,
}

fn entry(txid: &str, status: &str) -> PostTxResultForTxid {
    PostTxResultForTxid {
        txid: txid.to_string(),
        status: status.to_string(),
        double_spend: false,
        orphan_mempool: false,
        competing_txs: None,
        data: None,
        service_error: false,
        taken_by: if status == "success" {
            bsv_wallet_toolbox_rs::services::TakenBy::Node
        } else {
            bsv_wallet_toolbox_rs::services::TakenBy::Broadcaster
        },
        holding: bsv_wallet_toolbox_rs::Holding::NotKnown,
        block_hash: None,
        block_height: None,
        notes: vec![],
    }
}

impl Bundle {
    fn new() -> Self {
        Self {
            mock: MockWalletServices::new(),
            ancestor: Mutex::new(String::new()),
            post: Mutex::new(Post::BothByName),
            status: Mutex::new(Status::Unknown),
            status_reads: Mutex::new(Vec::new()),
        }
    }

    fn answer(&self, txid: &str) -> Vec<PostBeefResult> {
        let a = self.ancestor.lock().unwrap().clone();
        let (status, entries) = match *self.post.lock().unwrap() {
            Post::BothByName => (
                "success",
                vec![entry(&a, "success"), entry(txid, "success")],
            ),
            Post::AncestorAlone => ("success", vec![entry(&a, "success")]),
            Post::ChildRejected => ("error", vec![entry(&a, "success"), entry(txid, "rejected")]),
            Post::AcceptedBesideDoubleSpend => ("success", vec![entry(txid, "success")]),
        };
        let answer = |name: &str, status: &str, entries| PostBeefResult {
            answers: Default::default(),
            name: name.to_string(),
            status: status.to_string(),
            txid_results: entries,
            error: None,
            notes: vec![],
        };
        let mut answers = vec![answer("arc", status, entries)];
        if *self.post.lock().unwrap() == Post::AcceptedBesideDoubleSpend {
            let mut conflict = entry(txid, "error");
            conflict.double_spend = true;
            conflict.competing_txs = Some(vec!["cc".repeat(32)]);
            answers.push(answer("bitails", "error", vec![conflict]));
        }
        answers
    }

    fn reads_of(&self, txid: &str) -> usize {
        self.status_reads
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.iter().any(|t| t == txid))
            .count()
    }
}

#[async_trait]
impl WalletServices for Bundle {
    async fn get_chain_tracker(&self) -> Result<&dyn ChainTracker> {
        self.mock.get_chain_tracker().await
    }
    async fn get_height(&self) -> Result<u32> {
        self.mock.get_height().await
    }
    async fn get_header_for_height(&self, height: u32) -> Result<Vec<u8>> {
        self.mock.get_header_for_height(height).await
    }
    async fn get_chain_tip_header(&self) -> Result<BlockHeader> {
        self.mock.get_chain_tip_header().await
    }
    async fn hash_to_header(&self, hash: &str) -> Result<BlockHeader> {
        self.mock.hash_to_header(hash).await
    }
    async fn get_raw_tx(&self, txid: &str, use_next: bool) -> Result<GetRawTxResult> {
        self.mock.get_raw_tx(txid, use_next).await
    }
    async fn get_merkle_path(&self, txid: &str, use_next: bool) -> Result<GetMerklePathResult> {
        self.mock.get_merkle_path(txid, use_next).await
    }
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        let _ = self.mock.post_beef(beef, txids).await;
        Ok(self.answer(txids.last().expect("a subject")))
    }
    async fn get_utxo_status(
        &self,
        output: &str,
        format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
        use_next: bool,
    ) -> Result<GetUtxoStatusResult> {
        self.mock
            .get_utxo_status(output, format, outpoint, use_next)
            .await
    }
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        _use_next: bool,
    ) -> Result<GetStatusForTxidsResult> {
        self.status_reads.lock().unwrap().push(txids.to_vec());
        let status = *self.status.lock().unwrap();
        if status == Status::Errs {
            return Err(Error::ServiceError("no status source answered".into()));
        }
        let word = if status == Status::Known {
            "known"
        } else {
            "unknown"
        };
        Ok(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "chain".to_string(),
            status: "success".to_string(),
            error: None,
            results: txids
                .iter()
                .map(|t| TxStatusDetail::new(t.clone(), word, None))
                .collect(),
        })
    }
    async fn get_bsv_exchange_rate(&self) -> Result<f64> {
        self.mock.get_bsv_exchange_rate().await
    }
    async fn get_fiat_exchange_rate(
        &self,
        currency: FiatCurrency,
        base: Option<FiatCurrency>,
    ) -> Result<f64> {
        self.mock.get_fiat_exchange_rate(currency, base).await
    }
    fn hash_output_script(&self, script: &[u8]) -> String {
        self.mock.hash_output_script(script)
    }
    async fn is_utxo(&self, txid: &str, vout: u32, script: &[u8]) -> UtxoVerdict {
        self.mock.is_utxo(txid, vout, script).await
    }
    async fn n_lock_time_is_final(&self, n_lock_time: u32) -> Result<bool> {
        self.mock.n_lock_time_is_final(n_lock_time).await
    }
    async fn n_lock_time_is_final_for_tx(&self, input: NLockTimeInput) -> Result<bool> {
        self.mock.n_lock_time_is_final_for_tx(input).await
    }
    async fn get_beef(&self, txid: &str, known_txids: &[String]) -> Result<GetBeefResult> {
        self.mock.get_beef(txid, known_txids).await
    }
}

/// What the store says of T: its rows' words, its request's word, whether
/// any of its outputs is offered (its transaction `completed` or
/// `unproven`), and the user's balance.
#[derive(Debug, PartialEq, Eq)]
struct Reading {
    rows: Vec<String>,
    request: String,
    offered: i64,
    balance: i64,
}

async fn reading(store: &StorageSqlx, txid: &str, balance: i64) -> Reading {
    let rows = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_all(store.pool())
        .await
        .unwrap();
    let request = sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let offered = sqlx::query_scalar(
        "SELECT COUNT(*) FROM outputs o JOIN transactions t ON t.transaction_id = o.transaction_id \
         WHERE t.txid = ? AND o.spendable = 1 AND t.status IN ('completed', 'unproven')",
    )
    .bind(txid)
    .fetch_one(store.pool())
    .await
    .unwrap();
    Reading {
        rows,
        request,
        offered,
        balance,
    }
}

async fn store(name: &str) -> StorageSqlx {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate(name, &"1".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    store
}

/// The receive door: a bundle A then T paying the wallet, posted with
/// `post`, T's status read answering `status`. T's txid and the wallet.
async fn receive(post: Post, status: Status) -> (String, Wallet<StorageSqlx, Bundle>) {
    let root = PrivateKey::random();
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&root, &sender, PREFIX, "ZnVuZA==");
    let (beef, a, t) =
        bundle_paying(LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap());
    let services = Bundle::new();
    *services.ancestor.lock().unwrap() = a;
    *services.post.lock().unwrap() = post;
    *services.status.lock().unwrap() = status;
    let wallet = Wallet::new(Some(root), store("bundle-receive").await, services)
        .await
        .unwrap();
    let _ = wallet
        .internalize_action(
            common::args(beef, common::payment(&sender, PREFIX, "ZnVuZA==")),
            Some(ORIGIN),
        )
        .await;
    (t, wallet)
}

/// The create door: the wallet receives A (its post accepted by name,
/// unproven), then pays from it; the posted bundle carries A and T. T's
/// txid and the wallet.
async fn create(post: Post, status: Status) -> (String, Wallet<StorageSqlx, Bundle>) {
    let root = PrivateKey::random();
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&root, &sender, PREFIX, "ZnVuZA==");
    let (funding, a) =
        common::beef_paying(LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap());
    let services = Bundle::new();
    *services.ancestor.lock().unwrap() = "00".repeat(32);
    let wallet = Wallet::new(Some(root), store("bundle-create").await, services)
        .await
        .unwrap();
    let answer = wallet
        .internalize_action(
            common::args(funding, common::payment(&sender, PREFIX, "ZnVuZA==")),
            Some(ORIGIN),
        )
        .await;
    assert_eq!(common::answer_word(answer, "A received"), "accepted");
    *wallet.services().ancestor.lock().unwrap() = a;
    *wallet.services().post.lock().unwrap() = post;
    *wallet.services().status.lock().unwrap() = status;
    let made = wallet
        .create_action(
            CreateActionArgs {
                description: "pay from A".to_string(),
                input_beef: None,
                inputs: None,
                outputs: Some(vec![CreateActionOutput {
                    locking_script: common::p2pkh_bytes(&PrivateKey::random().public_key()),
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
                    accept_delayed_broadcast: Some(false),
                    ..Default::default()
                }),
            },
            Some(ORIGIN),
        )
        .await
        .expect("T made and posted");
    (made.txid.expect("txid").to_string(), wallet)
}

type Door = fn(
    Post,
    Status,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = (String, Wallet<StorageSqlx, Bundle>)>>,
>;

fn doors() -> [(&'static str, Door); 2] {
    [
        ("receive", |p, s| Box::pin(receive(p, s))),
        ("create", |p, s| Box::pin(create(p, s))),
    ]
}

/// The receiving user's balance (the receive door's credit); the create
/// door's T counts nothing of the receive door's kind, so 0 is read there.
async fn balance(door: &str, wallet: &Wallet<StorageSqlx, Bundle>) -> i64 {
    if door != "receive" {
        return 0;
    }
    wallet.balance().await.unwrap().total as i64
}

/// (a) Accepted for both by name: T lifted, its status not read.
#[tokio::test]
async fn a_bundle_accepted_for_both_by_name_lifts_the_child() {
    for (door, run) in doors() {
        let (t, wallet) = run(Post::BothByName, Status::Unknown).await;
        let got = reading(wallet.storage(), &t, balance(door, &wallet).await).await;
        assert!(got.rows.iter().all(|r| r == "unproven"), "{door}: {got:?}");
        assert_eq!(got.request, "unmined", "{door}");
        assert_eq!(wallet.services().reads_of(&t), 0, "{door}: no status read");
        if door == "receive" {
            assert_eq!(got.balance, 4_000, "{door}: counted");
        }
    }
}

/// (b) Accepted overall with an entry for A alone: T not lifted, its
/// status read once; lifted only when that read names T known.
#[tokio::test]
async fn a_bundle_accepted_with_an_entry_for_the_ancestor_alone_reads_the_child() {
    for (door, run) in doors() {
        let (t, wallet) = run(Post::AncestorAlone, Status::Unknown).await;
        let got = reading(wallet.storage(), &t, balance(door, &wallet).await).await;
        assert!(got.rows.iter().all(|r| r == "sending"), "{door}: {got:?}");
        assert_ne!(got.request, "unmined", "{door}");
        assert_eq!((got.offered, got.balance), (0, 0), "{door}");
        assert_eq!(wallet.services().reads_of(&t), 1, "{door}: one status read");

        let (t, wallet) = run(Post::AncestorAlone, Status::Known).await;
        let got = reading(wallet.storage(), &t, balance(door, &wallet).await).await;
        assert!(got.rows.iter().all(|r| r == "unproven"), "{door}: {got:?}");
        assert_eq!(got.request, "unmined", "{door}");
        assert_eq!(wallet.services().reads_of(&t), 1, "{door}");
    }
}

/// (c) A accepted and T rejected by name: T never lifted, never counted,
/// its outputs never offered.
#[tokio::test]
async fn a_bundle_with_the_child_rejected_by_name_never_offers_it() {
    for (door, run) in doors() {
        let (t, wallet) = run(Post::ChildRejected, Status::Unknown).await;
        let got = reading(wallet.storage(), &t, balance(door, &wallet).await).await;
        assert!(got.rows.iter().all(|r| r == "sending"), "{door}: {got:?}");
        assert_ne!(got.request, "unmined", "{door}");
        assert_eq!((got.offered, got.balance), (0, 0), "{door}");
    }
}

/// (d) The read fails: T stays `sending`, and the send-waiting pass asks
/// again.
#[tokio::test]
async fn a_bundle_whose_child_read_fails_waits_for_the_send_waiting_pass() {
    for (door, run) in doors() {
        let (t, wallet) = run(Post::AncestorAlone, Status::Errs).await;
        let got = reading(wallet.storage(), &t, balance(door, &wallet).await).await;
        assert!(got.rows.iter().all(|r| r == "sending"), "{door}: {got:?}");
        assert_ne!(got.request, "unmined", "{door}");
        let posts = wallet.services().mock.call_count("post_beef");
        let past = chrono::Utc::now() - chrono::Duration::hours(1);
        offer_clock::last_post_at(wallet.storage(), &t, past).await;
        wallet
            .storage()
            .send_waiting_transactions(Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            wallet.services().mock.call_count("post_beef"),
            posts + 1,
            "{door}: asked again"
        );
        let got = reading(wallet.storage(), &t, balance(door, &wallet).await).await;
        assert!(got.rows.iter().all(|r| r == "sending"), "{door}: {got:?}");
    }
}

/// (e) Accepted by one instance and named a double spend by another: T's
/// own status is read once, and T is lifted only when a source holds it;
/// the send-waiting pass reads the same two words the same way.
#[tokio::test]
async fn an_acceptance_beside_a_named_double_spend_reads_the_status() {
    for (door, run) in doors() {
        let (t, wallet) = run(Post::AcceptedBesideDoubleSpend, Status::Unknown).await;
        let got = reading(wallet.storage(), &t, balance(door, &wallet).await).await;
        assert!(got.rows.iter().all(|r| r == "sending"), "{door}: {got:?}");
        assert_ne!(got.request, "unmined", "{door}");
        assert_eq!((got.offered, got.balance), (0, 0), "{door}");
        assert_eq!(wallet.services().reads_of(&t), 1, "{door}: one status read");
        let past = chrono::Utc::now() - chrono::Duration::hours(1);
        offer_clock::last_post_at(wallet.storage(), &t, past).await;
        wallet
            .storage()
            .send_waiting_transactions(Duration::ZERO)
            .await
            .unwrap();
        let got = reading(wallet.storage(), &t, balance(door, &wallet).await).await;
        assert!(got.rows.iter().all(|r| r == "sending"), "{door}: {got:?}");
        assert_eq!(wallet.services().reads_of(&t), 2, "{door}: read again");

        let (t, wallet) = run(Post::AcceptedBesideDoubleSpend, Status::Known).await;
        let got = reading(wallet.storage(), &t, balance(door, &wallet).await).await;
        assert!(got.rows.iter().all(|r| r == "unproven"), "{door}: {got:?}");
        assert_eq!(got.request, "unmined", "{door}");
    }
}
