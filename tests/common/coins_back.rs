//! The coins of a payment through its end and the day after it: a wallet over one
//! in-memory store, chain services that answer each transaction and each coin
//! by name and count who was asked of what, a clock for the whole store, and
//! the Monitor's own tasks run on it. Nothing leaves the process and no socket
//! is opened.
//!
//! Each test file uses part of this module, hence `dead_code` allowed.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{
    Beef, ChainTracker, ChainTrackerError, MerklePath, Transaction, TransactionInput,
    TransactionOutput,
};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::monitor::ArcadeEventsTask;
use bsv_wallet_toolbox_rs::services::mock::{double_spend_post_beef_result, MockWalletServices};
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::{
    Holding, Monitor, MonitorOptions, MonitorStorage, PostBeefResult, PostTxResultForTxid, Result,
    StorageSqlx, UtxoVerdict, Wallet, WalletStorageProvider, WalletStorageWriter,
};

use super::common::{self, anyone_lock, anyone_unlock, derived_key, other_lock, p2pkh_bytes};

pub const APP: Option<&str> = Some("test.local");
/// What each coin of the wallet is worth.
pub const WORTH: u64 = 10_000;
/// The basket of an output that is not the wallet's change.
pub const KEPT: &str = "kept";
/// The block of the first transaction a scene mines; each has its own.
const HEIGHT: u32 = 700_300;
/// The tip when a scene begins: every block above is as deep as the store asks.
const TIP: u32 = 880_000;
/// The Monitor runs every ten minutes, and the second that its work takes.
const PASS_SECONDS: i64 = 601;
/// The passes of a day.
const DAY: usize = 143;

// ---- the chain services

/// What the one broadcaster answers a post of a transaction.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Word {
    /// A node takes it.
    #[default]
    Takes,
    /// It refuses, and keeps nothing.
    Refuses,
    /// A double spend, and the transaction it names.
    DoubleSpendOf(String),
    /// It cannot be reached.
    Silent,
}

/// What the header service answers of the root of one block.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Root {
    #[default]
    Stands,
    Gone,
    NoAnswer,
}

#[derive(Default)]
struct Says {
    /// The bytes and the block of each mined transaction.
    mined: HashMap<String, (Vec<u8>, u32)>,
    /// The bytes of those the sources have and no block holds.
    known: HashMap<String, Vec<u8>>,
    /// Every explorer and status source is down.
    down: bool,
    posts: HashMap<String, Word>,
    /// What it answers of a transaction `posts` does not name.
    any_post: Word,
    roots: HashMap<String, Root>,
    /// Each call, by its kind and what it was of.
    calls: Vec<(&'static str, String)>,
}

/// Chain services over [`Says`]; the headers are the mock's.
#[derive(Clone)]
pub struct Net {
    says: Arc<Mutex<Says>>,
    mock: Arc<MockWalletServices>,
    roots: Arc<Roots>,
    posting: Arc<Mutex<Posting>>,
}

/// Who answers a post: the one broadcaster of [`Says`], or `ladder`.
#[derive(Default)]
struct Posting {
    ladder: Option<Arc<dyn WalletServices>>,
    memory: Option<Arc<dyn BroadcastMemory>>,
}

/// The header service, as the store asks it of a root.
struct Roots(Arc<Mutex<Says>>);

#[async_trait]
impl ChainTracker for Roots {
    async fn is_valid_root_for_height(
        &self,
        root: &str,
        _: u32,
    ) -> std::result::Result<bool, ChainTrackerError> {
        let mut says = self.0.lock().unwrap();
        says.calls.push(("root", root.to_string()));
        match says.roots.get(root).copied().unwrap_or_default() {
            Root::Stands => Ok(true),
            Root::Gone => Ok(false),
            Root::NoAnswer => Err(ChainTrackerError::NetworkError("no answer".into())),
        }
    }
    async fn current_height(&self) -> std::result::Result<u32, ChainTrackerError> {
        Ok(TIP)
    }
}

/// The path of `txid`, alone in the block at `height`: its root is the txid.
pub fn path_at(txid: &str, height: u32) -> MerklePath {
    MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(txid).unwrap(), height)
}

fn header(height: u32, root: &str) -> BlockHeader {
    BlockHeader {
        version: 0x2000_0000,
        previous_hash: "00".repeat(32),
        merkle_root: root.to_string(),
        time: 1_700_000_000,
        bits: 0,
        nonce: height,
        hash: String::new(),
        height,
    }
}

/// Whether `raw` spends `txid`.`vout`.
fn spends(raw: &[u8], txid: &str, vout: u32) -> bool {
    let tx = Transaction::from_binary(raw).unwrap();
    let mut inputs = tx.inputs().iter();
    inputs.any(|i| i.source_output_index == vout && i.get_source_txid().unwrap() == *txid)
}

impl Net {
    fn new() -> Self {
        let says: Arc<Mutex<Says>> = Arc::default();
        Self {
            roots: Arc::new(Roots(says.clone())),
            mock: Arc::new(MockWalletServices::new()),
            says,
            posting: Arc::default(),
        }
    }

    fn says(&self) -> std::sync::MutexGuard<'_, Says> {
        self.says.lock().unwrap()
    }

    fn heard(&self, kind: &'static str, of: &str) {
        self.says().calls.push((kind, of.to_string()));
    }

    /// `tx` is mined, alone in a block of its own; the height.
    pub fn mines(&self, tx: &Transaction) -> u32 {
        self.mines_bytes(&tx.id(), tx.to_binary())
    }

    pub fn mines_bytes(&self, txid: &str, raw: Vec<u8>) -> u32 {
        let height = HEIGHT + 1000 + u32::try_from(self.says().mined.len()).unwrap();
        self.mock.set_header_for_height(header(height, txid));
        self.says().mined.insert(txid.to_string(), (raw, height));
        height
    }

    /// The sources have `tx` and no block holds it.
    pub fn knows(&self, txid: &str, raw: Vec<u8>) {
        self.says().known.insert(txid.to_string(), raw);
    }

    /// No source has `txid` any more.
    pub fn unmines(&self, txid: &str) {
        self.says().mined.remove(txid);
    }

    /// The broadcaster answers a post of `txid` so; of any other, as
    /// [`Self::answers_any`] says.
    pub fn answers(&self, txid: &str, word: Word) {
        self.says().posts.insert(txid.to_string(), word);
    }

    /// What the broadcaster answers a post of any other.
    pub fn answers_any(&self, word: Word) {
        self.says().any_post = word;
    }

    /// Every post from here on is made through `ladder`, over the store's
    /// own broadcast memory.
    pub fn posts_through(&self, ladder: Arc<dyn WalletServices>) {
        let mut posting = self.posting.lock().unwrap();
        if let Some(memory) = &posting.memory {
            ladder.set_broadcast_memory(memory.clone());
        }
        posting.ladder = Some(ladder);
    }

    fn ladder(&self) -> Option<Arc<dyn WalletServices>> {
        self.posting.lock().unwrap().ladder.clone()
    }

    /// What the header service answers of the root of `txid`'s block.
    pub fn root_of(&self, txid: &str, root: Root) {
        self.says().roots.insert(txid.to_string(), root);
    }

    /// Whether every explorer and status source is down from here on.
    pub fn down(&self, down: bool) {
        self.says().down = down;
    }
}

fn down<T>() -> Result<T> {
    Err(bsv_wallet_toolbox_rs::Error::ServiceError(
        "connection refused".into(),
    ))
}

#[async_trait]
impl WalletServices for Net {
    async fn get_chain_tracker(&self) -> Result<&dyn ChainTracker> {
        Ok(self.roots.as_ref())
    }
    async fn get_height(&self) -> Result<u32> {
        self.heard("header", "height");
        self.mock.get_height().await
    }
    async fn get_header_for_height(&self, height: u32) -> Result<Vec<u8>> {
        self.heard("header", "by height");
        self.mock.get_header_for_height(height).await
    }
    async fn get_chain_tip_header(&self) -> Result<BlockHeader> {
        self.heard("header", "tip");
        self.mock.get_chain_tip_header().await
    }
    async fn hash_to_header(&self, hash: &str) -> Result<BlockHeader> {
        self.heard("header", "by hash");
        self.mock.hash_to_header(hash).await
    }
    async fn get_raw_tx(&self, txid: &str, _: bool) -> Result<GetRawTxResult> {
        self.heard("bytes", txid);
        let says = self.says();
        if says.down {
            return down();
        }
        let mined = says.mined.get(txid).map(|(raw, _)| raw);
        Ok(GetRawTxResult {
            name: "a source".into(),
            txid: txid.into(),
            raw_tx: mined.or_else(|| says.known.get(txid)).cloned(),
            error: None,
            could_not_look: false,
        })
    }
    async fn get_merkle_path(&self, txid: &str, _: bool) -> Result<GetMerklePathResult> {
        self.heard("path", txid);
        let says = self.says();
        if says.down {
            return down();
        }
        let height = says.mined.get(txid).map(|(_, height)| *height);
        let path = height.map(|height| path_at(txid, height).to_hex().unwrap());
        // Each of two sources answers that it holds no path.
        let absent = |name: &str| {
            HashMap::from([
                ("name".to_string(), serde_json::json!(name)),
                ("what".to_string(), serde_json::json!("getMerklePathNoData")),
            ])
        };
        let notes = match path {
            Some(_) => vec![],
            None => vec![absent("WhatsOnChain"), absent("Bitails")],
        };
        Ok(GetMerklePathResult {
            name: Some("a source".into()),
            merkle_path: path,
            // The store reads the height of the proof from it.
            header: height.map(|height| BlockHeader {
                hash: "cc".repeat(32),
                ..header(height, txid)
            }),
            error: None,
            notes,
        })
    }
    fn set_broadcast_memory(&self, memory: Arc<dyn BroadcastMemory>) {
        let mut posting = self.posting.lock().unwrap();
        if let Some(ladder) = &posting.ladder {
            ladder.set_broadcast_memory(memory.clone());
        }
        posting.memory = Some(memory);
    }
    fn post_instances(&self) -> Option<Vec<PostInstance>> {
        self.ladder()?.post_instances()
    }
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        if let Some(ladder) = self.ladder() {
            for txid in txids {
                self.heard("post", txid);
            }
            return ladder.post_beef(beef, txids).await;
        }
        let mut answers: Vec<PostBeefResult> = Vec::new();
        for txid in txids {
            self.heard("post", txid);
            let word = {
                let says = self.says();
                says.posts.get(txid).unwrap_or(&says.any_post).clone()
            };
            if let Word::DoubleSpendOf(other) = &word {
                answers.push(double_spend_post_beef_result("arc", txid, other));
                continue;
            }
            let (status, whole, holding) = match word {
                Word::Takes => ("success", "success", Holding::Holds),
                Word::Silent => ("error", "error", Holding::NotKnown),
                _ => ("465", "error", Holding::DoesNotHold),
            };
            answers.push(PostBeefResult {
                answers: Default::default(),
                name: "arc".into(),
                status: whole.into(),
                txid_results: vec![PostTxResultForTxid {
                    txid: txid.clone(),
                    status: status.into(),
                    double_spend: false,
                    orphan_mempool: false,
                    competing_txs: None,
                    data: None,
                    service_error: word == Word::Silent,
                    taken_by: match word {
                        Word::Takes => TakenBy::Node,
                        _ => TakenBy::Broadcaster,
                    },
                    holding,
                    block_hash: None,
                    block_height: None,
                    notes: vec![],
                }],
                error: None,
                notes: vec![],
            });
        }
        Ok(answers)
    }
    async fn get_utxo_status(
        &self,
        output: &str,
        format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
        next: bool,
    ) -> Result<GetUtxoStatusResult> {
        self.heard("utxo status", outpoint.unwrap_or("a script"));
        self.mock
            .get_utxo_status(output, format, outpoint, next)
            .await
    }
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        _: bool,
    ) -> Result<GetStatusForTxidsResult> {
        for txid in txids {
            self.heard("status", txid);
        }
        let says = self.says();
        if says.down {
            return down();
        }
        let read = |txid: &String| match txid {
            txid if says.mined.contains_key(txid) => TxStatusDetail::new(txid, "mined", Some(100)),
            txid if says.known.contains_key(txid) => TxStatusDetail::new(txid, "known", None),
            txid => TxStatusDetail::new(txid, "unknown", None),
        };
        Ok(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "every source".into(),
            status: "success".into(),
            error: None,
            results: txids.iter().map(read).collect(),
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
    async fn is_utxo(&self, txid: &str, vout: u32, _: &[u8]) -> UtxoVerdict {
        self.heard("is unspent", txid);
        let says = self.says();
        if says.down {
            return UtxoVerdict::Unknown;
        }
        let taken = |raw: &Vec<u8>| spends(raw, txid, vout);
        if says.mined.values().any(|(raw, _)| taken(raw)) {
            return UtxoVerdict::Spent;
        }
        match says.known.values().any(taken) {
            true => UtxoVerdict::SpentHint,
            false => UtxoVerdict::UnspentHint,
        }
    }
    async fn n_lock_time_is_final(&self, n_lock_time: u32) -> Result<bool> {
        self.mock.n_lock_time_is_final(n_lock_time).await
    }
    async fn n_lock_time_is_final_for_tx(&self, input: NLockTimeInput) -> Result<bool> {
        self.mock.n_lock_time_is_final_for_tx(input).await
    }
    async fn get_beef(&self, txid: &str, known: &[String]) -> Result<GetBeefResult> {
        self.heard("bundle", txid);
        self.mock.get_beef(txid, known).await
    }
}

// ---- the wallet and its payments

/// An output as the store keeps it: its txid and vout, whether it is spendable,
/// who spends it, and what the last re-check of it answered.
type OutputRow = (String, i64, bool, Option<i64>, Option<String>);

/// How a payment is made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Made {
    /// Made and not signed.
    Unsigned,
    /// Signed, and returned to its caller: `noSend`.
    NoSend,
    /// Signed and queued for the Monitor to post.
    Queued,
    /// Signed and posted in the call.
    Posted,
}

pub struct Scene {
    pub root: PrivateKey,
    pub store: StorageSqlx,
    pub w: Wallet<StorageSqlx, Net>,
    pub net: Net,
    /// The names of the transactions, by their txids and by their rows.
    names: Vec<(String, String)>,
    rows: BTreeMap<i64, String>,
    references: HashMap<String, String>,
    /// The coins paid to the wallet, in the order they came.
    coins: Vec<String>,
    passes: u32,
}

impl Scene {
    /// A wallet of one mined coin of [`WORTH`] for each of `coins`.
    pub async fn with(coins: &[&str]) -> Self {
        let root = PrivateKey::random();
        let store = StorageSqlx::in_memory().await.unwrap();
        store.migrate("coins back", &"1".repeat(64)).await.unwrap();
        store.make_available().await.unwrap();
        let net = Net::new();
        let w = Wallet::new(Some(root.clone()), store.clone(), net.clone());
        let w = w.await.unwrap();
        store.set_chain_tracker(net.roots.clone()).await;
        store.set_services(Arc::new(net.clone()));
        MonitorStorage::set_max_acceptable_proof_height(&store, TIP)
            .await
            .unwrap();
        net.mock.set_tip_header(header(TIP, &"ab".repeat(32)));
        let mut scene = Self {
            root,
            store,
            w,
            net,
            names: Vec::new(),
            rows: BTreeMap::new(),
            references: HashMap::new(),
            coins: Vec::new(),
            passes: 0,
        };
        for coin in coins {
            scene.coin(coin).await;
        }
        scene.forget_who_was_asked();
        scene
    }

    /// A coin of [`WORTH`] is paid to the wallet, mined.
    pub async fn coin(&mut self, name: &str) {
        let height = HEIGHT + u32::try_from(self.coins.len()).unwrap();
        let mut tx = Transaction::new();
        let source = format!("{height:064x}");
        let mut input = TransactionInput::new(source.parse().unwrap(), 0);
        input.unlocking_script = Some(anyone_unlock());
        tx.inputs_mut().push(input);
        let (output, lock) = self.to_us();
        tx.outputs_mut().push(TransactionOutput::new(WORTH, lock));
        self.coins.push(name.to_string());
        self.name(name, &tx.id());
        self.net
            .mock
            .set_header_for_height(header(height, &tx.id()));
        self.paid_to_us(name, &tx, height, output).await.unwrap();
    }

    /// A coin of [`WORTH`] that anyone may spend is kept by the wallet, mined.
    pub async fn open_coin(&mut self, name: &str) {
        let height = HEIGHT + 500;
        let mut tx = Transaction::new();
        let mut input = TransactionInput::new(format!("{height:064x}").parse().unwrap(), 0);
        input.unlocking_script = Some(anyone_unlock());
        tx.inputs_mut().push(input);
        let output = TransactionOutput::new(WORTH, anyone_lock());
        tx.outputs_mut().push(output);
        self.coins.push(name.to_string());
        self.name(name, &tx.id());
        let output = InternalizeOutput {
            output_index: 0,
            protocol: "basket insertion".into(),
            payment_remittance: None,
            insertion_remittance: Some(BasketInsertion {
                basket: KEPT.into(),
                custom_instructions: None,
                tags: None,
            }),
        };
        self.net
            .mock
            .set_header_for_height(header(height, &tx.id()));
        self.paid_to_us(name, &tx, height, output).await.unwrap();
        self.forget_who_was_asked();
    }

    /// The action `name`, posted, that names output 0 of `source`, one anyone
    /// may spend, among its inputs, and keeps an output of `satoshis` of the
    /// same lock.
    pub async fn act_on(
        &mut self,
        name: &str,
        source: &str,
        satoshis: u64,
    ) -> std::result::Result<(), String> {
        self.act_on_output(name, (source, 0), &[satoshis], Made::Posted)
            .await
    }

    /// [`Self::act_on`] of output `vout` of `source`, made as `made`, keeping
    /// an output for each of `satoshis`, in that order from output 0.
    pub async fn act_on_output(
        &mut self,
        name: &str,
        (source, vout): (&str, u32),
        satoshis: &[u64],
        made_as: Made,
    ) -> std::result::Result<(), String> {
        let kept = |satoshis: &u64| CreateActionOutput {
            locking_script: anyone_lock().to_binary(),
            satoshis: *satoshis,
            output_description: "a kept output".into(),
            basket: Some(KEPT.into()),
            custom_instructions: None,
            tags: None,
        };
        let args = CreateActionArgs {
            description: "an action".into(),
            input_beef: None,
            inputs: Some(vec![CreateActionInput {
                outpoint: Outpoint {
                    txid: self.txid(source).parse().unwrap(),
                    vout,
                },
                input_description: "the kept coin".into(),
                unlocking_script: None,
                unlocking_script_length: Some(1),
                sequence_number: None,
            }]),
            outputs: Some(satoshis.iter().map(kept).collect()),
            lock_time: None,
            version: None,
            labels: None,
            options: Some(CreateActionOptions {
                accept_delayed_broadcast: Some(made_as != Made::Posted),
                no_send: Some(made_as == Made::NoSend),
                randomize_outputs: Some(false),
                ..Default::default()
            }),
        };
        let made = self.w.create_action(args, APP).await;
        let made = made.map_err(|e| self.in_names(&e.to_string()))?;
        let spend = SignActionSpend {
            unlocking_script: vec![0],
            sequence_number: None,
        };
        let sign = SignActionArgs {
            spends: HashMap::from([(0, spend)]),
            reference: to_base64(&made.signable_transaction.unwrap().reference),
            options: None,
        };
        let reference = sign.reference.clone();
        self.references.insert(name.to_string(), reference);
        let signed = self.w.sign_action(sign, APP).await;
        let row = self.newest().await;
        self.rows.insert(row, name.to_string());
        let signed = signed.map_err(|e| self.in_names(&e.to_string()))?;
        self.name(name, &signed.txid.unwrap().to_string());
        Ok(())
    }

    /// A payment's output to the wallet: what the wallet is told of it, and
    /// its lock.
    fn to_us(&self) -> (InternalizeOutput, LockingScript) {
        let sender = PrivateKey::random().public_key();
        let (prefix, suffix) = ("cHJlZml4", "c3VmZml4");
        let key = derived_key(&self.root, &sender, prefix, suffix);
        let lock = LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap();
        (common::payment(0, prefix, suffix, &sender.to_hex()), lock)
    }

    /// `tx`, mined at `height`, given to the wallet with its proof.
    pub async fn paid_to_us(
        &mut self,
        name: &str,
        tx: &Transaction,
        height: u32,
        output: InternalizeOutput,
    ) -> bsv_rs::Result<()> {
        let mut beef = Beef::new();
        let bump = beef.merge_bump(path_at(&tx.id(), height));
        beef.merge_raw_tx(tx.to_binary(), Some(bump)).unwrap();
        self.given(name, &tx.id(), beef, output).await
    }

    /// `tx`, which spends the mined coin `over` and no block holds, given to
    /// the wallet.
    pub async fn unmined_to_us(
        &mut self,
        name: &str,
        tx: &Transaction,
        over: &str,
        output: InternalizeOutput,
    ) -> bsv_rs::Result<()> {
        let parent = self.txid(over);
        let held = "SELECT height FROM proven_txs WHERE txid = ?";
        let height: u32 = sqlx::query_scalar(held)
            .bind(&parent)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        let mut beef = Beef::new();
        let bump = beef.merge_bump(path_at(&parent, height));
        beef.merge_raw_tx(self.bytes(over).await, Some(bump))
            .unwrap();
        beef.merge_raw_tx(tx.to_binary(), None).unwrap();
        self.given(name, &tx.id(), beef, output).await
    }

    /// The transaction `txid` of `beef` given to the wallet.
    async fn given(
        &mut self,
        name: &str,
        txid: &str,
        mut beef: Beef,
        output: InternalizeOutput,
    ) -> bsv_rs::Result<()> {
        let args = InternalizeActionArgs {
            tx: beef.to_binary_atomic(txid.parse().unwrap()).unwrap(),
            outputs: vec![output],
            description: "a payment in".into(),
            labels: None,
            seek_permission: None,
        };
        let answer = self.w.internalize_action(args, APP).await.map(|_| ());
        let row = "SELECT transaction_id FROM transactions WHERE txid = ?";
        let row: Option<i64> = sqlx::query_scalar(row)
            .bind(txid)
            .fetch_optional(self.store.pool())
            .await
            .unwrap();
        if let Some(row) = row {
            self.rows.insert(row, name.to_string());
        }
        answer
    }

    pub fn name(&mut self, name: &str, txid: &str) {
        self.names.push((txid.to_string(), name.to_string()));
    }

    pub fn txid(&self, name: &str) -> String {
        let found = self.names.iter().find(|(_, held)| held == name);
        found
            .unwrap_or_else(|| panic!("no txid of {name}"))
            .0
            .clone()
    }

    pub fn in_names(&self, text: &str) -> String {
        let names = self.names.iter();
        names.fold(text.to_string(), |text, (txid, name)| {
            text.replace(txid, name)
        })
    }

    /// The change of `name` that nothing spends.
    async fn outputs_of(&self, name: &str) -> Vec<i64> {
        let row = self.rows.iter().find(|(_, held)| *held == name).unwrap().0;
        sqlx::query_scalar(
            "SELECT output_id FROM outputs WHERE transaction_id = ? AND change = 1 \
             AND spent_by IS NULL ORDER BY output_id",
        )
        .bind(row)
        .fetch_all(self.store.pool())
        .await
        .unwrap()
    }

    /// The payment `name` of `satoshis` that spends every one of `from`: coins
    /// by their names, and the change of a payment by the payment's.
    pub async fn try_pay(
        &mut self,
        name: &str,
        from: &[&str],
        satoshis: u64,
        made: Made,
    ) -> std::result::Result<(), String> {
        let mut spend = Vec::new();
        for source in from {
            let found = self.outputs_of(source).await;
            assert!(!found.is_empty(), "{source} has no free output");
            spend.extend(found);
        }
        let args = CreateActionArgs {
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
            labels: None,
            options: Some(CreateActionOptions {
                sign_and_process: Some(made != Made::Unsigned),
                no_send: Some(made == Made::NoSend),
                accept_delayed_broadcast: Some(made != Made::Posted),
                ..Default::default()
            }),
        };
        let before = self.newest().await;
        let answer = self.w.create_action_offering(args, APP, &spend, &spend);
        let answer = answer.await;
        let row = self.newest().await;
        if row == before {
            return answer
                .map(|_| ())
                .map_err(|e| self.in_names(&e.to_string()));
        }
        self.rows.insert(row, name.to_string());
        let (txid, reference): (Option<String>, String) =
            sqlx::query_as("SELECT txid, reference FROM transactions WHERE transaction_id = ?")
                .bind(row)
                .fetch_one(self.store.pool())
                .await
                .unwrap();
        self.references.insert(name.to_string(), reference);
        if let Some(txid) = txid {
            self.name(name, &txid);
        }
        answer
            .map(|_| ())
            .map_err(|e| self.in_names(&e.to_string()))
    }

    pub async fn pay(&mut self, name: &str, from: &[&str], satoshis: u64, made: Made) {
        let paid = self.try_pay(name, from, satoshis, made).await;
        paid.unwrap();
    }

    /// [`Self::pay`] of the change of `parent`, which waits (`nosend`, or not
    /// posted yet), and of `from`. No door of this version spends the change of
    /// a payment that waits, so the row of `parent` reads `unproven` while
    /// `name` is made and its own word again after.
    pub async fn pay_on_waiting(
        &mut self,
        name: &str,
        (parent, from): (&str, &[&str]),
        satoshis: u64,
        made: Made,
    ) {
        let txid = self.txid(parent);
        let word: String = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
            .bind(&txid)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        let set = "UPDATE transactions SET status = ? WHERE txid = ?";
        self.sql(set, &["unproven", &txid]).await;
        let sources: Vec<&str> = [&[parent][..], from].concat();
        self.pay(name, &sources, satoshis, made).await;
        self.sql(set, &[&word, &txid]).await;
    }

    /// `name`, which its caller kept, handed to be posted now (`sendWith`).
    pub async fn send(&self, name: &str) -> String {
        let args = CreateActionArgs {
            description: "a payment sent".into(),
            input_beef: None,
            inputs: None,
            outputs: None,
            lock_time: None,
            version: None,
            labels: None,
            options: Some(CreateActionOptions {
                accept_delayed_broadcast: Some(false),
                send_with: Some(vec![self.txid(name).parse().unwrap()]),
                ..Default::default()
            }),
        };
        match self.w.create_action(args, APP).await {
            Ok(sent) => {
                let sent = sent.send_with_results.unwrap_or_default();
                let sent: Vec<String> = sent.iter().map(|s| format!("{:?}", s.status)).collect();
                format!("sent: {}", sent.join(", "))
            }
            Err(e) => self.in_names(&e.to_string()),
        }
    }

    async fn newest(&self) -> i64 {
        sqlx::query_scalar("SELECT COALESCE(MAX(transaction_id), 0) FROM transactions")
            .fetch_one(self.store.pool())
            .await
            .unwrap()
    }

    /// A broadcaster's verdict that a host tells of `name`: a refusal, or a
    /// double spend; whether it ended anything.
    pub async fn host_says(&self, name: &str, double_spend: bool) -> bool {
        let txid = self.txid(name);
        let told = MonitorStorage::mark_transaction_rejected(&self.store, &txid, double_spend);
        told.await.unwrap()
    }

    /// A host retires `name`, which it takes for never delivered; the answer.
    pub async fn host_retires(&self, name: &str) -> String {
        let txid = self.txid(name);
        let done = self
            .store
            .retire_undeliverable_txid(&self.net, &txid, "invalid");
        match done.await {
            Ok(done) => format!("{:?}", done.unwrap()),
            Err(e) => self.in_names(&e.to_string()),
        }
    }

    /// `name` reads `failed` as an earlier version, which ended a payment on a
    /// word whoever held it, left it; this one does not.
    pub async fn an_earlier_version_ended(&self, name: &str) {
        let txid = self.txid(name);
        for statement in [
            "UPDATE transactions SET status = 'failed' WHERE txid = ?",
            "UPDATE outputs SET spendable = 0 WHERE txid = ?",
            "UPDATE proven_tx_reqs SET status = 'invalid' WHERE txid = ?",
        ] {
            self.sql(statement, &[&txid]).await;
        }
    }

    /// The store says nothing of a post that carried `name`, as an earlier
    /// version, which kept no record of posts, left it.
    pub async fn no_record_of_its_post(&self, name: &str) {
        let txid = self.txid(name);
        for statement in [
            "UPDATE proven_tx_reqs SET history = '{}' WHERE txid = ?",
            "DELETE FROM action_records WHERE txid = ?",
        ] {
            self.sql(statement, &[&txid]).await;
        }
    }

    /// What `abortAction` answers of the payment `name`.
    pub async fn abort(&self, name: &str) -> String {
        let reference = self.references[name].clone();
        let answer = self.w.abort_action(AbortActionArgs { reference }, APP);
        match answer.await {
            Ok(answer) => format!("aborted: {}", answer.aborted),
            Err(e) => self.in_names(&e.to_string()),
        }
    }

    /// What `signAction` answers of the action `name`.
    pub async fn sign(&self, name: &str) -> String {
        let args = SignActionArgs {
            spends: HashMap::new(),
            reference: self.references[name].clone(),
            options: None,
        };
        match self.w.sign_action(args, APP).await {
            Ok(_) => "signed".into(),
            Err(e) => self.in_names(&e.to_string()),
        }
    }

    /// The bytes the store holds of `name`.
    pub async fn bytes(&self, name: &str) -> Vec<u8> {
        sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
            .bind(self.txid(name))
            .fetch_one(self.store.pool())
            .await
            .unwrap()
    }

    /// The transaction `name`, a stranger's, that spends the coin `coin`.
    pub fn stranger(&mut self, name: &str, coin: &str) -> Transaction {
        let mut tx = Transaction::new();
        let source = self.txid(coin).parse().unwrap();
        let mut input = TransactionInput::new(source, 0);
        input.unlocking_script = Some(anyone_unlock());
        tx.inputs_mut().push(input);
        tx.outputs_mut()
            .push(TransactionOutput::new(777, other_lock()));
        self.name(name, &tx.id());
        tx
    }

    /// The transaction `name` that spends the coin `coin` and pays the wallet
    /// `satoshis`, and what the wallet is told of it.
    pub fn payment_in(
        &mut self,
        name: &str,
        coin: &str,
        satoshis: u64,
    ) -> (Transaction, InternalizeOutput) {
        let (told, lock) = self.to_us();
        let mut tx = Transaction::new();
        let mut input = TransactionInput::new(self.txid(coin).parse().unwrap(), 0);
        input.unlocking_script = Some(anyone_unlock());
        tx.inputs_mut().push(input);
        tx.outputs_mut()
            .push(TransactionOutput::new(satoshis, lock));
        self.name(name, &tx.id());
        (tx, told)
    }

    // ---- what the store is told

    /// A frame of the broadcaster's event stream of `name`.
    pub async fn event(&self, name: &str, word: &str, competing: &[&str]) {
        let competing: Vec<String> = competing.iter().map(|n| self.txid(n)).collect();
        let mut frame = serde_json::json!({ "txid": self.txid(name), "txStatus": word });
        if !competing.is_empty() {
            frame["competingTxs"] = serde_json::json!(competing);
        }
        let frame = serde_json::from_value(frame).unwrap();
        let fetch = AtomicBool::new(false);
        ArcadeEventsTask::apply_event(&self.store, &frame, &fetch)
            .await
            .unwrap();
    }

    /// The proof of the mined `name` pushed to the store; what it answered.
    pub async fn proof_pushed(&self, name: &str) -> String {
        let txid = self.txid(name);
        let height = self.net.says().mined[&txid].1;
        let path = path_at(&txid, height).to_binary().unwrap();
        let block = "cc".repeat(32);
        let stored = self.store.ingest_push_proof(&txid, &path, height, &block);
        let stored = format!("{:?}", stored.await.unwrap());
        stored
            .split(['{', '('])
            .take(2)
            .collect::<Vec<_>>()
            .join("(")
    }

    /// `tx`, which spends `coin`, is in the store as a store that checked no
    /// proof left it: its row, the coin spent by it, and its proof at `height`
    /// with no record that the root was checked.
    pub async fn stored_unchecked(
        &mut self,
        name: &str,
        tx: &Transaction,
        height: u32,
        coin: &str,
    ) {
        let (txid, raw) = (tx.id(), tx.to_binary());
        let row: i64 = sqlx::query_scalar(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
               version, lock_time, description, txid, raw_tx, created_at, updated_at) \
             SELECT user_id, 'unproven', 'unchecked', 0, 0, 1, 0, 'a payment in', ?1, ?2, \
               CURRENT_TIMESTAMP, CURRENT_TIMESTAMP FROM transactions LIMIT 1 \
             RETURNING transaction_id",
        )
        .bind(&txid)
        .bind(&raw)
        .fetch_one(self.store.writer())
        .await
        .unwrap();
        self.rows.insert(row, name.to_string());
        sqlx::query(
            "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
             VALUES (?1, ?2, 0, ?3, ?1, ?4, ?5)",
        )
        .bind(&txid)
        .bind(height)
        .bind("bb".repeat(32))
        .bind(path_at(&txid, height).to_binary().unwrap())
        .bind(&raw)
        .execute(self.store.writer())
        .await
        .unwrap();
        sqlx::query("UPDATE outputs SET spent_by = ?, spendable = 0 WHERE txid = ?")
            .bind(row)
            .bind(self.txid(coin))
            .execute(self.store.writer())
            .await
            .unwrap();
        self.store.index_inputs_again().await.unwrap();
    }

    pub async fn sql(&self, statement: &'static str, binds: &[&str]) {
        let bound = binds.iter().fold(sqlx::query(statement), |q, b| q.bind(*b));
        bound.execute(self.store.writer()).await.unwrap();
    }

    // ---- the clock and the Monitor

    /// `seconds` pass: every time the store keeps is that much older, in its
    /// columns and in the words kept as JSON.
    pub async fn time_passes(&self, seconds: i64) {
        let columns: Vec<(String, String)> = sqlx::query_as(
            "SELECT m.name, c.name FROM sqlite_master m, pragma_table_info(m.name) c \
             WHERE m.type = 'table' AND (c.name LIKE '%\\_at' ESCAPE '\\' \
               OR c.name IN ('history', 'details', 'text_value'))",
        )
        .fetch_all(self.store.pool())
        .await
        .unwrap();
        let mut write = self.store.write_tx().await.unwrap();
        for (table, column) in columns {
            if column.ends_with("_at") {
                let older = format!(
                    "UPDATE {table} SET {column} = CASE WHEN {column} LIKE '%T%' THEN \
                     strftime('%Y-%m-%dT%H:%M:%f', {column}, '-{seconds} seconds') || '+00:00' \
                     ELSE datetime({column}, '-{seconds} seconds') END \
                     WHERE {column} IS NOT NULL"
                );
                let older = sqlx::query(sqlx::AssertSqlSafe(older));
                older.execute(&mut *write).await.unwrap();
                continue;
            }
            let held = format!("SELECT rowid, {column} FROM {table} WHERE json_valid({column})");
            let held: Vec<(i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(held))
                .fetch_all(&mut *write)
                .await
                .unwrap();
            for (row, text) in held {
                let mut value: serde_json::Value = serde_json::from_str(&text).unwrap();
                older(&mut value, chrono::Duration::seconds(seconds));
                let set = format!("UPDATE {table} SET {column} = ? WHERE rowid = ?");
                let set = sqlx::query(sqlx::AssertSqlSafe(set));
                let set = set.bind(value.to_string()).bind(row);
                set.execute(&mut *write).await.unwrap();
            }
        }
        write.commit().await.unwrap();
    }

    async fn monitor(&self, options: MonitorOptions) {
        let store = Arc::new(self.store.clone());
        let monitor = Monitor::with_options(store, Arc::new(self.net.clone()), options);
        monitor.run_once().await.unwrap();
    }

    /// The Monitor's task that asks for proofs, alone, and now.
    pub async fn proof_task(&self) {
        let mut options = MonitorOptions::default();
        proofs_alone(&mut options);
        self.monitor(options).await;
    }

    /// Ten minutes pass and a block comes: every task of the Monitor runs
    /// once, the daily one where `daily`.
    async fn ten_minutes(&mut self, daily: bool) {
        self.time_passes(PASS_SECONDS).await;
        self.passes += 1;
        let tip = header(TIP + self.passes, &"ab".repeat(32));
        self.net.mock.set_tip_header(tip);
        let mut options = MonitorOptions::default();
        options.tasks.check_no_sends.enabled = daily;
        self.monitor(options).await;
    }

    /// The Monitor's next pass of each task but the daily one.
    pub async fn next_pass(&mut self) {
        self.ten_minutes(false).await;
    }

    /// The rest of a day of the Monitor, a pass every ten minutes; the daily
    /// task runs in the last.
    pub async fn the_day(&mut self) {
        for _ in 1..DAY {
            self.ten_minutes(false).await;
        }
        self.ten_minutes(true).await;
    }

    // ---- what is read

    /// Each call made since the last reading, by its kind and what it was of,
    /// and how often: of explorers `is unspent`, `bytes`, `path` and `status`,
    /// of the broadcaster `post`, and of the header service `root` (one block's
    /// root) and `header` (the tip and the blocks under it, of no payment).
    fn asked(&self) -> String {
        let mut counts: BTreeMap<String, usize> = BTreeMap::new();
        for (kind, of) in std::mem::take(&mut self.net.says().calls) {
            let call = match kind {
                "header" => kind.to_string(),
                _ => format!("{kind} {}", self.in_names(&of)),
            };
            *counts.entry(call).or_default() += 1;
        }
        let counts: Vec<String> = counts
            .into_iter()
            .map(|(call, times)| format!("{call} x{times}"))
            .collect();
        match counts.is_empty() {
            true => "nobody".into(),
            false => counts.join(", "),
        }
    }

    /// The next reading says who was asked from here on.
    pub fn forget_who_was_asked(&self) {
        self.net.says().calls.clear();
    }

    /// At `moment` the store reads as `expected`, line for line.
    pub async fn reads(&self, moment: &str, expected: &str) {
        let said = self.read().await;
        let expected: Vec<&str> = expected.trim().lines().map(str::trim).collect();
        assert_eq!(said, expected.join("\n"), "{moment}:\n{said}\n");
    }

    /// The next reading, for a test that holds a part of it.
    pub async fn reading(&self) -> String {
        self.read().await
    }

    /// Each coin (who holds it, and what its re-check last read), each payment
    /// (its row's word, its request's, its outputs), the balance, and who was
    /// asked since the last reading. An output is listed where it is free and
    /// not where it is not, but where the reading says so.
    async fn read(&self) -> String {
        let asked = self.asked();
        let mut listed: BTreeSet<(String, i64)> = BTreeSet::new();
        for basket in ["default", KEPT] {
            let args = serde_json::json!({ "basket": basket, "limit": 1000 });
            let args = serde_json::from_value(args).unwrap();
            let found = self.w.list_outputs(args, APP).await.unwrap().outputs;
            let found = found.iter().map(|o| &o.outpoint);
            listed.extend(found.map(|o| (o.txid.to_string(), i64::from(o.vout))));
        }
        let mut said = String::new();
        for (row, name) in &self.rows {
            let (word, request): (String, String) = sqlx::query_as(
                "SELECT t.status, COALESCE(r.status, 'no request') FROM transactions t \
                 LEFT JOIN proven_tx_reqs r ON r.txid = t.txid WHERE t.transaction_id = ?",
            )
            .bind(row)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
            let outputs: Vec<OutputRow> = sqlx::query_as(
                "SELECT COALESCE(o.txid, ''), o.vout, o.spendable, o.spent_by, \
                   (SELECT COALESCE(c.last_verdict, 'not asked') FROM locked_input_checks c \
                    WHERE c.output_id = o.output_id) \
                 FROM outputs o WHERE o.transaction_id = ? AND o.basket_id IS NOT NULL \
                 ORDER BY o.output_id",
            )
            .bind(row)
            .fetch_all(self.store.pool())
            .await
            .unwrap();
            let mut states: Vec<String> = Vec::new();
            for (txid, vout, spendable, by, check) in outputs {
                let mut state = match (spendable, by) {
                    (true, None) => "free".to_string(),
                    (false, None) => "closed".to_string(),
                    (open, Some(by)) => {
                        let by = self.rows.get(&by).map_or("another", String::as_str);
                        let open = if open { "open and " } else { "" };
                        format!("{open}held by {by}")
                    }
                };
                if let Some(check) = check {
                    write!(state, " ({check})").unwrap();
                }
                if listed.contains(&(txid, vout)) != (state == "free") {
                    state.push_str(if spendable {
                        ", not listed"
                    } else {
                        ", listed"
                    });
                }
                if !states.contains(&state) {
                    states.push(state);
                }
            }
            let states = match states.is_empty() {
                true => "none".to_string(),
                false => states.join(" and "),
            };
            match self.coins.contains(name) {
                true => writeln!(said, "{name}: {states}").unwrap(),
                false => writeln!(said, "{name} {word}/{request}, outputs {states}").unwrap(),
            }
        }
        let balance = self.w.balance().await.unwrap().total;
        writeln!(said, "balance {balance}").unwrap();
        write!(said, "asked: {asked}").unwrap();
        // What a reading asks is no part of the scene.
        self.forget_who_was_asked();
        said
    }
}

/// Every task but the one that asks for proofs is off.
fn proofs_alone(options: &mut MonitorOptions) {
    let tasks = &mut options.tasks;
    for task in [
        &mut tasks.arcade_events,
        &mut tasks.send_waiting,
        &mut tasks.fail_abandoned,
        &mut tasks.unfail,
        &mut tasks.clock,
        &mut tasks.new_header,
        &mut tasks.reorg,
        &mut tasks.check_no_sends,
        &mut tasks.review_status,
        &mut tasks.review_proven_txs,
        &mut tasks.purge,
        &mut tasks.compact_beef,
        &mut tasks.monitor_call_history,
        &mut tasks.sync_when_idle,
    ] {
        task.enabled = false;
    }
}

/// Every time in `value` is `by` older.
fn older(value: &mut serde_json::Value, by: chrono::Duration) {
    match value {
        serde_json::Value::String(s) => {
            if let Ok(at) = chrono::DateTime::parse_from_rfc3339(s) {
                *s = (at - by).to_rfc3339();
            }
        }
        serde_json::Value::Array(a) => a.iter_mut().for_each(|v| older(v, by)),
        serde_json::Value::Object(o) => o.values_mut().for_each(|v| older(v, by)),
        _ => {}
    }
}
