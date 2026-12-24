//! A store of one user, and the doors a signed transaction goes through:
//! `createAction` that signs, `createAction` then `signAction`,
//! `internalizeAction` of the wallet's own transaction, a host's word after a
//! post, and a payment named in `sendWith`. Each is driven where a proof
//! request ALREADY STANDS for the txid, in every word and with every shape of
//! stored bytes, under every option, and all that the call leaves is held to
//! what `tests/fixtures/data/one_user_signing.json` keeps: the answer or the
//! error, every row, the records of a post, and each post with what it
//! carried.
//!
//! The kept answers were taken from the version before the users of a txid
//! shared one request (`94cc7eb5`), and a store of one user answers them
//! still. `UPDATE_ONE_USER_SIGNING=<file>` writes the answers of the version
//! under test to that file: a change meant to move one is read there first.
//!
//! The rows no public call can make (a request in a chosen word with chosen
//! bytes) are written by SQL: every cell but those of the word `none` at the
//! two signing doors.

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/sendwith_seed.rs"]
mod seed;

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Beef, ChainTracker};
use bsv_rs::wallet::{
    BasketInsertion, CreateActionArgs, CreateActionOptions, CreateActionOutput,
    InternalizeActionArgs, InternalizeOutput, SignActionArgs, SignActionOptions, WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::{
    BlockHeader, BroadcastStatus, FiatCurrency, GetBeefResult, GetMerklePathResult, GetRawTxResult,
    GetUtxoStatusOutputFormat, GetUtxoStatusResult, NLockTimeInput, PostBeefResult, UtxoVerdict,
    WalletServices,
};
use bsv_wallet_toolbox_rs::storage::broadcast::BroadcastOutcome;
use bsv_wallet_toolbox_rs::storage::sqlx::StorageSqlxOptions;
use bsv_wallet_toolbox_rs::storage::{AuthId, StorageProcessActionArgs};
use bsv_wallet_toolbox_rs::{
    GetStatusForTxidsResult, Result, StorageSqlx, TxStatusDetail, Wallet, WalletStorageWriter,
};
use serde_json::Value;

const ORIGIN: &str = "test.local";
const EARLIER_BATCH: &str = "an-earlier-batch";

const WORDS: [&str; 8] = [
    "nosend",
    "unsent",
    "sending",
    "unmined",
    "callback",
    "invalid",
    "doubleSpend",
    "unknown",
];
const BYTES: [&str; 5] = [
    "whole",
    "no raw_tx",
    "no input_beef",
    "unreadable input_beef",
    "another ancestry",
];
const OPTIONS: [&str; 6] = [
    "plain",
    "noSend",
    "returnTXIDOnly",
    "acceptDelayedBroadcast",
    "sendWith",
    "knownTxids",
];

/// Each post: the txids asked, and the BEEF.
type Posts = Arc<Mutex<Vec<(Vec<String>, Vec<u8>)>>>;

/// A broadcaster that takes every post and keeps it; a status source that
/// holds every transaction, or none.
struct Net {
    inner: MockWalletServices,
    holds: bool,
    posts: Posts,
}

#[async_trait]
impl WalletServices for Net {
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        let post = (txids.to_vec(), beef.to_vec());
        self.posts.lock().unwrap().push(post);
        self.inner.post_beef(beef, txids).await
    }
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        _use_next: bool,
    ) -> Result<GetStatusForTxidsResult> {
        let status = if self.holds { "known" } else { "unknown" };
        let detail = |txid: &String| TxStatusDetail {
            txid: txid.clone(),
            status: status.to_string(),
            ..Default::default()
        };
        Ok(GetStatusForTxidsResult {
            name: "a-source".to_string(),
            status: "success".to_string(),
            error: None,
            results: txids.iter().map(detail).collect(),
        })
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

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Door {
    /// `createAction` that signs; the request stands for its txid.
    Create,
    /// `createAction`, then `signAction`.
    Sign,
    /// The same two, a row of the txid the user gave up beside.
    CreateAgain,
    SignAgain,
    /// `internalizeAction` of the action, made under the option; a status
    /// source holds it, or none does.
    Internalize,
    InternalizeHeld,
    /// A host's word after a post: success naming a broadcaster, success
    /// naming none, a refusal.
    Taken,
    Bare,
    Refused,
    /// The request stands for a `noSend` payment that the call names in
    /// `sendWith`: beside a new action at each signing door, and alone.
    NamedCreate,
    NamedSign,
    NamedAlone,
}

const DOORS: [Door; 12] = [
    Door::Create,
    Door::Sign,
    Door::CreateAgain,
    Door::SignAgain,
    Door::Internalize,
    Door::InternalizeHeld,
    Door::Taken,
    Door::Bare,
    Door::Refused,
    Door::NamedCreate,
    Door::NamedSign,
    Door::NamedAlone,
];

impl Door {
    fn options(self) -> Vec<&'static str> {
        let named = matches!(self, Self::NamedCreate | Self::NamedSign | Self::NamedAlone);
        let all = OPTIONS.into_iter();
        // A `noSend` beside a `sendWith` is refused before the store.
        all.filter(|o| !named || !matches!(*o, "noSend" | "sendWith"))
            .collect()
    }
}

/// The transactions every cell starts from, by the names the outcomes use.
struct Seeded {
    file: PathBuf,
    root: PrivateKey,
    names: BTreeMap<String, String>,
    parent: String,
    named: String,
    /// The input BEEF of an action of the wallet's that is no ancestor.
    elsewhere: Vec<u8>,
}

/// The signed transaction whose request stands, as a store without that
/// request leaves it.
#[derive(Clone, Default)]
struct Subject {
    txid: String,
    raw_tx: Vec<u8>,
    input_beef: Vec<u8>,
}

struct Scene {
    store: StorageSqlx,
    wallet: Wallet<StorageSqlx, Net>,
    posts: Posts,
}

async fn open(file: &str, root: &PrivateKey, draws: u8, holds: bool) -> Scene {
    let options = StorageSqlxOptions {
        rng_seed: Some([draws; 32]),
        ..Default::default()
    };
    let store = StorageSqlx::open_with_options(file, options).await.unwrap();
    let identity = root.public_key().to_hex();
    store.migrate("one-user", &identity).await.unwrap();
    store.make_available().await.unwrap();
    let posts = Arc::new(Mutex::new(Vec::new()));
    let net = Net {
        inner: MockWalletServices::builder().post_beef_success().build(),
        holds,
        posts: posts.clone(),
    };
    let wallet = Wallet::new(Some(root.clone()), store.clone(), net)
        .await
        .unwrap();
    Scene {
        store,
        wallet,
        posts,
    }
}

fn pay(option: &str, deferred: bool, seeded: Option<&Seeded>) -> CreateActionArgs {
    let txid = |t: &String| vec![bsv_rs::Txid::from_hex(t).unwrap()];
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
        labels: None,
        options: Some(CreateActionOptions {
            sign_and_process: Some(!deferred),
            accept_delayed_broadcast: Some(option == "acceptDelayedBroadcast"),
            no_send: Some(option == "noSend"),
            // Of a deferred action it is asked at `signAction`.
            return_txid_only: Some(option == "returnTXIDOnly" && !deferred),
            randomize_outputs: Some(false),
            known_txids: (option == "knownTxids").then(|| txid(&seeded.unwrap().parent)),
            send_with: (option == "sendWith").then(|| txid(&seeded.unwrap().named)),
            ..Default::default()
        }),
    }
}

/// A wallet's store with a posted `parent` whose change is the one coin an
/// action may pick, a posted transaction elsewhere, and a `noSend` payment.
async fn seeded(folder: &std::path::Path) -> Seeded {
    let root = PrivateKey::from_bytes(&[7; 32]).unwrap();
    let live = folder.join("live.db");
    let s = open(live.to_str().unwrap(), &root, 1, false).await;
    let identity = root.public_key().to_hex();
    let user = s.store.find_or_insert_user(&identity).await.unwrap().0;
    seed::seed_coins(&s.store, &root, user.user_id, 3, 9500).await;
    let run = |sql: &'static str, txid: String| {
        let store = s.store.clone();
        async move {
            let done = sqlx::query(sql).bind(txid).execute(store.writer()).await;
            done.unwrap();
        }
    };
    run(
        "UPDATE output_baskets SET number_of_desired_utxos = 1, \
         minimum_desired_utxo_value = 1000 WHERE ? <> ''",
        "one change output an action".to_string(),
    )
    .await;
    let mut names = BTreeMap::new();
    let coins: Vec<String> = sqlx::query_scalar("SELECT txid FROM transactions ORDER BY 1")
        .fetch_all(s.store.pool())
        .await
        .unwrap();
    for (at, coin) in coins.into_iter().enumerate() {
        names.insert(coin, format!("coin{at}"));
    }
    let mut made = Vec::new();
    for (name, option) in [
        ("parent", "acceptDelayedBroadcast"),
        ("elsewhere", "acceptDelayedBroadcast"),
        ("named", "noSend"),
    ] {
        let args = pay(option, false, None);
        let txid = s.wallet.create_action(args, Some(ORIGIN)).await.unwrap();
        let txid = txid.txid.unwrap().to_string();
        // The next action takes a proven coin, not this one's change.
        run(
            "UPDATE outputs SET spendable = 0 WHERE txid = ? AND change = 1",
            txid.clone(),
        )
        .await;
        if name != "named" {
            run(
                "UPDATE transactions SET status = 'unproven' WHERE txid = ?",
                txid.clone(),
            )
            .await;
            run(
                "UPDATE proven_tx_reqs SET status = 'unmined' WHERE txid = ?",
                txid.clone(),
            )
            .await;
        }
        names.insert(txid.clone(), name.to_string());
        made.push(txid);
    }
    run(
        "UPDATE outputs SET spendable = 1 WHERE txid = ? AND change = 1",
        made[0].clone(),
    )
    .await;
    let elsewhere = subject(&s.store, &made[1]).await;
    let mut beef = Beef::from_binary(&elsewhere.input_beef).unwrap();
    beef.merge_raw_tx(elsewhere.raw_tx, None).unwrap();
    let file = folder.join("seeded.db");
    sqlx::query("VACUUM INTO ?")
        .bind(file.to_str().unwrap())
        .execute(s.store.writer())
        .await
        .unwrap();
    Seeded {
        file,
        root,
        names,
        parent: made[0].clone(),
        named: made[2].clone(),
        elsewhere: beef.to_binary().unwrap(),
    }
}

async fn subject(store: &StorageSqlx, txid: &str) -> Subject {
    let (raw_tx, input_beef) =
        sqlx::query_as("SELECT raw_tx, input_beef FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_one(store.writer())
            .await
            .unwrap();
    Subject {
        txid: txid.to_string(),
        raw_tx,
        input_beef,
    }
}

impl Scene {
    /// The request of `of` in `word` with `bytes`, of an earlier call; none
    /// where `word` is `none`.
    async fn stand(&self, of: &Subject, word: &str, bytes: &str, seeded: &Seeded) {
        let run = sqlx::query("DELETE FROM proven_tx_reqs WHERE txid = ?").bind(&of.txid);
        run.execute(self.store.writer()).await.unwrap();
        if word == "none" {
            return;
        }
        let raw_tx = if bytes == "no raw_tx" {
            &[][..]
        } else {
            &of.raw_tx
        };
        let input_beef = match bytes {
            "no input_beef" => &[][..],
            "unreadable input_beef" => &[1, 2, 3],
            "another ancestry" => &seeded.elsewhere,
            _ => &of.input_beef,
        };
        sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, status, raw_tx, input_beef, attempts, batch, \
             notify, history) VALUES (?, ?, ?, ?, 3, ?, '{\"transactionIds\":[1]}', \
             '{\"kept\":\"from before\"}')",
        )
        .bind(&of.txid)
        .bind(word)
        .bind(raw_tx)
        .bind(input_beef)
        .bind(EARLIER_BATCH)
        .execute(self.store.writer())
        .await
        .unwrap();
    }

    /// A row of `of` that the user gave up.
    async fn given_up(&self, of: &Subject) {
        sqlx::query(
            "INSERT INTO transactions (user_id, txid, raw_tx, status, reference, is_outgoing, \
             satoshis, version, lock_time, description) \
             VALUES (1, ?, ?, 'failed', 'given-up', 1, -1000, 1, 0, 'given up')",
        )
        .bind(&of.txid)
        .bind(&of.raw_tx)
        .execute(self.store.writer())
        .await
        .unwrap();
    }

    /// The action of `option` through a signing door: its answer.
    async fn act(&self, option: &str, deferred: bool, with: bool, seeded: &Seeded) -> Told {
        let named = || Some(vec![bsv_rs::Txid::from_hex(&seeded.named).unwrap()]);
        let mut args = pay(option, deferred, Some(seeded));
        if with {
            args.options.as_mut().unwrap().send_with = named();
        }
        let made = match self.wallet.create_action(args, Some(ORIGIN)).await {
            Ok(made) => made,
            Err(e) => return Told::Refused(format!("{e:?}")),
        };
        if !deferred {
            return Told::Made {
                txid: made.txid.unwrap().to_string(),
                tx: made.tx,
                sent: format!("{:?}", made.send_with_results),
                rest: format!("change {:?}", made.no_send_change),
                beef: made.beef,
            };
        }
        let args = SignActionArgs {
            spends: HashMap::default(),
            reference: bsv_rs::primitives::to_base64(&made.signable_transaction.unwrap().reference),
            options: Some(SignActionOptions {
                accept_delayed_broadcast: Some(option == "acceptDelayedBroadcast"),
                return_txid_only: Some(option == "returnTXIDOnly"),
                no_send: Some(option == "noSend"),
                send_with: (with || option == "sendWith").then(named).flatten(),
            }),
        };
        match self.wallet.sign_action(args, Some(ORIGIN)).await {
            Ok(made) => Told::Made {
                txid: made.txid.unwrap().to_string(),
                tx: made.tx,
                sent: format!("{:?}", made.send_with_results),
                rest: String::new(),
                beef: None,
            },
            Err(e) => Told::Refused(format!("{e:?}")),
        }
    }

    /// Every row of every table but the two of the outcome's own lines, by
    /// table and row, without its times.
    async fn rows(&self) -> BTreeMap<(String, i64), BTreeMap<String, String>> {
        let mut all: BTreeMap<_, BTreeMap<_, _>> = BTreeMap::new();
        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM pragma_table_list WHERE schema = 'main' AND type = 'table' \
             AND NOT wr AND name NOT LIKE 'sqlite_%' AND name <> 'proven_tx_reqs'",
        )
        .fetch_all(self.store.writer())
        .await
        .unwrap();
        for table in tables {
            let columns: Vec<String> = sqlx::query_scalar("SELECT name FROM pragma_table_info(?)")
                .bind(&table)
                .fetch_all(self.store.writer())
                .await
                .unwrap();
            let columns: Vec<String> = columns
                .into_iter()
                .filter(|c| !c.ends_with("_at"))
                .collect();
            let quoted: Vec<String> = columns.iter().map(|c| format!("quote(\"{c}\")")).collect();
            let sql = format!(
                "SELECT rowid, json_array({}) FROM \"{table}\"",
                quoted.join(", ")
            );
            let rows: Vec<(i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
                .fetch_all(self.store.writer())
                .await
                .unwrap();
            for (id, cells) in rows {
                let cells: Vec<String> = serde_json::from_str(&cells).unwrap();
                let row = columns.iter().cloned().zip(cells).collect();
                all.insert((table.clone(), id), row);
            }
        }
        all
    }
}

enum Told {
    Refused(String),
    Said(String),
    Made {
        txid: String,
        tx: Option<Vec<u8>>,
        sent: String,
        rest: String,
        beef: Option<Vec<u8>>,
    },
}

/// Text with every txid by its name and every time and drawn batch out.
struct Names(Vec<(String, String)>);

impl Names {
    fn new(seeded: &Seeded, action: &Subject) -> Self {
        let mut names: Vec<_> = seeded.names.clone().into_iter().collect();
        names.push((action.txid.clone(), "action".to_string()));
        Self(names)
    }

    fn txid(&self, txid: &str) -> String {
        let name = self.0.iter().find(|(t, _)| t == txid);
        name.map_or_else(|| txid.to_string(), |(_, name)| name.clone())
    }

    fn text(&self, text: &str) -> String {
        let mut text = text.to_string();
        for (txid, name) in &self.0 {
            text = text.replace(txid, name);
        }
        static TIME: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
            regex::Regex::new(r"20\d\d-\d\d-\d\d[T ][0-9:.]+(Z|\+00:00)?").unwrap()
        });
        TIME.replace_all(&text, "<time>").into_owned()
    }

    /// Stored bytes by what they hold.
    fn bytes(&self, bytes: Option<&[u8]>) -> String {
        let Some(bytes) = bytes else {
            return "null".to_string();
        };
        if bytes.is_empty() {
            return "empty".to_string();
        }
        if bytes == [1, 2, 3] {
            return "unreadable".to_string();
        }
        if let Ok(beef) = Beef::from_binary(bytes) {
            return self.beef(&beef);
        }
        let mut hash = bsv_rs::primitives::sha256d(bytes);
        hash.reverse();
        self.txid(&hex::encode(hash))
    }

    /// Each transaction: `~` by its txid alone, `^` with a proof.
    fn beef(&self, beef: &Beef) -> String {
        let of = |tx: &bsv_rs::transaction::BeefTx| {
            let name = self.txid(&tx.txid().to_string());
            let alone = if tx.is_txid_only() { "~" } else { "" };
            let proven = if tx.bump_index().is_some() { "^" } else { "" };
            format!("{alone}{name}{proven}")
        };
        let txs: Vec<_> = beef.txs().iter().map(of).collect();
        format!("beef[{}]", txs.join(" "))
    }

    fn told(&self, told: Told) -> String {
        match told {
            Told::Refused(e) => format!("error {}", self.text(&e)),
            Told::Said(e) => self.text(&e),
            Told::Made {
                txid,
                tx,
                sent,
                rest,
                beef,
            } => format!(
                "txid {}, tx {}, beef {}, sent {} {}",
                self.txid(&txid),
                self.bytes(tx.as_deref()),
                self.bytes(beef.as_deref()),
                self.text(&sent),
                self.text(&rest)
            ),
        }
    }
}

type Request = (
    String,
    String,
    Vec<u8>,
    Option<Vec<u8>>,
    Option<String>,
    String,
    i64,
    String,
    bool,
);

/// Everything the call left.
async fn left(
    s: &Scene,
    names: &Names,
    before: &BTreeMap<(String, i64), BTreeMap<String, String>>,
    told: Told,
) -> String {
    let mut out = format!("answer: {}", names.told(told));
    let requests: Vec<Request> = sqlx::query_as(
        "SELECT txid, status, raw_tx, input_beef, batch, notify, attempts, history, notified \
         FROM proven_tx_reqs ORDER BY proven_tx_req_id",
    )
    .fetch_all(s.store.writer())
    .await
    .unwrap();
    let mut batches: Vec<String> = Vec::new();
    for (txid, word, raw_tx, input_beef, batch, notify, attempts, history, notified) in requests {
        let batch = match batch.as_deref() {
            None => "none".to_string(),
            Some(EARLIER_BATCH) => "the earlier".to_string(),
            Some(batch) => {
                let at = batches.iter().position(|b| b == batch).unwrap_or_else(|| {
                    batches.push(batch.to_string());
                    batches.len() - 1
                });
                format!("new {at}")
            }
        };
        let history: Value = serde_json::from_str(&history).unwrap();
        write!(
            out,
            "\nrequest {}: {word}, raw_tx {}, input_beef {}, batch {batch}, notify {notify}, \
             attempts {attempts}, notified {notified}, history {}",
            names.txid(&txid),
            names.bytes(Some(&raw_tx)),
            names.bytes(input_beef.as_deref()),
            names.text(&sorted(&history)),
        )
        .unwrap();
    }
    for ((table, id), row) in s.rows().await {
        let old = before.get(&(table.clone(), id));
        let moved: Vec<String> = row
            .iter()
            .filter(|(column, cell)| old.is_none_or(|old| old.get(*column) != Some(cell)))
            .filter(|(_, cell)| old.is_some() || *cell != "NULL")
            .map(|(column, cell)| {
                let blob = cell.strip_prefix("X'").and_then(|c| c.strip_suffix('\''));
                let cell = match blob {
                    Some(blob) => names.bytes(Some(&hex::decode(blob).unwrap())),
                    None => names.text(cell),
                };
                format!("{column} {cell}")
            })
            .collect();
        if !moved.is_empty() {
            write!(out, "\n{table} {id}: {}", moved.join(", ")).unwrap();
        }
    }
    for (txids, beef) in s.posts.lock().unwrap().iter() {
        let txids: Vec<_> = txids.iter().map(|t| names.txid(t)).collect();
        write!(
            out,
            "\npost of {}: {}",
            txids.join(" "),
            names.bytes(Some(beef))
        )
        .unwrap();
    }
    out
}

/// A JSON value with its keys in order.
fn sorted(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let map: BTreeMap<_, _> = map.iter().collect();
            let parts: Vec<_> = map
                .iter()
                .map(|(k, v)| format!("{k}: {}", sorted(v)))
                .collect();
            format!("{{{}}}", parts.join(", "))
        }
        Value::Array(list) => format!(
            "[{}]",
            list.iter().map(sorted).collect::<Vec<_>>().join(", ")
        ),
        other => other.to_string(),
    }
}

/// The store of `seeded` in a file of its own.
async fn scene(seeded: &Seeded, folder: &std::path::Path, name: &str, holds: bool) -> Scene {
    let file = folder.join(name);
    std::fs::copy(&seeded.file, &file).unwrap();
    open(file.to_str().unwrap(), &seeded.root, 2, holds).await
}

/// One cell: the door, the option, and the standing request's word and bytes.
async fn cell(
    s: Scene,
    seeded: &Seeded,
    action: &Subject,
    (door, option, word, bytes): (Door, &str, &str, &str),
) -> String {
    let names = Names::new(seeded, action);
    let auth = AuthId::with_user_id(seeded.root.public_key().to_hex(), 1);
    let deferred = matches!(door, Door::Sign | Door::SignAgain | Door::NamedSign);
    match door {
        Door::Create | Door::Sign => s.stand(action, word, bytes, seeded).await,
        Door::CreateAgain | Door::SignAgain => {
            s.given_up(action).await;
            s.stand(action, word, bytes, seeded).await;
        }
        Door::NamedCreate | Door::NamedSign | Door::NamedAlone => {
            let named = subject(&s.store, &seeded.named).await;
            s.stand(&named, word, bytes, seeded).await;
        }
        _ => {
            s.act(option, false, false, seeded).await;
            s.stand(action, word, bytes, seeded).await;
            s.posts.lock().unwrap().clear();
        }
    }
    let before = s.rows().await;
    let txid = &action.txid;
    let told = match door {
        Door::Create | Door::Sign | Door::CreateAgain | Door::SignAgain => {
            s.act(option, deferred, false, seeded).await
        }
        Door::NamedCreate | Door::NamedSign => s.act(option, deferred, true, seeded).await,
        Door::NamedAlone => {
            let args = StorageProcessActionArgs {
                is_new_tx: false,
                is_send_with: true,
                is_no_send: false,
                is_delayed: option == "acceptDelayedBroadcast",
                reference: None,
                txid: None,
                raw_tx: None,
                send_with: vec![seeded.named.clone()],
            };
            let sent = s.wallet.process_action(args, Some(ORIGIN)).await;
            Told::Said(match sent {
                Ok(sent) => format!("{:?}", sent.send_with_results),
                Err(e) => format!("error {e:?}"),
            })
        }
        Door::Internalize | Door::InternalizeHeld => {
            let mut beef = Beef::from_binary(&action.input_beef).unwrap();
            beef.merge_raw_tx(action.raw_tx.clone(), None).unwrap();
            let args = InternalizeActionArgs {
                tx: beef
                    .to_binary_atomic(bsv_rs::Txid::from_hex(txid).unwrap())
                    .unwrap(),
                outputs: vec![InternalizeOutput {
                    output_index: 0,
                    protocol: "basket insertion".to_string(),
                    payment_remittance: None,
                    insertion_remittance: Some(BasketInsertion {
                        basket: "received".to_string(),
                        custom_instructions: None,
                        tags: None,
                    }),
                }],
                description: "the wallet's own".to_string(),
                labels: None,
                seek_permission: None,
            };
            let taken = s.wallet.internalize_action(args, Some(ORIGIN)).await;
            Told::Said(format!("{taken:?}"))
        }
        Door::Taken => {
            let words = [common::accepted(txid)];
            let after = after_post(&s.store, &auth, txid, &BroadcastOutcome::Success, &words).await;
            Told::Said(format!("{after:?}"))
        }
        Door::Bare => {
            let after = after_post(&s.store, &auth, txid, &BroadcastOutcome::Success, &[]).await;
            Told::Said(format!("{after:?}"))
        }
        Door::Refused => {
            let details = vec!["arc: a refusal".to_string()];
            let outcome = BroadcastOutcome::InvalidTx { details };
            let after = after_post(&s.store, &auth, txid, &outcome, &[]).await;
            Told::Said(format!("{after:?}"))
        }
    };
    let out = left(&s, &names, &before, told).await;
    s.store.pool().close().await;
    s.store.writer().close().await;
    out
}

/// The host's call after a post, for the user whose transaction it is.
async fn after_post(
    store: &StorageSqlx,
    auth: &AuthId,
    txid: &str,
    outcome: &BroadcastOutcome,
    words: &[PostBeefResult],
) -> Result<()> {
    if words.is_empty() {
        let call = store.update_transaction_status_after_broadcast(auth, txid, outcome);
        return call.await;
    }
    store
        .update_transaction_status_after_post(auth, txid, outcome, words, None)
        .await
}

/// The standing requests, in the order a row of the kept file has them.
fn requests() -> Vec<(&'static str, &'static str)> {
    let mut all = vec![("none", "whole")];
    all.extend(WORDS.iter().flat_map(|w| BYTES.iter().map(|b| (*w, *b))));
    all
}

type Outcomes = BTreeMap<String, Vec<String>>;

async fn outcomes() -> Outcomes {
    let folder = tempfile::tempdir().unwrap();
    let seeded = Arc::new(seeded(folder.path()).await);
    // Past four at once the stores wait on SQLite's one memory lock.
    let gate = Arc::new(tokio::sync::Semaphore::new(4));
    let mut set = tokio::task::JoinSet::new();
    for door in DOORS {
        for option in door.options() {
            // The action as this version signs it with no request standing.
            let name = format!("{door:?}-{option}");
            let deferred = matches!(door, Door::Sign | Door::SignAgain | Door::NamedSign);
            let s = scene(&seeded, folder.path(), &name, false).await;
            let txid = match s.act(option, deferred, false, &seeded).await {
                Told::Made { txid, .. } => txid,
                Told::Refused(e) | Told::Said(e) => panic!("{name}: no action: {e}"),
            };
            let action = Arc::new(subject(&s.store, &txid).await);
            for (at, (word, bytes)) in requests().into_iter().enumerate() {
                let (seeded, action, gate) = (seeded.clone(), action.clone(), gate.clone());
                let (folder, name) = (folder.path().to_path_buf(), name.clone());
                set.spawn(async move {
                    let _turn = gate.acquire_owned().await.unwrap();
                    let file = format!("{name}-{at}");
                    let holds = door == Door::InternalizeHeld;
                    let s = scene(&seeded, &folder, &file, holds).await;
                    let out = cell(s, &seeded, &action, (door, option, word, bytes)).await;
                    for end in ["", "-wal", "-shm"] {
                        let _ = std::fs::remove_file(folder.join(format!("{file}{end}")));
                    }
                    (format!("{door:?}, {option}"), at, out)
                });
            }
        }
    }
    let mut all: BTreeMap<String, BTreeMap<usize, String>> = BTreeMap::new();
    while let Some(done) = set.join_next().await {
        let (row, at, out) = done.unwrap();
        all.entry(row).or_default().insert(at, out);
    }
    let rows = all.into_iter();
    rows.map(|(row, cells)| (row, cells.into_values().collect()))
        .collect()
}

/// The kept file: each outcome once, and for each door and option the
/// outcome of each standing request, in [`requests`]' order.
fn written(all: &Outcomes) -> String {
    let mut texts: Vec<&String> = Vec::new();
    let mut at: HashMap<&String, usize> = HashMap::new();
    let mut rows = Vec::new();
    for (row, cells) in all {
        let cells: Vec<usize> = cells
            .iter()
            .map(|text| {
                *at.entry(text).or_insert_with(|| {
                    texts.push(text);
                    texts.len() - 1
                })
            })
            .collect();
        rows.push(format!(
            "    {}: {}",
            serde_json::json!(row),
            serde_json::json!(cells)
        ));
    }
    let texts: Vec<String> = texts
        .iter()
        .map(|text| {
            let lines: Vec<&str> = text.lines().collect();
            let lines = serde_json::to_string_pretty(&lines).unwrap();
            format!("    {}", lines.replace('\n', "\n    "))
        })
        .collect();
    format!(
        "{{\n  \"cells\": {{\n{}\n  }},\n  \"outcomes\": [\n{}\n  ]\n}}\n",
        rows.join(",\n"),
        texts.join(",\n")
    )
}

fn read(text: &str) -> Outcomes {
    let kept: Value = serde_json::from_str(text).unwrap();
    let texts: Vec<Vec<String>> = serde_json::from_value(kept["outcomes"].clone()).unwrap();
    let cells: BTreeMap<String, Vec<usize>> =
        serde_json::from_value(kept["cells"].clone()).unwrap();
    let rows = cells.into_iter();
    rows.map(|(row, cells)| (row, cells.iter().map(|at| texts[*at].join("\n")).collect()))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_of_one_user_answers_as_it_did() {
    let all = outcomes().await;
    if let Ok(file) = std::env::var("UPDATE_ONE_USER_SIGNING") {
        std::fs::write(file, written(&all)).unwrap();
        return;
    }
    let kept = read(include_str!("fixtures/data/one_user_signing.json"));
    assert!(all.keys().eq(kept.keys()), "the doors and options");
    let mut differ = Vec::new();
    for (row, cells) in &all {
        for (at, (word, bytes)) in requests().into_iter().enumerate() {
            if cells[at] != kept[row][at] {
                differ.push(format!(
                    "{row}; {word}, {bytes}\n--- kept\n{}\n--- now\n{}",
                    kept[row][at], cells[at]
                ));
            }
        }
    }
    let first = differ.iter().take(5).cloned().collect::<Vec<_>>();
    assert!(
        differ.is_empty(),
        "{} cells differ:\n{}",
        differ.len(),
        first.join("\n\n")
    );
}
