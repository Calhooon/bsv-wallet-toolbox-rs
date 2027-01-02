//! A store's answers, held to those of the version this one started from
//! (`24991002`).
//!
//! THE DOORS a signed transaction goes through: `createAction` that signs,
//! `createAction` then `signAction`, `internalizeAction` of the wallet's own
//! transaction, a host's word after a post, and a payment named in
//! `sendWith`. Each is driven where a proof request ALREADY STANDS for the
//! txid, in every word and with every shape of stored bytes, under every
//! option. What follows them, and what meets a state, is in
//! `one_user/histories.rs`.
//!
//! Of each act the test holds the answer or the error, the requests, every
//! row of every table that it made, changed or removed (those with no rowid
//! too), the calls made to the services by kind, and each post with what it
//! carried. Left out: the columns named `*_at`, all times, the times
//! within a history (each reads `<time>`), and the record of a post in a
//! request's history (#945, the `posts` key and the `submissionStarted`
//! note: `abort_post_record_tests.rs` holds it), and what an end and a
//! hand-over leave on record (#948, #1000, the columns [`ON_RECORD`] names:
//! `ended_record_tests.rs` and `recovery_records_fed_tests.rs` hold them). An
//! abort's mark names its outputs by their indexes; it is read here as the rows
//! it closed, which is what that version wrote.
//!
//! THE KEPT ANSWERS, `tests/fixtures/data/one_user_*.json`, are that
//! version's; those of an ancestor whose coin is lost are `a6f1547b`'s. Where
//! this one must differ, its own answer is kept beside them (`*_named.json`), and
//! the cell is of a row [`NAMED`] gives the reason of:
//!
//! - an abort ends the request whatever word it read, and the monitor's pass
//!   that ages out old actions leaves one that waits to be sent (#975);
//! - a request that reads `doubleSpend` keeps the word when its transaction or
//!   one it is built on ends, and the send-waiting pass ends a request that
//!   waits beside a transaction already `failed` (#944);
//! - a host's word for a txid the store holds no transaction of is refused;
//! - a signed transaction's inputs are its action's (`one_user/inputs.rs`).
//! - an abort of a transaction written as leaving for a broadcaster, with no
//!   answer on record, is refused (#945): the two cells of `one_user/inputs.rs`
//!   that abort after a plain send.
//! - an action is posted with the bytes of the transactions its caller knows,
//!   and each of them with no proof is on record as posted (#1025, #1033,
//!   #991); `signAction` answers what its own `returnTXIDOnly` asks (#1025);
//! - a payment the store holds, presented again with its checked proof, is
//!   proven by that call whatever its status (without its proof stored, where the proof gate defers it: that
//!   its root was checked is on record), and without its proof the status
//!   sources are asked about it while no node's word of it is on record;
//! - a received payment is taken on the word of a node, and on a broadcaster's
//!   receipt of its bytes it is held, and answered so;
//! - a received payment whose proof is taken back is counted or held on what
//!   else is known of it;
//! - a payment of the wallet's own whose checked proof is taken back keeps a
//!   node's word of it, that a block held it;
//! - the purge leaves the request of a failed payment that the unfail pass asks
//!   about (#1097);
//! - a proof taken back leaves the bytes of its transaction in `spenders`,
//!   where the store holds no other copy of them (#1000);
//! - a transaction whose rows hold another's bytes alone is not stored where a
//!   bundle is built: the services are asked for its own; one of whose rows
//!   holds its own is read from that row, a listing of actions among what
//!   reads it (#977);
//! - bytes the services give that do not hash to the txid asked for, as this
//!   file's do, are not written, and no proof of them is (#977);
//! - a transaction is posted by its own bytes, from whichever row holds them,
//!   and the rows are written over with them; where none does nothing of it is
//!   posted (#977);
//! - the end of a payment ends the words by which services had it, and leaves
//!   them while another row of its transaction stands (#1111);
//! - a received payment that has ended is left as it ended by a broadcaster's
//!   receipt or a success that names nobody, and a request that waits for a
//!   proof beside it is settled by the first proof pass (#992).
//!
//! A refusal is typed for the host; its text, which is held here, is as it
//! was. A second identity is no cell here (`one_wallet_tests.rs`).
//!
//! `UPDATE_ONE_USER=<folder>` writes the answers of the version under test
//! there, and those that differ from the kept ones: a change meant to move one
//! is read there first. The three whole sweeps (22,962 cells) are ignored tests
//! with a sample beside each, its size set by [`EVERY_DOOR`], [`EVERY_STATE`]
//! and [`EVERY_PAST`], that of the states with an ended transaction under every
//! act; `ONE_USER_PART=<i>/<n>` runs a part of a sweep.
//!
//! The rows no public call can make (a request in a chosen word with chosen
//! bytes) are written by SQL: every cell but those of the word `none` at the
//! two signing doors.

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;
#[path = "one_user/histories.rs"]
mod histories;
#[path = "one_user/inputs.rs"]
mod inputs;
#[path = "common/sendwith_seed.rs"]
mod seed;

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::beef_stream::ChainTip;
use bsv_rs::transaction::{Beef, ChainTracker, ChainTrackerError, MerklePath};
use bsv_rs::wallet::{
    BasketInsertion, CreateActionArgs, CreateActionOptions, CreateActionOutput,
    InternalizeActionArgs, InternalizeOutput, SignActionArgs, SignActionOptions, WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::{error_post_beef_result, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{
    BlockHeader, BroadcastStatus, FiatCurrency, GetBeefResult, GetMerklePathResult, GetRawTxResult,
    GetUtxoStatusOutputFormat, GetUtxoStatusResult, NLockTimeInput, PostBeefResult, TakenBy,
    UtxoVerdict, WalletServices,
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

/// What the services answer, set between the acts of a cell.
#[derive(Clone, Copy)]
struct Says {
    post: Post,
    /// A status source holds every transaction, or none does.
    holds: bool,
    /// A proof is found of every transaction, or of none.
    proof: bool,
    /// The headers hold the root of a proof at [`MINED_AT`].
    root: bool,
}

#[derive(Clone, Copy, Debug)]
enum Post {
    Taken,
    Down,
    Refused,
}

/// The height of every proof a cell adds, and the tip above it.
const MINED_AT: u32 = 850_000;
const TIP: u32 = 900_000;

/// The headers: every root stands but, while refuted, those at [`MINED_AT`].
struct Headers {
    says: Arc<Mutex<Says>>,
    tip: MockWalletServices,
}

impl Headers {
    fn new(says: &Arc<Mutex<Says>>) -> Self {
        Self {
            says: says.clone(),
            tip: MockWalletServices::builder().height(TIP).build(),
        }
    }
}

#[async_trait]
impl ChainTracker for Headers {
    async fn is_valid_root_for_height(
        &self,
        _root: &str,
        height: u32,
    ) -> std::result::Result<bool, ChainTrackerError> {
        Ok(height != MINED_AT || self.says.lock().unwrap().root)
    }
    async fn current_height(&self) -> std::result::Result<u32, ChainTrackerError> {
        Ok(TIP)
    }
    async fn mining_tip(&self) -> std::result::Result<Option<ChainTip>, ChainTrackerError> {
        let tracker = self.tip.get_chain_tracker().await.unwrap();
        tracker.mining_tip().await
    }
}

/// A broadcaster that keeps every post, a status source and a proof source;
/// every call is counted.
struct Net {
    inner: MockWalletServices,
    headers: Headers,
    says: Arc<Mutex<Says>>,
    posts: Posts,
    calls: Calls,
}

type Calls = Arc<Mutex<BTreeMap<&'static str, usize>>>;

impl Net {
    fn asked(&self, call: &'static str) -> Says {
        *self.calls.lock().unwrap().entry(call).or_default() += 1;
        *self.says.lock().unwrap()
    }
}

#[async_trait]
impl WalletServices for Net {
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        let post = (txids.to_vec(), beef.to_vec());
        self.posts.lock().unwrap().push(post);
        match self.asked("post").post {
            Post::Taken => Ok(on_its_bytes(self.inner.post_beef(beef, txids).await?)),
            Post::Down => Ok(vec![error_post_beef_result("down", "503 unavailable")]),
            Post::Refused => Ok(txids.iter().map(|txid| refusal(txid)).collect()),
        }
    }
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        _use_next: bool,
    ) -> Result<GetStatusForTxidsResult> {
        let holds = self.asked("status").holds;
        let status = if holds { "known" } else { "unknown" };
        let detail = |txid: &String| TxStatusDetail {
            txid: txid.clone(),
            status: status.to_string(),
            ..Default::default()
        };
        Ok(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "a-source".to_string(),
            status: "success".to_string(),
            error: None,
            results: txids.iter().map(detail).collect(),
        })
    }
    async fn get_broadcaster_statuses(&self, txid: &str) -> Vec<(String, BroadcastStatus)> {
        self.asked("broadcaster statuses");
        self.inner.get_broadcaster_statuses(txid).await
    }
    async fn get_chain_tracker(&self) -> Result<&dyn ChainTracker> {
        Ok(&self.headers)
    }
    async fn get_height(&self) -> Result<u32> {
        self.inner.get_height().await
    }
    async fn get_header_for_height(&self, height: u32) -> Result<Vec<u8>> {
        self.asked("header");
        self.inner.get_header_for_height(height).await
    }
    async fn hash_to_header(&self, hash: &str) -> Result<BlockHeader> {
        self.asked("header of a hash");
        self.inner.hash_to_header(hash).await
    }
    async fn get_raw_tx(&self, txid: &str, use_next: bool) -> Result<GetRawTxResult> {
        self.asked("bytes");
        self.inner.get_raw_tx(txid, use_next).await
    }
    async fn get_merkle_path(&self, txid: &str, _use_next: bool) -> Result<GetMerklePathResult> {
        let found = self.asked("proof").proof;
        Ok(GetMerklePathResult {
            name: Some("a-source".to_string()),
            merkle_path: found.then(|| hex::encode(mined(txid).to_binary().unwrap())),
            header: found.then(|| BlockHeader {
                version: 1,
                previous_hash: "00".repeat(32),
                merkle_root: txid.to_string(),
                time: 1_700_000_000,
                bits: 0,
                nonce: 0,
                hash: "ab".repeat(32),
                height: MINED_AT,
            }),
            error: None,
            notes: vec![],
        })
    }
    async fn get_utxo_status(
        &self,
        output: &str,
        format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
        use_next: bool,
    ) -> Result<GetUtxoStatusResult> {
        self.asked("coin status");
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
        self.asked("coin");
        self.inner.is_utxo(txid, vout, lock).await
    }
    async fn n_lock_time_is_final(&self, n_lock_time: u32) -> Result<bool> {
        self.inner.n_lock_time_is_final(n_lock_time).await
    }
    async fn n_lock_time_is_final_for_tx(&self, input: NLockTimeInput) -> Result<bool> {
        self.inner.n_lock_time_is_final_for_tx(input).await
    }
    async fn get_beef(&self, txid: &str, known_txids: &[String]) -> Result<GetBeefResult> {
        self.asked("bundle");
        self.inner.get_beef(txid, known_txids).await
    }
}

/// A block of one transaction, `txid`.
fn mined(txid: &str) -> MerklePath {
    MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(txid).unwrap(), MINED_AT)
}

/// `words` as a broadcaster gives them once it has the bytes: the word the
/// kept answers were taken on.
fn on_its_bytes(mut words: Vec<PostBeefResult>) -> Vec<PostBeefResult> {
    for entry in words.iter_mut().flat_map(|word| &mut word.txid_results) {
        entry.taken_by = TakenBy::Broadcaster;
    }
    words
}

/// A broadcaster's refusal of `txid`.
fn refusal(txid: &str) -> PostBeefResult {
    let mut refused = common::accepted(txid);
    refused.status = "error".to_string();
    refused.txid_results[0].status = "error".to_string();
    refused.txid_results[0].data = Some("465 fee too low".to_string());
    refused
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
    /// naming none (a status source holds it, or none does), a refusal.
    Taken,
    Bare,
    BareHeld,
    Refused,
    /// The request stands for a `noSend` payment that the call names in
    /// `sendWith`: beside a new action at each signing door, and alone.
    NamedCreate,
    NamedSign,
    NamedAlone,
}

const DOORS: [Door; 13] = [
    Door::Create,
    Door::Sign,
    Door::CreateAgain,
    Door::SignAgain,
    Door::Internalize,
    Door::InternalizeHeld,
    Door::Taken,
    Door::Bare,
    Door::BareHeld,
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
    /// A payment to the wallet that the store does not hold.
    strangers: Subject,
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
    says: Arc<Mutex<Says>>,
    posts: Posts,
    calls: Calls,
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
    let calls = Calls::default();
    let says = Arc::new(Mutex::new(Says {
        post: Post::Taken,
        holds,
        proof: false,
        root: true,
    }));
    let net = Net {
        inner: MockWalletServices::builder().post_beef_success().build(),
        headers: Headers::new(&says),
        says: says.clone(),
        posts: posts.clone(),
        calls: calls.clone(),
    };
    let wallet = Wallet::new(Some(root.clone()), store.clone(), net)
        .await
        .unwrap();
    Scene {
        store,
        wallet,
        says,
        posts,
        calls,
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
    // Older than the age at which a walk asks for a parent's proof, however
    // long the test has run.
    histories::later(&s, 1).await;
    let (source, strangers) = histories::a_strangers_payment();
    names.insert(source, "source".to_string());
    names.insert(strangers.txid.clone(), "payment".to_string());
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
        strangers,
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

    /// Every row of every table, by table and primary key, without its times;
    /// of a request its proof link alone, whose other columns have a line of
    /// their own.
    async fn rows(&self) -> Rows {
        let mut all = Rows::new();
        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM pragma_table_list WHERE schema = 'main' AND type = 'table' \
             AND name NOT LIKE 'sqlite_%'",
        )
        .fetch_all(self.store.writer())
        .await
        .unwrap();
        for table in tables {
            let columns: Vec<(String, i64)> =
                sqlx::query_as("SELECT name, pk FROM pragma_table_info(?) ORDER BY cid")
                    .bind(&table)
                    .fetch_all(self.store.writer())
                    .await
                    .unwrap();
            let requests = table == "proven_tx_reqs";
            let kept = columns.into_iter().filter(|(c, pk)| {
                !c.ends_with("_at") && (!requests || *pk > 0 || c == "proven_tx_id")
            });
            let kept: Vec<(String, i64)> = kept.collect();
            let quoted: Vec<String> = kept
                .iter()
                .map(|(c, _)| format!("quote(\"{c}\")"))
                .collect();
            let sql = format!("SELECT json_array({}) FROM \"{table}\"", quoted.join(", "));
            let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                .fetch_all(self.store.writer())
                .await
                .unwrap();
            let records = table == "action_records";
            for cells in rows {
                let cells: Vec<String> = serde_json::from_str(&cells).unwrap();
                let (key, row): (Vec<_>, Vec<_>) =
                    kept.iter().zip(cells).partition(|((_, pk), _)| *pk > 0);
                let key: Vec<String> = key.into_iter().map(|(_, cell)| cell).collect();
                let row = row.into_iter().map(|((c, _), cell)| (c.clone(), cell));
                let mut row: BTreeMap<String, String> = row.collect();
                if records {
                    row.retain(|column, _| !ON_RECORD.contains(&column.as_str()));
                    // Nothing else on record of it: that version had no row.
                    if row.iter().all(|(c, cell)| c == "txid" || cell == "NULL") {
                        continue;
                    }
                }
                all.insert((table.clone(), key.join(" ")), row);
            }
        }
        all
    }
}

/// The columns of `action_records` written since the version these answers are
/// held to: why a payment ended, and that its bytes were handed over.
const ON_RECORD: &[&str] = &[
    "bytes_returned",
    "ended",
    "ended_from",
    "end_cause",
    "end_detail",
    "ended_by_txid",
    "ended_height",
];

/// Rows by table and primary key, each its cells by column.
type Rows = BTreeMap<(String, String), BTreeMap<String, String>>;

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
        if !seeded.names.contains_key(&action.txid) {
            names.push((action.txid.clone(), "action".to_string()));
        }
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
        static DRAWN: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
            regex::Regex::new(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}").unwrap()
        });
        let text = TIME.replace_all(&text, "<time>");
        DRAWN.replace_all(&text, "<drawn>").into_owned()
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

/// `history` without the record of a post (#945) and of what each service said
/// (#1094), which the version these answers are held to did not keep: the
/// `posts` and `heard` keys and the `submissionStarted` note.
fn without_post_record(mut history: Value) -> Value {
    let Some(object) = history.as_object_mut() else {
        return history;
    };
    object.remove("posts");
    object.remove("heard");
    if let Some(Value::Array(notes)) = object.get_mut("notes") {
        let before = notes.len();
        notes.retain(|note| note["what"] != "submissionStarted");
        if notes.is_empty() && before > 0 {
            object.remove("notes");
        }
    }
    history
}

/// `history` with the abort's mark as the version these answers are held to
/// wrote it: the rows of the outputs it closed, in place of their indexes, and
/// neither who gave the payment up nor the action's reference.
async fn with_the_rows_closed(s: &Scene, mut history: Value) -> Value {
    let Some(mark) = history.get_mut("abort").and_then(Value::as_object_mut) else {
        return history;
    };
    let Some(outputs) = mark.remove("outputs") else {
        return history;
    };
    mark.remove("by");
    mark.remove("reference");
    let closed: Vec<i64> = sqlx::query_scalar(
        "SELECT output_id FROM outputs WHERE transaction_id = ? \
         AND vout IN (SELECT value FROM json_each(?)) ORDER BY output_id",
    )
    .bind(mark["transactionId"].as_i64())
    .bind(outputs.to_string())
    .fetch_all(s.store.writer())
    .await
    .unwrap();
    mark.insert("closed".to_string(), closed.into());
    history
}

/// Everything the call left.
async fn left(s: &Scene, names: &Names, before: &Rows, told: Told) -> String {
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
        let history = without_post_record(serde_json::from_str(&history).unwrap());
        let history = with_the_rows_closed(s, history).await;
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
    let cell = |cell: &str| {
        let blob = cell.strip_prefix("X'").and_then(|c| c.strip_suffix('\''));
        match blob {
            Some(blob) => names.bytes(Some(&hex::decode(blob).unwrap())),
            None => names.text(cell),
        }
    };
    let mut after = s.rows().await;
    // By their named keys: a txid is no order two actions share.
    let mut lines = Vec::new();
    for (at, old) in before {
        let Some(row) = after.remove(at) else {
            lines.push(format!("{} {}: gone", at.0, names.text(&at.1)));
            continue;
        };
        let moved = row
            .iter()
            .filter(|(column, now)| old.get(*column) != Some(now));
        let moved: Vec<String> = moved.map(|(c, now)| format!("{c} {}", cell(now))).collect();
        if !moved.is_empty() {
            lines.push(format!(
                "{} {}: {}",
                at.0,
                names.text(&at.1),
                moved.join(", ")
            ));
        }
    }
    for (at, row) in after {
        let set = row.iter().filter(|(_, now)| *now != "NULL");
        let set: Vec<String> = set.map(|(c, now)| format!("{c} {}", cell(now))).collect();
        lines.push(format!(
            "{} {}: new, {}",
            at.0,
            names.text(&at.1),
            set.join(", ")
        ));
    }
    lines.sort();
    for line in lines {
        write!(out, "\n{line}").unwrap();
    }
    write!(out, "\ncalls: {:?}", s.calls.lock().unwrap()).unwrap();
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
    s: &Scene,
    seeded: &Seeded,
    action: &Subject,
    (door, option, word, bytes): (Door, &str, &str, &str),
) -> String {
    let names = Names::new(seeded, action);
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
    s.calls.lock().unwrap().clear();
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
            let args = into_a_basket(&beef, txid);
            let taken = s.wallet.internalize_action(args, Some(ORIGIN)).await;
            Told::Said(format!("{taken:?}"))
        }
        Door::Taken | Door::Bare | Door::BareHeld | Door::Refused => {
            Told::Said(format!("{:?}", host_word(&s.store, txid, door).await))
        }
    };
    left(s, &names, &before, told).await
}

/// Output 0 of `txid`, which `beef` carries, into a basket of the wallet's.
fn into_a_basket(beef: &Beef, txid: &str) -> InternalizeActionArgs {
    let txid = bsv_rs::Txid::from_hex(txid).unwrap();
    InternalizeActionArgs {
        tx: beef.clone().to_binary_atomic(txid).unwrap(),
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
    }
}

/// The word a host has after a post of `txid`, by the door that says it.
async fn host_word(store: &StorageSqlx, txid: &str, door: Door) -> Result<()> {
    let success = BroadcastOutcome::Success;
    match door {
        Door::Taken => {
            let words = on_its_bytes(vec![common::accepted(txid)]);
            after_post(store, txid, &success, &words).await
        }
        Door::Refused => {
            let details = vec!["arc: a refusal".to_string()];
            let refused = BroadcastOutcome::InvalidTx { details };
            after_post(store, txid, &refused, &[]).await
        }
        _ => after_post(store, txid, &success, &[]).await,
    }
}

/// The host's call after a post, for the user whose transaction it is.
async fn after_post(
    store: &StorageSqlx,
    txid: &str,
    outcome: &BroadcastOutcome,
    words: &[PostBeefResult],
) -> Result<()> {
    if words.is_empty() {
        let call = store.update_transaction_status_after_broadcast(txid, outcome);
        return call.await;
    }
    store
        .update_transaction_status_after_post(txid, outcome, words, None)
        .await
}

/// The standing requests, in the order a row of the kept file has them.
fn requests() -> Vec<(&'static str, &'static str)> {
    let mut all = vec![("none", "whole")];
    all.extend(WORDS.iter().flat_map(|w| BYTES.iter().map(|b| (*w, *b))));
    all
}

/// By row of the kept file, by place in the row: what the acts of the cell
/// left, `None` where the file has no cell there.
type Outcomes = BTreeMap<String, Vec<Option<Vec<String>>>>;

/// The action of `option` as this version signs it with no request standing.
async fn signed(seeded: &Seeded, folder: &Path, door: Door, option: &str) -> Subject {
    let name = format!("{door:?}-{option}");
    let deferred = matches!(door, Door::Sign | Door::SignAgain | Door::NamedSign);
    let s = scene(seeded, folder, &name, false).await;
    let txid = match s.act(option, deferred, false, seeded).await {
        Told::Made { txid, .. } => txid,
        Told::Refused(e) | Told::Said(e) => panic!("{name}: no action: {e}"),
    };
    let action = subject(&s.store, &txid).await;
    s.end(folder, &name).await;
    action
}

impl Scene {
    async fn end(self, folder: &Path, name: &str) {
        self.store.pool().close().await;
        self.store.writer().close().await;
        for end in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(folder.join(format!("{name}{end}")));
        }
    }
}

/// Past four at once the stores wait on SQLite's one memory lock.
const AT_ONCE: usize = 4;

/// The size of the samples a default run reads, about ten seconds together:
/// one cell in so many of each sweep. None divides the length of a row of
/// cells, so a sample moves through the words and the bytes.
const EVERY_DOOR: usize = 13;
const EVERY_STATE: usize = 97;
const EVERY_PAST: usize = 127;

/// The cells of the doors, or every `sample`th of them.
async fn doors(sample: usize) -> Outcomes {
    let folder = tempfile::tempdir().unwrap();
    let seeded = Arc::new(seeded(folder.path()).await);
    let gate = Arc::new(tokio::sync::Semaphore::new(AT_ONCE));
    let mut set = tokio::task::JoinSet::new();
    let (part, of) = part();
    let mut turn = 0;
    for door in DOORS {
        for option in door.options() {
            let action = Arc::new(signed(&seeded, folder.path(), door, option).await);
            for (at, (word, bytes)) in requests().into_iter().enumerate() {
                turn += 1;
                if (turn - 1) % sample != 0 || (turn - 1) / sample % of != part {
                    continue;
                }
                let (seeded, action, gate) = (seeded.clone(), action.clone(), gate.clone());
                let folder = folder.path().to_path_buf();
                set.spawn(async move {
                    let _turn = gate.acquire_owned().await.unwrap();
                    let file = format!("{door:?}-{option}-{at}");
                    let holds = matches!(door, Door::InternalizeHeld | Door::BareHeld);
                    let s = scene(&seeded, &folder, &file, holds).await;
                    let out = cell(&s, &seeded, &action, (door, option, word, bytes)).await;
                    s.end(&folder, &file).await;
                    (format!("{door:?}, {option}"), at, vec![out])
                });
            }
        }
    }
    gathered(set).await
}

/// The histories of `which`, or every `sample`th of them and each that
/// [`histories::History::meets_an_end`].
async fn follow(which: Which, sample: usize) -> Outcomes {
    let folder = tempfile::tempdir().unwrap();
    let seeded = Arc::new(seeded(folder.path()).await);
    let all = match which {
        Which::States => histories::states(),
        Which::Past => {
            let doors = read(include_str!("fixtures/data/one_user_signing.json"));
            histories::past(&doors, &seeded, folder.path()).await
        }
    };
    let gate = Arc::new(tokio::sync::Semaphore::new(AT_ONCE));
    let mut set = tokio::task::JoinSet::new();
    let (part, of) = part();
    let turns = all.into_iter().enumerate();
    let turns = turns.filter(|(at, history)| at % sample == 0 || history.meets_an_end());
    for (at, history) in turns.skip(part).step_by(of) {
        let (seeded, gate) = (seeded.clone(), gate.clone());
        let folder = folder.path().to_path_buf();
        set.spawn(async move {
            let _turn = gate.acquire_owned().await.unwrap();
            let file = format!("history-{at}");
            let s = scene(&seeded, &folder, &file, false).await;
            let out = histories::played(&s, &seeded, &history).await;
            s.end(&folder, &file).await;
            (history.row, history.at, out)
        });
    }
    gathered(set).await
}

/// `ONE_USER_PART=<i>/<n>`: the part a process runs of the histories, from 0,
/// so that several run a sweep at once. All of them with none.
fn part() -> (usize, usize) {
    let part = std::env::var("ONE_USER_PART").unwrap_or_else(|_| "0/1".to_string());
    let (part, of) = part.split_once('/').expect("<i>/<n>");
    (part.parse().unwrap(), of.parse().unwrap())
}

#[derive(Clone, Copy)]
enum Which {
    States,
    Past,
}

async fn gathered(mut set: tokio::task::JoinSet<(String, usize, Vec<String>)>) -> Outcomes {
    let mut all = Outcomes::new();
    while let Some(done) = set.join_next().await {
        let (row, at, out) = done.unwrap();
        let row = all.entry(row).or_default();
        if row.len() <= at {
            row.resize(at + 1, None);
        }
        row[at] = Some(out);
    }
    all
}

/// Each of `all` once, by the place it is first met.
#[derive(Default)]
struct Pool<T: Ord>(BTreeMap<T, usize>, Vec<T>);

impl<T: Ord + Clone> Pool<T> {
    fn at(&mut self, one: T) -> usize {
        let next = self.1.len();
        *self.0.entry(one).or_insert_with_key(|one| {
            self.1.push(one.clone());
            next
        })
    }
}

/// A kept file: each line once; what an act left, once, by its lines; each
/// cell by what its acts left.
fn written(all: &Outcomes) -> String {
    let (mut lines, mut acts) = (Pool::default(), Pool::default());
    let mut rows = Vec::new();
    for (row, cells) in all {
        let mut act = |text: &String| {
            let text = text.lines().map(|line| lines.at(line.to_string()));
            acts.at(text.collect::<Vec<_>>())
        };
        let cells: Vec<Option<Vec<usize>>> = cells
            .iter()
            .map(|cell| Some(cell.as_ref()?.iter().map(&mut act).collect()))
            .collect();
        rows.push(format!(
            "{}:{}",
            serde_json::json!(row),
            serde_json::json!(cells)
        ));
    }
    let list = |all: Vec<Value>| {
        let all: Vec<String> = all.iter().map(Value::to_string).collect();
        all.join(",\n")
    };
    let lines = list(lines.1.into_iter().map(Value::from).collect());
    let acts = list(acts.1.into_iter().map(Value::from).collect());
    let rows = rows.join(",\n");
    format!("{{\"cells\":{{\n{rows}\n}},\"acts\":[\n{acts}\n],\"lines\":[\n{lines}\n]}}\n")
}

fn read(text: &str) -> Outcomes {
    #[derive(serde::Deserialize)]
    struct Kept {
        cells: BTreeMap<String, Vec<Option<Vec<usize>>>>,
        acts: Vec<Vec<usize>>,
        lines: Vec<String>,
    }
    let kept: Kept = serde_json::from_str(text).unwrap();
    let act = |at: &usize| {
        let lines: Vec<&str> = kept.acts[*at].iter().map(|at| &*kept.lines[*at]).collect();
        lines.join("\n")
    };
    let cell = |cell: &Option<Vec<usize>>| Some(cell.as_ref()?.iter().map(act).collect());
    let rows = kept.cells.iter();
    rows.map(|(row, cells)| (row.clone(), cells.iter().map(cell).collect()))
        .collect()
}

const KEEPS_THE_WORD: &str = "a request that reads doubleSpend keeps it when an ancestor ends; \
     a payment a broadcaster may hold, itself or through one built on it, is not ended";
const HELD: &str = "a payment a broadcaster may hold is not ended on its request's word";

/// The rows in which this version differs, each by the act that names it, and
/// why.
const NAMED: &[(&str, &str)] = &[
    (
        ": sent",
        "a post whose bundle carries whole a payment that has ended is refused its start; \
         a request that waits beside a transaction that has ended is ended",
    ),
    (
        "signed with its action's coins",
        "an abort is refused once the bytes were written as leaving",
    ),
    (
        ": reviewed",
        "a payment that waits to be sent is not aged out; one a broadcaster may hold is not \
         ended on its request's word",
    ),
    // Reviewed after the door's refusal, then the purge.
    ("refused: ", HELD),
    ("refused: ", KEPT_TO_ASK),
    ("both in other bytes everywhere: ", KEPT_TO_ASK),
    ("in other bytes everywhere: ", OWN_BYTES),
    ("in other bytes everywhere: ", POSTED),
    ("its request in other bytes: ", POSTED),
    ("its parent in other bytes: ", RIGHT_COPY),
    ("its request in other bytes: ", ASKED_FOR),
    (": announced", ASKED_FOR),
    ("given up: ", LISTED),
    ("one of its actions given up: ", WORDS_STAY),
    ("proven: ", LISTED),
    ("sent: ", LISTED),
    ("unfailed: ", LISTED),
    ("spends ", "a signed transaction's inputs are its action's"),
    (": given up", "an abort ends the request"),
    (": its parent given up", KEEPS_THE_WORD),
    (": its parent refused", KEEPS_THE_WORD),
    (": its parent retired", KEEPS_THE_WORD),
    ("its named payment given up: ", "an abort ends the request"),
    ("its ancestor's coin lost, then ", WORDS_END),
    (": a take", "the store holds no transaction of the txid"),
    (
        ": a bare success",
        "the store holds no transaction of the txid",
    ),
    (": a refusal", "the store holds no transaction of the txid"),
    (": a take", STAYS_ENDED),
    (": a bare success", STAYS_ENDED),
    (
        ": received proven",
        "a payment the store holds, presented again with its checked proof, is proven by that \
         call, whatever its status",
    ),
    (": received", NODE_WORD),
    (": its proof's block gone", PROOF_GONE),
    (": its proof's block gone", LAST_COPY),
    (": its proof refuted at the review", PROOF_GONE),
    (
        ": its proof refuted at the review",
        "a payment that reads unfail is completed by its checked proof as one that failed",
    ),
    (" proof found", NODE_WORD),
    (" proof found", SETTLED),
    ("NamedCreate, ", POSTED),
    ("NamedSign, ", POSTED),
    ("NamedAlone, ", POSTED),
    // Of a request whose bytes are empty, offered again by a pass.
    ("Internalize, ", POSTED),
    ("Refused, ", POSTED),
    ("Bare, ", POSTED),
    ("Create, knownTxids", WHOLE),
    ("CreateAgain, knownTxids", WHOLE),
    ("Sign, knownTxids", WHOLE),
    ("SignAgain, knownTxids", WHOLE),
    ("Sign, returnTXIDOnly", OWN_OPTION),
    ("SignAgain, returnTXIDOnly", OWN_OPTION),
];

const WORDS_END: &str = "the end of a payment ends the words by which services had it";
const WORDS_STAY: &str = "an abort writes no word while another row of the transaction stands";
const KEPT_TO_ASK: &str =
    "the purge leaves the request of a failed payment the unfail pass asks about";
const NODE_WORD: &str = "a received payment is taken on the word of a node";
const STAYS_ENDED: &str = "a received payment that has ended stays as it ended on a \
     broadcaster's receipt or a success that names nobody: the word is a note on its request";
const SETTLED: &str = "a request that waits for a proof beside a received payment that has \
     ended is settled by the first proof pass: no source has the payment, and the request ends";
const PROOF_GONE: &str =
    "a payment whose checked proof is taken back keeps that a block held it, a received one reads by it";
const LAST_COPY: &str =
    "the bytes of a transaction whose proof is taken back are kept where no other copy is";
const RIGHT_COPY: &str = "of the rows of a transaction the one whose bytes hash to its txid is \
     read, whatever another holds";
const OWN_BYTES: &str = "a transaction whose rows hold another's bytes alone is not stored: a \
     listing's bundle and a post's ask the services for its own";
const ASKED_FOR: &str = "bytes the services give that do not hash to the txid asked for are not \
     written";
const LISTED: &str = "an action whose request holds empty bytes is listed from its own row's";
const POSTED: &str =
    "a post sends its transaction's own bytes, from whichever row holds them, and \
     writes them over the others; with none it sends nothing of it";
const WHOLE: &str = "an action is posted whole and on record, whatever its caller knows";
const OWN_OPTION: &str = "signAction reads its own returnTXIDOnly";

/// `all` held to the kept file `name` and to the differences `named` keeps,
/// or written in the folder `UPDATE_ONE_USER` names.
fn held_to(name: &str, kept: &str, named: &str, all: &Outcomes) {
    let (kept, named) = (read(kept), read(named));
    let of = |file: &Outcomes, row: &str, at: usize| file.get(row)?.get(at)?.clone();
    let mut differ = Outcomes::new();
    let mut wrong = Vec::new();
    for (row, cells) in all {
        for (at, now) in cells.iter().enumerate() {
            let was = of(&kept, row, at);
            if now.is_none() || *now == was {
                continue;
            }
            let differs = differ.entry(row.clone()).or_default();
            differs.resize(at + 1, None);
            differs[at].clone_from(now);
            let has_a_reason = NAMED.iter().any(|(act, _)| row.contains(act));
            if !has_a_reason || *now != of(&named, row, at) {
                let text = |cell: &Option<Vec<String>>| cell.clone().unwrap_or_default().join("\n");
                let (was, now) = (text(&was), text(now));
                wrong.push(format!("{row}; {at}\n--- kept\n{was}\n--- now\n{now}"));
            }
        }
    }
    if let Ok(folder) = std::env::var("UPDATE_ONE_USER") {
        let folder = Path::new(&folder);
        std::fs::write(folder.join(format!("{name}.json")), written(all)).unwrap();
        let file = folder.join(format!("{name}_named.json"));
        std::fs::write(file, written(&differ)).unwrap();
        return;
    }
    let first = wrong.iter().take(5).cloned().collect::<Vec<_>>();
    assert!(
        wrong.is_empty(),
        "{} cells differ:\n{}",
        wrong.len(),
        first.join("\n\n")
    );
}

/// A file of `tests/fixtures/data`.
macro_rules! kept {
    ($name:literal) => {
        include_str!(concat!("fixtures/data/", $name, ".json"))
    };
}

fn held_to_states(all: &Outcomes) {
    let (kept, named) = (kept!("one_user_states"), kept!("one_user_states_named"));
    held_to("one_user_states", kept, named, all);
}

fn held_to_past(all: &Outcomes) {
    let (kept, named) = (kept!("one_user_past"), kept!("one_user_past_named"));
    held_to("one_user_past", kept, named, all);
}

fn held_to_doors(all: &Outcomes) {
    let (kept, named) = (kept!("one_user_signing"), kept!("one_user_signing_named"));
    held_to("one_user_signing", kept, named, all);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_of_one_user_answers_as_it_did_a_sample() {
    held_to_doors(&doors(EVERY_DOOR).await);
}

/// The whole of it: eighteen cells.
#[tokio::test(flavor = "multi_thread")]
async fn a_signed_transaction_and_the_coins_of_its_action() {
    let (kept, named) = (kept!("one_user_inputs"), kept!("one_user_inputs_named"));
    held_to("one_user_inputs", kept, named, &inputs::all().await);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_follows_a_state_a_sample() {
    held_to_states(&follow(Which::States, EVERY_STATE).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_follows_a_door_a_sample() {
    held_to_past(&follow(Which::Past, EVERY_PAST).await);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "minutes: the whole of what the sample beside it reads"]
async fn a_store_of_one_user_answers_as_it_did() {
    held_to_doors(&doors(1).await);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "minutes: the whole of what the sample beside it reads"]
async fn what_follows_a_state() {
    held_to_states(&follow(Which::States, 1).await);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "minutes: the whole of what the sample beside it reads"]
async fn what_follows_a_door() {
    held_to_past(&follow(Which::Past, 1).await);
}
