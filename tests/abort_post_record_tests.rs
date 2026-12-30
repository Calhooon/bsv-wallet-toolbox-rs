//! `abortAction` beside the record of a post (#945): a payment whose bytes
//! were written as leaving is cancelled only where every broadcaster that
//! received them answered that it keeps nothing. Each row is a real wallet
//! over two scripted broadcasters, through the door that posts.

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/sendwith_seed.rs"]
mod seed;
#[path = "common/with_and_without.rs"]
mod with_and_without;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use with_and_without::{scenes, the_same_in_part};

use async_trait::async_trait;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{ChainTracker, ChainTrackerError};
use bsv_rs::wallet::{
    AbortActionArgs, CreateActionArgs, CreateActionOptions, CreateActionOutput, SignActionArgs,
    WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::{
    BlockHeader, BroadcastStatus, FiatCurrency, GetBeefResult, GetMerklePathResult, GetRawTxResult,
    GetUtxoStatusOutputFormat, GetUtxoStatusResult, Holding, NLockTimeInput, PostBeefResult,
    PostTxResultForTxid, UtxoVerdict, WalletServices,
};
use bsv_wallet_toolbox_rs::storage::{
    AuthId, MonitorStorage, PostRecord, StorageProcessActionArgs, WalletStorageReader,
};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use bsv_wallet_toolbox_rs::{
    GetStatusForTxidsResult, Result, StorageSqlx, TxStatusDetail, Wallet, WalletStorageWriter,
};

const ORIGIN: &str = "test.local";
const ARCADE: &str = "arcade";
const TAAL: &str = "taal";

/// What one broadcaster answers a post.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Word {
    /// It took the transaction.
    Takes,
    /// It holds it already.
    Known,
    /// A definitive refusal (465, fee too low).
    Refuses,
    /// A refusal that names no code: the bare `error`.
    BareError,
    /// A double spend with no definitive code.
    DoubleSpend,
    /// It holds the transaction without its parent.
    Orphan,
    /// It did not answer in time.
    TimedOut,
    /// 429.
    RateLimited,
    /// An entry for the transaction that is a fault of the service.
    Faults,
    /// An answer that names another transaction only.
    NamesAnother,
}

/// What a post is answered: each broadcaster's word, or the call's error.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Answer {
    Each(Word, Word),
    /// The first broadcaster alone is tried.
    Only(Word),
    CallErrs,
    /// The post never returns: the caller is cut off in it, as by a kill.
    Never,
}

fn entry(txid: &str, status: &str, data: &str) -> PostTxResultForTxid {
    PostTxResultForTxid {
        txid: txid.to_string(),
        status: status.to_string(),
        double_spend: false,
        competing_txs: None,
        data: Some(data.to_string()),
        orphan_mempool: false,
        service_error: false,
        taken_by: if status == "success" {
            bsv_wallet_toolbox_rs::services::TakenBy::Node
        } else {
            bsv_wallet_toolbox_rs::services::TakenBy::Broadcaster
        },
        holding: match status {
            "success" => Holding::Holds,
            "465" => Holding::DoesNotHold,
            _ => Holding::NotKnown,
        },
        block_hash: None,
        block_height: None,
        notes: vec![],
    }
}

fn word(name: &str, word: Word, txids: &[String]) -> PostBeefResult {
    let each = |make: &dyn Fn(&str) -> PostTxResultForTxid| txids.iter().map(|t| make(t)).collect();
    let (status, error, txid_results): (&str, Option<&str>, Vec<_>) = match word {
        Word::Takes => ("success", None, each(&|t| entry(t, "success", "taken"))),
        Word::Known => (
            "success",
            None,
            each(&|t| entry(t, "success", "Already known")),
        ),
        Word::Refuses => ("error", None, each(&|t| entry(t, "465", "Fee too low"))),
        Word::BareError => ("error", None, each(&|t| entry(t, "error", "refused"))),
        Word::DoubleSpend => (
            "error",
            None,
            each(&|t| PostTxResultForTxid {
                double_spend: true,
                taken_by: bsv_wallet_toolbox_rs::services::TakenBy::Broadcaster,
                holding: Holding::Holds,
                ..entry(t, "error", "DOUBLE_SPEND_ATTEMPTED")
            }),
        ),
        Word::Orphan => (
            "error",
            None,
            each(&|t| PostTxResultForTxid {
                orphan_mempool: true,
                taken_by: bsv_wallet_toolbox_rs::services::TakenBy::Broadcaster,
                holding: Holding::Holds,
                ..entry(t, "error", "SEEN_IN_ORPHAN_MEMPOOL")
            }),
        ),
        Word::TimedOut => ("error", Some("timed out"), vec![]),
        Word::RateLimited => ("error", Some("429 Too Many Requests"), vec![]),
        Word::Faults => (
            "error",
            None,
            each(&|t| PostTxResultForTxid {
                service_error: true,
                taken_by: bsv_wallet_toolbox_rs::services::TakenBy::Broadcaster,
                holding: Holding::NotKnown,
                ..entry(t, "error", "the service failed")
            }),
        ),
        Word::NamesAnother => (
            "error",
            None,
            vec![entry(&"ab".repeat(32), "465", "Fee too low")],
        ),
    };
    PostBeefResult {
        answers: Default::default(),
        name: name.to_string(),
        status: status.to_string(),
        txid_results,
        error: error.map(str::to_string),
        notes: vec![],
    }
}

/// Two broadcasters that answer as they are told, and status sources that
/// know no transaction.
struct Net {
    inner: MockWalletServices,
    answer: Arc<Mutex<Answer>>,
    script: Script,
    /// Transactions every answer names beside those the post is of.
    named_too: Arc<Mutex<Vec<String>>>,
    calls: Arc<AtomicUsize>,
}

/// One scripted post: it is answered `answer` once `gate` is opened.
struct Step {
    gate: Arc<Semaphore>,
    answer: Answer,
}

/// The posts scripted ahead, taken in the order the posts are made.
type Script = Arc<Mutex<VecDeque<Step>>>;

#[async_trait]
impl WalletServices for Net {
    async fn post_beef(&self, _beef: &[u8], posted: &[String]) -> Result<Vec<PostBeefResult>> {
        self.calls.fetch_add(1, SeqCst);
        let step = self.script.lock().unwrap().pop_front();
        let answer = match step {
            Some(step) => {
                step.gate.acquire().await.unwrap().forget();
                step.answer
            }
            None => *self.answer.lock().unwrap(),
        };
        let mut txids = posted.to_vec();
        let named_too = self.named_too.lock().unwrap().clone();
        txids.extend(named_too.into_iter().filter(|t| !posted.contains(t)));
        let txids = &txids[..];
        match answer {
            Answer::CallErrs => Err(bsv_wallet_toolbox_rs::Error::NetworkError(
                "connection reset".to_string(),
            )),
            Answer::Each(a, b) => Ok(vec![word(ARCADE, a, txids), word(TAAL, b, txids)]),
            Answer::Only(a) => Ok(vec![word(ARCADE, a, txids)]),
            Answer::Never => std::future::pending().await,
        }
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
            heard: Vec::new(),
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

struct Scene {
    root: PrivateKey,
    auth: AuthId,
    store: StorageSqlx,
    wallet: Wallet<StorageSqlx, Net>,
    answer: Arc<Mutex<Answer>>,
    script: Script,
    named_too: Arc<Mutex<Vec<String>>>,
    calls: Arc<AtomicUsize>,
    answers: with_and_without::Answers,
}

/// A wallet with three proven coins of its own, one an action.
async fn scene() -> Scene {
    let store = StorageSqlx::in_memory().await.unwrap();
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    store.migrate("abort", &identity).await.unwrap();
    store.make_available().await.unwrap();
    with_and_without::on(store.writer()).await;
    let answer = Arc::new(Mutex::new(Answer::Each(Word::Takes, Word::Takes)));
    let script = Script::default();
    let named_too = Arc::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let services = Net {
        inner: MockWalletServices::builder()
            .broadcaster_statuses(vec![("arc".to_string(), BroadcastStatus::Unknown)])
            .build(),
        answer: answer.clone(),
        script: script.clone(),
        named_too: Arc::clone(&named_too),
        calls: calls.clone(),
    };
    let wallet = Wallet::new(Some(root.clone()), store.clone(), services)
        .await
        .unwrap();
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    seed::seed_coins(&store, &root, user.user_id, 3, 9500).await;
    sqlx::query(
        "UPDATE output_baskets SET number_of_desired_utxos = 1, minimum_desired_utxo_value = 1000",
    )
    .execute(store.writer())
    .await
    .unwrap();
    Scene {
        answers: with_and_without::answers(),
        root,
        auth: AuthId::with_user_id(&identity, user.user_id),
        store,
        wallet,
        answer,
        script,
        named_too,
        calls,
    }
}

/// How an action is asked for.
#[derive(Clone, Copy, Default)]
struct Ask {
    deferred: bool,
    delayed: bool,
    no_send: bool,
}

const NOW: Ask = Ask {
    deferred: false,
    delayed: false,
    no_send: false,
};
const QUEUED: Ask = Ask {
    delayed: true,
    ..NOW
};
const KEPT: Ask = Ask {
    no_send: true,
    ..NOW
};

fn pay(ask: Ask, with: &[String]) -> CreateActionArgs {
    let read = |t: &String| bsv_rs::Txid::from_hex(t).unwrap();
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
            sign_and_process: Some(!ask.deferred),
            accept_delayed_broadcast: Some(ask.delayed),
            no_send: Some(ask.no_send),
            randomize_outputs: Some(false),
            send_with: (!with.is_empty()).then(|| with.iter().map(read).collect()),
            ..Default::default()
        }),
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

impl Scene {
    fn answers(&self, answer: Answer) {
        *self.answer.lock().unwrap() = answer;
    }

    /// The newest action the wallet made, whatever its door answered.
    async fn newest(&self) -> String {
        sqlx::query_scalar(
            "SELECT txid FROM transactions WHERE is_outgoing = 1 AND txid IS NOT NULL \
             ORDER BY transaction_id DESC LIMIT 1",
        )
        .fetch_one(self.store.pool())
        .await
        .unwrap()
    }

    async fn create(&self, ask: Ask, with: &[String]) -> String {
        // A post nobody took is the door's review answer, not a failure.
        let _ = self
            .wallet
            .create_action(pay(ask, with), Some(ORIGIN))
            .await;
        self.newest().await
    }

    /// `createAction` without its signature, then `signAction`.
    async fn sign(&self) -> String {
        let ask = Ask {
            deferred: true,
            ..NOW
        };
        let made = self
            .wallet
            .create_action(pay(ask, &[]), Some(ORIGIN))
            .await
            .unwrap();
        let args = SignActionArgs {
            spends: std::collections::HashMap::default(),
            reference: bsv_rs::primitives::to_base64(&made.signable_transaction.unwrap().reference),
            options: None,
        };
        let _ = self.wallet.sign_action(args, Some(ORIGIN)).await;
        self.newest().await
    }

    /// The Monitor's send-waiting pass, every request and its last post a
    /// day old.
    async fn send_waiting(&self) {
        let then = chrono::Utc::now() - chrono::Duration::days(1);
        sqlx::query("UPDATE proven_tx_reqs SET created_at = ?1")
            .bind(then)
            .execute(self.store.writer())
            .await
            .unwrap();
        let waiting: Vec<String> = sqlx::query_scalar("SELECT txid FROM proven_tx_reqs")
            .fetch_all(self.store.pool())
            .await
            .unwrap();
        for txid in &waiting {
            offer_clock::last_post_at(&self.store, txid, then).await;
        }
        let pass = self.store.send_waiting_transactions(Duration::from_secs(1));
        // A post that never returns is cut off, as a kill cuts it.
        if let Ok(passed) = tokio::time::timeout(Duration::from_secs(3), pass).await {
            passed.unwrap();
        }
    }

    /// Each broadcaster on record for `txid`: its name, its answer (none,
    /// silent) and whether that keeps nothing.
    async fn words(&self, txid: &str) -> Vec<(String, Option<String>, bool)> {
        let answers = self.record(txid).await.answers.into_iter();
        answers
            .map(|a| (a.broadcaster, a.answer, a.keeps_nothing))
            .collect()
    }

    /// A `noSend` payment built on the change of `parent`, itself `noSend`.
    async fn kept_child_of(&self, parent: &str) -> String {
        self.child_of(parent, KEPT, "nosend").await
    }

    /// A payment asked as `ask`, built on the change of `parent`, whose row
    /// reads `word` once the child is made. (The offering call builds only
    /// on a payment a broadcaster took: the parent's row reads `unproven`
    /// while the child is made.)
    async fn child_of(&self, parent: &str, ask: Ask, word: &'static str) -> String {
        let (args, id) = self.spending_change_of(parent, ask).await;
        self.reads(parent, "unproven").await;
        let _ = self
            .wallet
            .create_action_offering(args, Some(ORIGIN), &[id], &[id])
            .await;
        self.reads(parent, word).await;
        let child = self.newest().await;
        assert_ne!(child, parent);
        let spends: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM outputs o JOIN transactions t \
             ON t.transaction_id = o.spent_by WHERE o.txid = ? AND t.txid = ?)",
        )
        .bind(parent)
        .bind(&child)
        .fetch_one(self.store.pool())
        .await
        .unwrap();
        assert!(spends, "the child spends its parent's change");
        child
    }

    /// The arguments of a payment asked as `ask` that spends the change of
    /// `parent`, and that change's id.
    async fn spending_change_of(&self, parent: &str, ask: Ask) -> (CreateActionArgs, i64) {
        let (id, vout): (i64, u32) = sqlx::query_as(
            "SELECT output_id, vout FROM outputs WHERE txid = ? AND change = 1 LIMIT 1",
        )
        .bind(parent)
        .fetch_one(self.store.pool())
        .await
        .unwrap();
        let mut args = pay(ask, &[]);
        if ask.no_send {
            let change =
                bsv_rs::wallet::Outpoint::from_string(&format!("{parent}.{vout}")).unwrap();
            args.options.as_mut().unwrap().no_send_change = Some(vec![change]);
        }
        (args, id)
    }

    /// The row of `txid` reads `word`.
    async fn reads(&self, txid: &str, word: &str) {
        sqlx::query("UPDATE transactions SET status = ? WHERE txid = ?")
            .bind(word)
            .bind(txid)
            .execute(self.store.writer())
            .await
            .unwrap();
    }

    /// What the row of `txid` reads.
    async fn status(&self, txid: &str) -> String {
        sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ? OR reference = ?")
            .bind(txid)
            .bind(txid)
            .fetch_one(self.store.pool())
            .await
            .unwrap()
    }

    /// The coins `txid` spends.
    async fn coins_of(&self, txid: &str) -> Vec<i64> {
        sqlx::query_scalar(
            "SELECT output_id FROM outputs WHERE spent_by = \
             (SELECT transaction_id FROM transactions WHERE txid = ?) ORDER BY output_id",
        )
        .bind(txid)
        .fetch_all(self.store.pool())
        .await
        .unwrap()
    }

    /// `abortAction` of `txid`: its answer, and whether its coins are offered.
    async fn abort(&self, txid: &str) -> (&'static str, bool) {
        let coins = self.coins_of(txid).await;
        assert!(!coins.is_empty(), "it holds a coin");
        let args = AbortActionArgs {
            reference: txid.to_string(),
        };
        let answer = self.wallet.abort_action(args, Some(ORIGIN)).await;
        self.answers.heard(&answer);
        let answer = match answer {
            Ok(done) if done.aborted => "aborted",
            Ok(_) => "left",
            Err(bsv_rs::Error::AbortAccepted(_)) => "refused",
            Err(other) => panic!("not the typed refusal: {other}"),
        };
        (answer, self.free(&coins).await)
    }

    /// The store's own `abortAction` of `txid`, which waits for no call of
    /// the wallet's (the wallet's holds its spend lock while `signAction`
    /// posts): its answer, and whether its coins are offered.
    async fn abort_at_the_store(&self, txid: &str) -> (&'static str, bool) {
        let coins = self.coins_of(txid).await;
        assert!(!coins.is_empty(), "it holds a coin");
        self.abort_holding(txid, &coins).await
    }

    /// The same of a payment that held `coins` when it was made; `ended`
    /// for one an earlier abort ended.
    async fn abort_holding(&self, txid: &str, coins: &[i64]) -> (&'static str, bool) {
        use bsv_wallet_toolbox_rs::Error::SdkError;
        let args = AbortActionArgs {
            reference: txid.to_string(),
        };
        let answer = self.store.abort_action(&self.auth, args).await;
        self.answers.heard(&answer);
        let answer = match answer {
            Ok(done) if done.aborted => "aborted",
            Ok(_) => "left",
            Err(SdkError(bsv_rs::Error::AbortAccepted(_))) => "refused",
            Err(_) => "ended",
        };
        (answer, self.free(coins).await)
    }

    /// Whether every one of `coins` is offered.
    async fn free(&self, coins: &[i64]) -> bool {
        let mut free = true;
        for coin in coins {
            let open: bool = sqlx::query_scalar(
                "SELECT spendable = 1 AND spent_by IS NULL FROM outputs WHERE output_id = ?",
            )
            .bind(coin)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
            free &= open;
        }
        free
    }

    /// What a version from before the record leaves of a post: no record.
    async fn as_an_older_version_left_it(&self, txid: &str) {
        sqlx::query("DELETE FROM action_records WHERE txid = ?")
            .bind(txid)
            .execute(self.store.writer())
            .await
            .unwrap();
        let history: String =
            sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_one(self.store.pool())
                .await
                .unwrap();
        let mut history: serde_json::Value = serde_json::from_str(&history).unwrap();
        if let Some(object) = history.as_object_mut() {
            object.remove("posts");
            if let Some(notes) = object.get_mut("notes").and_then(|n| n.as_array_mut()) {
                notes.retain(|n| n["what"] != "submissionStarted");
            }
        }
        sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE txid = ?")
            .bind(history.to_string())
            .bind(txid)
            .execute(self.store.writer())
            .await
            .unwrap();
    }

    async fn record(&self, of: &str) -> PostRecord {
        self.store.post_record(&self.auth, of).await.unwrap()
    }
}

const TAKEN: Answer = Answer::Each(Word::Takes, Word::Takes);
const REFUSED: Answer = Answer::Each(Word::Refuses, Word::Refuses);
const LOST: Answer = Answer::Each(Word::TimedOut, Word::TimedOut);
const ONE_SILENT: Answer = Answer::Each(Word::Refuses, Word::TimedOut);

/// The states a post can leave a payment in.
#[derive(Clone, Copy, Debug)]
enum State {
    NeverPosted,
    Posted(Answer),
    Signed(Answer),
    NoSend,
    SentWith(Answer),
    SentWithBesideAnAction(Answer),
    ByTheMonitor(Answer),
    ByAnOlderVersion(Answer),
}

async fn payment(s: &Scene, state: State) -> String {
    match state {
        State::NeverPosted => s.create(QUEUED, &[]).await,
        State::NoSend => s.create(KEPT, &[]).await,
        State::Posted(answer) => {
            s.answers(answer);
            s.create(NOW, &[]).await
        }
        State::Signed(answer) => {
            s.answers(answer);
            s.sign().await
        }
        State::SentWith(answer) => {
            let kept = s.create(KEPT, &[]).await;
            s.answers(answer);
            let _ = s
                .wallet
                .process_action(send_alone(&kept), Some(ORIGIN))
                .await;
            kept
        }
        State::SentWithBesideAnAction(answer) => {
            let kept = s.create(KEPT, &[]).await;
            s.answers(answer);
            s.create(NOW, std::slice::from_ref(&kept)).await;
            kept
        }
        State::ByTheMonitor(answer) => {
            let queued = s.create(QUEUED, &[]).await;
            s.answers(answer);
            s.send_waiting().await;
            queued
        }
        State::ByAnOlderVersion(answer) => {
            s.answers(answer);
            let txid = s.create(NOW, &[]).await;
            s.as_an_older_version_left_it(&txid).await;
            txid
        }
    }
}

/// THE TABLE: what `abortAction` answers each state, and whether it frees the
/// payment's coins.
#[tokio::test]
async fn the_abort_by_what_the_post_left() {
    use State::*;
    let table = [
        ("never posted (queued)", NeverPosted, "aborted", true),
        ("a noSend action", NoSend, "aborted", true),
        ("posted, taken", Posted(TAKEN), "refused", false),
        ("posted, refused by both", Posted(REFUSED), "aborted", true),
        ("posted, the answer lost", Posted(LOST), "refused", false),
        (
            "posted, the call erred",
            Posted(Answer::CallErrs),
            "refused",
            false,
        ),
        (
            "posted, one refuses, one silent",
            Posted(ONE_SILENT),
            "refused",
            false,
        ),
        (
            "signAction's post, the answer lost",
            Signed(LOST),
            "refused",
            false,
        ),
        (
            "signAction's post, refused by both",
            Signed(REFUSED),
            "aborted",
            true,
        ),
        (
            "sent by a sendWith, the answer lost",
            SentWith(LOST),
            "refused",
            false,
        ),
        (
            "sent by a sendWith, refused by both",
            SentWith(REFUSED),
            "aborted",
            true,
        ),
        (
            "sent by a sendWith, taken",
            SentWith(TAKEN),
            "refused",
            false,
        ),
        (
            "sent by a sendWith beside an action, the answer lost",
            SentWithBesideAnAction(LOST),
            "refused",
            false,
        ),
        (
            "sent by a sendWith beside an action, refused by both",
            SentWithBesideAnAction(REFUSED),
            "aborted",
            true,
        ),
        (
            "posted by the Monitor, the answer lost",
            ByTheMonitor(LOST),
            "refused",
            false,
        ),
        (
            "posted by the Monitor, refused by both",
            ByTheMonitor(REFUSED),
            "aborted",
            true,
        ),
        (
            "posted by the Monitor, taken",
            ByTheMonitor(TAKEN),
            "refused",
            false,
        ),
        (
            "an older version's post, no record, no take",
            ByAnOlderVersion(LOST),
            "aborted",
            true,
        ),
        (
            "an older version's post, no record, taken",
            ByAnOlderVersion(TAKEN),
            "refused",
            false,
        ),
    ];
    let mut wrong = Vec::new();
    for (name, state, answer, frees) in table {
        let s = scene().await;
        let txid = payment(&s, state).await;
        let got = s.abort(&txid).await;
        println!("ROW {name} | {} | frees: {}", got.0, got.1);
        if got != (answer, frees) {
            wrong.push(name);
        }
    }
    assert!(wrong.is_empty(), "not as the rule says: {wrong:?}");
}

/// WHICH ANSWERS MEAN "KEEPS NOTHING": a definitive refusal that names the
/// transaction, and no other. Each word here is one broadcaster's, the other
/// refusing definitively.
#[tokio::test]
async fn only_a_definitive_refusal_keeps_nothing() {
    for (other, cancelled) in [
        (Word::Refuses, true),
        (Word::BareError, false),
        (Word::DoubleSpend, false),
        (Word::Orphan, false),
        (Word::TimedOut, false),
        (Word::RateLimited, false),
        (Word::NamesAnother, false),
        (Word::Known, false),
        (Word::Takes, false),
    ] {
        let s = scene().await;
        let txid = payment(&s, State::Posted(Answer::Each(Word::Refuses, other))).await;
        let (answer, frees) = s.abort(&txid).await;
        assert_eq!(
            (answer == "aborted", frees),
            (cancelled, cancelled),
            "{other:?}"
        );
    }
}

/// A broadcaster that was silent and refuses the next post keeps nothing.
#[tokio::test]
async fn a_later_refusal_replaces_a_broadcasters_silence() {
    let s = scene().await;
    let txid = payment(&s, State::ByTheMonitor(ONE_SILENT)).await;
    assert_eq!(s.abort(&txid).await, ("refused", false));
    s.answers(REFUSED);
    s.send_waiting().await;
    assert_eq!(s.abort(&txid).await, ("aborted", true));
}

/// RED (a): a post that ended with an error and no words, by each door,
/// then an offer every broadcaster refuses: the abort is granted and the
/// coins are free.
#[tokio::test]
async fn a_post_with_no_words_is_settled_by_the_next_posts_words() {
    for state in [
        State::Posted(Answer::CallErrs),
        State::Signed(Answer::CallErrs),
        State::SentWith(Answer::CallErrs),
        State::ByTheMonitor(Answer::CallErrs),
    ] {
        let s = scene().await;
        let txid = payment(&s, state).await;
        assert_eq!(s.abort(&txid).await, ("refused", false), "{state:?}");
        s.answers(REFUSED);
        s.send_waiting().await;
        assert_eq!(s.abort(&txid).await, ("aborted", true), "{state:?}");
    }
}

/// RED (b): a parent and its child sent together beside a new action, all
/// refused by every broadcaster: the child's abort, then the parent's, are
/// granted.
#[tokio::test]
async fn a_parent_and_child_sent_together_and_refused_are_aborted() {
    let s = scene().await;
    let parent = s.create(KEPT, &[]).await;
    let child = s.kept_child_of(&parent).await;
    s.answers(REFUSED);
    let action = s.create(NOW, &[parent.clone(), child.clone()]).await;
    for txid in [&parent, &child, &action] {
        let refused = (Some("465".to_string()), true);
        assert_eq!(
            s.words(txid).await,
            [
                (ARCADE.to_string(), refused.0.clone(), refused.1),
                (TAAL.to_string(), refused.0, refused.1)
            ],
            "each broadcaster's word, for every transaction of the post"
        );
        assert!(!s.record(txid).await.unanswered);
    }
    assert_eq!(s.abort(&child).await, ("aborted", true));
    assert_eq!(s.abort(&parent).await, ("aborted", true));
}

/// A payment whose bytes left again inside the bundle of one built on it is
/// refused though both broadcasters refused its own post: the words of the
/// later post have no entry for it, so both are silent about it. RED (c):
/// its own next offer, refused by both, settles it. (The door builds only on
/// a payment a broadcaster took; the row is turned `unproven` and back by
/// hand, as a version from before the held word left one.)
#[tokio::test]
async fn a_payment_carried_by_anothers_post_waits_for_its_own_offer() {
    let s = scene().await;
    let parent = payment(&s, State::Posted(REFUSED)).await;
    assert!(!s.record(&parent).await.may_have_left());
    let change: i64 =
        sqlx::query_scalar("SELECT output_id FROM outputs WHERE txid = ? AND change = 1 LIMIT 1")
            .bind(&parent)
            .fetch_one(s.store.pool())
            .await
            .unwrap();
    let word = |word: &'static str| {
        sqlx::query("UPDATE transactions SET status = ? WHERE txid = ?")
            .bind(word)
            .bind(&parent)
            .execute(s.store.writer())
    };
    word("unproven").await.unwrap();
    let _ = s
        .wallet
        .create_action_offering(pay(NOW, &[]), Some(ORIGIN), &[change], &[change])
        .await;
    let child = s.newest().await;
    assert_ne!(child, parent, "the payment built on it");
    word("sending").await.unwrap();
    let silent = [
        (ARCADE.to_string(), None, false),
        (TAAL.to_string(), None, false),
    ];
    assert_eq!(s.words(&parent).await, silent);
    assert!(s.record(&parent).await.unanswered);
    let args = AbortActionArgs {
        reference: parent.clone(),
    };
    let refused = s.wallet.abort_action(args, Some(ORIGIN)).await;
    s.answers.heard(&refused);
    assert!(matches!(refused, Err(bsv_rs::Error::AbortAccepted(_))));

    // The child, refused by both, is aborted; the parent is then offered
    // alone and both refuse it.
    assert_eq!(s.abort(&child).await, ("aborted", true));
    s.send_waiting().await;
    assert_eq!(s.abort(&parent).await, ("aborted", true));
}

/// RED (d): a post's start is written and its words never are (the process
/// is cut off in the post). Refused while it is so; granted once the next
/// offer is refused by every broadcaster.
#[tokio::test]
async fn a_post_cut_off_is_open_until_the_next_posts_words() {
    let s = scene().await;
    let txid = payment(&s, State::ByTheMonitor(Answer::Never)).await;
    let record = s.record(&txid).await;
    assert!(record.written_as_leaving && record.unanswered && record.answers.is_empty());
    assert_eq!(s.abort(&txid).await, ("refused", false));
    s.answers(REFUSED);
    s.send_waiting().await;
    assert_eq!(s.abort(&txid).await, ("aborted", true));
}

/// `in_flight` is a post out NOW (#1021), apart from `unanswered`: true from
/// the first post's start until the last one's words, and false after a post
/// that was cut off, which only a later post settles.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_post_in_flight_now_reads_apart_from_one_not_answered() {
    let s = Arc::new(scene().await);
    let flight = two_in_flight(&s, Door::Create, Door::Pass, [REFUSED, REFUSED]).await;
    let txid = flight.txid;
    let state = |record: PostRecord| (record.in_flight, record.unanswered);
    let [older, newer] = flight.posts;
    assert_eq!(state(s.record(&txid).await), (true, true), "both out");
    reports(&older.0, older.1).await;
    assert_eq!(state(s.record(&txid).await), (true, true), "one out");
    reports(&newer.0, newer.1).await;
    // Neither was alone: nothing is out, and what they left is not known.
    assert_eq!(state(s.record(&txid).await), (false, true), "none out");
    passes_over(&s, &txid, REFUSED).await;
    assert_eq!(state(s.record(&txid).await), (false, false), "settled");

    let s = scene().await;
    let cut_off = payment(&s, State::ByTheMonitor(Answer::Never)).await;
    assert_eq!(state(s.record(&cut_off).await), (false, true), "cut off");
}

/// STAYS REFUSED: a post in flight over a record on which every broadcaster
/// had refused; a broadcaster silent at an earlier post that later posts do
/// not name; a broadcaster whose later word keeps something, after it
/// refused.
#[tokio::test]
async fn what_keeps_a_refused_payment_from_its_abort() {
    let s = scene().await;
    let txid = payment(&s, State::ByTheMonitor(REFUSED)).await;
    assert!(!s.record(&txid).await.may_have_left());
    s.answers(Answer::Never);
    s.send_waiting().await;
    assert!(s.record(&txid).await.unanswered, "a post has not reported");
    assert_eq!(s.abort(&txid).await, ("refused", false));

    let s = scene().await;
    let txid = payment(&s, State::ByTheMonitor(ONE_SILENT)).await;
    s.answers(Answer::Only(Word::Refuses));
    s.send_waiting().await;
    let kept = [
        (ARCADE.to_string(), Some("465".to_string()), true),
        (TAAL.to_string(), None, false),
    ];
    assert_eq!(s.words(&txid).await, kept, "the silent one keeps its word");
    assert_eq!(s.abort(&txid).await, ("refused", false));

    for later in [Word::Orphan, Word::DoubleSpend, Word::BareError] {
        let s = scene().await;
        let txid = payment(&s, State::ByTheMonitor(REFUSED)).await;
        s.answers(Answer::Each(Word::Refuses, later));
        s.send_waiting().await;
        assert_eq!(s.abort(&txid).await, ("refused", false), "{later:?}");
    }
}

/// EVERY BROADCASTER A POST TRIED IS IN ITS WORDS, by each of the six paths
/// that post: one answers, the other's call errs, and the record holds both
/// by name, the erred one silent.
#[tokio::test]
async fn every_path_records_each_broadcaster_it_tried() {
    let both = [
        (ARCADE.to_string(), Some("465".to_string()), true),
        (TAAL.to_string(), None, false),
    ];
    // The wallet's own post (both doors), the stored post, the send-waiting
    // pass.
    for state in [
        State::Posted(ONE_SILENT),
        State::Signed(ONE_SILENT),
        State::SentWith(ONE_SILENT),
        State::SentWithBesideAnAction(ONE_SILENT),
        State::ByTheMonitor(ONE_SILENT),
    ] {
        let s = scene().await;
        let txid = payment(&s, state).await;
        assert_eq!(s.words(&txid).await, both, "{state:?}");
        assert!(s.record(&txid).await.unanswered, "{state:?}");
    }

    // The lost-proof announce.
    let s = scene().await;
    let txid = payment(&s, State::Posted(TAKEN)).await;
    s.answers(ONE_SILENT);
    let _ = s.store.announce_lost_proof(&txid).await;
    assert_eq!(s.words(&txid).await, both, "the lost-proof announce");

    // The offer of a forgotten payment, at the proof pass.
    let s = scene().await;
    let txid = payment(&s, State::Posted(TAKEN)).await;
    s.answers(ONE_SILENT);
    let then = chrono::Utc::now() - chrono::Duration::days(2);
    offer_clock::last_post_at(&s.store, &txid, then).await;
    s.store
        .set_max_acceptable_proof_height(900_000)
        .await
        .unwrap();
    s.store.synchronize_transaction_statuses().await.unwrap();
    assert_eq!(s.words(&txid).await, both, "the offer of a forgotten one");

    // The receive door.
    let s = scene().await;
    s.answers(ONE_SILENT);
    let sender = PrivateKey::random().public_key();
    let (prefix, suffix) = ("cHJlZml4", "c3VmZml4");
    let key = common::derived_key(&s.root, &sender, prefix, suffix);
    let lock = bsv_rs::script::LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap();
    let (beef, txid) = common::beef_paying(lock);
    let args = common::args(beef, common::payment(&sender, prefix, suffix));
    let _ = s.wallet.internalize_action(args, Some(ORIGIN)).await;
    assert_eq!(s.words(&txid).await, both, "the receive door");
}

/// THE READ a host asks: whether the bytes were written as leaving, each
/// broadcaster's answer and whether it means "keeps nothing", by txid or by
/// reference; and the reference's note on the request.
#[tokio::test]
async fn the_post_record_read() {
    let s = scene().await;
    let kept = s.create(KEPT, &[]).await;
    let none = s.record(&kept).await;
    assert!(!none.written_as_leaving && none.answers.is_empty() && !none.unanswered);
    assert!(!none.may_have_left());

    let txid = payment(&s, State::Posted(ONE_SILENT)).await;
    let record = s.record(&txid).await;
    assert_eq!(record.txid, txid);
    // Posted and not known: one broadcaster was silent.
    assert!(record.written_as_leaving && record.unanswered && record.may_have_left());
    let read: Vec<_> = record
        .answers
        .iter()
        .map(|a| (a.broadcaster.as_str(), a.answer.as_deref(), a.keeps_nothing))
        .collect();
    assert_eq!(
        read,
        [(ARCADE, Some("465"), true), (TAAL, None, false)],
        "each broadcaster once, with its word; a silent one with none"
    );
    let reference: String = sqlx::query_scalar("SELECT reference FROM transactions WHERE txid = ?")
        .bind(&txid)
        .fetch_one(s.store.pool())
        .await
        .unwrap();
    assert_eq!(s.record(&reference).await, record, "by its reference");

    // The reference's own note, once, however often it is posted.
    s.send_waiting().await;
    let history: String = sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(s.store.pool())
        .await
        .unwrap();
    let history: serde_json::Value = serde_json::from_str(&history).unwrap();
    let started: Vec<_> = history["notes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|n| n["what"] == "submissionStarted")
        .collect();
    assert_eq!(started.len(), 1, "{history}");
    assert!(started[0]["when"].is_string());
    // That later post's words replaced each broadcaster's: once each.
    assert_eq!(s.record(&txid).await.answers.len(), 2);

    let lost = payment(&s, State::Posted(Answer::CallErrs)).await;
    let record = s.record(&lost).await;
    assert!(record.written_as_leaving && record.unanswered && record.answers.is_empty());

    // Posted and answered: no post out, every broadcaster with an answer.
    let s = scene().await;
    let answered = payment(&s, State::Posted(Answer::Each(Word::Refuses, Word::Orphan))).await;
    let record = s.record(&answered).await;
    assert!(record.written_as_leaving && !record.unanswered && record.may_have_left());
    assert!(record.answers.iter().all(|a| a.answer.is_some()));

    let unknown = s.store.post_record(&s.auth, &"cd".repeat(32)).await;
    assert!(matches!(
        unknown,
        Err(bsv_wallet_toolbox_rs::Error::NotFound { .. })
    ));
}

// ---------------------------------------------------------------------------
// POSTS IN FLIGHT: two posts of one payment at once, a post dropped, and the
// moment between a post's answer and the write of its words.
// ---------------------------------------------------------------------------

impl Scene {
    /// The next post made is answered `answer` once the gate is opened.
    fn gate(&self, answer: Answer) -> Arc<Semaphore> {
        let gate = Arc::new(Semaphore::new(0));
        self.script.lock().unwrap().push_back(Step {
            gate: gate.clone(),
            answer,
        });
        gate
    }

    /// Whether `n` posts have reached the broadcasters.
    async fn until_posts(&self, n: usize) -> bool {
        for _ in 0..250 {
            if self.calls.load(SeqCst) >= n {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        false
    }

    /// Every request is as one whose last write was `secs` ago: the
    /// send-waiting pass posts one whose post has lasted a minute.
    async fn aged(&self, secs: i64) {
        let then = chrono::Utc::now() - chrono::Duration::seconds(secs);
        sqlx::query("UPDATE proven_tx_reqs SET created_at = ?1, updated_at = ?1")
            .bind(then)
            .execute(self.store.writer())
            .await
            .unwrap();
        let waiting: Vec<String> = sqlx::query_scalar("SELECT txid FROM proven_tx_reqs")
            .fetch_all(self.store.pool())
            .await
            .unwrap();
        for txid in &waiting {
            offer_clock::last_post_at(&self.store, txid, then).await;
        }
    }
}

/// A door that posts a payment.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Door {
    /// `createAction`, the wallet's own post.
    Create,
    /// `signAction`, the wallet's own post.
    Sign,
    /// A stored `sendWith` naming the payment.
    SendWith,
    /// The send-waiting pass.
    Pass,
    /// The lost-proof announce.
    Announce,
}

/// `door` posts in a task of its own: a payment it makes, or `txid`.
fn start(s: &Arc<Scene>, door: Door, txid: Option<String>) -> JoinHandle<()> {
    let s = s.clone();
    tokio::spawn(async move {
        match door {
            Door::Create => {
                let _ = s.wallet.create_action(pay(NOW, &[]), Some(ORIGIN)).await;
            }
            Door::Sign => {
                s.sign().await;
            }
            Door::SendWith => {
                let named = send_alone(&txid.unwrap());
                let _ = s.wallet.process_action(named, Some(ORIGIN)).await;
            }
            Door::Pass => {
                let pass = s.store.send_waiting_transactions(Duration::from_secs(30));
                let _ = pass.await;
            }
            Door::Announce => {
                let _ = s.store.announce_lost_proof(&txid.unwrap()).await;
            }
        }
    })
}

/// Two posts of one payment in flight: `first` then `second`, each waiting
/// at the broadcasters. The payment, and each post's gate and task.
struct InFlight {
    txid: String,
    posts: [(Arc<Semaphore>, JoinHandle<()>); 2],
}

async fn two_in_flight(
    s: &Arc<Scene>,
    first: Door,
    second: Door,
    answers: [Answer; 2],
) -> InFlight {
    let name = format!("{first:?} then {second:?}");
    // What stands before the first post.
    let made = match first {
        Door::SendWith => Some(s.create(KEPT, &[]).await),
        Door::Pass | Door::Announce => Some(s.create(QUEUED, &[]).await),
        Door::Create | Door::Sign => None,
    };
    let gates = answers.map(|answer| s.gate(answer));
    s.aged(61).await;
    let before = s.calls.load(SeqCst);
    let one = start(s, first, made.clone());
    assert!(s.until_posts(before + 1).await, "{name}: the first posts");
    let txid = match made {
        Some(txid) => txid,
        None => s.newest().await,
    };
    s.aged(61).await;
    let two = start(s, second, Some(txid.clone()));
    assert!(s.until_posts(before + 2).await, "{name}: both in flight");
    let [g1, g2] = gates;
    InFlight {
        txid,
        posts: [(g1, one), (g2, two)],
    }
}

/// The post behind `gate` is answered and its path ends.
async fn reports(gate: &Semaphore, task: JoinHandle<()>) {
    gate.add_permits(1);
    let ended = tokio::time::timeout(Duration::from_secs(20), task).await;
    ended.expect("the post's path ends").unwrap();
}

/// TWO POSTS OF ONE PAYMENT IN FLIGHT. The first to report is refused by
/// every broadcaster while the other has not reported: the abort is refused
/// and the read says `unanswered`. It is refused still once the other has
/// reported the same, neither having been out alone (round 6), and granted,
/// the coins free, once a post of it alone is refused by every broadcaster.
/// In both orders of report.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_payment_with_a_post_in_flight_is_not_aborted() {
    use Door::*;
    let pairs = [
        (Create, Pass),
        (Sign, Pass),
        (SendWith, Pass),
        (Pass, SendWith),
        (Create, SendWith),
        (Sign, SendWith),
        (SendWith, SendWith),
        (Pass, Pass),
        (Announce, Pass),
        (Pass, Announce),
        (Create, Announce),
        (SendWith, Announce),
        (Announce, Announce),
    ];
    let mut wrong = Vec::new();
    for (first, second) in pairs {
        for older_first in [true, false] {
            let s = Arc::new(scene().await);
            let flight = two_in_flight(&s, first, second, [REFUSED, REFUSED]).await;
            let txid = flight.txid;
            let name = format!(
                "{first:?} then {second:?}, the {} reports first",
                if older_first { "older" } else { "newer" }
            );
            let [older, newer] = flight.posts;
            let (one, other) = if older_first {
                (older, newer)
            } else {
                (newer, older)
            };
            let coins = s.coins_of(&txid).await;
            assert!(!coins.is_empty(), "{name}: it holds a coin");
            let both = (
                s.record(&txid).await.unanswered,
                s.abort_holding(&txid, &coins).await,
            );
            reports(&one.0, one.1).await;
            let one_left = (
                s.record(&txid).await.unanswered,
                s.abort_holding(&txid, &coins).await,
            );
            reports(&other.0, other.1).await;
            let none = (
                s.record(&txid).await.unanswered,
                s.abort_holding(&txid, &coins).await,
            );
            if none.1 .0 == "refused" {
                passes_over(&s, &txid, REFUSED).await;
            }
            let alone = (
                s.record(&txid).await.unanswered,
                s.abort_holding(&txid, &coins).await,
            );
            println!("PAIR {name}: both in flight {both:?}; one reported {one_left:?}; both reported {none:?}; one alone {alone:?}");
            let right = both == (true, ("refused", false))
                && one_left == (true, ("refused", false))
                && none == (true, ("refused", false))
                && alone == (false, ("aborted", true));
            if !right {
                wrong.push(name);
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "aborted with a post in flight, or held after: {wrong:#?}"
    );
}

/// The other post is TAKEN after the first was refused by all: the payment
/// was never on offer in between, and it stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_post_in_flight_that_is_then_taken_finds_its_payment_standing() {
    for (first, second) in [(Door::Create, Door::Pass), (Door::Pass, Door::SendWith)] {
        let s = Arc::new(scene().await);
        let flight = two_in_flight(&s, first, second, [REFUSED, TAKEN]).await;
        let txid = flight.txid;
        let [older, newer] = flight.posts;
        reports(&older.0, older.1).await;
        assert_eq!(
            s.abort_at_the_store(&txid).await,
            ("refused", false),
            "{first:?}, {second:?}"
        );
        reports(&newer.0, newer.1).await;
        assert_eq!(
            s.abort_at_the_store(&txid).await,
            ("refused", false),
            "{first:?}, {second:?}"
        );
        let status: String = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
            .bind(&txid)
            .fetch_one(s.store.pool())
            .await
            .unwrap();
        assert_eq!(status, "unproven", "{first:?}, {second:?}");
    }
}

/// A DROPPED POST IS NOT IN FLIGHT. A post whose call is dropped while the
/// broadcasters have not answered (a host's timeout round `createAction`, a
/// task ended), and one whose call erred: the payment is held by the mark on
/// disk, as before, and the next post that reports settles it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_post_does_not_hold_its_payment() {
    // The wallet's own post, dropped by its caller's timeout.
    let s = Arc::new(scene().await);
    let _never = s.gate(REFUSED);
    let call = s.wallet.create_action(pay(NOW, &[]), Some(ORIGIN));
    assert!(tokio::time::timeout(Duration::from_millis(600), call)
        .await
        .is_err());
    let txid = s.newest().await;
    assert_eq!(
        s.abort_at_the_store(&txid).await,
        ("refused", false),
        "cut off: the mark on disk"
    );
    s.answers(REFUSED);
    s.send_waiting().await;
    assert_eq!(
        s.abort_at_the_store(&txid).await,
        ("aborted", true),
        "createAction dropped"
    );

    // A path inside the store, its task ended in the post; and with it a
    // second post dropped the same way.
    for door in [Door::Pass, Door::SendWith, Door::Announce] {
        let s = Arc::new(scene().await);
        let flight = two_in_flight(&s, door, Door::Pass, [REFUSED, REFUSED]).await;
        let txid = flight.txid;
        for (_gate, task) in flight.posts {
            task.abort();
            let _ = task.await;
        }
        assert_eq!(
            s.abort_at_the_store(&txid).await,
            ("refused", false),
            "{door:?} cut off"
        );
        s.answers(REFUSED);
        s.send_waiting().await;
        assert_eq!(
            s.abort_at_the_store(&txid).await,
            ("aborted", true),
            "{door:?} dropped"
        );
    }

    // A post whose call erred beside one in flight: the one in flight
    // holds it, and its words, a post that was not out alone, do not settle
    // it. The next post does.
    let s = Arc::new(scene().await);
    let flight = two_in_flight(&s, Door::Create, Door::Pass, [Answer::CallErrs, REFUSED]).await;
    let txid = flight.txid;
    let [erred, waits] = flight.posts;
    reports(&erred.0, erred.1).await;
    assert_eq!(
        s.abort_at_the_store(&txid).await,
        ("refused", false),
        "the other is in flight"
    );
    reports(&waits.0, waits.1).await;
    assert_eq!(
        s.abort_at_the_store(&txid).await,
        ("refused", false),
        "it was not out alone"
    );
    passes_over(&s, &txid, REFUSED).await;
    assert_eq!(
        s.abort_at_the_store(&txid).await,
        ("aborted", true),
        "the erred post holds nothing"
    );
}

/// NO WINDOW AT THE REPORT. The last post in flight has its answer, every
/// broadcaster refusing, and its words are not written yet (the writer is
/// held): an abort that reaches the writer ahead of them is refused, by the
/// post's guard alone, the mark on disk cleared by hand. Once they are
/// written, and a post of it alone is refused, it is granted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abort_ahead_of_the_words_write_is_refused() {
    for second in [Door::Pass, Door::SendWith, Door::Announce] {
        let s = Arc::new(scene().await);
        let flight = two_in_flight(&s, Door::Create, second, [REFUSED, REFUSED]).await;
        let txid = flight.txid;
        let [older, newer] = flight.posts;
        reports(&older.0, older.1).await;
        // What the disk says no longer holds it (as a report of another
        // post would have left it): the newer post's guard alone does.
        sqlx::query(
            "UPDATE proven_tx_reqs SET history = json_set(history, '$.posts.dirty', json('false')) \
             WHERE txid = ?",
        )
        .bind(&txid)
        .execute(s.store.writer())
        .await
        .unwrap();
        assert!(s.words(&txid).await.iter().all(|(_, _, nothing)| *nothing));
        // The writer is held; the abort waits for it first, then the words.
        let held = s.store.writer().acquire().await.unwrap();
        let abort = {
            let (s, txid) = (s.clone(), txid.clone());
            tokio::spawn(async move { s.abort_at_the_store(&txid).await })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        newer.0.add_permits(1);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !newer.1.is_finished(),
            "{second:?}: its words wait for the writer"
        );
        drop(held);
        assert_eq!(
            abort.await.unwrap(),
            ("refused", false),
            "{second:?}: ahead of the words"
        );
        let ended = tokio::time::timeout(Duration::from_secs(20), newer.1).await;
        ended.expect("the post's path ends").unwrap();
        passes_over(&s, &txid, REFUSED).await;
        assert_eq!(
            s.abort_at_the_store(&txid).await,
            ("aborted", true),
            "{second:?}: the words of one alone written"
        );
    }
}

// ---------------------------------------------------------------------------
// ROUND 4: an abort and a post of one payment exclude each other. The start
// of a post reads, in its own write, the standing of what its bundle carries
// whole, and the post's guard covers all of that before the write commits.
// ---------------------------------------------------------------------------

/// What lands in the middle of a path.
type Landing = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

/// The store's header source: every root checks. The first question asked
/// of it once something is armed runs that first: a path asks it between
/// the read of its request and the write of its post's start.
struct Lands {
    inner: MockWalletServices,
    armed: tokio::sync::Mutex<Option<Landing>>,
    landed: AtomicUsize,
}

impl Lands {
    async fn land(&self) {
        let armed = self.armed.lock().await.take();
        if let Some(landing) = armed {
            landing.await;
            self.landed.fetch_add(1, SeqCst);
        }
    }
}

#[async_trait]
impl ChainTracker for Lands {
    async fn is_valid_root_for_height(
        &self,
        _root: &str,
        _height: u32,
    ) -> std::result::Result<bool, ChainTrackerError> {
        self.land().await;
        Ok(true)
    }

    async fn current_height(&self) -> std::result::Result<u32, ChainTrackerError> {
        self.land().await;
        let tracker = self.inner.get_chain_tracker().await.unwrap();
        tracker.current_height().await
    }
}

/// A scene whose store asks [`Lands`] for its headers.
async fn landing_scene() -> (Arc<Scene>, Arc<Lands>) {
    let s = Arc::new(scene().await);
    let lands = Arc::new(Lands {
        inner: MockWalletServices::builder().build(),
        armed: tokio::sync::Mutex::new(None),
        landed: AtomicUsize::new(0),
    });
    s.store.set_chain_tracker(lands.clone()).await;
    (s, lands)
}

/// `landing` runs at the next header question. The store's proofs read as
/// not checked yet, so the next bundle built over them asks one.
async fn arm(s: &Scene, lands: &Lands, landing: Landing) {
    sqlx::query("DELETE FROM proof_root_checks")
        .execute(s.store.writer())
        .await
        .unwrap();
    *lands.armed.lock().await = Some(landing);
}

/// The abort of `of` (a txid or a reference) at the store, as a landing,
/// and where its answer is kept. `retired`: the abort is whole. Otherwise
/// it has COMMITTED and its descendants are not retired yet: the abort
/// retires them after its commit, in writes of their own, which here find
/// the store busy (the writer is taken as the abort's write lets it go).
fn abort_lands(
    s: &Arc<Scene>,
    of: &str,
    retired: bool,
) -> (Landing, Arc<Mutex<Option<&'static str>>>) {
    let answer = Arc::new(Mutex::new(None));
    let (s, of, kept) = (s.clone(), of.to_string(), answer.clone());
    let landing = async move {
        let abort = |s: Arc<Scene>, of: String| async move { s.abort_holding(&of, &[]).await.0 };
        let said = if retired {
            abort(s, of).await
        } else {
            let held = s.store.writer().acquire().await.unwrap();
            let call = tokio::spawn(abort(s.clone(), of));
            tokio::time::sleep(Duration::from_millis(150)).await;
            let (release, released) = tokio::sync::oneshot::channel::<()>();
            let writer = s.store.writer().clone();
            let holder = tokio::spawn(async move {
                let conn = writer.acquire().await.unwrap();
                let _ = released.await;
                drop(conn);
            });
            tokio::time::sleep(Duration::from_millis(150)).await;
            drop(held);
            let said = call.await.unwrap();
            let _ = release.send(());
            holder.await.unwrap();
            said
        };
        *kept.lock().unwrap() = Some(said);
    };
    (Box::pin(landing), answer)
}

/// The path of `door` over `txid` runs to its end.
async fn runs(s: &Arc<Scene>, door: Door, txid: &str) {
    let path = start(s, door, Some(txid.to_string()));
    let ended = tokio::time::timeout(Duration::from_secs(60), path).await;
    ended.expect("the path ends").unwrap();
}

/// (a) THE PATH HAS READ ITS REQUEST, AN ABORT OF THAT PAYMENT COMMITS, THE
/// PATH GOES ON: nothing is posted and the payment stays aborted. Each path
/// that posts a payment an abort can end: `signAction`, a stored `sendWith`,
/// the send-waiting pass, the lost-proof announce. (`createAction` makes
/// its payment in the write of its start; a forgotten payment and a
/// received one are refused their abort by what they are: their rows are
/// under (b).)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abort_that_commits_after_a_path_read_its_request_ends_the_post() {
    let mut wrong = Vec::new();
    for door in [Door::Sign, Door::SendWith, Door::Pass, Door::Announce] {
        let (s, lands) = landing_scene().await;
        s.answers(TAKEN);
        let made = match door {
            Door::Sign => {
                let ask = Ask {
                    deferred: true,
                    ..NOW
                };
                let made = s.wallet.create_action(pay(ask, &[]), Some(ORIGIN)).await;
                bsv_rs::primitives::to_base64(
                    &made.unwrap().signable_transaction.unwrap().reference,
                )
            }
            Door::SendWith => s.create(KEPT, &[]).await,
            _ => s.create(QUEUED, &[]).await,
        };
        s.aged(61).await;
        let before = s.calls.load(SeqCst);
        let (landing, answer) = abort_lands(&s, &made, true);
        if door == Door::Sign {
            // `signAction` asks no header of the store between its read of
            // the action and its write: the abort waits for the writer
            // first, the signed action behind it.
            let held = s.store.writer().acquire().await.unwrap();
            let abort = tokio::spawn(landing);
            tokio::time::sleep(Duration::from_millis(150)).await;
            let (s2, reference) = (s.clone(), made.clone());
            let sign = tokio::spawn(async move {
                let args = SignActionArgs {
                    spends: std::collections::HashMap::default(),
                    reference,
                    options: None,
                };
                let _ = s2.wallet.sign_action(args, Some(ORIGIN)).await;
            });
            tokio::time::sleep(Duration::from_millis(300)).await;
            drop(held);
            abort.await.unwrap();
            sign.await.unwrap();
        } else {
            arm(&s, &lands, landing).await;
            runs(&s, door, &made).await;
        }
        let said = *answer.lock().unwrap();
        let row = (said, s.calls.load(SeqCst) - before, s.status(&made).await);
        println!(
            "ROW (a) {door:?}: the abort {:?}; posts made {}; the payment reads {}",
            row.0, row.1, row.2
        );
        if row != (Some("aborted"), 0, "failed".to_string()) {
            wrong.push(format!("{door:?}: {row:?}"));
        }
    }
    assert!(wrong.is_empty(), "posted after its abort: {wrong:#?}");
}

/// (b) THE SAME FOR AN UNPROVEN ANCESTOR CARRIED WHOLE: the ancestor's abort
/// commits after the path read its request (and before the abort has
/// retired what is built on it): the bundle that carries it is not posted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ancestors_abort_that_commits_after_a_path_read_its_request_ends_the_post() {
    let mut wrong = Vec::new();
    for door in [Door::SendWith, Door::Pass, Door::Announce, Door::Create] {
        let (s, lands) = landing_scene().await;
        s.answers(TAKEN);
        let ancestor = s.create(QUEUED, &[]).await;
        let child = match door {
            Door::SendWith => Some(s.child_of(&ancestor, KEPT, "sending").await),
            Door::Create => None,
            _ => Some(s.child_of(&ancestor, QUEUED, "sending").await),
        };
        // Only the child's request is old enough for the pass.
        if let Some(child) = &child {
            let then = chrono::Utc::now() - chrono::Duration::seconds(61);
            sqlx::query(
                "UPDATE proven_tx_reqs SET created_at = ?1, updated_at = ?1 WHERE txid = ?2",
            )
            .bind(then)
            .bind(child)
            .execute(s.store.writer())
            .await
            .unwrap();
            offer_clock::last_post_at(&s.store, child, then).await;
        }
        let before = s.calls.load(SeqCst);
        let (landing, answer) = abort_lands(&s, &ancestor, false);
        match &child {
            Some(child) => {
                arm(&s, &lands, landing).await;
                runs(&s, door, child).await;
            }
            None => {
                // The wallet's own post of a payment made on the ancestor's
                // change, which reads as taken while the child is made.
                let (args, id) = s.spending_change_of(&ancestor, NOW).await;
                s.reads(&ancestor, "unproven").await;
                let (s2, lands2, ancestor2) = (s.clone(), lands.clone(), ancestor.clone());
                let landing: Landing = Box::pin(async move {
                    s2.reads(&ancestor2, "sending").await;
                    landing.await;
                });
                arm(&s, &lands2, landing).await;
                let _ = s
                    .wallet
                    .create_action_offering(args, Some(ORIGIN), &[id], &[id])
                    .await;
            }
        }
        let said = *answer.lock().unwrap();
        let row = (
            said,
            s.calls.load(SeqCst) - before,
            s.status(&ancestor).await,
        );
        println!(
            "ROW (b) {door:?}: the ancestor's abort {:?}; posts made {}; the ancestor reads {}",
            row.0, row.1, row.2
        );
        if row != (Some("aborted"), 0, "failed".to_string()) {
            wrong.push(format!("{door:?}: {row:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "posted with an aborted ancestor: {wrong:#?}"
    );
}

/// (c) THE GUARD COVERS ALL THE BUNDLE CARRIES FROM THE START'S WRITE. The
/// wallet posts a child of an unproven grandparent; the store has written
/// the start and the wallet has not built its bundle yet. Another post of
/// the grandparent reports every broadcaster refusing: an abort of the
/// grandparent then is refused, the wallet's post of it being in flight.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_wallets_post_holds_a_grandparent_from_its_start() {
    for _ in 0..20 {
        if a_grandparent_is_held_from_the_start().await {
            return;
        }
    }
    panic!("no call was stopped between the store's commit and the post");
}

/// The row above, once. False where the call was past its post before it was
/// seen to have committed: nothing was asked, so it says nothing.
async fn a_grandparent_is_held_from_the_start() -> bool {
    let s = Arc::new(scene().await);
    s.answers(REFUSED);
    let grandparent = s.create(QUEUED, &[]).await;
    let parent = s.child_of(&grandparent, QUEUED, "sending").await;
    let coins = s.coins_of(&grandparent).await;
    // The wallet's own post of the child, its call stopped where the store
    // has committed and the wallet reads its request back (`returnTXIDOnly`).
    let (mut args, id) = s.spending_change_of(&parent, NOW).await;
    args.options.as_mut().unwrap().return_txid_only = Some(true);
    s.reads(&parent, "unproven").await;
    let before = s.calls.load(SeqCst);
    let gate = s.gate(REFUSED);
    let ids = [id];
    let mut call = Box::pin(
        s.wallet
            .create_action_offering(args, Some(ORIGIN), &ids, &ids),
    );
    // The call is polled here and nowhere else. Each time it gives the
    // writer back, the store is read: the child written, the call is past
    // the store's commit and is polled no further. (The pool takes the
    // writer back in a task of its own, which a busy host can delay past
    // the post: that run is no answer, and another is made.)
    let (mut committed, mut wrote) = (false, false);
    let until = std::time::Instant::now() + Duration::from_secs(60);
    while !committed && std::time::Instant::now() < until {
        assert!(
            futures::poll!(&mut call).is_pending(),
            "the call is in flight"
        );
        let writing = s.store.writer().num_idle() == 0;
        if wrote && !writing {
            let child = s.newest().await;
            committed = child != parent && s.status(&child).await == "sending";
        }
        wrote = writing;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(committed, "the store wrote the child");
    if s.calls.load(SeqCst) != before {
        return false;
    }
    // Another post of the grandparent, by the pass, refused by every
    // broadcaster.
    age_one(&s, &grandparent, 61).await;
    // The pass's post is the one behind the gate: the wallet's comes later.
    gate.add_permits(1);
    let pass = s.store.send_waiting_transactions(Duration::from_secs(30));
    pass.await.unwrap();
    assert_eq!(
        s.calls.load(SeqCst),
        before + 1,
        "the pass posted the grandparent"
    );
    let held = (
        s.record(&grandparent).await.unanswered,
        s.abort_holding(&grandparent, &coins).await,
    );
    println!("ROW (c): the grandparent beside the wallet's post, its bundle not built: {held:?}");
    assert_eq!(held, (true, ("refused", false)));
    // The wallet's call goes on to its end, refused too, its answers naming
    // the child alone: they are silent about the grandparent its bundle
    // carried, which holds it until its own next post reports.
    let ended = tokio::time::timeout(Duration::from_secs(30), call).await;
    let _ = ended.expect("the call ends");
    assert_eq!(
        s.abort_holding(&grandparent, &coins).await,
        ("refused", false)
    );
    // Its second offer waits longer than its first.
    age_one(&s, &grandparent, 3600).await;
    let posted = s.calls.load(SeqCst);
    let pass = s.store.send_waiting_transactions(Duration::from_secs(30));
    pass.await.unwrap();
    assert_eq!(s.calls.load(SeqCst), posted + 1, "its own next post");
    // Nothing is in flight and every broadcaster refused it; its child reads
    // as taken, and holds it until it does not.
    assert_eq!(
        s.abort_holding(&grandparent, &coins).await,
        ("refused", false)
    );
    s.reads(&parent, "sending").await;
    // Each one built on it posted alone, refused, and it again.
    let child = s.newest().await;
    for txid in [&child, &parent, &grandparent] {
        passes_over(&s, txid, REFUSED).await;
    }
    assert_eq!(
        s.abort_holding(&grandparent, &coins).await,
        ("aborted", true)
    );
    true
}

/// One wake of `door`: `Some` once it has ended.
async fn wake<T>(
    door: &mut std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send>>,
) -> Option<T> {
    let mut polled = false;
    std::future::poll_fn(|cx| {
        if polled {
            return std::task::Poll::Ready(None);
        }
        polled = true;
        door.as_mut().poll(cx).map(Some)
    })
    .await
}

/// THE RECEIVE DOOR READS THE SERVICES ONCE (row (d)): a store with none
/// is given them in the middle of a receipt, after each wake of the door
/// in turn. Whatever the door then does it does whole: either it posts
/// nothing (the receipt is held, the send-waiting pass offers it), or its
/// post was written as leaving and is in flight while it is out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn services_set_in_the_middle_of_a_receipt_post_only_in_flight() {
    let mut said = Vec::new();
    let mut posts = Vec::new();
    let mut wakes = 0;
    loop {
        let store = StorageSqlx::in_memory().await.unwrap();
        let root = PrivateKey::random();
        let identity = root.public_key().to_hex();
        store.migrate("abort", &identity).await.unwrap();
        store.make_available().await.unwrap();
        with_and_without::on(store.writer()).await;
        let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
        let auth = AuthId::with_user_id(&identity, user.user_id);
        let headers = Arc::new(Lands {
            inner: MockWalletServices::builder().build(),
            armed: tokio::sync::Mutex::new(None),
            landed: AtomicUsize::new(0),
        });
        store.set_chain_tracker(headers).await;
        let gate = Arc::new(Semaphore::new(0));
        let script = Script::default();
        script.lock().unwrap().push_back(Step {
            gate: gate.clone(),
            answer: REFUSED,
        });
        let calls = Arc::new(AtomicUsize::new(0));
        let net = Net {
            inner: MockWalletServices::builder()
                .broadcaster_statuses(vec![("arc".to_string(), BroadcastStatus::Unknown)])
                .build(),
            answer: Arc::new(Mutex::new(REFUSED)),
            script,
            named_too: Arc::default(),
            calls: calls.clone(),
        };
        let sender = PrivateKey::random().public_key();
        let (prefix, suffix) = ("cHJlZml4", "c3VmZml4");
        let key = common::derived_key(&root, &sender, prefix, suffix);
        let lock = bsv_rs::script::LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap();
        let (beef, txid) = common::beef_paying(lock);
        let args = common::args(beef, common::payment(&sender, prefix, suffix));
        let (at_door, as_user) = (store.clone(), auth.clone());
        let mut door: std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>> =
            Box::pin(async move { at_door.internalize_action(&as_user, args).await.is_ok() });
        let mut ended = None;
        for _ in 0..wakes {
            ended = wake(&mut door).await;
            if ended.is_some() {
                break;
            }
        }
        if let Some(stored) = ended {
            // With no services to its end the door holds the receipt.
            assert!(stored, "the receipt is stored with no services");
            assert_eq!(calls.load(SeqCst), 0);
            break;
        }
        bsv_wallet_toolbox_rs::storage::WalletStorageProvider::set_services(&store, Arc::new(net));
        let rest = tokio::spawn(door);
        while !rest.is_finished() && calls.load(SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        if calls.load(SeqCst) > 0 {
            let record = store.post_record(&auth, &txid).await.unwrap();
            posts.push(wakes);
            if !(record.written_as_leaving && record.unanswered) {
                said.push(format!(
                    "services set after {wakes} wakes: posted, written as leaving {}, in flight {}",
                    record.written_as_leaving, record.unanswered
                ));
            }
        }
        gate.add_permits(1);
        assert!(rest.await.unwrap(), "the receipt is stored");
        wakes += 1;
    }
    println!("ROW (d): the door ended after {wakes} wakes; it posted where the services were set after {posts:?}; not in flight: {said:?}");
    assert!(posts.contains(&0), "services set before the door: it posts");
    assert!(said.is_empty(), "a post that was not in flight: {said:#?}");
}

// ---------------------------------------------------------------------------
// Round 5: a report is complete. A post of a bundle that carries a `sending`
// payment whole, out together with a post of that payment.
// ---------------------------------------------------------------------------

/// The bundle that carries the payment whole.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Carrier {
    /// The wallet's own post of a child of the payment.
    OwnChild,
    /// A received payment that spends it, at the receive door.
    Received,
}

fn anyone_lock() -> bsv_rs::script::LockingScript {
    bsv_rs::script::LockingScript::from_hex(&format!("14{}757551", "00".repeat(20))).unwrap()
}

/// A payment to the wallet that spends output 0 of the wallet's own `t`, its
/// bundle carrying `t` whole: the arguments of its receipt, and its txid.
async fn received_on(s: &Scene, t: &str) -> (bsv_rs::wallet::InternalizeActionArgs, String) {
    use bsv_rs::transaction::{Beef, Transaction, TransactionInput, TransactionOutput};
    let (raw, input_beef): (Vec<u8>, Option<Vec<u8>>) =
        sqlx::query_as("SELECT raw_tx, input_beef FROM proven_tx_reqs WHERE txid = ?")
            .bind(t)
            .fetch_one(s.store.pool())
            .await
            .unwrap();
    let mut beef = Beef::from_binary(&input_beef.unwrap()).unwrap();
    beef.merge_raw_tx(raw, None).unwrap();
    let sender = PrivateKey::random().public_key();
    let (prefix, suffix) = ("cHJlZml4", "c3VmZml4");
    let key = common::derived_key(&s.root, &sender, prefix, suffix);
    let lock = bsv_rs::script::LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap();
    let mut c = Transaction::new();
    let mut input = TransactionInput::new(bsv_rs::Txid::from_hex(t).unwrap(), 0);
    input.unlocking_script = Some(bsv_rs::script::UnlockingScript::from_hex("00").unwrap());
    c.inputs_mut().push(input);
    c.outputs_mut().push(TransactionOutput {
        satoshis: Some(900),
        locking_script: lock,
        change: false,
    });
    beef.merge_raw_tx(c.to_binary(), None).unwrap();
    let atomic = beef.to_binary_atomic(c.txid()).unwrap();
    (
        common::args(atomic, common::payment(&sender, prefix, suffix)),
        c.id(),
    )
}

/// Only the request of `txid` is as one last written `secs` ago.
async fn age_one(s: &Scene, txid: &str, secs: i64) {
    let then = chrono::Utc::now() - chrono::Duration::seconds(secs);
    sqlx::query("UPDATE proven_tx_reqs SET created_at = ?1, updated_at = ?1 WHERE txid = ?2")
        .bind(then)
        .bind(txid)
        .execute(s.store.writer())
        .await
        .unwrap();
    offer_clock::last_post_at(&s.store, txid, then).await;
}

/// The row and the request of `txid`.
async fn row_and_request(s: &Scene, txid: &str) -> (String, String) {
    let row = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?").bind(txid);
    let request = sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?").bind(txid);
    (
        row.fetch_one(s.store.pool()).await.unwrap(),
        request.fetch_one(s.store.pool()).await.unwrap(),
    )
}

/// A REPORT IS COMPLETE. A bundle that carries a `sending` payment whole
/// (the wallet's own post of its child; a received payment that spends it)
/// is out together with the send-waiting pass's post of that payment. The
/// pass is refused by every broadcaster; the bundle is refused (its words
/// name the child or the receipt alone) or taken. In each order of start
/// and of report: the payment's abort is refused while either post is out,
/// and after both have reported. The bundle's report says nothing of the
/// payment by name, so each broadcaster is silent about it, and a refusal
/// of the payment's own post that was out with it does not undo that. (The
/// own child is built on a payment a broadcaster took: the row is turned
/// `unproven` and back by hand while the child is made, its request left
/// waiting, as a version from before the held word left one.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bundle_out_with_a_post_of_what_it_carries_reports_on_it() {
    let mut wrong = Vec::new();
    for carrier in [Carrier::OwnChild, Carrier::Received] {
        for (answer, taken) in [(REFUSED, false), (TAKEN, true)] {
            for (bundle_starts_first, bundle_reports_first) in
                [(true, true), (true, false), (false, true), (false, false)]
            {
                let name = format!(
                    "{carrier:?}, the bundle {}, it starts {}, it reports {}",
                    if taken { "taken" } else { "refused" },
                    if bundle_starts_first {
                        "first"
                    } else {
                        "second"
                    },
                    if bundle_reports_first {
                        "first"
                    } else {
                        "second"
                    },
                );
                let s = Arc::new(scene().await);
                s.answers(REFUSED);
                let mut queued = pay(QUEUED, &[]);
                if carrier == Carrier::Received {
                    queued.outputs.as_mut().unwrap()[0].locking_script = anyone_lock().to_binary();
                }
                let _ = s.wallet.create_action(queued, Some(ORIGIN)).await;
                let t = s.newest().await;
                let coins = s.coins_of(&t).await;
                type Task = Box<dyn FnOnce() -> JoinHandle<()> + Send>;
                let (bundle, receipt): (Task, Option<String>) = match carrier {
                    Carrier::OwnChild => {
                        let (args, id) = s.spending_change_of(&t, NOW).await;
                        let s = s.clone();
                        let task: Task = Box::new(move || {
                            tokio::spawn(async move {
                                let ids = [id];
                                let made =
                                    s.wallet
                                        .create_action_offering(args, Some(ORIGIN), &ids, &ids);
                                let _ = made.await;
                            })
                        });
                        (task, None)
                    }
                    Carrier::Received => {
                        let (args, id) = received_on(&s, &t).await;
                        let s = s.clone();
                        let task: Task = Box::new(move || {
                            tokio::spawn(async move {
                                let _ = s.wallet.internalize_action(args, Some(ORIGIN)).await;
                            })
                        });
                        (task, Some(id))
                    }
                };
                let pass = |s: Arc<Scene>| {
                    tokio::spawn(async move {
                        let pass = s.store.send_waiting_transactions(Duration::from_secs(30));
                        let _ = pass.await;
                    })
                };
                let by_hand = carrier == Carrier::OwnChild;
                let before = s.calls.load(SeqCst);
                let (bundle_gate, pass_gate, bundle_task, pass_task);
                if bundle_starts_first {
                    bundle_gate = s.gate(answer);
                    pass_gate = s.gate(REFUSED);
                    if by_hand {
                        s.reads(&t, "unproven").await;
                    }
                    bundle_task = bundle();
                    assert!(s.until_posts(before + 1).await, "{name}: the bundle is out");
                    s.reads(&t, "sending").await;
                    age_one(&s, &t, 61).await;
                    pass_task = pass(s.clone());
                } else {
                    pass_gate = s.gate(REFUSED);
                    bundle_gate = s.gate(answer);
                    age_one(&s, &t, 61).await;
                    pass_task = pass(s.clone());
                    assert!(s.until_posts(before + 1).await, "{name}: the pass is out");
                    if by_hand {
                        s.reads(&t, "unproven").await;
                    }
                    bundle_task = bundle();
                }
                assert!(s.until_posts(before + 2).await, "{name}: both are out");
                s.reads(&t, "sending").await;
                let other = match receipt {
                    Some(id) => id,
                    None => s.newest().await,
                };
                assert_ne!(other, t, "{name}: the bundle's own payment is stored");
                let both = s.abort_holding(&t, &coins).await;
                let ((g1, t1), (g2, t2)) = match bundle_reports_first {
                    true => ((bundle_gate, bundle_task), (pass_gate, pass_task)),
                    false => ((pass_gate, pass_task), (bundle_gate, bundle_task)),
                };
                reports(&g1, t1).await;
                s.reads(&t, "sending").await;
                let one_left = s.abort_holding(&t, &coins).await;
                reports(&g2, t2).await;
                let words = s.words(&t).await;
                let none = (
                    s.record(&t).await.unanswered,
                    s.abort_holding(&t, &coins).await,
                );
                let stands = (
                    row_and_request(&s, &t).await,
                    row_and_request(&s, &other).await,
                );
                println!("CARRIED {name}: both out {both:?}; one reported {one_left:?}; both reported {none:?}, {words:?}; the payment and the bundle's {stands:?}");
                let silent = words.iter().all(|(_, answer, _)| answer.is_none());
                let kept = match taken {
                    true => ("unproven".to_string(), "unmined".to_string()),
                    false => ("sending".to_string(), "unsent".to_string()),
                };
                let right = both == ("refused", false)
                    && one_left == ("refused", false)
                    && none == (true, ("refused", false))
                    && words.len() == 2
                    && silent
                    && stands == (("sending".to_string(), "unsent".to_string()), kept);
                if !right {
                    wrong.push(name);
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "aborted beside a bundle that carried it: {wrong:#?}"
    );
}

/// A CARRIED PAYMENT AN ABORT COULD NOT END ANYWAY GETS NO RECORD WRITE.
/// Three payments, each on the change of the last, each taken: the posts of
/// the later ones carry the earlier ones whole and leave their requests as
/// they were. The abort of each is refused by what its row reads.
#[tokio::test]
async fn a_carried_payment_that_was_taken_gets_no_record_write() {
    let s = scene().await;
    s.answers(TAKEN);
    let history = |txid: String| {
        let store = s.store.clone();
        async move {
            let row: (String, String) =
                sqlx::query_as("SELECT status, history FROM proven_tx_reqs WHERE txid = ?")
                    .bind(txid)
                    .fetch_one(store.pool())
                    .await
                    .unwrap();
            row
        }
    };
    let mut made: Vec<(String, (String, String), Vec<i64>)> = Vec::new();
    for _ in 0..3 {
        let txid = match made.last() {
            None => s.create(NOW, &[]).await,
            Some((parent, ..)) => s.child_of(parent, NOW, "unproven").await,
        };
        assert_eq!(s.status(&txid).await, "unproven");
        let own = history(txid.clone()).await;
        assert!(own.1.contains("submissionStarted"), "its own post: {own:?}");
        let coins = s.coins_of(&txid).await;
        made.push((txid, own, coins));
    }
    for (txid, own, coins) in &made {
        assert_eq!(&history(txid.clone()).await, own, "{txid}: written again");
        assert_eq!(s.abort_holding(txid, coins).await, ("refused", false));
    }
}

// ---------------------------------------------------------------------------
// Round 6: only a post of the payment, alone, can make it abortable again.
// ---------------------------------------------------------------------------

/// A queued payment `t` of the wallet's, never posted, and a receipt that
/// spends it: `t`, the coins it holds, the receipt's arguments and txid.
async fn queued_with_a_receipt_on_it(
    s: &Scene,
) -> (
    String,
    Vec<i64>,
    bsv_rs::wallet::InternalizeActionArgs,
    String,
) {
    let mut queued = pay(QUEUED, &[]);
    queued.outputs.as_mut().unwrap()[0].locking_script = anyone_lock().to_binary();
    let _ = s.wallet.create_action(queued, Some(ORIGIN)).await;
    let t = s.newest().await;
    let coins = s.coins_of(&t).await;
    let (args, receipt) = received_on(s, &t).await;
    (t, coins, args, receipt)
}

/// The send-waiting pass, `txid` alone due, answered `answer`.
async fn passes_over(s: &Scene, txid: &str, answer: Answer) {
    age_one(s, txid, 6 * 3600).await;
    s.answers(answer);
    let before = s.calls.load(SeqCst);
    let pass = s.store.send_waiting_transactions(Duration::from_secs(30));
    pass.await.unwrap();
    assert_eq!(s.calls.load(SeqCst), before + 1, "one post, of {txid}");
}

/// The words that keep a payment held, whoever says them.
const HOLDS: [Word; 3] = [Word::TimedOut, Word::Faults, Word::Orphan];

/// (a) TWO POSTS OF ONE PAYMENT OVERLAP. The first to report says a word
/// that keeps it held; the second, every broadcaster refusing, does not undo
/// that: only a post of it that was out alone does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_beside_another_post_does_not_undo_its_word() {
    let mut wrong = Vec::new();
    for (first, second) in [(Door::Create, Door::Pass), (Door::Pass, Door::SendWith)] {
        for word in HOLDS {
            for older_first in [true, false] {
                let name =
                    format!("{first:?} then {second:?}, {word:?}, older first {older_first}");
                let s = Arc::new(scene().await);
                let held = Answer::Each(word, word);
                let answers = match older_first {
                    true => [held, REFUSED],
                    false => [REFUSED, held],
                };
                let flight = two_in_flight(&s, first, second, answers).await;
                let t = flight.txid;
                let coins = s.coins_of(&t).await;
                let [older, newer] = flight.posts;
                let (one, other) = match older_first {
                    true => (older, newer),
                    false => (newer, older),
                };
                reports(&one.0, one.1).await;
                reports(&other.0, other.1).await;
                let after = s.abort_holding(&t, &coins).await;
                if after == ("refused", false) {
                    passes_over(&s, &t, REFUSED).await;
                }
                let alone = s.abort_holding(&t, &coins).await;
                println!("R6 (a) {name}: both reported {after:?}; a post alone {alone:?}");
                if (after, alone) != (("refused", false), ("aborted", true)) {
                    wrong.push(name);
                }
            }
        }
    }
    assert!(wrong.is_empty(), "undone beside another post: {wrong:#?}");
}

/// (b) THE SAME, the second post that of a bundle that carries the payment,
/// its broadcasters refusing the payment by name too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_in_a_bundles_post_does_not_undo_the_payments_word() {
    let mut wrong = Vec::new();
    for word in HOLDS {
        for bundle_starts_first in [true, false] {
            let name = format!("{word:?}, the bundle starts first {bundle_starts_first}");
            let s = Arc::new(scene().await);
            let (t, coins, args, _) = queued_with_a_receipt_on_it(&s).await;
            s.named_too.lock().unwrap().push(t.clone());
            let receive = |s: Arc<Scene>| {
                tokio::spawn(async move {
                    let _ = s.wallet.internalize_action(args, Some(ORIGIN)).await;
                })
            };
            let before = s.calls.load(SeqCst);
            let held = Answer::Each(word, word);
            let ((own_gate, own), (bundle_gate, bundle));
            if bundle_starts_first {
                bundle_gate = s.gate(REFUSED);
                own_gate = s.gate(held);
                bundle = receive(s.clone());
                assert!(s.until_posts(before + 1).await, "{name}: the bundle");
                age_one(&s, &t, 61).await;
                own = start(&s, Door::Pass, None);
            } else {
                own_gate = s.gate(held);
                bundle_gate = s.gate(REFUSED);
                age_one(&s, &t, 61).await;
                own = start(&s, Door::Pass, None);
                assert!(s.until_posts(before + 1).await, "{name}: its own");
                bundle = receive(s.clone());
            }
            assert!(s.until_posts(before + 2).await, "{name}: both are out");
            reports(&own_gate, own).await;
            reports(&bundle_gate, bundle).await;
            let after = s.abort_holding(&t, &coins).await;
            if after == ("refused", false) {
                passes_over(&s, &t, REFUSED).await;
            }
            let alone = s.abort_holding(&t, &coins).await;
            println!("R6 (b) {name}: both reported {after:?}; a post alone {alone:?}");
            if (after, alone) != (("refused", false), ("aborted", true)) {
                wrong.push(name);
            }
        }
    }
    assert!(wrong.is_empty(), "undone by a bundle's post: {wrong:#?}");
}

/// (c) A THIRD POST STARTS WHILE AN EARLIER ONE THAT CARRIES THE PAYMENT IS
/// ALIVE. Three posts of a receipt that spends the payment: the first
/// carries it and lasts; the second reports; the third starts when the
/// payment reads as taken, so its start does not mark it, and reports. The
/// first then reports a broadcaster the others did not reach, silent about
/// the payment: that one is on the payment's record, and only its own
/// refusal of the payment, posted alone, takes it off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_carrying_post_reports_on_the_payment_whatever_started_since() {
    let s = Arc::new(scene().await);
    let (t, coins, args, receipt) = queued_with_a_receipt_on_it(&s).await;
    let only = Answer::Only(Word::Refuses);
    let before = s.calls.load(SeqCst);
    let gate = s.gate(LOST);
    let first = {
        let s = s.clone();
        tokio::spawn(async move {
            let _ = s.wallet.internalize_action(args, Some(ORIGIN)).await;
        })
    };
    assert!(s.until_posts(before + 1).await, "the first post is out");
    passes_over(&s, &receipt, only).await;
    let request = |word: &'static str| {
        sqlx::query("UPDATE proven_tx_reqs SET status = ? WHERE txid = ?")
            .bind(word)
            .bind(t.clone())
            .execute(s.store.writer())
    };
    s.reads(&t, "unproven").await;
    request("unmined").await.unwrap();
    passes_over(&s, &receipt, only).await;
    s.reads(&t, "sending").await;
    request("unsent").await.unwrap();
    assert_eq!(s.abort_holding(&t, &coins).await, ("refused", false));
    reports(&gate, first).await;
    println!("R6 (c) all reported: {:?}", s.words(&t).await);
    passes_over(&s, &t, only).await;
    let one_reached = s.abort_holding(&t, &coins).await;
    println!("R6 (c) a post alone that reaches one of the two: {one_reached:?}");
    assert_eq!(one_reached, ("refused", false), "the other is not known");
    passes_over(&s, &t, REFUSED).await;
    assert_eq!(
        s.abort_holding(&t, &coins).await,
        ("refused", false),
        "the receipt's own posts carried it, one broadcaster silent about them"
    );
    passes_over(&s, &receipt, REFUSED).await;
    passes_over(&s, &t, REFUSED).await;
    assert_eq!(s.abort_holding(&t, &coins).await, ("aborted", true));
}

/// (d) A STORED `sendWith` WITH NOTHING LEFT TO SEND WRITES NO START: its one
/// handle moved on between the read and the write, so no post follows, and
/// the payment its bundle carried has no mark. The child reads as taken, and
/// holds it; with no take of the child it is abortable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_send_with_nothing_left_to_send_leaves_no_mark() {
    let (s, lands) = landing_scene().await;
    s.answers(TAKEN);
    let t = s.create(QUEUED, &[]).await;
    let coins = s.coins_of(&t).await;
    let child = s.child_of(&t, KEPT, "sending").await;
    let before = s.calls.load(SeqCst);
    let (s2, moved) = (s.clone(), child.clone());
    let landing: Landing = Box::pin(async move {
        s2.reads(&moved, "unproven").await;
        sqlx::query("UPDATE proven_tx_reqs SET status = 'unmined' WHERE txid = ?")
            .bind(&moved)
            .execute(s2.store.writer())
            .await
            .unwrap();
    });
    arm(&s, &lands, landing).await;
    runs(&s, Door::SendWith, &child).await;
    assert_eq!(s.status(&child).await, "unproven", "it moved on");
    assert_eq!(s.calls.load(SeqCst), before, "nothing is posted");
    for txid in [&t, &child] {
        let record = s.record(txid).await;
        println!("R6 (d) {record:?}");
        assert!(!record.written_as_leaving && !record.unanswered);
    }
    assert_eq!(s.abort_holding(&t, &coins).await, ("refused", false));
    s.reads(&child, "sending").await;
    sqlx::query("UPDATE proven_tx_reqs SET status = 'unsent' WHERE txid = ?")
        .bind(&child)
        .execute(s.store.writer())
        .await
        .unwrap();
    assert_eq!(s.abort_holding(&t, &coins).await, ("aborted", true));
}

// ---------------------------------------------------------------------------
// Round 7: a post with no guard is never alone, and leaves no other alone;
// and the record goes to a backup.
// ---------------------------------------------------------------------------

/// Every broadcaster's refusal of `txid`.
fn refusals(txid: &str) -> Vec<PostBeefResult> {
    let of = [txid.to_string()];
    vec![
        word(ARCADE, Word::Refuses, &of),
        word(TAAL, Word::Refuses, &of),
    ]
}

/// A host reports its own post of `txid`, every broadcaster refusing, over
/// the storage trait and with no guard.
async fn host_reports(s: &Scene, txid: &str) {
    let outcome = bsv_wallet_toolbox_rs::storage::BroadcastOutcome::InvalidTx {
        details: vec!["465".to_string()],
    };
    let words = refusals(txid);
    let told = s
        .store
        .update_transaction_status_after_post(txid, &outcome, &words, None);
    told.await.unwrap();
}

/// A host makes, signs and starts a post over the storage trait, with no
/// guard: a payment on the change of `t`, whose bundle carries `t` whole.
/// Its txid. (The row of `t` reads `unproven` meanwhile, as in `child_of`.)
async fn host_starts_a_child_of(s: &Scene, t: &str) -> String {
    use bsv_rs::script::LockingScript;
    use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
    use bsv_wallet_toolbox_rs::storage::{
        CreateActionDoor, SignAndProcess, StorageCreateActionResult,
    };
    use bsv_wallet_toolbox_rs::wallet::{SignerInput, WalletSigner};
    let sign = |made: &StorageCreateActionResult| {
        let inputs = made.inputs.iter().map(|i| {
            let source = bsv_rs::Txid::from_hex(&i.source_txid).unwrap();
            TransactionInput::new(source, i.source_vout)
        });
        let mut outputs: Vec<_> = made.outputs.iter().collect();
        outputs.sort_by_key(|o| o.vout);
        let outputs = outputs.iter().map(|o| {
            let script = match o.locking_script.as_str() {
                "" => common::other_lock(),
                script => LockingScript::from_hex(script).unwrap(),
            };
            TransactionOutput::new(o.satoshis, script)
        });
        let unsigned = Transaction::with_params(1, inputs.collect(), outputs.collect(), 0);
        let keys = made.inputs.iter().map(|i| SignerInput {
            vin: i.vin,
            source_txid: i.source_txid.clone(),
            source_vout: i.source_vout,
            satoshis: i.source_satoshis,
            source_locking_script: Some(hex::decode(&i.source_locking_script).unwrap()),
            unlocking_script: None,
            derivation_prefix: i.derivation_prefix.clone(),
            derivation_suffix: i.derivation_suffix.clone(),
            sender_identity_key: i.sender_identity_key.clone(),
        });
        WalletSigner::new(Some(s.root.clone())).sign_transaction(
            &unsigned.to_binary(),
            &keys.collect::<Vec<_>>(),
            &bsv_rs::wallet::ProtoWallet::new(Some(s.root.clone())),
        )
    };
    let (args, id) = s.spending_change_of(t, NOW).await;
    let process = StorageProcessActionArgs {
        is_new_tx: true,
        is_send_with: false,
        send_with: vec![],
        ..send_alone(t)
    };
    let ids = [id];
    let door = CreateActionDoor {
        offer: Some(&ids),
        must_spend: &ids,
        sign_and_process: Some(SignAndProcess {
            sign: &sign,
            process,
        }),
    };
    s.reads(t, "unproven").await;
    let done = s.store.create_action_at_door(&s.auth, args, door).await;
    s.reads(t, "sending").await;
    let done = done.map_err(|e| e.into_error()).unwrap();
    done.processed.unwrap().txid
}

/// A payment that `door`, a path inside the store, posts, out at the
/// broadcasters: its txid, the coins it holds, the post's gate and task.
async fn one_out(
    s: &Arc<Scene>,
    door: Door,
    answer: Answer,
) -> (String, Vec<i64>, Arc<Semaphore>, JoinHandle<()>) {
    let made = match door {
        Door::SendWith => Some(s.create(KEPT, &[]).await),
        Door::Create => None,
        _ => Some(s.create(QUEUED, &[]).await),
    };
    s.aged(61).await;
    let gate = s.gate(answer);
    let before = s.calls.load(SeqCst);
    let task = start(s, door, made.clone());
    assert!(s.until_posts(before + 1).await, "{door:?} posts");
    let txid = match made {
        Some(txid) => txid,
        None => s.newest().await,
    };
    let coins = s.coins_of(&txid).await;
    (txid, coins, gate, task)
}

/// (1) AN UNGUARDED START LEAVES NO OTHER POST ALONE. While a post of the
/// payment is out, a host starts one whose bundle carries the payment, with
/// no guard. In both orders of report, every broadcaster refusing in each:
/// the abort is refused until a post of the payment, alone, is refused, and
/// one of the child, which carried it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_with_no_guard_leaves_no_other_post_alone() {
    let mut wrong = Vec::new();
    for door in [Door::Pass, Door::SendWith, Door::Announce, Door::Create] {
        for host_first in [true, false] {
            let s = Arc::new(scene().await);
            let (t, coins, gate, task) = one_out(&s, door, REFUSED).await;
            let child = host_starts_a_child_of(&s, &t).await;
            let both = s.abort_holding(&t, &coins).await;
            let (one, other);
            if host_first {
                host_reports(&s, &child).await;
                one = s.abort_holding(&t, &coins).await;
                reports(&gate, task).await;
                other = s.abort_holding(&t, &coins).await;
            } else {
                reports(&gate, task).await;
                one = s.abort_holding(&t, &coins).await;
                host_reports(&s, &child).await;
                other = s.abort_holding(&t, &coins).await;
            }
            if other == ("refused", false) {
                passes_over(&s, &t, REFUSED).await;
            }
            let alone = s.abort_holding(&t, &coins).await;
            let name = format!("{door:?}, the host reports first {host_first}");
            // The host's post of the child was under no guard: a post of the
            // child alone, refused, lets both go.
            passes_over(&s, &child, REFUSED).await;
            passes_over(&s, &t, REFUSED).await;
            let settled = s.abort_holding(&t, &coins).await;
            let held = [both, one, other, alone] == [("refused", false); 4];
            println!("R7 (1) {name}: both out {both:?}; one reported {one:?}; both {other:?}; a post alone {alone:?}; and one of the child {settled:?}");
            if !held || settled != ("aborted", true) {
                wrong.push(name);
            }
        }
    }
    assert!(wrong.is_empty(), "alone beside a host's post: {wrong:#?}");
}

/// (2) AN UNGUARDED REPORT IS NEVER SOLO. While a post of the payment is
/// out, a host reports one of its own, every broadcaster refusing, with no
/// guard; the post that was out then ends with no words, or is refused too.
/// Only a post of the payment that held a guard of its own frees it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_report_with_no_guard_is_never_solo() {
    let mut wrong = Vec::new();
    for door in [Door::Pass, Door::SendWith, Door::Announce, Door::Create] {
        for erred in [true, false] {
            let s = Arc::new(scene().await);
            let (t, coins, gate, task) = one_out(&s, door, Answer::CallErrs).await;
            host_reports(&s, &t).await;
            let out = s.abort_holding(&t, &coins).await;
            if erred {
                reports(&gate, task).await;
            } else {
                task.abort();
                let _ = task.await;
            }
            let ended = s.abort_holding(&t, &coins).await;
            host_reports(&s, &t).await;
            let again = s.abort_holding(&t, &coins).await;
            if again == ("refused", false) {
                passes_over(&s, &t, REFUSED).await;
            }
            let alone = s.abort_holding(&t, &coins).await;
            let name = format!("{door:?}, its call erred {erred}");
            println!("R7 (2) {name}: out {out:?}; ended {ended:?}; reported again {again:?}; a post alone {alone:?}");
            let held = [out, ended, again] == [("refused", false); 3];
            if !held || alone != ("aborted", true) {
                wrong.push(name);
            }
        }
    }
    assert!(wrong.is_empty(), "freed by a host's report: {wrong:#?}");
}

/// (6) THE RECORD GOES TO A BACKUP. A payment the backup holds is written as
/// leaving after the last sync, carried by a receipt or by a post of its
/// own, and its answer is lost. The write of the start moves the stamp of
/// its request, and so does the write of the words; after `set_active` the
/// backup refuses the abort as the store did.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_switch_to_a_backup_carries_the_record() {
    use bsv_wallet_toolbox_rs::managers::WalletStorageManager;
    let mut wrong = Vec::new();
    for by in ["a receipt that carries it", "the pass", "a stored sendWith"] {
        let s = Arc::new(scene().await);
        let (t, coins, args, _) = match by {
            "a stored sendWith" => {
                let t = s.create(KEPT, &[]).await;
                let coins = s.coins_of(&t).await;
                let (args, receipt) = received_on(&s, &t).await;
                (t, coins, args, receipt)
            }
            _ => queued_with_a_receipt_on_it(&s).await,
        };
        s.aged(61).await;
        let backup = StorageSqlx::in_memory().await.unwrap();
        let key = PrivateKey::random().public_key().to_hex();
        backup.migrate("backup", &key).await.unwrap();
        backup.make_available().await.unwrap();
        with_and_without::on(backup.writer()).await;
        let identity = s.auth.identity_key.clone();
        for store in [&s.store, &backup] {
            let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
            let active = store.update_user_active_storage(user.user_id, &identity);
            active.await.unwrap();
        }
        let manager = WalletStorageManager::new(
            identity.clone(),
            Some(Arc::new(s.store.clone())),
            Some(vec![Arc::new(backup.clone())]),
        );
        manager.make_available().await.unwrap();
        manager.update_backups().await.unwrap();
        let stamp = || async {
            let read = sqlx::query_scalar("SELECT updated_at FROM proven_tx_reqs WHERE txid = ?");
            let stamp: chrono::DateTime<chrono::Utc> =
                read.bind(&t).fetch_one(s.store.pool()).await.unwrap();
            stamp
        };
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let (synced, before) = (stamp().await, s.calls.load(SeqCst));
        let gate = s.gate(LOST);
        let task = match by {
            "a receipt that carries it" => {
                let s = s.clone();
                tokio::spawn(async move {
                    let _ = s.wallet.internalize_action(args, Some(ORIGIN)).await;
                })
            }
            "the pass" => start(&s, Door::Pass, None),
            _ => start(&s, Door::SendWith, Some(t.clone())),
        };
        assert!(s.until_posts(before + 1).await, "{by}: posts");
        let started = stamp().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        reports(&gate, task).await;
        let told = stamp().await;
        let here = s.abort_holding(&t, &coins).await.0;
        manager.set_active(&key).await.unwrap();
        let auth = manager.get_auth(false).await.unwrap();
        let there = manager.post_record(&auth, &t).await.unwrap();
        let ask = AbortActionArgs {
            reference: t.clone(),
        };
        let aborted = manager.abort_action(&auth, ask).await;
        s.answers.heard(&aborted);
        let aborted = aborted.is_ok();
        println!("R7 (6) {by}: moved by the start {}, by the words {}; here {here}; there {there:?}, aborted {aborted}", started > synced, told > started);
        let moved = started > synced && told > started;
        if !moved || here != "refused" || aborted || there != s.record(&t).await {
            wrong.push(by);
        }
    }
    assert!(wrong.is_empty(), "not carried to the backup: {wrong:#?}");
}

/// THE RECORD OF WHAT EACH SERVICE SAID IS NO GROUND OF THE ABORT (#1094):
/// every scene here, with it, without it and with one that says all.
mod the_abort_answers_the_same_with_and_without_the_record {
    use super::*;

    const SCENES: &[(&str, fn())] = scenes![
        the_abort_by_what_the_post_left,
        only_a_definitive_refusal_keeps_nothing,
        a_later_refusal_replaces_a_broadcasters_silence,
        a_post_with_no_words_is_settled_by_the_next_posts_words,
        a_parent_and_child_sent_together_and_refused_are_aborted,
        a_payment_carried_by_anothers_post_waits_for_its_own_offer,
        a_post_cut_off_is_open_until_the_next_posts_words,
        a_post_in_flight_now_reads_apart_from_one_not_answered,
        what_keeps_a_refused_payment_from_its_abort,
        every_path_records_each_broadcaster_it_tried,
        the_post_record_read,
        a_payment_with_a_post_in_flight_is_not_aborted,
        a_post_in_flight_that_is_then_taken_finds_its_payment_standing,
        a_dropped_post_does_not_hold_its_payment,
        an_abort_ahead_of_the_words_write_is_refused,
        an_abort_that_commits_after_a_path_read_its_request_ends_the_post,
        an_ancestors_abort_that_commits_after_a_path_read_its_request_ends_the_post,
        the_wallets_post_holds_a_grandparent_from_its_start,
        services_set_in_the_middle_of_a_receipt_post_only_in_flight,
        a_bundle_out_with_a_post_of_what_it_carries_reports_on_it,
        a_carried_payment_that_was_taken_gets_no_record_write,
        a_refusal_beside_another_post_does_not_undo_its_word,
        a_refusal_in_a_bundles_post_does_not_undo_the_payments_word,
        a_carrying_post_reports_on_the_payment_whatever_started_since,
        a_stored_send_with_nothing_left_to_send_leaves_no_mark,
        a_start_with_no_guard_leaves_no_other_post_alone,
        a_report_with_no_guard_is_never_solo,
        a_switch_to_a_backup_carries_the_record
    ];

    fn part(part: usize) {
        the_same_in_part(include_str!("abort_post_record_tests.rs"), SCENES, part, 3);
    }

    #[test]
    fn in_a_third_of_the_scenes() {
        part(0);
    }

    #[test]
    fn in_another_third_of_the_scenes() {
        part(1);
    }

    #[test]
    fn in_the_last_third_of_the_scenes() {
        part(2);
    }
}
