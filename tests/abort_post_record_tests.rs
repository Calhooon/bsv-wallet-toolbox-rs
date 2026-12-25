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

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::ChainTracker;
use bsv_rs::wallet::{
    AbortActionArgs, CreateActionArgs, CreateActionOptions, CreateActionOutput, SignActionArgs,
    WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::{
    BlockHeader, BroadcastStatus, FiatCurrency, GetBeefResult, GetMerklePathResult, GetRawTxResult,
    GetUtxoStatusOutputFormat, GetUtxoStatusResult, NLockTimeInput, PostBeefResult,
    PostTxResultForTxid, UtxoVerdict, WalletServices,
};
use bsv_wallet_toolbox_rs::storage::{
    AuthId, MonitorStorage, PostRecord, StorageProcessActionArgs, WalletStorageReader,
};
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
    /// An answer that names another transaction only.
    NamesAnother,
}

/// What a post is answered: each broadcaster's word, or the call's error.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Answer {
    Each(Word, Word),
    CallErrs,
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
                ..entry(t, "error", "DOUBLE_SPEND_ATTEMPTED")
            }),
        ),
        Word::Orphan => (
            "error",
            None,
            each(&|t| PostTxResultForTxid {
                orphan_mempool: true,
                ..entry(t, "error", "SEEN_IN_ORPHAN_MEMPOOL")
            }),
        ),
        Word::TimedOut => ("error", Some("timed out"), vec![]),
        Word::RateLimited => ("error", Some("429 Too Many Requests"), vec![]),
        Word::NamesAnother => (
            "error",
            None,
            vec![entry(&"ab".repeat(32), "465", "Fee too low")],
        ),
    };
    PostBeefResult {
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
}

#[async_trait]
impl WalletServices for Net {
    async fn post_beef(&self, _beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        match *self.answer.lock().unwrap() {
            Answer::CallErrs => Err(bsv_wallet_toolbox_rs::Error::NetworkError(
                "connection reset".to_string(),
            )),
            Answer::Each(a, b) => Ok(vec![word(ARCADE, a, txids), word(TAAL, b, txids)]),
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
    auth: AuthId,
    store: StorageSqlx,
    wallet: Wallet<StorageSqlx, Net>,
    answer: Arc<Mutex<Answer>>,
}

/// A wallet with three proven coins of its own, one an action.
async fn scene() -> Scene {
    let store = StorageSqlx::in_memory().await.unwrap();
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    store.migrate("abort", &identity).await.unwrap();
    store.make_available().await.unwrap();
    let answer = Arc::new(Mutex::new(Answer::Each(Word::Takes, Word::Takes)));
    let services = Net {
        inner: MockWalletServices::builder()
            .broadcaster_statuses(vec![("arc".to_string(), BroadcastStatus::Unknown)])
            .build(),
        answer: answer.clone(),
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
        auth: AuthId::with_user_id(&identity, user.user_id),
        store,
        wallet,
        answer,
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
        self.store
            .send_waiting_transactions(Duration::from_secs(1))
            .await
            .unwrap();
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
        let answer = match self.wallet.abort_action(args, Some(ORIGIN)).await {
            Ok(done) if done.aborted => "aborted",
            Ok(_) => "left",
            Err(bsv_rs::Error::AbortAccepted(_)) => "refused",
            Err(other) => panic!("not the typed refusal: {other}"),
        };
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
        (answer, free)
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

/// A broadcaster that was silent and refuses the next post keeps nothing; one
/// post with no answer is never settled by another's.
#[tokio::test]
async fn a_later_refusal_settles_its_own_broadcaster_and_no_lost_post() {
    let s = scene().await;
    let txid = payment(&s, State::ByTheMonitor(ONE_SILENT)).await;
    s.answers(REFUSED);
    s.send_waiting().await;
    assert_eq!(s.abort(&txid).await, ("aborted", true));

    let s = scene().await;
    let txid = payment(&s, State::ByTheMonitor(Answer::CallErrs)).await;
    s.answers(REFUSED);
    s.send_waiting().await;
    assert_eq!(s.abort(&txid).await, ("refused", false));
}

/// A payment whose bytes left again inside the bundle of one built on it is
/// refused though both broadcasters refused its own post: no answer of the
/// later post names it. (The door builds only on a payment a broadcaster
/// took; the row is turned `unproven` and back by hand, as a version from
/// before the held word left one.)
#[tokio::test]
async fn a_payment_carried_by_anothers_post_is_refused() {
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
    assert_ne!(s.newest().await, parent, "the payment built on it");
    word("sending").await.unwrap();
    let record = s.record(&parent).await;
    assert!(record.unanswered && record.answers.iter().all(|a| a.keeps_nothing));
    let args = AbortActionArgs {
        reference: parent.clone(),
    };
    let refused = s.wallet.abort_action(args, Some(ORIGIN)).await;
    assert!(matches!(refused, Err(bsv_rs::Error::AbortAccepted(_))));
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
    assert!(record.written_as_leaving && !record.unanswered && record.may_have_left());
    let read: Vec<_> = record
        .answers
        .iter()
        .map(|a| (a.broadcaster.as_str(), a.answer.as_str(), a.keeps_nothing))
        .collect();
    assert_eq!(
        read,
        [(ARCADE, "465", true), (TAAL, "timed out", false)],
        "each broadcaster's newest answer"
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

    let lost = payment(&s, State::Posted(Answer::CallErrs)).await;
    let record = s.record(&lost).await;
    assert!(record.written_as_leaving && record.unanswered && record.answers.is_empty());

    let unknown = s.store.post_record(&s.auth, &"cd".repeat(32)).await;
    assert!(matches!(
        unknown,
        Err(bsv_wallet_toolbox_rs::Error::NotFound { .. })
    ));
}
