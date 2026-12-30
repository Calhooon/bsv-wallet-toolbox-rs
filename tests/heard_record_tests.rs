//! The record of what each service said of a payment (#1094, `heard` in the
//! history of its request), as the posts of a store leave it: the crate's own
//! `Services` over the REAL LADDER (`common/real_ladder.rs`).

#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/bundle.rs"]
mod bundle;
#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/real_ladder.rs"]
mod real_ladder;
#[path = "common/sendwith_seed.rs"]
mod seed;
#[path = "common/with_and_without.rs"]
mod with_and_without;

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::ChainTracker;
use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::benchmark_support::{LoopbackAnswer, LoopbackTable};
use bsv_wallet_toolbox_rs::monitor::ArcadeEventsTask;
use bsv_wallet_toolbox_rs::services::providers::arcade::ArcadeStatusEvent;
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::storage::MonitorStorage;
use bsv_wallet_toolbox_rs::{
    HeardKind, Result, SentMay, ServiceSaid, StorageSqlx, Wallet, WalletStorageManager,
    WalletStorageProvider, WalletStorageReader, WalletStorageWriter,
};
use real_ladder::*;
use serde_json::{json, Value};

/// Every rung of the mode with Arcade is posted to.
const ALL: (Mode, PostBeefMode) = (Mode::Arcade, PostBeefMode::PromiseAll);
/// The rungs are tried one after the other until one takes it.
const ONE_BY_ONE: (Mode, PostBeefMode) = (Mode::Arcade, PostBeefMode::UntilSuccess);

/// The record on the request of `txid`; null where there is none.
async fn heard(store: &StorageSqlx, txid: &str) -> Value {
    let history: String = sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    serde_json::from_str::<Value>(&history).unwrap()["heard"].clone()
}

/// The names on record, sorted.
fn named(record: &Value) -> Vec<&str> {
    let services = record.as_object().into_iter().flatten();
    services.map(|(name, _)| name.as_str()).collect()
}

/// Which of its fields each service has.
fn fields(record: &Value) -> Vec<Vec<&str>> {
    record.as_object().unwrap().values().map(named).collect()
}

/// The ladder's own services, as a host wraps them.
struct Host {
    inner: Services,
    /// Whether it lists where it posts.
    lists: bool,
    /// The post never returns, as a kill leaves it.
    never: bool,
    store: StorageSqlx,
    /// The record of the newest request, read as the bytes leave.
    at_the_post: Arc<Mutex<Vec<Value>>>,
}

#[async_trait]
impl WalletServices for Host {
    fn post_instances(&self) -> Option<Vec<PostInstance>> {
        self.lists.then(|| self.inner.post_instances()).flatten()
    }
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        let record = heard(&self.store, txids.last().unwrap()).await;
        self.at_the_post.lock().unwrap().push(record);
        if self.never {
            std::future::pending::<()>().await;
        }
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
        let asked = self
            .inner
            .get_utxo_status(output, format, outpoint, use_next);
        asked.await
    }
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        use_next: bool,
    ) -> Result<GetStatusForTxidsResult> {
        self.inner.get_status_for_txids(txids, use_next).await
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

/// A queued payment, and a host's services over a ladder that answers `says`.
async fn queued(lists: bool, never: bool, says: Says) -> (Payment, Host) {
    let p = payment(ALL, true, &|_| Says::Silent).await;
    let host = Host {
        inner: services(ALL, &|_| says, &p.txid).0,
        lists,
        never,
        store: p.store.clone(),
        at_the_post: Arc::default(),
    };
    (p, host)
}

const THREE: [&str; 3] = ["Arcade", "Bitails", "WhatsOnChain"];

/// What is kept of each of [`THREE`] after [`Says::Refuses`]. Arcade's there
/// is an HTTP 465, no form its refusal of a post has: it is unclear.
fn refused() -> [Vec<&'static str>; 3] {
    let clear = vec!["firstRefusal", "last", "postedAt"];
    [clear[1..].to_vec(), clear.clone(), clear]
}

/// Row 1. As the bytes leave, the record names each service they go to, out
/// and with no word, by the pass and by the wallet's own door; the report
/// takes `out` away and gives each its words.
#[tokio::test]
async fn the_record_names_each_service_before_the_bytes_leave() {
    let (p, host) = queued(true, false, Says::Refuses).await;
    let seen = host.at_the_post.clone();
    p.store.set_services(Arc::new(host));
    p.last_posted_a_day_ago().await;
    p.pass().await;
    let (_, host) = queued(true, false, Says::Refuses).await;
    let store = StorageSqlx::in_memory().await.unwrap();
    let door = by_the_door(
        &store,
        Host {
            store: store.clone(),
            ..host
        },
    )
    .await;
    for (seen, store, txid) in [(seen, &p.store, &p.txid), (door.1, &store, &door.0)] {
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1);
        assert_eq!(named(&seen[0]), THREE);
        assert_eq!(fields(&seen[0]), [["out"]; 3]);
        let after = heard(store, txid).await;
        assert_eq!(named(&after), THREE);
        assert_eq!(fields(&after), refused());
        for name in THREE {
            assert_eq!(after[name]["postedAt"], seen[0][name]["out"], "{name}");
        }
    }
}

/// `createAction` through `host` over `store`, which is new: the payment and
/// what the host read.
async fn by_the_door(store: &StorageSqlx, host: Host) -> (String, Arc<Mutex<Vec<Value>>>) {
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    store.migrate("door", &identity).await.unwrap();
    store.make_available().await.unwrap();
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    seed::seed_coins(store, &root, user.user_id, 1, 9500).await;
    let seen = host.at_the_post.clone();
    let wallet = Wallet::new(Some(root), store.clone(), host).await.unwrap();
    let _ = wallet.create_action(pay(false), Some(ORIGIN)).await;
    let txid = sqlx::query_scalar("SELECT txid FROM transactions WHERE is_outgoing = 1")
        .fetch_one(store.pool())
        .await
        .unwrap();
    (txid, seen)
}

/// Row 2. The start is written and the call is cut off: a store opened again
/// reads which services it was out to. The next post finds it still out.
#[tokio::test]
async fn a_post_cut_off_leaves_the_names_it_was_out_to() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("wallet.db");
    let path = path.to_str().unwrap();
    let store = StorageSqlx::open(path).await.unwrap();
    let mut p = payment_in(store, ALL, true, &|_| Says::Silent).await;
    let host = Host {
        inner: services(ALL, &|_| Says::Takes, &p.txid).0,
        lists: true,
        never: true,
        store: p.store.clone(),
        at_the_post: Arc::default(),
    };
    let seen = host.at_the_post.clone();
    p.store.set_services(Arc::new(host));
    p.last_posted_a_day_ago().await;
    {
        let posting = p.store.send_waiting_transactions(Duration::from_secs(1));
        tokio::pin!(posting);
        while seen.lock().unwrap().is_empty() {
            let step = Duration::from_millis(20);
            let cut = tokio::time::timeout(step, &mut posting).await;
            assert!(cut.is_err(), "the post does not return");
        }
    }
    p.store = StorageSqlx::open(path).await.unwrap();
    p.store.make_available().await.unwrap();
    let left = heard(&p.store, &p.txid).await;
    assert_eq!(named(&left), THREE);
    assert_eq!(fields(&left), [["out"]; 3]);

    p.posted(ONE_BY_ONE, &|_| Says::Takes).await;
    let after = heard(&p.store, &p.txid).await;
    assert_eq!(named(&after["Arcade"]), ["last", "lastTake", "postedAt"]);
    // Not called this time, and posted to by the one that was cut off.
    for name in ["Bitails", "WhatsOnChain"] {
        assert_eq!(after[name], json!({"postedAt": left[name]["out"]}));
    }
}

/// Row 4. The first of them takes it and no other is called: it alone is on
/// record.
#[tokio::test]
async fn a_service_that_was_not_called_is_not_on_record() {
    let p = payment(ONE_BY_ONE, true, &|_| Says::Takes).await;
    p.posted(ONE_BY_ONE, &|_| Says::Takes).await;
    let record = heard(&p.store, &p.txid).await;
    assert_eq!(named(&record), ["Arcade"]);
    assert_eq!(record["Arcade"]["lastTake"]["kind"], "seenByANode");
    assert_eq!(record["Arcade"]["lastTake"]["word"], "seenOnNetwork");
}

/// Row 14. A sync carries the record to a second store as it is, and the
/// newer copy stands there.
#[tokio::test]
async fn a_sync_carries_the_record_as_it_is() {
    let p = payment(ALL, true, &|_| Says::Silent).await;
    p.posted(ALL, &|_| Says::Refuses).await;
    let backup = StorageSqlx::in_memory().await.unwrap();
    let key = PrivateKey::random().public_key().to_hex();
    backup.migrate("backup", &key).await.unwrap();
    backup.make_available().await.unwrap();
    let identity = &p.auth.identity_key;
    for store in [&p.store, &backup] {
        let (user, _) = store.find_or_insert_user(identity).await.unwrap();
        let active = store.update_user_active_storage(user.user_id, identity);
        active.await.unwrap();
    }
    let manager = WalletStorageManager::new(
        identity.clone(),
        Some(Arc::new(p.store.clone()) as Arc<dyn MonitorStorage>),
        Some(vec![Arc::new(backup.clone())]),
    );
    manager.make_available().await.unwrap();
    manager.update_backups().await.unwrap();
    let first = heard(&p.store, &p.txid).await;
    assert_eq!(named(&first), THREE);
    assert_eq!(heard(&backup, &p.txid).await, first);

    tokio::time::sleep(Duration::from_millis(1100)).await;
    p.posted(ALL, &|place| {
        [Says::Takes, Says::Refuses][usize::from(place > 0)]
    })
    .await;
    manager.update_backups().await.unwrap();
    let second = heard(&p.store, &p.txid).await;
    assert_ne!(second, first);
    assert_eq!(heard(&backup, &p.txid).await, second);
}

/// Row 16. Another's child whose bundle carries the payment whole: what is
/// kept of the payment is its own entries. Named beside the child it has a
/// word of every service; only carried, the explorers were never sent it, and
/// Arcade, which took the bundle, is asked about each member.
#[tokio::test]
async fn a_carried_payment_has_a_record_of_its_own_entries() {
    for named_too in [true, false] {
        let p = payment(ALL, true, &|_| Says::Silent).await;
        let (beef, child) = child_of(&p).await;
        let mut txids = vec![child.clone()];
        if named_too {
            txids.insert(0, p.txid.clone());
        }
        let (services, table) = services(ALL, &|_| Says::Has, &child);
        let batch = json!({"submitted": 2, "duplicates": 0, "total": 2});
        table.on("POST", ARCADE, "/txs", LoopbackAnswer::json(202, &batch));
        for txid in [&p.txid, &child] {
            let word = if *txid == child {
                "SEEN_ON_NETWORK"
            } else {
                "RECEIVED"
            };
            let document = json!({"txid": txid, "txStatus": word});
            let path = format!("/tx/{txid}");
            table.on("GET", ARCADE, &path, LoopbackAnswer::json(200, &document));
        }
        p.store.set_services(Arc::new(services));
        let services = bsv_wallet_toolbox_rs::WalletStorageReader::get_services(&p.store).unwrap();
        let post = p.store.host_post(&beef, &txids).await.unwrap();
        let out = if named_too { &THREE[..] } else { &THREE[..1] };
        assert_eq!(named(&heard(&p.store, &p.txid).await), out);
        let words = services.post_beef(&beef, &txids).await.unwrap();
        post.report(&words).await.unwrap();
        let record = heard(&p.store, &p.txid).await;
        if named_too {
            assert_eq!(named(&record), THREE);
            assert_eq!(record["Arcade"]["last"]["kind"], "taken");
            assert_eq!(record["Bitails"]["last"]["kind"], "seenByANode");
        } else {
            assert_eq!(named(&record), ["Arcade"]);
            assert_eq!(record["Arcade"]["last"]["kind"], "taken");
            assert_eq!(named(&record["Arcade"]), ["last", "lastTake", "postedAt"]);
        }
    }
}

/// Row 17. Services that do not say where they post: nothing is out to
/// anybody by name, and the names come with the answers.
#[tokio::test]
async fn services_that_list_no_names_are_named_by_their_answers() {
    let (p, host) = queued(false, false, Says::Refuses).await;
    let seen = host.at_the_post.clone();
    p.store.set_services(Arc::new(host));
    p.last_posted_a_day_ago().await;
    p.pass().await;
    assert_eq!(*seen.lock().unwrap(), [Value::Null]);
    let record = heard(&p.store, &p.txid).await;
    assert_eq!(named(&record), THREE);
    assert_eq!(fields(&record), refused());
}

/// ARC's double spend of ANOTHER transaction, met by the send-waiting pass:
/// the payment stands as it did, no rival is queued for it and its offer is
/// not counted.
#[tokio::test]
async fn a_double_spend_of_another_transaction_moves_nothing_of_the_payment() {
    let ladder = (Mode::Classic, PostBeefMode::UntilSuccess);
    let p = payment(ladder, true, &|_| Says::Silent).await;
    let before = status_of(&p).await;
    let (other, rival) = ("bb".repeat(32), "cc".repeat(32));
    let word = json!({"txid": other, "txStatus": "DOUBLE_SPEND_ATTEMPTED",
        "competingTxs": [rival]});
    let table = LoopbackTable::new();
    table.on("POST", TAAL, "/v1/tx", LoopbackAnswer::json(200, &word));
    p.store.set_services(Arc::new(over(ladder, &table)));
    p.last_posted_a_day_ago().await;
    p.pass().await;
    assert!(posts(&table) > 0);
    let history: String = sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
        .bind(&p.txid)
        .fetch_one(p.store.pool())
        .await
        .unwrap();
    let history: Value = serde_json::from_str(&history).unwrap();
    assert_eq!(history["competitorsQueued"], Value::Null);
    assert_eq!(history["heard"]["TAAL"]["last"]["kind"], "unclear");
    assert_eq!(status_of(&p).await, before);
    assert_eq!(p.abort().await, HELD);
}

/// Of the services of `p` Arcade alone answers from now on, and that alone.
fn arcade_answers(p: &Payment, method: &str, answer: LoopbackAnswer) -> Arc<LoopbackTable> {
    let table = LoopbackTable::new();
    let path = match method {
        "POST" => "/tx".to_string(),
        _ => format!("/tx/{}", p.txid),
    };
    table.on(method, ARCADE, &path, answer);
    p.store.set_services(Arc::new(over(ONE_BY_ONE, &table)));
    table
}

/// A payment that Arcade alone took, with the word `RECEIVED`.
async fn received() -> Payment {
    let p = payment(ONE_BY_ONE, true, &|_| Says::Silent).await;
    let word = json!({"txid": p.txid, "txStatus": "RECEIVED"});
    arcade_answers(&p, "POST", LoopbackAnswer::json(202, &word));
    p.last_posted_a_day_ago().await;
    p.pass().await;
    let record = heard(&p.store, &p.txid).await;
    assert_eq!(named(&record), ["Arcade"]);
    assert_eq!(record["Arcade"]["last"]["word"], "received");
    p
}

/// Arcade's stream pushes `word` of `txid`, with the code and the text it has.
async fn pushed(p: &Payment, txid: &str, word: &str, code: Option<u16>, text: Option<&str>) {
    let event = ArcadeStatusEvent {
        txid: txid.to_string(),
        tx_status: word.to_string(),
        timestamp: None,
        block_hash: None,
        block_height: None,
        merkle_path: None,
        extra_info: text.map(str::to_string),
        status_code: code,
        competing_txs: None,
        event_id: None,
    };
    ArcadeEventsTask::apply_event(&p.store, &event, &AtomicBool::new(false))
        .await
        .unwrap();
}

/// The stamp of the request, as it is stored.
async fn stamp(p: &Payment) -> String {
    sqlx::query_scalar("SELECT CAST(updated_at AS TEXT) FROM proven_tx_reqs WHERE txid = ?")
        .bind(&p.txid)
        .fetch_one(p.store.pool())
        .await
        .unwrap()
}

/// Row 44. Every word Arcade's stream can push is the service's last answer,
/// of the kind the same word has in the answer to a post; a take is its last
/// take too, and a refusal its first refusal.
#[tokio::test]
async fn every_pushed_word_is_kept_as_its_kind() {
    let mut wrong = Vec::new();
    for (word, code, text, kind) in [
        ("RECEIVED", None, None, "taken"),
        ("SENT_TO_NETWORK", None, None, "taken"),
        ("ACCEPTED_BY_NETWORK", None, None, "taken"),
        ("PENDING_RETRY", None, None, "taken"),
        ("SEEN_ON_NETWORK", None, None, "seenByANode"),
        ("seen_multiple_nodes", None, None, "seenByANode"),
        ("STUMP_PROCESSING", None, None, "mined"),
        ("MINED", None, None, "mined"),
        ("IMMUTABLE", None, None, "mined"),
        ("DOUBLE_SPEND_ATTEMPTED", None, Some("why"), "doubleSpend"),
        ("REJECTED", Some(460), Some("why"), "refused"),
        ("REJECTED", Some(461), Some("why"), "invalid"),
        ("rejected", Some(465), Some("why"), "feeOrPolicy"),
        ("REJECTED", Some(466), Some("why"), "doubleSpend"),
        ("REJECTED", Some(467), Some("why"), "refused"),
        (
            "REJECTED",
            Some(465),
            Some("validation timed out"),
            "feeOrPolicy",
        ),
        ("REJECTED", Some(476), Some("why"), "refused"),
        ("REJECTED", Some(0), Some("why"), "refused"),
        ("REJECTED", None, Some("why"), "refused"),
        ("SEEN_IN_ORPHAN_MEMPOOL", None, None, "missingInputs"),
        ("UNKNOWN", None, None, "unclear"),
        ("QUEUED", None, None, "unclear"),
        ("NO_WORD_OF_ARCADES", None, Some("why"), "unclear"),
    ] {
        let p = received().await;
        let before = heard(&p.store, &p.txid).await;
        let at = stamp(&p).await;
        pushed(&p, &p.txid, word, code, text).await;
        let after = heard(&p.store, &p.txid).await;
        let arcade = &after["Arcade"];
        let refuses = ["doubleSpend", "refused", "invalid", "feeOrPolicy"].contains(&kind);
        let takes = ["taken", "seenByANode", "mined"].contains(&kind);
        let is = arcade["last"]["kind"] == kind
            && named(&after) == ["Arcade"]
            && arcade["postedAt"] == before["Arcade"]["postedAt"]
            && (arcade["firstRefusal"] == arcade["last"]) == refuses
            && arcade["last"]["text"].as_str() == text.filter(|_| refuses)
            && arcade["lastTake"]
                == *[&before["Arcade"]["lastTake"], &arcade["last"]][usize::from(takes)]
            && stamp(&p).await == at;
        if !is {
            wrong.push(format!("{word} {code:?} {text:?}: not {kind}: {arcade}"));
        }
    }
    all_as_told(&wrong);
}

/// Row 45. A word that names another transaction, pushed or in the status
/// answer, says nothing of this payment; and a word of a service that the
/// payment was never posted to puts no service on record.
#[tokio::test]
async fn a_word_of_another_transaction_or_another_service_changes_nothing() {
    let p = received().await;
    let before = heard(&p.store, &p.txid).await;
    let other = "ab".repeat(32);
    for (word, code) in [("REJECTED", Some(465)), ("SEEN_ON_NETWORK", None)] {
        pushed(&p, &other, word, code, Some("why")).await;
    }
    let document = json!({"txid": other, "txStatus": "REJECTED", "status": 465});
    arcade_answers(&p, "GET", LoopbackAnswer::json(200, &document));
    asked(&p).await;
    assert_eq!(heard(&p.store, &p.txid).await, before);

    // Posted to the classic broadcaster and the explorers: Arcade is none.
    let ladder = (Mode::Classic, PostBeefMode::UntilSuccess);
    let p = payment(ladder, true, &|_| Says::Takes).await;
    p.posted(ladder, &|_| Says::Takes).await;
    let before = heard(&p.store, &p.txid).await;
    assert_eq!(named(&before), ["TAAL"]);
    pushed(&p, &p.txid, "REJECTED", Some(465), Some("why")).await;
    pushed(&p, &p.txid, "SEEN_ON_NETWORK", None, None).await;
    assert_eq!(heard(&p.store, &p.txid).await, before);
}

/// Row 46. Taken at the post and refused a second later by a push: the take
/// stands beside the refusal, which has its code and its text.
#[tokio::test]
async fn a_refusal_pushed_after_the_take_is_kept_beside_it() {
    let p = received().await;
    let before = heard(&p.store, &p.txid).await["Arcade"].clone();
    let status = status_of(&p).await;
    pushed(&p, &p.txid, "REJECTED", Some(465), Some("fee too low")).await;
    let after = heard(&p.store, &p.txid).await["Arcade"].clone();
    assert_eq!(after["lastTake"], before["last"]);
    assert_eq!(after["last"]["kind"], "feeOrPolicy");
    assert_eq!(after["last"]["code"], 465);
    assert_eq!(after["last"]["text"], "fee too low");
    assert_eq!(after["firstRefusal"], after["last"]);
    assert_eq!(status_of(&p).await, status);

    // The stream says it all again when it connects again: nothing is new.
    pushed(&p, &p.txid, "REJECTED", Some(465), Some("fee too low")).await;
    assert_eq!(heard(&p.store, &p.txid).await["Arcade"], after);
}

/// Row 47. Refused by all, cancelled, and then seen by the network: the push
/// is the last take, and the payment lives again.
#[tokio::test]
async fn a_push_that_a_cancelled_payment_is_seen_is_its_last_take() {
    let p = payment(ALL, true, &|_| Says::Silent).await;
    p.posted(ALL, &|_| Says::Refuses).await;
    assert_eq!(p.abort().await, FREED);
    assert_eq!(status_of(&p).await.0, "failed");
    pushed(&p, &p.txid, "SEEN_ON_NETWORK", None, None).await;
    let arcade = heard(&p.store, &p.txid).await["Arcade"].clone();
    assert_eq!(arcade["lastTake"]["kind"], "seenByANode");
    assert_eq!(arcade["last"], arcade["lastTake"]);
    let (transaction, request) = status_of(&p).await;
    assert_eq!((&*transaction, &*request), ("unproven", "unmined"));
}

/// Whatever the request reads, a pushed word that lifts nothing leaves its
/// stamp: the offers count a wait from it, the purge and the unfail pass an
/// age, and a sync carries the rows whose stamp moved.
#[tokio::test]
async fn a_pushed_word_moves_no_stamp() {
    let p = received().await;
    p.last_posted_a_day_ago().await;
    let at = stamp(&p).await;
    let words = [
        ("REJECTED", Some(465)),
        ("DOUBLE_SPEND_ATTEMPTED", None),
        ("UNKNOWN", None),
    ];
    for (of, statuses) in [
        ("the offers", &["unsent", "sending"][..]),
        ("the purge", &["invalid", "doubleSpend", "completed"]),
        ("the unfail pass", &["invalid", "doubleSpend", "unfail"]),
        ("the proof pass", &["unmined", "callback", "unknown"]),
    ] {
        for status in statuses {
            sqlx::query("UPDATE proven_tx_reqs SET status = ?")
                .bind(status)
                .execute(p.store.writer())
                .await
                .unwrap();
            for (word, code) in words {
                pushed(&p, &p.txid, word, code, Some("why")).await;
                let last = heard(&p.store, &p.txid).await["Arcade"]["last"].clone();
                assert_eq!(stamp(&p).await, at, "{of}: {status}, {word}: {last}");
                assert_ne!(last["word"], "received", "{of}: {status}, {word}");
            }
        }
    }
}

/// The proof pass at a new block.
async fn asked(p: &Payment) {
    let next = p.store.max_acceptable_proof_height().await.unwrap() + 1;
    let gate = next.max(800_000);
    p.store.set_max_acceptable_proof_height(gate).await.unwrap();
    p.store.synchronize_transaction_statuses().await.unwrap();
}

/// Row 48. The service that took it answers the proof pass "I do not have
/// it": its last answer, the take kept beside it, and the request's stamp as
/// it was. The explorers say the same and were never posted to: they are not
/// on record. The pass asks what it asked before there was a record.
#[tokio::test]
async fn a_service_that_does_not_have_it_any_more_says_so_beside_its_take() {
    let p = received().await;
    let before = heard(&p.store, &p.txid).await["Arcade"].clone();
    let at = stamp(&p).await;
    let table = arcade_answers(&p, "GET", LoopbackAnswer::status(404, "{}"));
    asked(&p).await;
    let record = heard(&p.store, &p.txid).await;
    let question = format!("GET http://{ARCADE}/tx/{}", p.txid);
    let batch = format!("POST https://{WOC}/v1/bsv/main/txs/status");
    let last = format!("GET https://{BITAILS}/tx/{}", p.txid);
    assert_eq!(table.requests(), [question, batch, last]);
    assert_eq!(named(&record), ["Arcade"]);
    let after = &record["Arcade"];
    assert_eq!(after["last"]["kind"], "notHere", "{record}");
    assert_eq!(after["lastTake"], before["lastTake"]);
    assert_eq!(after["postedAt"], before["postedAt"]);
    assert_eq!(stamp(&p).await, at);
    // Said again, it is no news; found again, it is not said to be gone.
    asked(&p).await;
    assert_eq!(heard(&p.store, &p.txid).await, record);
    let document = json!({"txid": p.txid, "txStatus": "RECEIVED"});
    arcade_answers(&p, "GET", LoopbackAnswer::json(200, &document));
    asked(&p).await;
    let arcade = heard(&p.store, &p.txid).await["Arcade"].clone();
    assert_eq!(arcade["last"]["kind"], "taken");
    assert_eq!(stamp(&p).await, at);
}

/// What `sent_standing` reads of Arcade is what stands on record of it, field
/// by field, and no other service is read: the count of quiet writes and that
/// more came are left. The abort answers as the read says.
async fn read_as_kept(p: &Payment, row: &str) -> ServiceSaid {
    let kept = heard(&p.store, &p.txid).await["Arcade"].clone();
    let read = p.store.sent_standing(&p.auth, &p.txid).await.unwrap();
    let read = read.unwrap();
    let [said] = &read.services[..] else {
        panic!("{row}: {read:#?}")
    };
    let told = serde_json::to_value(said).unwrap();
    assert_eq!(told["service"], "Arcade", "{row}");
    assert!(!said.out && kept.get("out").is_none(), "{row}: {kept}");
    for field in ["postedAt", "last", "firstRefusal", "lastTake"] {
        // One that is not on record is told as none.
        let kept = kept.get(field).unwrap_or(&Value::Null);
        assert_eq!(&told[field], kept, "{row}: {field}");
    }
    assert_eq!(read.may, SentMay::Wait, "{row}");
    assert_eq!(p.abort().await, HELD, "{row}");
    said.clone()
}

/// The read of a payment tells the words heard outside a post as they are
/// kept: pushed ones, those that apply nothing up to the last that is kept and
/// past it, and "I do not have it".
#[tokio::test]
async fn the_read_tells_a_word_heard_outside_a_post_as_it_is_kept() {
    let p = received().await;
    read_as_kept(&p, "taken").await;
    pushed(&p, &p.txid, "REJECTED", Some(465), Some("fee too low")).await;
    let said = read_as_kept(&p, "refused").await;
    assert_eq!(said.last, said.first_refusal);
    assert_eq!(said.last.unwrap().kind, HeardKind::FeeOrPolicy);
    assert_eq!(said.last_take.unwrap().kind, HeardKind::Taken);

    let p = received().await;
    arcade_answers(&p, "GET", LoopbackAnswer::status(404, "{}"));
    asked(&p).await;
    let said = read_as_kept(&p, "not here").await;
    assert_eq!(said.last.unwrap().kind, HeardKind::NotHere);
    assert_eq!(said.last_take.unwrap().kind, HeardKind::Taken);

    let p = received().await;
    let words = ["UNKNOWN", "SEEN_IN_ORPHAN_MEMPOOL"].into_iter().cycle();
    let mut fields = Vec::new();
    for word in words.take(10) {
        pushed(&p, &p.txid, word, None, None).await;
        let kept = heard(&p.store, &p.txid).await["Arcade"].clone();
        fields.push((kept["quiet"].as_u64(), kept["moreCame"] == true));
        let said = read_as_kept(&p, word).await;
        let kind = said.last.unwrap().kind;
        assert!([HeardKind::Unclear, HeardKind::MissingInputs].contains(&kind));
    }
    let counted = (1..8).map(|made| (Some(made), false));
    let as_kept: Vec<_> = counted.chain([(None, true); 3]).collect();
    assert_eq!(fields, as_kept);
}

/// What the comparison of the abort's suite stands on
/// (`common/with_and_without.rs`): the record is as the posts write it, is
/// taken off, or says all, on whatever road the history is written.
#[test]
fn the_three_ways_a_scene_is_run_have_their_record() {
    use with_and_without::{run, says_all, Record};
    fn posted(is: fn(&Value) -> bool) {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let p = payment(ALL, true, &|_| Says::Silent).await;
            p.posted(ALL, &|_| Says::Refuses).await;
            let record = heard(&p.store, &p.txid).await;
            assert!(is(&record), "{record}");
            assert_eq!(p.abort().await, FREED);
        });
    }
    let as_written = || posted(|record| named(record) == THREE);
    let taken_off = || posted(Value::is_null);
    let all_said = || posted(|record| *record == says_all());
    for (record, scene) in [
        (Record::AsWritten, as_written as fn()),
        (Record::TakenOff, taken_off),
        (Record::SaysAll, all_said),
    ] {
        assert_eq!(run(record, scene), ["granted"]);
    }
}
