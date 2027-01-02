//! WHERE A PAYMENT THE WALLET SENT STANDS (`sent_standing`, #1094), row by
//! row: each row is a payment brought to a state through the doors, what the
//! read says of it, and what the abort then does. Every row is asked twice
//! over ([`Of::reads`]): where the read says that the abort is open it is
//! granted, on a copy of the store, so a row can go on; where it says that it
//! is closed the abort is refused, on the store itself, and moves nothing.
#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/bundle.rs"]
mod bundle;
#[path = "common/received_spend.rs"]
mod common;
#[path = "common/end_roads.rs"]
mod end_roads;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/real_ladder.rs"]
mod real_ladder;
#[path = "common/sendwith_seed.rs"]
mod seed;
#[path = "common/standing.rs"]
mod standing;
use standing::with_and_without;

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::transaction::{Beef, MerklePath, Transaction};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::benchmark_support::{LoopbackAnswer, LoopbackTable};
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::{
    Holding, PostBeefResult, PostTxResultForTxid, Said, StatusWord, TakenBy,
};
use bsv_wallet_toolbox_rs::storage::PurgeParams;
use bsv_wallet_toolbox_rs::{
    AuthId, HeardKind, MonitorStorage, SentBecause, SentEnd, SentEndCause, SentMay, SentStanding,
    SentState, StorageSqlx, Wallet, WalletStorageManager, WalletStorageProvider,
    WalletStorageReader, WalletStorageWriter,
};
use end_roads::{competitor, line, rival_proven, set_words, Road};
use real_ladder::{
    over, pay as payment_out, payment, recorded, stored_bundle, Mode, Payment, Says, ARCADE,
    BITAILS, ORIGIN, WOC,
};
use serde_json::json;
use standing::*;

/// Every rung is posted to: Arcade, Bitails and `WhatsOnChain`.
const ALL: (Mode, PostBeefMode) = (Mode::Arcade, PostBeefMode::PromiseAll);
const THREE: [&str; 3] = ["Arcade", "Bitails", "WhatsOnChain"];

const NOBODY: &[&str] = &[];

fn held_by(names: &[&str]) -> Option<SentBecause> {
    // No host can build one: the crate may say more in it.
    let held = json!({"mayBeHeld": {"by": names}});
    Some(serde_json::from_value(held).unwrap())
}

/// The word of a state; an end's fields are read by [`end`].
fn word_of(state: &SentState) -> &'static str {
    match state {
        SentState::NotSent => "not sent",
        SentState::Queued => "queued",
        SentState::Trying => "trying",
        SentState::Unclear => "unclear",
        SentState::Taken => "taken",
        SentState::SeenByANode => "seen by a node",
        SentState::Mined => "mined",
        SentState::Ended(_) => "ended",
        _ => "a state this test does not know",
    }
}

fn end(standing: &SentStanding) -> &SentEnd {
    match &standing.state {
        SentState::Ended(end) => end,
        other => panic!("it has not ended: {other:?}"),
    }
}

/// A payment's store and its owner.
struct Of {
    store: StorageSqlx,
    auth: AuthId,
}

async fn of(store: &StorageSqlx, identity: &str) -> Of {
    let (user, _) = store.find_or_insert_user(identity).await.unwrap();
    Of {
        store: store.clone(),
        auth: AuthId::with_user_id(identity, user.user_id),
    }
}

impl Of {
    fn a(p: &Payment) -> Self {
        Self {
            store: p.store.clone(),
            auth: p.auth.clone(),
        }
    }

    async fn read(&self, of: &str) -> Option<SentStanding> {
        self.store.sent_standing(&self.auth, of).await.unwrap()
    }

    async fn abort(&self, of: &str) -> Result<(), String> {
        let reference = of.to_string();
        let answer = self
            .store
            .abort_action(&self.auth, AbortActionArgs { reference })
            .await;
        answer.map(|_| ()).map_err(|e| e.to_string())
    }

    /// The store as it is, in a file of its own.
    async fn copy(&self) -> (tempfile::TempDir, Self) {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("copy.db");
        let path = path.to_str().unwrap();
        // `mode`: else the copy of a store in memory is in memory too.
        sqlx::query("VACUUM INTO ?")
            .bind(format!("file:{path}?mode=rwc"))
            .execute(self.store.writer())
            .await
            .unwrap();
        let store = StorageSqlx::open(path).await.unwrap();
        store.make_available().await.unwrap();
        let auth = self.auth.clone();
        (folder, Self { store, auth })
    }

    /// ONE ROW: what the read says of `of`, and the abort beside it.
    async fn reads(
        &self,
        row: &str,
        of: &str,
        state: &str,
        may: SentMay,
        because: Option<SentBecause>,
    ) -> SentStanding {
        let read = self.read(of).await;
        let read = read.unwrap_or_else(|| panic!("{row}: no such payment"));
        let told = (word_of(&read.state), read.may, read.because.clone());
        assert_eq!(told, (state, may, because), "{row}: {read:#?}");
        let mut names: Vec<_> = read.services.iter().map(|said| &said.service).collect();
        assert!(names.is_sorted(), "{row}: {names:?}");
        names.dedup();
        assert_eq!(names.len(), read.services.len(), "{row}: one entry each");
        let by_reference = self.read(&read.reference).await;
        assert_eq!(by_reference.as_ref(), Some(&read), "{row}: by reference");
        let json = serde_json::to_string(&read).unwrap();
        let back: SentStanding = serde_json::from_str(&json).unwrap();
        assert_eq!(back, read, "{row}: {json}");
        if may == SentMay::Abort {
            let (_folder, copy) = self.copy().await;
            assert_eq!(copy.read(of).await.as_ref(), Some(&read), "{row}: the copy");
            copy.abort(of)
                .await
                .unwrap_or_else(|e| panic!("{row}: {e}"));
            let after = copy.read(of).await.unwrap();
            assert_eq!(end(&after).cause, SentEndCause::AbortedByUser, "{row}");
        } else {
            let refused = self.abort(of).await;
            assert!(refused.is_err(), "{row}: the abort was granted");
            assert_eq!(self.read(of).await, Some(read.clone()), "{row}: after it");
        }
        println!("row: {row}");
        read
    }
}

/// One service's answer about `txid`, as a host's own services give it.
fn says(name: &str, txid: &str, status: &str, holding: Holding) -> PostBeefResult {
    let taken = status == "success";
    PostBeefResult {
        name: name.into(),
        status: if taken { "success" } else { "error" }.into(),
        txid_results: vec![PostTxResultForTxid {
            txid: txid.into(),
            status: status.into(),
            double_spend: false,
            competing_txs: None,
            data: Some(format!("{name} says {status}")),
            orphan_mempool: false,
            service_error: status == "503",
            holding,
            taken_by: TakenBy::Broadcaster,
            block_hash: None,
            block_height: None,
            notes: vec![],
        }],
        error: None,
        notes: vec![],
        answers: Default::default(),
    }
}

/// Services whose post answers `words`, and whose status sources answer
/// nothing.
fn answering(words: Vec<PostBeefResult>) -> MockWalletServices {
    let down = || MockErrorKind::ServiceError;
    MockWalletServices::builder()
        .post_beef_response(MockResponse::Success(words))
        .get_status_for_txids_response(MockResponse::Error(down(), "down".into()))
        .is_utxo_response(MockResponse::Success(false))
        .build()
}

/// One post by the send-waiting pass, through services that answer `words`.
async fn post(store: &StorageSqlx, words: Vec<PostBeefResult>) {
    let txid = words[0].txid_results[0].txid.clone();
    let services = Arc::new(answering(words));
    store.set_services(services.clone());
    let a_day_ago = chrono::Utc::now() - chrono::Duration::days(1);
    pass(store, 60 * 24).await;
    offer_clock::last_post_at(store, &txid, a_day_ago).await;
    MonitorStorage::send_waiting_transactions(store, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(services.call_count("post_beef") > 0, "it was posted");
}

/// One post of `p` through the ladder, each rung answering as told.
async fn posted_with(p: &Payment, answers: [LoopbackAnswer; 3]) {
    let table = LoopbackTable::new();
    for (host, answer) in [ARCADE, BITAILS, WOC].into_iter().zip(answers) {
        table.on("POST", host, real_ladder::post_path(host), answer);
    }
    p.posted_through(over(ALL, &table), &table).await;
}

async fn queued() -> Payment {
    payment(ALL, true, &|_| Says::Silent).await
}

async fn reference_of(store: &StorageSqlx, txid: &str) -> String {
    sqlx::query_scalar("SELECT reference FROM transactions WHERE txid = ? AND is_outgoing = 1")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap()
}

/// `tx` in a block at [`HEIGHT`], its proof checked by this store.
async fn proven(store: &StorageSqlx, tx: &Transaction) {
    let (txid, path) = (tx.id(), path_of(&tx.id()));
    let root = MerklePath::from_binary(&path).unwrap();
    let root = root.compute_root(None).unwrap().to_string();
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
         VALUES (?, ?, 0, ?, ?, ?, ?)",
    )
    .bind(&txid)
    .bind(HEIGHT)
    .bind("bb".repeat(32))
    .bind(&root)
    .bind(path)
    .bind(tx.to_binary())
    .execute(store.writer())
    .await
    .unwrap();
    sqlx::query("INSERT INTO proof_root_checks (txid, height, merkle_root) VALUES (?, ?, ?)")
        .bind(&txid)
        .bind(HEIGHT)
        .bind(&root)
        .execute(store.writer())
        .await
        .unwrap();
    store.index_inputs_again().await.unwrap();
}

/// The store takes a proof as settled at `height` and below.
async fn settled_at(store: &StorageSqlx, height: u32) {
    MonitorStorage::set_max_acceptable_proof_height(store, height)
        .await
        .unwrap();
}

/// Both purges of what is over 30 days old, of a store a year older.
async fn purged(s: &Of) {
    pass(&s.store, 60 * 24 * 365).await;
    let params = PurgeParams {
        max_age_days: 30,
        purge_completed: true,
        purge_failed: true,
    };
    let done = MonitorStorage::purge_data(&s.store, params.clone()).await;
    done.unwrap();
    let done = WalletStorageWriter::purge_data(&s.store, &s.auth, params).await;
    done.unwrap();
}

/// A payment kept, and one that waits for its first post: its word and its
/// request's.
const KEPT: [&str; 2] = ["nosend", "nosend"];
const QUEUED: [&str; 2] = ["sending", "unsent"];

/// P, as `parent` says, and C built on its change, neither ever sent.
async fn parent_and_child(parent: [&str; 2]) -> (Of, String, String, [String; 2]) {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let first = fund(&root, &w, SUFFIXES[0]).await;
    let p = pay(&w, 1000).await;
    set_words(&store, &p, "unproven", "unmined").await;
    let second = fund(&root, &w, SUFFIXES[1]).await;
    let c = pay(&w, 12_000).await;
    set_words(&store, &p, parent[0], parent[1]).await;
    let s = of(&store, w.identity_key()).await;
    (s, p, c, [first, second])
}

/// Before any post: not signed, queued, kept.
#[tokio::test]
async fn a_payment_that_was_not_posted() {
    let (store, w, _) = funded(1).await;
    let reference = to_base64(&unsigned(&w, 1000).await);
    let s = of(&store, w.identity_key()).await;
    let read = s
        .reads("not signed", &reference, "not sent", SentMay::Abort, None)
        .await;
    assert_eq!((read.txid, read.services), (None, vec![]));

    let p = queued().await;
    let s = Of::a(&p);
    let by_reference = reference_of(&p.store, &p.txid).await;
    for named in [&p.txid, &by_reference] {
        let read = s
            .reads("queued", named, "queued", SentMay::Abort, None)
            .await;
        assert_eq!(read.txid.as_ref(), Some(&p.txid));
        assert_eq!(read.services, vec![]);
    }
}

/// Kept, then sent by a later action's `sendWith` and refused by all.
#[tokio::test]
async fn a_kept_payment_is_not_sent_until_it_is_named() {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    fund(&root, &w, SUFFIXES[0]).await;
    let txid = pay(&w, 1000).await;
    let s = of(&store, w.identity_key()).await;
    s.reads("kept", &txid, "not sent", SentMay::Abort, None)
        .await;
    let refused = ["ArcadeV2", "WoC"].map(|name| says(name, &txid, "465", Holding::DoesNotHold));
    let args = CreateActionArgs {
        description: "send what was kept".into(),
        input_beef: None,
        inputs: None,
        outputs: None,
        lock_time: None,
        version: None,
        labels: None,
        options: Some(CreateActionOptions {
            send_with: Some(vec![txid.parse().unwrap()]),
            accept_delayed_broadcast: Some(false),
            ..Default::default()
        }),
    };
    let services = answering(refused.to_vec());
    let sender = Wallet::new(Some(root), store.clone(), services)
        .await
        .unwrap();
    // A post nobody took is the door's review answer.
    let _ = sender.create_action(args, APP).await;
    let read = s
        .reads("sent with", &txid, "trying", SentMay::Abort, None)
        .await;
    let refusals = read.services.iter().map(|said| said.first_refusal.clone());
    assert_eq!(refusals.flatten().count(), 2, "{read:#?}");
}

/// The only service: its port closed, then its refusal.
#[tokio::test]
async fn a_refusal_after_a_closed_port() {
    let (store, w, _) = funded(1).await;
    let txid = pay(&w, 1000).await;
    set_words(&store, &txid, "sending", "unsent").await;
    let s = of(&store, w.identity_key()).await;
    let closed = says("ArcadeV2", &txid, "503", Holding::NotKnown);
    post(&store, vec![closed]).await;
    let held = held_by(&["Arcade"]);
    s.reads("no answer", &txid, "unclear", SentMay::Wait, held)
        .await;
    let refused = says("ArcadeV2", &txid, "465", Holding::DoesNotHold);
    post(&store, vec![refused]).await;
    let read = s
        .reads("then refused", &txid, "trying", SentMay::Abort, None)
        .await;
    let refusal = read.services[0].first_refusal.as_ref().unwrap();
    assert_eq!(refusal.kind, HeardKind::Refused);
    assert_eq!(refusal.text.as_deref(), Some("ArcadeV2 says 465"));
}

/// What the rungs of the real ladder answer one post of a payment.
#[tokio::test]
async fn what_the_services_answered() {
    let json = |status, body: serde_json::Value| LoopbackAnswer::json(status, &body);
    let rival = "ab".repeat(32);

    let p = queued().await;
    p.posted(ALL, &|_| Says::Refuses).await;
    Of::a(&p)
        .reads("refused by all", &p.txid, "trying", SentMay::Abort, None)
        .await;

    let p = queued().await;
    p.posted(ALL, &|at| {
        [Says::Refuses, Says::Silent][usize::from(at == 1)]
    })
    .await;
    let held = held_by(&["Bitails"]);
    Of::a(&p)
        .reads("one silent", &p.txid, "trying", SentMay::Wait, held)
        .await;

    let p = queued().await;
    let busy = || LoopbackAnswer::status(503, "<html>busy</html>");
    posted_with(&p, [busy(), busy(), busy()]).await;
    let held = held_by(&THREE);
    let read = Of::a(&p)
        .reads("503 by all", &p.txid, "unclear", SentMay::Wait, held)
        .await;
    for said in &read.services {
        let last = said.last.as_ref().unwrap();
        assert_eq!((&last.text, &said.first_refusal), (&None, &None));
    }

    for named in [true, false] {
        let p = queued().await;
        let mut body = json!({"txid": p.txid, "txStatus": "DOUBLE_SPEND_ATTEMPTED"});
        if named {
            body["competingTxs"] = json!([rival]);
        }
        let refuses = |host| recorded(host, Says::Refuses, &p.txid);
        posted_with(&p, [json(200, body), refuses(BITAILS), refuses(WOC)]).await;
        let row = format!("a double spend, its rival named: {named}");
        let held = held_by(&["Arcade"]);
        let read = Of::a(&p)
            .reads(&row, &p.txid, "trying", SentMay::Wait, held)
            .await;
        let said = read.services[0].last.as_ref().unwrap();
        assert_eq!(said.kind, HeardKind::DoubleSpend);
        let rivals = if named { vec![rival.clone()] } else { vec![] };
        assert_eq!(said.rivals, rivals);
    }
}

/// One service takes it and another says that it is a double spend; and a
/// take that an orphan's word and a refusal follow.
#[tokio::test]
async fn a_payment_a_service_took() {
    let p = queued().await;
    let doubled = recorded(ARCADE, Says::DoubleSpend, &p.txid);
    let took = recorded(BITAILS, Says::Takes, &p.txid);
    posted_with(&p, [doubled, took, LoopbackAnswer::SendFault]).await;
    // Arcade keeps it as contending, Bitails took it, the third is silent.
    let row = "one takes it, one says double spend";
    let read = Of::a(&p)
        .reads(row, &p.txid, "trying", SentMay::Wait, held_by(&THREE))
        .await;
    let took = read.services[1].last_take.as_ref().unwrap();
    assert_eq!(took.kind, HeardKind::SeenByANode);

    let (store, w, _) = funded(1).await;
    let txid = pay(&w, 1000).await;
    set_words(&store, &txid, "sending", "unsent").await;
    let s = of(&store, w.identity_key()).await;
    let took = says("ArcadeV2", &txid, "success", Holding::Holds);
    post(&store, vec![took]).await;
    let held = || held_by(&["Arcade"]);
    s.reads("taken", &txid, "taken", SentMay::Wait, held())
        .await;
    let mut orphan = says("ArcadeV2", &txid, "error", Holding::Holds);
    orphan.txid_results[0].orphan_mempool = true;
    let refused = says("ArcadeV2", &txid, "465", Holding::DoesNotHold);
    let bundle = stored_bundle(&store, &txid).await;
    for (row, word) in [("then an orphan", orphan), ("then refused", refused)] {
        let post = store.host_post(&bundle, std::slice::from_ref(&txid));
        post.await.unwrap().report(&[word]).await.unwrap();
        let read = s.reads(row, &txid, "taken", SentMay::Wait, held()).await;
        let said = &read.services[0];
        assert_eq!(said.last_take.as_ref().unwrap().kind, HeardKind::Taken);
        assert_eq!(said.first_refusal.is_some(), row == "then refused");
    }
    seen(&store, &txid).await;
    let row = "then a node's word";
    s.reads(row, &txid, "seen by a node", SentMay::Wait, held())
        .await;
}

/// Out at this moment, and out no more.
#[tokio::test]
async fn a_post_that_is_out() {
    let p = queued().await;
    let bundle = stored_bundle(&p.store, &p.txid).await;
    let named = std::slice::from_ref(&p.txid);
    let out = p.store.host_post(&bundle, named).await.unwrap();
    let because = Some(SentBecause::PostOut);
    let s = Of::a(&p);
    s.reads("a post out", &p.txid, "trying", SentMay::Wait, because)
        .await;
    drop(out);
    let held = held_by(&THREE);
    s.reads("cut off", &p.txid, "unclear", SentMay::Wait, held)
        .await;
}

/// Services that do not say where they post: one gave no clear answer and one
/// refused, and the next post is cut off. It may have gone to either.
#[tokio::test]
async fn a_post_cut_off_where_nobody_is_named() {
    let (store, w, _) = funded(1).await;
    let txid = pay(&w, 1000).await;
    set_words(&store, &txid, "sending", "unsent").await;
    let s = of(&store, w.identity_key()).await;
    let silent = says("ArcadeV2", &txid, "503", Holding::NotKnown);
    let refused = says("WoC", &txid, "465", Holding::DoesNotHold);
    post(&store, vec![silent, refused]).await;
    let row = "one unclear, one refused";
    let held = held_by(&["Arcade"]);
    s.reads(row, &txid, "trying", SentMay::Wait, held).await;
    let bundle = stored_bundle(&store, &txid).await;
    let out = store.host_post(&bundle, std::slice::from_ref(&txid));
    drop(out.await.unwrap());
    let row = "then a post cut off, nobody named";
    let held = held_by(&["Arcade", "WhatsOnChain"]);
    let read = s.reads(row, &txid, "trying", SentMay::Wait, held).await;
    assert!(read.services.iter().all(|said| !said.out), "{read:#?}");
}

/// Posted from one store with no answer; then the wallet's other store is
/// its active one.
#[tokio::test]
async fn another_store_made_active_knows_of_the_post() {
    let p = queued().await;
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
    p.posted(ALL, &|_| Says::Silent).await;
    let first = Of::a(&p).read(&p.txid).await;
    manager.set_active(&key).await.unwrap();
    let auth = manager.get_auth(false).await.unwrap();
    let there = manager.sent_standing(&auth, &p.txid).await.unwrap();
    assert_eq!(there, first, "the manager answers its active store's");
    let s = of(&backup, identity).await;
    let held = held_by(&THREE);
    let read = s
        .reads(
            "at the other store",
            &p.txid,
            "unclear",
            SentMay::Wait,
            held,
        )
        .await;
    assert_eq!(Some(read), there);
    let reference = p.txid.clone();
    let refused = manager.abort_action(&auth, AbortActionArgs { reference });
    assert!(refused.await.is_err());
}

/// Rows with no record at all, as an earlier version leaves them.
#[tokio::test]
async fn a_payment_with_nothing_on_record() {
    for (word, request, state, may, because) in [
        ("nosend", "nosend", "not sent", SentMay::Abort, None),
        (
            "unprocessed",
            "unprocessed",
            "not sent",
            SentMay::Abort,
            None,
        ),
        ("sending", "unsent", "queued", SentMay::Abort, None),
        (
            "unproven",
            "unmined",
            "unclear",
            SentMay::Wait,
            held_by(NOBODY),
        ),
    ] {
        let (store, w, _) = funded(1).await;
        let txid = pay(&w, 1000).await;
        set_words(&store, &txid, word, request).await;
        let s = of(&store, w.identity_key()).await;
        let row = format!("{word}, no record");
        let read = s.reads(&row, &txid, state, may, because).await;
        assert_eq!(read.services, vec![], "{row}");
    }
}

/// What is built on a payment keeps its abort closed, or does not.
#[tokio::test]
async fn a_payment_another_is_built_on() {
    let built_on = || Some(SentBecause::BuiltOnItMayBeHeld);

    let (s, p, c, _) = parent_and_child(KEPT).await;
    set_words(&s.store, &c, "unproven", "unmined").await;
    let row = "beside a child an earlier version sent";
    s.reads(row, &p, "not sent", SentMay::Wait, built_on())
        .await;

    let (s, p, c, funds) = parent_and_child(QUEUED).await;
    set_words(&s.store, &c, "nosend", "nosend").await;
    proven(&s.store, &competitor(&funds[1])).await;
    let row = "beside a beaten child nobody was given";
    s.reads(row, &p, "queued", SentMay::Abort, None).await;

    let (s, p, _, _) = parent_and_child(KEPT).await;
    let row = "kept, beside a kept child";
    let spent = Some(SentBecause::OutputSpent);
    s.reads(row, &p, "not sent", SentMay::Wait, spent).await;

    let (s, p, c, _) = parent_and_child(KEPT).await;
    set_words(&s.store, &c, "sending", "unsent").await;
    let silent = says("ArcadeV2", &c, "503", Holding::NotKnown);
    post(&s.store, vec![silent]).await;
    let row = "beside a child posted with no answer";
    let held = || held_by(&["Arcade"]);
    s.reads(row, &p, "unclear", SentMay::Wait, held()).await;
    s.reads("the child", &c, "unclear", SentMay::Wait, held())
        .await;

    let (s, p, c, _) = parent_and_child(QUEUED).await;
    set_words(&s.store, &c, "sending", "unsent").await;
    let row = "beside a child not sent";
    s.reads(row, &p, "queued", SentMay::Abort, None).await;
    s.abort(&p).await.unwrap();
    let out = || Some(SentBecause::BytesMayBeOut);
    let read = s
        .reads(
            "the parent ended",
            &p,
            "ended",
            SentMay::DoNotPayAgain,
            out(),
        )
        .await;
    assert_eq!(end(&read).cause, SentEndCause::AbortedByUser);
    let not_beaten = Some(SentBecause::NotBeaten);
    let row = "the child ended with it";
    let read = s
        .reads(row, &c, "ended", SentMay::DoNotPayAgain, not_beaten)
        .await;
    let ended = end(&read);
    assert_eq!(ended.cause, SentEndCause::BuiltOnEnded);
    assert_eq!(ended.over.as_ref(), Some(&p));
    assert!(ended.at.is_some() && !ended.beaten);
}

/// A second payment is safe once the proof of a rival is as deep as the store
/// asks, and is not any more when that proof leaves with its block.
#[tokio::test]
async fn a_cancelled_payment_whose_rival_is_mined() {
    let (store, w, funds) = funded(1).await;
    let txid = pay(&w, 1000).await;
    let s = of(&store, w.identity_key()).await;
    s.abort(&txid).await.unwrap();
    let out = || Some(SentBecause::BytesMayBeOut);
    let ended = "ended";
    s.reads("cancelled", &txid, ended, SentMay::DoNotPayAgain, out())
        .await;
    let rival = competitor(&funds[0]);
    // Six blocks deep: one mined at HEIGHT is settled when the next five are.
    settled_at(&store, HEIGHT - 5).await;
    proven(&store, &rival).await;
    let row = "its rival one block deep";
    let read = s
        .reads(row, &txid, ended, SentMay::DoNotPayAgain, out())
        .await;
    assert!(!end(&read).beaten);
    settled_at(&store, HEIGHT - 1).await;
    let row = "its rival one block short of the depth";
    s.reads(row, &txid, ended, SentMay::DoNotPayAgain, out())
        .await;
    settled_at(&store, HEIGHT).await;
    let row = "its rival six blocks deep";
    let read = s.reads(row, &txid, ended, SentMay::PayAgain, None).await;
    assert!(end(&read).beaten);
    settled_at(&store, 0).await;
    let row = "a store that settles no proof";
    s.reads(row, &txid, ended, SentMay::DoNotPayAgain, out())
        .await;
    settled_at(&store, HEIGHT).await;
    store.demote_stale_proof(&rival.id()).await.unwrap();
    let row = "the rival's block left";
    let read = s
        .reads(row, &txid, ended, SentMay::DoNotPayAgain, out())
        .await;
    assert!(!end(&read).beaten);
}

/// A rival's proof at the depth is no evidence beside a proof of the payment
/// itself, nor beside one of what is built on it.
#[tokio::test]
async fn a_rivals_proof_beside_one_that_shows_the_payment() {
    let bytes = async |store: &StorageSqlx, txid: &str| {
        let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_one(store.pool())
            .await
            .unwrap();
        Transaction::from_binary(&raw).unwrap()
    };
    let (store, w, funds) = funded(1).await;
    let txid = pay(&w, 1000).await;
    let s = of(&store, w.identity_key()).await;
    s.abort(&txid).await.unwrap();
    settled_at(&store, HEIGHT).await;
    proven(&store, &competitor(&funds[0])).await;
    let row = "its rival's proof alone";
    s.reads(row, &txid, "ended", SentMay::PayAgain, None).await;
    proven(&store, &bytes(&store, &txid).await).await;
    let row = "its own proof beside its rival's";
    let out = Some(SentBecause::BytesMayBeOut);
    let read = s
        .reads(row, &txid, "ended", SentMay::DoNotPayAgain, out)
        .await;
    assert!(!end(&read).beaten);

    let (s, p, c, funds) = parent_and_child(["failed", "invalid"]).await;
    settled_at(&s.store, HEIGHT).await;
    proven(&s.store, &competitor(&funds[0])).await;
    let row = "beside a child nobody has mined";
    s.reads(row, &p, "ended", SentMay::PayAgain, None).await;
    proven(&s.store, &bytes(&s.store, &c).await).await;
    set_words(&s.store, &c, "completed", "completed").await;
    let row = "its child's proof beside its rival's";
    let not_beaten = Some(SentBecause::NotBeaten);
    let read = s
        .reads(row, &p, "ended", SentMay::DoNotPayAgain, not_beaten)
        .await;
    assert!(!end(&read).beaten);
}

/// Aborted, and then a node says that it holds it: it is live again.
#[tokio::test]
async fn an_ended_payment_a_take_brings_back() {
    let p = queued().await;
    let s = Of::a(&p);
    s.abort(&p.txid).await.unwrap();
    let out = Some(SentBecause::BytesMayBeOut);
    s.reads(
        "ended, ahead of a take",
        &p.txid,
        "ended",
        SentMay::DoNotPayAgain,
        out,
    )
    .await;
    seen(&p.store, &p.txid).await;
    let row = "ended, then taken";
    let held = held_by(NOBODY);
    s.reads(row, &p.txid, "seen by a node", SentMay::Wait, held)
        .await;
}

/// Refused by all, aborted, and its coin spent by the wallet's next payment,
/// which is mined.
#[tokio::test]
async fn one_payment_end_to_end() {
    let p = queued().await;
    let s = Of::a(&p);
    p.posted(ALL, &|_| Says::Refuses).await;
    let refused = s
        .reads("refused", &p.txid, "trying", SentMay::Abort, None)
        .await;
    s.abort(&p.txid).await.unwrap();
    let out = Some(SentBecause::BytesMayBeOut);
    let read = s
        .reads("aborted", &p.txid, "ended", SentMay::DoNotPayAgain, out)
        .await;
    assert_eq!(read.services, refused.services, "the refusals still listed");
    assert_eq!(read.services.len(), 3);
    let w = Wallet::new(Some(p.root.clone()), p.store.clone(), unspent())
        .await
        .unwrap();
    let next = w.create_action(payment_out(true), Some(ORIGIN)).await;
    let next = next.unwrap().txid.unwrap().to_string();
    settled_at(&p.store, HEIGHT).await;
    set_words(&p.store, &next, "unproven", "unmined").await;
    mined(&p.store, &next).await;
    let row = "its coin spent by the next, mined";
    let read = s
        .reads(row, &p.txid, "ended", SentMay::PayAgain, None)
        .await;
    assert!(end(&read).beaten);
    let nothing = Some(SentBecause::NothingToDo);
    s.reads("the next", &next, "mined", SentMay::Wait, nothing)
        .await;
}

/// A coin from outside the wallet, which the caller signs for.
async fn names_a_callers_coin(w: &W) -> String {
    let (beef, txid) = common::spend_beef(10, common::anyone_lock());
    names_the_coin(w, beef, &txid).await
}

/// An action that names output 0 of `txid`, not signed; its reference.
async fn names_the_coin(w: &W, beef: Vec<u8>, txid: &str) -> String {
    let mut args = payment_of(100, true, false);
    args.input_beef = Some(beef);
    args.inputs = Some(vec![CreateActionInput {
        outpoint: Outpoint {
            txid: txid.parse().unwrap(),
            vout: 0,
        },
        input_description: "a coin from outside".into(),
        unlocking_script: None,
        unlocking_script_length: Some(1),
        sequence_number: None,
    }]);
    let made = w.create_action(args, APP).await.unwrap();
    to_base64(&made.signable_transaction.unwrap().reference)
}

/// The coin of a basket of the wallet's own, which the caller signs for.
async fn names_a_coin_of_a_basket(store: &StorageSqlx, w: &W) -> String {
    let (tx, txid) = common::spend_beef(10, common::anyone_lock());
    let insertion = BasketInsertion {
        basket: "tokens".into(),
        custom_instructions: None,
        tags: None,
    };
    let args = InternalizeActionArgs {
        tx: tx.clone(),
        outputs: vec![InternalizeOutput {
            output_index: 0,
            protocol: "basket insertion".into(),
            payment_remittance: None,
            insertion_remittance: Some(insertion),
        }],
        description: "a token in".into(),
        labels: None,
        seek_permission: None,
    };
    w.internalize_action(args, APP).await.unwrap();
    seen(store, &txid).await;
    names_a_callers_coin(w).await
}

/// An action over a payment to the wallet that the caller names as its input,
/// aborted; and then that payment taken in.
async fn names_a_payment_taken_in_later() -> (Of, String) {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let sender = PrivateKey::random().public_key();
    let (tx, txid) = common::paying_derived_apart(&root, &sender, PREFIX, SUFFIXES[0]);
    let named = names_the_coin(&w, tx.clone(), &txid).await;
    let s = of(&store, w.identity_key()).await;
    s.abort(&named).await.unwrap();
    let args = InternalizeActionArgs {
        tx,
        outputs: vec![common::payment(0, PREFIX, SUFFIXES[0], &sender.to_hex())],
        description: "the same coin in".into(),
        labels: None,
        seek_permission: None,
    };
    w.internalize_action(args, APP).await.unwrap();
    let managed: bool = sqlx::query_scalar("SELECT change = 1 FROM outputs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert!(managed, "the coin is the wallet's own now");
    (s, named)
}

/// Ended ahead of its signature, however it ended and whoever was to sign for
/// its inputs: no second payment is said to be safe.
#[tokio::test]
async fn an_action_that_ended_before_it_was_signed() {
    let ended = async |s: &Of, row: &str, of: &str, cause: SentEndCause| {
        let never = Some(SentBecause::NeverSigned);
        let read = s
            .reads(row, of, "ended", SentMay::DoNotPayAgain, never)
            .await;
        assert_eq!((end(&read).cause, end(&read).beaten), (cause, false));
        assert_eq!((read.txid, read.services), (None, vec![]), "{row}");
    };
    let by_user = SentEndCause::AbortedByUser;

    let (store, w, _) = funded(2).await;
    let s = of(&store, w.identity_key()).await;
    let alone = to_base64(&unsigned(&w, 1000).await);
    s.abort(&alone).await.unwrap();
    let row = "not signed, all inputs the wallet's";
    ended(&s, row, &alone, by_user).await;

    // Over change of a payment of its own, whose other output is its payee's.
    let paid = pay(&w, 1000).await;
    set_words(&store, &paid, "unproven", "unmined").await;
    let over = to_base64(&unsigned(&w, 12_000).await);
    s.abort(&over).await.unwrap();
    let row = "not signed, over its own change";
    ended(&s, row, &over, by_user).await;

    for in_a_basket in [false, true] {
        let (store, w, _) = funded(1).await;
        let s = of(&store, w.identity_key()).await;
        let named = if in_a_basket {
            names_a_coin_of_a_basket(&store, &w).await
        } else {
            names_a_callers_coin(&w).await
        };
        let row = format!("a caller's coin named, of a basket {in_a_basket}");
        s.reads(&row, &named, "not sent", SentMay::Abort, None)
            .await;
        s.abort(&named).await.unwrap();
        ended(&s, &format!("{row}, aborted"), &named, by_user).await;
        // Every coin's row as a clock set back before the abort stamps it.
        let back = "UPDATE outputs SET updated_at = ?";
        sql(&store, back, "2020-01-01T00:00:00.000+00:00").await;
        ended(&s, &format!("{row}, the clock set back"), &named, by_user).await;
    }

    let (s, named) = names_a_payment_taken_in_later().await;
    let row = "a caller's coin named, then taken in as a payment";
    ended(&s, row, &named, by_user).await;

    let (store, w, _) = funded(1).await;
    let old = to_base64(&unsigned(&w, 1000).await);
    pass(&store, 120).await;
    let hour = Duration::from_secs(3600);
    MonitorStorage::abort_abandoned(&store, hour).await.unwrap();
    let s = of(&store, w.identity_key()).await;
    let row = "not signed, given up at its age";
    ended(&s, row, &old, SentEndCause::AgedOut).await;

    let mut line = line("sending", "unsent").await;
    line.ready(Road::Retire).await;
    line.take(Road::Retire).await.unwrap();
    let s = of(&line.store, line.w.identity_key()).await;
    let built: String =
        sqlx::query_scalar("SELECT reference FROM transactions WHERE transaction_id = ?")
            .bind(line.u)
            .fetch_one(line.store.pool())
            .await
            .unwrap();
    let row = "not signed, ended with what it was built on";
    ended(&s, row, &built, SentEndCause::BuiltOnEnded).await;
}

/// One coin of the caller's, paid out whole: made twice, it is one
/// transaction. Its txid, and the bundle a payee is given.
async fn pays_a_named_coin_whole(w: &W) -> (String, Vec<u8>) {
    let (beef, txid) = common::spend_beef(10, common::anyone_lock());
    // 9500 satoshis in, and 9 for the fee: no change.
    let mut args = payment_of(9491, true, true);
    args.input_beef = Some(beef.clone());
    args.inputs = Some(vec![CreateActionInput {
        outpoint: Outpoint {
            txid: txid.parse().unwrap(),
            vout: 0,
        },
        input_description: "a coin from outside".into(),
        unlocking_script: Some(common::anyone_unlock().to_binary()),
        unlocking_script_length: None,
        sequence_number: None,
    }]);
    let made = w.create_action(args, APP).await.unwrap();
    let mut bundle = Beef::from_binary(&beef).unwrap();
    bundle.merge_raw_tx(made.tx.unwrap(), None).unwrap();
    let txid = made.txid.unwrap();
    let given = bundle.to_binary_atomic(txid).unwrap();
    (txid.to_string(), given)
}

/// The rows of `txid`, the first made first: reference, word, made here.
async fn rows_of(store: &StorageSqlx, txid: &str) -> Vec<(String, String, bool)> {
    sqlx::query_as(
        "SELECT reference, status, is_outgoing FROM transactions WHERE txid = ? \
         ORDER BY transaction_id",
    )
    .bind(txid)
    .fetch_all(store.pool())
    .await
    .unwrap()
}

/// A store can hold two rows of one txid. By the txid the read answers for
/// the row the abort finds by it, and names that row; by its reference each
/// is asked, and aborted, by itself.
#[tokio::test]
async fn two_rows_of_one_transaction() {
    let (store, w, _) = funded(1).await;
    let s = of(&store, w.identity_key()).await;
    let (txid, bytes) = pays_a_named_coin_whole(&w).await;
    s.abort(&txid).await.unwrap();
    assert_eq!(pays_a_named_coin_whole(&w).await.0, txid, "made again");
    let rows = rows_of(&store, &txid).await;
    let words: Vec<_> = rows.iter().map(|(_, word, _)| word.as_str()).collect();
    assert_eq!(words, ["failed", "nosend"]);
    let out = || Some(SentBecause::BytesMayBeOut);
    let may = SentMay::DoNotPayAgain;
    for (row, named) in [
        ("ended and made again, by its txid", &txid),
        ("the ended one, by its reference", &rows[0].0),
    ] {
        let read = s.reads(row, named, "ended", may, out()).await;
        assert_eq!(read.reference, rows[0].0, "{row}");
    }
    let row = "the one made again, by its reference";
    let again = &rows[1].0;
    let read = s.reads(row, again, "not sent", SentMay::Abort, None).await;
    assert_eq!((&read.reference, read.txid.as_ref()), (again, Some(&txid)));

    // Received first, and then made here.
    let (store, w, _) = funded(1).await;
    let s = of(&store, w.identity_key()).await;
    let insertion = BasketInsertion {
        basket: "tokens".into(),
        custom_instructions: None,
        tags: None,
    };
    let args = InternalizeActionArgs {
        tx: bytes,
        outputs: vec![InternalizeOutput {
            output_index: 0,
            protocol: "basket insertion".into(),
            payment_remittance: None,
            insertion_remittance: Some(insertion),
        }],
        description: "its own payment in".into(),
        labels: None,
        seek_permission: None,
    };
    w.internalize_action(args, APP).await.unwrap();
    assert_eq!(pays_a_named_coin_whole(&w).await.0, txid);
    let rows = rows_of(&store, &txid).await;
    let here: Vec<_> = rows.iter().map(|(_, _, here)| *here).collect();
    assert_eq!(here, [false, true]);
    let refused = s.abort(&txid).await.unwrap_err();
    assert!(refused.contains("outgoing"), "{refused}");
    assert_eq!(s.read(&txid).await, None, "the row the abort finds");
    // The post of the received one was taken, and it is one transaction.
    let row = "received ahead of it, by its reference";
    let held = held_by(&["MockProvider"]);
    let read = s
        .reads(row, &rows[1].0, "trying", SentMay::Wait, held)
        .await;
    assert_eq!(read.reference, rows[1].0);
}

/// Every end, by its cause.
#[tokio::test]
async fn every_end_by_its_cause() {
    let not_beaten = || Some(SentBecause::NotBeaten);
    for (road, cause) in [
        (Road::Retire, SentEndCause::Retired),
        (Road::Rejected, SentEndCause::Refused),
        (Road::InvalidWord, SentEndCause::RequestInvalid),
        (Road::LeftByAnOlderStore, SentEndCause::NotKnown),
        (Road::Beaten, SentEndCause::RivalProven),
    ] {
        let mut line = line("sending", "unsent").await;
        line.ready(road).await;
        line.take(road).await.unwrap();
        let s = of(&line.store, line.w.identity_key()).await;
        let beaten = road == Road::Beaten;
        let (may, because) = if beaten {
            (SentMay::PayAgain, None)
        } else {
            (SentMay::DoNotPayAgain, not_beaten())
        };
        let read = s
            .reads(&format!("{road:?}"), &line.p, "ended", may, because.clone())
            .await;
        let ended = end(&read);
        assert_eq!((ended.cause, ended.beaten), (cause, beaten), "{road:?}");
        let rival = beaten.then(|| (competitor(&line.funds[0]).id(), Some(HEIGHT)));
        assert_eq!((&ended.rival, &ended.over), (&rival, &None), "{road:?}");
        assert_eq!(ended.at.is_none(), road == Road::LeftByAnOlderStore);
        let read = s
            .reads(
                &format!("built on {road:?}"),
                &line.c,
                "ended",
                may,
                because,
            )
            .await;
        let built = end(&read);
        assert_eq!(built.cause, SentEndCause::BuiltOnEnded, "{road:?}");
        assert_eq!(built.over.as_ref(), Some(&line.p), "{road:?}");
        assert_eq!((&built.rival, built.beaten), (&rival, beaten), "{road:?}");
    }

    // Retired, then its request purged.
    let mut line = line("sending", "unsent").await;
    line.ready(Road::Retire).await;
    line.take(Road::Retire).await.unwrap();
    let s = of(&line.store, line.w.identity_key()).await;
    let row = "retired, then its request gone";
    purged(&s).await;
    for gone in [false, true] {
        if gone {
            sql(
                &s.store,
                "DELETE FROM proven_tx_reqs WHERE txid = ?",
                &line.p,
            )
            .await;
        }
        let read = s
            .reads(row, &line.p, "ended", SentMay::DoNotPayAgain, not_beaten())
            .await;
        assert_eq!(end(&read).cause, SentEndCause::Retired);
    }

    // Given up at its age, signed and never sent.
    let (store, w, _) = funded(1).await;
    let txid = pay(&w, 1000).await;
    set_words(&store, &txid, "unprocessed", "unprocessed").await;
    pass(&store, 120).await;
    let hour = Duration::from_secs(3600);
    MonitorStorage::abort_abandoned(&store, hour).await.unwrap();
    let s = of(&store, w.identity_key()).await;
    let out = Some(SentBecause::BytesMayBeOut);
    let read = s
        .reads("aged out", &txid, "ended", SentMay::DoNotPayAgain, out)
        .await;
    assert_eq!(end(&read).cause, SentEndCause::AgedOut);
}

/// Mined, its request purged; and its block leaves.
#[tokio::test]
async fn a_mined_payment() {
    let nothing = || Some(SentBecause::NothingToDo);
    let (store, w, _) = funded(1).await;
    let txid = pay(&w, 1000).await;
    set_words(&store, &txid, "sending", "unsent").await;
    let took = says("ArcadeV2", &txid, "success", Holding::Holds);
    post(&store, vec![took]).await;
    let s = of(&store, w.identity_key()).await;
    mined(&store, &txid).await;
    let read = s
        .reads("mined", &txid, "mined", SentMay::Wait, nothing())
        .await;
    assert_eq!(read.services.len(), 1);
    store.demote_stale_proof(&txid).await.unwrap();
    // That a block held it is a node's word of it.
    let held = held_by(&["Arcade"]);
    let row = "its block left";
    s.reads(row, &txid, "seen by a node", SentMay::Wait, held)
        .await;
    mined(&store, &txid).await;
    purged(&s).await;
    let row = "mined, its request purged";
    let read = s.reads(row, &txid, "mined", SentMay::Wait, nothing()).await;
    assert_eq!(read.services, vec![], "its request is gone");
}

/// A rival's proof is held, and the pass that ends the payment has not run.
#[tokio::test]
async fn a_payment_beaten_and_not_ended_yet() {
    let (store, w, funds) = funded(1).await;
    let txid = pay(&w, 1000).await;
    set_words(&store, &txid, "sending", "unsent").await;
    let took = says("ArcadeV2", &txid, "success", Holding::Holds);
    post(&store, vec![took]).await;
    proven(&store, &competitor(&funds[0])).await;
    let s = of(&store, w.identity_key()).await;
    s.reads("beaten, standing", &txid, "taken", SentMay::Abort, None)
        .await;
}

/// The words of one service kept under two of its names are one entry.
#[tokio::test]
async fn a_service_kept_under_two_names_is_one() {
    let (store, w, _) = funded(1).await;
    let txid = pay(&w, 1000).await;
    set_words(&store, &txid, "sending", "unsent").await;
    let word = |kind: &str, at: &str| json!({"kind": kind, "at": at, "text": kind});
    let (first, last) = ("2026-12-01T00:00:00Z", "2026-12-02T00:00:00Z");
    let history = json!({
        "notes": [{"what": "submissionStarted"}],
        "heard": {
            "TAAL": {"postedAt": first, "firstRefusal": word("invalid", first),
                     "last": word("invalid", first)},
            "arcTaal": {"postedAt": last, "firstRefusal": word("feeOrPolicy", last),
                        "last": word("feeOrPolicy", last)},
        },
        "posts": {"dirty": false, "words": {
            "arcTaal": {"answer": "465", "keepsNothing": true},
        }},
    });
    let set = sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE txid = ?")
        .bind(history.to_string())
        .bind(&txid);
    set.execute(store.writer()).await.unwrap();
    let s = of(&store, w.identity_key()).await;
    let row = "one service under two names";
    let read = s.reads(row, &txid, "trying", SentMay::Abort, None).await;
    let [said] = &read.services[..] else {
        panic!("{read:#?}")
    };
    assert_eq!(said.service, "TAAL");
    let refusal = said.first_refusal.as_ref().unwrap();
    assert_eq!(refusal.kind, HeardKind::Invalid);
    assert_eq!(said.last.as_ref().unwrap().kind, HeardKind::FeeOrPolicy);
}

/// A store an untagged build wrote: the post record keeps a service's fault
/// under one of its names and its refusal under another. The read says that
/// the service may hold it, once; a post cut off ahead of its report leaves
/// one word of the service, and so says the read; the next lone post that is
/// refused opens the abort.
#[tokio::test]
async fn a_service_the_post_record_keeps_under_two_names() {
    let p = queued().await;
    let word = |keeps_nothing| json!({"answer": "465", "keepsNothing": keeps_nothing});
    let words = json!({
        "ArcadeV2": word(true), "Bitails": word(true),
        "WhatsOnChain": word(false), "WoC": word(true),
    });
    let history = json!({
        "notes": [{"what": "submissionStarted"}],
        "posts": {"dirty": false, "words": words},
    });
    let done = sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE txid = ?")
        .bind(history.to_string())
        .bind(&p.txid)
        .execute(p.store.writer())
        .await
        .unwrap();
    assert_eq!(done.rows_affected(), 1);
    let names = || async {
        let answers = p.read().await.answers;
        let names = answers.into_iter().map(|answer| answer.broadcaster);
        names.collect::<Vec<_>>()
    };
    let s = Of::a(&p);
    assert_eq!(
        names().await,
        ["ArcadeV2", "Bitails", "WhatsOnChain", "WoC"]
    );
    let held = held_by(&["WhatsOnChain"]);
    let row = "a fault under one name, a refusal under another";
    s.reads(row, &p.txid, "unclear", SentMay::Wait, held).await;

    let bundle = stored_bundle(&p.store, &p.txid).await;
    let out = p.store.host_post(&bundle, std::slice::from_ref(&p.txid));
    drop(out.await.unwrap());
    assert_eq!(names().await, ["ArcadeV2", "Bitails", "WoC"]);
    let row = "one word a service, a post cut off";
    s.reads(row, &p.txid, "unclear", SentMay::Wait, held_by(&THREE))
        .await;

    p.posted(ALL, &|_| Says::Refuses).await;
    let row = "then a lone post refused by all";
    let read = s.reads(row, &p.txid, "trying", SentMay::Abort, None).await;
    let shown: Vec<_> = read.services.iter().map(|said| &*said.service).collect();
    assert_eq!(shown, THREE);
}

/// TAAL's test network is a service of its own to the abort, and is shown by
/// the one name TAAL: one entry to a person, which holds the payment for as
/// long as either of the two may.
#[tokio::test]
async fn two_services_shown_by_one_name_are_one_entry() {
    let (store, w, _) = funded(1).await;
    let txid = pay(&w, 1000).await;
    set_words(&store, &txid, "sending", "unsent").await;
    let s = of(&store, w.identity_key()).await;
    let refused = |name| says(name, &txid, "465", Holding::DoesNotHold);
    let silent = says("arcTaalTest", &txid, "503", Holding::NotKnown);
    for (row, words, open) in [
        ("one refuses", vec![refused("arcTaal"), silent], false),
        ("it refuses again", vec![refused("arcTaal")], false),
        ("the other refuses", vec![refused("arcTaalTest")], true),
    ] {
        post(&store, words).await;
        let (may, because) = match open {
            true => (SentMay::Abort, None),
            false => (SentMay::Wait, held_by(&["TAAL"])),
        };
        let read = s.reads(row, &txid, "trying", may, because).await;
        let [said] = &read.services[..] else {
            panic!("{row}: {read:#?}")
        };
        assert_eq!(said.service, "TAAL", "{row}");
        assert!(said.first_refusal.is_some(), "{row}: {said:?}");
    }
}

/// A payment received, an id nobody holds, a store that has no such call.
#[tokio::test]
async fn a_payment_the_wallet_did_not_make() {
    let (store, w, funds) = funded(1).await;
    let s = of(&store, w.identity_key()).await;
    let received: String = sqlx::query_scalar("SELECT reference FROM transactions")
        .fetch_one(store.pool())
        .await
        .unwrap();
    for of in [&funds[0], &received, &"ab".repeat(32), &String::new()] {
        assert_eq!(s.read(of).await, None, "{of}");
    }
}

/// A remote store refuses the call, and nothing is sent.
#[cfg(feature = "remote")]
#[tokio::test]
async fn a_remote_store_does_not_answer() {
    let port = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", port.local_addr().unwrap());
    let wallet = ProtoWallet::new(None);
    let client = bsv_wallet_toolbox_rs::StorageClient::new_unauthenticated(wallet, url);
    let auth = AuthId::new("02aa");
    let refused = client.sent_standing(&auth, "aa").await.unwrap_err();
    assert!(
        matches!(refused, bsv_wallet_toolbox_rs::Error::InvalidOperation(_)),
        "{refused}"
    );
    let asked = tokio::time::timeout(Duration::from_millis(100), port.accept()).await;
    assert!(asked.is_err(), "it was asked");
}

/// A payment kept (`noSend`) and mined, posted by its host and not by the
/// wallet, whose block then leaves: a node had it, so the abort is refused,
/// whatever a service says after it, and the payment holds its coins. A proof
/// frees them of it: its own, which spends them, or a rival's at the store's
/// depth, on which the abort is granted and gives back all but the lost one.
#[tokio::test]
async fn a_kept_payment_whose_block_left_holds_its_coins_until_a_proof() {
    for ends in ["its own proof", "a rival's proof"] {
        let (store, w, funds) = funded(2).await;
        let txid = pay(&w, 12_000).await;
        let s = of(&store, w.identity_key()).await;
        let row = "kept, never posted by the wallet";
        s.reads(row, &txid, "not sent", SentMay::Abort, None).await;
        mined(&store, &txid).await;
        let nothing = Some(SentBecause::NothingToDo);
        s.reads("mined", &txid, "mined", SentMay::Wait, nothing.clone())
            .await;
        assert!(store.demote_stale_proof(&txid).await.unwrap());
        let held = (false, Some(txid.clone()));
        let row = "its block left";
        s.reads(row, &txid, "seen by a node", SentMay::Wait, held_by(NOBODY))
            .await;
        for word in ["rejected", "unknown"] {
            let told = store.record_broadcast_status(&txid, "Bitails", word);
            told.await.unwrap();
            let row = format!("its block left, then {word}");
            s.reads(
                &row,
                &txid,
                "seen by a node",
                SentMay::Wait,
                held_by(NOBODY),
            )
            .await;
        }
        for fund in &funds {
            assert_eq!(coin(&store, fund).await, held, "{ends}");
        }
        if ends == "its own proof" {
            mined(&store, &txid).await;
            s.reads("mined again", &txid, "mined", SentMay::Wait, nothing)
                .await;
            for fund in &funds {
                assert_eq!(coin(&store, fund).await, held, "{ends}: it spends them");
            }
            continue;
        }
        rival_proven(&store, &txid).await;
        s.abort(&txid).await.unwrap();
        assert_eq!(
            end(&s.read(&txid).await.unwrap()).cause,
            SentEndCause::AbortedByUser
        );
        let mut coins = [coin(&store, &funds[0]).await, coin(&store, &funds[1]).await];
        coins.sort();
        assert_eq!(coins, [held, (true, None)], "one is lost, one comes back");
    }
}

/// A word kept beside a service's later one is that service's: the read shows
/// the service once, by its shown name, with the later word as its last, and
/// names it once among those that may hold the payment, beside the two that
/// never answered.
#[tokio::test]
async fn a_kept_word_shows_its_service_once() {
    let p = queued().await;
    posted_with(
        &p,
        [ARCADE, BITAILS, WOC].map(|host| {
            let says = if host == ARCADE {
                Says::Takes
            } else {
                Says::Silent
            };
            recorded(host, says, &p.txid)
        }),
    )
    .await;
    let s = Of::a(&p);
    let refused = Said {
        word: Some(StatusWord::Rejected),
        ..Default::default()
    };
    let told = p.store.hear_pushed_word(&p.txid, "ArcadeV2", &refused);
    told.await.unwrap();
    let kept: Vec<(String, String)> = sqlx::query_as(
        "SELECT provider, status FROM broadcast_seen WHERE txid = ? ORDER BY provider",
    )
    .bind(&p.txid)
    .fetch_all(p.store.pool())
    .await
    .unwrap();
    let kept: Vec<_> = kept.iter().map(|(by, word)| (&**by, &**word)).collect();
    assert!(kept.contains(&("ArcadeV2", "rejected")), "{kept:?}");
    assert!(kept.contains(&("kept:ArcadeV2", "seen")), "{kept:?}");
    let because = held_by(&THREE);
    let row = "taken, then refused by the same service";
    let read = s
        .reads(row, &p.txid, "seen by a node", SentMay::Wait, because)
        .await;
    let names: Vec<&str> = read.services.iter().map(|said| &*said.service).collect();
    assert_eq!(names, THREE);
    let arcade = &read.services[0];
    assert_eq!(arcade.last.as_ref().unwrap().kind, HeardKind::Refused);
    assert!(arcade.last_take.is_some(), "{arcade:?}");
}
