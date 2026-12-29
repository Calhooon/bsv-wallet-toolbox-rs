//! A PAYMENT THAT ENDS TAKES WHAT WAS BUILT ON IT WITH IT, IN THE SAME WRITE
//! (#944). P spends a coin; C spends P's change and a second coin; U, an
//! action not signed yet, spends C's change. Each road that writes a
//! transaction `failed` is taken over that line, whole, and with a fault
//! between P's end and C's.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{
    GetMerklePathResult, GetRawTxResult, GetStatusForTxidsResult, TxStatusDetail,
};
use bsv_wallet_toolbox_rs::{
    MonitorStorage, StorageSqlx, WalletServices, WalletStorageProvider, WalletStorageWriter,
};
use standing::*;

/// A road that writes a transaction `failed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Road {
    /// `retire_undeliverable_txid`: a host's word.
    Retire,
    /// A competitor's checked proof, found by the proof pass.
    Beaten,
    /// `abortAction` of a payment queued or posted.
    AbortSending,
    /// `abortAction` of a payment never sent, its child known by bytes alone.
    AbortNoSend,
    /// `retire_poisoned_chain`.
    Poisoned,
    /// `mark_transaction_rejected`: a broadcaster's word.
    Rejected,
    /// The end of a received payment nobody took.
    HoldEnds,
    /// `mark_internalized_tx_failed`.
    Internalized,
    /// The status review, check 1: a request that reads `invalid`.
    InvalidWord,
    /// The status review, check 4: a `failed` payment an older store left.
    LeftByAnOlderStore,
    /// The send-waiting pass over bytes that are no transaction.
    Unreadable,
    /// A sync that brings the payment `failed`.
    Sync,
}

const ROADS: [Road; 12] = [
    Road::Retire,
    Road::Beaten,
    Road::AbortSending,
    Road::AbortNoSend,
    Road::Poisoned,
    Road::Rejected,
    Road::HoldEnds,
    Road::Internalized,
    Road::InvalidWord,
    Road::LeftByAnOlderStore,
    Road::Unreadable,
    Road::Sync,
];

struct Line {
    root: PrivateKey,
    store: StorageSqlx,
    w: W,
    funds: Vec<String>,
    p: String,
    c: String,
    /// U's row.
    u: i64,
    /// A second store of the wallet, for a sync.
    other: Option<StorageSqlx>,
}

async fn set_words(store: &StorageSqlx, txid: &str, row: &str, request: &str) {
    for (statement, word) in [
        ("UPDATE transactions SET status = ? WHERE txid = ?", row),
        (
            "UPDATE proven_tx_reqs SET status = ? WHERE txid = ?",
            request,
        ),
    ] {
        let set = sqlx::query(statement).bind(word).bind(txid);
        set.execute(store.writer()).await.unwrap();
    }
}

/// P `sending`; C as `child` and `request` say; U not signed.
async fn line(child: &str, request: &str) -> Line {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let mut funds = vec![fund(&root, &w, SUFFIXES[0]).await];
    let p = pay(&w, 1000).await;
    set_words(&store, &p, "unproven", "unmined").await;
    funds.push(fund(&root, &w, SUFFIXES[1]).await);
    let c = pay(&w, 12_000).await;
    set_words(&store, &c, "unproven", "unmined").await;
    unsigned(&w, 3000).await;
    let of_c: i64 = sqlx::query_scalar(
        "SELECT o.spent_by FROM outputs o WHERE o.change = 1 AND o.txid = ? \
         AND o.spent_by IS NOT NULL LIMIT 1",
    )
    .bind(&c)
    .fetch_one(store.pool())
    .await
    .unwrap();
    set_words(&store, &c, child, request).await;
    set_words(&store, &p, "sending", "unsent").await;
    Line {
        root,
        store,
        w,
        funds,
        p,
        c,
        u: of_c,
        other: None,
    }
}

/// Another transaction that spends the coin P spends.
fn competitor(coin: &str) -> Transaction {
    let mut tx = Transaction::new();
    let mut input = TransactionInput::new(coin.parse().unwrap(), 0);
    input.unlocking_script = Some(common::anyone_unlock());
    tx.inputs_mut().push(input);
    tx.outputs_mut()
        .push(TransactionOutput::new(777, common::other_lock()));
    tx
}

fn nobody_knows() -> bsv_wallet_toolbox_rs::services::mock::MockWalletServicesBuilder {
    MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(false))
        .get_status_for_txids_response(MockResponse::Error(
            bsv_wallet_toolbox_rs::services::mock::MockErrorKind::ServiceError,
            "down".into(),
        ))
}

/// Every status source answers that it does not know `txid`.
fn absent(txid: &str) -> MockWalletServices {
    nobody_knows()
        .post_beef_response(MockResponse::Error(
            bsv_wallet_toolbox_rs::services::mock::MockErrorKind::ServiceError,
            "down".into(),
        ))
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "status".into(),
            status: "success".into(),
            error: None,
            results: vec![TxStatusDetail::new(txid, "unknown", None)],
        }))
        .build()
}

fn serve(store: &StorageSqlx, services: MockWalletServices) -> Arc<dyn WalletServices> {
    let services: Arc<dyn WalletServices> = Arc::new(services);
    store.set_services(services.clone());
    services
}

impl Line {
    /// What the road finds, written ahead of it.
    async fn ready(&mut self, road: Road) {
        let (store, p) = (&self.store, self.p.as_str());
        match road {
            Road::AbortNoSend => {
                set_words(store, p, "nosend", "nosend").await;
                // C is in the store by its bytes alone.
                let unnamed = "UPDATE outputs SET spent_by = NULL WHERE txid = ?";
                sql(store, unnamed, p).await;
            }
            Road::HoldEnds => {
                sql(
                    store,
                    "UPDATE transactions SET is_outgoing = 0 WHERE txid = ?",
                    p,
                )
                .await;
                let history = "UPDATE proven_tx_reqs SET history = \
                    '{\"offers\":{\"posts\":1000,\"lastAt\":\"2020-01-01T00:00:00Z\",\
                      \"triedAt\":\"2020-01-01T00:00:00Z\"}}' WHERE txid = ?";
                sql(store, history, p).await;
            }
            Road::InvalidWord => set_words(store, p, "sending", "invalid").await,
            Road::LeftByAnOlderStore => set_words(store, p, "failed", "invalid").await,
            Road::Unreadable => {
                for statement in [
                    "UPDATE transactions SET raw_tx = X'01' WHERE txid = ?",
                    "UPDATE proven_tx_reqs SET raw_tx = X'01' WHERE txid = ?",
                ] {
                    sql(store, statement, p).await;
                }
            }
            Road::Beaten => {
                let by = competitor(&self.funds[0]).id();
                let queued = "UPDATE proven_tx_reqs SET history = \
                    json_object('competitorsQueued', json_array(?1)) WHERE txid = ?2";
                let set = sqlx::query(queued).bind(by).bind(p);
                set.execute(store.writer()).await.unwrap();
            }
            Road::Sync => {
                let identity = self.root.public_key().to_hex();
                let (other, _) = open(&self.root, "2").await;
                sync(store, &other, &identity).await;
                tokio::time::sleep(Duration::from_millis(20)).await;
                // The other device gave P up and never knew C.
                for statement in [
                    "UPDATE transactions SET status = 'failed', \
                     updated_at = strftime('%Y-%m-%dT%H:%M:%f', 'now', '+1 minute')||'+00:00' \
                     WHERE txid = ?",
                    "UPDATE proven_tx_reqs SET status = 'invalid', \
                     updated_at = strftime('%Y-%m-%dT%H:%M:%f', 'now', '+1 minute')||'+00:00' \
                     WHERE txid = ?",
                ] {
                    sql(&other, statement, p).await;
                }
                self.other = Some(other);
            }
            Road::Retire
            | Road::AbortSending
            | Road::Poisoned
            | Road::Rejected
            | Road::Internalized => {}
        }
    }

    async fn take(&self, road: Road) -> Result<(), String> {
        let (store, p) = (&self.store, self.p.as_str());
        let told = |e: bsv_wallet_toolbox_rs::Error| e.to_string();
        match road {
            Road::Retire => {
                let services = absent(p);
                let done = store.retire_undeliverable_txid(&services, p, "invalid");
                done.await.map(|_| ()).map_err(told)
            }
            Road::Beaten => {
                let by = competitor(&self.funds[0]);
                let services = nobody_knows()
                    .get_raw_tx_response(MockResponse::Success(GetRawTxResult {
                        name: "mock".into(),
                        txid: by.id(),
                        raw_tx: Some(by.to_binary()),
                        error: None,
                        could_not_look: false,
                    }))
                    .get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
                        name: Some("mock".into()),
                        merkle_path: Some(hex::encode(path_of(&by.id()))),
                        header: None,
                        error: None,
                        notes: vec![],
                    }));
                serve(store, services.build());
                let done = MonitorStorage::synchronize_transaction_statuses(store).await;
                done.map(|_| ()).map_err(told)
            }
            Road::AbortSending | Road::AbortNoSend => try_abort(&self.w, p).await,
            Road::Poisoned => {
                let services = absent(p);
                let done = store.retire_poisoned_chain(&services, p, "invalid", true);
                done.await.map(|_| ()).map_err(told)
            }
            Road::Rejected => {
                let done = MonitorStorage::mark_transaction_rejected(store, p, false).await;
                done.map(|_| ()).map_err(told)
            }
            Road::HoldEnds | Road::Unreadable => {
                serve(store, absent(p));
                pass(store, 120).await;
                let done = MonitorStorage::send_waiting_transactions(store, Duration::ZERO);
                done.await.map(|_| ()).map_err(told)
            }
            Road::Internalized => {
                let done = WalletStorageWriter::mark_internalized_tx_failed(store, p).await;
                done.map_err(told)
            }
            Road::InvalidWord | Road::LeftByAnOlderStore => {
                let done = MonitorStorage::review_status(store).await;
                done.map(|_| ()).map_err(told)
            }
            Road::Sync => {
                let (from, to) = (self.other.clone().unwrap(), store.clone());
                let identity = self.root.public_key().to_hex();
                let done = tokio::spawn(async move { sync(&from, &to, &identity).await });
                done.await.map_err(|e| e.to_string())
            }
        }
    }

    /// The words of P, C and U, and of the requests of P and C.
    async fn words(&self) -> [String; 5] {
        let u = sqlx::query_scalar("SELECT status FROM transactions WHERE transaction_id = ?")
            .bind(self.u)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        [
            word(&self.store, &self.p).await,
            word(&self.store, &self.c).await,
            u,
            request(&self.store, &self.p).await.unwrap(),
            request(&self.store, &self.c).await.unwrap(),
        ]
    }

    /// Open outputs of C and U, and the records of a payment that stands on
    /// an ended one.
    async fn open_and_recorded(&self) -> (i64, i64) {
        sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM outputs o JOIN transactions t USING (transaction_id) \
                     WHERE o.spendable = 1 AND (t.txid = ?1 OR t.transaction_id = ?2)), \
                    (SELECT COUNT(*) FROM monitor_events WHERE event = 'inputHeldByAnother')",
        )
        .bind(&self.c)
        .bind(self.u)
        .fetch_one(self.store.pool())
        .await
        .unwrap()
    }

    /// A fault in the write that ends C.
    async fn cut(&self) {
        let trigger = format!(
            "CREATE TRIGGER cut BEFORE UPDATE OF status ON transactions \
             WHEN NEW.status = 'failed' AND OLD.txid = '{}' \
             BEGIN SELECT RAISE(ABORT, 'cut'); END",
            self.c
        );
        let made = sqlx::query(sqlx::AssertSqlSafe(trigger));
        made.execute(self.store.writer()).await.unwrap();
    }

    async fn uncut(&self) {
        let dropped = sqlx::query("DROP TRIGGER cut").execute(self.store.writer());
        dropped.await.unwrap();
    }

    /// The coin from outside that C spends is not free for another payment
    /// but where an explorer was asked of it.
    async fn outside_coin_is_held(&self) -> bool {
        coin(&self.store, &self.funds[1]).await == (false, Some(self.c.clone()))
    }
}

/// Each road over a line nobody took: P, C and U have ended after its one
/// write, their change is closed and nothing is left on record.
#[tokio::test]
async fn every_road_ends_what_is_built_on_the_payment_it_ends() {
    let mut wrong = Vec::new();
    for road in ROADS {
        let mut line = line("sending", "unsent").await;
        line.ready(road).await;
        let answered = line.take(road).await;
        let words = line.words().await;
        let ended = words[..3].iter().all(|word| word == "failed") && words[4] == "invalid";
        let left = line.open_and_recorded().await;
        let held = line.outside_coin_is_held().await;
        // The review asks an explorer after the commit, and it lists the coin.
        let asks = matches!(road, Road::InvalidWord | Road::LeftByAnOlderStore);
        if answered.is_err() || !ended || left != (0, 0) || held == asks {
            wrong.push(format!(
                "{road:?}: {answered:?} {words:?} (open, recorded) {left:?} held {held}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A fault between P's end and C's: neither has ended, and the road taken
/// again ends the line.
#[tokio::test]
async fn a_fault_between_the_two_ends_leaves_neither() {
    let mut wrong = Vec::new();
    for road in ROADS {
        let mut line = line("sending", "unsent").await;
        line.ready(road).await;
        let before = line.words().await;
        line.cut().await;
        let answered = line.take(road).await;
        let after = line.words().await;
        // A request may go on waiting under either of its two words.
        if after[..3] != before[..3] || after[3] != before[3] || after[4] != before[4] {
            wrong.push(format!("{road:?}: {answered:?} {before:?} -> {after:?}"));
        }
        line.uncut().await;
        if road == Road::Unreadable {
            // The pass went on to post C, which holds the line until every
            // broadcaster refuses it; and it looks at P again after its wait.
            for txid in [&line.p, &line.c] {
                let waited = "UPDATE proven_tx_reqs SET history = '{}' WHERE txid = ?";
                sql(&line.store, waited, txid).await;
                let posted = "DELETE FROM action_records WHERE txid = ?";
                sql(&line.store, posted, txid).await;
            }
            sqlx::query("DELETE FROM monitor_state WHERE key = 'broadcasters_silent'")
                .execute(line.store.writer())
                .await
                .unwrap();
        }
        let again = line.take(road).await;
        let words = line.words().await;
        if again.is_err() || words[..3].iter().any(|word| word != "failed") {
            wrong.push(format!("{road:?} again: {again:?} {words:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A child a broadcaster took, and U on it. Its post carried P whole, so no
/// road ends P but a competitor's checked proof, and that one ends all three.
/// Where P reads `failed` without one (an older store, a sync), the child
/// stands, its change withheld, and U, which nobody took, ends.
#[tokio::test]
async fn a_child_a_broadcaster_took_ends_on_a_competitors_proof_alone() {
    let mut wrong = Vec::new();
    for road in ROADS {
        let mut line = line("unproven", "unmined").await;
        line.ready(road).await;
        let stood = line.words().await[0].clone();
        let answered = line.take(road).await;
        let words = line.words().await;
        println!("{road:?}: {answered:?} {words:?}");
        let expected = match road {
            Road::Beaten => ["failed", "failed", "failed"],
            Road::LeftByAnOlderStore | Road::Sync => ["failed", "unproven", "failed"],
            _ => [stood.as_str(), "unproven", "unsigned"],
        };
        if words[..3] != expected {
            wrong.push(format!("{road:?}: {words:?}"));
        }
        let refuses = matches!(road, Road::Retire | Road::AbortSending | Road::AbortNoSend);
        if answered.is_err() != refuses {
            wrong.push(format!("{road:?}: {answered:?}"));
        }
        if words[0] == "failed" && listed(&line.w).await.contains(&line.c) {
            wrong.push(format!("{road:?}: the change of C is offered"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A payment built on P is proven: nothing built on it is ended by any road.
#[tokio::test]
async fn a_completed_descendant_leaves_the_line_as_it_is() {
    for road in [Road::Internalized, Road::LeftByAnOlderStore] {
        let mut line = line("completed", "completed").await;
        line.ready(road).await;
        line.take(road).await.unwrap();
        let words = line.words().await;
        assert_eq!(words[1], "completed", "{road:?}");
        assert_eq!(words[2], "unsigned", "{road:?}");
    }
}

// ---- a request that reads `doubleSpend`

/// The word stays on every retire of the payment and of its parent.
#[tokio::test]
async fn a_double_spend_word_is_kept_by_every_retire() {
    let mut wrong = Vec::new();
    for road in ROADS {
        for of_the_child in [false, true] {
            if !of_the_child
                && matches!(
                    road,
                    Road::Beaten
                        | Road::HoldEnds
                        | Road::InvalidWord
                        | Road::Unreadable
                        | Road::Sync
                        | Road::AbortNoSend
                )
            {
                // These read the request's own word to choose the payment.
                continue;
            }
            let mut line = line("sending", "unsent").await;
            line.ready(road).await;
            let of = if of_the_child { &line.c } else { &line.p };
            let word = "UPDATE proven_tx_reqs SET status = 'doubleSpend' WHERE txid = ?";
            sql(&line.store, word, of).await;
            line.take(road).await.unwrap();
            let words = line.words().await;
            let kept = &words[if of_the_child { 4 } else { 3 }];
            if kept != "doubleSpend" || words[1] != "failed" {
                wrong.push(format!("{road:?} child {of_the_child}: {words:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

// ---- beaten at depth

/// O, built on a payment that stands, is beaten by a competitor's checked
/// proof; M, built on O, was posted before, and a source answered that it
/// has seen it, so no abort ends M. A fault cuts the pass after O's end.
/// M ends with O, in O's write; nothing of it is left to settle.
#[tokio::test]
async fn what_is_built_on_a_beaten_payment_ends_whatever_a_broadcaster_said() {
    let mut line = line("unproven", "unmined").await;
    let seen = "INSERT INTO broadcast_seen (txid, provider, status) VALUES (?, 'chain', 'seen')";
    sql(&line.store, seen, &line.c).await;
    line.ready(Road::Beaten).await;
    line.cut().await;
    let _ = line.take(Road::Beaten).await;
    line.uncut().await;
    let after_the_fault = line.words().await;
    // The monitor goes on.
    for _ in 0..3 {
        line.take(Road::Beaten).await.unwrap();
        MonitorStorage::review_status(&line.store).await.unwrap();
        let sent = MonitorStorage::send_waiting_transactions(&line.store, Duration::ZERO);
        sent.await.unwrap();
    }
    let words = line.words().await;
    assert_eq!(
        words.each_ref().map(String::as_str),
        ["failed", "failed", "failed", "doubleSpend", "invalid"],
        "after the fault {after_the_fault:?}; abort of M: {:?}",
        try_abort(&line.w, &line.c).await
    );
    assert_eq!(line.open_and_recorded().await, (0, 0));
}

// ---- a request that waits beside an ended transaction

async fn history(store: &StorageSqlx, txid: &str) -> serde_json::Value {
    let history: String = sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    serde_json::from_str(&history).unwrap()
}

fn notes_of(history: &serde_json::Value, what: &str) -> usize {
    let notes = history["notes"].as_array().cloned().unwrap_or_default();
    notes.iter().filter(|note| note["what"] == what).count()
}

/// A `failed` row beside a request that waits to be sent, as a sync or an
/// older store leaves it: one pass ends the request, says why, and tells its
/// caller; the next pass has nothing to do.
#[tokio::test]
async fn a_request_that_waits_beside_an_ended_transaction_is_ended_by_the_pass() {
    for waits in ["unsent", "sending"] {
        let (store, w, _) = funded(1).await;
        let p = pay(&w, 1000).await;
        set_words(&store, &p, "failed", waits).await;
        let services = Arc::new(absent(&p));
        store.set_services(services.clone() as Arc<dyn WalletServices>);
        pass(&store, 60).await;
        let first = MonitorStorage::send_waiting_transactions(&store, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            request(&store, &p).await.as_deref(),
            Some("invalid"),
            "{waits}"
        );
        assert_eq!(word(&store, &p).await, "failed");
        let told = first.unwrap().send_with_results.unwrap();
        assert_eq!((told.len(), told[0].status.as_str()), (1, "failed"));
        assert_eq!(
            notes_of(&history(&store, &p).await, "endedWithItsTransaction"),
            1
        );
        let again = MonitorStorage::send_waiting_transactions(&store, Duration::ZERO)
            .await
            .unwrap();
        assert!(again.is_none(), "the next pass does not meet it");
        assert_eq!(services.call_count("post_beef"), 0);
    }
}

/// A child the rule leaves, met by the send-waiting pass: its ended parent
/// has another child that is `completed`. The request says once why it is
/// not offered, and keeps its word.
#[tokio::test]
async fn a_request_not_offered_over_an_ended_parent_says_why_once() {
    let line = line("sending", "unsent").await;
    set_words(&line.store, &line.p, "failed", "invalid").await;
    let services = Arc::new(absent(&line.c));
    line.store
        .set_services(services.clone() as Arc<dyn WalletServices>);
    pass(&line.store, 60).await;
    for _ in 0..3 {
        MonitorStorage::send_waiting_transactions(&line.store, Duration::ZERO)
            .await
            .unwrap();
    }
    assert_eq!(services.call_count("post_beef"), 0);
    assert_eq!(
        request(&line.store, &line.c).await.as_deref(),
        Some("unsent")
    );
    let history = history(&line.store, &line.c).await;
    assert_eq!(notes_of(&history, "notOfferedOverEnded"), 1, "{history}");
    let notes = history["notes"].as_array().unwrap();
    assert!(notes.iter().any(|note| note["ancestor"] == line.p.as_str()));
}
