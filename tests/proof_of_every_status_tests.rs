//! A CHECKED PROOF OF A TRANSACTION THE STORE HOLDS, WHATEVER ITS STATUS.
//!
//! T is an action of the wallet that spends the coin A, and it is mined. Its row
//! reads each status a store can hold, its request each word it can have, and
//! its proof comes by each road: handed to the store (`push`), found by the
//! proof task (`proof task`), pushed by the event stream (`stream`), brought by
//! `internalizeAction` (`internalize`), or left to two simulated days of the
//! Monitor (`two days`). Then what a person sees is read: T's status, its
//! change, and who spends A.
//!
//! A later payment L, of the coin A that T's failure gave back and of the coin
//! B, is read beside it: at once, and after two days more.
//!
//! The answers are recorded in `vectors/proof_of_every_status.txt`, a section a
//! test, the requests with one answer on one line.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/mined_net.rs"]
mod mined_net;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/standing.rs"]
mod standing;

use std::fmt::Write as _;
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use bsv_rs::primitives::ec::PrivateKey;
use bsv_rs::transaction::{Beef, Transaction};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::monitor::ArcadeEventsTask;
use bsv_wallet_toolbox_rs::{
    Monitor, MonitorOptions, MonitorStorage, StorageSqlx, WalletStorageProvider,
};
use futures::StreamExt;
use mined_net::Mined;
use standing::*;

const STATUSES: [&str; 8] = [
    "failed",
    "nosend",
    "unsigned",
    "unprocessed",
    "sending",
    "unproven",
    "nonfinal",
    "unfail",
];
const REQUESTS: [&str; 6] = [
    "nosend",
    "invalid",
    "doubleSpend",
    "unfail",
    "unmined",
    "none",
];
const ROADS: [&str; 5] = ["push", "proof task", "stream", "internalize", "two days"];
const LATER: [&str; 4] = ["unsigned", "nosend", "sending", "unproven"];

/// When the tasks run in the two days, in minutes after the last run, and
/// whether the daily one does.
const DAYS: [(i64, bool); 6] = [
    (10, false),
    (50, false),
    (300, false),
    (1080, true),
    (360, false),
    (1080, true),
];

/// The answers of a test are the ones recorded under its name.
///
/// `UPDATE_PROOF_OF_EVERY_STATUS=<folder>` writes those of the version under
/// test there.
fn recorded(test: &str, answers: &str) {
    if let Ok(folder) = std::env::var("UPDATE_PROOF_OF_EVERY_STATUS") {
        let file = std::path::Path::new(&folder).join(format!("{test}.txt"));
        std::fs::write(file, format!("## {test}\n{}\n", answers.trim_end())).unwrap();
        return;
    }
    let all = include_str!("vectors/proof_of_every_status.txt");
    let mut sections = all.split("## ").skip(1);
    let section = sections.find_map(|section| section.strip_prefix(&format!("{test}\n")));
    let section = section.unwrap_or_default().trim_end();
    let moved: Vec<String> = answers
        .trim_end()
        .lines()
        .filter(|line| !section.lines().any(|held| held == *line))
        .map(|line| format!("now: {line}"))
        .collect();
    assert!(
        answers.trim_end() == section,
        "{test}\n{}",
        moved.join("\n")
    );
}

struct Scene {
    store: StorageSqlx,
    w: W,
    net: Arc<Mined>,
    t: String,
    raw: Vec<u8>,
    /// The coin T spends, and the one it does not, by their transactions.
    a: String,
    b: String,
    /// L's row.
    later: Option<i64>,
}

/// T made and signed, over A; B, that came after it, is free.
async fn scene() -> Scene {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let a = fund(&root, &w, SUFFIXES[0]).await;
    mined_at(&store, &a, HEIGHT + 1).await;
    let t = pay(&w, 1000).await;
    let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
        .bind(&t)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let spent = mined_net::spent_by(&raw);
    assert_eq!(spent.len(), 1, "T spends one coin");
    assert_eq!(spent[0].0, a);
    let b = fund(&root, &w, SUFFIXES[1]).await;
    mined_at(&store, &b, HEIGHT + 2).await;
    let net = Arc::new(Mined::with([(t.clone(), raw.clone(), HEIGHT)]));
    Scene {
        store,
        w,
        net,
        t,
        raw,
        a,
        b,
        later: None,
    }
}

impl Scene {
    /// T's row reads `status` and its request `request`, with nothing else said
    /// of either. One that failed has given A back, by its abort.
    async fn reads(&self, status: &str, request: &str) {
        if status == "failed" {
            abort(&self.w, &self.t).await;
        }
        sqlx::query("UPDATE transactions SET status = ? WHERE txid = ?")
            .bind(status)
            .bind(&self.t)
            .execute(self.store.writer())
            .await
            .unwrap();
        let word = "UPDATE proven_tx_reqs SET status = ?, history = '{}' WHERE txid = ?";
        match request {
            "none" => {
                sql(
                    &self.store,
                    "DELETE FROM proven_tx_reqs WHERE txid = ?",
                    &self.t,
                )
                .await
            }
            _ => {
                sqlx::query(word)
                    .bind(request)
                    .bind(&self.t)
                    .execute(self.store.writer())
                    .await
                    .unwrap();
            }
        }
    }

    /// L is made of A and B, and reads `word`.
    async fn pay_later(&mut self, word: &str) {
        let args = payment_of(12_000, word == "nosend", word != "unsigned");
        self.w.create_action(args, APP).await.unwrap();
        let newest = "SELECT MAX(transaction_id) FROM transactions";
        let id: i64 = sqlx::query_scalar(newest)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        self.later = Some(id);
        if word == "unproven" {
            let (_, _, txid) = self.row_of_later().await;
            seen(&self.store, &txid.unwrap()).await;
        }
        assert_eq!(self.row_of_later().await.0, word);
        for coin in [&self.a, &self.b] {
            assert_eq!(self.holder(coin).await, "L");
        }
    }

    /// L's word, its request's and its txid.
    async fn row_of_later(&self) -> (String, String, Option<String>) {
        sqlx::query_as(
            "SELECT t.status, COALESCE(r.status, 'none'), t.txid FROM transactions t \
             LEFT JOIN proven_tx_reqs r ON r.txid = t.txid WHERE t.transaction_id = ?",
        )
        .bind(self.later)
        .fetch_one(self.store.pool())
        .await
        .unwrap()
    }

    /// Who has the coin of `source`: `T`, `L`, `free`, or `closed` for nobody.
    async fn holder(&self, source: &str) -> &'static str {
        let (spendable, by): (bool, Option<i64>) =
            sqlx::query_as("SELECT spendable, spent_by FROM outputs WHERE txid = ?")
                .bind(source)
                .fetch_one(self.store.pool())
                .await
                .unwrap();
        match by {
            Some(id) if Some(id) == self.later => "L",
            Some(_) => "T",
            None if spendable => "free",
            None => "closed",
        }
    }

    fn path(&self) -> Vec<u8> {
        path_of(&self.t)
    }

    /// T named with its proof; the answer in a word or two.
    async fn internalized(&self) -> String {
        let mut beef = Beef::new();
        let bump = beef.merge_bump(mined_net::path(&self.t, HEIGHT));
        beef.merge_raw_tx(self.raw.clone(), Some(bump)).unwrap();
        let tx = Transaction::from_binary(&self.raw).unwrap();
        let mut paid = tx.outputs().iter();
        let vout = paid.position(|out| out.satoshis == Some(1000)).unwrap();
        let args = InternalizeActionArgs {
            tx: beef
                .to_binary_atomic(bsv_rs::Txid::from_hex(&self.t).unwrap())
                .unwrap(),
            outputs: vec![InternalizeOutput {
                output_index: vout as u32,
                protocol: "basket insertion".into(),
                payment_remittance: None,
                insertion_remittance: Some(BasketInsertion {
                    basket: "kept".into(),
                    custom_instructions: None,
                    tags: None,
                }),
            }],
            description: "a payment that is mined".into(),
            labels: None,
            seek_permission: None,
        };
        match self.w.internalize_action(args, APP).await {
            Ok(answer) if answer.accepted => "accepted".into(),
            Ok(_) => "not accepted".into(),
            Err(e) => {
                let said = e.to_string();
                assert!(
                    said.contains("Target transaction of internalizeAction has invalid status: "),
                    "{said}"
                );
                "refused by its status".into()
            }
        }
    }

    /// T's proof comes by `road`; what the caller was told, where it was.
    async fn proof_by(&self, road: &str) -> String {
        self.store.set_services(self.net.clone());
        match road {
            "push" => {
                let (path, hash) = (self.path(), "cc".repeat(32));
                let push = self.store.ingest_push_proof(&self.t, &path, HEIGHT, &hash);
                push.await.unwrap();
            }
            "proof task" => {
                let pass = self.store.synchronize_transaction_statuses();
                pass.await.unwrap();
            }
            "stream" => {
                let frame = serde_json::json!({
                    "txid": self.t, "txStatus": "MINED", "blockHeight": HEIGHT,
                    "blockHash": "cc".repeat(32), "merklePath": hex::encode(self.path()),
                });
                let frame = serde_json::from_value(frame).unwrap();
                let fetch = AtomicBool::new(false);
                ArcadeEventsTask::apply_event(&self.store, &frame, &fetch)
                    .await
                    .unwrap();
            }
            "internalize" => return format!("{}; ", self.internalized().await),
            _ => self.two_days().await,
        }
        String::new()
    }

    /// Two simulated days of the Monitor's own tasks.
    async fn two_days(&self) {
        for (minutes, daily) in DAYS {
            self.later_by(minutes).await;
            let mut options = MonitorOptions::default();
            options.tasks.check_no_sends.enabled = daily;
            let store = Arc::new(self.store.clone());
            let monitor = Monitor::with_options(store, self.net.clone(), options);
            for (task, ran) in monitor.run_once().await.unwrap() {
                assert!(ran.errors.is_empty(), "{task:?}: {:?}", ran.errors);
            }
        }
    }

    /// `minutes` pass.
    async fn later_by(&self, minutes: i64) {
        pass(&self.store, minutes).await;
        let held: Vec<String> = sqlx::query_scalar("SELECT txid FROM proven_tx_reqs")
            .fetch_all(self.store.pool())
            .await
            .unwrap();
        let at = chrono::Utc::now() - chrono::Duration::minutes(minutes);
        for txid in held {
            offer_clock::last_post_at(&self.store, &txid, at).await;
        }
        sqlx::query("UPDATE locked_input_checks SET next_check_at = datetime('now', '-1 minute')")
            .execute(self.store.writer())
            .await
            .unwrap();
    }

    /// What a person sees of T, and of L.
    async fn read(&self) -> String {
        let request = request(&self.store, &self.t).await;
        let mut said = format!(
            "T {}/{}, change {}, A {}",
            word(&self.store, &self.t).await,
            request.as_deref().unwrap_or("none"),
            self.change_of(&self.t).await,
            self.holder(&self.a).await,
        );
        if self.later.is_some() {
            let (word, request, txid) = self.row_of_later().await;
            let change = match txid {
                Some(txid) => self.change_of(&txid).await,
                None => "none",
            };
            let b = self.holder(&self.b).await;
            write!(said, " | L {word}/{request}, change {change}, B {b}").unwrap();
        }
        said
    }

    /// How `txid`'s change reads: whether `listOutputs` counts it.
    async fn change_of(&self, txid: &str) -> &'static str {
        let open: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM outputs WHERE txid = ? AND change = 1 AND spendable = 1",
        )
        .bind(txid)
        .fetch_one(self.store.pool())
        .await
        .unwrap();
        match (open > 0, listed(&self.w).await.contains(txid)) {
            (true, true) => "counted",
            (true, false) => "open and not counted",
            (false, false) => "closed",
            (false, true) => "closed and counted",
        }
    }

    /// Whether a payment is given T's change.
    async fn spends_change(&self) -> &'static str {
        match offered(&self.store, &self.w, &self.t).await {
            true => ", offered",
            false => "",
        }
    }
}

/// `cells` in their order, the requests of a head with one answer on one line.
/// A few stores at a time: the proof pass waits half a second after each proof,
/// and more of them wait for each other's memory.
async fn grouped<F>(cells: impl Iterator<Item = F>) -> String
where
    F: Future<Output = (String, &'static str, String)>,
{
    let cells = futures::stream::iter(cells).buffered(12);
    let mut lines: Vec<(String, Vec<&str>, String)> = Vec::new();
    for (head, request, answer) in cells.collect::<Vec<_>>().await {
        let mut held = lines.iter_mut();
        match held.find(|(of, _, said)| *of == head && *said == answer) {
            Some((_, requests, _)) => requests.push(request),
            None => lines.push((head, vec![request], answer)),
        }
    }
    let mut said = String::new();
    for (head, requests, answer) in lines {
        writeln!(said, "{head} [{}]: {answer}", requests.join(" ")).unwrap();
    }
    said
}

/// Every status by every request, by one road.
async fn every_status_by(road: &str) -> String {
    let cells = STATUSES.iter().flat_map(|s| REQUESTS.map(|r| (*s, r)));
    grouped(cells.map(|(status, request)| async move {
        let s = scene().await;
        s.reads(status, request).await;
        let told = s.proof_by(road).await;
        let read = s.read().await;
        let read = format!("{told}{read}{}", s.spends_change().await);
        (status.to_string(), request, read)
    }))
    .await
}

/// L in each of its words beside T, which failed, by one road.
async fn a_later_payment_by(road: &str) -> String {
    let cells = LATER.iter().flat_map(|w| REQUESTS.map(|r| (*w, r)));
    grouped(cells.map(|(word, request)| async move {
        let mut s = scene().await;
        s.reads("failed", request).await;
        s.pay_later(word).await;
        let told = s.proof_by(road).await;
        let mut read = format!("{told}{}", s.read().await);
        if road != "two days" {
            s.two_days().await;
            write!(read, "\n    then {}", s.read().await).unwrap();
        }
        (format!("L {word}"), request, read)
    }))
    .await
}

#[tokio::test]
async fn a_proof_handed_to_the_store_by_every_status() {
    recorded("push", &every_status_by(ROADS[0]).await);
}

#[tokio::test]
async fn a_proof_the_proof_task_finds_by_every_status() {
    recorded("proof task", &every_status_by(ROADS[1]).await);
}

#[tokio::test]
async fn a_proof_the_stream_pushes_by_every_status() {
    recorded("stream", &every_status_by(ROADS[2]).await);
}

#[tokio::test]
async fn a_proof_internalize_action_brings_by_every_status() {
    recorded("internalize", &every_status_by(ROADS[3]).await);
}

#[tokio::test]
async fn two_days_of_the_monitor_by_every_status() {
    recorded("two days", &every_status_by(ROADS[4]).await);
}

#[tokio::test]
async fn a_later_payment_beside_a_proof_handed_to_the_store() {
    recorded("push, a later payment", &a_later_payment_by(ROADS[0]).await);
}

#[tokio::test]
async fn a_later_payment_beside_a_proof_the_proof_task_finds() {
    recorded(
        "proof task, a later payment",
        &a_later_payment_by(ROADS[1]).await,
    );
}

#[tokio::test]
async fn a_later_payment_beside_a_proof_the_stream_pushes() {
    recorded(
        "stream, a later payment",
        &a_later_payment_by(ROADS[2]).await,
    );
}

#[tokio::test]
async fn a_later_payment_beside_a_proof_internalize_action_brings() {
    recorded(
        "internalize, a later payment",
        &a_later_payment_by(ROADS[3]).await,
    );
}

#[tokio::test]
async fn a_later_payment_over_two_days_of_the_monitor() {
    recorded(
        "two days, a later payment",
        &a_later_payment_by(ROADS[4]).await,
    );
}
