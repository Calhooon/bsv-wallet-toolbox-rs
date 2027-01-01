//! T, a payment of the wallet that is mined, over the coin A; B, a coin beside
//! it; L, a later payment of both. How T's row and its request read is set, its
//! proof comes by a road, and what a person sees of T and L is read.
#![allow(dead_code)]

use std::fmt::Write as _;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use bsv_rs::primitives::ec::PrivateKey;
use bsv_rs::transaction::{Beef, Transaction};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::monitor::ArcadeEventsTask;
use bsv_wallet_toolbox_rs::{
    Monitor, MonitorOptions, MonitorStorage, StorageSqlx, WalletStorageProvider,
};

use super::mined_net::{self, Mined};
use super::offer_clock;
use super::standing::*;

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

pub struct Scene {
    pub store: StorageSqlx,
    pub w: W,
    pub net: Arc<Mined>,
    pub t: String,
    pub raw: Vec<u8>,
    /// The coin T spends, and the one it does not, by their transactions.
    pub a: String,
    pub b: String,
    /// L's row.
    pub later: Option<i64>,
}

/// T made and signed, over A; B, that came after it, is free.
pub async fn scene() -> Scene {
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
    /// of either. One that failed, or that reads `unfail` after it did, has given
    /// A back, by its abort.
    pub async fn reads(&self, status: &str, request: &str) {
        if matches!(status, "failed" | "unfail") {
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
    pub async fn pay_later(&mut self, word: &str) {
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
    pub async fn row_of_later(&self) -> (String, String, Option<String>) {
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
    pub async fn holder(&self, source: &str) -> &'static str {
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
    pub async fn internalized(&self) -> String {
        let mut beef = Beef::new();
        let bump = beef.merge_bump(mined_net::path(&self.t, HEIGHT));
        beef.merge_raw_tx(self.raw.clone(), Some(bump)).unwrap();
        self.internalized_by(beef).await
    }

    /// T named in `beef`; the answer in a word or two.
    pub async fn internalized_by(&self, beef: Beef) -> String {
        self.named_in(beef, &self.t, 1000).await
    }

    /// The bytes the store holds of `txid`.
    pub async fn bytes_of(&self, txid: &str) -> Vec<u8> {
        sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_one(self.store.pool())
            .await
            .unwrap()
    }

    /// The payment `txid` named with its proof in the block at `height`.
    pub async fn named_with_proof(&self, txid: &str, paid: u64, height: u32) -> String {
        let mut beef = Beef::new();
        let bump = beef.merge_bump(mined_net::path(txid, height));
        beef.merge_raw_tx(self.bytes_of(txid).await, Some(bump))
            .unwrap();
        self.named_in(beef, txid, paid).await
    }

    /// The output of `paid` satoshis of `txid` named in `beef`.
    async fn named_in(&self, mut beef: Beef, txid: &str, paid: u64) -> String {
        let txid = bsv_rs::Txid::from_hex(txid).unwrap();
        let atomic = beef.to_binary_atomic(txid).unwrap();
        let entry = beef.txs().iter().find(|tx| tx.txid() == txid);
        let raw = entry.unwrap().raw_tx().unwrap();
        let tx = Transaction::from_binary(raw).unwrap();
        let mut outputs = tx.outputs().iter();
        let vout = outputs.position(|out| out.satoshis == Some(paid)).unwrap();
        let args = InternalizeActionArgs {
            tx: atomic,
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
                if said.contains("RootNotCarried") {
                    return "refused by its root".into();
                }
                assert!(
                    said.contains("Target transaction of internalizeAction has invalid status: "),
                    "{said}"
                );
                "refused by its status".into()
            }
        }
    }

    /// T's proof comes by `road`; what the caller was told, where it was.
    pub async fn proof_by(&self, road: &str) -> String {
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

    /// Two simulated days of the Monitor's own tasks; none tells of an error.
    pub async fn two_days(&self) {
        let told = self.two_days_of(true).await;
        assert!(told.is_empty(), "{told:?}");
    }

    /// Two simulated days of the Monitor's own tasks, with new headers in them
    /// or none, by which no block ages; the errors told of.
    pub async fn two_days_of(&self, headers: bool) -> Vec<String> {
        let mut told = Vec::new();
        for (minutes, daily) in DAYS {
            self.later_by(minutes).await;
            let mut options = MonitorOptions::default();
            options.tasks.check_no_sends.enabled = daily;
            options.tasks.new_header.enabled = headers;
            let store = Arc::new(self.store.clone());
            let monitor = Monitor::with_options(store, self.net.clone(), options);
            for (task, ran) in monitor.run_once().await.unwrap() {
                let errors = ran.errors.iter();
                told.extend(errors.map(|error| format!("{task:?}: {error}")));
            }
        }
        told
    }

    /// `minutes` pass.
    pub async fn later_by(&self, minutes: i64) {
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
    pub async fn read(&self) -> String {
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
    pub async fn change_of(&self, txid: &str) -> &'static str {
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
    pub async fn spends_change(&self) -> &'static str {
        match offered(&self.store, &self.w, &self.t).await {
            true => ", offered",
            false => "",
        }
    }
}
