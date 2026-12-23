//! One wallet over a manager of two stores, A and B, one of them active at a
//! time, and backups that only receive, each fed its own chunk size; beside
//! them the truth, kept from what the wallet answered and what the network
//! took, never from a store.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bsv_rs::primitives::{PrivateKey, PublicKey};
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{Beef, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::*;
use bsv_rs::Txid;
use bsv_wallet_toolbox_rs::storage::{RequestSyncChunkArgs, SyncOffset};
use bsv_wallet_toolbox_rs::*;

use super::chain::{spends, Chain, Headers};
use crate::common::{
    anyone_lock, anyone_unlock, derived_key, other_lock, p2pkh_bytes, payment, wallet_on_manager,
};
use crate::sync_support::ENTITIES;

const APP: Option<&str> = Some("test.local");
const PREFIX: &str = "dW5mYWlsLXByZWZpeA==";
const SUFFIX: &str = "dW5mYWlsLXN1ZmZpeA==";
/// `createAction` spends every coin it may on an output of this value.
const ALL: u64 = 2_099_999_999_999_999;

/// Where a transaction stands with the wallet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    /// An action not signed: its inputs are taken, it has no coin yet.
    Unsigned,
    /// Signed or received, and not given up.
    Standing,
    /// Aborted: its inputs are free.
    Aborted,
    /// Ended by a broadcaster's word or with an ancestor: the chain gives
    /// its inputs back.
    Refused,
}

pub struct Tx {
    pub reference: String,
    pub txid: String,
    pub inputs: Vec<String>,
    /// Its coins of the wallet, by output index.
    change: Vec<u32>,
    pub state: State,
    incoming: bool,
}

/// How an action is made or signed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Send {
    /// `noSend`: signed, not posted.
    Held,
    Delayed,
    /// Posted at once, a broadcaster answering or not.
    Now(bool),
}

/// A backup that only receives: its rows a chunk, how often each chunk is
/// applied.
pub struct Cut {
    pub name: &'static str,
    rows: u32,
    times: usize,
    pub store: Arc<StorageSqlx>,
}

pub struct Rig {
    pub chain: Chain,
    pub wallet: Wallet<WalletStorageManager, Chain>,
    root: PrivateKey,
    id: String,
    pub stores: [Arc<StorageSqlx>; 2],
    pub cuts: Vec<Cut>,
    pub active: usize,
    pub txs: Vec<Tx>,
    received: Vec<InternalizeActionArgs>,
    /// Aborted transactions the network took that the store left `failed`.
    pub stay_failed: Vec<usize>,
}

fn key(n: usize) -> String {
    format!("{:064x}", n + 1)
}

async fn store(n: usize, id: &str) -> Arc<StorageSqlx> {
    let s = Arc::new(StorageSqlx::in_memory().await.unwrap());
    s.migrate("history", &key(n)).await.unwrap();
    s.make_available().await.unwrap();
    s.set_chain_tracker(Arc::new(Headers)).await;
    let any = MonitorStorage::set_max_acceptable_proof_height(&*s, u32::MAX);
    any.await.unwrap();
    let (user, _) = s.find_or_insert_user(id).await.unwrap();
    (s.update_user_active_storage(user.user_id, &key(0)).await).unwrap();
    s
}

/// One reading of every coin and every transaction, by reference.
pub type Rows = (
    BTreeMap<String, (bool, Option<String>)>,
    BTreeMap<String, String>,
);

pub async fn rows(s: &StorageSqlx) -> Rows {
    let coins: Vec<(String, i64, bool, Option<String>)> = ::sqlx::query_as(
        "SELECT t.reference, o.vout, o.spendable, x.reference FROM outputs o \
         JOIN transactions t ON t.transaction_id = o.transaction_id \
         LEFT JOIN transactions x ON x.transaction_id = o.spent_by",
    )
    .fetch_all(s.pool())
    .await
    .unwrap();
    let txs: Vec<(String, String)> = ::sqlx::query_as(
        "SELECT reference, status || ' ' || COALESCE(txid, '') || ' ' || \
         length(COALESCE(raw_tx, '')) FROM transactions",
    )
    .fetch_all(s.pool())
    .await
    .unwrap();
    let coins = (coins.into_iter()).map(|(r, v, open, by)| (format!("{r}.{v}"), (open, by)));
    (coins.collect(), txs.into_iter().collect())
}

impl Rig {
    pub async fn new() -> Self {
        let root = PrivateKey::random();
        let id = root.public_key().to_hex();
        let stores = [store(0, &id).await, store(1, &id).await];
        let mut cuts = Vec::new();
        for (n, (name, rows, times)) in [
            ("whole", 1000, 1),
            ("1 a chunk", 1, 1),
            ("3 a chunk", 3, 1),
            ("5 a chunk", 5, 1),
            ("3 a chunk, twice", 3, 2),
        ]
        .into_iter()
        .enumerate()
        {
            let store = store(2 + n, &id).await;
            cuts.push(Cut {
                name,
                rows,
                times,
                store,
            });
        }
        let chain = Chain::new();
        let manager = WalletStorageManager::new(
            id.clone(),
            Some(stores[0].clone() as Arc<dyn MonitorStorage>),
            Some(vec![stores[1].clone() as Arc<dyn MonitorStorage>]),
        );
        manager.make_available().await.unwrap();
        let wallet = wallet_on_manager(&root, manager, chain.clone()).await;
        Self {
            chain,
            wallet,
            root,
            id,
            stores,
            cuts,
            active: 0,
            txs: vec![],
            received: vec![],
            stay_failed: vec![],
        }
    }

    /// A payment to the wallet, not one of its actions.
    pub fn incoming(&self, n: usize) -> bool {
        self.txs[n].incoming
    }

    pub fn on_network(&self, n: usize) -> bool {
        (self.chain.net.lock().unwrap().holds).contains(&self.txs[n].txid)
    }

    pub fn store(&self) -> &Arc<StorageSqlx> {
        &self.stores[self.active]
    }

    /// The wallet receives a coin of 9500.
    pub async fn receive(&mut self) {
        let sender = PrivateKey::random().public_key();
        let (tx, paid) = self.paying(&sender);
        let args = InternalizeActionArgs {
            tx: tx.clone(),
            outputs: vec![payment(0, PREFIX, SUFFIX, &sender.to_hex())],
            description: "a payment in".into(),
            labels: None,
            seek_permission: None,
        };
        self.chain.net.lock().unwrap().answers = true;
        let done = self.wallet.internalize_action(args.clone(), APP).await;
        done.unwrap();
        self.received.push(args);
        self.txs.push(Tx {
            reference: String::new(),
            inputs: spends(&paid),
            txid: paid.id(),
            change: vec![0],
            state: State::Standing,
            incoming: true,
        });
    }

    /// An atomic BEEF that pays the wallet 9500 from `sender`, spending an
    /// output of a mined transaction no other payment spends.
    fn paying(&self, sender: &PublicKey) -> (Vec<u8>, Transaction) {
        let from = |txid: Txid| {
            let mut input = TransactionInput::new(txid, 0);
            input.unlocking_script = Some(anyone_unlock());
            input
        };
        let to = |satoshis, locking_script| TransactionOutput {
            satoshis: Some(satoshis),
            locking_script,
            change: false,
        };
        let mut parent = Transaction::new();
        let mined = PrivateKey::random().public_key().to_hex();
        (parent.inputs_mut()).push(from(Txid::from_hex(&mined[2..]).unwrap()));
        parent.outputs_mut().push(to(10_000, anyone_lock()));
        let parent_txid = Txid::from_hex(&parent.id()).unwrap();
        let lock = p2pkh_bytes(&derived_key(&self.root, sender, PREFIX, SUFFIX));
        let mut child = Transaction::new();
        child.set_version(1);
        child.inputs_mut().push(from(parent_txid));
        (child.outputs_mut()).push(to(9500, LockingScript::from_binary(&lock).unwrap()));
        let mut beef = Beef::new();
        let bump = beef.merge_bump(self.chain.net.lock().unwrap().path(&parent.id()));
        beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
        beef.merge_raw_tx(child.to_binary(), None).unwrap();
        let txid = Txid::from_hex(&child.id()).unwrap();
        (beef.to_binary_atomic(txid).unwrap(), child)
    }

    /// The same payment handed over again.
    pub async fn receive_again(&mut self, n: usize) {
        let args = self.received[n % self.received.len()].clone();
        let _ = self.wallet.internalize_action(args, APP).await;
    }

    /// An action paying `satoshis`, signed and sent as `send`, or left
    /// unsigned (`None`). `None` where the coins do not cover it.
    pub async fn create(&mut self, satoshis: u64, send: Option<Send>) -> Option<usize> {
        self.chain.net.lock().unwrap().answers = send == Some(Send::Now(true));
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
            labels: Some(vec!["underReceivedRule".into()]),
            options: Some(CreateActionOptions {
                sign_and_process: Some(send.is_some()),
                no_send: Some(send == Some(Send::Held)),
                accept_delayed_broadcast: Some(send != Some(Send::Now(true))),
                ..Default::default()
            }),
        };
        if let Some(Send::Now(_)) = send {
            let options = args.options.clone().map(|o| CreateActionOptions {
                accept_delayed_broadcast: Some(false),
                ..o
            });
            return self.created(CreateActionArgs { options, ..args }).await;
        }
        self.created(args).await
    }

    async fn created(&mut self, args: CreateActionArgs) -> Option<usize> {
        let made = match self.wallet.create_action(args, APP).await {
            Ok(made) => made,
            Err(bsv_rs::Error::WalletReviewActions(refusal)) => {
                return Some(
                    self.posted_unanswered(&refusal.txid.unwrap().to_string())
                        .await,
                )
            }
            Err(e) => {
                let e = e.to_string().to_lowercase();
                assert!(e.contains("insufficient"), "createAction: {e}");
                return None;
            }
        };
        let (bytes, reference, state) = match made.signable_transaction {
            Some(s) => (
                s.tx,
                bsv_rs::primitives::to_base64(&s.reference),
                State::Unsigned,
            ),
            None => (made.tx.unwrap(), String::new(), State::Standing),
        };
        // A `noSend` answer carries the transaction's own bytes.
        let tx = Transaction::from_atomic_beef(&bytes)
            .or_else(|_| Transaction::from_binary(&bytes))
            .unwrap();
        Some(self.keep(&tx, reference, state))
    }

    /// The action a post no broadcaster answered left: its bytes are read
    /// from the store.
    async fn posted_unanswered(&mut self, txid: &str) -> usize {
        let raw: Vec<u8> = ::sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_one(self.store().pool())
            .await
            .unwrap();
        let tx = Transaction::from_binary(&raw).unwrap();
        self.keep(&tx, String::new(), State::Standing)
    }

    fn keep(&mut self, tx: &Transaction, reference: String, state: State) -> usize {
        let other = other_lock().to_binary();
        let change = (0u32..)
            .zip(tx.outputs())
            .filter(|(_, o)| o.locking_script.to_binary() != other)
            .map(|(vout, _)| vout)
            .collect();
        self.txs.push(Tx {
            reference,
            // An unsigned transaction's id is not the one it is signed to.
            txid: match state {
                State::Unsigned => String::new(),
                _ => tx.id(),
            },
            inputs: spends(tx),
            change,
            state,
            incoming: false,
        });
        self.txs.len() - 1
    }

    /// Signs the unsigned action `n`, on whichever store is active.
    pub async fn sign(&mut self, n: usize, send: Send) {
        self.chain.net.lock().unwrap().answers = send == Send::Now(true);
        let args = SignActionArgs {
            spends: Default::default(),
            reference: self.txs[n].reference.clone(),
            options: Some(SignActionOptions {
                no_send: Some(send == Send::Held),
                accept_delayed_broadcast: Some(!matches!(send, Send::Now(_))),
                ..Default::default()
            }),
        };
        let done = self.wallet.sign_action(args, APP).await;
        self.txs[n].txid = match done {
            Ok(done) => done.txid.unwrap().to_string(),
            Err(bsv_rs::Error::WalletReviewActions(_)) => {
                let sql = "SELECT txid FROM transactions WHERE reference = ?";
                let read = ::sqlx::query_scalar(sql).bind(&self.txs[n].reference);
                read.fetch_one(self.store().pool()).await.unwrap()
            }
            Err(e) => panic!("signAction: {e}"),
        };
        self.txs[n].state = State::Standing;
    }

    /// Whether the abort of `n` was honoured.
    pub async fn abort(&mut self, n: usize) -> bool {
        let tx = &self.txs[n];
        let reference = match tx.state {
            State::Unsigned => tx.reference.clone(),
            _ => tx.txid.clone(),
        };
        let done = self.wallet.abort_action(AbortActionArgs { reference }, APP);
        let done = done.await.is_ok();
        if done {
            self.txs[n].state = State::Aborted;
            self.end_children(n);
        }
        done
    }

    /// What is built on an ended transaction ends with it.
    fn end_children(&mut self, n: usize) {
        for child in self.children(n) {
            if self.txs[child].state != State::Refused {
                self.txs[child].state = State::Refused;
                self.end_children(child);
            }
        }
    }

    fn children(&self, n: usize) -> Vec<usize> {
        let of = |o: &String| o.split('.').next() == Some(self.txs[n].txid.as_str());
        (0..self.txs.len())
            .filter(|&c| self.txs[c].inputs.iter().any(of))
            .collect()
    }

    fn parents(&self, n: usize) -> Vec<usize> {
        (0..self.txs.len())
            .filter(|&p| self.children(p).contains(&n))
            .collect()
    }

    /// Whether the network could hold `n` and all it is built on.
    pub fn admits(&self, n: usize) -> bool {
        let tx = &self.txs[n];
        tx.state != State::Unsigned
            && !tx.txid.is_empty() // Aborted before it was signed.
            && (self.chain.net.lock().unwrap()).admits(&tx.txid, &tx.inputs)
            && self.parents(n).into_iter().all(|p| self.admits(p))
    }

    /// The network has `n`, and so all it is built on: a frame of each.
    pub async fn seen(&mut self, n: usize) {
        for parent in self.parents(n) {
            if !self.txs[parent].incoming {
                Box::pin(self.seen(parent)).await;
            }
        }
        let (txid, inputs) = (self.txs[n].txid.clone(), self.txs[n].inputs.clone());
        self.chain.net.lock().unwrap().take(&txid, &inputs);
        let frame = MonitorStorage::mark_transaction_seen_on_network(&**self.store(), &txid);
        frame.await.unwrap();
        self.reread(n).await;
    }

    /// Block with `n`: the proof pass of the active store.
    pub async fn mined(&mut self, n: usize) {
        self.seen(n).await;
        (self.chain.net.lock().unwrap().mined).insert(self.txs[n].txid.clone());
        let store = self.store().clone();
        store.synchronize_transaction_statuses().await.unwrap();
        self.reread(n).await;
    }

    /// Whether the store took an ended transaction back. An aborted one it
    /// must; one whose inputs it still holds waits for its proof.
    async fn reread(&mut self, n: usize) {
        let was = self.txs[n].state;
        if was == State::Aborted || was == State::Refused {
            let status = self.status(n).await;
            if was == State::Aborted && status == "failed" {
                self.stay_failed.push(n);
            }
            if status != "failed" {
                self.txs[n].state = State::Standing;
            }
        }
    }

    pub async fn status(&self, n: usize) -> String {
        ::sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
            .bind(&self.txs[n].txid)
            .fetch_one(self.store().pool())
            .await
            .unwrap()
    }

    /// A broadcaster refuses `n`, which the network does not hold.
    pub async fn refused(&mut self, n: usize) {
        let txid = self.txs[n].txid.clone();
        let word = MonitorStorage::mark_transaction_rejected(&**self.store(), &txid, false);
        word.await.unwrap();
        if self.status(n).await == "failed" {
            self.txs[n].state = State::Refused;
        }
    }

    /// The re-check of the coins ended transactions hold, every one due.
    pub async fn recheck(&self, s: &StorageSqlx) {
        s.adopt_locked_inputs().await.unwrap();
        for _ in 0..s.locked_inputs_pending().await.unwrap() {
            // One a pass: a pass pauses between two.
            let due = "UPDATE locked_input_checks SET next_check_at = \
                       datetime('2020-01-01', '+' || attempts || ' days')";
            ::sqlx::query(due).execute(s.writer()).await.unwrap();
            (s.recheck_locked_inputs(&self.chain, 1, true).await).unwrap();
        }
    }

    pub async fn switch(&mut self) {
        self.active = 1 - self.active;
        let to = key(self.active);
        self.wallet.storage().set_active(&to).await.unwrap();
    }

    /// The active store to every other.
    pub async fn back_up(&self) {
        self.wallet.storage().update_backups().await.unwrap();
        for cut in &self.cuts {
            self.drain(&cut.store, cut.rows, cut.times).await;
        }
    }

    /// The active store into a new one.
    pub async fn fresh(&self) -> Arc<StorageSqlx> {
        let new = store(99, &self.id).await;
        self.drain(&new, 1000, 1).await;
        new
    }

    /// All of the active store into `to`, `n` rows a chunk, each chunk
    /// applied `times` times.
    pub async fn drain(&self, to: &StorageSqlx, n: u32, times: usize) {
        let from = self.store();
        let mut offsets = ENTITIES.map(|name| SyncOffset {
            name: name.into(),
            offset: 0,
        });
        loop {
            let args = RequestSyncChunkArgs {
                from_storage_identity_key: from.storage_identity_key(),
                to_storage_identity_key: to.storage_identity_key(),
                identity_key: self.id.clone(),
                since: None,
                max_rough_size: 10_000_000,
                max_items: n,
                offsets: offsets.to_vec(),
            };
            let chunk = from.get_sync_chunk(args.clone()).await.unwrap();
            let mut done = false;
            for _ in 0..times {
                let applied = to.process_sync_chunk(args.clone(), chunk.clone()).await;
                done = applied.unwrap().done;
            }
            if done {
                return;
            }
            let chunk = serde_json::to_value(&chunk).unwrap();
            for offset in &mut offsets {
                let rows = chunk[format!("{}s", offset.name)].as_array();
                let basket = chunk[format!("{}es", offset.name)].as_array();
                offset.offset += rows.or(basket).map_or(0, |rows| rows.len() as u32);
            }
        }
    }

    /// `listOutputs` of the default basket and `listActions`.
    pub async fn listed(&self, s: &StorageSqlx) -> (BTreeSet<String>, BTreeSet<String>) {
        let user = s.find_or_insert_user(&self.id).await.unwrap().0.user_id;
        let auth = AuthId::with_user_id(&self.id, user);
        let args = serde_json::json!({"basket": "default", "limit": 10000});
        let args = serde_json::from_value(args).unwrap();
        let coins = s.list_outputs(&auth, args).await.unwrap().outputs;
        let args = serde_json::json!({"labels": [], "limit": 10000, "includeOutputs": true});
        let args = serde_json::from_value(args).unwrap();
        let actions = s.list_actions(&auth, args).await.unwrap().actions;
        let action = |a: &WalletAction| {
            let mut a = serde_json::to_value(a).unwrap();
            if let Some(outputs) = a["outputs"].as_array_mut() {
                outputs.sort_by_key(|o| o["outputIndex"].as_i64());
            }
            a.to_string()
        };
        (
            (coins.iter().map(|o| serde_json::to_string(o).unwrap())).collect(),
            actions.iter().map(action).collect(),
        )
    }

    /// Whether `n` can never be a transaction of the chain: the network
    /// holds another spend of its coin, or it is built on one that ended.
    fn doomed(&self, n: usize) -> bool {
        let tx = &self.txs[n];
        !(self.chain.net.lock().unwrap()).admits(&tx.txid, &tx.inputs)
            || (self.parents(n).into_iter())
                .any(|p| self.txs[p].state != State::Standing || self.doomed(p))
    }

    /// The coins of the wallet: those that are unspent, and those that a
    /// transaction not given up, or one the network holds, spends.
    pub fn truth(&self) -> (BTreeSet<String>, BTreeSet<String>) {
        let mut spent: BTreeSet<String> = BTreeSet::new();
        let net = self.chain.net.lock().unwrap();
        for tx in &self.txs {
            let on_chain = net.holds.contains(&tx.txid);
            if on_chain || matches!(tx.state, State::Standing | State::Unsigned) {
                spent.extend(tx.inputs.iter().cloned());
            }
        }
        drop(net);
        let mut unspent = BTreeSet::new();
        for (n, tx) in self.txs.iter().enumerate() {
            if tx.state == State::Standing && !self.doomed(n) {
                let coins = tx.change.iter().map(|vout| format!("{}.{vout}", tx.txid));
                unspent.extend(coins.filter(|coin| !spent.contains(coin)));
            }
        }
        (unspent, spent)
    }

    /// What of the truth `s` gets wrong: a coin of the wallet closed with
    /// nothing that will ask the chain (`settled`: closed at all), or a
    /// spent one offered.
    pub async fn wrong(&self, s: &StorageSqlx, settled: bool) -> Vec<String> {
        let held: Vec<(String, bool, bool)> = ::sqlx::query_as(
            "SELECT COALESCE(t.txid, '') || '.' || o.vout, o.spendable, \
                    COALESCE(x.status = 'failed', 0) \
                    OR EXISTS (SELECT 1 FROM monitor_events e WHERE e.event = 'outputWithheld' \
                               AND e.details LIKE 'outputId=' || o.output_id || ' %') \
             FROM outputs o JOIN transactions t ON t.transaction_id = o.transaction_id \
             LEFT JOIN transactions x ON x.transaction_id = o.spent_by",
        )
        .fetch_all(s.pool())
        .await
        .unwrap();
        let (unspent, spent) = self.truth();
        let mut wrong = Vec::new();
        for coin in &unspent {
            match held.iter().find(|(c, ..)| c == coin) {
                None => wrong.push(format!("MISSING {coin}")),
                Some((_, false, asked)) if settled || !asked => wrong.push(format!("LOST {coin}")),
                _ => {}
            }
        }
        let offered = held
            .iter()
            .filter(|(c, open, _)| *open && spent.contains(c));
        wrong.extend(offered.map(|(coin, ..)| format!("OFFERED {coin}")));
        wrong
    }

    /// The coins the create door of `s` takes when asked for everything,
    /// that the wallet has spent.
    pub async fn picked_spent(&self, s: &StorageSqlx) -> Vec<String> {
        let user = s.find_or_insert_user(&self.id).await.unwrap().0.user_id;
        let auth = AuthId::with_user_id(&self.id, user);
        let args = CreateActionArgs {
            description: "every coin".into(),
            input_beef: None,
            inputs: None,
            outputs: Some(vec![CreateActionOutput {
                locking_script: other_lock().to_binary(),
                satoshis: ALL,
                output_description: "all of it".into(),
                basket: None,
                custom_instructions: None,
                tags: None,
            }]),
            lock_time: None,
            version: None,
            labels: Some(vec!["underReceivedRule".into()]),
            options: None,
        };
        let made = match WalletStorageWriter::create_action(s, &auth, args).await {
            Ok(made) => made,
            Err(e) => {
                let e = e.to_string();
                if e.to_lowercase().contains("insufficient") {
                    return vec![];
                }
                return vec![format!("DOOR {e}")];
            }
        };
        let (_, spent) = self.truth();
        let coins = (made.inputs.iter()).map(|i| format!("{}.{}", i.source_txid, i.source_vout));
        coins
            .filter(|c| spent.contains(c))
            .map(|c| format!("PICKED {c}"))
            .collect()
    }
}
