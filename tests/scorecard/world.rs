//! A real `Wallet` and a real `Monitor` (its own defaults, its own `start()`)
//! over one SQLite file and the network of `net.rs`, a clock moved one
//! simulated second at a time, each second only once the store and every task
//! have come to rest, and the look each minute that says when the wallet tells
//! the truth again.
//!
//! Only `createAction`, `internalizeAction`, `listOutputs`, `listActions` and
//! `abortAction` are called, beside the monitor. A test payment ("probe") is
//! made on a copy of the store and of the network, and thrown away, so asking
//! does not change what is measured.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use bsv_rs::primitives::{hash160, PrivateKey, PublicKey};
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Beef, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{
    Counterparty, CreateActionArgs, CreateActionOptions, CreateActionOutput, InternalizeActionArgs,
    InternalizeOutput, KeyDeriverApi, ListActionsArgs, ListOutputsArgs, ProtoWallet, Protocol,
    SecurityLevel, WalletInterface, WalletPayment,
};
use bsv_rs::Txid;
use bsv_wallet_toolbox_rs::{Monitor, StorageSqlx, Wallet, WalletStorageWriter};

use crate::net::{move_clock, now, Net, NetRef, Post, Tx};

pub const APP: Option<&str> = Some("scorecard.local");
pub const MIN: i64 = 60;
pub const HOUR: i64 = 3600;
pub const DAY: i64 = 86_400;
pub const WEEK: i64 = 7 * DAY;
pub const MARKS: [(i64, &str); 5] = [
    (MIN, "1 min"),
    (10 * MIN, "10 min"),
    (HOUR, "1 hour"),
    (DAY, "1 day"),
    (WEEK, "1 week"),
];

/// How many simulated days a row runs: seven, or `SCORECARD_DAYS` for what a
/// payment costs over a longer time. The rows assert a week's answer.
pub fn days() -> i64 {
    std::env::var("SCORECARD_DAYS").map_or(7, |days| days.parse().expect("a number of days"))
}

pub type W = Wallet<StorageSqlx, NetRef>;

pub struct World {
    pub net: Arc<Net>,
    pub dir: tempfile::TempDir,
    pub root: PrivateKey,
    pub sender: PrivateKey,
    pub paid_to_us: BTreeSet<(String, u32)>,
    pub ours: BTreeSet<String>,
    pub seed: u64,
}

pub struct Host {
    pub wallet: W,
    pub storage: StorageSqlx,
    pub monitor: Monitor<StorageSqlx, NetRef>,
}

pub fn external() -> LockingScript {
    LockingScript::from_hex("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac").unwrap()
}

pub fn input(txid: &str, vout: u32) -> TransactionInput {
    let mut i = TransactionInput::new(Txid::from_hex(txid).unwrap(), vout);
    i.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    i
}

pub fn output(satoshis: u64, lock: LockingScript) -> TransactionOutput {
    TransactionOutput {
        satoshis: Some(satoshis),
        locking_script: lock,
        change: false,
    }
}

pub fn anyone() -> LockingScript {
    LockingScript::from_hex(&format!("14{}757551", "00".repeat(20))).unwrap()
}

pub async fn open_store(path: &Path, key: &str) -> StorageSqlx {
    let s = StorageSqlx::open(path.to_str().unwrap())
        .await
        .expect("open");
    s.migrate("scorecard", key).await.expect("migrate");
    s.make_available().await.expect("available");
    s
}

impl World {
    pub fn new(name: &str) -> World {
        let dir = tempfile::Builder::new().prefix(name).tempdir().unwrap();
        World {
            net: Net::new(),
            dir,
            root: PrivateKey::from_hex(&"11".repeat(32)).unwrap(),
            sender: PrivateKey::from_hex(&"22".repeat(32)).unwrap(),
            paid_to_us: BTreeSet::new(),
            ours: BTreeSet::new(),
            seed: 0,
        }
    }

    pub fn db(&self) -> PathBuf {
        self.dir.path().join("wallet.sqlite")
    }

    pub async fn open_at(&self, path: &Path, net: Arc<Net>) -> Host {
        let storage = open_store(path, &self.root.public_key().to_hex()).await;
        let services = NetRef(net.clone());
        storage.set_chain_tracker(net).await;
        let wallet = Wallet::new(Some(self.root.clone()), storage.clone(), services.clone())
            .await
            .expect("wallet");
        let monitor = Monitor::new(Arc::new(storage.clone()), Arc::new(services.clone()));
        Host {
            wallet,
            storage,
            monitor,
        }
    }

    /// The host as it starts: the wallet and its monitor.
    pub async fn open(&self) -> Host {
        let h = self.open_at(&self.db(), self.net.clone()).await;
        h.monitor.start().await.expect("monitor");
        h
    }

    pub fn derived(&self, suffix: &str) -> PublicKey {
        ProtoWallet::new(Some(self.root.clone()))
            .key_deriver()
            .derive_public_key(
                &Protocol::new(SecurityLevel::Counterparty, "3241645161d8"),
                &format!("c2NvcmU= {suffix}"),
                &Counterparty::Other(self.sender.public_key()),
                true,
            )
            .unwrap()
    }

    pub fn suffix(&mut self) -> String {
        self.seed += 1;
        // Base64 of a counter, as the remittance's grammar asks.
        let digits = format!("{:06}", self.seed);
        format!("{digits}==").replace("==", "AA")
    }

    /// A sender's transaction paying the wallet `coins`: its parent, itself,
    /// and the remittance of each output. Nothing is mined or posted here.
    pub fn payment(&mut self, coins: &[u64]) -> (Vec<u8>, Vec<u8>, Vec<InternalizeOutput>) {
        self.seed += 1;
        let total: u64 = coins.iter().sum::<u64>() + 500;
        let mut parent = Transaction::new();
        parent
            .inputs_mut()
            .push(input(&format!("{:064x}", self.seed + 7_000_000), 0));
        parent.outputs_mut().push(output(total, anyone()));
        let mut tx = Transaction::new();
        tx.inputs_mut().push(input(&parent.id(), 0));
        let mut outs = Vec::new();
        for (n, sats) in coins.iter().enumerate() {
            let suffix = self.suffix();
            let mut lock = vec![0x76, 0xa9, 0x14];
            lock.extend_from_slice(&hash160(&self.derived(&suffix).to_compressed()));
            lock.extend([0x88, 0xac]);
            tx.outputs_mut()
                .push(output(*sats, LockingScript::from_binary(&lock).unwrap()));
            outs.push(InternalizeOutput {
                output_index: n as u32,
                protocol: "wallet payment".into(),
                payment_remittance: Some(WalletPayment {
                    derivation_prefix: "c2NvcmU=".into(),
                    derivation_suffix: suffix,
                    sender_identity_key: self.sender.public_key().to_hex(),
                }),
                insertion_remittance: None,
            });
        }
        let id = tx.id();
        for n in 0..coins.len() {
            self.paid_to_us.insert((id.clone(), n as u32));
        }
        (parent.to_binary(), tx.to_binary(), outs)
    }

    /// The parent put on the network as a coinbase would be: no input checked.
    pub fn seed_parent(&self, raw: &[u8]) -> String {
        let (id, tx) = Tx::read(raw);
        self.net.with(|s| {
            s.txs.insert(id.clone(), tx);
            s.mempool.push(id.clone());
        });
        id
    }

    pub fn beef(&self, raws: &[&[u8]]) -> Vec<u8> {
        let mut beef = Beef::new();
        let mut last = String::new();
        for raw in raws {
            let (id, _) = Tx::read(raw);
            let bump = self
                .net
                .with(|s| s.path(&id))
                .map(|(p, _)| beef.merge_bump(p));
            beef.merge_raw_tx(raw.to_vec(), bump).unwrap();
            last = id;
        }
        beef.to_binary_atomic(Txid::from_hex(&last).unwrap())
            .unwrap()
    }

    /// `coins` received in one mined payment.
    pub async fn fund(&mut self, h: &Host, coins: &[u64]) -> String {
        let (parent, tx, outs) = self.payment(coins);
        self.seed_parent(&parent);
        let id = self.net.with(|s| {
            let id = s.admit(&tx).map_err(|e| format!("{e:?}")).unwrap();
            s.mine();
            id
        });
        receive(h, self.beef(&[&parent, &tx]), outs)
            .await
            .expect("funded");
        id
    }

    /// `sats` received in a payment not mined, its parent mined.
    pub async fn receive_unmined(
        &mut self,
        h: &Host,
        sats: u64,
    ) -> (String, String, Result<(), String>) {
        let (parent, tx, outs) = self.payment(&[sats]);
        let pid = self.seed_parent(&parent);
        self.net.with(|s| s.mine());
        let answer = receive(h, self.beef(&[&parent, &tx]), outs).await;
        (Tx::read(&tx).0, pid, answer)
    }

    /// What the network says is the wallet's: every output paid to it, or
    /// change of its own transactions, that a node holds and nothing spends.
    pub fn truth(&self) -> BTreeMap<String, u64> {
        let ext = external().to_binary();
        self.net.with(|s| {
            let mut out = BTreeMap::new();
            for (id, tx) in &s.txs {
                for (v, (sats, lock)) in tx.outs.iter().enumerate() {
                    let v = v as u32;
                    let mine = self.paid_to_us.contains(&(id.clone(), v))
                        || (self.ours.contains(id) && *lock != ext);
                    if mine && !s.spent.contains_key(&(id.clone(), v)) {
                        out.insert(format!("{}.{v}", &id[..8]), *sats);
                    }
                }
            }
            out
        })
    }

    pub async fn pay(&mut self, h: &Host, sats: u64, how: How) -> Sent {
        let sent = pay(&h.wallet, sats, how).await;
        if let Ok((txid, _)) = &sent {
            self.ours.insert(txid.clone());
        }
        // A payment refused to the caller may still stand on the network.
        self.learn(h).await;
        sent
    }

    /// Every transaction the wallet itself says it made.
    pub async fn learn(&mut self, h: &Host) {
        for (txid, _, _) in actions(h).await {
            self.ours.insert(txid);
        }
    }

    /// A payment of `sats` on a copy of the store and the network.
    pub async fn probe(&self, h: &Host, sats: u64, n: usize) -> String {
        settle(h).await;
        let copy = self.dir.path().join(format!("probe-{}-{n}.sqlite", now()));
        for ext in ["", "-wal"] {
            let from = format!("{}{ext}", self.db().display());
            if Path::new(&from).exists() {
                std::fs::copy(&from, format!("{}{ext}", copy.display())).unwrap();
            }
        }
        let net = self.net.fork();
        let p = self.open_at(&copy, net.clone()).await;
        let up = net.with(|s| s.post == Post::Up);
        match pay(&p.wallet, sats, How::Now).await {
            Ok((txid, word)) => {
                if net.with(|s| s.holds(&txid)) {
                    "yes".into()
                } else if up {
                    format!("NO: the wallet says {word}, the network refuses it")
                } else {
                    format!("queued ({word})")
                }
            }
            Err(e) => format!("NO: {}", e.chars().take(90).collect::<String>()),
        }
    }
}

pub async fn receive(h: &Host, tx: Vec<u8>, outputs: Vec<InternalizeOutput>) -> Result<(), String> {
    h.wallet
        .internalize_action(
            InternalizeActionArgs {
                tx,
                outputs,
                description: "a payment received".into(),
                labels: Some(vec!["received".into()]),
                seek_permission: None,
            },
            APP,
        )
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

#[derive(Clone, Copy, PartialEq)]
pub enum How {
    /// `acceptDelayedBroadcast: false`: posted within the call.
    Now,
    /// The interface's default: the monitor posts it.
    Delayed,
    NoSend,
}

pub type Sent = Result<(String, String), String>;

pub async fn pay(w: &W, sats: u64, how: How) -> Sent {
    let made = w
        .create_action(
            CreateActionArgs {
                description: "a payment".into(),
                input_beef: None,
                inputs: None,
                outputs: Some(vec![CreateActionOutput {
                    locking_script: external().to_binary(),
                    satoshis: sats,
                    output_description: "a payment".into(),
                    basket: None,
                    custom_instructions: None,
                    tags: None,
                }]),
                lock_time: None,
                version: None,
                labels: Some(vec!["pay".into()]),
                options: Some(CreateActionOptions {
                    accept_delayed_broadcast: Some(how == How::Delayed),
                    no_send: Some(how == How::NoSend),
                    ..Default::default()
                }),
            },
            APP,
        )
        .await
        .map_err(|e| e.to_string())?;
    let word = made
        .send_with_results
        .iter()
        .flatten()
        .map(|r| format!("{:?}", r.status).to_lowercase())
        .collect::<Vec<_>>()
        .join(",");
    Ok((
        made.txid.expect("txid").to_string(),
        if word.is_empty() { "made".into() } else { word },
    ))
}

/// Default basket: outpoint and value of every output listed.
pub async fn listed(h: &Host) -> BTreeMap<String, u64> {
    let mut out = BTreeMap::new();
    loop {
        let r = h
            .wallet
            .list_outputs(
                ListOutputsArgs {
                    basket: "default".into(),
                    tags: None,
                    tag_query_mode: None,
                    include: None,
                    include_custom_instructions: None,
                    include_tags: None,
                    include_labels: None,
                    limit: Some(10_000),
                    offset: Some(out.len() as i32),
                    seek_permission: None,
                },
                APP,
            )
            .await
            .expect("listOutputs");
        let n = r.outputs.len();
        for o in r.outputs {
            let id = o.outpoint.txid.to_string();
            out.insert(format!("{}.{}", &id[..8], o.outpoint.vout), o.satoshis);
        }
        if n < 10_000 {
            return out;
        }
    }
}

/// Txid, status, outgoing, of every payment made or received.
pub async fn actions(h: &Host) -> Vec<(String, String, bool)> {
    let r = h
        .wallet
        .list_actions(
            ListActionsArgs {
                labels: vec!["pay".into(), "received".into()],
                label_query_mode: None,
                include_labels: None,
                include_inputs: None,
                include_input_source_locking_scripts: None,
                include_input_unlocking_scripts: None,
                include_outputs: None,
                include_output_locking_scripts: None,
                limit: Some(10_000),
                offset: None,
                seek_permission: None,
            },
            APP,
        )
        .await
        .expect("listActions");
    r.actions
        .iter()
        .map(|a| {
            (
                a.txid.to_string(),
                format!("{:?}", a.status).to_lowercase(),
                a.is_outgoing,
            )
        })
        .collect()
}

pub fn idle(h: &Host) -> bool {
    [h.storage.pool(), h.storage.writer()]
        .iter()
        .all(|p| p.num_idle() == p.size() as usize)
}

/// Until nothing runs: every connection back in its pool over many turns of
/// the runtime, so whatever is left waits on the clock.
/// Answers whether the store was at work at all.
pub async fn settle(h: &Host) -> bool {
    let mut still = 0;
    let mut worked = false;
    while still < 3 {
        for _ in 0..6 {
            tokio::task::yield_now().await;
        }
        still = if idle(h) { still + 1 } else { 0 };
        worked |= still == 0;
    }
    worked
}

/// The row's simulated start, for the length of a step.
static BEGAN: AtomicI64 = AtomicI64::new(0);

/// `secs` simulated seconds. A step is one second for the first two hours and
/// while the store works; at rest it is 5 s in the first day and 10 s after,
/// so a task due in a step runs at most that much late, and none is skipped.
pub async fn wait(net: &Net, h: &Host, secs: i64) {
    let end = now() + secs;
    let mut quiet = 0;
    while now() < end {
        let age = now() - BEGAN.load(Ordering::Relaxed);
        let calm = match age {
            a if a < 2 * HOUR => 1,
            a if a < DAY + 2 * HOUR => 5,
            _ => 10,
        };
        let step = if quiet >= 3 { calm.min(end - now()) } else { 1 };
        move_clock(step * 1000);
        net.tick();
        quiet = if settle(h).await { 0 } else { quiet + 1 };
    }
}

/// Settled: a payment the chain holds reads `completed`, one no node holds
/// reads `failed`, one in the mempool reads anything but `failed`.
pub fn told_true(net: &Net, txid: &str, word: &str) -> bool {
    net.with(|s| {
        if s.mined.contains_key(txid) {
            word == "completed"
        } else if s.holds(txid) {
            word != "failed" && word != "completed"
        } else {
            word == "failed"
        }
    })
}

pub struct Watch<'a> {
    pub name: &'a str,
    /// What a person asks about, by txid.
    pub stuck: Vec<String>,
    pub t0: i64,
    pub until: i64,
    pub last_bad: Option<i64>,
    pub last_bad_balance: Option<i64>,
    pub last_bad_why: String,
}

impl<'a> Watch<'a> {
    pub fn new(name: &'a str, stuck: Vec<String>) -> Self {
        Watch {
            name,
            stuck,
            t0: now(),
            until: days() * DAY,
            last_bad: None,
            last_bad_balance: None,
            last_bad_why: String::new(),
        }
    }

    pub async fn look(&mut self, w: &mut World, h: &Host) {
        w.learn(h).await;
        let t = now() - self.t0;
        let (have, real) = (listed(h).await, w.truth());
        if have != real {
            self.last_bad_balance = Some(t);
        }
        let lies: Vec<String> = actions(h)
            .await
            .into_iter()
            .filter(|(id, word, _)| !told_true(&w.net, id, word))
            .map(|(id, word, _)| format!("{} reads {word}", &id[..8]))
            .collect();
        if have != real || !lies.is_empty() {
            self.last_bad = Some(t);
            self.last_bad_why = format!(
                "balance {} against {}; {} payments misread{}",
                have.values().sum::<u64>(),
                real.values().sum::<u64>(),
                lies.len(),
                lies.first().map(|l| format!(" ({l})")).unwrap_or_default()
            );
        }
    }

    pub async fn mark(&mut self, w: &mut World, h: &Host, label: &str) {
        self.look(w, h).await;
        let (have, real) = (listed(h).await, w.truth());
        let sum = |m: &BTreeMap<String, u64>| m.values().sum::<u64>();
        let small = w.probe(h, 1000, 0).await;
        let most = w.probe(h, sum(&have) * 9 / 10, 1).await;
        let diff = |a: &BTreeMap<String, u64>, b: &BTreeMap<String, u64>| {
            let d: Vec<_> = a.iter().filter(|(k, _)| !b.contains_key(*k)).collect();
            let shown: Vec<_> = d.iter().take(3).map(|(k, v)| format!("{k}={v}")).collect();
            format!(
                "{} worth {}{}{}",
                d.len(),
                d.iter().map(|(_, v)| **v).sum::<u64>(),
                if shown.is_empty() { "" } else { ": " },
                shown.join(" ")
            )
        };
        let all = actions(h).await;
        let mut words: BTreeMap<&str, usize> = BTreeMap::new();
        for (_, word, _) in &all {
            *words.entry(word).or_default() += 1;
        }
        let stuck: Vec<_> = self
            .stuck
            .iter()
            .map(|t| {
                all.iter()
                    .find(|(id, ..)| id == t)
                    .map(|(_, word, _)| word.clone())
                    .unwrap_or("not listed".into())
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        println!(
            "MARK {} | {label} | listed {} | truth {} | small pay: {small} | pay 90% of listed: {most} | watched: {} | all: {words:?} | HELD (real, not listed) {} | PHANTOM (listed, not real) {}",
            self.name,
            sum(&have),
            sum(&real),
            stuck.join("/"),
            diff(&real, &have),
            diff(&have, &real),
        );
    }

    /// From `t0` to a week, a look each minute, a mark at each named time.
    pub async fn run(&mut self, w: &mut World, h: &Host) -> Row {
        loop {
            let t = now() - self.t0;
            if t >= self.until {
                break;
            }
            let next = (t / MIN + 1) * MIN;
            let net = w.net.clone();
            wait(&net, h, next - t).await;
            match MARKS.iter().find(|(at, _)| *at == next) {
                Some((_, label)) => self.mark(w, h, label).await,
                None => self.look(w, h).await,
            }
        }
        self.verdict(w)
    }

    pub fn verdict(&self, w: &World) -> Row {
        let heal = |t: Option<i64>| match t {
            None => Heal::NeverWrong,
            Some(t) if t >= self.until - 10 * MIN => Heal::StillWrong,
            Some(t) => Heal::RightFromMinute(t / MIN + 1),
        };
        let row = Row {
            balance: heal(self.last_bad_balance),
            all: heal(self.last_bad),
            posts: w.net.with(|s| {
                let posts = self
                    .stuck
                    .iter()
                    .map(|t| s.posted.get(t).map_or(0, |at| at.len() as u64));
                posts.collect()
            }),
        };
        // What the first watched payment costs each broadcaster.
        if let Some(at) = self
            .stuck
            .first()
            .and_then(|t| w.net.with(|s| s.posted.get(t).cloned()))
        {
            let within = |days| at.iter().filter(|a| **a - self.t0 < days * DAY).count();
            println!(
                "POSTS {} | in a day {} | in a week {} | in all {} days {}",
                self.name,
                within(1),
                within(7),
                days(),
                at.len()
            );
        }
        println!(
            "VERDICT {} | {row:?} | last wrong: {}",
            self.name, self.last_bad_why
        );
        row
    }
}

/// When what the wallet says became the truth and stayed it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Heal {
    NeverWrong,
    RightFromMinute(i64),
    /// Wrong at the end of the week too: it needs a person.
    StillWrong,
}

/// A row's answer, for its test to assert.
#[derive(Debug)]
pub struct Row {
    /// The default basket's outputs against what the network holds.
    pub balance: Heal,
    /// The balance and every payment's status.
    pub all: Heal,
    /// How often each broadcaster was handed each watched payment.
    pub posts: Vec<u64>,
}

pub fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// A wallet of `coins`, its monitor past its first header.
pub async fn ready(name: &str, coins: &[u64]) -> (World, Host) {
    BEGAN.store(now(), Ordering::Relaxed);
    let mut w = World::new(name);
    let h = w.open().await;
    for c in coins {
        w.fund(&h, &[*c]).await;
    }
    let net = w.net.clone();
    wait(&net, &h, 12 * MIN).await;
    // The pass that proves the coins may be seconds from its end: a received
    // coin is spent only once it is proven.
    for _ in 0..MIN {
        if actions(&h)
            .await
            .iter()
            .all(|(_, word, _)| word == "completed")
        {
            break;
        }
        wait(&net, &h, 1).await;
    }
    assert_eq!(listed(&h).await, w.truth(), "the start is true");
    println!(
        "START {name} | listed {}",
        listed(&h).await.values().sum::<u64>()
    );
    (w, h)
}
