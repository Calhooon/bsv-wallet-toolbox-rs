//! The simulated world of the scorecard: a clock the process reads through
//! `clock_gettime` / `gettimeofday` (so chrono, tokio's timers, sqlx and
//! SQLite's own `now` all move together), a chain that mines a block every ten
//! simulated minutes with real merkle roots, a mempool, and the
//! `WalletServices` a wallet asks: two broadcasters, status, proof, unspent
//! and header sources, each of which can be taken down.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::{c_int, c_void};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bsv_rs::primitives::{sha256, sha256d};
use bsv_rs::transaction::beef_stream::ChainTip;
use bsv_rs::transaction::{
    Beef, ChainTracker, ChainTrackerError, MerkleHash, MerklePath, MerklePathLeaf, Transaction,
};
use bsv_rs::Txid;
use bsv_wallet_toolbox_rs::services::{
    BlockHeader, BoundSpender, BroadcastMemory, BroadcastStatus, FiatCurrency, GetBeefResult,
    GetMerklePathResult, GetRawTxResult, GetStatusForTxidsResult, GetUtxoStatusOutputFormat,
    GetUtxoStatusResult, NLockTimeInput, PostBeefResult, PostTxResultForTxid, TxStatusDetail,
    UtxoVerdict, WalletServices,
};
use bsv_wallet_toolbox_rs::{Error, Result};

// ---------------------------------------------------------------- the clock

static OFFSET_NS: AtomicI64 = AtomicI64::new(0);

extern "C" {
    fn clock_gettime_nsec_np(clock: c_int) -> u64;
}

/// macOS's clock ids, from its `<time.h>`: the only three named here.
const CLOCK_REALTIME: c_int = 0;
const CLOCK_PROCESS_CPUTIME_ID: c_int = 12;
const CLOCK_THREAD_CPUTIME_ID: c_int = 16;

/// C's `struct timespec` on a 64-bit Mac.
#[repr(C)]
pub struct Timespec {
    tv_sec: i64,
    tv_nsec: i64,
}

/// C's `struct timeval` on a Mac.
#[repr(C)]
pub struct Timeval {
    tv_sec: i64,
    tv_usec: i32,
}

/// Every clock read of the process: the real clock plus the offset.
///
/// # Safety
/// `ts` is a valid pointer, as the C function requires.
#[no_mangle]
pub unsafe extern "C" fn clock_gettime(clock: c_int, ts: *mut Timespec) -> i32 {
    let mut ns = clock_gettime_nsec_np(clock) as i64;
    if clock != CLOCK_PROCESS_CPUTIME_ID && clock != CLOCK_THREAD_CPUTIME_ID {
        ns += OFFSET_NS.load(Ordering::SeqCst);
    }
    (*ts).tv_sec = ns / 1_000_000_000;
    (*ts).tv_nsec = ns % 1_000_000_000;
    0
}

/// # Safety
/// `tv` is a valid pointer, as the C function requires.
#[no_mangle]
pub unsafe extern "C" fn gettimeofday(tv: *mut Timeval, _tz: *mut c_void) -> i32 {
    let ns = clock_gettime_nsec_np(CLOCK_REALTIME) as i64 + OFFSET_NS.load(Ordering::SeqCst);
    (*tv).tv_sec = ns / 1_000_000_000;
    (*tv).tv_usec = ((ns % 1_000_000_000) / 1000) as _;
    0
}

pub fn move_clock(ms: i64) {
    OFFSET_NS.fetch_add(ms * 1_000_000, Ordering::SeqCst);
}

pub fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

// ---------------------------------------------------------------- the chain

#[derive(Clone)]
pub struct Tx {
    pub raw: Vec<u8>,
    pub inputs: Vec<(String, u32)>,
    pub outs: Vec<(u64, Vec<u8>)>,
}

impl Tx {
    pub fn read(raw: &[u8]) -> (String, Tx) {
        let tx = Transaction::from_binary(raw).expect("a transaction");
        let inputs = tx
            .inputs()
            .iter()
            .map(|i| {
                (
                    i.get_source_txid().unwrap().to_string(),
                    i.source_output_index,
                )
            })
            .collect();
        let outs = tx
            .outputs()
            .iter()
            .map(|o| (o.satoshis.unwrap_or(0), o.locking_script.to_binary()))
            .collect();
        (
            tx.id(),
            Tx {
                raw: raw.to_vec(),
                inputs,
                outs,
            },
        )
    }
}

#[derive(Clone)]
pub struct Block {
    pub txids: Vec<String>,
    pub header: BlockHeader,
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Post {
    Up,
    /// Connection refused at every broadcaster.
    Down,
    /// Every broadcaster refuses with a definitive code (465, fee too low).
    Refuse,
    /// The network takes the bytes and the answer is lost (a timeout).
    AnswerLost,
    /// The post never reaches the network and never returns.
    HangBefore,
    /// The network takes the bytes and the post never returns.
    HangAfter,
}

#[derive(Clone)]
pub struct State {
    pub txs: HashMap<String, Tx>,
    pub mempool: Vec<String>,
    pub mined: HashMap<String, u32>,
    pub blocks: BTreeMap<u32, Block>,
    pub spent: HashMap<(String, u32), String>,
    /// Never taken again by any node.
    pub banned: HashSet<String>,
    /// In the mempool, never put in a block while here.
    pub unmineable: HashSet<String>,
    /// What Arcade says `REJECTED` of when asked.
    pub rejected: HashSet<String>,
    pub post: Post,
    pub status_down: bool,
    pub headers_down: bool,
    /// One broadcaster and one proof source answer 429 two times in three.
    pub rate_limited: bool,
    /// Answers refused under `status_down`, `headers_down` and
    /// `rate_limited`: that an outage was one is asserted by it.
    pub refused: BTreeMap<&'static str, u64>,
    /// Proof sources hold no path although the status says mined.
    pub proofless: bool,
    pub mining: bool,
    pub next_block_at: i64,
    pub salt: u64,
    pub calls: BTreeMap<&'static str, u64>,
    /// How often each broadcaster was handed the transaction as the one to send.
    pub posted: BTreeMap<String, Vec<i64>>,
}

pub struct Net {
    pub s: Mutex<State>,
    memory: Mutex<Option<Arc<dyn BroadcastMemory>>>,
    /// Raised once the post of the watched call has reached its point.
    pub at_post: AtomicBool,
    pub answered: AtomicBool,
}

pub const BASE: u32 = 900_000;

fn wire(txid: &str) -> [u8; 32] {
    let mut b: Vec<u8> = hex::decode(txid).unwrap();
    b.reverse();
    b.try_into().unwrap()
}

fn levels(txids: &[String]) -> Vec<Vec<[u8; 32]>> {
    let mut out = vec![txids.iter().map(|t| wire(t)).collect::<Vec<_>>()];
    while out.last().unwrap().len() > 1 {
        let last = out.last().unwrap();
        let next = last
            .chunks(2)
            .map(|p| {
                let mut j = p[0].to_vec();
                j.extend_from_slice(p.get(1).unwrap_or(&p[0]));
                sha256d(&j)
            })
            .collect();
        out.push(next);
    }
    out
}

fn path_in(txids: &[String], txid: &str, height: u32) -> MerklePath {
    let lv = levels(txids);
    let mut at = txids.iter().position(|t| t == txid).unwrap();
    let mut path = Vec::new();
    for (n, level) in lv.iter().enumerate().take(lv.len().max(2) - 1) {
        let sib = at ^ 1;
        let mut leaves = Vec::new();
        if n == 0 {
            leaves.push(MerklePathLeaf::new_txid(
                at as u64,
                Txid::from_hex(txid).unwrap(),
            ));
        }
        leaves.push(match level.get(sib) {
            Some(h) => MerklePathLeaf::new(sib as u64, MerkleHash::from_wire_bytes(*h)),
            None => MerklePathLeaf::new_duplicate(sib as u64),
        });
        leaves.sort_by_key(|l| l.offset);
        path.push(leaves);
        at /= 2;
    }
    MerklePath::new(height, path).expect("a path")
}

fn header(height: u32, prev: &str, txids: &[String], time: u32, nonce: u32) -> BlockHeader {
    let mut root = levels(txids).last().unwrap()[0].to_vec();
    root.reverse();
    let mut h = BlockHeader {
        version: 1,
        previous_hash: prev.to_string(),
        merkle_root: hex::encode(root),
        time,
        bits: 486_604_799,
        nonce,
        hash: String::new(),
        height,
    };
    let mut id = sha256d(&h.to_binary()).to_vec();
    id.reverse();
    h.hash = hex::encode(id);
    h
}

impl State {
    pub fn tip(&self) -> u32 {
        *self.blocks.keys().last().unwrap()
    }

    pub fn holds(&self, txid: &str) -> bool {
        self.txs.contains_key(txid)
    }

    /// A node's word on `raw`: taken, or why not.
    pub fn admit(&mut self, raw: &[u8]) -> std::result::Result<String, Box<PostTxResultForTxid>> {
        let (txid, tx) = Tx::read(raw);
        if self.txs.contains_key(&txid) {
            return Ok(txid);
        }
        let mut no = PostTxResultForTxid {
            txid: txid.clone(),
            status: "error".into(),
            double_spend: false,
            competing_txs: None,
            data: None,
            orphan_mempool: false,
            service_error: false,
            // It keeps both spends, and an orphan until its parent comes.
            taken_by: bsv_wallet_toolbox_rs::services::TakenBy::Broadcaster,
            holding: bsv_wallet_toolbox_rs::Holding::Holds,
            block_hash: None,
            block_height: None,
            notes: vec![],
        };
        let rivals: Vec<String> = tx
            .inputs
            .iter()
            .filter_map(|i| self.spent.get(i).cloned())
            .collect();
        if !rivals.is_empty() {
            no.status = "rejected".into();
            no.double_spend = true;
            no.data = Some("DOUBLE_SPEND_ATTEMPTED".into());
            no.competing_txs = Some(rivals);
            return Err(Box::new(no));
        }
        if self.banned.contains(&txid) || tx.inputs.iter().any(|(t, _)| !self.txs.contains_key(t)) {
            no.orphan_mempool = true;
            no.data = Some("SEEN_IN_ORPHAN_MEMPOOL".into());
            return Err(Box::new(no));
        }
        for i in &tx.inputs {
            self.spent.insert(i.clone(), txid.clone());
        }
        self.txs.insert(txid.clone(), tx);
        self.mempool.push(txid.clone());
        Ok(txid)
    }

    /// Every node drops `txid` and what was built on it.
    pub fn forget(&mut self, txid: &str) {
        let Some(tx) = self.txs.remove(txid) else {
            return;
        };
        self.mempool.retain(|t| t != txid);
        for i in &tx.inputs {
            self.spent.remove(i);
        }
        let kids: Vec<String> = self
            .spent
            .iter()
            .filter(|((t, _), _)| t == txid)
            .map(|(_, by)| by.clone())
            .collect();
        for k in kids {
            self.forget(&k);
        }
    }

    pub fn mine(&mut self) {
        let height = self.tip() + 1;
        let mut out: HashSet<String> = self.unmineable.clone();
        let mut txids = vec![self.filler()];
        for t in self.mempool.clone() {
            let tx = &self.txs[&t];
            if out.contains(&t) || tx.inputs.iter().any(|(p, _)| out.contains(p)) {
                out.insert(t);
            } else {
                txids.push(t);
            }
        }
        self.put_block(height, txids);
    }

    fn filler(&mut self) -> String {
        self.salt += 1;
        hex::encode(sha256(format!("filler {}", self.salt).as_bytes()))
    }

    fn put_block(&mut self, height: u32, txids: Vec<String>) {
        let prev = self
            .blocks
            .get(&(height - 1))
            .map(|b| b.header.hash.clone())
            .unwrap_or_else(|| "00".repeat(32));
        let h = header(height, &prev, &txids, now() as u32, self.salt as u32);
        for t in txids.iter().skip(1) {
            self.mined.insert(t.clone(), height);
        }
        self.mempool.retain(|t| !txids.contains(t));
        self.blocks.insert(height, Block { txids, header: h });
    }

    /// The blocks from `from` leave the chain for two without `held`; what
    /// they carried goes back to the mempool.
    pub fn reorg(&mut self, from: u32, held: &[String]) {
        let gone: Vec<u32> = self.blocks.range(from..).map(|(h, _)| *h).collect();
        for h in &gone {
            for t in self.blocks.remove(h).unwrap().txids.into_iter().skip(1) {
                self.mined.remove(&t);
                self.mempool.push(t);
            }
        }
        self.unmineable.extend(held.iter().cloned());
        for _ in 0..=gone.len() {
            self.mine();
        }
    }

    pub fn path(&self, txid: &str) -> Option<(MerklePath, BlockHeader)> {
        let h = *self.mined.get(txid)?;
        let b = &self.blocks[&h];
        Some((path_in(&b.txids, txid, h), b.header.clone()))
    }
}

impl Net {
    pub fn new() -> Arc<Net> {
        let mut s = State {
            txs: HashMap::new(),
            mempool: vec![],
            mined: HashMap::new(),
            blocks: BTreeMap::new(),
            spent: HashMap::new(),
            banned: HashSet::new(),
            unmineable: HashSet::new(),
            rejected: HashSet::new(),
            post: Post::Up,
            status_down: false,
            headers_down: false,
            rate_limited: false,
            refused: BTreeMap::new(),
            proofless: false,
            mining: true,
            next_block_at: now() + 600,
            salt: 0,
            calls: BTreeMap::new(),
            posted: BTreeMap::new(),
        };
        let f = s.filler();
        s.put_block(BASE, vec![f]);
        Self::of(s)
    }

    pub fn of(s: State) -> Arc<Net> {
        Arc::new(Net {
            s: Mutex::new(s),
            memory: Mutex::new(None),
            at_post: AtomicBool::new(false),
            answered: AtomicBool::new(false),
        })
    }

    /// A second network in the same state, for a payment nobody keeps.
    pub fn fork(&self) -> Arc<Net> {
        Self::of(self.s.lock().unwrap().clone())
    }

    pub fn with<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        f(&mut self.s.lock().unwrap())
    }

    /// Blocks due by the clock.
    pub fn tick(&self) {
        let mut s = self.s.lock().unwrap();
        while s.mining && now() >= s.next_block_at {
            s.next_block_at += 600;
            s.mine();
        }
    }

    fn count(&self, what: &'static str) -> u64 {
        let mut s = self.s.lock().unwrap();
        let n = s.calls.entry(what).or_default();
        *n += 1;
        *n
    }
}

fn down<T>() -> Result<T> {
    Err(Error::NetworkError("connection refused".into()))
}

fn fault(name: &str, why: &str) -> PostBeefResult {
    PostBeefResult {
        answers: Default::default(),
        name: name.into(),
        status: "error".into(),
        txid_results: vec![],
        error: Some(why.into()),
        notes: vec![],
    }
}

#[async_trait]
impl ChainTracker for Net {
    async fn is_valid_root_for_height(
        &self,
        root: &str,
        height: u32,
    ) -> std::result::Result<bool, ChainTrackerError> {
        let mut s = self.s.lock().unwrap();
        if s.headers_down {
            *s.refused.entry("headers").or_default() += 1;
            return Err(ChainTrackerError::NetworkError("connection refused".into()));
        }
        Ok(s.blocks
            .get(&height)
            .is_some_and(|b| b.header.merkle_root == root))
    }
    async fn current_height(&self) -> std::result::Result<u32, ChainTrackerError> {
        let mut s = self.s.lock().unwrap();
        if s.headers_down {
            *s.refused.entry("headers").or_default() += 1;
            return Err(ChainTrackerError::NetworkError("connection refused".into()));
        }
        Ok(s.tip())
    }
    async fn mining_tip(&self) -> std::result::Result<Option<ChainTip>, ChainTrackerError> {
        Ok(Some(ChainTip::new(
            self.current_height().await?,
            now() as u32 - 3600,
        )))
    }
}

/// The two broadcasters, asked in parallel as `Services` asks them by default.
pub const ARCADE: &str = "ArcadeV2";
pub const TAAL: &str = "TaalArcBeef";

#[async_trait]
impl WalletServices for Net {
    async fn get_chain_tracker(&self) -> Result<&dyn ChainTracker> {
        Ok(self)
    }
    async fn get_height(&self) -> Result<u32> {
        let mut s = self.s.lock().unwrap();
        if s.headers_down {
            *s.refused.entry("headers").or_default() += 1;
            return down();
        }
        Ok(s.tip())
    }
    async fn get_header_for_height(&self, height: u32) -> Result<Vec<u8>> {
        let mut s = self.s.lock().unwrap();
        if s.headers_down {
            *s.refused.entry("headers").or_default() += 1;
            return down();
        }
        s.blocks
            .get(&height)
            .map(|b| b.header.to_binary())
            .ok_or_else(|| Error::ServiceError(format!("no header at {height}")))
    }
    async fn get_chain_tip_header(&self) -> Result<BlockHeader> {
        let mut s = self.s.lock().unwrap();
        if s.headers_down {
            *s.refused.entry("headers").or_default() += 1;
            return down();
        }
        Ok(s.blocks[&s.tip()].header.clone())
    }
    async fn hash_to_header(&self, hash: &str) -> Result<BlockHeader> {
        let mut s = self.s.lock().unwrap();
        if s.headers_down {
            *s.refused.entry("headers").or_default() += 1;
            return down();
        }
        s.blocks
            .values()
            .find(|b| b.header.hash == hash)
            .map(|b| b.header.clone())
            .ok_or_else(|| Error::ServiceError("no such header".into()))
    }
    async fn get_raw_tx(&self, txid: &str, _next: bool) -> Result<GetRawTxResult> {
        self.count("rawtx");
        let s = self.s.lock().unwrap();
        let raw_tx = s
            .txs
            .get(txid)
            .filter(|_| !s.status_down)
            .map(|t| t.raw.clone());
        Ok(GetRawTxResult {
            name: "WhatsOnChain".into(),
            txid: txid.into(),
            could_not_look: s.status_down,
            error: None,
            raw_tx,
        })
    }
    async fn get_merkle_path(&self, txid: &str, _next: bool) -> Result<GetMerklePathResult> {
        let n = self.count("proof");
        let mut s = self.s.lock().unwrap();
        if s.status_down || (s.rate_limited && !n.is_multiple_of(3)) {
            *s.refused.entry("status").or_default() += 1;
            return Err(Error::ServiceError(
                "429 or no answer from any proof source".into(),
            ));
        }
        let found = s.path(txid).filter(|_| !s.proofless);
        Ok(GetMerklePathResult {
            name: Some("WhatsOnChain".into()),
            merkle_path: found.as_ref().map(|(p, _)| p.to_hex().unwrap()),
            header: found.map(|(_, h)| h),
            error: None,
            notes: vec![],
        })
    }
    fn set_broadcast_memory(&self, memory: Arc<dyn BroadcastMemory>) {
        *self.memory.lock().unwrap() = Some(memory);
    }
    fn broadcast_memory(&self) -> Option<Arc<dyn BroadcastMemory>> {
        self.memory.lock().unwrap().clone()
    }
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        let n = self.count("post");
        let mode = {
            let mut s = self.s.lock().unwrap();
            for t in txids {
                s.posted.entry(t.clone()).or_default().push(now());
            }
            s.post
        };
        if mode == Post::Down {
            return Ok(vec![
                fault(ARCADE, "connection refused"),
                fault(TAAL, "connection refused"),
            ]);
        }
        if mode == Post::HangBefore {
            self.at_post.store(true, Ordering::SeqCst);
            std::future::pending::<()>().await;
        }
        let beef = Beef::from_binary(beef).map_err(|e| Error::ServiceError(e.to_string()))?;
        let mut results = Vec::new();
        let mut handed = Vec::new();
        if mode == Post::Refuse {
            for t in txids {
                results.push(PostTxResultForTxid {
                    txid: t.clone(),
                    status: "465".into(),
                    double_spend: false,
                    competing_txs: None,
                    data: Some("Fee too low".into()),
                    orphan_mempool: false,
                    service_error: false,
                    taken_by: bsv_wallet_toolbox_rs::services::TakenBy::Broadcaster,
                    holding: bsv_wallet_toolbox_rs::Holding::DoesNotHold,
                    block_hash: None,
                    block_height: None,
                    notes: vec![],
                });
            }
        } else {
            let mut s = self.s.lock().unwrap();
            // The package, parents first, as many passes as it takes.
            let mut word = HashMap::new();
            for _ in 0..beef.txs().len().max(1) {
                let mut moved = false;
                for t in beef.txs() {
                    let id = t.txid().to_string();
                    if s.txs.contains_key(&id) {
                        continue;
                    }
                    let Some(raw) = t.raw_tx_or_compute() else {
                        continue;
                    };
                    match s.admit(&raw) {
                        Ok(_) => moved = true,
                        Err(no) => {
                            word.insert(id, *no);
                        }
                    }
                }
                if !moved {
                    break;
                }
            }
            for t in beef.txs() {
                let id = t.txid().to_string();
                if !t.has_proof() && !txids.contains(&id) && s.holds(&id) {
                    handed.push(id);
                }
            }
            for t in txids {
                results.push(if s.holds(t) {
                    PostTxResultForTxid {
                        txid: t.clone(),
                        status: "success".into(),
                        double_spend: false,
                        competing_txs: None,
                        data: Some("SEEN_ON_NETWORK".into()),
                        orphan_mempool: false,
                        service_error: false,
                        taken_by: bsv_wallet_toolbox_rs::services::TakenBy::Node,
                        holding: bsv_wallet_toolbox_rs::Holding::Holds,
                        block_hash: None,
                        block_height: None,
                        notes: vec![],
                    }
                } else {
                    word.remove(t).unwrap()
                });
            }
        }
        if mode == Post::HangAfter {
            self.at_post.store(true, Ordering::SeqCst);
            std::future::pending::<()>().await;
        }
        if mode == Post::AnswerLost {
            return Ok(vec![fault(ARCADE, "timed out"), fault(TAAL, "timed out")]);
        }
        let ok = results.iter().any(|r| r.is_success());
        let limited = self.s.lock().unwrap().rate_limited && !n.is_multiple_of(3);
        let mut words = Vec::new();
        for name in [ARCADE, TAAL] {
            if name == TAAL && limited {
                *self.s.lock().unwrap().refused.entry("posts").or_default() += 1;
                words.push(fault(name, "429 Too Many Requests"));
                continue;
            }
            // What `Services` remembers of a delivery a provider took.
            let memory = self.memory.lock().unwrap().clone();
            if let (true, Some(m)) = (ok, memory) {
                let took: Vec<String> = results
                    .iter()
                    .filter(|r| r.is_success())
                    .map(|r| r.txid.clone())
                    .collect();
                m.record_broadcast_seen_many(name, "accepted", &took)
                    .await
                    .ok();
                if !handed.is_empty() {
                    m.record_broadcast_seen_many(name, "handed", &handed)
                        .await
                        .ok();
                }
            }
            words.push(PostBeefResult {
                answers: Default::default(),
                name: name.into(),
                status: if ok { "success" } else { "error" }.into(),
                txid_results: results.clone(),
                error: None,
                notes: vec![],
            });
        }
        self.at_post.store(true, Ordering::SeqCst);
        self.answered.store(true, Ordering::SeqCst);
        Ok(words)
    }
    async fn get_utxo_status(
        &self,
        _output: &str,
        _format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
        _next: bool,
    ) -> Result<GetUtxoStatusResult> {
        let mut s = self.s.lock().unwrap();
        if s.status_down {
            *s.refused.entry("status").or_default() += 1;
            return down();
        }
        let is_utxo = outpoint.and_then(|o| o.split_once('.')).map(|(t, v)| {
            s.holds(t) && !s.spent.contains_key(&(t.to_string(), v.parse().unwrap()))
        });
        Ok(GetUtxoStatusResult {
            name: "WhatsOnChain".into(),
            status: "success".into(),
            is_utxo,
            details: vec![],
            error: None,
        })
    }
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        _next: bool,
    ) -> Result<GetStatusForTxidsResult> {
        self.count("status");
        let mut s = self.s.lock().unwrap();
        if s.status_down {
            *s.refused.entry("status").or_default() += 1;
            return down();
        }
        let results = txids
            .iter()
            .map(|t| {
                let (word, depth) = match s.mined.get(t) {
                    Some(h) => ("mined", Some(s.tip() - h + 1)),
                    None if s.holds(t) => ("known", None),
                    None => ("unknown", None),
                };
                TxStatusDetail {
                    txid: t.clone(),
                    status: word.into(),
                    depth,
                    ..Default::default()
                }
            })
            .collect();
        Ok(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "WhatsOnChain".into(),
            status: "success".into(),
            error: None,
            results,
        })
    }
    async fn get_bsv_exchange_rate(&self) -> Result<f64> {
        Ok(50.0)
    }
    async fn get_fiat_exchange_rate(
        &self,
        _c: FiatCurrency,
        _b: Option<FiatCurrency>,
    ) -> Result<f64> {
        Ok(1.0)
    }
    fn hash_output_script(&self, script: &[u8]) -> String {
        hex::encode(sha256(script))
    }
    async fn is_utxo(&self, txid: &str, vout: u32, script: &[u8]) -> UtxoVerdict {
        self.is_utxo_with_spender(txid, vout, script).await.0
    }
    async fn is_utxo_with_spender(
        &self,
        txid: &str,
        vout: u32,
        _script: &[u8],
    ) -> (UtxoVerdict, Option<BoundSpender>) {
        self.count("utxo");
        let mut s = self.s.lock().unwrap();
        if s.status_down {
            *s.refused.entry("status").or_default() += 1;
            return (UtxoVerdict::Unknown, None);
        }
        if !s.holds(txid) {
            return (UtxoVerdict::SpentHint, None);
        }
        match s.spent.get(&(txid.to_string(), vout)) {
            None => (UtxoVerdict::UnspentHint, None),
            Some(by) => {
                let confirmed = s.mined.contains_key(by) && !s.headers_down;
                let verdict = if confirmed {
                    UtxoVerdict::Spent
                } else {
                    UtxoVerdict::SpentHint
                };
                (
                    verdict,
                    Some(BoundSpender {
                        txid: by.clone(),
                        confirmed,
                    }),
                )
            }
        }
    }
    async fn n_lock_time_is_final(&self, n: u32) -> Result<bool> {
        Ok(n == 0 || n < self.get_height().await?)
    }
    async fn n_lock_time_is_final_for_tx(&self, i: NLockTimeInput) -> Result<bool> {
        Ok(i.all_sequences_final || self.n_lock_time_is_final(i.lock_time).await?)
    }
    async fn get_beef(&self, txid: &str, _known: &[String]) -> Result<GetBeefResult> {
        Ok(GetBeefResult {
            name: "WhatsOnChain".into(),
            txid: txid.into(),
            beef: None,
            has_proof: false,
            error: Some("not served".into()),
        })
    }
    async fn get_broadcaster_statuses(&self, txid: &str) -> Vec<(String, BroadcastStatus)> {
        let mut s = self.s.lock().unwrap();
        if s.status_down {
            *s.refused.entry("status").or_default() += 1;
            return vec![];
        }
        let word = if s.mined.contains_key(txid) {
            BroadcastStatus::Mined
        } else if s.holds(txid) {
            BroadcastStatus::Seen
        } else if s.rejected.contains(txid) {
            BroadcastStatus::Rejected
        } else {
            BroadcastStatus::Unknown
        };
        vec![(ARCADE.into(), word)]
    }
}

/// One host's handle on the network: the wallet owns one, the monitor another.
#[derive(Clone)]
pub struct NetRef(pub Arc<Net>);

#[async_trait]
impl WalletServices for NetRef {
    async fn get_chain_tracker(&self) -> Result<&dyn ChainTracker> {
        self.0.get_chain_tracker().await
    }
    async fn get_height(&self) -> Result<u32> {
        self.0.get_height().await
    }
    async fn get_header_for_height(&self, h: u32) -> Result<Vec<u8>> {
        self.0.get_header_for_height(h).await
    }
    async fn get_chain_tip_header(&self) -> Result<BlockHeader> {
        self.0.get_chain_tip_header().await
    }
    async fn hash_to_header(&self, h: &str) -> Result<BlockHeader> {
        self.0.hash_to_header(h).await
    }
    async fn get_raw_tx(&self, t: &str, n: bool) -> Result<GetRawTxResult> {
        self.0.get_raw_tx(t, n).await
    }
    async fn get_merkle_path(&self, t: &str, n: bool) -> Result<GetMerklePathResult> {
        self.0.get_merkle_path(t, n).await
    }
    fn set_broadcast_memory(&self, m: Arc<dyn BroadcastMemory>) {
        self.0.set_broadcast_memory(m)
    }
    fn broadcast_memory(&self) -> Option<Arc<dyn BroadcastMemory>> {
        WalletServices::broadcast_memory(self.0.as_ref())
    }
    async fn post_beef(&self, b: &[u8], t: &[String]) -> Result<Vec<PostBeefResult>> {
        self.0.post_beef(b, t).await
    }
    async fn get_utxo_status(
        &self,
        o: &str,
        f: Option<GetUtxoStatusOutputFormat>,
        p: Option<&str>,
        n: bool,
    ) -> Result<GetUtxoStatusResult> {
        self.0.get_utxo_status(o, f, p, n).await
    }
    async fn get_status_for_txids(&self, t: &[String], n: bool) -> Result<GetStatusForTxidsResult> {
        self.0.get_status_for_txids(t, n).await
    }
    async fn get_bsv_exchange_rate(&self) -> Result<f64> {
        self.0.get_bsv_exchange_rate().await
    }
    async fn get_fiat_exchange_rate(
        &self,
        c: FiatCurrency,
        b: Option<FiatCurrency>,
    ) -> Result<f64> {
        self.0.get_fiat_exchange_rate(c, b).await
    }
    fn hash_output_script(&self, s: &[u8]) -> String {
        self.0.hash_output_script(s)
    }
    async fn is_utxo(&self, t: &str, v: u32, s: &[u8]) -> UtxoVerdict {
        self.0.is_utxo(t, v, s).await
    }
    async fn is_utxo_with_spender(
        &self,
        t: &str,
        v: u32,
        s: &[u8],
    ) -> (UtxoVerdict, Option<BoundSpender>) {
        self.0.is_utxo_with_spender(t, v, s).await
    }
    async fn n_lock_time_is_final(&self, n: u32) -> Result<bool> {
        self.0.n_lock_time_is_final(n).await
    }
    async fn n_lock_time_is_final_for_tx(&self, i: NLockTimeInput) -> Result<bool> {
        self.0.n_lock_time_is_final_for_tx(i).await
    }
    async fn get_beef(&self, t: &str, k: &[String]) -> Result<GetBeefResult> {
        self.0.get_beef(t, k).await
    }
    async fn get_broadcaster_statuses(&self, t: &str) -> Vec<(String, BroadcastStatus)> {
        self.0.get_broadcaster_statuses(t).await
    }
}
