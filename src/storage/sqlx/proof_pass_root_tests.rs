//! What one proof pass asks of the header service: once for one root at one
//! height, however many transactions sit in the block, and nothing it was
//! told is kept for the next pass. One local server is the header service
//! and the proof provider (Arcade's status documents); nothing leaves the
//! process.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use bsv_rs::primitives::sha256d;
use bsv_rs::transaction::{
    ChainTracker, ChainTrackerError, MerkleHash, MerklePath, MerklePathLeaf,
};
use chrono::Utc;

use super::reorg_tests::{
    child_spending, insert_req, open_gate, proven_row, req_state, seed_completed_tx, seed_user,
    storage, tx_state, txid_of,
};
use super::StorageSqlx;
use crate::monitor::reorg_ops::reprove_block_hash;
use crate::services::{
    arcade_test_options, mock_server, Chain, MockServer, Services, WalletServices,
};
use crate::storage::traits::WalletStorageProvider;
use crate::storage::{MonitorStorage, ReceivedState, ReceivedWord, WalletStorageReader};

const H: u32 = 700;

fn hash_of(height: u32, root: &str) -> String {
    hex::encode(sha256d(format!("{height}{root}").as_bytes()))
}

/// What the local server answers with, and the header questions it heard.
#[derive(Default)]
struct Chain0 {
    /// The root of the block at a height.
    roots: Mutex<HashMap<u32, String>>,
    /// A transaction's block: its height, root and path.
    mined: Mutex<HashMap<String, (u32, String, String)>>,
    /// The first status document of a transaction carries no path.
    path_on_second_ask: bool,
    documents: Mutex<HashSet<String>>,
    /// The heights asked for, and every other header question.
    heights: Mutex<Vec<u32>>,
    /// How many more questions the header service answers, when bounded.
    answers_left: Mutex<Option<usize>>,
    others: Mutex<Vec<String>>,
}

impl Chain0 {
    fn answer(&self, path: &str) -> serde_json::Value {
        if let Some(txid) = path.strip_prefix("/tx/") {
            let first = self.documents.lock().unwrap().insert(txid.to_string());
            return match self.mined.lock().unwrap().get(txid) {
                Some(_) if first && self.path_on_second_ask => {
                    serde_json::json!({"txid": txid, "txStatus": "MINED"})
                }
                Some((height, root, path)) => serde_json::json!({
                    "txid": txid, "txStatus": "MINED", "blockHeight": height,
                    "blockHash": hash_of(*height, root), "merklePath": path,
                }),
                None => serde_json::json!({"txid": txid, "txStatus": "SEEN_ON_NETWORK"}),
            };
        }
        let Some(height) = path.strip_prefix("/findHeaderHexForHeight?height=") else {
            self.others.lock().unwrap().push(path.to_string());
            return serde_json::json!({"status": "success", "value": null});
        };
        let height: u32 = height.parse().unwrap();
        self.heights.lock().unwrap().push(height);
        if let Some(left) = self.answers_left.lock().unwrap().as_mut() {
            if *left == 0 {
                return serde_json::json!({"status": "error", "description": "down"});
            }
            *left -= 1;
        }
        let value = self.roots.lock().unwrap().get(&height).map(|root| {
            serde_json::json!({
                "version": 1, "previousHash": "0".repeat(64), "merkleRoot": root,
                "time": 1_700_000_000u32, "bits": 0x207f_ffffu32, "nonce": 0,
                "height": height, "hash": hash_of(height, root),
            })
        });
        serde_json::json!({"status": "success", "value": value})
    }

    /// The header service names the block of `root` at `height` from now on.
    fn names(&self, height: u32, root: &str) {
        self.roots.lock().unwrap().insert(height, root.to_string());
    }

    /// The provider serves `txid`'s path into this block from now on.
    fn proves(&self, txid: &str, block: &Block) {
        self.mined.lock().unwrap().insert(
            txid.to_string(),
            (block.height, block.root.clone(), block.path_of(txid)),
        );
    }

    /// The heights asked for since the last call.
    fn heard(&self) -> Vec<u32> {
        std::mem::take(&mut *self.heights.lock().unwrap())
    }
}

/// A block of the transactions `txids`.
struct Block {
    height: u32,
    root: String,
    txids: Vec<String>,
    levels: Vec<Vec<[u8; 32]>>,
}

fn shown(hash: &[u8; 32]) -> String {
    let mut bytes = hash.to_vec();
    bytes.reverse();
    hex::encode(bytes)
}

impl Block {
    fn of(height: u32, txids: &[&str]) -> Self {
        let mut level: Vec<[u8; 32]> = txids
            .iter()
            .map(|txid| {
                let mut bytes = hex::decode(txid).unwrap();
                bytes.reverse();
                bytes.try_into().unwrap()
            })
            .collect();
        while !level.len().is_power_of_two() || level.len() < 2 {
            level.push(sha256d(&(level.len() as u64).to_le_bytes()));
        }
        let mut levels = vec![level];
        while levels.last().unwrap().len() > 1 {
            let next = levels.last().unwrap();
            let next = next.chunks(2).map(|c| sha256d(&c.concat())).collect();
            levels.push(next);
        }
        Self {
            height,
            root: shown(&levels.last().unwrap()[0]),
            txids: txids.iter().map(|t| t.to_string()).collect(),
            levels,
        }
    }

    fn path_of(&self, txid: &str) -> String {
        let at = self.txids.iter().position(|t| t == txid).unwrap();
        let path = (0..self.levels.len() - 1)
            .map(|depth| {
                let beside = (at >> depth) ^ 1;
                let hash = MerkleHash::from_hex(&shown(&self.levels[depth][beside])).unwrap();
                let mut row = vec![MerklePathLeaf::new(beside as u64, hash)];
                if depth == 0 {
                    row.push(MerklePathLeaf::new_txid(at as u64, crate::tid(txid)));
                }
                row.sort_by_key(|leaf| leaf.offset);
                row
            })
            .collect();
        MerklePath {
            block_height: self.height,
            path,
        }
        .to_hex()
        .unwrap()
    }
}

/// A store over the local server, its proof gate open.
struct Pass {
    chain: Arc<Chain0>,
    services: Arc<Services>,
    s: StorageSqlx,
    _server: MockServer,
}

impl Pass {
    async fn new(chain: Chain0) -> Self {
        let chain = Arc::new(chain);
        let mut server = mock_server().await;
        let answers = chain.clone();
        server
            .mock("GET", mockito::Matcher::Any)
            .with_header("content-type", "application/json")
            .with_body_from_request(move |request| {
                answers
                    .answer(request.path_and_query())
                    .to_string()
                    .into_bytes()
            })
            .create_async()
            .await;
        let services = Arc::new(
            Services::with_options(
                Chain::Main,
                arcade_test_options()
                    .with_arcade(server.url(), None)
                    .with_chaintracks_url(server.url()),
            )
            .unwrap(),
        );
        let s = storage().await;
        open_gate(&s, H + 10).await;
        s.set_chain_tracker(services.chaintracks.clone().unwrap())
            .await;
        WalletStorageProvider::set_services(&s, services.clone() as Arc<dyn WalletServices>);
        Self {
            chain,
            services,
            s,
            _server: server,
        }
    }

    /// `n` transactions of this store that ask for a proof.
    async fn asking(&self, n: usize) -> Vec<String> {
        let mut txids = Vec::new();
        for i in 0..n {
            let raw = child_spending(&format!("{:064x}", i + 1));
            let txid = txid_of(&raw);
            insert_req(&self.s, &txid, &raw, "unmined", 0, None, Utc::now()).await;
            txids.push(txid);
        }
        txids
    }

    async fn run(&self) -> Vec<String> {
        let done = self.s.synchronize_transaction_statuses().await.unwrap();
        done.into_iter().map(|d| d.txid).collect()
    }

    async fn word(&self, txid: &str) -> String {
        req_state(&self.s, txid).await.unwrap().0
    }

    async fn root(&self, txid: &str) -> Option<String> {
        proven_row(&self.s, txid).await.map(|(_, _, root)| root)
    }
}

fn block(height: u32, txids: &[String]) -> Block {
    Block::of(
        height,
        &txids.iter().map(String::as_str).collect::<Vec<_>>(),
    )
}

#[tokio::test]
async fn a_pass_over_200_requests_in_3_blocks_asks_once_for_each_block() {
    let p = Pass::new(Chain0::default()).await;
    let txids = p.asking(200).await;
    for (i, part) in txids.chunks(67).enumerate() {
        let b = block(H + i as u32, part);
        p.chain.names(b.height, &b.root);
        part.iter().for_each(|txid| p.chain.proves(txid, &b));
    }

    assert_eq!(p.run().await.len(), 200);

    // Each block once as its first proof is met, and once more at the end.
    let mut heard = p.chain.heard();
    heard[3..].sort_unstable();
    assert_eq!(heard, [H, H + 1, H + 2, H, H + 1, H + 2]);
    assert!(
        p.chain.others.lock().unwrap().is_empty(),
        "the pass reads no tip and no network"
    );
}

#[tokio::test]
async fn the_paths_a_pass_fetches_into_one_block_are_asked_about_once() {
    let p = Pass::new(Chain0 {
        path_on_second_ask: true,
        ..Default::default()
    })
    .await;
    let txids = p.asking(2).await;
    let b = block(H, &txids);
    p.chain.names(H, &b.root);
    txids.iter().for_each(|txid| p.chain.proves(txid, &b));

    assert_eq!(p.run().await.len(), 2);

    assert_eq!(p.chain.heard(), [H, H], "once, and once more at the end");
}

#[tokio::test]
async fn the_next_pass_asks_for_the_same_root_again() {
    let p = Pass::new(Chain0::default()).await;
    let txids = p.asking(2).await;
    let b = block(H, &txids);
    p.chain.names(H, &b.root);

    for txid in &txids {
        p.chain.proves(txid, &b);
        assert_eq!(p.run().await, std::slice::from_ref(txid));
        assert_eq!(p.chain.heard(), [H]);
    }
}

#[tokio::test]
async fn a_block_replaced_between_two_passes_proves_nothing_in_the_second() {
    let p = Pass::new(Chain0::default()).await;
    let t = p.asking(3).await;
    let old = block(H, &t[..2]);
    let new = Block::of(H, &[&t[0], &t[2]]);
    p.chain.names(H, &old.root);
    p.chain.proves(&t[0], &old);
    assert_eq!(p.run().await, [t[0].clone()]);

    p.chain.names(H, &new.root);
    p.chain.proves(&t[1], &old);
    p.chain.proves(&t[2], &new);

    assert_eq!(p.run().await, [t[2].clone()]);
    assert_eq!(p.word(&t[1]).await, "unmined");
    assert_eq!(p.root(&t[1]).await, None);
    assert_eq!(p.root(&t[2]).await, Some(new.root));
}

type Meanwhile = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

/// The store's tracker, and what happens elsewhere as it is first asked
/// about `root`, ahead of the answer.
struct WhenAsked {
    inner: Arc<dyn ChainTracker>,
    root: String,
    meanwhile: Mutex<Option<Meanwhile>>,
}

#[async_trait::async_trait]
impl ChainTracker for WhenAsked {
    async fn is_valid_root_for_height(
        &self,
        root: &str,
        height: u32,
    ) -> Result<bool, ChainTrackerError> {
        if root == self.root {
            let meanwhile = self.meanwhile.lock().unwrap().take();
            if let Some(meanwhile) = meanwhile {
                meanwhile.await;
            }
        }
        self.inner.is_valid_root_for_height(root, height).await
    }

    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        self.inner.current_height().await
    }
}

/// Three requests a pass meets in this order: the first proven by the old
/// block, the second by the new one, the third by the old one.
struct Replaced {
    p: Pass,
    t: Vec<String>,
    old: Block,
    new: Block,
}

impl Replaced {
    async fn new() -> Self {
        let p = Pass::new(Chain0::default()).await;
        let t = p.asking(3).await;
        let old = Block::of(H, &[&t[0], &t[2]]);
        let new = Block::of(H, &[&t[0], &t[1]]);
        p.chain.names(H, &old.root);
        p.chain.proves(&t[0], &old);
        p.chain.proves(&t[1], &new);
        p.chain.proves(&t[2], &old);
        Self { p, t, old, new }
    }

    async fn as_the_new_root_is_asked(&self, meanwhile: Meanwhile) {
        self.p
            .s
            .set_chain_tracker(Arc::new(WhenAsked {
                inner: self.p.services.chaintracks.clone().unwrap(),
                root: self.new.root.clone(),
                meanwhile: Mutex::new(Some(meanwhile)),
            }))
            .await;
    }
}

#[tokio::test]
async fn a_block_replaced_during_the_pass_leaves_only_the_new_blocks_proofs() {
    let r = Replaced::new().await;
    let (chain, new) = (r.p.chain.clone(), r.new.root.clone());
    r.as_the_new_root_is_asked(Box::pin(async move { chain.names(H, &new) }))
        .await;

    assert_eq!(r.p.run().await, [r.t[1].clone()], "only what stands");

    assert_eq!(r.p.root(&r.t[1]).await, Some(r.new.root.clone()));
    for lost in [&r.t[0], &r.t[2]] {
        assert_eq!(r.p.word(lost).await, "unmined");
        assert_eq!(r.p.root(lost).await, None);
    }
    // The old root, the new one, and at the end the old one again: the new
    // one was asked for its one proof.
    assert_eq!(r.p.chain.heard().len(), 3);
}

/// The reorganisation's own task runs before the last proof into the old
/// block is written, so it never sees that one: the pass takes it back.
#[tokio::test]
async fn a_proof_written_after_the_reorganisation_task_ran_is_taken_back_by_the_pass() {
    let r = Replaced::new().await;
    let (user_id, _) = seed_user(&r.p.s).await;
    for txid in &r.t {
        seed_completed_tx(&r.p.s, user_id, txid, None, None).await;
    }
    sqlx::query("UPDATE transactions SET status = 'unproven'")
        .execute(r.p.s.writer())
        .await
        .unwrap();
    let (chain, services, s) = (r.p.chain.clone(), r.p.services.clone(), r.p.s.clone());
    let (new, moved) = (Block::of(H, &[&r.t[0], &r.t[1]]), r.t[0].clone());
    let old_hash = hash_of(H, &r.old.root);
    let replaced = Arc::new(Mutex::new(0));
    let tally = replaced.clone();
    r.as_the_new_root_is_asked(Box::pin(async move {
        chain.names(H, &new.root);
        chain.proves(&moved, &new);
        let done = reprove_block_hash(&s, services.as_ref(), &old_hash, H).await;
        *tally.lock().unwrap() = done.replaced;
    }))
    .await;

    r.p.run().await;

    assert_eq!(*replaced.lock().unwrap(), 1, "the task settled what it saw");
    for stands in &r.t[..2] {
        assert_eq!(r.p.root(stands).await, Some(r.new.root.clone()));
        assert_eq!(r.p.word(stands).await, "completed");
        assert_eq!(tx_state(&r.p.s, stands).await.0, "completed");
    }
    assert_eq!(r.p.root(&r.t[2]).await, None);
    assert_eq!(r.p.word(&r.t[2]).await, "unmined");
    let (word, linked, _) = tx_state(&r.p.s, &r.t[2]).await;
    assert_eq!((word.as_str(), linked), ("unproven", None));
}

/// A held received payment the pass proves into the old block, on the root
/// it holds, after the header service has replaced it: it is not left proven,
/// and it counts on the word the pass's own status read gave of it, a node's,
/// never on that proof.
#[tokio::test]
async fn a_received_payment_proven_on_a_root_that_stops_standing_is_not_left_proven() {
    let r = Replaced::new().await;
    let (s, paid) = (&r.p.s, &r.t[2]);
    let (user_id, auth) = seed_user(s).await;
    seed_completed_tx(s, user_id, paid, None, None).await;
    sqlx::query("UPDATE transactions SET status = 'sending', is_outgoing = 0")
        .execute(s.writer())
        .await
        .unwrap();
    // Taken by no node yet: the pass asks after it last.
    sqlx::query("UPDATE proven_tx_reqs SET status = 'unsent' WHERE txid = ?")
        .bind(paid)
        .execute(s.writer())
        .await
        .unwrap();
    let before = s.received_standing(&auth, paid).await.unwrap().unwrap();
    assert_eq!(before.state, ReceivedState::Held);
    let (chain, new) = (r.p.chain.clone(), r.new.root.clone());
    r.as_the_new_root_is_asked(Box::pin(async move { chain.names(H, &new) }))
        .await;

    assert_eq!(r.p.run().await, [r.t[1].clone()], "only what stands");

    assert_eq!(r.p.root(paid).await, None);
    assert_eq!(r.p.word(paid).await, "unmined");
    let (word, linked, _) = tx_state(s, paid).await;
    assert_eq!((word.as_str(), linked), ("unproven", None));
    let after = s.received_standing(&auth, paid).await.unwrap().unwrap();
    assert_eq!(
        (after.state, after.word),
        (ReceivedState::Taken, ReceivedWord::Node)
    );
}

/// Two proofs into the old block, and a header service that stops
/// answering before the pass asks at its end.
async fn unanswered_at_the_end() -> (Pass, Vec<String>, Block) {
    let p = Pass::new(Chain0::default()).await;
    let t = p.asking(2).await;
    let old = block(H, &t);
    p.chain.names(H, &old.root);
    t.iter().for_each(|txid| p.chain.proves(txid, &old));
    *p.chain.answers_left.lock().unwrap() = Some(1);
    assert_eq!(p.run().await.len(), 2);
    assert_eq!(p.chain.heard().len(), 2);
    *p.chain.answers_left.lock().unwrap() = None;
    p.chain.mined.lock().unwrap().clear();
    (p, t, old)
}

#[tokio::test]
async fn proofs_unanswered_at_the_end_of_a_pass_are_taken_back_by_the_next() {
    let (p, t, _) = unanswered_at_the_end().await;
    p.chain.names(H, &"ab".repeat(32));

    p.run().await;

    for txid in &t {
        assert_eq!(p.word(txid).await, "unmined");
        assert_eq!(p.root(txid).await, None);
    }
}

#[tokio::test]
async fn proofs_unanswered_at_the_end_of_a_pass_are_confirmed_once_by_the_next() {
    let (p, t, old) = unanswered_at_the_end().await;

    p.run().await;
    assert_eq!(p.chain.heard(), [H]);
    p.run().await;
    assert!(p.chain.heard().is_empty(), "nothing is left to confirm");

    for txid in &t {
        assert_eq!(p.word(txid).await, "completed");
        assert_eq!(p.root(txid).await, Some(old.root.clone()));
    }
}

#[tokio::test]
async fn proofs_of_a_pass_cut_short_are_taken_back_by_the_next() {
    let p = Pass::new(Chain0::default()).await;
    let t = p.asking(3).await;
    let (old, new) = (block(H, &t[..2]), block(H, &t[2..]));
    p.chain.names(H, &old.root);
    p.chain.proves(&t[0], &old);
    p.chain.proves(&t[1], &old);
    p.chain.proves(&t[2], &new);
    let r = Replaced { p, t, old, new };
    let (reached, cut) = tokio::sync::oneshot::channel();
    r.as_the_new_root_is_asked(Box::pin(async move {
        reached.send(()).unwrap();
        std::future::pending().await
    }))
    .await;
    tokio::select! {
        _ = r.p.s.synchronize_transaction_statuses() => panic!("the pass was to be cut short"),
        _ = cut => {}
    }
    assert_eq!(r.p.root(&r.t[1]).await, Some(r.old.root.clone()));
    r.p.chain.names(H, &r.new.root);
    r.p.chain.mined.lock().unwrap().clear();

    r.p.run().await;

    for txid in &r.t {
        assert_eq!(r.p.word(txid).await, "unmined");
        assert_eq!(r.p.root(txid).await, None);
    }
}
