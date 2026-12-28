//! What one proof pass asks of the header service: once for one root at one
//! height, however many transactions sit in the block, and nothing it was
//! told is kept for the next pass. One local server is the header service
//! and the proof provider (Arcade's status documents); nothing leaves the
//! process.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use bsv_rs::primitives::sha256d;
use bsv_rs::transaction::{MerkleHash, MerklePath, MerklePathLeaf};
use chrono::Utc;

use super::reorg_tests::{
    child_spending, insert_req, open_gate, proven_row, req_state, storage, txid_of,
};
use super::StorageSqlx;
use crate::services::{
    arcade_test_options, mock_server, Chain, MockServer, Services, WalletServices,
};
use crate::storage::traits::WalletStorageProvider;
use crate::storage::MonitorStorage;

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
        WalletStorageProvider::set_services(&s, services as Arc<dyn WalletServices>);
        Self {
            chain,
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

    assert_eq!(p.chain.heard(), [H, H + 1, H + 2]);
    assert!(
        p.chain.others.lock().unwrap().is_empty(),
        "the pass reads no tip and no network"
    );
}

#[tokio::test]
async fn a_path_the_pass_fetches_is_asked_about_once() {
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

    assert_eq!(p.chain.heard(), [H]);
}

#[tokio::test]
async fn the_next_pass_asks_for_the_same_root_again() {
    let p = Pass::new(Chain0::default()).await;
    let txids = p.asking(2).await;
    let b = block(H, &txids);
    p.chain.names(H, &b.root);

    for txid in &txids {
        p.chain.proves(txid, &b);
        assert_eq!(p.run().await, [txid.clone()]);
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
