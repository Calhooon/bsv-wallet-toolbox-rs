//! How soon the receive door has a node's word. The crate's own `Services`
//! over three local servers, Arcade, WhatsOnChain and Bitails, each
//! answering after a time of its own: the door's answer comes at the first
//! node's word, and the other broadcasters are posted to all the same. The
//! wallet's own post is as it was.

#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/internalize_payment.rs"]
mod common;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{Beef, MockChainTracker};
use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::benchmark_support::local_explorer_services;
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::{Services, ServicesOptions, WalletServices};
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet, WalletStorageWriter};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const SUFFIX: &str = "bm9kZQ==";

/// What a server says to a post and to a read, each `(ms, status, body)`;
/// `TXID` in a body is the payment's.
#[derive(Clone, Copy)]
struct Says {
    post: (u64, u16, &'static str),
    /// By turn, the last one kept.
    read: &'static [(u64, u16, &'static str)],
}

const DOWN: Says = Says {
    post: (0, 503, "{}"),
    read: &[(0, 503, "{}")],
};
/// Arcade has the bytes, at once, and says no more of it.
const HAS_THE_BYTES: Says = Says {
    post: (0, 202, r#"{"txid":"TXID","txStatus":"RECEIVED"}"#),
    read: &[(0, 200, r#"{"txid":"TXID","txStatus":"RECEIVED"}"#)],
};

const fn woc(ms: u64) -> Says {
    Says {
        post: (ms, 200, "\"TXID\""),
        read: DOWN.read,
    }
}

const fn bitails(ms: u64) -> Says {
    Says {
        post: (ms, 201, r#"[{"txid":"TXID"}]"#),
        read: DOWN.read,
    }
}

/// A local server: its requests' heads, and what it says.
struct Server {
    url: String,
    heads: Arc<Mutex<Vec<String>>>,
}

impl Server {
    async fn new(says: Says, txid: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let heads = Arc::new(Mutex::new(Vec::new()));
        let (kept, txid) = (heads.clone(), txid.to_string());
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(stream, says, txid.clone(), kept.clone()));
            }
        });
        Self { url, heads }
    }

    fn posts(&self) -> usize {
        let heads = self.heads.lock().unwrap();
        heads.iter().filter(|h| h.starts_with("post ")).count()
    }
}

/// One request a connection.
async fn serve(mut stream: TcpStream, says: Says, txid: String, heads: Arc<Mutex<Vec<String>>>) {
    let mut read = Vec::new();
    let mut chunk = [0; 16_384];
    let head = loop {
        let n = stream.read(&mut chunk).await.unwrap_or(0);
        if n == 0 {
            return;
        }
        read.extend_from_slice(&chunk[..n]);
        let Some(end) = read.windows(4).position(|w| w == b"\r\n\r\n") else {
            continue;
        };
        let head = String::from_utf8_lossy(&read[..end]).to_lowercase();
        let length = head.lines().find_map(|l| l.strip_prefix("content-length:"));
        let body = length.map_or(0, |l| l.trim().parse::<usize>().unwrap());
        if read.len() >= end + 4 + body {
            break head;
        }
    };
    let (ms, status, body) = {
        let mut heads = heads.lock().unwrap();
        let reads = heads.iter().filter(|h| !h.starts_with("post ")).count();
        let post = head.starts_with("post ");
        heads.push(head);
        match post {
            true => says.post,
            false => says.read[reads.min(says.read.len() - 1)],
        }
    };
    tokio::time::sleep(Duration::from_millis(ms)).await;
    let body = body.replace("TXID", &txid);
    let answer = format!(
        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\n\
         content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(answer.as_bytes()).await;
}

/// A payment to `root`'s wallet, not mined, and three servers for it.
struct World {
    wallet: Wallet<StorageSqlx, Services>,
    args: bsv_rs::wallet::InternalizeActionArgs,
    txid: String,
    arcade: Server,
    woc: Server,
    bitails: Server,
}

impl World {
    #[allow(deprecated)] // the classic mode is named by its deprecated option
    async fn of(classic: bool, mode: PostBeefMode, says: [Says; 3]) -> Self {
        let root = PrivateKey::random();
        let sender = PrivateKey::random().public_key();
        let key = common::derived_key(&root, &sender, "cHJlZml4", SUFFIX);
        let lock = LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap();
        let (beef, txid) = common::beef_paying(lock);
        let [arcade, woc, bitails] = says;
        let arcade = Server::new(arcade, &txid).await;
        let woc = Server::new(woc, &txid).await;
        let bitails = Server::new(bitails, &txid).await;
        let options = ServicesOptions::mainnet().without_bananablocks();
        let options = match classic {
            true => options.with_classic_arc(arcade.url.clone(), None),
            false => options.with_arcade(arcade.url.clone(), None),
        };
        // The third explorer reads alone; nothing listens for it here.
        let mut services =
            local_explorer_services(options, &woc.url, "http://127.0.0.1:9", &bitails.url).unwrap();
        services.post_beef_mode = mode;
        let store = StorageSqlx::in_memory().await.unwrap();
        store.migrate("node-word", &"1".repeat(64)).await.unwrap();
        store.make_available().await.unwrap();
        // The headers hold the parent's proof.
        let proof = Beef::from_binary(&beef).unwrap().bumps()[0].clone();
        let mut tracker = MockChainTracker::new(proof.block_height + 10);
        let root_of = proof.compute_root(None).unwrap().to_string();
        tracker.add_root(proof.block_height, root_of);
        store.set_chain_tracker(Arc::new(tracker)).await;
        let wallet = Wallet::new(Some(root), store, services).await.unwrap();
        Self {
            args: common::args(beef, common::payment(&sender, "cHJlZml4", SUFFIX)),
            wallet,
            txid,
            arcade,
            woc,
            bitails,
        }
    }

    /// The payment presented: the answer, the row's word, and the time.
    async fn received(&self) -> (&'static str, String, Duration) {
        let start = Instant::now();
        let answer = self
            .wallet
            .internalize_action(self.args.clone(), Some("test.local"))
            .await;
        let took = start.elapsed();
        let answer = common::answer_word(answer, "the payment");
        let row = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
            .bind(&self.txid)
            .fetch_one(self.wallet.storage().pool())
            .await
            .unwrap();
        println!("RECEIVED {answer} {row} in {} ms", took.as_millis());
        (answer, row, took)
    }

    /// The memory's words, once it holds one of `provider`.
    async fn memory(&self, provider: &str) -> Vec<(String, String)> {
        for _ in 0..200 {
            let held = self
                .wallet
                .storage()
                .broadcast_records(None, std::slice::from_ref(&self.txid))
                .await
                .unwrap();
            if held.iter().any(|r| r.provider == provider) {
                let mut words: Vec<_> = held.into_iter().map(|r| (r.provider, r.status)).collect();
                words.sort();
                return words;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the memory never held a word of {provider}");
    }
}

fn row(provider: &str, status: &str) -> (String, String) {
    (provider.to_string(), status.to_string())
}

#[tokio::test]
async fn the_door_answers_at_the_first_nodes_word_and_every_broadcaster_is_posted_to() {
    let says = [HAS_THE_BYTES, woc(300), bitails(2_500)];
    let w = World::of(false, PostBeefMode::PromiseAll, says).await;
    let (answer, row_word, took) = w.received().await;
    assert_eq!((answer, &*row_word), ("accepted", "unproven"));
    assert!(took >= Duration::from_millis(300), "{took:?}");
    assert!(took < Duration::from_millis(1_800), "{took:?}");
    let first = w.memory("WhatsOnChain").await;
    assert!(first.contains(&row("ArcadeV2", "accepted")), "{first:?}");
    assert!(first.contains(&row("WhatsOnChain", "seen")), "{first:?}");
    let last = w.memory("Bitails").await;
    assert!(last.contains(&row("Bitails", "seen")), "{last:?}");
    let posts = [w.arcade.posts(), w.woc.posts(), w.bitails.posts()];
    assert_eq!(posts, [1, 1, 1]);
}

/// Posting one after another, the door goes past a broadcaster that only has
/// the bytes and stops at the first node's word; the wallet's own post stops
/// at the first that takes it.
#[tokio::test]
async fn one_after_another_the_door_goes_past_a_receipt_of_the_bytes() {
    let says = [HAS_THE_BYTES, woc(0), bitails(0)];
    let w = World::of(false, PostBeefMode::UntilSuccess, says).await;
    let (answer, row_word, _) = w.received().await;
    assert_eq!((answer, &*row_word), ("accepted", "unproven"));
    let posts = [w.arcade.posts(), w.bitails.posts(), w.woc.posts()];
    assert_eq!(posts, [1, 1, 0], "Bitails is asked ahead of WhatsOnChain");

    let w = World::of(false, PostBeefMode::UntilSuccess, says).await;
    let own = w.wallet.services();
    let txid = std::slice::from_ref(&w.txid);
    let words = own.post_beef(&w.args.tx, txid).await.unwrap();
    assert_eq!(words.len(), 1);
    let posts = [w.arcade.posts(), w.bitails.posts(), w.woc.posts()];
    assert_eq!(posts, [1, 0, 0]);
}

/// No explorer takes the post. Arcade has the bytes, and says a little later
/// that a node holds the transaction: the door waits for that word.
#[tokio::test]
async fn a_status_source_that_holds_it_a_little_later_is_the_word() {
    let mut arcade = HAS_THE_BYTES;
    arcade.read = &[
        (0, 200, r#"{"txid":"TXID","txStatus":"RECEIVED"}"#),
        (0, 200, r#"{"txid":"TXID","txStatus":"SEEN_ON_NETWORK"}"#),
    ];
    let w = World::of(false, PostBeefMode::PromiseAll, [arcade, DOWN, DOWN]).await;
    let (answer, row_word, took) = w.received().await;
    assert_eq!((answer, &*row_word), ("accepted", "unproven"));
    assert!(took < Duration::from_millis(3_500), "{took:?}");
    let words = [row("ArcadeV2", "accepted"), row("chain", "seen")];
    assert_eq!(w.memory("chain").await, words);
}

/// ARC is asked to answer once a node has a received payment, and is asked
/// for nothing more of the wallet's own.
#[tokio::test]
async fn arc_is_asked_for_a_nodes_word_of_a_received_payment_alone() {
    let mut arc = HAS_THE_BYTES;
    arc.post = (0, 200, r#"{"txid":"TXID","txStatus":"SEEN_ON_NETWORK"}"#);
    let says = [arc, DOWN, DOWN];
    let asked = |w: &World| {
        let heads = w.arcade.heads.lock().unwrap();
        let post = heads.iter().find(|h| h.starts_with("post ")).unwrap();
        post.contains("x-waitfor: seen_on_network")
    };
    let w = World::of(true, PostBeefMode::PromiseAll, says).await;
    assert_eq!(w.received().await.0, "accepted");
    assert!(asked(&w));

    let w = World::of(true, PostBeefMode::PromiseAll, says).await;
    let txid = std::slice::from_ref(&w.txid);
    let own = w.wallet.services().post_beef(&w.args.tx, txid).await;
    assert!(own.unwrap().iter().any(|r| r.is_success()));
    assert!(!asked(&w));
}
