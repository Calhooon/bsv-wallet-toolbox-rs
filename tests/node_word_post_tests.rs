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
use bsv_rs::wallet::{CreateActionArgs, CreateActionOutput, WalletInterface};
use bsv_wallet_toolbox_rs::benchmark_support::local_explorer_services;
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::{Services, ServicesOptions, WalletServices};
use bsv_wallet_toolbox_rs::{
    StorageSqlx, Wallet, WalletStorageManager, WalletStorageProvider, WalletStorageWriter,
};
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
        heads.iter().filter(|h| is_a_post(h)).count()
    }

    fn reads(&self) -> usize {
        let heads = self.heads.lock().unwrap();
        heads.iter().filter(|h| !is_a_post(h)).count()
    }
}

/// Whether a request posts a transaction. WhatsOnChain's status read is a
/// `POST` too.
fn is_a_post(head: &str) -> bool {
    let line = head.lines().next().unwrap_or_default();
    line.starts_with("post ") && !line.contains("status")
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
        let reads = heads.iter().filter(|h| !is_a_post(h)).count();
        let post = is_a_post(&head);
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

/// A payment to `root`'s wallet, not mined, and three servers for it. The
/// wallet's storage is the store itself, or a manager over it.
struct World<S = StorageSqlx>
where
    S: WalletStorageProvider + 'static,
{
    wallet: Wallet<S, Services>,
    store: StorageSqlx,
    args: bsv_rs::wallet::InternalizeActionArgs,
    txid: String,
    arcade: Server,
    woc: Server,
    bitails: Server,
}

impl World {
    async fn of(classic: bool, mode: PostBeefMode, says: [Says; 3]) -> Self {
        Self::over(classic, mode, says, |store, _| store).await
    }
}

impl<S: WalletStorageProvider + 'static> World<S> {
    #[allow(deprecated)] // the classic mode is named by its deprecated option
    async fn over(
        classic: bool,
        mode: PostBeefMode,
        says: [Says; 3],
        storage: impl FnOnce(StorageSqlx, String) -> S,
    ) -> Self {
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
        let storage = storage(store.clone(), root.public_key().to_hex());
        let wallet = Wallet::new(Some(root), storage, services).await.unwrap();
        Self {
            store,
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
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        println!("RECEIVED {answer} {row} in {} ms", took.as_millis());
        (answer, row, took)
    }

    /// The memory's words, once it holds one of `provider`.
    async fn memory(&self, provider: &str) -> Vec<(String, String)> {
        for _ in 0..200 {
            let held = self
                .store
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

/// Accepts a connection and never answers.
const NO_ANSWER: (u64, u16, &str) = (600_000, 503, "{}");
const HANGS: Says = Says {
    post: NO_ANSWER,
    read: &[NO_ANSWER],
};
const HANGS_ON_A_READ: Says = Says {
    post: DOWN.post,
    read: &[NO_ANSWER],
};

impl<S: WalletStorageProvider + 'static> World<S> {
    /// The payment presented while an explorer or both answer nothing, and
    /// an action of the wallet asked for a second later: the door's answer,
    /// the row's word, and the time each call took.
    async fn received_beside_an_action(&self) -> (&'static str, String, Duration, Duration) {
        let action = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let start = Instant::now();
            let output = CreateActionOutput {
                locking_script: common::other_lock().to_binary(),
                satoshis: 100,
                output_description: "a payment".into(),
                basket: None,
                custom_instructions: None,
                tags: None,
            };
            let args = CreateActionArgs {
                description: "another payment".into(),
                input_beef: None,
                inputs: None,
                outputs: Some(vec![output]),
                lock_time: None,
                version: None,
                labels: None,
                options: None,
            };
            let made = self.wallet.create_action(args, Some("test.local")).await;
            // The wallet holds no other coin: that is its answer.
            assert!(made.unwrap_err().to_string().contains("Insufficient funds"));
            start.elapsed()
        };
        let ((answer, row, took), action) = tokio::join!(self.received(), action);
        println!("A createAction meanwhile: {} ms", action.as_millis());
        (answer, row, took, action)
    }
}

/// Where only a broadcaster has the bytes the door waits for a node's word
/// for five seconds in all, whatever the explorers do: refuse the post, or
/// answer neither a post nor a read. An action asked for meanwhile is
/// answered in its usual time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_wait_for_a_nodes_word_has_one_limit_and_holds_no_other_call() {
    let explorers = [
        [HANGS_ON_A_READ, HANGS_ON_A_READ],
        [HANGS, DOWN],
        [DOWN, HANGS],
        [HANGS, HANGS],
    ];
    let modes = [PostBeefMode::PromiseAll, PostBeefMode::UntilSuccess];
    let cells = modes.map(|mode| explorers.map(|[woc, bitails]| (mode, woc, bitails)));
    let runs = cells.iter().flatten().map(|(mode, woc, bitails)| async {
        let w = World::of(false, *mode, [HAS_THE_BYTES, *woc, *bitails]).await;
        w.received_beside_an_action().await
    });
    for (answer, row, took, action) in futures::future::join_all(runs).await {
        assert_eq!((answer, &*row), ("held", "sending"));
        assert!(took < Duration::from_millis(6_500), "{took:?}");
        assert!(action < Duration::from_millis(1_000), "{action:?}");
    }
}

/// The same of a wallet whose storage is a manager, whose own queues a call
/// waits in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_wait_for_a_nodes_word_leaves_a_managers_queues() {
    let says = [HAS_THE_BYTES, HANGS, HANGS];
    let manager = |store: StorageSqlx, identity: String| {
        WalletStorageManager::new(identity, Some(Arc::new(store)), None)
    };
    let w = World::over(false, PostBeefMode::PromiseAll, says, manager).await;
    let (answer, row, took, action) = w.received_beside_an_action().await;
    assert_eq!((answer, &*row), ("held", "sending"));
    assert!(took < Duration::from_millis(6_500), "{took:?}");
    assert!(action < Duration::from_millis(1_000), "{action:?}");
    assert_eq!(
        w.memory("ArcadeV2").await,
        [("ArcadeV2".into(), "accepted".into())]
    );
}

/// An explorer that never answers the post does not keep the door from
/// reading what the others hold.
#[tokio::test]
async fn a_source_is_read_while_an_explorer_has_not_answered_the_post() {
    let mut arcade = HAS_THE_BYTES;
    arcade.read = &[(0, 200, r#"{"txid":"TXID","txStatus":"SEEN_ON_NETWORK"}"#)];
    let hangs_on_a_post = Says {
        post: NO_ANSWER,
        read: DOWN.read,
    };
    for mode in [PostBeefMode::PromiseAll, PostBeefMode::UntilSuccess] {
        let w = World::of(false, mode, [arcade, hangs_on_a_post, hangs_on_a_post]).await;
        let (answer, row, took) = w.received().await;
        assert_eq!((answer, &*row), ("accepted", "unproven"));
        assert!(took < Duration::from_millis(3_000), "{took:?}");
    }
}

/// The post not answered with a word of the payment, and no source knows it.
const fn knows_nothing(read: &'static [(u64, u16, &'static str)]) -> Says {
    Says {
        post: DOWN.post,
        read,
    }
}
const NOT_FOUND: Says = knows_nothing(&[(0, 404, "")]);
const NOT_KNOWN_TO_WOC: Says = knows_nothing(&[(0, 200, r#"[{"txid":"TXID","error":"unknown"}]"#)]);

/// A held payment presented again a hundred times: each source is asked for
/// its status once, and no broadcaster is handed it.
#[tokio::test]
async fn a_hundred_repeats_are_one_read_of_each_source_and_no_post() {
    let says = [NOT_FOUND, NOT_KNOWN_TO_WOC, NOT_FOUND];
    let w = World::of(false, PostBeefMode::PromiseAll, says).await;
    assert_eq!(w.received().await.0, "held");
    let servers = [&w.arcade, &w.woc, &w.bitails];
    let received = || servers.map(|s| (s.posts(), s.reads()));
    let before = received();
    let start = Instant::now();
    for _ in 0..100 {
        let again = w.wallet.internalize_action(w.args.clone(), None).await;
        assert_eq!(common::answer_word(again, "the payment"), "held");
    }
    assert!(start.elapsed() < Duration::from_secs(5));
    let asked = before.map(|(posts, reads)| (posts, reads + 1));
    println!("(posts, reads) before {before:?} after {:?}", received());
    assert_eq!(received(), asked);
}

/// Sources that never answer: the repeat is answered inside the door's five
/// seconds, held, and an action asked for meanwhile in its usual time; the
/// next repeat asks nobody.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repeat_waits_five_seconds_at_most_and_holds_no_other_call() {
    async fn told<S: WalletStorageProvider + 'static>(w: World<S>) {
        assert_eq!(w.received().await.0, "held");
        let (answer, row, took, action) = w.received_beside_an_action().await;
        assert_eq!((answer, &*row), ("held", "sending"));
        assert!(took < Duration::from_millis(6_500), "{took:?}");
        assert!(action < Duration::from_millis(1_000), "{action:?}");
        let (answer, _, took) = w.received().await;
        assert_eq!(answer, "held");
        assert!(took < Duration::from_millis(1_000), "{took:?}");
    }
    let says = [HANGS_ON_A_READ; 3];
    let manager = |store: StorageSqlx, identity: String| {
        WalletStorageManager::new(identity, Some(Arc::new(store)), None)
    };
    let mode = PostBeefMode::PromiseAll;
    tokio::join!(
        async { told(World::of(false, mode, says).await).await },
        async { told(World::over(false, mode, says, manager).await).await }
    );
}
