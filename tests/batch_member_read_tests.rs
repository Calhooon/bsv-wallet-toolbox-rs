//! After a batch whose answer names no transaction, each member's word is
//! read from that broadcaster at once.
//!
//! Arcade's `/txs` answer is a summary. Right after an accepted batch the
//! provider reads each posted member's own status (`GET /tx/{txid}`) from
//! the same broadcaster and writes an entry under that txid from that word
//! alone: accepting, refusing, or none when the read fails. The cells run
//! through the real provider and through the create door with the real
//! `Services` at a local mock server: an unproven parent A and a child T
//! posted as one batch.

#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/bundle.rs"]
mod bundle;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bsv_rs::primitives::{hash160, PrivateKey};
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{
    Counterparty, CreateActionArgs, CreateActionOptions, CreateActionOutput, KeyDeriverApi,
    ProtoWallet, Protocol, SecurityLevel, WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet, WalletStorageWriter};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const BRC29_PROTOCOL: &str = "3241645161d8";
const PREFIX: &str = "dGVzdC1wcmVmaXg=";
const SUFFIX: &str = "dGVzdC1zdWZmaXg=";
const FUNDING_SATS: u64 = 100_000;
const ORIGIN: &str = "test.local";

/// What the broadcaster's own status read answers for a member.
#[derive(Clone, Copy)]
enum Word {
    /// `ACCEPTED_BY_NETWORK`: accepting in the submit word table, and a
    /// status that promotes nothing on the status collection's read.
    Accepting,
    /// `REJECTED`.
    Refusing,
    /// A 500: the read fails.
    Failing,
}

/// The batch accepted by its summary, naming no transaction.
async fn batch_accepted(server: &mut mockito::ServerGuard) -> mockito::Mock {
    server
        .mock("POST", "/txs")
        .with_status(202)
        .with_header("content-type", "application/json")
        .with_body(r#"{"duplicates":0,"submitted":2,"total":2}"#)
        .create_async()
        .await
}

/// Every `GET /tx/{txid}` answers `word` for the txid it names.
async fn status_reads(server: &mut mockito::ServerGuard, word: Word) -> mockito::Mock {
    let mock = server.mock(
        "GET",
        mockito::Matcher::Regex(r"^/tx/[0-9a-f]{64}$".to_string()),
    );
    let (tx_status, code) = match word {
        Word::Accepting => ("ACCEPTED_BY_NETWORK", 200),
        // With the rule it broke: a refusal that names none is no verdict.
        Word::Refusing => ("REJECTED", 467),
        Word::Failing => return mock.with_status(500).create_async().await,
    };
    mock.with_status(200)
        .with_header("content-type", "application/json")
        .with_body_from_request(move |req| {
            let txid = req.path().trim_start_matches("/tx/");
            format!(r#"{{"txid":"{txid}","txStatus":"{tx_status}","status":{code}}}"#).into_bytes()
        })
        .create_async()
        .await
}

fn entry<'a>(result: &'a PostBeefResult, txid: &str) -> Option<&'a PostTxResultForTxid> {
    result.txid_results.iter().find(|r| r.txid == txid)
}

async fn provider_post(word: Word) -> (PostBeefResult, String, String) {
    let (beef, a, t) = bundle::bundle_paying(bundle::anyone_lock());
    let mut server = mockito::Server::new_async().await;
    let posted = batch_accepted(&mut server).await.expect(1);
    let reads = status_reads(&mut server, word).await.expect(2);
    let arcade = Arcade::new(server.url(), None, None).unwrap();
    let result = arcade
        .post_beef(&beef, std::slice::from_ref(&t))
        .await
        .unwrap();
    posted.assert_async().await;
    reads.assert_async().await;
    (result, a, t)
}

/// The provider: each member read once, T's entry from T's own word.
#[tokio::test]
async fn the_provider_writes_each_member_its_own_accepting_word() {
    let (result, a, t) = provider_post(Word::Accepting).await;
    assert!(entry(&result, &t).expect("T's entry").is_success());
    assert!(entry(&result, &a).expect("A's entry").is_success());
    assert!(result.is_success());
}

#[tokio::test]
async fn the_provider_writes_a_refusing_member_rejected() {
    let (result, _a, t) = provider_post(Word::Refusing).await;
    let entry = entry(&result, &t).expect("T's entry");
    assert_eq!(entry.status, "rejected");
    assert!(!result.is_success());
}

#[tokio::test]
async fn the_provider_writes_no_entry_where_the_read_fails() {
    let (result, _a, _t) = provider_post(Word::Failing).await;
    assert!(result.txid_results.is_empty(), "{:?}", result.txid_results);
    assert!(result.is_success(), "the summary's acceptance stands");
}

fn p2pkh_lock(pubkey: &[u8]) -> Vec<u8> {
    let mut script = vec![0x76, 0xa9, 0x14];
    script.extend_from_slice(&hash160(pubkey));
    script.extend([0x88, 0xac]);
    script
}

/// A store holding one proven parent G with one P2PKH change output the
/// wallet of `root` can sign for.
async fn seed() -> (StorageSqlx, PrivateKey) {
    let storage = StorageSqlx::in_memory().await.unwrap();
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    storage.migrate("batch-member", &identity).await.unwrap();
    storage.make_available().await.unwrap();
    let (user, _) = storage.find_or_insert_user(&identity).await.unwrap();
    let basket = storage
        .find_or_create_default_basket(user.user_id)
        .await
        .unwrap();
    let sk = ProtoWallet::new(Some(root.clone()))
        .key_deriver()
        .derive_private_key(
            &Protocol::new(SecurityLevel::Counterparty, BRC29_PROTOCOL),
            &format!("{} {}", PREFIX, SUFFIX),
            &Counterparty::Self_,
        )
        .unwrap();
    let lock = p2pkh_lock(&sk.public_key().to_compressed());
    let parent = Transaction::with_params(
        1,
        vec![TransactionInput {
            source_transaction: None,
            source_output: None,
            source_txid: Some(bsv_rs::Txid::from_hex(&"00".repeat(32)).unwrap()),
            source_output_index: 0xffff_ffff,
            unlocking_script: Some(UnlockingScript::from_hex("00").unwrap()),
            unlocking_script_template: None,
            sequence: 0xffff_ffff,
        }],
        vec![TransactionOutput {
            satoshis: Some(FUNDING_SATS),
            locking_script: LockingScript::from_binary(&lock).unwrap(),
            change: false,
        }],
        0,
    );
    let txid = parent.id();
    let now = chrono::Utc::now();
    let bump = MerklePath::from_coinbase_txid(parent.txid(), 100_000);
    sqlx::query("INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx, created_at, updated_at) VALUES (?, 100000, 0, ?, ?, ?, ?, ?, ?)")
        .bind(&txid).bind("aa".repeat(32)).bind(&txid).bind(bump.to_binary().unwrap())
        .bind(parent.to_binary()).bind(now).bind(now).execute(storage.writer()).await.unwrap();
    let parent_id = sqlx::query(
        "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, lock_time, description, txid, raw_tx, created_at, updated_at) \
         VALUES (?, 'completed', 'parent-ref', 0, ?, 1, 0, 'seeded parent', ?, ?, ?, ?)",
    )
    .bind(user.user_id)
    .bind(FUNDING_SATS as i64)
    .bind(&txid)
    .bind(parent.to_binary())
    .bind(now)
    .bind(now)
    .execute(storage.writer())
    .await
    .unwrap()
    .last_insert_rowid();
    sqlx::query(
        "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, locking_script, \
                              txid, type, spendable, change, derivation_prefix, derivation_suffix, \
                              provided_by, purpose, output_description, created_at, updated_at) \
         VALUES (?, ?, ?, 0, ?, ?, ?, 'P2PKH', 1, 1, ?, ?, 'storage', 'change', 'wallet funding', ?, ?)",
    )
    .bind(user.user_id)
    .bind(parent_id)
    .bind(basket.basket_id)
    .bind(FUNDING_SATS as i64)
    .bind(&lock)
    .bind(&txid)
    .bind(PREFIX)
    .bind(SUFFIX)
    .bind(now)
    .bind(now)
    .execute(storage.writer())
    .await
    .unwrap();
    (storage, root)
}

fn pay(no_send: bool) -> CreateActionArgs {
    CreateActionArgs {
        description: "pay someone".to_string(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![CreateActionOutput {
            locking_script: hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac")
                .unwrap(),
            satoshis: 1_000,
            output_description: "payment".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: None,
        options: Some(CreateActionOptions {
            accept_delayed_broadcast: Some(false),
            no_send: Some(no_send),
            ..Default::default()
        }),
    }
}

async fn status_of(store: &StorageSqlx, txid: &str) -> String {
    sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap()
}

/// A created and counted by another broadcaster (this Arcade has not seen
/// it); T, spending A's change, created through the real services at the
/// mock Arcade, posted with A as one batch; then a second action (not
/// sent) that only T's change can fund. Returns T's status and whether the second
/// action was funded.
async fn create_door(word: Word) -> (String, bool) {
    let (store, root) = seed().await;
    let elsewhere = Wallet::new(Some(root.clone()), store.clone(), MockWalletServices::new())
        .await
        .unwrap();
    let a = elsewhere
        .create_action(pay(false), Some(ORIGIN))
        .await
        .unwrap();
    let a = a.txid.unwrap().to_string();
    assert_eq!(status_of(&store, &a).await, "unproven", "A counted");

    let mut server = mockito::Server::new_async().await;
    let posted = batch_accepted(&mut server).await.expect(1);
    let _reads = status_reads(&mut server, word).await;
    let services = Services::with_options(
        Chain::Main,
        ServicesOptions::mainnet()
            .with_arcade(server.url(), None)
            .without_bananablocks(),
    )
    .unwrap();
    let second = Wallet::new(Some(root), store.clone(), services)
        .await
        .unwrap();
    let t = second.create_action(pay(false), Some(ORIGIN)).await;
    posted.assert_async().await;
    let t = t.unwrap().txid.unwrap().to_string();
    // Every coin outside T's change leaves the offer: the next action is
    // funded only if T's change is offered.
    sqlx::query("UPDATE outputs SET spendable = 0 WHERE txid <> ?")
        .bind(&t)
        .execute(store.writer())
        .await
        .unwrap();
    let funded = second.create_action(pay(true), Some(ORIGIN)).await;
    (status_of(&store, &t).await, funded.is_ok())
}

/// The broadcaster's own word for T accepts: T is counted in the call and
/// an action spending T's change is funded at once.
#[tokio::test]
async fn an_accepting_member_word_counts_the_child_and_its_change_funds_at_once() {
    let (status, funded) = create_door(Word::Accepting).await;
    assert_eq!(status, "unproven");
    assert!(funded, "an action spending T's change");
}

/// Its word refuses T: T is not counted and its change funds nothing.
#[tokio::test]
async fn a_refusing_member_word_leaves_the_child_uncounted() {
    let (status, funded) = create_door(Word::Refusing).await;
    assert_ne!(status, "unproven");
    assert!(!funded, "T's change is not offered");
}

/// The read fails: no entry, the wait of a summary that names nothing.
#[tokio::test]
async fn a_failed_member_read_writes_no_entry_and_the_child_waits() {
    let (status, funded) = create_door(Word::Failing).await;
    assert_eq!(status, "sending");
    assert!(!funded, "T's change is not offered");
}

/// A local Arcade over raw sockets, each request on a task of its own (a
/// `mockito` answer that sleeps holds its server's lock, so it cannot hold
/// one read open beside others): `/txs` accepts the batch, `GET /tx/{txid}`
/// answers `ACCEPTED_BY_NETWORK` after `pause`, and never for `silent`.
struct SlowArcade {
    url: String,
    /// The txids whose status was asked.
    asked: Arc<Mutex<Vec<String>>>,
    /// The most reads open at once.
    most: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for SlowArcade {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn slow_arcade(pause: Duration, silent: Option<String>) -> SlowArcade {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let asked = Arc::new(Mutex::new(Vec::new()));
    let most = Arc::new(AtomicUsize::new(0));
    let (asked_in, most_in) = (asked.clone(), most.clone());
    let task = tokio::spawn(async move {
        let open = Arc::new(AtomicUsize::new(0));
        let mut connections = tokio::task::JoinSet::new();
        while let Ok((mut socket, _)) = listener.accept().await {
            let (asked, most, open) = (asked_in.clone(), most_in.clone(), open.clone());
            let silent = silent.clone();
            connections.spawn(async move {
                let request = read_request(&mut socket).await;
                let path = request.split(' ').nth(1).unwrap_or_default().to_string();
                let (code, body) = if request.starts_with("POST") {
                    (
                        202,
                        r#"{"duplicates":0,"submitted":2,"total":2}"#.to_string(),
                    )
                } else {
                    let txid = path.trim_start_matches("/tx/").to_string();
                    asked.lock().unwrap().push(txid.clone());
                    let now = open.fetch_add(1, Ordering::SeqCst) + 1;
                    most.fetch_max(now, Ordering::SeqCst);
                    if silent.as_deref() == Some(txid.as_str()) {
                        std::future::pending::<()>().await;
                    }
                    tokio::time::sleep(pause).await;
                    open.fetch_sub(1, Ordering::SeqCst);
                    let body = format!(r#"{{"txid":"{txid}","txStatus":"ACCEPTED_BY_NETWORK"}}"#);
                    (200, body)
                };
                let answer = format!(
                    "HTTP/1.1 {code} OK\r\ncontent-type: application/json\r\n\
                     content-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(answer.as_bytes()).await;
            });
        }
    });
    SlowArcade {
        url,
        asked,
        most,
        task,
    }
}

/// One request's head as text, its body read off the socket.
async fn read_request(socket: &mut tokio::net::TcpStream) -> String {
    let mut bytes = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = socket.read(&mut chunk).await.unwrap_or(0);
        bytes.extend_from_slice(&chunk[..n]);
        let text = String::from_utf8_lossy(&bytes).to_string();
        if let Some(end) = text.find("\r\n\r\n") {
            let length: usize = text[..end]
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse().unwrap())
                })
                .unwrap_or(0);
            let head = bytes.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
            if bytes.len() >= head + length {
                return text;
            }
        }
        if n == 0 {
            return String::from_utf8_lossy(&bytes).to_string();
        }
    }
}

/// A member that never answers holds the call no longer than the batch's
/// one deadline: it has no entry, the other member is counted.
#[tokio::test]
async fn a_member_that_never_answers_ends_at_the_deadline_with_the_others_counted() {
    let (beef, a, t) = bundle::bundle_paying(bundle::anyone_lock());
    let server = slow_arcade(Duration::ZERO, Some(a.clone())).await;
    let arcade = Arcade::new(server.url.clone(), None, None).unwrap();
    let started = std::time::Instant::now();
    let result = arcade
        .post_beef(&beef, std::slice::from_ref(&t))
        .await
        .unwrap();
    let took = started.elapsed();
    assert!(took < Duration::from_secs(8), "took {took:?}");
    assert!(entry(&result, &t).expect("T's entry").is_success());
    assert!(entry(&result, &a).is_none(), "A never answered");
    assert!(result.is_success(), "the summary's acceptance stands");
}

/// A chain of `n` unproven transactions over a proven parent, each spending
/// the one before; the BEEF and the txids, parents first.
fn chain(n: usize) -> (Vec<u8>, Vec<String>) {
    let spending = |source: &str| {
        let mut tx = Transaction::new();
        tx.inputs_mut().push(bundle::input(source, 0));
        tx.outputs_mut().push(TransactionOutput {
            satoshis: Some(4_000),
            locking_script: bundle::anyone_lock(),
            change: false,
        });
        tx
    };
    let parent = spending(&"11".repeat(32));
    let mut beef = Beef::new();
    let bump = beef.merge_bump(MerklePath::from_coinbase_txid(parent.txid(), 800_000));
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    let (mut last, mut txids) = (parent.id(), Vec::new());
    for _ in 0..n {
        let tx = spending(&last);
        beef.merge_raw_tx(tx.to_binary(), None).unwrap();
        last = tx.id();
        txids.push(last.clone());
    }
    (beef.to_binary().unwrap(), txids)
}

/// The reads run a fixed number at once, never one after another and never
/// all together, and every member that answers has its entry, in the
/// batch's order.
#[tokio::test]
async fn the_member_reads_run_a_fixed_number_at_once() {
    let (beef, txids) = chain(20);
    let server = slow_arcade(Duration::from_millis(100), None).await;
    let arcade = Arcade::new(server.url.clone(), None, None).unwrap();
    let result = arcade.post_beef(&beef, &txids[19..]).await.unwrap();
    let named: Vec<String> = result.txid_results.iter().map(|r| r.txid.clone()).collect();
    assert_eq!(named, txids);
    assert_eq!(server.most.load(Ordering::SeqCst), 8);
}

/// A member the broadcast memory already holds this broadcaster's own word
/// for is not read again; the posted transaction always is.
#[tokio::test]
async fn a_member_the_memory_holds_a_word_for_is_not_read_again() {
    for mode in [PostBeefMode::PromiseAll, PostBeefMode::UntilSuccess] {
        let (beef, a, t) = bundle::bundle_paying(bundle::anyone_lock());
        let server = slow_arcade(Duration::ZERO, None).await;
        let mut services = Services::with_options(
            Chain::Main,
            ServicesOptions::mainnet()
                .with_arcade(server.url.clone(), None)
                .without_bananablocks(),
        )
        .unwrap();
        services.set_post_beef_mode(mode);
        let memory = Arc::new(InMemoryBroadcastMemory::new());
        for txid in [&a, &t] {
            memory
                .record_broadcast_status(txid, "ArcadeV2", "accepted")
                .await
                .unwrap();
        }
        services.set_broadcast_memory(memory.clone());
        let results = services
            .post_beef(&beef, std::slice::from_ref(&t))
            .await
            .unwrap();
        assert_eq!(*server.asked.lock().unwrap(), vec![t.clone()], "{mode:?}");
        assert!(entry(&results[0], &t).expect("T's entry").is_success());
        let rows = memory
            .broadcast_records(Some("ArcadeV2"), std::slice::from_ref(&a))
            .await
            .unwrap();
        assert_eq!(rows[0].status, "accepted", "A's word stands");
    }
}
