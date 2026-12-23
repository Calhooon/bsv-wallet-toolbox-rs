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

use bsv_rs::primitives::{hash160, PrivateKey};
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{
    Counterparty, CreateActionArgs, CreateActionOptions, CreateActionOutput, KeyDeriverApi,
    ProtoWallet, Protocol, SecurityLevel, WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet, WalletStorageWriter};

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
    let tx_status = match word {
        Word::Accepting => "ACCEPTED_BY_NETWORK",
        Word::Refusing => "REJECTED",
        Word::Failing => return mock.with_status(500).create_async().await,
    };
    mock.with_status(200)
        .with_header("content-type", "application/json")
        .with_body_from_request(move |req| {
            let txid = req.path().trim_start_matches("/tx/");
            format!(r#"{{"txid":"{txid}","txStatus":"{tx_status}"}}"#).into_bytes()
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
