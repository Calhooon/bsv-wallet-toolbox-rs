//! The unfail task's reopen of a recovered transaction's outputs reads what
//! spent each one. A provider's unspent answer is a word about the chain it
//! sees; a spend the wallet made that is not mined, or not yet seen there,
//! is not in it. An output is reopened only when a provider answers it
//! unspent, its row records no spender, and no transaction the store holds
//! that is not failed spends it by its bytes. In-memory stores, a mock
//! broadcaster and mock chain answers; nothing touches the network.

#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{ChainTracker, Transaction};
use bsv_rs::wallet::{
    CreateActionArgs, CreateActionInput, CreateActionOptions, CreateActionOutput, Outpoint,
    WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{GetBeefResult, UtxoVerdict};
use bsv_wallet_toolbox_rs::storage::PurgeParams;
use bsv_wallet_toolbox_rs::{
    AuthId, BlockHeader, FiatCurrency, GetMerklePathResult, GetRawTxResult,
    GetStatusForTxidsResult, GetUtxoStatusOutputFormat, GetUtxoStatusResult, LockedInputVerdict,
    Monitor, MonitorStorage, NLockTimeInput, PostBeefResult, Result as ToolboxResult, StorageSqlx,
    TxStatusDetail, Wallet, WalletServices, WalletStorageManager, WalletStorageProvider,
    WalletStorageWriter,
};

use common::{other_lock, paying_derived, payment, wallet_on_manager};

const PREFIX: &str = "dW5mYWlsLXByZWZpeA==";
const SUFFIX: &str = "dW5mYWlsLXN1ZmZpeA==";
const RULE: &str = "underReceivedRule";
const A: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const B: &str = "2222222222222222222222222222222222222222222222222222222222222222";

async fn store(sik: &str, identity: &str) -> Arc<StorageSqlx> {
    let s = Arc::new(StorageSqlx::in_memory().await.unwrap());
    s.migrate("unfail-reopen", sik).await.unwrap();
    s.make_available().await.unwrap();
    let (u, _) = s.find_or_insert_user(identity).await.unwrap();
    s.update_user_active_storage(u.user_id, A).await.unwrap();
    s
}

fn pay(satoshis: u64, labels: &[&str]) -> CreateActionArgs {
    CreateActionArgs {
        description: "a payment from the wallet".to_string(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![CreateActionOutput {
            locking_script: other_lock().to_binary(),
            satoshis,
            output_description: "a payment".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: (!labels.is_empty()).then(|| labels.iter().map(|l| l.to_string()).collect()),
        options: Some(CreateActionOptions {
            accept_delayed_broadcast: Some(false),
            randomize_outputs: Some(false),
            ..Default::default()
        }),
    }
}

/// `args` created: the outpoints its transaction spends, or the refusal.
async fn create<S, V>(wallet: &Wallet<S, V>, args: CreateActionArgs) -> Result<Vec<String>, String>
where
    S: WalletStorageProvider + Send + Sync + 'static,
    V: bsv_wallet_toolbox_rs::WalletServices + Send + Sync + 'static,
{
    let created = wallet
        .create_action(args, Some("test.local"))
        .await
        .map_err(|e| e.to_string())?;
    let tx = Transaction::from_binary(&created.tx.expect("the signed transaction")).unwrap();
    Ok(tx
        .inputs()
        .iter()
        .map(|i| format!("{}.{}", i.get_source_txid().unwrap(), i.source_output_index))
        .collect())
}

/// A payment of 9500 to the wallet, internalized.
async fn receive<S, V>(wallet: &Wallet<S, V>, root: &PrivateKey)
where
    S: WalletStorageProvider + Send + Sync + 'static,
    V: bsv_wallet_toolbox_rs::WalletServices + Send + Sync + 'static,
{
    receive_as(wallet, root, PREFIX, SUFFIX).await;
}

/// As [`receive`], under the derivation `prefix` and `suffix`.
async fn receive_as<S, V>(wallet: &Wallet<S, V>, root: &PrivateKey, prefix: &str, suffix: &str)
where
    S: WalletStorageProvider + Send + Sync + 'static,
    V: bsv_wallet_toolbox_rs::WalletServices + Send + Sync + 'static,
{
    let sender = PrivateKey::random().public_key();
    let (tx, _) = paying_derived(root, &sender, prefix, suffix);
    wallet
        .internalize_action(
            bsv_rs::wallet::InternalizeActionArgs {
                tx,
                outputs: vec![payment(0, prefix, suffix, &sender.to_hex())],
                description: "a payment to the wallet".to_string(),
                labels: None,
                seek_permission: None,
            },
            Some("test.local"),
        )
        .await
        .expect("the payment");
}

/// The output row at `outpoint` (`txid.vout`): `spendable spent_by`.
async fn row(s: &StorageSqlx, outpoint: &str) -> String {
    let (txid, vout) = outpoint.split_once('.').unwrap();
    let (spendable, spent_by): (i64, Option<i64>) =
        ::sqlx::query_as("SELECT spendable, spent_by FROM outputs WHERE txid = ? AND vout = ?")
            .bind(txid)
            .bind(vout.parse::<i64>().unwrap())
            .fetch_one(s.pool())
            .await
            .unwrap();
    format!("spendable={spendable} spent_by={spent_by:?}")
}

/// `txid` failed on `s` as a false fail is: the transaction `failed`, its
/// request `invalid` and aged past the canary's backoff.
async fn fail(s: &StorageSqlx, txid: &str) {
    let aged = chrono::Utc::now() - chrono::Duration::hours(2);
    ::sqlx::query("UPDATE transactions SET status = 'failed' WHERE txid = ?")
        .bind(txid)
        .execute(s.writer())
        .await
        .unwrap();
    let raw: Vec<u8> = ::sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(s.pool())
        .await
        .unwrap();
    let moved = ::sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'invalid', attempts = 0, updated_at = ? WHERE txid = ?",
    )
    .bind(aged)
    .bind(txid)
    .execute(s.writer())
    .await
    .unwrap()
    .rows_affected();
    if moved == 0 {
        ::sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, status, attempts, history, notify, notified, raw_tx, created_at, updated_at) \
             VALUES (?, 'invalid', 0, '{}', '{}', 0, ?, ?, ?)",
        )
        .bind(txid)
        .bind(raw)
        .bind(aged)
        .bind(aged)
        .execute(s.writer())
        .await
        .unwrap();
    }
}

/// Services that answer `txid` mined and every output `unspent`, a negative
/// answer a proven spend where `proven`, else a hint.
fn mined(txid: &str, unspent: MockResponse<bool>, proven: bool) -> MockWalletServices {
    MockWalletServices::builder()
        .spends_are_proven(proven)
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            name: "mock".to_string(),
            status: "success".to_string(),
            error: None,
            results: vec![TxStatusDetail {
                txid: txid.to_string(),
                status: "mined".to_string(),
                depth: Some(1),
                ..Default::default()
            }],
        }))
        .is_utxo_response(unspent)
        .post_beef_success()
        .build()
}

/// The unfail task on `s` where the chain answers `txid` mined and every
/// output unspent.
async fn unfail(s: &StorageSqlx, txid: &str) {
    unfail_answering(s, txid, MockResponse::Success(true)).await;
}

/// As [`unfail`], the provider's word on every output `unspent`.
async fn unfail_answering(s: &StorageSqlx, txid: &str, unspent: MockResponse<bool>) {
    unfail_with(s, txid, mined(txid, unspent, false)).await;
}

/// As [`unfail`], the chain answering as `services` do.
async fn unfail_with(s: &StorageSqlx, txid: &str, services: MockWalletServices) {
    WalletStorageProvider::set_services(s, Arc::new(services));
    s.un_fail().await.expect("the unfail task");
    let status: String = ::sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(s.pool())
        .await
        .unwrap();
    assert_eq!(status, "unproven", "the transaction is recovered");
}

async fn wallet_on(root: &PrivateKey, s: &StorageSqlx) -> Wallet<StorageSqlx, MockWalletServices> {
    let services = MockWalletServices::builder().post_beef_success().build();
    Wallet::new(Some(root.clone()), s.clone(), services)
        .await
        .unwrap()
}

/// One store: action one's change spent by action two, posted and taken;
/// action one falsely failed, then recovered by the task. The change records
/// its spender and stays not spendable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_a_later_action_spent_is_not_reopened() {
    let root = PrivateKey::random();
    let s = store(A, &root.public_key().to_hex()).await;
    let wallet = wallet_on(&root, &s).await;
    receive(&wallet, &root).await;
    create(&wallet, pay(1_000, &[RULE])).await.unwrap();
    let two = create(&wallet, pay(1_000, &[])).await.unwrap();
    assert_eq!(two.len(), 1);
    let change = two[0].clone();
    let one_txid = change.split_once('.').unwrap().0.to_string();
    let before = row(&s, &change).await;
    assert!(before.starts_with("spendable=0 spent_by=Some("), "{before}");

    fail(&s, &one_txid).await;
    unfail(&s, &one_txid).await;
    let after = row(&s, &change).await;
    println!("WITNESS one store: action one's change {change}: before {before}, after the unfail {after}");
    assert_eq!(after, before);
}

/// Two stores under a manager: on A action one's change is spent by action
/// two; the push and the switch to B, where the change is not spendable with
/// no spender and action two's row and bytes are held; action one falsely
/// failed on B, then recovered by the task. The change stays not spendable
/// on B, and an action needing its value is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_the_other_store_spent_is_not_reopened_after_a_switch() {
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    let a = store(A, &identity).await;
    let b = store(B, &identity).await;
    let manager = WalletStorageManager::new(
        identity.clone(),
        Some(a.clone() as Arc<dyn MonitorStorage>),
        Some(vec![b.clone() as Arc<dyn MonitorStorage>]),
    );
    manager.make_available().await.unwrap();
    let services = MockWalletServices::builder().post_beef_success().build();
    let wallet = wallet_on_manager(&root, manager, services).await;
    receive(&wallet, &root).await;
    create(&wallet, pay(1_000, &[RULE])).await.unwrap();
    let two = create(&wallet, pay(1_000, &[])).await.unwrap();
    let change = two[0].clone();
    let one_txid = change.split_once('.').unwrap().0.to_string();

    wallet.storage().update_backups().await.expect("the push");
    wallet.storage().set_active(B).await.expect("the switch");
    // The host opened again: its manager reads the rows the switch wrote.
    drop(wallet);
    let manager = WalletStorageManager::new(
        identity.clone(),
        Some(a.clone() as Arc<dyn MonitorStorage>),
        Some(vec![b.clone() as Arc<dyn MonitorStorage>]),
    );
    manager.make_available().await.unwrap();
    assert_eq!(manager.get_active_store().await.unwrap(), B);
    let services = MockWalletServices::builder().post_beef_success().build();
    let wallet = wallet_on_manager(&root, manager, services).await;
    // A peer that sends no spender (0.13.10, the reference) leaves the coin
    // on B not spendable with none recorded.
    ::sqlx::query("UPDATE outputs SET spent_by = NULL WHERE spendable = 0")
        .execute(b.writer())
        .await
        .unwrap();
    let on_b = row(&b, &change).await;
    assert_eq!(on_b, "spendable=0 spent_by=None");

    fail(&b, &one_txid).await;
    unfail(&b, &one_txid).await;
    let after = row(&b, &change).await;
    let taken = create(&wallet, pay(8_000, &[])).await;
    println!(
        "WITNESS two stores: action one's change {change} on B: after the switch {on_b}, \
         after the unfail {after}; an action of 8000 on B: {taken:?}"
    );
    assert_eq!(after, "spendable=0 spent_by=None");
    assert!(
        taken
            .as_ref()
            .is_err_and(|e| e.contains("Insufficient funds")),
        "{taken:?}"
    );
}

/// One store: action one's change, which nothing spends, not spendable as a
/// fail leaves it; action one recovered by the task: the change is reopened.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_nothing_spends_is_reopened() {
    let root = PrivateKey::random();
    let s = store(A, &root.public_key().to_hex()).await;
    let wallet = wallet_on(&root, &s).await;
    receive(&wallet, &root).await;
    let one = create(&wallet, pay(1_000, &[RULE])).await.unwrap();
    let received_txid = one[0].split_once('.').unwrap().0.to_string();
    let one_txid: String = ::sqlx::query_scalar(
        "SELECT txid FROM transactions WHERE txid IS NOT NULL AND txid != ? ORDER BY transaction_id DESC LIMIT 1",
    )
    .bind(&received_txid)
    .fetch_one(s.pool())
    .await
    .unwrap();
    let change = format!("{one_txid}.1");
    assert_eq!(row(&s, &change).await, "spendable=1 spent_by=None");
    ::sqlx::query("UPDATE outputs SET spendable = 0 WHERE txid = ?")
        .bind(&one_txid)
        .execute(s.writer())
        .await
        .unwrap();

    fail(&s, &one_txid).await;
    unfail(&s, &one_txid).await;
    let after = row(&s, &change).await;
    println!("WITNESS nothing spends {change}: after the unfail {after}");
    assert_eq!(after, "spendable=1 spent_by=None");
}

/// Action one of `root`'s wallet on `s`, funded by a received coin: its
/// change outpoint, after the fixture holds every output of it not
/// spendable (as the failure left them).
async fn change_held_not_spendable(
    wallet: &Wallet<StorageSqlx, MockWalletServices>,
    root: &PrivateKey,
    s: &StorageSqlx,
) -> (String, String) {
    receive(wallet, root).await;
    let one = create(wallet, pay(1_000, &[RULE])).await.unwrap();
    let received_txid = one[0].split_once('.').unwrap().0.to_string();
    let one_txid: String = ::sqlx::query_scalar(
        "SELECT txid FROM transactions WHERE txid IS NOT NULL AND txid != ? ORDER BY transaction_id DESC LIMIT 1",
    )
    .bind(&received_txid)
    .fetch_one(s.pool())
    .await
    .unwrap();
    let change = format!("{one_txid}.1");
    ::sqlx::query("UPDATE outputs SET spendable = 0 WHERE txid = ?")
        .bind(&one_txid)
        .execute(s.writer())
        .await
        .unwrap();
    (one_txid, change)
}

/// The records of outputs the unfail task withheld for an unread row.
async fn withheld(s: &StorageSqlx) -> Vec<String> {
    ::sqlx::query_scalar("SELECT details FROM monitor_events WHERE event = 'outputWithheld'")
        .fetch_all(s.pool())
        .await
        .unwrap()
}

/// A sync from another store has the output `id` await a spender.
async fn awaits_a_spender(s: &StorageSqlx, id: i64) {
    let map = format!(
        r#"{{"awaitedSpender":{{"entityName":"awaitedSpender","idMap":{{"{id}":7}},"count":0}}}}"#
    );
    ::sqlx::query("INSERT INTO sync_states (user_id,storage_identity_key,storage_name,status,init,ref_num,sync_map) VALUES (1,?,'peer','unknown',0,'ref',?)")
        .bind(B)
        .bind(map)
        .execute(s.writer())
        .await
        .unwrap();
}

/// A coin a sync closed whose spender has not come is not reopened while it
/// waits, a provider answering it unspent; it is tried again at each pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_that_awaits_its_synced_spender_is_not_reopened() {
    let root = PrivateKey::random();
    let s = store(A, &root.public_key().to_hex()).await;
    let wallet = wallet_on(&root, &s).await;
    let (one_txid, change) = change_held_not_spendable(&wallet, &root, &s).await;
    let id: i64 = ::sqlx::query_scalar("SELECT output_id FROM outputs WHERE txid = ? AND vout = 1")
        .bind(&one_txid)
        .fetch_one(s.pool())
        .await
        .unwrap();
    awaits_a_spender(&s, id).await;

    fail(&s, &one_txid).await;
    unfail(&s, &one_txid).await;
    assert_eq!(row(&s, &change).await, "spendable=0 spent_by=None");
    let waits = |events: Vec<String>| events.iter().any(|e| e.contains(&one_txid));
    assert!(waits(withheld(&s).await), "tried again at the next pass");

    ::sqlx::query("UPDATE sync_states SET sync_map = '{}'")
        .execute(s.writer())
        .await
        .unwrap();
    unfail(&s, &one_txid).await;
    assert_eq!(row(&s, &change).await, "spendable=1 spent_by=None");
}

/// One store, two users: X's action created and not signed (an `unsigned`
/// row with no bytes, named as the spender of X's coin) is held while Y's
/// transaction is unfailed. Y's output nothing spends is reopened.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_is_reopened_while_an_unsigned_action_is_held() {
    let y_root = PrivateKey::random();
    let s = store(A, &y_root.public_key().to_hex()).await;
    let y = wallet_on(&y_root, &s).await;
    let (one_txid, change) = change_held_not_spendable(&y, &y_root, &s).await;

    let x_root = PrivateKey::random();
    let x = wallet_on(&x_root, &s).await;
    receive(&x, &x_root).await;
    let mut unsigned = pay(1_000, &[RULE]);
    unsigned.options.as_mut().unwrap().sign_and_process = Some(false);
    let held = x.create_action(unsigned, Some("test.local")).await.unwrap();
    assert!(held.signable_transaction.is_some());
    let unsigned_rows: Vec<(String, Option<Vec<u8>>)> =
        ::sqlx::query_as("SELECT status, raw_tx FROM transactions WHERE status = 'unsigned'")
            .fetch_all(s.pool())
            .await
            .unwrap();
    assert_eq!(unsigned_rows.len(), 1);
    assert_eq!(unsigned_rows[0].1, None);

    fail(&s, &one_txid).await;
    unfail(&s, &one_txid).await;
    let after = row(&s, &change).await;
    println!("WITNESS an unsigned action held: {change} after the unfail {after}");
    assert_eq!(after, "spendable=1 spent_by=None");
    assert!(withheld(&s).await.is_empty());
}

/// A row with no bytes, neither failed nor completed, that no output names
/// as its spender (as a sync brings one) is held while a transaction is
/// unfailed: its output is withheld and recorded. A later pass, the row
/// still unread: still withheld. Once the row has bytes that do not spend
/// the output, or is failed, the next pass reopens it and drops the record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_withheld_for_an_unread_row_is_tried_again() {
    for resolution in ["bytes", "failed"] {
        let root = PrivateKey::random();
        let s = store(A, &root.public_key().to_hex()).await;
        let wallet = wallet_on(&root, &s).await;
        let (one_txid, change) = change_held_not_spendable(&wallet, &root, &s).await;
        let user_id: i64 = ::sqlx::query_scalar("SELECT user_id FROM users LIMIT 1")
            .fetch_one(s.pool())
            .await
            .unwrap();
        let unread_txid = "ab".repeat(32);
        let now = chrono::Utc::now();
        ::sqlx::query(
            "INSERT INTO transactions (user_id, txid, status, reference, description, satoshis, \
             version, lock_time, is_outgoing, created_at, updated_at) \
             VALUES (?, ?, 'unproven', 'a-synced-row', 'a synced row', 0, 1, 0, 1, ?, ?)",
        )
        .bind(user_id)
        .bind(&unread_txid)
        .bind(now)
        .bind(now)
        .execute(s.writer())
        .await
        .unwrap();

        fail(&s, &one_txid).await;
        unfail(&s, &one_txid).await;
        let pass_one = row(&s, &change).await;
        let recorded = withheld(&s).await;
        unfail(&s, &one_txid).await;
        let second = row(&s, &change).await;
        let still = withheld(&s).await;

        if resolution == "bytes" {
            let mut other = Transaction::new();
            let mut input = bsv_rs::transaction::TransactionInput::new(
                bsv_rs::Txid::from_hex(&"33".repeat(32)).unwrap(),
                0,
            );
            input.unlocking_script = Some(bsv_rs::script::UnlockingScript::from_hex("00").unwrap());
            other.inputs_mut().push(input);
            other
                .outputs_mut()
                .push(bsv_rs::transaction::TransactionOutput {
                    satoshis: Some(1),
                    locking_script: other_lock(),
                    change: false,
                });
            ::sqlx::query("UPDATE transactions SET raw_tx = ? WHERE txid = ?")
                .bind(other.to_binary())
                .bind(&unread_txid)
                .execute(s.writer())
                .await
                .unwrap();
        } else {
            ::sqlx::query("UPDATE transactions SET status = 'failed' WHERE txid = ?")
                .bind(&unread_txid)
                .execute(s.writer())
                .await
                .unwrap();
        }
        unfail(&s, &one_txid).await;
        let third = row(&s, &change).await;
        let left = withheld(&s).await;
        println!(
            "WITNESS unread row, then {resolution}: {change} pass one {pass_one} {recorded:?}; \
             pass two {second} {still:?}; pass three {third} {left:?}"
        );
        assert_eq!(pass_one, "spendable=0 spent_by=None");
        // Both outputs of action one: the payment and the change.
        assert_eq!(recorded.len(), 2, "{recorded:?}");
        assert!(
            recorded.iter().any(|r| r.ends_with(&format!(" {change}"))),
            "{recorded:?}"
        );
        assert_eq!(second, "spendable=0 spent_by=None");
        assert_eq!(still, recorded);
        assert_eq!(third, "spendable=1 spent_by=None");
        assert!(left.is_empty(), "{left:?}");
    }
}

/// The transaction failed with its inputs released, its own outputs closed
/// and no spender on any row; the network holds it. In the task's write its
/// own outputs stay closed: each opens only on a provider's unspent word,
/// and a proven spend, a hint or no answer opens none. The records of the
/// two outputs go on an unspent word or a proven spend, and stay on a hint
/// or no answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_no_provider_answers_unspent_is_not_opened() {
    let (open, closed) = ("spendable=1 spent_by=None", "spendable=0 spent_by=None");
    let no_answer = MockResponse::Error(MockErrorKind::ServiceError, "no answer".to_string());
    for (word, proven, expected, records) in [
        (MockResponse::Success(true), false, open, 0),
        (MockResponse::Success(false), true, closed, 0),
        (MockResponse::Success(false), false, closed, 2),
        (no_answer, false, closed, 2),
    ] {
        let root = PrivateKey::random();
        let s = store(A, &root.public_key().to_hex()).await;
        let wallet = wallet_on(&root, &s).await;
        let (one_txid, change) = change_held_not_spendable(&wallet, &root, &s).await;
        ::sqlx::query(
            "UPDATE outputs SET spendable = 1, spent_by = NULL WHERE spent_by = \
             (SELECT transaction_id FROM transactions WHERE txid = ?)",
        )
        .bind(&one_txid)
        .execute(s.writer())
        .await
        .unwrap();

        fail(&s, &one_txid).await;
        let services = mined(&one_txid, word.clone(), proven);
        unfail_with(&s, &one_txid, services).await;
        assert_eq!(row(&s, &change).await, expected, "{word:?} {proven}");
        assert_eq!(withheld(&s).await.len(), records, "{word:?} {proven}");
    }
}

/// An output withheld for an unread row keeps its record through both
/// purges whatever its age, another event as old deleted; a later pass
/// answered no unspent word renews it, one answered unspent opens the
/// output and drops it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_withheld_record_outlives_the_purges_and_a_pass_with_no_unspent_word() {
    let root = PrivateKey::random();
    let s = store(A, &root.public_key().to_hex()).await;
    let wallet = wallet_on(&root, &s).await;
    let (one_txid, change) = change_held_not_spendable(&wallet, &root, &s).await;
    let (user_id, identity): (i64, String) =
        ::sqlx::query_as("SELECT user_id, identity_key FROM users LIMIT 1")
            .fetch_one(s.pool())
            .await
            .unwrap();
    let unread: i64 = ::sqlx::query_scalar(
        "INSERT INTO transactions (user_id, txid, status, reference, description, satoshis, \
         version, lock_time, is_outgoing) \
         VALUES (?, ?, 'unproven', 'a-synced-row', 'a synced row', 0, 1, 0, 1) \
         RETURNING transaction_id",
    )
    .bind(user_id)
    .bind("ab".repeat(32))
    .fetch_one(s.writer())
    .await
    .unwrap();
    fail(&s, &one_txid).await;
    unfail(&s, &one_txid).await;
    let recorded = withheld(&s).await;
    assert_eq!(recorded.len(), 2, "{recorded:?}");

    for sql in [
        "INSERT INTO monitor_events (event, details) VALUES ('anOldEvent', '')",
        "UPDATE monitor_events SET created_at = datetime('now', '-400 days')",
    ] {
        ::sqlx::query(sql).execute(s.writer()).await.unwrap();
    }
    WalletStorageWriter::purge_data(
        &*s,
        &AuthId::with_user_id(identity, user_id),
        PurgeParams {
            max_age_days: 0,
            purge_completed: false,
            purge_failed: true,
        },
    )
    .await
    .expect("the purge");
    let old: i64 =
        ::sqlx::query_scalar("SELECT COUNT(*) FROM monitor_events WHERE event = 'anOldEvent'")
            .fetch_one(s.pool())
            .await
            .unwrap();
    assert_eq!(old, 0, "the purge deleted the old events");
    s.cleanup_monitor_events(std::time::Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(withheld(&s).await, recorded);

    ::sqlx::query("UPDATE transactions SET status = 'failed' WHERE transaction_id = ?")
        .bind(unread)
        .execute(s.writer())
        .await
        .unwrap();
    unfail_answering(&s, &one_txid, MockResponse::Success(false)).await;
    assert_eq!(row(&s, &change).await, "spendable=0 spent_by=None");
    assert_eq!(withheld(&s).await, recorded);
    unfail(&s, &one_txid).await;
    assert_eq!(row(&s, &change).await, "spendable=1 spent_by=None");
    assert!(withheld(&s).await.is_empty());
}

/// The late row: an unsigned `returnTXIDOnly` action A takes the outpoint O
/// of a transaction T as an input from outside the store (the user holds no
/// row of O) and a coin of the store; the user's row of O is written after A
/// (T internalized). T failed and recovered by the unfail task, a provider
/// answering O unspent: A is counted as a row that could hide a spender of
/// O, so O is withheld (one record) and a later action that needs two
/// coins does not take it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_own_row_made_before_the_outputs_row_withholds_it_at_the_unfail_reopen() {
    let root = PrivateKey::random();
    let store = store(A, &root.public_key().to_hex()).await;
    let wallet = wallet_on(&root, &store).await;
    receive(&wallet, &root).await;
    receive_as(&wallet, &root, "cHJlZml4QQ==", "c3VmZml4QQ==").await;
    ::sqlx::query(
        "UPDATE output_baskets SET number_of_desired_utxos = 1, minimum_desired_utxo_value = 1000",
    )
    .execute(store.writer())
    .await
    .unwrap();
    let sender = PrivateKey::random().public_key();
    let (prefix, suffix) = ("cHJlZml4Wg==", "c3VmZml4Wg==");
    let (t_beef, t_txid) = paying_derived(&root, &sender, prefix, suffix);
    let mut a = pay(12_000, &[RULE]);
    a.input_beef = Some(t_beef.clone());
    a.inputs = Some(vec![CreateActionInput {
        outpoint: Outpoint {
            txid: bsv_rs::Txid::from_hex(&t_txid).unwrap(),
            vout: 0,
        },
        input_description: "an outside input".to_string(),
        unlocking_script: None,
        unlocking_script_length: Some(108),
        sequence_number: None,
    }]);
    {
        let options = a.options.as_mut().unwrap();
        options.sign_and_process = Some(false);
        options.return_txid_only = Some(true);
    }
    let made = wallet
        .create_action(a, Some("test.local"))
        .await
        .map(|c| c.signable_transaction.is_some())
        .map_err(|e| e.to_string());
    assert_eq!(made, Ok(true));
    let named: i64 = ::sqlx::query_scalar(
        "SELECT COUNT(*) FROM outputs o JOIN transactions t ON t.transaction_id = o.spent_by \
         WHERE t.status = 'unsigned'",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(named, 1, "A took a coin of the store");
    wallet
        .internalize_action(
            bsv_rs::wallet::InternalizeActionArgs {
                tx: t_beef,
                outputs: vec![payment(0, prefix, suffix, &sender.to_hex())],
                description: "a payment to the wallet".to_string(),
                labels: None,
                seek_permission: None,
            },
            Some("test.local"),
        )
        .await
        .expect("T internalized");

    // T failed: its request `invalid` two hours back, O not spendable.
    for sql in [
        "UPDATE transactions SET status = 'failed' WHERE txid = ?",
        "UPDATE outputs SET spendable = 0 WHERE txid = ?",
        "INSERT OR IGNORE INTO proven_tx_reqs (txid, status, raw_tx) \
         SELECT txid, 'invalid', COALESCE(raw_tx, X'00') FROM transactions WHERE txid = ?",
        "UPDATE proven_tx_reqs SET status = 'invalid', attempts = 0, \
         updated_at = datetime('now', '-2 hours') WHERE txid = ?",
    ] {
        ::sqlx::query(sql)
            .bind(&t_txid)
            .execute(store.writer())
            .await
            .unwrap();
    }
    let services = MockWalletServices::builder()
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            name: "mock".to_string(),
            status: "success".to_string(),
            error: None,
            results: vec![TxStatusDetail::new(&t_txid, "known", Some(0))],
        }))
        .is_utxo_response(MockResponse::Success(true))
        .post_beef_success()
        .build();
    WalletStorageProvider::set_services(&*store, Arc::new(services));
    store.un_fail().await.expect("the unfail task");

    let (status, spendable): (String, i64) = ::sqlx::query_as(
        "SELECT t.status, o.spendable FROM outputs o \
         JOIN transactions t ON t.transaction_id = o.transaction_id \
         WHERE o.txid = ? AND o.vout = 0",
    )
    .bind(&t_txid)
    .fetch_one(store.pool())
    .await
    .unwrap();
    let records = withheld(&store).await;
    let later = create(&wallet, pay(9_600, &[RULE])).await;
    println!(
        "STEP late row: T {status}, O spendable={spendable}, records {records:?}, \
         later action {later:?}"
    );
    assert_ne!(status, "failed", "T recovered");
    assert_eq!(spendable, 0, "O withheld while A could spend it");
    assert_eq!(records.len(), 1, "{records:?}");
    match &later {
        Ok(spends) => assert!(!spends.contains(&format!("{t_txid}.0")), "{spends:?}"),
        Err(e) => assert!(e.contains("Insufficient funds"), "{e}"),
    }
}

/// What happens while the task asks a provider of its first output, after
/// the recovery's write.
enum WhileAsked {
    /// Another connection takes the write lock of the file and keeps it in
    /// `held` until the test lets it go.
    TheFileIsLocked {
        path: String,
        held: tokio::sync::Mutex<Option<::sqlx::SqliteConnection>>,
    },
    /// The answer never comes: `asked` is told, and the call waits for good.
    NoAnswerComes { asked: tokio::sync::Notify },
    /// The answer waits: `asked` is told, and the call goes on at `go`.
    HeldUntil {
        asked: tokio::sync::Notify,
        go: tokio::sync::Notify,
    },
    /// The store is written: `sql` runs on it.
    TheStoreMoves { store: StorageSqlx, sql: String },
    /// Nothing: the hour of each ask is kept.
    Kept(std::sync::Mutex<Vec<std::time::Instant>>),
}

/// `inner`'s answers, with [`WhileAsked`] at an ask about an output.
struct Interrupted {
    inner: MockWalletServices,
    while_asked: WhileAsked,
}

#[async_trait::async_trait]
impl WalletServices for Interrupted {
    async fn is_utxo(&self, txid: &str, vout: u32, script: &[u8]) -> UtxoVerdict {
        match &self.while_asked {
            WhileAsked::TheFileIsLocked { path, held } => {
                use ::sqlx::Connection;
                let mut held = held.lock().await;
                if held.is_none() {
                    let mut other = ::sqlx::SqliteConnection::connect(&format!("sqlite:{path}"))
                        .await
                        .unwrap();
                    ::sqlx::query("BEGIN IMMEDIATE")
                        .execute(&mut other)
                        .await
                        .unwrap();
                    *held = Some(other);
                }
            }
            WhileAsked::NoAnswerComes { asked } => {
                asked.notify_one();
                std::future::pending::<()>().await;
            }
            WhileAsked::HeldUntil { asked, go } => {
                asked.notify_one();
                go.notified().await;
            }
            WhileAsked::TheStoreMoves { store, sql } => run(store, sql).await,
            WhileAsked::Kept(asks) => asks.lock().unwrap().push(std::time::Instant::now()),
        }
        self.inner.is_utxo(txid, vout, script).await
    }
    async fn get_chain_tracker(&self) -> ToolboxResult<&dyn ChainTracker> {
        self.inner.get_chain_tracker().await
    }
    async fn get_height(&self) -> ToolboxResult<u32> {
        self.inner.get_height().await
    }
    async fn get_header_for_height(&self, height: u32) -> ToolboxResult<Vec<u8>> {
        self.inner.get_header_for_height(height).await
    }
    async fn hash_to_header(&self, hash: &str) -> ToolboxResult<BlockHeader> {
        self.inner.hash_to_header(hash).await
    }
    async fn get_raw_tx(&self, txid: &str, use_next: bool) -> ToolboxResult<GetRawTxResult> {
        self.inner.get_raw_tx(txid, use_next).await
    }
    async fn get_merkle_path(
        &self,
        txid: &str,
        use_next: bool,
    ) -> ToolboxResult<GetMerklePathResult> {
        self.inner.get_merkle_path(txid, use_next).await
    }
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> ToolboxResult<Vec<PostBeefResult>> {
        self.inner.post_beef(beef, txids).await
    }
    async fn get_utxo_status(
        &self,
        output: &str,
        format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
        use_next: bool,
    ) -> ToolboxResult<GetUtxoStatusResult> {
        self.inner
            .get_utxo_status(output, format, outpoint, use_next)
            .await
    }
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        use_next: bool,
    ) -> ToolboxResult<GetStatusForTxidsResult> {
        self.inner.get_status_for_txids(txids, use_next).await
    }
    async fn get_bsv_exchange_rate(&self) -> ToolboxResult<f64> {
        self.inner.get_bsv_exchange_rate().await
    }
    async fn get_fiat_exchange_rate(
        &self,
        currency: FiatCurrency,
        base: Option<FiatCurrency>,
    ) -> ToolboxResult<f64> {
        self.inner.get_fiat_exchange_rate(currency, base).await
    }
    fn hash_output_script(&self, script: &[u8]) -> String {
        self.inner.hash_output_script(script)
    }
    async fn n_lock_time_is_final(&self, n_lock_time: u32) -> ToolboxResult<bool> {
        self.inner.n_lock_time_is_final(n_lock_time).await
    }
    async fn n_lock_time_is_final_for_tx(&self, input: NLockTimeInput) -> ToolboxResult<bool> {
        self.inner.n_lock_time_is_final_for_tx(input).await
    }
    async fn get_beef(&self, txid: &str, known: &[String]) -> ToolboxResult<GetBeefResult> {
        self.inner.get_beef(txid, known).await
    }
}

/// Action one failed with its outputs closed and its inputs released, on a
/// store in a file: `(store, action one's txid, its change, the folder)`.
async fn failed_action_in_a_file() -> (Arc<StorageSqlx>, String, String, tempfile::TempDir) {
    let root = PrivateKey::random();
    let dir = tempfile::tempdir().unwrap();
    let s = Arc::new(StorageSqlx::open(&file_in(&dir)).await.unwrap());
    s.migrate("unfail-reopen", A).await.unwrap();
    s.make_available().await.unwrap();
    s.find_or_insert_user(&root.public_key().to_hex())
        .await
        .unwrap();
    let wallet = wallet_on(&root, &s).await;
    let (one_txid, change) = change_held_not_spendable(&wallet, &root, &s).await;
    ::sqlx::query(
        "UPDATE outputs SET spendable = 1, spent_by = NULL WHERE spent_by = \
         (SELECT transaction_id FROM transactions WHERE txid = ?)",
    )
    .bind(&one_txid)
    .execute(s.writer())
    .await
    .unwrap();
    fail(&s, &one_txid).await;
    (s, one_txid, change, dir)
}

fn file_in(dir: &tempfile::TempDir) -> String {
    dir.path().join("wallet.db").to_str().unwrap().to_string()
}

/// After a pass that recovered `one_txid` and opened nothing: the change is
/// closed with both outputs of the action recorded; the next pass, answered
/// unspent, opens it and drops the records.
async fn withheld_then_opened(s: &StorageSqlx, one_txid: &str, change: &str) {
    let status: String = ::sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(one_txid)
        .fetch_one(s.pool())
        .await
        .unwrap();
    assert_eq!(status, "unproven", "the first pass recovered it");
    let first = row(s, change).await;
    let recorded = withheld(s).await;
    unfail(s, one_txid).await;
    let second = row(s, change).await;
    let left = withheld(s).await;
    println!("WITNESS {change}: pass one {first} {recorded:?}; pass two {second} {left:?}");
    assert_eq!(first, "spendable=0 spent_by=None");
    assert_eq!(second, "spendable=1 spent_by=None");
    assert_eq!(recorded.len(), 2, "{recorded:?}");
    assert!(left.is_empty(), "{left:?}");
}

/// A provider answers unspent while another connection holds the write
/// lock: the opening answers busy, and the next pass opens the output.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_whose_opening_met_a_busy_store_is_opened_by_the_next_pass() {
    let (s, one_txid, change, dir) = failed_action_in_a_file().await;
    let services = Arc::new(Interrupted {
        inner: mined(&one_txid, MockResponse::Success(true), false),
        while_asked: WhileAsked::TheFileIsLocked {
            path: file_in(&dir),
            held: Default::default(),
        },
    });
    WalletStorageProvider::set_services(&*s, services.clone());
    let pass = s.un_fail().await.map_err(|e| e.to_string());
    assert!(
        pass.as_ref().is_err_and(|e| e.contains("Store busy")),
        "{pass:?}"
    );
    let WhileAsked::TheFileIsLocked { held, .. } = &services.while_asked else {
        unreachable!()
    };
    let mut other = held.lock().await.take().expect("the lock was held");
    ::sqlx::query("ROLLBACK").execute(&mut other).await.unwrap();
    withheld_then_opened(&s, &one_txid, &change).await;
}

/// No provider answers in the pass that recovers the transaction: the next
/// pass that is answered unspent opens the output.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_no_provider_answered_for_is_opened_by_a_later_pass() {
    let (s, one_txid, change, _dir) = failed_action_in_a_file().await;
    let down = MockResponse::Error(MockErrorKind::ServiceError, "no answer".to_string());
    unfail_answering(&s, &one_txid, down).await;
    withheld_then_opened(&s, &one_txid, &change).await;
}

/// The task is dropped after the recovery's write, before any output is
/// opened, as a process that stops there: a pass over the file opened again
/// opens the output.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_the_task_stopped_before_opening_is_opened_by_a_fresh_pass() {
    let (s, one_txid, change, dir) = failed_action_in_a_file().await;
    let services = Arc::new(Interrupted {
        inner: mined(&one_txid, MockResponse::Success(true), false),
        while_asked: WhileAsked::NoAnswerComes {
            asked: Default::default(),
        },
    });
    WalletStorageProvider::set_services(&*s, services.clone());
    let WhileAsked::NoAnswerComes { asked } = &services.while_asked else {
        unreachable!()
    };
    tokio::select! {
        done = s.un_fail() => panic!("the pass ended: {done:?}"),
        _ = asked.notified() => {}
    }
    drop(s);
    let s = StorageSqlx::open(&file_in(&dir)).await.unwrap();
    s.make_available().await.unwrap();
    withheld_then_opened(&s, &one_txid, &change).await;
}

async fn run(s: &StorageSqlx, sql: &str) {
    ::sqlx::query(::sqlx::AssertSqlSafe(sql.to_string()))
        .execute(s.writer())
        .await
        .unwrap();
}

/// Services that hold no transaction of the wallet's and answer every
/// output unspent.
fn nothing_known() -> MockWalletServices {
    MockWalletServices::builder()
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            name: "mock".to_string(),
            status: "success".to_string(),
            error: None,
            results: vec![],
        }))
        .is_utxo_response(MockResponse::Success(true))
        .post_beef_success()
        .build()
}

/// A wallet whose action one failed with its input still marked spent by it,
/// as a retire leaves it, and no request: `(store, the coin it holds, action
/// one's txid)`.
async fn a_failed_action_holds_its_input() -> (Arc<StorageSqlx>, String, String) {
    let root = PrivateKey::random();
    let s = store(A, &root.public_key().to_hex()).await;
    let wallet = wallet_on(&root, &s).await;
    receive(&wallet, &root).await;
    let coin = create(&wallet, pay(1_000, &[RULE])).await.unwrap()[0].clone();
    let one: String = ::sqlx::query_scalar(
        "SELECT t.txid FROM transactions t JOIN outputs o ON o.spent_by = t.transaction_id",
    )
    .fetch_one(s.pool())
    .await
    .unwrap();
    for sql in [
        format!("UPDATE transactions SET status = 'failed' WHERE txid = '{one}'"),
        format!("UPDATE outputs SET spendable = 0 WHERE txid = '{one}'"),
        format!("DELETE FROM proven_tx_reqs WHERE txid = '{one}'"),
    ] {
        run(&s, &sql).await;
    }
    assert!(row(&s, &coin)
        .await
        .starts_with("spendable=0 spent_by=Some("));
    (s, coin, one)
}

/// A transaction of the wallet's user, `status`, whose bytes spend
/// `outpoint`; no output row names it as the spender. Its txid.
async fn a_spender_by_bytes(s: &StorageSqlx, outpoint: &str, status: &str) -> String {
    let (txid, vout) = outpoint.split_once('.').unwrap();
    let mut tx = Transaction::new();
    let mut input = bsv_rs::transaction::TransactionInput::new(
        bsv_rs::Txid::from_hex(txid).unwrap(),
        vout.parse().unwrap(),
    );
    input.unlocking_script = Some(bsv_rs::script::UnlockingScript::from_hex("00").unwrap());
    tx.inputs_mut().push(input);
    tx.outputs_mut()
        .push(bsv_rs::transaction::TransactionOutput {
            satoshis: Some(1),
            locking_script: other_lock(),
            change: false,
        });
    let spender = tx.id().to_string();
    let now = chrono::Utc::now();
    ::sqlx::query(
        "INSERT INTO transactions (user_id, txid, status, reference, description, satoshis, \
         version, lock_time, is_outgoing, raw_tx, created_at, updated_at) \
         VALUES ((SELECT MIN(user_id) FROM users), ?, ?, 'by-bytes', 'a spender', 0, 1, 0, 1, ?, ?, ?)",
    )
    .bind(&spender)
    .bind(status)
    .bind(tx.to_binary())
    .bind(now)
    .bind(now)
    .execute(s.writer())
    .await
    .unwrap();
    spender
}

/// A host that runs the `Monitor` and nothing else: the input a failed
/// action still holds comes back on the chain's word, in one pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_monitor_pass_returns_an_input_a_failed_action_holds() {
    let (s, coin, _) = a_failed_action_holds_its_input().await;
    let monitor = Monitor::new(s.clone(), Arc::new(nothing_known()));
    let results = monitor.run_once().await.expect("the pass");
    for (task, result) in &results {
        assert!(result.errors.is_empty(), "{task}: {:?}", result.errors);
    }
    assert_eq!(row(&s, &coin).await, "spendable=1 spent_by=None");
    assert_eq!(s.locked_inputs_pending().await.unwrap(), 0);
}

/// The Monitor's passes keep the re-check's back-off: an input no provider
/// answers for is asked about once, not again by a pass before it is due,
/// and a host's own call between passes still returns it once due.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_monitor_pass_keeps_the_back_off_of_an_input_not_answered_for() {
    let (s, coin, _) = a_failed_action_holds_its_input().await;
    let down = MockResponse::Error(MockErrorKind::ServiceError, "no answer".to_string());
    let services = Arc::new(mined(A, down, false));
    let monitor = Monitor::new(s.clone(), services.clone());
    monitor.run_once().await.expect("the first pass");
    monitor.run_once().await.expect("the second pass");
    assert_eq!(services.call_count("is_utxo"), 1);
    assert!(row(&s, &coin)
        .await
        .starts_with("spendable=0 spent_by=Some("));

    run(
        &s,
        "UPDATE locked_input_checks SET next_check_at = datetime('now', '-1 minute')",
    )
    .await;
    let report = s
        .recheck_locked_inputs(&nothing_known(), 20, true)
        .await
        .unwrap();
    assert_eq!(report.restored, 1);
    assert_eq!(row(&s, &coin).await, "spendable=1 spent_by=None");
}

/// A coin two transactions of the wallet spend: its row names the failed one,
/// and the other, not failed, spends it by its bytes. A provider answers it
/// unspent: the re-check, a dry run too, leaves it closed and keeps it on the
/// back-off; once the other fails too, it comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_recheck_leaves_an_input_another_held_transaction_spends() {
    let (s, coin, _) = a_failed_action_holds_its_input().await;
    let before = row(&s, &coin).await;
    let other = a_spender_by_bytes(&s, &coin, "unproven").await;
    let services = nothing_known();
    for execute in [false, true] {
        let report = s
            .recheck_locked_inputs(&services, 20, execute)
            .await
            .unwrap();
        assert_eq!(row(&s, &coin).await, before);
        assert_eq!((report.due, report.restored, report.unknown), (1, 0, 1));
        assert_eq!(report.checks[0].verdict, LockedInputVerdict::Unknown);
    }
    assert_eq!(s.locked_inputs_pending().await.unwrap(), 1);

    for sql in [
        format!("UPDATE transactions SET status = 'failed' WHERE txid = '{other}'"),
        "UPDATE locked_input_checks SET next_check_at = datetime('now', '-1 minute')".to_string(),
    ] {
        run(&s, &sql).await;
    }
    let report = s.recheck_locked_inputs(&services, 20, true).await.unwrap();
    assert_eq!(report.restored, 1);
    assert_eq!(row(&s, &coin).await, "spendable=1 spent_by=None");
}

/// A coin a failed action holds that also awaits a synced spender: a provider
/// answers it unspent, and the dry run says what the real run does, that it
/// stays closed, on the back-off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_dry_run_reports_a_coin_that_awaits_its_spender_as_the_real_run_does() {
    let (s, coin, _) = a_failed_action_holds_its_input().await;
    let before = row(&s, &coin).await;
    let (txid, vout) = coin.split_once('.').unwrap();
    let id: i64 = ::sqlx::query_scalar("SELECT output_id FROM outputs WHERE txid = ? AND vout = ?")
        .bind(txid)
        .bind(vout.parse::<i64>().unwrap())
        .fetch_one(s.pool())
        .await
        .unwrap();
    awaits_a_spender(&s, id).await;
    let mut checks = vec![];
    for execute in [false, true] {
        let report = s
            .recheck_locked_inputs(&nothing_known(), 20, execute)
            .await
            .unwrap();
        assert_eq!((report.due, report.restored, report.unknown), (1, 0, 1));
        assert_eq!(row(&s, &coin).await, before, "execute {execute}");
        checks.push(report.checks);
    }
    assert_eq!(checks[0], checks[1]);
}

/// The row of an output closed and spent by `txid`.
async fn spent_by(s: &StorageSqlx, txid: &str) -> String {
    let id: i64 = ::sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(s.pool())
        .await
        .unwrap();
    format!("spendable=0 spent_by=Some({id})")
}

/// While the re-check asks a provider, the store moves: the coin's own
/// transaction fails, or a transaction that spends it is recovered. The
/// unspent answer opens nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_recheck_opens_nothing_when_the_store_moved_while_it_asked() {
    for case in ["the source failed", "the holder was recovered"] {
        let (s, coin, one) = a_failed_action_holds_its_input().await;
        let before = row(&s, &coin).await;
        let (txid, status) = match case {
            "the source failed" => (coin.split_once('.').unwrap().0, "failed"),
            _ => (one.as_str(), "unproven"),
        };
        let services = Interrupted {
            inner: nothing_known(),
            while_asked: WhileAsked::TheStoreMoves {
                store: (*s).clone(),
                sql: format!("UPDATE transactions SET status = '{status}' WHERE txid = '{txid}'"),
            },
        };
        let report = s.recheck_locked_inputs(&services, 20, true).await.unwrap();
        assert_eq!(report.restored, 0, "{case}");
        assert_eq!(row(&s, &coin).await, before, "{case}");
    }
}

/// The recovered transaction fails again while a provider is asked about its
/// output: the unspent answer does not open it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_whose_transaction_failed_while_asked_is_not_opened() {
    let (s, one_txid, _, _dir) = failed_action_in_a_file().await;
    let services = Interrupted {
        inner: mined(&one_txid, MockResponse::Success(true), false),
        while_asked: WhileAsked::TheStoreMoves {
            store: (*s).clone(),
            sql: format!("UPDATE transactions SET status = 'failed' WHERE txid = '{one_txid}'"),
        },
    };
    WalletStorageProvider::set_services(&*s, Arc::new(services));
    s.un_fail().await.expect("the unfail task");
    // The first output is the one asked about while the transaction fails.
    for vout in 0..2 {
        let output = format!("{one_txid}.{vout}");
        assert_eq!(
            row(&s, &output).await,
            "spendable=0 spent_by=None",
            "{vout}"
        );
    }
    assert!(withheld(&s).await.is_empty(), "a failed one's is over");
}

/// The change of a recovered action is spent, by its bytes, by a transaction
/// the store holds that no row names: it stays closed. That transaction then
/// fails: the next pass opens the change, on a provider's word.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_withheld_for_a_spender_comes_back_when_the_spender_fails() {
    let (s, one_txid, change, _dir) = failed_action_in_a_file().await;
    let spender = a_spender_by_bytes(&s, &change, "unproven").await;
    unfail(&s, &one_txid).await;
    assert_eq!(row(&s, &change).await, "spendable=0 spent_by=None");

    run(
        &s,
        &format!("UPDATE transactions SET status = 'failed' WHERE txid = '{spender}'"),
    )
    .await;
    unfail_answering(&s, &one_txid, MockResponse::Success(false)).await;
    assert_eq!(row(&s, &change).await, "spendable=0 spent_by=None");
    unfail(&s, &one_txid).await;
    assert_eq!(row(&s, &change).await, "spendable=1 spent_by=None");
    assert!(withheld(&s).await.is_empty());
}

/// As above, the spender `completed`: the change's row names it from then on
/// and the record goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_a_completed_transaction_spends_is_recorded_as_spent_by_it() {
    let (s, one_txid, change, _dir) = failed_action_in_a_file().await;
    let spender = a_spender_by_bytes(&s, &change, "completed").await;
    unfail(&s, &one_txid).await;
    assert_eq!(row(&s, &change).await, spent_by(&s, &spender).await);
    assert!(withheld(&s).await.is_empty());
}

/// A pass that recovers two transactions pauses between any two asks, the
/// first of the second transaction included.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_that_recovers_two_transactions_pauses_between_all_its_asks() {
    let root = PrivateKey::random();
    let s = store(A, &root.public_key().to_hex()).await;
    let wallet = wallet_on(&root, &s).await;
    let (one, _) = change_held_not_spendable(&wallet, &root, &s).await;
    receive_as(&wallet, &root, "cHJlZml4QQ==", "c3VmZml4QQ==").await;
    create(&wallet, pay(1_000, &[RULE])).await.unwrap();
    let two: String =
        ::sqlx::query_scalar("SELECT txid FROM transactions ORDER BY transaction_id DESC LIMIT 1")
            .fetch_one(s.pool())
            .await
            .unwrap();
    assert_ne!(one, two);
    run(
        &s,
        &format!("UPDATE outputs SET spendable = 0 WHERE txid = '{two}'"),
    )
    .await;
    fail(&s, &one).await;
    fail(&s, &two).await;
    // Every transaction the chain is asked about has a proof (the mock's
    // default path), so both are recovered in one pass.
    let services = Arc::new(Interrupted {
        inner: nothing_known(),
        while_asked: WhileAsked::Kept(Default::default()),
    });
    WalletStorageProvider::set_services(&*s, services.clone());
    s.un_fail().await.expect("the unfail task");
    let WhileAsked::Kept(asks) = &services.while_asked else {
        unreachable!()
    };
    let asks = asks.lock().unwrap().clone();
    assert_eq!(asks.len(), 4, "the payment and the change of each");
    for pair in asks.windows(2) {
        let pause = pair[1] - pair[0];
        assert!(pause.as_millis() >= 700, "{pause:?}");
    }
    assert!(withheld(&s).await.is_empty());
}

/// The outputs of a transaction a pass recovers share that pass's twenty
/// tries with the records already waiting, which lead.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recovered_transactions_outputs_wait_behind_a_full_pass() {
    let (s, one_txid, change, _dir) = failed_action_in_a_file().await;
    // Twenty records that name no output: each takes a try and no ask.
    for _ in 0..20 {
        run(
            &s,
            "INSERT INTO monitor_events (event, details, updated_at) \
             VALUES ('outputWithheld', 'none', datetime('now', '-1 hour'))",
        )
        .await;
    }
    let services = Arc::new(mined(&one_txid, MockResponse::Success(true), false));
    WalletStorageProvider::set_services(&*s, services.clone());
    s.un_fail().await.expect("the first pass");
    assert_eq!(services.call_count("is_utxo"), 0);
    withheld_then_opened(&s, &one_txid, &change).await;
}

/// The re-check waits for the writer with an unspent answer in hand while
/// the write ahead of it recovers the coin's holder, under a stamp older
/// than the store's newest: the opening reads the store in its own write, so
/// the coin stays the live transaction's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_opening_behind_a_recovery_with_an_older_stamp_opens_nothing() {
    let (s, coin, one) = a_failed_action_holds_its_input().await;
    let before = row(&s, &coin).await;
    // The newest stamp is the coin's own transaction's.
    ::sqlx::query("UPDATE transactions SET updated_at = ? WHERE txid = ?")
        .bind(chrono::Utc::now())
        .bind(coin.split_once('.').unwrap().0)
        .execute(s.writer())
        .await
        .unwrap();
    let services = Arc::new(Interrupted {
        inner: nothing_known(),
        while_asked: WhileAsked::HeldUntil {
            asked: Default::default(),
            go: Default::default(),
        },
    });
    let recheck = tokio::spawn({
        let (s, services) = (s.clone(), services.clone());
        async move { s.recheck_locked_inputs(&*services, 20, true).await }
    });
    let WhileAsked::HeldUntil { asked, go } = &services.while_asked else {
        unreachable!()
    };
    asked.notified().await;
    let mut held = s.write_tx().await.unwrap();
    go.notify_one();
    // The re-check comes to the writer and waits.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    ::sqlx::query("UPDATE transactions SET status = 'unproven', updated_at = ? WHERE txid = ?")
        .bind(chrono::Utc::now() - chrono::Duration::hours(1))
        .bind(&one)
        .execute(&mut *held)
        .await
        .unwrap();
    held.commit().await.unwrap();
    let report = recheck.await.unwrap().unwrap();
    assert_eq!(row(&s, &coin).await, before);
    assert_eq!(report.restored, 0);
}

/// A recovery and an opening that waited for the writer are stamped with the
/// time of their write, not of the pass that began before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recovery_and_an_opening_are_stamped_when_they_write() {
    let (s, one_txid, change, _dir) = failed_action_in_a_file().await;
    WalletStorageProvider::set_services(
        &*s,
        Arc::new(mined(&one_txid, MockResponse::Success(true), false)),
    );
    fail(&s, &one_txid).await;
    let held = s.write_tx().await.unwrap();
    let pass = tokio::spawn({
        let s = s.clone();
        async move { s.un_fail().await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let released = chrono::Utc::now();
    held.commit().await.unwrap();
    pass.await.unwrap().expect("the unfail task");
    assert_eq!(row(&s, &change).await, "spendable=1 spent_by=None");
    for sql in [
        "SELECT updated_at FROM transactions WHERE txid = ? AND status = 'unproven'",
        "SELECT MIN(updated_at) FROM outputs WHERE txid = ? AND spendable = 1",
    ] {
        let stamp: chrono::DateTime<chrono::Utc> = ::sqlx::query_scalar(sql)
            .bind(&one_txid)
            .fetch_one(s.pool())
            .await
            .unwrap();
        assert!(stamp >= released, "{sql}: {stamp} before {released}");
    }
}

/// Another caller of the re-check writes the record while this one asks:
/// its final verdict stands over an answer of nothing and over an unspent
/// one, and its higher count of attempts is not lowered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recheck_writes_nothing_lesser_over_another_callers_record() {
    let down = || MockResponse::Error(MockErrorKind::ServiceError, "no answer".to_string());
    for (theirs, answer) in [
        ("spent-proven", down()),
        ("spent-proven", MockResponse::Success(true)),
        ("spent-hint", down()),
    ] {
        let (s, coin, _) = a_failed_action_holds_its_input().await;
        let before = row(&s, &coin).await;
        let services = Interrupted {
            inner: mined(A, answer, false),
            while_asked: WhileAsked::TheStoreMoves {
                store: (*s).clone(),
                sql: format!(
                    "UPDATE locked_input_checks SET attempts = 5, last_verdict = '{theirs}'"
                ),
            },
        };
        s.recheck_locked_inputs(&services, 20, true).await.unwrap();
        let record: (i64, String) =
            ::sqlx::query_as("SELECT attempts, last_verdict FROM locked_input_checks")
                .fetch_one(s.pool())
                .await
                .unwrap();
        assert_eq!(record, (5, theirs.to_string()));
        assert_eq!(row(&s, &coin).await, before, "{theirs}");
    }
}

/// A proven spend is final over a record another caller has counted
/// further, whose count it keeps.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proven_spend_is_written_over_a_further_counted_record() {
    let (s, _, _) = a_failed_action_holds_its_input().await;
    let services = Interrupted {
        inner: mined(A, MockResponse::Success(false), true),
        while_asked: WhileAsked::TheStoreMoves {
            store: (*s).clone(),
            sql: "UPDATE locked_input_checks SET attempts = 5, last_verdict = 'unknown'"
                .to_string(),
        },
    };
    let report = s.recheck_locked_inputs(&services, 20, true).await.unwrap();
    assert_eq!(report.spent, 1);
    let record: (i64, String) =
        ::sqlx::query_as("SELECT attempts, last_verdict FROM locked_input_checks")
            .fetch_one(s.pool())
            .await
            .unwrap();
    assert_eq!(record, (5, "spent-proven".to_string()));
}
