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
use bsv_rs::transaction::Transaction;
use bsv_rs::wallet::{
    CreateActionArgs, CreateActionInput, CreateActionOptions, CreateActionOutput, Outpoint,
    WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::storage::PurgeParams;
use bsv_wallet_toolbox_rs::{
    AuthId, GetStatusForTxidsResult, MonitorStorage, StorageSqlx, TxStatusDetail, Wallet,
    WalletStorageManager, WalletStorageProvider, WalletStorageWriter,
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

/// The unfail task on `s` where the chain answers `txid` mined and every
/// output unspent.
async fn unfail(s: &StorageSqlx, txid: &str) {
    unfail_answering(s, txid, MockResponse::Success(true)).await;
}

/// As [`unfail`], the provider's word on every output `unspent`.
async fn unfail_answering(s: &StorageSqlx, txid: &str, unspent: MockResponse<bool>) {
    let services = MockWalletServices::builder()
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
        .build();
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
    let wallet = wallet_on_manager(&root, manager, services);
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
    let wallet = wallet_on_manager(&root, manager, services);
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
/// and a spent word, a hint or no answer opens none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_output_no_provider_answers_unspent_is_not_opened() {
    for (word, expected) in [
        (MockResponse::Success(true), "spendable=1 spent_by=None"),
        (MockResponse::Success(false), "spendable=0 spent_by=None"),
        (
            MockResponse::Error(MockErrorKind::ServiceError, "no answer".to_string()),
            "spendable=0 spent_by=None",
        ),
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
        unfail_answering(&s, &one_txid, word.clone()).await;
        assert_eq!(row(&s, &change).await, expected, "{word:?}");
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
