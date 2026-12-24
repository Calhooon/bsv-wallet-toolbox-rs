//! An output's locking script is answered whole, whatever its length (#997):
//! `processAction` keeps one past 10,000 bytes out of the output's row, and
//! every reader of a row's script reads it back from the transaction's bytes
//! the store holds (`storage/sqlx/kept_script.rs`). The outputs are made by
//! real calls.

use super::busy_door_tests::{above_genesis, fund_tagged, own_lock, wallet};
use super::*;
use crate::services::mock::MockWalletServices;
use crate::storage::sqlx::entity_names;
use crate::storage::{
    AuthId, FindOutputsArgs, MonitorStorage, RequestSyncChunkArgs, SyncChunk, SyncOffset,
    WalletStorageReader, WalletStorageSync, WalletStorageWriter,
};
use crate::txid_text::BeefText;
use crate::StorageSqlx;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{
    BasketInsertion, CreateActionArgs, CreateActionInput, CreateActionOptions, CreateActionOutput,
    InternalizeActionArgs, InternalizeOutput, ListActionsArgs, ListOutputsArgs, Outpoint,
    OutputInclude, RelinquishOutputArgs,
};

const ORIGINATOR: &str = "long-script.test";
const BASKET: &str = "long scripts";
type TestWallet = Wallet<StorageSqlx, MockWalletServices>;

/// A locking script of `length` bytes that any true value unlocks: one push
/// of the whole length, dropped.
fn long_lock(length: usize) -> Vec<u8> {
    let data = length - if length - 4 <= 0xffff { 4 } else { 6 };
    let mut lock = if length - 4 <= 0xffff {
        let mut push = vec![0x4d];
        push.extend_from_slice(&u16::try_from(data).unwrap().to_le_bytes());
        push
    } else {
        let mut push = vec![0x4e];
        push.extend_from_slice(&u32::try_from(data).unwrap().to_le_bytes());
        push
    };
    lock.extend((0..data).map(|i| (i % 251) as u8));
    lock.push(0x75);
    assert_eq!(lock.len(), length);
    lock
}

fn action(outputs: Vec<Vec<u8>>, inputs: Option<Vec<CreateActionInput>>) -> CreateActionArgs {
    CreateActionArgs {
        description: "an output with a long script".to_string(),
        input_beef: None,
        inputs,
        outputs: Some(
            outputs
                .into_iter()
                .map(|locking_script| CreateActionOutput {
                    locking_script,
                    satoshis: 1_000,
                    output_description: "a long script".to_string(),
                    basket: Some(BASKET.to_string()),
                    custom_instructions: None,
                    tags: None,
                })
                .collect(),
        ),
        options: Some(CreateActionOptions {
            no_send: Some(true),
            randomize_outputs: Some(false),
            ..Default::default()
        }),
        lock_time: None,
        version: None,
        labels: None,
    }
}

/// A funded wallet whose `createAction` kept one output a script of `locks`.
async fn made(locks: Vec<Vec<u8>>) -> (tempfile::TempDir, TestWallet, String) {
    let (dir, wallet) = wallet().await;
    for tag in 0..3 {
        fund_tagged(&wallet, &own_lock(&wallet), tag).await;
    }
    let done = wallet
        .create_action(action(locks, None), Some(ORIGINATOR))
        .await
        .unwrap();
    let txid = done.txid.unwrap().to_string();
    (dir, wallet, txid)
}

/// A wallet that took an output of `lock` by a basket insertion.
async fn received(lock: Vec<u8>) -> (tempfile::TempDir, TestWallet, String) {
    let (dir, wallet) = wallet().await;
    let mut tx = Transaction::new();
    let mut input = TransactionInput::new(crate::tid(&"11".repeat(32)), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    tx.inputs_mut().push(input);
    tx.outputs_mut().push(TransactionOutput {
        satoshis: Some(1_000),
        locking_script: LockingScript::from_binary(&lock).unwrap(),
        change: false,
    });
    let txid = tx.id();
    let mut beef = Beef::new();
    let bump = beef.merge_bump(MerklePath::from_coinbase_txid(
        crate::tid(&txid),
        above_genesis(&wallet, 0),
    ));
    beef.merge_raw_tx(tx.to_binary(), Some(bump)).unwrap();
    wallet
        .internalize_action(
            InternalizeActionArgs {
                tx: beef.to_binary_atomic(crate::tid(&txid)).unwrap(),
                outputs: vec![InternalizeOutput {
                    output_index: 0,
                    protocol: "basket insertion".to_string(),
                    payment_remittance: None,
                    insertion_remittance: Some(BasketInsertion {
                        basket: BASKET.to_string(),
                        custom_instructions: None,
                        tags: None,
                    }),
                }],
                description: "a long script received".to_string(),
                labels: None,
                seek_permission: None,
            },
            Some(ORIGINATOR),
        )
        .await
        .unwrap();
    (dir, wallet, txid)
}

fn auth(wallet: &TestWallet) -> AuthId {
    AuthId::with_user_id(wallet.identity_key(), wallet.user_id)
}

fn listing(include: OutputInclude) -> ListOutputsArgs {
    ListOutputsArgs {
        basket: BASKET.to_string(),
        tags: None,
        tag_query_mode: None,
        include: Some(include),
        include_custom_instructions: None,
        include_tags: None,
        include_labels: None,
        limit: Some(100),
        offset: None,
        seek_permission: None,
    }
}

fn chunk_args(identity: &str) -> RequestSyncChunkArgs {
    RequestSyncChunkArgs {
        from_storage_identity_key: "a".repeat(66),
        to_storage_identity_key: "c".repeat(66),
        identity_key: identity.to_string(),
        since: None,
        max_rough_size: 100_000_000,
        max_items: 1_000,
        offsets: [
            entity_names::PROVEN_TX,
            entity_names::OUTPUT_BASKET,
            entity_names::OUTPUT_TAG,
            entity_names::TX_LABEL,
            entity_names::TRANSACTION,
            entity_names::OUTPUT,
            entity_names::TX_LABEL_MAP,
            entity_names::OUTPUT_TAG_MAP,
            entity_names::CERTIFICATE,
            entity_names::CERTIFICATE_FIELD,
            entity_names::COMMISSION,
            entity_names::PROVEN_TX_REQ,
        ]
        .into_iter()
        .map(|name| SyncOffset {
            name: name.to_string(),
            offset: 0,
        })
        .collect(),
    }
}

/// A second store that took `chunk`.
async fn synced(identity: &str, chunk: SyncChunk) -> (StorageSqlx, AuthId) {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("second", &"c".repeat(66)).await.unwrap();
    store.make_available().await.unwrap();
    let (user, _) = store.find_or_insert_user(identity).await.unwrap();
    store
        .process_sync_chunk(chunk_args(identity), chunk)
        .await
        .unwrap();
    (store, AuthId::with_user_id(identity, user.user_id))
}

/// What the row holds: script bytes, `script_length`, `script_offset`.
async fn row(
    store: &StorageSqlx,
    txid: &str,
    vout: u32,
) -> (Option<i64>, Option<i64>, Option<i64>) {
    sqlx::query_as(
        "SELECT length(locking_script), script_length, script_offset FROM outputs \
         WHERE txid = ? AND vout = ?",
    )
    .bind(txid)
    .bind(vout)
    .fetch_one(store.pool())
    .await
    .unwrap()
}

async fn row_id(store: &StorageSqlx, txid: &str, vout: u32) -> i64 {
    sqlx::query_scalar("SELECT output_id FROM outputs WHERE txid = ? AND vout = ?")
        .bind(txid)
        .bind(vout)
        .fetch_one(store.pool())
        .await
        .unwrap()
}

fn listed_actions(outputs: bool) -> ListActionsArgs {
    ListActionsArgs {
        labels: vec![],
        label_query_mode: None,
        include_labels: None,
        include_inputs: Some(!outputs),
        include_input_source_locking_scripts: Some(!outputs),
        include_input_unlocking_scripts: None,
        include_outputs: Some(outputs),
        include_output_locking_scripts: Some(outputs),
        limit: Some(100),
        offset: None,
        seek_permission: None,
    }
}

fn at(txid: &str, vout: u32) -> Outpoint {
    Outpoint {
        txid: crate::tid(txid),
        vout,
    }
}

/// `createAction` over the coins `txid.vout`, each unlocked by the caller;
/// the txid of the new action.
async fn spend(wallet: &TestWallet, coins: &[(&str, u32)]) -> bsv_rs::Result<String> {
    let inputs = coins
        .iter()
        .map(|(txid, vout)| CreateActionInput {
            outpoint: at(txid, *vout),
            unlocking_script: Some(vec![0x51]),
            unlocking_script_length: None,
            input_description: "the long coin".to_string(),
            sequence_number: None,
        })
        .collect();
    wallet
        .create_action(action(vec![vec![0x51]], Some(inputs)), Some(ORIGINATOR))
        .await
        .map(|done| done.txid.unwrap().to_string())
}

/// The scripts `listOutputs` answers for `txid`, by vout.
async fn listed(store: &StorageSqlx, auth: &AuthId, txid: &str) -> Vec<Option<Vec<u8>>> {
    let mut outputs = store
        .list_outputs(auth, listing(OutputInclude::LockingScripts))
        .await
        .unwrap()
        .outputs;
    outputs.retain(|o| o.outpoint.txid == txid);
    outputs.sort_by_key(|o| o.outpoint.vout);
    outputs.into_iter().map(|o| o.locking_script).collect()
}

/// The script lengths the services were asked about `txid` with.
fn asked(services: &MockWalletServices, txid: &str) -> Vec<String> {
    services
        .call_history()
        .iter()
        .filter(|call| call.method == "is_utxo" && call.args[0] == txid)
        .map(|call| call.args[2].clone())
        .collect()
}

async fn fail(store: &StorageSqlx, txid: &str) {
    sqlx::query("UPDATE transactions SET status = 'failed' WHERE txid = ?")
        .bind(txid)
        .execute(store.writer())
        .await
        .unwrap();
}

/// Every copy of `txid`'s bytes gone from the store.
async fn forget_bytes(store: &StorageSqlx, txid: &str) {
    for forget in [
        "UPDATE transactions SET raw_tx = NULL WHERE txid = ?",
        "DELETE FROM proven_tx_reqs WHERE txid = ?",
        "DELETE FROM proven_txs WHERE txid = ?",
    ] {
        sqlx::query(forget)
            .bind(txid)
            .execute(store.writer())
            .await
            .unwrap();
    }
}

/// `lock`, the script of `txid.0`, from every reader that answers one, on
/// this store and on a second one that took this one's sync chunk.
async fn assert_readers_answer(wallet: &TestWallet, txid: &str, lock: &[u8]) {
    let (store, auth) = (wallet.storage(), auth(wallet));
    let whole = Some(lock.to_vec());
    assert!(
        listed(store, &auth, txid).await == [whole.clone()],
        "listOutputs"
    );

    let entire = store
        .list_outputs(&auth, listing(OutputInclude::EntireTransactions))
        .await
        .unwrap();
    let beef = Beef::from_binary(&entire.beef.unwrap()).unwrap();
    let tx = beef.find_txid_text(txid).unwrap().tx().unwrap();
    assert!(
        tx.outputs()[0].locking_script.to_binary() == lock,
        "entire transactions"
    );

    let one = |no_script| FindOutputsArgs {
        txid: Some(txid.to_string()),
        vout: Some(0),
        no_script,
        ..Default::default()
    };
    let found = store.find_outputs(&auth, one(None)).await.unwrap();
    assert!(found[0].locking_script == whole, "find_outputs");
    let found = store.find_outputs(&auth, one(Some(true))).await.unwrap();
    assert!(found[0].locking_script.is_none(), "find_outputs, no_script");
    let found = store.find_output_by_outpoint(wallet.user_id, txid, 0).await;
    assert!(
        found.unwrap().unwrap().locking_script == whole,
        "by outpoint"
    );

    let actions = store
        .list_actions(&auth, listed_actions(true))
        .await
        .unwrap();
    let action = actions.actions.iter().find(|a| a.txid == txid).unwrap();
    let output = &action.outputs.as_ref().unwrap()[0];
    assert!(output.locking_script == whole, "listActions, outputs");

    let identity = wallet.identity_key();
    let chunk = store.get_sync_chunk(chunk_args(identity)).await.unwrap();
    let sent = chunk.outputs.as_ref().unwrap();
    let sent = sent.iter().find(|o| o.txid == txid && o.vout == 0).unwrap();
    assert!(sent.locking_script == whole, "the sync chunk");
    let (second, second_auth) = synced(identity, chunk).await;
    assert!(
        listed(&second, &second_auth, txid).await == [whole],
        "listOutputs of the store that took the chunk"
    );
}

#[tokio::test]
async fn every_reader_answers_a_long_script_whole() {
    for length in [10_000, 10_001, 12_000, 100_000] {
        let lock = long_lock(length);
        let (_dir, wallet, txid) = made(vec![lock.clone()]).await;
        let store = wallet.storage();
        let (held, stored_length, offset) = row(store, &txid, 0).await;
        assert_eq!(
            held.is_some(),
            length == 10_000,
            "{length}: the row's script"
        );
        assert_eq!(stored_length, Some(length as i64));
        assert!(offset.unwrap() > 0);
        assert_readers_answer(&wallet, &txid, &lock).await;

        // The caller's spend of it is judged and taken, and listed whole.
        let spender = spend(&wallet, &[(&txid, 0)]).await.unwrap();
        let actions = store
            .list_actions(&auth(&wallet), listed_actions(false))
            .await
            .unwrap();
        let action = actions.actions.iter().find(|a| a.txid == spender).unwrap();
        let inputs = action.inputs.as_ref().unwrap();
        let input = inputs
            .iter()
            .find(|i| i.source_outpoint.txid == txid)
            .unwrap();
        assert!(
            input.source_locking_script == Some(lock),
            "listActions, inputs"
        );

        // The locked inputs' re-check asks with the whole script.
        fail(store, &spender).await;
        wallet.services().reset_history();
        store
            .recheck_locked_inputs(wallet.services(), 20, false)
            .await
            .unwrap();
        assert_eq!(
            asked(wallet.services(), &txid),
            [format!("script_len={length}")]
        );

        let relinquished = wallet
            .relinquish_output(
                RelinquishOutputArgs {
                    basket: BASKET.to_string(),
                    output: at(&txid, 0),
                },
                Some(ORIGINATOR),
            )
            .await
            .unwrap();
        assert!(relinquished.relinquished);
    }
}

/// A received output's row holds its script whatever the length, and so does
/// the row a sync chunk brings.
#[tokio::test]
async fn a_received_long_script_is_held_and_answered_whole() {
    let lock = long_lock(100_000);
    let (_dir, wallet, txid) = received(lock.clone()).await;
    assert_eq!(row(wallet.storage(), &txid, 0).await.0, Some(100_000));
    assert_readers_answer(&wallet, &txid, &lock).await;
}

/// The rows of two transactions in one page: each output its own script.
#[tokio::test]
async fn each_output_of_a_page_gets_its_own_script() {
    let first = vec![
        long_lock(12_000),
        vec![0x51],
        long_lock(30_000),
        long_lock(10_001),
    ];
    let (_dir, wallet, txid) = made(first.clone()).await;
    let second = vec![long_lock(12_001), long_lock(70_000)];
    let done = wallet
        .create_action(action(second.clone(), None), Some(ORIGINATOR))
        .await
        .unwrap();
    let other = done.txid.unwrap().to_string();
    let (store, auth) = (wallet.storage(), auth(&wallet));
    let whole = |locks: Vec<Vec<u8>>| locks.into_iter().map(Some).collect::<Vec<_>>();
    assert!(listed(store, &auth, &txid).await == whole(first));
    assert!(listed(store, &auth, &other).await == whole(second));
}

/// The two other reviews of a coin, the walk of a dead chain and the unfail
/// task's withheld outputs, ask the services with the whole script.
#[tokio::test]
async fn the_monitors_reviews_ask_with_the_whole_script() {
    let (_dir, wallet, coin) = made(vec![long_lock(12_000)]).await;
    let store = wallet.storage();
    let done = wallet
        .create_action(action(vec![vec![0x61]], None), Some(ORIGINATOR))
        .await
        .unwrap();
    let root = done.txid.unwrap().to_string();
    spend(&wallet, &[(&root, 0), (&coin, 0)]).await.unwrap();
    wallet.services().reset_history();
    let root_id = sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE txid = ?")
        .bind(&root)
        .fetch_one(store.pool())
        .await
        .unwrap();
    store
        .retire_poisoned_descendants(Some(wallet.services()), &root, root_id, Utc::now())
        .await
        .unwrap();
    assert_eq!(asked(wallet.services(), &coin), ["script_len=12000"]);

    let (_dir, wallet, coin) = made(vec![long_lock(12_000)]).await;
    let store = wallet.storage();
    let services = withhold(store, &coin).await;
    store.un_fail().await.unwrap();
    assert_eq!(asked(&services, &coin), ["script_len=12000"]);
}

/// `txid.0` closed and recorded as withheld, as the unfail task's recovery
/// leaves it; the services the store then asks.
async fn withhold(store: &StorageSqlx, txid: &str) -> Arc<MockWalletServices> {
    let id = row_id(store, txid, 0).await;
    sqlx::query("UPDATE outputs SET spendable = 0 WHERE output_id = ?")
        .bind(id)
        .execute(store.writer())
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO monitor_events (event, details, created_at, updated_at) \
         VALUES ('outputWithheld', ?1, ?2, ?2)",
    )
    .bind(format!("outputId={id} {txid}.0"))
    .bind(Utc::now())
    .execute(store.writer())
    .await
    .unwrap();
    let services = Arc::new(MockWalletServices::new());
    store.set_services(services.clone());
    services
}

/// Where the transaction's bytes are not held either, each reader's answer is
/// an error that names the output, and no service is asked about the coin.
#[tokio::test]
async fn a_script_the_store_does_not_hold_is_an_error_that_names_the_output() {
    let (_dir, wallet, txid) = made(vec![long_lock(12_000), vec![0x51]]).await;
    let (store, auth) = (wallet.storage(), auth(&wallet));
    let spender = spend(&wallet, &[(&txid, 0)]).await.unwrap();
    let id = row_id(store, &txid, 0).await;
    let locked: (i64, Option<i64>) =
        sqlx::query_as("SELECT spendable, spent_by FROM outputs WHERE output_id = ?")
            .bind(id)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert!(locked.0 == 0 && locked.1.is_some());
    forget_bytes(store, &txid).await;
    let want = format!(
        "Storage error: the locking script of output {txid}.0 is not held: \
         neither its row nor the transaction's bytes in this store give it"
    );
    let inputs = store.list_actions(&auth, listed_actions(false)).await;
    assert_eq!(inputs.unwrap_err().to_string(), want);

    // Its spender failed: the re-check keeps the coin and asks nobody.
    fail(store, &spender).await;
    wallet.services().reset_history();
    let report = store
        .recheck_locked_inputs(wallet.services(), 20, true)
        .await
        .unwrap();
    let check = report.checks.iter().find(|c| c.output_id == id).unwrap();
    assert_eq!(check.verdict, crate::LockedInputVerdict::Unknown);
    assert!(asked(wallet.services(), &txid).is_empty());

    sqlx::query("UPDATE outputs SET spendable = 1, spent_by = NULL WHERE output_id = ?")
        .bind(id)
        .execute(store.writer())
        .await
        .unwrap();
    let scripts = listing(OutputInclude::LockingScripts);
    let refused = store.list_outputs(&auth, scripts).await.unwrap_err();
    assert_eq!(refused.to_string(), want);
    let found = store.find_outputs(&auth, FindOutputsArgs::default()).await;
    assert_eq!(found.unwrap_err().to_string(), want);
    let found = store
        .find_output_by_outpoint(wallet.user_id, &txid, 0)
        .await;
    assert_eq!(found.unwrap_err().to_string(), want);
    let actions = store.list_actions(&auth, listed_actions(true)).await;
    assert_eq!(actions.unwrap_err().to_string(), want);
    let chunk = store
        .get_sync_chunk(chunk_args(wallet.identity_key()))
        .await;
    assert_eq!(chunk.unwrap_err().to_string(), want);
    let refused = spend(&wallet, &[(&txid, 0)]).await.unwrap_err().to_string();
    assert!(refused.contains(&format!("{txid}.0")), "{refused}");

    // An answer that carries no script is given as before.
    let mut plain = listing(OutputInclude::LockingScripts);
    plain.include = None;
    assert_eq!(
        store
            .list_outputs(&auth, plain)
            .await
            .unwrap()
            .outputs
            .len(),
        2
    );

    let services = withhold(store, &txid).await;
    store.un_fail().await.unwrap();
    assert!(asked(&services, &txid).is_empty());
    let kept: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM monitor_events WHERE event = 'outputWithheld'")
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(kept, 1, "the output is tried again at a later pass");
}

/// Bytes that are not the transaction's are not read from.
#[tokio::test]
async fn a_script_is_read_only_from_bytes_that_hash_to_the_txid() {
    let (_dir, wallet, txid) = made(vec![long_lock(12_000)]).await;
    let store = wallet.storage();
    sqlx::query("UPDATE proven_tx_reqs SET raw_tx = zeroblob(length(raw_tx)) WHERE txid = ?")
        .bind(&txid)
        .execute(store.writer())
        .await
        .unwrap();
    let answered = listed(store, &auth(&wallet), &txid).await;
    assert!(
        answered == [Some(long_lock(12_000))],
        "the transaction row's copy"
    );
    sqlx::query("UPDATE transactions SET raw_tx = zeroblob(length(raw_tx)) WHERE txid = ?")
        .bind(&txid)
        .execute(store.writer())
        .await
        .unwrap();
    let scripts = listing(OutputInclude::LockingScripts);
    let refused = store
        .list_outputs(&auth(&wallet), scripts)
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains(&format!("{txid}.0")),
        "{refused}"
    );
}

/// An action not signed yet has no transaction: its change output has no
/// script to answer, which is no error.
#[tokio::test]
async fn an_unsigned_actions_change_output_has_no_script_and_is_no_error() {
    let (_dir, wallet) = wallet().await;
    fund_tagged(&wallet, &own_lock(&wallet), 0).await;
    let mut args = action(vec![long_lock(12_000)], None);
    args.options.as_mut().unwrap().sign_and_process = Some(false);
    wallet.create_action(args, Some(ORIGINATOR)).await.unwrap();
    let (store, auth) = (wallet.storage(), auth(&wallet));
    let actions = store
        .list_actions(&auth, listed_actions(true))
        .await
        .unwrap();
    let unsigned = actions.actions.iter().find(|a| a.is_outgoing).unwrap();
    let outputs = unsigned.outputs.as_ref().unwrap();
    assert!(outputs[0].locking_script == Some(long_lock(12_000)));
    assert!(outputs[1..].iter().all(|o| o.locking_script.is_none()) && outputs.len() > 1);
    let chunk = store
        .get_sync_chunk(chunk_args(wallet.identity_key()))
        .await
        .unwrap();
    assert_eq!(chunk.outputs.unwrap().len(), outputs.len() + 1);
}

/// A change coin whose row holds only its script's place (a store that keeps
/// shorter scripts out of the row may bring one by sync) is signed by the
/// wallet and allocated with its script; with no bytes held it is neither.
#[tokio::test]
async fn a_change_coin_whose_row_holds_no_script_is_signed_from_the_bytes() {
    for held in [true, false] {
        let (_dir, wallet) = wallet().await;
        let lock = own_lock(&wallet);
        let coin = fund_tagged(&wallet, &lock, 0).await;
        let store = wallet.storage();
        let txid: String = sqlx::query_scalar(
            "UPDATE outputs SET locking_script = NULL, script_length = 25, \
             script_offset = (SELECT length(raw_tx) - 29 FROM transactions) \
             WHERE output_id = ? RETURNING txid",
        )
        .bind(coin)
        .fetch_one(store.writer())
        .await
        .unwrap();
        if !held {
            forget_bytes(store, &txid).await;
        }
        let named = wallet
            .create_action_offering(
                action(vec![vec![0x51]], None),
                Some(ORIGINATOR),
                &[coin],
                &[coin],
            )
            .await;
        if held {
            named.expect("signed against the script read back");
            continue;
        }
        let refused = named.unwrap_err().to_string();
        assert!(refused.contains(&format!("{txid}.0")), "{refused}");
        wallet
            .create_action(action(vec![vec![0x51]], None), Some(ORIGINATOR))
            .await
            .expect_err("no coin the wallet can sign");
        let basket = store
            .find_or_create_default_basket(wallet.user_id)
            .await
            .unwrap();
        let taken = store
            .allocate_change_input(wallet.user_id, basket.basket_id, 1_000, false, 0)
            .await;
        let refused = taken.unwrap_err().to_string();
        assert!(refused.contains(&format!("{txid}.0")), "{refused}");
        let spendable: bool =
            sqlx::query_scalar("SELECT spendable FROM outputs WHERE output_id = ?")
                .bind(coin)
                .fetch_one(store.pool())
                .await
                .unwrap();
        assert!(spendable, "a coin that is not answered is not taken");
    }
}
