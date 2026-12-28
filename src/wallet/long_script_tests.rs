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

pub(super) const ORIGINATOR: &str = "long-script.test";
const BASKET: &str = "long scripts";
pub(super) type TestWallet = Wallet<StorageSqlx, MockWalletServices>;

/// A locking script of `length` bytes that any true value unlocks: one push
/// of the whole length, dropped.
pub(super) fn long_lock(length: usize) -> Vec<u8> {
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

pub(super) fn action(
    outputs: Vec<Vec<u8>>,
    inputs: Option<Vec<CreateActionInput>>,
) -> CreateActionArgs {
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

/// A wallet with this many coins of 100,000 satoshis.
pub(super) async fn funded(coins: u32) -> (tempfile::TempDir, TestWallet) {
    let (dir, wallet) = wallet().await;
    for tag in 0..coins {
        fund_tagged(&wallet, &own_lock(&wallet), tag).await;
    }
    (dir, wallet)
}

/// A funded wallet whose `createAction` kept one output a script of `locks`.
pub(super) async fn made(locks: Vec<Vec<u8>>) -> (tempfile::TempDir, TestWallet, String) {
    let (dir, wallet) = funded(3).await;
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

pub(super) fn auth(wallet: &TestWallet) -> AuthId {
    AuthId::with_user_id(wallet.identity_key(), wallet.user_id)
}

pub(super) fn listing(include: OutputInclude) -> ListOutputsArgs {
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

pub(super) fn chunk_args(identity: &str) -> RequestSyncChunkArgs {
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

/// A second store that holds the user and nothing of theirs.
async fn empty_second(identity: &str) -> StorageSqlx {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("second", &"c".repeat(66)).await.unwrap();
    store.make_available().await.unwrap();
    store.find_or_insert_user(identity).await.unwrap();
    store
}

/// A second store that took `chunk`.
async fn synced(identity: &str, chunk: SyncChunk) -> (StorageSqlx, AuthId) {
    let store = empty_second(identity).await;
    let (user, _) = store.find_or_insert_user(identity).await.unwrap();
    store
        .process_sync_chunk(chunk_args(identity), chunk)
        .await
        .unwrap();
    (store, AuthId::with_user_id(identity, user.user_id))
}

/// What the row holds: script bytes, `script_length`, `script_offset`.
pub(super) async fn row(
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

pub(super) fn listed_actions(outputs: bool) -> ListActionsArgs {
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

pub(super) fn at(txid: &str, vout: u32) -> Outpoint {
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
pub(super) async fn forget_bytes(store: &StorageSqlx, txid: &str) {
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
    assert!(listed(store, &auth, txid).await[0] == whole, "listOutputs");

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
        listed(&second, &second_auth, txid).await[0] == whole,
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
    sqlx::query("UPDATE transactions SET status = 'failed' WHERE txid = ?")
        .bind(&root)
        .execute(store.writer())
        .await
        .unwrap();
    store
        .retire_poisoned_descendants(Some(wallet.services()), root_id)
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

/// A wallet whose basket holds 50 outputs, 25 of each of two transactions,
/// the first output of each with a long script; the bytes of the first
/// transaction, `lost`, are held nowhere.
async fn fifty_with_one_lost() -> (tempfile::TempDir, TestWallet, String, String) {
    let locks = |first: u8| {
        let short = (first..first + 24).map(|i| vec![0x01, i, 0x75]);
        std::iter::once(long_lock(12_000 + usize::from(first)))
            .chain(short)
            .collect::<Vec<_>>()
    };
    let (dir, wallet, lost) = made(locks(1)).await;
    let done = wallet
        .create_action(action(locks(101), None), Some(ORIGINATOR))
        .await
        .unwrap();
    // The funding coins' proofs, linked to their transactions, sync with them.
    sqlx::query(
        "UPDATE transactions SET proven_tx_id = \
         (SELECT p.proven_tx_id FROM proven_txs p WHERE p.txid = transactions.txid)",
    )
    .execute(wallet.storage().writer())
    .await
    .unwrap();
    forget_bytes(wallet.storage(), &lost).await;
    (dir, wallet, lost, done.txid.unwrap().to_string())
}

type Answer = std::result::Result<String, String>;

/// `listOutputs` with scripts, one output a page: each output's answer.
async fn answers(store: &StorageSqlx, auth: &AuthId) -> Vec<Answer> {
    let mut answers = Vec::new();
    for page in 0..50 {
        let mut one = listing(OutputInclude::LockingScripts);
        (one.limit, one.offset) = (Some(1), Some(page));
        answers.push(match store.list_outputs(auth, one).await {
            Ok(listed) => {
                assert_eq!(listed.total_outputs, 50);
                let output = &listed.outputs[0];
                let script = hex::encode(output.locking_script.as_ref().unwrap());
                Ok(format!("{} {script}", output.outpoint))
            }
            Err(refused) => Err(refused.to_string()),
        });
    }
    answers.sort();
    answers
}

/// `second`, which took the chunks of `wallet`'s store, answers as that store
/// does: the named error for `lost.0`, and every other output whole.
async fn assert_copied_whole(wallet: &TestWallet, second: StorageSqlx, lost: &str, held: &str) {
    let want = format!(
        "Storage error: the locking script of output {lost}.0 is not held: \
         neither its row nor the transaction's bytes in this store give it"
    );
    let root = wallet.proto_wallet.key_deriver().root_key().clone();
    let copy = Wallet::new(Some(root), second, MockWalletServices::new())
        .await
        .unwrap();
    let (first, second) = (wallet.storage(), copy.storage());
    let answered = answers(first, &auth(wallet)).await;
    assert_eq!(answered.iter().filter(|a| a.is_ok()).count(), 49);
    assert_eq!(answered.last().unwrap(), &Err(want.clone()));
    assert!(answers(second, &auth(&copy)).await == answered);

    assert_eq!(row(second, lost, 0).await, row(first, lost, 0).await);
    assert_eq!(row(second, lost, 0).await.0, None);
    let mut refusals = Vec::new();
    for wallet in [wallet, &copy] {
        let (store, auth) = (wallet.storage(), auth(wallet));
        let found = store.find_outputs(&auth, FindOutputsArgs::default()).await;
        assert_eq!(found.unwrap_err().to_string(), want);
        let found = store.find_output_by_outpoint(wallet.user_id, lost, 0).await;
        assert_eq!(found.unwrap_err().to_string(), want);
        let actions = store.list_actions(&auth, listed_actions(true)).await;
        assert_eq!(actions.unwrap_err().to_string(), want);
        let refused = spend(wallet, &[(lost, 0)]).await.unwrap_err().to_string();
        assert!(refused.contains(&format!("{lost}.0")), "{refused}");
        refusals.push(refused);
        spend(wallet, &[(held, 0), (held, 1)]).await.unwrap();
    }
    assert_eq!(refusals[0], refusals[1], "createAction");
}

/// One output whose script cannot be read back does not stop the copy: the
/// chunk carries its row as stored, and the rest whole.
#[tokio::test]
async fn a_sync_carries_an_output_whose_script_is_not_held_as_stored() {
    let (_dir, wallet, lost, held) = fifty_with_one_lost().await;
    let identity = wallet.identity_key();
    let chunk = wallet.storage().get_sync_chunk(chunk_args(identity)).await;
    let chunk = chunk.unwrap();
    let (_, length, offset) = row(wallet.storage(), &lost, 0).await;
    let without: Vec<_> = chunk
        .outputs
        .iter()
        .flatten()
        .filter(|o| o.locking_script.is_none())
        .map(|o| (o.txid.as_str(), o.vout, o.script_length, o.script_offset))
        .collect();
    let stored = |n: Option<i64>| i32::try_from(n.unwrap()).unwrap();
    assert_eq!(without, [(&*lost, 0, stored(length), stored(offset))]);
    let (second, _) = synced(identity, chunk).await;
    assert_copied_whole(&wallet, second, &lost, &held).await;
}

/// The same through the storage client: the first store read behind a server,
/// and the second written behind one.
#[cfg(feature = "remote")]
#[tokio::test]
async fn a_sync_through_the_client_carries_it_as_stored() {
    use super::remote_refusal_tests::served;
    let (_dir, wallet, lost, held) = fifty_with_one_lost().await;
    let identity = wallet.identity_key();
    let root = wallet.proto_wallet.key_deriver().root_key().clone();
    let second = empty_second(identity).await;
    let (_first, from) = served(wallet.storage().clone(), root.clone()).await;
    let (_second, to) = served(second.clone(), root).await;
    let chunk = from.get_sync_chunk(chunk_args(identity)).await.unwrap();
    to.process_sync_chunk(chunk_args(identity), chunk)
        .await
        .unwrap();
    assert_copied_whole(&wallet, second, &lost, &held).await;
}

/// One whole sync of `identity`'s rows, `from` to `to`.
async fn copy(from: &impl WalletStorageSync, to: &impl WalletStorageSync, identity: &str) {
    let chunk = from.get_sync_chunk(chunk_args(identity)).await.unwrap();
    to.process_sync_chunk(chunk_args(identity), chunk)
        .await
        .unwrap();
}

/// `from` and `to` read and write the stores of `wallet` and `second`. The
/// second takes a long script, the first loses the transaction's bytes, and
/// the output's newer row then comes with no script: the second keeps its own.
async fn assert_a_held_script_is_kept(
    wallet: &TestWallet,
    txid: &str,
    second: &StorageSqlx,
    from: &impl WalletStorageSync,
    to: &impl WalletStorageSync,
) {
    let (first, identity) = (wallet.storage(), wallet.identity_key());
    copy(from, to, identity).await;
    let held = row(second, txid, 0).await;
    assert_eq!((held.0, held.1), (Some(12_000), Some(12_000)));

    forget_bytes(first, txid).await;
    let later = Utc::now() + chrono::Duration::seconds(1);
    for change in [
        "UPDATE outputs SET custom_instructions = 'changed', updated_at = ? WHERE txid = ?",
        "UPDATE transactions SET updated_at = ? WHERE txid = ?",
    ] {
        sqlx::query(change)
            .bind(later)
            .bind(txid)
            .execute(first.writer())
            .await
            .unwrap();
    }
    copy(from, to, identity).await;

    let merged: Option<String> =
        sqlx::query_scalar("SELECT custom_instructions FROM outputs WHERE txid = ? AND vout = 0")
            .bind(txid)
            .fetch_one(second.pool())
            .await
            .unwrap();
    assert_eq!(merged.as_deref(), Some("changed"), "the newer row merged");
    assert_eq!(row(second, txid, 0).await, held, "the held script");

    // The row alone answers it, with no bytes in the second store either.
    forget_bytes(second, txid).await;
    let (user, _) = second.find_or_insert_user(identity).await.unwrap();
    let auth = AuthId::with_user_id(identity, user.user_id);
    assert!(listed(second, &auth, txid).await == [Some(long_lock(12_000))]);
}

/// A backup keeps a script its source no longer holds.
#[tokio::test]
async fn a_row_synced_without_its_script_leaves_the_held_script() {
    let (_dir, wallet, txid) = made(vec![long_lock(12_000)]).await;
    let second = empty_second(wallet.identity_key()).await;
    assert_a_held_script_is_kept(&wallet, &txid, &second, wallet.storage(), &second).await;
}

/// The same with each store behind a server.
#[cfg(feature = "remote")]
#[tokio::test]
async fn a_row_synced_through_the_client_without_its_script_leaves_the_held_script() {
    use super::remote_refusal_tests::served;
    let (_dir, wallet, txid) = made(vec![long_lock(12_000)]).await;
    let root = wallet.proto_wallet.key_deriver().root_key().clone();
    let second = empty_second(wallet.identity_key()).await;
    let (_first, from) = served(wallet.storage().clone(), root.clone()).await;
    let (_second, to) = served(second.clone(), root).await;
    assert_a_held_script_is_kept(&wallet, &txid, &second, &from, &to).await;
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

/// Sets the place `txid.vout`'s row gives its script in the bytes.
pub(super) async fn place(
    store: &StorageSqlx,
    txid: &str,
    vout: u32,
    offset: Option<i64>,
    length: Option<i64>,
) {
    sqlx::query(
        "UPDATE outputs SET script_offset = ?, script_length = ? WHERE txid = ? AND vout = ?",
    )
    .bind(offset)
    .bind(length)
    .bind(txid)
    .bind(vout)
    .execute(store.writer())
    .await
    .unwrap();
}

/// The script is found by the bytes: whatever place the row gives, the answer
/// is the locking script of the row's own output, from every reader.
#[tokio::test]
async fn the_bytes_say_which_script_an_output_has_and_not_its_row() {
    let lock = long_lock(12_000);
    let (_dir, wallet, txid) = made(vec![lock.clone(), long_lock(12_500), vec![0x51]]).await;
    let (store, auth) = (wallet.storage(), auth(&wallet));
    let (_, length, offset) = row(store, &txid, 0).await;
    let (_, other_length, other_offset) = row(store, &txid, 1).await;
    let (length, offset) = (length.unwrap(), offset.unwrap());
    let (other_length, other_offset) = (other_length.unwrap(), other_offset.unwrap());
    let max = i64::from(i32::MAX);
    let tampers = [
        ("another output's script", other_offset, other_length),
        ("another output's offset", other_offset, length),
        ("an offset inside the script", offset + 5, length),
        ("a length one short", offset, length - 1),
        ("a length one long", offset, length + 1),
        ("a length of zero", offset, 0),
        ("a negative length", offset, -1),
        ("a huge length", offset, max),
        ("an offset of zero", 0, length),
        ("a negative offset", -1, length),
        ("an offset past the end", 1_000_000, length),
        ("a huge offset", max, max),
    ];
    let mut wrong = Vec::new();
    for (case, offset, length) in tampers {
        place(store, &txid, 0, Some(offset), Some(length)).await;
        let scripts = listing(OutputInclude::LockingScripts);
        let answer = match store.list_outputs(&auth, scripts).await {
            Ok(listed) => {
                let mut outputs = listed.outputs.into_iter();
                let own = outputs.find(|o| o.outpoint.vout == 0).unwrap();
                let script = own.locking_script.unwrap();
                let whose = if script == lock {
                    "its own"
                } else {
                    "OTHER BYTES"
                };
                format!("{} bytes, {whose}", script.len())
            }
            Err(refused) => refused.to_string(),
        };
        println!("{case}: {answer}");
        if answer != "12000 bytes, its own" {
            wrong.push(case);
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
    for (_, offset, length) in tampers {
        place(store, &txid, 0, Some(offset), Some(length)).await;
        assert_readers_answer(&wallet, &txid, &lock).await;
        assert_eq!(
            row(store, &txid, 0).await,
            (None, Some(length), Some(offset)),
            "the row is left as stored"
        );
    }

    // Judged, listed and asked about with its own script, whatever the row says.
    place(store, &txid, 0, Some(other_offset), Some(other_length)).await;
    let spender = spend(&wallet, &[(&txid, 0)]).await.unwrap();
    let actions = store.list_actions(&auth, listed_actions(false)).await;
    let actions = actions.unwrap().actions;
    let action = actions.iter().find(|a| a.txid == spender).unwrap();
    let mut inputs = action.inputs.as_ref().unwrap().iter();
    let input = inputs.find(|i| i.source_outpoint.txid == txid).unwrap();
    assert!(input.source_locking_script == Some(lock));
    fail(store, &spender).await;
    wallet.services().reset_history();
    store
        .recheck_locked_inputs(wallet.services(), 20, false)
        .await
        .unwrap();
    assert_eq!(asked(wallet.services(), &txid), ["script_len=12000"]);
}

/// A place no `i32` holds: the readers that answer no place give the script,
/// and the ones that carry the place refuse by name, without a panic.
#[tokio::test]
async fn a_place_out_of_range_is_an_error_that_names_the_row() {
    let lock = long_lock(12_000);
    let (_dir, wallet, txid) = made(vec![lock.clone()]).await;
    let (store, auth) = (wallet.storage(), auth(&wallet));
    let id = row_id(store, &txid, 0).await;
    let huge = i64::MAX;
    for (column, offset, length) in [
        ("script_length", 164, huge),
        ("script_offset", huge, 12_000),
        ("script_length", huge, i64::MIN),
    ] {
        place(store, &txid, 0, Some(offset), Some(length)).await;
        assert!(listed(store, &auth, &txid).await == [Some(lock.clone())]);
        let found = store.find_outputs(&auth, FindOutputsArgs::default()).await;
        assert!(found.unwrap_err().to_string().contains(column));
        spend(&wallet, &[(&txid, 0)]).await.unwrap_err();
        let chunk = store
            .get_sync_chunk(chunk_args(wallet.identity_key()))
            .await;
        let refused = chunk.unwrap_err().to_string();
        assert!(
            refused.contains(column) && refused.contains(&format!("output {id}")),
            "{refused}"
        );
    }
}

/// A transaction of 300 outputs, the long one first, in the middle and last,
/// its row pointing at its neighbour's script: each output its own.
#[tokio::test]
async fn each_of_300_outputs_has_its_own_script() {
    for long in [0_u32, 150, 299] {
        let mut locks: Vec<Vec<u8>> = (0..300_u16)
            .map(|i| vec![0x02, i.to_le_bytes()[0], i.to_le_bytes()[1], 0x75, 0x51])
            .collect();
        locks[long as usize] = long_lock(12_000);
        let (_dir, wallet) = funded(3).await;
        let mut args = action(locks.clone(), None);
        for output in args.outputs.as_mut().unwrap() {
            output.satoshis = 1;
        }
        let made = wallet.create_action(args, Some(ORIGINATOR)).await.unwrap();
        let txid = made.txid.unwrap().to_string();
        let store = wallet.storage();
        let (_, length, offset) = row(store, &txid, long).await;
        assert_eq!(length, Some(12_000));
        let near = if long == 0 { 1 } else { long - 1 };
        let (_, near_length, near_offset) = row(store, &txid, near).await;
        for (offset, length) in [(offset, length), (near_offset, near_length)] {
            place(store, &txid, long, offset, length).await;
            for (vout, lock) in locks.iter().enumerate() {
                let found = store
                    .find_output_by_outpoint(wallet.user_id, &txid, vout as u32)
                    .await;
                let script = found.unwrap().unwrap().locking_script.unwrap();
                assert!(script == *lock, "long at {long}: output {vout}");
            }
        }
    }
}

/// An output the transaction does not have, and bytes that hash to the txid
/// and are no transaction: the script is not held, and the error names it.
#[tokio::test]
async fn an_output_the_bytes_do_not_have_is_not_held() {
    let (_dir, wallet, txid) = made(vec![long_lock(12_000)]).await;
    let (store, auth) = (wallet.storage(), auth(&wallet));
    let id = row_id(store, &txid, 0).await;
    let outputs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM outputs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let refusal = |outpoint: String| {
        format!(
            "Storage error: the locking script of output {outpoint} is not held: \
             neither its row nor the transaction's bytes in this store give it"
        )
    };
    let answer = || async {
        let scripts = listing(OutputInclude::LockingScripts);
        store
            .list_outputs(&auth, scripts)
            .await
            .map(|listed| listed.outputs[0].locking_script.as_ref().unwrap().len())
            .map_err(|refused| refused.to_string())
    };
    for vout in [outputs, outputs + 1, i64::from(i32::MAX)] {
        sqlx::query("UPDATE outputs SET vout = ? WHERE output_id = ?")
            .bind(vout)
            .bind(id)
            .execute(store.writer())
            .await
            .unwrap();
        assert_eq!(answer().await, Err(refusal(format!("{txid}.{vout}"))));
    }

    let no_transaction = vec![0x02; 20_000];
    let mut hash = bsv_rs::primitives::hash::sha256d(&no_transaction);
    hash.reverse();
    let other = hex::encode(hash);
    for (change, bytes) in [
        (
            "UPDATE outputs SET vout = 0, txid = ?1 WHERE txid = ?2 AND vout = 2147483647",
            false,
        ),
        (
            "UPDATE transactions SET txid = ?1, raw_tx = ?3 WHERE txid = ?2",
            true,
        ),
    ] {
        let change = sqlx::query(change).bind(&other).bind(&txid);
        let change = if bytes {
            change.bind(&no_transaction)
        } else {
            change
        };
        change.execute(store.writer()).await.unwrap();
    }
    assert_eq!(answer().await, Err(refusal(format!("{other}.0"))));
}

/// Two actions whose first outputs have long scripts, `first.0` of 12,000
/// bytes and `second.0` of 20,000.
async fn two_long() -> (tempfile::TempDir, TestWallet, String, String) {
    let (dir, wallet) = funded(6).await;
    let mut txids = Vec::new();
    for locks in [vec![long_lock(12_000), vec![0x51]], vec![long_lock(20_000)]] {
        let made = wallet.create_action(action(locks, None), Some(ORIGINATOR));
        txids.push(made.await.unwrap().txid.unwrap().to_string());
    }
    let second = txids.pop().unwrap();
    (dir, wallet, txids.pop().unwrap(), second)
}

/// `id`'s row made to name `txid`, its link to its transaction as it was.
async fn name_another(store: &StorageSqlx, id: i64, txid: &str) {
    sqlx::query("UPDATE outputs SET txid = ? WHERE output_id = ?")
        .bind(txid)
        .bind(id)
        .execute(store.writer())
        .await
        .unwrap();
}

fn not_held(outpoint: &str) -> String {
    format!(
        "Storage error: the locking script of output {outpoint} is not held: \
         neither its row nor the transaction's bytes in this store give it"
    )
}

/// What each reader answers about the script of the row `id`, whose own txid
/// is `other` and whose transaction is another: the error, or its length.
async fn answers_of_row(
    store: &StorageSqlx,
    auth: &AuthId,
    id: i64,
    other: &str,
) -> Vec<(&'static str, Answer)> {
    let user_id = auth.user_id.unwrap();
    let said = |script: Option<Vec<u8>>| format!("{:?} bytes", script.map(|s| s.len()));
    let scripts = listing(OutputInclude::LockingScripts);
    let listed = store.list_outputs(auth, scripts).await;
    let found = store.find_outputs(auth, FindOutputsArgs::default()).await;
    let by_outpoint = store.find_output_by_outpoint(user_id, other, 0).await;
    let actions = store.list_actions(auth, listed_actions(true)).await;
    vec![
        (
            "listOutputs",
            listed
                .map(|l| said(l.outputs[0].locking_script.clone()))
                .map_err(|e| e.to_string()),
        ),
        (
            "find_outputs",
            found
                .map(|f| {
                    let row = f.into_iter().find(|o| o.output_id == id);
                    said(row.unwrap().locking_script)
                })
                .map_err(|e| e.to_string()),
        ),
        (
            "by outpoint",
            by_outpoint
                .map(|o| said(o.unwrap().locking_script))
                .map_err(|e| e.to_string()),
        ),
        (
            "listActions, outputs",
            actions
                .map(|_| "every script".to_string())
                .map_err(|e| e.to_string()),
        ),
    ]
}

/// A row that names one transaction and links to another is not believed: its
/// script is not held, and the error names the output of the transaction it
/// links to, from every reader, here and in a store that took the chunk.
#[tokio::test]
async fn a_row_that_names_two_transactions_has_no_script_to_answer() {
    let unknown = "ab".repeat(32);
    for held in [true, false] {
        let (_dir, wallet, first, second) = two_long().await;
        let other = if held { &second } else { &unknown };
        let (store, auth) = (wallet.storage(), auth(&wallet));
        let id = row_id(store, &first, 0).await;
        name_another(store, id, other).await;
        let want = Err(not_held(&format!("{first}.0")));
        let mut wrong = Vec::new();
        let mut judge = |place: &str, answers: Vec<(&str, Answer)>| {
            for (reader, answer) in answers {
                println!("{place}, {reader}: {answer:?}");
                if answer != want {
                    wrong.push(format!("{place}, {reader}"));
                }
            }
        };
        judge("here", answers_of_row(store, &auth, id, other).await);

        let identity = wallet.identity_key();
        let chunk = store.get_sync_chunk(chunk_args(identity)).await.unwrap();
        let sent = chunk.outputs.as_ref().unwrap();
        let row = sent.iter().find(|o| o.output_id == id).unwrap();
        let carried = row.locking_script.as_ref().map(Vec::len);
        let (copy, copy_auth) = synced(identity, chunk).await;
        let copied: i64 = sqlx::query_scalar(
            "SELECT o.output_id FROM outputs o JOIN transactions t USING (transaction_id) \
             WHERE t.txid = ? AND o.vout = 0",
        )
        .bind(&first)
        .fetch_one(copy.pool())
        .await
        .unwrap();
        judge(
            "the copy",
            answers_of_row(&copy, &copy_auth, copied, other).await,
        );

        // A spend of the outpoint the row names is refused by name.
        let spent = spend(&wallet, &[(other, 0)]).await;
        println!("createAction: {spent:?}");
        if !spent.is_err_and(|e| e.to_string().contains(&format!("{other}.0"))) {
            wrong.push("createAction".to_string());
        }
        assert!(wrong.is_empty(), "held {held}: {wrong:#?}");
        assert_eq!(carried, None, "the chunk carries the row as stored");
    }
}

/// The source script of an input whose coin's row was damaged after its spend.
#[tokio::test]
async fn an_input_whose_row_names_two_transactions_has_no_source_script() {
    let (_dir, wallet, first, second) = two_long().await;
    let (store, auth) = (wallet.storage(), auth(&wallet));
    spend(&wallet, &[(&first, 0)]).await.unwrap();
    name_another(store, row_id(store, &first, 0).await, &second).await;
    let answer = store.list_actions(&auth, listed_actions(false));
    let answered = answer.await.map(|listed| {
        let inputs = listed.actions.into_iter().flat_map(|a| a.inputs);
        let scripts = inputs.flatten().filter_map(|i| i.source_locking_script);
        scripts.map(|script| script.len()).max()
    });
    assert_eq!(
        answered.map_err(|e| e.to_string()),
        Err(not_held(&format!("{first}.0")))
    );
}

/// The wallet's own coin whose row names another coin's transaction: neither
/// signed when it is offered nor allocated as change.
#[tokio::test]
async fn a_change_coin_that_names_two_transactions_is_not_taken() {
    let mut wrong = Vec::new();
    for offered in [true, false] {
        let (_dir, wallet) = wallet().await;
        let store = wallet.storage();
        let coin = fund_tagged(&wallet, &own_lock(&wallet), 0).await;
        let other = fund_tagged(&wallet, &own_lock(&wallet), 1).await;
        let other: String = sqlx::query_scalar(
            "UPDATE outputs SET spendable = 0 WHERE output_id = ? RETURNING txid",
        )
        .bind(other)
        .fetch_one(store.writer())
        .await
        .unwrap();
        let (own, vout): (String, i64) = sqlx::query_as(
            "UPDATE outputs SET locking_script = NULL WHERE output_id = ? RETURNING txid, vout",
        )
        .bind(coin)
        .fetch_one(store.writer())
        .await
        .unwrap();
        name_another(store, coin, &other).await;
        let answer = if offered {
            let args = action(vec![vec![0x51]], None);
            wallet
                .create_action_offering(args, Some(ORIGINATOR), &[coin], &[coin])
                .await
                .map(|_| ())
                .map_err(|e| e.to_string())
        } else {
            let basket = store
                .find_or_create_default_basket(wallet.user_id)
                .await
                .unwrap();
            store
                .allocate_change_input(wallet.user_id, basket.basket_id, 1_000, false, 0)
                .await
                .map(|_| ())
                .map_err(|e| e.to_string())
        };
        println!("offered {offered}: {answer:?}");
        let named = not_held(&format!("{own}.{vout}"));
        if !answer.is_err_and(|refused| refused.contains(&named)) {
            wrong.push(offered);
        }
    }
    assert!(wrong.is_empty(), "offered: {wrong:?}");
}

/// The locked inputs' re-check asks nobody about a coin whose row names two
/// transactions, and keeps it.
#[tokio::test]
async fn the_locked_inputs_review_asks_nobody_about_a_row_that_names_two_transactions() {
    let (_dir, wallet, first, second) = two_long().await;
    let store = wallet.storage();
    let id = row_id(store, &first, 0).await;
    let spender = spend(&wallet, &[(&first, 0)]).await.unwrap();
    fail(store, &spender).await;
    name_another(store, id, &second).await;
    wallet.services().reset_history();
    let report = store
        .recheck_locked_inputs(wallet.services(), 20, false)
        .await
        .unwrap();
    let nobody: [&str; 0] = [];
    assert_eq!(asked(wallet.services(), &first), nobody);
    assert_eq!(asked(wallet.services(), &second), nobody);
    let check = report.checks.iter().find(|c| c.output_id == id).unwrap();
    assert_eq!(check.verdict, crate::LockedInputVerdict::Unknown);
}

/// So does the walk of a dead chain, and so does the unfail task's try of a
/// withheld output.
#[tokio::test]
async fn the_other_reviews_ask_nobody_about_a_row_that_names_two_transactions() {
    let nobody: [&str; 0] = [];
    let (_dir, wallet, first, second) = two_long().await;
    let store = wallet.storage();
    let id = row_id(store, &first, 0).await;
    let done = wallet
        .create_action(action(vec![vec![0x61]], None), Some(ORIGINATOR))
        .await
        .unwrap();
    let root = done.txid.unwrap().to_string();
    spend(&wallet, &[(&root, 0), (&first, 0)]).await.unwrap();
    name_another(store, id, &second).await;
    wallet.services().reset_history();
    let root_id = sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE txid = ?")
        .bind(&root)
        .fetch_one(store.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE transactions SET status = 'failed' WHERE txid = ?")
        .bind(&root)
        .execute(store.writer())
        .await
        .unwrap();
    store
        .retire_poisoned_descendants(Some(wallet.services()), root_id)
        .await
        .unwrap();
    let dead_chain = [&first, &second].map(|txid| asked(wallet.services(), txid));
    let locked: bool = sqlx::query_scalar(
        "SELECT spendable = 0 AND spent_by IS NOT NULL FROM outputs WHERE output_id = ?",
    )
    .bind(id)
    .fetch_one(store.pool())
    .await
    .unwrap();

    let (_dir, wallet, first, second) = two_long().await;
    let store = wallet.storage();
    let id = row_id(store, &first, 0).await;
    let services = withhold(store, &first).await;
    name_another(store, id, &second).await;
    store.un_fail().await.unwrap();
    let withheld = [&first, &second].map(|txid| asked(&services, txid));
    println!("the dead chain: {dead_chain:?}, withheld: {withheld:?}");
    assert_eq!(dead_chain, [nobody, nobody], "the dead chain");
    assert_eq!(withheld, [nobody, nobody], "withheld");
    assert!(locked, "the coin stays locked");
}

/// 100 long scripts of 10 transactions, their rows interleaved: each reader
/// reads and hashes each transaction's bytes once a call, and so does a
/// `createAction` that spends them all.
#[tokio::test]
async fn a_call_reads_each_transactions_bytes_once() {
    use crate::storage::sqlx::kept_script::READS;
    let (_dir, wallet) = funded(12).await;
    let mut locks = std::collections::HashMap::new();
    let mut txids = Vec::new();
    for n in 0..10 {
        let ten: Vec<_> = (0..10).map(|i| long_lock(10_001 + 10 * n + i)).collect();
        let done = wallet.create_action(action(ten.clone(), None), Some(ORIGINATOR));
        let txid = done.await.unwrap().txid.unwrap().to_string();
        for (vout, lock) in ten.into_iter().enumerate() {
            locks.insert((txid.clone(), vout as u32), lock);
        }
        txids.push(txid);
    }
    let (store, auth) = (wallet.storage(), auth(&wallet));
    // The rows' order, by id and by date: output 0 of each, output 1 of each.
    let base = Utc::now();
    let mut coins = Vec::new();
    for vout in 0..10_u32 {
        for txid in &txids {
            let nth = coins.len() as i64;
            sqlx::query(
                "UPDATE outputs SET output_id = ?, updated_at = ? WHERE txid = ? AND vout = ?",
            )
            .bind(100_000 + nth)
            .bind(base + chrono::Duration::seconds(nth))
            .bind(txid)
            .bind(vout)
            .execute(store.writer())
            .await
            .unwrap();
            coins.push((txid.as_str(), vout));
        }
    }
    let whole = |txid: &str, vout: u32, script: Option<&Vec<u8>>| {
        locks
            .get(&(txid.to_string(), vout))
            .is_none_or(|lock| Some(lock) == script)
    };

    let mut reads = Vec::new();
    READS.set(0);
    let scripts = listing(OutputInclude::LockingScripts);
    let page = store.list_outputs(&auth, scripts).await.unwrap().outputs;
    reads.push(("listOutputs", READS.replace(0)));
    assert_eq!(page.len(), 100);
    assert!(page.iter().all(|o| whole(
        &o.outpoint.txid.to_string(),
        o.outpoint.vout,
        o.locking_script.as_ref()
    )));

    let found = store.find_outputs(&auth, FindOutputsArgs::default()).await;
    reads.push(("find_outputs", READS.replace(0)));
    assert!(found.unwrap().iter().all(|o| whole(
        &o.txid,
        o.vout as u32,
        o.locking_script.as_ref()
    )));

    let chunk = store
        .get_sync_chunk(chunk_args(wallet.identity_key()))
        .await
        .unwrap();
    reads.push(("the sync chunk", READS.replace(0)));
    assert!(chunk.outputs.unwrap().iter().all(|o| whole(
        &o.txid,
        o.vout as u32,
        o.locking_script.as_ref()
    )));

    spend(&wallet, &coins).await.unwrap();
    reads.push(("createAction", READS.replace(0)));
    let actions = store.list_actions(&auth, listed_actions(false)).await;
    reads.push(("listActions, inputs", READS.replace(0)));
    let actions = actions.unwrap().actions;
    let inputs = actions.iter().flat_map(|a| a.inputs.iter().flatten());
    assert!(inputs.clone().count() >= 100);
    assert!(inputs.clone().all(|i| whole(
        &i.source_outpoint.txid.to_string(),
        i.source_outpoint.vout,
        i.source_locking_script.as_ref()
    )));
    println!("{reads:?}");
    assert!(reads.iter().all(|(_, n)| *n == 10), "{reads:?}");
}
