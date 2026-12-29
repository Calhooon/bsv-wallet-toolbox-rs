//! #1091: `createAction` while the header service cannot be reached. A caller
//! of the `Wallet` receives a fault, by its type, never a refusal; nothing is written and the coin stays free, so
//! the same call succeeds once the headers answer. A root the headers refuse
//! stays the refusal it was, its text unchanged.

use super::busy_door_tests::{above_genesis, fund_tagged, own_lock, store_snapshot, wallet};
use super::named_input_tests::{
    named_input_scene, payment, script_for_create_action, NamedInputScene, ORIGINATOR,
};
use super::own_word_tests::supply_source;
use super::Wallet;
use crate::services::mock::MockWalletServices;
use crate::StorageSqlx;
use bsv_rs::script::{LockingScript, ProtocolEra, UnlockingScript};
use bsv_rs::transaction::{
    Beef, ChainTracker, ChainTrackerError, MerklePath, Transaction, TransactionInput,
    TransactionOutput,
};
use bsv_rs::wallet::{CreateActionArgs, CreateActionInput, Outpoint, WalletInterface};
use bsv_rs::{TransportFault, WalletFaultFamily, WalletRefusalClass};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

type Answer = Result<bool, ChainTrackerError>;

/// Answers each question with the next of `answers`, the last one for good.
struct Scripted {
    answers: Mutex<VecDeque<Answer>>,
    asked: Mutex<Vec<u32>>,
}

impl Scripted {
    fn new(answers: impl IntoIterator<Item = Answer>) -> Arc<Self> {
        Arc::new(Self {
            answers: Mutex::new(answers.into_iter().collect()),
            asked: Default::default(),
        })
    }
}

#[async_trait::async_trait]
impl ChainTracker for Scripted {
    async fn is_valid_root_for_height(&self, _root: &str, height: u32) -> Answer {
        self.asked.lock().unwrap().push(height);
        let mut answers = self.answers.lock().unwrap();
        match answers.len() {
            1 => answers[0].clone(),
            _ => answers.pop_front().unwrap(),
        }
    }

    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(880_000)
    }
}

/// The faults with no transport class.
fn plain_faults() -> [ChainTrackerError; 3] {
    [
        ChainTrackerError::NetworkError("no route".into()),
        ChainTrackerError::InvalidResponse("not a header".into()),
        ChainTrackerError::Other("unavailable".into()),
    ]
}

/// The faults that carry one, each with the status its answer had.
fn transport_faults() -> [(TransportFault, Option<u16>); 3] {
    let limited = TransportFault::RateLimited {
        retry_after_ms: Some(7_000),
    };
    [
        (TransportFault::NeverSent, None),
        (TransportFault::MayHaveBeenReceived, Some(503)),
        (limited, Some(429)),
    ]
}

/// The wallet's `createAction` on `args` with the store's tracker answering
/// `answers`: the error, the store as it was and nothing posted.
async fn refused(
    wallet: &Wallet<StorageSqlx, MockWalletServices>,
    args: &CreateActionArgs,
    answers: impl IntoIterator<Item = Answer>,
    height: u32,
) -> bsv_rs::Error {
    let tracker = Scripted::new(answers);
    wallet.storage().set_chain_tracker(tracker.clone()).await;
    wallet.services().reset_history();
    let before = store_snapshot(wallet).await;
    let error = wallet
        .create_action(args.clone(), Some(ORIGINATOR))
        .await
        .expect_err("a root was not confirmed");
    let after = store_snapshot(wallet).await;
    assert_eq!(after, before, "nothing written, the coin free: {error}");
    assert_eq!(wallet.services().call_count("post_beef"), 0);
    let asked = tracker.asked.lock().unwrap().clone();
    assert!(!asked.is_empty(), "the tracker was asked: {error}");
    assert!(asked.iter().all(|h| *h == height), "{asked:?}");
    error
}

/// Every fault reaches the caller as a fault, and `args` succeeds once the
/// tracker answers.
async fn faults_then_created(
    wallet: &Wallet<StorageSqlx, MockWalletServices>,
    args: &CreateActionArgs,
    height: u32,
) {
    for fault in plain_faults() {
        let want = format!("Service error: ChainTracker verification failed: {fault}");
        let error = refused(wallet, args, [Err(fault)], height).await;
        let bsv_rs::Error::WalletFault(told) = &error else {
            panic!("expected a service fault, got {error:?}");
        };
        assert_eq!(told.family, WalletFaultFamily::Service);
        assert_eq!(told.message, want);
    }
    for (fault, status) in transport_faults() {
        let answer = Err(ChainTrackerError::TransportFault {
            fault,
            status,
            detail: "headers unavailable".into(),
        });
        let error = refused(wallet, args, [answer], height).await;
        let bsv_rs::Error::TransportFault {
            fault: told,
            status: told_status,
            detail,
        } = &error
        else {
            panic!("expected the transport fault, got {error:?}");
        };
        assert_eq!((*told, *told_status), (fault, status));
        assert_eq!(detail, "headers unavailable");
    }
    let tracker = Scripted::new([Ok(true)]);
    wallet.storage().set_chain_tracker(tracker).await;
    let made = wallet.create_action(args.clone(), Some(ORIGINATOR)).await;
    assert!(made.unwrap().txid.is_some(), "the same call, asked again");
}

/// The refusal of today: class `InvalidParameter`, the text naming the root
/// and its height.
fn assert_refused_root(error: &bsv_rs::Error, root: &str, height: u32) {
    let bsv_rs::Error::WalletRefusal { class, message } = error else {
        panic!("expected a refusal, got {error:?}");
    };
    assert_eq!(*class, WalletRefusalClass::InvalidParameter);
    assert_eq!(
        *message,
        format!("Validation error: inputBEEF: invalid merkle root {root} at height {height}")
    );
}

/// The caller's coin, its proven source in `inputBEEF` alone.
async fn caller_scene() -> (NamedInputScene, CreateActionArgs, u32) {
    let scene = named_input_scene().await;
    let mut args = payment(1_000);
    args.input_beef = Some(supply_source(&scene).await);
    let script = script_for_create_action(&scene);
    args.inputs = Some(vec![scene.caller_input(
        Some(script),
        None,
        "caller supplied the source bytes",
    )]);
    (scene, args, ProtocolEra::MAINNET_GENESIS_HEIGHT + 100)
}

/// A root of the caller's own `inputBEEF`, asked ahead of any pick.
#[tokio::test]
async fn create_answers_a_fault_for_a_caller_root_nobody_could_look_up() {
    let (scene, args, height) = caller_scene().await;
    faults_then_created(&scene.wallet, &args, height).await;
}

#[tokio::test]
async fn create_refuses_a_caller_root_the_headers_refuse() {
    let (scene, args, height) = caller_scene().await;
    let error = refused(&scene.wallet, &args, [Ok(false)], height).await;
    assert_refused_root(&error, &scene.input.source_txid, height);
}

/// A root of the assembled bundle: the wallet's own coin, its stored proof.
#[tokio::test]
async fn create_answers_a_fault_for_an_assembled_root_nobody_could_look_up() {
    let (_dir, wallet) = wallet().await;
    fund_tagged(&wallet, &own_lock(&wallet), 1).await;
    let height = above_genesis(&wallet, 1);
    faults_then_created(&wallet, &payment(1_000), height).await;
}

/// The walk leaves out a stored proof the headers refuse, so an assembled
/// root of the wallet's own coin is refused only where the no is heard by the
/// bundle's own question alone, the walk's before and after it unanswered.
#[tokio::test]
async fn create_refuses_an_assembled_root_the_headers_refuse() {
    let (_dir, wallet) = wallet().await;
    fund_tagged(&wallet, &own_lock(&wallet), 1).await;
    let height = above_genesis(&wallet, 1);
    let root: String = sqlx::query_scalar("SELECT merkle_root FROM proven_txs WHERE height = ?")
        .bind(height)
        .fetch_one(wallet.storage().pool())
        .await
        .unwrap();
    let silent = || Err(ChainTrackerError::Other("unavailable".into()));
    let answers = [silent(), silent(), Ok(false), silent()];
    let error = refused(&wallet, &payment(1_000), answers, height).await;
    assert_refused_root(&error, &root, height);
}

/// The wallet's only coin, unproven, its parent's bytes and proof in the
/// coin's stored bundle and nowhere else: the outpoint, the parent's txid and
/// the proof's height. With `other_parent`, the coin spends a second
/// transaction too, which neither the bundle nor the store holds.
async fn bundled_parent_scene(
    wallet: &Wallet<StorageSqlx, MockWalletServices>,
    other_parent: Option<&str>,
) -> (String, String, u32) {
    let spending = |sources: &[(&str, u32)]| {
        let mut tx = Transaction::new();
        for (txid, vout) in sources {
            let mut input = TransactionInput::new(crate::tid(txid), *vout);
            input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
            tx.inputs_mut().push(input);
        }
        tx.outputs_mut().push(TransactionOutput {
            satoshis: Some(100_000),
            locking_script: LockingScript::from_binary(&own_lock(wallet)).unwrap(),
            change: false,
        });
        tx
    };
    let output_id = fund_tagged(wallet, &own_lock(wallet), 1).await;
    let height = above_genesis(wallet, 1);
    let parent = spending(&[(&format!("{:064x}", 77), 0xffff_ffff)]);
    let mut sources = vec![(parent.id(), 0)];
    sources.extend(other_parent.map(|txid| (txid.to_string(), 0)));
    let sources: Vec<(&str, u32)> = sources.iter().map(|(t, v)| (t.as_str(), *v)).collect();
    let coin = spending(&sources);
    let mut bundle = Beef::new();
    let proof = MerklePath::from_coinbase_txid(crate::tid(&parent.id()), height);
    let proof = bundle.merge_bump(proof);
    bundle
        .merge_raw_tx(parent.to_binary(), Some(proof))
        .unwrap();
    let writer = wallet.storage().writer();
    sqlx::query("DELETE FROM proven_txs")
        .execute(writer)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE transactions SET status = 'unproven', txid = ?, raw_tx = ?, input_beef = ?",
    )
    .bind(coin.id())
    .bind(coin.to_binary())
    .bind(bundle.to_binary().unwrap())
    .execute(writer)
    .await
    .unwrap();
    sqlx::query("UPDATE outputs SET txid = ? WHERE output_id = ?")
        .bind(coin.id())
        .bind(output_id)
        .execute(writer)
        .await
        .unwrap();
    (format!("{}.0", coin.id()), parent.id(), height)
}

/// The refusal of a coin whose stored ancestry lacks `missing`.
fn assert_unspendable(error: &bsv_rs::Error, outpoint: &str, missing: &str) {
    let bsv_rs::Error::WalletRefusal { class, message } = error else {
        panic!("expected a refusal, got {error:?}");
    };
    assert_eq!(*class, WalletRefusalClass::InvalidOperation);
    assert_eq!(
        *message,
        format!(
            "Unspendable coin: {outpoint}: its stored ancestry is incomplete, ancestor(s) not \
             stored: [{missing}]; createAction fetches none, and the wallet's other coins do not \
             cover the action"
        )
    );
}

/// An unproven coin whose ancestor's bytes and proof are in its stored bundle
/// alone: the root nobody could look up is no word on the coin.
#[tokio::test]
async fn create_answers_a_fault_for_a_bundled_root_nobody_could_look_up() {
    let (_dir, wallet) = wallet().await;
    let (_, _, height) = bundled_parent_scene(&wallet, None).await;
    faults_then_created(&wallet, &payment(1_000), height).await;
}

#[tokio::test]
async fn create_refuses_a_coin_whose_bundled_root_the_headers_refuse() {
    let (_dir, wallet) = wallet().await;
    let (outpoint, parent, height) = bundled_parent_scene(&wallet, None).await;
    let error = refused(&wallet, &payment(1_000), [Ok(false)], height).await;
    assert_unspendable(&error, &outpoint, &parent);
}

/// One answer lost and the next heard is still nobody's no to the coin.
#[tokio::test]
async fn create_answers_the_fault_when_the_bundled_root_is_confirmed_a_question_later() {
    let (_dir, wallet) = wallet().await;
    let (_, _, height) = bundled_parent_scene(&wallet, None).await;
    let silent = Err(ChainTrackerError::Other("unavailable".into()));
    let error = refused(&wallet, &payment(1_000), [silent, Ok(true)], height).await;
    assert!(matches!(error, bsv_rs::Error::WalletFault(_)), "{error:?}");
}

/// The coin lacks an ancestor whatever the headers would say: the refusal.
#[tokio::test]
async fn create_refuses_a_coin_that_lacks_an_ancestor_while_the_headers_are_silent() {
    let (_dir, wallet) = wallet().await;
    let gone = "ee".repeat(32);
    let (outpoint, parent, height) = bundled_parent_scene(&wallet, Some(&gone)).await;
    let silent = Err(ChainTrackerError::Other("unavailable".into()));
    let error = refused(&wallet, &payment(1_000), [silent], height).await;
    let bsv_rs::Error::WalletRefusal { message, .. } = &error else {
        panic!("expected a refusal, got {error:?}");
    };
    let named = |a: &str, b: &str| message.contains(&format!("[{a},{b}]"));
    assert!(message.starts_with(&format!("Unspendable coin: {outpoint}: ")));
    assert!(named(&gone, &parent) || named(&parent, &gone), "{message}");
}

/// The same coin named by the caller, with no `inputBEEF`: the fault, and the
/// refusal of today where the headers refuse the root.
#[tokio::test]
async fn create_answers_a_fault_for_a_named_coin_with_a_bundled_root() {
    let (_dir, wallet) = wallet().await;
    let (outpoint, parent, height) = bundled_parent_scene(&wallet, None).await;
    // The caller's to name: a coin of no basket, not the wallet's change.
    sqlx::query("UPDATE outputs SET change = 0, type = 'custom', purpose = '', basket_id = NULL")
        .execute(wallet.storage().writer())
        .await
        .unwrap();
    let mut args = payment(1_000);
    args.inputs = Some(vec![CreateActionInput {
        outpoint: Outpoint::from_string(&outpoint).unwrap(),
        input_description: "the wallet's own coin".into(),
        unlocking_script: None,
        unlocking_script_length: Some(107),
        sequence_number: None,
    }]);
    let silent = Err(ChainTrackerError::Other("unavailable".into()));
    let error = refused(&wallet, &args, [silent], height).await;
    assert!(matches!(error, bsv_rs::Error::WalletFault(_)), "{error:?}");
    let error = refused(&wallet, &args, [Ok(false)], height).await;
    let bsv_rs::Error::WalletRefusal { class, message } = &error else {
        panic!("expected a refusal, got {error:?}");
    };
    assert_eq!(*class, WalletRefusalClass::InvalidParameter);
    assert!(message.contains(&format!("fetches none: [{parent}]")));
}

/// The parent's own row reads `failed` while the bundle proves it: with the
/// headers silent that row is reached only because the proof was not read.
#[tokio::test]
async fn create_answers_a_fault_for_a_bundled_root_over_a_failed_row() {
    let (_dir, wallet) = wallet().await;
    let (_, parent, height) = bundled_parent_scene(&wallet, None).await;
    sqlx::query(
        "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, description, txid) \
         VALUES (?, 'failed', 'the-parent', 1, 0, 'the parent, ended', ?)",
    )
    .bind(wallet.user_id)
    .bind(&parent)
    .execute(wallet.storage().writer())
    .await
    .unwrap();
    let silent = Err(ChainTrackerError::Other("unavailable".into()));
    let error = refused(&wallet, &payment(1_000), [silent], height).await;
    assert!(matches!(error, bsv_rs::Error::WalletFault(_)), "{error:?}");
    let error = refused(&wallet, &payment(1_000), [Ok(false)], height).await;
    let bsv_rs::Error::WalletRefusal { message, .. } = &error else {
        panic!("expected a refusal, got {error:?}");
    };
    assert!(message.starts_with(&format!("Failed ancestor: {parent} ")));
}
