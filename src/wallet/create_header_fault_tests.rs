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
use crate::services::mock::{success_post_beef_result, MockResponse, MockWalletServices};
use crate::storage::{
    BroadcastOutcome, WalletStorageProvider, WalletStorageReader, WalletStorageWriter,
};
use crate::StorageSqlx;
use bsv_rs::script::{LockingScript, ProtocolEra, UnlockingScript};
use bsv_rs::transaction::{
    Beef, ChainTracker, ChainTrackerError, MerklePath, Transaction, TransactionInput,
    TransactionOutput,
};
use bsv_rs::wallet::{
    BasketInsertion, CreateActionArgs, CreateActionInput, InternalizeActionArgs, InternalizeOutput,
    Outpoint, SignActionArgs, SignActionSpend, WalletInterface, WalletPayment,
};
use bsv_rs::{TransportFault, WalletFaultFamily, WalletRefusalClass};
use std::collections::{HashMap, VecDeque};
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

/// How the wallet takes the coin of `bundled_parent_scene`: as a payment, its
/// change from then on, or into a basket, the caller's to name.
fn taken_as(wallet: &Wallet<StorageSqlx, MockWalletServices>, payment: bool) -> InternalizeOutput {
    let remittance = WalletPayment {
        derivation_prefix: "cHJlZml4".into(),
        derivation_suffix: "c3VmZml4".into(),
        sender_identity_key: wallet.identity_key().to_string(),
    };
    let insertion = BasketInsertion {
        basket: "kept".into(),
        custom_instructions: None,
        tags: None,
    };
    let protocol = ["basket insertion", "wallet payment"][usize::from(payment)];
    InternalizeOutput {
        output_index: 0,
        protocol: protocol.into(),
        payment_remittance: payment.then_some(remittance),
        insertion_remittance: (!payment).then_some(insertion),
    }
}

/// A transaction that spends output 0 of each of `sources`, its one output
/// of `satoshis` locked by `lock`.
fn spending(sources: &[&str], satoshis: u64, lock: LockingScript) -> Transaction {
    let mut tx = Transaction::new();
    for txid in sources {
        let mut input = TransactionInput::new(crate::tid(txid), 0);
        input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        tx.inputs_mut().push(input);
    }
    tx.outputs_mut().push(TransactionOutput {
        satoshis: Some(satoshis),
        locking_script: lock,
        change: false,
    });
    tx
}

/// A transaction only a bundle brings the wallet, by `tag`, and the height of
/// its proof. Anyone spends its output.
fn bundled_parent(
    wallet: &Wallet<StorageSqlx, MockWalletServices>,
    tag: u32,
) -> (Transaction, u32) {
    let lock = LockingScript::from_hex("7551").unwrap();
    let source = format!("{:064x}", 76 + tag);
    let parent = spending(&[&source], 300_000, lock);
    (parent, above_genesis(wallet, tag))
}

/// The bundle of `parents`, each with its proof.
fn bundle_of(parents: &[(Transaction, u32)]) -> Beef {
    let mut bundle = Beef::new();
    for (parent, height) in parents {
        let proof = MerklePath::from_coinbase_txid(crate::tid(&parent.id()), *height);
        let proof = bundle.merge_bump(proof);
        let raw = parent.to_binary();
        bundle.merge_raw_tx(raw, Some(proof)).unwrap();
    }
    bundle
}

/// The wallet's only coin, unproven, its parent's bytes and proof in the
/// coin's stored bundle and nowhere else: a payment received through the door
/// while the headers answered, which a node holds, so any action may spend it.
/// Answers the outpoint, the parent's txid and the proof's height.
async fn bundled_parent_scene(
    wallet: &Wallet<StorageSqlx, MockWalletServices>,
    payment: bool,
) -> (String, String, u32) {
    let (parent, height) = bundled_parent(wallet, 1);
    let lock = LockingScript::from_binary(&own_lock(wallet)).unwrap();
    let coin = spending(&[&parent.id()], 200_000, lock);
    let (parent_txid, txid) = (parent.id(), coin.id());
    let mut bundle = bundle_of(&[(parent, height)]);
    bundle.merge_raw_tx(coin.to_binary(), None).unwrap();

    // The door's post is answered with a node's word of the payment.
    let store = wallet.storage();
    let usual = store.get_services().unwrap();
    let held_by_a_node = success_post_beef_result("a node", &[&txid]);
    let door = MockWalletServices::builder()
        .post_beef_response(MockResponse::Success(vec![held_by_a_node]))
        .build();
    store.set_services(Arc::new(door));
    let args = InternalizeActionArgs {
        tx: bundle.to_binary_atomic(crate::tid(&txid)).unwrap(),
        outputs: vec![taken_as(wallet, payment)],
        description: "a payment received".into(),
        labels: None,
        seek_permission: None,
    };
    let taken = wallet.internalize_action(args, Some(ORIGINATOR)).await;
    assert!(taken.unwrap().accepted);
    store.set_services(usual);

    let elsewhere: i64 = sqlx::query_scalar(
        "SELECT (SELECT COUNT(*) FROM proven_txs) + \
         (SELECT COUNT(*) FROM transactions WHERE txid <> ? OR status <> 'unproven')",
    )
    .bind(&txid)
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(elsewhere, 0, "the coin's own row and no proof");
    (format!("{txid}.0"), parent_txid, height)
}

/// The input of an action that names `outpoint`, its script given later.
fn named(outpoint: &str) -> CreateActionInput {
    CreateActionInput {
        outpoint: Outpoint::from_string(outpoint).unwrap(),
        input_description: "a coin the caller names".into(),
        unlocking_script_length: Some(107),
        unlocking_script: None,
        sequence_number: None,
    }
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
    let (_, _, height) = bundled_parent_scene(&wallet, true).await;
    faults_then_created(&wallet, &payment(1_000), height).await;
}

#[tokio::test]
async fn create_refuses_a_coin_whose_bundled_root_the_headers_refuse() {
    let (_dir, wallet) = wallet().await;
    let (outpoint, parent, height) = bundled_parent_scene(&wallet, true).await;
    let error = refused(&wallet, &payment(1_000), [Ok(false)], height).await;
    assert_unspendable(&error, &outpoint, &parent);
}

/// One answer lost and the next heard is still nobody's no to the coin.
#[tokio::test]
async fn create_answers_the_fault_when_the_bundled_root_is_confirmed_a_question_later() {
    let (_dir, wallet) = wallet().await;
    let (_, _, height) = bundled_parent_scene(&wallet, true).await;
    let silent = Err(ChainTrackerError::Other("unavailable".into()));
    let error = refused(&wallet, &payment(1_000), [silent, Ok(true)], height).await;
    assert!(matches!(error, bsv_rs::Error::WalletFault(_)), "{error:?}");
}

/// The coin lacks an ancestor whatever the headers would say: the refusal.
/// The coin is the change of the wallet's own action over two transactions of
/// the caller's `inputBEEF`, one since lost from the bundle the store kept.
/// Such a bundle holds what the action spends and not the action, so what is
/// left of it still reads whole and its root is asked; a received payment's
/// carries the payment, and is found short before any root is.
#[tokio::test]
async fn create_refuses_a_coin_that_lacks_an_ancestor_while_the_headers_are_silent() {
    let (_dir, wallet) = wallet().await;
    let store = wallet.storage();
    let mut parents = vec![bundled_parent(&wallet, 1), bundled_parent(&wallet, 2)];
    let mut args = payment(1_000);
    args.options.as_mut().unwrap().no_send = Some(false);
    args.input_beef = Some(bundle_of(&parents).to_binary().unwrap());
    let input = |(tx, _): &(Transaction, u32)| named(&format!("{}.0", tx.id()));
    args.inputs = Some(parents.iter().map(input).collect());
    let made = wallet.create_action(args, Some(ORIGINATOR)).await;
    let reference = made.unwrap().signable_transaction.unwrap().reference;
    let spend = SignActionSpend {
        unlocking_script: vec![0],
        sequence_number: None,
    };
    let signing = SignActionArgs {
        reference: bsv_rs::primitives::to_base64(&reference),
        spends: HashMap::from([(0, spend.clone()), (1, spend)]),
        options: None,
    };
    let signed = wallet.sign_action(signing, Some(ORIGINATOR)).await;
    let coin = signed.unwrap().txid.unwrap().to_string();
    store
        .update_transaction_status_after_broadcast(&coin, &BroadcastOutcome::Success)
        .await
        .unwrap();

    let gone = parents.pop().unwrap().0.id();
    let (parent, height) = (parents[0].0.id(), parents[0].1);
    let left = bundle_of(&parents).to_binary().unwrap();
    for row in [
        "UPDATE transactions SET input_beef = ?",
        "UPDATE proven_tx_reqs SET input_beef = ?",
    ] {
        let done = sqlx::query(row).bind(&left).execute(store.writer()).await;
        assert_eq!(done.unwrap().rows_affected(), 1, "{row}");
    }
    let silent = Err(ChainTrackerError::Other("unavailable".into()));
    let error = refused(&wallet, &payment(1_000), [silent], height).await;
    let bsv_rs::Error::WalletRefusal { message, .. } = &error else {
        panic!("expected a refusal, got {error:?}");
    };
    let lacks = |a: &str, b: &str| message.contains(&format!("[{a},{b}]"));
    assert!(message.starts_with(&format!("Unspendable coin: {coin}.")));
    assert!(lacks(&gone, &parent) || lacks(&parent, &gone), "{message}");
}

/// The same coin named by the caller, with no `inputBEEF`: the fault, and the
/// refusal of today where the headers refuse the root.
#[tokio::test]
async fn create_answers_a_fault_for_a_named_coin_with_a_bundled_root() {
    let (_dir, wallet) = wallet().await;
    let (outpoint, parent, height) = bundled_parent_scene(&wallet, false).await;
    let mut args = payment(1_000);
    args.inputs = Some(vec![named(&outpoint)]);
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

/// The wallet's own row of `parent`, `failed`.
async fn the_parent_failed(wallet: &Wallet<StorageSqlx, MockWalletServices>, parent: &str) {
    sqlx::query(
        "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, description, txid) \
         VALUES (?, 'failed', 'the-parent', 1, 0, 'the parent, ended', ?)",
    )
    .bind(wallet.user_id)
    .bind(parent)
    .execute(wallet.storage().writer())
    .await
    .unwrap();
}

/// The parent's own row reads `failed` while the bundle proves it: with the
/// headers silent that row is reached only because the proof was not read.
/// Refuted, the coin stands on the failed payment and is left out of the pick.
#[tokio::test]
async fn create_answers_a_fault_for_a_bundled_root_over_a_failed_row() {
    let (_dir, wallet) = wallet().await;
    let (_, parent, height) = bundled_parent_scene(&wallet, true).await;
    the_parent_failed(&wallet, &parent).await;
    let silent = Err(ChainTrackerError::Other("unavailable".into()));
    let error = refused(&wallet, &payment(1_000), [silent], height).await;
    assert!(matches!(error, bsv_rs::Error::WalletFault(_)), "{error:?}");
    let error = refused(&wallet, &payment(1_000), [Ok(false)], height).await;
    let bsv_rs::Error::WalletRefusal { message, .. } = &error else {
        panic!("expected a refusal, got {error:?}");
    };
    assert!(message.starts_with("Insufficient funds: "), "{message}");
}

/// Headers that do not answer for one height, and hold every other root.
struct SilentAt(u32);

#[async_trait::async_trait]
impl ChainTracker for SilentAt {
    async fn is_valid_root_for_height(&self, _root: &str, height: u32) -> Answer {
        match height == self.0 {
            true => Err(ChainTrackerError::Other("unavailable".into())),
            false => Ok(true),
        }
    }

    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(880_000)
    }
}

/// A coin whose proof nobody could look up is left out of the pick, whether or
/// not its parent's own row reads `failed`: of three coins the one that alone
/// covers the action is picked first, and the other two pay.
#[tokio::test]
async fn create_pays_from_another_coin_where_a_bundled_root_is_unanswered() {
    for ended in [false, true] {
        let (_dir, wallet) = wallet().await;
        let (outpoint, parent, height) = bundled_parent_scene(&wallet, true).await;
        if ended {
            the_parent_failed(&wallet, &parent).await;
        }
        for tag in [2, 3] {
            fund_tagged(&wallet, &own_lock(&wallet), tag).await;
        }
        // As a payment of the wallet's own: one received is picked last.
        let store = wallet.storage();
        let own = "UPDATE transactions SET is_outgoing = 1 WHERE status = 'unproven'";
        sqlx::query(own).execute(store.writer()).await.unwrap();
        store.set_chain_tracker(Arc::new(SilentAt(height))).await;
        let made = wallet
            .create_action(payment(150_000), Some(ORIGINATOR))
            .await;
        made.unwrap_or_else(|e| panic!("{ended}: {e}"));
        let taken = "SELECT spent_by IS NOT NULL FROM outputs WHERE txid || '.' || vout = ?";
        let taken: bool = sqlx::query_scalar(taken)
            .bind(&outpoint)
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert!(!taken, "{ended}");
    }
}
