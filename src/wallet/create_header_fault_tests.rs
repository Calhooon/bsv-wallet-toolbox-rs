//! #1091: `createAction` over a proven coin while the header service cannot
//! be reached. A caller of the `Wallet` receives a fault, by its type, never
//! a refusal of its arguments; nothing is written and the coin stays free, so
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
use bsv_rs::script::ProtocolEra;
use bsv_rs::transaction::{ChainTracker, ChainTrackerError};
use bsv_rs::wallet::{CreateActionArgs, WalletInterface};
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
    assert!(!asked.is_empty(), "the tracker was asked");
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
