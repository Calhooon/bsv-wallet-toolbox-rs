//! One check of a received BEEF, two doors. A wallet whose storage does not
//! say its own door checks a received BEEF in the wallet's process
//! (`checks_received_beef_in_process`, false by default: a storage client,
//! a host's own type, a manager whose active store is one) checks it with
//! its own services' chain tracker before storage is called; a wallet on a
//! local store leaves it to the store's door. Each refusal answers the same
//! text at both, and a refused payment writes nothing.
//!
//! The storage that is not local is a host's own type that answers every
//! internalize accepted without checking anything and counts the calls
//! (`common/forwarding.rs`). Nothing touches the network.
#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/forwarding.rs"]
mod forwarding;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use bsv_rs::primitives::{PrivateKey, PublicKey};
use bsv_rs::script::{LockingScript, ProtocolEra, UnlockingScript};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::storage::WalletStorageProvider;
use bsv_wallet_toolbox_rs::{
    Services, StorageSqlx, Wallet, WalletServices, WalletStorageManager, WalletStorageWriter,
};

use common::*;
use forwarding::Forwarding;

const PREFIX: &str = "dGV4dHMtcHJlZml4";
const SUFFIX: &str = "dGV4dHMtc3VmZml4";

fn lock(root: &PrivateKey, sender: &PublicKey) -> LockingScript {
    LockingScript::from_binary(&p2pkh_bytes(&derived_key(root, sender, PREFIX, SUFFIX))).unwrap()
}

/// The mining tip of [`tall`].
const TIP: u32 = ProtocolEra::MAINNET_CHRONICLE_HEIGHT + 2_000;

type Shape = fn(LockingScript) -> Vec<u8>;

fn whole(lock: LockingScript) -> Vec<u8> {
    beef_paying(lock).0
}

/// The parent carried by txid alone beside the BUMP that proves it.
fn parent_alone(lock: LockingScript) -> Vec<u8> {
    parent_by_txid_alone(lock, false)
}

/// The payment with its parent named by txid alone and no BUMP at all.
fn parent_alone_unproven(lock: LockingScript) -> Vec<u8> {
    let parts = beef_paying_parts(lock);
    let mut beef = Beef::new();
    beef.merge_txid_only(bsv_rs::Txid::from_hex(&parts.parent_txid).unwrap());
    beef.merge_raw_tx(parts.raw, None).unwrap();
    beef.to_binary_atomic(bsv_rs::Txid::from_hex(&parts.txid).unwrap())
        .unwrap()
}

/// The payment whose parent the BEEF does not carry.
fn parent_missing(lock: LockingScript) -> Vec<u8> {
    let parts = beef_paying_parts(lock);
    let mut beef = Beef::new();
    beef.merge_raw_tx(parts.raw, None).unwrap();
    beef.to_binary_atomic(bsv_rs::Txid::from_hex(&parts.txid).unwrap())
        .unwrap()
}

fn mock(roots_valid: bool) -> MockWalletServices {
    MockWalletServices::builder()
        .roots_valid(roots_valid)
        .post_beef_response(MockResponse::Success(vec![accepted(&"00".repeat(32))]))
        .build()
}

/// Services whose header service carries every root and stands at [`TIP`].
fn tall() -> MockWalletServices {
    MockWalletServices::builder().height(TIP).build()
}

async fn store(root: &PrivateKey) -> StorageSqlx {
    let storage = StorageSqlx::in_memory().await.unwrap();
    let identity = root.public_key().to_hex();
    storage.migrate("received-beef", &identity).await.unwrap();
    storage.make_available().await.unwrap();
    storage
}

async fn written(store: &StorageSqlx) -> i64 {
    sqlx::query_scalar(
        "SELECT (SELECT COUNT(*) FROM transactions) + (SELECT COUNT(*) FROM outputs) \
              + (SELECT COUNT(*) FROM proven_tx_reqs) + (SELECT COUNT(*) FROM proven_txs)",
    )
    .fetch_one(store.pool())
    .await
    .unwrap()
}

async fn call<S, V>(wallet: &Wallet<S, V>, tx: Vec<u8>, sender: &PublicKey) -> Result<bool, String>
where
    S: bsv_wallet_toolbox_rs::MonitorStorage + 'static,
    V: WalletServices + Send + Sync + 'static,
{
    // The payment is the last output.
    let last = Beef::from_binary(&tx)
        .ok()
        .and_then(|beef| Some(beef.find_txid(beef.atomic_txid?)?.tx()?.outputs().len()));
    let mut output = payment(sender, PREFIX, SUFFIX);
    output.output_index = u32::try_from(last.unwrap_or(1) - 1).unwrap();
    wallet
        .internalize_action(args(tx, output), Some("test.local"))
        .await
        .map(|r| r.accepted)
        .map_err(|e| e.to_string())
}

/// The store door's answer, the wallet door's, and the rows the local store
/// holds after its own.
type Answers = (Result<bool, String>, Result<bool, String>, i64);

/// The answers of `shape` at a local store and at the wallet's own door.
/// The other storage is called only for a payment the wallet's check
/// passed.
async fn at_both_doors<V>(case: &str, shape: Shape, services: impl Fn() -> V) -> Answers
where
    V: WalletServices + Send + Sync + 'static,
{
    let (root, sender) = (PrivateKey::random(), PrivateKey::random().public_key());
    let local = store(&root).await;
    let wallet = Wallet::new(Some(root.clone()), local.clone(), services())
        .await
        .unwrap();
    let at_store = call(&wallet, shape(lock(&root, &sender)), &sender).await;
    let rows = written(&local).await;

    let internalized = Arc::new(AtomicUsize::new(0));
    let other = Forwarding {
        inner: store(&root).await,
        internalized: internalized.clone(),
    };
    let wallet = Wallet::new(Some(root.clone()), other, services())
        .await
        .unwrap();
    let at_wallet = call(&wallet, shape(lock(&root, &sender)), &sender).await;
    println!("{case}: store {at_store:?}; wallet {at_wallet:?}");
    assert_eq!(
        internalized.load(Ordering::SeqCst),
        usize::from(at_wallet.is_ok()),
        "{case}: the storage's calls"
    );
    (at_store, at_wallet, rows)
}

/// Both doors refuse with a text that holds `says`, and nothing is written.
fn refused(case: &str, (at_store, at_wallet, rows): Answers, says: &str) {
    for (door, answer) in [("store", at_store), ("wallet", at_wallet)] {
        assert!(
            answer.as_ref().is_err_and(|e| e.contains(says)),
            "{case} at the {door}: {answer:?}"
        );
    }
    assert_eq!(rows, 0, "{case}: nothing is written");
}

/// The payment, itself or its parent a confiscation transaction (a first
/// output script the library reads as one), its parent proven `depth` blocks
/// below the next one.
fn beside_the_form(lock: LockingScript, own: bool, depth: u32) -> Vec<u8> {
    let marker = |tx: &mut Transaction| {
        let form = LockingScript::from_hex("006a0463667478").unwrap();
        tx.outputs_mut().insert(0, TransactionOutput::new(0, form));
    };
    let input = |txid: &str, vout| {
        let mut input = TransactionInput::new(bsv_rs::Txid::from_hex(txid).unwrap(), vout);
        input.unlocking_script = Some(UnlockingScript::from_binary(&[]).unwrap());
        input
    };
    let any = LockingScript::from_hex("51").unwrap();
    let from = input(&"11".repeat(32), 0);
    let coin = TransactionOutput::new(1_000, any);
    let mut parent = Transaction::with_params(1, vec![from], vec![coin], 0);
    if !own {
        marker(&mut parent);
    }
    let from = input(&parent.id(), u32::from(!own));
    let paid = TransactionOutput::new(900, lock);
    let mut child = Transaction::with_params(1, vec![from], vec![paid], 0);
    if own {
        marker(&mut child);
    }
    let bump = MerklePath::from_coinbase_txid(parent.txid(), TIP + 1 - depth);
    let mut beef = Beef::new();
    let bump = beef.merge_bump(bump);
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    beef.merge_raw_tx(child.to_binary(), None).unwrap();
    beef.to_binary_atomic(child.txid()).unwrap()
}

/// A payment of the form, and one that spends a proven one's coin fewer than
/// 1,000 blocks after it, are not judged: one text at both doors, and nothing
/// is stored. From the 1,000th on the coin's spend passes the check.
#[tokio::test]
async fn a_payment_not_judged_for_its_form_is_refused_at_both_doors() {
    for (case, shape) in [
        ("the form", (|lock| beside_the_form(lock, true, 6)) as Shape),
        ("its coin at 999", |lock| beside_the_form(lock, false, 999)),
    ] {
        let answers = at_both_doors(case, shape, tall).await;
        let says = "input 0 not judged: this is a confiscation transaction, valid only on \
                    the node's confiscation whitelist.";
        refused(case, answers, says);
    }
    let old: Shape = |lock| beside_the_form(lock, false, 1_000);
    let (at_store, at_wallet, _) = at_both_doors("its coin at 1,000", old, tall).await;
    assert!(!format!("{at_store:?}").contains("not judged"));
    assert_eq!(at_wallet, Ok(true));
}

#[tokio::test]
async fn an_entry_carried_by_txid_alone_is_refused_at_both_doors() {
    let case = "a parent by txid alone";
    let answers = at_both_doors(case, parent_alone, || mock(true)).await;
    refused(case, answers, " is carried by txid alone");
}

#[tokio::test]
async fn an_invalid_structure_is_refused_at_both_doors() {
    for (case, shape) in [
        (
            "a parent by txid alone, no BUMP",
            parent_alone_unproven as Shape,
        ),
        ("a parent not carried", parent_missing),
    ] {
        let answers = at_both_doors(case, shape, || mock(true)).await;
        refused(case, answers, "Invalid BEEF at byte ");
    }
}

#[tokio::test]
async fn a_refuted_root_is_refused_at_both_doors() {
    let answers = at_both_doors("refuted root", whole, || mock(false)).await;
    assert_eq!(answers.0, answers.1, "one text at both doors");
    refused("refuted root", answers, "Invalid BEEF at byte ");
}

#[tokio::test]
async fn no_header_source_holds_at_both_doors() {
    let answers = at_both_doors("no headers", whole, || Services::mainnet().unwrap()).await;
    assert_eq!(answers.0, answers.1, "one text at both doors");
    refused("no headers", answers, "no header service is configured");
}

#[tokio::test]
async fn a_whole_payment_whose_roots_check_passes_the_wallets_door() {
    let (_, at_wallet, _) = at_both_doors("whole", whole, || mock(true)).await;
    assert_eq!(at_wallet, Ok(true));
}

/// A local store's payment reads the services' tracker once, as before.
#[tokio::test]
async fn a_local_store_leaves_the_check_to_its_door() {
    let (root, sender) = (PrivateKey::random(), PrivateKey::random().public_key());
    let local = store(&root).await;
    assert!(local.checks_received_beef_in_process().await);
    let wallet = Wallet::new(Some(root.clone()), local, mock(false))
        .await
        .unwrap();
    let before = wallet.services().call_count("get_chain_tracker");
    let answer = call(&wallet, whole(lock(&root, &sender)), &sender).await;
    assert!(answer.is_err());
    let reads = wallet.services().call_count("get_chain_tracker") - before;
    assert_eq!(reads, 1);
}

/// A manager answers for its active store: over a storage that is not local
/// the wallet checks, over a local one the store's door does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_manager_answers_for_its_active_store() {
    for (is_local, roots_valid) in [(false, false), (false, true), (true, false), (true, true)] {
        let (root, sender) = (PrivateKey::random(), PrivateKey::random().public_key());
        let internalized = Arc::new(AtomicUsize::new(0));
        let inner = store(&root).await;
        let active: Arc<dyn bsv_wallet_toolbox_rs::MonitorStorage> = if is_local {
            Arc::new(inner)
        } else {
            Arc::new(Forwarding {
                inner,
                internalized: internalized.clone(),
            })
        };
        let manager = WalletStorageManager::new(root.public_key().to_hex(), Some(active), None);
        assert!(!manager.checks_received_beef_in_process().await);
        manager.make_available().await.unwrap();
        assert_eq!(manager.checks_received_beef_in_process().await, is_local);
        let handle = tokio::runtime::Handle::current();
        let key = root.clone();
        let wallet = std::thread::spawn(move || {
            let _entered = handle.enter();
            futures::executor::block_on(Wallet::new(Some(key), manager, mock(roots_valid)))
        })
        .join()
        .unwrap()
        .unwrap();
        let answer = call(&wallet, whole(lock(&root, &sender)), &sender).await;
        println!("local {is_local}, roots {roots_valid}: {answer:?}");
        if !roots_valid {
            assert!(answer.is_err_and(|e| e.contains("Invalid BEEF at byte ")));
        } else if !is_local {
            assert_eq!(answer, Ok(true));
        }
        let calls = usize::from(!is_local && roots_valid);
        assert_eq!(internalized.load(Ordering::SeqCst), calls);
    }
}

/// After `set_active` a manager answers for the new active store: switched
/// from a local store to one that is not, the wallet checks the BEEF itself.
#[tokio::test]
async fn a_manager_switched_to_a_store_that_is_not_local_leaves_the_check_to_the_wallet() {
    for roots_valid in [false, true] {
        let (root, sender) = (PrivateKey::random(), PrivateKey::random().public_key());
        let identity = root.public_key().to_hex();
        let internalized = Arc::new(AtomicUsize::new(0));
        let inner = StorageSqlx::in_memory().await.unwrap();
        let other_key = PrivateKey::random().public_key().to_hex();
        inner.migrate("not-local", &other_key).await.unwrap();
        inner.make_available().await.unwrap();
        let local = store(&root).await;
        // Both stores' rows name the local one, the active before the switch.
        for s in [&local, &inner] {
            let (user, _) = s.find_or_insert_user(&identity).await.unwrap();
            s.update_user_active_storage(user.user_id, &identity)
                .await
                .unwrap();
        }
        let other = Forwarding {
            inner,
            internalized: internalized.clone(),
        };
        let manager =
            WalletStorageManager::new(identity, Some(Arc::new(local)), Some(vec![Arc::new(other)]));
        manager.make_available().await.unwrap();
        let wallet = Wallet::new(Some(root.clone()), manager, mock(roots_valid))
            .await
            .unwrap();
        assert!(wallet.storage().checks_received_beef_in_process().await);

        wallet.storage().set_active(&other_key).await.unwrap();
        assert!(!wallet.storage().checks_received_beef_in_process().await);
        let answer = call(&wallet, whole(lock(&root, &sender)), &sender).await;
        println!("switched, roots {roots_valid}: {answer:?}");
        if roots_valid {
            assert_eq!(answer, Ok(true));
        } else {
            assert!(answer.is_err_and(|e| e.contains("Invalid BEEF at byte ")));
        }
        // The new active accepts whatever reaches it: the refusal above is
        // the wallet's, made before the store was called.
        assert_eq!(
            internalized.load(Ordering::SeqCst),
            usize::from(roots_valid)
        );
    }
}
