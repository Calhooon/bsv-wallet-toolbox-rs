//! The receive door and a transaction of exactly 64 bytes (BRC-237: a
//! transaction that serializes to exactly 64 bytes is never taken as
//! proven by a merkle path).
//!
//! The subject parses: one input with an empty unlocking script, spending a
//! parent the bundle proves, and one output with a four-byte script. Its
//! entry names a path index, or none. With one, two shapes: the path does
//! not carry the subject's txid; the path carries it and the tracker
//! confirms the root.
//! A 64-byte subject is refused by name and nothing is written or posted.
//! Its 65-byte twin (one more byte in the output's script) is received as
//! today: proven by the path that carries it, unproven by one that does not.
//!
//! Real SQLite storage, mock services; nothing touches the network.

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{
    Beef, MerklePath, MerklePathLeaf, MockChainTracker, Transaction, TransactionInput,
    TransactionOutput,
};
use bsv_rs::wallet::{BasketInsertion, InternalizeActionArgs, InternalizeOutput, WalletInterface};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet, WalletStorageWriter};

use bsv_rs::script::ProtocolEra;
use common::accepted;

/// The height the parent's path proves at.
const PAYING_PROOF_HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 103;

fn tid(text: &str) -> bsv_rs::Txid {
    bsv_rs::Txid::from_hex(text).unwrap()
}

type W = Wallet<StorageSqlx, MockWalletServices>;

/// What a host reads for a 64-byte subject: the stable line's own sentence,
/// whether the bundle claims a path for it or not.
const REFUSAL: &str = "Validation error: a transaction of exactly 64 bytes cannot be received: \
     a merkle path can never complete it";

/// A parent with one output any empty unlocking script spends (`OP_1`).
fn parent() -> Transaction {
    let mut parent = Transaction::new();
    let mut input = TransactionInput::new(tid(&"33".repeat(32)), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    parent.inputs_mut().push(input);
    parent.outputs_mut().push(TransactionOutput {
        satoshis: Some(10_000),
        locking_script: LockingScript::from_hex("51").unwrap(),
        change: false,
    });
    parent
}

/// The subject: spends the parent's output 0 with an empty unlocking script
/// into one output whose script is `script_len` bytes (four makes it 64).
fn subject(parent_txid: &str, script_len: usize) -> Transaction {
    let mut tx = Transaction::new();
    tx.set_version(1);
    let mut input = TransactionInput::new(tid(parent_txid), 0);
    input.unlocking_script = Some(UnlockingScript::from_binary(&[]).unwrap());
    tx.inputs_mut().push(input);
    let script = vec![0x51; script_len];
    tx.outputs_mut().push(TransactionOutput {
        satoshis: Some(9_000),
        locking_script: LockingScript::from_binary(&script).unwrap(),
        change: false,
    });
    tx
}

/// Which path the subject's entry names.
#[derive(Clone, Copy, Debug)]
enum Path {
    /// A path of its own that carries its txid.
    Carries,
    /// The parent's path, which does not carry its txid.
    Elsewhere,
    /// One path carrying both the parent's txid and its own, which proves
    /// the parent too.
    Shared,
    /// None: an unproven entry.
    None,
}

/// An AtomicBEEF of the proven parent and the subject of `script_len`,
/// whose entry names `path`. Returns the bytes, the txid and the subject's
/// length.
fn bundle(script_len: usize, path: Path) -> (Vec<u8>, String, usize) {
    let parent = parent();
    let parent_txid = parent.id();
    let subject = subject(&parent_txid, script_len);
    let raw = subject.to_binary();
    let txid = subject.id();
    let mut beef = Beef::new();
    let parent_path = match path {
        Path::Shared => MerklePath::new(
            PAYING_PROOF_HEIGHT,
            vec![vec![
                MerklePathLeaf::new_txid(0, tid(&parent_txid)),
                MerklePathLeaf::new_txid(1, tid(&txid)),
            ]],
        )
        .unwrap(),
        _ => MerklePath::from_coinbase_txid(tid(&parent_txid), PAYING_PROOF_HEIGHT),
    };
    let parent_bump = beef.merge_bump(parent_path);
    beef.merge_raw_tx(parent.to_binary(), Some(parent_bump))
        .unwrap();
    let subject_bump = match path {
        Path::Carries => Some(beef.merge_bump(MerklePath::from_coinbase_txid(
            tid(&txid),
            PAYING_PROOF_HEIGHT + 1,
        ))),
        Path::Elsewhere | Path::Shared => Some(parent_bump),
        Path::None => None,
    };
    beef.merge_raw_tx(raw.clone(), subject_bump).unwrap();
    (atomic(&mut beef, &txid), txid, raw.len())
}

/// The AtomicBEEF of `beef` for `txid`, every entry kept: the prefix, the
/// subject's txid (internal order) and the BEEF as merged
/// (`to_binary_atomic` leaves out the ancestors of an entry carrying a
/// path, so the parent would not ride along).
fn atomic(beef: &mut Beef, txid: &str) -> Vec<u8> {
    let mut bytes = vec![0x01, 0x01, 0x01, 0x01];
    let mut id = hex::decode(txid).unwrap();
    id.reverse();
    bytes.extend_from_slice(&id);
    bytes.extend_from_slice(&beef.to_binary().unwrap());
    bytes
}

async fn wallet(txid: &str) -> W {
    let root = PrivateKey::random();
    let storage = StorageSqlx::in_memory().await.unwrap();
    storage
        .migrate("internalize-sixty-four", &root.public_key().to_hex())
        .await
        .unwrap();
    storage.make_available().await.unwrap();
    let services = MockWalletServices::builder()
        .post_beef_response(MockResponse::Success(vec![accepted(txid)]))
        .build();
    let wallet = Wallet::new(Some(root), storage, services).await.unwrap();
    // A tracker of the store's own that confirms every root, and the proof
    // gate open, so a validated proof is stored.
    wallet
        .storage()
        .set_chain_tracker(std::sync::Arc::new(MockChainTracker::always_valid(
            1_000_000,
        )))
        .await;
    bsv_wallet_toolbox_rs::MonitorStorage::set_max_acceptable_proof_height(
        wallet.storage(),
        u32::MAX,
    )
    .await
    .unwrap();
    wallet
}

/// What the door answered and wrote: the answer, the proof rows of the
/// txid, its transaction's status, the outputs of the txid, the requests of
/// the txid and the posts made.
#[derive(Debug)]
struct Seen {
    answer: Result<bool, String>,
    proof_rows: i64,
    status: Option<String>,
    outputs: i64,
    requests: i64,
    posts: usize,
}

async fn receive(script_len: usize, path: Path) -> (Seen, usize) {
    let (tx, txid, len) = bundle(script_len, path);
    let seen = receive_bytes(tx, &txid).await;
    println!("subject of {len} bytes, path {path:?}: {seen:?}");
    (seen, len)
}

/// `tx` internalized at the wallet door into a basket, and what was seen.
async fn receive_bytes(tx: Vec<u8>, txid: &str) -> Seen {
    let txid = txid.to_string();
    let wallet = wallet(&txid).await;
    let args = InternalizeActionArgs {
        tx,
        outputs: vec![InternalizeOutput {
            output_index: 0,
            protocol: "basket insertion".to_string(),
            payment_remittance: None,
            insertion_remittance: Some(BasketInsertion {
                basket: "received".to_string(),
                custom_instructions: None,
                tags: None,
            }),
        }],
        description: "a received transaction".to_string(),
        labels: None,
        seek_permission: None,
    };
    let answer = wallet
        .internalize_action(args, Some("test.local"))
        .await
        .map(|r| r.accepted)
        .map_err(|e| e.to_string());
    let pool = wallet.storage().writer();
    let proof_rows = sqlx::query_scalar("SELECT COUNT(*) FROM proven_txs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(pool)
        .await
        .unwrap();
    let status = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(&txid)
        .fetch_optional(pool)
        .await
        .unwrap();
    let outputs = sqlx::query_scalar("SELECT COUNT(*) FROM outputs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(pool)
        .await
        .unwrap();
    let requests = sqlx::query_scalar("SELECT COUNT(*) FROM proven_tx_reqs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(pool)
        .await
        .unwrap();
    let posts = wallet.services().call_count("post_beef");
    Seen {
        answer,
        proof_rows,
        status,
        outputs,
        requests,
        posts,
    }
}

fn refused_and_nothing_written(seen: &Seen) {
    assert!(
        seen.answer.as_ref().is_err_and(|e| e.ends_with(REFUSAL)),
        "a 64-byte subject is refused by name: {:?}",
        seen.answer
    );
    assert_eq!(seen.proof_rows, 0, "no proof row");
    assert_eq!(seen.status, None, "no transaction row");
    assert_eq!(seen.outputs, 0, "no output");
    assert_eq!(seen.requests, 0, "no request");
    assert_eq!(seen.posts, 0, "nothing posted");
}

#[tokio::test]
async fn a_64_byte_subject_whose_path_carries_it_is_refused_by_name() {
    let (seen, len) = receive(4, Path::Carries).await;
    assert_eq!(len, 64);
    refused_and_nothing_written(&seen);
}

#[tokio::test]
async fn a_64_byte_subject_whose_path_does_not_carry_it_is_refused_by_name() {
    let (seen, len) = receive(4, Path::Elsewhere).await;
    assert_eq!(len, 64);
    refused_and_nothing_written(&seen);
}

#[tokio::test]
async fn a_64_byte_subject_that_claims_no_path_is_refused_by_name() {
    let (seen, len) = receive(4, Path::None).await;
    assert_eq!(len, 64);
    refused_and_nothing_written(&seen);
}

#[tokio::test]
async fn the_65_byte_twin_that_claims_no_path_is_received_unproven() {
    let (seen, len) = receive(5, Path::None).await;
    assert_eq!(len, 65);
    assert_eq!(seen.answer, Ok(true));
    assert_eq!((seen.proof_rows, seen.posts), (0, 1));
    assert_eq!(seen.status.as_deref(), Some("unproven"));
}

#[tokio::test]
async fn the_65_byte_twin_whose_path_carries_it_is_received_proven() {
    let (seen, len) = receive(5, Path::Carries).await;
    assert_eq!(len, 65);
    assert_eq!(seen.answer, Ok(true));
    assert_eq!(seen.proof_rows, 1);
    assert_eq!(seen.status.as_deref(), Some("completed"));
    assert_eq!(seen.outputs, 1);
    assert_eq!(seen.posts, 0);
}

#[tokio::test]
async fn a_64_byte_subject_on_a_path_shared_with_its_parent_is_refused_by_name() {
    let (seen, len) = receive(4, Path::Shared).await;
    assert_eq!(len, 64);
    refused_and_nothing_written(&seen);
}

#[tokio::test]
async fn the_65_byte_twin_on_a_path_shared_with_its_parent_is_received_proven() {
    let (seen, len) = receive(5, Path::Shared).await;
    assert_eq!(len, 65);
    assert_eq!(seen.answer, Ok(true));
    assert_eq!(seen.proof_rows, 1);
    assert_eq!(seen.status.as_deref(), Some("completed"));
    assert_eq!(seen.posts, 0);
}

#[tokio::test]
async fn the_65_byte_twin_whose_path_does_not_carry_it_is_refused_as_today() {
    let (seen, len) = receive(5, Path::Elsewhere).await;
    assert_eq!(len, 65);
    // This line answers the verifier's own refusal, typed, where the stable
    // line answers "BEEF structure is invalid".
    assert!(
        seen.answer
            .as_ref()
            .is_err_and(|e| e.contains("TxidNotInBump")),
        "{:?}",
        seen.answer
    );
    assert_eq!((seen.proof_rows, seen.outputs, seen.posts), (0, 0, 0));
}

/// A bundle of a proven grandparent (one output locked by `grand_lock`), a
/// parent of `parent_len` bytes (64 or 65) spending it with an empty
/// unlocking script and carrying a path shared with the grandparent (so the
/// path carries the parent's txid and stays in use), and the subject (no
/// path) spending the parent. Returns the bytes, the subject's txid and the
/// parent's.
fn ancestor_bundle(parent_len: usize, grand_lock: &str) -> (Vec<u8>, String, String) {
    let mut grand = Transaction::new();
    let mut input = TransactionInput::new(tid(&"44".repeat(32)), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    grand.inputs_mut().push(input);
    grand.outputs_mut().push(TransactionOutput {
        satoshis: Some(10_000),
        locking_script: LockingScript::from_hex(grand_lock).unwrap(),
        change: false,
    });
    let grand_txid = grand.id();
    let mut parent = Transaction::new();
    parent.set_version(1);
    let mut input = TransactionInput::new(tid(&grand_txid), 0);
    input.unlocking_script = Some(UnlockingScript::from_binary(&[]).unwrap());
    parent.inputs_mut().push(input);
    // Spent by one empty push: push, drop, drop, push one (and a NOP for
    // the 65-byte twin).
    let lock = if parent_len == 64 {
        "00757551"
    } else {
        "0075755161"
    };
    parent.outputs_mut().push(TransactionOutput {
        satoshis: Some(9_500),
        locking_script: LockingScript::from_hex(lock).unwrap(),
        change: false,
    });
    assert_eq!(parent.to_binary().len(), parent_len);
    let parent_txid = parent.id();
    let mut subject = Transaction::new();
    subject.set_version(1);
    let mut input = TransactionInput::new(tid(&parent_txid), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    subject.inputs_mut().push(input);
    subject.outputs_mut().push(TransactionOutput {
        satoshis: Some(9_000),
        locking_script: common::other_lock(),
        change: false,
    });
    let txid = subject.id();
    let mut beef = Beef::new();
    let bump = beef.merge_bump(
        MerklePath::new(
            PAYING_PROOF_HEIGHT,
            vec![vec![
                MerklePathLeaf::new_txid(0, tid(&grand_txid)),
                MerklePathLeaf::new_txid(1, tid(&parent_txid)),
            ]],
        )
        .unwrap(),
    );
    beef.merge_raw_tx(grand.to_binary(), Some(bump)).unwrap();
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    beef.merge_raw_tx(subject.to_binary(), None).unwrap();
    (atomic(&mut beef, &txid), txid, parent_txid)
}

async fn receive_ancestor(parent_len: usize, grand_lock: &str) -> (Seen, String) {
    let (tx, txid, parent_txid) = ancestor_bundle(parent_len, grand_lock);
    let seen = receive_bytes(tx, &txid).await;
    println!("parent of {parent_len} bytes, grandparent lock {grand_lock}: {seen:?}");
    (seen, parent_txid)
}

#[tokio::test]
async fn a_64_byte_ancestor_carrying_a_path_has_its_scripts_run() {
    // The grandparent's lock (an empty push) is not satisfied by the
    // parent's empty unlocking script: run, the spend is refused.
    let (seen, parent_txid) = receive_ancestor(64, "00").await;
    assert!(
        seen.answer.as_ref().is_err_and(|e| e.contains("spend refused")
            && e.contains(&format!("of {parent_txid}"))),
        "the 64-byte ancestor is judged as an unproven one: {:?}",
        seen.answer
    );
    assert_eq!((seen.proof_rows, seen.outputs, seen.posts), (0, 0, 0));
}

#[tokio::test]
async fn an_honest_64_byte_ancestor_is_not_refused_for_its_length() {
    let (seen, _) = receive_ancestor(64, "51").await;
    assert_eq!(
        seen.answer,
        Ok(true),
        "never refused for an ancestor's length"
    );
    assert_eq!(seen.status.as_deref(), Some("unproven"));
    assert_eq!(seen.outputs, 1);
}

#[tokio::test]
async fn the_65_byte_ancestor_twin_is_taken_as_proven_as_today() {
    // Proven by its path, its scripts are not run (as today).
    let (seen, _) = receive_ancestor(65, "00").await;
    assert_eq!(seen.answer, Ok(true));
    assert_eq!(seen.outputs, 1);
}
