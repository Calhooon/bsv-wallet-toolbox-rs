//! The rule of proof at the create door (BRC-237: a transaction that
//! serializes to exactly 64 bytes is never taken as proven by a merkle
//! path), through `Wallet::create_action` over a real store: the bundle this
//! crate builds for an action never links such an entry to a path, and its
//! source rides with it, as an unproven entry's does.
//!
//! Three shapes, each with its 65-byte twin answering as before:
//! - a caller's `inputBEEF` whose named source is such a transaction with a
//!   path that carries it, its own proven source riding whole;
//! - the same with a path that does not carry it;
//! - a stored coin of such a transaction, its source held, beside a coin
//!   whose stored path carries its txid as a sibling hash.
//!
//! Every action is `noSend`: nothing is posted. All keys are random
//! throwaway keys; nothing touches the network.

#![cfg(feature = "sqlite")]

use bsv_rs::primitives::{hash160, PrivateKey};
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{
    Beef, MerkleHash, MerklePath, MerklePathLeaf, Transaction, TransactionInput, TransactionOutput,
};
use bsv_rs::wallet::{
    Counterparty, CreateActionArgs, CreateActionInput, CreateActionOptions, CreateActionOutput,
    KeyDeriverApi, Outpoint, ProtoWallet, Protocol, SecurityLevel, WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::WalletStorageWriter;
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet};

const BRC29_PROTOCOL: &str = "3241645161d8";
const PREFIX: &str = "dGVzdC1wcmVmaXg=";
const SUFFIX: &str = "dGVzdC1zdWZmaXg=";
const FUNDING_SATS: u64 = 100_000;
const HEIGHT: u32 = 850_000;

/// A transaction that parses, of `len` bytes, with one input (empty
/// unlocking script) and one output whose script of `OP_NOP`s fills the rest:
/// this line judges a caller's scripts by the node's words, so an `OP_1` that
/// spends it leaves one item on the stack.
fn tx_of_len(len: usize, salt: u8) -> Vec<u8> {
    let script = len - 60;
    let mut raw = Vec::new();
    raw.extend_from_slice(&1u32.to_le_bytes());
    raw.push(1);
    raw.extend_from_slice(&[salt; 32]);
    raw.extend_from_slice(&0u32.to_le_bytes());
    raw.push(0);
    raw.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
    raw.push(1);
    raw.extend_from_slice(&1_000u64.to_le_bytes());
    raw.push(script as u8);
    raw.extend(std::iter::repeat_n(0x61, script));
    raw.extend_from_slice(&0u32.to_le_bytes());
    assert_eq!(raw.len(), len);
    raw
}

/// A transaction of `len` bytes spending `source`:0 with the one-byte
/// unlocking script `OP_1`; its one output (1,000 sats) is a script of
/// `OP_NOP`s filling the rest (three bytes at 64).
fn spend_of_len(source: &str, len: usize) -> Vec<u8> {
    let mut prev = hex::decode(source).unwrap();
    prev.reverse();
    let mut raw = Vec::new();
    raw.extend_from_slice(&1u32.to_le_bytes());
    raw.push(1);
    raw.extend_from_slice(&prev);
    raw.extend_from_slice(&0u32.to_le_bytes());
    raw.push(1);
    raw.push(0x51);
    raw.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
    raw.push(1);
    raw.extend_from_slice(&1_000u64.to_le_bytes());
    raw.push((len - 61) as u8);
    raw.extend(std::iter::repeat_n(0x61, len - 61));
    raw.extend_from_slice(&0u32.to_le_bytes());
    assert_eq!(raw.len(), len);
    raw
}

fn tid(text: &str) -> bsv_rs::Txid {
    bsv_rs::Txid::from_hex(text).unwrap()
}

fn txid_of(raw: &[u8]) -> String {
    Transaction::from_binary(raw).unwrap().id()
}

fn wallet_funding_lock(root: &PrivateKey) -> Vec<u8> {
    let proto = ProtoWallet::new(Some(root.clone()));
    let sk = proto
        .key_deriver()
        .derive_private_key(
            &Protocol::new(SecurityLevel::Counterparty, BRC29_PROTOCOL),
            &format!("{PREFIX} {SUFFIX}"),
            &Counterparty::Self_,
        )
        .unwrap();
    let mut s = vec![0x76, 0xa9, 0x14];
    s.extend_from_slice(&hash160(&sk.public_key().to_compressed()));
    s.extend_from_slice(&[0x88, 0xac]);
    s
}

async fn exec(s: &StorageSqlx, sql: &str) -> i64 {
    sqlx::query(sqlx::AssertSqlSafe(sql.to_string()))
        .execute(s.writer())
        .await
        .unwrap()
        .last_insert_rowid()
}

async fn proof_row(s: &StorageSqlx, txid: &str, raw: &[u8], path: &MerklePath) {
    let root = path.compute_root(Some(tid(txid))).unwrap();
    exec(
        s,
        &format!(
            "INSERT INTO proven_txs (txid,height,idx,block_hash,merkle_root,merkle_path,raw_tx,created_at,updated_at) \
             VALUES ('{txid}',{h},0,'{b}','{root}',X'{p}',X'{r}',datetime('now'),datetime('now'))",
            h = path.block_height,
            b = "e".repeat(64),
            p = hex::encode(path.to_binary().unwrap()),
            r = hex::encode(raw)
        ),
    )
    .await;
}

/// A wallet whose store holds one proven funding transaction with a P2PKH
/// change coin it can sign for. The funding transaction's stored path
/// carries `sibling` as a plain level-0 hash beside it when one is given.
async fn wallet_with_funding(
    sibling: Option<&str>,
) -> (Wallet<StorageSqlx, MockWalletServices>, i64) {
    let storage = StorageSqlx::in_memory().await.unwrap();
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    storage
        .migrate("create-sixty-four", &identity)
        .await
        .unwrap();
    storage.make_available().await.unwrap();
    let (user, _) = storage.find_or_insert_user(&identity).await.unwrap();
    let basket = storage
        .find_or_create_default_basket(user.user_id)
        .await
        .unwrap();
    let lock = wallet_funding_lock(&root);
    let mut funding_input = TransactionInput::new(tid(&"ab".repeat(32)), 0);
    funding_input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    let funding = Transaction::with_params(
        1,
        vec![funding_input],
        vec![TransactionOutput {
            satoshis: Some(FUNDING_SATS),
            locking_script: LockingScript::from_binary(&lock).unwrap(),
            change: false,
        }],
        0,
    );
    let ftxid = funding.id();
    let fraw = funding.to_binary();
    let path = match sibling {
        Some(t) => MerklePath::new(
            HEIGHT,
            vec![vec![
                MerklePathLeaf::new_txid(0, tid(&ftxid)),
                MerklePathLeaf::new(1, MerkleHash::from_hex(t).unwrap()),
            ]],
        )
        .unwrap(),
        None => MerklePath::from_coinbase_txid(tid(&ftxid), HEIGHT),
    };
    proof_row(&storage, &ftxid, &fraw, &path).await;
    let tid = exec(
        &storage,
        &format!(
            "INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,raw_tx,created_at,updated_at) \
             VALUES ({u},'completed','funding-ref',0,{FUNDING_SATS},1,0,'funding','{ftxid}',X'{r}',datetime('now'),datetime('now'))",
            u = user.user_id,
            r = hex::encode(&fraw)
        ),
    )
    .await;
    exec(
        &storage,
        &format!(
            "INSERT INTO outputs (user_id,transaction_id,basket_id,vout,satoshis,locking_script,txid,type,spendable,change,derivation_prefix,derivation_suffix,provided_by,purpose,output_description,created_at,updated_at) \
             VALUES ({u},{tid},{b},0,{FUNDING_SATS},X'{l}','{ftxid}','P2PKH',1,1,'{PREFIX}','{SUFFIX}','storage','change','funding',datetime('now'),datetime('now'))",
            u = user.user_id,
            b = basket.basket_id,
            l = hex::encode(&lock)
        ),
    )
    .await;
    let wallet = Wallet::new(Some(root), storage, MockWalletServices::new())
        .await
        .unwrap();
    (wallet, user.user_id)
}

fn args(spent: &[&str], input_beef: Option<Vec<u8>>) -> CreateActionArgs {
    CreateActionArgs {
        description: "spend a short coin".to_string(),
        input_beef,
        inputs: Some(
            spent
                .iter()
                .map(|t| CreateActionInput {
                    outpoint: Outpoint::from_string(&format!("{t}.0")).unwrap(),
                    input_description: "a coin of OP_NOPs".to_string(),
                    unlocking_script: Some(vec![0x51]),
                    unlocking_script_length: None,
                    sequence_number: Some(0xffff_ffff),
                })
                .collect(),
        ),
        outputs: Some(vec![CreateActionOutput {
            locking_script: vec![0x51; 30],
            satoshis: 1_500,
            output_description: "the output".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: None,
        options: Some(CreateActionOptions {
            no_send: Some(true),
            ..Default::default()
        }),
    }
}

/// What one create answered and what the bundle this crate built carries.
#[derive(Debug, PartialEq)]
struct Cell {
    /// The action's status, or the refusal's text.
    answer: Result<String, String>,
    /// Proof rows the store holds for the spent transaction.
    proofs: i64,
    /// The spent transaction's entry in the built bundle: linked to a path.
    linked: Option<bool>,
    /// Its source is in the built bundle.
    source_rides: Option<bool>,
}

async fn create(
    wallet: &Wallet<StorageSqlx, MockWalletServices>,
    inputs: &[&str],
    spent: &str,
    source: &str,
    input_beef: Option<Vec<u8>>,
) -> Cell {
    let made = wallet
        .create_action(args(inputs, input_beef), Some("test.local"))
        .await;
    let proofs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM proven_txs WHERE txid = ?")
        .bind(spent)
        .fetch_one(wallet.storage().pool())
        .await
        .unwrap();
    let made = match made {
        Ok(m) => m,
        Err(e) => {
            return Cell {
                answer: Err(e.to_string()),
                proofs,
                linked: None,
                source_rides: None,
            }
        }
    };
    let txid = made.txid.expect("a txid").to_string();
    let status: String = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(&txid)
        .fetch_one(wallet.storage().pool())
        .await
        .unwrap();
    // The bundle this crate built for the action's inputs.
    let built: Vec<u8> = sqlx::query_scalar(
        "SELECT COALESCE((SELECT input_beef FROM proven_tx_reqs WHERE txid = ?1 AND length(input_beef) > 0), \
         (SELECT input_beef FROM transactions WHERE txid = ?1), X'')",
    )
        .bind(&txid)
        .fetch_one(wallet.storage().pool())
        .await
        .unwrap();
    let beef = Beef::from_binary(&built).unwrap();
    Cell {
        answer: Ok(status),
        proofs,
        linked: beef.find_txid(tid(spent)).map(|e| e.bump_index().is_some()),
        source_rides: Some(beef.find_txid(tid(source)).is_some()),
    }
}

/// A caller's bundle: `source` proven whole, `spent` (spending it) with a
/// path index naming a path that carries its txid (`carries`) or one that
/// does not.
fn caller_beef(source_raw: &[u8], spent_raw: &[u8], carries: bool) -> Vec<u8> {
    let source = txid_of(source_raw);
    let spent = txid_of(spent_raw);
    let mut beef = Beef::new();
    let s = beef.merge_bump(MerklePath::from_coinbase_txid(tid(&source), HEIGHT - 1));
    let named = if carries {
        spent.clone()
    } else {
        "cd".repeat(32)
    };
    let t = beef.merge_bump(MerklePath::from_coinbase_txid(tid(&named), HEIGHT + 1));
    beef.merge_raw_tx(source_raw.to_vec(), Some(s)).unwrap();
    beef.merge_raw_tx(spent_raw.to_vec(), Some(t)).unwrap();
    beef.to_binary().unwrap()
}

fn lock_line() -> String {
    let lock = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.lock"))
        .unwrap_or_default();
    let mut lines = lock.lines();
    while let Some(l) = lines.next() {
        if l == "name = \"bsv-rs\"" {
            return lines.next().unwrap_or("").to_string();
        }
    }
    "no lock".to_string()
}

/// The answer the rule asks for the 64-byte entry: a signed `nosend`
/// action, no proof row, the entry riding with no path and its source with
/// it; the 65-byte twin `expected` as before.
fn judge(len: usize, cell: &Cell, twin: &Cell) {
    if len == 64 {
        assert_eq!(
            cell,
            &Cell {
                answer: Ok("nosend".into()),
                proofs: 0,
                linked: Some(false),
                source_rides: Some(true),
            },
            "the 64-byte entry"
        );
    } else {
        assert_eq!(cell, twin, "the 65-byte twin answers as before");
    }
}

#[tokio::test]
async fn a_callers_64_byte_source_on_a_path_that_carries_it_rides_unproven_with_its_source() {
    for len in [65usize, 64] {
        let source_raw = tx_of_len(100, 0x31);
        let spent_raw = spend_of_len(&txid_of(&source_raw), len);
        let (wallet, _) = wallet_with_funding(None).await;
        let cell = create(
            &wallet,
            &[&txid_of(&spent_raw)],
            &txid_of(&spent_raw),
            &txid_of(&source_raw),
            Some(caller_beef(&source_raw, &spent_raw, true)),
        )
        .await;
        println!("{} | carried path | {len} bytes | {cell:?}", lock_line());
        let twin = Cell {
            answer: Ok("nosend".into()),
            proofs: 0,
            linked: Some(true),
            source_rides: Some(false),
        };
        judge(len, &cell, &twin);
    }
}

#[tokio::test]
async fn a_callers_64_byte_source_on_a_path_that_does_not_carry_it_rides_unproven_with_its_source()
{
    for len in [65usize, 64] {
        let source_raw = tx_of_len(100, 0x32);
        let spent_raw = spend_of_len(&txid_of(&source_raw), len);
        let (wallet, _) = wallet_with_funding(None).await;
        let cell = create(
            &wallet,
            &[&txid_of(&spent_raw)],
            &txid_of(&spent_raw),
            &txid_of(&source_raw),
            Some(caller_beef(&source_raw, &spent_raw, false)),
        )
        .await;
        println!(
            "{} | path not carrying | {len} bytes | {cell:?}",
            lock_line()
        );
        let twin = Cell {
            answer: Ok("nosend".into()),
            proofs: 0,
            linked: Some(false),
            source_rides: Some(true),
        };
        judge(len, &cell, &twin);
    }
}

/// User `user`'s spendable coin at vout 0 of `raw` (its one output of
/// 1,000 sats), the transaction row reading `status`.
/// A coin of the wallet's own action `raw`, which reads `status`.
async fn stored_coin(s: &StorageSqlx, user: i64, raw: &[u8], status: &str) {
    let txid = txid_of(raw);
    let script = Transaction::from_binary(raw).unwrap().outputs()[0]
        .locking_script
        .to_binary();
    let tid = exec(
        s,
        &format!(
            "INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,raw_tx,created_at,updated_at) \
             VALUES ({user},'{status}','ref-{txid}',1,1000,1,0,'a coin','{txid}',X'{r}',datetime('now'),datetime('now'))",
            r = hex::encode(raw)
        ),
    )
    .await;
    exec(
        s,
        &format!(
            "INSERT INTO outputs (user_id,transaction_id,basket_id,vout,satoshis,locking_script,txid,type,spendable,change,provided_by,purpose,output_description,created_at,updated_at) \
             VALUES ({user},{tid},NULL,0,1000,X'{l}','{txid}','custom',1,0,'you','','a coin',datetime('now'),datetime('now'))",
            l = hex::encode(script)
        ),
    )
    .await;
}

/// A path of two level-0 leaves: `flagged`'s own, and `sibling` as a plain
/// hash beside it.
fn sibling_path(flagged: &str, sibling: &str, height: u32) -> MerklePath {
    MerklePath::new(
        height,
        vec![vec![
            MerklePathLeaf::new_txid(0, tid(flagged)),
            MerklePathLeaf::new(1, MerkleHash::from_hex(sibling).unwrap()),
        ]],
    )
    .unwrap()
}

#[tokio::test]
async fn a_stored_64_byte_coin_beside_a_sibling_path_rides_unproven_with_its_source() {
    for len in [65usize, 64] {
        let source_raw = tx_of_len(100, 0x33);
        let source = txid_of(&source_raw);
        let spent_raw = spend_of_len(&source, len);
        let spent = txid_of(&spent_raw);
        let (wallet, user) = wallet_with_funding(None).await;
        let s = wallet.storage();
        proof_row(
            s,
            &source,
            &source_raw,
            &MerklePath::from_coinbase_txid(tid(&source), HEIGHT - 1),
        )
        .await;
        stored_coin(s, user, &spent_raw, "unproven").await;
        // A proven coin of the same block, walked ahead of the short coin:
        // its stored path carries the short coin's txid as a sibling hash.
        let sibling_raw = tx_of_len(100, 0x34);
        let sibling = txid_of(&sibling_raw);
        proof_row(
            s,
            &sibling,
            &sibling_raw,
            &sibling_path(&sibling, &spent, HEIGHT + 2),
        )
        .await;
        stored_coin(s, user, &sibling_raw, "completed").await;
        let cell = create(&wallet, &[&sibling, &spent], &spent, &source, None).await;
        println!("{} | stored coin | {len} bytes | {cell:?}", lock_line());
        let twin = Cell {
            answer: Ok("nosend".into()),
            proofs: 0,
            linked: Some(true),
            source_rides: Some(false),
        };
        judge(len, &cell, &twin);
    }
}

#[tokio::test]
async fn a_callers_64_byte_source_beside_a_sibling_path_rides_unproven_with_its_source() {
    for len in [65usize, 64] {
        let source_raw = tx_of_len(100, 0x35);
        let source = txid_of(&source_raw);
        let spent_raw = spend_of_len(&source, len);
        let spent = txid_of(&spent_raw);
        let (wallet, _) = wallet_with_funding(None).await;
        // The caller's bundle carries the short coin unlinked, beside a
        // path of its block that names its txid as a sibling hash.
        let mut beef = Beef::new();
        let s = beef.merge_bump(MerklePath::from_coinbase_txid(tid(&source), HEIGHT - 1));
        beef.merge_bump(sibling_path(&"ef".repeat(32), &spent, HEIGHT + 1));
        beef.merge_raw_tx(source_raw.clone(), Some(s)).unwrap();
        beef.merge_raw_tx(spent_raw.clone(), None).unwrap();
        let cell = create(
            &wallet,
            &[&spent],
            &spent,
            &source,
            Some(beef.to_binary().unwrap()),
        )
        .await;
        println!(
            "{} | caller sibling path | {len} bytes | {cell:?}",
            lock_line()
        );
        let twin = Cell {
            answer: Ok("nosend".into()),
            proofs: 0,
            linked: Some(true),
            source_rides: Some(false),
        };
        judge(len, &cell, &twin);
    }
}
