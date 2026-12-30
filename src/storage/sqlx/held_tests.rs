//! What it costs to ask whether a long line is held: the doors and the roads
//! that read `held.rs` are in `tests/held_descendant_tests.rs` and
//! `tests/held_at_the_doors_tests.rs`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
use chrono::Utc;

use super::*;
use crate::storage::WalletStorageWriter;

/// A transaction that spends the coins `of`, `n` its own mark.
fn spending(of: &[(String, u32)], n: usize) -> Transaction {
    let mut tx = Transaction::new();
    for (txid, vout) in of {
        let mut input = TransactionInput::new(txid.parse().unwrap(), *vout);
        input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        tx.inputs_mut().push(input);
    }
    let lock = || LockingScript::from_hex("51").unwrap();
    let satoshis = 1000 + n as u64;
    tx.outputs_mut()
        .push(TransactionOutput::new(satoshis, lock()));
    tx.outputs_mut().push(TransactionOutput::new(500, lock()));
    tx
}

/// A store that asks for proofs at height 100 and below, and its user.
async fn store() -> (StorageSqlx, i64) {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("held", &"0".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    crate::storage::MonitorStorage::set_max_acceptable_proof_height(&store, 100)
        .await
        .unwrap();
    let (user, _) = store.find_or_insert_user(&"a".repeat(66)).await.unwrap();
    (store, user.user_id)
}

/// `tx` as a payment of the wallet's that reads `word`.
async fn stands(store: &StorageSqlx, user: i64, tx: &Transaction, word: &str) -> i64 {
    let mut write = store.write_tx().await.unwrap();
    let id = sqlx::query(
        "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, \
         lock_time, description, txid, raw_tx, created_at, updated_at) \
         VALUES (?1, ?4, ?2, 1, 1000, 1, 0, 'a link', ?2, ?3, ?5, ?5)",
    )
    .bind(user)
    .bind(tx.id())
    .bind(tx.to_binary())
    .bind(word)
    .bind(Utc::now())
    .execute(&mut *write)
    .await
    .unwrap()
    .last_insert_rowid();
    let raw = tx.to_binary();
    super::super::recovery_records::record_inputs_on(&mut write, &tx.id(), &raw)
        .await
        .unwrap();
    super::super::storage_sqlx::commit(write).await.unwrap();
    id
}

/// What SQLite does, in hundreds of its steps, to answer [`StorageSqlx::held_on`] of the
/// first of a chain of `links` unproven payments. All of them are held.
async fn steps_of_a_chain(links: usize) -> usize {
    let (store, user) = store().await;
    let mut ids = Vec::new();
    let mut coin = ("11".repeat(32), 0);
    for n in 0..links {
        let tx = spending(std::slice::from_ref(&coin), n);
        ids.push(stands(&store, user, &tx, "unproven").await);
        coin = (tx.id(), 0);
    }
    let mut conn = store.pool().acquire().await.unwrap();
    let steps = Arc::new(AtomicUsize::new(0));
    let count = steps.clone();
    let mut handle = conn.lock_handle().await.unwrap();
    handle.set_progress_handler(100, move || {
        count.fetch_add(1, Ordering::Relaxed);
        true
    });
    drop(handle);
    let first = &ids[..1];
    let line = super::super::spends::built_on(&mut conn, first)
        .await
        .unwrap();
    steps.store(0, Ordering::Relaxed);
    let held = store.held_on(&mut conn, &line, first).await.unwrap();
    let taken = steps.load(Ordering::Relaxed);
    conn.lock_handle().await.unwrap().remove_progress_handler();
    assert_eq!(held.len(), links);
    taken
}

/// Each payment of a chain is looked at once: twice the links, twice the work.
#[tokio::test]
async fn a_chain_twice_as_long_costs_twice_as_much() {
    let (short, long) = (steps_of_a_chain(30).await, steps_of_a_chain(60).await);
    println!("30 links {short}, 60 links {long}");
    assert!(short > 0);
    assert!(
        2 * long <= 5 * short,
        "30 links took {short}, 60 took {long}"
    );
}

/// A stranger's `tx` in the block at `height`, its proof checked by the store.
async fn mined(store: &StorageSqlx, tx: &Transaction, height: u32) {
    let mut write = store.write_tx().await.unwrap();
    for sql in [
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
         VALUES (?1, ?2, 0, ?3, ?3, x'00', ?4)",
        "INSERT INTO proof_root_checks (txid, height, merkle_root) VALUES (?1, ?2, ?3)",
    ] {
        sqlx::query(sql)
            .bind(tx.id())
            .bind(height)
            .bind("bb".repeat(32))
            .bind(tx.to_binary())
            .execute(&mut *write)
            .await
            .unwrap();
    }
    let raw = tx.to_binary();
    super::super::recovery_records::record_inputs_on(&mut write, &tx.id(), &raw)
        .await
        .unwrap();
    super::super::storage_sqlx::commit(write).await.unwrap();
}

/// A payment of [`what_is_known_of_one_changes_no_answer_of_another`].
struct Made {
    txid: String,
    coins: Vec<(String, u32)>,
    completed: bool,
}

/// THE RULE, over what was made: a coin of it is in `lost`, or what makes one
/// is not `completed` and is beaten itself.
fn rule(made: &[Made], lost: &HashSet<(String, u32)>, at: usize) -> bool {
    made[at].coins.iter().any(|coin| {
        let maker = made.iter().position(|one| one.txid == coin.0);
        lost.contains(coin)
            || maker.is_some_and(|maker| !made[maker].completed && rule(made, lost, maker))
    })
}

/// Payments built on each other at random, some `completed`, some of their
/// coins spent by a mined rival at the depth or above it: what one [`Beaten`]
/// answers of each, asked in any order, is what the rule says of it.
#[tokio::test]
async fn what_is_known_of_one_changes_no_answer_of_another() {
    use rand::{Rng, SeedableRng};
    let mut rng = rand::rngs::StdRng::seed_from_u64(1094);
    let (mut beaten, mut not) = (0, 0);
    for round in 0..12 {
        let (store, user) = store().await;
        let mut made: Vec<Made> = Vec::new();
        let mut lost = HashSet::new();
        for n in 0..12 {
            let mut coins = Vec::new();
            for at in 0..rng.gen_range(1..=3) {
                let coin = if made.is_empty() || rng.gen_bool(0.2) {
                    (format!("{:064x}", 1000 * (round + 1) + 10 * n + at), 0)
                } else {
                    let maker = rng.gen_range(0..made.len());
                    (made[maker].txid.clone(), rng.gen_range(0..2))
                };
                if rng.gen_bool(0.08) {
                    let height = rng.gen_range(99..=102);
                    let rival = spending(std::slice::from_ref(&coin), 5000 + 10 * n + at);
                    mined(&store, &rival, height).await;
                    if height <= 100 {
                        lost.insert(coin.clone());
                    }
                }
                coins.push(coin);
            }
            let completed = rng.gen_bool(0.15);
            let tx = spending(&coins, n);
            let word = if completed { "completed" } else { "unproven" };
            stands(&store, user, &tx, word).await;
            let txid = tx.id();
            made.push(Made {
                txid,
                coins,
                completed,
            });
        }
        let mut conn = store.pool().acquire().await.unwrap();
        let mut known = Beaten::default();
        for _ in 0..30 {
            let at = rng.gen_range(0..made.len());
            let told = known.of(&mut conn, &made[at].txid).await.unwrap();
            assert_eq!(told, rule(&made, &lost, at), "round {round}, payment {at}");
            beaten += usize::from(told);
            not += usize::from(!told);
        }
    }
    assert!(beaten > 50 && not > 50, "{beaten} beaten, {not} not");
}
