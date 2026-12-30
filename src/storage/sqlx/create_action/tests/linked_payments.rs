//! Received payments linked by the coins they share: which of them one action
//! is built on (`one_spender.rs`). A payment is passed over only where it
//! conflicts with one that is kept, so a wallet pays from all that can be
//! spent together; with nothing left that covers, nothing is written and no
//! coin is held.

use super::super::beef_verification::CoinSpends;
use super::super::{create_action_internal, AllocatedChangeInput};
use super::Rivals;
use crate::storage::sqlx::StorageSqlx;
use crate::storage::WalletStorageWriter;
use crate::Error;
use bsv_rs::script::{LockingScript, ProtocolEra, UnlockingScript};
use bsv_rs::transaction::{
    Beef, MerklePath, MockChainTracker, Transaction, TransactionInput, TransactionOutput,
};
use bsv_rs::wallet::CreateActionArgs;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde_json::json;
use std::collections::{BTreeSet, HashSet};

const HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 100;
/// The coins the payments can share.
const COINS: u32 = 24;

/// A payment to the wallet: the coins it spends by their numbers, the payments
/// it is built on, each with the output of that (1 or 2), and what it is worth
/// (nothing: its coin is not held).
#[derive(Clone, Debug)]
struct Paid {
    worth: u64,
    coins: Vec<u32>,
    on: Vec<(usize, u32)>,
    proven: bool,
    /// Its place among the arrivals, those of one place as they are listed;
    /// `None` where the store has no row of it, only the bundles of what is
    /// built on it.
    stood: Option<usize>,
}

fn paid(worth: u64, coins: &[u32]) -> Paid {
    Paid {
        worth,
        coins: coins.to_vec(),
        on: Vec::new(),
        proven: false,
        stood: Some(0),
    }
}

/// [`paid`], built on output 1 of `parents`.
fn built(worth: u64, parents: &[usize], coins: &[u32]) -> Paid {
    Paid {
        on: parents.iter().map(|on| (*on, 1)).collect(),
        ..paid(worth, coins)
    }
}

fn proven(one: Paid) -> Paid {
    Paid {
        proven: true,
        ..one
    }
}

/// `group` with its payments arriving in the order `arrivals`.
fn arriving<const N: usize>(mut group: [Paid; N], arrivals: [usize; N]) -> [Paid; N] {
    for (place, at) in arrivals.into_iter().enumerate() {
        group[at].stood = Some(place);
    }
    group
}

/// The payments with a row, in the order of the rows.
fn arrivals(group: &[Paid]) -> Vec<usize> {
    let mut rows: Vec<usize> = (0..group.len()).collect();
    rows.retain(|at| group[*at].stood.is_some());
    rows.sort_by_key(|at| group[*at].stood);
    rows
}

/// Every coin the payment `by` spends, that of a payment below it included.
fn spends(group: &[Paid], by: usize) -> Vec<u32> {
    let below = |(on, vout): &(usize, u32)| 100 * vout + u32::try_from(*on).unwrap();
    let one = &group[by];
    let coins = one.coins.iter().copied();
    coins.chain(one.on.iter().map(below)).collect()
}

/// Puts `at` in `line` after the payments it stands on, down to a proven one.
fn put(group: &[Paid], at: usize, line: &mut Vec<usize>) {
    if line.contains(&at) {
        return;
    }
    for (on, _) in group[at].on.iter().filter(|_| !group[at].proven) {
        put(group, *on, line);
    }
    line.push(at);
}

/// The payment `at` and those it stands on.
fn line(group: &[Paid], at: usize) -> Vec<usize> {
    let mut line = Vec::new();
    put(group, at, &mut line);
    line
}

/// Whether two payments of `a` and `b` spend one coin.
fn conflict(group: &[Paid], a: &[usize], b: &[usize]) -> bool {
    let two = |(x, y): (&usize, &usize)| {
        let theirs = spends(group, *y);
        x != y && spends(group, *x).iter().any(|coin| theirs.contains(coin))
    };
    a.iter().any(|x| b.iter().any(|y| two((x, y))))
}

/// The payments the wallet's coins stand on, in the order they are walked:
/// `first`, the proven ones, then by arrival, each after what it is built on.
fn walked(group: &[Paid], first: Option<usize>) -> Vec<usize> {
    let mut met = Vec::new();
    for at in arrivals(group) {
        if group[at].worth > 0 {
            put(group, at, &mut met);
        }
    }
    let mut order = Vec::new();
    first.iter().for_each(|at| put(group, *at, &mut order));
    let of_met = |at: &usize| met.contains(at);
    let proven = (0..group.len()).filter(|at| group[*at].proven);
    proven
        .filter(of_met)
        .chain(arrivals(group).into_iter().filter(of_met))
        .for_each(|at| put(group, at, &mut order));
    order
}

/// Those of `order` that are kept.
fn kept(group: &[Paid], order: &[usize]) -> BTreeSet<usize> {
    let mut kept = BTreeSet::new();
    for at in order {
        let beaten = kept.iter().any(|k| conflict(group, &[*at], &[*k]));
        let stands = group[*at].on.iter().all(|(on, _)| kept.contains(on));
        if group[*at].proven || (stands && !beaten) {
            kept.insert(*at);
        }
    }
    kept
}

fn worth(group: &[Paid], set: &BTreeSet<usize>) -> u64 {
    set.iter().map(|at| group[*at].worth).sum()
}

/// The transactions of `group`, and the bundle that proves their coins' maker.
struct Made {
    txs: Vec<Transaction>,
    proof: Beef,
    tracker: MockChainTracker,
}

fn output(satoshis: u64) -> TransactionOutput {
    TransactionOutput::new(satoshis, LockingScript::from_hex("51").unwrap())
}

fn made(group: &[Paid]) -> Made {
    let spending = |txid, vout| {
        let mut input = TransactionInput::new(txid, vout);
        input.unlocking_script = Some(UnlockingScript::from_hex("").unwrap());
        input
    };
    let first = spending(crate::tid(&"11".repeat(32)), 0);
    let coins = (0..COINS).map(|_| output(50_000)).collect();
    let maker = Transaction::with_params(1, vec![first], coins, 0);
    let mut txs: Vec<Transaction> = Vec::new();
    for (at, one) in group.iter().enumerate() {
        let coins = one.coins.iter().map(|coin| spending(maker.txid(), *coin));
        let on = one.on.iter();
        let on = on.map(|(on, vout)| spending(txs[*on].txid(), *vout));
        // The second output tells two payments apart; it and the third are
        // built on.
        let second = output(1 + u64::try_from(at).unwrap());
        let inputs = coins.chain(on).collect();
        txs.push(Transaction::with_params(
            1,
            inputs,
            vec![output(one.worth), second, output(1)],
            0,
        ));
    }
    let bump = MerklePath::from_coinbase_txid(maker.txid(), HEIGHT);
    let mut tracker = MockChainTracker::new(HEIGHT + 20);
    tracker.add_root(HEIGHT, bump.compute_root(None).unwrap().to_string());
    let mut proof = Beef::new();
    let index = proof.merge_bump(bump);
    proof.merge_raw_tx(maker.to_binary(), Some(index)).unwrap();
    for (tx, height) in txs.iter().zip(HEIGHT + 1..) {
        let bump = MerklePath::from_coinbase_txid(tx.txid(), height);
        tracker.add_root(height, bump.compute_root(None).unwrap().to_string());
    }
    Made {
        txs,
        proof,
        tracker,
    }
}

async fn run(storage: &StorageSqlx, sql: &'static str) {
    sqlx::query(sql).execute(storage.writer()).await.unwrap();
}

async fn store() -> (StorageSqlx, i64) {
    let storage = StorageSqlx::in_memory().await.unwrap();
    storage.migrate("linked", "02test_key").await.unwrap();
    storage.make_available().await.unwrap();
    let (user, _) = storage.find_or_insert_user("02linked_user").await.unwrap();
    (storage, user.user_id)
}

/// The store holds the payments of `group` and nothing else, each on a node's
/// word or with its proof; the coin of `named` is no change of the wallet's.
async fn hold(
    storage: &StorageSqlx,
    user_id: i64,
    group: &[Paid],
    made: &Made,
    named: Option<usize>,
) {
    for gone in [
        "DELETE FROM outputs",
        "DELETE FROM tx_labels_map",
        "DELETE FROM transactions",
        "DELETE FROM proven_tx_reqs",
        "DELETE FROM proof_root_checks",
        "DELETE FROM proven_txs",
        "DELETE FROM action_records",
        "DELETE FROM broadcast_seen",
    ] {
        run(storage, gone).await;
    }
    let basket = storage.find_or_create_default_basket(user_id).await;
    let basket = basket.unwrap().basket_id;
    // Each payment's bundle: every one listed before it.
    let mut bundles = vec![made.proof.clone()];
    for (tx, at) in made.txs.iter().zip(0..) {
        let mut next = bundles[at].clone();
        next.merge_raw_tx(tx.to_binary(), None).unwrap();
        bundles.push(next);
    }
    for (at, (one, tx)) in group.iter().zip(&made.txs).enumerate() {
        if one.proven {
            let (txid, raw) = (tx.id(), tx.to_binary());
            let height = HEIGHT + 1 + u32::try_from(at).unwrap();
            let path = MerklePath::from_coinbase_txid(tx.txid(), height);
            let root = path.compute_root(None).unwrap().to_string();
            sqlx::query(
                "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, \
                 raw_tx, created_at, updated_at) \
                 VALUES (?, ?, 0, '', ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
            )
            .bind(&txid)
            .bind(height)
            .bind(&root)
            .bind(path.to_binary().unwrap())
            .bind(&raw)
            .execute(storage.writer())
            .await
            .unwrap();
        }
    }
    for at in arrivals(group) {
        let (one, tx) = (&group[at], &made.txs[at]);
        let (txid, raw) = (tx.id(), tx.to_binary());
        sqlx::query(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
             version, lock_time, description, txid, raw_tx, proven_tx_id, created_at, updated_at) \
             VALUES (?1, ?2, ?3, 0, 0, 1, 0, 'received', ?3, ?4, \
             (SELECT proven_tx_id FROM proven_txs WHERE txid = ?3), \
             CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
        )
        .bind(user_id)
        .bind(if one.proven { "completed" } else { "unproven" })
        .bind(&txid)
        .bind(&raw)
        .execute(storage.writer())
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, status, raw_tx, input_beef, history, notify, \
             created_at, updated_at) \
             VALUES (?, ?, ?, ?, '{}', '{}', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
        )
        .bind(&txid)
        .bind(if one.proven { "completed" } else { "unmined" })
        .bind(&raw)
        .bind(bundles[at].to_binary().unwrap())
        .execute(storage.writer())
        .await
        .unwrap();
        if one.worth == 0 {
            continue;
        }
        sqlx::query(
            "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, \
             locking_script, txid, type, spendable, change, provided_by, purpose, \
             derivation_prefix, derivation_suffix, output_description, created_at, updated_at) \
             SELECT user_id, transaction_id, ?, 0, ?, x'51', txid, 'P2PKH', 1, ?, 'storage', \
             'receive', 'cA==', 'cw==', 'a coin', created_at, updated_at \
             FROM transactions WHERE txid = ?",
        )
        .bind(basket)
        .bind(i64::try_from(one.worth).unwrap())
        .bind(named != Some(at))
        .bind(&txid)
        .execute(storage.writer())
        .await
        .unwrap();
    }
    run(
        storage,
        "INSERT INTO proof_root_checks (txid, height, merkle_root, checked_at) \
         SELECT txid, height, merkle_root, CURRENT_TIMESTAMP FROM proven_txs",
    )
    .await;
    run(
        storage,
        "INSERT INTO broadcast_seen (txid, provider, status, seen_at) \
         SELECT txid, 'a node', 'seen', CURRENT_TIMESTAMP FROM transactions",
    )
    .await;
    run(
        storage,
        "INSERT INTO action_records (transaction_id, over_unproven) \
         SELECT transaction_id, 0 FROM transactions",
    )
    .await;
}

/// Rows held, and coins out of offer.
async fn rows(storage: &StorageSqlx) -> (i64, i64) {
    sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM transactions) + (SELECT COUNT(*) FROM outputs) \
              + (SELECT COUNT(*) FROM proven_tx_reqs), \
         (SELECT COUNT(*) FROM outputs WHERE spendable = 0 OR spent_by IS NOT NULL)",
    )
    .fetch_one(storage.pool())
    .await
    .unwrap()
}

/// What a payment out names of the wallet's group: a coin among its inputs,
/// and one its `inputBEEF` brings with what it stands on.
#[derive(Clone, Copy, Debug, Default)]
struct Names {
    input: Option<usize>,
    brings: Option<usize>,
}

/// A payment of `need` by the wallet that holds `group`: the payments it
/// spends, or what the refusal says can be spent. Never built over two
/// spenders of one coin, nor refused for them; short of funds, nothing written
/// and no coin held.
async fn pays(
    (storage, user_id): &(StorageSqlx, i64),
    group: &[Paid],
    need: u64,
    names: Names,
) -> Result<BTreeSet<usize>, u64> {
    let made = made(group);
    hold(storage, *user_id, group, &made, names.input).await;
    let before = rows(storage).await;
    let input = |at: usize| {
        json!({ "outpoint": format!("{}.0", made.txs[at].id()),
            "inputDescription": "a coin", "unlockingScriptLength": 1 })
    };
    let inputs: Vec<_> = names.input.into_iter().map(input).collect();
    let mut args: CreateActionArgs = serde_json::from_value(json!({
        "description": "a payment out",
        "inputs": inputs,
        "outputs": [{ "lockingScript": "51", "satoshis": need,
            "outputDescription": "the recipient" }],
    }))
    .unwrap();
    args.input_beef = names.brings.map(|at| {
        let mut bundle = made.proof.clone();
        for at in line(group, at) {
            bundle.merge_raw_tx(made.txs[at].to_binary(), None).unwrap();
        }
        bundle.to_binary().unwrap()
    });
    let answer = create_action_internal(storage, Some(&made.tracker), *user_id, args).await;
    assert!(storage.in_flight_picks().reserved().is_empty());
    match answer {
        Ok(action) => {
            let place = |txid: &str| made.txs.iter().position(|tx| tx.id() == txid).unwrap();
            let bundle = Beef::from_binary(&action.input_beef.unwrap()).unwrap();
            let mut spent = HashSet::new();
            for entry in bundle.txs() {
                for input in entry.tx().unwrap().inputs() {
                    let coin = (input.get_source_txid().unwrap(), input.source_output_index);
                    assert!(spent.insert(coin), "built over two spenders: {group:?}");
                }
            }
            let inputs = action.inputs.iter();
            Ok(inputs.map(|input| place(&input.source_txid)).collect())
        }
        Err(Error::InsufficientFunds { available, .. }) => {
            assert_eq!(rows(storage).await, before, "{group:?}");
            Err(available)
        }
        Err(other) => panic!("{other}: {need} of {group:?}"),
    }
}

/// A payment of `need` out of `group` alone.
async fn once(group: &[Paid], need: u64) -> Result<Vec<usize>, u64> {
    let answer = pays(&store().await, group, need, Names::default()).await;
    answer.map(|spent| spent.into_iter().collect())
}

/// Of three in a row the middle one conflicts with both: where an end stood
/// first both ends are spent, where the middle stood first it alone is.
#[tokio::test]
async fn of_three_payments_in_a_row_the_one_that_stood_first_is_kept() {
    let group = [
        paid(5_000, &[1]),
        paid(10_000, &[1, 2]),
        paid(11_000, &[2]),
        paid(4_000, &[3]),
        paid(4_000, &[4]),
        paid(4_000, &[5]),
    ];
    assert_eq!(once(&group, 25_000).await, Ok(vec![0, 2, 3, 4, 5]));
    let middle_first = arriving(group, [1, 0, 2, 3, 4, 5]);
    assert_eq!(once(&middle_first, 25_000).await, Err(22_000));
}

#[tokio::test]
async fn every_second_payment_of_a_chain_is_spent_beside_a_free_one() {
    let group = [
        paid(5_000, &[1]),
        paid(4_000, &[1, 2]),
        paid(3_000, &[2, 3]),
        paid(1_200, &[3]),
        paid(1_500, &[4]),
    ];
    assert_eq!(once(&group, 9_400).await, Ok(vec![0, 2, 4]));
    assert_eq!(once(&group, 9_600).await, Err(9_500));
    // The two between them first: they conflict, and the first of them is
    // kept with the end it leaves alone.
    let between_first = arriving(group, [1, 2, 0, 3, 4]);
    assert_eq!(once(&between_first, 6_600).await, Ok(vec![1, 3, 4]));
    assert_eq!(once(&between_first, 9_400).await, Err(6_700));
}

#[tokio::test]
async fn of_a_ring_of_three_one_is_kept_and_of_a_ring_of_four_two() {
    let three = [
        paid(3_000, &[1, 2]),
        paid(4_000, &[2, 3]),
        paid(5_000, &[3, 1]),
    ];
    assert_eq!(once(&three, 5_100).await, Err(3_000));
    let last_first = arriving(three, [2, 0, 1]);
    assert_eq!(once(&last_first, 5_100).await, Err(5_000));

    let four = [
        paid(6_000, &[1, 2]),
        paid(5_000, &[2, 3]),
        paid(4_000, &[3, 4]),
        paid(3_000, &[4, 1]),
    ];
    assert_eq!(once(&four, 9_900).await, Ok(vec![0, 2]));
    assert_eq!(once(&four, 10_100).await, Err(10_000));
    let second_first = arriving(four, [1, 0, 2, 3]);
    assert_eq!(once(&second_first, 8_100).await, Err(8_000));
}

#[tokio::test]
async fn of_two_payments_worth_the_same_the_one_that_stood_first_is_spent() {
    let group = [paid(3_000, &[1]), paid(3_000, &[1]), paid(4_000, &[2])];
    assert_eq!(once(&group, 6_900).await, Ok(vec![0, 2]));
    let second_first = arriving(group, [1, 0, 2]);
    assert_eq!(once(&second_first, 6_900).await, Ok(vec![1, 2]));
    assert_eq!(once(&second_first, 7_100).await, Err(7_000));
}

/// Though the others stood first, the proven one has its coins, and so has the
/// one the call names or its bundle brings; what only a payment passed over
/// conflicted with is spent.
#[tokio::test]
async fn a_proven_payment_and_a_named_or_brought_one_inside_a_chain_are_kept() {
    let mut group = [
        paid(5_000, &[1]),
        paid(1_000, &[1, 2]),
        paid(4_000, &[2, 3]),
        paid(3_000, &[3]),
    ];
    let named = Names {
        input: Some(1),
        ..Names::default()
    };
    let brought = Names {
        brings: Some(1),
        ..Names::default()
    };
    for names in [named, brought] {
        let covered = pays(&store().await, &group, 3_900, names).await;
        assert_eq!(covered, Ok(BTreeSet::from([1, 3])));
        // At once with all the others, and one after another.
        for need in [4_100, 12_500] {
            let short = pays(&store().await, &group, need, names).await;
            assert_eq!(short, Err(4_000));
        }
    }
    group[1].proven = true;
    assert_eq!(once(&group, 3_900).await, Ok(vec![1, 3]));
    for need in [4_100, 12_500] {
        assert_eq!(once(&group, need).await, Err(4_000));
    }
}

/// The payment at 2, its coin not held, is built on by two that lose a coin
/// each to others. It holds its own coin all the same where it stood before
/// the last one, whose coin waits.
#[tokio::test]
async fn a_payment_none_of_whose_coins_can_be_spent_keeps_the_coin_it_had_first() {
    let mut group = [
        paid(2_600, &[2]),
        paid(2_700, &[3]),
        paid(0, &[1]),
        built(2_500, &[2], &[2]),
        built(2_400, &[2], &[3]),
        paid(4_500, &[1]),
    ];
    group[4].on = vec![(2, 2)];
    assert_eq!(once(&group, 12_000).await, Err(5_300));
    let last_first = arriving(group, [5, 0, 1, 2, 3, 4]);
    assert_eq!(once(&last_first, 12_000).await, Err(9_800));
}

/// The payment at 3 stands on a proven one and on the one at 2, whose rival at
/// 4 has a payment built on it that loses its own coin. The one at 1 spends
/// the coin the proven one has: it is passed over whatever becomes of them.
#[tokio::test]
async fn a_rival_of_a_proven_payment_is_never_kept_beside_what_is_built_on_that() {
    let group = [
        proven(paid(0, &[1])),
        paid(3_200, &[1]),
        paid(0, &[2]),
        built(3_000, &[0, 2], &[]),
        paid(0, &[2]),
        built(3_600, &[4], &[3]),
        paid(3_700, &[3]),
        paid(1_200, &[5]),
    ];
    assert_eq!(once(&group, 7_000).await, Ok(vec![3, 6, 7]));
    assert_eq!(once(&group, 8_000).await, Err(7_900));
    let rival_first = arriving(group, [0, 1, 4, 5, 2, 3, 6, 7]);
    assert_eq!(once(&rival_first, 7_000).await, Err(4_800));
}

#[tokio::test]
async fn of_two_built_on_a_proven_payment_and_on_one_not_held_the_first_is_kept() {
    let group = [
        proven(paid(0, &[1])),
        paid(3_000, &[1]),
        built(2_000, &[0], &[4]),
        paid(0, &[4]),
        built(2_500, &[3], &[2]),
        paid(2_600, &[2]),
        paid(2_000, &[5]),
    ];
    assert_eq!(once(&group, 5_600).await, Ok(vec![2, 5, 6]));
    assert_eq!(once(&group, 7_000).await, Err(6_600));
    let others_first = arriving(group, [0, 1, 3, 4, 2, 5, 6]);
    assert_eq!(once(&others_first, 5_600).await, Err(4_500));
}

/// The payment at 2 stands on a proven one and on one the store holds no row
/// of, or a later row: that one stood when the payment built on it came.
#[tokio::test]
async fn a_parent_stands_from_when_the_first_built_on_it_came() {
    let mut group = [
        proven(paid(0, &[1])),
        paid(0, &[2]),
        built(3_000, &[0, 1], &[]),
        paid(3_100, &[2]),
        paid(4_000, &[3]),
    ];
    let (child_and_free, rival_and_free) = (7_000, 7_100);
    for (parent, child, rival, left) in [
        (None, 1, 2, child_and_free),
        (None, 2, 1, rival_and_free),
        (Some(3), 1, 2, child_and_free),
        (Some(3), 2, 1, rival_and_free),
        (Some(1), 3, 2, child_and_free),
    ] {
        group[1].stood = parent;
        group[2].stood = Some(child);
        group[3].stood = Some(rival);
        assert_eq!(once(&group, 7_200).await, Err(left), "{group:?}");
    }
}

/// The pick comes to the last and to the middle one, and the middle one stood
/// first; the one it has not come to stood before both and has the middle
/// one's coin, so the last is given back.
#[tokio::test]
async fn a_payment_passed_over_for_one_that_has_lost_its_coin_is_spent() {
    let group = [paid(5_000, &[1]), paid(3_000, &[1, 2]), paid(40_000, &[2])];
    assert_eq!(once(&group, 40_600).await, Ok(vec![0, 2]));
    assert_eq!(once(&group, 45_100).await, Err(45_000));
}

/// WHAT THE ORDER DOES NOT FIND: the one that stood first is kept, though the
/// two it conflicts with cover more together. No search is made for them.
#[tokio::test]
async fn two_payments_that_cover_more_than_the_one_kept_are_not_searched_for() {
    let group = [
        paid(10_000, &[1, 2]),
        paid(6_000, &[1]),
        paid(6_000, &[2]),
        paid(1_000, &[3]),
    ];
    assert_eq!(once(&group, 11_500).await, Err(11_000));
    assert_eq!(once(&group, 10_800).await, Ok(vec![0, 3]));
}

/// Up to six payments in any order of arrival, most of them linked: by a coin
/// they share, or one built on others. Of some the wallet does not hold the
/// coin, and of some of those the store has no row; any may be proven, and no
/// two proven ones conflict.
fn a_group(rng: &mut StdRng) -> Vec<Paid> {
    let mut group: Vec<Paid> = Vec::new();
    for at in 0..rng.gen_range(2..=6) {
        let mut coins = BTreeSet::new();
        for _ in 0..rng.gen_range(1..=3) {
            coins.insert(rng.gen_range(0..6));
        }
        let coins: Vec<u32> = coins.into_iter().collect();
        let mut one = paid(rng.gen_range(1_000..12_000), &coins);
        for _ in 0..2 {
            if at > 0 && rng.gen_bool(0.25) {
                let on = rng.gen_range(0..at);
                one.on.retain(|(other, _)| *other != on);
                one.on.push((on, rng.gen_range(1..=2)));
            }
        }
        one.stood = Some(rng.gen_range(0..100));
        if rng.gen_bool(0.25) {
            one.worth = 0;
            one.stood = one.stood.filter(|_| rng.gen_bool(0.5));
        }
        group.push(one);
        group[at].proven = true;
        let proven = |other: usize| group[other].proven && conflict(&group, &[at], &[other]);
        group[at].proven = !(0..at).any(proven) && rng.gen_bool(0.2);
    }
    group
}

/// What the pick keeps of the whole group, all its coins met at once.
fn kept_at_once(group: &[Paid], made: &Made) -> BTreeSet<usize> {
    let mut bundle = made.proof.clone();
    for at in walked(group, None) {
        let tx = &made.txs[at];
        let height = HEIGHT + 1 + u32::try_from(at).unwrap();
        let path = MerklePath::from_coinbase_txid(tx.txid(), height);
        let bump = group[at].proven.then(|| bundle.merge_bump(path));
        bundle.merge_raw_tx(tx.to_binary(), bump).unwrap();
    }
    let mut spends = CoinSpends::default();
    spends.add_held(&bundle).unwrap();
    let held = (0..group.len()).filter(|at| group[*at].worth > 0);
    let coins: Vec<AllocatedChangeInput> = held
        .map(|at| AllocatedChangeInput {
            output_id: i64::try_from(at).unwrap(),
            txid: made.txs[at].id(),
            ..AllocatedChangeInput::default()
        })
        .collect();
    let mut rivals = Rivals::default();
    rivals.meet(&spends, &coins);
    for (at, row) in arrivals(group).into_iter().zip(1..) {
        let by = *made.txs[at].txid().as_wire_bytes();
        rivals.stood.insert(by, row);
    }
    rivals.pass_over(&[]);
    let passed: HashSet<i64> = rivals.passed().collect();
    let kept = coins.iter().filter(|c| !passed.contains(&c.output_id));
    kept.map(|c| usize::try_from(c.output_id).unwrap())
        .collect()
}

/// 1,000 made groups of the fixed `seed`.
async fn any_linked_payments(seed: u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let store = store().await;
    let (mut paid_out, mut short, mut linked) = (0, 0, 0);
    for round in 0..1_000 {
        let group = a_group(&mut rng);
        let case = format!("{round}: {group:?}");
        let order = walked(&group, None);
        let stay = kept(&group, &order);
        let mut coins: BTreeSet<usize> = (0..group.len()).collect();
        coins.retain(|at| group[*at].worth > 0);
        let taken: BTreeSet<usize> = coins.intersection(&stay).copied().collect();
        assert_eq!(kept_at_once(&group, &made(&group)), taken, "{case}");
        // No two that are kept spend one coin; one passed over, or something
        // it stands on, spends a coin of one kept that stood before that.
        let stay: Vec<usize> = stay.into_iter().collect();
        assert!(!conflict(&group, &stay, &stay), "{case}");
        let place = |at: &usize| order.iter().position(|other| other == at);
        let beaten = |at: &usize| {
            let first = |k: &&usize| group[**k].proven || place(k) < place(at);
            let mut before = stay.iter().filter(first);
            before.any(|k| conflict(&group, &[*at], &[*k]))
        };
        for passed in coins.difference(&taken) {
            assert!(line(&group, *passed).iter().any(beaten), "{passed} {case}");
        }
        linked += i32::from(taken.len() < coins.len());

        // One of five names a coin that no proven payment is against.
        let named = rng.gen_range(0..group.len());
        let of_named = line(&group, named);
        let mut mined: Vec<usize> = (0..group.len()).collect();
        mined.retain(|at| group[*at].proven);
        let free = group[named].worth > 0
            && !conflict(&group, &of_named, &of_named)
            && !conflict(&group, &of_named, &mined);
        let names = Names {
            input: (free && rng.gen_bool(0.3)).then_some(named),
            ..Names::default()
        };
        let all = worth(&group, &coins);
        let need = rng.gen_range(all / 4..=all).max(1);
        let covers = worth(&group, &kept(&group, &walked(&group, names.input)));
        match pays(&store, &group, need, names).await {
            Ok(spent) => {
                paid_out += 1;
                assert!(names.input.is_none_or(|at| spent.contains(&at)), "{case}");
            }
            Err(available) => {
                short += 1;
                // What is kept is short; or all the coins together are, and no
                // two were ever set side by side.
                let figure = available == covers || available == all;
                assert!(figure, "{available} of {covers}, {names:?}, {case}");
                assert!(available < need + 300, "{available} covers {need}: {case}");
            }
        }
    }
    println!("GROUPS {linked} with one passed over; {paid_out} paid, {short} short");
    assert!(paid_out > 200 && short > 200 && linked > 300);
}

#[tokio::test]
async fn of_any_linked_payments_the_first_that_stood_are_kept() {
    any_linked_payments(1_086).await;
}

#[tokio::test]
async fn of_any_other_linked_payments_the_first_that_stood_are_kept() {
    any_linked_payments(1_087).await;
}

#[tokio::test]
async fn of_a_third_draw_of_linked_payments_the_first_that_stood_are_kept() {
    any_linked_payments(1_088).await;
}
