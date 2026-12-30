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
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde_json::json;
use std::collections::{BTreeSet, HashSet};

const HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 100;
/// The coins the payments can share.
const COINS: u32 = 24;

/// A payment to the wallet: the coins it spends by their numbers, the payment
/// it is built on with the output of that (1 or 2), and what it is worth
/// (nothing: its coin is not held).
#[derive(Clone, Debug)]
struct Paid {
    worth: u64,
    coins: Vec<u32>,
    on: Option<(usize, u32)>,
    proven: bool,
}

fn paid(worth: u64, coins: &[u32]) -> Paid {
    Paid {
        worth,
        coins: coins.to_vec(),
        on: None,
        proven: false,
    }
}

/// Every coin the payment `at` stands on, and who spends it: its own and those
/// of the payments below it, down to a proven one.
fn line(group: &[Paid], at: usize) -> Vec<(u32, usize)> {
    let mut spends = Vec::new();
    let mut next = Some(at);
    while let Some(by) = next {
        let one = &group[by];
        spends.extend(one.coins.iter().map(|coin| (*coin, by)));
        // The coin of the payment below.
        let below = |(on, vout)| (100 * vout + u32::try_from(on).unwrap(), by);
        spends.extend(one.on.map(below));
        next = one.on.filter(|_| !one.proven).map(|(on, _)| on);
    }
    spends
}

fn conflict(group: &[Paid], a: usize, b: usize) -> bool {
    let (a, b) = (line(group, a), line(group, b));
    let two = |(coin, by): &(u32, usize)| b.iter().any(|(c, other)| c == coin && other != by);
    a.iter().any(two)
}

/// No two of `kept` conflict, and each payment not in `offered` conflicts with
/// one of them.
fn passed_over(group: &[Paid], kept: &BTreeSet<usize>, offered: &BTreeSet<usize>) -> bool {
    let beside = |at: usize| kept.iter().any(|k| *k != at && conflict(group, at, *k));
    let out = |at: &usize| !offered.contains(at);
    !kept.iter().any(|at| beside(*at)) && (0..group.len()).filter(out).all(beside)
}

/// Every set of some of `group`.
fn sets(group: &[Paid]) -> impl Iterator<Item = BTreeSet<usize>> {
    let len = group.len();
    (0u32..1 << len).map(move |bits| (0..len).filter(|at| bits & (1 << at) != 0).collect())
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
        let on = one.on.map(|(on, vout)| spending(txs[on].txid(), vout));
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
    let mut beef = made.proof.clone();
    for ((at, one), tx) in group.iter().enumerate().zip(&made.txs) {
        let (txid, raw) = (tx.id(), tx.to_binary());
        if one.proven {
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
        .bind(beef.to_binary().unwrap())
        .execute(storage.writer())
        .await
        .unwrap();
        beef.merge_raw_tx(raw, None).unwrap();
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

/// A payment of `need` by the wallet that holds `group`, the coin of `named`
/// among its inputs: the payments it spends, or what the refusal says can be
/// spent. Never built over two spenders of one coin; short of funds, nothing
/// written and no coin held.
async fn pays(
    (storage, user_id): &(StorageSqlx, i64),
    group: &[Paid],
    need: u64,
    named: Option<usize>,
) -> Result<BTreeSet<usize>, u64> {
    let made = made(group);
    hold(storage, *user_id, group, &made, named).await;
    let before = rows(storage).await;
    let input = |at: usize| {
        json!({ "outpoint": format!("{}.0", made.txs[at].id()),
            "inputDescription": "a coin", "unlockingScriptLength": 1 })
    };
    let inputs: Vec<_> = named.into_iter().map(input).collect();
    let args = serde_json::from_value(json!({
        "description": "a payment out",
        "inputs": inputs,
        "outputs": [{ "lockingScript": "51", "satoshis": need,
            "outputDescription": "the recipient" }],
    }))
    .unwrap();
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
        Err(other) => panic!("{other:?}: {need} of {group:?}"),
    }
}

/// A payment of `need` out of `group` alone.
async fn once(group: &[Paid], need: u64) -> Result<Vec<usize>, u64> {
    let answer = pays(&store().await, group, need, None).await;
    answer.map(|spent| spent.into_iter().collect())
}

/// The one in the middle conflicts with a kept one, and what it alone
/// conflicted with is spent beside that.
#[tokio::test]
async fn a_payment_that_conflicts_with_none_that_is_kept_is_spent() {
    let free = [paid(4_000, &[3]), paid(4_000, &[4]), paid(4_000, &[5])];
    let mut group = vec![paid(5_000, &[1]), paid(10_000, &[1, 2]), paid(11_000, &[2])];
    group.extend(free);
    assert_eq!(once(&group, 25_000).await, Ok(vec![0, 2, 3, 4, 5]));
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
}

#[tokio::test]
async fn a_chain_of_four_worth_more_at_each_step_is_spent_from_its_end() {
    let group = [
        paid(3_000, &[1]),
        paid(4_000, &[1, 2]),
        paid(5_000, &[2, 3]),
        paid(6_000, &[3]),
    ];
    assert_eq!(once(&group, 9_900).await, Ok(vec![1, 3]));
    assert_eq!(once(&group, 10_100).await, Err(10_000));
}

#[tokio::test]
async fn of_a_ring_of_three_the_one_worth_most_is_spent() {
    let group = [
        paid(3_000, &[1, 2]),
        paid(4_000, &[2, 3]),
        paid(5_000, &[3, 1]),
    ];
    assert_eq!(once(&group, 4_900).await, Ok(vec![2]));
    assert_eq!(once(&group, 5_100).await, Err(5_000));
}

/// Whatever the others are worth, the proven one has its coins, and so has the
/// one the call names; what only a payment passed over conflicted with is
/// spent.
#[tokio::test]
async fn a_proven_payment_and_a_named_one_inside_a_chain_are_kept() {
    let mut group = [
        paid(5_000, &[1]),
        paid(1_000, &[1, 2]),
        paid(4_000, &[2, 3]),
        paid(3_000, &[3]),
    ];
    let named = pays(&store().await, &group, 3_900, Some(1)).await;
    assert_eq!(named, Ok(BTreeSet::from([1, 3])));
    // At once with all the others, and one after another.
    for need in [4_100, 12_500] {
        let short = pays(&store().await, &group, need, Some(1)).await;
        assert_eq!(short, Err(4_000));
    }
    group[1].proven = true;
    assert_eq!(once(&group, 3_900).await, Ok(vec![1, 3]));
    for need in [4_100, 12_500] {
        assert_eq!(once(&group, need).await, Err(4_000));
    }
}

/// The first, whose own coin the wallet does not hold, is worth most by the two
/// payments built on it, and both of them lose a coin to others: it is spent by
/// nothing, and wins nothing.
#[tokio::test]
async fn a_payment_none_of_whose_coins_can_be_spent_wins_nothing() {
    let mut group = [
        paid(0, &[1]),
        paid(2_500, &[2]),
        paid(2_400, &[3]),
        paid(4_500, &[1]),
        paid(2_600, &[2]),
        paid(2_700, &[3]),
    ];
    group[1].on = Some((0, 1));
    group[2].on = Some((0, 2));
    assert_eq!(once(&group, 9_700).await, Ok(vec![3, 4, 5]));
    assert_eq!(once(&group, 14_400).await, Err(9_800));
}

/// WHAT THE ORDER DOES NOT FIND: the one worth most is kept, though the two it
/// conflicts with are worth more together. No search is made for them.
#[tokio::test]
async fn two_payments_worth_more_together_than_the_one_kept_are_not_searched_for() {
    let group = [
        paid(6_000, &[1]),
        paid(10_000, &[1, 2]),
        paid(6_000, &[2]),
        paid(1_000, &[3]),
    ];
    assert_eq!(once(&group, 11_500).await, Err(11_000));
    assert_eq!(once(&group, 10_800).await, Ok(vec![1, 3]));
}

/// Up to six payments, most of them linked: by a coin they share, or one built
/// on another. No two proven ones conflict, and a proven one stands on proven
/// ones.
fn a_group(rng: &mut StdRng) -> Vec<Paid> {
    let mut group: Vec<Paid> = Vec::new();
    for at in 0..rng.gen_range(2..=6) {
        let mut coins = BTreeSet::new();
        for _ in 0..rng.gen_range(1..=3) {
            coins.insert(rng.gen_range(0..6));
        }
        let coins: Vec<u32> = coins.into_iter().collect();
        let on = rng.gen_bool(0.2) && at > 0;
        group.push(Paid {
            on: on.then(|| (rng.gen_range(0..at), rng.gen_range(1..=2))),
            ..paid(rng.gen_range(1_000..12_000), &coins)
        });
        let below = group[at].on.is_none_or(|(on, _)| group[on].proven);
        let proven = |other: usize| group[other].proven && conflict(&group, at, other);
        group[at].proven = below && !(0..at).any(proven) && rng.gen_bool(0.15);
    }
    group
}

/// What the pick keeps of the whole group at once.
fn kept_of(group: &[Paid], made: &Made) -> BTreeSet<usize> {
    let mut bundle = made.proof.clone();
    for (at, tx) in made.txs.iter().enumerate() {
        let height = HEIGHT + 1 + u32::try_from(at).unwrap();
        let path = MerklePath::from_coinbase_txid(tx.txid(), height);
        let bump = group[at].proven.then(|| bundle.merge_bump(path));
        bundle.merge_raw_tx(tx.to_binary(), bump).unwrap();
    }
    let mut spends = CoinSpends::default();
    spends.add_held(&bundle).unwrap();
    let coins: Vec<AllocatedChangeInput> = made
        .txs
        .iter()
        .zip(0..)
        .map(|(tx, output_id)| AllocatedChangeInput {
            output_id,
            satoshis: tx.outputs()[0].satoshis.unwrap(),
            txid: tx.id(),
            vout: 0,
            locking_script: Vec::new(),
            derivation_prefix: None,
            derivation_suffix: None,
            sender_identity_key: None,
            received: true,
        })
        .collect();
    let picked: Vec<&AllocatedChangeInput> = coins.iter().collect();
    let mut rivals = Rivals::default();
    rivals.pass_over(&spends, &[], &picked);
    let passed: HashSet<i64> = rivals.passed().collect();
    let kept = coins.iter().filter(|c| !passed.contains(&c.output_id));
    kept.map(|c| usize::try_from(c.output_id).unwrap())
        .collect()
}

/// 800 made groups of the fixed `seed`.
async fn any_linked_payments(seed: u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let store = store().await;
    let (mut paid_out, mut short, mut linked) = (0, 0, 0);
    for round in 0..800 {
        let group = a_group(&mut rng);
        let kept = kept_of(&group, &made(&group));
        let case = format!("{round}: {group:?}");
        assert!(passed_over(&group, &kept, &kept), "{kept:?} of {case}");
        linked += i32::from(kept.len() < group.len());

        let all = worth(&group, &(0..group.len()).collect());
        let need = rng.gen_range(all / 4..=all);
        match pays(&store, &group, need, None).await {
            Ok(_) => paid_out += 1,
            Err(available) => {
                short += 1;
                assert!(available < need + 300, "{available} covers {need}: {case}");
                assert!(
                    worth(&group, &kept) < need + 300,
                    "{kept:?} covers {need}: {case}"
                );
                // What is offered to the end: each payment out of it conflicts
                // with one of those in it that can be spent together.
                let mut offered = sets(&group).filter(|set| worth(&group, set) == available);
                let holds = |offered: BTreeSet<usize>| {
                    let within = |kept: &BTreeSet<usize>| kept.is_subset(&offered);
                    let mut kept = sets(&group).filter(within);
                    kept.any(|kept| passed_over(&group, &kept, &offered))
                };
                assert!(offered.any(holds), "{available}: {case}");
            }
        }
    }
    println!("GROUPS {linked} with one passed over; {paid_out} paid, {short} short");
    assert!(paid_out > 150 && short > 150 && linked > 300);
}

#[tokio::test]
async fn of_any_linked_payments_what_is_kept_is_apart_and_whole() {
    any_linked_payments(1_086).await;
}

#[tokio::test]
async fn of_any_other_linked_payments_what_is_kept_is_apart_and_whole() {
    any_linked_payments(1_087).await;
}

#[tokio::test]
async fn of_a_third_draw_of_linked_payments_what_is_kept_is_apart_and_whole() {
    any_linked_payments(1_088).await;
}
