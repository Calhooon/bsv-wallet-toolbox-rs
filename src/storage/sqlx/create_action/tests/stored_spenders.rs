//! What `createAction` answers and writes where the wallet holds two or more
//! received payments that spend one coin, each on a node's word or with its
//! proof, and the call names none of them and brings none: it is built over
//! those the store offers (`contested_change`), of which no two spend one
//! coin, and is refused for none of the pairs. The words are of one moment, so
//! the payment with the lower row is the one that stood first. The answers are
//! recorded in `tests/fixtures/data/stored_spenders.txt`:
//! `UPDATE_STORED_SPENDERS=<folder>` writes those of the version under test.
//!
//! Beside them, over made groups with words of any time: what is offered.

use super::create_action_internal;
use crate::storage::sqlx::contested_change::withheld_makers_on;
use crate::storage::sqlx::recovery_records::record_inputs_on;
use crate::storage::sqlx::which_wait::{which_wait, One};
use crate::storage::sqlx::{StorageSqlx, StorageSqlxOptions};
use crate::storage::WalletStorageWriter;
use crate::Error;
use bsv_rs::primitives::hash::sha256;
use bsv_rs::script::{LockingScript, ProtocolEra, UnlockingScript};
use bsv_rs::transaction::{
    Beef, MerklePath, MockChainTracker, Transaction, TransactionInput, TransactionOutput,
};
use bsv_rs::wallet::CreateActionArgs;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

const HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 100;
/// The coins the payments can share, and one more that no payment spends.
const COINS: u32 = 40;
const RECORDED: &str = include_str!("../../../../../tests/fixtures/data/stored_spenders.txt");

/// A payment to the wallet: the coins it spends by their numbers, the payments
/// it is built on, each with the output of that (counted from the first that
/// is not the wallet's), and what each of its coins is worth (none: the wallet
/// holds none).
#[derive(Clone, Debug, Default)]
struct Paid {
    worth: Vec<u64>,
    coins: Vec<u32>,
    on: Vec<(usize, u32)>,
    proven: bool,
    /// The payments its own bundle proves.
    proves: Vec<usize>,
    /// Its place among the arrivals, those of one place as they are listed;
    /// `None` where the store has no row of it, only the bundles of what is
    /// built on it.
    stood: Option<usize>,
}

fn paid(worth: u64, coins: &[u32]) -> Paid {
    Paid {
        worth: vec![worth],
        coins: coins.to_vec(),
        stood: Some(0),
        ..Paid::default()
    }
}

/// A payment none of whose coins the wallet holds.
fn not_held(coins: &[u32]) -> Paid {
    Paid {
        worth: Vec::new(),
        ..paid(0, coins)
    }
}

/// `one`, built on an output of each of `parents`.
fn built(one: Paid, parents: &[(usize, u32)]) -> Paid {
    Paid {
        on: parents.to_vec(),
        ..one
    }
}

fn proven(one: Paid) -> Paid {
    Paid {
        proven: true,
        ..one
    }
}

/// `group` with its payments arriving in the order `arrivals`.
fn arriving(mut group: Vec<Paid>, arrivals: &[usize]) -> Vec<Paid> {
    for (place, at) in arrivals.iter().enumerate() {
        group[*at].stood = Some(place);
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

/// A store of `group`, and the payment the wallet is asked for.
struct Cell {
    name: String,
    group: Vec<Paid>,
    need: u64,
    /// The action names the rule of received coins.
    named: bool,
    /// The call brings a bundle of a payment that is none of the group.
    unrelated: bool,
}

/// The transactions of a group, and the bundle that proves their coins' maker.
struct Made {
    txs: Vec<Transaction>,
    proof: Beef,
    tracker: MockChainTracker,
}

fn output(satoshis: u64) -> TransactionOutput {
    TransactionOutput::new(satoshis, LockingScript::from_hex("51").unwrap())
}

fn spending(txid: bsv_rs::Txid, vout: u32) -> TransactionInput {
    let mut input = TransactionInput::new(txid, vout);
    input.unlocking_script = Some(UnlockingScript::from_hex("").unwrap());
    input
}

/// The path that proves the payment at `at`.
fn path(tx: &Transaction, at: usize) -> MerklePath {
    MerklePath::from_coinbase_txid(tx.txid(), HEIGHT + 1 + u32::try_from(at).unwrap())
}

fn root(path: &MerklePath) -> String {
    path.compute_root(None).unwrap().to_string()
}

/// `group`, of whose coins the maker is that of `draw`: two draws share none.
fn made(group: &[Paid], draw: u32) -> Made {
    let first = spending(crate::tid(&"11".repeat(32)), draw);
    let coins = (0..COINS).map(|_| output(50_000)).collect();
    let maker = Transaction::with_params(1, vec![first], coins, 0);
    let mut txs: Vec<Transaction> = Vec::new();
    for (one, tells_apart) in group.iter().zip(1..) {
        let coins = one.coins.iter().map(|coin| spending(maker.txid(), *coin));
        let on = one.on.iter().map(|(on, vout)| {
            let held = u32::try_from(group[*on].worth.len()).unwrap();
            spending(txs[*on].txid(), held + vout)
        });
        let inputs = coins.chain(on).collect();
        let worth = one.worth.iter().copied().chain([tells_apart, 1]);
        let outputs = worth.map(output).collect();
        txs.push(Transaction::with_params(1, inputs, outputs, 0));
    }
    let bump = MerklePath::from_coinbase_txid(maker.txid(), HEIGHT);
    let mut tracker = MockChainTracker::new(HEIGHT + 60);
    tracker.add_root(HEIGHT, root(&bump));
    let mut proof = Beef::new();
    let index = proof.merge_bump(bump);
    proof.merge_raw_tx(maker.to_binary(), Some(index)).unwrap();
    for (at, tx) in txs.iter().enumerate() {
        let path = path(tx, at);
        tracker.add_root(path.block_height, root(&path));
    }
    Made {
        txs,
        proof,
        tracker,
    }
}

/// Puts `at` in `line` after the payments it stands on, down to one its bundle
/// proves.
fn put(group: &[Paid], proves: &[usize], at: usize, line: &mut Vec<usize>) {
    if line.contains(&at) {
        return;
    }
    for (on, _) in group[at].on.iter().filter(|_| !proves.contains(&at)) {
        put(group, proves, *on, line);
    }
    line.push(at);
}

/// The bundle the payment `at` came in.
fn bundle(group: &[Paid], made: &Made, at: usize) -> Vec<u8> {
    let mut line = Vec::new();
    put(group, &group[at].proves, at, &mut line);
    let mut bundle = made.proof.clone();
    for of in line {
        let tx = &made.txs[of];
        let proves = group[at].proves.contains(&of);
        let bump = proves.then(|| bundle.merge_bump(path(tx, of)));
        bundle.merge_raw_tx(tx.to_binary(), bump).unwrap();
    }
    bundle.to_binary().unwrap()
}

async fn run(storage: &StorageSqlx, sql: &'static str) {
    sqlx::query(sql).execute(storage.writer()).await.unwrap();
}

/// A store whose random numbers are the same in every cell.
async fn store() -> (StorageSqlx, i64) {
    let options = StorageSqlxOptions {
        rng_seed: Some([86; 32]),
        ..StorageSqlxOptions::default()
    };
    let storage = StorageSqlx::new_with_options("sqlite::memory:", options);
    let storage = storage.await.unwrap();
    storage.migrate("spenders", "02test_key").await.unwrap();
    storage.make_available().await.unwrap();
    let (user, _) = storage
        .find_or_insert_user("02of_the_wallet")
        .await
        .unwrap();
    (storage, user.user_id)
}

/// The store holds the payments of `group`, each on a node's word or with its
/// proof. `over`: each arrived over a parent with no proof. Which of them share
/// a coin is on record once `record_shared_coins` is called.
async fn hold(storage: &StorageSqlx, user_id: i64, group: &[Paid], over: bool, made: &Made) {
    let basket = storage.find_or_create_default_basket(user_id).await;
    let basket = basket.unwrap().basket_id;
    for at in arrivals(group) {
        let (one, tx) = (&group[at], &made.txs[at]);
        let (txid, raw) = (tx.id(), tx.to_binary());
        if one.proven {
            let path = path(tx, at);
            sqlx::query(
                "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, \
                 raw_tx) VALUES (?, ?, 0, '', ?, ?, ?)",
            )
            .bind(&txid)
            .bind(path.block_height)
            .bind(root(&path))
            .bind(path.to_binary().unwrap())
            .bind(&raw)
            .execute(storage.writer())
            .await
            .unwrap();
        }
        sqlx::query(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
             version, lock_time, description, txid, raw_tx, proven_tx_id) \
             VALUES (?1, ?2, ?3, 0, 0, 1, 0, 'received', ?3, ?4, \
             (SELECT proven_tx_id FROM proven_txs WHERE txid = ?3))",
        )
        .bind(user_id)
        .bind(if one.proven { "completed" } else { "unproven" })
        .bind(&txid)
        .bind(&raw)
        .execute(storage.writer())
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, status, raw_tx, input_beef, history, notify) \
             VALUES (?, ?, ?, ?, '{}', '{}')",
        )
        .bind(&txid)
        .bind(if one.proven { "completed" } else { "unmined" })
        .bind(&raw)
        .bind(bundle(group, made, at))
        .execute(storage.writer())
        .await
        .unwrap();
        for (worth, vout) in one.worth.iter().zip(0i64..) {
            sqlx::query(
                "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, \
                 locking_script, txid, type, spendable, change, provided_by, purpose, \
                 derivation_prefix, derivation_suffix, output_description) \
                 SELECT user_id, transaction_id, ?, ?, ?, x'51', txid, 'P2PKH', 1, 1, 'storage', \
                 'receive', 'cA==', 'cw==', 'a coin' FROM transactions WHERE txid = ?",
            )
            .bind(basket)
            .bind(vout)
            .bind(i64::try_from(*worth).unwrap())
            .bind(&txid)
            .execute(storage.writer())
            .await
            .unwrap();
        }
        let mut write = storage.write_tx().await.unwrap();
        record_inputs_on(&mut write, &txid, &raw).await.unwrap();
        write.commit().await.unwrap();
    }
    run(
        storage,
        "INSERT OR IGNORE INTO proof_root_checks (txid, height, merkle_root, checked_at) \
         SELECT txid, height, merkle_root, CURRENT_TIMESTAMP FROM proven_txs",
    )
    .await;
    run(
        storage,
        "INSERT OR IGNORE INTO broadcast_seen (txid, provider, status, seen_at) \
         SELECT txid, 'a node', 'seen', CURRENT_TIMESTAMP FROM transactions",
    )
    .await;
    sqlx::query(
        "INSERT OR IGNORE INTO action_records (transaction_id, over_unproven) \
         SELECT transaction_id, ? FROM transactions",
    )
    .bind(over)
    .execute(storage.writer())
    .await
    .unwrap();
}

/// The rows of the index of inputs.
async fn indexed(storage: &StorageSqlx) -> i64 {
    let count = sqlx::query_scalar("SELECT COUNT(*) FROM tx_inputs");
    count.fetch_one(storage.pool()).await.unwrap()
}

/// Everything the store holds of its actions and coins, but for the times. Of
/// the random words it has the lengths: how many are drawn goes with how many
/// coins are counted. Of the index of inputs it has how many rows there are
/// beyond `indexed`.
async fn held(storage: &StorageSqlx, indexed: i64) -> String {
    sqlx::query_scalar(
        "SELECT (SELECT json_group_array(json_array(transaction_id, proven_tx_id, status, \
          iif(is_outgoing, length(reference), reference), is_outgoing, satoshis, version, \
          lock_time, description, txid, hex(input_beef), hex(raw_tx))) FROM (SELECT * FROM transactions ORDER BY transaction_id)) \
         || (SELECT json_group_array(json_array(output_id, transaction_id, basket_id, spendable, \
          change, vout, satoshis, provided_by, purpose, type, output_description, txid, \
          sender_identity_key, length(derivation_prefix), length(derivation_suffix), \
          custom_instructions, spent_by, \
          sequence_number, spending_description, script_length, script_offset, \
          hex(locking_script))) FROM (SELECT * FROM outputs ORDER BY output_id)) \
         || (SELECT json_group_array(json_array(txid, status, attempts, history, notify, \
          hex(input_beef))) FROM (SELECT * FROM proven_tx_reqs ORDER BY proven_tx_req_id)) \
         || (SELECT json_group_array(json_array(name, number_of_desired_utxos, \
          minimum_desired_utxo_value)) FROM (SELECT * FROM output_baskets ORDER BY basket_id)) \
         || (SELECT json_group_array(json_array(label, transaction_id)) FROM (SELECT label, \
          transaction_id FROM tx_labels_map JOIN tx_labels USING (tx_label_id) ORDER BY 1, 2)) \
         || (SELECT json_array(COUNT(*)) FROM proven_txs) \
         || (SELECT json_array(COUNT(*) - ?) FROM tx_inputs) \
         || (SELECT json_array(COUNT(*)) FROM action_relations)",
    )
    .bind(indexed)
    .fetch_one(storage.pool())
    .await
    .unwrap()
}

/// What the door answers `cell`, and a digest of all the store holds after.
async fn answer(cell: &Cell) -> String {
    let (storage, user_id) = store().await;
    let made = made(&cell.group, 0);
    hold(&storage, user_id, &cell.group, cell.named, &made).await;
    storage.record_shared_coins().await;
    let indexed = indexed(&storage).await;
    let before = held(&storage, indexed).await;
    let mut args: CreateActionArgs = serde_json::from_value(json!({
        "description": "a payment out",
        "outputs": [{ "lockingScript": "51", "satoshis": cell.need,
            "outputDescription": "the recipient" }],
    }))
    .unwrap();
    args.labels = cell.named.then(|| vec!["underReceivedRule".into()]);
    args.input_beef = cell.unrelated.then(|| {
        let maker = made.proof.txs()[0].txid();
        let apart = vec![spending(maker, COINS - 1)];
        let apart = Transaction::with_params(1, apart, vec![output(1_000)], 0);
        let mut bundle = made.proof.clone();
        bundle.merge_raw_tx(apart.to_binary(), None).unwrap();
        bundle.to_binary().unwrap()
    });
    let answer = create_action_internal(&storage, Some(&made.tracker), user_id, args).await;
    assert!(storage.in_flight_picks().reserved().is_empty());
    let after = held(&storage, indexed).await;
    let place = |txid: &str| made.txs.iter().position(|tx| tx.id() == txid);
    match answer {
        Ok(action) => {
            let inputs = action.inputs.iter();
            let over: Vec<String> = inputs
                .map(|input| {
                    let at = place(&input.source_txid).unwrap();
                    format!("{at}.{}", input.source_vout)
                })
                .collect();
            let change = action.outputs.iter().map(|output| output.satoshis);
            let change: Vec<u64> = change.skip(1).collect();
            let bundle = Beef::from_binary(&action.input_beef.unwrap()).unwrap();
            let carries: BTreeSet<usize> = bundle
                .txs()
                .iter()
                .filter_map(|entry| place(&entry.txid().to_string()))
                .collect();
            let wrote = hex::encode(&sha256(after.as_bytes())[..8]);
            format!("over {over:?} change {change:?} carries {carries:?} wrote {wrote}")
        }
        Err(refusal) => {
            let wrote = if after == before { "nothing" } else { "ROWS" };
            match refusal {
                Error::InsufficientFunds { needed, available } => {
                    format!("short: need {needed}, have {available}; wrote {wrote}")
                }
                other => format!("refused: {other}; wrote {wrote}"),
            }
        }
    }
}

/// The door's answer to each of `cells`, beside the recorded one of its name.
async fn answered_as_recorded(part: &str, cells: Vec<Cell>) {
    let mut lines = Vec::new();
    for cell in &cells {
        lines.push(format!("{part}|{}\t{}", cell.name, answer(cell).await));
    }
    if let Ok(folder) = std::env::var("UPDATE_STORED_SPENDERS") {
        let text = lines.join("\n") + "\n";
        std::fs::write(format!("{folder}/stored_spenders_{part}.txt"), text).unwrap();
        return;
    }
    let of_part = |line: &&str| line.split('|').next() == Some(part);
    let recorded: Vec<&str> = RECORDED.lines().filter(of_part).collect();
    assert_eq!(recorded.len(), lines.len(), "{part}");
    let pairs = recorded.iter().zip(&lines);
    let moved: Vec<_> = pairs.filter(|(old, new)| *old != new).collect();
    println!("{part}: {} cells, {} differ", lines.len(), moved.len());
    let first: Vec<_> = moved.iter().take(5).collect();
    assert!(moved.is_empty(), "{} differ: {first:#?}", moved.len());
}

/// Two or three payments of one coin, in either order of arrival, beside none
/// or some that share none; the call brings a bundle of another's or none.
#[tokio::test]
async fn beside_two_or_three_stored_spenders_of_one_coin_the_answer_is_the_recorded_one() {
    let rivals: [&[&[u64]]; 6] = [
        &[&[4_500]],
        &[&[1_200]],
        &[&[2_450, 2_450]],
        &[&[4_500], &[4_500]],
        &[&[1_000], &[2_000, 2_400]],
        &[&[600], &[700]],
    ];
    let mut cells = Vec::new();
    for worth in rivals {
        for last in [false, true] {
            for goods in 0..3 {
                for need in [500, 2_000, 4_000, 4_600, 6_000, 8_700, 12_000] {
                    for unrelated in [false, true] {
                        let mut group = vec![paid(4_500, &[1])];
                        group.extend(worth.iter().map(|worth| Paid {
                            worth: worth.to_vec(),
                            ..paid(0, &[1])
                        }));
                        group.rotate_left(usize::from(last));
                        group.extend((0..goods).map(|at| paid(4_500, &[10 + at])));
                        let name = format!(
                            "{worth:?} last {last} goods {goods} need {need} unrelated {unrelated}"
                        );
                        cells.push(Cell {
                            name,
                            group,
                            need,
                            named: false,
                            unrelated,
                        });
                    }
                }
            }
        }
    }
    assert_eq!(cells.len(), 504);
    answered_as_recorded("pair", cells).await;
}

/// Groups of up to 25 linked by the coins they share, by what they are built
/// on and by what is proven, each with what it is asked for.
fn linked() -> Vec<(&'static str, Vec<Paid>, Vec<u64>)> {
    let row = vec![
        paid(5_000, &[1]),
        paid(10_000, &[1, 2]),
        paid(11_000, &[2]),
        paid(4_000, &[3]),
        paid(4_000, &[4]),
        paid(4_000, &[5]),
    ];
    let chain = vec![
        paid(5_000, &[1]),
        paid(4_000, &[1, 2]),
        paid(3_000, &[2, 3]),
        paid(1_200, &[3]),
        paid(1_500, &[4]),
    ];
    let three = vec![
        paid(3_000, &[1, 2]),
        paid(4_000, &[2, 3]),
        paid(5_000, &[3, 1]),
    ];
    let four = vec![
        paid(6_000, &[1, 2]),
        paid(5_000, &[2, 3]),
        paid(4_000, &[3, 4]),
        paid(3_000, &[4, 1]),
    ];
    let inside = vec![
        paid(5_000, &[1]),
        proven(paid(1_000, &[1, 2])),
        paid(4_000, &[2, 3]),
        paid(3_000, &[3]),
    ];
    let below = vec![
        paid(2_600, &[2]),
        paid(2_700, &[3]),
        not_held(&[1]),
        built(paid(2_500, &[2]), &[(2, 0)]),
        built(paid(2_400, &[3]), &[(2, 1)]),
        paid(4_500, &[1]),
    ];
    let beside_proven = vec![
        proven(not_held(&[1])),
        paid(3_200, &[1]),
        not_held(&[2]),
        built(paid(3_000, &[]), &[(0, 0), (2, 0)]),
        not_held(&[2]),
        built(paid(3_600, &[3]), &[(4, 0)]),
        paid(3_700, &[3]),
        paid(1_200, &[5]),
    ];
    let two_built = vec![
        proven(not_held(&[1])),
        paid(3_000, &[1]),
        built(paid(2_000, &[4]), &[(0, 0)]),
        not_held(&[4]),
        built(paid(2_500, &[2]), &[(3, 0)]),
        paid(2_600, &[2]),
        paid(2_000, &[5]),
    ];
    let mut no_row = vec![
        proven(not_held(&[1])),
        not_held(&[2]),
        built(paid(3_000, &[]), &[(0, 0), (1, 0)]),
        paid(3_100, &[2]),
        paid(4_000, &[3]),
    ];
    no_row[1].stood = None;
    let one_against_two = vec![
        paid(10_000, &[1, 2]),
        paid(6_000, &[1]),
        paid(6_000, &[2]),
        paid(1_000, &[3]),
    ];
    let fifteen = (0..25).map(|at| match at {
        0..15 => paid(4_500, &[1]),
        15..24 => paid(4_500, &[2]),
        _ => paid(4_500, &[3]),
    });
    vec![
        ("row", row.clone(), vec![9_000, 25_000, 37_000, 38_500]),
        (
            "row, the middle first",
            arriving(row, &[1, 0, 2, 3, 4, 5]),
            vec![9_000, 25_000, 37_000],
        ),
        ("chain", chain.clone(), vec![3_000, 6_600, 9_400, 14_000]),
        (
            "chain, between first",
            arriving(chain, &[1, 2, 0, 3, 4]),
            vec![3_000, 6_600, 9_400, 14_000],
        ),
        ("ring of three", three, vec![2_000, 5_100, 11_000]),
        ("ring of four", four, vec![5_000, 9_900, 17_000]),
        ("a proven one inside", inside, vec![900, 3_900, 12_500]),
        ("built below", below, vec![5_000, 12_000, 14_600]),
        (
            "beside a proven one",
            beside_proven,
            vec![4_000, 7_000, 14_000],
        ),
        ("two built", two_built, vec![2_400, 5_600, 11_000]),
        ("a parent with no row", no_row, vec![3_000, 7_000, 9_000]),
        (
            "one against two",
            one_against_two,
            vec![10_800, 11_500, 22_000],
        ),
        (
            "fifteen and nine",
            fifteen.collect(),
            vec![4_000, 13_000, 60_000],
        ),
    ]
}

/// One coin's bundle proves a parent and another's carries it unproven, over a
/// transaction that lost its coin to a third payment; two coins beside them
/// share nothing.
fn proven_in_one_bundle(rows: bool, action_needs: u64) -> Cell {
    let mut group = vec![
        not_held(&[1]),
        built(not_held(&[]), &[(0, 0)]),
        paid(5_000, &[2]),
        built(paid(5_100, &[2]), &[(1, 0)]),
        built(paid(3_000, &[]), &[(1, 1)]),
        paid(3_000, &[1]),
        paid(2_000, &[3]),
        paid(2_000, &[4]),
    ];
    group[3].proves = vec![1];
    for parent in &mut group[..2] {
        parent.stood = rows.then_some(0);
    }
    Cell {
        name: format!("proven in one bundle, rows {rows} need {action_needs}"),
        group,
        need: action_needs,
        named: true,
        unrelated: false,
    }
}

#[tokio::test]
async fn beside_stored_payments_linked_by_their_coins_the_answer_is_the_recorded_one() {
    let mut cells = Vec::new();
    for (name, group, needs) in linked() {
        for need in needs {
            for unrelated in [false, true] {
                cells.push(Cell {
                    name: format!("{name} need {need} unrelated {unrelated}"),
                    group: group.clone(),
                    need,
                    named: false,
                    unrelated,
                });
            }
        }
    }
    for rows in [false, true] {
        for need in [4_000, 6_500, 10_500, 14_000, 18_000] {
            cells.push(proven_in_one_bundle(rows, need));
        }
    }
    answered_as_recorded("linked", cells).await;
}

/// Every coin the payment `by` spends, that of a payment below it included.
fn spends(group: &[Paid], by: usize) -> Vec<u32> {
    let below = |(on, vout): &(usize, u32)| 100 * (vout + 1) + u32::try_from(*on).unwrap();
    let one = &group[by];
    let coins = one.coins.iter().copied();
    coins.chain(one.on.iter().map(below)).collect()
}

/// Up to six payments in any order of arrival, most of them linked: by a coin
/// they share, or one built on others. Of some the wallet does not hold the
/// coin, and of some of those the store has no row; any may be proven, and no
/// two proven ones spend one coin.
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
                one.on.push((on, rng.gen_range(0..=1)));
            }
        }
        one.stood = Some(rng.gen_range(0..100));
        if rng.gen_bool(0.25) {
            one.worth.clear();
            one.stood = one.stood.filter(|_| rng.gen_bool(0.5));
        }
        group.push(one);
        let ours = spends(&group, at);
        let beaten = |other: usize| {
            group[other].proven && spends(&group, other).iter().any(|coin| ours.contains(coin))
        };
        let free = !(0..at).any(beaten);
        group[at].proven = free && group[at].stood.is_some() && rng.gen_bool(0.2);
    }
    group
}

/// 340 made groups of the fixed `seed`.
async fn any_linked(part: &str, seed: u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut cells = Vec::new();
    for at in 0..340 {
        let group = a_group(&mut rng);
        let all: u64 = group.iter().flat_map(|one| &one.worth).sum();
        let need = rng.gen_range(all / 4..=all).max(1);
        cells.push(Cell {
            name: format!("{at} of {} need {need}", group.len()),
            group,
            need,
            named: false,
            unrelated: false,
        });
    }
    answered_as_recorded(part, cells).await;
}

#[tokio::test]
async fn beside_any_linked_stored_payments_the_answer_is_the_recorded_one() {
    any_linked("any", 1_086).await;
}

#[tokio::test]
async fn beside_any_other_linked_stored_payments_the_answer_is_the_recorded_one() {
    any_linked("any other", 1_087).await;
}

#[tokio::test]
async fn beside_a_third_draw_of_linked_stored_payments_the_answer_is_the_recorded_one() {
    any_linked("a third", 1_088).await;
}

/// How many made groups a test of what is offered draws, and how many of them
/// one store holds.
const DRAWN: u32 = 3_000;
const A_STORE: u32 = 100;

/// The payments with a row that are in the chain: the proven ones and what
/// they are built on.
fn mined(group: &[Paid]) -> BTreeSet<usize> {
    let mut mined = BTreeSet::new();
    let mut next: Vec<usize> = (0..group.len()).filter(|at| group[*at].proven).collect();
    while let Some(at) = next.pop() {
        if group[at].stood.is_some() && mined.insert(at) {
            next.extend(group[at].on.iter().map(|(on, _)| *on));
        }
    }
    mined
}

/// Of any linked payments, whatever is proven, whichever the store has no row
/// of and whenever a node's word of each was heard: no two that are offered
/// spend one coin, and those held back are the ones the order says, however
/// they are linked (`which_wait`): one is only where one THAT IS OFFERED spends
/// a coin it spends, or where a payment it is built on is held back.
#[tokio::test]
async fn no_two_payments_that_are_offered_spend_one_coin() {
    let mut rng = StdRng::seed_from_u64(1_090);
    let (mut withheld_in, mut pairs, mut payments) = (0, 0, 0);
    let mut unfounded = 0;
    let mut draw = 0;
    while draw < DRAWN {
        let (storage, user_id) = store().await;
        let mut groups = Vec::new();
        while groups.len() < usize::try_from(A_STORE).unwrap() {
            let group = a_group(&mut rng);
            let mined = mined(&group);
            let share = |a: usize, b: usize| {
                let theirs = spends(&group, b);
                a != b && spends(&group, a).iter().any(|coin| theirs.contains(coin))
            };
            // No chain holds two that spend one coin.
            if mined.iter().any(|a| mined.iter().any(|b| share(*a, *b))) {
                continue;
            }
            let words: Vec<Option<u32>> = (0..group.len())
                .map(|_| rng.gen_bool(0.8).then(|| rng.gen_range(0..4)))
                .collect();
            let made = made(&group, draw);
            hold(&storage, user_id, &group, false, &made).await;
            for (tx, word) in made.txs.iter().zip(&words) {
                let word = word.map(|minute| format!("2026-01-01 00:0{minute}:00"));
                sqlx::query(match word {
                    Some(_) => "UPDATE broadcast_seen SET seen_at = ? WHERE txid = ?",
                    None => "DELETE FROM broadcast_seen WHERE ? IS NULL AND txid = ?",
                })
                .bind(word)
                .bind(tx.id())
                .execute(storage.writer())
                .await
                .unwrap();
            }
            groups.push((group, words, made));
            draw += 1;
        }
        storage.record_shared_coins().await;
        let mut conn = storage.pool().acquire().await.unwrap();
        let withheld = withheld_makers_on(&mut conn, user_id).await.unwrap();
        let (withheld, _) = withheld.expect("payments that share a coin");
        let rows: Vec<(String, i64)> =
            sqlx::query_as("SELECT txid, transaction_id FROM transactions")
                .fetch_all(&mut *conn)
                .await
                .unwrap();
        let rows: std::collections::HashMap<String, i64> = rows.into_iter().collect();
        for (group, words, made) in &groups {
            let held = arrivals(group);
            let mined = mined(group);
            let is_withheld = |at: usize| withheld.contains_key(&rows[&made.txs[at].id()]);
            let row = |at: usize| rows[&made.txs[at].id()];
            let ones = held.iter().map(|at| {
                let on = group[*at].on.iter().map(|(on, _)| *on);
                let on = on.filter(|on| group[*on].stood.is_some());
                let one = One {
                    ended: false,
                    proven: group[*at].proven,
                    mined: mined.contains(at),
                    spends: spends(group, *at).into_iter().collect(),
                    on: on.map(row).collect(),
                };
                (row(*at), one)
            });
            let word: BTreeMap<i64, Option<u32>> =
                held.iter().map(|at| (row(*at), words[*at])).collect();
            let said = which_wait(&ones.collect(), |id, _: Option<&u32>| {
                (word[&id].is_none(), word[&id], id)
            });
            let waits = held.iter().copied().filter(|at| is_withheld(*at));
            let waits: BTreeSet<i64> = waits.map(row).collect();
            assert_eq!(waits, said, "{group:?}, words {words:?}, rows {word:?}");
            let shares = |a: usize, b: usize| {
                let theirs = spends(group, b);
                a != b && spends(group, a).iter().any(|coin| theirs.contains(coin))
            };
            payments += held.len();
            for at in held.iter().copied() {
                let rivals = || held.iter().copied().filter(|other| shares(at, *other));
                pairs += rivals().count();
                if is_withheld(at) {
                    withheld_in += 1;
                    let below = group[at].on.iter().map(|(on, _)| *on);
                    let below = below.filter(|on| group[*on].stood.is_some());
                    let below = below.into_iter().any(is_withheld);
                    assert!(!mined.contains(&at), "{at} of {group:?}");
                    let why = rivals().any(|other| !is_withheld(other)) || below;
                    unfounded += usize::from(!why);
                    if !why && unfounded == 1 {
                        println!("held back for none: {at} of {group:?}, words {words:?}");
                    }
                } else {
                    let both = rivals().find(|other| !is_withheld(*other));
                    assert_eq!(both, None, "{at} of {group:?}, words {words:?}");
                }
            }
        }
    }
    println!(
        "{draw} groups, {payments} payments, {} pairs, {withheld_in} held back, \
         {unfounded} of them for none that is offered",
        pairs / 2
    );
    assert_eq!(unfounded, 0);
}
