//! The funding's sums are checked: amounts handed to `plan_change` past the
//! door's own rule, and amounts read from rows. A total or a row that cannot
//! be held is a refusal, in a debug build and with `--release` alike.
use super::super::*;
use super::*;

use super::super::test_support::seed_true_change_output_at;
use crate::storage::StorageProvidedBy;

const SUPPLY: u64 = 2_100_000_000_000_000;

/// What a row may hold that is not an amount, as SQL.
const NONE: [&str; 9] = [
    "-1",
    "-9223372036854775808",
    "2100000000000001",
    "9223372036854775807",
    "0.5",
    "-0.5",
    "100000.5",
    "2100000000000000.5",
    "'many'",
];

/// What a row may hold that is no output's index, as SQL.
const NO_INDEX: [&str; 5] = ["-1", "-9223372036854775808", "4294967296", "1.5", "'x'"];

async fn write(storage: &StorageSqlx, sql: &str) {
    ::sqlx::query(::sqlx::AssertSqlSafe(sql.to_string()))
        .execute(storage.writer())
        .await
        .unwrap();
}

fn asked(amounts: &[u64]) -> Vec<ExtendedOutput> {
    let output = |(vout, satoshis): (usize, &u64)| ExtendedOutput {
        vout: vout as u32,
        satoshis: *satoshis,
        locking_script: vec![0x51],
        output_description: "asked".to_string(),
        basket: None,
        tags: Vec::new(),
        custom_instructions: None,
        provided_by: StorageProvidedBy::You,
        purpose: None,
        derivation_suffix: None,
    };
    amounts.iter().enumerate().map(output).collect()
}

fn named(amounts: &[u64]) -> Vec<ExtendedInput> {
    let input = |(vin, satoshis): (usize, &u64)| ExtendedInput {
        vin: vin as u32,
        txid: "11".repeat(32),
        vout: vin as u32,
        satoshis: *satoshis,
        locking_script: vec![0x51],
        unlocking_script_length: 107,
        input_description: None,
        received: false,
        output: None,
    };
    amounts.iter().enumerate().map(input).collect()
}

/// `plan_change` over a store with no coin. `sighash` of the inputs' scripts,
/// `None` where the wallet signs them.
async fn plan(inputs: &[u64], outputs: &[u64], sighash: Option<u8>) -> Result<Vec<u64>> {
    plan_wanting(6, inputs, outputs, sighash).await
}

/// The same, the basket wanting `change` coins of change.
async fn plan_wanting(
    change: i32,
    inputs: &[u64],
    outputs: &[u64],
    sighash: Option<u8>,
) -> Result<Vec<u64>> {
    let (storage, user_id) = caller_complete_storage().await;
    let mut basket = storage
        .find_or_create_default_basket(user_id)
        .await
        .unwrap();
    basket.number_of_desired_utxos = change;
    let one = |_| {
        let mut input = covenant_input(&"11".repeat(32), Vec::new());
        input.unlocking_script = sighash.map(p2pkh_unlock);
        input
    };
    let args = bsv_rs::wallet::CreateActionArgs {
        description: "a request".to_string(),
        input_beef: None,
        inputs: Some(inputs.iter().map(one).collect()),
        outputs: None,
        lock_time: None,
        version: None,
        labels: None,
        options: None,
    };
    let mut conn = storage.writer().acquire().await.unwrap();
    let (planned, _) = plan_change(
        &mut conn,
        user_id,
        &basket,
        0,
        &args,
        &named(inputs),
        &asked(outputs),
        0,
        &mut ChangePick::Allocate,
        &storage.rng,
        &mut KeptScripts::default(),
        &mut crate::storage::sqlx::contested_change::WithheldOnce::default(),
    )
    .await?;
    Ok(planned.change_outputs.iter().map(|o| o.satoshis).collect())
}

/// The caller signs (its signatures let the wallet add, or do not), or the
/// wallet does.
const SIGNED: [Option<u8>; 3] = [Some(0xc3), Some(0x41), None];

/// Refused for the sum `what` names, and for no other.
fn is_refusal(planned: &Result<Vec<u64>>, what: &str) -> bool {
    let words = format!("{what}: more satoshis than an amount can hold");
    matches!(planned, Err(Error::ValidationError(text)) if *text == words)
}
const DIFFERENCE: &str = "what the action has over or lacks";

#[tokio::test]
async fn outputs_that_total_more_than_can_be_held_are_refused() {
    let mut whole = vec![SUPPLY; 8_784];
    whole.push(344_073_709_551_616);
    for inputs in [vec![], vec![1]] {
        for sighash in SIGNED {
            let planned = plan(&inputs, &whole, sighash).await;
            assert!(
                is_refusal(&planned, OUTPUTS),
                "{inputs:?} {sighash:?}: {planned:?}"
            );
        }
    }
}

/// The total is held as an unsigned amount and the shortfall not as a signed
/// one: refused where the wallet would fund it, short of funds where it may
/// not add a coin.
#[tokio::test]
async fn a_shortfall_that_cannot_be_held_is_refused() {
    let half = vec![SUPPLY; 4_393];
    for (inputs, sighash) in [(vec![], None), (vec![1], None), (vec![1], Some(0xc3))] {
        let planned = plan(&inputs, &half, sighash).await;
        assert!(
            is_refusal(&planned, DIFFERENCE),
            "{inputs:?} {sighash:?}: {planned:?}"
        );
    }
    let planned = plan(&[1], &half, Some(0x41)).await;
    let Err(Error::InsufficientFunds { needed, available }) = planned else {
        panic!("{planned:?}");
    };
    assert_eq!((needed, available), (4_393 * SUPPLY, 1));
}

#[tokio::test]
async fn inputs_that_total_more_than_can_be_held_are_refused() {
    for inputs in [vec![u64::MAX, 1], vec![1 << 53; 2_048]] {
        for sighash in SIGNED {
            let planned = plan(&inputs, &[1_000], sighash).await;
            assert!(is_refusal(&planned, INPUTS), "{sighash:?}: {planned:?}");
        }
    }
}

/// The inputs' total is held and what they leave over is no signed amount;
/// a satoshi within it is one, and all of it is change.
#[tokio::test]
async fn an_excess_that_cannot_be_held_is_refused() {
    let planned = plan(&[u64::MAX], &[1], None).await;
    assert!(is_refusal(&planned, DIFFERENCE), "{planned:?}");
    let change = plan(&[1 << 63], &[1], None).await.unwrap();
    let fee = fee_with(change.len());
    assert_eq!(change.iter().sum::<u64>(), (1 << 63) - 1 - fee);
}

/// The fee of one P2PKH input, an output of a one-byte script and `change`.
fn fee_with(change: usize) -> u64 {
    ((10 + 148 + 10 + 34 * change as u64) * 101).div_ceil(1_000)
}

/// Every satoshi of a total close above 2^63 is told apart where the inputs
/// and the outputs are near each other: the difference is taken at full width.
#[tokio::test]
async fn large_totals_near_each_other_are_exact() {
    let change = plan(&[(1 << 63) + 5_000], &[1 << 63], None).await.unwrap();
    let fee = fee_with(change.len());
    assert_eq!(change.iter().sum::<u64>(), 5_000 - fee, "{change:?}");
}

/// The figure a refusal names is a sum too. No change is wanted, so none is
/// added to the outputs ahead of it.
#[tokio::test]
async fn the_figure_of_a_refusal_is_a_checked_sum() {
    let planned = plan(&[(1 << 63) + 10], &[u64::MAX / 2 + 11, 1], None).await;
    assert!(
        matches!(planned, Err(Error::InsufficientFunds { needed, .. }) if needed > 1 << 63),
        "{planned:?}"
    );
    let planned = plan_wanting(0, &[u64::MAX - 5], &[u64::MAX - 3], None).await;
    assert!(
        is_refusal(&planned, "the outputs and the fee"),
        "{planned:?}"
    );
}

/// What `createAction` says over one coin whose row holds `satoshis`, by
/// `how`: picked, named in the offering call, or an input of the request's;
/// and the coin's outpoint.
async fn over_a_row(satoshis: &str, how: &str) -> (Result<StorageCreateActionResult>, String) {
    let (storage, user_id) = caller_complete_storage().await;
    let mut inputs = None;
    if how == "input" {
        let txid = seed_custom_output(&storage, user_id, 5_000, &[0x51], "c1c3").await;
        inputs = Some(vec![covenant_input(&txid, p2pkh_unlock(0xc3))]);
    } else {
        seed_change_output(&storage, user_id, 5_000).await;
    }
    write(
        &storage,
        &format!("UPDATE outputs SET satoshis = {satoshis}"),
    )
    .await;
    let (id, coin): (i64, String) = ::sqlx::query_as("SELECT output_id, txid FROM outputs")
        .fetch_one(storage.pool())
        .await
        .unwrap();
    let args = bsv_rs::wallet::CreateActionArgs {
        description: "a request".to_string(),
        input_beef: None,
        inputs,
        outputs: Some(vec![p2pkh_output(1_000, "a payment")]),
        lock_time: None,
        version: None,
        labels: None,
        options: None,
    };
    let named = [id];
    let door = CreateActionDoor {
        must_spend: if how == "named" { &named } else { &[] },
        ..Default::default()
    };
    let made = create_action_at_door_internal(&storage, None, user_id, args, door).await;
    let rows: (i64, i64, i64) = ::sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM transactions), (SELECT COUNT(*) FROM outputs), \
         (SELECT COUNT(*) FROM outputs WHERE spendable = 1 AND spent_by IS NULL)",
    )
    .fetch_one(storage.pool())
    .await
    .unwrap();
    if made.is_err() {
        assert_eq!(rows, (1, 1, 1), "{how} {satoshis}: rows written");
    }
    let made = made.map(|done| done.created);
    (made.map_err(DoorRefusal::into_error), format!("{coin}.0"))
}

/// A coin the request names, whichever way, is refused by its name; the
/// wallet's own pick passes it over.
#[tokio::test]
async fn a_row_that_holds_no_amount_is_refused_by_name() {
    for satoshis in NONE {
        let (said, _) = over_a_row(satoshis, "picked").await;
        assert!(
            matches!(said, Err(Error::InsufficientFunds { available: 0, .. })),
            "{satoshis}: {said:?}"
        );
    }
    for (how, name) in [("named", "mustSpend[0]: output"), ("input", "inputs[0]:")] {
        over_a_row("5000", how).await.0.expect(how);
        for satoshis in NONE {
            let (said, coin) = over_a_row(satoshis, how).await;
            let Err(Error::ValidationError(text)) = &said else {
                panic!("{how} {satoshis}: {said:?}");
            };
            let words = "satoshis, which is not an amount";
            let held = satoshis.replace('\'', "\"");
            assert_eq!(
                *text,
                format!("{name} {coin} is stored with {held} {words}")
            );
        }
    }
}

/// What a payment of `pay` is built of: its coins and its outputs' amounts.
type Built = (Vec<(String, u32, u64)>, Vec<u64>);

/// One more coin: a transaction's reference is its own.
async fn seed_another(storage: &StorageSqlx, user_id: i64, satoshis: i64) {
    seed_true_change_output_at(storage, user_id, satoshis, satoshis as u32).await;
    ::sqlx::query("UPDATE transactions SET reference = txid WHERE reference = 'seed_ref'")
        .execute(storage.writer())
        .await
        .unwrap();
}

/// Ten coins of the wallet's own, their transactions `status`.
async fn ten_coins(status: &str) -> (StorageSqlx, i64) {
    let (storage, user_id) = caller_complete_storage().await;
    for coin in 0..10 {
        seed_another(&storage, user_id, 100_000 + coin).await;
    }
    ::sqlx::query("UPDATE transactions SET status = ?, is_outgoing = 1")
        .bind(status)
        .execute(storage.writer())
        .await
        .unwrap();
    (storage, user_id)
}

/// One payment, its coins free again after it.
async fn pay_once(storage: &StorageSqlx, user_id: i64, pay: u64) -> Result<Built> {
    let args = bsv_rs::wallet::CreateActionArgs {
        description: "a payment".to_string(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![p2pkh_output(pay, "a payment")]),
        lock_time: None,
        version: None,
        labels: None,
        options: None,
    };
    let made = create_action_internal(storage, None, user_id, args).await?;
    ::sqlx::query("UPDATE outputs SET spendable = 1, spent_by = NULL WHERE spent_by IS NOT NULL")
        .execute(storage.writer())
        .await
        .unwrap();
    let coins = made.inputs.iter();
    let coins = coins.map(|i| (i.source_txid.clone(), i.source_vout, i.source_satoshis));
    let outputs = made.outputs.iter().map(|o| o.satoshis).collect();
    Ok((coins.collect(), outputs))
}

/// The amount the first pick of a payment of `pay` is made for: ten coins are
/// more than the basket asks, so no change is added to the payment and its fee.
fn first_target(pay: u64) -> i64 {
    let fee = ((10 + 34) * 101u64).div_ceil(1_000);
    (pay + fee) as i64
}

/// One row among the wallet's coins that holds no amount, or no index: every
/// payment is built as over the store without it, and the row is in none.
#[tokio::test]
async fn a_row_that_holds_no_amount_stops_no_payment() {
    let mut wrong = Vec::new();
    for status in ["completed", "unproven"] {
        for pay in [1_000, 150_000, 250_000] {
            let (control, user_id) = ten_coins(status).await;
            let expected = pay_once(&control, user_id, pay).await.unwrap();
            let far_below = (i64::MIN + first_target(pay)).to_string();
            let amounts = NONE.into_iter().chain([far_below.as_str()]);
            let amounts = amounts.map(|held| format!("satoshis = {held}"));
            let indexes = NO_INDEX.map(|held| format!("satoshis = 100005, vout = {held}"));
            for held in amounts.chain(indexes) {
                let (storage, user_id) = ten_coins(status).await;
                seed_another(&storage, user_id, 99_999).await;
                write(
                    &storage,
                    &format!("UPDATE outputs SET {held} WHERE satoshis = 99999"),
                )
                .await;
                let mut built = 0;
                let mut said = String::new();
                for _ in 0..10 {
                    let made = pay_once(&storage, user_id, pay).await;
                    // Its own unproven change is a coin of the next: put away.
                    ::sqlx::query("DELETE FROM outputs WHERE transaction_id > 11")
                        .execute(storage.writer())
                        .await
                        .unwrap();
                    match made {
                        Ok(made) if made == expected => built += 1,
                        other => said = format!("{other:?}").chars().take(160).collect(),
                    }
                }
                println!("{status} pay {pay} beside {held}: {built} of 10 {said}");
                if built != 10 {
                    wrong.push((status, pay, held.clone(), built));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

/// The pick for one amount, over a row that far above the signed minimum.
#[tokio::test]
async fn no_amount_asked_for_meets_a_row_that_holds_none() {
    for target in [1u64, 50_000, i64::MAX as u64] {
        for held in [i64::MIN + target as i64, SUPPLY as i64 + 1, i64::MAX] {
            let (storage, user_id) = ten_coins("completed").await;
            ::sqlx::query("UPDATE outputs SET satoshis = ? WHERE satoshis = 100000")
                .bind(held)
                .execute(storage.writer())
                .await
                .unwrap();
            let basket = storage
                .find_or_create_default_basket(user_id)
                .await
                .unwrap();
            let mut conn = storage.writer().acquire().await.unwrap();
            let mut picked = Vec::new();
            while let Some(coin) =
                allocation::allocate_change_input(&mut conn, user_id, basket.basket_id, 1, target)
                    .await
                    .unwrap()
            {
                picked.push(coin.satoshis);
            }
            picked.sort_unstable();
            assert_eq!(picked, (100_001..100_010).collect::<Vec<u64>>(), "{held}");
        }
    }
}

/// What a payment of 1,000 is built of over ten coins and a basket that asks
/// `wanted` coins of at least `minimum`.
fn over_a_wish(wanted: i32, minimum: i64) -> Built {
    over_a_stored_wish(&wanted.to_string(), &minimum.to_string())
}

/// The same, each figure the SQL of what the basket's row holds; an answer
/// within 20 seconds.
fn over_a_stored_wish(wanted: &str, minimum: &str) -> Built {
    let (send, answer) = std::sync::mpsc::channel();
    let asks = format!("{wanted} of {minimum}");
    let basket = format!(
        "UPDATE output_baskets SET number_of_desired_utxos = {wanted}, \
         minimum_desired_utxo_value = {minimum}"
    );
    let payment = async move {
        let (storage, user_id) = ten_coins("completed").await;
        write(&storage, &basket).await;
        let start = std::time::Instant::now();
        let built = pay_once(&storage, user_id, 1_000).await.unwrap();
        println!(
            "{asks}: {} coins, {} outputs, {:?}",
            built.0.len(),
            built.1.len(),
            start.elapsed()
        );
        built
    };
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        send.send(runtime.block_on(payment)).unwrap();
    });
    let within = std::time::Duration::from_secs(20);
    let built = answer.recv_timeout(within);
    built.unwrap_or_else(|e| panic!("{wanted} of {minimum}: {e}"))
}

/// The change an action makes ends where its coins do: a basket that asks far
/// more is answered as one that asks a little more than they hold.
#[test]
fn a_basket_that_asks_more_change_than_the_coins_hold_is_answered() {
    let little = over_a_wish(200, 10_000);
    // Ten coins of 100,000: 1,000 paid, 2,500 in the first, 10,000 in each.
    assert_eq!((little.0.len(), little.1.len()), (10, 1 + 100));
    assert_eq!(over_a_wish(2_000_000_000, 10_000), little);
    assert_eq!(over_a_wish(i32::MAX, 10_000), little);
}

/// Where the coins hold more, an action makes 1,000 change outputs and no
/// more, whatever it takes, and a wallet signs that many by default.
#[test]
fn an_action_makes_a_bounded_number_of_change_outputs() {
    let limit = crate::wallet::WalletOptions::default().max_change_outputs;
    assert!(MOST_CHANGE_OUTPUTS <= limit as usize);
    for wanted in [1_010, 1_011, 2_000_000_000, i32::MAX] {
        let built = over_a_wish(wanted, 0);
        assert_eq!((built.0.len(), built.1.len() - 1), (1, 1_000), "{wanted}");
    }
    // Under the bound: the ten coins held are counted, the one taken made up.
    let under = over_a_wish(900, 0);
    assert_eq!((under.0.len(), under.1.len() - 1), (1, 900 - 10 + 1));
}

/// A stored figure of a basket that is none is read as the one a new basket is
/// given, never as 0: 6 coins of at least 10,000 satoshis.
#[test]
fn a_figure_of_a_basket_that_is_none_reads_as_a_new_baskets() {
    let default = over_a_wish(6, 10_000);
    for wanted in ["-1", "-9223372036854775808", "4294967296", "0.5", "'x'"] {
        assert_eq!(over_a_stored_wish(wanted, "10000"), default, "{wanted}");
    }
    let twenty = over_a_wish(20, 10_000);
    for least in NONE {
        assert_eq!(over_a_stored_wish("20", least), twenty, "{least}");
    }
}

/// Every change output holds a satoshi or more, whatever its basket asks and
/// however little is left for it.
#[test]
fn no_change_output_is_made_of_nothing() {
    for wanted in ["0", "1", "20", "900", "2000000000", "-1", "0.5"] {
        for least in ["0", "1", "2", "3", "4", "10000"].into_iter().chain(NONE) {
            let (_, outputs) = over_a_stored_wish(wanted, least);
            assert_eq!(outputs[0], 1_000);
            assert!(outputs[1..].iter().all(|o| *o > 0), "{wanted} of {least}");
        }
    }
}
