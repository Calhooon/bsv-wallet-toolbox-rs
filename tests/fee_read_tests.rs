//! #1014: a host names a transaction's fee with this crate's own function,
//! and it is the fee `createAction` then charges.

#![cfg(feature = "sqlite")]

#[path = "common/sendwith_seed.rs"]
mod seed;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::Transaction;
use bsv_rs::wallet::{CreateActionArgs, CreateActionOptions, CreateActionOutput, WalletInterface};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::fees::{calculate_transaction_size, fee_for_size};
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet, WalletStorageWriter};

const SATOSHIS: i64 = 100_000;

/// The fee `createAction` charges a wallet of `coins` coins of `each`
/// satoshis for `payments`, each `(satoshis, script length)`, and the counts
/// of inputs and of change outputs the action took.
async fn charged(coins: u32, each: i64, payments: &[(u64, usize)]) -> (u64, usize, usize) {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("fee-read", &"11".repeat(32)).await.unwrap();
    store.make_available().await.unwrap();
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    seed::seed_coins(&store, &root, user.user_id, coins, each).await;
    let wallet = Wallet::new(Some(root), store, MockWalletServices::new())
        .await
        .unwrap();
    let output = |&(satoshis, length): &(u64, usize)| CreateActionOutput {
        // OP_FALSE OP_RETURN, then bytes nothing runs.
        locking_script: [vec![0x00, 0x6a], vec![0x51; length - 2]].concat(),
        satoshis,
        output_description: "a payment".to_string(),
        basket: None,
        custom_instructions: None,
        tags: None,
    };
    let made = wallet
        .create_action(
            CreateActionArgs {
                description: "a priced action".to_string(),
                input_beef: None,
                inputs: None,
                outputs: Some(payments.iter().map(output).collect()),
                lock_time: None,
                version: None,
                labels: None,
                options: Some(CreateActionOptions {
                    no_send: Some(true),
                    ..Default::default()
                }),
            },
            Some("fee.test"),
        )
        .await
        .unwrap();
    let tx = Transaction::from_binary(&made.tx.unwrap()).unwrap();
    let mut spent = 0;
    for input in tx.inputs() {
        let value: i64 = sqlx::query_scalar("SELECT satoshis FROM outputs WHERE txid = ?")
            .bind(input.source_txid.unwrap().to_string())
            .fetch_one(wallet.storage().pool())
            .await
            .unwrap();
        spent += u64::try_from(value).unwrap();
    }
    let paid: u64 = tx.outputs().iter().map(|o| o.satoshis.unwrap()).sum();
    (
        spent - paid,
        tx.inputs().len(),
        tx.outputs().len() - payments.len(),
    )
}

#[tokio::test]
async fn a_host_reads_the_fee_create_action_charges() {
    for payments in [
        vec![(1_000, 25)],
        vec![(1, 25), (2, 35), (3, 107)],
        vec![(0, 300)],
        vec![(150_000, 25), (0, 70_000)],
        vec![(1, 25); 260],
    ] {
        let (fee, inputs, change) = charged(3, SATOSHIS, &payments).await;
        let lengths: Vec<u32> = payments
            .iter()
            .map(|(_, length)| u32::try_from(*length).unwrap())
            .chain(std::iter::repeat_n(25, change))
            .collect();
        let size = calculate_transaction_size(&vec![107; inputs], &lengths);
        assert_eq!(
            fee,
            fee_for_size(size),
            "{} payments, {inputs} inputs, {change} change",
            payments.len()
        );
    }
}

/// Where the coins hold too little above a payment for a change output, what
/// is over goes to the fee: never more than the output's own bytes cost, so
/// far inside `WalletOptions::max_fee_extra`. The coins are of the sizes the
/// scorecard and the door bench fund a wallet with, each wallet spent whole.
#[tokio::test]
async fn what_is_left_to_the_fee_is_less_than_a_change_output_costs() {
    let mut most = 0;
    for (coins, each) in [
        (1, 7_000),
        (1, 80_000),
        (1, 300_000),
        (2, 20_000),
        (3, 50_000),
        (4, 10_000),
        (2, 100_000),
        (3, 100_000),
        (4, 100_000),
        (4, 7_000),
    ] {
        let whole = calculate_transaction_size(&vec![107; coins as usize], &[25]);
        // The seed's second coin holds a satoshi more than its first, and so on.
        let held =
            u64::from(coins) * u64::try_from(each).unwrap() + u64::from(coins * (coins - 1) / 2);
        let most_paid = held - fee_for_size(whole);
        for over in 0..=12 {
            let payment = [(most_paid - over, 25)];
            let (fee, inputs, change) = charged(coins, each, &payment).await;
            assert_eq!(inputs, coins as usize);
            let size = calculate_transaction_size(&vec![107; inputs], &vec![25; 1 + change]);
            let left = fee - fee_for_size(size);
            assert!(
                left == 0 || change == 0,
                "{coins} coins, {over} over: {left}"
            );
            most = most.max(left);
        }
    }
    println!("the most left to the fee: {most} satoshis");
    assert!((1..=4).contains(&most), "{most}");
}
