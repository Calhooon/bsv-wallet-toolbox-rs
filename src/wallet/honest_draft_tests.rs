//! No honest draft is refused: this crate's own store, asked through the
//! wallet for every option that shapes a draft, at both doors, over the
//! store itself and behind a server, answers a draft whose every input has
//! its source's bytes in hand.

use super::busy_door_tests::{own_lock, wallet as fresh};
use super::named_input_tests::{payment, script_for_create_action, ORIGINATOR};
use super::remote_refusal_tests::{served, Remote};
use super::*;
use crate::storage::fees::{calculate_transaction_size, fee_for_size};
use crate::{services::mock::MockWalletServices, StorageSqlx};
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{CreateActionInput, TrustSelf};

type Local = Wallet<StorageSqlx, MockWalletServices>;

fn parent(values: &[u64], lock: &[u8], tag: u32) -> Transaction {
    let mut parent = Transaction::new();
    let mut input = TransactionInput::new(crate::tid(&format!("{tag:064x}")), u32::MAX);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    parent.inputs_mut().push(input);
    for value in values {
        parent.outputs_mut().push(TransactionOutput {
            satoshis: Some(*value),
            locking_script: LockingScript::from_binary(lock).unwrap(),
            change: false,
        });
    }
    parent
}

/// One proven parent paying `values` to the wallet's own key: its coins are
/// the wallet's, of `purpose` (`change`, or `receive` for a received
/// payment). Their output ids.
pub(super) async fn seed(wallet: &Local, values: &[u64], purpose: &str) -> Vec<i64> {
    let (store, lock) = (wallet.storage(), own_lock(wallet));
    let basket = store.find_or_create_default_basket(wallet.user_id);
    let basket = basket.await.unwrap();
    let parent = parent(values, &lock, 9);
    let (txid, now) = (parent.id(), Utc::now());
    let path = MerklePath::from_coinbase_txid(crate::tid(&txid), 700_009);
    let mut tx = store.write_tx().await.unwrap();
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, \
         raw_tx, created_at, updated_at) VALUES (?, 700009, 0, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&txid)
    .bind("aa".repeat(32))
    .bind(&txid)
    .bind(path.to_binary().unwrap())
    .bind(parent.to_binary())
    .bind(now)
    .bind(now)
    .execute(&mut *tx)
    .await
    .unwrap();
    let id = sqlx::query(
        "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, \
         lock_time, description, txid, raw_tx, created_at, updated_at) \
         VALUES (?, 'completed', 'seed', 0, 1, 1, 0, 'funding', ?, ?, ?, ?)",
    )
    .bind(wallet.user_id)
    .bind(&txid)
    .bind(parent.to_binary())
    .bind(now)
    .bind(now)
    .execute(&mut *tx)
    .await
    .unwrap()
    .last_insert_rowid();
    let mut ids = Vec::new();
    for (vout, value) in values.iter().enumerate() {
        let made = sqlx::query(
            "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, \
             locking_script, txid, type, spendable, change, derivation_prefix, \
             derivation_suffix, provided_by, purpose, output_description, created_at, \
             updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, 'P2PKH', 1, 1, 'cHJlZml4', 'c3VmZml4', \
             'storage', ?, 'funding', ?, ?)",
        )
        .bind(wallet.user_id)
        .bind(id)
        .bind(basket.basket_id)
        .bind(vout as i64)
        .bind(*value as i64)
        .bind(&lock)
        .bind(&txid)
        .bind(purpose)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await
        .unwrap();
        ids.push(made.last_insert_rowid());
    }
    tx.commit().await.unwrap();
    ids
}

/// What a sweep made, and the most change outputs one draft held.
#[derive(Default)]
struct Tally {
    made: usize,
    most_change: usize,
}

/// A deferred payment, built and checked, then aborted so its coins pay the
/// next one. A draft that is refused fails the test; a request the store
/// itself refuses (no funds for it) is no draft.
async fn ask<S>(
    wallet: &Wallet<S, MockWalletServices>,
    satoshis: u64,
    tally: &mut Tally,
    case: &str,
) where
    S: WalletStorageProvider + Send + Sync + 'static,
{
    let mut args = payment(satoshis);
    args.outputs.as_mut().unwrap()[0].locking_script = vec![0x51; 25];
    args.options.as_mut().unwrap().sign_and_process = Some(false);
    let made = match wallet.create_action(args, Some(ORIGINATOR)).await {
        Ok(made) => made.signable_transaction.unwrap(),
        Err(error) => {
            let text = error.to_string();
            assert!(
                !text.contains("Draft refused"),
                "{case}, {satoshis}: {text}"
            );
            return;
        }
    };
    tally.made += 1;
    let beef = Beef::from_binary(&made.tx).unwrap();
    let subject = beef.find_txid(beef.atomic_txid.unwrap()).unwrap();
    let outputs = subject.tx().unwrap().outputs().len();
    tally.most_change = tally.most_change.max(outputs - 1);
    let reference = bsv_rs::primitives::to_base64(&made.reference);
    let abort = bsv_rs::wallet::AbortActionArgs { reference };
    wallet.abort_action(abort, Some(ORIGINATOR)).await.unwrap();
}

/// Payments of a wallet of `values`, over the store and behind a server.
async fn sweep(name: &str, values: &[u64], purpose: &str, payments: &[u64]) {
    for remote in [false, true] {
        sweep_over(remote, name, values, purpose, payments).await;
    }
}

async fn sweep_over(remote: bool, name: &str, values: &[u64], purpose: &str, payments: &[u64]) {
    let (_dir, wallet) = fresh().await;
    seed(&wallet, values, purpose).await;
    let mut tally = Tally::default();
    let case = format!("{name}, remote {remote}");
    if remote {
        let root = wallet.proto_wallet.key_deriver().root_key().clone();
        let (_server, client) = served(wallet.storage().clone(), root.clone()).await;
        let far = Wallet::new(Some(root), client, MockWalletServices::new());
        let far = far.await.unwrap();
        for satoshis in payments {
            ask(&far, *satoshis, &mut tally, &case).await;
        }
    } else {
        for satoshis in payments {
            ask(&wallet, *satoshis, &mut tally, &case).await;
        }
    }
    assert!(tally.made > 0, "{case}: nothing was made");
}

/// Payments from the smallest to all the wallet holds, and each satoshi
/// around the one that leaves no change.
fn edge(total: u64, inputs: usize) -> Vec<u64> {
    let fee = fee_for_size(calculate_transaction_size(&vec![107; inputs], &[25]));
    let mut payments = vec![1, 2, 546, 1_000, total / 10, total / 3, total / 2, total];
    payments.push(total.saturating_sub(5_000));
    payments.extend((0..60).map(|k| (total + 5).saturating_sub(fee + k)));
    payments.retain(|satoshis| *satoshis > 0 && *satoshis <= total + 5);
    payments
}

#[tokio::test]
async fn no_draft_of_a_wallet_of_one_or_ten_coins_is_refused() {
    for value in [100u64, 1_000, 5_100, 100_000, 50_000_000_000] {
        let name = format!("1 coin of {value}");
        sweep(&name, &[value], "change", &edge(value, 1)).await;
    }
    let mixed = [1, 5, 20, 40, 300, 1_250, 5_000, 5_001, 60_000, 900_000];
    for purpose in ["change", "receive"] {
        sweep(
            "10 mixed coins",
            &mixed,
            purpose,
            &edge(mixed.iter().sum(), 10),
        )
        .await;
    }
    sweep(
        "10 coins of 1000",
        &[1_000; 10],
        "change",
        &edge(10_000, 10),
    )
    .await;
    sweep("10 coins of 17", &[17; 10], "change", &[1, 5, 100]).await;
}

#[tokio::test]
async fn no_draft_of_a_wallet_of_two_thousand_coins_is_refused_over_the_store() {
    two_thousand_coins(false).await;
}

#[tokio::test]
async fn no_draft_of_a_wallet_of_two_thousand_coins_is_refused_behind_a_server() {
    two_thousand_coins(true).await;
}

async fn two_thousand_coins(remote: bool) {
    let values: Vec<u64> = (0..2_000u64).map(|i| 30 + (i * 7919) % 3_000).collect();
    let total: u64 = values.iter().sum();
    let fee = fee_for_size(calculate_transaction_size(&vec![107; 2_000], &[25]));
    let mut payments = vec![1, 1_000, 50_000, total / 2, total - fee];
    payments.extend([40, 6, 5, 4, 1].map(|less| total - fee - less));
    sweep_over(remote, "2000 coins", &values, "change", &payments).await;
}

/// A coin the host says the action must spend is signed as a picked one.
#[tokio::test]
async fn a_draft_with_a_coin_the_host_says_it_must_spend_is_signed() {
    for door in [true, false] {
        let (_dir, wallet) = fresh().await;
        let ids = seed(&wallet, &[40_000, 50_000, 60_000], "change").await;
        let mut args = payment(1_000);
        args.options.as_mut().unwrap().sign_and_process = Some(door);
        let made = wallet.create_action_offering(args, Some(ORIGINATOR), &ids, &ids[2..]);
        made.await.unwrap();
    }
}

const DROP_LOCK: [u8; 2] = [0x75, 0x51];

/// Every option that shapes a draft, each kind of named input, the store
/// and the server, both doors. How many were made.
async fn options(kinds: &[&str]) -> usize {
    let mut made = 0;
    let sends = ["noSend", "send", "delayed"];
    let knowns = ["none", "named", "all"];
    for kind in kinds {
        for case in 0..(2 * 2 * 2 * 3 * 2 * 3) {
            let (remote, now, txid_only) = (case % 2 == 0, case / 2 % 2 == 0, case / 4 % 2 == 0);
            let (known, trust, send) = (knowns[case / 8 % 3], case / 24 % 2 == 0, sends[case / 48]);
            let mut r = Remote::new().await;
            if !trust {
                r.wallet.options.trust_self = None;
                r.scene.wallet.options.trust_self = None;
            }
            let mut args = payment(150_000);
            let named = r.scene.input.source_txid.clone();
            let outside = parent(&[70_000], &DROP_LOCK, 77);
            let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
                .bind(&named)
                .fetch_one(r.scene.wallet.storage().pool())
                .await
                .unwrap();
            let stored_beef = |only: bool| {
                let mut beef = Beef::new();
                if only {
                    beef.merge_txid_only(crate::tid(&named));
                    return beef.to_binary().unwrap();
                }
                for input in Transaction::from_binary(&raw).unwrap().inputs() {
                    beef.merge_txid_only(input.get_source_txid().unwrap());
                }
                beef.merge_raw_tx(raw.clone(), None).unwrap();
                beef.to_binary().unwrap()
            };
            let script = script_for_create_action(&r.scene);
            args.inputs = match *kind {
                "none" => None,
                "outside" => {
                    let txid = crate::tid(&outside.id());
                    let mut beef = Beef::new();
                    beef.merge_bump(MerklePath::from_coinbase_txid(txid, 700_077));
                    beef.merge_raw_tx(outside.to_binary(), Some(0)).unwrap();
                    args.input_beef = Some(beef.to_binary().unwrap());
                    Some(vec![CreateActionInput {
                        outpoint: Outpoint { txid, vout: 0 },
                        input_description: "from outside".into(),
                        unlocking_script: Some(vec![0x51]),
                        unlocking_script_length: None,
                        sequence_number: Some(7),
                    }])
                }
                _ => {
                    match *kind {
                        "stored, its BEEF" => args.input_beef = Some(stored_beef(false)),
                        "stored, its BEEF by txid" => args.input_beef = Some(stored_beef(true)),
                        _ => {}
                    }
                    let later = *kind == "stored, unlocked later";
                    let (script, length) = ((!later).then_some(script), later.then_some(110));
                    Some(vec![r.scene.caller_input(script, length, "a stored coin")])
                }
            };
            let o = args.options.as_mut().unwrap();
            o.sign_and_process = Some(now);
            o.return_txid_only = Some(txid_only);
            o.randomize_outputs = if trust { None } else { Some(true) };
            o.trust_self = trust.then_some(TrustSelf::Known);
            let mut ids = vec![crate::tid(&named), crate::tid(&outside.id())];
            if known == "all" {
                let all: Vec<String> =
                    sqlx::query_scalar("SELECT DISTINCT txid FROM outputs WHERE txid IS NOT NULL")
                        .fetch_all(r.scene.wallet.storage().pool())
                        .await
                        .unwrap();
                ids.extend(all.iter().map(|txid| crate::tid(txid)));
                ids.dedup();
            }
            o.known_txids = (known != "none").then_some(ids);
            o.no_send = Some(send == "noSend");
            o.accept_delayed_broadcast = Some(send == "delayed");
            let result = match remote {
                true => r.wallet.create_action(args, Some(ORIGINATOR)).await,
                false => r.scene.wallet.create_action(args, Some(ORIGINATOR)).await,
            };
            match result {
                Ok(_) => made += 1,
                Err(error) => {
                    let says = format!(
                        "{kind} remote={remote} now={now} returnTXIDOnly={txid_only} \
                         known={known} trustSelf={trust} {send}: {error}"
                    );
                    assert!(!says.contains("Draft refused"), "{says}");
                    // What the store itself refuses with `trustSelf` unset:
                    // a BEEF that names a transaction by its txid alone.
                    assert!(!trust && kind.contains("BEEF"), "{says}");
                }
            }
        }
    }
    made
}

#[tokio::test]
async fn no_draft_is_refused_under_any_option_with_no_input_named_or_one_from_outside() {
    assert_eq!(options(&["none", "outside", "stored"]).await, 3 * 144);
}

#[tokio::test]
async fn no_draft_is_refused_under_any_option_with_a_stored_input_named() {
    let kinds = [
        "stored, unlocked later",
        "stored, its BEEF",
        "stored, its BEEF by txid",
    ];
    assert!(options(&kinds).await >= 144 + 2 * 72);
}

/// A `noSend` action, the next one built on its change, then both sent with
/// a third: over the store and behind a server.
#[tokio::test]
async fn a_draft_that_spends_no_send_change_and_one_sent_with_others_are_signed() {
    async fn flow<S>(wallet: &Wallet<S, MockWalletServices>)
    where
        S: WalletStorageProvider + Send + Sync + 'static,
    {
        let one = wallet.create_action(payment(1_000), Some(ORIGINATOR));
        let one = one.await.unwrap();
        let mut args = payment(2_000);
        args.options.as_mut().unwrap().no_send_change = one.no_send_change.clone();
        let two = wallet.create_action(args, Some(ORIGINATOR)).await.unwrap();
        let mut args = payment(3_000);
        let options = args.options.as_mut().unwrap();
        options.no_send = Some(false);
        options.send_with = Some([one.txid, two.txid].into_iter().flatten().collect());
        wallet.create_action(args, Some(ORIGINATOR)).await.unwrap();
    }
    flow(&Remote::new().await.scene.wallet).await;
    flow(&Remote::new().await.wallet).await;
}

/// Every setting of the default basket the suite, the scorecard and the
/// benches use, and one that asks for 144 and for 500 outputs: a payment is
/// signed under the default limits from one large coin, which is split into
/// all the basket asks for, and from many small ones at once.
#[tokio::test]
async fn a_basket_that_asks_for_up_to_five_hundred_outputs_is_signed_by_default() {
    let settings = [
        (0i64, 5_000i64),
        (1, 1_000),
        (2, 100),
        (2, 3_000),
        (5, 1_000),
        (6, 5_000),
        (10, 10_000),
        (20, 10_000),
        (144, 32),
        (144, 5_000),
        (500, 1_000),
    ];
    for (asks, least) in settings {
        let small = vec![2_000u64; usize::try_from(asks).unwrap().max(3)];
        let held: u64 = small.iter().sum();
        for (values, paid) in [(&[50_000_000u64][..], 1_000), (&small[..], held / 2)] {
            let (_dir, wallet) = fresh().await;
            seed(&wallet, values, "change").await;
            sqlx::query(
                "UPDATE output_baskets SET number_of_desired_utxos = ?, \
                 minimum_desired_utxo_value = ? WHERE name = 'default'",
            )
            .bind(asks)
            .bind(least)
            .execute(wallet.storage().writer())
            .await
            .unwrap();
            let case = format!("asks {asks} of {least}, {} coins", values.len());
            let made = wallet.create_action(payment(paid), Some(ORIGINATOR)).await;
            let made = made.unwrap_or_else(|error| panic!("{case}: {error}"));
            let change = made.no_send_change.unwrap().len() as i64;
            assert!(change <= 1_000, "{case}: {change}");
            if values.len() == 1 {
                assert!(change >= asks.max(1), "{case}: {change} change outputs");
            }
        }
    }
}

/// What a caller's `inputBEEF` can hold of a named stored coin's source,
/// proven: its bytes or its txid alone, with its merkle path, and either
/// beside an entry the action does not use. The store answers the bytes of
/// every input, the coins it adds from the same transaction among them.
#[tokio::test]
async fn a_stored_input_whose_beef_names_its_source_by_txid_with_its_path_is_signed() {
    for shape in ["bytes", "txid", "txid, and another", "bytes, and another"] {
        for case in 0..16 {
            let (far, now) = (case % 2 == 0, case / 2 % 2 == 0);
            let (txid_only, known) = (case / 4 % 2 == 0, case / 8 == 0);
            let (_dir, wallet) = fresh().await;
            // Two coins of one proven transaction: the named one is the
            // caller's, the other the wallet's own, which pays the rest.
            let ids = seed(&wallet, &[40_000, 90_000], "change").await;
            sqlx::query("UPDATE outputs SET change = 0 WHERE output_id = ?")
                .bind(ids[0])
                .execute(wallet.storage().writer())
                .await
                .unwrap();
            let source = parent(&[40_000, 90_000], &own_lock(&wallet), 9);
            let txid = crate::tid(&source.id());
            let mut beef = Beef::new();
            let at = beef.merge_bump(MerklePath::from_coinbase_txid(txid, 700_009));
            match shape.starts_with("bytes") {
                true => drop(beef.merge_raw_tx(source.to_binary(), Some(at)).unwrap()),
                false => drop(beef.merge_txid_only(txid)),
            }
            if shape.ends_with("another") {
                let other = parent(&[7], &DROP_LOCK, 78);
                let other_txid = crate::tid(&other.id());
                let at = beef.merge_bump(MerklePath::from_coinbase_txid(other_txid, 700_078));
                beef.merge_raw_tx(other.to_binary(), Some(at)).unwrap();
            }
            let mut args = payment(60_000);
            args.input_beef = Some(beef.to_binary().unwrap());
            args.inputs = Some(vec![CreateActionInput {
                outpoint: Outpoint { txid, vout: 0 },
                input_description: "a stored coin".into(),
                unlocking_script: None,
                unlocking_script_length: Some(110),
                sequence_number: None,
            }]);
            if now {
                // Unlocked in the call, over this input alone.
                let key = wallet.proto_wallet.key_deriver().derive_private_key(
                    &bsv_rs::wallet::Protocol::new(
                        bsv_rs::wallet::SecurityLevel::Counterparty,
                        "3241645161d8",
                    ),
                    "cHJlZml4 c3VmZml4",
                    &bsv_rs::wallet::Counterparty::Self_,
                );
                let mut spend = Transaction::new();
                spend.inputs_mut().push(TransactionInput::new(txid, 0));
                let raw = spend.to_binary();
                let lock = LockingScript::from_binary(&own_lock(&wallet)).unwrap();
                let context = bsv_rs::script::template::SigningContext::new(
                    &raw,
                    0,
                    40_000,
                    lock.as_script(),
                );
                let none = bsv_rs::script::template::SignOutputs::None;
                let script = bsv_rs::script::templates::P2PKH::unlock(&key.unwrap(), none, true)
                    .sign(&context)
                    .unwrap();
                let input = &mut args.inputs.as_mut().unwrap()[0];
                input.unlocking_script = Some(script.to_binary());
                input.unlocking_script_length = None;
            }
            let options = args.options.as_mut().unwrap();
            options.sign_and_process = Some(now);
            options.return_txid_only = Some(txid_only);
            options.known_txids = known.then(|| vec![txid]);
            let made = if far {
                let root = wallet.proto_wallet.key_deriver().root_key().clone();
                let (_server, client) = served(wallet.storage().clone(), root.clone()).await;
                let far = Wallet::new(Some(root), client, MockWalletServices::new());
                far.await
                    .unwrap()
                    .create_action(args, Some(ORIGINATOR))
                    .await
            } else {
                wallet.create_action(args, Some(ORIGINATOR)).await
            };
            if let Err(error) = made {
                panic!(
                    "{shape}, far {far}, now {now}, returnTXIDOnly {txid_only}, \
                     known {known}: {error}"
                );
            }
        }
    }
}
