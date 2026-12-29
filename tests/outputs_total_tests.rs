//! A request's outputs total at most the whole supply: at both doors of the
//! wallet and of the store, before a row is written and before any permission
//! is asked. Runs alike in a debug build and with `--release`.
#![cfg(feature = "sqlite")]

use std::fmt::Display;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};

use futures::FutureExt;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{
    CreateActionArgs, CreateActionInput, CreateActionOutput, Outpoint, ProtoWallet, WalletInterface,
};
use bsv_wallet_toolbox_rs::managers::{WalletPermissionsManager, WalletPermissionsManagerConfig};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::{CreateActionDoor, DoorRefusal};
use bsv_wallet_toolbox_rs::{AuthId, Error, StorageSqlx, Wallet, WalletStorageWriter};

/// The whole supply, in satoshis: the most one output may hold.
const SUPPLY: u64 = 2_100_000_000_000_000;
const REFUSAL: &str =
    "The outputs parameter must be outputs that total at most 2100000000000000 satoshis";
const APP: &str = "app.example.com";

struct World {
    wallet: Wallet<StorageSqlx, MockWalletServices>,
    store: StorageSqlx,
    auth: AuthId,
    /// A coin of one satoshi of the caller's own, no change of the wallet's.
    own: String,
    /// How many times a permission was asked.
    asked: Arc<Mutex<usize>>,
}

/// A wallet whose store holds no change coin, with a permissions manager that
/// refuses and counts every request where `managed`.
async fn world(managed: bool) -> World {
    let store = StorageSqlx::in_memory().await.unwrap();
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    store.migrate("outputs-total", &identity).await.unwrap();
    store.make_available().await.unwrap();
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    let own = own_coin(&store, user.user_id).await;
    let services = MockWalletServices::new();
    let mut wallet = Wallet::new(Some(root.clone()), store.clone(), services)
        .await
        .unwrap();
    let asked = Arc::new(Mutex::new(0));
    if managed {
        let manager = Arc::new(WalletPermissionsManager::new(
            Arc::new(ProtoWallet::new(Some(root))),
            "admin.example.com".into(),
            WalletPermissionsManagerConfig::all_enabled(),
        ));
        let count = asked.clone();
        manager
            .set_permission_request_handler(Arc::new(move |_| {
                *count.lock().unwrap() += 1;
                Box::pin(async { Err(Error::AccessDenied("refused by the test".into())) })
            }))
            .await;
        wallet.set_permissions_manager(manager);
    }
    World {
        wallet,
        store,
        auth: AuthId::with_user_id(identity, user.user_id),
        own,
        asked,
    }
}

async fn own_coin(store: &StorageSqlx, user_id: i64) -> String {
    let tx = Transaction::with_params(
        1,
        vec![TransactionInput {
            source_txid: Some(bsv_rs::Txid::from_hex(&"00".repeat(32)).unwrap()),
            source_output_index: 0xffff_ffff,
            unlocking_script: Some(UnlockingScript::from_hex("00").unwrap()),
            sequence: 0xffff_ffff,
            ..Default::default()
        }],
        vec![TransactionOutput {
            satoshis: Some(1),
            locking_script: LockingScript::from_binary(&[0x51]).unwrap(),
            change: false,
        }],
        0,
    );
    let (txid, raw, now) = (tx.id(), tx.to_binary(), chrono::Utc::now());
    let path = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&txid).unwrap(), 100_000);
    sqlx::query("INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx, created_at, updated_at) VALUES (?, 100000, 0, ?, ?, ?, ?, ?, ?)")
        .bind(&txid).bind("aa".repeat(32)).bind(&txid).bind(path.to_binary().unwrap())
        .bind(&raw).bind(now).bind(now).execute(store.writer()).await.unwrap();
    let made = sqlx::query("INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, lock_time, description, txid, raw_tx, created_at, updated_at) VALUES (?, 'completed', 'own', 0, 1, 1, 0, 'the own coin', ?, ?, ?, ?)")
        .bind(user_id).bind(&txid).bind(&raw).bind(now).bind(now).execute(store.writer()).await.unwrap();
    sqlx::query("INSERT INTO outputs (user_id, transaction_id, vout, satoshis, locking_script, txid, type, spendable, change, provided_by, purpose, output_description, created_at, updated_at) VALUES (?, ?, 0, 1, x'51', ?, 'custom', 1, 0, 'you', '', 'the own coin', ?, ?)")
        .bind(user_id).bind(made.last_insert_rowid()).bind(&txid).bind(now).bind(now).execute(store.writer()).await.unwrap();
    txid
}

/// `<sig> <pubkey>`, the signature's shape alone, of the hash type `sighash`.
fn unlock(sighash: u8) -> Vec<u8> {
    let mut script = vec![0x47, 0x30, 0x44, 0x02, 0x20];
    script.extend([0x11; 32]);
    script.extend([0x02, 0x20]);
    script.extend([0x22; 32]);
    script.push(sighash);
    script.push(33);
    script.extend([0x02; 33]);
    script
}

/// A request for `amounts`; with `own`, its one input is that coin under an
/// unlocking script of the caller's.
fn request(amounts: &[u64], own: Option<(&str, u8)>) -> CreateActionArgs {
    let output = |satoshis: &u64| CreateActionOutput {
        locking_script: vec![0x51],
        satoshis: *satoshis,
        output_description: "asked".to_string(),
        basket: None,
        custom_instructions: None,
        tags: None,
    };
    let input = |(txid, sighash): (&str, u8)| CreateActionInput {
        outpoint: Outpoint::from_string(&format!("{txid}.0")).unwrap(),
        input_description: "the own coin".to_string(),
        unlocking_script: Some(unlock(sighash)),
        unlocking_script_length: None,
        sequence_number: None,
    };
    CreateActionArgs {
        description: "a request".to_string(),
        input_beef: None,
        inputs: own.map(|own| vec![input(own)]),
        outputs: Some(amounts.iter().map(output).collect()),
        lock_time: None,
        version: None,
        labels: None,
        options: None,
    }
}

/// 4,393 outputs at the maximum, whose total is past 2^63; 8,785 whose total
/// is 2^64 to the satoshi; and two that total one above the supply.
fn above() -> [(&'static str, Vec<u64>); 3] {
    let mut whole = vec![SUPPLY; 8_784];
    whole.push(u64::try_from((1u128 << 64) - 8_784 * u128::from(SUPPLY)).unwrap());
    let sum = |amounts: &[u64]| amounts.iter().copied().map(u128::from).sum::<u128>();
    assert_eq!(sum(&whole), 1 << 64);
    let half = vec![SUPPLY; 4_393];
    assert!(sum(&half) > 1 << 63 && sum(&half) < 1 << 64);
    [
        ("4,393 at the maximum", half),
        ("8,785 of 2^64", whole),
        ("one above", vec![SUPPLY, 1]),
    ]
}

/// The rows of the three tables an action is written to.
async fn rows(store: &StorageSqlx) -> [i64; 3] {
    let mut counts = [0; 3];
    let tables = ["transactions", "outputs", "proven_tx_reqs"];
    for (count, table) in counts.iter_mut().zip(tables) {
        *count = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
            .fetch_one(store.pool())
            .await
            .unwrap();
    }
    counts
}

/// What the call says: its refusal's text, or that it answered or panicked.
async fn said<T, E: Display>(call: impl Future<Output = Result<T, E>>) -> String {
    match AssertUnwindSafe(call).catch_unwind().await {
        Ok(Ok(_)) => "answered".to_string(),
        Ok(Err(e)) => e.to_string(),
        Err(_) => "panicked".to_string(),
    }
}

/// What each door of `w` says to `args`, by its name.
async fn doors(w: &World, args: &CreateActionArgs) -> [(&'static str, String); 4] {
    let args = || args.clone();
    let (wallet, store) = (&w.wallet, &w.store);
    let at_door = store.create_action_at_door(&w.auth, args(), CreateActionDoor::default());
    let at_door = async { at_door.await.map_err(DoorRefusal::into_error) };
    let offering = wallet.create_action_offering(args(), Some(APP), &[], &[]);
    [
        (
            "Wallet::create_action",
            said(wallet.create_action(args(), Some(APP))).await,
        ),
        ("Wallet::create_action_offering", said(offering).await),
        (
            "StorageSqlx::create_action",
            said(store.create_action(&w.auth, args())).await,
        ),
        ("StorageSqlx::create_action_at_door", said(at_door).await),
    ]
}

/// Every door refuses every request above the supply by name, and no row is
/// written; `own` says the caller's input, by its hash type.
async fn refused_by_every_door(own: Option<u8>) {
    let mut wrong = Vec::new();
    for (name, amounts) in above() {
        let w = world(false).await;
        let args = request(&amounts, own.map(|sighash| (w.own.as_str(), sighash)));
        let before = rows(&w.store).await;
        for (door, said) in doors(&w, &args).await {
            if !said.contains(REFUSAL) {
                wrong.push(format!("{name}, {door}: {said}"));
            }
        }
        let after = rows(&w.store).await;
        if before != after {
            wrong.push(format!("{name}: rows {before:?}, then {after:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[tokio::test]
async fn outputs_above_the_supply_are_refused_and_nothing_is_written() {
    refused_by_every_door(None).await;
}

#[tokio::test]
async fn so_they_are_with_an_input_that_lets_the_wallet_add_to_it() {
    refused_by_every_door(Some(0xc3)).await;
}

#[tokio::test]
async fn so_they_are_with_an_input_signed_over_the_whole() {
    refused_by_every_door(Some(0x41)).await;
}

/// The refusal comes ahead of the spending permission, which an ordinary
/// request asks once.
#[tokio::test]
async fn the_refusal_comes_before_a_permission_is_asked() {
    let w = world(true).await;
    let before = rows(&w.store).await;
    let mut wrong = Vec::new();
    for (name, amounts) in above() {
        for own in [None, Some((w.own.as_str(), 0xc3))] {
            let made = w.wallet.create_action(request(&amounts, own), Some(APP));
            let said = said(made).await;
            let asked = std::mem::take(&mut *w.asked.lock().unwrap());
            if !said.contains(REFUSAL) || asked != 0 {
                wrong.push(format!("{name}: asked {asked} times, {said}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert_eq!(rows(&w.store).await, before);

    let made = w.wallet.create_action(request(&[1_000], None), Some(APP));
    let said = made.await.expect_err("the test refuses").to_string();
    assert!(said.contains("refused by the test"), "{said}");
    assert_eq!(*w.asked.lock().unwrap(), 1);
}

/// The supply itself, in one output or in two, is a request like any other:
/// with no coin it is short of funds, and the figures are right.
#[tokio::test]
async fn the_whole_supply_with_no_coin_is_short_of_funds() {
    for amounts in [vec![SUPPLY], vec![SUPPLY - 1_000, 1_000]] {
        let w = world(false).await;
        let before = rows(&w.store).await;
        let args = request(&amounts, None);
        let error = w.store.create_action(&w.auth, args.clone()).await;
        let Err(Error::InsufficientFunds { needed, available }) = error else {
            panic!("{error:?}");
        };
        // 4 + 4 + 1 + 1 bytes, and 8 + 1 + 1 an output, at 101 a thousand.
        let fee = ((10 + 10 * amounts.len() as u64) * 101).div_ceil(1_000);
        assert_eq!((needed, available), (SUPPLY + fee, 0));
        for (door, said) in doors(&w, &args).await {
            assert!(said.contains("Insufficient funds"), "{door}: {said}");
        }
        assert_eq!(rows(&w.store).await, before);
    }
}
