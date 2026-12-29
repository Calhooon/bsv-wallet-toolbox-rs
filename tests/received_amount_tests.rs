//! The amounts a received payment brings: each output taken is an amount, 0 to
//! the supply, and those taken total no more than the supply. One that is not
//! is refused, with nothing written.
#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, ProtocolEra, UnlockingScript};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{BasketInsertion, InternalizeActionArgs, InternalizeOutput, WalletPayment};
use bsv_wallet_toolbox_rs::{AuthId, WalletStorageWriter};

const SUPPLY: u64 = 2_100_000_000_000_000;
/// The most an output of a serialized transaction can say.
const MOST: u64 = (1 << 53) - 1;

fn spending(txid: &str) -> Transaction {
    let mut tx = Transaction::new();
    tx.set_version(1);
    let mut input = TransactionInput::new(bsv_rs::Txid::from_hex(txid).unwrap(), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("").unwrap());
    tx.inputs_mut().push(input);
    tx
}

fn paying(tx: &mut Transaction, amounts: &[u64]) {
    for satoshis in amounts {
        tx.outputs_mut().push(TransactionOutput {
            satoshis: Some(*satoshis),
            locking_script: LockingScript::from_hex("51").unwrap(),
            change: false,
        });
    }
}

/// An atomic BEEF of a transaction of outputs of `amounts`: proven, or not
/// and spending a proven parent of 1,000 satoshis.
fn brought(amounts: &[u64], proven: bool) -> (Vec<u8>, String) {
    let path = |tx: &Transaction, at: u32| {
        let txid = bsv_rs::Txid::from_hex(&tx.id()).unwrap();
        MerklePath::from_coinbase_txid(txid, ProtocolEra::MAINNET_GENESIS_HEIGHT + 100 + at)
    };
    let mut parent = spending(&"11".repeat(32));
    paying(&mut parent, &[1_000]);
    let mut tx = spending(&parent.id());
    paying(&mut tx, amounts);
    let mut beef = Beef::new();
    let bump = beef.merge_bump(path(&parent, 1));
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    let bump = proven.then(|| beef.merge_bump(path(&tx, 2)));
    beef.merge_raw_tx(tx.to_binary(), bump).unwrap();
    let txid = tx.id();
    let atomic = beef.to_binary_atomic(bsv_rs::Txid::from_hex(&txid).unwrap());
    (atomic.unwrap(), txid)
}

fn taken(at: u32, protocol: &str) -> InternalizeOutput {
    let payment = protocol == "wallet payment";
    InternalizeOutput {
        output_index: at,
        protocol: protocol.to_string(),
        payment_remittance: payment.then(|| WalletPayment {
            derivation_prefix: "cHJl".to_string(),
            derivation_suffix: "c3Vm".to_string(),
            sender_identity_key: PrivateKey::from_hex(&format!("{:064x}", 7))
                .unwrap()
                .public_key()
                .to_hex(),
        }),
        insertion_remittance: (!payment).then(|| BasketInsertion {
            basket: "kept".to_string(),
            custom_instructions: None,
            tags: None,
        }),
    }
}

/// What the door says of a transaction of `amounts`, every output taken by
/// `protocol`; the net amount and the outputs' total it stored.
async fn received(amounts: &[u64], proven: bool, protocol: &str) -> (String, i64, i64) {
    let (tx, txid) = brought(amounts, proven);
    let root = PrivateKey::from_hex(&format!("{:064x}", 1)).unwrap();
    let wallet = common::wallet("amounts", &root, &txid).await;
    let store = wallet.storage().clone();
    let identity = root.public_key().to_hex();
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    let auth = AuthId::with_user_id(&identity, user.user_id);
    let outputs = (0..amounts.len() as u32).map(|at| taken(at, protocol));
    let args = InternalizeActionArgs {
        tx,
        outputs: outputs.collect(),
        description: "amounts to take".to_string(),
        labels: None,
        seek_permission: None,
    };
    // A task of its own, so an arithmetic panic is an answer too.
    let door = store.clone();
    let said = tokio::spawn(async move { door.internalize_action(&auth, args).await }).await;
    let said = match said {
        Ok(Ok(_)) => "ok".to_string(),
        Ok(Err(e)) => e.to_string(),
        Err(_) => "panic".to_string(),
    };
    let (net, total): (i64, i64) = sqlx::query_as(
        "SELECT COALESCE((SELECT SUM(satoshis) FROM transactions), -1), \
                COALESCE((SELECT SUM(satoshis) FROM outputs), -1)",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    (said, net, total)
}

/// The reader of a payment's bytes takes no output past the supply.
#[tokio::test]
async fn an_output_that_holds_no_amount_is_refused() {
    for protocol in ["wallet payment", "basket insertion"] {
        for amounts in [vec![SUPPLY + 1], vec![5, MOST], vec![5, 6, 1 << 52]] {
            for proven in [true, false] {
                let (said, net, total) = received(&amounts, proven, protocol).await;
                println!("{protocol} {amounts:?}: {said}");
                assert!(said.ends_with("ValueOutOfRange"), "{amounts:?}: {said}");
                assert_eq!((net, total), (-1, -1), "{amounts:?}");
            }
        }
    }
}

#[tokio::test]
async fn outputs_that_total_more_than_the_supply_are_refused() {
    for protocol in ["wallet payment", "basket insertion"] {
        for amounts in [vec![SUPPLY, 1], vec![SUPPLY; 4_393], vec![SUPPLY; 8_785]] {
            let said = received(&amounts, true, protocol).await;
            println!("{protocol} of {}: {said:?}", amounts.len());
            assert!(said.0.ends_with("ValueOutOfRange"), "{protocol}: {said:?}");
            assert_eq!((said.1, said.2), (-1, -1), "{protocol}");
        }
    }
    let whole = i64::try_from(SUPPLY).unwrap();
    let said = received(&[SUPPLY - 1, 1, 0], true, "wallet payment").await;
    assert_eq!(said, ("ok".to_string(), whole, whole));
    let said = received(&[SUPPLY], true, "basket insertion").await;
    assert_eq!(said, ("ok".to_string(), 0, whole));
}

/// A transaction with no proof makes no more than it spends, whatever its
/// outputs total.
#[tokio::test]
async fn an_unproven_transaction_that_makes_more_than_it_spends_is_refused() {
    for amounts in [vec![1_001], vec![1_000, 1], vec![SUPPLY]] {
        let (said, net, total) = received(&amounts, false, "wallet payment").await;
        println!("{} of {}: {said}", amounts.len(), amounts[0]);
        assert!(said.contains("spend"), "{}: {said}", amounts.len());
        assert_eq!((net, total), (-1, -1), "{}", amounts.len());
    }
}
