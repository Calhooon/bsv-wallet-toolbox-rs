//! The inputs of a transaction are recorded whole or not at all (migration
//! 010, `tx_inputs`). A transaction of more inputs than one statement writes
//! is given to every door that stores bytes, and its record made to fail past
//! the first statement: the door answers the failure, no input is recorded
//! and the bytes are not stored either. The walk's own fetch, whose failure is
//! no door's answer, is tested in `create_action/tests/broadcast.rs`.

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/sendwith_seed.rs"]
mod seed;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{
    Beef, MerklePath, MockChainTracker, Transaction, TransactionInput, TransactionOutput,
};
use bsv_rs::wallet::{
    CreateActionArgs, CreateActionInput, CreateActionOptions, CreateActionOutput, Outpoint,
    SignActionArgs, WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::sqlx::entity_names;
use bsv_wallet_toolbox_rs::storage::{
    MonitorStorage, RequestSyncChunkArgs, SyncChunk, SyncOffset, WalletStorageReader,
    WalletStorageSync,
};
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet, WalletStorageWriter};

const ORIGIN: &str = "test.local";
/// One more than a statement writes.
const WIDE: u32 = 201;
const HEIGHT: u32 = 700_500;

fn proven(txid: &str) -> MerklePath {
    MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(txid).unwrap(), HEIGHT)
}

/// A transaction of `WIDE` coins anyone may spend.
fn parent() -> Transaction {
    let mut coinbase = TransactionInput::new(
        bsv_rs::Txid::from_hex(&"00".repeat(32)).unwrap(),
        0xffff_ffff,
    );
    coinbase.unlocking_script = Some(UnlockingScript::from_hex("5151").unwrap());
    let coin = TransactionOutput {
        satoshis: Some(100),
        locking_script: LockingScript::from_hex("7551").unwrap(),
        change: false,
    };
    Transaction::with_params(1, vec![coinbase], vec![coin; WIDE as usize], 0)
}

fn beef_of(parent: &Transaction) -> Beef {
    let mut beef = Beef::new();
    let bump = beef.merge_bump(proven(&parent.id()));
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    beef
}

struct Scene {
    root: PrivateKey,
    store: StorageSqlx,
    wallet: Wallet<StorageSqlx, MockWalletServices>,
}

async fn scene() -> Scene {
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("whole", &identity).await.unwrap();
    store.make_available().await.unwrap();
    store
        .set_max_acceptable_proof_height(u32::MAX)
        .await
        .unwrap();
    let services = MockWalletServices::builder().post_beef_success().build();
    let wallet = Wallet::new(Some(root.clone()), store.clone(), services)
        .await
        .unwrap();
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    seed::seed_coins(&store, &root, user.user_id, 1, 9500).await;
    Scene {
        root,
        store,
        wallet,
    }
}

/// An action that spends every coin of [`parent`].
fn wide_action(deferred: bool) -> CreateActionArgs {
    let parent = parent();
    CreateActionArgs {
        description: "a wide payment".to_string(),
        input_beef: Some(beef_of(&parent).to_binary().unwrap()),
        inputs: Some(
            (0..WIDE)
                .map(|vout| CreateActionInput {
                    outpoint: Outpoint::from_string(&format!("{}.{vout}", parent.id())).unwrap(),
                    input_description: "a coin of anyone".to_string(),
                    unlocking_script: Some(vec![0]),
                    unlocking_script_length: None,
                    sequence_number: None,
                })
                .collect(),
        ),
        outputs: Some(vec![CreateActionOutput {
            locking_script: common::other_lock().to_binary(),
            satoshis: 1000,
            output_description: "a payment".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: None,
        options: Some(CreateActionOptions {
            sign_and_process: Some(!deferred),
            no_send: Some(true),
            ..Default::default()
        }),
    }
}

/// The record of a transaction's inputs fails past its first statement.
async fn plant(store: &StorageSqlx) {
    sqlx::query(
        "CREATE TRIGGER planted BEFORE INSERT ON tx_inputs WHEN NEW.vin >= 200 \
         BEGIN SELECT RAISE(ABORT, 'planted'); END",
    )
    .execute(store.writer())
    .await
    .unwrap();
}

/// The bytes a store holds, by table, and the inputs it has recorded.
async fn held(store: &StorageSqlx) -> (Vec<(String, String, i64, String)>, i64) {
    let bytes = sqlx::query_as(
        "SELECT 'transactions', txid, length(raw_tx), CAST(updated_at AS TEXT) \
             FROM transactions WHERE raw_tx IS NOT NULL \
         UNION ALL SELECT 'proven_txs', txid, length(raw_tx), CAST(updated_at AS TEXT) \
             FROM proven_txs \
         UNION ALL SELECT 'proven_tx_reqs', txid, length(raw_tx), CAST(updated_at AS TEXT) \
             FROM proven_tx_reqs ORDER BY 1, 2",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    let inputs = sqlx::query_scalar("SELECT COUNT(*) FROM tx_inputs")
        .fetch_one(store.pool())
        .await
        .unwrap();
    (bytes, inputs)
}

fn planted<T, E: std::fmt::Debug>(answer: Result<T, E>, door: &str) {
    let refused = format!("{:?}", answer.err().unwrap_or_else(|| panic!("{door}")));
    assert!(refused.contains("planted"), "{door}: {refused}");
}

/// `createAction` and `signAction`.
#[tokio::test]
async fn a_signed_action() {
    let s = scene().await;
    let before = held(&s.store).await;
    plant(&s.store).await;
    planted(
        s.wallet
            .create_action(wide_action(false), Some(ORIGIN))
            .await,
        "createAction",
    );
    assert_eq!(held(&s.store).await, before);

    let made = s
        .wallet
        .create_action(wide_action(true), Some(ORIGIN))
        .await
        .unwrap();
    let signed = s
        .wallet
        .sign_action(
            SignActionArgs {
                spends: std::collections::HashMap::default(),
                reference: bsv_rs::primitives::to_base64(
                    &made.signable_transaction.unwrap().reference,
                ),
                options: None,
            },
            Some(ORIGIN),
        )
        .await;
    planted(signed, "signAction");
    assert_eq!(held(&s.store).await, before);
}

/// `internalizeAction`.
#[tokio::test]
async fn a_received_payment() {
    let s = scene().await;
    let before = held(&s.store).await;
    plant(&s.store).await;
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&s.root, &sender, "cHJl", "c3Vm");
    let parent = parent();
    let inputs = (0..WIDE)
        .map(|vout| {
            let mut input =
                TransactionInput::new(bsv_rs::Txid::from_hex(&parent.id()).unwrap(), vout);
            input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
            input
        })
        .collect();
    let output = TransactionOutput {
        satoshis: Some(5000),
        locking_script: LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap(),
        change: false,
    };
    let payment = Transaction::with_params(1, inputs, vec![output], 0);
    let mut beef = beef_of(&parent);
    beef.merge_raw_tx(payment.to_binary(), None).unwrap();
    let subject = bsv_rs::Txid::from_hex(&payment.id()).unwrap();
    planted(
        s.wallet
            .internalize_action(
                common::args(
                    beef.to_binary_atomic(subject).unwrap(),
                    common::payment(&sender, "cHJl", "c3Vm"),
                ),
                Some(ORIGIN),
            )
            .await,
        "internalizeAction",
    );
    assert_eq!(held(&s.store).await, before);
}

/// The proof store, over bytes an earlier version left with no record; and a
/// sync chunk, by each of the three tables that carry bytes, for a row the
/// store has not and for a newer one of a row it has.
#[tokio::test]
async fn a_proof_and_a_sync_chunk() {
    let s = scene().await;
    let wide = s
        .wallet
        .create_action(wide_action(false), Some(ORIGIN))
        .await
        .unwrap()
        .txid
        .unwrap()
        .to_string();
    sqlx::query("DELETE FROM tx_inputs")
        .execute(s.store.writer())
        .await
        .unwrap();
    let before = held(&s.store).await;
    plant(&s.store).await;
    let path = proven(&wide).to_binary().unwrap();
    // A coinbase's root is its own txid.
    let mut tracker = MockChainTracker::new(HEIGHT + 1);
    tracker.add_root(HEIGHT, wide.clone());
    s.store.set_chain_tracker(Arc::new(tracker)).await;
    planted(
        s.store
            .ingest_merkle_proof(&wide, &path, HEIGHT, "", None)
            .await,
        "ingest_merkle_proof",
    );
    assert_eq!(held(&s.store).await, before);
    sqlx::query("DROP TRIGGER planted")
        .execute(s.store.writer())
        .await
        .unwrap();
    s.store
        .ingest_merkle_proof(&wide, &path, HEIGHT, "", None)
        .await
        .unwrap();

    type Kept = fn(&mut SyncChunk);
    let tables: [(&str, Kept); 3] = [
        ("proven_txs", |c| {
            c.transactions = None;
            c.proven_tx_reqs = None;
        }),
        ("transactions", |c| {
            c.proven_txs = None;
            c.proven_tx_reqs = None;
        }),
        ("proven_tx_reqs", |c| {
            c.proven_txs = None;
            c.transactions = None;
        }),
    ];
    for (table, keep) in tables {
        for newer in [false, true] {
            let to = StorageSqlx::in_memory().await.unwrap();
            let key = PrivateKey::random().public_key().to_hex();
            to.migrate("backup", &key).await.unwrap();
            to.make_available().await.unwrap();
            to.find_or_insert_user(&s.root.public_key().to_hex())
                .await
                .unwrap();
            let args = chunk_args(&s.store, &key, &s.root);
            let mut chunk = s.store.get_sync_chunk(args.clone()).await.unwrap();
            chunk.outputs = None;
            chunk.commissions = None;
            chunk.tx_label_maps = None;
            chunk.output_tag_maps = None;
            keep(&mut chunk);
            if newer {
                to.process_sync_chunk(args.clone(), chunk.clone())
                    .await
                    .unwrap();
                sqlx::query("DELETE FROM tx_inputs")
                    .execute(to.writer())
                    .await
                    .unwrap();
                let later = chrono::Duration::hours(1);
                for row in chunk.proven_txs.iter_mut().flatten() {
                    row.updated_at += later;
                }
                for row in chunk.transactions.iter_mut().flatten() {
                    row.updated_at += later;
                }
                for row in chunk.proven_tx_reqs.iter_mut().flatten() {
                    row.updated_at += later;
                }
            }
            let before = held(&to).await;
            assert_eq!(before.0.iter().any(|row| row.1 == wide), newer);
            plant(&to).await;
            planted(
                to.process_sync_chunk(args, chunk).await,
                &format!("{table}, newer {newer}"),
            );
            assert_eq!(held(&to).await, before, "{table}, newer {newer}");
        }
    }
}

/// Everything of `user` in `from`, for the store of the identity key `to`.
fn chunk_args(from: &StorageSqlx, to: &str, user: &PrivateKey) -> RequestSyncChunkArgs {
    RequestSyncChunkArgs {
        from_storage_identity_key: from.get_settings().storage_identity_key,
        to_storage_identity_key: to.to_string(),
        identity_key: user.public_key().to_hex(),
        since: None,
        max_rough_size: 10_000_000,
        max_items: 1000,
        offsets: [
            entity_names::PROVEN_TX,
            entity_names::TRANSACTION,
            entity_names::PROVEN_TX_REQ,
        ]
        .into_iter()
        .map(|name| SyncOffset {
            name: name.to_string(),
            offset: 0,
        })
        .collect(),
    }
}
