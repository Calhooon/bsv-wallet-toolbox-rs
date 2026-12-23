//! The records this version writes beside its rows (migration 010): what each
//! transaction spends (`tx_inputs`), and of each action whether its signed
//! bytes were posted and whether they were given to a caller
//! (`action_records`). Each door is driven through a wallet over a mock
//! broadcaster, the pair `(posted, bytes_returned)` read after it, and at the
//! end of each test no action lacks a record.

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/sendwith_seed.rs"]
mod seed;

use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::wallet::{
    AbortActionArgs, CreateActionArgs, CreateActionInput, CreateActionOptions, CreateActionOutput,
    ListActionsArgs, ListOutputsArgs, Outpoint, OutputInclude, SignActionArgs, WalletInterface,
};
use bsv_wallet_toolbox_rs::monitor::reask_lost_proof;
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::BroadcastStatus;
use bsv_wallet_toolbox_rs::storage::sqlx::entity_names;
use bsv_wallet_toolbox_rs::storage::{
    MonitorStorage, RequestSyncChunkArgs, StorageProcessActionArgs, SyncOffset,
    WalletStorageReader, WalletStorageSync,
};
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet, WalletStorageWriter};

const ORIGIN: &str = "test.local";

struct Scene {
    root: PrivateKey,
    store: StorageSqlx,
    wallet: Wallet<StorageSqlx, MockWalletServices>,
}

/// A wallet with three proven coins of its own, whose broadcaster takes every
/// post.
async fn scene() -> Scene {
    let root = PrivateKey::random();
    let store = StorageSqlx::in_memory().await.unwrap();
    let identity = root.public_key().to_hex();
    store.migrate("fed", &identity).await.unwrap();
    store.make_available().await.unwrap();
    let services = MockWalletServices::builder()
        .post_beef_success()
        .broadcaster_statuses(vec![("arc".to_string(), BroadcastStatus::Unknown)])
        .build();
    let wallet = Wallet::new(Some(root.clone()), store.clone(), services)
        .await
        .unwrap();
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    seed::seed_coins(&store, &root, user.user_id, 3, 9500).await;
    // One change output an action, so each takes one coin.
    sqlx::query(
        "UPDATE output_baskets SET number_of_desired_utxos = 1, minimum_desired_utxo_value = 1000",
    )
    .execute(store.writer())
    .await
    .unwrap();
    Scene {
        root,
        store,
        wallet,
    }
}

/// How an action is asked for.
#[derive(Clone, Copy, Default)]
struct Ask {
    deferred: bool,
    delayed: bool,
    no_send: bool,
    txid_only: bool,
}

fn pay(ask: Ask) -> CreateActionArgs {
    CreateActionArgs {
        description: "a payment from the wallet".to_string(),
        input_beef: None,
        inputs: None,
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
        labels: Some(vec!["fed".to_string()]),
        options: Some(CreateActionOptions {
            sign_and_process: Some(!ask.deferred),
            accept_delayed_broadcast: Some(ask.delayed),
            no_send: Some(ask.no_send),
            return_txid_only: Some(ask.txid_only),
            randomize_outputs: Some(false),
            ..Default::default()
        }),
    }
}

impl Scene {
    async fn create(&self, ask: Ask) -> String {
        let made = self
            .wallet
            .create_action(pay(ask), Some(ORIGIN))
            .await
            .expect("the action");
        assert_eq!(made.tx.is_none(), ask.txid_only);
        made.txid.expect("the txid").to_string()
    }

    /// `(posted, bytes_returned)` of the action, and that each input of its
    /// stored bytes is recorded in its place.
    async fn records(&self, txid: &str) -> (Option<i64>, Option<i64>) {
        let (raw,): (Vec<u8>,) = sqlx::query_as("SELECT raw_tx FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        let tx = bsv_rs::transaction::Transaction::from_binary(&raw).unwrap();
        for (vin, input) in tx.inputs().iter().enumerate() {
            let spenders: Vec<(String, i64)> = sqlx::query_as(
                "SELECT txid, vin FROM tx_inputs WHERE source_txid = ? AND source_vout = ?",
            )
            .bind(input.get_source_txid().unwrap().to_string())
            .bind(input.source_output_index)
            .fetch_all(self.store.pool())
            .await
            .unwrap();
            assert_eq!(spenders, [(txid.to_string(), vin as i64)]);
        }
        sqlx::query_as(
            "SELECT posted, bytes_returned FROM action_records r \
             JOIN transactions t ON t.transaction_id = r.transaction_id AND t.txid = r.txid \
             WHERE t.txid = ?",
        )
        .bind(txid)
        .fetch_one(self.store.pool())
        .await
        .unwrap()
    }

    /// Of the actions this version made or received: how many, and how many
    /// lack a record of the two facts or of what they spend.
    async fn lacking(&self) -> (i64, i64) {
        sqlx::query_as(
            "SELECT COUNT(*), COALESCE(SUM(r.transaction_id IS NULL OR r.bytes_returned IS NULL \
                 OR r.posted IS NULL OR (t.txid IS NOT NULL AND NOT EXISTS \
                 (SELECT 1 FROM tx_inputs i WHERE i.txid = t.txid AND i.vin = 0))), 0) \
             FROM transactions t LEFT JOIN action_records r USING (transaction_id) \
             WHERE t.description <> 'seeded parent'",
        )
        .fetch_one(self.store.pool())
        .await
        .unwrap()
    }

    async fn send_waiting(&self) {
        sqlx::query("UPDATE proven_tx_reqs SET created_at = ?1, updated_at = ?1")
            .bind(chrono::Utc::now() - chrono::Duration::hours(1))
            .execute(self.store.writer())
            .await
            .unwrap();
        self.store
            .send_waiting_transactions(Duration::from_secs(1))
            .await
            .unwrap();
    }

    /// The change output of `txid` the wallet may spend next.
    async fn change_of(&self, txid: &str) -> i64 {
        sqlx::query_scalar("SELECT output_id FROM outputs WHERE txid = ? AND change = 1 LIMIT 1")
            .bind(txid)
            .fetch_one(self.store.pool())
            .await
            .unwrap()
    }
}

/// One chunk with everything of `user` in `from`, taken by `to`.
async fn sync(from: &StorageSqlx, to: &StorageSqlx, user: &PrivateKey) {
    let key = |store: &StorageSqlx| store.get_settings().storage_identity_key;
    let args = RequestSyncChunkArgs {
        from_storage_identity_key: key(from),
        to_storage_identity_key: key(to),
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
    };
    let chunk = from.get_sync_chunk(args.clone()).await.unwrap();
    to.process_sync_chunk(args, chunk).await.unwrap();
}

/// The stored post of `txid`, named in `sendWith` alone.
fn send_alone(txid: &str) -> StorageProcessActionArgs {
    StorageProcessActionArgs {
        is_new_tx: false,
        is_send_with: true,
        is_no_send: false,
        is_delayed: false,
        reference: None,
        txid: None,
        raw_tx: None,
        send_with: vec![txid.to_string()],
    }
}

const NO_SEND: Ask = Ask {
    deferred: false,
    delayed: false,
    no_send: true,
    txid_only: true,
};

#[tokio::test]
async fn the_create_door() {
    for (ask, records) in [
        (NO_SEND, (Some(0), Some(0))),
        (
            Ask {
                txid_only: false,
                ..NO_SEND
            },
            (Some(0), Some(1)),
        ),
        (Ask::default(), (Some(1), Some(1))),
        (
            Ask {
                txid_only: true,
                ..Ask::default()
            },
            (Some(1), Some(0)),
        ),
        (
            Ask {
                delayed: true,
                no_send: false,
                ..NO_SEND
            },
            (Some(0), Some(0)),
        ),
    ] {
        let s = scene().await;
        let txid = s.create(ask).await;
        assert_eq!(s.records(&txid).await, records);
        assert_eq!(s.lacking().await, (1, 0));
    }
}

#[tokio::test]
async fn a_deferred_action_and_its_signing() {
    let s = scene().await;
    let ask = Ask {
        deferred: true,
        ..Ask::default()
    };
    let made = s
        .wallet
        .create_action(pay(ask), Some(ORIGIN))
        .await
        .unwrap();
    let unsigned: (Option<String>, i64, i64) =
        sqlx::query_as("SELECT txid, posted, bytes_returned FROM action_records")
            .fetch_one(s.store.pool())
            .await
            .unwrap();
    assert_eq!(unsigned, (None, 0, 0));
    assert_eq!(s.lacking().await, (1, 0));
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
        .await
        .unwrap();
    let txid = signed.txid.unwrap().to_string();
    assert_eq!(s.records(&txid).await, (Some(1), Some(1)));
    assert_eq!(s.lacking().await, (1, 0));
}

/// The two posts that follow a door: the stored action a `sendWith` names,
/// and the queued one the send-waiting pass takes; and the announce of a
/// transaction that lost its proof.
#[tokio::test]
async fn the_later_posts() {
    let s = scene().await;
    let named = s.create(NO_SEND).await;
    let sent = s
        .wallet
        .process_action(send_alone(&named), Some(ORIGIN))
        .await;
    sent.expect("the stored post");
    assert_eq!(s.records(&named).await, (Some(1), Some(0)));

    let queued = Ask {
        delayed: true,
        no_send: false,
        ..NO_SEND
    };
    let waiting = s.create(queued).await;
    assert_eq!(s.records(&waiting).await, (Some(0), Some(0)));
    s.send_waiting().await;
    assert_eq!(s.records(&waiting).await, (Some(1), Some(0)));

    let announced = s.create(queued).await;
    reask_lost_proof(&s.store, s.wallet.services(), &announced).await;
    assert_eq!(s.records(&announced).await, (Some(1), Some(0)));
    assert_eq!(s.lacking().await, (3, 0));
}

/// An ancestor's bytes go with its child's: returned with the child's answer,
/// posted with the child's post.
#[tokio::test]
async fn an_unproven_ancestor_goes_with_its_child() {
    let s = scene().await;
    let parent = s
        .create(Ask {
            txid_only: true,
            ..Ask::default()
        })
        .await;
    assert_eq!(s.records(&parent).await, (Some(1), Some(0)));
    // As though the parent had not been posted: the child's post carries it.
    sqlx::query("UPDATE action_records SET posted = 0")
        .execute(s.store.writer())
        .await
        .unwrap();
    let coin = [s.change_of(&parent).await];
    let child = s
        .wallet
        .create_action_offering(pay(NO_SEND), Some(ORIGIN), &coin, &coin)
        .await
        .unwrap();
    let child = child.txid.unwrap().to_string();
    assert_eq!(s.records(&parent).await, (Some(0), Some(0)));
    s.wallet
        .process_action(send_alone(&child), Some(ORIGIN))
        .await
        .unwrap();
    assert_eq!(s.records(&child).await, (Some(1), Some(0)));
    assert_eq!(s.records(&parent).await, (Some(1), Some(0)));

    let coin = [s.change_of(&child).await];
    let template = Ask {
        deferred: true,
        ..Ask::default()
    };
    s.wallet
        .create_action_offering(pay(template), Some(ORIGIN), &coin, &coin)
        .await
        .unwrap();
    assert_eq!(s.records(&child).await, (Some(1), Some(1)));
    assert_eq!(s.records(&parent).await, (Some(1), Some(1)));
    assert_eq!(s.lacking().await, (3, 0));
}

/// The doors that read: each gives the bytes of an action kept so far.
#[tokio::test]
async fn the_doors_that_answer_with_stored_bytes() {
    let s = scene().await;
    let kept = s.create(NO_SEND).await;
    let list = |whole: bool| ListOutputsArgs {
        basket: "default".to_string(),
        include: Some(if whole {
            OutputInclude::EntireTransactions
        } else {
            OutputInclude::LockingScripts
        }),
        tags: None,
        tag_query_mode: None,
        include_custom_instructions: None,
        include_tags: None,
        include_labels: None,
        limit: Some(100),
        offset: None,
        seek_permission: None,
    };
    s.wallet
        .list_outputs(list(false), Some(ORIGIN))
        .await
        .unwrap();
    assert_eq!(s.records(&kept).await, (Some(0), Some(0)));
    s.wallet
        .list_outputs(list(true), Some(ORIGIN))
        .await
        .unwrap();
    assert_eq!(s.records(&kept).await, (Some(0), Some(1)));

    let kept = s.create(NO_SEND).await;
    let list = |scripts: bool| ListActionsArgs {
        labels: vec!["fed".to_string()],
        include_inputs: Some(true),
        include_input_unlocking_scripts: Some(scripts),
        label_query_mode: None,
        include_labels: None,
        include_input_source_locking_scripts: None,
        include_outputs: None,
        include_output_locking_scripts: None,
        limit: None,
        offset: None,
        seek_permission: None,
    };
    s.wallet
        .list_actions(list(false), Some(ORIGIN))
        .await
        .unwrap();
    assert_eq!(s.records(&kept).await, (Some(0), Some(0)));
    s.wallet
        .list_actions(list(true), Some(ORIGIN))
        .await
        .unwrap();
    assert_eq!(s.records(&kept).await, (Some(0), Some(1)));

    // The refusal of a second spend names the first and carries its bytes.
    let kept = s.create(NO_SEND).await;
    let (source, vout): (String, u32) = sqlx::query_as(
        "SELECT o.txid, o.vout FROM outputs o JOIN transactions t \
         ON t.transaction_id = o.spent_by WHERE t.txid = ?",
    )
    .bind(&kept)
    .fetch_one(s.store.pool())
    .await
    .unwrap();
    // A coin of the caller's own to name, not the wallet's change.
    sqlx::query("UPDATE outputs SET change = 0 WHERE txid = ? AND vout = ?")
        .bind(&source)
        .bind(vout)
        .execute(s.store.writer())
        .await
        .unwrap();
    let mut again = pay(NO_SEND);
    again.inputs = Some(vec![CreateActionInput {
        outpoint: Outpoint {
            txid: bsv_rs::Txid::from_hex(&source).unwrap(),
            vout,
        },
        input_description: "spent already".to_string(),
        unlocking_script: None,
        unlocking_script_length: Some(107),
        sequence_number: None,
    }]);
    let refused = s.wallet.create_action(again, Some(ORIGIN)).await;
    assert!(matches!(
        refused,
        Err(bsv_rs::Error::WalletReviewActions(_))
    ));
    assert_eq!(s.records(&kept).await, (Some(0), Some(1)));
    assert_eq!(s.lacking().await, (3, 0));
}

#[tokio::test]
async fn an_abort_leaves_the_records() {
    let s = scene().await;
    let kept = s.create(NO_SEND).await;
    let aborted = s
        .wallet
        .abort_action(
            AbortActionArgs {
                reference: kept.clone(),
            },
            Some(ORIGIN),
        )
        .await;
    assert!(aborted.unwrap().aborted);
    assert_eq!(s.records(&kept).await, (Some(0), Some(0)));
    assert_eq!(s.lacking().await, (1, 0));
}

#[tokio::test]
async fn the_receive_door() {
    let s = scene().await;
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&s.root, &sender, "cHJl", "c3Vm");
    let lock = LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap();
    let (beef, txid) = common::beef_paying(lock);
    s.wallet
        .internalize_action(
            common::args(beef, common::payment(&sender, "cHJl", "c3Vm")),
            Some(ORIGIN),
        )
        .await
        .unwrap();
    assert_eq!(s.records(&txid).await, (Some(1), Some(1)));
    assert_eq!(s.lacking().await, (1, 0));
}

/// A sync gives the other store the bytes, and the other store records what
/// they spend and nothing of what was done with them; a newer row that comes
/// back unwrites a "no".
#[tokio::test]
async fn a_sync() {
    let s = scene().await;
    let kept = s.create(NO_SEND).await;
    let backup = StorageSqlx::in_memory().await.unwrap();
    backup
        .migrate("backup", &PrivateKey::random().public_key().to_hex())
        .await
        .unwrap();
    backup.make_available().await.unwrap();
    backup
        .find_or_insert_user(&s.root.public_key().to_hex())
        .await
        .unwrap();
    sync(&s.store, &backup, &s.root).await;
    assert_eq!(s.records(&kept).await, (Some(0), Some(1)));
    let given: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM tx_inputs WHERE txid = ?), \
             (SELECT COUNT(*) FROM action_records)",
    )
    .bind(&kept)
    .fetch_one(backup.pool())
    .await
    .unwrap();
    assert_eq!(given, (1, 0));

    sqlx::query("UPDATE transactions SET updated_at = ? WHERE txid = ?")
        .bind(chrono::Utc::now() + chrono::Duration::minutes(1))
        .bind(&kept)
        .execute(backup.writer())
        .await
        .unwrap();
    sync(&backup, &s.store, &s.root).await;
    assert_eq!(s.records(&kept).await, (None, Some(1)));
}
