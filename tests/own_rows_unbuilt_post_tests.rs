//! A user signs a transaction whose request another user's post already
//! moved past the post, and the wallet cannot build its own post of it
//! (`returnTXIDOnly` asked at `createAction`, which then hands back no BEEF):
//! the call says the action is aborted and its inputs released, and it is so.
#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/sendwith_seed.rs"]
mod seed;

use std::collections::HashMap;
use std::path::Path;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::{
    AbortActionArgs, CreateActionArgs, CreateActionOptions, CreateActionOutput, SignActionArgs,
    WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::sqlx::StorageSqlxOptions;
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet, WalletStorageWriter};

const ORIGIN: &str = "test.local";

struct Scene {
    store: StorageSqlx,
    wallet: Wallet<StorageSqlx, MockWalletServices>,
    a: i64,
    b: i64,
}

/// Two users, A with three proven coins; the same draws each time, so an
/// action made in each scene is one transaction.
async fn scene(file: &Path) -> Scene {
    let root = PrivateKey::from_bytes(&[7; 32]).unwrap();
    let options = StorageSqlxOptions {
        rng_seed: Some([3; 32]),
        ..Default::default()
    };
    let store = StorageSqlx::open_with_options(file.to_str().unwrap(), options);
    let store = store.await.unwrap();
    let identity = root.public_key().to_hex();
    store.migrate("two", &identity).await.unwrap();
    store.make_available().await.unwrap();
    let services = MockWalletServices::builder().post_beef_success().build();
    let wallet = Wallet::new(Some(root.clone()), store.clone(), services);
    let wallet = wallet.await.unwrap();
    let a = store.find_or_insert_user(&identity).await.unwrap().0;
    let other = "02".repeat(33);
    let b = store.find_or_insert_user(&other).await.unwrap().0;
    seed::seed_coins(&store, &root, a.user_id, 3, 9500).await;
    Scene {
        store,
        wallet,
        a: a.user_id,
        b: b.user_id,
    }
}

impl Scene {
    /// An action made with `returnTXIDOnly` or not, then signed: the answer.
    async fn signs(&self, txid_only: bool) -> Result<String, String> {
        let args = CreateActionArgs {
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
            labels: None,
            options: Some(CreateActionOptions {
                sign_and_process: Some(false),
                accept_delayed_broadcast: Some(false),
                return_txid_only: Some(txid_only),
                randomize_outputs: Some(false),
                ..Default::default()
            }),
        };
        let made = self.wallet.create_action(args, Some(ORIGIN)).await.unwrap();
        let reference = made.signable_transaction.unwrap().reference;
        let args = SignActionArgs {
            spends: HashMap::default(),
            reference: bsv_rs::primitives::to_base64(&reference),
            options: None,
        };
        match self.wallet.sign_action(args, Some(ORIGIN)).await {
            Ok(signed) => Ok(signed.txid.unwrap().to_string()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// The word of `user`'s outgoing transaction, its txid and its bytes.
    async fn row(&self, user: i64) -> (String, String, Vec<u8>) {
        sqlx::query_as(
            "SELECT status, txid, raw_tx FROM transactions WHERE user_id = ? AND is_outgoing = 1",
        )
        .bind(user)
        .fetch_one(self.store.writer())
        .await
        .unwrap()
    }

    async fn request(&self, txid: &str) -> String {
        sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_one(self.store.writer())
            .await
            .unwrap()
    }

    /// A's outputs that are free, and those an action of A's holds.
    async fn coins(&self) -> (i64, i64) {
        sqlx::query_as(
            "SELECT COUNT(CASE WHEN spendable = 1 AND spent_by IS NULL THEN 1 END), \
             COUNT(spent_by) FROM outputs WHERE user_id = ?",
        )
        .bind(self.a)
        .fetch_one(self.store.writer())
        .await
        .unwrap()
    }

    /// B's transaction `(txid, raw_tx)` in `theirs`, if any, and its request
    /// in `word`, with a broadcaster's take on record or none.
    async fn stands(&self, (txid, raw_tx): (&str, &[u8]), theirs: &str, word: &str, taken: bool) {
        if theirs != "none" {
            sqlx::query(
                "INSERT INTO transactions (user_id, txid, raw_tx, status, reference, is_outgoing, \
                 satoshis, version, lock_time, description) \
                 VALUES (?, ?, ?, ?, 'b-made', 1, 1000, 1, 0, 'an action')",
            )
            .bind(self.b)
            .bind(txid)
            .bind(raw_tx)
            .bind(theirs)
            .execute(self.store.writer())
            .await
            .unwrap();
        }
        sqlx::query("INSERT INTO proven_tx_reqs (txid, raw_tx, status) VALUES (?, ?, ?)")
            .bind(txid)
            .bind(raw_tx)
            .bind(word)
            .execute(self.store.writer())
            .await
            .unwrap();
        if taken {
            let take = self.store.record_broadcast_seen(txid, "arc", "accepted");
            take.await.unwrap();
        }
    }
}

/// What A signs in every scene.
async fn learned(folder: &Path) -> (String, Vec<u8>) {
    let s = scene(&folder.join("learn.db")).await;
    s.signs(true).await.unwrap_err();
    let (word, txid, raw_tx) = s.row(s.a).await;
    assert_eq!((word.as_str(), s.coins().await), ("failed", (3, 0)));
    (txid, raw_tx)
}

#[tokio::test]
async fn an_action_the_wallet_cannot_post_is_ended_as_it_says() {
    let folder = tempfile::tempdir().unwrap();
    let (txid, raw_tx) = learned(folder.path()).await;
    let mut wrong = Vec::new();
    let mut n = 0;
    for word in ["unmined", "callback", "unconfirmed"] {
        for theirs in ["none", "nosend", "sending", "unproven"] {
            for taken in [false, true] {
                n += 1;
                let s = scene(&folder.path().join(format!("{n}.db"))).await;
                s.stands((&txid, &raw_tx), theirs, word, taken).await;
                let said = s.signs(true).await.unwrap_err();
                assert!(
                    said.contains("Transaction aborted and inputs released."),
                    "{said}"
                );
                let (ours, signed, _) = s.row(s.a).await;
                assert_eq!(signed, txid);
                let now = (ours.as_str(), s.coins().await);
                // Nothing else needs a request nobody took.
                let ends = !taken && theirs == "none";
                let left = if ends { "invalid" } else { word };
                let request = s.request(&txid).await;
                if now != ("failed", (3, 0)) || request != left {
                    wrong.push(format!(
                        "{word} beside {theirs}, taken {taken}: {now:?}, request {request}"
                    ));
                }
                if theirs != "none" {
                    assert_eq!(s.row(s.b).await.0, theirs);
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The same action posted by its own wallet reads as its post left it, and
/// is not given up after.
#[tokio::test]
async fn an_action_the_wallet_posted_is_not_given_up() {
    let folder = tempfile::tempdir().unwrap();
    let (txid, raw_tx) = learned(folder.path()).await;
    let s = scene(&folder.path().join("posted.db")).await;
    s.stands((&txid, &raw_tx), "sending", "unmined", true).await;
    assert_eq!(s.signs(false).await.unwrap(), txid);
    assert_eq!(s.row(s.a).await.0, "unproven");
    let reference: String =
        sqlx::query_scalar("SELECT reference FROM transactions WHERE user_id = ? AND txid = ?")
            .bind(s.a)
            .bind(&txid)
            .fetch_one(s.store.writer())
            .await
            .unwrap();
    let args = AbortActionArgs { reference };
    s.wallet.abort_action(args, Some(ORIGIN)).await.unwrap_err();
    assert_eq!(s.row(s.a).await.0, "unproven");
}
