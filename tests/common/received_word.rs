//! A payment received on a chosen word: the fixture of the tests of what a
//! received payment is taken on, and of what may be done with it. Real
//! SQLite, a mock broadcaster and a mock status source; nothing is sent.
//!
//! Each test file uses part of this module, hence `dead_code` allowed.

#![allow(dead_code)]

#[path = "internalize_payment.rs"]
mod base;

pub use base::*;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::wallet::{
    CreateActionArgs, CreateActionOptions, CreateActionOutput, InternalizeActionArgs,
    ListOutputsArgs, WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{PostBeefResult, TakenBy, TxStatusDetail};
use bsv_wallet_toolbox_rs::storage::{RequestSyncChunkArgs, SyncOffset};
use bsv_wallet_toolbox_rs::{
    AuthId, GetStatusForTxidsResult, Holding, MonitorStorage, ReceivedStanding, ReceivedState,
    ReceivedTake, ReceivedWord, StorageSqlx, Wallet, WalletOptions, WalletStorageProvider,
    WalletStorageReader, WalletStorageSync, WalletStorageWriter,
};

pub const ORIGIN: &str = "test.local";
pub const RULE: &str = "underReceivedRule";
/// What the payment is worth to the wallet.
pub const WORTH: u64 = 4_500;

pub type MockWallet = Wallet<StorageSqlx, MockWalletServices>;

/// What the broadcaster says to a post.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Post {
    /// It cannot be reached.
    Silent,
    /// Refused, and nothing kept.
    Refuses,
    /// Taken, on this word.
    Takes(TakenBy),
}

impl Post {
    /// The broadcaster's answer to a post of `txid`.
    pub fn words(self, txid: &str) -> Vec<PostBeefResult> {
        let mut word = accepted(txid);
        match self {
            Self::Silent => {
                word.status = "error".to_string();
                word.txid_results.clear();
                word.error = Some("no answer".to_string());
            }
            Self::Refuses => {
                word.status = "error".to_string();
                word.txid_results[0].status = "465".to_string();
                word.txid_results[0].holding = Holding::DoesNotHold;
            }
            Self::Takes(taken_by) => word.txid_results[0].taken_by = taken_by,
        }
        vec![word]
    }
}

/// A payment to the wallet: not mined, and the same with its proof.
#[derive(Clone)]
pub struct Payment {
    pub txid: String,
    pub unmined: InternalizeActionArgs,
    pub mined: InternalizeActionArgs,
}

impl Payment {
    pub fn to(root: &PrivateKey) -> Self {
        let sender = PrivateKey::random().public_key();
        let key = derived_key(root, &sender, "cHJlZml4", "c3VmZml4");
        let lock = LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap();
        let output = payment(&sender, "cHJlZml4", "c3VmZml4");
        let (unmined, txid) = beef_paying(lock.clone());
        let (mined, same) = proven_beef_paying(lock);
        assert_eq!(txid, same);
        Self {
            txid,
            unmined: args(unmined, output.clone()),
            mined: args(mined, output),
        }
    }
}

/// Services whose broadcaster says each of `posts` of `paid` in turn, and
/// whose status source each of `statuses`.
pub fn services(paid: &Payment, posts: &[Post], statuses: &[&str]) -> MockWalletServices {
    let posts = posts
        .iter()
        .map(|p| MockResponse::Success(p.words(&paid.txid)))
        .collect();
    let status = |status: &&str| {
        MockResponse::Success(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "a source".to_string(),
            status: "success".to_string(),
            error: None,
            results: vec![TxStatusDetail {
                txid: paid.txid.clone(),
                status: status.to_string(),
                ..Default::default()
            }],
        })
    };
    MockWalletServices::builder()
        .post_beef_response(MockResponse::Sequence(posts))
        .get_status_for_txids_response(MockResponse::Sequence(
            statuses.iter().map(status).collect(),
        ))
        .build()
}

/// A store in memory of the identity `identity`, open.
pub async fn in_memory(identity: &str) -> StorageSqlx {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("received", identity).await.unwrap();
    store.make_available().await.unwrap();
    store
}

/// A wallet and a payment to it, its broadcaster and status source as said.
pub struct World {
    pub root: PrivateKey,
    pub wallet: MockWallet,
    pub paid: Payment,
}

/// Where the payment stands, what it stands on, the wallet's balance, and
/// how many of its outputs `listOutputs` answers.
pub type Seen = (ReceivedState, ReceivedWord, u64, usize);

pub fn held(word: ReceivedWord) -> Seen {
    (ReceivedState::Held, word, 0, 0)
}

pub fn taken(word: ReceivedWord) -> Seen {
    (ReceivedState::Taken, word, WORTH, 1)
}

impl World {
    /// The broadcaster says each of `posts` in turn, the last one kept, and
    /// so the status source each of `statuses` (`known`, `mined`,
    /// `unknown`).
    pub async fn new(posts: &[Post], statuses: &[&str]) -> Self {
        Self::asking(posts, statuses, ReceivedTake::Node).await
    }

    /// [`Self::new`], the host naming the least word it takes a payment on.
    pub async fn asking(posts: &[Post], statuses: &[&str], least: ReceivedTake) -> Self {
        let root = PrivateKey::random();
        let paid = Payment::to(&root);
        let store = in_memory(&root.public_key().to_hex()).await;
        Self::over(store, root, paid, posts, statuses, least).await
    }

    /// The wallet and the payment of `from` over another store, which a sync
    /// brought what the store of `from` holds.
    pub async fn synced(from: &Self, posts: &[Post], statuses: &[&str]) -> Self {
        let (root, paid) = (from.root.clone(), from.paid.clone());
        let least = ReceivedTake::Node;
        let store = in_memory(&"2".repeat(64)).await;
        let to = Self::over(store, root, paid, posts, statuses, least).await;
        to.brought_by_a_sync(from).await;
        to
    }

    /// A sync brings this store what the store of `from` holds.
    pub async fn brought_by_a_sync(&self, from: &Self) {
        let names = "provenTx outputBasket outputTag txLabel transaction output txLabelMap \
                     outputTagMap certificate certificateField commission provenTxReq";
        let args = RequestSyncChunkArgs {
            from_storage_identity_key: from.store().storage_identity_key().to_string(),
            to_storage_identity_key: self.store().storage_identity_key().to_string(),
            identity_key: from.root.public_key().to_hex(),
            since: None,
            max_rough_size: 10_000_000,
            max_items: 1_000,
            offsets: names
                .split_whitespace()
                .map(|name| SyncOffset {
                    name: name.into(),
                    offset: 0,
                })
                .collect(),
        };
        let chunk = from.store().get_sync_chunk(args.clone()).await.unwrap();
        self.store().process_sync_chunk(args, chunk).await.unwrap();
    }

    /// The payment `paid` to `root`'s wallet over `store`, which is open.
    pub async fn over(
        store: StorageSqlx,
        root: PrivateKey,
        paid: Payment,
        posts: &[Post],
        statuses: &[&str],
        least: ReceivedTake,
    ) -> Self {
        let services = services(&paid, posts, statuses);
        store
            .set_max_acceptable_proof_height(u32::MAX)
            .await
            .unwrap();
        let options = WalletOptions {
            received_take: Some(least),
            ..Default::default()
        };
        let wallet = Wallet::with_options(Some(root.clone()), store, services, options)
            .await
            .unwrap();
        Self { root, wallet, paid }
    }

    pub fn store(&self) -> &StorageSqlx {
        self.wallet.storage()
    }

    /// The payment presented, without its proof: `accepted` or `held`.
    pub async fn presented(&self) -> &'static str {
        let args = self.paid.unmined.clone();
        let answer = self.wallet.internalize_action(args, Some(ORIGIN)).await;
        answer_word(answer, "the payment")
    }

    /// The payment presented with its proof.
    pub async fn presented_mined(&self) -> &'static str {
        let args = self.paid.mined.clone();
        let answer = self.wallet.internalize_action(args, Some(ORIGIN)).await;
        answer_word(answer, "the proven payment")
    }

    pub fn posts(&self) -> usize {
        self.wallet.services().call_count("post_beef")
    }

    /// How many times the status source was read.
    pub fn reads(&self) -> usize {
        self.wallet.services().call_count("get_status_for_txids")
    }

    pub async fn auth(&self) -> AuthId {
        let identity = self.root.public_key().to_hex();
        let (user, _) = self.store().find_or_insert_user(&identity).await.unwrap();
        AuthId::with_user_id(&identity, user.user_id)
    }

    pub async fn standing(&self) -> ReceivedStanding {
        let auth = self.auth().await;
        let read = self.store().received_standing(&auth, &self.paid.txid).await;
        read.unwrap().expect("the payment")
    }

    pub async fn seen(&self) -> Seen {
        let standing = self.standing().await;
        let balance = self.wallet.balance().await.unwrap().total;
        let listed = ListOutputsArgs {
            basket: "default".to_string(),
            tags: None,
            tag_query_mode: None,
            include: None,
            include_custom_instructions: None,
            include_tags: None,
            include_labels: None,
            limit: None,
            offset: None,
            seek_permission: None,
        };
        let listed = self.wallet.list_outputs(listed, Some(ORIGIN)).await;
        let listed = listed.unwrap().outputs.len();
        (standing.state, standing.word, balance, listed)
    }

    /// Statuses of the payment's row and of its request.
    pub async fn words(&self) -> (String, String) {
        let row = "SELECT status FROM transactions WHERE txid = ?";
        let request = "SELECT status FROM proven_tx_reqs WHERE txid = ?";
        let read = |sql: &'static str| {
            sqlx::query_scalar(sql)
                .bind(self.paid.txid.clone())
                .fetch_one(self.store().pool())
        };
        (read(row).await.unwrap(), read(request).await.unwrap())
    }

    /// `minutes` pass for the payment's request: the times it keeps are that
    /// much older.
    pub async fn after(&self, minutes: i64) {
        let history: String =
            sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
                .bind(&self.paid.txid)
                .fetch_one(self.store().pool())
                .await
                .unwrap();
        let mut history: serde_json::Value = serde_json::from_str(&history).unwrap();
        fn older(value: &mut serde_json::Value, by: chrono::Duration) {
            match value {
                serde_json::Value::String(s) => {
                    if let Ok(at) = chrono::DateTime::parse_from_rfc3339(s) {
                        *s = (at - by).to_rfc3339();
                    }
                }
                serde_json::Value::Array(a) => a.iter_mut().for_each(|v| older(v, by)),
                serde_json::Value::Object(o) => o.values_mut().for_each(|v| older(v, by)),
                _ => {}
            }
        }
        let by = chrono::Duration::minutes(minutes);
        older(&mut history, by);
        sqlx::query("UPDATE proven_tx_reqs SET history = ?, updated_at = ? WHERE txid = ?")
            .bind(history.to_string())
            .bind(chrono::Utc::now() - by)
            .bind(&self.paid.txid)
            .execute(self.store().writer())
            .await
            .unwrap();
    }

    /// One pass of the monitor's send-waiting task.
    pub async fn pass(&self) {
        self.store()
            .send_waiting_transactions(std::time::Duration::ZERO)
            .await
            .unwrap();
    }
}

/// An action of `satoshis` to a stranger, kept by its caller (`noSend`),
/// under `labels`.
pub fn paying_out(satoshis: u64, labels: &[&str]) -> CreateActionArgs {
    CreateActionArgs {
        description: "a payment out".to_string(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![CreateActionOutput {
            locking_script: other_lock().to_binary(),
            satoshis,
            output_description: "a payment".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: Some(labels.iter().map(|l| l.to_string()).collect()),
        options: Some(CreateActionOptions {
            no_send: Some(true),
            sign_and_process: Some(true),
            ..Default::default()
        }),
    }
}
