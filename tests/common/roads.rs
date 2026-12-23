//! The three roads to a two-user store: the store itself, a
//! `WalletStorageManager` over it, and a `StorageClient` of a server that
//! answers for its connection's user. And what the tests over them build:
//! transactions anyone may spend, BEEFs, receipts and actions.
#![allow(dead_code)]

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Beef, MockChainTracker};
use bsv_rs::wallet::{
    BasketInsertion, CreateActionInput, InternalizeActionArgs, InternalizeOutput, Outpoint,
    ProtoWallet,
};
use bsv_wallet_toolbox_rs::storage::client::StorageClient;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{Error, StorageSqlx, WalletStorageManager};

use crate::two_users::*;

pub const ROADS: [&str; 3] = ["store", "manager", "client"];
/// The height every proof of these tests is under.
pub const TIP: u32 = 900_100;

/// The storage one road gives a user, the pair to call it with, and the
/// server behind it.
pub struct Road {
    pub storage: Arc<dyn WalletStorageProvider>,
    pub auth: AuthId,
    _server: Option<mockito::ServerGuard>,
}

pub async fn road(f: &Fixture, name: &str) -> Road {
    road_of(f, name, f.auth_a()).await
}

/// The road of the user `auth` names.
pub async fn road_of(f: &Fixture, name: &str, auth: AuthId) -> Road {
    let (storage, auth, _server): (Arc<dyn WalletStorageProvider>, _, _) = match name {
        "store" => (Arc::new(f.store.clone()), auth, None),
        "manager" => {
            let store = Arc::new(f.store.clone());
            let manager = WalletStorageManager::new(auth.identity_key, Some(store), None);
            manager.make_available().await.unwrap();
            let auth = manager.get_auth(false).await.unwrap();
            (Arc::new(manager), auth, None)
        }
        _ => {
            let (store, caller) = (f.store.clone(), auth.clone());
            let server = tokio::task::spawn_blocking(move || serve(store, caller));
            let server = server.await.unwrap();
            let wallet = ProtoWallet::new(Some(PrivateKey::random()));
            let client = StorageClient::new_unauthenticated(wallet, server.url());
            (Arc::new(client), auth, Some(server))
        }
    };
    Road {
        storage,
        auth,
        _server,
    }
}

/// A storage server of one connection: every call's caller is `auth`,
/// whatever the parameters name.
pub fn serve(store: StorageSqlx, auth: AuthId) -> mockito::ServerGuard {
    let mut server = mockito::Server::new();
    server
        .mock("POST", "/")
        .with_body_from_request(move |request| {
            let body: serde_json::Value = serde_json::from_slice(request.body().unwrap()).unwrap();
            let (store, auth, id) = (store.clone(), auth.clone(), body["id"].clone());
            let answer = std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                runtime.block_on(answer(store, auth, body))
            });
            let mut body = serde_json::json!({"jsonrpc": "2.0", "id": id});
            match answer.join().unwrap() {
                Ok(result) => body["result"] = result,
                Err(e) => {
                    body["error"] = serde_json::json!({"code": -32000, "message": e.to_string()});
                }
            }
            serde_json::to_vec(&body).unwrap()
        })
        .expect_at_least(0)
        .create();
    server
}

pub async fn answer(
    store: StorageSqlx,
    auth: AuthId,
    body: serde_json::Value,
) -> Result<serde_json::Value, Error> {
    /// The parameter at `at`; the reference's `partial` lies flat here.
    fn param<T: serde::de::DeserializeOwned>(body: &serde_json::Value, at: usize) -> T {
        let mut value = body["params"][at].clone();
        if let Some(object) = value.as_object_mut() {
            if let Some(serde_json::Value::Object(partial)) = object.remove("partial") {
                object.extend(partial);
            }
        }
        serde_json::from_value(value).unwrap()
    }
    let auth = &auth;
    let result = match body["method"].as_str().unwrap() {
        "abortAction" => serde_json::to_value(store.abort_action(auth, param(&body, 1)).await?),
        "processAction" => serde_json::to_value(store.process_action(auth, param(&body, 1)).await?),
        "internalizeAction" => {
            serde_json::to_value(store.internalize_action(auth, param(&body, 1)).await?)
        }
        "findProvenTxReqs" => {
            serde_json::to_value(store.find_proven_tx_reqs(auth, param(&body, 0)).await?)
        }
        "processSyncChunk" => {
            let args: RequestSyncChunkArgs = param(&body, 0);
            assert_eq!(args.identity_key, auth.identity_key);
            // The wire's name of an input BEEF, read as a server reads it.
            let chunk = body["params"][1].to_string();
            let chunk = chunk.replace("\"inputBEEF\"", "\"inputBeef\"");
            let chunk = serde_json::from_str(&chunk).unwrap();
            serde_json::to_value(store.process_sync_chunk(args, chunk).await?)
        }
        other => panic!("{other} is not served here"),
    };
    Ok(result.unwrap())
}

impl Fixture {
    pub async fn with_tracker() -> Self {
        let f = Self::new().await;
        let tracker = Arc::new(MockChainTracker::always_valid(TIP));
        f.store.set_chain_tracker(tracker).await;
        f
    }

    /// A user's row of the coin `txid:vout`: may it be spent, by what is it.
    pub async fn coin(&self, user: i64, txid: &str, vout: u32) -> (bool, Option<i64>) {
        ::sqlx::query_as(
            "SELECT spendable, spent_by FROM outputs WHERE user_id = ? AND txid = ? AND vout = ?",
        )
        .bind(user)
        .bind(txid)
        .bind(vout)
        .fetch_one(self.store.writer())
        .await
        .unwrap()
    }

    /// The amount recorded for a transaction.
    pub async fn amount(&self, transaction_id: i64) -> i64 {
        ::sqlx::query_scalar("SELECT satoshis FROM transactions WHERE transaction_id = ?")
            .bind(transaction_id)
            .fetch_one(self.store.writer())
            .await
            .unwrap()
    }
}

/// A transaction anyone may spend (`OP_NOP`), its outputs of `sats`.
pub fn open(source: &str, sats: &[u64]) -> Tx {
    let outputs: Vec<_> = sats.iter().map(|sats| (*sats, vec![0x61])).collect();
    signed(&[(source.to_string(), 0)], &outputs, 0x51)
}

/// `parents` (each with the height of its proof) and `t`.
pub fn beef(parents: &[(&Tx, Option<u32>)], t: Option<&Tx>) -> Beef {
    let mut beef = Beef::new();
    for (parent, height) in parents {
        let at = height.map(|height| beef.merge_bump(bump(&parent.0, height)));
        beef.merge_raw_tx(parent.1.clone(), at).unwrap();
    }
    if let Some(t) = t {
        beef.merge_raw_tx(t.1.clone(), None).unwrap();
    }
    beef
}

/// The receipt of output `vout` of `subject`, carried by `beef`.
pub fn receipt(mut beef: Beef, subject: &str, vout: u32) -> InternalizeActionArgs {
    let subject = bsv_rs::Txid::from_hex(subject).unwrap();
    InternalizeActionArgs {
        tx: beef.to_binary_atomic(subject).unwrap(),
        outputs: vec![InternalizeOutput {
            output_index: vout,
            protocol: "basket insertion".into(),
            payment_remittance: None,
            insertion_remittance: Some(BasketInsertion {
                basket: "a-basket".into(),
                custom_instructions: None,
                tags: None,
            }),
        }],
        description: "a receipt".into(),
        labels: None,
        seek_permission: None,
    }
}

/// A's action that names output 0 of `coin`, and a transaction of it that
/// spends the outputs `spends` of `coin` beside the coins A's store gave.
pub async fn action_naming(
    f: &Fixture,
    coin: &Tx,
    mut named: Beef,
    spends: &[u32],
) -> (StorageCreateActionResult, Tx, i64) {
    let input = CreateActionInput {
        outpoint: Outpoint::from_string(&format!("{}.0", coin.0)).unwrap(),
        input_description: "an input".into(),
        unlocking_script: None,
        unlocking_script_length: Some(1),
        sequence_number: None,
    };
    let args = create(Some(vec![input]), Some(named.to_binary().unwrap()), None);
    let made = f.store.create_action(&f.auth_a(), args).await.unwrap();
    let mut inputs: Vec<_> = spends.iter().map(|vout| (coin.0.clone(), *vout)).collect();
    let given = made.inputs.iter().filter(|i| i.source_txid != coin.0);
    inputs.extend(given.map(|i| (i.source_txid.clone(), i.source_vout)));
    let mut outputs: Vec<_> = made.outputs.iter().collect();
    outputs.sort_by_key(|o| o.vout);
    let outputs: Vec<_> = outputs
        .iter()
        .map(|o| match o.locking_script.as_str() {
            "" => (o.satoshis, hex::decode(LOCK).unwrap()),
            script => (o.satoshis, hex::decode(script).unwrap()),
        })
        .collect();
    let id = ::sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE reference = ?")
        .bind(&made.reference)
        .fetch_one(f.store.writer())
        .await
        .unwrap();
    (made, signed(&inputs, &outputs, 0x51), id)
}

/// The arguments that hand `t` in as the action's, `noSend`.
pub fn sign(made: &StorageCreateActionResult, t: &Tx) -> StorageProcessActionArgs {
    StorageProcessActionArgs {
        is_new_tx: true,
        is_send_with: false,
        is_no_send: true,
        is_delayed: false,
        reference: Some(made.reference.clone()),
        txid: Some(t.0.clone()),
        raw_tx: Some(t.1.clone()),
        send_with: vec![],
    }
}
