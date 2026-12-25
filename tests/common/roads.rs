//! The roads to a store: the store itself, a `WalletStorageManager` over it,
//! and a `StorageClient` of a server that answers for its connection's user.
#![allow(dead_code)]

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::ProtoWallet;
use bsv_wallet_toolbox_rs::storage::client::StorageClient;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{Error, StorageSqlx, WalletStorageManager};

use crate::one_wallet::*;

/// The storage one road gives A, the pair to call it with, and the
/// server behind it.
pub struct Road {
    pub storage: Arc<dyn WalletStorageProvider>,
    pub auth: AuthId,
    _server: Option<mockito::ServerGuard>,
}

pub async fn road(f: &Fixture, name: &str) -> Road {
    let (storage, auth, _server): (Arc<dyn WalletStorageProvider>, _, _) = match name {
        "store" => (Arc::new(f.store.clone()), f.auth_a(), None),
        "manager" => {
            let store = Arc::new(f.store.clone());
            let manager = WalletStorageManager::new(key("aa"), Some(store), None);
            manager.make_available().await.unwrap();
            let auth = manager.get_auth(false).await.unwrap();
            (Arc::new(manager), auth, None)
        }
        _ => {
            let (store, auth) = (f.store.clone(), f.auth_a());
            let server = tokio::task::spawn_blocking(move || serve(store, auth));
            let server = server.await.unwrap();
            let wallet = ProtoWallet::new(Some(PrivateKey::random()));
            let client = StorageClient::new_unauthenticated(wallet, server.url());
            (Arc::new(client), f.auth_a(), Some(server))
        }
    };
    Road {
        storage,
        auth,
        _server,
    }
}

/// A storage server of one connection: every call's caller is `auth`,
/// whatever the parameters name. Calls run on the test's runtime: a store's
/// connection handed back on one that ends with the call is closed, and an
/// in-memory store with it.
pub fn serve(store: StorageSqlx, auth: AuthId) -> mockito::ServerGuard {
    let runtime = tokio::runtime::Handle::current();
    let mut server = mockito::Server::new();
    server
        .mock("POST", "/")
        .with_body_from_request(move |request| {
            let body: serde_json::Value = serde_json::from_slice(request.body().unwrap()).unwrap();
            let (store, auth, id) = (store.clone(), auth.clone(), body["id"].clone());
            let runtime = runtime.clone();
            let answer = std::thread::spawn(move || runtime.block_on(answer(store, auth, body)));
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
    /// The parameter at `at`; a `partial` lies flat here.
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
            serde_json::to_value(store.find_proven_tx_reqs(param(&body, 0)).await?)
        }
        "makeAvailable" => serde_json::to_value(store.make_available().await?),
        "findOrInsertUser" => {
            let identity_key: String = param(&body, 0);
            let (user, is_new) = store.find_or_insert_user(&identity_key).await?;
            Ok(serde_json::json!({"user": user, "isNew": is_new}))
        }
        "getSyncChunk" => serde_json::to_value(store.get_sync_chunk(param(&body, 0)).await?),
        "processSyncChunk" => {
            let (args, chunk) = (param(&body, 0), param(&body, 1));
            serde_json::to_value(store.process_sync_chunk(args, chunk).await?)
        }
        other => panic!("{other} is not served here"),
    };
    Ok(result.unwrap())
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
