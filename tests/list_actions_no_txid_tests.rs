//! A transaction that has no txid yet, as an unsigned action has none, over
//! the storage client: whether its txid comes as this crate's store writes it,
//! empty, null or absent, the client answers what the store itself answers. Of
//! a transaction's own row an empty txid stays an empty text, and a sync stores it.
#![cfg(all(feature = "sqlite", feature = "remote"))]

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::{ActionStatus, ListActionsArgs, ListActionsResult, ProtoWallet};
use bsv_wallet_toolbox_rs::storage::client::StorageClient;
use bsv_wallet_toolbox_rs::storage::{
    FindOutputsArgs, RequestSyncChunkArgs, SyncChunk, SyncOffset,
};
use bsv_wallet_toolbox_rs::{
    AuthId, StorageSqlx, WalletStorageReader, WalletStorageSync, WalletStorageWriter,
};
use serde_json::{json, Value};

/// Three actions: one that is completed, between two that are unsigned. Every
/// one is labelled `all`, the unsigned ones `draft` too, and each has made an
/// output.
const SEED: &str = "
INSERT INTO transactions (transaction_id, user_id, status, reference, is_outgoing, satoshis,
  description, txid, updated_at)
VALUES (1, 1, 'unsigned', 'ref-1', 1, -100, 'first draft', NULL, '2026-01-01T00:00:01+00:00'),
       (2, 1, 'completed', 'ref-2', 1, -200, 'completed', printf('%.64d', 7), '2026-01-01T00:00:02+00:00'),
       (3, 1, 'unsigned', 'ref-3', 1, -300, 'second draft', NULL, '2026-01-01T00:00:03+00:00');
INSERT INTO outputs (output_id, user_id, transaction_id, spendable, vout, satoshis, provided_by,
  purpose, type, output_description, locking_script, txid, updated_at)
SELECT transaction_id, 1, transaction_id, 0, 0, 10 * transaction_id, 'you', '', 'custom',
  'an output', x'51', txid, updated_at FROM transactions;
INSERT INTO tx_labels (tx_label_id, user_id, label) VALUES (1, 1, 'all'), (2, 1, 'draft');
INSERT INTO tx_labels_map (tx_label_id, transaction_id)
VALUES (1, 1), (1, 2), (1, 3), (2, 1), (2, 3);
";

/// How a server writes the txid of a transaction that has none.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Form {
    /// As this crate's store does.
    Own,
    Empty,
    Null,
    Absent,
    /// A text that is no txid.
    Not(&'static str),
}
use Form::{Absent, Empty, Null, Own};

impl Form {
    fn plant(self, row: &mut Value) {
        let row = row.as_object_mut().unwrap();
        match self {
            Own => return,
            Empty => row.insert("txid".into(), json!("")),
            Null => row.insert("txid".into(), Value::Null),
            Absent => row.remove("txid"),
            Form::Not(text) => row.insert("txid".into(), json!(text)),
        };
    }
}

/// The rows of an answer that name no txid, written in `form`.
fn planted(mut answer: Value, form: Form) -> Value {
    let zeros = json!("0".repeat(64));
    let named = |row: &Value| !row["txid"].is_null() && row["txid"] != "" && row["txid"] != zeros;
    let rows = |answer: &mut Value| {
        for row in answer.as_array_mut().into_iter().flatten() {
            if !named(row) {
                form.plant(row);
            }
        }
    };
    if answer.is_array() {
        rows(&mut answer);
    } else {
        for group in ["actions", "transactions", "outputs"] {
            if let Some(group) = answer.get_mut(group) {
                rows(group);
            }
        }
    }
    answer
}

struct Scene {
    store: StorageSqlx,
    auth: AuthId,
}

impl Scene {
    async fn new() -> Self {
        let store = StorageSqlx::in_memory().await.unwrap();
        let identity = "02".repeat(33);
        store.migrate("no txid", &identity).await.unwrap();
        store.make_available().await.unwrap();
        let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
        assert_eq!(user.user_id, 1, "the seed's user");
        sqlx::raw_sql(SEED).execute(store.writer()).await.unwrap();
        let auth = AuthId::with_user_id(identity, user.user_id);
        Self { store, auth }
    }

    /// A client of a server over the store, whose answers are written in
    /// `form`.
    async fn client(&self, form: Form) -> (mockito::ServerGuard, StorageClient<ProtoWallet>) {
        let (store, auth) = (self.store.clone(), self.auth.clone());
        let runtime = tokio::runtime::Handle::current();
        let mut server = mockito::Server::new_async().await;
        server
            .mock("POST", "/")
            .with_body_from_request(move |request| {
                let body: Value = serde_json::from_slice(request.body().unwrap()).unwrap();
                let id = body["id"].clone();
                let call = answer(store.clone(), auth.clone(), body);
                let runtime = runtime.clone();
                let result = std::thread::spawn(move || runtime.block_on(call));
                let result = planted(result.join().unwrap(), form);
                let answer = json!({"jsonrpc": "2.0", "id": id, "result": result});
                serde_json::to_vec(&answer).unwrap()
            })
            .create_async()
            .await;
        let wallet = ProtoWallet::new(Some(PrivateKey::from_bytes(&[7; 32]).unwrap()));
        let client = StorageClient::new_unauthenticated(wallet, server.url());
        (server, client)
    }

    fn sync_args(&self) -> RequestSyncChunkArgs {
        RequestSyncChunkArgs {
            from_storage_identity_key: self.auth.identity_key.clone(),
            to_storage_identity_key: "03".repeat(33),
            identity_key: self.auth.identity_key.clone(),
            since: None,
            max_rough_size: 1_000_000,
            max_items: 100,
            offsets: ["transaction", "output"]
                .map(|name| SyncOffset {
                    name: name.into(),
                    offset: 0,
                })
                .to_vec(),
        }
    }
}

async fn answer(store: StorageSqlx, auth: AuthId, body: Value) -> Value {
    let params = &body["params"];
    let args = params[1].clone();
    let answer = match body["method"].as_str().unwrap() {
        "listActions" => {
            let args = serde_json::from_value(args).unwrap();
            serde_json::to_value(store.list_actions(&auth, args).await.unwrap())
        }
        "findOutputsAuth" => {
            let args = FindOutputsArgs::default();
            serde_json::to_value(store.find_outputs(&auth, args).await.unwrap())
        }
        "getSyncChunk" => {
            let args = serde_json::from_value(params[0].clone()).unwrap();
            serde_json::to_value(store.get_sync_chunk(args).await.unwrap())
        }
        other => panic!("{other} is not served here"),
    };
    answer.unwrap()
}

/// Every detail of the actions under `labels`, or of all of them.
fn listing(labels: &[&str]) -> ListActionsArgs {
    serde_json::from_value(json!({"labels": labels, "includeLabels": true,
        "includeInputs": true, "includeOutputs": true, "includeOutputLockingScripts": true}))
    .unwrap()
}

fn text(answer: &impl serde::Serialize) -> Value {
    serde_json::to_value(answer).unwrap()
}

/// What differs from `local`, for the one report of a test.
fn differs<T: serde::Serialize, E: std::fmt::Display>(
    case: String,
    local: &T,
    far: Result<T, E>,
) -> Option<String> {
    match far {
        Ok(far) if text(&far) == text(local) => None,
        Ok(far) => Some(format!("{case}: {}", text(&far))),
        Err(error) => Some(format!("{case}: {error}")),
    }
}

fn txids(listed: &ListActionsResult) -> Vec<String> {
    let of = listed.actions.iter().map(|action| action.txid.to_string());
    of.collect()
}

#[tokio::test]
async fn a_list_of_actions_is_the_stores_own_in_each_form_of_a_txid_not_there() {
    let scene = Scene::new().await;
    let (none, named) = ("0".repeat(64), format!("{:064}", 7));
    let mut wrong = Vec::new();
    for (labels, listed) in [
        (&[][..], vec![&none, &named, &none]),
        (&["all"], vec![&none, &named, &none]),
        (&["draft"], vec![&none, &none]),
    ] {
        // The store's own list: 64 zeros where an action has no txid.
        let local = scene.store.list_actions(&scene.auth, listing(labels));
        let local = local.await.unwrap();
        assert_eq!(txids(&local).iter().collect::<Vec<_>>(), listed);
        assert_eq!(local.total_actions as usize, listed.len());
        for action in &local.actions {
            let unsigned = action.status == ActionStatus::Unsigned;
            let zeros = action.txid.to_display_bytes() == [0; 32];
            assert_eq!(unsigned, zeros);
        }
        for form in [Own, Empty, Null, Absent] {
            let (_server, client) = scene.client(form).await;
            let far = client.list_actions(&scene.auth, listing(labels)).await;
            wrong.extend(differs(format!("{labels:?} {form:?}"), &local, far));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn a_text_that_is_no_txid_is_refused() {
    let scene = Scene::new().await;
    for (text, said) in [
        ("ab", "expected 32 bytes for txid, got 1"),
        ("no txid", "Odd number of digits"),
        (" ", "Odd number of digits"),
    ] {
        let (_server, client) = scene.client(Form::Not(text)).await;
        let far = client.list_actions(&scene.auth, listing(&[])).await;
        let error = far.unwrap_err().to_string();
        assert!(error.contains(said), "{text:?}: {error}");
    }
}

#[tokio::test]
async fn the_rows_of_outputs_are_the_stores_own_in_each_form() {
    let scene = Scene::new().await;
    let args = FindOutputsArgs::default();
    let local = scene.store.find_outputs(&scene.auth, args.clone()).await;
    let local = local.unwrap();
    let named = format!("{:064}", 7);
    let txids: Vec<&str> = local.iter().map(|output| output.txid.as_str()).collect();
    assert_eq!(txids, ["", &named, ""]);
    let mut wrong = Vec::new();
    for form in [Own, Empty, Null, Absent] {
        let (_server, client) = scene.client(form).await;
        let far = client.find_outputs(&scene.auth, args.clone()).await;
        wrong.extend(differs(format!("{form:?}"), &local, far));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn a_sync_chunk_is_the_stores_own_but_for_a_transactions_empty_txid() {
    let scene = Scene::new().await;
    let mut local = scene.store.get_sync_chunk(scene.sync_args()).await.unwrap();
    let of = |chunk: &SyncChunk| {
        let actions = chunk.transactions.iter().flatten();
        let outputs = chunk.outputs.iter().flatten();
        let actions: Vec<_> = actions.map(|action| action.txid.clone()).collect();
        let outputs: Vec<_> = outputs.map(|output| output.txid.clone()).collect();
        (actions, outputs)
    };
    let named = format!("{:064}", 7);
    let (actions, outputs) = of(&local);
    assert_eq!(actions, [None, Some(named.clone()), None]);
    assert_eq!(outputs, [String::new(), named, String::new()]);
    let mut wrong = Vec::new();
    for form in [Own, Null, Absent, Empty] {
        if form == Empty {
            // A transaction's empty txid stays the empty text it is.
            for action in local.transactions.iter_mut().flatten() {
                action.txid.get_or_insert_default();
            }
        }
        let (_server, client) = scene.client(form).await;
        let far = client.get_sync_chunk(scene.sync_args()).await;
        wrong.extend(differs(format!("{form:?}"), &local, far));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn a_synced_transaction_whose_txid_is_empty_is_stored_with_the_empty_text() {
    let scene = Scene::new().await;
    let (_server, client) = scene.client(Empty).await;
    let chunk = client.get_sync_chunk(scene.sync_args()).await.unwrap();

    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("synced", &"03".repeat(33)).await.unwrap();
    store.make_available().await.unwrap();
    let identity = &scene.auth.identity_key;
    store.find_or_insert_user(identity).await.unwrap();
    let synced = store.process_sync_chunk(scene.sync_args(), chunk).await;
    synced.unwrap();

    let held: Vec<(String, Option<String>)> =
        sqlx::query_as("SELECT reference, txid FROM transactions ORDER BY reference")
            .fetch_all(store.pool())
            .await
            .unwrap();
    let row = |reference: &str, txid: &str| (reference.to_string(), Some(txid.to_string()));
    let named = format!("{:064}", 7);
    assert_eq!(
        held,
        [row("ref-1", ""), row("ref-2", &named), row("ref-3", "")]
    );
}
