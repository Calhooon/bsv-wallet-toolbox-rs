//! An outpoint that crosses the storage wire names the same coin on both
//! sides (#318): `StorageClient` against a loopback server that reads its
//! requests with this crate's own reader and holds a real store.
#![cfg(all(feature = "sqlite", feature = "remote"))]

use std::sync::{Arc, Mutex};

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{
    CreateActionArgs, CreateActionInput, CreateActionOptions, CreateActionOutput, Outpoint,
    ProtoWallet,
};
use bsv_wallet_toolbox_rs::storage::client::{read_create_action_args, StorageClient};
use bsv_wallet_toolbox_rs::{AuthId, StorageSqlx, WalletStorageWriter};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Enough that the named coin alone funds the action, change outputs included.
const COIN_SATS: u64 = 100_000;
/// The last output of each parent: past what 16 bits hold.
const LARGE_VOUT: u32 = 70_000;
const VOUTS: [u32; 3] = [0, 1, LARGE_VOUT];

struct Server {
    store: StorageSqlx,
    /// The arguments of each `createAction` as the server read them.
    read: Mutex<Vec<CreateActionArgs>>,
}

impl Server {
    async fn create_action(&self, params: &[Value]) -> Value {
        let auth: AuthId = serde_json::from_value(params[0].clone()).unwrap();
        let made = match read_create_action_args(params[1].clone()) {
            Ok(args) => {
                self.read.lock().unwrap().push(args.clone());
                self.store.create_action(&auth, args).await
            }
            Err(refusal) => Err(refusal),
        };
        match made {
            Ok(made) => json!({ "result": made }),
            Err(error) => json!({"error": {"isError": true,
                "name": "WERR_INVALID_PARAMETER", "message": error.to_string()}}),
        }
    }

    async fn serve(self: Arc<Self>, mut stream: TcpStream) {
        let (mut bytes, mut part) = (Vec::new(), vec![0; 1 << 16]);
        let request: Value = loop {
            let read = stream.read(&mut part).await.unwrap();
            assert!(read > 0, "a request cut short");
            bytes.extend_from_slice(&part[..read]);
            let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") else {
                continue;
            };
            let head = String::from_utf8_lossy(&bytes[..end]).to_lowercase();
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .map_or(0, |length| length.parse().unwrap());
            if bytes.len() >= end + 4 + length {
                break serde_json::from_slice(&bytes[end + 4..]).unwrap();
            }
        };
        assert_eq!(request["method"], "createAction");
        let mut answer = self
            .create_action(request["params"].as_array().unwrap())
            .await;
        answer["jsonrpc"] = json!("2.0");
        answer["id"] = request["id"].clone();
        let body = serde_json::to_vec(&answer).unwrap();
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(&body).await.unwrap();
    }
}

/// A store that holds the same three vouts of two proven transactions, so an
/// outpoint read with another txid or another vout names another coin of it.
struct Scene {
    server: Arc<Server>,
    client: StorageClient<ProtoWallet>,
    auth: AuthId,
    /// The coins at `VOUTS` are the caller's own, in a basket of its own.
    named: String,
    /// The coins at `VOUTS` are the wallet's change.
    change: String,
}

/// A proven transaction of `LARGE_VOUT + 1` outputs, its coins at `VOUTS`
/// written into the store; its txid.
async fn seed(store: &StorageSqlx, user: i64, height: u32, change: bool) -> String {
    let mut parent = Transaction::new();
    let mut input = TransactionInput::new(
        bsv_rs::Txid::from_hex(&"00".repeat(32)).unwrap(),
        0xffff_ffff,
    );
    input.unlocking_script =
        Some(UnlockingScript::from_binary(&[&[4], &height.to_le_bytes()[..]].concat()).unwrap());
    parent.inputs_mut().push(input);
    for _ in 0..=LARGE_VOUT {
        parent.outputs_mut().push(TransactionOutput {
            satoshis: Some(COIN_SATS),
            locking_script: LockingScript::from_hex("51").unwrap(),
            change: false,
        });
    }
    let txid = parent.id();
    let raw = parent.to_binary();
    let bump = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&txid).unwrap(), height);
    let now = chrono::Utc::now();
    let proof = sqlx::query("INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx, created_at, updated_at) VALUES (?, ?, 0, ?, ?, ?, ?, ?, ?)")
        .bind(&txid).bind(height).bind("aa".repeat(32)).bind(&txid)
        .bind(bump.to_binary().unwrap()).bind(&raw).bind(now).bind(now)
        .execute(store.writer()).await.unwrap().last_insert_rowid();
    let transaction = sqlx::query("INSERT INTO transactions (user_id, proven_tx_id, status, reference, is_outgoing, satoshis, version, lock_time, description, txid, raw_tx, created_at, updated_at) VALUES (?, ?, 'completed', ?, 0, 0, 1, 0, 'seeded parent', ?, ?, ?, ?)")
        .bind(user).bind(proof).bind(&txid[..16]).bind(&txid).bind(&raw).bind(now).bind(now)
        .execute(store.writer()).await.unwrap().last_insert_rowid();
    let basket = store.find_or_create_default_basket(user).await.unwrap();
    for vout in VOUTS {
        sqlx::query("INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, locking_script, txid, type, spendable, change, derivation_prefix, derivation_suffix, provided_by, purpose, output_description, created_at, updated_at) VALUES (?, ?, ?, ?, ?, x'51', ?, ?, 1, ?, 'cA==', 'cw==', ?, ?, 'seeded coin', ?, ?)")
            .bind(user).bind(transaction).bind(change.then_some(basket.basket_id)).bind(vout)
            .bind(COIN_SATS as i64).bind(&txid)
            .bind(if change { "P2PKH" } else { "custom" }).bind(change)
            .bind(if change { "storage" } else { "you" })
            .bind(if change { "change" } else { "" }).bind(now).bind(now)
            .execute(store.writer()).await.unwrap();
    }
    txid
}

async fn scene() -> Scene {
    let root = PrivateKey::from_bytes(&[7; 32]).unwrap();
    let identity = root.public_key().to_hex();
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("wire coins", &"11".repeat(32)).await.unwrap();
    store.make_available().await.unwrap();
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    let named = seed(&store, user.user_id, 100_000, false).await;
    let change = seed(&store, user.user_id, 100_001, true).await;
    let server = Arc::new(Server {
        store,
        read: Mutex::default(),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let serving = Arc::clone(&server);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(Arc::clone(&serving).serve(stream));
        }
    });
    Scene {
        server,
        client: StorageClient::new_unauthenticated(ProtoWallet::new(Some(root)), url),
        auth: AuthId::with_user_id(&identity, user.user_id),
        named,
        change,
    }
}

impl Scene {
    /// The coins of the two parents an action spends, by txid and vout.
    async fn spent(&self) -> Vec<(String, u32)> {
        sqlx::query_as("SELECT txid, vout FROM outputs WHERE output_description = 'seeded coin' AND (spendable = 0 OR spent_by IS NOT NULL)")
            .fetch_all(self.server.store.pool())
            .await
            .unwrap()
    }
}

fn outpoint(txid: &str, vout: u32) -> Outpoint {
    Outpoint::from_string(&format!("{txid}.{vout}")).unwrap()
}

/// An action that spends `coin` alone: it covers the output and the fee.
fn spending(coin: Outpoint) -> CreateActionArgs {
    CreateActionArgs {
        description: "spends a named coin".into(),
        input_beef: None,
        inputs: Some(vec![CreateActionInput {
            outpoint: coin,
            input_description: "the named coin".into(),
            unlocking_script: None,
            unlocking_script_length: Some(1),
            sequence_number: None,
        }]),
        outputs: Some(vec![CreateActionOutput {
            locking_script: vec![0x51],
            satoshis: 1_000,
            output_description: "a payment".into(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: None,
        options: None,
    }
}

#[tokio::test]
async fn a_named_input_spends_the_same_coin_of_the_servers_store() {
    for vout in VOUTS {
        for upper in [false, true] {
            let scene = scene().await;
            let txid = match upper {
                true => scene.named.to_uppercase(),
                false => scene.named.clone(),
            };
            let made = scene
                .client
                .create_action(&scene.auth, spending(outpoint(&txid, vout)))
                .await
                .unwrap();
            assert_eq!(made.inputs.len(), 1);
            assert_eq!(made.inputs[0].source_txid, scene.named);
            assert_eq!(made.inputs[0].source_vout, vout);
            assert_eq!(scene.spent().await, [(scene.named.clone(), vout)]);
        }
    }
}

/// A `noSend` action spends one coin and names another as `noSendChange`: the
/// server reads the outpoint of that coin of its store, which stays unspent.
#[tokio::test]
async fn a_named_no_send_change_is_the_same_coin_of_the_servers_store() {
    for (spent, kept) in [(0, LARGE_VOUT), (LARGE_VOUT, 0), (0, 1)] {
        for upper in [false, true] {
            let scene = scene().await;
            let txid = match upper {
                true => scene.change.to_uppercase(),
                false => scene.change.clone(),
            };
            let mut args = spending(outpoint(&scene.named, spent));
            args.options = Some(CreateActionOptions {
                no_send: Some(true),
                no_send_change: Some(vec![outpoint(&txid, kept)]),
                ..Default::default()
            });
            scene.client.create_action(&scene.auth, args).await.unwrap();
            assert_eq!(scene.spent().await, [(scene.named.clone(), spent)]);

            let read = scene.server.read.lock().unwrap().pop().unwrap();
            let named = read.options.unwrap().no_send_change.unwrap();
            assert_eq!(named.len(), 1);
            let coin: Vec<(String, u32)> = sqlx::query_as("SELECT txid, vout FROM outputs WHERE txid = ? AND vout = ? AND change = 1 AND spendable = 1 AND spent_by IS NULL")
                .bind(named[0].txid.to_string())
                .bind(named[0].vout)
                .fetch_all(scene.server.store.pool())
                .await
                .unwrap();
            assert_eq!(coin, [(scene.change.clone(), kept)]);
        }
    }
}
