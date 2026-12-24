//! #980: what a remote store's refusal of `processAction` leaves of the
//! action, over `StorageClient` and a server that holds a real store.
//!
//! A refusal that judged nothing (a script past its budget, a busy store, a
//! fault, a lost answer, an error the wallet cannot name) leaves the action
//! as the store holds it, its coins its own. Only a refusal of the signed
//! transaction itself ends the action.

use super::busy_door_tests::{fund_tagged, own_lock};
use super::named_input_tests::{
    caller_script, named_input_scene, payment, script_for_create_action, spend_map, stored_action,
    subject, NamedInputScene, ORIGINATOR,
};
use super::own_word_tests::past_the_memory_budget;
use crate::services::mock::MockWalletServices;
use crate::storage::client::{read_create_action_args, read_list_outputs_args, StorageClient};
use crate::storage::{
    AuthId, MonitorStorage, StorageProcessActionArgs, WalletStorageReader, WalletStorageSync,
    WalletStorageWriter,
};
use crate::{StorageSqlx, Wallet};
use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::template::{SignOutputs, SigningContext};
use bsv_rs::script::{templates::P2PK, LockingScript, ProtocolEra, Script, UnlockingScript};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{
    AbortActionArgs, CreateActionArgs, CreateActionInput, Outpoint, ProtoWallet, SignActionArgs,
    SignActionResult, SignableTransaction, WalletInterface,
};
use bsv_rs::{Error as SdkError, WalletRefusalClass};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// The form a server gives a refusal of its store.
#[derive(Clone, Copy, Debug)]
enum Form {
    /// The reference's error object, the class by name.
    Reference,
    /// The reference's object, the text behind a prefix.
    Prefixed,
    /// A plain JSON-RPC error: a numeric code and the text.
    Plain,
    /// The reference's mask for a fault, the text kept.
    Masked,
}

const FORMS: [Form; 4] = [Form::Reference, Form::Prefixed, Form::Plain, Form::Masked];

/// What meets a `processAction`.
#[derive(Clone, Copy, Debug)]
enum Meets {
    /// The store, its refusal in this form.
    Store(Form),
    /// A 503 ahead of the store: the call never reached it.
    Unavailable,
    /// The store, whose answer is lost: the server took the action.
    TakenAndSilent,
}

pub(super) struct Server {
    store: StorageSqlx,
    meets: Mutex<Meets>,
    calls: Mutex<Vec<String>>,
}

fn answered<T: serde::Serialize>(result: crate::Result<T>, form: Form) -> Value {
    let error = match result {
        Ok(value) => return json!({ "result": value }),
        Err(error) => SdkError::from(error),
    };
    let text = error.to_string();
    let name = match &error {
        SdkError::WalletRefusal { class, .. } => class.name(),
        _ => "WERR_INTERNAL",
    };
    json!({ "error": match form {
        Form::Reference => json!({"isError": true, "name": name, "message": text}),
        Form::Prefixed => json!({"isError": true, "name": name, "message": format!("storage: {text}")}),
        Form::Plain => json!({"code": -32602, "message": text}),
        Form::Masked => json!({"isError": true, "name": "WERR_INTERNAL", "message": text}),
    }})
}

async fn read_request(stream: &mut TcpStream) -> Option<Value> {
    let (mut bytes, mut part) = (Vec::new(), vec![0; 1 << 16]);
    loop {
        let read = stream.read(&mut part).await.ok().filter(|n| *n > 0)?;
        bytes.extend_from_slice(&part[..read]);
        let Some(end) = bytes.windows(4).take(4096).position(|w| w == b"\r\n\r\n") else {
            continue;
        };
        let head = String::from_utf8_lossy(&bytes[..end]).to_lowercase();
        let length: usize = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))?
            .parse()
            .ok()?;
        if bytes.len() >= end + 4 + length {
            return serde_json::from_slice(&bytes[end + 4..]).ok();
        }
    }
}

impl Server {
    /// The store's answer to one call, its error in the form asked.
    async fn answer(&self, method: &str, params: &[Value], form: Form) -> Value {
        fn read<T: serde::de::DeserializeOwned>(value: &Value) -> T {
            serde_json::from_value(value.clone()).unwrap()
        }
        let auth = || read::<AuthId>(&params[0]);
        let store = &self.store;
        match method {
            "findOrInsertUser" => {
                let user = store.find_or_insert_user(params[0].as_str().unwrap()).await;
                let user = user.map(|(user, new)| json!({"user": user, "isNew": new}));
                answered(user, form)
            }
            "createAction" => {
                let args = read_create_action_args(params[1].clone()).unwrap();
                answered(store.create_action(&auth(), args).await, Form::Reference)
            }
            "processAction" => {
                let args: StorageProcessActionArgs = read(&params[1]);
                answered(store.process_action(&auth(), args).await, form)
            }
            "abortAction" => answered(
                store.abort_action(&auth(), read(&params[1])).await,
                Form::Reference,
            ),
            "listOutputs" => {
                let args = read_list_outputs_args(params[1].clone()).unwrap();
                answered(store.list_outputs(&auth(), args).await, form)
            }
            "listActions" => answered(store.list_actions(&auth(), read(&params[1])).await, form),
            "findOutputsAuth" => {
                // The wire's `partial` holds the filter's fields.
                let mut args = params[1].clone();
                let partial = args["partial"].take();
                let fields = args.as_object_mut().unwrap();
                fields.extend(partial.as_object().cloned().unwrap_or_default());
                answered(store.find_outputs(&auth(), read(&args)).await, form)
            }
            "getSyncChunk" => answered(store.get_sync_chunk(read(&params[0])).await, form),
            "processSyncChunk" => {
                let mut chunk = params[1].clone();
                // The wire's name for it, as a server of this store reads it.
                for output in chunk["outputs"].as_array_mut().into_iter().flatten() {
                    output["outputType"] = output["type"].take();
                }
                let done = store.process_sync_chunk(read(&params[0]), read(&chunk));
                answered(done.await, form)
            }
            other => json!({"error": {"code": -32601, "message": format!("no {other}")}}),
        }
    }

    async fn serve(self: Arc<Self>, mut stream: TcpStream) {
        let Some(request) = read_request(&mut stream).await else {
            return;
        };
        let method = request["method"].as_str().unwrap();
        self.calls.lock().unwrap().push(method.to_string());
        let meets = match method {
            "processAction" => *self.meets.lock().unwrap(),
            _ => Meets::Store(Form::Reference),
        };
        let (status, body) = match meets {
            Meets::Unavailable => ("503 Service Unavailable", b"try later".to_vec()),
            Meets::Store(form) => {
                let params = request["params"].as_array().unwrap();
                let mut answer = self.answer(method, params, form).await;
                answer["jsonrpc"] = json!("2.0");
                answer["id"] = request["id"].clone();
                ("200 OK", serde_json::to_vec(&answer).unwrap())
            }
            Meets::TakenAndSilent => {
                let params = request["params"].as_array().unwrap();
                let answer = self.answer(method, params, Form::Reference).await;
                assert!(answer.get("result").is_some(), "the server took it");
                // The client's own timeout ends the call.
                tokio::time::sleep(Duration::from_secs(60)).await;
                return;
            }
        };
        let head = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(head.as_bytes()).await;
        let _ = stream.write_all(&body).await;
    }
}

/// A server that holds `store`, and a client of it.
pub(super) async fn served(
    store: StorageSqlx,
    root: PrivateKey,
) -> (Arc<Server>, StorageClient<ProtoWallet>) {
    let server = Arc::new(Server {
        store,
        meets: Mutex::new(Meets::Store(Form::Reference)),
        calls: Mutex::default(),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let serving = Arc::clone(&server);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(Arc::clone(&serving).serve(stream));
        }
    });
    let client = StorageClient::new_unauthenticated(ProtoWallet::new(Some(root)), url)
        .with_timeout(Duration::from_secs(5));
    (server, client)
}

/// A wallet over the client, and the server's store beside it.
struct Remote {
    scene: NamedInputScene,
    server: Arc<Server>,
    wallet: Wallet<StorageClient<ProtoWallet>, MockWalletServices>,
}

/// What the store holds of an action: its status and the coins it holds.
#[derive(Debug, PartialEq, Eq)]
struct Held {
    status: String,
    coins: i64,
}

impl Remote {
    async fn new() -> Self {
        let scene = named_input_scene().await;
        for tag in 1..=3 {
            fund_tagged(&scene.wallet, &own_lock(&scene.wallet), tag).await;
        }
        let root = scene.wallet.proto_wallet.key_deriver().root_key().clone();
        let (server, client) = served(scene.wallet.storage().clone(), root.clone()).await;
        let wallet = Wallet::new(Some(root), client, MockWalletServices::new())
            .await
            .unwrap();
        assert_eq!(wallet.identity_key(), scene.wallet.identity_key());
        Self {
            scene,
            server,
            wallet,
        }
    }

    fn meets(&self, meets: Meets) {
        *self.server.meets.lock().unwrap() = meets;
    }

    async fn deferred(&self, mut args: CreateActionArgs) -> SignableTransaction {
        args.options.as_mut().unwrap().sign_and_process = Some(false);
        let made = self.wallet.create_action(args, Some(ORIGINATOR)).await;
        made.unwrap().signable_transaction.unwrap()
    }

    /// A deferred action on the scene's named coin, and coins of the wallet's.
    async fn deferred_named(&self, length: u32) -> SignableTransaction {
        // Past the named coin's value: the wallet's own coins pay the rest.
        let mut args = payment(150_000);
        args.inputs = Some(vec![self.scene.caller_input(
            None,
            Some(length),
            "caller unlocks an owned output",
        )]);
        self.deferred(args).await
    }

    async fn sign(
        &self,
        signable: &SignableTransaction,
        script: Vec<u8>,
    ) -> bsv_rs::Result<SignActionResult> {
        let args = SignActionArgs {
            reference: reference(signable),
            spends: spend_map(0, script, None),
            options: None,
        };
        self.wallet.sign_action(args, Some(ORIGINATOR)).await
    }

    async fn held(&self, reference: &str) -> Held {
        let coins = "SELECT COUNT(*) FROM outputs WHERE spendable = 0 AND spent_by = \
             (SELECT transaction_id FROM transactions WHERE reference = ?)";
        Held {
            status: stored_action(&self.scene, reference).await.0,
            coins: sqlx::query_scalar(coins)
                .bind(reference)
                .fetch_one(self.server.store.pool())
                .await
                .unwrap(),
        }
    }

    /// The store's newest action.
    async fn newest(&self) -> String {
        sqlx::query_scalar(
            "SELECT reference FROM transactions ORDER BY transaction_id DESC LIMIT 1",
        )
        .fetch_one(self.server.store.pool())
        .await
        .unwrap()
    }

    fn calls(&self, method: &str) -> usize {
        let calls = self.server.calls.lock().unwrap();
        calls.iter().filter(|call| *call == method).count()
    }
}

fn reference(signable: &SignableTransaction) -> String {
    bsv_rs::primitives::to_base64(&signable.reference)
}

/// The decline as the local door answers it: the class, the limit named and
/// nothing around the text.
fn assert_memory_declined<T>(result: bsv_rs::Result<T>, case: impl std::fmt::Debug) {
    match result {
        Err(SdkError::WalletRefusal {
            class: WalletRefusalClass::InvalidParameter,
            message,
        }) => assert!(
            message.starts_with("spend refused at offset ")
                && message.ends_with(": Stack memory usage has exceeded 100000000 bytes"),
            "{case:?}: {message}"
        ),
        Ok(_) => panic!("{case:?}: a spend not judged was accepted"),
        Err(error) => panic!("{case:?}: {error:?}"),
    }
}

/// A coin whose spend copies one element of 99,960 bytes to a thousand, drops
/// them and checks a signature: valid, and past the memory budget.
struct NearBudget {
    key: PrivateKey,
    lock: Script,
    beef: Vec<u8>,
    coin: Outpoint,
}

const NEAR_BUDGET_SATOSHIS: u64 = 1_000;

impl NearBudget {
    fn new() -> Self {
        let key = PrivateKey::from_bytes(&[7; 32]).unwrap();
        let (copies, drops) = ("76".repeat(999), "75".repeat(1_000));
        let lock = format!("{copies}{drops}21{}ac", key.public_key().to_hex());
        let mut parent = Transaction::new();
        let mut input = TransactionInput::new(crate::tid(&"11".repeat(32)), 0);
        input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        parent.inputs_mut().push(input);
        parent.outputs_mut().push(TransactionOutput {
            satoshis: Some(NEAR_BUDGET_SATOSHIS),
            locking_script: LockingScript::from_hex(&lock).unwrap(),
            change: false,
        });
        let txid = crate::tid(&parent.id());
        let mut beef = Beef::new();
        let height = ProtocolEra::MAINNET_CHRONICLE_HEIGHT;
        let proof = beef.merge_bump(MerklePath::from_coinbase_txid(txid, height));
        beef.merge_raw_tx(parent.to_binary(), Some(proof)).unwrap();
        Self {
            key,
            lock: Script::from_hex(&lock).unwrap(),
            beef: beef.to_binary().unwrap(),
            coin: Outpoint { txid, vout: 0 },
        }
    }

    fn args(&self) -> CreateActionArgs {
        let mut args = payment(5_000);
        args.input_beef = Some(self.beef.clone());
        args.inputs = Some(vec![CreateActionInput {
            outpoint: self.coin.clone(),
            unlocking_script: None,
            unlocking_script_length: Some(100_060),
            input_description: "a coin near the budget".to_string(),
            sequence_number: None,
        }]);
        args
    }

    fn script(&self, signable: &SignableTransaction) -> Vec<u8> {
        let raw = subject(&signable.tx).to_binary();
        let context = SigningContext::new(&raw, 0, NEAR_BUDGET_SATOSHIS, &self.lock);
        let mut script = P2PK::unlock(&self.key, SignOutputs::All, true)
            .sign(&context)
            .unwrap()
            .to_binary();
        script.push(0x4e);
        script.extend(99_960u32.to_le_bytes());
        script.extend(vec![1; 99_960]);
        script
    }
}

/// The history #980 was read from: a valid spend past the budget, signed
/// twice. Each call is refused by the limit's name, the action stays
/// `unsigned` with its coins, and the abandoned-action task ends it.
#[tokio::test]
async fn sign_action_past_the_memory_budget_keeps_a_remote_action() {
    let remote = Remote::new().await;
    let near = NearBudget::new();
    let signable = remote.deferred(near.args()).await;
    let reference = reference(&signable);
    let held = remote.held(&reference).await;
    assert_eq!(held.status, "unsigned");
    assert!(held.coins > 0, "the wallet's coins fund it");
    for turn in 1..=2 {
        let result = remote.sign(&signable, near.script(&signable)).await;
        assert_memory_declined(result, turn);
        assert_eq!(remote.held(&reference).await, held, "turn {turn}");
    }
    assert_eq!(remote.calls("abortAction"), 0);

    remote
        .server
        .store
        .abort_abandoned(Duration::ZERO)
        .await
        .unwrap();
    let ended = Held {
        status: "failed".to_string(),
        coins: 0,
    };
    assert_eq!(remote.held(&reference).await, ended);
}

/// Whatever form the server gives the refusal, it reads as the local door's,
/// and the action is signed again with a script the store judges.
#[tokio::test]
async fn a_remote_decline_keeps_its_class_in_every_form() {
    for form in FORMS {
        let remote = Remote::new().await;
        remote.meets(Meets::Store(form));
        let signable = remote.deferred_named(1_600_110).await;
        let reference = reference(&signable);
        let held = remote.held(&reference).await;
        assert!(held.coins > 0);
        let script = caller_script(&remote.scene, &signable);
        let long = past_the_memory_budget(&script);
        assert_memory_declined(remote.sign(&signable, long).await, form);
        assert_eq!(remote.held(&reference).await, held, "{form:?}");
        remote.sign(&signable, script).await.unwrap();
        assert_eq!(remote.held(&reference).await.status, "nosend");
        assert_eq!(remote.calls("abortAction"), 0);
    }
}

/// An invalid spend keeps its verdict and, as at the local door (#450), the
/// caller signs the action again.
#[tokio::test]
async fn sign_action_with_an_invalid_spend_is_signed_again() {
    let remote = Remote::new().await;
    let signable = remote.deferred_named(110).await;
    let reference = reference(&signable);
    let held = remote.held(&reference).await;
    let script = caller_script(&remote.scene, &signable);
    let bad = super::own_word_tests::without_fork_id(script.clone());
    match remote.sign(&signable, bad).await {
        Err(SdkError::WalletRefusal {
            class: WalletRefusalClass::InvalidParameter,
            message,
        }) => assert!(
            message.starts_with("spend refused at offset ")
                && message.ends_with(": The signature must use SIGHASH_FORKID."),
            "{message}"
        ),
        other => panic!("{other:?}"),
    }
    assert_eq!(remote.held(&reference).await, held);
    remote.sign(&signable, script).await.unwrap();
    assert_eq!(remote.held(&reference).await.status, "nosend");
}

/// A 503: the call did not reach the store.
#[tokio::test]
async fn sign_action_met_by_a_503_is_signed_again() {
    let remote = Remote::new().await;
    let signable = remote.deferred_named(110).await;
    let reference = reference(&signable);
    let held = remote.held(&reference).await;
    let script = caller_script(&remote.scene, &signable);
    remote.meets(Meets::Unavailable);
    let error = remote.sign(&signable, script.clone()).await.unwrap_err();
    assert!(error.to_string().contains("HTTP error 503"), "{error}");
    assert!(!error.to_string().contains("released"), "{error}");
    assert_eq!(remote.held(&reference).await, held);
    remote.meets(Meets::Store(Form::Reference));
    remote.sign(&signable, script).await.unwrap();
    assert_eq!(remote.held(&reference).await.status, "nosend");
    assert_eq!(remote.calls("abortAction"), 0);
}

/// The server's own store is busy, which its answer says as a fault.
#[tokio::test]
async fn sign_action_on_a_busy_remote_store_is_signed_again() {
    for form in FORMS {
        let remote = Remote::new().await;
        remote.meets(Meets::Store(form));
        let signable = remote.deferred_named(110).await;
        let reference = reference(&signable);
        let held = remote.held(&reference).await;
        let script = caller_script(&remote.scene, &signable);
        remote.server.store.busy_next_process_action();
        let error = remote.sign(&signable, script.clone()).await.unwrap_err();
        assert!(error.to_string().contains("Store busy: sqlite code 5"));
        assert!(!error.to_string().contains("released"), "{error}");
        assert_eq!(remote.held(&reference).await, held, "{form:?}");
        remote.sign(&signable, script).await.unwrap();
        assert_eq!(remote.held(&reference).await.status, "nosend");
        assert_eq!(remote.calls("abortAction"), 0);
    }
}

/// The server took the action and its answer was lost: the wallet ends
/// nothing, neither then nor when a second signAction is told the action is
/// processed already.
#[tokio::test]
async fn a_lost_answer_does_not_end_an_action_the_server_took() {
    let remote = Remote::new().await;
    let signable = remote.deferred_named(110).await;
    let reference = reference(&signable);
    let coins = remote.held(&reference).await.coins;
    assert!(coins > 0);
    let taken = Held {
        status: "nosend".to_string(),
        coins,
    };
    let script = caller_script(&remote.scene, &signable);
    remote.meets(Meets::TakenAndSilent);
    let error = remote.sign(&signable, script.clone()).await.unwrap_err();
    assert!(!error.to_string().contains("released"), "{error}");
    assert_eq!(remote.held(&reference).await, taken);
    for form in FORMS {
        remote.meets(Meets::Store(form));
        let error = remote.sign(&signable, script.clone()).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("may have already been processed"),
            "{form:?}: {error}"
        );
        assert_eq!(remote.held(&reference).await, taken, "{form:?}");
    }
    assert_eq!(remote.calls("abortAction"), 0);
}

/// A signed transaction that is not the action's ends it, in every form, and
/// the answer says so.
#[tokio::test]
async fn a_transaction_not_the_actions_ends_a_remote_action() {
    for form in FORMS {
        let remote = Remote::new().await;
        remote.meets(Meets::Store(form));
        let signable = remote.deferred_named(110).await;
        let reference = reference(&signable);
        sqlx::query(
            "UPDATE outputs SET locking_script = x'52' WHERE change = 0 AND transaction_id = \
             (SELECT transaction_id FROM transactions WHERE reference = ?)",
        )
        .bind(&reference)
        .execute(remote.server.store.writer())
        .await
        .unwrap();
        let script = caller_script(&remote.scene, &signable);
        let error = remote.sign(&signable, script).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "wallet error: Process action failed: Validation error: Locking script mismatch at \
             vout 0. Transaction aborted and UTXOs released.",
            "{form:?}"
        );
        let ended = Held {
            status: "failed".to_string(),
            coins: 0,
        };
        assert_eq!(remote.held(&reference).await, ended, "{form:?}");
    }
}

/// `createAction` with `signAndProcess`: a decline in any form is the spend
/// refusal it is, and the action the server holds is not ended by the call.
#[tokio::test]
async fn create_action_past_the_memory_budget_keeps_a_remote_action() {
    for form in FORMS {
        let remote = Remote::new().await;
        remote.meets(Meets::Store(form));
        let mut args = payment(150_000);
        let script = script_for_create_action(&remote.scene);
        args.inputs = Some(vec![remote.scene.caller_input(
            Some(past_the_memory_budget(&script)),
            None,
            "caller unlocks an owned output",
        )]);
        let result = remote.wallet.create_action(args, Some(ORIGINATOR)).await;
        assert_memory_declined(result, form);
        let reference = remote.newest().await;
        let held = remote.held(&reference).await;
        assert_eq!(held.status, "unsigned", "{form:?}");
        assert!(held.coins > 0, "{form:?}");
        assert_eq!(remote.calls("abortAction"), 0);

        let args = AbortActionArgs { reference };
        let ended = remote.wallet.abort_action(args, Some(ORIGINATOR)).await;
        assert!(ended.unwrap().aborted, "the host may end it");
    }
}

/// The same door met by a 503, a busy store and a lost answer.
#[tokio::test]
async fn create_action_ends_nothing_the_server_did_not_refuse() {
    for (meets, busy, status) in [
        (Meets::Unavailable, false, "unsigned"),
        (Meets::Store(Form::Masked), true, "unsigned"),
        (Meets::TakenAndSilent, false, "nosend"),
    ] {
        let remote = Remote::new().await;
        remote.meets(meets);
        if busy {
            remote.server.store.busy_next_process_action();
        }
        let result = remote
            .wallet
            .create_action(payment(150_000), Some(ORIGINATOR))
            .await;
        let error = result.unwrap_err();
        assert!(!error.to_string().contains("released"), "{error}");
        assert!(
            !matches!(error, SdkError::WalletBusy { .. }),
            "the create step wrote: not a busy to repeat unchanged"
        );
        let held = remote.held(&remote.newest().await).await;
        assert_eq!(held.status, status, "{meets:?}");
        assert!(held.coins > 0, "{meets:?}");
        assert_eq!(remote.calls("abortAction"), 0, "{meets:?}");
    }
}
