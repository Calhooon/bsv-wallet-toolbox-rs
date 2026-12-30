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
    /// Ahead of the next `processAction`: the word of a request made for its
    /// transaction, and what is changed of the action first.
    ahead: Mutex<Option<(&'static str, &'static str)>>,
    /// What is changed of each draft `createAction` answers.
    drafted: Mutex<Option<ChangeDraft>>,
    /// What is changed of each answer to `processAction` that is no error.
    processed: Mutex<Option<ChangeDraft>>,
    /// What is changed of each answer to `internalizeAction` that is no error.
    pub(super) internalized: Mutex<Option<ChangeDraft>>,
    /// `abortAction` answers a fault and the store is not asked.
    aborts_fail: Mutex<bool>,
    calls: Mutex<Vec<String>>,
    /// Every signed transaction handed to `processAction`.
    pub(super) signed: Mutex<Vec<Vec<u8>>>,
    /// `abortAction` answers `aborted: false` and the store is not asked.
    pub(super) aborts_nothing: Mutex<bool>,
    /// `createAction` answers the source bytes of an input where the
    /// reference's server answers them (`as_the_reference_answers`).
    pub(super) as_reference: Mutex<bool>,
    /// The fee the server adds to each action, as the reference's does.
    pub(super) fee: Mutex<Option<u64>>,
    /// Each call's params as sent and its answer, by method.
    pub(super) wire: Mutex<Vec<(String, Value, Value)>>,
}

/// What the server's fee pays: a script that is not the wallet's.
pub(super) const FEE_LOCK: &str = "76a914fefefefefefefefefefefefefefefefefefefefe88ac";

pub(super) type ChangeDraft = Box<dyn Fn(&mut Value) + Send + Sync>;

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
                let as_reference = *self.as_reference.lock().unwrap();
                let mut asked = params[1].clone();
                if as_reference {
                    // The whole BEEF first; what the request leaves out of
                    // it is taken out below.
                    asked["options"]["returnTXIDOnly"] = json!(false);
                    asked["options"]["knownTxids"] = json!([]);
                }
                let fee = *self.fee.lock().unwrap();
                if let Some(fee) = fee {
                    let outputs = asked["outputs"].as_array_mut().unwrap();
                    outputs.push(json!({"satoshis": fee, "lockingScript": FEE_LOCK,
                        "outputDescription": "the server's fee", "tags": []}));
                }
                let args = read_create_action_args(asked).unwrap();
                let made = store.create_action(&auth(), args).await;
                let mut answer = answered(made, Form::Reference);
                if fee.is_some() && answer.get("result").is_some() {
                    let vout = params[1]["outputs"].as_array().unwrap().len();
                    self.mark_the_fee(vout, &mut answer["result"]).await;
                }
                if as_reference && answer.get("result").is_some() {
                    self.as_the_reference_answers(&params[1], &mut answer["result"])
                        .await;
                }
                if let Some(change) = self.drafted.lock().unwrap().as_ref() {
                    change(&mut answer["result"]);
                }
                answer
            }
            "processAction" => {
                let args: StorageProcessActionArgs = read(&params[1]);
                self.signed.lock().unwrap().extend(args.raw_tx.clone());
                let mut answer = answered(store.process_action(&auth(), args).await, form);
                let change = self.processed.lock().unwrap();
                if let (Some(change), Some(result)) = (change.as_ref(), answer.get_mut("result")) {
                    change(result);
                }
                answer
            }
            "internalizeAction" => {
                let done = store.internalize_action(&auth(), read(&params[1])).await;
                let mut answer = answered(done, form);
                let change = self.internalized.lock().unwrap();
                if let (Some(change), Some(result)) = (change.as_ref(), answer.get_mut("result")) {
                    change(result);
                }
                answer
            }
            "abortAction" if *self.aborts_fail.lock().unwrap() => {
                json!({"error": {"code": -32603, "message": "no abort today"}})
            }
            "abortAction" if *self.aborts_nothing.lock().unwrap() => {
                json!({"result": {"aborted": false}})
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
            "findProvenTxReqs" => answered(store.find_proven_tx_reqs(read(&params[0])).await, form),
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

    /// The source bytes of a draft's inputs, where the reference's server
    /// answers them (ts-stack 57c5f130 `storage/methods/createAction.ts`).
    /// Beside an input (`sourceTransaction`): only for an input with a
    /// stored output, and only where the request says `isSignAction` and
    /// `includeAllSourceTransactions` (527-530). In `inputBeef`: none under
    /// `returnTXIDOnly` (1823, 2035); a coin the store adds whole unless
    /// `knownTxids` names it (1954-1957, 1824-1830); an input the request
    /// names only where the caller's `inputBEEF` carried its bytes or the
    /// store holds no output of it (1034, 1071-1082, 1103-1107). An entry the
    /// reference leaves out is here an entry by txid alone: no bytes either
    /// way.
    async fn as_the_reference_answers(&self, request: &Value, draft: &mut Value) {
        let bytes = |value: &Value| serde_json::from_value::<Vec<u8>>(value.clone()).ok();
        let read = |beef: Vec<u8>| Beef::from_binary(&beef).unwrap();
        let mut beef = bytes(&draft["inputBeef"]).map_or_else(Beef::new, read);
        let callers = bytes(&request["inputBEEF"]).map_or_else(Beef::new, read);
        let raw_in = |beef: &Beef, txid: &str| {
            let entry = beef.find_txid(crate::tid(txid));
            entry.and_then(|entry| entry.raw_tx_or_compute())
        };
        let options = &request["options"];
        let named = request["inputs"].as_array().map_or(0, Vec::len);
        let beside =
            request["isSignAction"] == true && request["includeAllSourceTransactions"] == true;
        let mut by_txid: Vec<String> =
            serde_json::from_value(options["knownTxids"].clone()).unwrap_or_default();
        for (vin, input) in draft["inputs"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .enumerate()
        {
            let txid = input["sourceTxid"].as_str().unwrap().to_string();
            let rows: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM outputs WHERE txid = ? AND vout = ?")
                    .bind(&txid)
                    .bind(input["sourceVout"].as_i64())
                    .fetch_one(self.store.pool())
                    .await
                    .unwrap();
            let stored = vin >= named || rows > 0;
            let whole = raw_in(&beef, &txid).filter(|_| beside && stored);
            input["sourceTransaction"] = json!(whole);
            if vin < named && stored && raw_in(&callers, &txid).is_none() {
                by_txid.push(txid);
            }
        }
        for txid in by_txid {
            beef.make_txid_only(crate::tid(&txid));
        }
        draft["inputBeef"] = match options["returnTXIDOnly"] == true {
            true => Value::Null,
            false => json!(beef.to_binary().unwrap()),
        };
    }

    /// The server's fee as the reference's storage keeps and answers it
    /// (ts-stack 57c5f130 `storage/methods/createAction.ts` 680-703,
    /// 875-890): funded with the action, after the outputs asked for and
    /// ahead of the change, provided by `storage` with the purpose
    /// `storage-commission`, not spendable, beside a row of its own.
    async fn mark_the_fee(&self, vout: usize, draft: &mut Value) {
        let output = &mut draft["outputs"][vout];
        output["providedBy"] = json!("storage");
        output["purpose"] = json!("storage-commission");
        output["outputDescription"] = json!("");
        let mut tx = self.store.write_tx().await.unwrap();
        for sql in [
            "UPDATE outputs SET provided_by = 'storage', purpose = 'storage-commission', \
             output_description = '', spendable = 0 WHERE vout = ?2 AND transaction_id = \
             (SELECT transaction_id FROM transactions WHERE reference = ?1)",
            "INSERT INTO commissions (user_id, transaction_id, satoshis, locking_script, \
             key_offset, is_redeemed, created_at, updated_at) SELECT user_id, transaction_id, \
             satoshis, locking_script, 'offset', 0, created_at, updated_at FROM outputs \
             WHERE vout = ?2 AND transaction_id = \
             (SELECT transaction_id FROM transactions WHERE reference = ?1)",
        ] {
            let marked = sqlx::query(sql)
                .bind(draft["reference"].as_str())
                .bind(vout as i64)
                .execute(&mut *tx);
            assert_eq!(marked.await.unwrap().rows_affected(), 1);
        }
        tx.commit().await.unwrap();
    }

    /// The action as a sync can leave it: `unprocessed`
    /// with its request. Then `change`, its `?` the action.
    async fn request_ahead(&self, args: &StorageProcessActionArgs, word: &str, change: &str) {
        let action: i64 =
            sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE reference = ?")
                .bind(args.reference.as_ref().unwrap())
                .fetch_one(self.store.writer())
                .await
                .unwrap();
        let mut tx = self.store.write_tx().await.unwrap();
        sqlx::query("UPDATE transactions SET status = 'unprocessed', txid = ?, raw_tx = ? WHERE transaction_id = ?")
            .bind(&args.txid)
            .bind(&args.raw_tx)
            .bind(action)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, status, raw_tx, input_beef, notify, created_at, updated_at) \
             SELECT txid, ?, raw_tx, input_beef, json_object('transactionIds', json_array(transaction_id)), \
             created_at, updated_at FROM transactions WHERE transaction_id = ?",
        )
        .bind(word)
        .bind(action)
        .execute(&mut *tx)
        .await
        .unwrap();
        let change = sqlx::query(sqlx::AssertSqlSafe(change)).bind(action);
        change.execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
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
        let ahead = match method {
            "processAction" => self.ahead.lock().unwrap().take(),
            _ => None,
        };
        if let Some((word, change)) = ahead {
            let args = serde_json::from_value(request["params"][1].clone()).unwrap();
            self.request_ahead(&args, word, change).await;
        }
        let (status, body) = match meets {
            Meets::Unavailable => ("503 Service Unavailable", b"try later".to_vec()),
            Meets::Store(form) => {
                let params = request["params"].as_array().unwrap();
                let mut answer = self.answer(method, params, form).await;
                let seen = (
                    method.to_string(),
                    request["params"].clone(),
                    answer.clone(),
                );
                self.wire.lock().unwrap().push(seen);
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
        ahead: Mutex::default(),
        drafted: Mutex::default(),
        processed: Mutex::default(),
        internalized: Mutex::default(),
        aborts_fail: Mutex::default(),
        calls: Mutex::default(),
        signed: Mutex::default(),
        aborts_nothing: Mutex::default(),
        as_reference: Mutex::default(),
        fee: Mutex::default(),
        wire: Mutex::default(),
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
pub(super) struct Remote {
    pub(super) scene: NamedInputScene,
    pub(super) server: Arc<Server>,
    pub(super) wallet: Wallet<StorageClient<ProtoWallet>, MockWalletServices>,
}

#[derive(Clone, Copy, Debug)]
enum Door {
    Sign,
    Create,
}

const DOORS: [Door; 2] = [Door::Sign, Door::Create];

/// What the store holds of an action: its status and the coins it holds.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Held {
    pub(super) status: String,
    pub(super) coins: i64,
}

impl Remote {
    pub(super) async fn new() -> Self {
        Self::with_services(MockWalletServices::new()).await
    }

    /// The wallet over the client posts by `services`.
    pub(super) async fn with_services(services: MockWalletServices) -> Self {
        Self::with_options(services, crate::WalletOptions::default()).await
    }

    /// The wallet over the client holds a draft to the limits of `options`.
    pub(super) async fn with_options(
        services: MockWalletServices,
        options: crate::WalletOptions,
    ) -> Self {
        Self::over(named_input_scene().await, services, options).await
    }

    /// The wallet over a client of the scene's own store.
    pub(super) async fn over(
        scene: NamedInputScene,
        services: MockWalletServices,
        options: crate::WalletOptions,
    ) -> Self {
        for tag in 1..=3 {
            fund_tagged(&scene.wallet, &own_lock(&scene.wallet), tag).await;
        }
        let root = scene.wallet.proto_wallet.key_deriver().root_key().clone();
        let (server, client) = served(scene.wallet.storage().clone(), root.clone()).await;
        let wallet = Wallet::with_options(Some(root), client, services, options);
        let wallet = wallet.await.unwrap();
        assert_eq!(wallet.identity_key(), scene.wallet.identity_key());
        Self {
            scene,
            server,
            wallet,
        }
    }

    /// Each draft the server answers from here on is changed by `change`.
    pub(super) fn drafts(&self, change: impl Fn(&mut Value) + Send + Sync + 'static) {
        *self.server.drafted.lock().unwrap() = Some(Box::new(change));
    }

    /// Each answer to `processAction` is changed by `change`.
    pub(super) fn processed(&self, change: impl Fn(&mut Value) + Send + Sync + 'static) {
        *self.server.processed.lock().unwrap() = Some(Box::new(change));
    }

    pub(super) fn aborts_fail(&self) {
        *self.server.aborts_fail.lock().unwrap() = true;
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

    pub(super) async fn held(&self, reference: &str) -> Held {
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
    pub(super) async fn newest(&self) -> String {
        sqlx::query_scalar(
            "SELECT reference FROM transactions ORDER BY transaction_id DESC LIMIT 1",
        )
        .fetch_one(self.server.store.pool())
        .await
        .unwrap()
    }

    /// The word of the newest action's request.
    async fn request(&self) -> String {
        sqlx::query_scalar(
            "SELECT status FROM proven_tx_reqs WHERE txid = \
             (SELECT txid FROM transactions ORDER BY transaction_id DESC LIMIT 1)",
        )
        .fetch_one(self.server.store.pool())
        .await
        .unwrap()
    }

    /// The monitor's passes that send or raise a payment, two days on.
    async fn passes(&self) {
        let store = &self.server.store;
        for _ in 0..2 {
            for table in ["transactions", "proven_tx_reqs"] {
                let old = chrono::Utc::now() - chrono::Duration::days(2);
                let sql = format!("UPDATE {table} SET created_at = ?1, updated_at = ?1");
                let aged = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(old);
                aged.execute(store.writer()).await.unwrap();
            }
            store.synchronize_transaction_statuses().await.unwrap();
            store
                .send_waiting_transactions(Duration::ZERO)
                .await
                .unwrap();
            MonitorStorage::review_status(store).await.unwrap();
        }
    }

    /// The posts of the server's store and of the wallet.
    pub(super) fn posts(&self) -> usize {
        self.scene.wallet.services().call_count("post_beef")
            + self.wallet.services().call_count("post_beef")
    }

    /// The door's call, whose spend passes the memory budget where `long`.
    async fn through(&self, door: Door, long: bool) -> SdkError {
        let coin = "caller unlocks an owned output";
        let long_or = |script: Vec<u8>| match long {
            true => past_the_memory_budget(&script),
            false => script,
        };
        match door {
            Door::Sign => {
                let signable = self.deferred_named(1_600_110).await;
                let script = long_or(caller_script(&self.scene, &signable));
                self.sign(&signable, script).await.unwrap_err()
            }
            Door::Create => {
                let mut args = payment(150_000);
                let script = long_or(script_for_create_action(&self.scene));
                args.inputs = Some(vec![self.scene.caller_input(Some(script), None, coin)]);
                let made = self.wallet.create_action(args, Some(ORIGINATOR)).await;
                made.unwrap_err()
            }
        }
    }

    pub(super) fn calls(&self, method: &str) -> usize {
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

/// The signed transaction is not the action's: an output's script, or a coin
/// the action holds that it does not spend.
const NOT_THE_ACTIONS: [(&str, &str); 2] = [
    (
        "Locking script mismatch at vout 0",
        "UPDATE outputs SET locking_script = x'52' WHERE change = 0 AND transaction_id = ?",
    ),
    (
        "The rawTx parameter must be the transaction of its action: it does not spend ",
        "UPDATE outputs SET spent_by = ?1, spendable = 0 WHERE output_id = (SELECT MIN(output_id) \
         FROM outputs WHERE spent_by IS NULL AND spendable = 1 AND transaction_id <> ?1)",
    ),
];

/// A refusal of the signed transaction ends the action at both doors, and
/// its request with it, whatever word that read: nothing is posted after.
#[tokio::test]
async fn a_refused_transaction_ends_the_action_and_its_request() {
    for door in DOORS {
        for (at, word) in [
            "unsent",
            "sending",
            "unprocessed",
            "nosend",
            "nonfinal",
            "pending",
            "inProgress",
            "unknown",
        ]
        .into_iter()
        .enumerate()
        {
            let (says, change) = NOT_THE_ACTIONS[at % 2];
            let case = format!("{door:?}, {word}, {says}");
            let remote = Remote::new().await;
            remote.meets(Meets::Store(FORMS[at % 4]));
            *remote.server.ahead.lock().unwrap() = Some((word, change));
            let error = remote.through(door, false).await.to_string();
            assert!(error.contains(says), "{case}: {error}");
            assert!(
                error.ends_with("Transaction aborted and UTXOs released."),
                "{case}: {error}"
            );
            assert_eq!(remote.calls("abortAction"), 1, "{case}");
            let ended = Held {
                status: "failed".to_string(),
                coins: 0,
            };
            let reference = remote.newest().await;
            assert_eq!(remote.held(&reference).await, ended, "{case}");
            assert_eq!(remote.request().await, "invalid", "{case}");
            remote.passes().await;
            assert_eq!(remote.held(&reference).await, ended, "{case}");
            assert_eq!(remote.posts(), 0, "{case}");
        }
    }
}

/// Every other error leaves the action and its request as they were: the
/// monitor still sends what was to be sent.
#[tokio::test]
async fn an_error_that_refuses_no_transaction_leaves_the_request() {
    for door in DOORS {
        for (meets, busy, long) in [
            (Meets::Unavailable, false, false),
            (Meets::Store(Form::Masked), true, false),
            (Meets::Store(Form::Plain), false, true),
        ] {
            let case = format!("{door:?}, {meets:?}, busy {busy}, long {long}");
            let remote = Remote::new().await;
            remote.meets(meets);
            *remote.server.ahead.lock().unwrap() = Some(("unsent", "SELECT ?"));
            if busy {
                remote.server.store.busy_next_process_action();
            }
            let error = remote.through(door, long).await.to_string();
            assert!(!error.contains("released"), "{case}: {error}");
            assert_eq!(remote.calls("abortAction"), 0, "{case}");
            let held = remote.held(&remote.newest().await).await;
            assert_eq!(held.status, "unprocessed", "{case}");
            assert!(held.coins > 0, "{case}");
            assert_eq!(remote.request().await, "unsent", "{case}");
            assert_eq!(remote.posts(), 0, "{case}");
            remote.passes().await;
            assert!(remote.posts() > 0, "{case}: still to be sent");
        }
    }
}
