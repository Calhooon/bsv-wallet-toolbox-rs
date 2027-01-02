//! Every `find_*` call over the storage client, beside the same call of the
//! store behind the server: each filter the call takes, alone and together,
//! the order and the pages. The same rows, whole, and the ones the filter asks
//! for. The `findOrInsert*` calls take no filter.
#![cfg(all(feature = "sqlite", feature = "remote"))]

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Transaction, TransactionInput};
use bsv_rs::wallet::ProtoWallet;
use bsv_wallet_toolbox_rs::storage::client::{
    read_find_certificates_args, read_find_output_baskets_args, read_find_outputs_args,
    read_find_proven_tx_reqs_args, read_find_transactions_args, StorageClient,
};
use bsv_wallet_toolbox_rs::storage::entities::{
    ProvenTxReqStatus, TableCertificate, TableCertificateField, TransactionStatus,
};
use bsv_wallet_toolbox_rs::storage::{
    FindCertificatesArgs, FindOutputBasketsArgs, FindOutputsArgs, FindProvenTxReqsArgs,
    FindSincePagedArgs, FindTransactionsArgs, Paged,
};
use bsv_wallet_toolbox_rs::{
    AuthId, Result, StorageSqlx, WalletStorageManager, WalletStorageReader, WalletStorageWriter,
};
use chrono::{DateTime, TimeZone, Utc};
use serde_json::{json, Value};
use std::sync::Arc;

/// The transactions' statuses, by id from 1.
const STATUSES: [TransactionStatus; 9] = [
    TransactionStatus::Completed,
    TransactionStatus::Unprocessed,
    TransactionStatus::Sending,
    TransactionStatus::Unproven,
    TransactionStatus::Unsigned,
    TransactionStatus::NoSend,
    TransactionStatus::NonFinal,
    TransactionStatus::Failed,
    TransactionStatus::Unfail,
];
/// The one that has no txid and no bytes.
const UNSIGNED: i64 = 5;

/// The requests' statuses, by id from 1.
const REQUESTS: [ProvenTxReqStatus; 17] = [
    ProvenTxReqStatus::Pending,
    ProvenTxReqStatus::InProgress,
    ProvenTxReqStatus::Completed,
    ProvenTxReqStatus::Failed,
    ProvenTxReqStatus::NotFound,
    ProvenTxReqStatus::Unsent,
    ProvenTxReqStatus::Sending,
    ProvenTxReqStatus::Unmined,
    ProvenTxReqStatus::Unknown,
    ProvenTxReqStatus::Callback,
    ProvenTxReqStatus::Unconfirmed,
    ProvenTxReqStatus::Unfail,
    ProvenTxReqStatus::NoSend,
    ProvenTxReqStatus::Invalid,
    ProvenTxReqStatus::DoubleSpend,
    ProvenTxReqStatus::NonFinal,
    ProvenTxReqStatus::Unprocessed,
];

/// Row `id` of each table was last written `id` seconds into the year.
fn written(id: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(1_767_225_600 + id, 0).unwrap()
}

/// The bytes of transaction `id`, and its txid.
fn transaction(id: i64) -> (String, Vec<u8>) {
    let mut made = Transaction::new();
    let source = bsv_rs::Txid::from_hex(&"ab".repeat(32)).unwrap();
    let mut input = TransactionInput::new(source, u32::try_from(id).unwrap());
    input.unlocking_script = Some(bsv_rs::script::UnlockingScript::from_binary(&[0x51]).unwrap());
    made.inputs_mut().push(input);
    (made.id(), made.to_binary())
}

fn txid(id: i64) -> String {
    transaction(id).0
}

/// Baskets 101 to 105, certificates 1 to 5, the nine transactions, each with
/// its output at index `id % 3` in basket 101 or 102, output 10 at index 7 of
/// transaction 1, and the seventeen requests. Nothing else is in the store
/// but the user's default basket, the last written of them.
async fn fill(store: &StorageSqlx) {
    let to = store.writer();
    let first = "UPDATE output_baskets SET basket_id = 106, updated_at = ?";
    let first = sqlx::query(first).bind(written(6)).execute(to).await;
    first.unwrap();
    for id in 1..=5_i64 {
        sqlx::query(
            "INSERT INTO output_baskets (basket_id, user_id, name, updated_at) VALUES (?, 1, ?, ?)",
        )
        .bind(100 + id)
        .bind(format!("basket {id}"))
        .bind(written(id))
        .execute(to)
        .await
        .unwrap();
        sqlx::query("INSERT INTO certificates (certificate_id, user_id, serial_number, type, certifier, subject, revocation_outpoint, signature, updated_at) VALUES (?, 1, ?, ?, ?, 'subject', 'outpoint', 'signature', ?)")
            .bind(id).bind(format!("serial {id}"))
            .bind(if id < 3 { "low" } else { "high" })
            .bind(if id % 2 == 0 { "even" } else { "odd" })
            .bind(written(id))
            .execute(to).await.unwrap();
    }
    for (id, status) in (1..).zip(STATUSES) {
        let (txid, raw) = transaction(id);
        let named = id != UNSIGNED;
        sqlx::query("INSERT INTO transactions (transaction_id, user_id, status, reference, is_outgoing, satoshis, version, lock_time, description, txid, raw_tx, input_beef, updated_at) VALUES (?, 1, ?, ?, ?, ?, 2, ?, ?, ?, ?, x'0102', ?)")
            .bind(id).bind(status.as_str()).bind(format!("reference {id}")).bind(id % 2)
            .bind(-id).bind(id).bind(format!("action {id}"))
            .bind(named.then_some(&txid)).bind(named.then_some(&raw)).bind(written(id))
            .execute(to).await.unwrap();
        output(store, id, id, id % 3, 101 + (id + 1) % 2).await;
    }
    output(store, 10, 1, 7, 101).await;
    for (id, status) in (1..).zip(REQUESTS) {
        let (txid, raw) = transaction(id);
        let status = serde_json::to_value(status).unwrap();
        sqlx::query("INSERT INTO proven_tx_reqs (proven_tx_req_id, txid, status, attempts, raw_tx, input_beef, updated_at) VALUES (?, ?, ?, ?, ?, x'0102', ?)")
            .bind(id).bind(txid).bind(status.as_str()).bind(id).bind(raw).bind(written(id))
            .execute(to).await.unwrap();
    }
}

async fn output(store: &StorageSqlx, id: i64, of: i64, vout: i64, basket: i64) {
    sqlx::query("INSERT INTO outputs (output_id, user_id, transaction_id, basket_id, spendable, change, vout, satoshis, provided_by, purpose, type, output_description, txid, locking_script, updated_at) VALUES (?, 1, ?, ?, 1, 0, ?, ?, 'you', '', 'custom', 'an output', ?, x'51', ?)")
        .bind(id).bind(of).bind(basket).bind(vout).bind(100 * id)
        .bind((of != UNSIGNED).then(|| txid(of))).bind(written(id))
        .execute(store.writer()).await.unwrap();
}

/// The server's answer, over the store it holds, each call's arguments by this
/// crate's own reader. It answers for its connection's user.
async fn answer(store: StorageSqlx, auth: AuthId, body: Value) -> Result<Value> {
    let auth = &auth;
    let params = |at: usize| body["params"][at].clone();
    let found = match body["method"].as_str().unwrap() {
        "findCertificatesAuth" => {
            let args = read_find_certificates_args(params(1))?;
            serde_json::to_value(store.find_certificates(auth, args).await?)
        }
        "findOutputBaskets" => {
            let args = read_find_output_baskets_args(params(1))?;
            serde_json::to_value(store.find_output_baskets(auth, args).await?)
        }
        "findOutputsAuth" => {
            let args = read_find_outputs_args(params(1))?;
            serde_json::to_value(store.find_outputs(auth, args).await?)
        }
        "findProvenTxReqs" => {
            let args = read_find_proven_tx_reqs_args(params(0))?;
            serde_json::to_value(store.find_proven_tx_reqs(args).await?)
        }
        "findTransactions" => {
            let args = read_find_transactions_args(params(0))?;
            serde_json::to_value(store.find_transactions(args).await?)
        }
        other => panic!("{other} is not served here"),
    };
    Ok(found.unwrap())
}

struct Scene {
    store: StorageSqlx,
    auth: AuthId,
    client: StorageClient<ProtoWallet>,
    _server: mockito::ServerGuard,
    /// A line a case: the call, the filter, and whether the rows are the same.
    table: Vec<String>,
    wrong: usize,
}

impl Scene {
    async fn new() -> Self {
        let store = StorageSqlx::in_memory().await.unwrap();
        let identity = "02".repeat(33);
        store.migrate("find", &identity).await.unwrap();
        store.make_available().await.unwrap();
        let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
        assert_eq!(user.user_id, 1, "the rows' user");
        store.find_or_create_default_basket(1).await.unwrap();
        fill(&store).await;
        let auth = AuthId::with_user_id(identity, 1);

        let runtime = tokio::runtime::Handle::current();
        let (held, caller) = (store.clone(), auth.clone());
        let mut server = mockito::Server::new_async().await;
        server
            .mock("POST", "/")
            .with_body_from_request(move |request| {
                let body: Value = serde_json::from_slice(request.body().unwrap()).unwrap();
                let mut answered = json!({"jsonrpc": "2.0", "id": body["id"]});
                let (runtime, call) = (runtime.clone(), answer(held.clone(), caller.clone(), body));
                let found = std::thread::spawn(move || runtime.block_on(call));
                match found.join().unwrap() {
                    Ok(found) => answered["result"] = found,
                    Err(error) => {
                        answered["error"] = json!({"code": -32000, "message": error.to_string()});
                    }
                }
                serde_json::to_vec(&answered).unwrap()
            })
            .create_async()
            .await;
        let wallet = ProtoWallet::new(Some(PrivateKey::from_bytes(&[7; 32]).unwrap()));
        let client = StorageClient::new_unauthenticated(wallet, server.url());
        Self {
            store,
            auth,
            client,
            _server: server,
            table: Vec::new(),
            wrong: 0,
        }
    }

    /// One case: the rows `local` and `far` answered, whole, whose ids are
    /// `asked`.
    fn case<T: serde::Serialize>(
        &mut self,
        (call, id): (&str, &str),
        filter: &str,
        asked: &[i64],
        local: Result<Vec<T>>,
        far: Result<Vec<T>>,
    ) {
        let rows = |found: Result<Vec<T>>| match found {
            Ok(rows) => serde_json::to_value(rows).unwrap(),
            Err(error) => json!(error.to_string()),
        };
        let ids = |rows: &Value| match rows.as_array() {
            Some(rows) => Ok(rows.iter().map(|row| row[id].as_i64().unwrap()).collect()),
            None => Err(rows.clone()),
        };
        let (local, far) = (rows(local), rows(far));
        let (by_id, far_by_id): (_, std::result::Result<Vec<i64>, Value>) =
            (ids(&local), ids(&far));
        let said = if by_id.as_deref() != Ok(asked) {
            format!("THE STORE ITSELF: asked {asked:?}, answered {by_id:?}")
        } else if far_by_id != by_id {
            format!("DIFFERS: local {by_id:?}, client {far_by_id:?}")
        } else if far != local {
            format!("THE SAME IDS, OTHER ROWS: local {local}, client {far}")
        } else {
            self.table
                .push(format!("{call} | {filter} | same, {} rows", asked.len()));
            return;
        };
        self.table.push(format!("{call} | {filter} | {said}"));
        self.wrong += 1;
    }

    fn over(self) {
        let table = self.table.join("\n");
        println!("{table}");
        assert_eq!(self.wrong, 0, "cases that differ:\n{table}");
    }
}

/// The times, the orders and the pages every call takes, over rows of the
/// ids `all`, which were written in that order.
fn bases(all: &[i64]) -> Vec<(String, FindSincePagedArgs, Vec<i64>)> {
    let page = |limit, offset| {
        let paged = Some(Paged { limit, offset });
        let base = FindSincePagedArgs {
            paged,
            ..Default::default()
        };
        (format!("paged {limit:?} {offset:?}"), base)
    };
    let last = all.len() - 1;
    let backwards: Vec<i64> = all.iter().rev().copied().collect();
    let since = FindSincePagedArgs {
        since: Some(written(2)),
        ..Default::default()
    };
    let down = FindSincePagedArgs {
        order_descending: Some(true),
        ..Default::default()
    };
    let whole = FindSincePagedArgs {
        since: since.since,
        paged: Some(Paged {
            limit: Some(2),
            offset: Some(1),
        }),
        order_descending: Some(true),
    };
    let some =
        |(said, base): (String, FindSincePagedArgs), asked: &[i64]| (said, base, asked.to_vec());
    vec![
        ("none".into(), FindSincePagedArgs::default(), all.to_vec()),
        ("since".into(), since, all[2..].to_vec()),
        ("orderDescending".into(), down, backwards.clone()),
        some(page(None, None), all),
        some(page(Some(2), None), &all[..2]),
        some(page(Some(2), Some(1)), &all[1..3]),
        some(
            page(Some(2), Some(u32::try_from(last).unwrap())),
            &all[last..],
        ),
        some(page(Some(2), Some(u32::MAX)), &[]),
        some(page(Some(0), Some(0)), &[]),
        (
            "since, orderDescending, paged".into(),
            whole,
            backwards[1..3].to_vec(),
        ),
    ]
}

macro_rules! case {
    ($scene:ident, $call:ident($($auth:ident)?), $id:literal, $filter:expr, $asked:expr, $args:expr) => {{
        let args = $args;
        let auth = $scene.auth.clone();
        $(let $auth = &auth;)?
        let _ = &auth;
        let local = $scene.store.$call($($auth,)? args.clone()).await;
        let far = $scene.client.$call($($auth,)? args).await;
        $scene.case((stringify!($call), $id), $filter, $asked, local, far);
    }};
}

#[tokio::test]
async fn certificates_are_the_ones_the_filter_asks_for() {
    let mut scene = Scene::new().await;
    for (said, base, asked) in bases(&[1, 2, 3, 4, 5]) {
        let args = FindCertificatesArgs {
            base,
            ..Default::default()
        };
        case!(
            scene,
            find_certificates(auth),
            "certificateId",
            &said,
            &asked,
            args
        );
    }
    let odd = || Some(vec!["odd".to_string()]);
    let high = || Some(vec!["high".to_string()]);
    let none = FindCertificatesArgs::default;
    for (said, asked, args) in [
        (
            "userId",
            &[1, 2, 3, 4, 5][..],
            FindCertificatesArgs {
                user_id: Some(1),
                ..none()
            },
        ),
        (
            "certifiers",
            &[1, 3, 5],
            FindCertificatesArgs {
                certifiers: odd(),
                ..none()
            },
        ),
        (
            "certifiers, empty",
            &[1, 2, 3, 4, 5],
            FindCertificatesArgs {
                certifiers: Some(vec![]),
                ..none()
            },
        ),
        (
            "types",
            &[3, 4, 5],
            FindCertificatesArgs {
                types: high(),
                ..none()
            },
        ),
        (
            "includeFields",
            &[1, 2, 3, 4, 5],
            FindCertificatesArgs {
                include_fields: Some(true),
                ..none()
            },
        ),
        (
            "every one",
            &[3],
            FindCertificatesArgs {
                base: FindSincePagedArgs {
                    since: Some(written(1)),
                    paged: Some(Paged {
                        limit: Some(1),
                        offset: None,
                    }),
                    order_descending: Some(false),
                },
                user_id: Some(1),
                certifiers: odd(),
                types: high(),
                include_fields: Some(false),
            },
        ),
    ] {
        case!(
            scene,
            find_certificates(auth),
            "certificateId",
            said,
            asked,
            args
        );
    }
    scene.over();
}

/// A certificate with two fields, by `include_fields` true, false and absent,
/// over the store, a manager over it and the client: each answers the
/// certificate's own columns. `TableCertificate` has no place for a field;
/// the store's `find_certificate_fields` reads them.
#[tokio::test]
async fn a_found_certificate_is_its_own_columns_whatever_include_fields_says() {
    let scene = Scene::new().await;
    let certificate = TableCertificate {
        certificate_id: 0,
        user_id: 1,
        cert_type: "with fields".into(),
        serial_number: "serial 6".into(),
        certifier: "certifier".into(),
        subject: "subject".into(),
        verifier: None,
        revocation_outpoint: "outpoint".into(),
        signature: "signature".into(),
        created_at: written(6),
        updated_at: written(6),
        fields: None,
    };
    let field = |name: &str| TableCertificateField {
        certificate_field_id: 0,
        certificate_id: 0,
        user_id: 1,
        field_name: name.into(),
        field_value: format!("value of {name}"),
        master_key: format!("key of {name}"),
        created_at: written(6),
        updated_at: written(6),
    };
    let fields = vec![field("email"), field("name")];
    let id = scene
        .store
        .insert_certificate_with_fields(&scene.auth, certificate, fields)
        .await
        .unwrap();
    let held = scene.store.find_certificate_fields(id).await.unwrap();
    let held: Vec<_> = held
        .iter()
        .map(|f| (&*f.field_name, &*f.field_value, &*f.master_key))
        .collect();
    let email = ("email", "value of email", "key of email");
    let name = ("name", "value of name", "key of name");
    assert_eq!(held, [email, name], "the fields the store holds");

    let active = Arc::new(scene.store.clone());
    let manager = WalletStorageManager::new(scene.auth.identity_key.clone(), Some(active), None);
    manager.make_available().await.unwrap();

    let mut columns = [
        "certificateId",
        "userId",
        "certType",
        "serialNumber",
        "certifier",
        "subject",
        "verifier",
        "revocationOutpoint",
        "signature",
        "createdAt",
        "updatedAt",
    ];
    columns.sort_unstable();
    for include_fields in [Some(true), Some(false), None] {
        let args = FindCertificatesArgs {
            types: Some(vec!["with fields".into()]),
            include_fields,
            ..Default::default()
        };
        let auth = &scene.auth;
        let local = scene.store.find_certificates(auth, args.clone()).await;
        let managed = manager.find_certificates(auth, args.clone()).await;
        let far = scene.client.find_certificates(auth, args).await;
        let local = serde_json::to_value(local.unwrap()).unwrap();
        println!("includeFields {include_fields:?}: {local}");
        assert_eq!(local.as_array().unwrap().len(), 1, "{include_fields:?}");
        assert_eq!(local[0]["certificateId"], id, "{include_fields:?}");
        let mut answered: Vec<&str> = local[0]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        answered.sort_unstable();
        assert_eq!(answered, columns, "{include_fields:?}");
        for (over, found) in [("the manager", managed), ("the client", far)] {
            let found = serde_json::to_value(found.unwrap()).unwrap();
            assert_eq!(found, local, "{include_fields:?} over {over}");
        }
    }
}

#[tokio::test]
async fn baskets_are_the_ones_the_filter_asks_for() {
    let mut scene = Scene::new().await;
    let all = [101, 102, 103, 104, 105, 106];
    for (said, base, asked) in bases(&all) {
        let args = FindOutputBasketsArgs {
            base,
            ..Default::default()
        };
        case!(
            scene,
            find_output_baskets(auth),
            "basketId",
            &said,
            &asked,
            args
        );
    }
    let none = FindOutputBasketsArgs::default;
    let named = |name: &str| Some(name.to_string());
    for (said, asked, args) in [
        (
            "userId",
            &all[..],
            FindOutputBasketsArgs {
                user_id: Some(1),
                ..none()
            },
        ),
        (
            "name",
            &[103],
            FindOutputBasketsArgs {
                name: named("basket 3"),
                ..none()
            },
        ),
        (
            "name, default",
            &[106],
            FindOutputBasketsArgs {
                name: named("default"),
                ..none()
            },
        ),
        (
            "name, of none",
            &[],
            FindOutputBasketsArgs {
                name: named("no such"),
                ..none()
            },
        ),
        (
            "every one",
            &[104],
            FindOutputBasketsArgs {
                base: FindSincePagedArgs {
                    since: Some(written(1)),
                    paged: Some(Paged {
                        limit: Some(5),
                        offset: Some(0),
                    }),
                    order_descending: Some(true),
                },
                user_id: Some(1),
                name: named("basket 4"),
            },
        ),
    ] {
        case!(
            scene,
            find_output_baskets(auth),
            "basketId",
            said,
            asked,
            args
        );
    }
    scene.over();
}

#[tokio::test]
async fn outputs_are_the_ones_the_filter_asks_for() {
    let mut scene = Scene::new().await;
    let all = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
    for (said, base, asked) in bases(&all) {
        let args = FindOutputsArgs {
            base,
            ..Default::default()
        };
        case!(scene, find_outputs(auth), "outputId", &said, &asked, args);
    }
    let none = FindOutputsArgs::default;
    for (said, asked, args) in [
        (
            "userId",
            &all[..],
            FindOutputsArgs {
                user_id: Some(1),
                ..none()
            },
        ),
        (
            "basketId",
            &[2, 4, 6, 8],
            FindOutputsArgs {
                basket_id: Some(102),
                ..none()
            },
        ),
        (
            "txid",
            &[1, 10],
            FindOutputsArgs {
                txid: Some(txid(1)),
                ..none()
            },
        ),
        (
            "vout",
            &[3, 6, 9],
            FindOutputsArgs {
                vout: Some(0),
                ..none()
            },
        ),
        (
            "txid, vout",
            &[10],
            FindOutputsArgs {
                txid: Some(txid(1)),
                vout: Some(7),
                ..none()
            },
        ),
        (
            "txid, vout, of none",
            &[],
            FindOutputsArgs {
                txid: Some(txid(1)),
                vout: Some(8),
                ..none()
            },
        ),
        (
            "noScript",
            &all,
            FindOutputsArgs {
                no_script: Some(true),
                ..none()
            },
        ),
        (
            "txStatus, empty",
            &all,
            FindOutputsArgs {
                tx_status: Some(vec![]),
                ..none()
            },
        ),
        (
            "txStatus, two",
            &[1, 6, 10],
            FindOutputsArgs {
                tx_status: Some(vec![
                    TransactionStatus::NoSend,
                    TransactionStatus::Completed,
                ]),
                ..none()
            },
        ),
        (
            "every one",
            &[1],
            FindOutputsArgs {
                base: FindSincePagedArgs {
                    since: Some(written(0)),
                    paged: Some(Paged {
                        limit: Some(5),
                        offset: Some(0),
                    }),
                    order_descending: Some(true),
                },
                user_id: Some(1),
                basket_id: Some(101),
                txid: Some(txid(1)),
                vout: Some(1),
                no_script: Some(false),
                tx_status: Some(vec![TransactionStatus::Completed]),
            },
        ),
    ] {
        case!(scene, find_outputs(auth), "outputId", said, asked, args);
    }
    for (id, status) in (1..).zip(STATUSES) {
        let said = format!("txStatus {}", status.as_str());
        let asked = if id == 1 { vec![1, 10] } else { vec![id] };
        let args = FindOutputsArgs {
            tx_status: Some(vec![status]),
            ..none()
        };
        case!(scene, find_outputs(auth), "outputId", &said, &asked, args);
    }
    scene.over();
}

#[tokio::test]
async fn proof_requests_are_the_ones_the_filter_asks_for() {
    let mut scene = Scene::new().await;
    let all: Vec<i64> = (1..=17).collect();
    for (said, base, asked) in bases(&all) {
        let args = FindProvenTxReqsArgs {
            base,
            ..Default::default()
        };
        case!(
            scene,
            find_proven_tx_reqs(),
            "provenTxReqId",
            &said,
            &asked,
            args
        );
    }
    let none = FindProvenTxReqsArgs::default;
    let two = || Some(vec![txid(13), txid(3)]);
    for (said, asked, args) in [
        (
            "status, empty",
            &all[..],
            FindProvenTxReqsArgs {
                status: Some(vec![]),
                ..none()
            },
        ),
        (
            "txids",
            &[3, 13],
            FindProvenTxReqsArgs {
                txids: two(),
                ..none()
            },
        ),
        (
            "txids, empty",
            &all,
            FindProvenTxReqsArgs {
                txids: Some(vec![]),
                ..none()
            },
        ),
        (
            "every one",
            &[13],
            FindProvenTxReqsArgs {
                base: FindSincePagedArgs {
                    since: Some(written(1)),
                    paged: Some(Paged {
                        limit: Some(5),
                        offset: Some(0),
                    }),
                    order_descending: Some(true),
                },
                status: Some(vec![
                    ProvenTxReqStatus::NoSend,
                    ProvenTxReqStatus::DoubleSpend,
                ]),
                txids: two(),
            },
        ),
    ] {
        case!(
            scene,
            find_proven_tx_reqs(),
            "provenTxReqId",
            said,
            asked,
            args
        );
    }
    for (id, status) in (1..).zip(REQUESTS) {
        let said = format!("status {status:?}");
        let args = FindProvenTxReqsArgs {
            status: Some(vec![status]),
            ..none()
        };
        case!(
            scene,
            find_proven_tx_reqs(),
            "provenTxReqId",
            &said,
            &[id],
            args
        );
    }
    scene.over();
}

#[tokio::test]
async fn transactions_are_the_ones_the_filter_asks_for() {
    let mut scene = Scene::new().await;
    let all = [1, 2, 3, 4, 5, 6, 7, 8, 9];
    for (said, base, asked) in bases(&all) {
        let args = FindTransactionsArgs {
            base,
            ..Default::default()
        };
        case!(
            scene,
            find_transactions(),
            "transactionId",
            &said,
            &asked,
            args
        );
    }
    let none = FindTransactionsArgs::default;
    for (said, asked, args) in [
        (
            "status, empty",
            &all[..],
            FindTransactionsArgs {
                status: Some(vec![]),
                ..none()
            },
        ),
        (
            "noRawTx",
            &all,
            FindTransactionsArgs {
                no_raw_tx: Some(true),
                ..none()
            },
        ),
        (
            "every one",
            &[7, 6],
            FindTransactionsArgs {
                base: FindSincePagedArgs {
                    since: Some(written(1)),
                    paged: Some(Paged {
                        limit: Some(5),
                        offset: Some(0),
                    }),
                    order_descending: Some(true),
                },
                status: Some(vec![
                    TransactionStatus::Completed,
                    TransactionStatus::NoSend,
                    TransactionStatus::NonFinal,
                ]),
                no_raw_tx: Some(false),
            },
        ),
    ] {
        case!(
            scene,
            find_transactions(),
            "transactionId",
            said,
            asked,
            args
        );
    }
    for (id, status) in (1..).zip(STATUSES) {
        let said = format!("status {}", status.as_str());
        let args = FindTransactionsArgs {
            status: Some(vec![status]),
            ..none()
        };
        case!(
            scene,
            find_transactions(),
            "transactionId",
            &said,
            &[id],
            args
        );
    }
    scene.over();
}

/// The rows of `find_transactions`, over the store and over the client: what
/// each holds, and what is not its own.
#[tokio::test]
async fn a_found_transaction_is_its_whole_row() {
    let mut scene = Scene::new().await;
    let to = scene.store.writer();
    // 1 is proven and leaves its bytes to its proof's row; 2 holds another
    // transaction's, its request its own; 9 holds a reference that is none.
    sqlx::query("INSERT INTO proven_txs (proven_tx_id, txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) VALUES (40, ?, 100, 1, '', '', x'', ?)")
        .bind(txid(1)).bind(transaction(1).1).execute(to).await.unwrap();
    for change in [
        "UPDATE transactions SET proven_tx_id = 40, raw_tx = NULL WHERE transaction_id = 1",
        "UPDATE transactions SET raw_tx = (SELECT raw_tx FROM transactions WHERE transaction_id = 3) WHERE transaction_id = 2",
        "UPDATE transactions SET reference = x'ff' WHERE transaction_id = 9",
    ] {
        sqlx::query(change).execute(to).await.unwrap();
    }
    let args = FindTransactionsArgs::default();
    let found = scene.store.find_transactions(args.clone()).await.unwrap();
    for row in &found {
        let id = row.transaction_id;
        let named = id != UNSIGNED;
        assert_eq!(row.user_id, 1);
        assert_eq!(row.txid, named.then(|| txid(id)), "{id}");
        assert_eq!(row.raw_tx, named.then(|| transaction(id).1), "{id}");
        assert_eq!(row.input_beef, Some(vec![1, 2]), "{id}");
        assert_eq!(row.status, STATUSES[usize::try_from(id - 1).unwrap()]);
        assert_eq!(row.reference, format!("reference {id}"));
        assert_eq!(row.description, format!("action {id}"));
        assert_eq!((row.satoshis, row.version, row.lock_time), (-id, 2, id));
        assert_eq!(row.is_outgoing, id % 2 == 1);
        assert_eq!(row.proof_txid, (id == 1).then(|| txid(1)));
        assert_eq!(row.updated_at, written(id));
    }
    let read = [1, 2, 3, 4, 5, 6, 7, 8];
    case!(
        scene,
        find_transactions(),
        "transactionId",
        "whole rows",
        &read,
        args
    );

    let args = FindTransactionsArgs {
        no_raw_tx: Some(true),
        ..Default::default()
    };
    for row in scene.store.find_transactions(args.clone()).await.unwrap() {
        assert_eq!((row.raw_tx, row.input_beef), (None, None));
    }
    case!(
        scene,
        find_transactions(),
        "transactionId",
        "noRawTx",
        &read,
        args
    );

    let paged = Some(Paged {
        limit: None,
        offset: Some(5),
    });
    let base = FindSincePagedArgs {
        paged,
        ..Default::default()
    };
    let args = FindTransactionsArgs {
        base,
        ..Default::default()
    };
    case!(
        scene,
        find_transactions(),
        "transactionId",
        "an offset alone",
        &read[5..],
        args
    );
    scene.over();
}
