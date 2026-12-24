//! A `WalletStorageManager` acts for its own identity alone, under the
//! number its active store gives that identity. Two users are numbered
//! crosswise on the two stores: whatever auth a caller hands a door, no row
//! of the other user is read or written. In-memory stores, a mock
//! broadcaster; nothing touches the network.
#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;
mod sync_support;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::{
    AbortActionArgs, BasketInsertion, CreateActionArgs, CreateActionOutput, InternalizeActionArgs,
    InternalizeOutput, ListActionsArgs, ListCertificatesArgs, ListOutputsArgs, Outpoint,
    RelinquishCertificateArgs, RelinquishOutputArgs, WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::storage::entities::{TableCertificate, TableCertificateField};
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{
    BroadcastOutcome, PostBeefResult, PostTxResultForTxid, StorageSqlx, Wallet,
    WalletStorageManager,
};

use sync_support::{at, count, exec, refusal, seed_all, store, ALICE, BOB, DST, SRC};

const DENIED: &str = "Access denied: Identity key mismatch";

/// Stores A and B. A gives `one` and `two` the ids 1 and 2; B holds `one`
/// alone, under the id 2, so a sync into it is taken, and [`joins`] brings
/// `two` to it under the id 1. Every row names A.
async fn crosswise(one: &str, two: &str) -> [Arc<StorageSqlx>; 2] {
    let (a, b) = (store(SRC).await, store(DST).await);
    exec(
        &b,
        "INSERT INTO sqlite_sequence (name, seq) VALUES ('users', 1)",
    )
    .await;
    for (s, identity, id) in [(&a, one, 1), (&a, two, 2), (&b, one, 2)] {
        let (user, _) = s.find_or_insert_user(identity).await.unwrap();
        assert_eq!(user.user_id, id);
        s.update_user_active_storage(id, SRC).await.unwrap();
    }
    [a, b]
}

/// `identity` comes to `s` under the id 1.
async fn joins(s: &StorageSqlx, identity: &str) {
    exec(
        s,
        &format!("INSERT INTO users (user_id, identity_key) VALUES (1, '{identity}')"),
    )
    .await;
    let (user, new) = s.find_or_insert_user(identity).await.unwrap();
    assert_eq!((user.user_id, new), (1, false));
    s.update_user_active_storage(1, SRC).await.unwrap();
}

fn manager(identity: &str, stores: &[Arc<StorageSqlx>; 2]) -> WalletStorageManager {
    WalletStorageManager::new(
        identity.to_string(),
        Some(stores[0].clone() as Arc<dyn MonitorStorage>),
        Some(vec![stores[1].clone() as Arc<dyn MonitorStorage>]),
    )
}

/// An action of `user_id` that can still be aborted.
async fn unsigned(s: &StorageSqlx, user_id: i64, reference: &str) {
    exec(
        s,
        &format!(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
             version, lock_time, description, created_at, updated_at) VALUES ({user_id}, \
             'unsigned', '{reference}', 1, 5, 1, 0, 'desc', '2026-01-01 00:00:00', \
             '2026-01-01 00:00:00')"
        ),
    )
    .await;
}

/// Every row of `user_id` a door can change, as one text.
async fn rows_of(s: &StorageSqlx, user_id: i64) -> String {
    let mut out = String::new();
    for (table, columns) in [
        ("transactions", "reference || status"),
        (
            "outputs",
            "txid || vout || spendable || ifnull(basket_id, '-') || ifnull(spent_by, '-')",
        ),
        ("output_baskets", "name || is_deleted"),
        ("tx_labels", "label"),
        ("certificates", "serial_number || type || is_deleted"),
        ("certificate_fields", "field_name || field_value"),
    ] {
        let sql = format!(
            "SELECT ifnull(group_concat(v, ','), '') FROM (SELECT {columns} AS v FROM {table} WHERE user_id = {user_id} ORDER BY 1)"
        );
        let text: String = ::sqlx::query_scalar(::sqlx::AssertSqlSafe(sql))
            .fetch_one(s.pool())
            .await
            .unwrap();
        out.push_str(&format!("{table}: {text}\n"));
    }
    out
}

fn list_actions() -> ListActionsArgs {
    ListActionsArgs {
        labels: vec![],
        label_query_mode: None,
        include_labels: None,
        include_inputs: None,
        include_input_source_locking_scripts: None,
        include_input_unlocking_scripts: None,
        include_outputs: None,
        include_output_locking_scripts: None,
        limit: Some(100),
        offset: None,
        seek_permission: None,
    }
}

fn list_outputs(basket: &str) -> ListOutputsArgs {
    ListOutputsArgs {
        basket: basket.to_string(),
        tags: None,
        tag_query_mode: None,
        include: None,
        include_custom_instructions: None,
        include_tags: None,
        include_labels: None,
        limit: Some(100),
        offset: None,
        seek_permission: None,
    }
}

fn create(satoshis: u64) -> CreateActionArgs {
    CreateActionArgs {
        description: "a payment by a caller".to_string(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![CreateActionOutput {
            locking_script: common::other_lock().to_binary(),
            satoshis,
            output_description: "a payment".to_string(),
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

fn insertion() -> InternalizeOutput {
    InternalizeOutput {
        output_index: 0,
        protocol: "basket insertion".to_string(),
        payment_remittance: None,
        insertion_remittance: Some(BasketInsertion {
            basket: "presented".to_string(),
            custom_instructions: None,
            tags: None,
        }),
    }
}

fn certificate(user_id: i64, serial: &str) -> TableCertificate {
    TableCertificate {
        certificate_id: 0,
        user_id,
        cert_type: "t".into(),
        serial_number: serial.into(),
        certifier: "c".into(),
        subject: "s".into(),
        verifier: None,
        revocation_outpoint: "o.0".into(),
        signature: "sig".into(),
        created_at: at(0),
        updated_at: at(0),
    }
}

fn field(user_id: i64, certificate_id: i64) -> TableCertificateField {
    TableCertificateField {
        certificate_field_id: 0,
        certificate_id,
        user_id,
        field_name: format!("extra-{certificate_id}"),
        field_value: "v".into(),
        master_key: "k".into(),
        created_at: at(0),
        updated_at: at(0),
    }
}

/// One call of every door that carries an auth, `auth` in hand: the door's
/// name and its refusal, or the rows it answered.
async fn every_door(
    mgr: &WalletStorageManager,
    auth: &AuthId,
    bobs: &str,
    round: usize,
) -> Vec<(&'static str, String)> {
    let uid = auth.user_id.unwrap_or(2);
    let named = |r: bsv_wallet_toolbox_rs::Result<Vec<String>>| match r {
        Ok(v) => format!("{v:?}"),
        Err(e) => e.to_string(),
    };
    let mut out = Vec::new();
    let r = mgr.list_actions(auth, list_actions()).await;
    out.push((
        "listActions",
        named(r.map(|r| r.actions.iter().map(|a| a.txid.to_string()).collect())),
    ));
    for basket in ["abk", "bbk"] {
        let r = mgr.list_outputs(auth, list_outputs(basket)).await;
        out.push((
            "listOutputs",
            named(r.map(|r| r.outputs.iter().map(|o| o.outpoint.to_string()).collect())),
        ));
    }
    let r = mgr
        .list_certificates(
            auth,
            ListCertificatesArgs {
                certifiers: vec![],
                types: vec![],
                limit: Some(100),
                offset: None,
                privileged: None,
                privileged_reason: None,
            },
        )
        .await;
    out.push((
        "listCertificates",
        named(r.map(|r| {
            r.certificates
                .iter()
                .map(|c| c.certificate.certificate_type.clone())
                .collect()
        })),
    ));
    let user_id = Some(uid);
    let args = FindCertificatesArgs {
        user_id,
        ..Default::default()
    };
    let r = mgr.find_certificates(auth, args).await;
    out.push((
        "findCertificates",
        named(r.map(|r| r.iter().map(|c| c.cert_type.clone()).collect())),
    ));
    let args = FindOutputBasketsArgs {
        user_id,
        ..Default::default()
    };
    let r = mgr.find_output_baskets(auth, args).await;
    out.push((
        "findOutputBaskets",
        named(r.map(|r| r.iter().map(|b| b.name.clone()).collect())),
    ));
    let args = FindOutputsArgs {
        user_id,
        ..Default::default()
    };
    let r = mgr.find_outputs(auth, args).await;
    out.push((
        "findOutputs",
        named(r.map(|r| r.iter().map(|o| o.txid.clone()).collect())),
    ));
    let args = AbortActionArgs {
        reference: "bob-unsigned".to_string(),
    };
    out.push(("abortAction", refusal(&mgr.abort_action(auth, args).await)));
    out.push((
        "createAction",
        refusal(&mgr.create_action(auth, create(700)).await),
    ));
    let args = StorageProcessActionArgs {
        is_new_tx: true,
        is_send_with: false,
        is_no_send: false,
        is_delayed: true,
        reference: Some("bob-unsigned".to_string()),
        txid: Some("ab".repeat(32)),
        // One whole transaction, whose txid is not the one named.
        raw_tx: Some(vec![1, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
        send_with: vec![],
    };
    out.push((
        "processAction",
        refusal(&mgr.process_action(auth, args).await),
    ));
    let (tx, _) = common::beef_paying(common::other_lock());
    let args = InternalizeActionArgs {
        tx,
        outputs: vec![insertion()],
        description: "an output to hold".to_string(),
        labels: None,
        seek_permission: None,
    };
    out.push((
        "internalizeAction",
        refusal(&mgr.internalize_action(auth, args).await),
    ));
    let serial = format!("written-{round}");
    let r = mgr
        .insert_certificate(auth, certificate(uid, &serial))
        .await;
    out.push(("insertCertificate", refusal(&r)));
    let r = mgr
        .insert_certificate_with_fields(
            auth,
            certificate(uid, &format!("{serial}-with")),
            vec![field(uid, 0)],
        )
        .await;
    out.push(("insertCertificateWithFields", refusal(&r)));
    let stored = r.unwrap_or(1);
    let r = mgr.insert_certificate_field(auth, field(uid, stored)).await;
    out.push(("insertCertificateField", refusal(&r)));
    let args = RelinquishCertificateArgs {
        certificate_type: "bty".to_string(),
        serial_number: "sn".to_string(),
        certifier: "ce".to_string(),
    };
    out.push((
        "relinquishCertificate",
        refusal(&mgr.relinquish_certificate(auth, args).await),
    ));
    let args = RelinquishOutputArgs {
        basket: "bbk".to_string(),
        output: Outpoint::new(bsv_rs::Txid::from_hex(bobs).unwrap(), 0),
    };
    out.push((
        "relinquishOutput",
        refusal(&mgr.relinquish_output(auth, args).await),
    ));
    let taken = BroadcastOutcome::Success;
    let r = mgr
        .update_transaction_status_after_broadcast(auth, bobs, &taken)
        .await;
    out.push(("updateTransactionStatusAfterBroadcast", refusal(&r)));
    let r = mgr
        .update_transaction_status_after_post(auth, bobs, &taken, &[], None)
        .await;
    out.push(("updateTransactionStatusAfterPost", refusal(&r)));
    let r = WalletStorageWriter::review_status(mgr, auth, at(0)).await;
    out.push(("reviewStatus", refusal(&r)));
    let purge = PurgeParams {
        max_age_days: 1,
        purge_completed: false,
        purge_failed: false,
    };
    let r = WalletStorageWriter::purge_data(mgr, auth, purge).await;
    out.push(("purgeData", refusal(&r)));
    out
}

/// After `set_active(B)`, where Alice's old number is Bob's: a call under
/// Alice's identity, with the number of either store, another number or
/// none, reads and writes Alice's rows alone; a call under Bob's identity is
/// refused at every door, by the number of either store.
#[tokio::test]
async fn no_door_reads_or_writes_a_row_of_another_user_after_a_switch() {
    let stores = crosswise(ALICE, BOB).await;
    let alices = seed_all(&stores[0], 1, 'a', true, true).await;
    let mgr = manager(ALICE, &stores);
    mgr.make_available().await.unwrap();
    let services = MockWalletServices::builder().post_beef_success().build();
    mgr.set_services(Arc::new(services)).await;
    mgr.set_active(DST).await.unwrap();
    joins(&stores[1], BOB).await;
    let bobs = seed_all(&stores[1], 1, 'b', true, true).await;
    // Bob's coin is one the wallet would fund an action with.
    exec(
        &stores[1],
        "UPDATE outputs SET provided_by = 'storage', spent_by = NULL, satoshis = 90000 \
         WHERE user_id = 1",
    )
    .await;
    unsigned(&stores[1], 1, "bob-unsigned").await;
    let before = rows_of(&stores[1], 1).await;

    let mut wrong = Vec::new();
    for (round, (identity, number)) in [
        (ALICE, Some(1)),
        (ALICE, Some(2)),
        (ALICE, Some(999)),
        (ALICE, None),
        (BOB, Some(1)),
        (BOB, Some(2)),
        (BOB, None),
    ]
    .into_iter()
    .enumerate()
    {
        let mut auth = AuthId::new(identity);
        auth.user_id = number;
        let who = if identity == ALICE { "alice" } else { "bob" };
        for (door, answer) in every_door(&mgr, &auth, &bobs, round).await {
            println!("WITNESS {who} {number:?} {door}: {answer}");
            let holds = if identity == BOB {
                answer == DENIED
            } else {
                match door {
                    "listActions" | "findOutputs" => {
                        answer.contains(&alices) && !answer.contains(&bobs)
                    }
                    "listOutputs" => !answer.contains(&bobs),
                    "listCertificates" | "findCertificates" => {
                        answer.contains("aty") && !answer.contains("bty")
                    }
                    "findOutputBaskets" => answer.contains("abk") && !answer.contains("bbk"),
                    "abortAction"
                    | "updateTransactionStatusAfterBroadcast"
                    | "updateTransactionStatusAfterPost" => answer.contains("not found"),
                    "processAction" => answer.contains("txid mismatch"),
                    "createAction" => answer.contains("Insufficient funds"),
                    "relinquishCertificate" => answer.contains("must exist and be unique"),
                    "relinquishOutput" => answer != DENIED,
                    // A caller that names no number may write no row that
                    // names one but the active's.
                    _ => answer == "ok",
                }
            };
            if !holds {
                wrong.push(format!("{who} {number:?} {door}: {answer}"));
            }
        }
    }
    let after = rows_of(&stores[1], 1).await;
    println!("WITNESS bob's rows on B\n{before}then\n{after}");
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert_eq!(before, after);
}

/// A certificate row, or a field's, that names a user other than its
/// caller's own is refused: the manager does not take it as its user's.
#[tokio::test]
async fn a_row_that_names_another_user_is_refused() {
    let stores = crosswise(ALICE, BOB).await;
    let mgr = manager(ALICE, &stores);
    mgr.make_available().await.unwrap();
    mgr.set_active(DST).await.unwrap();
    joins(&stores[1], BOB).await;
    // Alice's number on A; the rows carry Bob's, Alice's own on B.
    let auth = AuthId::with_user_id(ALICE, 1);
    let one = refusal(&mgr.insert_certificate(&auth, certificate(2, "x")).await);
    let two = refusal(&mgr.insert_certificate_field(&auth, field(2, 1)).await);
    let three = refusal(
        &mgr.insert_certificate_with_fields(&auth, certificate(1, "y"), vec![field(2, 0)])
            .await,
    );
    let written = count(&stores[1], "SELECT COUNT(*) FROM certificates").await;
    println!("WITNESS {one}; {two}; {three}; rows written {written}");
    let certificate = "Access denied: Certificate user_id does not match auth";
    let field = "Access denied: Certificate field user_id does not match auth";
    assert_eq!([&one, &two, &three], [certificate, field, field]);
    assert_eq!(written, 0);
}

/// One instance's refusal of `txid`, in its words.
fn refusing(name: &str, txid: &str, words: &str) -> MockWalletServices {
    MockWalletServices::builder()
        .post_beef_response(MockResponse::Success(vec![PostBeefResult {
            name: name.to_string(),
            status: "error".to_string(),
            txid_results: vec![PostTxResultForTxid {
                txid: txid.to_string(),
                status: "rejected".to_string(),
                double_spend: false,
                orphan_mempool: false,
                competing_txs: None,
                data: Some(words.to_string()),
                service_error: false,
                block_hash: None,
                block_height: None,
                notes: vec![],
            }],
            error: None,
            notes: vec![],
        }]))
        .build()
}

/// Two wallets present one transaction on B, where the number Alice's wallet
/// was built with is Bob's: the refusal each reads quotes the words its own
/// post drew, whether Alice's manager was opened on B or switched to it.
#[tokio::test]
async fn a_refusal_quotes_the_words_of_the_callers_own_post_after_a_switch() {
    for switched in [false, true] {
        let (alice, bob) = (PrivateKey::random(), PrivateKey::random());
        let (alice_id, bob_id) = (alice.public_key().to_hex(), bob.public_key().to_hex());
        let stores = crosswise(&alice_id, &bob_id).await;
        if !switched {
            joins(&stores[1], &bob_id).await;
            for s in &stores {
                for id in [1, 2] {
                    s.update_user_active_storage(id, DST).await.unwrap();
                }
            }
        }
        let (tx, txid) = common::beef_paying(common::other_lock());
        let mgr = manager(&alice_id, &stores);
        mgr.make_available().await.unwrap();
        let alices = Wallet::new(Some(alice), mgr, refusing("arcade", &txid, "ALICE-WORDS"))
            .await
            .unwrap();
        if switched {
            alices.storage().set_active(DST).await.unwrap();
            joins(&stores[1], &bob_id).await;
        }
        assert_eq!(alices.storage().get_active_store().await.unwrap(), DST);
        let on_b = stores[1].as_ref().clone();
        let bobs = Wallet::new(Some(bob), on_b, refusing("node", &txid, "BOB-WORDS"))
            .await
            .unwrap();
        let args = || common::args(tx.clone(), insertion());
        let origin = Some("test.local");
        let bob_reads = refusal_text(bobs.internalize_action(args(), origin).await);
        // The store's services are the last wallet's: hand Alice's back.
        let services = Arc::new(refusing("arcade", &txid, "ALICE-WORDS"));
        alices.storage().set_services(services).await;
        let alice_reads = refusal_text(alices.internalize_action(args(), origin).await);
        println!("WITNESS switched {switched}: alice reads {alice_reads}; bob reads {bob_reads}");
        assert!(alice_reads.contains("ALICE-WORDS") && !alice_reads.contains("BOB-WORDS"));
        assert!(bob_reads.contains("BOB-WORDS") && !bob_reads.contains("ALICE-WORDS"));
    }
}

fn refusal_text(r: bsv_rs::Result<bsv_rs::wallet::InternalizeActionResult>) -> String {
    match r {
        Ok(r) => format!("{r:?}"),
        Err(e) => e.to_string(),
    }
}
