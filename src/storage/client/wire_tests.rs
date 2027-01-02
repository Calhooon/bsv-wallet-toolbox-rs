//! Reference response names, through the client's actual deserializer.

use super::{StorageClient, ValidCreateActionArgs};
use crate::error::Error;
use crate::storage::traits::*;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::{
    CreateActionArgs, CreateActionOutput, ListOutputsArgs, ListOutputsResult, Outpoint,
    OutputInclude, ProtoWallet,
};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};

#[test]
fn create_input_beef_has_the_reference_name_only() {
    let args = CreateActionArgs {
        description: "wire scene".into(),
        input_beef: Some(vec![0, 128, 255]),
        inputs: None,
        outputs: None,
        lock_time: None,
        version: None,
        labels: None,
        options: None,
    };
    let value = serde_json::to_value(ValidCreateActionArgs::from(args)).unwrap();
    assert_eq!(value["inputBEEF"], json!([0, 128, 255]));
    assert!(value.get("inputBeef").is_none());
}

macro_rules! renamed_entity_field {
    ($test:ident, $entity:literal, $old:literal, $new:literal) => {
        #[test]
        fn $test() {
            let mut params = vec![json!({}), json!({$entity: [{$old: "sentinel"}]})];
            super::wire::request_params("processSyncChunk", &mut params);
            let row = &params[1][$entity][0];
            assert_eq!(row[$new], "sentinel");
            assert!(row.get($old).is_none());
        }
    };
}

renamed_entity_field!(
    created_at_uses_reference_name,
    "outputs",
    "createdAt",
    "created_at"
);
renamed_entity_field!(
    updated_at_uses_reference_name,
    "outputs",
    "updatedAt",
    "updated_at"
);
renamed_entity_field!(
    certificate_type_uses_reference_name,
    "certificates",
    "certType",
    "type"
);
renamed_entity_field!(
    transaction_beef_uses_reference_name,
    "transactions",
    "inputBeef",
    "inputBEEF"
);
renamed_entity_field!(
    proof_request_beef_uses_reference_name,
    "provenTxReqs",
    "inputBeef",
    "inputBEEF"
);
renamed_entity_field!(
    output_type_uses_reference_name,
    "outputs",
    "outputType",
    "type"
);
renamed_entity_field!(
    desired_utxos_uses_reference_name,
    "outputBaskets",
    "numberOfDesiredUtxos",
    "numberOfDesiredUTXOs"
);
renamed_entity_field!(
    desired_value_uses_reference_name,
    "outputBaskets",
    "minimumDesiredUtxoValue",
    "minimumDesiredUTXOValue"
);
renamed_entity_field!(
    label_id_uses_reference_name,
    "txLabels",
    "labelId",
    "txLabelId"
);
renamed_entity_field!(
    label_map_id_uses_reference_name,
    "txLabelMaps",
    "labelId",
    "txLabelId"
);
renamed_entity_field!(
    tag_id_uses_reference_name,
    "outputTags",
    "tagId",
    "outputTagId"
);
renamed_entity_field!(
    tag_map_id_uses_reference_name,
    "outputTagMaps",
    "tagId",
    "outputTagId"
);
renamed_entity_field!(
    commission_script_uses_reference_name,
    "commissions",
    "payerLockingScript",
    "lockingScript"
);

#[test]
fn certificate_filters_use_partial_even_without_a_filter() {
    for method in ["findCertificatesAuth", "findOutputBaskets"] {
        for fields in [json!({"userId": 7}), json!({"userId": null})] {
            let mut params = vec![json!({}), fields.clone()];
            super::wire::request_params(method, &mut params);
            assert!(params[1].get("userId").is_none());
            assert!(params[1]["partial"].is_object());
            if fields["userId"].is_null() {
                assert_eq!(params[1]["partial"], json!({}));
            } else {
                assert_eq!(params[1]["partial"]["userId"], 7);
            }
        }
    }
}

#[test]
fn basket_name_filter_is_nested() {
    let mut params = vec![json!({}), json!({"name": "basket"})];
    super::wire::request_params("findOutputBaskets", &mut params);
    assert_eq!(params[1]["partial"]["name"], "basket");
    assert!(params[1].get("name").is_none());
}

#[test]
fn transaction_status_spellings_are_the_references() {
    let mut params = vec![
        json!({}),
        json!({"txStatus": ["noSend", "nonFinal", "completed"]}),
    ];
    super::wire::request_params("findOutputsAuth", &mut params);
    assert_eq!(
        params[1]["txStatus"],
        json!(["nosend", "nonfinal", "completed"])
    );
    let mut params = vec![
        json!({}),
        json!({"transactions": [{"status": "noSend"}, {"status": "nonFinal"}]}),
    ];
    super::wire::request_params("processSyncChunk", &mut params);
    assert_eq!(params[1]["transactions"][0]["status"], "nosend");
    assert_eq!(params[1]["transactions"][1]["status"], "nonfinal");
}

#[test]
fn wire_adapters_do_not_rename_application_data_or_embedded_sdk_types() {
    for method in [
        "processAction",
        "createAction",
        "internalizeAction",
        "listCertificates",
    ] {
        let original = vec![
            json!({}),
            json!({"type": "application", "createdAt": "opaque",
            "options": {"returnTxidOnly": true, "knownTxids": [[1]], "sendWith": [[2]]},
            "tx": "0080ff", "certificateType": "unchanged", "customInstructions": "inputBeef"}),
        ];
        let mut params = original.clone();
        super::wire::request_params(method, &mut params);
        assert_eq!(params, original, "{method}");
    }
}

async fn reply(
    result: Value,
) -> (
    mockito::ServerGuard,
    mockito::Mock,
    StorageClient<ProtoWallet>,
) {
    let mut server = mockito::Server::new_async().await;
    let mock = server
        .mock("POST", "/")
        .with_body(json!({"jsonrpc": "2.0", "id": 1, "result": result}).to_string())
        .expect(1)
        .create_async()
        .await;
    let wallet = ProtoWallet::new(Some(PrivateKey::from_bytes(&[7; 32]).unwrap()));
    let client = StorageClient::new_unauthenticated(wallet, server.url());
    (server, mock, client)
}

fn date() -> DateTime<Utc> {
    "2026-01-02T03:04:05Z".parse().unwrap()
}

fn sync_args() -> RequestSyncChunkArgs {
    RequestSyncChunkArgs {
        from_storage_identity_key: "source".into(),
        to_storage_identity_key: "destination".into(),
        identity_key: "user".into(),
        since: None,
        max_rough_size: 1000,
        max_items: 10,
        offsets: vec![],
    }
}

#[tokio::test]
async fn create_result_accepts_reference_type_and_keeps_legacy_name() {
    for field in ["type", "inputType"] {
        let (_server, mock, client) = reply(json!({"inputs": [{field: "P2PKH"}]})).await;
        let result = client
            .create_action(
                &AuthId::new("user"),
                CreateActionArgs {
                    description: "wire scene".into(),
                    input_beef: None,
                    inputs: None,
                    outputs: Some(vec![CreateActionOutput {
                        locking_script: vec![81],
                        satoshis: 1,
                        output_description: "wire output".into(),
                        basket: None,
                        custom_instructions: None,
                        tags: None,
                    }]),
                    lock_time: None,
                    version: None,
                    labels: None,
                    options: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(result.inputs[0].input_type, "P2PKH", "{field}");
        mock.assert_async().await;
    }
}

#[tokio::test]
async fn outputs_accept_reference_type_and_keep_legacy_name() {
    for field in ["type", "outputType"] {
        let (_server, mock, client) = reply(json!([{field: "P2PKH"}])).await;
        let result = client
            .find_outputs(&AuthId::new("user"), FindOutputsArgs::default())
            .await
            .unwrap();
        assert_eq!(result[0].output_type, "P2PKH", "{field}");
        mock.assert_async().await;
    }
}

#[tokio::test]
async fn proof_requests_accept_reference_beef_and_keep_legacy_name() {
    for field in ["inputBEEF", "inputBeef"] {
        let (_server, mock, client) = reply(json!([{field: [0, 128, 255]}])).await;
        let result = client
            .find_proven_tx_reqs(FindProvenTxReqsArgs::default())
            .await
            .unwrap();
        assert_eq!(
            result[0].input_beef.as_deref(),
            Some([0, 128, 255].as_slice()),
            "{field}"
        );
        mock.assert_async().await;
    }
}

#[tokio::test]
async fn transactions_accept_reference_beef_and_keep_legacy_name() {
    for field in ["inputBEEF", "inputBeef"] {
        let (_server, mock, client) = reply(json!([{field: [0, 128, 255]}])).await;
        let result = client
            .find_transactions(FindTransactionsArgs::default())
            .await
            .unwrap();
        assert_eq!(
            result[0].input_beef.as_deref(),
            Some([0, 128, 255].as_slice()),
            "{field}"
        );
        mock.assert_async().await;
    }
}

#[tokio::test]
async fn a_transactions_empty_txid_stays_empty_and_a_null_or_absent_one_is_none() {
    for (row, txid) in [
        (json!({"txid": ""}), Some("")),
        (json!({"txid": null}), None),
        (json!({}), None),
    ] {
        let (_server, mock, client) = reply(json!([row])).await;
        let found = client.find_transactions(FindTransactionsArgs::default());
        assert_eq!(found.await.unwrap()[0].txid.as_deref(), txid, "{row}");
        mock.assert_async().await;
    }
}

#[tokio::test]
async fn sync_accepts_reference_entity_names_and_keeps_legacy_names() {
    for (beef_field, output_field) in [("inputBEEF", "type"), ("inputBeef", "outputType")] {
        let (_server, mock, client) = reply(json!({
            "fromStorageIdentityKey": "source", "toStorageIdentityKey": "destination",
            "userIdentityKey": "user", "transactions": [{beef_field: [0, 128, 255]}],
            "provenTxReqs": [{beef_field: [1, 2, 255]}], "outputs": [{output_field: "P2PKH"}]
        }))
        .await;
        let result = client.get_sync_chunk(sync_args()).await.unwrap();
        assert_eq!(
            result.transactions.unwrap()[0].input_beef.as_deref(),
            Some([0, 128, 255].as_slice()),
            "{beef_field}"
        );
        assert_eq!(
            result.proven_tx_reqs.unwrap()[0].input_beef.as_deref(),
            Some([1, 2, 255].as_slice()),
            "{beef_field}"
        );
        assert_eq!(
            result.outputs.unwrap()[0].output_type,
            "P2PKH",
            "{output_field}"
        );
        mock.assert_async().await;
    }
}

#[tokio::test]
async fn sync_state_accepts_reference_when_and_keeps_legacy_name() {
    for field in ["when", "whenLastSyncStarted"] {
        let (_server, mock, client) = reply(json!({"isNew": false, "syncState": {
            "syncStateId": 1, "userId": 7, "storageIdentityKey": "source", "storageName": "wire store",
            "status": "success", "init": false, "refNum": "cmVm", "syncMap": "{}",
            field: date(), "created_at": date(), "updated_at": date()
        }})).await;
        let (state, is_new) = client
            .find_or_insert_sync_state(&AuthId::new("user"), "source", "wire store")
            .await
            .unwrap();
        assert!(!is_new);
        assert_eq!(state.when_last_sync_started, Some(date()), "{field}");
        mock.assert_async().await;
    }
}

#[tokio::test]
async fn sync_result_accepts_reference_max_updated_at_and_keeps_legacy_name() {
    for field in ["maxUpdated_at", "maxUpdatedAt"] {
        let (_server, mock, client) = reply(json!({
            "done": true, field: date(), "updates": 2, "inserts": 3
        }))
        .await;
        let result = client
            .process_sync_chunk(sync_args(), SyncChunk::default())
            .await
            .unwrap();
        assert!(result.done);
        assert_eq!(result.max_updated_at, Some(date()), "{field}");
        assert_eq!((result.updates, result.inserts), (2, 3));
        mock.assert_async().await;
    }
}

/// The arguments of the recorded `createAction` request, in the shape the
/// reference's client sends.
fn create_request() -> Value {
    let request = include_str!("../../../tests/fixtures/data/storage-wire/createAction.json");
    serde_json::from_str::<Value>(request).unwrap()["params"][1].take()
}

/// What a server answers the recorded request once `change` is made to it.
fn create_refusal(change: impl FnOnce(&mut Value)) -> String {
    let mut request = create_request();
    change(&mut request);
    match super::read_create_action_args(request) {
        Err(Error::ValidationError(text)) => text,
        other => panic!("not refused by name: {other:?}"),
    }
}

#[test]
fn an_outpoint_is_read_as_the_reference_sends_it_and_no_other_way() {
    let hex = "ab".repeat(32);
    for txid in [hex.clone(), hex.to_uppercase()] {
        for vout in [0, 1, u32::MAX] {
            let mut request = create_request();
            request["inputs"][0]["outpoint"] = json!({"txid": txid, "vout": vout});
            request["options"]["noSendChange"] = json!([{"txid": txid, "vout": vout}]);
            let read = super::read_create_action_args(request).unwrap();
            let text = Outpoint::from_string(&format!("{txid}.{vout}")).unwrap();
            assert_eq!(read.inputs.unwrap()[0].outpoint, text);
            let kept = read.options.unwrap().no_send_change.unwrap();
            assert_eq!(kept, std::slice::from_ref(&text));
            let mut params = [
                json!({}),
                json!({"inputs": [{"outpoint": text}], "options": {"noSendChange": [text]}}),
            ];
            super::wire::request_params("createAction", &mut params);
            let sent = json!({"txid": hex, "vout": vout});
            assert_eq!(params[1]["inputs"][0]["outpoint"], sent);
            assert_eq!(params[1]["options"]["noSendChange"], json!([sent]));
        }
    }
    for old in [
        json!(format!("{hex}.1")),
        json!(null),
        json!({"txid": hex}),
        json!({"txid": hex, "vout": "1"}),
        json!({"txid": hex, "vout": 4_294_967_296_u64}),
        json!({"txid": "ab", "vout": 1}),
    ] {
        let refusal = create_refusal(|request| request["inputs"][0]["outpoint"] = old.clone());
        assert!(
            refusal.starts_with("The inputs[0].outpoint parameter must be an object {txid, vout}"),
            "{old}: {refusal}"
        );
        let refusal = create_refusal(|request| {
            let kept = request["options"]["noSendChange"].as_array_mut().unwrap();
            kept.push(old.clone());
        });
        assert!(
            refusal.starts_with("The options.noSendChange[1] parameter must be an object"),
            "{old}: {refusal}"
        );
    }
}

#[test]
fn a_create_request_without_a_field_the_reference_always_sends_is_refused_by_its_name() {
    let mut names = 0;
    for (within, optional) in [
        ("", &["description", "inputBEEF"][..]),
        ("/options", &["trustSelf"]),
        (
            "/inputs/0",
            &["outpoint", "inputDescription", "unlockingScript"],
        ),
        (
            "/outputs/0",
            &[
                "lockingScript",
                "satoshis",
                "outputDescription",
                "basket",
                "customInstructions",
            ],
        ),
    ] {
        let fields = create_request().pointer(within).unwrap().clone();
        for field in fields.as_object().unwrap().keys() {
            if optional.contains(&field.as_str()) {
                continue;
            }
            let name = match within {
                "" => field.clone(),
                "/options" => format!("options.{field}"),
                _ => format!("{}[0].{field}", &within[1..within.len() - 2]),
            };
            let refusal = create_refusal(|request| {
                let holder = request.pointer_mut(within).unwrap();
                holder.as_object_mut().unwrap().remove(field);
            });
            assert!(
                refusal.starts_with(&format!("The {name} parameter must be a")),
                "{name}: {refusal}"
            );
            names += 1;
        }
    }
    assert_eq!(names, 13 + 8 + 2 + 1);
}

/// Each of the six flags sent wrong, for each kind of action, is refused by its
/// name. The scenes are what a client sends, `(scene, change to the recorded
/// request)`, each with the flags true in it.
#[test]
fn a_flag_that_contradicts_the_arguments_is_refused_by_its_name() {
    const FLAGS: [(&str, &str); 6] = [
        ("isNoSend", "options.noSend says"),
        ("isDelayed", "options.acceptDelayedBroadcast says"),
        ("isSendWith", "options.sendWith says"),
        ("isNewTx", "inputs, outputs and options.sendWith say"),
        ("isRemixChange", "inputs, outputs and options.sendWith say"),
        (
            "isSignAction",
            "options.signAndProcess and the inputs' unlocking scripts say",
        ),
    ];
    let unsigned = {
        let mut input = create_request()["inputs"][0].take();
        input.as_object_mut().unwrap().remove("unlockingScript");
        input
    };
    let signed = create_request()["inputs"][0].take();
    let scenes: [(&str, Value, &[&str]); 7] = [
        ("all signed", json!({}), &["isNewTx"]),
        ("outputs alone", json!({"inputs": []}), &["isNewTx"]),
        (
            "a remix",
            json!({"inputs": [], "outputs": []}),
            &["isNewTx", "isRemixChange"],
        ),
        (
            "sendWith alone",
            json!({"inputs": [], "outputs": [], "options": {"sendWith": ["cd".repeat(32)]}}),
            &["isSendWith"],
        ),
        (
            "signed later",
            json!({"options": {"signAndProcess": false}}),
            &["isNewTx", "isSignAction"],
        ),
        (
            "one input unsigned",
            json!({"inputs": [signed, unsigned]}),
            &["isNewTx", "isSignAction"],
        ),
        (
            "not sent, at once",
            json!({"options": {"noSend": true, "acceptDelayedBroadcast": false}}),
            &["isNewTx", "isNoSend"],
        ),
    ];
    for (scene, change, raised) in scenes {
        let mut honest = create_request();
        honest["options"]["sendWith"] = json!([]);
        honest["options"]["noSend"] = json!(false);
        for (field, value) in change.as_object().unwrap() {
            match value.as_object() {
                Some(options) => options
                    .iter()
                    .for_each(|(name, value)| honest["options"][name] = value.clone()),
                None => honest[field] = value.clone(),
            }
        }
        for (flag, _) in FLAGS {
            honest[flag] = json!(raised.contains(&flag));
        }
        honest["isDelayed"] = honest["options"]["acceptDelayedBroadcast"].clone();
        super::read_create_action_args(honest.clone()).unwrap_or_else(|e| panic!("{scene}: {e}"));
        for (flag, by) in FLAGS {
            let mut wrong = honest.clone();
            wrong[flag] = json!(honest[flag] == false);
            match super::read_create_action_args(wrong) {
                Err(Error::ValidationError(text)) => {
                    assert_eq!(text, format!("The {flag} parameter must be what {by}"));
                }
                other => panic!("{scene}, {flag} sent wrong: {other:?}"),
            }
        }
    }
}

/// Inputs that carry lengths and no script: a client that keeps its scripts
/// sends them so as one that signs later does. Either `isSignAction` is read,
/// and what the store is handed does not depend on it.
#[test]
fn a_sign_flag_the_arguments_do_not_tell_changes_nothing_the_store_is_handed() {
    let read = [false, true].map(|signs_later| {
        let mut request = create_request();
        let input = request["inputs"][0].as_object_mut().unwrap();
        input.remove("unlockingScript");
        request["isSignAction"] = json!(signs_later);
        serde_json::to_value(super::read_create_action_args(request).unwrap()).unwrap()
    });
    assert_eq!(read[0], read[1]);
}

#[test]
fn the_flags_are_the_references_for_each_kind_of_action() {
    let output = json!([{"lockingScript": "51", "satoshis": 1, "outputDescription": "output"}]);
    let input = |script: Value| {
        let mut input = json!({"outpoint": format!("{}.0", "ab".repeat(32)),
            "inputDescription": "input", "unlockingScriptLength": 1});
        if !script.is_null() {
            input["unlockingScript"] = script;
        }
        json!([input])
    };
    let named = json!({"sendWith": ["cd".repeat(32)]});
    // [isNewTx, isSendWith, isRemixChange, isSignAction]
    for (args, flags) in [
        (json!({}), [true, false, true, false]),
        (json!({"options": named}), [false, true, false, false]),
        (
            json!({"outputs": output, "options": named}),
            [true, true, false, false],
        ),
        (
            json!({"outputs": output, "options": {"signAndProcess": false}}),
            [true, false, false, true],
        ),
        (
            json!({"inputs": input(json!("51"))}),
            [true, false, false, false],
        ),
        (
            json!({"inputs": input(Value::Null)}),
            [true, false, false, true],
        ),
    ] {
        let mut whole = args.clone();
        whole["description"] = json!("wire scene");
        let args: CreateActionArgs = serde_json::from_value(whole).unwrap();
        let valid = ValidCreateActionArgs::from(args.clone());
        let derived = [
            valid.is_new_tx,
            valid.is_send_with,
            valid.is_remix_change,
            valid.is_sign_action,
        ];
        assert_eq!(derived, flags, "{args:?}");
        // What this client sends, this crate's reader takes.
        let mut params = [json!({}), serde_json::to_value(valid).unwrap()];
        super::wire::request_params("createAction", &mut params);
        let [_, sent] = params;
        super::read_create_action_args(sent).unwrap();
    }
}

/// The arguments of the recorded `listOutputs` request.
fn list_request() -> Value {
    let request = include_str!("../../../tests/fixtures/data/storage-wire/listOutputs.json");
    serde_json::from_str::<Value>(request).unwrap()["params"][1].take()
}

fn list_refusal(request: Value) -> String {
    match super::read_list_outputs_args(request) {
        Err(Error::ValidationError(text)) => text,
        other => panic!("not refused by name: {other:?}"),
    }
}

#[test]
fn a_list_request_is_read_as_the_reference_sends_it_and_no_other_way() {
    for include in [
        None,
        Some(OutputInclude::LockingScripts),
        Some(OutputInclude::EntireTransactions),
    ] {
        let mut asked = json!({"basket": "basket", "offset": -2});
        if let Some(include) = include {
            asked["include"] = json!(include);
        }
        let mut params = [json!({}), asked];
        super::wire::request_params("listOutputs", &mut params);
        let [_, sent] = params;
        assert!(sent.get("include").is_none());
        let scripts = include == Some(OutputInclude::LockingScripts);
        let transactions = include == Some(OutputInclude::EntireTransactions);
        assert_eq!(sent["includeLockingScripts"], scripts);
        assert_eq!(sent["includeTransactions"], transactions);
        let read = super::read_list_outputs_args(sent).unwrap();
        assert_eq!(read.include, include);
        assert_eq!((read.limit, read.offset), (Some(10), Some(-2)));
    }

    let mut old = list_request();
    old["include"] = json!("entire transactions");
    assert!(list_refusal(old).starts_with("The include parameter must be left out"));
    let mut both = list_request();
    both["includeLockingScripts"] = json!(true);
    assert!(list_refusal(both).starts_with("The includeTransactions parameter must be false"));
    let whole = list_request();
    for field in whole.as_object().unwrap().keys().filter(|f| *f != "basket") {
        let mut request = whole.clone();
        request.as_object_mut().unwrap().remove(field);
        let refusal = list_refusal(request);
        assert!(
            refusal.starts_with(&format!("The {field} parameter must be a")),
            "{refusal}"
        );
    }
}

fn list_args(include: Option<OutputInclude>) -> ListOutputsArgs {
    serde_json::from_value(json!({"basket": "basket", "include": include})).unwrap()
}

fn listed(vout: u32) -> Value {
    json!({"satoshis": 1, "spendable": true, "outpoint": format!("{}.{vout}", "ab".repeat(32))})
}

/// What the client says of an answer that lacks what it asked for.
fn lacks(answer: crate::Result<ListOutputsResult>) -> String {
    match answer {
        Err(Error::StorageError(text)) => text,
        other => panic!("returned as if whole: {other:?}"),
    }
}

const OLDER: &str = "it may read an older storage wire and need an upgrade";

#[tokio::test]
async fn a_store_that_reads_include_alone_never_answers_a_list_that_asks_for_more() {
    let mut server = mockito::Server::new_async().await;
    let mock = server
        .mock("POST", "/")
        .with_body_from_request(|request| {
            let request: Value = serde_json::from_slice(request.body().unwrap()).unwrap();
            let mut result = json!({"totalOutputs": 1, "outputs": [listed(0)]});
            match request["params"][1]["include"].as_str() {
                Some("locking scripts") => result["outputs"][0]["lockingScript"] = json!("51"),
                Some("entire transactions") => result["BEEF"] = json!([1, 2, 3]),
                _ => {}
            }
            let answer = json!({"jsonrpc": "2.0", "id": request["id"], "result": result});
            answer.to_string().into_bytes()
        })
        .expect(3)
        .create_async()
        .await;
    let wallet = ProtoWallet::new(Some(PrivateKey::from_bytes(&[7; 32]).unwrap()));
    let client = StorageClient::new_unauthenticated(wallet, server.url());
    let auth = AuthId::new("identity");
    let ask = |include| client.list_outputs(&auth, list_args(include));

    let plain = ask(None).await.unwrap();
    assert_eq!((plain.outputs.len(), plain.beef), (1, None));
    let coin = format!("{}.0", "ab".repeat(32));
    assert_eq!(
        lacks(ask(Some(OutputInclude::LockingScripts)).await),
        format!("the store did not answer the locking script asked for of output {coin}: {OLDER}")
    );
    assert_eq!(
        lacks(ask(Some(OutputInclude::EntireTransactions)).await),
        format!("the store did not answer the transactions asked for of 1 outputs: {OLDER}")
    );
    mock.assert_async().await;
}

#[tokio::test]
async fn a_list_answer_is_whole_when_each_output_has_what_was_asked() {
    const SCRIPTS: OutputInclude = OutputInclude::LockingScripts;
    const TRANSACTIONS: OutputInclude = OutputInclude::EntireTransactions;
    let with = |vout: u32, script: Value| {
        let mut output = listed(vout);
        output["lockingScript"] = script;
        output
    };
    for (include, outputs, beef, whole) in [
        // Nothing listed, so nothing to carry: no match, or a sum alone.
        (SCRIPTS, json!([]), None, true),
        (TRANSACTIONS, json!([]), None, true),
        (SCRIPTS, json!([with(0, json!("51"))]), None, true),
        // A script of no bytes is an answer.
        (SCRIPTS, json!([with(0, json!(""))]), None, true),
        (TRANSACTIONS, json!([listed(0)]), Some(json!([1])), true),
        (SCRIPTS, json!([with(0, Value::Null)]), None, false),
        // One output of the page is enough.
        (
            SCRIPTS,
            json!([with(0, json!("51")), listed(1)]),
            None,
            false,
        ),
        // The other include is no answer to this one.
        (SCRIPTS, json!([listed(0)]), Some(json!([1])), false),
        (TRANSACTIONS, json!([with(0, json!("51"))]), None, false),
        (TRANSACTIONS, json!([listed(0)]), Some(Value::Null), false),
    ] {
        let mut result = json!({"totalOutputs": 7, "outputs": outputs});
        if let Some(beef) = beef {
            result["BEEF"] = beef;
        }
        let (_server, _mock, client) = reply(result.clone()).await;
        let args = list_args(Some(include));
        let answer = client.list_outputs(&AuthId::new("identity"), args).await;
        match whole {
            true => assert_eq!(answer.unwrap().total_outputs, 7, "{result}"),
            false => assert!(lacks(answer).ends_with(OLDER), "{result}"),
        }
    }
}

/// The arguments of a recorded find request.
fn find_request(fixture: &str, at: usize) -> Value {
    let request: Value = serde_json::from_str(fixture).unwrap();
    request["params"][at].clone()
}

macro_rules! find_reader {
    ($test:ident, $method:literal, $at:literal, $read:ident) => {
        #[test]
        fn $test() {
            let sent = find_request(
                include_str!(concat!(
                    "../../../tests/fixtures/data/storage-wire/",
                    $method,
                    ".json"
                )),
                $at,
            );
            // What is read is what was sent: it goes out as the same request.
            let read = super::$read(sent.clone()).unwrap();
            let mut params = vec![Value::Null; $at];
            params.push(serde_json::to_value(read).unwrap());
            super::wire::request_params($method, &mut params);
            assert_eq!(params[$at], sent);

            let refusal = |change: &dyn Fn(&mut Value)| {
                let mut args = sent.clone();
                change(&mut args);
                match super::$read(args) {
                    Err(Error::ValidationError(text)) => text,
                    other => panic!("not refused by name: {other:?}"),
                }
            };
            for name in sent["partial"].as_object().unwrap().keys() {
                let moved = refusal(&|args| args[name] = args["partial"][name].take());
                let inside = format!("The {name} parameter must be inside partial");
                assert!(moved.starts_with(&inside), "{moved}");
            }
            let unknown = refusal(&|args| args["partial"]["spendable"] = json!(true));
            assert_eq!(
                unknown,
                "The partial.spendable parameter must be left out: this store does not find by it"
            );
            let unknown = refusal(&|args| args["height"] = json!(1));
            assert_eq!(
                unknown,
                "The height parameter must be left out: this store does not find by it"
            );
            let text = refusal(&|args| args["partial"] = json!("userId"));
            assert_eq!(text, "The partial parameter must be an object");
            let text = refusal(&|args| *args = json!([]));
            assert_eq!(text, "The args parameter must be an object");
            assert!(refusal(&|args| args["paged"] = json!(3)).starts_with($method));

            // A filter that is null or not there is none.
            for args in [json!({}), json!({"partial": null}), json!({"partial": {}, "height": null})] {
                let read = serde_json::to_value(super::$read(args).unwrap()).unwrap();
                assert!(read.as_object().unwrap().values().all(Value::is_null), "{read}");
            }
        }
    };
}

find_reader!(
    a_find_of_certificates_is_read_as_it_was_sent,
    "findCertificatesAuth",
    1,
    read_find_certificates_args
);
find_reader!(
    a_find_of_baskets_is_read_as_it_was_sent,
    "findOutputBaskets",
    1,
    read_find_output_baskets_args
);
find_reader!(
    a_find_of_outputs_is_read_as_it_was_sent,
    "findOutputsAuth",
    1,
    read_find_outputs_args
);
find_reader!(
    a_find_of_proof_requests_is_read_as_it_was_sent,
    "findProvenTxReqs",
    0,
    read_find_proven_tx_reqs_args
);
find_reader!(
    a_find_of_transactions_is_read_as_it_was_sent,
    "findTransactions",
    0,
    read_find_transactions_args
);
