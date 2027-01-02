//! Storage-only wire names. Local entities and embedded bsv-rs types keep
//! their own serde contracts. See docs/STORAGE-WIRE.md at the repository root.

use bsv_rs::wallet::{
    CreateActionArgs, ListOutputsArgs, ListOutputsResult, Outpoint, OutputInclude,
};
use bsv_rs::Txid;
use serde::de::{Deserialize, DeserializeOwned};
use serde_json::{json, Map, Value};

use crate::error::{Error, Result};
use crate::storage::entities::TableCertificate;
use crate::storage::traits::{
    FindCertificatesArgs, FindOutputBasketsArgs, FindOutputsArgs, FindProvenTxReqsArgs,
    FindTransactionsArgs,
};

const ENTITY_GROUPS: &[&str] = &[
    "provenTxs",
    "provenTxReqs",
    "outputBaskets",
    "txLabels",
    "outputTags",
    "transactions",
    "txLabelMaps",
    "commissions",
    "outputs",
    "outputTagMaps",
    "certificates",
    "certificateFields",
];

fn rename(value: &mut Value, old: &str, new: &str) {
    if let Some(object) = value.as_object_mut() {
        if let Some(field) = object.remove(old) {
            object.insert(new.to_owned(), field);
        }
    }
}

fn alias(value: &mut Value, reference: &str, local: &str) {
    if value.get(local).is_none() {
        rename(value, reference, local);
    }
}

fn transaction_status(value: &mut Value) {
    match value.as_str() {
        Some("noSend") => *value = Value::String("nosend".into()),
        Some("nonFinal") => *value = Value::String("nonfinal".into()),
        _ => {}
    }
}

fn entity_to_wire(value: &mut Value, kind: &str) {
    rename(value, "createdAt", "created_at");
    rename(value, "updatedAt", "updated_at");
    let fields: &[(&str, &str)] = match kind {
        "certificates" => &[("certType", "type")],
        "transactions" | "provenTxReqs" => &[("inputBeef", "inputBEEF")],
        "outputs" => &[("outputType", "type")],
        "outputBaskets" => &[
            ("numberOfDesiredUtxos", "numberOfDesiredUTXOs"),
            ("minimumDesiredUtxoValue", "minimumDesiredUTXOValue"),
        ],
        "txLabels" | "txLabelMaps" => &[("labelId", "txLabelId")],
        "outputTags" | "outputTagMaps" => &[("tagId", "outputTagId")],
        "commissions" => &[("payerLockingScript", "lockingScript")],
        _ => &[],
    };
    for (old, new) in fields {
        rename(value, old, new);
    }
    if kind == "transactions" {
        if let Some(status) = value.get_mut("status") {
            transaction_status(status);
        }
    }
}

/// The txid of a listed action or of an output whose transaction has none yet,
/// as an unsigned one has: where it is empty, null or absent it is read as
/// `none`, which is what a store of this crate answers in its place. A
/// transaction's own row is not read by this: a sync stores its txid as it came.
fn txid_not_there(row: &mut Value, none: Value) {
    if let Some(row) = row.as_object_mut() {
        let txid = row.get("txid");
        if txid.is_none_or(|txid| txid.is_null() || txid == "") {
            row.insert("txid".into(), none);
        }
    }
}

fn entity_from_wire(value: &mut Value, kind: &str) {
    // Other entity aliases already live on the shared Rust types.
    match kind {
        "transactions" | "provenTxReqs" => alias(value, "inputBEEF", "inputBeef"),
        "outputs" => {
            alias(value, "type", "outputType");
            txid_not_there(value, "".into());
        }
        _ => {}
    }
}

fn each_entity(value: &mut Value, kind: &str, convert: fn(&mut Value, &str)) {
    if let Some(rows) = value.as_array_mut() {
        for row in rows {
            convert(row, kind);
        }
    }
}

fn without_fields(certificate: &mut Value, _kind: &str) {
    if let Some(certificate) = certificate.as_object_mut() {
        certificate.remove("fields");
    }
}

/// The certificates a find answered. Where the call did not ask for their
/// `fields`, that key is dropped unread.
pub(super) fn found_certificates(
    mut answer: Value,
    fields_asked_for: bool,
) -> serde_json::Result<Vec<TableCertificate>> {
    if !fields_asked_for {
        each_entity(&mut answer, "certificates", without_fields);
    }
    serde_json::from_value(answer)
}

/// Each row of a chunk, sent or read, by `convert`. A chunk carries the fields
/// of its certificates in `certificateFields` alone, so a certificate's own
/// `fields` are dropped unread.
fn sync_entities(chunk: &mut Value, convert: fn(&mut Value, &str)) {
    if let Some(user) = chunk.get_mut("user") {
        convert(user, "user");
    }
    for kind in ENTITY_GROUPS {
        if let Some(rows) = chunk.get_mut(kind) {
            if *kind == "certificates" {
                each_entity(rows, kind, without_fields);
            }
            each_entity(rows, kind, convert);
        }
    }
}

fn partial_filter(args: &mut Value, fields: &[&str]) {
    let mut partial = Map::new();
    if let Some(object) = args.as_object_mut() {
        for field in fields {
            if let Some(value) = object.remove(*field) {
                if !value.is_null() {
                    partial.insert((*field).to_owned(), value);
                }
            }
        }
        object.insert("partial".into(), Value::Object(partial));
    }
}

/// The filters of a find call that the wire holds in `partial`.
fn filters_in_partial(method: &str) -> &'static [&'static str] {
    match method {
        "findCertificatesAuth" => &["userId"],
        "findOutputBaskets" => &["userId", "name"],
        "findOutputsAuth" => &["userId", "basketId", "txid", "vout"],
        _ => &[],
    }
}

fn find_params(method: &str, params: &mut [Value]) {
    let (index, optional): (usize, &[&str]) = match method {
        "findCertificatesAuth" | "findOutputBaskets" => (1, &[]),
        "findOutputsAuth" => (1, &["noScript", "txStatus"]),
        "findProvenTxReqs" => (0, &["status", "txids"]),
        "findTransactions" => (0, &["status", "noRawTx"]),
        _ => return,
    };
    let Some(args) = params.get_mut(index) else {
        return;
    };
    partial_filter(args, filters_in_partial(method));
    // Preserve omitted query options while keeping the base fields' nulls.
    if let Some(object) = args.as_object_mut() {
        for field in optional {
            if object.get(*field).is_some_and(Value::is_null) {
                object.remove(*field);
            }
        }
    }
    let field = match method {
        "findOutputsAuth" => "txStatus",
        "findTransactions" => "status",
        _ => return,
    };
    if let Some(statuses) = args.get_mut(field).and_then(Value::as_array_mut) {
        for status in statuses {
            transaction_status(status);
        }
    }
}

/// An outpoint as storage names it, `{txid, vout}`. bsv-rs writes BRC-100's
/// text, `txid.vout`, which stays the wallet's own form.
fn outpoint_to_wire(value: &mut Value) {
    if let Ok(outpoint) = Outpoint::deserialize(&*value) {
        *value = json!({"txid": outpoint.txid.to_string(), "vout": outpoint.vout});
    }
}

fn create_action_to_wire(args: &mut Value) {
    if let Some(inputs) = args.get_mut("inputs").and_then(Value::as_array_mut) {
        for input in inputs {
            if let Some(outpoint) = input.get_mut("outpoint") {
                outpoint_to_wire(outpoint);
            }
        }
    }
    let kept = args.pointer_mut("/options/noSendChange");
    if let Some(kept) = kept.and_then(Value::as_array_mut) {
        kept.iter_mut().for_each(outpoint_to_wire);
    }
}

/// The reference's `validateListOutputsArgs`: `include` becomes two flags, and
/// every default is filled. The basket and the tags keep the caller's spelling.
fn list_outputs_to_wire(args: &mut Value) {
    let Some(args) = args.as_object_mut() else {
        return;
    };
    let include = args.remove("include");
    let asks = |what: OutputInclude| include.as_ref().is_some_and(|i| i == what.as_str());
    let scripts = asks(OutputInclude::LockingScripts);
    let transactions = asks(OutputInclude::EntireTransactions);
    args.insert("includeLockingScripts".into(), scripts.into());
    args.insert("includeTransactions".into(), transactions.into());
    for (field, default) in [
        ("tags", json!([])),
        ("tagQueryMode", json!("any")),
        ("includeCustomInstructions", json!(false)),
        ("includeTags", json!(false)),
        ("includeLabels", json!(false)),
        ("limit", json!(10)),
        ("offset", json!(0)),
        ("seekPermission", json!(true)),
        ("knownTxids", json!([])),
    ] {
        args.entry(field).or_insert(default);
    }
}

pub(super) fn request_params(method: &str, params: &mut [Value]) {
    match method {
        "findCertificatesAuth"
        | "findOutputBaskets"
        | "findOutputsAuth"
        | "findProvenTxReqs"
        | "findTransactions" => find_params(method, params),
        "createAction" => {
            if let Some(args) = params.get_mut(1) {
                create_action_to_wire(args);
            }
        }
        "listOutputs" => {
            if let Some(args) = params.get_mut(1) {
                list_outputs_to_wire(args);
            }
        }
        "insertCertificateAuth" => {
            if let Some(certificate) = params.get_mut(1) {
                entity_to_wire(certificate, "certificates");
                if let Some(fields) = certificate.get_mut("fields") {
                    each_entity(fields, "certificateFields", entity_to_wire);
                }
            }
        }
        "insertCertificateFieldAuth" => {
            if let Some(field) = params.get_mut(1) {
                entity_to_wire(field, "certificateFields");
            }
        }
        "processSyncChunk" => {
            if let Some(chunk) = params.get_mut(1) {
                sync_entities(chunk, entity_to_wire);
            }
        }
        "updateProvenTxReqWithNewProvenTx" => {
            if let Some(proven) = params.get_mut(0).and_then(|v| v.get_mut("provenTx")) {
                entity_to_wire(proven, "provenTxs");
            }
        }
        _ => {}
    }
}

pub(super) fn result<T: DeserializeOwned>(method: &str, mut value: Value) -> serde_json::Result<T> {
    match method {
        "listActions" => {
            let none = Value::from(Txid::from_display_bytes([0; 32]).to_string());
            let actions = value.get_mut("actions").and_then(Value::as_array_mut);
            for action in actions.into_iter().flatten() {
                txid_not_there(action, none.clone());
            }
        }
        "createAction" => {
            if let Some(inputs) = value.get_mut("inputs").and_then(Value::as_array_mut) {
                for input in inputs {
                    alias(input, "type", "inputType");
                }
            }
        }
        "findOutputsAuth" => each_entity(&mut value, "outputs", entity_from_wire),
        "findTransactions" => each_entity(&mut value, "transactions", entity_from_wire),
        "findProvenTxReqs" => each_entity(&mut value, "provenTxReqs", entity_from_wire),
        "getSyncChunk" => sync_entities(&mut value, entity_from_wire),
        "findOrInsertSyncStateAuth" => {
            if let Some(state) = value.get_mut("syncState") {
                alias(state, "when", "whenLastSyncStarted");
            }
        }
        "processSyncChunk" => alias(&mut value, "maxUpdated_at", "maxUpdatedAt"),
        _ => {}
    }
    serde_json::from_value(value)
}

/// Refuses a `listOutputs` answer that lacks what `include` asked for: an
/// output without a locking script (one of no bytes is an answer), or outputs
/// without a BEEF. An answer of no outputs lacks nothing.
pub(super) fn require_included(
    include: Option<OutputInclude>,
    answer: &ListOutputsResult,
) -> Result<()> {
    let outputs = &answer.outputs;
    let lacks = match include {
        Some(OutputInclude::LockingScripts) => outputs
            .iter()
            .find(|output| output.locking_script.is_none())
            .map(|output| format!("locking script asked for of output {}", output.outpoint)),
        Some(OutputInclude::EntireTransactions) if answer.beef.is_none() && !outputs.is_empty() => {
            Some(format!(
                "transactions asked for of {} outputs",
                outputs.len()
            ))
        }
        _ => None,
    };
    match lacks {
        None => Ok(()),
        Some(lacks) => Err(Error::StorageError(format!(
            "the store did not answer the {lacks}: it may read an older storage wire and need an upgrade"
        ))),
    }
}

// =============================================================================
// The server's reading
// =============================================================================

fn refused(name: &str, must_be: &str) -> Error {
    Error::ValidationError(format!("The {name} parameter must be {must_be}"))
}

fn read<T: DeserializeOwned>(method: &str, args: Value) -> Result<T> {
    serde_json::from_value(args)
        .map_err(|error| Error::ValidationError(format!("{method} arguments: {error}")))
}

fn require_outpoint(value: Option<&Value>, name: &str) -> Result<()> {
    let txid = value.and_then(|v| v.get("txid")).and_then(Value::as_str);
    let vout = value.and_then(|v| v.get("vout")).and_then(Value::as_u64);
    let is_txid = |txid: &str| txid.len() == 64 && txid.bytes().all(|b| b.is_ascii_hexdigit());
    if txid.is_some_and(is_txid) && vout.is_some_and(|vout| u32::try_from(vout).is_ok()) {
        return Ok(());
    }
    Err(refused(
        name,
        "an object {txid, vout}; a client before 0.14.0 sends another form and must be upgraded",
    ))
}

type Is = fn(&Value) -> bool;

/// Refuses `args` by the name of the first field in `fields` that is not
/// there in the kind the reference's client always sends.
fn require(args: &Value, within: &str, fields: &[(&str, Is, &str)]) -> Result<()> {
    for (field, is, kind) in fields {
        if !args.get(field).is_some_and(is) {
            let must_be =
                format!("{kind}; a client before 0.14.0 may leave it out and must be upgraded");
            return Err(refused(&format!("{within}{field}"), &must_be));
        }
    }
    Ok(())
}

const ARRAY: (Is, &str) = (Value::is_array, "an array");
const BOOLEAN: (Is, &str) = (Value::is_boolean, "a boolean");
const INTEGER: (Is, &str) = (Value::is_i64, "an integer");
const OBJECT: (Is, &str) = (Value::is_object, "an object");
const TEXT: (Is, &str) = (Value::is_string, "a string");

const fn field(name: &'static str, kind: (Is, &'static str)) -> (&'static str, Is, &'static str) {
    (name, kind.0, kind.1)
}

/// Each flag says what the arguments say. None is handed on: a store of this
/// crate acts on the arguments alone.
///
/// `isSignAction` cannot be told where a new action signs at once and no input
/// carries an unlocking script: a client may keep the scripts it holds and send
/// their lengths alone, so either value is taken there.
fn require_flags(args: &Value) -> Result<()> {
    let options = &args["options"];
    let inputs = args["inputs"].as_array().map_or(&[][..], Vec::as_slice);
    let has = |list: &Value| list.as_array().is_some_and(|list| !list.is_empty());
    let sends_with = has(&options["sendWith"]);
    let builds = !inputs.is_empty() || has(&args["outputs"]);
    let remixes = !builds && !sends_with;
    let is_new = builds || remixes;
    let unlocked = inputs.iter().filter(|i| i["unlockingScript"].is_string());
    let signs_later = match unlocked.count() {
        _ if !is_new => Some(false),
        _ if options["signAndProcess"] == false => Some(true),
        count if count == inputs.len() => Some(false),
        0 => None,
        _ => Some(true),
    };
    let lists = "inputs, outputs and options.sendWith say";
    for (flag, says, by) in [
        (
            "isNoSend",
            Some(options["noSend"] == true),
            "options.noSend says",
        ),
        (
            "isDelayed",
            Some(options["acceptDelayedBroadcast"] == true),
            "options.acceptDelayedBroadcast says",
        ),
        ("isSendWith", Some(sends_with), "options.sendWith says"),
        ("isNewTx", Some(is_new), lists),
        ("isRemixChange", Some(remixes), lists),
        (
            "isSignAction",
            signs_later,
            "options.signAndProcess and the inputs' unlocking scripts say",
        ),
    ] {
        if says.is_some_and(|says| args[flag] != says) {
            return Err(refused(flag, &format!("what {by}")));
        }
    }
    Ok(())
}

/// Reads the arguments of a `createAction` request, `params[1]`, as a server
/// over a store of this crate must: in the shape the reference's client sends.
///
/// The shape an earlier client of this crate sends is refused with
/// [`Error::ValidationError`] naming the field, and so is a flag (`isNewTx` and
/// the five beside it) that contradicts the arguments. Reading the request as a
/// [`CreateActionArgs`] directly tells neither shape from the other.
pub fn read_create_action_args(args: Value) -> Result<CreateActionArgs> {
    require(
        &args,
        "",
        &[
            field("inputs", ARRAY),
            field("outputs", ARRAY),
            field("lockTime", INTEGER),
            field("version", INTEGER),
            field("labels", ARRAY),
            field("options", OBJECT),
            field("isNewTx", BOOLEAN),
            field("isNoSend", BOOLEAN),
            field("isDelayed", BOOLEAN),
            field("isSendWith", BOOLEAN),
            field("isRemixChange", BOOLEAN),
            field("isSignAction", BOOLEAN),
            field("includeAllSourceTransactions", BOOLEAN),
        ],
    )?;
    let options = &args["options"];
    require(
        options,
        "options.",
        &[
            field("signAndProcess", BOOLEAN),
            field("acceptDelayedBroadcast", BOOLEAN),
            field("knownTxids", ARRAY),
            field("returnTXIDOnly", BOOLEAN),
            field("noSend", BOOLEAN),
            field("noSendChange", ARRAY),
            field("sendWith", ARRAY),
            field("randomizeOutputs", BOOLEAN),
        ],
    )?;
    for (i, input) in args["inputs"].as_array().into_iter().flatten().enumerate() {
        require_outpoint(input.get("outpoint"), &format!("inputs[{i}].outpoint"))?;
        let within = format!("inputs[{i}].");
        let numbers = [
            field("unlockingScriptLength", INTEGER),
            field("sequenceNumber", INTEGER),
        ];
        require(input, &within, &numbers)?;
    }
    for (i, output) in args["outputs"].as_array().into_iter().flatten().enumerate() {
        require(output, &format!("outputs[{i}]."), &[field("tags", ARRAY)])?;
    }
    let kept = options["noSendChange"].as_array();
    for (i, outpoint) in kept.into_iter().flatten().enumerate() {
        require_outpoint(Some(outpoint), &format!("options.noSendChange[{i}]"))?;
    }
    require_flags(&args)?;
    read("createAction", args)
}

/// Reads the arguments of a `listOutputs` request, `params[1]`, as a server
/// over a store of this crate must: in the shape the reference's client sends.
///
/// The shape an earlier client of this crate sends (`include`) is refused with
/// [`Error::ValidationError`] naming the field. Reading the reference's request
/// as a [`ListOutputsArgs`] directly drops its two flags, and the answer then
/// lacks the scripts or the transactions asked for. A store of this crate
/// trims nothing by `knownTxids`: it answers every transaction whole.
pub fn read_list_outputs_args(mut args: Value) -> Result<ListOutputsArgs> {
    if args.get("include").is_some() {
        return Err(refused(
            "include",
            "left out: includeLockingScripts and includeTransactions say it; a client before 0.14.0 sends it and must be upgraded",
        ));
    }
    require(
        &args,
        "",
        &[
            field("includeLockingScripts", BOOLEAN),
            field("includeTransactions", BOOLEAN),
            field("knownTxids", ARRAY),
            field("tags", ARRAY),
            field("tagQueryMode", TEXT),
            field("includeCustomInstructions", BOOLEAN),
            field("includeTags", BOOLEAN),
            field("includeLabels", BOOLEAN),
            field("limit", INTEGER),
            field("offset", INTEGER),
            field("seekPermission", BOOLEAN),
        ],
    )?;
    let asks = |flag: &str| args[flag] == true;
    let include = match (asks("includeLockingScripts"), asks("includeTransactions")) {
        (false, false) => None,
        (true, false) => Some(OutputInclude::LockingScripts),
        (false, true) => Some(OutputInclude::EntireTransactions),
        (true, true) => {
            return Err(refused(
                "includeTransactions",
                "false beside includeLockingScripts",
            ))
        }
    };
    if let Some(include) = include {
        args["include"] = include.as_str().into();
    }
    read("listOutputs", args)
}

/// Refuses a field of `given` that is set and is not one of `known`.
fn only(given: &Map<String, Value>, within: &str, known: &[&str], must_be: &str) -> Result<()> {
    let other =
        |(name, value): &(&String, &Value)| !value.is_null() && !known.contains(&name.as_str());
    match given.iter().find(other) {
        Some((name, _)) => Err(refused(&format!("{within}{name}"), must_be)),
        None => Ok(()),
    }
}

/// Reads the arguments of a find call: the filters `partial` holds beside
/// `others`, the ones at the root. A filter that the store would not ask by is
/// refused by its name, since without it the answer is more rows than were
/// asked for.
fn read_find<T: DeserializeOwned>(method: &str, mut args: Value, others: &[&str]) -> Result<T> {
    let filters = filters_in_partial(method);
    let Some(fields) = args.as_object_mut() else {
        return Err(refused("args", "an object"));
    };
    let partial = match fields.remove("partial") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(partial)) => partial,
        Some(_) => return Err(refused("partial", "an object")),
    };
    for filter in filters {
        if fields.get(*filter).is_some_and(|value| !value.is_null()) {
            let must_be = "inside partial; a client before 0.14.0 sends it beside partial and must be upgraded";
            return Err(refused(filter, must_be));
        }
    }
    let known = [&["since", "paged", "orderDescending"], others].concat();
    let unknown = "left out: this store does not find by it";
    only(fields, "", &known, unknown)?;
    only(&partial, "partial.", filters, unknown)?;
    fields.extend(partial);
    read(method, args)
}

/// Reads the arguments of a `findCertificatesAuth` request, `params[1]`, as a
/// server over a store of this crate must.
///
/// The wire holds some filters of a find call in `partial`. Reading the request
/// as the store's own type directly drops them, and the answer is then every
/// row. This and the four readers beside it lift them, and refuse with
/// [`Error::ValidationError`], by its name, a filter that the store does not
/// find by and one an earlier client sends outside `partial`.
pub fn read_find_certificates_args(args: Value) -> Result<FindCertificatesArgs> {
    let others = ["certifiers", "types", "includeFields"];
    read_find("findCertificatesAuth", args, &others)
}

/// Reads the arguments of a `findOutputBaskets` request, `params[1]`, as
/// [`read_find_certificates_args`] does its own.
pub fn read_find_output_baskets_args(args: Value) -> Result<FindOutputBasketsArgs> {
    read_find("findOutputBaskets", args, &[])
}

/// Reads the arguments of a `findOutputsAuth` request, `params[1]`, as
/// [`read_find_certificates_args`] does its own.
pub fn read_find_outputs_args(args: Value) -> Result<FindOutputsArgs> {
    read_find("findOutputsAuth", args, &["noScript", "txStatus"])
}

/// Reads the arguments of a `findProvenTxReqs` request, `params[0]`, as
/// [`read_find_certificates_args`] does its own.
pub fn read_find_proven_tx_reqs_args(args: Value) -> Result<FindProvenTxReqsArgs> {
    read_find("findProvenTxReqs", args, &["status", "txids"])
}

/// Reads the arguments of a `findTransactions` request, `params[0]`, as
/// [`read_find_certificates_args`] does its own.
pub fn read_find_transactions_args(args: Value) -> Result<FindTransactionsArgs> {
    read_find("findTransactions", args, &["status", "noRawTx"])
}
