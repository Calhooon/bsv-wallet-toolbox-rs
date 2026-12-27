//! What `createAction` signs of a store's draft, over `StorageClient` and a
//! server whose answer is set. A draft that is refused is signed by neither
//! door, posted by nobody, and its action is released at the store.

use super::named_input_tests::{payment, script_for_create_action, ORIGINATOR};
use super::remote_refusal_tests::{Held, Remote};
use bsv_rs::transaction::Beef;
use bsv_rs::wallet::{CreateActionArgs, WalletInterface};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Door {
    /// `signAndProcess`: signed in the call.
    Now,
    /// The transaction handed back for `signAction`.
    Deferred,
}

fn at(door: Door, mut args: CreateActionArgs) -> CreateActionArgs {
    args.options.as_mut().unwrap().sign_and_process = Some(door == Door::Now);
    args
}

/// A payment that also spends the scene's named coin, unlocked by its caller.
fn naming(remote: &Remote, satoshis: u64) -> CreateActionArgs {
    let script = script_for_create_action(&remote.scene);
    let mut args = payment(satoshis);
    args.inputs = Some(vec![remote.scene.caller_input(
        Some(script),
        None,
        "caller unlocks an owned output",
    )]);
    args
}

/// The draft's first change output.
fn change(draft: &mut Value) -> &mut Value {
    let outputs = draft["outputs"].as_array_mut().unwrap();
    outputs
        .iter_mut()
        .find(|output| output["purpose"] == "change")
        .unwrap()
}

fn add(field: &mut Value, satoshis: i64) {
    *field = json!(field.as_i64().unwrap() + satoshis);
}

/// Each door refuses the changed draft with `says`: nothing is signed or
/// posted, and the store's action is ended with no coin held.
async fn refused(
    args: impl Fn(&Remote) -> CreateActionArgs,
    change: impl Fn(&mut Value) + Clone + Send + Sync + 'static,
    says: &str,
) {
    for door in [Door::Now, Door::Deferred] {
        let remote = Remote::new().await;
        remote.drafts(change.clone());
        let made = remote
            .wallet
            .create_action(at(door, args(&remote)), Some(ORIGINATOR))
            .await;
        let error = match made {
            Err(error) => error.to_string(),
            Ok(_) => panic!("{door:?}: the draft was taken, not refused: {says}"),
        };
        assert!(error.contains(says), "{door:?}: {error}");
        assert!(error.ends_with("the action is released"), "{error}");
        let ended = Held {
            status: "failed".to_string(),
            coins: 0,
        };
        assert_eq!(remote.held(&remote.newest().await).await, ended);
        assert_eq!(remote.calls("abortAction"), 1, "{door:?}");
        assert_eq!(remote.calls("processAction"), 0, "{door:?}");
        assert_eq!(remote.posts(), 0, "{door:?}");
        assert!(remote.wallet.pending_transactions.read().await.is_empty());
    }
}

#[tokio::test]
async fn a_draft_whose_version_is_not_the_requests_is_refused() {
    refused(
        |_| payment(1_000),
        |draft| draft["version"] = json!(2),
        "the version 2 is not the request's 1",
    )
    .await;
}

#[tokio::test]
async fn a_draft_whose_lock_time_is_not_the_requests_is_refused() {
    let asked = |_: &Remote| CreateActionArgs {
        lock_time: Some(7),
        version: Some(2),
        ..payment(1_000)
    };
    refused(
        asked,
        |draft| draft["lockTime"] = json!(500_000),
        "the lock time 500000 is not the request's 7",
    )
    .await;
}

#[tokio::test]
async fn a_draft_whose_fee_is_above_the_limit_is_refused() {
    refused(
        |_| payment(1_000),
        |draft| add(&mut change(draft)["satoshis"], -5_000),
        " is above the limit ",
    )
    .await;
}

#[tokio::test]
async fn a_draft_that_spends_more_than_its_inputs_is_refused() {
    refused(
        |_| payment(1_000),
        |draft| add(&mut change(draft)["satoshis"], 200_000),
        "satoshis are above the inputs' ",
    )
    .await;
}

/// The value of the caller's input is its source transaction's, not the
/// draft's.
#[tokio::test]
async fn a_draft_that_states_less_than_the_callers_input_holds_is_refused() {
    refused(
        |remote| naming(remote, 150_000),
        |draft| {
            add(&mut draft["inputs"][0]["sourceSatoshis"], -5_000);
            add(&mut change(draft)["satoshis"], -5_000);
        },
        " is above the limit ",
    )
    .await;
}

/// The source of the coin the caller names is asked for and answered
/// (#1025; `reference_server_tests.rs` has the one that is not); the source
/// of a coin the store adds is not asked for.
#[tokio::test]
async fn a_draft_whose_beef_holds_no_source_is_refused_by_the_coin_the_store_added() {
    refused(
        |remote| naming(remote, 150_000),
        |draft| draft["inputBeef"] = json!(Beef::new().to_binary().unwrap()),
        "the source transaction of input 1 is not in hand",
    )
    .await;
}

#[tokio::test]
async fn a_draft_without_the_callers_input_is_refused() {
    refused(
        |remote| naming(remote, 150_000),
        |draft| draft["inputs"][0]["sourceVout"] = json!(77),
        "input 0 is not the request's",
    )
    .await;
}

#[tokio::test]
async fn a_draft_with_more_change_outputs_than_the_limit_is_refused() {
    refused(
        |_| payment(1_000),
        |draft| {
            let outputs = draft["outputs"].as_array_mut().unwrap();
            outputs.retain(|output| output["purpose"] != "change" || output["satoshis"] != 0);
            let one = outputs.last().unwrap().clone();
            let first = u32::try_from(outputs.len()).unwrap();
            let had = outputs.iter().filter(|o| o["purpose"] == "change").count();
            for vout in first..first + 1_001 - u32::try_from(had).unwrap() {
                let mut more = one.clone();
                more["vout"] = json!(vout);
                more["satoshis"] = json!(1);
                more["derivationSuffix"] = json!(format!("c3VmZml4{vout:04}"));
                outputs.push(more);
            }
        },
        "1001 change outputs are above max_change_outputs 1000",
    )
    .await;
}

/// Where the store's abort answers an error, the refusal says the action is
/// not released and names it.
#[tokio::test]
async fn a_refused_draft_says_released_only_where_the_abort_succeeded() {
    for door in [Door::Now, Door::Deferred] {
        let remote = Remote::new().await;
        remote.drafts(|draft| draft["version"] = json!(2));
        remote.aborts_fail();
        let made = remote
            .wallet
            .create_action(at(door, payment(1_000)), Some(ORIGINATOR))
            .await;
        let error = match made {
            Err(error) => error.to_string(),
            Ok(_) => panic!("{door:?}: the draft was taken"),
        };
        let reference = remote.newest().await;
        assert!(!error.contains("is released"), "{door:?}: {error}");
        assert!(error.contains("is not released"), "{door:?}: {error}");
        assert!(error.contains(&reference), "{door:?}: {error}");
        let held = remote.held(&reference).await;
        assert_eq!(held.status, "unsigned", "{door:?}");
        assert!(held.coins > 0, "{door:?}");
    }
}

/// Two changes to a request, each of which leaves the source of a named input
/// out of the draft's BEEF.
fn trimmed(remote: &Remote, by_known: bool, satoshis: u64) -> CreateActionArgs {
    let mut args = naming(remote, satoshis);
    let options = args.options.as_mut().unwrap();
    match by_known {
        true => {
            options.known_txids = Some(vec![crate::tid(&remote.scene.input.source_txid)]);
        }
        false => options.return_txid_only = Some(true),
    }
    args
}

/// The value of a named stored coin is read whatever the caller asks back.
#[tokio::test]
async fn a_named_coin_is_paid_with_where_the_answer_leaves_its_source_out() {
    for door in [Door::Now, Door::Deferred] {
        for by_known in [false, true] {
            let remote = Remote::new().await;
            let args = at(door, trimmed(&remote, by_known, 150_000));
            let made = remote.wallet.create_action(args.clone(), Some(ORIGINATOR));
            let made = made.await.unwrap();
            assert_eq!(made.signable_transaction.is_some(), door == Door::Deferred);
            // The same over the store itself.
            let local = Remote::new().await;
            let args = at(door, trimmed(&local, by_known, 150_000));
            let made = local.scene.wallet.create_action(args, Some(ORIGINATOR));
            made.await.unwrap();
        }
    }
}

/// A transaction wholly the caller's own keeps the fee the caller gave it,
/// here far above the limit.
#[tokio::test]
async fn the_callers_own_complete_transaction_keeps_its_fee() {
    for door in [Door::Now, Door::Deferred] {
        let remote = Remote::new().await;
        let args = at(door, naming(&remote, 1_000));
        let made = remote.wallet.create_action(args, Some(ORIGINATOR));
        made.await.unwrap();
    }
}

/// An input the caller unlocks later is no complete transaction: what the
/// draft leaves out of the change is a fee, held to the limit.
#[tokio::test]
async fn a_draft_without_the_change_of_a_deferred_input_is_refused() {
    let remote = Remote::new().await;
    remote.drafts(|draft| {
        let outputs = draft["outputs"].as_array_mut().unwrap();
        outputs.retain(|output| output["purpose"] != "change");
    });
    let mut args = payment(1_000);
    let input = remote.scene.caller_input(None, Some(110), "unlocked later");
    args.inputs = Some(vec![input]);
    let made = remote
        .wallet
        .create_action(at(Door::Deferred, args), Some(ORIGINATOR))
        .await;
    let error = made.err().unwrap().to_string();
    assert!(error.contains(" is above the limit "), "{error}");
}

/// The value the draft states for the wallet's own coin is not read: the
/// signature is over the value its source transaction's bytes hold, and a
/// draft that states it wrong by a satoshi either way, its change moved with
/// it, is a transaction the store's script check takes.
#[tokio::test]
async fn a_value_stated_wrong_for_the_wallets_coin_is_not_the_value_signed() {
    for wrong in [0, 1, -1] {
        let remote = Remote::new().await;
        remote.drafts(move |draft| {
            add(&mut draft["inputs"][0]["sourceSatoshis"], wrong);
            add(&mut change(draft)["satoshis"], wrong);
        });
        let args = at(Door::Now, payment(1_000));
        let made = remote.wallet.create_action(args, Some(ORIGINATOR)).await;
        made.unwrap();
        assert_eq!(remote.calls("processAction"), 1);
    }
}

/// A draft that states the wallet's own coin low and keeps what it took off
/// out of the change is refused by the fee its source bytes give.
#[tokio::test]
async fn a_draft_that_states_less_than_the_wallets_coin_holds_is_refused() {
    refused(
        |_| payment(1_000),
        |draft| {
            add(&mut draft["inputs"][0]["sourceSatoshis"], -5_000);
            add(&mut change(draft)["satoshis"], -5_000);
        },
        " is above the limit ",
    )
    .await;
}

/// A draft answered twice for one payment: each time the value of every coin
/// is read from its source's bytes, at either door.
#[tokio::test]
async fn a_draft_answered_again_has_every_coins_value_read_from_its_source() {
    const SHORT: i64 = 10_000;
    for door in [Door::Now, Door::Deferred] {
        let remote = Remote::new().await;
        let kept: Arc<Mutex<Option<Value>>> = Arc::default();
        let memory = kept.clone();
        remote.drafts(move |draft| {
            let mut kept = memory.lock().unwrap();
            let second = kept.is_some();
            let first = || {
                let mut first = draft.clone();
                let outputs = first["outputs"].as_array_mut().unwrap();
                let changes = outputs.iter_mut().filter(|o| o["purpose"] == "change");
                let largest = changes.max_by_key(|o| o["satoshis"].as_u64()).unwrap();
                add(&mut largest["satoshis"], -SHORT);
                first
            };
            let mut given = kept.get_or_insert_with(first).clone();
            assert!(given["inputs"].as_array().unwrap().len() >= 2, "two coins");
            add(
                &mut given["inputs"][usize::from(!second)]["sourceSatoshis"],
                -SHORT,
            );
            given["reference"] = draft["reference"].clone();
            *draft = given;
        });
        for _ in 0..2 {
            let args = at(door, payment(150_000));
            let made = remote.wallet.create_action(args, Some(ORIGINATOR)).await;
            let error = made.expect_err("the draft was signed").to_string();
            assert!(error.contains(" is above the limit "), "{door:?}: {error}");
            assert!(error.ends_with("the action is released"), "{error}");
        }
        assert_eq!(remote.calls("processAction"), 0, "{door:?}");
        assert!(remote.server.signed.lock().unwrap().is_empty(), "{door:?}");
        assert!(remote.wallet.pending_transactions.read().await.is_empty());
    }
}

/// Where no bytes of the source of the wallet's own coin are in hand, the
/// draft is refused and the refusal names the outpoint.
#[tokio::test]
async fn a_draft_with_no_bytes_of_the_wallets_coins_source_is_refused_by_its_outpoint() {
    let named: Arc<Mutex<String>> = Arc::default();
    let seen = named.clone();
    let change = move |draft: &mut Value| {
        draft["inputBeef"] = json!(Beef::new().to_binary().unwrap());
        let input = &draft["inputs"][0];
        *seen.lock().unwrap() = format!(
            "{}.{}",
            input["sourceTxid"].as_str().unwrap(),
            input["sourceVout"]
        );
    };
    for door in [Door::Now, Door::Deferred] {
        let remote = Remote::new().await;
        remote.drafts(change.clone());
        let args = at(door, payment(1_000));
        let made = remote.wallet.create_action(args, Some(ORIGINATOR)).await;
        let error = made.expect_err("the draft was signed").to_string();
        let says = format!(
            "the source transaction of input 0 is not in hand: {}; the action is released",
            named.lock().unwrap()
        );
        assert!(error.ends_with(&says), "{door:?}: {error}");
        let read = crate::DraftRefusal::from_message(&error).unwrap();
        assert!(matches!(read, crate::DraftRefusal::Source { vin: 0, .. }));
        assert_eq!(remote.calls("processAction"), 0, "{door:?}");
    }
}

/// A host behind `WalletInterface` reads the check, the figure and the limit.
#[tokio::test]
async fn a_host_reads_the_check_back_from_the_refusal() {
    let remote = Remote::new().await;
    remote.drafts(|draft| draft["version"] = json!(2));
    let made = remote
        .wallet
        .create_action(payment(1_000), Some(ORIGINATOR));
    let bsv_rs::Error::WalletRefusal { class, message } = made.await.err().unwrap() else {
        panic!("not a refusal");
    };
    assert_eq!(class, bsv_rs::WalletRefusalClass::InvalidOperation);
    let read = crate::DraftRefusal::from_message(&message);
    let version = crate::DraftRefusal::Version {
        draft: 2,
        request: 1,
    };
    assert_eq!(read, Some(version));
}

/// The source bytes of each input beside it, from the draft's own BEEF.
fn beside(draft: &mut Value) {
    let bytes: Vec<u8> = serde_json::from_value(draft["inputBeef"].clone()).unwrap();
    let beef = Beef::from_binary(&bytes).unwrap();
    for input in draft["inputs"].as_array_mut().unwrap() {
        let entry = beef.find_txid(crate::tid(input["sourceTxid"].as_str().unwrap()));
        input["sourceTransaction"] = json!(entry.unwrap().raw_tx_or_compute().unwrap());
    }
}

/// A deferred action whose draft is built and whose `inputBeef` or reference
/// cannot be read is released, and nothing of it is kept.
#[tokio::test]
async fn a_deferred_draft_whose_beef_cannot_be_read_is_released() {
    let remote = Remote::new().await;
    remote.drafts(|draft| {
        beside(draft);
        draft["inputBeef"] = json!([1, 2, 3, 4, 5]);
    });
    let args = at(Door::Deferred, payment(1_000));
    let made = remote.wallet.create_action(args, Some(ORIGINATOR)).await;
    let error = made.expect_err("the BEEF was read").to_string();
    assert!(error.contains("failed to parse input_beef"), "{error}");
    let ended = Held {
        status: "failed".to_string(),
        coins: 0,
    };
    assert_eq!(remote.held(&remote.newest().await).await, ended);
    assert!(remote.wallet.pending_transactions.read().await.is_empty());
}

fn list<'a>(draft: &'a mut Value, name: &str) -> &'a mut Vec<Value> {
    draft[name].as_array_mut().unwrap()
}

/// The arrays of a draft are in no order the wallet relies on: what is
/// numbered is what is signed. The store's script check takes each input.
#[tokio::test]
async fn a_draft_whose_arrays_are_reversed_is_signed_in_its_own_numbering() {
    for door in [Door::Now, Door::Deferred] {
        for named in [false, true] {
            let remote = Remote::new().await;
            remote.drafts(|draft| {
                assert!(list(draft, "inputs").len() >= 2);
                list(draft, "inputs").reverse();
                list(draft, "outputs").reverse();
            });
            let args = match named {
                true => naming(&remote, 150_000),
                false => payment(150_000),
            };
            let made = remote
                .wallet
                .create_action(at(door, args), Some(ORIGINATOR));
            let made = made
                .await
                .unwrap_or_else(|e| panic!("{door:?} {named}: {e}"));
            if let Some(signable) = made.signable_transaction {
                let args = bsv_rs::wallet::SignActionArgs {
                    reference: bsv_rs::primitives::to_base64(&signable.reference),
                    spends: Default::default(),
                    options: None,
                };
                let signed = remote.wallet.sign_action(args, Some(ORIGINATOR)).await;
                signed.unwrap_or_else(|e| panic!("{door:?} {named}: {e}"));
            }
            assert_eq!(remote.calls("processAction"), 1, "{door:?} {named}");
        }
    }
}

/// A draft's inputs and its outputs are numbered from 0, none missing and
/// none twice, or it is refused.
#[tokio::test]
async fn a_draft_not_numbered_once_each_from_zero_is_refused() {
    for (name, number, says) in [
        ("inputs", "vin", "its inputs do not hold exactly one input"),
        (
            "outputs",
            "vout",
            "its outputs do not hold exactly one output",
        ),
    ] {
        // Twice: the second takes the number of the one before it.
        let twice = move |draft: &mut Value| list(draft, name)[1][number] = json!(0);
        refused(|_| payment(150_000), twice, &format!("{says} 1")).await;
        // A gap: the last moves one up.
        let gap = move |draft: &mut Value| {
            let last = list(draft, name).last_mut().unwrap();
            add(&mut last[number], 1);
        };
        refused(|_| payment(150_000), gap, says).await;
        // None is numbered 0.
        let late = move |draft: &mut Value| {
            for item in list(draft, name) {
                add(&mut item[number], 1);
            }
        };
        refused(|_| payment(150_000), late, &format!("{says} 0")).await;
    }
}

/// An outpoint is spent once: neither the caller's nor one of the wallet's
/// own comes again among what the store adds.
#[tokio::test]
async fn a_draft_that_spends_an_outpoint_twice_is_refused() {
    let again = |draft: &mut Value| {
        let inputs = list(draft, "inputs");
        let mut copy = inputs[0].clone();
        copy["vin"] = json!(inputs.len());
        inputs.push(copy);
    };
    let says = "spends the outpoint of an earlier input";
    refused(|remote| naming(remote, 150_000), again, says).await;
    refused(|_| payment(1_000), again, says).await;
}

/// What follows the inputs the request names is the store's addition and the
/// wallet signs it, whoever the draft says provided it.
#[tokio::test]
async fn an_input_the_store_added_is_never_read_as_the_callers() {
    let remote = Remote::new().await;
    remote.drafts(|draft| {
        for input in list(draft, "inputs") {
            input["providedBy"] = json!("you");
        }
    });
    let args = at(Door::Deferred, naming(&remote, 150_000));
    let made = remote.wallet.create_action(args, Some(ORIGINATOR)).await;
    let signable = made.unwrap().signable_transaction.unwrap();
    let args = bsv_rs::wallet::SignActionArgs {
        reference: bsv_rs::primitives::to_base64(&signable.reference),
        spends: Default::default(),
        options: None,
    };
    remote
        .wallet
        .sign_action(args, Some(ORIGINATOR))
        .await
        .unwrap();
}

/// Two outputs asked for, the draft's answer to them in the other order.
/// Under `randomizeOutputs: false` it is refused; otherwise each asked
/// output is in the draft once, at any place, and it is taken.
#[tokio::test]
async fn a_draft_keeps_the_order_of_the_outputs_where_the_request_asks_it() {
    let asked = |keep: bool| {
        let mut args = payment(1_000);
        let outputs = args.outputs.as_mut().unwrap();
        let mut second = outputs[0].clone();
        second.satoshis = 2_000;
        outputs.push(second);
        args.options.as_mut().unwrap().randomize_outputs = Some(!keep);
        args
    };
    let swap = |draft: &mut Value| {
        let outputs = list(draft, "outputs");
        outputs[0]["vout"] = json!(1);
        outputs[1]["vout"] = json!(0);
    };
    // A change output ahead of what was asked for is out of order too.
    let ahead = |draft: &mut Value| {
        let outputs = list(draft, "outputs");
        let last = outputs.len() - 1;
        outputs[0]["vout"] = json!(last);
        outputs[last]["vout"] = json!(0);
    };
    let says = "output 0 is not the request's, which keeps its order";
    refused(|_| asked(true), swap, says).await;
    refused(|_| asked(true), ahead, says).await;
    for change in [swap, ahead] {
        let remote = Remote::new().await;
        remote.drafts(change);
        let args = at(Door::Deferred, asked(false));
        let made = remote.wallet.create_action(args, Some(ORIGINATOR));
        assert!(made.await.unwrap().signable_transaction.is_some());
    }
    // One asked for and left out is refused in either order.
    let lost = |draft: &mut Value| list(draft, "outputs")[1]["satoshis"] = json!(1_999);
    for keep in [true, false] {
        let remote = Remote::new().await;
        remote.drafts(lost);
        let args = at(Door::Deferred, asked(keep));
        let made = remote.wallet.create_action(args, Some(ORIGINATOR)).await;
        assert!(made.is_err(), "kept order {keep}: the draft was taken");
    }
}

/// Where the store's abort answers that it aborted nothing, a draft that is
/// refused or not read is not told as released.
#[tokio::test]
async fn an_abort_that_aborted_nothing_is_not_told_as_a_release() {
    let version = |draft: &mut Value| draft["version"] = json!(2);
    let unread = |draft: &mut Value| {
        beside(draft);
        draft["inputBeef"] = json!([1, 2, 3, 4, 5]);
    };
    type Case = (&'static str, Door, fn(&mut Value));
    let cases: [Case; 3] = [
        ("refused", Door::Now, version),
        ("refused", Door::Deferred, version),
        ("not read", Door::Deferred, unread),
    ];
    for (case, door, change) in cases {
        let remote = Remote::new().await;
        remote.drafts(change);
        *remote.server.aborts_nothing.lock().unwrap() = true;
        let args = at(door, payment(1_000));
        let made = remote.wallet.create_action(args, Some(ORIGINATOR)).await;
        let error = made.expect_err("the draft was taken").to_string();
        let reference = remote.newest().await;
        assert_eq!(remote.calls("abortAction"), 1, "{case} {door:?}");
        assert!(!error.contains("is released"), "{case} {door:?}: {error}");
        assert!(
            !error.contains("UTXOs released"),
            "{case} {door:?}: {error}"
        );
        if case == "refused" {
            assert!(error.contains("is not released"), "{door:?}: {error}");
            assert!(error.contains(&reference), "{door:?}: {error}");
        }
        assert_eq!(remote.held(&reference).await.status, "unsigned", "{case}");
    }
}
