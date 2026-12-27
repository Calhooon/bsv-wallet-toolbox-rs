//! A storage server that adds its fee to each action (#1006), as the
//! reference's does (`Server::mark_the_fee`): what `createAction` takes of
//! it, over `StorageClient` and a server that holds a real store.

use super::named_input_tests::{payment, ORIGINATOR};
use super::remote_refusal_tests::{Held, Remote, FEE_LOCK};
use crate::services::mock::MockWalletServices;
use crate::storage::{FindOutputsArgs, WalletStorageReader};
use crate::{DraftRefusal, OutputMark, WalletOptions};
use bsv_rs::transaction::Transaction;
use bsv_rs::wallet::{CreateActionArgs, ListActionsArgs, SignActionArgs, WalletInterface};
use serde_json::{json, Value};

const PAID: u64 = 1_000;
const FEE: u64 = 1_500;

/// A wallet that gives the server up to `limit`, over a server that charges.
async fn charged(limit: Option<u64>) -> Remote {
    let services = MockWalletServices::builder().post_beef_success().build();
    let options = WalletOptions {
        max_server_fee: limit,
        ..Default::default()
    };
    let remote = Remote::with_options(services, options).await;
    *remote.server.fee.lock().unwrap() = Some(FEE);
    remote
}

fn asked(now: bool) -> CreateActionArgs {
    let mut args = payment(PAID);
    args.labels = Some(vec!["charged".to_string()]);
    let options = args.options.as_mut().unwrap();
    options.sign_and_process = Some(now);
    options.no_send = Some(false);
    args
}

/// The refusal at the door, read back from its message as a host reads it;
/// nothing is signed or posted, and the store holds nothing of the action.
async fn refusal(remote: &Remote, now: bool) -> DraftRefusal {
    let made = remote.wallet.create_action(asked(now), Some(ORIGINATOR));
    let error = made.await.expect_err("the draft was taken");
    let bsv_rs::Error::WalletRefusal { class, message } = &error else {
        panic!("signed in the call {now}: not a refusal: {error}");
    };
    assert_eq!(*class, bsv_rs::WalletRefusalClass::InvalidOperation);
    assert!(message.ends_with("; the action is released"), "{message}");
    let ended = Held {
        status: "failed".to_string(),
        coins: 0,
    };
    assert_eq!(remote.held(&remote.newest().await).await, ended);
    assert_eq!(remote.calls("processAction"), 0, "{message}");
    assert_eq!(remote.posts(), 0, "{message}");
    DraftRefusal::from_message(message).unwrap_or_else(|| panic!("not read back: {message}"))
}

/// The action made and signed at the door; its signed transaction.
async fn signed(remote: &Remote, now: bool) -> Transaction {
    let made = remote.wallet.create_action(asked(now), Some(ORIGINATOR));
    let made = made
        .await
        .unwrap_or_else(|e| panic!("in the call {now}: {e}"));
    if let Some(signable) = made.signable_transaction {
        let args = SignActionArgs {
            reference: bsv_rs::primitives::to_base64(&signable.reference),
            spends: Default::default(),
            options: None,
        };
        let done = remote.wallet.sign_action(args, Some(ORIGINATOR));
        done.await.unwrap();
    }
    let signed = remote.server.signed.lock().unwrap();
    assert_eq!(signed.len(), 1, "one transaction processed");
    Transaction::from_binary(&signed[0]).unwrap()
}

/// With no limit the refusal carries what the server asked and its mark.
#[tokio::test]
async fn a_server_fee_is_refused_where_the_host_set_no_limit() {
    for now in [true, false] {
        let expected = DraftRefusal::AddedOutput {
            vout: 1,
            satoshis: FEE,
            mark: OutputMark::ServerFee,
            limit: None,
        };
        assert_eq!(refusal(&charged(None).await, now).await, expected);
    }
}

#[tokio::test]
async fn a_server_fee_within_the_limit_is_signed_and_processed() {
    for now in [true, false] {
        for limit in [FEE, FEE + 1] {
            let remote = charged(Some(limit)).await;
            let tx = signed(&remote, now).await;
            let fees = tx.outputs().iter().filter(|output| {
                output.locking_script.to_hex() == FEE_LOCK && output.satoshis == Some(FEE)
            });
            assert_eq!(fees.count(), 1);
            assert_eq!(remote.calls("processAction"), 1);
            assert_eq!(remote.posts(), 1);
        }
    }
}

#[tokio::test]
async fn a_server_fee_above_the_limit_is_refused() {
    for now in [true, false] {
        let expected = DraftRefusal::AddedOutput {
            vout: 1,
            satoshis: FEE,
            mark: OutputMark::ServerFee,
            limit: Some(FEE - 1),
        };
        assert_eq!(refusal(&charged(Some(FEE - 1)).await, now).await, expected);
    }
}

fn outputs(draft: &mut Value) -> &mut Vec<Value> {
    draft["outputs"].as_array_mut().unwrap()
}

/// One fee in a draft, and only under the storage's mark.
#[tokio::test]
async fn a_second_fee_and_an_unmarked_output_are_refused_under_a_limit() {
    let second = |draft: &mut Value| {
        let mut again = outputs(draft)[1].clone();
        again["vout"] = json!(outputs(draft).len());
        again["satoshis"] = json!(1);
        outputs(draft).push(again);
    };
    let unmarked = |draft: &mut Value| outputs(draft)[1]["purpose"] = Value::Null;
    type Case = (fn(&mut Value), OutputMark, u64);
    let cases: [Case; 2] = [
        (second, OutputMark::SecondServerFee, 1),
        (unmarked, OutputMark::Other, FEE),
    ];
    for now in [true, false] {
        for (change, expected, asked) in cases {
            let remote = charged(Some(FEE)).await;
            remote.drafts(change);
            let DraftRefusal::AddedOutput {
                satoshis,
                mark,
                limit,
                ..
            } = refusal(&remote, now).await
            else {
                panic!("another refusal");
            };
            assert_eq!((satoshis, mark, limit), (asked, expected, Some(FEE)));
        }
    }
}

/// The amount a fee states is one of the amounts the sources' own bytes must
/// carry: stated under what the server took of the change the rest is a
/// miner's fee above its limit, stated over it the outputs pass the inputs.
#[tokio::test]
async fn a_server_fee_the_sources_bytes_do_not_agree_with_is_refused() {
    for now in [true, false] {
        let remote = charged(Some(FEE)).await;
        remote.drafts(|draft| outputs(draft)[1]["satoshis"] = json!(1));
        let under = refusal(&remote, now).await;
        assert!(matches!(under, DraftRefusal::Fee { .. }), "{under}");

        let remote = charged(Some(10 * FEE)).await;
        remote.drafts(|draft| outputs(draft)[1]["satoshis"] = json!(2 * FEE));
        let over = refusal(&remote, now).await;
        assert!(matches!(over, DraftRefusal::Overspent { .. }), "{over}");
    }
}

/// Where the store's abort does not end the action, the refusal of its fee
/// says so and names the action.
#[tokio::test]
async fn a_refused_fee_says_released_only_where_the_abort_did_it() {
    for now in [true, false] {
        for answers_nothing in [true, false] {
            let remote = charged(None).await;
            match answers_nothing {
                true => *remote.server.aborts_nothing.lock().unwrap() = true,
                false => remote.aborts_fail(),
            }
            let made = remote.wallet.create_action(asked(now), Some(ORIGINATOR));
            let error = made.await.expect_err("the draft was taken").to_string();
            let reference = remote.newest().await;
            let says = format!("the action {reference} is not released");
            assert!(error.contains(&says), "{now} {answers_nothing}: {error}");
            assert!(!error.contains("UTXOs released"), "{error}");
        }
    }
}

/// `listActions` counts the server's fee in what the action cost, and the
/// action's outputs hold it under its mark.
#[tokio::test]
async fn the_cost_of_an_action_counts_the_servers_fee() {
    let remote = charged(Some(FEE)).await;
    let tx = signed(&remote, true).await;
    let listed = remote.wallet.list_actions(
        ListActionsArgs {
            labels: vec!["charged".to_string()],
            label_query_mode: None,
            include_labels: None,
            include_inputs: None,
            include_input_source_locking_scripts: None,
            include_input_unlocking_scripts: None,
            include_outputs: Some(true),
            include_output_locking_scripts: None,
            limit: None,
            offset: None,
            seek_permission: None,
        },
        Some(ORIGINATOR),
    );
    let listed = listed.await.unwrap();
    let [action] = listed.actions.as_slice() else {
        panic!("one action: {listed:?}");
    };

    let mut held = 0;
    for input in tx.inputs() {
        let satoshis: i64 =
            sqlx::query_scalar("SELECT satoshis FROM outputs WHERE txid = ? AND vout = ?")
                .bind(input.get_source_txid().unwrap().to_string())
                .bind(input.source_output_index)
                .fetch_one(remote.scene.wallet.storage().pool())
                .await
                .unwrap();
        held += satoshis;
    }
    let paid: u64 = tx.outputs().iter().filter_map(|o| o.satoshis).sum();
    let miner = held - i64::try_from(paid).unwrap();
    assert!(miner > 0);
    let cost = i64::try_from(PAID + FEE).unwrap() + miner;
    assert_eq!(action.satoshis, -cost, "the payment, both fees");

    let shown = action.outputs.as_ref().unwrap();
    assert!(shown
        .iter()
        .any(|o| o.output_index == 1 && o.satoshis == FEE));
    let args = FindOutputsArgs {
        user_id: Some(remote.wallet.user_id),
        txid: Some(tx.id()),
        ..Default::default()
    };
    let auth = remote.wallet.auth();
    let kept = remote.wallet.storage().find_outputs(&auth, args).await;
    let kept = kept.unwrap();
    let fee = kept.iter().find(|output| output.vout == 1).unwrap();
    assert_eq!(fee.satoshis, i64::try_from(FEE).unwrap());
    assert_eq!(fee.provided_by, "storage");
    assert_eq!(fee.purpose.as_deref(), Some("storage-commission"));
    assert_eq!(
        fee.basket_id, None,
        "in no basket: no coin the wallet spends"
    );
}
