//! #1015: over a remote store the wallet itself posts the action it signed,
//! after the server's `processAction` has answered. `sendWithResults` says
//! what that post did, whatever the server's answer said of the action, and
//! the server is told of a take alone.

use super::named_input_tests::{payment, ORIGINATOR};
use super::remote_refusal_tests::Remote;
use crate::services::mock::MockWalletServices;
use bsv_rs::wallet::{SendWithResult, SendWithResultStatus, SignActionArgs, WalletInterface};
use serde_json::{json, Value};

/// What the server's `processAction` answers of the action.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Lists {
    /// `sending`, written ahead of any post.
    Sending,
    /// `unproven`: the server posted it too, or says so.
    Unproven,
    /// An empty list.
    Empty,
    /// No list.
    Nothing,
}

/// What the wallet's own post met.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Meets {
    Taken,
    Fault,
    Refused,
}

impl Meets {
    fn services(self) -> MockWalletServices {
        let services = MockWalletServices::builder();
        match self {
            Meets::Taken => services.post_beef_success(),
            Meets::Fault => services.post_beef_network_error("the call timed out"),
            Meets::Refused => services.post_beef_double_spend(&"aa".repeat(32), &"bb".repeat(32)),
        }
        .build()
    }
}

/// One payment by `createAction`, or deferred and by `signAction`: its txid
/// and the call's `sendWithResults`.
async fn paid(remote: &Remote, deferred: bool) -> (String, Option<Vec<SendWithResult>>) {
    let mut args = payment(1_000);
    let options = args.options.as_mut().unwrap();
    options.no_send = None;
    options.accept_delayed_broadcast = Some(false);
    options.sign_and_process = Some(!deferred);
    let made = remote.wallet.create_action(args, Some(ORIGINATOR)).await;
    let made = made.unwrap();
    let Some(signable) = made.signable_transaction else {
        return (made.txid.unwrap().to_string(), made.send_with_results);
    };
    let args = SignActionArgs {
        reference: bsv_rs::primitives::to_base64(&signable.reference),
        spends: Default::default(),
        options: None,
    };
    let signed = remote.wallet.sign_action(args, Some(ORIGINATOR)).await;
    let signed = signed.unwrap();
    (signed.txid.unwrap().to_string(), signed.send_with_results)
}

/// Every answer of the server's beside every outcome of the wallet's post,
/// at both doors: one entry for the action, `unproven` after a take and
/// `sending` after anything else.
#[tokio::test]
async fn send_with_results_say_what_the_wallets_own_post_did() {
    let mut wrong = Vec::new();
    for lists in [
        Lists::Sending,
        Lists::Unproven,
        Lists::Empty,
        Lists::Nothing,
    ] {
        for meets in [Meets::Taken, Meets::Fault, Meets::Refused] {
            let remote = Remote::with_services(meets.services()).await;
            remote.processed(move |answer| {
                let list = &mut answer["sendWithResults"];
                match lists {
                    Lists::Sending => assert_eq!(list[0]["status"], "sending"),
                    Lists::Unproven => list[0]["status"] = json!("unproven"),
                    Lists::Empty => *list = json!([]),
                    Lists::Nothing => *list = Value::Null,
                }
            });
            for deferred in [false, true] {
                let before = remote.wallet.services().call_count("post_beef");
                let (txid, results) = paid(&remote, deferred).await;
                let posts = remote.wallet.services().call_count("post_beef") - before;
                assert_eq!(posts, 1, "the wallet posted it");
                let told = match meets {
                    Meets::Taken => SendWithResultStatus::Unproven,
                    Meets::Fault | Meets::Refused => SendWithResultStatus::Sending,
                };
                let said: Option<Vec<_>> = results.map(|list| {
                    list.iter()
                        .map(|r| (r.txid.to_string(), r.status))
                        .collect()
                });
                if said != Some(vec![(txid, told)]) {
                    let door = ["createAction", "signAction"][usize::from(deferred)];
                    let said: Option<Vec<_>> =
                        said.map(|list| list.into_iter().map(|(_, status)| status).collect());
                    wrong.push(format!(
                        "{door}, the server {lists:?}, the post {meets:?}: {said:?}, not {told:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "not as told:\n{}", wrong.join("\n"));
}

/// The server is told of a take and of nothing else: a fault or a refusal
/// sends no `updateTransactionStatusAfterBroadcast`, at either door.
#[tokio::test]
async fn the_server_is_told_of_a_take_alone() {
    for (meets, told) in [(Meets::Taken, 1), (Meets::Fault, 0), (Meets::Refused, 0)] {
        for deferred in [false, true] {
            let remote = Remote::with_services(meets.services()).await;
            paid(&remote, deferred).await;
            assert_eq!(remote.calls("processAction"), 1);
            let calls = remote.calls("updateTransactionStatusAfterBroadcast");
            assert_eq!(calls, told, "{meets:?}, deferred {deferred}");
        }
    }
}
