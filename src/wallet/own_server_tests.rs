//! What the wallet does with an input its caller names where the server
//! answers it as a coin of the wallet's own: first and in the order named,
//! `providedBy` "storage", `type` "P2PKH", `unlockingScriptLength` 106, the
//! value, the locking script and the derivation of the server's row, no
//! `sourceTransaction`, the source's bytes in `inputBeef`, and nothing of
//! the caller's unlocking script or its length. The input stays the
//! caller's: it carries the caller's script or none, never a signature the
//! wallet made for it.

use super::named_input_tests::{payment, script_for_create_action, ORIGINATOR};
use super::remote_refusal_tests::Remote;
use bsv_rs::transaction::Transaction;
use bsv_rs::wallet::{CreateActionArgs, SignActionArgs, WalletInterface};
use serde_json::{json, Value};

async fn remote() -> Remote {
    let remote = Remote::new().await;
    remote.drafts(|draft| {
        let input = &mut draft["inputs"][0];
        assert!(
            input["derivationPrefix"].is_string(),
            "the row's derivation"
        );
        input["providedBy"] = json!("storage");
        input["type"] = json!("P2PKH");
        input["unlockingScriptLength"] = json!(106);
        input["sourceTransaction"] = Value::Null;
    });
    remote
}

fn naming(remote: &Remote, script: Option<Vec<u8>>, now: bool) -> CreateActionArgs {
    let length = script.is_none().then_some(110);
    let mut args = payment(150_000);
    args.inputs = Some(vec![remote.scene.caller_input(
        script,
        length,
        "a stored coin",
    )]);
    args.options.as_mut().unwrap().sign_and_process = Some(now);
    args
}

/// The script of input 0 of the one transaction the server was handed.
fn first_script(remote: &Remote) -> Vec<u8> {
    let signed = remote.server.signed.lock().unwrap();
    assert_eq!(signed.len(), 1);
    let tx = Transaction::from_binary(&signed[0]).unwrap();
    assert!(
        tx.inputs().len() >= 2,
        "the wallet's own coins pay the rest"
    );
    tx.inputs()[0]
        .unlocking_script
        .as_ref()
        .unwrap()
        .to_binary()
}

fn sign(reference: &[u8]) -> SignActionArgs {
    SignActionArgs {
        reference: bsv_rs::primitives::to_base64(reference),
        spends: Default::default(),
        options: None,
    }
}

#[tokio::test]
async fn a_named_input_answered_as_the_wallets_coin_keeps_the_callers_script() {
    for now in [true, false] {
        let remote = remote().await;
        let script = script_for_create_action(&remote.scene);
        let args = naming(&remote, Some(script.clone()), now);
        let made = remote.wallet.create_action(args, Some(ORIGINATOR)).await;
        let made = made.unwrap_or_else(|e| panic!("signed in the call {now}: {e}"));
        if let Some(signable) = made.signable_transaction {
            let signed = remote
                .wallet
                .sign_action(sign(&signable.reference), Some(ORIGINATOR));
            signed.await.unwrap();
        }
        assert_eq!(first_script(&remote), script, "signed in the call {now}");
    }
}

#[tokio::test]
async fn a_named_input_answered_as_the_wallets_coin_is_not_signed_for_its_caller() {
    let remote = remote().await;
    let args = naming(&remote, None, true);
    let made = remote.wallet.create_action(args, Some(ORIGINATOR)).await;
    let signable = made.unwrap().signable_transaction.unwrap();
    let signed = remote
        .wallet
        .sign_action(sign(&signable.reference), Some(ORIGINATOR));
    let error = signed.await.expect_err("signed for the caller").to_string();
    let says = "The inputs[0].unlockScript parameter must be valid.";
    assert!(error.contains(says), "{error}");
    assert!(remote.server.signed.lock().unwrap().is_empty());
}
