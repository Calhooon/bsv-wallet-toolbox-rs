//! A broadcaster's own answer that it already holds the transaction is a
//! take: each real provider client against a local mock server, the answer
//! it gives for a transaction it already has, classed as an accepting
//! entry under the txid. A conflict, a double-spend word and a script or
//! policy failure stay what they are.

use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};

use super::providers::arcade::Arcade;
use super::{Arc, Bitails, Chain, WhatsOnChain};

fn spending(parent: &str, satoshis: u64) -> Transaction {
    let mut input = TransactionInput::new(parent.to_string(), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    let mut tx = Transaction::new();
    tx.inputs_mut().push(input);
    tx.outputs_mut().push(TransactionOutput {
        satoshis: Some(satoshis),
        locking_script: LockingScript::from_hex(&format!("14{}757551", "00".repeat(20))).unwrap(),
        change: false,
    });
    tx
}

/// A proven parent and an unproven T spending it: the BEEF, T's txid and
/// T's bytes.
fn one() -> (Vec<u8>, String, Vec<u8>) {
    let parent = spending(&"11".repeat(32), 5_000);
    let t = spending(&parent.id(), 4_500);
    let mut beef = Beef::new();
    let bump = beef.merge_bump(MerklePath::from_coinbase_txid(&parent.id(), 800_000));
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    beef.merge_raw_tx(t.to_binary(), None).unwrap();
    (beef.to_binary().unwrap(), t.id(), t.to_binary())
}

/// WhatsOnChain relays its node's refusal as text under a non-2xx code:
/// "already in the mempool", the node's `txn-already-known` and "already
/// in block chain" are takes, under either outer code; a conflict stays a
/// double spend and a script failure is no take.
#[tokio::test]
async fn whatsonchain_already_known_is_a_take() {
    let (_, txid, raw) = one();
    // (the outer HTTP code, the body, take, double spend)
    let cells = [
        (
            400,
            "unexpected response code 500: Transaction already in the mempool",
            true,
            false,
        ),
        (
            500,
            "unexpected response code 500: Transaction already in the mempool",
            true,
            false,
        ),
        (
            400,
            "unexpected response code 500: 257: txn-already-known",
            true,
            false,
        ),
        (
            400,
            "unexpected response code 500: Transaction already in block chain",
            true,
            false,
        ),
        (
            400,
            "unexpected response code 500: 258: txn-mempool-conflict",
            false,
            true,
        ),
        (
            400,
            "unexpected response code 500: 16: mandatory-script-verify-flag-failed",
            false,
            false,
        ),
    ];
    for (code, body, take, double_spend) in cells {
        let mut server = super::mock_server().await;
        let _posted = server
            .mock("POST", "/tx/raw")
            .with_status(code)
            .with_body(body)
            .create_async()
            .await;
        let woc = WhatsOnChain::with_base_url(Chain::Main, &server.url());
        let entry = woc.post_raw_tx(&hex::encode(&raw)).await.unwrap();
        assert_eq!(entry.txid, txid, "{body}");
        assert_eq!(entry.is_success(), take, "{code} {body}: {entry:?}");
        assert_eq!(entry.double_spend, double_spend, "{code} {body}: {entry:?}");
        if take {
            assert!(!entry.service_error, "{code} {body}: {entry:?}");
        }
    }
}

/// Bitails answers per transaction with an error code, a JSON number or a
/// string: -27 (already in the mempool) is a take; -25 with a conflict
/// word stays a double spend.
#[tokio::test]
async fn bitails_already_in_mempool_is_a_take() {
    let (_, txid, raw) = one();
    // (the body, take, double spend)
    let cells = [
        (
            r#"[{"error":{"code":-27,"message":"already-in-mempool"}}]"#,
            true,
            false,
        ),
        (
            r#"[{"error":{"code":"-27","message":"already-in-mempool"}}]"#,
            true,
            false,
        ),
        (
            r#"[{"error":{"code":-25,"message":"txn-mempool-conflict: double spend"}}]"#,
            false,
            true,
        ),
    ];
    for (body, take, double_spend) in cells {
        let mut server = super::mock_server().await;
        let _posted = server
            .mock("POST", "/tx/broadcast/multi")
            .with_status(201)
            .with_header("content-type", "application/json")
            .with_body(body)
            .create_async()
            .await;
        let bitails = Bitails::with_base_url(Chain::Main, &format!("{}/", server.url()));
        let entry = bitails.broadcast(&raw).await.unwrap();
        assert_eq!(entry.txid, txid, "{body}");
        assert_eq!(entry.is_success(), take, "{body}: {entry:?}");
        assert_eq!(entry.double_spend, double_spend, "{body}: {entry:?}");
        assert!(!entry.service_error, "{body}: {entry:?}");
    }
}

/// Classic ARC answers a repeat with 200 and the transaction's current
/// word: a held one (`SEEN_ON_NETWORK`, `MINED`) is a take; a
/// double-spend word stays a refusal.
#[tokio::test]
async fn arc_current_word_of_a_held_transaction_is_a_take() {
    for (word, take) in [
        ("SEEN_ON_NETWORK", true),
        ("MINED", true),
        ("DOUBLE_SPEND_ATTEMPTED", false),
    ] {
        let (beef, txid, _) = one();
        let mut server = super::mock_server().await;
        let _posted = server
            .mock("POST", "/v1/tx")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(format!(r#"{{"txid":"{txid}","txStatus":"{word}"}}"#))
            .create_async()
            .await;
        let arc = Arc::new(server.url(), None, Some("arc")).unwrap();
        let result = arc
            .post_beef(&beef, std::slice::from_ref(&txid))
            .await
            .unwrap();
        let entry = result.txid_results.iter().find(|r| r.txid == txid).unwrap();
        assert_eq!(entry.is_success(), take, "{word}: {entry:?}");
        assert_eq!(entry.double_spend, !take, "{word}: {entry:?}");
    }
}

/// Arcade answers a repeat of `POST /tx` with 2xx and the transaction's
/// current word: a held one is a take; a refused one keeps its refusal.
#[tokio::test]
async fn arcade_current_word_of_a_held_transaction_is_a_take() {
    for (word, take) in [
        ("SEEN_ON_NETWORK", true),
        ("MINED", true),
        ("REJECTED", false),
    ] {
        let (beef, txid, _) = one();
        let mut server = super::mock_server().await;
        let _posted = server
            .mock("POST", "/tx")
            .with_status(202)
            .with_header("content-type", "application/json")
            .with_body(format!(
                r#"{{"txid":"{txid}","status":202,"txStatus":"{word}"}}"#
            ))
            .create_async()
            .await;
        let arcade = Arcade::new(server.url(), None, None).unwrap();
        let result = arcade
            .post_beef(&beef, std::slice::from_ref(&txid))
            .await
            .unwrap();
        let entry = result.txid_results.iter().find(|r| r.txid == txid).unwrap();
        assert_eq!(entry.is_success(), take, "{word}: {entry:?}");
        if !take {
            assert!(crate::storage::is_definitive_rejection(entry), "{entry:?}");
        }
    }
}
