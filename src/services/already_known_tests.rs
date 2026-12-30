//! A broadcaster's own answer that it already holds the transaction is a
//! take: each real provider client against a local mock server, the answer
//! it gives for a transaction it already has, classed as an accepting
//! entry under the txid. A conflict, a double-spend word and a script or
//! policy failure stay what they are.

use bsv_rs::transaction::{Beef, MerklePath};

use super::provider_entry_tests::spending;
use super::providers::arcade::Arcade;
use super::{Arc, Bitails, Chain, Holding, WhatsOnChain};

/// A proven parent and an unproven T spending it: the BEEF, T's txid and
/// T's bytes.
pub(crate) fn one() -> (Vec<u8>, String, Vec<u8>) {
    let parent = spending(&"11".repeat(32), 5_000);
    let t = spending(&parent.id(), 4_500);
    let mut beef = Beef::new();
    let bump = beef.merge_bump(MerklePath::from_coinbase_txid(parent.txid(), 800_000));
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    beef.merge_raw_tx(t.to_binary(), None).unwrap();
    (beef.to_binary().unwrap(), t.id(), t.to_binary())
}

/// `WhatsOnChain` relays its node's refusal as text under a non-2xx code:
/// "already in the mempool" and "already in block chain" are takes, under
/// either outer code; the node's `txn-already-known` is a fault, a conflict
/// a double spend and a script failure no take.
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
            false,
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
/// string: -27 (already in the mempool) is a take, and so is the node's word
/// that it has the transaction under any code it relays (`-26`, `-25`); a
/// conflict stays a double spend and a script failure a fault.
#[tokio::test]
async fn bitails_already_in_mempool_is_a_take() {
    let (_, txid, raw) = one();
    // (the body, take, double spend)
    let cells = [
        (
            r#"[{"error":{"code":-26,"message":"257: txn-already-known"}}]"#,
            true,
            false,
        ),
        (
            r#"[{"error":{"code":"-26","message":"txn-already-known"}}]"#,
            true,
            false,
        ),
        (
            r#"[{"error":{"code":-25,"message":"Transaction already in the mempool"}}]"#,
            true,
            false,
        ),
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
        assert!(!entry.orphan_mempool, "{body}: {entry:?}");
        if take {
            assert_eq!(entry.holding, Holding::Holds, "{body}");
            assert_eq!(entry.data.as_deref(), Some("already-in-mempool"), "{body}");
        }
    }
    // Under the same code a word that is no "has it" is no take.
    let mut server = super::mock_server().await;
    let failed = r#"[{"error":{"code":-26,"message":"16: mandatory-script-verify-flag-failed"}}]"#;
    let posted = server.mock("POST", "/tx/broadcast/multi").with_status(201);
    let _posted = posted.with_body(failed).create_async().await;
    let bitails = Bitails::with_base_url(Chain::Main, &format!("{}/", server.url()));
    assert!(!bitails.broadcast(&raw).await.unwrap().is_success());
}

/// A text that only CONTAINS the node's words for "already known" is not the
/// node saying so: no take, by either explorer. Whether the broadcaster holds
/// the transaction is read the looser way: it still does.
#[tokio::test]
async fn a_longer_text_with_the_nodes_words_is_no_take_and_still_holds() {
    let (_, _, raw) = one();
    let mut wrong = Vec::new();
    for text in [
        "not Transaction already in the mempool at all, a proxy says",
        "Transaction already in the mempool: check timed out",
        "Transaction already in block chain, or so a proxy says",
        "lookup of already-in-mempool failed",
        "error: 257: txn-already-in-mempool was not found",
    ] {
        for (code, whatsonchain) in [("400", true), ("500", true), ("-25", false), ("-26", false)] {
            let mut server = super::mock_server().await;
            let entry = if whatsonchain {
                let answer = server
                    .mock("POST", "/tx/raw")
                    .with_status(code.parse().unwrap())
                    .with_body(format!("\"unexpected response code 500: {text}\"\n"));
                let _answer = answer.create_async().await;
                let woc = WhatsOnChain::with_base_url(Chain::Main, &server.url());
                woc.post_raw_tx(&hex::encode(&raw)).await.unwrap()
            } else {
                let answer = server
                    .mock("POST", "/tx/broadcast/multi")
                    .with_status(201)
                    .with_body(format!(
                        r#"[{{"error":{{"code":{code},"message":"{text}"}}}}]"#
                    ));
                let _answer = answer.create_async().await;
                let bitails = Bitails::with_base_url(Chain::Main, &format!("{}/", server.url()));
                bitails.broadcast(&raw).await.unwrap()
            };
            if entry.is_success() || entry.holding != Holding::Holds {
                let (status, holding) = (&entry.status, entry.holding);
                wrong.push(format!("{code} {text:?}: {status}, {holding:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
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
/// current word: a held one is a take; a refused one keeps its refusal, which
/// is a verdict by its code alone.
#[tokio::test]
async fn arcade_current_word_of_a_held_transaction_is_a_take() {
    for (word, code, take) in [
        ("SEEN_ON_NETWORK", 202, true),
        ("MINED", 202, true),
        ("REJECTED", 467, false),
        ("REJECTED", 202, false),
    ] {
        let (beef, txid, _) = one();
        let mut server = super::mock_server().await;
        let _posted = server
            .mock("POST", "/tx")
            .with_status(202)
            .with_header("content-type", "application/json")
            .with_body(format!(
                r#"{{"txid":"{txid}","status":{code},"txStatus":"{word}"}}"#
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
            let definitive = crate::storage::is_definitive_rejection(entry);
            assert_eq!(definitive, code == 467, "{entry:?}");
        }
    }
}
