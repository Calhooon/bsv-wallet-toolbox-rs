//! A provider reports for a txid only what the broadcaster said of that
//! txid: each real provider client against a local mock server, posting a
//! bundle of an unproven ancestor A and its child T.
//!
//! Arcade's `POST /tx` answers for the one txid it names and its `/txs`
//! summary for none; classic ARC's submit answers for one txid and every
//! other posted txid has its own status read; `WhatsOnChain` and Bitails
//! broadcast each transaction alone, so an entry is that transaction's
//! own answer.

use std::collections::HashSet;

use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};

use super::providers::arcade::Arcade;
use super::{Arc, Bitails, Chain, PostBeefResult, PostTxResultForTxid, WhatsOnChain};

fn input(txid: &str, vout: u32) -> TransactionInput {
    let mut input = TransactionInput::new(crate::tid(txid), vout);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    input
}

/// A transaction spending `parent`'s output 0 to one output.
pub(crate) fn spending(parent: &str, satoshis: u64) -> Transaction {
    let mut tx = Transaction::new();
    tx.inputs_mut().push(input(parent, 0));
    tx.outputs_mut().push(TransactionOutput {
        satoshis: Some(satoshis),
        locking_script: LockingScript::from_hex(&format!("14{}757551", "00".repeat(20))).unwrap(),
        change: false,
    });
    tx
}

/// A proven parent, an unproven A spending it, an unproven T spending A.
pub(crate) struct Bundle {
    pub(crate) beef: Vec<u8>,
    pub(crate) a: String,
    pub(crate) t: String,
    pub(super) a_hex: String,
    pub(super) t_hex: String,
}

pub(crate) fn bundle() -> Bundle {
    let parent = spending(&"11".repeat(32), 5_000);
    let a = spending(&parent.id(), 4_500);
    let t = spending(&a.id(), 4_000);
    let mut beef = Beef::new();
    let bump = beef.merge_bump(MerklePath::from_coinbase_txid(parent.txid(), 800_000));
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    beef.merge_raw_tx(a.to_binary(), None).unwrap();
    beef.merge_raw_tx(t.to_binary(), None).unwrap();
    Bundle {
        beef: beef.to_binary().unwrap(),
        a: a.id(),
        t: t.id(),
        a_hex: hex::encode(a.to_binary()),
        t_hex: hex::encode(t.to_binary()),
    }
}

fn entries<'a>(result: &'a PostBeefResult, txid: &str) -> Vec<&'a PostTxResultForTxid> {
    result
        .txid_results
        .iter()
        .filter(|r| r.txid == txid)
        .collect()
}

fn accepting(result: &PostBeefResult, txid: &str) -> bool {
    entries(result, txid).iter().any(|r| r.is_success())
}

fn json(mock: mockito::Mock, status: usize, body: String) -> mockito::Mock {
    mock.with_status(status)
        .with_header("content-type", "application/json")
        .with_body(body)
}

/// Arcade's `/txs` summary speaks of no transaction: the answer accepts
/// the batch and carries no entry for A or for T.
#[tokio::test]
async fn arcade_batch_summary_writes_no_entry_for_any_txid() {
    let b = bundle();
    let mut server = super::mock_server().await;
    let posted = json(
        server.mock("POST", "/txs"),
        202,
        r#"{"duplicates":0,"submitted":2,"total":2}"#.to_string(),
    )
    .expect(1)
    .create_async()
    .await;
    let arcade = Arcade::new(server.url(), None, None).unwrap();
    let result = arcade
        .post_beef(&b.beef, &[b.a.clone(), b.t.clone()])
        .await
        .unwrap();
    posted.assert_async().await;
    assert_eq!(result.status, "success");
    assert!(result.txid_results.is_empty(), "{:?}", result.txid_results);
    assert!(!accepting(&result, &b.a) && !accepting(&result, &b.t));
}

/// Arcade's `/tx` answers for the txid it names: with A left out of the
/// send, the answer speaks of T and A has no entry.
#[tokio::test]
async fn arcade_single_answer_is_the_named_txids_alone() {
    let b = bundle();
    let mut server = super::mock_server().await;
    let posted = json(
        server.mock("POST", "/tx"),
        202,
        format!(r#"{{"txid":"{}","status":202,"txStatus":"RECEIVED"}}"#, b.t),
    )
    .expect(1)
    .create_async()
    .await;
    let arcade = Arcade::new(server.url(), None, None).unwrap();
    let seen = HashSet::from([b.a.clone()]);
    let (result, _) = arcade
        .post_beef_seen(&b.beef, &[b.a.clone(), b.t.clone()], &seen)
        .await
        .unwrap();
    posted.assert_async().await;
    assert!(accepting(&result, &b.t), "{:?}", result.txid_results);
    assert!(
        entries(&result, &b.a).is_empty(),
        "{:?}",
        result.txid_results
    );
}

/// An accepting `/tx` answer that names another txid than the subject is
/// that txid's, never the subject's.
#[tokio::test]
async fn arcade_single_answer_naming_another_txid_is_not_the_subjects() {
    let b = bundle();
    let other = "cd".repeat(32);
    let mut server = super::mock_server().await;
    let _posted = json(
        server.mock("POST", "/tx"),
        202,
        format!(r#"{{"txid":"{other}","status":202,"txStatus":"RECEIVED"}}"#),
    )
    .create_async()
    .await;
    let arcade = Arcade::new(server.url(), None, None).unwrap();
    let seen = HashSet::from([b.a.clone()]);
    let (result, _) = arcade
        .post_beef_seen(&b.beef, std::slice::from_ref(&b.t), &seen)
        .await
        .unwrap();
    assert!(!accepting(&result, &b.t), "{:?}", result.txid_results);
    assert!(accepting(&result, &other), "{:?}", result.txid_results);
}

/// A refused `/txs` batch does not say which transaction it refuses: a
/// fault for the subject, not its rejection, and no entry for A.
#[tokio::test]
async fn arcade_refused_batch_is_a_fault_for_the_subject() {
    let b = bundle();
    let mut server = super::mock_server().await;
    let _posted = server
        .mock("POST", "/txs")
        .with_status(422)
        .with_body("unprocessable")
        .create_async()
        .await;
    let arcade = Arcade::new(server.url(), None, None).unwrap();
    let result = arcade
        .post_beef(&b.beef, &[b.a.clone(), b.t.clone()])
        .await
        .unwrap();
    assert_eq!(result.status, "error");
    let of_t = entries(&result, &b.t);
    assert_eq!(of_t.len(), 1, "{:?}", result.txid_results);
    assert!(of_t[0].service_error, "{:?}", of_t[0]);
    assert!(!crate::storage::is_definitive_rejection(of_t[0]));
    assert!(
        entries(&result, &b.a).is_empty(),
        "{:?}",
        result.txid_results
    );
}

/// A refused `/tx` carried one transaction: its refusal, by the code in the
/// body.
#[tokio::test]
async fn arcade_refused_single_is_that_transactions_refusal() {
    let b = bundle();
    let mut server = super::mock_server().await;
    let _posted = server
        .mock("POST", "/tx")
        .with_status(400)
        .with_body(r#"{"status":461,"error":"unprocessable"}"#)
        .create_async()
        .await;
    let arcade = Arcade::new(server.url(), None, None).unwrap();
    let seen = HashSet::from([b.a.clone()]);
    let (result, _) = arcade
        .post_beef_seen(&b.beef, std::slice::from_ref(&b.t), &seen)
        .await
        .unwrap();
    let of_t = entries(&result, &b.t);
    assert_eq!(of_t.len(), 1, "{:?}", result.txid_results);
    assert_eq!(of_t[0].status, "400");
    assert!(!of_t[0].service_error);
}

/// Classic ARC: the submit answers for T; A, posted with it, has its own
/// status read whatever its place in the list, and its entry is that
/// read's word (here a refusal: no accepting entry for A on T's word).
#[tokio::test]
async fn arc_reads_the_status_of_every_posted_txid_the_submit_did_not_answer() {
    for (word, a_accepts) in [("REJECTED", false), ("STORED", true)] {
        let b = bundle();
        let mut server = super::mock_server().await;
        let _posted = json(
            server.mock("POST", "/v1/tx"),
            200,
            format!(r#"{{"txid":"{}","txStatus":"SEEN_ON_NETWORK"}}"#, b.t),
        )
        .create_async()
        .await;
        let read = json(
            server.mock("GET", format!("/v1/tx/{}", b.a).as_str()),
            200,
            format!(r#"{{"txid":"{}","txStatus":"{word}"}}"#, b.a),
        )
        .expect(1)
        .create_async()
        .await;
        let arc = Arc::new(server.url(), None, Some("arc")).unwrap();
        let result = arc
            .post_beef(&b.beef, &[b.a.clone(), b.t.clone()])
            .await
            .unwrap();
        read.assert_async().await;
        assert!(
            accepting(&result, &b.t),
            "{word}: {:?}",
            result.txid_results
        );
        let of_a = entries(&result, &b.a);
        assert_eq!(of_a.len(), 1, "{word}: {:?}", result.txid_results);
        assert_eq!(of_a[0].data.as_deref(), Some(word));
        assert_eq!(of_a[0].is_success(), a_accepts, "{word}");
    }
}

/// `WhatsOnChain` broadcasts each transaction alone: A accepted and T
/// refused are each that transaction's own answer.
#[tokio::test]
async fn whatsonchain_entry_is_each_transactions_own_answer() {
    let b = bundle();
    let mut server = super::mock_server().await;
    let _a = server
        .mock("POST", "/tx/raw")
        .match_body(mockito::Matcher::Regex(b.a_hex.clone()))
        .with_status(200)
        .with_body(format!("\"{}\"", b.a))
        .create_async()
        .await;
    let _t = server
        .mock("POST", "/tx/raw")
        .match_body(mockito::Matcher::Regex(b.t_hex.clone()))
        .with_status(400)
        .with_body("unexpected response code 500: 258: txn-mempool-conflict")
        .create_async()
        .await;
    let woc = WhatsOnChain::with_base_url(Chain::Main, &server.url());
    let result = woc
        .post_beef(&b.beef, &[b.a.clone(), b.t.clone()])
        .await
        .unwrap();
    assert!(accepting(&result, &b.a), "{:?}", result.txid_results);
    let of_t = entries(&result, &b.t);
    assert_eq!(of_t.len(), 1, "{:?}", result.txid_results);
    assert!(
        !of_t[0].is_success() && of_t[0].double_spend,
        "{:?}",
        of_t[0]
    );
}

/// Bitails broadcasts each transaction alone: A accepted and T refused
/// are each that transaction's own answer.
#[tokio::test]
async fn bitails_entry_is_each_transactions_own_answer() {
    let b = bundle();
    let mut server = super::mock_server().await;
    let _a = json(
        server
            .mock("POST", "/tx/broadcast/multi")
            .match_body(mockito::Matcher::Regex(b.a_hex.clone())),
        201,
        format!(r#"[{{"txid":"{}"}}]"#, b.a),
    )
    .create_async()
    .await;
    let _t = json(
        server
            .mock("POST", "/tx/broadcast/multi")
            .match_body(mockito::Matcher::Regex(b.t_hex.clone())),
        201,
        r#"[{"error":{"code":"-25","message":"txn-mempool-conflict: double spend"}}]"#.to_string(),
    )
    .create_async()
    .await;
    let bitails = Bitails::with_base_url(Chain::Main, &format!("{}/", server.url()));
    let result = bitails
        .post_beef(&b.beef, &[b.a.clone(), b.t.clone()])
        .await
        .unwrap();
    assert!(accepting(&result, &b.a), "{:?}", result.txid_results);
    let of_t = entries(&result, &b.t);
    assert_eq!(of_t.len(), 1, "{:?}", result.txid_results);
    assert!(
        !of_t[0].is_success() && of_t[0].double_spend,
        "{:?}",
        of_t[0]
    );
}

/// Classic ARC's status document for A that names a third transaction is no
/// word about A: A's entry is a fault, never a success.
#[tokio::test]
async fn arc_status_document_naming_a_third_txid_is_not_the_members() {
    let b = bundle();
    let mut server = super::mock_server().await;
    let _posted = json(
        server.mock("POST", "/v1/tx"),
        200,
        format!(r#"{{"txid":"{}","txStatus":"SEEN_ON_NETWORK"}}"#, b.t),
    )
    .create_async()
    .await;
    let _read = json(
        server.mock("GET", format!("/v1/tx/{}", b.a).as_str()),
        200,
        format!(r#"{{"txid":"{}","txStatus":"MINED"}}"#, "cd".repeat(32)),
    )
    .create_async()
    .await;
    let arc = Arc::new(server.url(), None, None).unwrap();
    let result = arc
        .post_beef(&b.beef, &[b.a.clone(), b.t.clone()])
        .await
        .unwrap();
    assert!(accepting(&result, &b.t), "{:?}", result.txid_results);
    let of_a = entries(&result, &b.a);
    assert_eq!(of_a.len(), 1, "{:?}", result.txid_results);
    assert!(!of_a[0].is_success() && of_a[0].service_error, "{of_a:?}");
}
