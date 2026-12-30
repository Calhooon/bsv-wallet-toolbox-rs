//! Each broadcaster's answer says whether it holds the transaction (#1021):
//! every real provider client against a local mock server. The explorers'
//! rows are the answers recorded in `already_known_tests.rs`,
//! `provider_entry_tests.rs` and the reference's
//! `processingErrors/arcSuccessError.json`, and every shape of fault their
//! code reads; ARC's and Arcade's are swept against the rule the post
//! record had before, which must not move.

use super::already_known_tests::one;
use super::provider_entry_tests::bundle;
use super::providers::arc::status_codes::is_rejection;
use super::providers::arcade::Arcade;
use super::{Arc, Bitails, Chain, Holding, PostTxResultForTxid, WhatsOnChain};
use Holding::{DoesNotHold, Holds, NotKnown};

/// The answer of a mocked `path`, and the server that gives it.
async fn answering(path: &str, code: usize, body: &str) -> super::MockServer {
    let mut server = super::mock_server().await;
    server
        .mock("POST", path)
        .with_status(code)
        .with_header("content-type", "application/json")
        .with_body(body)
        .create_async()
        .await;
    server
}

/// `WhatsOnChain`: the node's word is what follows `unexpected response code
/// 500: `, and only a word about the transaction says anything of it.
#[tokio::test]
async fn whatsonchain_says_whether_its_node_holds_it() {
    let (_, txid, raw) = one();
    let node = |word: &str| format!("unexpected response code 500: {word}");
    let cells = [
        (200, format!("\"{txid}\""), Holds),
        // The node has it.
        (400, node("Transaction already in the mempool"), Holds),
        (500, node("Transaction already in the mempool"), Holds),
        (400, node("Transaction already in block chain"), Holds),
        // Its outcome is a fault, as at the reference; the node has it.
        (400, node("257: txn-already-known"), Holds),
        // The same word cut short: the code says the node has it.
        (400, node("257: txn-alre"), Holds),
        // The node refuses it, by a text that is its refusal.
        (400, node("258: txn-mempool-conflict"), DoesNotHold),
        (400, node("Missing inputs"), DoesNotHold),
        (
            400,
            node("16: mandatory-script-verify-flag-failed"),
            DoesNotHold,
        ),
        // Faults of the call: a 5xx, a 429, a word not about the
        // transaction, a body with no node's word in it.
        (500, node("258: txn-mempool-conflict"), NotKnown),
        (502, node("Missing inputs"), NotKnown),
        (500, "no answer".to_string(), NotKnown),
        (
            503,
            "<html>Service Unavailable</html>".to_string(),
            NotKnown,
        ),
        (429, "Too Many Requests".to_string(), NotKnown),
        (400, node("Work queue depth exceeded"), NotKnown),
        // A code with a reason that is no refusal of the node's.
        (400, node("502: Bad Gateway"), NotKnown),
        (400, node("txn-mempool-conflict check timed out"), NotKnown),
        (400, node("256: absurdly-high-fee"), NotKnown),
        (400, node("Loading block index..."), NotKnown),
        (400, node(""), NotKnown),
        (400, "258: txn-mempool-conflict".to_string(), NotKnown),
        (400, String::new(), NotKnown),
    ];
    for (code, body, holding) in cells {
        let server = answering("/tx/raw", code, &body).await;
        let woc = WhatsOnChain::with_base_url(Chain::Main, &server.url());
        let entry = woc.post_raw_tx(&hex::encode(&raw)).await.unwrap();
        assert_eq!(entry.holding, holding, "{code} {body}: {entry:?}");
    }
    let unreachable = WhatsOnChain::with_base_url(Chain::Main, "http://127.0.0.1:1");
    let entry = unreachable.post_raw_tx(&hex::encode(&raw)).await.unwrap();
    assert_eq!(entry.holding, NotKnown, "{entry:?}");
}

/// Bitails: the node's word is an error of one of the codes the node gives a
/// transaction. No answer with `-26` is recorded: its row is the shape the
/// provider parses, with the node's own text.
#[tokio::test]
async fn bitails_says_whether_its_node_holds_it() {
    let (beef, txid, raw) = one();
    let error = |code: &str, message: &str| {
        format!(r#"[{{"error":{{"code":{code},"message":"{message}"}}}}]"#)
    };
    let cells = [
        (201, format!(r#"[{{"txid":"{txid}"}}]"#), Some(Holds)),
        (201, error("-27", "already-in-mempool"), Some(Holds)),
        (201, error("\"-27\"", "already-in-mempool"), Some(Holds)),
        (201, error("-26", "257: txn-already-known"), Some(Holds)),
        (
            201,
            error("-25", "txn-mempool-conflict: double spend"),
            Some(DoesNotHold),
        ),
        (201, error("-25", "missing-inputs"), Some(DoesNotHold)),
        (
            201,
            error("-26", "16: mandatory-script-verify-flag-failed"),
            Some(DoesNotHold),
        ),
        // The node's code with no text, or with a text that is no refusal:
        // nothing is said of what the node holds.
        (201, error("-25", ""), Some(NotKnown)),
        (201, error("-26", ""), Some(NotKnown)),
        (201, error("-25", "request timed out"), Some(NotKnown)),
        (201, error("-26", "Bad Gateway"), Some(NotKnown)),
        (
            201,
            error("-25", "txn-mempool-conflict check timed out"),
            Some(NotKnown),
        ),
        (
            201,
            r#"[{"error":{"code":-25}}]"#.to_string(),
            Some(NotKnown),
        ),
        (201, error("-26", "257: txn-alre"), Some(Holds)),
        // Faults of the call.
        (201, error("\"ECONNREFUSED\"", "refused"), Some(NotKnown)),
        (201, error("\"ECONNRESET\"", "reset"), Some(NotKnown)),
        (201, error("-28", "Loading block index..."), Some(NotKnown)),
        (201, "[]".to_string(), Some(NotKnown)),
        (
            201,
            format!(r#"[{{"txid":"{}"}}]"#, "cd".repeat(32)),
            Some(NotKnown),
        ),
        // The call itself errs: `postBeef` writes the entry, below.
        (201, "not json".to_string(), None),
        (429, "slow down".to_string(), None),
        (500, error("-25", "missing-inputs"), None),
        (502, "<html>Bad Gateway</html>".to_string(), None),
    ];
    for (code, body, holding) in cells {
        let server = answering("/tx/broadcast/multi", code, &body).await;
        let bitails = Bitails::with_base_url(Chain::Main, &format!("{}/", server.url()));
        let said = bitails.broadcast(&raw).await.ok().map(|e| e.holding);
        assert_eq!(said, holding, "{code} {body}");
        // The whole post says no more than that.
        let bitails = Bitails::with_base_url(Chain::Main, &format!("{}/", server.url()));
        let posted = bitails.post_beef(&beef, std::slice::from_ref(&txid)).await;
        for entry in posted.iter().flat_map(|post| &post.txid_results) {
            assert_eq!(entry.holding, holding.unwrap_or_default(), "{code} {body}");
        }
    }
}

/// ARC and Arcade, over every status word and every HTTP code each reads:
/// "does not hold" is exactly the answer that freed a payment before, and
/// "holds" every take, double-spend word and orphan word.
#[tokio::test]
async fn arc_and_arcade_free_exactly_what_they_freed() {
    let (beef, txid, _) = one();
    let words = [
        ("RECEIVED", Holds),
        ("SEEN_ON_NETWORK", Holds),
        ("MINED", Holds),
        ("DOUBLE_SPEND_ATTEMPTED", Holds),
        ("SEEN_IN_ORPHAN_MEMPOOL", Holds),
        ("REJECTED", DoesNotHold),
        ("NOT_A_WORD", NotKnown),
        ("", NotKnown),
    ];
    let mut rows: Vec<(usize, String, Option<Holding>)> = words
        .iter()
        .map(|(word, holding)| {
            let body = format!(r#"{{"txid":"{txid}","status":200,"txStatus":"{word}"}}"#);
            (200, body, Some(*holding))
        })
        .collect();
    rows.push((200, "not json".to_string(), Some(NotKnown)));
    for code in [
        400, 401, 403, 404, 408, 409, 413, 422, 429, 460, 461, 462, 463, 464, 465, 466, 467, 468,
        469, 470, 471, 472, 473, 474, 475, 476, 500, 502, 503,
    ] {
        rows.push((code, format!(r#"{{"status":{code},"detail":"no"}}"#), None));
    }
    let mut refusals = 0;
    for (code, body, holding) in rows {
        let arc = answering("/v1/tx", code, &body).await;
        let arcade = answering("/tx", code, &body).await;
        let arc = Arc::new(arc.url(), None, Some("arc")).unwrap();
        let arcade = Arcade::new(arcade.url(), None, None).unwrap();
        let asked = std::slice::from_ref(&txid);
        for post in [
            arc.post_beef(&beef, asked).await,
            arcade.post_beef(&beef, asked).await,
        ] {
            // A call that errs has no entry: silence.
            let Ok(post) = post else {
                assert_eq!(body, "not json");
                continue;
            };
            let name = &post.name;
            assert!(!post.txid_results.is_empty(), "{name} {code} {body}");
            for entry in &post.txid_results {
                let refused = entry.holding == DoesNotHold;
                refusals += usize::from(refused);
                // Classic ARC's 400 is a request it could not read.
                let by_code = is_rejection(u16::try_from(code).unwrap());
                let unread = name == "arc" && code == 400;
                let freed = (by_code && !unread) || holding == Some(DoesNotHold);
                assert_eq!(refused, freed, "{name} {code} {entry:?}");
                let holds = entry.is_success() || entry.double_spend || entry.orphan_mempool;
                assert_eq!(entry.holding == Holds, holds, "{name} {code} {entry:?}");
                if let Some(holding) = holding {
                    assert_eq!(entry.holding, holding, "{name} {code} {entry:?}");
                }
            }
        }
    }
    assert!(refusals > 20, "{refusals}");
}

/// The status ARC and Arcade are read for each other transaction of a post
/// says the same by the same words, and a failed read nothing.
#[tokio::test]
async fn a_members_own_status_says_the_same() {
    let b = bundle();
    for (word, holding) in [
        ("SEEN_ON_NETWORK", Holds),
        ("DOUBLE_SPEND_ATTEMPTED", Holds),
        ("SEEN_IN_ORPHAN_MEMPOOL", Holds),
        ("REJECTED", DoesNotHold),
        ("NOT_A_WORD", NotKnown),
    ] {
        let body = |txid: &str, word: &str| format!(r#"{{"txid":"{txid}","txStatus":"{word}"}}"#);
        let mut server = super::mock_server().await;
        for (method, path, code, body) in [
            ("POST", "/v1/tx".to_string(), 200, body(&b.t, "RECEIVED")),
            ("GET", format!("/v1/tx/{}", b.a), 200, body(&b.a, word)),
            (
                "POST",
                "/txs".to_string(),
                202,
                r#"{"duplicates":0,"submitted":2,"total":2}"#.to_string(),
            ),
            ("GET", format!("/tx/{}", b.a), 200, body(&b.a, word)),
        ] {
            server
                .mock(method, path.as_str())
                .with_status(code)
                .with_header("content-type", "application/json")
                .with_body(body)
                .create_async()
                .await;
        }
        let asked = [b.a.clone(), b.t.clone()];
        let arc = Arc::new(server.url(), None, Some("arc")).unwrap();
        let arcade = Arcade::new(server.url(), None, None).unwrap();
        for post in [
            arc.post_beef(&b.beef, &asked).await.unwrap(),
            arcade.post_beef(&b.beef, &asked).await.unwrap(),
        ] {
            let of_a: Vec<_> = post.txid_results.iter().filter(|r| r.txid == b.a).collect();
            assert_eq!(of_a.len(), 1, "{word}: {post:?}");
            assert_eq!(of_a[0].holding, holding, "{word}: {post:?}");
            // ARC's own word is a verdict with no code; Arcade's is none.
            let definitive = crate::storage::is_definitive_rejection(of_a[0]);
            let states = post.name == "arc" && holding == DoesNotHold;
            assert_eq!(definitive && !of_a[0].double_spend, states, "{word}");
        }
    }
}

/// An answer that does not say it, one written before the field, is not
/// known.
#[test]
fn an_answer_that_does_not_say_is_not_known() {
    let old = r#"{"txid":"aa","status":"465","doubleSpend":false,"notes":[]}"#;
    let entry: PostTxResultForTxid = serde_json::from_str(old).unwrap();
    assert_eq!(entry.holding, NotKnown);
    assert_eq!(serde_json::to_value(DoesNotHold).unwrap(), "doesNotHold");
}
