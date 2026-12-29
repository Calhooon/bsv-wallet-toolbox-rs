//! What each provider hands on of a post and of a question by the id
//! (`post_answer`): every real provider client against a local server in the
//! place of its broadcaster.

use std::collections::BTreeSet;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;
use crate::services::already_known_tests::one;
use crate::services::mock::MockWalletServices;
use crate::services::post_answer::{
    ByIdAnswer, PostAnswer, PostInstance, PostInstanceKind, Said, StatusWord, SAID_TEXT_MAX_BYTES,
};
use crate::services::provider_entry_tests::bundle;
use crate::services::providers::http_client;
use crate::services::{InMemoryBroadcastMemory, MockServer};

const COMPETITOR: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
/// Every broadcaster, as [`provider`] builds it, by the name its results
/// carry.
const BROADCASTERS: [&str; 4] = ["ArcadeV2", "ARC", "WoC", "Bitails"];

/// The real provider client of `name`, its broadcaster at `url`.
fn provider(name: &str, url: &str) -> PostBeefProvider {
    match name {
        "ArcadeV2" => StdArc::new(Arcade::new(url, None, None).unwrap()),
        "ARC" => StdArc::new(Arc::new(url, None, None).unwrap()),
        "WoC" => StdArc::new(WhatsOnChain::with_base_url(Chain::Main, url)),
        "Bitails" => StdArc::new(Bitails::with_base_url(Chain::Main, &format!("{url}/"))),
        other => panic!("no broadcaster {other}"),
    }
}

/// Services whose posts go to `providers` alone, in that order.
fn posting_to(mode: PostBeefMode, providers: Vec<(&str, PostBeefProvider)>) -> Services {
    let mut services = Services::with_options(Chain::Main, arcade_test_options()).unwrap();
    let mut collection = ServiceCollection::new("postBeef");
    for (name, provider) in providers {
        collection.add(name, provider);
    }
    *lock_write(&services.post_beef_services).unwrap() = collection;
    services.set_post_beef_mode(mode);
    services
}

/// The URL of a port nothing listens on.
async fn closed_port() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    format!("http://{}", listener.local_addr().unwrap())
}

/// A server that answers `method path` with `code` and `body`.
async fn answering(method: &str, path: &str, code: usize, body: &str) -> MockServer {
    let mut server = crate::services::mock_server().await;
    and_answering(&mut server, method, path, code, body).await;
    server
}

async fn and_answering(
    server: &mut MockServer,
    method: &str,
    path: &str,
    code: usize,
    body: &str,
) -> mockito::Mock {
    server
        .mock(method, path)
        .with_status(code)
        .with_header("content-type", "application/json")
        .with_body(body)
        .create_async()
        .await
}

fn said<'a>(result: &'a PostBeefResult, txid: &str) -> &'a Said {
    result.answers.of(txid).unwrap().said.as_ref().unwrap()
}

/// A server that reads each connection's request, answers it with `answer`
/// and closes it; the connections are counted. With `once` it listens no
/// more after the first.
async fn raw_server(answer: Vec<u8>, once: bool) -> (String, StdArc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let connections = StdArc::new(AtomicUsize::new(0));
    let counted = connections.clone();
    tokio::spawn(async move {
        let mut listener = Some(listener);
        while let Some(open) = listener.take() {
            let Ok((mut socket, _)) = open.accept().await else {
                return;
            };
            counted.fetch_add(1, Ordering::SeqCst);
            if !once {
                listener = Some(open);
            }
            let mut request = vec![0u8; 64 * 1024];
            let _ = socket.read(&mut request).await;
            let _ = socket.write_all(&answer).await;
            // What the client still writes is read, so the close is no reset.
            let _ = socket.shutdown().await;
            let rest = async { while matches!(socket.read(&mut request).await, Ok(n) if n > 0) {} };
            let _ = tokio::time::timeout(Duration::from_millis(200), rest).await;
        }
    });
    (url, connections)
}

/// An HTTP/2 server's settings, then `GOAWAY` with no error and no stream
/// read: the answer after which reqwest sends a request again by itself.
fn http2_goaway() -> Vec<u8> {
    let settings = [0u8, 0, 0, 4, 0, 0, 0, 0, 0];
    let goaway = [0u8, 0, 8, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    [&settings[..], &goaway[..]].concat()
}

/// No connection made is no byte sent, and every transaction of the post
/// says so; the entry the store reads says what it always did.
#[tokio::test]
async fn a_connection_refused_is_an_entry_that_never_left_provider() {
    let (beef, txid, _) = one();
    let of_two = bundle();
    for name in BROADCASTERS {
        let post = provider(name, &closed_port().await);
        let result = post
            .post_beef(&beef, std::slice::from_ref(&txid))
            .await
            .unwrap();
        assert_eq!(result.answer_to(&txid), PostAnswer::NeverLeft, "{name}");
        assert_eq!(result.txid_results[0].holding, Holding::NotKnown, "{name}");
        assert!(!result.is_success(), "{name}");

        let both = [of_two.a.clone(), of_two.t.clone()];
        let result = post.post_beef(&of_two.beef, &both).await.unwrap();
        for txid in &both {
            assert_eq!(result.answer_to(txid), PostAnswer::NeverLeft, "{name}");
        }
    }
}

/// A 307 to a closed port, and an answer reqwest tries again after, are one
/// connection each, and neither is read as "no byte left".
#[tokio::test]
async fn a_redirect_or_a_second_try_is_never_read_as_never_left_provider() {
    let (beef, txid, _) = one();
    let named = std::slice::from_ref(&txid);
    for name in BROADCASTERS {
        let elsewhere = closed_port().await;
        let moved = format!(
            "HTTP/1.1 307 Temporary Redirect\r\nLocation: {elsewhere}/tx\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        let (url, connections) = raw_server(moved.into_bytes(), false).await;
        let result = provider(name, &url).post_beef(&beef, named).await.unwrap();
        assert_eq!(result.answer_to(&txid), PostAnswer::NotKnown, "{name}");
        assert_eq!(connections.load(Ordering::SeqCst), 1, "{name}");
    }

    let posting = || http_client::posting_builder(Duration::from_secs(5), 1024);
    let arcade = |url: &str, client| Arcade::new(url, None, None).unwrap().posting_with(client);
    for once in [false, true] {
        let (url, connections) = raw_server(http2_goaway(), once).await;
        let post = arcade(&url, posting().http2().build().unwrap());
        let result = post.post_beef(&beef, named).await.unwrap();
        assert_eq!(result.answer_to(&txid), PostAnswer::NotKnown, "{once}");
        assert_eq!(connections.load(Ordering::SeqCst), 1, "{once}");
    }

    // Without the two settings the same answer is tried again, and the
    // second try's refused connection is not read as "no byte left".
    let door = || http_client::Client::builder().timeout(Duration::from_secs(5));
    let (url, connections) = raw_server(http2_goaway(), false).await;
    let post = arcade(&url, door().http2().build().unwrap());
    post.post_beef(&beef, named).await.unwrap();
    assert!(connections.load(Ordering::SeqCst) > 1);
    let (url, _) = raw_server(http2_goaway(), true).await;
    let post = arcade(&url, door().http2().build().unwrap());
    let result = post.post_beef(&beef, named).await.unwrap();
    assert_eq!(result.answer_to(&txid), PostAnswer::NotKnown);
}

/// One broadcaster took it, so the next is named as not called; where the
/// first is silent the next is called and answers for itself. What a
/// provider leaves out of a send is named by that provider.
#[tokio::test]
async fn an_instance_not_called_is_closed_and_a_silent_one_is_not_provider() {
    let (beef, txid, _) = one();
    let took = format!(r#"{{"txid":"{txid}","status":202,"txStatus":"RECEIVED"}}"#);
    let mut second = crate::services::mock_server().await;
    let uncalled = second
        .mock("POST", "/tx/raw")
        .with_body(format!("\"{txid}\""))
        .expect(0)
        .create_async()
        .await;

    let first = answering("POST", "/tx", 202, &took).await;
    let ladder = |first: &str, second: &str| {
        posting_to(
            PostBeefMode::UntilSuccess,
            vec![
                (PROVIDER_ARCADE_V2, provider("ArcadeV2", first)),
                (PROVIDER_WHATSONCHAIN, provider("WoC", second)),
            ],
        )
    };
    let results = ladder(&first.url(), &second.url())
        .post_beef(&beef, std::slice::from_ref(&txid))
        .await
        .unwrap();
    uncalled.assert_async().await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].answer_to(&txid), PostAnswer::Took);
    assert_eq!(results[0].answers.not_called, ["WoC"]);
    uncalled.remove_async().await;

    let silent = answering("POST", "/tx", 503, "").await;
    let second = answering("POST", "/tx/raw", 200, &format!("\"{txid}\"")).await;
    let results = ladder(&silent.url(), &second.url())
        .post_beef(&beef, std::slice::from_ref(&txid))
        .await
        .unwrap();
    assert_eq!(results[0].answer_to(&txid), PostAnswer::NotKnown);
    assert!(results[0].answers.not_called.is_empty());
    assert_eq!(results[1].answer_to(&txid), PostAnswer::Took);
    assert_eq!(
        said(&results[1], &txid).word,
        Some(StatusWord::ExplorerTook)
    );

    // No broadcaster at all is an error of its own, before any request.
    let nobody = posting_to(PostBeefMode::PromiseAll, vec![]);
    let answer = nobody.post_beef(&beef, std::slice::from_ref(&txid)).await;
    assert!(matches!(answer, Err(Error::NoServicesAvailable)));

    // An explorer is sent the named transaction alone, Arcade not the
    // ancestor it has seen.
    let b = bundle();
    let named = std::slice::from_ref(&b.t);
    let explorers = [
        ("WoC", "/tx/raw", 200, format!("\"{}\"", b.t)),
        (
            "Bitails",
            "/tx/broadcast/multi",
            201,
            format!(r#"[{{"txid":"{}"}}]"#, b.t),
        ),
    ];
    for (name, path, code, body) in explorers {
        let server = answering("POST", path, code, &body).await;
        let post = provider(name, &server.url());
        let result = post.post_beef(&b.beef, named).await.unwrap();
        assert_eq!(result.answer_to(&b.a), PostAnswer::NeverLeft, "{name}");
        assert_eq!(result.answer_to(&b.t), PostAnswer::Took, "{name}");
    }
    let body = format!(r#"{{"txid":"{}","status":202,"txStatus":"RECEIVED"}}"#, b.t);
    let server = answering("POST", "/tx", 202, &body).await;
    let held = HeldAncestors {
        seen: HashSet::from([b.a.clone()]),
        accepted: HashSet::new(),
    };
    let (result, _) = provider("ArcadeV2", &server.url())
        .post_beef_held(&b.beef, named, &held)
        .await
        .unwrap();
    assert_eq!(result.answer_to(&b.a), PostAnswer::NeverLeft);
    assert_eq!(result.answer_to(&b.t), PostAnswer::Took);
}

/// A refusal at the intake refuses the post, whether or not it carries a
/// status word, and its code is handed on; an answer that is no refusal of
/// the broadcaster's own refuses nothing.
#[tokio::test]
async fn an_intake_refusal_without_a_status_word_closes_its_post_provider() {
    let (beef, txid, _) = one();
    let named = std::slice::from_ref(&txid);
    let intake = r#"{"status":465,"error":"fee too low"}"#;
    let not_final = r#"{"status":476,"error":"not final"}"#;
    // (the provider, its path, the HTTP code, the body, the answer, the code)
    let node = "unexpected response code 500: 16: mandatory-script-verify-flag-failed";
    let conflict = "unexpected response code 500: 258: txn-mempool-conflict";
    let relayed = r#"[{"error":{"code":-26,"message":"16: bad-txns"}}]"#;
    let fault = r#"[{"error":{"code":"ECONNRESET","message":"reset"}}]"#;
    let bitails = "/tx/broadcast/multi";
    use PostAnswer::{NotKnown, Refused};
    let cells = [
        ("ArcadeV2", "/tx", 400, intake, Refused, Some(465)),
        ("ArcadeV2", "/tx", 400, not_final, Refused, Some(476)),
        ("ArcadeV2", "/tx", 400, "no document", Refused, Some(400)),
        ("ArcadeV2", "/tx", 503, "", NotKnown, None),
        ("ArcadeV2", "/tx", 429, "", NotKnown, None),
        ("ARC", "/v1/tx", 465, intake, Refused, Some(465)),
        ("ARC", "/v1/tx", 503, "", NotKnown, None),
        ("ARC", "/v1/tx", 429, "", NotKnown, None),
        ("WoC", "/tx/raw", 400, node, Refused, Some(16)),
        ("WoC", "/tx/raw", 400, conflict, Refused, Some(258)),
        ("WoC", "/tx/raw", 502, "", NotKnown, None),
        ("WoC", "/tx/raw", 429, "", NotKnown, None),
        ("Bitails", bitails, 201, relayed, Refused, Some(-26)),
        ("Bitails", bitails, 201, fault, NotKnown, None),
        ("Bitails", bitails, 429, "", NotKnown, None),
    ];
    for (name, path, http, body, answer, code) in cells {
        let server = answering("POST", path, http, body).await;
        let post = provider(name, &server.url());
        let result = post.post_beef(&beef, named).await.unwrap();
        let tx = result.answers.of(&txid).unwrap();
        assert_eq!(tx.answer, answer, "{name} {http} {body}");
        if answer == Refused {
            assert_eq!(said(&result, &txid).code, code, "{name} {body}");
            assert_eq!(said(&result, &txid).word, None, "{name} {body}");
        }
    }

    // A refused batch of Arcade's names no transaction: it refuses none.
    let b = bundle();
    let server = answering("POST", "/txs", 400, intake).await;
    let post = provider("ArcadeV2", &server.url());
    let result = post
        .post_beef(&b.beef, std::slice::from_ref(&b.t))
        .await
        .unwrap();
    assert_eq!(result.answer_to(&b.a), NotKnown);
    assert_eq!(result.answer_to(&b.t), NotKnown);
}

/// The transactions a refusal, a double-spend word and a status document
/// name are handed on. The entry names none, as before: the store queues
/// what an entry names.
#[tokio::test]
async fn a_refusal_that_names_a_competitor_is_kept_as_named_provider() {
    let (beef, txid, _) = one();
    let named = std::slice::from_ref(&txid);
    let refusal = format!(r#"{{"status":466,"error":"conflict","competingTxs":["{COMPETITOR}"]}}"#);
    for (name, path, http) in [("ArcadeV2", "/tx", 400), ("ARC", "/v1/tx", 466)] {
        let server = answering("POST", path, http, &refusal).await;
        let post = provider(name, &server.url());
        let result = post.post_beef(&beef, named).await.unwrap();
        assert_eq!(result.answer_to(&txid), PostAnswer::Refused, "{name}");
        assert_eq!(said(&result, &txid).code, Some(466), "{name}");
        assert_eq!(said(&result, &txid).competing_txs, [COMPETITOR], "{name}");
    }

    let word = format!(
        r#"{{"txid":"{txid}","status":200,"txStatus":"DOUBLE_SPEND_ATTEMPTED","competingTxs":["{COMPETITOR}"]}}"#
    );
    for (name, path) in [("ArcadeV2", "/tx"), ("ARC", "/v1/tx")] {
        let server = answering("POST", path, 200, &word).await;
        let post = provider(name, &server.url());
        let result = post.post_beef(&beef, named).await.unwrap();
        assert_eq!(result.answer_to(&txid), PostAnswer::Has, "{name}");
        let said = said(&result, &txid);
        assert_eq!(said.word, Some(StatusWord::DoubleSpend), "{name}");
        assert!(!said.word.as_ref().unwrap().is_refusal());
        assert_eq!(said.competing_txs, [COMPETITOR], "{name}");
    }

    // Arcade's entry stays without them, and its status document has them.
    let mut server = answering("POST", "/tx", 400, &refusal).await;
    and_answering(&mut server, "GET", &format!("/tx/{txid}"), 200, &word).await;
    let arcade = Arcade::new(server.url(), None, None).unwrap();
    let result = arcade.post_beef(&beef, named).await.unwrap();
    assert_eq!(result.txid_results[0].competing_txs, None);
    let document = arcade.get_tx_status(&txid).await.unwrap().unwrap();
    let competitors = Some(vec![COMPETITOR.to_string()]);
    assert_eq!(document.competing_txs, competitors);
    let asked = arcade.get_status_for_txids(named).await.unwrap();
    let ByIdAnswer::Says(heard) = asked.answer_by_id("ArcadeV2", &txid) else {
        panic!("{:?}", asked.heard);
    };
    assert_eq!(heard.competing_txs, [COMPETITOR]);

    // A field that is no list of texts costs the document nothing.
    let odd = format!(r#"{{"txid":"{txid}","txStatus":"RECEIVED","competingTxs":7}}"#);
    let server = answering("GET", &format!("/tx/{txid}"), 200, &odd).await;
    let arcade = Arcade::new(server.url(), None, None).unwrap();
    let document = arcade.get_tx_status(&txid).await.unwrap().unwrap();
    assert_eq!(document.competing_txs, None);
}

/// A refusing word inside an answer that accepted the post may stand on a
/// row of an earlier one, so the post is not refused by it. The entry still
/// says what it said.
#[tokio::test]
async fn a_word_inside_an_accepting_answer_closes_nothing_provider() {
    let (beef, txid, _) = one();
    for (name, path) in [("ArcadeV2", "/tx"), ("ARC", "/v1/tx")] {
        let body = format!(r#"{{"txid":"{txid}","status":200,"txStatus":"REJECTED"}}"#);
        let server = answering("POST", path, 200, &body).await;
        let post = provider(name, &server.url());
        let result = post
            .post_beef(&beef, std::slice::from_ref(&txid))
            .await
            .unwrap();
        let tx = result.answers.of(&txid).unwrap();
        assert_eq!(tx.answer, PostAnswer::Has, "{name}");
        assert_eq!(said(&result, &txid).word, Some(StatusWord::Rejected));
        assert_eq!(tx.heard, None, "{name}");
        assert_eq!(result.txid_results[0].holding, Holding::DoesNotHold);
    }
}

/// Arcade's accepted batch answers for no member; the word its question
/// after gives is heard, and is no answer to the post.
#[tokio::test]
async fn a_batch_member_stays_open_whatever_the_question_after_says_provider() {
    let b = bundle();
    let batch = r#"{"duplicates":0,"submitted":2,"total":2}"#;
    for (word, heard) in [
        ("REJECTED", StatusWord::Rejected),
        ("SEEN_ON_NETWORK", StatusWord::SeenOnNetwork),
    ] {
        let mut server = answering("POST", "/txs", 202, batch).await;
        let body = format!(
            r#"{{"txid":"{}","status":465,"txStatus":"{word}","extraInfo":"why"}}"#,
            b.t
        );
        and_answering(&mut server, "GET", &format!("/tx/{}", b.t), 200, &body).await;
        let post = provider("ArcadeV2", &server.url());
        let result = post
            .post_beef(&b.beef, std::slice::from_ref(&b.t))
            .await
            .unwrap();
        let tx = result.answers.of(&b.t).unwrap();
        assert_eq!(tx.answer, PostAnswer::Has, "{word}");
        assert_eq!(tx.said, None, "{word}");
        let of_t = tx.heard.as_ref().unwrap();
        assert_eq!(of_t.word, Some(heard));
        assert_eq!((of_t.code, of_t.text.as_deref()), (Some(465), Some("why")));
        assert_eq!(result.answer_to(&b.a), PostAnswer::Has, "{word}");
    }
}

/// An orphan word, as a double-spend word, is held and not taken: neither
/// the result nor the memory reads a take or a refusal.
#[tokio::test]
async fn an_orphan_word_is_kept_as_held_and_not_as_taken_provider() {
    let (beef, txid, _) = one();
    let named = std::slice::from_ref(&txid);
    for (word, value) in [
        ("SEEN_IN_ORPHAN_MEMPOOL", StatusWord::Orphan),
        ("DOUBLE_SPEND_ATTEMPTED", StatusWord::DoubleSpend),
    ] {
        for (collection, name, path) in [
            (PROVIDER_ARCADE_V2, "ArcadeV2", "/tx"),
            (PROVIDER_TAAL_ARC, "ARC", "/v1/tx"),
        ] {
            let body = format!(r#"{{"txid":"{txid}","status":200,"txStatus":"{word}"}}"#);
            let server = answering("POST", path, 200, &body).await;
            let services = posting_to(
                PostBeefMode::PromiseAll,
                vec![(collection, provider(name, &server.url()))],
            );
            let memory = StdArc::new(InMemoryBroadcastMemory::new());
            services.set_broadcast_memory(memory.clone());
            let results = services.post_beef(&beef, named).await.unwrap();
            assert_eq!(
                results[0].answer_to(&txid),
                PostAnswer::Has,
                "{name} {word}"
            );
            assert_eq!(said(&results[0], &txid).word.as_ref(), Some(&value));
            assert!(!value.is_refusal());
            assert!(!results[0].is_success(), "{name} {word}");
            assert_eq!(results[0].taken_by(&txid), None, "{name} {word}");
            assert_eq!(memory.status_of(&txid, collection), None, "{name} {word}");
        }
    }

    // The memory's own word for a double spend a broadcaster answers.
    let body = format!(r#"{{"txid":"{txid}","txStatus":"DOUBLE_SPEND_ATTEMPTED"}}"#);
    let server = answering("GET", &format!("/tx/{txid}"), 200, &body).await;
    let options = arcade_test_options().with_arcade(server.url(), None);
    let services = Services::with_options(Chain::Main, options).unwrap();
    let statuses = services.get_broadcaster_statuses(&txid).await;
    let kept = BroadcastStatus::DoubleSpend;
    assert_eq!(statuses, [(PROVIDER_ARCADE_V2.to_string(), kept)]);
}

/// Word, text and code are three values, each as the instance gave it, of a
/// refused post and of a question by the id. An old refusal's code beside a
/// newer accepting word changes nothing of that word.
#[tokio::test]
async fn a_refusal_hands_on_its_word_its_text_and_its_code_provider() {
    let (beef, txid, _) = one();
    let named = std::slice::from_ref(&txid);
    let document = |word: &str, code: u16| {
        format!(r#"{{"txid":"{txid}","txStatus":"{word}","extraInfo":"a reason","status":{code}}}"#)
    };
    let refused = document("REJECTED", 467);
    let stale = document("SEEN_ON_NETWORK", 467);
    let mut arcade = answering("POST", "/tx", 400, &refused).await;
    let mut arc = answering("POST", "/v1/tx", 467, &refused).await;
    let by_id = |word: &Said, expected: StatusWord| {
        assert_eq!(word.word, Some(expected));
        assert_eq!(word.text.as_deref(), Some("a reason"));
        assert_eq!(word.code, Some(467));
    };
    for (name, server) in [("ArcadeV2", &arcade), ("ARC", &arc)] {
        let post = provider(name, &server.url());
        let result = post.post_beef(&beef, named).await.unwrap();
        assert_eq!(result.answer_to(&txid), PostAnswer::Refused, "{name}");
        by_id(said(&result, &txid), StatusWord::Rejected);
    }

    let path = format!("/tx/{txid}");
    let v1_path = format!("/v1/tx/{txid}");
    for (body, word) in [
        (&refused, StatusWord::Rejected),
        (&stale, StatusWord::SeenOnNetwork),
    ] {
        let a = and_answering(&mut arcade, "GET", &path, 200, body).await;
        let c = and_answering(&mut arc, "GET", &v1_path, 200, body).await;
        let asked = Arcade::new(arcade.url(), None, None).unwrap();
        let asked = asked.get_status_for_txids(named).await.unwrap();
        let classic = Arc::new(arc.url(), None, None).unwrap();
        for answer in [
            asked.answer_by_id("ArcadeV2", &txid),
            classic.ask_by_id(&txid).await,
        ] {
            let ByIdAnswer::Says(answer) = answer else {
                panic!("{answer:?}");
            };
            by_id(&answer, word.clone());
        }
        a.remove_async().await;
        c.remove_async().await;
    }

    // At a post: the accepting word is a take, the old code beside it.
    for (name, path) in [("ArcadeV2", "/tx"), ("ARC", "/v1/tx")] {
        let server = answering("POST", path, 200, &stale).await;
        let post = provider(name, &server.url());
        let result = post.post_beef(&beef, named).await.unwrap();
        assert_eq!(result.answer_to(&txid), PostAnswer::Took, "{name}");
        by_id(said(&result, &txid), StatusWord::SeenOnNetwork);
    }

    // The text is cut at the bound, at a character's end.
    let long = format!("x{}", "é".repeat(SAID_TEXT_MAX_BYTES));
    let body = serde_json::json!({"status": 461, "error": long}).to_string();
    let server = answering("POST", "/tx", 400, &body).await;
    let post = provider("ArcadeV2", &server.url());
    let result = post.post_beef(&beef, named).await.unwrap();
    let text = said(&result, &txid).text.clone().unwrap();
    assert_eq!(text.len(), SAID_TEXT_MAX_BYTES - 1);
    assert!(long.starts_with(&text));
}

/// Every word a provider defines is handed on as itself, and the two
/// questions about it have each its own answer: does a node hold the
/// transaction, and whose word is this success.
#[tokio::test]
async fn a_receipt_and_a_nodes_take_are_two_words_provider() {
    use StatusWord as W;
    use TakenBy::{Block, Broadcaster, Node};
    let (beef, txid, _) = one();
    // (the word, its value, a node holds it, whose word a success is)
    let words = [
        ("RECEIVED", W::Received, Some(false), Some(Broadcaster)),
        ("STORED", W::Stored, Some(false), Some(Broadcaster)),
        ("QUEUED", W::Queued, Some(false), Some(Broadcaster)),
        (
            "ANNOUNCED_TO_NETWORK",
            W::AnnouncedToNetwork,
            Some(false),
            Some(Broadcaster),
        ),
        (
            "REQUESTED_BY_NETWORK",
            W::RequestedByNetwork,
            Some(false),
            Some(Broadcaster),
        ),
        (
            "SENT_TO_NETWORK",
            W::SentToNetwork,
            Some(false),
            Some(Broadcaster),
        ),
        (
            "PENDING_RETRY",
            W::PendingRetry,
            Some(false),
            Some(Broadcaster),
        ),
        (
            "ACCEPTED_BY_NETWORK",
            W::AcceptedByNetwork,
            Some(true),
            Some(Broadcaster),
        ),
        ("SEEN_ON_NETWORK", W::SeenOnNetwork, Some(true), Some(Node)),
        (
            "SEEN_MULTIPLE_NODES",
            W::SeenMultipleNodes,
            Some(true),
            Some(Node),
        ),
        ("SEEN_IN_ORPHAN_MEMPOOL", W::Orphan, Some(true), None),
        ("STUMP_PROCESSING", W::InABlock, Some(true), Some(Block)),
        ("MINED", W::Mined, Some(true), Some(Block)),
        ("IMMUTABLE", W::Immutable, Some(true), Some(Block)),
        ("UNKNOWN", W::Unknown, None, Some(Broadcaster)),
        ("DOUBLE_SPEND_ATTEMPTED", W::DoubleSpend, None, None),
        ("REJECTED", W::Rejected, None, None),
        (
            "NEVER_HEARD_OF",
            W::Undefined("NEVER_HEARD_OF".into()),
            None,
            None,
        ),
    ];
    for (name, path) in [("ArcadeV2", "/tx"), ("ARC", "/v1/tx")] {
        for (text, word, node_holds, taken_by) in &words {
            let arcs_alone = [
                W::Stored,
                W::Queued,
                W::AnnouncedToNetwork,
                W::RequestedByNetwork,
            ];
            if name == "ArcadeV2" && arcs_alone.contains(word) {
                continue;
            }
            let body = format!(r#"{{"txid":"{txid}","status":200,"txStatus":"{text}"}}"#);
            let server = answering("POST", path, 200, &body).await;
            let post = provider(name, &server.url());
            let result = post
                .post_beef(&beef, std::slice::from_ref(&txid))
                .await
                .unwrap();
            let said = said(&result, &txid);
            assert_eq!(said.word.as_ref(), Some(word), "{name} {text}");
            assert_eq!(word.says_a_node_holds_it(), *node_holds, "{text}");
            assert_eq!(result.taken_by(&txid), *taken_by, "{name} {text}");
        }
    }

    // A word of ARC's that Arcade does not define is no take at Arcade.
    let body = format!(r#"{{"txid":"{txid}","status":200,"txStatus":"STORED"}}"#);
    let server = answering("POST", "/tx", 200, &body).await;
    let result = provider("ArcadeV2", &server.url())
        .post_beef(&beef, std::slice::from_ref(&txid))
        .await
        .unwrap();
    assert_eq!(result.answer_to(&txid), PostAnswer::NotKnown);
    let undefined = Some(W::Undefined("STORED".into()));
    assert_eq!(said(&result, &txid).word, undefined);

    // An explorer's success, and its answer that it has it, are its node's.
    let node = |text: &str| format!("unexpected response code 500: {text}");
    let mempool = node("Transaction already in the mempool");
    let block = node("Transaction already in block chain");
    let known = r#"[{"error":{"code":-27,"message":"already-in-mempool"}}]"#;
    let bitails = "/tx/broadcast/multi";
    for (name, path, http, body, word) in [
        ("WoC", "/tx/raw", 200, "\"ok\"", W::ExplorerTook),
        ("WoC", "/tx/raw", 400, mempool.as_str(), W::ExplorerHasIt),
        ("WoC", "/tx/raw", 400, block.as_str(), W::ExplorerMined),
        ("Bitails", bitails, 201, "[{}]", W::ExplorerTook),
        ("Bitails", bitails, 201, known, W::ExplorerHasIt),
    ] {
        let server = answering("POST", path, http, body).await;
        let post = provider(name, &server.url());
        let result = post
            .post_beef(&beef, std::slice::from_ref(&txid))
            .await
            .unwrap();
        assert_eq!(result.answer_to(&txid), PostAnswer::Took, "{name} {body}");
        assert_eq!(said(&result, &txid).word.as_ref(), Some(&word), "{name}");
        assert_eq!(word.says_a_node_holds_it(), Some(true));
        assert_eq!(result.taken_by(&txid), Some(Node), "{name}");
    }
}

/// What `name` answers now to a question about `txid` by its id.
async fn ask(name: &str, url: &str, txid: &str) -> ByIdAnswer {
    let named = [txid.to_string()];
    let base = format!("{url}/");
    let asked = match name {
        "ARC" => return Arc::new(url, None, None).unwrap().ask_by_id(txid).await,
        "ArcadeV2" => {
            let arcade = Arcade::new(url, None, None).unwrap();
            arcade.get_status_for_txids(&named).await
        }
        "WoC" => {
            let woc = WhatsOnChain::with_base_url(Chain::Main, url);
            woc.get_status_for_txids(&named).await
        }
        "Bitails" => {
            let bitails = Bitails::with_base_url(Chain::Main, &base);
            bitails.get_status_for_txids(&named).await
        }
        _ => {
            let bananablocks = BananaBlocks::with_base_unshared(url);
            bananablocks.get_status_for_txids(&named).await
        }
    };
    asked.map_or(ByIdAnswer::CannotSay, |a| a.answer_by_id(name, txid))
}

/// "I do not have it" is a value of its own at each provider, apart from
/// "I cannot say now" and apart from a word, a refusal among them.
#[tokio::test]
async fn not_having_it_is_not_an_error_provider() {
    let txid = "ab".repeat(32);
    let other = "cd".repeat(32);
    let doc = |id: &str, word: &str| format!(r#"{{"txid":"{id}","txStatus":"{word}"}}"#);
    let woc = |rest: &str| format!(r#"[{{"txid":"{txid}"{rest}}}]"#);
    let bitails = |id: &str| format!(r#"{{"txid":"{id}","blockHeight":7}}"#);
    let family = |path: String| {
        (
            path,
            vec![(404, String::new())],
            vec![
                (
                    200,
                    doc(&txid, "SEEN_ON_NETWORK"),
                    Some(StatusWord::SeenOnNetwork),
                ),
                (200, doc(&txid, "RECEIVED"), Some(StatusWord::Received)),
                (200, doc(&txid, "REJECTED"), Some(StatusWord::Rejected)),
            ],
            vec![
                (200, doc(&txid, "UNKNOWN")),
                (200, doc(&txid, "NEVER_HEARD_OF")),
                (200, doc(&other, "SEEN_ON_NETWORK")),
            ],
        )
    };
    // (the provider, its path, does not have it, says, cannot say)
    let index_doc = format!(r#"{{"txid":"{txid}","block_hash":null}}"#);
    let index_block = format!(
        r#"{{"txid":"{txid}","block_hash":"{}","block_height":7}}"#,
        "0f".repeat(32)
    );
    let providers = [
        ("ArcadeV2", "GET", family(format!("/tx/{txid}"))),
        ("ARC", "GET", family(format!("/v1/tx/{txid}"))),
        (
            "WoC",
            "POST",
            (
                "/txs/status".to_string(),
                vec![(200, woc(r#","error":"unknown""#))],
                vec![
                    (200, woc(""), Some(StatusWord::ExplorerHasIt)),
                    (
                        200,
                        woc(r#","confirmations":3"#),
                        Some(StatusWord::ExplorerMined),
                    ),
                ],
                vec![
                    (200, woc(r#","error":"timed out""#)),
                    (200, "[]".into()),
                    (404, String::new()),
                ],
            ),
        ),
        (
            "Bitails",
            "GET",
            (
                format!("/tx/{txid}"),
                vec![(404, String::new())],
                vec![
                    (
                        200,
                        format!(r#"{{"txid":"{txid}"}}"#),
                        Some(StatusWord::ExplorerHasIt),
                    ),
                    (200, bitails(&txid), Some(StatusWord::ExplorerMined)),
                ],
                vec![(200, bitails(&other))],
            ),
        ),
        (
            "BananaBlocks",
            "GET",
            (
                format!("/tx/{txid}"),
                vec![(404, String::new())],
                vec![
                    (200, index_doc, Some(StatusWord::ExplorerHasIt)),
                    (200, index_block, Some(StatusWord::ExplorerMined)),
                ],
                vec![],
            ),
        ),
    ];
    for (name, method, (path, absent, says, mut cannot)) in providers {
        // Alike at each: a fault, a rate limit, no document.
        cannot.extend([(500, String::new()), (429, String::new())]);
        cannot.push((200, "no document".to_string()));
        for (http, body) in absent {
            let server = answering(method, &path, http, &body).await;
            let answer = ask(name, &server.url(), &txid).await;
            assert_eq!(answer, ByIdAnswer::DoesNotHaveIt, "{name} {http} {body}");
        }
        for (http, body, word) in says {
            let server = answering(method, &path, http, &body).await;
            let answer = ask(name, &server.url(), &txid).await;
            let ByIdAnswer::Says(said) = answer else {
                panic!("{name} {body}: {answer:?}");
            };
            assert_eq!(said.word, word, "{name} {body}");
        }
        for (http, body) in cannot {
            let server = answering(method, &path, http, &body).await;
            let answer = ask(name, &server.url(), &txid).await;
            assert_eq!(answer, ByIdAnswer::CannotSay, "{name} {http} {body}");
        }
        let answer = ask(name, &closed_port().await, &txid).await;
        assert_eq!(answer, ByIdAnswer::CannotSay, "{name}, nobody there");
    }
}

/// The services hand on every source's answer, of a transaction their one
/// answer leaves out too.
#[tokio::test]
async fn the_services_answer_by_the_id_keeps_what_each_source_said() {
    let txid = "ab".repeat(32);
    let body = format!(r#"{{"txid":"{txid}","status":0,"txStatus":"RECEIVED"}}"#);
    let server = answering("GET", &format!("/tx/{txid}"), 200, &body).await;
    let options = arcade_test_options().with_arcade(server.url(), None);
    let services = Services::with_options(Chain::Main, options).unwrap();
    // The explorers' own addresses are refused before any connection here.
    let asked = services
        .get_status_for_txids(std::slice::from_ref(&txid), false)
        .await
        .unwrap();
    assert!(asked.results.is_empty(), "{:?}", asked.results);
    let ByIdAnswer::Says(said) = asked.answer_by_id("ArcadeV2", &txid) else {
        panic!("{:?}", asked.heard);
    };
    assert_eq!(said.word, Some(StatusWord::Received));
    assert_eq!(asked.answer_by_id("WoC", &txid), ByIdAnswer::CannotSay);
}

/// A transaction named in capitals was sent as any other: its answer never
/// reads that it did not leave, at any provider, on any road.
#[tokio::test]
async fn a_txid_named_in_capitals_is_not_read_as_left_out() {
    let (beef, txid, _) = one();
    let b = bundle();
    for name in BROADCASTERS {
        let mut server = crate::services::mock_server().await;
        let _posted = server
            .mock("POST", mockito::Matcher::Any)
            .with_status(503)
            .expect_at_least(1)
            .create_async()
            .await;
        for (beef, txids) in [
            (&beef, vec![txid.to_ascii_uppercase()]),
            (
                &b.beef,
                vec![b.a.to_ascii_uppercase(), b.t.to_ascii_uppercase()],
            ),
        ] {
            let post = provider(name, &server.url());
            let result = post.post_beef(beef, &txids).await.unwrap();
            for txid in &txids {
                let answer = result.answer_to(txid);
                assert_eq!(answer, PostAnswer::NotKnown, "{name}");
                let txs = result.answers.txs.iter();
                let of_it = txs.filter(|t| t.txid.eq_ignore_ascii_case(txid));
                assert_eq!(of_it.count(), 1, "{name}: one answer a transaction");
            }
        }
    }
}

/// A provider whose call is an error, whatever it was asked.
struct Failing;

#[async_trait]
impl PostBeefService for Failing {
    fn instance(&self) -> PostInstance {
        PostInstance::new("the one name", PostInstanceKind::Host)
    }

    async fn post_beef(&self, _: &[u8], _: &[String]) -> Result<PostBeefResult> {
        Err(Error::NetworkError("no answer".into()))
    }
}

/// Every instance a post goes to is listed once, by the name the post's
/// result carries, with its kind; no broadcaster, or services that do not
/// say, is "not known" and never an empty list.
#[tokio::test]
#[allow(deprecated)]
async fn the_names_a_post_goes_to_are_listed_once_each_provider() {
    use PostInstanceKind::{Arcade as ArcadeKind, ClassicArc, Explorer};
    let (beef, txid, _) = one();
    let named = std::slice::from_ref(&txid);
    let nobody = closed_port().await;
    let classic = ServicesOptions::mainnet()
        .with_classic_arc(&nobody, None)
        .with_gorillapool(&nobody, None);
    let arcade = arcade_test_options().with_arcade(&nobody, None);
    for (options, kinds) in [
        (arcade, vec![ArcadeKind, Explorer, Explorer]),
        (classic, vec![ClassicArc, ClassicArc, Explorer, Explorer]),
    ] {
        let services = Services::with_options(Chain::Main, options).unwrap();
        let listed = services.post_instances().unwrap();
        let of_kind: Vec<_> = listed.iter().map(|i| i.kind).collect();
        assert_eq!(of_kind, kinds);
        let names: Vec<&str> = listed.iter().map(|i| i.name.as_str()).collect();
        let once: BTreeSet<&str> = names.iter().copied().collect();
        assert_eq!(once.len(), names.len(), "{names:?}");
        // The explorers' own addresses are refused before any connection.
        let results = services.post_beef(&beef, named).await.unwrap();
        let answered: Vec<&str> = results.iter().map(|r| r.name.as_str()).collect();
        assert_eq!(answered, names);
    }

    // A call that is an error is a result under the same name, whatever the
    // collection calls it.
    for mode in [PostBeefMode::PromiseAll, PostBeefMode::UntilSuccess] {
        let failing = StdArc::new(Failing) as PostBeefProvider;
        let services = posting_to(mode, vec![("another spelling", failing)]);
        let results = services.post_beef(&beef, named).await.unwrap();
        assert_eq!(results[0].name, "the one name");
        assert_eq!(results[0].answer_to(&txid), PostAnswer::NotKnown);
        assert_eq!(services.post_instances().unwrap()[0].name, "the one name");
    }

    let empty = posting_to(PostBeefMode::PromiseAll, vec![]);
    assert_eq!(empty.post_instances(), None);
    assert_eq!(MockWalletServices::new().post_instances(), None);
}

/// A host's own result says only what it marks: a success, or that the
/// broadcaster does not hold the transaction.
#[test]
fn a_hosts_own_result_says_what_it_marks_and_no_more() {
    let txid = "ab".repeat(32);
    let entry = |status: &str, holding| PostTxResultForTxid {
        txid: txid.clone(),
        status: status.to_string(),
        double_spend: false,
        orphan_mempool: false,
        competing_txs: None,
        data: None,
        service_error: false,
        taken_by: TakenBy::Broadcaster,
        holding,
        block_hash: None,
        block_height: None,
        notes: Vec::new(),
    };
    let host = |entries: Vec<PostTxResultForTxid>| PostBeefResult {
        answers: Default::default(),
        name: "a host's".to_string(),
        status: "error".to_string(),
        txid_results: entries,
        error: None,
        notes: Vec::new(),
    };
    let refuses = || entry("error", Holding::DoesNotHold);
    let silent = || entry("error", Holding::NotKnown);
    for (entries, answer) in [
        (vec![entry("success", Holding::Holds)], PostAnswer::Took),
        (vec![refuses()], PostAnswer::Refused),
        (vec![refuses(), silent()], PostAnswer::NotKnown),
        (vec![entry("error", Holding::Holds)], PostAnswer::NotKnown),
        (vec![], PostAnswer::NotKnown),
    ] {
        assert_eq!(host(entries).answer_to(&txid), answer);
    }
    let json = serde_json::to_value(host(vec![])).unwrap();
    assert!(
        json.get("answers").is_none(),
        "nothing said, nothing written"
    );
}
