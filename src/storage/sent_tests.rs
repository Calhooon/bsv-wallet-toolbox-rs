//! The kind of every answer of every service: each real provider client
//! against a local server in the place of its service, and a host's own
//! results, which no provider of this crate makes, by hand.

use serde_json::{json, Value};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;

use super::HeardKind::{
    DoubleSpend, FeeOrPolicy, Invalid, Mined, MissingInputs, NoAnswer, NotHere, Refused,
    SeenByANode, Taken, Unclear,
};
use super::*;
use crate::services::already_known_tests::one;
use crate::services::post_answer::RIVALS_MAX;
use crate::services::provider_entry_tests::{bundle, spending};
use crate::services::providers::arc::status_codes::tells_of_a_timeout;
use crate::services::providers::arcade::Arcade;
use crate::services::{
    arcade_test_options, mock_server, Arc, BananaBlocks, Bitails, Chain, Holding, MockServer,
    PostTxResultForTxid, Services, ServicesOptions, WalletServices, WhatsOnChain,
    PROVIDER_ARCADE_V2, PROVIDER_BITAILS, PROVIDER_GORILLAPOOL_ARC, PROVIDER_TAAL_ARC,
    PROVIDER_WHATSONCHAIN,
};
use crate::storage::broadcast::{
    classify_broadcast_results, is_definitive_rejection, BroadcastOutcome,
};

const RIVAL: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

fn at() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap()
}

/// What the real provider client of `name` hands on of a post of `txids` to
/// its service at `url`.
async fn posted(name: &str, url: &str, beef: &[u8], txids: &[String]) -> PostBeefResult {
    match name {
        "ArcadeV2" => {
            let arcade = Arcade::new(url, None, None).unwrap();
            arcade.post_beef(beef, txids).await
        }
        "ARC" => {
            let arc = Arc::new(url, None, None).unwrap();
            arc.post_beef(beef, txids).await
        }
        "WoC" => {
            let woc = WhatsOnChain::with_base_url(Chain::Main, url);
            woc.post_beef(beef, txids).await
        }
        "Bitails" => {
            let bitails = Bitails::with_base_url(Chain::Main, &format!("{url}/"));
            bitails.post_beef(beef, txids).await
        }
        other => panic!("no service {other}"),
    }
    .unwrap()
}

/// A server that answers every request of `method` with `http` and `body`.
async fn answering(method: &str, http: usize, body: &str) -> MockServer {
    let mut server = mock_server().await;
    server
        .mock(method, mockito::Matcher::Any)
        .with_status(http)
        .with_header("content-type", "application/json")
        .with_body(body)
        .create_async()
        .await;
    server
}

/// The word a person may be shown where `name` answers a post of one
/// transaction with `http` and `body`.
async fn heard(name: &str, http: usize, body: &str) -> HeardWord {
    let (beef, txid, _) = one();
    let server = answering("POST", http, body).await;
    let result = posted(name, &server.url(), &beef, std::slice::from_ref(&txid)).await;
    HeardWord::of_post(&result, &txid, at())
}

/// A broadcaster's document about the posted transaction: a status word, a
/// code where there is one, and the text `why`.
fn document(word: &str, code: impl Into<Option<u16>>) -> String {
    let mut document = json!({"txid": one().1, "txStatus": word, "extraInfo": "why"});
    if let Some(code) = code.into() {
        document["status"] = json!(code);
    }
    document.to_string()
}

/// A broadcaster's refusal with a code and no word.
fn refusal(code: u16, text: &str) -> String {
    json!({"status": code, "detail": text}).to_string()
}

/// What `WhatsOnChain` relays of its node's answer.
fn relayed(text: &str) -> String {
    json!(format!("unexpected response code 500: {text}")).to_string()
}

/// What Bitails relays of its node's answer.
fn bitails(code: impl Into<Value>, text: &str) -> String {
    json!([{"error": {"code": code.into(), "message": text}}]).to_string()
}

/// (the service, the HTTP code, the body, the kind, the text shown)
type Case = (&'static str, usize, String, HeardKind, Option<&'static str>);

/// Every answer about a transaction that a post of it alone can be given.
#[rustfmt::skip]
fn answers() -> Vec<Case> {
    let why = Some("why");
    let mut cases = Vec::new();
    // ARC and Arcade, a 2xx: the word, and its code where the word refuses.
    for name in ["ARC", "ArcadeV2"] {
        let arc = name == "ARC";
        for (word, kind, text) in [
            ("SEEN_ON_NETWORK", SeenByANode, None),
            ("SEEN_MULTIPLE_NODES", SeenByANode, None),
            ("MINED", Mined, None),
            ("IMMUTABLE", Mined, None),
            ("STUMP_PROCESSING", Mined, None),
            ("RECEIVED", Taken, None),
            ("PENDING_RETRY", Taken, None),
            ("SENT_TO_NETWORK", Taken, None),
            ("ACCEPTED_BY_NETWORK", Taken, None),
            ("DOUBLE_SPEND_ATTEMPTED", DoubleSpend, why),
            ("SEEN_IN_ORPHAN_MEMPOOL", MissingInputs, None),
            ("UNKNOWN", Unclear, None),
            ("MINED_IN_STALE_BLOCK", Unclear, None),
            ("NEVER_HEARD_OF", Unclear, None),
            ("", Unclear, None),
        ] {
            cases.push((name, 200, document(word, 200), kind, text));
        }
        // Words that ARC alone defines.
        for word in ["QUEUED", "STORED", "ANNOUNCED_TO_NETWORK", "REQUESTED_BY_NETWORK"] {
            let kind = if arc { Taken } else { Unclear };
            cases.push((name, 200, document(word, 200), kind, None));
        }
        for word in ["INVALID", "MALFORMED"] {
            let (kind, text) = if arc { (Refused, why) } else { (Unclear, None) };
            cases.push((name, 200, document(word, None), kind, text));
        }
        // The word is the refusal, with a code of a ground or with none.
        for code in [None, Some(0), Some(200), Some(476), Some(500)] {
            cases.push((name, 200, document("REJECTED", code), Refused, why));
        }
        for (code, kind, text) in [
            (460, Refused, why),
            (461, Invalid, why),
            (462, Invalid, why),
            (463, Invalid, why),
            (464, Invalid, why),
            (465, FeeOrPolicy, why),
            (466, DoubleSpend, why),
            (467, Refused, why),
            (468, Refused, why),
            (469, Refused, why),
            (471, FeeOrPolicy, why),
            (472, FeeOrPolicy, why),
            (473, FeeOrPolicy, why),
            (470, Refused, why),
            (474, Refused, why),
            (475, Refused, why),
        ] {
            cases.push((name, 200, document("REJECTED", code), kind, text));
        }
    }

    // A refused post. ARC gives the code as the HTTP status, Arcade under 400.
    for (code, kind, text) in [
        (460, Refused, why),
        (461, Invalid, why),
        (462, Invalid, why),
        (463, Invalid, why),
        (464, Invalid, why),
        (465, FeeOrPolicy, why),
        (466, DoubleSpend, why),
        (467, Refused, why),
        (468, Refused, why),
        (469, Refused, why),
    ] {
        cases.push(("ARC", code.into(), refusal(code, "why"), kind, text));
        cases.push(("ArcadeV2", 400, refusal(code, "why"), kind, text));
    }
    let timed_out = refusal(469, "BEEF verification timed out");
    cases.push(("ARC", 469, timed_out.clone(), Unclear, None));
    cases.push(("ArcadeV2", 400, timed_out, Unclear, None));
    // Said in a field that is none of its reasons, or beside one.
    let late = "BEEF verification timed out";
    for body in [
        json!({"status": 469, "message": late}),
        json!({"status": 469, "error": {"message": late}}),
        json!({"status": 469, "detail": "why", "message": late}),
    ] {
        cases.push(("ARC", 469, body.to_string(), Unclear, None));
        cases.push(("ArcadeV2", 400, body.to_string(), Unclear, None));
    }
    // The codes the provider does not read as ARC's refusal of the post.
    for code in [
        400, 401, 403, 404, 408, 409, 413, 429, 470, 474, 500, 503,
    ] {
        cases.push(("ARC", code.into(), refusal(code, "why"), Unclear, None));
    }
    cases.push(("ARC", 422, refusal(422, "why"), Refused, why));
    for code in [471, 472, 473] {
        cases.push(("ARC", code.into(), refusal(code, "why"), FeeOrPolicy, why));
        cases.push(("ArcadeV2", 400, refusal(code, "why"), FeeOrPolicy, why));
    }
    for code in [470, 474, 476] {
        cases.push(("ArcadeV2", 400, refusal(code, "why"), Refused, why));
    }
    cases.push(("ArcadeV2", 400, r#"{"error":"why"}"#.into(), Refused, why));
    // A body in no form of Arcade's can be anybody's, a gateway's page too.
    for body in ["", "why", "<html>why</html>", r#"["why"]"#, r#"{"page":"why"}"#] {
        cases.push(("ArcadeV2", 400, body.into(), Unclear, None));
    }
    for http in [429, 500, 503] {
        cases.push(("ArcadeV2", http, refusal(465, "why"), Unclear, None));
    }

    // The explorers: a success, and the node's own word under a refusal.
    cases.push(("WoC", 200, json!(one().1).to_string(), SeenByANode, None));
    cases.push(("Bitails", 201, json!([{"txid": one().1}]).to_string(), SeenByANode, None));
    for (text, kind) in [
        ("Transaction already in the mempool", SeenByANode),
        ("16: mandatory-script-verify-flag-failed", Invalid),
        ("64: scriptpubkey", FeeOrPolicy),
        ("65: dust", FeeOrPolicy),
        ("66: mempool min fee not met", FeeOrPolicy),
        ("258: txn-mempool-conflict", DoubleSpend),
        ("txn-mempool-conflict", DoubleSpend),
        ("txn-mempool-conflict: double spend", DoubleSpend),
        ("Missing inputs", MissingInputs),
        ("missing-inputs", MissingInputs),
        ("txn-mempool-conflict check timed out", Unclear),
        ("18: txn-double-spend-detected", Unclear),
        ("256: absurdly-high-fee", Unclear),
        ("Work queue depth exceeded", Unclear),
    ] {
        let shown = (!matches!(kind, SeenByANode | Unclear)).then_some(text);
        cases.push(("WoC", 400, relayed(text), kind, shown));
        let code = if kind == MissingInputs { -25 } else { -26 };
        cases.push(("Bitails", 201, bitails(code, text), kind, shown));
    }
    cases.push(("WoC", 400, relayed("Transaction already in block chain"), Mined, None));
    cases.push(("Bitails", 201, bitails(-27, "already-in-mempool"), SeenByANode, None));
    cases.push(("Bitails", 201, bitails("ECONNRESET", "16: reset"), Unclear, None));
    for http in [429, 500, 502] {
        cases.push(("WoC", http, relayed("66: mempool min fee not met"), Unclear, None));
        cases.push(("Bitails", http, bitails(-26, "66: mempool min fee not met"), Unclear, None));
    }
    cases
}

/// Every answer has its kind, and the text a person is shown is there where
/// the kind allows one and nowhere else.
#[tokio::test]
async fn every_answer_of_every_service_has_its_kind() {
    for (name, http, body, kind, text) in answers() {
        let word = heard(name, http, &body).await;
        assert_eq!(word.kind, kind, "{name} {http} {body}");
        assert_eq!(word.text.as_deref(), text, "{name} {http} {body}");
        assert_eq!(word.at, at());
    }
}

/// THE KINDS BESIDE THOSE OF `539997b3`, whose word about each answer is in
/// `tests/vectors/sent_kinds.json`. Five things moved and nothing else: the
/// payment is no rival of its own; a rival is named once (in small letters);
/// a refusal that states no reason shows no text, so an Arcade one with no
/// code either is unclear; so is a refused post, under any code, that tells of
/// a timeout or, Arcade's, gives a 5xx (the rows after the 222nd); and
/// every answer that ends a payment is a refusal: a refusing word whatever
/// stands beside it, and ARC's 422 and 471 to 473.
#[tokio::test]
async fn no_other_answer_changed_its_kind() {
    let before = include_str!("../../tests/vectors/sent_kinds.json");
    let before: Vec<Value> = serde_json::from_str(before).unwrap();
    let txid = one().1;
    let [mut own, mut twice, mut unclear, mut no_text, mut fault] = [0; 5];
    // Of the first 222 rows, and of those after.
    let [mut bare, mut by_code] = [[0; 2]; 2];
    for (row, case) in before.iter().enumerate() {
        let (name, body) = (case["service"].as_str().unwrap(), &case["body"]);
        let http = usize::try_from(case["http"].as_u64().unwrap()).unwrap();
        let body = body.as_str().unwrap();
        let mut now = serde_json::to_value(heard(name, http, body).await).unwrap();
        now.as_object_mut().unwrap().remove("at");
        let mut meant = case["word"].clone();
        if let Some(rivals) = meant.get("rivals").and_then(Value::as_array).cloned() {
            let document: Value = serde_json::from_str(body).unwrap();
            let mut named = document["competingTxs"].as_array().unwrap().clone();
            named.retain(|rival| rival.as_str() != Some(&txid));
            own += usize::from(rivals.contains(&json!(txid)));
            let mut once: Vec<Value> = Vec::new();
            for rival in named {
                if once.contains(&rival) {
                    twice += 1;
                } else {
                    once.push(rival);
                }
            }
            once.truncate(RIVALS_MAX);
            meant["rivals"] = json!(once);
            if once.is_empty() {
                meant.as_object_mut().unwrap().remove("rivals");
            }
        }
        // The body itself was shown where it states no reason.
        let shown = meant["text"]
            .as_str()
            .is_some_and(|text| body.starts_with(text));
        let no_code = name == "ArcadeV2" && meant["kind"] == "refused" && meant["code"] == 400;
        if shown || (no_code && body.is_empty()) {
            meant.as_object_mut().unwrap().remove("text");
            if no_code {
                meant["kind"] = json!("unclear");
            }
            unclear += usize::from(no_code);
            no_text += usize::from(!no_code);
        }
        // The service's own fault, whatever code it stands under.
        let document: Value = serde_json::from_str(body).unwrap_or_default();
        let own_5xx = name != "ARC" && matches!(document["status"].as_u64(), Some(500..=599));
        let late = tells_of_a_timeout(body) || own_5xx;
        if row >= 222 && late && meant["word"].is_null() && meant["kind"] != "unclear" {
            // Nothing is known of the answer.
            meant = json!({"kind": "unclear"});
            now.as_object_mut().unwrap().remove("code");
            fault += 1;
        }
        let word = meant["word"].as_str().unwrap_or_default();
        let refuses =
            word == "rejected" || (name == "ARC" && ["invalid", "malformed"].contains(&word));
        let code = matches!(http, 422 | 471..=473) && name == "ARC";
        if meant["kind"] == "unclear" && (refuses || code) {
            let policy = code && http != 422;
            meant["kind"] = json!(if policy { "feeOrPolicy" } else { "refused" });
            let text = ["extraInfo", "detail"].map(|key| &document[key]);
            let text = text.into_iter().find(|text| text.is_string());
            if let Some(text) = text {
                meant["text"] = text.clone();
            }
            if code {
                meant["code"] = json!(http);
            }
            let after = usize::from(row >= 222);
            bare[after] += usize::from(refuses);
            by_code[after] += usize::from(!refuses);
        }
        assert_eq!(now, meant, "{name} {http} {body}");
    }
    assert_eq!((before.len(), own, twice), (277, 12, 4));
    assert_eq!((unclear, no_text, fault), (7, 10, 33));
    assert_eq!((bare, by_code), ([7, 1], [4, 0]));
}

/// The members of a batch: the word is the one the question after the post
/// was given, and with none there is no answer about the payment.
#[tokio::test]
async fn a_batch_members_kind_is_the_question_afters() {
    let b = bundle();
    let batch = r#"{"duplicates":0,"submitted":2,"total":2}"#;
    let named = std::slice::from_ref(&b.t);
    for (word, code, kind) in [
        ("SEEN_ON_NETWORK", 0, SeenByANode),
        ("REJECTED", 465, FeeOrPolicy),
        ("REJECTED", 476, Refused),
        ("", 404, NoAnswer),
        ("", 503, NoAnswer),
    ] {
        let mut server = answering("POST", 202, batch).await;
        let http = if word.is_empty() { code } else { 200 };
        let body = json!({"txid": b.t, "txStatus": word, "status": code, "extraInfo": "why"});
        server
            .mock("GET", format!("/tx/{}", b.t).as_str())
            .with_status(http)
            .with_body(body.to_string())
            .create_async()
            .await;
        let result = posted("ArcadeV2", &server.url(), &b.beef, named).await;
        let word = HeardWord::of_post(&result, &b.t, at());
        assert_eq!(word.kind, kind, "{body}");
        let refused = matches!(kind, FeeOrPolicy | Refused);
        assert_eq!(word.text.is_some(), refused, "{body}");
        // The other member was asked nothing: accepted, and no word of it.
        let other = HeardWord::of_post(&result, &b.a, at());
        assert_eq!((other.kind, other.text), (NoAnswer, None), "{body}");
    }
    // A batch refused whole names nobody.
    let server = answering("POST", 400, &refusal(465, "why")).await;
    let result = posted("ArcadeV2", &server.url(), &b.beef, named).await;
    for txid in [&b.a, &b.t] {
        let word = HeardWord::of_post(&result, txid, at());
        assert_eq!((word.kind, word.text), (Unclear, None));
    }
}

/// No byte left is no answer; a connection that ends with no answer cannot
/// be told from a service's fault, whichever service it is.
#[tokio::test]
async fn silence_shows_no_reason() {
    let (beef, txid, _) = one();
    let named = std::slice::from_ref(&txid);
    for name in ["ArcadeV2", "ARC", "WoC", "Bitails"] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let silent = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = socket.read(&mut [0u8; 1024]).await;
        });
        let result = posted(name, &url, &beef, named).await;
        silent.await.unwrap();
        let word = HeardWord::of_post(&result, &txid, at());
        assert_eq!((word.kind, word.text), (Unclear, None), "{name}");

        // Nobody listens there any more.
        let result = posted(name, &url, &beef, named).await;
        let word = HeardWord::of_post(&result, &txid, at());
        assert_eq!((word.kind, word.text), (NoAnswer, None), "{name}");
    }
}

/// Asked by the id: not having it is a kind of its own at every source, a
/// word has the kind it has at a post, and a fault is unclear.
#[tokio::test]
async fn a_question_by_the_id_has_its_kind() {
    let txid = one().1;
    let named = std::slice::from_ref(&txid);
    let ask = |name: &'static str, url: String| async move {
        let asked = match name {
            "ARC" => {
                return Arc::new(url, None, None)
                    .unwrap()
                    .ask_by_id(&named[0])
                    .await
            }
            "ArcadeV2" => {
                let arcade = Arcade::new(url, None, None).unwrap();
                arcade.get_status_for_txids(named).await
            }
            "WoC" => {
                let woc = WhatsOnChain::with_base_url(Chain::Main, &url);
                woc.get_status_for_txids(named).await
            }
            "Bitails" => {
                let bitails = Bitails::with_base_url(Chain::Main, &format!("{url}/"));
                bitails.get_status_for_txids(named).await
            }
            _ => {
                let index = BananaBlocks::with_base_unshared(&url);
                index.get_status_for_txids(named).await
            }
        };
        asked.map_or(ByIdAnswer::CannotSay, |a| a.answer_by_id(name, &named[0]))
    };
    let unknown = json!([{"txid": txid, "error": "unknown"}]).to_string();
    let woc = |confirmations: Option<u32>| {
        json!([{"txid": txid, "confirmations": confirmations}]).to_string()
    };
    let in_a_block = json!({"txid": txid, "blockHeight": 7}).to_string();
    let indexed = json!({"txid": txid, "block_hash": null}).to_string();
    for (name, method, http, body, kind) in [
        ("ArcadeV2", "GET", 404, String::new(), NotHere),
        ("ARC", "GET", 404, String::new(), NotHere),
        ("WoC", "POST", 200, unknown, NotHere),
        ("Bitails", "GET", 404, String::new(), NotHere),
        ("BananaBlocks", "GET", 404, String::new(), NotHere),
        ("WoC", "POST", 200, woc(None), SeenByANode),
        ("WoC", "POST", 200, woc(Some(3)), Mined),
        ("Bitails", "GET", 200, in_a_block, Mined),
        ("BananaBlocks", "GET", 200, indexed, SeenByANode),
        ("ArcadeV2", "GET", 503, String::new(), Unclear),
        ("ARC", "GET", 200, document("MINED", 200), Mined),
        (
            "ArcadeV2",
            "GET",
            200,
            document("REJECTED", 465),
            FeeOrPolicy,
        ),
        ("ArcadeV2", "GET", 200, document("REJECTED", None), Refused),
    ] {
        let server = answering(method, http, &body).await;
        let answer = ask(name, server.url()).await;
        let word = HeardWord::of_question(name, &txid, &answer, at());
        assert_eq!(word.kind, kind, "{name} {http} {body}");
        let refused = matches!(kind, FeeOrPolicy | Refused);
        assert_eq!(word.text.is_some(), refused, "{name} {body}");
    }
}

/// An answer that cannot be told from a fault shows nothing the service
/// wrote: no text, and no word it made up.
#[tokio::test]
async fn an_unclear_answer_carries_no_text() {
    let mut unclear = 0;
    for (name, http, body, kind, _) in answers() {
        if kind != Unclear {
            continue;
        }
        unclear += 1;
        let word = heard(name, http, &body).await;
        assert_eq!(word.kind, Unclear, "{name} {http} {body}");
        let shown = serde_json::to_string(&word).unwrap();
        for written in ["why", "timed out", "min fee", "NEVER_HEARD_OF", "txn-"] {
            assert!(!shown.contains(written), "{name} {http}: {shown}");
        }
    }
    assert!(unclear > 40, "{unclear}");
}

/// The word is read first: an old refusal's code and text beside a newer
/// accepting word make no refusal, and are not shown as one.
#[tokio::test]
async fn an_accepting_word_beside_an_old_refusals_code_is_a_take() {
    for name in ["ArcadeV2", "ARC"] {
        for (word, kind) in [
            ("RECEIVED", Taken),
            ("SEEN_ON_NETWORK", SeenByANode),
            ("MINED", Mined),
        ] {
            let word = heard(name, 200, &document(word, 465)).await;
            assert_eq!((word.kind, word.text), (kind, None), "{name}");
        }
    }
}

/// A refusal that gives no ground says that it is one and no more.
#[tokio::test]
async fn a_refusal_that_gives_no_ground_is_not_called_invalid() {
    for (name, http, body) in [
        ("ArcadeV2", 400, r#"{"error":"why"}"#.to_string()),
        ("ARC", 200, document("REJECTED", None)),
        ("ARC", 200, document("INVALID", None)),
        ("ARC", 467, refusal(467, "why")),
    ] {
        let word = heard(name, http, &body).await;
        assert_eq!(word.kind, Refused, "{name} {http} {body}");
        assert_eq!(word.text.as_deref(), Some("why"), "{name} {http} {body}");
    }
}

/// The node's fee refusal, relayed, is a reason; the same words in a timeout
/// of the explorer's own are none.
#[tokio::test]
async fn an_explorers_fee_refusal_is_told_from_its_timeout() {
    let fee = "66: mempool min fee not met";
    for (name, http, refused, late, timeout) in [
        ("WoC", 400, relayed(fee), 504, format!("{fee}: timed out")),
        (
            "Bitails",
            201,
            bitails(-26, fee),
            201,
            bitails("ETIMEDOUT", fee),
        ),
    ] {
        let word = heard(name, http, &refused).await;
        assert_eq!(word.kind, FeeOrPolicy, "{name}");
        assert_eq!(word.text.as_deref(), Some(fee), "{name}");
        let word = heard(name, late, &timeout).await;
        assert_eq!((word.kind, word.text), (Unclear, None), "{name}");
    }
}

/// A text is cut at its bound, at a character's end; of the rivals named, at
/// most four are kept, and only what is a transaction's id.
#[tokio::test]
async fn a_long_text_is_cut_on_a_character() {
    let long = format!("x{}", "é".repeat(TEXT_MAX_BYTES));
    let word = heard("ArcadeV2", 400, &refusal(461, &long)).await;
    let text = word.text.unwrap();
    assert_eq!(text.len(), TEXT_MAX_BYTES - 1);
    assert!(long.starts_with(&text));

    let mut named = vec![RIVAL.to_string(), "<b>pay here</b>".to_string()];
    named.extend((1..6).map(|n| format!("{n:064x}")));
    let body = json!({"status": 466, "detail": "why", "competingTxs": named}).to_string();
    for (name, http) in [("ArcadeV2", 400), ("ARC", 466)] {
        let word = heard(name, http, &body).await;
        assert_eq!(word.kind, DoubleSpend, "{name}");
        assert_eq!(word.rivals.len(), RIVALS_MAX, "{name}");
        assert_eq!(word.rivals[0], RIVAL, "{name}");
        assert_eq!(word.rivals[1], format!("{:064x}", 1), "{name}");
    }
    // A double spend with none named has none.
    let word = heard("ARC", 466, &refusal(466, "why")).await;
    assert_eq!((word.kind, word.rivals), (DoubleSpend, vec![]));
}

/// A text is one line wherever it is shown: nothing in it ends a line.
#[tokio::test]
async fn a_text_of_several_lines_is_one() {
    let written = "a\u{2028}b\u{2029}c\u{85}d\ne\rf\u{7f}g\u{1b}h";
    for (name, http) in [("ArcadeV2", 400), ("ARC", 461)] {
        let word = heard(name, http, &refusal(461, written)).await;
        assert_eq!(word.text.as_deref(), Some("a b c d e f g h"), "{name}");
    }
}

/// A service that lists the payment itself among the transactions that spend
/// its coins names no rival by it, in either letter case, and one it names
/// twice is one: neither takes a place of the four.
#[tokio::test]
async fn the_payment_is_no_rival_of_its_own() {
    let txid = one().1;
    let mut named = vec![txid.clone(), txid.to_ascii_uppercase()];
    named.extend([RIVAL.to_string(), RIVAL.to_ascii_uppercase()]);
    let others: Vec<String> = (1..5).map(|n| format!("{n:064x}")).collect();
    named.extend(others.clone());
    let kept = [&[RIVAL.to_string()], &others[..3]].concat();
    let refused = json!({"status": 466, "detail": "why", "competingTxs": named}).to_string();
    for (name, http) in [("ArcadeV2", 400), ("ARC", 466)] {
        let word = heard(name, http, &refused).await;
        assert_eq!((word.kind, &word.rivals), (DoubleSpend, &kept), "{name}");
    }
    let said = Said {
        word: Some(StatusWord::DoubleSpend),
        competing_txs: named,
        ..Said::default()
    };
    // Asked in capitals, too.
    for asked in [txid.clone(), txid.to_ascii_uppercase()] {
        let answer = ByIdAnswer::Says(said.clone());
        let word = HeardWord::of_question("ArcadeV2", &asked, &answer, at());
        assert_eq!((word.kind, &word.rivals), (DoubleSpend, &kept));
    }
    // It alone: a double spend with nobody named.
    let alone = json!({"status": 466, "competingTxs": [txid]}).to_string();
    let word = heard("ARC", 466, &alone).await;
    assert_eq!((word.kind, word.rivals), (DoubleSpend, vec![]));
}

/// Of the transactions a service names no more are read than it takes to have
/// the four that are kept, however many it names.
#[test]
fn a_long_list_of_rivals_is_read_no_further_than_the_fourth() {
    let own = one().1;
    let ids: Vec<String> = (1..=200_000).map(|n| format!("{n:064x}")).collect();
    let odd = [
        own.clone(),
        RIVAL.into(),
        "no id".into(),
        RIVAL.to_uppercase(),
    ];
    for (named, kept, needed) in [
        (ids.clone(), ids[..4].to_vec(), 4),
        // The payment, one that is no id and one named twice take no place.
        (
            [&odd[..], &ids[..]].concat(),
            [&[RIVAL.to_string()], &ids[..3]].concat(),
            7,
        ),
        (ids[..2].to_vec(), ids[..2].to_vec(), 2),
    ] {
        let read = std::cell::Cell::new(0);
        let counted = named.iter().inspect(|_| read.set(read.get() + 1));
        assert_eq!(rivals(&own, counted), kept);
        assert_eq!(read.get(), needed, "of {}", named.len());
    }
}

/// One item of ARC's answer to several, about the transaction it names: a
/// refusing word by its code, and an error with no word by its own.
#[tokio::test]
async fn an_item_of_arcs_batch_has_its_kind() {
    // Three unproven ones, the first of which this ARC has seen: the other
    // two go to `/v1/txs`.
    let parent = spending(&"11".repeat(32), 5_000);
    let mut beef = bsv_rs::transaction::Beef::new();
    let path = bsv_rs::transaction::MerklePath::from_coinbase_txid(parent.txid(), 800_000);
    let bump = beef.merge_bump(path);
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    let mut ids = vec![parent.id()];
    for satoshis in [4_500, 4_000, 3_500] {
        let tx = spending(ids.last().unwrap(), satoshis);
        beef.merge_raw_tx(tx.to_binary(), None).unwrap();
        ids.push(tx.id());
    }
    let beef = beef.to_binary().unwrap();
    let (seen, sent_too, subject) = (&ids[1], &ids[2], &ids[3]);

    let word = json!({"txid": subject, "txStatus": "REJECTED", "status": 465, "extraInfo": "why"});
    let error = json!({"txid": subject, "status": 461, "title": "no", "detail": "why"});
    // An error that tells of a timeout in any of its reasons, under any
    // code; where a word refuses, the word decides.
    let late = json!({"txid": subject, "status": 461, "title": "timed out", "detail": "why"});
    let late_word = json!({"txid": subject, "txStatus": "REJECTED", "status": 465,
        "extraInfo": "why", "detail": "timed out"});
    let unclear = |kind| kind == Unclear;
    for (item, kind) in [
        (word, FeeOrPolicy),
        (error, Invalid),
        (late, Unclear),
        (late_word, FeeOrPolicy),
    ] {
        let taken = json!({"txid": sent_too, "txStatus": "SEEN_ON_NETWORK", "status": 200});
        let mut server = mock_server().await;
        server
            .mock("POST", "/v1/txs")
            .with_status(200)
            .with_body(json!([taken, item]).to_string())
            .create_async()
            .await;
        let arc = Arc::new(server.url(), None, None).unwrap();
        let has = std::collections::HashSet::from([seen.clone()]);
        let named = std::slice::from_ref(subject);
        let (result, _) = arc.post_beef_seen(&beef, named, &has).await.unwrap();
        let word = HeardWord::of_post(&result, subject, at());
        let why = (!unclear(kind)).then_some("why");
        assert_eq!((word.kind, word.text.as_deref()), (kind, why));
        let entry = result.txid_results.iter().find(|r| r.txid == *subject);
        let entry = entry.unwrap();
        assert_eq!(is_definitive_rejection(entry), !unclear(kind));
        assert_eq!(entry.holding, Holding::DoesNotHold);
        let other = HeardWord::of_post(&result, sent_too, at());
        assert_eq!((other.kind, other.text), (SeenByANode, None));
        assert_eq!(HeardWord::of_post(&result, seen, at()).kind, NoAnswer);
    }
}

/// A host's own service says only what it marks on an entry.
#[test]
fn a_hosts_own_result_has_the_kind_it_marks() {
    let txid = one().1;
    let entry = |status: &str, holding, taken_by, double_spend, orphan_mempool| {
        vec![PostTxResultForTxid {
            txid: txid.clone(),
            status: status.to_string(),
            double_spend,
            orphan_mempool,
            competing_txs: double_spend.then(|| vec![RIVAL.to_string()]),
            data: Some("why".to_string()),
            service_error: false,
            taken_by,
            holding,
            block_hash: None,
            block_height: None,
            notes: Vec::new(),
        }]
    };
    let ok = |taken_by| entry("success", Holding::Holds, taken_by, false, false);
    let no = |double_spend, orphan| {
        let holding = Holding::DoesNotHold;
        entry("error", holding, TakenBy::Broadcaster, double_spend, orphan)
    };
    let unmarked = entry("error", Holding::NotKnown, TakenBy::Broadcaster, true, true);
    let rejected = entry("465", Holding::NotKnown, TakenBy::Broadcaster, false, false);
    let why = Some("why");
    for (txid_results, kind, text) in [
        (ok(TakenBy::Broadcaster), Taken, None),
        (ok(TakenBy::Node), SeenByANode, None),
        (ok(TakenBy::Block), Mined, None),
        (no(true, false), DoubleSpend, why),
        (no(false, true), MissingInputs, why),
        (no(false, false), Refused, why),
        (unmarked, Unclear, None),
        // A rejection it states ends a payment, whatever it says it holds.
        (rejected, Refused, why),
        // A call that ended in an error, or an answer about others.
        (Vec::new(), NoAnswer, None),
    ] {
        let result = PostBeefResult {
            answers: Default::default(),
            name: "a host's".to_string(),
            status: "error".to_string(),
            txid_results,
            error: None,
            notes: Vec::new(),
        };
        let word = HeardWord::of_post(&result, &txid, at());
        assert_eq!((word.kind, word.text.as_deref()), (kind, text));
        assert_eq!(word.rivals.len(), usize::from(kind == DoubleSpend));
    }
}

/// A service is shown by one name, whichever of its names it is given by,
/// and every instance a post goes to is in the table with its own kind.
#[test]
#[allow(deprecated)]
fn a_service_is_shown_by_one_name() {
    let nobody = "http://127.0.0.1:9";
    let classic = ServicesOptions::mainnet()
        .with_classic_arc(nobody, None)
        .with_gorillapool(nobody, None);
    let mut shown = Vec::new();
    for options in [arcade_test_options(), classic] {
        let services = Services::with_options(Chain::Main, options).unwrap();
        for instance in services.post_instances().unwrap() {
            let (name, kind) = service(&instance.name);
            assert_eq!(kind, instance.kind, "{}", instance.name);
            assert_eq!(result_name(&instance.name), instance.name);
            shown.push(name.to_string());
        }
    }
    let kept = [
        PROVIDER_ARCADE_V2,
        PROVIDER_BITAILS,
        PROVIDER_WHATSONCHAIN,
        PROVIDER_TAAL_ARC,
        PROVIDER_GORILLAPOOL_ARC,
        PROVIDER_BITAILS,
        PROVIDER_WHATSONCHAIN,
    ];
    assert_eq!(shown, kept.map(|name| service(name).0));
    for (name, is, kind) in [
        ("BananaBlocks", "BananaBlocks", PostInstanceKind::Explorer),
        ("arcTaalTest", "TAAL", PostInstanceKind::ClassicArc),
        ("ARC", "ARC", PostInstanceKind::ClassicArc),
    ] {
        assert_eq!(service(name), (is, kind));
    }
    let names = ["Arcade", "Bitails", "WhatsOnChain", "TAAL", "GorillaPool"];
    assert_eq!(shown[..5], names);
    assert_eq!(service("a host's"), ("a host's", PostInstanceKind::Host));
    for (name, carried) in [
        (PROVIDER_ARCADE_V2, "ArcadeV2"),
        (PROVIDER_TAAL_ARC, "arcTaal"),
        (PROVIDER_GORILLAPOOL_ARC, "arcGorillaPool"),
        (PROVIDER_WHATSONCHAIN, "WoC"),
        (PROVIDER_BITAILS, "Bitails"),
        ("BananaBlocks", "BananaBlocks"),
        ("arcTaalTest", "arcTaalTest"),
        ("a host's", "a host's"),
    ] {
        assert_eq!(result_name(name), carried);
        assert_eq!(result_name(carried), carried);
        assert_eq!([memory_name(name), memory_name(carried)], [name; 2]);
    }
    // The broadcast memory looks for a service's rows under these two alone.
    assert!(SERVICES.iter().all(|(_, _, names)| names.len() <= 2));
}

/// Every recorded answer: the sweep's and those above.
fn recorded() -> Vec<(String, usize, String)> {
    let sweep = include_str!("../../tests/vectors/sent_kinds.json");
    let sweep: Vec<Value> = serde_json::from_str(sweep).unwrap();
    let text = |case: &Value, key: &str| case[key].as_str().unwrap().to_string();
    let mut rows: Vec<_> = sweep
        .iter()
        .map(|case| {
            let http = usize::try_from(case["http"].as_u64().unwrap()).unwrap();
            (text(case, "service"), http, text(case, "body"))
        })
        .collect();
    let named = |(name, http, body, ..): Case| (name.to_string(), http, body);
    rows.extend(answers().into_iter().map(named));
    rows
}

/// THE OLDER FIELDS AGREE WITH THE ANSWER. A host ends a payment on
/// `is_definitive_rejection`: over every recorded answer of every service,
/// none that is not known, or that a person is shown as unclear, is one.
#[tokio::test]
async fn no_unclear_answer_is_a_definitive_rejection() {
    let (beef, txid, _) = one();
    let (mut both, mut definitive) = (Vec::new(), 0);
    for (name, http, body) in recorded() {
        let server = answering("POST", http, &body).await;
        let result = posted(&name, &server.url(), &beef, std::slice::from_ref(&txid)).await;
        let kind = HeardWord::of_post(&result, &txid, at()).kind;
        let unclear = kind == Unclear || result.answer_to(&txid) == PostAnswer::NotKnown;
        let ends = result.txid_results.iter().any(is_definitive_rejection);
        definitive += usize::from(ends);
        if unclear && ends {
            both.push(format!("{name} {http} {body}"));
        }
    }
    assert!(both.is_empty(), "{}:\n{}", both.len(), both.join("\n"));
    assert!(definitive > 80, "{definitive}");
}

/// Arcade's HTTP 400: only a refusal with ARC's code for one, and no fault of
/// Arcade's own, ends a payment. Every other is asked again; what Arcade
/// keeps of the transaction, nothing, is said of them all.
#[tokio::test]
async fn an_arcade_400_ends_a_payment_only_where_it_states_a_verdict() {
    let (beef, txid, _) = one();
    let late = "BEEF verification timed out";
    for (body, answer, definitive) in [
        (String::new(), PostAnswer::Refused, false),
        ("Bad Request".to_string(), PostAnswer::Refused, false),
        (r#"{"page":"why"}"#.to_string(), PostAnswer::Refused, false),
        (r#"{"error":"why"}"#.to_string(), PostAnswer::Refused, false),
        (refusal(400, "why"), PostAnswer::Refused, false),
        (refusal(459, "why"), PostAnswer::Refused, false),
        (refusal(460, "why"), PostAnswer::Refused, true),
        (refusal(465, "why"), PostAnswer::Refused, true),
        (refusal(475, "why"), PostAnswer::Refused, true),
        (refusal(469, late), PostAnswer::NotKnown, false),
        (refusal(465, late), PostAnswer::NotKnown, false),
        (
            refusal(463, "lock time out of range"),
            PostAnswer::Refused,
            true,
        ),
        (
            json!({"error": late}).to_string(),
            PostAnswer::NotKnown,
            false,
        ),
        (refusal(500, "why"), PostAnswer::NotKnown, false),
    ] {
        let server = answering("POST", 400, &body).await;
        let named = std::slice::from_ref(&txid);
        let result = posted("ArcadeV2", &server.url(), &beef, named).await;
        assert_eq!(result.answer_to(&txid), answer, "{body}");
        let [entry] = &result.txid_results[..] else {
            panic!("{body}: {:?}", result.txid_results)
        };
        assert_eq!(is_definitive_rejection(entry), definitive, "{body}");
        assert_eq!(entry.service_error, !definitive, "{body}");
        assert_eq!(entry.holding, Holding::DoesNotHold, "{body}");
        let ends = matches!(
            classify_broadcast_results(&[result]),
            BroadcastOutcome::InvalidTx { .. }
        );
        assert_eq!(ends, definitive, "{body}");
    }
}

/// The form a host stores or sends: its names, and what is left out of it.
#[test]
fn a_standing_as_json() {
    let word = HeardWord {
        kind: Refused,
        word: None,
        text: Some("why".into()),
        code: Some(465),
        rivals: Vec::new(),
        at: at(),
    };
    let standing = SentStanding {
        reference: "an action".into(),
        txid: Some(RIVAL.into()),
        state: SentState::Ended(SentEnd {
            cause: SentEndCause::BuiltOnEnded,
            rival: Some((RIVAL.into(), Some(7))),
            over: None,
            at: None,
            beaten: false,
        }),
        may: SentMay::DoNotPayAgain,
        because: Some(SentBecause::MayBeHeld {
            by: vec!["Arcade".into()],
        }),
        services: vec![ServiceSaid {
            service: "Arcade".into(),
            posted_at: None,
            out: true,
            last: None,
            first_refusal: Some(word),
            last_take: None,
        }],
    };
    let form = json!({
        "reference": "an action",
        "txid": RIVAL,
        "state": {"ended": {
            "cause": "builtOnEnded", "rival": [RIVAL, 7], "over": null, "at": null,
            "beaten": false,
        }},
        "may": "doNotPayAgain",
        "because": {"mayBeHeld": {"by": ["Arcade"]}},
        "services": [{
            "service": "Arcade", "postedAt": null, "out": true, "last": null,
            "firstRefusal": {"kind": "refused", "text": "why", "code": 465,
                             "at": "2027-01-15T08:00:00Z"},
            "lastTake": null,
        }],
    });
    assert_eq!(serde_json::to_value(&standing).unwrap(), form);
    assert_eq!(
        serde_json::from_value::<SentStanding>(form).unwrap(),
        standing
    );
    let states = [SentState::NotSent, SentState::SeenByANode];
    assert_eq!(json!(states), json!(["notSent", "seenByANode"]));
}
