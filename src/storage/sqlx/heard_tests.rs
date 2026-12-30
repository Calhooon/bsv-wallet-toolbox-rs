//! The record of what each service said of a payment (#1094), over the real
//! provider clients against local servers. The rows of a store and its posts:
//! `tests/heard_record_tests.rs`.

use chrono::Duration;
use serde_json::json;

use std::collections::BTreeMap;
use std::result::Result;

use serde::{Deserializer, Serialize};

use super::*;
use crate::services::already_known_tests::one;
use crate::services::post_answer::{
    ByIdAnswer, PostAnswer, PostAnswers, Said, StatusWord, TxAnswer,
};
use crate::services::provider_entry_tests::bundle;
use crate::services::providers::arcade::Arcade;
use crate::services::{mock_server, Chain, MockServer, WhatsOnChain};
use crate::storage::sent::HeardKind::{self, *};
use crate::storage::sqlx::StorageSqlx;
use crate::storage::{MonitorStorage, WalletStorageWriter};

/// What is kept of one service.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Service {
    /// The start of a post that is out to it and has not reported.
    #[serde(deserialize_with = "readable", skip_serializing_if = "Option::is_none")]
    out: Option<DateTime<Utc>>,
    /// The start of the last post known to have gone to it.
    #[serde(deserialize_with = "readable", skip_serializing_if = "Option::is_none")]
    posted_at: Option<DateTime<Utc>>,
    /// The first refusal heard from it.
    #[serde(deserialize_with = "readable", skip_serializing_if = "Option::is_none")]
    first_refusal: Option<HeardWord>,
    /// Its last answer, silence included.
    #[serde(deserialize_with = "readable", skip_serializing_if = "Option::is_none")]
    last: Option<HeardWord>,
    /// Its last take: one that says less does not replace it.
    #[serde(deserialize_with = "readable", skip_serializing_if = "Option::is_none")]
    last_take: Option<HeardWord>,
}

/// A field that does not read is none, and the others stand.
fn readable<'de, D: Deserializer<'de>, T: serde::de::DeserializeOwned>(
    field: D,
) -> Result<Option<T>, D::Error> {
    let value = Value::deserialize(field)?;
    Ok(serde_json::from_value(value).ok())
}

/// The record of each service by its name.
type Heard = BTreeMap<String, Service>;

/// The record in `history`; empty where there is none.
fn read(history: &Map<String, Value>) -> Heard {
    let kept = history.get(HEARD).and_then(Value::as_object);
    kept.into_iter()
        .flatten()
        .filter_map(|(name, service)| {
            let service = Service::deserialize(service).ok()?;
            Some((name.clone(), service))
        })
        .collect()
}

const RIVAL: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

/// The names a post goes to, as results carry them, and as they are kept.
const FOUR: [&str; 4] = ["ArcadeV2", "arcGorillaPool", "Bitails", "WoC"];
const SHOWN: [&str; 4] = ["Arcade", "GorillaPool", "Bitails", "WhatsOnChain"];

fn minute(n: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).unwrap() + Duration::minutes(n)
}

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(ToString::to_string).collect()
}

/// A post of `txid` to `to`, started at `n` and reported half a minute later.
fn post(history: &mut Map<String, Value>, n: i64, to: &[&str], txid: &str, of: &[PostBeefResult]) {
    start(history, &names(to), minute(n));
    let then = minute(n) + Duration::seconds(30);
    report(history, txid, of, Some(minute(n)), then);
}

/// What Arcade at `url` answers a post of `beef` about `txid`.
async fn arcade(url: &str, beef: &[u8], txid: &String) -> Vec<PostBeefResult> {
    let arcade = Arcade::new(url, None, None).unwrap();
    let result = arcade.post_beef(beef, std::slice::from_ref(txid)).await;
    vec![result.unwrap()]
}

async fn answering(http: usize, body: &str) -> MockServer {
    let mut server = mock_server().await;
    let mock = server.mock("POST", mockito::Matcher::Any);
    mock.with_status(http).with_body(body).create_async().await;
    server
}

/// The record after one post to Arcade alone, answered `http` and `body`.
async fn after(history: &mut Map<String, Value>, n: i64, http: usize, body: &Value) -> Service {
    let (beef, txid, _) = one();
    let server = answering(http, &body.to_string()).await;
    let words = arcade(&server.url(), &beef, &txid).await;
    post(history, n, &["ArcadeV2"], &txid, &words);
    read(history)["Arcade"].clone()
}

fn document(word: &str, code: u16) -> Value {
    json!({"txid": one().1, "txStatus": word, "status": code, "extraInfo": "why"})
}

fn kinds(service: &Service) -> [Option<HeardKind>; 3] {
    [&service.first_refusal, &service.last, &service.last_take].map(|w| w.as_ref().map(|w| w.kind))
}

/// Row 3. The only service's port is closed: no answer, no text. One that
/// redirects answered, and nothing it wrote is shown.
#[tokio::test]
async fn a_closed_port_is_no_answer_and_a_redirect_shows_nothing() {
    let (beef, txid, _) = one();
    let closed = {
        let port = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        format!("http://{}", port.local_addr().unwrap())
    };
    let moved = answering(307, "<html>moved</html>").await;
    for (url, kind) in [(closed, NoAnswer), (moved.url(), Unclear)] {
        let mut history = Map::new();
        let words = arcade(&url, &beef, &txid).await;
        post(&mut history, 0, &["ArcadeV2"], &txid, &words);
        let kept = &read(&history)["Arcade"];
        assert_eq!(kinds(kept), [None, Some(kind), None], "{url}");
        assert_eq!((kept.out, kept.posted_at), (None, Some(minute(0))));
        assert_eq!(kept.last.as_ref().unwrap().text, None);
    }
}

/// Rows 5, 6 and 7. A refusal is the first and the last word with its code,
/// its text and the rival it names, by a code alone or inside a 2xx.
#[tokio::test]
async fn a_refusal_is_kept_with_its_code_its_text_and_its_rival() {
    let by_code = json!({"status": 461, "error": "why"});
    let rival = json!({"status": 466, "error": "why", "competingTxs": [RIVAL]});
    let inside = document("REJECTED", 465);
    for (http, body, kind, code, rivals) in [
        (400, by_code, Invalid, 461, vec![]),
        (400, rival, DoubleSpend, 466, vec![RIVAL.to_string()]),
        (200, inside, FeeOrPolicy, 465, vec![]),
    ] {
        let kept = after(&mut Map::new(), 0, http, &body).await;
        assert_eq!(kinds(&kept), [Some(kind), Some(kind), None], "{body}");
        let first = kept.first_refusal.unwrap();
        assert_eq!((first.code, &first.rivals), (Some(code), &rivals));
        assert_eq!(first.text.as_deref(), Some("why"));
    }
}

/// Row 8. A batch Arcade accepted says nothing of its member; then it refuses
/// the member when asked, then it does not answer about it.
#[tokio::test]
async fn a_batchs_member_has_its_own_word_and_then_none() {
    let b = bundle();
    let mut history = Map::new();
    for (n, http, kind) in [
        (0, 404, NoAnswer),
        (1, 200, FeeOrPolicy),
        (2, 503, NoAnswer),
    ] {
        let mut server = answering(202, r#"{"duplicates":0,"submitted":2,"total":2}"#).await;
        let member =
            json!({"txid": b.t, "txStatus": "REJECTED", "status": 465, "extraInfo": "why"});
        let mock = server.mock("GET", format!("/tx/{}", b.t).as_str());
        let mock = mock.with_status(http).with_body(member.to_string());
        mock.create_async().await;
        let words = arcade(&server.url(), &b.beef, &b.t).await;
        post(&mut history, n, &["ArcadeV2"], &b.t, &words);
        let kept = &read(&history)["Arcade"];
        let refused = (n > 0).then_some(FeeOrPolicy);
        assert_eq!(kinds(kept), [refused, Some(kind), None], "post {n}");
    }
}

/// Row 9. An orphan the service keeps is neither a refusal nor a take.
#[tokio::test]
async fn an_orphan_is_no_refusal_and_no_take() {
    let orphan = document("SEEN_IN_ORPHAN_MEMPOOL", 200);
    let kept = after(&mut Map::new(), 0, 200, &orphan).await;
    assert_eq!(kinds(&kept), [None, Some(MissingInputs), None]);
    assert_eq!(kept.last.unwrap().text, None);
}

/// Row 10. A take that says less, and a refusal, leave the higher take.
#[tokio::test]
async fn a_lower_take_and_a_refusal_leave_the_nodes_take() {
    let mut history = Map::new();
    after(&mut history, 0, 200, &document("SEEN_ON_NETWORK", 200)).await;
    let kept = after(&mut history, 1, 200, &document("RECEIVED", 200)).await;
    assert_eq!(kinds(&kept), [None, Some(Taken), Some(SeenByANode)]);
    let kept = after(&mut history, 2, 200, &document("REJECTED", 465)).await;
    let refused = Some(FeeOrPolicy);
    assert_eq!(kinds(&kept), [refused, refused, Some(SeenByANode)]);
    let first = minute(0) + Duration::seconds(30);
    assert_eq!(kept.last_take.unwrap().at, first);
    // One of the same kind is newer, one of a higher kind says more.
    let kept = after(&mut history, 3, 200, &document("SEEN_ON_NETWORK", 200)).await;
    assert!(kept.last_take.unwrap().at > first);
    let kept = after(&mut history, 4, 200, &document("MINED", 200)).await;
    assert_eq!(kinds(&kept)[2], Some(Mined));
}

/// Row 12. A fee refusal, then a connection that ends unanswered: both are
/// kept, each with its own time, and the silence shows no text.
#[tokio::test]
async fn a_silence_leaves_the_first_refusal() {
    use tokio::io::AsyncReadExt;
    let mut history = Map::new();
    after(
        &mut history,
        0,
        400,
        &json!({"status": 465, "error": "fee"}),
    )
    .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let silent = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let _ = socket.read(&mut [0u8; 1024]).await;
    });
    let (beef, txid, _) = one();
    let words = arcade(&url, &beef, &txid).await;
    silent.await.unwrap();
    post(&mut history, 1, &["ArcadeV2"], &txid, &words);
    let kept = &read(&history)["Arcade"];
    assert_eq!(kinds(kept), [Some(FeeOrPolicy), Some(Unclear), None]);
    let (first, last) = (kept.first_refusal.clone(), kept.last.clone().unwrap());
    assert_eq!(first.unwrap().at, minute(0) + Duration::seconds(30));
    assert_eq!(
        (last.at, last.text),
        (minute(1) + Duration::seconds(30), None)
    );
    assert_eq!(kept.posted_at, Some(minute(1)));
}

/// What a post leaves out of what goes to a service, and a service that was
/// not called: the service was never posted to and leaves the record. One
/// with a word on record keeps it, and is out no more.
#[tokio::test]
async fn a_service_that_was_not_posted_to_leaves_the_record() {
    let b = bundle();
    let server = answering(200, &json!(b.t).to_string()).await;
    let woc = WhatsOnChain::with_base_url(Chain::Main, &server.url());
    let mut word = woc.post_beef(&b.beef, std::slice::from_ref(&b.t)).await;
    word.as_mut().unwrap().answers.not_called = names(&["Bitails"]);
    let words = [word.unwrap()];
    let to = ["WoC", "Bitails"];
    // Of the child: the explorer took it. Of its parent: nothing went.
    let mut history = Map::new();
    post(&mut history, 0, &to, &b.t, &words);
    let kept = read(&history);
    assert_eq!(kept.keys().collect::<Vec<_>>(), ["WhatsOnChain"]);
    let mut history = Map::new();
    post(&mut history, 0, &to, &b.a, &words);
    assert_eq!(history, Map::new());

    let mut history = Map::new();
    let took = said(
        "Bitails",
        &b.a,
        PostAnswer::Took,
        Some(StatusWord::ExplorerTook),
    );
    post(&mut history, 0, &to, &b.a, &[took]);
    let before = read(&history)["Bitails"].clone();
    post(&mut history, 1, &to, &b.a, &words);
    assert_eq!(read(&history)["Bitails"], before);

    // Nothing was handed over at all.
    let mut nothing = said("Bitails", &b.a, PostAnswer::NeverLeft, None);
    nothing.status = crate::services::traits::POST_BEEF_NOTHING_SENT.to_string();
    let mut history = Map::new();
    post(&mut history, 0, &["Bitails"], &b.a, &[nothing]);
    assert_eq!(history, Map::new());
}

/// A post that never reported is one the next start finds still out: it did
/// go, at its own time. And one whose list of names is not known marks none.
#[test]
fn a_start_moves_a_post_that_never_reported() {
    let mut history = Map::new();
    start(&mut history, &names(&["WoC", "WhatsOnChain"]), minute(0));
    let kept = &read(&history)["WhatsOnChain"];
    assert_eq!((kept.out, kept.posted_at), (Some(minute(0)), None));
    start(&mut history, &names(&["Bitails"]), minute(1));
    let kept = read(&history);
    let woc = &kept["WhatsOnChain"];
    assert_eq!((woc.out, woc.posted_at), (None, Some(minute(0))));
    assert_eq!(kept["Bitails"].out, Some(minute(1)));
    let mut history = Map::new();
    start(&mut history, &[], minute(0));
    assert_eq!(history, Map::new());
}

/// A record another hand wrote: what does not read is none, what does stands,
/// and a report goes on over it.
#[test]
fn a_field_that_does_not_read_takes_no_other_with_it() {
    let word = json!({"kind": "refused", "at": "2026-12-29T09:00:00Z"});
    let kept = json!({"heard": {
        "Arcade": {"out": 7, "firstRefusal": word, "last": {"kind": "aKindToCome"}},
        "Bitails": "taken",
    }});
    let mut history = kept.as_object().unwrap().clone();
    let read_back = read(&history);
    assert_eq!(kinds(&read_back["Arcade"]), [Some(Refused), None, None]);
    assert_eq!(read_back.len(), 1);
    let took = said(
        "ArcadeV2",
        RIVAL,
        PostAnswer::Took,
        Some(StatusWord::Received),
    );
    report(&mut history, RIVAL, &[took], Some(minute(0)), minute(1));
    let kept = &read(&history)["Arcade"];
    assert_eq!(kinds(kept), [Some(Refused), Some(Taken), Some(Taken)]);
    for whole in [json!(null), json!([1]), json!("heard")] {
        let mut history = Map::from_iter([("heard".to_string(), whole)]);
        start(&mut history, &names(&["WoC"]), minute(0));
        assert_eq!(read(&history).len(), 1);
    }
}

/// What is on record as the last take is a take: no other word becomes it, and
/// one that is none, whatever stands there, goes with the next answer.
#[test]
fn only_a_take_is_the_last_take() {
    let at = "2026-12-29T09:00:00Z";
    let refused = || said("ArcadeV2", RIVAL, PostAnswer::Refused, None);
    let silent = || said("ArcadeV2", RIVAL, PostAnswer::NotKnown, None);
    let took = said(
        "ArcadeV2",
        RIVAL,
        PostAnswer::Took,
        Some(StatusWord::Received),
    );
    for stored in [
        json!({"kind": "refused", "at": at}),
        json!({"kind": "unclear", "at": at}),
        json!({"kind": "noAnswer", "at": at}),
        json!({"kind": "taken"}),
        json!(7),
        Value::Null,
    ] {
        for (word, kind) in [
            (refused(), None),
            (silent(), None),
            (took.clone(), Some(Taken)),
        ] {
            let kept = json!({"heard": {"Arcade": {"lastTake": stored}}});
            let mut history = kept.as_object().unwrap().clone();
            report(&mut history, RIVAL, &[word], Some(minute(0)), minute(1));
            let service = &history["heard"]["Arcade"];
            assert_eq!(
                service.get("lastTake").is_some(),
                kind.is_some(),
                "{stored}"
            );
            assert_eq!(kinds(&read(&history)["Arcade"])[2], kind, "{stored}");
        }
    }
    // A take stands under a word that is none.
    let mut history = Map::new();
    for (n, word) in [(0, took), (1, refused()), (2, silent())] {
        report(&mut history, RIVAL, &[word], Some(minute(n)), minute(n));
        let take = read(&history)["Arcade"].last_take.clone().unwrap();
        assert_eq!((take.kind, take.at), (Taken, minute(0)));
    }
}

/// Row 13, its second half. The note append of the published 0.13.10, copied
/// from its `storage_sqlx.rs` (`v0.13.10`, line 3952), leaves the record.
#[tokio::test]
async fn the_note_append_of_0_13_10_leaves_the_record_whole() {
    fn append_req_history_note(history: &str, note: Value) -> String {
        let mut object = match serde_json::from_str::<Value>(history) {
            Ok(Value::Object(map)) => map,
            _ => panic!("the test's own history is an object"),
        };
        let mut notes = match object.remove("notes") {
            Some(Value::Array(notes)) => notes,
            _ => Vec::new(),
        };
        notes.push(note);
        let excess = notes.len().saturating_sub(32);
        notes.drain(..excess);
        object.insert("notes".to_string(), Value::Array(notes));
        Value::Object(object).to_string()
    }
    let mut history = Map::new();
    after(&mut history, 0, 200, &document("REJECTED", 465)).await;
    let before = history["heard"].clone();
    let mut text = Value::Object(history).to_string();
    for n in 0..40 {
        text = append_req_history_note(&text, json!({"what": "sendWaitingHint", "n": n}));
    }
    let after: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(after["heard"], before);
    assert_eq!(after["notes"].as_array().unwrap().len(), 32);
}

/// A service's answer of `word` to the post of `txid`, with all it can carry:
/// a text of its own past every bound and more rivals than are kept.
fn said(name: &str, txid: &str, answer: PostAnswer, word: Option<StatusWord>) -> PostBeefResult {
    let said = Said {
        word,
        text: Some("\u{1}\"\\é why".repeat(60)),
        code: Some(466),
        competing_txs: (1..9).map(|n| format!("{n:064x}")).collect(),
    };
    PostBeefResult {
        answers: PostAnswers {
            txs: vec![TxAnswer {
                txid: txid.to_string(),
                answer,
                said: Some(said),
                heard: None,
            }],
            not_called: Vec::new(),
        },
        name: name.to_string(),
        status: "error".to_string(),
        txid_results: Vec::new(),
        error: None,
        notes: Vec::new(),
    }
}

/// The most the design allows the record of four services, in bytes.
const CEILING: usize = 6_195;

/// Row 11 and THE CEILING. After 1 post and after 1,000 of every kind the
/// record of four services, each refusal with the longest text and the most
/// rivals, is under the design's figure, and the first refusal is the first.
#[test]
fn a_thousand_posts_of_every_kind_stay_under_the_ceiling() {
    let txid = one().1;
    use StatusWord as W;
    let answers = [
        (PostAnswer::Refused, None),
        (PostAnswer::Has, Some(W::DoubleSpend)),
        (PostAnswer::Took, Some(W::Received)),
        (PostAnswer::Took, Some(W::SeenMultipleNodes)),
        (PostAnswer::Took, Some(W::Mined)),
        (PostAnswer::Has, Some(W::Orphan)),
        (PostAnswer::Has, Some(W::Undefined("X".repeat(400)))),
        (PostAnswer::NotKnown, None),
        (PostAnswer::NeverLeft, None),
    ];
    let mut history = Map::new();
    let mut sizes = Vec::new();
    // The clock's longest form.
    let minute = |n| minute(n) + Duration::nanoseconds(123_456_789);
    for n in 0..1_000 {
        let (answer, word) = &answers[usize::try_from(n).unwrap() % answers.len()];
        let words = FOUR.map(|name| said(name, &txid, *answer, word.clone()));
        start(&mut history, &names(&FOUR), minute(n));
        // The record is largest with the next post out.
        sizes.push(history["heard"].to_string().len());
        let then = minute(n) + Duration::nanoseconds(1_234_567_891);
        report(&mut history, &txid, &words, Some(minute(n)), then);
        sizes.push(history["heard"].to_string().len());
    }
    let most = *sizes.iter().max().unwrap();
    println!(
        "the record of four services: {} bytes after 1 post, {} after 1,000, {most} at the most",
        sizes[1],
        sizes.last().unwrap()
    );
    assert!(most <= CEILING, "{most}");
    let kept = read(&history);
    assert_eq!(kept.len(), 4);
    for name in SHOWN {
        let first = kept[name].first_refusal.as_ref().unwrap();
        // An explorer's first answer here is in no form of its node's.
        let explorer = is_explorer(name);
        let post = minute(i64::from(explorer));
        assert_eq!(first.at, post + Duration::nanoseconds(1_234_567_891));
        assert_eq!(first.rivals.len(), 4, "{name}");
        assert!(first.text.as_ref().unwrap().len() > 200, "{name}");
    }
}

/// A name this crate does not know is kept without what ends or hides a line,
/// at most 64 bytes of it and cut on a character; the same name finds it again.
#[test]
fn a_name_is_cleaned_and_cut() {
    for (name, kept) in [
        (
            "a host's \"own\" \\ one".to_string(),
            "a host's \"own\" \\ one".to_string(),
        ),
        (
            "two\r\nlines\u{85}\u{1b}".to_string(),
            "twolines".to_string(),
        ),
        ("x".repeat(5_000), "x".repeat(64)),
        (
            format!("x{}", "\u{2028}".repeat(90)),
            format!("x{}", "\u{2028}".repeat(21)),
        ),
    ] {
        let mut history = Map::new();
        start(&mut history, &names(&[&name]), minute(0));
        assert_eq!(read(&history).keys().collect::<Vec<_>>(), [&kept]);
        let word = said(&name, RIVAL, PostAnswer::Refused, None);
        post(&mut history, 1, &[&name], RIVAL, &[word]);
        let record = read(&history);
        assert_eq!(record.keys().collect::<Vec<_>>(), [&kept]);
        assert_eq!(record[&kept].out, None);
        // Not called: it leaves by the same name.
        let mut history = Map::new();
        start(&mut history, &names(&[&name]), minute(0));
        let mut last = said("WoC", RIVAL, PostAnswer::NeverLeft, None);
        last.answers.not_called = names(&[&name]);
        report(&mut history, RIVAL, &[last], Some(minute(0)), minute(1));
        assert_eq!(read(&history).get(&kept), None);
    }
}

/// Sixteen services are on record at the most. One more is not added; those
/// there go on being written, and a place one leaves is the next one's.
#[test]
fn a_seventeenth_service_is_not_added() {
    let hosts: Vec<String> = (0..20).map(|n| format!("host {n:02}")).collect();
    let words = |n: usize| {
        let of = hosts[n..].iter();
        of.map(|name| said(name, RIVAL, PostAnswer::Refused, None))
            .collect::<Vec<_>>()
    };
    let mut history = Map::new();
    start(&mut history, &hosts, minute(0));
    assert!(read(&history).keys().eq(&hosts[..16]));
    for n in 1..4 {
        report(&mut history, RIVAL, &words(0), Some(minute(n)), minute(n));
        let record = read(&history);
        assert!(record.keys().eq(&hosts[..16]));
        assert!(record
            .values()
            .all(|s| s.last.as_ref().unwrap().at == minute(n)));
    }
    // By the answers alone, too.
    let mut history = Map::new();
    report(&mut history, RIVAL, &words(2), None, minute(0));
    assert!(read(&history).keys().eq(&hosts[2..18]));

    let mut history = Map::new();
    start(&mut history, &hosts[..16], minute(0));
    let mut last = words(19);
    last[0].answers.not_called = vec![hosts[3].clone()];
    report(&mut history, RIVAL, &last, Some(minute(0)), minute(1));
    let record = read(&history);
    assert_eq!(record.len(), 16);
    assert!(record.contains_key(&hosts[19]) && !record.contains_key(&hosts[3]));
}

/// The bytes of the largest record that `services` can leave: of each the
/// longest refusal as the first and the last word, the longest take, and a
/// post out beside one that went, and that more words came than are kept.
fn largest(services: &[String], code: i32) -> usize {
    let at = |n| minute(n) + Duration::nanoseconds(123_456_789);
    let words = |answer, word: StatusWord| -> Vec<PostBeefResult> {
        let of = services.iter().map(|name| {
            let mut result = said(name, RIVAL, answer, Some(word.clone()));
            let said = result.answers.txs[0].said.as_mut().unwrap();
            said.code = Some(code);
            said.text = Some("\"".repeat(300));
            result
        });
        of.collect()
    };
    let refused = words(PostAnswer::Has, StatusWord::DoubleSpend);
    let took = words(PostAnswer::Took, StatusWord::SeenMultipleNodes);
    let mut history = Map::new();
    for (n, words) in [(0, &refused), (1, &took), (2, &refused)] {
        start(&mut history, services, at(n));
        report(&mut history, RIVAL, words, Some(at(n)), at(n));
        // More pushed words between the posts than are kept.
        for (service, kind) in services
            .iter()
            .flat_map(|s| [(s, Taken), (s, Unclear)].repeat(4))
        {
            let word = HeardWord {
                kind,
                word: None,
                text: None,
                code: None,
                rivals: Vec::new(),
                at: at(n),
            };
            if let Some(kept) = quiet(&Value::Object(history.clone()).to_string(), service, &word) {
                history = serde_json::from_str(&kept).unwrap();
            }
        }
    }
    report(&mut history, RIVAL, &refused, Some(at(2)), at(2));
    start(&mut history, services, at(3));
    let record = &history["heard"];
    let whole = |service: &Value| service.as_object().unwrap().len() == 6;
    assert!(record.as_object().unwrap().values().all(whole), "{record}");
    record.to_string().len()
}

/// THE CEILING OF ANY SERVICES, exact: a hundred whose names are the longest
/// where they are kept, each character a quote or a backslash, and whose words
/// are the longest a service can say.
#[test]
fn any_services_stay_under_the_ceiling() {
    let odd = |n: usize| -> String {
        let quote = |bit: usize| if n >> bit & 1 == 1 { '"' } else { '\\' };
        (0..300).map(|bit| quote(bit % 7)).collect()
    };
    let hosts: Vec<String> = (0..100).map(odd).collect();
    let any = largest(&hosts, i32::MIN);
    let four = largest(&names(&FOUR), i32::from(u16::MAX));
    assert_eq!((any, four), (26_625, 6_109));
    assert!(four <= CEILING);
}

/// A word heard outside a post: of a service on record alone, once, with what
/// is kept of its posts as it was. What a service answers a question is no
/// news but that it has it no more, or again, and never over a word that is
/// newer than the question.
#[test]
fn a_word_heard_outside_a_post_joins_the_record_once() {
    let txid = one().1;
    let taken = json!({"kind": "taken", "at": minute(5)});
    let record = |last: &Value| {
        let service = json!({"out": minute(9), "postedAt": minute(4), "last": last,
            "lastTake": taken});
        json!({"notes": [], HEARD: {"Arcade": service}}).to_string()
    };
    let history = record(&taken);
    let said =
        |answer: &ByIdAnswer, n| HeardWord::of_question("ArcadeV2", &txid, answer, minute(n));
    let gone = said(&ByIdAnswer::DoesNotHaveIt, 7);
    let has = Said::of_status("RECEIVED", None, None, None);
    let has = said(&ByIdAnswer::Says(has), 8);
    let after = asked(&history, "ArcadeV2", &gone, minute(6)).unwrap();
    assert_eq!(after, record(&json!({"kind": "notHere", "at": minute(7)})));
    // Said again, asked of another, or older than the last word.
    assert_eq!(asked(&after, "ArcadeV2", &gone, minute(8)), None);
    assert_eq!(asked(&history, "WoC", &gone, minute(6)), None);
    assert_eq!(asked(&history, "ArcadeV2", &gone, minute(4)), None);
    // That it has it is news where it had it no more.
    assert_eq!(asked(&history, "ArcadeV2", &has, minute(7)), None);
    let again = asked(&after, "ArcadeV2", &has, minute(7)).unwrap();
    let again: Value = serde_json::from_str(&again).unwrap();
    assert_eq!(again[HEARD]["Arcade"]["last"], json!(has));

    let word = |word, code, n| {
        let said = Said::of_status(word, Some("why"), code, None);
        HeardWord::of_status("ArcadeV2", &txid, &said, minute(n))
    };
    let first = pushed(&history, "ArcadeV2", &word("REJECTED", Some(465), 6)).unwrap();
    assert_eq!(
        pushed(&first, "ArcadeV2", &word("REJECTED", Some(465), 7)),
        None
    );
    assert_eq!(
        pushed(&history, "TaalArcBeef", &word("REJECTED", Some(465), 6)),
        None
    );
    let second = pushed(&first, "ArcadeV2", &word("REJECTED", Some(461), 8)).unwrap();
    let kept = &read(&serde_json::from_str(&second).unwrap())["Arcade"];
    assert_eq!(kinds(kept), [Some(FeeOrPolicy), Some(Invalid), Some(Taken)]);
    assert_eq!(
        (kept.out, kept.posted_at),
        (Some(minute(9)), Some(minute(4)))
    );
    // No record, no object, and a record in no form of ours.
    for none in [
        "",
        "{}",
        "[]",
        r#"{"heard":7}"#,
        r#"{"heard":{"Arcade":7}}"#,
    ] {
        assert_eq!(
            pushed(none, "ArcadeV2", &word("REJECTED", Some(465), 6)),
            None
        );
    }
}

/// A store in memory with a request for `RIVAL`, which Arcade refused last
/// and GorillaPool took.
async fn store_that_sent() -> StorageSqlx {
    let storage = StorageSqlx::in_memory().await.unwrap();
    storage.migrate("heard", &"0".repeat(64)).await.unwrap();
    storage.make_available().await.unwrap();
    let last = |kind: &str| json!({"postedAt": minute(4), "last": {"kind": kind, "at": minute(5)}});
    let record =
        json!({"notes": [], HEARD: {"Arcade": last("invalid"), "GorillaPool": last("taken")}});
    sqlx::query(
        "INSERT INTO proven_tx_reqs (txid, status, history, notify, raw_tx, created_at, updated_at) \
         VALUES (?, 'unmined', ?, '{}', x'00', ?, ?)",
    )
    .bind(RIVAL)
    .bind(record.to_string())
    .bind(minute(0))
    .bind(minute(0))
    .execute(storage.writer())
    .await
    .unwrap();
    storage
}

/// What is on record of `name` for that request, as it is stored.
async fn on_record(storage: &StorageSqlx, name: &str) -> Value {
    let history: String = sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
        .bind(RIVAL)
        .fetch_one(storage.pool())
        .await
        .unwrap();
    serde_json::from_str::<Value>(&history).unwrap()[HEARD][name].clone()
}

/// A BROADCASTER DOES NOT SAY HOW MUCH IS WRITTEN. Ten thousand pushed words
/// of one payment that change nothing, each of another kind than the one
/// ahead of it: eight writes, and the record says that more came. Another
/// service has its own eight, another code or text is no news, and a word that
/// does change something is still kept with what it changes.
#[tokio::test]
async fn ten_thousand_pushed_words_make_eight_writes() {
    let storage = store_that_sent().await;
    let say = |word: &str, code| Said::of_status(word, Some("why"), code, None);
    let hear = |name: &'static str, said: Said| {
        let storage = storage.clone();
        async move { storage.hear_pushed_word(RIVAL, name, &said).await.unwrap() }
    };
    let pairs = [
        ("SENT_TO_NETWORK", None),
        ("UNKNOWN", None),
        ("RECEIVED", None),
        ("REJECTED", Some(476)),
    ];
    let mut writes = Vec::new();
    for n in 0..10_000 {
        let (word, code) = pairs[n % 4];
        let before = storage.writer_acquires();
        hear("ArcadeV2", say(word, code)).await;
        if storage.writer_acquires() > before {
            writes.push(n);
        }
    }
    assert_eq!(writes, [0, 1, 2, 3, 4, 5, 6, 7]);
    let kept = on_record(&storage, "Arcade").await;
    let (more, quiet) = (&kept["moreCame"], &kept["quiet"]);
    assert_eq!((more, quiet), (&json!(true), &Value::Null));
    assert_eq!(kept["last"]["kind"], "taken");
    assert_eq!(kept["postedAt"], json!(minute(4)));

    // Another service's: unclear every time, under another code and text.
    let before = storage.writer_acquires();
    for code in 0..200 {
        hear("arcGorillaPool", say("NEVER_HEARD_OF", Some(code))).await;
    }
    assert_eq!(storage.writer_acquires() - before, 1);
    let kept = on_record(&storage, "GorillaPool").await;
    assert_eq!(
        (&kept["last"]["kind"], &kept["quiet"]),
        (&json!("unclear"), &json!(1))
    );
    // A word that changes something.
    hear("ArcadeV2", say("REJECTED", Some(465))).await;
    let kept = on_record(&storage, "Arcade").await;
    assert_eq!(
        (&kept["last"]["kind"], &kept["moreCame"]),
        (&json!("feeOrPolicy"), &json!(true))
    );
}
