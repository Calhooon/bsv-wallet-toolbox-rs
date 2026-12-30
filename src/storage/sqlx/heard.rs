//! What each service said of a payment this wallet posted, kept for a reader
//! (#1094): the key `heard` in the history of the payment's request, beside
//! the key `posts` the abort reads. No rule reads it.
//!
//! OF EACH SERVICE, under its one name (`storage::sent::shown_name`), at most
//! three words: its first refusal, its last answer and its last take; whether
//! a post is out to it (`out`, written ahead of the bytes, so it is what a
//! crash leaves), and the start of the last post known to have gone to it
//! (`postedAt`). At most [`SERVICES_MAX`] services are on it: one more is not
//! added, and those there go on being written. So the record has a ceiling,
//! whatever the services are called or write and however often it is posted.
//!
//! START is called where the mark of a post's start is made and REPORT beside
//! each `Posts::hear` (`post_record.rs`), in writes that are made anyway.
//! Services that do not list where they post leave no `out`; their names come
//! with the answers. Two posts of one payment out together share one `out`:
//! the first to report takes it away. A service with no answer when its post
//! is over stays out until the next start, which writes that it was posted to.
//!
//! TWO WORDS HEARD OUTSIDE A POST join them, each of a service that is on
//! record already, and neither touches `out` or `postedAt`: one pushed by a
//! broadcaster's stream ([`pushed`]), and what a service answered the proof
//! pass, asked by the id ([`asked`]). Neither moves the stamp of the request's
//! row (`post_record::hear_on`), so another store has them with the next write
//! that does.
//!
//! None of its field names is one that `abort_action::history_has_acceptance`
//! walks. A sync carries the request's history whole: the newer copy stands,
//! and two stores' records are not merged.

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Map, Value};

use crate::services::post_answer::{PostAnswer, TxAnswer};
use crate::services::PostBeefResult;
use crate::storage::sent::{is_explorer, shown_name, HeardKind, HeardWord};

/// The key of a request's history this module keeps.
const HEARD: &str = "heard";

/// The most services on record of one payment. A host posts to four or five.
const SERVICES_MAX: usize = 16;

/// Each service in `history` as it is stored, for a writer: it changes the
/// fields it says and leaves the others as they stand.
fn stored(history: &mut Map<String, Value>) -> Map<String, Value> {
    match history.remove(HEARD) {
        Some(Value::Object(mut services)) => {
            services.retain(|_, service| service.is_object());
            services
        }
        _ => Map::new(),
    }
}

/// Keeps `services` in `history`; a request with nothing on record has no key.
fn keep(history: &mut Map<String, Value>, services: Map<String, Value>) {
    if !services.is_empty() {
        history.insert(HEARD.to_string(), Value::Object(services));
    }
}

/// The time under `key`; none where there is none, or it does not read.
fn time(service: &Value, key: &str) -> Option<DateTime<Utc>> {
    DateTime::deserialize(service.get(key)?).ok()
}

/// The post that is `out`, else the one of `started`, did go to `service`.
fn posted_to(service: &mut Value, started: Option<DateTime<Utc>>) {
    let went = time(service, "out").or(started);
    if let Some(at) = went.max(time(service, "postedAt")) {
        service["postedAt"] = json!(at);
    }
    remove(service, "out");
}

fn remove(service: &mut Value, key: &str) {
    if let Some(fields) = service.as_object_mut() {
        fields.remove(key);
    }
}

/// The start of a post that goes to each service of `to`, ahead of its bytes.
/// One found out has not reported, and it did go. `to` is empty where the
/// services do not list where they post.
pub(super) fn start(history: &mut Map<String, Value>, to: &[String], now: DateTime<Utc>) {
    let mut services = stored(history);
    for service in services.values_mut().filter(|s| s.get("out").is_some()) {
        posted_to(service, None);
    }
    for name in to {
        if let Some(service) = entry(&mut services, name) {
            service["out"] = json!(now);
        }
    }
    keep(history, services);
}

/// What is kept of the service `name`; none where it is not on record and
/// there is no place for one more.
fn entry<'a>(services: &'a mut Map<String, Value>, name: &str) -> Option<&'a mut Value> {
    let name = shown_name(name);
    if services.len() >= SERVICES_MAX && !services.contains_key(name.as_ref()) {
        return None;
    }
    Some(services.entry(name).or_insert_with(|| json!({})))
}

/// The answers `words` to a post that carried `txid`, `started` as its mark
/// says. The same report made twice leaves what the first one left.
pub(super) fn report(
    history: &mut Map<String, Value>,
    txid: &str,
    words: &[PostBeefResult],
    started: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) {
    let mut services = stored(history);
    for result in words {
        for name in &result.answers.not_called {
            not_posted_to(&mut services, name);
        }
        if left_out(result, txid) {
            not_posted_to(&mut services, &result.name);
            continue;
        }
        let Some(service) = entry(&mut services, &result.name) else {
            continue;
        };
        posted_to(service, started);
        say(service, &HeardWord::of_post(result, txid, now));
    }
    keep(history, services);
}

/// `word` is the last answer of `service`, its last take where it says as
/// much as the one there, and its first refusal where there is none.
fn say(service: &mut Value, word: &HeardWord) {
    let kept = json!(word);
    // What stands there and is no take, whatever it is, is not kept as one.
    let taken = word_at(service, "lastTake").map_or(0, |word| word.kind.takes());
    if word.kind.takes() >= taken.max(1) {
        service["lastTake"] = kept.clone();
    } else if taken == 0 {
        remove(service, "lastTake");
    }
    if word.is_refusal() && word_at(service, "firstRefusal").is_none() {
        service["firstRefusal"] = kept.clone();
    }
    service["last"] = kept;
}

/// The word under `key`; none where there is none, or it does not read.
fn word_at(service: &Value, key: &str) -> Option<HeardWord> {
    HeardWord::deserialize(service.get(key)?).ok()
}

/// `history` with `word`, which `provider` pushed; `None` where it changes
/// nothing: the service is not on record, or it said the same last. A stream
/// says it all again each time it connects.
pub(super) fn pushed(history: &str, provider: &str, word: &HeardWord) -> Option<String> {
    hear(history, provider, word, |last| !same(last, word))
}

/// `history` with `word`, which `instance` answered to a question by the id
/// that was asked at `asked`; `None` where it changes nothing. "I do not have
/// it" is kept, and what it says once it has it again; any other answer is no
/// news. One heard after the question was asked is newer, and it stands.
pub(super) fn asked(
    history: &str,
    instance: &str,
    word: &HeardWord,
    asked: DateTime<Utc>,
) -> Option<String> {
    let not_here = |word: &HeardWord| word.kind == HeardKind::NotHere;
    hear(history, instance, word, |last| {
        let gone = last.is_some_and(not_here);
        last.is_none_or(|last| last.at <= asked) && not_here(word) != gone
    })
}

/// `history` with `word` of the service `name`, where the service is on
/// record and the word `is_news` beside its last one.
fn hear(
    history: &str,
    name: &str,
    word: &HeardWord,
    is_news: impl FnOnce(Option<&HeardWord>) -> bool,
) -> Option<String> {
    // Most requests of a store have no record: no parse for them.
    if !history.contains(HEARD) {
        return None;
    }
    let mut history: Map<String, Value> = serde_json::from_str(history).ok()?;
    let service = history.get_mut(HEARD)?;
    let service = service.get_mut(shown_name(name).as_ref())?;
    if !service.is_object() || !is_news(word_at(service, "last").as_ref()) {
        return None;
    }
    say(service, word);
    Some(Value::Object(history).to_string())
}

/// Does `word` say what `last` did, whenever each was heard?
fn same(last: Option<&HeardWord>, word: &HeardWord) -> bool {
    last.is_some_and(|last| {
        let last = HeardWord {
            at: word.at,
            ..last.clone()
        };
        last == *word
    })
}

/// The post did not go to `name`: it is out to it no more, and a service
/// nothing else is known of leaves the record.
fn not_posted_to(services: &mut Map<String, Value>, name: &str) {
    let name = shown_name(name);
    if let Some(service) = services.get_mut(name.as_ref()) {
        remove(service, "out");
        if service.as_object().is_none_or(Map::is_empty) {
            services.remove(name.as_ref());
        }
    }
}

/// Was `txid` left out of what went to this service? `NeverLeft` says that of
/// it and of a service that could not be reached at all, which is posted to
/// and gave no answer: there nothing of the bundle left, and an explorer,
/// sent only what the post names, has an entry for each of those.
fn left_out(result: &PostBeefResult, txid: &str) -> bool {
    if result.sent_nothing() {
        return true;
    }
    let sent = |tx: &TxAnswer| tx.answer != PostAnswer::NeverLeft;
    result.answer_to(txid) == PostAnswer::NeverLeft
        && !result.txid_results.iter().any(|r| r.txid == txid)
        && (is_explorer(&result.name) || result.answers.txs.iter().any(sent))
}

#[cfg(test)]
#[path = "heard_tests.rs"]
mod tests;
