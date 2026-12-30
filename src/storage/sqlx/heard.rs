//! What each service said of a payment this wallet posted, kept for a reader
//! (#1094): the key `heard` in the history of the payment's request, beside
//! the key `posts` the abort reads. No rule reads it.
//!
//! OF EACH SERVICE, under its one name (`storage::sent::shown_name`), at most
//! three words: its first refusal, its last answer and its last take; whether
//! a post is out to it (`out`, written ahead of the bytes, so it is what a
//! crash leaves), and the start of the last post known to have gone to it
//! (`postedAt`). So the record has a ceiling, however often it is posted.
//!
//! START is called where the mark of a post's start is made and REPORT beside
//! each `Posts::hear` (`post_record.rs`), in writes that are made anyway.
//! Services that do not list where they post leave no `out`; their names come
//! with the answers. Two posts of one payment out together share one `out`:
//! the first to report takes it away. A service with no answer when its post
//! is over stays out until the next start, which writes that it was posted to.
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
    out_no_more(service);
}

fn out_no_more(service: &mut Value) {
    if let Some(fields) = service.as_object_mut() {
        fields.remove("out");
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
        entry(&mut services, name)["out"] = json!(now);
    }
    keep(history, services);
}

/// What is kept of the service `name`.
fn entry<'a>(services: &'a mut Map<String, Value>, name: &str) -> &'a mut Value {
    services
        .entry(shown_name(name))
        .or_insert_with(|| json!({}))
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
        let service = entry(&mut services, &result.name);
        posted_to(service, started);
        let word = HeardWord::of_post(result, txid, now);
        let kept = json!(word);
        let taken = service.get("lastTake").and_then(kind_of_word);
        if word.kind.takes() >= taken.map_or(1, HeardKind::takes) {
            service["lastTake"] = kept.clone();
        }
        if word.is_refusal() && service.get("firstRefusal").and_then(kind_of_word).is_none() {
            service["firstRefusal"] = kept.clone();
        }
        service["last"] = kept;
    }
    keep(history, services);
}

/// The kind of a word on record; none where the word does not read.
fn kind_of_word(word: &Value) -> Option<HeardKind> {
    HeardWord::deserialize(word).ok().map(|word| word.kind)
}

/// The post did not go to `name`: it is out to it no more, and a service
/// nothing else is known of leaves the record.
fn not_posted_to(services: &mut Map<String, Value>, name: &str) {
    let name = shown_name(name);
    if let Some(service) = services.get_mut(name) {
        out_no_more(service);
        if service.as_object().is_none_or(Map::is_empty) {
            services.remove(name);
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
