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

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use crate::services::post_answer::{PostAnswer, TxAnswer};
use crate::services::PostBeefResult;
use crate::storage::sent::{is_explorer, shown_name, HeardWord};

/// The key of a request's history this module keeps.
const HEARD: &str = "heard";

/// What is kept of one service.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub(super) struct Service {
    /// The start of a post that is out to it and has not reported.
    #[serde(deserialize_with = "readable", skip_serializing_if = "Option::is_none")]
    pub out: Option<DateTime<Utc>>,
    /// The start of the last post known to have gone to it.
    #[serde(deserialize_with = "readable", skip_serializing_if = "Option::is_none")]
    pub posted_at: Option<DateTime<Utc>>,
    /// The first refusal heard from it.
    #[serde(deserialize_with = "readable", skip_serializing_if = "Option::is_none")]
    pub first_refusal: Option<HeardWord>,
    /// Its last answer, silence included.
    #[serde(deserialize_with = "readable", skip_serializing_if = "Option::is_none")]
    pub last: Option<HeardWord>,
    /// Its last take: one that says less does not replace it.
    #[serde(deserialize_with = "readable", skip_serializing_if = "Option::is_none")]
    pub last_take: Option<HeardWord>,
}

/// A field that does not read is none, and the others stand.
fn readable<'de, D: Deserializer<'de>, T: serde::de::DeserializeOwned>(
    field: D,
) -> Result<Option<T>, D::Error> {
    let value = Value::deserialize(field)?;
    Ok(serde_json::from_value(value).ok())
}

/// The record of each service by its name.
pub(super) type Heard = BTreeMap<String, Service>;

/// The record in `history`; empty where there is none.
pub(super) fn read(history: &Map<String, Value>) -> Heard {
    let kept = history.get(HEARD).and_then(Value::as_object);
    kept.into_iter()
        .flatten()
        .filter_map(|(name, service)| {
            let service = Service::deserialize(service).ok()?;
            Some((name.clone(), service))
        })
        .collect()
}

/// Keeps `heard` in `history`; a request with nothing on record has no key.
fn write(history: &mut Map<String, Value>, heard: &Heard) {
    if heard.is_empty() {
        history.remove(HEARD);
        return;
    }
    let services = heard
        .iter()
        .map(|(name, service)| (name.clone(), serde_json::json!(service)));
    history.insert(HEARD.to_string(), Value::Object(services.collect()));
}

/// The start of a post that goes to each service of `to`, ahead of its bytes.
/// One found out has not reported, and it did go. `to` is empty where the
/// services do not list where they post.
pub(super) fn start(history: &mut Map<String, Value>, to: &[String], now: DateTime<Utc>) {
    let mut heard = read(history);
    for service in heard.values_mut() {
        service.posted_at = service.posted_at.max(service.out.take());
    }
    for name in to {
        let service = heard.entry(shown_name(name).to_string()).or_default();
        service.out = Some(now);
    }
    write(history, &heard);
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
    let mut heard = read(history);
    for result in words {
        for name in &result.answers.not_called {
            not_posted_to(&mut heard, name);
        }
        if left_out(result, txid) {
            not_posted_to(&mut heard, &result.name);
            continue;
        }
        let name = shown_name(&result.name).to_string();
        let service = heard.entry(name).or_default();
        service.posted_at = service.posted_at.max(service.out.take().or(started));
        let word = HeardWord::of_post(result, txid, now);
        if word.kind.takes() >= service.last_take.as_ref().map_or(1, |w| w.kind.takes()) {
            service.last_take = Some(word.clone());
        }
        if service.first_refusal.is_none() && word.is_refusal() {
            service.first_refusal = Some(word.clone());
        }
        service.last = Some(word);
    }
    write(history, &heard);
}

/// The post did not go to `name`: it is out to it no more, and a service
/// nothing else is known of leaves the record.
fn not_posted_to(heard: &mut Heard, name: &str) {
    let name = shown_name(name);
    if let Some(service) = heard.get_mut(name) {
        service.out = None;
        if *service == Service::default() {
            heard.remove(name);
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
