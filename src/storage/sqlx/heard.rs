//! What each service said of a payment this wallet posted, kept for a reader
//! (#1094): the key `heard` in the history of the payment's request, beside
//! the key `posts` the abort reads. No rule reads it: [`said_on`] is the read,
//! for the person who sent the payment.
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
//! that does. A pushed word that changes nothing else has a write of its own
//! ([`quiet`]), and a broadcaster says how many come: of one service at most
//! [`QUIET_WRITES_MAX`] are made for a payment, however often it is posted. The
//! service's `quiet` counts them; the last writes, in its place, `moreCame`:
//! more such words came than are kept, so `last` may not be the last.
//!
//! None of its field names is one that `abort_action::history_has_acceptance`
//! walks. A sync carries the request's history whole: the newer copy stands,
//! and two stores' records are not merged.

use std::collections::btree_map::{BTreeMap, Entry};

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use sqlx::SqliteConnection;

use super::storage_sqlx::history_object;
use crate::error::Result;
use crate::services::post_answer::{PostAnswer, TxAnswer};
use crate::services::PostBeefResult;
use crate::storage::sent::{is_explorer, shown_name, HeardKind, HeardWord, ServiceSaid};

/// The key of a request's history this module keeps.
const HEARD: &str = "heard";

/// The most services on record of one payment. A host posts to four or five.
const SERVICES_MAX: usize = 16;

/// The most writes made for one service of one payment by pushed words that
/// change nothing. Such words are of four kinds (taken, an orphan, unclear, a
/// refusal that is not final), so seven that are kept have room for each of
/// them and for the way back; the eighth write says that more came.
const QUIET_WRITES_MAX: u64 = 8;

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
    hear(history, provider, |service| {
        let news = !same(word_at(service, "last").as_ref(), word);
        if news {
            say(service, word);
        }
        news
    })
}

/// `history` with `word`, which `provider` pushed and which applies nothing,
/// so the write is its own; `None` where it changes nothing. Only a word of
/// another kind than the service's last is news, not another code or text, and
/// [`QUIET_WRITES_MAX`] bounds them.
pub(super) fn quiet(history: &str, provider: &str, word: &HeardWord) -> Option<String> {
    hear(history, provider, |service| {
        let last = word_at(service, "last").map(|last| last.kind);
        if last == Some(word.kind) || service.get("moreCame").is_some() {
            return false;
        }
        let made = service.get("quiet").and_then(Value::as_u64).unwrap_or(0);
        let made = made.saturating_add(1);
        if made < QUIET_WRITES_MAX {
            say(service, word);
            service["quiet"] = json!(made);
        } else {
            remove(service, "quiet");
            service["moreCame"] = json!(true);
        }
        true
    })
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
    hear(history, instance, |service| {
        let last = word_at(service, "last");
        let gone = last.as_ref().is_some_and(not_here);
        let news = last.is_none_or(|last| last.at <= asked) && not_here(word) != gone;
        if news {
            say(service, word);
        }
        news
    })
}

/// `history` with what `keep` writes of the service `name`, where the service
/// is on record and `keep` says that it wrote.
fn hear(history: &str, name: &str, keep: impl FnOnce(&mut Value) -> bool) -> Option<String> {
    // Most requests of a store have no record: no parse for them.
    if !history.contains(HEARD) {
        return None;
    }
    let mut history: Map<String, Value> = serde_json::from_str(history).ok()?;
    let service = history.get_mut(HEARD)?;
    let service = service.get_mut(shown_name(name).as_ref())?;
    let kept = service.is_object() && keep(service);
    kept.then(|| Value::Object(history).to_string())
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

/// What each service said of `txid`, by name; empty where nothing is on
/// record. It reads the request's history and no more.
pub(super) async fn said_on(conn: &mut SqliteConnection, txid: &str) -> Result<Vec<ServiceSaid>> {
    let histories: Vec<String> =
        sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid IN (?1, upper(?1))")
            .bind(txid)
            .fetch_all(conn)
            .await?;
    let mut services: BTreeMap<String, ServiceSaid> = BTreeMap::new();
    for history in histories {
        for (name, service) in stored(&mut history_object(&history)) {
            let said = said_by(shown_name(&name).into_owned(), &service, txid);
            match services.entry(said.service.clone()) {
                Entry::Vacant(place) => {
                    place.insert(said);
                }
                Entry::Occupied(mut kept) => also_said(kept.get_mut(), said),
            }
        }
    }
    Ok(services.into_values().collect())
}

/// What one stored `service`, shown as `name`, said of `txid`. A later version
/// may have written more: a field that does not read is none, and one not
/// known is left.
fn said_by(name: String, service: &Value, txid: &str) -> ServiceSaid {
    let word = |key| HeardWord::of_record(service.get(key)?, txid);
    ServiceSaid {
        service: name,
        posted_at: time(service, "postedAt"),
        // One that does not read is a post that has not reported.
        out: service.get("out").is_some_and(|out| !out.is_null()),
        last: word("last"),
        first_refusal: word("firstRefusal"),
        last_take: word("lastTake"),
    }
}

/// `more`, kept of the same service under another of its names, beside
/// `said`: the later answer and post, the earlier first refusal, and the take
/// that says the most, the later of two that say the same.
fn also_said(said: &mut ServiceSaid, more: ServiceSaid) {
    let at = |word: &HeardWord| word.at;
    said.out |= more.out;
    said.posted_at = said.posted_at.max(more.posted_at);
    said.last = said.last.take().into_iter().chain(more.last).max_by_key(at);
    let refusals = said.first_refusal.take().into_iter();
    said.first_refusal = refusals.chain(more.first_refusal).min_by_key(at);
    let takes = said.last_take.take().into_iter().chain(more.last_take);
    said.last_take = takes.max_by_key(|word| (word.kind.takes(), word.at));
}

#[cfg(test)]
#[path = "heard_tests.rs"]
mod tests;
