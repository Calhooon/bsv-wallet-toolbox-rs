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
//! the first to report takes it away.
//!
//! None of its field names is one that `abort_action::history_has_acceptance`
//! walks. A sync carries the request's history whole: the newer copy stands,
//! and two stores' records are not merged.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

use crate::services::post_answer::PostAnswer;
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

pub(super) fn start(_: &mut Map<String, Value>, _: &[String], _: DateTime<Utc>) {}

pub(super) fn report(
    _: &mut Map<String, Value>,
    _: &str,
    _: &[PostBeefResult],
    _: Option<DateTime<Utc>>,
    _: DateTime<Utc>,
) {
}

#[cfg(test)]
#[path = "heard_tests.rs"]
mod tests;
