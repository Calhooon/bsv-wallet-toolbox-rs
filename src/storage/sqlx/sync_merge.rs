//! The status a synced transaction leaves on a held one, and the merge of a
//! synced request's `history` and `notify` (the reference's
//! `EntityProvenTxReq`: `mergeHistory`, `mergeNotifyTransactionIds`,
//! `mapNotifyTransactionIds`). Both are JSON text that names rows of the
//! sender's store by the sender's numbers; here they name this store's.

#[cfg(test)]
#[path = "sync_merge_tests.rs"]
mod tests;

use std::collections::{BTreeSet, HashMap};

use serde_json::{json, Value};

use super::abort_recovery::ABORT_KEY;

/// The status of a held transaction after a synced row of it. `checked`: the
/// merged row links a proof whose root this store has checked.
///
/// | held | incoming | an older or equal row | a newer row |
/// |---|---|---|---|
/// | `completed`, checked | any | held | held |
/// | any other | `completed`, checked | held | `completed` |
/// | any | `completed`, not checked | held | held |
/// | any other | any other | held | incoming |
pub(super) fn merged_status<'a>(
    held: &'a str,
    incoming: &'a str,
    newer: bool,
    checked: bool,
) -> &'a str {
    let completed = crate::storage::entities::TransactionStatus::Completed.as_str();
    if !newer || (held == completed && checked) || (incoming == completed && !checked) {
        held
    } else {
        incoming
    }
}

/// A text column's word: an empty one says nothing, as NULL does.
pub(super) fn said(text: Option<String>) -> Option<String> {
    text.filter(|text| !text.is_empty())
}

/// The properties of a note that name a user by number: this line's
/// `doorPost` and the reference's `internalizeAction` notes.
const NOTE_USER: [&str; 2] = ["user", "userId"];

/// A request's `history` with every user its notes name named by this
/// store's number: the sender's number for the synced user becomes `here`.
/// No other user comes with a sync, so another number names nobody known
/// here and is taken off its note. `sender` is `None` where the sender has
/// not said its number. The abort's mark (`abort_recovery`) names a
/// transaction and outputs of it by the sender's numbers too: they become this
/// store's by `transactions` and `outputs`, and a mark of a transaction this
/// store holds no row of is taken off.
pub(super) fn mapped_history(
    history: &str,
    sender: Option<i64>,
    here: i64,
    transactions: &HashMap<i64, i64>,
    outputs: &HashMap<i64, i64>,
) -> String {
    let Ok(mut value) = serde_json::from_str::<Value>(history) else {
        return history.to_string();
    };
    let mut moved = false;
    if let Some(mark) = value.get_mut(ABORT_KEY) {
        moved = true;
        let number = mark.get("transactionId").and_then(Value::as_i64);
        if let Some(transaction) = number.and_then(|id| transactions.get(&id)) {
            let closed = mark.get("closed").and_then(Value::as_array);
            let closed: Vec<i64> = (closed.into_iter().flatten())
                .filter_map(|id| outputs.get(&id.as_i64()?).copied())
                .collect();
            mark["transactionId"] = json!(transaction);
            mark["closed"] = json!(closed);
        } else if let Some(history) = value.as_object_mut() {
            history.remove(ABORT_KEY);
        }
    }
    let notes = value.get_mut("notes").and_then(Value::as_array_mut);
    for note in notes.into_iter().flatten().filter_map(Value::as_object_mut) {
        for key in NOTE_USER {
            let Some(number) = note.get(key).and_then(Value::as_i64) else {
                continue;
            };
            moved = true;
            if Some(number) == sender {
                note.insert(key.to_string(), json!(here));
            } else {
                note.remove(key);
            }
        }
    }
    if moved {
        value.to_string()
    } else {
        history.to_string()
    }
}

/// When the abort of a mark was made; `None` sorts first.
fn aborted_at(mark: &Value) -> Option<chrono::DateTime<chrono::FixedOffset>> {
    let when = mark.get("when").and_then(Value::as_str)?;
    chrono::DateTime::parse_from_rfc3339(when).ok()
}

/// `held` with the notes of `incoming` (already [`mapped_history`]) it does
/// not have, in the reference's order, `when` then `what`. A note is held
/// where an equal one is, or one that differs only by properties one of the
/// two lacks: the fuller stands, and one held note answers for one incoming.
/// A held text that is no history is kept under `previous`, as
/// `append_req_history_note` keeps it; an incoming one adds nothing. Of two
/// abort's marks the later stands, and of one abort's the recovered one.
pub(super) fn merged_history(held: &str, incoming: &str) -> String {
    let incoming: Value = serde_json::from_str(incoming).unwrap_or_default();
    let theirs = incoming.get("notes").and_then(Value::as_array);
    let mut theirs: Vec<&Value> = theirs.into_iter().flatten().collect();
    theirs.retain(|note| note.is_object());
    let mut history = match serde_json::from_str(held) {
        Ok(Value::Object(history)) => history,
        _ if held.trim().is_empty() => serde_json::Map::new(),
        _ => serde_json::Map::from_iter([("previous".to_string(), json!(held))]),
    };
    let mut notes = match history.remove("notes") {
        Some(Value::Array(notes)) => notes,
        _ => Vec::new(),
    };
    let before = notes.clone();
    let mut answered: Vec<bool> = notes.iter().map(|n| theirs.contains(&n)).collect();
    theirs.retain(|note| !before.contains(note));
    for note in theirs {
        let like = (0..answered.len())
            .find(|&i| !answered[i] && (says(&notes[i], note) || says(note, &notes[i])));
        if let Some(i) = like {
            answered[i] = true;
            if says(note, &notes[i]) {
                notes[i] = note.clone();
            }
        } else if !notes.contains(note) {
            notes.push(note.clone());
        }
    }
    let mark = (incoming.get(ABORT_KEY)).filter(|mark| {
        history.get(ABORT_KEY).is_none_or(|held| {
            let (theirs, ours) = (aborted_at(mark), aborted_at(held));
            theirs > ours || (theirs == ours && held.get("recovered").is_none())
        })
    });
    let marked = mark.is_some_and(|mark| history.get(ABORT_KEY) != Some(mark));
    if let Some(mark) = mark {
        history.insert(ABORT_KEY.to_string(), mark.clone());
    }
    if notes == before && !marked {
        return held.to_string();
    }
    notes.sort_by_cached_key(|note| {
        let word = |key| note.get(key).and_then(Value::as_str).unwrap_or_default();
        format!("{} {}", word("when"), word("what"))
    });
    history.insert("notes".to_string(), Value::Array(notes));
    Value::Object(history).to_string()
}

/// Does `note` have every property of `other`? The reference's test of a
/// note already held. It is asked both ways, for a note whose user was taken
/// off in one of the two rows.
fn says(note: &Value, other: &Value) -> bool {
    other.as_object().is_some_and(|other| {
        other
            .iter()
            .all(|(key, value)| note.get(key) == Some(value))
    })
}

/// The transactions a request's `notify` names, by this store's ids; one
/// this sync has not mapped is left out. `None` where it names none at all.
pub(super) fn mapped_notify_ids(
    notify: &str,
    transactions: &HashMap<i64, i64>,
) -> Option<BTreeSet<i64>> {
    let notify: Value = serde_json::from_str(notify).ok()?;
    let ids = notify.get("transactionIds")?.as_array()?.iter();
    Some(
        ids.filter_map(|id| transactions.get(&id.as_i64()?).copied())
            .collect(),
    )
}

/// The transactions a held `notify` names.
pub(super) fn notify_ids(notify: &str) -> BTreeSet<i64> {
    let notify: Value = serde_json::from_str(notify).unwrap_or_default();
    let ids = notify.get("transactionIds").and_then(Value::as_array);
    ids.into_iter()
        .flatten()
        .filter_map(Value::as_i64)
        .collect()
}

/// `notify` naming the transactions `ids`, its other properties kept.
pub(super) fn notify_naming(notify: &str, ids: &BTreeSet<i64>) -> String {
    let mut object = match serde_json::from_str(notify) {
        Ok(Value::Object(object)) => object,
        _ => serde_json::Map::new(),
    };
    object.insert("transactionIds".to_string(), json!(ids));
    Value::Object(object).to_string()
}
