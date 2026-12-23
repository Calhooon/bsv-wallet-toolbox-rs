//! The merge of a synced request's `history` and `notify` (the reference's
//! `EntityProvenTxReq`: `mergeHistory`, `mergeNotifyTransactionIds`,
//! `mapNotifyTransactionIds`). Both are JSON text that names rows of the
//! sender's store by the sender's numbers; here they name this store's.

use std::collections::{BTreeSet, HashMap};

use serde_json::{json, Value};

/// `held` with the notes of `incoming` it does
/// not have, in the reference's order, `when` then `what`. A history that is
/// not `{"notes": [...]}` adds nothing, and one held is left as it is.
pub(super) fn merged_history(held: &str, incoming: &str) -> String {
    let merge = || {
        let mut value: Value = serde_json::from_str(held).ok()?;
        let theirs: Value = serde_json::from_str(incoming).ok()?;
        let notes = value
            .as_object_mut()?
            .entry("notes")
            .or_insert_with(|| json!([]))
            .as_array_mut()?;
        let before = notes.len();
        for note in theirs.get("notes")?.as_array()? {
            if note.is_object() && !notes.iter().any(|n| says(n, note) || says(note, n)) {
                notes.push(note.clone());
            }
        }
        if notes.len() == before {
            return None;
        }
        notes.sort_by_cached_key(|note| {
            let word = |key| note.get(key).and_then(Value::as_str).unwrap_or_default();
            format!("{} {}", word("when"), word("what"))
        });
        Some(value.to_string())
    };
    merge().unwrap_or_else(|| held.to_string())
}

/// Does `note` have every property of `other`? The reference's test of a
/// note already held. It is asked both ways: a note that says less adds nothing.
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
