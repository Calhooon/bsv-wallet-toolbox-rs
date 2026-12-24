//! What a user is told of a request that users share.

use crate::Result;

/// A request's `notify` with the ids of `held` (a JSON array) alone, any
/// other key kept; `{}` where nothing is left or it does not read.
pub(in crate::storage::sqlx) fn notify_of(notify: &str, held: &str) -> Result<String> {
    let held: Vec<i64> = serde_json::from_str(held)?;
    let mut stored: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(notify).unwrap_or_default();
    if let Some(ids) = stored.remove("transactionIds") {
        let ids = ids.as_array().into_iter().flatten();
        let own: Vec<i64> = ids
            .filter_map(serde_json::Value::as_i64)
            .filter(|id| held.contains(id))
            .collect();
        if !own.is_empty() {
            stored.insert("transactionIds".into(), own.into());
        }
    }
    Ok(serde_json::Value::Object(stored).to_string())
}
