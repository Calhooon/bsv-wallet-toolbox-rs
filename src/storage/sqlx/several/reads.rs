//! What a user is told of a request that users share: the user's own.

use std::collections::{HashMap, HashSet};

use sqlx::SqliteConnection;

use super::holds_several_users_on;
use crate::storage::entities::TableProvenTxReq;
use crate::storage::sqlx::StorageSqlx;
use crate::storage::traits::FindProvenTxReqsArgs;
use crate::Result;

/// A request's `notify` with the ids of `held` alone, any other key kept; `{}`
/// where nothing is left or it does not read.
fn notify_of(notify: &str, held: &[i64]) -> String {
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
    serde_json::Value::Object(stored).to_string()
}

/// The transactions `user_id` holds of `txids`, by txid in lower case. A user
/// holds a txid in whichever case the user's row has it.
async fn held_of(
    conn: &mut SqliteConnection,
    user_id: i64,
    txids: impl Iterator<Item = &str>,
) -> Result<HashMap<String, Vec<i64>>> {
    let asked: HashSet<String> = txids
        .flat_map(|txid| [txid.to_string(), txid.to_ascii_uppercase()])
        .collect();
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT t.txid, t.transaction_id FROM json_each(?1) j \
         CROSS JOIN transactions t ON t.txid = j.value WHERE t.user_id = ?2",
    )
    .bind(serde_json::to_string(&asked)?)
    .bind(user_id)
    .fetch_all(conn)
    .await?;
    let mut held: HashMap<String, Vec<i64>> = HashMap::new();
    for (txid, id) in rows {
        held.entry(txid.to_ascii_lowercase()).or_default().push(id);
    }
    Ok(held)
}

/// `reqs`, each `notify` naming `user_id`'s transactions alone.
pub(in crate::storage::sqlx) async fn with_own_ids(
    storage: &StorageSqlx,
    user_id: i64,
    mut reqs: Vec<TableProvenTxReq>,
) -> Result<Vec<TableProvenTxReq>> {
    let mut conn = storage.pool().acquire().await?;
    if !holds_several_users_on(&mut conn).await? {
        return Ok(reqs);
    }
    let txids = reqs.iter().map(|req| req.txid.as_str());
    let held = held_of(&mut conn, user_id, txids).await?;
    for req in &mut reqs {
        let own = held.get(&req.txid.to_ascii_lowercase());
        req.notify = notify_of(&req.notify, own.map_or(&[], Vec::as_slice));
    }
    Ok(reqs)
}

/// The proof requests `args` asks for of the transactions `user_id` holds,
/// whatever their status, each `notify` naming that user's transactions alone.
pub(in crate::storage::sqlx) async fn proven_tx_reqs_of(
    storage: &StorageSqlx,
    user_id: i64,
    args: &FindProvenTxReqsArgs,
) -> Result<Vec<TableProvenTxReq>> {
    let own = format!(
        " AND EXISTS (SELECT 1 FROM transactions t WHERE t.user_id = {user_id} \
         AND t.txid IN (proven_tx_reqs.txid, upper(proven_tx_reqs.txid)))"
    );
    let reqs = storage.read_proven_tx_reqs(args, &own).await?;
    with_own_ids(storage, user_id, reqs).await
}

/// The requests of `reqs`, each `(id, txid, status)`, that the review of
/// `user_id` counts: those of a txid the user has a transaction of. In a store
/// of one user, all.
pub(in crate::storage::sqlx) async fn requests_of(
    storage: &StorageSqlx,
    user_id: i64,
    mut reqs: Vec<(i64, String, String)>,
) -> Result<Vec<(i64, String, String)>> {
    let mut conn = storage.pool().acquire().await?;
    if holds_several_users_on(&mut conn).await? {
        let txids = reqs.iter().map(|(_, txid, _)| txid.as_str());
        let held = held_of(&mut conn, user_id, txids).await?;
        reqs.retain(|(_, txid, _)| held.contains_key(&txid.to_ascii_lowercase()));
    }
    Ok(reqs)
}
