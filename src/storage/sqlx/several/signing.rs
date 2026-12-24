//! A signed transaction in a store of several users: what it may spend, and
//! its request, which another user's transaction may share.

use std::collections::HashSet;

use bsv_rs::transaction::{Beef, BeefTx, Transaction};
use chrono::Utc;
use sqlx::{Row, SqliteConnection};

use super::{another_spends, request_need_on, waits_for_another_on, Beside, RequestNeed};
use crate::error::{Error, Result};
use crate::storage::sqlx::internalize_action::extract_input_outpoints;
use crate::storage::sqlx::process_action::{StoredPost, TransactionRecord};
use crate::storage::sqlx::StorageSqlx;
use crate::storage::traits::StorageCreateTransactionInput;

/// A request's `notify` with `transaction_id` among its `transactionIds`,
/// everything else in it kept. A text that is no object holds nothing.
pub(in crate::storage::sqlx) fn notify_with(notify: &str, transaction_id: i64) -> String {
    let mut notify: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(notify).unwrap_or_default();
    let ids = notify
        .entry("transactionIds")
        .or_insert_with(|| serde_json::json!([]));
    match ids {
        serde_json::Value::Array(ids) if ids.contains(&transaction_id.into()) => {}
        serde_json::Value::Array(ids) => ids.push(transaction_id.into()),
        other => *other = serde_json::json!([transaction_id]),
    }
    serde_json::Value::Object(notify).to_string()
}

/// `txid`'s request queued for the post, `unsent`. One already on its way
/// that another user's transaction needs is left to that send.
pub(in crate::storage::sqlx) async fn queue_request(
    conn: &mut SqliteConnection,
    txid: &str,
    user_id: i64,
    batch: Option<&str>,
) -> Result<()> {
    if waits_for_another_on(&mut *conn, txid, user_id).await? {
        return Ok(());
    }
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'unsent', batch = COALESCE(?, batch), \
         attempts = attempts + 1, updated_at = ? WHERE txid = ?",
    )
    .bind(batch)
    .bind(Utc::now())
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The caller's coin at an outpoint an action names or holds.
struct CallersCoin {
    output_id: i64,
    txid: String,
    vout: u32,
    satoshis: i64,
    change: bool,
    free: bool,
    held: bool,
}

/// The caller's coins that the signed transaction `spends` or that `action`
/// holds (`spent_by`), in one read keyed by txid: no index leads to a
/// spender's coins. Every coin an action holds is an output of a transaction
/// its input BEEF carries (`sources`, that BEEF's txids; `createAction`
/// stores it whole), so the read grows with the action, not with the store.
/// With no BEEF that reads, the store's outputs are walked for them.
async fn coins_of_action(
    conn: &mut SqliteConnection,
    action: &TransactionRecord,
    spends: &[(String, u32)],
    sources: &HashSet<String>,
) -> Result<Vec<CallersCoin>> {
    let walked: Vec<String> = if sources.is_empty() {
        sqlx::query_scalar(
            "SELECT t.txid FROM outputs o JOIN transactions t ON t.transaction_id = o.transaction_id \
             WHERE o.spent_by = ? AND t.txid IS NOT NULL",
        )
        .bind(action.transaction_id)
        .fetch_all(&mut *conn)
        .await?
    } else {
        Vec::new()
    };
    let named = spends.iter().map(|(txid, _)| txid);
    let txids: HashSet<&String> = named.chain(sources).chain(&walked).collect();
    let rows = sqlx::query(
        "SELECT o.output_id, COALESCE(NULLIF(o.txid, ''), t.txid) AS txid, o.vout, \
                o.satoshis, o.change, \
                o.spendable = 1 AND o.spent_by IS NULL AS free, o.spent_by IS ?2 AS held \
         FROM json_each(?1) j CROSS JOIN transactions t ON t.txid = j.value \
         CROSS JOIN outputs o ON o.transaction_id = t.transaction_id \
         WHERE t.user_id = ?3 AND o.user_id = ?3",
    )
    .bind(serde_json::to_string(&txids)?)
    .bind(action.transaction_id)
    .bind(action.user_id)
    .fetch_all(&mut *conn)
    .await?;
    let spends: HashSet<(&str, u32)> = spends.iter().map(|(t, v)| (t.as_str(), *v)).collect();
    let named = |coin: &CallersCoin| spends.contains(&(coin.txid.as_str(), coin.vout));
    let coins = rows.iter().map(|row| CallersCoin {
        output_id: row.get("output_id"),
        txid: row.get("txid"),
        vout: row.get("vout"),
        satoshis: row.get("satoshis"),
        change: row.get("change"),
        free: row.get("free"),
        held: row.get("held"),
    });
    Ok(coins.filter(|coin| coin.held || named(coin)).collect())
}

/// The signed transaction spends the inputs its action recorded when it was
/// made: those of the `template` in the create step's own write; else every
/// coin the store holds for the action, and beside them outputs of the
/// transactions its input BEEF carries. One that is a coin of the caller's
/// is the action's only while it is free, and becomes it in this write
/// ([`take_free_coin`]); any other spend is refused, nothing written. The
/// references check no input here (ts-stack 4d0ea63c8 `processAction.ts`
/// carries a TODO).
pub(in crate::storage::sqlx) async fn take_recorded_inputs(
    conn: &mut SqliteConnection,
    action: &TransactionRecord,
    raw_tx: &[u8],
    template: Option<&[StorageCreateTransactionInput]>,
) -> Result<()> {
    let spends = {
        let tx = Transaction::from_binary(raw_tx)?;
        extract_input_outpoints(&tx)
    };
    let mut sources = HashSet::new();
    let mut coins = Vec::new();
    let mut held: HashSet<(String, u32)> = match template {
        Some(inputs) => inputs
            .iter()
            .map(|input| (input.source_txid.clone(), input.source_vout))
            .collect(),
        None => {
            let beef = action.input_beef.as_deref().map(Beef::from_binary);
            if let Some(Ok(beef)) = beef {
                sources.extend(beef.txs().iter().map(BeefTx::id));
            }
            coins = coins_of_action(&mut *conn, action, &spends, &sources).await?;
            let held = coins.iter().filter(|coin| coin.held);
            held.map(|coin| (coin.txid.clone(), coin.vout)).collect()
        }
    };
    let mut others = Vec::new();
    for spend in spends {
        if !held.remove(&spend) {
            others.push(spend);
        }
    }
    if let Some((txid, vout)) = held.into_iter().next() {
        return Err(Error::TransactionRefused(format!(
            "The rawTx parameter must be the transaction of its action: it does not spend {txid}.{vout}, which the action holds"
        )));
    }
    if let (Some(_), Some((txid, vout))) = (template, others.first()) {
        return Err(not_its_actions(txid, *vout));
    }
    for (txid, vout) in &others {
        // None of them: an outside input.
        let own = coins.iter().filter(|c| c.txid == *txid && c.vout == *vout);
        let own: Vec<_> = own.collect();
        if !sources.contains(txid) || !take_free_coin(&mut *conn, action, &own).await? {
            return Err(not_its_actions(txid, *vout));
        }
    }
    Ok(())
}

/// The caller's coin that `action` spends and did not reserve, its `rows`
/// all of one outpoint, made the action's: closed with the action its
/// spender, whatever its own transaction reads, as `createAction` takes an
/// input it names. The action's amount is change made less change spent, so
/// a coin that is change takes its value out of it and any other leaves it:
/// the amount `createAction` records for the same inputs. `false`, nothing
/// written, for one that is not free: not spendable, or spent by a
/// transaction of the caller's, on record or by the bytes of a pending one.
async fn take_free_coin(
    conn: &mut SqliteConnection,
    action: &TransactionRecord,
    rows: &[&CallersCoin],
) -> Result<bool> {
    let Some(coin) = rows.first() else {
        return Ok(true);
    };
    let outpoint = (coin.txid.clone(), coin.vout);
    let spender = (action.user_id, action.transaction_id);
    if rows.iter().any(|coin| !coin.free) || another_spends(&mut *conn, spender, &outpoint).await? {
        return Ok(false);
    }
    let now = Utc::now();
    for coin in rows {
        sqlx::query(
            "UPDATE outputs SET spendable = 0, spent_by = ?, updated_at = ? WHERE output_id = ?",
        )
        .bind(action.transaction_id)
        .bind(now)
        .bind(coin.output_id)
        .execute(&mut *conn)
        .await?;
        if !coin.change {
            continue;
        }
        sqlx::query(
            "UPDATE transactions SET satoshis = satoshis - ?, updated_at = ? WHERE transaction_id = ?",
        )
        .bind(coin.satoshis)
        .bind(now)
        .bind(action.transaction_id)
        .execute(&mut *conn)
        .await?;
    }
    Ok(true)
}

pub(in crate::storage::sqlx) fn not_its_actions(txid: &str, vout: u32) -> Error {
    Error::TransactionRefused(format!(
        "The rawTx parameter must be the transaction of its action: it spends {txid}.{vout}, which the action does not"
    ))
}

/// The caller's `nosend` rows named here whose request was already posted
/// (for another user's row of the txid, so in no store of one user) follow
/// it: `unproven`. A set with a `failed` member sends nothing and moves
/// nothing.
pub(in crate::storage::sqlx) async fn follow_sent_requests(
    storage: &StorageSqlx,
    user_id: i64,
    posts: &[StoredPost],
) -> Result<()> {
    if posts.iter().any(|post| post.status == "failed") {
        return Ok(());
    }
    for post in posts.iter().filter(|p| p.kept && p.status == "unproven") {
        sqlx::query("UPDATE transactions SET status = 'unproven', updated_at = ?1 WHERE transaction_id = ?2 AND user_id = ?3 AND status = 'nosend' AND EXISTS (SELECT 1 FROM users WHERE user_id <> ?3)")
            .bind(Utc::now()).bind(post.transaction_id).bind(user_id)
            .execute(&mut *storage.writer_conn().await?).await?;
    }
    Ok(())
}

/// Does the transaction of a user other than `user_id` need `txid`'s request?
pub(in crate::storage::sqlx) async fn another_needs_request(
    storage: &StorageSqlx,
    user_id: i64,
    txid: &str,
) -> Result<bool> {
    let mut conn = storage.pool().acquire().await?;
    let need = request_need_on(&mut conn, txid, Beside::User(user_id)).await?;
    Ok(need != RequestNeed::Nothing)
}
