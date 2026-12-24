//! A signed transaction in a store of several users: what it may spend, and
//! its request, which another user's transaction may share.

use std::collections::HashSet;

use bsv_rs::transaction::{Beef, BeefTx, Transaction};
use chrono::Utc;
use sqlx::{Row, SqliteConnection};

use super::{
    another_spends, close_spent_coins, holds_several_users_on, is_past_the_post, request_need_on,
    waits_for_another_on, Beside, RequestNeed,
};
use crate::error::{Error, Result};
use crate::services::PostBeefResult;
use crate::storage::entities::TransactionStatus;
use crate::storage::sqlx::internalize_action::extract_input_outpoints;
use crate::storage::sqlx::process_action::{
    find_proven_tx_req_by_txid, named_txid_not_sent, proven_tx_req_status,
    update_transaction_status_by_txid, StoredPost, TransactionRecord,
};
use crate::storage::sqlx::{recovery_records, StorageSqlx};
use crate::storage::traits::{
    SendWithResult, StorageCreateTransactionInput, StorageProcessActionArgs,
    StorageProcessActionResults,
};
use crate::storage::BroadcastOutcome;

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

/// The request of the transaction `(txid, raw_tx)` that this write signs, the
/// action `found`'s, for the user and row `own`. The outputs have their
/// outpoint from here on: one another action of the caller's, signed first,
/// already spends is that action's. At the create door (`template`) the txid
/// is this write's own.
pub(in crate::storage::sqlx) async fn request_of_signed(
    conn: &mut SqliteConnection,
    own: (i64, i64),
    (txid, raw_tx): (&str, &[u8]),
    found: &TransactionRecord,
    status: &str,
    template: Option<&[StorageCreateTransactionInput]>,
) -> Result<()> {
    if template.is_none() {
        close_spent_coins(&mut *conn, own, txid).await?;
    }
    let beef = found.input_beef.as_deref();
    unite_with_request(conn, txid, raw_tx, beef, status, own.1).await
}

/// The proof request of a transaction this write signs. The users of a txid
/// share one request, so one that stands is united with: the ids it notifies
/// gain this row's, it holds the signed bytes, which are the txid's own (a
/// sync may have left it none), and its word, input BEEF and clock stay while
/// another row of the txid needs them ([`request_need_on`]), or once a
/// broadcaster took it; an input BEEF that does not carry the transaction's
/// ancestry ([`carries_ancestry`]) gives way to this one.
/// A word that asks nothing (`nosend`, or an ended one) gives way to a send,
/// and to a `noSend` only beside rows that are kept from sending too: beside
/// one that needs it asked it is sent.
async fn unite_with_request(
    conn: &mut SqliteConnection,
    txid: &str,
    raw_tx: &[u8],
    input_beef: Option<&[u8]>,
    status: &str,
    transaction_id: i64,
) -> Result<()> {
    let now = Utc::now();
    let existing: Option<(i64, String, String)> = sqlx::query_as(
        "SELECT proven_tx_req_id, status, notify FROM proven_tx_reqs WHERE txid = ?",
    )
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((id, word, notify)) = existing else {
        sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, status, raw_tx, input_beef, history, notify, created_at, updated_at) VALUES (?, ?, ?, ?, '{}', ?, ?, ?)",
        )
        .bind(txid).bind(status).bind(raw_tx).bind(input_beef)
        .bind(notify_with("{}", transaction_id)).bind(now).bind(now)
        .execute(&mut *conn).await?;
        return Ok(());
    };
    let notify = notify_with(&notify, transaction_id);
    let asks_nothing = matches!(
        word.as_str(),
        "nosend" | "invalid" | "doubleSpend" | "failed"
    );
    let need = request_need_on(&mut *conn, txid, Beside::Row(transaction_id)).await?;
    let stands = is_past_the_post(&word) || (need != RequestNeed::Nothing && !asks_nothing);
    let status = match need {
        RequestNeed::Asked if status == proven_tx_req_status::NOSEND => {
            proven_tx_req_status::UNSENT
        }
        _ => status,
    };
    if stands {
        let standing: Option<Vec<u8>> =
            sqlx::query_scalar("SELECT input_beef FROM proven_tx_reqs WHERE proven_tx_req_id = ?")
                .bind(id)
                .fetch_one(&mut *conn)
                .await?;
        let kept = match &standing {
            Some(standing) if carries_ancestry(standing, raw_tx) => Some(&standing[..]),
            _ => input_beef.or(standing.as_deref()),
        };
        sqlx::query(
            "UPDATE proven_tx_reqs SET notify = ?, raw_tx = ?, input_beef = ? WHERE proven_tx_req_id = ?",
        )
        .bind(&notify).bind(raw_tx).bind(kept).bind(id)
        .execute(&mut *conn).await?;
    } else {
        sqlx::query(
            "UPDATE proven_tx_reqs SET status = ?, raw_tx = ?, input_beef = ?, notify = ?, updated_at = ? WHERE proven_tx_req_id = ?",
        )
        .bind(status).bind(raw_tx).bind(input_beef).bind(&notify).bind(now).bind(id)
        .execute(&mut *conn).await?;
    }
    Ok(())
}

/// Does `beef` carry every ancestor of `raw_tx`, whole, down to proofs? One
/// that reads but is empty, of another transaction or short of an ancestor
/// does not: a post built on it is refused.
fn carries_ancestry(beef: &[u8], raw_tx: &[u8]) -> bool {
    let Ok(mut beef) = Beef::from_binary(beef) else {
        return false;
    };
    beef.merge_raw_tx(raw_tx.to_vec(), None).is_ok() && beef.verify_valid(false).valid
}

/// The send of each txid of a processed action's set, in call order: its
/// request and transaction rows moved toward the post and its
/// `sendWithResults` entry. On the
/// connection of `process_action_writes`, in its write. `own_beef` is the input BEEF of the action it
/// signs, with the ancestors `trimmed` from its post.
pub(in crate::storage::sqlx) async fn queue_sends(
    storage: &StorageSqlx,
    tx: &mut SqliteConnection,
    user_id: i64,
    args: &StorageProcessActionArgs,
    txids_to_broadcast: &[String],
    (own_beef, trimmed): (Option<&[u8]>, &[String]),
) -> Result<StorageProcessActionResults> {
    let mut send_with_results: Vec<SendWithResult> = Vec::new();
    // What the bundle the caller posts once this write commits carries.
    let mut posted: Vec<String> = Vec::new();
    let batch = if txids_to_broadcast.len() > 1 {
        Some(storage.rng.base64(16))
    } else {
        None
    };

    // The action this write signs is sent by its own rows; every other txid
    // (one `sendWith` names, or the txid of a re-send) is sent only when
    // the caller's own transaction row of it reads `nosend`. For any other
    // nothing is written, and the answer says what that row reads.
    let own = args.txid.as_deref().filter(|_| args.is_new_tx);
    for txid in txids_to_broadcast {
        if own != Some(txid.as_str()) {
            let word: Option<String> = sqlx::query_scalar(
                "SELECT status FROM transactions WHERE txid = ? AND user_id = ? \
                 ORDER BY transaction_id LIMIT 1",
            )
            .bind(txid)
            .bind(user_id)
            .fetch_optional(&mut *tx)
            .await?;
            if word.as_deref() != Some(TransactionStatus::NoSend.as_str()) {
                send_with_results.push(SendWithResult {
                    txid: txid.clone(),
                    status: named_txid_not_sent(word.as_deref()).to_string(),
                });
                continue;
            }
        }
        let req = find_proven_tx_req_by_txid(&mut *tx, txid).await?;

        if let Some((_, current_status)) = req {
            // A request already posted: where another user may have posted
            // it, this caller's rows follow it. The monitor completes them
            // beside a proof.
            let already_sent = match current_status.as_str() {
                "unproven" => true,
                word => is_past_the_post(word),
            };
            // The wallet posts the action it signs whatever its request
            // reads; a named transaction, only one this write moves.
            let is_own = own == Some(txid.as_str());
            if let (true, Some(batch)) = (is_own, &batch) {
                // The wallet posts beside its action what carries the
                // action's batch: this call's, never an earlier call's.
                sqlx::query("UPDATE proven_tx_reqs SET batch = ? WHERE txid = ?")
                    .bind(batch)
                    .bind(txid)
                    .execute(&mut *tx)
                    .await?;
            }
            if is_own && already_sent && !args.is_delayed {
                storage.own_posts.await_for(user_id, txid);
            }
            if !args.is_delayed && (is_own || !already_sent) {
                let own = if is_own {
                    (own_beef, trimmed)
                } else {
                    (None, &[][..])
                };
                posted.extend(posted_bundle_on(&mut *tx, txid, own).await?);
            }
            let word = if already_sent {
                TransactionStatus::Unproven
            } else {
                // `unsent`, not `unprocessed`, and the rows `sending`, not
                // `unproven`: the wallet's own post records its outcome
                // after it, and the send-waiting task retries one that never
                // does.
                queue_request(&mut *tx, txid, user_id, batch.as_deref()).await?;
                TransactionStatus::Sending
            };
            update_transaction_status_by_txid(&mut *tx, txid, user_id, word.as_str()).await?;
            send_with_results.push(SendWithResult {
                txid: txid.clone(),
                status: word.as_str().to_string(),
            });
        } else {
            send_with_results.push(SendWithResult {
                txid: txid.clone(),
                status: "failed".to_string(),
            });
        }
    }

    recovery_records::record_posted_on(&mut *tx, &posted).await?;

    Ok(StorageProcessActionResults {
        send_with_results: Some(send_with_results),
        not_delayed_results: None,
        log: None,
    })
}

/// The transactions the wallet's post carries whole for `txid`
/// (`wallet::send_set`): itself and its request's input BEEF, which the
/// assembly pruned to its ancestors; past an ancestor of `trimmed` the post
/// carries nothing. None where the request holds no BEEF: the wallet does
/// not post it. The action this write signs is posted with its own BEEF
/// (`own`), read too where its request, made for another action of the
/// txid, holds another.
async fn posted_bundle_on(
    conn: &mut SqliteConnection,
    txid: &str,
    (own, trimmed): (Option<&[u8]>, &[String]),
) -> Result<Vec<String>> {
    let stored: Option<(Vec<u8>, Option<Vec<u8>>)> =
        sqlx::query_as("SELECT raw_tx, input_beef FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(conn)
            .await?;
    let Some((raw_tx, stored)) = stored else {
        return Ok(Vec::new());
    };
    let other = own.filter(|own| stored.as_deref() != Some(*own));
    let mut carried = Vec::new();
    for input_beef in stored.as_deref().into_iter().chain(other) {
        let Ok(mut beef) = Beef::from_binary(input_beef) else {
            continue;
        };
        if beef.merge_raw_tx(raw_tx.clone(), None).is_err() {
            continue;
        }
        if !trimmed.is_empty() {
            crate::txid_text::BeefText::make_txids_only(&mut beef, trimmed);
            crate::wallet::keep_ancestor_closure(&mut beef, &[txid.to_string()]);
        }
        carried.extend(recovery_records::carried_whole(&beef));
    }
    Ok(carried)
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

/// NAMED: in a store of one user too. The signed transaction spends the inputs
/// its action recorded when it was made: those of the `template` in the create
/// step's own write; else every coin the store holds for the action, and beside
/// them outputs of the transactions its input BEEF carries. One that is a coin of the caller's
/// is the action's only while it is free, and becomes it in this write
/// ([`take_free_coin`]); any other spend is refused, nothing written. This
/// differs from the reference.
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

/// The caller's `nosend` rows named here whose request was already posted,
/// for another user's row of the txid, follow
/// it: `unproven`. A set with a `failed` member sends nothing and moves
/// nothing.
pub(in crate::storage::sqlx) async fn follow_sent_requests(
    storage: &StorageSqlx,
    user_id: i64,
    posts: &[StoredPost],
) -> Result<()> {
    let ends = |post: &StoredPost| post.status == "failed";
    if posts.iter().any(ends) || !super::several_users(storage).await? {
        return Ok(());
    }
    for post in posts.iter().filter(|p| p.status == "unproven") {
        sqlx::query("UPDATE transactions SET status = 'unproven', updated_at = ?1 WHERE transaction_id = ?2 AND user_id = ?3 AND status = 'nosend' AND EXISTS (SELECT 1 FROM users WHERE user_id <> ?3)")
            .bind(Utc::now()).bind(post.transaction_id).bind(user_id)
            .execute(&mut *storage.writer_conn().await?).await?;
    }
    Ok(())
}

/// Does the transaction of a user other than `user_id` need `txid`'s request?
async fn another_needs_request(storage: &StorageSqlx, user_id: i64, txid: &str) -> Result<bool> {
    let mut conn = storage.pool().acquire().await?;
    if !holds_several_users_on(&mut conn).await? {
        return Ok(false);
    }
    let need = request_need_on(&mut conn, txid, Beside::User(user_id)).await?;
    Ok(need != RequestNeed::Nothing)
}

/// Whether a success of `user_id`'s post is asked about: one that names no
/// taker (a host's bare word), where another user's transaction needs the
/// request, which then waits for a take with a name.
pub(in crate::storage::sqlx) async fn asks_for_another(
    storage: &StorageSqlx,
    user_id: i64,
    txid: &str,
    outcome: &BroadcastOutcome,
    words: &[PostBeefResult],
) -> Result<bool> {
    let bare = words.is_empty() && outcome.is_success();
    Ok(bare && another_needs_request(storage, user_id, txid).await?)
}
