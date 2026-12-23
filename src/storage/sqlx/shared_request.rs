//! THE REQUEST THE USERS OF ONE TXID SHARE (#915).
//!
//! A store holds one proof request a txid, whichever of its users'
//! transactions name it. Where those are of more than one user, what one of
//! them brought (a sync chunk's copy of the request, a word on that user's
//! own transaction) is that user's word and no evidence, so the request is
//! written from what the store can vouch for itself, and from nothing else
//! ([`settle_shared_request_on`]). Read in this order, for whatever word the
//! request reads and whatever word a chunk carries:
//!
//! | What the store holds | The request reads |
//! |---|---|
//! | a proof of the transaction it checked | `completed`, linked to it |
//! | a request ended, and checked evidence against the transaction | the word it has |
//! | a broadcaster's take on record | `unmined` |
//! | a transaction that reads `unproven` or `completed`, and no bytes that hash to the txid | `unmined`, its cause noted: nothing can be sent, a proof can be asked for |
//! | a transaction neither `failed` nor kept from sending | `unsent`: the monitor sends it, and asks for its proof once it has |
//! | only ones kept from sending (`nosend`, `nonfinal`, `unsigned`), beside `failed` ones or not | `nosend` |
//! | only `failed` ones | `unfail` when a user joins (a provider is asked once more), else as the unfail task left it |
//!
//! Nothing here depends on which user came first. Its bytes hash to the txid,
//! `notify` names every transaction of the txid, its attempts start again when
//! a second user joins or its word moves, and its dates are never later than the
//! write that reads them.
//!
//! No row of `transactions` is written here: each is its user's.

use bsv_rs::transaction::{Beef, BeefTx};
use chrono::{DateTime, Utc};
use sqlx::{Row, SqliteConnection};

use super::competitor_proof::WordAsk;
use super::held_receipts::{was_taken, CHECKED_PROOF_JOIN};
use super::storage_sqlx::hashing_copy_on;
use super::unmined_cause::UnminedCause;
use super::word_scope::{word_evidence_on, WordEvidence};
use crate::txid_text::BeefText;
use crate::Result;

/// Do transactions of more than one user name `txid`?
pub(crate) async fn is_shared_on(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT COUNT(DISTINCT user_id) > 1 FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_one(&mut *conn)
            .await?,
    )
}

/// The id of `txid`'s proof row, where this store checked it.
pub(crate) async fn checked_proof_id_on(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<Option<i64>> {
    let sql = format!("SELECT p.proven_tx_id FROM {CHECKED_PROOF_JOIN} WHERE p.txid = ? LIMIT 1");
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(txid)
        .fetch_optional(&mut *conn)
        .await?)
}

/// The transactions of a txid, every user's.
struct Rows {
    /// Each one's id and its user.
    of: Vec<(i64, i64)>,
    /// The word past the post one reads, `unproven` or `completed`.
    past: Option<String>,
    /// One needs the request asked.
    asked: bool,
    /// One is kept from sending.
    kept: bool,
}

async fn rows_on(conn: &mut SqliteConnection, txid: &str) -> Result<Rows> {
    let read: Vec<(i64, i64, String)> = sqlx::query_as(
        "SELECT transaction_id, user_id, status FROM transactions WHERE txid = ? ORDER BY transaction_id",
    )
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?;
    let any = |words: &[&str]| {
        read.iter()
            .any(|(_, _, word)| words.contains(&word.as_str()))
    };
    let kept = ["nosend", "nonfinal", "unsigned"];
    let past = read.iter().map(|(_, _, word)| word);
    let past = past.filter(|word| matches!(word.as_str(), "unproven" | "completed"));
    Ok(Rows {
        past: past.min().cloned(),
        asked: read
            .iter()
            .any(|(_, _, word)| word != "failed" && !kept.contains(&word.as_str())),
        kept: any(&kept),
        of: read.into_iter().map(|(id, user, _)| (id, user)).collect(),
    })
}

/// The request as it stands.
struct Held {
    status: String,
    attempts: i64,
    notify: String,
    raw_tx: Vec<u8>,
    input_beef: Option<Vec<u8>>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

/// THE ONE FUNCTION of the word (the table above): the word and the proof it
/// links.
async fn word_on(
    conn: &mut SqliteConnection,
    txid: &str,
    rows: &Rows,
    held: &str,
    joins: bool,
    sendable: bool,
) -> Result<(String, Option<i64>)> {
    if let Some(proof) = checked_proof_id_on(&mut *conn, txid).await? {
        return Ok(("completed".into(), Some(proof)));
    }
    let taken = was_taken(&mut *conn, txid).await?;
    if !taken && matches!(held, "invalid" | "doubleSpend") {
        let evidence = word_evidence_on(&mut *conn, txid, &WordAsk::default()).await?;
        if evidence == Some(WordEvidence::Checked) {
            return Ok((held.into(), None));
        }
    }
    let word = match held {
        _ if taken || (!sendable && rows.past.is_some()) => "unmined",
        _ if rows.asked => "unsent",
        _ if rows.kept => "nosend",
        "invalid" | "doubleSpend" | "failed" if !joins => held,
        _ => "unfail",
    };
    Ok((word.into(), None))
}

/// The transaction ids a request's `notify` names.
fn ids_of(notify: &str) -> Vec<i64> {
    let notify: serde_json::Value = serde_json::from_str(notify).unwrap_or_default();
    let ids = notify["transactionIds"].as_array().into_iter().flatten();
    ids.filter_map(serde_json::Value::as_i64).collect()
}

/// Is `beef` one `raw_tx` can be sent with: does it read, and carry the bytes
/// of each transaction `raw_tx` spends from?
pub(crate) fn carries_inputs(beef: &[u8], raw_tx: &[u8]) -> bool {
    let Ok(inputs) = super::create_action::parse_input_txids(raw_tx) else {
        return false;
    };
    let Ok(beef) = Beef::from_binary(beef) else {
        return false;
    };
    let carried = |txid: &String| beef.find_txid_text(txid).and_then(BeefTx::raw_tx).is_some();
    inputs.iter().all(carried)
}

/// The input BEEFs the transactions of `txid` hold.
pub(crate) async fn input_beefs_on(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<Vec<Vec<u8>>> {
    Ok(sqlx::query_scalar(
        "SELECT input_beef FROM transactions WHERE txid = ? AND input_beef IS NOT NULL \
         ORDER BY transaction_id",
    )
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?)
}

/// The request of `txid`, which transactions of more than one user name,
/// written from what the store can vouch for (the module's table); made where
/// there is none and a transaction needs it asked. `input_beef` is the one
/// the caller holds, taken where the request's own carries no source of the
/// transaction. The caller has asked [`is_shared_on`]. Whether its word moved.
pub(crate) async fn settle_shared_request_on(
    conn: &mut SqliteConnection,
    txid: &str,
    input_beef: Option<&[u8]>,
    now: DateTime<Utc>,
) -> Result<bool> {
    let rows = rows_on(&mut *conn, txid).await?;
    let copy = hashing_copy_on(&mut *conn, txid, None).await?;
    let held = read_or_made_on(
        &mut *conn,
        txid,
        &rows,
        copy.as_ref().map(|c| &c.raw_tx),
        now,
    );
    let Some(held) = held.await? else {
        return Ok(false);
    };
    let named = ids_of(&held.notify);
    let (old, new): (Vec<_>, Vec<_>) = rows.of.iter().partition(|(id, _)| named.contains(id));
    let joins = !new.is_empty();
    // Until now one user's alone: its count of attempts may be a chunk's.
    let was_one_users = joins && old.iter().all(|(_, user)| *user == old[0].1);
    let mut ids: Vec<i64> = named;
    ids.retain(|id| old.iter().any(|(held, _)| held == id));
    ids.extend(new.iter().map(|(id, _)| id));
    let (word, proof) =
        word_on(&mut *conn, txid, &rows, &held.status, joins, copy.is_some()).await?;
    // `sending` and `unsent` are one: a request the monitor sends.
    let waits = |word: &str| matches!(word, "sending" | "unsent");
    let moves = word != held.status && !(waits(&word) && waits(&held.status));
    let raw_tx = copy.map_or(held.raw_tx, |copy| copy.raw_tx);
    let held_carries = |beef: &Vec<u8>| carries_inputs(beef, &raw_tx);
    let beef = if held.input_beef.as_ref().is_some_and(held_carries) {
        held.input_beef
    } else {
        let mut others: Vec<Vec<u8>> = input_beef.map(<[u8]>::to_vec).into_iter().collect();
        others.extend(input_beefs_on(&mut *conn, txid).await?);
        let carries = others.into_iter().find(held_carries);
        carries.or(held.input_beef)
    };
    let mut notify: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(&held.notify).unwrap_or_default();
    notify.insert("transactionIds".into(), ids.into());
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = ?, proven_tx_id = ?, attempts = ?, notify = ?, \
           raw_tx = ?, input_beef = ?, created_at = ?, updated_at = ? WHERE txid = ?",
    )
    .bind(&word)
    .bind(proof)
    .bind(if was_one_users || moves {
        0
    } else {
        held.attempts
    })
    .bind(serde_json::Value::Object(notify).to_string())
    .bind(raw_tx)
    .bind(beef)
    .bind(held.created_at.min(now))
    .bind(if moves { now } else { held.updated_at.min(now) })
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    if moves && word == "unmined" {
        let cause = match rows.past {
            Some(word) if !was_taken(&mut *conn, txid).await? => UnminedCause::RowRead(word),
            _ => UnminedCause::TakeOnRecord,
        };
        let note = cause.note(now);
        super::abort_recovery::note_request_on(conn, txid, note).await?;
    }
    Ok(moves)
}

/// The request of `txid`; one made with `raw_tx` where the store holds none
/// and a transaction of it needs one.
async fn read_or_made_on(
    conn: &mut SqliteConnection,
    txid: &str,
    rows: &Rows,
    raw_tx: Option<&Vec<u8>>,
    now: DateTime<Utc>,
) -> Result<Option<Held>> {
    let held = held_on(&mut *conn, txid).await?;
    if let Some(raw_tx) = raw_tx.filter(|_| held.is_none() && rows.asked) {
        make_request_on(&mut *conn, txid, raw_tx, None, now).await?;
        return held_on(conn, txid).await;
    }
    Ok(held)
}

/// The request of `txid` as it stands.
async fn held_on(conn: &mut SqliteConnection, txid: &str) -> Result<Option<Held>> {
    let read = sqlx::query(
        "SELECT status, attempts, notify, raw_tx, input_beef, created_at, updated_at \
         FROM proven_tx_reqs WHERE txid = ?",
    )
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = read else {
        return Ok(None);
    };
    Ok(Some(Held {
        status: row.try_get("status")?,
        attempts: row.try_get("attempts")?,
        notify: row.try_get("notify")?,
        raw_tx: row.try_get("raw_tx")?,
        input_beef: row.try_get("input_beef")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    }))
}

/// A request that says nothing yet, for [`settle_shared_request_on`] to write.
pub(crate) async fn make_request_on(
    conn: &mut SqliteConnection,
    txid: &str,
    raw_tx: &[u8],
    input_beef: Option<&[u8]>,
    now: DateTime<Utc>,
) -> Result<i64> {
    Ok(sqlx::query(
        "INSERT INTO proven_tx_reqs \
           (txid, status, attempts, history, notify, notified, raw_tx, input_beef, created_at, updated_at) \
         VALUES (?, 'nosend', 0, '{}', '{}', 0, ?, ?, ?, ?)",
    )
    .bind(txid)
    .bind(raw_tx)
    .bind(input_beef)
    .bind(now)
    .bind(now)
    .execute(&mut *conn)
    .await?
    .last_insert_rowid())
}
