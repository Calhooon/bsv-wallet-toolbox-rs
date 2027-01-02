//! THE READS OF WHERE A RECEIVED PAYMENT STANDS, for a host: one by its txid,
//! and every one that stands. Which action may spend its coin, and why not, is
//! `received_rule.rs`' answer, asked in the same statement. The change the
//! store withholds (`contested_change.rs`) is read ahead of it, as a listing
//! has it. Beside each payment is the wallet's own change that waits for it, by
//! the walk the rule itself makes. They read only. Of one that ended,
//! `end_record.rs`' record says why: a further statement, made for no other.
//!
//! The bound values are written `+?`: SQLite plans `= ?` by the value bound
//! and compiles the statement again at every call, which here costs more than
//! the read.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use sqlx::sqlite::{SqliteConnection, SqliteRow};

use super::beaten::beaten_condition;
use super::contested_change::{leaving_out, withheld_of, Makers, ANY_RECORD};
use super::held_receipts::{checked_proof_condition, node_condition, take_of, RECEIVED_TAKE_KEY};
use super::received_rule::{
    keeps_change_waiting, own_change_built_on_received, spend_columns, spends_of, waits_on,
};
use super::recovery_reads::{end_of, EndRecord};
use super::sent_standing::shown_cause;
use super::storage_sqlx::{listed_coin, Withheld};
use super::stored_rows::{fits, get, Unreadable};
use crate::storage::{
    ReceivedEnd, ReceivedPayment, ReceivedStanding, ReceivedState, ReceivedTake, ReceivedWait,
    ReceivedWord, WaitingChange,
};
use crate::Result;
use bsv_rs::transaction::Txid;

/// What [`standing_of`] reads of a received row `t`; `withheld` are the
/// transactions the store holds back.
fn columns(withheld: &Makers) -> String {
    format!(
        "t.transaction_id, t.status, {} AS proven, {} AS node, \
         EXISTS (SELECT 1 FROM broadcast_seen \
                 WHERE txid = t.txid AND status = 'accepted') AS accepted, \
         {} AS beaten, {} AS withheld, \
         (SELECT value FROM monitor_state WHERE key = '{RECEIVED_TAKE_KEY}') AS least, {}",
        checked_proof_condition("t.txid"),
        node_condition("t.txid"),
        beaten_condition("t.txid"),
        withheld_of(withheld),
        spend_columns()
    )
}

/// The state a received row's status is.
fn state_of(row: &SqliteRow) -> Result<ReceivedState> {
    Ok(match get::<&str>(row, "status")? {
        "failed" => ReceivedState::Ended,
        "unproven" | "completed" => ReceivedState::Taken,
        _ => ReceivedState::Held,
    })
}

/// Whether the received row `transaction_id` is taken, but for what the store
/// withholds: what [`standing_on`] reads of it, and no more; and whether the
/// store may withhold anything at all, asked with it since every receive asks.
pub(super) async fn is_taken_on(
    conn: &mut SqliteConnection,
    transaction_id: i64,
) -> Result<(bool, bool)> {
    let sql = format!(
        "SELECT status, {ANY_RECORD} AS recorded FROM transactions WHERE transaction_id = +?"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(transaction_id)
        .fetch_one(&mut *conn)
        .await?;
    let taken = state_of(&row)? == ReceivedState::Taken;
    Ok((taken, get(&row, "recorded")?))
}

fn standing_of(row: &SqliteRow) -> Result<ReceivedStanding> {
    let least = take_of(get(row, "least")?);
    let beaten: bool = get(row, "beaten")?;
    let word = match (
        get(row, "proven")?,
        get(row, "node")?,
        get(row, "accepted")?,
    ) {
        (true, _, _) => ReceivedWord::CheckedProof,
        (_, true, _) => ReceivedWord::Node,
        (_, _, true) => ReceivedWord::Broadcaster,
        _ => ReceivedWord::NoBroadcaster,
    };
    let (plain, named) = spends_of(row, least, word)?;
    let state = match state_of(row)? {
        // Another that spends a coin of it is offered in its place.
        ReceivedState::Taken if get(row, "withheld")? => ReceivedState::Held,
        state => state,
    };
    Ok(ReceivedStanding {
        state,
        word,
        taken_on: if beaten {
            ReceivedTake::CheckedProof
        } else {
            least
        },
        plain,
        named,
        sending: get::<&str>(row, "status")? == "sending",
        end: None,
    })
}

/// How it ended, as a host reads it.
fn end_shown(end: &EndRecord) -> ReceivedEnd {
    let txid = |text: &String| Txid::from_hex(text).ok();
    let rival = end.rival.as_ref();
    ReceivedEnd {
        cause: shown_cause(end.cause),
        rival: rival.and_then(|(by, height)| Some((txid(by)?, *height))),
        over: end.over.as_ref().and_then(txid),
        at: end.at,
    }
}

/// Where the user's received payment `txid` stands; `None` where the user
/// holds no received row of it.
pub(super) async fn standing_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    withheld: &Withheld,
    txid: &str,
) -> Result<Option<ReceivedStanding>> {
    let sql = format!(
        "SELECT {} FROM transactions t \
         WHERE t.user_id = +? AND t.txid = +? AND t.is_outgoing = 0 \
         ORDER BY t.status = 'failed', t.transaction_id DESC LIMIT 1",
        columns(&withheld.makers)
    );
    loop {
        let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(user_id)
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let mut standing = standing_of(&row)?;
        if standing.state == ReceivedState::Ended {
            let Some(end) = end_of(conn, get(&row, "transaction_id")?).await? else {
                // Brought back between the two statements: where it stands now.
                continue;
            };
            standing.end = Some(end_shown(&end));
        }
        return Ok(Some(standing));
    }
}

/// The user's received payments that have not ended, the oldest first. The
/// amount is of the coins a listing counts ([`listed_coin`]) that are not
/// withheld (`contested_change.rs`). Two statements, so the caller reads in one
/// transaction; the second only where change built on one of them can wait.
pub(super) async fn payments_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    withheld: &Withheld,
) -> Result<Vec<ReceivedPayment>> {
    let not_withheld = leaving_out(&withheld.ids);
    let sql = format!(
        "SELECT t.txid, \
           (SELECT COALESCE(SUM(o.satoshis), 0) FROM outputs o \
            WHERE o.transaction_id = t.transaction_id AND {} {not_withheld}) AS satoshis, {} AS lost, {} \
         FROM transactions t \
         WHERE t.user_id = +? AND t.is_outgoing = 0 AND t.status <> 'failed' \
           AND t.txid IS NOT NULL \
         ORDER BY t.transaction_id",
        listed_coin(),
        keeps_change_waiting(),
        columns(&withheld.makers)
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(user_id)
        .fetch_all(&mut *conn)
        .await?;
    let mut left = Unreadable::default();
    let read = left.each(&rows, |row| {
        let txid: String = get(row, "txid")?;
        let why = waits_on(get(row, "lost")?, take_of(get(row, "least")?));
        let payment = ReceivedPayment {
            satoshis: fits(&txid, "satoshis", get(row, "satoshis")?)?,
            standing: standing_of(row)?,
            txid,
            change: Vec::new(),
        };
        Ok((payment, why))
    })?;
    left.warn();
    // Why change built on each of them waits, by its txid in small letters.
    let waiting = read
        .iter()
        .filter_map(|(payment, why)| Some((payment.txid.to_lowercase(), (*why)?)));
    let waits: HashMap<String, ReceivedWait> = waiting.collect();
    let mut payments: Vec<ReceivedPayment> = read.into_iter().map(|(payment, _)| payment).collect();
    if !waits.is_empty() {
        let change = change_waiting_on(conn, user_id, &not_withheld, &waits).await?;
        for payment in &mut payments {
            let of_it = change.get(&payment.txid.to_lowercase());
            payment.change = of_it.cloned().unwrap_or_default();
        }
    }
    Ok(payments)
}

/// The wallet's own change that is built on each of the payments `waits` names,
/// by the payment's txid: from each transaction that made some, back over what
/// it spends, each looked at once.
async fn change_waiting_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    not_withheld: &str,
    waits: &HashMap<String, ReceivedWait>,
) -> Result<HashMap<String, Vec<WaitingChange>>> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(own_change_built_on_received(
        not_withheld,
    )))
    .bind(user_id)
    .fetch_all(&mut *conn)
    .await?;
    let mut sources: HashMap<&str, Vec<&str>> = HashMap::new();
    let mut made: BTreeMap<&str, u64> = BTreeMap::new();
    for row in &rows {
        let txid: &str = get(row, "txid")?;
        sources.entry(txid).or_default().push(get(row, "source")?);
        let satoshis = fits(txid, "satoshis", get::<i64>(row, "satoshis")?)?;
        if satoshis > 0 {
            made.insert(txid, satoshis);
        }
    }
    let mut change: HashMap<String, Vec<WaitingChange>> = HashMap::new();
    for (txid, satoshis) in made {
        let mut under = BTreeSet::new();
        let mut next = vec![txid];
        while let Some(at) = next.pop() {
            for source in sources.get(at).into_iter().flatten() {
                if under.insert(*source) {
                    next.push(source);
                }
            }
        }
        for payment in under {
            if let Some(why) = waits.get(payment) {
                let of_it = change.entry(payment.to_string()).or_default();
                of_it.push(WaitingChange {
                    txid: txid.to_string(),
                    satoshis,
                    waits: *why,
                });
            }
        }
    }
    Ok(change)
}
