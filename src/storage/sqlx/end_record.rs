//! WHY A PAYMENT ENDED, kept beside its row in `action_records` (migration
//! 010, #948): what its row read before, the cause, the transaction whose
//! proof beat it with its height, and when. `end_detail` holds, as JSON, what
//! a cause needs more:
//!
//! - `words`: the last word of each service that had one of the payment (`by`,
//!   `said`, `at`), taken before the end writes `rejected` over them;
//! - `outputs`: of an abort, the indexes of the payment's outputs it closed,
//!   and `undone`, when a take has undone it since;
//! - `told`: the word a host or a broadcaster ended it with;
//! - `over`, `because`: of a payment that ended with one it is built on, the
//!   txid of that one, and the cause of the first end;
//! - `bySync`: another store ended it, and a sync brought that. Why is not in
//!   what a sync carries, but for an abort's mark ([`name_aborts_on`]): the
//!   cause is else what this store knows at that write ([`name_by_store_on`]).
//!
//! WHAT IS NAMED IS TRUE AT THAT WRITE: a rival, only where its proof is checked
//! and stands (`standing_rival`); a payment another is built on, only where it is
//! over (`over_failed::ended_among`), no row of it and no proof keeping it.
//!
//! WRITTEN in the write that ends the payment, for each row that write turns
//! `failed` (`ended_line::end_rows_on`, and a sync's, which writes the status
//! it carries); CLEARED in each write that brings one back
//! ([`brought_back_on`]). It is evidence for a person: no rule reads it. The
//! read is `recovery_reads::end_of`.
//!
//! An earlier version writes none of this. Where it brought a payment back,
//! the record stands beside a row that lives and is not read; where it then
//! ended that payment again, the record is of the end before.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::{json, Map, Value};
use sqlx::SqliteConnection;

use super::amounts::IS_INDEX;
use super::beaten::{proof_checked, BEATEN_BY};
use super::broadcast_seen::latest_words_on;
use super::over_failed::ended_among;
use super::spends::{Line, Outpoint};
use crate::error::Result;

/// Why a payment ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndCause {
    /// Its user gave it up (`abortAction`).
    AbortedByUser,
    /// Never sent, the Monitor gave it up at its age.
    AgedOut,
    /// It was given up; an earlier version's mark does not say by whom.
    Aborted,
    /// Another transaction's checked proof spends a coin it spends.
    RivalProven,
    /// A host retired it: nobody holds it.
    Retired,
    /// A broadcaster refused it for good.
    Refused,
    /// A received payment that no broadcaster took.
    NobodyTookIt,
    /// The status review found its request ended.
    RequestInvalid,
    /// A received payment whose post failed at the door.
    PostFailed,
    /// Built on a payment that ended.
    BuiltOnEnded,
    /// Nothing says why.
    NotKnown,
}

impl EndCause {
    pub(crate) const ALL: [Self; 11] = [
        Self::AbortedByUser,
        Self::AgedOut,
        Self::Aborted,
        Self::RivalProven,
        Self::Retired,
        Self::Refused,
        Self::NobodyTookIt,
        Self::RequestInvalid,
        Self::PostFailed,
        Self::BuiltOnEnded,
        Self::NotKnown,
    ];

    /// The word of `end_cause`.
    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::AbortedByUser => "abortedByUser",
            Self::AgedOut => "agedOut",
            Self::Aborted => "aborted",
            Self::RivalProven => "rivalProven",
            Self::Retired => "retired",
            Self::Refused => "refused",
            Self::NobodyTookIt => "nobodyTookIt",
            Self::RequestInvalid => "requestInvalid",
            Self::PostFailed => "postFailed",
            Self::BuiltOnEnded => "builtOnEnded",
            Self::NotKnown => "notKnown",
        }
    }

    /// The cause a stored word names; a word of a later version is not known.
    pub(crate) fn of(word: &str) -> Self {
        let named = Self::ALL.into_iter().find(|cause| cause.word() == word);
        named.unwrap_or(Self::NotKnown)
    }
}

/// Why a road ends its payment, for the write that ends it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Why<'a> {
    pub cause: EndCause,
    /// The transaction whose checked proof ends it.
    pub rival: Option<&'a str>,
    /// The word a host or a broadcaster gave.
    pub told: Option<&'a str>,
    /// The indexes of the outputs an abort closes.
    pub outputs: Option<&'a [u32]>,
    /// The txid of the payment that ended, where the store holds no row of it.
    pub root: Option<&'a str>,
}

impl Why<'_> {
    pub(crate) const fn of(cause: EndCause) -> Self {
        Self {
            cause,
            rival: None,
            told: None,
            outputs: None,
            root: None,
        }
    }
}

/// A row this write turned `failed`: its id and its txid.
pub(crate) type Turned = (i64, Option<String>);

/// The story of a payment that ended: the first cause, and the transaction
/// whose proof beat it.
type Story = (EndCause, Option<String>);

/// The story of a payment of which nothing says why it ended.
const NO_STORY: Story = (EndCause::NotKnown, None);

/// What one end is recorded with.
struct End<'a> {
    id: i64,
    txid: Option<&'a str>,
    from: Option<&'a str>,
    cause: EndCause,
    rival: Option<String>,
    detail: Map<String, Value>,
}

/// Records why each of `turned`, the rows this write turned `failed`, ended:
/// one of `roots` as `why` says, one of `built`, the nearest first, by the one
/// it is built on that is over (`over_failed::ended_among`), and for a cause
/// not known where none is. `line` holds them as they read before; `lost`
/// names, by the row that spent it, a coin another transaction's checked proof
/// spends.
pub(super) async fn record_ends_on(
    conn: &mut SqliteConnection,
    line: &Line,
    (roots, built): (&[i64], &[i64]),
    turned: &[Turned],
    why: Why<'_>,
    lost: &HashMap<i64, i64>,
    now: DateTime<Utc>,
) -> Result<()> {
    if turned.is_empty() {
        return Ok(());
    }
    // The story of each payment of the line that ended. One built on others
    // takes the story of one of them.
    let mut stories: HashMap<i64, Story> = HashMap::new();
    let mut ends = Vec::with_capacity(turned.len());
    let by_id: HashMap<i64, Option<&str>> =
        turned.iter().map(|(id, t)| (*id, t.as_deref())).collect();
    for root in roots {
        let turned_now = by_id.get(root);
        let story = match turned_now {
            Some(_) => {
                let rival = match (why.rival, lost.get(root)) {
                    (Some(txid), _) => Some(txid.to_string()),
                    (None, Some(coin)) => rival_at(conn, *coin, *root).await?,
                    (None, None) => None,
                };
                (why.cause, rival)
            }
            // It ended before: what is on record of it.
            None => story_of(conn, *root).await?,
        };
        if let Some(txid) = turned_now {
            let mut detail = Map::new();
            if let Some(told) = why.told {
                detail.insert("told".into(), json!(told));
            }
            if let Some(outputs) = why.outputs {
                detail.insert("outputs".into(), json!(outputs));
            }
            ends.push(End {
                id: *root,
                txid: *txid,
                from: from_of(line, *root),
                cause: story.0,
                rival: story.1.clone(),
                detail,
            });
        }
        stories.insert(*root, story);
    }
    if ends.len() < turned.len() {
        let mut makers: HashMap<i64, Vec<i64>> = HashMap::new();
        for (maker, _, by) in &line.spends {
            makers.entry(*by).or_default().push(*maker);
        }
        // A transaction that another row of it keeps is no ended payment.
        let of_line = makers
            .values()
            .flatten()
            .filter_map(|id| txid_of(line, *id));
        let ended = ended_among(conn, of_line.chain(why.root)).await?;
        let is_over = |id: &i64| txid_of(line, *id).is_none_or(|txid| ended.contains(&lower(txid)));
        for built_on in makers.values_mut() {
            built_on.retain(is_over);
        }
        let root = match why.root {
            Some(root) if !ended.contains(&lower(root)) && is_held(conn, root).await? => None,
            // Or the store holds no row of it: the road's word is all there is.
            root => root,
        };
        // The nearest first, so the one it is built on has its story by then.
        let walked = line.walk(roots).into_iter().map(|(id, _)| id);
        for id in walked.chain(built.iter().copied()) {
            if stories.contains_key(&id) {
                continue;
            }
            let of = || makers.get(&id).into_iter().flatten().copied();
            let mut over = of().find(|maker| stories.contains_key(maker));
            let story = match over {
                Some(over) => stories[&over].clone(),
                None => {
                    // The road names no root this write ends: what is built on
                    // one that ended before has the story on record of that one.
                    let failed = |id: &i64| line.members.get(id).map(|m| m.status == "failed");
                    over = of().find(|maker| failed(maker) == Some(true));
                    let before = match (over, root) {
                        (None, Some(root)) => ended_row_of(conn, root).await?,
                        _ => over,
                    };
                    let story = match before {
                        Some(before) => story_of(conn, before).await?,
                        None => NO_STORY,
                    };
                    if story == NO_STORY && (over.is_some() || root.is_some()) {
                        (why.cause, why.rival.map(str::to_string))
                    } else {
                        story
                    }
                }
            };
            if let Some(txid) = by_id.get(&id) {
                let mut detail = Map::new();
                if let Some(over) = over.and_then(|over| txid_of(line, over)).or(root) {
                    detail.insert("over".into(), json!(lower(over)));
                }
                let cause = if over.is_some() || root.is_some() {
                    detail.insert("because".into(), json!(story.0.word()));
                    EndCause::BuiltOnEnded
                } else {
                    EndCause::NotKnown
                };
                ends.push(End {
                    id,
                    txid: *txid,
                    from: from_of(line, id),
                    cause,
                    rival: story.1.clone(),
                    detail,
                });
            }
            stories.insert(id, story);
        }
    }
    write_on(conn, &ends, now).await
}

fn lower(txid: &str) -> String {
    txid.to_ascii_lowercase()
}

/// The txid of the row `id` of `line`; none of one that has none.
fn txid_of(line: &Line, id: i64) -> Option<&str> {
    let txid = line.members.get(&id)?.txid.as_deref();
    txid.filter(|txid| !txid.is_empty())
}

fn from_of(line: &Line, id: i64) -> Option<&str> {
    line.members.get(&id).map(|member| member.status.as_str())
}

/// The first cause and the rival of a payment that ended before.
async fn story_of(conn: &mut SqliteConnection, id: i64) -> Result<Story> {
    let Some(end) = super::recovery_reads::end_of(conn, id).await? else {
        return Ok(NO_STORY);
    };
    let first = end.because.unwrap_or(end.cause);
    Ok((first, end.rival.map(|(txid, _)| txid)))
}

/// The row of the payment `txid` that ended.
async fn ended_row_of(conn: &mut SqliteConnection, txid: &str) -> Result<Option<i64>> {
    Ok(sqlx::query_scalar(
        "SELECT transaction_id FROM transactions \
         WHERE txid IN (?1, lower(?1)) AND status = 'failed' ORDER BY 1 LIMIT 1",
    )
    .bind(txid)
    .fetch_optional(conn)
    .await?)
}

/// Whether the store holds a row of `txid`.
async fn is_held(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    let held = "SELECT EXISTS (SELECT 1 FROM transactions WHERE txid IN (?1, lower(?1)))";
    Ok(sqlx::query_scalar(held).bind(txid).fetch_one(conn).await?)
}

/// The transaction whose checked proof spends the coin `output_id`, but the one
/// of the row `not`.
async fn rival_at(conn: &mut SqliteConnection, output_id: i64, not: i64) -> Result<Option<String>> {
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT p.txid FROM outputs o \
         CROSS JOIN transactions m ON m.transaction_id = o.transaction_id \
         CROSS JOIN tx_inputs i ON i.source_txid = lower(COALESCE(NULLIF(o.txid, ''), m.txid)) \
           AND i.source_vout = o.vout AND i.vin IS NOT NULL \
         CROSS JOIN {} \
         WHERE o.output_id = ?1 AND p.txid = i.txid AND i.txid IS NOT \
           (SELECT lower(txid) FROM transactions WHERE transaction_id = ?2) \
         ORDER BY p.height LIMIT 1",
        super::held_receipts::CHECKED_PROOF_JOIN
    )))
    .bind(output_id)
    .bind(not)
    .fetch_optional(conn)
    .await?)
}

/// Writes `ends`, each with the services' last words of it, and with its rival
/// and the height of that one's proof while the proof stands ([`standing_rival`]):
/// the one it names, else the one on record that beat it (`beaten`).
async fn write_on(conn: &mut SqliteConnection, ends: &[End<'_>], now: DateTime<Utc>) -> Result<()> {
    if ends.is_empty() {
        return Ok(());
    }
    let txids = ends.iter().filter_map(|end| end.txid);
    let txids: Vec<&str> = txids.filter(|txid| !txid.is_empty()).collect();
    let mut words: HashMap<String, Vec<Value>> = HashMap::new();
    for word in latest_words_on(conn, &txids).await? {
        // As the store writes a time.
        let at = word.seen_at.format("%Y-%m-%d %H:%M:%S").to_string();
        let said = json!({"by": word.provider, "said": word.status, "at": at});
        words.entry(word.txid).or_default().push(said);
    }
    let rows: Vec<Value> = ends
        .iter()
        .map(|end| {
            let rival = end.rival.as_deref().map(str::to_ascii_lowercase);
            let txid = end.txid.filter(|txid| !txid.is_empty());
            json!([
                end.id,
                txid,
                end.from,
                end.cause.word(),
                rival,
                end.detail,
                txid.and_then(|txid| words.get(txid))
                    .map_or(&[][..], Vec::as_slice)
            ])
        })
        .collect();
    sqlx::query(sqlx::AssertSqlSafe(write_sql()))
        .bind(serde_json::to_string(&rows)?)
        .bind(now)
        .execute(conn)
        .await?;
    Ok(())
}

/// The rival `txid_expr` where its proof was checked and stands at this write
/// (`beaten::proof_checked`), else none: no end is recorded as lost to a
/// transaction whose block has left the chain.
fn standing_rival(txid_expr: &str) -> String {
    format!("iif({}, {txid_expr}, NULL)", proof_checked(txid_expr))
}

/// The height at which the proof of `rival`, one that stands ([`standing_rival`]),
/// was checked.
const CHECKED_HEIGHT: &str = "(SELECT c.height FROM proof_root_checks c WHERE c.txid = rival \
    AND typeof(c.height) = 'integer' AND c.height BETWEEN 0 AND 4294967295)";

fn write_sql() -> String {
    format!(
        "WITH ends AS (SELECT value ->> 0 AS id, value ->> 1 AS txid, value ->> 2 AS was, \
            value ->> 3 AS cause, value -> 5 AS detail, \
            COALESCE({}, (SELECT b.other_txid FROM action_relations b \
               WHERE b.transaction_id = value ->> 0 AND b.kind = '{BEATEN_BY}' AND {} \
               LIMIT 1)) AS rival, \
            value -> 6 AS words \
          FROM json_each(?1)) \
        INSERT INTO action_records (transaction_id, txid, ended, ended_from, end_cause, \
          end_detail, ended_by_txid, ended_height, ended_at) \
        SELECT id, lower(txid), 1, was, cause, \
          NULLIF(iif(words = '[]', detail, json_set(detail, '$.words', json(words))), '{{}}'), \
          rival, {CHECKED_HEIGHT}, ?2 \
        FROM ends WHERE true \
        ON CONFLICT(transaction_id) DO UPDATE SET txid = COALESCE(excluded.txid, txid), \
          ended = 1, ended_from = excluded.ended_from, end_cause = excluded.end_cause, \
          end_detail = excluded.end_detail, ended_by_txid = excluded.ended_by_txid, \
          ended_height = excluded.ended_height, ended_at = excluded.ended_at",
        standing_rival("value ->> 4"),
        proof_checked("b.other_txid")
    )
}

/// Those of `rows` that read `failed` no more have not ended: their records
/// are cleared, in the write that brought them back. Of an abort the outputs
/// it closed stay, with when it was undone.
pub(crate) async fn brought_back_on(
    conn: &mut SqliteConnection,
    rows: &[i64],
    now: DateTime<Utc>,
) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "UPDATE action_records SET ended = NULL, ended_from = NULL, end_cause = NULL, \
           ended_by_txid = NULL, ended_height = NULL, ended_at = NULL, \
           end_detail = CASE WHEN json_valid(end_detail) \
             AND json_type(end_detail, '$.outputs') = 'array' \
             THEN json_object('outputs', json_extract(end_detail, '$.outputs'), 'undone', ?2) END \
         WHERE transaction_id IN (SELECT value FROM json_each(?1)) AND ended = 1 \
           AND NOT EXISTS (SELECT 1 FROM transactions t \
             WHERE t.transaction_id = action_records.transaction_id AND t.status = 'failed')",
    )
    .bind(serde_json::to_string(rows)?)
    .bind(now.to_rfc3339())
    .execute(conn)
    .await?;
    Ok(())
}

/// A sync wrote `failed` on the row `id`, which read `from` here (`None`: it
/// was not held), at `at` by the store that sent it. The cause is not known
/// until its request is read ([`name_aborts_on`]) and what this store knows of
/// it ([`name_by_store_on`]).
pub(super) async fn ended_by_sync_on(
    conn: &mut SqliteConnection,
    id: i64,
    txid: Option<&str>,
    from: Option<&str>,
    at: DateTime<Utc>,
) -> Result<()> {
    let mut detail = Map::new();
    detail.insert("bySync".into(), json!(true));
    let end = End {
        id,
        txid,
        from,
        cause: EndCause::NotKnown,
        rival: None,
        detail,
    };
    write_on(conn, &[end], at).await
}

/// The ended payments of `user_id` among `txids`, requests a sync brought,
/// whose cause is not known or was told by this store alone: one whose request
/// holds an abort's mark that no take has undone was given up, by whom the mark
/// says.
pub(super) async fn name_aborts_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    txids: &[&str],
) -> Result<()> {
    if txids.is_empty() {
        return Ok(());
    }
    let held: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT t.transaction_id, t.reference, r.history FROM json_each(?1) brought \
         CROSS JOIN transactions t ON t.txid = brought.value \
         CROSS JOIN action_records a ON a.transaction_id = t.transaction_id \
         CROSS JOIN proven_tx_reqs r ON r.txid = t.txid \
         WHERE +t.user_id = ?2 AND t.status = 'failed' AND a.ended = 1 \
           AND (a.end_cause = ?3 OR json_extract(a.end_detail, '$.bySync'))",
    )
    .bind(serde_json::to_string(txids)?)
    .bind(user_id)
    .bind(EndCause::NotKnown.word())
    .fetch_all(&mut *conn)
    .await?;
    for (id, reference, history) in held {
        let mark = super::abort_recovery::AbortMark::of(&history);
        let Some(mark) = mark.filter(|mark| mark.may_be_of(&reference)) else {
            continue;
        };
        sqlx::query(
            "UPDATE action_records SET end_cause = ?2, ended_at = COALESCE(?3, ended_at), \
               end_detail = iif(?4 IS NULL, json_remove(end_detail, '$.over', '$.because'), \
                 json_set(json_remove(COALESCE(end_detail, '{}'), '$.over', '$.because'), \
                   '$.outputs', json(?4))) \
             WHERE transaction_id = ?1",
        )
        .bind(id)
        .bind(mark.cause().word())
        .bind(mark.when)
        .bind(
            mark.outputs
                .map(|o| serde_json::to_string(&o))
                .transpose()?,
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Of `brought`, rows of `user_id` that a sync brought, those that ended for a
/// cause not known: why, as far as this store knows at that write. One that
/// spends a coin another transaction's checked proof spends was beaten by it;
/// else one built on a payment that ended no later than it did ended with that
/// one. Of any other the cause stays not known. `line` holds them and what is
/// built on them.
pub(super) async fn name_by_store_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    line: &Line,
    brought: &[i64],
) -> Result<()> {
    let unnamed: HashMap<i64, Option<String>> = sqlx::query_as(
        "SELECT t.transaction_id, lower(t.txid) FROM json_each(?1) brought \
         CROSS JOIN transactions t ON t.transaction_id = brought.value \
         CROSS JOIN action_records a ON a.transaction_id = t.transaction_id \
         WHERE t.status = 'failed' AND a.ended = 1 AND a.end_cause = ?2 \
           AND json_extract(a.end_detail, '$.bySync')",
    )
    .bind(serde_json::to_string(brought)?)
    .bind(EndCause::NotKnown.word())
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .collect();
    if unnamed.is_empty() {
        return Ok(());
    }
    // The nearest first, so the one it is built on has its story by then.
    let made_here: HashSet<i64> = line.spends.iter().map(|(_, _, by)| *by).collect();
    let (built, first): (Vec<i64>, Vec<i64>) =
        brought.iter().partition(|id| made_here.contains(id));
    let walked = line.walk(&first).into_iter().map(|(id, _)| id);
    let mut named = HashSet::new();
    for id in first.iter().copied().chain(walked).chain(built) {
        let Some(txid) = unnamed.get(&id).filter(|_| named.insert(id)) else {
            continue;
        };
        let held = match txid.as_deref().filter(|txid| !txid.is_empty()) {
            Some(txid) => super::unread_bytes::copy_of_on(conn, txid).await?,
            None => None,
        };
        let coins = held.map_or_else(Vec::new, |tx| super::competitor_proof::inputs_of(&tx));
        let proven = super::beaten::proven_at(conn, &coins).await?.into_iter();
        let rival = proven
            .map(|(.., by)| by)
            .find(|by| Some(by) != txid.as_ref());
        let (cause, rival, over, because) = match rival {
            Some(rival) => (EndCause::RivalProven, Some(rival), None, None),
            None => {
                let Some((maker, over)) = ended_maker_of(conn, user_id, id, &coins).await? else {
                    continue;
                };
                let (because, rival) = story_of(conn, maker).await?;
                (EndCause::BuiltOnEnded, rival, over, Some(because))
            }
        };
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE action_records SET end_cause = ?2, \
               (ended_by_txid, ended_height) = (SELECT rival, {CHECKED_HEIGHT} \
                 FROM (SELECT COALESCE({}, {}) AS rival)), \
               end_detail = json_patch(end_detail, json_object('over', ?4, 'because', ?5)) \
             WHERE transaction_id = ?1",
            standing_rival("?3"),
            standing_rival("ended_by_txid")
        )))
        .bind(id)
        .bind(cause.word())
        .bind(rival)
        .bind(over)
        .bind(because.map(EndCause::word))
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// A payment that the ended row `id`, which spends `coins`, is built on, that
/// is over (`over_failed::ended_among`) and that ended no later: its row, and
/// its txid. One with a reason on record ahead of one without.
async fn ended_maker_of(
    conn: &mut SqliteConnection,
    user_id: i64,
    id: i64,
    coins: &[Outpoint],
) -> Result<Option<(i64, Option<String>)>> {
    let makers = super::spends::makers_of(conn, user_id, id, coins).await?;
    let failed: Vec<(i64, Option<String>)> = sqlx::query_as(
        "SELECT m.transaction_id, lower(m.txid) FROM json_each(?1) j \
         CROSS JOIN transactions m ON m.transaction_id = j.value \
         LEFT JOIN action_records a ON a.transaction_id = m.transaction_id AND a.ended = 1 \
         WHERE m.status = 'failed' \
           AND julianday(COALESCE(a.ended_at, m.updated_at)) <= julianday( \
             (SELECT ended_at FROM action_records WHERE transaction_id = ?2)) \
         ORDER BY COALESCE(a.end_cause, ?3) = ?3, m.transaction_id",
    )
    .bind(serde_json::to_string(&makers)?)
    .bind(id)
    .bind(EndCause::NotKnown.word())
    .fetch_all(&mut *conn)
    .await?;
    let over = ended_among(conn, failed.iter().filter_map(|(_, txid)| txid.as_deref())).await?;
    let is_over = |txid: &Option<String>| txid.as_ref().is_none_or(|txid| over.contains(txid));
    Ok(failed.into_iter().find(|(_, txid)| is_over(txid)))
}

/// The indexes of the outputs of `transaction_id` that are open. One whose
/// index is none has no place in the transaction and is not named.
pub(crate) async fn open_outputs_of(
    conn: &mut SqliteConnection,
    transaction_id: i64,
) -> Result<Vec<u32>> {
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT o.vout FROM outputs o \
         WHERE o.transaction_id = ? AND o.spendable = 1 AND {IS_INDEX} ORDER BY o.vout"
    )))
    .bind(transaction_id)
    .fetch_all(conn)
    .await?)
}
