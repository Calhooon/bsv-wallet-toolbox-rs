//! WHO SPENDS A COIN, and WHAT IS BUILT ON A TRANSACTION, read from what the
//! transactions' bytes say.
//!
//! `outputs.spent_by` is a coin row's own word of who holds it: one pointer,
//! where the bytes of several transactions of the wallet can name one coin.
//! It is asked here only beside the bytes.
//!
//! AN ACTION NOT SIGNED YET has no bytes: a coin of the store it names has it
//! on its row, and one the store held no row of when the action was made is a
//! row of `action_relations` ([`record_named_on`]) until it is signed: an
//! output of a payment the store holds that was never the wallet's among them.
//! So "built on" is one thing here, whether or not a coin has a row: what the
//! bytes, a coin's row or such a name says ([`named_unsigned`]). A PAYMENT WHOSE
//! ROW HOLDS ITS TXID AS BYTES is found the same way: the index is joined by the
//! text, so each coin its bytes name is such a row too (`unread_rows`).
//!
//! BOTH ARE ANSWERED FROM THE INDEX of inputs alone, `tx_inputs` (migration
//! 010): what each transaction spends, written with its bytes by every door
//! that stores them (`recovery_records::record_inputs_on`), and whole before
//! the store is used (`whole_index`). Bytes that could not be read are noted
//! there (`unread_bytes`).

use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

use sqlx::SqliteConnection;

use crate::error::Result;
use crate::storage::sqlx::stored_rows::{fits, get, whole};

/// A coin: its transaction's txid in lower case, and its output's number.
pub(crate) type Outpoint = (String, u32);

/// The txid every coinbase names in the place of a coin's: of no transaction,
/// so what names it spends nothing, and two coinbases share no coin.
pub(crate) const NO_TRANSACTION: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

/// A transaction of a [`Line`].
#[derive(Debug, Clone)]
pub(crate) struct Member {
    /// `None` of an action not signed yet; and in [`line_from`]'s answer of one
    /// whose stored txid cannot be read.
    pub txid: Option<String>,
    pub status: String,
    /// `completed` on a proof this store checked; or `failed`, and a proof of
    /// it checked since, one the store keeps for later (`beaten`) included.
    pub proven: bool,
}

/// Some transactions and what is built on them.
#[derive(Debug, Default)]
pub(crate) struct Line {
    pub members: HashMap<i64, Member>,
    /// `(maker, vout, spender)`, in order; the coin of a row whose index is
    /// none is held by its spender all the same.
    pub spends: BTreeSet<(i64, Option<u32>, i64)>,
    /// Those of them that [`named_unsigned`] says by the coin's name alone: what
    /// ends does not take such an action with it ([`Self::walk`]).
    by_name: BTreeSet<(i64, Option<u32>, i64)>,
}

impl Line {
    /// The transactions built on `id` itself.
    pub fn children(&self, id: i64) -> impl Iterator<Item = (Option<u32>, i64)> + '_ {
        self.spends
            .range((id, None, i64::MIN)..=(id, Some(u32::MAX), i64::MAX))
            .map(|(_, vout, spender)| (*vout, *spender))
    }

    /// Those of the line that are in the chain: proven, or with one built on
    /// it that is.
    pub fn shown(&self) -> HashSet<i64> {
        let proven = self.members.iter().filter(|(_, m)| m.proven);
        self.with_what_it_is_built_on(proven.map(|(id, _)| *id))
    }

    /// `from` and each transaction of the line they are built on.
    pub fn with_what_it_is_built_on(&self, from: impl Iterator<Item = i64>) -> HashSet<i64> {
        let makers = self.spends.iter().map(|(maker, _, by)| (*by, *maker));
        reach(from, makers)
    }

    /// Whether a transaction built on `id` shows it in the chain: its own
    /// proof is no such thing. `shown` is [`Self::shown`].
    pub fn shown_by_another(&self, id: i64, shown: &HashSet<i64>) -> bool {
        self.children(id).any(|(_, by)| shown.contains(&by))
    }

    /// Whether `id` spends what its bytes name: it is not `failed`, or the
    /// chain shows it (`mined`).
    pub fn stands(&self, id: i64, mined: &HashSet<i64>) -> bool {
        let word = self.members.get(&id).map(|m| m.status.as_str());
        mined.contains(&id) || word.is_some_and(|word| word != "failed")
    }

    /// Those in the chain or `completed`.
    pub fn mined(&self) -> HashSet<i64> {
        let mut mined = self.shown();
        let completed = self.members.iter().filter(|(_, m)| m.status == "completed");
        mined.extend(completed.map(|(id, _)| *id));
        mined
    }

    /// What ends with `roots`, each with how far, the nearest first: all that is
    /// built on them but an action not signed yet that names an output of
    /// theirs the store holds no row of. It ends where it is signed or aborted,
    /// and waits until then.
    pub fn walk(&self, roots: &[i64]) -> Vec<(i64, u32)> {
        let mut seen: HashSet<i64> = roots.iter().copied().collect();
        let mut next: VecDeque<(i64, u32)> = roots.iter().map(|id| (*id, 0)).collect();
        let mut walked = Vec::new();
        while let Some((id, depth)) = next.pop_front() {
            let children = self.children(id);
            let children = children.filter(|(vout, by)| !self.by_name.contains(&(id, *vout, *by)));
            let children: BTreeSet<i64> = children.map(|(_, by)| by).collect();
            for child in children {
                if seen.insert(child) {
                    let further = depth.saturating_add(1);
                    walked.push((child, further));
                    next.push_back((child, further));
                }
            }
        }
        walked
    }
}

/// `from` and all that `steps` lead to.
fn reach(from: impl Iterator<Item = i64>, steps: impl Iterator<Item = (i64, i64)>) -> HashSet<i64> {
    let mut to: HashMap<i64, Vec<i64>> = HashMap::new();
    for (a, b) in steps {
        to.entry(a).or_default().push(b);
    }
    let mut reached: HashSet<i64> = from.collect();
    let mut next: Vec<i64> = reached.iter().copied().collect();
    while let Some(id) = next.pop() {
        for step in to.get(&id).into_iter().flatten() {
            if reached.insert(*step) {
                next.push(*step);
            }
        }
    }
    reached
}

/// A transaction that stands and spends a coin asked of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Spender {
    pub transaction_id: i64,
    /// In the chain: `completed`, or shown by one built on it.
    pub mined: bool,
    /// The index names it at the coin; otherwise it is an action not signed
    /// yet, or a payment whose row's txid is no text.
    pub signed: bool,
}

/// `action_relations.kind` of a coin an action names from outside the store,
/// followed by the output's number; the other txid is the coin's.
const NAMES: &str = "names:";

/// The one text of "an action not signed yet names the output `$vout` of
/// `$txid`" (or any output of it): its row `r` of `action_relations`, and its
/// own, `t`, to be joined. One that is signed says it by its bytes, but where its
/// txid is stored as bytes, which the index does not join; and one that ended
/// names nothing.
macro_rules! named_unsigned {
    ($txid:literal, $vout:literal) => {
        concat!(
            "CROSS JOIN action_relations r ON r.other_txid = ",
            $txid,
            " AND r.kind = 'names:' || ",
            $vout,
            " AND r.holds = 1 ",
            named_unsigned!()
        )
    };
    ($txid:literal) => {
        concat!(
            "CROSS JOIN action_relations r ON r.other_txid = ",
            $txid,
            " AND r.kind >= 'names:' AND r.kind < 'names;' AND r.holds = 1 ",
            named_unsigned!()
        )
    };
    () => {
        "CROSS JOIN transactions t ON t.transaction_id = r.transaction_id \
           AND t.status <> 'failed' \
           AND (COALESCE(length(t.raw_tx), 0) = 0 OR typeof(t.txid) = 'blob')"
    };
}
pub(crate) use named_unsigned;

/// The transactions of the user `?1` the index names at the coins `?2`
/// (`[txid, vout]` each), by the coin's place, then the actions not signed
/// that name one: but for one that is `failed`, with no proof checked here, and
/// that nothing was built on, by the index or a coin's row, which spends
/// nothing. A bare `user_id = ?1` has the statement prepared again at every
/// call, which costs eight times what it reads.
const AT_COINS_SQL: &str = concat!(
    "SELECT c.key, t.transaction_id, 1 AS signed FROM json_each(?2) c \
      CROSS JOIN tx_inputs i ON i.source_txid = c.value ->> 0 AND i.source_vout = c.value ->> 1 \
      CROSS JOIN transactions t ON t.txid IN (i.txid, upper(i.txid)) \
      WHERE i.vin IS NOT NULL AND +t.user_id = ?1 \
        AND (t.status <> 'failed' \
             OR EXISTS (SELECT 1 FROM proof_root_checks c WHERE c.txid = t.txid) \
             OR EXISTS (SELECT 1 FROM tx_inputs i WHERE i.source_txid = lower(t.txid)) \
             OR EXISTS (SELECT 1 FROM outputs o \
                        WHERE o.transaction_id = t.transaction_id AND +o.spent_by IS NOT NULL)) \
    UNION ALL SELECT c.key, t.transaction_id, 0 FROM json_each(?2) c ",
    named_unsigned!("c.value ->> 0", "(c.value ->> 1)"),
    " WHERE +t.user_id = ?1 ORDER BY 1, 3 DESC, 2"
);

/// Records that the action `transaction_id` names the output `vout` of
/// `txid`, a coin the store holds no row of: if it arrives while the action
/// stands, it arrives spent.
pub(crate) async fn record_named_on(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    txid: &str,
    vout: u32,
) -> Result<()> {
    sqlx::query(
        "INSERT OR REPLACE INTO action_relations (transaction_id, other_txid, kind, holds) \
         VALUES (?, lower(?), ?, 1)",
    )
    .bind(transaction_id)
    .bind(txid)
    .bind(format!("{NAMES}{vout}"))
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Those of `spends`, a transaction's row and a coin each, that no such record
/// has.
pub(crate) async fn not_recorded_on(
    conn: &mut SqliteConnection,
    spends: &[(i64, String, u32)],
) -> Result<Vec<(i64, String, u32)>> {
    Ok(sqlx::query_as(
        "SELECT DISTINCT value ->> 0, value ->> 1, value ->> 2 FROM json_each(?) \
         WHERE NOT EXISTS (SELECT 1 FROM action_relations r WHERE r.transaction_id = value ->> 0 \
           AND r.other_txid = value ->> 1 AND r.kind = 'names:' || (value ->> 2) AND r.holds = 1)",
    )
    .bind(serde_json::to_string(spends)?)
    .fetch_all(&mut *conn)
    .await?)
}

/// The transactions `?1`, every row of the txid `?3` where one is given, and
/// all that is built on them, by the index, by the coins' own rows and by the
/// names of the actions not signed yet: `(maker, vout, transaction)`, the first
/// two NULL for one asked of, and whether such a name says it. No
/// further than a `completed` one, but from one asked of where `?2`. The `+`
/// at a parameter keeps the planner from looking at its value: one it looks
/// at has the statement prepared again at every call.
fn line_sql() -> String {
    let proven = super::held_receipts::checked_proof_condition("t.txid");
    let checked = super::beaten::proof_checked("t.txid");
    let opened = "JOIN transactions m ON m.transaction_id = line.id \
                  AND (+m.status <> 'completed' OR (?2 AND line.maker IS NULL))";
    let named = named_unsigned!("lower(m.txid)");
    format!(
        "WITH RECURSIVE line(maker, vout, id, by_name) AS ( \
           SELECT NULL, NULL, value, 0 FROM json_each(?1) \
           UNION SELECT NULL, NULL, transaction_id, 0 FROM transactions WHERE txid = +?3 \
           UNION SELECT m.transaction_id, i.source_vout, by.transaction_id, 0 FROM line \
             CROSS {opened} \
             CROSS JOIN tx_inputs i ON i.source_txid = lower(m.txid) AND i.vin IS NOT NULL \
             CROSS JOIN transactions by ON by.txid IN (i.txid, upper(i.txid)) \
             WHERE +by.user_id = m.user_id \
           UNION SELECT m.transaction_id, o.vout, o.spent_by, 0 FROM line \
             CROSS {opened} \
             CROSS JOIN outputs o ON o.transaction_id = m.transaction_id \
             WHERE +o.spent_by IS NOT NULL \
           UNION SELECT m.transaction_id, CAST(substr(r.kind, 7) AS INTEGER), \
                        t.transaction_id, 1 FROM line \
             CROSS {opened} {named} \
             WHERE +t.user_id = m.user_id) \
         SELECT line.maker, line.vout, line.by_name, t.transaction_id, t.txid, t.status, \
                CASE t.status WHEN 'completed' THEN {proven} WHEN 'failed' THEN {checked} \
                  ELSE 0 END AS proven \
         FROM line CROSS JOIN transactions t ON t.transaction_id = line.id"
    )
}

/// The transactions the index or a coin's row names at the outputs of the
/// transaction `?1`. `outputs` has no index of its txid, so the last read
/// passes over every spent coin: asked only of a root the store holds no row
/// of.
const SPENDERS_OF_SQL: &str = "\
    SELECT t.transaction_id FROM tx_inputs i \
      CROSS JOIN transactions t ON t.txid IN (i.txid, upper(i.txid)) \
      WHERE i.source_txid = ?1 AND i.vin IS NOT NULL \
    UNION SELECT spent_by FROM outputs WHERE txid IN (?1, upper(?1)) AND spent_by IS NOT NULL";

/// Whether anything is to be looked into at the coins `?1` ([`coins_of`])
/// that the transaction `?2` (lower case) spends: another transaction the
/// index names at one, or an action not signed yet; a maker not `completed`,
/// whether or not the coin has a row; or a row that names another spender. An
/// expression of SQL. A yes may be more than there is; a no is the whole truth
/// of these coins. The `+`: see [`line_sql`].
pub(crate) const TOUCHED: &str = concat!(
    "(EXISTS (SELECT 1 FROM json_each(?1) c \
       CROSS JOIN transactions maker \
         ON maker.txid IN (c.value ->> 0, upper(c.value ->> 0)) \
       LEFT JOIN outputs o \
         ON o.transaction_id = maker.transaction_id AND o.vout = c.value ->> 1 \
       LEFT JOIN transactions by ON by.transaction_id = o.spent_by \
       WHERE +maker.status <> 'completed' \
          OR (o.spent_by IS NOT NULL AND lower(by.txid) IS NOT +?2)) \
     OR EXISTS (SELECT 1 FROM json_each(?1) c \
       CROSS JOIN tx_inputs i \
         ON i.source_txid = c.value ->> 0 AND i.source_vout = c.value ->> 1 \
       CROSS JOIN transactions t ON t.txid IN (i.txid, upper(i.txid)) \
       WHERE i.vin IS NOT NULL AND i.txid <> +?2) \
     OR EXISTS (SELECT 1 FROM json_each(?1) c ",
    named_unsigned!("c.value ->> 0", "(c.value ->> 1)"),
    "))"
);

/// The coins `tx` spends, for [`TOUCHED`]: `[txid, vout]` each. `None` where
/// one names no source.
pub(crate) fn coins_of(tx: &bsv_rs::transaction::Transaction) -> Result<Option<String>> {
    let coins = super::competitor_proof::inputs_of(tx);
    Ok(super::competitor_proof::names_every_source(tx)
        .then(|| serde_json::to_string(&coins))
        .transpose()?)
}

/// Every transaction of `user_id` whose bytes name each of `coins`, by the
/// coin's place in `coins`: those that stand, and of the ended ones those
/// something was built on, which the chain may show. After them the actions
/// not signed that name it. Each with whether it is signed.
pub(crate) async fn named_at(
    conn: &mut SqliteConnection,
    user_id: i64,
    coins: &[Outpoint],
) -> Result<Vec<Vec<(i64, bool)>>> {
    let mut found = vec![Vec::new(); coins.len()];
    if coins.is_empty() {
        return Ok(found);
    }
    let rows: Vec<(i64, i64, bool)> = sqlx::query_as(AT_COINS_SQL)
        .bind(user_id)
        .bind(serde_json::to_string(coins)?)
        .fetch_all(&mut *conn)
        .await?;
    for (at, id, signed) in rows {
        found[fits::<usize>("the coins asked for", "key", at)?].push((id, signed));
    }
    Ok(found)
}

/// Every action of the wallet but `txid` that spends one of `coins`
/// ([`coins_of`]) and may still be mined (`unsigned`, `unprocessed`, `nosend`,
/// `sending`, `unproven`), by its row and its txid, which one not signed yet has
/// not: by its bytes, by the coin's row, or by name where it is not signed. One
/// whose txid is stored as bytes is none of them: no write ends it, and a proof of
/// another is not refused for it.
pub(crate) async fn on_their_way_at(
    conn: &mut SqliteConnection,
    coins: &str,
    txid: &str,
) -> Result<Vec<(i64, Option<String>)>> {
    Ok(sqlx::query_as(ON_THEIR_WAY_SQL)
        .bind(coins)
        .bind(txid.to_ascii_lowercase())
        .fetch_all(&mut *conn)
        .await?)
}

const ON_THEIR_WAY_SQL: &str = concat!(
    "SELECT t.transaction_id, t.txid FROM ( \
       SELECT t.transaction_id AS id FROM json_each(?1) c \
         CROSS JOIN tx_inputs i \
           ON i.source_txid = c.value ->> 0 AND i.source_vout = c.value ->> 1 \
         CROSS JOIN transactions t ON t.txid IN (i.txid, upper(i.txid)) \
         WHERE i.vin IS NOT NULL \
       UNION SELECT o.spent_by FROM json_each(?1) c \
         CROSS JOIN transactions maker ON maker.txid IN (c.value ->> 0, upper(c.value ->> 0)) \
         CROSS JOIN outputs o ON o.transaction_id = maker.transaction_id \
           AND o.vout = c.value ->> 1 \
       UNION SELECT t.transaction_id FROM json_each(?1) c ",
    named_unsigned!("c.value ->> 0", "(c.value ->> 1)"),
    ") at CROSS JOIN transactions t ON t.transaction_id = at.id \
     WHERE +t.is_outgoing = 1 AND lower(t.txid) IS NOT +?2 AND typeof(t.txid) <> 'blob' \
       AND +t.status IN ('unsigned', 'unprocessed', 'nosend', 'sending', 'unproven') ORDER BY 1"
);

/// Every transaction, of any user, whose bytes spend an output of `txid`, a
/// transaction the store may hold no row of, or that a row of such an output
/// names.
pub(crate) async fn spenders_of(conn: &mut SqliteConnection, txid: &str) -> Result<Vec<i64>> {
    Ok(sqlx::query_scalar(SPENDERS_OF_SQL)
        .bind(txid.to_ascii_lowercase())
        .fetch_all(&mut *conn)
        .await?)
}

/// The transactions of `user_id` that the action `id`, made in this write, is
/// built on itself: the makers of the coins its rows say it spends, and of
/// `outside`, those it names that have none.
pub(crate) async fn makers_of(
    conn: &mut SqliteConnection,
    user_id: i64,
    id: i64,
    outside: &[Outpoint],
) -> Result<Vec<i64>> {
    let txids: BTreeSet<&str> = outside.iter().map(|(txid, _)| txid.as_str()).collect();
    Ok(sqlx::query_scalar(
        "SELECT transaction_id FROM outputs WHERE spent_by = +?1 \
         UNION SELECT maker.transaction_id FROM json_each(?2) c CROSS JOIN transactions maker \
           ON maker.txid IN (c.value, upper(c.value)) WHERE +maker.user_id = ?3",
    )
    .bind(id)
    .bind(serde_json::to_string(&txids)?)
    .bind(user_id)
    .fetch_all(&mut *conn)
    .await?)
}

/// WHO SPENDS EACH OF THESE COINS: every transaction of `user_id`, but
/// `except`, that stands and whose bytes name it, a mined one first, and last
/// each action not signed that names it from outside the store. One the
/// wallet ended stands where the chain shows it.
pub(crate) async fn who_spends(
    conn: &mut SqliteConnection,
    user_id: i64,
    coins: &[Outpoint],
    except: Option<i64>,
) -> Result<Vec<Vec<Spender>>> {
    let mut named = named_at(conn, user_id, coins).await?;
    for at in &mut named {
        at.retain(|(id, _)| Some(*id) != except);
    }
    let ids: BTreeSet<i64> = named.iter().flatten().map(|(id, _)| *id).collect();
    if ids.is_empty() {
        return Ok(vec![Vec::new(); coins.len()]);
    }
    let line = line_from(conn, &ids).await?;
    let mined = line.mined();
    let spenders = named.into_iter().map(|at| {
        let standing = at.into_iter().filter(|(id, _)| line.stands(*id, &mined));
        let mut at: Vec<Spender> = standing
            .map(|(transaction_id, signed)| Spender {
                transaction_id,
                mined: mined.contains(&transaction_id),
                signed,
            })
            .collect();
        at.sort_by_key(|s| !s.mined);
        at
    });
    Ok(spenders.collect())
}

/// WHAT IS BUILT ON THESE TRANSACTIONS: every transaction of the same user
/// that spends an output of one, to any depth, no further than a `completed`
/// one.
pub(crate) async fn built_on(conn: &mut SqliteConnection, ids: &[i64]) -> Result<Line> {
    line_of(conn, &ids.iter().copied().collect(), None, true).await
}

/// [`built_on`] of the transaction `id` and of every other row of its txid,
/// any user's.
pub(crate) async fn built_on_rows_of(
    conn: &mut SqliteConnection,
    id: i64,
    txid: Option<&str>,
) -> Result<Line> {
    let txid = txid.filter(|txid| !txid.is_empty());
    line_of(conn, &BTreeSet::from([id]), txid, true).await
}

/// `ids` and what is built on them, on none that is `completed`: for a caller
/// that tells them apart by their rows and ends none. A txid that cannot be
/// read is none there, and the line is whole; a write that ends a line
/// ([`built_on`]) is refused over it, as what the network holds is asked by it.
pub(crate) async fn line_from(conn: &mut SqliteConnection, ids: &BTreeSet<i64>) -> Result<Line> {
    line_of(conn, ids, None, false).await
}

/// `ids`, every row of `txid`, and what is built on them; on a `completed`
/// one of them too where `past_completed`, and then each txid is to be read.
async fn line_of(
    conn: &mut SqliteConnection,
    ids: &BTreeSet<i64>,
    txid: Option<&str>,
    past_completed: bool,
) -> Result<Line> {
    let mut line = Line::default();
    if ids.is_empty() && txid.is_none() {
        return Ok(line);
    }
    let rows = sqlx::query(sqlx::AssertSqlSafe(line_sql()))
        .bind(serde_json::to_string(ids)?)
        .bind(past_completed)
        .bind(txid)
        .fetch_all(&mut *conn)
        .await?;
    for row in &rows {
        let id: i64 = get(row, "transaction_id")?;
        let txid = || match get(row, "txid") {
            Err(_) if !past_completed => Ok(None),
            read => read,
        };
        if let Some(maker) = get(row, "maker")? {
            let vout = whole(row, "vout")?.and_then(|vout| u32::try_from(vout).ok());
            let spend = (maker, vout, id);
            if !get::<bool>(row, "by_name")? {
                line.by_name.remove(&spend);
                line.spends.insert(spend);
            } else if line.spends.insert(spend) {
                line.by_name.insert(spend);
            }
        }
        if let Entry::Vacant(member) = line.members.entry(id) {
            member.insert(Member {
                txid: txid()?,
                status: get(row, "status")?,
                proven: get(row, "proven")?,
            });
        }
    }
    Ok(line)
}

#[cfg(test)]
#[path = "spends_tests.rs"]
pub(super) mod tests;
