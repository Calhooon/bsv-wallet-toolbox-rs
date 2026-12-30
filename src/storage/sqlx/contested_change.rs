//! WHICH CHANGE IS WITHHELD: that of a standing payment only one side of
//! whose coin can be mined, and that of one built on an ended payment.
//!
//! Two transactions of the wallet that both stand and spend one coin cannot
//! both be mined, whether or not the wallet holds a row of the coin. Offering
//! the change of both would count one coin twice, and a payment funded by the
//! loser's change is lost with it. So of those that share a coin one is
//! offered, by the one order of [`withheld_of_line`]: the mined one, then one
//! a standing action of the wallet is built on already, then the wallet's own
//! actions, then the received payments by the node's word that stood first
//! (`held_receipts::first_node_word`). NO ACTION IS SO EVER BUILT OVER TWO
//! SPENDERS OF ONE COIN, AND ONE WAITS ONLY WHERE AN OFFERED OR MINED ONE
//! HOLDS A COIN IT SPENDS, OR WHAT IT IS BUILT ON WAITS. In the same way what
//! is built on a transaction that is ended is not offered while that one is,
//! whatever a mined sibling shows of it: a mined child says nothing of the
//! others. What is built on a withheld one is withheld with it. Both stop at
//! a transaction that is `completed`. Every output of a withheld one is held
//! back from the picks, the counts and the lists, one kept in a basket too.
//!
//! A CHILD THAT IS MINED SHOWS ITS PARENTS. A transaction with a descendant
//! `completed` on a proof this store checked is in the chain ahead of it,
//! whatever the wallet did to it since: it counts as mined here, and
//! [`shown_mined_on`] is asked by every write that would end it or free a
//! coin it spends.
//!
//! What a transaction spends is read from its bytes (`spends`): a coin's row
//! names one spender of it, and may name the wrong one, and of a stranger's
//! coin there is no row. Each write in which a
//! transaction COMES TO STAND calls [`record_standing_on`] and each in which
//! one ENDS goes through
//! `ended_line`, which calls [`record_ended_with`]; between them they keep one
//! `monitor_events` row for each transaction and coin that may be withheld,
//! and take it away once no other wants the coin ([`drop_settled_on`]).
//! Everything else is read when a coin is looked for
//! ([`WithheldOnce`]), so nothing has to be opened again and no
//! provider is asked. A store with no such row pays one seek of an index.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use sqlx::SqliteConnection;

use super::competitor_proof::inputs_of;
use super::spends::{self, named_unsigned, Line, Outpoint};
use crate::error::{Error, Result};
use crate::storage::sqlx::stored_rows::{fits, flag, get, whole};

/// The `monitor_events` name of the record. Its details:
/// `{"transactionId":<a transaction that stands>,"outputId":<a coin it
/// spends, which another holds or whose maker is ended>}`; for a coin the
/// store holds no row of `"coin":[<its txid>,<its number>]` in the place of
/// `outputId`. Neither purge deletes it: the end of the transaction does, or
/// of the last other that spends the coin.
pub(crate) const CONTESTED_INPUT_EVENT: &str = "inputHeldByAnother";

/// Why a coin withheld is refused to an action that names it.
pub(crate) const WITHHELD: &str = "is not spendable: its transaction, or one it is built on, \
     spends an input that another transaction of the wallet spends, or is built on one that ended";

/// The records of the user `?1`: the transaction, the coin's own row (its
/// id, its place in the chain, who it names) and its maker; of a coin with no
/// row its place alone. The records are read first, and the rows they name by
/// key.
const RECORDED_SQL: &str = "\
    WITH record(details) AS (SELECT CASE WHEN json_valid(details) THEN details END \
      FROM monitor_events WHERE event = 'inputHeldByAnother'), \
    pair(tx, coin, source, vout) AS MATERIALIZED (SELECT \
      json_extract(details, '$.transactionId'), json_extract(details, '$.outputId'), \
      json_extract(details, '$.coin[0]'), json_extract(details, '$.coin[1]') FROM record) \
    SELECT pair.tx, o.output_id, o.spent_by, o.vout, maker.transaction_id AS maker, \
           lower(COALESCE(NULLIF(o.txid, ''), maker.txid)) AS source \
    FROM pair CROSS JOIN outputs o ON o.output_id = pair.coin \
      CROSS JOIN transactions maker ON maker.transaction_id = o.transaction_id \
    WHERE +o.user_id = ?1 AND pair.tx IS NOT NULL \
    UNION ALL SELECT pair.tx, NULL, NULL, pair.vout, NULL, pair.source \
    FROM pair CROSS JOIN transactions t ON t.transaction_id = pair.tx \
    WHERE +t.user_id = ?1 AND pair.source IS NOT NULL";

/// The free outputs of the user `?1` that the transactions `?2` made.
const FREE_SQL: &str = "\
    SELECT o.output_id FROM json_each(?2) made \
      CROSS JOIN outputs o ON o.transaction_id = made.value \
    WHERE +o.user_id = ?1 AND +o.spendable = 1 \
    ORDER BY o.output_id";

/// A coin a record names.
struct Coin {
    /// `None` where its row holds no index: the bytes of no transaction name it.
    outpoint: Option<Outpoint>,
    /// `None` where the store holds none.
    row: Option<i64>,
    /// Whom its row names; `None` too where there is no row.
    named: Option<i64>,
    /// Who spends it, as the records and the bytes say.
    by: BTreeSet<i64>,
}

/// The coins the records name, each by its place, else by its row: a coin
/// recorded by its place before the store held its row is one with it.
type Coins = BTreeMap<(Option<Outpoint>, Option<i64>), Coin>;

/// The withheld transactions, by row, each with the txid of the one that holds
/// the coin it, or what it is built on, lost: `None` where that one is not
/// signed, and under one that ended.
pub(crate) type Makers = BTreeMap<i64, Option<String>>;

/// Whether the store holds any record: one seek of the event's index.
pub(crate) const ANY_RECORD: &str =
    "EXISTS (SELECT 1 FROM monitor_events WHERE event = 'inputHeldByAnother')";

/// The free outputs of the user that no pick takes, by `output_id`, for one
/// pass over the coins of an action, the pre-check's or that of the write:
/// read once, the first time its count, a pick or a named coin asks, since the
/// coins the pass itself takes change nothing of it. Its cost grows with the
/// records and with what is built on the transactions they name, never with the
/// coins.
#[derive(Default)]
pub(crate) struct WithheldOnce {
    coins: Option<Vec<i64>>,
    judged: Option<Judged>,
}

impl WithheldOnce {
    /// What was read, `None` where nothing asked yet.
    pub fn known(&self) -> Option<&[i64]> {
        self.coins.as_deref()
    }

    pub async fn read(&mut self, conn: &mut SqliteConnection, user_id: i64) -> Result<&[i64]> {
        if self.coins.is_none() {
            self.judged = judged_on(conn, user_id, AsThey::Stand).await?;
            let made_by = self.judged.iter().flat_map(|judged| judged.withheld.keys());
            self.coins = Some(free_of(conn, user_id, made_by).await?);
        }
        Ok(self.coins.as_deref().unwrap_or_default())
    }

    /// The action `id` was made over coins this pass offered, and is not
    /// signed or not yet stored; `outside` are the coins it names that have no
    /// row. Each transaction it is built on that shares a coin with another
    /// keeps its place from this write on ([`Judged::keep_places_on`]).
    pub async fn built_on(
        &self,
        conn: &mut SqliteConnection,
        user_id: i64,
        id: i64,
        outside: &[Outpoint],
    ) -> Result<()> {
        let Some(judged) = &self.judged else {
            return Ok(());
        };
        let makers = spends::makers_of(conn, user_id, id, outside).await?;
        judged.keep_places_on(conn, &makers).await
    }
}

/// WHAT THE ANSWER WAS READ FROM: the rows and the coins that, unchanged,
/// leave it as it is ([`Self::holds`]).
#[derive(Default)]
pub(crate) struct ReadFrom {
    /// The transactions looked at, and their txids.
    members: HashSet<i64>,
    txids: HashSet<String>,
    /// Those of them that are not `completed`: what spends their outputs,
    /// and the outputs themselves, matter.
    open: HashSet<i64>,
    open_txids: HashSet<String>,
    /// The coins the records name.
    coins: HashSet<i64>,
    outpoints: HashSet<Outpoint>,
    /// Who was known to spend one of those, by the outpoint.
    spends: HashSet<(Outpoint, String)>,
}

/// Rows of the store that were written, by their row numbers; of the
/// transactions, those deleted too.
#[derive(Default)]
pub(crate) struct Written {
    pub transactions: Vec<i64>,
    pub outputs: Vec<i64>,
    pub monitor_events: Vec<i64>,
    pub proven_txs: Vec<i64>,
    pub proven_tx_reqs: Vec<i64>,
    pub proof_root_checks: Vec<i64>,
    pub broadcast_seen: Vec<i64>,
}

/// What rows [`Written`] say now.
#[derive(Default)]
pub(crate) struct Said {
    /// One is a record of a coin two transactions want.
    record: bool,
    transactions: Vec<i64>,
    /// Each output and its maker.
    outputs: Vec<(i64, i64)>,
    /// The txids of the proofs, of their checks and of the words of nodes.
    proofs: Vec<String>,
    /// What each transaction spends whose bytes, or whose row, were written;
    /// `None` where no copy of its bytes can be read.
    spends: Vec<(String, Option<Vec<Outpoint>>)>,
    /// The makers of the coins with no row that an action written names.
    names: Vec<String>,
}

/// One statement, since a listing waits for it: SQLite's `data_version` (0),
/// then the rows of [`Written`]: a record (1), an output and its maker (2),
/// a proof's check or a service's word (3), a proof (4), a transaction (5) and
/// a request (6), these three with their bytes, and whose output an action names
/// that has no row (7), which is written with the action's own row.
const WRITTEN_SQL: &str = "\
    SELECT 0, data_version, NULL, NULL, NULL FROM pragma_data_version \
    UNION ALL SELECT 1, event_id, NULL, NULL, NULL FROM json_each(?1) CROSS JOIN monitor_events \
      ON event_id = value WHERE +event = 'inputHeldByAnother' \
    UNION ALL SELECT 2, output_id, transaction_id, NULL, NULL FROM json_each(?2) \
      CROSS JOIN outputs ON output_id = value \
    UNION ALL SELECT 3, 0, NULL, lower(txid), NULL FROM json_each(?3) \
      CROSS JOIN proof_root_checks c ON c.rowid = value \
    UNION ALL SELECT 3, 0, NULL, lower(txid), NULL FROM json_each(?7) \
      CROSS JOIN broadcast_seen s ON s.rowid = value \
    UNION ALL SELECT 4, 0, NULL, lower(txid), raw_tx FROM json_each(?4) \
      CROSS JOIN proven_txs ON proven_tx_id = value \
    UNION ALL SELECT 5, 0, NULL, lower(txid), raw_tx FROM json_each(?5) \
      CROSS JOIN transactions ON transaction_id = value \
    UNION ALL SELECT 6, 0, NULL, lower(txid), raw_tx FROM json_each(?6) \
      CROSS JOIN proven_tx_reqs ON proven_tx_req_id = value \
    UNION ALL SELECT 7, 0, NULL, other_txid, NULL FROM json_each(?5) \
      CROSS JOIN action_relations ON transaction_id = value AND kind >= 'names:' AND kind < 'names;'";

/// What `written` says now, and the store's `data_version` on `conn`.
pub(crate) async fn said_on(conn: &mut SqliteConnection, written: Written) -> Result<(i64, Said)> {
    type Row = (i64, i64, Option<i64>, Option<String>, Option<Vec<u8>>);
    let rows: Vec<Row> = sqlx::query_as(WRITTEN_SQL)
        .bind(serde_json::to_string(&written.monitor_events)?)
        .bind(serde_json::to_string(&written.outputs)?)
        .bind(serde_json::to_string(&written.proof_root_checks)?)
        .bind(serde_json::to_string(&written.proven_txs)?)
        .bind(serde_json::to_string(&written.transactions)?)
        .bind(serde_json::to_string(&written.proven_tx_reqs)?)
        .bind(serde_json::to_string(&written.broadcast_seen)?)
        .fetch_all(&mut *conn)
        .await?;
    let mut version = 0;
    let mut said = Said {
        transactions: written.transactions,
        ..Said::default()
    };
    let mut spends: BTreeMap<String, Option<Vec<Outpoint>>> = BTreeMap::new();
    for (what, id, maker, txid, raw) in rows {
        let txid = txid.filter(|txid| !txid.is_empty());
        match (what, maker, txid) {
            (0, ..) => version = id,
            (1, ..) => said.record = true,
            (2, Some(maker), _) => said.outputs.push((id, maker)),
            (3, _, Some(txid)) => said.proofs.push(txid),
            (7, _, Some(txid)) => said.names.push(txid),
            (4..=6, _, Some(txid)) => {
                if what == 4 {
                    said.proofs.push(txid.clone());
                }
                let raw = raw.unwrap_or_default();
                let read = |txid: &str| super::abort_recovery::transaction_of(txid, &raw);
                match spends.get_mut(&txid) {
                    Some(Some(_)) => {}
                    Some(none) => *none = read(&txid).map(|tx| inputs_of(&tx)),
                    None => {
                        let inputs = read(&txid).map(|tx| inputs_of(&tx));
                        spends.insert(txid, inputs);
                    }
                }
            }
            _ => {}
        }
    }
    for (txid, inputs) in spends {
        let inputs = match inputs {
            Some(inputs) => Some(inputs),
            None => {
                let held = super::abort_recovery::held_transaction_on(conn, &txid).await?;
                held.map(|tx| inputs_of(&tx))
            }
        };
        said.spends.push((txid, inputs));
    }
    Ok((version, said))
}

impl ReadFrom {
    fn of(line: &Line, coins: &Coins) -> Self {
        let txid = |id: &i64| {
            let txid = line.members.get(id)?.txid.as_deref()?;
            (!txid.is_empty()).then(|| txid.to_ascii_lowercase())
        };
        let still = line.members.iter().filter(|(_, m)| m.status != "completed");
        let open: HashSet<i64> = still.map(|(id, _)| *id).collect();
        let built = line.spends.iter();
        let built =
            built.filter_map(|(maker, vout, by)| Some(((txid(maker)?, (*vout)?), txid(by)?)));
        let at_coins = coins.values().flat_map(|coin| {
            let by = coin.by.iter().filter_map(txid);
            by.filter_map(|by| Some((coin.outpoint.clone()?, by)))
        });
        Self {
            members: line.members.keys().copied().collect(),
            txids: line.members.keys().filter_map(txid).collect(),
            open_txids: open.iter().filter_map(txid).collect(),
            open,
            coins: coins.values().filter_map(|coin| coin.row).collect(),
            outpoints: coins
                .values()
                .filter_map(|coin| coin.outpoint.clone())
                .collect(),
            spends: built.chain(at_coins).collect(),
        }
    }

    /// Whether nothing written since the answer was read can change it. A no
    /// may be more than there is.
    pub fn holds(&self, said: &Said) -> bool {
        let known = |by: &String, coin: &Outpoint| {
            let looked_at = self.open_txids.contains(&coin.0) || self.outpoints.contains(coin);
            !looked_at || self.spends.contains(&(coin.clone(), by.clone()))
        };
        !said.record
            && !said.transactions.iter().any(|id| self.members.contains(id))
            && !said.proofs.iter().any(|txid| self.txids.contains(txid))
            && !said.names.iter().any(|txid| self.open_txids.contains(txid))
            && !said
                .outputs
                .iter()
                .any(|(id, maker)| self.coins.contains(id) || self.open.contains(maker))
            // One more that spends a coin looked at.
            && said.spends.iter().all(|(by, coins)| {
                let mut coins = coins.iter().flatten();
                coins.all(|coin| known(by, coin))
            })
            && said.spends.iter().all(|(_, coins)| coins.is_some())
    }
}

/// What is held back from a user.
pub(crate) struct HeldBack {
    /// The free outputs, by `output_id`, in order.
    pub coins: Vec<i64>,
    pub makers: Makers,
    pub from: ReadFrom,
}

/// All of it, and what it was read from: `None` where the store holds no
/// record.
pub(crate) async fn withheld_from_on(
    conn: &mut SqliteConnection,
    user_id: i64,
) -> Result<Option<HeldBack>> {
    let Some((makers, from)) = withheld_makers_on(conn, user_id).await? else {
        return Ok(None);
    };
    let coins = free_of(conn, user_id, makers.keys()).await?;
    Ok(Some(HeldBack {
        coins,
        makers,
        from,
    }))
}

/// The free outputs of `user_id` that `made_by` made.
async fn free_of(
    conn: &mut SqliteConnection,
    user_id: i64,
    made_by: impl Iterator<Item = &i64>,
) -> Result<Vec<i64>> {
    let made_by: Vec<&i64> = made_by.collect();
    if made_by.is_empty() {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_scalar(FREE_SQL)
        .bind(user_id)
        .bind(serde_json::to_string(&made_by)?)
        .fetch_all(&mut *conn)
        .await?)
}

/// The transactions of `user_id` that are withheld, and what that was read
/// from: `None` where the store holds no record.
pub(crate) async fn withheld_makers_on(
    conn: &mut SqliteConnection,
    user_id: i64,
) -> Result<Option<(Makers, ReadFrom)>> {
    let judged = judged_on(conn, user_id, AsThey::Stand).await?;
    Ok(judged.map(|judged| {
        let txid = |id: &i64| judged.line.members.get(id).and_then(|m| m.txid.clone());
        let withheld = judged.withheld.iter();
        let withheld = withheld.map(|(id, holder)| (*id, holder.as_ref().and_then(txid)));
        (
            withheld.collect(),
            ReadFrom::of(&judged.line, &judged.coins),
        )
    }))
}

/// How many coins the records of `user_id` name.
#[cfg(test)]
pub(crate) async fn coins_recorded(conn: &mut SqliteConnection, user_id: i64) -> usize {
    let judged = judged_on(conn, user_id, AsThey::Stand).await.unwrap();
    judged.map_or(0, |judged| judged.coins.len())
}

/// Whose places are asked for.
#[derive(Clone, Copy)]
enum AsThey<'a> {
    /// As the store holds them.
    Stand,
    /// In the write in which these came to stand, before any place is kept
    /// beside them: one that stood before them and that an action is built on
    /// is ahead of them.
    CameToStand(&'a [i64]),
    /// The same of what no write of this version told of, a store an earlier
    /// version wrote or a sync's rows: of these too, one that is built on is
    /// ahead of one that is not.
    WereBrought(&'a [i64]),
}

/// The transactions that share coins, and which of them are withheld, each
/// with the row of the one that holds the coin lost.
struct Judged {
    line: Line,
    coins: Coins,
    stood: HashMap<i64, Stood>,
    withheld: BTreeMap<i64, Option<i64>>,
}

async fn judged_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    as_they: AsThey<'_>,
) -> Result<Option<Judged>> {
    let any: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {ANY_RECORD}")))
        .fetch_one(&mut *conn)
        .await?;
    if !any {
        return Ok(None);
    }
    let records = sqlx::query(RECORDED_SQL)
        .bind(user_id)
        .fetch_all(&mut *conn)
        .await?;
    let mut line_of: BTreeSet<i64> = BTreeSet::new();
    let mut coins = Coins::new();
    for row in &records {
        let vout = whole(row, "vout")?.and_then(|vout| u32::try_from(vout).ok());
        let source: Option<String> = get(row, "source")?;
        let outpoint = vout.map(|vout| (source.unwrap_or_default(), vout));
        let named: Option<i64> = get(row, "spent_by")?;
        let held: Option<i64> = get(row, "output_id")?;
        let key = (outpoint.clone(), held.filter(|_| outpoint.is_none()));
        let coin = coins.entry(key).or_insert_with(|| Coin {
            outpoint,
            row: None,
            named: None,
            by: BTreeSet::new(),
        });
        coin.row = coin.row.or(held);
        coin.named = coin.named.or(named);
        coin.by.extend(named);
        coin.by.insert(get(row, "tx")?);
        line_of.extend(get::<Option<i64>>(row, "maker")?);
    }
    let indexed: Vec<Outpoint> = coins.values().filter_map(|c| c.outpoint.clone()).collect();
    let mut by_bytes = spends::named_at(conn, user_id, &indexed).await?.into_iter();
    for coin in coins.values_mut() {
        let by_bytes = coin.outpoint.is_some().then(|| by_bytes.next()).flatten();
        let by_bytes = by_bytes.into_iter().flatten();
        coin.by.extend(by_bytes.map(|(id, _)| id));
        line_of.extend(&coin.by);
    }
    let line = spends::line_from(conn, &line_of).await?;
    let members: BTreeSet<i64> = line.members.keys().copied().collect();
    let stood = stood_on(conn, &members).await?;
    let coins_of: Vec<&Coin> = coins.values().collect();
    let withheld = withheld_of_line(&line, &coins_of, &stood, as_they);
    Ok(Some(Judged {
        line,
        coins,
        stood,
        withheld,
    }))
}

impl Judged {
    /// A coin `id` spends that a mined one spends, and the txid of that one.
    fn spent_by_a_mined(&self, id: i64) -> Option<(&Outpoint, &str)> {
        // Of a `completed` one the change is offered, its proof checked or not.
        let mined = self.line.on_a_checked_proof(&self.stood).into_iter();
        let mined = self
            .line
            .with_what_it_is_built_on(mined.chain(self.line.mined()));
        let ours = self.coins.values().filter(|coin| coin.by.contains(&id));
        ours.into_iter().find_map(|coin| {
            let by = coin.by.iter().find(|by| **by != id && mined.contains(by))?;
            let txid = self.line.members.get(by)?.txid.as_deref()?;
            Some((coin.outpoint.as_ref()?, txid))
        })
    }

    /// THE PLACE KEPT: of `over` and what they are built on, and of the mined
    /// ones, whose proof may be taken back and what is built on which is not
    /// read here, each that is offered and shares a coin with another that
    /// stands. An action of the wallet is built on it, so it keeps its place from here on
    /// (`held_receipts`: beside the time of the first word, and gone when that
    /// goes, but not by a proof, which may be taken back). Nothing is written of
    /// one whose place is kept ahead of its rivals' already.
    async fn keep_places_on(&self, conn: &mut SqliteConnection, over: &[i64]) -> Result<()> {
        let mut mined = self.line.on_a_checked_proof(&self.stood);
        mined.extend(self.line.mined());
        let kept = |id: &i64| self.stood.get(id).and_then(|stood| stood.kept);
        let below = self.line.with_what_it_is_built_on(over.iter().copied());
        let mut keep: BTreeSet<i64> = BTreeSet::new();
        for coin in self.coins.values() {
            let by = coin.by.iter().filter(|by| self.line.stands(**by, &mined));
            let by: Vec<&i64> = by.collect();
            for id in by
                .iter()
                .filter(|id| below.contains(id) || mined.contains(id))
            {
                let first = by.iter().all(|by| by == id || kept(by) < kept(id));
                let offered = !self.withheld.contains_key(id);
                if by.len() > 1 && offered && !(first && kept(id).is_some()) {
                    keep.insert(**id);
                }
            }
        }
        super::held_receipts::keep_places_on(conn, &keep).await
    }
}

/// THE PLACES KEPT after a write in which `new` came to stand
/// ([`Judged::keep_places_on`]): each that is offered and that an action of the
/// wallet is built on, one of `new` or one that stood before.
async fn settle_places_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    as_they: AsThey<'_>,
) -> Result<Option<Judged>> {
    let Some(judged) = judged_on(conn, user_id, as_they).await? else {
        return Ok(None);
    };
    let over = judged.line.own_makers(&judged.stood);
    judged.keep_places_on(conn, &over).await?;
    Ok(Some(judged))
}

/// How a transaction stands beside the others that spend a coin it spends.
#[derive(Debug, Default, Clone, Copy)]
struct Stood {
    received: bool,
    /// When a node's word of it stood first; `None` where there is none.
    word: Option<i64>,
    /// Its proof was checked, one the store keeps for later included, which
    /// is not as deep as it asks (`beaten::proof_checked`).
    checked: bool,
    /// Its place was kept, as an action of the wallet is built on it; of two
    /// kept the later one is the one offered since.
    kept: Option<i64>,
}

/// [`Stood`] of each of `ids`.
async fn stood_on(conn: &mut SqliteConnection, ids: &BTreeSet<i64>) -> Result<HashMap<i64, Stood>> {
    let sql = format!(
        "SELECT t.transaction_id, t.is_outgoing = 0, {}, {}, {} \
         FROM json_each(?) asked CROSS JOIN transactions t ON t.transaction_id = asked.value",
        super::held_receipts::first_node_word("t.txid"),
        super::beaten::proof_checked("t.txid"),
        super::held_receipts::kept_place("t.txid")
    );
    type Row = (i64, bool, Option<i64>, bool, Option<i64>);
    let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
        .bind(serde_json::to_string(ids)?)
        .fetch_all(&mut *conn)
        .await?;
    let stood = rows.into_iter();
    Ok(stood
        .map(|(id, received, word, checked, kept)| {
            let stood = Stood {
                received,
                word,
                checked,
                kept,
            };
            (id, stood)
        })
        .collect())
}

/// The place of one that is not mined among those that spend its coins, the
/// least first: how far an action of the wallet built on it keeps it ahead;
/// whether it was received; whether no node was heard to have it, and when one
/// was; its row.
type Place = ((u8, i64), bool, bool, Option<i64>, i64);

impl Line {
    /// Those whose proof was checked, one kept for later too, and what they
    /// are built on.
    fn on_a_checked_proof(&self, stood: &HashMap<i64, Stood>) -> HashSet<i64> {
        let checked = stood.iter().filter(|(_, stood)| stood.checked);
        self.with_what_it_is_built_on(checked.map(|(id, _)| *id))
    }

    /// What the standing actions of the wallet's own spend an output of; and
    /// each `completed` one, since what is built on it is not read here: a proof
    /// this store has yet to check, or takes back, leaves what it is built on
    /// with the actions over it.
    fn own_makers(&self, stood: &HashMap<i64, Stood>) -> Vec<i64> {
        let mined = self.mined();
        let own = |by: &i64| stood.get(by).is_some_and(|stood| !stood.received);
        let spends = self.spends.iter();
        let spends = spends.filter(|(_, _, by)| own(by) && self.stands(*by, &mined));
        let makers = spends.map(|(maker, _, _)| *maker);
        let completed = self.members.iter().filter(|(_, m)| m.status == "completed");
        makers.chain(completed.map(|(id, _)| *id)).collect()
    }
}

/// WHICH ARE WITHHELD, THE ONE DEFINITION: of the transactions of `line`,
/// those that ended, those that lose one of `coins`, and what is built on
/// either, no further than a `completed` one. Each with the transaction that
/// holds the coin it, or what it is built on, lost: `None` under one that
/// ended.
///
/// THE ORDER: the mined ones, a proof the store keeps for later among what
/// shows them; one that a standing action of the wallet was built on while it
/// was offered, which keeps its place whatever is heard, started, brought or
/// brought back later ([`Judged::keep_places_on`]); the wallet's own actions; the received payments, the one whose node's word
/// stood earlier first and those with no word last; between equals the lower
/// row. Of the wallet's own actions the one a coin's row names has it,
/// whichever is older.
///
/// One is offered, and holds its coins, once what it is built on is offered
/// and each one ahead of it at its coins is withheld; one that finds a coin
/// held is withheld with what is built on it. So one is withheld only where
/// one that is offered holds a coin it spends, or where what it is built on
/// is withheld: a withheld one holds no coin. Where each of several waits for
/// another of them (one ahead of what it is built on), the first whose
/// ground is offered goes on.
fn withheld_of_line(
    line: &Line,
    coins: &[&Coin],
    stands_as: &HashMap<i64, Stood>,
    as_they: AsThey<'_>,
) -> BTreeMap<i64, Option<i64>> {
    let checked = line.on_a_checked_proof(stands_as);
    let mined: HashSet<i64> = line.mined().union(&checked).copied().collect();
    let stands = |id: &i64| line.stands(*id, &mined);
    let stood = |id: &i64| stands_as.get(id).copied().unwrap_or_default();

    let mut withheld = BTreeMap::new();
    let ended = line.members.iter();
    let ended = ended.filter(|(id, m)| m.status == "failed" && !stood(id).checked);
    for (id, _) in ended {
        withhold(line, *id, None, &checked, &mut withheld);
    }
    let mut spent: BTreeMap<i64, Vec<usize>> = BTreeMap::new();
    let mut holds: Vec<Option<i64>> = vec![None; coins.len()];
    for (at, coin) in coins.iter().enumerate() {
        for by in coin.by.iter().filter(|by| stands(by)) {
            if mined.contains(by) {
                holds[at].get_or_insert(*by);
            } else {
                spent.entry(*by).or_default().push(at);
            }
        }
    }
    // What each of them is built on, of those still to be judged.
    let mut ground: HashMap<i64, Vec<i64>> = HashMap::new();
    for id in spent.keys() {
        for above in built_over(line, *id, &checked) {
            if above != *id && spent.contains_key(&above) {
                ground.entry(above).or_default().push(*id);
            }
        }
    }
    let built_on = line.own_makers(stands_as).into_iter();
    let built_on = line.with_what_it_is_built_on(built_on);
    let place = |id: &i64| -> Place {
        let Stood {
            received,
            word,
            kept,
            ..
        } = stood(id);
        let word = word.filter(|_| received);
        let ahead = match (kept.filter(|_| built_on.contains(id)), as_they) {
            (Some(kept), _) => (0, kept.saturating_neg()),
            _ if !built_on.contains(id) => (3, 0),
            (None, AsThey::CameToStand(new) | AsThey::WereBrought(new)) if !new.contains(id) => {
                (1, 0)
            }
            (None, AsThey::WereBrought(_)) => (2, 0),
            _ => (3, 0),
        };
        (ahead, received, word.is_none(), word, *id)
    };
    let ahead = |other: &i64, id: &i64, at: usize| {
        let (theirs, ours) = (place(other), place(id));
        let own = !theirs.1 && !ours.1 && theirs.0 == ours.0;
        match coins[at].named.filter(|_| own) {
            Some(named) if named == *other => true,
            Some(named) if named == *id => false,
            _ => theirs < ours,
        }
    };
    let mut left: Vec<i64> = spent.keys().copied().collect();
    left.sort_by_key(place);
    let mut open: HashSet<i64> = left.iter().copied().collect();
    while !left.is_empty() {
        let mut waiting = Vec::new();
        let mut first_grounded = None;
        let mut moved = false;
        for id in left {
            if withheld.contains_key(&id) {
                open.remove(&id);
                moved = true;
                continue;
            }
            let ours = &spent[&id];
            if let Some(holder) = ours.iter().find_map(|at| holds[*at]) {
                withhold(line, id, Some(holder), &checked, &mut withheld);
                open.remove(&id);
                moved = true;
                continue;
            }
            // One withheld since is open no more.
            let is_open = |other: &i64| open.contains(other) && !withheld.contains_key(other);
            let grounded = !ground.get(&id).into_iter().flatten().any(is_open);
            let is_first = |at: &usize| {
                let others = coins[*at].by.iter().filter(|by| **by != id && is_open(by));
                !others.into_iter().any(|other| ahead(other, &id, *at))
            };
            if grounded && ours.iter().all(is_first) {
                for at in ours {
                    holds[*at] = Some(id);
                }
                open.remove(&id);
                moved = true;
                continue;
            }
            if grounded && first_grounded.is_none() {
                first_grounded = Some(id);
            }
            waiting.push(id);
        }
        if let Some(id) = first_grounded.filter(|_| !moved) {
            for at in &spent[&id] {
                holds[*at] = Some(id);
            }
            open.remove(&id);
            waiting.retain(|other| *other != id);
        } else if !moved {
            // None of them stands on ground: a ring of parents, which no
            // bytes make.
            for id in &waiting {
                withhold(line, *id, None, &checked, &mut withheld);
            }
            break;
        }
        left = waiting;
    }
    withheld
}

/// `id` and what is built on it, no further than one `completed` or of
/// `checked`.
fn built_over(line: &Line, id: i64, checked: &HashSet<i64>) -> BTreeSet<i64> {
    let mut over = BTreeSet::new();
    let mut next = vec![id];
    while let Some(id) = next.pop() {
        if over.insert(id) {
            let built = line.children(id).map(|(_, by)| by);
            let open = |by: &i64| {
                let word = line.members.get(by).map(|m| m.status.as_str());
                word.is_some_and(|word| word != "completed") && !checked.contains(by)
            };
            next.extend(built.filter(open));
        }
    }
    over
}

/// Puts `id` in `withheld`, for `holder`, and what is built on it.
fn withhold(
    line: &Line,
    id: i64,
    holder: Option<i64>,
    checked: &HashSet<i64>,
    withheld: &mut BTreeMap<i64, Option<i64>>,
) {
    for id in built_over(line, id, checked) {
        withheld.entry(id).or_insert(holder);
    }
}

/// The condition, over `outputs o`, that leaves `withheld` out: no text at
/// all where nothing is, so an ordinary wallet's queries are as they were.
pub(crate) fn leaving_out(withheld: &[i64]) -> String {
    if withheld.is_empty() {
        return String::new();
    }
    let ids: Vec<String> = withheld.iter().map(i64::to_string).collect();
    format!("AND o.output_id NOT IN ({})", ids.join(","))
}

/// The SQL condition "the transaction `t` is among `withheld`".
pub(crate) fn withheld_of(withheld: &Makers) -> String {
    if withheld.is_empty() {
        return "0".to_string();
    }
    let ids: Vec<String> = withheld.keys().map(i64::to_string).collect();
    format!("t.transaction_id IN ({})", ids.join(","))
}

/// Which of `ids` are shown to be in the chain by a transaction built on
/// them: some descendant `completed` on a proof this store checked.
pub(crate) async fn shown_mined_on(
    conn: &mut SqliteConnection,
    ids: &[i64],
) -> Result<HashSet<i64>> {
    let line = spends::built_on(conn, ids).await?;
    let shown = line.shown();
    let by_another = |id: &i64| line.shown_by_another(*id, &shown);
    Ok(ids.iter().copied().filter(by_another).collect())
}

/// [`shown_mined_on`] of any row of `txid`.
pub(crate) async fn shown_mined_txid_on(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    let rows: Vec<i64> =
        sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_all(&mut *conn)
            .await?;
    Ok(!rows.is_empty() && !shown_mined_on(conn, &rows).await?.is_empty())
}

/// A coin of the wallet that a transaction spends, as its row reads.
#[derive(Debug)]
struct Input {
    output_id: i64,
    outpoint: Outpoint,
    spendable: bool,
    spent_by: Option<i64>,
    /// The spender the row names, not ended.
    held: bool,
    maker_status: String,
}

/// The coins of `user_id` at the outpoints `?1`, `[txid, vout]` each, found by
/// its maker's txid (`idx_transactions_txid`, then the outputs' own key), each
/// with its maker. One the store holds no row of is `shared` where two
/// transactions name it by the index of inputs, which holds what the one asked
/// for spends, or an action not signed yet names it ([`named_unsigned`]); and
/// `recorded` says
/// whether the store holds any record. All of it is asked here, in one pass
/// that answers no row where there is nothing to say: every payment asks it
/// and nearly always there is not.
const INPUTS_SQL: &str = concat!(
    "SELECT c.key AS at, o.output_id, o.spendable, o.spent_by, COALESCE(by.status <> 'failed', 0) AS held, \
           maker.transaction_id AS maker, maker.txid AS maker_txid, maker.status AS maker_status, \
           EXISTS (SELECT 1 FROM monitor_events WHERE event = 'inputHeldByAnother') AS recorded, \
           o.output_id IS NULL AND ( \
             EXISTS (SELECT 1 FROM tx_inputs i \
               WHERE i.source_txid = c.value ->> 0 AND i.source_vout = c.value ->> 1 \
                 AND i.vin IS NOT NULL LIMIT 1 OFFSET 1) \
             OR EXISTS (SELECT 1 FROM (SELECT 1) ",
    named_unsigned!("c.value ->> 0", "(c.value ->> 1)"),
    ")) AS shared \
    FROM json_each(?1) c \
    LEFT JOIN transactions maker \
      ON maker.txid IN (c.value ->> 0, upper(c.value ->> 0)) AND +maker.user_id = ?2 \
    LEFT JOIN outputs o ON o.transaction_id = maker.transaction_id AND o.vout = c.value ->> 1 \
      AND +o.user_id = ?2 \
    LEFT JOIN transactions by ON by.transaction_id = o.spent_by \
    WHERE recorded OR o.output_id IS NOT NULL OR maker.status <> 'completed' OR shared"
);

/// What a transaction spends, as the store holds it.
#[derive(Debug, Default)]
struct Spends {
    /// The coins the store holds a row of.
    held: Vec<Input>,
    /// Those it holds none of that another transaction names too.
    outside: Vec<Outpoint>,
    /// The makers of its coins that are not `completed`, whether a coin has a
    /// row or is a stranger's, by row, each with its txid and its word.
    makers: BTreeMap<i64, (String, String)>,
    /// Whether the store holds any record of a coin two want.
    recorded: bool,
}

/// What each of `txs` spends of `user_id`, in their order.
async fn inputs_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    txs: &[&bsv_rs::transaction::Transaction],
) -> Result<Vec<Spends>> {
    let mut of = Vec::new();
    let mut coins: Vec<Outpoint> = Vec::new();
    for (at, tx) in txs.iter().enumerate() {
        coins.extend(inputs_of(tx));
        of.resize(coins.len(), at);
    }
    let mut spends: Vec<Spends> = txs.iter().map(|_| Spends::default()).collect();
    let At {
        rows,
        mut shared,
        makers,
        recorded,
    } = rows_at(conn, user_id, &coins).await?;
    for spends in &mut spends {
        // Of one that names no coin nothing was asked.
        spends.recorded = recorded || coins.is_empty();
    }
    for (at, id, txid, status) in makers {
        spends[of[at]].makers.insert(id, (txid, status));
    }
    for (at, input) in rows {
        shared.remove(&at);
        spends[of[at]].held.push(input);
    }
    for at in shared {
        spends[of[at]].outside.push(coins[at].clone());
    }
    Ok(spends)
}

/// What the store holds at some coins, each by its place among them.
#[derive(Default)]
struct At {
    rows: Vec<(usize, Input)>,
    /// Those with no row that another transaction names too.
    shared: BTreeSet<usize>,
    /// The makers that are not `completed`: row, txid, word.
    makers: Vec<(usize, i64, String, String)>,
    recorded: bool,
}

/// [`At`] of `coins`, of the rows of `user_id`.
async fn rows_at(conn: &mut SqliteConnection, user_id: i64, coins: &[Outpoint]) -> Result<At> {
    let rows = sqlx::query(INPUTS_SQL)
        .bind(serde_json::to_string(coins)?)
        .bind(user_id)
        .fetch_all(&mut *conn)
        .await?;
    let mut found = At::default();
    for row in rows {
        let at = fits::<usize>("the coins asked for", "key", get(&row, "at")?)?;
        found.recorded = get(&row, "recorded")?;
        if get(&row, "shared")? {
            found.shared.insert(at);
        }
        if let Some(maker) = get::<Option<i64>>(&row, "maker")? {
            let word: String = get(&row, "maker_status")?;
            if word != "completed" {
                let maker = (at, maker, get(&row, "maker_txid")?, word);
                found.makers.push(maker);
            }
        }
        let Some(output_id) = get(&row, "output_id")? else {
            continue;
        };
        let input = Input {
            output_id,
            outpoint: coins[at].clone(),
            spendable: flag(&row, "spendable")?,
            spent_by: get(&row, "spent_by")?,
            held: get(&row, "held")?,
            maker_status: get(&row, "maker_status")?,
        };
        found.rows.push((at, input));
    }
    found.rows.sort_by_key(|(at, _)| *at);
    Ok(found)
}

/// The coins of the wallet that `tx`, the bytes the action `id` is about to
/// be stored with, spends: one that another transaction which stands holds by
/// its row, or spends by its bytes, refuses `tx`; one still free is the
/// action's from here on.
pub(crate) async fn take_inputs_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    id: i64,
    tx: bsv_rs::transaction::Transaction,
) -> Result<()> {
    let inputs = inputs_on(conn, user_id, &[&tx]).await?.remove(0).held;
    let coins: Vec<Outpoint> = inputs.iter().map(|i| i.outpoint.clone()).collect();
    let spenders = spends::who_spends(conn, user_id, &coins, Some(id)).await?;
    for (input, spenders) in inputs.iter().zip(spenders) {
        let holder = input.spent_by.filter(|by| input.held && *by != id);
        let signed = spenders.iter().find(|spender| spender.signed);
        if let Some(by) = signed.map(|spender| spender.transaction_id).or(holder) {
            let reference: String =
                sqlx::query_scalar("SELECT reference FROM transactions WHERE transaction_id = ?")
                    .bind(by)
                    .fetch_one(&mut *conn)
                    .await?;
            let (txid, vout) = &input.outpoint;
            return Err(Error::ValidationError(format!(
                "the input {txid}.{vout} is spent by another action of this wallet (reference {reference})"
            )));
        }
        if input.spendable {
            sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE output_id = ?")
                .bind(id)
                .bind(input.output_id)
                .execute(&mut *conn)
                .await?;
        }
    }
    Ok(())
}

/// THE ONE FUNCTION OF A TRANSACTION THAT COMES TO STAND, called at the end
/// of each write that moves a row of `txid` from an ended word to one that
/// stands, stores a new row that stands, or completes one: a take (a status
/// frame, a post's answer, the unfail task), a checked proof, a row a sync
/// brings, a payment received. For each row of the txid that stands, each
/// coin it spends that another standing transaction spends too, the wallet's
/// or a stranger's, or whose maker is ended, is recorded for it, and for each
/// of the others. A row
/// `completed` on a checked proof then shows its parents
/// ([`show_parents_on`]). One that ended and whose proof is checked, which the
/// store keeps for later, stands from then on (`proven_txs`).
pub(crate) async fn record_standing_on(
    conn: &mut SqliteConnection,
    txid: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let rows = format!(
        "SELECT transaction_id, user_id, status FROM transactions t \
         WHERE txid = ? AND (status <> 'failed' OR {})",
        super::beaten::proof_checked("t.txid")
    );
    let rows: Vec<(i64, i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(rows))
        .bind(txid)
        .fetch_all(&mut *conn)
        .await?;
    if rows.is_empty() {
        return Ok(());
    }
    let Some(tx) = super::abort_recovery::held_transaction_on(conn, txid).await? else {
        return Ok(());
    };
    for (id, user_id, status) in rows {
        let spends = inputs_on(conn, user_id, &[&tx]).await?.remove(0);
        let standing = Standing {
            id,
            txid: txid.to_string(),
            status,
            spends,
        };
        record_rows_on(conn, user_id, vec![standing], false, now).await?;
    }
    Ok(())
}

/// [`record_standing_on`] for the rows a sync brought or whose coins it
/// brought, `(id, txid, status)` each that stands: each coin they spend that
/// is free is closed as spent by one that spends it. Answers the txids of those
/// `completed` on a proof this store has yet to check and that would show a
/// parent.
pub(crate) async fn record_brought_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    rows: Vec<(i64, String, String)>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<String>> {
    let mut held = Vec::new();
    for row in rows {
        if let Some(tx) = super::abort_recovery::held_transaction_on(conn, &row.1).await? {
            held.push((row, tx));
        }
    }
    let txs: Vec<_> = held.iter().map(|(_, tx)| tx).collect();
    let spends = inputs_on(conn, user_id, &txs).await?;
    let inputs = spends.iter().flat_map(|spends| &spends.held);
    let coins: Vec<i64> = inputs.map(|i| i.output_id).collect();
    super::stored_spenders::close_if_spent_here(conn, &coins, None).await?;
    let standing = held.into_iter().zip(spends);
    let standing = standing.map(|(((id, txid, status), _), spends)| Standing {
        id,
        txid,
        status,
        spends,
    });
    record_rows_on(conn, user_id, standing.collect(), true, now).await
}

/// A row that stands, and what it spends.
struct Standing {
    id: i64,
    txid: String,
    status: String,
    spends: Spends,
}

async fn record_rows_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    standing: Vec<Standing>,
    brought: bool,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<String>> {
    let spending: Vec<(i64, &Input)> = standing
        .iter()
        .flat_map(|row| row.spends.held.iter().map(|input| (row.id, input)))
        .collect();
    // Nearly always there is no record, and none is made: then nothing else
    // here has anything to settle, and nothing more is asked.
    let mut recorded = standing.iter().any(|row| row.spends.recorded);
    recorded |= record_inputs_of(conn, user_id, &spending, now).await?;
    let outside = standing.iter().flat_map(|row| {
        let coins = row.spends.outside.iter();
        coins.map(|coin| (row.id, coin.clone()))
    });
    recorded |= record_outside_on(conn, user_id, outside.collect(), now).await?;
    // One that ended and stands again: what is built on it stands on ground.
    let ids: Vec<i64> = standing.iter().map(|row| row.id).collect();
    if recorded {
        drop_settled_on(conn, &ids, &[]).await?;
        let completed = standing.iter().filter(|row| row.status == "completed");
        let completed: Vec<i64> = completed.map(|row| row.id).collect();
        super::held_receipts::settle_first_node_words_on(conn, &completed).await?;
    }
    let mut to_check = Vec::new();
    for row in standing {
        if row.status != "completed" || row.spends.makers.is_empty() {
            continue;
        }
        if has_checked_proof(conn, &row.txid).await? {
            recorded |= show_parents_on(conn, user_id, row.spends.makers, now).await?;
        } else {
            to_check.push(row.txid);
        }
    }
    // What stood already and is built on keeps its place beside these; so does
    // what one of these is built on, and one that is mined now.
    let as_they = if brought {
        AsThey::WereBrought(&ids)
    } else {
        AsThey::CameToStand(&ids)
    };
    if recorded {
        settle_places_on(conn, user_id, as_they).await?;
    }
    Ok(to_check)
}

async fn has_checked_proof(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    let checked = super::held_receipts::checked_proof_condition("?1");
    Ok(
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {checked}")))
            .bind(txid)
            .fetch_one(&mut *conn)
            .await?,
    )
}

/// The records of each of `spending`, a transaction that stands and a coin
/// its bytes spend, and those of each other that stands and spends that coin:
/// by its bytes, or, with none yet, as the coin's row names it. Answers whether
/// there is any.
async fn record_inputs_of(
    conn: &mut SqliteConnection,
    user_id: i64,
    spending: &[(i64, &Input)],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    let mut any = false;
    let coins: Vec<Outpoint> = spending.iter().map(|(_, i)| i.outpoint.clone()).collect();
    let spenders = spends::who_spends(conn, user_id, &coins, None).await?;
    for ((id, input), spenders) in spending.iter().zip(spenders) {
        let holder = input.spent_by.filter(|_| input.held);
        let others: BTreeSet<i64> = spenders
            .iter()
            .map(|spender| spender.transaction_id)
            .chain(holder)
            .filter(|other| other != id)
            .collect();
        if !others.is_empty() || input.maker_status == "failed" {
            any = true;
            record_on(conn, *id, input.output_id, now).await?;
        }
        for other in others {
            record_on(conn, other, input.output_id, now).await?;
        }
    }
    Ok(any)
}

/// The records of `spending`, every transaction of `user_id` that stands and
/// spends a coin another one spends too, each with the coin: of a coin with a
/// row by its row, else by its place.
pub(crate) async fn record_shared_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    mut spending: Vec<(i64, Outpoint)>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let coins: BTreeSet<Outpoint> = spending.iter().map(|(_, coin)| coin.clone()).collect();
    let coins: Vec<Outpoint> = coins.into_iter().collect();
    let rows = rows_at(conn, user_id, &coins).await?.rows;
    let rows: HashMap<Outpoint, i64> = rows
        .into_iter()
        .map(|(_, input)| (input.outpoint, input.output_id))
        .collect();
    for (id, coin) in &spending {
        if let Some(output_id) = rows.get(coin) {
            record_on(conn, *id, *output_id, now).await?;
        }
    }
    spending.retain(|(_, coin)| !rows.contains_key(coin));
    record_outside_on(conn, user_id, spending, now).await?;
    settle_places_on(conn, user_id, AsThey::WereBrought(&[])).await?;
    Ok(())
}

/// The records of the action `id`, not signed yet, that spends `coins` from
/// outside the store ([`record_outside_on`]); what is built on already keeps its
/// place beside it. One of them that a mined transaction of the wallet spends
/// is gone, and refuses the action by name: it could never be mined, and may
/// be paid for with what that one made, whose bundle ends at a proof and does
/// not show it.
pub(crate) async fn record_started_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    id: i64,
    coins: Vec<Outpoint>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let spending = coins.into_iter().map(|coin| (id, coin)).collect();
    if record_outside_on(conn, user_id, spending, now).await? {
        let judged = settle_places_on(conn, user_id, AsThey::CameToStand(&[id])).await?;
        let gone = judged
            .as_ref()
            .and_then(|judged| judged.spent_by_a_mined(id));
        if let Some(((txid, vout), by)) = gone {
            return Err(Error::ValidationError(format!(
                "the input {txid}.{vout} is spent by {by}, which is mined"
            )));
        }
    }
    Ok(())
}

/// The records of each of `spending`, a transaction that stands and a coin it
/// spends THAT THE STORE HOLDS NO ROW OF, and those of each other that stands
/// and spends that coin, by the index of inputs. What two of them share is
/// recorded by one coin: a second says nothing more of the two. Answers whether
/// any is new.
async fn record_outside_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    spending: Vec<(i64, Outpoint)>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    let Some((first, _)) = spending.first() else {
        return Ok(false);
    };
    // Of one alone the others are asked for: nearly always there is none.
    let alone = Some(*first).filter(|first| spending.iter().all(|(id, _)| id == first));
    let (ids, coins): (Vec<i64>, Vec<Outpoint>) = spending.into_iter().unzip();
    let spenders = spends::who_spends(conn, user_id, &coins, alone).await?;
    let mut told: HashSet<(i64, i64)> = HashSet::new();
    let mut records: BTreeSet<String> = BTreeSet::new();
    for ((id, coin), spenders) in ids.into_iter().zip(&coins).zip(spenders) {
        let others = spenders.iter().map(|spender| spender.transaction_id);
        let others: BTreeSet<i64> = others.filter(|other| *other != id).collect();
        let mut new = false;
        for other in &others {
            new |= told.insert((id.min(*other), id.max(*other)));
        }
        if new {
            let who = others.into_iter().chain([id]);
            records.extend(
                who.map(|who| {
                    serde_json::json!({ "transactionId": who, "coin": coin }).to_string()
                }),
            );
        }
    }
    if records.is_empty() {
        return Ok(false);
    }
    let written = sqlx::query(
        "INSERT INTO monitor_events (event, details, created_at, updated_at) \
         SELECT ?1, value, ?3, ?3 FROM json_each(?2) WHERE value NOT IN \
           (SELECT details FROM monitor_events WHERE event = ?1 AND details IS NOT NULL)",
    )
    .bind(CONTESTED_INPUT_EVENT)
    .bind(serde_json::to_string(&records)?)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    Ok(written.rows_affected() > 0)
}

/// THE PARENTS OF A MINED CHILD, `makers`, those of its coins that are not
/// `completed`: each was in the chain ahead of the child, and so was each one that
/// is built on. Its coins are spent,
/// whatever ended it: those free are closed as spent by it, and one another
/// payment holds is recorded, so that payment's change is withheld. Its
/// word stays; its own proof is asked for ([`ask_for_proof_on`]) and
/// completes it, as any ended transaction with a checked proof.
///
/// THE CHILD'S OWN CHANGE is offered from here on, and does not wait for
/// its parents' proofs: the checked proof is evidence that its outputs
/// exist, and evidence outranks what the wallet did to a parent. (The other
/// choice, to withhold it until each parent is proven too, would keep money
/// back that the chain has already shown.)
///
/// Answers whether a record was made.
async fn show_parents_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    makers: BTreeMap<i64, (String, String)>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    let mut seen = HashSet::new();
    let mut recorded = false;
    let mut to_show: Vec<(i64, (String, String))> = makers.into_iter().collect();
    while let Some((maker, (txid, was))) = to_show.pop() {
        if !seen.insert(maker) {
            continue;
        }
        // Of bytes the store does not hold, or that are not this
        // transaction's, nothing is known to be spent, and a proof of it
        // could not be stored.
        let Some(tx) = super::abort_recovery::held_transaction_on(conn, &txid).await? else {
            continue;
        };
        ask_for_proof_on(conn, &txid, now).await?;
        let tx = [&tx];
        let mut spends = inputs_on(conn, user_id, &tx).await?.remove(0);
        // One not ended holds its coins as a rule, and to mark them passes
        // over every coin of the store: asked for only where one is not held.
        if spends
            .held
            .iter()
            .any(|i| i.spendable || i.spent_by.is_none())
        {
            super::abort_recovery::remark_inputs_spent_on(conn, &txid, &[], now).await?;
            spends = inputs_on(conn, user_id, &tx).await?.remove(0);
        }
        let held = spends.held.iter().map(|i| (maker, i));
        recorded |= record_inputs_of(conn, user_id, &held.collect::<Vec<_>>(), now).await?;
        let outside = spends.outside.into_iter().map(|coin| (maker, coin));
        recorded |= record_outside_on(conn, user_id, outside.collect(), now).await?;
        tracing::warn!(
            txid = %txid,
            was = %was,
            marker = "parent_shown_by_mined_child",
            "a transaction built on this one is proven: its coins are spent and its own proof is asked for"
        );
        to_show.extend(spends.makers);
    }
    Ok(recorded)
}

/// Puts the request of `txid` where the proof task asks at its own pace,
/// `unmined`, until a proof is stored: a fetch, never a post (the send task
/// reads no such request). One that is asked already keeps its word and its
/// count; a purged one is made again from the bytes the store holds.
pub(crate) async fn ask_for_proof_on(
    conn: &mut SqliteConnection,
    txid: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'unmined', attempts = 0, updated_at = ?1 \
         WHERE txid = ?2 AND status NOT IN \
           ('completed', 'unmined', 'unknown', 'callback', 'unconfirmed')",
    )
    .bind(now)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "INSERT INTO proven_tx_reqs \
           (txid, status, attempts, notified, history, notify, raw_tx, created_at, updated_at) \
         SELECT txid, 'unmined', 0, 0, '{}', '{}', raw_tx, ?1, ?1 FROM transactions \
         WHERE txid = ?2 AND length(raw_tx) > 0 \
           AND NOT EXISTS (SELECT 1 FROM proven_tx_reqs WHERE txid = ?2) LIMIT 1",
    )
    .bind(now)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// THE RECORDS OF TRANSACTIONS THAT END, `ids`, in the write that ends them
/// (`ended_line::end_on`, its one caller): their own go (they are written
/// again if one comes to stand again), and each transaction that stands on one
/// of their outputs is recorded, whose change is withheld from here on. `line`
/// is what is built on them, and says already that they have ended.
pub(crate) async fn record_ended_with(
    conn: &mut SqliteConnection,
    line: &Line,
    ids: &[i64],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let gone: Vec<String> = sqlx::query_scalar(
        "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother' \
         AND CASE WHEN json_valid(details) THEN json_extract(details, '$.transactionId') END \
             IN (SELECT value FROM json_each(?)) RETURNING details",
    )
    .bind(serde_json::to_string(ids)?)
    .fetch_all(&mut *conn)
    .await?;
    record_standing_over(conn, line, ids, now).await?;
    if !gone.is_empty() {
        super::held_receipts::settle_first_node_words_on(conn, ids).await?;
        super::held_receipts::give_up_places_on(conn, ids).await?;
        drop_settled_on(conn, &[], &gone).await?;
    }
    // It may be the last one whose bytes could not be read.
    super::unread_bytes::one_ended_on(conn).await
}

/// Each transaction that stands on an output of one of `ids`, which have
/// ended, is recorded. `line` is what is built on them. Called in the write
/// that ends them, and at the opening of a store for those an earlier version
/// ended with no record (`ended_roots`).
pub(crate) async fn record_standing_over(
    conn: &mut SqliteConnection,
    line: &Line,
    ids: &[i64],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let mined = line.mined();
    for id in ids {
        for (vout, child) in line.children(*id) {
            if !line.stands(child, &mined) {
                continue;
            }
            let coin: Option<i64> = sqlx::query_scalar(
                "SELECT output_id FROM outputs WHERE transaction_id = ?1 \
                 AND (vout = ?2 OR (?2 IS NULL AND spent_by = ?3))",
            )
            .bind(id)
            .bind(vout)
            .bind(child)
            .fetch_optional(&mut *conn)
            .await?;
            if let Some(coin) = coin {
                record_on(conn, child, coin, now).await?;
            }
        }
    }
    Ok(())
}

/// The records, by row: the transaction, its user, whether it stands and has
/// bytes, the first word of its note; the coin as [`RECORDED_SQL`] reads it;
/// whether its maker is ended.
const TO_SETTLE_SQL: &str = "\
    WITH record(id, details) AS (SELECT event_id, CASE WHEN json_valid(details) THEN details END \
      FROM monitor_events WHERE event = 'inputHeldByAnother') \
    SELECT record.id, t.transaction_id AS tx, t.user_id, \
           t.status <> 'failed' OR EXISTS (SELECT 1 FROM proof_root_checks c WHERE c.txid = t.txid) AS stands, \
           COALESCE(length(t.raw_tx), 0) = 0 AND t.proven_tx_id IS NULL AS unsigned, \
           o.spent_by, maker.transaction_id AS maker, COALESCE(maker.status = 'failed', 0) AS over, \
           COALESCE(o.vout, json_extract(details, '$.coin[1]')) AS vout, record.details, \
           lower(COALESCE(NULLIF(o.txid, ''), maker.txid, json_extract(details, '$.coin[0]'))) AS source \
    FROM record CROSS JOIN transactions t \
        ON t.transaction_id = json_extract(details, '$.transactionId') \
      LEFT JOIN outputs o ON o.output_id = json_extract(details, '$.outputId') \
      LEFT JOIN transactions maker ON maker.transaction_id = o.transaction_id";

/// THE RECORDS THAT SAY NOTHING ANY MORE GO, in the write that settles them:
/// those of the coins that the records `gone`, of transactions that ended,
/// named, and those of the coins that `back`, which stand again, made. A
/// record stays while two that stand want its coin, or while the coin's maker
/// is ended; and that of an action not signed yet whose coin's row does not
/// name it, which says alone that the action holds it
/// ([`unsigned_holders_on`]). With the last record of a transaction goes the
/// time kept of its first word.
async fn drop_settled_on(conn: &mut SqliteConnection, back: &[i64], gone: &[String]) -> Result<()> {
    struct Record {
        id: i64,
        tx: i64,
        stands: bool,
        alone: bool,
    }
    #[derive(Default)]
    struct Wanted {
        records: Vec<Record>,
        holder: Option<i64>,
        over: bool,
        touched: bool,
    }
    let any: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {ANY_RECORD}")))
        .fetch_one(&mut *conn)
        .await?;
    if !any {
        return Ok(());
    }
    // What a record names beside its transaction: a coin's row or its place.
    let named = |details: &str| -> Option<(Option<i64>, Option<Outpoint>)> {
        let details: serde_json::Value = serde_json::from_str(details).ok()?;
        let place = serde_json::from_value(details["coin"].clone()).ok();
        Some((details["outputId"].as_i64(), place))
    };
    let gone: HashSet<_> = gone.iter().filter_map(|details| named(details)).collect();
    let rows = sqlx::query(TO_SETTLE_SQL).fetch_all(&mut *conn).await?;
    let mut coins: BTreeMap<(i64, Outpoint), Wanted> = BTreeMap::new();
    // How many records each transaction has.
    let mut held: HashMap<i64, usize> = HashMap::new();
    for row in &rows {
        let tx: i64 = get(row, "tx")?;
        let count = held.entry(tx).or_default();
        *count = count.saturating_add(1);
        let vout = whole(row, "vout")?.and_then(|vout| u32::try_from(vout).ok());
        // Of a coin whose row says no place, who else spends it is not known.
        let (Some(source), Some(vout)) = (get::<Option<String>>(row, "source")?, vout) else {
            continue;
        };
        let holder: Option<i64> = get(row, "spent_by")?;
        let details: String = get(row, "details")?;
        let is_gone = named(&details).is_some_and(|coin| gone.contains(&coin))
            || gone.contains(&(None, Some((source.clone(), vout))));
        let is_back = get::<Option<i64>>(row, "maker")?.is_some_and(|by| back.contains(&by));
        let coin = coins
            .entry((get(row, "user_id")?, (source, vout)))
            .or_default();
        coin.touched |= is_gone || is_back;
        coin.over |= get::<bool>(row, "over")?;
        coin.holder = coin.holder.or(holder);
        coin.records.push(Record {
            id: get(row, "id")?,
            tx,
            stands: get(row, "stands")?,
            alone: get::<bool>(row, "unsigned")? && holder != Some(tx),
        });
    }
    coins.retain(|_, coin| coin.touched && !coin.over && !coin.records.iter().any(|r| r.alone));
    let mut dropped: Vec<i64> = Vec::new();
    let mut settled: Vec<i64> = Vec::new();
    for ((user_id, outpoint), coin) in coins {
        let by_bytes = spends::who_spends(conn, user_id, &[outpoint], None).await?;
        let by_bytes = by_bytes.iter().flatten().map(|s| s.transaction_id);
        let mut wanted_by: BTreeSet<i64> = by_bytes.collect();
        let recorded = coin.records.iter().filter(|r| r.stands);
        wanted_by.extend(recorded.map(|r| r.tx));
        if let Some(holder) = coin.holder.filter(|by| !wanted_by.contains(by)) {
            let stands = "SELECT EXISTS (SELECT 1 FROM transactions \
                          WHERE transaction_id = ? AND status <> 'failed')";
            let stands = sqlx::query_scalar(stands).bind(holder);
            if stands.fetch_one(&mut *conn).await? {
                wanted_by.insert(holder);
            }
        }
        if wanted_by.len() > 1 {
            continue;
        }
        for record in coin.records {
            dropped.push(record.id);
            if let Some(left) = held.get_mut(&record.tx) {
                *left = left.saturating_sub(1);
                if *left == 0 {
                    settled.push(record.tx);
                }
            }
        }
    }
    if dropped.is_empty() {
        return Ok(());
    }
    sqlx::query("DELETE FROM monitor_events WHERE event_id IN (SELECT value FROM json_each(?))")
        .bind(serde_json::to_string(&dropped)?)
        .execute(&mut *conn)
        .await?;
    super::held_receipts::settle_first_node_words_on(conn, &settled).await?;
    super::held_receipts::give_up_places_on(conn, &settled).await
}

/// The coin `output_id` names another spender than `holder`, or none, after a
/// row a sync brought: recorded for `holder`, which spends it still. For one
/// with no bytes yet nothing else says so ([`unsigned_holders_on`]).
pub(crate) async fn record_displaced_on(
    conn: &mut SqliteConnection,
    holder: i64,
    output_id: i64,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let stands: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM transactions WHERE transaction_id = ? AND status <> 'failed')",
    )
    .bind(holder)
    .fetch_one(&mut *conn)
    .await?;
    if stands {
        record_on(conn, holder, output_id, now).await?;
    }
    Ok(())
}

/// By coin of `outputs`, the transaction with no bytes yet (an action not
/// signed), but `except`, that stands and holds it as the records have it,
/// where the coin's row names no other that stands: what such a one spends is
/// in no index.
pub(crate) async fn unsigned_holders_on(
    conn: &mut SqliteConnection,
    outputs: &[i64],
    except: Option<i64>,
) -> Result<HashMap<i64, i64>> {
    let rows: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT o.output_id, MIN(t.transaction_id) FROM monitor_events e \
         CROSS JOIN transactions t ON t.transaction_id = \
           CASE WHEN json_valid(e.details) THEN json_extract(e.details, '$.transactionId') END \
         CROSS JOIN outputs o ON o.output_id = \
           CASE WHEN json_valid(e.details) THEN json_extract(e.details, '$.outputId') END \
         LEFT JOIN transactions h ON h.transaction_id = o.spent_by \
         WHERE e.event = 'inputHeldByAnother' \
           AND t.transaction_id IS NOT ?2 AND t.status <> 'failed' \
           AND COALESCE(length(t.raw_tx), 0) = 0 AND t.proven_tx_id IS NULL \
           AND (h.transaction_id IS NULL OR h.transaction_id IS ?2 OR h.status = 'failed') \
           AND o.output_id IN (SELECT value FROM json_each(?1)) \
         GROUP BY o.output_id",
    )
    .bind(serde_json::to_string(outputs)?)
    .bind(except)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows.into_iter().collect())
}

/// One record, once: `transaction_id` stands and spends `output_id`, which
/// another holds or whose maker is ended.
pub(crate) async fn record_on(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    output_id: i64,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let details =
        serde_json::json!({ "transactionId": transaction_id, "outputId": output_id }).to_string();
    sqlx::query(
        "INSERT INTO monitor_events (event, details, created_at, updated_at) \
         SELECT ?1, ?2, ?3, ?3 WHERE NOT EXISTS \
           (SELECT 1 FROM monitor_events WHERE event = ?1 AND details = ?2)",
    )
    .bind(CONTESTED_INPUT_EVENT)
    .bind(details)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

#[cfg(test)]
#[path = "contested_change_tests.rs"]
mod tests;
