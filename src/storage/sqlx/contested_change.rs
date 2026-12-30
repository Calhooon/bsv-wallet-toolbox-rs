//! WHICH CHANGE IS WITHHELD: that of a standing payment only one side of
//! whose coin can be mined, and that of one built on an ended payment.
//!
//! Two transactions of the wallet that both stand and spend one coin cannot
//! both be mined, whether or not the wallet holds a row of the coin. Offering
//! the change of both would count one coin twice, and a payment funded by the
//! loser's change is lost with it. So they are walked in the one order of
//! [`withheld_of_line`], and one is offered where it shares no coin with one
//! offered before it: the mined ones first, then the wallet's own actions
//! (the one the coin's row names, else the oldest), then the received
//! payments by the node's word that stood first
//! (`held_receipts::first_node_word`), those with none last, the lower row
//! ahead between equals. In the same way what is built on a transaction that
//! is ended is not offered while that one is, whatever a mined sibling shows
//! of it: a mined child says nothing of the others. What is built on a
//! withheld change is withheld with it. Both stop at a transaction that is
//! `completed`. Of a received payment every output is withheld, one kept in a
//! basket too; of an action of the wallet's its change, and an action that
//! names another output of it is refused ([`withheld_by_maker_on`]).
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
//! `monitor_events` row for each transaction and coin that may be withheld.
//! Everything else is read when a coin is looked for
//! ([`withheld_change_on`]), so nothing has to be opened again and no
//! provider is asked. A store with no such row pays one seek of an index.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use sqlx::SqliteConnection;

use super::competitor_proof::inputs_of;
use super::spends::{self, Line, Outpoint};
use crate::error::{Error, Result};
use crate::storage::sqlx::stored_rows::{fits, flag, get, whole};

/// The `monitor_events` name of the record. Its details:
/// `{"transactionId":<a transaction that stands>,"outputId":<a coin it
/// spends, which another holds or whose maker is ended>}`; for a coin the
/// store holds no row of `"coin":[<its txid>,<its number>]` in the place of
/// `outputId`. Neither purge deletes it; the end of the transaction does.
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
    WHERE o.user_id = ?1 AND pair.tx IS NOT NULL \
    UNION ALL SELECT pair.tx, NULL, NULL, pair.vout, NULL, pair.source \
    FROM pair CROSS JOIN transactions t ON t.transaction_id = pair.tx \
    WHERE t.user_id = ?1 AND pair.source IS NOT NULL";

/// The free change of the user `?1` that the transactions `?2` made, and
/// every free output of those of them that are received payments.
const FREE_CHANGE_SQL: &str = "\
    SELECT o.output_id FROM json_each(?2) made \
      CROSS JOIN transactions t ON t.transaction_id = made.value \
      CROSS JOIN outputs o ON o.transaction_id = made.value \
    WHERE o.user_id = ?1 AND (o.change = 1 OR t.is_outgoing = 0) AND +o.spendable = 1 \
    ORDER BY o.output_id";

/// A coin a record names.
struct Coin {
    /// `None` where its row holds no index: the bytes of no transaction name it.
    outpoint: Option<Outpoint>,
    /// Whom its row names; `None` too where there is no row.
    named: Option<i64>,
    /// Who spends it, as the records and the bytes say.
    by: BTreeSet<i64>,
}

/// The coins the records name, each by its row, else by its place.
type Coins = BTreeMap<(Option<i64>, Option<Outpoint>), Coin>;

/// Whether the store holds any record: one seek of the event's index.
pub(crate) const ANY_RECORD: &str =
    "EXISTS (SELECT 1 FROM monitor_events WHERE event = 'inputHeldByAnother')";

/// The free change of `user_id` that no pick takes and no listing shows, by
/// `output_id`, read ahead of a pick, a count or a listing on its own
/// connection; nothing is written. Its cost grows with the records and with
/// what is built on the transactions they name, never with the coins.
pub(crate) async fn withheld_change_on(
    conn: &mut SqliteConnection,
    user_id: i64,
) -> Result<Vec<i64>> {
    Ok(withheld_from_on(conn, user_id).await?.0)
}

/// [`withheld_change_on`] for one pass over the coins of an action, read once,
/// the first time a pick or a named coin asks: the coins the pass itself takes
/// change nothing of it.
#[derive(Default)]
pub(crate) struct WithheldOnce(Option<Vec<i64>>);

impl WithheldOnce {
    /// What was read, `None` where nothing asked yet.
    pub fn known(&self) -> Option<&[i64]> {
        self.0.as_deref()
    }

    pub async fn read(&mut self, conn: &mut SqliteConnection, user_id: i64) -> Result<&[i64]> {
        if self.0.is_none() {
            self.0 = Some(withheld_change_on(conn, user_id).await?);
        }
        Ok(self.0.as_deref().unwrap_or_default())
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
}

/// One statement, since a listing waits for it: SQLite's `data_version` (0),
/// then the rows of [`Written`]: a record (1), an output and its maker (2),
/// a proof's check or a service's word (3), a proof (4), a transaction (5) and
/// a request (6), the last three with their bytes.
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
      CROSS JOIN proven_tx_reqs ON proven_tx_req_id = value";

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
            coins: coins.keys().filter_map(|(row, _)| *row).collect(),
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

/// [`withheld_change_on`], and what it was read from: `None` where the store
/// holds no record.
pub(crate) async fn withheld_from_on(
    conn: &mut SqliteConnection,
    user_id: i64,
) -> Result<(Vec<i64>, Option<ReadFrom>)> {
    let Some((made_by, read_from)) = withheld_makers_on(conn, user_id).await? else {
        return Ok((Vec::new(), None));
    };
    let withheld = sqlx::query_scalar(FREE_CHANGE_SQL)
        .bind(user_id)
        .bind(serde_json::to_string(&made_by)?)
        .fetch_all(&mut *conn)
        .await?;
    Ok((withheld, Some(read_from)))
}

/// The transactions whose outputs are withheld: asked of the outputs an
/// action names.
pub(crate) async fn withheld_by_maker_on(
    conn: &mut SqliteConnection,
    user_id: i64,
) -> Result<BTreeSet<i64>> {
    let withheld = withheld_makers_on(conn, user_id).await?;
    Ok(withheld.map(|(made_by, _)| made_by).unwrap_or_default())
}

/// The transactions of `user_id` whose change is withheld, and what that was
/// read from: `None` where the store holds no record.
pub(crate) async fn withheld_makers_on(
    conn: &mut SqliteConnection,
    user_id: i64,
) -> Result<Option<(BTreeSet<i64>, ReadFrom)>> {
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
        let key = (held, outpoint.clone().filter(|_| held.is_none()));
        let coin = coins.entry(key).or_insert_with(|| Coin {
            outpoint,
            named,
            by: named.into_iter().collect(),
        });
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
    let withheld = withheld_of_line(&line, &coins_of, &stood);
    Ok(Some((withheld, ReadFrom::of(&line, &coins))))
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
}

/// [`Stood`] of each of `ids`.
async fn stood_on(conn: &mut SqliteConnection, ids: &BTreeSet<i64>) -> Result<HashMap<i64, Stood>> {
    let sql = format!(
        "SELECT t.transaction_id, t.is_outgoing = 0, {}, t.status <> 'failed' AND {} \
         FROM json_each(?) asked CROSS JOIN transactions t ON t.transaction_id = asked.value",
        super::held_receipts::first_node_word("t.txid"),
        super::beaten::proof_checked("t.txid")
    );
    let rows: Vec<(i64, bool, Option<i64>, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
        .bind(serde_json::to_string(ids)?)
        .fetch_all(&mut *conn)
        .await?;
    let stood = rows.into_iter();
    Ok(stood
        .map(|(id, received, word, checked)| {
            let stood = Stood {
                received,
                word,
                checked,
            };
            (id, stood)
        })
        .collect())
}

/// WHICH ARE WITHHELD, THE ONE DEFINITION: of the transactions of `line`,
/// those that ended, those that lose one of `coins`, and what is built on
/// either, no further than a `completed` one.
///
/// The transactions that spend the coins are walked in one order: the mined
/// ones, a proof the store keeps for later among what shows them; the wallet's
/// own actions; the received payments, the one whose node's word stood earlier
/// first and those with no word last; between equals the lower row. One that is not withheld when its turn comes takes its
/// coins, and one that finds a coin taken is withheld with what is built on
/// it: so a payment is withheld only where a mined or an earlier one spends a
/// coin it spends, or what it is built on is withheld, and one that is
/// withheld keeps no coin from a later one. Of the wallet's own actions the
/// one a coin's row names has it, whichever is older.
fn withheld_of_line(line: &Line, coins: &[&Coin], stood: &HashMap<i64, Stood>) -> BTreeSet<i64> {
    let checked = stood.iter().filter(|(_, stood)| stood.checked);
    let checked = line.with_what_it_is_built_on(checked.map(|(id, _)| *id));
    let mined: HashSet<i64> = line.mined().union(&checked).copied().collect();
    let stands = |id: &i64| line.stands(*id, &mined);
    let stood = |id: &i64| stood.get(id).copied().unwrap_or_default();
    let mut spent: BTreeMap<i64, Vec<usize>> = BTreeMap::new();
    for (at, coin) in coins.iter().enumerate() {
        for by in coin.by.iter().filter(|by| stands(by)) {
            spent.entry(*by).or_default().push(at);
        }
    }
    let mut walk: Vec<i64> = spent.keys().copied().collect();
    walk.sort_by_key(|id| {
        let Stood { received, word, .. } = stood(id);
        let word = word.filter(|_| received);
        (!mined.contains(id), received, word.is_none(), word, *id)
    });
    let mut withheld = BTreeSet::new();
    let ended = line.members.iter().filter(|(_, m)| m.status == "failed");
    for (id, _) in ended {
        withhold(line, *id, &checked, &mut withheld);
    }
    let mut taken = vec![false; coins.len()];
    for id in walk {
        let own = !stood(&id).received;
        let is_anothers = |at: &usize| {
            let named = coins[*at].named.filter(|by| *by != id && stands(by));
            taken[*at] || (own && named.is_some_and(|by| !stood(&by).received))
        };
        if !mined.contains(&id) {
            if spent[&id].iter().any(is_anothers) {
                withhold(line, id, &checked, &mut withheld);
            }
            if withheld.contains(&id) {
                continue;
            }
        }
        for at in &spent[&id] {
            taken[*at] = true;
        }
    }
    withheld
}

/// Puts `id` in `withheld`, and what is built on it, no further than one
/// `completed` or of `checked`.
fn withhold(line: &Line, id: i64, checked: &HashSet<i64>, withheld: &mut BTreeSet<i64>) {
    let mut next = vec![id];
    while let Some(id) = next.pop() {
        if withheld.insert(id) {
            let built = line.children(id).map(|(_, by)| by);
            let open = |by: &i64| {
                let word = line.members.get(by).map(|m| m.status.as_str());
                word.is_some_and(|word| word != "completed") && !checked.contains(by)
            };
            next.extend(built.filter(open));
        }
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

/// The SQL condition "change of the transaction `t` is among `withheld`".
pub(crate) fn withheld_of(withheld: &[i64]) -> String {
    if withheld.is_empty() {
        return "0".to_string();
    }
    let ids: Vec<String> = withheld.iter().map(i64::to_string).collect();
    format!(
        "EXISTS (SELECT 1 FROM outputs o WHERE o.transaction_id = t.transaction_id \
         AND o.output_id IN ({}))",
        ids.join(",")
    )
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
    maker: i64,
    maker_txid: Option<String>,
    maker_status: String,
}

/// The coins of `user_id` at the outpoints `?1`, `[txid, vout]` each, found by
/// its maker's txid (`idx_transactions_txid`, then the outputs' own key). One
/// the store holds no row of is a row of its place alone, where two
/// transactions name it by the index of inputs, which holds what the one asked
/// for spends, or an action not signed yet names it. That is asked here, in
/// one pass: every payment asks it and nearly always there is none.
const INPUTS_SQL: &str = "\
    SELECT c.key AS at, o.output_id, o.spendable, o.spent_by, COALESCE(by.status <> 'failed', 0) AS held, \
           maker.transaction_id AS maker, maker.txid AS maker_txid, maker.status AS maker_status \
    FROM json_each(?1) c \
    LEFT JOIN transactions maker \
      ON maker.txid IN (c.value ->> 0, upper(c.value ->> 0)) AND +maker.user_id = ?2 \
    LEFT JOIN outputs o ON o.transaction_id = maker.transaction_id AND o.vout = c.value ->> 1 \
      AND +o.user_id = ?2 \
    LEFT JOIN transactions by ON by.transaction_id = o.spent_by \
    WHERE o.output_id IS NOT NULL \
      OR EXISTS (SELECT 1 FROM tx_inputs i \
        WHERE i.source_txid = c.value ->> 0 AND i.source_vout = c.value ->> 1 \
          AND i.vin IS NOT NULL LIMIT 1 OFFSET 1) \
      OR EXISTS (SELECT 1 FROM action_relations r \
        WHERE r.other_txid = c.value ->> 0 AND r.kind = 'names:' || (c.value ->> 1) \
          AND r.holds = 1)";

/// What a transaction spends, as the store holds it.
#[derive(Debug, Default)]
struct Spends {
    /// The coins the store holds a row of.
    held: Vec<Input>,
    /// Those it holds none of that another transaction names too.
    outside: Vec<Outpoint>,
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
    let (rows, mut shared) = rows_at(conn, user_id, &coins).await?;
    for (at, input) in rows {
        shared.remove(&at);
        spends[of[at]].held.push(input);
    }
    for at in shared {
        spends[of[at]].outside.push(coins[at].clone());
    }
    Ok(spends)
}

/// The rows of `user_id` of `coins`, each with its coin's place among them;
/// and the places of those another transaction names too.
async fn rows_at(
    conn: &mut SqliteConnection,
    user_id: i64,
    coins: &[Outpoint],
) -> Result<(Vec<(usize, Input)>, BTreeSet<usize>)> {
    let rows = sqlx::query(INPUTS_SQL)
        .bind(serde_json::to_string(coins)?)
        .bind(user_id)
        .fetch_all(&mut *conn)
        .await?;
    let (mut inputs, mut shared) = (Vec::new(), BTreeSet::new());
    for row in rows {
        let at = fits::<usize>("the coins asked for", "key", get(&row, "at")?)?;
        let Some(output_id) = get(&row, "output_id")? else {
            shared.insert(at);
            continue;
        };
        let input = Input {
            output_id,
            outpoint: coins[at].clone(),
            spendable: flag(&row, "spendable")?,
            spent_by: get(&row, "spent_by")?,
            held: get(&row, "held")?,
            maker: get(&row, "maker")?,
            maker_txid: get(&row, "maker_txid")?,
            maker_status: get(&row, "maker_status")?,
        };
        inputs.push((at, input));
    }
    inputs.sort_by_key(|(at, _)| *at);
    Ok((inputs, shared))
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
/// ([`show_parents_on`]).
pub(crate) async fn record_standing_on(
    conn: &mut SqliteConnection,
    txid: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let rows: Vec<(i64, i64, String)> = sqlx::query_as(
        "SELECT transaction_id, user_id, status FROM transactions \
         WHERE txid = ? AND status <> 'failed'",
    )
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
        record_rows_on(conn, user_id, vec![standing], now).await?;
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
    record_rows_on(conn, user_id, standing.collect(), now).await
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
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<String>> {
    let spending: Vec<(i64, &Input)> = standing
        .iter()
        .flat_map(|row| row.spends.held.iter().map(|input| (row.id, input)))
        .collect();
    record_inputs_of(conn, user_id, &spending, now).await?;
    let outside = standing.iter().flat_map(|row| {
        let coins = row.spends.outside.iter();
        coins.map(|coin| (row.id, coin.clone()))
    });
    record_outside_on(conn, user_id, outside.collect(), now).await?;
    let mut to_check = Vec::new();
    for row in standing {
        if row.status != "completed"
            || row
                .spends
                .held
                .iter()
                .all(|i| i.maker_status == "completed")
        {
            continue;
        }
        if has_checked_proof(conn, &row.txid).await? {
            show_parents_on(conn, user_id, row.spends.held, now).await?;
        } else {
            to_check.push(row.txid);
        }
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
/// by its bytes, or, with none yet, as the coin's row names it.
async fn record_inputs_of(
    conn: &mut SqliteConnection,
    user_id: i64,
    spending: &[(i64, &Input)],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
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
            record_on(conn, *id, input.output_id, now).await?;
        }
        for other in others {
            record_on(conn, other, input.output_id, now).await?;
        }
    }
    Ok(())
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
    let (rows, _) = rows_at(conn, user_id, &coins).await?;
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
    record_outside_on(conn, user_id, spending, now).await
}

/// The records of each of `spending`, a transaction that stands and a coin it
/// spends THAT THE STORE HOLDS NO ROW OF, and those of each other that stands
/// and spends that coin, by the index of inputs. What two of them share is
/// recorded by one coin: a second says nothing more of the two.
pub(crate) async fn record_outside_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    spending: Vec<(i64, Outpoint)>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let Some((first, _)) = spending.first() else {
        return Ok(());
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
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO monitor_events (event, details, created_at, updated_at) \
         SELECT ?1, value, ?3, ?3 FROM json_each(?2) WHERE value NOT IN \
           (SELECT details FROM monitor_events WHERE event = ?1 AND details IS NOT NULL)",
    )
    .bind(CONTESTED_INPUT_EVENT)
    .bind(serde_json::to_string(&records)?)
    .bind(now)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// THE PARENTS OF A MINED CHILD, from `inputs`, the coins it spends: each
/// maker the store does not hold as `completed` was in the chain ahead of
/// the child, and so was each one that is built on. Its coins are spent,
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
async fn show_parents_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    inputs: Vec<Input>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let mut seen = HashSet::new();
    let mut to_show = inputs;
    while let Some(input) = to_show.pop() {
        if input.maker_status == "completed" || !seen.insert(input.maker) {
            continue;
        }
        let Some(txid) = input.maker_txid.filter(|t| !t.is_empty()) else {
            continue;
        };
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
        let held = spends.held.iter().map(|i| (input.maker, i));
        record_inputs_of(conn, user_id, &held.collect::<Vec<_>>(), now).await?;
        let outside = spends.outside.into_iter().map(|coin| (input.maker, coin));
        record_outside_on(conn, user_id, outside.collect(), now).await?;
        tracing::warn!(
            txid = %txid,
            was = %input.maker_status,
            marker = "parent_shown_by_mined_child",
            "a transaction built on this one is proven: its coins are spent and its own proof is asked for"
        );
        to_show.extend(spends.held);
    }
    Ok(())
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
    sqlx::query(
        "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother' \
         AND CASE WHEN json_valid(details) THEN json_extract(details, '$.transactionId') END \
             IN (SELECT value FROM json_each(?))",
    )
    .bind(serde_json::to_string(ids)?)
    .execute(&mut *conn)
    .await?;
    record_standing_over(conn, line, ids, now).await?;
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
