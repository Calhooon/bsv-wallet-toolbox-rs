//! Which transactions this store holds, not failed, spend an outpoint, read
//! from their bytes.
//!
//! A store may hold a coin another store spent as not spendable with no
//! spender: a sync chunk of a store that sends none (0.13.10, the
//! reference) carries a transaction's bytes and
//! not an output's spender. The bytes still name what they spend: each
//! input carries its outpoint as the source txid's 32 bytes in internal
//! order, then the output index as four bytes little-endian. This module
//! finds the transactions whose bytes carry those 36 bytes and PARSES each
//! one, so a match anywhere else in a transaction (an output script, an
//! unlocking script) is never read as a spend.
//!
//! Where a transaction's bytes live: `transactions.raw_tx`
//! (NULL for an action `createAction` wrote and `processAction` has not yet
//! signed, for a completed row a purge cleared, and for such a row a sync
//! brought from a store that held it so), and `proven_txs.raw_tx` (NOT NULL)
//! for a transaction linked to its proof.
//!
//! A row with no bytes in either table is unread. Only some of them can
//! hide a spender of the outpoint, and only those are counted:
//! - a `failed` or `completed` row is not: the one spends nothing, the
//!   other's spend is mined, where a provider's unspent word reads it;
//! - a spend of a coin of the store by a row this store created is
//!   recorded as `spent_by` on the coin's row, which this module reads on
//!   every row of the outpoint;
//! - what an unread row can still hide is a spend of the outpoint as an
//!   input from outside the store, whose source then travels in the row's
//!   `input_beef` (`createAction` refuses an outside input whose source is
//!   not in the caller's BEEF). So a row is counted when its `input_beef`
//!   carries the outpoint's own transaction whole, or its txid's 32 bytes
//!   (an entry made txid-only by `knownTxids`), or when there is no
//!   `input_beef` to read (NULL or empty: a row a sync brought with none,
//!   an unsigned `returnTXIDOnly` action of a store 0.13.10 wrote), or when this store does not hold the outpoint's
//!   transaction's bytes to look for. A row whose `input_beef` carries
//!   none of those (an unsigned action whose inputs all come from
//!   elsewhere) cannot spend this outpoint and is not counted, whether or
//!   not an output row names it as a spender.
//! - a row of the output's own user that an output row names as its
//!   spender is not counted when its order shows it could not have
//!   taken the output unrecorded. `createAction` takes a coin of the store
//!   only by allocating change or by a named input it looks up by the
//!   caller's user and refuses unless spendable (a change coin is never
//!   named), and either way records itself as the coin's spender; an
//!   outside input is one with no row of the caller's. The store keeps
//!   nothing else of an unsigned action's inputs, so the rule rests on
//!   order: the row is left out when the output's row has a lower
//!   `output_id` than every output row of the action's own (the lookup of
//!   the caller's inputs and the insert of the action's outputs are one
//!   write, so the output was held when the action was made), or when the
//!   output's transaction is an outgoing action with a higher
//!   `transaction_id` and a `created_at` not older than the action's (its
//!   txid did not exist when the action was made). Its two limits: that
//!   second arm trusts the stamp, which a sync carries from its reader;
//!   and the other arm reads a row written before the action as held
//!   then, which an output row of the user's own action not yet signed
//!   (no txid to be looked up by) was not (#864).
//!   An action made before the user's row of the output was written (it
//!   took the output as an input from outside the store), an action with
//!   no output row of its own, another user's row, and a row a sync
//!   brought (the spender does not travel, so no output names it) stay
//!   counted.
//!
//! A caller that would free a coin frees none while a counted row is held.

use super::storage_sqlx::WriteOne;
use std::collections::{BTreeSet, HashMap, HashSet};

use sqlx::SqliteConnection;

use super::contested_change::{record_on, shown_mined_on, unsigned_holders_on};
use super::spends::{who_spends, Line, Outpoint};
use super::storage_sqlx::StorageSqlx;
use super::word_scope::{word_evidence_on, WordEvidence};
use crate::error::{Error, Result};
use crate::storage::sqlx::stored_rows::{fits, get, output_txid, vout, Unreadable};

/// A transaction this store holds that spends the outpoint, read from its
/// bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredSpender {
    pub transaction_id: i64,
    pub txid: Option<String>,
    pub status: String,
}

/// The answer for one outpoint: the transactions not failed whose bytes
/// spend it, and how many transactions not failed could not be read (no
/// bytes in either table, or bytes carrying the outpoint that do not parse).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct StoredSpenders {
    pub spenders: Vec<StoredSpender>,
    pub unreadable: u64,
}

impl StoredSpenders {
    /// Nothing this store holds spends the outpoint, and nothing it holds
    /// is unread: the only answer on which a coin may be freed.
    pub fn none_held(&self) -> bool {
        self.spenders.is_empty() && self.unreadable == 0
    }
}

/// Whether `raw` parses and one of its inputs spends `outpoint`: `None`
/// when it does not parse.
fn bytes_spend(raw: &[u8], outpoint: &(String, u32)) -> Option<bool> {
    let tx = bsv_rs::transaction::Transaction::from_binary(raw).ok()?;
    Some(super::internalize_action::extract_input_outpoints(&tx).contains(outpoint))
}

/// Whether the transaction of `row` spends what its bytes name: it is not
/// `failed`, or it is and a mined child shows it in the chain.
async fn stands_or_is_shown(
    conn: &mut SqliteConnection,
    row: &sqlx::sqlite::SqliteRow,
) -> Result<bool> {
    Ok(get::<String>(row, "status")? != "failed"
        || !shown_mined_on(conn, &[get(row, "transaction_id")?])
            .await?
            .is_empty())
}

/// Which transactions of this store that are not failed (or are, and a
/// mined child shows them in the chain) spend `txid`.`vout`,
/// by their bytes (`transactions.raw_tx`, else the linked `proven_txs.raw_tx`)
/// or recorded as `spent_by` on a row of the outpoint, and how many
/// transactions that could hide a spender cannot be read. Four reads on
/// `conn`: a byte search (`instr`, a scan of the bytes of every transaction;
/// not the index of `spends`, which says nothing of a row it could not read) whose candidates are each parsed, the recorded
/// spenders, the bytes of the outpoint's own transaction, and a count of
/// the rows that could hide a spender (module docs).
///
/// The outpoint is that of the output row `output_id`, whose own user's rows
/// the unread count reads by order (module docs).
pub(crate) async fn stored_spenders_of_output(
    conn: &mut SqliteConnection,
    output_id: i64,
    txid: &str,
    vout: u32,
) -> Result<StoredSpenders> {
    let outpoint = (txid.to_ascii_lowercase(), vout);
    let needle = super::competitor_proof::outpoint_bytes(&outpoint)
        .ok_or_else(|| Error::ValidationError(format!("txid {txid} is not 32 bytes of hex")))?;
    let candidates = sqlx::query(
        "SELECT t.transaction_id, t.txid, t.status, t.raw_tx AS t_raw, p.raw_tx AS p_raw \
         FROM transactions t LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id \
         WHERE instr(t.raw_tx, ?) > 0 OR instr(p.raw_tx, ?) > 0 \
         ORDER BY t.transaction_id",
    )
    .bind(&needle)
    .bind(&needle)
    .fetch_all(&mut *conn)
    .await?;

    let mut answer = StoredSpenders::default();
    for row in &candidates {
        if !stands_or_is_shown(conn, row).await? {
            continue;
        }
        let copies: [Option<Vec<u8>>; 2] = [get(row, "t_raw")?, get(row, "p_raw")?];
        let readings: Vec<Option<bool>> = copies
            .iter()
            .flatten()
            .filter(|raw| raw.windows(36).any(|w| w == needle.as_slice()))
            .map(|raw| bytes_spend(raw, &outpoint))
            .collect();
        if readings.contains(&Some(true)) {
            answer.spenders.push(StoredSpender {
                transaction_id: get(row, "transaction_id")?,
                txid: get(row, "txid")?,
                status: get(row, "status")?,
            });
        } else if readings.contains(&None) {
            // Carries the outpoint's bytes and does not parse: it cannot be
            // ruled out.
            answer.unreadable = answer.unreadable.saturating_add(1);
        }
    }

    // A spender recorded on any row of the outpoint (another user's row of
    // it included), standing and not already read from its bytes.
    let recorded = sqlx::query(concat!(
        "SELECT DISTINCT t.transaction_id, t.txid, t.status FROM outputs o \
             JOIN transactions t ON t.transaction_id = o.spent_by \
             WHERE ",
        output_txid!(),
        " = ? AND o.vout = ? ORDER BY t.transaction_id"
    ))
    .bind(txid)
    .bind(i64::from(vout))
    .fetch_all(&mut *conn)
    .await?;
    for row in &recorded {
        let id: i64 = get(row, "transaction_id")?;
        if !answer.spenders.iter().any(|s| s.transaction_id == id)
            && stands_or_is_shown(conn, row).await?
        {
            answer.spenders.push(StoredSpender {
                transaction_id: id,
                txid: get(row, "txid")?,
                status: get(row, "status")?,
            });
        }
    }

    // The bytes of the outpoint's own transaction, which an action's
    // `input_beef` carries when it may spend the outpoint from outside the
    // store. Unknown: every unread row is counted.
    let source: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT COALESCE(NULLIF(t.raw_tx, X''), p.raw_tx) FROM transactions t \
         LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id \
         WHERE t.txid = ? AND COALESCE(NULLIF(t.raw_tx, X''), p.raw_tx) IS NOT NULL \
         LIMIT 1",
    )
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?
    .flatten();
    // The txid's 32 bytes, both orders: a BEEF entry that carries the
    // transaction by txid only (`knownTxids`, a txid-only entry) holds them.
    let internal = needle[..32].to_vec();
    let mut display = internal.clone();
    display.reverse();
    // A row of the output's own user that an output row
    // names as its spender is left out only by order: the output's row has
    // a lower id than every output row of the action's own (`createAction`
    // looks up the caller's inputs and inserts the action's outputs in one
    // write, so a row of the output's user written before the action is
    // one it looked up and recorded itself on if it took it), or the
    // output's transaction is an outgoing action written after it and not
    // stamped older (its txid did not exist when the action was made).
    let bare = sqlx::query(
        "SELECT COUNT(*) AS n FROM transactions t \
         LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id \
         WHERE t.status NOT IN ('failed', 'completed') \
           AND (t.raw_tx IS NULL OR length(t.raw_tx) = 0) \
           AND (p.raw_tx IS NULL OR length(p.raw_tx) = 0) \
           AND NOT (EXISTS (SELECT 1 FROM outputs me \
                            JOIN transactions ot ON ot.transaction_id = me.transaction_id \
                            WHERE me.output_id = ? AND me.user_id IS t.user_id \
                              AND (me.output_id < (SELECT MIN(a.output_id) FROM outputs a \
                                                   WHERE a.transaction_id = t.transaction_id) \
                                   OR (ot.is_outgoing = 1 \
                                       AND ot.transaction_id > t.transaction_id \
                                       AND julianday(ot.created_at) >= julianday(t.created_at)))) \
                    AND EXISTS (SELECT 1 FROM outputs n WHERE n.spent_by = t.transaction_id)) \
           AND (? IS NULL \
                OR t.input_beef IS NULL OR length(t.input_beef) = 0 \
                OR instr(t.input_beef, ?) > 0 \
                OR instr(t.input_beef, ?) > 0 \
                OR instr(t.input_beef, ?) > 0)",
    )
    .bind(output_id)
    .bind(source.as_deref())
    .bind(source.as_deref())
    .bind(&internal)
    .bind(&display)
    .fetch_one(&mut *conn)
    .await?;
    let bare = get(&bare, "n")?;
    answer.unreadable = answer
        .unreadable
        .saturating_add(fits("the unread rows", "count", bare)?);
    answer.unreadable = answer
        .unreadable
        .saturating_add(super::unread_bytes::beside_on(conn, output_id).await?);
    Ok(answer)
}

/// A COIN A STANDING TRANSACTION SPENDS IS OPENED BY NO ABORT AND NO
/// RELEASE. Called in the write that opened `outputs`, whatever opened them:
/// each one that a transaction of its own user but `ending`, whose end opened
/// them, spends by its bytes and stands (`spends`) is closed again as spent
/// by it, a mined one ahead of any other, and with none one not signed yet
/// that a record says holds it. Two transactions of the wallet
/// spend one coin where the network took one the wallet had given up, after
/// the coin went to another: the coin's row names one of them, and only the
/// bytes tell of the other once that one ends. No date decides it: a row's
/// dates are a host's clock, or those of the store a sync read. Returns the
/// outputs closed.
pub(crate) async fn close_if_spent_here(
    conn: &mut SqliteConnection,
    outputs: &[i64],
    ending: Option<i64>,
) -> Result<HashSet<i64>> {
    close_spent_on(conn, outputs, ending, true).await
}

/// [`close_if_spent_here`] for outputs this write inserted: no record can
/// name one yet.
pub(crate) async fn close_inserted_if_spent(
    conn: &mut SqliteConnection,
    inserted: &[i64],
) -> Result<()> {
    close_spent_on(conn, inserted, None, false).await?;
    Ok(())
}

/// [`close_if_spent_here`]; the records are read where `recorded`. A coin
/// whose row cannot say which output it is cannot be asked about: it is closed
/// and recorded as withheld, so the unfail task opens it once its row is put
/// right and nothing spends it.
async fn close_spent_on(
    conn: &mut SqliteConnection,
    outputs: &[i64],
    ending: Option<i64>,
    recorded: bool,
) -> Result<HashSet<i64>> {
    let mut closed = HashSet::new();
    if outputs.is_empty() {
        return Ok(closed);
    }
    let rows = sqlx::query(
        "SELECT o.output_id, o.user_id, \
                lower(COALESCE(NULLIF(o.txid, ''), t.txid)) AS source, o.vout \
         FROM json_each(?) asked CROSS JOIN outputs o ON o.output_id = asked.value \
         CROSS JOIN transactions t ON t.transaction_id = o.transaction_id \
         WHERE o.spendable = 1 AND source IS NOT NULL",
    )
    .bind(serde_json::to_string(outputs)?)
    .fetch_all(&mut *conn)
    .await?;
    let now = chrono::Utc::now();
    let mut open: Vec<(i64, i64, String, u32)> = Vec::with_capacity(rows.len());
    let (mut left, mut unread) = (Unreadable::default(), Vec::new());
    for row in &rows {
        let output: i64 = get(row, "output_id")?;
        let coin = vout(row).and_then(|vout| {
            let (user, source) = (get(row, "user_id")?, get(row, "source")?);
            Ok((output, user, source, vout))
        });
        match left.or_left(coin)? {
            Some(coin) => open.push(coin),
            None => unread.push(output),
        }
    }
    left.warn();
    if !unread.is_empty() {
        sqlx::query(
            "UPDATE outputs SET spendable = 0 \
             WHERE output_id IN (SELECT value FROM json_each(?))",
        )
        .bind(serde_json::to_string(&unread)?)
        .execute(&mut *conn)
        .await?;
        record_withheld_on(conn, &unread, now).await?;
        closed.extend(unread);
    }
    let users: BTreeSet<i64> = open.iter().map(|(_, user, ..)| *user).collect();
    for user in users {
        let (ids, coins): (Vec<i64>, Vec<Outpoint>) = open
            .iter()
            .filter(|(_, of, ..)| *of == user)
            .map(|(id, _, txid, vout)| (*id, (txid.clone(), *vout)))
            .unzip();
        let spenders = who_spends(conn, user, &coins, ending).await?;
        let mut holders = match recorded {
            true => unsigned_holders_on(conn, &ids, ending).await?,
            false => HashMap::new(),
        };
        let mut shared = Vec::new();
        for (output, spenders) in ids.into_iter().zip(spenders) {
            if let Some(first) = spenders.first() {
                holders.insert(output, first.transaction_id);
            }
            // Two that stand on one coin: the change of one is offered.
            if spenders.len() > 1 {
                shared.extend(spenders.iter().map(|by| (by.transaction_id, output)));
            }
            let Some(first) = holders.get(&output) else {
                continue;
            };
            sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE output_id = ?")
                .bind(first)
                .bind(output)
                .execute(&mut *conn)
                .await?;
            closed.insert(output);
        }
        record_on(conn, shared, now).await?;
    }
    Ok(closed)
}

/// The `failed` transactions of each user but `?2` whose bytes spend one of
/// the outputs `?1` still open, ended by a word and not given up: the request
/// reads `doubleSpend`, or a take came after the wallet's abort.
const ENDED_BY_A_WORD_SQL: &str = "\
    SELECT o.output_id, t.transaction_id, t.txid FROM json_each(?1) asked \
      CROSS JOIN outputs o ON o.output_id = asked.value \
      CROSS JOIN transactions m ON m.transaction_id = o.transaction_id \
      CROSS JOIN tx_inputs i ON i.source_txid = lower(COALESCE(NULLIF(o.txid, ''), m.txid)) \
        AND i.source_vout = o.vout AND i.vin IS NOT NULL \
      CROSS JOIN transactions t ON t.txid IN (i.txid, upper(i.txid)) \
      CROSS JOIN proven_tx_reqs r ON r.txid = t.txid \
      WHERE o.spendable = 1 AND +t.user_id = o.user_id AND t.status = 'failed' \
        AND t.transaction_id IS NOT ?2 \
        AND (r.status = 'doubleSpend' OR CASE WHEN json_valid(r.history) \
             THEN json_extract(r.history, '$.abort.recovered') IS NOT NULL END) \
      ORDER BY o.output_id, t.transaction_id";

/// THE COIN OF A PAYMENT ENDED BY A WORD IS ASKED OF BEFORE IT OPENS. Of
/// `outputs`, those `ended` gave back, one that such a payment spends and
/// that no checked proof says it lost: the network may hold that payment
/// still, so the coin stays spent by it, as if it had never gone to another,
/// for the re-check of the ended payments' inputs (`locked_inputs`), which
/// opens it when a provider answers it unspent. Returns the outputs closed.
async fn close_for_word_on(
    conn: &mut SqliteConnection,
    outputs: &[i64],
    ended: Option<i64>,
) -> Result<HashSet<i64>> {
    let by_word: Vec<(i64, i64, String)> = sqlx::query_as(ENDED_BY_A_WORD_SQL)
        .bind(serde_json::to_string(outputs)?)
        .bind(ended)
        .fetch_all(&mut *conn)
        .await?;
    let mut closed = HashSet::new();
    for (output, spender, txid) in by_word {
        let evidence = word_evidence_on(conn, &txid, &Default::default()).await?;
        if closed.contains(&output) || evidence == Some(WordEvidence::Checked) {
            continue;
        }
        sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE output_id = ?")
            .bind(spender)
            .bind(output)
            .execute(&mut *conn)
            .await?;
        tracing::info!(
            output_id = output,
            txid = %txid,
            "a payment ended by a word spends this coin: it is asked of before it opens"
        );
        closed.insert(output);
    }
    Ok(closed)
}

/// Closes each of `outputs`, just released, that a transaction which stands
/// spends ([`close_if_spent_here`]) or one ended by a word does
/// ([`close_for_word_on`]). Returns the outputs closed.
pub(crate) async fn close_released_on(
    conn: &mut SqliteConnection,
    outputs: &[i64],
    ended: Option<i64>,
) -> Result<HashSet<i64>> {
    let mut shut = close_if_spent_here(conn, outputs, ended).await?;
    shut.extend(close_for_word_on(conn, outputs, ended).await?);
    Ok(shut)
}

/// [`close_released_on`], and an output still open beside a payment whose
/// bytes could not be read is held (`unread_bytes::hold_beside_on`), but for
/// one of `ending`, what is built on `ended` and ends with it. Returns the
/// outputs not open.
pub(crate) async fn close_or_hold_on(
    conn: &mut SqliteConnection,
    outputs: &[i64],
    ended: Option<i64>,
    ending: &Line,
) -> Result<HashSet<i64>> {
    let mut shut = close_released_on(conn, outputs, ended).await?;
    let ends = |txid: &str| {
        let mut members = ending.members.values().filter_map(|m| m.txid.as_deref());
        members.any(|member| member.eq_ignore_ascii_case(txid))
    };
    let mut beside = super::unread_bytes::settle_on(conn).await?;
    beside.retain(|txid| !ends(txid));
    shut.extend(super::unread_bytes::hold_beside_on(conn, &beside, outputs, ended).await?);
    Ok(shut)
}

/// A closed output a pass would open: its row, its outpoint, and the spender
/// its row records (none, or the `failed` transaction that still holds it).
#[derive(Debug, Clone, Copy)]
pub(crate) struct ClosedOutput<'a> {
    pub output_id: i64,
    pub txid: &'a str,
    pub vout: u32,
    pub spent_by: Option<i64>,
}

/// What [`StorageSqlx::open_if_unspent_here`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Opening {
    /// Set spendable, no spender on its row.
    Opened,
    /// Left as it is: it is spendable, its row records another spender than
    /// the caller read or one not `failed`, it is gone, its transaction is
    /// `failed`, or a proven spend is on record at it.
    NotClosed,
    /// Left closed: the store holds a spender, or an unread row that could
    /// hide one.
    Held(StoredSpenders),
}

impl StorageSqlx {
    /// [`stored_spenders_of_output`] of `output`, on a reader.
    pub(crate) async fn stored_spenders_of(
        &self,
        output: &ClosedOutput<'_>,
    ) -> Result<StoredSpenders> {
        let mut reader = self.pool().acquire().await?;
        stored_spenders_of_output(&mut reader, output.output_id, output.txid, output.vout).await
    }

    /// THE ONE OPENING of a closed output on a provider's unspent word (the
    /// unfail task's withheld outputs, the locked inputs' re-check): set
    /// spendable only when no transaction this store holds that is not
    /// failed spends it, by its bytes or as a recorded spender, with none
    /// unread. All of it is read inside the one `BEGIN IMMEDIATE` that opens
    /// the output, so no other write comes between the reading and the
    /// opening: the row still not spendable, its spender still the one the
    /// caller read and none or `failed`, its own transaction not `failed`,
    /// no proven spend on record at it (`locked_input_checks`). The withheld
    /// record `event_id`, where one is given, goes in the same write. The
    /// search holds the writer for the time it takes to scan the bytes of
    /// the transactions not failed.
    pub(crate) async fn open_if_unspent_here(
        &self,
        output: &ClosedOutput<'_>,
        event_id: Option<i64>,
    ) -> Result<Opening> {
        let mut w = self.write_tx().await?;
        let held =
            stored_spenders_of_output(&mut w, output.output_id, output.txid, output.vout).await?;
        if !held.none_held() {
            w.rollback().await?;
            tracing::info!(
                "output {}:{} is spent by {:?} this store holds ({} unread), left unspendable",
                output.txid,
                output.vout,
                held.spenders,
                held.unreadable
            );
            return Ok(Opening::Held(held));
        }
        let opened = sqlx::query(
            "UPDATE outputs SET spendable = 1, spent_by = NULL, updated_at = ?1 \
             WHERE output_id = ?2 AND spendable = 0 AND spent_by IS ?3 \
               AND (spent_by IS NULL OR spent_by IN \
                   (SELECT transaction_id FROM transactions WHERE status = 'failed')) \
               AND transaction_id IN \
                   (SELECT transaction_id FROM transactions WHERE status <> 'failed') \
               AND NOT EXISTS (SELECT 1 FROM locked_input_checks c \
                               WHERE c.output_id = ?2 AND c.last_verdict = ?4)",
        )
        .bind(chrono::Utc::now())
        .bind(output.output_id)
        .bind(output.spent_by)
        .bind(super::locked_inputs::LOCKED_VERDICT_SPENT_PROVEN)
        .execute(&mut *w)
        .await?
        .rows_affected()
            == 1;
        if let Some(event_id) = event_id {
            drop_withheld(&mut w, event_id).await?;
        }
        super::storage_sqlx::commit(w).await?;
        Ok(if opened {
            Opening::Opened
        } else {
            Opening::NotClosed
        })
    }

    /// Records on `output`'s row, still as the caller read it, the
    /// `completed` transaction among `spenders` that spends it, where that is
    /// its own user's: from then on the coin follows that transaction, as any
    /// input does. Answers whether the row names it now.
    pub(crate) async fn record_completed_spender(
        &self,
        output: &ClosedOutput<'_>,
        spenders: &[StoredSpender],
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool> {
        for spender in spenders.iter().filter(|s| s.status == "completed") {
            let recorded = sqlx::query(
                "UPDATE outputs SET spent_by = ?1, updated_at = ?2 \
                 WHERE output_id = ?3 AND spendable = 0 AND spent_by IS ?4 \
                   AND user_id = (SELECT user_id FROM transactions \
                                  WHERE transaction_id = ?1 AND status = 'completed')",
            )
            .bind(spender.transaction_id)
            .bind(now)
            .bind(output.output_id)
            .bind(output.spent_by)
            .write_on(self)
            .await?
            .rows_affected();
            if recorded == 1 {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// The `monitor_events` name of an output the unfail task's recovery, or a
/// release that could not read its row, left closed and has still to answer for, tried at each pass until it is. Its
/// details: `outputId=<id> <txid>.<vout>`.
pub(crate) const WITHHELD_EVENT: &str = "outputWithheld";

/// The most withheld outputs one pass of the unfail task tries again.
pub(crate) const WITHHELD_PER_PASS: i64 = 20;

/// Records as withheld, on the recovery's write, each output of `txid` left
/// closed with no spender on its row, its transaction not `failed`, unless a
/// record of it is held.
pub(crate) async fn record_withheld_of(
    conn: &mut SqliteConnection,
    txid: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let closed: Vec<i64> = sqlx::query_scalar(
        concat!(
            "SELECT o.output_id FROM outputs o JOIN transactions t ON t.transaction_id = o.transaction_id \
             WHERE ",
            output_txid!(),
            " = ? AND o.spendable = 0 AND o.spent_by IS NULL AND t.status <> 'failed'"
        ),
    )
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?;
    record_withheld_on(conn, &closed, now).await
}

/// Records each of `outputs` as withheld, unless a record of it is held.
async fn record_withheld_on(
    conn: &mut SqliteConnection,
    outputs: &[i64],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    sqlx::query(
        concat!(
            "INSERT INTO monitor_events (event, details, created_at, updated_at) \
             SELECT ?1, says, ?2, ?2 FROM (SELECT o.output_id, \
                 'outputId=' || o.output_id || ' ' || COALESCE(",
            output_txid!(),
            ", '') || '.' || o.vout AS says \
               FROM outputs o WHERE o.output_id IN (SELECT value FROM json_each(?3))) \
             WHERE NOT EXISTS (SELECT 1 FROM monitor_events e WHERE e.event = ?1 AND e.details = says) \
             ORDER BY output_id"
        ),
    )
    .bind(WITHHELD_EVENT)
    .bind(now)
    .bind(serde_json::to_string(outputs)?)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The output a withheld record names.
pub(crate) fn parse_withheld(details: &str) -> Option<i64> {
    details
        .strip_prefix("outputId=")?
        .split(' ')
        .next()?
        .parse()
        .ok()
}

/// A withheld record tried and still withheld: both stamps now.
pub(crate) async fn renew_withheld(
    conn: &mut SqliteConnection,
    event_id: i64,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    sqlx::query("UPDATE monitor_events SET created_at = ?, updated_at = ? WHERE event_id = ?")
        .bind(now)
        .bind(now)
        .bind(event_id)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// A withheld record resolved: dropped.
pub(crate) async fn drop_withheld(conn: &mut SqliteConnection, event_id: i64) -> Result<()> {
    sqlx::query("DELETE FROM monitor_events WHERE event_id = ? AND event = ?")
        .bind(event_id)
        .bind(WITHHELD_EVENT)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// The withheld records one pass tries: at most `WITHHELD_PER_PASS`, the
/// longest untried leading.
pub(crate) async fn withheld_to_try(pool: &sqlx::SqlitePool) -> Result<Vec<(i64, String)>> {
    Ok(sqlx::query_as::<_, (i64, String)>(
        "SELECT event_id, COALESCE(details, '') FROM monitor_events WHERE event = ? \
         ORDER BY julianday(updated_at) ASC, event_id ASC LIMIT ?",
    )
    .bind(WITHHELD_EVENT)
    .bind(WITHHELD_PER_PASS)
    .fetch_all(pool)
    .await?)
}

/// The migration of an index on `transactions(updated_at)`, by the stable
/// line's name: no read of this line seeks it, a store of either line holds it.
pub(crate) const MIGRATION_007_TRANSACTIONS_UPDATED_AT_NAME: &str = "007_transactions_updated_at";
/// Its one statement: an index, `IF NOT EXISTS`.
pub(crate) const MIGRATION_007_TRANSACTIONS_UPDATED_AT_SQL: &str =
    include_str!("migrations/007_transactions_updated_at.sql");

/// Makes the index of migration 007 where the store has none.
pub(crate) async fn ensure_updated_at_index(pool: &sqlx::SqlitePool) -> Result<()> {
    super::broadcast_seen::apply_migration_sql(
        pool,
        MIGRATION_007_TRANSACTIONS_UPDATED_AT_NAME,
        MIGRATION_007_TRANSACTIONS_UPDATED_AT_SQL,
    )
    .await
}

#[cfg(test)]
#[path = "stored_spenders_tests.rs"]
mod tests;
