//! Held receipts (the owner's ruling of 2026-11-17, DECISIONS 29.1, and
//! the keeper's reading 5 of section 30): what makes a new received row
//! taken at the internalize door, and migration 006's own rule for rows a
//! store wrote before the door kept a record of every take.
//!
//! THE DOOR. A received transaction with no checked proof is taken when,
//! and only when, a node's word of it is on record (`broadcast_seen` `seen`
//! or `mined`, the door's own post recording what each broadcaster's answer
//! is), or the store holds a stored proof whose root was checked for
//! it (a `proven_txs` row that `proof_root_checks` records at its height
//! with its root; a row a sync chunk merged has no record). `accepted`, a
//! broadcaster's receipt of the bytes, follows no node's validation: such a
//! payment is held, asked after, and taken by the later word of a node. So is
//! one that another transaction's checked proof has beaten (`beaten.rs`). A
//! host may ask for the checked proof alone ([`ReceivedTake`]); a payment a
//! node holds then waits for it, held. A request's word alone is not read.
//! A proof taken back leaves the payment on what else is known, by the same
//! definition ([`settle_received_on`]); a checked one leaves a node's word
//! ([`keep_block_word_on`]).
//! Not taken, the row is held (`sending`). The per-user `review_status` heals
//! a received `sending` row on the same evidence; the wallet's own outgoing
//! row heals on its request's word.
//!
//! THE MIGRATION (006), its own rule. Rows written before the door recorded
//! its takes carry no record of them, so the statement keeps the request's
//! word for them: a received `unproven` row with no proof linked whose
//! request is `unmined`, `callback`, `unconfirmed` or `completed`, whose
//! txid has a record of a take, or whose txid has a stored proof whose root
//! was checked, is left as it is; one whose request carries any other word
//! (`unsent`, `sending`, ...) and neither moves to `sending`. Running it
//! again changes nothing; a coin the wallet's own action already spent
//! stays spent.

use sqlx::{Pool, Sqlite, SqliteConnection};

use super::beaten::beaten_condition;
use super::stored_rows::get;
use crate::confiscation::is_one;
use crate::services::broadcast_memory::{BROADCAST_STATUS_MINED, BROADCAST_STATUS_SEEN};
use crate::storage::{ReceivedTake, ReceivedWord};
use crate::Result;
use bsv_rs::transaction::Transaction;

/// The `broadcast_seen` words that follow a node's own validation: a node
/// holds it, or a block does.
const NODE_WORDS: &str = "'seen', 'mined'";

/// Whether `word`, as a take gives it, is one of [`NODE_WORDS`].
pub(super) fn is_a_nodes_word(word: &str) -> bool {
    [BROADCAST_STATUS_SEEN, BROADCAST_STATUS_MINED].contains(&word)
}

/// The `broadcast_seen` words that say a service has the transaction
/// (`BroadcastStatus::says_it_is_held`): [`NODE_WORDS`], and a broadcaster's
/// take. Read of every row, a kept word's too (`broadcast_seen::KEPT_WORD`).
pub(crate) const HELD_WORDS: &str = "'accepted', 'seen', 'mined'";

/// Who said, in `broadcast_seen`, that a block held a payment and left the
/// chain since ([`keep_block_word_on`]). No broadcaster has this name and it
/// is none of the network's: a send reads the rows of the provider it goes to
/// and the network's, so this word leaves the transaction out of none.
pub(crate) const REPLACED_BLOCK: &str = "replaced-block";

/// The `monitor_state` key of the store's [`ReceivedTake`]: `1` for a checked
/// proof alone, `2` for a node's word to count and a proof to spend. No row,
/// and any other value: a node's word for both.
pub(super) const RECEIVED_TAKE_KEY: &str = "received_take";
const CHECKED_PROOF_ALONE: i64 = 1;
const NODE_COUNTED: i64 = 2;

/// The `monitor_state` key, the txid after it, that says a transaction whose
/// bytes this store holds is a confiscation transaction
/// ([`note_confiscation_on`]).
const CONFISCATION_PREFIX: &str = "confiscation:";

/// The SQL condition "`txid_expr` has a stored proof whose root was
/// checked": a `proven_txs` row of the txid that `proof_root_checks`
/// records at that row's height with that row's root. The definition of a
/// checked row is `proof_root_checks.rs`'s (migration 005), the one
/// `root_checked_on` reads, with the row's `merkle_root` column standing for
/// the root its stored path computes (SQL cannot compute it). A record is
/// written only by the store funnel and the read check, each after a chain
/// tracker confirmed the root; a row a sync chunk wrote has none.
pub(crate) fn checked_proof_condition(txid_expr: &str) -> String {
    format!("EXISTS (SELECT 1 FROM {CHECKED_PROOF_JOIN} WHERE p.txid = {txid_expr})")
}

/// The join of a stored proof with its root check: the one text the door
/// ([`checked_proof_condition`]) and migration 006 both read. A row of a
/// transaction of exactly 64 bytes is no checked proof whatever record
/// stands for it (BRC-237, `proof_leaf::UNPROVABLE_TX_LEN`).
pub(crate) const CHECKED_PROOF_JOIN: &str = "proven_txs p JOIN proof_root_checks c \
     ON c.txid = p.txid AND c.height = p.height AND c.merkle_root = lower(p.merkle_root) \
     AND length(p.raw_tx) <> 64";

/// The SQL condition "a node's word of `txid_expr` is on record"
/// ([`NODE_WORDS`]).
pub(crate) fn node_condition(txid_expr: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM broadcast_seen WHERE txid = {txid_expr} AND status IN ({NODE_WORDS}))"
    )
}

/// The `monitor_state` key, the txid after it, of when a node's word of a
/// payment was first heard, in seconds ([`keep_first_node_word_on`]).
///
/// ITS BOUND: one row for a payment that stands, has no proof and shares a
/// coin with another that stands, and none for any other. It goes in the write
/// in which the payment completes or ends, or the last other that spends its
/// coin does ([`settle_first_node_words_on`]), so none is read of a payment
/// that ended and came back; a purge removes any an older build left.
const FIRST_NODE_WORD_PREFIX: &str = "first_node_word:";

/// The `monitor_state` key, followed by the txid, of the place a payment keeps
/// among those that spend its coins, as an action of the wallet was built on it
/// while it was offered (`contested_change`): a number, the later kept the
/// greater. As many as there are such payments at most, and none of one that
/// shares no coin: it goes with the time above, but not on a proof, which may
/// be taken back while the other stands. It names no user, since a store holds
/// one wallet (`one_wallet`): a file with two is not opened, and no second one
/// is written into it.
const KEPT_PLACE_PREFIX: &str = "kept_place:";

/// The SQL value of the place kept of `txid_expr`, `NULL` where none is.
pub(crate) fn kept_place(txid_expr: &str) -> String {
    format!(
        "(SELECT value FROM monitor_state \
          WHERE key = '{KEPT_PLACE_PREFIX}' || lower({txid_expr}))"
    )
}

/// Each of `ids` keeps its place, ahead of every place kept before.
pub(crate) async fn keep_places_on(
    conn: &mut SqliteConnection,
    ids: &std::collections::BTreeSet<i64>,
) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO monitor_state (key, value, updated_at) \
         SELECT '{KEPT_PLACE_PREFIX}' || lower(t.txid), last.at + 1, CURRENT_TIMESTAMP \
         FROM json_each(?) kept CROSS JOIN transactions t ON t.transaction_id = kept.value \
           CROSS JOIN (SELECT COALESCE(MAX(value), 0) AS at FROM monitor_state \
             WHERE key >= '{KEPT_PLACE_PREFIX}' AND key < '{KEPT_PLACE_PREFIX}g') last \
         WHERE t.txid IS NOT NULL \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value"
    )))
    .bind(serde_json::to_string(ids)?)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The SQL value "when a node was first heard to have `txid_expr`", in
/// seconds, `NULL` where none was: the earliest `seen_at` of its rows of a
/// node's word, or the time kept of one heard before them, whatever word was
/// written over it since. A time that does not read is later than every one
/// that does.
pub(crate) fn first_node_word(txid_expr: &str) -> String {
    format!(
        "(SELECT MIN(at) FROM ( \
           SELECT COALESCE(unixepoch(seen_at), {}) AS at FROM broadcast_seen \
           WHERE txid = {txid_expr} AND status IN ({NODE_WORDS}) \
           UNION ALL SELECT value FROM monitor_state \
           WHERE key = '{FIRST_NODE_WORD_PREFIX}' || lower({txid_expr})))",
        i64::MAX
    )
}

/// A word of `txid` is about to be written over a node's, or the node's to be
/// heard again, which moves the time its row keeps: that of the first is kept,
/// once, where the payment shares a coin with another (`contested_change`),
/// whose order it says. Of any other payment nothing is written.
pub(crate) async fn keep_first_node_word_on(conn: &mut SqliteConnection, txid: &str) -> Result<()> {
    // The memory of a broadcaster is kept in a store with no other table too.
    let whole: bool = sqlx::query_scalar(
        "SELECT COUNT(*) = 3 FROM sqlite_master WHERE type = 'table' \
         AND name IN ('monitor_events', 'monitor_state', 'transactions')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !whole {
        return Ok(());
    }
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO monitor_state (key, value, updated_at) \
         SELECT '{FIRST_NODE_WORD_PREFIX}' || lower(?1), first.at, CURRENT_TIMESTAMP \
         FROM (SELECT MIN(unixepoch(seen_at)) AS at FROM broadcast_seen \
               WHERE txid IN (?1, lower(?1), upper(?1)) AND status IN ({NODE_WORDS})) first \
         WHERE first.at IS NOT NULL AND EXISTS (SELECT 1 FROM monitor_events e \
           CROSS JOIN transactions t ON t.transaction_id = \
             CASE WHEN json_valid(e.details) THEN json_extract(e.details, '$.transactionId') END \
           WHERE e.event = 'inputHeldByAnother' AND lower(t.txid) = lower(?1) \
             AND t.status NOT IN ('failed', 'completed')) \
         ON CONFLICT(key) DO NOTHING"
    )))
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The transactions `ids` ended, or share a coin with no other any more: none
/// of them keeps a place.
pub(crate) async fn give_up_places_on(conn: &mut SqliteConnection, ids: &[i64]) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM monitor_state WHERE key IN ( \
           SELECT '{KEPT_PLACE_PREFIX}' || lower(t.txid) FROM json_each(?) asked \
             CROSS JOIN transactions t ON t.transaction_id = asked.value)"
    )))
    .bind(serde_json::to_string(ids)?)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The transactions `ids` completed, ended, or share a coin with no other any
/// more: the time kept of the first word of each goes. Of one that is mined it
/// goes to the row that says so, which a proof taken back is read from
/// ([`keep_block_word_on`]).
pub(crate) async fn settle_first_node_words_on(
    conn: &mut SqliteConnection,
    ids: &[i64],
) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    let kept: Vec<(String, String, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT DISTINCT s.key, t.txid, s.value FROM json_each(?) asked \
           CROSS JOIN transactions t ON t.transaction_id = asked.value \
           CROSS JOIN monitor_state s ON s.key = '{FIRST_NODE_WORD_PREFIX}' || lower(t.txid)"
    )))
    .bind(serde_json::to_string(ids)?)
    .fetch_all(&mut *conn)
    .await?;
    for (key, txid, first) in kept {
        sqlx::query(
            "UPDATE broadcast_seen SET seen_at = datetime(?1, 'unixepoch') \
             WHERE txid = ?2 AND status = 'mined'",
        )
        .bind(first)
        .bind(&txid)
        .execute(&mut *conn)
        .await?;
        sqlx::query("DELETE FROM monitor_state WHERE key = ?")
            .bind(&key)
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

/// The rows of `monitor_state` a purge takes: no time and no place is kept of a
/// payment that no longer stands, nor a time of one that is mined.
pub(crate) fn stray_first_node_words() -> String {
    let stray = |prefix: &str, over: &str| {
        let txid = format!("substr(key, {})", prefix.len().saturating_add(1));
        format!(
            "key >= '{prefix}' AND key < '{prefix}g' AND NOT EXISTS ( \
               SELECT 1 FROM transactions t WHERE t.txid IN ({txid}, upper({txid})) \
               AND t.status NOT IN ({over}))"
        )
    };
    format!(
        "monitor_state WHERE ({}) OR ({})",
        stray(FIRST_NODE_WORD_PREFIX, "'failed', 'completed'"),
        stray(KEPT_PLACE_PREFIX, "'failed'")
    )
}

/// The SQL condition "the received payment `txid_expr` is taken": a stored
/// proof whose root was checked ([`checked_proof_condition`]), or a node's
/// word of it, unless this store takes one on its proof alone or a proof in
/// it has beaten the payment ([`beaten_condition`]). Read by the
/// door ([`was_taken`]), the write that applies a take and the per-user
/// `review_status` heal.
pub(crate) fn taken_condition(txid_expr: &str) -> String {
    format!(
        "({} OR ({} AND NOT EXISTS (SELECT 1 FROM monitor_state \
         WHERE key = '{RECEIVED_TAKE_KEY}' AND value = {CHECKED_PROOF_ALONE}) AND NOT {}))",
        checked_proof_condition(txid_expr),
        node_condition(txid_expr),
        beaten_condition(txid_expr)
    )
}

/// The SQL condition "the received payment `txid_expr` stands": a node's word
/// of it is on record and no proof in this store has beaten it, or its own
/// proof is checked, whatever this store takes a payment on.
pub(crate) fn reachable_condition(txid_expr: &str) -> String {
    reachable_where(txid_expr, &node_condition(txid_expr))
}

/// [`reachable_condition`], `node` standing for "a node's word is on record".
fn reachable_where(txid_expr: &str, node: &str) -> String {
    format!(
        "({} OR ({node} AND NOT {}))",
        checked_proof_condition(txid_expr),
        beaten_condition(txid_expr)
    )
}

/// Keeps that `txid` is a confiscation transaction, for
/// [`spendable_condition`]: what the library read of its bytes, in the write
/// that stores them, or that takes its proof back. It stays true, so nothing
/// takes it away.
pub(crate) async fn note_confiscation_on(conn: &mut SqliteConnection, txid: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO monitor_state (key, value, updated_at) \
         VALUES (? || lower(?), 1, CURRENT_TIMESTAMP) ON CONFLICT(key) DO NOTHING",
    )
    .bind(CONFISCATION_PREFIX)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The SQL condition "an action may spend a coin of the received payment `t`,
/// a row of `transactions`": its proof is checked, or a node holds it and no
/// proof in this store has beaten it. Where the action is not `named`, naming
/// no rule, the payment also arrived over proven parents alone: one over a
/// parent with no proof, or whose arrival is not known (`arrivals.rs`), waits
/// for its own proof then, whatever the host asks.
///
/// The coin of a confiscation transaction waits for its own proof whatever the
/// action names: a node spends it 1,000 blocks after the one that holds it, and
/// with no proof that stands there is no block to count from. It stays counted.
/// `no_confiscation` is [`no_confiscation_condition`]'s answer: nearly every
/// store holds none, and its statements, one a coin picked, are written without
/// that question.
pub(crate) fn spendable_condition(named: bool, no_confiscation: bool) -> String {
    spendable_where(named, no_confiscation, &node_condition("t.txid"))
}

/// [`spendable_condition`] of a payment a node holds, whether or not one does.
pub(super) fn spendable_on_a_nodes_word(named: bool) -> String {
    spendable_where(named, false, "1")
}

fn spendable_where(named: bool, no_confiscation: bool, node: &str) -> String {
    let reachable = reachable_where("t.txid", node);
    if named && no_confiscation {
        return reachable;
    }
    let arrived = if named {
        ""
    } else {
        " AND EXISTS (SELECT 1 FROM action_records a \
         WHERE a.transaction_id = t.transaction_id AND a.over_unproven = 0)"
    };
    let confiscation = if no_confiscation {
        String::new()
    } else {
        format!(
            " AND NOT EXISTS (SELECT 1 FROM monitor_state \
             WHERE key = '{CONFISCATION_PREFIX}' || lower(t.txid))"
        )
    };
    format!(
        "({} OR ({reachable}{arrived}{confiscation}))",
        checked_proof_condition("t.txid")
    )
}

/// The SQL condition "`txid_expr` is a confiscation transaction the store
/// holds no checked proof of": nobody judged it as it stands.
pub(crate) fn unproven_confiscation_condition(txid_expr: &str) -> String {
    format!(
        "(EXISTS (SELECT 1 FROM monitor_state \
         WHERE key = '{CONFISCATION_PREFIX}' || lower({txid_expr})) AND NOT {})",
        checked_proof_condition(txid_expr)
    )
}

/// The SQL condition "no transaction whose bytes this store holds is noted as
/// a confiscation transaction": one seek of the keys that begin so.
pub(crate) fn no_confiscation_condition() -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM monitor_state WHERE key > '{CONFISCATION_PREFIX}' \
         AND key < '{CONFISCATION_PREFIX}g')"
    )
}

/// The SQL condition "a node's word of `txid_expr`, or a checked proof, is on
/// record".
pub(crate) fn node_or_proof_condition(txid_expr: &str) -> String {
    format!(
        "({} OR {})",
        node_condition(txid_expr),
        checked_proof_condition(txid_expr)
    )
}

/// [`node_or_proof_condition`], asked of one `txid`.
pub(crate) async fn a_node_holds(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    let sql = format!("SELECT {}", node_or_proof_condition("?1"));
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(txid)
        .fetch_one(&mut *conn)
        .await?)
}

/// Refuses the coin of the received payment `txid`, the row `transaction_id`,
/// where the action, `named` or not, may not spend it
/// ([`spendable_condition`]): [`crate::Error::PaymentHeld`], with the word the
/// payment stands on.
pub(crate) async fn refuse_unreachable(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    txid: &str,
    named: bool,
) -> Result<()> {
    let sql = format!(
        "SELECT t.transaction_id, {} AS spendable, {} AS node, \
           EXISTS (SELECT 1 FROM broadcast_seen \
                   WHERE txid = t.txid AND status = 'accepted') AS broadcaster \
         FROM transactions t WHERE t.transaction_id = ?",
        spendable_condition(named, false),
        node_condition("t.txid")
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(transaction_id)
        .fetch_one(&mut *conn)
        .await?;
    if get(&row, "spendable")? {
        return Ok(());
    }
    Err(crate::Error::PaymentHeld {
        txid: txid.to_string(),
        word: match (get(&row, "node")?, get(&row, "broadcaster")?) {
            (true, _) => ReceivedWord::Node,
            (_, true) => ReceivedWord::Broadcaster,
            _ => ReceivedWord::NoBroadcaster,
        },
    })
}

/// THE PROOF OF `txid` IS TAKEN BACK. A block that held a payment and then
/// stopped standing is a node's word of it still: a reorganisation takes no
/// honest payment out of a balance, and gives back no coin of one the wallet
/// sent. So where the proof had been checked and the store holds a row of the
/// txid, received or its own, that word is kept: `seen`, by
/// [`REPLACED_BLOCK`]. From a proof nobody checked nothing is known, and
/// nothing is kept. Called ahead of the write that removes the proof and its
/// check; [`settle_received_on`] follows it. The word keeps the time of the
/// first one heard, so what stood ahead of a rival stands ahead of it still.
pub(crate) async fn keep_block_word_on(conn: &mut SqliteConnection, txid: &str) -> Result<()> {
    // Of a row an earlier version stored, nobody has asked yet.
    let raw: Option<Vec<u8>> = sqlx::query_scalar("SELECT raw_tx FROM proven_txs WHERE txid = ?")
        .bind(txid)
        .fetch_optional(&mut *conn)
        .await?;
    if raw.is_some_and(|raw| Transaction::from_binary(&raw).is_ok_and(|tx| is_one(&tx))) {
        note_confiscation_on(conn, txid).await?;
    }
    let sql = format!(
        "SELECT {} AND EXISTS (SELECT 1 FROM transactions WHERE txid = ?1)",
        checked_proof_condition("?1")
    );
    let held_by_a_block: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(txid)
        .fetch_one(&mut *conn)
        .await?;
    if held_by_a_block {
        // It is no new word: it stands from when a node was first heard.
        let first = format!("SELECT {}", first_node_word("?1"));
        let first: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(first))
            .bind(txid)
            .fetch_one(&mut *conn)
            .await?;
        record_take_on(conn, txid, REPLACED_BLOCK, BROADCAST_STATUS_SEEN).await?;
        sqlx::query(
            "UPDATE broadcast_seen SET seen_at = COALESCE(datetime(?1, 'unixepoch'), seen_at) \
             WHERE txid = ?2 AND provider = ?3",
        )
        .bind(first)
        .bind(txid)
        .bind(REPLACED_BLOCK)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// The received rows of `txid` that wait for a proof, written by the one
/// definition of taken on what the store holds now, its proof gone.
pub(crate) async fn settle_received_on(conn: &mut SqliteConnection, txid: &str) -> Result<()> {
    let rows: Vec<i64> = sqlx::query_scalar(
        "SELECT transaction_id FROM transactions \
         WHERE txid = ? AND is_outgoing = 0 AND status IN ('unproven', 'sending')",
    )
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?;
    if rows.is_empty() {
        return Ok(());
    }
    // A proof that came while this payment's own stood met no row to hold.
    super::beaten::withhold_held_on(conn, txid).await?;
    write_by_definition_on(conn, &rows).await?;
    // A row written with its proof has no record of how it arrived.
    super::arrivals::read_unread_on(conn).await
}

/// THE ONE WRITE THAT HOLDS A RECEIVED ROW THAT WAS COUNTED. Each of `rows`
/// that waits for its proof reads what the definition says
/// ([`taken_condition`]): taken, `unproven`; not taken, `sending`, the state
/// the door writes for a held payment. The row's status and `updated_at` are
/// all that is written: its outputs stay as they are, in no balance, no
/// listing and no pick by the status of their transaction. Returns how many
/// rows moved.
pub(crate) async fn write_by_definition_on(
    conn: &mut SqliteConnection,
    rows: &[i64],
) -> Result<u64> {
    let sql = format!(
        "UPDATE transactions SET updated_at = ?2, \
           status = CASE status WHEN 'unproven' THEN 'sending' ELSE 'unproven' END \
         WHERE transaction_id IN (SELECT value FROM json_each(?1)) AND is_outgoing = 0 \
           AND status IN ('unproven', 'sending') AND (status = 'unproven') <> {}",
        taken_condition("transactions.txid")
    );
    Ok(sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(serde_json::to_string(rows)?)
        .bind(chrono::Utc::now())
        .execute(&mut *conn)
        .await?
        .rows_affected())
}

/// Is every live row of `txid` a held receipt (`sending`, received)? False
/// with no live row.
pub(crate) async fn only_held_receipts(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    let (live, held): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*), COALESCE(SUM(status = 'sending' AND is_outgoing = 0), 0) \
         FROM transactions WHERE txid = ? AND status NOT IN ('failed', 'completed')",
    )
    .bind(txid)
    .fetch_one(&mut *conn)
    .await?;
    Ok(live > 0 && live == held)
}

/// Is `txid` a received payment held on a broadcaster's receipt of its bytes:
/// `accepted` on record, no node's word and no checked proof?
pub(crate) async fn held_on_its_bytes(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    let received: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM broadcast_seen WHERE txid = ? AND status = 'accepted')",
    )
    .bind(txid)
    .fetch_one(&mut *conn)
    .await?;
    Ok(received && only_held_receipts(conn, txid).await? && !a_node_holds(conn, txid).await?)
}

/// The least word this store takes a received payment on.
pub(crate) async fn received_take(conn: &mut SqliteConnection) -> Result<ReceivedTake> {
    let value: Option<i64> = sqlx::query_scalar("SELECT value FROM monitor_state WHERE key = ?")
        .bind(RECEIVED_TAKE_KEY)
        .fetch_optional(&mut *conn)
        .await?;
    Ok(take_of(value))
}

/// The [`ReceivedTake`] a stored value is.
pub(super) fn take_of(value: Option<i64>) -> ReceivedTake {
    match value {
        Some(CHECKED_PROOF_ALONE) => ReceivedTake::CheckedProof,
        Some(NODE_COUNTED) => ReceivedTake::NodeCounted,
        _ => ReceivedTake::Node,
    }
}

impl super::storage_sqlx::StorageSqlx {
    /// Keep `least` as the least word a received payment is taken on, for
    /// every handle and process on this store, from the next take on: a
    /// payment taken before stays taken, and one held for its proof alone is
    /// taken where the word is a node's again. Written only where it differs,
    /// and then said, once, with what stood before.
    pub(super) async fn keep_received_take(&self, least: ReceivedTake) -> Result<()> {
        if self.kept_received_take().await? == least {
            return Ok(());
        }
        // A row a sync or an earlier version wrote is met before any is taken.
        self.hold_beaten_received().await?;
        let mut tx = self.write_tx().await?;
        // Read again under the lock: another process may have written it.
        let before = received_take(&mut tx).await?;
        if before == least {
            return Ok(());
        }
        let kept = match least {
            ReceivedTake::Node => None,
            ReceivedTake::NodeCounted => Some(NODE_COUNTED),
            ReceivedTake::CheckedProof => Some(CHECKED_PROOF_ALONE),
        };
        match kept {
            None => sqlx::query("DELETE FROM monitor_state WHERE key = ?").bind(RECEIVED_TAKE_KEY),
            Some(kept) => sqlx::query(
                "INSERT INTO monitor_state (key, value, updated_at) VALUES (?, ?, CURRENT_TIMESTAMP) \
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = CURRENT_TIMESTAMP",
            )
            .bind(RECEIVED_TAKE_KEY)
            .bind(kept),
        }
        .execute(&mut *tx)
        .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE transactions SET status = 'unproven', updated_at = ? \
             WHERE is_outgoing = 0 AND status = 'sending' AND {}",
            taken_condition("transactions.txid")
        )))
        .bind(chrono::Utc::now())
        .execute(&mut *tx)
        .await?;
        super::storage_sqlx::commit(tx).await?;
        tracing::warn!(
            old = ?before,
            new = ?least,
            marker = "received_take_changed",
            "the least word this store takes a received payment on is changed, for every wallet and process on it"
        );
        Ok(())
    }

    /// What [`Self::keep_received_take`] last kept, by whichever process.
    pub(super) async fn kept_received_take(&self) -> Result<ReceivedTake> {
        received_take(&mut *self.pool().acquire().await?).await
    }
}

/// Is `txid`, as a received payment, taken ([`taken_condition`])? A received
/// transaction with no checked proof that was not taken is held (`sending`).
pub(crate) async fn was_taken(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    let sql = format!("SELECT {}", taken_condition("?1"));
    let taken: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(txid)
        .fetch_one(&mut *conn)
        .await?;
    Ok(taken)
}

/// Record a take the writer observed on its own connection, inside the
/// write that moves the row to `unproven`, so the row's word and the record
/// never disagree whichever services a host built: `provider` an instance's
/// name with the word its answer is, `chain` with `seen` for a status source that
/// holds the transaction, or [`REPLACED_BLOCK`]. The ladder keeps a stronger record as it is.
pub(crate) async fn record_take_on(
    conn: &mut SqliteConnection,
    txid: &str,
    provider: &str,
    word: &str,
) -> Result<()> {
    super::broadcast_seen::record_broadcast_status_on(conn, txid, provider, word).await
}

/// The data statement of migration 006.
pub(crate) const MIGRATION_006_HELD_RECEIPTS_SQL: &str =
    include_str!("migrations/006_held_receipts.sql");

/// Name of migration 006, as `StorageSqlx::migrate` reports it.
pub(crate) const MIGRATION_006_HELD_RECEIPTS_NAME: &str = "006_held_receipts";

/// Move every held receipt a store holds as `unproven` to `sending`
/// (migration 006; idempotent). Called on `make_available()`, after 002
/// and 005, whose `broadcast_seen` and `proof_root_checks` the statement
/// reads, and after 009, which turns the memory's old `accepted` rows: a
/// row this statement spares on a record of a take is spared at every
/// later open too.
pub(crate) async fn move_held_receipts(pool: &Pool<Sqlite>) -> Result<()> {
    super::broadcast_seen::apply_migration_sql(
        pool,
        MIGRATION_006_HELD_RECEIPTS_NAME,
        MIGRATION_006_HELD_RECEIPTS_SQL,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::{taken_condition, CHECKED_PROOF_JOIN, MIGRATION_006_HELD_RECEIPTS_SQL, NODE_WORDS};

    /// Migration 006's statement, its comment lines out.
    fn statement() -> String {
        MIGRATION_006_HELD_RECEIPTS_SQL
            .lines()
            .filter(|l| !l.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// `sql` with every run of whitespace one space.
    fn folded(sql: &str) -> String {
        sql.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    /// The migration and the door read the same stored proof whose root was
    /// checked. Their words differ: the migration keeps the rule of the rows
    /// it is about, `accepted` among them, and the door reads a node's alone.
    #[test]
    fn the_migration_keeps_accepted_and_the_door_reads_a_nodes_word() {
        let sql = statement();
        let join = folded(CHECKED_PROOF_JOIN);
        assert!(
            folded(&sql).contains(&format!("SELECT p.txid FROM {join})")),
            "the migration reads the checked proof: {sql}"
        );
        assert!(
            folded(&taken_condition("?1"))
                .contains(&format!("SELECT 1 FROM {join} WHERE p.txid = ?1)")),
            "the door reads the same checked proof"
        );
        let record = format!("broadcast_seen WHERE status IN ('accepted', {NODE_WORDS})");
        assert!(sql.contains(&record), "{sql}");
        assert!(
            taken_condition("?1").contains(&format!(
                "broadcast_seen WHERE txid = ?1 AND status IN ({NODE_WORDS})"
            )),
            "the door reads a node's words"
        );
    }

    /// The read ahead of 006 is built from the statement's own condition:
    /// the statement is `UPDATE transactions SET ... WHERE <c>` and the read
    /// `SELECT EXISTS (SELECT 1 FROM transactions WHERE <c>)`, the same
    /// `<c>` byte for byte.
    #[test]
    fn the_read_ahead_of_006_is_its_own_condition() {
        let statements = crate::storage::sqlx::broadcast_seen::migration_statements(
            MIGRATION_006_HELD_RECEIPTS_SQL,
        );
        assert_eq!(statements.len(), 1, "006 is one statement");
        let update = &statements[0];
        let guard = crate::storage::sqlx::broadcast_seen::data_statement_guard(update)
            .expect("006 is a data statement with a read ahead of it");
        let condition = guard
            .strip_prefix("SELECT EXISTS (SELECT 1 FROM transactions WHERE ")
            .and_then(|c| c.strip_suffix(')'))
            .expect("the read names the statement's table");
        let (head, tail) = update.split_once("\nWHERE ").expect("one WHERE line");
        assert!(
            head.starts_with("UPDATE transactions\nSET status = 'sending'"),
            "{head}"
        );
        assert!(!head.to_ascii_uppercase().contains("WHERE"), "{head}");
        assert_eq!(
            condition,
            tail.trim(),
            "the read and the write share the condition"
        );
        let join = folded(CHECKED_PROOF_JOIN);
        assert!(
            folded(condition).contains(&join),
            "the read reads the checked proof"
        );
    }
}
