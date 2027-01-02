//! A TAKE HEARD AFTER A RELEASE MADE ON NO EVIDENCE, and the one recovery
//! of a `failed` transaction's inputs.
//!
//! THE RULE IS BY STATE (the keeper's readings 18 and 20 of section 30,
//! the broadcaster charter's B4 (d)): a `failed` outgoing row whose inputs
//! are released, with no competitor's checked proof on record against it,
//! was released on no evidence, whichever act released it (the host's
//! abort, an end by count, a fail on a broadcaster's word). In the one
//! write that applies a take (`competitor_proof::apply_take_on`), behind
//! the competitor guard, each `failed` outgoing row of the txid reads one
//! of three states ([`failed_outgoing_rows`]):
//!
//! - RELEASED (no output row marked spent by it, no evidence): recovered
//!   ([`recover_released_on`]): the transaction `unproven`, each input still
//!   free marked spent by it again, its own outputs that nothing spent
//!   spendable again, the request `unmined`, the cause on the request's
//!   history naming the instances (`takenAfterAbort` where the abort's mark
//!   names the outputs it closed, `takenAfterRelease` where no mark is
//!   there and the outputs are read from the row).
//! - LOCKED (an input still marked spent by it: the retire path's
//!   `failed`, whichever of its inputs the locked-input re-check gave
//!   back): it stays ended; every input of it still free is marked spent
//!   by it again in the take's write; the take is recorded as a hint
//!   (`takeHeldAsHint`) and the request keeps its word, raised only for a
//!   live row of another user of the store.
//! - EVIDENCE (a `locked_input_checks` row `spent-proven` at one of its
//!   input outpoints, on the wallet's row of the coin spent by it or by
//!   nothing, evidence against the txid: its recorded spender, a proof row
//!   this store checked whose bytes spend it, is another txid, or none is
//!   on record and the txid holds no checked proof,
//!   `word_scope::spent_proven_against_on`): the take is refused as a standing competitor's checked
//!   proof refuses it (`competitor_proof::apply_take_on`): nothing is
//!   recovered, no row lifted, no take recorded, the request keeps its
//!   word and a `takeNotCounted` note names the rows.
//!
//! A RECEIVED PAYMENT ALL OF WHOSE ROWS HAVE ENDED ([`EndedRows::received`])
//! comes back in that write by the same recovery on A NODE'S WORD alone,
//! whatever ended it: its row `unproven`, or `sending`, held, in a store that
//! takes one on its proof (`held_receipts.rs`), its outputs open again, its
//! end's record cleared. It has no locked state, since a coin of the wallet's
//! that it spends stays spent by it. One that a checked proof has beaten, at
//! whatever depth, stays ended. A broadcaster's receipt of it, or a success
//! that names nobody, brings nothing back: its rows and its request stay as
//! they ended, with a note. Beside a row of the wallet's own that comes back it
//! stays ended, so an output is counted once.
//!
//! A refusal of the wallet's own run leaves no record on an outgoing row:
//! the signing check refuses before anything is written. So a request
//! `unmined` beside a `failed` row whose inputs are released never stands
//! after a take: a coin offered while the network holds a spend of it.
//!
//! THE ABORT'S MARK ([`AbortMark`]): the abort writes, in its own write, the
//! request's history key `abort` naming who gave the payment up, the action
//! and the outputs it closed; the recovery reads it for those outputs and
//! marks it recovered (once).
//!
//! An input another action of the wallet spent meanwhile stays with that
//! action: the two are competitors. The recovery queues the recovered txid
//! on that action's request as its competitor (`competitorsQueued`), so the
//! competitor proof ask settles the two by a proof: one ask of the
//! recovered transaction's bytes and path per pass while that action's
//! request is live. The recovered transaction reads `unproven` meanwhile,
//! and its change is neither offered nor listed (`contested_change`).
//!
//! THE ONE RECOVERY OF INPUTS ([`remark_inputs_spent_on`]) has four
//! callers: the take after a release, the take beside a locked row, the
//! unfail task's recovery of a transaction failed on a false word
//! (`TakeRows::LiftFailed`), each inside the take's write, and a checked
//! proof's completion of a `failed` row (`proof_completion`).

use chrono::{DateTime, Utc};
use sqlx::SqliteConnection;

use super::abort_action::AbortedBy;
use super::end_record::{EndCause, Why};
use super::storage_sqlx::StorageSqlx;
use crate::storage::sqlx::stored_rows::{counted, flag, get};
use crate::Result;

/// The request's history key of the abort's mark.
const ABORT_KEY: &str = "abort";

/// THE ABORT'S MARK, on the request's history, which a sync carries (the
/// record beside the row, `end_record.rs`, it does not). It means the same in
/// every store that holds it: the action by its reference, the outputs by
/// their indexes in the transaction.
#[derive(Debug, Clone, Default)]
pub(crate) struct AbortMark {
    pub(crate) when: Option<DateTime<Utc>>,
    /// Who gave the payment up; an earlier version did not say.
    pub(crate) by: Option<AbortedBy>,
    pub(crate) reference: Option<String>,
    /// The action's row in the store that aborted it: what an earlier version
    /// finds the mark by, and how one of its own marks is found.
    pub(crate) transaction_id: Option<i64>,
    /// The indexes of the outputs the abort made unspendable, or left for the
    /// status review to.
    pub(crate) outputs: Option<Vec<u32>>,
    /// The same by their rows, as an earlier version names them.
    pub(crate) closed: Vec<i64>,
    /// A take has undone the abort.
    pub(crate) recovered: bool,
}

/// The mark's word for each of who gives a payment up.
const BY: [(&str, AbortedBy); 2] = [
    ("user", AbortedBy::ItsUser),
    ("monitor", AbortedBy::TheMonitor),
];

impl AbortMark {
    /// The mark on a request's history, where there is one.
    pub(crate) fn of(history: &str) -> Option<Self> {
        let history: serde_json::Value = serde_json::from_str(history).ok()?;
        let mark = history.get(ABORT_KEY)?;
        let text = |key: &str| mark.get(key).and_then(serde_json::Value::as_str);
        let list = |key: &str| mark.get(key).and_then(serde_json::Value::as_array);
        let when = text("when").and_then(|at| DateTime::parse_from_rfc3339(at).ok());
        let by = text("by").and_then(|by| BY.iter().find(|(word, _)| *word == by));
        let index = |vout: &serde_json::Value| u32::try_from(vout.as_u64()?).ok();
        let rows = |ids: &Vec<serde_json::Value>| ids.iter().filter_map(|id| id.as_i64()).collect();
        Some(Self {
            when: when.map(|at| at.with_timezone(&Utc)),
            by: by.map(|(_, by)| *by),
            reference: text("reference").map(str::to_string),
            transaction_id: mark
                .get("transactionId")
                .and_then(serde_json::Value::as_i64),
            outputs: list("outputs").map(|o| o.iter().filter_map(index).collect()),
            closed: list("closed").map(rows).unwrap_or_default(),
            recovered: mark.get("recovered").is_some(),
        })
    }

    /// The mark as this build writes it: the closed outputs by their place in
    /// the transaction (`outputs`), and no list of rows (`closed`), which an
    /// earlier build of this line wrote and [`Self::of`] still reads. 0.14.0
    /// is the first tagged version that reads a mark. A LATER CHANGE OF THIS
    /// FORM WRITES THE OLD FIELDS BESIDE THE NEW ONES: a host may move a store
    /// back between tagged versions, and the older one reads what it knows.
    fn written(&self) -> serde_json::Value {
        let by = self.by.and_then(|by| BY.iter().find(|(_, of)| *of == by));
        serde_json::json!({
            "when": self.when.map(|at| at.to_rfc3339()),
            "by": by.map(|(word, _)| *word),
            "reference": self.reference,
            "transactionId": self.transaction_id,
            "outputs": self.outputs,
        })
    }

    /// Whether it stands and is of the action `reference`, as far as it says.
    pub(crate) fn may_be_of(&self, reference: &str) -> bool {
        let named = self.reference.as_deref();
        !self.recovered && named.is_none_or(|named| named == reference)
    }

    /// Why the payment ended, by the mark.
    pub(crate) fn cause(&self) -> EndCause {
        match self.by {
            Some(AbortedBy::ItsUser) => EndCause::AbortedByUser,
            Some(AbortedBy::TheMonitor) => EndCause::AgedOut,
            None => EndCause::Aborted,
        }
    }

    pub(crate) fn why(&self) -> Why<'_> {
        Why {
            outputs: self.outputs.as_deref(),
            ..Why::of(self.cause())
        }
    }
}

/// The history with the abort's `mark`.
pub(crate) fn mark_abort(history: &str, mark: &AbortMark) -> String {
    let mut object = match serde_json::from_str::<serde_json::Value>(history) {
        Ok(serde_json::Value::Object(map)) => map,
        _ if history.trim().is_empty() => serde_json::Map::new(),
        _ => {
            let mut map = serde_json::Map::new();
            map.insert("previous".to_string(), serde_json::Value::from(history));
            map
        }
    };
    object.insert(ABORT_KEY.to_string(), mark.written());
    serde_json::Value::Object(object).to_string()
}

/// Write the abort's `mark` on `txid`'s request, in the abort's write. The
/// request's stamp moves with it, so the next sync carries the mark.
pub(crate) async fn write_abort_mark(
    conn: &mut SqliteConnection,
    txid: &str,
    mark: &AbortMark,
    now: DateTime<Utc>,
) -> Result<()> {
    let row: Option<(i64, String)> =
        sqlx::query_as("SELECT proven_tx_req_id, history FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    let Some((id, history)) = row else {
        return Ok(());
    };
    sqlx::query("UPDATE proven_tx_reqs SET history = ?, updated_at = ? WHERE proven_tx_req_id = ?")
        .bind(mark_abort(&history, mark))
        .bind(now)
        .bind(id)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// What a `failed` outgoing row of the txid reads by its state, at the take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailedState {
    /// Its inputs released and no evidence on record: a release made on no
    /// evidence (an abort, an end by count, a fail on a broadcaster's
    /// word), recovered by the take.
    Released,
    /// An input still marked spent by it (the retire path's `failed`): no
    /// coin is offered, nothing is recovered.
    Locked,
    /// A competitor's checked proof on record against it (a
    /// `locked_input_checks` row `spent-proven` at one of its input
    /// outpoints, the row spent by it or by nothing, evidence against the
    /// txid by `word_scope::spent_proven_against_on`): nothing is recovered.
    Evidence,
}

/// A `failed` row of the txid and its state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FailedRow {
    pub(crate) transaction_id: i64,
    pub(crate) state: FailedState,
}

/// Every `failed` outgoing row of `txid` with its state, and every one that
/// reads `unfail`, which gave its coins back as a `failed` one did, read on the
/// take's write. `outpoints` are the outpoints the txid's bytes spend.
pub(crate) async fn failed_outgoing_rows(
    conn: &mut SqliteConnection,
    txid: &str,
    outpoints: &[(String, u32)],
) -> Result<Vec<FailedRow>> {
    Ok(ended_rows(conn, txid, outpoints).await?.outgoing)
}

/// The rows of a txid that have ended, as a take reads them.
pub(crate) struct EndedRows {
    /// As [`failed_outgoing_rows`] answers them.
    pub(crate) outgoing: Vec<FailedRow>,
    /// The `failed` received rows, where every row of the txid has ended; none
    /// where one has not. Each is [`FailedState::Released`]: a coin of the
    /// wallet's that such a payment spends stays spent by it when it ends, and
    /// what keeps one ended is a checked proof alone, which the take's
    /// judgement reads (`beaten.rs`), never a mark that names no spender, since
    /// the payment may be that spender.
    pub(crate) received: Vec<FailedRow>,
}

/// The ended rows of `txid`, both directions of them in one statement, since
/// every take asks.
pub(crate) async fn ended_rows(
    conn: &mut SqliteConnection,
    txid: &str,
    outpoints: &[(String, u32)],
) -> Result<EndedRows> {
    let ids: Vec<(i64, bool)> = sqlx::query_as(
        "SELECT transaction_id, is_outgoing FROM transactions \
         WHERE txid = ? AND status IN ('failed', 'unfail') \
           AND (is_outgoing = 1 OR status = 'failed') \
         ORDER BY transaction_id",
    )
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?;
    let (ids, received): (Vec<_>, Vec<_>) = ids.into_iter().partition(|(_, outgoing)| *outgoing);
    let stands = !received.is_empty() && {
        let live = "SELECT EXISTS (SELECT 1 FROM transactions \
                    WHERE txid = ? AND status NOT IN ('failed', 'unfail'))";
        let live = sqlx::query_scalar(live).bind(txid);
        live.fetch_one(&mut *conn).await?
    };
    let released = |(transaction_id, _)| FailedRow {
        transaction_id,
        state: FailedState::Released,
    };
    let received = received.into_iter().filter(|_| !stands);
    let received = received.map(released).collect();
    let mut rows = Vec::with_capacity(ids.len());
    for (transaction_id, _) in ids {
        let mut evidence = false;
        for outpoint in outpoints {
            if super::word_scope::spent_proven_against_on(
                &mut *conn,
                txid,
                outpoint,
                Some(transaction_id),
            )
            .await?
            {
                evidence = true;
                break;
            }
        }
        let locked: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM outputs WHERE spent_by = ?")
            .bind(transaction_id)
            .fetch_one(&mut *conn)
            .await?;
        let state = if evidence {
            FailedState::Evidence
        } else if locked > 0 {
            FailedState::Locked
        } else {
            FailedState::Released
        };
        rows.push(FailedRow {
            transaction_id,
            state,
        });
    }
    Ok(EndedRows {
        outgoing: rows,
        received,
    })
}

/// The rows of the outputs the abort's mark on `txid`'s request names as
/// closed, when the mark is of the action `transaction_id` and no take has
/// recovered it.
async fn abort_mark_for(
    conn: &mut SqliteConnection,
    txid: &str,
    transaction_id: i64,
) -> Result<Option<Vec<i64>>> {
    let held: Option<(String, String)> = sqlx::query_as(
        "SELECT r.history, t.reference FROM proven_tx_reqs r, transactions t \
         WHERE r.txid = ? AND t.transaction_id = ?",
    )
    .bind(txid)
    .bind(transaction_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((history, reference)) = held else {
        return Ok(None);
    };
    let Some(mark) = AbortMark::of(&history).filter(|mark| mark.may_be_of(&reference)) else {
        return Ok(None);
    };
    if mark.reference.is_none() && mark.transaction_id != Some(transaction_id) {
        return Ok(None);
    }
    let Some(outputs) = &mark.outputs else {
        return Ok(Some(mark.closed));
    };
    let rows = sqlx::query_scalar(
        "SELECT output_id FROM outputs WHERE transaction_id = ? \
           AND vout IN (SELECT value FROM json_each(?)) ORDER BY output_id",
    )
    .bind(transaction_id)
    .bind(serde_json::to_string(outputs)?)
    .fetch_all(&mut *conn)
    .await?;
    Ok(Some(rows))
}

/// Append `note` to `txid`'s request's history, on the caller's write (no
/// request, nothing written).
pub(crate) async fn note_request_on(
    conn: &mut SqliteConnection,
    txid: &str,
    note: serde_json::Value,
) -> Result<()> {
    let row: Option<(i64, String)> =
        sqlx::query_as("SELECT proven_tx_req_id, history FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    let Some((id, history)) = row else {
        return Ok(());
    };
    let history = super::storage_sqlx::append_req_history_note(&history, txid, note);
    sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE proven_tx_req_id = ?")
        .bind(history)
        .bind(id)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Open again `transaction_id`'s own outputs that nothing spent: those in
/// `closed`, or every one closed when `closed` is `None`. Returns the ids.
pub(crate) async fn open_own_outputs(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    closed: Option<Vec<i64>>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<i64>> {
    let closed: Vec<i64> = match closed {
        Some(closed) => closed,
        None => {
            sqlx::query_scalar(
                "SELECT output_id FROM outputs \
                 WHERE transaction_id = ? AND spendable = 0 AND spent_by IS NULL \
                 ORDER BY output_id",
            )
            .bind(transaction_id)
            .fetch_all(&mut *conn)
            .await?
        }
    };
    sqlx::query(
        "UPDATE outputs SET spendable = 1, updated_at = ? \
         WHERE transaction_id = ? AND spent_by IS NULL \
           AND output_id IN (SELECT value FROM json_each(?))",
    )
    .bind(now)
    .bind(transaction_id)
    .bind(serde_json::Value::from(closed.clone()).to_string())
    .execute(&mut *conn)
    .await?;
    // Nothing by its row; a transaction that stands may spend it by its bytes.
    let spent = shut_again_on(conn, &closed).await?;
    Ok(closed
        .into_iter()
        .filter(|id| !spent.contains(id))
        .collect())
}

/// Those of `opened`, outputs of a payment that came back, that a transaction
/// that stands spends or may spend: closed again.
async fn shut_again_on(
    conn: &mut SqliteConnection,
    opened: &[i64],
) -> Result<std::collections::HashSet<i64>> {
    if opened.is_empty() {
        return Ok(Default::default());
    }
    super::stored_spenders::close_or_hold_on(conn, opened, None, &Default::default()).await
}

/// The done-marker of [`StorageSqlx::return_change_left_closed`].
const LEFT_CLOSED_DONE: &str = "change_left_closed_returned";

impl StorageSqlx {
    /// ONCE A STORE: the outputs an earlier version left closed when it
    /// recovered a payment by an abort's mark that named none. Each one in a
    /// basket that nothing spent, of a payment that stands, is recorded for
    /// the unfail task, which opens it when a provider answers it unspent: a
    /// recovery of that task's own reads the same here, and closed them for
    /// it to ask.
    pub(crate) async fn return_change_left_closed(&self) -> Result<()> {
        const DONE: &str = "SELECT EXISTS (SELECT 1 FROM monitor_state WHERE key = ?)";
        let done = sqlx::query_scalar(DONE).bind(LEFT_CLOSED_DONE);
        if done.fetch_one(self.pool()).await? {
            return Ok(());
        }
        let now = chrono::Utc::now();
        let mut write = self.write_tx().await?;
        let payments: Vec<String> = sqlx::query_scalar(
            "SELECT r.txid FROM proven_tx_reqs r \
             WHERE instr(r.history, '\"recovered\"') > 0 \
               AND CASE WHEN json_valid(r.history) \
                   THEN json_extract(r.history, '$.abort.recovered') IS NOT NULL \
                    AND json_type(r.history, '$.abort.outputs') IS NULL \
                    AND COALESCE(json_array_length(r.history, '$.abort.closed'), 0) = 0 END \
               AND EXISTS (SELECT 1 FROM transactions t CROSS JOIN outputs o \
                     ON o.transaction_id = t.transaction_id \
                   WHERE t.txid = r.txid AND t.status <> 'failed' AND +o.spendable = 0 \
                     AND +o.spent_by IS NULL AND +o.basket_id IS NOT NULL)",
        )
        .fetch_all(&mut *write)
        .await?;
        for txid in &payments {
            super::stored_spenders::record_withheld_of(&mut write, txid, now).await?;
        }
        sqlx::query("INSERT OR IGNORE INTO monitor_state (key, value) VALUES (?, ?)")
            .bind(LEFT_CLOSED_DONE)
            .bind(i64::from(counted(payments.len())))
            .execute(&mut *write)
            .await?;
        super::storage_sqlx::commit(write).await
    }
}

/// The note of a broadcaster's refusal heard outside a post: a hint.
pub(super) const REFUSAL_HINT: &str = "broadcasterRefusalHint";

/// The notes on a request's history that record bytes handed to an
/// instance: the door's post, the wallet's own post (its stored post's
/// words and its immediate post's hint), send-waiting's post, a refusal
/// heard from a broadcaster, a lost proof's re-announce, a refused offer of
/// a payment the network forgot; and the note written ahead of every post,
/// that its bytes are leaving (`post_record.rs`), which is there also where
/// the post's own record was cut off.
const POST_NOTES: [&str; 8] = [
    super::post_record::SUBMISSION_STARTED,
    "doorPost",
    "processActionPost",
    "immediateBroadcastHint",
    "sendWaitingHint",
    REFUSAL_HINT,
    "lostProofAnnounce",
    super::storage_sqlx::OFFERED_AGAIN_NOTE,
];

/// Whether `note` is one of [`POST_NOTES`].
pub(super) fn records_a_post(note: &serde_json::Value) -> bool {
    let what = note.get("what").and_then(serde_json::Value::as_str);
    what.is_some_and(|what| POST_NOTES.contains(&what))
}

/// What the store's own records say of a `failed` descendant's bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PostRecord {
    /// A positive ground that the bytes never left: a request whose whole
    /// history reads and shows no post, or no request beside a row that was
    /// never signed.
    NeverPosted,
    /// A record of a post, or records the store cannot read whole: the
    /// bytes may have left, or the store cannot tell.
    MayHaveLeft,
}

/// What a request's `history` says of a post ([`post_record_on`]).
fn history_record(history: &str) -> PostRecord {
    let history = match serde_json::from_str::<serde_json::Value>(history) {
        Ok(serde_json::Value::Object(map)) => map,
        _ if history.trim().is_empty() => return PostRecord::NeverPosted,
        _ => return PostRecord::MayHaveLeft,
    };
    if history.contains_key("previous") {
        return PostRecord::MayHaveLeft;
    }
    let notes = match history.get("notes") {
        None => return PostRecord::NeverPosted,
        Some(serde_json::Value::Array(notes)) => notes,
        Some(_) => return PostRecord::MayHaveLeft,
    };
    if notes.len() >= super::storage_sqlx::REQ_HISTORY_NOTES_KEPT {
        return PostRecord::MayHaveLeft;
    }
    if notes.iter().any(records_a_post) {
        PostRecord::MayHaveLeft
    } else {
        PostRecord::NeverPosted
    }
}

/// Did the bytes of the descendant `transaction_id` (`txid` where its row
/// has one) leave for an instance, by the store's own records? "Never
/// posted" needs a positive ground; a missing record is not one.
///
/// - A `broadcast_seen` row for the txid naming an instance (any word: a
///   release turns an instance's row `rejected` and keeps it), or the
///   network's row with any word but the release's own `rejected`: may
///   have left.
/// - A request whose whole history reads (a JSON object with no `previous`
///   key, fewer notes than it keeps): never posted where no note of
///   [`POST_NOTES`] is on it (a `noSend` action's), else may have left.
/// - A request whose history the store cannot read whole (not a JSON
///   object, a `previous` key holding an older history kept unparsed, as
///   many notes as it keeps, the older ones evicted): cannot tell.
/// - NO REQUEST (the purge deletes an ended request with its history):
///   never posted only where the descendant's own row was never signed,
///   `transactions.txid` and `transactions.raw_tx` both empty (the signed
///   bytes and their txid reach the row in `process_action`'s write, the
///   one that makes the request; an action the wallet signed and never
///   handed to that write reads so, and the row's word before its end is
///   not kept). A signed row with no request: cannot tell.
///
/// `attempts` is not read: the abort, the release and the proof asks count
/// on it too.
async fn post_record_on(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    txid: Option<&str>,
) -> Result<PostRecord> {
    let signed: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM transactions WHERE transaction_id = ? \
         AND (COALESCE(txid, '') <> '' OR COALESCE(length(raw_tx), 0) > 0)",
    )
    .bind(transaction_id)
    .fetch_one(&mut *conn)
    .await?;
    let Some(txid) = txid.filter(|t| !t.is_empty()) else {
        return Ok(if signed == 0 {
            PostRecord::NeverPosted
        } else {
            PostRecord::MayHaveLeft
        });
    };
    let seen: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM broadcast_seen WHERE txid = ? \
         AND (provider <> 'network' OR status <> 'rejected')",
    )
    .bind(txid)
    .fetch_one(&mut *conn)
    .await?;
    if seen > 0 {
        return Ok(PostRecord::MayHaveLeft);
    }
    let history: Option<String> =
        sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    let Some(history) = history else {
        // No request: a missing record is not a no.
        return Ok(if signed == 0 {
            PostRecord::NeverPosted
        } else {
            PostRecord::MayHaveLeft
        });
    };
    Ok(history_record(&history))
}

/// Whether the store's own records show that the bytes of the row
/// `transaction_id` never left ([`post_record_on`]).
pub(super) async fn never_posted_on(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    txid: Option<&str>,
) -> Result<bool> {
    Ok(post_record_on(conn, transaction_id, txid).await? == PostRecord::NeverPosted)
}

/// A COIN WHOSE SPENDER WAS GIVEN UP (the keeper's reading 24): in the
/// write that recovers `transaction_id`, each of its outputs spent by a
/// `failed` descendant the store's records show was never posted
/// ([`post_record_on`]) is released: no spender, spendable as its other
/// outputs are. An output a descendant spent whose bytes may have left, or
/// of which the store cannot tell, stays as it is (it returns by that
/// descendant's own take, its proof, or a competitor's proof against it).
/// An output with a `spent-proven` check recorded at its own outpoint is
/// never released, nor one another transaction that stands spends by its
/// bytes (`stored_spenders::close_if_spent_here`). The descendant stays ended either way; only the
/// recovered row's own outputs are read. With `opens` false (the unfail
/// task) the spender is cleared and the output stays closed. Returns the ids.
async fn release_given_up_spends_on(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    opens: bool,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<i64>> {
    let spent: Vec<(i64, i64, Option<String>)> = sqlx::query_as(
        "SELECT o.output_id, d.transaction_id, d.txid FROM outputs o \
         JOIN transactions d ON d.transaction_id = o.spent_by \
         WHERE o.transaction_id = ? AND d.status = 'failed' ORDER BY o.output_id",
    )
    .bind(transaction_id)
    .fetch_all(&mut *conn)
    .await?;
    let mut released = Vec::new();
    for (output_id, descendant, spender) in spent {
        // The output's own verdict: a `spent-proven` check recorded at its
        // outpoint says the chain shows it spent, and it is not released.
        let spent_proven: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM locked_input_checks WHERE output_id = ? AND last_verdict = ?",
        )
        .bind(output_id)
        .bind(super::LOCKED_VERDICT_SPENT_PROVEN)
        .fetch_one(&mut *conn)
        .await?;
        if spent_proven > 0
            || post_record_on(conn, descendant, spender.as_deref()).await?
                != PostRecord::NeverPosted
        {
            continue;
        }
        sqlx::query(
            "UPDATE outputs SET spendable = ?, spent_by = NULL, updated_at = ? WHERE output_id = ?",
        )
        .bind(opens)
        .bind(now)
        .bind(output_id)
        .execute(&mut *conn)
        .await?;
        released.push(output_id);
    }
    let spent = shut_again_on(conn, &released).await?;
    released.retain(|id| !spent.contains(id));
    Ok(released)
}

/// After a recovery of `txid`'s row, on the take's write: an input another
/// live action holds stays with it, and the recovered txid is queued as
/// that action's competitor, so the competitor proof ask settles the two by
/// a proof; the abort's mark, where it named the row, is marked recovered.
/// Returns the holding actions' txids.
async fn queue_holders_on(
    conn: &mut SqliteConnection,
    txid: &str,
    was_marked: bool,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<String>> {
    let holders = super::proof_completion::losers_of(conn, txid).await?;
    for holder in &holders {
        super::proof_completion::queue_competitor_on(conn, holder, txid).await?;
    }
    if was_marked {
        sqlx::query(
            "UPDATE proven_tx_reqs SET history = json_set(history, '$.abort.recovered', ?) \
             WHERE txid = ?",
        )
        .bind(now.to_rfc3339())
        .bind(txid)
        .execute(&mut *conn)
        .await?;
    }
    Ok(holders)
}

/// What a recovery of a released row answers to.
#[derive(Debug, Clone, Copy)]
pub(crate) enum RecoveryCause<'a> {
    /// A take heard: each `(provider, word)`.
    Take(&'a [(&'a str, &'a str)]),
    /// The unfail task's recovery, the takes it heard: the transaction's
    /// own outputs stay closed in this write, and the task opens each one a
    /// provider answers unspent (`storage_sqlx/unfail.rs`).
    Unfail(&'a [(&'a str, &'a str)]),
}

impl<'a> RecoveryCause<'a> {
    /// The cause's name on the request's history and the takers it names.
    fn named(self, was_marked: bool) -> (&'static str, Vec<&'a str>) {
        match self {
            Self::Take(takers) | Self::Unfail(takers) => (
                if was_marked {
                    "takenAfterAbort"
                } else {
                    "takenAfterRelease"
                },
                takers.iter().map(|(p, _)| *p).collect(),
            ),
        }
    }
}

/// THE RECOVERY OF A ROW RELEASED ON NO EVIDENCE, on the caller's write
/// (see the module): each of `rows`, `failed` rows of `txid`, in
/// [`FailedState::Released`] is recovered. A received one then reads
/// `unproven` or `sending` by the one definition of taken
/// (`held_receipts::write_by_definition_on`), on the takes on record: the
/// caller records them first. One caller: the take's write. Returns how many
/// were recovered.
pub(crate) async fn recover_released_on(
    conn: &mut SqliteConnection,
    txid: &str,
    rows: &[FailedRow],
    cause: RecoveryCause<'_>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<usize> {
    let evidence: Vec<i64> = rows
        .iter()
        .filter(|r| r.state == FailedState::Evidence)
        .map(|r| r.transaction_id)
        .collect();
    let mut recovered = 0usize;
    for row in rows.iter().filter(|r| r.state == FailedState::Released) {
        let transaction_id = row.transaction_id;
        // The outputs the release closed: the abort's mark names them;
        // without it they are read from the row (every signed output is
        // spendable).
        let marked = abort_mark_for(conn, txid, transaction_id).await?;
        let was_marked = marked.is_some();
        sqlx::query(
            "UPDATE transactions SET status = 'unproven', updated_at = ? WHERE transaction_id = ?",
        )
        .bind(now)
        .bind(transaction_id)
        .execute(&mut *conn)
        .await?;
        super::held_receipts::write_by_definition_on(conn, &[transaction_id]).await?;
        super::end_record::brought_back_on(conn, &[transaction_id], now).await?;
        let opens = !matches!(cause, RecoveryCause::Unfail(_));
        let closed = if opens {
            // A mark that names none is an earlier version's, whose review
            // closed them after it: not known which, so the row says.
            let named = marked.filter(|closed| !closed.is_empty());
            open_own_outputs(conn, transaction_id, named, now).await?
        } else {
            Vec::new()
        };
        let given_up = release_given_up_spends_on(conn, transaction_id, opens, now).await?;
        remark_inputs_spent_on(conn, txid, &evidence, now).await?;
        let holders = queue_holders_on(conn, txid, was_marked, now).await?;
        let (what, takers) = cause.named(was_marked);
        note_request_on(
            conn,
            txid,
            serde_json::json!({
                "what": what,
                "when": now.to_rfc3339(),
                "transactionId": transaction_id,
                "outputs": closed,
                "givenUpSpends": given_up,
                "competitorOf": holders,
                "takers": takers,
            }),
        )
        .await?;
        tracing::warn!(
            txid = %txid,
            transaction_id,
            marked = was_marked,
            cause = what,
            marker = "taken_after_release",
            "a release made on no evidence is undone: the transaction stands, its free inputs marked again"
        );
        recovered = recovered.saturating_add(1);
    }
    Ok(recovered)
}

/// `raw` as `txid`'s transaction: parsed, and answered only when it hashes
/// to `txid` (bytes are a transaction's only when they hash to its txid).
pub(crate) fn transaction_of(txid: &str, raw: &[u8]) -> Option<bsv_rs::transaction::Transaction> {
    let tx = bsv_rs::transaction::Transaction::from_binary(raw).ok()?;
    tx.id().eq_ignore_ascii_case(txid).then_some(tx)
}

/// The store's own copy of `txid`'s transaction, by the one read
/// (`unread_bytes::copy_of_on`); `None`, and a warning, when no copy is held or
/// none hashes to it.
pub(crate) async fn held_transaction_on(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<Option<bsv_rs::transaction::Transaction>> {
    let held = super::unread_bytes::copy_of_on(conn, txid).await?;
    if held.is_none() {
        tracing::warn!(
            txid = %txid,
            marker = "held_bytes_do_not_hash",
            "no held copy of the transaction hashes to its txid: its outpoints are not read"
        );
    }
    Ok(held)
}

/// THE ONE RECOVERY OF A `failed` TRANSACTION'S INPUTS, on the caller's
/// write: every wallet-tracked output row at each of the transaction's
/// input outpoints that is still free (or consumed with no spender
/// recorded) becomes unspendable (the outpoint is consumed), `spent_by` the
/// row owner's own transaction row for `txid` where one exists, except a
/// row named in `skip`. A row another transaction spends is never taken
/// from it. A row's outpoint is named by its own txid, else by its
/// transaction's, in any case. The outpoints are read from the store's own
/// copy of the transaction that hashes to `txid` ([`held_transaction_on`]);
/// without one nothing is marked. Returns whether such a copy was held.
pub(crate) async fn remark_inputs_spent_on(
    conn: &mut SqliteConnection,
    txid: &str,
    skip: &[i64],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    let Some(tx) = held_transaction_on(conn, txid).await? else {
        return Ok(false);
    };
    for (source_txid, vout) in super::internalize_action::extract_input_outpoints(&tx) {
        remark_outpoint(conn, txid, (&source_txid, vout), skip, now).await?;
    }
    Ok(true)
}

/// Every wallet row at one input outpoint of `txid`, marked spent by its
/// owner's own row for `txid` where the rule of [`remark_inputs_spent_on`]
/// lets it.
async fn remark_outpoint(
    conn: &mut SqliteConnection,
    txid: &str,
    (source_txid, vout): (&str, u32),
    skip: &[i64],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let rows = sqlx::query(
        "SELECT o.output_id, o.user_id, o.spendable, o.spent_by FROM outputs o \
         WHERE o.vout = ? \
           AND lower(COALESCE(NULLIF(o.txid, ''), (SELECT s.txid FROM transactions s \
                 WHERE s.transaction_id = o.transaction_id))) = lower(?)",
    )
    .bind(i64::from(vout))
    .bind(source_txid)
    .fetch_all(&mut *conn)
    .await?;
    for row in rows {
        let spendable = flag(&row, "spendable")?;
        let spent_by: Option<i64> = get(&row, "spent_by")?;
        // The owner's own row for the spending txid (none for a user
        // without one: `spent_by` names the owner's own scope).
        let own: Option<i64> = sqlx::query_scalar(
            "SELECT transaction_id FROM transactions WHERE txid = ? AND user_id = ?",
        )
        .bind(txid)
        .bind(get::<i64>(&row, "user_id")?)
        .fetch_optional(&mut *conn)
        .await?;
        // A row another transaction spends is never taken from it; a row
        // already marked consumed with no spender recorded (a door marks a
        // foreign owner's coin so) is stamped with the owner's own row; a
        // row left `failed` with evidence on record keeps its inputs.
        let taken = spent_by.is_some_and(|existing| own != Some(existing));
        let skipped = own.is_some_and(|r| skip.contains(&r));
        let settled = !spendable && (spent_by.is_some() || own.is_none());
        if taken || skipped || settled {
            continue;
        }
        sqlx::query(
            "UPDATE outputs SET spendable = 0, spent_by = COALESCE(?, spent_by), updated_at = ? \
             WHERE output_id = ?",
        )
        .bind(own)
        .bind(now)
        .bind(get::<i64>(&row, "output_id")?)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}
