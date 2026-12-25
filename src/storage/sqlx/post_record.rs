//! What the store knows of a payment's posts (#945): that its bytes were
//! written as leaving, whether a post of them has not reported, and each
//! broadcaster's latest word about them; and, in memory, which posts of it
//! are in flight in this process. `abortAction` reads both and asks nobody.
//!
//! AN ABORT AND A POST OF ONE PAYMENT EXCLUDE EACH OTHER. A post of a
//! bundle that carries the transactions S whole has three steps:
//! GUARD, before anything is written: the post is counted in flight for the
//! payment it is made for, and START extends that guard to all of S inside
//! its write; the guard lives until REPORT's write has committed, or until
//! the post's path ends any other way.
//! START, one write ([`StorageSqlx::start_post_on`], the one function every
//! path calls): it reads the standing of every transaction of the wallet's
//! in S and refuses the post where one has ended (nothing marked, nothing
//! sent); otherwise it marks them as leaving and open. The bytes leave only
//! after it commits.
//! REPORT, one write: the words recorded about every transaction START
//! marked, whatever its mark reads by then, and the mark cleared where it is
//! this post's.
//! The ABORT is one write that reads, inside it, whether a post of the
//! payment is in flight and what the record says, and ends the payment only
//! where neither holds it. START and the abort are each one transaction on
//! the store's one writer, so one commits first: the abort, and START reads
//! the payment ended and no bytes leave; START, and its guard was taken
//! before it, so the abort reads the payment in flight. No clock and no
//! wait decides it.
//!
//! WRITTEN AS LEAVING, ahead of every post and in the write that commits
//! before it: `action_records.posted` of every transaction the bundle
//! carries whole (`recovery_records::record_posted_on`, which START alone
//! calls), and the mark, on the request of the payment the post is made for
//! and of each other carried one an abort could still end
//! (`Standing::marked`; one a broadcaster has taken is refused by what its
//! row reads, and neither START nor REPORT writes its request). A door that
//! writes the payment's request in that write puts the mark into it
//! ([`PostMark::on`]). The mark is the reference's own note
//! `submissionStarted` (written once, as the reference writes it,
//! `StorageReqWrite.markSubmission`) and, under the history's `posts` key,
//! that a post is OPEN. The request's history travels with a sync, so a store that later holds the payment reads the
//! same.
//!
//! OPEN is a flag, not a count: one name, that of the post that started
//! last (its bundle). The words of a post about the transaction it was
//! posted for clear the flag there, whichever post set it
//! ([`StorageSqlx::report_in`](super::StorageSqlx)); on each other
//! transaction its start marked they are recorded too, and clear the flag
//! only where it still holds that post's own name (`report_carried_on`).
//! Which those are is kept beside the flag, under `carried`, on the request
//! of the transaction the post was made for. The flag is what a kill
//! leaves: it cannot tell a slow post from a dead one, and it does not say
//! how many posts are out.
//!
//! IN FLIGHT is what this process knows and the disk does not
//! (`storage::in_flight`): each post takes a guard ahead of the write of
//! its start and holds it until its words are written, or until its path
//! ends any other way: an error, or a call that is dropped (the guard's
//! drop ends it). The five paths in the store take theirs over all their
//! bundle carries ([`StorageSqlx::in_flight`](super::StorageSqlx)); the
//! wallet, which posts outside the store, takes its own through
//! `WalletStorageProvider::post_in_flight` over the payment, the named
//! transactions sent with it and the transactions it spends, and the
//! store's write of the start extends it, in that write, to everything the
//! start is written for (an unproven ancestor further back): nothing is
//! covered only once the wallet has built its bundle. The guard is the
//! call's own: a call that is dropped leaves none. So two posts of
//! one payment may be out at once, and the first to report settles nothing
//! while the other is in flight. No post waits for another or is skipped:
//! only the abort and the read ask. The knowledge is this process's, one
//! store a file a process: a second process on the file, or a second open
//! of it, knows nothing of this one's posts, and after a kill only the mark
//! on disk is left, which the next post that reports settles.
//!
//! THE WORDS, in the write that records what a post was answered: for every
//! transaction the post carried whole, each broadcaster the words name is
//! kept with its LATEST word about that transaction, an answer or SILENT
//! (its call erred, or its answer has no entry for the transaction). A later
//! word of a broadcaster replaces its earlier one; a broadcaster a later
//! post does not name keeps its last. A result that handed nothing over
//! (`PostBeefResult::sent_nothing`) names no broadcaster.
//! LATEST needs an order, and a bundle's post that carried the transaction
//! and a post of it that were out together have none: which of them a
//! broadcaster heard last is not known. While a post of it is still in
//! flight after such a report, a broadcaster keeps, of its two words, the
//! one that says the most against "keeps nothing" (silence, then an answer
//! that keeps something); the next post that starts with none in flight
//! replaces it (`storage::in_flight`, `reported_beside`).
//!
//! KEEPS NOTHING ([`keeps_nothing`]) is one broadcaster's answer where every
//! entry naming the transaction is a definitive refusal
//! (`broadcast::is_definitive_rejection`: a rejection code, `rejected` or
//! `invalid`, no service fault, no orphan hold) and none is flagged a double
//! spend. Everything else is not: a take, "already known", an orphan hold, a
//! double-spend word (the broadcaster holds both spends), the bare `error`,
//! and silence.
//!
//! THE RULE ([`PostRecord::left`], on the record
//! [`StorageSqlx::post_record_on`](super::StorageSqlx) reads): a payment may
//! have left while a post of it is in flight in this process, whatever the
//! disk says. With none in flight, one written as leaving may have left
//! where a post of it is open, or no broadcaster is on record, or any
//! broadcaster's latest word is not "keeps nothing"; one with no such record
//! is answered by its status, as before this record was kept. No clock ends
//! it. A post that ended with no words at all (the call's error, the call
//! dropped, the process killed, the words' write failed) is not in flight,
//! and leaves the payment unabortable until the next post of it reports its
//! words; then the broadcasters those words name decide: who received the
//! bytes of a post that never reported is not known to the store.

use sqlx::sqlite::SqliteConnection;

use super::storage_sqlx::history_object;
use crate::error::Result;
use crate::services::PostBeefResult;
use crate::storage::broadcast::is_definitive_rejection;
use crate::storage::{PostAnswer, PostRecord};

/// The reference's note that a request was handed to a broadcaster.
pub(crate) const SUBMISSION_STARTED: &str = "submissionStarted";

/// The key of a request's history this module keeps.
const POSTS: &str = "posts";

/// The longest answer kept, in bytes.
const ANSWER_KEPT: usize = 120;

/// Is `note` the reference's `submissionStarted`?
pub(crate) fn is_submission_started(note: &serde_json::Value) -> bool {
    note["what"] == SUBMISSION_STARTED
}

/// Does `word`, one broadcaster's answer to a post, say that it holds nothing
/// of `txid` (the module's head)?
pub(crate) fn keeps_nothing(word: &PostBeefResult, txid: &str) -> bool {
    let mut entries = word.txid_results.iter().filter(|r| r.txid == txid);
    let refuses =
        |r: &crate::services::PostTxResultForTxid| is_definitive_rejection(r) && !r.double_spend;
    entries.clone().next().is_some() && entries.all(refuses)
}

/// `word`'s answer about `txid` as it is kept: the status of its entry for
/// the transaction; none (silent) where it has no entry for it.
fn answer_of(word: &PostBeefResult, txid: &str) -> Option<String> {
    let entries: Vec<_> = word
        .txid_results
        .iter()
        .filter(|r| r.txid == txid)
        .collect();
    // The entry that says the most against "keeps nothing".
    let held = entries
        .iter()
        .find(|r| !is_definitive_rejection(r) || r.double_spend);
    let entry = held.or(entries.first())?;
    let answer = match entry {
        entry if entry.double_spend => "doubleSpend",
        entry if entry.orphan_mempool => "orphanMempool",
        entry if entry.service_error => "serviceError",
        entry => entry.status.as_str(),
    };
    let mut end = answer.len().min(ANSWER_KEPT);
    while !answer.is_char_boundary(end) {
        end -= 1;
    }
    Some(answer[..end].to_string())
}

/// What a request's history holds under [`POSTS`].
#[derive(Debug, Default, PartialEq)]
struct Posts {
    /// The post written as leaving whose words are not on record, by its
    /// name ([`post_name`]).
    open: Option<String>,
    /// Each broadcaster's latest word, by its name: its answer (`None`,
    /// silent) and whether that keeps nothing.
    words: std::collections::BTreeMap<String, (Option<String>, bool)>,
    /// On the request of a transaction a post was made for: the other
    /// transactions that post's start marked, lower case. Kept until the
    /// next start that finds no post open, so every post out together finds
    /// what its start marked.
    carried: Vec<String>,
}

impl Posts {
    fn read(history: &serde_json::Map<String, serde_json::Value>) -> Option<Self> {
        let kept = history.get(POSTS)?;
        let words = kept["words"].as_object().into_iter().flatten();
        Some(Self {
            open: match kept.get("open") {
                Some(serde_json::Value::Null) => None,
                Some(serde_json::Value::String(name)) => Some(name.clone()),
                // A flag that does not read is a post that has not reported.
                _ => Some(String::new()),
            },
            words: words
                .map(|(name, word)| {
                    let answer = word["answer"].as_str().map(str::to_string);
                    // Only an answer with a plain `true` is "keeps nothing".
                    let keeps_nothing = answer.is_some() && word["keepsNothing"] == true;
                    (name.clone(), (answer, keeps_nothing))
                })
                .collect(),
            carried: (kept["carried"].as_array().into_iter().flatten())
                .filter_map(|txid| txid.as_str().map(str::to_string))
                .collect(),
        })
    }

    fn write(&self, history: &mut serde_json::Map<String, serde_json::Value>) {
        let words: serde_json::Map<String, serde_json::Value> = self
            .words
            .iter()
            .map(|(name, (answer, keeps_nothing))| {
                let kept = serde_json::json!({"answer": answer, "keepsNothing": keeps_nothing});
                (name.clone(), kept)
            })
            .collect();
        let mut kept = serde_json::json!({"open": self.open, "words": words});
        if !self.carried.is_empty() {
            kept["carried"] = self.carried.clone().into();
        }
        history.insert(POSTS.to_string(), kept);
    }

    /// `words`' word about `txid`, each broadcaster's replacing its last.
    /// `beside`: a post that carried `txid` in the bundle of another has
    /// reported while a post of it was still out, so the two cannot be put
    /// in order: a broadcaster then keeps, of its last word and this one,
    /// the one that says the most against "keeps nothing".
    fn hear(&mut self, txid: &str, words: &[PostBeefResult], beside: bool) {
        for word in words.iter().filter(|word| !word.sent_nothing()) {
            let answer = answer_of(word, txid);
            let keeps = answer.is_some() && keeps_nothing(word, txid);
            let heard = (answer, keeps);
            match self.words.get(&word.name) {
                Some(last) if beside && rank(last) <= rank(&heard) => {}
                _ => {
                    self.words.insert(word.name.clone(), heard);
                }
            }
        }
    }

    /// A post named `name` starts: it is the open one. `carried`: on the
    /// request of a transaction the post is made for, the others its start
    /// marks, added to those of a post still open.
    fn start(&mut self, name: &str, carried: Option<&[String]>) {
        if self.open.is_none() {
            self.carried.clear();
        }
        for txid in carried.into_iter().flatten() {
            if !self.carried.contains(txid) {
                self.carried.push(txid.clone());
            }
        }
        self.open = Some(name.to_string());
    }
}

/// How much a broadcaster's word says against "keeps nothing": silence the
/// most, then an answer that keeps something, then one that keeps nothing.
fn rank(word: &(Option<String>, bool)) -> (bool, bool) {
    (word.0.is_some(), word.1)
}

/// `history` with a post named `name` open on it and the reference's note
/// that it was handed over (once). `carried` as [`Posts::start`] takes it.
fn marked(
    mut history: serde_json::Map<String, serde_json::Value>,
    txid: &str,
    name: &str,
    carried: Option<&[String]>,
) -> String {
    let mut posts = Posts::read(&history).unwrap_or_default();
    posts.start(name, carried);
    posts.write(&mut history);
    let mut notes = match history.remove("notes") {
        Some(serde_json::Value::Array(notes)) => notes,
        _ => Vec::new(),
    };
    if !notes.iter().any(is_submission_started) {
        notes.push(serde_json::json!({
            "when": chrono::Utc::now().to_rfc3339(),
            "what": SUBMISSION_STARTED,
        }));
        super::storage_sqlx::keep_newest_notes(&mut notes, txid);
    }
    history.insert("notes".to_string(), serde_json::Value::Array(notes));
    serde_json::Value::Object(history).to_string()
}

/// The mark of one post's start ([`StorageSqlx::start_post_on`]): its name,
/// the transactions it is made for, and the others it marks beside them.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct PostMark {
    name: String,
    of: Vec<String>,
    carried: Vec<String>,
}

impl PostMark {
    /// `history`, that of the request of `txid`, with the mark on it, for
    /// the caller to write; none where the post does not carry `txid`.
    pub(crate) fn on(&self, txid: &str, history: &str) -> Option<String> {
        let txid = txid.to_ascii_lowercase();
        let marks = self.of.contains(&txid);
        marks.then(|| {
            let history = history_object(history);
            marked(history, &txid, &self.name, Some(&self.carried))
        })
    }
}

/// The name of the post that carries `txids` whole: the same for the same
/// bundle, so a start names the post on each of its transactions and its
/// words find them again. Only ever compared with a stored name.
fn post_name(txids: &[String]) -> String {
    let carried: std::collections::BTreeSet<&String> = txids.iter().collect();
    let carried: Vec<u8> = carried.iter().flat_map(|txid| txid.bytes()).collect();
    hex::encode(bsv_rs::primitives::sha256(&carried))
}

/// The history of each request of `txid` that is not `completed`, by its id.
async fn histories_on(conn: &mut SqliteConnection, txid: &str) -> Result<Vec<(i64, String)>> {
    Ok(sqlx::query_as(
        "SELECT proven_tx_req_id, history FROM proven_tx_reqs \
         WHERE txid IN (?1, upper(?1)) AND status != 'completed'",
    )
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?)
}

async fn write_history_on(
    conn: &mut SqliteConnection,
    id: i64,
    history: serde_json::Map<String, serde_json::Value>,
) -> Result<()> {
    sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE proven_tx_req_id = ?")
        .bind(serde_json::Value::Object(history).to_string())
        .bind(id)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// The post named `name` marked open, with the note, on the request of each
/// of `txids` (lower case), in the caller's write, which commits before the
/// post. `carried` as [`Posts::start`] takes it.
async fn started_on(
    conn: &mut SqliteConnection,
    name: &str,
    txids: &[String],
    carried: Option<&[String]>,
) -> Result<()> {
    for txid in txids {
        for (id, history) in histories_on(conn, txid).await? {
            let history = marked(history_object(&history), txid, name, carried);
            sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE proven_tx_req_id = ?")
                .bind(history)
                .bind(id)
                .execute(&mut *conn)
                .await?;
        }
    }
    Ok(())
}

/// What the report of a post found on the request of a transaction it was
/// made for: the name of the post open there, and the other transactions
/// the starts since marked.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Reported {
    post: Option<String>,
    carried: Vec<String>,
}

impl super::StorageSqlx {
    /// REPORT on the request of `txid` (lower case), a transaction the post
    /// was made for: `words` kept in `history` and the mark cleared,
    /// whichever post set it. The caller writes `history`, in the write
    /// that records the post's note, and gives the answer to
    /// [`Self::report_carried_on`] in that write. None, and `history` as it
    /// was, where this record did not see a post of it leave or there is no
    /// word at all (the call's own error): nothing is settled.
    pub(super) fn report_in(
        &self,
        history: &mut serde_json::Map<String, serde_json::Value>,
        txid: &str,
        words: &[PostBeefResult],
    ) -> Option<Reported> {
        if words.is_empty() {
            return None;
        }
        let mut posts = Posts::read(history)?;
        let post = posts.open.take();
        posts.hear(txid, words, self.posts_in_flight.reported_beside(txid));
        posts.write(history);
        Some(Reported {
            post,
            carried: posts.carried,
        })
    }

    /// REPORT on what the post carried beside `txid`: its `words` about
    /// every transaction its start marked, whatever the mark reads by now:
    /// a broadcaster's own entry for it, or silent. The mark is cleared
    /// only where it still holds that post's name.
    pub(super) async fn report_carried_on(
        &self,
        conn: &mut SqliteConnection,
        txid: &str,
        reported: Reported,
        words: &[PostBeefResult],
    ) -> Result<()> {
        let post = reported.post.filter(|name| !name.is_empty());
        for other in reported.carried.iter().filter(|other| *other != txid) {
            for (id, history) in histories_on(conn, other).await? {
                let mut history = history_object(&history);
                let Some(mut posts) = Posts::read(&history) else {
                    continue;
                };
                // Another post of it started since: that one's words close it.
                if post.is_some() && posts.open == post {
                    posts.open = None;
                }
                let beside = self.posts_in_flight.reported_beside(other);
                posts.hear(other, words, beside);
                posts.write(&mut history);
                write_history_on(conn, id, history).await?;
            }
            self.posts_in_flight.carried_reported(other);
        }
        Ok(())
    }

    /// REPORT in the caller's write, for a path that records no note of
    /// its own there: [`Self::report_in`] and [`Self::report_carried_on`]
    /// on every request of `txid` that is not `completed`.
    async fn answered_on(
        &self,
        conn: &mut SqliteConnection,
        txid: &str,
        words: &[PostBeefResult],
    ) -> Result<()> {
        let txid = txid.to_ascii_lowercase();
        for (id, history) in histories_on(conn, &txid).await? {
            let mut history = history_object(&history);
            let Some(reported) = self.report_in(&mut history, &txid, words) else {
                continue;
            };
            write_history_on(conn, id, history).await?;
            self.report_carried_on(conn, &txid, reported, words).await?;
        }
        Ok(())
    }
}

/// The post record of `txid`, as the store holds it now.
async fn read_on(conn: &mut SqliteConnection, txid: &str) -> Result<PostRecord> {
    let mut record = PostRecord {
        txid: txid.to_string(),
        written_as_leaving: false,
        unanswered: false,
        answers: Vec::new(),
    };
    if txid.is_empty() {
        return Ok(record);
    }
    let lower = txid.to_ascii_lowercase();
    record.written_as_leaving = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM action_records WHERE txid = ? AND posted = 1)",
    )
    .bind(&lower)
    .fetch_one(&mut *conn)
    .await?;
    let histories: Vec<String> =
        sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid IN (?1, upper(?1))")
            .bind(&lower)
            .fetch_all(&mut *conn)
            .await?;
    // Each broadcaster once: over several requests of the txid, the word
    // that says the most against "keeps nothing".
    let mut words = std::collections::BTreeMap::<String, (Option<String>, bool)>::new();
    for history in &histories {
        let history = history_object(history);
        let noted = matches!(history.get("notes"), Some(serde_json::Value::Array(notes))
            if notes.iter().any(is_submission_started));
        let posts = Posts::read(&history);
        record.written_as_leaving |= noted || posts.is_some();
        for (broadcaster, word) in posts.into_iter().flat_map(|posts| {
            record.unanswered |= posts.open.is_some();
            posts.words
        }) {
            match words.get(&broadcaster) {
                Some(kept) if rank(kept) <= rank(&word) => {}
                _ => {
                    words.insert(broadcaster, word);
                }
            }
        }
    }
    record.answers = words
        .into_iter()
        .map(|(broadcaster, (answer, keeps_nothing))| PostAnswer {
            broadcaster,
            answer,
            keeps_nothing,
        })
        .collect();
    // Written as leaving with no broadcaster's word beside it, or with a
    // silent one: not known.
    record.unanswered |= record.written_as_leaving
        && (record.answers.is_empty() || record.answers.iter().any(|a| a.answer.is_none()));
    Ok(record)
}

/// What the write of a post's start answered ([`StorageSqlx::start_post_on`]).
#[derive(Debug, PartialEq)]
#[must_use = "a post that was refused its start sends nothing"]
pub(crate) enum PostStart {
    /// Written as leaving and open: the bytes may leave once the write
    /// commits, with this mark on the requests of what it is made for.
    Started(PostMark),
    /// The bundle carries this transaction of the wallet's whole and it has
    /// ended (aborted, failed): nothing is marked, and nothing is sent.
    Refused(String),
}

impl PostStart {
    /// The refusal as an error, for a path whose call it ends.
    pub(crate) fn or_failed_ancestor(self) -> Result<PostMark> {
        match self {
            Self::Started(mark) => Ok(mark),
            Self::Refused(txid) => Err(crate::Error::FailedAncestor { txid }),
        }
    }
}

/// The standing of one transaction a bundle carries whole, as the write of
/// a post's start reads it.
#[derive(Debug, Default)]
struct Standing {
    /// Rows of it the wallet holds, and how many of them read `failed`, and
    /// `unproven` or `completed`.
    rows: usize,
    failed: usize,
    taken: usize,
    /// It has a request that is not `completed`, and one that still waits to
    /// be sent.
    request: bool,
    waits: bool,
}

impl Standing {
    /// The wallet holds it only as ended.
    fn ended(&self) -> bool {
        self.rows > 0 && self.failed == self.rows
    }

    /// A post that carries it is marked on its request: it has one that is
    /// not `completed`, and an abort could still end it. It could not where
    /// every row of it reads `unproven` or `completed` (it has been taken:
    /// `abortAction` refuses it by that alone), unless a request of it still
    /// waits to be sent, which the send-waiting pass posts as its own.
    fn marked(&self) -> bool {
        let taken = self.rows > 0 && self.taken == self.rows;
        self.waits || (self.request && !taken)
    }
}

/// What the write of a post's start reads of `carried`: the [`Standing`] of
/// each by its txid, and the rows of them not yet written as leaving.
#[derive(Debug, Default)]
pub(super) struct Standings {
    of: std::collections::BTreeMap<String, Standing>,
    pub(super) unwritten: Vec<(i64, String)>,
}

/// The [`Standings`] of `carried`: one read, a seek a txid on the index by
/// txid of each table, in the caller's write. A row is written as leaving
/// already where its `action_records` says so, or where the store holds a
/// checked proof of it, which says it (`recovery_reads::action_fact`).
pub(super) async fn standings_on(
    conn: &mut SqliteConnection,
    carried: &[String],
) -> Result<Standings> {
    type Row = (String, Option<i64>, Option<String>, bool, Option<i64>);
    let proven = super::held_receipts::checked_proof_condition("lower(t.txid)");
    let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT lower(c.value), t.transaction_id, t.status, \
         CASE WHEN a.posted IS 1 AND a.txid IS lower(t.txid) THEN 0 ELSE NOT {proven} END, \
         (SELECT max(r.status IN ('unsent', 'sending')) FROM proven_tx_reqs r \
          WHERE r.txid IN (c.value, upper(c.value)) AND r.status != 'completed') \
         FROM json_each(?) c \
         LEFT JOIN transactions t ON t.txid IN (c.value, upper(c.value)) \
         LEFT JOIN action_records a ON a.transaction_id = t.transaction_id"
    )))
    .bind(serde_json::to_string(carried)?)
    .fetch_all(&mut *conn)
    .await?;
    let mut standings = Standings::default();
    for (txid, id, status, unwritten, request) in rows {
        let standing = standings.of.entry(txid.clone()).or_default();
        standing.request = request.is_some();
        standing.waits = request == Some(1);
        if let (Some(id), Some(status)) = (id, status) {
            standing.rows += 1;
            standing.failed += usize::from(status == "failed");
            standing.taken += usize::from(matches!(&status[..], "unproven" | "completed"));
            if unwritten {
                standings.unwritten.push((id, txid));
            }
        }
    }
    Ok(standings)
}

impl super::StorageSqlx {
    /// A post of `txids`, the transactions its bundle carries whole, is in
    /// flight in this process until the guard is dropped. Taken ahead of
    /// the write of the post's start, kept past the write of its words.
    pub(crate) fn in_flight(&self, txids: &[String]) -> crate::storage::PostInFlight {
        self.posts_in_flight.guard(txids)
    }

    /// START (the module's head): the one function that writes the start of
    /// a post, in the caller's write, which commits before the bytes leave.
    /// The post is made for `posted_for` and its bundle carries `carried`
    /// whole (lower case, `posted_for` among them). It reads the standing
    /// of each of `carried` HERE, in this write, and refuses the post where
    /// one has ended: nothing is marked and the caller sends nothing.
    /// Otherwise every live guard of `posted_for` is extended to `carried`,
    /// each is written as leaving (`recovery_records::record_posted_on`),
    /// and the post is marked open on the request of each other one an abort
    /// could still end (`Standing::marked`): one a broadcaster has taken
    /// gets no mark and no word. The mark on the request of each of
    /// `posted_for`, which keeps those others for the report, is the
    /// caller's to write: it writes that row in this write anyway
    /// ([`PostMark::on`]).
    pub(crate) async fn start_post_on(
        &self,
        conn: &mut SqliteConnection,
        posted_for: &[String],
        carried: &[String],
    ) -> Result<PostStart> {
        if carried.is_empty() {
            return Ok(PostStart::Started(PostMark::default()));
        }
        let Standings { of, unwritten } = standings_on(conn, carried).await?;
        if let Some((ended, _)) = of.iter().find(|(_, standing)| standing.ended()) {
            return Ok(PostStart::Refused(ended.clone()));
        }
        self.posts_in_flight.extend(posted_for, carried);
        super::recovery_records::record_posted_on(conn, &unwritten).await?;
        let own = |txid: &String| posted_for.iter().any(|of| of.eq_ignore_ascii_case(txid));
        let mut mark = PostMark {
            name: post_name(carried),
            ..PostMark::default()
        };
        for (txid, standing) in of {
            if own(&txid) {
                mark.of.push(txid);
            } else if standing.marked() {
                mark.carried.push(txid);
            }
        }
        started_on(conn, &mark.name, &mark.carried, None).await?;
        Ok(PostStart::Started(mark))
    }

    /// The mark of a start on the requests of what its post is made for, for
    /// a path that writes none of them itself in that write.
    pub(crate) async fn mark_on(&self, conn: &mut SqliteConnection, mark: &PostMark) -> Result<()> {
        started_on(conn, &mark.name, &mark.of, Some(&mark.carried)).await
    }

    /// [`Self::start_post_on`] in a write of its own, for a path whose
    /// start has no other write to join: committed before the bytes leave,
    /// and where it is not, or the post is refused, they do not.
    pub(super) async fn start_post(&self, txid: &str, carried: &[String]) -> Result<PostStart> {
        let mut tx = self.write_tx().await?;
        let start = self
            .start_post_on(&mut tx, &[txid.to_string()], carried)
            .await?;
        if let PostStart::Started(mark) = &start {
            self.mark_on(&mut tx, mark).await?;
            super::storage_sqlx::commit(tx).await?;
        }
        Ok(start)
    }

    /// The post record of `txid` as this process knows it: [`read_on`], and
    /// `unanswered` while a post of it is in flight here.
    pub(super) async fn post_record_on(
        &self,
        conn: &mut SqliteConnection,
        txid: &str,
    ) -> Result<PostRecord> {
        let mut record = read_on(conn, txid).await?;
        record.unanswered |= self.posts_in_flight.holds(txid);
        Ok(record)
    }

    /// REPORT for the post of `txid`, in a write of its own, for a path
    /// whose answer has no write of its own to join. A failure is logged
    /// and leaves the post open: the payment then reads as one that may
    /// have left.
    pub(super) async fn record_post_answers(&self, txid: &str, words: &[PostBeefResult]) {
        if words.is_empty() {
            return;
        }
        let settled = async {
            let mut tx = self.write_tx().await?;
            self.answered_on(&mut tx, txid, words).await?;
            super::storage_sqlx::commit(tx).await
        };
        if let Err(error) = settled.await {
            crate::storage::broadcast::post_broadcast_status_write_failed(txid, &error);
        }
    }

    /// The post record of the wallet's transaction `of`, its txid or its
    /// reference. Read only.
    pub(super) async fn post_record_of(&self, user_id: i64, of: &str) -> Result<PostRecord> {
        let mut conn = self.pool().acquire().await?;
        let found = super::abort_action::find_transaction(&mut conn, user_id, of).await?;
        let found = found.ok_or_else(|| crate::Error::NotFound {
            entity: "transaction".to_string(),
            id: format!("reference or txid '{of}'"),
        })?;
        self.post_record_on(&mut conn, found.txid.as_deref().unwrap_or_default())
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::PostTxResultForTxid;

    fn entry(txid: &str, status: &str) -> PostTxResultForTxid {
        PostTxResultForTxid {
            txid: txid.to_string(),
            status: status.to_string(),
            double_spend: false,
            competing_txs: None,
            data: None,
            orphan_mempool: false,
            service_error: false,
            block_hash: None,
            block_height: None,
            notes: vec![],
        }
    }

    fn word(entries: Vec<PostTxResultForTxid>) -> PostBeefResult {
        PostBeefResult {
            name: "arcade".to_string(),
            status: "error".to_string(),
            txid_results: entries,
            error: None,
            notes: vec![],
        }
    }

    /// Each recorded answer, and whether it means "keeps nothing".
    #[test]
    fn the_answers_that_keep_nothing() {
        let ours = "aa".repeat(32);
        let other = "bb".repeat(32);
        let flagged = |status: &str, mark: fn(&mut PostTxResultForTxid)| {
            let mut entry = entry(&ours, status);
            mark(&mut entry);
            entry
        };
        for (answer, kept, keeps) in [
            (vec![entry(&ours, "465")], Some("465"), true),
            (vec![entry(&ours, "rejected")], Some("rejected"), true),
            (vec![entry(&ours, "invalid")], Some("invalid"), true),
            (vec![entry(&ours, "success")], Some("success"), false),
            (vec![entry(&ours, "error")], Some("error"), false),
            (vec![entry(&ours, "429")], Some("429"), false),
            (vec![entry(&ours, "409")], Some("409"), false),
            (vec![entry(&ours, "503")], Some("503"), false),
            (vec![entry(&other, "465")], None, false),
            (vec![], None, false),
            (
                vec![flagged("rejected", |e| e.double_spend = true)],
                Some("doubleSpend"),
                false,
            ),
            (
                vec![flagged("465", |e| e.orphan_mempool = true)],
                Some("orphanMempool"),
                false,
            ),
            (
                vec![flagged("465", |e| e.service_error = true)],
                Some("serviceError"),
                false,
            ),
            // One entry of two that names it is not a refusal.
            (
                vec![entry(&ours, "465"), entry(&ours, "success")],
                Some("success"),
                false,
            ),
        ] {
            let word = word(answer);
            assert_eq!(
                (
                    answer_of(&word, &ours).as_deref(),
                    keeps_nothing(&word, &ours)
                ),
                (kept, keeps),
                "{word:?}"
            );
        }
    }

    /// A flag that does not read is an open post; an answer whose mark is
    /// not `true`, or a mark with no answer, is not "keeps nothing".
    #[test]
    fn a_record_that_does_not_read_is_not_a_no() {
        let history = history_object(
            r#"{"posts": {"open": 0, "words": {"arcade": {"answer": "465", "keepsNothing": "yes"},
                "taal": {"keepsNothing": true}}}}"#,
        );
        let posts = Posts::read(&history).unwrap();
        assert_eq!(posts.open.as_deref(), Some(""));
        assert_eq!(posts.words["arcade"], (Some("465".to_string()), false));
        assert_eq!(posts.words["taal"], (None, false));
        // The form the count kept, which no version on `beta` wrote.
        let counted = history_object(r#"{"posts": {"unanswered": 0, "answers": {}}}"#);
        assert!(Posts::read(&counted).unwrap().open.is_some());
        assert_eq!(Posts::read(&history_object("{}")), None);
    }

    /// One broadcaster's latest word replaces its last; one a post does not
    /// name keeps its own; a result that handed nothing over names nobody.
    #[test]
    fn a_broadcasters_latest_word_replaces_its_last() {
        let ours = "aa".repeat(32);
        let named = |name: &str, entries| PostBeefResult {
            name: name.to_string(),
            ..word(entries)
        };
        let mut posts = Posts::default();
        posts.hear(
            &ours,
            &[
                named("arcade", vec![entry(&ours, "465")]),
                named("taal", vec![]),
            ],
            false,
        );
        posts.hear(
            &ours,
            &[named("arcade", vec![entry(&ours, "success")])],
            false,
        );
        let mut nothing = named("taal", vec![entry(&ours, "465")]);
        nothing.status = crate::services::traits::POST_BEEF_NOTHING_SENT.to_string();
        posts.hear(&ours, &[nothing], false);
        assert_eq!(posts.words["arcade"], (Some("success".to_string()), false));
        assert_eq!(posts.words["taal"], (None, false));
    }

    /// Beside the report of a bundle that carried it, a refusal does not
    /// replace a broadcaster's silence or the answer that keeps something;
    /// what says more against "keeps nothing" replaces what says less.
    #[test]
    fn beside_a_carrying_post_the_word_that_holds_the_most_is_kept() {
        let ours = "aa".repeat(32);
        let named = |name: &str, entries| PostBeefResult {
            name: name.to_string(),
            ..word(entries)
        };
        let mut posts = Posts::default();
        let first = [
            named("arcade", vec![]),
            named("taal", vec![entry(&ours, "success")]),
            named("gorilla", vec![entry(&ours, "465")]),
        ];
        posts.hear(&ours, &first, false);
        let refusing = ["arcade", "taal", "gorilla"].map(|n| named(n, vec![entry(&ours, "465")]));
        posts.hear(&ours, &refusing, true);
        assert_eq!(posts.words["arcade"], (None, false));
        assert_eq!(posts.words["taal"], (Some("success".to_string()), false));
        assert_eq!(posts.words["gorilla"], (Some("465".to_string()), true));
        posts.hear(&ours, &[named("gorilla", vec![])], true);
        assert_eq!(posts.words["gorilla"], (None, false));
        posts.hear(&ours, &refusing, false);
        assert!(posts.words.values().all(|word| word.1));
    }

    /// The transactions a start marks beside its own are kept on its
    /// request while a post is open, and begin again at the next start
    /// that finds none; a record with none writes no key for them.
    #[test]
    fn the_carried_of_a_start_are_kept_while_a_post_is_open() {
        let (a, b) = ("aa".repeat(32), "bb".repeat(32));
        let mut posts = Posts::default();
        posts.start("one", Some(std::slice::from_ref(&a)));
        posts.start("two", Some(std::slice::from_ref(&b)));
        assert_eq!(
            (posts.open.as_deref(), &posts.carried),
            (Some("two"), &vec![a, b.clone()])
        );
        let mut history = serde_json::Map::new();
        posts.write(&mut history);
        let mut read = Posts::read(&history).unwrap();
        assert_eq!(read, posts);
        read.open = None;
        read.start("three", Some(&[]));
        assert!(read.carried.is_empty());
        read.write(&mut history);
        assert!(history[POSTS].get("carried").is_none());
        read.start("four", None);
        assert!(read.carried.is_empty());
    }
}
