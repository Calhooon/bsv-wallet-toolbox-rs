//! What the store knows of a payment's posts (#945): that its bytes were
//! written as leaving, whether a post of it that was out alone has reported
//! since, and what each broadcaster said of them; and, in memory, which
//! posts of it are in flight in this process. `abortAction` reads both and asks nobody.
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
//! sent); otherwise it marks them as leaving. The bytes leave only after it
//! commits.
//! REPORT, one write: the words recorded about every transaction START
//! marked.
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
//! DIRTY. The request's history travels with a sync, and every write of a
//! mark or of words moves the row's `updated_at`, by which the sync finds it:
//! a store that later holds the payment reads the same.
//!
//! THE TWO RULES of what is kept of a payment T written as leaving. Each
//! moves one way, whatever the order of posts and reports, and for a payment
//! this store has posted one thing alone turns it back: the report of a SOLO
//! POST OF T.
//! DIRTY: every start that marks T sets it. The report of a solo post of T
//! clears it.
//! HOLDING, of each broadcaster on T's record: any word about T that is not
//! "keeps nothing" sets it (an answer, an error, silence, no entry for T),
//! from any post, one of T or one that carried it. "Keeps nothing" about T
//! in the report of a solo post of T clears it.
//! A DOUBLE-SPEND WORD A BROADCASTER'S STREAM PUSHES is such a word from no
//! post ([`double_spend_pushed`]): the broadcaster keeps both transactions.
//! Of a `nosend` payment this store never posted, where such a word is all
//! there is, it stands until the proof of the transaction it names is answered
//! for: checked, the payment ends; refuted by the headers, the word goes
//! ([`without_pushed_double_spends`]) and the abort is as open as it was.
//! A SOLO POST OF T is one made for T (each member of a batch is), with no
//! other post that carries T in flight in this process from its guard to its
//! report: a fact of the post's OWN guard, which its report presents
//! (`storage::in_flight`); nothing on disk knows it. A post whose words name
//! no broadcaster it reached settles nothing. One made with no guard (a
//! host's own, by the storage's post calls alone) is never solo: its words can hold T
//! and never free it, and what it carried stays dirty. Nor does its start
//! leave another alone: every post of what it carries that is in flight then
//! was out beside it. When such a post ends is not known here, so one that
//! starts later is not known to be beside it.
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
//! start is written for (an unproven ancestor further back). It makes the
//! calls that write the start and the words inside `PostInFlight::present`,
//! by which the store knows whose they are. Which others
//! the start marked is kept in the guard, for the report. No post waits for
//! another or is skipped: only the abort and the read ask. The knowledge is
//! this process's, one store a file a process; after a kill only DIRTY is
//! left, which the next solo post settles.
//!
//! A BROADCASTER IS A SERVICE, under the one name its results carry
//! (`storage::sent::result_name`; one the crate does not know, by its own).
//! An untagged build from before `2420f3db` kept a post of a service that
//! erred under one name (`WhatsOnChain`) and its answer under another (`WoC`),
//! and does not say which came last. EVERY WRITE HERE, a start or a report,
//! first makes one word of what is kept of one service: one that is holding,
//! where there is one. The report then meets it as that service's earlier
//! word, so the next solo post that tells of the service settles it. The
//! abort's read folds nothing: a holding word under either name holds, and
//! two names are never freer than one (`post_record_names_tests.rs`).
//! WHAT STAYS CLOSED is such a payment that no solo post tells of the service
//! again. One `sending` is posted again by the send-waiting pass, while what
//! it is built on stands. One `unproven` is refused by its status, whatever
//! its posts reported. One in another word that a host posted itself
//! (`nosend`) is posted by no pass: naming it in a `sendWith`, or the host's
//! next post, tells of it. For each the other roads are a proof: its own
//! completes it, and a checked one of another transaction that spends a coin
//! of it, at the proof gate's depth, opens the abort (`held.rs`).
//!
//! FOR A READER ALONE, two times are kept beside them: when the last start
//! was written, and when each word was. By DIRTY (`PostRecord::unreported`)
//! and these a host tells the words of the last post from those of one
//! before it. No rule reads a time.
//!
//! ANOTHER PROCESS ON THE FILE (a second open of it is one too) reads the
//! mark on disk and nothing of what is in flight here. From the commit of a
//! START here to its REPORT its read says `unanswered`, not `in_flight`, and
//! its abort is refused by DIRTY; after the report of a solo post it answers
//! as this one does. What it cannot see is a post beside its own: where two
//! processes post one payment at the same time, each takes its own post for
//! a solo one, and the first to report a refusal by every broadcaster clears
//! DIRTY while the other's bytes are still out. An abort in the process that
//! reported is then granted, though a broadcaster may yet take those bytes
//! (a take heard after it undoes the abort, `abort_recovery`). So one process
//! posts a payment at a time: a host that runs two on one file sees to it.
//!
//! A HOST'S OWN POST (#1020), made by the chain services alone, has the same
//! three steps and is counted as the store's own:
//! `WalletStorageProvider::host_post` takes the guard over what the bytes
//! carry whole and writes the start, and `storage::HostPost::report` writes
//! the words, presenting that guard. IT IS ABOUT the payments the store held
//! in the write of its start: it is a post OF those the host named, and it
//! carried the others that write marked. ONE THE HOST NAMES WITHOUT ITS BYTES
//! refuses the post where the store holds anything of it (an action, a request,
//! a proof), and is recorded nowhere where it holds nothing. That set is the
//! handle's and does not grow: a named transaction the store did not hold is none of it, also
//! where it has entered since, and what the post carried is reported on
//! whatever the named one is. Its report lets a payment go in a last write of
//! its own (`write_host_report`), so one that answers an error frees none.
//!
//! THE WORDS, in the write that records what a post was answered: for every
//! transaction the start marked, each broadcaster the words name is kept
//! with a word about that transaction, an answer or SILENT (its call erred,
//! or its answer has no entry for the transaction). A broadcaster a post
//! does not name keeps its own; a result that handed nothing over
//! (`PostBeefResult::sent_nothing`) names no broadcaster.
//!
//! KEEPS NOTHING ([`keeps_nothing`]) is one broadcaster's answer where every
//! entry naming the transaction says it does not hold it
//! (`PostTxResultForTxid::holding`, #1021). The provider alone knows what
//! its service's answer means and sets that; no status word is read here.
//! ARC and Arcade keep a double spend contending and an orphan waiting, so
//! such a word of theirs holds; the explorers' node keeps neither, so a
//! refusal they relay keeps nothing whatever its reason. An answer whose
//! provider does not know, and silence, are not "keeps nothing".
//!
//! THE RULE ([`PostRecord::left`], on the record
//! [`StorageSqlx::post_record_on`](super::StorageSqlx) reads): a payment may
//! have left while a post of it is in flight in this process, and where it
//! is written as leaving and is dirty, or no broadcaster is on its record,
//! or any broadcaster is holding. So only a post of it, alone, after which
//! no broadcaster it reached holds it makes it abortable; one with
//! no such record is answered by its status, as before this record was
//! kept. No clock ends it. Who received the bytes of a post that ended with
//! no words at all is not known to the store: the next solo post settles
//! the payment by the broadcasters its own words name.

use chrono::{DateTime, Utc};
use sqlx::sqlite::SqliteConnection;

use super::storage_sqlx::history_object;
use crate::error::Result;
use crate::services::{Holding, PostBeefResult, PostTxResultForTxid};
use crate::storage::sent::result_name;
use crate::storage::{HostPost, Own, PostAnswer, PostRecord};

/// The reference's note that a request was handed to a broadcaster.
pub(crate) const SUBMISSION_STARTED: &str = "submissionStarted";

/// The key of a request's history this module keeps.
const POSTS: &str = "posts";

/// The answer kept of a double-spend word.
const DOUBLE_SPEND: &str = "doubleSpend";

/// The longest answer kept, in bytes.
const ANSWER_KEPT: usize = 120;

/// Is `note` the reference's `submissionStarted`?
pub(crate) fn is_submission_started(note: &serde_json::Value) -> bool {
    note["what"] == SUBMISSION_STARTED
}

/// Does `word`, one broadcaster's answer to a post, say that it holds nothing
/// of `txid` (the module's head)?
pub(crate) fn keeps_nothing(word: &PostBeefResult, txid: &str) -> bool {
    let mut entries = entries_of(word, txid).peekable();
    entries.peek().is_some() && entries.all(|r| r.holding == Holding::DoesNotHold)
}

/// `word`'s entries that name `txid`.
fn entries_of<'a>(
    word: &'a PostBeefResult,
    txid: &'a str,
) -> impl Iterator<Item = &'a PostTxResultForTxid> {
    word.txid_results.iter().filter(move |r| r.txid == txid)
}

/// `word`'s answer about `txid` as it is kept: the status of its entry for
/// the transaction; none (silent) where it has no entry for it.
fn answer_of(word: &PostBeefResult, txid: &str) -> Option<String> {
    // The entry that says the most against "keeps nothing".
    let held = entries_of(word, txid).find(|r| r.holding != Holding::DoesNotHold);
    let entry = held.or_else(|| entries_of(word, txid).next())?;
    let answer = match entry {
        entry if entry.double_spend => DOUBLE_SPEND,
        entry if entry.orphan_mempool => "orphanMempool",
        entry if entry.service_error => "serviceError",
        entry => entry.status.as_str(),
    };
    let mut end = answer.len().min(ANSWER_KEPT);
    while !answer.is_char_boundary(end) {
        end = end.saturating_sub(1);
    }
    Some(answer[..end].to_string())
}

/// A broadcaster's word as it is kept.
#[derive(Clone, Debug, Default, PartialEq)]
struct Word {
    /// `None`: silent.
    answer: Option<String>,
    /// One that does not is holding.
    keeps_nothing: bool,
    /// When it was recorded; for a reader, no rule here asks it.
    at: Option<DateTime<Utc>>,
}

/// What a request's history holds under [`POSTS`].
#[derive(Clone, Debug, Default, PartialEq)]
struct Posts {
    /// A post was written as leaving and no solo post has reported since.
    dirty: bool,
    /// When the last start was written; for a reader, no rule here asks it.
    started: Option<DateTime<Utc>>,
    /// Each broadcaster's word, by its name; after any write here, one a
    /// service, by the name its results carry ([`result_name`]).
    words: std::collections::BTreeMap<String, Word>,
}

/// A time this module wrote; none where there is none, or it does not read.
fn time_of(value: &serde_json::Value) -> Option<DateTime<Utc>> {
    let time = DateTime::parse_from_rfc3339(value.as_str()?).ok()?;
    Some(time.with_timezone(&Utc))
}

impl Posts {
    fn read(history: &serde_json::Map<String, serde_json::Value>) -> Option<Self> {
        let kept = history.get(POSTS)?;
        let words = kept["words"].as_object().into_iter().flatten();
        Some(Self {
            // A flag that does not read is a post that has not reported.
            dirty: kept["dirty"] != false,
            started: time_of(&kept["startedAt"]),
            words: words
                .map(|(name, word)| {
                    let answer = word["answer"].as_str().map(str::to_string);
                    // Only an answer with a plain `true` is "keeps nothing".
                    let keeps_nothing = answer.is_some() && word["keepsNothing"] == true;
                    let at = time_of(&word["recordedAt"]);
                    let word = Word {
                        answer,
                        keeps_nothing,
                        at,
                    };
                    (name.clone(), word)
                })
                .collect(),
        })
    }

    fn write(&self, history: &mut serde_json::Map<String, serde_json::Value>) {
        let words: serde_json::Map<String, serde_json::Value> = self
            .words
            .iter()
            .map(|(name, word)| {
                let mut kept = serde_json::json!({
                    "answer": word.answer,
                    "keepsNothing": word.keeps_nothing,
                });
                if let Some(at) = word.at {
                    kept["recordedAt"] = at.to_rfc3339().into();
                }
                (name.clone(), kept)
            })
            .collect();
        let mut kept = serde_json::json!({"dirty": self.dirty, "words": words});
        if let Some(started) = self.started {
            kept["startedAt"] = started.to_rfc3339().into();
        }
        history.insert(POSTS.to_string(), kept);
    }

    /// What is kept of one service under several names becomes its one word,
    /// ahead of any write: one that is holding, where there is one, since the
    /// record does not say which came last.
    fn one_word_a_service(&mut self) {
        for (name, word) in std::mem::take(&mut self.words) {
            hold(&mut self.words, result_name(&name), word);
        }
    }

    /// The start of a post, written `now`.
    fn start(&mut self, now: DateTime<Utc>) {
        self.one_word_a_service();
        self.dirty = true;
        self.started = Some(now);
    }

    /// The report of a post, `words`, about `txid`; `solo`: of a solo post
    /// of it. The two rules (the module's head).
    fn hear(&mut self, txid: &str, words: &[PostBeefResult], solo: bool) {
        self.one_word_a_service();
        // The name each service of this report was first given by.
        let mut told = std::collections::BTreeMap::new();
        for word in words.iter().filter(|word| !word.sent_nothing()) {
            let heard = Word {
                answer: answer_of(word, txid),
                keeps_nothing: keeps_nothing(word, txid),
                at: Some(Utc::now()),
            };
            let broadcaster = result_name(&word.name);
            // Two names of one service in one report are two answers to one
            // post: neither is the earlier word of the other.
            let beside = *told.entry(broadcaster).or_insert(&word.name) != &word.name;
            self.dirty &= !solo;
            if solo && !beside {
                self.words.insert(broadcaster.to_string(), heard);
            } else {
                hold(&mut self.words, broadcaster, heard);
            }
        }
    }
}

/// `word` of `broadcaster` beside what `words` keeps of it: one that keeps
/// nothing replaces no word that is holding.
fn hold(words: &mut std::collections::BTreeMap<String, Word>, broadcaster: &str, word: Word) {
    let holding = words.get(broadcaster).is_some_and(|w| !w.keeps_nothing);
    if !(holding && word.keeps_nothing) {
        words.insert(broadcaster.to_string(), word);
    }
}

/// `history` with the double-spend word a stream of `broadcaster` pushed: kept
/// as one heard in the answer to a post that was not alone, so it holds, and
/// the report of a solo post settles it. Not a start: DIRTY is as it was.
pub(super) fn double_spend_pushed(history: &str, broadcaster: &str) -> String {
    let mut history = history_object(history);
    let mut posts = Posts::read(&history).unwrap_or_default();
    posts.one_word_a_service();
    let word = Word {
        answer: Some(DOUBLE_SPEND.to_string()),
        keeps_nothing: false,
        at: Some(Utc::now()),
    };
    hold(&mut posts.words, result_name(broadcaster), word);
    posts.write(&mut history);
    serde_json::Value::Object(history).to_string()
}

/// `history` without the double-spend words that streams pushed
/// ([`double_spend_pushed`]); none where it holds none, or where a post of the
/// payment was written as leaving: a word there may be the answer to it.
pub(super) fn without_pushed_double_spends(history: &str) -> Option<String> {
    let mut history = history_object(history);
    let mut posts = Posts::read(&history)?;
    let noted = matches!(history.get("notes"), Some(serde_json::Value::Array(notes))
        if notes.iter().any(is_submission_started));
    if noted || posts.dirty || posts.started.is_some() {
        return None;
    }
    let kept = posts.words.len();
    let pushed = |word: &Word| !word.keeps_nothing && word.answer.as_deref() == Some(DOUBLE_SPEND);
    posts.words.retain(|_, word| !pushed(word));
    if posts.words.len() == kept {
        return None;
    }
    if posts.words.is_empty() {
        history.remove(POSTS);
    } else {
        posts.write(&mut history);
    }
    Some(serde_json::Value::Object(history).to_string())
}

/// `history` with the mark of a post's start: dirty, and the reference's
/// note that it was handed over (once).
fn marked(mut history: serde_json::Map<String, serde_json::Value>, txid: &str) -> String {
    let mut posts = Posts::read(&history).unwrap_or_default();
    let now = Utc::now();
    posts.start(now);
    posts.write(&mut history);
    let mut notes = match history.remove("notes") {
        Some(serde_json::Value::Array(notes)) => notes,
        _ => Vec::new(),
    };
    if !notes.iter().any(is_submission_started) {
        notes.push(serde_json::json!({
            "when": now.to_rfc3339(),
            "what": SUBMISSION_STARTED,
        }));
        super::storage_sqlx::keep_newest_notes(&mut notes, txid);
    }
    history.insert("notes".to_string(), serde_json::Value::Array(notes));
    serde_json::Value::Object(history).to_string()
}

/// `history`, that of the request of `txid`, with the start of a post on it:
/// the services it goes to, `out` (`heard.rs`), and its mark.
fn started(history: &str, out: &[String], txid: &str) -> String {
    let mut history = history_object(history);
    super::heard::start(&mut history, out, Utc::now());
    marked(history, txid)
}

/// The mark of one post's start ([`StorageSqlx::start_post_on`]) on the
/// requests of the transactions it is made for.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct PostMark {
    of: Vec<String>,
    /// Each service the post goes to by name, where the services list them.
    out: Vec<String>,
}

impl PostMark {
    /// `history`, that of the request of `txid`, with the mark on it, for
    /// the caller to write; none where the post does not carry `txid`.
    pub(crate) fn on(&self, txid: &str, history: &str) -> Option<String> {
        let txid = txid.to_ascii_lowercase();
        let marks = self.of.contains(&txid);
        marks.then(|| started(history, &self.out, &txid))
    }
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

/// The record's own write of a request's row. The row's stamp moves with it,
/// as in every write of a mark or of words: a sync carries the rows whose
/// stamp moved, and the record with them.
pub(super) async fn write_history_on(
    conn: &mut SqliteConnection,
    id: i64,
    history: String,
) -> Result<()> {
    sqlx::query("UPDATE proven_tx_reqs SET history = ?, updated_at = ? WHERE proven_tx_req_id = ?")
        .bind(history)
        .bind(Utc::now())
        .bind(id)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// A service's word heard outside a post, on the request of `txid`: `hear`
/// answers the history with it, or `None` where nothing changes. The row's
/// stamp does not move. The offers count a wait from it, the purge and the
/// unfail pass an age, and a sync takes the newer row by it: a word of a
/// service is no act of this store's.
pub(super) async fn hear_on(
    conn: &mut SqliteConnection,
    txid: &str,
    hear: impl Fn(&str) -> Option<String>,
) -> Result<()> {
    for (id, history) in histories_on(conn, txid).await? {
        if let Some(history) = hear(&history) {
            sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE proven_tx_req_id = ?")
                .bind(history)
                .bind(id)
                .execute(&mut *conn)
                .await?;
        }
    }
    Ok(())
}

/// The mark of a start on the request of each of `txids` (lower case), in
/// the caller's write, which commits before the post.
async fn started_on(conn: &mut SqliteConnection, txids: &[String], out: &[String]) -> Result<()> {
    for txid in txids {
        for (id, history) in histories_on(conn, txid).await? {
            write_history_on(conn, id, started(&history, out, txid)).await?;
        }
    }
    Ok(())
}

impl super::StorageSqlx {
    /// REPORT on the request of `txid`, a transaction the post was made for:
    /// its `words` kept in `history`, which the caller writes, in the write
    /// that records the post's note and with [`Self::report_carried_on`]
    /// beside it. `history` stays as it was where this record did not see a
    /// post of it leave. `solo`: the report of a solo post of it, which the
    /// guard it presents alone tells (`PostsInFlight::alone`).
    pub(super) fn report_in(
        &self,
        solo: bool,
        history: &mut serde_json::Map<String, serde_json::Value>,
        txid: &str,
        words: &[PostBeefResult],
    ) {
        if let Some(mut posts) = Posts::read(history) {
            posts.hear(txid, words, solo);
            posts.write(history);
            super::heard::report(history, txid, words, posts.started, Utc::now());
        }
    }

    /// REPORT on what the post of `txid` carried beside it: its `words`
    /// about every other transaction its start marked, a broadcaster's own
    /// entry for it or silent.
    pub(super) async fn report_carried_on(
        &self,
        conn: &mut SqliteConnection,
        own: Own,
        txid: &str,
        words: &[PostBeefResult],
    ) -> Result<()> {
        let carried = self.posts_in_flight.carried_with(own, txid);
        self.report_beside_on(conn, carried, words).await
    }

    /// `words` about each of `carried` (lower case), which a post they are
    /// the answer to carried and was not made for: they never free one.
    async fn report_beside_on(
        &self,
        conn: &mut SqliteConnection,
        carried: impl IntoIterator<Item = String>,
        words: &[PostBeefResult],
    ) -> Result<()> {
        if words.is_empty() {
            return Ok(());
        }
        for other in carried {
            for (id, history) in histories_on(conn, &other).await? {
                let mut history = history_object(&history);
                if let Some(mut posts) = Posts::read(&history) {
                    posts.hear(&other, words, false);
                    posts.write(&mut history);
                    super::heard::report(&mut history, &other, words, posts.started, Utc::now());
                    let history = serde_json::Value::Object(history).to_string();
                    write_history_on(conn, id, history).await?;
                }
            }
        }
        Ok(())
    }

    /// REPORT in the caller's write, for a path that records no note of
    /// its own there: [`Self::report_in`] on every request of `txid` that
    /// is not `completed`, and [`Self::report_carried_on`].
    async fn answered_on(
        &self,
        conn: &mut SqliteConnection,
        own: Own,
        txid: &str,
        words: &[PostBeefResult],
    ) -> Result<()> {
        let txid = txid.to_ascii_lowercase();
        let solo = self.posts_in_flight.alone(own, &txid);
        self.answered_as_on(conn, solo, &txid, words).await?;
        self.report_carried_on(conn, own, &txid, words).await
    }

    /// [`Self::report_in`] on every request of `txid` (lower case) that is
    /// not `completed`.
    async fn answered_as_on(
        &self,
        conn: &mut SqliteConnection,
        solo: bool,
        txid: &str,
        words: &[PostBeefResult],
    ) -> Result<()> {
        for (id, history) in histories_on(conn, txid).await? {
            let mut history = history_object(&history);
            self.report_in(solo, &mut history, txid, words);
            write_history_on(conn, id, serde_json::Value::Object(history).to_string()).await?;
        }
        Ok(())
    }
}

/// `words`, each entry naming its transaction in lower case, as the store's
/// records do: a broadcaster answers in the case it was asked in.
fn in_lower_case(words: &[PostBeefResult]) -> Vec<PostBeefResult> {
    let mut words = words.to_vec();
    for entry in words.iter_mut().flat_map(|word| &mut word.txid_results) {
        entry.txid.make_ascii_lowercase();
    }
    words
}

/// The post record of `txid`, as the store holds it now.
async fn read_on(conn: &mut SqliteConnection, txid: &str) -> Result<PostRecord> {
    let mut record = PostRecord {
        txid: txid.to_string(),
        written_as_leaving: false,
        unanswered: false,
        in_flight: false,
        unreported: false,
        last_started_at: None,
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
    // Each broadcaster once: over several requests of the txid, one that is
    // holding on any is holding.
    let mut words = std::collections::BTreeMap::<String, Word>::new();
    for history in &histories {
        let history = history_object(history);
        let noted = matches!(history.get("notes"), Some(serde_json::Value::Array(notes))
            if notes.iter().any(is_submission_started));
        let posts = Posts::read(&history);
        record.written_as_leaving |= noted || posts.is_some();
        if let Some(posts) = posts {
            record.unreported |= posts.dirty;
            record.last_started_at = record.last_started_at.max(posts.started);
            for (broadcaster, word) in posts.words {
                hold(&mut words, &broadcaster, word);
            }
        }
    }
    record.answers = words
        .into_iter()
        .map(|(broadcaster, word)| PostAnswer {
            broadcaster,
            answer: word.answer,
            keeps_nothing: word.keeps_nothing,
            recorded_at: word.at,
        })
        .collect();
    record.unanswered = record.unreported;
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
    /// Written as leaving: the bytes may leave once the write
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
    /// Those the post is made for whose action's row holds other bytes than
    /// their request's.
    apart: Vec<String>,
}

/// The [`Standings`] of `carried`: one read, a seek a txid on the index by
/// txid of each table, in the caller's write. A row is written as leaving
/// already where its `action_records` says so, or where the store holds a
/// checked proof of it, which says it (`recovery_reads::action_fact`). Of
/// `posted_for` alone the bytes of the two rows are compared.
pub(super) async fn standings_on(
    conn: &mut SqliteConnection,
    carried: &[String],
    posted_for: &[String],
) -> Result<Standings> {
    type Row = (String, Option<i64>, Option<String>, bool, Option<i64>, bool);
    let proven = super::held_receipts::checked_proof_condition("lower(t.txid)");
    let rows: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT lower(c.value), t.transaction_id, t.status, \
         CASE WHEN a.posted IS 1 AND a.txid IS lower(t.txid) THEN 0 ELSE NOT {proven} END, \
         (SELECT max(r.status IN ('unsent', 'sending')) FROM proven_tx_reqs r \
          WHERE r.txid IN (c.value, upper(c.value)) AND r.status != 'completed'), \
         CASE WHEN lower(c.value) IN (SELECT lower(value) FROM json_each(?2)) \
           THEN EXISTS (SELECT 1 FROM proven_tx_reqs r \
             WHERE r.txid IN (c.value, upper(c.value)) AND r.raw_tx <> t.raw_tx) ELSE 0 END \
         FROM json_each(?1) c \
         LEFT JOIN transactions t ON t.txid IN (c.value, upper(c.value)) \
         LEFT JOIN action_records a ON a.transaction_id = t.transaction_id"
    )))
    .bind(serde_json::to_string(carried)?)
    .bind(serde_json::to_string(posted_for)?)
    .fetch_all(&mut *conn)
    .await?;
    let mut standings = Standings::default();
    for (txid, id, status, unwritten, request, apart) in rows {
        if apart && !standings.apart.contains(&txid) {
            standings.apart.push(txid.clone());
        }
        let standing = standings.of.entry(txid.clone()).or_default();
        standing.request = request.is_some();
        standing.waits = request == Some(1);
        if let (Some(id), Some(status)) = (id, status) {
            standing.rows = standing.rows.saturating_add(1);
            standing.failed = standing
                .failed
                .saturating_add(usize::from(status == "failed"));
            standing.taken = standing
                .taken
                .saturating_add(usize::from(matches!(&status[..], "unproven" | "completed")));
            if unwritten {
                standings.unwritten.push((id, txid));
            }
        }
    }
    Ok(standings)
}

/// The first of `txids` (lower case) the store holds anything of: an action, a
/// request or a proof.
async fn first_held_on(conn: &mut SqliteConnection, txids: &[String]) -> Result<Option<String>> {
    if txids.is_empty() {
        return Ok(None);
    }
    Ok(sqlx::query_scalar(
        "SELECT c.value FROM json_each(?) c \
         WHERE EXISTS (SELECT 1 FROM transactions WHERE txid IN (c.value, upper(c.value))) \
            OR EXISTS (SELECT 1 FROM proven_tx_reqs WHERE txid IN (c.value, upper(c.value))) \
            OR EXISTS (SELECT 1 FROM proven_txs WHERE txid IN (c.value, upper(c.value))) \
         LIMIT 1",
    )
    .bind(serde_json::to_string(txids)?)
    .fetch_optional(&mut *conn)
    .await?)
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
    /// Otherwise the guard the post presents, `own`, is extended to `carried`
    /// (with none, every live guard of it was beside another post:
    /// `PostsInFlight::extend`), the right copy of each of `posted_for` whose
    /// action's row and request's differ is written over the other, each is written as leaving (`recovery_records::record_posted_on`),
    /// and the request of each other one an abort could still end is marked
    /// (`Standing::marked`): one a broadcaster has taken gets no mark and
    /// no word. The mark on the request of each of `posted_for` is the
    /// caller's to write: it writes that row in this write anyway
    /// ([`PostMark::on`]).
    pub(crate) async fn start_post_on(
        &self,
        conn: &mut SqliteConnection,
        own: Own,
        posted_for: &[String],
        carried: &[String],
    ) -> Result<PostStart> {
        if carried.is_empty() {
            return Ok(PostStart::Started(PostMark::default()));
        }
        let Standings {
            of,
            unwritten,
            apart,
        } = standings_on(conn, carried, posted_for).await?;
        if let Some((ended, _)) = of.iter().find(|(_, standing)| standing.ended()) {
            return Ok(PostStart::Refused(ended.clone()));
        }
        for txid in &apart {
            super::unread_bytes::bytes_righted_on(conn, txid, Vec::new()).await?;
        }
        super::recovery_records::record_posted_on(conn, &unwritten).await?;
        let of_it = |txid: &String| posted_for.iter().any(|of| of.eq_ignore_ascii_case(txid));
        let (mut mark, mut others) = (PostMark::default(), Vec::new());
        for (txid, standing) in of {
            if of_it(&txid) {
                mark.of.push(txid);
            } else if standing.marked() {
                others.push(txid);
            }
        }
        self.posts_in_flight
            .extend(own, posted_for, carried, &others);
        mark.out = self.services_posted_to();
        // An explorer is sent what the post is made for and none of the rest.
        let explorer = |name: &String| crate::storage::sent::is_explorer(name);
        let whole: Vec<String> = mark.out.iter().filter(|n| !explorer(n)).cloned().collect();
        started_on(conn, &others, &whole).await?;
        Ok(PostStart::Started(mark))
    }

    /// Each service a post goes to, by the name its answer carries, as the
    /// services are configured now; none where they do not say.
    fn services_posted_to(&self) -> Vec<String> {
        let services = crate::storage::WalletStorageReader::get_services(self);
        let instances = services.ok().and_then(|services| services.post_instances());
        let names = instances.into_iter().flatten().map(|to| to.name);
        names.collect()
    }

    /// The mark of a start on the requests of what its post is made for, for
    /// a path that writes none of them itself in that write.
    pub(crate) async fn mark_on(&self, conn: &mut SqliteConnection, mark: &PostMark) -> Result<()> {
        started_on(conn, &mark.of, &mark.out).await
    }

    /// [`Self::start_post_on`] in a write of its own, for a path whose
    /// start has no other write to join: committed before the bytes leave,
    /// and where it is not, or the post is refused, they do not.
    pub(super) async fn start_post(
        &self,
        own: Own,
        posted_for: &[String],
        carried: &[String],
    ) -> Result<PostStart> {
        let mut tx = self.write_tx().await?;
        let start = self
            .start_post_on(&mut tx, own, posted_for, carried)
            .await?;
        if let PostStart::Started(mark) = &start {
            self.mark_on(&mut tx, mark).await?;
            super::storage_sqlx::commit(tx).await?;
        }
        Ok(start)
    }

    /// GUARD and START of a post the host makes itself
    /// (`WalletStorageProvider::host_post`): what the bundle carries whole is
    /// read from its bytes, as for every path here, and nothing is recorded of
    /// any other transaction. The post is made for those of `txids` the wallet
    /// holds, read in the write of the start; one it does not is only carried,
    /// the guard over it as its bytes leave. One named whose bytes the bundle
    /// does not carry refuses the post where the store holds anything of it.
    pub(super) async fn start_host_post(
        &self,
        beef: &[u8],
        txids: &[String],
    ) -> Result<HostPost<'_>> {
        if txids.is_empty() {
            return Err(crate::Error::ValidationError(
                "a host's post names the transactions it is made for".to_string(),
            ));
        }
        let beef = bsv_rs::transaction::Beef::from_binary(beef)?;
        let carried = super::recovery_records::carried_whole(&beef);
        let named = txids.iter().map(|txid| txid.to_ascii_lowercase());
        let (named, without): (Vec<String>, Vec<String>) =
            named.partition(|txid| carried.contains(txid));
        let guard = self.in_flight(&carried);
        let own = guard.own();
        let mut tx = self.write_tx().await?;
        // Its words would be recorded of a transaction whose bytes never left.
        if let Some(txid) = first_held_on(&mut tx, &without).await? {
            return Err(crate::Error::ValidationError(format!(
                "a host's post is made for {txid}, whose bytes its bundle does not carry"
            )));
        }
        let standings = standings_on(&mut tx, &named, &[]).await?.of.into_iter();
        let held = standings.filter(|(_, standing)| standing.rows > 0);
        let held: Vec<String> = held.map(|(txid, _)| txid).collect();
        let start = self.start_post_on(&mut tx, own, &held, &carried).await?;
        self.mark_on(&mut tx, &start.or_failed_ancestor()?).await?;
        super::storage_sqlx::commit(tx).await?;
        let marked = self.posts_in_flight.carried_by(own);
        Ok(HostPost::new(guard, held, marked, self))
    }

    /// REPORT of a host's own post (`WalletStorageProvider::report_host_post`),
    /// made inside its guard: about `named` and `carried`, the set its start
    /// fixed. Three steps, so that an error frees nothing. The words are
    /// recorded first and only hold: they are on disk before anybody is asked
    /// anything. Then the statuses of each of `named` move. Only when all of
    /// that is written does the report of a solo post let a payment go, in
    /// the one write that ends it.
    pub(super) async fn write_host_report(
        &self,
        named: &[String],
        carried: &[String],
        words: &[PostBeefResult],
    ) -> Result<()> {
        let own = self.posts_in_flight.presented();
        let words = &in_lower_case(words);
        let recorded = async {
            let mut tx = self.write_tx().await?;
            for txid in named {
                super::process_action::note_post_on(self, &mut tx, false, txid, words, None)
                    .await?;
            }
            self.report_beside_on(&mut tx, carried.iter().cloned(), words)
                .await?;
            super::storage_sqlx::commit(tx).await
        };
        let mut fault = recorded.await.err();
        for txid in named {
            let outcome = crate::storage::broadcast::classify_for_txid(words, txid);
            let moved = super::process_action::update_transaction_status_after_post_words(
                self, txid, &outcome, words,
            );
            match moved.await {
                Ok(()) | Err(crate::Error::NotFound { .. }) => {}
                Err(error) => fault = fault.or(Some(error)),
            }
        }
        if let Some(fault) = fault {
            return Err(fault);
        }
        // Alone is asked inside this write, as at every report: a post whose
        // start commits ahead of it took its guard ahead of that.
        let mut tx = self.write_tx().await?;
        for txid in named {
            if self.posts_in_flight.alone(own, txid) {
                self.answered_as_on(&mut tx, true, txid, words).await?;
            }
        }
        super::storage_sqlx::commit(tx).await
    }

    /// The post record of `txid` as this process knows it: [`read_on`], and
    /// `in_flight`, and so `unanswered`, while a post of it is in flight here.
    pub(super) async fn post_record_on(
        &self,
        conn: &mut SqliteConnection,
        txid: &str,
    ) -> Result<PostRecord> {
        let mut record = read_on(conn, txid).await?;
        record.in_flight = self.posts_in_flight.holds(txid);
        record.unanswered |= record.in_flight;
        Ok(record)
    }

    /// REPORT for the post of `txid`, in a write of its own, for a path
    /// whose answer has no write of its own to join. A failure is logged
    /// and leaves the payment dirty: it reads as one that may have left.
    pub(super) async fn record_post_answers(&self, own: Own, txid: &str, words: &[PostBeefResult]) {
        if words.is_empty() {
            return;
        }
        let settled = async {
            let mut tx = self.write_tx().await?;
            self.answered_on(&mut tx, own, txid, words).await?;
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
#[path = "post_record_names_tests.rs"]
pub(super) mod names_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// An entry as a broadcaster's own provider writes it for `status`.
    pub(super) fn entry(txid: &str, status: &str) -> PostTxResultForTxid {
        PostTxResultForTxid {
            txid: txid.to_string(),
            status: status.to_string(),
            double_spend: false,
            competing_txs: None,
            data: None,
            orphan_mempool: false,
            service_error: false,
            taken_by: if status == "success" {
                crate::services::TakenBy::Node
            } else {
                crate::services::TakenBy::Broadcaster
            },
            holding: match status {
                "success" => Holding::Holds,
                "465" | "rejected" | "invalid" => Holding::DoesNotHold,
                _ => Holding::NotKnown,
            },
            block_hash: None,
            block_height: None,
            notes: vec![],
        }
    }

    pub(super) fn word(entries: Vec<PostTxResultForTxid>) -> PostBeefResult {
        PostBeefResult {
            answers: Default::default(),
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
                vec![flagged("rejected", |e| {
                    e.double_spend = true;
                    e.holding = Holding::Holds;
                })],
                Some("doubleSpend"),
                false,
            ),
            (
                vec![flagged("465", |e| {
                    e.orphan_mempool = true;
                    e.holding = Holding::Holds;
                })],
                Some("orphanMempool"),
                false,
            ),
            (
                vec![flagged("465", |e| {
                    e.service_error = true;
                    e.holding = Holding::NotKnown;
                })],
                Some("serviceError"),
                false,
            ),
            // The fact decides, not the word: an explorer's node refuses a
            // conflict, an orphan and a script and keeps none of them, and
            // a refusal whose provider does not know is no refusal.
            (
                vec![flagged("error", |e| {
                    e.double_spend = true;
                    e.holding = Holding::DoesNotHold;
                })],
                Some("doubleSpend"),
                true,
            ),
            (
                vec![flagged("error", |e| {
                    e.orphan_mempool = true;
                    e.holding = Holding::DoesNotHold;
                })],
                Some("orphanMempool"),
                true,
            ),
            (
                vec![flagged("error", |e| {
                    e.service_error = true;
                    e.holding = Holding::DoesNotHold;
                })],
                Some("serviceError"),
                true,
            ),
            (
                vec![flagged("465", |e| e.holding = Holding::NotKnown)],
                Some("465"),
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

    /// The double-spend words pushed of a payment this store never posted go,
    /// each service's, and another word stays; beside the start of a post none
    /// goes, since a word there may be the answer to it.
    #[test]
    fn pushed_double_spends_go_where_no_post_was_started() {
        let txid = "aa".repeat(32);
        let without = |history: &str| {
            let history = without_pushed_double_spends(history)?;
            Some(Posts::read(&history_object(&history)))
        };
        let pushed = double_spend_pushed(r#"{"kept":1}"#, "ArcadeV2");
        let pushed = double_spend_pushed(&pushed, "another");
        assert_eq!(without(&pushed), Some(None));
        assert_eq!(without("{}"), None);

        let mut beside = history_object(&pushed);
        beside["posts"]["words"]["arc"] =
            serde_json::json!({"answer": "success", "keepsNothing": false});
        let left = without(&serde_json::Value::Object(beside).to_string());
        let left = left.unwrap().unwrap().words;
        assert_eq!(left.keys().collect::<Vec<_>>(), ["arc"]);

        let started = marked(history_object("{}"), &txid);
        assert_eq!(without(&double_spend_pushed(&started, "ArcadeV2")), None);
        assert_eq!(without(&marked(history_object(&pushed), &txid)), None);
    }

    /// A flag that does not read is dirty; an answer whose mark is
    /// not `true`, or a mark with no answer, is not "keeps nothing".
    #[test]
    fn a_record_that_does_not_read_is_not_a_no() {
        let history = history_object(
            r#"{"posts": {"dirty": 0, "words": {"arcade": {"answer": "465", "keepsNothing": "yes"},
                "taal": {"keepsNothing": true}}}}"#,
        );
        let posts = Posts::read(&history).unwrap();
        assert!(posts.dirty);
        let untimed = |answer: Option<&str>| Word {
            answer: answer.map(str::to_string),
            ..Default::default()
        };
        assert_eq!(posts.words["arcade"], untimed(Some("465")));
        assert_eq!(posts.words["taal"], untimed(None));
        // As an earlier version wrote it, and a time that does not read.
        assert_eq!(posts.started, None);
        let bad = history_object(r#"{"posts": {"startedAt": "soon", "words": {}}}"#);
        assert_eq!(Posts::read(&bad).unwrap().started, None);
        let no_flag = history_object(r#"{"posts": {"words": {}}}"#);
        assert!(Posts::read(&no_flag).unwrap().dirty);
        assert_eq!(Posts::read(&history_object("{}")), None);
    }

    /// THE TWO RULES, over every order of up to four events: whatever came
    /// before, a payment reads as clean only where the last thing that
    /// happened to it is a solo report that every broadcaster holding or
    /// newly named refused in.
    #[test]
    fn only_a_solo_report_turns_either_rule_back() {
        let ours = "aa".repeat(32);
        let named = |name: &str, entries| PostBeefResult {
            name: name.to_string(),
            ..word(entries)
        };
        let refuses = |name| named(name, vec![entry(&ours, "465")]);
        let mut nothing = refuses("taal");
        nothing.status = crate::services::traits::POST_BEEF_NOTHING_SENT.to_string();
        let answers = [
            vec![refuses("arcade"), refuses("taal")],
            vec![refuses("arcade")],
            vec![refuses("arcade"), named("taal", vec![])],
            vec![named("arcade", vec![entry(&ours, "success")])],
            vec![nothing],
            vec![],
        ];
        // An event: a start, or the report of `answers[i]`, solo or not.
        let events = 1 + 2 * answers.len();
        for sequence in 0..events.pow(4) {
            let mut posts = Posts::default();
            let (mut dirty, mut holding) = (false, std::collections::BTreeSet::new());
            for step in 0..4 {
                let event = sequence / events.pow(step) % events;
                if event == 0 {
                    posts.dirty = true;
                    dirty = true;
                    continue;
                }
                let (words, solo) = (&answers[(event - 1) / 2], event % 2 == 0);
                posts.hear(&ours, words, solo);
                for word in words.iter().filter(|word| !word.sent_nothing()) {
                    dirty &= !solo;
                    if !keeps_nothing(word, &ours) {
                        holding.insert(word.name.clone());
                    } else if solo {
                        holding.remove(&word.name);
                    }
                }
                let kept = posts.words.iter().filter(|(_, word)| !word.keeps_nothing);
                let kept: std::collections::BTreeSet<_> = kept.map(|(n, _)| n.clone()).collect();
                assert_eq!((posts.dirty, kept), (dirty, holding.clone()), "{sequence}");
            }
        }
    }

    /// The mark and the words are read back as they were written.
    #[test]
    fn a_record_is_read_as_it_was_written() {
        let ours = "aa".repeat(32);
        let mut history = history_object(&marked(serde_json::Map::new(), &ours));
        let mut posts = Posts::read(&history).unwrap();
        assert!(posts.dirty && posts.words.is_empty() && posts.started.is_some());
        posts.hear(&ours, &[word(vec![entry(&ours, "465")])], true);
        posts.write(&mut history);
        assert_eq!(Posts::read(&history), Some(posts));
    }

    /// A writer that knows `posts` alone, as this module's was before the
    /// record of what each service said (`heard.rs`): that one stays whole.
    #[test]
    fn a_writer_that_knows_posts_alone_leaves_what_was_heard() {
        let ours = "aa".repeat(32);
        let history = started("{}", &["ArcadeV2".to_string()], &ours);
        let mut history = history_object(&history);
        let heard = history["heard"].clone();
        assert!(heard["Arcade"]["out"].is_string(), "{heard}");
        let mut posts = Posts::read(&history).unwrap();
        posts.hear(&ours, &[word(vec![entry(&ours, "465")])], true);
        posts.write(&mut history);
        let after = history_object(&marked(history, &ours));
        assert_eq!(after["heard"], heard);
    }
}
