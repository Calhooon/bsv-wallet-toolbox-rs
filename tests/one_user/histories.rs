//! What follows the doors on a store of one user, held to kept answers.
//!
//! PAST A DOOR: one cell of each outcome the doors leave goes on through the
//! acts of a wallet's life (a give-up, the listings, the Monitor's passes with
//! each answer the services can give), step by step.
//!
//! FROM A STATE: a transaction, the wallet's own or a stranger's payment to
//! it, reads each word beside a request that reads each word, with a take, a
//! proof or nothing on record, and one act meets it: a receipt, a proof
//! refuted, its ancestor given up or refused, a host's word, a pass.
//!
//! The states are made by a public call and then written by SQL: not every
//! one of them can come about.

use std::time::Duration;

use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{AbortActionArgs, ListActionsArgs, ListOutputsArgs, OutputInclude};
use bsv_wallet_toolbox_rs::storage::PurgeParams;
use bsv_wallet_toolbox_rs::MonitorStorage;

use super::*;

/// The acts that follow a door, each a name and its steps.
const CHAINS: [(&str, &[Step]); 15] = [
    ("sent", &[Step::List, Step::Send(Post::Taken), Step::List]),
    (
        "refused",
        &[
            Step::Send(Post::Refused),
            Step::Proofs { found: false },
            Step::Review,
            Step::Upkeep,
        ],
    ),
    ("offered to its end", &[Step::Offers]),
    (
        "a payment received, offered to its end",
        &[Step::Received, Step::Offers, Step::Unfail { found: false }],
    ),
    ("proven", &[Step::Proofs { found: true }, Step::List]),
    (
        "asked again",
        &[Step::Proofs { found: false }, Step::Reasks],
    ),
    (
        "refused and held",
        &[Step::SendHeld, Step::Proofs { found: false }],
    ),
    (
        "given up",
        &[
            Step::Abort,
            Step::Send(Post::Taken),
            Step::Proofs { found: false },
            Step::List,
        ],
    ),
    (
        "its named payment given up",
        &[Step::AbortNamed, Step::Send(Post::Taken), Step::List],
    ),
    (
        "unfailed",
        &[Step::MarkUnfail, Step::Unfail { found: true }, Step::List],
    ),
    (
        "nobody there, then sent",
        &[
            Step::Send(Post::Down),
            Step::Send(Post::Down),
            Step::Send(Post::Taken),
        ],
    ),
    (
        "one of its actions given up",
        &[Step::AbortFirst, Step::Send(Post::Taken), Step::List],
    ),
    (
        "its request in other bytes",
        &[
            Step::OtherBytes(&["proven_tx_reqs"], Of::Itself),
            Step::Send(Post::Taken),
            Step::Proofs { found: false },
        ],
    ),
    (
        "its parent in other bytes",
        &[
            Step::OtherBytes(&["transactions"], Of::Parent),
            Step::Send(Post::Taken),
            Step::Proofs { found: false },
        ],
    ),
    (
        "both in other bytes everywhere",
        &[
            Step::OtherBytes(&["transactions", "proven_tx_reqs"], Of::Itself),
            Step::OtherBytes(&["transactions", "proven_tx_reqs"], Of::Parent),
            Step::Send(Post::Taken),
            Step::Proofs { found: true },
            Step::Upkeep,
            Step::List,
        ],
    ),
];

/// Whose bytes are not its own.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Of {
    Itself,
    Parent,
}

/// What a receipt says of a proof of its transaction.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Claim {
    None,
    /// The headers hold its root, and its row is stored.
    Confirmed,
    /// The same, its block above the last header processed: the row waits.
    Waits,
    Refuted,
}

#[derive(Clone, Copy, Debug)]
enum Step {
    List,
    Abort,
    /// The first action of the txid alone.
    AbortFirst,
    AbortNamed,
    /// The bytes these tables hold of it are those of another transaction.
    OtherBytes(&'static [&'static str], Of),
    /// The payments read as ones the wallet was given.
    Received,
    /// The send-waiting pass, a day later.
    Send(Post),
    /// The same, refused, a status source holding every transaction.
    SendHeld,
    Offers,
    /// The proof pass at a new block.
    Proofs {
        found: bool,
    },
    Reasks,
    MarkUnfail,
    Unfail {
        found: bool,
    },
    Review,
    /// The review, the headers holding the root of no added proof.
    ReviewRefuted,
    Upkeep,
    Receive(Claim),
    /// The reorg pass finds the proof's block gone.
    Demote,
    /// The coin its ancestor spends lost to another transaction, whose proof
    /// the store checked; then a coin of its own, that an action has taken
    /// since, given back by that action's end.
    CoinBack,
    /// The same coin lost, then: given up, refused, reviewed.
    LostAbort,
    LostWord(Door),
    LostReview,
    /// The transaction it is built on given up, refused, retired as one
    /// nobody holds.
    AbortParent,
    /// The same, beside a row of it given up before.
    AbortParentAgain,
    RefuseParent,
    RetireParent,
    Word(Door),
    Announce,
}

/// The acts that meet a state, with what is on record of the transaction.
const ACTS: [(&str, Step, &[Record]); 25] = {
    use Record::{Checked, Nothing, Proof, Taken};
    const PLAIN: &[Record] = &[Nothing, Taken];
    const PROVEN: &[Record] = &[Proof, Checked];
    const ANY: &[Record] = &[Nothing, Taken, Proof, Checked];
    [
        ("received", Step::Receive(Claim::None), PLAIN),
        ("received proven", Step::Receive(Claim::Confirmed), PLAIN),
        (
            "received proven, its row waits",
            Step::Receive(Claim::Waits),
            PLAIN,
        ),
        (
            "received, its proof refuted",
            Step::Receive(Claim::Refuted),
            PLAIN,
        ),
        ("its proof's block gone", Step::Demote, ANY),
        (
            "its proof refuted at the review",
            Step::ReviewRefuted,
            PROVEN,
        ),
        ("announced", Step::Announce, PLAIN),
        ("given up", Step::Abort, ANY),
        ("its parent given up", Step::AbortParent, PLAIN),
        ("its parent given up again", Step::AbortParentAgain, PLAIN),
        ("its parent refused", Step::RefuseParent, PLAIN),
        ("its parent retired", Step::RetireParent, PLAIN),
        ("a take", Step::Word(Door::Taken), PLAIN),
        ("a bare success", Step::Word(Door::Bare), PLAIN),
        ("a refusal", Step::Word(Door::Refused), PLAIN),
        ("sent", Step::Send(Post::Taken), PLAIN),
        ("sent and refused", Step::Send(Post::Refused), PLAIN),
        ("no proof found", Step::Proofs { found: false }, PLAIN),
        ("a proof found", Step::Proofs { found: true }, PLAIN),
        ("reviewed", Step::Review, PLAIN),
        (
            "its ancestor's coin lost, its own coin given back",
            Step::CoinBack,
            PLAIN,
        ),
        (
            "its ancestor's coin lost, then its abort",
            Step::LostAbort,
            PLAIN,
        ),
        (
            "its ancestor's coin lost, then the refusal of it",
            Step::LostWord(Door::Refused),
            PLAIN,
        ),
        (
            "its ancestor's coin lost, then a take of it",
            Step::LostWord(Door::Taken),
            PLAIN,
        ),
        (
            "its ancestor's coin lost, then the review",
            Step::LostReview,
            PLAIN,
        ),
    ]
};

/// What the store has on record of a transaction beside its words.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Record {
    Nothing,
    /// A broadcaster's take.
    Taken,
    /// A proof never checked, and one the store checked.
    Proof,
    Checked,
}

/// What a transaction reads, `none` where the store holds no row of it.
const ROWS: [&str; 10] = [
    "none",
    "unsigned",
    "unprocessed",
    "nosend",
    "nonfinal",
    "sending",
    "unproven",
    "completed",
    "failed",
    "unfail",
];
/// What its request reads, `none` where there is none.
const REQUESTS: [&str; 14] = [
    "none",
    "nosend",
    "unprocessed",
    "unsent",
    "sending",
    "unmined",
    "callback",
    "unconfirmed",
    "completed",
    "invalid",
    "doubleSpend",
    "failed",
    "unknown",
    "unfail",
];

/// One history of the kept file: its row there, its place in the row, and
/// what makes it.
#[derive(Clone)]
pub(super) struct History {
    pub(super) row: String,
    pub(super) at: usize,
    makes: Makes,
}

#[derive(Clone)]
enum Makes {
    Past {
        steps: &'static [Step],
        cell: (Door, &'static str, &'static str, &'static str),
        action: Arc<Subject>,
    },
    State {
        step: Step,
        strangers: bool,
        record: Record,
        word: &'static str,
        request: &'static str,
    },
}

impl History {
    /// An ended transaction beside a request that waits for its proof, as the
    /// first record of each act has it: a sample reads it under every act.
    pub(super) fn meets_an_end(&self) -> bool {
        let Makes::State {
            record,
            word: "failed",
            request: "unmined",
            ..
        } = &self.makes
        else {
            return false;
        };
        matches!(record, Record::Nothing)
            || (*record == Record::Proof && self.row.ends_with("refuted at the review"))
    }
}

/// From a state: a row for each act, transaction and record; in it a place
/// for each word of the row and of the request.
pub(super) fn states() -> Vec<History> {
    let mut all = Vec::new();
    for (name, step, records) in ACTS {
        for strangers in [false, true] {
            let parents = matches!(
                step,
                Step::AbortParent
                    | Step::AbortParentAgain
                    | Step::RefuseParent
                    | Step::RetireParent
                    | Step::CoinBack
                    | Step::LostAbort
                    | Step::LostWord(_)
                    | Step::LostReview
            );
            if strangers && parents {
                continue;
            }
            for record in records {
                let whose = if strangers { "a stranger's" } else { "its own" };
                let row = format!("{whose}, {record:?}: {name}");
                for (at, (word, request)) in ROWS
                    .into_iter()
                    .flat_map(|w| REQUESTS.map(|r| (w, r)))
                    .enumerate()
                {
                    let makes = Makes::State {
                        step,
                        strangers,
                        record: *record,
                        word,
                        request,
                    };
                    let row = row.clone();
                    all.push(History { row, at, makes });
                }
            }
        }
    }
    all
}

/// Past a door: for each chain the first cell of each outcome in `doors`,
/// the kept answers of the doors.
pub(super) async fn past(doors: &Outcomes, seeded: &Arc<Seeded>, folder: &Path) -> Vec<History> {
    let mut met = std::collections::BTreeSet::new();
    let mut all = Vec::new();
    for door in DOORS {
        for option in door.options() {
            let row = format!("{door:?}, {option}");
            let mut action = None;
            for (at, (word, bytes)) in requests().into_iter().enumerate() {
                if !met.insert(doors[&row][at].clone().unwrap()) {
                    continue;
                }
                if action.is_none() {
                    action = Some(Arc::new(signed(seeded, folder, door, option).await));
                }
                for (chain, steps) in CHAINS {
                    let makes = Makes::Past {
                        steps,
                        cell: (door, option, word, bytes),
                        action: action.clone().unwrap(),
                    };
                    let row = format!("{chain}: {row}");
                    all.push(History { row, at, makes });
                }
            }
        }
    }
    all
}

/// The history in the store of `s`: what each step left.
pub(super) async fn played(s: &Scene, seeded: &Seeded, history: &History) -> Vec<String> {
    match &history.makes {
        Makes::Past {
            steps,
            cell: at,
            action,
        } => {
            // What the door left is the doors' kept answer.
            cell(s, seeded, action, *at).await;
            let names = Names::new(seeded, action);
            s.with_headers().await;
            let mut said = Vec::new();
            for step in *steps {
                said.push(s.step(seeded, &names, action, *step).await);
            }
            said
        }
        Makes::State {
            step,
            strangers,
            record,
            word,
            request,
        } => {
            let of = if *strangers {
                seeded.strangers.clone()
            } else {
                s.act("noSend", false, false, seeded).await;
                subject_at(&s.store, "nosend", seeded).await
            };
            if *strangers && *word != "none" {
                s.says.lock().unwrap().post = Post::Down;
                // Held: nobody took it, and the answer says so.
                s.receive(&of, Claim::None).await.unwrap_err();
            }
            if !strangers && *word == "none" {
                s.forget(&of).await;
            }
            s.reads(&of, word, request, *record, seeded).await;
            s.with_headers().await;
            let names = Names::new(seeded, &of);
            vec![s.step(seeded, &names, &of, *step).await]
        }
    }
}

/// The action of the seeded store whose row reads `word`, not the named one.
async fn subject_at(store: &StorageSqlx, word: &str, seeded: &Seeded) -> Subject {
    let txid: String =
        sqlx::query_scalar("SELECT txid FROM transactions WHERE status = ? AND txid <> ?")
            .bind(word)
            .bind(&seeded.named)
            .fetch_one(store.writer())
            .await
            .unwrap();
    subject(store, &txid).await
}

/// A payment to anyone over a proven coin anyone may spend.
pub(super) fn a_strangers_payment() -> (String, Subject) {
    let spend = |txid: &str, vout, script: &str| {
        let mut input = TransactionInput::new(bsv_rs::Txid::from_hex(txid).unwrap(), vout);
        input.unlocking_script = Some(UnlockingScript::from_hex(script).unwrap());
        input
    };
    let pays = |satoshis, locking_script| TransactionOutput {
        satoshis: Some(satoshis),
        locking_script,
        change: false,
    };
    let coin = pays(1500, LockingScript::from_hex("7551").unwrap());
    let source = spend(&"00".repeat(32), 0xffff_ffff, "515151");
    let source = Transaction::with_params(1, vec![source], vec![coin], 0);
    let input = spend(&source.id(), 0, "51");
    let payment = pays(1000, common::other_lock());
    let payment = Transaction::with_params(1, vec![input], vec![payment], 0);
    let id = bsv_rs::Txid::from_hex(&source.id()).unwrap();
    let mut beef = Beef::new();
    let bump = beef.merge_bump(MerklePath::from_coinbase_txid(id, 700_500));
    beef.merge_raw_tx(source.to_binary(), Some(bump)).unwrap();
    let subject = Subject {
        txid: payment.id(),
        raw_tx: payment.to_binary(),
        input_beef: beef.to_binary().unwrap(),
    };
    (source.id(), subject)
}

/// Time passes in the store: every time of the two tables, and of a
/// request's history, `hours` earlier.
pub(super) async fn later(s: &Scene, hours: i64) {
    let format = "'%Y-%m-%dT%H:%M:%f+00:00'";
    for table in ["proven_tx_reqs", "transactions"] {
        s.run(&format!(
            "UPDATE {table} SET \
             created_at = strftime({format}, created_at, '-{hours} hours'), \
             updated_at = strftime({format}, updated_at, '-{hours} hours')"
        ))
        .await;
    }
    static TIME: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"20\d\d-\d\d-\d\dT[0-9:.]+(Z|\+00:00)").unwrap()
    });
    let all: Vec<(i64, String)> =
        sqlx::query_as("SELECT proven_tx_req_id, history FROM proven_tx_reqs")
            .fetch_all(s.store.writer())
            .await
            .unwrap();
    for (id, history) in all {
        let earlier = TIME.replace_all(&history, |time: &regex::Captures| {
            let time = chrono::DateTime::parse_from_rfc3339(&time[0]).unwrap();
            (time - chrono::Duration::hours(hours)).to_rfc3339()
        });
        sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE proven_tx_req_id = ?")
            .bind(earlier.as_ref())
            .bind(id)
            .execute(s.store.writer())
            .await
            .unwrap();
    }
}

impl Scene {
    async fn run(&self, sql: &str) {
        let done = sqlx::query(sqlx::AssertSqlSafe(sql));
        done.execute(self.store.writer()).await.unwrap();
    }

    /// The headers the store asks, every block up to the tip processed.
    async fn with_headers(&self) {
        let headers = Arc::new(Headers::new(&self.says));
        self.store.set_chain_tracker(headers).await;
        self.processed(TIP - 10).await;
    }

    async fn processed(&self, height: u32) {
        let store = &self.store;
        store.set_max_acceptable_proof_height(height).await.unwrap();
    }

    /// Nothing of `of` in the store, its coins free.
    async fn forget(&self, of: &Subject) {
        let own = format!(
            "(SELECT transaction_id FROM transactions WHERE txid = '{}')",
            of.txid
        );
        for sql in [
            format!("UPDATE outputs SET spendable = 1, spent_by = NULL WHERE spent_by IN {own}"),
            format!("DELETE FROM outputs WHERE transaction_id IN {own}"),
            format!("DELETE FROM tx_labels_map WHERE transaction_id IN {own}"),
            format!("DELETE FROM commissions WHERE transaction_id IN {own}"),
            format!("DELETE FROM tx_inputs WHERE txid = '{}'", of.txid),
            format!("DELETE FROM transactions WHERE txid = '{}'", of.txid),
        ] {
            self.run(&sql).await;
        }
    }

    /// The row of `of` in `word`, its request in `request`, with `record`.
    async fn reads(
        &self,
        of: &Subject,
        word: &str,
        request: &str,
        record: Record,
        seeded: &Seeded,
    ) {
        let txid = &of.txid;
        self.stand(of, request, "whole", seeded).await;
        self.run(&format!(
            "UPDATE transactions SET status = '{word}' WHERE txid = '{txid}'"
        ))
        .await;
        match record {
            Record::Nothing => {}
            Record::Taken => {
                self.run(&format!(
                    "INSERT INTO broadcast_seen (txid, provider, status) \
                     VALUES ('{txid}', 'arc', 'accepted')"
                ))
                .await;
            }
            Record::Proof | Record::Checked => {
                sqlx::query(
                    "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, \
                     merkle_path, raw_tx) VALUES (?1, ?2, 0, ?3, ?1, ?4, ?5)",
                )
                .bind(txid)
                .bind(MINED_AT)
                .bind("ab".repeat(32))
                .bind(mined(txid).to_binary().unwrap())
                .bind(&of.raw_tx)
                .execute(self.store.writer())
                .await
                .unwrap();
                for table in ["transactions", "proven_tx_reqs"] {
                    self.run(&format!(
                        "UPDATE {table} SET proven_tx_id = \
                         (SELECT proven_tx_id FROM proven_txs WHERE txid = '{txid}') \
                         WHERE txid = '{txid}'"
                    ))
                    .await;
                }
            }
        }
        if record == Record::Checked {
            self.run(&format!(
                "INSERT INTO proof_root_checks (txid, height, merkle_root) \
                 VALUES ('{txid}', {MINED_AT}, '{txid}')"
            ))
            .await;
        }
    }

    /// Another transaction spends the first coin of the parent, and this
    /// store checked its proof.
    async fn ancestor_loses_its_coin(&self, seeded: &Seeded) {
        let parent = subject(&self.store, &seeded.parent).await;
        let parent = Transaction::from_binary(&parent.raw_tx).unwrap();
        let coin = &parent.inputs()[0];
        let (source, vout) = (coin.source_txid.unwrap(), coin.source_output_index);
        let mut input = TransactionInput::new(source, vout);
        input.unlocking_script = Some(UnlockingScript::from_hex("51").unwrap());
        let output = TransactionOutput {
            satoshis: Some(900),
            locking_script: common::other_lock(),
            change: false,
        };
        let winner = Transaction::with_params(1, vec![input], vec![output], 0);
        let id = winner.id();
        sqlx::query(
            "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, \
             merkle_path, raw_tx) VALUES (?1, ?2, 0, ?3, ?1, ?4, ?5)",
        )
        .bind(&id)
        .bind(MINED_AT)
        .bind("cd".repeat(32))
        .bind(mined(&id).to_binary().unwrap())
        .bind(winner.to_binary())
        .execute(self.store.writer())
        .await
        .unwrap();
        self.run(&format!(
            "INSERT INTO proof_root_checks (txid, height, merkle_root) \
             VALUES ('{id}', {MINED_AT}, '{id}')"
        ))
        .await;
        self.run(&format!(
            "INSERT INTO tx_inputs (source_txid, source_vout, txid, vin) \
             VALUES ('{source}', {vout}, '{id}', 0)"
        ))
        .await;
    }

    /// The payment `of` presented to the wallet, output 0 into a basket.
    async fn receive(&self, of: &Subject, claim: Claim) -> bsv_rs::Result<String> {
        let mut beef = Beef::from_binary(&of.input_beef).unwrap();
        let bump = (claim != Claim::None).then(|| beef.merge_bump(mined(&of.txid)));
        beef.merge_raw_tx(of.raw_tx.clone(), bump).unwrap();
        let args = into_a_basket(&beef, &of.txid);
        let taken = self.wallet.internalize_action(args, Some(ORIGIN)).await;
        taken.map(|taken| format!("{taken:?}"))
    }

    async fn set(&self, post: Post, holds: bool, proof: bool, root: bool) {
        *self.says.lock().unwrap() = Says {
            post,
            holds,
            proof,
            root,
        };
    }

    async fn send(&self) -> String {
        later(self, 25).await;
        let sent = self.store.send_waiting_transactions(Duration::ZERO).await;
        format!(
            "{:?}",
            sent.map(|s| s.map(|s| (s.send_with_results, s.log)))
        )
    }

    /// The actions of the txid that are not ended, `most` of them, given up
    /// by reference.
    async fn give_up(&self, txid: &str, most: i64) -> String {
        let references: Vec<String> = sqlx::query_scalar(
            "SELECT reference FROM transactions WHERE txid = ? AND status <> 'failed' \
             ORDER BY transaction_id LIMIT ?",
        )
        .bind(txid)
        .bind(most)
        .fetch_all(self.store.writer())
        .await
        .unwrap();
        let mut said = Vec::new();
        for reference in references {
            let args = AbortActionArgs { reference };
            said.push(self.wallet.abort_action(args, Some(ORIGIN)).await);
        }
        format!("{said:?}")
    }

    async fn listed(&self, names: &Names) -> String {
        let yes = Some(true);
        let args = ListActionsArgs {
            labels: vec![],
            label_query_mode: None,
            include_labels: yes,
            include_inputs: yes,
            include_input_source_locking_scripts: yes,
            include_input_unlocking_scripts: None,
            include_outputs: yes,
            include_output_locking_scripts: None,
            limit: Some(100),
            offset: None,
            seek_permission: None,
        };
        let actions = self.wallet.list_actions(args, Some(ORIGIN)).await;
        let mut said = format!("{actions:?}");
        for basket in ["default", "received"] {
            for include in [
                OutputInclude::LockingScripts,
                OutputInclude::EntireTransactions,
            ] {
                let args = ListOutputsArgs {
                    basket: basket.to_string(),
                    tags: None,
                    tag_query_mode: None,
                    include: Some(include),
                    include_custom_instructions: yes,
                    include_tags: yes,
                    include_labels: yes,
                    limit: Some(100),
                    offset: None,
                    seek_permission: None,
                };
                said += &match self.wallet.list_outputs(args, Some(ORIGIN)).await {
                    Ok(o) => format!(
                        "\n{basket}: {} {:?} {}",
                        o.total_outputs,
                        o.outputs,
                        names.bytes(o.beef.as_deref())
                    ),
                    Err(e) => format!("\n{basket}: {e:?}"),
                };
            }
        }
        said
    }

    /// One act on what the store holds, and what it left.
    async fn step(&self, seeded: &Seeded, names: &Names, of: &Subject, step: Step) -> String {
        let (store, txid) = (&self.store, &of.txid);
        if matches!(
            step,
            Step::AbortParent | Step::AbortParentAgain | Step::RefuseParent | Step::RetireParent
        ) {
            // The parent on its way, taken by nobody.
            for (table, word) in [("transactions", "sending"), ("proven_tx_reqs", "unsent")] {
                self.run(&format!(
                    "UPDATE {table} SET status = '{word}' WHERE txid = '{}'",
                    seeded.parent
                ))
                .await;
            }
            self.run(&format!(
                "DELETE FROM broadcast_seen WHERE txid = '{}'",
                seeded.parent
            ))
            .await;
        }
        if matches!(step, Step::AbortParentAgain) {
            // Older than the row that stands: the first found by the txid.
            self.run(&format!(
                "INSERT INTO transactions (transaction_id, user_id, txid, raw_tx, status, \
                 reference, is_outgoing, satoshis, version, lock_time, description) \
                 SELECT 0, 1, txid, raw_tx, 'failed', 'given-up', 1, -1000, 1, 0, 'given up' \
                 FROM transactions WHERE txid = '{}'",
                seeded.parent
            ))
            .await;
        }
        if matches!(
            step,
            Step::CoinBack | Step::LostAbort | Step::LostWord(_) | Step::LostReview
        ) {
            self.ancestor_loses_its_coin(seeded).await;
        }
        if matches!(step, Step::CoinBack) {
            // Every coin it took, taken since by an action never signed.
            self.run(
                "INSERT INTO transactions (transaction_id, user_id, status, reference, \
                 is_outgoing, satoshis, version, lock_time, description) \
                 VALUES (900, 1, 'unsigned', 'taken-since', 1, -1000, 1, 0, 'taken since')",
            )
            .await;
            self.run(&format!(
                "UPDATE outputs SET spendable = 0, spent_by = 900 WHERE spent_by IN \
                 (SELECT transaction_id FROM transactions WHERE txid = '{txid}')"
            ))
            .await;
        }
        let before = self.rows().await;
        self.posts.lock().unwrap().clear();
        self.calls.lock().unwrap().clear();
        self.set(Post::Taken, false, false, true).await;
        let said = match step {
            Step::List => self.listed(names).await,
            Step::Abort | Step::LostAbort => self.give_up(txid, i64::MAX).await,
            Step::CoinBack => {
                let reference = "taken-since".to_string();
                let args = AbortActionArgs { reference };
                format!("{:?}", self.wallet.abort_action(args, Some(ORIGIN)).await)
            }
            Step::AbortFirst => self.give_up(txid, 1).await,
            Step::OtherBytes(tables, of) => {
                let txid = match of {
                    Of::Itself => txid,
                    Of::Parent => &seeded.parent,
                };
                for table in tables {
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "UPDATE {table} SET raw_tx = ? WHERE txid = ?"
                    )))
                    .bind(&seeded.strangers.raw_tx)
                    .bind(txid)
                    .execute(store.writer())
                    .await
                    .unwrap();
                }
                String::new()
            }
            Step::AbortNamed => self.give_up(&seeded.named, i64::MAX).await,
            Step::AbortParent | Step::AbortParentAgain => {
                self.give_up(&seeded.parent, i64::MAX).await
            }
            Step::RefuseParent => {
                let details = vec!["arc: a refusal".to_string()];
                let outcome = BroadcastOutcome::InvalidTx { details };
                let word = after_post(store, &seeded.parent, &outcome, &[]).await;
                let services = self.services();
                let retired =
                    store.retire_poisoned_chain(&services, &seeded.parent, "invalid", true);
                // Who a broadcaster may hold, said where there is one.
                format!("{word:?} {:?}", retired.await).replace(", left: []", "")
            }
            Step::RetireParent => {
                let services = self.services();
                let retired = store.retire_undeliverable_txid(&services, &seeded.parent, "invalid");
                format!("{:?}", retired.await)
            }
            Step::Received => {
                self.run(&format!(
                    "UPDATE transactions SET is_outgoing = 0 WHERE txid IN ('{txid}', '{}')",
                    seeded.named
                ))
                .await;
                String::new()
            }
            Step::Send(post) => {
                self.set(post, false, false, true).await;
                self.send().await
            }
            Step::SendHeld => {
                self.set(Post::Refused, true, false, true).await;
                self.send().await
            }
            Step::Offers => {
                self.set(Post::Refused, false, false, true).await;
                let mut said = Vec::new();
                for _ in 0..11 {
                    said.push(self.send().await);
                }
                said.join("\n")
            }
            Step::Proofs { found } => {
                self.set(Post::Taken, false, found, true).await;
                later(self, 25).await;
                self.processed(TIP - 9).await;
                format!("{:?}", store.synchronize_transaction_statuses().await)
            }
            Step::Reasks => {
                self.set(Post::Refused, false, false, true).await;
                let mut said = Vec::new();
                for block in 0..8 {
                    later(self, 25).await;
                    self.processed(TIP - 8 + block).await;
                    said.push(format!(
                        "{:?}",
                        store.synchronize_transaction_statuses().await
                    ));
                }
                said.join("\n")
            }
            Step::MarkUnfail => {
                self.run(
                    "UPDATE proven_tx_reqs SET status = 'unfail' \
                     WHERE status IN ('invalid', 'doubleSpend')",
                )
                .await;
                String::new()
            }
            Step::Unfail { found } => {
                self.set(Post::Taken, false, found, true).await;
                later(self, 25).await;
                format!("{:?}", store.un_fail().await)
            }
            Step::Review | Step::LostReview => {
                later(self, 25).await;
                let reviewed = MonitorStorage::review_status(store).await;
                let aged = store.abort_abandoned(Duration::from_secs(300)).await;
                format!("{reviewed:?} {aged:?}")
            }
            Step::ReviewRefuted => {
                self.set(Post::Taken, false, false, false).await;
                format!("{:?}", MonitorStorage::review_status(store).await)
            }
            Step::Upkeep => {
                later(self, 24 * 40).await;
                let compacted = store.compact_input_beefs().await;
                let params = PurgeParams {
                    max_age_days: 14,
                    purge_completed: true,
                    purge_failed: true,
                };
                let purged = MonitorStorage::purge_data(store, params).await;
                format!("{compacted:?} {purged:?}")
            }
            Step::Receive(claim) => {
                self.set(Post::Taken, false, false, claim != Claim::Refuted)
                    .await;
                if claim == Claim::Waits {
                    self.processed(MINED_AT - 1).await;
                }
                format!("{:?}", self.receive(of, claim).await)
            }
            Step::Demote => format!("{:?}", store.demote_stale_proof(txid).await),
            Step::Announce => format!("{:?}", store.announce_lost_proof(txid).await),
            Step::Word(door) | Step::LostWord(door) => {
                format!("{:?}", host_word(store, txid, door).await)
            }
        };
        let left = left(self, names, &before, Told::Said(said)).await;
        format!("{step:?}\n{left}")
    }

    /// The services of the wallet, for a call that is handed them.
    fn services(&self) -> Net {
        Net {
            inner: MockWalletServices::builder().post_beef_success().build(),
            headers: Headers::new(&self.says),
            says: self.says.clone(),
            posts: self.posts.clone(),
            calls: self.calls.clone(),
        }
    }
}
