//! ONE SERVICE, TWO NAMES IN THE BROADCAST MEMORY (#1123). The chain services
//! write a word under the name of the provider's place in their list
//! (`TaalArcBeef`), a door under the name its result carries (`arcTaal`).
//!
//! Each history here is kept twice: the rows an earlier build of this line left
//! of it under both names, and what this build keeps of it heard under one. Each
//! reader of the memory is asked of both.

use std::collections::BTreeMap;

use chrono::{DateTime, SubsecRound, TimeDelta, Utc};

use super::StorageSqlx;
use crate::services::broadcast_memory::{accepted_by, BroadcastSeenRecord};
use crate::storage::sqlx::abort_action::stored_accepting_word;
use crate::storage::sqlx::end_record::{EndCause, Why};
use crate::storage::sqlx::ended_line::{end_on, With};
use crate::storage::sqlx::held_receipts::{
    first_node_word, held_on_its_bytes, node_or_proof_condition, record_take_on, was_taken,
    HELD_WORDS,
};
use crate::storage::sqlx::spends::built_on;
use crate::storage::{AuthId, WalletStorageReader, WalletStorageWriter};

/// Each service with two names: its place in the list, and its results' name.
const SERVICES: [(&str, &str); 3] = [
    ("TaalArcBeef", "arcTaal"),
    ("GorillaPoolArcBeef", "arcGorillaPool"),
    ("WhatsOnChain", "WoC"),
];

const KEY: &str = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Name {
    /// Its place in the list.
    Place,
    /// The one its results carry.
    Result,
    /// A kept word, under either.
    KeptPlace,
    KeptResult,
}
use Name::{KeptPlace, KeptResult, Place, Result as Given};

impl Name {
    fn of(self, (place, result): (&str, &str)) -> String {
        match self {
            Place => place.to_string(),
            Given => result.to_string(),
            KeptPlace => format!("kept:{place}"),
            KeptResult => format!("kept:{result}"),
        }
    }
}

/// What befell a payment: the words of one service, the first heard first, and
/// the rows left where they were heard under two names. A time is in minutes
/// before the test.
struct Case {
    what: &'static str,
    heard: &'static [(&'static str, i64)],
    rows: &'static [(Name, &'static str, i64)],
}

const CASES: [Case; 10] = [
    Case {
        what: "a take, then a node's word",
        heard: &[("accepted", 40), ("seen", 30)],
        rows: &[(Place, "accepted", 40), (Given, "seen", 30)],
    },
    Case {
        what: "a node's word, then a refusal",
        heard: &[("seen", 40), ("rejected", 30)],
        rows: &[(Given, "seen", 40), (Place, "rejected", 30)],
    },
    Case {
        what: "a take, then a refusal by the other name",
        heard: &[("accepted", 40), ("rejected", 30)],
        rows: &[(Place, "accepted", 40), (Given, "rejected", 30)],
    },
    Case {
        what: "a take twice",
        heard: &[("accepted", 40), ("accepted", 30)],
        rows: &[(Place, "accepted", 40), (Given, "accepted", 30)],
    },
    Case {
        what: "handed, then a take",
        heard: &[("handed", 40), ("accepted", 30)],
        rows: &[(Place, "handed", 40), (Given, "accepted", 30)],
    },
    Case {
        what: "a node's word twice",
        heard: &[("seen", 40), ("seen", 30)],
        rows: &[(Place, "seen", 40), (Given, "seen", 30)],
    },
    Case {
        what: "mined, then a refusal",
        heard: &[("mined", 40), ("rejected", 30)],
        rows: &[(Given, "mined", 40), (Place, "rejected", 30)],
    },
    Case {
        what: "a kept word under one name, the later under the other",
        heard: &[("seen", 50), ("unknown", 40), ("rejected", 30)],
        rows: &[
            (KeptResult, "seen", 50),
            (Given, "unknown", 40),
            (Place, "rejected", 30),
        ],
    },
    Case {
        what: "a kept word, then a node's word by the other name",
        heard: &[("seen", 50), ("rejected", 40), ("seen", 30)],
        rows: &[
            (KeptPlace, "seen", 50),
            (Place, "rejected", 40),
            (Given, "seen", 30),
        ],
    },
    Case {
        what: "a take, a double spend, a take",
        heard: &[("accepted", 50), ("doubleSpend", 40), ("accepted", 30)],
        rows: &[
            (KeptPlace, "accepted", 50),
            (Place, "doubleSpend", 40),
            (Given, "accepted", 30),
        ],
    },
];

/// Who reads the memory.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Reader {
    /// What a send to the service leaves out.
    LeftOut,
    /// What a send to the service does not ask about again.
    NotAskedAgain,
    /// The service's latest word.
    StatusOf,
    /// The words that count for the service.
    RecordsFor,
    /// Every service's latest word: a host counts the services by it.
    RecordsOfAll,
    SeenByAny,
    /// The evidence that another than the refusing service holds it.
    Evidence,
    /// What the proof pass's schedule runs from.
    Reasks,
    /// The services' last words, in the record of an end.
    EndRecord,
    /// The word by which an abort is refused.
    AbortWord,
    SentStanding,
    ReceivedStanding,
    /// The conditions a received payment is taken, held and spent by.
    Conditions,
    /// The order of two payments that share a coin.
    FirstNodeWord,
}

impl Reader {
    fn asks_by_name(self) -> bool {
        use Reader::*;
        matches!(
            self,
            LeftOut | NotAskedAgain | StatusOf | RecordsFor | Evidence
        )
    }
}

struct Payment {
    txid: String,
    /// The user's own, and a received one.
    id: i64,
    request: i64,
    reference: String,
}

struct Scene {
    store: StorageSqlx,
    user_id: i64,
    /// What the minutes are counted back from.
    at: DateTime<Utc>,
}

impl Scene {
    async fn new() -> Self {
        let store = StorageSqlx::in_memory().await.unwrap();
        store.migrate("one-name", &"0".repeat(64)).await.unwrap();
        store.make_available().await.unwrap();
        let (user, _) = store.find_or_insert_user(KEY).await.unwrap();
        Self {
            store,
            user_id: user.user_id,
            at: Utc::now().trunc_subsecs(0),
        }
    }

    async fn run(&self, sql: &str, binds: &[&str]) -> i64 {
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        for bind in binds {
            query = query.bind(*bind);
        }
        let done = query.execute(self.store.writer()).await.unwrap();
        done.last_insert_rowid()
    }

    /// A payment that waits: the wallet's own, or `received`.
    async fn payment(&self, received: bool, contested: bool) -> Payment {
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions")
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        let txid = format!("{:064x}", n + 0xabc);
        let reference = format!("payment {n}");
        let id = self
            .run(
                &format!(
                    "INSERT INTO transactions (user_id, txid, status, reference, description, \
                     satoshis, version, lock_time, is_outgoing, created_at, updated_at) VALUES \
                     ({}, ?, 'sending', ?, 'a payment', 0, 1, 0, {}, CURRENT_TIMESTAMP, \
                     CURRENT_TIMESTAMP)",
                    self.user_id,
                    i32::from(!received)
                ),
                &[&txid, &reference],
            )
            .await;
        let word = if received { "unmined" } else { "sending" };
        let request = self
            .run(
                "INSERT INTO proven_tx_reqs (txid, status, history, raw_tx) VALUES (?, ?, '{}', X'00')",
                &[&txid, word],
            )
            .await;
        if contested {
            self.run(
                "INSERT INTO monitor_events (event, details) \
                 VALUES ('inputHeldByAnother', json_object('transactionId', CAST(? AS INTEGER)))",
                &[&id.to_string()],
            )
            .await;
        }
        Payment {
            txid,
            id,
            request,
            reference,
        }
    }

    fn time(&self, minutes: i64) -> String {
        let time = self.at - TimeDelta::minutes(minutes);
        time.format("%Y-%m-%d %H:%M:%S").to_string()
    }

    /// The rows an earlier build left under two names.
    async fn leave(&self, txid: &str, service: (&str, &str), rows: &[(Name, &str, i64)]) {
        for (name, word, minutes) in rows {
            self.run(
                "INSERT INTO broadcast_seen (txid, provider, status, seen_at) VALUES (?, ?, ?, ?)",
                &[txid, &name.of(service), word, &self.time(*minutes)],
            )
            .await;
        }
    }

    /// The same words as this build keeps them, each heard by one name.
    async fn hear(&self, txid: &str, (place, _): (&str, &str), heard: &[(&str, i64)]) {
        for (word, minutes) in heard {
            let heard = self.store.record_broadcast_status(txid, place, word);
            heard.await.unwrap();
            // A time of this minute is the word's own.
            self.run(
                "UPDATE broadcast_seen SET seen_at = ?1 WHERE txid = ?2 AND seen_at >= ?3",
                &[&self.time(*minutes), txid, &self.time(0)],
            )
            .await;
        }
    }

    fn minutes(&self, at: DateTime<Utc>) -> i64 {
        (self.at - at).num_minutes()
    }

    fn told(&self, mut records: Vec<BroadcastSeenRecord>) -> String {
        records.sort_by(|a, b| a.provider.cmp(&b.provider));
        let told = records
            .iter()
            .map(|r| format!("{} {} {}", r.provider, r.status, self.minutes(r.seen_at)));
        told.collect::<Vec<_>>().join(", ")
    }

    async fn ask(&self, reader: Reader, of: &Payment, name: &str) -> String {
        let (store, txids) = (&self.store, std::slice::from_ref(&of.txid));
        let mut conn = store.pool().acquire().await.unwrap();
        match reader {
            Reader::LeftOut => {
                let seen = store.broadcast_seen_for(name, txids).await.unwrap();
                format!("{}", seen.len())
            }
            Reader::NotAskedAgain => {
                let records = store.broadcast_records(Some(name), txids).await.unwrap();
                format!("{}", accepted_by(name, &records).len())
            }
            Reader::StatusOf => {
                let record = store.broadcast_status_of(&of.txid, name).await.unwrap();
                self.told(record.into_iter().collect())
            }
            Reader::RecordsFor => {
                self.told(store.broadcast_records(Some(name), txids).await.unwrap())
            }
            Reader::RecordsOfAll => self.told(store.broadcast_records(None, txids).await.unwrap()),
            Reader::SeenByAny => {
                format!("{}", store.broadcast_seen_any(txids).await.unwrap().len())
            }
            Reader::Evidence => {
                let mut told = Vec::new();
                for refusing in [None, Some(name)] {
                    for accepted_counts in [false, true] {
                        let holds = store.memory_holds(&of.txid, refusing, accepted_counts);
                        told.push(holds.await);
                    }
                }
                format!("{told:?}")
            }
            Reader::Reasks => {
                let mut taken = store.taken_and_unproven().await.unwrap();
                let (from, seen_by) = taken.remove(&of.request).unwrap();
                format!("{:?} {seen_by:?}", from.map(|at| self.minutes(at)))
            }
            Reader::EndRecord => {
                drop(conn);
                let mut tx = store.write_tx().await.unwrap();
                let mut line = built_on(&mut tx, &[of.id]).await.unwrap();
                let why = Why::of(EndCause::Retired);
                end_on(store, &mut tx, &mut line, &[of.id], With::All, why, self.at)
                    .await
                    .unwrap();
                let words: Option<String> = sqlx::query_scalar(
                    "SELECT end_detail ->> '$.words' FROM action_records WHERE transaction_id = ?",
                )
                .bind(of.id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
                super::commit(tx).await.unwrap();
                words.unwrap_or_default()
            }
            Reader::AbortWord => {
                let word = stored_accepting_word(&mut conn, &of.txid).await.unwrap();
                format!("{word:?}")
            }
            Reader::SentStanding => {
                let auth = AuthId::with_user_id(KEY, self.user_id);
                let standing = store.sent_standing(&auth, &of.reference).await.unwrap();
                let standing = standing.unwrap();
                format!(
                    "{:?} {:?} {:?} {:?}",
                    standing.state, standing.may, standing.because, standing.services
                )
            }
            Reader::ReceivedStanding => {
                let auth = AuthId::with_user_id(KEY, self.user_id);
                let standing = store.received_standing(&auth, &of.txid).await.unwrap();
                format!("{standing:?}")
            }
            Reader::Conditions => {
                let node = format!("SELECT {}", node_or_proof_condition("?1"));
                let node: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(node))
                    .bind(&of.txid)
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap();
                let taken = was_taken(&mut conn, &of.txid).await.unwrap();
                let held = held_on_its_bytes(&mut conn, &of.txid).await.unwrap();
                format!("a node {node}, taken {taken}, on its bytes {held}")
            }
            Reader::FirstNodeWord => {
                let first = format!("SELECT {}", first_node_word("?1"));
                let first: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(first))
                    .bind(&of.txid)
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap();
                let minutes = first.map(|first| (self.at.timestamp() - first) / 60);
                format!("{minutes:?}")
            }
        }
    }
}

/// The cases in which `reader` answers otherwise of a store that holds a
/// service under two names than of one with the same words under one.
async fn differs(reader: Reader) -> Vec<&'static str> {
    let scene = Scene::new().await;
    let received = matches!(
        reader,
        Reader::Reasks | Reader::ReceivedStanding | Reader::Conditions
    );
    let contested = reader == Reader::FirstNodeWord;
    let mut differs = Vec::new();
    for case in &CASES {
        let mut told = Vec::new();
        for service in SERVICES {
            let one = scene.payment(received, contested).await;
            scene.hear(&one.txid, service, case.heard).await;
            let two = scene.payment(received, contested).await;
            scene.leave(&two.txid, service, case.rows).await;
            let right = scene.ask(reader, &one, service.0).await;
            for name in [service.0, service.1] {
                if name == service.1 && !reader.asks_by_name() {
                    continue;
                }
                let got = scene.ask(reader, &two, name).await;
                if got != right {
                    told.push(format!("by {name}: {got} | one name: {right}"));
                }
            }
        }
        if !told.is_empty() {
            println!("{reader:?}: {}: {}", case.what, told[0]);
            differs.push(case.what);
        }
    }
    differs
}

macro_rules! of_each_reader {
    ($($test:ident: $reader:ident, $differs:expr;)*) => {$(
        #[tokio::test]
        async fn $test() {
            let recorded: &[&str] = &$differs;
            assert_eq!(differs(Reader::$reader).await, recorded);
        }
    )*};
}

// The cases each reader answers otherwise of, as the store stands.
of_each_reader! {
    recorded_what_a_send_leaves_out: LeftOut, ["a take, then a node's word", "a node's word, then a refusal", "mined, then a refusal", "a kept word, then a node's word by the other name"];
    recorded_what_a_send_does_not_ask_again: NotAskedAgain, ["a take, then a node's word", "a take, then a refusal by the other name", "handed, then a take", "a take, a double spend, a take"];
    recorded_the_latest_word_of_a_service: StatusOf, CASES.map(|case| case.what);
    recorded_the_words_that_count_for_a_service: RecordsFor, CASES.map(|case| case.what);
    recorded_the_latest_words_of_all: RecordsOfAll, CASES.map(|case| case.what);
    recorded_what_any_service_has_seen: SeenByAny, ["a node's word, then a refusal"];
    recorded_the_evidence_of_another_holder: Evidence, ["a take, then a node's word", "a node's word, then a refusal", "a take, then a refusal by the other name", "a take twice", "handed, then a take", "a node's word twice", "mined, then a refusal", "a kept word, then a node's word by the other name", "a take, a double spend, a take"];
    recorded_what_the_reask_schedule_runs_from: Reasks, ["a take, then a node's word", "a node's word, then a refusal", "a take, then a refusal by the other name", "a node's word twice", "a kept word, then a node's word by the other name", "a take, a double spend, a take"];
    recorded_the_last_words_in_an_end_record: EndRecord, CASES.map(|case| case.what);
    recorded_the_word_that_refuses_an_abort: AbortWord, ["a take, then a node's word", "a node's word, then a refusal", "handed, then a take", "mined, then a refusal", "a kept word under one name, the later under the other"];
    recorded_where_a_sent_payment_stands: SentStanding, [];
    recorded_where_a_received_payment_stands: ReceivedStanding, [];
    recorded_the_conditions_of_a_received_payment: Conditions, [];
    recorded_when_a_node_first_had_it: FirstNodeWord, [];
}

/// The rows of `txid`, by their names.
async fn rows(store: &StorageSqlx, txid: &str) -> BTreeMap<String, String> {
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT provider, status FROM broadcast_seen WHERE txid = ?")
            .bind(txid)
            .fetch_all(store.pool())
            .await
            .unwrap();
    rows.into_iter().collect()
}

/// One post, whose take the chain services write and then the door does.
#[tokio::test]
async fn recorded_one_post_leaves_two_rows_of_a_service() {
    let scene = Scene::new().await;
    for (place, result) in SERVICES {
        let of = scene.payment(true, false).await;
        let txids = std::slice::from_ref(&of.txid);
        let memory = scene.store.sqlx_broadcast_memory();
        use crate::services::BroadcastMemory;
        let services = memory.record_broadcast_seen_many(place, "seen", txids);
        services.await.unwrap();
        let mut tx = scene.store.write_tx().await.unwrap();
        record_take_on(&mut tx, &of.txid, result, "seen")
            .await
            .unwrap();
        super::commit(tx).await.unwrap();
        let kept = rows(&scene.store, &of.txid).await;
        let both = [place, result].map(|name| (name.to_string(), "seen".to_string()));
        assert_eq!(kept, both.into());
    }
}

/// Every word, heard next by either name of a service kept under two.
#[tokio::test]
async fn recorded_the_next_word_beside_two_names() {
    let scene = Scene::new().await;
    let service = SERVICES[0];
    let (mut asked, mut differ) = (0, 0);
    for case in &CASES {
        for word in [
            "handed",
            "accepted",
            "seen",
            "mined",
            "unknown",
            "rejected",
            "doubleSpend",
        ] {
            let one = scene.payment(false, false).await;
            scene.hear(&one.txid, service, case.heard).await;
            scene.hear(&one.txid, service, &[(word, 0)]).await;
            let right = scene.ask(Reader::RecordsOfAll, &one, service.0).await;
            for name in [service.0, service.1] {
                let two = scene.payment(false, false).await;
                scene.leave(&two.txid, service, case.rows).await;
                scene.hear(&two.txid, (name, ""), &[(word, 0)]).await;
                let got = scene.ask(Reader::RecordsOfAll, &two, service.0).await;
                asked += 1;
                if got != right {
                    println!("{}, then {word} by {name}: {got} | {right}", case.what);
                    differ += 1;
                }
                // No word that it has the payment is lost.
                let held = |kept: BTreeMap<String, String>| {
                    let held = |word: &String| HELD_WORDS.contains(&format!("'{word}'"));
                    kept.values().any(held)
                };
                let one_holds = held(rows(&scene.store, &one.txid).await);
                let two_holds = held(rows(&scene.store, &two.txid).await);
                assert!(two_holds || !one_holds, "{}, then {word}", case.what);
            }
        }
    }
    assert_eq!((asked, differ), (140, 140));
}
