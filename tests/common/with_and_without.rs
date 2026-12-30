//! THE ABORT WITH AND WITHOUT THE RECORD (#1094). A scene of the abort's
//! suite is run whole three times: with the record of what each service said
//! as its posts write it, with that key taken off every request as it is
//! written, and with one that says all a record can say put on every request.
//! What the scene checks holds each time, and every answer the abort gave in
//! it is the same, text for text.
//!
//! The key is taken off, or put on, by a trigger of the scene's own store, so
//! every road that writes a history is met, whichever it is.
#![allow(dead_code, unused_macros, unused_imports)]

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::fmt::Display;
use std::sync::{Arc, Mutex};

/// The three ways a scene is run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Record {
    AsWritten,
    TakenOff,
    SaysAll,
}

pub const RECORDS: [Record; 3] = [Record::AsWritten, Record::TakenOff, Record::SaysAll];

/// Every answer the abort gave in a scene, as text, in order.
#[derive(Clone, Default)]
pub struct Answers(Arc<Mutex<Vec<String>>>);

impl Answers {
    pub fn heard<T, E: Display>(&self, answer: &Result<T, E>) {
        let text = match answer {
            Ok(_) => "granted".to_string(),
            Err(refusal) => without_ids(&refusal.to_string()),
        };
        self.0.lock().unwrap().push(text);
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

thread_local! {
    static RECORD: Cell<Record> = const { Cell::new(Record::AsWritten) };
    static ANSWERS: RefCell<Answers> = RefCell::default();
}

/// Where the scene of this thread keeps its answers.
pub fn answers() -> Answers {
    ANSWERS.with_borrow(Clone::clone)
}

/// The abort of the scene on this thread answered so.
pub fn heard<T, E: Display>(answer: &Result<T, E>) {
    answers().heard(answer);
}

/// `text` with each id in it (made anew by each run) as one word.
fn without_ids(text: &str) -> String {
    let mut out = String::new();
    for word in text.split_inclusive(|c: char| !c.is_ascii_hexdigit()) {
        let hex = word.trim_end_matches(|c: char| !c.is_ascii_hexdigit());
        let id = hex.len() >= 64;
        out.push_str(if id { "<id>" } else { hex });
        out.push_str(&word[hex.len()..]);
    }
    out
}

/// A record that says all it can of a payment: every service refused it, has
/// it out now, and a node or a block holds it.
pub fn says_all() -> serde_json::Value {
    let at = "2026-12-29T09:00:00Z";
    let rival = "cc".repeat(32);
    let each = |name: &str| {
        let word = |kind: &str, word: &str| {
            serde_json::json!({
                "kind": kind, "at": at, "word": word, "code": 466,
                "text": "accepted by network, mined", "rivals": [rival],
            })
        };
        let service = serde_json::json!({
            "out": at,
            "postedAt": at,
            "firstRefusal": word("doubleSpend", "doubleSpend"),
            "last": word("seenByANode", "seenOnNetwork"),
            "lastTake": word("mined", "mined"),
        });
        (name.to_string(), service)
    };
    let services = ["Arcade", "ARC", "GorillaPool", "Bitails", "WhatsOnChain"];
    services.into_iter().map(each).collect()
}

/// Puts the way of this thread's scene on a new store, through its writer.
pub async fn on(writer: &sqlx::Pool<sqlx::Sqlite>) {
    let record = RECORD.get();
    let history = match record {
        Record::AsWritten => return,
        Record::TakenOff => "json_remove(new.history, '$.heard')".to_string(),
        Record::SaysAll => format!("json_set(new.history, '$.heard', json('{}'))", says_all()),
    };
    for (name, event) in [("i", "INSERT"), ("u", "UPDATE OF history")] {
        let trigger = format!(
            "CREATE TRIGGER heard_{name} AFTER {event} ON proven_tx_reqs
             WHEN json_valid(new.history) AND json_type(new.history) = 'object'
             BEGIN
                 UPDATE proven_tx_reqs SET history = {history}
                 WHERE proven_tx_req_id = new.proven_tx_req_id;
             END"
        );
        let made = sqlx::query(sqlx::AssertSqlSafe(trigger)).execute(writer);
        made.await.unwrap();
    }
}

/// `scene` run on this thread in the way `record`: the abort's answers in it.
pub fn run(record: Record, scene: fn()) -> Vec<String> {
    RECORD.set(record);
    answers().take();
    scene();
    RECORD.set(Record::AsWritten);
    answers().take()
}

/// Every scene of the file `source` gives the same answers in every way it is
/// run. `scenes` is all of them, by name: one added to the file and not here
/// fails.
pub fn the_same_each_time(source: &str, scenes: &[(&str, fn())]) {
    the_same_in_part(source, scenes, 0, 1);
}

/// The same of one of `parts` parts of the scenes, for a file whose scenes
/// take long: each part is a test of its own.
pub fn the_same_in_part(source: &str, scenes: &[(&str, fn())], part: usize, parts: usize) {
    let mut lines = source.lines();
    let mut in_the_file = BTreeSet::new();
    while let Some(line) = lines.next() {
        if line.trim().starts_with("#[tokio::test") {
            let name = lines.find_map(|line| line.trim().strip_prefix("async fn "));
            in_the_file.insert(name.unwrap().split('(').next().unwrap());
        }
    }
    let here: BTreeSet<&str> = scenes.iter().map(|(name, _)| *name).collect();
    assert_eq!(here, in_the_file, "every scene of the file, and no other");
    let mut count = 0;
    let mut wrong = Vec::new();
    let scenes: Vec<_> = scenes.iter().skip(part).step_by(parts).collect();
    for (name, scene) in &scenes {
        println!("scene {name}");
        let told = RECORDS.map(|record| {
            let mut answers = run(record, *scene);
            // A scene that cuts the store at each write in turn has one cut
            // more where the trigger of `on` writes too.
            answers.dedup_by(|a, b| a == b && a.ends_with("(code: 1811) cut"));
            answers
        });
        count += told[0].len();
        for (record, answers) in RECORDS.iter().zip(&told).skip(1) {
            if *answers != told[0] {
                wrong.push(format!(
                    "{name}, {record:?}: {answers:?}, not {:?}",
                    told[0]
                ));
            }
        }
    }
    println!(
        "{} scenes, {count} answers of the abort, the same with the record, \
         without it and with one that says all",
        scenes.len()
    );
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The scenes of a file, each by its name.
macro_rules! scenes {
    ($($scene:ident),+ $(,)?) => { &[$((stringify!($scene), $scene as fn())),+] };
}
pub(crate) use scenes;
