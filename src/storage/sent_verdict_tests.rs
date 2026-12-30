//! A REFUSAL AND A FAULT ARE NEVER ONE ANSWER: over every surface on which
//! ARC or Arcade speaks of a transaction, what a host ends a payment on
//! (`is_definitive_rejection`) beside the kind a person is shown.
//!
//! The answers come from tables in the process (`LoopbackTable`), read by the
//! crate's own clients.

use std::collections::{BTreeMap, HashSet};
use std::sync::Mutex;

use serde_json::{json, Value};

use super::*;
use crate::services::already_known_tests::one;
use crate::services::provider_entry_tests::{bundle, spending, Bundle};
use crate::services::providers::arcade::Arcade;
use crate::services::providers::http_client::{
    share_clients_on_this_thread, LoopbackAnswer, LoopbackTable,
};
use crate::services::{Arc, Holding, PostTxResultForTxid};
use crate::storage::broadcast::is_definitive_rejection;

const HOST: &str = "broadcaster.test";

/// Where a broadcaster speaks of a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Surface {
    /// Arcade's 2xx to `POST /tx`.
    ArcadePost,
    /// Arcade's document of a member of a batch it accepted.
    ArcadeMember,
    /// ARC's 2xx to `POST /v1/tx`.
    ArcPost,
    /// An item with a word, of ARC's answer to `POST /v1/txs`.
    ArcItem,
    /// ARC's document of another transaction the post named, asked after it.
    ArcOther,
    /// Arcade's HTTP refusal of `POST /tx`.
    ArcadeRefusal,
    /// ARC's HTTP refusal of `POST /v1/tx`.
    ArcRefusal,
    /// An item with no word but an error, of ARC's answer to `/v1/txs`.
    ArcItemError,
    /// ARC's HTTP refusal of a whole batch, which names no transaction.
    ArcBatch,
    /// The same, naming the subject.
    ArcBatchNamed,
    /// Arcade's 2xx to `POST /tx`, naming the other transaction that the post
    /// named, which was proven and not sent.
    ArcadeNamesOther,
    /// ARC's 2xx to `POST /v1/tx`, naming the other one that the post named.
    ArcNamesOther,
    /// ARC's 2xx to the full bundle, sent after a batch it refused whole.
    ArcPostAfterBatch,
    /// Arcade's answer to `POST /txs`, no 2xx, or a 2xx that is no document.
    ArcadeBatch,
    /// ARC's HTTP refusal of the full bundle, sent after a batch it refused
    /// whole.
    ArcRefusalAfterBatch,
    /// The same, sent after a batch whose item holds the subject as an orphan.
    ArcRefusalAfterOrphan,
}
use Surface::{
    ArcBatch, ArcBatchNamed, ArcItem, ArcItemError, ArcNamesOther, ArcOther, ArcPost,
    ArcPostAfterBatch, ArcRefusal, ArcRefusalAfterBatch, ArcRefusalAfterOrphan, ArcadeBatch,
    ArcadeMember, ArcadeNamesOther, ArcadePost, ArcadeRefusal,
};

const WORDS: [Surface; 8] = [
    ArcadePost,
    ArcadeMember,
    ArcPost,
    ArcItem,
    ArcOther,
    ArcadeNamesOther,
    ArcNamesOther,
    ArcPostAfterBatch,
];
const REFUSALS: [Surface; 8] = [
    ArcadeRefusal,
    ArcRefusal,
    ArcItemError,
    ArcBatch,
    ArcBatchNamed,
    ArcadeBatch,
    ArcRefusalAfterBatch,
    ArcRefusalAfterOrphan,
];

/// The reason fields of a body, and what each says.
type Why = &'static [(&'static str, &'static str)];

/// One answer: `http` its status (of an item with an error, the item's), and
/// what its body says.
#[derive(Debug, Clone, Copy)]
struct Answer {
    on: Surface,
    http: u16,
    word: Option<&'static str>,
    code: Option<u16>,
    /// The fields that say why, and what each says.
    why: Why,
}

const LATE: &str = "BEEF verification timed out";
const RANGE: &str = "lock time out of range";

/// What a body may say beside its word and its code: the first five beside
/// every answer, the rest beside a refusal, in each field a reason stands in
/// and in two of them at once.
const WHY: [Why; 13] = [
    &[],
    &[("extraInfo", "why")],
    &[("extraInfo", LATE)],
    &[("title", "Timeout")],
    &[("extraInfo", RANGE)],
    &[("detail", "why")],
    &[("detail", LATE)],
    &[("detail", RANGE)],
    &[("title", RANGE)],
    &[("detail", "why"), ("title", RANGE)],
    &[("detail", "why"), ("extraInfo", RANGE)],
    &[("detail", RANGE), ("title", "Timeout")],
    &[("detail", "why"), ("extraInfo", LATE)],
];
const BESIDE_A_WORD: usize = 5;
/// A body that is no document: what it says, whole.
const PLAIN: [Why; 3] = [&[("", "why")], &[("", LATE)], &[("", RANGE)]];

fn every_answer() -> Vec<Answer> {
    let mut all = Vec::new();
    let codes = [None, Some(0), Some(200), Some(400), Some(422), Some(500)];
    let codes = codes.into_iter().chain((459..=477).map(Some));
    for code in codes {
        for &why in &WHY[..BESIDE_A_WORD] {
            for on in WORDS {
                for word in [
                    "REJECTED",
                    "rejected",
                    "INVALID",
                    "MALFORMED",
                    "DOUBLE_SPEND_ATTEMPTED",
                    "RECEIVED",
                    "SEEN_ON_NETWORK",
                    "UNKNOWN",
                    "MINED_IN_STALE_BLOCK",
                    "NEVER_HEARD_OF",
                ] {
                    let (http, word) = (200, Some(word));
                    all.push(Answer {
                        on,
                        http,
                        word,
                        code,
                        why,
                    });
                }
            }
        }
    }
    let https = [400, 401, 404, 409, 413, 422, 429, 500, 503];
    for http in https.into_iter().chain(460..=476) {
        for code in [
            None,
            Some(0),
            Some(400),
            Some(465),
            Some(469),
            Some(475),
            Some(476),
            Some(503),
        ]
        .into_iter()
        .chain([Some(http)])
        {
            for why in WHY {
                for on in REFUSALS {
                    // An error item's status is its code; with a word it is
                    // an item with a word. Batches that ARC does not serve,
                    // or could not read, are posted again as one.
                    let item = on == ArcItemError;
                    if (item && (code != Some(http) || http == 400))
                        || (matches!(on, ArcBatch | ArcBatchNamed) && matches!(http, 400 | 404))
                    {
                        continue;
                    }
                    for word in [None, Some("REJECTED"), Some("INVALID"), Some("UNKNOWN")] {
                        if !(item && word.is_some()) {
                            all.push(Answer {
                                on,
                                http,
                                word,
                                code,
                                why,
                            });
                        }
                    }
                }
            }
        }
    }
    // A body that is no document, of a refusal; and of Arcade's 2xx.
    let refusals = https.into_iter().chain(460..=476);
    let plain = [ArcadeRefusal, ArcRefusal, ArcBatch]
        .into_iter()
        .chain([ArcadeBatch, ArcRefusalAfterBatch, ArcRefusalAfterOrphan])
        .flat_map(|on| refusals.clone().map(move |http| (on, http)))
        .filter(|(on, http)| *on != ArcBatch || !matches!(http, 400 | 404))
        .chain([(ArcadePost, 202), (ArcadeBatch, 202)]);
    for (on, http) in plain {
        for why in PLAIN {
            all.push(Answer {
                on,
                http,
                word: None,
                code: None,
                why,
            });
        }
    }
    all
}

/// The bundles the answers are about.
struct Sent {
    one: (Vec<u8>, String),
    two: Bundle,
    /// A proven one and its child, unproven: the BEEF, and their ids.
    pair: (Vec<u8>, [String; 2]),
    /// Four in a line, the first proven: the BEEF, and their ids.
    line: (Vec<u8>, Vec<String>),
}

impl Sent {
    fn new() -> Self {
        let parent = spending(&"11".repeat(32), 5_000);
        let mut beef = bsv_rs::transaction::Beef::new();
        let path = bsv_rs::transaction::MerklePath::from_coinbase_txid(parent.txid(), 800_000);
        let bump = beef.merge_bump(path);
        beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
        let child = spending(&parent.id(), 4_500);
        let mut pair = beef.clone();
        pair.merge_raw_tx(child.to_binary(), None).unwrap();
        let pair = (pair.to_binary().unwrap(), [parent.id(), child.id()]);
        let mut ids = vec![parent.id()];
        for satoshis in [4_500, 4_000, 3_500] {
            let tx = spending(ids.last().unwrap(), satoshis);
            beef.merge_raw_tx(tx.to_binary(), None).unwrap();
            ids.push(tx.id());
        }
        let (alone, txid, _) = one();
        Self {
            one: (alone, txid),
            two: bundle(),
            pair,
            line: (beef.to_binary().unwrap(), ids),
        }
    }

    /// What the crate's client makes of `answer`: its whole result, the
    /// transactions the post named, and the one the answer is about.
    async fn hear(&self, answer: &Answer) -> (PostBeefResult, Vec<String>, String) {
        let on = answer.on;
        let about = match on {
            ArcadePost | ArcadeRefusal | ArcPost | ArcRefusal => &self.one.1,
            ArcadeMember => &self.two.t,
            ArcOther | ArcNamesOther => &self.two.a,
            ArcadeNamesOther => &self.pair.1[0],
            ArcadeBatch => &self.two.t,
            ArcItem
            | ArcItemError
            | ArcBatch
            | ArcBatchNamed
            | ArcPostAfterBatch
            | ArcRefusalAfterBatch
            | ArcRefusalAfterOrphan => &self.line.1[3],
        };
        let named = match on {
            ArcOther | ArcNamesOther => vec![about.clone(), self.two.t.clone()],
            ArcadeNamesOther => self.pair.1.to_vec(),
            _ => vec![about.clone()],
        };
        let mut body = json!({});
        let whole = matches!(on, ArcBatch | ArcadeBatch);
        if !(whole || answer.of_one() && REFUSALS.contains(&on)) {
            body["txid"] = json!(about);
        }
        for (field, value) in [
            ("txStatus", answer.word.map(Value::from)),
            ("status", answer.code.map(Value::from)),
        ] {
            if let Some(value) = value {
                body[field] = value;
            }
        }
        for (field, why) in answer.why {
            body[field] = json!(why);
        }
        let says = match answer.why {
            [("", page)] => LoopbackAnswer::status(answer.http, *page),
            _ => LoopbackAnswer::json(answer.http, &body),
        };
        let table = LoopbackTable::new();
        let url = format!("http://{HOST}");
        if answer.arcade() {
            if on == ArcadeBatch {
                table.on("POST", HOST, "/txs", says);
            } else if on == ArcadeMember {
                let batch = json!({"duplicates": 0, "submitted": 2, "total": 2});
                table.on("POST", HOST, "/txs", LoopbackAnswer::json(202, &batch));
                table.on("GET", HOST, &format!("/tx/{about}"), says);
            } else {
                table.on("POST", HOST, "/tx", says);
            }
            let beef = match on {
                ArcadeMember | ArcadeBatch => &self.two.beef,
                ArcadeNamesOther => &self.pair.0,
                _ => &self.one.0,
            };
            let arcade = table.building(|| Arcade::new(url, None, None)).unwrap();
            let result = arcade.post_beef(beef, &named).await;
            return (result.unwrap(), named, about.clone());
        }
        let arc = table.building(|| Arc::new(url, None, None)).unwrap();
        let taken = |txid: &str| json!({"txid": txid, "txStatus": "SEEN_ON_NETWORK"});
        let result = match on {
            ArcPost | ArcRefusal => {
                table.on("POST", HOST, "/v1/tx", says);
                arc.post_beef(&self.one.0, &named).await
            }
            ArcNamesOther => {
                table.on("POST", HOST, "/v1/tx", says);
                // Asked by its id, it does not have the one sent.
                let gone = LoopbackAnswer::json(404, &json!({}));
                table.on("GET", HOST, &format!("/v1/tx/{}", self.two.t), gone);
                arc.post_beef(&self.two.beef, &named).await
            }
            ArcOther => {
                let took = LoopbackAnswer::json(200, &taken(&self.two.t));
                table.on("POST", HOST, "/v1/tx", took);
                table.on("GET", HOST, &format!("/v1/tx/{about}"), says);
                arc.post_beef(&self.two.beef, &named).await
            }
            _ => {
                // The first unproven one is held there: two are sent.
                let batch =
                    |item: Value| LoopbackAnswer::json(200, &json!([taken(&self.line.1[2]), item]));
                match on {
                    ArcBatch | ArcBatchNamed => table.on("POST", HOST, "/v1/txs", says),
                    ArcItem | ArcItemError => table.on("POST", HOST, "/v1/txs", batch(body)),
                    _ => {
                        // Refused for what reads as a missing parent: the
                        // full bundle is sent after it.
                        let first = if on == ArcRefusalAfterOrphan {
                            batch(json!({"txid": about, "txStatus": "SEEN_IN_ORPHAN_MEMPOOL"}))
                        } else {
                            LoopbackAnswer::json(462, &json!({"detail": "missing inputs"}))
                        };
                        table.on("POST", HOST, "/v1/txs", first);
                        table.on("POST", HOST, "/v1/tx", says)
                    }
                };
                let has = HashSet::from([self.line.1[1].clone()]);
                let sent = arc.post_beef_seen(&self.line.0, &named, &has).await;
                sent.map(|(result, _)| result)
            }
        };
        (result.unwrap(), named, about.clone())
    }
}

/// The one entry of `result` about `txid`.
fn entry<'a>(result: &'a PostBeefResult, txid: &str) -> &'a PostTxResultForTxid {
    let mut mine = result.txid_results.iter().filter(|r| r.txid == txid);
    let entry = mine
        .next()
        .unwrap_or_else(|| panic!("no entry: {result:?}"));
    assert!(mine.next().is_none(), "two entries: {result:?}");
    entry
}

impl Answer {
    fn arcade(&self) -> bool {
        matches!(
            self.on,
            ArcadePost | ArcadeMember | ArcadeRefusal | ArcadeNamesOther | ArcadeBatch
        )
    }

    /// Is it the HTTP refusal of a request about one transaction?
    fn of_one(&self) -> bool {
        matches!(
            self.on,
            ArcadeRefusal | ArcRefusal | ArcRefusalAfterBatch | ArcRefusalAfterOrphan
        )
    }

    /// Does its word refuse, in the vocabulary of its service?
    fn word_refuses(&self) -> bool {
        self.word.is_some_and(|word| {
            word.eq_ignore_ascii_case("REJECTED")
                || (!self.arcade() && ["INVALID", "MALFORMED"].contains(&word))
        })
    }

    /// Does a field of it, whichever, tell of a timeout?
    fn late(&self) -> bool {
        self.why
            .iter()
            .any(|(_, why)| [LATE, "Timeout"].contains(why))
    }

    /// Was it a definitive rejection before the faults below were told from
    /// one? As recorded over every answer of [`every_answer`] from the
    /// version before.
    fn was_definitive(&self) -> bool {
        if WORDS.contains(&self.on) {
            let conflict = self.arcade() && self.word == Some("DOUBLE_SPEND_ATTEMPTED");
            return conflict || self.word_refuses();
        }
        // Arcade's batch says of nobody that it is refused.
        if self.on == ArcadeBatch {
            return false;
        }
        let code = matches!(self.http, 422 | 460..=469 | 471..=473);
        if self.arcade() {
            return code || (self.http == 400 && self.code != Some(476));
        }
        code && !(self.http == 469 && self.read_as_late())
    }

    /// Did the version before read its text as a timeout under 469? It read
    /// the whole body, but of an item its `detail` alone, else its `title`,
    /// else its `extraInfo`; and a range in it as a timeout.
    fn read_as_late(&self) -> bool {
        let says = |field: &str| self.why.iter().find(|(name, _)| *name == field);
        let read = ["detail", "title", "extraInfo"].into_iter().find_map(says);
        let read = if self.on == ArcItemError {
            read.map(std::slice::from_ref).unwrap_or_default()
        } else {
            self.why
        };
        read.iter().any(|(_, why)| *why != "why")
    }

    /// Was it a fault for a range that was read as a timeout, and is it the
    /// refusal it states now?
    fn is_a_verdict_now(&self) -> bool {
        !(self.arcade() || self.on == ArcBatch || WORDS.contains(&self.on))
            && self.http == 469
            && !self.late()
            && !self.was_definitive()
    }

    /// Which of the faults it is now; the whole list.
    fn moved(&self) -> Option<&'static str> {
        if !self.was_definitive() || WORDS.contains(&self.on) || self.word_refuses() {
            // A batch refused whole says of nobody that it is refused.
            let whole = self.on == ArcBatch && self.was_definitive();
            return whole.then_some("K4");
        }
        if self.late() {
            return Some("K1");
        }
        if self.on == ArcBatch {
            return Some("K4");
        }
        if !self.arcade() {
            return None;
        }
        if self.http != 400 {
            return Some("K3");
        }
        (!matches!(self.code, Some(460..=475))).then_some("K2")
    }

    /// Does it state a verdict: a refusing word, or a code of a ground from
    /// the service whose code it is? Of the answers that were definitive.
    fn states_a_verdict(&self) -> bool {
        let code = if self.arcade() {
            self.code.filter(|_| self.http == 400)
        } else {
            (self.on != ArcBatch).then_some(self.http)
        };
        let ground = matches!(code, Some(461..=466 | 471..=473));
        let refusal = REFUSALS.contains(&self.on);
        self.was_definitive()
            && self.on != ArcBatch
            && (self.word_refuses() || (refusal && ground && !self.late()))
    }
}

/// What is wrong with the entry and the kind an answer is given, if anything.
type Judge<'a> =
    &'a (dyn Fn(&Answer, &PostTxResultForTxid, HeardKind) -> Option<&'static str> + Sync);

/// How many threads hear the answers, each its share of them.
const WALKERS: usize = 3;

/// Asks `judge` of every answer. Fails with the first few it finds wrong.
fn over_every_answer(judge: Judge) {
    let (sent, all) = (Sent::new(), every_answer());
    let walked: Vec<_> = std::thread::scope(|scope| {
        let walk = |share| {
            let sent = &sent;
            scope.spawn(move || {
                // One client for the whole share: a client is dear to build
                // on the ubuntu runner, and a provider builds two.
                let _clients = share_clients_on_this_thread();
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build();
                runtime.unwrap().block_on(over(sent, share, judge))
            })
        };
        let walks: Vec<_> = all.chunks(all.len().div_ceil(WALKERS)).map(walk).collect();
        walks.into_iter().map(|walk| walk.join().unwrap()).collect()
    });
    let (mut wrong, mut count) = (Vec::new(), BTreeMap::new());
    for (found, heard) in walked {
        wrong.extend(found);
        for (on, heard) in heard {
            *count.entry(on).or_insert(0) += heard;
        }
    }
    let first = wrong.iter().take(12).cloned().collect::<Vec<_>>();
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), first.join("\n"));
    assert_eq!((count.len(), count.values().sum::<i32>()), (16, 94_162));
}

/// What `judge` finds wrong among `share`, in its order, and how many answers
/// were heard on each surface.
async fn over(
    sent: &Sent,
    share: &[Answer],
    judge: Judge<'_>,
) -> (Vec<String>, BTreeMap<Surface, i32>) {
    let (mut wrong, mut count) = (Vec::new(), BTreeMap::new());
    for answer in share {
        *count.entry(answer.on).or_insert(0) += 1;
        let (result, named, txid) = sent.hear(answer).await;
        let kind = |txid: &str| HeardWord::of_post(&result, txid, DateTime::UNIX_EPOCH).kind;
        // A word that Arcade does not define is a fault of what was sent.
        let about = |r: &PostTxResultForTxid| r.txid == txid;
        let sent = named.last().unwrap();
        let is = if result.txid_results.iter().any(about) {
            &txid
        } else {
            sent
        };
        let (entry, kind_of_it) = (entry(&result, is), kind(&txid));
        if let Some(what) = judge(answer, entry, kind_of_it) {
            wrong.push(format!("{what}: {answer:?}: {kind_of_it:?} {entry:?}"));
        }
        // It is no refusal of another one that the post named.
        for other in named.iter().filter(|other| **other != txid) {
            let mut entries = result.txid_results.iter().filter(|r| r.txid == *other);
            if is_a_refusal(kind(other)) || entries.any(is_definitive_rejection) {
                wrong.push(format!("the other one is refused: {answer:?}: {result:?}"));
            }
        }
    }
    (wrong, count)
}

/// NO ANSWER THAT ENDS A PAYMENT IS SHOWN AS UNCLEAR, on any surface, and a
/// refusing word is a refusal whatever stands beside it.
#[test]
fn no_answer_that_ends_a_payment_is_unclear() {
    over_every_answer(&|answer, entry, kind| {
        let word = WORDS.contains(&answer.on) && answer.word_refuses();
        if is_definitive_rejection(entry) && kind == HeardKind::Unclear {
            Some("definitive, and unclear")
        } else if word && !is_a_refusal(kind) {
            Some("a refusing word, and no refusal")
        } else {
            None
        }
    });
}

/// THE CONVERSE: NO ANSWER THAT STATES A VERDICT IS READ AS A FAULT. What is
/// one and was a rejection before is the closed list K1 to K4
/// ([`Answer::moved`]), and what was one and is a rejection now is ARC's 469
/// that tells of a range and of no timeout; nothing else moved.
#[test]
fn no_answer_that_states_a_verdict_is_a_fault() {
    let moved = Mutex::new(BTreeMap::new());
    let count = |why| *moved.lock().unwrap().entry(why).or_insert(0) += 1;
    over_every_answer(&|answer, entry, _| {
        let ends = is_definitive_rejection(entry);
        if answer.states_a_verdict() && (!ends || entry.service_error) {
            return Some("a verdict, read as a fault");
        }
        // What ARC keeps of it reads as before.
        let arc = !answer.arcade() && REFUSALS.contains(&answer.on);
        let open = answer.http == 469 && answer.read_as_late();
        if arc && matches!(answer.http, 422 | 460..=469 | 471..=473) {
            let kept = [Holding::DoesNotHold, Holding::NotKnown][usize::from(open)];
            if entry.holding != kept {
                return Some("what ARC keeps of it moved");
            }
        }
        if answer.is_a_verdict_now() {
            count("469");
            return (!ends).then_some("a 469 that tells of no timeout");
        }
        let Some(why) = answer.moved() else {
            return (ends != answer.was_definitive()).then_some("moved, and not on the list");
        };
        count(why);
        let fault = !ends && entry.service_error && entry.status == "error";
        (!fault || entry.holding != Holding::DoesNotHold).then_some(why)
    });
    let of = [
        ("469", 729),
        ("K1", 7_999),
        ("K2", 122),
        ("K3", 3_052),
        ("K4", 5_049),
    ];
    assert_eq!(moved.into_inner().unwrap(), BTreeMap::from(of));
}

fn is_a_refusal(kind: HeardKind) -> bool {
    use HeardKind::{DoubleSpend, FeeOrPolicy, Invalid, Refused};
    matches!(kind, Refused | Invalid | FeeOrPolicy | DoubleSpend)
}

/// The refusal of one of two transactions the post named is that one's, and
/// the other's own status is read, as before; it is asked nothing itself.
#[tokio::test]
async fn a_refusal_is_of_the_one_it_names() {
    let b = bundle();
    let table = LoopbackTable::new();
    let body = json!({"txid": b.a, "txStatus": "REJECTED", "status": 461});
    let says = LoopbackAnswer::json(200, &body);
    table.on("POST", HOST, "/v1/tx", says);
    let took = json!({"txid": b.t, "txStatus": "SEEN_ON_NETWORK"});
    let took = LoopbackAnswer::json(200, &took);
    table.on("GET", HOST, &format!("/v1/tx/{}", b.t), took);
    let arc = table.building(|| Arc::new(format!("http://{HOST}"), None, None));
    let named = [b.a.clone(), b.t.clone()];
    let result = arc.unwrap().post_beef(&b.beef, &named).await.unwrap();
    assert!(is_definitive_rejection(entry(&result, &b.a)), "{result:?}");
    assert!(entry(&result, &b.t).is_success(), "{result:?}");
}

/// A refusal that names a transaction the post did not says nothing of the
/// one it did, in the older fields and in the record alike.
#[tokio::test]
async fn a_refusal_of_another_transaction_is_none_of_this_one() {
    let sent = Sent::new();
    let (beef, txid) = &sent.one;
    let (named, url) = (std::slice::from_ref(txid), format!("http://{HOST}"));
    let mut wrong = Vec::new();
    for word in ["REJECTED", "INVALID", "MALFORMED", "DOUBLE_SPEND_ATTEMPTED"] {
        for arcade in [true, false] {
            // Arcade has no word `INVALID` or `MALFORMED`.
            if arcade && ["INVALID", "MALFORMED"].contains(&word) {
                continue;
            }
            let table = LoopbackTable::new();
            let body = json!({"txid": sent.two.t, "txStatus": word, "status": 461,
                "extraInfo": "why", "competingTxs": ["cc".repeat(32)]});
            let says = LoopbackAnswer::json(200, &body);
            let path = if arcade { "/tx" } else { "/v1/tx" };
            table.on("POST", HOST, path, says);
            // Asked by its id, the service has never heard of this one.
            let gone = LoopbackAnswer::json(404, &json!({}));
            table.on("GET", HOST, &format!("{path}/{txid}"), gone);
            let result = if arcade {
                let arcade = table.building(|| Arcade::new(url.clone(), None, None));
                arcade.unwrap().post_beef(beef, named).await
            } else {
                let arc = table.building(|| Arc::new(url.clone(), None, None));
                arc.unwrap().post_beef(beef, named).await
            };
            let result = result.unwrap();
            let heard = HeardWord::of_post(&result, txid, DateTime::UNIX_EPOCH);
            let ends = result.txid_results.iter().any(is_definitive_rejection);
            let fault = result
                .txid_results
                .iter()
                .all(|r| r.txid == *txid && r.service_error && !r.double_spend);
            if ends || !fault || is_a_refusal(heard.kind) {
                wrong.push((arcade, word));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

/// The result of a raw post is of the transaction posted: a refusal, or a
/// double spend, that names another one or none is a fault of that post, and
/// nothing is known of the one posted. One that names it is its own, as
/// before, and so is an HTTP refusal.
#[tokio::test]
async fn a_raw_posts_result_is_of_the_transaction_posted() {
    let (beef, txid, raw) = one();
    let (extended, _) = crate::services::providers::arcade::beef_to_ef_batch(&beef).unwrap();
    let forms = [hex::encode(raw), hex::encode(&extended[0])];
    let other = "bb".repeat(32);
    let mut wrong = Vec::new();
    let about = [(200, txid.as_str()), (200, &other), (200, ""), (465, "")];
    for word in ["REJECTED", "INVALID", "MALFORMED", "DOUBLE_SPEND_ATTEMPTED"] {
        for (http, named) in about {
            for (form, ids) in [Some(std::slice::from_ref(&txid)), Some(&[][..]), None]
                .into_iter()
                .flat_map(|ids| [(&forms[0], ids), (&forms[1], ids)])
            {
                let table = LoopbackTable::new();
                let body = json!({"txid": named, "txStatus": word, "competingTxs": [other]});
                table.on("POST", HOST, "/v1/tx", LoopbackAnswer::json(http, &body));
                let arc = table.building(|| Arc::new(format!("http://{HOST}"), None, None));
                let entry = arc.unwrap().post_raw_tx(form, ids).await.unwrap();
                let refuses = is_definitive_rejection(&entry) || entry.double_spend;
                let own = named == txid || http == 465;
                let fault = entry.service_error
                    && entry.holding == Holding::NotKnown
                    && entry.competing_txs.is_none();
                if entry.txid != txid || refuses != own || fault == own {
                    wrong.push(format!("{word} {http} {named} {ids:?}: {entry:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
}
