//! ONE SERVICE KEPT UNDER TWO NAMES (#1094). Untagged builds from before
//! `2420f3db` kept a post that erred under the collection's name
//! (`WhatsOnChain`) and an answer under the instance's (`WoC`). Each history
//! here is played twice: as such a build and then this one kept it, and with
//! one name throughout. This build's steps are the module's own functions.

use super::tests::{entry, word};
use super::*;
use chrono::TimeDelta;

/// The older name of a service, and its name.
pub(crate) const NAMES: [(&str, &str); 3] = [
    ("WhatsOnChain", "WoC"),
    ("TaalArcBeef", "arcTaal"),
    ("GorillaPoolArcBeef", "arcGorillaPool"),
];

/// What a service answered: a refusal that keeps nothing, or silence.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Answer {
    Refused,
    Silent,
}

/// One thing that befell a payment.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Event<'a> {
    /// A post of it was written as leaving.
    Start,
    /// The report of a solo post of it.
    Solo(&'a [(&'a str, Answer)]),
    /// Any other report: of a post beside another, or of one with no guard.
    Beside(&'a [(&'a str, Answer)]),
}

/// The time `minute` minutes after noon of a day gone by.
fn clock(minute: i64) -> DateTime<Utc> {
    let noon = DateTime::from_timestamp(1_767_000_000, 0).unwrap();
    noon + TimeDelta::minutes(minute)
}

/// The answers of a post that was told `told` of `ours`.
pub(crate) fn answers(ours: &str, told: &[(&str, Answer)]) -> Vec<PostBeefResult> {
    let answers = told.iter().map(|(name, answer)| PostBeefResult {
        name: name.to_string(),
        ..word(match answer {
            Answer::Refused => vec![entry(ours, "465")],
            Answer::Silent => vec![],
        })
    });
    answers.collect()
}

impl Posts {
    /// `event` as this build writes it, by a clock that reads `minute`.
    fn befell(&mut self, minute: i64, event: Event<'_>) {
        let (told, solo) = match event {
            Event::Start => return self.start(clock(minute)),
            Event::Solo(told) => (told, true),
            Event::Beside(told) => (told, false),
        };
        let ours = "aa".repeat(32);
        let now = Utc::now();
        self.hear(&ours, &answers(&ours, told), solo);
        // Those just kept, by the clock of the history.
        for word in self.words.values_mut().filter(|word| word.at >= Some(now)) {
            word.at = Some(clock(minute));
        }
    }

    /// `event` as an older build wrote it: each word under the name it came
    /// with, whatever stands under another name of the service.
    fn befell_an_older_build(&mut self, minute: i64, event: Event<'_>) {
        let (told, solo) = match event {
            Event::Start => {
                (self.dirty, self.started) = (true, Some(clock(minute)));
                return;
            }
            Event::Solo(told) => (told, true),
            Event::Beside(told) => (told, false),
        };
        for (name, answer) in told {
            let refused = *answer == Answer::Refused;
            let word = Word {
                answer: refused.then(|| "465".to_string()),
                keeps_nothing: refused,
                at: Some(clock(minute)),
            };
            if solo {
                self.dirty = false;
                self.words.insert(name.to_string(), word);
            } else {
                hold(&mut self.words, name, word);
            }
        }
    }

    /// Would the abort be open by this record?
    fn free(&self) -> bool {
        let mut words = self.words.values();
        !self.dirty && !self.words.is_empty() && words.all(|word| word.keeps_nothing)
    }
}

/// The `history` of a request after `events`, each at its minute, as a build
/// that kept every name it was given wrote it.
pub(crate) fn history_of_an_older_build(events: &[(i64, Event<'_>)]) -> String {
    let mut posts = Posts::default();
    for (minute, event) in events {
        posts.befell_an_older_build(*minute, *event);
    }
    let mut history = serde_json::Map::new();
    posts.write(&mut history);
    serde_json::Value::Object(history).to_string()
}

/// The names `history` keeps a word under.
pub(crate) fn names_in(history: &str) -> Vec<String> {
    let posts = Posts::read(&history_object(history)).unwrap();
    posts.words.into_keys().collect()
}

/// Who writes a step, and the name of the first service in it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum By {
    This,
    Older(&'static str),
}

/// What a walk below saw, after each write of each of its histories.
#[derive(Debug, Default)]
struct Seen {
    histories: usize,
    writes: usize,
    free_under_both: usize,
    free_under_two_alone: Vec<String>,
    /// The record holds an older name after a write of this build.
    two_entries: Vec<String>,
    /// Before a write of this build.
    held_under_two_alone_before: usize,
    /// After one, where no post out alone has told of the service since.
    held_under_two_alone_untold: Vec<String>,
    /// After one, where one has.
    held_under_two_alone_told: Vec<String>,
}

/// A history so far: as kept under one name, as kept under two, whether this
/// build has written it and a post out alone has told it of the service, the
/// times its clock has read, and its steps in words.
#[derive(Clone, Debug, Default)]
struct Walked {
    one: Posts,
    two: Posts,
    this_build: bool,
    told: bool,
    clock: (i64, i64),
    steps: String,
}

impl Walked {
    /// One write of both records, and what the abort would answer by each.
    fn write(&mut self, by: By, minute: i64, event: Event<'_>, seen: &mut Seen) {
        self.one.befell(minute, event);
        match (by, event) {
            (By::This, _) => self.two.befell(minute, event),
            (By::Older(_), Event::Start) => self.two.befell_an_older_build(minute, event),
            (By::Older(name), Event::Solo(told) | Event::Beside(told)) => {
                let named = |told: &'_ [(&'_ str, Answer)]| -> Vec<(String, Answer)> {
                    let named = |n: &str| if n == "WoC" { name } else { n }.to_string();
                    told.iter().map(|(n, a)| (named(n), *a)).collect()
                };
                let told = named(told);
                let told: Vec<_> = told.iter().map(|(n, a)| (n.as_str(), *a)).collect();
                let solo = matches!(event, Event::Solo(_));
                let event = if solo {
                    Event::Solo(&told)
                } else {
                    Event::Beside(&told)
                };
                self.two.befell_an_older_build(minute, event);
            }
        }
        if by == By::This {
            self.this_build = true;
            self.told |= matches!(event, Event::Solo(t) if t.iter().any(|(n, _)| *n == "WoC"));
            if self.two.words.contains_key("WhatsOnChain") {
                seen.two_entries.push(self.steps.clone());
            }
        }
        seen.writes += 1;
        match (self.one.free(), self.two.free()) {
            (true, true) => seen.free_under_both += 1,
            (false, true) => seen.free_under_two_alone.push(self.steps.clone()),
            (true, false) if !self.this_build => seen.held_under_two_alone_before += 1,
            (true, false) if self.told => seen.held_under_two_alone_told.push(self.steps.clone()),
            (true, false) => seen.held_under_two_alone_untold.push(self.steps.clone()),
            (false, false) => {}
        }
    }
}

const ANSWERS: [Option<Answer>; 3] = [None, Some(Answer::Refused), Some(Answer::Silent)];

/// Every history of `steps` more steps after `before`. A step is a post out
/// alone, two posts beside each other, or a report that follows no start (a
/// host's own, with no guard); of each of two services it was not asked,
/// refused or silent; it is written by this build, or, while none has been,
/// by an older one under a name of `older`; and the clock went on since the
/// step before, or, in a walk that is `timed`, back behind all it ever read.
fn walk(before: &Walked, steps: usize, older: &[&'static str], timed: bool, seen: &mut Seen) {
    if steps == 0 {
        seen.histories += 1;
        return;
    }
    let older = if before.this_build { &[] } else { older };
    let by = older.iter().map(|name| By::Older(name));
    let by: Vec<By> = by.chain([By::This]).collect();
    let backs: &[bool] = if timed { &[false, true] } else { &[false] };
    for post in ["alone", "beside another", "no start"] {
        for (woc, arcade) in ANSWERS.iter().flat_map(|w| ANSWERS.map(|a| (*w, a))) {
            for (by, back) in by.iter().flat_map(|by| backs.iter().map(|b| (*by, *b))) {
                let (first, last) = before.clock;
                let minute = if back { first - 10 } else { last + 10 };
                let mut after = before.clone();
                after.clock = (first.min(minute), last.max(minute + 1));
                after.steps +=
                    &format!("[{minute}: {post}, by {by:?}, WoC {woc:?}, Arcade {arcade:?}] ");
                let words = [("WoC", woc), ("ArcadeV2", arcade)];
                let words = words.into_iter().filter_map(|(n, a)| Some((n, a?)));
                let words: Vec<_> = words.collect();
                if post != "no start" {
                    after.write(by, minute, Event::Start, seen);
                }
                let report = match post {
                    "alone" => Event::Solo(&words),
                    _ => Event::Beside(&words),
                };
                after.write(by, minute + 1, report, seen);
                walk(&after, steps - 1, older, timed, seen);
            }
        }
    }
}

fn none(what: &str, histories: &[String]) {
    let first = &histories[..histories.len().min(3)];
    let count = histories.len();
    assert!(
        count == 0,
        "{count} {what}, the first:\n{}",
        first.join("\n")
    );
}

/// Walks of one to `most` steps.
fn walked(name: &str, most: usize, older: &[&'static str], timed: bool) -> Seen {
    let mut seen = Seen::default();
    for steps in 1..=most {
        walk(&Walked::default(), steps, older, timed, &mut seen);
    }
    println!(
        "{name}: {} histories, {} writes, {} free under both, {} free under two names alone; \
         held under two names alone: {} before a write of this build, {} after one and before \
         a lone post told of the service, {} after that",
        seen.histories,
        seen.writes,
        seen.free_under_both,
        seen.free_under_two_alone.len(),
        seen.held_under_two_alone_before,
        seen.held_under_two_alone_untold.len(),
        seen.held_under_two_alone_told.len(),
    );
    assert!(seen.free_under_both > 0);
    seen
}

/// A service whose name changed once, ahead of any step: after every write the
/// abort answers by the record as it does by that of one name.
#[test]
fn a_name_that_changed_ahead_of_any_step_changes_no_answer() {
    let seen = walked("one change of name", 3, &["WhatsOnChain"], true);
    assert_eq!(seen.held_under_two_alone_before, 0);
    none("are freer", &seen.free_under_two_alone);
    none("keep an older name", &seen.two_entries);
    none("are held once posted", &seen.held_under_two_alone_untold);
    none("are held once told", &seen.held_under_two_alone_told);
}

/// A record on which an older build kept both names, in any order: never
/// freer than under one, and, once a post out alone has told this build of the
/// service, not held where one name is free either. Until then a word that
/// may hold stands: the record does not say which of the two came last.
#[test]
fn a_record_that_came_with_both_names_is_settled_by_a_lone_post() {
    let seen = walked("both names", 3, &["WhatsOnChain", "WoC"], false);
    assert!(seen.held_under_two_alone_before > 0);
    none("are freer", &seen.free_under_two_alone);
    none("keep an older name", &seen.two_entries);
    none("are held once told", &seen.held_under_two_alone_told);
}

/// Every name a service was kept under is one entry after any write, a start
/// or a report, whatever it says; a service this crate does not know stays
/// under its own name.
#[test]
fn a_write_leaves_one_entry_a_service() {
    use Answer::{Refused, Silent};
    for (older, name) in NAMES {
        let words = [(older, Silent), (name, Refused), ("a host's", Refused)];
        let mut kept = Posts::default();
        kept.befell_an_older_build(0, Event::Solo(&words));
        assert_eq!(kept.words.len(), 3);
        let events = [
            Event::Start,
            Event::Solo(&[]),
            Event::Beside(&[(name, Refused)]),
            Event::Solo(&[("a host's", Refused)]),
        ];
        for event in events {
            let mut posts = kept.clone();
            posts.befell(1, event);
            assert_eq!(posts.words.len(), 2, "{event:?}");
            assert!(posts.words.contains_key("a host's"), "{event:?}");
            assert!(!posts.words[name].keeps_nothing, "{event:?}");
            assert_eq!(posts.words[name].at, Some(clock(0)), "{event:?}");
        }
        kept.befell(1, Event::Solo(&[(name, Refused)]));
        assert!(kept.words[name].keeps_nothing && kept.free());
    }
}

/// Two names of one service in one report are two answers, neither the
/// earlier word of the other: one that may hold stands, in either order.
#[test]
fn a_report_that_names_a_service_twice_keeps_the_word_that_holds() {
    use Answer::{Refused, Silent};
    for (older, name) in NAMES {
        for told in [
            [(older, Silent), (name, Refused)],
            [(name, Refused), (older, Silent)],
        ] {
            let mut posts = Posts::default();
            posts.befell(0, Event::Solo(&told));
            assert_eq!(posts.words.len(), 1, "{told:?}");
            assert!(!posts.free(), "{told:?}");
            // The earlier word is replaced by the two.
            posts.befell(1, Event::Solo(&told.map(|(name, _)| (name, Refused))));
            assert!(posts.free(), "{told:?}");
        }
    }
}
