//! ONE SERVICE KEPT UNDER TWO NAMES IS NEVER FREER THAN UNDER ONE (#1094).
//! Untagged builds from before `2420f3db` kept a post that erred under the
//! collection's name (`WhatsOnChain`) and an answer under the instance's
//! (`WoC`). Each history here is played twice, by the module's own functions:
//! as it was kept, and with one name throughout.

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

impl Posts {
    /// `event`, by a clock that reads `minute`.
    fn befell(&mut self, minute: i64, event: Event<'_>) {
        let (told, solo) = match event {
            Event::Start => {
                (self.dirty, self.started) = (true, Some(clock(minute)));
                return;
            }
            Event::Solo(told) => (told, true),
            Event::Beside(told) => (told, false),
        };
        let ours = "aa".repeat(32);
        let words = told.iter().map(|(name, answer)| PostBeefResult {
            name: name.to_string(),
            ..word(match answer {
                Answer::Refused => vec![entry(&ours, "465")],
                Answer::Silent => vec![],
            })
        });
        let now = Utc::now();
        self.hear(&ours, &words.collect::<Vec<_>>(), solo);
        // Those just kept, by the clock of the history.
        for word in self.words.values_mut().filter(|word| word.at >= Some(now)) {
            word.at = Some(clock(minute));
        }
    }

    /// Would the abort be open by this record?
    fn free(&self) -> bool {
        let mut words = self.words.values();
        !self.dirty && !self.words.is_empty() && words.all(|word| word.keeps_nothing)
    }

    /// Another history that leaves this very record, in which the last post
    /// out alone was not refused by the service of [`NAMES`]' first row: it
    /// was silent, and the refusal came in a report with no guard. As kept
    /// under the names here, and under one.
    fn never_let_go(&self) -> (Self, Self) {
        let (older, name) = NAMES[0];
        let refused = |(kept, word): &(&String, &Word)| {
            word.keeps_nothing && [older, name].contains(&kept.as_str())
        };
        let (last, first): (Vec<_>, Vec<_>) = self.words.iter().partition(refused);
        let played = |one_name: bool| {
            let told = |(kept, word): &(&String, &Word)| {
                let (kept, noon) = (kept.as_str(), clock(0));
                let named = if one_name && kept == older {
                    name
                } else {
                    kept
                };
                let answer = match word.keeps_nothing {
                    true => Answer::Refused,
                    false => Answer::Silent,
                };
                let minute = (word.at.unwrap() - noon).num_minutes();
                (minute, (named.to_string(), answer))
            };
            let mut posts = Self {
                dirty: true,
                started: self.started,
                ..Self::default()
            };
            let solo: Vec<_> = first.iter().map(told).collect();
            let solo: Vec<_> = solo.iter().map(|(_, (n, a))| (n.as_str(), *a)).collect();
            posts.befell(0, Event::Solo(&solo));
            for (minute, (named, answer)) in first.iter().chain(&last).map(told) {
                posts.befell(minute, Event::Beside(&[(&named, answer)]));
            }
            posts
        };
        (played(false), played(true))
    }
}

/// The `history` of a request after `events`, each at its minute.
pub(crate) fn history_after(events: &[(i64, Event<'_>)]) -> String {
    let mut posts = Posts::default();
    for (minute, event) in events {
        posts.befell(*minute, *event);
    }
    let mut history = serde_json::Map::new();
    posts.write(&mut history);
    serde_json::Value::Object(history).to_string()
}

/// What the walk below saw.
#[derive(Debug, Default)]
struct Seen {
    histories: usize,
    free_under_both: usize,
    held_under_two_alone: usize,
    free_under_two_alone: Vec<String>,
}

/// A history so far: as kept under one name, as kept under two, the times its
/// clock has read, and its steps in words.
#[derive(Clone, Debug, Default)]
struct Walked {
    one: Posts,
    two: Posts,
    clock: (i64, i64),
    steps: String,
}

const NOT_ASKED: Option<Answer> = None;
const ANSWERS: [Option<Answer>; 3] = [NOT_ASKED, Some(Answer::Refused), Some(Answer::Silent)];

/// Every history of `steps` more steps after `before`. A step is a post out
/// alone, two posts beside each other, or a report that follows no start (a
/// host's own, with no guard); of each of two services it was not asked,
/// refused or silent; the first is named by either of its names; and the
/// clock went on since the step before, or back behind all it ever read.
fn walk(before: &Walked, steps: usize, seen: &mut Seen) {
    if steps == 0 {
        seen.histories += 1;
        match (before.one.free(), before.two.free()) {
            (true, true) => seen.free_under_both += 1,
            (true, false) => {
                seen.held_under_two_alone += 1;
                let (two, one) = before.two.never_let_go();
                assert_eq!(two, before.two, "{}", before.steps);
                assert!(!one.free(), "{}", before.steps);
            }
            (false, true) => seen.free_under_two_alone.push(before.steps.clone()),
            (false, false) => {}
        }
        return;
    }
    for post in ["alone", "beside another", "no start"] {
        for (woc, arcade) in ANSWERS.iter().flat_map(|w| ANSWERS.map(|a| (*w, a))) {
            for (name, back) in [
                ("WoC", false),
                ("WoC", true),
                ("WhatsOnChain", false),
                ("WhatsOnChain", true),
            ] {
                let (first, last) = before.clock;
                let minute = if back { first - 10 } else { last + 10 };
                let mut after = before.clone();
                after.clock = (first.min(minute), last.max(minute + 1));
                after.steps += &format!("[{minute}: {post}, {name} {woc:?}, Arcade {arcade:?}] ");
                for (posts, name) in [(&mut after.one, "WoC"), (&mut after.two, name)] {
                    let words = [(name, woc), ("ArcadeV2", arcade)];
                    let words = words.into_iter().filter_map(|(n, a)| Some((n, a?)));
                    let words: Vec<_> = words.collect();
                    if post != "no start" {
                        posts.befell(minute, Event::Start);
                    }
                    if post == "alone" {
                        posts.befell(minute + 1, Event::Solo(&words));
                    } else {
                        posts.befell(minute + 1, Event::Beside(&words));
                    }
                }
                walk(&after, steps - 1, seen);
            }
        }
    }
}

/// Over every history of up to three steps: what is free under two names is
/// free under one. And where one name is free and two are not, the record is,
/// to the last time in it, that of another history which one name does not
/// free either (`Posts::never_let_go`): whatever is read of it, to open the
/// one is to open the other.
#[test]
fn two_names_of_one_service_are_never_freer_than_one() {
    let mut freer = Vec::new();
    for steps in 1..=3 {
        let mut seen = Seen::default();
        walk(&Walked::default(), steps, &mut seen);
        println!(
            "{steps} steps: {} histories, {} free under both, {} held under two names alone, \
             {} free under two names alone",
            seen.histories,
            seen.free_under_both,
            seen.held_under_two_alone,
            seen.free_under_two_alone.len()
        );
        assert!(seen.free_under_both > 0);
        freer.append(&mut seen.free_under_two_alone);
    }
    let first = &freer[..freer.len().min(3)];
    let count = freer.len();
    assert!(
        freer.is_empty(),
        "{count} are freer, the first:\n{}",
        first.join("\n")
    );
}
