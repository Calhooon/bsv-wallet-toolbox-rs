//! A bundle is assembled in work that grows with the count of its coins and
//! proofs: four times the count is at most five times the work.
//!
//! WORK, NOT TIME. Three meters. The count of paths the assembly looks at
//! (`gathered::look_at`). The count of what stands in a bundle at each merge
//! into it and each link of it (`gathered::go_over`): a bundle of one block has
//! one path however many its coins, so the count of paths alone would not see a
//! merge or a link for each. And, on macOS, the count of CPU instructions the
//! process has retired, as the kernel keeps it: a busy machine takes longer
//! over them and runs no more of them. Elsewhere that count is not to be had by
//! every process; the two others are counted on each.
//!
//! Neither of the counts sees a pick of coins, so the statements that go over
//! a whole basket, and those that read what is withheld, are counted beside
//! them (`change_coins::note_statement`). Each reading is taken in a process of
//! its own that runs one case and nothing else, so no other test is counted; a
//! meter that reads nothing fails the test.

use super::super::*;
use super::bundle_shapes::*;
use super::split_txid_only_entries;
use crate::storage::sqlx::create_action::change_coins::{BY_QUERY, STATEMENTS};
use crate::storage::sqlx::create_action::gathered::one_at_a_time::{self, with_few};
use crate::storage::sqlx::create_action::gathered::FEW;
use bsv_rs::transaction::MockChainTracker;

/// Instructions this process has retired (`rusage_info_v4.ri_instructions`).
#[cfg(target_os = "macos")]
fn instructions() -> u64 {
    extern "C" {
        fn proc_pid_rusage(pid: i32, flavor: i32, buffer: *mut u64) -> i32;
    }
    let mut info = [0u64; 64];
    // SAFETY: flavor 4 writes 296 bytes; the buffer holds 512.
    let answer = unsafe { proc_pid_rusage(std::process::id() as i32, 4, info.as_mut_ptr()) };
    assert_eq!(answer, 0, "proc_pid_rusage");
    info[2 + 29]
}

/// What a case cost, or the meters as they stand.
#[derive(Clone, Copy)]
struct Work {
    /// `None` where the system gives no such count.
    instructions: Option<u64>,
    /// Paths looked at on this thread.
    paths: u64,
    /// What stood in the bundles at the merges and the links on this thread.
    gone_over: u64,
    /// Statements on this thread over a whole basket, or of what is withheld.
    statements: u64,
}

impl Work {
    fn now() -> Self {
        Self {
            #[cfg(target_os = "macos")]
            instructions: Some(instructions()),
            #[cfg(not(target_os = "macos"))]
            instructions: None,
            paths: one_at_a_time::LOOKED_AT.get(),
            gone_over: one_at_a_time::GONE_OVER.get(),
            statements: STATEMENTS.get(),
        }
    }

    fn meters(self) -> impl Iterator<Item = (&'static str, u64)> {
        let instructions = self.instructions.map(|count| ("instructions", count));
        let counted = [("paths", self.paths), ("rows gone over", self.gone_over)];
        instructions.into_iter().chain(counted)
    }
}

const CASE: &str = "BUNDLE_WORK_CASE";

/// The work of `case` over `n`, read in a process of its own that runs the
/// test `name` of this module.
fn read(name: &str, case: &str, n: usize) -> Work {
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::{name}");
    let run = std::process::Command::new(std::env::current_exe().unwrap())
        .args([&name, "--exact", "--nocapture", "--test-threads=1"])
        .env(CASE, format!("{case} {n}"))
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&run.stdout);
    let found = said.split("WORK=").nth(1).and_then(|t| t.split(';').next());
    let Some(found) = found else {
        panic!(
            "{case} {n}: {said}\n{}",
            String::from_utf8_lossy(&run.stderr)
        );
    };
    let mut counts = found.split(' ').map(|count| count.parse().ok());
    let mut next = || counts.next().unwrap();
    Work {
        instructions: next(),
        paths: next().unwrap(),
        gone_over: next().unwrap(),
        statements: next().unwrap(),
    }
}

/// In a process started by [`read`]: its case, and the work of it said.
fn asked() -> Option<(String, usize)> {
    let case = std::env::var(CASE).ok()?;
    let (case, n) = case.split_once(' ')?;
    Some((case.to_string(), n.parse().unwrap()))
}

fn say(from: Work) {
    let now = Work::now();
    let instructions = now.instructions.zip(from.instructions);
    println!(
        "WORK={} {} {} {};",
        instructions.map_or("none".into(), |(now, from)| (now - from).to_string()),
        now.paths - from.paths,
        now.gone_over - from.gone_over,
        now.statements - from.statements
    );
}

/// Four times `n` is at most five times the work, by every meter. The two
/// readings.
fn at_most_five(name: &str, case: &str, n: usize) -> [Work; 2] {
    let (one, four) = (read(name, case, n), read(name, case, 4 * n));
    for ((meter, one), (_, four)) in one.meters().zip(four.meters()) {
        assert!(
            one > 0 && four > 0,
            "{case}: the count of {meter} cannot be read: {one} at {n}, {four} at {}",
            4 * n
        );
        let times = four as f64 / one as f64;
        println!(
            "{case}: {one} {meter} at {n}, {four} at {}: {times:.2} times",
            4 * n
        );
        assert!(
            times <= 5.0,
            "{case}: {times:.2} times the {meter} at four times {n}"
        );
    }
    [one, four]
}

fn shape(name: &str) -> Shape {
    match name {
        "own" => Shape::OwnHeights,
        "one" => Shape::OneApart,
        other => panic!("{other}"),
    }
}

/// `createAction` that spends `n` received coins, no one of them proven, in a
/// store that withholds one coin more, or none.
async fn create(n: usize, shape: Shape, withheld: bool) {
    let (
        Store {
            storage, user_id, ..
        },
        _,
    ) = received(n + 2 * usize::from(withheld), shape).await;
    if withheld {
        // The first coin is the third payment's, and the second wants it too:
        // what the second made is withheld.
        for sql in [
            "UPDATE outputs SET spendable = 0, spent_by = 3 WHERE output_id = 1",
            "INSERT INTO monitor_events (event, details) \
             VALUES ('inputHeldByAnother', '{\"transactionId\":2,\"outputId\":1}')",
        ] {
            sqlx::query(sql).execute(storage.writer()).await.unwrap();
        }
    }
    let need = ((n as f64 - 0.4) * 985.0) as u64 - 20;
    let args = serde_json::from_value(serde_json::json!({
        "description": "a payment out",
        "outputs": [{ "lockingScript": "51", "satoshis": need,
            "outputDescription": "the recipient" }],
    }))
    .unwrap();
    let every = MockChainTracker::always_valid(900_000);
    let from = Work::now();
    let made = create_action_internal(&storage, Some(&every), user_id, args).await;
    say(from);
    assert_eq!(made.unwrap().inputs.len(), n, "every coin is spent");
}

/// The prune or the split of a bundle of `n` proofs.
fn function(case: &str, n: usize) {
    let (which, at) = case.split_once('-').unwrap();
    let (paths, entries, subject) = fan_in(n, shape(at), vec![stray()]);
    let mut beef = held(paths, entries);
    let roots = [text(&subject)];
    let from = Work::now();
    if which == "prune" {
        prune_beef_to_roots(&mut beef, &roots).unwrap();
    } else {
        beef = split_txid_only_entries(&beef, &roots).unwrap().0;
    }
    say(from);
    assert_eq!(beef.txs().len(), n + 1);
}

#[tokio::test]
async fn an_action_over_received_coins_is_linear_in_them() {
    if let Some((case, n)) = asked() {
        let (at, withheld) = match case.strip_suffix("-withheld") {
            Some(at) => (at, true),
            None => (case.as_str(), false),
        };
        return create(n, shape(at), withheld).await;
    }
    let name = "an_action_over_received_coins_is_linear_in_them";
    for case in ["own", "one", "own-withheld"] {
        // More paths than are merged one by one at both counts
        // (`gathered::MERGED_PATHS`), so that the two are one way's.
        let n = 300;
        let statements = at_most_five(name, case, n).map(|work| work.statements);
        println!("{case}: {statements:?} statements over the basket or of what is withheld");
        for (count, n) in statements.into_iter().zip([n, 4 * n]) {
            assert!(count > 0, "{case}: no statement is counted at {n}");
            let first = BY_QUERY as u64;
            // In each of the two passes: those of the first picks and one more.
            let mut most = 2 * (first + 1);
            if case.ends_with("withheld") {
                // Each of the first picks reads what is withheld and asks
                // again without it; the one more, and each pick after it,
                // reads what is withheld.
                most += 2 * (2 * first + 1 + n as u64 - first);
            }
            assert!(
                count <= most,
                "{case}: {count} statements at {n}, at most {most}"
            );
        }
    }
}

#[test]
fn a_prune_and_a_split_are_linear_in_the_proofs() {
    if let Some((case, n)) = asked() {
        return function(&case, n);
    }
    for case in ["prune-own", "prune-one", "split-own", "split-one"] {
        at_most_five("a_prune_and_a_split_are_linear_in_the_proofs", case, 500);
    }
}

#[test]
fn a_prune_of_a_thousand_proofs_of_one_block() {
    if let Some((case, n)) = asked() {
        return function(&case, n);
    }
    let work = read(
        "a_prune_of_a_thousand_proofs_of_one_block",
        "prune-one",
        1_000,
    );
    for (meter, count) in work.meters() {
        let most = match (meter, cfg!(debug_assertions)) {
            ("paths", _) => 3_000,
            ("rows gone over", _) => 3_000,
            // Unoptimized, the same work is some eighteen times as many.
            (_, true) => 3_000_000_000,
            (_, false) => 150_000_000,
        };
        println!("prune-one: {count} {meter} at 1000");
        assert!(count > 0, "the count of {meter} cannot be read");
        assert!(count <= most, "{count} {meter}, at most {most}");
    }
}

/// The counts tell the two ways apart on every system: merged one at a time,
/// four times the proofs are sixteen times the count. That of paths does where
/// each proof has its own; in one block, that of what stands.
#[test]
fn the_counts_see_a_merge_for_each_proof() {
    let counts = |n: usize, shape: Shape, merged: bool| {
        let (paths, entries, subject) = fan_in(n, shape, vec![stray()]);
        let mut beef = held(paths, entries);
        let from = Work::now();
        let few = if merged { usize::MAX } else { FEW };
        with_few(few, || prune_beef_to_roots(&mut beef, &[text(&subject)])).unwrap();
        let now = Work::now();
        [now.paths - from.paths, now.gone_over - from.gone_over]
    };
    let times = |shape: Shape, merged: bool| {
        let (one, four) = (counts(260, shape, merged), counts(1_040, shape, merged));
        [0, 1].map(|meter| four[meter] as f64 / one[meter] as f64)
    };
    for shape in [Shape::OwnHeights, Shape::OneApart] {
        let ([paths, gone_over], merged) = (times(shape, false), times(shape, true));
        println!("{shape:?}: {paths:.2}, {gone_over:.2}; merged: {merged:.2?}");
        assert!(paths <= 5.0 && gone_over <= 5.0, "{shape:?}");
        assert!(merged[1] > 12.0, "{shape:?}: {merged:.2?}");
        assert_eq!(merged[0] > 12.0, shape == Shape::OwnHeights, "{merged:.2?}");
    }
}
