//! A bundle is assembled in work that grows with the count of its coins and
//! proofs: four times the count is at most five times the work.
//!
//! WORK, NOT TIME. On macOS the meter is the count of CPU instructions the
//! process has retired, as the kernel keeps it: a busy machine takes longer
//! over them and runs no more of them. Elsewhere that count is not to be had
//! by every process, and the meter is the count of paths the assembly looks
//! at (`gathered::look_at`), which no machine changes. Each reading is taken
//! in a process of its own that runs one case and nothing else, so no other
//! test is counted.

use super::super::*;
use super::bundle_shapes::*;
use super::split_txid_only_entries;
use crate::storage::sqlx::create_action::gathered::one_at_a_time::{self, with_few};
use crate::storage::sqlx::create_action::gathered::FEW;
use bsv_rs::transaction::MockChainTracker;

/// Instructions this process has retired (`rusage_info_v4.ri_instructions`).
#[cfg(target_os = "macos")]
fn work() -> u64 {
    extern "C" {
        fn proc_pid_rusage(pid: i32, flavor: i32, buffer: *mut u64) -> i32;
    }
    let mut info = [0u64; 64];
    // SAFETY: flavor 4 writes 296 bytes; the buffer holds 512.
    let answer = unsafe { proc_pid_rusage(std::process::id() as i32, 4, info.as_mut_ptr()) };
    assert_eq!(answer, 0, "proc_pid_rusage");
    info[2 + 29]
}

/// Paths looked at on this thread.
#[cfg(not(target_os = "macos"))]
fn work() -> u64 {
    one_at_a_time::LOOKED_AT.get()
}

const CASE: &str = "BUNDLE_WORK_CASE";

/// The work of `case` over `n`, read in a process of its own that runs the
/// test `name` of this module.
fn read(name: &str, case: &str, n: usize) -> u64 {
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
    found.parse().unwrap()
}

/// In a process started by [`read`]: its case, and the work of it said.
fn asked() -> Option<(String, usize)> {
    let case = std::env::var(CASE).ok()?;
    let (case, n) = case.split_once(' ')?;
    Some((case.to_string(), n.parse().unwrap()))
}

fn say(from: u64) {
    println!("WORK={};", work() - from);
}

fn at_most_five(name: &str, case: &str, n: usize) {
    let (one, four) = (read(name, case, n), read(name, case, 4 * n));
    let times = four as f64 / one as f64;
    println!(
        "{case}: {one} at {n}, {four} at {}: {times:.2} times",
        4 * n
    );
    assert!(
        times <= 5.0,
        "{case}: {times:.2} times the work at four times {n}"
    );
}

fn shape(name: &str) -> Shape {
    match name {
        "own" => Shape::OwnHeights,
        "one" => Shape::OneApart,
        other => panic!("{other}"),
    }
}

/// `createAction` that spends `n` received coins, no one of them proven.
async fn create(n: usize, shape: Shape) {
    let (
        Store {
            storage, user_id, ..
        },
        _,
    ) = received(n, shape).await;
    let need = ((n as f64 - 0.4) * 985.0) as u64 - 20;
    let args = serde_json::from_value(serde_json::json!({
        "description": "a payment out",
        "outputs": [{ "lockingScript": "51", "satoshis": need,
            "outputDescription": "the recipient" }],
    }))
    .unwrap();
    let every = MockChainTracker::always_valid(900_000);
    let from = work();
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
    let from = work();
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
        return create(n, shape(&case)).await;
    }
    let name = "an_action_over_received_coins_is_linear_in_them";
    at_most_five(name, "own", 250);
    at_most_five(name, "one", 250);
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
    println!("prune-one: {work} at 1000");
    // Unoptimized, the same work is some eighteen times the instructions.
    let most = match (cfg!(target_os = "macos"), cfg!(debug_assertions)) {
        (true, false) => 150_000_000,
        (true, true) => 3_000_000_000,
        (false, _) => 3_000,
    };
    assert!(work <= most, "{work}, at most {most}");
}

/// The count of paths tells the two ways apart: merged one at a time, four
/// times the proofs look at sixteen times the paths.
#[test]
fn the_count_of_paths_sees_a_search_for_each_proof() {
    let looked_at = |n: usize, merged: bool| {
        let (paths, entries, subject) = fan_in(n, Shape::OwnHeights, vec![stray()]);
        let mut beef = held(paths, entries);
        let from = one_at_a_time::LOOKED_AT.get();
        let few = if merged { usize::MAX } else { FEW };
        with_few(few, || prune_beef_to_roots(&mut beef, &[text(&subject)])).unwrap();
        one_at_a_time::LOOKED_AT.get() - from
    };
    let times = |merged: bool| looked_at(200, merged) as f64 / looked_at(50, merged) as f64;
    let (once, merged) = (times(false), times(true));
    assert!(once <= 5.0 && merged > 12.0, "{once:.2}, {merged:.2}");
}
