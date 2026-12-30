//! A bundle is assembled in work that grows with the count of its coins and
//! proofs: four times the count is at most five times the work.
//!
//! WORK, NOT TIME. The meter is the count of CPU instructions the process has
//! retired, as the kernel keeps it: a busy machine takes longer over them and
//! runs no more of them. Each reading is taken in a process of its own that
//! runs one case and nothing else, so no other test is counted.

use super::super::*;
use super::bundle_shapes::*;
use super::split_txid_only_entries;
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

const CASE: &str = "BUNDLE_WORK_CASE";

/// The work of `case` over `n`, read in a process of its own.
fn read(case: &str, n: usize) -> u64 {
    let name = std::thread::current().name().unwrap().to_string();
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

fn at_most_five(case: &str, n: usize) {
    let (one, four) = (read(case, n), read(case, 4 * n));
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
    let (storage, user_id, _) = received(n, shape).await;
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
    at_most_five("own", 250);
    at_most_five("one", 250);
}

#[test]
fn a_prune_and_a_split_are_linear_in_the_proofs() {
    if let Some((case, n)) = asked() {
        return function(&case, n);
    }
    for case in ["prune-own", "prune-one", "split-own", "split-one"] {
        at_most_five(case, 500);
    }
}

#[test]
fn a_prune_of_a_thousand_proofs_of_one_block() {
    if let Some((case, n)) = asked() {
        return function(&case, n);
    }
    let work = read("prune-one", 1_000);
    println!("prune-one: {work} at 1000");
    assert!(work <= 150_000_000, "{work} instructions");
}
