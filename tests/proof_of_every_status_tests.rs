//! A CHECKED PROOF OF A TRANSACTION THE STORE HOLDS, WHATEVER ITS STATUS.
//!
//! T is an action of the wallet that spends the coin A, and it is mined. Its row
//! reads each status a store can hold, its request each word it can have, and
//! its proof comes by each road: handed to the store (`push`), found by the
//! proof task (`proof task`), pushed by the event stream (`stream`), brought by
//! `internalizeAction` (`internalize`), or left to two simulated days of the
//! Monitor (`two days`). Then what a person sees is read: T's status, its
//! change, and who spends A.
//!
//! A later payment L, of the coin A that T's failure gave back and of the coin
//! B, is read beside it: at once, and after two days more.
//!
//! The answers are recorded in `vectors/proof_of_every_status.txt`, a section a
//! test, the requests with one answer on one line.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/mined_net.rs"]
mod mined_net;
#[path = "common/mined_scene.rs"]
mod mined_scene;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/standing.rs"]
mod standing;

use std::fmt::Write as _;
use std::future::Future;

use futures::StreamExt;
use mined_scene::scene;

const STATUSES: [&str; 8] = [
    "failed",
    "nosend",
    "unsigned",
    "unprocessed",
    "sending",
    "unproven",
    "nonfinal",
    "unfail",
];
const REQUESTS: [&str; 6] = [
    "nosend",
    "invalid",
    "doubleSpend",
    "unfail",
    "unmined",
    "none",
];
const ROADS: [&str; 5] = ["push", "proof task", "stream", "internalize", "two days"];
const LATER: [&str; 4] = ["unsigned", "nosend", "sending", "unproven"];

/// The answers of a test are the ones recorded under its name.
///
/// `UPDATE_PROOF_OF_EVERY_STATUS=<folder>` writes those of the version under
/// test there.
fn recorded(test: &str, answers: &str) {
    if let Ok(folder) = std::env::var("UPDATE_PROOF_OF_EVERY_STATUS") {
        let file = std::path::Path::new(&folder).join(format!("{test}.txt"));
        std::fs::write(file, format!("## {test}\n{}\n", answers.trim_end())).unwrap();
        return;
    }
    let all = include_str!("vectors/proof_of_every_status.txt");
    let mut sections = all.split("## ").skip(1);
    let section = sections.find_map(|section| section.strip_prefix(&format!("{test}\n")));
    let section = section.unwrap_or_default().trim_end();
    let moved: Vec<String> = answers
        .trim_end()
        .lines()
        .filter(|line| !section.lines().any(|held| held == *line))
        .map(|line| format!("now: {line}"))
        .collect();
    assert!(
        answers.trim_end() == section,
        "{test}\n{}",
        moved.join("\n")
    );
}

/// `cells` in their order, the requests of a head with one answer on one line.
/// A few stores at a time: the proof pass waits half a second after each proof,
/// and more of them wait for each other's memory.
async fn grouped<F>(cells: impl Iterator<Item = F>) -> String
where
    F: Future<Output = (String, &'static str, String)>,
{
    let cells = futures::stream::iter(cells).buffered(12);
    let mut lines: Vec<(String, Vec<&str>, String)> = Vec::new();
    for (head, request, answer) in cells.collect::<Vec<_>>().await {
        let mut held = lines.iter_mut();
        match held.find(|(of, _, said)| *of == head && *said == answer) {
            Some((_, requests, _)) => requests.push(request),
            None => lines.push((head, vec![request], answer)),
        }
    }
    let mut said = String::new();
    for (head, requests, answer) in lines {
        writeln!(said, "{head} [{}]: {answer}", requests.join(" ")).unwrap();
    }
    said
}

/// Every status by every request, by one road.
async fn every_status_by(road: &str) -> String {
    let cells = STATUSES.iter().flat_map(|s| REQUESTS.map(|r| (*s, r)));
    grouped(cells.map(|(status, request)| async move {
        let s = scene().await;
        s.reads(status, request).await;
        let told = s.proof_by(road).await;
        let read = s.read().await;
        let read = format!("{told}{read}{}", s.spends_change().await);
        (status.to_string(), request, read)
    }))
    .await
}

/// L in each of its words beside T, which failed, by one road.
async fn a_later_payment_by(road: &str) -> String {
    let cells = LATER.iter().flat_map(|w| REQUESTS.map(|r| (*w, r)));
    grouped(cells.map(|(word, request)| async move {
        let mut s = scene().await;
        s.reads("failed", request).await;
        s.pay_later(word).await;
        let told = s.proof_by(road).await;
        let mut read = format!("{told}{}", s.read().await);
        if road != "two days" {
            s.two_days().await;
            write!(read, "\n    then {}", s.read().await).unwrap();
        }
        (format!("L {word}"), request, read)
    }))
    .await
}

#[tokio::test]
async fn a_proof_handed_to_the_store_by_every_status() {
    recorded("push", &every_status_by(ROADS[0]).await);
}

#[tokio::test]
async fn a_proof_the_proof_task_finds_by_every_status() {
    recorded("proof task", &every_status_by(ROADS[1]).await);
}

#[tokio::test]
async fn a_proof_the_stream_pushes_by_every_status() {
    recorded("stream", &every_status_by(ROADS[2]).await);
}

#[tokio::test]
async fn a_proof_internalize_action_brings_by_every_status() {
    recorded("internalize", &every_status_by(ROADS[3]).await);
}

#[tokio::test]
async fn two_days_of_the_monitor_by_every_status() {
    recorded("two days", &every_status_by(ROADS[4]).await);
}

#[tokio::test]
async fn a_later_payment_beside_a_proof_handed_to_the_store() {
    recorded("push, a later payment", &a_later_payment_by(ROADS[0]).await);
}

#[tokio::test]
async fn a_later_payment_beside_a_proof_the_proof_task_finds() {
    recorded(
        "proof task, a later payment",
        &a_later_payment_by(ROADS[1]).await,
    );
}

#[tokio::test]
async fn a_later_payment_beside_a_proof_the_stream_pushes() {
    recorded(
        "stream, a later payment",
        &a_later_payment_by(ROADS[2]).await,
    );
}

#[tokio::test]
async fn a_later_payment_beside_a_proof_internalize_action_brings() {
    recorded(
        "internalize, a later payment",
        &a_later_payment_by(ROADS[3]).await,
    );
}

#[tokio::test]
async fn a_later_payment_over_two_days_of_the_monitor() {
    recorded(
        "two days, a later payment",
        &a_later_payment_by(ROADS[4]).await,
    );
}
