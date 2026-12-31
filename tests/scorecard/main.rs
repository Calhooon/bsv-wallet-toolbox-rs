//! The scorecard: eleven things that go wrong for a payment, each a row that runs
//! a real wallet and its monitor for a simulated week and answers from which
//! minute on the balance and the statuses were the truth again.
//!
//! ```bash
//! cargo test --release --test scorecard -- --ignored --nocapture          # every row
//! cargo test --release --test scorecard row_1b -- --ignored --nocapture   # one
//! ```
//!
//! Not in the default suite: every row is `#[ignore]`d, and one takes about a
//! minute. On a Mac only: the clock is moved by standing in for the C
//! library's clock functions, which `net.rs` does with a call macOS alone has.
//!
//! A row asserts that what it is about happened, so none passes over a step
//! that did nothing: with `SCORECARD_SKIP_STEP=1` every row's step is left out,
//! and every row fails. `SCORECARD_DAYS=30` runs a month, for its `POSTS` line.
//!
//! A row asserts today's answer. One that reads `StillWrong` is a payment that
//! needs a person: the change that heals it changes the assertion.
#![cfg(all(target_os = "macos", feature = "sqlite"))]

mod net;
mod world;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bsv_rs::transaction::Transaction;
use bsv_rs::wallet::{AbortActionArgs, WalletInterface};
use bsv_wallet_toolbox_rs::monitor::ArcadeEventsTask;
use bsv_wallet_toolbox_rs::services::ArcadeStatusEvent;
use bsv_wallet_toolbox_rs::StorageSqlx;

use net::{move_clock, now, Net, Post, Tx};
use world::*;

const COINS: [u64; 3] = [50_000, 20_000, 10_000];
const ONE: [u64; 1] = [80_000];

/// Does what the row is about happen? Always, but for the run that shows each
/// row fails when it does not.
fn happens() -> bool {
    std::env::var_os("SCORECARD_SKIP_STEP").is_none()
}

/// The word the store gives `txid`: `listActions` lists none that failed.
async fn word_of(h: &Host, txid: &str) -> String {
    sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(h.storage.pool())
        .await
        .expect("the transaction")
}

fn drop_from_net(w: &World, txid: &str, for_ever: bool) {
    if !happens() {
        return;
    }
    w.net.with(|s| {
        s.forget(txid);
        if for_ever {
            s.banned.insert(txid.to_string());
        }
    });
}

/// Row 1. Taken by both broadcasters, then forgotten. `for_ever`: no node takes it
/// again; else a node that is handed it again keeps it. `event`: the host
/// also runs Arcade's event stream, which says `REJECTED`.
async fn s1(name: &str, for_ever: bool, coins: &[u64], event: bool) -> Row {
    let (mut w, h) = ready(name, coins).await;
    let (txid, word) = w.pay(&h, 5_000, How::Now).await.unwrap();
    println!("NOTE {name} | createAction answered {word}");
    drop_from_net(&w, &txid, for_ever);
    let mut watch = Watch::new(name, vec![txid.clone()]);
    if event {
        w.net.with(|s| s.rejected.insert(txid.clone()));
        if happens() {
            apply_event(&h, &txid, "REJECTED", None).await;
        }
        assert!(
            history(&h, &txid).await.contains("broadcasterRefusalHint"),
            "the stream's word is on the request"
        );
    }
    let row = watch.run(&mut w, &h).await;
    let abort = abort(&h, &txid).await;
    println!("NOTE {name} | abortAction after a week: {abort}");
    row
}

async fn apply_event(h: &Host, txid: &str, word: &str, rivals: Option<Vec<String>>) {
    let ev = ArcadeStatusEvent {
        txid: txid.into(),
        tx_status: word.into(),
        timestamp: None,
        block_hash: None,
        block_height: None,
        merkle_path: None,
        extra_info: None,
        status_code: None,
        competing_txs: rivals,
        event_id: None,
    };
    let flag = std::sync::atomic::AtomicBool::new(false);
    let r = ArcadeEventsTask::<StorageSqlx>::apply_event(&h.storage, &ev, &flag).await;
    println!("NOTE | the event stream's {word} applied: {r:?}");
}

async fn history(h: &Host, txid: &str) -> String {
    sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_one(h.storage.pool())
        .await
        .expect("the request")
}

async fn abort(h: &Host, txid: &str) -> String {
    if !happens() {
        return "not asked".into();
    }
    let args = AbortActionArgs {
        reference: txid.into(),
    };
    match h.wallet.abort_action(args, APP).await {
        Ok(r) => format!("aborted: {}", r.aborted),
        Err(e) => format!(
            "refused: {}",
            e.to_string().chars().take(200).collect::<String>()
        ),
    }
}

/// Row 2. No broadcaster for an hour.
async fn s2(name: &str, mode: Post, how: How) -> Row {
    let (mut w, h) = ready(name, &COINS).await;
    if happens() {
        w.net.with(|s| s.post = mode);
    }
    let sent = w.pay(&h, 5_000, how).await;
    println!("NOTE {name} | createAction answered {sent:?}");
    let txid = sent.map(|s| s.0).unwrap_or_default();
    let mut watch = Watch::new(name, vec![txid.clone()]);
    // An hour, then they are back; the time the network has it is the heal.
    let net = w.net.clone();
    let t0 = watch.t0;
    let mut back = None;
    for next in 1..=(DAY / MIN) {
        wait(&net, &h, t0 + next * MIN - now()).await;
        if next == 60 {
            w.net.with(|s| s.post = Post::Up);
        }
        if back.is_none() && w.net.with(|s| s.holds(&txid)) {
            assert!(next >= 60, "nobody had it for the hour: minute {next}");
            back = Some(next);
            println!("NOTE {name} | the network has it at minute {next}");
        }
        match MARKS.iter().find(|(at, _)| *at == next * MIN) {
            Some((_, label)) => watch.mark(&mut w, &h, label).await,
            None => watch.look(&mut w, &h).await,
        }
    }
    assert!(back.is_some(), "the network got it");
    watch.run(&mut w, &h).await
}

/// Row 3. Taken, then a stranger's spend of its input is mined.
async fn s3(name: &str, event: bool, coins: &[u64]) -> Row {
    let (mut w, h) = ready(name, coins).await;
    let (txid, _) = w.pay(&h, 5_000, How::Now).await.unwrap();
    let rival = w.net.with(|s| {
        if !happens() {
            return "none".to_string();
        }
        let (parent, vout) = s.txs[&txid].inputs[0].clone();
        s.forget(&txid);
        s.rejected.insert(txid.clone());
        let mut tx = Transaction::new();
        tx.inputs_mut().push(input(&parent, vout));
        tx.outputs_mut().push(output(900, external()));
        let id = s.admit(&tx.to_binary()).unwrap();
        s.mine();
        id
    });
    let mut watch = Watch::new(name, vec![txid.clone()]);
    if event && happens() {
        apply_event(&h, &txid, "DOUBLE_SPEND_ATTEMPTED", Some(vec![rival])).await;
    }
    let row = watch.run(&mut w, &h).await;
    assert_eq!(
        word_of(&h, &txid).await,
        "failed",
        "the stranger's spend won"
    );
    println!(
        "NOTE {name} | abortAction after a week: {}",
        abort(&h, &txid).await
    );
    row
}

/// Row 4, taken by nobody: every broadcaster refuses it, from the door on.
async fn s4_untaken(name: &str) -> Row {
    let (mut w, h) = ready(name, &COINS).await;
    if happens() {
        w.net.with(|s| s.post = Post::Refuse);
    }
    let (txid, _, answer) = w.receive_unmined(&h, 30_000).await;
    println!("NOTE {name} | internalizeAction answered {answer:?}");
    let mut watch = Watch::new(name, vec![txid.clone()]);
    let row = watch.run(&mut w, &h).await;
    assert_eq!(word_of(&h, &txid).await, "failed", "its hold ended");
    assert!(history(&h, &txid).await.contains("noBroadcasterTookIt"));
    row
}

/// Row 4. A payment received that never confirms.
async fn s4(name: &str, forgotten: bool, coins: &[u64]) -> Row {
    let (mut w, h) = ready(name, coins).await;
    let (txid, _, answer) = w.receive_unmined(&h, 30_000).await;
    println!("NOTE {name} | internalizeAction answered {answer:?}");
    if forgotten {
        drop_from_net(&w, &txid, true);
    } else if happens() {
        w.net.with(|s| s.unmineable.insert(txid.clone()));
    }
    let mut watch = Watch::new(name, vec![txid.clone()]);
    let row = watch.run(&mut w, &h).await;
    assert!(
        !w.net.with(|s| s.mined.contains_key(&txid)),
        "it never confirms"
    );
    println!(
        "NOTE {name} | abortAction after a week: {}",
        abort(&h, &txid).await
    );
    row
}

/// Row 5. The parent of a received payment, and a coin mined in the same block,
/// leave the chain and are mined again two blocks later.
async fn s5(name: &str) -> Row {
    let (mut w, h) = ready(name, &COINS).await;
    let (parent, tx, outs) = w.payment(&[30_000]);
    let pid = w.seed_parent(&parent);
    let coin = w.fund(&h, &[7_000]).await; // mines both the coin and the parent
    let height = w.net.with(|s| s.mined[&pid]);
    assert_eq!(height, w.net.with(|s| s.mined[&coin]));
    let answer = receive(&h, w.beef(&[&parent, &tx]), outs).await;
    println!("NOTE {name} | internalizeAction answered {answer:?}");
    let txid = Tx::read(&tx).0;
    let net = w.net.clone();
    wait(&net, &h, 3 * MIN).await;
    let chain = |w: &World| {
        w.net
            .with(|s| (s.mined.get(&pid).copied(), s.mined.get(&coin).copied()))
    };
    let before = chain(&w);
    w.net.with(|s| {
        if !happens() {
            return;
        }
        let fund_parent = s.txs[&coin].inputs[0].0.clone();
        s.reorg(height, &[pid.clone(), coin.clone(), fund_parent]);
        assert!(!s.mined.contains_key(&pid));
        s.unmineable.clear(); // in the next block after the two
    });
    assert_ne!(chain(&w), before, "their block left the chain");
    let mut watch = Watch::new(name, vec![txid, coin]);
    watch.run(&mut w, &h).await
}

/// Row 6. Status and proof sources down for six hours of use.
async fn s6(name: &str, headers: bool) -> Row {
    let coins = [20_000u64; 12];
    let (mut w, h) = ready(name, &coins).await;
    w.net.with(|s| {
        s.status_down = happens();
        s.headers_down = headers && happens();
        s.refused.clear();
    });
    let mut watch = Watch::new(name, vec![]);
    let net = w.net.clone();
    let (mut paid, mut got) = (0, 0);
    for n in 0..36 {
        wait(&net, &h, 10 * MIN).await;
        if n % 3 == 0 && paid < 10 {
            paid += 1;
            match w.pay(&h, 3_000, How::Now).await {
                Ok((t, word)) => {
                    watch.stuck.push(t);
                    println!("NOTE {name} | payment {paid}: {word}");
                }
                Err(e) => println!("NOTE {name} | payment {paid} refused: {e}"),
            }
        }
        if n % 7 == 1 && got < 5 {
            got += 1;
            let (t, _, answer) = w.receive_unmined(&h, 4_000).await;
            println!("NOTE {name} | received {got}: {answer:?}");
            watch.stuck.push(t);
        }
        if n == 0 || n == 5 {
            watch
                .mark(&mut w, &h, &format!("outage, {} min", (n + 1) * 10))
                .await;
        }
    }
    watch.mark(&mut w, &h, "outage, 6 hours").await;
    w.net.with(|s| {
        // With the headers down no payment is made or taken in, so no status
        // is asked for.
        let refused = if headers { "headers" } else { "status" };
        assert!(s.refused.contains_key(refused), "asked, and no answer");
        s.status_down = false;
        s.headers_down = false;
    });
    watch.t0 = now();
    watch.last_bad = None;
    watch.last_bad_balance = None;
    println!("NOTE {name} | the sources are back; times below count from here");
    watch.run(&mut w, &h).await
}

/// The call, dropped at its `polls`-th turn after the post answered, or where
/// the post hangs.
async fn cut<T>(net: Arc<Net>, polls: Option<usize>, call: impl Future<Output = T>) -> Option<T> {
    let mut call = Box::pin(call);
    let mut seen = 0;
    futures::future::poll_fn(move |cx| {
        if let std::task::Poll::Ready(v) = call.as_mut().poll(cx) {
            return std::task::Poll::Ready(Some(v));
        }
        if net.at_post.load(Ordering::SeqCst) {
            let answered = net.answered.load(Ordering::SeqCst);
            if !answered || polls.is_some_and(|p| seen >= p) {
                return std::task::Poll::Ready(None);
            }
            seen += 1;
        }
        std::task::Poll::Pending
    })
    .await
}

/// Row 7. Killed ten times between the post and the write that records it. Each
/// life has a runtime of its own; the kill drops it, tasks, pools and all.
fn s7(name: &str) -> Row {
    let rt = runtime();
    let (mut w, h) = rt.block_on(ready(name, &[20_000; 14]));
    kill(rt, h);
    let points: [(&str, Post, Option<usize>, How); 10] = [
        (
            "before the network has it",
            Post::HangBefore,
            None,
            How::Now,
        ),
        (
            "the network has it, no answer yet",
            Post::HangAfter,
            None,
            How::Now,
        ),
        ("answered, 0 steps later", Post::Up, Some(0), How::Now),
        ("answered, 1 step later", Post::Up, Some(1), How::Now),
        ("answered, 2 steps later", Post::Up, Some(2), How::Now),
        ("answered, 4 steps later", Post::Up, Some(4), How::Now),
        ("answered, 7 steps later", Post::Up, Some(7), How::Now),
        ("answered, 11 steps later", Post::Up, Some(11), How::Now),
        (
            "monitor's post, before the network has it",
            Post::HangBefore,
            None,
            How::Delayed,
        ),
        (
            "monitor's post, the network has it",
            Post::HangAfter,
            None,
            How::Delayed,
        ),
    ];
    let mut cut_txids = Vec::new();
    for (what, mode, polls, how) in points {
        let rt = runtime();
        let h = rt.block_on(w.open());
        let before = rt.block_on(actions(&h)).len();
        let net = w.net.clone();
        net.at_post.store(false, Ordering::SeqCst);
        net.answered.store(false, Ordering::SeqCst);
        // The start's own first pass is over before the payment is made.
        rt.block_on(wait(&net, &h, 40));
        net.at_post.store(false, Ordering::SeqCst);
        net.answered.store(false, Ordering::SeqCst);
        net.with(|s| s.post = mode);
        let finished = rt.block_on(async {
            if !happens() {
                net.with(|s| s.post = Post::Up);
                pay(&h.wallet, 3_000, How::Now).await.unwrap();
                true
            } else if how == How::Now {
                cut(net.clone(), polls, pay(&h.wallet, 3_000, how))
                    .await
                    .is_some()
            } else {
                pay(&h.wallet, 3_000, how).await.unwrap();
                while !net.at_post.load(Ordering::SeqCst) {
                    move_clock(1000);
                    net.tick();
                    for _ in 0..40 {
                        tokio::task::yield_now().await;
                    }
                }
                false
            }
        });
        kill(rt, h);
        net.with(|s| s.post = Post::Up);
        // The next life, asked at once.
        let rt = runtime();
        let h = rt.block_on(w.open());
        let all = rt.block_on(actions(&h));
        rt.block_on(w.learn(&h));
        let last = all.last().filter(|_| all.len() > before).cloned();
        let on_net = last.as_ref().map(|l| net.with(|s| s.holds(&l.0)));
        println!(
            "NOTE {name} | killed {what}: call finished {finished}; after the restart listActions says {:?}, on the network {on_net:?}",
            last.as_ref().map(|l| l.1.clone())
        );
        assert!(!finished, "killed {what}");
        assert_eq!(on_net, Some(mode != Post::HangBefore), "killed {what}");
        cut_txids.extend(last.map(|l| l.0));
        kill(rt, h);
    }
    let rt = runtime();
    let h = rt.block_on(w.open());
    rt.block_on(async {
        let mut watch = Watch::new(name, cut_txids.clone());
        let row = watch.run(&mut w, &h).await;
        let mined = w.net.with(|s| {
            cut_txids
                .iter()
                .filter(|t| s.mined.contains_key(*t))
                .count()
        });
        println!(
            "NOTE {name} | of {} payments cut, {mined} are mined once each",
            cut_txids.len()
        );
        row
    })
}

fn kill(rt: tokio::runtime::Runtime, h: Host) {
    // Tasks first, so none runs again; then the pools with no close.
    rt.shutdown_background();
    drop(h);
    std::thread::sleep(Duration::from_millis(200));
}

/// Row 8. Aborted a second after it was sent.
/// `granted`: the abort is granted. It is only where the payment was never
/// handed to a broadcaster: one whose answer was lost is refused (#945).
async fn s8(name: &str, how: How, mode: Post, again: bool, granted: bool) -> Row {
    let (mut w, h) = ready(name, &COINS).await;
    w.net.with(|s| s.post = mode);
    let sent = w.pay(&h, 5_000, how).await;
    println!("NOTE {name} | createAction answered {sent:?}");
    let txid = sent.unwrap().0;
    let net = w.net.clone();
    wait(&net, &h, 1).await;
    let answer = abort(&h, &txid).await;
    println!("NOTE {name} | abortAction a second later: {answer}");
    let expected = if granted {
        "aborted: true"
    } else {
        "refused: "
    };
    assert!(answer.starts_with(expected), "{answer}");
    assert_eq!(word_of(&h, &txid).await == "failed", granted);
    w.net.with(|s| s.post = Post::Up);
    let mut asked = vec![txid.clone()];
    if again {
        // The person pays again at once: with the coins an abort gave back,
        // or with the wallet's other coins where it was refused.
        let sent = w.pay(&h, 5_000, How::Now).await;
        println!("NOTE {name} | paid again: {sent:?}");
        asked = sent.into_iter().map(|s| s.0).collect();
    }
    let mut watch = Watch::new(name, asked);
    let row = watch.run(&mut w, &h).await;
    println!(
        "NOTE {name} | the first payment on the network: {}",
        w.net.with(|s| s.holds(&txid))
    );
    if how == How::Delayed {
        // Aborted before the monitor's first post: nobody ever had it.
        assert_eq!(row.posts, [0]);
        assert_eq!(word_of(&h, &txid).await, "failed");
    }
    row
}

/// Row 9. Fifty at once, one provider rate-limiting.
async fn s9(name: &str, coins: &[u64]) -> Row {
    let (mut w, h) = ready(name, coins).await;
    w.net.with(|s| s.rate_limited = happens());
    let sent = futures::future::join_all((0..50).map(|_| pay(&h.wallet, 2_000, How::Now))).await;
    let ok: Vec<String> = sent.iter().flatten().map(|s| s.0.clone()).collect();
    let mut errs: BTreeMap<String, usize> = BTreeMap::new();
    for e in sent.iter().filter_map(|s| s.as_ref().err()) {
        *errs.entry(e.chars().take(120).collect()).or_default() += 1;
    }
    println!(
        "NOTE {name} | 50 at once: {} made, refused {errs:?}",
        ok.len()
    );
    let refused = w.net.with(|s| s.refused.get("posts").copied());
    assert!(refused.is_some_and(|n| n > 0), "one provider refused some");
    let mut watch = Watch::new(name, ok);
    watch.run(&mut w, &h).await
}

/// Row 10. A `noSend` payment nobody sends and nobody aborts.
async fn s10(name: &str, coins: &[u64]) -> Row {
    let (mut w, h) = ready(name, coins).await;
    let how = if happens() { How::NoSend } else { How::Now };
    let sent = w.pay(&h, 5_000, how).await;
    println!("NOTE {name} | createAction answered {sent:?}");
    let txid = sent.unwrap().0;
    let mut watch = Watch::new(name, vec![txid.clone()]);
    let row = watch.run(&mut w, &h).await;
    println!(
        "NOTE {name} | abortAction after a week: {}",
        abort(&h, &txid).await
    );
    println!(
        "NOTE {name} | listed after the abort {}",
        listed(&h).await.values().sum::<u64>()
    );
    row
}

/// Row 11. A `noSend` payment was aborted by 0.13.8 or an earlier version, which
/// left its request `nosend`. Whoever was handed its bytes sends them, and it is
/// mined. The word is written by SQL: no door of this version leaves it, since
/// `abortAction` writes the request `invalid` in the write that ends the payment,
/// and the unfail task asks about that one.
async fn s11(name: &str, coins: &[u64]) -> Row {
    let (mut w, h) = ready(name, coins).await;
    let (txid, word) = w.pay(&h, 5_000, How::NoSend).await.unwrap();
    println!("NOTE {name} | createAction answered {word}");
    let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
        .bind(&txid)
        .fetch_one(h.storage.pool())
        .await
        .expect("the bytes");
    println!("NOTE {name} | abortAction: {}", abort(&h, &txid).await);
    let left: String = sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(h.storage.pool())
        .await
        .expect("the request");
    assert_eq!(left, if happens() { "invalid" } else { "nosend" });
    sqlx::query("UPDATE proven_tx_reqs SET status = 'nosend' WHERE txid = ?")
        .bind(&txid)
        .execute(h.storage.writer())
        .await
        .expect("the request's word");
    if happens() {
        let sent = w.net.with(|s| s.admit(&raw));
        assert!(sent.is_ok_and(|held| held == txid), "the network takes it");
    }
    Watch::new(name, vec![txid]).run(&mut w, &h).await
}

/// The clock is the process's: one row at a time, whatever the test threads.
static CLOCK: Mutex<()> = Mutex::new(());

fn alone<T>(row: impl FnOnce() -> T) -> T {
    let _held = CLOCK.lock().unwrap_or_else(PoisonError::into_inner);
    let (tokio_reads, std_reads) = (tokio::time::Instant::now(), std::time::SystemTime::now());
    move_clock(5_000);
    assert_eq!(tokio_reads.elapsed().as_secs(), 5, "the clock is ours");
    assert_eq!(
        std_reads.elapsed().unwrap().as_secs(),
        5,
        "the clock is ours"
    );
    row()
}

fn run(row: impl Future<Output = Row>) -> Row {
    alone(|| runtime().block_on(row))
}

/// The truth from minute `at` on at the latest, and before it if the row says.
#[track_caller]
fn right_by(row: &Row, at: i64) {
    let healed = match row.all {
        Heal::NeverWrong => true,
        Heal::RightFromMinute(m) => m <= at,
        Heal::StillWrong => false,
    };
    assert!(healed, "right by minute {at}: {row:?}");
}

/// Wrong for the whole week: it needs a person.
#[track_caller]
fn needs_a_person(row: &Row) {
    assert_eq!(
        (row.balance, row.all),
        (Heal::StillWrong, Heal::StillWrong),
        "{row:?}"
    );
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_1a_taken_then_forgotten_for_good() {
    let row = run(s1("1a", true, &COINS, false));
    needs_a_person(&row);
    assert_eq!(row.posts, [11], "the payment, and ten offers in the week");
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_1a_onecoin() {
    needs_a_person(&run(s1("1a-onecoin", true, &ONE, false)));
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_1b_taken_then_forgotten_a_node_would_keep_it() {
    let row = run(s1("1b", false, &COINS, false));
    right_by(&row, 85);
    assert_eq!(row.posts, [2], "the payment, and the offer an hour later");
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_1c_taken_then_forgotten_and_the_stream_says_rejected() {
    needs_a_person(&run(s1("1c-event", true, &COINS, true)));
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_2_no_broadcaster_for_an_hour() {
    right_by(&run(s2("2-down", Post::Down, How::Now)), 95);
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_2_every_broadcaster_refuses_for_an_hour() {
    right_by(&run(s2("2-refuse", Post::Refuse, How::Now)), 95);
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_2_no_broadcaster_for_an_hour_delayed() {
    right_by(&run(s2("2-delayed", Post::Down, How::Delayed)), 95);
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_3_a_strangers_spend_is_mined() {
    right_by(&run(s3("3", false, &COINS)), 95);
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_3_onecoin() {
    right_by(&run(s3("3-onecoin", false, &ONE)), 95);
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_3_the_stream_names_the_strangers_spend() {
    right_by(&run(s3("3-event", true, &COINS)), 5);
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_4_received_then_gone() {
    let row = run(s4("4-gone", true, &COINS));
    needs_a_person(&row);
    assert_eq!(
        row.posts,
        [11],
        "the door's post, and ten offers in the week"
    );
}

/// Its hold ends at the eighth offer nobody took, four days and seven hours
/// after the door's post.
#[test]
#[ignore = "a simulated week, about a minute"]
fn row_4_received_and_never_taken() {
    let row = run(s4_untaken("4-untaken"));
    right_by(&row, 103 * 60 + 60);
    assert_eq!(row.posts, [9], "the door's post, and eight offers");
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_4_received_and_never_mined() {
    right_by(&run(s4("4-mempool", false, &COINS)), 0);
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_5_a_reorg_under_a_received_payment() {
    right_by(&run(s5("5")), 15);
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_6_status_and_proof_sources_down_for_six_hours() {
    right_by(&run(s6("6", false)), 15);
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_6_header_sources_down_too() {
    right_by(&run(s6("6-headers", true)), 15);
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_7_killed_between_the_post_and_its_record() {
    right_by(&alone(|| s7("7")), 15);
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_8_aborted_after_it_was_sent() {
    right_by(&run(s8("8-sent", How::Now, Post::Up, false, false)), 15);
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_8_aborted_before_it_was_sent() {
    right_by(
        &run(s8("8-delayed", How::Delayed, Post::Up, false, true)),
        15,
    );
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_8_aborted_after_its_answer_was_lost() {
    // The cancel is refused, so the balance is never wrong and every status
    // is the truth from minute 10 (the proof). Granted, as before #945, the
    // balance was wrong for 69 minutes and a status for 70.
    let row = run(s8("8-lost", How::Now, Post::AnswerLost, false, false));
    right_by(&row, 15);
    assert_eq!(row.balance, Heal::NeverWrong, "{row:?}");
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_8_aborted_after_its_answer_was_lost_and_paid_again() {
    let row = run(s8("8-lost-again", How::Now, Post::AnswerLost, true, false));
    right_by(&row, 15);
    assert_eq!(row.balance, Heal::NeverWrong, "{row:?}");
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_9_fifty_at_once_one_provider_limiting() {
    right_by(&run(s9("9", &[5_000; 60])), 130);
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_9_fifty_at_once_of_one_coin() {
    right_by(&run(s9("9-onecoin", &[300_000])), 130);
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_10_no_send_never_sent() {
    needs_a_person(&run(s10("10", &COINS)));
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_10_onecoin() {
    needs_a_person(&run(s10("10-onecoin", &ONE)));
}

/// Wrong until the first run of the daily task, and right from there.
#[track_caller]
fn right_by_the_daily_task(row: &Row) {
    let Heal::RightFromMinute(at) = row.all else {
        panic!("healed by the daily task: {row:?}");
    };
    assert!((60..=1_450).contains(&at), "{row:?}");
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_11_mined_after_it_was_aborted() {
    right_by_the_daily_task(&run(s11("11", &COINS)));
}

#[test]
#[ignore = "a simulated week, about a minute"]
fn row_11_onecoin() {
    right_by_the_daily_task(&run(s11("11-onecoin", &ONE)));
}
