//! What a sync promises (`src/storage/sqlx/sync_spends.rs`), held on
//! histories a generator makes: one store writes at a time, the others
//! receive, and a store takes over by `set_active`.
//!
//! Each history is made from its seed and checked against the truth the test
//! keeps: at every step no store that is active closes a coin of the wallet
//! with nothing that will ask the chain of it, nor offers a spent one; at the
//! end every store, whatever the size of its chunks and however often each
//! was applied, holds the same rows, lists the same, and its create door
//! takes no spent coin.
//!
//! `HISTORIES=20000 cargo test --release --test sync_history_tests` runs
//! that many; `FIRST=<seed> HISTORIES=1` runs one. More than three `THREADS`
//! wait on SQLite's own locks: run more processes instead.
//!
//! The histories written out below are those a fault was first seen in.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
mod sync_histories;
mod sync_support;

use sync_histories::rig::{rows, Rig, Send, State};

/// How many histories the suite runs.
const SEEDS: u64 = 160;

/// xorshift64*, so a seed is a history on every machine.
struct Dice(u64);

impl Dice {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % sides
    }
    fn one_of(&mut self, from: Vec<usize>) -> Option<usize> {
        (!from.is_empty()).then(|| from[self.roll(from.len() as u64) as usize])
    }
    fn send(&mut self) -> Send {
        match self.roll(4) {
            0 => Send::Held,
            1 => Send::Delayed,
            2 => Send::Now(true),
            _ => Send::Now(false),
        }
    }
}

/// One step of a history: what was done, `None` where the die named a step
/// that has nothing to act on.
async fn step(rig: &mut Rig, dice: &mut Dice) -> Option<String> {
    let of = |rig: &Rig, states: &[State]| -> Vec<usize> {
        (0..rig.txs.len())
            .filter(|&n| !rig.txs[n].inputs.is_empty() && states.contains(&rig.txs[n].state))
            .filter(|&n| !rig.incoming(n))
            .collect()
    };
    let named = |n: usize, what: &str| Some(format!("{what} {n}"));
    match dice.roll(18) {
        0 => {
            rig.receive().await;
            named(rig.txs.len() - 1, "receive")
        }
        1 => {
            let n = dice.roll(64) as usize;
            rig.receive_again(n).await;
            Some("receive again".into())
        }
        2..=5 => {
            let send = dice.send();
            let n = rig.create(500 + dice.roll(9000), Some(send)).await?;
            named(n, &format!("create {send:?}"))
        }
        6 | 7 => {
            let n = rig.create(500 + dice.roll(9000), None).await?;
            named(n, "create unsigned")
        }
        8 => {
            let n = dice.one_of(of(rig, &[State::Unsigned]))?;
            let send = dice.send();
            rig.sign(n, send).await;
            named(n, &format!("sign {send:?}"))
        }
        9..=11 => {
            let n = dice.one_of(of(rig, &[State::Unsigned, State::Standing]))?;
            if rig.abort(n).await {
                return named(n, "abort");
            }
            None
        }
        12 | 13 => {
            // The transactions the wallet gave up ahead of the others.
            let ended = of(rig, &[State::Aborted, State::Refused]);
            let from = if ended.is_empty() || dice.roll(4) == 0 {
                of(rig, &[State::Standing])
            } else {
                ended
            };
            let n = dice.one_of(from.into_iter().filter(|&n| rig.admits(n)).collect())?;
            if dice.roll(3) == 0 {
                rig.mined(n).await;
                return named(n, "mined");
            }
            rig.seen(n).await;
            named(n, "seen")
        }
        14 => {
            let standing = of(rig, &[State::Standing]);
            let from = standing.into_iter().filter(|&n| !rig.on_network(n));
            let n = dice.one_of(from.collect())?;
            rig.refused(n).await;
            named(n, "refused")
        }
        15 => {
            rig.back_up().await;
            Some("backup".into())
        }
        16 => {
            rig.switch().await;
            Some(format!("switch to {}", rig.active))
        }
        _ => {
            // A backup has a monitor of its own.
            let store = dice.roll(2) as usize;
            rig.recheck(&rig.stores[store]).await;
            Some(format!("recheck {store}"))
        }
    }
}

/// The history of `seed`; what it got wrong, with its steps.
async fn history(seed: u64) -> Vec<String> {
    let mut dice = Dice::new(seed);
    let mut rig = Rig::new().await;
    let mut done = vec![];
    for _ in 0..1 + dice.roll(3) {
        rig.receive().await;
        done.push("receive".to_string());
    }
    let mut wrong = vec![];
    for _ in 0..6 + dice.roll(20) {
        let Some(did) = step(&mut rig, &mut dice).await else {
            continue;
        };
        done.push(did);
        for w in rig.wrong(rig.store(), false).await {
            wrong.push(format!("active: {w}"));
        }
        for n in &rig.stay_failed {
            wrong.push(format!("active: STAYS FAILED {n}"));
        }
        if !wrong.is_empty() {
            break;
        }
    }
    if wrong.is_empty() {
        wrong = end(&rig).await;
    }
    let steps = done.join(", ");
    (wrong.into_iter())
        .map(|w| format!("seed {seed}: {w}\n    {steps}"))
        .collect()
}

/// A full sync, and what every store gets wrong after it.
async fn end(rig: &Rig) -> Vec<String> {
    let mut wrong = vec![];
    rig.back_up().await;
    let fresh = rig.fresh().await;
    let whole = rows(&rig.cuts[0].store).await;
    for cut in &rig.cuts[1..] {
        let cut_rows = rows(&cut.store).await;
        if cut_rows != whole {
            let (a, b) = (&whole, &cut_rows);
            let coins = a.0.iter().filter(|(k, v)| b.0.get(*k) != Some(v));
            let coins: Vec<_> = coins.map(|(k, v)| (k, v, b.0.get(k))).collect();
            let txs = a.1.iter().filter(|(k, v)| b.1.get(*k) != Some(v));
            let txs: Vec<_> = txs.map(|(k, v)| (k, v, b.1.get(k))).collect();
            wrong.push(format!("CUT {}: {coins:?} {txs:?}", cut.name));
        }
    }
    let mut stores = vec![
        ("active", rig.store()),
        ("backup", &rig.stores[1 - rig.active]),
        ("fresh", &fresh),
    ];
    stores.extend(rig.cuts.iter().map(|cut| (cut.name, &cut.store)));
    let mut first = None;
    for (name, store) in stores {
        for w in rig.wrong(store, false).await {
            wrong.push(format!("{name}, synced: {w}"));
        }
        rig.recheck(store).await;
        for w in rig.wrong(store, true).await {
            wrong.push(format!("{name}, re-checked: {w}"));
        }
        let listed = rig.listed(store).await;
        let active = first.get_or_insert_with(|| listed.clone());
        if *active != listed {
            let only = |a: &std::collections::BTreeSet<String>,
                        b: &std::collections::BTreeSet<String>| {
                a.difference(b).cloned().collect::<Vec<_>>()
            };
            wrong.push(format!(
                "LISTS {name}: here {:?} {:?} active {:?} {:?}",
                only(&listed.0, &active.0),
                only(&listed.1, &active.1),
                only(&active.0, &listed.0),
                only(&active.1, &listed.1)
            ));
        }
        for w in rig.picked_spent(store).await {
            wrong.push(format!("{name}: {w}"));
        }
    }
    wrong
}

/// Nothing is wrong at the active store now, nor at any after a full sync.
async fn holds(rig: &Rig) {
    assert_eq!(rig.stay_failed, [] as [usize; 0]);
    assert_eq!(rig.wrong(rig.store(), false).await, [] as [String; 0]);
    assert_eq!(end(rig).await, [] as [String; 0]);
}

/// An action made unsigned on A is signed on B, aborted there and seen on the
/// network: its change is the wallet's again.
#[tokio::test]
async fn change_of_an_action_signed_at_the_other_store_returns_when_it_is_seen() {
    let mut rig = Rig::new().await;
    rig.receive().await;
    let action = rig.create(1000, None).await.unwrap();
    rig.switch().await;
    rig.sign(action, Send::Delayed).await;
    assert!(rig.abort(action).await);
    rig.seen(action).await;
    holds(&rig).await;
}

/// X is given up, the backup hears of it, an unsigned action takes X's coin and
/// X is seen: every store records the spender the active one does, however
/// many rows a chunk carries.
#[tokio::test]
async fn a_coin_has_one_spender_whatever_the_size_of_a_chunk() {
    let mut rig = Rig::new().await;
    rig.receive().await;
    let x = rig.create(1000, Some(Send::Held)).await.unwrap();
    assert!(rig.abort(x).await);
    rig.back_up().await;
    let taker = rig.create(1000, None).await.unwrap();
    assert_eq!(rig.txs[x].inputs, rig.txs[taker].inputs);
    rig.seen(x).await;
    rig.back_up().await;
    let coins = rows(rig.store()).await.0;
    for cut in &rig.cuts {
        assert_eq!(rows(&cut.store).await.0, coins, "{}", cut.name);
    }
    holds(&rig).await;
}

/// The change of an action backed up unsigned takes its txid from the next
/// backup, and a store that takes over spends it.
#[tokio::test]
async fn change_backed_up_unsigned_is_spent_by_the_store_that_takes_over() {
    let mut rig = Rig::new().await;
    rig.receive().await;
    let action = rig.create(1000, None).await.unwrap();
    rig.back_up().await;
    rig.sign(action, Send::Now(true)).await;
    rig.back_up().await;
    let stored = "SELECT COUNT(*) FROM outputs o JOIN transactions t USING (transaction_id) \
                  WHERE o.txid IS NOT t.txid";
    for store in [&rig.stores[1], &rig.cuts[1].store] {
        let other: i64 = (::sqlx::query_scalar(stored).fetch_one(store.pool()).await).unwrap();
        assert_eq!(other, 0);
    }
    rig.switch().await;
    let payment = rig.create(1000, Some(Send::Delayed)).await;
    assert!(payment.is_some(), "the change is not offered");
    holds(&rig).await;
}

/// Made at A, aborted at B, mined with A active again: A, where its coin
/// waits for the chain, takes it back.
#[tokio::test]
async fn an_action_aborted_at_the_other_store_is_taken_back_when_mined() {
    let mut rig = Rig::new().await;
    rig.receive().await;
    let action = rig.create(1000, Some(Send::Held)).await.unwrap();
    rig.switch().await;
    assert!(rig.abort(action).await);
    rig.switch().await;
    rig.mined(action).await;
    holds(&rig).await;
}

/// A broadcaster refuses an action at A; B takes over, its re-check hears the
/// coin unspent and opens it; A takes over again and hears that the network
/// has the action after all: B closes the coin when it hears of that.
#[tokio::test]
async fn a_coin_one_store_heard_unspent_closes_when_the_other_hears_it_spent() {
    for back_at_a in [true, false] {
        let mut rig = Rig::new().await;
        rig.receive().await;
        let action = rig.create(1000, Some(Send::Delayed)).await.unwrap();
        rig.refused(action).await;
        if back_at_a {
            rig.switch().await;
            rig.recheck(rig.store()).await;
            rig.switch().await;
        } else {
            rig.back_up().await;
            rig.recheck(&rig.stores[1]).await;
        }
        rig.seen(action).await;
        rig.switch().await;
        holds(&rig).await;
    }
}

fn asked(name: &str, or: u64) -> u64 {
    std::env::var(name).map_or(or, |n| n.parse().unwrap())
}

/// Every history the generator makes from the suite's seeds.
#[test]
fn every_history_of_one_writer_keeps_the_promise() {
    let (first, seeds) = (asked("FIRST", 0), asked("HISTORIES", SEEDS));
    let next = std::sync::atomic::AtomicU64::new(first);
    let started = std::time::Instant::now();
    let threads = asked("THREADS", 3);
    let failed: Vec<(u64, Vec<String>)> = std::thread::scope(|scope| {
        let run = || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut failed = vec![];
            loop {
                let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if seed >= first + seeds {
                    return failed;
                }
                let one = std::panic::AssertUnwindSafe(|| runtime.block_on(history(seed)));
                let wrong = std::panic::catch_unwind(one)
                    .unwrap_or_else(|_| vec![format!("seed {seed}: PANIC")]);
                if !wrong.is_empty() {
                    failed.push((seed, wrong));
                }
            }
        };
        let runs: Vec<_> = (0..threads).map(|_| scope.spawn(run)).collect();
        (runs.into_iter())
            .flat_map(|run| run.join().unwrap())
            .collect()
    });
    println!(
        "{seeds} histories from seed {first}: {} wrong, {:?}",
        failed.len(),
        started.elapsed()
    );
    for (_, wrong) in failed.iter().take(200) {
        for w in wrong.iter().take(12) {
            println!("{w}");
        }
    }
    assert!(failed.is_empty(), "{} histories are wrong", failed.len());
}
