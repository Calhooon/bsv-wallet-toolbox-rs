//! What the read of the withheld change costs: it grows with the records and
//! with what is built on the payments they name, never with the coins; and that
//! the walk withholds what its words say, over made lines of every shape.

use super::super::reorg_tests::{seed_user, storage};
use super::super::spends::tests::assert_sought;
use super::super::spends::{Line, Member};
use super::*;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Every read of `outputs` and `transactions` seeks the key of a row a record
/// leads to.
#[tokio::test]
async fn the_withheld_change_is_sought_and_not_scanned() {
    let s = storage().await;
    for sql in [INPUTS_SQL, RECORDED_SQL, FREE_SQL] {
        assert_sought(&s, sql).await;
    }
}

type PlainPlace = ((u8, i64), bool, bool, Option<i64>, i64);

/// [`withheld_of_line`] as its words say it, pass after pass over all that is
/// left: the square of a group, and the cube of a chain.
fn as_the_words_say(
    line: &Line,
    coins: &[&Coin],
    stands_as: &HashMap<i64, Stood>,
    as_they: AsThey<'_>,
) -> BTreeMap<i64, Option<i64>> {
    let checked = line.on_a_checked_proof(stands_as);
    let mined: HashSet<i64> = line.mined().union(&checked).copied().collect();
    let stands = |id: &i64| line.stands(*id, &mined);
    let stood = |id: &i64| stands_as.get(id).copied().unwrap_or_default();

    let mut withheld = BTreeMap::new();
    let ended = line.members.iter();
    let ended = ended.filter(|(id, m)| m.status == "failed" && !stood(id).checked);
    for (id, _) in ended {
        withhold_plainly(line, *id, None, &checked, &mut withheld);
    }
    let mut spent: BTreeMap<i64, Vec<usize>> = BTreeMap::new();
    let mut holds: Vec<Option<i64>> = vec![None; coins.len()];
    for (at, coin) in coins.iter().enumerate() {
        for by in coin.by.iter().filter(|by| stands(by)) {
            if mined.contains(by) {
                holds[at].get_or_insert(*by);
            } else {
                spent.entry(*by).or_default().push(at);
            }
        }
    }
    // What each of them is built on, of those still to be judged.
    let mut ground: HashMap<i64, Vec<i64>> = HashMap::new();
    for id in spent.keys() {
        for above in built_over(line, *id, &checked) {
            if above != *id && spent.contains_key(&above) {
                ground.entry(above).or_default().push(*id);
            }
        }
    }
    let built_on = line.own_makers(stands_as).into_iter();
    let built_on = line.with_what_it_is_built_on(built_on);
    let place = |id: &i64| -> PlainPlace {
        let Stood {
            received,
            word,
            kept,
            ..
        } = stood(id);
        let word = word.filter(|_| received);
        let ahead = match (kept.filter(|_| built_on.contains(id)), as_they) {
            (Some(kept), _) => (0, kept.saturating_neg()),
            _ if !built_on.contains(id) => (3, 0),
            (None, AsThey::CameToStand(new) | AsThey::WereBrought(new)) if !new.contains(id) => {
                (1, 0)
            }
            (None, AsThey::WereBrought(_)) => (2, 0),
            _ => (3, 0),
        };
        (ahead, received, word.is_none(), word, *id)
    };
    let ahead = |other: &i64, id: &i64, at: usize| {
        let (theirs, ours) = (place(other), place(id));
        let own = !theirs.1 && !ours.1 && theirs.0 == ours.0;
        match coins[at].named.filter(|_| own) {
            Some(named) if named == *other => true,
            Some(named) if named == *id => false,
            _ => theirs < ours,
        }
    };
    let mut left: Vec<i64> = spent.keys().copied().collect();
    left.sort_by_key(place);
    let mut open: HashSet<i64> = left.iter().copied().collect();
    while !left.is_empty() {
        let mut waiting = Vec::new();
        let mut first_grounded = None;
        let mut moved = false;
        for id in left {
            if withheld.contains_key(&id) {
                open.remove(&id);
                moved = true;
                continue;
            }
            let ours = &spent[&id];
            if let Some(holder) = ours.iter().find_map(|at| holds[*at]) {
                withhold_plainly(line, id, Some(holder), &checked, &mut withheld);
                open.remove(&id);
                moved = true;
                continue;
            }
            // One withheld since is open no more.
            let is_open = |other: &i64| open.contains(other) && !withheld.contains_key(other);
            let grounded = !ground.get(&id).into_iter().flatten().any(is_open);
            let is_first = |at: &usize| {
                let others = coins[*at].by.iter().filter(|by| **by != id && is_open(by));
                !others.into_iter().any(|other| ahead(other, &id, *at))
            };
            if grounded && ours.iter().all(is_first) {
                for at in ours {
                    holds[*at] = Some(id);
                }
                open.remove(&id);
                moved = true;
                continue;
            }
            if grounded && first_grounded.is_none() {
                first_grounded = Some(id);
            }
            waiting.push(id);
        }
        if let Some(id) = first_grounded.filter(|_| !moved) {
            for at in &spent[&id] {
                holds[*at] = Some(id);
            }
            open.remove(&id);
            waiting.retain(|other| *other != id);
        } else if !moved {
            // None of them stands on ground: a ring of parents, which no
            // bytes make.
            for id in &waiting {
                withhold_plainly(line, *id, None, &checked, &mut withheld);
            }
            break;
        }
        left = waiting;
    }
    withheld
}

/// `id` and what is built on it, no further than one `completed` or of
/// `checked`.
fn built_over(line: &Line, id: i64, checked: &HashSet<i64>) -> BTreeSet<i64> {
    let mut over = BTreeSet::new();
    let mut next = vec![id];
    while let Some(id) = next.pop() {
        if over.insert(id) {
            let built = line.children(id).map(|(_, by)| by);
            let open = |by: &i64| {
                let word = line.members.get(by).map(|m| m.status.as_str());
                word.is_some_and(|word| word != "completed") && !checked.contains(by)
            };
            next.extend(built.filter(open));
        }
    }
    over
}

fn withhold_plainly(
    line: &Line,
    id: i64,
    holder: Option<i64>,
    checked: &HashSet<i64>,
    withheld: &mut BTreeMap<i64, Option<i64>>,
) {
    for id in built_over(line, id, checked) {
        withheld.entry(id).or_insert(holder);
    }
}

/// A line of up to nine of any word, linked by the coins they share and by what
/// each is built on, in any order of the rows.
fn a_line(rng: &mut StdRng) -> (Line, Vec<Coin>, HashMap<i64, Stood>) {
    let count = rng.gen_range(2..=9i64);
    // The place in the line of each row: a parent may have the higher one.
    let mut rows: Vec<i64> = (1..=count).collect();
    for at in (1..rows.len()).rev() {
        rows.swap(at, rng.gen_range(0..=at));
    }
    let mut line = Line::default();
    let mut stood = HashMap::new();
    for id in 1..=count {
        let status = match rng.gen_range(0..20) {
            0 | 1 => "failed",
            2 => "completed",
            _ => "unproven",
        };
        let member = Member {
            txid: Some(format!("{id:064x}")),
            status: status.into(),
            proven: status == "completed" && rng.gen_bool(0.7),
        };
        line.members.insert(id, member);
        let place = Stood {
            received: rng.gen_bool(0.6),
            word: rng.gen_bool(0.7).then(|| rng.gen_range(0..4)),
            checked: rng.gen_bool(0.04),
            kept: rng.gen_bool(0.3).then(|| rng.gen_range(1..4)),
        };
        stood.insert(id, place);
    }
    for at in 1..rows.len() {
        for _ in 0..rng.gen_range(0..3) {
            let on = rows[rng.gen_range(0..at)];
            line.spends
                .insert((on, Some(rng.gen_range(0..3)), rows[at]));
        }
    }
    let coins = (0..rng.gen_range(1..6u32))
        .map(|vout| {
            let by: BTreeSet<i64> = (0..rng.gen_range(1..5))
                .map(|_| rng.gen_range(1..=count))
                .collect();
            let named = by.first().copied().filter(|_| rng.gen_bool(0.4));
            Coin {
                outpoint: Some(("aa".repeat(32), vout)),
                row: named.map(|_| i64::from(vout)),
                named,
                by,
            }
        })
        .collect();
    (line, coins, stood)
}

/// Over 60,000 made lines the walk withholds exactly those its words say, and
/// names as the holder one that spends a coin the withheld one, or what that is
/// built on, spends.
#[test]
fn the_walk_withholds_what_its_words_say() {
    let mut rng = StdRng::seed_from_u64(1_128);
    let (mut withheld_in, mut held_for) = (0, 0);
    for _ in 0..60_000 {
        let (line, coins, stood) = a_line(&mut rng);
        let coins: Vec<&Coin> = coins.iter().collect();
        let new: Vec<i64> = (1..10).filter(|_| rng.gen_bool(0.2)).collect();
        let as_they = match rng.gen_range(0..3) {
            0 => AsThey::Stand,
            1 => AsThey::CameToStand(&new),
            _ => AsThey::WereBrought(&new),
        };
        let walked = withheld_of_line(&line, &coins, &stood, as_they);
        let said = as_the_words_say(&line, &coins, &stood, as_they);
        let ids = |withheld: &BTreeMap<i64, Option<i64>>| -> Vec<i64> {
            withheld.keys().copied().collect()
        };
        assert_eq!(ids(&walked), ids(&said), "{line:?} {stood:?}");
        withheld_in += walked.len();
        for (id, holder) in walked {
            let Some(holder) = holder else { continue };
            held_for += 1;
            let below = line.with_what_it_is_built_on([id].into_iter());
            let shares = |coin: &&&Coin| {
                coin.by.contains(&holder) && coin.by.iter().any(|by| below.contains(by))
            };
            assert!(coins.iter().any(|coin| shares(&coin)), "{id} for {holder}");
        }
    }
    println!("{withheld_in} withheld, {held_for} of them for another's coin");
    assert!(held_for > 20_000);
}

/// A chain of 20,000, each with the lower row than what it is built on, beside
/// one that wants the first one's coin, and each wanting a coin with the next
/// but one: the walk is over at once. Pass after pass it is the cube.
#[test]
fn the_walk_of_a_long_chain_is_as_long_as_the_chain() {
    let count = 20_000i64;
    let mut line = Line::default();
    let mut stood = HashMap::new();
    let mut coins = Vec::new();
    for id in 0..=count {
        let member = Member {
            txid: None,
            status: "unproven".into(),
            proven: false,
        };
        line.members.insert(id, member);
        stood.insert(id, Stood::default());
        if id > 1 {
            line.spends.insert((id, Some(0), id - 1));
        }
        let by = [id, (id + 2).min(count)].into();
        coins.push(Coin {
            outpoint: Some(("aa".repeat(32), u32::try_from(id).unwrap())),
            row: None,
            named: None,
            by,
        });
    }
    let coins: Vec<&Coin> = coins.iter().collect();
    let from = std::time::Instant::now();
    let withheld = withheld_of_line(&line, &coins, &stood, AsThey::Stand);
    println!("{} withheld in {:?}", withheld.len(), from.elapsed());
    assert!(!withheld.is_empty());
}

/// A store of `chain` unproven payments of the wallet each built on the one
/// before, and of `pairs` coins two received payments spend, the first of the
/// chain one of the first two. The steps SQLite takes to record the pairs and to
/// read what is withheld.
async fn steps_over(chain: i64, pairs: i64) -> u64 {
    let store = storage().await;
    let id = |n: i64| format!("{n:064x}");
    let (user, _) = seed_user(&store).await;
    let mut conn = store.write_tx().await.unwrap();
    let mut spending = Vec::new();
    for at in 0..2 * pairs + chain {
        let (kind, source, vout) = match at < 2 * pairs {
            true => (0, "ff".repeat(32), at / 2),
            false if at == 2 * pairs => (1, id(1), 0),
            false => (1, id(at), 0),
        };
        let row = "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
                   version, lock_time, description, txid) \
                   VALUES (?, 'unproven', ?, ?, 0, 1, 0, 'made', ?) RETURNING transaction_id";
        let row: i64 = sqlx::query_scalar(row)
            .bind(user)
            .bind(id(at + 1))
            .bind(kind)
            .bind(id(at + 1))
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        sqlx::query("INSERT INTO tx_inputs VALUES (?, ?, ?, 0)")
            .bind(&source)
            .bind(vout)
            .bind(id(at + 1))
            .execute(&mut *conn)
            .await
            .unwrap();
        if kind == 0 {
            spending.push((row, (source, u32::try_from(vout).unwrap())));
        }
    }
    let steps = Arc::new(AtomicU64::new(0));
    let count = steps.clone();
    let mut handle = conn.lock_handle().await.unwrap();
    handle.set_progress_handler(10, move || {
        count.fetch_add(1, Ordering::Relaxed);
        true
    });
    drop(handle);
    let now = chrono::Utc::now();
    record_shared_on(&mut conn, user, spending, now)
        .await
        .unwrap();
    let mut withheld = WithheldOnce::default();
    withheld.read(&mut conn, user).await.unwrap();
    let withheld = withheld.judged.unwrap().withheld;
    assert_eq!(withheld.len(), usize::try_from(pairs).unwrap());
    steps.load(Ordering::Relaxed)
}

/// Four times the chain, or the pairs, is four times the work.
#[tokio::test]
async fn the_records_cost_what_the_chain_and_the_pairs_are_long() {
    for (what, few, many) in [
        ("a chain", steps_over(250, 1), steps_over(1_000, 1)),
        ("pairs", steps_over(0, 100), steps_over(0, 400)),
    ]
    .map(|(what, few, many)| (what, Box::pin(few), Box::pin(many)))
    {
        let (few, many) = (few.await, many.await);
        println!("{what}: {few}, and four times as many {many}");
        assert!(many < 6 * few, "{what}: {few}, {many}");
    }
}
