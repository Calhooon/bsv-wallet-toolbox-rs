//! What the read of the withheld change costs: it grows with the records and
//! with what is built on the payments they name, never with the coins; and that
//! the walk withholds what its words say, over made lines of every shape.

use super::super::reorg_tests::{seed_user, storage};
use super::super::spends::tests::assert_sought;
use super::super::spends::{Line, Member};
use super::super::which_wait::{which_wait, One};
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
    assert_sought(&s, &held_sql()).await;
}

/// What bars the coins an action names is asked in as many statements for
/// fifty of them as for one, over what they are built on together.
#[tokio::test]
async fn what_bars_the_coins_named_is_asked_once_for_all_of_them() {
    use bsv_rs::script::LockingScript;
    use bsv_rs::transaction::{Beef, Transaction, TransactionInput, TransactionOutput};
    let s = storage().await;
    let (user, _) = seed_user(&s).await;
    let made = |on: bsv_rs::Txid, vout: u32, outputs: usize| {
        let output =
            |_| TransactionOutput::new(1_000, LockingScript::from_binary(&[0x51]).unwrap());
        let mut input = TransactionInput::new(on, vout);
        input.unlocking_script = Some(bsv_rs::script::UnlockingScript::new());
        Transaction::with_params(1, vec![input], (0..outputs).map(output).collect(), 0)
    };
    let mut beef = Beef::new();
    let mut tip = bsv_rs::Txid::from_hex(&"11".repeat(32)).unwrap();
    for _ in 0..50 {
        let tx = made(tip, 0, 50);
        tip = tx.txid();
        beef.merge_raw_tx(tx.to_binary(), None).unwrap();
    }
    let mut makers = Vec::new();
    for vout in 0..50 {
        let tx = made(tip, vout, 1);
        makers.push(tx.id());
        beef.merge_raw_tx(tx.to_binary(), None).unwrap();
    }
    let mut conn = s.pool().acquire().await.unwrap();
    let mut asked = Vec::new();
    for count in [1, 10, 50] {
        let named: BTreeSet<String> = makers[..count].iter().cloned().collect();
        let from = ASKED.get();
        let mut withheld = WithheldOnce::default();
        let bars = withheld.bars(&mut conn, user, named, Some(&beef));
        let mut bars = bars.await.unwrap();
        asked.push(ASKED.get() - from);
        assert!(makers[..count].iter().all(|maker| bars.of(maker).is_none()));
        assert_eq!(bars.clear.len(), 50 + 1 + count, "each looked at once");
    }
    println!("statements for 1, 10 and 50 coins over a chain of 50: {asked:?}");
    assert!(
        asked[0] > 0 && asked.iter().all(|count| *count == asked[0]),
        "{asked:?}"
    );
}

/// Those of `line` that wait, by the words of the order alone (`which_wait`).
fn as_the_words_say(
    line: &Line,
    coins: &[&Coin],
    stands_as: &HashMap<i64, Stood>,
    as_they: AsThey<'_>,
) -> BTreeSet<i64> {
    let checked = line.on_a_checked_proof(stands_as);
    let in_the_chain = line.mined();
    let is_completed = |id: &i64| line.members[id].status == "completed";
    let all = line.members.iter().map(|(id, member)| {
        // A kept proof shows nothing beside a completed one of its coin.
        let in_doubt = !in_the_chain.contains(id)
            && (coins.iter()).any(|coin| coin.by.contains(id) && coin.by.iter().any(is_completed));
        let of_checked = checked.contains(id) && !in_doubt;
        let numbered = coins.iter().enumerate();
        let spends = numbered.filter(|(_, coin)| coin.by.contains(id));
        let on = line.spends.iter().filter(|(_, _, by)| by == id);
        let one = One {
            ended: member.status == "failed" && !stands_as[id].checked,
            proven: member.status == "completed" || of_checked,
            mined: in_the_chain.contains(id) || of_checked,
            spends: spends.map(|(at, _)| at).collect(),
            on: on.map(|(maker, _, _)| *maker).collect(),
        };
        (*id, one)
    });
    let built_on = line.own_makers(stands_as).into_iter();
    let built_on = line.with_what_it_is_built_on(built_on);
    which_wait(&all.collect(), |id, coin: Option<&usize>| {
        let stood = stands_as[&id];
        let word = stood.word.filter(|_| stood.received);
        let ahead = match (stood.kept.filter(|_| built_on.contains(&id)), as_they) {
            (Some(kept), _) => (0, -kept),
            _ if !built_on.contains(&id) => (3, 0),
            (None, AsThey::CameToStand(new) | AsThey::WereBrought(new)) if !new.contains(&id) => {
                (1, 0)
            }
            (None, AsThey::WereBrought(_)) => (2, 0),
            _ => (3, 0),
        };
        let named = coin.is_some_and(|at| coins[*at].named == Some(id));
        let not_named = !stood.received && !named;
        (ahead, stood.received, not_named, word.is_none(), word, id)
    })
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
        let ids: BTreeSet<i64> = walked.keys().copied().collect();
        assert_eq!(ids, said, "{line:?} {stood:?}");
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
