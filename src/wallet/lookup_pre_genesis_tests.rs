//! #1076: discovery keeps no output whose BEEF holds an unproven spend of a
//! coin made before Genesis, in any shape of the BEEF. Each BEEF here is
//! written by hand: the library's writer would put it in its own order.

use bsv_rs::transaction::Transaction;

use super::*;

/// An entry of a hand-written BEEF: the transaction and the BUMP it names.
type Entry<'a> = (&'a Transaction, Option<u8>);

/// The door's answer: `None` where the whole answer is declined at a budget,
/// else whether the output is kept.
type Answer = Option<bool>;
const KEPT: Answer = Some(true);
const DROPPED: Answer = Some(false);
const DECLINED: Answer = None;

/// A transaction locked by `OP_EQUAL`, one a `lock_time`. Each spends an
/// outside coin of its own, so two of them in a BEEF spend no coin twice.
fn coin(lock_time: u32) -> Transaction {
    let mut tx = transaction(LockingScript::from_hex("87").unwrap());
    tx.set_lock_time(lock_time);
    tx.inputs_mut()[0].sequence = u32::MAX;
    tx.inputs_mut()[0].source_output_index = lock_time;
    tx
}

/// [`coin`] spending `parents`' outputs, each named by its index, with `1 1`.
fn spender(parents: &[(&Transaction, u32)]) -> Transaction {
    let mut tx = coin(0);
    *tx.inputs_mut() = parents
        .iter()
        .map(|(p, vout)| equal_input(p, *vout))
        .collect();
    tx
}

/// Alice's token, spending output 0 of each of `parents` with `1 1`.
async fn token_over(parents: &[&Transaction]) -> Transaction {
    let mut tx = transaction(alices_token(&alice(2).await));
    *tx.inputs_mut() = parents.iter().map(|p| equal_input(p, 0)).collect();
    tx
}

/// Output 0 of `subject` in an Atomic BEEF of `bumps`, each a transaction and
/// its height, and `entries`, both in the order given.
fn wire(subject: &Transaction, bumps: &[(&Transaction, u32)], entries: &[Entry]) -> OutputListItem {
    let mut bytes = vec![1, 1, 1, 1];
    bytes.extend(hex::decode(subject.id()).unwrap().iter().rev());
    bytes.extend([1, 0, 0xbe, 0xef, bumps.len() as u8]);
    for (tx, height) in bumps {
        let beef = Beef::from_binary(&proven(tx, *height)).unwrap();
        bytes.extend(beef.bumps()[0].to_binary().unwrap());
    }
    bytes.push(entries.len() as u8);
    for (tx, bump) in entries {
        bytes.extend(tx.to_binary());
        match bump {
            Some(index) => bytes.extend([1, *index]),
            None => bytes.push(0),
        }
    }
    at(bytes, 0)
}

/// The door's answer on `output` under `chain`.
async fn answer(output: OutputListItem, chain: &ChainParams) -> Answer {
    let tracker = Tracker {
        height: 3_000_000,
        ..tracker()
    };
    let kept = overlay_certificates(vec![output], &tracker, chain).await;
    kept.ok().map(|kept| kept.len() == 1)
}

/// The answers of `shape`, given the coin's height and the network's Genesis,
/// for a coin one block below Genesis and one at it, on mainnet and testnet.
async fn at_the_line(shape: impl Fn(u32, u32) -> OutputListItem) -> Vec<Answer> {
    let mut answers = Vec::new();
    for chain in [ChainParams::mainnet(), ChainParams::testnet()] {
        let genesis = chain.genesis_height;
        for height in [genesis - 1, genesis] {
            answers.push(answer(shape(height, genesis), &chain).await);
        }
    }
    answers
}

/// One block below Genesis is dropped and the Genesis block kept, twice.
const THE_LINE: [Answer; 4] = [DROPPED, KEPT, DROPPED, KEPT];

#[tokio::test]
async fn a_spender_after_its_parent_rests_on_its_height() {
    let parent = coin(0);
    let token = token_over(&[&parent]).await;
    let shape = |height, _| {
        let entries = [(&parent, Some(0)), (&token, None)];
        wire(&token, &[(&parent, height)], &entries)
    };
    assert_eq!(at_the_line(shape).await, THE_LINE);
}

#[tokio::test]
async fn a_spender_ahead_of_its_parent_rests_on_its_height() {
    let parent = coin(0);
    let token = token_over(&[&parent]).await;
    let shape = |height, _| {
        let entries = [(&token, None), (&parent, Some(0))];
        wire(&token, &[(&parent, height)], &entries)
    };
    assert_eq!(at_the_line(shape).await, THE_LINE);
}

/// The parent's entry names no BUMP, so the reader judges its own input too,
/// over a coin made after Genesis; a BUMP carries its txid all the same.
#[tokio::test]
async fn a_parent_that_names_no_bump_has_the_height_of_the_bump_that_carries_it() {
    let grand = coin(0);
    let parent = spender(&[(&grand, 0)]);
    let token = token_over(&[&parent]).await;
    let shape = |height, genesis| {
        let bumps = [(&parent, height), (&grand, genesis + 10)];
        let entries = [(&grand, Some(1)), (&parent, None), (&token, None)];
        wire(&token, &bumps, &entries)
    };
    assert_eq!(at_the_line(shape).await, THE_LINE);
}

/// The last BUMP on the wire gives the height, as bsv-rs's reader takes it,
/// whichever BUMP the parent's entry names.
#[tokio::test]
async fn a_parent_in_two_bumps_has_the_height_of_the_last() {
    let parent = coin(0);
    let token = token_over(&[&parent]).await;
    for named in [0, 1] {
        let shape = |height, genesis: u32| {
            let other = if height < genesis {
                genesis
            } else {
                genesis - 1
            };
            let bumps = [(&parent, other), (&parent, height)];
            let entries = [(&parent, Some(named)), (&token, None)];
            wire(&token, &bumps, &entries)
        };
        assert_eq!(at_the_line(shape).await, THE_LINE, "names BUMP {named}");
    }
}

/// `grand`'s spender of exactly 64 bytes, locked by `OP_NOP OP_EQUAL`.
fn of_64_bytes(grand: &Transaction) -> Transaction {
    let mut tx = spender(&[(grand, 0)]);
    tx.outputs_mut()[0].locking_script = LockingScript::from_hex("6187").unwrap();
    assert_eq!(tx.to_binary().len(), 64);
    tx
}

/// A transaction of 64 bytes is proven by no BUMP: a coin of it has no height,
/// and its spender is kept on either side of it on the wire.
#[tokio::test]
async fn a_parent_of_64_bytes_has_no_height() {
    let grand = coin(0);
    let parent = of_64_bytes(&grand);
    let token = token_over(&[&parent]).await;
    for token_ahead in [false, true] {
        let shape = |height, genesis| {
            let bumps = [(&parent, height), (&grand, genesis + 10)];
            let mut entries = [(&grand, Some(1)), (&parent, Some(0)), (&token, None)];
            if token_ahead {
                entries.reverse();
            }
            wire(&token, &bumps, &entries)
        };
        assert_eq!(at_the_line(shape).await, [KEPT; 4], "ahead: {token_ahead}");
    }
}

/// And its own spend is an unproven one, whatever BUMP its entry names.
#[tokio::test]
async fn a_spender_of_64_bytes_rests_on_its_parents_height() {
    let grand = coin(0);
    let parent = of_64_bytes(&grand);
    let token = token_over(&[&parent]).await;
    let shape = |height, genesis| {
        let bumps = [(&grand, height), (&parent, genesis + 10)];
        let entries = [(&grand, Some(0)), (&parent, Some(1)), (&token, None)];
        wire(&token, &bumps, &entries)
    };
    assert_eq!(at_the_line(shape).await, THE_LINE);
}

/// A spender written twice, once naming the BUMP that proves it and once none,
/// is an unproven one in either order.
#[tokio::test]
async fn a_spender_written_with_its_bump_and_without_rests_on_its_parents_height() {
    let early = coin(1);
    let old = spender(&[(&early, 0)]);
    let token = token_over(&[&old]).await;
    let (proven, bare) = ((&old, Some(1)), (&old, None));
    for copies in [[proven, bare], [bare, proven]] {
        let shape = |height, genesis| {
            let bumps = [(&early, height), (&old, genesis + 10)];
            let entries = [(&early, Some(0)), copies[0], copies[1], (&token, None)];
            wire(&token, &bumps, &entries)
        };
        assert_eq!(at_the_line(shape).await, THE_LINE);
    }
}

/// A BEEF that holds such a spend and one past the work budget is dropped,
/// whichever stands first on the wire and whichever the reader would judge
/// first; without the early coin the answer is declined at the budget.
#[tokio::test]
async fn a_pre_genesis_coin_is_answered_before_a_spend_past_the_work_budget() {
    let genesis = ChainParams::mainnet().genesis_height;
    let early = coin(1);
    let mut late = coin(2);
    let lone = late.outputs()[0].clone();
    late.outputs_mut().push(lone);
    let costly = spender(&[(&late, 0), (&late, 1)]);
    let old = spender(&[(&early, 0)]);
    let token = token_over(&[&costly, &old]).await;

    let mut fits = 0;
    while answer_under(spending(&late, 1).await, fits).await.is_err() {
        fits += 1;
        assert!(fits < 1024, "one input's spend never fit");
    }
    let two = answer_under(spending(&late, 2).await, fits).await;
    assert!(two.is_err(), "two inputs' spend fits");
    let (e, l) = ((&early, Some(0)), (&late, Some(1)));
    let (c, o, t) = ((&costly, None), (&old, None), (&token, None));
    let mut answers = Vec::new();
    for height in [genesis - 1, genesis] {
        for entries in [
            [e, l, o, c, t], // judged in this order: the old coin first
            [e, l, c, o, t], // the costly spend first
            [e, c, o, l, t], // the costly spend held for its parent: the old coin first
            [l, o, c, e, t], // the old coin's held for its parent: the costly spend first
        ] {
            let bumps = [(&early, height), (&late, HEIGHT)];
            if height == genesis {
                // Nothing but the budget stands against the shape.
                let ample = answer_under(wire(&token, &bumps, &entries), u64::MAX).await;
                assert_eq!(ample.unwrap(), 1);
            }
            let kept = answer_under(wire(&token, &bumps, &entries), fits).await;
            answers.push(kept.ok().map(|kept| kept == 1));
        }
    }
    assert_eq!(answers, [[DROPPED; 4], [DECLINED; 4]].concat());
}

/// One coin is spent once in a BEEF: with two proven transactions that spend
/// the same coin it is no evidence, in either order; with a coin each it is.
#[tokio::test]
async fn a_beef_that_spends_one_coin_twice_is_dropped() {
    let one = coin(1);
    for (outside, answered) in [(1, DROPPED), (2, KEPT)] {
        let mut other = coin(2);
        other.inputs_mut()[0].source_output_index = outside;
        let token = token_over(&[&one, &other]).await;
        let bumps = [(&one, HEIGHT), (&other, HEIGHT + 1)];
        let (a, b, t) = ((&one, Some(0)), (&other, Some(1)), (&token, None));
        for entries in [[a, b, t], [b, a, t]] {
            let output = wire(&token, &bumps, &entries);
            assert_eq!(answer(output, &ChainParams::mainnet()).await, answered);
        }
    }
}

/// The same where one of the two is not proven: whichever stands first.
#[tokio::test]
async fn a_beef_that_spends_one_coin_twice_is_dropped_where_one_spender_is_unproven() {
    let maker = coin(0);
    let bare = spender(&[(&maker, 0)]);
    let mut mined = bare.clone();
    mined.set_lock_time(1);
    let token = token_over(&[&bare, &mined]).await;
    let bumps = [(&maker, HEIGHT), (&mined, HEIGHT + 1)];
    let (m, b, p) = ((&maker, Some(0)), (&bare, None), (&mined, Some(1)));
    for entries in [[m, b, p, (&token, None)], [m, p, b, (&token, None)]] {
        let output = wire(&token, &bumps, &entries);
        assert_eq!(answer(output, &ChainParams::mainnet()).await, DROPPED);
    }
}
