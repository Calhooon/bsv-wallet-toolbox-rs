use bsv_rs::transaction::beef_stream::InputRef;

use super::*;

const MAKER: Hash32 = [9; 32];
const FIRST: Hash32 = [1; 32];
const SECOND: Hash32 = [2; 32];

type Coins<'a> = &'a [(Hash32, u32)];
type Answer = std::result::Result<(), String>;

/// A transaction that spends `coins`, its inputs' offsets from `at`.
fn spending(at: u64, coins: Coins) -> TxBody {
    let input = |(vin, (prev, vout)): (u64, &(Hash32, u32))| InputRef {
        at: at + vin,
        prev: *prev,
        vout: *vout,
        script: 0..0,
        sequence: u32::MAX,
    };
    TxBody {
        raw: vec![],
        version: 1,
        inputs: (0..).zip(coins).map(input).collect(),
        outputs: vec![],
        lock_time: 0,
    }
}

/// The answer to `txs` in their order: a txid, whether it is proven, and the
/// coins it spends; the n-th one's inputs are at offsets from 100 n.
fn read(txs: &[(Hash32, bool, Coins)]) -> Answer {
    let mut spends = CoinSpends::default();
    (1..).zip(txs).try_for_each(|(n, (txid, proven, coins))| {
        let body = spending(100 * n, coins);
        let answer = spends.read(*txid, &body, *proven);
        answer.map_err(|e| e.to_string())
    })
}

fn refusal(at: u64, input: u32, txid: Hash32, vout: u32) -> Answer {
    Err(refused(at, &txid, input, no_unspent_output(vout)).to_string())
}

#[test]
fn a_proven_spender_has_the_coin_and_of_two_unproven_ones_the_first() {
    let coin: Coins = &[(MAKER, 4)];
    for (proven, second) in [
        ([false, false], (200, SECOND)),
        ([true, false], (200, SECOND)),
        ([false, true], (100, FIRST)),
    ] {
        let answer = read(&[(FIRST, proven[0], coin), (SECOND, proven[1], coin)]);
        assert_eq!(answer, refusal(second.0, 0, second.1, 4), "{proven:?}");
    }
    let both = read(&[(FIRST, true, coin), (SECOND, true, coin)]);
    assert_eq!(both, Ok(()), "two proofs are the headers' to judge");
}

#[test]
fn one_coin_in_two_inputs_is_refused_at_the_later_input() {
    let coins: Coins = &[(MAKER, 0), (MAKER, 1), (MAKER, 0)];
    for proven in [false, true] {
        let answer = read(&[(FIRST, proven, coins)]);
        assert_eq!(answer, refusal(102, 2, FIRST, 0), "{proven}");
    }
}

#[test]
fn coins_spent_once_and_a_transaction_carried_twice_are_taken() {
    let first: Coins = &[(MAKER, 0), (SECOND, 1)];
    let second: Coins = &[(MAKER, 1), (FIRST, 0)];
    for proven in [false, true] {
        let txs = [
            (FIRST, proven, first),
            (SECOND, false, second),
            (FIRST, proven, first),
        ];
        assert_eq!(read(&txs), Ok(()));
    }
}
