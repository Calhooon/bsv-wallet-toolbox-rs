//! A measurement, not a rule (#1076): what bsv-rs answers, since 0.12, for
//! real spends of real mainnet coins made before Genesis, with this crate's
//! own height rule (`input_word`) left out. No door reads this.

use super::*;
use bsv_rs::block::ChainParams;
use bsv_rs::script::Word;

const SPENDS: &str = include_str!("../../../test_vectors/transactions/pre_genesis_spends.json");

/// Each recorded spend under the standard word of a spend mined today, its
/// coin one block before Genesis. The coin's own height is not in the record:
/// the block that spent it is, and lies below Genesis.
///
/// At 0.12.0: 22 spends, 12 valid (all of block 500,000, signed with
/// `SIGHASH_FORKID`); the 10 refused were signed before that flag existed, the
/// first block 170's (`The signature must use SIGHASH_FORKID.`).
///
/// `cargo test --lib real_spends_of_pre_genesis_coins -- --ignored --nocapture`
#[test]
#[ignore = "a measurement for the pre-Genesis rule; it holds no door"]
fn real_spends_of_pre_genesis_coins_under_the_librarys_verdict() {
    let chain = ChainParams::mainnet();
    let word = chain
        .word_for_input(
            Word::Standard,
            Some(chain.chronicle_height + 1),
            Some(chain.genesis_height - 1),
        )
        .unwrap();
    let record: serde_json::Value = serde_json::from_str(SPENDS).unwrap();
    let (mut spends, mut valid, mut largest, mut refused) = (0, 0, 0, Vec::new());
    for spend in record["spends"].as_array().unwrap() {
        let txid = spend["txid"].as_str().unwrap();
        let spent_at = spend["spent_at"].as_u64().unwrap();
        assert!(spent_at < u64::from(chain.genesis_height));
        let raw = hex::decode(record["transactions"][txid].as_str().unwrap()).unwrap();
        let (hash, body) = read_tx(&raw).unwrap();
        assert_eq!(display_hex(&hash), txid);
        let vin = usize::try_from(spend["input"].as_u64().unwrap()).unwrap();
        let coin = Coin {
            satoshis: spend["satoshis"].as_u64().unwrap(),
            script: hex::decode(spend["lock"].as_str().unwrap()).unwrap().into(),
        };
        spends += 1;
        let cache = transaction_cache(&body);
        match judge_input(Ok(word), hash, &body, vin, &coin, cache, 1 << 31) {
            Ok(work) => {
                valid += 1;
                largest = largest.max(work);
            }
            Err(error) => refused.push(format!("spent at {spent_at}: {error}")),
        }
    }
    println!("{spends} spends, {valid} valid, largest charge {largest}");
    println!("first refused: {:?}", refused.first());
    for line in &refused {
        println!("  {line}");
    }
    assert_eq!(spends, valid + refused.len());
}
