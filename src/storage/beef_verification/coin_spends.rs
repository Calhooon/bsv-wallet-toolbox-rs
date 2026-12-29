//! ONE COIN IS SPENT ONCE, the one check every door that is given a bundle
//! makes: no unproven transaction spends a coin another transaction of the
//! bundle spends. A coin is a txid and an output's number, so it asks nothing
//! of the coin's maker, which a bundle may name by its txid alone, and nothing
//! of the order the bundle is written in: a proven spender has the coin, and
//! of two unproven ones the first.

use super::live_word;
use crate::{Error, Result};
use bsv_rs::transaction::beef_stream::{Element, Hash32, SpendRefusal};
use std::collections::{HashMap, HashSet};

type Coin = (Hash32, u32);

/// An input of an unproven transaction.
struct CoinSpend {
    by: Hash32,
    vin: usize,
    /// The input's offset in its bundle.
    at: u64,
    coin: Coin,
}

impl CoinSpend {
    /// The refusal of a coin another transaction spends, at this input.
    fn refused(&self) -> Error {
        let why = SpendRefusal::OutputNotAvailable { vout: self.coin.1 };
        live_word::refused(self.at, self.by, u32::try_from(self.vin).ok(), why)
    }
}

/// What the transactions of a bundle spend.
#[derive(Default)]
pub(crate) struct CoinSpends {
    /// The txids each BUMP of the bundle holds as leaves, in its order.
    paths: Vec<HashSet<Hash32>>,
    proven: Vec<(Coin, Hash32)>,
    unproven: Vec<CoinSpend>,
}

impl CoinSpends {
    pub(super) fn read(&mut self, element: &Element) {
        let (txid, bump_index, body) = match element {
            Element::Bump(bump) => return self.paths.push(bump.proven().copied().collect()),
            Element::Tx {
                txid,
                bump_index,
                body,
                ..
            } => (txid, bump_index, body),
            Element::TxidOnly { .. } => return,
        };
        let coins = body.inputs.iter().map(|input| (input.prev, input.vout));
        if bump_index.is_some_and(|index| self.holds(index, txid)) {
            return self.proven.extend(coins.map(|coin| (coin, *txid)));
        }
        let inputs = body.inputs.iter().zip(coins).enumerate();
        self.unproven
            .extend(inputs.map(|(vin, (input, coin))| CoinSpend {
                by: *txid,
                vin,
                at: input.at,
                coin,
            }));
    }

    /// Whether the BUMP at `index` holds `txid`, which is what proves it: an
    /// entry that names a path of other transactions is an unproven one.
    fn holds(&self, index: u64, txid: &Hash32) -> bool {
        let path = usize::try_from(index).ok().and_then(|i| self.paths.get(i));
        path.is_some_and(|path| path.contains(txid))
    }

    /// Refuses the first unproven transaction that spends a coin another one
    /// has.
    pub(super) fn refuse_a_second_spender(&self) -> Result<()> {
        let mut has: HashMap<Coin, Hash32> = self.proven.iter().copied().collect();
        // An entry with no proof of a transaction another entry proves.
        let proven: HashSet<Hash32> = self.proven.iter().map(|(_, by)| *by).collect();
        for spend in self.unproven.iter().filter(|s| !proven.contains(&s.by)) {
            if *has.entry(spend.coin).or_insert(spend.by) != spend.by {
                return Err(spend.refused());
            }
        }
        Ok(())
    }
}

#[cfg(any(feature = "sqlite", feature = "mysql"))]
mod of_a_store {
    use super::*;
    use bsv_rs::transaction::BeefStream;

    /// The check over `bundles` as one.
    pub(crate) fn one_coin_once(bundles: &[&[u8]]) -> Result<()> {
        let mut spends = CoinSpends::default();
        for bytes in bundles {
            // An entry names a BUMP by its place in its own bundle.
            spends.paths.clear();
            for element in BeefStream::new(*bytes) {
                spends.read(&element.map_err(super::super::stream_error)?);
            }
        }
        spends.refuse_a_second_spender()
    }
}
#[cfg(any(feature = "sqlite", feature = "mysql"))]
pub(crate) use of_a_store::one_coin_once;
