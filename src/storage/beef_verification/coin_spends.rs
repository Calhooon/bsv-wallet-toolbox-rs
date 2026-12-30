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

/// A coin: its maker's txid and the output's number.
pub(crate) type Coin = (Hash32, u32);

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
    pub(crate) fn refuse_a_second_spender(&self) -> Result<()> {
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
    use bsv_rs::primitives::encoding::Reader;
    use bsv_rs::transaction::{Beef, BeefStream, Transaction};

    impl CoinSpends {
        /// What a bundle's transactions spend, from its bytes.
        pub(crate) fn add_bytes(&mut self, bytes: &[u8]) -> Result<()> {
            // An entry names a BUMP by its place in its own bundle.
            self.paths.clear();
            for element in BeefStream::new(bytes) {
                self.read(&element.map_err(super::super::stream_error)?);
            }
            Ok(())
        }

        /// The same of a bundle in hand, its bytes not written nor read
        /// again: a refusal's offset is not known here.
        pub(crate) fn add_held(&mut self, beef: &Beef) -> Result<()> {
            for entry in beef.txs() {
                let coins = match (entry.tx(), entry.raw_tx()) {
                    (Some(tx), _) => inputs_of(tx)?,
                    (None, Some(raw)) => inputs_in(raw)?,
                    (None, None) => continue,
                };
                let by = entry.txid();
                let path = entry.bump_index().and_then(|at| beef.bumps().get(at));
                let by_wire = *by.as_wire_bytes();
                if path.is_some_and(|path| path.contains(by)) {
                    let spends = coins.into_iter().map(|coin| (coin, by_wire));
                    self.proven.extend(spends);
                    continue;
                }
                let spends = coins.into_iter().enumerate();
                self.unproven.extend(spends.map(|(vin, coin)| CoinSpend {
                    by: by_wire,
                    vin,
                    at: 0,
                    coin,
                }));
            }
            Ok(())
        }

        pub(crate) fn proven(&self) -> impl Iterator<Item = (Coin, Hash32)> + '_ {
            self.proven.iter().copied()
        }

        pub(crate) fn unproven(&self) -> impl Iterator<Item = (Coin, Hash32)> + '_ {
            self.unproven.iter().map(|spend| (spend.coin, spend.by))
        }
    }

    fn inputs_of(tx: &Transaction) -> Result<Vec<Coin>> {
        let mut coins = Vec::with_capacity(tx.inputs().len());
        for input in tx.inputs() {
            coins.push((input.get_source_txid_bytes()?, input.source_output_index));
        }
        Ok(coins)
    }

    /// The coins the bytes of a transaction spend, its scripts passed over.
    fn inputs_in(raw: &[u8]) -> Result<Vec<Coin>> {
        let mut reader = Reader::new(raw);
        reader.read_u32_le()?;
        let mut coins = Vec::new();
        for _ in 0..reader.read_var_int()? {
            let mut from = [0u8; 32];
            from.copy_from_slice(reader.read_bytes(32)?);
            coins.push((from, reader.read_u32_le()?));
            let script = reader.read_var_int_num()?;
            reader.read_bytes(script)?;
            reader.read_u32_le()?;
        }
        Ok(coins)
    }

    /// The check over `bundles` as one.
    pub(crate) fn one_coin_once(bundles: &[&[u8]]) -> Result<()> {
        let mut spends = CoinSpends::default();
        for bytes in bundles {
            spends.add_bytes(bytes)?;
        }
        spends.refuse_a_second_spender()
    }
}
#[cfg(any(feature = "sqlite", feature = "mysql"))]
pub(crate) use of_a_store::one_coin_once;
