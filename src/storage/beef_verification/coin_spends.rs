//! ONE COIN IS SPENT ONCE, the one check every door that is given a bundle
//! makes: no unproven transaction spends a coin another transaction of the
//! bundle spends. At `createAction` one of the two is what the call brings or
//! names, or the action itself: two that are both the store's own are not
//! looked at. A coin is a txid and an output's number, so it asks nothing
//! of the coin's maker, which a bundle may name by its txid alone, and nothing
//! of the order the bundle is written in: a proven spender has the coin, and
//! of two unproven ones the first.

use super::live_word;
use crate::{Error, Result};
use bsv_rs::transaction::beef_stream::{Element, Hash32, SpendRefusal};
use std::collections::{HashMap, HashSet};

/// A coin: its maker's txid and the output's number.
pub(crate) type Coin = (Hash32, u32);

/// The coins a call names in its `inputs`.
#[derive(Default)]
pub(crate) struct Named {
    pub all: HashSet<Coin>,
    /// Those of them the store does not hold as spent already.
    pub open: HashSet<Coin>,
}

/// An input of a transaction.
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
    proven: Vec<CoinSpend>,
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
        let is_proven = bump_index.is_some_and(|index| self.holds(index, txid));
        let inputs = body.inputs.iter().zip(coins).enumerate();
        let spends = if is_proven {
            &mut self.proven
        } else {
            &mut self.unproven
        };
        spends.extend(inputs.map(|(vin, (input, coin))| CoinSpend {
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
    /// has, where one of the two is `asked` about.
    pub(super) fn refuse_a_second_spender(&self, asked: impl Fn(&Hash32) -> bool) -> Result<()> {
        let mut has: HashMap<Coin, Hash32> = HashMap::new();
        for CoinSpend { coin, by, .. } in &self.proven {
            let first = has.entry(*coin).or_insert(*by);
            if asked(by) {
                *first = *by;
            }
        }
        // An entry with no proof of a transaction another entry proves.
        let proven: HashSet<Hash32> = self.proven.iter().map(|spend| spend.by).collect();
        for spend in self.unproven.iter().filter(|s| !proven.contains(&s.by)) {
            let first = has.entry(spend.coin).or_insert(spend.by);
            if *first != spend.by && (asked(first) || asked(&spend.by)) {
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

    impl CoinSpends {
        fn add_bytes(&mut self, bytes: &[u8]) -> Result<()> {
            // An entry names a BUMP by its place in its own bundle.
            self.paths.clear();
            for element in BeefStream::new(bytes) {
                self.read(&element.map_err(super::super::stream_error)?);
            }
            Ok(())
        }
    }

    /// The check of an action: over what the store and the call `assembled`
    /// and the whole of the `caller`'s bundle as one, since the assembly
    /// leaves out what no input reaches. A transaction is the call's where the
    /// caller's bundle carries its bytes or it is among the `named`, whose
    /// coins the call spends by name, though the store holds it too. Two of
    /// which neither is the call's refuse nothing.
    ///
    /// The action spends the `named` itself: what it was `assembled` over
    /// spends none of them. That is asked here of the `open` ones: of a row
    /// that is spent its own refusal tells more, with a review of who spends it.
    pub(crate) fn one_coin_once(
        assembled: Option<&[u8]>,
        caller: Option<&[u8]>,
        named: &Named,
    ) -> Result<()> {
        if caller.is_none() && named.all.is_empty() {
            return Ok(());
        }
        let mut brought = CoinSpends::default();
        caller.map_or(Ok(()), |bytes| brought.add_bytes(bytes))?;
        let proven = brought.proven.iter().map(|spend| spend.by);
        let unproven = brought.unproven.iter().map(|spend| spend.by);
        let calls: HashSet<Hash32> = proven
            .chain(unproven)
            .chain(named.all.iter().map(|(maker, _)| *maker))
            .collect();
        let mut spends = CoinSpends::default();
        assembled.map_or(Ok(()), |bytes| spends.add_bytes(bytes))?;
        let mut below = spends.proven.iter().chain(&spends.unproven);
        if let Some(spend) = below.find(|spend| named.open.contains(&spend.coin)) {
            return Err(spend.refused());
        }
        spends.proven.append(&mut brought.proven);
        spends.unproven.append(&mut brought.unproven);
        spends.refuse_a_second_spender(|by| calls.contains(by))
    }
}
#[cfg(any(feature = "sqlite", feature = "mysql"))]
pub(crate) use of_a_store::one_coin_once;
