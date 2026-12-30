//! One coin is spent once in a received BEEF: no unproven transaction spends
//! a coin another transaction of the BEEF spends, and none names a coin in
//! two inputs. A coin is a txid and an output's number, so nothing is asked
//! of its maker, nor of the order the BEEF is written in: a proven spender
//! has the coin, and of two unproven ones the first.
//!
//! Two proven spenders refuse nothing here: their proofs are the headers' to
//! judge (step 6). Nor does one transaction carried twice.

use std::collections::hash_map::{Entry, HashMap};

use bsv_rs::transaction::beef_stream::{Hash32, TxBody};

use super::input_scripts::{no_unspent_output, refused};
use crate::error::Result;

/// An input that spends a coin.
#[derive(Clone, Copy)]
struct Spender {
    txid: Hash32,
    input: u32,
    /// The input's offset in the BEEF.
    at: u64,
    proven: bool,
}

/// The coins the transactions read so far spend, each with its spender.
#[derive(Default)]
pub(super) struct CoinSpends(HashMap<(Hash32, u32), Spender>);

impl CoinSpends {
    /// Takes the coins `txid` spends, `proven` when a path of the BEEF holds
    /// it, or refuses the input that spends one of them second.
    pub(super) fn read(&mut self, txid: Hash32, body: &TxBody, proven: bool) -> Result<()> {
        for (vin, input) in body.inputs.iter().enumerate() {
            let spender = Spender {
                txid,
                input: u32::try_from(vin).unwrap_or(u32::MAX),
                at: input.at,
                proven,
            };
            let first = match self.0.entry((input.prev, input.vout)) {
                Entry::Vacant(coin) => {
                    coin.insert(spender);
                    continue;
                }
                Entry::Occupied(coin) => *coin.get(),
            };
            let one_input = first.txid == txid && first.input == spender.input;
            let both_proven = first.txid != txid && first.proven && proven;
            if one_input || both_proven {
                continue;
            }
            let second = if proven && !first.proven {
                first
            } else {
                spender
            };
            return Err(refused(
                second.at,
                &second.txid,
                second.input,
                no_unspent_output(input.vout),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "coin_spends_tests.rs"]
mod tests;
