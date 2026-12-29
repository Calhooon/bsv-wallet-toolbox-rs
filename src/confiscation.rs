//! Whether a transaction is a confiscation transaction, one a node takes only
//! from a list it holds. The key library says which are, through
//! `check_inputs`; this crate reads no byte of its own for it.

use bsv_rs::transaction::{check_inputs, CoinFacts, CoinOrigin, CoinsRefusal, Transaction};

/// The library's answer for `tx`. The coins it spends decide nothing here, so
/// each is said to be there.
pub(crate) fn is_one(tx: &Transaction) -> bool {
    let coin = |_: &_, _| Some(CoinFacts::new(0, CoinOrigin::Unmined));
    check_inputs(tx, 0, coin) == Err(CoinsRefusal::ConfiscationNotJudged)
}
