//! What an amount of satoshis is, and the amounts `createAction` adds and
//! stores. An amount is a whole number from 0 to the supply ([`held`], and
//! [`IS_AMOUNT`] in SQL): a stored row that holds another is no coin, is not
//! counted and is not sent on. A sum is a checked sum, and the one conversion
//! to the signed amount a row holds, and the one back, judge at full width:
//! what cannot be held is a refusal. A listing leaves out a row that holds no
//! amount and names it ([`NotAmounts`]).

use crate::error::{Error, Result};
use crate::wallet::create_args::{supply, MAX_SATOSHIS};

/// The amount a row holds; `None` where it holds none.
pub(super) fn held(satoshis: i64) -> Option<u64> {
    u64::try_from(satoshis)
        .ok()
        .filter(|amount| *amount <= MAX_SATOSHIS)
}

/// [`held`] in SQL, of a row `o`.
pub(super) const IS_AMOUNT: &str = concat!("o.satoshis BETWEEN 0 AND ", supply!());

/// The net amount an action's row holds: no further from 0 than the supply,
/// either way; `None` where it holds none.
pub(super) fn net_held(satoshis: i64) -> Option<i64> {
    (satoshis.unsigned_abs() <= MAX_SATOSHIS).then_some(satoshis)
}

/// [`net_held`] in SQL, of a row `o`.
pub(super) const IS_NET: &str = concat!("o.satoshis BETWEEN -", supply!(), " AND ", supply!());

/// `sum` and what a row that holds `satoshis` adds to it.
pub(super) fn and_held(sum: i64, satoshis: i64) -> i64 {
    sum.saturating_add(held(satoshis).map_or(0, |_| satoshis))
}

/// The sum of `amounts`; `what` names them where it cannot be held.
pub(super) fn total(what: &str, amounts: impl IntoIterator<Item = u64>) -> Result<u64> {
    amounts
        .into_iter()
        .try_fold(0u64, u64::checked_add)
        .ok_or_else(|| cannot_be_held(what))
}

/// `amount` as a row holds it, or a difference of two sums, taken in `i128`;
/// `what` names it where it cannot be held.
pub(super) fn signed(what: &str, amount: impl Into<i128>) -> Result<i64> {
    i64::try_from(amount.into()).map_err(|_| cannot_be_held(what))
}

/// The amount the row `what` names holds.
pub(super) fn of_row(what: impl std::fmt::Display, satoshis: i64) -> Result<u64> {
    held(satoshis).ok_or_else(|| {
        Error::ValidationError(format!(
            "{what} is stored with {satoshis} satoshis, which is not an amount"
        ))
    })
}

/// The rows one listing met that hold no amount: an output's, which it leaves
/// out, and an action's net amount, which it reads as 0. Said in one warning.
#[derive(Default)]
pub(super) struct NotAmounts {
    rows: Vec<(&'static str, i64, i64)>,
}

impl NotAmounts {
    /// The most rows the warning names; it says how many there are.
    const NAMED: usize = 10;

    /// The amount the row `output_id` holds; `None`, and noted, where it is none.
    pub(super) fn read(&mut self, output_id: i64, satoshis: i64) -> Option<u64> {
        let amount = held(satoshis);
        if amount.is_none() {
            self.rows.push(("outputs.outputId", output_id, satoshis));
        }
        amount
    }

    /// The net amount the row `transaction_id` holds; 0, and noted, where it
    /// is none.
    pub(super) fn read_net(&mut self, transaction_id: i64, satoshis: i64) -> i64 {
        net_held(satoshis).unwrap_or_else(|| {
            let row = ("transactions.transactionId", transaction_id, satoshis);
            self.rows.push(row);
            0
        })
    }

    pub(super) fn warn(mut self, listing: &'static str) {
        self.rows.sort_unstable();
        self.rows.dedup();
        if self.rows.is_empty() {
            return;
        }
        let named = self.rows.iter().take(Self::NAMED);
        let named = named.map(|(row, id, held)| format!("{row} {id} holds {held}"));
        tracing::warn!(
            listing,
            count = self.rows.len(),
            rows = %named.collect::<Vec<_>>().join(", "),
            "a stored row holds no amount of satoshis: an output is left out, an action's net amount reads as 0"
        );
    }
}

fn cannot_be_held(what: &str) -> Error {
    Error::ValidationError(format!("{what}: more satoshis than an amount can hold"))
}
