//! The amounts `createAction` adds and stores, in satoshis. A sum is a
//! checked sum, and the one conversion to the signed amount a row holds, and
//! the one back, judge at full width: what cannot be held is a refusal. A
//! listing leaves out a row that holds no amount and names it ([`NotAmounts`]).

use crate::error::{Error, Result};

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
    u64::try_from(satoshis).map_err(|_| {
        Error::ValidationError(format!(
            "{what} is stored with {satoshis} satoshis, which is not an amount"
        ))
    })
}

/// The rows of `outputs` one listing met that hold no amount, which it leaves
/// out: said once a call, in one warning.
#[derive(Default)]
pub(super) struct NotAmounts {
    rows: Vec<(i64, i64)>,
}

impl NotAmounts {
    /// The most rows the warning names; it says how many there are.
    const NAMED: usize = 10;

    /// The amount the row `output_id` holds; `None`, and noted, where it is none.
    pub(super) fn read(&mut self, output_id: i64, satoshis: i64) -> Option<u64> {
        let amount = u64::try_from(satoshis).ok();
        if amount.is_none() {
            self.rows.push((output_id, satoshis));
        }
        amount
    }

    pub(super) fn warn(mut self, listing: &'static str) {
        self.rows.sort_unstable();
        self.rows.dedup();
        if self.rows.is_empty() {
            return;
        }
        let named = self.rows.iter().take(Self::NAMED);
        let named = named.map(|(id, held)| format!("outputs.outputId {id} holds {held}"));
        tracing::warn!(
            listing,
            count = self.rows.len(),
            rows = %named.collect::<Vec<_>>().join(", "),
            "a stored output holds no amount of satoshis and is left out"
        );
    }
}

fn cannot_be_held(what: &str) -> Error {
    Error::ValidationError(format!("{what}: more satoshis than an amount can hold"))
}
