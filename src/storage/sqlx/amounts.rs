//! The amounts `createAction` adds and stores, in satoshis. A sum is a
//! checked sum, and the one conversion to the signed amount a row holds, and
//! the one back, judge at full width: what cannot be held is a refusal.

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

fn cannot_be_held(what: &str) -> Error {
    Error::ValidationError(format!("{what}: more satoshis than an amount can hold"))
}
