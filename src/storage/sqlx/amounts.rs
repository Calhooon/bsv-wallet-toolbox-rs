//! What an amount of satoshis is, and the amounts `createAction` adds and
//! stores. An amount is a whole number from 0 to the supply ([`held`], and
//! [`IS_AMOUNT`] in SQL), and a coin has an index too ([`IS_COIN`]): a stored
//! row that holds another is no coin, is not counted and is not sent on. A
//! sum is a checked sum, and the one conversion to the signed amount a row
//! holds, and the one back, judge at full width: what cannot be held is a
//! refusal. A listing leaves out a row that is no coin and names it
//! ([`NotAmounts`]).

use sqlx::sqlite::SqliteRow;

use super::stored_rows::{get, index, shown, whole};
use crate::error::{Error, Result};
use crate::wallet::create_args::{supply, MAX_SATOSHIS};

/// The amount a row holds; `None` where it holds none.
pub(super) fn held(satoshis: i64) -> Option<u64> {
    u64::try_from(satoshis)
        .ok()
        .filter(|amount| *amount <= MAX_SATOSHIS)
}

/// [`held`] in SQL, in one comparison, as it is asked of every row a listing
/// counts: a type asked by name costs several times as much. The bits (51 of
/// them, which the supply fits in) of a value below 0, of a fraction, of a
/// text and of bytes are another value than it is, and so is the remainder of
/// one above the supply.
macro_rules! is_amount {
    () => {
        concat!(
            "(o.satoshis = (o.satoshis & 2251799813685247) % (",
            supply!(),
            " + 1))"
        )
    };
}

/// [`index`] in SQL, in the same way: 31 bits.
macro_rules! is_index {
    () => {
        "(o.vout = (o.vout & 2147483647))"
    };
}

/// [`index`] in SQL, of a row `o`: where it holds none, no other output is
/// asked about in its place.
pub(super) const IS_INDEX: &str = is_index!();

/// [`held`] in SQL, of a row `o`.
pub(super) const IS_AMOUNT: &str = is_amount!();

/// Whether an output's row `o` is a coin, in SQL: it holds an amount, and an
/// index as [`index`] reads it.
pub(super) const IS_COIN: &str = concat!("(", is_amount!(), " AND ", is_index!(), ")");

/// Whether a commission's row `o` is one, in SQL: it holds an amount, and
/// whether it is redeemed.
pub(super) const IS_OWED: &str =
    concat!("(", is_amount!(), " AND typeof(o.is_redeemed) = 'integer')");

/// Whether a proof's row `p` holds a block's height and a place in the block,
/// in SQL.
pub(super) const IS_PROOF: &str =
    "(typeof(p.height) = 'integer' AND p.height BETWEEN 0 AND 4294967295 \
     AND typeof(p.idx) = 'integer' AND p.idx >= 0)";

/// The net amount an action's row holds: no further from 0 than the supply,
/// either way; `None` where it holds none.
pub(super) fn net_held(satoshis: i64) -> Option<i64> {
    (satoshis.unsigned_abs() <= MAX_SATOSHIS).then_some(satoshis)
}

/// [`net_held`] in SQL, of a row `o`.
pub(super) const IS_NET: &str = concat!(
    "(typeof(o.satoshis) = 'integer' AND o.satoshis BETWEEN -",
    supply!(),
    " AND ",
    supply!(),
    ")"
);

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

/// `sum` less each of `sums`, for [`signed`].
#[expect(
    clippy::arithmetic_side_effects,
    reason = "three numbers of 64 bits at most, in 128"
)]
pub(super) fn less<const N: usize>(sum: u64, sums: [u64; N]) -> i128 {
    sums.iter()
        .fold(i128::from(sum), |left, sum| left - i128::from(*sum))
}

/// The amount the row holds, which `what` names.
pub(super) fn of_row(what: impl std::fmt::Display, row: &SqliteRow) -> Result<u64> {
    let stored = whole(row, "satoshis")?;
    stored.and_then(held).ok_or_else(|| {
        let satoshis = shown(row, "satoshis");
        Error::ValidationError(format!(
            "{what} is stored with {satoshis} satoshis, which is not an amount"
        ))
    })
}

/// The rows one listing met that hold no amount or no index: an output's,
/// which it leaves out, and an action's net amount, which it reads as 0. Said
/// in one warning.
#[derive(Default)]
pub(super) struct NotAmounts {
    rows: Vec<(&'static str, i64, String)>,
}

impl NotAmounts {
    /// The most rows the warning names; it says how many there are.
    const NAMED: usize = 10;

    /// The index and the amount an output's row holds; `None`, and noted,
    /// where it is no coin.
    pub(super) fn read(&mut self, row: &SqliteRow) -> Result<Option<(u32, u64)>> {
        let amount = whole(row, "satoshis")?.and_then(held);
        let vout = whole(row, "vout")?.and_then(index);
        if let (Some(vout), Some(amount)) = (vout, amount) {
            return Ok(Some((vout, amount)));
        }
        let held = match amount {
            None => shown(row, "satoshis"),
            Some(_) => format!("vout {}", shown(row, "vout")),
        };
        let id = get(row, "output_id")?;
        self.rows.push(("outputs.outputId", id, held));
        Ok(None)
    }

    /// The net amount an action's row holds; 0, and noted, where it is none.
    pub(super) fn read_net(&mut self, row: &SqliteRow) -> Result<i64> {
        if let Some(net) = whole(row, "satoshis")?.and_then(net_held) {
            return Ok(net);
        }
        let id = get(row, "transaction_id")?;
        let held = shown(row, "satoshis");
        self.rows.push(("transactions.transactionId", id, held));
        Ok(0)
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
            "a stored row holds no amount of satoshis, or no index of an output: an output is left out, an action's net amount reads as 0"
        );
    }
}

fn cannot_be_held(what: &str) -> Error {
    Error::ValidationError(format!("{what}: more satoshis than an amount can hold"))
}
