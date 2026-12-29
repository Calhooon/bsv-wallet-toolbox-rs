//! The size of a transaction and the fee this build charges for it: the one
//! rule, for the store that makes change, the wallet that checks a draft and a
//! host that names a fee before an action is built (#1014).
//!
//! ```
//! use bsv_wallet_toolbox_rs::storage::fees::{calculate_transaction_size, fee_for_size};
//! // One P2PKH input, a P2PKH payment and one change output.
//! let size = calculate_transaction_size(&[107], &[25, 25]);
//! assert_eq!((size, fee_for_size(size)), (226, 23));
//! ```

/// The rate `createAction` builds at, in satoshis per 1,000 bytes.
pub(crate) const DEFAULT_FEE_RATE_SAT_PER_KB: u64 = 101;

/// P2PKH unlocking script length (107 bytes typical).
pub(crate) const P2PKH_UNLOCKING_SCRIPT_LENGTH: u32 = 107;

/// The fee in satoshis `createAction` charges for a transaction of `size`
/// bytes: the size times this build's rate over 1,000, rounded up.
pub fn fee_for_size(size: u64) -> u64 {
    fee_at_rate(size, DEFAULT_FEE_RATE_SAT_PER_KB)
}

/// `size` bytes at `rate` satoshis per 1,000 bytes, rounded up.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "the product of two 64-bit numbers is held in 128 bits"
)]
pub(crate) fn fee_at_rate(size: u64, rate: u64) -> u64 {
    let fee = (u128::from(size) * u128::from(rate)).div_ceil(1000);
    u64::try_from(fee).unwrap_or(u64::MAX)
}

/// The size in bytes of a transaction with inputs of these unlocking script
/// lengths and outputs of these locking script lengths, as `createAction`
/// sizes one.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "lengths of 32 bits held in memory: 2^31 of them are needed to fill 64 bits"
)]
pub fn calculate_transaction_size(
    input_script_lengths: &[u32],
    output_script_lengths: &[u32],
) -> u64 {
    // Transaction overhead: version (4) + locktime (4) + input count varint + output count varint
    let mut size: u64 = 4 + 4;

    // Input count varint
    size += var_int_size(input_script_lengths.len() as u64);

    // Each input: txid (32) + vout (4) + script length varint + script + sequence (4)
    for script_len in input_script_lengths {
        size += 32 + 4 + var_int_size(*script_len as u64) + *script_len as u64 + 4;
    }

    // Output count varint
    size += var_int_size(output_script_lengths.len() as u64);

    // Each output: satoshis (8) + script length varint + script
    for script_len in output_script_lengths {
        size += 8 + var_int_size(*script_len as u64) + *script_len as u64;
    }

    size
}

/// Returns the size of a varint encoding.
fn var_int_size(value: u64) -> u64 {
    if value < 253 {
        1
    } else if value <= 0xFFFF {
        3
    } else if value <= 0xFFFFFFFF {
        5
    } else {
        9
    }
}

#[cfg(test)]
#[path = "fees_tests.rs"]
mod tests;
