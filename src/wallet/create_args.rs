//! Create argument validation shared by the wallet and storage doors (#416).
//!
//! `Wallet::create_action` runs it ahead of its own work, as ts-stack@edf6e03
//! Wallet.ts:1154 runs validateCreateActionArgs before any storage call; the
//! sqlx door runs the same checks where it always did.

use super::internalize_args::{
    validate_array_bound, validate_description, validate_label, MAXIMUM_WALLET_COLLECTION_ITEMS,
};
use super::label::{is_brc177_no_send_label, is_txid, normalize_label, received_rule_names};
use crate::error::{Error, Result};
use bsv_rs::transaction::beef_stream::StreamError;
use bsv_rs::transaction::BeefStream;

// =============================================================================
// Constants
// =============================================================================

/// The figure of [`MAX_SATOSHIS`], for the SQL text that names it too.
macro_rules! supply {
    () => {
        2_100_000_000_000_000
    };
}
#[cfg(feature = "sqlite")]
pub(crate) use supply;

/// Maximum satoshi value (total BTC supply in satoshis).
pub(crate) const MAX_SATOSHIS: u64 = supply!();

/// Special satoshi value indicating "use maximum possible".
pub(crate) const MAX_POSSIBLE_SATOSHIS: u64 = 2_099_999_999_999_999;

/// Minimum description length.
const MIN_DESCRIPTION_LENGTH: usize = 5;

/// Maximum description length.
const MAX_DESCRIPTION_LENGTH: usize = 2000;

/// `MAXIMUM_SEND_WITH_TRANSACTIONS` at validationHelpers.ts:69, sendWith's
/// own bound in validateSendWith (137).
pub(crate) const MAXIMUM_SEND_WITH_TRANSACTIONS: usize = 1000;

/// BRC-177's expiry prefix (ts-stack@edf6e03 `brc177NoSendExpiry.ts:4`).
const BRC177_NO_SEND_EXPIRY_PREFIX: &str = "p nosend expiry ";

/// `Number.MAX_SAFE_INTEGER`, the bound of `Number.isSafeInteger`.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

/// The reference's refusal on a store without the BRC-177 capability
/// (`createNoSendExpiryAction.ts:202`); the port has none.
const BRC177_UNSUPPORTED: &str = "Active storage does not support BRC-177 noSend expiry";

// =============================================================================
// Validation
// =============================================================================

/// signAction's `sendWith` (ts-stack@edf6e03 validationHelpers.ts:823,
/// validateSignActionOptions calling validateSendWith at 136-144): the bound
/// at 137, then the duplicate transaction IDs at 140-142, then the 999 rule
/// at 871-876.
pub(crate) fn validate_sign_action_send_with(send_with: &[bsv_rs::Txid]) -> Result<()> {
    validate_array_bound(send_with.len(), "sendWith", MAXIMUM_SEND_WITH_TRANSACTIONS)?;
    let mut seen = std::collections::HashSet::new();
    if !send_with.iter().all(|txid| seen.insert(txid)) {
        return Err(Error::ValidationError(
            "The sendWith parameter must be unique transaction IDs".to_string(),
        ));
    }
    // validateSignActionArgs (871-876): the signed transaction joins the set.
    if send_with.len() >= MAXIMUM_SEND_WITH_TRANSACTIONS {
        return Err(Error::ValidationError(format!(
            "The sendWith parameter must be at most {} transaction IDs when the signed transaction joins the broadcast set",
            MAXIMUM_SEND_WITH_TRANSACTIONS - 1
        )));
    }
    Ok(())
}

/// The refusal of an action that is `noSend` beside a non-empty `sendWith`,
/// at both doors: the create door's validator and `signAction` (the
/// action's `noSend` said at the sign or cached from its create).
pub(crate) const NO_SEND_BESIDE_SEND_WITH: &str = "noSend and sendWith cannot be combined: a noSend action is not sent, and sendWith sends the named transactions with this action";

/// Refuses an action that is `no_send` while `sendWith` names `named` txids.
pub(crate) fn refuse_no_send_beside_send_with(no_send: bool, named: usize) -> Result<()> {
    if no_send && named > 0 {
        return Err(Error::ValidationError(NO_SEND_BESIDE_SEND_WITH.to_string()));
    }
    Ok(())
}

/// The total of the request's outputs, at most [`MAX_SATOSHIS`]: the rule of
/// the validation, and the amount a spending permission is asked for. This
/// crate holds the total to it beside each output, where it differs from the
/// reference's `validationHelpers.ts`.
pub(crate) fn outputs_total(args: &bsv_rs::wallet::CreateActionArgs) -> Result<u64> {
    let outputs = args.outputs.as_deref().unwrap_or_default();
    total_of_outputs(outputs.iter().map(|output| output.satoshis))
}

/// The total of outputs of `amounts`, at most [`MAX_SATOSHIS`].
pub(crate) fn total_of_outputs(amounts: impl IntoIterator<Item = u64>) -> Result<u64> {
    amounts
        .into_iter()
        .try_fold(0u64, u64::checked_add)
        .filter(|total| *total <= MAX_SATOSHIS)
        .ok_or_else(|| {
            Error::ValidationError(format!(
                "The outputs parameter must be outputs that total at most {MAX_SATOSHIS} satoshis"
            ))
        })
}

/// The refusal of output `at`, of more than [`MAX_SATOSHIS`].
pub(crate) fn past_the_supply(at: impl std::fmt::Display) -> Error {
    Error::ValidationError(format!(
        "outputs[{at}]: satoshis exceeds maximum value of {MAX_SATOSHIS}"
    ))
}

/// Validates create action arguments.
pub(crate) fn validate_create_action_args(args: &bsv_rs::wallet::CreateActionArgs) -> Result<()> {
    validate_description(&args.description)?;

    // ts-stack@edf6e03 validationHelpers.ts validateCreateActionArgs order
    // (749-808): description (755), inputs (758), outputs (759, each
    // output's tags last at 639; then their total, this crate's own),
    // labels (762), options (763), the inputBEEF envelope (775), then the
    // duplicate input outpoints (784). Each array's validateArray bound
    // (105-114) runs ahead of its items.

    // Validate inputs
    if let Some(ref inputs) = args.inputs {
        validate_array_bound(inputs.len(), "inputs", MAXIMUM_WALLET_COLLECTION_ITEMS)?;
        for (i, input) in inputs.iter().enumerate() {
            // Check for unlocking script or length
            if input.unlocking_script.is_none() && input.unlocking_script_length.is_none() {
                return Err(Error::ValidationError(format!(
                    "inputs[{}]: unlockingScript or unlockingScriptLength required",
                    i
                )));
            }

            // ts-stack@edf6e03 validationHelpers.ts:522-530,595 requires non-empty hex.
            if input.unlocking_script.as_ref().is_some_and(Vec::is_empty) {
                return Err(Error::ValidationError(
                    "The unlockingScript parameter must be hexadecimal string.".to_string(),
                ));
            }
            // BRCs@5119a9b wallet/0100.md:649 requires a positive length.
            if input.unlocking_script_length == Some(0) {
                return Err(Error::ValidationError(
                    "The unlockingScriptLength parameter must be a positive integer.".to_string(),
                ));
            }

            // If both are provided, verify length matches
            if let (Some(ref script), Some(length)) =
                (&input.unlocking_script, input.unlocking_script_length)
            {
                if script.len() as u32 != length {
                    return Err(Error::ValidationError(format!(
                        "inputs[{}]: unlocking script length mismatch: actual {} vs specified {}",
                        i,
                        script.len(),
                        length
                    )));
                }
            }
        }
    }

    // Validate outputs
    if let Some(ref outputs) = args.outputs {
        validate_array_bound(outputs.len(), "outputs", MAXIMUM_WALLET_COLLECTION_ITEMS)?;
        for (i, output) in outputs.iter().enumerate() {
            // Validate locking script is not empty
            if output.locking_script.is_empty() {
                return Err(Error::ValidationError(format!(
                    "outputs[{}]: locking script cannot be empty",
                    i
                )));
            }

            // Validate satoshis
            if output.satoshis > MAX_SATOSHIS && output.satoshis != MAX_POSSIBLE_SATOSHIS {
                return Err(past_the_supply(i));
            }

            // Validate output description
            if output.output_description.len() < MIN_DESCRIPTION_LENGTH {
                return Err(Error::ValidationError(format!(
                    "outputs[{}]: output description length must be between {} and {}",
                    i, MIN_DESCRIPTION_LENGTH, MAX_DESCRIPTION_LENGTH
                )));
            }

            // Validate basket if specified
            if let Some(ref basket) = output.basket {
                if basket.is_empty() {
                    return Err(Error::ValidationError(format!(
                        "outputs[{}]: basket cannot be empty when specified",
                        i
                    )));
                }
            }

            // Validate tags
            if let Some(ref tags) = output.tags {
                validate_array_bound(tags.len(), "tags", MAXIMUM_WALLET_COLLECTION_ITEMS)?;
                for (j, tag) in tags.iter().enumerate() {
                    if tag.is_empty() {
                        return Err(Error::ValidationError(format!(
                            "outputs[{}].tags[{}]: tag cannot be empty",
                            i, j
                        )));
                    }
                }
            }
        }
    }
    outputs_total(args)?;

    // Validate labels
    if let Some(ref labels) = args.labels {
        validate_array_bound(labels.len(), "labels", MAXIMUM_WALLET_COLLECTION_ITEMS)?;
        for label in labels {
            validate_label(label)?;
            refuse_rule_for_no_payment(label)?;
        }
    }

    // Options (763, validateCreateActionOptions at 650-674): knownTxids'
    // bound at 662, noSendChange's at 667 ahead of its duplicates, sendWith's
    // own bound at 137 (validateSendWith, called at 670).
    if let Some(ref options) = args.options {
        if let Some(ref known_txids) = options.known_txids {
            validate_array_bound(
                known_txids.len(),
                "knownTxids",
                MAXIMUM_WALLET_COLLECTION_ITEMS,
            )?;
        }
        if let Some(ref no_send_change) = options.no_send_change {
            validate_array_bound(
                no_send_change.len(),
                "noSendChange",
                MAXIMUM_WALLET_COLLECTION_ITEMS,
            )?;
            let mut seen_outpoints = std::collections::HashSet::new();
            for outpoint in no_send_change {
                let key = format!("{}.{}", outpoint.txid, outpoint.vout);
                if !seen_outpoints.insert(key.clone()) {
                    return Err(Error::ValidationError(format!(
                        "duplicate outpoint in noSendChange: {}",
                        key
                    )));
                }
            }
        }
        if let Some(ref send_with) = options.send_with {
            validate_array_bound(send_with.len(), "sendWith", MAXIMUM_SEND_WITH_TRANSACTIONS)?;
        }
    }

    // The inputBEEF envelope (775-782, parseWalletResultBEEF) after the
    // options and ahead of the duplicate input outpoints: every supplied
    // BEEF, an empty one included (`vargs.inputBEEF !== undefined`).
    if let Some(ref input_beef) = args.input_beef {
        refuse_invalid_beef_bytes(input_beef)?;
    }

    // Duplicate input outpoints (784-790) after every input's own checks
    // (758) and the outputs, labels and options (759-763).
    if let Some(ref inputs) = args.inputs {
        let mut seen_outpoints = std::collections::HashSet::new();
        for (i, input) in inputs.iter().enumerate() {
            let outpoint_key = format!("{}.{}", input.outpoint.txid, input.outpoint.vout);
            if !seen_outpoints.insert(outpoint_key.clone()) {
                return Err(Error::ValidationError(format!(
                    "inputs[{}]: duplicate outpoint {}",
                    i, outpoint_key
                )));
            }
        }
    }

    // isSendWith, isRemixChange and isNewTx (792-794), then 795-800: a new
    // transaction joins the broadcast set, so sendWith holds 999 at most.
    let send_with_len = args
        .options
        .as_ref()
        .and_then(|o| o.send_with.as_ref())
        .map_or(0, Vec::len);
    let is_new_tx = !is_send_with_alone(args);
    if is_new_tx && send_with_len >= MAXIMUM_SEND_WITH_TRANSACTIONS {
        return Err(Error::ValidationError(format!(
            "The sendWith parameter must be at most {} transaction IDs when the new transaction joins the broadcast set",
            MAXIMUM_SEND_WITH_TRANSACTIONS - 1
        )));
    }

    // A new action under noSend is not sent; sendWith sends the named
    // transactions with it. The reference has no status for the pair and
    // throws before its commit (ts-stack 57c5f130 storage/methods/
    // processAction.ts 429-443); this door refuses it by name, before any
    // write. A sendWith alone (no new action) is not this pair.
    let no_send = args
        .options
        .as_ref()
        .and_then(|o| o.no_send)
        .unwrap_or(false);
    refuse_no_send_beside_send_with(is_new_tx && no_send, send_with_len)?;

    // BRC-177 (0177.md:53): a wallet without module `nosend` rejects the
    // request rather than storing the label as metadata. The reference
    // routes any label starting with the prefix (`startsWith`,
    // brc177NoSendExpiry.ts:119) to createNoSendExpiryAction once the
    // arguments are valid (Wallet.ts:1155-1165), which refuses without the
    // capability. The label is matched as the SDK's validateLabel leaves it,
    // trimmed with ECMAScript's whitespace and lowercased
    // (validationHelpers.ts:411, #379), and the label
    // grammar answers ahead of the capability (Wallet.ts:1163, #359).
    let labels: Vec<String> = args
        .labels
        .as_deref()
        .unwrap_or_default()
        .iter()
        .map(|label| normalize_label(label))
        .collect();
    if parse_brc177_no_send_expiry_labels(&labels)? {
        return Err(Error::InvalidOperation(BRC177_UNSUPPORTED.to_string()));
    }

    Ok(())
}

/// Reads a stranger's BEEF through bsv-rs's streaming reader, one element at
/// a time, and refuses it only for invalid bytes: [`Error::InvalidBeef`] with
/// the offset of the byte and the kind (a bad varint, a cut field, a tree
/// height over 64, a transaction with no input, trailing bytes, and the rest
/// of the reader's kinds). Nothing is refused for its size or its counts.
///
/// The frame and each element are checked; the graph (an input naming an
/// earlier transaction) and the roots against the headers are not: those
/// stay with the caller's own verification.
pub(crate) fn refuse_invalid_beef_bytes(bytes: &[u8]) -> Result<()> {
    let mut stream = BeefStream::new(bytes);
    loop {
        match stream.next_element() {
            Ok(Some(_)) => {}
            Ok(None) => return Ok(()),
            Err(StreamError::Refused(r)) => {
                return Err(Error::InvalidBeef {
                    offset: r.offset,
                    kind: r.kind(),
                })
            }
            Err(StreamError::Io(e)) => return Err(Error::IoError(e)),
            // A reading fault a later bsv-rs names is a refusal, never an
            // accepted BEEF (MIGRATION-0.9 row 9).
            Err(other) => return Err(Error::ValidationError(format!("Invalid BEEF: {other}"))),
        }
    }
}

/// `underReceivedRule:` with anything but a txid after it: refused by name, so
/// that a slip in it neither opens every received payment nor none in silence.
/// This crate's own label, and its own refusal.
fn refuse_rule_for_no_payment(label: &str) -> Result<()> {
    if received_rule_names(&normalize_label(label)).is_none_or(is_txid) {
        return Ok(());
    }
    Err(invalid_labels(&format!(
        "underReceivedRule, or underReceivedRule:<txid> with a txid of 64 hexadecimal digits, not {label:?}"
    )))
}

/// The reference's `WERR_INVALID_PARAMETER('labels', mustBe)`
/// (`WERR_errors.ts:105`).
fn invalid_labels(must_be: &str) -> Error {
    Error::ValidationError(format!("The labels parameter must be {must_be}"))
}

/// `parseCanonicalUnsignedInteger` (brc177NoSendExpiry.ts:81-90).
fn parse_canonical_unsigned_integer(value: &str) -> Result<u64> {
    let canonical = value == "0"
        || (value.starts_with(|c: char| ('1'..='9').contains(&c))
            && value.bytes().all(|b| b.is_ascii_digit()));
    if !canonical {
        return Err(invalid_labels("a canonical unsigned BRC-177 expiry value"));
    }
    match value.parse::<u64>() {
        Ok(parsed) if parsed <= MAX_SAFE_INTEGER => Ok(parsed),
        _ => Err(invalid_labels("a safely supported BRC-177 expiry value")),
    }
}

/// `parseBrc177NoSendExpiryLabels` (brc177NoSendExpiry.ts:92-116), step for
/// step, on the labels as validateLabel leaves them. Returns whether a
/// module label is present; the port keeps no parsed expiry, having no
/// capability to use it.
fn parse_brc177_no_send_expiry_labels(labels: &[String]) -> Result<bool> {
    let module_labels = labels
        .iter()
        .filter(|label| is_brc177_no_send_label(label))
        .count();
    if module_labels == 0 {
        return Ok(false);
    }
    let matching: Vec<&String> = labels
        .iter()
        .filter(|label| label.starts_with(BRC177_NO_SEND_EXPIRY_PREFIX))
        .collect();
    if matching.len() != 1 || module_labels != 1 {
        return Err(invalid_labels("exactly one BRC-177 noSend expiry label"));
    }

    let remainder = &matching[0][BRC177_NO_SEND_EXPIRY_PREFIX.len()..];
    let (mode, value) = match remainder.split_once(' ') {
        Some((mode, value)) if !mode.is_empty() && !value.is_empty() && !value.contains(' ') => {
            (mode, value)
        }
        _ => return Err(invalid_labels("a valid BRC-177 noSend expiry label")),
    };

    if mode != "seconds" && mode != "timestamp" && mode != "blockheight" {
        return Err(invalid_labels("a supported BRC-177 expiry mode"));
    }
    let value = parse_canonical_unsigned_integer(value)?;
    if mode == "seconds" && value == 0 {
        return Err(invalid_labels(
            "a BRC-177 seconds duration greater than zero",
        ));
    }
    Ok(true)
}
/// The reference's `isSendWith && !isNewTx` (ts-stack 57c5f130
/// `validationHelpers.ts` 805-807): a `sendWith` naming at least one txid
/// with no inputs and no outputs. Such a call builds no transaction. The
/// empty call with no `sendWith` is the reference's remix of change and
/// stays a new transaction.
pub(crate) fn is_send_with_alone(args: &bsv_rs::wallet::CreateActionArgs) -> bool {
    let named = args
        .options
        .as_ref()
        .and_then(|o| o.send_with.as_ref())
        .map_or(0, Vec::len);
    let inputs = args.inputs.as_ref().map_or(0, Vec::len);
    let outputs = args.outputs.as_ref().map_or(0, Vec::len);
    named > 0 && inputs == 0 && outputs == 0
}
