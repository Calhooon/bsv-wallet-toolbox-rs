//! What the wallet checks of a store's draft before it signs.
//!
//! The wallet signs only what it can derive again from the caller's own
//! request and its own keys; everything else in a draft is held to a limit
//! the wallet computes itself. A draft is read once, into one ordered view
//! ([`View`]): its inputs by `vin`, its outputs by `vout`, each numbered from
//! 0 with none missing and none twice. The check, the unsigned bytes and the
//! signer read that view and nothing else of the draft. Every input's value
//! and locking script are read from its source transaction's bytes
//! ([`sources`]), never from the draft's own statement of them. The outputs
//! are checked where they are built (`build_unsigned_transaction`). One path
//! for every store, local or remote.

use super::wallet::{compute_txid, WalletOptions};
use crate::storage::fees::{
    calculate_transaction_size, fee_at_rate, P2PKH_UNLOCKING_SCRIPT_LENGTH,
};
use crate::storage::{
    StorageCreateActionResult, StorageCreateTransactionInput, StorageCreateTransactionOutput,
    StorageProvidedBy,
};
use bsv_rs::transaction::{Beef, Transaction};
use bsv_rs::wallet::{CreateActionArgs, CreateActionInput, CreateActionOutput};
use bsv_rs::Txid;
use std::collections::{HashMap, HashSet};

/// Which check a store's draft did not pass, with the figure and the limit.
/// A host behind `WalletInterface` reads it back from the refusal's message
/// with [`DraftRefusal::from_message`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum DraftRefusal {
    /// The draft's version is not the request's (1 where it named none).
    #[error("the version {draft} is not the request's {request}")]
    Version { draft: u32, request: u32 },
    /// The draft's lock time is not the request's (0 where it named none).
    #[error("the lock time {draft} is not the request's {request}")]
    LockTime { draft: u32, request: u32 },
    /// The draft's inputs are not numbered from 0 with none missing and none
    /// twice: it holds no input `vin`, or more than one.
    #[error("its inputs do not hold exactly one input {vin}")]
    InputNumber { vin: u32 },
    /// The draft's outputs are not numbered from 0 with none missing and
    /// none twice: it holds no output `vout`, or more than one.
    #[error("its outputs do not hold exactly one output {vout}")]
    OutputNumber { vout: u32 },
    /// The request's inputs come first, in the request's order: input `vin`
    /// is not the one the request names there, or the request's is absent.
    #[error("input {vin} is not the request's")]
    Input { vin: u32 },
    /// Input `vin` spends an outpoint an earlier input of the draft spends.
    #[error("input {vin} spends the outpoint of an earlier input")]
    SpentTwice { vin: u32 },
    /// The request asked for its outputs in its own order
    /// (`randomizeOutputs: false`) and output `vout` is not the one it asked
    /// for there.
    #[error("output {vout} is not the request's, which keeps its order")]
    OutputOrder { vout: u32 },
    /// No bytes that hash to the txid of the input's outpoint are in hand,
    /// or they hold no such output, so its value and its locking script
    /// cannot be read.
    #[error("the source transaction of input {vin} is not in hand: {txid}.{vout}")]
    Source { vin: u32, txid: Txid, vout: u32 },
    /// The amounts of the inputs or of the outputs overflow.
    #[error("its amounts do not sum")]
    Amounts,
    /// The outputs hold more than the inputs.
    #[error("the outputs' {outputs} satoshis are above the inputs' {inputs}")]
    Overspent { outputs: u64, inputs: u64 },
    /// The fee is above what [`WalletOptions::max_fee_rate`] and
    /// [`WalletOptions::max_fee_extra`] allow for the transaction's size.
    #[error("the fee {fee} is above the limit {limit} for {size} bytes")]
    Fee { fee: u64, limit: u64, size: u64 },
    /// More change outputs than [`WalletOptions::max_change_outputs`].
    #[error("{count} change outputs are above max_change_outputs {limit}")]
    ChangeOutputs { count: u32, limit: u32 },
    /// The store added an output the request did not ask for and the wallet
    /// does not take: what it asks, how the output is marked, and
    /// [`WalletOptions::max_server_fee`], `None` where the host set none.
    #[error("output {vout} of {satoshis} satoshis is not the request's, {mark}, and max_server_fee is {}", limit_text(*.limit))]
    AddedOutput {
        vout: u32,
        satoshis: u64,
        mark: OutputMark,
        limit: Option<u64>,
    },
    /// Outputs the request asked for are not in the draft with their script
    /// and their amount.
    #[error("{missing} of the request's {asked} outputs are not in it")]
    MissingOutputs { missing: u32, asked: u32 },
}

/// How a store marked an output it added to a draft.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum OutputMark {
    /// The storage server's fee. It is refused where
    /// [`WalletOptions::max_server_fee`] is not set or is under the amount.
    #[error("marked as the storage's fee")]
    ServerFee,
    /// The storage server's fee, where the draft already holds one.
    #[error("marked as a second fee of the storage's")]
    SecondServerFee,
    /// Change, to a script that is not the one the wallet derives.
    #[error("marked as change but not to the wallet")]
    Change,
    /// No mark the wallet takes.
    #[error("under no mark the wallet takes")]
    Other,
}

impl OutputMark {
    /// The mark of an output that is none of the request's and none of the
    /// wallet's own. The storage's fee is provided by `storage` with the
    /// purpose `storage-commission`, and carries its script.
    fn of(output: &StorageCreateTransactionOutput) -> Self {
        let purpose = output.purpose.as_deref();
        if output.derivation_suffix.is_some() || purpose == Some("change") {
            Self::Change
        } else if output.provided_by == StorageProvidedBy::Storage
            && purpose == Some("storage-commission")
            && hex::decode(&output.locking_script).is_ok_and(|script| !script.is_empty())
        {
            Self::ServerFee
        } else {
            Self::Other
        }
    }
}

fn limit_text(limit: Option<u64>) -> String {
    limit.map_or_else(|| "not set".to_string(), |limit| limit.to_string())
}

/// Takes an output the store added, neither the request's nor change of the
/// wallet's own: the storage's fee, once in a draft (`taken` says whether it
/// holds one already), up to the host's `limit`. Any other is refused.
pub(super) fn take_added(
    output: &StorageCreateTransactionOutput,
    taken: &mut bool,
    limit: Option<u64>,
) -> Result<(), DraftRefusal> {
    let mark = match OutputMark::of(output) {
        OutputMark::ServerFee if *taken => OutputMark::SecondServerFee,
        mark => mark,
    };
    let within = limit.is_some_and(|limit| output.satoshis <= limit);
    if mark == OutputMark::ServerFee && within {
        *taken = true;
        return Ok(());
    }
    Err(DraftRefusal::AddedOutput {
        vout: output.vout,
        satoshis: output.satoshis,
        mark,
        limit,
    })
}

/// How the message of `Error::DraftRefused` begins.
pub(crate) const DRAFT_REFUSED: &str = "Draft refused: ";

impl DraftRefusal {
    /// The refusal a message carries: the text of `Error::DraftRefused`, as a
    /// `WalletInterface` caller reads it. `None` for any other text.
    pub fn from_message(message: &str) -> Option<Self> {
        let (says, _) = message.split_once(DRAFT_REFUSED)?.1.split_once("; ")?;
        // The outpoint of a source is read apart: its txid is hexadecimal.
        let (says_figures, outpoint) = match says.rsplit_once(": ") {
            Some((before, outpoint)) => (before, outpoint.split_once('.')),
            None => (says, None),
        };
        let figures: Vec<u64> = says_figures
            .split(|c: char| !c.is_ascii_digit())
            .filter_map(|digits| digits.parse().ok())
            .collect();
        let long = |at: usize| figures.get(at).copied().unwrap_or(0);
        let short = |at: usize| u32::try_from(long(at)).unwrap_or(u32::MAX);
        let source = outpoint.and_then(|(txid, vout)| {
            Some(Self::Source {
                vin: short(0),
                txid: Txid::from_hex(txid).ok()?,
                vout: vout.parse().ok()?,
            })
        });
        let plain = [
            Self::Version {
                draft: short(0),
                request: short(1),
            },
            Self::LockTime {
                draft: short(0),
                request: short(1),
            },
            Self::InputNumber { vin: short(0) },
            Self::OutputNumber { vout: short(0) },
            Self::Input { vin: short(0) },
            Self::SpentTwice { vin: short(0) },
            Self::OutputOrder { vout: short(0) },
            Self::Amounts,
            Self::Overspent {
                outputs: long(0),
                inputs: long(1),
            },
            Self::Fee {
                fee: long(0),
                limit: long(1),
                size: long(2),
            },
            Self::ChangeOutputs {
                count: short(0),
                limit: short(1),
            },
        ];
        let missing = Self::MissingOutputs {
            missing: short(0),
            asked: short(1),
        };
        let marks = [
            OutputMark::ServerFee,
            OutputMark::SecondServerFee,
            OutputMark::Change,
            OutputMark::Other,
        ];
        let added = marks.map(|mark| Self::AddedOutput {
            vout: short(0),
            satoshis: long(1),
            mark,
            limit: figures.get(2).copied(),
        });
        let read = source.into_iter().chain(plain).chain([missing]);
        read.chain(added)
            .find(|refusal| refusal.to_string() == says)
    }
}

/// The one ordered view of a draft: its inputs by `vin` and its outputs by
/// `vout`, each numbered from 0 with none missing and none twice, so an
/// item's place in the view is its number. The request's inputs are the
/// first `named` of it, in the request's order; what follows is the store's
/// addition. No outpoint is spent twice.
pub(super) struct View<'a> {
    pub(super) inputs: Vec<&'a StorageCreateTransactionInput>,
    pub(super) outputs: Vec<&'a StorageCreateTransactionOutput>,
}

/// The view of a draft, or why it has none: the version, the lock time, the
/// numbering, the inputs the request named and each outpoint once.
pub(super) fn view<'a>(
    draft: &'a StorageCreateActionResult,
    request: &CreateActionArgs,
) -> Result<View<'a>, DraftRefusal> {
    let version = request.version.unwrap_or(1);
    if draft.version != version {
        return Err(DraftRefusal::Version {
            draft: draft.version,
            request: version,
        });
    }
    let lock_time = request.lock_time.unwrap_or(0);
    if draft.lock_time != lock_time {
        return Err(DraftRefusal::LockTime {
            draft: draft.lock_time,
            request: lock_time,
        });
    }

    let mut inputs: Vec<_> = draft.inputs.iter().collect();
    inputs.sort_by_key(|input| input.vin);
    if let Some(vin) = (0..inputs.len()).find(|at| inputs[*at].vin != index(*at)) {
        return Err(DraftRefusal::InputNumber { vin: index(vin) });
    }
    let mut outputs: Vec<_> = draft.outputs.iter().collect();
    outputs.sort_by_key(|output| output.vout);
    if let Some(vout) = (0..outputs.len()).find(|at| outputs[*at].vout != index(*at)) {
        return Err(DraftRefusal::OutputNumber { vout: index(vout) });
    }

    let named = request.inputs.as_deref().unwrap_or(&[]);
    for (vin, named) in named.iter().enumerate() {
        let theirs = inputs.get(vin).is_some_and(|input| {
            named.outpoint.vout == input.source_vout && named.outpoint.txid == input.source_txid
        });
        if !theirs {
            return Err(DraftRefusal::Input { vin: index(vin) });
        }
    }
    let mut spent = HashSet::with_capacity(inputs.len());
    for (vin, input) in inputs.iter().enumerate() {
        if !spent.insert((input.source_txid.to_ascii_lowercase(), input.source_vout)) {
            return Err(DraftRefusal::SpentTwice { vin: index(vin) });
        }
    }
    Ok(View { inputs, outputs })
}

/// What an input spends, read from its source transaction's bytes.
pub(super) struct Source {
    pub(super) satoshis: u64,
    pub(super) locking_script: Vec<u8>,
}

/// The value and the locking script of every input of the view, each read
/// from bytes that hash to its outpoint's txid: beside the draft's input,
/// then in the draft's BEEF, then in the caller's `inputBEEF`. The draft's
/// own `sourceSatoshis` and `sourceLockingScript` are not read. An input
/// with no such bytes in hand, or whose bytes hold no such output, refuses
/// the draft by its outpoint.
pub(super) fn sources(
    draft: &StorageCreateActionResult,
    request: &CreateActionArgs,
    view: &View<'_>,
) -> Result<Vec<Source>, DraftRefusal> {
    let mut read: HashMap<&str, Option<Transaction>> = HashMap::new();
    let beefs = [&request.input_beef, &draft.input_beef];
    let mut unread: Vec<&[u8]> = beefs.into_iter().filter_map(|b| b.as_deref()).collect();
    let mut carried: HashMap<String, Vec<u8>> = HashMap::new();
    let mut found = Vec::with_capacity(view.inputs.len());
    for input in &view.inputs {
        let refused = || DraftRefusal::Source {
            vin: input.vin,
            txid: Txid::from_hex(&input.source_txid).unwrap_or(Txid::from_display_bytes([0; 32])),
            vout: input.source_vout,
        };
        let txid = input.source_txid.as_str();
        if !read.contains_key(txid) {
            let mut source = input
                .source_transaction
                .as_deref()
                .and_then(|raw| hashing(raw, txid));
            while source.is_none() {
                if let Some(raw) = carried.get(&txid.to_ascii_lowercase()) {
                    source = hashing(raw, txid);
                    break;
                }
                // Each BEEF is parsed only once one is asked for.
                let Some(bytes) = unread.pop() else { break };
                let Ok(beef) = Beef::from_binary(bytes) else {
                    continue;
                };
                for tx in beef.txs() {
                    if let Some(raw) = tx.raw_tx_or_compute() {
                        carried.entry(tx.txid().to_string()).or_insert(raw);
                    }
                }
            }
            read.insert(txid, source);
        }
        let output = read[txid]
            .as_ref()
            .and_then(|source| source.outputs().get(input.source_vout as usize))
            .ok_or_else(refused)?;
        found.push(Source {
            satoshis: output.satoshis.ok_or_else(refused)?,
            locking_script: output.locking_script.to_binary(),
        });
    }
    Ok(found)
}

/// The transaction `raw` is, where its hash is `txid`.
fn hashing(raw: &[u8], txid: &str) -> Option<Transaction> {
    if !compute_txid(raw).eq_ignore_ascii_case(txid) {
        return None;
    }
    Transaction::from_binary(raw).ok()
}

/// An output of the draft as the wallet built it.
pub(super) struct BuiltOutput {
    pub(super) satoshis: u64,
    pub(super) script_length: usize,
    /// Change: its script is the wallet's own.
    pub(super) change: bool,
}

/// Where the request keeps its outputs' order (`randomizeOutputs: false`),
/// the outputs it asked for are the first of the view, in its order. Where
/// it does not, each is in the draft once, at any place
/// (`build_unsigned_transaction`).
pub(super) fn check_output_order(
    view: &View<'_>,
    request: &CreateActionArgs,
) -> Result<(), DraftRefusal> {
    let options = request.options.as_ref();
    if options.and_then(|options| options.randomize_outputs) != Some(false) {
        return Ok(());
    }
    let same = |asked: &CreateActionOutput, at: usize| {
        view.outputs.get(at).is_some_and(|output| {
            output.satoshis == asked.satoshis
                && hex::decode(&output.locking_script).is_ok_and(|s| s == asked.locking_script)
        })
    };
    let asked = request.outputs.as_deref().unwrap_or(&[]);
    match (0..asked.len()).find(|at| !same(&asked[*at], *at)) {
        Some(vout) => Err(DraftRefusal::OutputOrder { vout: index(vout) }),
        None => Ok(()),
    }
}

/// The count of change outputs, the amounts and the fee. `sources` are the
/// view's inputs' own, read from their bytes.
pub(super) fn check_amounts(
    view: &View<'_>,
    sources: &[Source],
    outputs: &[BuiltOutput],
    request: &CreateActionArgs,
    options: &WalletOptions,
) -> Result<(), DraftRefusal> {
    let count = index(outputs.iter().filter(|output| output.change).count());
    if count > options.max_change_outputs {
        return Err(DraftRefusal::ChangeOutputs {
            count,
            limit: options.max_change_outputs,
        });
    }

    let named = request.inputs.as_deref().unwrap_or(&[]);
    let inputs = &view.inputs;
    let held = sum(sources.iter().map(|source| source.satoshis))?;
    let paid = sum(outputs.iter().map(|output| output.satoshis))?;
    let fee = held.checked_sub(paid).ok_or(DraftRefusal::Overspent {
        outputs: paid,
        inputs: held,
    })?;

    // The caller's own transaction, every input unlocked by the caller and
    // nothing added: its fee is the request's.
    let signed_by_caller = |input: &CreateActionInput| input.unlocking_script.is_some();
    if outputs.len() == request.outputs.as_deref().map_or(0, <[_]>::len)
        && !named.is_empty()
        && inputs.len() == named.len()
        && named.iter().all(signed_by_caller)
    {
        return Ok(());
    }

    let unlocking: Vec<u32> = inputs
        .iter()
        .enumerate()
        .map(|(vin, input)| {
            let known = named.get(vin).map_or(P2PKH_UNLOCKING_SCRIPT_LENGTH, length);
            input.unlocking_script_length.min(known)
        })
        .collect();
    let locking: Vec<u32> = outputs.iter().map(|o| index(o.script_length)).collect();
    let size = calculate_transaction_size(&unlocking, &locking);
    let limit = fee_at_rate(size, options.max_fee_rate).saturating_add(options.max_fee_extra);
    if fee > limit {
        return Err(DraftRefusal::Fee { fee, limit, size });
    }
    Ok(())
}

/// The unlocking length the request gives for its own input.
fn length(input: &CreateActionInput) -> u32 {
    match &input.unlocking_script {
        Some(script) => index(script.len()),
        None => input.unlocking_script_length.unwrap_or(0),
    }
}

fn index(count: usize) -> u32 {
    u32::try_from(count).unwrap_or(u32::MAX)
}

fn sum(amounts: impl IntoIterator<Item = u64>) -> Result<u64, DraftRefusal> {
    amounts
        .into_iter()
        .try_fold(0u64, u64::checked_add)
        .ok_or(DraftRefusal::Amounts)
}
