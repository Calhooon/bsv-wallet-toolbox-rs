//! What the wallet asks a store that answers a draft and signs nothing
//! itself (`WalletStorageWriter::create_action_at_door`'s default): the
//! bytes of every input's source, which the wallet checks before it signs
//! (`wallet/draft.rs`), with the ancestry it posts them with. What the caller
//! asked to be left out of its own answer is the wallet's to leave out, not
//! the store's.

use super::{FindProvenTxReqsArgs, StorageCreateActionResult, WalletStorageReader};
use crate::error::{Error, Result};
use bsv_rs::transaction::Beef;
use bsv_rs::wallet::CreateActionArgs;
use bsv_rs::Txid;
use std::collections::HashSet;

/// The request without `knownTxids`, which says what the wallet's caller
/// holds: of no use to a store whose answer the wallet posts.
pub(crate) fn without_known_txids(mut args: CreateActionArgs) -> CreateActionArgs {
    if let Some(options) = args.options.as_mut() {
        options.known_txids = None;
    }
    args
}

/// The request without the two options that take the sources' bytes out of
/// the answer (`returnTXIDOnly`, `knownTxids`).
pub(crate) fn asking_them_whole(args: CreateActionArgs) -> CreateActionArgs {
    let mut args = without_known_txids(args);
    if let Some(options) = args.options.as_mut() {
        options.return_txid_only = None;
    }
    args
}

/// The sources of the inputs a request names, and the BEEF it gave of them.
pub(super) struct Named {
    txids: Vec<Txid>,
    callers: Option<Vec<u8>>,
}

impl Named {
    pub(super) fn of(args: &CreateActionArgs) -> Self {
        let inputs = args.inputs.iter().flatten();
        Self {
            txids: inputs.map(|input| input.outpoint.txid).collect(),
            callers: args.input_beef.clone(),
        }
    }

    /// Puts in the draft's BEEF the source of every input it does not hold
    /// whole: the bytes in hand (beside the input, in the caller's BEEF), and
    /// where they do not reach the proven ones, what the store holds of the
    /// source and its ancestry, asked for once. The storage wire answers a
    /// transaction's bytes by its txid for a proof request alone
    /// (`findProvenTxReqs`): one this wallet made, or received before it was
    /// mined. A source nobody gives bytes of stays out, and the draft is
    /// refused by its outpoint; one whose ancestry alone nobody gives is
    /// signed and posted with what there is.
    pub(super) async fn complete<S: WalletStorageReader + ?Sized>(
        self,
        storage: &S,
        draft: &mut StorageCreateActionResult,
    ) {
        if let Err(e) = self.completed(storage, draft).await {
            tracing::warn!(reference = %draft.reference, error = %e, "The sources of a draft's inputs were not completed");
        }
    }

    async fn completed<S: WalletStorageReader + ?Sized>(
        &self,
        storage: &S,
        draft: &mut StorageCreateActionResult,
    ) -> Result<()> {
        let answered = match draft.input_beef.as_deref() {
            Some(bytes) => Beef::from_binary(bytes)?,
            None => Beef::new(),
        };
        let mut lacking: Vec<(Txid, Option<&[u8]>)> = Vec::new();
        for input in &draft.inputs {
            let txid = Txid::from_hex(&input.source_txid)?;
            if !lacking.iter().any(|(held, _)| *held == txid) && !holds_whole(&answered, txid) {
                lacking.push((txid, input.source_transaction.as_deref()));
            }
        }
        if lacking.is_empty() {
            return Ok(());
        }

        let callers = self.callers.as_deref().map(Beef::from_binary);
        let callers = callers.and_then(std::result::Result::ok);
        // Ahead of what the store answered, as the inputs a request names
        // are ahead of the coins the store adds in a BEEF it assembles.
        let mut sources = Beef::new();
        for (txid, beside) in &lacking {
            if let Ok(source) = source_of(*txid, *beside, callers.clone()) {
                sources.merge_beef(&source)?;
            }
        }
        let mut whole = sources.clone();
        whole.merge_beef(&answered)?;

        // A coin the store added is not asked for where it gave no bytes.
        let asked = |txid: &Txid| {
            let in_hand = whole.find_txid(*txid).is_some_and(|t| !t.is_txid_only());
            (in_hand || self.txids.contains(txid)) && !holds_whole(&whole, *txid)
        };
        let ask: Vec<String> = lacking
            .iter()
            .filter(|(txid, _)| asked(txid))
            .map(|(txid, _)| txid.to_string())
            .collect();
        if !ask.is_empty() {
            let asked = FindProvenTxReqsArgs {
                txids: Some(ask),
                ..Default::default()
            };
            match storage.find_proven_tx_reqs(asked).await {
                Ok(held) => {
                    for req in &held {
                        match source_held(req) {
                            Ok(source) => sources.merge_beef(&source)?,
                            Err(e) => {
                                tracing::warn!(txid = %req.txid, error = %e, "What the store holds of a source was not read");
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(reference = %draft.reference, error = %e, "The sources of a draft's inputs were not read from the store");
                }
            }
            whole = sources;
            whole.merge_beef(&answered)?;
        }
        // A merge names a path on an entry no path proves (BRC-237).
        crate::proof_leaf::unlink_unprovable(&mut whole);
        draft.input_beef = Some(whole.to_binary()?);
        Ok(())
    }
}

/// Whether `beef` holds `txid`'s bytes and those of its ancestors, up to the
/// proven ones.
fn holds_whole(beef: &Beef, txid: Txid) -> bool {
    let (mut next, mut seen) = (vec![txid], HashSet::new());
    while let Some(txid) = next.pop() {
        if !seen.insert(txid) {
            continue;
        }
        match beef.find_txid(txid) {
            Some(entry) if entry.is_txid_only() => return false,
            Some(entry) if entry.has_proof() => {}
            Some(entry) => next.extend(entry.input_txids()),
            None => return false,
        }
    }
    true
}

/// `txid` with its ancestry and nothing beside, from its bytes and a BEEF
/// that may hold either; an error where neither has its bytes.
fn source_of(txid: Txid, raw: Option<&[u8]>, ancestry: Option<Beef>) -> Result<Beef> {
    let mut beef = ancestry.unwrap_or_default();
    let held = |beef: &Beef| beef.find_txid(txid).is_some_and(|t| !t.is_txid_only());
    if let Some(raw) = raw.filter(|_| !held(&beef)) {
        beef.merge_raw_tx(raw.to_vec(), None)?;
    }
    if !held(&beef) {
        return Err(Error::ValidationError(format!("no bytes of {txid}")));
    }
    Ok(Beef::from_binary(&beef.to_binary_atomic(txid)?)?)
}

/// A request's transaction with the BEEF stored beside it.
fn source_held(req: &super::entities::TableProvenTxReq) -> Result<Beef> {
    let ancestry = req.input_beef.as_deref().filter(|b| !b.is_empty());
    let ancestry = ancestry.map(Beef::from_binary).transpose()?;
    let raw = req.raw_tx.as_deref().filter(|raw| !raw.is_empty());
    source_of(Txid::from_hex(&req.txid)?, raw, ancestry)
}
