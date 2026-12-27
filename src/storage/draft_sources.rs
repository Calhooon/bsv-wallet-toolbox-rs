//! What the wallet asks a store that answers a draft and signs nothing
//! itself (`WalletStorageWriter::create_action_at_door`'s default): the
//! bytes of every input's source, which the wallet checks before it signs
//! (`wallet/draft.rs`) and posts with. What the caller asked to be left out
//! of its own answer is the wallet's to leave out, not the store's.

use super::{FindProvenTxReqsArgs, StorageCreateActionResult, WalletStorageReader};
use crate::error::Result;
use crate::txid_text::BeefText;
use bsv_rs::transaction::Beef;
use bsv_rs::wallet::CreateActionArgs;

/// The request without the two options that take the sources' bytes out of
/// the answer (`returnTXIDOnly`, `knownTxids`).
pub(super) fn asking_them_whole(mut args: CreateActionArgs) -> CreateActionArgs {
    if let Some(options) = args.options.as_mut() {
        options.return_txid_only = None;
        options.known_txids = None;
    }
    args
}

/// The sources of the inputs a request names, and the BEEF it gave of them.
pub(super) struct Named {
    txids: Vec<String>,
    callers: Option<Vec<u8>>,
}

impl Named {
    /// `None` where the request names no input: every source is then a coin
    /// the store added, which its BEEF carries.
    pub(super) fn of(args: &CreateActionArgs) -> Option<Self> {
        let inputs = args.inputs.as_deref().filter(|inputs| !inputs.is_empty())?;
        let mut txids: Vec<String> = inputs.iter().map(|i| i.outpoint.txid.to_string()).collect();
        txids.sort_unstable();
        txids.dedup();
        Some(Self {
            txids,
            callers: args.input_beef.clone(),
        })
    }

    /// Asks the store for the sources whose bytes are in no hand (beside the
    /// input, in the draft's BEEF, in the caller's), and puts them, with what
    /// the store holds of their ancestry, in the draft's BEEF. The storage
    /// wire answers a transaction's bytes by its txid for a proof request
    /// alone (`findProvenTxReqs`): one this wallet made, or received before
    /// it was mined. What is not answered stays out, and the draft is
    /// refused by its outpoint.
    pub(super) async fn complete<S: WalletStorageReader + ?Sized>(
        self,
        storage: &S,
        draft: &mut StorageCreateActionResult,
    ) {
        let missing = self.missing(draft);
        if missing.is_empty() {
            return;
        }
        let asked = FindProvenTxReqsArgs {
            txids: Some(missing),
            ..Default::default()
        };
        let merged = match storage.find_proven_tx_reqs(asked).await {
            Ok(held) => merge(draft.input_beef.as_deref(), &held),
            Err(e) => Err(e),
        };
        match merged {
            Ok(beef) => draft.input_beef = Some(beef),
            Err(e) => {
                tracing::warn!(reference = %draft.reference, error = %e, "The sources of a draft's named inputs were not read from the store");
            }
        }
    }

    fn missing(&self, draft: &StorageCreateActionResult) -> Vec<String> {
        let beside = |txid: &String| {
            let mut inputs = draft.inputs.iter();
            inputs.any(|i| i.source_transaction.is_some() && i.source_txid == *txid)
        };
        let mut missing = self.txids.clone();
        missing.retain(|txid| !beside(txid));
        for beef in [&self.callers, &draft.input_beef] {
            if missing.is_empty() {
                break;
            }
            let Some(Ok(beef)) = beef.as_deref().map(Beef::from_binary) else {
                continue;
            };
            let whole = |txid: &String| {
                let entry = beef.find_txid_text(txid);
                entry.is_some_and(|entry| !entry.is_txid_only())
            };
            missing.retain(|txid| !whole(txid));
        }
        missing
    }
}

/// `beef` with the bytes of each request and the BEEF stored beside it.
fn merge(beef: Option<&[u8]>, held: &[super::entities::TableProvenTxReq]) -> Result<Vec<u8>> {
    let mut beef = beef.map_or_else(|| Ok(Beef::new()), Beef::from_binary)?;
    for req in held {
        if let Some(ancestry) = req.input_beef.as_deref().filter(|b| !b.is_empty()) {
            beef.merge_beef(&Beef::from_binary(ancestry)?)?;
        }
        if let Some(raw) = req.raw_tx.as_ref().filter(|raw| !raw.is_empty()) {
            beef.merge_raw_tx(raw.clone(), None)?;
        }
    }
    // A merge names a path on an entry no path proves (BRC-237).
    crate::proof_leaf::unlink_unprovable(&mut beef);
    Ok(beef.to_binary()?)
}
