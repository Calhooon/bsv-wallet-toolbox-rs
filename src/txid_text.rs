//! The crate holds a transaction id as its display text; bsv-rs 0.9 takes a
//! `Txid` at its BEEF and merkle path doors. These read a text through
//! `Txid::from_hex` and keep a lookup's miss an answer: a text that is no
//! txid finds nothing, as at the 0.8 doors (MIGRATION-0.9 row 3, the `?`
//! trap: `Txid::from_hex(&text).ok().and_then(|t| beef.find_txid(t))`).

use bsv_rs::transaction::{Beef, BeefTx, MerklePath, Txid};

/// The txid a text names, `None` for a text that is no txid.
pub(crate) fn txid_of(text: &str) -> Option<Txid> {
    Txid::from_hex(text).ok()
}

/// The BEEF's lookups by a txid's text.
pub(crate) trait BeefText {
    /// `find_txid` by text.
    fn find_txid_text(&self, txid: &str) -> Option<&BeefTx>;
    /// `find_bump` by text.
    fn find_bump_text(&self, txid: &str) -> Option<&MerklePath>;
    /// `make_txid_only` for each text that is a txid.
    #[cfg(feature = "sqlite")]
    fn make_txids_only(&mut self, txids: &[String]);
    /// The transactions the bundle carries whole and with no proof.
    fn unproven_txids(&self) -> Vec<String>;
}

impl BeefText for Beef {
    fn find_txid_text(&self, txid: &str) -> Option<&BeefTx> {
        txid_of(txid).and_then(|t| self.find_txid(t))
    }

    fn find_bump_text(&self, txid: &str) -> Option<&MerklePath> {
        txid_of(txid).and_then(|t| self.find_bump(t))
    }

    #[cfg(feature = "sqlite")]
    fn make_txids_only(&mut self, txids: &[String]) {
        for txid in txids.iter().filter_map(|t| txid_of(t)) {
            self.make_txid_only(txid);
        }
    }

    fn unproven_txids(&self) -> Vec<String> {
        self.txs()
            .iter()
            .filter(|btx| btx.bump_index().is_none() && !btx.is_txid_only())
            .map(|btx| btx.txid().to_string())
            .collect()
    }
}

/// `MerklePath::contains` by text: false for a text that is no txid.
#[cfg(feature = "sqlite")]
pub(crate) fn path_contains(path: &MerklePath, txid: &str) -> bool {
    txid_of(txid).is_some_and(|t| path.contains(t))
}

/// The root `path` computes for the txid `text` names, as its text; `None`
/// for a text that is no txid or a path that does not compute.
pub(crate) fn root_text(path: &MerklePath, text: &str) -> Option<String> {
    let root = path.compute_root(Some(txid_of(text)?)).ok()?;
    Some(root.to_string())
}

/// Display texts of a list of txids.
#[cfg(feature = "sqlite")]
pub(crate) fn texts(txids: &[Txid]) -> Vec<String> {
    txids.iter().map(Txid::to_string).collect()
}

/// The txid a test's literal text names; a text that is no txid is the
/// test's own fault.
#[cfg(test)]
pub(crate) fn tid(text: &str) -> Txid {
    Txid::from_hex(text).expect("a test txid is 64 hex characters")
}
