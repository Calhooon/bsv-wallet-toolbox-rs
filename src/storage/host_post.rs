//! A host's own post of a stored payment (#1020): one the host makes by the
//! chain services alone, outside the wallet and the store. It is counted as
//! the store's own, by the same three steps (`sqlx/post_record.rs`):
//! [`WalletStorageProvider::host_post`] takes the GUARD and writes the START,
//! the host posts, and [`HostPost::report`] writes the REPORT.

use crate::error::{Error, Result};
use crate::services::PostBeefResult;
use crate::storage::broadcast::classify_for_txid;
use crate::storage::{PostInFlight, WalletStorageProvider};

/// A host's own post, written as leaving and in flight: the host now hands
/// the same bytes and txids to `post_beef`, then gives its answer to
/// [`report`](Self::report). Dropped without that (the call erred, the host
/// gave up), it is a post that never reported: nothing is left in flight, the
/// payment stays held, and the next post of it alone that reports settles it.
#[must_use = "a post that is not reported holds its payment"]
pub struct HostPost<'a> {
    guard: PostInFlight,
    txids: Vec<String>,
    store: &'a dyn WalletStorageProvider,
}

impl std::fmt::Debug for HostPost<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut shown = f.debug_struct("HostPost");
        shown.field("txids", &self.txids).finish_non_exhaustive()
    }
}

impl<'a> HostPost<'a> {
    /// The post of `txids` whose start `guard` was written for; its report
    /// goes to `store`.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn new(
        guard: PostInFlight,
        txids: &[String],
        store: &'a dyn WalletStorageProvider,
    ) -> Self {
        Self {
            guard,
            txids: txids.to_vec(),
            store,
        }
    }

    /// This post, its report made through `store`: a storage that hands the
    /// call on to another takes the report as it takes its own calls.
    pub fn reporting_to<'b>(self, store: &'b dyn WalletStorageProvider) -> HostPost<'b> {
        HostPost {
            guard: self.guard,
            txids: self.txids,
            store,
        }
    }

    /// What `post_beef` answered, written for each txid the post named as
    /// the store writes its own post's words
    /// (`WalletStorageWriter::update_transaction_status_after_post`): the
    /// note, the record and the statuses, under this post's own guard, which
    /// ends once they are written. A txid the store holds no transaction of
    /// has nothing to write. An error is a store's fault: every txid was
    /// tried, and one not written stays held.
    pub async fn report(self, words: &[PostBeefResult]) -> Result<()> {
        let mut fault = None;
        for txid in &self.txids {
            let outcome = classify_for_txid(words, txid);
            let written = self
                .store
                .update_transaction_status_after_post(txid, &outcome, words, None);
            match self.guard.present(written).await {
                Ok(()) | Err(Error::NotFound { .. }) => {}
                Err(error) => fault = fault.or(Some(error)),
            }
        }
        fault.map_or(Ok(()), Err)
    }
}
