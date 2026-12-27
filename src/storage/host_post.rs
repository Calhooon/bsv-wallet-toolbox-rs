//! A host's own post of a stored payment (#1020): one the host makes by the
//! chain services alone, outside the wallet and the store. It is counted as
//! the store's own, by the same three steps (`sqlx/post_record.rs`):
//! [`WalletStorageProvider::host_post`] takes the GUARD and writes the START,
//! the host posts, and [`HostPost::report`] writes the REPORT.
//!
//! IT IS ABOUT exactly the payments of the wallet's that the store held when
//! its start was written: those the host named and those its bundle carries
//! whole. That set is the handle's; the report writes about it and about
//! nothing else, so not about a named transaction that entered the store
//! while the post was out.

use crate::error::Result;
use crate::services::PostBeefResult;
use crate::storage::{PostInFlight, WalletStorageProvider};

/// A host's own post, written as leaving and in flight: the host now hands
/// the same bytes and txids to `post_beef`, then gives its answer to
/// [`report`](Self::report). Dropped without that (the call erred, the host
/// gave up), it is a post that never reported: nothing is left in flight, the
/// payment stays held, and the next post of it alone that reports settles it.
#[must_use = "a post that is not reported holds its payment"]
pub struct HostPost<'a> {
    guard: PostInFlight,
    /// The named transactions the store held at the start, and the others the
    /// start marked. Each once, in lower case, as the start read it.
    named: Vec<String>,
    carried: Vec<String>,
    store: &'a dyn WalletStorageProvider,
}

impl std::fmt::Debug for HostPost<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut shown = f.debug_struct("HostPost");
        shown.field("named", &self.named);
        shown
            .field("carried", &self.carried)
            .finish_non_exhaustive()
    }
}

impl<'a> HostPost<'a> {
    /// The post whose start `guard` was written for, about `named` and
    /// `carried`; its report goes to `store`.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn new(
        guard: PostInFlight,
        named: Vec<String>,
        carried: Vec<String>,
        store: &'a dyn WalletStorageProvider,
    ) -> Self {
        Self {
            guard,
            named,
            carried,
            store,
        }
    }

    /// This post, its report made through `store`: a storage that hands the
    /// call on to another takes the report as it takes its own calls.
    pub fn reporting_to<'b>(self, store: &'b dyn WalletStorageProvider) -> HostPost<'b> {
        HostPost {
            guard: self.guard,
            named: self.named,
            carried: self.carried,
            store,
        }
    }

    /// What `post_beef` answered, written about each payment this post is
    /// about ([`WalletStorageProvider::report_host_post`]), under this post's
    /// own guard, which ends once it is written. With none there is nothing
    /// to write.
    ///
    /// AN ERROR is a store's fault, and no payment of this post is freer than
    /// before the report: each stays held until a post of it alone reports.
    /// What could be written is: where the words could not, the statuses are
    /// still moved (a take is a take); where a status could not, the words
    /// are on record.
    pub async fn report(self, words: &[PostBeefResult]) -> Result<()> {
        let Self {
            guard,
            named,
            carried,
            store,
        } = &self;
        let report = store.report_host_post(named, carried, words);
        guard.present(report).await
    }
}
