//! Which transactions' proofs a door has asked the providers for a moment ago.
//!
//! A wallet in use holds transactions that wait for their block, and every
//! BEEF walk that meets one would ask for its merkle path again. An ask that
//! stored no proof (none served, a fault, one the proof gate defers, or a turn
//! that did not come in time) stands for [`MIN_AGE_FOR_PROOF_LOOKUP_SECS`], the age the walk
//! asks at in the first place; the monitor's proof task asks on its own
//! schedule and does not read this.

use super::broadcast::MIN_AGE_FOR_PROOF_LOOKUP_SECS;
use std::collections::{HashSet, VecDeque};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// The most txids held; past it the oldest goes, and may be asked again.
const MAX_HELD: usize = 4096;

/// The asks of the last interval, shared by every handle of one store.
#[derive(Default)]
pub(crate) struct ProofAsks(Mutex<Asks>);

#[derive(Default)]
struct Asks {
    txids: HashSet<String>,
    /// The same txids with the time each was asked, oldest first.
    order: VecDeque<(Instant, String)>,
}

impl Asks {
    fn drop_oldest(&mut self) {
        if let Some((_, txid)) = self.order.pop_front() {
            self.txids.remove(&txid);
        }
    }

    fn drop_expired(&mut self) {
        let interval = Duration::from_secs(MIN_AGE_FOR_PROOF_LOOKUP_SECS.unsigned_abs());
        while (self.order.front()).is_some_and(|(asked, _)| asked.elapsed() >= interval) {
            self.drop_oldest();
        }
    }
}

impl ProofAsks {
    fn asks(&self) -> MutexGuard<'_, Asks> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether no ask for `txid` stands.
    pub(super) fn due(&self, txid: &str) -> bool {
        let mut asks = self.asks();
        asks.drop_expired();
        !asks.txids.contains(txid)
    }

    /// Take the ask for `txid`: false when another stands. Taken before the
    /// provider is asked, so calls at once ask once between them.
    pub(super) fn take(&self, txid: &str) -> bool {
        let mut asks = self.asks();
        asks.drop_expired();
        if !asks.txids.insert(txid.to_string()) {
            return false;
        }
        asks.order.push_back((Instant::now(), txid.to_string()));
        if asks.order.len() > MAX_HELD {
            asks.drop_oldest();
        }
        true
    }

    /// The proof came and is stored: nothing to remember.
    pub(super) fn answered(&self, txid: &str) {
        let mut asks = self.asks();
        asks.txids.remove(txid);
        asks.order.retain(|(_, held)| held != txid);
    }

    /// Tests only: every ask was made `by` earlier.
    #[cfg(test)]
    pub(crate) fn backdate(&self, by: Duration) {
        for (asked, _) in &mut self.asks().order {
            *asked = asked.checked_sub(by).expect("the clock reaches back");
        }
    }
}

#[cfg(test)]
#[path = "tests/proof_asks.rs"]
mod tests;
