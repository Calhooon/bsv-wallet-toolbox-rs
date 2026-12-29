//! Which transactions' proofs a door has asked the providers for a moment ago,
//! and which still wait for their turn to be asked about.
//!
//! A wallet in use holds transactions that wait for their block, and every
//! BEEF walk that meets one would ask for its merkle path again. An ask that
//! stored no proof (none served, a fault, one the proof gate defers) stands
//! for [`MIN_AGE_FOR_PROOF_LOOKUP_SECS`], the age the walk asks at in the
//! first place; the monitor's proof task asks on its own schedule and does
//! not read this. A walk has [`MAX_PROOF_FETCHES_PER_WALK`] asks and
//! [`PROOF_FETCH_TIME_PER_WALK`] for them. A transaction they did not reach is
//! held as long, WAITING: the first walk after the interval begins with those,
//! the longest waiting first, so each comes to its turn however long the
//! others stay unmined.

use super::broadcast::MIN_AGE_FOR_PROOF_LOOKUP_SECS;
use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// The most txids held; past it the oldest goes, and may be asked again.
const MAX_HELD: usize = 4096;

/// How many merkle paths one BEEF assembly may fetch from services.
///
/// The ancestor walk runs newest-first and stops at the first proven
/// ancestor, so in practice one or two fetches settle a chain. The budget
/// only caps the pathological case where nothing on the chain is mined yet.
pub(super) const MAX_PROOF_FETCHES_PER_WALK: usize = 8;

/// How long one BEEF assembly asks services for the merkle paths of ancestors
/// it holds, all its asks together. An ancestor not answered for by then
/// travels without its proof, and its own ancestors with it: the BEEF is as
/// valid, and the monitor's proof task asks for the proof on its schedule.
const PROOF_FETCH_TIME_PER_WALK: Duration = Duration::from_secs(1);

/// What one walk may still ask: its time runs from its first ask.
pub(super) struct WalkAsks {
    left: usize,
    began: Option<tokio::time::Instant>,
}

impl WalkAsks {
    pub(super) fn new() -> Self {
        Self {
            left: MAX_PROOF_FETCHES_PER_WALK,
            began: None,
        }
    }

    pub(super) fn any_left(&self) -> bool {
        self.left > 0
    }

    /// The turn of the next ask. One past the deadline is not sent and costs
    /// none of the budget; with the budget spent, the deadline has passed.
    pub(super) fn next(&mut self) -> Turn {
        let now = tokio::time::Instant::now();
        let first = self.began.is_none();
        let began = *self.began.get_or_insert(now);
        let deadline = match self.left {
            0 => began,
            _ => began
                .checked_add(PROOF_FETCH_TIME_PER_WALK)
                .unwrap_or(began),
        };
        if now < deadline {
            self.left = self.left.saturating_sub(1);
        }
        Turn {
            began: began.into_std(),
            deadline,
            first,
        }
    }
}

/// One ask's place in its walk.
pub(super) struct Turn {
    /// When the walk's asks began: what they are all held from, so that they
    /// fall due together and the waiting ones are not passed over.
    pub(super) began: Instant,
    pub(super) deadline: tokio::time::Instant,
    /// The walk's first ask, which has the whole of its time.
    pub(super) first: bool,
}

/// The asks of the last interval and those waiting for their turn, shared by
/// every handle of one store.
#[derive(Default)]
pub(crate) struct ProofAsks(Mutex<Asks>);

#[derive(Default)]
struct Asks {
    held: HashMap<String, Ask>,
    next_place: u64,
}

struct Ask {
    /// Not asked again until the interval has passed since.
    since: Instant,
    /// Whether its turn has yet to come.
    waiting: bool,
    /// Its place in the line; a waiting one keeps it from walk to walk.
    place: u64,
}

impl Ask {
    fn stands(&self) -> bool {
        let interval = Duration::from_secs(MIN_AGE_FOR_PROOF_LOOKUP_SECS.unsigned_abs());
        self.since.elapsed() < interval
    }
}

impl ProofAsks {
    fn asks(&self) -> MutexGuard<'_, Asks> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether `txid` may be asked about now.
    pub(super) fn due(&self, txid: &str) -> bool {
        !self.asks().held.get(txid).is_some_and(Ask::stands)
    }

    /// Those whose turn did not come and whose interval has passed, the
    /// longest waiting first.
    pub(super) fn waiting(&self) -> Vec<String> {
        let mut asks = self.asks();
        asks.held.retain(|_, ask| ask.waiting || ask.stands());
        let mut waiting: Vec<_> = (asks.held.iter())
            .filter(|(_, ask)| !ask.stands())
            .map(|(txid, ask)| (ask.place, txid.clone()))
            .collect();
        waiting.sort_unstable();
        waiting.into_iter().map(|(_, txid)| txid).collect()
    }

    /// Hold `txid` from `since`, waiting until [`asked`](Self::asked): false
    /// when it is held already. Taken before the provider is asked, so calls
    /// at once ask once between them.
    pub(super) fn take(&self, txid: &str, since: Instant) -> bool {
        let mut asks = self.asks();
        let place = match asks.held.get(txid) {
            Some(ask) if ask.stands() => return false,
            Some(ask) if ask.waiting => ask.place,
            _ => {
                asks.next_place = asks.next_place.saturating_add(1);
                asks.next_place
            }
        };
        let ask = Ask {
            since,
            waiting: true,
            place,
        };
        asks.held.insert(txid.to_string(), ask);
        if asks.held.len() > MAX_HELD {
            let oldest = (asks.held.iter())
                .min_by_key(|(_, ask)| (ask.since, ask.place))
                .map(|(txid, _)| txid.clone());
            asks.held.remove(&oldest.unwrap_or_default());
        }
        true
    }

    /// `txid` had its turn: it goes behind those still waiting.
    pub(super) fn asked(&self, txid: &str) {
        if let Some(ask) = self.asks().held.get_mut(txid) {
            ask.waiting = false;
        }
    }

    /// The proof came and is stored: nothing to remember.
    pub(super) fn answered(&self, txid: &str) {
        self.asks().held.remove(txid);
    }

    /// Tests only: every ask was made `by` earlier.
    #[cfg(test)]
    pub(crate) fn backdate(&self, by: Duration) {
        for ask in self.asks().held.values_mut() {
            ask.since = ask.since.checked_sub(by).expect("the clock reaches back");
        }
    }
}

#[cfg(test)]
#[path = "tests/proof_asks.rs"]
mod tests;
