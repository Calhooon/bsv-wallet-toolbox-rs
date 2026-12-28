//! What the status sources last said of a held payment presented again.
//!
//! A repeat asks them about it by its id (`internalize_action::ask_of_held`).
//! One that arrives while the answer to the last ask about that payment is
//! younger than the door's wait ([`NODE_WORD_WAIT`]) uses that answer and
//! asks nobody, and repeats at once wait for the one ask. What is kept is
//! what was heard and when, never a reason to count a payment: a `known` used
//! again goes to the same write as one just heard, which decides, and any
//! other answer leaves the payment held.
//!
//! In memory, by txid, one for every handle of a store, at most [`MAX_KEPT`]
//! payments: the old answers go as another payment is asked about.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::time::{timeout_at, Instant};

use super::process_action::AliveCheck;
use crate::services::services::NODE_WORD_WAIT;

/// The most payments kept. With so many asked about inside one wait, another
/// is not asked about: it stays held, and its next repeat may ask.
const MAX_KEPT: usize = 4096;

/// The last answer about one payment. Its lock is held over the ask, so only
/// repeats of that payment wait for it.
type Last = Arc<tokio::sync::Mutex<Option<Heard>>>;

#[derive(Clone, Copy)]
struct Heard {
    at: Instant,
    said: AliveCheck,
}

impl Heard {
    fn now(said: AliveCheck) -> Self {
        let at = Instant::now();
        Self { at, said }
    }

    fn is_young(&self) -> bool {
        self.at.elapsed() < NODE_WORD_WAIT
    }
}

#[derive(Default)]
pub(crate) struct RepeatAsks(Mutex<HashMap<String, Last>>);

impl RepeatAsks {
    /// What the sources say of `txid`: the last answer while it is young,
    /// else what `ask` hears. Over within [`NODE_WORD_WAIT`], the wait for
    /// another repeat's ask included; no answer by then is
    /// [`AliveCheck::CouldNotLook`].
    pub(super) async fn said_of(
        &self,
        txid: &str,
        ask: impl Future<Output = AliveCheck>,
    ) -> AliveCheck {
        let now = Instant::now();
        let until = now.checked_add(NODE_WORD_WAIT).unwrap_or(now);
        let Some(last) = self.last_of(txid) else {
            return AliveCheck::CouldNotLook;
        };
        let Ok(mut last) = timeout_at(until, last.lock()).await else {
            return AliveCheck::CouldNotLook;
        };
        if let Some(heard) = last.filter(Heard::is_young) {
            return heard.said;
        }
        // Kept ahead of the ask: one whose caller goes away was made too.
        *last = Some(Heard::now(AliveCheck::CouldNotLook));
        let said = timeout_at(until, ask).await;
        let heard = Heard::now(said.unwrap_or(AliveCheck::CouldNotLook));
        *last = Some(heard);
        heard.said
    }

    /// Where the last answer about `txid` is kept; `None` with no room.
    fn last_of(&self, txid: &str) -> Option<Last> {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(last) = kept.get(txid) {
            return Some(Arc::clone(last));
        }
        kept.retain(|_, last| match last.try_lock() {
            // One held elsewhere is about to be locked, or was just let go.
            Ok(heard) => Arc::strong_count(last) > 1 || heard.is_some_and(|h| h.is_young()),
            Err(_) => true,
        });
        if kept.len() >= MAX_KEPT {
            return None;
        }
        Some(Arc::clone(kept.entry(txid.to_string()).or_default()))
    }
}

#[cfg(test)]
#[path = "repeat_asks_tests.rs"]
mod tests;
