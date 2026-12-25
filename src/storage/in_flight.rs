//! The posts of a payment that are in flight in this process (#945): what
//! one store's handles know in memory and the disk does not. A post takes a
//! [`PostInFlight`] before its start is written and holds it until its
//! words are; the guard's drop ends it, however the post's path ends. The
//! write of the start extends the guard to everything it marks
//! ([`PostsInFlight::extend`]), so a guard always covers what its post
//! carries whole from before that write commits. The rule that reads it is
//! in `sqlx/post_record.rs`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

/// The live guards of one store, shared by its handles: what each covers,
/// by its txid in lower case.
#[derive(Debug, Default)]
pub(crate) struct PostsInFlight(Mutex<Guards>);

#[derive(Debug, Default)]
struct Guards {
    next: u64,
    /// What each live guard covers. A handful at a time: every read walks
    /// them all.
    covered: HashMap<u64, Vec<String>>,
    /// The transactions a post that carried them in the bundle of another
    /// has reported on while a guard covered them: kept while one does.
    beside: Vec<String>,
}

impl Guards {
    fn cover(&mut self, guard: u64, txids: &[String]) {
        let covered = self.covered.entry(guard).or_default();
        for txid in txids {
            let txid = txid.to_ascii_lowercase();
            if !txid.is_empty() && !covered.contains(&txid) {
                covered.push(txid);
            }
        }
    }
}

impl PostsInFlight {
    // A map is whole after a holder's panic: one insert or one remove.
    fn guards(&self) -> std::sync::MutexGuard<'_, Guards> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Is a post that carries `txid` whole in flight?
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn holds(&self, txid: &str) -> bool {
        let txid = txid.to_ascii_lowercase();
        let guards = self.guards();
        guards.covered.values().any(|of| of.contains(&txid))
    }

    /// A guard over `txids`, for one post.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn guard(self: &Arc<Self>, txids: &[String]) -> PostInFlight {
        let mut guards = self.guards();
        guards.next += 1;
        let id = guards.next;
        guards.cover(id, txids);
        PostInFlight {
            of: Some((self.clone(), id)),
        }
    }

    /// The report of a post that carried `txid` in the bundle of another is
    /// being written. While any post that covers `txid` is still in flight,
    /// the words of its report cannot be put in order with these
    /// ([`Self::reported_beside`]).
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn carried_reported(&self, txid: &str) {
        let txid = txid.to_ascii_lowercase();
        let mut guards = self.guards();
        let covered = guards.covered.values().any(|of| of.contains(&txid));
        if covered && !guards.beside.contains(&txid) {
            guards.beside.push(txid);
        }
    }

    /// Has a post that carried `txid` in the bundle of another reported
    /// while a post of it now in flight was out?
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn reported_beside(&self, txid: &str) -> bool {
        let txid = txid.to_ascii_lowercase();
        self.guards().beside.contains(&txid)
    }

    /// The start of a post for `posted_for` is being written, and it marks
    /// `carried`: every live guard that covers one of `posted_for` covers
    /// `carried` from here on. Called inside the write of the start, so the
    /// post's own guard, taken before that write, covers all it carries
    /// before the write commits. No guard is made here: one whose call was
    /// dropped is gone and is not extended.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn extend(&self, posted_for: &[String], carried: &[String]) {
        let posted_for: Vec<String> = posted_for.iter().map(|t| t.to_ascii_lowercase()).collect();
        let mut guards = self.guards();
        let of: Vec<u64> = guards
            .covered
            .iter()
            .filter(|(_, covered)| posted_for.iter().any(|txid| covered.contains(txid)))
            .map(|(id, _)| *id)
            .collect();
        for id in of {
            guards.cover(id, carried);
        }
    }
}

/// One post in flight: while it lives, `abortAction` is refused for every
/// transaction it covers and their post record reads `unanswered`. Taken
/// from the store that holds the payment
/// (`WalletStorageProvider::post_in_flight`) before the store writes the
/// post's start, and dropped once the post's words are written or its path
/// has ended any other way. The store's write of the start adds every
/// transaction it marks as leaving. A storage that keeps no such knowledge
/// (a remote store keeps its own record) gives one that holds nothing.
#[derive(Debug)]
pub struct PostInFlight {
    of: Option<(Arc<PostsInFlight>, u64)>,
}

impl PostInFlight {
    /// A guard that holds nothing.
    pub fn inert() -> Self {
        Self { of: None }
    }

    /// This post also carries `txids` whole. Each is covered once, however
    /// often it is named; it asks nothing and waits for nothing.
    pub fn cover(&self, txids: &[String]) {
        if let Some((of, id)) = &self.of {
            of.guards().cover(*id, txids);
        }
    }

    /// The post is over, or is not made after all: nothing is covered from
    /// here on, as after the guard's drop. A caller that ends its own
    /// payment before any byte left (the wallet, where it could not build
    /// its bundle) calls it ahead of that abort.
    pub fn release(&self) {
        if let Some((of, id)) = &self.of {
            let mut guards = of.guards();
            guards.covered.remove(id);
            let Guards {
                covered, beside, ..
            } = &mut *guards;
            beside.retain(|txid| covered.values().any(|of| of.contains(txid)));
        }
    }
}

impl Drop for PostInFlight {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A txid is held while any guard covers it, in either case, and a guard
    /// that covers it twice holds it once.
    #[test]
    fn a_txid_is_held_until_its_last_guard_is_gone() {
        let posts = Arc::new(PostsInFlight::default());
        let (a, b) = ("aa".repeat(32), "bb".repeat(32));
        let first = posts.guard(std::slice::from_ref(&a));
        first.cover(&[a.to_ascii_uppercase(), b.clone()]);
        let second = posts.guard(std::slice::from_ref(&a));
        assert!(posts.holds(&a) && posts.holds(&b.to_ascii_uppercase()));
        drop(first);
        assert!(posts.holds(&a) && !posts.holds(&b));
        second.release();
        assert!(!posts.holds(&a));
        second.cover(std::slice::from_ref(&b));
        drop(second);
        assert!(!posts.holds(&b));
        let inert = PostInFlight::inert();
        inert.cover(std::slice::from_ref(&a));
        assert!(!posts.holds(&a));
    }

    /// The write of a start extends each live guard of the payment to what
    /// the start marks, and no other; a guard that is gone is not extended.
    #[test]
    fn a_start_extends_the_live_guards_of_its_payment() {
        let posts = Arc::new(PostsInFlight::default());
        let (a, b, c) = ("aa".repeat(32), "bb".repeat(32), "cc".repeat(32));
        let of_a = posts.guard(std::slice::from_ref(&a));
        let of_c = posts.guard(std::slice::from_ref(&c));
        posts.extend(&[a.to_ascii_uppercase()], &[a.clone(), b.clone()]);
        assert!(posts.holds(&b));
        drop(of_a);
        assert!(!posts.holds(&a) && !posts.holds(&b) && posts.holds(&c));
        posts.extend(std::slice::from_ref(&a), std::slice::from_ref(&b));
        assert!(!posts.holds(&b), "no guard is made by a start");
        of_c.release();
        posts.extend(std::slice::from_ref(&c), std::slice::from_ref(&b));
        assert!(!posts.holds(&b), "a released guard is not extended");
    }
}
