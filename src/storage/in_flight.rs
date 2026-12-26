//! The posts of a payment that are in flight in this process (#945): what
//! one store's handles know in memory and the disk does not. A post takes a
//! [`PostInFlight`] before its start is written and holds it until its
//! words are; the guard's drop ends it, however the post's path ends. The
//! write of the start extends the guard to everything it marks
//! ([`PostsInFlight::extend`]), so a guard always covers what its post
//! carries whole from before that write commits. Two guards that cover one
//! transaction at once are each marked BESIDE another for it, and stay so:
//! that is how a post's report knows whether the post was out alone
//! ([`PostsInFlight::alone`]). The rules that read it are in
//! `sqlx/post_record.rs`.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

/// The live guards of one store, shared by its handles.
#[derive(Debug, Default)]
pub(crate) struct PostsInFlight(Mutex<Guards>);

#[derive(Debug, Default)]
struct Guards {
    next: u64,
    /// A handful at a time: every read walks them all.
    live: HashMap<u64, Guard>,
}

/// One live guard. Every txid in it is in lower case.
#[derive(Debug, Default)]
struct Guard {
    /// What its post carries whole, and whether another guard covered the
    /// same transaction while this one did.
    covered: HashMap<String, bool>,
    /// The transactions its post is of, and the others its start marked:
    /// written by the start ([`PostsInFlight::extend`]).
    of: HashSet<String>,
    carried: HashSet<String>,
}

fn lower(txids: &[String]) -> impl Iterator<Item = String> + '_ {
    txids.iter().map(|txid| txid.to_ascii_lowercase())
}

impl Guards {
    fn cover(&mut self, id: u64, txids: &[String]) {
        for txid in lower(txids).filter(|txid| !txid.is_empty()) {
            let mut beside = false;
            for (_, other) in self.live.iter_mut().filter(|(other, _)| **other != id) {
                if let Some(flag) = other.covered.get_mut(&txid) {
                    *flag = true;
                    beside = true;
                }
            }
            let guard = self.live.entry(id).or_default();
            *guard.covered.entry(txid).or_default() |= beside;
        }
    }
}

// Read by the SQL store alone.
#[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
impl PostsInFlight {
    // A map is whole after a holder's panic: one insert or one remove.
    fn guards(&self) -> std::sync::MutexGuard<'_, Guards> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Is a post that carries `txid` whole in flight?
    pub(crate) fn holds(&self, txid: &str) -> bool {
        let txid = txid.to_ascii_lowercase();
        let guards = self.guards();
        guards.live.values().any(|g| g.covered.contains_key(&txid))
    }

    /// A guard over `txids`, for one post.
    pub(crate) fn guard(self: &Arc<Self>, txids: &[String]) -> PostInFlight {
        let mut guards = self.guards();
        guards.next += 1;
        let id = guards.next;
        guards.cover(id, txids);
        PostInFlight {
            of: Some((self.clone(), id)),
        }
    }

    /// The start of a post of `posted_for` is being written: its bundle
    /// carries `whole`, and beside `posted_for` the start marks `carried`.
    /// Every live guard that covers one of `posted_for` covers `whole` from
    /// here on, and keeps the two lists for the post's report. Called inside
    /// the write of the start, so the post's own guard, taken before that
    /// write, covers all it carries before the write commits. No guard is
    /// made here: one whose call was dropped is gone and is not extended.
    pub(crate) fn extend(&self, posted_for: &[String], whole: &[String], carried: &[String]) {
        let mut guards = self.guards();
        let covers = |g: &Guard| lower(posted_for).any(|txid| g.covered.contains_key(&txid));
        let ids = guards.live.iter().filter(|(_, g)| covers(g));
        let ids: Vec<u64> = ids.map(|(id, _)| *id).collect();
        for id in ids {
            guards.cover(id, whole);
            let guard = guards.live.entry(id).or_default();
            guard.of.extend(lower(posted_for));
            guard.carried.extend(lower(carried));
        }
    }

    /// Is the post now reporting on `txid` a post OF it that was out ALONE:
    /// one guard covers `txid`, its start named `txid` as what it is of, and
    /// no other guard covered it since this one did? A post made with no
    /// guard is not known to have been alone.
    pub(crate) fn alone(&self, txid: &str) -> bool {
        let txid = txid.to_ascii_lowercase();
        let guards = self.guards();
        let live = guards.live.values();
        let mut covering = live.filter(|g| g.covered.contains_key(&txid));
        let first = covering.next();
        first.is_some_and(|g| !g.covered[&txid] && g.of.contains(&txid))
            && covering.next().is_none()
    }

    /// The transactions the starts of the posts of `txid` now in flight
    /// marked beside those they are of.
    pub(crate) fn carried_with(&self, txid: &str) -> HashSet<String> {
        let txid = txid.to_ascii_lowercase();
        let guards = self.guards();
        let of = guards.live.values().filter(|g| g.of.contains(&txid));
        of.flat_map(|g| g.carried.iter().cloned()).collect()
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
            of.guards().live.remove(id);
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
        posts.extend(&[a.to_ascii_uppercase()], &[a.clone(), b.clone()], &[]);
        assert!(posts.holds(&b));
        drop(of_a);
        assert!(!posts.holds(&a) && !posts.holds(&b) && posts.holds(&c));
        posts.extend(std::slice::from_ref(&a), std::slice::from_ref(&b), &[]);
        assert!(!posts.holds(&b), "no guard is made by a start");
        of_c.release();
        posts.extend(std::slice::from_ref(&c), std::slice::from_ref(&b), &[]);
        assert!(!posts.holds(&b), "a released guard is not extended");
    }

    /// A post of a transaction is alone where no other guard covered the
    /// transaction from this one's start to its report: not beside one that
    /// has ended since, nor one its start came to cover; not where it only
    /// carries it, nor with no guard at all.
    #[test]
    fn a_post_is_alone_only_where_no_other_was_out_with_it() {
        let posts = Arc::new(PostsInFlight::default());
        let (a, b) = (vec!["aa".repeat(32)], vec!["bb".repeat(32)]);
        let both = [a.clone(), b.clone()].concat();
        assert!(!posts.alone(&a[0]), "no guard");
        let one = posts.guard(&a);
        assert!(!posts.alone(&a[0]), "no start");
        posts.extend(&a, &a, &[]);
        assert!(posts.alone(&a[0].to_ascii_uppercase()));
        // A post of `b` whose bundle carries `a`, known at its start.
        let two = posts.guard(&b);
        assert!(posts.alone(&a[0]));
        posts.extend(&b, &both, &a);
        assert!(!posts.alone(&a[0]) && posts.alone(&b[0]));
        assert_eq!(posts.carried_with(&b[0]), HashSet::from([a[0].clone()]));
        assert!(posts.carried_with(&a[0]).is_empty());
        drop(two);
        assert!(!posts.alone(&a[0]), "the other has ended: still beside it");
        // A third, while the first is out; then the first ends.
        let three = posts.guard(&a);
        posts.extend(&a, &a, &[]);
        drop(one);
        assert!(!posts.alone(&a[0]), "one of the three was out with it");
        drop(three);
        let next = posts.guard(&a);
        posts.extend(&a, &both, &b);
        assert!(posts.alone(&a[0]) && !posts.alone(&b[0]), "it carries `b`");
        drop(next);
        assert!(!posts.holds(&a[0]) && posts.carried_with(&a[0]).is_empty());
    }
}
