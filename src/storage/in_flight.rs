//! The posts of a payment that are in flight in this process (#945): what
//! one store's handles know in memory and the disk does not. A post takes a
//! [`PostInFlight`] before its start is written and holds it until its
//! words are; the guard's drop ends it, however the post's path ends. The
//! write of the start extends the guard to everything it marks
//! ([`PostsInFlight::extend`]), so a guard always covers what its post
//! carries whole from before that write commits.
//!
//! A START AND A REPORT PRESENT THEIR OWN GUARD ([`Own`]): a path inside the
//! store hands over the one it took, a caller outside it makes the call
//! inside [`PostInFlight::present`]. One that presents none is that of a post
//! nobody here can follow. Two guards that cover one transaction at once are
//! each marked BESIDE another for it, and stay so; a start that presents no
//! guard marks every guard of what it carries so. That is how a report knows
//! whether its post was out alone ([`PostsInFlight::alone`]), and one that
//! presents no guard was not. The rules that read it are in
//! `sqlx/post_record.rs`.

use std::collections::{HashMap, HashSet};
use std::future::Future;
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
    /// What its post carries whole, and whether another post of the same
    /// transaction was out while this guard covered it.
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
    /// Nothing where guard `id` is released.
    fn cover(&mut self, id: u64, txids: &[String]) {
        if !self.live.contains_key(&id) {
            return;
        }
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
        guards.next = guards.next.saturating_add(1);
        let id = guards.next;
        guards.live.insert(id, Guard::default());
        guards.cover(id, txids);
        PostInFlight {
            of: Some((self.clone(), id)),
        }
    }

    /// The guard the call in hand was made with ([`PostInFlight::present`]),
    /// where it is one of these.
    pub(crate) fn presented(self: &Arc<Self>) -> Own {
        let ours = |post: &Presented| match post {
            Some((of, id)) if Arc::ptr_eq(of, self) => Some(*id),
            _ => None,
        };
        Own(PRESENTED.try_with(ours).ok().flatten())
    }

    /// The start of a post of `posted_for` is being written: its bundle
    /// carries `whole`, and beside `posted_for` the start marks `carried`.
    /// The post's `own` guard covers `whole` from here on, and keeps the two
    /// lists for its report. Called inside the write of the start, so the
    /// guard, taken before that write, covers all the post carries before
    /// the write commits. No guard is made here. With none of its own that
    /// lives, every guard of `whole` was beside this post; those of
    /// `posted_for`, one of which may be the caller's and not presented,
    /// cover `whole` too.
    pub(crate) fn extend(
        &self,
        own: Own,
        posted_for: &[String],
        whole: &[String],
        carried: &[String],
    ) {
        let mut guards = self.guards();
        let own = own.0.filter(|id| guards.live.contains_key(id));
        let covers = |g: &Guard| lower(posted_for).any(|txid| g.covered.contains_key(&txid));
        let ids: Vec<u64> = match own {
            Some(id) => vec![id],
            None => {
                let theirs = guards.live.iter().filter(|(_, g)| covers(g));
                theirs.map(|(id, _)| *id).collect()
            }
        };
        for id in ids {
            guards.cover(id, whole);
            let guard = guards.live.entry(id).or_default();
            guard.of.extend(lower(posted_for));
            guard.carried.extend(lower(carried));
        }
        if own.is_none() {
            for txid in lower(whole) {
                let guards = guards.live.values_mut();
                for beside in guards.filter_map(|g| g.covered.get_mut(&txid)) {
                    *beside = true;
                }
            }
        }
    }

    /// Is the post now reporting on `txid`, whose guard is `own`, a post OF
    /// it that was out ALONE: its start named `txid` as what it is of, and no
    /// other post of it was out since the guard covered it? One that presents
    /// no guard is not known to have been.
    pub(crate) fn alone(&self, own: Own, txid: &str) -> bool {
        let txid = txid.to_ascii_lowercase();
        let guards = self.guards();
        let own = own.0.and_then(|id| guards.live.get(&id));
        own.is_some_and(|g| g.of.contains(&txid) && g.covered.get(&txid) == Some(&false))
    }

    /// The transactions the start of the post of `txid` marked beside those
    /// it is of: the post whose guard is `own`; for a report that presents
    /// none, every post of `txid` now in flight.
    pub(crate) fn carried_with(&self, own: Own, txid: &str) -> HashSet<String> {
        let txid = txid.to_ascii_lowercase();
        let guards = self.guards();
        let whose = |id: &u64| own.0.is_none_or(|own| own == *id);
        let of = guards.live.iter();
        let of = of.filter(|(id, g)| whose(id) && g.of.contains(&txid));
        of.flat_map(|(_, g)| g.carried.iter().cloned()).collect()
    }

    /// The transactions the start of the post whose guard is `own` marked
    /// beside those it is of, whatever it is of.
    pub(crate) fn carried_by(&self, own: Own) -> Vec<String> {
        let guards = self.guards();
        let own = own.0.and_then(|id| guards.live.get(&id));
        own.map_or_else(Vec::new, |g| g.carried.iter().cloned().collect())
    }
}

/// The guard a start or a report presents as its post's own, or none.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Own(Option<u64>);

#[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
impl Own {
    pub(crate) const NONE: Self = Self(None);
}

/// What a [`PostInFlight`] holds: the guards it is one of, and its number.
type Presented = Option<(Arc<PostsInFlight>, u64)>;

tokio::task_local! {
    static PRESENTED: Presented;
}

/// One post in flight: while it lives, `abortAction` is refused for every
/// transaction it covers and their post record reads `unanswered`. Taken
/// from the store that holds the payment
/// (`WalletStorageProvider::post_in_flight`) before the store writes the
/// post's start, and dropped once the post's words are written or its path
/// has ended any other way. The store's write of the start adds every
/// transaction it marks as leaving. The calls that write the start and the
/// words are made inside [`present`](Self::present): made outside it they are
/// those of a post with no guard, which was not alone, leaves no other alone,
/// and whose refusal makes nothing abortable. A storage that keeps no such
/// knowledge (a remote store keeps its own record) gives one that holds
/// nothing.
#[derive(Debug)]
pub struct PostInFlight {
    of: Presented,
}

impl PostInFlight {
    /// A guard that holds nothing.
    pub fn inert() -> Self {
        Self { of: None }
    }

    /// Runs `call` as this post's: a call of the storage that writes the
    /// post's start (`process_action`, the create door) or its words
    /// (`update_transaction_status_after_post`), which reads there whose
    /// start or report it is.
    pub async fn present<F: Future>(&self, call: F) -> F::Output {
        PRESENTED.scope(self.of.clone(), call).await
    }

    /// This guard, for a path of the store that took it.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn own(&self) -> Own {
        Own(self.of.as_ref().map(|(_, id)| *id))
    }

    /// This post also carries `txids` whole. Each is covered once, however
    /// often it is named; it asks nothing and waits for nothing. After
    /// [`release`](Self::release) it covers nothing.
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
        assert!(!posts.holds(&b), "a released guard covers nothing");
        drop(second);
        let inert = PostInFlight::inert();
        inert.cover(std::slice::from_ref(&a));
        assert!(!posts.holds(&a));
    }

    /// The write of a start extends its post's own guard to what the start
    /// marks, and no other; with none presented, each live guard of the
    /// payment. A guard that is gone is not extended.
    #[test]
    fn a_start_extends_the_guard_of_its_post() {
        let posts = Arc::new(PostsInFlight::default());
        let (a, b, c) = ("aa".repeat(32), "bb".repeat(32), "cc".repeat(32));
        let of_a = posts.guard(std::slice::from_ref(&a));
        let of_c = posts.guard(std::slice::from_ref(&c));
        let own = of_a.own();
        let another = posts.guard(std::slice::from_ref(&a));
        posts.extend(own, &[a.to_ascii_uppercase()], &[a.clone(), b.clone()], &[]);
        assert!(posts.holds(&b));
        drop(of_a);
        assert!(posts.holds(&a) && !posts.holds(&b), "its own guard alone");
        posts.extend(own, std::slice::from_ref(&a), &[a.clone(), b.clone()], &[]);
        assert!(posts.holds(&b), "its own is gone: those of the payment");
        drop(another);
        assert!(!posts.holds(&a) && !posts.holds(&b) && posts.holds(&c));
        posts.extend(own, std::slice::from_ref(&a), std::slice::from_ref(&b), &[]);
        assert!(!posts.holds(&b), "no guard is made by a start");
        of_c.release();
        let of = std::slice::from_ref(&c);
        posts.extend(of_c.own(), of, std::slice::from_ref(&b), &[]);
        assert!(!posts.holds(&b), "a released guard is not extended");
    }

    /// A post of a transaction is alone where no other covered it from this
    /// one's start to its report: not beside one that has ended since, nor
    /// one its start came to cover; not where it only carries it.
    #[test]
    fn a_post_is_alone_only_where_no_other_was_out_with_it() {
        let posts = Arc::new(PostsInFlight::default());
        let (a, b) = (vec!["aa".repeat(32)], vec!["bb".repeat(32)]);
        let both = [a.clone(), b.clone()].concat();
        let one = posts.guard(&a);
        assert!(!posts.alone(one.own(), &a[0]), "no start");
        posts.extend(one.own(), &a, &a, &[]);
        assert!(posts.alone(one.own(), &a[0].to_ascii_uppercase()));
        // A post of `b` whose bundle carries `a`, known at its start.
        let two = posts.guard(&b);
        assert!(posts.alone(one.own(), &a[0]));
        posts.extend(two.own(), &b, &both, &a);
        assert!(!posts.alone(one.own(), &a[0]) && !posts.alone(two.own(), &a[0]));
        assert!(posts.alone(two.own(), &b[0]) && !posts.alone(one.own(), &b[0]));
        let with_b = posts.carried_with(two.own(), &b[0]);
        assert_eq!(with_b, HashSet::from([a[0].clone()]));
        assert!(posts.carried_with(one.own(), &a[0]).is_empty());
        drop(two);
        assert!(
            !posts.alone(one.own(), &a[0]),
            "the other has ended: still beside it"
        );
        // A third, while the first is out; then the first ends.
        let three = posts.guard(&a);
        posts.extend(three.own(), &a, &a, &[]);
        drop(one);
        assert!(
            !posts.alone(three.own(), &a[0]),
            "one of the three was out with it"
        );
        drop(three);
        let next = posts.guard(&a);
        posts.extend(next.own(), &a, &both, &b);
        assert!(posts.alone(next.own(), &a[0]));
        assert!(!posts.alone(next.own(), &b[0]), "it carries `b`");
        let own = next.own();
        drop(next);
        assert!(!posts.holds(&a[0]) && !posts.alone(own, &a[0]));
        assert!(posts.carried_with(own, &a[0]).is_empty());
    }

    /// A post with no guard is never alone, whoever else is out, and its
    /// start leaves no post alone that covers what it carries.
    #[test]
    fn a_post_with_no_guard_is_not_alone_and_leaves_none_alone() {
        let posts = Arc::new(PostsInFlight::default());
        let (a, b) = (vec!["aa".repeat(32)], vec!["bb".repeat(32)]);
        let both = [a.clone(), b.clone()].concat();
        let none = Own::NONE;
        assert!(!posts.alone(none, &a[0]));
        let one = posts.guard(&a);
        posts.extend(one.own(), &a, &a, &[]);
        assert!(posts.alone(one.own(), &a[0]) && !posts.alone(none, &a[0]));
        posts.extend(none, &b, &both, &a);
        assert!(!posts.alone(one.own(), &a[0]));
        drop(one);
        let next = posts.guard(&a);
        posts.extend(next.own(), &a, &a, &[]);
        assert!(posts.alone(next.own(), &a[0]));
    }

    /// A call presents the guard it is made inside, to the store the guard
    /// is of and to no other.
    #[tokio::test]
    async fn a_call_presents_its_guard_to_its_own_store() {
        let (posts, others) = (Arc::default(), Arc::default());
        let read = |of: &Arc<PostsInFlight>| of.presented().0;
        let guard = PostsInFlight::guard(&posts, &["aa".repeat(32)]);
        assert_eq!(read(&posts), None);
        let inside = guard.present(async { (read(&posts), read(&others)) });
        assert_eq!(inside.await, (guard.own().0, None));
        let inert = PostInFlight::inert();
        let nested = guard.present(inert.present(async { read(&posts) }));
        assert_eq!(nested.await, None);
        assert!(guard.own().0.is_some() && read(&posts).is_none());
    }
}
