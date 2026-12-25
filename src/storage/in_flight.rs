//! The posts of a payment that are in flight in this process (#945): what
//! one store's handles know in memory and the disk does not. A post takes a
//! [`PostInFlight`] before its bytes leave and holds it until its words are
//! written; the guard's drop ends it, however the post's path ends. The
//! rule that reads it is in `sqlx/post_record.rs`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

/// How many posts in flight carry each transaction whole, by its txid in
/// lower case. One a store, shared by its handles.
#[derive(Debug, Default)]
pub(crate) struct PostsInFlight(Mutex<HashMap<String, usize>>);

impl PostsInFlight {
    /// Is a post that carries `txid` whole in flight?
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn holds(&self, txid: &str) -> bool {
        // A count is whole after a holder's panic: one insert or one remove.
        let posts = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        posts.contains_key(&txid.to_ascii_lowercase())
    }

    /// A guard over `txids`, for one post.
    #[cfg_attr(not(feature = "sqlite"), allow(dead_code))]
    pub(crate) fn guard(self: &Arc<Self>, txids: &[String]) -> PostInFlight {
        let guard = PostInFlight {
            of: Some(self.clone()),
            covered: Mutex::new(Vec::new()),
        };
        guard.cover(txids);
        guard
    }
}

/// One post in flight: while it lives, `abortAction` is refused for every
/// transaction it covers and their post record reads `unanswered`. Taken
/// from the store that holds the payment
/// (`WalletStorageProvider::post_in_flight`) before the bytes leave, and
/// dropped once the post's words are written or its path has ended any
/// other way. A storage that keeps no such knowledge (a remote store keeps
/// its own record) gives one that holds nothing.
#[derive(Debug)]
pub struct PostInFlight {
    of: Option<Arc<PostsInFlight>>,
    covered: Mutex<Vec<String>>,
}

impl PostInFlight {
    /// A guard that holds nothing.
    pub fn inert() -> Self {
        Self {
            of: None,
            covered: Mutex::new(Vec::new()),
        }
    }

    /// This post also carries `txids` whole. Each is covered once, however
    /// often it is named; it asks nothing and waits for nothing.
    pub fn cover(&self, txids: &[String]) {
        let Some(of) = &self.of else {
            return;
        };
        let mut covered = self.covered.lock().unwrap_or_else(PoisonError::into_inner);
        let mut posts = of.0.lock().unwrap_or_else(PoisonError::into_inner);
        for txid in txids {
            let txid = txid.to_ascii_lowercase();
            if txid.is_empty() || covered.contains(&txid) {
                continue;
            }
            *posts.entry(txid.clone()).or_default() += 1;
            covered.push(txid);
        }
    }

    /// The post is over, or is not made after all: nothing is covered from
    /// here on, as after the guard's drop. A caller that ends its own
    /// payment before any byte left (the wallet, where it could not build
    /// its bundle) calls it ahead of that abort.
    pub fn release(&self) {
        let Some(of) = &self.of else {
            return;
        };
        let mut covered = self.covered.lock().unwrap_or_else(PoisonError::into_inner);
        let mut posts = of.0.lock().unwrap_or_else(PoisonError::into_inner);
        for txid in covered.drain(..) {
            if let Some(count) = posts.get_mut(&txid) {
                *count -= 1;
                if *count == 0 {
                    posts.remove(&txid);
                }
            }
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
}
