//! The roots the header service confirmed during ONE call of the proof pass.
//!
//! The pass makes a [`PassRoots`], hands it down to its proof doors and to
//! the services it fetches paths from, and drops it when it returns: within
//! the call a confirmed root is not asked again, and nothing is remembered
//! after it. A root not held is always asked, another root at a held height
//! too; a "no" and an error are never held.
//!
//! `create_action`'s `RecordingTracker` is not this: it keeps every answer,
//! a "no" and a fault too, for the step that runs under the write lock.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use bsv_rs::transaction::{ChainTracker, ChainTrackerError};

pub(super) struct PassRoots {
    tracker: Arc<dyn ChainTracker>,
    confirmed: Mutex<HashSet<(u32, String)>>,
}

impl PassRoots {
    pub(super) fn new(tracker: Arc<dyn ChainTracker>) -> Self {
        Self {
            tracker,
            confirmed: Mutex::default(),
        }
    }
}

#[async_trait::async_trait]
impl ChainTracker for PassRoots {
    async fn is_valid_root_for_height(
        &self,
        root: &str,
        height: u32,
    ) -> Result<bool, ChainTrackerError> {
        let pair = (height, root.to_ascii_lowercase());
        if lock(&self.confirmed).contains(&pair) {
            return Ok(true);
        }
        let answer = self.tracker.is_valid_root_for_height(root, height).await?;
        if answer {
            lock(&self.confirmed).insert(pair);
        }
        Ok(answer)
    }

    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        self.tracker.current_height().await
    }
}

/// A holder that panicked leaves whole answers behind: the value is taken.
fn lock<T>(held: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    held.lock().unwrap_or_else(|p| p.into_inner())
}
