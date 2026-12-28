//! A wait on others inside a store's receive door, with no queue of a
//! [`WalletStorageManager`](crate::managers::WalletStorageManager) held.
//!
//! A manager runs each call of a store under the permits of its queues, so
//! any other call waits for this one. The receive door's post is made between
//! the write that keeps the payment and the write of its answer, and may take
//! seconds. The manager runs the door in [`Queues::around`]; the door makes
//! the post in [`apart`], which lets the permits go and takes them back after
//! it. A door no manager runs holds none, and [`apart`] is the wait alone.

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use futures::future::BoxFuture;
use tokio::sync::OwnedSemaphorePermit;

use crate::error::Result;

tokio::task_local! {
    static HELD: Arc<Queues>;
}

/// Takes a manager's permits, in the manager's own order.
type Take = Box<dyn Fn() -> BoxFuture<'static, Result<Vec<OwnedSemaphorePermit>>> + Send + Sync>;

/// The permits a manager holds around one door, and how to take them back.
pub(crate) struct Queues {
    take: Take,
    permits: Mutex<Vec<OwnedSemaphorePermit>>,
}

impl Queues {
    pub(crate) fn new(take: Take, permits: Vec<OwnedSemaphorePermit>) -> Self {
        Self {
            take,
            permits: Mutex::new(permits),
        }
    }

    /// Runs `door` with the permits held, but for what it does [`apart`].
    pub(crate) async fn around<F: Future>(self, door: F) -> F::Output {
        HELD.scope(Arc::new(self), door).await
    }

    fn hold(&self, permits: Vec<OwnedSemaphorePermit>) {
        *self.permits.lock().unwrap_or_else(PoisonError::into_inner) = permits;
    }
}

/// `wait`'s output, with no queue held while it runs. The second is an error
/// where the door may not write any more: the permits did not come back in
/// time. The manager's active is the same after it: a switch waits for the
/// doors.
pub(crate) async fn apart<F: Future>(wait: F) -> (F::Output, Result<()>) {
    let Ok(queues) = HELD.try_with(Arc::clone) else {
        return (wait.await, Ok(()));
    };
    queues.hold(Vec::new());
    let output = wait.await;
    let back = (queues.take)().await.map(|permits| queues.hold(permits));
    (output, back)
}
