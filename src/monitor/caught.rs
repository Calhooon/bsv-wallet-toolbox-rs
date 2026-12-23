//! A panic caught where the monitor runs a piece of work, so that it ends the
//! piece and not the task that runs it.
//!
//! What is behind the work stands after an unwind: the store's writer rolls an
//! open transaction back, tokio's locks open, and a standard-library lock gives
//! its value back (`lock_utils`). A build with `panic = "abort"` has no unwind
//! to catch.

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;

use futures::FutureExt;

use crate::Error;

/// Runs `work` to its end. `Err` is the message of a panic.
pub(super) async fn caught<F: Future>(work: F) -> std::result::Result<F::Output, String> {
    AssertUnwindSafe(work)
        .catch_unwind()
        .await
        .map_err(|payload| message_of(payload.as_ref()))
}

/// The error a run that panicked is recorded with.
pub(super) fn failed_by_panic(message: &str) -> Error {
    Error::Internal(format!("panicked: {message}"))
}

fn message_of(payload: &(dyn Any + Send)) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "a panic with no message".to_string()
    }
}
