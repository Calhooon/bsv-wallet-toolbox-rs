//! The standard library's `RwLock`, read and written past a panic.
//!
//! A standard-library lock whose holder panicked is "poisoned": every later
//! `read` and `write` answers an error, for good. These helpers take the value
//! back instead, which is right only where a panic part way through a write
//! leaves a value that still means something. What each lock they are used on
//! holds, and why that is so:
//!
//! - The provider lists of `Services`: the providers and their order are set
//!   when the `Services` is built, and a call after that moves the index of the
//!   one asked first (always taken modulo the count) and the counts of past
//!   calls. A write cut short leaves a count one short.
//! - The slots set whole by one assignment: the store's settings, services,
//!   identity key and name; the manager's services and cached settings; the
//!   broadcast memory, the fiat rates and the BSV rate. The slot holds the
//!   old value or the new one.
//! - The store's known users: each entry is one `users` row's number and
//!   identity key, inserted whole. An entry that is missing is read from the
//!   store again.
//!
//! A lock over values that must change together does not belong here.

use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// Acquires a read lock, whether or not a holder of it panicked. Never an
/// error; the `Result` is the signature its callers have.
pub fn lock_read<T>(lock: &RwLock<T>) -> crate::Result<RwLockReadGuard<'_, T>> {
    Ok(lock.read().unwrap_or_else(PoisonError::into_inner))
}

/// Acquires a write lock, whether or not a holder of it panicked. Never an
/// error; the `Result` is the signature its callers have.
pub fn lock_write<T>(lock: &RwLock<T>) -> crate::Result<RwLockWriteGuard<'_, T>> {
    Ok(lock.write().unwrap_or_else(PoisonError::into_inner))
}
