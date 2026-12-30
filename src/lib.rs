//! A synchronous interface for atomic operations on binary keys.
//!
//! Pass a [`Kv`] implementation into application code. Requests borrow the
//! caller's buffers for one call. A returned [`Record`] outlives the request
//! and any later changes to the store. The [`catalog`] module describes typed
//! read projections independent of the store.
//!
//! # Replace a value only if its revision still matches
//!
//! ```
//! use sparsekv::{Condition, Error, Expiry, Get, Kv, Lookup, Put, PutOutcome};
//!
//! fn replace(store: &mut dyn Kv, key: &[u8], bytes: &[u8]) -> Result<bool, Error> {
//!     let Lookup::Found(old) = store.get(Get::new(key))? else {
//!         return Ok(false);
//!     };
//!     let change = Put::new(key, bytes)
//!         .with_condition(Condition::Matches(old.revision))
//!         .with_expiry(Expiry::TtlMillis(500));
//!     Ok(matches!(store.put(change)?, PutOutcome::Stored(_)))
//! }
//! ```
//!
//! A concurrent overwrite, deletion or expiry between these calls causes a
//! conflict. A caller can read again to decide whether to retry.

#![warn(missing_docs)]

use std::fmt;

pub mod cache;
pub mod catalog;
pub mod cluster;
mod contract;
pub mod sql;

pub use contract::{
    Condition, Deadline, DeleteOutcome, Error, Expiry, Limits, Lookup, PutOutcome, Record,
    Resource, Revision,
};

/// Atomic operations on one key at a time.
///
/// Implementations serialize each operation at a single point, including its
/// clock sample, condition check and accounting. Separate calls can interleave.
/// Every conflict and error preserves the previous entry and its deadline.
/// An expired entry counts as absent even if its storage still exists.
///
/// Validate request sizes and zero TTL before checking availability. Resolve
/// expiry at the operation's logical time, check the condition against the
/// live revision, then check capacity and issue a fresh revision. Never reuse
/// a revision, including after deletion, expiry or a new instance lifetime.
pub trait Kv {
    /// Return the inclusive key, value and live data limits used by this store.
    fn limits(&self) -> Limits;

    /// Return a snapshot of the live record, or [`Lookup::Missing`].
    ///
    /// # Errors
    /// Returns a key validation error or [`Error::Unavailable`].
    fn get(&mut self, request: Get<'_>) -> Result<Lookup, Error>;

    /// Replace the entire value and expiry, or report a condition conflict.
    ///
    /// # Errors
    /// Returns a validation, availability, deadline, capacity or revision error.
    fn put(&mut self, request: Put<'_>) -> Result<PutOutcome, Error>;

    /// Check the condition before reporting absence. Matching a revision on
    /// a missing key conflicts. An unconditional delete there reports a miss.
    ///
    /// # Errors
    /// Returns a key validation error or [`Error::Unavailable`].
    fn delete(&mut self, request: Delete<'_>) -> Result<DeleteOutcome, Error>;
}

/// Read one binary key.
#[derive(Clone, Copy, PartialEq, Eq)]
#[must_use]
pub struct Get<'a> {
    /// Nonempty key bytes.
    pub key: &'a [u8],
}

impl fmt::Debug for Get<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Get")
            .field("key_len", &self.key.len())
            .finish()
    }
}

impl<'a> Get<'a> {
    /// Borrow a key for one read.
    pub const fn new(key: &'a [u8]) -> Self {
        Self { key }
    }
}

/// Insert or overwrite a value and set its expiry policy.
#[derive(Clone, Copy, PartialEq, Eq)]
#[must_use]
pub struct Put<'a> {
    /// Nonempty key bytes.
    pub key: &'a [u8],
    /// Exact bytes to store, possibly empty.
    pub value: &'a [u8],
    /// Precondition evaluated against the live record.
    pub condition: Condition,
    /// Expiry of the new record, independent of the old expiry.
    pub expiry: Expiry,
}

impl fmt::Debug for Put<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Put")
            .field("key_len", &self.key.len())
            .field("value_len", &self.value.len())
            .field("condition", &self.condition)
            .field("expiry", &self.expiry)
            .finish()
    }
}

impl<'a> Put<'a> {
    /// Prepare an unconditional write with no expiry.
    pub const fn new(key: &'a [u8], value: &'a [u8]) -> Self {
        Self {
            key,
            value,
            condition: Condition::Any,
            expiry: Expiry::Never,
        }
    }

    /// Require this condition at the instant of the write.
    pub const fn with_condition(self, condition: Condition) -> Self {
        Self { condition, ..self }
    }

    /// Apply this expiry policy if the write succeeds.
    pub const fn with_expiry(self, expiry: Expiry) -> Self {
        Self { expiry, ..self }
    }
}

/// Delete a key if its live state satisfies a condition.
#[derive(Clone, Copy, PartialEq, Eq)]
#[must_use]
pub struct Delete<'a> {
    /// Nonempty key bytes.
    pub key: &'a [u8],
    /// Precondition evaluated before determining the deletion outcome.
    pub condition: Condition,
}

impl fmt::Debug for Delete<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Delete")
            .field("key_len", &self.key.len())
            .field("condition", &self.condition)
            .finish()
    }
}

impl<'a> Delete<'a> {
    /// Prepare an unconditional deletion.
    pub const fn new(key: &'a [u8]) -> Self {
        Self {
            key,
            condition: Condition::Any,
        }
    }

    /// Require this condition at the instant of deletion.
    pub const fn with_condition(self, condition: Condition) -> Self {
        Self { condition, ..self }
    }
}
