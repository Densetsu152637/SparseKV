//! Portable virtual-shard routing and transaction rules for a storage adapter.
//!
//! [`Router`] finds an advisory owner. A real [`Authority`] must recheck the
//! route and run [`Ownership`] transitions at the point of access, serialized
//! with participant decisions and handoff. This crate provides no consensus,
//! persistence, listener or data store.
//!
//! ```
//! use sparsekv::cluster::{Owner, Router, Tenant};
//! use std::num::{NonZeroU16, NonZeroU128};
//!
//! fn destination(identity: NonZeroU128, key: &[u8], table: &[Owner]) -> Option<Owner> {
//!     let tenant = Tenant::from_authenticated(identity);
//!     let router = Router::new(NonZeroU16::new(16)?, 4096);
//!     Some(router.route(tenant, key, table).ok()?.owner)
//! }
//! ```

mod admission;
mod history;
mod operations;
mod ownership;
mod routing;

use std::fmt;

use crate::Error;
use crate::sql::ReadError;

pub use admission::{Admission, Capacity, Permit};
pub use history::{Journal, Retention};
pub use operations::{
    Attempt, Authority, Effect, EffectError, FencedParticipant, Mode, Mutation, MutationId, Read,
    ReadReply, Receipt, Request, Target,
};
pub use ownership::{Clock, Cutoff, Ownership, Snapshot, Transaction};
pub use routing::{Node, Owner, Route, Router, Tenant};

/// Redacted failures. Only [`Self::NotCommitted`] proves that a previously
/// dispatched effect was rejected. Refusal of a retry says nothing about
/// whether an earlier request reached the participant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Fault {
    /// Key, value or expiry validation failed.
    Store(Error),
    /// Typed binding, budget or execution error.
    Read(ReadError),
    /// The route names another authenticated namespace.
    Tenant,
    /// Invalid routing version, shard or placement table.
    Placement,
    /// Wrong owner, process incarnation or epoch.
    StaleOwner,
    /// No current agreement or required participant unavailable.
    Unavailable,
    /// Handoff in progress.
    Frozen,
    /// Missing or inconsistent transfer evidence.
    Incomplete,
    /// Incompatible clock domain or time regression.
    Clock,
    /// An in-flight or retained slot limit was reached.
    Capacity,
    /// A non-reusable counter or duration cannot advance.
    Exhausted,
    /// No valid reservation or receipt is provable. Never blindly resubmit.
    Unproven,
    /// Retained identity presented with different operation bytes.
    ChangedReplay,
    /// Insufficient evidence of the outcome. Keep the key fenced.
    Ambiguous,
    /// The participant proved final non-commit.
    NotCommitted,
    /// No matching unresolved completion exists.
    StaleCallback,
    /// No suitable fenced implementation is available.
    Unsupported,
}

impl From<Error> for Fault {
    fn from(error: Error) -> Self {
        Self::Store(error)
    }
}

impl From<ReadError> for Fault {
    fn from(error: ReadError) -> Self {
        Self::Read(error)
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cluster operation failed ({self:?})")
    }
}

impl std::error::Error for Fault {}
