//! Definite-length CBOR version 1. The HTTP and stream adapters share this grammar.
mod decode;
mod encode;
mod fault;

pub use decode::decode;
pub use encode::encode;
pub use fault::Fault;

use std::num::NonZeroU128;
use std::time::Duration;

use sparsekv::catalog::Value;
use sparsekv::sql::ReadResult;
use sparsekv::{Condition, DeleteOutcome, Expiry, Lookup, PutOutcome};

/// The only supported request and response version.
pub const VERSION: u8 = 1;

/// Caller-scoped handle with an instance and a nonrepeating sequence.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Handle(NonZeroU128);

impl Handle {
    /// Parse a handle. Both 64-bit components must be nonzero.
    pub fn new(bits: u128) -> Option<Self> {
        if bits >> 64 == 0 || bits as u64 == 0 {
            return None;
        }
        NonZeroU128::new(bits).map(Self)
    }

    /// Preserve both components exactly on the wire.
    pub fn encoded(self) -> u128 {
        self.0.get()
    }
}

/// A request checked against the protocol limits before backend admission.
pub struct Request {
    pub(crate) limits: crate::Limits,
    pub(crate) id: u64,
    pub(crate) timeout: Duration,
    pub(crate) mutation_id: Option<NonZeroU128>,
    pub(crate) operation: Operation,
}

impl Request {
    /// Transport correlation, independent of mutation identity.
    pub fn id(&self) -> u64 {
        self.id
    }
}

/// Redacted failure. Zero correlation means no valid ID was available.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Failure {
    /// Correlation ID when known.
    pub id: u64,
    /// Stable public reason.
    pub fault: Fault,
}

/// One checked operation. Handles never confer authority on their own.
pub enum Operation {
    /// Look up a raw key.
    Get(Vec<u8>),
    /// Write raw bytes under a precondition and expiry policy.
    Put(Vec<u8>, Vec<u8>, Condition, Expiry),
    /// Remove a raw key under a precondition.
    Delete(Vec<u8>, Condition),
    /// Prepare a bounded read.
    Prepare(String),
    /// Execute a prepared read with typed bindings.
    Execute(Handle, Vec<Value>),
    /// Release a plan explicitly.
    Release(Handle),
    /// Access the separate cache key space.
    Cache(CacheOp),
}

impl Operation {
    /// Whether a timeout after dispatch could hide a state change.
    pub fn changes_state(&self) -> bool {
        !matches!(
            self,
            Self::Get(_) | Self::Execute(..) | Self::Cache(CacheOp::Get(_))
        )
    }
}

/// A fenced source operation names the coordinator of the authoritative write.
/// Only the cluster backend supports these operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceMode {
    /// The application coordinates the fenced source and invalidation.
    Aside,
    /// The injected adapter coordinates the source and cache publication.
    Through,
}

/// A cache operation. Source outcomes come from trusted application callers.
pub enum CacheOp {
    /// Probe without requesting a fill.
    Get(Vec<u8>),
    /// Capture the snapshot before an authoritative read.
    BeginFill(Vec<u8>),
    /// Publish a settled authoritative read.
    FinishFill(Vec<u8>, Handle, Vec<u8>, Expiry),
    /// Give up an unused fill.
    CancelFill(Vec<u8>, Handle),
    /// Acquire a write-aside fence before external dispatch.
    BeginWrite(Vec<u8>),
    /// Report definite rejection or non-dispatch.
    Reject(Vec<u8>, Handle),
    /// Report a committed external change.
    Confirm(Vec<u8>, Handle, Publication),
    /// Retire an uncertain writer without releasing its fence.
    Abandon(Vec<u8>, Handle),
    /// Snapshot a pending generation before obtaining its settled outcome.
    Recover(Vec<u8>),
    /// Repair the cache only, against a captured generation.
    Reconcile(Vec<u8>, Handle, Publication),
    /// Commit once through the injected source.
    PutThrough(Vec<u8>, Vec<u8>),
    /// Delete once through the injected source.
    DeleteThrough(Vec<u8>),
    /// Remove a cached copy.
    Invalidate(Vec<u8>),
    /// Apply a reserved source put with its exact condition and expiry.
    FencedPut(SourceMode, Vec<u8>, Vec<u8>, Condition, Expiry),
    /// Apply a reserved source delete with its exact condition.
    FencedDelete(SourceMode, Vec<u8>, Condition),
}

/// How to publish a settled source result.
pub enum Publication {
    /// Invalidate after a committed write.
    Put,
    /// Invalidate after confirmed absence.
    Delete,
    /// Refresh from canonical bytes with the supplied cache expiry.
    Refresh(Vec<u8>, Expiry),
}

/// A complete successful operation. Conflicts are outcomes, not errors.
pub enum Reply {
    /// No result bytes.
    Done,
    /// Raw or cache read.
    Lookup(Lookup),
    /// Conditional raw write.
    Put(PutOutcome),
    /// Conditional raw delete.
    Delete(DeleteOutcome),
    /// A new plan, write or recovery handle.
    Handle(Handle),
    /// Snapshot and its generation-specific fill handle.
    Fill(Handle, Lookup),
    /// All validated rows from a completed read.
    Rows(ReadResult),
}
