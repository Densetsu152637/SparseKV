use std::fmt;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use crate::catalog::{CatalogError, Projection, Value};

/// A synchronous, read-only interface for embedded callers and service adapters.
///
/// Keep all handles local to one backend lifetime. An operation borrows its
/// inputs for one call. Every error discards staged output and releases
/// operation-local resources before returning.
pub trait PreparedRead {
    /// An owned handle whose metadata survives subsequent calls.
    type Plan: ReadPlan;

    /// Resolve the complete script against the current catalog.
    ///
    /// Check [`ReadOptions::check_script`] before processing text. Reject the
    /// entire script on a write, an unsupported statement, an invalid name,
    /// cancellation or any budget error. Publish a fresh handle only after
    /// [`ReadOptions::prepared`] succeeds. Never retain supplied key bytes.
    fn prepare(&mut self, script: &str, options: ReadOptions<'_>) -> Result<Self::Plan, ReadError>;

    /// Evaluate a live plan against one consistent view.
    ///
    /// Validate the exact active identity, catalog and all bindings before
    /// accessing data. Use [`ReadOptions::bind_key`] for a keyed projection.
    /// A missing or expired key yields zero rows. A backend failure, a stale
    /// handle or any failed check returns an error without partial rows.
    /// Meter the entire operation with [`super::ReadBatch`].
    fn execute(
        &mut self,
        plan: &Self::Plan,
        bindings: &[Value],
        options: ReadOptions<'_>,
    ) -> Result<ReadResult, ReadError>;

    /// Retire this identity and reclaim its backend resources.
    ///
    /// Permit cleanup after cancellation, a timeout or catalog replacement.
    /// Reject a foreign, released or superseded handle without affecting any
    /// live plan. A successful release invalidates every copy of the handle.
    fn release(&mut self, plan: &Self::Plan) -> Result<(), ReadError>;
}

/// Metadata for a single preparation. The backend owns its executable state.
pub trait ReadPlan {
    /// Stable for this handle across all bindings and executions.
    fn id(&self) -> PlanId;

    /// Ordered columns and the complete catalog identity at preparation.
    fn projection(&self) -> &Projection;

    /// Counters for the original preparation, independent of subsequent reads.
    fn metrics(&self) -> ReadMetrics;
}

/// Identity of one prepared handle. A backend assigns a fresh nonzero
/// instance per lifetime and a fresh nonzero sequence per preparation.
/// Never wrap or recycle a pair, even when reusing a slot.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct PlanId {
    instance: u64,
    sequence: u64,
}

impl PlanId {
    /// Return `None` for a zero instance or sequence. The issuer guarantees
    /// uniqueness. Knowing an identifier confers no access rights.
    pub const fn new(instance: u64, sequence: u64) -> Option<Self> {
        if instance == 0 || sequence == 0 {
            return None;
        }
        Some(Self { instance, sequence })
    }

    /// Compare with the receiving instance and its current slot occupant.
    /// A vacant slot means release. A replaced slot means a stale handle.
    pub fn check(self, instance: u64, active: Option<Self>) -> Result<(), ReadError> {
        if self.instance != instance {
            return Err(ReadError::WrongInstance);
        }
        match active {
            None => Err(ReadError::ReleasedPlan),
            Some(current) if current != self => Err(ReadError::StalePlan),
            Some(_) => Ok(()),
        }
    }
}

impl fmt::Debug for PlanId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PlanId(..)")
    }
}

/// Inclusive per-operation ceilings. Zero allows zero use of that resource.
/// The backend may apply tighter limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadLimits {
    /// UTF-8 bytes in the complete script.
    pub max_script_bytes: usize,
    /// Retained plan bytes, including metadata and binding descriptors.
    pub max_plan_bytes: usize,
    /// Binary bytes supplied for the lookup key.
    pub max_binding_bytes: usize,
    /// Visits across all statements, including misses and view acquisition.
    pub max_visits: u64,
    /// Total rows returned.
    pub max_rows: usize,
    /// Total logical size of all cells, as defined by [`ReadMetrics::output_bytes`].
    pub max_output_bytes: usize,
    /// Peak operation-owned bytes, including concurrent scratch and results.
    pub max_owned_bytes: usize,
}

/// Operation controls. The monotonic deadline is exclusive and separate
/// from a record's absolute [`crate::Deadline`]. Once cancelled, keep the
/// flag set until the call returns.
#[derive(Clone, Copy, Debug)]
pub struct ReadOptions<'a> {
    /// Resource ceilings for this call.
    pub limits: ReadLimits,
    /// First instant at which work may no longer proceed.
    pub deadline: Instant,
    /// Signal cancellation by storing `true` with release ordering.
    pub cancelled: &'a AtomicBool,
}

/// Counters for one successful preparation or execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadMetrics {
    /// Work performed, including visits that yielded no row.
    pub visits: u64,
    /// Peak simultaneous owned bytes, including live temporary allocations.
    pub peak_owned_bytes: usize,
    /// Retained plan size at preparation. Execution reuses it and reports zero.
    pub plan_bytes: usize,
    /// One type tag per cell plus its data. Null has no data. Binary and
    /// text use byte length, boolean uses one byte, revision uses sixteen,
    /// and the remaining scalar values use eight.
    pub output_bytes: usize,
}

/// A complete, validated result. Only [`super::ReadBatch::finish`] publishes it.
#[derive(Debug, PartialEq, Eq)]
pub struct ReadResult {
    pub(super) rows: Vec<Vec<Value>>,
    pub(super) metrics: ReadMetrics,
}

impl ReadResult {
    /// Borrow the rows in projection order. An empty slice denotes no match.
    pub fn rows(&self) -> &[Vec<Value>] {
        &self.rows
    }

    /// Take ownership of all rows without copying cell buffers.
    pub fn into_rows(self) -> Vec<Vec<Value>> {
        self.rows
    }

    /// Return this execution's counters.
    pub fn metrics(&self) -> ReadMetrics {
        self.metrics
    }
}

/// Resource whose inclusive ceiling would be exceeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReadResource {
    /// Whole script.
    ScriptBytes,
    /// Retained plan.
    PlanBytes,
    /// Bound binary key.
    BindingBytes,
    /// Visited records or lookup attempts.
    Visits,
    /// Output row count.
    Rows,
    /// Logical bytes in the output.
    OutputBytes,
    /// Peak memory owned by the operation.
    OwnedBytes,
}

/// A rejected read or preparation. Diagnostics exclude scripts and data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReadError {
    /// A write or another unsupported statement occurred anywhere in the script.
    UnsupportedStatement,
    /// Wrong arity or type, null key, or empty key.
    InvalidBinding,
    /// The handle belongs to a different backend lifetime.
    WrongInstance,
    /// A new handle superseded this one.
    StalePlan,
    /// The handle has been released.
    ReleasedPlan,
    /// Invalid projection, changed catalog, or invalid cell.
    Catalog(CatalogError),
    /// The row width differs from the prepared projection.
    InvalidRow,
    /// A ceiling or the representable counter range would be exceeded.
    Limit(ReadResource),
    /// The caller requested cancellation.
    Cancelled,
    /// The operation reached its monotonic deadline.
    DeadlineExceeded,
    /// The backend could not complete the operation.
    Backend,
}

impl From<CatalogError> for ReadError {
    fn from(error: CatalogError) -> Self {
        Self::Catalog(error)
    }
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedStatement => f.write_str("unsupported read statement"),
            Self::InvalidBinding => f.write_str("invalid read binding"),
            Self::WrongInstance => f.write_str("plan belongs to a different instance"),
            Self::StalePlan => f.write_str("plan has been superseded"),
            Self::ReleasedPlan => f.write_str("plan has been released"),
            Self::Catalog(error) => fmt::Display::fmt(error, f),
            Self::InvalidRow => f.write_str("row width differs from projection"),
            Self::Limit(resource) => write!(f, "read limit exceeded for {resource:?}"),
            Self::Cancelled => f.write_str("read cancelled"),
            Self::DeadlineExceeded => f.write_str("read deadline reached"),
            Self::Backend => f.write_str("read backend unavailable"),
        }
    }
}

impl std::error::Error for ReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Catalog(error) => Some(error),
            _ => None,
        }
    }
}
