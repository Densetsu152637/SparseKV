//! Prepare a read once, then supply a fresh key for each execution.
//!
//! Wrap a [`ReadSource`] in a [`Reader`] for bounded keyed SELECTs, or supply
//! another [`PreparedRead`] implementation. It resolves identifiers with the
//! [catalog](crate::catalog) and returns an owned plan. A caller can release
//! that plan even after cancellation or a schema change.
//!
//! ```
//! use sparsekv::catalog::Value;
//! use sparsekv::sql::{PreparedRead, ReadError, ReadOptions, ReadResult};
//!
//! fn lookup(
//!     reader: &mut impl PreparedRead,
//!     key: Vec<u8>,
//!     options: ReadOptions<'_>,
//! ) -> Result<ReadResult, ReadError> {
//!     let plan = reader.prepare(
//!         "SELECT payload, revision FROM records WHERE key = ?",
//!         options,
//!     )?;
//!     let read = reader.execute(&plan, &[Value::Binary(key)], options);
//!     let released = reader.release(&plan);
//!     let result = read?;
//!     released?;
//!     Ok(result)
//! }
//! ```

mod api;
mod budget;
mod parser;
mod prepare;

pub use api::{
    PlanId, PreparedRead, ReadError, ReadLimits, ReadMetrics, ReadOptions, ReadPlan, ReadResource,
    ReadResult,
};
pub use budget::ReadBatch;
pub use prepare::{CacheUsage, Plan, ReadSource, Reader};
