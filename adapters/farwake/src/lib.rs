//! Standalone import boundary for the SparseKV contract and released Farwake ECS.
//! Storage integration requires a separate compatibility review.

/// The contract an eventual storage adapter must implement.
///
/// ```
/// use sparsekv_farwake::Kv;
///
/// fn capacity(store: &dyn Kv) -> usize {
///     store.limits().max_entries
/// }
/// ```
pub use sparsekv::Kv;
