use std::fmt;

use crate::Expiry;

use super::CacheError;

/// Bytes confirmed by the authority for one key, plus their cache lifetime.
///
/// Construct this only from a settled source result or a fresh authoritative
/// read. The library cannot verify provenance or perform serialization.
#[derive(PartialEq, Eq)]
#[must_use]
pub struct Canonical {
    pub(super) value: Vec<u8>,
    pub(super) expiry: Expiry,
}

impl Canonical {
    /// Take ownership of the canonical bytes with no expiry.
    pub fn new(value: impl Into<Vec<u8>>) -> Self {
        Self {
            value: value.into(),
            expiry: Expiry::Never,
        }
    }

    /// Set cache expiry. A relative TTL starts when the cache accepts the put.
    pub fn with_expiry(self, expiry: Expiry) -> Self {
        Self { expiry, ..self }
    }
}

impl fmt::Debug for Canonical {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Canonical")
            .field("value_len", &self.value.len())
            .field("expiry", &self.expiry)
            .finish()
    }
}

/// Settled authoritative result for write-aside or reconciliation.
///
/// ```
/// use sparsekv::Kv;
/// use sparsekv::cache::{Cache, CacheError, Confirmation};
///
/// fn invalidate_after_put<K: Kv, E: From<CacheError>>(
///     cache: &mut Cache<K>,
///     key: &[u8],
///     commit: impl FnOnce() -> Result<(), E>,
/// ) -> Result<(), E> {
///     let intent = cache.begin_write(key)?;
///     commit()?; // If the outcome is unknown, keep the key fenced.
///     cache.confirm(key, &intent, Confirmation::Put).map_err(E::from)
/// }
/// ```
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub enum Confirmation {
    /// A put committed. Invalidate the cached copy.
    Put,
    /// Absence is confirmed. Invalidate the cached copy.
    Delete,
    /// Replace the cached copy with the confirmed canonical value.
    Refresh(Canonical),
}

/// Application adapter for a synchronous authoritative writer.
///
/// Issue one operation per call. An uncertain acknowledgement must remain
/// unknown until the application can establish the final result.
///
/// ```
/// use sparsekv::Kv;
/// use sparsekv::cache::{Cache, Source, ThroughError};
///
/// fn save<K: Kv, E>(
///     cache: &mut Cache<K>,
///     source: &mut dyn Source<Error = E>,
///     key: &[u8],
///     bytes: &[u8],
/// ) -> Result<(), ThroughError<E>> {
///     cache.put_through(source, key, bytes)
/// }
/// ```
pub trait Source {
    /// Application-specific failure detail.
    type Error;

    /// Commit a put and return the value the source actually stored.
    ///
    /// # Errors
    /// Distinguish a definite rejection from any possibly committed write.
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<Canonical, SourceError<Self::Error>>;

    /// Commit a deletion or establish that the key is already absent.
    ///
    /// # Errors
    /// Distinguish a definite rejection from any possibly committed write.
    fn delete(&mut self, key: &[u8]) -> Result<(), SourceError<Self::Error>>;
}

/// A failed source request, classified by its possible effect.
#[derive(Debug, PartialEq, Eq)]
pub enum SourceError<E> {
    /// The operation did not commit and cannot commit later.
    Rejected(E),
    /// The operation may have committed or may still be running.
    Unknown(E),
}

/// Write-through failure, including whether source mutation is possible.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ThroughError<E> {
    /// Admission failed before calling the source.
    Before(CacheError),
    /// The source definitively refused the operation. The fence was released.
    Rejected(E),
    /// The source outcome is unknown. Reconcile before permitting access.
    Unknown(E),
    /// The source committed but the cache update failed. Repair only the cache.
    CommittedUncached(CacheError),
}

impl<E> fmt::Display for ThroughError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Before(error) => write!(f, "source write not started: {error}"),
            Self::Rejected(_) => f.write_str("source rejected write"),
            Self::Unknown(_) => f.write_str("source write outcome unknown"),
            Self::CommittedUncached(error) => write!(f, "source committed, cache failed: {error}"),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for ThroughError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Before(error) | Self::CommittedUncached(error) => Some(error),
            Self::Rejected(error) | Self::Unknown(error) => Some(error),
        }
    }
}
