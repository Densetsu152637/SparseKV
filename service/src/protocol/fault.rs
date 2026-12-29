use sparsekv::{Error, Resource, cache::CacheError, sql::ReadError};

/// Stable, payload-free protocol codes. Zero is reserved for success.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Fault {
    /// Invalid, unsupported or trailing encoding.
    Malformed = 1,
    /// Unsupported major version.
    Version = 2,
    /// Invalid credentials, authority, origin or tenant.
    Denied = 3,
    /// Request byte or coordinate limit.
    TooLarge = 4,
    /// The deadline elapsed before admission or during a read.
    Expired = 5,
    /// No admission slot available.
    Busy = 6,
    /// A dispatched mutation may have taken effect.
    Unknown = 7,
    /// The caller cancelled a read.
    Cancelled = 8,
    /// Result exceeds wire limits.
    ResponseLimit = 9,
    /// The backend is unavailable.
    Unavailable = 10,
    /// An empty key is invalid.
    EmptyKey = 11,
    /// The key exceeds the store limit.
    KeyTooLarge = 12,
    /// The value exceeds the store limit.
    ValueTooLarge = 13,
    /// Relative TTL must be positive.
    ZeroTtl = 14,
    /// The expiry is not representable.
    DeadlineOverflow = 15,
    /// The absolute expiry already elapsed.
    DeadlineElapsed = 16,
    /// Too many live entries.
    Entries = 17,
    /// Too many live bytes.
    LiveBytes = 18,
    /// The store cannot issue a fresh revision.
    RevisionExhausted = 19,
    /// The cache is waiting for a source outcome.
    Fenced = 20,
    /// No live caller-owned handle of this kind matches.
    Stale = 21,
    /// The source rejected the request definitively.
    Rejected = 22,
    /// The source committed but the cache still needs repair.
    CommittedUncached = 23,
    /// The read script is unsupported.
    Unsupported = 24,
    /// Invalid binding type or arity.
    Binding = 25,
    /// Invalid result, projection or catalog.
    Catalog = 26,
    /// Read budget exceeded.
    ReadLimit = 27,
}

impl From<Error> for Fault {
    fn from(e: Error) -> Self {
        match e {
            Error::EmptyKey => Self::EmptyKey,
            Error::KeyTooLarge { .. } => Self::KeyTooLarge,
            Error::ValueTooLarge { .. } => Self::ValueTooLarge,
            Error::ZeroTtl => Self::ZeroTtl,
            Error::DeadlineOverflow => Self::DeadlineOverflow,
            Error::DeadlineElapsed => Self::DeadlineElapsed,
            Error::Capacity {
                resource: Resource::Entries,
                ..
            } => Self::Entries,
            Error::Capacity {
                resource: Resource::LiveBytes,
                ..
            } => Self::LiveBytes,
            Error::RevisionExhausted => Self::RevisionExhausted,
            _ => Self::Unavailable,
        }
    }
}

impl From<CacheError> for Fault {
    fn from(e: CacheError) -> Self {
        match e {
            CacheError::Store(cause) => cause.into(),
            CacheError::Fenced => Self::Fenced,
            CacheError::Capacity => Self::Busy,
            CacheError::Stale => Self::Stale,
            _ => Self::Unavailable,
        }
    }
}

impl From<ReadError> for Fault {
    fn from(e: ReadError) -> Self {
        match e {
            ReadError::UnsupportedStatement => Self::Unsupported,
            ReadError::InvalidBinding => Self::Binding,
            ReadError::WrongInstance | ReadError::ReleasedPlan | ReadError::StalePlan => {
                Self::Stale
            }
            ReadError::InvalidRow | ReadError::Catalog(_) => Self::Catalog,
            ReadError::Limit(_) => Self::ReadLimit,
            ReadError::Cancelled => Self::Cancelled,
            ReadError::DeadlineExceeded => Self::Expired,
            _ => Self::Unavailable,
        }
    }
}

impl From<minicbor::decode::Error> for Fault {
    fn from(_: minicbor::decode::Error) -> Self {
        Self::Malformed
    }
}
