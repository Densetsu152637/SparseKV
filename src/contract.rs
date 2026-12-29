use std::fmt;

use crate::Put;

/// Identity of one successful write. Compare tokens for equality only.
///
/// An engine assigns a unique nonzero lifetime to each store incarnation
/// and a unique nonzero sequence to every write in it, across all keys.
/// Never reset the sequence on removal or roll it over. Reject writes with
/// [`Error::RevisionExhausted`] if no fresh identity is available.
///
/// Clients should echo a token unchanged. A valid encoding proves neither
/// that the store issued it nor that the holder has permission to write.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Revision(u128);

impl Revision {
    /// Pack an engine's lifetime and sequence. Either zero field returns
    /// [`None`]. The engine remains responsible for uniqueness.
    pub const fn new(lifetime: u64, sequence: u64) -> Option<Self> {
        if lifetime == 0 || sequence == 0 {
            return None;
        }
        Some(Self(((lifetime as u128) << 64) | sequence as u128))
    }

    /// Decode a token. Reject a zero upper or lower half.
    pub const fn from_u128(encoded: u128) -> Option<Self> {
        Self::new((encoded >> 64) as u64, encoded as u64)
    }

    /// Encode the lifetime in the high 64 bits and sequence in the low 64.
    /// Preserve all 128 bits when transferring or indexing a token.
    pub const fn to_u128(self) -> u128 {
        self.0
    }
}

impl fmt::Debug for Revision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Revision(..)")
    }
}

/// A write precondition evaluated after excluding expired records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Condition {
    /// Permit either presence or absence.
    Any,
    /// Permit only a missing key.
    Absent,
    /// Require a live record with this exact revision.
    Matches(Revision),
}

impl Condition {
    /// Check the live token, using [`None`] for a missing or expired key.
    pub fn allows(self, current: Option<Revision>) -> bool {
        match self {
            Self::Any => true,
            Self::Absent => current.is_none(),
            Self::Matches(expected) => current == Some(expected),
        }
    }
}

/// Absolute record expiry on the store's nondecreasing logical clock.
/// The clock origin belongs to the store. This is independent of any I/O timeout.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Deadline(u64);

impl Deadline {
    /// Set the first millisecond when the record must be absent.
    pub const fn from_millis(millis: u64) -> Self {
        Self(millis)
    }

    /// Return the absolute millisecond count on the store's clock.
    pub const fn as_millis(self) -> u64 {
        self.0
    }

    /// Return true at the deadline and every later instant.
    pub const fn has_elapsed(self, now_ms: u64) -> bool {
        now_ms >= self.0
    }
}

/// The expiry policy supplied with a put.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expiry {
    /// Keep the value until overwritten or removed.
    Never,
    /// Retain the value for this many milliseconds after the write.
    TtlMillis(u64),
    /// Hide the record starting at this absolute store time.
    At(Deadline),
}

impl Expiry {
    /// Convert a write policy to its stored deadline at one clock sample.
    ///
    /// ```
    /// use sparsekv::{Deadline, Error, Expiry};
    ///
    /// let end = Expiry::TtlMillis(5).resolve(100)?;
    /// assert_eq!(end, Some(Deadline::from_millis(105)));
    /// assert_eq!(Expiry::TtlMillis(1).resolve(u64::MAX), Err(Error::DeadlineOverflow));
    /// # Ok::<(), Error>(())
    /// ```
    ///
    /// # Errors
    /// Rejects a zero TTL, an overflowing sum or an already elapsed deadline.
    pub fn resolve(self, now_ms: u64) -> Result<Option<Deadline>, Error> {
        match self {
            Self::Never => Ok(None),
            Self::TtlMillis(0) => Err(Error::ZeroTtl),
            Self::TtlMillis(ttl) => now_ms
                .checked_add(ttl)
                .map(|end| Some(Deadline(end)))
                .ok_or(Error::DeadlineOverflow),
            Self::At(end) if end.has_elapsed(now_ms) => Err(Error::DeadlineElapsed),
            Self::At(end) => Ok(Some(end)),
        }
    }
}

/// An owned snapshot of a live value and its metadata.
#[derive(Clone, PartialEq, Eq)]
pub struct Record {
    /// Original bytes, including an empty vector for a present empty value.
    pub value: Vec<u8>,
    /// Stable until the next successful write to this key.
    pub revision: Revision,
    /// First invisible millisecond, if the record expires.
    pub expires_at: Option<Deadline>,
}

impl fmt::Debug for Record {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Record")
            .field("value_len", &self.value.len())
            .field("revision", &self.revision)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Result of a successful read.
#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use]
pub enum Lookup {
    /// No live record at the sampled time.
    Missing,
    /// The live record, including its revision and expiry.
    Found(Record),
}

/// Result of a put after successful validation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub enum PutOutcome {
    /// The write committed with a fresh token.
    Stored(Revision),
    /// The condition failed and the store made no change.
    Conflict,
}

/// Result of a delete after successful validation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub enum DeleteOutcome {
    /// Removed a live record.
    Deleted,
    /// The condition allowed absence and there was no live record.
    Missing,
    /// The condition failed, including a revision check on a missing key.
    Conflict,
}

/// Inclusive per-request and live data bounds. Zero is a real limit.
/// Live byte accounting covers the key and value once per live record.
/// An engine must budget its physical storage and bookkeeping separately.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Maximum length of a nonempty key.
    pub max_key_bytes: usize,
    /// Maximum length of a value, including empty values.
    pub max_value_bytes: usize,
    /// Maximum number of live keys.
    pub max_entries: usize,
    /// Maximum combined length of live keys and values.
    pub max_live_bytes: usize,
}

impl Limits {
    /// Validate a key before accessing the store.
    ///
    /// # Errors
    /// Returns [`Error::EmptyKey`] or [`Error::KeyTooLarge`].
    pub fn validate_key(self, key: &[u8]) -> Result<(), Error> {
        if key.is_empty() {
            return Err(Error::EmptyKey);
        }
        if key.len() > self.max_key_bytes {
            return Err(Error::KeyTooLarge {
                actual: key.len(),
                limit: self.max_key_bytes,
            });
        }
        Ok(())
    }

    /// Validate the key, value and relative TTL without sampling time.
    ///
    /// # Errors
    /// Returns the first key, value size or zero TTL error, in that order.
    pub fn validate_put(self, request: Put<'_>) -> Result<(), Error> {
        self.validate_key(request.key)?;
        if request.value.len() > self.max_value_bytes {
            return Err(Error::ValueTooLarge {
                actual: request.value.len(),
                limit: self.max_value_bytes,
            });
        }
        if request.expiry == Expiry::TtlMillis(0) {
            return Err(Error::ZeroTtl);
        }
        Ok(())
    }

    /// Check a validated, conditionally allowed put against the live quotas.
    /// Both counts exclude expired records and any record being replaced.
    ///
    /// # Errors
    /// Returns [`Error::Capacity`] for entry count first, then for combined
    /// bytes. An unrepresentable total always exceeds the limit.
    pub fn check_capacity(
        self,
        other_entries: usize,
        other_bytes: usize,
        request: Put<'_>,
    ) -> Result<(), Error> {
        if other_entries >= self.max_entries {
            return Err(Error::Capacity {
                resource: Resource::Entries,
                limit: self.max_entries,
            });
        }
        let total = other_bytes
            .checked_add(request.key.len())
            .and_then(|bytes| bytes.checked_add(request.value.len()));
        if total.is_none_or(|bytes| bytes > self.max_live_bytes) {
            return Err(Error::Capacity {
                resource: Resource::LiveBytes,
                limit: self.max_live_bytes,
            });
        }
        Ok(())
    }
}

/// A quota shared by live records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Resource {
    /// Number of live keys.
    Entries,
    /// Combined length of all live keys and values.
    LiveBytes,
}

/// A rejected operation. Diagnostics never include key or value bytes.
/// A failed condition is an ordinary mutation outcome, separate from errors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// A key must contain at least one byte.
    EmptyKey,
    /// The key exceeds its size limit.
    KeyTooLarge {
        /// Submitted byte count.
        actual: usize,
        /// Inclusive maximum byte count.
        limit: usize,
    },
    /// The value exceeds its size limit.
    ValueTooLarge {
        /// Submitted byte count.
        actual: usize,
        /// Inclusive maximum byte count.
        limit: usize,
    },
    /// A relative TTL must be positive.
    ZeroTtl,
    /// The store cannot serve the request and did not commit it.
    Unavailable,
    /// Adding the TTL to the sampled time would overflow.
    DeadlineOverflow,
    /// The supplied absolute expiry is at or before the sampled time.
    DeadlineElapsed,
    /// A permitted write would exceed a live quota.
    Capacity {
        /// First exhausted resource.
        resource: Resource,
        /// Configured inclusive maximum in that resource's units.
        limit: usize,
    },
    /// Issuing another revision would risk token reuse.
    RevisionExhausted,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyKey => f.write_str("empty key"),
            Self::KeyTooLarge { actual, limit } => {
                write!(f, "key length {actual} exceeds {limit} bytes")
            }
            Self::ValueTooLarge { actual, limit } => {
                write!(f, "value length {actual} exceeds {limit} bytes")
            }
            Self::ZeroTtl => f.write_str("TTL must be positive"),
            Self::Unavailable => f.write_str("store unavailable"),
            Self::DeadlineOverflow => f.write_str("expiry exceeds the clock range"),
            Self::DeadlineElapsed => f.write_str("expiry must be in the future"),
            Self::Capacity { resource, limit } => match resource {
                Resource::Entries => write!(f, "live key count would exceed {limit}"),
                Resource::LiveBytes => write!(f, "live data would exceed {limit} bytes"),
            },
            Self::RevisionExhausted => f.write_str("revision space exhausted"),
        }
    }
}

impl std::error::Error for Error {}
