//! Coordinate a private [`Kv`] cache with an application-owned authority.
//!
//! Begin a write before dispatching it. A lost reply leaves the key fenced.
//! Once the source has settled, repair the cache without replaying the write.
//!
//! ```
//! use sparsekv::Kv;
//! use sparsekv::cache::{Cache, CacheError, Canonical, Confirmation};
//!
//! fn repair<K: Kv>(
//!     cache: &mut Cache<K>,
//!     key: &[u8],
//!     read_settled: impl FnOnce() -> Option<Vec<u8>>,
//! ) -> Result<(), CacheError> {
//!     let intent = cache.pending(key).ok_or(CacheError::Stale)?;
//!     let result = match read_settled() {
//!         Some(value) => Confirmation::Refresh(Canonical::new(value)),
//!         None => Confirmation::Delete,
//!     };
//!     cache.reconcile(key, &intent, result)
//! }
//! ```
//!
//! All access to a key must go through the same coordinator. A crash loses
//! every fence. Discard the cache and resolve outstanding source operations
//! before permitting reads after restart.

mod source;

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Weak};

use crate::{Condition, Delete, DeleteOutcome, Error, Get, Kv, Lookup, Put, PutOutcome};

pub use source::{Canonical, Confirmation, Source, SourceError, ThroughError};

/// A cache operation could not complete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CacheError {
    /// The injected store rejected the operation or its input.
    Store(Error),
    /// A write owns this key, possibly awaiting reconciliation.
    Fenced,
    /// No slot is available for a new pending key.
    Capacity,
    /// A token is foreign, retired or inconsistent with the live record.
    Stale,
}

impl From<Error> for CacheError {
    fn from(error: Error) -> Self {
        Self::Store(error)
    }
}

impl fmt::Display for CacheError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(error) => error.fmt(f),
            Self::Fenced => f.write_str("key has an unresolved write"),
            Self::Capacity => f.write_str("pending key limit reached"),
            Self::Stale => f.write_str("cache operation is stale"),
        }
    }
}

impl std::error::Error for CacheError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Store(error) => Some(error),
            _ => None,
        }
    }
}

/// Permission to publish one authoritative read against its original snapshot.
/// Dropping all copies makes its slot reclaimable.
#[derive(Clone, Debug)]
#[must_use]
pub struct Fill {
    generation: Arc<()>,
    condition: Condition,
}

/// Identity of a particular write fence. Dropping this handle never releases it.
#[derive(Clone, Debug)]
#[must_use]
pub struct Intent(Arc<()>);

impl PartialEq for Intent {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Intent {}

// One allocation per generation. A late callback keeps its allocation alive,
// so its identity cannot be recycled for any key or coordinator it could meet.
enum Pending {
    Filling(Weak<()>),
    Writing(Intent),
    Recovering(Intent),
}

/// A single synchronous coordinator owning the cache store.
///
/// Serialize calls to this instance. A fill or write-aside call can return a
/// token, allowing independent work while the application contacts the source.
/// Write-through holds the mutable borrow for the whole source call.
pub struct Cache<K> {
    store: K,
    max_pending_keys: usize,
    pending: BTreeMap<Box<[u8]>, Pending>,
}

impl<K: Kv> Cache<K> {
    /// Use an empty or already consistent private store. Zero slots permits
    /// ordinary reads only. Every pending key must fit the store's key limit.
    pub fn new(store: K, max_pending_keys: usize) -> Self {
        Self {
            store,
            max_pending_keys,
            pending: BTreeMap::new(),
        }
    }

    /// Read a cache snapshot without allocating a fill slot.
    ///
    /// # Errors
    /// Returns [`CacheError::Fenced`] during unresolved writes or a store error.
    pub fn get(&mut self, key: &[u8]) -> Result<Lookup, CacheError> {
        self.check_readable(key)?;
        Ok(self.store.get(Get::new(key))?)
    }

    /// Capture the current record or absence before fetching authoritative data.
    /// A successful call supersedes any previous fill for this key.
    ///
    /// # Errors
    /// Returns a store, capacity or fence error before issuing a token.
    pub fn begin_fill(&mut self, key: &[u8]) -> Result<(Lookup, Fill), CacheError> {
        self.admit(key)?;
        let snapshot = self.store.get(Get::new(key))?;
        let condition = match &snapshot {
            Lookup::Found(record) => Condition::Matches(record.revision),
            Lookup::Missing => Condition::Absent,
        };
        let generation = Arc::new(());
        let slot = Pending::Filling(Arc::downgrade(&generation));
        self.pending.insert(key.into(), slot);
        Ok((
            snapshot,
            Fill {
                generation,
                condition,
            },
        ))
    }

    /// Publish one confirmed read. A matching ticket is spent even on failure.
    ///
    /// # Errors
    /// Returns [`CacheError::Stale`] if the ticket or original snapshot no
    /// longer matches, including expiry of a previously live record. Store
    /// errors preserve the previous cache state.
    pub fn finish_fill(
        &mut self,
        key: &[u8],
        fill: &Fill,
        value: Canonical,
    ) -> Result<(), CacheError> {
        self.cancel_fill(key, fill)?;
        self.store_value(key, value, fill.condition)
    }

    /// Retire a fill without modifying the cached value.
    ///
    /// # Errors
    /// Returns [`CacheError::Stale`] for a foreign or superseded fill.
    pub fn cancel_fill(&mut self, key: &[u8], fill: &Fill) -> Result<(), CacheError> {
        match self.pending.get(key) {
            Some(Pending::Filling(id)) if id.ptr_eq(&Arc::downgrade(&fill.generation)) => {
                self.pending.remove(key);
                Ok(())
            }
            _ => Err(CacheError::Stale),
        }
    }

    /// Fence the key before the application starts its external mutation.
    /// This retires any fill, even if the source later rejects the mutation.
    ///
    /// # Errors
    /// Returns a validation, capacity or fence error before admission.
    pub fn begin_write(&mut self, key: &[u8]) -> Result<Intent, CacheError> {
        self.admit(key)?;
        let intent = Intent(Arc::new(()));
        self.pending
            .insert(key.into(), Pending::Writing(intent.clone()));
        Ok(intent)
    }

    /// Release an active write only after definitive rejection or non-dispatch.
    /// The old record remains subject to its original deadline.
    ///
    /// # Errors
    /// Returns [`CacheError::Stale`] unless this is the active write intent.
    pub fn reject(&mut self, key: &[u8], intent: &Intent) -> Result<(), CacheError> {
        self.check_writer(key, intent)?;
        self.pending.remove(key);
        Ok(())
    }

    /// Publish a confirmed write-aside result without invoking a source writer.
    /// Both [`Confirmation::Put`] and [`Confirmation::Delete`] invalidate.
    ///
    /// # Errors
    /// Refuses stale intents. On cache failure the source remains committed
    /// and the key fenced. Use [`Self::pending`] and [`Self::reconcile`].
    pub fn confirm(
        &mut self,
        key: &[u8],
        intent: &Intent,
        result: Confirmation,
    ) -> Result<(), CacheError> {
        self.check_writer(key, intent)?;
        self.repair(key, result)
    }

    /// Invalidate the cached record and retire any fill. No source call occurs.
    ///
    /// # Errors
    /// Returns an admission error or a cache error. A failed deletion after
    /// admission leaves the key fenced until reconciliation.
    pub fn invalidate(&mut self, key: &[u8]) -> Result<(), CacheError> {
        self.admit(key)?;
        self.repair(key, Confirmation::Put)
    }

    /// Capture an active or unresolved write generation **before** obtaining
    /// its authoritative outcome. Returns none for other keys, including fills.
    pub fn pending(&self, key: &[u8]) -> Option<Intent> {
        match self.pending.get(key)? {
            Pending::Writing(intent) | Pending::Recovering(intent) => Some(intent.clone()),
            Pending::Filling(_) => None,
        }
    }

    /// Repair a fenced key from a settled source result. Never replay the write.
    /// The application must establish that no earlier operation can still commit.
    ///
    /// # Errors
    /// Refuses a stale generation. Cache failure leaves a new fence in place.
    pub fn reconcile(
        &mut self,
        key: &[u8],
        intent: &Intent,
        result: Confirmation,
    ) -> Result<(), CacheError> {
        if self.pending(key).as_ref() != Some(intent) {
            return Err(CacheError::Stale);
        }
        self.repair(key, result)
    }

    /// Call the source once after admission, then cache only its canonical reply.
    ///
    /// # Errors
    /// Returns [`ThroughError`] with the source outcome and any cache failure.
    pub fn put_through<S: Source + ?Sized>(
        &mut self,
        source: &mut S,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), ThroughError<S::Error>> {
        self.store
            .limits()
            .validate_put(Put::new(key, value))
            .map_err(|error| ThroughError::Before(error.into()))?;
        self.through(key, || source.put(key, value).map(Confirmation::Refresh))
    }

    /// Call the source once after admission, then invalidate the cached copy.
    ///
    /// # Errors
    /// Returns [`ThroughError`] with the source outcome and any cache failure.
    pub fn delete_through<S: Source + ?Sized>(
        &mut self,
        source: &mut S,
        key: &[u8],
    ) -> Result<(), ThroughError<S::Error>> {
        self.through(key, || source.delete(key).map(|()| Confirmation::Delete))
    }

    fn check_readable(&self, key: &[u8]) -> Result<(), CacheError> {
        self.store.limits().validate_key(key)?;
        if matches!(
            self.pending.get(key),
            Some(Pending::Writing(_) | Pending::Recovering(_))
        ) {
            return Err(CacheError::Fenced);
        }
        Ok(())
    }

    fn admit(&mut self, key: &[u8]) -> Result<(), CacheError> {
        self.check_readable(key)?;
        if self.pending.contains_key(key) || self.pending.len() < self.max_pending_keys {
            return Ok(());
        }
        // Only abandoned reads can be reclaimed. A lost write may still commit.
        self.pending.retain(|_, slot| match slot {
            Pending::Filling(id) => id.strong_count() != 0,
            Pending::Writing(_) | Pending::Recovering(_) => true,
        });
        if self.pending.len() >= self.max_pending_keys {
            return Err(CacheError::Capacity);
        }
        Ok(())
    }

    fn check_writer(&self, key: &[u8], intent: &Intent) -> Result<(), CacheError> {
        match self.pending.get(key) {
            Some(Pending::Writing(active)) if active == intent => Ok(()),
            _ => Err(CacheError::Stale),
        }
    }

    fn through<E>(
        &mut self,
        key: &[u8],
        write: impl FnOnce() -> Result<Confirmation, SourceError<E>>,
    ) -> Result<(), ThroughError<E>> {
        self.admit(key).map_err(ThroughError::Before)?;
        self.fence_for_recovery(key);
        match write() {
            Ok(result) => self
                .publish(key, result)
                .map_err(ThroughError::CommittedUncached),
            Err(SourceError::Unknown(error)) => Err(ThroughError::Unknown(error)),
            Err(SourceError::Rejected(error)) => {
                self.pending.remove(key);
                Err(ThroughError::Rejected(error))
            }
        }
    }

    fn fence_for_recovery(&mut self, key: &[u8]) {
        self.pending
            .insert(key.into(), Pending::Recovering(Intent(Arc::new(()))));
    }

    fn repair(&mut self, key: &[u8], result: Confirmation) -> Result<(), CacheError> {
        // Retire the original completion before entering fallible cache code.
        // Even a late rejection cannot now expose the old cached value.
        self.fence_for_recovery(key);
        self.publish(key, result)
    }

    fn publish(&mut self, key: &[u8], result: Confirmation) -> Result<(), CacheError> {
        match result {
            Confirmation::Refresh(value) => self.store_value(key, value, Condition::Any)?,
            Confirmation::Put | Confirmation::Delete => {
                match self.store.delete(Delete::new(key))? {
                    DeleteOutcome::Deleted | DeleteOutcome::Missing => {}
                    DeleteOutcome::Conflict => return Err(CacheError::Stale),
                }
            }
        }
        self.pending.remove(key);
        Ok(())
    }

    fn store_value(
        &mut self,
        key: &[u8],
        value: Canonical,
        condition: Condition,
    ) -> Result<(), CacheError> {
        let request = Put::new(key, &value.value)
            .with_condition(condition)
            .with_expiry(value.expiry);
        match self.store.put(request)? {
            PutOutcome::Stored(_) => Ok(()),
            PutOutcome::Conflict => Err(CacheError::Stale),
        }
    }
}
