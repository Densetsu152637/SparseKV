use super::{
    Backend, Call,
    cache::Cached,
    leases::{Issuer, Owner},
    reads::Reads,
};
use crate::protocol::{CacheOp, Fault, Operation, Reply};
use sparsekv::{
    Delete, Get, Kv, Put,
    cache::Source,
    sql::{PreparedRead, ReadOptions},
};
use std::{
    num::{NonZeroU64, NonZeroU128},
    sync::{Mutex, MutexGuard, TryLockError},
    time::Duration,
};

/// Trusted settings for one local tenant.
#[derive(Clone, Copy)]
pub struct LocalOptions {
    /// Only credentials for this tenant can access this adapter.
    pub tenant: NonZeroU128,
    /// Nonzero, fresh across service lifetimes. Never reuse an instance number.
    pub instance: NonZeroU64,
    /// Maximum plan slots and, independently, pending cache keys.
    pub slots: usize,
    /// Lifetime of each handle. A fence survives expiration of its handle.
    pub lease: Duration,
}

/// Single-tenant adapter. Raw access and prepared reads use one backend.
/// Only the coordinator can access the separately injected cache store.
pub struct Local<R: PreparedRead, C, S> {
    tenant: NonZeroU128,
    issuer: Issuer,
    raw: Mutex<Reads<R>>,
    cache: Mutex<Cached<C>>,
    source: Mutex<S>,
}

impl<R: Kv + PreparedRead, C: Kv, S: Source> Local<R, C, S> {
    /// Take ownership of two disjoint stores and a bounded source. Reject
    /// invalid slot or lease limits. The caller must never alias the stores.
    pub fn new(options: LocalOptions, raw: R, cache: C, source: S) -> Result<Self, Fault> {
        if !(1..=65536).contains(&options.slots)
            || options.lease.is_zero()
            || options.lease > Duration::from_secs(3600)
        {
            return Err(Fault::Malformed);
        }
        Ok(Self {
            tenant: options.tenant,
            issuer: Issuer::new(options),
            raw: Mutex::new(Reads::new(raw, options.slots)),
            cache: Mutex::new(Cached::new(cache, options.slots)),
            source: Mutex::new(source),
        })
    }

    fn cache_call(
        &self,
        owner: Owner,
        op: CacheOp,
        controls: ReadOptions<'_>,
    ) -> Result<Reply, Fault> {
        match op {
            CacheOp::PutThrough(key, bytes) => self.through(owner, &key, Some(&bytes), controls),
            CacheOp::DeleteThrough(key) => self.through(owner, &key, None, controls),
            other => {
                let mut state = access(&self.cache)?;
                controls.check()?;
                state.apply(owner, other, &self.issuer, controls)
            }
        }
    }

    fn through(
        &self,
        owner: Owner,
        key: &[u8],
        value: Option<&[u8]>,
        controls: ReadOptions<'_>,
    ) -> Result<Reply, Fault> {
        let mut source = access(&self.source)?;
        let intent = {
            let mut state = access(&self.cache)?;
            controls.check()?;
            state.start_source(owner, key, value, controls)?
        };

        // No cache mutex during source I/O. Once dispatched, settle even if
        // the transport goes away. Unknown outcomes leave the fence in place.
        use sparsekv::cache::Confirmation;
        let source_call = InFlight {
            cache: &self.cache,
            key,
        };
        let outcome = match value {
            Some(bytes) => source.put(key, bytes).map(Confirmation::Refresh),
            None => source.delete(key).map(|()| Confirmation::Delete),
        };
        let mut state = source_call.cache.lock().map_err(|_| Fault::Unknown)?;
        state.settle_source(key, &intent, outcome)
    }
}

// A panicking source remains poisoned. Retire the in-flight marker so the
// owner can repair its fenced key from an independently settled outcome.
struct InFlight<'a, C: Kv> {
    cache: &'a Mutex<Cached<C>>,
    key: &'a [u8],
}

impl<C: Kv> Drop for InFlight<'_, C> {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Ok(mut state) = self.cache.lock()
        {
            state.interrupted(self.key);
        }
    }
}

// Contention on one port must not consume every blocking worker.
fn access<T>(mutex: &Mutex<T>) -> Result<MutexGuard<'_, T>, Fault> {
    mutex.try_lock().map_err(|error| match error {
        TryLockError::WouldBlock => Fault::Busy,
        TryLockError::Poisoned(_) => Fault::Unavailable,
    })
}

impl<R, C, S> Backend for Local<R, C, S>
where
    R: Kv + PreparedRead + Send + 'static,
    R::Plan: Send,
    C: Kv + Send + 'static,
    S: Source + Send + 'static,
{
    fn shutdown(&self) -> Result<(), Fault> {
        self.raw.lock().map_err(|_| Fault::Unavailable)?.shutdown()
    }

    fn execute(&self, call: Call<'_>) -> Result<Reply, Fault> {
        let Call {
            caller,
            mutation_id,
            operation,
            controls,
            ..
        } = call;
        if caller.tenant != self.tenant {
            return Err(Fault::Denied);
        }
        if let Operation::Cache(op) = operation {
            return self.cache_call(
                Owner {
                    caller,
                    mutation_id,
                },
                op,
                controls,
            );
        }

        let mut raw = access(&self.raw)?;
        controls.check()?;
        match operation {
            Operation::Get(key) => Ok(Reply::Lookup(raw.store.get(Get::new(&key))?)),
            Operation::Put(key, value, condition, expiry) => {
                Ok(Reply::Put(raw.store.put(Put {
                    key: &key,
                    value: &value,
                    condition,
                    expiry,
                })?))
            }
            Operation::Delete(key, condition) => Ok(Reply::Delete(raw.store.delete(Delete {
                key: &key,
                condition,
            })?)),
            Operation::Prepare(script) => raw.prepare(caller, &script, controls, &self.issuer),
            Operation::Execute(handle, bindings) => {
                raw.execute(caller, handle, &bindings, controls)
            }
            Operation::Release(handle) => raw.release(caller, handle),
            Operation::Cache(_) => Err(Fault::Malformed),
        }
    }
}
