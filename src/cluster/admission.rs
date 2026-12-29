use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::{Fault, Router, Tenant};

/// Inclusive slot limits. Zero denies admission on that dimension.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capacity {
    /// All keys of one authenticated tenant, across all shards.
    pub per_tenant: usize,
    /// One virtual shard, across all tenants.
    pub per_shard: usize,
    /// Entire admission domain.
    pub total: usize,
}

const STRIPES: usize = 32;

/// Local in-flight work accounting. No lock is held for the duration of a call.
/// Partition these budgets across front ends if limits must hold across processes.
pub struct Admission {
    limits: Capacity,
    total: AtomicUsize,
    shards: Box<[AtomicUsize]>,
    tenants: [Mutex<HashMap<Tenant, usize>>; STRIPES],
    hash: RandomState,
}

fn reserve(counter: &AtomicUsize, limit: usize) -> Result<(), Fault> {
    counter
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
            (used < limit).then(|| used + 1)
        })
        .map(|_| ())
        .map_err(|_| Fault::Capacity)
}

impl Admission {
    /// Allocate counters only for the configured shard space.
    pub fn new(router: Router, limits: Capacity) -> Self {
        Self {
            limits,
            total: AtomicUsize::new(0),
            shards: (0..router.shards().get())
                .map(|_| AtomicUsize::new(0))
                .collect(),
            tenants: std::array::from_fn(|_| Mutex::new(HashMap::new())),
            hash: RandomState::new(),
        }
    }

    /// Acquire before queuing or dispatch. Use the trusted tenant and rederived
    /// shard. A full budget rejects without queuing or retaining a tenant slot.
    pub fn acquire(&self, tenant: Tenant, shard: u16) -> Result<Permit<'_>, Fault> {
        let shard = self
            .shards
            .get(usize::from(shard))
            .ok_or(Fault::Placement)?;
        let stripe = &self.tenants[self.hash.hash_one(tenant) as usize % STRIPES];
        let mut tenants = stripe.lock().map_err(|_| Fault::Unavailable)?;
        let count = tenants.get(&tenant).copied().unwrap_or(0);
        if count >= self.limits.per_tenant {
            return Err(Fault::Capacity);
        }
        reserve(shard, self.limits.per_shard)?;
        if let Err(error) = reserve(&self.total, self.limits.total) {
            shard.fetch_sub(1, Ordering::Relaxed);
            return Err(error);
        }
        tenants.insert(tenant, count + 1);
        Ok(Permit {
            tenant,
            stripe,
            shard,
            total: &self.total,
        })
    }

    /// Number of outstanding work slots, including work being admitted.
    pub fn in_flight(&self) -> usize {
        self.total.load(Ordering::Relaxed)
    }

    /// Diagnostic count of retained tenant counters. Sample after draining
    /// to get an exact value. A poisoned counter group fails closed.
    pub fn tracked_tenants(&self) -> Result<usize, Fault> {
        self.tenants.iter().try_fold(0, |count, stripe| {
            Ok(count + stripe.lock().map_err(|_| Fault::Unavailable)?.len())
        })
    }
}

/// Dropping a permit after completion or cancellation returns all three slots.
/// A transport disconnect must leave it with work that is still executing.
#[must_use]
pub struct Permit<'a> {
    tenant: Tenant,
    stripe: &'a Mutex<HashMap<Tenant, usize>>,
    shard: &'a AtomicUsize,
    total: &'a AtomicUsize,
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut tenants = self
            .stripe
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(count) = tenants.get_mut(&self.tenant) {
            *count -= 1;
            if *count == 0 {
                tenants.remove(&self.tenant);
            }
        }
        self.shard.fetch_sub(1, Ordering::Relaxed);
        self.total.fetch_sub(1, Ordering::Relaxed);
    }
}
