use super::{Caller, LocalOptions};
use crate::protocol::{Fault, Handle};
use std::{
    num::NonZeroU128,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

pub(super) struct Issuer {
    instance: std::num::NonZeroU64,
    duration: Duration,
    sequence: AtomicU64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Owner {
    pub(super) caller: Caller,
    pub(super) mutation_id: Option<NonZeroU128>,
}

impl Issuer {
    pub(super) fn new(options: LocalOptions) -> Self {
        Self::scoped(options.instance, options.lease)
    }

    pub(super) fn scoped(instance: std::num::NonZeroU64, duration: Duration) -> Self {
        Self {
            instance,
            duration,
            sequence: AtomicU64::new(0),
        }
    }

    // Reserve an identity before any effect, including fallible backend calls.
    pub(super) fn reserve(&self, owner: Owner) -> Result<Reservation, Fault> {
        let previous = self
            .sequence
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Fault::Busy)?;
        let instance = u128::from(self.instance.get()) << 64;
        let handle = Handle::new(instance | u128::from(previous + 1)).ok_or(Fault::Busy)?;
        Ok(Reservation {
            owner,
            handle,
            duration: self.duration,
        })
    }
}

pub(super) struct Reservation {
    pub(super) owner: Owner,
    handle: Handle,
    duration: Duration,
}

impl Reservation {
    // Installation starts the caller's clock after the backend has returned.
    pub(super) fn install(self) -> Lease {
        Lease {
            owner: self.owner,
            handle: self.handle,
            duration: self.duration,
            started: Instant::now(),
        }
    }
}

pub(super) struct Lease {
    pub(super) owner: Owner,
    pub(super) handle: Handle,
    duration: Duration,
    started: Instant,
}

impl Lease {
    pub(super) fn live(&self) -> bool {
        self.started.elapsed() < self.duration
    }

    pub(super) fn check(&self, caller: Caller, handle: Handle) -> Result<(), Fault> {
        if self.owner.caller == caller && self.handle == handle && self.live() {
            Ok(())
        } else {
            Err(Fault::Stale)
        }
    }
}
