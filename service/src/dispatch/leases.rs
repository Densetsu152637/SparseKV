use super::{Caller, LocalOptions};
use crate::protocol::{Fault, Handle};
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};

pub(super) struct Issuer {
    options: LocalOptions,
    sequence: AtomicU64,
}

impl Issuer {
    pub(super) fn new(options: LocalOptions) -> Self {
        Self {
            options,
            sequence: AtomicU64::new(0),
        }
    }

    pub(super) fn issue(&self, caller: Caller) -> Result<Lease, Fault> {
        let previous = self
            .sequence
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Fault::Busy)?;
        let instance = u128::from(self.options.instance.get()) << 64;
        let handle = Handle::new(instance | u128::from(previous + 1)).ok_or(Fault::Busy)?;
        let until = Instant::now()
            .checked_add(self.options.lease)
            .ok_or(Fault::Busy)?;
        Ok(Lease {
            caller,
            handle,
            until,
        })
    }
}

pub(super) struct Lease {
    pub(super) caller: Caller,
    pub(super) handle: Handle,
    until: Instant,
}

impl Lease {
    pub(super) fn live(&self) -> bool {
        Instant::now() < self.until
    }

    pub(super) fn check(&self, caller: Caller, handle: Handle) -> Result<(), Fault> {
        if self.caller == caller && self.handle == handle && self.live() {
            Ok(())
        } else {
            Err(Fault::Stale)
        }
    }
}
