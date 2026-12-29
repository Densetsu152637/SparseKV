//! A handle retains only validated text. Owner-local plans and views never
//! cross the authority boundary, even while a shard is moving.
use super::{
    Caller,
    leases::{Issuer, Lease, Owner},
};
use crate::protocol::{Fault, Handle, Reply};
use sparsekv::sql::ReadOptions;
use std::{
    collections::{BTreeMap, HashMap},
    num::{NonZeroU64, NonZeroU128},
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Default)]
struct Registry {
    entries: BTreeMap<u128, (Lease, Arc<str>)>,
    tenants: HashMap<NonZeroU128, usize>,
}

impl Registry {
    fn remove(&mut self, handle: u128) {
        if let Some((lease, _)) = self.entries.remove(&handle) {
            let tenant = lease.owner.caller.tenant;
            if let Some(count) = self.tenants.get_mut(&tenant) {
                *count -= 1;
                if *count == 0 {
                    self.tenants.remove(&tenant);
                }
            }
        }
    }

    fn check(&self, caller: Caller, handle: Handle) -> Result<&Arc<str>, Fault> {
        let (lease, text) = self.entries.get(&handle.encoded()).ok_or(Fault::Stale)?;
        lease.check(caller, handle)?;
        Ok(text)
    }
}

pub(crate) struct Scripts {
    issuer: Issuer,
    slots: usize,
    per_tenant: usize,
    live: Mutex<Registry>,
}

impl Scripts {
    pub(crate) fn new(
        instance: NonZeroU64,
        lease: Duration,
        slots: usize,
        per_tenant: usize,
    ) -> Result<Self, Fault> {
        if !(1..=65_536).contains(&slots)
            || !(1..=slots).contains(&per_tenant)
            || lease.is_zero()
            || lease > Duration::from_secs(3600)
        {
            return Err(Fault::Malformed);
        }
        Ok(Self {
            issuer: Issuer::scoped(instance, lease),
            slots,
            per_tenant,
            live: Mutex::default(),
        })
    }

    pub(crate) fn install(
        &self,
        caller: Caller,
        script: &str,
        options: ReadOptions<'_>,
    ) -> Result<Reply, Fault> {
        let text: Arc<str> = script.into();
        let mut live = self.live.lock().map_err(|_| Fault::Unavailable)?;
        // Serial allocation and installation happen under this same lock.
        // All leases have one duration, so the live suffix needs no scan.
        while let Some((&handle, (lease, _))) = live.entries.first_key_value() {
            if lease.live() {
                break;
            }
            options.check()?;
            live.remove(handle);
        }
        if live.entries.len() >= self.slots
            || live.tenants.get(&caller.tenant).copied().unwrap_or(0) >= self.per_tenant
        {
            return Err(Fault::Busy);
        }
        options.check()?;
        let lease = self
            .issuer
            .reserve(Owner {
                caller,
                mutation_id: None,
            })?
            .install();
        let handle = lease.handle;
        live.entries.insert(handle.encoded(), (lease, text));
        *live.tenants.entry(caller.tenant).or_default() += 1;
        Ok(Reply::Handle(handle))
    }

    pub(crate) fn get(&self, caller: Caller, handle: Handle) -> Result<Arc<str>, Fault> {
        let live = self.live.lock().map_err(|_| Fault::Unavailable)?;
        live.check(caller, handle).map(Arc::clone)
    }

    pub(crate) fn release(&self, caller: Caller, handle: Handle) -> Result<Reply, Fault> {
        let mut live = self.live.lock().map_err(|_| Fault::Unavailable)?;
        live.check(caller, handle)?;
        live.remove(handle.encoded());
        Ok(Reply::Done)
    }

    pub(crate) fn clear(&self) -> Result<(), Fault> {
        *self.live.lock().map_err(|_| Fault::Unavailable)? = Registry::default();
        Ok(())
    }
}
