use super::{
    Caller,
    leases::{Issuer, Lease, Owner},
};
use crate::protocol::{Fault, Handle, Reply};
use sparsekv::{
    Kv,
    catalog::Value,
    sql::{PreparedRead, ReadError, ReadOptions},
};
use std::{
    collections::BTreeMap,
    ops::Bound::{Excluded, Unbounded},
};

pub(super) struct Reads<R: PreparedRead> {
    pub(super) store: R,
    // Handles sort by installation. Advance past failed releases so one
    // stuck plan cannot permanently block reclamation of its neighbours.
    plans: BTreeMap<u128, (Lease, R::Plan)>,
    last_attempt: u128,
    capacity: usize,
}

impl<R: PreparedRead + Kv> Reads<R> {
    pub(super) fn new(store: R, capacity: usize) -> Self {
        Self {
            store,
            capacity,
            plans: BTreeMap::new(),
            last_attempt: 0,
        }
    }

    pub(super) fn prepare(
        &mut self,
        caller: Caller,
        script: &str,
        options: ReadOptions<'_>,
        issuer: &Issuer,
    ) -> Result<Reply, Fault> {
        options.check_script(script)?;
        let failure = self.reap(options)?;
        if self.plans.len() >= self.capacity {
            return Err(failure.unwrap_or(Fault::Busy));
        }
        let reservation = issuer.reserve(Owner {
            caller,
            mutation_id: None,
        })?;
        let plan = self.store.prepare(script, options)?;
        let lease = reservation.install();
        let handle = lease.handle;
        self.plans.insert(handle.encoded(), (lease, plan));
        if let Err(error) = options.check() {
            self.retire(handle)?;
            return Err(error.into());
        }
        Ok(Reply::Handle(handle))
    }

    pub(super) fn execute(
        &mut self,
        caller: Caller,
        handle: Handle,
        bindings: &[Value],
        options: ReadOptions<'_>,
    ) -> Result<Reply, Fault> {
        let (lease, plan) = self.plans.get(&handle.encoded()).ok_or(Fault::Stale)?;
        lease.check(caller, handle)?;
        let key = options.bind_key(bindings)?;
        self.store.limits().validate_key(key)?;
        options.check()?;
        let rows = self.store.execute(plan, bindings, options)?;
        options.check()?;
        Ok(Reply::Rows(rows))
    }

    pub(super) fn release(&mut self, caller: Caller, handle: Handle) -> Result<Reply, Fault> {
        let (lease, _) = self.plans.get(&handle.encoded()).ok_or(Fault::Stale)?;
        lease.check(caller, handle)?;
        self.retire(handle)?;
        Ok(Reply::Done)
    }

    fn retire(&mut self, handle: Handle) -> Result<(), Fault> {
        let (_, plan) = self.plans.get(&handle.encoded()).ok_or(Fault::Stale)?;
        let result = self.store.release(plan);
        if matches!(
            result,
            Ok(()) | Err(ReadError::ReleasedPlan | ReadError::StalePlan | ReadError::WrongInstance)
        ) {
            self.plans.remove(&handle.encoded());
        }
        result.map_err(Fault::from)
    }

    fn next_expired(&self) -> Option<Handle> {
        // Identical lease durations mean later plans are live if this one is.
        // Wrap once to the oldest plan without scanning the live suffix.
        self.plans
            .range((Excluded(self.last_attempt), Unbounded))
            .next()
            .filter(|(_, (lease, _))| !lease.live())
            .or_else(|| {
                self.plans
                    .first_key_value()
                    .filter(|(_, (lease, _))| !lease.live())
            })
            .map(|(_, (lease, _))| lease.handle)
    }

    fn reap(&mut self, options: ReadOptions<'_>) -> Result<Option<Fault>, Fault> {
        options.check()?;
        let Some(handle) = self.next_expired() else {
            return Ok(None);
        };
        self.last_attempt = handle.encoded();
        // Try one release per preparation. Failed releases still occupy a
        // slot and surface at capacity or when shutdown retries cleanup.
        let failure = match self.retire(handle) {
            Ok(()) | Err(Fault::Stale) => None,
            Err(error) => Some(error),
        };
        options.check()?;
        Ok(failure)
    }

    pub(super) fn shutdown(&mut self) -> Result<(), Fault> {
        // One attempt per retained slot, bounded by capacity. Keep failed
        // releases visible and let independent slots finish cleanup.
        let mut failure = None;
        self.plans.retain(|_, (_, plan)| {
            let Err(error) = self.store.release(plan) else {
                return false;
            };
            failure.get_or_insert(Fault::from(error));
            !matches!(
                error,
                ReadError::ReleasedPlan | ReadError::StalePlan | ReadError::WrongInstance
            )
        });
        failure.map_or(Ok(()), Err)
    }
}
