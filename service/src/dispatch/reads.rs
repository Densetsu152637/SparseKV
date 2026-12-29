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
use std::collections::BTreeMap;

pub(super) struct Reads<R: PreparedRead> {
    pub(super) store: R,
    // Serialized installations and a fixed lease duration make the lowest
    // remaining sequence the oldest lease. Avoid scanning every live plan.
    plans: BTreeMap<u128, (Lease, R::Plan)>,
    capacity: usize,
}

impl<R: PreparedRead + Kv> Reads<R> {
    pub(super) fn new(store: R, capacity: usize) -> Self {
        Self {
            store,
            capacity,
            plans: BTreeMap::new(),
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
        self.reap(options)?;
        if self.plans.len() >= self.capacity {
            return Err(Fault::Busy);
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

    fn reap(&mut self, options: ReadOptions<'_>) -> Result<(), Fault> {
        // Reclaim at most one slot per preparation. No cancellation can start
        // another release, and live reads never pay for expired neighbours.
        options.check()?;
        if let Some((_, (lease, _))) = self.plans.first_key_value()
            && !lease.live()
        {
            let handle = lease.handle;
            match self.retire(handle) {
                Ok(()) | Err(Fault::Stale) => {}
                Err(error) => return Err(error),
            }
        }
        options.check()?;
        Ok(())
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
