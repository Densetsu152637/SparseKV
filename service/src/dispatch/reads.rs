use super::{
    Caller,
    leases::{Issuer, Lease},
};
use crate::protocol::{Fault, Handle, Reply};
use sparsekv::{
    catalog::Value,
    sql::{PreparedRead, ReadError, ReadOptions},
};
use std::collections::HashMap;

pub(super) struct Reads<R: PreparedRead> {
    pub(super) store: R,
    plans: HashMap<Handle, (Lease, R::Plan)>,
    capacity: usize,
}

impl<R: PreparedRead> Reads<R> {
    pub(super) fn new(store: R, capacity: usize) -> Self {
        Self {
            store,
            capacity,
            plans: HashMap::new(),
        }
    }

    pub(super) fn prepare(
        &mut self,
        caller: Caller,
        script: &str,
        options: ReadOptions<'_>,
        issuer: &Issuer,
    ) -> Result<Reply, Fault> {
        self.reap();
        if self.plans.len() >= self.capacity {
            return Err(Fault::Busy);
        }
        options.check_script(script)?;
        let lease = issuer.issue(caller)?;
        let handle = lease.handle;
        let plan = self.store.prepare(script, options)?;
        self.plans.insert(handle, (lease, plan));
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
        self.reap();
        let (lease, plan) = self.plans.get(&handle).ok_or(Fault::Stale)?;
        lease.check(caller, handle)?;
        options.bind_key(bindings)?;
        let rows = self.store.execute(plan, bindings, options)?;
        options.check()?;
        Ok(Reply::Rows(rows))
    }

    pub(super) fn release(&mut self, caller: Caller, handle: Handle) -> Result<Reply, Fault> {
        self.reap();
        let (lease, _) = self.plans.get(&handle).ok_or(Fault::Stale)?;
        lease.check(caller, handle)?;
        self.retire(handle)?;
        Ok(Reply::Done)
    }

    fn retire(&mut self, handle: Handle) -> Result<(), Fault> {
        let (_, plan) = self.plans.get(&handle).ok_or(Fault::Stale)?;
        let result = self.store.release(plan);
        if matches!(
            result,
            Ok(()) | Err(ReadError::ReleasedPlan | ReadError::StalePlan | ReadError::WrongInstance)
        ) {
            self.plans.remove(&handle);
        }
        result.map_err(Fault::from)
    }

    fn reap(&mut self) {
        self.plans.retain(|_, (lease, plan)| {
            // Retain an expired slot if the backend cannot yet free it. Never
            // issue more plans than the configured number of retained slots.
            lease.live()
                || !matches!(
                    self.store.release(plan),
                    Ok(())
                        | Err(ReadError::ReleasedPlan
                            | ReadError::StalePlan
                            | ReadError::WrongInstance)
                )
        });
    }
}

impl<R: PreparedRead> Drop for Reads<R> {
    fn drop(&mut self) {
        for (_, plan) in self.plans.values() {
            let _ = self.store.release(plan);
        }
    }
}
