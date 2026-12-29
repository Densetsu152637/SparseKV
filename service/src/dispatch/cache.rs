//! Mirror at most one caller ticket per pending cache key. Retiring a ticket
//! never proves the source settled. Only definitive outcomes release a fence.
use super::{
    Caller,
    leases::{Issuer, Lease, Owner, Reservation},
};
use crate::protocol::{CacheOp, Fault, Handle, Publication, Reply};
use sparsekv::{
    Kv, Limits, Put,
    cache::{Cache, Canonical, Confirmation, Fill, Intent, SourceError},
    sql::ReadOptions,
};
use std::collections::HashMap;

pub(super) struct Cached<C> {
    cache: Cache<C>,
    limits: Limits,
    tickets: HashMap<Vec<u8>, Ticket>,
}

enum Ticket {
    Fill(Lease, Fill),
    Write(Lease, Intent),
    InFlight(Owner),
    Unknown(Owner),
    Recovery(Lease, Intent),
}

impl<C: Kv> Cached<C> {
    pub(super) fn new(store: C, slots: usize) -> Self {
        Self {
            limits: store.limits(),
            cache: Cache::new(store, slots),
            tickets: HashMap::new(),
        }
    }

    fn reap(&mut self) {
        self.tickets.retain(|_, ticket| match ticket {
            Ticket::Fill(lease, _) => lease.live(),
            Ticket::Write(lease, _) | Ticket::Recovery(lease, _) if !lease.live() => {
                *ticket = Ticket::Unknown(lease.owner);
                true
            }
            _ => true,
        });
    }

    pub(super) fn apply(
        &mut self,
        owner: Owner,
        op: CacheOp,
        issuer: &Issuer,
        controls: ReadOptions<'_>,
    ) -> Result<Reply, Fault> {
        self.reap();
        controls.check()?;
        let caller = owner.caller;
        match op {
            CacheOp::Get(key) => Ok(Reply::Lookup(self.cache.get(&key)?)),
            CacheOp::BeginFill(key) => self.begin_fill(key, issuer.reserve(owner)?, controls),
            CacheOp::FinishFill(key, id, bytes, expiry) => self.fill(
                caller,
                &key,
                id,
                Some(Canonical::new(bytes).with_expiry(expiry)),
            ),
            CacheOp::CancelFill(key, id) => self.fill(caller, &key, id, None),
            CacheOp::BeginWrite(key) => self.begin_write(key, issuer.reserve(owner)?, controls),
            CacheOp::Reject(key, id) => self.reject(caller, &key, id),
            CacheOp::Confirm(key, id, value) => self.confirm(caller, &key, id, value),
            CacheOp::Abandon(key, id) => self.abandon(caller, key, id),
            CacheOp::Recover(key) => self.recover(key, issuer.reserve(owner)?),
            CacheOp::Reconcile(key, id, value) => self.reconcile(caller, &key, id, value),
            CacheOp::Invalidate(key) => self.invalidate(owner, key),
            CacheOp::PutThrough(..) | CacheOp::DeleteThrough(_) => Err(Fault::Malformed),
            CacheOp::FencedPut(..) | CacheOp::FencedDelete(..) => Err(Fault::Unsupported),
        }
    }

    fn begin_fill(
        &mut self,
        key: Vec<u8>,
        reservation: Reservation,
        controls: ReadOptions<'_>,
    ) -> Result<Reply, Fault> {
        let (snapshot, fill) = self.cache.begin_fill(&key)?;
        if let Err(error) = controls.check() {
            self.cache.cancel_fill(&key, &fill)?;
            self.tickets.remove(&key);
            return Err(error.into());
        }
        let lease = reservation.install();
        let handle = lease.handle;
        self.tickets.insert(key, Ticket::Fill(lease, fill));
        Ok(Reply::Fill(handle, snapshot))
    }

    fn fill(
        &mut self,
        caller: Caller,
        key: &[u8],
        id: Handle,
        value: Option<Canonical>,
    ) -> Result<Reply, Fault> {
        let Some(Ticket::Fill(lease, fill)) = self.tickets.get(key) else {
            return Err(Fault::Stale);
        };
        lease.check(caller, id)?;
        let result = match value {
            Some(value) => self.cache.finish_fill(key, fill, value),
            None => self.cache.cancel_fill(key, fill),
        };
        self.tickets.remove(key);
        result?;
        Ok(Reply::Done)
    }

    fn begin_write(
        &mut self,
        key: Vec<u8>,
        reservation: Reservation,
        controls: ReadOptions<'_>,
    ) -> Result<Reply, Fault> {
        let intent = self.cache.begin_write(&key)?;
        if let Err(error) = controls.check() {
            // The caller never received this generation and cannot have
            // dispatched its external write. Clear only this unused fence.
            self.cache.reject(&key, &intent)?;
            self.tickets.remove(&key);
            return Err(error.into());
        }
        let lease = reservation.install();
        let handle = lease.handle;
        self.tickets.insert(key, Ticket::Write(lease, intent));
        Ok(Reply::Handle(handle))
    }

    fn writer(&self, caller: Caller, key: &[u8], id: Handle) -> Result<(Owner, Intent), Fault> {
        let Some(Ticket::Write(lease, intent)) = self.tickets.get(key) else {
            return Err(Fault::Stale);
        };
        lease.check(caller, id)?;
        Ok((lease.owner, intent.clone()))
    }

    fn reject(&mut self, caller: Caller, key: &[u8], id: Handle) -> Result<Reply, Fault> {
        let (_, intent) = self.writer(caller, key, id)?;
        self.cache.reject(key, &intent)?;
        self.tickets.remove(key);
        Ok(Reply::Done)
    }

    fn abandon(&mut self, caller: Caller, key: Vec<u8>, id: Handle) -> Result<Reply, Fault> {
        let (owner, _) = self.writer(caller, &key, id)?;
        self.tickets.insert(key, Ticket::Unknown(owner));
        Ok(Reply::Done)
    }

    fn confirm(
        &mut self,
        caller: Caller,
        key: &[u8],
        id: Handle,
        value: Publication,
    ) -> Result<Reply, Fault> {
        let (owner, intent) = self.writer(caller, key, id)?;
        self.publish(owner, key, &intent, value.into())
    }

    fn publish(
        &mut self,
        owner: Owner,
        key: &[u8],
        intent: &Intent,
        value: Confirmation,
    ) -> Result<Reply, Fault> {
        self.tickets.insert(key.to_vec(), Ticket::Unknown(owner));
        self.cache
            .confirm(key, intent, value)
            .map_err(|_| Fault::CommittedUncached)?;
        self.tickets.remove(key);
        Ok(Reply::Done)
    }

    fn recover(&mut self, key: Vec<u8>, reservation: Reservation) -> Result<Reply, Fault> {
        let owner = match self.tickets.get(&key) {
            // A delayed recovery for A cannot supersede a live writer B.
            Some(Ticket::Write(..) | Ticket::InFlight(_)) => return Err(Fault::Fenced),
            Some(Ticket::Recovery(old, _)) => old.owner,
            Some(Ticket::Unknown(owner)) => *owner,
            _ => return Err(Fault::Stale),
        };
        if owner != reservation.owner {
            return Err(Fault::Stale);
        }
        let intent = self.cache.pending(&key).ok_or(Fault::Stale)?;
        let lease = reservation.install();
        let handle = lease.handle;
        self.tickets.insert(key, Ticket::Recovery(lease, intent));
        Ok(Reply::Handle(handle))
    }

    fn reconcile(
        &mut self,
        caller: Caller,
        key: &[u8],
        id: Handle,
        value: Publication,
    ) -> Result<Reply, Fault> {
        let Some(Ticket::Recovery(lease, intent)) = self.tickets.get(key) else {
            return Err(Fault::Stale);
        };
        lease.check(caller, id)?;
        let owner = lease.owner;
        let result = self.cache.reconcile(key, intent, value.into());
        self.tickets.insert(key.to_vec(), Ticket::Unknown(owner));
        result?;
        self.tickets.remove(key);
        Ok(Reply::Done)
    }

    fn invalidate(&mut self, owner: Owner, key: Vec<u8>) -> Result<Reply, Fault> {
        if self.cache.pending(&key).is_some() {
            return Err(Fault::Fenced);
        }
        let outcome = self.cache.invalidate(&key);
        if self.cache.pending(&key).is_some() {
            self.tickets.insert(key, Ticket::Unknown(owner));
        } else if outcome.is_ok() {
            self.tickets.remove(&key);
        }
        outcome?;
        Ok(Reply::Done)
    }

    pub(super) fn start_source(
        &mut self,
        owner: Owner,
        key: &[u8],
        value: Option<&[u8]>,
        controls: ReadOptions<'_>,
    ) -> Result<Intent, Fault> {
        self.reap();
        if let Some(value) = value {
            self.limits.validate_put(Put::new(key, value))?;
        }
        let intent = self.cache.begin_write(key)?;
        // Admission can call into the store. A cancellation during that call
        // is still definite non-dispatch. Retire the superseded fill as well.
        self.tickets.insert(key.to_vec(), Ticket::InFlight(owner));
        if let Err(error) = controls.check() {
            self.cache.reject(key, &intent)?;
            self.tickets.remove(key);
            return Err(error.into());
        }
        Ok(intent)
    }

    pub(super) fn interrupted(&mut self, key: &[u8]) {
        if let Some(ticket) = self.tickets.get_mut(key)
            && let Ticket::InFlight(owner) = ticket
        {
            *ticket = Ticket::Unknown(*owner);
        }
    }

    pub(super) fn settle_source<E>(
        &mut self,
        key: &[u8],
        intent: &Intent,
        outcome: Result<Confirmation, SourceError<E>>,
    ) -> Result<Reply, Fault> {
        let Some(Ticket::InFlight(owner)) = self.tickets.get(key) else {
            return Err(Fault::Unknown);
        };
        let owner = *owner;
        match outcome {
            Ok(value) => self.publish(owner, key, intent, value),
            Err(SourceError::Rejected(_)) => {
                self.cache.reject(key, intent)?;
                self.tickets.remove(key);
                Err(Fault::Rejected)
            }
            Err(SourceError::Unknown(_)) => {
                self.tickets.insert(key.to_vec(), Ticket::Unknown(owner));
                Err(Fault::Unknown)
            }
        }
    }
}

impl From<Publication> for Confirmation {
    fn from(value: Publication) -> Self {
        match value {
            Publication::Put => Self::Put,
            Publication::Delete => Self::Delete,
            Publication::Refresh(bytes, expiry) => {
                Self::Refresh(Canonical::new(bytes).with_expiry(expiry))
            }
        }
    }
}
