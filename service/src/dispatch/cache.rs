//! Mirror at most one caller ticket per pending cache key. Retiring a ticket
//! never proves the source settled. Only definitive outcomes release a fence.
use super::{
    Caller,
    leases::{Issuer, Lease},
};
use crate::protocol::{CacheOp, Fault, Handle, Publication, Reply};
use sparsekv::{
    Kv, Limits, Put,
    cache::{Cache, Canonical, Confirmation, Fill, Intent, SourceError},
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
    InFlight(Caller),
    Unknown(Caller),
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
                *ticket = Ticket::Unknown(lease.caller);
                true
            }
            _ => true,
        });
    }

    pub(super) fn apply(
        &mut self,
        caller: Caller,
        op: CacheOp,
        issuer: &Issuer,
    ) -> Result<Reply, Fault> {
        self.reap();
        match op {
            CacheOp::Get(key) => Ok(Reply::Lookup(self.cache.get(&key)?)),
            CacheOp::BeginFill(key) => self.begin_fill(key, issuer.issue(caller)?),
            CacheOp::FinishFill(key, id, bytes, expiry) => self.fill(
                caller,
                &key,
                id,
                Some(Canonical::new(bytes).with_expiry(expiry)),
            ),
            CacheOp::CancelFill(key, id) => self.fill(caller, &key, id, None),
            CacheOp::BeginWrite(key) => self.begin_write(key, issuer.issue(caller)?),
            CacheOp::Reject(key, id) => self.reject(caller, &key, id),
            CacheOp::Confirm(key, id, value) => self.confirm(caller, &key, id, value),
            CacheOp::Abandon(key, id) => self.abandon(caller, key, id),
            CacheOp::Recover(key) => self.recover(key, issuer.issue(caller)?),
            CacheOp::Reconcile(key, id, value) => self.reconcile(caller, &key, id, value),
            CacheOp::Invalidate(key) => self.invalidate(caller, key),
            CacheOp::PutThrough(..) | CacheOp::DeleteThrough(_) => Err(Fault::Malformed),
        }
    }

    fn begin_fill(&mut self, key: Vec<u8>, lease: Lease) -> Result<Reply, Fault> {
        let (snapshot, fill) = self.cache.begin_fill(&key)?;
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

    fn begin_write(&mut self, key: Vec<u8>, lease: Lease) -> Result<Reply, Fault> {
        let intent = self.cache.begin_write(&key)?;
        let handle = lease.handle;
        self.tickets.insert(key, Ticket::Write(lease, intent));
        Ok(Reply::Handle(handle))
    }

    fn writer(&self, caller: Caller, key: &[u8], id: Handle) -> Result<Intent, Fault> {
        let Some(Ticket::Write(lease, intent)) = self.tickets.get(key) else {
            return Err(Fault::Stale);
        };
        lease.check(caller, id)?;
        Ok(intent.clone())
    }

    fn reject(&mut self, caller: Caller, key: &[u8], id: Handle) -> Result<Reply, Fault> {
        let intent = self.writer(caller, key, id)?;
        self.cache.reject(key, &intent)?;
        self.tickets.remove(key);
        Ok(Reply::Done)
    }

    fn abandon(&mut self, caller: Caller, key: Vec<u8>, id: Handle) -> Result<Reply, Fault> {
        let _ = self.writer(caller, &key, id)?;
        self.tickets.insert(key, Ticket::Unknown(caller));
        Ok(Reply::Done)
    }

    fn confirm(
        &mut self,
        caller: Caller,
        key: &[u8],
        id: Handle,
        value: Publication,
    ) -> Result<Reply, Fault> {
        let intent = self.writer(caller, key, id)?;
        self.publish(caller, key, &intent, value.into())
    }

    fn publish(
        &mut self,
        caller: Caller,
        key: &[u8],
        intent: &Intent,
        value: Confirmation,
    ) -> Result<Reply, Fault> {
        self.tickets.insert(key.to_vec(), Ticket::Unknown(caller));
        self.cache
            .confirm(key, intent, value)
            .map_err(|_| Fault::CommittedUncached)?;
        self.tickets.remove(key);
        Ok(Reply::Done)
    }

    fn recover(&mut self, key: Vec<u8>, lease: Lease) -> Result<Reply, Fault> {
        let owner = match self.tickets.get(&key) {
            Some(Ticket::Write(old, _) | Ticket::Recovery(old, _)) => old.caller,
            Some(Ticket::Unknown(owner)) => *owner,
            Some(Ticket::InFlight(_)) => return Err(Fault::Fenced),
            _ => return Err(Fault::Stale),
        };
        if owner != lease.caller {
            return Err(Fault::Stale);
        }
        let intent = self.cache.pending(&key).ok_or(Fault::Stale)?;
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
        let result = self.cache.reconcile(key, intent, value.into());
        self.tickets.insert(key.to_vec(), Ticket::Unknown(caller));
        result?;
        self.tickets.remove(key);
        Ok(Reply::Done)
    }

    fn invalidate(&mut self, caller: Caller, key: Vec<u8>) -> Result<Reply, Fault> {
        if self.cache.pending(&key).is_some() {
            return Err(Fault::Fenced);
        }
        let outcome = self.cache.invalidate(&key);
        if self.cache.pending(&key).is_some() {
            self.tickets.insert(key, Ticket::Unknown(caller));
        } else if outcome.is_ok() {
            self.tickets.remove(&key);
        }
        outcome?;
        Ok(Reply::Done)
    }

    pub(super) fn start_source(
        &mut self,
        caller: Caller,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<Intent, Fault> {
        self.reap();
        if let Some(value) = value {
            self.limits.validate_put(Put::new(key, value))?;
        }
        let intent = self.cache.begin_write(key)?;
        self.tickets.insert(key.to_vec(), Ticket::InFlight(caller));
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
        let caller = *owner;
        match outcome {
            Ok(value) => self.publish(caller, key, intent, value),
            Err(SourceError::Rejected(_)) => {
                self.cache.reject(key, intent)?;
                self.tickets.remove(key);
                Err(Fault::Rejected)
            }
            Err(SourceError::Unknown(_)) => {
                self.tickets.insert(key.to_vec(), Ticket::Unknown(caller));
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
