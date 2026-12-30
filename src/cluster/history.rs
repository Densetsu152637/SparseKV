use std::collections::HashMap;
use std::num::{NonZeroU16, NonZeroU64};

use crate::{Condition, Deadline, Delete, DeleteOutcome, Expiry, Put, PutOutcome};

use super::{
    Attempt, Capacity, Clock, Effect, EffectError, Fault, Mode, Mutation, MutationId, Receipt,
    Route, Target, Tenant,
};

/// Replay and reservation bounds. The admission window starts at issue.
/// Completed receipts get a fresh window. Pending effects never age out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retention {
    /// Rigidly partition tenant and total slots across the virtual shards.
    pub slots: Capacity,
    /// Duration of each window in the authority's clock domain.
    pub window_ms: NonZeroU64,
}

impl Retention {
    fn share(self, shards: NonZeroU16) -> (usize, usize) {
        let shards = usize::from(shards.get());
        (
            self.slots.per_tenant / shards,
            self.slots.per_shard.min(self.slots.total / shards),
        )
    }
}

#[derive(Clone, PartialEq, Eq)]
enum Body {
    Put(Box<[u8]>, Expiry),
    Delete,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Reserved,
    Pending(Option<Deadline>),
    Complete(Result<Receipt, Fault>),
}

#[derive(Clone, PartialEq, Eq)]
struct Entry {
    tenant: Tenant,
    key: Box<[u8]>,
    mode: Mode,
    condition: Condition,
    body: Body,
    state: State,
    until_ms: u64,
}

impl Entry {
    fn reserve(tenant: Tenant, mutation: Mutation<'_>, until_ms: u64) -> Self {
        let (condition, body) = match mutation {
            Mutation::Put(_, put) => (put.condition, Body::Put(put.value.into(), put.expiry)),
            Mutation::Delete(_, delete) => (delete.condition, Body::Delete),
        };
        Self {
            tenant,
            key: mutation.key().into(),
            mode: mutation.mode(),
            condition,
            body,
            state: State::Reserved,
            until_ms,
        }
    }

    fn mutation(&self) -> Mutation<'_> {
        match &self.body {
            Body::Put(value, expiry) => Mutation::Put(
                self.mode,
                Put::new(&self.key, value)
                    .with_condition(self.condition)
                    .with_expiry(*expiry),
            ),
            Body::Delete => Mutation::Delete(
                self.mode,
                Delete::new(&self.key).with_condition(self.condition),
            ),
        }
    }

    fn expired(&self, now_ms: u64) -> bool {
        !matches!(self.state, State::Pending(_)) && now_ms >= self.until_ms
    }
}

/// Bounded, data-only history transferred at a frozen cutoff. Includes the
/// non-reusable issuer cursor even after the last tenant slot expires.
#[derive(Clone, PartialEq, Eq)]
pub struct Journal {
    sequence: u64,
    entries: HashMap<MutationId, Entry>,
    pending: HashMap<Tenant, HashMap<Box<[u8]>, MutationId>>,
    counts: HashMap<Tenant, usize>,
    retention: Retention,
    next_expiry_ms: u64,
}

impl Journal {
    pub(super) fn new(retention: Retention) -> Self {
        Self {
            sequence: 0,
            entries: HashMap::new(),
            pending: HashMap::new(),
            counts: HashMap::new(),
            retention,
            next_expiry_ms: u64::MAX,
        }
    }

    /// Number of occupied slots, including expired entries awaiting reclamation.
    pub fn occupied(&self) -> usize {
        self.entries.len()
    }

    /// Number of tenant counters. Empty tenant buckets are removed on reclamation.
    pub fn tenants(&self) -> usize {
        self.counts.len()
    }

    pub(super) fn readable(&self, tenant: Tenant, key: &[u8]) -> Result<(), Fault> {
        if self
            .pending
            .get(&tenant)
            .is_some_and(|keys| keys.contains_key(key))
        {
            return Err(Fault::Ambiguous);
        }
        Ok(())
    }

    fn reclaim(&mut self, now_ms: u64) {
        if now_ms < self.next_expiry_ms {
            return;
        }
        self.next_expiry_ms = u64::MAX;
        self.entries.retain(|_, entry| {
            if entry.expired(now_ms) {
                if let Some(count) = self.counts.get_mut(&entry.tenant) {
                    *count -= 1;
                    if *count == 0 {
                        self.counts.remove(&entry.tenant);
                    }
                }
                return false;
            }
            if !matches!(entry.state, State::Pending(_)) {
                self.next_expiry_ms = self.next_expiry_ms.min(entry.until_ms);
            }
            true
        });
    }

    pub(super) fn issue(
        &mut self,
        route: Route,
        now: Clock,
        mutation: Mutation<'_>,
    ) -> Result<MutationId, Fault> {
        self.readable(route.tenant, mutation.key())?;
        self.reclaim(now.millis);
        let (tenant_limit, shard_limit) = self.retention.share(route.shards);
        let count = self.counts.get(&route.tenant).copied().unwrap_or(0);
        if count >= tenant_limit || self.entries.len() >= shard_limit {
            return Err(Fault::Capacity);
        }
        let sequence = self
            .sequence
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .ok_or(Fault::Exhausted)?;
        let until_ms = now
            .millis
            .checked_add(self.retention.window_ms.get())
            .ok_or(Fault::Exhausted)?;
        let id = MutationId::issue(route.shard, sequence);
        self.entries
            .insert(id, Entry::reserve(route.tenant, mutation, until_ms));
        self.counts.insert(route.tenant, count + 1);
        self.next_expiry_ms = self.next_expiry_ms.min(until_ms);
        self.sequence = sequence.get();
        Ok(id)
    }

    fn verify(&self, tenant: Tenant, now: Clock, attempt: Attempt<'_>) -> Result<State, Fault> {
        let entry = self.entries.get(&attempt.id).ok_or(Fault::Unproven)?;
        if entry.expired(now.millis) || entry.tenant != tenant {
            return Err(Fault::Unproven);
        }
        if entry.mutation() != attempt.mutation {
            return Err(Fault::ChangedReplay);
        }
        Ok(entry.state)
    }

    pub(super) fn apply(
        &mut self,
        route: Route,
        now: Clock,
        attempt: Attempt<'_>,
        target: Target<'_>,
    ) -> Result<Receipt, Fault> {
        match self.verify(route.tenant, now, attempt)? {
            State::Complete(result) => return result,
            State::Pending(_) => return Err(Fault::Ambiguous),
            State::Reserved => {}
        }
        self.readable(route.tenant, attempt.mutation.key())?;
        let participant = target.select(attempt.mutation.mode())?;
        let expires_at = match attempt.mutation {
            Mutation::Put(_, put) => put.expiry.resolve(now.millis)?,
            Mutation::Delete(_, _) => None,
        };
        let effect = Effect {
            route,
            attempt,
            now,
            expires_at,
        };
        // From here on, an interrupted or indeterminate commit must fail closed.
        self.entries
            .get_mut(&attempt.id)
            .ok_or(Fault::Unproven)?
            .state = State::Pending(expires_at);
        self.pending
            .entry(route.tenant)
            .or_default()
            .insert(attempt.mutation.key().into(), attempt.id);
        let result = participant.commit(&effect);
        self.finish(effect, result)
    }

    pub(super) fn recover(
        &mut self,
        route: Route,
        now: Clock,
        attempt: Attempt<'_>,
        target: Target<'_>,
    ) -> Result<Receipt, Fault> {
        let State::Pending(expires_at) = self.verify(route.tenant, now, attempt)? else {
            return Err(Fault::StaleCallback);
        };
        let participant = target.select(attempt.mutation.mode())?;
        let effect = Effect {
            route,
            attempt,
            now,
            expires_at,
        };
        let result = participant.recover(&effect);
        self.finish(effect, result)
    }

    fn finish(
        &mut self,
        effect: Effect<'_>,
        result: Result<Receipt, EffectError>,
    ) -> Result<Receipt, Fault> {
        let result = match result {
            Ok(receipt) if matches_effect(&effect, receipt) => Ok(receipt),
            Err(EffectError::Rejected) => Err(Fault::NotCommitted),
            Ok(_) | Err(EffectError::Unknown) => return Err(Fault::Ambiguous),
        };
        let tenant = effect.route.tenant;
        let keys = self.pending.get_mut(&tenant).ok_or(Fault::Ambiguous)?;
        let key = effect.attempt.mutation.key();
        if keys.get(key) != Some(&effect.attempt.id) {
            return Err(Fault::Ambiguous);
        }
        let entry = self
            .entries
            .get_mut(&effect.attempt.id)
            .ok_or(Fault::Ambiguous)?;
        entry.state = State::Complete(result);
        entry.until_ms = effect
            .now
            .millis
            .saturating_add(self.retention.window_ms.get());
        self.next_expiry_ms = self.next_expiry_ms.min(entry.until_ms);
        keys.remove(key);
        if keys.is_empty() {
            self.pending.remove(&tenant);
        } else if keys.capacity() > keys.len().saturating_mul(4) {
            // A single unresolved key must not pin this tenant's peak allocation.
            keys.shrink_to_fit();
        }
        result
    }
}

fn matches_effect(effect: &Effect<'_>, receipt: Receipt) -> bool {
    match (effect.attempt.mutation, receipt) {
        (Mutation::Put(_, put), Receipt::Put(PutOutcome::Stored(revision), deadline)) => {
            deadline == effect.expires_at && put.condition != Condition::Matches(revision)
        }
        (Mutation::Put(_, put), Receipt::Put(PutOutcome::Conflict, None)) => {
            put.condition != Condition::Any
        }
        (Mutation::Delete(_, delete), Receipt::Delete(outcome)) => match outcome {
            DeleteOutcome::Deleted => delete.condition != Condition::Absent,
            DeleteOutcome::Missing => !matches!(delete.condition, Condition::Matches(_)),
            DeleteOutcome::Conflict => delete.condition != Condition::Any,
        },
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU128;

    use super::*;
    use crate::cluster::{FencedParticipant, Node, Owner, Router};

    struct Delayed;

    impl FencedParticipant for Delayed {
        fn commit(&mut self, _: &Effect<'_>) -> Result<Receipt, EffectError> {
            Err(EffectError::Unknown)
        }

        fn recover(&mut self, _: &Effect<'_>) -> Result<Receipt, EffectError> {
            Err(EffectError::Rejected)
        }
    }

    #[test]
    fn a_remaining_effect_keeps_its_fence_without_pinning_peak_capacity() {
        const SLOTS: usize = 128;
        let mut journal = Journal::new(Retention {
            slots: Capacity {
                per_tenant: SLOTS,
                per_shard: SLOTS,
                total: SLOTS,
            },
            window_ms: NonZeroU64::MIN,
        });
        let tenant = Tenant::from_authenticated(NonZeroU128::MIN);
        let owner = Owner {
            node: Node {
                id: NonZeroU64::MIN,
                incarnation: NonZeroU64::MIN,
            },
            epoch: NonZeroU64::MIN,
        };
        let router = Router::new(NonZeroU16::MIN, 8);
        let route = router.route(tenant, b"k", &[owner]).unwrap();
        let now = Clock {
            domain: NonZeroU64::MIN,
            millis: 1,
        };
        let keys: Vec<_> = (0..SLOTS).map(usize::to_be_bytes).collect();
        let mut requests = Vec::new();
        for key in &keys {
            let mutation = Mutation::Delete(Mode::Raw, Delete::new(key));
            let id = journal.issue(route, now, mutation).unwrap();
            let attempt = Attempt { id, mutation };
            assert_eq!(
                journal.apply(route, now, attempt, Target::Store(&mut Delayed)),
                Err(Fault::Ambiguous)
            );
            requests.push(attempt);
        }
        let peak = journal.pending[&tenant].capacity();
        for &attempt in &requests[1..] {
            assert_eq!(
                journal.recover(route, now, attempt, Target::Store(&mut Delayed)),
                Err(Fault::NotCommitted)
            );
        }
        assert!(journal.pending[&tenant].capacity() < peak / 2);
        assert_eq!(journal.readable(tenant, &keys[0]), Err(Fault::Ambiguous));
        assert_eq!(journal.readable(tenant, &keys[1]), Ok(()));
        assert_eq!(
            journal.recover(route, now, requests[0], Target::Store(&mut Delayed)),
            Err(Fault::NotCommitted)
        );
        assert!(journal.pending.is_empty());
    }
}
