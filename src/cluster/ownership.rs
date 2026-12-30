use std::num::NonZeroU64;

use crate::Limits;

use super::{
    Attempt, Fault, Journal, Mutation, MutationId, Node, Owner, Read, ReadReply, Receipt, Request,
    Retention, Route, Router, Target, Tenant,
};

/// A trusted sample on a shared, nondecreasing millisecond timeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Clock {
    /// Distinguishes incompatible time origins.
    pub domain: NonZeroU64,
    /// Absolute logical milliseconds. Equality with a deadline means expired.
    pub millis: u64,
}

impl Clock {
    fn advance(self, sample: Option<Self>) -> Result<Self, Fault> {
        let next = sample.ok_or(Fault::Unavailable)?;
        if next.domain != self.domain || next.millis < self.millis {
            return Err(Fault::Clock);
        }
        Ok(next)
    }
}

/// Context supplied by the trusted adapter *inside* a serialized transaction.
/// Never deserialize this struct from a caller. An unavailable authority has
/// no valid clock sample, even if the process has a local clock.
#[derive(Clone, Copy, Debug)]
pub struct Transaction {
    /// Identity independently established by authentication.
    pub caller: Tenant,
    /// Actual server identity, established independently of the route.
    pub executing: Node,
    /// Fresh authority sample or None when agreement cannot be reached.
    pub clock: Option<Clock>,
    /// Advisory placement and request correlation.
    pub request: Request,
}

/// Unique frozen boundary for a shard. Every successful activation, including
/// a rollback, consumes a fresh epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cutoff {
    /// Immutable routing configuration.
    pub router: Router,
    /// Frozen virtual shard.
    pub shard: u16,
    /// Last serving owner and epoch.
    pub owner: Owner,
    /// Latest agreed time at freeze.
    pub floor: Clock,
}

/// Data-only transfer. The backend image must include full scoped records,
/// revision allocation state, deadlines and source evidence. Never put process
/// handles, fills, intents or prepared plans in this image.
#[derive(Clone)]
pub struct Snapshot<T> {
    /// Original boundary to check against the live authority.
    pub cutoff: Cutoff,
    /// Complete reservation, pending, receipt and issuer metadata.
    pub journal: Journal,
    /// All durable backend state for this shard.
    pub data: T,
}

/// Per-shard transition rules for use within an external authority. No data
/// store, distributed agreement, persistence or background workers are supplied.
///
/// The adapter must serialize every transition with its data access and persist
/// the new state and participant decisions atomically, including ambiguity.
/// Never create a new instance to recover an existing shard.
pub struct Ownership {
    boundary: Cutoff,
    // Advance on trusted observations even if a frozen transfer fails. The
    // cutoff must remain immutable while the same image is retried.
    observed: Clock,
    limits: Limits,
    journal: Journal,
    frozen: bool,
}

impl Ownership {
    /// Bootstrap a previously unused shard. Reject invalid ordinals and
    /// inconsistent key limits before accepting any data.
    pub fn bootstrap(
        boundary: Cutoff,
        limits: Limits,
        retention: Retention,
    ) -> Result<Self, Fault> {
        if boundary.shard >= boundary.router.shards().get()
            || boundary.router != Router::new(boundary.router.shards(), limits.max_key_bytes)
        {
            return Err(Fault::Placement);
        }
        Ok(Self {
            boundary,
            observed: boundary.floor,
            limits,
            journal: Journal::new(retention),
            frozen: false,
        })
    }

    /// Current assignment, suitable for an advisory placement table.
    /// A frozen assignment cannot serve calls.
    pub fn owner(&self) -> Owner {
        self.boundary.owner
    }

    /// Inspect bounded history accounting without accessing user data.
    pub fn journal(&self) -> &Journal {
        &self.journal
    }

    fn observe(&mut self, sample: Option<Clock>) -> Result<Clock, Fault> {
        self.observed = self.observed.advance(sample)?;
        Ok(self.observed)
    }

    fn authorize(&mut self, tx: Transaction, key: &[u8]) -> Result<Clock, Fault> {
        let route = tx.request.route;
        let now = self.observe(tx.clock)?;
        if self.frozen {
            return Err(Fault::Frozen);
        }
        if route.tenant != tx.caller {
            return Err(Fault::Tenant);
        }
        let router = self.boundary.router;
        if route.version != Router::VERSION
            || route.shards != router.shards()
            || route.shard != self.boundary.shard
            || router.shard(tx.caller, key)? != route.shard
        {
            return Err(Fault::Placement);
        }
        if tx.executing != self.owner().node || route.owner != self.owner() {
            return Err(Fault::StaleOwner);
        }
        Ok(now)
    }

    /// Observe exactly the validated tenant and key while still serialized.
    /// No callback runs for a wrong owner, unbounded read or uncertain key.
    pub fn read<'a>(
        &mut self,
        tx: Transaction,
        read: Read<'a>,
        observe: impl FnOnce(Route, Clock, Read<'a>) -> Result<ReadReply, Fault>,
    ) -> Result<ReadReply, Fault> {
        let key = read.key()?;
        let now = self.authorize(tx, key)?;
        self.journal.readable(tx.caller, key)?;
        let reply = observe(tx.request.route, now, read)?;
        if let Read::Typed { options, .. } = read {
            options.check()?;
        }
        Ok(reply)
    }

    /// Allocate a bounded reservation for the authenticated tenant and exact
    /// body. Only this operation advances the issuer. It accepts no proposed ID.
    pub fn issue(&mut self, tx: Transaction, mutation: Mutation<'_>) -> Result<MutationId, Fault> {
        let now = self.authorize(tx, mutation.key())?;
        if let Mutation::Put(_, put) = mutation {
            self.limits.validate_put(put)?;
        }
        self.journal.issue(tx.request.route, now, mutation)
    }

    /// Execute a reservation once, returning the historical receipt for an
    /// identical retry. Changed, unknown or expired attempts never run.
    pub fn apply(
        &mut self,
        tx: Transaction,
        attempt: Attempt<'_>,
        target: Target<'_>,
    ) -> Result<Receipt, Fault> {
        let now = self.authorize(tx, attempt.mutation.key())?;
        self.journal.apply(tx.request.route, now, attempt, target)
    }

    /// Resolve ambiguity only through current authoritative evidence. A stale
    /// owner, duplicate completion or altered attempt cannot clear the fence.
    pub fn recover(
        &mut self,
        tx: Transaction,
        attempt: Attempt<'_>,
        target: Target<'_>,
    ) -> Result<Receipt, Fault> {
        let now = self.authorize(tx, attempt.mutation.key())?;
        self.journal.recover(tx.request.route, now, attempt, target)
    }

    /// Stop serving at a serialized cutoff. Require the actual owner's complete,
    /// reachable data and current authority. Keep this original immutable until
    /// activation. An interrupted copy leaves the shard frozen.
    pub fn freeze<T: Clone>(
        &mut self,
        owner: Owner,
        clock: Option<Clock>,
        original: Option<&T>,
    ) -> Result<Snapshot<T>, Fault> {
        let now = self.observe(clock)?;
        if self.frozen {
            return Err(Fault::Frozen);
        }
        if owner != self.owner() {
            return Err(Fault::StaleOwner);
        }
        let original = original.ok_or(Fault::Unavailable)?;
        self.boundary.floor = now;
        self.frozen = true;
        Ok(Snapshot {
            cutoff: self.boundary,
            journal: self.journal.clone(),
            data: original.clone(),
        })
    }

    /// Compare the received image against the independently retained original.
    /// Installation and publication of the new epoch must be one transaction.
    /// A rejected image or failed install leaves the original frozen for retry.
    /// Retain the trusted observed clock floor even when installation fails.
    pub fn activate<T: Eq>(
        &mut self,
        target: Node,
        clock: Option<Clock>,
        original: Option<&T>,
        received: Option<Snapshot<T>>,
        install: impl FnOnce(T) -> Result<(), Fault>,
    ) -> Result<Owner, Fault> {
        let now = self.observe(clock)?;
        let image = received.ok_or(Fault::Incomplete)?;
        let original = original.ok_or(Fault::Unavailable)?;
        if !self.frozen
            || image.cutoff != self.boundary
            || image.journal != self.journal
            || &image.data != original
        {
            return Err(Fault::Incomplete);
        }
        if target.incarnation <= self.owner().node.incarnation {
            return Err(Fault::StaleOwner);
        }
        let epoch = self.owner().epoch.checked_add(1).ok_or(Fault::Exhausted)?;
        install(image.data)?;
        self.journal = image.journal;
        self.boundary.owner = Owner {
            node: target,
            epoch,
        };
        self.boundary.floor = now;
        self.frozen = false;
        Ok(self.owner())
    }
}
