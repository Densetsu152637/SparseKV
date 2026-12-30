//! Private, owner-thread storage candidate. No observers or external mutations.

mod read;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound::{Excluded, Included};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use farwake_ecs::world::{Bundle, Commit, Edit, World, WorldError};
use farwake_ecs::{Entity, Placement, PoolId};
use sparsekv::catalog::Catalog;
use sparsekv::{
    Deadline, Delete, DeleteOutcome, Error, Get, Kv, Limits, Lookup, Put, PutOutcome, Record,
    Revision,
};

type Key = Arc<[u8]>;
type Index = HashMap<Key, Entity>;

/// Registrations belong to exactly one private world.
#[derive(Clone, Copy)]
pub(crate) struct Pools {
    pub(crate) key: PoolId,
    pub(crate) value: PoolId,
    pub(crate) revision: PoolId,
    pub(crate) expiry: PoolId,
}

impl Pools {
    fn register(world: &mut World) -> Result<Self, WorldError> {
        Ok(Self {
            key: world.register::<Key>(Placement::Movable)?,
            value: world.register::<Vec<u8>>(Placement::Movable)?,
            revision: world.register::<Revision>(Placement::Movable)?,
            expiry: world.register::<Deadline>(Placement::Movable)?,
        })
    }
}

// Transient metadata for one validated row. The payload stays in its ECS pool.
struct Row {
    entity: Entity,
    key: Key,
    bytes: usize,
    revision: Revision,
    expiry: Option<Deadline>,
}

impl Row {
    fn live(&self, now: u64) -> bool {
        self.expiry.is_none_or(|end| !end.has_elapsed(now))
    }
}

#[derive(Clone, Copy)]
struct Usage {
    through: Deadline,
    entries: usize,
    bytes: usize,
}

impl Usage {
    fn exclude(&mut self, row: &Row) -> Result<(), Error> {
        self.entries = self.entries.checked_sub(1).ok_or(Error::Unavailable)?;
        self.bytes = self
            .bytes
            .checked_sub(row.bytes)
            .ok_or(Error::Unavailable)?;
        Ok(())
    }
}

/// One process-local store lifetime, with an injected nondecreasing clock.
pub(crate) struct Store<C> {
    world: World,
    pools: Pools,
    catalog: Catalog,
    #[cfg(test)]
    projected_rows: std::cell::Cell<usize>,
    index: Index,
    deadlines: BTreeMap<Deadline, BTreeSet<Entity>>,
    usage: Usage,
    limits: Limits,
    clock: C,
    observed: u64,
    lifetime: u64,
    sequence: u64,
}

impl<C: Fn() -> u64> Store<C> {
    /// Create an isolated world. Revision lifetimes are unique within this process.
    /// Refuse exhausted identities or unavailable ECS registrations.
    pub(crate) fn new(limits: Limits, clock: C) -> Result<Self, Error> {
        static LIFETIMES: AtomicU64 = AtomicU64::new(0);
        let mut world = World::new().map_err(unavailable)?;
        let pools = Pools::register(&mut world).map_err(unavailable)?;
        let previous = LIFETIMES
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Error::RevisionExhausted)?;
        Ok(Self {
            world,
            pools,
            catalog: Catalog::records(),
            #[cfg(test)]
            projected_rows: std::cell::Cell::new(0),
            index: Index::new(),
            deadlines: BTreeMap::new(),
            usage: Usage {
                through: Deadline::from_millis(0),
                entries: 0,
                bytes: 0,
            },
            limits,
            clock,
            observed: 0,
            lifetime: previous + 1,
            sequence: 0,
        })
    }

    fn now(&mut self) -> Result<u64, Error> {
        let now = (self.clock)();
        if now < self.observed {
            return Err(Error::Unavailable);
        }
        self.observed = now;
        Ok(now)
    }

    fn required<T: 'static>(&self, entity: Entity, pool: PoolId) -> Result<&T, Error> {
        self.world
            .get(entity, pool)
            .map_err(unavailable)?
            .ok_or(Error::Unavailable)
    }

    fn row(&self, entity: Entity) -> Result<Row, Error> {
        self.world
            .kernel()
            .validate(entity)
            .map_err(|_| Error::Unavailable)?;
        let key = self.required::<Key>(entity, self.pools.key)?;
        let expiry = self
            .world
            .get::<Deadline>(entity, self.pools.expiry)
            .map_err(unavailable)?
            .copied();
        if self.index.get(key) != Some(&entity)
            || expiry.is_some_and(|end| {
                !self
                    .deadlines
                    .get(&end)
                    .is_some_and(|set| set.contains(&entity))
            })
        {
            return Err(Error::Unavailable);
        }
        let value = self.required::<Vec<u8>>(entity, self.pools.value)?;
        Ok(Row {
            entity,
            key: Arc::clone(key),
            bytes: key
                .len()
                .checked_add(value.len())
                .ok_or(Error::Unavailable)?,
            revision: *self.required(entity, self.pools.revision)?,
            expiry,
        })
    }

    fn lookup(&self, key: &[u8]) -> Result<Option<Row>, Error> {
        let Some(&entity) = self.index.get(key) else {
            return Ok(None);
        };
        let row = self.row(entity)?;
        if row.key.as_ref() != key {
            return Err(Error::Unavailable);
        }
        Ok(Some(row))
    }

    fn due(&self, end: Deadline, entity: Entity) -> Result<Row, Error> {
        let row = self.row(entity)?;
        if row.expiry != Some(end) {
            return Err(Error::Unavailable);
        }
        Ok(row)
    }

    // Release every elapsed charge, even when physical reclamation trails the clock.
    // Each successful put advances the lower bound past the deadlines it visited.
    fn projected(&self, now: u64, live: Option<&Row>, request: Put<'_>) -> Result<Usage, Error> {
        let mut next = self.usage;
        let through = Deadline::from_millis(now);
        for (&end, entities) in self
            .deadlines
            .range((Excluded(next.through), Included(through)))
        {
            for &entity in entities {
                next.exclude(&self.due(end, entity)?)?;
            }
        }
        if let Some(row) = live {
            next.exclude(row)?;
        }
        self.limits
            .check_capacity(next.entries, next.bytes, request)?;
        // check_capacity verified both additions and the inclusive bounds.
        next.entries += 1;
        next.bytes += request.key.len() + request.value.len();
        next.through = through;
        Ok(next)
    }

    fn oldest_due(&self, now: u64) -> Result<Option<Row>, Error> {
        let Some((&end, entities)) = self.deadlines.first_key_value() else {
            return Ok(None);
        };
        if !end.has_elapsed(now) {
            return Ok(None);
        }
        let &entity = entities.first().ok_or(Error::Unavailable)?;
        self.due(end, entity).map(Some)
    }

    fn unqueue(&mut self, row: &Row) {
        if let Some(end) = row.expiry {
            // row() checked membership before the only commit.
            let set = self.deadlines.get_mut(&end).expect("validated deadline");
            set.remove(&row.entity);
            if set.is_empty() {
                self.deadlines.remove(&end);
            }
        }
    }

    fn forget(&mut self, row: &Row) {
        self.unqueue(row);
        self.index.remove(&row.key);
    }

    fn remove(&mut self, row: Row) -> Result<(), Error> {
        let mut usage = self.usage;
        if row.live(usage.through.as_millis()) {
            usage.exclude(&row)?;
        }
        self.world
            .commit([Edit::Despawn(row.entity.into())])
            .map_err(unavailable)?;
        self.forget(&row);
        self.usage = usage;
        Ok(())
    }

    fn publish(
        &mut self,
        old: Option<Row>,
        request: Put<'_>,
        expiry: Option<Deadline>,
        usage: Usage,
    ) -> Result<Revision, Error> {
        let sequence = self
            .sequence
            .checked_add(1)
            .ok_or(Error::RevisionExhausted)?;
        let revision = Revision::new(self.lifetime, sequence).ok_or(Error::RevisionExhausted)?;
        let data = Bundle::new()
            .with(self.pools.value, request.value.to_vec())
            .with(self.pools.revision, revision);

        let entity = if let Some(row) = old {
            let target = row.entity.into();
            let change = match expiry {
                Some(end) => Edit::Upsert(target, Bundle::new().with(self.pools.expiry, end)),
                None => Edit::Remove(target, vec![self.pools.expiry]),
            };
            self.world
                .commit([Edit::Replace(target, data), change])
                .map_err(unavailable)?;
            self.unqueue(&row);
            row.entity
        } else {
            self.insert(request.key, data, expiry)?
        };
        if let Some(end) = expiry {
            self.deadlines.entry(end).or_default().insert(entity);
        }
        self.usage = usage;
        self.sequence = sequence;
        Ok(revision)
    }

    fn insert(
        &mut self,
        key: &[u8],
        data: Bundle,
        expiry: Option<Deadline>,
    ) -> Result<Entity, Error> {
        let retired = self.oldest_due(self.observed)?;
        self.index.try_reserve(1).map_err(|_| Error::Unavailable)?;
        let key = Key::from(key);
        let mut bundle = data.with(self.pools.key, Arc::clone(&key));
        if let Some(end) = expiry {
            bundle = bundle.with(self.pools.expiry, end);
        }
        // A new key pays down at most one expired row in the same publication.
        let cleanup = retired.as_ref().map(|row| Edit::Despawn(row.entity.into()));
        let Commit { spawned, .. } = self
            .world
            .commit(cleanup.into_iter().chain([Edit::Spawn(bundle)]))
            .map_err(unavailable)?;
        let entity = spawned[0]; // Exactly one spawn in the accepted edit list.
        if let Some(row) = retired {
            self.forget(&row);
        }
        self.index.insert(key, entity);
        Ok(entity)
    }
}

#[cfg(test)]
mod tests;

impl<C: Fn() -> u64> Kv for Store<C> {
    fn limits(&self) -> Limits {
        self.limits
    }

    fn get(&mut self, request: Get<'_>) -> Result<Lookup, Error> {
        self.limits.validate_key(request.key)?;
        let now = self.now()?;
        let Some(row) = self.lookup(request.key)? else {
            return Ok(Lookup::Missing);
        };
        if !row.live(now) {
            self.remove(row)?;
            return Ok(Lookup::Missing);
        }
        Ok(Lookup::Found(Record {
            value: self
                .required::<Vec<u8>>(row.entity, self.pools.value)?
                .clone(),
            revision: row.revision,
            expires_at: row.expiry,
        }))
    }

    fn put(&mut self, request: Put<'_>) -> Result<PutOutcome, Error> {
        self.limits.validate_put(request)?;
        let now = self.now()?;
        let expiry = request.expiry.resolve(now)?;
        let old = self.lookup(request.key)?;
        let live = old.as_ref().filter(|row| row.live(now));
        if !request.condition.allows(live.map(|row| row.revision)) {
            return Ok(PutOutcome::Conflict);
        }
        let usage = self.projected(now, live, request)?;
        self.publish(old, request, expiry, usage)
            .map(PutOutcome::Stored)
    }

    fn delete(&mut self, request: Delete<'_>) -> Result<DeleteOutcome, Error> {
        self.limits.validate_key(request.key)?;
        let now = self.now()?;
        let old = self.lookup(request.key)?;
        let live = old.as_ref().filter(|row| row.live(now));
        if !request.condition.allows(live.map(|row| row.revision)) {
            return Ok(DeleteOutcome::Conflict);
        }
        let outcome = if live.is_some() {
            DeleteOutcome::Deleted
        } else {
            DeleteOutcome::Missing
        };
        if let Some(row) = old {
            self.remove(row)?;
        }
        Ok(outcome)
    }
}

fn unavailable(error: WorldError) -> Error {
    // Never turn a post-publication failure into a retryable rejection.
    if matches!(error, WorldError::Observer { .. }) {
        unreachable!("private storage world has no observers");
    }
    Error::Unavailable
}
