//! Inspection and fault injection restricted to the integration consumer.

use super::*;
use sparsekv::{Condition, Expiry, Resource};
use std::cell::Cell;

impl<C> Store<C> {
    /// Inspect the ECS pools and compare their owners with the key index.
    pub(crate) fn inspect(&self) -> (&World, Pools, &Index) {
        (&self.world, self.pools, &self.index)
    }

    /// Force physical relocation without a logical write or a new key mapping.
    pub(crate) fn swap_payloads(&mut self) {
        let pool = self.pools.value;
        let first = self.world.pool::<Vec<u8>>(pool).unwrap().owner(0).unwrap();
        self.world.swap_rows(pool, 0, 1).unwrap();
        assert_eq!(
            self.world.pool::<Vec<u8>>(pool).unwrap().row_of(first),
            Some(1)
        );
    }

    /// Consume the adapter before a schedule takes exclusive control of the world.
    pub(crate) fn into_parts(self) -> (World, Pools, Index) {
        (self.world, self.pools, self.index)
    }
}

const LIMITS: Limits = Limits {
    max_key_bytes: 1,
    max_value_bytes: 3,
    max_entries: 2,
    max_live_bytes: 5,
};

fn put(store: &mut dyn Kv, request: Put<'_>) -> Revision {
    let PutOutcome::Stored(revision) = store.put(request).unwrap() else {
        panic!("expected a stored revision")
    };
    revision
}

#[test]
fn stale_foreign_and_misdirected_entries_cannot_authorize_a_mutation() {
    let mut store = Store::new(LIMITS, || 0).unwrap();
    let mut other = Store::new(LIMITS, || 0).unwrap();
    let request = Put::new(b"a", b"0");
    let old = put(&mut store, request);
    put(&mut other, request);
    assert_eq!(other.delete(Delete::new(b"a")), Ok(DeleteOutcome::Deleted));
    let foreign = put(&mut other, request);
    assert_ne!(old, foreign);
    let key = b"a".as_slice();
    let retired = store.index[key];
    assert_eq!(store.delete(Delete::new(key)), Ok(DeleteOutcome::Deleted));
    put(&mut store, request);
    put(&mut store, Put::new(b"b", b"1"));
    let current = store.index[key];
    assert_eq!(current.slot(), other.index[key].slot());
    assert_eq!(current.generation(), other.index[key].generation());
    let cursor = store.world.cursor();
    for bad in [retired, other.index[key], store.index[b"b".as_slice()]] {
        store.index.insert(Arc::from(key), bad);
        assert_eq!(store.get(Get::new(key)), Err(Error::Unavailable));
        assert_eq!(store.put(request), Err(Error::Unavailable));
        assert_eq!(store.delete(Delete::new(key)), Err(Error::Unavailable));
        assert_eq!(store.world.cursor(), cursor);
    }
    store.index.insert(Arc::from(key), current);
    assert_eq!(
        store.put(request.with_condition(Condition::Matches(old))),
        Ok(PutOutcome::Conflict)
    );
    assert_eq!(
        store.put(request.with_condition(Condition::Matches(foreign))),
        Ok(PutOutcome::Conflict)
    );
}

#[test]
fn rejected_ecs_batch_preserves_expired_row_index_and_revision_sequence() {
    let now = Cell::new(1);
    let mut store = Store::new(LIMITS, || now.get()).unwrap();
    put(
        &mut store,
        Put::new(b"a", b"abc").with_expiry(Expiry::TtlMillis(1)),
    );
    let cursor = store.world.cursor();
    let entity = store.index[b"a".as_slice()];
    now.set(2);
    // A validation veto runs before publication. No post-commit callbacks are installed.
    store
        .world
        .on_validate(|_, _| Err("reject the batch".into()));
    assert_eq!(store.put(Put::new(b"b", b"xyz")), Err(Error::Unavailable));
    assert_eq!(store.world.cursor(), cursor);
    assert_eq!(store.world.kernel().live_entities().count(), 1);
    assert_eq!(store.index.len(), 1);
    assert_eq!(store.index[b"a".as_slice()], entity);
    assert_eq!(store.sequence, 1);
    assert_eq!(store.usage.bytes, 4);
    assert_eq!(store.usage.entries, 1);
    assert_eq!(
        store.due(Deadline::from_millis(2), entity).unwrap().bytes,
        4
    );
}

#[test]
fn exhaustion_follows_condition_and_capacity_without_spending_a_revision() {
    let mut store = Store::new(LIMITS, || 1).unwrap();
    store.sequence = u64::MAX - 1;
    let request = Put::new(b"a", b"abc");
    let revision = put(&mut store, request);
    let snapshot = store.get(Get::new(b"a")).unwrap();
    let cursor = store.world.cursor();
    assert_eq!(
        store.put(request.with_condition(Condition::Absent)),
        Ok(PutOutcome::Conflict)
    );
    assert_eq!(
        store.put(Put::new(b"b", b"1")),
        Err(Error::Capacity {
            resource: Resource::LiveBytes,
            limit: 5
        })
    );
    assert_eq!(
        store.put(request.with_condition(Condition::Matches(revision))),
        Err(Error::RevisionExhausted)
    );
    assert_eq!(store.world.cursor(), cursor);
    assert_eq!(store.get(Get::new(b"a")).unwrap(), snapshot);
}

#[test]
fn one_clock_sample_and_no_resurrection_on_clock_regression() {
    let samples = Cell::new(0);
    let now = Cell::new(3);
    let mut store = Store::new(LIMITS, || {
        samples.set(samples.get() + 1);
        now.get()
    })
    .unwrap();
    assert_eq!(store.get(Get::new(b"")), Err(Error::EmptyKey));
    assert_eq!(samples.get(), 0);
    put(
        &mut store,
        Put::new(b"a", b"x").with_expiry(Expiry::TtlMillis(1)),
    );
    now.set(4);
    assert_eq!(store.delete(Delete::new(b"b")), Ok(DeleteOutcome::Missing));
    now.set(3);
    assert_eq!(store.get(Get::new(b"a")), Err(Error::Unavailable));
    now.set(4);
    assert_eq!(store.get(Get::new(b"a")), Ok(Lookup::Missing));
    assert_eq!(samples.get(), 4);
}

#[test]
fn expired_bytes_are_free_even_when_cleanup_only_retires_one_row() {
    let now = Cell::new(0);
    let mut store = Store::new(LIMITS, || now.get()).unwrap();
    let deadline = Expiry::TtlMillis(1);
    put(&mut store, Put::new(b"a", b"A").with_expiry(deadline));
    put(&mut store, Put::new(b"b", b"BB").with_expiry(deadline));
    now.set(1);
    let tick = store.world.tick();
    put(&mut store, Put::new(b"c", b"ccc"));
    assert_eq!(store.world.tick(), tick.checked_add(1).unwrap());
    assert_eq!(store.world.kernel().live_entities().count(), 2);
    assert_eq!(store.deadlines[&Deadline::from_millis(1)].len(), 1);
    assert_eq!(store.usage.entries, 1);
    assert_eq!(store.usage.bytes, 4);
    put(&mut store, Put::new(b"d", b""));
    assert!(store.deadlines.is_empty());
    for key in [b"a", b"b"] {
        assert_eq!(store.get(Get::new(key)), Ok(Lookup::Missing));
    }
    assert_eq!(store.usage.bytes, 5);
    assert_eq!(store.usage.entries, 2);
}

#[test]
fn updating_clearing_and_reusing_deadlines_do_not_leave_cleanup_tickets() {
    let now = Cell::new(10);
    let mut store = Store::new(LIMITS, || now.get()).unwrap();
    let request = Put::new(b"a", b"0");
    for ttl in 1..=16 {
        put(&mut store, request.with_expiry(Expiry::TtlMillis(ttl)));
        assert_eq!(store.deadlines.len(), 1);
    }
    put(&mut store, request);
    assert!(store.deadlines.is_empty());
    now.set(26);
    let record = store.get(Get::new(b"a")).unwrap();
    assert!(matches!(
        record,
        Lookup::Found(Record {
            expires_at: None,
            ..
        })
    ));
    put(&mut store, request.with_expiry(Expiry::TtlMillis(1)));
    now.set(27);
    let fresh = put(&mut store, request.with_condition(Condition::Absent));
    assert!(store.deadlines.is_empty());
    assert_eq!(store.usage.bytes, 2);
    assert_eq!(store.usage.entries, 1);
    assert_eq!(
        store.delete(Delete::new(b"a").with_condition(Condition::Matches(fresh))),
        Ok(DeleteOutcome::Deleted)
    );
    assert_eq!(store.usage.bytes, 0);
}
