//! Same consumer for the isolated candidate and the released dependency.
#![forbid(unsafe_code)]

#[path = "../src/store/mod.rs"]
mod store;
#[path = "../../../tests/common/trace.rs"]
mod trace;

use std::cell::Cell;
use std::sync::Arc;

use farwake_ecs::EntityError;
use farwake_ecs::query::{Filter, Plan, Read};
use sparsekv::{
    Condition, Deadline, Delete, DeleteOutcome, Error, Expiry, Get, Kv, Lookup, Put, PutOutcome,
    Record, Resource, Revision,
};
use store::Store;

fn fresh(time: &Cell<u64>) -> Store<impl Fn() -> u64 + '_> {
    Store::new(trace::LIMITS, || time.get()).unwrap()
}

fn write(store: &mut dyn Kv, request: Put<'_>) -> Revision {
    let PutOutcome::Stored(revision) = store.put(request).unwrap() else {
        panic!("unexpected conflict")
    };
    revision
}

fn read(store: &mut dyn Kv, key: &[u8]) -> Record {
    let Lookup::Found(record) = store.get(Get::new(key)).unwrap() else {
        panic!("expected a live record")
    };
    record
}

#[test]
fn storage_contract() {
    let replay = || {
        let time = Cell::new(0);
        let mut store = fresh(&time);
        trace::replay(&mut store, |now| time.set(now));
        let prefix = read(&mut store, b"\0");
        let (world, _, index) = store.inspect();
        assert_eq!(index.len(), 1);
        (world.tick().value(), world.cursor().sequence(), prefix)
    };
    let (tick, cursor, first) = replay();
    let (other_tick, other_cursor, second) = replay();
    assert_eq!((tick, cursor), (other_tick, other_cursor));
    assert_eq!(
        (first.value, first.expires_at),
        (second.value, second.expires_at)
    );
    assert_ne!(first.revision, second.revision);
}

fn inspect(store: &Store<impl Fn() -> u64>, expected: &[(&[u8], &[u8], Revision, Option<u64>)]) {
    let (world, pools, index) = store.inspect();
    assert_eq!(world.kernel().live_entities().count(), expected.len());
    assert_eq!(index.len(), expected.len());
    for &(key, bytes, revision, end) in expected {
        let entity = index[key];
        assert_eq!(world.kernel().validate(entity), Ok(()));
        assert_eq!(
            world
                .get::<Arc<[u8]>>(entity, pools.key)
                .unwrap()
                .map(AsRef::as_ref),
            Some(key)
        );
        assert_eq!(
            world
                .get::<Vec<u8>>(entity, pools.value)
                .unwrap()
                .map(Vec::as_slice),
            Some(bytes)
        );
        assert_eq!(
            world.get::<Revision>(entity, pools.revision).unwrap(),
            Some(&revision)
        );
        assert_eq!(
            world
                .get::<Deadline>(entity, pools.expiry)
                .unwrap()
                .copied(),
            end.map(Deadline::from_millis)
        );
    }
}

#[test]
fn storage_rows() {
    let time = Cell::new(10);
    let mut store = fresh(&time);
    let first = write(&mut store, Put::new(b"a", b"1"));
    let second = write(&mut store, Put::new(b"b", b"2"));
    let (world, pools, index) = store.inspect();
    let original = index[b"a".as_slice()];
    let expiring = Plan::new(
        world,
        (
            Read::<Revision>::new(pools.revision),
            Read::<Deadline>::new(pools.expiry),
        ),
        Filter::new(),
    )
    .unwrap();
    assert_eq!(expiring.view(world).unwrap().count(), 0);
    let before = world.tick();
    let moved = write(
        &mut store,
        Put::new(b"a", b"new")
            .with_condition(Condition::Matches(first))
            .with_expiry(Expiry::TtlMillis(1)),
    );
    let (world, _, _) = store.inspect();
    assert_eq!(world.tick(), before.checked_add(1).unwrap());
    assert_eq!(
        expiring.view(world).unwrap().exactly_one().unwrap(),
        (original, (&moved, &Deadline::from_millis(11)))
    );
    let expected = [
        (b"a".as_slice(), b"new".as_slice(), moved, Some(11)),
        (b"b", b"2", second, None),
    ];
    inspect(&store, &expected);
    let cursor = world.cursor();
    assert_eq!(
        store.put(Put::new(b"c", b"3")),
        Err(Error::Capacity {
            resource: Resource::Entries,
            limit: 2
        })
    );
    assert_eq!(store.inspect().0.cursor(), cursor);
    inspect(&store, &expected);

    time.set(11);
    assert_eq!(store.get(Get::new(b"a")), Ok(Lookup::Missing));
    inspect(&store, &[(b"b", b"2", second, None)]);
    let third = write(&mut store, Put::new(b"c", b"3"));
    let (world, _, index) = store.inspect();
    let reused = index[b"c".as_slice()];
    assert_eq!(reused.slot(), original.slot());
    assert_ne!(reused.generation(), original.generation());
    assert_eq!(world.kernel().validate(original), Err(EntityError::Stale));
    inspect(
        &store,
        &[(b"b", b"2", second, None), (b"c", b"3", third, None)],
    );
    assert_eq!(store.delete(Delete::new(b"b")), Ok(DeleteOutcome::Deleted));
    inspect(&store, &[(b"c", b"3", third, None)]);
}
