//! Same consumer for the isolated candidate and the released dependency.
#![forbid(unsafe_code)]

#[path = "reads.rs"]
mod reads;
#[path = "../src/store/mod.rs"]
mod store;
#[path = "../../../tests/common/trace.rs"]
mod trace;

use std::cell::Cell;
use std::sync::Arc;

use farwake_ecs::commands::CommandError;
use farwake_ecs::jobs::JobId;
use farwake_ecs::query::{Filter, Plan, Read};
use farwake_ecs::runtime::{Cancel, Limits, Scheduler, StdExecutor};
use farwake_ecs::schedule::{Error as ScheduleError, Params, Phase, Schedule, Status, System};
use farwake_ecs::world::{Bundle, Kind, WorldError};
use farwake_ecs::{Entity, EntityError};
use sparsekv::cache::{
    Cache, CacheError, Canonical, Confirmation, Source, SourceError, ThroughError,
};
use sparsekv::{
    Condition, Deadline, Delete, DeleteOutcome, Error, Expiry, Get, Kv, Lookup, Put, PutOutcome,
    Record, Resource, Revision,
};
use store::Store;

fn fresh(time: &Cell<u64>) -> Store<impl Fn() -> u64 + '_> {
    Store::new(trace::LIMITS, move || time.get()).unwrap()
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

    reads::contract();
}

type Expected<'a> = (&'a [u8], &'a [u8], Revision, Option<u64>);

fn inspect(store: &Store<impl Fn() -> u64>, expected: &[Expected<'_>]) {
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
    store.swap_payloads();
    assert_eq!(read(&mut store, b"a").value, b"1");
    assert_eq!(read(&mut store, b"b").value, b"2");
    inspect(
        &store,
        &[(b"a", b"1", first, None), (b"b", b"2", second, None)],
    );
    let (original, moved) = replace_with_expiry(&mut store, first);
    let expected = [
        (b"a".as_slice(), b"new".as_slice(), moved, Some(11)),
        (b"b", b"2", second, None),
    ];
    inspect(&store, &expected);
    let cursor = store.inspect().0.cursor();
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

fn replace_with_expiry(store: &mut Store<impl Fn() -> u64>, first: Revision) -> (Entity, Revision) {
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
        store,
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
    (original, moved)
}

// The authoritative writer is controlled here. Its cache is always the real store.
#[derive(Default)]
struct Origin {
    puts: usize,
    deletes: usize,
}

impl Source for Origin {
    type Error = &'static str;

    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<Canonical, SourceError<Self::Error>> {
        assert_eq!(key, b"k");
        self.puts += 1;
        match value {
            b"bad" => Err(SourceError::Rejected("refused")),
            b"lost" => Err(SourceError::Unknown("lost ack")),
            b"big" => Ok(Canonical::new(b"large")),
            b"raw" => Ok(Canonical::new(b"norm")),
            _ => panic!("unexpected source request"),
        }
    }

    fn delete(&mut self, key: &[u8]) -> Result<(), SourceError<Self::Error>> {
        assert_eq!(key, b"k");
        self.deletes += 1;
        Ok(())
    }
}

fn cached(cache: &mut Cache<impl Kv>) -> Vec<u8> {
    let Lookup::Found(record) = cache.get(b"k").unwrap() else {
        panic!("unexpected cache miss")
    };
    record.value
}

#[test]
fn storage_cache() {
    let time = Cell::new(0);
    let mut cache = Cache::new(fresh(&time), 2);
    let mut source = Origin::default();
    let key = b"k";
    let write = cache.begin_write(key).unwrap();
    cache
        .confirm(key, &write, Confirmation::Refresh(Canonical::new(b"old")))
        .unwrap();
    let (_, fill) = cache.begin_fill(key).unwrap();
    let aside = cache.begin_write(key).unwrap();
    assert_eq!(cache.get(key), Err(CacheError::Fenced));
    cache.reject(key, &aside).unwrap();
    assert_eq!(
        cache.finish_fill(key, &fill, Canonical::new(b"late")),
        Err(CacheError::Stale)
    );
    assert_eq!(cached(&mut cache), b"old");

    assert_eq!(
        cache.put_through(&mut source, key, b"bad"),
        Err(ThroughError::Rejected("refused"))
    );
    assert_eq!(cached(&mut cache), b"old");
    assert_eq!(
        cache.put_through(&mut source, key, b"lost"),
        Err(ThroughError::Unknown("lost ack"))
    );
    assert_eq!(cache.get(key), Err(CacheError::Fenced));
    let unknown = cache.pending(key).unwrap();
    cache
        .reconcile(key, &unknown, Confirmation::Refresh(Canonical::new(b"new")))
        .unwrap();
    assert_eq!(cached(&mut cache), b"new");
    assert_eq!(source.puts, 2);

    recover_after_publication_failure(cache, source, unknown);
}

fn recover_after_publication_failure(
    mut cache: Cache<impl Kv>,
    mut source: Origin,
    write: sparsekv::cache::Intent,
) {
    let key = b"k";
    let oversized = CacheError::Store(Error::ValueTooLarge {
        actual: 5,
        limit: 4,
    });
    assert_eq!(
        cache.put_through(&mut source, key, b"big"),
        Err(ThroughError::CommittedUncached(oversized))
    );
    assert_eq!(
        cache.reconcile(key, &write, Confirmation::Delete),
        Err(CacheError::Stale)
    );
    assert_eq!(cache.get(key), Err(CacheError::Fenced));
    let repair = cache.pending(key).unwrap();
    cache.reconcile(key, &repair, Confirmation::Put).unwrap();
    assert_eq!(cache.get(key), Ok(Lookup::Missing));
    cache.put_through(&mut source, key, b"raw").unwrap();
    assert_eq!(cached(&mut cache), b"norm");
    cache.delete_through(&mut source, key).unwrap();
    assert_eq!(cache.get(key), Ok(Lookup::Missing));
    assert_eq!((source.puts, source.deletes), (4, 1));
}

fn stages(entity: Entity, pools: store::Pools) -> Schedule {
    let mut schedule = Schedule::new();
    // The failing stage is registered first. It must see the prior publication.
    schedule.register(
        System::new(
            JobId(1),
            Phase::Update,
            Params::new().write(pools.value).write(pools.expiry),
            move |input, out| {
                let bytes = input.get::<Vec<u8>>(entity, pools.value)?;
                if bytes.map(Vec::as_slice) != Some(b"one".as_slice()) {
                    return Err(ScheduleError::Invalid("prior publication missing"));
                }
                out.replace(entity, Bundle::new().with(pools.value, b"two".to_vec()))?;
                // This component was never inserted. The first edit must also be discarded.
                out.replace(
                    entity,
                    Bundle::new().with(pools.expiry, Deadline::from_millis(7)),
                )?;
                Ok(())
            },
        )
        .barrier(1),
    );
    schedule.register(System::new(
        JobId(2),
        Phase::Update,
        Params::new().write(pools.value),
        move |_, out| {
            out.replace(entity, Bundle::new().with(pools.value, b"one".to_vec()))?;
            Ok(())
        },
    ));
    schedule
}

fn run_schedule() -> (JobId, JobId, u64, u64) {
    let time = Cell::new(0);
    let mut store = fresh(&time);
    write(&mut store, Put::new(b"k", b"zero"));
    let (mut world, pools, index) = store.into_parts();
    let entity = index[b"k".as_slice()];
    let mut driver = stages(entity, pools).build(&world).unwrap();
    let mut runtime = Scheduler::new(Limits::default(), StdExecutor::serial()).unwrap();
    let before = world.cursor();
    let tick = world.tick();
    let error = driver
        .tick(&mut world, &mut runtime, &Cancel::default())
        .unwrap_err();
    assert!(
        matches!(error, ScheduleError::Command(CommandError::World(WorldError::Missing(id))) if id == pools.expiry)
    );
    let report = driver.last_report();
    assert_eq!(report.stages.len(), 1);
    let stage = &report.stages[0];
    assert_eq!(stage.phase, Some(Phase::Update));
    assert_eq!(stage.barrier, Some(0));
    assert_eq!(stage.status, Status::Published);
    assert_eq!(stage.ran, [JobId(2)]);
    assert_eq!(report.failed, [JobId(1)]);
    assert_eq!(world.tick(), tick.checked_add(1).unwrap());
    assert_eq!((stage.tick, stage.through), (world.tick(), world.cursor()));
    let changes = world.changes_since(before).unwrap();
    assert_eq!(changes.records.len(), 1);
    let event = &changes.records[0];
    assert_eq!(
        (event.entity, event.pool, event.kind),
        (entity, Some(pools.value), Kind::Written)
    );
    assert_eq!(event.cursor, stage.through);
    assert_eq!(
        world.get::<Vec<u8>>(entity, pools.value).unwrap().unwrap(),
        b"one"
    );
    assert_eq!(world.get::<Deadline>(entity, pools.expiry).unwrap(), None);
    (
        stage.ran[0],
        report.failed[0],
        stage.tick.value(),
        stage.through.sequence(),
    )
}

#[test]
fn storage_schedule() {
    assert_eq!(run_schedule(), run_schedule());
}
