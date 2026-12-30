use std::num::NonZeroU64;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use sparsekv::cache::CacheError;
use sparsekv::catalog::Value;
use sparsekv::cluster::*;
use sparsekv::sql::ReadError;
use sparsekv::{Condition, Deadline, Expiry, Get, Lookup, Put, PutOutcome, Record};

use crate::model::{Cluster, KEY, Shard, clock, node, tenant};
use crate::participant::Data;
use crate::projection::options;

fn store(cluster: &Cluster, key: &[u8], value: &[u8]) -> Record {
    let put = Put::new(key, value).with_expiry(Expiry::TtlMillis(20));
    let op = cluster.reserve(tenant(1), Mutation::Put(Mode::WriteThrough, put));
    let receipt = cluster.apply(tenant(1), op).unwrap();
    let Receipt::Put(PutOutcome::Stored(revision), expires_at) = receipt else {
        panic!("expected a successful put")
    };
    Record {
        value: value.to_vec(),
        revision,
        expires_at,
    }
}

#[test]
fn old_request_paused_before_commit_cannot_follow_a_to_b_to_a() {
    let cluster = Cluster::new(1);
    let alice = tenant(1);
    let request = cluster.request(alice, KEY);
    let first = cluster.server(request.route.owner.node);
    let attempt = cluster.reserve(alice, Mutation::Put(Mode::Raw, Put::new(KEY, b"stale")));
    let paused = Barrier::new(2);
    let resume = Barrier::new(2);
    thread::scope(|scope| {
        let old = scope.spawn(|| {
            paused.wait();
            resume.wait();
            first.apply(alice, request, attempt)
        });
        paused.wait();
        cluster.move_to(0, node(2, 2));
        cluster.move_to(0, node(1, 3));
        resume.wait();
        assert_eq!(old.join().unwrap(), Err(Fault::StaleOwner));
    });
    let fresh = cluster.request(alice, KEY);
    assert_eq!(fresh.route.owner.epoch.get(), 3);
    let current = cluster.server(fresh.route.owner.node);
    let mut wrong_epoch = fresh;
    wrong_epoch.route.owner.epoch = request.route.owner.epoch;
    assert_eq!(
        current.apply(alice, wrong_epoch, attempt),
        Err(Fault::StaleOwner)
    );
    assert_eq!(first.apply(alice, fresh, attempt), Err(Fault::StaleOwner));
    assert_eq!(cluster.shard(0).dispatches, 0);
    assert_eq!(
        cluster.raw(alice, KEY),
        Ok(ReadReply::Record(Lookup::Missing))
    );
    assert!(current.apply(alice, fresh, attempt).is_ok());
    assert_eq!(cluster.shard(0).dispatches, 1);
}

#[test]
fn invalid_routes_fail_before_any_data_access_on_every_read_path() {
    let cluster = Cluster::new(2);
    let alice = tenant(1);
    let valid = cluster.request(alice, KEY);
    let server = cluster.server(valid.route.owner.node);
    let op = cluster.reserve(alice, Mutation::Put(Mode::Raw, Put::new(KEY, b"redacted")));
    let cancelled = AtomicBool::new(false);
    let bindings = [Value::Binary(KEY.to_vec())];
    let reads = [
        Read::Raw(Get::new(KEY)),
        Read::Cache(Get::new(KEY)),
        Read::Typed {
            bindings: &bindings,
            options: options(&cancelled),
        },
    ];
    let expect_refusal = |request, fault| {
        for read in reads {
            assert_eq!(server.read(alice, request, read), Err(fault));
        }
        assert_eq!(server.apply(alice, request, op), Err(fault));
        assert_eq!(server.issue(alice, request, op.mutation), Err(fault));
    };
    let mut bad = valid;
    bad.route.tenant = tenant(2);
    expect_refusal(bad, Fault::Tenant);
    bad = valid;
    bad.route.shard ^= 1;
    expect_refusal(bad, Fault::Placement);
    bad = valid;
    bad.route.version += 1;
    expect_refusal(bad, Fault::Placement);
    bad = valid;
    bad.route.owner.node = node(1, 4);
    expect_refusal(bad, Fault::StaleOwner);
    bad = valid;
    bad.route.owner.epoch = NonZeroU64::new(2).unwrap();
    expect_refusal(bad, Fault::StaleOwner);
    cluster.available.store(false, Ordering::Release);
    expect_refusal(valid, Fault::Unavailable);
    cluster.available.store(true, Ordering::Release);
    let state = cluster.shard(valid.route.shard);
    assert_eq!((state.reads, state.dispatches), (0, 0));
    assert_eq!(state.ownership.journal().occupied(), 1);
}

#[test]
fn same_shard_binary_keys_and_tenants_never_alias() {
    let cluster = Cluster::new(1);
    let first = store(&cluster, KEY, b"alpha");
    let second = store(&cluster, b"\0\xff\x80\0", b"beta");
    assert_eq!(
        cluster.raw(tenant(2), KEY),
        Ok(ReadReply::Record(Lookup::Missing))
    );
    assert_eq!(
        cluster.raw(tenant(1), KEY),
        Ok(ReadReply::Record(Lookup::Found(first)))
    );
    assert_eq!(
        cluster.raw(tenant(1), b"\0\xff\x80\0"),
        Ok(ReadReply::Record(Lookup::Found(second)))
    );
}

#[test]
fn concurrent_compare_and_swap_has_one_winner() {
    let cluster = Cluster::new(1);
    let alice = tenant(1);
    let initial = store(&cluster, KEY, b"initial");
    let reserve = |value: &'static [u8]| {
        let put = Put::new(KEY, value).with_condition(Condition::Matches(initial.revision));
        cluster.reserve(alice, Mutation::Put(Mode::Raw, put))
    };
    let left = reserve(b"left");
    let right = reserve(b"right");
    let start = Barrier::new(2);
    let write = |attempt| {
        start.wait();
        cluster.apply(alice, attempt).unwrap()
    };
    let (left_receipt, right_receipt) = thread::scope(|scope| {
        let left_writer = scope.spawn(|| write(left));
        let right_receipt = write(right);
        let left_receipt = left_writer.join().unwrap();
        (left_receipt, right_receipt)
    });
    let (revision, value) = match (left_receipt, right_receipt) {
        (
            Receipt::Put(PutOutcome::Stored(revision), None),
            Receipt::Put(PutOutcome::Conflict, None),
        ) => (revision, b"left".to_vec()),
        (
            Receipt::Put(PutOutcome::Conflict, None),
            Receipt::Put(PutOutcome::Stored(revision), None),
        ) => (revision, b"right".to_vec()),
        _ => panic!("expected one winner"),
    };
    assert_eq!(
        cluster.raw(alice, KEY),
        Ok(ReadReply::Record(Lookup::Found(Record {
            value,
            revision,
            expires_at: None,
        })))
    );
}

#[test]
fn frozen_cutoff_requires_complete_data_history_clock_and_reachable_owner() {
    let cluster = Cluster::new(1);
    let initial = store(&cluster, KEY, b"held");
    let target = node(2, 2);
    let mut state = cluster.shard(0);
    let owner = state.ownership.owner();
    assert!(matches!(
        state
            .ownership
            .freeze::<Data>(owner, Some(clock(103)), None),
        Err(Fault::Unavailable)
    ));
    let image = state.freeze(clock(104));
    drop(state);
    assert_eq!(cluster.raw(tenant(1), KEY), Err(Fault::Clock));
    cluster.at(104);
    assert_eq!(cluster.raw(tenant(1), KEY), Err(Fault::Frozen));

    let mut state = cluster.shard(0);
    assert_eq!(
        state.activate(target, clock(105), None),
        Err(Fault::Incomplete)
    );
    let mut incomplete = image.clone();
    incomplete.data.records.clear();
    assert_eq!(
        state.activate(target, clock(105), Some(incomplete)),
        Err(Fault::Incomplete)
    );
    let mut altered = image.clone();
    altered.journal = Cluster::new(1).shard(0).ownership.journal().clone();
    assert_eq!(
        state.activate(target, clock(105), Some(altered)),
        Err(Fault::Incomplete)
    );
    let other = Clock {
        domain: NonZeroU64::new(2).unwrap(),
        millis: 110,
    };
    assert_eq!(
        state.activate(target, other, Some(image.clone())),
        Err(Fault::Clock)
    );
    assert_eq!(
        state.activate(target, clock(103), Some(image.clone())),
        Err(Fault::Clock)
    );
    assert_eq!(
        state.activate(node(2, 1), clock(110), Some(image.clone())),
        Err(Fault::StaleOwner)
    );
    let Shard {
        ownership, data, ..
    } = &mut *state;
    assert_eq!(
        ownership.activate(target, Some(clock(110)), None, Some(image.clone()), |_| Ok(
            ()
        )),
        Err(Fault::Unavailable)
    );
    assert_eq!(
        ownership.activate(
            target,
            Some(clock(110)),
            Some(data),
            Some(image.clone()),
            |_| Err(Fault::Unavailable)
        ),
        Err(Fault::Unavailable)
    );
    state
        .activate(target, clock(113), Some(image.clone()))
        .unwrap();
    let current = state.freeze(clock(115));
    assert_eq!(
        state.activate(node(1, 3), clock(116), Some(image)),
        Err(Fault::Incomplete)
    );
    state
        .activate(node(1, 3), clock(116), Some(current))
        .unwrap();
    drop(state);
    cluster.at(115);
    assert_eq!(cluster.raw(tenant(1), KEY), Err(Fault::Clock));
    cluster.at(119);
    assert_eq!(initial.expires_at, Some(Deadline::from_millis(120)));
    assert_eq!(
        cluster.raw(tenant(1), KEY),
        Ok(ReadReply::Record(Lookup::Found(initial)))
    );
    cluster.at(120);
    assert_eq!(
        cluster.raw(tenant(1), KEY),
        Ok(ReadReply::Record(Lookup::Missing))
    );
}

#[test]
fn typed_reads_are_single_key_and_reprepare_locally_after_handoff() {
    let cluster = Cluster::new(1);
    let row = store(&cluster, KEY, b"payload");
    let mut state = cluster.shard(0);
    let old_fill = state.local.begin_fill(KEY);
    let old_plan = state.local.id();
    drop(state);
    cluster.move_to(0, node(2, 2));
    let mut state = cluster.shard(0);
    let current_fill = state.local.begin_fill(KEY);
    assert_eq!(state.local.cancel(KEY, &old_fill), Err(CacheError::Stale));
    state.local.cancel(KEY, &current_fill).unwrap();
    assert_eq!(state.local.check(old_plan), Err(ReadError::WrongInstance));
    drop(state);
    let request = cluster.request(tenant(1), KEY);
    let server = cluster.server(request.route.owner.node);
    let cancelled = AtomicBool::new(false);
    let read = |bindings: &[Value]| {
        server.read(
            tenant(1),
            request,
            Read::Typed {
                bindings,
                options: options(&cancelled),
            },
        )
    };
    let key = Value::Binary(KEY.to_vec());
    assert_eq!(read(&[]), Err(Fault::Read(ReadError::InvalidBinding)));
    assert_eq!(
        read(&[key.clone(), key.clone()]),
        Err(Fault::Read(ReadError::InvalidBinding))
    );
    assert_eq!(cluster.shard(0).reads, 0);
    let ReadReply::Rows(result) = read(std::slice::from_ref(&key)).unwrap() else {
        panic!("expected a typed read")
    };
    assert_eq!(
        result.rows(),
        &[vec![
            Value::Binary(row.value),
            Value::Revision(row.revision)
        ]]
    );
    cluster.at(120);
    let ReadReply::Rows(expired) = read(&[key]).unwrap() else {
        panic!("expected a typed miss")
    };
    assert!(expired.rows().is_empty());
}

#[test]
fn no_epoch_wrap_or_reactivation_without_a_verified_frozen_boundary() {
    let boundary = Cutoff {
        router: crate::model::router(1),
        shard: 0,
        owner: Owner {
            node: node(1, 1),
            epoch: NonZeroU64::MAX,
        },
        floor: clock(100),
    };
    let retention = Retention {
        slots: crate::model::capacity(1, 1, 1),
        window_ms: NonZeroU64::MIN,
    };
    let mut state = Ownership::bootstrap(boundary, crate::model::LIMITS, retention).unwrap();
    let data = Data::default();
    let image = state
        .freeze(boundary.owner, Some(clock(100)), Some(&data))
        .unwrap();
    assert_eq!(
        state.activate(
            node(2, 2),
            Some(clock(101)),
            Some(&data),
            Some(image),
            |_| panic!("must not install")
        ),
        Err(Fault::Exhausted)
    );
    assert_eq!(state.owner(), boundary.owner);
}

#[test]
fn cancellation_and_zero_visit_budget_discard_without_observing_rows() {
    let cluster = Cluster::new(1);
    let caller = tenant(1);
    let request = cluster.request(caller, KEY);
    let server = cluster.server(request.route.owner.node);
    let cancelled = AtomicBool::new(false);
    let bindings = [Value::Binary(KEY.to_vec())];
    let mut limits = options(&cancelled);
    limits.limits.max_visits = 0;
    let read = Read::Typed {
        bindings: &bindings,
        options: limits,
    };
    assert_eq!(
        server.read(caller, request, read),
        Err(Fault::Read(ReadError::Limit(
            sparsekv::sql::ReadResource::Visits
        )))
    );
    cancelled.store(true, Ordering::Release);
    assert_eq!(
        server.read(caller, request, read),
        Err(Fault::Read(ReadError::Cancelled))
    );
    assert_eq!(cluster.shard(0).reads, 0);
    assert_eq!(cluster.admission.in_flight(), 0);
}

#[test]
fn deadline_reached_during_copy_is_invisible_at_the_first_destination_read() {
    let cluster = Cluster::new(1);
    let _row = store(&cluster, KEY, b"expired in transit");
    let mut state = cluster.shard(0);
    let image = state.freeze(clock(101));
    state.activate(node(2, 2), clock(120), Some(image)).unwrap();
    drop(state);
    cluster.at(120);
    let req = cluster.request(tenant(1), KEY);
    let owner = cluster.server(req.route.owner.node);
    for read in [Read::Raw(Get::new(KEY)), Read::Cache(Get::new(KEY))] {
        assert_eq!(
            owner.read(tenant(1), req, read),
            Ok(ReadReply::Record(Lookup::Missing))
        );
    }
}

#[test]
fn failed_install_advances_the_clock_without_changing_the_frozen_cutoff() {
    let cluster = Cluster::new(1);
    let row = store(&cluster, KEY, b"expired on failure");
    assert_eq!(row.expires_at, Some(Deadline::from_millis(120)));
    let destination = node(2, 2);
    let mut state = cluster.shard(0);
    let image = state.freeze(clock(110));
    let Shard {
        ownership, data, ..
    } = &mut *state;
    assert_eq!(
        ownership.activate(
            destination,
            Some(clock(120)),
            Some(data),
            Some(image.clone()),
            |_| Err(Fault::Unavailable)
        ),
        Err(Fault::Unavailable)
    );
    assert_eq!(
        state.activate(destination, clock(119), Some(image.clone())),
        Err(Fault::Clock)
    );
    assert_eq!(image.cutoff.floor, clock(110));
    state
        .activate(destination, clock(120), Some(image))
        .unwrap();
    drop(state);
    cluster.at(120);
    assert_eq!(
        cluster.raw(tenant(1), KEY),
        Ok(ReadReply::Record(Lookup::Missing))
    );
}

#[test]
fn large_incarnations_do_not_alias_or_overflow_plan_instances() {
    let cluster = Cluster::new(1);
    let original = cluster.shard(0).local.id();
    cluster.move_to(0, node(2, 1_u64 << 48));
    let middle = cluster.shard(0).local.id();
    cluster.move_to(0, node(1, (1_u64 << 48) + 1));
    let current = cluster.shard(0);
    assert_ne!(middle, original);
    for previous in [original, middle] {
        assert_eq!(current.local.check(previous), Err(ReadError::WrongInstance));
    }
    assert_eq!(current.local.check(current.local.id()), Ok(()));
}
