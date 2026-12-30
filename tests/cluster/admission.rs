use std::num::NonZeroU128;
use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::Duration;

use sparsekv::cluster::*;
use sparsekv::{Get, Lookup, Put};

use crate::model::{Cluster, KEY, capacity, router, tenant};
use crate::participant::Pause;

#[test]
fn in_flight_tenant_shard_and_overall_caps_recover_after_cancellation() {
    let gate = Admission::new(router(3), capacity(1, 2, 3));
    let parked = Barrier::new(2);
    let cancel = Barrier::new(2);
    thread::scope(|scope| {
        let work = scope.spawn(|| {
            let permit = gate.acquire(tenant(1), 0);
            parked.wait();
            cancel.wait();
            // Cancel before dispatch. Dropping the guard must release every slot.
            drop(permit.unwrap());
        });
        parked.wait();
        let tenant_full = gate.acquire(tenant(1), 1).err();
        let other = gate.acquire(tenant(2), 0);
        let shard_full = gate.acquire(tenant(3), 0).err();
        let last = gate.acquire(tenant(3), 1);
        let total_full = gate.acquire(tenant(4), 2).err();
        let used = gate.in_flight();
        cancel.wait();
        work.join().unwrap();
        assert_eq!(
            [tenant_full, shard_full, total_full],
            [Some(Fault::Capacity); 3]
        );
        assert_eq!(used, 3);
        let reused = gate.acquire(tenant(1), 0).unwrap();
        drop((other.unwrap(), last.unwrap(), reused));
    });
    for id in 1..=1024 {
        let _permit = gate.acquire(tenant(id), 1).unwrap();
    }
    assert_eq!(gate.in_flight(), 0);
    assert_eq!(gate.tracked_tenants(), Ok(0));
    assert_eq!(gate.acquire(tenant(1), 3).err(), Some(Fault::Placement));
}

#[test]
fn borrowed_and_detached_work_share_all_counters_and_release_on_drop() {
    let gate = Arc::new(Admission::new(router(3), capacity(1, 1, 2)));
    let permit = gate.clone().acquire_owned(tenant(1), 0).unwrap();
    let (send, recv) = mpsc::channel();
    let worker = thread::spawn(move || {
        let _permit = permit;
        recv.recv_timeout(Duration::from_secs(10)).unwrap();
    });
    assert_eq!(gate.acquire(tenant(1), 1).err(), Some(Fault::Capacity));
    assert_eq!(gate.acquire(tenant(2), 0).err(), Some(Fault::Capacity));
    let second = gate.acquire(tenant(2), 1).unwrap();
    for (id, shard, fault) in [
        (2, 2, Fault::Capacity),
        (3, 1, Fault::Capacity),
        (3, 2, Fault::Capacity),
        (3, 3, Fault::Placement),
    ] {
        assert_eq!(
            gate.clone().acquire_owned(tenant(id), shard).err(),
            Some(fault)
        );
        assert_eq!(gate.in_flight(), 2);
        assert_eq!(gate.tracked_tenants(), Ok(2));
    }
    drop(second);
    send.send(()).unwrap();
    worker.join().unwrap();
    assert_eq!(gate.in_flight(), 0);
    assert_eq!(gate.tracked_tenants(), Ok(0));
    let held = gate.clone().acquire_owned(tenant(3), 2).unwrap();
    let weak = Arc::downgrade(&gate);
    drop(gate);
    assert!(weak.upgrade().is_some());
    drop(held);
    assert!(weak.upgrade().is_none());
}

#[test]
fn metadata_shares_tenant_and_total_limits_without_charging_a_data_shard() {
    let gate = Arc::new(Admission::new(router(1), capacity(1, 1, 2)));
    let metadata = gate.clone().acquire_metadata(tenant(1)).unwrap();
    assert_eq!(gate.acquire(tenant(1), 0).err(), Some(Fault::Capacity));
    let data = gate.acquire(tenant(2), 0).unwrap();
    assert_eq!(
        gate.clone().acquire_metadata(tenant(3)).err(),
        Some(Fault::Capacity)
    );
    drop(metadata);
    let next = gate.clone().acquire_metadata(tenant(3)).unwrap();
    drop((next, data));
    assert_eq!(gate.in_flight(), 0);
    assert_eq!(gate.tracked_tenants(), Ok(0));
}

#[test]
fn cold_shard_commits_before_we_release_the_blocked_hot_participant() {
    let cluster = Cluster::bounded(2, capacity(2, 1, 2), capacity(8, 8, 16));
    let alice = tenant(1);
    let hot = cluster.request(alice, KEY);
    let cold = cluster.request(alice, b"k");
    assert_ne!(hot.route.shard, cold.route.shard);
    let first = cluster.reserve(alice, Mutation::Put(Mode::Raw, Put::new(KEY, b"hot")));
    let second = cluster.reserve(alice, Mutation::Put(Mode::Raw, Put::new(b"k", b"cold")));
    let server = cluster.server(hot.route.owner.node);
    let release = Arc::new(Barrier::new(2));
    let (entered, paused) = mpsc::channel();
    cluster.shard(hot.route.shard).pause = Some(Pause {
        entered,
        release: release.clone(),
    });
    let (done, receive) = mpsc::channel();
    thread::scope(|scope| {
        let blocked = scope.spawn(|| server.apply(alice, hot, first));
        paused.recv_timeout(Duration::from_secs(10)).unwrap();
        let independent = scope.spawn(|| {
            let result = server.apply(alice, cold, second);
            done.send(result).unwrap();
        });
        let cold_result = receive.recv_timeout(Duration::from_secs(10));
        let still_blocked = !blocked.is_finished();
        let serialized = cluster.transaction_active(hot.route.shard);
        let used = cluster.admission.in_flight();
        release.wait();
        assert!(blocked.join().unwrap().is_ok());
        independent.join().unwrap();
        assert!(cold_result.unwrap().is_ok());
        assert!(still_blocked);
        assert!(serialized);
        assert_eq!(used, 1);
    });
    assert_eq!(cluster.admission.in_flight(), 0);
    assert_eq!(cluster.admission.tracked_tenants(), Ok(0));
}

#[test]
fn retained_limits_partition_capacity_and_reclaim_idle_tenants() {
    let cluster = Cluster::bounded(2, capacity(4, 4, 8), capacity(2, 3, 4));
    let operation = Mutation::Put(Mode::Raw, Put::new(KEY, b"v"));
    let original = cluster.reserve(tenant(1), operation);
    let issue = |id, mutation: Mutation<'_>| {
        let req = cluster.request(tenant(id), mutation.key());
        cluster
            .server(req.route.owner.node)
            .issue(tenant(id), req, mutation)
    };
    assert_eq!(issue(1, operation), Err(Fault::Capacity));
    assert!(issue(1, Mutation::Put(Mode::Raw, Put::new(b"k", b"v"))).is_ok());
    assert!(issue(2, operation).is_ok());
    let other = (3..100)
        .find(|&id| cluster.router.shard(tenant(id), KEY) == Ok(0))
        .unwrap();
    assert!(issue(other, operation).is_ok());
    assert_eq!(issue(101, operation), Err(Fault::Capacity));
    for index in 0..2 {
        assert_eq!(cluster.shard(index).ownership.journal().occupied(), 2);
    }

    for id in 102..=150 {
        cluster.at(1100 + 1000 * id as u64);
        let next = issue(id, operation).unwrap();
        assert_ne!(next, original.id);
        for index in 0..2 {
            let state = cluster.shard(index);
            assert!(state.ownership.journal().occupied() <= 2);
            assert!(state.ownership.journal().tenants() <= 2);
        }
    }
    assert_eq!(cluster.apply(tenant(1), original), Err(Fault::Unproven));
    assert_eq!(
        cluster.raw(tenant(1), KEY),
        Ok(ReadReply::Record(Lookup::Missing))
    );
}

#[test]
fn guessed_high_numbers_never_advance_the_issuer_or_starve_other_tenants() {
    let cluster = Cluster::bounded(1, capacity(3, 3, 4), capacity(2, 3, 4));
    let put = Mutation::Put(Mode::Raw, Put::new(KEY, b"value"));
    let first = cluster.reserve(tenant(1), put);
    let guessed = MutationId::decode(NonZeroU128::new(u128::from(u64::MAX)).unwrap()).unwrap();
    let fake = Attempt {
        id: guessed,
        mutation: put,
    };
    assert_eq!(cluster.apply(tenant(2), fake), Err(Fault::Unproven));
    assert_eq!(cluster.apply(tenant(2), first), Err(Fault::Unproven));
    let second = cluster.reserve(tenant(2), put);
    let third = cluster.reserve(tenant(1), put);
    assert_eq!(third.id.encoded().get(), first.id.encoded().get() + 2);
    let req = cluster.request(tenant(3), KEY);
    let server = cluster.server(req.route.owner.node);
    assert_eq!(server.issue(tenant(3), req, put), Err(Fault::Capacity));
    assert!(cluster.apply(tenant(1), third).is_ok());
    assert!(cluster.apply(tenant(2), second).is_ok());
    assert!(cluster.apply(tenant(1), first).is_ok());
    assert_eq!(cluster.shard(0).dispatches, 3);
    assert_eq!(
        server.read(tenant(3), req, Read::Raw(Get::new(KEY))),
        Ok(ReadReply::Record(Lookup::Missing))
    );
}

#[test]
fn short_lived_through_writes_cannot_accumulate_in_cache_or_snapshot() {
    use crate::model::{LIMITS, clock, node};
    use sparsekv::Expiry;
    let iterations = 2 * LIMITS.max_entries + 1;
    let cluster = Cluster::bounded(1, capacity(2, 2, 2), capacity(2, iterations, iterations));
    for index in 0..iterations {
        cluster.at(100 + index as u64);
        let key = index.to_be_bytes();
        let caller = tenant(index as u128 + 1);
        let put = Put::new(&key, b"short").with_expiry(Expiry::TtlMillis(1));
        let attempt = cluster.reserve(caller, Mutation::Put(Mode::WriteThrough, put));
        assert!(cluster.apply(caller, attempt).is_ok());
        assert_eq!(cluster.shard(0).data.retained(), (1, 1));
    }
    let mut state = cluster.shard(0);
    let cutoff = clock(100 + iterations as u64);
    let image = state.freeze(cutoff);
    assert_eq!(image.data.retained(), (0, 0));
    assert_eq!(image.journal.occupied(), iterations);
    state.activate(node(2, 2), cutoff, Some(image)).unwrap();
    assert_eq!(state.data.retained(), (0, 0));
}
