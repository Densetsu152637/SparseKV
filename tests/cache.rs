//! Exercise the coordinator as a downstream user with two independent stores.

#[path = "cache/fixtures.rs"]
mod fixtures;

use std::panic::{AssertUnwindSafe, catch_unwind};

use fixtures::{Call, Controls, Origin, Reply, Store};
use sparsekv::cache::{Cache, CacheError, Canonical, Confirmation, ThroughError};
use sparsekv::{Deadline, Error, Expiry, Lookup, Record, Resource};

const KEY: &[u8] = b"\0\xff";
const OTHER: &[u8] = b"other";

fn seed(cache: &mut Cache<Store<'_>>, key: &[u8], value: &[u8]) {
    let (_, fill) = cache.begin_fill(key).unwrap();
    cache
        .finish_fill(key, &fill, Canonical::new(value))
        .unwrap();
}

fn hit(cache: &mut Cache<Store<'_>>, key: &[u8]) -> Record {
    let Lookup::Found(record) = cache.get(key).unwrap() else {
        panic!("expected a live record");
    };
    record
}

fn mutations() -> [Call; 2] {
    [
        Call::Put(KEY.to_vec(), b"new".to_vec()),
        Call::Delete(KEY.to_vec()),
    ]
}

fn dispatch(
    cache: &mut Cache<Store<'_>>,
    source: &mut Origin,
    call: &Call,
) -> Result<(), ThroughError<&'static str>> {
    match call {
        Call::Put(key, value) => cache.put_through(source, key, value),
        Call::Delete(key) => cache.delete_through(source, key),
    }
}

fn assert_repaired(cache: &mut Cache<Store<'_>>, call: &Call) {
    match call {
        Call::Put(..) => assert_eq!(hit(cache, KEY).value, b"NEW"),
        Call::Delete(_) => assert_eq!(cache.get(KEY), Ok(Lookup::Missing)),
    }
    assert_eq!(cache.pending(KEY), None);
}

#[test]
fn write_aside_invalidates_by_default_and_refreshes_only_from_confirmation() {
    let controls = Controls::default();
    let mut cache = controls.cache(1, 1);
    let mut origin = Origin::default();
    seed(&mut cache, KEY, b"old");

    let first = cache.begin_write(KEY).unwrap();
    assert_eq!(cache.get(KEY), Err(CacheError::Fenced));
    origin.external_put(KEY, b"mixed");
    assert_eq!(cache.get(KEY), Err(CacheError::Fenced));
    cache.confirm(KEY, &first, Confirmation::Put).unwrap();
    assert_eq!(cache.get(KEY), Ok(Lookup::Missing));

    let second = cache.begin_write(KEY).unwrap();
    origin.external_put(KEY, b"Canon\0\xff");
    cache.confirm(KEY, &second, origin.settled(KEY)).unwrap();
    assert_eq!(hit(&mut cache, KEY).value, b"CANON\0\xff");

    let third = cache.begin_write(KEY).unwrap();
    origin.external_delete(KEY);
    cache.confirm(KEY, &third, Confirmation::Delete).unwrap();
    assert_eq!(cache.get(KEY), Ok(Lookup::Missing));
    assert!(origin.calls.is_empty());
}

#[test]
fn write_through_calls_once_and_publishes_the_source_reply() {
    let controls = Controls::default();
    let mut cache = controls.cache(1, 1);
    let mut origin = Origin::default();
    let calls = mutations();
    for call in &calls {
        dispatch(&mut cache, &mut origin, call).unwrap();
        assert_repaired(&mut cache, call);
    }
    assert_eq!(origin.calls, calls);
}

#[test]
fn definite_rejection_releases_the_fence_and_preserves_the_snapshot() {
    for call in mutations() {
        let controls = Controls::default();
        let mut cache = controls.cache(1, 1);
        let mut origin = Origin::responding(Reply::Refused);
        origin.external_put(KEY, b"old");
        seed(&mut cache, KEY, b"OLD");
        let before = cache.get(KEY).unwrap();

        assert_eq!(
            dispatch(&mut cache, &mut origin, &call),
            Err(ThroughError::Rejected("denied"))
        );
        assert_eq!(cache.get(KEY), Ok(before));
        assert_eq!(cache.pending(KEY), None);
        assert_eq!(origin.calls, [call]);
    }
}

#[test]
fn lost_source_reply_fences_only_one_key_and_reconciliation_never_replays_it() {
    for call in mutations() {
        let controls = Controls::default();
        let mut cache = controls.cache(2, 1);
        let mut origin = Origin::responding(Reply::Lost);
        origin.external_put(KEY, b"old");
        seed(&mut cache, KEY, b"OLD");

        assert_eq!(
            dispatch(&mut cache, &mut origin, &call),
            Err(ThroughError::Unknown("lost reply"))
        );
        assert_eq!(cache.get(KEY), Err(CacheError::Fenced));
        assert_eq!(cache.begin_fill(KEY).unwrap_err(), CacheError::Fenced);
        assert_eq!(cache.invalidate(KEY), Err(CacheError::Fenced));
        assert_eq!(
            dispatch(&mut cache, &mut origin, &call),
            Err(ThroughError::Before(CacheError::Fenced))
        );
        seed(&mut cache, OTHER, b"");
        assert!(hit(&mut cache, OTHER).value.is_empty());

        let pending = cache.pending(KEY).unwrap();
        assert_eq!(cache.reject(KEY, &pending), Err(CacheError::Stale));
        assert_eq!(
            cache.confirm(KEY, &pending, Confirmation::Put),
            Err(CacheError::Stale)
        );
        cache.reconcile(KEY, &pending, origin.settled(KEY)).unwrap();
        assert_repaired(&mut cache, &call);
        assert_eq!(origin.calls, [call]);
    }
}

#[test]
fn committed_source_and_failed_cache_require_repair_even_after_a_failed_repair() {
    for call in mutations() {
        let controls = Controls::default();
        let mut cache = controls.cache(1, 1);
        let mut origin = Origin::default();
        origin.external_put(KEY, b"old");
        seed(&mut cache, KEY, b"OLD");
        controls.offline.set(true);
        let unavailable = CacheError::Store(Error::Unavailable);
        assert_eq!(
            dispatch(&mut cache, &mut origin, &call),
            Err(ThroughError::CommittedUncached(unavailable))
        );

        let first = cache.pending(KEY).unwrap();
        assert_eq!(
            cache.reconcile(KEY, &first, origin.settled(KEY)),
            Err(unavailable)
        );
        controls.offline.set(false);
        assert_eq!(cache.get(KEY), Err(CacheError::Fenced));
        assert_eq!(
            cache.reconcile(KEY, &first, Confirmation::Delete),
            Err(CacheError::Stale)
        );
        let retry = cache.pending(KEY).unwrap();
        cache.reconcile(KEY, &retry, origin.settled(KEY)).unwrap();
        assert_repaired(&mut cache, &call);
        assert_eq!(origin.calls, [call]);
    }
}

#[test]
fn interruption_during_source_dispatch_keeps_the_key_unavailable() {
    let controls = Controls::default();
    let mut cache = controls.cache(1, 1);
    let mut origin = Origin::responding(Reply::Interrupted);
    seed(&mut cache, KEY, b"old");

    let interrupted = catch_unwind(AssertUnwindSafe(|| {
        cache.put_through(&mut origin, KEY, b"new")
    }));
    assert!(interrupted.is_err());
    assert_eq!(cache.get(KEY), Err(CacheError::Fenced));
    let pending = cache.pending(KEY).unwrap();
    cache.reconcile(KEY, &pending, origin.settled(KEY)).unwrap();
    assert_eq!(hit(&mut cache, KEY).value, b"NEW");
    assert_eq!(origin.calls.len(), 1);
}

#[test]
fn panic_during_cache_confirmation_retires_the_intent_before_recovery() {
    let controls = Controls::default();
    let mut cache = controls.cache(1, 1);
    let mut origin = Origin::default();
    seed(&mut cache, KEY, b"old");
    let intent = cache.begin_write(KEY).unwrap();
    origin.external_put(KEY, b"new");
    controls.panic_on_next_put.set(true);
    let interrupted = catch_unwind(AssertUnwindSafe(|| {
        cache.confirm(KEY, &intent, origin.settled(KEY))
    }))
    .unwrap_err();
    assert_eq!(
        interrupted.downcast_ref::<&str>(),
        Some(&"interrupted cache publication")
    );

    let recovery = cache.pending(KEY).unwrap();
    assert_ne!(recovery, intent);
    assert_eq!(cache.reject(KEY, &intent), Err(CacheError::Stale));
    assert_eq!(
        cache.confirm(KEY, &intent, Confirmation::Delete),
        Err(CacheError::Stale)
    );
    assert_eq!(
        cache.reconcile(KEY, &intent, Confirmation::Put),
        Err(CacheError::Stale)
    );
    assert_eq!(cache.get(KEY), Err(CacheError::Fenced));
    cache
        .reconcile(KEY, &recovery, origin.settled(KEY))
        .unwrap();
    assert_eq!(hit(&mut cache, KEY).value, b"NEW");
    assert!(origin.calls.is_empty());
}

#[test]
fn a_lost_write_aside_handle_never_releases_a_fence_or_revives_an_old_callback() {
    let controls = Controls::default();
    let mut cache = controls.cache(2, 1);
    let mut origin = Origin::default();
    seed(&mut cache, KEY, b"old");
    let abandoned = cache.begin_write(KEY).unwrap();
    let late = abandoned.clone();
    drop(abandoned);
    origin.external_put(KEY, b"new");
    assert_eq!(cache.get(KEY), Err(CacheError::Fenced));
    assert_eq!(cache.begin_write(KEY), Err(CacheError::Fenced));
    let peer = cache.begin_write(OTHER).unwrap();
    cache.reject(OTHER, &peer).unwrap();

    let recovery = cache.pending(KEY).unwrap();
    cache
        .reconcile(KEY, &recovery, origin.settled(KEY))
        .unwrap();
    assert_eq!(
        cache.confirm(KEY, &late, Confirmation::Delete),
        Err(CacheError::Stale)
    );
    assert_eq!(hit(&mut cache, KEY).value, b"NEW");

    let next = cache.begin_write(KEY).unwrap();
    let obsolete = Confirmation::Refresh(Canonical::new(b"obsolete"));
    assert_eq!(cache.confirm(KEY, &late, obsolete), Err(CacheError::Stale));
    assert_eq!(cache.reject(KEY, &late), Err(CacheError::Stale));
    assert_eq!(
        cache.reconcile(KEY, &recovery, Confirmation::Put),
        Err(CacheError::Stale)
    );
    assert_eq!(
        cache.delete_through(&mut origin, KEY),
        Err(ThroughError::Before(CacheError::Fenced))
    );
    assert_eq!(cache.pending(KEY).as_ref(), Some(&next));
    assert_eq!(cache.get(KEY), Err(CacheError::Fenced));
    cache.reject(KEY, &next).unwrap();
    assert_eq!(hit(&mut cache, KEY).value, b"NEW");
    assert!(origin.calls.is_empty());
}

#[test]
fn a_failed_confirmation_retires_both_completion_and_rejection_rights() {
    let controls = Controls::default();
    let mut cache = controls.cache(1, 1);
    seed(&mut cache, KEY, b"old");
    let intent = cache.begin_write(KEY).unwrap();
    let oversized = Confirmation::Refresh(Canonical::new(vec![0; 17]));
    assert_eq!(
        cache.confirm(KEY, &intent, oversized),
        Err(CacheError::Store(Error::ValueTooLarge {
            actual: 17,
            limit: 16
        }))
    );
    assert_eq!(cache.reject(KEY, &intent), Err(CacheError::Stale));
    assert_eq!(
        cache.confirm(KEY, &intent, Confirmation::Delete),
        Err(CacheError::Stale)
    );
    assert_eq!(cache.get(KEY), Err(CacheError::Fenced));
    let current = cache.pending(KEY).unwrap();
    cache.reconcile(KEY, &current, Confirmation::Put).unwrap();
    assert_eq!(cache.get(KEY), Ok(Lookup::Missing));
}

#[test]
fn tokens_do_not_cross_keys_coordinators_or_coordinator_lifetimes() {
    let controls = Controls::default();
    let mut cache = controls.cache(2, 1);
    let mut foreign = controls.cache(2, 2);
    let a = cache.begin_write(KEY).unwrap();
    let b = cache.begin_write(OTHER).unwrap();
    let c = foreign.begin_write(KEY).unwrap();
    for invalid in [&b, &c] {
        assert_eq!(
            cache.confirm(KEY, invalid, Confirmation::Delete),
            Err(CacheError::Stale)
        );
        assert_eq!(cache.reject(KEY, invalid), Err(CacheError::Stale));
        assert_eq!(
            cache.reconcile(KEY, invalid, Confirmation::Put),
            Err(CacheError::Stale)
        );
    }
    assert_eq!(cache.pending(KEY).as_ref(), Some(&a));
    cache.reject(KEY, &a).unwrap();
    cache.reject(OTHER, &b).unwrap();
    foreign.reject(KEY, &c).unwrap();

    let (_, here) = cache.begin_fill(KEY).unwrap();
    let (_, other) = cache.begin_fill(OTHER).unwrap();
    let (_, there) = foreign.begin_fill(KEY).unwrap();
    drop(foreign);
    for invalid in [&other, &there] {
        assert_eq!(cache.cancel_fill(KEY, invalid), Err(CacheError::Stale));
        assert_eq!(
            cache.finish_fill(KEY, invalid, Canonical::new(b"x")),
            Err(CacheError::Stale)
        );
    }
    cache
        .finish_fill(KEY, &here, Canonical::new(b"valid"))
        .unwrap();
    assert_eq!(hit(&mut cache, KEY).value, b"valid");
    let mut fresh = controls.cache(1, 3);
    let now = fresh.begin_write(KEY).unwrap();
    assert_eq!(fresh.reject(KEY, &c), Err(CacheError::Stale));
    fresh.reject(KEY, &now).unwrap();
}

#[test]
fn newer_fills_and_invalidation_retire_even_a_fill_for_a_missing_record() {
    let controls = Controls::default();
    let mut cache = controls.cache(1, 1);
    let (snapshot, first) = cache.begin_fill(KEY).unwrap();
    assert_eq!(snapshot, Lookup::Missing);
    let (_, next) = cache.begin_fill(KEY).unwrap();
    assert_eq!(cache.cancel_fill(KEY, &first), Err(CacheError::Stale));
    assert_eq!(
        cache.finish_fill(KEY, &first, Canonical::new(b"old")),
        Err(CacheError::Stale)
    );
    cache.invalidate(KEY).unwrap();
    assert_eq!(
        cache.finish_fill(KEY, &next, Canonical::new(b"old")),
        Err(CacheError::Stale)
    );
    assert_eq!(cache.get(KEY), Ok(Lookup::Missing));

    let (_, cancelled) = cache.begin_fill(KEY).unwrap();
    cache.cancel_fill(KEY, &cancelled).unwrap();
    assert_eq!(
        cache.finish_fill(KEY, &cancelled, Canonical::new(b"old")),
        Err(CacheError::Stale)
    );
    let (_, live) = cache.begin_fill(KEY).unwrap();
    cache
        .finish_fill(KEY, &live, Canonical::new(b"new"))
        .unwrap();
    assert_eq!(
        cache.finish_fill(KEY, &live, Canonical::new(b"old")),
        Err(CacheError::Stale)
    );
    assert_eq!(hit(&mut cache, KEY).value, b"new");
}

#[test]
fn fills_lose_to_a_write_even_if_it_is_rejected_or_the_key_returns_to_absence() {
    let controls = Controls::default();
    let mut cache = controls.cache(1, 1);
    let mut origin = Origin::default();
    let (_, missing) = cache.begin_fill(KEY).unwrap();
    cache.put_through(&mut origin, KEY, b"stored").unwrap();
    let (_, before_delete) = cache.begin_fill(KEY).unwrap();
    cache.delete_through(&mut origin, KEY).unwrap();
    assert_eq!(
        cache.finish_fill(KEY, &missing, Canonical::new(b"stale")),
        Err(CacheError::Stale)
    );
    assert_eq!(cache.get(KEY), Ok(Lookup::Missing));
    cache.put_through(&mut origin, KEY, b"new").unwrap();
    assert_eq!(
        cache.finish_fill(KEY, &before_delete, Canonical::new(b"stale")),
        Err(CacheError::Stale)
    );
    assert_eq!(hit(&mut cache, KEY).value, b"NEW");

    let (_, older) = cache.begin_fill(KEY).unwrap();
    let write = cache.begin_write(KEY).unwrap();
    assert_eq!(
        cache.finish_fill(KEY, &older, Canonical::new(b"stale")),
        Err(CacheError::Stale)
    );
    assert_eq!(cache.get(KEY), Err(CacheError::Fenced));
    cache.reject(KEY, &write).unwrap();
    assert_eq!(
        cache.finish_fill(KEY, &older, Canonical::new(b"stale")),
        Err(CacheError::Stale)
    );
    assert_eq!(hit(&mut cache, KEY).value, b"NEW");
}

#[test]
fn rejection_before_or_at_expiry_preserves_the_original_deadline() {
    for rejection_time in [14, 15] {
        let controls = Controls::default();
        let mut cache = controls.cache(1, 1);
        controls.clock.set(10);
        let (_, fill) = cache.begin_fill(KEY).unwrap();
        let timed = Canonical::new(b"old").with_expiry(Expiry::TtlMillis(5));
        cache.finish_fill(KEY, &fill, timed).unwrap();
        let before = hit(&mut cache, KEY);
        assert_eq!(before.expires_at, Some(Deadline::from_millis(15)));

        controls.clock.set(13);
        let intent = cache.begin_write(KEY).unwrap();
        controls.clock.set(rejection_time);
        assert_eq!(cache.get(KEY), Err(CacheError::Fenced));
        cache.reject(KEY, &intent).unwrap();
        assert_eq!(cache.pending(KEY), None);
        if rejection_time < 15 {
            assert_eq!(hit(&mut cache, KEY), before);
            controls.clock.set(15);
        }
        assert_eq!(cache.get(KEY), Ok(Lookup::Missing));
    }
}

#[test]
fn a_fill_cannot_resurrect_a_record_at_its_deadline() {
    let controls = Controls::default();
    let mut cache = controls.cache(1, 1);
    let (_, initial) = cache.begin_fill(KEY).unwrap();
    controls.clock.set(10);
    let timed = Canonical::new(b"old").with_expiry(Expiry::TtlMillis(5));
    cache.finish_fill(KEY, &initial, timed).unwrap();
    controls.clock.set(14);
    let record = hit(&mut cache, KEY);
    assert_eq!(record.expires_at, Some(Deadline::from_millis(15)));
    let (snapshot, refresh) = cache.begin_fill(KEY).unwrap();
    assert_eq!(snapshot, Lookup::Found(record));
    controls.clock.set(15);
    assert_eq!(
        cache.finish_fill(KEY, &refresh, Canonical::new(b"late")),
        Err(CacheError::Stale)
    );
    assert_eq!(cache.get(KEY), Ok(Lookup::Missing));

    let (_, miss) = cache.begin_fill(KEY).unwrap();
    let expired = Canonical::new(b"late").with_expiry(Expiry::At(Deadline::from_millis(15)));
    assert_eq!(
        cache.finish_fill(KEY, &miss, expired),
        Err(CacheError::Store(Error::DeadlineElapsed))
    );
    assert_eq!(
        cache.finish_fill(KEY, &miss, Canonical::new(b"late")),
        Err(CacheError::Stale)
    );
    assert_eq!(cache.get(KEY), Ok(Lookup::Missing));
}

#[test]
fn admission_pressure_reclaims_only_abandoned_fills_and_never_a_write_fence() {
    let controls = Controls::default();
    let mut cache = controls.cache(1, 1);
    let mut origin = Origin::default();
    seed(&mut cache, OTHER, b"visible");
    let (_, held) = cache.begin_fill(KEY).unwrap();
    assert_eq!(cache.begin_fill(OTHER).unwrap_err(), CacheError::Capacity);
    assert_eq!(cache.begin_write(OTHER), Err(CacheError::Capacity));
    drop(held);
    let (_, reclaimed) = cache.begin_fill(OTHER).unwrap();
    cache.cancel_fill(OTHER, &reclaimed).unwrap();

    seed(&mut cache, KEY, b"old");
    drop(cache.begin_write(KEY).unwrap());
    assert_eq!(cache.begin_fill(OTHER).unwrap_err(), CacheError::Capacity);
    assert_eq!(cache.get(b"missing"), Ok(Lookup::Missing));
    assert_eq!(hit(&mut cache, OTHER).value, b"visible");
    assert_eq!(
        cache.delete_through(&mut origin, OTHER),
        Err(ThroughError::Before(CacheError::Capacity))
    );
    assert_eq!(cache.get(KEY), Err(CacheError::Fenced));
    assert!(origin.calls.is_empty());
    let intent = cache.pending(KEY).unwrap();
    cache.reconcile(KEY, &intent, Confirmation::Delete).unwrap();
    assert_eq!(cache.get(KEY), Ok(Lookup::Missing));
    cache.invalidate(OTHER).unwrap();
    assert_eq!(cache.get(OTHER), Ok(Lookup::Missing));
}

#[test]
fn invalid_requests_and_zero_slots_never_dispatch_to_the_source() {
    let controls = Controls::default();
    let mut cache = controls.cache(0, 1);
    let mut origin = Origin::default();
    for (key, value, error) in [
        (&b""[..], &b"x"[..], Error::EmptyKey),
        (
            b"123456789",
            b"x",
            Error::KeyTooLarge {
                actual: 9,
                limit: 8,
            },
        ),
        (
            KEY,
            &[0; 17],
            Error::ValueTooLarge {
                actual: 17,
                limit: 16,
            },
        ),
    ] {
        assert_eq!(
            cache.put_through(&mut origin, key, value),
            Err(ThroughError::Before(CacheError::Store(error)))
        );
    }
    assert_eq!(cache.get(KEY), Ok(Lookup::Missing));
    assert_eq!(cache.begin_fill(KEY).unwrap_err(), CacheError::Capacity);
    assert_eq!(
        cache.put_through(&mut origin, KEY, b""),
        Err(ThroughError::Before(CacheError::Capacity))
    );
    assert_eq!(cache.pending(KEY), None);
    assert!(origin.calls.is_empty());
}

#[test]
fn store_capacity_after_a_source_commit_is_distinct_from_admission_pressure() {
    let controls = Controls::default();
    let mut cache = controls.cache(1, 1);
    let mut origin = Origin::default();
    for key in [b"a", b"b", b"c", b"d"] {
        seed(&mut cache, key, b"x");
    }
    assert_eq!(
        cache.put_through(&mut origin, KEY, b"new"),
        Err(ThroughError::CommittedUncached(CacheError::Store(
            Error::Capacity {
                resource: Resource::Entries,
                limit: 4
            }
        )))
    );
    assert_eq!(cache.get(KEY), Err(CacheError::Fenced));
    let intent = cache.pending(KEY).unwrap();
    cache.reconcile(KEY, &intent, Confirmation::Put).unwrap();
    assert_eq!(cache.get(KEY), Ok(Lookup::Missing));
    assert_eq!(origin.calls.len(), 1);
}

#[test]
fn failed_invalidation_does_not_expose_the_old_record_on_recovery() {
    let controls = Controls::default();
    let mut cache = controls.cache(1, 1);
    seed(&mut cache, KEY, b"old");
    let (_, old) = cache.begin_fill(KEY).unwrap();
    controls.offline.set(true);
    assert_eq!(
        cache.invalidate(KEY),
        Err(CacheError::Store(Error::Unavailable))
    );
    controls.offline.set(false);
    assert_eq!(
        cache.finish_fill(KEY, &old, Canonical::new(b"late")),
        Err(CacheError::Stale)
    );
    assert_eq!(cache.get(KEY), Err(CacheError::Fenced));
    let current = cache.pending(KEY).unwrap();
    cache
        .reconcile(KEY, &current, Confirmation::Delete)
        .unwrap();
    assert_eq!(cache.get(KEY), Ok(Lookup::Missing));
}
