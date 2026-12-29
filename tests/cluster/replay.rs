use std::num::NonZeroU128;
use std::sync::atomic::AtomicBool;

use sparsekv::catalog::Value;
use sparsekv::cluster::*;
use sparsekv::{
    Condition, Deadline, Delete, DeleteOutcome, Error, Expiry, Get, Lookup, Put, PutOutcome,
    Record, Revision,
};

use crate::model::{Cluster, KEY, capacity, node, tenant};
use crate::participant::Injection;
use crate::projection::options;

const MODES: [Mode; 3] = [Mode::Raw, Mode::WriteAside, Mode::WriteThrough];

fn put(mode: Mode) -> Mutation<'static> {
    Mutation::Put(
        mode,
        Put::new(KEY, b"payload").with_expiry(Expiry::TtlMillis(20)),
    )
}

fn delete(mode: Mode) -> Mutation<'static> {
    Mutation::Delete(mode, Delete::new(KEY))
}

fn expected_put() -> Receipt {
    Receipt::Put(
        PutOutcome::Stored(Revision::new(1, 1).unwrap()),
        Some(Deadline::from_millis(120)),
    )
}

fn expected_record() -> ReadReply {
    ReadReply::Record(Lookup::Found(Record {
        value: b"payload".to_vec(),
        revision: Revision::new(1, 1).unwrap(),
        expires_at: Some(Deadline::from_millis(120)),
    }))
}

pub(super) fn assert_fenced(cluster: &Cluster) {
    let caller = tenant(1);
    let request = cluster.request(caller, KEY);
    let server = cluster.server(request.route.owner.node);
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
    let observed = cluster.shard(0).reads;
    for read in reads {
        assert_eq!(server.read(caller, request, read), Err(Fault::Ambiguous));
    }
    assert_eq!(
        server.issue(caller, request, delete(Mode::Raw)),
        Err(Fault::Ambiguous)
    );
    assert_eq!(cluster.shard(0).reads, observed);
    assert_eq!(
        cluster.raw(tenant(2), KEY),
        Ok(ReadReply::Record(Lookup::Missing))
    );
    assert_eq!(
        cluster.raw(caller, b"neighbor"),
        Ok(ReadReply::Record(Lookup::Missing))
    );
}

#[test]
fn dropped_client_replies_replay_original_put_and_delete_after_handoff() {
    let alice = tenant(1);
    for mode in MODES {
        let cluster = Cluster::new(1);
        let attempt = cluster.reserve(alice, put(mode));
        // The authority has recorded the decision but the transport drops it.
        assert_eq!(cluster.apply(alice, attempt), Ok(expected_put()));
        cluster.at(110);
        cluster.move_to(0, node(2, 2));
        let mut retry = cluster.request(alice, KEY);
        retry.request_id = 999;
        let new = cluster.server(retry.route.owner.node);
        assert_eq!(new.apply(alice, retry, attempt), Ok(expected_put()));
        assert_eq!(cluster.shard(0).dispatches, 1);
        assert_eq!(cluster.raw(alice, KEY), Ok(expected_record()));
        let cached = new.read(alice, retry, Read::Cache(Get::new(KEY))).unwrap();
        if mode == Mode::WriteThrough {
            assert_eq!(cached, expected_record());
        } else {
            assert_eq!(cached, ReadReply::Record(Lookup::Missing));
        }
        let removal = cluster.reserve(alice, delete(mode));
        assert_eq!(
            cluster.apply(alice, removal),
            Ok(Receipt::Delete(DeleteOutcome::Deleted))
        );
        cluster.move_to(0, node(1, 3));
        assert_eq!(
            cluster.apply(alice, removal),
            Ok(Receipt::Delete(DeleteOutcome::Deleted))
        );
        assert_eq!(cluster.shard(0).dispatches, 2);
        assert_eq!(
            cluster.raw(alice, KEY),
            Ok(ReadReply::Record(Lookup::Missing))
        );
        cluster.at(120);
        assert_eq!(cluster.apply(alice, attempt), Ok(expected_put()));
        assert_eq!(
            cluster.raw(alice, KEY),
            Ok(ReadReply::Record(Lookup::Missing))
        );
    }
}

fn resolve_after_loss(cluster: &Cluster, op: Attempt<'_>, expected: Receipt) {
    let alice = tenant(1);
    let before = cluster.shard(0).dispatches;
    let old = cluster.request(alice, KEY);
    cluster.shard(0).injection = Injection::UnknownAfterCommit;
    assert_eq!(cluster.apply(alice, op), Err(Fault::Ambiguous));
    assert_fenced(cluster);
    assert_eq!(cluster.apply(alice, op), Err(Fault::Ambiguous));
    cluster.move_to(0, node(2, 2));
    let current = cluster.request(alice, KEY);
    let server = cluster.server(current.route.owner.node);
    assert_eq!(server.recover(alice, old, op), Err(Fault::StaleOwner));
    assert_eq!(server.recover(alice, current, op), Err(Fault::Ambiguous));
    cluster.at(1200);
    assert_fenced(cluster);
    cluster.shard(0).injection = Injection::Normal;
    assert_eq!(server.recover(alice, current, op), Ok(expected));
    assert_eq!(
        server.recover(alice, current, op),
        Err(Fault::StaleCallback)
    );
    cluster.move_to(0, node(1, 3));
    assert_eq!(cluster.apply(alice, op), Ok(expected));
    assert_eq!(cluster.shard(0).dispatches, before + 1);
    assert_eq!(
        cluster.raw(alice, KEY),
        Ok(ReadReply::Record(Lookup::Missing))
    );
}

#[test]
fn pending_identity_outlives_retention_and_recovery_never_reissues_an_effect() {
    let alice = tenant(1);
    for mode in MODES {
        let cluster = Cluster::new(1);
        let write = cluster.reserve(alice, put(mode));
        resolve_after_loss(&cluster, write, expected_put());

        let cluster = Cluster::new(1);
        let seed = cluster.reserve(alice, put(Mode::WriteThrough));
        assert_eq!(cluster.apply(alice, seed), Ok(expected_put()));
        let remove = cluster.reserve(alice, delete(mode));
        resolve_after_loss(&cluster, remove, Receipt::Delete(DeleteOutcome::Deleted));
    }
}

#[test]
fn different_bodies_unknown_ids_and_expired_receipts_do_not_run() {
    let alice = tenant(1);
    let cluster = Cluster::new(1);
    let op = cluster.reserve(alice, put(Mode::WriteThrough));
    let base = Put::new(KEY, b"payload").with_expiry(Expiry::TtlMillis(20));
    for changed in [
        put(Mode::WriteAside),
        delete(Mode::WriteThrough),
        Mutation::Put(
            Mode::WriteThrough,
            Put {
                key: b"other",
                ..base
            },
        ),
        Mutation::Put(
            Mode::WriteThrough,
            Put {
                value: b"payloaD",
                ..base
            },
        ),
        Mutation::Put(Mode::WriteThrough, base.with_condition(Condition::Absent)),
        Mutation::Put(
            Mode::WriteThrough,
            base.with_expiry(Expiry::At(Deadline::from_millis(120))),
        ),
    ] {
        assert_eq!(
            cluster.apply(
                alice,
                Attempt {
                    mutation: changed,
                    ..op
                }
            ),
            Err(Fault::ChangedReplay)
        );
    }
    assert_eq!(cluster.apply(tenant(2), op), Err(Fault::Unproven));
    assert_eq!(cluster.shard(0).dispatches, 0);
    assert_eq!(cluster.apply(alice, op), Ok(expected_put()));
    assert_eq!(
        cluster.apply(
            alice,
            Attempt {
                mutation: put(Mode::Raw),
                ..op
            }
        ),
        Err(Fault::ChangedReplay)
    );
    cluster.at(1100);
    assert_eq!(cluster.apply(alice, op), Err(Fault::Unproven));
    let later = cluster.reserve(tenant(2), delete(Mode::Raw));
    assert_ne!(later.id, op.id);
    assert_eq!(cluster.apply(alice, op), Err(Fault::Unproven));
    assert_eq!(cluster.shard(0).dispatches, 1);
    assert_eq!(MutationId::decode(op.id.encoded()), Some(op.id));
    assert_eq!(MutationId::decode(NonZeroU128::new(1 << 64).unwrap()), None);
    assert_eq!(
        MutationId::decode(NonZeroU128::new(u128::MAX).unwrap()),
        None
    );
}

#[test]
fn wrong_shard_serial_and_unfenced_or_definitely_rejected_sources_do_not_commit() {
    let cluster = Cluster::new(2);
    let alice = tenant(1);
    let first = cluster.reserve(alice, put(Mode::WriteAside));
    let second = cluster.reserve(
        alice,
        Mutation::Put(Mode::WriteAside, Put::new(b"k", b"payload")),
    );
    assert_ne!(first.id, second.id);
    assert_eq!(
        cluster.apply(
            alice,
            Attempt {
                id: first.id,
                ..second
            }
        ),
        Err(Fault::Unproven)
    );
    cluster.shard(0).injection = Injection::Unfenced;
    assert_eq!(cluster.apply(alice, first), Err(Fault::Unsupported));
    assert_eq!(cluster.shard(0).dispatches, 0);
    cluster.shard(0).injection = Injection::Reject;
    assert_eq!(cluster.apply(alice, first), Err(Fault::NotCommitted));
    cluster.shard(0).injection = Injection::Normal;
    assert_eq!(cluster.apply(alice, first), Err(Fault::NotCommitted));
    assert_eq!(cluster.shard(0).dispatches, 1);
    assert_eq!(
        cluster.raw(alice, KEY),
        Ok(ReadReply::Record(Lookup::Missing))
    );
}

#[test]
fn malformed_participant_receipt_stays_fenced_even_under_slot_pressure() {
    let cluster = Cluster::bounded(1, capacity(2, 2, 2), capacity(1, 1, 1));
    let alice = tenant(1);
    let op = cluster.reserve(alice, put(Mode::WriteThrough));
    cluster.shard(0).injection = Injection::WrongReceipt;
    assert_eq!(cluster.apply(alice, op), Err(Fault::Ambiguous));
    cluster.at(2000);
    let other = cluster.request(tenant(2), KEY);
    let server = cluster.server(other.route.owner.node);
    assert_eq!(
        server.issue(tenant(2), other, put(Mode::Raw)),
        Err(Fault::Capacity)
    );
    assert_fenced(&cluster);
    cluster.shard(0).injection = Injection::Normal;
    let request = cluster.request(alice, KEY);
    let altered = Attempt {
        mutation: delete(Mode::WriteThrough),
        ..op
    };
    assert_eq!(
        server.recover(alice, request, altered),
        Err(Fault::ChangedReplay)
    );
    assert_fenced(&cluster);
    assert_eq!(server.recover(alice, request, op), Ok(expected_put()));
    cluster.at(3000);
    assert!(server.issue(tenant(2), other, put(Mode::Raw)).is_ok());
    assert_eq!(cluster.apply(alice, op), Err(Fault::Unproven));
}

#[test]
fn invalid_sizes_and_deadlines_fail_before_dispatch() {
    let cluster = Cluster::new(1);
    let alice = tenant(1);
    let request = cluster.request(alice, KEY);
    let server = cluster.server(request.route.owner.node);
    let oversize = Mutation::Put(Mode::Raw, Put::new(KEY, &[0; 129]));
    assert_eq!(
        server.issue(alice, request, oversize),
        Err(Fault::Store(Error::ValueTooLarge {
            actual: 129,
            limit: 128
        }))
    );
    let elapsed = Put::new(KEY, b"v").with_expiry(Expiry::At(Deadline::from_millis(101)));
    let op = cluster.reserve(alice, Mutation::Put(Mode::Raw, elapsed));
    cluster.at(101);
    assert_eq!(
        cluster.apply(alice, op),
        Err(Fault::Store(Error::DeadlineElapsed))
    );
    assert_eq!(cluster.shard(0).dispatches, 0);
}

#[test]
fn an_old_completion_cannot_clear_a_new_uncertain_effect_on_the_same_key() {
    let cluster = Cluster::new(1);
    let alice = tenant(1);
    let first = cluster.reserve(alice, put(Mode::WriteThrough));
    let second = cluster.reserve(alice, delete(Mode::WriteAside));
    assert_eq!(cluster.apply(alice, first), Ok(expected_put()));
    cluster.shard(0).injection = Injection::UnknownAfterCommit;
    assert_eq!(cluster.apply(alice, second), Err(Fault::Ambiguous));
    cluster.shard(0).injection = Injection::Normal;
    let request = cluster.request(alice, KEY);
    let server = cluster.server(request.route.owner.node);
    assert_eq!(
        server.recover(alice, request, first),
        Err(Fault::StaleCallback)
    );
    assert_fenced(&cluster);
    assert_eq!(
        server.recover(alice, request, second),
        Ok(Receipt::Delete(DeleteOutcome::Deleted))
    );
    assert_eq!(cluster.shard(0).dispatches, 2);
}

#[test]
fn reservation_expires_without_dispatch_and_does_not_hold_a_tenant_counter() {
    let cluster = Cluster::bounded(1, capacity(1, 1, 1), capacity(1, 1, 1));
    let stale = cluster.reserve(tenant(1), put(Mode::Raw));
    cluster.at(1100);
    assert_eq!(cluster.apply(tenant(1), stale), Err(Fault::Unproven));
    let fresh = cluster.reserve(tenant(2), put(Mode::Raw));
    assert_ne!(stale.id, fresh.id);
    let state = cluster.shard(0);
    assert_eq!(state.ownership.journal().tenants(), 1);
    assert_eq!(state.dispatches, 0);
}
