use sparsekv::cluster::*;
use sparsekv::{
    Condition, Deadline, Delete, DeleteOutcome, Get, Lookup, Put, PutOutcome, Revision,
};

use crate::model::{Cluster, KEY, tenant};
use crate::participant::Injection;
use crate::replay::assert_fenced;

fn seeded() -> Cluster {
    let cluster = Cluster::new(1);
    let mutation = Mutation::Put(Mode::WriteThrough, Put::new(KEY, b"live"));
    let op = cluster.reserve(tenant(1), mutation);
    assert_eq!(
        cluster.apply(tenant(1), op),
        Ok(Receipt::Put(
            PutOutcome::Stored(Revision::new(1, 1).unwrap()),
            None
        ))
    );
    cluster
}

#[test]
fn wrong_conditional_delete_receipt_cannot_publish_stale_cache_or_settle_recovery() {
    let cluster = seeded();
    let alice = tenant(1);
    let req = cluster.request(alice, KEY);
    let server = cluster.server(req.route.owner.node);
    let matching = Condition::Matches(Revision::new(1, 1).unwrap());
    let delete = Mutation::Delete(
        Mode::WriteThrough,
        Delete::new(KEY).with_condition(matching),
    );
    let op = cluster.reserve(alice, delete);
    cluster.shard(0).injection = Injection::WrongReceipt;
    assert_eq!(server.apply(alice, req, op), Err(Fault::Ambiguous));
    // The source removed the row. Its old cached copy is still physically live.
    assert_eq!(cluster.shard(0).data.retained(), (0, 1));
    assert_fenced(&cluster);
    assert_eq!(server.recover(alice, req, op), Err(Fault::Ambiguous));
    assert_fenced(&cluster);
    cluster.shard(0).injection = Injection::Normal;
    assert_eq!(
        server.recover(alice, req, op),
        Ok(Receipt::Delete(DeleteOutcome::Deleted))
    );
    assert_eq!(
        server.read(alice, req, Read::Cache(Get::new(KEY))),
        Ok(ReadReply::Record(Lookup::Missing))
    );
    assert_eq!(cluster.shard(0).dispatches, 2);
}

#[test]
fn impossible_put_and_delete_outcomes_never_clear_a_pending_write() {
    let token = Revision::new(1, 1).unwrap();
    let matched = Condition::Matches(token);
    let put = |condition| {
        Mutation::Put(
            Mode::WriteThrough,
            Put::new(KEY, b"updated").with_condition(condition),
        )
    };
    let delete =
        |condition| Mutation::Delete(Mode::WriteAside, Delete::new(KEY).with_condition(condition));
    let deadline = Some(Deadline::from_millis(110));
    for (mutation, forged) in [
        (
            put(Condition::Any),
            Receipt::Put(PutOutcome::Conflict, None),
        ),
        (put(matched), Receipt::Put(PutOutcome::Stored(token), None)),
        (
            put(Condition::Absent),
            Receipt::Put(PutOutcome::Conflict, deadline),
        ),
        (
            put(Condition::Any),
            Receipt::Put(PutOutcome::Stored(token), deadline),
        ),
        (
            delete(Condition::Any),
            Receipt::Delete(DeleteOutcome::Conflict),
        ),
        (
            delete(Condition::Absent),
            Receipt::Delete(DeleteOutcome::Deleted),
        ),
        (delete(matched), Receipt::Delete(DeleteOutcome::Missing)),
    ] {
        let cluster = seeded();
        let caller = tenant(1);
        let req = cluster.request(caller, KEY);
        let op = cluster.reserve(caller, mutation);
        cluster.shard(0).injection = Injection::Malformed(forged);
        assert_eq!(cluster.apply(caller, op), Err(Fault::Ambiguous));
        assert_fenced(&cluster);
        let server = cluster.server(req.route.owner.node);
        assert_eq!(server.recover(caller, req, op), Err(Fault::Ambiguous));
        assert_fenced(&cluster);
        cluster.shard(0).injection = Injection::Normal;
        assert!(server.recover(caller, req, op).is_ok());
        assert_eq!(cluster.shard(0).dispatches, 2);
    }
}

#[test]
fn valid_delete_outcomes_remain_replayable_for_every_condition() {
    use DeleteOutcome::{Conflict, Deleted, Missing};
    let matched = Condition::Matches(Revision::new(1, 1).unwrap());
    for (condition, absent, live) in [
        (Condition::Any, Missing, Deleted),
        (Condition::Absent, Missing, Conflict),
        (matched, Conflict, Deleted),
        (
            Condition::Matches(Revision::new(1, 2).unwrap()),
            Conflict,
            Conflict,
        ),
    ] {
        for (cluster, expected) in [(Cluster::new(1), absent), (seeded(), live)] {
            let body = Mutation::Delete(Mode::Raw, Delete::new(KEY).with_condition(condition));
            let op = cluster.reserve(tenant(1), body);
            let before = cluster.shard(0).dispatches;
            for _ in 0..2 {
                assert_eq!(cluster.apply(tenant(1), op), Ok(Receipt::Delete(expected)));
            }
            assert_eq!(cluster.shard(0).dispatches, before + 1);
        }
    }
}
