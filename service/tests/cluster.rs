//! Exercise the same injected owners directly, over TCP and over a WebSocket.
//! Only a subset of the shared clients and participant fixtures is used here.
#[allow(dead_code)]
#[path = "websocket/client.rs"]
mod client;
#[allow(dead_code)]
mod common;
#[allow(dead_code)]
#[path = "../../tests/cluster/participant.rs"]
mod participant;
#[allow(dead_code)]
#[path = "../../tests/common/trace.rs"]
mod trace;

#[path = "cluster/model.rs"]
mod model;
#[path = "cluster/progress.rs"]
mod progress;
#[path = "cluster/replay.rs"]
mod replay;
#[path = "cluster/sql.rs"]
mod sql;
#[path = "cluster/wire.rs"]
mod wire;

use client::Client;
use common::{NULL, WAIT, caller, lookup};
use model::{KEY, tenant};
use sparsekv::{
    Condition, Deadline, Delete, DeleteOutcome, Expiry, Get, Lookup, Put, PutOutcome, Record,
    Revision,
    catalog::Value,
    cluster::{Mode, Mutation, Read, ReadReply, Receipt},
    sql::ReadOptions,
};
use std::{
    sync::atomic::{AtomicBool, Ordering::SeqCst},
    time::Instant,
};
use wire::{Envelope, Host, execute, operation, point, prepare, release};

const SELECT: &str = "SELECT key, payload, revision, expires_at FROM records WHERE key = ?";
const VALUE: &[u8] = b"\xff\x00\x81";

fn put(mode: Mode) -> Mutation<'static> {
    Mutation::Put(
        mode,
        Put::new(KEY, VALUE).with_expiry(Expiry::TtlMillis(50)),
    )
}

fn revision_bytes(revision: Revision) -> Vec<u8> {
    [&[0x50][..], &revision.to_u128().to_be_bytes()].concat()
}

async fn check_lookup(host: &Host, client: &mut Client, cache: bool, expected: Lookup) {
    let get = Get::new(KEY);
    let read = if cache {
        Read::Cache(get)
    } else {
        Read::Raw(get)
    };
    let op = point(if cache { 10 } else { 1 }, KEY);
    let http = Envelope::read(20, &op).http(host, 'a', 0).await;
    let ws = client.expect(&op, 0).await;
    assert_eq!(lookup(&http), expected);
    assert_eq!(ws, http);
    assert_eq!(
        host.farm.read(tenant(1), read, None),
        Ok(ReadReply::Record(expected))
    );
}

#[tokio::test]
async fn binary_records_and_both_cache_modes_agree_across_three_entry_points() {
    let host = Host::start().await;
    let mut client = Client::open(&host.server).await;
    let alice = tenant(1);
    assert_eq!(host.farm.index(alice, KEY), 0);
    for (i, mode) in [Mode::Raw, Mode::WriteThrough, Mode::WriteAside]
        .into_iter()
        .enumerate()
    {
        let request = host.farm.reserve(alice, put(mode));
        let revision = Revision::new(1, i as u64 + 1).unwrap();
        let expires_at = Some(Deadline::from_millis(150));
        let id = 100 * (i as u64 + 1);
        let first = Envelope::write(11, request).http(&host, 'a', 0).await;
        assert_eq!(first, revision_bytes(revision));
        assert_eq!(Envelope::write(id, request).ws(&mut client, 0).await, first);
        assert_eq!(host.farm.shard(0).last_request, id);
        assert_eq!(host.farm.shard(0).last_mode, Some(mode));
        assert_eq!(
            host.farm.apply(alice, request),
            Ok(Receipt::Put(PutOutcome::Stored(revision), expires_at))
        );
        let expected = Lookup::Found(Record {
            value: VALUE.to_vec(),
            revision,
            expires_at,
        });
        check_lookup(&host, &mut client, false, expected.clone()).await;
        let cached = if mode == Mode::WriteThrough {
            expected
        } else {
            Lookup::Missing
        };
        check_lookup(&host, &mut client, true, cached).await;
    }
    assert_eq!(host.farm.shard(0).dispatches, 3);
    host.close().await;
}

#[tokio::test]
async fn conditional_deletes_and_conflicts_keep_their_historical_outcomes() {
    let host = Host::start().await;
    let mut client = Client::open(&host.server).await;
    let alice = tenant(1);
    for (step, mode) in [Mode::Raw, Mode::WriteAside, Mode::WriteThrough]
        .into_iter()
        .enumerate()
    {
        let request = host.farm.reserve(alice, put(mode));
        let Receipt::Put(PutOutcome::Stored(revision), _) =
            host.farm.apply(alice, request).unwrap()
        else {
            panic!("setup put did not store");
        };
        let conflict = host.farm.reserve(
            alice,
            Mutation::Delete(mode, Delete::new(KEY).with_condition(Condition::Absent)),
        );
        let delete = host.farm.reserve(
            alice,
            Mutation::Delete(
                mode,
                Delete::new(KEY).with_condition(Condition::Matches(revision)),
            ),
        );
        let id = step as u64 * 10 + 1;
        assert_eq!(Envelope::write(id, conflict).ws(&mut client, 0).await, [2]);
        assert_eq!(
            Envelope::write(id + 1, delete).ws(&mut client, 0).await,
            [1]
        );
        host.farm.move_shard(0);
        assert_eq!(Envelope::write(99, conflict).http(&host, 'a', 0).await, [2]);
        assert_eq!(Envelope::write(98, delete).http(&host, 'a', 0).await, [1]);
        assert_eq!(
            host.farm.apply(alice, delete),
            Ok(Receipt::Delete(DeleteOutcome::Deleted))
        );
        check_lookup(&host, &mut client, false, Lookup::Missing).await;
    }
    assert_eq!(host.farm.shard(0).dispatches, 9);
    host.close().await;
}

#[tokio::test]
async fn the_credential_alone_selects_a_namespace_even_on_the_same_shard() {
    let host = Host::start().await;
    let key = (1u8..=255)
        .map(|byte| [0, byte])
        .find(|key| host.farm.index(tenant(1), key) == host.farm.index(tenant(2), key))
        .unwrap();
    let mutation = Mutation::Put(Mode::Raw, Put::new(&key, VALUE));
    let pending = host.farm.reserve(tenant(1), mutation);
    let write = Envelope::write(9, pending);
    write.http(&host, 'z', 3).await;
    write.http(&host, 'c', 21).await;
    assert_eq!(host.farm.participant.calls.load(SeqCst), 0);
    write.http(&host, 'a', 0).await;
    let op = point(1, &key);
    let mut foreign = tokio::time::timeout(WAIT, client::connect(host.server.local_addr(), 'c'))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(foreign.expect(&op, 0).await, [NULL]);
    Envelope::write(2, pending).ws(&mut foreign, 21).await;
    let mut spoof = op.clone();
    spoof[0] = 0x83;
    spoof.push(1);
    foreign.expect(&spoof, 1).await;
    Envelope::read(8, &spoof).http(&host, 'c', 1).await;
    let other = host.farm.reserve(
        tenant(2),
        Mutation::Put(Mode::Raw, Put::new(&key, b"other")),
    );
    Envelope::write(4, other).ws(&mut foreign, 0).await;
    for (token, value) in [('a', VALUE), ('c', &b"other"[..])] {
        let Lookup::Found(row) = lookup(&Envelope::read(3, &op).http(&host, token, 0).await) else {
            panic!("missing tenant row");
        };
        assert_eq!(row.value, value);
    }
    host.close().await;
}

#[tokio::test]
async fn typed_plan_reprepares_after_handoff_and_does_not_cross_principals() {
    let host = Host::start().await;
    let alice = tenant(1);
    let request = host.farm.reserve(alice, put(Mode::Raw));
    host.farm.apply(alice, request).unwrap();
    let mut client = Client::open(&host.server).await;
    let plan = Envelope::read(1, &prepare(SELECT))
        .http(&host, 'a', 0)
        .await;
    let bound = execute(&plan, &[KEY]);
    let first = client.expect(&bound, 0).await;
    host.farm.move_shard(0);
    let request = Envelope::read(2, &bound);
    for token in ['b', 'c'] {
        request.http(&host, token, 21).await;
    }
    assert_eq!(request.http(&host, 'a', 0).await, first);
    let revision = Revision::new(1, 1).unwrap();
    let expected = [
        &[0x81, 0x84, 0x82, 1, 0x43][..],
        KEY,
        &[0x82, 1, 0x43],
        VALUE,
        &[0x82, 2],
        &revision_bytes(revision),
        &[0x82, 3, 0x18, 150],
    ]
    .concat();
    assert_eq!(first, expected);
    let cancelled = AtomicBool::new(false);
    let options = ReadOptions {
        deadline: Instant::now() + WAIT,
        cancelled: &cancelled,
        limits: host.cluster.dispatcher().limits().read,
    };
    let bindings = [Value::Binary(KEY.to_vec())];
    let typed = Read::Typed {
        bindings: &bindings,
        options,
    };
    let ReadReply::Rows(rows) = host.farm.read(alice, typed, Some(SELECT)).unwrap() else {
        panic!("missing typed result")
    };
    assert_eq!(
        rows.rows(),
        &[vec![
            Value::Binary(KEY.to_vec()),
            Value::Binary(VALUE.to_vec()),
            Value::Revision(revision),
            Value::Deadline(Deadline::from_millis(150))
        ]]
    );
    client.expect(&release(&plan), 0).await;
    request.http(&host, 'a', 21).await;
    host.close().await;
}

#[tokio::test]
async fn reject_fanout_before_any_owner_read_and_emit_no_partial_rows() {
    let host = Host::start().await;
    let mut client = Client::open(&host.server).await;
    let script = format!("{SELECT}; {SELECT}");
    for op in [
        prepare(&script),
        prepare("SELECT payload FROM records"),
        // One binding passes the front-end count. The parser must reject '*'.
        prepare("SELECT * FROM records WHERE key = ?"),
    ] {
        client.expect(&op, 24).await;
        Envelope::read(7, &op).http(&host, 'a', 24).await;
    }
    assert_eq!(host.farm.resolved.calls.load(SeqCst), 0);
    let plan = client.expect(&prepare(SELECT), 0).await;
    assert_ne!(
        host.farm.index(tenant(1), KEY),
        host.farm.index(tenant(1), b"k")
    );
    for key in [KEY, &b"k"[..]] {
        let request = host
            .farm
            .reserve(tenant(1), Mutation::Put(Mode::Raw, Put::new(key, VALUE)));
        host.farm.apply(tenant(1), request).unwrap();
    }
    let many = execute(&plan, &[KEY, b"k"]);
    client.expect(&many, 25).await;
    Envelope::read(8, &many).http(&host, 'a', 25).await;
    assert_eq!(host.farm.resolved.calls.load(SeqCst), 0);
    assert_eq!(host.farm.shard(0).reads, 0);
    assert_ne!(client.expect(&execute(&plan, &[KEY]), 0).await, [0x80]);
    assert_eq!(host.farm.shard(0).reads, 1);
    host.close().await;
}

#[tokio::test]
async fn local_mode_keeps_legacy_operations_and_refuses_cluster_source_writes() {
    use sparsekv_service::{
        Dispatcher, Limits,
        protocol::{self, Fault, Reply},
    };
    let raw = common::Store::new(7, Default::default());
    let backend = common::local(raw, common::Authority::default(), common::options());
    let dispatcher = Dispatcher::new(backend, Limits::default()).unwrap();
    for mode in [Mode::WriteThrough, Mode::WriteAside, Mode::Raw] {
        let request = client::request(1, &operation(put(mode)), 1000);
        let decoded = protocol::decode(&request, dispatcher.limits()).unwrap();
        let reply = dispatcher
            .execute(caller(1, 1), decoded, Instant::now())
            .await;
        if mode == Mode::Raw {
            assert!(matches!(reply, Ok(Reply::Put(PutOutcome::Stored(_)))));
        } else {
            assert!(matches!(reply, Err(Fault::Unsupported)));
        }
    }
    dispatcher.shutdown().await.unwrap();
}
