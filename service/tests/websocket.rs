//! Loopback protocol replay with an independent client and the HTTP suite's
//! backend fixtures. No process-wide listener or external account is needed.
#[path = "websocket/client.rs"]
mod client;
mod common;
#[path = "websocket/failures.rs"]
mod failures;
#[path = "websocket/lifecycle.rs"]
mod lifecycle;
#[path = "../../tests/common/trace.rs"]
mod trace;

use client::{CHUNK, Client, connect, frame, request};
use common::*;
use minicbor::Decoder;
use sparsekv::{Lookup, Put};
use sparsekv_service::{Dispatcher, Limits, Local, Server};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::{task::spawn_blocking, time::timeout};

fn wide(instance: u64) -> Store {
    let mut store = Store::new(instance, Arc::default());
    store.bounds.max_value_bytes = 240 * 1024;
    store.bounds.max_live_bytes = 512 * 1024;
    store
}

async fn start(raw: Store, source: Authority, limits: Limits) -> (Server, Dispatcher, Client) {
    let backend = Local::new(options(), raw, wide(8), source).unwrap();
    let dispatcher = Dispatcher::new(backend, limits).unwrap();
    let server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        credentials(),
        dispatcher.clone(),
    )
    .await
    .unwrap();
    let client = Client::open(&server).await;
    (server, dispatcher, client)
}

async fn assert_cache(client: &mut Client, value: &[u8]) {
    let payload = client.expect(&point(10, b'k'), 0).await;
    let Lookup::Found(record) = lookup(&payload) else {
        panic!("expected a cache hit")
    };
    assert_eq!(record.value, value);
}

#[tokio::test]
async fn same_key_trace_on_one_authenticated_connection() {
    let clock = Arc::new(AtomicU64::new(0));
    let backend = local(
        Store::new(7, clock.clone()),
        Authority::default(),
        options(),
    );
    let dispatcher = Dispatcher::new(backend, Limits::default()).unwrap();
    let server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        credentials(),
        dispatcher.clone(),
    )
    .await
    .unwrap();
    let mut client = Client::open(&server).await;
    let runtime = tokio::runtime::Handle::current();
    spawn_blocking(move || {
        let mut keys = Keys(|op: &[u8]| runtime.block_on(client.rpc(op)));
        trace::replay(&mut keys, |now| clock.store(now, SeqCst));
    })
    .await
    .unwrap();
    assert!(dispatcher.metrics().completed.load(SeqCst) > 10);
    assert!(dispatcher.metrics().response_bytes.load(SeqCst) > 100);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn write_aside_and_through_keep_identity_and_canonical_bytes() {
    let source = Authority::default();
    let calls = source.calls.clone();
    let (server, _, mut client) = start(wide(7), source, Limits::default()).await;
    let mut foreign = timeout(WAIT, connect(server.local_addr(), 'b'))
        .await
        .unwrap()
        .unwrap();
    let mut denied = timeout(WAIT, connect(server.local_addr(), 'c'))
        .await
        .unwrap()
        .unwrap();
    denied.expect(&through(b"no"), 3).await;
    let hold = client.expect(&point(14, b'k'), 0).await;
    client.expect(&point(10, b'k'), 20).await;
    foreign.expect(&publish(16, &hold, b'b'), 21).await;
    client.expect(&publish(16, &hold, b'q'), 0).await;
    client.expect(&ticket(15, b'k', &hold), 21).await;
    assert_cache(&mut client, b"q").await;
    assert_eq!(calls.load(SeqCst), 0);

    client.expect(&through(b"ok"), 0).await;
    assert_cache(&mut client, b"OK").await;
    client.expect(&through(b"no"), 22).await;
    assert_cache(&mut client, b"OK").await;
    client.expect(&point(21, b'k'), 0).await;
    assert_eq!(client.expect(&point(10, b'k'), 0).await, [NULL]);
    assert_eq!(calls.load(SeqCst), 3);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn prepared_read_reassembles_binary_rows_across_credit_windows() {
    let (server, _, mut client) = start(wide(7), Authority::default(), Limits::default()).await;
    let bytes: Vec<_> = (0..=255u8).cycle().take(CHUNK * 10 + 73).collect();
    client
        .expect(&serialize_put(Put::new(b"k", &bytes)), 0)
        .await;
    let plan = client.expect(&prepare(), 0).await;
    let rows = client.expect(&bind(&plan, 1, b'k'), 0).await;
    let mut dec = Decoder::new(&rows);
    assert_eq!(dec.array().unwrap(), Some(1));
    assert_eq!(dec.array().unwrap(), Some(1));
    assert_eq!(dec.array().unwrap(), Some(2));
    assert_eq!(dec.u8().unwrap(), 1);
    assert_eq!(dec.bytes().unwrap(), bytes);
    assert_eq!(dec.position(), rows.len());
    client.expect(&[&[0x82, 6][..], &plan].concat(), 0).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn full_size_last_chunk_carries_completion_without_an_extra_credit() {
    let (server, _, mut client) = start(wide(7), Authority::default(), Limits::default()).await;
    // Four bytes of v1 envelope, array(3), 3-byte length, 17-byte revision, null.
    let bytes = vec![0xff; CHUNK - 26];
    client
        .expect(&serialize_put(Put::new(b"k", &bytes)), 0)
        .await;
    let id = client.submit(&point(1, b'k'), 3000).await;
    let (kind, body) = client.read(id, 0).await;
    assert_eq!((kind, body.len()), (5, CHUNK));
    let Lookup::Found(record) = lookup(&body[4..]) else {
        panic!("missing raw record")
    };
    assert_eq!(record.value, bytes);
    client.expect(&point(1, b'z'), 0).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_read_and_encoding_never_emit_a_successful_prefix() {
    let mut limits = Limits {
        response_bytes: 64,
        ..Limits::default()
    };
    limits.read.max_output_bytes = 3;
    let (server, _, mut client) = start(wide(7), Authority::default(), limits).await;
    client
        .expect(&serialize_put(Put::new(b"k", &[7; 100])), 0)
        .await;
    let plan = client.expect(&prepare(), 0).await;
    let id = client.submit(&bind(&plan, 1, b'k'), 3000).await;
    client.abort(id, 27).await;
    let id = client.submit(&point(1, b'k'), 3000).await;
    client.abort(id, 9).await;
    assert_eq!(client.expect(&point(1, b'x'), 0).await, [NULL]);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn pipelined_credit_windows_are_contiguous_and_never_repeat_bytes() {
    let (server, _, mut client) = start(wide(7), Authority::default(), Limits::default()).await;
    let value: Vec<_> = (0..=249u8).cycle().take(CHUNK * 10).collect();
    client
        .expect(&serialize_put(Put::new(b"k", &value)), 0)
        .await;
    let id = client.submit(&point(1, b'k'), 3000).await;
    let (kind, mut body) = client.read(id, 0).await;
    assert_eq!(kind, 4);
    client.put_frame(id, 3, 1, &[8]).await;
    client.put_frame(id, 3, 9, &[2]).await;
    for seq in 1..=10 {
        let (kind, part) = client.read(id, seq).await;
        assert_eq!(kind, if seq == 10 { 5 } else { 4 });
        body.extend_from_slice(&part);
    }
    assert_eq!(&body[..4], &[0x84, 1, 2, 0]);
    let Lookup::Found(record) = lookup(&body[4..]) else {
        panic!("missing raw record")
    };
    assert_eq!(record.value, value);
    client.expect(&point(1, b'x'), 0).await;
    server.shutdown().await.unwrap();
}
