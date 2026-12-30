use super::*;

async fn reached(counter: &AtomicU64, expected: u64) {
    timeout(WAIT, async {
        while counter.load(SeqCst) < expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelling_one_upload_leaves_its_sibling_and_releases_a_slot() {
    let source = Authority::default();
    let calls = source.calls.clone();
    let (server, dispatcher, mut client) = start(wide(7), source, Limits::default()).await;
    for id in 1..=4 {
        client
            .put_frame(id, 0, 0, &request(id, &through(b"ok"), 3000))
            .await;
    }
    client.put_frame(5, 0, 0, &[1]).await;
    client.abort(5, 6).await;
    client.cancel(1).await;
    client.abort(1, 8).await;
    assert_eq!(client.expect(&point(10, b'k'), 0).await, [NULL]);
    client.put_frame(2, 1, 1, &[]).await;
    assert_eq!(client.receive(2, 8).await, (0, vec![NULL], 0));
    assert_cache(&mut client, b"OK").await;
    server.shutdown().await.unwrap();
    assert_eq!(calls.load(SeqCst), 1);
    assert_eq!(dispatcher.metrics().dispatched.load(SeqCst), 3);
}

#[tokio::test]
async fn a_paused_download_stops_at_one_chunk_and_does_not_hold_a_worker() {
    let limits = Limits {
        connections: 2,
        workers: 1,
        queue: 0,
        ..Limits::default()
    };
    let (server, dispatcher, mut slow) = start(wide(7), Authority::default(), limits).await;
    slow.expect(&serialize_put(Put::new(b"k", &vec![9; CHUNK * 3])), 0)
        .await;
    let first = slow.submit(&point(1, b'k'), 3000).await;
    reached(&dispatcher.metrics().completed, 2).await;
    let second = slow.submit(&point(1, b'k'), 3000).await;
    reached(&dispatcher.metrics().completed, 3).await;
    let third = slow.submit(&through(b"no"), 3000).await;
    reached(&dispatcher.metrics().refused, 1).await;

    // This peer has read nothing from the two replies and granted no credit.
    let mut other = Client::open(&server).await;
    assert_eq!(other.expect(&point(1, b'x'), 0).await, [NULL]);
    assert_eq!(slow.read(first, 0).await.0, 4);
    assert_eq!(slow.read(second, 0).await.0, 4);
    slow.abort(third, 6).await;
    slow.cancel(first).await;
    slow.abort(first, 8).await;
    slow.put_frame(second, 3, 1, &[3]).await;
    for (seq, kind) in [(1, 4), (2, 4), (3, 5)] {
        assert_eq!(slow.read(second, seq).await.0, kind);
    }
    // No bytes or terminal from the cancelled download can precede this.
    assert_eq!(slow.expect(&point(1, b'x'), 0).await, [NULL]);
    assert_eq!(dispatcher.metrics().dispatched.load(SeqCst), 5);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancellation_while_reading_never_publishes_rows() {
    let raw = wide(7);
    let hooks = raw.hooks.clone();
    let (arrival, resume) = hooks.execute.arm();
    let (server, dispatcher, mut client) =
        start(raw, Authority::default(), Limits::default()).await;
    let plan = client.expect(&prepare(), 0).await;
    let id = client.submit(&bind(&plan, 1, b'k'), 3000).await;
    timeout(WAIT, arrival).await.unwrap().unwrap();
    let other = client.submit(&through(b"x"), 3000).await;
    client.abort(other, 6).await;
    client.cancel(id).await;
    client.abort(id, 8).await;
    assert_eq!(dispatcher.metrics().cancelled.load(SeqCst), 1);
    resume.send(()).unwrap();
    assert_eq!(client.expect(&point(10, b'x'), 0).await, [NULL]);
    server.shutdown().await.unwrap();
    assert!(hooks.saw_cancel.load(SeqCst));
    assert_eq!(hooks.release.calls.load(SeqCst), 1);
}

#[tokio::test]
async fn expired_partial_input_and_missing_credit_are_reclaimed_then_idle_closes() {
    let limits = Limits {
        io_timeout: Duration::from_millis(350),
        ..Limits::default()
    };
    let (server, dispatcher, mut client) = start(wide(7), Authority::default(), limits).await;
    client
        .put_frame(1, 0, 0, &request(1, &through(b"ok"), 3000))
        .await;
    client.abort(1, 5).await;
    // A final chunk and End can already be on the wire when the timer fires.
    client.put_frame(1, 0, 1, &[0]).await;
    client.put_frame(1, 1, 2, &[]).await;
    assert_eq!(dispatcher.metrics().dispatched.load(SeqCst), 0);
    client
        .expect(&serialize_put(Put::new(b"k", &vec![3; CHUNK])), 0)
        .await;
    let id = client.submit(&point(1, b'k'), 3000).await;
    assert_eq!(client.receive(id, 0).await, (5, vec![NULL], 1));
    // A credit crossing the expiration must not close the peer or restart output.
    client.put_frame(id, 3, 1, &[1]).await;
    assert_eq!(client.expect(&point(1, b'x'), 0).await, [NULL]);
    client.transport_ended().await;
    server.shutdown().await.unwrap();
}

// Same principal, same key. Recovery cannot race an in-flight source.
// After settlement we repair only the cache and verify the handle is single use.
async fn recover(client: &mut Client) {
    let handle = timeout(WAIT, async {
        loop {
            let (code, payload) = client.rpc(&point(18, b'k')).await;
            if code == 0 {
                break payload;
            }
            assert!(matches!(code, 6 | 20));
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    client.expect(&point(10, b'k'), 20).await;
    client.expect(&through(b"ok"), 20).await;
    client.expect(&publish(19, &handle, b'x'), 0).await;
    client.expect(&publish(19, &handle, b'y'), 21).await;
    assert_cache(client, b"x").await;
}

#[tokio::test]
async fn disconnect_releases_the_socket_but_preserves_the_unresolved_key() {
    let (pause, arrival, resume) = gate();
    let source = Authority {
        pause: Some(pause),
        ..Authority::default()
    };
    let calls = source.calls.clone();
    let limits = Limits {
        connections: 1,
        workers: 2,
        ..Limits::default()
    };
    let (server, dispatcher, mut first) = start(wide(7), source, limits).await;
    first.submit(&through(b"lost"), 3000).await;
    timeout(WAIT, arrival).await.unwrap().unwrap();
    let denied = timeout(WAIT, connect(server.local_addr(), 'a'))
        .await
        .unwrap();
    assert!(denied.is_none());
    assert_eq!(dispatcher.metrics().overloaded.load(SeqCst), 1);
    drop(first);
    reached(&dispatcher.metrics().cancelled, 1).await;

    let mut second = Client::open(&server).await;
    second.expect(&point(10, b'k'), 20).await;
    second.expect(&point(18, b'k'), 20).await;
    assert_eq!(second.expect(&point(10, b'x'), 0).await, [NULL]);
    resume.send(()).unwrap();
    recover(&mut second).await;
    server.shutdown().await.unwrap();
    assert_eq!(calls.load(SeqCst), 1);
    assert_eq!(dispatcher.metrics().uncertain.load(SeqCst), 1);
}

#[tokio::test]
async fn timeout_after_source_dispatch_is_unknown_until_reconciliation() {
    let (pause, arrival, resume) = gate();
    let source = Authority {
        pause: Some(pause),
        ..Authority::default()
    };
    let calls = source.calls.clone();
    let (server, dispatcher, mut client) = start(wide(7), source, Limits::default()).await;
    // Upload time counts even while another ID is in flight.
    client
        .put_frame(1, 0, 0, &request(1, &through(b"x"), 100))
        .await;
    let id = client.submit(&through(b"lost"), 350).await;
    timeout(WAIT, arrival).await.unwrap().unwrap();
    client.abort(id, 7).await;
    client.put_frame(1, 1, 1, &[]).await;
    client.abort(1, 5).await;
    client.expect(&point(10, b'k'), 20).await;
    client.expect(&point(18, b'k'), 20).await;
    resume.send(()).unwrap();
    recover(&mut client).await;
    server.shutdown().await.unwrap();
    assert_eq!(calls.load(SeqCst), 1);
    assert_eq!(dispatcher.metrics().uncertain.load(SeqCst), 1);
}

#[tokio::test]
async fn cancellation_of_a_waiting_write_cannot_dispatch_it_later() {
    let (pause, arrival, resume) = gate();
    let source = Authority {
        pause: Some(pause),
        ..Authority::default()
    };
    let calls = source.calls.clone();
    let limits = Limits {
        workers: 1,
        queue: 1,
        ..Limits::default()
    };
    let (server, dispatcher, mut first) = start(wide(7), source, limits).await;
    let mut second = Client::open(&server).await;
    let id = first.submit(&through(b"ok"), 3000).await;
    timeout(WAIT, arrival).await.unwrap().unwrap();
    let queued = second.submit(&through(b"x"), 3000).await;
    reached(&dispatcher.metrics().submitted, 2).await;
    second.cancel(queued).await;
    second.abort(queued, 7).await;
    resume.send(()).unwrap();
    assert_eq!(first.receive(id, 8).await, (0, vec![NULL], 0));
    assert_cache(&mut second, b"OK").await;
    server.shutdown().await.unwrap();
    assert_eq!(calls.load(SeqCst), 1);
    assert_eq!(dispatcher.metrics().dispatched.load(SeqCst), 2);
    assert_eq!(dispatcher.metrics().uncertain.load(SeqCst), 0);
}

#[tokio::test]
async fn duplicate_running_id_cannot_start_a_second_source_effect() {
    let (pause, arrival, resume) = gate();
    let source = Authority {
        pause: Some(pause),
        ..Authority::default()
    };
    let calls = source.calls.clone();
    let (server, dispatcher, mut client) = start(wide(7), source, Limits::default()).await;
    let id = client.submit(&through(b"ok"), 3000).await;
    timeout(WAIT, arrival).await.unwrap().unwrap();
    client
        .put_frame(id, 0, 0, &request(id, &through(b"x"), 3000))
        .await;
    client.abort(0, 1).await;
    client.transport_ended().await;
    resume.send(()).unwrap();
    server.shutdown().await.unwrap();
    assert_eq!(dispatcher.metrics().dispatched.load(SeqCst), 1);
    assert_eq!(dispatcher.metrics().uncertain.load(SeqCst), 1);
    assert_eq!(calls.load(SeqCst), 1);
}

#[tokio::test]
async fn shutdown_cancels_the_upgraded_peer_then_drains_the_source() {
    let (pause, arrival, resume) = gate();
    let source = Authority {
        pause: Some(pause),
        ..Authority::default()
    };
    let calls = source.calls.clone();
    let (server, dispatcher, mut client) = start(wide(7), source, Limits::default()).await;
    client.submit(&through(b"ok"), 3000).await;
    timeout(WAIT, arrival).await.unwrap().unwrap();
    let closing = tokio::spawn(server.shutdown());
    client.transport_ended().await;
    assert_eq!(dispatcher.metrics().cancelled.load(SeqCst), 1);
    assert!(!closing.is_finished());
    resume.send(()).unwrap();
    timeout(WAIT, closing).await.unwrap().unwrap().unwrap();
    assert_eq!(calls.load(SeqCst), 1);
}

#[tokio::test]
async fn cancelling_a_dispatched_write_cannot_undo_a_late_source_commit() {
    let (pause, arrival, resume) = gate();
    let source = Authority {
        pause: Some(pause),
        ..Authority::default()
    };
    let calls = source.calls.clone();
    let (server, dispatcher, mut client) = start(wide(7), source, Limits::default()).await;
    let id = client.submit(&through(b"ok"), 3000).await;
    timeout(WAIT, arrival).await.unwrap().unwrap();
    client.cancel(id).await;
    client.abort(id, 7).await;
    client.expect(&point(10, b'k'), 20).await;
    resume.send(()).unwrap();
    timeout(WAIT, async {
        loop {
            let (code, payload) = client.rpc(&point(10, b'k')).await;
            if code == 0 {
                let Lookup::Found(record) = lookup(&payload) else {
                    panic!("missing committed result")
                };
                assert_eq!(record.value, b"OK");
                break;
            }
            assert!(matches!(code, 6 | 20));
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    server.shutdown().await.unwrap();
    assert_eq!(calls.load(SeqCst), 1);
    assert_eq!(dispatcher.metrics().uncertain.load(SeqCst), 1);
}

#[tokio::test]
async fn valid_close_echoes_the_code_and_reason_after_cancelling_the_call() {
    let (pause, arrival, resume) = gate();
    let source = Authority {
        pause: Some(pause),
        ..Authority::default()
    };
    let calls = source.calls.clone();
    let (server, dispatcher, mut client) = start(wide(7), source, Limits::default()).await;
    client.submit(&through(b"ok"), 3000).await;
    timeout(WAIT, arrival).await.unwrap().unwrap();
    client.close_with_echo().await;
    assert_eq!(dispatcher.metrics().cancelled.load(SeqCst), 1);
    resume.send(()).unwrap();
    server.shutdown().await.unwrap();
    assert_eq!(calls.load(SeqCst), 1);
}

#[tokio::test]
async fn recovery_across_connections_requires_the_original_logical_mutation_id() {
    let source = Authority::default();
    let calls = source.calls.clone();
    let (server, _, mut first) = start(wide(7), source, Limits::default()).await;
    first.tagged(&through(b"lost"), 3, 7).await;
    first.close_with_echo().await;
    let mut second = Client::open(&server).await;
    // The new connection reuses correlation 1 but lacks the mutation tag.
    second.expect(&point(18, b'k'), 21).await;
    second.tagged(&point(18, b'k'), 2, 21).await;
    second.expect(&point(10, b'k'), 20).await;
    let repair = second.tagged(&point(18, b'k'), 3, 0).await;
    second.expect(&publish(19, &repair, b'x'), 0).await;
    assert_cache(&mut second, b"x").await;
    server.shutdown().await.unwrap();
    assert_eq!(calls.load(SeqCst), 1);
}
