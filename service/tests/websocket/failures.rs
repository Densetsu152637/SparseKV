use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::Message;

async fn refused(server: &Server, target: &str, headers: &str, status: u16, code: u8) {
    let request = format!(
        "GET {target} HTTP/1.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Key: MDEyMzQ1Njc4OUFCQ0RFRg==\r\nSec-WebSocket-Version: 13\r\n{headers}\r\n"
    );
    let mut bytes = Vec::new();
    timeout(WAIT, async {
        let mut tcp = tokio::net::TcpStream::connect(server.local_addr())
            .await
            .unwrap();
        tcp.write_all(request.as_bytes()).await.unwrap();
        tcp.read_to_end(&mut bytes).await.unwrap();
    })
    .await
    .unwrap();
    let split = bytes
        .windows(4)
        .position(|slice| slice == b"\r\n\r\n")
        .unwrap();
    let head = std::str::from_utf8(&bytes[..split]).unwrap();
    assert!(head.starts_with(&format!("HTTP/1.1 {status} ")));
    assert!(
        head.to_ascii_lowercase()
            .contains("cache-control: no-store")
    );
    assert_eq!(&bytes[split + 4..], &[0x84, 1, 0, code, NULL]);
}

#[tokio::test]
async fn host_origin_and_bearer_precede_subprotocol_and_upgrade() {
    let (server, dispatcher, _) = start(wide(7), Authority::default(), Limits::default()).await;
    let host = format!("Host: {}\r\n", server.local_addr());
    let auth = format!("Authorization: Bearer {}\r\n", "a".repeat(32));
    let protocol = "Sec-WebSocket-Protocol: sparsekv.v1\r\n";
    let valid = format!("{host}{auth}{protocol}");
    for headers in [
        format!("{host}{protocol}"),
        format!("{valid}{auth}"),
        format!("{valid}Origin: null\r\n"),
        format!("{valid}Origin: https://example.invalid\r\n"),
        format!("Host: localhost\r\n{auth}{protocol}"),
        format!(
            "{host}Authorization: Bearer {}\r\n{protocol}",
            "x".repeat(32)
        ),
        host.clone(),
    ] {
        refused(&server, "/v1/stream", &headers, 403, 3).await;
    }
    refused(&server, "/v1/stream?x", &valid, 403, 3).await;
    for headers in [
        format!("{host}{auth}"),
        format!("{host}{auth}Sec-WebSocket-Protocol: sparsekv.v2\r\n"),
        format!("{valid}{protocol}"),
    ] {
        refused(&server, "/v1/stream", &headers, 400, 2).await;
    }
    let duplicate = format!("{valid}Sec-WebSocket-Key: invalid\r\n");
    refused(&server, "/v1/stream", &duplicate, 400, 1).await;
    assert_eq!(dispatcher.metrics().submitted.load(SeqCst), 0);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_envelopes_and_text_terminate_without_dispatch_or_echo() {
    let (server, dispatcher, _) = start(wide(7), Authority::default(), Limits::default()).await;
    let mut version = frame(1, 0, 0, &request(1, &through(b"ok"), 3000));
    version[1] = 2;
    let mut trailing = frame(1, 0, 0, &request(1, &through(b"ok"), 3000));
    trailing.push(0);
    for (message, code) in [
        (Message::text("private synthetic bytes"), 1),
        (Message::binary(version), 2),
        (Message::binary(trailing), 1),
        (Message::binary([0x9f, 1, 0xff].to_vec()), 1),
        (Message::binary(frame(1, 0, 0, &[])), 1),
        (Message::binary(frame(0, 0, 0, &[1])), 1),
        (Message::binary(frame(1, 3, 1, &[9])), 1),
        (Message::binary(frame(1, 0, 0, &vec![1; CHUNK + 1])), 4),
    ] {
        let mut client = Client::open(&server).await;
        client.send(message).await;
        client.abort(0, code).await;
        client.transport_ended().await;
    }
    assert_eq!(dispatcher.metrics().submitted.load(SeqCst), 0);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn truncated_duplicated_or_out_of_order_input_never_mutates() {
    let source = Authority::default();
    let calls = source.calls.clone();
    let (server, dispatcher, mut client) = start(wide(7), source, Limits::default()).await;
    let op = through(b"ok");
    let bytes = request(1, &op, 3000);
    client.put_frame(1, 0, 0, &bytes[..5]).await;
    client.put_frame(1, 0, 0, &bytes).await;
    client.abort(1, 1).await;

    let bytes = request(2, &op, 3000);
    client.put_frame(2, 0, 0, &bytes[..5]).await;
    client.put_frame(2, 0, 2, &bytes[5..]).await;
    client.abort(2, 1).await;

    let bytes = request(3, &op, 3000);
    client.put_frame(3, 0, 0, &bytes[..bytes.len() - 1]).await;
    client.put_frame(3, 1, 1, &[]).await;
    client.abort(3, 1).await;

    client.put_frame(4, 0, 0, &request(4, &op, 3000)).await;
    client.put_frame(4, 1, 2, &[]).await;
    client.abort(4, 1).await;
    client.put_frame(5, 0, 0, &request(6, &op, 3000)).await;
    client.put_frame(5, 1, 1, &[]).await;
    client.abort(5, 1).await;
    let mut bytes = request(6, &op, 3000);
    bytes[1] = 2;
    client.put_frame(6, 0, 0, &bytes).await;
    client.put_frame(6, 1, 1, &[]).await;
    client.abort(6, 2).await;

    client.put_frame(7, 0, 0, &request(7, &op, 3000)).await;
    drop(client);
    server.shutdown().await.unwrap();
    assert_eq!(dispatcher.metrics().submitted.load(SeqCst), 0);
    assert_eq!(calls.load(SeqCst), 0);
}

#[tokio::test]
async fn aggregate_limit_is_inclusive_and_reusing_a_terminal_id_cannot_repeat_a_write() {
    let source = Authority::default();
    let calls = source.calls.clone();
    let op = through(&vec![b'a'; CHUNK + 19]);
    let limits = Limits {
        request_bytes: request(1, &op, 3000).len(),
        ..Limits::default()
    };
    let (server, dispatcher, mut client) = start(wide(7), source, limits).await;
    let too_large = request(1, &through(&vec![b'z'; CHUNK + 20]), 3000);
    assert_eq!(too_large.len(), limits.request_bytes + 1);
    client.put_frame(1, 0, 0, &too_large[..CHUNK]).await;
    client.put_frame(1, 0, 1, &too_large[CHUNK..]).await;
    client.abort(1, 4).await;
    assert_eq!(dispatcher.metrics().submitted.load(SeqCst), 0);
    client.expect(&op, 0).await;
    assert_cache(&mut client, &vec![b'A'; CHUNK + 19]).await;
    client
        .put_frame(2, 0, 0, &request(2, &through(b"x"), 3000))
        .await;
    client.abort(0, 1).await;
    client.transport_ended().await;
    server.shutdown().await.unwrap();
    assert_eq!(calls.load(SeqCst), 1);
}

#[tokio::test]
async fn retained_upload_bytes_and_chunk_count_are_bounded_separately() {
    let limits = Limits {
        request_bytes: 64,
        ..Limits::default()
    };
    let (server, dispatcher, mut client) = start(wide(7), Authority::default(), limits).await;
    client.put_frame(1, 0, 0, &[1; 33]).await;
    client.put_frame(2, 0, 0, &[2; 32]).await;
    client.abort(2, 4).await;
    client.cancel(1).await;
    client.abort(1, 8).await;
    for seq in 0..17 {
        client.put_frame(3, 0, seq, &[1]).await;
    }
    client.abort(3, 4).await;
    assert_eq!(dispatcher.metrics().submitted.load(SeqCst), 0);
    client.expect(&point(1, b'k'), 0).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn excessive_websocket_length_is_rejected_before_the_payload() {
    let (server, dispatcher, mut client) =
        start(wide(7), Authority::default(), Limits::default()).await;
    client.declare_oversized_frame().await;
    client.abort(0, 4).await;
    client.transport_ended().await;
    server.shutdown().await.unwrap();
    assert_eq!(dispatcher.metrics().submitted.load(SeqCst), 0);
}

#[tokio::test]
async fn a_skipped_credit_cannot_release_another_chunk() {
    let (server, _, mut client) = start(wide(7), Authority::default(), Limits::default()).await;
    client
        .expect(&serialize_put(Put::new(b"k", &vec![1; CHUNK * 2])), 0)
        .await;
    let id = client.submit(&point(1, b'k'), 3000).await;
    assert_eq!(client.read(id, 0).await.0, 4);
    client.put_frame(id, 3, 2, &[2]).await;
    client.abort(0, 1).await;
    client.transport_ended().await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn sixty_fifth_byte_rejects_only_one_upload_and_discards_its_pipelined_tail() {
    let limits = Limits {
        request_bytes: 64,
        ..Limits::default()
    };
    let source = Authority::default();
    let calls = source.calls.clone();
    let (server, dispatcher, mut client) = start(wide(7), source, limits).await;
    let sibling = request(1, &through(b"ok"), 3000);
    let rejected = request(2, &through(&[b'z'; 45]), 3000);
    let fits = 64 - sibling.len();
    assert!(rejected.len() > fits + 1 && rejected.len() <= 64);
    client.put_frame(1, 0, 0, &sibling).await;
    client.put_frame(2, 0, 0, &rejected[..fits]).await;
    client.put_frame(2, 0, 1, &rejected[fits..fits + 1]).await;
    client.put_frame(2, 0, 2, &rejected[fits + 1..]).await;
    client.put_frame(2, 1, 3, &[]).await;
    client.put_frame(1, 1, 1, &[]).await;
    client.abort(2, 4).await;
    assert_eq!(client.receive(1, 8).await, (0, vec![NULL], 0));
    assert_cache(&mut client, b"OK").await;
    assert_eq!(dispatcher.metrics().refused.load(SeqCst), 1);
    assert_eq!(dispatcher.metrics().dispatched.load(SeqCst), 2);
    server.shutdown().await.unwrap();
    assert_eq!(calls.load(SeqCst), 1);
}

#[tokio::test]
async fn busy_upload_discards_data_and_end_without_invalidating_a_sibling() {
    let source = Authority::default();
    let calls = source.calls.clone();
    let (server, dispatcher, mut client) = start(wide(7), source, Limits::default()).await;
    for id in 1..=4 {
        client
            .put_frame(id, 0, 0, &request(id, &through(b"ok"), 3000))
            .await;
    }
    let rejected = request(5, &through(b"x"), 3000);
    client.put_frame(5, 0, 0, &rejected[..4]).await;
    client.put_frame(5, 0, 1, &rejected[4..]).await;
    client.put_frame(5, 1, 2, &[]).await;
    client.put_frame(1, 1, 1, &[]).await;
    client.abort(5, 6).await;
    assert_eq!(client.receive(1, 8).await, (0, vec![NULL], 0));
    assert_cache(&mut client, b"OK").await;
    // The discarded ID is terminal even once a slot is available.
    client.put_frame(5, 0, 0, &rejected).await;
    client.abort(0, 1).await;
    client.transport_ended().await;
    assert_eq!(dispatcher.metrics().dispatched.load(SeqCst), 2);
    server.shutdown().await.unwrap();
    assert_eq!(calls.load(SeqCst), 1);
}
