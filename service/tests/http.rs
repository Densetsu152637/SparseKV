//! Real loopback TCP consumer using the same contract fixtures as WebSockets.
mod common;
#[path = "../../tests/common/trace.rs"]
mod trace;

#[path = "http/regressions.rs"]
mod regressions;

use common::*;
use minicbor::{Decoder, Encoder};
use sparsekv::{
    Condition, Expiry, Get, Kv, Lookup, Put, Record, Revision,
    catalog::Value,
    sql::{PlanId, ReadError, ReadOptions},
};
use sparsekv_service::{
    Backend, Call, Credential, Dispatcher, Limits, Local, LocalOptions, Server,
    protocol::{self, Fault, Operation, Reply},
};
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    num::NonZeroU128,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst},
        mpsc,
    },
    time::{Duration, Instant},
};
use tokio::{sync::oneshot, task::spawn_blocking, time::timeout};

async fn start(backend: impl Backend, limits: Limits) -> (Server, Dispatcher, Client) {
    let dispatcher = Dispatcher::new(backend, limits).unwrap();
    let server = Server::bind(
        "127.0.0.1:0".parse().unwrap(),
        credentials(),
        dispatcher.clone(),
    )
    .await
    .unwrap();
    let client = Client(server.local_addr(), b'a');
    (server, dispatcher, client)
}
#[derive(Clone, Copy)]
struct Client(SocketAddr, u8);

struct Packet {
    status: u16,
    id: u64,
    code: u8,
    payload: Vec<u8>,
}

fn body(op: &[u8], millis: u64) -> Vec<u8> {
    let mut out = Encoder::new(Vec::new());
    out.array(5)
        .unwrap()
        .u8(1)
        .unwrap()
        .u8(9)
        .unwrap()
        .u64(millis)
        .unwrap()
        .null()
        .unwrap();
    let mut bytes = out.into_writer();
    bytes.extend_from_slice(op);
    bytes
}

impl Client {
    fn keys(self) -> impl Kv {
        Keys(move |op: &[u8]| {
            let packet = self.rpc(op);
            (packet.code, packet.payload)
        })
    }
    fn headers(self) -> String {
        format!(
            "Host: {}\r\nAuthorization: Bearer {}\r\n",
            self.0,
            char::from(self.1).to_string().repeat(32)
        )
    }

    fn connect(self) -> TcpStream {
        let stream = TcpStream::connect_timeout(&self.0, WAIT).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        stream.set_write_timeout(Some(WAIT)).unwrap();
        stream
    }

    fn send(self, path: &str, headers: &str, body: &[u8]) -> TcpStream {
        let mut stream = self.connect();
        let line = format!(
            "POST {path} HTTP/1.1\r\n{headers}Content-Type: application/cbor\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let mut request = line.into_bytes();
        request.extend_from_slice(body);
        stream.write_all(&request).unwrap();
        stream
    }

    fn request(self, path: &str, headers: &str, body: &[u8]) -> Packet {
        let mut stream = self.send(path, headers, body);
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).unwrap();
        let split = raw.windows(4).position(|b| b == b"\r\n\r\n").unwrap();
        let head = std::str::from_utf8(&raw[..split]).unwrap();
        let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
        assert!(head.to_lowercase().contains("cache-control: no-store"));
        let bytes = &raw[split + 4..];
        let mut decoder = Decoder::new(bytes);
        assert_eq!(decoder.array().unwrap(), Some(4));
        assert_eq!(decoder.u8().unwrap(), 1);
        let id = decoder.u64().unwrap();
        let code = decoder.u8().unwrap();
        let payload = bytes[decoder.position()..].to_vec();
        if code != 0 {
            // A one-byte payload rules out echoes of secrets, data and source errors.
            assert_eq!(payload, [NULL]);
            assert!(status >= 400);
        } else {
            assert_eq!(status, 200);
        }
        Packet {
            status,
            id,
            code,
            payload,
        }
    }

    fn rpc(self, op: &[u8]) -> Packet {
        let response = self.request("/v1/execute", &self.headers(), &body(op, 3000));
        assert_eq!(response.id, 9);
        response
    }

    fn expect(self, op: &[u8], code: u8) -> Vec<u8> {
        let packet = self.rpc(op);
        assert_eq!(packet.code, code);
        packet.payload
    }

    fn handle(self, op: &[u8]) -> Vec<u8> {
        let payload = self.expect(op, 0);
        assert_eq!(payload[0], 0x50);
        assert_eq!(payload.len(), 17);
        payload
    }
}

#[tokio::test]
async fn loopback_replays_the_public_key_trace() {
    let clock = Arc::new(AtomicU64::new(0));
    let backend = local(
        Store::new(7, clock.clone()),
        Authority::default(),
        options(),
    );
    let (server, dispatcher, client) = start(backend, Limits::default()).await;
    spawn_blocking(move || trace::replay(&mut client.keys(), |now| clock.store(now, SeqCst)))
        .await
        .unwrap();
    assert!(dispatcher.metrics().completed.load(SeqCst) > 10);
    assert!(dispatcher.metrics().response_bytes.load(SeqCst) > 100);
    server.shutdown().await.unwrap();
    assert!(TcpStream::connect(client.0).is_err());
}

fn assert_cache(client: Client, expected: &[u8]) {
    let Lookup::Found(record) = lookup(&client.expect(&point(10, b'k'), 0)) else {
        panic!("expected a hit")
    };
    assert_eq!(record.value, expected);
}

#[tokio::test]
async fn plans_are_typed_bounded_and_caller_scoped() {
    let store = Store::new(7, Arc::default());
    let releases = store.releases.clone();
    let backend = local(
        store,
        Authority::default(),
        LocalOptions {
            slots: 1,
            ..options()
        },
    );
    let mut limits = Limits::default();
    limits.read.max_output_bytes = 3;
    let (server, _, client) = start(backend, limits).await;
    spawn_blocking(move || {
        let _ = client.keys().put(Put::new(b"k", b"\xff\0")).unwrap();
        let plan = client.handle(&prepare());
        client.expect(&prepare(), 6);
        let query = bind(&plan, 1, b'k');
        Client(client.0, b'b').expect(&query, 21);
        Client(client.0, b'c').expect(&query, 3);
        client.expect(&bind(&plan, 7, b'k'), 25);
        assert_eq!(
            client.expect(&query, 0),
            [0x81, 0x81, 0x82, 1, 0x42, 0xff, 0]
        );
        assert_eq!(client.expect(&bind(&plan, 1, b'z'), 0), [0x80]);
        let _ = client.keys().put(Put::new(b"k", b"long")).unwrap();
        client.expect(&query, 27);
        let release = [&[0x82, 6][..], &plan].concat();
        Client(client.0, b'b').expect(&release, 21);
        client.expect(&release, 0);
        client.expect(&query, 21);
        client.expect(&release, 21);
        client.handle(&prepare());
    })
    .await
    .unwrap();
    assert_eq!(releases.load(SeqCst), 1);
    server.shutdown().await.unwrap();
    assert_eq!(releases.load(SeqCst), 2);
}

#[tokio::test]
async fn fills_and_writes_are_single_use_and_never_expose_the_raw_store() {
    let source = Authority::default();
    let calls = source.calls.clone();
    let backend = local(Store::new(7, Arc::default()), source, options());
    let (server, _, client) = start(backend, Limits::default()).await;
    spawn_blocking(move || {
        let _ = client.keys().put(Put::new(b"k", b"raw")).unwrap();
        let fill = client.expect(&point(11, b'k'), 0);
        assert_eq!((fill[0], fill[18]), (0x82, NULL));
        let token = &fill[1..18];
        let complete = [&[0x85, 12, 0x41, b'k'][..], token, &[0x41, b'v', 0x81, 0]].concat();
        Client(client.0, b'b').expect(&complete, 21);
        client.expect(&complete, 0);
        client.expect(&complete, 21);
        assert_cache(client, b"v");
        let fill = client.expect(&point(11, b'k'), 0);
        client.expect(&ticket(13, b'k', &fill[1..18]), 0);
        let hold = client.handle(&point(14, b'k'));
        client.expect(&point(10, b'k'), 20);
        client.expect(&ticket(15, b'x', &hold), 21);
        Client(client.0, b'b').expect(&ticket(15, b'k', &hold), 21);
        client.expect(&publish(16, &hold, b'q'), 0);
        assert_cache(client, b"q");
        client.expect(&ticket(15, b'k', &hold), 21);
        let reject = client.handle(&point(14, b'k'));
        client.expect(&ticket(15, b'k', &reject), 0);
        client.expect(&through(b"ok"), 0);
        assert_cache(client, b"OK");
        client.expect(&through(b"no"), 22);
        assert_cache(client, b"OK");
        client.expect(&point(21, b'k'), 0);
        assert_eq!(client.expect(&point(10, b'k'), 0), [NULL]);
        let Lookup::Found(record) = client.keys().get(Get::new(b"k")).unwrap() else {
            panic!()
        };
        assert_eq!(record.value, b"raw");
    })
    .await
    .unwrap();
    assert_eq!(calls.load(SeqCst), 3);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn lost_ack_and_failed_publication_require_a_fresh_settled_generation() {
    let source = Authority::default();
    let calls = source.calls.clone();
    let backend = local(Store::new(7, Arc::default()), source, options());
    let (server, _, client) = start(backend, Limits::default()).await;
    spawn_blocking(move || {
        client.expect(&through(b"ok"), 0);
        for (value, code) in [(b"lost".as_slice(), 7), (b"big", 23)] {
            client.expect(&through(value), code);
            client.expect(&point(10, b'k'), 20);
            client.expect(&through(b"ok"), 20);
            client.expect(&point(22, b'k'), 20);
            Client(client.0, b'b').expect(&point(18, b'k'), 21);
            assert_eq!(client.expect(&point(10, b'x'), 0), [NULL]);
            let stale = client.handle(&point(18, b'k'));
            let current = client.handle(&point(18, b'k'));
            client.expect(&publish(19, &stale, b'a'), 21);
            client.expect(&point(10, b'k'), 20);
            client.expect(&publish(19, &current, b'b'), 0);
            client.expect(&publish(19, &current, b'a'), 21);
            assert_cache(client, b"b");
        }
        let write = client.handle(&point(14, b'k'));
        client.expect(&ticket(17, b'k', &write), 0);
        let repair = client.handle(&point(18, b'k'));
        client.expect(&publish(16, &write, b't'), 21);
        client.expect(&ticket(15, b'k', &write), 21);
        client.expect(&point(10, b'k'), 20);
        client.expect(&publish(19, &repair, b'f'), 0);
        assert_cache(client, b"f");
    })
    .await
    .unwrap();
    assert_eq!(calls.load(SeqCst), 3);
    server.shutdown().await.unwrap();
}
#[test]
fn embedded_consumer_shares_the_read_budget_and_both_cache_modes() {
    use protocol::{CacheOp, Publication};
    let adapter = local(
        Store::new(7, Arc::default()),
        Authority::default(),
        options(),
    );
    let cancelled = AtomicBool::new(false);
    let invoke = |operation| {
        adapter.execute(Call {
            caller: caller(1, 1),
            id: 9,
            mutation_id: None,
            operation,
            controls: ReadOptions {
                limits: Limits::default().read,
                deadline: Instant::now() + WAIT,
                cancelled: &cancelled,
            },
        })
    };
    let key = || b"k".to_vec();
    let cache = |op| invoke(Operation::Cache(op));
    let Reply::Handle(write) = cache(CacheOp::BeginWrite(key())).unwrap() else {
        panic!()
    };
    cache(CacheOp::Confirm(
        key(),
        write,
        Publication::Refresh(b"v".to_vec(), Expiry::Never),
    ))
    .unwrap();
    let Reply::Lookup(Lookup::Found(record)) = cache(CacheOp::Get(key())).unwrap() else {
        panic!()
    };
    assert_eq!(record.value, b"v");
    assert!(matches!(
        cache(CacheOp::PutThrough(key(), b"lost".to_vec())),
        Err(Fault::Unknown)
    ));
    assert!(matches!(cache(CacheOp::Get(key())), Err(Fault::Fenced)));
    let Reply::Handle(repair) = cache(CacheOp::Recover(key())).unwrap() else {
        panic!()
    };
    cache(CacheOp::Reconcile(key(), repair, Publication::Delete)).unwrap();
    cache(CacheOp::PutThrough(key(), b"ok".to_vec())).unwrap();
    let Reply::Lookup(Lookup::Found(record)) = cache(CacheOp::Get(key())).unwrap() else {
        panic!()
    };
    assert_eq!(record.value, b"OK");

    invoke(Operation::Put(
        key(),
        vec![255],
        Condition::Any,
        Expiry::Never,
    ))
    .unwrap();
    let Reply::Handle(plan) = invoke(Operation::Prepare(SELECT.into())).unwrap() else {
        panic!()
    };
    let query = || Operation::Execute(plan, vec![Value::Binary(key())]);
    let Reply::Rows(result) = invoke(query()).unwrap() else {
        panic!()
    };
    assert_eq!(result.rows(), [vec![Value::Binary(vec![255])]]);
    cancelled.store(true, SeqCst);
    assert!(matches!(invoke(query()), Err(Fault::Cancelled)));
    cancelled.store(false, SeqCst);
    invoke(Operation::Release(plan)).unwrap();
}

#[tokio::test]
async fn abandoned_lease_frees_a_slot_but_never_releases_a_write() {
    let config = LocalOptions {
        slots: 2,
        lease: Duration::from_millis(30),
        ..options()
    };
    let backend = local(Store::new(7, Arc::default()), Authority::default(), config);
    let (server, _, client) = start(backend, Limits::default()).await;
    let (write, fill) = spawn_blocking(move || {
        let write = client.handle(&point(14, b'k'));
        let fill = client.expect(&point(11, b'a'), 0);
        (write, fill)
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(75)).await;
    spawn_blocking(move || {
        client.expect(&ticket(13, b'a', &fill[1..18]), 21);
        client.expect(&ticket(15, b'k', &write), 21);
        client.expect(&point(10, b'k'), 20);
        client.expect(&point(11, b'b'), 0);
        client.handle(&point(18, b'k'));
    })
    .await
    .unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn startup_requires_private_bind_and_unambiguous_credentials() {
    let backend = local(
        Store::new(7, Arc::default()),
        Authority::default(),
        options(),
    );
    let dispatcher = Dispatcher::new(backend, Limits::default()).unwrap();
    let bind = "127.0.0.1:0".parse().unwrap();
    assert!(Credential::new(caller(1, 1), b"").is_err());
    assert!(Credential::new(caller(1, 1), &[b' '; 32]).is_err());
    assert!(
        Server::bind(bind, vec![], dispatcher.clone())
            .await
            .is_err()
    );
    let mut duplicate = credentials();
    duplicate.push(Credential::new(caller(3, 4), &[b'a'; 32]).unwrap());
    assert!(
        Server::bind(bind, duplicate, dispatcher.clone())
            .await
            .is_err()
    );
    let public = "0.0.0.0:0".parse().unwrap();
    assert!(
        Server::bind(public, credentials(), dispatcher.clone())
            .await
            .is_err()
    );
    let server = Server::bind(bind, credentials(), dispatcher).await.unwrap();
    assert_ne!(server.local_addr().port(), 0);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn exact_authority_and_origin_policy_precede_both_reads_and_writes() {
    let backend = local(
        Store::new(7, Arc::default()),
        Authority::default(),
        options(),
    );
    let (server, dispatcher, client) = start(backend, Limits::default()).await;
    spawn_blocking(move || {
        let headers = client.headers();
        let path = "/v1/execute";
        for op in [point(1, b'k'), serialize_put(Put::new(b"k", b"data"))] {
            let bytes = body(&op, 1000);
            let bad = [
                format!("Host: {}\r\n", client.0),
                Client(client.0, b'z').headers(),
                headers.replace(&client.0.to_string(), "localhost"),
                headers.replace(&client.0.to_string(), "bad host"),
                format!("{headers}Origin: null\r\n"),
                format!("{headers}Origin: http://{}\r\n", client.0),
                format!("{headers}Origin: invalid\r\n"),
                format!("{headers}Authorization: Bearer duplicate\r\n"),
            ];
            for value in bad {
                let answer = client.request(path, &value, &bytes);
                assert_eq!((answer.status, answer.id, answer.code), (403, 0, 3));
            }
            let answer = client.request("/v1/execute?x=private", &headers, &bytes);
            assert_eq!((answer.status, answer.id, answer.code), (403, 0, 3));
        }
    })
    .await
    .unwrap();
    assert_eq!(dispatcher.metrics().dispatched.load(SeqCst), 0);
    assert_eq!(dispatcher.metrics().refused.load(SeqCst), 18);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn bad_frames_and_durations_cannot_reach_a_mutation() {
    let backend = local(
        Store::new(7, Arc::default()),
        Authority::default(),
        options(),
    );
    let limits = Limits {
        request_bytes: 96,
        key_bytes: 1,
        value_bytes: 3,
        ..Limits::default()
    };
    let (server, dispatcher, client) = start(backend, limits).await;
    spawn_blocking(move || {
        let op = through(b"ok");
        let mut newer = body(&op, 50);
        newer[1] = 2;
        let mut trailing = body(&op, 50);
        trailing.push(0);
        let mut indefinite = body(&op, 50);
        indefinite[0] = 0x9f;
        let huge = [0x9b, 255, 255, 255, 255, 255, 255, 255, 255];
        for (bytes, code) in [
            (newer, 2),
            (trailing, 1),
            (indefinite, 1),
            (body(&huge, 50), 1),
            (body(&op, 0), 5),
            (body(&op, u64::MAX), 4),
            (body(&through(b"data"), 50), 4),
            (body(&[0x82, 14, 0x42, 1, 2], 50), 4),
            (body(&[0x82, 14, 0x40], 50), 11),
            (
                body(
                    &[
                        0x83, 20, 0x41, 1, 0x5b, 255, 255, 255, 255, 255, 255, 255, 255,
                    ],
                    50,
                ),
                1,
            ),
            (body(&through(&[0; 110]), 50), 4),
        ] {
            assert_eq!(
                client
                    .request("/v1/execute", &client.headers(), &bytes)
                    .code,
                code
            );
        }
    })
    .await
    .unwrap();
    assert_eq!(dispatcher.metrics().dispatched.load(SeqCst), 0);
    server.shutdown().await.unwrap();
}
type Event = (u128, u128, u64, Option<u128>);

#[derive(Clone)]
struct Probe {
    pause: Arc<std::sync::Mutex<Option<Gate>>>,
    events: Arc<std::sync::Mutex<Vec<Event>>>,
}

impl Probe {
    fn new(pause: Option<Gate>) -> Self {
        Self {
            pause: Arc::new(std::sync::Mutex::new(pause)),
            events: Arc::default(),
        }
    }
}

impl Backend for Probe {
    fn execute(&self, call: Call<'_>) -> Result<Reply, Fault> {
        self.events.lock().unwrap().push((
            call.caller.tenant.get(),
            call.caller.principal.get(),
            call.id,
            call.mutation_id.map(NonZeroU128::get),
        ));
        let gate = self.pause.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.wait();
        }
        if let Operation::Get(key) = call.operation {
            if key == b"r" {
                return Ok(Reply::Lookup(Lookup::Found(Record {
                    value: vec![255; 1024],
                    revision: Revision::new(1, 1).unwrap(),
                    expires_at: None,
                })));
            }
            return Ok(Reply::Lookup(Lookup::Missing));
        }
        Ok(Reply::Done)
    }
}

#[tokio::test]
async fn trusted_identity_and_logical_id_are_distinct_from_correlation() {
    let backend = Probe::new(None);
    let (server, _, client) = start(
        backend.clone(),
        Limits {
            response_bytes: 64,
            ..Limits::default()
        },
    )
    .await;
    spawn_blocking(move || {
        for id in [1, 2] {
            let mut request = vec![0x85, 1, id, 0x19, 3, 232, 0x50];
            request.extend_from_slice(&[9; 16]);
            request.extend(through(b"ok"));
            let response = client.request("/v1/execute", &client.headers(), &request);
            assert_eq!((response.id, response.code), (u64::from(id), 0));
        }
        let write = body(&through(b"ok"), 1000);
        let mut invalid = write[..6].to_vec();
        invalid.push(0x50);
        invalid.extend([0; 16]);
        invalid.extend(through(b"ok"));
        assert_eq!(
            client
                .request("/v1/execute", &client.headers(), &invalid)
                .code,
            1
        );
        let response = Client(client.0, b'b').rpc(&point(1, b'r'));
        assert_eq!((response.status, response.id, response.code), (500, 9, 9));
    })
    .await
    .unwrap();
    let logical = Some(u128::from_be_bytes([9; 16]));
    assert_eq!(
        *backend.events.lock().unwrap(),
        [(1, 1, 1, logical), (1, 1, 2, logical), (1, 2, 9, None)]
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn queue_saturation_and_expiry_never_dispatch_a_waiting_write() {
    let (pause, arrival, resume) = gate();
    let backend = Probe::new(Some(pause));
    let limits = Limits {
        workers: 1,
        queue: 1,
        ..Limits::default()
    };
    let (server, dispatcher, client) = start(backend.clone(), limits).await;
    let running = spawn_blocking(move || client.expect(&point(1, b'k'), 0));
    timeout(WAIT, arrival).await.unwrap().unwrap();
    // Poll exactly once to occupy the waiting slot before the overflow
    // request. Queue capacity and queue expiry have independent witnesses.
    let waiting = protocol::decode(&body(&through(b"ok"), 5000), dispatcher.limits()).unwrap();
    let mut queued = Box::pin(dispatcher.execute(caller(1, 1), waiting, Instant::now()));
    assert!(
        queued
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    let third = spawn_blocking(move || client.rpc(&through(b"no")))
        .await
        .unwrap();
    assert_eq!((third.status, third.code), (429, 6));
    drop(queued);
    assert_eq!(dispatcher.metrics().cancelled.load(SeqCst), 1);
    let expired = spawn_blocking(move || {
        client.request("/v1/execute", &client.headers(), &body(&through(b"ok"), 60))
    })
    .await
    .unwrap();
    assert_eq!((expired.status, expired.code), (408, 5));
    resume.send(()).unwrap();
    running.await.unwrap();
    server.shutdown().await.unwrap();
    assert_eq!(backend.events.lock().unwrap().len(), 1);
    assert_eq!(dispatcher.metrics().dispatched.load(SeqCst), 1);
    assert_eq!(dispatcher.metrics().failed.load(SeqCst), 2);
}

#[tokio::test]
async fn dispatched_timeout_keeps_the_source_fenced_and_other_keys_progress() {
    let (pause, arrival, resume) = gate();
    let calls = Arc::new(AtomicUsize::new(0));
    let source = Authority {
        calls: calls.clone(),
        pause: Some(pause),
    };
    let backend = local(Store::new(7, Arc::default()), source, options());
    let (server, dispatcher, client) = start(backend, Limits::default()).await;
    let pending = spawn_blocking(move || {
        client.request(
            "/v1/execute",
            &client.headers(),
            &body(&through(b"lost"), 350),
        )
    });
    timeout(WAIT, arrival).await.unwrap().unwrap();
    let uncertain = pending.await.unwrap();
    assert_eq!((uncertain.status, uncertain.code), (503, 7));
    spawn_blocking(move || {
        client.expect(&point(10, b'k'), 20);
        client.expect(&point(18, b'k'), 20);
        assert_eq!(client.expect(&point(10, b'x'), 0), [NULL]);
    })
    .await
    .unwrap();
    resume.send(()).unwrap();
    spawn_blocking(move || {
        let until = Instant::now() + WAIT;
        let handle = loop {
            let response = client.rpc(&point(18, b'k'));
            if response.code == 0 {
                break response.payload;
            }
            assert!(matches!(response.code, 6 | 20) && Instant::now() < until);
            std::thread::yield_now();
        };
        client.expect(&point(10, b'k'), 20);
        client.expect(&publish(19, &handle, b'x'), 0);
        client.expect(&publish(19, &handle, b'q'), 21);
        assert_cache(client, b"x");
    })
    .await
    .unwrap();
    server.shutdown().await.unwrap();
    assert_eq!(calls.load(SeqCst), 1);
    assert_eq!(dispatcher.metrics().uncertain.load(SeqCst), 1);
}
struct Cancellable {
    entered: std::sync::Mutex<Option<oneshot::Sender<()>>>,
    stopped: Arc<AtomicBool>,
}

impl Backend for Cancellable {
    fn execute(&self, call: Call<'_>) -> Result<Reply, Fault> {
        self.entered
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .send(())
            .unwrap();
        loop {
            if let Err(error) = call.controls.check() {
                self.stopped.store(error == ReadError::Cancelled, SeqCst);
                return Err(error.into());
            }
            std::thread::park_timeout(Duration::from_millis(1));
        }
    }
}

#[tokio::test]
async fn shutdown_cancels_readers_and_joins_the_backend() {
    let (entered, arrival) = oneshot::channel();
    let stopped = Arc::new(AtomicBool::new(false));
    let backend = Cancellable {
        entered: std::sync::Mutex::new(Some(entered)),
        stopped: stopped.clone(),
    };
    let (server, dispatcher, client) = start(backend, Limits::default()).await;
    let stream = spawn_blocking(move || {
        client.send(
            "/v1/execute",
            &client.headers(),
            &body(&point(1, b'k'), 5000),
        )
    })
    .await
    .unwrap();
    timeout(WAIT, arrival).await.unwrap().unwrap();
    timeout(WAIT, server.shutdown()).await.unwrap().unwrap();
    assert!(stopped.load(SeqCst));
    assert_eq!(dispatcher.metrics().cancelled.load(SeqCst), 1);
    drop(stream);
}

fn stall_body(client: Client) -> TcpStream {
    let mut stream = client.connect();
    let headers = client.headers();
    write!(stream,"POST /v1/execute HTTP/1.1\r\n{headers}Content-Length: 80\r\nContent-Type: application/cbor\r\nExpect: 100-continue\r\n\r\n").unwrap();
    let mut status = [0; 12];
    stream.read_exact(&mut status).unwrap();
    assert_eq!(&status, b"HTTP/1.1 100");
    stream
}

#[tokio::test]
async fn slow_body_cannot_block_an_admitted_peer_or_exceed_socket_capacity() {
    let (server, dispatcher, client) = start(
        Probe::new(None),
        Limits {
            connections: 2,
            ..Limits::default()
        },
    )
    .await;
    spawn_blocking(move || {
        let first = stall_body(client);
        assert_eq!(client.expect(&point(1, b'k'), 0), [NULL]);
        let second = stall_body(client);
        let mut overflow = client.connect();
        let mut byte = [0];
        match overflow.read(&mut byte) {
            Ok(0) => {}
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            other => panic!("excess client was retained: {other:?}"),
        }
        drop((first, second));
    })
    .await
    .unwrap();
    server.shutdown().await.unwrap();
    assert_eq!(dispatcher.metrics().overloaded.load(SeqCst), 1);
    assert_eq!(dispatcher.metrics().dispatched.load(SeqCst), 1);
}
