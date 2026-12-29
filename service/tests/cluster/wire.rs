//! Frame independently encoded operations for both transports and direct dispatch.
use super::{
    client::Client,
    common::{NULL, WAIT, credentials, serialize_put},
    model::Farm,
};
use minicbor::{Decoder, Encoder};
use sparsekv::{
    Condition,
    cluster::{Attempt, Capacity, Mode, Mutation, MutationId},
};
use sparsekv_service::{
    Caller, Limits, Server,
    cluster::{Cluster, ClusterOptions},
    protocol::{self, Fault, Reply},
};
use std::{
    num::NonZeroU64,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

pub struct Host {
    pub farm: Arc<Farm>,
    pub cluster: Cluster,
    pub server: Server,
}

impl Host {
    pub async fn start() -> Self {
        Self::with_limits(Limits {
            workers: 2,
            queue: 1,
            ..Limits::default()
        })
        .await
    }

    pub async fn with_limits(limits: Limits) -> Self {
        Self::with_plans(limits, Duration::from_secs(30), 3, 2).await
    }

    pub async fn with_plans(
        limits: Limits,
        lease: Duration,
        plan_slots: usize,
        plans_per_tenant: usize,
    ) -> Self {
        let farm = Arc::new(Farm::new());
        let options = ClusterOptions {
            router: farm.router,
            instance: NonZeroU64::MIN,
            lease,
            plan_slots,
            plans_per_tenant,
            capacity: Capacity {
                per_tenant: 1,
                per_shard: 1,
                total: 3,
            },
        };
        let cluster = Cluster::new(farm.clone(), options, limits).unwrap();
        let server = Server::bind(
            "127.0.0.1:0".parse().unwrap(),
            credentials(),
            cluster.dispatcher(),
        )
        .await
        .unwrap();
        Self {
            farm,
            cluster,
            server,
        }
    }

    pub async fn close(self) {
        self.server.shutdown().await.unwrap();
        assert_eq!(self.cluster.admission().in_flight(), 0);
        assert_eq!(self.cluster.admission().tracked_tenants(), Ok(0));
    }
}

pub fn point(code: u8, key: &[u8]) -> Vec<u8> {
    let mut enc = Encoder::new(Vec::new());
    enc.array(2).unwrap().u8(code).unwrap().bytes(key).unwrap();
    enc.into_writer()
}

pub fn prepare(script: &str) -> Vec<u8> {
    let mut enc = Encoder::new(Vec::new());
    enc.array(2).unwrap().u8(4).unwrap().str(script).unwrap();
    enc.into_writer()
}

pub fn execute(handle: &[u8], keys: &[&[u8]]) -> Vec<u8> {
    let mut enc = Encoder::new([&[0x83, 5][..], handle].concat());
    enc.array(keys.len() as u64).unwrap();
    for key in keys {
        enc.array(2).unwrap().u8(1).unwrap().bytes(key).unwrap();
    }
    enc.into_writer()
}

pub fn release(handle: &[u8]) -> Vec<u8> {
    [&[0x82, 6][..], handle].concat()
}

pub fn operation(mutation: Mutation<'_>) -> Vec<u8> {
    let (put_code, delete_code) = match mutation.mode() {
        Mode::Raw => (2, 3),
        Mode::WriteAside => (23, 24),
        Mode::WriteThrough => (25, 26),
    };
    let mut enc = Encoder::new(Vec::new());
    match mutation {
        Mutation::Put(_, put) => {
            // Reuse the existing independent condition/expiry encoder. Replace
            // the two-byte raw array/opcode prefix, including wider opcodes.
            let raw = serialize_put(put);
            assert_eq!(&raw[..2], &[0x85, 2]);
            enc.array(5).unwrap().u8(put_code).unwrap();
            let mut op = enc.into_writer();
            op.extend_from_slice(&raw[2..]);
            op
        }
        Mutation::Delete(_, delete) => {
            enc.array(3)
                .unwrap()
                .u8(delete_code)
                .unwrap()
                .bytes(delete.key)
                .unwrap();
            match delete.condition {
                Condition::Any => enc.array(1).unwrap().u8(0).unwrap(),
                Condition::Absent => enc.array(1).unwrap().u8(1).unwrap(),
                Condition::Matches(revision) => enc
                    .array(2)
                    .unwrap()
                    .u8(2)
                    .unwrap()
                    .bytes(&revision.to_u128().to_be_bytes())
                    .unwrap(),
            };
            enc.into_writer()
        }
    }
}

pub struct Envelope {
    pub id: u64,
    bytes: Vec<u8>,
}

impl Envelope {
    pub fn read(id: u64, op: &[u8]) -> Self {
        Self::new(id, None, op)
    }

    pub fn write(id: u64, attempt: Attempt<'_>) -> Self {
        Self::new(id, Some(attempt.id), &operation(attempt.mutation))
    }

    pub fn new(id: u64, logical: Option<MutationId>, op: &[u8]) -> Self {
        let mut enc = Encoder::new(Vec::new());
        enc.array(5)
            .unwrap()
            .u8(1)
            .unwrap()
            .u64(id)
            .unwrap()
            .u64(3000)
            .unwrap();
        if let Some(intent) = logical {
            enc.bytes(&intent.encoded().get().to_be_bytes()).unwrap();
        } else {
            enc.null().unwrap();
        }
        let mut bytes = enc.into_writer();
        bytes.extend_from_slice(op);
        Self { id, bytes }
    }

    pub async fn embedded(&self, host: &Host, caller: Caller) -> Result<Reply, Fault> {
        let dispatcher = host.cluster.dispatcher();
        let request = protocol::decode(&self.bytes, dispatcher.limits()).unwrap();
        dispatcher.execute(caller, request, Instant::now()).await
    }

    pub async fn send(&self, client: &mut Client) {
        client.put_frame(self.id, 0, 0, &self.bytes).await;
        client.put_frame(self.id, 1, 1, &[]).await;
    }

    pub async fn ws(&self, client: &mut Client, expected: u8) -> Vec<u8> {
        self.send(client).await;
        let (code, payload, chunks) = client.receive(self.id, 1).await;
        assert_eq!((code, chunks), (expected, 0));
        payload
    }

    pub async fn http(&self, host: &Host, token: char, expected: u8) -> Vec<u8> {
        let addr = host.server.local_addr();
        let raw = timeout(WAIT, async {
            let mut socket = TcpStream::connect(addr).await.unwrap();
            let bearer = token.to_string().repeat(32);
            let head = format!(
                "POST /v1/execute HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {bearer}\r\nContent-Type: application/cbor\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                self.bytes.len()
            );
            socket.write_all(head.as_bytes()).await.unwrap();
            socket.write_all(&self.bytes).await.unwrap();
            let mut raw = Vec::new();
            socket.take(4096).read_to_end(&mut raw).await.unwrap();
            raw
        }).await.unwrap();
        let end = raw
            .windows(4)
            .position(|bytes| bytes == b"\r\n\r\n")
            .unwrap();
        let headers = std::str::from_utf8(&raw[..end]).unwrap();
        let status: u16 = headers
            .split_ascii_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        let bytes = &raw[end + 4..];
        let mut dec = Decoder::new(bytes);
        assert_eq!(dec.array().unwrap(), Some(4));
        assert_eq!(dec.u8().unwrap(), 1);
        assert_eq!(dec.u64().unwrap(), if expected == 3 { 0 } else { self.id });
        assert_eq!(dec.u8().unwrap(), expected);
        let payload = &bytes[dec.position()..];
        let wanted = match expected {
            0 => 200,
            1 | 2 => 400,
            3 => 403,
            6 => 429,
            7 | 10 => 503,
            9 => 500,
            20 | 21 => 409,
            _ => 422,
        };
        assert_eq!(status, wanted);
        if expected != 0 {
            assert_eq!(payload, [NULL]);
        }
        payload.to_vec()
    }
}
