//! Independent loopback client. No server codec is used to construct or check
//! bytes, including the terminal flag and credit sequence.
use super::common::{NULL, WAIT};
use axum::http::{HeaderValue, header};
use futures_util::{SinkExt, StreamExt};
use minicbor::{Decoder, Encoder};
use sparsekv_service::Server;
use std::net::SocketAddr;
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{Message, client::IntoClientRequest},
};

pub(super) const CHUNK: usize = 16 * 1024;

pub(super) struct Client {
    socket: WebSocketStream<TcpStream>,
    highest: u64,
}

pub(super) fn request(id: u64, op: &[u8], millis: u64) -> Vec<u8> {
    let mut enc = Encoder::new(Vec::new());
    enc.array(5)
        .unwrap()
        .u8(1)
        .unwrap()
        .u64(id)
        .unwrap()
        .u64(millis)
        .unwrap()
        .null()
        .unwrap();
    let mut body = enc.into_writer();
    body.extend_from_slice(op);
    body
}

pub(super) fn frame(id: u64, kind: u8, sequence: u32, payload: &[u8]) -> Vec<u8> {
    let mut enc = Encoder::new(Vec::new());
    enc.array(5)
        .unwrap()
        .u8(1)
        .unwrap()
        .u64(id)
        .unwrap()
        .u8(kind)
        .unwrap()
        .u32(sequence)
        .unwrap()
        .bytes(payload)
        .unwrap();
    enc.into_writer()
}

pub(super) async fn connect(addr: SocketAddr, token: char) -> Option<Client> {
    let mut request = format!("ws://{addr}/v1/stream")
        .into_client_request()
        .unwrap();
    let auth = format!("Bearer {}", token.to_string().repeat(32));
    request
        .headers_mut()
        .insert(header::AUTHORIZATION, auth.parse().unwrap());
    request.headers_mut().insert(
        header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_static("sparsekv.v1"),
    );
    let tcp = TcpStream::connect(addr).await.ok()?;
    tcp.set_nodelay(true).unwrap();
    let (socket, response) = client_async(request, tcp).await.ok()?;
    assert_eq!(response.status(), 101);
    assert_eq!(
        response.headers()[header::SEC_WEBSOCKET_PROTOCOL],
        "sparsekv.v1"
    );
    Some(Client { socket, highest: 0 })
}

impl Client {
    pub(super) async fn open(server: &Server) -> Self {
        timeout(WAIT, connect(server.local_addr(), 'a'))
            .await
            .unwrap()
            .unwrap()
    }

    pub(super) async fn send(&mut self, message: Message) {
        timeout(WAIT, self.socket.send(message))
            .await
            .unwrap()
            .unwrap();
    }

    pub(super) async fn put_frame(&mut self, id: u64, kind: u8, seq: u32, bytes: &[u8]) {
        self.highest = self.highest.max(id);
        self.send(Message::binary(frame(id, kind, seq, bytes)))
            .await;
    }

    pub(super) async fn cancel(&mut self, id: u64) {
        self.put_frame(id, 2, 0, &[]).await;
    }

    pub(super) async fn submit(&mut self, op: &[u8], millis: u64) -> u64 {
        let id = self.highest + 1;
        let bytes = request(id, op, millis);
        for (seq, chunk) in bytes.chunks(CHUNK).enumerate() {
            self.put_frame(id, 0, seq as u32, chunk).await;
        }
        self.put_frame(id, 1, bytes.len().div_ceil(CHUNK) as u32, &[])
            .await;
        id
    }

    pub(super) async fn declare_oversized_frame(&mut self) {
        use tokio::io::AsyncWriteExt;
        // Final binary frame, masked, with length 16,449. No payload follows.
        let header = [0x82, 0xfe, 0x40, 0x41, 1, 2, 3, 4];
        timeout(WAIT, self.socket.get_mut().write_all(&header))
            .await
            .unwrap()
            .unwrap();
    }

    pub(super) async fn close_with_echo(&mut self) {
        use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};
        let close = Message::Close(Some(CloseFrame {
            code: CloseCode::Normal,
            reason: "finished".into(),
        }));
        self.send(close.clone()).await;
        let reply = timeout(WAIT, self.socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(reply, close);
    }

    // A parser failure, abrupt shutdown or idle expiry may close TCP directly.
    pub(super) async fn transport_ended(&mut self) {
        let next = timeout(WAIT, self.socket.next()).await.unwrap();
        assert!(matches!(next, None | Some(Err(_) | Ok(Message::Close(_)))));
    }

    pub(super) async fn read(&mut self, id: u64, seq: u32) -> (u8, Vec<u8>) {
        let message = timeout(WAIT, self.socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Message::Binary(bytes) = message else {
            panic!("expected a binary frame")
        };
        let mut dec = Decoder::new(&bytes);
        assert_eq!(dec.array().unwrap(), Some(5));
        assert_eq!(dec.u8().unwrap(), 1);
        assert_eq!(dec.u64().unwrap(), id);
        let kind = dec.u8().unwrap();
        assert_eq!(dec.u32().unwrap(), if kind == 6 { 0 } else { seq });
        let payload = dec.bytes().unwrap().to_vec();
        assert_eq!(dec.position(), bytes.len());
        assert!((1..=CHUNK).contains(&payload.len()));
        (kind, payload)
    }

    pub(super) async fn abort(&mut self, id: u64, code: u8) {
        let (kind, body) = self.read(id, 0).await;
        assert_eq!(kind, 6);
        assert_eq!(response(id, &body), (code, vec![NULL]));
    }

    // Return the count of preceding nonterminal chunks as well as the result.
    // A zero window lets a test withhold subsequent credit.
    pub(super) async fn receive(&mut self, id: u64, window: u8) -> (u8, Vec<u8>, u32) {
        let mut bytes = Vec::new();
        let mut credit = 1;
        for seq in 0..1024 {
            let (kind, data) = self.read(id, seq).await;
            if kind == 6 {
                drop(bytes);
                let (code, payload) = response(id, &data);
                assert_ne!(code, 0);
                // Execution and encoding failures must precede every chunk.
                if seq > 0 {
                    assert!(matches!(code, 5 | 7 | 8), "partial failed operation");
                }
                return (code, payload, seq);
            }
            assert!(credit > 0, "unexpected chunk without credit");
            bytes.extend_from_slice(&data);
            if kind == 5 {
                let (code, payload) = response(id, &bytes);
                assert_eq!(code, 0);
                return (code, payload, seq);
            }
            assert_eq!(kind, 4);
            assert_eq!(data.len(), CHUNK);
            credit -= 1;
            if credit == 0 && window > 0 {
                credit = window;
                self.put_frame(id, 3, seq + 1, &[credit]).await;
            }
        }
        panic!("unterminated response")
    }

    pub(super) async fn rpc(&mut self, op: &[u8]) -> (u8, Vec<u8>) {
        let id = self.submit(op, 3000).await;
        let (code, payload, _) = self.receive(id, 8).await;
        (code, payload)
    }

    pub(super) async fn tagged(&mut self, op: &[u8], tag: u8, expected: u8) -> Vec<u8> {
        let id = self.highest + 1;
        let mut enc = Encoder::new(Vec::new());
        enc.array(5)
            .unwrap()
            .u8(1)
            .unwrap()
            .u64(id)
            .unwrap()
            .u64(3000)
            .unwrap()
            .bytes(&[tag; 16])
            .unwrap();
        let mut body = enc.into_writer();
        body.extend_from_slice(op);
        self.put_frame(id, 0, 0, &body).await;
        self.put_frame(id, 1, 1, &[]).await;
        let (code, payload, _) = self.receive(id, 8).await;
        assert_eq!(code, expected);
        payload
    }

    pub(super) async fn expect(&mut self, op: &[u8], expected: u8) -> Vec<u8> {
        let (code, payload) = self.rpc(op).await;
        assert_eq!(code, expected);
        payload
    }
}

fn response(id: u64, body: &[u8]) -> (u8, Vec<u8>) {
    let mut dec = Decoder::new(body);
    assert_eq!(dec.array().unwrap(), Some(4));
    assert_eq!(dec.u8().unwrap(), 1);
    assert_eq!(dec.u64().unwrap(), id);
    let code = dec.u8().unwrap();
    let payload = body[dec.position()..].to_vec();
    if code != 0 {
        assert_eq!(payload, [NULL], "failure must contain no private detail");
    }
    (code, payload)
}
