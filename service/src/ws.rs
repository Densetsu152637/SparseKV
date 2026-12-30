//! HTTP handoff and WebSocket I/O. No detached upgrade task owns the socket.
mod peer;

use crate::{
    Caller, Dispatcher,
    http::{refused, single},
    protocol::{Failure, Fault},
    stream::FRAME_BYTES,
};
use axum::{
    Extension,
    body::Body,
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, header},
    response::Response,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use hyper::upgrade::{OnUpgrade, Upgraded};
use hyper_util::rt::TokioIo;
use std::time::Duration;
use tokio::{sync::mpsc, time::timeout};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        handshake::server::create_response_with_body,
        protocol::{Role, WebSocketConfig},
    },
};

const SUBPROTOCOL: &str = "sparsekv.v1";
type Socket = WebSocketStream<TokioIo<Upgraded>>;

pub(crate) struct Upgrade {
    socket: OnUpgrade,
    caller: Caller,
    dispatcher: Dispatcher,
}

pub(crate) async fn upgrade(
    State(dispatcher): State<Dispatcher>,
    Extension(caller): Extension<Caller>,
    Extension(handoff): Extension<mpsc::Sender<Upgrade>>,
    mut request: Request,
) -> Response {
    let mut response = match handshake(&request) {
        Ok(response) => response,
        Err(fault) => return refused(&dispatcher, Failure { id: 0, fault }),
    };
    let session = Upgrade {
        socket: hyper::upgrade::on(&mut request),
        caller,
        dispatcher: dispatcher.clone(),
    };
    if handoff.try_send(session).is_err() {
        return refused(
            &dispatcher,
            Failure {
                id: 0,
                fault: Fault::Busy,
            },
        );
    }
    response.headers_mut().insert(
        header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_static(SUBPROTOCOL),
    );
    response
}

fn handshake(request: &Request) -> Result<Response, Fault> {
    let headers = request.headers();
    if single(headers, header::SEC_WEBSOCKET_PROTOCOL) != Some(SUBPROTOCOL.as_bytes()) {
        return Err(Fault::Version);
    }
    if !valid_key(headers)
        || single(headers, header::SEC_WEBSOCKET_VERSION) != Some(b"13")
        || single(headers, header::UPGRADE).is_none()
        || single(headers, header::CONNECTION).is_none()
        || headers.contains_key(header::TRANSFER_ENCODING)
        || headers.contains_key(header::CONTENT_ENCODING)
        || (headers.contains_key(header::CONTENT_LENGTH)
            && single(headers, header::CONTENT_LENGTH) != Some(b"0"))
    {
        return Err(Fault::Malformed);
    }
    create_response_with_body(request, Body::empty).map_err(|_| Fault::Malformed)
}

fn valid_key(headers: &HeaderMap) -> bool {
    single(headers, header::SEC_WEBSOCKET_KEY).is_some_and(|key| {
        key.len() == 24 && matches!(STANDARD.decode_slice(key, &mut [0; 16]), Ok(16))
    })
}

impl Upgrade {
    pub(crate) async fn serve(self) {
        let wait = self.dispatcher.limits().io_timeout;
        if let Some(socket) = open(self.socket, wait).await {
            peer::serve(socket, self.caller, &self.dispatcher).await;
        }
    }
}

async fn open(upgrade: OnUpgrade, wait: Duration) -> Option<Socket> {
    let stream = timeout(wait, upgrade).await.ok()?.ok()?;
    let config = WebSocketConfig::default()
        .read_buffer_size(FRAME_BYTES)
        .write_buffer_size(0)
        .max_write_buffer_size(2 * FRAME_BYTES)
        .max_frame_size(Some(FRAME_BYTES))
        .max_message_size(Some(FRAME_BYTES));
    Some(WebSocketStream::from_raw_socket(TokioIo::new(stream), Role::Server, Some(config)).await)
}
