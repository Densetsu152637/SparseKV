//! Explicit private HTTP/1.1 listener. All routes share one authentication policy.
mod access;
mod server;
pub use access::Credential;
pub use server::Server;

use crate::{
    Caller, Dispatcher,
    protocol::{self, Failure, Fault, Reply},
};
use access::Policy;
pub(crate) use access::single;
use axum::{
    Extension, Router,
    body::to_bytes,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::post,
};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Instant,
};
use tokio::time::timeout;

const CBOR: &str = "application/cbor";

fn routes(dispatcher: Dispatcher, policy: Policy) -> Router {
    Router::new()
        .route("/v1/execute", post(execute))
        .merge(crate::stream_routes())
        .fallback(unsupported)
        .method_not_allowed_fallback(unsupported)
        .layer(middleware::from_fn_with_state(
            (dispatcher.clone(), Arc::new(policy)),
            authorize,
        ))
        .with_state(dispatcher)
}

async fn authorize(
    State((dispatcher, policy)): State<(Dispatcher, Arc<Policy>)>,
    mut request: Request,
    next: Next,
) -> Response {
    match policy.authorize(request.uri(), request.version(), request.headers()) {
        Ok(caller) => {
            request.extensions_mut().insert(caller);
            next.run(request).await
        }
        Err(fault) => refused(&dispatcher, Failure { id: 0, fault }),
    }
}

async fn unsupported(State(dispatcher): State<Dispatcher>) -> Response {
    refused(
        &dispatcher,
        Failure {
            id: 0,
            fault: Fault::Malformed,
        },
    )
}

fn content_length(headers: &HeaderMap, limit: usize) -> Result<usize, Fault> {
    if single(headers, header::CONTENT_TYPE) != Some(CBOR.as_bytes())
        || headers.contains_key(header::CONTENT_ENCODING)
        || headers.contains_key(header::TRANSFER_ENCODING)
    {
        return Err(Fault::Malformed);
    }
    let size = single(headers, header::CONTENT_LENGTH)
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
        .and_then(|size| size.parse::<usize>().ok())
        .ok_or(Fault::Malformed)?;
    if size > limit {
        return Err(Fault::TooLarge);
    }
    Ok(size)
}

async fn read(dispatcher: &Dispatcher, request: Request) -> Result<protocol::Request, Failure> {
    let limits = dispatcher.limits();
    let unknown = |fault| Failure { id: 0, fault };
    let expected = content_length(request.headers(), limits.request_bytes).map_err(unknown)?;
    let bytes = timeout(limits.io_timeout, to_bytes(request.into_body(), expected))
        .await
        .map_err(|_| unknown(Fault::Expired))?
        .map_err(|_| unknown(Fault::Malformed))?;
    if bytes.len() != expected {
        return Err(unknown(Fault::Malformed));
    }
    protocol::decode(&bytes, limits)
}

async fn execute(
    State(dispatcher): State<Dispatcher>,
    Extension(caller): Extension<Caller>,
    request: Request,
) -> Response {
    let started = Instant::now();
    let checked = match read(&dispatcher, request).await {
        Ok(request) => request,
        Err(failure) => return refused(&dispatcher, failure),
    };
    let id = checked.id();
    let result = dispatcher.execute(caller, checked, started).await;
    respond(&dispatcher, id, result)
}

pub(crate) fn refused(dispatcher: &Dispatcher, failure: Failure) -> Response {
    dispatcher.metrics().refused.fetch_add(1, Ordering::Relaxed);
    respond(dispatcher, failure.id, Err(failure.fault))
}

fn respond(dispatcher: &Dispatcher, id: u64, result: Result<Reply, Fault>) -> Response {
    let limits = dispatcher.limits();
    let mut status = result
        .as_ref()
        .err()
        .copied()
        .map(status_for)
        .unwrap_or(StatusCode::OK);
    let body = match protocol::encode(id, result.as_ref().map_err(|fault| *fault), limits) {
        Ok(body) => body,
        Err(fault) => {
            status = status_for(fault);
            // Validated limits always fit the fixed four-element error.
            match protocol::encode(id, Err(fault), limits) {
                Ok(body) => body,
                Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
            }
        }
    };
    dispatcher
        .metrics()
        .response_bytes
        .fetch_add(body.len() as u64, Ordering::Relaxed);
    (
        status,
        [
            (header::CONTENT_TYPE, CBOR),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body,
    )
        .into_response()
}

fn status_for(fault: Fault) -> StatusCode {
    match fault {
        Fault::Denied => StatusCode::FORBIDDEN,
        Fault::Expired | Fault::Cancelled => StatusCode::REQUEST_TIMEOUT,
        Fault::TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
        Fault::Busy => StatusCode::TOO_MANY_REQUESTS,
        Fault::Fenced | Fault::Stale => StatusCode::CONFLICT,
        Fault::Unavailable | Fault::Unknown | Fault::CommittedUncached => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        Fault::ResponseLimit => StatusCode::INTERNAL_SERVER_ERROR,
        Fault::Version | Fault::Malformed => StatusCode::BAD_REQUEST,
        _ => StatusCode::UNPROCESSABLE_ENTITY,
    }
}
