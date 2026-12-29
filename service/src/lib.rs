//! Opt-in private loopback transports for the embedded SparseKV contracts.
//! Importing this crate never opens a listener.
//!
//! ```
//! use sparsekv_service::{Limits,protocol};
//!
//! // [1, 9, 100, null, [1, h'00']] is a raw get.
//! let request=protocol::decode(&[0x85,1,9,0x18,100,0xf6,0x82,1,0x41,0],&Limits::default())?;
//! assert_eq!(request.id(),9);
//! # Ok::<(), protocol::Failure>(())
//! ```
#![warn(missing_docs)]

pub mod cluster;
pub mod dispatch;
pub mod http;
mod limits;
pub mod protocol;
mod stream;
mod ws;

pub use dispatch::{Backend, Call, Caller, Dispatcher, Local, LocalOptions, Metrics};
pub use http::{Credential, Server};
pub use limits::Limits;

// The outer HTTP middleware authenticates both entry points before extraction.
fn stream_routes() -> axum::Router<Dispatcher> {
    axum::Router::new().route("/v1/stream", axum::routing::get(ws::upgrade))
}
