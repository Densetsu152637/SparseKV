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

pub mod dispatch;
pub mod http;
mod limits;
pub mod protocol;

pub use dispatch::{Backend, Call, Caller, Dispatcher, Local, LocalOptions, Metrics};
pub use http::{Credential, Server};
pub use limits::Limits;

// A stream adapter can add GET /v1/stream here. The common layer authenticates
// it before upgrade and supplies the same Dispatcher state and Caller extension.
fn stream_routes() -> axum::Router<Dispatcher> {
    axum::Router::new()
}
