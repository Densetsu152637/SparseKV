use super::{Credential, Policy, routes};
use crate::{Dispatcher, Limits, ws};
use axum::{Extension, Router};
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use std::{io, net::SocketAddr, sync::atomic::Ordering};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

/// A running listener. Dropping the owner signals shutdown. Await
/// [`Server::shutdown`] to observe reclamation of outstanding workers.
pub struct Server {
    address: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<io::Result<()>>,
}

impl Server {
    /// Bind a numeric loopback address in a running Tokio I/O and timer runtime.
    /// Reject missing or duplicate credentials and public binds before listening.
    /// Port zero requests a fresh OS-assigned port.
    pub async fn bind(
        address: SocketAddr,
        credentials: Vec<Credential>,
        dispatcher: Dispatcher,
    ) -> io::Result<Self> {
        if !address.ip().is_loopback() || !Credential::validate_all(&credentials) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid loopback address or credentials",
            ));
        }
        let listener = TcpListener::bind(address).await?;
        let address = listener.local_addr()?;
        let policy = Policy {
            host: address.to_string(),
            credentials,
        };
        let router = routes(dispatcher.clone(), policy);
        let (stop, signal) = oneshot::channel();
        let task = tokio::spawn(serve(listener, router, dispatcher, signal));
        Ok(Self {
            address,
            stop,
            task,
        })
    }

    /// The bound address. Use its exact display form as the HTTP Host.
    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// Stop accepting, cancel transport work and wait for synchronous calls
    /// to return. Report listener, supervisor and backend cleanup failures without request data.
    pub async fn shutdown(self) -> io::Result<()> {
        let _ = self.stop.send(());
        self.task
            .await
            .map_err(|_| io::Error::other("listener task failed"))?
    }
}

async fn serve(
    listener: TcpListener,
    router: Router,
    dispatcher: Dispatcher,
    mut stop: oneshot::Receiver<()>,
) -> io::Result<()> {
    let limits = *dispatcher.limits();
    let mut clients = JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = &mut stop => break Ok(()),
            finished = clients.join_next(), if !clients.is_empty() => {
                if let Some(Err(_)) = finished {
                    dispatcher.metrics().refused.fetch_add(1, Ordering::Relaxed);
                }
            }
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(error) => break Err(error),
                };
                if !peer.ip().is_loopback() || clients.len() >= limits.connections {
                    dispatcher.metrics().overloaded.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                clients.spawn(connection(stream, router.clone(), limits));
            }
        }
    };
    drop(listener);
    clients.shutdown().await;
    drop(router);
    let cleanup = dispatcher
        .shutdown()
        .await
        .map_err(|_| io::Error::other("backend resource cleanup failed"));
    result.and(cleanup)
}

async fn connection(stream: TcpStream, router: Router, limits: Limits) {
    // Hand back at most one upgrade to this very task. Its JoinSet entry
    // remains the connection permit and shutdown cancels the whole session.
    let (handoff, mut upgrade) = mpsc::channel::<ws::Upgrade>(1);
    let service = TowerToHyperService::new(router.layer(Extension(handoff)));
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(limits.io_timeout)
        .max_headers(32)
        .max_buf_size(16384)
        .keep_alive(false);
    let connection = builder
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades();
    // Cap sockets even when a client stops reading after submitting a request.
    // Parser errors and disconnects must not escape into logs or error bodies.
    let result = timeout(limits.io_timeout * 2 + limits.timeout, connection).await;
    if let Ok(Ok(())) = result
        && let Ok(session) = upgrade.try_recv()
    {
        session.serve().await;
    }
}
