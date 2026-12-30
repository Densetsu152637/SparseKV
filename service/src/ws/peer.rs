//! A peer owns every incomplete upload, dispatch future and unsent reply.
//! The receive loop polls the dispatcher directly so dropping the loop cancels
//! transport work immediately. Blocking calls keep their own dispatcher permits.
use super::Socket;
use crate::{
    Caller, Dispatcher, Limits,
    protocol::{self, Fault, Reply},
    stream::{self, Command, Download, Input, Kind, MAX_STREAMS, Rejected, Upload},
};
use futures_util::{SinkExt, StreamExt};
use std::{
    collections::BTreeMap, future::pending, pin::Pin, sync::atomic::Ordering, time::Instant,
};
use tokio::time::{sleep_until, timeout, timeout_at};
use tokio_tungstenite::tungstenite::{Error, Message};

const MAX_REPLIES: usize = 2;

enum Stop {
    Disconnected,
    Invalid(Fault),
}

impl From<Fault> for Stop {
    fn from(fault: Fault) -> Self {
        Self::Invalid(fault)
    }
}

type Step = Result<(), Stop>;
type Outcome = Result<Reply, Fault>;

struct Running<'a> {
    id: u64,
    mutation: bool,
    result: Pin<Box<dyn Future<Output = Outcome> + Send + 'a>>,
}

struct Peer<'a> {
    socket: Socket,
    caller: Caller,
    dispatcher: &'a Dispatcher,
    limits: Limits,
    idle: Instant,
    highest: u64,
    uploads: BTreeMap<u64, Upload>,
    rejected: Rejected,
    running: Option<Running<'a>>,
    replies: BTreeMap<u64, Download>,
}

pub(super) async fn serve(socket: Socket, caller: Caller, dispatcher: &Dispatcher) {
    let limits = *dispatcher.limits();
    let mut peer = Peer {
        socket,
        caller,
        dispatcher,
        limits,
        idle: Instant::now() + limits.io_timeout,
        highest: 0,
        uploads: BTreeMap::new(),
        rejected: Rejected::default(),
        running: None,
        replies: BTreeMap::new(),
    };
    let stopped = peer.run().await;
    // Signal cancellation before attempting even a best-effort diagnostic.
    peer.running = None;
    match stopped {
        Ok(()) => {
            // Tungstenite queues the peer's Close reply while reading it.
            let _ = timeout(limits.io_timeout, peer.socket.flush()).await;
        }
        Err(Stop::Invalid(fault)) => {
            let _ = peer.refuse(0, fault).await;
        }
        Err(Stop::Disconnected) => {}
    }
}

async fn completion(work: &mut Option<Running<'_>>) -> Outcome {
    match work {
        Some(active) => active.result.as_mut().await,
        None => pending().await,
    }
}

impl Peer<'_> {
    async fn run(&mut self) -> Step {
        loop {
            let wake = self.wake();
            tokio::select! {
                biased;
                // Busy inputs must not starve expiration or a completed operation.
                _ = sleep_until(wake.into()) => self.expire().await?,
                outcome = completion(&mut self.running) => self.complete(outcome).await?,
                message = self.socket.next() => match message {
                    Some(Ok(Message::Binary(bytes))) => self.input(stream::decode(&bytes)?).await?,
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                    Some(Ok(Message::Close(_))) => return Ok(()),
                    Some(Ok(Message::Text(_) | Message::Frame(_))) => return Err(Fault::Malformed.into()),
                    Some(Err(Error::Capacity(_))) => return Err(Fault::TooLarge.into()),
                    Some(Err(_)) | None => return Err(Stop::Disconnected),
                }
            }
            self.idle = Instant::now() + self.limits.io_timeout;
            tokio::task::yield_now().await;
        }
    }

    fn active(&self) -> usize {
        self.uploads.len() + self.replies.len() + usize::from(self.running.is_some())
    }

    fn wake(&self) -> Instant {
        if self.active() == 0 {
            return self.idle;
        }
        // The dispatcher enforces its own earlier, request-specific deadline.
        self.uploads
            .values()
            .map(|upload| upload.deadline(&self.limits))
            .chain(self.replies.values().map(|reply| reply.deadline))
            .min()
            .unwrap_or_else(|| Instant::now() + self.limits.timeout)
    }

    async fn expire(&mut self) -> Step {
        let now = Instant::now();
        if self.active() == 0 && self.idle <= now {
            return Err(Stop::Disconnected);
        }
        if let Some((&id, _)) = self
            .uploads
            .iter()
            .find(|(_, up)| up.deadline(&self.limits) <= now)
        {
            return self.reject_upload(id, Fault::Expired).await;
        }
        if let Some((&id, reply)) = self.replies.iter().find(|(_, reply)| reply.deadline <= now) {
            let mutation = reply.mutation;
            self.replies.remove(&id);
            return self.expire_download(id, mutation).await;
        }
        Ok(())
    }

    async fn input(&mut self, input: Input<'_>) -> Step {
        if self.rejected.discard(&input, Instant::now())? {
            return Ok(());
        }
        let id = input.id;
        match input.command {
            Command::Data(seq, data) => self.data(id, seq, data).await,
            Command::End(seq) => self.dispatch(id, seq).await,
            Command::Cancel => self.cancel(id).await,
            Command::Next(seq, credit) => self.send_window(id, seq, credit).await,
        }
    }

    async fn data(&mut self, id: u64, seq: u32, bytes: &[u8]) -> Step {
        let now = Instant::now();
        if id > self.highest {
            self.highest = id;
            if self.active() >= MAX_STREAMS {
                return self.reject_upload(id, Fault::Busy).await;
            }
            self.uploads.insert(id, Upload::new(now));
        }
        // An old ID can only continue its existing upload. It can never
        // replace a dispatch or restart a completed/cancelled mutation.
        let retained: usize = self.uploads.values().map(Upload::len).sum();
        let upload = self.uploads.get_mut(&id).ok_or(Fault::Malformed)?;
        let result = if now >= upload.deadline(&self.limits) {
            Err(Fault::Expired)
        } else if bytes.len() > self.limits.request_bytes.saturating_sub(retained) {
            Err(Fault::TooLarge)
        } else {
            upload.push(seq, bytes, &self.limits)
        };
        if let Err(fault) = result {
            return self.reject_upload(id, fault).await;
        }
        Ok(())
    }

    async fn reject_upload(&mut self, id: u64, fault: Fault) -> Step {
        self.uploads.remove(&id);
        self.rejected.upload(id, Instant::now(), &self.limits);
        self.refuse(id, fault).await
    }

    async fn dispatch(&mut self, id: u64, seq: u32) -> Step {
        let upload = self.uploads.remove(&id).ok_or(Fault::Malformed)?;
        if Instant::now() >= upload.deadline(&self.limits) {
            return self.refuse(id, Fault::Expired).await;
        }
        let (started, request) = match upload.finish(id, seq, &self.limits) {
            Ok(checked) => checked,
            Err(fault) => return self.refuse(id, fault).await,
        };
        // Reserve space for a complete reply before allowing a mutation.
        if self.running.is_some() || self.replies.len() >= MAX_REPLIES {
            return self.refuse(id, Fault::Busy).await;
        }
        self.running = Some(Running {
            id,
            mutation: request.operation.changes_state(),
            result: Box::pin(self.dispatcher.execute(self.caller, request, started)),
        });
        Ok(())
    }

    async fn cancel(&mut self, id: u64) -> Step {
        if self.uploads.remove(&id).is_some() {
            return self.abort(id, Fault::Cancelled).await;
        }
        if let Some(reply) = self.replies.remove(&id) {
            return self
                .abort(id, interrupted(reply.mutation, Fault::Cancelled))
                .await;
        }
        if let Some(work) = self.running.take_if(|work| work.id == id) {
            let reason = interrupted(work.mutation, Fault::Cancelled);
            drop(work);
            return self.abort(id, reason).await;
        }
        // A terminal may have crossed a cancellation in flight.
        if id <= self.highest {
            Ok(())
        } else {
            Err(Fault::Malformed.into())
        }
    }

    async fn complete(&mut self, outcome: Outcome) -> Step {
        let work = self.running.take().ok_or(Fault::Unavailable)?;
        let id = work.id;
        let result = match outcome {
            Ok(reply) => protocol::encode(id, Ok(&reply), &self.limits),
            Err(fault) => Err(fault),
        };
        let bytes = match result {
            Ok(bytes) => bytes,
            Err(fault) => return self.abort(id, fault).await,
        };
        self.count(bytes.len());
        let deadline = Instant::now() + self.limits.io_timeout;
        self.replies
            .insert(id, Download::new(bytes, deadline, work.mutation));
        self.send_window(id, 0, 1).await
    }

    async fn expire_download(&mut self, id: u64, mutation: bool) -> Step {
        // Already-granted Next messages can cross the timeout Abort in flight.
        self.rejected.download(id, Instant::now(), &self.limits);
        self.abort(id, interrupted(mutation, Fault::Expired)).await
    }

    async fn send_window(&mut self, id: u64, seq: u32, credit: u8) -> Step {
        let mut reply = self.replies.remove(&id).ok_or(Fault::Malformed)?;
        if seq != reply.next {
            return Err(Fault::Malformed.into());
        }
        // Pull at most the granted window. Nothing can produce more until
        // another valid credit arrives, and only one frame is queued at a time.
        for _ in 0..credit {
            if Instant::now() >= reply.deadline {
                return self.expire_download(id, reply.mutation).await;
            }
            self.write(reply.chunk(id)?, reply.deadline).await?;
            if reply.done() {
                return Ok(());
            }
        }
        self.replies.insert(id, reply);
        Ok(())
    }

    async fn refuse(&mut self, id: u64, fault: Fault) -> Step {
        self.dispatcher
            .metrics()
            .refused
            .fetch_add(1, Ordering::Relaxed);
        self.abort(id, fault).await
    }

    async fn abort(&mut self, id: u64, fault: Fault) -> Step {
        let body = protocol::encode(id, Err(fault), &self.limits)?;
        self.count(body.len());
        let frame = stream::encode(id, Kind::Abort, 0, &body)?;
        self.write(frame, Instant::now() + self.limits.io_timeout)
            .await
    }

    fn count(&self, len: usize) {
        self.dispatcher
            .metrics()
            .response_bytes
            .fetch_add(len as u64, Ordering::Relaxed);
    }

    async fn write(&mut self, frame: Vec<u8>, deadline: Instant) -> Step {
        if Instant::now() >= deadline {
            return Err(Stop::Disconnected);
        }
        let send = self.socket.send(Message::Binary(frame.into()));
        match timeout_at(deadline.into(), send).await {
            Ok(Ok(())) => Ok(()),
            _ => Err(Stop::Disconnected),
        }
    }
}

fn interrupted(mutation: bool, read_fault: Fault) -> Fault {
    if mutation { Fault::Unknown } else { read_fault }
}
