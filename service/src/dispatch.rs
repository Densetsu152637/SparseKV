//! One admission and execution boundary for authenticated transports.
mod cache;
mod leases;
mod local;
mod scripts;
pub(crate) use scripts::Scripts;
mod reads;

use crate::{
    Limits,
    protocol::{Fault, Operation, Reply, Request},
};
pub use local::{Local, LocalOptions};
use sparsekv::sql::ReadOptions;
use std::{
    num::NonZeroU128,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    },
    time::Instant,
};
use tokio::{sync::Semaphore, time::timeout_at};

/// A trusted issuer binds both dimensions to a credential, outside the wire protocol.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Caller {
    /// Namespace of the authorized data.
    pub tenant: NonZeroU128,
    /// Principal within that namespace.
    pub principal: NonZeroU128,
}

/// A single admitted operation. Implementations must check controls before
/// starting an effect and keep any unresolved effect fenced after cancellation.
pub struct Call<'a> {
    /// Trusted identity, never decoded from a request.
    pub caller: Caller,
    /// Transport correlation only.
    pub id: u64,
    /// Optional issuer-bound logical identity, independent of correlation.
    pub mutation_id: Option<NonZeroU128>,
    /// Checked operation and arguments.
    pub operation: Operation,
    /// Monotonic deadline, cancellation flag and server-issued read budgets.
    pub controls: ReadOptions<'a>,
}

/// Backend port for the local adapter or a tenant-aware router.
/// Calls run on bounded blocking workers. Implementations must bound their own
/// I/O and return after cancellation or settlement. Never retry a mutation here.
pub trait Backend: Send + Sync + 'static {
    /// Reserve cluster capacity before entering the shared queue. This runs on
    /// the reactor and must never access storage or perform I/O. A refusal
    /// consumes no worker. Local backends need only the dispatcher limits.
    fn admit(
        &self,
        _caller: Caller,
        _operation: &Operation,
    ) -> Result<Option<sparsekv::cluster::Permit<'static>>, Fault> {
        Ok(None)
    }

    /// Apply one operation or return a redacted reason. Use [`Fault::Unknown`]
    /// whenever an effect is possible but its result cannot be established.
    fn execute(&self, call: Call<'_>) -> Result<Reply, Fault>;

    /// Release retained resources after admitted work drains. The listener
    /// runs this on a blocking thread and reports errors through shutdown.
    /// Implementations must bound external calls and support retry of remaining
    /// cleanup after a failure without repeating any source writes.
    fn shutdown(&self) -> Result<(), Fault> {
        Ok(())
    }
}

/// Aggregate counters only. Neither credentials nor payloads are retained.
#[derive(Default)]
pub struct Metrics {
    /// Requests refused at the transport or codec boundary.
    pub refused: AtomicU64,
    /// Checked operations submitted for admission.
    pub submitted: AtomicU64,
    /// Calls handed to the backend.
    pub dispatched: AtomicU64,
    /// Completed operations including conflicts and misses.
    pub completed: AtomicU64,
    /// Submitted requests returning an error.
    pub failed: AtomicU64,
    /// Dropped execution futures, including disconnects.
    pub cancelled: AtomicU64,
    /// Dispatched changes without a definite acknowledgement.
    pub uncertain: AtomicU64,
    /// Connections rejected before request processing.
    pub overloaded: AtomicU64,
    /// Bytes of complete encoded responses produced by the transport.
    pub response_bytes: AtomicU64,
}

struct Inner {
    backend: Arc<dyn Backend>,
    limits: Limits,
    metrics: Metrics,
    slots: Arc<Semaphore>,
    cleaned: AtomicBool,
    workers: Arc<Semaphore>,
}

/// Share the same backend, metering and admission limits across all routes.
#[derive(Clone)]
pub struct Dispatcher(Arc<Inner>);

impl Dispatcher {
    /// Install a backend without opening a socket. Reject invalid resource ceilings.
    pub fn new(backend: impl Backend, limits: Limits) -> Result<Self, Fault> {
        if !limits.valid() {
            return Err(Fault::Malformed);
        }
        Ok(Self(Arc::new(Inner {
            backend: Arc::new(backend),
            limits,
            metrics: Metrics::default(),
            slots: Arc::new(Semaphore::new(limits.workers + limits.queue)),
            cleaned: AtomicBool::new(false),
            workers: Arc::new(Semaphore::new(limits.workers)),
        })))
    }

    /// Effective limits for decoding, dispatch and response encoding.
    pub fn limits(&self) -> &Limits {
        &self.0.limits
    }

    /// Inspect aggregate counts without locking backend state.
    pub fn metrics(&self) -> &Metrics {
        &self.0.metrics
    }

    /// Submit a checked request under a trusted identity. Start the timer when
    /// receiving the body. Dropping the future signals cancellation. A dispatched
    /// write may still complete and is never retried by the dispatcher.
    pub async fn execute(
        &self,
        caller: Caller,
        request: Request,
        started: Instant,
    ) -> Result<Reply, Fault> {
        let metrics = self.metrics();
        metrics.submitted.fetch_add(1, Ordering::Relaxed);
        let mut guard = Guard::new(metrics, request.operation.changes_state());
        let result = self.run(caller, request, started, &guard).await;
        guard.finish(&result);
        result
    }

    async fn run(
        &self,
        caller: Caller,
        request: Request,
        started: Instant,
        guard: &Guard<'_>,
    ) -> Result<Reply, Fault> {
        if request.limits != *self.limits() {
            return Err(Fault::Malformed);
        }
        let deadline = started.checked_add(request.timeout).ok_or(Fault::Expired)?;
        if deadline <= Instant::now() {
            return Err(Fault::Expired);
        }
        let admission = self.0.backend.admit(caller, &request.operation)?;
        let slot = self.0.slots.clone().try_acquire_owned().map_err(|_| {
            if self.0.slots.is_closed() {
                Fault::Unavailable
            } else {
                Fault::Busy
            }
        })?;
        let worker = timeout_at(deadline.into(), self.0.workers.clone().acquire_owned())
            .await
            .map_err(|_| Fault::Expired)?
            .map_err(|_| Fault::Unavailable)?;
        // A queued request may acquire its worker after shutdown has started.
        if self.0.slots.is_closed() {
            return Err(Fault::Unavailable);
        }
        let inner = self.0.clone();
        let signal = guard.signal.clone();

        // Move permits into the worker so disconnects cannot create an unbounded
        // backlog of detached calls. Only the winner of this gate may execute.
        let task = tokio::task::spawn_blocking(move || {
            let _permits = (slot, worker, admission);
            signal.start(deadline)?;
            inner.metrics.dispatched.fetch_add(1, Ordering::Relaxed);
            let controls = ReadOptions {
                deadline,
                cancelled: &signal.cancelled,
                limits: inner.limits.read,
            };
            let mutation = request.operation.changes_state();
            let result = inner.backend.execute(Call {
                caller,
                id: request.id,
                mutation_id: request.mutation_id,
                operation: request.operation,
                controls,
            });
            // Tokio may poll a ready task before noticing an elapsed timer.
            // Sample at completion so reactor lag cannot turn lateness into success.
            let completed = Instant::now();
            if completed >= deadline {
                return Err(if mutation {
                    Fault::Unknown
                } else {
                    Fault::Expired
                });
            }
            result
        });
        match timeout_at(deadline.into(), task).await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(_)) => Err(guard.interrupt(Fault::Unavailable)),
            Err(_) => Err(guard.interrupt(Fault::Expired)),
        }
    }

    /// Permanently close admission across all clones, wait for active calls,
    /// and run backend cleanup on a blocking worker. A standalone dispatcher
    /// owner must await this before dropping the last clone. A listener calls
    /// it automatically. On error, retry this method on a retained clone.
    /// Once successful, repeated calls are harmless.
    pub async fn shutdown(&self) -> Result<(), Fault> {
        self.0.slots.close();
        let all = self
            .0
            .workers
            .clone()
            .acquire_many_owned(self.limits().workers as u32)
            .await
            .map_err(|_| Fault::Unavailable)?;
        let inner = self.0.clone();
        tokio::task::spawn_blocking(move || {
            // Holding all permits serializes retries even if an earlier
            // shutdown future was dropped during the blocking call.
            let _permits = all;
            if !inner.cleaned.load(Ordering::Acquire) {
                inner.backend.shutdown()?;
                inner.cleaned.store(true, Ordering::Release);
            }
            Ok(())
        })
        .await
        .map_err(|_| Fault::Unavailable)?
    }
}

const WAITING: u8 = 0;
const DISPATCHED: u8 = 1;
const STOPPED: u8 = 2;

#[derive(Default)]
struct Signal {
    phase: AtomicU8,
    cancelled: AtomicBool,
}

impl Signal {
    fn start(&self, deadline: Instant) -> Result<(), Fault> {
        if Instant::now() >= deadline {
            return Err(Fault::Expired);
        }
        self.phase
            .compare_exchange(WAITING, DISPATCHED, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| Fault::Cancelled)?;
        Ok(())
    }
}

struct Guard<'a> {
    metrics: &'a Metrics,
    signal: Arc<Signal>,
    mutation: bool,
    finished: bool,
}

impl<'a> Guard<'a> {
    fn new(metrics: &'a Metrics, mutation: bool) -> Self {
        Self {
            metrics,
            signal: Arc::default(),
            mutation,
            finished: false,
        }
    }

    fn interrupt(&self, reason: Fault) -> Fault {
        self.signal.cancelled.store(true, Ordering::Release);
        let previous = self.signal.phase.swap(STOPPED, Ordering::AcqRel);
        if self.mutation && previous == DISPATCHED {
            Fault::Unknown
        } else {
            reason
        }
    }

    fn finish(&mut self, result: &Result<Reply, Fault>) {
        let counter = if result.is_ok() {
            &self.metrics.completed
        } else {
            &self.metrics.failed
        };
        counter.fetch_add(1, Ordering::Relaxed);
        if matches!(result, Err(Fault::Unknown)) {
            self.metrics.uncertain.fetch_add(1, Ordering::Relaxed);
        }
        self.finished = true;
    }
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            if self.interrupt(Fault::Cancelled) == Fault::Unknown {
                self.metrics.uncertain.fetch_add(1, Ordering::Relaxed);
            }
            self.metrics.cancelled.fetch_add(1, Ordering::Relaxed);
        }
    }
}
