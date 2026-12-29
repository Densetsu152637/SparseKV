use sparsekv::sql::ReadLimits;
use std::time::Duration;

/// Process-local safety ceilings shared by all transports of one dispatcher.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Simultaneous accepted sockets.
    pub connections: usize,
    /// Simultaneous backend calls, including detached calls finishing after timeout.
    pub workers: usize,
    /// Additional requests allowed to wait for a worker.
    pub queue: usize,
    /// Maximum complete request bytes.
    pub request_bytes: usize,
    /// Maximum complete encoded response bytes.
    pub response_bytes: usize,
    /// Maximum bytes in any one key.
    pub key_bytes: usize,
    /// Maximum bytes in any one uploaded value.
    pub value_bytes: usize,
    /// Budget for one preparation or execution.
    pub read: ReadLimits,
    /// Upper bound on each request's admission and execution budget.
    pub timeout: Duration,
    /// Limit on headers, body download and response transmission.
    pub io_timeout: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            connections: 32,
            workers: 4,
            queue: 8,
            request_bytes: 256 * 1024,
            response_bytes: 256 * 1024,
            key_bytes: 4096,
            value_bytes: 240 * 1024,
            read: ReadLimits {
                max_script_bytes: 8192,
                max_plan_bytes: 64 * 1024,
                max_binding_bytes: 4096,
                max_visits: 4096,
                max_rows: 256,
                max_output_bytes: 240 * 1024,
                max_owned_bytes: 512 * 1024,
            },
            timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(5),
        }
    }
}

impl Limits {
    pub(crate) fn valid(self) -> bool {
        let duration = Duration::from_millis(1)..=Duration::from_secs(300);
        (1..=1024).contains(&self.connections)
            && (1..=256).contains(&self.workers)
            && self.queue <= 1024
            && (16..=16 * 1024 * 1024).contains(&self.request_bytes)
            && (64..=16 * 1024 * 1024).contains(&self.response_bytes)
            && duration.contains(&self.timeout)
            && duration.contains(&self.io_timeout)
    }
}
