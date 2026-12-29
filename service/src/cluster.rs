//! Inject an authority for private clustered point requests. The dispatcher
//! hashes checked keys, admits work and translates outcomes. Only the authority
//! can issue identities, revalidate ownership, commit effects or recover them.
//!
//! See the cluster service guide for the wire operations and rollout procedure.

mod command;

use crate::{
    Backend, Call, Caller, Dispatcher, Limits,
    dispatch::Scripts,
    protocol::{Fault, Operation, Reply},
};
use command::Command;
use sparsekv::{
    cluster::{
        Admission, Attempt, Authority, Capacity, Fault as ClusterFault, Mutation, MutationId,
        Owner, Permit, Read, ReadReply, Receipt, Request, Route, Router, Tenant,
    },
    sql::ReadOptions,
};
use std::{num::NonZeroU64, sync::Arc, time::Duration};

/// Immutable settings for one front end. Budget in-flight work independently
/// from plan leases and the authority's durable reservation/receipt journal.
#[derive(Clone, Copy)]
pub struct ClusterOptions {
    /// The same virtual shard space and key limit as the authority.
    pub router: Router,
    /// Admission before entering the dispatcher queue. For isolation, leave
    /// spare workers beyond either the per-tenant or per-shard maximum.
    pub capacity: Capacity,
    /// Never reuse this plan handle namespace, even across restarts.
    pub instance: NonZeroU64,
    /// Exclusive plan lifetime, positive and at most one hour.
    pub lease: Duration,
    /// Maximum retained scripts across all callers, from 1 to 65,536.
    pub plan_slots: usize,
    /// Positive per-tenant script count no greater than the total.
    pub plans_per_tenant: usize,
}

/// Request-scoped context for resolving an endpoint inside a blocking worker.
/// All borrowed data expires when the operation returns.
pub struct OwnerCall<'a> {
    /// Authenticated principal and tenant. Enforce authorization again at
    /// the authority, including principal-specific mutation policy.
    pub caller: Caller,
    /// Recomputed virtual shard, independent of any mutation ID.
    pub shard: u16,
    /// Validated text for a single typed read. Re-prepare at the owner
    /// against its current catalog. No owner plan handle crosses the wire.
    pub script: Option<&'a str>,
    /// Check before access and immediately before starting any effect.
    pub controls: ReadOptions<'a>,
}

/// Trusted integration point for placement, participant selection and SQL.
/// Implementations must share one authority with embedded issuers and recovery.
/// Bound all calls, check cancellation, and never retry a mutation implicitly.
pub trait ClusterAuthority: Send + Sync + 'static {
    /// Validate one keyed SELECT and catalog under the supplied budgets.
    /// Do not visit records or retain an owner-local plan. Reject unsupported
    /// grammar, scans, extra statements and unauthorized projections.
    fn validate_select(
        &self,
        caller: Caller,
        script: &str,
        controls: ReadOptions<'_>,
    ) -> Result<(), ClusterFault>;

    /// Resolve the advisory owner and an endpoint bound to this caller and
    /// optional script. The endpoint must use Ownership in a serialized shard
    /// transaction, independently checking its executing node and clock at
    /// access. On transport loss after dispatch return ClusterFault::Ambiguous.
    /// Refuse a missing assignment or quorum without contacting a participant.
    fn resolve<'a>(
        &'a self,
        call: OwnerCall<'a>,
    ) -> Result<(Owner, impl Authority + 'a), ClusterFault>;
}

/// Shared dispatcher and admission accounting for one injected authority.
/// Clones of the dispatcher share the same budgets, leases and shutdown state.
pub struct Cluster {
    dispatcher: Dispatcher,
    admission: Arc<Admission>,
}

impl Cluster {
    /// Build without opening any sockets. Invalid transport or lease settings
    /// return Fault::Malformed. The trusted host retains the authority for
    /// reservation, handoff and evidence-based recovery outside the listener.
    ///
    /// ```
    /// use sparsekv_service::{Dispatcher, Limits, cluster::{Cluster, ClusterAuthority, ClusterOptions}};
    /// use std::sync::Arc;
    ///
    /// fn install(
    ///     authority: Arc<impl ClusterAuthority>,
    ///     options: ClusterOptions,
    /// ) -> Result<Dispatcher, sparsekv_service::protocol::Fault> {
    ///     let cluster = Cluster::new(authority, options, Limits::default())?;
    ///     Ok(cluster.dispatcher())
    /// }
    /// ```
    pub fn new(
        authority: Arc<impl ClusterAuthority>,
        options: ClusterOptions,
        limits: Limits,
    ) -> Result<Self, Fault> {
        let admission = Arc::new(Admission::new(options.router, options.capacity));
        let backend = Routed {
            authority,
            router: options.router,
            admission: admission.clone(),
            scripts: Scripts::new(
                options.instance,
                options.lease,
                options.plan_slots,
                options.plans_per_tenant,
            )?,
        };
        Ok(Self {
            dispatcher: Dispatcher::new(backend, limits)?,
            admission,
        })
    }

    /// Use the same dispatcher for trusted embedded calls and Server::bind.
    pub fn dispatcher(&self) -> Dispatcher {
        self.dispatcher.clone()
    }

    /// Inspect admission counters, including workers detached on disconnect.
    pub fn admission(&self) -> &Admission {
        &self.admission
    }
}

struct Routed<A> {
    authority: Arc<A>,
    router: Router,
    admission: Arc<Admission>,
    scripts: Scripts,
}

impl<A: ClusterAuthority> Backend for Routed<A> {
    fn admit(
        &self,
        caller: Caller,
        operation: &Operation,
    ) -> Result<Option<Permit<'static>>, Fault> {
        let tenant = Tenant::from_authenticated(caller.tenant);
        let gate = self.admission.clone();
        let permit = match Command::parse(operation)?.key()? {
            Some(key) => {
                let shard = self.router.shard(tenant, key).map_err(refusal)?;
                gate.acquire_owned(tenant, shard)
            }
            None => gate.acquire_metadata(tenant),
        };
        permit.map(Some).map_err(refusal)
    }

    fn execute(&self, call: Call<'_>) -> Result<Reply, Fault> {
        call.controls.check()?;
        let command = Command::parse(&call.operation)?;
        if call.mutation_id.is_some() && !matches!(command, Command::Apply(_)) {
            return Err(Fault::Malformed);
        }
        match command {
            Command::Prepare(script) => self.prepare(&call, script),
            Command::Release(handle) => self.scripts.release(call.caller, handle),
            point => self.dispatch(&call, point),
        }
    }

    fn shutdown(&self) -> Result<(), Fault> {
        self.scripts.clear()
    }
}

impl<A: ClusterAuthority> Routed<A> {
    fn prepare(&self, call: &Call<'_>, script: &str) -> Result<Reply, Fault> {
        let controls = call.controls;
        controls.prepared(script, script.len(), script.len())?;
        // Each statement in the keyed SQL grammar binds exactly one '?'. A
        // trusted parser must still check the full grammar and projection.
        if script.bytes().filter(|&byte| byte == b'?').count() != 1 {
            return Err(Fault::Unsupported);
        }
        self.authority
            .validate_select(call.caller, script, controls)
            .map_err(refusal)?;
        controls.check()?;
        self.scripts.install(call.caller, script, controls)
    }

    fn dispatch(&self, call: &Call<'_>, command: Command<'_>) -> Result<Reply, Fault> {
        let tenant = Tenant::from_authenticated(call.caller.tenant);
        let key = command.key()?.ok_or(Fault::Malformed)?;
        let shard = self.router.shard(tenant, key).map_err(refusal)?;
        let script = match command {
            Command::Select(handle, bindings) => {
                call.controls.bind_key(bindings)?;
                Some(self.scripts.get(call.caller, handle)?)
            }
            _ => None,
        };
        let attempt = match command {
            Command::Apply(mutation) => Some(Attempt {
                id: call
                    .mutation_id
                    .and_then(MutationId::decode)
                    .ok_or(Fault::Stale)?,
                mutation,
            }),
            _ => None,
        };
        let context = OwnerCall {
            caller: call.caller,
            shard,
            script: script.as_deref(),
            controls: call.controls,
        };
        let (owner, endpoint) = self.authority.resolve(context).map_err(refusal)?;
        let request = Request {
            request_id: call.id,
            route: Route {
                version: Router::VERSION,
                shards: self.router.shards(),
                shard,
                tenant,
                owner,
            },
        };
        call.controls.check()?;
        if let Some(attempt) = attempt {
            let receipt = endpoint
                .apply(tenant, request, attempt)
                .map_err(write_failure)?;
            return write_reply(attempt.mutation, receipt);
        }
        let read = command.read(call.controls)?;
        let reply = endpoint.read(tenant, request, read).map_err(refusal)?;
        call.controls.check()?;
        match (read, reply) {
            (Read::Typed { .. }, ReadReply::Rows(rows)) if rows.rows().len() <= 1 => {
                Ok(Reply::Rows(rows))
            }
            (Read::Raw(_) | Read::Cache(_), ReadReply::Record(record)) => Ok(Reply::Lookup(record)),
            _ => Err(Fault::Catalog),
        }
    }
}

fn write_reply(mutation: Mutation<'_>, receipt: Receipt) -> Result<Reply, Fault> {
    match (mutation, receipt) {
        (Mutation::Put(..), Receipt::Put(outcome, _)) => Ok(Reply::Put(outcome)),
        (Mutation::Delete(..), Receipt::Delete(outcome)) => Ok(Reply::Delete(outcome)),
        _ => Err(Fault::Unknown),
    }
}

fn write_failure(error: ClusterFault) -> Fault {
    match error {
        ClusterFault::NotCommitted => Fault::Rejected,
        ClusterFault::Ambiguous | ClusterFault::Unavailable => Fault::Unknown,
        other => refusal(other),
    }
}

fn refusal(error: ClusterFault) -> Fault {
    match error {
        ClusterFault::Store(error) => error.into(),
        ClusterFault::Read(error) => error.into(),
        ClusterFault::Tenant => Fault::Denied,
        ClusterFault::Capacity => Fault::Busy,
        ClusterFault::Unproven | ClusterFault::ChangedReplay | ClusterFault::StaleCallback => {
            Fault::Stale
        }
        ClusterFault::Ambiguous => Fault::Fenced,
        ClusterFault::Unsupported => Fault::Unsupported,
        _ => Fault::Unavailable,
    }
}
