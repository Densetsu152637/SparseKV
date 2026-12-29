//! Each shard has its own transaction lock. Placement discovery and handoff
//! are separate from the access, so stale routing is an observable race.
use super::{
    common::Hook,
    participant::{Data, Injection, Participant},
    sql,
};
use sparsekv::{
    Lookup,
    cluster::*,
    sql::{ReadError, ReadOptions},
};
use sparsekv_service::{
    Caller,
    cluster::{ClusterAuthority, OwnerCall},
};
use std::{
    collections::HashSet,
    num::{NonZeroU16, NonZeroU64, NonZeroU128},
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicU64, Ordering::SeqCst},
    },
};

pub const KEY: &[u8] = b"\x00\xff\x80";
pub const LIMITS: sparsekv::Limits = sparsekv::Limits {
    max_key_bytes: 64,
    max_value_bytes: 128,
    max_entries: 128,
    max_live_bytes: 8192,
};
pub const WINDOW: u64 = 1000;

pub fn tenant(id: u128) -> Tenant {
    Tenant::from_authenticated(NonZeroU128::new(id).unwrap())
}

fn node(id: u64) -> Node {
    let n = NonZeroU64::new(id).unwrap();
    Node {
        id: n,
        incarnation: n,
    }
}

#[derive(Default, Clone, PartialEq, Eq)]
struct Image {
    data: Data,
    // Final non-commit proof held back until the participant can communicate.
    rejected: HashSet<MutationId>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Loss {
    None,
    Before,
    After,
}

pub struct Shard {
    pub ownership: Ownership,
    image: Image,
    pub loss: Loss,
    pub dispatches: usize,
    pub reads: usize,
    pub last_request: u64,
    pub last_mode: Option<Mode>,
}

impl Shard {
    fn new(router: Router, shard: u16) -> Self {
        let cutoff = Cutoff {
            router,
            shard,
            owner: Owner {
                node: node(u64::from(shard % 2) + 1),
                epoch: NonZeroU64::MIN,
            },
            floor: clock(100),
        };
        let retention = Retention {
            window_ms: NonZeroU64::new(WINDOW).unwrap(),
            slots: Capacity {
                per_tenant: 64,
                per_shard: 32,
                total: 128,
            },
        };
        Self {
            ownership: Ownership::bootstrap(cutoff, LIMITS, retention).unwrap(),
            image: Image::default(),
            loss: Loss::None,
            dispatches: 0,
            reads: 0,
            last_request: 0,
            last_mode: None,
        }
    }

    fn transfer(&mut self, target: Node, now: Clock) {
        let old = self.ownership.owner();
        let image = self
            .ownership
            .freeze(old, Some(now), Some(&self.image))
            .unwrap();
        let mut installed = None;
        self.ownership
            .activate(target, Some(now), Some(&self.image), Some(image), |image| {
                installed = Some(image);
                Ok(())
            })
            .unwrap();
        self.image = installed.unwrap();
        assert_eq!(self.ownership.owner().epoch.get(), old.epoch.get() + 1);
    }
}

fn clock(millis: u64) -> Clock {
    Clock {
        domain: NonZeroU64::MIN,
        millis,
    }
}

pub struct Farm {
    pub router: Router,
    shards: Vec<Mutex<Shard>>,
    now: AtomicU64,
    incarnation: AtomicU64,
    pub agreed: AtomicBool,
    pub resolved: Hook,
    pub participant: Hook,
}

impl Farm {
    pub fn new() -> Self {
        let count = NonZeroU16::new(4).unwrap();
        let router = Router::new(count, LIMITS.max_key_bytes);
        Self {
            router,
            shards: (0..count.get())
                .map(|i| Mutex::new(Shard::new(router, i)))
                .collect(),
            now: AtomicU64::new(100),
            incarnation: AtomicU64::new(3),
            agreed: AtomicBool::new(true),
            resolved: Hook::default(),
            participant: Hook::default(),
        }
    }

    pub fn shard(&self, index: u16) -> MutexGuard<'_, Shard> {
        self.shards[usize::from(index)].lock().unwrap()
    }

    pub fn index(&self, tenant: Tenant, key: &[u8]) -> u16 {
        self.router.shard(tenant, key).unwrap()
    }

    pub fn at(&self, millis: u64) {
        self.now.store(millis, SeqCst);
    }

    fn now(&self) -> Clock {
        clock(self.now.load(SeqCst))
    }

    pub fn move_shard(&self, index: u16) {
        self.shard(index)
            .transfer(node(self.incarnation.fetch_add(1, SeqCst)), self.now());
    }

    fn direct(&self, tenant: Tenant, key: &[u8]) -> (Endpoint<'_>, Request) {
        let shard = self.index(tenant, key);
        let owner = self.shard(shard).ownership.owner();
        let route = Route {
            version: Router::VERSION,
            shards: self.router.shards(),
            shard,
            tenant,
            owner,
        };
        let endpoint = Endpoint {
            farm: self,
            tenant,
            node: owner.node,
            controls: None,
            script: None,
        };
        (
            endpoint,
            Request {
                request_id: 800,
                route,
            },
        )
    }

    pub fn reserve<'m>(&self, tenant: Tenant, mutation: Mutation<'m>) -> Attempt<'m> {
        let (endpoint, request) = self.direct(tenant, mutation.key());
        let id = endpoint.issue(tenant, request, mutation).unwrap();
        Attempt { id, mutation }
    }

    pub fn apply(&self, tenant: Tenant, attempt: Attempt<'_>) -> Result<Receipt, Fault> {
        let (endpoint, request) = self.direct(tenant, attempt.mutation.key());
        endpoint.apply(tenant, request, attempt)
    }

    pub fn recover(&self, tenant: Tenant, attempt: Attempt<'_>) -> Result<Receipt, Fault> {
        let (endpoint, request) = self.direct(tenant, attempt.mutation.key());
        endpoint.recover(tenant, request, attempt)
    }

    pub fn read(
        &self,
        tenant: Tenant,
        read: Read<'_>,
        script: Option<&str>,
    ) -> Result<ReadReply, Fault> {
        let (mut endpoint, request) = self.direct(tenant, read.key()?);
        endpoint.script = script;
        endpoint.read(tenant, request, read)
    }
}

impl ClusterAuthority for Farm {
    fn validate_select(
        &self,
        _: Caller,
        script: &str,
        controls: ReadOptions<'_>,
    ) -> Result<(), Fault> {
        sql::validate(script, controls)?;
        Ok(())
    }

    fn resolve<'a>(&'a self, call: OwnerCall<'a>) -> Result<(Owner, impl Authority + 'a), Fault> {
        let owner = self.shard(call.shard).ownership.owner();
        // Deliberately release the transaction lock before dispatch. A move
        // between this read and the owner's operation must invalidate access.
        self.resolved.wait();
        Ok((
            owner,
            Endpoint {
                farm: self,
                tenant: Tenant::from_authenticated(call.caller.tenant),
                node: owner.node,
                controls: Some(call.controls),
                script: call.script,
            },
        ))
    }
}

struct Endpoint<'a> {
    farm: &'a Farm,
    tenant: Tenant,
    node: Node,
    controls: Option<ReadOptions<'a>>,
    script: Option<&'a str>,
}

impl Endpoint<'_> {
    fn transact<T>(
        &self,
        caller: Tenant,
        request: Request,
        action: impl FnOnce(&mut Shard, Transaction) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        if caller != self.tenant {
            return Err(Fault::Tenant);
        }
        let mut shard = self.farm.shard(request.route.shard);
        if let Some(options) = self.controls {
            options.check()?;
        }
        shard.last_request = request.request_id;
        let tx = Transaction {
            caller,
            executing: self.node,
            clock: self.farm.agreed.load(SeqCst).then(|| self.farm.now()),
            request,
        };
        action(&mut shard, tx)
    }

    fn write(
        &self,
        tenant: Tenant,
        request: Request,
        attempt: Attempt<'_>,
        action: Action,
    ) -> Result<Receipt, Fault> {
        self.transact(tenant, request, |state, tx| {
            let mut pause = None;
            let participant = Participant {
                owner: state.ownership.owner(),
                data: &mut state.image.data,
                dispatches: &mut state.dispatches,
                injection: if state.loss == Loss::After {
                    Injection::UnknownAfterCommit
                } else {
                    Injection::Normal
                },
                pause: &mut pause,
            };
            let mut source = Decisions {
                participant,
                mode: &mut state.last_mode,
                loss: state.loss,
                rejected: &mut state.image.rejected,
                hook: &self.farm.participant,
            };
            let target = match attempt.mutation.mode() {
                Mode::Raw => Target::Store(&mut source),
                Mode::WriteAside | Mode::WriteThrough => Target::Source(&mut source),
            };
            match action {
                Action::Apply => state.ownership.apply(tx, attempt, target),
                Action::Recover => state.ownership.recover(tx, attempt, target),
            }
        })
    }
}

enum Action {
    Apply,
    Recover,
}

impl Authority for Endpoint<'_> {
    fn read(&self, caller: Tenant, request: Request, read: Read<'_>) -> Result<ReadReply, Fault> {
        self.transact(caller, request, |state, tx| {
            let data = &state.image.data;
            let reads = &mut state.reads;
            state.ownership.read(tx, read, |route, now, read| {
                *reads += 1;
                match read {
                    Read::Typed { bindings, options } => {
                        let script = self.script.ok_or(ReadError::UnsupportedStatement)?;
                        let view = sql::View {
                            data,
                            tenant: route.tenant,
                            now,
                        };
                        Ok(ReadReply::Rows(sql::execute(
                            view, script, bindings, options,
                        )?))
                    }
                    Read::Raw(get) | Read::Cache(get) => {
                        let record =
                            data.lookup(route.tenant, get.key, now, matches!(read, Read::Cache(_)));
                        Ok(ReadReply::Record(
                            record.cloned().map_or(Lookup::Missing, Lookup::Found),
                        ))
                    }
                }
            })
        })
    }

    fn issue(
        &self,
        caller: Tenant,
        request: Request,
        mutation: Mutation<'_>,
    ) -> Result<MutationId, Fault> {
        self.transact(caller, request, |state, tx| {
            state.ownership.issue(tx, mutation)
        })
    }

    fn apply(
        &self,
        caller: Tenant,
        request: Request,
        attempt: Attempt<'_>,
    ) -> Result<Receipt, Fault> {
        self.write(caller, request, attempt, Action::Apply)
    }

    fn recover(
        &self,
        caller: Tenant,
        request: Request,
        attempt: Attempt<'_>,
    ) -> Result<Receipt, Fault> {
        self.write(caller, request, attempt, Action::Recover)
    }
}

struct Decisions<'a> {
    participant: Participant<'a>,
    loss: Loss,
    mode: &'a mut Option<Mode>,
    rejected: &'a mut HashSet<MutationId>,
    hook: &'a Hook,
}

impl FencedParticipant for Decisions<'_> {
    fn commit(&mut self, effect: &Effect<'_>) -> Result<Receipt, EffectError> {
        self.hook.wait();
        *self.mode = Some(effect.attempt.mutation.mode());
        if self.loss == Loss::Before {
            assert!(self.rejected.insert(effect.attempt.id));
            return Err(EffectError::Unknown);
        }
        self.participant.commit(effect)
    }

    fn recover(&mut self, effect: &Effect<'_>) -> Result<Receipt, EffectError> {
        if self.loss != Loss::None {
            return Err(EffectError::Unknown);
        }
        if self.rejected.remove(&effect.attempt.id) {
            return Err(EffectError::Rejected);
        }
        self.participant.recover(effect)
    }
}
