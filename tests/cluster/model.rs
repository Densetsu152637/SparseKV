//! Multi-node test adapter. Each mutex models one durable authority transaction.
//! A mutex is insufficient for real inter-process agreement or crash recovery.

use std::num::{NonZeroU16, NonZeroU64, NonZeroU128};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

use sparsekv::cluster::*;
use sparsekv::{Get, Limits, Lookup};

use crate::participant::{Data, Injection, Participant, Pause};
use crate::projection::Local;

pub const KEY: &[u8] = b"\0\xff\x80";
pub const LIMITS: Limits = Limits {
    max_key_bytes: 64,
    max_value_bytes: 128,
    max_entries: 128,
    max_live_bytes: 8192,
};

pub fn tenant(id: u128) -> Tenant {
    Tenant::from_authenticated(NonZeroU128::new(id).unwrap())
}

pub fn node(id: u64, incarnation: u64) -> Node {
    Node {
        id: NonZeroU64::new(id).unwrap(),
        incarnation: NonZeroU64::new(incarnation).unwrap(),
    }
}

pub fn clock(millis: u64) -> Clock {
    Clock {
        domain: NonZeroU64::MIN,
        millis,
    }
}

pub fn router(shards: u16) -> Router {
    Router::new(NonZeroU16::new(shards).unwrap(), LIMITS.max_key_bytes)
}

pub fn capacity(per_tenant: usize, per_shard: usize, total: usize) -> Capacity {
    Capacity {
        per_tenant,
        per_shard,
        total,
    }
}

pub struct Shard {
    pub ownership: Ownership,
    pub data: Data,
    pub local: Local,
    pub reads: usize,
    pub dispatches: usize,
    pub injection: Injection,
    pub pause: Option<Pause>,
}

impl Shard {
    fn new(router: Router, shard: u16, retention: Retention) -> Self {
        let owner = Owner {
            node: node(1, 1),
            epoch: NonZeroU64::MIN,
        };
        let boundary = Cutoff {
            router,
            shard,
            owner,
            floor: clock(100),
        };
        Self {
            ownership: Ownership::bootstrap(boundary, LIMITS, retention).unwrap(),
            data: Data::default(),
            local: Local::new().expect("initial fixture namespace"),
            reads: 0,
            dispatches: 0,
            injection: Injection::Normal,
            pause: None,
        }
    }

    pub fn freeze(&mut self, now: Clock) -> Snapshot<Data> {
        let mut live = self.data.clone();
        live.reclaim(now);
        let image = self
            .ownership
            .freeze(self.ownership.owner(), Some(now), Some(&live))
            .unwrap();
        self.data = live;
        image
    }

    pub fn activate(
        &mut self,
        target: Node,
        now: Clock,
        image: Option<Snapshot<Data>>,
    ) -> Result<Owner, Fault> {
        let mut staged = None;
        let owner =
            self.ownership
                .activate(target, Some(now), Some(&self.data), image, |mut data| {
                    let local = Local::new()?;
                    data.reclaim(now);
                    staged = Some((data, local));
                    Ok(())
                })?;
        (self.data, self.local) = staged.expect("activation installed a verified image");
        Ok(owner)
    }

    fn observe(&mut self, tx: Transaction, read: Read<'_>) -> Result<ReadReply, Fault> {
        let data = &self.data;
        let observed = &mut self.reads;
        let local = &mut self.local;
        self.ownership.read(tx, read, |route, now, read| {
            let key = read.key()?;
            let mut lookup = || {
                *observed += 1;
                data.lookup(route.tenant, key, now, matches!(read, Read::Cache(_)))
            };
            match read {
                Read::Typed { options, .. } => local.project(options, lookup),
                Read::Raw(_) | Read::Cache(_) => Ok(ReadReply::Record(
                    lookup().cloned().map_or(Lookup::Missing, Lookup::Found),
                )),
            }
        })
    }

    fn execute(
        &mut self,
        tx: Transaction,
        attempt: Attempt<'_>,
        action: Action,
    ) -> Result<Receipt, Fault> {
        let mut participant = Participant {
            owner: self.ownership.owner(),
            data: &mut self.data,
            dispatches: &mut self.dispatches,
            injection: self.injection,
            pause: &mut self.pause,
        };
        let target = match (attempt.mutation.mode(), self.injection) {
            (_, Injection::Unfenced) => Target::Unfenced,
            (Mode::Raw, _) => Target::Store(&mut participant),
            (Mode::WriteThrough | Mode::WriteAside, _) => Target::Source(&mut participant),
        };
        match action {
            Action::Apply => self.ownership.apply(tx, attempt, target),
            Action::Recover => self.ownership.recover(tx, attempt, target),
        }
    }
}

enum Action {
    Apply,
    Recover,
}

pub struct Cluster {
    pub router: Router,
    pub admission: Admission,
    pub available: AtomicBool,
    pub millis: AtomicU64,
    shards: Vec<Mutex<Shard>>,
}

impl Cluster {
    pub fn new(count: u16) -> Self {
        Self::bounded(count, capacity(8, 8, 16), capacity(128, 32, 256))
    }

    pub fn bounded(count: u16, work: Capacity, history: Capacity) -> Self {
        let router = router(count);
        let retention = Retention {
            slots: history,
            window_ms: NonZeroU64::new(1000).unwrap(),
        };
        Self {
            router,
            admission: Admission::new(router, work),
            available: AtomicBool::new(true),
            millis: AtomicU64::new(100),
            shards: (0..count)
                .map(|index| Mutex::new(Shard::new(router, index, retention)))
                .collect(),
        }
    }

    pub fn shard(&self, ordinal: u16) -> MutexGuard<'_, Shard> {
        self.shards[usize::from(ordinal)].lock().unwrap()
    }

    pub fn transaction_active(&self, ordinal: u16) -> bool {
        matches!(
            self.shards[usize::from(ordinal)].try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        )
    }

    pub fn at(&self, millis: u64) {
        self.millis.store(millis, Ordering::Release);
    }

    pub fn now(&self) -> Clock {
        clock(self.millis.load(Ordering::Acquire))
    }

    pub fn request(&self, tenant: Tenant, key: &[u8]) -> Request {
        let shard = self.router.shard(tenant, key).unwrap();
        let owner = self.shard(shard).ownership.owner();
        let route = Route {
            version: Router::VERSION,
            shards: self.router.shards(),
            shard,
            tenant,
            owner,
        };
        Request {
            route,
            request_id: 1,
        }
    }

    pub fn server(&self, node: Node) -> Server<'_> {
        Server {
            cluster: self,
            node,
        }
    }

    pub fn move_to(&self, ordinal: u16, target: Node) {
        let mut shard = self.shard(ordinal);
        let image = shard.freeze(self.now());
        shard.activate(target, self.now(), Some(image)).unwrap();
    }

    pub fn reserve<'a>(&self, caller: Tenant, mutation: Mutation<'a>) -> Attempt<'a> {
        let req = self.request(caller, mutation.key());
        let id = self
            .server(req.route.owner.node)
            .issue(caller, req, mutation)
            .unwrap();
        Attempt { id, mutation }
    }

    pub fn apply(&self, caller: Tenant, attempt: Attempt<'_>) -> Result<Receipt, Fault> {
        let req = self.request(caller, attempt.mutation.key());
        self.server(req.route.owner.node)
            .apply(caller, req, attempt)
    }

    pub fn raw(&self, caller: Tenant, key: &[u8]) -> Result<ReadReply, Fault> {
        let req = self.request(caller, key);
        self.server(req.route.owner.node)
            .read(caller, req, Read::Raw(Get::new(key)))
    }
}

pub struct Server<'a> {
    cluster: &'a Cluster,
    node: Node,
}

impl Server<'_> {
    fn transact<T>(
        &self,
        caller: Tenant,
        request: Request,
        key: &[u8],
        operation: impl FnOnce(&mut Shard, Transaction) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let shard = self.cluster.router.shard(caller, key)?;
        let _permit = self.cluster.admission.acquire(caller, shard)?;
        let mut state = self.cluster.shard(shard);
        let clock = self
            .cluster
            .available
            .load(Ordering::Acquire)
            .then(|| self.cluster.now());
        operation(
            &mut state,
            Transaction {
                caller,
                executing: self.node,
                clock,
                request,
            },
        )
    }
}

impl Authority for Server<'_> {
    fn read(&self, caller: Tenant, request: Request, read: Read<'_>) -> Result<ReadReply, Fault> {
        self.transact(caller, request, read.key()?, |state, tx| {
            state.observe(tx, read)
        })
    }

    fn issue(
        &self,
        caller: Tenant,
        request: Request,
        mutation: Mutation<'_>,
    ) -> Result<MutationId, Fault> {
        self.transact(caller, request, mutation.key(), |state, tx| {
            state.ownership.issue(tx, mutation)
        })
    }

    fn apply(
        &self,
        caller: Tenant,
        request: Request,
        attempt: Attempt<'_>,
    ) -> Result<Receipt, Fault> {
        self.transact(caller, request, attempt.mutation.key(), |state, tx| {
            state.execute(tx, attempt, Action::Apply)
        })
    }

    fn recover(
        &self,
        caller: Tenant,
        request: Request,
        attempt: Attempt<'_>,
    ) -> Result<Receipt, Fault> {
        self.transact(caller, request, attempt.mutation.key(), |state, tx| {
            state.execute(tx, attempt, Action::Recover)
        })
    }
}
