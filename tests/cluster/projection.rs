use std::mem::size_of;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use sparsekv::cache::{Cache, CacheError, Fill};
use sparsekv::catalog::{Catalog, Projection, Value};
use sparsekv::cluster::{Fault, ReadReply};
use sparsekv::sql::{PlanId, ReadBatch, ReadError, ReadLimits, ReadMetrics, ReadOptions, ReadPlan};
use sparsekv::{Delete, DeleteOutcome, Error, Get, Kv, Limits, Lookup, Put, PutOutcome};

use crate::model::LIMITS;

pub fn options(cancelled: &AtomicBool) -> ReadOptions<'_> {
    ReadOptions {
        limits: ReadLimits {
            max_script_bytes: 128,
            max_plan_bytes: 1024,
            max_binding_bytes: 64,
            max_visits: 1,
            max_rows: 1,
            max_output_bytes: 256,
            max_owned_bytes: 4096,
        },
        deadline: Instant::now() + Duration::from_secs(60),
        cancelled,
    }
}

// Fill tickets are exercised against a local, permanently empty read-only cache.
struct Miss;

impl Kv for Miss {
    fn limits(&self) -> Limits {
        LIMITS
    }

    fn get(&mut self, get: Get<'_>) -> Result<Lookup, Error> {
        LIMITS.validate_key(get.key)?;
        Ok(Lookup::Missing)
    }

    fn put(&mut self, _: Put<'_>) -> Result<PutOutcome, Error> {
        Err(Error::Unavailable)
    }

    fn delete(&mut self, _: Delete<'_>) -> Result<DeleteOutcome, Error> {
        Err(Error::Unavailable)
    }
}

struct Plan {
    id: PlanId,
    projection: Projection,
    metrics: ReadMetrics,
}

impl ReadPlan for Plan {
    fn id(&self) -> PlanId {
        self.id
    }
    fn projection(&self) -> &Projection {
        &self.projection
    }
    fn metrics(&self) -> ReadMetrics {
        self.metrics
    }
}

pub struct Local {
    instance: u64,
    sequence: u64,
    plan_id: PlanId,
    fills: Cache<Miss>,
    schema: Catalog,
    selection: Projection,
    copies: usize,
}

impl Local {
    pub fn new() -> Result<Self, Fault> {
        // Allocate once per installation. No bits of the process or shard
        // identity can be truncated into a previously issued plan namespace.
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let instance = NEXT
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(1)
            })
            .map_err(|_| Fault::Exhausted)?;
        let schema = Catalog::records();
        let selection = schema
            .projection(&["payload", "revision"])
            .map_err(ReadError::from)?;
        let sequence = 1;
        let plan_id = PlanId::new(instance, sequence).ok_or(Fault::Exhausted)?;
        Ok(Self {
            instance,
            sequence,
            plan_id,
            fills: Cache::new(Miss, 1),
            schema,
            selection,
            copies: 0,
        })
    }

    pub fn id(&self) -> PlanId {
        self.plan_id
    }

    pub fn check(&self, id: PlanId) -> Result<(), ReadError> {
        id.check(self.instance, Some(self.plan_id))
    }

    pub fn begin_fill(&mut self, key: &[u8]) -> Fill {
        self.fills.begin_fill(key).unwrap().1
    }

    pub fn cancel(&mut self, key: &[u8], fill: &Fill) -> Result<(), CacheError> {
        self.fills.cancel_fill(key, fill)
    }

    fn prepare(&mut self, options: ReadOptions<'_>) -> Result<Plan, Fault> {
        let bytes = size_of::<Plan>() + self.selection.columns().len() * size_of::<usize>();
        let metrics = options.prepared(
            "SELECT payload, revision FROM records WHERE key = ?",
            bytes,
            bytes,
        )?;
        let next = self.sequence.checked_add(1).ok_or(Fault::Exhausted)?;
        let id = PlanId::new(self.instance, next).ok_or(Fault::Exhausted)?;
        self.copies += 1;
        let projection = self.selection.clone();
        options.check()?;
        self.sequence = next;
        self.plan_id = id;
        Ok(Plan {
            id,
            projection,
            metrics,
        })
    }

    pub fn project<'a>(
        &mut self,
        options: ReadOptions<'_>,
        lookup: impl FnOnce() -> Option<&'a sparsekv::Record>,
    ) -> Result<ReadReply, Fault> {
        let plan = self.prepare(options)?;
        self.check(plan.id())?;
        // The plan remains owned throughout this call. Lookup borrows the key.
        let mut batch = ReadBatch::new(&plan, &self.schema, options)?
            .scratch(plan.metrics().plan_bytes)?
            .visit(1)?;
        if let Some(record) = lookup() {
            batch = batch
                .check_row(record.value.len() + 16, record.value.len())?
                .push(vec![
                    Value::Binary(record.value.clone()),
                    Value::Revision(record.revision),
                ])?;
        }
        Ok(ReadReply::Rows(batch.finish()?))
    }
}

#[test]
fn projection_storage_is_checked_before_copying_or_accessing_data() {
    use crate::model::{Cluster, KEY, tenant};
    use sparsekv::cluster::{Authority, Read};
    use sparsekv::sql::ReadResource;

    let cluster = Cluster::new(1);
    let caller = tenant(1);
    let request = cluster.request(caller, KEY);
    let server = cluster.server(request.route.owner.node);
    let bindings = [Value::Binary(KEY.to_vec())];
    let cancelled = AtomicBool::new(false);
    let exact = size_of::<Plan>() + 2 * size_of::<usize>();
    let read = |options| {
        server.read(
            caller,
            request,
            Read::Typed {
                bindings: &bindings,
                options,
            },
        )
    };
    let prior = cluster.shard(0).local.id();
    for (plan, memory, limit) in [
        (exact - 1, exact, ReadResource::PlanBytes),
        (exact, exact - 1, ReadResource::OwnedBytes),
    ] {
        let mut budget = options(&cancelled);
        budget.limits.max_plan_bytes = plan;
        budget.limits.max_owned_bytes = memory;
        assert_eq!(read(budget), Err(Fault::Read(ReadError::Limit(limit))));
        let state = cluster.shard(0);
        assert_eq!((state.local.copies, state.reads), (0, 0));
        assert_eq!(state.local.id(), prior);
    }
    let mut budget = options(&cancelled);
    budget.limits.max_plan_bytes = exact;
    budget.limits.max_owned_bytes = exact;
    let ReadReply::Rows(result) = read(budget).unwrap() else {
        panic!("expected typed rows")
    };
    assert!(result.rows().is_empty());
    assert_eq!(result.metrics().peak_owned_bytes, exact);
    let state = cluster.shard(0);
    assert_eq!((state.local.copies, state.reads), (1, 1));
    assert_eq!(state.local.check(prior), Err(ReadError::StalePlan));
}

#[test]
fn a_transient_plan_and_staged_row_share_one_owned_byte_budget() {
    use sparsekv::sql::ReadResource;
    let mut local = Local::new().unwrap();
    let record = sparsekv::Record {
        value: b"binary".to_vec(),
        revision: sparsekv::Revision::new(1, 1).unwrap(),
        expires_at: None,
    };
    let cancelled = AtomicBool::new(false);
    let mut budget = options(&cancelled);
    let plan = size_of::<Plan>() + 2 * size_of::<usize>();
    let exact = plan + size_of::<Vec<Value>>() + 2 * size_of::<Value>() + record.value.len();
    budget.limits.max_owned_bytes = exact - 1;
    assert_eq!(
        local.project(budget, || Some(&record)),
        Err(Fault::Read(ReadError::Limit(ReadResource::OwnedBytes)))
    );
    budget.limits.max_owned_bytes = exact;
    let ReadReply::Rows(result) = local.project(budget, || Some(&record)).unwrap() else {
        panic!("expected typed rows")
    };
    assert_eq!(result.metrics().peak_owned_bytes, exact);
    assert_eq!(result.rows().len(), 1);
}

#[test]
fn exhausted_plan_sequence_cannot_replace_the_active_identity_or_probe_data() {
    let mut local = Local::new().unwrap();
    let previous = local.id();
    local.sequence = u64::MAX;
    let cancelled = AtomicBool::new(false);
    assert_eq!(
        local.project(options(&cancelled), || panic!("must not probe")),
        Err(Fault::Exhausted)
    );
    assert_eq!(local.copies, 0);
    assert_eq!(local.check(previous), Ok(()));
}
