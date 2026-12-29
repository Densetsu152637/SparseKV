use std::mem::size_of;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use sparsekv::cache::{Cache, CacheError, Fill};
use sparsekv::catalog::{Catalog, Projection, Value};
use sparsekv::cluster::{Fault, Node, ReadReply};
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
    plan_id: PlanId,
    fills: Cache<Miss>,
}

impl Local {
    pub fn new(node: Node, shard: u16) -> Self {
        let instance = (node.incarnation.get() << 16) | u64::from(shard);
        Self {
            instance,
            plan_id: PlanId::new(instance, 1).unwrap(),
            fills: Cache::new(Miss, 1),
        }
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

    pub fn project<'a>(
        &self,
        options: ReadOptions<'_>,
        lookup: impl FnOnce() -> Option<&'a sparsekv::Record>,
    ) -> Result<ReadReply, Fault> {
        let schema = Catalog::records();
        let plan = Plan {
            id: self.plan_id,
            projection: schema
                .projection(&["payload", "revision"])
                .map_err(ReadError::from)?,
            metrics: options.prepared(
                "SELECT payload, revision FROM records WHERE key = ?",
                size_of::<Plan>(),
                size_of::<Plan>(),
            )?,
        };
        self.check(plan.id())?;
        let mut batch = ReadBatch::new(&plan, &schema, options)?.visit(1)?;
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
