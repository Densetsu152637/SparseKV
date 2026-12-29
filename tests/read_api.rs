//! Exercise the public interface from a consumer with a single plan slot.
//! Only the two exact scripts below are recognized by this fixture.

use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use sparsekv::catalog::{Catalog, CatalogError, ComponentId, LogicalType, Projection, Value};
use sparsekv::sql::{
    PlanId, PreparedRead, ReadBatch, ReadError, ReadLimits, ReadMetrics, ReadOptions, ReadPlan,
    ReadResource, ReadResult,
};
use sparsekv::{Deadline, Revision};

const SELECT: &str = "SELECT payload, revision FROM records WHERE key = ?";
const WITH_EXPIRY: &str = "SELECT payload, revision, expires_at FROM records WHERE key = ?";
const KEY: &[u8] = b"\0\xff?";
const PAYLOAD: &[u8] = b"\xff\0\x80";
const EMPTY: &[u8] = b"empty";

fn options(cancelled: &AtomicBool) -> ReadOptions<'_> {
    ReadOptions {
        limits: ReadLimits {
            max_script_bytes: 256,
            max_plan_bytes: 1024,
            max_binding_bytes: 64,
            max_visits: 8,
            max_rows: 4,
            max_output_bytes: 1024,
            max_owned_bytes: 4096,
        },
        deadline: Instant::now() + Duration::from_secs(60),
        cancelled,
    }
}

fn revision() -> Revision {
    Revision::new(0xfedc_ba98_7654_3210, 0x0123_4567_89ab_cdef).unwrap()
}

fn bind(key: &[u8]) -> [Value; 1] {
    [Value::Binary(key.to_vec())]
}

#[derive(Debug)]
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

enum AfterRow {
    Complete,
    Cancel,
    Fail,
}

struct Consumer {
    instance: u64,
    sequence: u64,
    active: Option<PlanId>,
    catalog: Catalog,
    lookups: usize,
    temporary_bytes: usize,
    after_row: AfterRow,
}

impl Consumer {
    fn new(instance: u64) -> Self {
        Self {
            instance,
            sequence: 0,
            active: None,
            catalog: Catalog::records(),
            lookups: 0,
            temporary_bytes: 32,
            after_row: AfterRow::Complete,
        }
    }

    fn lookup(&mut self, plan: &Plan, key: &[u8]) -> Result<Option<Vec<Value>>, ReadError> {
        self.lookups += 1;
        let (payload, deadline) = match key {
            KEY => (PAYLOAD, Some(Deadline::from_millis(u64::MAX))),
            EMPTY => (&[][..], None),
            _ => return Ok(None),
        };
        let row = plan
            .projection()
            .project(&self.catalog, |component| match component {
                ComponentId::PAYLOAD => Some(Value::Binary(payload.to_vec())),
                ComponentId::REVISION => Some(Value::Revision(revision())),
                ComponentId::EXPIRES_AT => deadline.map(Value::Deadline),
                _ => panic!("unselected component"),
            })?;
        Ok(Some(row))
    }
}

impl PreparedRead for Consumer {
    type Plan = Plan;

    fn prepare(&mut self, script: &str, options: ReadOptions<'_>) -> Result<Plan, ReadError> {
        options.check_script(script)?;
        let columns: &[&str] = match script {
            SELECT => &["payload", "revision"],
            WITH_EXPIRY => &["payload", "revision", "expires_at"],
            _ => return Err(ReadError::UnsupportedStatement),
        };
        let key = self.catalog.column("key")?;
        if self.catalog.relation() != "records"
            || key.component != ComponentId::KEY
            || key.logical_type != LogicalType::Binary
            || key.nullable
        {
            return Err(ReadError::UnsupportedStatement);
        }
        let projection = self.catalog.projection(columns)?;
        let plan_bytes = size_of::<Plan>() + columns.len() * size_of::<usize>();
        let metrics = options.prepared(script, plan_bytes, plan_bytes)?;
        let sequence = self.sequence.checked_add(1).ok_or(ReadError::Backend)?;
        let id = PlanId::new(self.instance, sequence).ok_or(ReadError::Backend)?;
        self.sequence = sequence;
        self.active = Some(id);
        Ok(Plan {
            id,
            projection,
            metrics,
        })
    }

    fn execute(
        &mut self,
        plan: &Plan,
        bindings: &[Value],
        options: ReadOptions<'_>,
    ) -> Result<ReadResult, ReadError> {
        plan.id().check(self.instance, self.active)?;
        let batch = ReadBatch::new(plan, &self.catalog, options)?;
        let key = options.bind_key(bindings)?;
        // One unsuccessful candidate visit followed by the actual probe.
        let batch = batch.visit(1)?.scratch(self.temporary_bytes)?;
        let scratch = vec![0_u8; self.temporary_bytes].into_boxed_slice();
        let mut batch = batch.visit(1)?;
        if let Some(row) = self.lookup(plan, key)? {
            batch = batch.push(row)?;
            match self.after_row {
                AfterRow::Complete => {}
                AfterRow::Cancel => options.cancelled.store(true, Ordering::Release),
                AfterRow::Fail => return Err(ReadError::Backend),
            }
        }
        drop(scratch);
        batch.finish()
    }

    fn release(&mut self, plan: &Plan) -> Result<(), ReadError> {
        plan.id().check(self.instance, self.active)?;
        self.active = None;
        Ok(())
    }
}

#[test]
fn rebind_binary_key_and_preserve_owned_rows_after_release() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut consumer = Consumer::new(1);
    let plan = consumer.prepare(WITH_EXPIRY, options).unwrap();
    let id = plan.id();
    assert_eq!(
        plan.projection().catalog_id(),
        &Catalog::records().identity()
    );
    let present = consumer.execute(&plan, &bind(KEY), options).unwrap();
    let empty = consumer.execute(&plan, &bind(EMPTY), options).unwrap();
    let missing = consumer.execute(&plan, &bind(b"absent"), options).unwrap();
    assert_eq!(plan.id(), id);
    consumer.release(&plan).unwrap();
    assert_eq!(
        present.into_rows(),
        [vec![
            Value::Binary(PAYLOAD.to_vec()),
            Value::Revision(revision()),
            Value::Deadline(Deadline::from_millis(u64::MAX)),
        ]]
    );
    assert_eq!(
        empty.rows(),
        &[vec![
            Value::Binary(vec![]),
            Value::Revision(revision()),
            Value::Null(LogicalType::Deadline),
        ]]
    );
    assert!(missing.rows().is_empty());
}

#[test]
fn work_and_peak_memory_are_independent_of_result_count() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut consumer = Consumer::new(1);
    let plan = consumer.prepare(SELECT, options).unwrap();
    let preparation = plan.metrics();
    assert_eq!(preparation.visits, 0);
    assert!(preparation.plan_bytes > 0);
    assert_eq!(preparation.peak_owned_bytes, preparation.plan_bytes);
    let hit = consumer.execute(&plan, &bind(KEY), options).unwrap();
    assert_eq!(
        hit.rows(),
        &[vec![
            Value::Binary(PAYLOAD.to_vec()),
            Value::Revision(revision())
        ]]
    );
    assert_eq!(hit.metrics().visits, 2);
    assert_eq!(hit.metrics().output_bytes, 21);
    assert_eq!(hit.metrics().plan_bytes, 0);
    consumer.temporary_bytes += 64;
    let another = consumer.execute(&plan, &bind(KEY), options).unwrap();
    assert_eq!(another.rows(), hit.rows());
    assert_eq!(
        another.metrics().peak_owned_bytes,
        hit.metrics().peak_owned_bytes + 64
    );
    let miss = consumer.execute(&plan, &bind(b"absent"), options).unwrap();
    assert!(miss.rows().is_empty());
    assert_eq!(miss.metrics().visits, 2);
    assert_eq!(miss.metrics().output_bytes, 0);
    assert_eq!(miss.metrics().peak_owned_bytes, 96);
    assert_eq!(plan.metrics(), preparation);
    consumer.release(&plan).unwrap();
}

#[test]
fn reject_write_or_invalid_bindings_without_replacing_the_plan_or_reading_data() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut consumer = Consumer::new(1);
    let plan = consumer.prepare(SELECT, options).unwrap();
    for script in [
        "DELETE FROM records",
        "SELECT key FROM records; DELETE FROM records",
    ] {
        assert_eq!(
            consumer.prepare(script, options).unwrap_err(),
            ReadError::UnsupportedStatement
        );
    }
    for bindings in [
        vec![],
        vec![Value::Binary(vec![])],
        vec![Value::Text("abc".into())],
        vec![Value::Null(LogicalType::Binary)],
        vec![Value::Binary(vec![1]), Value::Binary(vec![2])],
    ] {
        assert_eq!(
            consumer.execute(&plan, &bindings, options),
            Err(ReadError::InvalidBinding)
        );
    }
    assert_eq!(consumer.lookups, 0);
    consumer.release(&plan).unwrap();
}

#[test]
fn foreign_released_and_replaced_handles_cannot_touch_a_live_plan() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut first = Consumer::new(1);
    let mut second = Consumer::new(2);
    let old = first.prepare(SELECT, options).unwrap();
    let other = second.prepare(SELECT, options).unwrap();
    assert_ne!(old.id(), other.id());
    assert_eq!(
        second.execute(&old, &bind(KEY), options),
        Err(ReadError::WrongInstance)
    );
    assert_eq!(second.release(&old), Err(ReadError::WrongInstance));
    second.release(&other).unwrap();
    first.release(&old).unwrap();
    assert_eq!(
        first.execute(&old, &bind(KEY), options),
        Err(ReadError::ReleasedPlan)
    );
    assert_eq!(first.release(&old), Err(ReadError::ReleasedPlan));
    let fresh = first.prepare(SELECT, options).unwrap();
    assert_ne!(old.id(), fresh.id());
    assert_eq!(
        first.execute(&old, &bind(KEY), options),
        Err(ReadError::StalePlan)
    );
    assert_eq!(first.release(&old), Err(ReadError::StalePlan));
    assert_eq!((first.lookups, second.lookups), (0, 0));
    assert_eq!(
        first
            .execute(&fresh, &bind(KEY), options)
            .unwrap()
            .rows()
            .len(),
        1
    );
    first.release(&fresh).unwrap();
    assert!(PlanId::new(0, 1).is_none());
    assert!(PlanId::new(1, 0).is_none());
}

#[test]
fn catalog_version_and_unselected_column_changes_both_invalidate_a_plan() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut consumer = Consumer::new(1);
    let plan = consumer.prepare(SELECT, options).unwrap();
    let original = consumer.catalog.columns().to_vec();
    let mut changed = original.clone();
    changed.pop();
    for (version, columns) in [(2, original), (1, changed)] {
        consumer.catalog = Catalog::new("records", version, columns).unwrap();
        assert_eq!(
            consumer.execute(&plan, &bind(KEY), options),
            Err(ReadError::Catalog(CatalogError::StaleCatalog))
        );
    }
    assert_eq!(consumer.lookups, 0);
    consumer.release(&plan).unwrap();
}

#[test]
fn prepare_checks_inclusive_script_plan_and_memory_limits_before_installing() {
    let cancelled = AtomicBool::new(false);
    let mut options = options(&cancelled);
    let mut consumer = Consumer::new(1);
    let size = size_of::<Plan>() + 2 * size_of::<usize>();
    options.limits.max_script_bytes = SELECT.len();
    options.limits.max_plan_bytes = size;
    options.limits.max_owned_bytes = size;
    let plan = consumer.prepare(SELECT, options).unwrap();
    for (limits, resource) in [
        (
            ReadLimits {
                max_script_bytes: SELECT.len() - 1,
                ..options.limits
            },
            ReadResource::ScriptBytes,
        ),
        (
            ReadLimits {
                max_plan_bytes: size - 1,
                ..options.limits
            },
            ReadResource::PlanBytes,
        ),
        (
            ReadLimits {
                max_owned_bytes: size - 1,
                ..options.limits
            },
            ReadResource::OwnedBytes,
        ),
    ] {
        let limited = ReadOptions { limits, ..options };
        assert_eq!(
            consumer.prepare(SELECT, limited).unwrap_err(),
            ReadError::Limit(resource)
        );
        assert_eq!(consumer.active, Some(plan.id()));
    }
    consumer.release(&plan).unwrap();
}

#[test]
fn execution_limits_accept_the_exact_boundary_and_reject_one_more() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut consumer = Consumer::new(1);
    let plan = consumer.prepare(SELECT, options).unwrap();
    let read = consumer.execute(&plan, &bind(KEY), options).unwrap();
    let peak = read.metrics().peak_owned_bytes;
    let limits = ReadLimits {
        max_plan_bytes: plan.metrics().plan_bytes,
        max_binding_bytes: KEY.len(),
        max_visits: 2,
        max_rows: 1,
        max_output_bytes: 21,
        max_owned_bytes: peak,
        ..options.limits
    };
    let exact = ReadOptions { limits, ..options };
    assert_eq!(consumer.execute(&plan, &bind(KEY), exact), Ok(read));
    for resource in [
        ReadResource::PlanBytes,
        ReadResource::BindingBytes,
        ReadResource::Visits,
        ReadResource::Rows,
        ReadResource::OutputBytes,
        ReadResource::OwnedBytes,
    ] {
        let mut less = exact;
        match resource {
            ReadResource::PlanBytes => less.limits.max_plan_bytes -= 1,
            ReadResource::BindingBytes => less.limits.max_binding_bytes -= 1,
            ReadResource::Visits => less.limits.max_visits -= 1,
            ReadResource::Rows => less.limits.max_rows -= 1,
            ReadResource::OutputBytes => less.limits.max_output_bytes -= 1,
            ReadResource::OwnedBytes => less.limits.max_owned_bytes -= 1,
            _ => unreachable!(),
        }
        assert_eq!(
            consumer.execute(&plan, &bind(KEY), less),
            Err(ReadError::Limit(resource))
        );
    }
    assert_eq!(
        consumer
            .execute(&plan, &bind(KEY), exact)
            .unwrap()
            .rows()
            .len(),
        1
    );
    consumer.release(&plan).unwrap();
}

#[test]
fn cancelled_or_expired_requests_fail_before_admission() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut consumer = Consumer::new(1);
    let plan = consumer.prepare(SELECT, options).unwrap();
    let expired = ReadOptions {
        deadline: Instant::now(),
        ..options
    };
    assert_eq!(
        consumer.prepare(SELECT, expired).unwrap_err(),
        ReadError::DeadlineExceeded
    );
    assert_eq!(
        consumer.execute(&plan, &bind(KEY), expired),
        Err(ReadError::DeadlineExceeded)
    );
    cancelled.store(true, Ordering::Release);
    assert_eq!(
        consumer.prepare(SELECT, options).unwrap_err(),
        ReadError::Cancelled
    );
    assert_eq!(
        consumer.execute(&plan, &bind(KEY), expired),
        Err(ReadError::Cancelled)
    );
    assert_eq!(consumer.lookups, 0);
    consumer.release(&plan).unwrap();
}

#[test]
fn cancellation_and_failure_after_staging_do_not_publish_rows() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut consumer = Consumer::new(1);
    let plan = consumer.prepare(SELECT, options).unwrap();
    consumer.after_row = AfterRow::Fail;
    assert_eq!(
        consumer.execute(&plan, &bind(KEY), options),
        Err(ReadError::Backend)
    );
    consumer.after_row = AfterRow::Cancel;
    assert_eq!(
        consumer.execute(&plan, &bind(KEY), options),
        Err(ReadError::Cancelled)
    );
    assert_eq!(consumer.lookups, 2);
    consumer.release(&plan).unwrap();
}

#[test]
fn a_second_invalid_or_over_budget_row_discards_the_first() {
    let cancelled = AtomicBool::new(false);
    let mut options = options(&cancelled);
    let mut consumer = Consumer::new(1);
    let plan = consumer.prepare(SELECT, options).unwrap();
    let row = || vec![Value::Binary(vec![]), Value::Revision(revision())];
    let two = |options, second| {
        ReadBatch::new(&plan, &consumer.catalog, options)?
            .push(row())?
            .push(second)?
            .finish()
    };
    assert_eq!(two(options, vec![]), Err(ReadError::InvalidRow));
    assert_eq!(
        two(
            options,
            vec![
                Value::Null(LogicalType::Binary),
                Value::Revision(revision())
            ]
        ),
        Err(ReadError::Catalog(CatalogError::MissingRequired(
            ComponentId::PAYLOAD
        )))
    );
    options.limits.max_output_bytes = 36;
    assert_eq!(two(options, row()).unwrap().rows().len(), 2);
    options.limits.max_output_bytes = 35;
    assert_eq!(
        two(options, row()),
        Err(ReadError::Limit(ReadResource::OutputBytes))
    );
    options.limits.max_rows = 1;
    assert_eq!(
        two(options, row()),
        Err(ReadError::Limit(ReadResource::Rows))
    );
    consumer.release(&plan).unwrap();
}

#[test]
fn counter_overflow_is_a_limit_error_and_spare_bytes_count_as_owned() {
    let cancelled = AtomicBool::new(false);
    let mut options = options(&cancelled);
    let mut consumer = Consumer::new(1);
    let plan = consumer.prepare(SELECT, options).unwrap();
    options.limits.max_visits = u64::MAX;
    options.limits.max_owned_bytes = usize::MAX;
    let batch = || ReadBatch::new(&plan, &consumer.catalog, options).unwrap();
    assert!(matches!(
        batch().visit(u64::MAX).unwrap().visit(1),
        Err(ReadError::Limit(ReadResource::Visits))
    ));
    let row = || {
        vec![
            Value::Binary(Vec::with_capacity(256)),
            Value::Revision(revision()),
        ]
    };
    assert!(matches!(
        batch().scratch(usize::MAX).unwrap().push(row()),
        Err(ReadError::Limit(ReadResource::OwnedBytes))
    ));
    let result = batch()
        .scratch(11)
        .unwrap()
        .push(row())
        .unwrap()
        .scratch(0)
        .unwrap()
        .finish()
        .unwrap();
    assert_eq!(result.metrics().output_bytes, 18);
    assert!(
        result.metrics().peak_owned_bytes >= 267 + size_of::<Vec<Value>>() + 2 * size_of::<Value>()
    );
    consumer.release(&plan).unwrap();
}
