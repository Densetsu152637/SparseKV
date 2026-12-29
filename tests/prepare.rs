//! Exercise the real parser, typed binder and cache from an external crate.
//! This deterministic source observes exactly when evaluation starts.

use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use sparsekv::Revision;
use sparsekv::catalog::{
    Catalog, CatalogError, Column, ComponentId, LogicalType, Projection, Value,
};
use sparsekv::sql::{
    PreparedRead, ReadBatch, ReadError, ReadLimits, ReadOptions, ReadPlan, ReadResource,
    ReadSource, Reader,
};

const KEY: &str = "SELECT key FROM records WHERE key = ?";
const PAYLOAD: &str = "SELECT payload FROM records WHERE key = ?";
const BOTH: &str = "SELECT key, payload FROM records WHERE key = ?";
const UNSUPPORTED: ReadError = ReadError::UnsupportedStatement;
const PLAN_LIMIT: ReadError = ReadError::Limit(ReadResource::PlanBytes);

fn options(cancelled: &AtomicBool) -> ReadOptions<'_> {
    ReadOptions {
        limits: ReadLimits {
            max_script_bytes: 32 * 1024,
            max_plan_bytes: 4096,
            max_binding_bytes: 128,
            max_visits: 64,
            max_rows: 64,
            max_output_bytes: 8192,
            max_owned_bytes: 16384,
        },
        deadline: Instant::now() + Duration::from_secs(60),
        cancelled,
    }
}

fn binary(key: &[u8]) -> Value {
    Value::Binary(key.to_vec())
}

#[derive(Default)]
enum Outcome {
    #[default]
    Complete,
    Cancel,
    Fail,
}

struct Source {
    catalog: Catalog,
    calls: usize,
    allocated_rows: usize,
    outcome: Outcome,
    scratch: usize,
}

fn reader(count: usize, bytes: usize) -> Reader<Source> {
    let source = Source {
        catalog: Catalog::records(),
        calls: 0,
        allocated_rows: 0,
        outcome: Outcome::Complete,
        scratch: 0,
    };
    Reader::new(source, count, bytes).unwrap()
}

impl ReadSource for Source {
    fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    fn read<'a>(
        &mut self,
        projection: &'a Projection,
        keys: &[&[u8]],
        options: ReadOptions<'a>,
        mut batch: ReadBatch<'a>,
    ) -> Result<ReadBatch<'a>, ReadError> {
        self.calls += 1;
        batch = batch.scratch(self.scratch)?;
        for &key in keys {
            batch = batch.visit(1)?;
            if key == b"absent" {
                continue;
            }
            let mut buffers = 0;
            let mut scalars = 0;
            for column in projection.columns() {
                match column.component {
                    ComponentId::KEY => buffers += key.len(),
                    ComponentId::PAYLOAD => buffers += 3,
                    ComponentId::REVISION => scalars += 16,
                    ComponentId::EXPIRES_AT => {}
                    _ => scalars += 8,
                }
            }
            batch = batch.check_row(buffers + scalars, buffers)?;
            self.allocated_rows += 1;
            let mut row = Vec::with_capacity(projection.columns().len());
            for column in projection.columns() {
                row.push(match column.component {
                    ComponentId::KEY => binary(key),
                    ComponentId::PAYLOAD => binary(b"row"),
                    ComponentId::REVISION => Value::Revision(Revision::new(7, 1).unwrap()),
                    ComponentId::EXPIRES_AT => Value::Null(LogicalType::Deadline),
                    id => Value::UInt64(u64::from(id.get())),
                });
            }
            batch = batch.push(row)?;
            match self.outcome {
                Outcome::Complete => {}
                Outcome::Fail => return Err(ReadError::Backend),
                Outcome::Cancel => options.cancelled.store(true, Ordering::Release),
            }
        }
        Ok(batch)
    }
}

#[test]
fn binary_rebinding_validates_before_evaluation() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut db = reader(1, 4096);
    let plan = db.prepare(BOTH, options).unwrap();
    assert_eq!(plan.metrics().visits, 0);
    for bindings in [
        vec![],
        vec![binary(b"")],
        vec![Value::Text("a".into())],
        vec![Value::Null(LogicalType::Binary)],
        vec![Value::UInt64(1)],
        vec![binary(b"a"), binary(b"b")],
    ] {
        assert_eq!(
            db.execute(&plan, &bindings, options),
            Err(ReadError::InvalidBinding)
        );
    }
    assert_eq!(db.source_mut().calls, 0);
    let first = binary(b"\0\xff?; '");
    let result = db
        .execute(&plan, std::slice::from_ref(&first), options)
        .unwrap();
    assert_eq!(
        db.execute(&plan, &[binary(b"b")], options).unwrap().rows(),
        &[vec![binary(b"b"), binary(b"row")]]
    );
    db.release(&plan).unwrap();
    assert_eq!(result.rows(), &[vec![first, binary(b"row")]]);
}

#[test]
fn all_placeholders_share_one_binding_budget_and_source_call() {
    let cancelled = AtomicBool::new(false);
    let mut options = options(&cancelled);
    let mut db = reader(2, 4096);
    let script = format!("{KEY};select key from records where ((key=?));{KEY};");
    let plan = db.prepare(&script, options).unwrap();
    let short = [binary(b"a"), binary(b"b")];
    assert_eq!(
        db.execute(&plan, &short, options),
        Err(ReadError::InvalidBinding)
    );
    let invalid = [binary(b"a"), binary(b"b"), Value::Boolean(true)];
    assert_eq!(
        db.execute(&plan, &invalid, options),
        Err(ReadError::InvalidBinding)
    );
    let keys = [binary(b"a"), binary(b"bc"), binary(b"a")];
    options.limits.max_binding_bytes = 3;
    assert_eq!(
        db.execute(&plan, &keys, options),
        Err(ReadError::Limit(ReadResource::BindingBytes))
    );
    assert_eq!(db.source_mut().calls, 0);
    options.limits.max_binding_bytes = 4;
    let rows = db.execute(&plan, &keys, options).unwrap();
    assert_eq!(db.source_mut().calls, 1);
    assert_eq!(rows.metrics().visits, 3);
    assert_eq!(
        rows.rows(),
        &[vec![binary(b"a")], vec![binary(b"bc")], vec![binary(b"a")]]
    );
}

#[test]
fn invalid_scripts_leave_the_live_cache_untouched() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut db = reader(1, 4096);
    let live = db.prepare(KEY, options).unwrap();
    let usage = db.cache_usage();
    for invalid in [
        "",
        " ",
        ";",
        "SELECT * FROM records WHERE key = ?",
        "SELECT count(key) FROM records WHERE key = ?",
        "SELECT key FROM records WHERE key = 'literal'",
        "SELECT key FROM records WHERE payload = ?",
        "SELECT key FROM records WHERE key = ? OR key = ?",
        "SELECT key FROM records WHERE (key = ?",
        "SELECT key FROM records WHERE key = ?)",
        "SELECT key FROM records WHERE key = ? -- comment",
        "SELECT key FROM records WHERE key = ?\0",
        "SELECT key FROM records WHERE key = ?\u{200b}",
        "SELECT key FROM records WHERE key = ?;;",
        "SELECT key FROM records WHERE key = ?; DROP TABLE records",
        "DELETE FROM records; SELECT key FROM records WHERE key = ?",
        "SELECT key FROM records WHERE key = ?; UPDATE records SET payload = ?",
        "SELECT key FROM records WHERE key = ?; BEGIN; COMMIT",
        "SELECT key FROM records WHERE key = ?; SELECT payload FROM records WHERE key = ?",
    ] {
        assert_eq!(
            db.prepare(invalid, options).unwrap_err(),
            UNSUPPORTED,
            "{invalid:?}"
        );
        assert_eq!(db.cache_usage(), usage);
    }
    assert_eq!(db.source_mut().calls, 0);
    db.execute(&live, &[binary(b"k")], options).unwrap();
}

fn custom_catalog(width: u32) -> Catalog {
    let key = Column::required("key", ComponentId::KEY, LogicalType::Binary);
    let fields = (0..width).map(|i| {
        Column::required(
            format!("field_{i}"),
            ComponentId::new(100 + i),
            LogicalType::UInt64,
        )
    });
    Catalog::new("events", 3, std::iter::once(key).chain(fields)).unwrap()
}

fn custom_script(width: u32) -> String {
    let fields = (0..width).map(|i| format!("field_{i}")).collect::<Vec<_>>();
    format!("SELECT {} FROM events WHERE key = ?", fields.join(","))
}

#[test]
fn only_catalog_names_and_the_required_binary_key_resolve() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut db = reader(1, 4096);
    for (script, error) in [
        (
            "SELECT private FROM records WHERE key = ?",
            CatalogError::UnknownColumn,
        ),
        (
            "SELECT KEY FROM records WHERE key = ?",
            CatalogError::InvalidIdentifier,
        ),
        (
            "SELECT key, key FROM records WHERE key = ?",
            CatalogError::DuplicateName,
        ),
        (
            "SELECT key FROM records WHERE hidden = ?",
            CatalogError::UnknownColumn,
        ),
    ] {
        assert_eq!(
            db.prepare(script, options).unwrap_err(),
            ReadError::Catalog(error)
        );
    }
    for key in [
        Column::optional("key", ComponentId::KEY, LogicalType::Binary),
        Column::required("key", ComponentId::PAYLOAD, LogicalType::Binary),
        Column::required("key", ComponentId::KEY, LogicalType::Text),
    ] {
        db.source_mut().catalog = Catalog::new("records", 1, [key]).unwrap();
        assert_eq!(db.prepare(KEY, options).unwrap_err(), UNSUPPORTED);
    }
    db.source_mut().catalog = custom_catalog(2);
    assert_eq!(db.prepare(KEY, options).unwrap_err(), UNSUPPORTED);
    let plan = db
        .prepare("SeLeCt field_1,field_0 FROM events WHERE key=?", options)
        .unwrap();
    assert_eq!(
        db.execute(&plan, &[binary(b"x")], options).unwrap().rows(),
        &[vec![Value::UInt64(101), Value::UInt64(100)]]
    );
}

#[test]
fn script_statement_depth_and_width_limits_are_inclusive() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut db = reader(1, 4096);
    let exact = format!("{KEY:<16384}");
    db.prepare(&exact, options).unwrap();
    assert_eq!(
        db.prepare(&(exact + " "), options).unwrap_err(),
        ReadError::Limit(ReadResource::ScriptBytes)
    );
    db.prepare(&format!("{KEY};").repeat(32), options).unwrap();
    assert_eq!(
        db.prepare(&format!("{KEY};").repeat(33), options)
            .unwrap_err(),
        UNSUPPORTED
    );
    let nested = |depth| {
        format!(
            "SELECT key FROM records WHERE {}key=?{}",
            "(".repeat(depth),
            ")".repeat(depth)
        )
    };
    db.prepare(&nested(16), options).unwrap();
    assert_eq!(db.prepare(&nested(17), options).unwrap_err(), UNSUPPORTED);
    db.source_mut().catalog = custom_catalog(33);
    db.prepare(&custom_script(32), options).unwrap();
    assert_eq!(
        db.prepare(&custom_script(33), options).unwrap_err(),
        UNSUPPORTED
    );
}

#[test]
fn catalog_changes_reject_reuse_but_allow_release() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut db = reader(1, 4096);
    let original = Catalog::records();
    for updated in [
        Catalog::new("records", 2, original.columns().to_vec()).unwrap(),
        Catalog::new("records", 1, original.columns()[..3].to_vec()).unwrap(),
    ] {
        db.source_mut().catalog = original.clone();
        let plan = db.prepare(KEY, options).unwrap();
        db.source_mut().catalog = updated;
        assert_eq!(
            db.execute(&plan, &[binary(b"x")], options),
            Err(ReadError::Catalog(CatalogError::StaleCatalog))
        );
        db.release(&plan).unwrap();
    }
    assert_eq!(db.source_mut().calls, 0);
}

#[test]
fn fifo_reuses_slots_without_reviving_evicted_or_released_handles() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut db = reader(2, 4096);
    let first = db.prepare(KEY, options).unwrap();
    let second = db.prepare(PAYLOAD, options).unwrap();
    assert_eq!(db.cache_usage().plans, 2);
    let keys = [binary(b"x")];
    db.execute(&first, &keys, options).unwrap();
    let third = db.prepare(BOTH, options).unwrap();
    assert_ne!(first.id(), third.id());
    assert_eq!(db.cache_usage().plans, 2);
    assert_eq!(db.cache_usage().peak_plans, 2);
    assert_eq!(
        db.execute(&first, &keys, options),
        Err(ReadError::StalePlan)
    );
    assert_eq!(db.release(&first), Err(ReadError::StalePlan));
    assert_eq!(db.source_mut().calls, 1);
    db.execute(&second, &keys, options).unwrap();
    let alias = third.clone();
    db.release(&third).unwrap();
    assert_eq!(
        db.execute(&alias, &keys, options),
        Err(ReadError::ReleasedPlan)
    );
    let fresh = db.prepare(BOTH, options).unwrap();
    assert_ne!(fresh.id(), third.id());
    assert_eq!(
        db.execute(&alias, &keys, options),
        Err(ReadError::StalePlan)
    );
    db.execute(&fresh, &keys, options).unwrap();
    db.release(&second).unwrap();
    db.release(&fresh).unwrap();
    assert_eq!((db.cache_usage().plans, db.cache_usage().bytes), (0, 0));
    db.prepare(KEY, options).unwrap();
}

#[test]
fn foreign_plan_is_rejected_even_after_restart_with_identical_slots() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let original = reader(1, 4096).prepare(KEY, options).unwrap();
    let mut restarted = reader(1, 4096);
    let fresh = restarted.prepare(KEY, options).unwrap();
    assert_ne!(original.id(), fresh.id());
    assert_eq!(
        restarted.execute(&original, &[binary(b"x")], options),
        Err(ReadError::WrongInstance)
    );
    assert_eq!(restarted.release(&original), Err(ReadError::WrongInstance));
    assert_eq!(restarted.source_mut().calls, 0);
    restarted.execute(&fresh, &[binary(b"x")], options).unwrap();
}

#[test]
fn exact_plan_budget_rejects_one_extra_binding_byte_without_eviction() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut sample = reader(3, 4096);
    let script = format!("{BOTH};{BOTH}");
    let bytes = sample.prepare(BOTH, options).unwrap().metrics().plan_bytes;
    let wide = sample
        .prepare(&script, options)
        .unwrap()
        .metrics()
        .plan_bytes;
    assert_eq!(wide, bytes + 1);
    let mut db = reader(8, bytes);
    let exact = db.prepare(BOTH, options).unwrap();
    assert_eq!(db.cache_usage().bytes, bytes);
    assert_eq!(db.prepare(&script, options).unwrap_err(), PLAN_LIMIT);
    assert_eq!(db.cache_usage().peak_bytes, bytes);
    db.execute(&exact, &[binary(b"x")], options).unwrap();
    db.release(&exact).unwrap();
    assert_eq!(db.cache_usage().bytes, 0);
    assert_eq!(db.cache_usage().plans, 0);
    assert_eq!(db.prepare(&script, options).unwrap_err(), PLAN_LIMIT);
    db.prepare(BOTH, options).unwrap();
    assert_eq!(
        reader(0, bytes).prepare(KEY, options).unwrap_err(),
        PLAN_LIMIT
    );
    assert_eq!(reader(1, 0).prepare(KEY, options).unwrap_err(), PLAN_LIMIT);
}

#[test]
fn combined_bytes_crossing_by_one_retire_only_the_oldest_plan() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let bytes = reader(3, 4096)
        .prepare(BOTH, options)
        .unwrap()
        .metrics()
        .plan_bytes;
    let mut db = reader(8, 3 * bytes - 1);
    let first = db.prepare(BOTH, options).unwrap();
    let second = db
        .prepare("SELECT payload,key FROM records WHERE key=?", options)
        .unwrap();
    assert_eq!(db.cache_usage().bytes, 2 * bytes);
    let third = db
        .prepare("SELECT key,revision FROM records WHERE key=?", options)
        .unwrap();
    let usage = db.cache_usage();
    assert_eq!((usage.plans, usage.peak_plans), (2, 2));
    assert_eq!((usage.bytes, usage.peak_bytes), (2 * bytes, 2 * bytes));
    let keys = [binary(b"test")];
    assert_eq!(
        db.execute(&first, &keys, options),
        Err(ReadError::StalePlan)
    );
    db.execute(&second, &keys, options).unwrap();
    db.execute(&third, &keys, options).unwrap();
}

#[test]
fn larger_projection_can_require_multiple_evictions() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let bytes = reader(1, 4096)
        .prepare(KEY, options)
        .unwrap()
        .metrics()
        .plan_bytes;
    let mut db = reader(8, 4 * bytes);
    db.source_mut().catalog = custom_catalog(32);
    for _ in 0..4 {
        db.prepare(&custom_script(1), options).unwrap();
    }
    assert_eq!(db.cache_usage().bytes, 4 * bytes);
    let wide = db.prepare(&custom_script(32), options).unwrap();
    let cost = wide.metrics().plan_bytes;
    assert_eq!(cost, bytes + 31 * size_of::<usize>());
    assert_eq!(db.cache_usage().plans, 1 + (4 * bytes - cost) / bytes);
    assert_eq!(
        db.cache_usage().bytes,
        cost + ((4 * bytes - cost) / bytes) * bytes
    );
    assert_eq!(db.cache_usage().peak_bytes, 4 * bytes);
}

#[test]
fn tighter_operation_limits_do_not_replace_or_evaluate_the_plan() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut db = reader(1, 4096);
    let sample = db.prepare(BOTH, options).unwrap().metrics();
    let mut exact = options;
    exact.limits.max_script_bytes = BOTH.len();
    exact.limits.max_plan_bytes = sample.plan_bytes;
    exact.limits.max_owned_bytes = sample.peak_owned_bytes;
    let live = db.prepare(BOTH, exact).unwrap();
    assert!(sample.peak_owned_bytes > sample.plan_bytes);
    let mut less = exact;
    less.limits.max_owned_bytes -= 1;
    assert_eq!(
        db.prepare(BOTH, less).unwrap_err(),
        ReadError::Limit(ReadResource::OwnedBytes)
    );
    let key = [binary(b"x")];
    less = exact;
    less.limits.max_plan_bytes -= 1;
    assert_eq!(db.prepare(BOTH, less).unwrap_err(), PLAN_LIMIT);
    assert_eq!(db.execute(&live, &key, less), Err(PLAN_LIMIT));
    less = exact;
    less.limits.max_script_bytes -= 1;
    let limit = ReadError::Limit(ReadResource::ScriptBytes);
    assert_eq!(db.prepare(BOTH, less).unwrap_err(), limit);
    assert_eq!(db.execute(&live, &key, less), Err(limit));
    assert_eq!(db.source_mut().calls, 0);
    db.execute(&live, &key, exact).unwrap();
}

#[test]
fn one_byte_key_fits_exactly_one_reference_row_slot_cell_and_byte() {
    let cancelled = AtomicBool::new(false);
    let mut options = options(&cancelled);
    let mut db = reader(1, 4096);
    let plan = db.prepare(KEY, options).unwrap();
    let keys = [binary(b"x")];
    let exact = size_of::<&[u8]>() + size_of::<Vec<Value>>() + size_of::<Value>() + 1;
    options.limits.max_owned_bytes = exact;
    let result = db.execute(&plan, &keys, options).unwrap();
    assert_eq!(result.rows(), &[vec![binary(b"x")]]);
    assert_eq!(result.metrics().peak_owned_bytes, exact);
    assert_eq!(db.source_mut().allocated_rows, 1);

    options.limits.max_owned_bytes = exact - 1;
    assert_eq!(
        db.execute(&plan, &keys, options),
        Err(ReadError::Limit(ReadResource::OwnedBytes))
    );
    assert_eq!(db.source_mut().allocated_rows, 1);
}

#[test]
fn key_references_remain_charged_while_source_scratch_is_live() {
    let cancelled = AtomicBool::new(false);
    let mut options = options(&cancelled);
    let mut db = reader(1, 4096);
    let plan = db.prepare(&format!("{KEY};{KEY}"), options).unwrap();
    let keys = [binary(b"absent"), binary(b"absent")];
    let refs = 2 * size_of::<&[u8]>();
    let limit = ReadError::Limit(ReadResource::OwnedBytes);
    options.limits.max_owned_bytes = refs - 1;
    assert_eq!(db.execute(&plan, &keys, options), Err(limit));
    assert_eq!(db.source_mut().calls, 0);
    db.source_mut().scratch = 17;
    options.limits.max_owned_bytes = refs + 16;
    assert_eq!(db.execute(&plan, &keys, options), Err(limit));
    options.limits.max_owned_bytes += 1;
    let result = db.execute(&plan, &keys, options).unwrap();
    assert_eq!(result.metrics().peak_owned_bytes, refs + 17);
    assert!(result.rows().is_empty());
}

#[test]
fn failures_and_cancellation_never_publish_partial_rows() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut db = reader(1, 4096);
    let plan = db.prepare(&format!("{KEY};{KEY}"), options).unwrap();
    let keys = [binary(b"a"), binary(b"b")];
    let mut limited = options;
    limited.limits.max_rows = 1;
    assert_eq!(
        db.execute(&plan, &keys, limited),
        Err(ReadError::Limit(ReadResource::Rows))
    );
    db.source_mut().outcome = Outcome::Fail;
    assert_eq!(db.execute(&plan, &keys, options), Err(ReadError::Backend));
    db.source_mut().outcome = Outcome::Complete;
    assert_eq!(db.execute(&plan, &keys, options).unwrap().rows().len(), 2);
    limited = options;
    limited.deadline = Instant::now();
    assert_eq!(
        db.prepare(KEY, limited).unwrap_err(),
        ReadError::DeadlineExceeded
    );
    assert_eq!(
        db.execute(&plan, &keys, limited),
        Err(ReadError::DeadlineExceeded)
    );
    let single = db.prepare(KEY, options).unwrap();
    db.source_mut().outcome = Outcome::Cancel;
    assert_eq!(
        db.execute(&single, &keys[..1], options),
        Err(ReadError::Cancelled)
    );
    assert_eq!(db.prepare(KEY, options).unwrap_err(), ReadError::Cancelled);
    assert_eq!(
        db.execute(&single, &keys[..1], options),
        Err(ReadError::Cancelled)
    );
    db.release(&single).unwrap();
    assert_eq!(db.cache_usage().plans, 0);
}
