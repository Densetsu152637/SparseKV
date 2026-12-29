//! Required SQL checks for the existing storage consumer.

use std::cell::Cell;
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use farwake_ecs::Entity;
use sparsekv::catalog::{LogicalType, Value};
use sparsekv::sql::{
    Plan, PreparedRead, ReadError, ReadLimits, ReadMetrics, ReadOptions, ReadResource, Reader,
};
use sparsekv::{Deadline, Delete, DeleteOutcome, Expiry, Kv, Limits, Put, Record};

use super::{fresh, read, store::Store, trace, write};

const SELECT: &str = "SELECT key, payload, revision, expires_at FROM records WHERE key = ?";
const KEY: &[u8] = b"\0\xff";
const OTHER: &[u8] = b"b";

/// Exercise every SQL case even when the release gate selects just storage_contract.
pub(super) fn contract() {
    compare_with_kv();
    ordered_observation();
    enforce_budgets();
    reject_partial_reads();
    let small = point_cost(2);
    assert_eq!(small.visits, 4);
    assert_eq!(point_cost(256), small);
}

fn options(cancelled: &AtomicBool) -> ReadOptions<'_> {
    ReadOptions {
        limits: ReadLimits {
            max_script_bytes: 4096,
            max_plan_bytes: 4096,
            max_binding_bytes: 128,
            max_visits: 16,
            max_rows: 16,
            max_output_bytes: 4096,
            max_owned_bytes: 16384,
        },
        deadline: Instant::now() + Duration::from_secs(60),
        cancelled,
    }
}

fn reader<C: Fn() -> u64>(store: Store<C>) -> Reader<Store<C>> {
    Reader::new(store, 1, 4096).unwrap()
}

fn binary(bytes: &[u8]) -> Value {
    Value::Binary(bytes.to_vec())
}

fn cells(key: &[u8], record: Record) -> Vec<Value> {
    vec![
        binary(key),
        Value::Binary(record.value),
        Value::Revision(record.revision),
        record
            .expires_at
            .map_or(Value::Null(LogicalType::Deadline), Value::Deadline),
    ]
}

fn compare_record(
    db: &mut Reader<Store<impl Fn() -> u64>>,
    plan: &Plan,
    key: &[u8],
    options: ReadOptions<'_>,
) {
    let expected = cells(key, read(db.source_mut(), key));
    let result = db.execute(plan, &[binary(key)], options).unwrap();
    assert_eq!(result.rows(), &[expected]);
}

fn compare_with_kv() {
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let time = Cell::new(10);
    let mut db = reader(fresh(&time));
    let plan = db.prepare(SELECT, options).unwrap();
    let initial = write(db.source_mut(), Put::new(KEY, b""));
    write(db.source_mut(), Put::new(OTHER, b"B"));
    let before = db.execute(&plan, &[binary(KEY)], options).unwrap();
    compare_record(&mut db, &plan, KEY, options);
    db.source_mut().swap_payloads();
    for key in [KEY, OTHER] {
        compare_record(&mut db, &plan, key, options);
    }

    write(
        db.source_mut(),
        Put::new(KEY, b"\x80\0").with_expiry(Expiry::TtlMillis(3)),
    );
    compare_record(&mut db, &plan, KEY, options);
    let retired = db.source_mut().inspect().2[KEY];
    assert_eq!(
        db.source_mut().delete(Delete::new(KEY)),
        Ok(DeleteOutcome::Deleted)
    );
    assert!(
        db.execute(&plan, &[binary(KEY)], options)
            .unwrap()
            .rows()
            .is_empty()
    );
    let replacement = b"c".as_slice();
    write(db.source_mut(), Put::new(replacement, b"r"));
    let reused = db.source_mut().inspect().2[replacement];
    assert_eq!(reused.slot(), retired.slot());
    assert_ne!(reused.generation(), retired.generation());
    assert!(
        db.execute(&plan, &[binary(KEY)], options)
            .unwrap()
            .rows()
            .is_empty()
    );
    compare_record(&mut db, &plan, replacement, options);
    db.release(&plan).unwrap();
    drop(db);
    let empty = Record {
        value: Vec::new(),
        revision: initial,
        expires_at: None,
    };
    assert_eq!(before.rows(), &[cells(KEY, empty)]);
}

fn ordered_observation() {
    let cancelled = AtomicBool::new(false);
    let mut options = options(&cancelled);
    // Three deadlines, four key bytes and six tags. Unselected cells are free.
    options.limits.max_output_bytes = 34;
    let samples = Cell::new(0);
    let mut store = Store::new(trace::LIMITS, || {
        let now = samples.get();
        samples.set(now + 1);
        now
    })
    .unwrap();
    let end = Deadline::from_millis(3);
    for key in [KEY, OTHER] {
        write(&mut store, Put::new(key, b"").with_expiry(Expiry::At(end)));
    }
    let cursor = store.inspect().0.cursor();
    let mut db = reader(store);
    let select = "SELECT expires_at, key FROM records WHERE key = ?";
    let plan = db.prepare(&[select; 4].join(";"), options).unwrap();
    let mut bindings = [OTHER, b"?", KEY, b"long"].map(binary);
    let mut no_visits = options;
    no_visits.limits.max_visits = 0;
    assert_eq!(
        db.execute(&plan, &bindings, no_visits),
        Err(ReadError::Limit(ReadResource::BindingBytes))
    );
    assert_eq!(samples.get(), 2);
    bindings[3] = binary(OTHER);

    let live = db.execute(&plan, &bindings, options).unwrap();
    assert_eq!(samples.get(), 3);
    assert_eq!(live.metrics().visits, 5);
    assert_eq!(live.metrics().output_bytes, 34);
    assert_eq!(
        live.rows(),
        &[OTHER, KEY, OTHER].map(|key| vec![Value::Deadline(end), binary(key)])
    );
    let expired = db.execute(&plan, &bindings, options).unwrap();
    assert!(expired.rows().is_empty());
    assert_eq!(expired.metrics().visits, 5);
    assert_eq!(samples.get(), 4);
    assert_eq!(db.source_mut().inspect().0.cursor(), cursor);
    assert_eq!(db.source_mut().inspect().2.len(), 2);
    db.release(&plan).unwrap();
}

fn enforce_budgets() {
    let cancelled = AtomicBool::new(false);
    let normal = options(&cancelled);
    let time = Cell::new(0);
    let mut db = reader(fresh(&time));
    write(
        db.source_mut(),
        Put::new(KEY, b"xy").with_expiry(Expiry::TtlMillis(7)),
    );
    write(db.source_mut(), Put::new(OTHER, b""));
    let cursor = db.source_mut().inspect().0.cursor();
    let plan = db.prepare(&[SELECT; 2].join(";"), normal).unwrap();
    let scratch = scratch_bound(&mut db, &plan, normal);
    // Two keys, one nonempty payload, two revisions, one deadline and eight tags.
    let output = 3 + 2 + 32 + 8 + 8;
    let owned = scratch + 2 * (size_of::<Vec<Value>>() + 4 * size_of::<Value>()) + 5;
    let limits = ReadLimits {
        max_visits: 3,
        max_rows: 2,
        max_output_bytes: output,
        max_owned_bytes: owned,
        ..normal.limits
    };
    let bindings = [binary(KEY), binary(OTHER)];
    let tight = ReadOptions { limits, ..normal };
    let expected = db.execute(&plan, &bindings, tight).unwrap();
    assert_eq!(expected.rows().len(), 2);
    assert_eq!(db.source_mut().take_projected_rows(), 2);
    assert_eq!(
        expected.metrics(),
        ReadMetrics {
            visits: 3,
            peak_owned_bytes: owned,
            plan_bytes: 0,
            output_bytes: output,
        }
    );
    for (resource, smaller) in one_less(limits) {
        let options = ReadOptions {
            limits: smaller,
            ..normal
        };
        assert_eq!(
            db.execute(&plan, &bindings, options),
            Err(ReadError::Limit(resource))
        );
        assert_eq!(db.source_mut().take_projected_rows(), 1, "{resource:?}");
    }
    assert_eq!(db.source_mut().inspect().0.cursor(), cursor);
    assert_eq!(db.execute(&plan, &bindings, tight).unwrap(), expected);
    db.release(&plan).unwrap();
}

fn scratch_bound<C: Fn() -> u64>(
    db: &mut Reader<Store<C>>,
    plan: &Plan,
    normal: ReadOptions<'_>,
) -> usize {
    let misses = [binary(b"m"), binary(b"n")];
    let empty = db.execute(plan, &misses, normal).unwrap();
    assert!(empty.rows().is_empty());
    let scratch = Store::<C>::TWO_KEY_SCRATCH_BYTES;
    assert_eq!(empty.metrics().peak_owned_bytes, scratch);
    let mut limited = normal;
    limited.limits.max_owned_bytes = scratch;
    assert_eq!(db.execute(plan, &misses, limited).unwrap(), empty);
    // A scratch-only budget rejects the first hit before a cell vector exists.
    let hits = [binary(KEY), binary(OTHER)];
    assert_eq!(
        db.execute(plan, &hits, limited),
        Err(ReadError::Limit(ReadResource::OwnedBytes))
    );
    assert_eq!(db.source_mut().take_projected_rows(), 0);
    limited.limits.max_owned_bytes -= 1;
    assert_eq!(
        db.execute(plan, &misses, limited),
        Err(ReadError::Limit(ReadResource::OwnedBytes))
    );

    scratch
}

fn one_less(limits: ReadLimits) -> [(ReadResource, ReadLimits); 4] {
    [
        (
            ReadResource::Visits,
            ReadLimits {
                max_visits: limits.max_visits - 1,
                ..limits
            },
        ),
        (
            ReadResource::Rows,
            ReadLimits {
                max_rows: limits.max_rows - 1,
                ..limits
            },
        ),
        (
            ReadResource::OutputBytes,
            ReadLimits {
                max_output_bytes: limits.max_output_bytes - 1,
                ..limits
            },
        ),
        (
            ReadResource::OwnedBytes,
            ReadLimits {
                max_owned_bytes: limits.max_owned_bytes - 1,
                ..limits
            },
        ),
    ]
}

fn reject_partial_reads() {
    let cancelled = AtomicBool::new(false);
    let arm = Cell::new(false);
    let mut store = Store::new(trace::LIMITS, || {
        if arm.get() {
            cancelled.store(true, Ordering::Release);
        }
        0
    })
    .unwrap();
    for key in [KEY, OTHER] {
        write(&mut store, Put::new(key, key));
    }
    let cursor = store.inspect().0.cursor();
    let mut db = reader(store);
    let normal = options(&cancelled);
    let plan = db.prepare(&[SELECT; 2].join(";"), normal).unwrap();
    let keys = [binary(KEY), binary(OTHER)];
    let original = db.execute(&plan, &keys, normal).unwrap();

    let expired = ReadOptions {
        deadline: Instant::now(),
        ..normal
    };
    assert_eq!(
        db.execute(&plan, &keys, expired),
        Err(ReadError::DeadlineExceeded)
    );
    // The first row is already staged when the second lookup finds a bad handle.
    let handle = db
        .source_mut()
        .swap_index_target(OTHER, Entity::PLACEHOLDER);
    assert_eq!(db.execute(&plan, &keys, normal), Err(ReadError::Backend));
    assert_eq!(
        db.source_mut().swap_index_target(OTHER, handle),
        Entity::PLACEHOLDER
    );
    arm.set(true);
    assert_eq!(db.execute(&plan, &keys, normal), Err(ReadError::Cancelled));
    arm.set(false);
    cancelled.store(false, Ordering::Release);
    assert_eq!(db.source_mut().inspect().0.cursor(), cursor);
    assert_eq!(db.execute(&plan, &keys, normal).unwrap(), original);
    db.release(&plan).unwrap();
}

fn point_cost(population: u16) -> ReadMetrics {
    let limits = Limits {
        max_key_bytes: 2,
        max_value_bytes: 2,
        max_entries: 256,
        max_live_bytes: 1024,
    };
    let mut store = Store::new(limits, || 0).unwrap();
    for id in 0..population {
        let bytes = id.to_be_bytes();
        write(&mut store, Put::new(&bytes, &bytes));
    }
    let cancelled = AtomicBool::new(false);
    let options = options(&cancelled);
    let mut db = reader(store);
    let sql = "SELECT payload FROM records WHERE key = ?";
    let plan = db.prepare(&[sql; 3].join(";"), options).unwrap();
    let keys = [1u16, u16::MAX, 0].map(|id| binary(&id.to_be_bytes()));
    let result = db.execute(&plan, &keys, options).unwrap();
    assert_eq!(
        result.rows(),
        &[vec![binary(&[0, 1])], vec![binary(&[0, 0])]]
    );
    db.release(&plan).unwrap();
    result.metrics()
}
