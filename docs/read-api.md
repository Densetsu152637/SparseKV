# Prepared reads

Use `sparsekv::sql::PreparedRead` to share one synchronous, read-only interface between embedded callers and service adapters. Supply a storage backend through the [keyed SQL reader](sql.md) or implement the contract directly. The [contract fixture](../tests/read_api.rs) recognizes two fixed examples for testing. The [SQL tests](../tests/prepare.rs) exercise the parser and cache with a separate source fixture.

## Look up a binary key

The [Rust example](../src/sql/mod.rs) accepts an ordinary `&mut impl PreparedRead`. It prepares `SELECT payload, revision FROM records WHERE key = ?`, executes with `&[Value::Binary(key)]`, and releases the plan on either outcome. A service can use the same trait with a concrete associated plan type. Keep plan objects local to the issuing backend.

1. Supply `ReadOptions` with explicit [limits](../src/sql/api.rs), an absolute monotonic `Instant` deadline and a borrowed `AtomicBool` initially set to false. Reusing the same options for preparation and execution shares the time cutoff. Each call starts fresh resource counters.
2. Prepare the complete script. Resolve the relation, the required binary predicate column and the requested projection against the [catalog](catalog.md). Check the component, type and nullability of every selected field against what the backend can actually read. Reject unsupported bindings and scripts containing writes before replacing a live handle.
3. Execute the plan with a separate binding slice. Each keyed lookup requires exactly one nonempty binary value. A multi-statement SQL script takes one key per statement in order. Preserve arbitrary bytes, including embedded zeros. Missing, extra, null, empty and mistyped bindings produce `InvalidBinding`. Exceeding the combined key byte limit produces `Limit(BindingBytes)`. Check any tighter store limit before reading data.
4. Pair `plan.projection().columns()` with each row in `result.rows()`. A missing or expired key yields no row. A present empty payload yields `Value::Binary(vec![])`. Preserve every bit of `Value::Revision`. Selecting `expires_at` yields either an absolute store-clock `Value::Deadline` or `Value::Null(LogicalType::Deadline)`. A backend error yields no result.
5. Reuse the plan with new bindings while it remains valid. Call `release` even if execution failed. An owned result stays valid after release. Use `into_rows()` to take its cells without another copy.

## Implement a backend

The [trait and errors](../src/sql/api.rs) define the obligations below. The [budget helpers](../src/sql/budget.rs) support them without inspecting backend internals.

- Before parsing, call `options.check_script(script)`. Check `options.prepared(script, plan_bytes, peak_owned_bytes)` before allocating any plan storage or scratch. Count retained metadata, projection positions and binding descriptors together with simultaneous temporary storage. Recheck if sizes change. Call `options.check()` before installing the handle. Return the counters from `ReadPlan::metrics()`. The fixture resolves its two projections at catalog installation, outside preparation. Preparing a handle copies the selected position slice only after admission.
- Give every handle a fresh `PlanId` with a nonzero instance lifetime and a nonzero sequence. Assign a new lifetime after every restart, even when the first sequence number repeats. A slot may be reused only with a new identity. Reject exhaustion instead of wrapping. Use plan identifiers for equality and lookup. Check authorization separately.
- Before execution or release, call `plan.id().check(instance, active)` with the actual slot occupant. A foreign lifetime yields `WrongInstance`, a vacant slot yields `ReleasedPlan`, and a different occupant yields `StalePlan`. Release reclaims backend resources and invalidates all aliases. Permit release after a schema change or cancellation.
- Start execution with `ReadBatch::new(plan, catalog, options)`. A different relation, version or declaration, including an unselected column, yields `Catalog(CatalogError::StaleCatalog)`. Prepare again against the new catalog. Validate bindings with `options.bind_key(bindings)` before acquiring a view.
- Use one consistent view for a whole execution. Charge bounded visits before performing them. Check `options.check()` at bounded intervals during preparation and execution and around blocking calls. Cancellation is cooperative. Keep the flag set until completion. Cancellation takes precedence if the deadline has also elapsed.
- Before building a row, call `batch.check_row(data_bytes, buffer_capacity)`. Count all logical cell data without type tags and the combined binary and text capacity. For a three-byte payload and a revision, these arguments are 19 and 3. The check adds the tags and storage for the projected cells and row slot to existing rows and live scratch. Allocate exactly one cell per projected column. Stage each row with `batch.push(row)`. Propagate every error and release the view and scratch on all paths. Only `batch.finish()` can publish a result. It checks cancellation and time once more. A failed later row discards every earlier row.

## Account for work and memory

All ceilings are inclusive. Zero permits zero use. Exceeding a ceiling or overflowing a counter returns `ReadError::Limit` with the affected resource.

| Resource | What to count |
| --- | --- |
| Script, plan and binding bytes | UTF-8 script length, retained plan size and binary key length have separate limits. Recheck plan size when reusing a plan under tighter limits. |
| Visits | Call `batch.visit(count)` for the work across the whole execution, including view acquisition, unsuccessful candidates and misses. Preparation visits no records. |
| Rows | Count completed rows across all statements. An empty result can still record visits. |
| Output bytes | Count one type tag per cell plus its data. Null adds zero data bytes. Text and binary add their byte lengths. A boolean adds one byte, a revision adds sixteen and other scalars add eight. Service framing has its own limits. |
| Peak owned bytes | Call `batch.scratch(bytes)` with the current total temporary bytes, including any view, before allocation and again when freed. The batch adds the capacity of the outer row vector, each cell vector and binary or text buffers. Exclude borrowed inputs, shared catalog storage and the already retained plan on execution. |

The row check reserves no storage and leaves the counters unchanged. Keep scratch charged while building the row. Charge any additional temporary buffers before allocating them. The batch rechecks actual capacities and counts the row once when staged. The caller must meter backend allocations and visits accurately. The helpers cannot observe unreported work, allocator bookkeeping or transient allocator-internal copies.

Read `result.metrics()` for the execution and `plan.metrics()` for preparation. In the fixture, two visits yield either one row or none. Increasing the temporary buffer by 64 bytes raises the peak by 64 bytes for the same row. The fixture counts attempts to copy plans and allocate scratch, cell and payload buffers. With a scratch-only budget, a hit fails before either output buffer is allocated. At the exact combined limit, the same read succeeds.
