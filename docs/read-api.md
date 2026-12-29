# Prepared reads

Use `sparsekv::sql::PreparedRead` to share one synchronous, read-only interface between embedded callers and service adapters. Supply your own backend. The crate defines the contract and validation helpers. The [consumer fixture](../tests/read_api.rs) recognizes two fixed examples for testing. The crate ships no parser, execution engine or network runtime.

## Look up a binary key

The [Rust example](../src/sql/mod.rs) accepts an ordinary `&mut impl PreparedRead`. It prepares `SELECT payload, revision FROM records WHERE key = ?`, executes with `&[Value::Binary(key)]`, and releases the plan on either outcome. A service can use the same trait with a concrete associated plan type. Keep plan objects local to the issuing backend.

1. Supply `ReadOptions` with explicit [limits](../src/sql/api.rs), an absolute monotonic `Instant` deadline and a borrowed `AtomicBool` initially set to false. Reusing the same options for preparation and execution shares the time cutoff. Each call starts fresh resource counters.
2. Prepare the complete script. Resolve the relation, the required binary predicate column and the requested projection against the [catalog](catalog.md). Reject the entire script if any statement writes data or is unsupported.
3. Execute the plan with a separate binding slice. A keyed read requires exactly one nonempty binary value. Preserve arbitrary bytes, including embedded zeros. Missing, extra, null, empty and mistyped bindings produce `InvalidBinding`. An oversize key produces `Limit(BindingBytes)`. Check any tighter store limit before reading data.
4. Pair `plan.projection().columns()` with each row in `result.rows()`. A missing or expired key yields no row. A present empty payload yields `Value::Binary(vec![])`. Preserve every bit of `Value::Revision`. Selecting `expires_at` yields either an absolute store-clock `Value::Deadline` or `Value::Null(LogicalType::Deadline)`. A backend error yields no result.
5. Reuse the plan with new bindings while it remains valid. Call `release` even if execution failed. An owned result stays valid after release. Use `into_rows()` to take its cells without another copy.

## Implement a backend

The [trait and errors](../src/sql/api.rs) define the obligations below. The [budget helpers](../src/sql/budget.rs) support them without inspecting backend internals.

- Before parsing, call `options.check_script(script)`. Check sizes before allocation. Count all retained plan bytes, including metadata, projection positions and binding descriptors. Include concurrent temporary storage in the peak. Call `options.prepared(script, plan_bytes, peak_owned_bytes)` before installing the plan. Return those counters from `ReadPlan::metrics()`.
- Give every handle a fresh `PlanId` with a nonzero instance lifetime and a nonzero sequence. A slot may be reused only with a new identity. Reject exhaustion instead of wrapping. Use plan identifiers for equality and lookup. Check authorization separately.
- Before execution or release, call `plan.id().check(instance, active)` with the actual slot occupant. A foreign lifetime yields `WrongInstance`, a vacant slot yields `ReleasedPlan`, and a different occupant yields `StalePlan`. Release reclaims backend resources and invalidates all aliases. Permit release after a schema change or cancellation.
- Start execution with `ReadBatch::new(plan, catalog, options)`. A different relation, version or declaration, including an unselected column, yields `Catalog(CatalogError::StaleCatalog)`. Prepare again against the new catalog. Validate bindings with `options.bind_key(bindings)` before acquiring a view.
- Use one consistent view for a whole execution. Charge bounded visits before performing them. Check `options.check()` at bounded intervals during preparation and execution and around blocking calls. Cancellation is cooperative. Keep the flag set until completion. Cancellation takes precedence if the deadline has also elapsed.
- Stage each row with `batch.push(row)`. Propagate every error and release the view and scratch on all paths. Only `batch.finish()` can publish a result. It checks cancellation and time once more. A failed later row discards every earlier row.

## Account for work and memory

All ceilings are inclusive. Zero permits zero use. Exceeding a ceiling or overflowing a counter returns `ReadError::Limit` with the affected resource.

| Resource | What to count |
| --- | --- |
| Script, plan and binding bytes | UTF-8 script length, retained plan size and binary key length have separate limits. Recheck plan size when reusing a plan under tighter limits. |
| Visits | Call `batch.visit(count)` for the work across the whole execution, including view acquisition, unsuccessful candidates and misses. Preparation visits no records. |
| Rows | Count completed rows across all statements. An empty result can still record visits. |
| Output bytes | Count one type tag per cell plus its data. Null adds zero data bytes. Text and binary add their byte lengths. A boolean adds one byte, a revision adds sixteen and other scalars add eight. Service framing has its own limits. |
| Peak owned bytes | Call `batch.scratch(bytes)` with the current total temporary bytes, including any view, before allocation and again when freed. The batch adds the capacity of the outer row vector, each cell vector and binary or text buffers. Exclude borrowed inputs, shared catalog storage and the already retained plan on execution. |

Account for buffers under construction before allocating them. When moving a row into the batch, transfer its charge out of scratch so it is counted once. The caller must meter backend allocations and visits accurately. The helpers cannot observe unreported work, allocator bookkeeping or transient allocator-internal copies.

Read `result.metrics()` for the execution and `plan.metrics()` for preparation. In the fixture, two visits yield either one row or none. Increasing the temporary buffer by 64 bytes raises the peak by 64 bytes for the same row. The fixture uses controlled inputs to check these counters.
