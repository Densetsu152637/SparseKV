# Prepare keyed SQL reads

Use `sparsekv::sql::Reader` to run a read-only script against a Rust source. The [Rust example](../src/sql/prepare.rs) prepares two lookups, supplies binary keys separately and releases the plan on either execution outcome. The [consumer tests](../tests/prepare.rs) implement a small source and exercise the same public interface.

1. Implement `ReadSource` and expose a [catalog](catalog.md) containing exactly the columns the source can read. The predicate requires a non-null `Binary` column named `key` with binding `ComponentId::KEY`.
2. Construct `Reader::new(source, max_plans, max_plan_bytes)`. Import `PreparedRead` for the operations and `ReadPlan` for the handle's metadata. Choose [operation limits](read-api.md) independently from the cache limits.
3. Call `prepare` once and `execute` with a fresh slice of `Value` for each read. The source receives one ordered list of checked key slices and one projection. It reads a single consistent view, skips absent or expired records and stages the matching rows in statement order.
4. Call `release` when finished, even after a failed execution. Dropping a handle alone leaves its entry available until eviction or reader shutdown.

## Supported statements

```sql
SELECT key, payload FROM records WHERE key = ?;
SELECT key, payload FROM records WHERE (key = ?)
```

A script has one or more statements separated by semicolons and can end in a single semicolon. Each statement selects a nonempty list of distinct column names from the source relation. Every statement must select the same columns in the same order because a plan has one result schema. Keywords ignore ASCII case. Names match the catalog exactly. ASCII whitespace can separate tokens. Parentheses can wrap only the entire equality predicate.

The [parser](../src/sql/parser.rs) checks the complete input. A malformed or unsupported statement invalidates the script. This includes writes, schema changes, transactions, comments, quoted names, literal values, functions, wildcards, aliases and additional predicates. A failed preparation leaves live entries unchanged. Errors omit script text and binding data.

| Inclusive bound | Maximum | Rejection |
| --- | ---: | --- |
| Whole script, including whitespace | 16,384 UTF-8 bytes | `Limit(ScriptBytes)` |
| Statements per script | 32 | `UnsupportedStatement` |
| Selected fields per statement | 32 | `UnsupportedStatement` |
| Nested parentheses around a predicate | 16 pairs | `UnsupportedStatement` |

A tighter per-call script ceiling applies at preparation and execution. An invalid or unknown field and a repeated projection name produce catalog errors. A different relation or unsupported key declaration produces `UnsupportedStatement`.

## Bind and execute

Each `?` consumes the next nonempty `Value::Binary`. To look up the same key twice, pass it twice. Missing, extra, null, empty or mistyped bindings produce `InvalidBinding`. The sum of all key lengths must fit `max_binding_bytes`. The reader checks the complete binding list before calling `ReadSource::read`. Neither script text nor bound key data enters the cache.

The source receives the supplied `ReadBatch` and options with space for the borrowed key references already deducted from `max_owned_bytes`. Charge view acquisition, visits, source scratch and rows as described in the [batch contract](read-api.md). Keep all work on that batch and return it to the reader. The reader checks cancellation and deadline before publishing, and includes the key references in the reported peak. An error discards every staged row. Snapshot acquisition, visibility, expiry and any tighter store limits belong to the source.

## Cache lifetime and accounting

Every preparation gets a new identity, even for identical scripts. Reading a plan leaves its place in the eviction queue unchanged. If a candidate fits by itself, the reader evicts the oldest entries until it has both a slot and enough bytes. A candidate that cannot fit an empty cache returns `Limit(PlanBytes)`. Either cache ceiling set to zero disables admission.

`Reader::cache_usage()` reports live counts and bytes plus lifetime peaks. The reader reserves the slot table and queue indexes at construction. Each live plan's `metrics().plan_bytes` charges one handle, its occupied slot, both index entries, one `usize` per projected column and one `LogicalType` per statement. The charge uses Rust type sizes on the target platform. Preparation also counts the fixed borrowed field list and its counters in `peak_owned_bytes`. The measurements exclude allocator overhead, shared schema storage, caller-made handle copies and unused reserved slots. Releasing the final plan returns both live counters to zero. The reader keeps the reserved indexes for reuse.

Catalog identity includes the entire declaration and version. A change prevents execution with `Catalog(StaleCatalog)`. Reprepare against the current catalog. Release is still possible after a schema change, cancellation or timeout. Releasing a plan invalidates all copies. A vacant slot gives `ReleasedPlan`, a replacement gives `StalePlan`, and a different reader gives `WrongInstance`. Construct a fresh reader after a source restart. These local limits and identities are independent of any service admission or authorization policy.
