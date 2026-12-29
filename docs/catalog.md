# Read catalog

A Rust adapter uses `sparsekv::catalog::Catalog` to declare the columns it can read from one relation. Resolve a projection once, then reuse it for each visible row. The [Rust example](../src/catalog.rs) projects an absent deadline beside a present empty payload. The [consumer tests](../tests/catalog.rs) also show how to define a custom relation.

## Project a keyed record

`Catalog::records()` describes version 1 of the `records` relation. Each row combines a binary lookup key with a live [`Record`](semantics.md). The adapter checks key validity, visibility and expiry before projecting a row.

| Column | `ComponentId` | `LogicalType` | Nullable | Source |
| --- | --- | --- | --- | --- |
| `key` | `KEY` (1) | `Binary` | No | Original key bytes |
| `payload` | `PAYLOAD` (2) | `Binary` | No | `Record::value`, including an empty vector |
| `revision` | `REVISION` (3) | `Revision` | No | `Record::revision`, preserving both 64-bit halves |
| `expires_at` | `EXPIRES_AT` (4) | `Deadline` | Yes | `Record::expires_at`, in absolute milliseconds on the store clock |

For a read shaped like `SELECT payload, revision FROM records WHERE key = ?`, check the relation against `catalog.relation()` and resolve the predicate with `catalog.column("key")`. Supply the binary key separately. Call `catalog.projection(&["payload", "revision"])` for the output. The catalog resolves names and types. Parsing, binding and executing a statement belong to the caller.

1. A failed lookup propagates its error. A missing or expired key yields no row.
2. For a live row, call `selection.project(&catalog, lookup)`. The callback receives each selected component ID once in request order until the first error. Here it receives `PAYLOAD` followed by `REVISION`.
3. Return `Some(Value::Binary(bytes))` and `Some(Value::Revision(token))` respectively. Compare revision tokens only for equality. Preserve all 128 bits when encoding a token.
4. A successful projection returns an owned `Vec<Value>`. Use `selection.columns()` to pair the cells with their declarations.

Use `None` for a component absent from an existing row. An optional column yields `Value::Null(column.logical_type)`. An explicit null must also carry that type. Empty bytes, empty text, zero, a zero deadline and `false` remain present values. A required null produces `MissingRequired` and an incompatible type produces `TypeMismatch`. Either error discards the partial row. Keep backend failures separate from absence.

## Declare a relation

Pass a name, a `u64` version and an ordered collection of `Column::required` or `Column::optional` declarations to `Catalog::new`. Give each column a stable, relation-local `ComponentId::new(u32)`. A component ID identifies a logical field independently of storage layout. The numeric bindings in the table apply only to `records`.

In addition to the record types, a schema can use `Int64` (`i64`), `UInt64` (`u64`), `Boolean` (`bool`) and `Text` (UTF-8 `String`). Values must match the exact declared type, even when a number fits both integer ranges. Use `Column::validate` to check a single supplied cell.

Relation and column names match `[a-z_][a-z0-9_]*` exactly. The catalog rejects empty schemas, duplicate names and two names bound to one component. A projection must select at least one declared name. Unknown, invalid and repeated names reject the whole request.

## Reuse a projection

`Catalog::identity()` captures the relation name, version and every column in declaration order, including its name, binding, type and nullability. Independently built equal declarations have equal identities. Changing any part, even an unselected column at the same version, invalidates the selection. Bump the version when a change in meaning leaves the declarations identical.

`Projection::project` compares its saved identity with the supplied catalog before calling the lookup function. On `CatalogError::StaleCatalog`, resolve the names again against the current catalog. Callers that cache prepared reads also need to track store instance and plan lifetime separately.
