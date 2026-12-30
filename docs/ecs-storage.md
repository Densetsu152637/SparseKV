# Review the private Farwake storage candidate

The [storage module](../adapters/farwake/src/store/mod.rs) implements
SparseKV's [single-key contract](semantics.md) and supplies records to
the [keyed SQL reader](sql.md) for the isolated Rust consumer. It is
private to that check. The core, service and existing adapter exports
are unchanged. SQL and [cache policy](cache.md) stay in SparseKV.

## Run the same consumer twice

Before a release, use an isolated Cargo workspace with a test target
pointing directly at [checks/storage.rs](../adapters/farwake/checks/storage.rs).
Use the local SparseKV crate and the independently verified standalone
`farwake-ecs` candidate. Disable default features and request no features.
Keep the candidate manifest, lock, source coordinates and build products
outside this repository. Record the exact resolved revision and features
with the private run evidence.

For release review, follow the [import procedure](farwake.md) and run
the complete `released_storage` target on the approved pin. Verify the
resolved revision and feature list again. Both runs must compile the same
source and discover the following tests.

| Test | Decisive observation |
| --- | --- |
| `storage_contract` | Two fresh worlds satisfy the [shared trace](../tests/common/trace.rs), agree on publication progress and final contents, and issue distinct lifetime tokens. The same test runs the [SQL checks](../adapters/farwake/checks/reads.rs). |
| `storage_rows` | Swapping physical payload rows and changing a component signature preserve key identity. Quota rejection leaves rows and cursor intact. Expiry retires an entity and reuse changes its generation. |
| `storage_cache` | Write-aside and write-through use the same store. Rejection, an unknown acknowledgement and a committed but uncached write have distinct outcomes. Recovery rejects stale completions. |
| `storage_schedule` | In two fresh worlds a serial update publishes once. A later stage reads those bytes, then fails to replace a missing component. Its earlier edit is discarded and the first publication remains visible. |

The [fault cases](../adapters/farwake/src/store/tests.rs) also exercise
invalid index entries, a batch veto, revision exhaustion, clock regression
and expiry accounting. A candidate result leaves release approval and
production integration open. The initial ten-test candidate run predates
the SQL checks. Validate the extended consumer on the candidate and again
on the approved release.

## State and publication

One owner thread controls one `World`. Its movable component pools hold
a shared immutable key, one value vector, a revision and an optional
deadline. The key index shares the key allocation and records the full
entity. A lookup checks the world, slot, generation and matching key
before returning an owned snapshot. It never scans the world.

A put samples the injected millisecond clock once after input validation.
It resolves the deadline, tests the live revision, projects capacity and
reserves a new sequence number. A new key reserves index space first.
All ECS edits for one mutation go through one `World::commit`. The owner
applies the prepared index and accounting changes only after success.
A preflight rejection leaves existing mappings and revisions intact.
The store installs no observers. A post-publication observer error could
not safely be reported as a retryable rejection.

At a deadline, the key immediately stops contributing to live quotas.
A put accounts for every newly elapsed deadline since the last successful
put. A large clock jump can therefore require work proportional to the
number of newly expired rows. Rejected puts can repeat that work.
A new key reclaims at most one expired row in its own commit. Reads and
permitted deletes reclaim only their expired target. An overwrite removes
the old deadline entry, including when the new value never expires.

The one-row limit bounds physical cleanup per call. When a batch combines
a despawn and a spawn, the candidate allocator can copy kernel metadata
to simulate slot reuse before publication. The cost of that step can
grow with the world, even though the adapter touches only one expired row
for physical cleanup.

## Read an ordered set of keys

The [read source](../adapters/farwake/src/store/read.rs) exposes the
built-in `records` catalog. The consumer prepares the following statement
through `Reader` and supplies a separate binary binding.

```sql
SELECT key, payload, revision, expires_at FROM records WHERE key = ?
```

The reader prepares the whole script and validates the binding list.
The store rejects any key above its own size limit before looking up
the first key. One exclusive borrow on the owner thread and one clock
sample cover all statements. Each lookup validates the same entity as
`Kv`. Missing keys and keys at or past their deadline yield no row.
The read performs no cleanup. Repeated live keys produce repeated rows
in request order.

The batch checks the complete projected row before allocating its cells
and copying selected binary buffers. An empty payload stays binary.
An absent deadline is a typed null. Results own their data after plan
release or store destruction. A bad handle, cancellation, timeout or
limit failure drops the entire batch, including any earlier rows.

### How to interpret the counters

- One visit opens the view. Each requested key costs one more visit,
  including a miss. The consumer expects four visits for the same three
  probes in worlds of 2 and 256 rows. The counter covers logical
  lookups. It excludes elapsed time, hash collisions and ECS internals.
- Key hashing depends on key length. Index probes take expected constant
  time. A row with a deadline also checks membership in ordered deadline
  and entity indexes. Those checks grow logarithmically with index size.
  No query enumerates unrelated rows.
- The [read budget](read-api.md) includes the reader's bound key
  references, a timestamp and one reusable slot for optional row metadata.
  Store-owned bytes remain borrowed. The result charge includes row and
  cell vector capacity and the selected binary buffers. The consumer
  checks the exact ceiling and one byte less for both scratch and output.
  Allocator overhead and transient compiler stack use are outside these
  counters.

## Limits

- Resident rows and queued expiries are bounded by the entry limit. An
  idle expired row can remain resident. Live-byte quota excludes this
  backlog, ECS bookkeeping, indexes, journals and returned snapshots.
- The lifetime allocator is process-local. Before tokens can cross
  restarts or processes, the service needs a collision-free lifetime
  allocator covering that wider scope.
- The witness covers one synchronous owner and the serial scheduler.
  It provides no durability, cross-store atomicity, concurrent writer or
  alternate runtime guarantee. Panic and allocation failure are outside
  the commit recovery contract.
