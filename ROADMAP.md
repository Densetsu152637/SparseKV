# SparseKV roadmap

[Overview](README.md) · [Implementation handoff](HANDOFF.md) · [Feature plan](docs/plans/sparsekv/plan.json)

Applications can already embed the synchronous key, read, cache and routing interfaces or serve an injected backend over loopback. The [implementation handoff](HANDOFF.md) distinguishes these interfaces from the remaining engine and packaging work. The [plan nodes](docs/plans/sparsekv/nodes/) own dependencies and acceptance checks.

## Storage and query boundaries

Farwake ECS will own the live record in archetype storage. Each key will identify an entity with typed components for the key bytes, payload bytes, revision and optional expiry. A SparseKV index will map keys to validated entity identities so moving a row cannot redirect a lookup. SparseKV will commit changes to the components, index, expiry schedule and memory accounting together.

SparseKV will map approved components to a versioned read catalog. A prepared script will bind typed values and read one committed view at a fixed expiry time. Limits on planning, snapshot creation, rows visited, aggregate state and output will apply across the entire script. An overrun will return an error and release the view. Retained plans will have separate count and byte limits. The current service leases caller-owned plans across requests. Explicit release, expiry and backend shutdown control their lifetime. Closing one socket cannot invalidate another connection’s plans.

The ECS team owns storage and execution primitives. SQL parsing, binding, execution and metrics stay in SparseKV. The workload example will use public Rust counters for rows visited and peak owned bytes so applications can repeat the measurements.

## Milestones

| Outcome | Why it comes here | Plan details |
| --- | --- | --- |
| Specify the Rust contract | Fixed input and output traces make the first tests independent of an upstream release. The catalog also lets SQL preparation start early. | [Key operations](docs/plans/sparsekv/nodes/kv-01.json) · [Typed catalog](docs/plans/sparsekv/nodes/kv-02.json) |
| Exercise injected backends | The standalone crate accepts caller-supplied stores. A separate library exposes the same checked operations over authenticated [HTTP](docs/http.md) and [WebSockets](docs/websocket.md). Loopback fixtures cover both cache policies and incomplete replies. | [Prepared reads](docs/plans/sparsekv/nodes/read-api.json) · [Cache](docs/plans/sparsekv/nodes/cache-api.json) · [HTTP](docs/plans/sparsekv/nodes/http-api.json) · [Streaming](docs/plans/sparsekv/nodes/ws-api.json) |
| Store records in ECS | Verify a supported interface before pinning it. Reuse the same traces to catch stale identities, partial mutations and expiry races. | [Upstream input](docs/plans/sparsekv/nodes/ecs-00.json) · [Archetypes](docs/plans/sparsekv/nodes/ecs-01.json) · [Atomic operations](docs/plans/sparsekv/nodes/kv-03.json) |
| Embed the database | A Rust consumer should be able to create isolated instances and observe the restart policy before a service wraps them. | [Native library](docs/plans/sparsekv/nodes/rust-01.json) |
| Run predictable queries | A single view keeps a script consistent under concurrent writes. Measure repeated key lookups and aggregate scans separately. | [Snapshots](docs/plans/sparsekv/nodes/snap-01.json) · [Preparation](docs/plans/sparsekv/nodes/sql-01.json) · [Hot reads](docs/plans/sparsekv/nodes/sql-02.json) · [Metrics](docs/plans/sparsekv/nodes/sql-03.json) · [Measurements](docs/plans/sparsekv/nodes/perf-01.json) |
| Package a private service | Replay the public contracts against the released storage adapter before producing a service executable or container. Verify parity, cancellation and recovery again with that engine. | [Protocol](docs/plans/sparsekv/nodes/svc-01.json) · [Dockerfile and lifecycle](docs/plans/sparsekv/nodes/svc-02.json) · [Parity](docs/plans/sparsekv/nodes/svc-03.json) |

## Runtime and storage checks

Every ECS world must have deterministic stages, starting with the first supported runtime. The later [runtime matrix](docs/plans/sparsekv/nodes/ecs-opt.json) must match the exact ECS revision and features used by the embedded store.

In each [runtime test](docs/plans/sparsekv/nodes/ecs-02.json), opt one component into stable addressing. Verify that automatic regrouping moves a second component while the first keeps its address throughout its lifetime. In the SparseKV experiment, start with group indexing disabled, then explicitly use an indexed group. Compare logical results and snapshots across both runs and measure the index's memory and update costs.

## Decisions reserved for the owner

| Decision | Proposed starting point | Revisit when |
| --- | --- | --- |
| Live SQL writes | Keep scripts read-only. Use atomic key operations for mutations. | A workload needs scripted writes and defines transaction scope, conflicts and rollback. |
| Wire compatibility | Use a private, versioned protocol for local tests. SparseKV makes no Redis compatibility claim. | A named client requires specific protocol behavior and supplies compatibility cases. |
| Persistence and recovery | Exercise a volatile profile that loses all records on restart. Leave the production default open. | The owner chooses acceptable data loss, recovery time and a source for restoring records. |
| External deployment | Limit verification to isolated local instances with bounded resources and loopback-only host access. | The owner approves a target, exposure policy, credentials, operating limits and rollback procedure. |
