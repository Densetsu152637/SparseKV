# SparseKV implementation handoff

[Overview](README.md) · [Roadmap](ROADMAP.md) · [Feature plan](docs/plans/sparsekv/plan.json)

## What a consumer can use

The [standalone Rust crate](Cargo.toml) exposes the synchronous [key contract](src/lib.rs), typed reads, [SQL preparation](docs/sql.md), [cache coordination](docs/cache.md) and [routing rules](docs/clustering.md). Applications supply storage, the authoritative source and any durable ownership protocol. The reference stores are test fixtures.

The independent [service library](service/Cargo.toml) accepts an injected backend. Its local adapter takes a raw store with prepared reads, a disjoint cache store and a bounded source. [HTTP](docs/http.md) and [WebSockets](docs/websocket.md) share caller admission, operations, workers and timeouts. Backend shutdown drains workers and releases retained plans. A disconnected client can leave an unresolved source write fenced. Follow the [recovery procedure](docs/http.md#recover-an-uncertain-source-write) before serving that key again.

## Checks to run

Follow the [verification guide](docs/verification.md) for the two locked builds, lint and formatting checks, consumer tests and rustdoc examples. Record the tested revision, selected targets and outcomes. The [candidate changes](changelog.d/contracts.md) describe the scope of the review.

The [shared trace](tests/common/trace.rs) checks expiry, replacement, deletion and rejected writes. The [loopback fixtures](service/tests/common/mod.rs) let each client exercise the same independent store, plan and source. The [stream tests](service/tests/websocket.rs) include bounded transfers, cancellation and late settlement. The [cluster suite](service/tests/cluster.rs) compares the embedded and network paths against a shared authority. A successful fixture run establishes only the exercised adapter behavior.

## Remaining engine and packaging checks

1. Review the [release import](docs/farwake.md) and [compatibility evidence](docs/ecs-compatibility.md). A development candidate cannot establish support for a released crate. Confirm the owner-approved published revision, effective features, license, typed storage access and deterministic ordering and commit boundaries in every world. Run both Kernel and storage consumers on that exact revision.
2. Integrate archetype storage, index and expiry changes as one atomic operation. Replay the key trace in fresh worlds. Prove snapshot consistency and read budgets against the engine. Keep SQL preparation and execution in SparseKV.
3. Verify the [runtime matrix](docs/plans/sparsekv/nodes/ecs-opt.json) against that same engine and feature set. Measure cold and repeated reads separately. Repeat transport, recovery and shutdown checks on the released adapter before claiming native or container parity.

The service is a library. Packaging a service executable and container remains future work. External deployment requires an [owner decision](ROADMAP.md#decisions-reserved-for-the-owner).
