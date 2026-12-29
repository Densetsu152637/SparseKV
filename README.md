# SparseKV

SparseKV is a planned in-memory key/value database for Rust applications, game servers and cloud services. Farwake ECS archetypes will hold the records. SparseKV will provide atomic key operations and prepared SQL scripts for frequent reads and metrics. Farwake ECS will remain SQL-free.

**Current state** — The [crate](Cargo.toml) contains an [empty library](src/lib.rs) with no dependencies. There is no database API, ECS integration, SQL engine or runnable service yet.

The design offers two ways to use the same backend. Rust callers will embed it directly without Docker, a network connection or a required async runtime. A separate Dockerfile will package the backend as a private microservice.

## Where to start

- Read the [roadmap](ROADMAP.md) for the storage design, milestones and decisions reserved for the owner.
- Follow the [implementation handoff](HANDOFF.md) to start the first Rust contract without an ECS dependency.
- Inspect the [feature plan](docs/plans/sparsekv/plan.json) and its [acceptance checks](docs/plans/sparsekv/nodes/) for dependencies and progress.

To inspect the crate from the repository root without building it, run `cargo metadata --locked --offline --no-deps --format-version 1`.
