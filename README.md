# SparseKV

SparseKV defines a synchronous Rust interface for reading, replacing and deleting binary values by key. Callers can make a write conditional on the current revision and set a time to live for each value.

The [crate](Cargo.toml) provides the public `Kv` trait, request and reply types, and validation helpers. It has no dependencies. The only map implementation lives in the [contract tests](tests/contract.rs). The storage engine, query layer and private service are planned.

## Use the contract

- Read the [conditional update example](src/lib.rs) to see how a caller handles a concurrent change.
- Check the [key semantics](docs/semantics.md) for expiry, capacity limits and the difference between a conflict and a failed request.
- Implement `Kv` for an adapter and replay the [shared trace](tests/common/trace.rs) with a controlled clock. The interface requires no network, container or async runtime.

## Verify an adapter

Run the following checks from the crate root. The first exercises the reference adapter and the second checks the Rust documentation examples. An engine needs its own replay of the trace.

```sh
cargo test --locked --offline --test contract
cargo test --locked --offline --doc
```

See the [roadmap](ROADMAP.md) for storage and query milestones, the [initial handoff](HANDOFF.md) for the starting assumptions and the [feature plan](docs/plans/sparsekv/plan.json) for progress.
