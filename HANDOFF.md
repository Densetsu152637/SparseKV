# Starting SparseKV implementation

[Overview](README.md) · [Roadmap](ROADMAP.md) · [First feature](docs/plans/sparsekv/nodes/kv-01.json)

Start implementation when the owner requests it. The first assignment is **KV-01**, the Rust key/value contract and a deterministic test trace. It needs no Farwake release. The [owner decisions](ROADMAP.md#decisions-reserved-for-the-owner) can remain open for this work.

## Check the starting point

On 2026-12-29, commit `495315cc3c169f590b6c11a109ef36f802861f1b` contained [a Rust 2024 manifest](Cargo.toml), [a lockfile with one package](Cargo.lock) and [an empty library](src/lib.rs). The repository was local with no remote. The plan uses `local/SparseKV` as a placeholder repository identifier. It does not identify a GitHub project.

The next implementer should verify the current branch, pending changes, crate inputs and [feature plan](docs/plans/sparsekv/plan.json) before editing. If the contract already exists, compare its evidence with the [node checks](docs/plans/sparsekv/nodes/kv-01.json) and choose the next ready feature. Keep machine plan edits in the plan tool. The paths in each node describe future work.

## Deliver the first contract

1. **Specify outcomes.** Use the KV-01 paths to document opaque byte keys and values, missing versus empty results, capacity limits and error precedence. Define conditional writes against a revision token and make a record invisible when the clock reaches its deadline.
2. **Define the Rust types.** Expose the request, result and error types needed by a downstream caller. Keep the crate dependency-free. Limit the reference map and controllable clock to the test harness.
3. **Freeze the test trace.** Write expected results before implementing the oracle. Insert a binary key with an empty value, overwrite it conditionally, reject a stale token and check that the prior value survives a rejected oversized write. Advance time to the deadline, reinsert the key and verify the old token cannot affect its replacement. Cover deletion and a subsequent miss.
4. **Verify and record the result.** The proposed check is `cargo test --locked --offline --test contract` in an authorized test environment. It has not run because the target does not exist yet. Confirm that the consumer test uses only public types and that the lockfile still lists one package. Update the overview and record the tested revision, command and outcomes against KV-01. An oracle pass establishes the contract only.

## Continue without guessing the ECS interface

After KV-01, build the [typed catalog](docs/plans/sparsekv/nodes/kv-02.json). The [script preparation tests](docs/plans/sparsekv/nodes/sql-01.json) can use catalog fixtures while the ECS team works.

Before integrating storage, obtain the [minimum ECS evidence](docs/plans/sparsekv/nodes/ecs-00.json) from the upstream team. Verify the public interface and deterministic stage guarantees for every world. Record the approved revision and effective crate features. Leave the adapter pending until that evidence exists, then confirm the resolved dependency matches it and replay the baseline trace in two fresh worlds.

Match the later [runtime matrix](docs/plans/sparsekv/nodes/ecs-opt.json) against that same approved and resolved dependency. If the revision or features differ, keep the matrix pending. The baseline can continue. A separately authorized dependency change requires refreshed upstream evidence and a successful baseline replay before the [runtime and storage checks](ROADMAP.md#runtime-and-storage-checks) can proceed.
