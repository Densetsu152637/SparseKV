# Verify the SparseKV contracts

Run these commands from the root of a clean checkout with a current stable
Rust toolchain, Cargo, rustfmt and Clippy. Use a Linux host with a linker
and allow local TCP connections for the service tests. The first service
build needs registry access to fetch the versions in
[`service/Cargo.lock`](../service/Cargo.lock). Keep both lockfiles intact.

Record `git rev-parse HEAD`, `rustc -Vv` and the command output. Stop at
the first failed command. The [pull request workflow](../.github/workflows/contracts.yml)
runs the embedded and service checks in separate Linux jobs. The cases
below must run successfully for the jobs to pass.

## Embedded crate

```sh
cargo fmt --check
cargo tree --locked --all-features --target all --depth 1
cargo build --locked --lib
cargo clippy --locked --all-targets
cargo test --locked --lib --tests -- --format pretty
cargo doc --locked --no-deps
cargo test --locked --doc
```

The tree must contain just `sparsekv`, as in the [root lockfile](../Cargo.lock).
This job builds neither the service nor the engine adapter. Look for
`replay_frozen_trace` in [contract](../tests/contract.rs) and
`only_reassigned_keys_move_and_uniform_skew_is_reported_separately` in
[cluster](../tests/cluster.rs). Both must report `ok`. The separate
rustdoc run must report at least one passing example.

## Optional service

```sh
cargo fmt --manifest-path service/Cargo.toml --check
cargo build --manifest-path service/Cargo.toml --locked --lib
cargo clippy --manifest-path service/Cargo.toml --locked --all-targets
cargo test --manifest-path service/Cargo.toml --locked --lib \
  --test http --test websocket --test cluster -- --format pretty --test-threads=1
cargo doc --manifest-path service/Cargo.toml --locked --no-deps
cargo test --manifest-path service/Cargo.toml --locked --doc
```

The tests start their own listeners on OS-assigned loopback ports. The
workflow gives the test step five minutes. Check for `ok` beside each
case and at least one passing service rustdoc example.

| Target | Required case | What it exercises |
| --- | --- | --- |
| [http](../service/tests/http.rs) | `loopback_replays_the_public_key_trace` | Key operations over TCP and listener shutdown |
| [websocket](../service/tests/websocket.rs) | `same_key_trace_on_one_authenticated_connection` | The same operations on one authenticated connection |
| [cluster](../service/tests/cluster.rs) | `binary_records_and_both_cache_modes_agree_across_three_entry_points` | Agreement between embedded calls and both transports |

Treat a missing, filtered or ignored required case as a failure. The
[cluster fixture](cluster-service.md) models several owners in one process.
It cannot establish availability or recovery across machines.

## Separate engine verification

The optional [Farwake ECS checks](farwake.md) require a published upstream
release before the adapter can exercise its Kernel and storage consumers
against that release. Until then the checks above use injected stores.
See the [handoff](../HANDOFF.md) for the remaining storage, query and
packaging work.
