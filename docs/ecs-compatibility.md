# Farwake ECS storage compatibility

**ECS-00 is pending an owner-approved published release.** The standalone
`farwake-ecs` API described here is a development candidate. Its version,
`0.12.0-experimental.1` (Rust 1.99, edition 2024), cannot establish
[storage compatibility](plans/sparsekv/nodes/ecs-00.json). Keep
[storage integration](plans/sparsekv/nodes/ecs-01.json) pending until
the release checks below succeed on the same approved revision.

## Dependency boundary

The development profile sets `default-features = false` and requests no
features. The candidate declares no features or dependencies in
`crates/farwake-ecs/Cargo.toml`. Its resolved feature list and dependency
list are both empty. ECS requires no SQL library. SparseKV owns SQL
parsing, binding, execution and metrics.

Require `default-features = false` and no requested features on the
adapter's `farwake-ecs` dependency, including pins proposed by the
[release importer](../scripts/farwake.py). Follow the
[import review](farwake.md) and check the effective features too.

## Store a record

Upstream paths below are relative to `crates/farwake-ecs/`.

1. Create a `World` with `World::new`. Register each component type with
   `world.register::<T>(Placement::Movable)` and keep its `PoolId` in
   that world. Build a `Bundle` with `.with(pool, value)` for the key,
   payload, revision and any expiry. `world.spawn(bundle)` returns the
   live `Entity` (`src/world/registry.rs`, `src/world/handle.rs`).
2. Index the full entity by key. Its world, slot and generation identify
   a live record across archetype changes. Slot reuse changes generation.
   `world.handle(entity)` rejects stale and foreign identities. Rebuild
   the index from keys in a new world. Keep SparseKV revisions independent
   of entity IDs, row addresses and ECS ticks (`src/entity.rs`).
3. Read a component with `world.get::<T>(entity, pool)`. For a typed
   join, pass a tuple of `Read::<T>::new(pool)` projections and
   `Filter::new()` to `Plan::new(&world, projections, filter)`. Reopen
   `plan.view(&world)` after a commit. The same plan sees new matching
   signatures within the registration epoch. Recompile after a registry
   change. Check membership with `world.signature(entity)` or
   `world.archetypes()` (`src/query.rs`, `src/world/archetype.rs`).
4. Group a replacement and its revision in one `world.commit(edits)`.
   `Edit::Replace` requires existing components and `Edit::Insert`
   requires absent ones. Use `Edit::Upsert` to set an optional expiry
   and `Edit::Remove` to clear it. Target the live entity with
   `entity.into()`. Delete with `Edit::Despawn` or a standalone
   `world.despawn(entity)` (`src/world/bundle.rs`).

## Publication and failure

`World::commit` preflights edits in order against evolving membership.
A rejected edit leaves values, generations, ticks and history intact.
A batch with changes publishes once. Empty batches and absent removals
can leave the tick unchanged. Compare the receipt's `through` cursor and
records with `world.changes_since(before)`, where `before` came from
`world.cursor()`. On `WorldError::Lagged`, rebuild from current state.
`WorldError::Observer` reports an already committed cursor. Reconcile
before retrying (`src/world/transition.rs`, `src/world/journal.rs`,
`src/world.rs`).

SparseKV must coordinate its own key index, expiry queue and accounting
with publication. ECS rollback excludes external effects, panics and
allocation failures. Keep speculative work free of side effects.

## Deterministic baseline

Build a separate driver with `schedule.build(&world)` for each world.
Use `Scheduler::new(Limits::default(), StdExecutor::serial())` and
`driver.tick(&mut world, &mut scheduler, &Cancel::default())`. For the
same declarations, registration order and published inputs, deterministic
jobs preserve their ordered effects across runtime waves. Within a phase,
lower barriers precede higher ones. Dependencies and conflicts can split
a barrier into multiple stages. Each ordinary stage reads one committed
state and publishes successful outputs in registration order. A failure
before publication discards that stage and skips later stages. Earlier
publications stand. Deferred chains hold edits until a flush. Keep them
out of the baseline (`src/jobs.rs`, `src/jobs/plan.rs`, `src/schedule.rs`,
`src/schedule/driver.rs`).

## Checks required on the released revision

All release checks are pending. After the import workflow runs, a SparseKV
maintainer must independently verify the published Farwake release and
obtain owner approval for that exact pin. An empty scan, a development
build or a successful import alone leaves ECS-00 open.

1. Resolve the published tag through any annotated tags to the full Git
   commit. At that commit inspect `crates/farwake-ecs/Cargo.toml`,
   inherited workspace fields and the applicable license. Record the
   release, tag, peeled commit, manifest, crate version, license and
   owner approval here. Match the [adapter manifest](../adapters/farwake/Cargo.toml)
   and [lockfile](../adapters/farwake/Cargo.lock) to that source.
2. From the SparseKV root, inspect
   `cargo metadata --locked --format-version 1 --manifest-path adapters/farwake/Cargo.toml`.
   Match the resolved ECS source to the approved commit. Record effective
   features and dependency edges. Stop if the empty profile changes.
3. Run both consumers on that pin with
   `cargo test --locked --manifest-path adapters/farwake/Cargo.toml --test released_kernel --test released_storage`.
   Record the run and individual results here. Require every named test
   below to execute and pass. Missing, ignored or filtered tests leave
   the gate open.

   | Consumer target | Required tests |
   | --- | --- |
   | `released_kernel` | `exported_kernel` |
   | `released_storage` | `storage_contract`, `storage_rows`, `storage_cache`, `storage_schedule` |

4. Before promoting ECS-01, independently match its resolved tag, peeled
   commit and effective features to the approved ECS-00 record. Verify
   both consumer results for that exact pin. Repeat the checks if it moves.

### Baseline evidence to verify

- In the matching Farwake checkout, run
  `cargo test --locked -p farwake-ecs --no-default-features --test kernel --test world --test query --test jobs --test schedule`.
  Confirm discovery of `late_validation_rejects_the_entire_stage_and_pending_resources`
  and `publication_is_independent_of_slots_workers_and_completion_order`.
- Repeat the same adapter trace in two fresh worlds. Retire and reuse a
  slot, reject stale and foreign handles, then reject a batch whose second
  replacement targets a missing component. Verify the original value,
  tick and cursor survive. Insert the component and verify the existing
  typed plan now finds the row.
- In each world register a barrier 1 reader before a barrier 0 writer in
  `Phase::Update`. Have the reader copy the writer's value into another
  component. Require two ordered `Status::Published` stages, the copied
  value, and matching job, tick and cursor sequence traces across worlds.
  Reject a later stage and verify that the first write survives. Compare
  traces without equating world identities. This checks the supported
  baseline only. Other runtimes require separate evidence.
