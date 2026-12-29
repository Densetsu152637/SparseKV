# Reviewing the Farwake ECS import

The [adapter](../adapters/farwake/Cargo.toml) is a separate Cargo workspace.
It depends on the SparseKV contract by path. Neither the core nor the service
depends on the adapter. Before the first eligible release it exports only
`Kv`. The first import adds `ecs` as a re-export of the released crate and
registers two independent Cargo integration tests. Storage compatibility
and production integration remain separate decisions under ECS-00 and
ECS-01.

## Required release checks

The dependency specifies only the official Git URL, the release tag and
`default-features = false`. Both the first import and subsequent PRs reject
omitted or enabled defaults and explicit feature lists.

- `released_kernel` runs [the adapter consumer](../adapters/farwake/checks/kernel.rs).
  The named `exported_kernel` test creates a `Kernel`, spawns an entity and
  checks that it is alive. Disabling the export must break compilation.
- `released_storage` runs all of `checks/storage.rs` against the released
  `World` API and the staged implementation in `src/store/mod.rs`. The tests
  `storage_contract`, `storage_rows`, `storage_cache` and `storage_schedule`
  must each pass. Ignored, failed or filtered cases block the update.

Missing storage sources, unavailable World operations and incomplete
test reports stop the read-only job before a proposal can be created.

## First release

The [Farwake ECS workflow](../.github/workflows/farwake.yml) checks weekly
and on manual dispatch from the default branch. It ranks published GitHub
releases of `Densetsu152637/Farwake-Engine` by SemVer, including prereleases
such as `v0.13.0-experimental.1`. A final release outranks its previews.
Drafts, bare tags, development branches and the old `engine-ecs` facade
cannot supply the dependency.

The check resolves annotated tags to commits and looks for
`crates/farwake-ecs/Cargo.toml` in complete Git trees. Only confirmed
absence permits trying an older release. Missing or truncated evidence,
moved tags, API errors and rate limits stop the update. An empty eligible
set leaves the adapter unchanged. Retry a transient failure after the
service recovers or its rate limit resets.

For the first import, the read-only job reproduces the adapter lock with
Cargo and runs both integration tests. The initial lock template assumes
the standalone ECS uses only the standard library with its default
features disabled. If Cargo resolves a different graph, automation stops
for dependency review. The write job independently reconstructs the same
three files from the default commit and fresh release evidence. It
checks their digest before creating `updates/farwake-ecs` and a draft PR.
It runs no Cargo or upstream code, accepts no file artifacts and never
overwrites a branch or merges a PR.

## Restricted repository permissions

Use only `updates/farwake-ecs` to recover the first import. Check for an
existing PR from this branch and for any open PR changing the adapter
manifest, including forks. Reuse the existing review. Stop for maintainer
review if the branch differs or the proposal was closed. A retry can
resume an exact match after GitHub denies PR creation.

After submitting a draft, the workflow verifies both repository names,
branch names and commits in the response and reads both branch tips
again. If confirmation is incomplete or either tip moved, stop for
manual review of the existing branch and any PR. Do not submit another
request or overwrite either branch.

If the branch is absent, create `updates/farwake-ecs` from the clean
default branch. If it exists, use the compare link in the check summary
to inspect the proposed changes. Never overwrite it. Recovery requires
no settings or secret changes.

From the repository root, use Python 3.11+ and a Rust toolchain supporting
the upstream release. The networked steps require a published eligible
release. Run Cargo in an isolated environment without write credentials.

```sh
python3 -B scripts/farwake.py prepare
cargo generate-lockfile --manifest-path adapters/farwake/Cargo.toml
python3 -B scripts/farwake.py verify
cargo test --locked --manifest-path adapters/farwake/Cargo.toml --target-dir target/farwake --doc
cargo test --locked --manifest-path adapters/farwake/Cargo.toml --target-dir target/farwake --test released_kernel
cargo test --locked --manifest-path adapters/farwake/Cargo.toml --target-dir target/farwake --test released_storage -- --format pretty
git diff -- adapters/farwake
```

Confirm all four storage tests and the Kernel test ran. CI checks the
storage report by reading the test output on standard input with
`python3 -B scripts/farwake.py storage-report`.

Review the tag, peeled commit, crate version, license terms and dependency
graph. Commit only the adapter manifest, lockfile and first-import export.
Push `updates/farwake-ecs` only if absent. Check again for an existing
proposal. If none exists, open a draft from the verified branch.

```sh
gh pr create --draft --head updates/farwake-ecs --fill
```

Keep the PR in draft while awaiting validation. Approve any pending
GitHub run and confirm the checks on the proposed revision. If checks
never start, ask a maintainer to resolve that on the same review.

## Later releases

After the first merge, [weekly Cargo Dependabot](../.github/dependabot.yml)
targets only `farwake-ecs` in the adapter. The bootstrap job stops creating
branches. The read-only scan still reports newer releases. Dependabot
normally keeps a stable pin on stable releases. To adopt a newer preview,
use the preparation and test commands above on a separate update branch.
Subsequent version changes need only the manifest and lockfile.

An upgrade requires the previous release to remain published at its
original commit and crate version. The new pin must match the newest
eligible release, or the newest stable release for a stable-to-stable
update. The lock must resolve the official Git tag to its exact commit
and crate version. Unchanged pins are verified against their own
published release, so an unrelated change can proceed after a newer
version appears. Run the selection and proposal
fixtures offline with `python3 -B scripts/test_farwake.py -v`.
