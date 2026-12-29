# Reviewing the Farwake ECS import

The [adapter](../adapters/farwake/Cargo.toml) is a separate Cargo workspace.
It depends on the SparseKV contract by path. Neither the core nor the service
depends on the adapter. Before the first eligible release it exports only
`Kv`. The first import adds `ecs` as a re-export of the released crate and a
Rust documentation test that creates a `Kernel`, spawns an entity and checks
that it is alive. Storage compatibility and integration remain separate
decisions under ECS-00 and ECS-01.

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
Cargo and builds the public examples. The initial lock template assumes
the standalone ECS uses only the standard library. If Cargo resolves a
different graph, automation stops for dependency review. The write job
independently reconstructs the same three files from the default commit
and fresh release evidence. It checks their digest before creating
`updates/farwake-ecs` and a draft PR. It runs no Cargo or upstream code,
accepts no file artifacts and never overwrites a branch or merges a PR.

## Restricted repository permissions

Check for an existing PR or branch first. A retry can resume the same
branch after a denied PR write. For a denied write, follow the compare
link in the check summary. Review any stale branch or closed proposal
manually. If no branch exists, start a review branch from a clean default
checkout and use the procedure below. There is no need to change repository
settings or add a secret.

From the repository root, use Python 3.11+ and a Rust toolchain supporting
the upstream release. The networked steps require a published eligible
release. Run Cargo in an isolated environment without write credentials.

```sh
python3 -B scripts/farwake.py prepare
cargo generate-lockfile --manifest-path adapters/farwake/Cargo.toml
python3 -B scripts/farwake.py verify
cargo test --locked --manifest-path adapters/farwake/Cargo.toml --target-dir target/farwake --doc
git diff -- adapters/farwake
```

Review the tag, peeled commit, crate version, license terms and dependency
graph. Commit only the adapter manifest, lockfile and first-import example.
Push the review branch and open a PR. Check that the read-only validation
ran on the proposed revision and approve any pending GitHub run before
merging. If it never starts, open a maintainer PR with the same reviewed
changes and confirm the checks there.

## Later releases

After the first merge, [weekly Cargo Dependabot](../.github/dependabot.yml)
targets only `farwake-ecs` in the adapter. The bootstrap job stops creating
branches. The read-only scan still reports newer releases. Dependabot
normally keeps a stable pin on stable releases. To adopt a newer preview,
repeat the manual procedure on a fresh branch. Subsequent version changes
need only the manifest and lockfile.

A PR changing the pin must match the newest eligible release, or the newest
stable release for a stable-to-stable update. The lock must resolve the
official Git tag to its exact commit and crate version. Unchanged pins are
verified against their own published release, so an unrelated change can
proceed after a newer version appears. Run the selection and proposal
fixtures offline with `python3 -B scripts/test_farwake.py -v`.
