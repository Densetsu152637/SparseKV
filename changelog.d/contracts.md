# SparseKV 0.1.0 candidate

- Applications can implement the [Rust key contract](../docs/semantics.md)
  with the standard library. The crate includes typed projections,
  [prepared keyed SQL reads](../docs/sql.md), cache coordination and
  routing rules for caller-supplied stores.
- The optional service provides authenticated loopback HTTP and WebSocket
  access. An injected [cluster authority](../docs/cluster-service.md) can
  route point operations across owners.
- The [contract checks](../docs/verification.md) exercise these public
  interfaces with test stores. A released Farwake ECS storage adapter,
  atomic index and expiry updates, and SQL execution over live ECS
  snapshots remain [separate work](../HANDOFF.md).

This source candidate leaves registry publication disabled.
