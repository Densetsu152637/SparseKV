# SparseKV

Use SparseKV to read, replace and delete binary values by key. Writes can require a matching revision and set an expiry. The [Rust crate](Cargo.toml) has no third-party dependencies. Supply a store that implements [`Kv`](src/lib.rs). The repository includes test stores and coordination logic. The released ECS storage engine is still pending.

## Choose an integration

- **Embed the crate.** Start with the [conditional update example](src/lib.rs) and [key semantics](docs/semantics.md). Use the [typed catalog](docs/catalog.md) with [prepared reads](docs/read-api.md) and [keyed SQL](docs/sql.md) over your own source.
- **Coordinate a cache.** Use [write-aside](docs/cache.md) when your application owns the authoritative write, or write-through when SparseKV calls an injected source. Keep raw and cache stores separate. The [routing contract](docs/clustering.md) describes the ownership guarantees a distributed adapter must supply.
- **Route point operations across owners.** Supply a [cluster authority](docs/cluster-service.md) to share authenticated, bounded dispatch across embedded calls, HTTP and WebSocket. The adapter requires an external issuer and fenced participants for writes. The included multi-owner fixture runs only in tests.
- **Serve trusted local clients.** The optional [service crate](service/Cargo.toml) exposes [HTTP requests](docs/http.md) and [WebSocket transfers](docs/websocket.md) on one authenticated loopback listener. Only an explicit `Server::bind` starts it. Both interfaces use the same dispatcher, binary operations and error codes.

## Verify an adapter

Replay the [shared key trace](tests/common/trace.rs) with a controlled clock. The [HTTP client](service/tests/http.rs) and [WebSocket client](service/tests/websocket/client.rs) exercise the same store fixtures. Run the following commands from the repository root with the locked packages cached. Runtime results for this revision remain unverified.

```sh
cargo test --locked --offline
cargo test --manifest-path service/Cargo.toml --locked --offline --test http --test websocket --test cluster
```

For engine integration and the remaining deployment decisions, see the [handoff](HANDOFF.md), [roadmap](ROADMAP.md) and [feature plan](docs/plans/sparsekv/plan.json).
