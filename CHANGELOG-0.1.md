# SparseKV 0.1 changelog

This candidate contains source only. Registry publication is disabled.

Applications supply their own storage. The Farwake ECS adapter remains [under review](docs/ecs-compatibility.md) until the owner approves a published release and both consumers pass on that revision. [Remaining engine work](HANDOFF.md#remaining-engine-and-packaging-checks) includes atomic index and expiry updates and SQL reads over consistent snapshots.

### 0.1.0 (unreleased)

#### Added

- Coordinate write-aside and write-through caching with a caller-supplied source. [CACHE-API](docs/cache.md)
- Route tenant keys to virtual shards and reject stale owners at commit. [CLUSTER-API](docs/clustering.md)
- Route point operations through one authority across embedded calls, HTTP and WebSockets. Tests model multiple owners in one process. [CLUSTER-SERVICE](docs/cluster-service.md)
- Require Kernel and storage tests for each proposed Farwake ECS import. [ECS-IMPORT](docs/farwake.md)
- Test keyed SQL reads against candidate ECS rows, including expiry and memory limits. [ECS-READ](docs/ecs-storage.md#read-an-ordered-set-of-keys)
- Exercise record moves, expiry and cache recovery in an isolated Farwake storage fixture. [ECS-STAGE](docs/ecs-storage.md)
- Serve authenticated HTTP requests over loopback with the optional service library and a caller-supplied backend. [HTTP-API](docs/http.md)
- Use the `Kv` interface to read, replace and delete binary values with revision checks and expiry. The crate needs only the Rust standard library. [KV-01](docs/semantics.md)
- Validate typed projections against a versioned catalog and distinguish missing values from empty payloads. [KV-02](docs/catalog.md)
- Limit record visits, rows, output bytes and working memory across a prepared read. [READ-API](docs/read-api.md)
- Prepare read-only SQL scripts once and bind new binary keys on each execution. [SQL-01](docs/sql.md)
- Stream bounded requests and responses over an authenticated WebSocket on the HTTP listener. [WS-API](docs/websocket.md)

#### Docs

- Run separate checks for the embedded crate and loopback service with test stores. Hosted checks are still required before merging. [TRAIN-01](docs/verification.md)
