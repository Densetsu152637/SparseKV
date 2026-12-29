# Serve point requests through an injected cluster

Use [Cluster](../service/src/cluster.rs) when a trusted application already
owns the shard authority, clock, mutation issuer and recovery process. For a
single tenant with ordinary stores, keep the [local adapter](http.md).
Neither option opens a socket until the host calls `Server::bind`.

## Wire one dispatcher

1. Give every owner the same [routing version, virtual shard count, key
   limit and clock domain](clustering.md). Implement `ClusterAuthority` over
   the same authority used by embedded callers. Keep a host-side reference
   for reservations, recovery and handoff.
2. Implement `validate_select` with the [bounded keyed SQL parser](sql.md)
   and a compatible catalog. Validate the projection without accessing rows.
   In `resolve`, return the current advisory owner and an `Authority` endpoint
   bound to the authenticated caller, cancellation controls and optional SQL
   text. Never retain a plan from another process. Prepare, execute and release
   at the receiving owner inside the validated point read.
3. Construct `Cluster::new(authority, options, limits)` with an `Arc` of the
   implementation. Set `ClusterOptions::router`, in-flight `capacity`, a fresh
   nonzero plan `instance`, a positive `lease` up to one hour, `plan_slots`
   from 1 to 65,536 and `plans_per_tenant` from 1 to that slot count. Reserve
   enough memory for each script up to the lower of the script, plan and
   owned-byte ceilings, plus lease and index storage. Budget worker memory
   separately for active executions.
4. Use `cluster.dispatcher()` for trusted embedded submissions and for the
   [authenticated HTTP listener](http.md#start-and-stop). A clone shares
   admission, leases and shutdown. The [WebSocket upgrade](websocket.md#connect)
   uses the same credential checks. A bearer selects both tenant and principal.
   The host must authorize the principal for that tenant's data and actions.
   Enforce any finer-grained rights at the authority, including on retries.
5. Keep the listener on numeric loopback. Require the exact Host, reject
   every Origin and keep credentials outside request URLs and logs. Use
   `Server::shutdown` or, without a listener, `Dispatcher::shutdown` to
   drain workers and release retained scripts. Shut down external authority
   resources separately after the last user drains.

Use the [test host](../service/tests/cluster/wire.rs) as a wiring example.
It configures two workers, one queued request and three total admission
slots, with one outstanding call per tenant and per shard. The
[admission gate](../src/cluster/admission.rs) derives the shard from the
authenticated tenant and full binary key before entering the queue. Preparing
and releasing a script charge total and tenant capacity only. To allow a
second tenant on another shard to progress, leave worker and total capacity
above either individual limit. Partition budgets across independent front
ends for an aggregate limit. Global socket or worker exhaustion can still
refuse requests.

## Choose an operation

Both routes use the existing [v1 envelope, conditions, expiry policies and
result encoding](http.md#send-one-request). Correlation IDs identify a
transport exchange. No operation accepts a tenant, node, epoch, clock,
replication command or administration request.

| Opcode and arguments | Cluster behavior | Success payload |
| --- | --- | --- |
| `[1,key]`, `[10,key]` | Read a raw or cached record | Null or value, revision and absolute deadline |
| `[2,key,value,condition,expiry]`, `[3,key,condition]` | Apply a reserved raw put or delete | Revision or null for a put, deletion code for a delete |
| `[4,script]`, `[5,handle,[[1,key]]]`, `[6,handle]` | Lease validated SQL text, execute one binding, release | Handle, complete typed rows, null respectively |
| `[23,key,value,condition,expiry]`, `[24,key,condition]` | Apply a reserved write-aside put or delete | Same as 2 and 3 |
| `[25,key,value,condition,expiry]`, `[26,key,condition]` | Apply a reserved write-through put or delete | Same as 2 and 3 |

Opcodes 23 through 26 extend v1. The local backend retains its existing
operations and refuses the new ones. Earlier decoders reject unknown
opcodes. Custom Rust backends matching `CacheOp` exhaustively must handle
`FencedPut` and `FencedDelete`. Keep the original mode active until clients
and participants support the same contract.

In write-aside mode, the application's fenced participant coordinates the
external write and cache invalidation. In write-through mode, the adapter's
participant coordinates the write and publishes the canonical value or
invalidates it. Both must join the authoritative transaction. The clustered
backend refuses local-only opcodes 11 through 22. A client cannot use local
fill or publication handles to settle a clustered write.

Use null for the mutation field on every read, preparation and release.
Handles bind to both principal and tenant. A handle retains validated text
at the front end, so the same handle can route a new execution to a new
owner. After expiry, release or front-end replacement, prepare again.
Reject scans, multiple statements and multiple bindings before any row
access. On a budget failure or incomplete transfer, discard the entire
result.

## Reserve once and recover by evidence

1. Before sending a mutation, have a trusted issuer call `Authority::issue`
   with the authenticated tenant, route and exact `Mutation`. Retain the
   resulting `MutationId` and original request. Send the ID as 16 big-endian
   bytes in the fourth envelope field. No listener request allocates one.
2. At access, independently check agreement, receiving node, incarnation,
   epoch, tenant, key and time using [Ownership](../src/cluster/ownership.rs).
   Serialize those checks with the effect, revision allocation, expiry
   resolution and durable decision. Persist pending identity and participant
   evidence across failures. An ordinary unfenced store cannot provide this.
3. A lost reply can conceal a commit. Do not automatically resubmit. For an
   authorized retry with retained history, change the transport ID and keep
   the logical ID, tenant, full key, mode, operation, value, condition and
   expiry unchanged. A completed attempt returns its historical outcome.
   Replaying a relative TTL cannot extend it or resurrect an expired row.
4. For an uncertain outcome, use `Authority::recover` at the current owner.
   Supply the same attempt and verify participant evidence without sending
   another source write. Repair publication before acknowledging completion.
   Missing evidence keeps raw, cache and typed reads fenced. A disconnect
   releases the transport slot. A detached worker retains its admission
   permits until it returns. Pending decisions survive the worker and never
   expire with the transport or record.

| Protocol code | Interpretation |
| --- | --- |
| 1 | Malformed envelope, including a mutation ID with the wrong type or length, or an all-zero ID |
| 6 | Capacity exhausted before further work |
| 7 | Outcome unknown. The write attempt is ambiguous or `Authority::apply` returned `Unavailable` after dispatch |
| 10 | Placement resolution or a read returned `Unavailable`, or the owner is stale or the shard frozen |
| 20 | Unresolved effect blocks a read |
| 21 | Stale handle, missing required ID, nonzero ID with invalid reserved bits or zero serial, changed request or unprovable history |
| 22 | The participant proved final non-commit |
| 24, 25, 27 | Unsupported operation or script, invalid binding, or exhausted read budget |

Only a proven non-commit settles an uncertain write as rejected. Refusal of a
retry, including an expired receipt at the exact retention deadline, says
nothing about earlier effects. Never allocate a replacement to bypass
unresolved or missing history. The [HTTP error table](http.md#admission-and-errors)
gives the status codes. WebSockets carry these protocol codes in Abort.

## Add capacity and roll back

- Confirm the destination can preserve all data, deadlines, clock floors,
  revision allocators, issuer cursors, retained receipts, pending identities
  and participant evidence. Check memory and compatible readers before
  enabling traffic. Refuse writes if any required participant lacks fencing.
- Add owners by reassigning selected virtual shards. Keep the routing
  version and count fixed. Drain each selected shard, freeze under agreement
  and follow the [verified transfer procedure](clustering.md#drain-transfer-and-recover).
  Keep the original cutoff, verify the complete received image, advance
  the clock and install a fresh incarnation and epoch atomically. Publish
  placement only after installation. Exercise a point read and a retained
  retry before reopening that shard.
- If agreement, image validation or clock checks fail, stop serving the
  affected shard. Preserve the cutoff and evidence. To roll back, transfer
  the latest verified state under another fresh epoch to a compatible
  reader. Block rollback if the reader cannot preserve a pending decision
  or a deadline. Restoring an old table or switching traffic to an empty
  local store can lose committed data.

## Reproduce the distribution and progress experiments

From the repository root with locked dependencies already cached, run

```sh
cargo test --locked --offline --test cluster only_reassigned_keys_move_and_uniform_skew_is_reported_separately -- --nocapture
cargo test --manifest-path service/Cargo.toml --locked --offline --test cluster -- --nocapture
cargo test --manifest-path service/Cargo.toml --locked --offline --test http --test websocket
```

The [routing experiment](../tests/cluster.rs) hashes 16,384 big-endian
integer keys into 16 virtual shards for one tenant. It reports the histogram,
busiest-to-mean ratio and moved count after reassigning eight shards. Only
keys on those eight shards should change owners.

The [service experiment](../service/tests/cluster/progress.rs) records
owner-side reads for 256 authenticated namespaces using the same binary
key across four shards. Counts must sum to 256, every shard must receive
work and idle tenant counters must return to zero. A separate test pauses
one source commit inside its transaction, closes the WebSocket, rejects
128 other identities on that saturated shard and requires a different
tenant on a different owner to commit through the freed socket before the
pause is released. The first key stays fenced through handoff until recovery.
The [replay cases](../service/tests/cluster/replay.rs) inject lost replies
on both sides of commit and a move after resolution but before access.

These are deterministic experiments in one process with
[per-shard locks and synthetic evidence](../service/tests/cluster/model.rs).
They establish neither distributed consensus nor throughput or availability
across hosts. Measure real participants separately under skew, partitions,
process loss, clock disagreement and migration. Record per-tenant throughput,
tail latency, memory, rejection rates and recovery time with the actual
durability and network settings.

The implementation and test sources were checked statically at
`33e4f1291284d5b7f46d8701690f0dba838363ac` on 2026-12-29. Runtime
validation of this candidate is pending.
