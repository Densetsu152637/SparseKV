# Routing binary keys across owners

Use [the cluster module](../src/cluster/mod.rs) when a storage adapter can make ownership, data access and participant decisions part of one serialized transaction. The library supplies routing, admission, validation and replay rules. The adapter supplies the store, agreement protocol, clock, durable state and recovery. Existing single-store callers can continue using [the key interface](../src/lib.rs).

## Route once and verify again at the owner

Derive `Tenant` from an authenticated, stable, nonzero 128-bit namespace. Keep principal authorization separate, including when a caller asks to recover a write. Never accept a tenant, owner, incarnation or clock from request bytes as proof. Store and compare the complete pair of tenant and binary key. An ordinal or hash collision cannot identify a row.

[Router version 1](../src/cluster/routing.rs) uses the following portable encoding.

1. Reject empty keys and keys over the configured byte limit. Concatenate byte `01`, the tenant as 16 big-endian bytes, the key length as 8 big-endian bytes and every key byte unchanged.
2. Start with `0xcbf29ce484222325`. For each byte XOR the byte into the accumulator and multiply by `0x100000001b3`. All arithmetic wraps modulo 2^64.
3. XOR with the accumulator shifted right by 30 and multiply by `0xbf58476d1ce4e5b9`. XOR the result with itself shifted right by 27 and multiply by `0x94d049bb133111eb`. Finally XOR with itself shifted right by 31. All shifts are unsigned.
4. Reduce the result modulo the fixed nonzero virtual shard count, at most 65,535. Index a table with exactly that many assignments. Replace individual assignments to add owners. Changing the count or framing requires a separate versioned migration.

The [portable vectors](../tests/cluster.rs) use these expected values for sixteen virtual shards. Hexadecimal key bytes have no terminator.

| Tenant in hex | Key in hex | Digest in hex | Ordinal |
| --- | --- | --- | --- |
| 1 | 00 | 5a932498a40b20d6 | 6 |
| 1 | 00ff80 | c5cf378e597bd348 | 8 |
| 2 | 00ff80 | bbf8ddfcdfaa84a7 | 7 |
| 10000000000000000000000000000001 | 00ff80 | e70d492ea515f81b | 11 |
| 1 | 00ff8000 | 49cff78a2bb79851 | 1 |

Routing is advisory. Inside each shard transaction obtain current agreement and an independent identity for the receiving process. Build `Transaction` there. Withhold the clock sample if agreement is unavailable. [Ownership](../src/cluster/ownership.rs) verifies the caller, routing version and count, rederived ordinal, node identity, process incarnation and epoch before running any data callback. It maintains a clock floor even for reads. A disconnected replica cannot use its own clock or an old lease to serve data.

Keep the same serialization boundary through the actual lookup, comparison of live revision, effect, cache publication and recording of the decision. Never return a lock or lease token for a later unlocked operation. The trusted backend must revalidate the assignment at the participant and make the outcome durable before acknowledging. Ordinary `Kv` or cache source calls alone offer no distributed fencing. Select `Target::Unfenced` if the participant cannot meet this contract.

All raw, cache and typed reads reject keys with unresolved effects. A typed request carries exactly one binary binding and owner-local execution budgets. The owner prepares a bounded keyed projection, checks its catalog and plan identity, charges work before access and discards partial results on cancellation. Scans and multi-key requests have no route here. Fill tickets, local cache intents and prepared plans stay in their issuing process. Drain or retire them on handoff and prepare fresh handles at the destination.

## Reserve and replay a mutation

The [authority port](../src/cluster/operations.rs) separates a transport request number from a durable logical operation. A retried request can have a new transport number. Give a trusted issuer the checked operation and caller. It calls `issue` once, persists the reservation, and conveys the ID before dispatch. Loss of a reservation response alone causes no effect. Never issue a replacement for a possibly dispatched operation.

For an authenticated service, map its trusted tenant to `Tenant::from_authenticated`, its request number to `Request::request_id` and its logical ID through `MutationId::decode`. Use sixteen big-endian bytes, with 48 reserved zero bits, a 16-bit ordinal and a 64-bit nonzero per-shard serial. A decoded number has no issuing power. Reject missing or unknown IDs on repeatable writes. A service with no trusted issuance path must leave these operations disabled.

The [journal](../src/cluster/history.rs) binds each reservation to tenant, full key, put or delete, mode, condition, value and expiry policy. Issued operations may arrive in any order during their window. Unknown numbers, guesses, gaps, expired history and IDs belonging to other tenants cannot advance the issuer. The cursor survives eviction and migration. Exhaustion stops issuance.

| Observed state | Safe action |
| --- | --- |
| Reserved | Execute once under the current owner. Resolve relative expiry at the first effect. |
| Completed | Return the exact historical result, including conflicts, misses, revision and original absolute deadline. Leave the current row untouched. |
| Rejected with proof | Return `NotCommitted` on every retained retry. A new authorized mutation requires a new reservation. |
| Pending or malformed participant reply | Return `Ambiguous`. Block reads and new effects on the full scoped key. Recover from participant evidence only. |
| Changed body or unprovable history | Refuse without dispatch. Investigate the recorded outcome before any new submission. |

Reject receipts incompatible with the [condition and outcome table](semantics.md). For example, a revision-matched delete cannot report a miss, an unconditional put cannot conflict, and a successful matching put must issue a different revision. These checks apply equally to initial responses and recovery evidence.

For write-aside the application coordinates the source. For write-through the adapter coordinates it. In both modes a fenced participant must record the logical ID with the source effect and publish the canonical cache value or invalidate the old entry before confirming. Raw mutations have the same replay requirements. Persist the pending decision atomically with dispatch or use a durable agreement protocol that prevents any effect without the matching pending identity. On transport loss after dispatch, report ambiguity until authoritative evidence settles it. Recovery inspects that evidence under the current epoch and finishes cache repair without resubmitting. A stale callback cannot settle a different pending identity.

## Bound work and history

Acquire an [admission permit](../src/cluster/admission.rs) before queuing, with the authenticated namespace and recomputed ordinal. The gate counts total, per-shard and per-tenant work. Its striped tenant locks protect counters only. A stalled transaction holds no admission lock. Cancellation before dispatch drops the permit. After dispatch, keep it with the worker until work ends, even across disconnects. Partition in-flight budgets across front ends for a cluster-wide limit.

For `S` shards, each journal receives at most `min(per_shard, total / S)` slots and each tenant at most `per_tenant / S` there, rounding down. A zero share refuses reservations. This conservative partition leaves unused remainders and avoids a shared hot-path lock. Size each slot for fixed metadata, two bounded key copies while pending and one bounded value. Budget live records, source evidence, transfer copies and allocator overhead separately.

Reservations and completed receipts expire at equality with their respective deadlines. Issuance reclaims expired slots and empty tenant counters. Pending identities never expire. At capacity refuse new work and reconcile stuck effects. A transport timeout or TTL expiry cannot release an unresolved identity.

## Drain, transfer and recover

1. Roll out validation and durable recording to every participant before enabling clustered traffic. Verify reader and writer compatibility, stable routing vectors, time origin, configured limits and destination capacity. Reject mixed routing versions. Disable unfenced writers.
2. Drain work for one shard. Under agreement freeze its reachable owner at an immutable cutoff. Stop serving that shard and capture complete data, allocator state, [revision tokens and absolute deadlines](semantics.md), clock floor, source evidence and the complete journal. Other shards continue.
3. Transfer a bounded image. Compare it with the independently retained frozen original, including all tenant keys, metadata and pending decisions. The backend's image equality must cover every durable field. Validate an authenticated, complete encoding before constructing the image. The library defines no wire codec for backend state.
4. Re-sample the shared clock at activation. Keep the highest trusted observation separately from the immutable cutoff, including after failed installation. Persist this floor even when rolling back an installation transaction. Preserve elapsed transfer time. A deadline equal to the new time has already elapsed. Reject regressions, incompatible clock origins, stale cutoffs, incomplete images and reused lifetimes. Allocate a globally fresh destination incarnation greater than the prior one. Install the verified state and increment the shard epoch atomically before publishing placement.
5. On partition, missing original or failed installation, keep the shard unavailable. Restore agreement and the exact durable cutoff before retrying. An unreachable owner alone provides no proof that takeover is safe. Never bootstrap an existing shard from an empty history.
6. Roll back by draining and transferring the latest verified state to a compatible reader under another fresh incarnation and epoch. Block downgrade if it cannot retain every outstanding decision or deadline. Never revive the prior owner table or restore an old snapshot over newer state.

## Evidence still needed

The [test adapter](../tests/cluster/model.rs) models one serialized transaction per shard in one process. [Ownership tests](../tests/cluster/ownership.rs) exercise migration and stale access. [Replay tests](../tests/cluster/replay.rs) cover both cache modes and raw effects. [Receipt tests](../tests/cluster/receipts.rs) challenge incompatible participant responses on commit and recovery. [Admission tests](../tests/cluster/admission.rs) use barriers to check progress and reclamation. The [distribution test](../tests/cluster.rs) prints the shard histogram, busiest-to-mean skew and moved key count separately. Uniform-key skew says little about hot tenants or request frequency.

Before production, validate a real authority under process loss, partitions, delayed callbacks, crash recovery at each commit boundary, clock skew and concurrent migrations. Rehearse mixed-version rollback against actual persisted bytes. Measure per-tenant saturation, memory, throughput and tail latency under realistic skew, failures and transfer load. The fixture establishes neither automatic failover nor linear scaling.
