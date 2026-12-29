# Key operations

[Overview](../README.md) · [Public interface](../src/lib.rs) · [Types and validation](../src/contract.rs)

## Read and write bytes

A key is a nonempty byte sequence. Compare every byte, including zeros and invalid UTF-8. A value can be any byte sequence, including the empty sequence. A read of a present empty value returns `Lookup::Found` with an empty vector. A missing, deleted or expired key returns `Lookup::Missing`.

`Get`, `Put` and `Delete` borrow buffers for one synchronous call. After the call the caller can reuse or drop those buffers. Each returned `Record` owns its value, revision and optional expiry. Deleting a key or dropping the store leaves earlier replies intact. Debug output omits key and value bytes.

Each operation takes effect at a single instant. The store samples its clock once and uses that instant for visibility, conditions, quota accounting and the new deadline. Another writer can act between two calls. To protect a read followed by a write, pass the read revision to `Condition::Matches` on the write.

## Conditional mutations

A successful put returns `PutOutcome::Stored` with a fresh revision and replaces both value and expiry. A failed condition returns `Ok(PutOutcome::Conflict)` or `Ok(DeleteOutcome::Conflict)`. A caller can read again and decide whether to retry. The store checks the condition before reporting a missing delete.

| Condition | Put with no live record | Put with a live record | Delete with no live record | Delete with a live record |
| --- | --- | --- | --- | --- |
| `Any` | Stored | Stored | Missing | Deleted |
| `Absent` | Stored | Conflict | Missing | Conflict |
| `Matches(token)` | Conflict | Stored if equal, otherwise Conflict | Conflict | Deleted if equal, otherwise Conflict |

The table assumes all other checks succeed. Conflicts and errors leave the stored value, revision, deadline and accounting unchanged. Time can still advance independently.

### Revision identity

Clients compare `Revision` tokens for equality and echo them unchanged. Preserving only the low half can let a stale client change a replacement after restart.

An engine assigns each store lifetime a fresh nonzero 64-bit identity. The identity must differ across instances and restarts wherever their tokens can meet. Within a lifetime each successful put uses a fresh nonzero 64-bit sequence across all keys, even for identical bytes. Reads keep the same revision. Deletion and expiry never release a token for reuse. If the engine cannot issue a fresh token it must reject the write with `Error::RevisionExhausted`.

`Revision::new(lifetime, sequence)` checks both fields. `to_u128` puts the lifetime in the high half and the sequence in the low half. `Revision::from_u128` rejects either zero half with `None`. These checks validate the encoding. The engine owns allocation and the live comparison. A token conveys no authorization.

## Expiry

The store defines the origin of a nondecreasing logical clock in whole milliseconds. A deadline describes record visibility on that clock. A network timeout concerns the request and has no effect on the stored deadline.

| Put policy | Stored deadline |
| --- | --- |
| `Expiry::Never` | None. This also clears an older expiry. |
| `Expiry::TtlMillis(n)` | The write time plus positive `n`, using checked addition. |
| `Expiry::At(end)` | The supplied absolute deadline, which must be in the future. |

A record with a deadline is live only while the clock is strictly below that deadline. At equality it disappears from reads, conditions and live quotas, even before cleanup. An old cleanup event must leave a replacement intact.

## Rejection order

Use the first applicable outcome below. Skip checks that do not apply to the operation.

1. **Validate input.** Reject an empty key, then an oversized key. For a put, reject an oversized value next, then a zero TTL. The errors are `EmptyKey`, `KeyTooLarge`, `ValueTooLarge` and `ZeroTtl` in that order.
2. **Check availability.** Return `Unavailable` when the store cannot serve the operation. This outcome guarantees the operation did not commit.
3. **Resolve expiry.** Sample time. Reject relative overflow with `DeadlineOverflow` or an absolute deadline at or before that time with `DeadlineElapsed`.
4. **Check the live record.** Resolve a read now. For mutations evaluate the condition, returning a conflict on failure. An allowed delete now returns `Deleted` or `Missing`.
5. **Check capacity.** For a put, check the proposed live entry count before the proposed byte total. `Error::Capacity` identifies the first exhausted resource and its limit.
6. **Issue the revision and commit.** Reject exhaustion before publishing any part of the write. Publish the new record and its accounting together.

### Counting capacity

All four bounds from `Kv::limits` are inclusive. Zero is a real bound. Key and value sizes count bytes. Each live key consumes one entry and the sum of its key and value lengths, including the key of an empty value.

For `Limits::check_capacity`, supply counts for the other live records only. Exclude the record being replaced and all expired records. Add the requested key and value exactly once. Overflow exceeds the limit. Physical allocation, indexes and cleanup bookkeeping need separate engine budgets.

## Replay the contract

The [frozen trace](../tests/common/trace.rs) takes an empty `&mut dyn Kv` configured with `trace::LIMITS` and a callback that sets absolute logical time. The [reference adapter](../tests/contract.rs) shows this in `replay_frozen_trace`. A new adapter can import the same test module and supply its own clock setter. Keep the expected outcomes fixed. The trace binds tokens to successful writes so it can check identity without prescribing the allocator.

| Clock in milliseconds | Required observation |
| --- | --- |
| 100 | A binary key is missing, then holds an empty value expiring at 102. |
| 101 | A matching write installs a new revision and four bytes expiring at 105. |
| 104 | The replacement survives the old deadline, stale writes and an oversized write. Its one-byte key prefix names a separate record. |
| 105 | The key is missing. Reinsertions after expiry and deletion reject stale writes and deletes even when the bytes match. |
| `u64::MAX - 1` | A one-millisecond TTL succeeds. Two milliseconds overflow. |
| `u64::MAX` | The final record is missing. |

The reference adapter exercises the contract only. A storage engine still needs its own concurrency, memory and cleanup tests. The Rust interface and test inputs were inspected at `fcb48ba384658dbba6811787894e4eb90b4fb960` on 2026-12-29. The [verification commands](../README.md#verify-an-adapter) run separately.
