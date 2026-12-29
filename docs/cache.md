# Coordinate a cache with an authoritative source

[Key semantics](semantics.md) · [Cache API](../src/cache/mod.rs) · [Source interface](../src/cache/source.rs) · [Consumer tests](../tests/cache.rs)

Use `sparsekv::cache::Cache::new(store, max_pending_keys)` with a private [`Kv` implementation](../src/lib.rs). Start with an empty cache or a verified copy of the source. Route every access and mutation for a key through the same coordinator. Include any tenant, authorization or schema scope that changes the answer in the key. The application owns serialization and the source of truth.

A fence is a reservation that hides the previous cached value. While a write owns the key, new valid reads, fill requests, invalidations and writes to that key fail admission with `CacheError::Fenced`. Invalid input can fail validation first. Completing a fill issued before the write returns `CacheError::Stale` because the write retired its token. A previously returned snapshot remains a copy of what was visible at its read time. Other keys can proceed between calls, subject to admission limits.

## Read and fill

Use `get(key)` for an ordinary read. A miss is `Ok(Lookup::Missing)`. An empty value is a hit. On a miss, call `begin_fill(key)` **before** reading the authority. Check the returned snapshot again because the key may have changed. The same method can start a refresh of a live record.

1. Keep the returned `Fill` token with this request. If you use the cached hit or the source read fails, call `cancel_fill(key, &fill)`.
2. Fetch the current authoritative value. For a confirmed positive read call `finish_fill(key, &fill, Canonical::new(bytes))`. Use `with_expiry` to limit freshness. For an absent source result, cancel the fill. If a live cached value needs removal, do so through the coordinated write path. The cache stores no negative entries.
3. If completion returns `CacheError::Stale`, discard the source response and read again. Never return a late result as current. A new fill, cancellation, write or invalidation retires the prior generation even if both snapshots were misses. A failed completion spends a matching token.

A fill over a live entry uses its original revision as an atomic put condition. Expiry at the exact deadline, removal or replacement defeats the put. A miss uses `Condition::Absent`. Revisions alone cannot detect a change from absent to present and back, so the coordinator checks the fill generation as well. All changes must pass through it.

The store samples its clock at publication. A relative TTL starts then. If time spent fetching the value counts against freshness, use `Expiry::At` with a deadline on the store's clock. A timeout waiting for a source response never releases a write fence.

## Write-aside

Choose this path when the application owns the external operation.

1. Call `begin_write(key)` **before** dispatch. Stop on an admission error. Keep the `Intent` with the request.
2. Perform the application write once. Only a known rejection or certainty that the operation was never dispatched permits `reject(key, &intent)`. This preserves the prior record and its original expiry.
3. After commitment, call `confirm(key, &intent, Confirmation::Put)` or `Confirmation::Delete` for a deletion. Both invalidate the cached copy. For a confirmed put, an explicit `Confirmation::Refresh(Canonical::new(bytes))` publishes the source's final bytes. The source may normalize the input. Construct `Canonical` from its result or a fresh authoritative read. The coordinator cannot verify the provenance of caller-supplied bytes.
4. Leave an ambiguous write fenced. If publication fails after commitment, repair only the cache. An old intent cannot undo that failure by calling `reject`.

Write-aside and reconciliation take no source writer. For a cache-only invalidation, `invalidate(key)` retires fills and removes the cached copy. It cannot override a live write. Failure of an admitted deletion also leaves a fence.

## Write-through

Pass a mutable `Source` adapter to `put_through` or `delete_through`. The coordinator validates the key and submitted value size against the store limits and obtains a slot before calling the adapter. Each admitted call invokes exactly one source method. A successful put caches the returned `Canonical`. A successful delete invalidates the copy, including when the source already confirms absence.

| Result | Source effect | Caller action |
| --- | --- | --- |
| `Ok(())` | Committed and cache updated | Continue |
| `ThroughError::Before` | No source call | Address the admission error |
| `ThroughError::Rejected` | Definitely unchanged | Handle the rejection. The old record retains its deadline |
| `ThroughError::Unknown` | May have committed or may still be running | Keep the fence and establish the final outcome |
| `ThroughError::CommittedUncached` | Committed, publication failed | Reconcile without replaying the source mutation |

An adapter must classify every possibly committed failure as `SourceError::Unknown`. The library does no internal retries. A second call after a completed write is a new operation. The application owns request deduplication, source timeouts and the handling of sensitive error details.

## Reconcile a lost reply

Capture `pending(key)` **before** checking the authority. It returns the current write generation even if the original caller dropped its handle. Match the recovered token to the specific source operation whose outcome you are checking. The same key may already have a newer writer. If you cannot establish the match, leave the key fenced. Verify that the matching operation has settled and cannot commit later. Use a definitive operation status or another ordering guarantee from the source. A read racing a still-running writer is insufficient.

With that generation, call `reconcile(key, &intent, result)` using the known final state. Refresh with confirmed bytes or invalidate with a confirmed put or deletion. A failed publication leaves the key fenced under a new generation. Start recovery again with a fresh handle. A stale, foreign or wrong-key token cannot publish or release another operation. Never combine a saved old result with a newer handle.

## Limits and lifetime

- At most `max_pending_keys` keys have slots. Each slot holds one validated key up to `Kv::limits().max_key_bytes` and fixed-size coordination data. A write can replace a fill for the same key. Other admissions at capacity reclaim dropped fills by scanning the bounded slots, then return `CacheError::Capacity` if still full. A live fence never expires or gets evicted. Zero slots allows ordinary reads only. Store quotas remain independent and can fail after the source commits.
- Each operation has a fresh allocation identity. Holding a token keeps that identity from being reused. The coordinator retains no history of completed keys. The caller must bound its own retained tokens, payloads and outstanding requests. A service must scope token handles to authenticated callers and separately authorize reconciliation.
- Calls take exclusive access. Write-through holds that access during the synchronous source call. Use write-aside when another key must proceed during external I/O. Serialize individual coordinator calls and release the borrow while contacting the authority.
- Fences and tokens live in one process. Independent coordinators, direct store access or uncoordinated source writers can bypass them. Multi-process writers need external serialization and a shared invalidation or authoritative version protocol. This API provides neither an atomic cross-store commit nor durable recovery. After process loss, discard or revalidate surviving cache data and settle outstanding writes before serving affected keys again.
