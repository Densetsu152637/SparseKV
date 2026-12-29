# Private HTTP adapter

Applications can expose an existing SparseKV implementation to trusted local
processes with the [service library](../service/Cargo.toml). The root library
has no service dependencies. Importing either library opens no sockets. The
only storage and authority fixtures live in tests.

## Start and stop

1. Implement `Kv + PreparedRead` for the raw store. Supply another, private
   `Kv` store for the cache and a bounded synchronous `Source`. Never point the
   stores at overlapping data, even through shared references. Only the cache
   coordinator may read or write the cache store.
2. Construct [Local](../service/src/dispatch/local.rs) with `LocalOptions` and
   those stores and source. Set one trusted tenant, a fresh nonzero 64-bit
   instance number, a positive handle lifetime up to one hour and 1 to 65,536
   slots. Never reuse the instance number after restart. Plan slots and pending
   cache keys have separate quotas of that size.
3. Pass that adapter, or your own [Backend](../service/src/dispatch.rs), to
   `Dispatcher::new` with [Limits](../service/src/limits.rs). Keep a clone for
   aggregate counters. A backend receives the authenticated caller, transport
   ID, optional logical mutation ID, checked operation, cancellation flag,
   exclusive monotonic deadline and read budgets. A routing backend must
   enforce tenant, ownership and logical mutation identity itself.
4. Issue each trusted application a distinct bearer token. Construct
   `Credential::new(caller, token)` from 32 randomly generated ASCII letters,
   digits, hyphens or underscores. Keep tokens outside logs, URLs and source
   control. Each credential binds one nonzero 128-bit tenant and principal.
   The local adapter rejects other tenants. Principals of one tenant share
   data and may report authoritative outcomes for their own handles. Give
   this access only to callers trusted to do that.
5. In a Tokio runtime with networking and timers, await
   `Server::bind(address, credentials, dispatcher)`. Use a numeric loopback
   address such as `127.0.0.1:0` and obtain the bound address with
   `Server::local_addr()`. Invalid listeners, empty or duplicate credential
   sets and more than 1,024 credentials fail startup.
6. Await `Server::shutdown()` to close the listener, cancel transport work and
   join outstanding synchronous calls. Dropping the server signals shutdown
   without waiting. Bound the duration of your store and source calls, since
   Rust cannot forcibly terminate a blocking call. Stop other users of the
   dispatcher before shutdown. Once workers drain, the listener runs
   `Backend::shutdown` on a blocking thread, even if other dispatcher handles
   exist. The default hook does nothing. The local adapter attempts release
   once per retained plan, continues after a failure and reports a cleanup
   error from `Server::shutdown`. Dropping an adapter alone never performs
   synchronous release calls. An embedded owner calls the hook explicitly.

Without a listener, await `Dispatcher::shutdown()` on the dispatcher that
prepared the plans. Shutdown closes admission permanently across all clones,
waits for active workers and runs the same cleanup hook off the Tokio reactor.
A listener also closes its dispatcher during shutdown. Keep a dispatcher clone
until cleanup succeeds. If shutdown reports an error, retry
`Dispatcher::shutdown()` on that clone to release only the resources still
held. Once successful, repeated calls return success without more releases.

There is no TLS, browser access, reverse proxy support, public listener or
built-in account management. Keep the service on a trusted host. Rotate
credentials by replacing the listener. On a process crash, discard the cache
and establish the outcomes of earlier source operations before allowing reads.

## Send one request

Open a fresh HTTP/1.1 connection for each `POST /v1/execute`. Send exactly one
`Host` matching the displayed address and port, one `Authorization` header
with `Bearer ` followed by the token, `Content-Type: application/cbor` and an
exact `Content-Length`. Use the path alone. The adapter refuses query strings,
absolute request targets, any `Origin` including `null`, transfer coding and
content encoding. Missing, duplicate or invalid credentials cannot dispatch.
For an authenticated upgrade on the same listener, use the
[WebSocket protocol](websocket.md) with `GET /v1/stream` and `sparsekv.v1`.

The [v1 decoder](../service/src/protocol/decode.rs) accepts one definite-length
CBOR array. Use unsigned integers unless a type specifies otherwise. Byte
strings preserve every byte, including zero. Unknown versions, opcodes,
coordinates, wrong array lengths, indefinite lengths and trailing bytes fail
closed. Incompatible changes need a new version.

```text
request   [1, request_id, timeout_ms, mutation_id_or_null, operation]
response  [1, request_id, code, payload]
```

Use a nonzero unsigned 64-bit request ID for correlation. Zero in an error
response means the service could not establish an ID. The positive timeout
runs from the start of body handling, including download and queue time.
Expiry of a stored value uses the store's own clock. The optional mutation
ID is a nonzero 128-bit integer in a 16-byte big-endian byte string for
state-changing calls. Reads omit it using CBOR null. Local mode accepts
the field without deduplicating. A routing backend can require a separately
issued, operation-bound ID. No field selects a caller, tenant, shard or owner.

For example, `85 01 09 18 64 f6 82 01 41 00` is a get for the single-byte
key `00`, ID 9, with a 100 ms timeout. A miss is `84 01 09 00 f6`.

## Operations and successful results

In these tables `key` and `value` are binary. Keys are nonempty. Empty values
are present data. A handle or revision is a 16-byte big-endian byte string
with two nonzero 64-bit halves. Preserve it unchanged. A lookup returns null
on a miss or `[value, revision, absolute_expiry_ms_or_null]` on a hit.

| Operation | Meaning | Payload with code 0 |
| --- | --- | --- |
| `[1,key]` | Raw get | Lookup |
| `[2,key,value,condition,expiry]` | Raw put | Fresh revision, or null on conflict |
| `[3,key,condition]` | Raw delete | 0 missing, 1 deleted, 2 conflict |
| `[4,script]` | Prepare a UTF-8 read | Plan handle |
| `[5,plan,[[1,key]]]` | Execute with exactly one binary key | Array of rows |
| `[6,plan]` | Release the plan | Null |

Conditions are `[0]` for any, `[1]` for absent or `[2,revision]` for a match.
Expiry is `[0]` for never, `[1,positive_ttl_ms]` for relative or
`[2,absolute_ms]` for absolute. A record disappears at the exact deadline.
A conflict leaves the existing record and its deadline unchanged.

Each row contains cells in projection order. A cell is `[type,value]`. Tags
1 through 7 mean binary, revision, absolute expiry, signed 64-bit integer,
unsigned 64-bit integer, boolean and UTF-8 text. A null keeps its declared tag.
Only a complete successful read yields rows. A miss yields an empty array.
The local adapter checks a bound key against both service limits and the raw
store's key length before execution. Release a plan when finished. A lease
starts at installation after the backend returns. An expired plan cannot
execute. Each new preparation attempts at most one expired release and checks
cancellation before and after that release. The adapter rotates through expired
plans so a failed release cannot starve later ones. A failed slot remains
charged. Other preparations can use spare capacity. A release failure that
prevents admission is reported to the caller. Shutdown retries every retained
slot and reports failures.

| Operation | Meaning | Payload with code 0 |
| --- | --- | --- |
| `[10,key]` | Cache get | Lookup |
| `[11,key]` | Begin fill | `[fill,lookup]` |
| `[12,key,fill,value,expiry]` | Finish fill from a settled read | Null |
| `[13,key,fill]` | Cancel fill | Null |
| `[14,key]` | Begin write-aside | Write handle |
| `[15,key,write]` | Report definite rejection or non-dispatch | Null |
| `[16,key,write,publication]` | Confirm a committed write | Null |
| `[17,key,write]` | Abandon an uncertain write handle, keeping the fence | Null |
| `[18,key]` | Capture a pending generation for repair | Recovery handle |
| `[19,key,recovery,publication]` | Reconcile a settled outcome | Null |
| `[20,key,value]` | Put through the source once and cache its canonical reply | Null |
| `[21,key]` | Delete through the source once | Null |
| `[22,key]` | Invalidate the cache copy only | Null |

A publication is `[0]` for a committed put requiring invalidation, `[1]` for
confirmed absence or `[2,value,expiry]` to refresh with canonical bytes.

## Recover an uncertain source write

Acquire a write-aside handle before calling the external source. Confirm a
known commit with operation 16. Use 15 only when nothing can commit later.
After a lost acknowledgement report uncertainty with 17 if the handle is
available. Never repeat the original source write to repair the cache.

1. From the same principal, capture the pending generation with 18. If the
   original write or invalidation supplied a mutation ID, include that same
   ID on 18. A live write handle or active source call takes precedence
   and returns code 20 (fenced), even for a mismatched ID. Report uncertainty
   with 17 or wait for the write lease to expire. Wait for an active source
   call to finish. Once the generation can be recovered, a mismatched or
   missing required ID returns code 21 (stale). An untagged request can only
   capture an untagged unresolved generation or renew its recovery handle.
   Other keys remain available.
2. Establish that no earlier write can still commit. Read the settled source
   result after capturing the generation. A new recovery handle supersedes
   the previous recovery handle. Never use a result collected for an older
   recovery. For overlapping work, issue unique mutation IDs so a delayed
   recovery can be distinguished from a request for a later unresolved write.
3. Submit 19 with the fresh handle and authoritative publication. A stale
   completion cannot overwrite the repair. On a failed repair, obtain a new
   handle and a new settled result.

Fill, write and recovery handles are single use and bound to the caller and
key. Their lease clocks start after successful admission. A new fill
supersedes the earlier fill. Lease expiry reclaims abandoned
fills and retires write or recovery handles. It never clears an unresolved
write fence. A fenced key consumes a pending slot until repaired. The source
runs outside the cache mutex. Another through-write can receive busy while
the source is occupied.

## Admission and errors

Defaults allow 32 connections, four blocking workers, eight queued requests
and 256 KiB per request and response. The default key limit is 4 KiB and
the value limit is 240 KiB. Read budgets separately bound script, plan,
binding, visits, rows, result and working memory. Header count is capped at
32 with a 16 KiB HTTP buffer. The default request and I/O timers are each
five seconds. HTTP exchanges are bounded by the request ceiling plus twice the
I/O ceiling, including the reply. Excess sockets close without a reply.
A body that exceeds the limit is refused before dispatch. A failed or
oversized result emits no partial data.

The dispatcher retains admission permits until blocking work returns, even
after disconnect. Dropping a request signals cancellation. Work still waiting
for admission cannot subsequently mutate. If cancellation occurs during
cache admission, the adapter cancels the unused fill or releases the
unused write fence before installing a handle or calling the source. The worker samples completion time independently of the Tokio timer.
A late read returns expired. A late dispatched mutation returns unknown.
A disconnect or incomplete response can also hide a commit.
Do not replay a write on either outcome. There are no automatic retries or
ordering guarantees across connections.

All application errors have a null payload. The [code definitions](../service/src/protocol/fault.rs)
are stable and exclude credentials, source detail, scripts and application
data. HTTP framing errors may close the socket before a CBOR reply is possible.

| HTTP | Codes |
| --- | --- |
| 200 | 0 success, including conflicts |
| 400 | 1 malformed, 2 unsupported version |
| 403 | 3 denied |
| 408 | 5 expired before dispatch or during read, 8 cancelled |
| 409 | 20 fenced, 21 stale or foreign handle |
| 413 | 4 request or coordinate too large |
| 422 | 11 empty key, 12 key too large, 13 value too large, 14 zero TTL, 15 deadline overflow, 16 elapsed deadline, 17 entries, 18 live bytes, 19 revision exhausted, 22 source rejected, 24 unsupported read, 25 invalid binding, 26 catalog failure, 27 read limit |
| 429 | 6 busy |
| 500 | 9 response limit |
| 503 | 7 outcome unknown, 10 unavailable, 23 committed but uncached |

`Dispatcher::metrics()` exposes aggregate refusals, submissions, dispatches,
completions, failures, cancellations, uncertain effects, excess sockets and
encoded response bytes. Completion counts backend outcomes before transport
encoding. An encoded reply does not prove receipt.

## Verification

The [independent TCP client](../service/tests/http.rs) uses OS-assigned
loopback ports and replays the [public key trace](../tests/common/trace.rs).
It also exercises the shared read and cache contracts, admission, recovery,
timeouts and shutdown. The [gated regressions](../service/tests/http/regressions.rs)
control slow admission, delayed polling and cleanup failures. The service
test invocation from the repository root is shown below. Its runtime
result remains unverified in this change.

```sh
cargo test --manifest-path service/Cargo.toml --locked --offline --test http
```
