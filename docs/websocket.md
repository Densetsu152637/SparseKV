# WebSocket transfers for SparseKV

Use this adapter when a trusted local process needs multiple operations on one
connection or wants to pace a large response. The [service library](../service/Cargo.toml)
requires an injected backend. The [embedded crate](../Cargo.toml) has no
transport dependencies. Neither library starts a server on import.

## Connect

Follow [HTTP startup and shutdown](http.md#start-and-stop). On that listener,
issue an HTTP/1.1 WebSocket upgrade for `GET /v1/stream`. Use the exact numeric
loopback address and port as `Host`. Send one bearer credential and one
`Sec-WebSocket-Protocol: sparsekv.v1` header. Require status 101 and that same
selected subprotocol. Use version 13, a fresh 16-byte WebSocket key encoded
as standard Base64, no body, no transfer or content coding and no extensions.
The client must mask frames.

The common policy rejects any Origin, query string, absolute target, wrong
authority or missing, duplicate or invalid bearer before upgrade. A refusal
returns HTTP 403 and v1 code 3. A missing or unsupported subprotocol returns
HTTP 400 and code 2 after authentication. Other invalid handshake fields
can yield code 1 or a connection close by the HTTP parser. This interface
does not support browsers, public listeners or proxies.

## Transfer one operation

Each binary WebSocket message contains one definite-length CBOR array.
The five fields are `[1, id, kind, sequence, bytes]`. The ID is a nonzero
unsigned 64-bit integer. Kind and sequence are unsigned 8-bit and 32-bit
integers. The last field is a byte string, including when empty. Text,
trailing data, indefinite lengths and unknown kinds or versions fail closed.

| Direction | Kind | Sequence | Bytes |
| --- | --- | --- | --- |
| Client | 0 Data | Next input chunk, starting at 0 | 1 through 16,384 bytes of the v1 request |
| Client | 1 End | Number of accepted input chunks | Empty |
| Client | 2 Cancel | 0 | Empty |
| Client | 3 Next | Next expected response chunk | One byte granting 1 through 8 chunks |
| Server | 4 Chunk | Next output chunk, starting at 0 | 16,384 bytes of a successful v1 response, with more to come |
| Server | 5 Done | Next output chunk | Final 1 through 16,384 bytes, including the entire response for a small result |
| Server | 6 Abort | 0 | One complete v1 failure `[1, id, code, null]` encoded as bytes |

1. Choose a strictly increasing new ID per connection. Keep that same ID in
   the [inner v1 request](http.md#send-one-request). Split its encoded bytes
   into nonempty chunks. Send Data for each, then End. The server checks
   sequence, size, version, operations and matching IDs before dispatch.
   An incomplete upload never reaches the backend.
2. The server executes and encodes the entire operation before sending any
   result. It sends one chunk automatically. A Done frame is terminal,
   including when it is exactly 16 KiB. A Chunk frame always promises more.
3. For a Chunk, send Next with the first sequence still needed and the
   desired window. A credit of 8 permits up to eight contiguous chunks.
   A client that knows the remaining size can pipeline consecutive windows.
   Stop at Done. Never request past the final window.
4. Concatenate the payloads in order and decode one v1 response. Require
   the same ID and success code 0. Discard every buffered byte on Abort,
   missing completion, wrong sequence or disconnect. An Abort replaces
   any partial transfer and has no following Done. Check its sequence
   against zero even after a nonzero number of prior chunks.

For example, the following CBOR diagnostic notation shows a get of the
single-byte key `00` with a 100 ms timeout, followed by a miss. Each line
represents a separate binary message. The first two come from the client.

```text
[1, 9, 0, 0, h'8501091864f682014100']
[1, 9, 1, 1, h'']
[1, 9, 5, 0, h'84010900f6']
```

## Compare the three entry points

Both transports use the [same opcodes and successful payloads](http.md#operations-and-successful-results).
HTTP sends one body per `POST /v1/execute`. WebSocket Data and End carry
that body to the same [dispatcher](../service/src/dispatch.rs). Wire handles
are opaque, caller-scoped leases. A handle alone grants no access.

| Embedded operation | HTTP and WebSocket v1 operation | Observable result |
| --- | --- | --- |
| `Kv::get`, `put`, `delete` | 1, 2, 3 | Binary lookup or miss, stored revision or conflict, deletion outcome |
| `PreparedRead::prepare`, `execute`, `release` | 4, 5, 6 | Caller-owned plan, complete typed rows for a single bound binary key, release |
| Cache lookup, begin, finish or cancel a fill | 10–13 | Snapshot and single-use fill handle, then completion or cancellation |
| Write-aside begin, reject, confirm or retain an unresolved intent | 14–17 | The application contacts the source. A pending key stays fenced |
| Capture pending intent and reconcile a settled result | 18, 19 | Fresh recovery handle followed by cache repair |
| Write-through put and delete | 20, 21 | One source call on admission, then publication of its canonical result |
| Cache invalidation | 22 | Remove the cached copy only |

A miss, empty value and conditional conflict are distinct successful outcomes.
The [error table](http.md#admission-and-errors) maps embedded failures to
stable v1 codes and HTTP statuses. After upgrade use the code inside Abort.
For example, read budget failure is 27, an oversized encoded response is 9,
a fenced key is 20 and a stale handle is 21. No source detail is returned.

Transport IDs correlate replies only. The optional logical mutation ID
inside a request has its own lifetime. Local mode does not deduplicate
writes. Credentials select caller and tenant on both transports. Clients
cannot choose these in an operation. The HTTP format remains v1. Incompatible
changes require a new negotiated version.

## Ordering, limits and timeouts

- Different active IDs may interleave. Preserve consecutive sequence numbers
  within each ID. Never reopen an ID, including after cancellation. Wait for
  a terminal result before sending a dependent operation. Separate connections
  have no common transport order.
- [Server limits](../service/src/limits.rs) apply across both routes. An
  upgraded connection holds its original socket slot until disconnect or
  shutdown. Defaults allow 32 sockets, four blocking workers and eight
  queued requests. A peer may hold up to four active IDs in total. At most
  one is executing and at most two reply slots can be occupied, including
  the slot reserved by the executing call. A new operation that cannot
  obtain a slot receives code 6 before dispatch.
- The sum of incomplete request bodies on one connection cannot exceed
  `request_bytes`. Each complete response must fit `response_bytes`.
  Both default to 256 KiB. A frame and a reassembled WebSocket message each
  have a 16,448-byte ceiling. One upload can use at most
  `max(16, ceil(request_bytes / 4096))` Data messages. Excess input yields
  code 4. A framing failure can close the connection before a reply.
- The positive inner request timeout starts at the first Data message.
  It includes assembly, queueing and execution and cannot exceed the server
  timeout. The separate I/O timeout covers each complete upload and each
  complete response, including time waiting for credits. Chunks do not
  renew either deadline. An inactive connection also expires after one I/O
  timeout. Both defaults are five seconds.
- If an upload is refused before End, the server frees its slot and bytes
  immediately. It ignores pipelined continuation chunks for that ID through
  End or Cancel. After a response timeout, late Next messages likewise
  produce no more output. Other IDs remain usable. The peer remembers only
  the four most recent such IDs for up to one I/O timeout, with no payloads.
  Each allowance covers at most the upload chunk limit or, for Next messages,
  `ceil(response_bytes / 16384)`. Data at sequence zero cannot restart an
  ID. Stop sending as soon as a terminal arrives. Further frames beyond
  these allowances are session errors.
- An invalid upload sequence aborts that upload. Invalid outer framing,
  reusing a running or completed ID, or requesting a skipped reply sequence
  ends the session. A best-effort Abort with ID zero reports a session error.
  No result on another ID should be inferred from this diagnostic.

## Cancellation and retry

Cancel discards one upload, signals cancellation of one dispatcher call or
abandons one retained response. Previously granted chunks can already be
in transit. A terminal that crosses Cancel in flight remains authoritative.
A late Cancel produces no second terminal. Disconnect drops all transport
state. For a valid WebSocket Close the server signals cancellation first,
then flushes the matching Close reply within the I/O timeout. An abrupt
disconnect can preclude that reply. A synchronous worker keeps its
dispatcher permit until it returns.

A cancelled upload or read reports 8. An expired upload, operation before
dispatch or read reports 5. For a state-changing call handed to the dispatcher,
Cancel conservatively reports 7 even if it might still have been waiting.
A late completion after mutation dispatch also reports 7. A missing terminal
can hide a commit. Never retry a write automatically on these outcomes or
on code 23, which indicates a committed source write and failed cache publication.

For [write-aside or write-through](cache.md), preserve the unresolved key
fence. Wait for settlement, capture the pending generation, then obtain
a fresh authoritative result. Follow [reconciliation](http.md#recover-an-uncertain-source-write)
with the same principal and logical mutation ID. Repairing the cache sends
no new source write. For raw keys establish the current state and revision
before deciding on any further mutation. A fresh read may observe a newer view.

## Runnable client and coverage

The [independent client](../service/tests/websocket/client.rs) builds the
handshake, sends chunks, grants credit and checks exact order and termination.
The [contract tests](../service/tests/websocket.rs) use the shared key trace,
both cache modes and bounded prepared reads. The [input tests](../service/tests/websocket/failures.rs)
cover denial, byte limits and malformed input. The [lifecycle tests](../service/tests/websocket/lifecycle.rs)
hold source calls open across cancellation, timeout, disconnect and shutdown.
They also verify that recovery on a fresh connection refuses a missing or
different logical mutation ID and accepts the original one.

The [codec](../service/src/stream.rs), [handshake](../service/src/ws.rs),
[session](../service/src/ws/peer.rs) and client were checked statically at
`590dedf3896cc88ed0efaf486d8369757981bb32` on 2026-12-29.
To check runtime behavior from the repository root with dependencies cached,
run the following commands. Their results for this revision are unverified.

```sh
cargo test --locked --offline
cargo test --manifest-path service/Cargo.toml --locked --offline --test http --test websocket
```
