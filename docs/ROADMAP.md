# V2 roadmap

This plan concerns the independent module in `v2/`. Its current API inventory is
[API.md](API.md), and protocol implementation notes are in
[V2_PROTOCOL.md](V2_PROTOCOL.md). V1 contracts are documented in [V1.md](V1.md),
[PROTOCOL.md](PROTOCOL.md) and [ARCHITECTURE.md](ARCHITECTURE.md).

## Repository layout

The root module is `github.com/sshaplygin/go-socket.io`; the v2 module is
`github.com/sshaplygin/go-socket.io/v2`. Neither imports or requires the other.
There is no `go.work`. Shared CI and development documentation live at the root.
Release and tag policy is in [CONTRIBUTING.md](../CONTRIBUTING.md#releases).

Paths and make targets below are relative to `v2/`, except shared files in `docs/`,
`.github/`, `CLAUDE.md` and `CONTRIBUTING.md`, explicit `root:` paths and paths
already starting with `v2/`. `CHANGELOG.md` below means `v2/CHANGELOG.md`.
The v2 module uses tags `v2.X.Y`; a nested module uses `v2/<dir>/vN.X.Y`.

## Execution and parallel work

V2 runtime work proceeds after its API contract checks pass and the owner
resumes development. Prerequisites require working integration and passing tests.
Parallel work uses separate write ownership; shared API changes update the
owning contract and consumer fixtures together.

| Wave | Prerequisites | Independent work / write ownership | Join gate |
| --- | --- | --- | --- |
| 2A | API design | Generic API and lifecycle contract with compile fixtures | G2: `make g2` |
| 2B | G2 and owner authorization to continue v2 | 2.1 Engine.IO (`engineio/`); 2.2 memory adapter (root `adapter.go`, against the frozen `LocalSockets`, no edit of `namespace.go`); 2.3P Socket.IO codec (`parser/`) | all three integrate against frozen contracts |
| 2C-S | 2B | 2.3S server/namespace runtime (root socket files, including the body of `Namespace.LocalSockets` and the server declarations of 2.3 *v1 continuity*), with the server part of 2.5T; stages S0E to S5 below | the server part of the *v1 continuity* acceptance, the 2.0 lifecycle tests with `TestNamespaceReadiness`, the Node tests of SN and the official Socket.IO suite pass; dispatch baseline recorded |
| 2D | S0E for 2D-E; S2, S3, S4 and 2D-E for 2D-R | one owner per part propagates instance loggers: 2D-E `engineio/`, 2D-R the root | logger precedence/isolation tests pass; the OTel wrapper part of the logger gate is in 2.4O-B |
| 2E | 2D | 2.4E Engine.IO hook fire points (after 2D-E); 2.4S Socket.IO hook fire points (after 2D-R and 2.4E); 2.4O OTel bridge (`contrib/otel`) against frozen hook fixtures | all hook, span, metric and overhead checks pass |
| 2C-C | S2 and S4 of 2C-S; scheduled after 5L-B | 2.3C client (`client/`, with the names and reconnection of 2.3 *v1 continuity*) | typed Go/Node tests in both directions and the client part of the *v1 continuity* acceptance pass; the client cases of 2.4 (2.4, *Tests without a Go client*) pass |
| 2C-F | 5L-B for F1 to F3; F2 and 2C-C for F4 | 2.3F: rooms of an ended socket, volatile messages, dynamic namespaces (root, `contrib/otel`); several namespaces on one client connection (`client/`) | 2.3F acceptance |
| 2F | 2E, 2C-C, 2C-F | the client part of 2.5T (framework tests); 2.5D migration/examples/docs; 2.5M T3 (`cmd/socketio-migrate`) | M3 acceptance; publication verification at tag time |
| 3A | M3 | freeze chat event schema; then server, browser/CLI and load client in separate directories | M4 single-server acceptance |
| 5L-A | 2B | freeze single-server admin observation, snapshot/watermark types, command capability and command-result contracts, session-store interface and advertised features; pin the UI release and instrumentation fixtures | 5L contract gate |
| 5L-B | 5L-A and 2E; B3 needs only 5L-A, 2D and 2.4O-A | core observers/snapshots; admin wire/auth module; memory-adapter command capability; browser tests against the pinned UI | M3A acceptance |
| 2M | M3, M3A | 2.3M MessagePack parser: `parser/` (new files and `testdata/msgpack`); `internal/mpack`; in `adapter/codec` only the move of `mpread.go` and `mpwrite.go` with their callers `broadcast.go` and `response.go` (the first 2M PR; overlaps 4A and 5C-A, see 2.3M *Delivery*); the two `internal/mpack` rules in `graph_test.go`; the root `Options.Parser` field with its reader/writer selection; `WithParser` in `client/`; the binary-frame case of the 2.4S redactor; the `-parser` flag of `_examples/admin`; the server-address setting of the 5L browser tests; the extension of the CI job `conformance-v2` (that job only) with its classifier entry; no other wave waits for it | 2.3M DoD and Acceptance |
| 4A | M4 | freeze codec fixtures and adaptertest cases; then Redis and NATS modules independently | each passes shared conformance suite |
| 4B | 4A | cluster chat profile; mixed Go/Node Redis tests in separate test directories | M5 cluster acceptance |
| 5C-A | M5, M3A | freeze the 5C additions to the 5L contracts: the node snapshot/watermark adapter interface, the broker encoding of remote commands and the shared-store implementation contract; 5L-A signatures do not change | 5C contract gate |
| 5C-B | 5C-A | Redis/NATS capability implementations; cluster statistics and updates; mixed Go/Node fallback; cluster browser tests | integrate and run M6 acceptance |
| 2R | M5 | 2.3R connection state recovery: R1 the Go client (`client/`); R2 the server (new root `recovery.go`, the CONNECT task, the end of a socket, the send paths, the memory adapter in `adapter.go`) and `contrib/otel`; R3 the Node cases of `internal/conformance/` and the `-recovery` flag of `_examples/chat`. R2 overlaps 5C-A and 5C-B in `adapter.go` and `observer.go`, where the later PR rebases; no other wave waits for it | 2.3R DoD and Acceptance |
| 2J | `BenchmarkAckEcho` on `master`; D1 for J2, D2 for J3 and J4 | 2.3J JSON passes and copies of an event: J1 the scanner of `parser/`; J2 the parser border (`parser/`, a new package under `internal/`, the root `codec.go`, `dispatch.go`, `outbound.go` and `session.go`, `client/session.go`); J3 `_experiments/json` and the CI job; J4 `parser/json.go`; J5 `engineio/transport/websocket`. J1, J2 and J4 overlap 2M and 2R in `parser/` and the send paths, where the later PR rebases | 2.3J acceptance |
| 6A | M6 | benchmark owner freezes versions, workload matrix, resource budgets and result schema | comparison contract and correctness checks pass |
| 6B | 6A | our-v2, existing-Go and official-Node runners in separate directories; shared load generator owned by integrator | runners produce equivalent traffic/results |
| 6C | 6B | measurements sequentially on reserved hosts; analysis/report follows complete raw results | M7 reproducibility and report acceptance |
| 7A | M7 and owner authorization | 7.0 spikes (`_experiments/`) and contract text | owner confirms the Stage 7 contract |
| 7B | 7A | 7.1 core seams (`engineio/server.go`, `engineio/transport/manager.go`, `engineio/hooks.go`) | seam tests pass; existing Engine.IO suite unchanged |
| 7C | 7B | 7.2 WebSocket over HTTP/2 (`engineio/transport/websocket`); 7.3 WebTransport (`contrib/webtransport`, own module and CI job) | M8 acceptance for 7.2; M9 acceptance for 7.3 |
| 7D | 7C | 7.4 benchmark scenarios; 7.5 Go client after owner authorization | report revision; client acceptance |
| 7E | 7D (7.5) and owner authorization | 7.6 raw HTTP/2 stream | M10 acceptance |

Each join builds/tests the whole v2 module and affected child modules. Mocks
support isolated development; integration and release gates exercise real peers.
The working single server comes first: 2C-S, 2D, 2E and 5L, then the Go client (2C-C)
with the v1 features of 2C-F, and the migration tool and documentation (2F). 5L needs no Go
client, so M3A can be accepted before M3. No tag precedes M3: its content and release conditions are those of
[Milestones](#milestones), the client, the features of 2.3F and the tool included.
2.5M writes its own module `cmd/socketio-migrate`, its CI job (the workflow job, its
change-classifier entry and its place in `ci-ok`) and the `CLAUDE.md` layout row of the
module, and joins no earlier gate: its T1 may start during 2B, 2C-S or 2C-C, each of its goldens
using only declarations already on `master`, T2 starts once the 2.3S, 2.3C and 2.3F declarations it targets are on `master`,
and T3 belongs to 2F (2.5M).

### Stages to the single server with Admin UI

One stage is one PR. The base of 2.3S, 2.4E, 2.4S and 2.4O is the proof of concept
`poc/v2-traces` at `2d099ed7`; each stage takes the POC files named here, corrects them
to this contract and never merges the branch. The hook calls of the POC stay out of 2.3S
(2.4 takes them), and so does a file the stage does not name. Budgets are added Go lines,
non-test/test; JavaScript and documentation are extra. A stage reports its real count.

The longest path is A, S0E, S1a, SC, S1b, S2, S5, 2.4S, B1, B4, B5. The Engine.IO stages
2D-E and 2.4E run beside S1a to S5, SN beside S1b, S2, S3 and S4 beside each other, 2D-R beside
S5, 2.4O-A beside the root stages, and B3 beside 2.4S, B1 and B2.

Stages that do not depend on each other own different files and run at the same time. A is
the batched polling write of 2.1 (`engineio.BatchWriter`). All stages append to
`docs/API.md`, `v2/CHANGELOG.md`, `docs/V2_PROTOCOL.md`, `CLAUDE.md` (commands, layout and
ownership rows), `v2/README.md` and `internal/fixtures/positive/`, change the tests in
`skeleton_test.go` that their code makes false,
and add their own CI job, classifier entry and make target; the later PR rebases. S2 and
S3 add fields to `Socket` and change nothing else in `socket.go`, which S4 owns. S2 owns
`connect.go`: SC writes the recorded end of a task so that it can also close the session, and
S4 only calls it.

DoD of every stage, on top of its own command, from `v2/`:

```sh
go test -race -count=1 ./...
go test -race -count=20 -cpu 1,4 -run '<new concurrency tests>' <packages>
make graph freeze fixtures
make lint
make conformance-deps conformance
(cd .. && go test ./.github/changes)
```

Each new declaration has its API.md row, a positive compile fixture and godoc. Each new
concurrency test fails when its fix is removed. A command with `-run` counts only when
every name listed in it reports a pass and none is skipped. From S1a on, the root test
package fails when a library goroutine remains after cleanup, as
`engineio/upgrade_guard_test.go` does.

**2.3S, server runtime.**

| Stage | After | Content | Owned files | POC source | Budget |
| --- | --- | --- | --- | --- | --- |
| S0E | A | `engineio.Lifecycle` (2.0): session context, close reasons, the handshake request, whose type is declared in `engineio/session` with an alias in `engineio`; the websocket transport of the list that `engineio.Options` builds for an empty `Transports` reads with a 4 KiB buffer (2.1), while `websocket.Default` and a zero `ReadBufferSize` of an application's own transport stay unbuffered; the close reason of a websocket connection that its peer ends (2.3 *End of a websocket connection*) | `engineio/conn.go`, `engineio/server.go`, `engineio/options.go`, new `engineio/session/lifecycle.go`, `engineio/session/session.go`, new `engineio/internal/handshake.go`, `engineio/client/client.go`, `engineio/transport/polling/connect.go`, in `engineio/transport/websocket/` only the state that tells the end of a connection by its peer from a protocol violation, `engineio/session_log_test.go`, a benchmark in `engineio/`, three tests of rules of 2.1 in `engineio/session_log_test.go`, `engineio/payload/` and `engineio/transport/polling/` | the context, `CloseReason` and `CloseWithReason` of `engineio/session/observer.go`; from `observe.go` only the `SetLifetime` call, as an internal hook | 219/887 |
| S0N | none | `NewServer`, `Server.Namespace` with *Names*, *Creation* and *Shutdown* of 2.2; the nil or zero `Server` (2.0); adapter ownership; the 1024 default; the godoc of nil `Adapter` and the lock rule of `Adapter` and `LocalSockets` (2.2) | `server.go`, `namespace.go`, `options.go`, `adapter.go`, `adapter_memory_test.go`, new `readiness_test.go`, `skeleton_test.go` | `server.go`: `creation`, `Namespace`, `create`, `begin`, `finish`, `wait` | 374/1110 |
| S1a | S0E, S0N | sessions: accept loop, reader and writer, outbound queue with its budgets and the limit of one polling response, inbound limits, `ServeHTTP`; CONNECT of a registered namespace without callbacks, refusal of an unknown one, the free and connected rows of 2.3 *Packets by state*; `Context`, `Connected`, `SendPacket`, `Disconnect`, the one function that ends a socket; basic `Shutdown`/`Close` with the drop of a CONNECT that arrives later; root goroutine check; the status text of `v2/README.md` and the comments of `errors.go`. It keeps the handshake request and the creation time for S3 | `server.go`, `namespace.go`, `socket.go`, `errors.go`, `options.go` (godoc), new `session.go`, `outbound.go`, `main_test.go`, `runtime_test.go`, `session_test.go`, `skeleton_test.go`, `adapter_memory_test.go`, `readiness_test.go` | `session.go`, `outbound.go`, the matching parts of `server.go` (with `lookup`), `socket.go`, `namespace.go`; from `runtime_test.go` and `polling_test.go` the peers and the disconnect, overflow and polling tests | 1090/1897 |
| SC | S1a | the CONNECT task (2.3 *CONNECT tasks*, *Choices of the runtime*): `Use`, `Auth`, `OnConnect`, `OnDisconnect` on the worker and in the task, slots, waiting and its bound, the pending row of *Packets by state*, reservation, `ConnectTimeout`, `Disconnect` in a task, packets held behind the CONNECT ack, ends without an answer; the middleware and callbacks that a factory registers on the namespace it receives (2.2 *Registration in the factory*). It keeps the auth payload for S3 | new `connect.go`, `dispatch.go` (the worker), `connect_test.go`; `session.go`, `outbound.go`, `namespace.go`, `socket.go`, `server.go`, `options.go` and `adapter.go` (godoc), `session_test.go`, `skeleton_test.go`, `internal/fixtures/positive/usage.go` | `socket.go`: `connect`, `enter`, `open`; `session.go`: `connect`, `release`; `namespace.go`: `admit`, `Use`, `Auth`, the callbacks; `TestConnect` | 865/2549 |
| SN | SC | Node harness: `socket.io-client` 4 against a Go server, in the `conformance-v2` job; each later stage adds a file of cases | `internal/conformance/`, `Makefile`, `.github/workflows/ci.yaml`, `.github/changes/` | none | 0/909 |
| S1b | SC; merges after SN | descriptors and codecs, handler queue that grows on demand, the bound on ended sockets whose worker still runs, `OnRaw`, acks, `EmitWithAck`, `Join`, `Leave` and the one function for room changes, broadcast encoded once, `LocalSockets`, held broadcasts and acks; handlers and `OnRaw` that a factory registers on the namespace it receives (2.2 *Registration in the factory*) | new `codec.go`, `local.go` (`LocalSockets`, broadcast); `dispatch.go`, `event.go`, `socket.go`, `session.go`, `namespace.go`, `connect.go`, `adapter.go`, `options.go`, `errors.go`, `server.go`, `packet_handlers.go` (godoc), new `bench_test.go`, `dispatch_test.go`, `ack_test.go`, `broadcast_test.go`; `skeleton_test.go`, `session_test.go`, `adapter_memory_test.go` | `codec.go`, `dispatch.go`, `event.go`, the matching parts of `socket.go` and `namespace.go` | 1074/2895 |
| S2 | S1b | `OnError` with its table except the row on `Data` of a socket, the log levels, `PlainAck`, `AckError`, `ConnectError` with `data` | `dispatch.go`, `codec.go`, `event.go`, `connect.go`, `errors.go`, `namespace.go`, `parser/json.go` (the decode error is wrapped), `server.go`, `options.go`, `logger/logger.go` (godoc), new `errors_test.go`, `ack_test.go`, `dispatch_test.go`, new `internal/conformance/events_test.go` and `errors_test.go`, the server and the README of its fixture | none | 504/1709 |
| S3 | S1b | `Handshake`, `RemoteHeader`, `RemoteAddr`, `LocalAddr`, `URL`, `SetData`, `Data` with its row of the `OnError` table, `Rooms`, `LeaveAll`, `Socket.To`, `RoomLen`, `Sockets`, full `Snapshot` | new `handshake.go`, `data.go`, `rooms.go`, `handshake_test.go`, `data_test.go`, `rooms_test.go`; `local.go`, `adapter.go` and `namespace.go` (godoc), `broadcast_test.go` | `Snapshot` only as a placeholder to replace | 328/873 |
| S4 | S1b | `Socket.Close` and the drain (2.0), final `Shutdown`/`Close`, `Server.Count`, R3, R7 and R9 of `TestNamespaceReadiness`; `engineio.Lifecycle.SetCloseReason` (2.0) | `session.go`, `outbound.go`, `server.go`, `socket.go`, `readiness_test.go`, new `end_test.go` and `wire_test.go`; `engineio/conn.go`, `engineio/session/lifecycle.go` and `engineio/lifecycle_test.go` (`SetCloseReason` only); new `internal/conformance/end_test.go` | none | 240/923 |
| S5 | S2, S3, S4, SN | official `socket.io-protocol` v5 suite; the Node script of 2.5, reconnection after a `Shutdown` restart included; the Go/Node handshake comparison; `BenchmarkEventDispatch/no-hooks` and the baseline; the namespace without a comma that the suite sends | `internal/conformance/`, `bench_test.go`, `.github/workflows/ci.yaml`, `Makefile` (comment); `parser/codec.go`, `parser/codec_test.go` and `parser/testdata/oracle/` (the comma only) | `BenchmarkPollingDrain` | 6/458 |

SN and S5 are the server part of 2.5T.

| Stage | Command of the DoD | Accepted when |
| --- | --- | --- |
| S0E | `go test -race -run '^(TestLifetimeContext\|TestCloseReason\|TestPeerClose\|TestSessionCloseRecord\|TestHandshakeRequest\|TestPeerClosed\|TestDefaultReadBuffer\|TestSessionDeadlineClassification)$' ./engineio/...` and `go test -run '^$' -bench '^BenchmarkWebsocketRead$' -benchmem -count 10 ./engineio/` | the context carries a value of the request, has no deadline and outlives the request on both transports and across an upgrade; the first close cause wins; the handshake request is that of the first request after an upgrade that completed before `Accept`, a header and a query key of the first request only included; the accepted connection satisfies `engineio.Lifecycle` at compile time; `websocket.Default` still has a zero `ReadBufferSize` after a server was built from empty `Transports`; the benchmark compares the default list with a zero `ReadBufferSize` in time per message and bytes per idle session; `TestPeerClose`, on a session opened on websocket and after an upgrade, covers *End of a websocket connection* of `docs/V2_PROTOCOL.md`: a close frame, FIN without a close frame and a reset while the server waits for a frame, and a FIN while the server writes and the peer reads, give `transport close`; a frame without a mask, a message above `MaxPayload`, an Engine.IO `PING`, a message that is not an Engine.IO packet, a failed write and an expired `WriteTimeout` give `transport error`; a missing `PONG` gives `ping timeout`; a websocket ping frame is answered and the session goes on; `TestPeerClosed` covers a close frame whose answer fails, which is an end by the peer, a failed pong, which is not, and that the end is recorded before the connection is closed; `TestSessionDeadlineClassification` covers a read that fails after the read deadline, also when the peer is gone: `ping timeout`; `TestDefaultReadBuffer` covers the read buffers; the cases *peer close* and *peer close after upgrade* of `TestSessionCloseRecord` expect `transport close`; `docs/V2_PROTOCOL.md` has the rule |
| S0N | `go test -race -run '^(TestNamespaceReadiness\|TestBoundedDefaults\|TestMemoryAdapterLockOrder)$' .` | R1, R2, R4, R5, R6 and R8 pass complete; `""`, `/`, `a` and `/a` name two namespaces; a nil and a zero `Server` answer as 2.0 says; the zero `OutboundQueueGroups` is 1024; a caller whose `ctx` ended together with the shutdown gets an error matching both; the memory adapter holds no lock during a `LocalSockets` call, and its methods return after `Close` without a panic |
| S1a | `go test -race -run '^(TestSession\|TestSessionContext\|TestDisconnect\|TestPacketWithoutSocket\|TestOutboundLimits\|TestPollingBatch\|TestInboundLimits\|TestStalledPeer\|TestServerEnd)$' .` | on both transports: a CONNECT answered by a namespace with no callbacks; a first packet that is no CONNECT closes the session; later, an EVENT or ACK for a free namespace is dropped and a DISCONNECT for one closes the session; a second CONNECT for a connected namespace closes the session; an overflow is reported once by 16 concurrent senders; `Disconnect` on a full queue delivers every accepted message and then the DISCONNECT; a CONNECT sent on reading a DISCONNECT is accepted, and with a pause injected into `Disconnect` no packet of the next socket precedes the DISCONNECT; a default Go polling client reads a queue of 1.2 MiB, and a single larger group goes alone; each inbound limit ends the session with `parse error`; the heap of a session whose peer stopped reading stays within its budgets; a CONNECT that arrives after `Shutdown` began gets no answer; each reason of the table that this stage produces is asserted |
| SC | `go test -race -run '^(TestConnect\|TestConnectTask\|TestConnectQueue\|TestConnectReplaced\|TestConnectBudget\|TestConnectNoAnswer\|TestConnectPending\|TestConnectWaitTimeout\|TestDisconnectInConnect\|TestHeldPackets\|TestOnDisconnect\|TestHeartbeatWhileBlocked\|TestFactoryMiddleware\|TestConnectPanic)$' .` | on both transports: middleware and `OnConnect` accept and reject; packets sent with `SendPacket` during `OnConnect` arrive after the CONNECT ack in order, or not at all after a rejection; groups or bytes filled in `OnConnect` do not close the session; the held bytes of four tasks stay within one `OutboundQueueBytes`; a failed reservation runs no middleware and closes the session; a rejection of 10 KiB of `<` or of 3-byte runes is cut to valid UTF-8 within the reservation; of 70 CONNECTs with 4 blocked, 64 wait and run in order, 2 are refused, and too much waiting `auth` is refused; four blocked middlewares hold their slots after the deadline while heartbeat goes on; a second CONNECT replaces a waiting and a running one, and only the newest `auth` connects; a second CONNECT that a bound refuses still ends the first, whose `OnConnect` then opens no socket, and one whose `auth` fits only without that of the task it ends is accepted; a CONNECT after the deadline of a task whose callback still runs is answered while it runs; a DISCONNECT ends a waiting and a running task without an answer, and an EVENT and an ACK for a pending namespace are dropped; a replacement and a waiting CONNECT behind callbacks that never return close the session `ConnectTimeout` after their arrival with `handler queue full`; an `OnConnect` that stores its socket and returns nil after a lost session, after a replacement, after `Shutdown` began and after its deadline is followed by exactly one `OnDisconnect` with the reason of that end, at the deadline after `OnError`, and one that returns an error by none; each case of `Disconnect` in a task gives the packets of its row; a task ended by `Shutdown` or a lost session sends nothing, and `Shutdown` waits for its callbacks; a CONNECT sent on reading a CONNECT_ERROR is accepted; a late `OnDisconnect` is not called; a middleware and an `OnConnect` that a factory registered on the namespace it received run for the first CONNECT, and after a factory error the next creation starts without them; a CONNECT that gets its slot while the reader handles a CONNECT or a DISCONNECT for its namespace is replaced or ended like any pending one, and no session has two sockets of a namespace; a panic of a middleware or of the adapter in a task ends the process |
| SN | `make conformance` | on polling, on websocket and with the upgrade, each case asserts the event sequence and the reason on both sides: connect, auth, a rejection after which the client makes no further attempt, 8 namespaces on one manager with a 30 ms middleware all connect, `disconnect()` and `connect()` in a row during a pending CONNECT end connected, `Disconnect` in `OnConnect` gives `connect` then `io server disconnect`, `Disconnect` in a middleware gives `connect_error`, `disconnect()` gives `client namespace disconnect`, `manager.socket("/b")` followed by `connect()` ends connected on every namespace of the manager, with a middleware and without one, an outbound overflow gives a reconnection after `transport close` on websocket and after `transport close` or `transport error` on polling; `conformance-v2` selects on a change of the root package and is part of `ci-ok` |
| S1b | `go test -race -run '^(TestEventsAndAcks\|TestEmitWithAck\|TestAckLimits\|TestOrdering\|TestHandlerQueue\|TestEndedWorkers\|TestHandlerContext\|TestHandlerExit\|TestHandlerPanic\|TestRoomsAndBroadcast\|TestBroadcastEncodesOnce\|TestEventsOnEndpoint\|TestJoinInMiddleware\|TestHeldBroadcasts\|TestFactoryHandlers)$' .`, `make conformance` and `go test -run '^$' -bench '^(BenchmarkBroadcast\|BenchmarkIdleSocket)$' -benchmem -count 10 .` | the four rows of the descriptor table pass in both Go/Node directions, binary acks included; timeout of A, new request B and late ack A leave B pending; IDs continue across namespace reconnects and across sessions, so a late ack A over the next session of the client leaves B pending too; `ErrAckIDExhausted` is reached from a preset counter of the namespace; heartbeat goes on while a handler blocks; events queued behind a blocked handler never start after `Disconnect` returned; a full handler queue closes the session with its reason, every namespace of it, and the Node client reconnects; the session of a client that repeats CONNECT, one event and DISCONNECT against handlers that block closes with `handler queue full` when its 65th such socket ends; a room joined in a middleware is applied after it passed and forgotten on a rejection; a broadcast and a `Deliver` to a room joined in `OnConnect` arrive after the CONNECT ack or, after a rejection, not at all, and a pending `RequestAck` then ends with `ErrSocketClosed`; a concurrent `Join` and broadcast do not deadlock; `Args2`, `struct{}`, nested and top-level `Binary` round-trip; a payload mutated after `Emit` does not change the message; the allocations for encoding a broadcast do not grow with the recipients; an idle socket allocates no handler queue; a handler and an `OnRaw` that a factory registered on the namespace it received get the first event of the first socket |
| S2 | `go test -race -run '^(TestOnError\|TestPlainAck\|TestAckError\|TestConnectError)$' .` and `make conformance` | every row of the `OnError` table except *`Data` that cannot be encoded* passes with and without an ACK ID, with its record and level; an `OnConnect` that returns its context's error after `Shutdown` does not reach `OnError`, any other error does; the *Plain acknowledgements* and `AckError` cases pass against Node, `emitWithAck()` and `timeout()` with success and failure in both conventions included; Node reads `err.data` of a `ConnectError`, and data that is too large is left out with a record |
| S3 | `go test -race -run '^(TestHandshake\|TestSnapshot\|TestData\|TestRooms)$' .` | the accessor, `Data` and count sentences of the acceptance of 2.3 pass; the handshake and its snapshot are equal before and after an upgrade; `query` has the last value of a repeated key; `FetchSockets` returns `Data` through the memory adapter; while a `MarshalJSON` blocks inside `RoomLen`, an event of that socket runs and the heartbeat goes on, and a `MarshalJSON` that calls `Rooms` and `Emit` of its socket returns while an event arrives |
| S4 | `go test -race -count=1 -json -run '^TestNamespaceReadiness$' .` and `go test -race -run '^(TestShutdown\|TestServerClose\|TestSocketClose\|TestServerCount)$' .` | R1 to R9 report a pass and no skip; `Socket.Close` drains 100 queued messages to a slow poller and discards them after the ping timeout; during that drain a new CONNECT, a running and a waiting task get no answer, an `OnConnect` that then returns nil is followed by `OnDisconnect` with `server namespace disconnect`, a DISCONNECT for a free namespace does not cut the drain short, an emit returns `ErrSocketClosed` and the session still closes; `Close` in a CONNECT task gives the packets of its row; a library close discards; `Shutdown` returns at its deadline while `Adapter.Close` blocks, and `Close` waits for it; after `Server.Close` returned, also with a concurrent `Disconnect`, every socket context is done and the adapter was closed after its last `DelAll`; `Shutdown` waits for `OnDisconnect` and `Close` does not; a client that leaves during a drain does not change its close reason, and 66 sockets whose `OnDisconnect` blocks do not cut a drain short; against Node, `Socket.Close` gives the events of `disconnect(true)`, and the client connects to the server that is started again after `Shutdown` |
| S5 | `make conformance` and `go test -run '^$' -bench '^BenchmarkEventDispatch$' -benchmem -count 10 .` | the pinned suite reports its exact number of passes and no failure or skip (its case without a handshake passes through the ping timeout and does not prove a connect timeout); the Node client reconnects to the restarted server without application code; the handshakes compare as 2.3 says, with the engine.io version pinned; the baseline of `BenchmarkEventDispatch/no-hooks` is in `CHANGELOG.md` with host, versions, command and load |

**2D and 2.4, observability.**

| Stage | After | Content | Owned files | POC source | Budget |
| --- | --- | --- | --- | --- | --- |
| 2D-E | S0E | instance loggers in Engine.IO: server, sessions, transports, packet codec, `client.Dialer` | `engineio/`, `logger/logger.go` (godoc, the bound of values) | none | 543/1816 |
| 2D-R | S2, S3, S4, 2D-E | root precedence, `Namespace.Logger`, the logger gate of 2.4 on two servers and two Engine.IO clients, without its OTel wrapper part | `server.go` and `namespace.go` (logger only), godoc of `options.go` and `logger/logger.go`, new `logger_instance_test.go` | the precedence of `NewServer` | 26/496 |
| 2.4E | 2D-E | the 11 Engine.IO hooks, `ChainHooks`, `LoggingHooks`, the redactor type, which gets the session and the direction of each packet and can leave a preview empty, `PacketInfo.Preview` and `Bytes` | `engineio/`, new `engineio/observe.go`, new `docs/OBSERVABILITY.md` (Engine.IO part) | `engineio/observe.go`, `observe_test.go`, the `Observer` of `session/observer.go`, the upgrade errors of `session.go` | 1795/4107 |
| 2.4S | 2D-R, S5, 2.4E | the 16 Socket.IO hooks, `ChainHooks`, `LoggingHooks`, the Socket.IO redactor, `Options.PreviewExclude`, disconnect-reason constants, removal of the inline boundary records, the hooks and the record of a handshake refused with 503 after `Shutdown` began | `options.go`, new `hooks.go` and `preview.go`, the fire points in every root file, `bench_test.go`, new `hooks_test.go`, `hooks_live_test.go`, `observer_test.go` and `preview_test.go`, `docs/OBSERVABILITY.md`; in `engineio/` only the refusal of a handshake by a closed server | the hook calls of `session.go`, `socket.go`, `dispatch.go`, `namespace.go` and `Hooks.withDefaults` | 1099/1884 |
| 2.4O-A | 2.4E | module, CI job and classifier entry, traces, metrics, `NewSlogHandler`; tests call the hooks directly | `contrib/otel/`, `Makefile`, `.github/`, the OpenTelemetry section of `docs/OBSERVABILITY.md` | `contrib/otel/`, `make contrib`, the `contrib-v2` job and its classifier entry | 858/993 |
| 2.4O-B | 2.4S, 2.4O-A | the bridge on a live server, the OTel wrapper part of the logger gate, overhead benchmarks, `_examples/observability` with collector and `/metrics` | `_examples/observability/`, `contrib/otel/` (tests; in `traces.go` the status of a refused handshake), `docs/OBSERVABILITY.md`, `Makefile` and `.github/` (the `examples` target, its job and classifier entry), `data.go` (the context of one record) | `_examples/observability/` | 220/813 |

| Stage | Command of the DoD | Accepted when |
| --- | --- | --- |
| 2D-E | `go test -race -run '^TestInstanceLogger' ./engineio/...` | a rejected handshake, a malformed poll and frame, a failed upgrade and a failed dial reach only the logger of their instance; caller options and transports are unchanged; nil follows a later `slog.SetDefault`; a record of a client has no credential of a URL, and no value is longer than 1024 bytes; a handler can close and write to its session |
| 2D-R | `go test -race -run '^TestInstanceLogger' .` | the logger gate of 2.4 passes, except its OTel wrapper sentence (2.4O-B) and the Go client cases (2.3C) |
| 2.4E | `go test -race -run '^(TestHandshakeEndsExactlyOnce\|TestSessionGaugeAcrossUpgrade\|TestChainHooksOrder\|TestNilHooks\|TestPreviewDisabledNoAlloc\|TestRedactorOrder)$' ./engineio/...` | every Engine.IO row of the lifecycle table has one start and one terminal call on success and on each failure; `PacketRead` and `PacketWrite` fire for every packet on both transports, batches included, with `Bytes` as 2.4 defines it for text and binary; a payload for which the redactor returns nothing has an empty `Preview` and its true `Bytes`; with previews on, the redactor is called for every packet with its session ID and direction, in the order of the packets of that session and direction, on both transports; `CLAUDE.md` has the ownership row of `docs/OBSERVABILITY.md` and `v2/README.md` its link |
| 2.4S | `go test -race -run '^(TestHooksCoverEveryHookPoint\|TestObservabilityDocLists\|TestMessageQueuedCountsOnce\|TestAdapterSpanLifecycle\|TestEmitWithAckEndsOnDisconnect\|TestEmitWithAckTimeout\|TestSessionContextPropagates\|TestChainHooksOrder\|TestNilHooks\|TestNoBadKeyAttrs\|TestRefusedHandshakeHooks\|TestPreviewExclude)$' .` and `go test -run '^$' -bench '^BenchmarkEventDispatch$' -benchmem -count 10 .` | the root part of the 2.4 DoD holds; the benchmark has the sub-benchmarks `logging-hooks-at-error` and `recording-hooks` beside `no-hooks`, whose `benchstat` against the S5 baseline shows 0 added allocs/op and at most 2% more time; `TestNoBadKeyAttrs` covers the Engine.IO records too; with previews on, the packets of a namespace in `Options.PreviewExclude` have an empty `Preview` in both directions, the attachments of its binary events included, while the packets of another namespace of the same session keep theirs; `TestHooksCoverEveryHookPoint` shows no `Disconnect` call for a socket whose `OnDisconnect` ran without a queued CONNECT ack; a recording hook and a log handler that call `Rooms` and `Emit` of the socket they report return, since none runs under a lock (2.3 *No application code under a lock*) |
| 2.4O-A | `make contrib` and `! go mod graph \| grep go.opentelemetry.io` in the root module | `TestSpans`, `TestInstruments`, `TestMetricAttributesBounded`, `TestHandshakeParentsUnderMiddlewareSpan` and `TestSlogHandlerAddsTraceID` pass; the root module graph has no `go.opentelemetry.io` |
| 2.4O-B | `make contrib examples` and, in `contrib/otel/`, `go test -run '^$' -bench '^BenchmarkEventDispatchOtel$' -benchmem -count 10 -cpu 1 .` | the acceptance of 2.4 passes in the browser; `TestInstanceLoggerOTel` composes the handlers of two servers with the OTel wrapper and finds the trace and span IDs; `BenchmarkEventDispatchOtel/noop` is within its bound; `v2/README.md` links the example |

**5L-B, Admin UI on one server.** The contracts and names are those 5L-A freezes; where
they differ from this table, 5L-A wins.

| Stage | After | Content | Owned files | Budget |
| --- | --- | --- | --- | --- |
| B1 | 5L-A, 2.4S | `Server.Observe`, `Server.Snapshot`, `Server.Namespaces`, `Socket.Snapshot`, the synchronization boundary around the functions of 2.3 *Membership and data have one path*, event arguments on request | new root `observer.go` and `observe_test.go`; `server.go`, `namespace.go`, `socket.go`, `session.go` (comment), `connect.go`, `dispatch.go`, `local.go`, `data.go`, `outbound.go` (the arguments of a queued EVENT), `adapter.go` (godoc), `bench_test.go`, `data_test.go` | 542/976 |
| B2 | 5L-A, 2.4S | `SocketCommander` of the memory adapter, `Namespace.Commands`, `LocalCommander`; `Socket.Flush`, `BroadcastOperator.SendPacket` | `adapter.go`, `adapter_memory_test.go`, `outbound.go`, new root `commands.go` and `commands_test.go`; in `socket.go`, `connect.go`, `session.go` and `namespace.go` only what `Flush` and a command need to know | 319/799 |
| B3 | 5L-A, 2D-R, 2.4O-A | `MemoryAdapter`, the exported default factory that `Instrument` wraps; admin module: `Instrument`, `Start`, authentication, session store, read-only mode, `config` without the command features, `server_stats` without `namespaces`; `Admin.Close` with the release of the default server ID, to which B4 adds its workers; module CI | new root `memory.go` (`MemoryAdapter` only) and `memory_test.go`, new `contrib/admin/`, `Makefile`, `.github/` | 1072/2062 |
| B4 | B1, B2, B3 | `namespaces` of `server_stats`; commands and their features in `config`; the exclusion of the admin namespace from previews; development mode: `all_sockets`, live updates, event arguments with redaction, bounded queues and views, synchronization after an overflow; `Admin.Close` | `contrib/admin/` | 1580/3520 |
| B5 | B4, 2.4O-B | `_examples/admin` with the pinned UI, browser tests, `docs/ADMIN_UI.md`, `contrib/admin/README.md`, the `CLAUDE.md` rows and the README link of item 6, benchmarks | `_examples/admin/`, `contrib/admin/browsertest/`, new `contrib/admin/bench_test.go`, `docs/`, `Makefile`, `.github/` | 176/1811 |

| Stage | Command of the DoD | Accepted when |
| --- | --- | --- |
| B1 | `go test -race -run '^TestObserver' .` and `go test -run '^$' -bench '^(BenchmarkEventDispatch\|BenchmarkServerSnapshot)$' -benchmem -count 10 .` | replaying the updates after the watermark over the snapshot gives the final state while sockets connect, join and leave; the last observer stops and the first one registers under the same churn without a deadlock; `BenchmarkServerSnapshot` records the pause of ADMIN_UI.md, *Verification*, which does not grow with the sockets beyond the limit; with an observer registered, the two `MarshalJSON` cases of S3 pass; `benchstat` of `BenchmarkEventDispatch/no-hooks` against the 2.4S result shows 0 added allocs/op for an unused observer |
| B2 | `go test -race -run '^(TestMemoryAdapter\|TestCommands)' .` | the local cases of the three commands pass with room union and exclusions; a disconnect with and without transport close reaches `OnDisconnect` once; `Flush` returns when the messages before it are written |
| B3 | `make contrib` and, from `v2/`, `go test -race -run '^TestMemoryAdapterWrapped$' .` | a factory that registers middleware and `OnRaw` and returns the result of `MemoryAdapter` gives a working namespace; every step of the 5L-A fixtures `authentication` and `production-read-only` matches, the `namespaces` of `server_stats` excepted; the B3 rows of ADMIN_UI.md, *Verification*, pass, among them a factory that fails once and then succeeds, options that are instrumented twice, the login deadline and the statistics timer; a client that sends CONNECT without credentials while the namespace is created is refused and runs no command; wrong, missing and expired credentials are refused; read-only refuses commands on the server; two servers keep their records apart |
| B4 | `make contrib` | every step of the six 5L-A fixtures matches, `namespaces`, binary and dates included; the B4 rows of ADMIN_UI.md, *Verification*, pass; events of the admin namespace are not observed, and with previews on its packets have none; after a queue overflow the drops are counted, the view is marked as stale and synchronized again on the same connection after the wait, which stays at 60 s under a constant overload, and no application socket waits; a broadcast to all sockets of the design load overflows no queue whose synchronization is complete; a client that stops reading during a write ends with `transport error` after `WriteTimeout`, and one that only stops polling with `ping timeout`; no goroutine remains |
| B5 | `make contrib examples admin-browser` (the last target is added by this stage) and, in `contrib/admin/`, `go test -run '^$' -bench '^BenchmarkAdmin$' -benchmem -count 10 .` | the DoD and the acceptance of 5L pass on polling, websocket and the upgrade; the example, whose page is JavaScript, needs no Go client; `BenchmarkAdmin/disabled`, `/production` and `/development` run the same server workload and their results are recorded |

## Stage 2. Socket.IO protocol v5 over Engine.IO protocol v4 (tag `v2.0.0`)

Protocol deltas are listed in [V2_PROTOCOL.md](V2_PROTOCOL.md#protocol-changes-from-v1-engineio-v4-and-socketio-v5).
Stage 2 applies to `v2/` (paths relative to that directory). New code for the `Socket` model goes to
the root files `server.go`, `namespace.go`, `socket.go`, `packet_handlers.go`,
`event.go`, `options.go`, `errors.go` and `adapter.go`, and to the runtime files that the
stages above add; the client goes to `client/`.

### Prepared components

An `_experiments/<name>/` directory is a standalone module with its own `go.mod`, never
imported by the root module and not listed in `go.work`; it never joins `./...`. This
rule is checked by `make experiments`. Otherwise `make experiments` runs Go checks only, so a landing PR also records
the Node oracle or script checks of its module that it ran by hand. A module lands in
`master` through a fresh-branch cherry-pick PR of its owned commits (transfer rules in
issue #2; #44, #45, #54, #55 and #53 landed this way and supersede draft PRs #8, #9, #1, #6 and #7); it is later
absorbed into live packages by the PR that lands its consumer, and that PR deletes the
experiment and its `Unreleased` CHANGELOG entry (no experiment is open today; `adapter-rooms` went into
`testdata/rooms` with the 2.2 memory-adapter PR, `adapter-wire`
with the first 2.2 PR, which created `adapter/codec`, `sio5-codec` was absorbed into `parser/` by 2.3P, and
`eio4-websocket`, `ws-bench` and the `internal/eio4` entry went with the 2.1 WebSocket PR). M2 acceptance checks the deletions. A draft PR does not satisfy a gate.

| Component (source PR) | Purpose | Consumer | State in `master` and retirement |
| --- | --- | --- | --- |
| `_experiments/adapter-rooms` (#9, landed as #45) | Node memory-adapter room corpus | 2.2 conformance | absorbed into `testdata/rooms` (`TestMemoryAdapterNodeRooms`) by the 2.2 memory-adapter PR, which deleted the module |

### 2.0 Generic API and lifecycle contract

The v2 API contract is independent of v1. Carry applicable regression scenarios
into v2 fixtures. Engine.IO/parser packages remain buildable during runtime work.
The v2 application examples are built and tested by `make examples` (2.5D); the Redis examples,
which are written against the v1 API and do not build, are covered by 4b.

Implement the v2 generic API skeleton on Go 1.26, the v2 minimum, before runtime dispatch.
Positive compile fixtures cover server and client registration,
emit, ack, room broadcast, `Args2`, binary data, and the creating call with `ctx` and an
`AdapterFactory` taking `ctx` (2.2 *Readiness*); negative fixtures must reject a
wrong handler argument, ack return type or emitted payload. Keep these fixtures in
CI. Freeze the shared types consumed by parallel work: `Endpoint`, client registration
interface, `Options`, packet/argument codecs, `Adapter`, `AdapterFactory`, the namespace-creating call (2.2
*Readiness*), both hook structs and result enums. The method-signature inventory and the
acyclic package graph are published in [API.md](API.md); `make graph` checks the graph and
`go test` the fixtures. No placeholder
`any` handler, unresolved signature or TODO in these interfaces passes G2 (`make freeze`
checks it, see the *G2 record*). Runtime
work is assigned to 2.1–2.4; the skeleton contains no claimed runtime implementation.

`Event[T].Handle` registers `func(context.Context, *Socket, T) error` on a namespace;
`AckEvent[T, R].Handle` registers `func(context.Context, *Socket, T) (R, error)`.
Both return a registration error. Client descriptors offer `HandleClient` with the
shared `Endpoint` interface in place of `*Socket`. `Endpoint` lives in the root,
is implemented by server sockets and the Go client, and supplies packet send/ack
operations without importing `client/` into the root. Public methods keep the type
relationship on the generic descriptor, not on an untyped namespace method.

Lifecycle contract, implemented in 2.1/2.3 and instrumented in 2.4:

- The handshake uses `r.Context()` until acceptance/rejection. An accepted session
  gets its own cancellable context derived from `context.WithoutCancel` of the
  handshake context, preserving values but not the HTTP deadline/cancellation.
  Session close/server shutdown cancel it; namespace sockets derive cancellable
  children. Returning from polling/upgrade `ServeHTTP` must not cancel the session.
  `engineio.Lifecycle`, an optional interface of `engineio.Conn` that the connections of
  `engineio.Server` implement as they do `BatchWriter`, carries this to the root:
  `LifetimeContext() context.Context` (the values, never cancelled; the root derives the
  cancellable context), `CloseReason() string` (the first close cause, `""`
  while there is none; a failed write sets it before the session has closed),
  `CloseWithReason(reason string) error`, `SetCloseReason(reason string)`, which records a cause
  and closes nothing, and `HandshakeRequest() HandshakeRequest`. The last returns `type HandshakeRequest struct { URL url.URL; Header http.Header; Host, RemoteAddr
  string; TLS *tls.ConnectionState }`. The type is declared in `engineio/session`, whose
  `Session` has the method, and `engineio.HandshakeRequest` is an alias of it, because
  `engineio` imports `engineio/session` and not the reverse. The value is a copy of the
  request that opened the session, taken before the session reaches `Accept`:
  an upgrade, also one that completes before `Accept`,
  does not change it, where `Conn.URL` and `RemoteHeader` follow the current transport. The
  caller must not modify what it refers to.
- One reader per Engine.IO session handles protocol control and ack completion
  independently of user handlers. That reader belongs to the Socket.IO layer (2.3S on
  the server, 2.3C in the client): it keeps calling `engineio.Conn.NextReader`, which
  processes PING and PONG inside the call (no reader goroutine in `engineio`), never
  runs user code inline and never blocks on a full handler queue (overflow follows the
  2.3 *Resource limits*). A reader that stalls past the ping timeout (server) or for longer
  than `pingInterval + pingTimeout` (client) ends the session with
  `ping timeout`. A bounded worker queue per namespace socket runs
  user events sequentially in receive order; namespace auth/middleware also run off
  the reader with a bounded connect deadline. A blocked handler cannot stop heartbeat
  or ack processing; `EmitWithAck` inside a handler is supported. No ordering is
  promised between different sockets or concurrent external emitters; binary packet
  headers and attachments are queued/written as one indivisible message group.
- Resolve each pending ack exactly once on reply, caller cancellation, timeout,
  enqueue failure or disconnect. Use the earlier of the caller deadline and
  `AckTimeout`; ignore late/duplicate ack IDs. Allocate monotonically increasing IDs, never
  above JavaScript's safe integer maximum (`2^53-1`). The server counts them in the namespace
  for all its sockets, as Node does, and uses none twice while it lives: a client sends the
  answer of an old callback over its new connection, where it must complete no other request.
  Exhaustion rejects new ack requests of the namespace with `ErrAckIDExhausted`. A client
  counts in its socket, across its connections.
  Handler panics are not recovered by the library; document this application contract.
- `Shutdown(ctx)` rejects new handshakes/events, cancels socket/handler contexts and
  pending acks, drains already queued outbound messages until the deadline, then
  closes transports and owned adapter workers. It is idempotent; `Close()` aborts
  immediately. `Shutdown` waits for the running middleware, handlers and callbacks and for the
  hooks that docs/OBSERVABILITY.md names (*The end of the server*), by one rule with and without
  `Options.Engine.Hooks`: Engine.IO counts each handshake that it does not refuse with 503, until
  its request has returned, and each session, until its `SessionClose` hook and the record of its
  close have returned, and `Shutdown` waits until that count is zero. It
  returns at its deadline also when one of them, a log handler or an `Adapter.Close` does not
  return, with every socket ended: that
  `Adapter.Close` goes on in the background and the caller of `Shutdown` does not get its
  result; a later `Shutdown` or `Close` waits for it and does. Each `Adapter.Close` has a
  goroutine of its own, so the adapters of different namespaces are closed at the same time.
  `Shutdown` called from a handler waits for that handler, so it returns at its
  deadline; its godoc says so. `Close()` ends every socket (its context is done and it is in
  no room) before it closes the adapters, and returns after both; a socket that another
  goroutine is ending counts as one of them. For a nil or zero `Server`, `Namespace` returns
  `ErrNamespaceClosed`, and `Shutdown` and `Close` return nil.
  Application handlers must honor cancellation: Go cannot forcibly terminate them.
  Injected broker clients, loggers and OTel providers remain application-owned.
- Queued messages at an end. `Socket.Close` drains the session's queued outbound messages
  within the session ping timeout and then closes the session. `Socket.Disconnect` queues its
  DISCONNECT behind them and leaves the session open, so it has no time bound of its own.
  Session closes started inside the library, the overflow of either queue included, discard
  them. A peer namespace DISCONNECT ends only that socket and keeps the session queue. The
  v1 to v2 mapping is in 2.5.
- A session *drains* from `Socket.Close`, or from the start of `Shutdown`, until its
  transport closes. Nothing joins the drain: every Socket.IO packet that arrives, a CONNECT
  included, is dropped without an answer and closes nothing, the running and waiting CONNECT
  tasks (2.3 *CONNECT tasks*) end without an answer, and an emit on any socket of the session
  returns `ErrSocketClosed`. A Node client that sent the CONNECT sees a lost transport (2.3
  *Disconnect reasons*) and reconnects, which it does not do after a CONNECT_ERROR.
  `Socket.Close` puts one DISCONNECT for each socket with a CONNECT ack behind the queued
  messages, `Shutdown` none. The start of the drain fixes the close reason of the
  session, `forced close` or `server shutting down`: a client that leaves meanwhile does not
  change it. The bound on ended sockets whose worker still runs (2.3 *Resource limits*) does not
  close a session that drains.

DoD: compile fixtures pass on Go 1.26; runtime stages add tests for request-context
independence, handler-initiated ack, ordering, concurrent close/ack/timeout, bounded
queues, graceful/forced shutdown and an application close that drains within the ping
timeout while a library close discards, all under `-race`. Include timeout of A, new
request B and late ACK A: B must remain pending until its own terminal condition.

**G2 record.** The 2A owner reviewed every open item of the skeleton. Each is either
settled, with the declaration, the fixtures and [API.md](API.md) changed together, or moved
out of the freeze to the stage that defines it; a moved item is an addition and changes no
frozen declaration. API.md (*Frozen contract*) lists the result; this table owns the reasons.

| Item | Decision | Reason | Left to |
| --- | --- | --- | --- |
| `Adapter`, `AdapterFactory`, `BroadcastOptions`, both hook structs | settled as declared (2.2, 2.4) | 2B consumers build on them; they match the roadmap text line for line | none |
| `RemoteSocket` | settled: four fields as Node's `fetchSockets`; `Handshake` omits exactly `auth` and the `authorization`, `cookie` and `proxy-authorization` headers and keeps every other key, header, `url` and `query` as Node does (they may carry credentials); `Data` nil or valid JSON, no binary | a snapshot crosses node boundaries and reaches application code; Node's own snapshot carries the three headers and `auth`, so a decoding adapter drops them too. The rest is not redacted because it is Node's own data that applications read back, a value filter would guess, and dropping more keys later changes observable snapshots; the limit is documented in the godoc and API.md | producer API for `Data` (2.3S); shared helper `socketio.RedactHandshake` (declared by 2A, written by 2.2) and conformance case (2.2, 4b) |
| `BroadcastFlags` | settled: `Local` and `Volatile` | compress needs the codec design, timeout belongs to broadcast acks, which the contract does not have; a new field is additive for keyed literals | `Volatile` is defined by 2.3F; the others later, additive |
| `Options` | settled: field names, budget names and the defaults of 2.3 *Resource limits* | the names were fixed by 2.3 and the tests pin the defaults; `OutboundQueueGroups` is 1024 because what one handler emits within a poll round trip has to fit, and `HandlerQueueEvents` is 1024 because a burst of a few hundred events has to (2.3 *Resource limits*) | none |
| Payload preview redaction | moved out: the redactor type and `engineio.Options.PayloadRedactor` removed from the skeleton | the boundary hands unredacted packet bytes to a trusted component; its method set follows from the fire points and the Socket.IO classifier, which 2.4E and 2.4S own; `PayloadPreviewBytes` and `PacketInfo.Preview` stay because 2.4 names them | 2.4E, 2.4S |
| Codec contract | settled minimum: `parser.Packet`, `Arguments`, `BinaryValue` and `ArgumentCodec[T]` as value forms; values passed to a callee are borrowed, returned values owned | 2.1 relies on no `parser` type (`engineio` never imports it); 2.3P and `adapter/codec` need the value forms and nothing else | stream encoder and decoder, placeholder validation (2.3P); descriptor binding (2.3S) |
| `SocketID = Room` | settled: alias | every socket is in the room named by its ID; a defined type would need conversions in `To` and `Except` | none; it cannot be undone without a breaking change |
| `Endpoint.RequestAck` | settled: returns the raw `parser.Arguments` | the ack of Node is positional arguments; the error-first convention is applied by `AckEvent` above the endpoint | typed decoding (2.3S) |
| Result and reason domains | moved out: upgrade results, request-rejection reasons, disconnect reasons, adapter results | the roadmap does not enumerate them and the hook fields are strings; a constant added later is additive | 2.4 (`docs/OBSERVABILITY.md`) |
| `ChainHooks`, `LoggingHooks` | settled: signatures declared in both packages as in 2.4, returning nil | the signatures are fixed by 2.4; the behaviour needs the fire points | 2.4E, 2.4S |
| `Server.ServeHTTP` | settled: the Engine.IO endpoint | the signature is `http.Handler`, asserted by 2.1 | 2.1, 2.3S |
| Lifecycle context of `Socket` and `Namespace`, disconnect, connection callbacks, socket data (`SetData`/`Data`), descriptor codec binding | moved out | they need the runtime design; each is an added declaration | 2.3S |
| Namespace API for external adapters (local sockets, local delivery of a received broadcast) | settled: `LocalSockets` (`Deliver`, `Snapshot`) in `adapter.go` and `Namespace.LocalSockets()` in `namespace.go`, with a fixture and a negative fixture | the memory adapter is its first user and 2B writes it in parallel with the runtime of 2C, so the seam must exist before either starts; a broker adapter calls the same two methods for a received broadcast. 2A owns both declarations; 2.2 never edits `namespace.go`; 2.3S fills the body and may not change the signatures | body: 2.3S (2C-S) |
| Received `ServerSideEmit` (delivery to application handlers, acks of server-side emits) | moved out | no memory-adapter or 2B consumer: a single node has no peer to receive from | 4b, additively, with 2.3S |

The gate evidence is `make g2`: `make graph` (package graph), `make freeze` (`TestFrozenContract`:
none of `TODO`, `FIXME`, `proposed`, `unreviewed`, `not yet frozen`, `open before G2` or a
placeholder `any`/handler wording in API.md or in the comments of the frozen files, and no
bare `any` or `interface{}` in an exported function, method, func type, func-typed field, interface method
or struct field of the frozen files, other than the variadic payload of `ServerSideEmit`; `TestAnyUsesDetects` proves the
check fails on each of those shapes) and `go test -run
'^(TestCompileContracts|TestInventory.*)$' .`, which compiles the
positive fixtures and the negative fixtures with their recorded diagnostics, and checks that
API.md lists every exported declaration with its declared result types. CI runs `make
graph`, `make freeze` and the fixtures as tests of the v2 root package, on Go 1.26 with
`GOTOOLCHAIN=local` in `min-go-v2` included, for a push to master and for a pull request
that selects that package, and otherwise in `lint-v2` and `make fixtures` of `gates-v2`
when the change classifier sets `gates_v2` (API.md, *Gate evidence*).

### 2.1 Engine.IO v4 and gobwas/ws

Entry: G2. Exit: Engine.IO suite, transport/client tests and idle-connection baseline.

Reuse the prepared work that landed in `master` (#54, from the baseline's
`codex/eio4-payload` revision). The 2.1 owner integrates it after G2, preserving tests
and updating imports to the v2 layout; do not repeat completed codec work.

| Prepared component | Evidence | Remaining 2.1 integration |
| --- | --- | --- |
| `engineio/payload` (moved from `internal/eio4`) | polling codec, bounded `DecodeReader`, exact-wire `EncodeBatch`, fixtures/fuzz tests and pinned Node oracles | integrated by the polling transport (PR B): POST limits and status mapping, client batching, cancellation and deadlines, pause/upgrade lifecycle; the open packet advertises `maxPayload`, the polling POST limit (PR D1) |
| `engineio/transport/websocket` (moved from `internal/eio4` and `_experiments/eio4-websocket`) | complete-message EIO4 codec with binary/text fixtures and parser oracle; gobwas framing (masking, fragments, UTF-8, control frames, message limits, close statuses) with a pinned `ws` peer oracle | integrated by the WebSocket transport (PR C): `FrameReader`/`FrameWriter` over the codec, `ws.Dialer`, deadlines and buffer options kept; the `maxPayload` of the open packet, the v4 heartbeat and the upgrade lifecycle (PR D1); the upgrade guard and `UpgradeTimeout` (PR E1); `Options.MaxPayload`, the server's transport copies and `Dialer.HandshakeTimeout` (PR E2a); `WriteTimeout` and the read-only heartbeat deadline (PR E2b); the fuzz targets `FuzzServerPost`, `FuzzNextReader` and `FuzzUpgradeSequence` (PR E3) |

Preparation policy remains explicit: polling reads are byte-bounded before
buffering, then decoded as a complete batch without an additional packet-count cap.
Decoded heap can exceed wire bytes; retain `BenchmarkDecode/dense-records` and
measure amplification. Incremental decoding is deferred, not an integration gate.
Keep canonical base64/UTF-8 validation and fixtures for intentional differences from
Node: exact base64 batching, oversized-first-packet rejection and no partial decode
on invalid batches. The advertised `maxPayload` limits client POSTs, not server responses; the Go client reads a response up to `Transport.MaxPayload` and fails the session above it (docs/V2_PROTOCOL.md). Reuse
locked reference versions, recording changes when refreshed; these oracles establish
component behaviour, not full Go-server conformance. The Node oracles are outside the
required `go test ./...` set: they run by hand (`engineio/payload/testdata/README.md`,
`engineio/transport/websocket/testdata/README.md`), and `TestNodeOracle` runs the `ws`
peer against the WebSocket transport when its dependencies are installed.

- Replace the legacy `engineio/payload`/`pauser` transport integration using these
  codecs; complete the session lifecycle work rather than rewriting codecs again.
- `engineio/session`: server ping ticker and `pingTimeout` to await each pong. Add
  `maxPayload` and noop on upgrade. The session pauses polling on `5`, as the engine.io
  server does, not at `3probe` (done in PR D1, with the upgrade note of
  [V2_PROTOCOL.md](V2_PROTOCOL.md#implemented-engineio-protocol-v4)). `engineio/client`: the client uses `pingInterval+pingTimeout` to detect a missing server ping, and
  `dialer.go` sends `EIO=4` instead of the fixed `EIO=3`. `engineio/server.go`: `EIO` check, JSON errors.
  The polling transport logs its rejections, unlogged in v1, as `engineio: request rejected`
  with the reasons, cases and levels of
  [OBSERVABILITY.md](OBSERVABILITY.md#rejection-reasons).
- `engineio/transport/websocket` rewritten on `gobwas/ws`: `ws.UpgradeHTTP` hijacks the
  connection (HTTP/1.1 only); frames read with `wsutil.Reader` and written with
  `wsutil.Writer` so the `FrameReader`/`FrameWriter` contract is preserved; control
  frames handled by `wsutil.ControlFrameHandler`; one write mutex per connection;
  `CheckOrigin`, `ReadBufferSize`, `WriteBufferSize` options kept. A zero `ReadBufferSize`
  reads the connection unbuffered, and `websocket.Default` keeps that zero. From S0E on, the
  transport list that `engineio.Options` builds for an empty `Transports` holds its own
  websocket transport with a `ReadBufferSize` of 4 KiB instead of `websocket.Default`: an
  unbuffered read takes several read calls per message (`BenchmarkWebsocketRead`). The client
  (`engineio/client`) uses `ws.Dialer`. `gorilla/websocket` removed from `go.mod`. Decisions: `permessage-deflate` is not
  negotiated; `Transport.Proxy` is kept as an `http` CONNECT wrapper around `NetDial` (other proxy
  schemes fail the dial); `Transport.MaxPayload` (default 1 MiB, as polling) bounds one message,
  fragments together; from PR E2a `engineio.Options.MaxPayload`, when set, overrides it on the server, and otherwise the field keeps applying, always on the client; the connection's `ServeHTTP` returns at
  once, because the upgrade hijacked the connection. Both `engineio.Server` and
  `socketio.Server` assert `var _ http.Handler`; a wrapped `ResponseWriter` without
  `http.Hijacker` is answered with HTTP 501 and an `engineio: request rejected` line with
  `reason="no hijacker"`, never a panic.
- CI job `conformance-v2` runs the official Engine.IO v4 test suite (Node) against the Go
  server: `test-suite.js` unmodified, at a pinned commit of `socketio/socket.io`, where it is
  maintained now; all 25 tests must pass and none may be skipped. The harness and what it
  changes are in `internal/conformance/testdata/engine.io/README.md`. The polling server ends
  sessions as the suite and the Node server do: a poll that waits when the session ends gets
  a last `NOOP` or `CLOSE`, a later request code 1, and an overlapping or cancelled poll ends
  the session (V2_PROTOCOL).
- **Batched sends over polling.** The `Close` of an Engine.IO writer returns once the poll
  response with its packet is written, so one goroutine that writes N messages needs N polls;
  the Node server sends its whole queue in one response. `engineio.BatchWriter` is an optional
  interface of `engineio.Conn`, and the connections of `engineio.Server` implement it;
  `NextWriter` and `Close` keep their meaning, and with it write errors, `WriteTimeout` and
  backpressure. `WriteBatch(take)`:
  - waits for a poll, calls `take` once and sends the messages it returns in the response to
    that poll, in the order of `take` and with no other packet between them, so a binary group
    (a message and its attachments) stays contiguous;
  - on websocket returns `errors.ErrUnsupported` without calling `take`; the caller then writes
    each message with `NextWriter`;
  - returns the number n of messages written and, when a message was not written, the error
    that a single writer of that message gets. The messages before n are written, those from n
    on are not sent. Only when the session ends during the write of a response can the client
    have received more: a part of a response whose write failed, or all of one that a close
    overtook, because `WriteBatch` returns at once then, as a single writer does;
  - reads the data of the messages only until it returns, whatever the result;
  - takes only packets of type MESSAGE: another type is an invalid message, with an error that
    matches `payload.ErrInvalidPayload`, and does not end the session;
  - treats an upgrade as no failure: the messages not written on polling go out on websocket,
    one after another, and none is lost or sent twice. There a message of another goroutine can
    come between two of them, as between two `NextWriter` calls, so a caller with binary groups
    writes from one goroutine.

  A payload with a write limit, the client's POSTs under the server's `maxPayload`, splits a
  batch over several bodies in order and without another packet in between. A message that is
  invalid or alone over the limit fails alone: the messages before it are written, the payload
  stays open and the caller can go on after it. The Go client has no batch call. Acceptance,
  `-race`: 100 mixed text and binary messages handed over to a waiting poll arrive in one
  response, in order; a failed write, a cancelled and an overlapping poll, a passed deadline
  and `Close` give a batch the error of a single writer and leave no goroutine; an upgrade
  under continuous batches loses, repeats and reorders nothing, in a directed and a random
  test, also when the pause of the upgrade ends a batch before the switch; other writers never
  split a batch, also one over the write limit; a caller that overwrites the data as soon as
  `WriteBatch` returns changes no response;
  `BenchmarkPollingMessages` compares 100 `NextWriter` calls with one batch.
- **Close of the Go polling client.** Closing the connection alone does not end the session: a
  server with no poll waiting keeps it until the ping timeout. `Close` of the client therefore
  sends `CLOSE`, as the Node client does. It releases the reader and the writers at once, lets
  the POST in flight finish, so that the messages whose writers have returned are not lost, and
  sends `CLOSE` in the next POST. It waits for both at most 1 s in all, then aborts its
  requests, also a POST that carries messages. A poll response that arrives with status 200 but
  cannot be used (over `MaxPayload`, cut off or malformed) leaves the session open on the
  server, so the client then ends it with `CLOSE` at once, without a `Close` of the application.
  It sends no `CLOSE` before OPEN, once `NextReader` has read the server's `CLOSE`, when a
  request had failed before `Close`, or when the POST in flight fails: with a transport error, a
  status other than 200 or, for a poll, a wrong content type. `Close` of the transport connection sends no `CLOSE`, so the
  session outlives a polling connection that an upgrade replaces; the client ends the session
  through the optional interface `client.SessionCloser`. A websocket client only closes its
  connection, which the server notices at once. Acceptance, `-race`: the server reads a message
  written just before `Close` and then the end of the session, on both transports; `CLOSE`
  arrives once, after the POST in flight; one `CLOSE` after each unusable response and none in
  each case above; a server that does not answer delays `Close` by 1 s and the reader not at
  all, also a reader that is answering a PING when the application or the ping timeout closes
  the client.
- `BenchmarkIdleConnections` (10k websocket connections, RSS and goroutines) recorded
  in `CHANGELOG.md` before and after the swap (both recorded there, with the commands, from
  `engineio/idle_bench_test.go`).
- Limits, timeouts and fuzzing land in four PRs, E1 → E2a → E2b → E3. Node engine.io 6.x is the
  reference where it has an equivalent; V2_PROTOCOL records each difference and each limit
  Node does not have. Rules shared by every new option: a field of a transport
  (`polling.Transport`, `websocket.Transport`) applies on the side that uses that transport,
  and its zero means the default; an `engineio.Options` field, when non-zero, overrides the
  transport field on the server without changing the shared `polling.Default` and
  `websocket.Default`, and its zero keeps the transport's value. `Normalize` only rejects a
  negative value (it fills no default); `NewServer`, which returns no error, treats a negative
  value as zero. Each PR lists its fields in API.md, its additions under CHANGELOG *Added* and
  every behaviour change under *Changed*, and corrects the godoc, V2_PROTOCOL and PARITY text
  it makes false (for E1 the upgrade window and the code-3 cause; for E2b the heartbeat
  paragraph, whose deadline then bounds reads only).
  - **E1, upgrade guard and timeout.** The session keeps an upgrade reservation under its
    lock; `engineio.Server` takes it atomically before the transport accepts (hijacks) a
    websocket request for an existing `sid`, and releases it when the upgrade does not switch
    the session, including a rejected accept (origin check, handshake error, no hijacker) and
    an expired upgrade timeout. A websocket request with the `sid` of a session that is
    upgrading or already on websocket (upgraded, or opened there) is rejected before the
    hijack with HTTP 400, JSON code 3 and one `engineio: request rejected` record with
    `reason="bad upgrade"`. This replaces today's answers, each a behaviour change: while the
    session is upgrading, a second 101 and a concurrent probe; when it is upgraded or was
    opened on websocket, an empty HTTP 200. Node answers 101 and then closes the new
    connection while the session is upgrading or upgraded, and treats a second websocket of a
    session opened on websocket as an upgrade candidate (`_maybeUpgrade`); V2_PROTOCOL records
    both differences. `Options.UpgradeTimeout` (zero means 10 s, Node's `upgradeTimeout`)
    bounds the probe and `UPGRADE` together from the accept of the websocket connection,
    replacing the reuse of `pingTimeout` (a behaviour change: the window was `pingTimeout`, 60
    s by default); on expiry the websocket connection is closed and the session stays on
    polling, unpaused. Acceptance, `-race` tests at `engineio.Server` level, each checking at
    cleanup that every connection is closed and no library goroutine remains: two concurrent
    upgrades of one `sid` switch the session once and reject the other with code 3; a
    websocket request with the `sid` of an upgraded session, and of a session opened on
    websocket, gets code 3 and one `bad upgrade` record, while an opening websocket request
    without `sid` still succeeds; an upgrade completes after a rejected accept and after an
    expired `UpgradeTimeout`; an answered probe without `UPGRADE` closes the websocket
    connection at `UpgradeTimeout`; `NewServer` with a negative `UpgradeTimeout` behaves as
    with zero and `Normalize` rejects it.
  - **E2, limits and timeouts as options**, in two PRs. **E2a** takes `Options.MaxPayload`,
    the private transport copies (with the `MaxPayload` override and the `CheckOrigin`
    fallback) and `client.Dialer.HandshakeTimeout`, with the acceptance clauses for those.
    **E2b** takes `WriteTimeout` (transports, `Options`, the copies), the heartbeat deadline
    that bounds reads only, the close classification and `DisableCORS`, with the acceptance
    clauses for the write timeout, the 101 bound, the stalled peer, the classification, the
    read-deadline backstop, the write benchmark and the CORS switch.
    - `Options.MaxPayload` over the existing transport `MaxPayload` fields (default 1 MiB;
      Node's `maxHttpBufferSize` is 1e6 bytes, a recorded difference). It bounds a polling
      POST in wire bytes and one websocket message in data bytes, fragments together, which is
      Node's `ws` unit; the godoc of `websocket.Transport.MaxPayload` and
      `transport/parameters.go` say so. The OPEN packet advertises the limit the polling
      transport enforces.
    - `WriteTimeout`, new on both transports and in `Options` (default 10 s; Node's server has
      none; a negative transport value means none, the only way to disable it). The transport
      arms a deadline for each network write and clears it afterwards: a websocket message,
      under the connection's write lock, on both sides; the 101 response of
      `websocket.Transport.Accept` (through `HTTPUpgrader.Timeout`); a polling response body,
      around the write, on the server only (the godoc of `polling.Transport.WriteTimeout` says
      so). A deadline set through `transport.Conn.SetWriteDeadline` stays, and the earlier of
      the two applies. The Go polling client's POST stays bounded by its `http.Client`, as
      today; the Go websocket client gains the per-message deadline, a behaviour change. The
      wait for the next poll is not a write and is not bounded by it; the session's heartbeat
      deadline governs reads only. An expired write closes the session with reason `transport
      error`, except that of the answer to a close frame, whose reason is `transport close`
      (2.3 *End of a websocket connection*); an expired read deadline stays `ping timeout`. A peer that stops reading thus
      ends the session within `WriteTimeout`, also when PING and other writers are queued
      behind the stalled write. A Go client whose PONG write stalls already closes at its own
      `pingInterval + pingTimeout` timer.
    - Mechanism: `NewServer` keeps private copies of the configured `*polling.Transport` and
      `*websocket.Transport` values with the `Options` overrides applied; changing a transport
      struct, or `polling.Default.CheckOrigin` (the polling fallback, resolved into the copy),
      after `NewServer` has no effect on that server, a behaviour change; other
      `transport.Transport` implementations are used as given.
    - `client.Dialer.HandshakeTimeout` (zero means 10 s, negative means none) bounds, per
      transport tried, the dial, the websocket handshake and the wait for OPEN, a behaviour
      change. Today the websocket handshake is bounded only by
      `websocket.Transport.HandshakeTimeout` (zero by default, no bound), the websocket OPEN
      read has no bound, and the polling OPEN is bounded only by the `http.Client` timeout (1
      min for `polling.Default`, none for a custom client without one). Those bounds keep
      their meaning and apply together with `Dialer.HandshakeTimeout`; the shorter wins. The
      `Dialer` dials a private copy of a `*websocket.Transport` whose `HandshakeTimeout` is
      the shorter bound, and bounds the wait for OPEN with the connection's read deadline; for
      other `transport.Transport` implementations only the wait for OPEN is bounded. On the
      server, the 2.4E handshake result `timeout` is an expired `WriteTimeout` on the 101 or
      the OPEN write. The server has no handshake option: net/http has read the request before
      the transport sees it (the application's `http.Server.ReadHeaderTimeout` bounds that),
      and the 101 response is a write bounded by `WriteTimeout`.
    - `DisableCORS bool`, new on `polling.Transport` and in `Options` (false keeps the
      default). The v2 default stays as it is: the polling transport writes
      `Access-Control-Allow-Origin` (with `Access-Control-Allow-Credentials: true` when the
      request has an `Origin`) only when its `CheckOrigin`, or the `polling.Default.CheckOrigin`
      fallback, allows the request, and a nil check allows none; the websocket transport
      accepts by `CheckOrigin` or, when nil, by the same-origin rule. This default already
      behaves as v1 `engineio.WithCORS(false)`, under which a transport `CheckOrigin` still
      produced the headers for the origins it allowed. `DisableCORS` is stricter than that v1
      option: with it set, the server writes no `Access-Control-*` header on any polling
      response, the OPTIONS preflight included, whatever `CheckOrigin` returns, so an
      application that writes its own CORS headers in front of the server is not overridden;
      the websocket origin decision does not change. `Options.DisableCORS` reaches the
      server's private polling copy: the copy has `DisableCORS` set when either
      `Options.DisableCORS` or the transport field is true; the Go client ignores the
      field. v1 allowed every origin with credentials by default; v2 has no permissive
      default. V2_PROTOCOL records that difference; `docs/MIGRATION.md` and 2.5M report it
      (2.5).
    Acceptance, `-race`: an `engineio.Server` test with `Options.MaxPayload` set and different
    transport fields checks the advertised `maxPayload`, a polling POST 413 and a websocket
    close 1009 at the `Options` limit, on a session opened on websocket and after an upgrade;
    a test with a non-default transport field and zero `Options.MaxPayload` checks the
    transport value applies; `NewServer` with negative values behaves as with zeros and
    `Normalize` rejects them; on each transport, a peer that stops reading (a websocket peer,
    a polling client that stops reading a GET response) ends the session within `WriteTimeout`
    plus a stated margin with writers queued behind the stalled write, and a negative
    transport `WriteTimeout` disables it; a polling client that delays its next GET beyond
    `WriteTimeout`, within the heartbeat, still receives the queued packet; a transport-level
    test with a connection whose `Write` blocks shows the 101 bounded; a server that accepts
    TCP but never answers the websocket handshake, and one that never sends OPEN on each
    transport, fail `Dial` at `HandshakeTimeout` with an error identified by `errors.Is`; a
    websocket server that stops reading ends the Go client within `WriteTimeout` plus a
    margin; at `engineio.Server` level an expired write deadline closes the session as
    `transport error`, and at session level (a connection that fails after the read deadline
    while no PING is outstanding) a read failure after the deadline is `ping timeout`; the
    read-deadline backstop is pinned at transport level (a polling POST body that stalls past
    the read deadline fails and releases its handler, as
    `TestServerPostStalledBodyHitsReadDeadline` does, and a websocket counterpart). A
    websocket write benchmark shows the cost of the per-write deadline, base and head. At
    `engineio.Server` level, with `DisableCORS` set in `Options` and, separately, on the
    transport, a polling handshake, poll, POST and OPTIONS preflight carry no
    `Access-Control-*` header, both for an `Origin` that `CheckOrigin` allows and without
    `Origin`, while with the switch unset the same requests carry the headers above; a
    cross-origin websocket upgrade is accepted or refused exactly as without the switch.
  - **E3, fuzzing.** Fuzz targets `FuzzServerPost` (`transport/polling`: POST body to decoded
    packets), `FuzzNextReader` (`transport/websocket`: frames to messages to packets) and,
    after E1, `FuzzUpgradeSequence` (`engineio/session`: probe, upgrade, close and data
    packets in any order). Properties: a body or message above the limit is rejected before it
    is buffered whole; decoded packets re-encode to the same wire form or the input is
    rejected; every sequence ends with at most one switch, the session closed, every
    connection closed and no goroutine left. Each target has a committed seed corpus, and
    every reproducing input found is committed under `testdata/fuzz/<FuzzName>/`, so `go test`
    replays it. The PR reports the `-fuzztime` each target ran locally.

### 2.2 Adapter interface and memory implementation

Entry: G2. Exit: memory-adapter conformance and dependency-graph checks.

```go
type Adapter interface {
    AddAll(sid SocketID, rooms []Room)
    Del(sid SocketID, room Room)
    DelAll(sid SocketID)
    Broadcast(ctx context.Context, pkt parser.Packet, opts BroadcastOptions) (BroadcastResult, error)
    Sockets(ctx context.Context, rooms []Room) ([]SocketID, error)
    SocketRooms(sid SocketID) []Room
    FetchSockets(ctx context.Context, opts BroadcastOptions) ([]RemoteSocket, error)
    ServerSideEmit(ctx context.Context, event string, args ...any) error
    Close() error
}
type BroadcastOptions struct{ Rooms, Except []Room; Flags BroadcastFlags }
type BroadcastResult struct{ LocalRecipients int; Published bool }
type AdapterFactory func(ctx context.Context, nsp *Namespace) (Adapter, error)
func (s *Server) Namespace(ctx context.Context, name string) (*Namespace, error) // creating call
```

`Adapter`, related types and the in-memory implementation live in root `socketio`;
`adapter/codec` (created here; its first slice, the Node Redis adapter message format over
codec-local wire types, has landed) depends on parser/wire types, never on root `socketio`. External
adapters import the root; the root never imports them. This avoids a cycle through
the `*Namespace` parameter of `AdapterFactory`. The memory adapter is the v2 default; legacy removal belongs to 2.0. The v2.0
release and its example build job require only the memory adapter.

`Broadcast` success means local recipients were queued and, for a non-local cluster
broadcast, publication was accepted by the broker client. It does not mean remote
delivery or client ack. `LocalRecipients` counts successful local enqueues after
room union/deduplication and exclusions; `Published` records broker acceptance, not
remote recipient count. On partial enqueue/publish failure return the partial result
and an error; do not retry implicitly and risk duplicate delivery. `Local` never
publishes. Memory and broker adapters share these rules. Room operations are local;
`Sockets` is cluster-wide and `SocketRooms` is local. Empty room filters select all.
`FetchSockets`/`Sockets` may return deduplicated partial data plus a deadline error;
zero peers must not be confused with a proven empty cluster. `ServerSideEmit` accepts
publication without implying execution on peers. Order is per producer on a live
connection, not global across nodes; disconnect gaps have no replay guarantee.
`Close` releases adapter-owned subscriptions/workers, never injected broker clients.
The server calls `AddAll`, `Del`, `DelAll` and `SocketRooms` under the lock of the socket, on
the reader too, and `SocketRooms` also in `Server.Snapshot`, for which every change of the server
waits: these four neither block, on I/O for example, nor call `LocalSockets`.
`LocalSockets` takes that lock, so an adapter holds no lock that one of the four needs while
it calls `Deliver` or `Snapshot`: a broadcast that waits for the socket and a join that holds
it would deadlock. The same holds for `LocalCommander`, through which an adapter applies the
commands of Stage 5. The server makes no call of its own after
`Close`; a handler that outlives `Shutdown` may still broadcast or query, so every method
returns after `Close`, with an error or a result, and never panics.
Conformance tests cover these semantics and concurrent join/leave/broadcast: those of the
memory adapter from S0N on, `adaptertest` (4b) for every other adapter.

*Snapshots and flags.* `RemoteSocket` follows Node's `fetchSockets` entry (`ID`, `Rooms`,
`Handshake`, `Data`). `Handshake` is a JSON object with the Node key names. The guarantee is
exactly this: it has no `auth` key and its `headers` omit `authorization`, `cookie` and
`proxy-authorization` (compared without case). Nothing else is redacted: `url`, `query`,
`address` and every other header (`set-cookie`, `x-api-key`, `x-auth-token`) pass through
and may contain credentials, for example a token in `query`. They are Node's own fields
that applications read back; a filter on values would guess, and omitting more keys later
changes observable snapshots, so it is a contract change. An application keeps secrets out
of the URL or removes them after `FetchSockets`. One helper does the omission,
`socketio.RedactHandshake(json.RawMessage) (json.RawMessage, error)`, declared in
`adapter.go` by 2A (the skeleton returns `ErrNotImplemented`) and written by this stage. It
lives in the root because the root may not import `adapter/...` while every adapter
already imports the root, so one location is reachable by all callers under the frozen
graph: the root calls it for local sockets (2.3S, in `Namespace.LocalSockets().Snapshot`) and
each adapter package calls it on a snapshot decoded from a peer, because a Node peer sends
the omitted values. `adapter/codec` decodes the wire fields only and does not call it,
since it never imports the root (`TestForbiddenEdge` pins both `. -> adapter/codec` and
`adapter/codec -> .` as forbidden, and `adapter/<name> -> .` as allowed; the
`externaladapter` fixture calls the helper from outside the root). The conformance suite (memory adapter
here, `adaptertest` in 4b for every broker adapter) decodes a peer snapshot that carries
`auth`, the three headers in mixed case, `x-api-key` and a `query` token, and asserts that
the first two groups are gone and the other two are unchanged. `Data` is the slot
of `socket.data`: nil, or valid JSON; binary values are not representable, and a producer
that cannot encode it returns the entries it can with an error. `BroadcastFlags` is `{Local, Volatile bool}` (`Volatile`: 2.3F); compress and timeout are later
additive fields. The adapter-facing seam is `LocalSockets`, frozen at G2: `Deliver(ctx, sid,
pkt)` queues a packet on one local socket (success counts in `LocalRecipients`) and
`Snapshot(sid)` returns its `RemoteSocket`; a namespace hands it out through
`Namespace.LocalSockets()`. Ownership: 2A declared both (`adapter.go`, `namespace.go`), this
stage writes the memory adapter in `adapter.go` and never edits `namespace.go`, 2.3S (2C-S)
implements the accessor body. Before the runtime exists the memory adapter is built from a
`LocalSockets` value, not from a `*Namespace`, and its conformance tests (room union,
exclusions, `LocalRecipients`, partial failure, the redacted `Snapshot` use) run against a
test double; the default factory only wraps `nsp.LocalSockets()`, so no 2B test needs a
socket. Sockets and snapshots that reach `Deliver` and `Snapshot` through a live
`Namespace` are covered by the tests of 2.3S (S1b, S3).

*Readiness.* The factory and namespace creation are context-aware:
`AdapterFactory` takes `ctx`, and namespace creation uses `Namespace(ctx, name)`
returning an error. The 2.0 skeleton declares both lines ([API.md](API.md)); the
experiment that held the earlier `Namespace(string) *Namespace` and `AdapterFactory
func(*Namespace)` was deleted by that PR. `Options.Adapter` carries the factory (default: the memory adapter). `NewServer`
creates no namespace, `/` included; a CONNECT to one the application has not created is
unknown. In tests *at once* means within 100 ms. 2.3S implements the server side and
owns its root test; 4b reproduces the broker cases.

- *Names:* `""` is `/`, and a name without a leading slash gets one, as in `io.of()` of
  socket.io 4.8.4. Nothing else is changed: `//a` stays `//a`.
- *Creation:* a namespace is created only by `Server.Namespace` and registered only when
  the factory returned it. A CONNECT never creates one, except through a rule of 2.3F
  *Dynamic namespaces*, which defines how it waits: a CONNECT to a namespace that is
  not registered, including one being created, is rejected as unknown. One call decides in this order: (1) once shutdown has begun it returns
  an error matching `ErrNamespaceClosed`, also for a registered namespace, and calls no
  factory; (2) a registered namespace is returned without calling the factory; (3) a
  creation in progress is waited for, and its namespace or error returned; (4) otherwise
  the server calls `AdapterFactory` outside every lock that packet dispatch reads. Steps
  (1) and (2) ignore `ctx`; a `ctx` already done at (3) or (4) returns its error at
  once, and at (4) calls no factory. An error returned after shutdown began also matches
  `ctx.Err()` when the caller's `ctx` had ended. On a factory error nothing is
  registered, the call returns the error wrapped with `%w` and naming the namespace, and
  a later call calls the factory again. The factory context is the server's. The call's
  `ctx` bounds only its caller's wait: when it ends first, the call returns an error
  matching `ctx.Err()` and the creation goes on. A creation outlives its callers: when
  none is left and shutdown has not begun, a successful result is still registered (the
  next call returns it by step 2) and is closed by `Shutdown` or `Close` like any other,
  so an abandoned creation leaks nothing. A broker adapter returns only after the broker
  it is connected to confirmed its subscriptions, or with an error within a bound it
  documents as an option, leaving nothing of its own open. That is all the confirmation
  proves: one Redis master covers every peer, but a NATS flush does not show that other
  servers of a cluster, gateway or leafnode link have the interest, so a peer's
  broadcast right after construction can be missed there (4b `adapters/nats`).
- *Registration in the factory:* a factory may register middleware, the callbacks of 2.3 and
  handlers on the namespace it receives. They are in force for the first CONNECT, because
  the namespace accepts one only after its factory returned, and they are gone with the
  namespace when the factory fails. Registering neither calls `Server.Namespace` nor sends:
  a factory does not call `Server.Namespace` for the name it builds, which would wait for
  itself, and does not broadcast on the namespace before it returned, because the namespace
  has no adapter until then: `EmitTo` returns an error and sends nothing. SC and S1b accept the registrations on a namespace that is not
  registered yet; `admin.Instrument` (Stage 5) uses it.
- *Shutdown:* `Shutdown` and `Close` cancel the factory context when they begin;
  `Shutdown` waits for factory calls in progress, callers or not, until its deadline,
  `Close` does not wait. The server decides between registering and closing a returned
  adapter under the lock that sets the shutdown flag. A creation whose factory returns
  after either has begun returns an error
  matching `ErrNamespaceClosed` whatever the factory returns: the server closes a
  returned adapter exactly once (before the call returns when a caller waits) and wraps
  a factory error alongside with a second `%w`. The cancellation also reaches built
  adapters while the drain still broadcasts, so the factory context bounds only the
  factory call: an adapter derives no lifetime from it, stops any `context.AfterFunc` on
  it before returning, and lives until `Adapter.Close`.
- *Restoring:* a broker adapter is restoring from the moment it observes the loss of
  a subscription (a receive or connection error) until the broker confirms the new
  one; before it observes the loss, queries can undercount without an error, an
  accepted gap like the disconnect gaps above.
- *Queries:* cluster queries (`Sockets`, `FetchSockets`) count local sockets locally, never through the broker,
  and wait only for the peers expected to answer. With none expected they return the
  local data and a nil error at once; while restoring, or when the expected peers
  cannot be determined, the local data and an error at once.

### 2.3 Socket.IO v5 and the generic API

Parser work starts at G2; server/client runtime starts after 2B. Exit: typed
Go/Node interoperability, 2.0 lifecycle tests and dispatch benchmark baseline.

- `parser`: CONNECT payload, CONNECT_ERROR object, marker interface instead of
  `Type().Name()=="Buffer"`, `Packet` value type with lazily decoded args. The 2.0
  skeleton froze the value forms `Packet`, `Arguments`, `BinaryValue` and
  `ArgumentCodec[T]`; 2.3P added the bounded `Encode`, `Decode` and `Assembler`,
  placeholder validation, wire errors and the `JSON[T]` argument codec beside them, and
  2.3S binds a codec to a descriptor, both without changing the frozen declarations. A
  value passed to a callee is borrowed for the call; a returned value is owned by the
  caller. 2.3P is on `master` and unreleased (the M3 tags release it). The
  sessions of S1a map `socketio.Options` to `parser.Limits` (`MaxEventBytes`,
  `MaxAttachments`, `AttachmentTimeout`), arm a timer on `Assembler.Deadline` and translate
  the parser errors into `ErrMessageTooLarge`, `ErrTooManyAttachments` and the `parse error`
  close. What 2.3S still does with it: allocate acknowledgement IDs, and build `Args2` and
  the typed ack convention from `JSON[T]`, `Concat` and `Slice`.
- New model `Server → Namespace → Socket` replacing `conn`/`namespaceConn`. Explicit
  CONNECT for `/`. Each `Socket` owns a `context.Context` cancelled on disconnect.
- Generics-first public API; reflection-based `OnEvent(string, interface{})` is
  removed:

```go
var Message = socketio.NewEvent[ChatMessage]("message")
var Send    = socketio.NewAckEvent[ChatMessage, Receipt]("send")

Message.Handle(nsp, func(ctx context.Context, s *socketio.Socket, m ChatMessage) error { ... })
Send.Handle(nsp, func(ctx context.Context, s *socketio.Socket, m ChatMessage) (Receipt, error) { ... })

Message.Emit(ctx, s, ChatMessage{...}) // error; s implements Endpoint
r, err := Send.EmitWithAck(ctx, s, ChatMessage{...})
result, err := Message.EmitTo(ctx, nsp.To("room").Except(s.ID()), ChatMessage{...})

nsp.Use(socketio.Auth[Credentials](func(ctx context.Context, s *socketio.Socket, c Credentials) error { ... }))
nsp.OnRaw(func(ctx context.Context, s *socketio.Socket, e socketio.RawEvent) error { ... })
```

- Handler errors are returned, not panicked; `Handle` returns an error on duplicate
  registration; sentinel errors (`ErrNamespaceClosed`, `ErrAckTimeout`,
  `ErrWriteBufferFull`, `ErrSocketClosed`) work with `errors.Is`. `ErrAckTimeout` is
  driven by `socketio.Options.AckTimeout` (default 30 s); every pending ack ends on
  disconnect with `ErrSocketClosed`, so each emit-with-ack has exactly one outcome.
  Caller cancellation preserves `context.Canceled`/`context.DeadlineExceeded` through
  `errors.Is`; the library's own timer returns `ErrAckTimeout`.
- **Wire contract.** Ordinary `T` (including a struct or slice) is one positional
  JSON argument; the one exception is `struct{}`, which is no argument, as a payload `T`
  and as a result `R` (*v1 continuity*, *Events without a payload*). `Args2[A, B]` expands
  to exactly two positional arguments; it is not one JSON array. Descriptors carry typed encode/decode functions; dispatch itself
  never reflects over handlers. `socketio.Binary` uses standard binary placeholders
  and attachments, including nested fields, slices and maps handled by `parser`.
  Encode/copy payload and binary bytes before `Emit` returns, so later application
  mutation cannot change a queued message. The raw escape hatch exposes positional
  `json.RawMessage` args, attachments and an explicit raw ack responder without
  imposing a typed schema; it supports standard Node/admin event contracts.
- **Typed ack errors.** `AckEvent` uses a documented application-level error-first
  convention: success `[null, ...resultArgs]`, failure `[{"code": "...", "message":
  "..."}]`. This is ordinary Socket.IO ACK data, not a new protocol packet. Node
  callbacks use `(err, result)` (or multiple result arguments for `Args2`), and with
  `timeout()` one leading argument more: `(timeoutErr, err, result)`. The promise of Node's
  `emitWithAck()` resolves with the first ACK argument only: `null` for every success, so
  the result is lost, and the envelope, without rejecting, for a failure. An event that
  Node peers send with `emitWithAck()` uses `PlainAck` (*Plain acknowledgements*). Raw ack
  handlers can interoperate with other application conventions. Known public errors
  have explicit codes: `type AckError struct{ Code, Message string }`, whose pointer is an
  error, is both sides of the envelope. A handler error that matches `*AckError` with
  `errors.As` and has a non-empty `Code` is answered with its code and message, or with
  `internal_error` when these are over a limit of `Options`, and
  `EmitWithAck` returns the envelope it receives as an `*AckError`; the godoc says that a
  handler returning the error of its own `EmitWithAck` with `%w` passes it on. Every other
  handler error exposes `internal_error` with a
  generic message and logs the original error. Unknown events without a raw handler
  and typed decode failures produce `unknown_event`/`invalid_payload` when an ack
  was requested; with or without an ack they reach the `OnError` handler (*v1 continuity*
  below) or, without one, the log; malformed protocol envelopes
  close with `parse error`. For valid known events, server and client use this table:

  | Descriptor | Incoming ACK ID | Handler and response |
  | --- | --- | --- |
  | `Event[T]` | absent | run handler; errors go to `OnError` or, without one, the log |
  | `Event[T]` | present | run handler; reply `[null]` on success or the typed error envelope; errors also go to `OnError` or the log |
  | `AckEvent[T, R]` | absent | run handler, discard result without encoding it; errors go to `OnError` or, without one, the log |
  | `AckEvent[T, R]` | present | run handler; reply using the typed ack convention above; errors also go to `OnError` or the log |

  Tests cover all four combinations with success/error, both Go/Node directions and
  binary ACKs; responses are queued at most once and only when an ACK ID is present. A
  descriptor returned by `PlainAck` (*v1 continuity*) replies to a successful handler in
  the plain v1 form instead.
- **Resource limits.** `socketio.Options` implements separate count and byte budgets:
  outbound queue 1024 complete message groups / 8 MiB, handler queue 1024 events / 8 MiB,
  128 pending acks per socket, at most 64 binary attachments and 1 MiB reconstructed
  event size, with 10 s attachment assembly timeout. All are configurable. The nesting of the
  JSON is limited to 64 levels, the array of the event or acknowledgement included; this limit is
  fixed (`parser.DefaultMaxDepth`) and has no option. Queued
  attachments count toward byte budgets. The handler queue grows on demand, so an idle
  socket holds no memory for its limit.
  Pending-ack saturation rejects the new
  emit with `ErrTooManyPendingAcks`; an overflow of the outbound or the handler queue closes
  the session without a DISCONNECT, with it the sockets of its other namespaces, completes
  pending operations and reports the
  reason once, however many senders meet the full queue. A Node client reconnects after that
  lost transport (*Disconnect reasons*) and never after a DISCONNECT. User code that outlives
  its socket is bounded as well: an ended socket counts while user code of its worker (a
  handler, `OnError` or `OnDisconnect`) has not returned, at most 64 ended sockets of a
  session count at a time, and a socket that ends above that closes the session as a handler
  queue overflow does, with `handler queue full`. With the slots of *CONNECT tasks*, the user
  code of one session is thus bounded by its connected sockets, one per namespace, 65 ended
  ones and `MaxConcurrentConnects` tasks. Outbound limits apply across all
  namespaces sharing a transport.
  A group takes one of the 1024 places until the writer takes it, and its bytes count until it is
  written, so everything emitted within one poll round trip has to fit; Node has no limit here.
  With 1024 groups, bursts of 500 and of 1000 emits closed
  0 of 20 sessions on polling and on websocket at round trips of 0, 20 and 100 ms, and
  bursts of 1100 over polling closed 19 of 20 at 20 ms and 10 of 20 at 100 ms. The byte
  budget is the memory bound. A packet that waits behind the CONNECT ack counts from its
  submission. The DISCONNECT the server sends is queued past a
  full queue: it is small, and there is at most one per CONNECT.
  Events of a client can arrive faster than handlers run, also when these return at once.
  With 64 events in the handler queue nearly every burst of 500 events from a Node client
  closed its session; with 1024, bursts of 500 and of 1000 events with an acknowledgement
  closed 0 of 20 sessions each on websocket, on polling and with the upgrade, and bursts of
  2000 closed 5, 13 and 8 of 20 (Linux, 2 CPUs). The reader cannot wait for room instead,
  because it runs the heartbeat. The byte budget is the memory bound here too. What it does
  not count is about 130 bytes per event and up to 3 KB for one with 64 attachments: 1024
  events of 7 bytes hold 0.14 MB, 1024 that fill the 8 MiB hold 8.5 MB, and 1024 with 64
  attachments of one byte hold 2.5 MB for 0.07 MB counted.
  The event whose handler runs is outside this budget. The runtime then holds neither the
  packet nor its split arguments, so what it costs is what the handler got: of an event of
  1 MiB nothing for `Event[struct{}]`, 1.0 MB for a string, 4.3 MB for a `[]int`, 17 MB for
  the arguments of `OnRaw` and 23 MB for a list of empty objects as `any`
  (`BenchmarkRunningEvent`). A slice of a larger type can take more. The ended sockets
  multiply it: 65 such handlers of one session that ignore their context hold more than 1 GB.
  `MaxEventBytes` and handlers that return at the end of their context are the bounds; there
  is no option for the decoded size.
  One polling response carries whole groups up to an encoded body, type bytes, base64 and
  separators included, of 1 MiB less 1 KiB for control packets: `payload.DefaultMaxPayload`
  is what the Go polling client reads by default. The rest waits for the next poll. A single
  larger group goes alone; its client needs a larger `MaxPayload`. Websocket sends one
  message at a time.
  The reader of 2.3S and 2.3C is the one reader of 2.0: it keeps calling
  `engineio.Conn.NextReader`, closes each reader before the next call, never runs user
  code inline and never blocks on a full handler queue; a full queue is an overflow
  under the policy above. Its tests show heartbeat progress while handlers block.
  Add fuzz/regression tests for invalid placeholders, incomplete binary messages,
  argument arity and limits; verify memory remains bounded with a stalled peer.
  Returned errors distinguish oversized messages, too many attachments and queue
  saturation. A message that the engine cannot carry is refused with `ErrMessageTooLarge` as
  one over `MaxEventBytes` is, and its session stays open: `Server.encode` checks the envelope
  with its type byte and each attachment against `Engine.MaxPayload`, whatever the transport
  of the session, for a broadcast too (S1b). When it is zero, the `MaxPayload` of the
  `websocket.Transport` that the engine uses applies, 1 MiB by default: the last one in
  `Engine.Transports`, or `websocket.Default` when the list is empty. Both defaults stay;
  a raised `maxHttpBufferSize` of Node becomes `Engine.MaxPayload` and `MaxEventBytes`
  together, and above 8 MiB `HandlerQueueBytes` and `OutboundQueueBytes` too, because a message
  larger than an empty queue overflows it. Document every limit's option name, unit, default and zero-value
  semantics in the 2.0 API fixture; zero selects the bounded default, not unlimited. The
  option names are `OutboundQueueGroups`, `OutboundQueueBytes`, `HandlerQueueEvents`,
  `HandlerQueueBytes`, `MaxPendingAcks`, `MaxAttachments`, `MaxEventBytes`,
  `AttachmentTimeout`, `MaxConcurrentConnects` and `ConnectTimeout`, with `AckTimeout`
  above; G2 froze them.
- **CONNECT tasks.** Each CONNECT to a registered namespace is one task: the middleware,
  `OnConnect`, the answer, `OnError` and, for a socket that ends before its CONNECT ack,
  `OnDisconnect` (*Callbacks*). The `*Socket` is created when the task starts; a CONNECT that
  waits has none. Per Engine.IO session at most `MaxConcurrentConnects` (4) tasks hold a slot.
  Further CONNECTs wait in order of arrival, at most 64, and the `auth` payloads of the
  waiting CONNECTs and of the tasks that have not ended together stay within
  `HandlerQueueBytes`; one above either bound is refused with CONNECT_ERROR. The reader
  never waits for a task. A task
  keeps its slot until its callbacks actually returned, even after it ended, so
  non-cooperative callbacks cannot cause unbounded task creation; the CONNECTs behind four
  such callbacks wait for them. `ConnectTimeout` (10 s) bounds both parts: a task counts it
  from its start, and a CONNECT that has not started within `ConnectTimeout` of its arrival
  closes the session with `handler queue full`, so that its client reconnects on a new
  session. A CONNECT therefore gets its CONNECT ack or CONNECT_ERROR, or its session closes,
  within twice `ConnectTimeout` of its arrival, also when callbacks ignore their context,
  unless a later CONNECT or DISCONNECT of its client ended it first. The godoc of
  `MaxConcurrentConnects` says that it has to fit the namespaces a client opens at once and
  the time of their middleware. Test ping/ACK progress during auth saturation.
  - *End of a task.* A task ends with its answer: the CONNECT ack, or a CONNECT_ERROR for a
    rejection, for a recorded `Disconnect` or `Close` (*Choices of the runtime*) or at the
    deadline. It ends *without an answer* when a CONNECT or a DISCONNECT for its namespace
    arrives, or when its session is lost, drains (2.0) or closes. Every end but the CONNECT
    ack ends the socket at once: its context is cancelled, it leaves the adapter, its
    reservation is released and its `auth` no longer counts. A namespace is *pending* while
    its CONNECT waits or its task has not ended; after the end it is free, although callbacks
    of the task may still run, and they keep the slot and nothing else. After the end no
    further callback of the task starts, except the `OnError` and `OnDisconnect` that
    *Callbacks* gives to the return of a running `OnConnect`, and nothing a callback returns
    later is sent to the client. Ending a CONNECT that waits runs no callback.
  - *Answer.* A task that starts reserves one group and 8 KiB plus the length of the
    namespace name in the outbound budgets, and every answer fits in that: the `message` of a
    CONNECT_ERROR is cut at a UTF-8 boundary to 1 KiB before JSON escaping, which makes at most
    6 KiB of it. An accepted emit therefore never overflows later. When the reservation fails,
    no middleware runs and the session closes as an outbound overflow. The outbound budgets
    have to hold the reservations of `MaxConcurrentConnects` tasks; the godoc of the options
    says so.
  - *Packets by state.* What a packet does follows from the state of its namespace on the
    session. A namespace that is not registered is always free, and a CONNECT to it is
    refused as unknown (2.2), except through a rule of 2.3F:

    | State of the namespace | CONNECT | DISCONNECT | EVENT, ACK |
    | --- | --- | --- | --- |
    | free: no socket and not pending | a new task: it starts, waits for a slot or is refused by a bound | the session closes with `parse error` | dropped with a DEBUG record; while the session has sent no CONNECT, it closes with `parse error`, as the specification demands |
    | pending | the pending one ends without an answer; then the new one is checked against both bounds as a waiting CONNECT. Accepted, it takes the place of a waiting one in the queue, or waits for the callbacks of the task it ended and takes over its slot | the pending one ends without an answer | dropped with a DEBUG record |
    | connected | the session closes with `parse error` | the socket ends with `client namespace disconnect` | dispatched |
    | any, while the session drains (2.0) | dropped | dropped | dropped |

    - *CONNECT for a pending namespace.* This is what `disconnect()` and `connect()` in a row
      need: Node's client sends no DISCONNECT for a CONNECT that is not answered yet. The
      newest `auth` is the one that is checked, and at most one CONNECT waits per namespace.
      The pending one ends first, also when the new one is then refused: its client has read
      a CONNECT_ERROR and ignores a later ack, so no socket may open for it. Node answers
      both CONNECTs and keeps two sockets.
    - *DISCONNECT, EVENT or ACK for a pending namespace.* Node closes the session for each of
      them; its client sends none before it has read the ack.
    - *Crossings.* A CONNECT for a pending namespace can cross the server's CONNECT_ERROR or
      DISCONNECT for the CONNECT before it, and a client that calls `disconnect()` during a
      pending CONNECT sends nothing. The server then has a socket whose ack the client ignores,
      as Node has: packets carry no identity of their CONNECT, so no rule can detect it. The
      next CONNECT of that client closes the session, which converges.
    - *CONNECT for a connected namespace.* A client that has already sent events after the
      first ack would lose them without notice if the socket were replaced; a closed session
      is visible and converges, because each namespace sends one CONNECT after the
      reconnection, unless the client calls `connect()` again in a `connect` handler: that
      loops, with Node too. `manager.socket("/b")` followed by `connect()` on an open manager
      sends two CONNECTs in a row. A namespace whose first task has not ended takes the second
      as a replacement. One that is already connected, as a namespace without callbacks is at
      once, closes the session: every namespace of that manager disconnects, reconnects and
      ends connected. Over websocket Node usually accepts both CONNECTs and keeps two sockets,
      and sometimes closes the session; over polling, where they arrive in one request, it
      closes it.
    - *DISCONNECT for a free namespace.* It closes the session, as in Node. It can cross the
      server's own DISCONNECT while a CONNECT of the same client follows it; that client
      ignores the ack of the CONNECT, and the server would keep a socket without a client. A
      socket that the server has begun to end and has not released yet counts as free here.
      An EVENT or ACK can cross the server's DISCONNECT in the same way and is only dropped,
      where Node closes the session.
    - *CONNECT_ERROR from a client.* Only a server sends it: it closes the session with
      `parse error` in every state but a drain, as in Node.
- **Disconnect reasons.** `OnDisconnect` and the 2.4 `Disconnect` hook get one of these;
  the `DisconnectReason...` constants name them. The first cause wins. The hook fires only for a
  socket whose CONNECT ack was queued, so that it pairs with a successful `ConnectEnd`; `OnDisconnect` also
  runs for some sockets without one (*Callbacks*). A client sees *a lost transport* as
  `transport close`, or as `transport error` on polling when no poll was waiting at the
  close, because its next poll is answered with HTTP 400.

  | Reason | Cause | Node's server reason | Node client sees |
  | --- | --- | --- | --- |
  | `transport close`, `transport error`, `ping timeout` | the Engine.IO session ended so; *End of a websocket connection* below says which of them a websocket connection gives. `transport error` also when a log handler or an Engine.IO hook ends the goroutine that reads or writes the connection with `runtime.Goexit` | the same | its own transport reason; it reconnects |
  | `parse error` | a malformed packet, an exceeded inbound limit, an expired `AttachmentTimeout`, a packet before the first CONNECT, a CONNECT for a connected namespace, a DISCONNECT for a free one or a CONNECT_ERROR from the client (*Packets by state*). `Engine.MaxPayload` applies before the inbound limits: a message over it gives `transport error` over websocket and `transport close` over polling, where the request gets HTTP 413 and the client closes | `forced close` for a malformed packet, for that CONNECT, for that DISCONNECT and for a CONNECT_ERROR; on polling with no poll waiting, `forced server close` for these three and, for a malformed packet, `forced close` when the next poll arrives; `transport error` for a message over the size limit; none for a session without a socket and for the attachment timeout, which Node does not have | a lost transport; it reconnects |
  | `client namespace disconnect` | a DISCONNECT from the peer; before the CONNECT ack also the CONNECT that ends a pending task | the same for a DISCONNECT after the ack; before it Node closes the session and reports nothing for this namespace, and it answers both CONNECTs | `io client disconnect` |
  | `server namespace disconnect` | `Socket.Disconnect` and `Socket.Close`, as Node's `disconnect(false)` and `disconnect(true)` | the same | `io server disconnect`; it does not reconnect |
  | `connect timeout` | `ConnectTimeout` expired while `OnConnect` ran | none, Node has no such limit | `connect_error`; it does not retry by itself |
  | `server shutting down` | `Server.Shutdown` and `Server.Close` | the same | a lost transport; it reconnects |
  | `write buffer full`, `handler queue full` | the overflow of that queue; `handler queue full` also for a socket that ends above the 64 ended ones whose worker still runs and for a CONNECT that waited `ConnectTimeout`. For every socket of the session; the Engine.IO reason is `forced close` | none, Node has no limit | a lost transport; it reconnects |

  *End of a websocket connection.* The Engine.IO reason is that of the Node server, on a
  session opened on websocket and after an upgrade, and the first cause wins.
  [V2_PROTOCOL](V2_PROTOCOL.md), *End of a websocket connection*, has the reason of each cause
  and the differences from Node.

- **Choices of the runtime** that the rules above leave open:

  | Question | Decision | Reason |
  | --- | --- | --- |
  | `Join` and `Leave` in a middleware | recorded, applied with the ID room once the middleware passed, forgotten on a rejection; `Rooms` is empty until then, where Node's `socket.rooms` shows the room at once | the socket stays in no room, and a middleware can place it |
  | `Disconnect` or `Close` during a CONNECT task, from any goroutine | recorded, returns nil and takes effect when the running callback returned or when the task ends, whichever is first; until then the socket works as before. After a middleware: no later callback starts and the client gets a CONNECT_ERROR with the message of `ErrSocketClosed`. After an `OnConnect` that returned nil: CONNECT ack, the accepted emits, DISCONNECT, then `OnDisconnect`. A callback that returned an error, or the deadline: the usual CONNECT_ERROR. An end without an answer: nothing is sent. In each case a recorded `Close` then drains and closes the session. On a socket that has ended, both calls return nil and do nothing | no accepted emit is lost, and a Node client sees `connect` and `io server disconnect` as with Node. In a Node middleware `disconnect()` does nothing |
  | when a namespace can be connected again | releasing it and queueing its DISCONNECT or CONNECT_ERROR are one step under the lock of the session; at the deadline of a task too, although its callback still runs: the task has ended, so a later CONNECT is a new one that waits for no callback. An end without an answer releases it under the same lock | a CONNECT the client sends on reading the packet is accepted, and no packet of the next socket precedes the farewell of the last one |
  | when the CONNECT slot is free | after the middleware, `OnConnect`, `OnError` and, for a socket that ended before its CONNECT ack, `OnDisconnect` of the task returned | all four are user code the slot bounds |
  | `ConnectTimeout` expires in a task | CONNECT_ERROR, not a closed session: only one namespace is concerned, and the application can call `connect()` again. Node has no limit for a middleware: it closes the transport after its `connectTimeout` when the session has joined no namespace. After a CONNECT_ERROR Node's client does not retry by itself | the other namespaces of the session go on |
  | `ConnectTimeout` expires in `OnConnect` | an `OnConnect` error: once `OnConnect` returned, `OnError` gets its error, or the context's error when it returned nil. After a nil return `OnDisconnect` follows with `connect timeout` | the application otherwise misses a rejection it caused, and keeps what `OnConnect` stored |
  | start of a queued event | the decision under the socket's lock; the first line of a handler decided earlier can run after `Disconnect` returned | nothing can stop a call that is already decided |
  | which handler runs | descriptors and `OnRaw` are looked up when the event starts, the three callbacks as in *Callbacks* | a handler may be registered on a live namespace |
  | session that joined no namespace | kept while its heartbeat lives, whether it sent no CONNECT, all were rejected or a middleware still runs; Node closes it after its `connectTimeout` of 45 s. Only a CONNECT that waits has a bound (*CONNECT tasks*) | the specification sets no limit, and one is an additive option |

  *Membership and data have one path.* The end of a socket, every room change and `SetData`
  each go through one internal function under the lock of the socket, and ending removes the
  membership in that same step. The order is socket lock, then the synchronization boundary of the
  server ([ADMIN_UI](ADMIN_UI.md#snapshot-and-live-updates)), then the lock of the adapter. S1a
  writes the end, S1b the room changes, S3 `SetData`; 5L-B wraps these functions with the
  boundary.

  *No application code under a lock.* Nothing of the application runs under the lock of a
  socket, the lock of a session or that boundary: no callback or handler, no codec, no
  `MarshalJSON`, no `Error` method of a returned error, no logger and no hook. The server
  takes what it needs under the lock and calls after it released it; `Snapshot` copies the
  reference to the stored data under the lock and encodes it afterwards. The exceptions are
  the four adapter methods of 2.2 and the observer callback of 5L, which run under these
  locks by their own rules: they neither block nor call back. A log handler runs under no
  lock but can run on the reader, as those of Engine.IO do, so the godoc of `Options` says
  that one that blocks delays the heartbeat. S3 tests the rule with a
  `MarshalJSON` that blocks and with one that calls its socket while an event arrives, and
  B1 repeats both with an observer registered.

  *Differences from Node* are recorded in V2_PROTOCOL by the stage that implements them:

  | Stage | Difference |
  | --- | --- |
  | S1a | an EVENT or ACK for a free namespace after a CONNECT, which is dropped; a CONNECT for a connected namespace, which Node usually accepts over websocket; no `connectTimeout`; the outbound limits; the depth of the JSON; the reasons for a message over `Engine.MaxPayload` over polling; a queue that a violation discards; the reason `parse error` where Node reports `forced close`, `forced server close`, `transport error` or none |
  | SC | `OnConnect` runs before the CONNECT ack and can reject, so the client's `connect` waits for it, an `EmitWithAck` awaited in it gets no answer and `OnDisconnect` can follow it without an ack; what a middleware sends, which the client gets after `connect` and not at all after a rejection, where Node's client emits it before `connect` in both cases; `Disconnect`, `Close` and `Join` in a middleware; at most 4 running and 64 waiting CONNECTs, and the session closed after a wait of `ConnectTimeout`; a pending CONNECT ended by a CONNECT or a DISCONNECT; `disconnect()` and `connect()` in a row on a connected namespace, for which Node often closes the session; `ConnectTimeout`, where Node closes a session that has joined no namespace; the length of a CONNECT_ERROR message |
  | S1b | the limit of the handler queue, which a burst of more than 1024 events can reach also with fast handlers, and of the ended sockets whose worker still runs; one handler of a socket at a time; the events that a client sends right before it leaves, which an idle server can lose; the acknowledgements that the server sends without a call of the handler |
  | S2 | what `emitWithAck()` and `timeout()` callers get in both acknowledgement conventions; the size of `data` in a CONNECT_ERROR |
  | S3 | the handshake `query` of engine.io before 6.6.5; the zone abbreviation in `time` |

- `BenchmarkEventDispatch` (root) is added with the new model, so stage 2.4 has a real
  baseline.
- Rewrite `Client` on the same generic API with websocket over `gobwas/ws`. This item delivers the v2 client; the v1 client is an independent implementation. Its names, callbacks and reconnection are fixed by *v1 continuity* below.
- 2.3S implements the server side of 2.2 *Readiness*. Its root test is
  `TestNamespaceReadiness`, with the subtests `R1` to `R9` below; the 2C-S join gate runs
  `go test -race -count=1 -json -run '^TestNamespaceReadiness$' .` and requires a pass
  event for each, none skipped. Each subtest (each variant of R2) builds its own server.
  The fake factory counts its calls, records its context and the time of each return, and
  returns a fake adapter that counts its `Close` calls. The *settled reading* is taken
  100 ms after the later of the factory's last return and the last `Close` or `Shutdown`
  return of the subtest; at it every adapter the factory returned has been closed exactly
  once, registered or not. A subtest states any earlier reading.
  - R1: a factory held until its context ends, then returning an adapter at once: `Close`
    during the call returns at once and the call's error matches `ErrNamespaceClosed`; the
    count is 1 when the call returns. A variant whose factory returns `ctx.Err()` instead
    returns an error that also matches `context.Canceled`.
  - R2: a factory returning an adapter 300 ms after its context ends, in two variants
    (the caller waits; every caller's `ctx` cancelled first), each ending the server in
    three runs of its own: `Shutdown` with a 1 s deadline does not return before the
    factory does, with a 20 ms deadline it returns before it, and `Close` returns before
    it. With the caller waiting, its call returns `ErrNamespaceClosed` only after the
    factory returned, and the count is then 1. With every caller gone, each call has
    returned an error matching its `ctx.Err()` at once, and the count read 100 ms after
    the end began is 0; the settled reading is 1.
  - R3: while `Shutdown` drains (a handler blocks it) and after `Close`, calls for a
    registered namespace, for an unregistered one and for one whose creation was started
    before and is still held (the test releases that factory last) return
    `ErrNamespaceClosed` at once with no further factory call; after `Close` a cancelled
    `ctx` also matches `context.Canceled`.
  - R4: a factory error comes back matching the error and naming the namespace; the next
    call calls the factory again.
  - R5: a done `ctx` returns the registered namespace; for an unregistered one it returns
    its error without calling the factory; while a creation is held, an already-cancelled
    `ctx` returns an error matching `context.Canceled` at once, the creation goes on and a
    later call with a live `ctx` returns its namespace after one factory call.
  - R6: eight concurrent creations of one namespace under `-race`, the factory held for
    100 ms, call it once and get the same namespace; the count is 0 before the test's
    `Close`.
  - R7: on a fresh server with no creating call, the factory count is 0 after `NewServer`
    and a CONNECT to `/` and to a never-created name is answered CONNECT_ERROR at once with
    the count still 0. While a creation is held, a CONNECT to its namespace is answered
    CONNECT_ERROR at once and calls no factory.
  - R8: with every caller's `ctx` cancelled while the factory is held, each call returns
    an error matching its `ctx.Err()` at once and the factory's context stays live; the
    factory then returns an adapter, the next call returns that namespace without a
    second factory call, and the count is 0 before the test's `Close`.
  - R9: a handler blocks the drain of `Shutdown` until the recorded factory context is
    done, then broadcasts to a room: the fake adapter receives that `Broadcast`, and its
    count, read in the handler right after the broadcast was delivered, is 0; the settled
    reading is 1.
- **v1 continuity.** No frozen declaration changes for v1 users ([API.md](API.md#frozen-contract)).
  The gap to v1 is closed additively by the declarations below, which keep v1 names where
  the v2 meaning allows, together with `docs/MIGRATION.md` (2.5D) and the migration tool
  (2.5M). A compatibility package with v1 signatures is not part of M3 and is reconsidered
  after M3. Each declaration lands with its API.md inventory row, a positive compile
  fixture and godoc; a value is carried by a type parameter, never by a bare `any` or
  `interface{}` (`TestFrozenContract` scans every root file); none adds a package-graph edge
  or imports `reflect`. Server side, 2.3S, in the root files listed under Stage 2:

  ```go
  func (n *Namespace) OnConnect(func(ctx context.Context, s *Socket) error) error
  func (n *Namespace) OnDisconnect(func(ctx context.Context, s *Socket, reason string)) error
  func (n *Namespace) OnError(func(ctx context.Context, s *Socket, err error)) error
  func (n *Namespace) RoomLen(ctx context.Context, room Room) (int, error)
  func (n *Namespace) Sockets(ctx context.Context, rooms ...Room) ([]SocketID, error)

  func (s *Socket) Context() context.Context
  func (s *Socket) Connected() bool
  func (s *Socket) Disconnect() error
  func (s *Socket) Close() error
  func (s *Socket) Handshake() Handshake
  func (s *Socket) RemoteHeader() http.Header
  func (s *Socket) RemoteAddr() net.Addr
  func (s *Socket) LocalAddr() net.Addr
  func (s *Socket) URL() url.URL
  func (s *Socket) To(rooms ...Room) BroadcastOperator
  func (s *Socket) Rooms() []Room
  func (s *Socket) LeaveAll() error

  type Handshake struct {
      Headers http.Header
      Time    time.Time
      Address string
      XDomain bool
      Secure  bool
      URL     url.URL
      Query   url.Values
      Auth    json.RawMessage
  }

  func SetData[T any](s *Socket, v T)
  func Data[T any](s *Socket) (T, bool)

  func (s *Server) Count() int

  func (e Event[T]) PlainAck() Event[T]
  func (e AckEvent[T, R]) PlainAck() AckEvent[T, R]
  ```

  - *Identity and connect order.* A namespace CONNECT creates one `*Socket`. Every middleware,
    `OnConnect`, event handler, `OnError` and `OnDisconnect` call for that connection
    receives the same pointer, so an application can key a map with it from `OnConnect` to
    `OnDisconnect`; a later CONNECT of the namespace, on the same session or another,
    creates a new one. The CONNECT task (*CONNECT tasks*: counted by
    `MaxConcurrentConnects`, bounded by `ConnectTimeout`, off the reader) runs the
    middleware in registration order, then `OnConnect`, then queues the CONNECT ack. A
    non-nil error from either is answered with a CONNECT_ERROR whose `message` is
    `err.Error()`, cut as *CONNECT tasks* says, as v1 rejects from `OnConnect`; Node's
    `connection` event cannot reject, so `Use` stays the Node-style gate. Node also sends
    `err.data`: an error that matches `type ConnectError struct { Message string; Data
    json.RawMessage }` (its pointer is an error, its text is `Message`) with `errors.As`
    adds its `Data` as `data`. `Data` that is not valid JSON, or that makes the answer
    larger than its reservation or than `Engine.MaxPayload`, is left out with a
    `socketio: unhandled error` record. When
    `ConnectTimeout` expires first, the CONNECT_ERROR is queued at the deadline with the
    message of the context's error, and a later return of the middleware or `OnConnect`
    sends nothing to the client (its slot is held until it returns, *CONNECT tasks*); what
    `OnConnect` returns then reaches `OnError` and `OnDisconnect` as *Choices of the runtime*
    says. Every end of a task but the CONNECT ack cancels `s.Context()` and removes the socket
    from the adapter (*CONNECT tasks*, *End of a task*).
  - *Adapter membership.* While the middleware runs, the socket is in no room: no broadcast
    selects it and `LocalSockets().Snapshot` reports it absent. Once the middleware has
    passed, it joins the room named by its ID before `OnConnect` runs, as a Node socket
    joins it before its `connection` handlers run. From then on, while its CONNECT ack is
    still pending, broadcasts, `Deliver` and `Snapshot`, and therefore `Sockets`, `RoomLen`
    and `FetchSockets`, see it and every room it joins; a rejection, or another end of the
    task before the ack, removes it. When the
    socket ends, it leaves every room, its ID room included, and `Snapshot` reports it
    absent, before `OnDisconnect` runs, as v1 does and as Node does before its `disconnect`
    event. Inside `OnDisconnect`, `Rooms` is empty, `RoomLen` and `Sockets` exclude the
    socket, `Leave` and `LeaveAll` return nil with no effect, `Join` returns an error
    matching `ErrSocketClosed`, and `To` still broadcasts to the namespace without it.
  - *Packets before the CONNECT ack.* From the creation of the `*Socket` until its CONNECT
    ack is queued, every packet queued on it from any goroutine (an emit, `SendPacket`,
    `RequestAck`, a broadcast or adapter `Deliver` that selects it through a room joined in
    `OnConnect`) waits behind the CONNECT ack in submission order, counts toward the
    outbound budgets and is written after the CONNECT packet. When the task ends in another
    way than the CONNECT ack, those packets are discarded, as a library close discards; an emit that already returned stays returned,
    and a pending `RequestAck` or `EmitWithAck` ends with `ErrSocketClosed`. An `EmitWithAck`
    awaited inside `OnConnect` cannot be answered before the CONNECT ack, so it ends at the
    deadline of the `OnConnect` context; the godoc says so.
  - *Contexts.* `Socket.Context()` exists from the creation of the `*Socket`, derives from the
    session context (2.0) and is cancelled once when the socket ends: a CONNECT task that
    ends in another way than the CONNECT ack (*End of a task*), a
    namespace DISCONNECT from either side, `Disconnect`, `Close`, the session's close, or
    the server's `Shutdown` or `Close`. `Connected()` reports `s.Context().Err() == nil`, so
    it is true inside middleware and `OnConnect` until the task ends. The `ctx` of middleware
    and `OnConnect` derives from `s.Context()` with the `ConnectTimeout` deadline and ends
    with the CONNECT task. The `ctx` of an event
    handler (descriptor or `OnRaw`) carries the values of `s.Context()` and the values of
    the context the 2.4 `EventStart` hooks return, without that context's deadline or
    cancellation, and is done exactly when `s.Context()` is done: it has no deadline of its
    own and is not cancelled when the handler returns, so work a handler starts may use it
    for the socket's lifetime. `OnDisconnect` gets the values of `s.Context()` without its
    cancellation (`context.WithoutCancel`); `OnError` gets the `ctx` of the operation that
    failed.
  - *Callbacks.* `OnConnect`, `OnDisconnect` and `OnError` each hold one handler per
    namespace: a second registration returns an error, as `Handle` does for a duplicate
    event, and a registration after `Shutdown` or `Close` began returns an error matching
    `ErrNamespaceClosed`. Each socket captures the three handlers when its CONNECT task
    starts, so a registration applies only to sockets whose CONNECT task starts after it
    returns; an `OnDisconnect` registered later is not called for sockets already connected.
    No callback runs on the reader. When a socket ends, events in its handler queue that
    have not started are discarded: no handler runs for them and no ACK reply is queued.
    `OnDisconnect` is the counterpart of `OnConnect`. It runs exactly once for each socket
    whose `OnConnect` returned nil and, on a namespace without `OnConnect`, for each socket
    whose CONNECT ack was queued, with the reason of what ended the socket (*Disconnect
    reasons*). For a socket whose ack was queued it runs on that socket's worker queue after
    the handler running at the end returned. A socket can end while its `OnConnect` runs
    (*End of a task*). When that `OnConnect` then returns nil, no ack is queued and
    `OnDisconnect` runs in the CONNECT task, after `OnError` in the deadline case, so that
    what `OnConnect` stored for the socket is always released; inside it the socket is as in
    every `OnDisconnect` (*Adapter membership*). `OnDisconnect` is not called when a
    middleware or `OnConnect` rejected the CONNECT, nor when the task ended before
    `OnConnect` started. `Server.Shutdown` waits, within its
    deadline, for the `OnDisconnect` calls of the sockets it ends, as v1 `Server.Close`
    waited for them, and for the middleware, `OnConnect`, `OnError` and `OnDisconnect` of the
    CONNECT tasks it ends; `Server.Close` waits for none of them. 2.3S amends the `Shutdown` godoc, in
    wording only, to state that wait. `OnError` runs on
    the socket's worker queue, or for an `OnConnect` error in the CONNECT task after the
    CONNECT_ERROR, if any, is queued, always with the socket concerned (never nil). It receives
    exactly the failures marked *yes* below, after any reply is queued; a failure it
    receives lowers its 2.4 record to at most DEBUG, and every other record stays WARN:

    | Failure | ACK ID | Reply | `OnError` | 2.4 record |
    | --- | --- | --- | --- | --- |
    | handler error (descriptor or `OnRaw`) | absent | none | yes | `socketio: handler error` |
    | handler error | present | the error envelope (*Typed ack errors*) | yes | `socketio: handler error` |
    | decode failure of a known event | absent | none | yes | `socketio: unhandled error` |
    | decode failure of a known event | present | `invalid_payload` envelope | yes | `socketio: unhandled error` |
    | unknown event without `OnRaw` | absent | none | yes | `socketio: unhandled error` |
    | unknown event without `OnRaw` | present | `unknown_event` envelope | yes | `socketio: unhandled error` |
    | a handler result that cannot be encoded | present | `internal_error` envelope | yes | `socketio: unhandled error` |
    | `OnConnect` error | n/a | CONNECT_ERROR | yes | none |
    | `OnConnect` error of a task that ended without an answer | n/a | none | no when it matches the error or the cause of the task's context, else yes | none |
    | `OnConnect` that returns after its deadline | n/a | none; the CONNECT_ERROR was queued at the deadline | yes: its error, or the context's error when it returned nil | none |
    | middleware rejection | n/a | CONNECT_ERROR | no | none |
    | an error returned to its caller (an emit's encoding error, `ErrTooManyPendingAcks`, an ack timeout) | n/a | none | no | none; the caller has it |
    | outbound or handler queue overflow, and the two other causes of `handler queue full` | n/a | the session closes | no; `OnDisconnect` gets the reason | `socketio: unhandled error` |
    | `Data` that cannot be encoded (*Data*) | n/a | none | no | `socketio: unhandled error` |
    | `Data` of a `ConnectError` that is left out | n/a | CONNECT_ERROR without `data` | no | `socketio: unhandled error` |
    | CONNECT to an unknown namespace, or one that a bound of *CONNECT tasks* refuses | n/a | CONNECT_ERROR | no (no socket) | `socketio: unhandled error` |
    | a packet that closes the session with `parse error` | n/a | the session closes | no; `OnDisconnect` gets the reason | `socketio: unhandled error` |
    | a queued message that the transport refuses, such as one over a limit that only a transport of the application knows | n/a | the session closes with `transport error` | no; `OnDisconnect` gets the reason | `socketio: unhandled error` |

    A record of a decode failure has the event, the position and the Go type and no text of
    the decoder, which can quote a value of the payload; so has the record of a handler that
    returns the decode error of its own `EmitWithAck`. `OnError` gets the whole error. A
    callback that ends its goroutine with `runtime.Goexit` has failed: `OnError` gets an error
    for it, and one that does so in `OnError` hinders neither the worker nor the slot.

    The client `OnError` (2.3C) receives the same rows for its own handlers, plus a
    CONNECT_ERROR from the server; the end of a session is not an error on either side.
  - *Accessors.* `Disconnect` ends this namespace socket with a DISCONNECT; `Close` sends a
    DISCONNECT for every namespace socket of its Engine.IO session and closes the session,
    as v1 `Conn.Close` does. Both are application closes: before they return, except during
    a CONNECT task (*Choices of the runtime*), they cancel
    the `Context()` of every socket they end and remove it from the adapter, so
    `Connected()` is false right after; they do not wait for the drain, which continues as
    2.0 states, nor for `OnDisconnect`, which runs after the running handler returned (the
    socket's queued events are discarded, *Callbacks*), so a call from a handler cannot
    deadlock. Both are idempotent and return nil once the socket
    has ended. `Server.Shutdown` and `Server.Close` send no namespace DISCONNECT: they end
    each session at the transport, as v1 `Server.Close` and Node's `server.close()` do, so
    a client that reconnects after a lost session (2.3C, Node) reconnects to a restarted
    server.
    `Handshake` returns an owned copy: `Headers` of the handshake request, with `Host` set
    from the request's `Host` field, where `net/http` keeps it, `Time` of the
    socket's creation, `Address` the request's remote address with its port, `XDomain` a
    non-empty `Origin`, `Secure` TLS, `URL` the handshake URL (unchanged by an upgrade),
    `Query` its query (a Socket.IO 5 CONNECT carries none), and `Auth` the CONNECT auth
    payload of this namespace (nil without one). It is the application's own data and is
    not redacted; the local `RemoteSocket.Handshake` snapshot is produced from it with
    Node's key names and value forms and passes through `RedactHandshake` (2.2): `headers`
    an object of lower-case names with string values, `host` included, repeated values
    joined as Node's `IncomingMessage.headers` joins them (`set-cookie` alone is an array
    of strings, as in Node); `time` `Time` in the server's local zone in the
    form of JavaScript's `Date.prototype.toString`, `Mon Jan 02 2006 15:04:05 GMT-0700`
    followed by the zone in parentheses (Go's abbreviation where Node writes the long name);
    `address` the remote IP without the port, as Node's `remoteAddress`; `xdomain` and
    `secure` booleans; `issued` `Time` in Unix milliseconds, a number; `url` the request
    target as received, path and query (Node's `req.url`), not an absolute URL; `query` an
    object of the handshake query with string values, of a repeated key the last value, as
    engine.io builds it from 6.6.5 on (6.6.4 gives an array of strings); every value stays
    readable in `url` and in `Handshake.Query`; `auth` omitted by `RedactHandshake`.
    `RemoteHeader` and `URL`
    return copies of those fields; `RemoteAddr` and `LocalAddr` are the addresses of the
    session's current transport connection. `To(rooms...)` is
    `n.To(rooms...).Except(s.ID())`: it excludes the sender, as v1 `Conn.To` does. `Rooms`
    returns an owned copy of `Adapter.SocketRooms(s.ID())`; `LeaveAll` leaves every room
    except the one named by the socket's ID.
  - *Data.* `SetData` stores the Go value, replacing the previous one; `Data[T]` returns it
    when it is a `T` (a type assertion; false when nothing is stored or the type differs).
    Both are safe for concurrent use. Nothing is copied or encoded when the value is
    stored: `LocalSockets().Snapshot` encodes it with `encoding/json` into
    `RemoteSocket.Data` on every call, on the caller's goroutine. The memory adapter uses
    `Snapshot` as the presence check of `Sockets` (2.2), so each `RoomLen`, `Sockets` and
    `FetchSockets` encodes the `Data` of every selected socket and runs its `MarshalJSON`;
    the godoc of `SetData` says so. `Snapshot` has no error result (frozen): for a value
    that cannot be encoded it returns the snapshot with nil `Data` and true, the memory
    adapter's `FetchSockets` returns that entry with a nil error, and the encoding error is
    logged as `socketio: unhandled error` (WARN, keys `sid`, `nsp`, `err`) once per stored
    value. The 2.2 rule that a producer returns the encodable entries with an error binds
    producers that encode `Data` themselves, such as a broker adapter encoding it for the
    wire, and not producers that pass `Snapshot` output through, as the memory adapter's
    `FetchSockets` does. 2.3S amends the `RemoteSocket` godoc, in wording only with the
    declaration unchanged, to say that a nil `Data` in a local snapshot may also mean an
    encoding failure, which is logged. A value the application
    mutates after `SetData` (a pointer, as v1 `SetContext` users keep) must therefore be safe
    to encode concurrently, for example through its own `MarshalJSON` under its lock. v1's
    `Conn.Context()` user value maps to `Data`; `Socket.Context()` is the lifecycle context.
  - *Counts.* `RoomLen` is the number of IDs `Adapter.Sockets(ctx, []Room{room})` returns,
    and `Sockets` returns `Adapter.Sockets(ctx, rooms)`: the union of the rooms, every
    socket of the namespace when none is given. Both are cluster-wide and follow the
    partial-data rule of 2.2. `Server.Count` is the number of Engine.IO sessions of the
    server open at the call (handshake accepted, not yet closed) on every transport; it
    does not count namespace sockets.
  - *Events without a payload.* A descriptor whose payload type `T` is `struct{}` carries
    no argument: the default codec 2.3S binds to it encodes `struct{}{}` as an empty
    argument list, so its `Emit` sends `["name"]`, and decodes any argument list by
    ignoring it, as a v1 handler without payload parameters ignores the arguments it
    receives. The same holds for a result type `R` of `struct{}`: its success reply is
    `[null]` under the error-first convention, the reply of an `Event` with an ACK ID, and
    `[]` under `PlainAck`, and `EmitWithAck` ignores the result arguments of a success
    reply. Every other `T` keeps the arity of its codec: `parser.JSON` requires exactly
    one argument and `Args2` two, where v1 zero-filled a missing argument and ignored extra
    ones. The client makes one exception, for the offset of a server with connection state
    recovery (*Offset argument* below).
  - *Plain acknowledgements.* `PlainAck` returns a copy of the descriptor, same name and
    types, whose acknowledgement keeps the wire of a v1 untyped handler. On success an
    `AckEvent` replies with its result arguments alone (`[r]`, two arguments for `Args2`)
    and an `Event` with an ACK ID replies `[]`, an ACK without arguments as a v1 handler
    without a return value sends. On failure it replies as v1 does for a type mismatch with
    an ACK ID: the one-argument error envelope of the typed convention, `[{"code":
    "invalid_payload", "message": ...}]` for a decode failure and the typed codes for a
    handler error (`internal_error` for an unexpected one). A Node caller's `(value) => ...`
    callback thus receives the result on success and the envelope object on failure;
    `timeout()` puts its own error before either, and the promise of `emitWithAck()`
    resolves with the first result argument or with the envelope: it never rejects for an
    envelope, so the caller tests for `code`. `EmitWithAck` of a plain descriptor, on server
    and client, reads a reply of exactly one argument that is a JSON object whose only
    members are the strings `code` and `message` as that error (the error value the
    error-first descriptor returns for the same envelope) and any other reply as the result;
    a result type whose JSON form is such an object cannot be told apart, and its godoc
    directs it to the error-first convention, which stays the default and the one every v2
    example uses.

  Client side, 2.3C, in `client/`. The rules are for a client with one namespace; 2.3F
  *Several namespaces on one connection* adds others and says what changes with them:

  ```go
  func New(addr string, opts ...Option) (*Client, error)
  func (c *Client) Connect(ctx context.Context) error
  func (c *Client) Close() error
  func (c *Client) ID() socketio.SocketID // "" while not connected
  func (c *Client) Connected() bool
  func (c *Client) OnConnect(func(ctx context.Context, cl *Client) error)
  func (c *Client) OnDisconnect(func(ctx context.Context, cl *Client, reason string))
  func (c *Client) OnError(func(ctx context.Context, cl *Client, err error))
  func (c *Client) OnReconnectAttempt(func(attempt int))
  func (c *Client) OnReconnect(func(attempt int))
  func (c *Client) OnReconnectError(func(err error))
  func (c *Client) OnReconnectFailed(func())
  ```

  - *Names.* The options keep the v1 names: `WithPath`, `WithQuery`, `WithHeader`,
    `WithTimeout`, `WithWriteBufferSize`, `WithCloseTimeout`, `WithLogger`,
    `WithTransports`, `WithMaxMessageSize`, `WithReconnection`, `WithReconnectionAttempts`,
    `WithReconnectionDelay`, `WithReconnectionDelayMax` and `WithRandomizationFactor`, plus
    `WithAuth(json.RawMessage)`, the CONNECT auth payload sent on every CONNECT,
    reconnections included. Their parameter types follow the v2 packages: `WithTransports`
    takes v2 `transport.Transport` values, and the others keep their v1 types.
    `WithPerMessageDeflate` is not provided (*Out of scope*). Each option keeps its v1
    meaning and default, and its godoc names the v2 setting it controls, with these
    differences: `WithTimeout` bounds the whole dial up to the Engine.IO OPEN, and in `Connect`
    the wait for the CONNECT ack with it, zero meaning
    20 s and a negative value no bound, as in v1, and the dialer's per-transport
    `HandshakeTimeout` (default 10 s, 2.1) applies within it; `WithCloseTimeout` bounds the
    drain of `Close`, but 2.0 bounds an application close by the session ping timeout, so
    the smaller of the two applies and zero selects the ping timeout, not v1's one minute.
    `WithMaxMessageSize` sets the transports' `MaxPayload`, 1 MiB by default as in v1, and
    `WithWriteBufferSize` the outbound group budget, which counts what waits to be written as
    `OutboundQueueGroups` does (2.3): the message that the client is writing takes no place, and
    its bytes count until its write has returned. Its default is that of
    `Options.OutboundQueueGroups`, 1024, where v1 has 64: what was emitted without a connection
    counts together with what `OnConnect` emits, and one group too many then ends the session and
    discards all of them. `WithMaxMessageSize` is also the
    `MaxEventBytes` of the client, and a value above 8 MiB raises its outbound and handler byte
    budgets with it. The other limits are the defaults of `socketio.Options` and have no option.
    `WithTransports` takes the list in v1's order, polling before websocket. V1 opens the first
    transport and upgrades to a later one; the v2 dialer has no upgrade: it dials the last one, and
    the ones before it when that fails, so a session starts and stays on the transport to which v1
    upgrades. `New` refuses an empty address with `ErrEmptyAddr`, as v1, and a `WithAuth`
    that is no JSON object or is over the message limit, with an error that does not quote it,
    and a list of transports that is empty or has a nil.
    The path of `addr` selects the namespace, as in v1. `*Client` implements
    `socketio.ClientRegistration`, so `HandleClient`, `Emit`, `EmitWithAck` and plain
    descriptors work on it; v1's untyped
    `Emit` and `OnEvent` map to descriptors.
  - *Connect.* `Connect(ctx)` dials, sends the CONNECT and returns nil once the CONNECT ack
    arrived, where v1 returned once the CONNECT was queued; `OnConnect` runs after that,
    concurrently with the caller. `ctx` and `WithTimeout` bound the dial and the wait for
    the ack, whichever ends first, the second with v1's `ErrConnectTimeout`; cancelling `ctx`
    after `Connect` returned has no effect. `WithTimeout` counts from the start of each call. An
    attempt that several calls share goes on while one of them waits; when the last one leaves, it ends as a failed first dial does. A session
    that is lost before the first CONNECT ack, or a DISCONNECT that comes in its place, is a
    failed attempt too: the error matches `ErrSocketClosed`.
    A CONNECT_ERROR is returned as a `*socketio.ConnectError` with the server's `message` and
    `data`, and
    `OnError` receives it too; the client then closes as `Close` does: its session ends,
    emits queued for it are discarded with their pending acks ending in `ErrSocketClosed`,
    and no reconnection starts. A failed first dial returns its error and starts no
    reconnection, as in v1 (Node's client retries it). `Connect` on a connected client
    returns nil without dialing, and concurrent calls share one attempt and its result.
    `Connect` during a reconnection, in a backoff or a dial, neither dials nor shortens the
    backoff, as Node's `socket.connect()` does nothing while its manager reconnects: it
    waits for the loop and returns nil at the next CONNECT ack, the CONNECT_ERROR that ends
    the loop, an error matching `ErrSocketClosed` when `Close` or the attempt limit ends it,
    or the error of `ctx` when `ctx` ends first, which leaves the loop running. A call after
    `Close`, after a CONNECT_ERROR, after an `OnConnect` error or after `OnReconnectFailed`
    starts a new connection with the same options and callbacks, as in v1. It does not wait for
    a session that `Close` still drains, nor for a callback that still runs. From
    `OnReconnectAttempt`, `OnReconnect` and `OnReconnectError`, `Connect` waits for the loop that
    runs the callback, so it returns when its `ctx` ends; the godoc says so. `OnReconnectFailed`
    runs after the loop, so a `Connect` in it starts a new connection.
  - *Close.* `Close` is `Socket.Close` of the server for the client: it queues a DISCONNECT for a
    connected namespace, and none for one whose CONNECT is not answered, and ends the session once
    the queue is written or the bound of `WithCloseTimeout` passed. It returns before that and
    waits for no callback, handler or dial, so each of them can call it; `OnDisconnect` can run
    after it returned.
  - *Packets by state.* Node's client decides the same, except where a difference is named:

    | Packet | CONNECT not answered | connected | otherwise |
    | --- | --- | --- | --- |
    | CONNECT ack | connects; one without a `sid` ends the session with `parse error`, where Node's client reports `connect_error` and waits | dropped, where Node's client connects again | dropped |
    | CONNECT_ERROR | *Connect* and *Reconnection* | dropped, where Node's client emits `connect_error`, leaves the namespace and closes the connection with its last one, without `disconnect` | dropped |
    | DISCONNECT | the client ends without `OnDisconnect`, which Node's client calls | the client ends with `server namespace disconnect`, after the events that wait | dropped |
    | EVENT | waits for `OnConnect` as one after the ack; Node's client delivers it before `connect` | handled | dropped |
    | ACK | dropped, where Node's client completes an emit that waits for the CONNECT ack | completes its request, or is dropped | dropped |

    A packet for another namespace is dropped. A malformed packet and an exceeded limit of the
    Socket.IO layer end the session with `parse error`, a message over the limit of the transport
    with `transport error`, an overflow of the outbound or the handler queue with its reason
    (*Disconnect reasons*), and a message that the transport refuses with `transport error`; the
    client then reconnects.
  - *Callbacks.* They are setters, as in v1: a later call replaces the handler and nil
    removes it. `OnConnect` runs off the reader after the CONNECT ack, so `EmitWithAck`
    inside it completes; event handlers start only after it returned nil, and events
    received meanwhile wait in arrival order and are discarded when it fails; a non-nil
    error goes to `OnError` and closes the client as `Close` does, with no reconnection.
    Events that arrived before a DISCONNECT of the server or the loss of the session are handled,
    with a `ctx` that is done, before `OnDisconnect` runs, so an event that a server emits right
    before it disconnects a client is not lost; Node's client and v1 do the same, while the server
    discards such events. A write that fails does not end the session before that: over polling a
    server that ends the session answers a POST with an error beside its last answer to a poll, so
    the client handles the packets of the poll in flight first, for whose answer it waits 1 s at
    most, and a DISCONNECT among them is the end. Node's client ends at the failed POST and loses
    an answer that arrives after it. From that failure on the session sends nothing: the `ctx` of its
    connections is done, an emit waits for the next connection (*Reconnection*), and an answer to an
    event returns an error matching `ErrSocketClosed`, while `Connected` stays true until the end. `Close`, an `OnConnect` error and `handler queue full` discard them. The
    limits of the handler queue are those of the namespace, across its connections.
    `OnDisconnect` runs once per namespace connection that reached `OnConnect`, with a 2.4
    disconnect reason, `client namespace disconnect` after `Close`; it is not called after an
    `OnConnect` error, as the server does not
    call it for a rejected CONNECT. `OnError` receives what the server
    *Callbacks* table lists for the client. The `ctx` of `OnConnect`, `OnError` and the handlers
    is done when the namespace connection ends, as on the server, so `OnError` gets one that is
    done for a CONNECT_ERROR; `OnDisconnect` gets one that is not cancelled.
    The callbacks and handlers of a namespace run one at a time, also across a reconnection:
    `OnConnect` of the next connection starts after `OnDisconnect` of the last one returned. A
    connection that ended before its `OnConnect` started still gets both, as from Node's client,
    unless the next one is acknowledged first: then it gets neither and its events are discarded,
    so callbacks that block pile nothing up. A CONNECT_ERROR does not take them away. For the same
    reason a CONNECT_ERROR gets neither `OnError` nor a record when the next attempt is answered,
    with an ack or another CONNECT_ERROR, before it could start. An `OnConnect` error
    of a connection that was lost meanwhile, or whose session can send nothing any more, does not close the
    client: after the loss of the session a reconnection goes on, `OnDisconnect` does not run for it, and `OnError` gets
    the error unless it matches that of the
    `ctx` or `ErrSocketClosed`. On such a session the namespace stays connected until the session ends, and
    the events that still arrive for that connection are dropped and do not count in the handler queue. A CONNECT_ERROR and an `OnConnect` error have the record
    `socketio: unhandled error`, at DEBUG when `OnError` or a call of `Connect` gets the error and
    at WARN otherwise; a DISCONNECT in place of the ack of a reconnection has it at WARN. No
    record of the client has the error of a dial or of a transport, whose
    text can have the credentials of a URL: Engine.IO logs these redacted.
  - *Reconnection*, part of 2.3C by M3, with v1's options and defaults, which are those of
    Node's `socket.io-client` 4: on, unlimited attempts, delay 1 s, maximum 5 s,
    randomization 0.5. As in v1, a non-positive attempt limit means unlimited, a factor of
    0 selects the 0.5 default, and a negative factor or one above 1 disables jitter. After
    the loss of a session that reached the CONNECT ack, or that a reconnection opened, caused
    neither by `Close` nor by a server namespace DISCONNECT, the client waits and then dials,
    for attempts `n = 1, 2, ...`: the base delay is `delay·2^(n-1)`; with a factor `f` in
    (0, 1] one uniform sample chooses a deviation `floor(sample·f·base)` and whether it is
    subtracted or added, as v1
    and Node's `backo2` do; the result is then capped at the maximum, so no delay exceeds
    it. The growth saturates at the maximum for every `n`: it is computed without an
    integer shift that can overflow `time.Duration` (v1 grows a float and caps a NaN or
    infinite value), so a large `n` gives exactly the maximum and never a negative or zero
    delay. `OnReconnectAttempt(n)` runs before dial `n`, `OnReconnectError` after each failed
    dial, `OnReconnect(n)` after the engine opens and before CONNECT is sent, and
    `OnReconnectFailed` once after the failed dial that reaches the attempt limit; the
    numbers start at 1, as in v1. A dial that `WithTimeout` ends gives `ErrConnectTimeout` to
    `OnReconnectError`. These callbacks can run beside those of the namespace, which have their own
    goroutine. After a reconnection the CONNECT carries the `WithAuth`
    payload and `OnConnect` runs again with a new socket ID. A session that is lost before that
    ack starts the loop again at `n = 1`, as in Node; the wait for the ack has no bound of its own
    there, because the heartbeat ends a dead session. A CONNECT_ERROR answering a
    reconnection's CONNECT goes to `OnError`, is not retried and closes the client as
    `Close` does, as on the first `Connect`; `OnReconnectFailed` does not run for it.
    Pending acks end with `ErrSocketClosed` at the loss (2.0). An emit made while a
    connection is expected, before the first CONNECT ack or during reconnection, is queued
    within the outbound budget and sent after the next CONNECT ack, as v1 queues
    pre-connect events. So is an emit made on a session that can send nothing any more, from the
    failed write or POST until its end, as in Node; a volatile one is dropped, and what the lost
    session had taken before is not sent again. A DISCONNECT in the last poll, or a loss while
    reconnection is off, ends the client and discards these emits like the others. In all these
    cases an emit that would exceed that budget returns `ErrWriteBufferFull`
    and is not queued, and the client and the emits already queued stay as they are, since
    there is no session whose end would help. An emit whose `ctx` has ended returns the error of `ctx` and is
    not queued, so an `OnConnect` that passes its own `ctx` on queues nothing for the connection
    after its own, whose `OnConnect` sends the same. On a connected namespace whose session can
    send it ends the session with `write buffer
    full`. An `EmitWithAck` that ended while its emit was queued in this way is not sent, as in
    Node. The client is *ended* after `Close`, a CONNECT_ERROR, an
    `OnConnect` error, a failed first dial, `OnReconnectFailed`, a server namespace
    DISCONNECT, or the loss of a session while reconnection is off: entering that state
    discards the queued emits and ends their pending acks with `ErrSocketClosed`, and until
    the next `Connect` an emit or `EmitWithAck` returns an error matching `ErrSocketClosed`
    at once and queues nothing. The reconnection loop and its callbacks run on one
    goroutine of the client, never on the reader; `Close` during a backoff returns at once.
    `Close` is idempotent: on a client that never connected, and on a repeated call, it returns nil
    with no effect. On a client that has ended it discards the events that no handler has started,
    and it ends the sockets that have had no `Connect` (2.3F).
  - *Offset argument.* A server with connection state recovery, Node's
    `connectionStateRecovery` or 2.3R, answers a CONNECT with a `pid` beside the `sid` and
    appends an offset, a string, as the last argument of every event it stores: in Node an
    Event without an ack ID that is not volatile, with attachments or without. A typed handler
    would fail on each of them with the arity error of *Events without a payload*. On a
    namespace connection whose CONNECT ack had a string `pid`, an Event without an ack ID whose
    descriptor codec returns an error matching `parser.ErrArity` is therefore decoded once more
    without its last argument when that is a string, and the handler runs with the result; an
    error of the second decoding reaches `OnError` as the first would. The attachments of the
    other arguments stay in their places, and a trailing attachment is never taken for an
    offset, because its placeholder is an object. The handlers of `NewEvent[T]` and `Args2` so
    get the arguments the server application emitted, a `struct{}` descriptor ignores the
    offset as it ignores every argument, and `OnRaw` gets the arguments as received, the
    offset included. The rule applies to nothing else: not to an Event with an ack ID or to an
    acknowledgement, which carry no offset, and not when the ack had no `pid`. The client
    cannot tell an offset from an argument: a stored event emitted with one argument fewer than
    its descriptor takes is decoded with the offset as the last one when that one accepts a
    string. 2.3C sends no `pid` back, so each reconnection gets a new session; 2.3R adds the
    recovery.

  Acceptance, its server part of the 2C-S join and its client part of the 2C-C join, under
  `-race` with the goroutine check at cleanup of the
  root and client packages. Server: the same `*Socket` reaches middleware, `OnConnect`, a
  handler, `OnError` and `OnDisconnect`, and a new CONNECT of the namespace gets a new one;
  an `OnConnect` error reaches a `socket.io-client@4` caller as `connect_error` with its
  message and reaches `OnError`, a middleware rejection does not reach `OnError`, and
  `OnDisconnect` is called for neither; an `OnConnect` that ignores its context past
  `ConnectTimeout` gets the CONNECT_ERROR at the deadline; an `OnConnect` that returns nil
  after its session was lost, its task was replaced or its deadline passed is followed by
  one `OnDisconnect` with the reason of that end; an emit, a `SendPacket` and a
  broadcast to a room joined in `OnConnect`, sent from another goroutine while `OnConnect`
  blocks, reach the client after its CONNECT ack in submission order, none reaches it when
  `OnConnect` then fails, and an `EmitWithAck` queued then ends with `ErrSocketClosed`;
  `RoomLen` counts a socket whose `OnConnect` blocks after joining the room and does not
  count one still in middleware; heartbeat and ack progress continue while `OnConnect`,
  `OnDisconnect` and `OnError` block; a second registration of each callback returns an
  error, one after `Shutdown` began an error matching `ErrNamespaceClosed`, and an
  `OnDisconnect` registered after a socket connected is not called for it; a handler's
  `ctx` is live after the handler returned and done after the socket disconnected, carries
  a value an `EventStart` hook set and is not cancelled by that hook's cancel; inside
  `OnDisconnect`, `Rooms` is empty, `RoomLen` excludes the socket and `Leave` returns nil;
  `Disconnect` called from a handler returns before `OnDisconnect` runs, `Connected()` is
  false right after it returns, and `OnDisconnect` runs after that handler returned;
  events queued behind a blocking handler when `Disconnect` is called never run and get no
  ACK reply although they requested one; `Server.Shutdown` sends no namespace DISCONNECT,
  and with a 1 s deadline returns after an `OnDisconnect` that blocks 100 ms has returned,
  while `Server.Close` returns before it; `Handshake` returns the request's
  headers, URL, query and address and the CONNECT `auth`, which the
  `LocalSockets().Snapshot` handshake omits; for one polling handshake with a repeated
  query key, served once by the Go server and once by Node `socket.io` 4.8.4 with engine.io
  6.6.5 or later, the two
  snapshot handshakes have the same keys apart from `auth`, which only the Node snapshot
  has, equal `url`, `query`, `xdomain` and `secure`,
  the same header names, an `address` equal after removing Node's `::ffff:` prefix, a
  numeric `issued`, and a `time` that Node's `Date.parse` reads as `issued` truncated to the
  second; changing the values returned by
  `Handshake`, `RemoteHeader` or `URL` does not change a later call; `RemoteAddr` and
  `LocalAddr` match the test connection; a pointer stored with `SetData` and mutated
  afterwards appears mutated in `LocalSockets().Snapshot`, `Data[T]` with another type
  returns false, and a value whose `MarshalJSON` fails gives a snapshot with nil `Data` and
  true, a `FetchSockets` entry with a nil error and one `socketio: unhandled error` record;
  `RoomLen`, `Sockets`, `Rooms`, `LeaveAll`, `To` (sender excluded) and `Server.Count`
  match a known topology; `Disconnect` and `Close` drain as 2.0 states; each *yes* row of
  the `OnError` table, with and without an ACK ID, reaches `OnError` and lowers its record
  to DEBUG, the record stays WARN without a registered `OnError`, and a handler-queue
  overflow reaches `OnDisconnect` and not `OnError`; the four rows of the descriptor table
  pass for plain descriptors, success and failure, both Go/Node directions, binary acks
  included, a Node `(value) => ...` callback receives `invalid_payload` for a payload of
  the wrong type, and a Go `EmitWithAck` of a plain descriptor returns the peer's envelope
  as its error; a `NewEvent[struct{}]` handler runs for a Node `socket.emit('typing')`
  without arguments and for one with an extra argument, and its `Emit` reaches a Node
  listener with no argument. Client: `Connect` returns after the CONNECT ack, returns a
  CONNECT_ERROR as its error carrying the server's message (`OnError` receives it too)
  without reconnecting, returns the error of a failed first dial without starting
  reconnection, and connects again after `Close`; `Connect` on a connected client returns
  nil without a handshake, and eight concurrent `Connect` calls on a new client all return
  nil while the server counts one Engine.IO handshake; `Connect` during a reconnection backoff
  returns nil after the reconnection's CONNECT ack with no handshake of its own, and
  returns its `ctx` error when `ctx` ends first while the loop goes on; an emit made before
  the first `Connect` arrives after the CONNECT ack; an emit made while disconnected that
  exceeds the outbound budget returns `ErrWriteBufferFull` while the emits queued before it
  arrive after the next CONNECT ack; after a server namespace DISCONNECT, and after a
  session loss with `WithReconnection(false)`, an emit and an `EmitWithAck` return an
  error matching `ErrSocketClosed` at once; a later callback setter replaces the earlier one
  and nil removes it; an `OnConnect` error closes the client without reconnection and without an
  `OnDisconnect` call; the handler of an event the server emits right after its CONNECT
  ack starts only after a blocking `OnConnect` returned, and never runs when that
  `OnConnect` returns an error; after the
  server is stopped with `Shutdown` and started again on the same address, the Go client
  reconnects with `OnReconnectAttempt(1)`, `OnReconnect`, a CONNECT that carries the
  `WithAuth` payload and a second `OnConnect`, and an emit made while it was disconnected
  arrives; a CONNECT_ERROR answering a reconnection reaches `OnError`, ends the loop with
  no further dial and no `OnReconnectFailed`, and a later emit returns an error matching
  `ErrSocketClosed`; `OnReconnectFailed` runs once after the attempt limit; the delay
  function, tested directly, returns exactly `min(max, delay·2^(n-1))` for a negative
  factor and for a factor above 1, treats 0 as 0.5, and for a factor `f` in (0, 1] returns
  a value in `[min(max, base·(1-f)), min(max, base·(1+f))]` for every sample, and returns
  exactly the maximum at `n = 64` and `n = 1000` for each factor; `Close` during a backoff
  returns at once and leaves no goroutine, and `Close` on a new client, on an ended one and
  called twice returns nil; against a Node `socket.io` 4.8.4 server with
  `connectionStateRecovery`, the handlers of `NewEvent[string]`, `NewEvent[Binary]`, `Args2`
  and `struct{}` descriptors get the arguments the server emitted, the bytes of the
  attachments included, `OnRaw` gets them with the offset as the last one, and an event
  emitted with one argument too many, with attachments or without, reaches `OnError` as an
  arity error; against the same server without the option, an event with a string argument
  too many reaches `OnError`.

  *Stages of 2.3C.* They follow each other, under the rules and the common DoD of *Stages to the
  single server with Admin UI*. The client shares the codec, the conventions of the descriptors
  and the outbound queue of the root through `internal/sio`, function variables that the root sets
  as `engineio` does for `internal/eio`, so no exported declaration is added for it.

  | Stage | After | Content | Owned files | Budget |
  | --- | --- | --- | --- | --- |
  | C1 | S2, S4 | the seam `internal/sio`; `HandleClient` of both descriptors; in Engine.IO a dial that a context ends, and the close reason and ping timeout of a client connection | new `internal/sio/`, new root `client.go` and `client_test.go`, `event.go` (`HandleClient`), `errors.go` and `server.go` (godoc), `skeleton_test.go`, `graph_test.go`, `engineio/client/`, `engineio/transport/websocket/transport.go` and `proxy.go`, `engineio/transport/polling/client_close_test.go`, `internal/fixtures/positive/` | 632/1141 |
  | C2 | C1 | `New` with its options, `Connect`, `Close`, callbacks, events, acknowledgements, queue and limits; the loss of a session ends the client | new `client/`, `internal/fixtures/positive/`, `.golangci.yml` (`os.Exit` in `client/main_test.go`) | 1759/2389 |
  | C3 | C2 | reconnection with its options and callbacks | `client/`, `internal/fixtures/positive/` | 479/1023 |
  | C4 | C3 | the client against Node's `socket.io` server; the client cases of 2.4; benchmarks and a runnable example of the client | `internal/conformance/`, new `logger_client_test.go`, `logger_instance_test.go`, `client/logger_test.go`, `client/bench_test.go`, `client/example_test.go`, `docs/OBSERVABILITY.md`, `logger/logger.go` and `client/client.go` (godoc) | 18/1452 |

  | Stage | Command of the DoD | Accepted when |
  | --- | --- | --- |
  | C1 | `go test -race -run '^(TestHandleClient\|TestClientSeam\|TestDialContext\|TestClientCloseReason\|TestPausedClientKeepsSession\|TestPackageGraph\|TestForbiddenEdge)$' . ./engineio/client ./engineio/transport/polling` | the four rows of the descriptor table pass against a fake `ClientRegistration` in both acknowledgement conventions; a group over the budget of a queue without a session leaves the queue open; a context that ends before a dial, in the TCP connect, in the CONNECT to a proxy, in the handshake or in the wait for OPEN ends the dial at once on both transports, also of a transport that ignores it, whose late connection is closed, and no further transport is tried; each cause gives its close reason; a paused polling client keeps its session after an unusable response |
  | C2 | `go test -race -run '^(TestNew\|TestConnect\|TestConnectShared\|TestConnectCancelled\|TestEmitBeforeConnect\|TestClientSetters\|TestClientOnConnect\|TestClientEvents\|TestClientPackets\|TestClientLimits\|TestClientBlocked\|TestClientExit\|TestClientClose)$' ./client/` | the client sentences of the acceptance above on `Connect` without a reconnection, on an emit before the first `Connect`, on the setters and on `OnConnect`, with the goroutine check; *Packets by state* of the client; events that a server sends right before its DISCONNECT, or before it closes the session, are handled before `OnDisconnect`, also when `OnConnect` blocks, and after `Close` none starts; heartbeat and acks go on while a callback blocks; `runtime.Goexit` and `Close` in every callback, handler and log handler |
  | C3 | `go test -race -run '^(TestReconnectDelay\|TestReconnectRestart\|TestReconnectConnect\|TestReconnectBudget\|TestReconnectRejected\|TestReconnectFailed\|TestClientEnded\|TestReconnectClose\|TestReconnectLost\|TestReconnectAcks\|TestReconnectExit)$' ./client/` | the other client sentences of the acceptance above; a session lost before its ack, during `OnReconnect` and during `OnConnect` is reconnected; an emit with the `ctx` of an ended connection is not sent on the next one; while a reconnect callback blocks, `Close` followed by `Connect` connects, and no callback of a later loop overlaps it; `Connect` in `OnReconnectFailed` connects; IDs of acknowledgements go on across connections and a late ack completes no other request (2.0) |
  | C4 | `make conformance` and `go test -race -run '^(TestInstanceLoggerGoClient\|TestClientRecords)$' . ./client/` | against a Node server, on polling and websocket: connect with auth, a rejection with data, the descriptor table in both directions and conventions with binary, an event that the server sends before its CONNECT ack, 500 emits made before `Connect`, which arrive once and in order, heartbeats, both kinds of `disconnect`, `Close` and a restart of the server; the logger gate of 2.4 with two Go clients, a failed dial included; the levels of the records with and without `OnError`, and no credential or payload value in any of them |

- The examples are owned by 2.5D.

### 2.3F V1 features required by M3

Entry: 5L-B for the server stages F1 to F3, the client of 2.3C for F4. Exit: the acceptance
below; M3 requires it, M3A does not. Four features of v1 that Node has too, as additions to
the frozen contract:

```go
// Rooms of an ended socket.
func (s *Socket) LastRooms() []Room

// Volatile messages.
func (s *Socket) Volatile() Endpoint
func (b BroadcastOperator) Volatile() BroadcastOperator // sets the new field BroadcastFlags.Volatile
type VolatileDeliverer interface { // implemented by the value of Namespace.LocalSockets
    DeliverVolatile(ctx context.Context, sid SocketID, pkt parser.Packet) (queued bool, err error)
}

// Dynamic namespaces.
type DynamicNamespace struct {
    Pattern string // names the registration in metrics and in DynamicNamespaces; required, unique
    Match   func(ctx context.Context, name string, h Handshake) bool
    Setup   func(ctx context.Context, n *Namespace) error
    Max     int           // children at a time; default 1000
    Idle    time.Duration // a child without sockets is removed after it; default 1 min, negative: never
}
func (s *Server) NamespaceFunc(d DynamicNamespace) error
func (s *Server) DynamicNamespaces(pattern string) []*Namespace
func (n *Namespace) Pattern() string // of its rule, "" for an ordinary namespace

// Several namespaces on one connection, in client/.
func (c *Client) Socket(name string) *Socket
func (c *Client) Volatile() socketio.Endpoint
func (s *Socket) Name() string
func (s *Socket) ID() socketio.SocketID
func (s *Socket) Connected() bool
func (s *Socket) SetAuth(json.RawMessage)
func (s *Socket) Connect(ctx context.Context) error
func (s *Socket) Disconnect() error
func (s *Socket) OnConnect(func(ctx context.Context, s *Socket) error)
func (s *Socket) OnDisconnect(func(ctx context.Context, s *Socket, reason string))
func (s *Socket) OnError(func(ctx context.Context, s *Socket, err error))
func (s *Socket) Volatile() socketio.Endpoint
```

- **Rooms of an ended socket.** `LastRooms` returns a copy of the rooms the socket was in when
  it ended, its ID room included, and nil before the end and for a socket that ended before
  its middleware had passed. The server takes them in the step that removes the socket from
  the adapter, so no `Join` or `Leave` falls between the two. It serves the `disconnecting`
  event of v1 and Node: `OnDisconnect` calls `nsp.To(s.LastRooms()...)` to tell the rooms who
  left. The result is empty for a socket that had left every room, its ID room too, and `To`
  without rooms selects the whole namespace: the godoc and `docs/MIGRATION.md` show the check
  of the length. The difference is that the socket is already out of them (*Adapter membership*): a
  callback that runs while it is still a member would hold up its end on user code.
- **Volatile messages.** A volatile message is dropped, for each recipient on its own, unless
  the outbound queue of the session holds no group and writes none at that moment. It never
  waits behind another message, so it never closes a session with `write buffer full`. The
  reservation of a CONNECT task (2.3 *CONNECT tasks*) is not a group here; a volatile message
  that does not fit beside the reservations or the byte budget is dropped too, and does not
  close the queue. It is also dropped while the CONNECT ack of the socket is pending. Over polling one volatile
  message can wait for the next poll, where Node drops it when no poll is open: the queue does
  not know the state of the transport.
  - A drop is not an error: `Emit` and `SendPacket` return nil. `RequestAck`, and so
    `EmitWithAck`, returns at once an error matching the new `ErrVolatileDropped`, since no
    answer can come. An ended socket, an encoding error and a message over a limit return
    their usual errors.
  - `LocalRecipients` does not count a dropped recipient, and `MessageQueued` is not called
    for it, so `socketio.events.sent` counts only what was queued.
  - An adapter that sees `BroadcastFlags.Volatile` calls `DeliverVolatile` in place of
    `Deliver`. One that does not know the flag delivers the message as a normal one.
- **Dynamic namespaces.** `NamespaceFunc` registers a rule for names the application has not
  created. A registered namespace always wins; otherwise the rules are asked in the order of
  registration, and the first whose `Match` returns true creates a *child*.
  - *Registration.* `NamespaceFunc` returns an error for an empty or duplicate `Pattern`, a nil
    `Match` and a negative `Max`, and one matching `ErrNamespaceClosed` after shutdown began. A
    nil `Setup` registers nothing on a child.
  - *Task.* With at least one rule, a CONNECT to an unregistered name is a CONNECT task (2.3
    *CONNECT tasks*) with the same slots, bounds and states: `Match`, the creation, then the
    middleware and `OnConnect` of the child. None of them runs on the reader, and
    `ConnectTimeout` covers them all. The `*Socket` is created, and captures the callbacks,
    once the child exists. Without a rule such a CONNECT is refused at once.
  - *Trust.* `Match` gets the handshake with the `auth` of the CONNECT. It is not asked for a
    child that exists, so it does not authorize a join: that is the work of the middleware
    that `Setup` registers. A CONNECT that the middleware rejects leaves its child until
    `Idle` ends, so one client can fill `Max` with names that `Match` accepts, and new names of
    the rule are then refused for everyone. The godoc of `Match` and `Max` says both, and that
    `Match` leaves out the namespace of the Admin UI, as a factory that registers callbacks on
    every namespace does (ADMIN_UI.md, *Admission*).
  - *Creation.* It follows 2.2 *Creation*, with `Setup` before the adapter factory. `Setup`
    registers middleware, callbacks and handlers, under the rules of 2.2 *Registration in the
    factory* and with the context of the factory. CONNECTs for one name share one creation. A
    task that ends first leaves the creation running. A CONNECT that a rule matched joins a
    creation of that name that the application started; the namespace is then an ordinary one
    and `Max` does not apply.
  - *Refusals.* No match and a reached `Max` answer `Invalid namespace`, as an unknown
    namespace; an error of `Setup` or of the factory answers `internal error` and registers
    nothing, so the next CONNECT tries again. Each refusal writes the record
    `socketio: unhandled error`; `OnError` has no socket to be called with. An error of `Setup` or
    of the factory of a child that comes before the shutdown has at least one record, also when
    every CONNECT that waited has ended for another reason. That of a namespace which the
    application creates goes to the callers of `Server.Namespace` (2.2 *Creation*), and to the
    record of a CONNECT that is refused for it.
  - *Bound and removal.* `Max` counts children and creations in progress of its rule. A child
    in use has a socket, a CONNECT task, a CONNECT that waits for a slot, or a socket whose
    `OnDisconnect` has not returned. One that was not in use for `Idle` is unregistered, and
    its adapter closed after its last `DelAll`. `Max` does not count it from then on, and the
    factory can run for its name again while `Adapter.Close` has not returned. The decision and the
    arrival of a CONNECT for that name exclude each other, so no CONNECT meets a child that is being
    removed: it creates a new one. A `*Namespace` kept from a removed child returns errors matching
    `ErrNamespaceClosed`. V1 never removes a child, and Node only with
    `cleanupEmptyChildNamespaces`.
  - *Observation and close.* The removal is a change of observed state: it happens under the
    synchronization boundary of ADMIN_UI.md and is reported as the new kind
    `ObserveNamespaceRemoved`, after the last observation of a socket of the child. An error of
    its `Adapter.Close` is logged as `socketio: unhandled error` and never returned.
    `Shutdown` and `Close` wait for a removal in progress as for the close of any other
    adapter, and each adapter is closed once.
  - *Access.* `DynamicNamespaces` lists the children of a rule on this server; a broadcast to
    all of them, `io.of(/regex/).emit()` in Node, is a loop over it. `Server.Namespace` with
    the name of a child, or of one being created, returns it and makes it permanent in the step
    that finds it: `Idle` no longer applies, it no longer counts toward `Max` and
    `DynamicNamespaces` still lists it. A call whose `ctx` has ended before finds a registered
    child only. With another name it creates an ordinary namespace,
    also when a rule matches. What the application gets thus lives until the shutdown,
    whatever a client did first.
  - *Metrics.* `SocketInfo`, `BroadcastInfo` and `AdapterMessage` gain `Pattern string`, empty
    for an ordinary namespace; an adapter copies `Namespace.Pattern` into the last one.
    `contrib/otel` uses it in place of the name in the `nsp` attribute of every metric (2.4);
    spans and records keep the name. The error that `ConnectEnd` gets matches
    `ErrUnknownNamespace` for every CONNECT that ended before a rule matched, whatever ended
    it, and at a reached `Max`; the bridge counts these as `_unknown`. `WriteBufferFull` for such
    a CONNECT has an empty `Namespace`. After a match `Pattern`
    is set, also when `Setup` or the factory failed.
- **Several namespaces on one connection.** `Client.Socket` returns the `*Socket` of a
  namespace, the same one for the same name, and sends nothing. Names follow 2.2 *Names*.
  `*Socket` implements `socketio.ClientRegistration`, so descriptors work on it. For the
  namespace in the path of `addr` it is the socket behind the methods of `*Client`: both set
  the same callbacks.
  - *Connection.* All sockets share one Engine.IO session. A socket is *wanted* from its
    `Connect` until `Disconnect`, a CONNECT_ERROR, an `OnConnect` error or a DISCONNECT of the
    server. `Socket.Connect` follows the rules of `Client.Connect` in 2.3 *v1 continuity* for
    its namespace: it dials when there is no session and joins a dial in progress.
  - *End during a CONNECT.* `Disconnect` before the answer to the CONNECT ends the socket at
    once and sends nothing: Node's server closes the session for a DISCONNECT of a pending
    namespace. The end of the `ctx` or `WithTimeout` of a `Connect` that started the attempt of
    its socket does the same, once no other `Connect` call of that socket waits. A `Connect`
    that waits for the reconnection loop only stops waiting, as in 2.3 *Connect*, and its
    socket stays wanted. A dial goes on while another socket is wanted, whichever call started
    it, and stops with the last one. While other sockets keep the
    session open, the client answers a CONNECT ack that still arrives with a DISCONNECT and
    drops a CONNECT_ERROR, and a new `Connect` of that socket sends its CONNECT only after that.
    A Node server can close the session when the two arrive together (`docs/V2_PROTOCOL.md`).
  - *End of one namespace.* It ends that socket only, with its queued emits and pending acks.
    Where 2.3 says that the client closes, this holds when no other socket is wanted: the
    session closes with the last one, as Node's manager does.
  - *Loss of the session.* There is one reconnection loop, and its callbacks on `*Client` run
    once per attempt. After it opened, every wanted namespace sends its CONNECT. It starts when
    the server had acknowledged any namespace on the session, so a first `Connect` of another one
    then waits for it, without the bound of `WithTimeout`. An emit with the `ctx` of a connection that
    has ended is not queued, in whichever namespace. A
    failed first dial, `OnReconnectFailed` and a loss with `WithReconnection(false)` end every
    socket; `Client.Close` ends them all,
    with a DISCONNECT for each connected one. It is alone in ending the sockets that have had no
    `Connect` too, once another one has had one; on a client without any `Connect` it has no effect.
  - *Limits.* The outbound budget is that of the session; the handler queue, the pending acks
    and the worker belong to one namespace, so a blocked handler holds up no other one.
  - *Auth.* `WithAuth` applies to the namespace of `addr` only. `SetAuth` sets the payload of
    the next CONNECT of its socket, reconnections included. With one that cannot be sent `Connect`
    returns an error, and a socket that is wanted already ends in place of that CONNECT, with
    `OnError`.
  - *Volatile on the client* follows the rule of the server, and is dropped while the
    namespace is not connected.

One stage is one PR, under the rules and the common DoD of *Stages to the single server with
Admin UI*, and records its differences from Node in `docs/V2_PROTOCOL.md`. F1, F2 and F3
follow each other, because they change the same files, and may run beside 2.3C.

| Stage | After | Content | Owned files | Budget |
| --- | --- | --- | --- | --- |
| F1 | 5L-B | `LastRooms` | `rooms.go`, `socket.go`, `observer.go`, `namespace.go` (godoc), `rooms_test.go` | 36/232 |
| F2 | F1 | `Volatile` on sockets and broadcasts, `VolatileDeliverer`, the memory adapter | `outbound.go`, `socket.go`, `event.go` (the hooks of an emit on `Volatile()`), `namespace.go`, `local.go`, `adapter.go`, `errors.go`, `observer.go` (godoc), new `volatile_test.go`, `internal/conformance/` | 168/545 |
| F3 | F2 | `NamespaceFunc`, `DynamicNamespaces`, removal and its observation, `Pattern` in the hooks and in `contrib/otel` | new `dynamic.go`, `dynamic_test.go` and `dynamic_ends_test.go`, `server.go`, `namespace.go`, `connect.go`, `dispatch.go`, `session.go`, `socket.go`, `local.go`, `observer.go`, `options.go`, `adapter.go` and `errors.go` (godoc), `contrib/otel/`, `contrib/admin/` (a command creates no namespace that was removed meanwhile, and a test that a removal leaves the views of the UI intact), `internal/conformance/`, `docs/OBSERVABILITY.md`, `docs/ADMIN_UI.md` | 1032/1977 |
| F4 | F2, 2.3C | `Client.Socket`, `Volatile` on the client; `ID` and `Connected` of `Socket`, as on `Client` | `client/`, `client.go` and `internal/sio/` (`PushVolatile`), `internal/conformance/`, `internal/fixtures/positive/` | 545/1682 |

| Stage | Command of the DoD | Accepted when |
| --- | --- | --- |
| F1 | `go test -race -run '^TestLastRooms$' .` | in `OnDisconnect` it returns the rooms joined before the end for each disconnect reason that a peer or the application causes, while `Rooms` is empty; it is nil on a connected socket; a change of the returned slice is not seen by the next call; under concurrent `Join` and `Leave` it equals the rooms the adapter removed; a broadcast to it reaches the other members once and not the socket |
| F2 | `go test -race -run '^TestVolatile$' .` and `make conformance` | on both transports: with a peer that stopped reading and a writer that is already blocked, 10 000 volatile emits leave the session open, with at most one of them queued at any moment, and a normal emit after them arrives once the peer reads; a full reservation by CONNECT tasks and a message above the free bytes give a drop and an open session; a volatile broadcast reaches the free recipients, skips the blocked one, and `LocalRecipients` and `MessageQueued` count the free ones only; `EmitWithAck` to a blocked socket returns `ErrVolatileDropped` at once and leaves no pending ack, and one that is answered with an error envelope gives it to `EmitEnd`; one emitted in `OnConnect` is dropped; a Node client that reads gets a volatile event and its ack; an adapter that ignores the flag delivers to all |
| F3 | `go test -race -run '^TestDynamicNamespaces$' .`, `make contrib` and `make conformance` | two rules and an ordinary namespace resolve in the stated order; 16 concurrent CONNECTs of different sessions for one name run `Setup` once and all connect; a blocked `Match` and a blocked `Setup` leave heartbeat and the other namespaces working and end at `ConnectTimeout`; each refusal gives its message and record, and a CONNECT after a failed `Setup` succeeds; `Max` of 10 holds under 100 names that one session sends in turn, and a removed child frees its place; an idle child is removed, its adapter closed once and a new CONNECT gets a new child, also under a churn of connects and disconnects with `Idle` of 1 ms, where replaying the observations over a snapshot gives the final set of namespaces and `OnDisconnect` can always broadcast; a child that `Server.Namespace` returned outlives `Idle`; `Shutdown` during `Setup` and during a removal returns within its deadline; 100 children of one rule give one `nsp` value in the metrics, the adapter metrics included, and 100 names whose `Match` times out and 100 that no rule matches add only `_unknown`; a Node client connects to two children on one manager |
| F4 | `go test -race -run '^(TestSockets\|TestClientVolatile)$' ./client/` and the Node cases of 2.3C | three namespaces connect over one handshake, against the Go server and a Node server; a CONNECT_ERROR, an `OnConnect` error, `Disconnect` and a server DISCONNECT of one leave the other two working; so do a `Disconnect` and a `ctx` that ends while a middleware of the server blocks, each followed by a `Connect` that succeeds; a `ctx` that ends during a dial that a second socket has joined does not fail the second, and one that ends during a reconnection leaves its socket wanted; the session closes with the last one; after a server restart all wanted ones reconnect in one loop, each with its own `auth`, and an ended one does not; a blocked handler of one delays no event of another; `Close` ends all and leaves no goroutine; `Socket` with the name of `addr` and the methods of `*Client` act on one namespace; a volatile emit while disconnected does not arrive later |

### 2.3M Opt-in MessagePack parser

Entry: M3 and M3A. Exit: the Acceptance below; [Milestones](#milestones) names the root minor
that carries it. No gate of M3, 5L-A, 5L-B or M3A waits for it. The default client-server
format stays JSON text exactly as in Socket.IO protocol v5 over Engine.IO v4. 2.3M adds the
format of Node's `socket.io-msgpack-parser` 3.0.2 (`notepack.io` 2.2.0; peers `socket.io` and
`socket.io-client` 4.8.4) on the server and the Go client, selected by an option on each end.

- **Selection.** `parser.Format` (`uint8`) is `FormatJSON`, the zero value, or
  `FormatMessagePack`. The root `Options` gains `Parser parser.Format`, the 2.3C client
  `WithParser(parser.Format)`. Every existing literal keeps JSON; `Options.Normalize` and
  `client.New` return an error for any other value. A server uses one format for every
  session and namespace, the 5L admin namespace included; a client for every dial,
  reconnections included. Nothing negotiates or detects the format, as in Node. No frozen
  declaration changes ([API.md](API.md#not-frozen)).
- **Code.** `parser` gains `EncodeMessagePack(Packet, Limits) ([]byte, error)` and
  `DecodeMessagePack([]byte, Limits) (Packet, error)`, which return the existing sentinels
  (`ErrInvalid`, `ErrTooLarge`, `ErrTooManyAttachments`, `ErrDepth`, `ErrAttachments`). They
  use the two conversions of `adapter/codec`, which move to the new package `internal/mpack`
  (standard library only); 2.3M writes no other reader or writer. `internal/mpack` returns
  its own errors: `parser` maps them to the sentinels above, `adapter/codec` to its
  `ErrMalformed`, `ErrLimit` and `ErrInvalid` as today. `mpread.go` is the bounded
  reader, MessagePack to JSON text, with `appendJSONString`, which `response.go` calls.
  `mpwrite.go` is the writer, JSON text to MessagePack; its calls of the
  `vmihailenco/msgpack/v5` encoder become byte appends, so `adapter/codec` imports that
  library only for the `EncodeBroadcast` envelope in `broadcast.go`; `TestWriterGoldenWidths`
  proves the same bytes, the unchanged tests of `adapter/codec` being a second check. Three
  options stay off for `adapter/codec`: in the reader the extensions below and the rejection
  of duplicate map keys, in the writer the repeated placeholder of *Wire*.
  `TestForbiddenEdge` gains two rules (`internal/mpack` imports nothing of this module; only
  `parser` and `adapter/codec` import it); the API.md graph gains both edges; `go.mod` stays.
- **Wire.** A packet is one MessagePack map with the keys `type` (0 to 4), `nsp` (a string),
  `data` and `id`, the last two absent when unset; types 5 and 6 do not exist in this format,
  and binary values are `bin` values inside `data`. Every Socket.IO packet is one Engine.IO
  binary message: a binary websocket message, or `b` plus base64 on polling. Engine.IO ping,
  pong, probe, upgrade and noop stay text. The decoder takes the keys in any order and ignores
  other top-level keys, as Node does (`socket.io-client` adds `options` to every EVENT). It
  returns the frozen `Packet` forms of the text path, each binary value a
  `{"_placeholder":true,"num":N}` in order of appearance with its bytes in `Attachments[N]`,
  and applies the checks of the 2.3P decoder. The encoder writes `type`, `nsp`, `data`, `id` in
  that order and numbers as `notepack.io` does up to 2^53 (smallest integer form, else
  float64; a larger integral value in exponent form stays float64 where `notepack.io` writes
  a 64-bit integer, other bytes for the same value). It writes a `bin` for each placeholder,
  the same `bin` again for a repeated index, which 2.3P and Node accept. `Attachments` on a
  type other than Event or Ack, a placeholder whose index has no attachment and an attachment
  that no placeholder references, which this wire cannot carry, are `ErrAttachments`. It
  only reads the `Packet`, so a shared packet may be encoded concurrently.
- **Extensions.** `notepack.io` writes extension type 0 only, and only its Node build writes
  ext 8, 16 or 32, for an `ArrayBuffer` or a typed array other than `Buffer`. The decoder
  reads fixext 1 `d4 00 00` as `undefined` (`null` in an array, the member omitted in a map,
  `data` or `id` absent at the top), fixext 8 `d7 00` and a signed 64-bit millisecond count
  as a `Date`, written as its `toISOString` string (beyond ±8.64e15 ms `ErrInvalid`), and
  ext 8, 16 or 32 of type 0 as a binary value like `bin`. The encoder writes no extension.
- **Untrusted input.** `MaxEventBytes` bounds the message and also the decoded `Data` plus
  `Attachments`; `MaxAttachments` bounds the binary values; `MaxDepth` (default
  `DefaultMaxDepth`, 64) bounds the arrays and maps in `data`, with the 10000-level ceiling of
  `ErrDepth` whatever `MaxDepth` is. Each declared str, bin, ext, array or map length is
  checked against the bytes left before any allocation. Truncation, trailing bytes, an empty
  message, invalid UTF-8, a non-string or duplicate map key, NaN or an infinity, any other
  extension, a map shaped like a placeholder (as in `adapter/codec`) and a missing `type` or
  `nsp` are `ErrInvalid`; nothing panics. No attachment timeout applies.
- **Runtime.** The root reader decodes each binary message with `DecodeMessagePack` and the
  writer sends one binary message per packet, under the 2.3S limit and error mapping
  (`ErrMessageTooLarge`, `ErrTooManyAttachments`). A text Socket.IO message where MessagePack
  is configured, and a binary message with no attachment pending where JSON is, is a
  malformed envelope: the session closes with `parse error` (`engineio.CloseParseError`),
  with no CONNECT_ERROR and no handler run. The Go client closes the same way and then
  follows 2.3C: before the CONNECT ack as after a failed first dial (in a reconnection
  attempt as after a failed dial: `OnReconnectError`, the loop continues), after it as for
  any lost session, with `parse error` as the `OnDisconnect` reason. Socket.IO hooks
  receive the same values in both formats; `PacketRead` and `PacketWrite` report a binary
  `Frame`. In a MessagePack session the 2.4S redactor leaves the preview of a binary frame
  empty (fail closed); the previews of JSON sessions do not change.
- **Deviations from Node.** Node returns `[type, bytes]` for any other extension, keeps the
  last of duplicate keys, converts other key types to strings, replaces invalid UTF-8 by
  U+FFFD, accepts NaN, infinities and placeholder-shaped maps, and checks only the types of
  `nsp` and `id`; Go rejects each. `adapter/codec` keeps refusing extensions, so a Node peer
  of the M5 mixed Redis cluster that broadcasts an `ArrayBuffer` (ext type 0) is rejected
  there. 2M adds a section for this format to V2_PROTOCOL: its list *Deliberate differences
  from `socket.io-msgpack-parser`* holds the former, its note *Adapter messages* the latter.
- **Node oracle.** `parser/testdata/msgpack` pins the packages above in its
  `package-lock.json`, with a Go bridge and `verify.mjs` as in `parser/testdata/oracle`: Node
  encodes the corpus `cases.json` to committed hex fixtures and decodes each Go encoding to
  the object it encoded. Invalid fixtures form two named classes, each fixture with its
  expected Go error: *rejected by both*, and *accepted by Node, rejected by Go on purpose*
  with one fixture per deviation of *Deviations from Node*.
- **Interop, CI and example.** The Node tests below use the modules that `npm ci` installs in
  `parser/testdata/msgpack`. Without Node or without those modules they skip; under
  `SOCKETIO_NODE_INTEROP=1` they fail instead. Wave 2M extends the CI job
  `conformance-v2` (that job only): it runs `npm ci` there and the two tests with the switch set. Its
  change-classifier entry selects the job for `parser/testdata/msgpack` and for the changes
  that select the tests of `parser`, `internal/mpack`, `client` or the root package.
  `_examples/admin` gains a `-parser msgpack` flag (`FormatMessagePack` on the server, the
  Node parser on its page); the 5L browser tests gain a setting for an external server.
- **Delivery.** 2M lands as several PRs. The first only moves the reader and the writer to
  `internal/mpack`: in `adapter/codec` it removes `mpread.go` and `mpwrite.go` and edits
  their callers `broadcast.go` and `response.go`. It is the one 2M change in `adapter/codec`,
  which 4A and 5C-A also write, so it merges between their PRs. PRs before the join gate add
  unexported or internal code only; every exported identifier of *Selection* and *Code*
  lands in the PR that passes the join gate, so no root tag publishes it without the runtime.
- Out of scope: autodetection, custom parsers, MessagePack in v1 and a speed claim; the
  benchmark workflow reports `BenchmarkCodec` (`parser`; both formats, encode and decode).

| Test | Package | Asserts |
| --- | --- | --- |
| `TestWriterGoldenWidths` | `internal/mpack` | added by the move PR: the writer's bytes equal `testdata/widths.json`, which the `vmihailenco` writer of the merge base generated (the PR body records the command), on each side of every width boundary: integers from fixint to uint64 and int64 (-33/-32, 127/128, 255/256, 65535/65536, 2^32-1/2^32, -129/-128, -32769/-32768, -2^31-1/-2^31, the extremes -2^63 and 2^64-1), an integral float up to 2^53 as an integer and above it as float64, a fraction as float64, str lengths 31/32, 255/256 and 65535/65536, bin lengths 255/256 and 65535/65536, array and map sizes 15/16 and 65535/65536 |
| `TestParserDefaultIsJSON` | `client` | with zero `Options` and a client without `WithParser`, every Socket.IO message on both transports is text and equals the 2.3P encoding; the zero `parser.Format` is `FormatJSON` |
| `TestOptionsParserNormalize` | root | zero and both constants are kept; any other value fails `Normalize` |
| `TestServerParserWiring` | root | the format reaches every session and namespace, `/` and a created one |
| `TestClientParserWiring` | `client` | `WithParser` reaches the first dial and a reconnection; `New` rejects any other value |
| `TestMessagePackPacketRoundTrip` | `parser` | every case of `cases.json` (the valid 2.3P oracle cases, IDs 0 and 2^53-1, nested binary values) gives the same `Packet` through both formats, `Data` compared as JSON values; a repeated placeholder index encodes to two equal `bin` values, and each `ErrAttachments` case of *Wire* returns it |
| `TestMessagePackNodeFixtures` | `parser` | every committed Node fixture decodes to its expected `Packet` or error: each corpus case with its binary values as `Buffer` and as `ArrayBuffer`, `undefined` and `Date` cases, `client-emit-options` (the bytes of a real `socket.io-client` `emit` with an ack) to the event without `options`, the *rejected by both* fixtures (truncation, trailing bytes, type 5, no `nsp`) and one fixture per deviation; a corpus case without a fixture fails |
| `TestMessagePackExtensions` | `parser` | each case of *Extensions*; an `ArrayBuffer` and a `Buffer` give equal packets; other extension types fail |
| `TestMessagePackLimits` | `parser` | one case per error of *Untrusted input*; per bound an at-limit case passes and limit+1 fails; a map `{type: 2, nsp: "/", data: H}` ending in a header `H` of at most 6 bytes that declares 2^32-1 bytes of str, bin or ext (type 0) or 2^32-1 entries of array or map returns `ErrInvalid`, and `AllocedBytesPerOp` of `testing.Benchmark` stays at most 1 KiB for each |
| `TestMessagePackEncodeConcurrent` | `parser` | 32 goroutines encode one `Packet` with three attachments under `-race`; the `Packet` equals its snapshot and every output equals `testdata/msgpack/concurrent.hex` |
| `TestMessagePackOracleBridge` | `parser` | the bridge of `testdata/msgpack` builds and answers, as `TestOracleBridge` does |
| `TestMessagePackMismatch` | `client` | six cells, each on websocket and on polling (twelve subtests), each closed within 100 ms of the mismatching message with no CONNECT_ERROR, no event handler run and no second handshake within those 100 ms. Server-detected, two cells, reconnection left on: a Go server of each format against a Go client of the other; the server closes, its `SessionClose` hook reports `CloseParseError` and `Connect` returns a non-nil error (the client sees only a closed transport). Client-detected before the ack, two cells, reconnection left on: a raw Engine.IO server answers the CONNECT in the format the Go client does not use; the client closes first, `Connect` returns an error matching `parser.ErrUnexpectedFrame` (JSON client) or `parser.ErrInvalid` (MessagePack client), and `OnConnect` and `OnDisconnect` do not run. Client-detected after the ack, two cells with `WithReconnection(false)`: the raw server acks the CONNECT in the client's format, then sends an EVENT in the other; the client closes first and ends as 2.3C states for a lost session, with `parse error` given once to `OnDisconnect` |
| `TestMessagePackWireFrames` | `client` | on both transports every Socket.IO message is binary (`b` on polling); ping, pong, probe and upgrade stay text |
| `TestMessagePackGoRoundTrip` | `client` | a Go server and a Go client with `FormatMessagePack`, subtests `websocket` and `polling`: CONNECT with auth, an event with nested binary values, an ack in each direction, one of them with binary |
| `TestMessagePackLimitIsolation` | root | an oversize message closes only its own session |
| `TestMessagePackHooks` | root | one scripted session per format gives equal Socket.IO hook calls apart from IDs and durations; packet hooks report binary frames; with `PayloadPreviewBytes` 256 an EVENT with the argument `{"token":"secret"}` leaves the `Preview` of every binary frame of the MessagePack session empty |
| `TestMessagePackNodeClient` | `client` | `socket.io-client` with the parser against the Go server, subtests `websocket` and `polling`: CONNECT with auth, an event without and one with binary values (a `Buffer` and an `ArrayBuffer`, so ext type 0 arrives), an ack in each direction |
| `TestMessagePackNodeServer` | `client` | the same with the Go client against a Node `socket.io` server |
| `FuzzMessagePackDecode` | `parser` | seeded with the Node fixtures, 30 s clean: no panic, and what decodes re-encodes and decodes to an equal `Packet` |

DoD for 2.3M: the first sixteen tests of the table pass under `-race`, counted so that a
missing test fails; `FuzzMessagePackDecode` runs 30 s clean; the oracle passes with the
pinned versions; no 2M PR changes `go.mod`, `go.sum` or the tests and fixtures of
`adapter/codec`; `make g2` passes, at the join gate with a positive fixture (both settings)
and a negative one (a string as `Parser`); V2_PROTOCOL, API.md and CHANGELOG list the
changes, and the commands of `CLAUDE.md` list `SOCKETIO_NODE_INTEROP`. The author of
every 2M PR runs the first block from `v2/` in a clone with complete history (for the
merge-base diff) and records it in the PR body; the join-gate PR also runs the second.

```sh
set -e
go test -race -count=1 ./parser/... ./internal/mpack ./adapter/codec . ./client
go test -count=1 -v -run '^TestWriterGoldenWidths$' ./internal/mpack | grep '^--- PASS: TestWriterGoldenWidths '
git diff --exit-code "$(git merge-base origin/master HEAD)" -- go.mod go.sum 'adapter/codec/*_test.go' adapter/codec/testdata
make g2
```

```sh
set -e
N=$(go test -race -count=1 -json -run '^(TestWriterGoldenWidths|TestParserDefaultIsJSON|TestOptionsParserNormalize|TestServerParserWiring|TestClientParserWiring|TestMessagePackPacketRoundTrip|TestMessagePackNodeFixtures|TestMessagePackExtensions|TestMessagePackLimits|TestMessagePackEncodeConcurrent|TestMessagePackOracleBridge|TestMessagePackMismatch|TestMessagePackWireFrames|TestMessagePackGoRoundTrip|TestMessagePackLimitIsolation|TestMessagePackHooks)$' ./internal/mpack ./parser . ./client | grep -E -c '"Action":"pass","Package":"[^"]+","Test":"Test[A-Za-z]+","Elapsed"')
[ "$N" -eq 16 ]
go test -run '^$' -fuzz '^FuzzMessagePackDecode$' -fuzztime 30s ./parser
R=parser/testdata/msgpack
npm ci --ignore-scripts --no-audit --no-fund --prefix "$R"
[ "$(npm ls --all --prefix "$R" socket.io-msgpack-parser notepack.io | grep -c -F -e socket.io-msgpack-parser@3.0.2 -e notepack.io@2.2.0)" -eq 2 ]
npm test --prefix "$R"
```

Acceptance for 2.3M, from `v2/`: the four Node subtests pass with none skipped (the block
below, the join gate, repeated at the tag that carries 2.3M), and the 5L browser tests
against the pinned Admin UI run once more, through their server-address setting, against
`_examples/admin` started with `-parser msgpack`, the UI's parser set to MessagePack (in the
UI since 0.3.0). The example uses a `replace` directive, so the library code and `go.mod`
of `contrib/admin` do not change.

```sh
set -e
npm ci --ignore-scripts --no-audit --no-fund --prefix parser/testdata/msgpack
export SOCKETIO_NODE_INTEROP=1
J=$(mktemp)
go test -race -count=1 -json -run '^(TestMessagePackNodeClient|TestMessagePackNodeServer)$' ./client > "$J"
[ "$(grep -E -c '"Action":"pass","Package":"[^"]+","Test":"TestMessagePackNode(Client|Server)/(websocket|polling)","Elapsed"' "$J")" -eq 4 ]
if grep -q '"Action":"skip"' "$J"; then exit 1; fi
```

### 2.3R Connection state recovery

Entry: M5. Exit: the Acceptance below; [Milestones](#milestones) names the root minor that
carries it. No gate of M6 or M7 waits for it; when it has passed its join gate before 6A,
the support matrix of Stage 6 lists it. 2.3R adds the connection state recovery of
`socket.io` 4.8.4 (`SessionAwareAdapter` of `socket.io-adapter` 2.5.9, `socket.io-client`
4.8.4) to a server with the memory adapter and to the Go client. A client that reconnects
within a set time after it lost its transport gets back its socket ID, its rooms, its `Data`
and the events it missed. Recovery is off unless an option sets it, as in Node, and no
frozen declaration changes ([API.md](API.md#not-frozen)).

```go
// Options gains the field Recovery.
type RecoveryOptions struct {
    MaxDisconnection time.Duration // how long a session and a packet are kept; zero: no recovery
    RunMiddleware    bool          // false: a recovered CONNECT skips the middleware
    MaxSessions      int           // stored sessions of a namespace; default 16384
    MaxPackets       int           // stored packets of a namespace; default 16384
    MaxBytes         int           // bytes of the stored packets of a namespace; default 8 MiB
}
const DefaultRecoveryMaxDisconnection = 2 * time.Minute // Node's default

func (n *Namespace) Recovery() RecoveryOptions // nil-safe, for adapters in other modules
func (s *Socket) Recovered() bool

// Optional interface of an Adapter, found by type assertion.
type RecoveryStore interface {
    StorePacket(ctx context.Context, pkt parser.Packet, opts BroadcastOptions) (offset string, err error)
    PersistSession(ctx context.Context, s RecoverySession) error
    RestoreSession(ctx context.Context, pid, offset string) (RecoverySession, error)
}
type RecoverySession struct {
    ID     SocketID
    PID    string
    Rooms  []Room
    Data   any             // the value of SetData; a store in this process keeps it as it is
    Missed []parser.Packet // set by RestoreSession, oldest first
}
var ErrNoSession error // RestoreSession: no such session, an expired one or an offset it does not hold

// In client/.
func (c *Client) Recovered() bool
func (s *Socket) Recovered() bool
```

- **Selection.** A zero `MaxDisconnection` turns recovery off: every existing literal keeps
  the wire of 2.3S, a CONNECT ack with `sid` only and no added argument, and the members
  `pid` and `offset` of a CONNECT are ignored. `Options.Normalize` rejects a negative value
  of every field; a zero bound selects its default. A namespace recovers only when its
  adapter is a `RecoveryStore`, which the memory adapter is. On any other adapter the
  namespace works as without the option, and its creation writes one WARN record; Node
  sends a `pid` there and never recovers.
- **Session.** Once its middleware has passed, a socket of such a namespace gets a private
  ID, the `pid`, of at least 120 random bits, and its CONNECT ack is
  `{"sid":"...","pid":"..."}`. The `pid` is a credential: who presents it gets the socket,
  by default without the middleware. It appears in no log record, hook value,
  `RemoteSocket`, observation or Admin UI event.
- **Stored packets.** A packet is stored when it is an Event without attachments and without
  an ack ID that is not volatile (2.3F), whether it goes to one socket or to a broadcast.
  Events that ask for an ack and volatile events are not stored, and a client misses them,
  as with Node. Events with binary values are not stored either, which is a decision of
  2.3R: Node stores them, appends the offset to them and sends them again.
  - The server appends the offset that `StorePacket` returns, an opaque string that is
    unique in its store, as the last element of the payload array. The handlers of the peer
    therefore get one more argument, as from Node. A broadcast is still encoded once.
  - An emit to one socket is stored with the ID room of the socket as its only room. What a
    middleware sends to its socket, which is in no room yet, is not stored.
  - `StorePacket` and the queueing of the packet on its local recipients are one step with
    respect to the other stored packets of the namespace, so the packets in the outbound
    queue of a socket follow the order of the store. A client reports only the last offset
    it read; a packet stored earlier and queued later would be lost for it. With recovery
    on, the stored sends of a namespace therefore run one at a time; with it off no send
    path changes.
  - The 2.4 hooks and the observation of 5L report the arguments of the application, without
    the offset.
- **End of a socket.** A socket with a `pid` is persisted when it ends after its CONNECT ack
  was queued, or after it was recovered, with a reason that a client answers by reconnecting,
  `server shutting down` excepted: `transport close`, `transport error`, `ping timeout`,
  `parse error`, `write buffer full` and `handler queue full` (2.3 *Disconnect reasons*). The
  session holds the ID, the `pid`, the rooms of `LastRooms` (2.3F) and the value of
  `SetData`, all taken in the step that ends the socket; `PersistSession` is called outside
  the lock of the socket. `Socket.Disconnect`, `Socket.Close`, a DISCONNECT of the client and
  `connect timeout` persist nothing. Neither do `Server.Shutdown` and `Server.Close`: the
  store ends with `Adapter.Close`, so after a restart every client gets a new session. Node
  also persists at `server shutting down`, into a store that ends with its process.
- **CONNECT with a `pid`.** When the payload of a CONNECT has the string members `pid` and
  `offset`, the CONNECT task (2.3 *CONNECT tasks*) calls `RestoreSession` before the
  middleware, off the reader and within `ConnectTimeout`.
  - A session is returned once: the store forgets it, and a second CONNECT with the same
    `pid` gets a new socket. Node keeps it until it expires and can give one ID to two
    sockets.
  - `Missed` holds the stored packets after `offset` whose rooms and exclusions select the
    rooms of the session, by the rule of Node's `shouldIncludePacket`. They count toward
    `OutboundQueueGroups` and `OutboundQueueBytes` of the session; when they do not fit,
    the CONNECT goes on as one without a session.
  - A restored socket has the ID, the `pid`, the rooms and the `Data` of the session, so
    `Data[T]` returns the stored value, and `Recovered` returns true. The middleware is
    skipped unless `RunMiddleware` is set, as with Node's `skipMiddlewares`. `OnConnect`
    runs and can reject, as for every socket. The CONNECT ack is followed by the missed
    packets in their order, before any other packet for the socket (2.3 *Packets before the
    CONNECT ack*).
  - Without a session, with an expired one, with an offset the store no longer holds or
    after an error of the store, which is logged, the CONNECT goes on as one without a
    `pid`: a new ID, a new `pid` and `Recovered` false. So does that of a client that has
    read no stored packet and sends no `offset`, and of one that reconnects before the
    server has seen the loss of its old session, both as with Node.
- **Bounds.** The store of a namespace holds at most `MaxSessions` sessions and `MaxPackets`
  packets of `MaxBytes` in all and drops the oldest first; it also drops what is older than
  `MaxDisconnection`, on a timer that ends with `Adapter.Close`. A client whose session or
  offset was dropped gets a new session. `Data` values are kept by reference and are not
  counted. Node bounds its store by time only. A stored session does not keep a child of a
  dynamic namespace in use (2.3F *Bound and removal*): its store goes with its adapter.
- **Go client.** Each namespace socket keeps the `pid` of its last CONNECT ack and the last
  offset. No option selects this, as in `socket.io-client`.
  - *Offset.* On a namespace whose ack had a `pid`, the last argument of an Event without an
    ack ID is the offset when it is a JSON string, the rule of `socket.io-client`. The
    client records it when the event leaves the handler queue, so an event that was queued
    and not started at the loss is sent again.
  - *Arity.* The typed handlers already decode an event that carries an offset, by the
    rule of 2.3C (2.3 *Offset argument*), which 2.3R does not change. The offset of an
    event decoded that way is recorded as that of any other.
  - *Reconnection.* The CONNECT of a reconnection adds `pid` and `offset` to the `WithAuth`
    payload when that is absent or a JSON object; a member of the payload with the same name
    wins, as `Object.assign` does in the Node client. `Recovered` returns true when the ack
    repeats the `pid`; `OnConnect` then runs with the same socket ID, where 2.3
    *Reconnection* gives a new one. Pending acks still end at the loss, and the emits queued
    meanwhile are sent after the ack.
- **Observability.** `SocketInfo` gains `Recovered bool`. `contrib/otel` sets it on the
  connect span and counts the CONNECTs that carried a `pid` by result, recovered or not;
  `docs/OBSERVABILITY.md` lists both. 5L observes a recovered socket as a connection with
  the ID and the rooms of the socket whose end it observed before.
- **Differences from Node**, which R2 records in `docs/V2_PROTOCOL.md`: the missed packets
  follow the CONNECT ack, so `socket.io-client` emits them after `connect` and not before;
  a session is restored once; the store has bounds; `server shutting down` persists nothing
  and the two overflow reasons do; a namespace without a store sends no `pid`; hooks and
  observation do not see the offset.
- Out of scope: recovery across servers. The adapters of Stage 4b are no `RecoveryStore`,
  as Node's `@socket.io/redis-adapter` restores no session; Node recovers in a cluster only
  with its Redis Streams or MongoDB adapter ([Out of scope](#out-of-scope)).

One stage is one PR, under the rules and the common DoD of *Stages to the single server with
Admin UI*. R1 precedes R2, so that no root tag carries a server that restores sessions
together with a Go client that cannot ask for one.

| Stage | After | Content | Owned files | Budget |
| --- | --- | --- | --- | --- |
| R1 | M5 | the Go client: `pid`, offset, `Recovered` | `client/` | 200/600 |
| R2 | R1 | `RecoveryOptions`, the `pid`, `RecoveryStore` and its memory implementation, the stored sends, the end of a socket, the CONNECT with a `pid`, the bounds, `SocketInfo.Recovered` and `contrib/otel` | new `recovery.go` and `recovery_test.go`; `options.go`, `namespace.go`, `connect.go`, `socket.go`, `session.go`, `outbound.go`, `event.go`, `local.go`, `adapter.go`, `observer.go`, `bench_test.go`, `contrib/otel/`, `docs/OBSERVABILITY.md`, `docs/V2_PROTOCOL.md` | 550/1400 |
| R3 | R2 | the Node cases in both directions; the `-recovery` flag of the single-server profile of `_examples/chat` with a control of its page that closes the transport; `docs/MIGRATION.md` and `v2/README.md` | `internal/conformance/`, `_examples/chat/`, `docs/` | 0/500 |

| Stage | Command of the DoD | Accepted when |
| --- | --- | --- |
| R1 | `go test -race -run '^TestClientRecovery$' ./client/` | against a scripted Engine.IO server: the CONNECT of a reconnection carries the `pid` and the last offset beside the members of `WithAuth`, and a `pid` of that payload wins; it carries no `offset` before the first stored event and neither member on a namespace whose ack had no `pid`; `Recovered` is true only when the ack repeats the `pid`, and `OnConnect` then gets the same socket ID; an event that waited behind a blocked handler at the loss does not move the offset; three namespaces of one client keep their own `pid` and offset; the offset of an event that a `NewEvent[string]` handler got by the rule of 2.3C is the one the next CONNECT carries |
| R2 | `go test -race -run '^TestRecovery' .`, `make contrib` and `go test -run '^$' -bench '^(BenchmarkBroadcast\|BenchmarkEventDispatch\|BenchmarkRecovery)$' -benchmem -count 10 .` | on both transports: with zero `Recovery` the packets equal those of 2.3S and a CONNECT with a `pid` gets a new socket; after each reason that persists, a client that reconnects has its ID, its rooms, the same `Data` value and `Recovered` true, and reads the events emitted to it and broadcast to its rooms meanwhile once and in order, after the CONNECT ack and before an emit of `OnConnect`, with none of a room it had left or of a broadcast that excluded it; after `Disconnect`, `Close`, a DISCONNECT of the client, `connect timeout`, `MaxDisconnection` on a clock of the test, an unknown `pid`, an unknown offset, a CONNECT without `offset`, a second use of the `pid`, missed packets above the outbound budget and a restart of the server, it gets a new ID, a new `pid` and `Recovered` false; the middleware is skipped by default and runs with `RunMiddleware`, and a rejection by it or by `OnConnect` gives the CONNECT_ERROR and leaves no session; a binary event (by the decision of 2.3R; in Node it carries an offset and is sent again), an event with an ack and a volatile one carry no offset and are not sent again; while 16 goroutines emit and broadcast to one socket whose transport is cut 100 times, the client reads every stored event once and in the order of the store; each of the three bounds drops the oldest entry and the heap of the store stays within `MaxBytes` under 1 000 000 stored events; no goroutine remains after `Close`; a namespace on an adapter without `RecoveryStore` sends no `pid` and no offset and writes one record; no record, hook value, snapshot or observation of the run contains a `pid`, and the observed arguments have no offset; with zero `Recovery`, `benchstat` of `BenchmarkBroadcast` and `BenchmarkEventDispatch/no-hooks` against the merge base shows 0 added allocs/op and at most 2% more time; the results of `BenchmarkRecovery` (a stored broadcast, a restore of 1000 packets) are in `CHANGELOG.md` with host, versions and command |
| R3 | `make conformance` and `make examples` | over polling, over websocket and with the upgrade, `socket.io-client` 4.8.4 against the Go server: after `socket.io.engine.close()` the client has `recovered` true and the same `id` and gets the events emitted meanwhile once and in order; after `MaxDisconnection` it has `recovered` false and a new `id`; the same case against the Node server gives the same events, the order of `connect` and the missed events apart; the Go client against a Node server with `connectionStateRecovery` recovers, and its typed handlers decode the events that carry an offset; the example builds with the flag |

DoD for 2.3R: the three commands above pass under the common DoD, counted so that a missing
test fails; `make g2` passes with a positive fixture for `Options.Recovery` and for a
`RecoveryStore` of another module; `docs/V2_PROTOCOL.md` has the differences from Node and
no longer lists recovery as missing, `docs/API.md` and `CHANGELOG.md` list the declarations,
and `docs/MIGRATION.md` says that a stored event has one more argument.

Acceptance for 2.3R: the owner starts the single-server chat of `_examples/chat` with
`-recovery 2m` and opens two tabs in one room. The first tab closes its transport with the
control of the page; while it reconnects, the second sends three messages. The first tab
shows them once and in order, `recovered: true` and its former socket ID, and gets the next
message of the room without joining again. With `-recovery 2s` and the first tab offline
for longer, it shows `recovered: false` and a new ID. The first case is repeated with the
Go client of the example.

### 2.3J JSON passes and copies of an event

Entry: `BenchmarkAckEcho` and the direct decoding of a lone placeholder are on `master`. Exit:
the Acceptance below. No gate of another stage waits for it. 2.3J changes no byte on the wire
and, before the decision D2, no exported declaration: the text of a value stays that of
`encoding/json`. It reduces what the server and the Go client spend on the JSON text and on
the attachments of an event.

**Measured.** Apple M1 Max, Go 1.26.0, `-cpu 1`, medians of 3, on a machine that ran other
work. J1 repeats them with 10 samples as its base.

| Benchmark | Result |
| --- | --- |
| `BenchmarkAckEcho/text`, a JSON string of 64 KiB with its acknowledgement | 2.6 ms, 2128 KiB, 149 allocs |
| the same built with `GOEXPERIMENT=jsonv2`, no change of code | 1.1 ms |
| `BenchmarkAckEcho/binary`, an attachment of 64 KiB | 0.12 ms, 601 KiB, 282 allocs: nine buffers of the size of the attachment |
| `BenchmarkEventDispatch/no-hooks`, 64 characters with an acknowledgement, no transport | 9.4 us, 12.5 KiB, 101 allocs; `checkDepth` has 0.91 s of the 1.96 s of the benchmark loop |

An event with its acknowledgement goes through a scanner of `encoding/json` twelve times.
On arrival: `check` (`json.Valid`, then `checkDepth`, a walk of `json.Decoder.Token`),
`EventArguments` (`json.Unmarshal` into raw elements: a validity scan and a decode),
`Arguments.Validate` in the codec (`json.Valid`, `checkDepth`) and `json.Unmarshal` into the
value (a validity scan and a decode). On the way out: `json.Marshal`, `json.Valid` in
`AckPacket`, and `check` again in `Encode`. That is six validity scans, three depth walks,
two decodes and one encode, where one scan, one decode and one encode are needed.

An attachment is copied by `Assembler.Binary`, `EventArguments`, the codec on arrival, the
codec on the way out, `AckPacket` and `Encode`: the exported contract of `parser` states each
copy, and the runtime calls these functions one after the other. The other three buffers are
the read of the message, the buffer of the packet writer and the buffer of `wsutil`, which
its pool does not hold for a message above 65 522 bytes.

Candidate packages, one run of 0.5 s each with a scratch program that is not in the
repository, so these numbers are an observation and no measurement of the project; D2 is
taken on the benchmarks that J3 commits first.

| Package | `Valid` 64 KiB | `Unmarshal` 64 KiB | `Marshal` 64 KiB | `Valid` 110 B | `Unmarshal` 110 B | `Marshal` 110 B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `encoding/json`, Go 1.26.0 | 159 us | 294 us | 69 us | 350 ns | 1493 ns | 303 ns |
| `github.com/go-json-experiment/json` v1.27.2 (`jsontext` for `Valid`) | 43 us | 53 us | 58 us | 176 ns | 578 ns | 532 ns |
| `github.com/goccy/go-json` v0.12.0 | 18 us | 18 us | 13 us | 86 ns | 268 ns | 172 ns |
| `github.com/bytedance/sonic` v1.16.0, `ConfigStd` | 3.7 us | 43 us | 45 us | 166 ns | 636 ns | 695 ns |
| `github.com/json-iterator/go` v1.1.12, compatible configuration | 53 us | 65 us | 158 us | 230 ns | 398 ns | 378 ns |
| `github.com/segmentio/encoding` v0.5.4 | 7.1 us | 16 us | 29 us | 97 ns | 375 ns | 215 ns |

The depth walk by tokens took 332 us and 3943 ns with 81 allocations in `encoding/json`,
77 us and 564 ns with 7 in `jsontext`. `encoding/json/v2` is behind `GOEXPERIMENT=jsonv2` in
Go 1.26.12, 1.27.5 and 1.28rc1.

- **J1. One scan.** No decision is needed. `parser` gets one unexported scanner: a single pass
  over a value that accepts what `json.Valid` accepts and nothing else, returns `ErrDepth`
  past `Limits.MaxDepth` and for the 10 000 levels that `validJSON` reports today, tells
  whether the value can hold a placeholder, and gives the bounds of the elements of a
  top-level array. `check`, `Arguments.Validate`, `arrayPacket`, `splitArray` and
  `checkEventName` use it; `checkDepth` and the `json.Decoder` walks are removed. Every
  exported function still validates what it is given, so an event has eight passes, five of
  them of the scanner. No dependency is added.
- **J2. One crossing of the parser border.** Decision D1. The server and the Go client get a
  path on which a value that the assembler has accepted is not validated again, the text
  that the codec has just written is not validated again, an attachment is copied once
  between the transport and the handler and not at all between the handler's result and the
  packet writer, and `client` takes the message of its connection from the buffer of the
  connection, as the server does. The exported functions of `parser` keep their contracts and their
  copies. D1 is how the runtime reaches that path: (a) the implementation moves to a new
  package under `internal/`, which `parser`, the root and `client` import, and the exported
  functions become its validating and copying callers, with no new exported declaration;
  or (b) `parser` exports functions whose contract is the shared memory. Proposed: (a).
- **J3. The package that converts a value.** Decision D2. Its first PR commits the comparison
  above as benchmarks and as a differential test in `_experiments/json` (its own module, so
  that no candidate enters `v2/go.mod`): a string of 64 KiB, an object of 110 bytes, a struct
  with a `Binary`, and the values of the `parser` tests, for which each candidate has to give
  the bytes and the errors of `encoding/json` (names of fields and their matching, `omitempty`,
  the escaping, invalid UTF-8, duplicate keys, numbers, nil slices and maps, the `Marshaler`
  and `TextMarshaler` types). The options:
  - A. `encoding/json` stays. A job `make test-jsonv2` runs the module with
    `GOEXPERIMENT=jsonv2`, as the root module has, and `v2/README.md` names the flag. No
    dependency, no declaration. Proposed now, whatever else is chosen.
  - B. The application gives the two functions: an option of the server and of the client with
    `Marshal` and `Unmarshal`, `encoding/json` when it is nil. The module gets no dependency;
    what a value looks like on the wire is then the application's choice.
  - C. Another package becomes the default. Not proposed: a value of an application would
    change where that package differs from `encoding/json`, `sonic` and `goccy/go-json` rest on
    `unsafe` and on generated or assembly code, and J1 and J2 remove most of the cost without it.
  - D. `encoding/json/v2`, or `go-json-experiment/json` until the standard package has left
    its experiment, with the options that keep the behaviour of v1. Its unmarshalers of a
    type give J4 a direct way. Proposed when the standard package needs no build flag.
- **J4. An attachment inside a value.** After D2. A field, an element or a map value of bytes
  still takes the base64 path that the lone placeholder had, about 0.5 ms for 64 KiB. With D
  it is an unmarshaler of the byte slice types; with A or B the placeholders are replaced
  before `json.Unmarshal` and the attachments assigned to the decoded value after it. The
  first commit adds `BenchmarkAckEcho/binary-in-struct`.
- **J5. The websocket write buffer.** No decision is needed. On a server connection with
  `WriteBufferSize` zero, the packet writer reserves the room of the frame header before the
  data and writes the message from its own buffer in one call, without the `wsutil` writer.
  A client connection and a positive `WriteBufferSize` write as today.

2.3M and 2.3R change `parser/` and the send paths of the root: the later PR rebases. The
thresholds below are estimates from the shares above; the owner confirms them with D1 and D2.

| Stage | Command (from `v2/`; benchmarks with `-count 10` and `benchstat` against the merge base) | Result |
| --- | --- | --- |
| J1 | `go test -race ./parser/`; `go test -run '^$' -fuzz '^FuzzScan$' -fuzztime 60s ./parser/`; `make conformance`; `BenchmarkEventDispatch/no-hooks`, `BenchmarkAckEcho`, `BenchmarkBroadcast` | `FuzzScan`: for every input the scanner gives the verdict of `json.Valid`, the depth error of the removed `checkDepth` and the elements of `json.Unmarshal` into raw messages; the other fuzz targets and the tests of `parser` pass unchanged; `EventDispatch/no-hooks` takes at most 75% of its time with fewer allocations, `AckEcho/text` at most 50%, and `AckEcho/binary` and `Broadcast` no more than 2% above their base |
| J2 | `go test -race ./...`; `make g2`; `make conformance`; `make contrib`; the same benchmarks and `BenchmarkEmitWithAck` of `client` | no exported declaration changes with (a), `docs/API.md` lists the additions with (b); a handler and an `OnRaw` callback may change what they get without an effect on a later event, a hook or another recipient, which a test shows for a broadcast to two sockets; `AckEcho/text` takes at most 25% of the base of J1 and `AckEcho/binary` allocates at most 384 KiB; `EventDispatch/no-hooks` takes at most 60% of the base of J1 |
| J3 | `make experiments`; with A `make test-jsonv2` in CI | the benchmarks and the differential test of every candidate are in `_experiments/json`, and its `README.md` has the table with host, versions and command; with A the job is part of `ci-ok` |
| J4 | `go test -race ./parser/ .`; `BenchmarkAckEcho/binary-in-struct` | for the shapes of `TestJSONEncodeShapes` the decoded values equal those of the base64 path, errors included; the benchmark takes at most 50% of the time of its first commit |
| J5 | `go test -race ./engineio/transport/websocket/`; `TestNodeOracle`; `BenchmarkWriteMessage`, `BenchmarkBroadcast` | the bytes on the wire are those of the `wsutil` writer for 0, 125, 126, 65 535 and 65 536 bytes of data; a failed write closes the connection as today; `WriteMessage/server/64KiB` allocates one buffer of the message |

DoD for 2.3J: the commands of the stages pass under the common DoD; `CHANGELOG.md` has the
benchmark results of each stage with host, versions and command; `docs/V2_PROTOCOL.md` and
`docs/API.md` change only with D1 (b) or D2 B.

Acceptance for 2.3J: on one host the owner runs `go test -run '^$' -bench
'^(BenchmarkAckEcho|BenchmarkEventDispatch)$' -benchmem -count 10 .` on the merge base of J1
and on the head of the last stage, and `benchstat` shows `AckEcho/text` at 25% of its time or
less, `EventDispatch/no-hooks` at 60% or less and `AckEcho/binary` at 384 KiB or less;
`make conformance` passes on that head.

### 2.4 Observability

Depends on 2.1 (server ping ticker, close reasons), 2.2 (`Adapter`) and 2.3 (`Socket`
context, typed events, `AckTimeout`). Tracing and metrics go through two hook structs in
the root module with no external dependency; the OpenTelemetry bridge is the separate
module `contrib/otel`. `LoggingHooks` produces the session and namespace boundary
records described by the [v1 logger contract](../logger/logger.go).
*Tests without a Go client.* 2D and 2.4 precede 2.3C. Their peers are the Engine.IO client
(`engineio/client`) with `parser` packets, as in the runtime tests of S1a, and Node's
`socket.io-client` 4 where a browser or its reconnection matters; "clients" in the logger
gate are Engine.IO dialers. 2.3C adds the cases of the Go client to the same tests: its
logger, its dial failures and its `OnError` levels.
A handshake that the root refuses with 503 after `Shutdown` began has the hooks and the
record of every other rejected handshake: the root closes its Engine.IO server, which refuses the
handshake with the reason `server closed`. A standalone Engine.IO server does so after `Close`.

Every hook must have an exercised fire point and a corresponding log
record; the coverage test verifies both. The Engine.IO hook types are defined in
`engineio/hooks.go`:

```go
package engineio

type SessionInfo struct{ SID, Transport, RemoteAddr string }
type PacketInfo struct{ Type packet.Type; Frame frame.Type; Bytes int; Preview []byte }
type HandshakeResult struct{ Result string; Err error; Duration time.Duration }
type CloseReason string // "transport close", "transport error", "ping timeout", "forced close", "server shutting down", "parse error"

type Hooks struct {
    HandshakeStart  func(ctx context.Context, r *http.Request) context.Context
    HandshakeEnd    func(ctx context.Context, s SessionInfo, r HandshakeResult)
    RequestRejected func(ctx context.Context, r *http.Request, reason string, err error)
    SessionOpen     func(ctx context.Context, s SessionInfo) context.Context // becomes Lifecycle.LifetimeContext()
    SessionClose    func(ctx context.Context, s SessionInfo, reason CloseReason, err error, d time.Duration)
    UpgradeStart    func(ctx context.Context, s SessionInfo, from, to string) context.Context
    UpgradeEnd      func(ctx context.Context, s SessionInfo, from, to string, err error)
    PacketRead      func(ctx context.Context, s SessionInfo, p PacketInfo)
    PacketWrite     func(ctx context.Context, s SessionInfo, p PacketInfo)
    PingSent        func(ctx context.Context, s SessionInfo)
    PongReceived    func(ctx context.Context, s SessionInfo, rtt time.Duration)
}

func ChainHooks(hs ...*Hooks) *Hooks // Start funcs thread ctx left to right; nil fields are skipped
func LoggingHooks(l *slog.Logger) *Hooks
```

The 2.0 skeleton declares `ChainHooks` and `LoggingHooks` of both packages with these
signatures and returns nil (no observer); 2.4 supplies the behaviour. Result and reason
strings the roadmap does not enumerate (upgrade results, request-rejection reasons,
disconnect reasons, adapter results) are defined by 2.4 in `docs/OBSERVABILITY.md` and
added as constants; the hook signatures stay strings.

```go
package socketio

type SocketInfo struct{ SID, SocketID, Namespace string }
type EventInfo struct{ Socket SocketInfo; Event string; AckID uint64; NeedAck, HandlerFound bool }
type EventResult struct{ Result string; Err error; AckQueued bool; Duration time.Duration }
type EmitInfo struct{ Socket SocketInfo; Event string; AckID uint64 }
type BroadcastInfo struct{ Namespace, Event string; Rooms, Except []Room; Local bool }
type AdapterMessage struct{ Namespace, Kind string; Bytes int } // Kind: broadcast, request, response

type Hooks struct {
    ConnectStart    func(ctx context.Context, s SocketInfo) context.Context
    ConnectEnd      func(ctx context.Context, s SocketInfo, err error, d time.Duration)
    Disconnect      func(ctx context.Context, s SocketInfo, reason string, d time.Duration)
    EventStart      func(ctx context.Context, e EventInfo) context.Context // values reach the handler ctx
    EventEnd        func(ctx context.Context, e EventInfo, r EventResult)
    Emit            func(ctx context.Context, e EmitInfo)
    MessageQueued   func(ctx context.Context, e EmitInfo)
    EmitStart       func(ctx context.Context, e EmitInfo) context.Context
    EmitEnd         func(ctx context.Context, e EmitInfo, err error, rtt time.Duration)
    BroadcastStart  func(ctx context.Context, b BroadcastInfo) context.Context
    BroadcastEnd    func(ctx context.Context, b BroadcastInfo, result BroadcastResult, err error)
    WriteBufferFull func(ctx context.Context, s SocketInfo)
    AdapterPublishStart func(ctx context.Context, m AdapterMessage) context.Context
    AdapterPublishEnd   func(ctx context.Context, m AdapterMessage, err error, d time.Duration)
    AdapterReceiveStart func(ctx context.Context, m AdapterMessage) context.Context
    AdapterReceiveEnd   func(ctx context.Context, m AdapterMessage, err error, d time.Duration)
}

func ChainHooks(hs ...*Hooks) *Hooks
func LoggingHooks(l *slog.Logger) *Hooks
func (n *Namespace) Hooks() *Hooks // nil-safe wrapper methods for adapters in other modules
```

Hook lifecycle contract (result/reason values are documented closed enums):

| Operation | Start | Exactly one terminal notification | Data / failure handling |
| --- | --- | --- | --- |
| New-session handshake | HandshakeStart before checker/accept | HandshakeEnd on success or every failure path | result, duration, error; SID may be empty on rejection |
| Invalid request for an existing session | none | RequestRejected | log diagnostic only; never counted as a new handshake |
| Transport upgrade | UpgradeStart | UpgradeEnd on success, timeout, rejection or close | original/target transport; change current transport only on success |
| Namespace connect | ConnectStart | ConnectEnd | count socket only after CONNECT queued successfully; a CONNECT that ends while it waits, or that arrives while the session drains, has neither call; `Disconnect` fires only after a successful `ConnectEnd` (2.3 *Disconnect reasons*) |
| Inbound event | EventStart, including unknown/decode-error cases | EventEnd after handler/ack enqueue or rejection | ok, error, no_handler, decode_error, closed; AckQueued is not wire delivery; `HandlerFound` is true only when a descriptor handler is registered for the name, so an event that `OnRaw` handles has false and the result of the `RawHandler` |
| Emit with ack | EmitStart before enqueue | EmitEnd on reply, timeout, cancellation, enqueue failure or disconnect | one pending increment/decrement; result includes canceled and error |
| Broadcast | BroadcastStart | BroadcastEnd | partial local enqueue count and broker acceptance; never infer remote delivery |
| Adapter publish / receive | corresponding Start | corresponding End on success/error | byte size, duration; receive spans encompass decoding and local dispatch |

`RequestRejected` also logs failed initial requests but does not increment handshake
metrics: `HandshakeEnd` is their sole counter/duration source. `SessionOpen` fires
only after a successful handshake, and each open has one close. Hooks receive
borrowed metadata only for the duration of the call; observers retaining it must
copy. `PacketRead`, `PacketWrite`, `PingSent`, `PongReceived` and the redactor must return soon and
must not write to a session; they may close the session or the server. The same holds for a
log handler while it has one of their records (`engineio: packet`, `engineio: ping`,
`engineio: pong`), and always for its `Enabled`. The other hooks, and a log handler with
any other record, may write to the session and close it. A slow packet hook slows the writers
and the reader of its session: what waits for it is never more than the writes in progress, one
packet that the reader has read, the two that each upgrade reads, and the control packets that the
session itself writes. The goroutines of the heartbeat and of an upgrade wait for nobody and make
at most two calls of a packet hook each time they have a packet.
`PacketRead` and `PacketWrite` fire for every packet, and `PacketInfo.Bytes` is the
size of its payload without the packet type and before base64. `PacketInfo.Preview` is capped
at 256 bytes, excludes auth-bearing CONNECT
payloads and is empty by default. Add `engineio.Options.PayloadPreviewBytes` as an
explicit opt-in; capture only for an enabled consumer (TRACE for `LoggingHooks`),
apply redaction before delivery and never retain whole frame buffers for a preview.
The owning Socket.IO layer supplies protocol-aware redaction; Engine.IO does not
import the Socket.IO parser. Standalone Engine.IO applications supply their own
payload redactor. The redactor type and its `engineio.Options` field are defined and added
by 2.4E, because the boundary hands unredacted packet bytes to a trusted component and
follows from the fire points; the 2.0 skeleton declares only `PayloadPreviewBytes` (0 to
256) and `PacketInfo.Preview`. Callback retention rules and disabled-capture behaviour are tested.
The redactor can leave a preview empty. `socketio.Options.PreviewExclude`, a list of namespace
names added by 2.4S, uses that: the Socket.IO redactor leaves the previews of all packets of
these namespaces empty in both directions, attachments included. An attachment is a packet
of its own without a namespace, so the redactor of 2.4E gets the session ID and the direction
of each packet and is called in the order of the packets of one session and direction: the
Socket.IO redactor keeps the namespace of the last envelope for each. Engine.IO knows no
namespace, so 2.4E defines the redactor only. `admin.Instrument` adds the admin namespace, whose
`session` event carries a credential.
A Socket.IO server needs only `PayloadPreviewBytes`: the redactor is its own. That of the
application, when it sets `Engine.PayloadRedactor`, gets every packet too, and shows nothing that
the Socket.IO redactor hides. An envelope whose namespace cannot be told is hidden.
Keep preview collection disabled when no redactor is configured; enabling TRACE
alone never enables v2 payload capture; v1 never logs payloads.

Start hooks thread context left to right; terminal hooks run right to left so
cleanup unwinds. Install `ChainHooks(opts.Hooks, LoggingHooks(log))`: tracing creates
the span before its start log, and terminal logging runs before span completion.
Session context is detached from HTTP cancellation per 2.0; the OTel bridge retains
the handshake span context for links while clearing the active parent for new event
spans. Test hook ordering and trace IDs on both start and terminal log records.
Serialize session open/upgrade/close notifications per session so gauge transfers
cannot race with close. Event contexts are retained with queued jobs and receive
their terminal hook even if shutdown discards the job before the handler runs.

Implementation split:

- **2.4E:** fire Engine.IO hooks from handshake, session, upgrade, packet and
  heartbeat paths according to the lifecycle table. Count packet bytes at the
  reader/writer boundary, including error paths.
- **2.4S:** fire Socket.IO hooks from namespace/event/ack/queue/broadcast paths;
  adapters call paired hooks through `Namespace.Hooks()`. Pass the values of the
  context returned by `EventStart` to the handler, without its deadline or cancellation
  (2.3 *v1 continuity*, *Contexts*).
- **2D:** propagate instance loggers before E/S instrumentation is merged.

Instance logger contract (wave 2D): resolve Socket.IO Logger > Engine Logger >
`logger.Log`; standalone engine servers and clients/dialers accept their own
logger. Nil fallback follows the current `slog.Default()`. Propagate the selected
logger through sessions, namespaces, codecs, transports and pre-session dial
failures. Stateless codecs may return errors for their owner to log once.
`Namespace.Logger()` returns the selected logger, passed through `logger.Wrap`, for
adapter/contrib diagnostics, also to the factory that creates the adapter; it is nil only for a
nil or zero `Namespace`. Copy inherited options;
do not mutate caller options, shared transports or the application's default logger.
A record holds the `sid`, as a correlation key, although it lets its holder act for an
open polling session; it holds no other credential, and its string and error values are
cut at 1024 bytes. The godoc of package `logger` owns these rules and the list of the
goroutines on which a handler runs.

Every instance logger passes through `logger.Wrap`, preserving handler, attributes
and groups. `SOCKETIO_LOG_LEVEL` is read once at init; a valid value or runtime
`logger.Level.Set` overrides levels process-wide. `LevelUnset` delegates Enabled
to each handler. Invalid environment values warn once and act as unset. TRACE is
`slog.LevelDebug-4`, rendered by opt-in `logger.ReplaceAttr`. No logger backend
dependency is added; injected broker-client internal logs remain application-owned.

**Logging and overhead.** The inline boundary records are removed where a
hook now exists, and `LoggingHooks` emits the same messages and keys. It also emits the
records not emitted by v1, with these keys:

| Layer | Message | Level | Keys |
| --- | --- | --- | --- |
| engineio | `engineio: handshake start`, `engineio: handshake end` | TRACE | `sid`, `transport`, `remote_addr`, `result`, `duration`, `err` |
| engineio | `engineio: upgrade start`, `engineio: upgrade end` | DEBUG | `sid`, `from`, `to`, `err` |
| engineio | `engineio: packet` | TRACE | `sid`, `dir` (`in`, `out`), `pkt_type`, `frame`, `bytes`, `payload` |
| engineio | `engineio: ping`, `engineio: pong` | TRACE | `sid` |
| socketio | `socketio: event` | TRACE | `sid`, `nsp`, `event`, `ack_id`, `handler_found`, `duration`, `err` |
| socketio | `socketio: ack` | TRACE | `sid`, `nsp`, `ack_id`, `dir` |
| socketio | `socketio: emit` | TRACE | `sid`, `nsp`, `event`, `ack_id` |
| socketio | `socketio: broadcast` | TRACE | `nsp`, `event`, `recipients` |
| socketio | `socketio: handler error` | WARN | `sid`, `nsp`, `event`, `err` |
| socketio | `socketio: unhandled error` | WARN | `sid`, `err`, `nsp` when it is known |
| socketio | `socketio: packet dropped` | DEBUG | `sid`, `nsp`, `type` |
| socketio | `socketio: session close failed` | DEBUG | `sid`, `err` |

In v2, `socketio: handler error` (WARN) replaces v1's `socketio: unhandled error` for
handler errors. These v1 triggers keep `socketio: unhandled error`: decode errors, the
encoding error of a handler result and an overflow. A namespace name that the client chose
is cut to 256 bytes in a record. So do five triggers new in v2: a queued message that the
transport refuses, a CONNECT to an unknown namespace, for which v1 logs only
`socketio: connect without handler`, an unknown event without `OnRaw`, which v1 dropped
silently when the socket had no per-socket middleware (`Conn.Use`), a `Data` value that
cannot be encoded, and the `Data` of a `ConnectError` that is left out.
Two v1 triggers have no `socketio: unhandled error` in v2: a middleware or `OnConnect`
rejection, which v1 logs when no `OnError` is registered and which v2 has only in the `err` of the
boundary record `socketio: namespace connect` at DEBUG, and an emit's encoding error, which is
returned to its caller. The [`logger` package documentation](../logger/logger.go) owns the levels
of the v1 records. Both v2 records log WARN unless an
`OnError` handler receives the error (the namespace's on the server, 2.3S; the client's,
2.3C; the table in 2.3 *v1 continuity*, *Callbacks*), which then lowers them to at most
DEBUG. No `Hooks` field, chained or not
(including `LoggingHooks`, the OTel bridge and `contrib/admin`), counts as a registered
error handler.
On top of these it adds `rtt` on pong, `rooms`, `except` and `local` on broadcast, `result` on
event, `event`, `rtt` and `err` on ack, and
`socketio: adapter publish` / `socketio: adapter receive` start/end lines at `TRACE`. The
hooks that the table leaves out have `socketio: namespace connect start`, `socketio: event start`,
`socketio: broadcast start` and `socketio: message queued` at `TRACE`, the boundary records
`socketio: namespace connect` and `socketio: disconnect` at DEBUG, and for `WriteBufferFull` the
`socketio: unhandled error` of the overflow. A new connection has no record of its own in this
layer: `engineio: session open` has the session ID and the address. [OBSERVABILITY.md](OBSERVABILITY.md#records) has all
keys.
Broadcast `recipients` means successful local enqueues; also log `published`.
`TestHooksCoverEveryHookPoint` (root) reflects over both structs, runs one scenario
(handshake, upgrade, ping, connect with auth, event with ack, emit with ack,
broadcast, buffer overflow, disconnect) with a recording hook chained before
`LoggingHooks` at `trace`, including rejection, decode failure and adapter error
sub-scenarios, and fails if any field was not called or has no log record
with its message; adding a hook field without a log line therefore fails the build.
`BenchmarkEventDispatch` gets the sub-benchmarks `no-hooks`,
`logging-hooks-at-error` and `recording-hooks`.

**2.4O: `contrib/otel`.** Own `go.mod` (`.../contrib/otel/v2`), CI job and
`README.md`. `otelsocketio.NewHooks(opts ...Option) (*engineio.Hooks,
*socketio.Hooks)` with `WithTracerProvider`, `WithMeterProvider`,
`WithPropagators`, `WithoutTraces`, `WithoutMetrics`, `WithEventAllowList`;
`otelsocketio.NewSlogHandler(next slog.Handler) slog.Handler` adds `trace_id` and
`span_id` from the record context while preserving the supplied handler's sink,
attributes, groups and `Enabled` behaviour; it composes with `logger.Wrap` and
never changes the global logger. Trace context is extracted from the
`*http.Request` in `HandshakeStart`. The ctx returned from `SessionOpen` carries a
span context only (not a recording span), so later spans link to the handshake
instead of parenting under an ended span. It is no current span either, or a span that the
application starts with the context of a socket would have the handshake as its parent;
`NewSlogHandler` uses it for a record without a current span. Tests use `sdktrace/tracetest` and the
`sdkmetric` `ManualReader`; `BenchmarkEventDispatchOtel/noop` measures overhead.

Spans:

| Span | Kind | Parent / links | Attributes |
| --- | --- | --- | --- |
| `engineio.handshake` | Server | parent: incoming `traceparent` or the middleware span in `r.Context()` | `sid`, `transport`, `remote_addr`, `http.request.method`, `result` |
| `engineio.upgrade` | Internal | link: handshake | `sid`, `from`, `to`, `error` |
| `socketio.connect {nsp}` | Server | link: handshake | `sid`, `socket_id`, `nsp`, `error` |
| `socketio.event {nsp} {event}` | Consumer | link: handshake; ends at `EventEnd` | `sid`, `socket_id`, `nsp`, `event`, `ack_id`, `handler_found`, `result`, `error` |
| `socketio.emit {nsp} {event}` | Producer | child of caller ctx; emit-with-ack only; ends at `EmitEnd` | `sid`, `socket_id`, `nsp`, `event`, `ack_id`, `result` |
| `socketio.broadcast {nsp} {event}` | Producer | child of caller ctx | `nsp`, `event`, `rooms.count`, `except.count`, `local`, `recipients` (local), `published` |
| `socketio.adapter.publish {nsp}` | Producer | child of broadcast | `nsp`, `kind`, `bytes`, `error` |
| `socketio.adapter.receive {nsp}` | Consumer | root: the Redis message format is fixed for Node compatibility and carries no trace context | `nsp`, `kind`, `bytes`, `error` |

A span whose operation failed has the status Error and the attribute `error`, also where the table
does not list it. A string that a client can choose is cut at 1024 bytes.

Instruments (Prometheus names replace dots with `_` and add unit suffixes):

| Instrument | Kind, unit | Attributes | Hook |
| --- | --- | --- | --- |
| `engineio.handshakes` | Counter | `transport`, `result` (`ok`, `bad_transport`, `checker`, `accept`, `no_hijacker`, `init`, `timeout`, `closed`) | HandshakeEnd only |
| `engineio.handshake.duration` | Histogram, s | `transport`, `result` | HandshakeEnd |
| `engineio.sessions` | UpDownCounter | `transport` | SessionOpen, successful UpgradeEnd (old -1, new +1), SessionClose |
| `engineio.session.duration` | Histogram, s | `transport`, `reason` | SessionClose |
| `engineio.upgrades` | Counter | `from`, `to`, `result` | UpgradeEnd |
| `engineio.packets` | Counter | `direction`, `type`, `transport` | PacketRead, PacketWrite |
| `engineio.packet.size` | Histogram, By | `direction`, `transport` | PacketRead, PacketWrite |
| `engineio.ping.rtt` | Histogram, s | `transport` | PongReceived |
| `socketio.sockets` | UpDownCounter | `nsp` | ConnectEnd (ok), Disconnect |
| `socketio.connects` | Counter | `nsp`, `result` (`ok`, `error`, `unknown_namespace`) | ConnectEnd |
| `socketio.socket.duration` | Histogram, s | `nsp`, `reason` | Disconnect |
| `socketio.events.received` | Counter | `nsp`, `event`, `result` (`ok`, `error`, `no_handler`, `decode_error`, `closed`) | EventEnd |
| `socketio.event.duration` | Histogram, s | `nsp`, `event` | EventEnd |
| `socketio.events.sent` | Counter | `nsp`, `event` | MessageQueued once per successful local enqueue, including adapter receive |
| `socketio.acks.pending` | UpDownCounter | `nsp` | EmitStart, EmitEnd |
| `socketio.ack.rtt` | Histogram, s | `nsp`, `event`, `result` (`ok`, `timeout`, `closed`, `canceled`, `error`) | EmitEnd |
| `socketio.broadcasts` | Counter | `nsp`, `local` | BroadcastEnd |
| `socketio.broadcast.recipients` | Histogram, {socket} | `nsp` | BroadcastEnd, LocalRecipients only |
| `socketio.write_buffer.overflows` | Counter | `nsp` | WriteBufferFull |
| `socketio.adapter.messages` | Counter | `nsp`, `direction`, `kind`, `result` | AdapterPublishEnd, AdapterReceiveEnd |
| `socketio.adapter.message.size` | Histogram, By | `nsp`, `direction` | AdapterPublishEnd, AdapterReceiveEnd |

`MessageQueued` has a TRACE log and is the sole source of sent-event counts;
broadcasts do not add another count on top of per-recipient enqueues. `Emit`
describes a fire-and-forget attempt, not delivery. Normalize raw/unregistered
event names to `_unknown` and dynamic namespaces to their registered pattern (2.3F)
before creating metric attributes; raw names may remain in logs/spans. A received event is
registered when `HandlerFound` is true. No hook says so of a sent one: without
`WithEventAllowList` the first 200 names keep theirs. A CONNECT
to a namespace that does not exist, which `ConnectEnd` gets with
`ErrUnknownNamespace`, counts under `_unknown`, and so does a close reason that is none of the
documented ones. Session
duration uses final transport; it does not represent duration per transport.

**Documentation.** `docs/OBSERVABILITY.md` owns the levels and keys of the records, the full
`request rejected` reason list, the hook contract (goroutine, which hooks may write, no panic
recovery), the cardinality rule and the span and instrument catalogue; the documentation of
package `logger` owns `SOCKETIO_LOG_LEVEL`. `CLAUDE.md` gets the ownership row and the
`contrib/otel/` layout row; `README.md` gets one line linking to it. `TestObservabilityDocLists`
(root) reflects over both `Hooks` structs and fails if a field name is missing from the doc.

DoD for 2.4: `TestHooksCoverEveryHookPoint`, `TestChainHooksOrder`, `TestNilHooks`,
`TestEmitWithAckEndsOnDisconnect`, `TestEmitWithAckTimeout`,
`TestSessionContextPropagates` and `TestObservabilityDocLists` pass under `-race`;
`benchstat` of `BenchmarkEventDispatch/no-hooks` between the last 2.3S commit and the
merge of the 2.4 logging implementation shows 0 added allocs/op and at most 2% more time. Use the same
dedicated host, pinned Go/build settings and GOMAXPROCS, at least ten alternating
baseline/candidate runs and recorded benchstat confidence intervals. An inconclusive
comparison is rerun on that host, not accepted/rejected from a noisy shared CI run;
`BenchmarkEventDispatchOtel/noop` is at most 4 allocs/op and 1 µs/op above `no-hooks`;
both results are recorded in `CHANGELOG.md`; `go mod graph` of the root module has no
`go.opentelemetry.io`. In `contrib/otel`: `TestSpans` asserts one span per row of the
span table with the listed attributes and terminal conditions from the lifecycle
table, including events without ACK, rejection and failed ACK enqueue; `TestInstruments` asserts one series per
instrument; `TestMetricAttributesBounded` fails on `sid`, `socket_id`, `ack_id`,
`remote_addr` or an unregistered event in any metric attribute;
`TestHandshakeParentsUnderMiddlewareSpan` puts a recording span in the request context
and asserts the parent relation; `TestSlogHandlerAddsTraceID` passes.
`TestNoBadKeyAttrs` in the logging tests is ported to the v2 scenario and passes at `trace` with the current message pattern and key list extended by the keys of the 2.4 records table and the keys added on top of it; `docs/OBSERVABILITY.md` owns the v2 list.
Add `TestHandshakeEndsExactlyOnce`, `TestSessionGaugeAcrossUpgrade`,
`TestMessageQueuedCountsOnce`, `TestAdapterSpanLifecycle` and
`TestPreviewDisabledNoAlloc`; assert no negative or stranded active-session/pending-ack
series after failures, cancellation and close. Stage 2.4 uses the memory adapter and
a recording adapter fixture for publish/receive failures; no Redis/NATS dependency.

Logger gate: under `-race`, run two servers and two clients with distinct recording
handlers plus a separate global handler. Cover rejected handshake, malformed codec
input, polling, upgrade, dial failure, events and disconnect. Explicit instance
records reach only their handler; nil fallback follows later `slog.SetDefault`.
Check precedence, independent thresholds without override, common threshold with
override, unchanged caller options/transports and preserved handler attrs/groups.
Repeat handler composition through the OTel wrapper and assert trace/span IDs.

Acceptance for 2.4: add `_examples/observability` (own module), a minimal single-server
`/chat` event fixture with memory adapter, OTLP collector and Jaeger compose stack.
Owner runs it with `SOCKETIO_LOG_LEVEL=trace`. A browser message appears as a
`socketio.event /chat message` span linked to that client's `engineio.handshake` span;
the log line for the same event carries the span's `trace_id`; `/metrics` shows
`socketio_events_received_total{nsp="/chat",event="message"}` incrementing and
the sum of `engineio_sessions` across transports equals the number of open tabs.
An explicit client disconnect logs its close reason and decrements the gauge;
abrupt tab termination is separately tested through timeout/transport failure.
Owner also runs two server instances in one process with separate application
handlers and confirms each receives only its instance's diagnostics, including
transport and codec errors, without calling `slog.SetDefault`.

### 2.5 Docs and release

`docs/MIGRATION.md` (including how v1 `Conn.Close` draining maps to v2 socket and
session close and the v1 features v2 does not carry: permessage-deflate,
`httpCompression`, the `io` cookie and the per-emit `compress` flag, which no v2 stage plans (`BroadcastFlags` is
`{Local bool}`); by the owner's decision `v2.0.0` is released without them, and a later v2 minor can
add them), `docs/V2_PROTOCOL.md` update, `docs/OBSERVABILITY.md`,
`contrib/otel/README.md`, tags `v2.0.0` and `v2/contrib/otel/v2.0.0` from the same commit, only
after the owner's declaration and after `v1.5.0`, as specified in the
[release policy](../CONTRIBUTING.md#releases). Verify that the module path and every
`v2/_examples/*` module/import use `github.com/sshaplygin/go-socket.io/v2`
(`_examples/gradual-migration` requires v1 as well), and that
the `v2/README.md` badge and links target v2 (the grep below and the Acceptance).
Update the links in `engineio/README.md` and the import paths of `contrib/otel` and
`adapters/*`. The examples use `socket.io-client@4` and the
generic API, with pinned maintained framework versions compatible with Go 1.26, the v2 minimum.
`make examples` starts each chat example, uses it with that client under Node and ends it with SIGTERM.
`_examples/client` joins their chat with the Go client. The Redis examples wait for 4b.

`docs/MIGRATION.md` owns the v1-to-v2 facts; 2.5M diagnostics and the v2 godoc link to
its anchors. Besides the two items above it covers:

- mapping tables from each v1 declaration consumers use to its v2 form, with the 2.5M
  category of each: server construction and options, Engine.IO options and transports,
  namespace callbacks, `Conn` to `*Socket`, rooms and broadcast, acknowledgements, socket
  data, the client, and the features of 2.3F: `OfFunc` to `NamespaceFunc`, whose
  registrations move into `Setup`, and a `disconnecting` handler to `LastRooms` in
  `OnDisconnect`;
- the wire upgrade: Engine.IO 3 to 4, Socket.IO 4 to 5, JavaScript `socket.io-client`
  1.7/2.x to 4.x and its API changes, the explicit CONNECT to `/`, per-namespace socket
  IDs; no tool can make this change for the JavaScript side;
- the acknowledgement choice: `PlainAck` keeps the v1 wire and `(value)` callbacks, the
  error-first default needs `(err, value)` callbacks in every client; with `AckTimeout` and
  the ordering of v1 ack callbacks against a blocking `EmitWithAck`;
- behaviour that compiles but changes, covering every difference from v1 that 2.1 E2b and
  2.3 *v1 continuity* state, at least: the CORS default (v1 allowed every origin with
  credentials unless `WithCORS(false)`; v2 writes CORS headers only when `CheckOrigin`
  allows, which is what v1 `WithCORS(false)` did, and `DisableCORS` also removes those,
  2.1 E2b), no `io` cookie, bounded queues whose overflow closes the session,
  what `Server.Count` counts, the `handler_error` code becoming `internal_error`, the
  socket ID format and `Socket.Context()` as the lifecycle context; `OnError` no longer
  receiving middleware rejections or a nil socket, and receiving an `OnConnect` error after
  the CONNECT_ERROR is queued; an outbound queue overflow reaching `OnDisconnect` with its
  reason and no longer `OnError` with `ErrWriteBufferFull`; an unknown event, which v1
  dropped without a call, a record or a reply when the socket had no per-socket middleware
  (`Conn.Use`), now reaching `OnError` or a WARN record and,
  when it requests an ACK, answered with `unknown_event`; v1 `Server.Close` mapped to
  `Shutdown` (2.5M), which drains queued outbound messages until its context ends where
  v1 `Close` discarded them, and v2 `Server.Close` waiting for no `OnDisconnect` where v1
  `Close` waited up to 10 s (neither v1 nor v2 sends a namespace DISCONNECT when the
  server closes, so reconnecting clients reconnect after both); a middleware or
  `OnConnect` rejection no longer logged when no `OnError` is registered; an emit's
  encoding error returned to its caller, where v1 reported it to `OnError`, or logged it,
  and sent an ERROR packet;
  `OnConnect`, `OnDisconnect` and `OnError` registered once
  per namespace, a second call returning an error where v1 replaced the handler;
  `Handshake.Query` without the namespace CONNECT query v1 merged into it; a missing or
  extra event argument answered with `invalid_payload` where v1 zero-filled or ignored it
  (a `struct{}` payload excepted); the Go client's `Connect` returning after the CONNECT
  ack, with a CONNECT_ERROR as its error, and its `WithCloseTimeout` bounded by the ping
  timeout;
- the features not carried, those that no v2 stage plans included: the event middleware
  `Conn.Use`, the js/wasm transport of the client and `WithUpgrades(false)`;
- the gradual migration, for an application that cannot update all its clients at once: a
  `socket.io-client` 1.x or 2.x cannot connect to v2, nor a 3.x or 4.x to v1. One process
  runs a v1 and a v2 server on the same path, and a handler sends each request with `EIO=4`
  in its query to v2 and every other one to v1, which does not check `EIO`; the clients keep
  their URL and move one by one. The section shows that handler and states the limits: the
  servers share no sockets, rooms, counts or socket data, so the application sends a
  broadcast through both and adds up their counts; one `Handle` or `OnEvent` serves the
  clients of one server only, so shared logic takes neither a v1 `Conn` nor a v2 `*Socket`;
  the shutdown ends both; v2 has no counterpart of the v1 Redis adapter before M5; with
  several instances, session affinity cannot be keyed on the `io` cookie, which v2 does not
  set; cross-origin browser clients need `CheckOrigin` on the v2 server before they move. It
  also says how to see that no v1 client is left, with the v1 `Count`, and what to delete
  then. `socketio-migrate` rewrites a package in place and does not produce
  this setup: the section shows how to keep the v1 code in a package of its own that the tool
  is not run on;
- worked examples as before/after excerpts: `_examples/gin-gonic` and
  `github.com/sshaplygin/socketio-live-lab`. The gin-gonic example shows the manual step
  after the tool for its `Serve` goroutine (2.5M, category B): the goroutine and its count
  in `remaining` are deleted, because nothing ends it when the HTTP server fails.

The code of the gradual migration is `_examples/gradual-migration`, a module of its own that
requires both v1 and v2, so neither library module requires the other. The `examples` CI job
installs Node and both pinned clients, builds the module and runs its `TestGradualMigration`
under `-race`; the change classifier selects the job for a code change of either library module.

The PR that creates `docs/MIGRATION.md` adds its row to the documentation table of
`CLAUDE.md`.

DoD: both official suites (`docs/engine.io-protocol/v4-test-suite` of `socketio/socket.io`,
`socket.io-protocol/test-suite`) pass in CI against the Go server; a CI Node script with
real `socket.io-client@4` covers connect, namespace with auth, ack both ways, binary,
disconnect, reconnect after a server restart through `Shutdown` (both are the server part of
2.5T and land with 2.3S, stages SN and S5); parser and payload unit tests cover every
example in the two specs; `go mod graph` shows no `gorilla/websocket`, and a lint rule
forbids direct `reflect` imports in production code outside `parser` (test reflection
is allowed); all stage-2 examples build and run against
`socket.io-client@4`; `go vet`, lint, `-race` green; idle-connection benchmark numbers
recorded; `docs/V2_PROTOCOL.md` lists every unimplemented item; the stage 2.4 DoD holds at
the commit to be tagged. Router integration: the `examples` CI job starts `_examples/default-http`,
`gin-gonic`, `go-echo`, `iris` and `gf`, and `TestFrameworkSmoke` in `_examples/smoke`
(own `go.mod`) completes a websocket handshake and an `add user` event answered by `login` through
each with the Go client; a test in `engineio` with a `ResponseWriter` that hides `http.Hijacker`
gets HTTP 501. Links: `pkg.go.dev/github.com/sshaplygin/go-socket.io/v2` renders the
module (the tagged version at tag time), and the grep below has no active v2 code/module imports of the old
path; historical v1 decisions, migration examples and changelog entries are allowed:

```sh
grep -rn 'googollee' --include='*.md' --include='go.mod' --include='*.go' v2 docs
```

Acceptance: a browser page on `socket.io-client@4` from CDN connects to
`_examples/default-http`, adds a user, receives `login`, and the server logs a
clean disconnect on an explicit client disconnect. `docs/MIGRATION.md` is enough to port
`_examples/gin-gonic` without reading library code. `TestGradualMigration` connects
`socket.io-client` 2.5.0 and 4 to the one URL of `_examples/gradual-migration`, each on polling, on
websocket and with the upgrade: every client gets the ACK of its own server and one copy of a
broadcast that the application sends through both, and the shutdown disconnects them all.
The 2.5M corpus test passes on the v1
`root:_examples/gin-gonic` and on the trimmed socketio-live-lab snapshot; that snapshot is the
M3 gate for the lab, and a port of the lab repository itself follows M3 and is not an M3
gate. A handler with a wrong payload type
fails at compile time. Every badge and link in `v2/README.md` resolves to the v2 module.
Pin Node, protocol-suite commits and client versions in CI. At tag time: test source
consumers against released root/contrib module versions without workspace `replace` directives,
publish the root tag before dependent module tags, and verify each module's minimum Go version. Redis examples and cluster acceptance are explicitly deferred to 4b.

**2.5M `socketio-migrate`.** A `golang.org/x/tools/go/analysis` multichecker with `-fix`
and `-diff` that rewrites a v1 project into v2 code. It is the nested module
`github.com/sshaplygin/go-socket.io/v2/cmd/socketio-migrate` with its own `go.mod`, so
`x/tools` stays out of the v2 module's `go.mod`; `x/tools` is pinned to a release whose
`go.mod` declares at most `go 1.22` (v0.30.0 does), keeping the Go 1.22 floor. Its `go.mod`
has no `replace` directive, because `go run` with a version refuses one. It imports neither
the v1 nor the v2 module: it matches v1 objects by import path in the type information of
the project, which must build on v1 when the tool runs. The v1 import paths are
`github.com/sshaplygin/go-socket.io` and every package below it outside `v2/`. A package
that imports `github.com/googollee/go-socket.io` or a package below it gets one category C
diagnostic linking the migration from the archived upstream to v1 ([V1.md](V1.md)) and no
rewrite, because the upstream API differs from v1. Users preview the edits with
`go run github.com/sshaplygin/go-socket.io/v2/cmd/socketio-migrate@v0.X.Y -fix -diff ./...`
(`-diff` alone prints no diff), apply them with the same command without `-diff`, then run
`go get github.com/sshaplygin/go-socket.io/v2` and `go mod tidy`. The version is the
module version `v0.X.Y` or `v1.X.Y`, since the module path has no `/vN` suffix; the git
tag that publishes it is `v2/cmd/socketio-migrate/v0.X.Y` (*Repository layout*), created
only on the owner's instruction. All analyzers apply in one `-fix` pass with edits that do
not overlap. A rewrite the tool cannot finish leaves an undefined identifier
`TODO_socketio_migrate_<reason>`, so the build fails exactly there. Every diagnostic links
a `docs/MIGRATION.md` anchor. Categories:

- A, mechanical fix: import paths; `socketio.Conn` to `*socketio.Socket`; `Room` and
  `SocketID` conversions; literal `With*` option lists to `Options` and `engineio.Options`
  literals (`WithMaxHTTPBufferSize` to `MaxPayload`, `WithWriteBufferSize` to
  `OutboundQueueGroups`); removal of `engineio.WithCookieEnabled(false)`, which is the v2
  behaviour, and of `engineio.WithCORS(false)`, whose behaviour the v2 default has whether
  or not a transport sets `CheckOrigin` (2.1 E2b); `Of` and namespace strings to
  `Server.Namespace(ctx, name)`, one variable per server and namespace string in a
  function declaration, declared in its body before the statement of the first use and
  reused by the function literals inside it (in the innermost block that encloses every
  use, when the server value is not in scope in the body); the namespace callbacks, socket accessors,
  `Count`, `RoomLen` and `To` of 2.3 *v1 continuity*; `Conn.Namespace()` to the `Name()` of
  the namespace on which the enclosing callback or handler is registered (category C where
  there is none); `Context` and `SetContext` to `Data` and `SetData`; the client
  constructor, options and callbacks, and `Socket(nsp)`; `Serve()` used as a statement or in a `go` statement,
  removed, since v2 has no `Serve` loop.
- B, fix with a diagnostic for review: untyped `OnEvent` to
  `NewAckEvent[T, R](name).PlainAck().Handle`, and a handler without a result to
  `NewEvent[T](name).PlainAck().Handle`, so a peer that requests an ACK gets `[]` as from v1
  (`Args2` for two arguments), with `return x` becoming `return x, nil`; a handler without a
  payload parameter to `T` = `struct{}` (2.3 *v1 continuity*, *Events without a payload*),
  whose handler ignores the value, and an emit without arguments to an emit of
  `struct{}{}`; a payload parameter of type `interface{}` to `json.RawMessage`; the
  client's `OnEvent` to `HandleClient` under the same rules; `Emit` to
  descriptor emits, where `T` is the static type of the single argument (`Args2` for
  two) and the descriptor is written inline at the call site, as
  `NewEvent[T](name).Emit(...)`; an argument of interface type gets
  `TODO_socketio_migrate_emit_interface` and an emit with more than two arguments
  `TODO_socketio_migrate_emit_args` in place of the descriptor; an emit with an ack
  callback, on a socket or the client, to
  `go func() { r, err := ev.EmitWithAck(ctx, to, v); if err != nil { return }; f(r) }()`,
  where `ev` is `NewAckEvent[T, R](name).PlainAck()` so the reply of a v1-style peer is
  read as the result, `R` comes from the parameters of the callback `f` (`struct{}` for
  none, `Args2` for two), and `f`, unchanged, runs only for a reply, as in v1, the error
  being discarded; room and
  namespace broadcasts to `EmitTo`; an emit through `Volatile()` to the same emit on
  `Volatile()` of the v2 socket, broadcast or client (2.3F); an adapter generated in the user package where a `Conn`
  flows into a user interface (below); the client's `Connect()` to `Connect(ctx)` with the
  `ctx` of the rule below, which now returns after the CONNECT ack; server
  `WithCloseTimeout` removed, because v2 bounds an application close by the session ping
  timeout and `Shutdown` by its context (2.0); a `Serve()` whose result is assigned or used
  to `func() error { <-ctx.Done(); return nil }()` with the innermost `context.Context`
  parameter of an enclosing function, and to `TODO_socketio_migrate_serve` without one, the
  diagnostic saying that the result now arrives when that context ends, not when the server
  is closed, so code that waits for it after `Shutdown` or `Close` blocks until the context
  ends and needs the manual change MIGRATION.md shows; v1 `Server.Close()` to `func() error { ctx, cancel :=
  context.WithTimeout(context.Background(), 10*time.Second); defer cancel(); return
  s.Shutdown(ctx) }()`, keeping v1's fixed 10 s wait for `OnDisconnect` (2.3 *v1
  continuity*, *Callbacks*), the diagnostic saying that `Shutdown` also drains queued
  outbound messages within those 10 s, which v1 `Close` discarded. A server on v1's permissive CORS default (no `WithCORS`
  option, or `WithCORS(true)`, which is removed) gets no inserted `CheckOrigin` and no
  `DisableCORS`. Its diagnostic, saying that cross-origin browsers lose access unless the
  application sets `CheckOrigin` and linking the MIGRATION.md CORS anchor, is emitted only
  when a configured `*polling.Transport` or `*websocket.Transport` (both, without
  `WithTransports`) has no `CheckOrigin` in a literal the tool reads, since v1's explicit
  transport `CheckOrigin` already overrode the permissive default. The tool never inserts
  `DisableCORS`; MIGRATION.md describes it for applications that write their own CORS
  headers in front of the server.
- C, diagnostic only: option lists built at run time; handlers with more than two
  arguments or an `interface{}` type switch; `OfFunc`, a `disconnecting` handler, per-socket
  `Use`, `Compress`, `WithCookie` and `WithCookieEnabled(true)`, HTTP compression and
  permessage-deflate options; the client's `OnPing` and `OnPong` and the v1
  typed `RegisterEvent`, `SendEvent` and `RequestAck`; `EIO=3` literals; the JavaScript
  client upgrade, reported once per package that imports a v1 package, at the first v1
  import of its first file in file-name order. Every v1 declaration the categories above do not
  list is category C, with a diagnostic linking the MIGRATION.md mapping table and the
  code left as it is, for example `Conn.Request`, `Conn.EngineConn`, an `AckFunc` handler
  parameter, `Server.ForEach`, `Rooms`, `ClearRoom`, `Remove` and `Engine`, and the options
  `WithAdapter`, `WithHooks`, `WithUpgrades`, `WithSessionIDGenerator`, `WithRequestChecker`
  and `WithConnInitor`.

*Errors and contexts.* v2 adds error results that v1 did not have. For a construction or
registration call (`NewServer`, `Server.Namespace`, `Handle`,
`HandleClient`, and the namespace's `OnConnect`, `OnDisconnect` and `OnError`), the tool returns the error when the innermost enclosing
function has an error as its last result (`return` with the zero values of the other
results and `err`); otherwise it inserts `if err != nil { panic(err) }` with a category B
diagnostic saying that the call could not fail in v1 and that the application should
propagate the error. It never changes a function signature, because the callers may be in
other packages or modules. For a runtime operation whose v1 form returned no error
(`Join`, `Leave`, `LeaveAll`, a socket or client emit, `RoomLen`), the error is
discarded as v1 discarded it: `_ =` for a statement and `v, _ :=` where the value is used,
which for `RoomLen` is the partial result of 2.2. Where the v1 form returned
an error, the v2 error takes its place. A v2 target with one more result, as `EmitTo`
with its `BroadcastResult`, gets a blank for it: `_ = x` becomes `_, _ = x`, `err := x`
becomes `_, err := x`, and any other use of the error becomes
`func() error { _, err := x; return err }()`. Each inserted `ctx` is, in this order:
the `ctx` parameter of the v2 handler or callback the tool wrote around the call; the
innermost `context.Context` parameter of an enclosing function; `s.Context()` for an
operation on one socket `s`; `context.Background()`.

*Generated adapter.* Where a v1 `Conn` value flows into an interface that the project
declares (the lab's `Wire`), the tool generates an adapter type in a form that a
`SuggestedFix` can carry: one edit that appends the declaration to the end of an existing
file, so `-fix -diff` shows it and nothing is written without `-fix`. No file is created.
Each package with conversion sites gets one adapter per interface, in that package, also
when the interface is declared in another one. The file is the one holding the package's
first conversion site to that interface, by file name and then position, non-test files
before `_test.go` files, so a package and its test variant produce the same edit. The type
is unexported and named `socketioMigrate<Interface>Adapter` (`socketioMigrateWireAdapter`),
with the smallest suffix `2`, `3`, ... that avoids a name already in the package scope.
The imports it needs are added by the edit that rewrites that file's import declaration,
so the edits do not overlap. The adapter is a struct holding the `*socketio.Socket` and the
`*socketio.Namespace` on which the enclosing callback is registered; each conversion site
becomes a pointer to a composite literal of it (a site with no such namespace gets
`TODO_socketio_migrate_namespace`). Each interface method that matches a v1
`Conn` method gets a body: `Emit(event string, args ...interface{})` encodes each argument
as one positional argument with `parser.JSON[any]` at the default limits and joins them
with `parser.Concat`, so a `parser.BinaryValue` such as `socketio.Binary`, at any depth,
becomes an attachment as with a descriptor (a v1 `parser.Buffer` value falls under the
default rule of category C); it builds the packet with `parser.EventPacket` and the
namespace's `Name()` and sends it with `SendPacket` and `s.Context()`. An encoding or send
error drops the emit and is logged on `Namespace.Logger()` with the event name: a send
error at DEBUG, since v1's `Emit` dropped a packet on a closing connection without a
report, and an encoding error at WARN, since v1 reported it to `OnError`, or logged it at WARN,
and sent an ERROR packet. The adapter neither calls `OnError` nor sends an ERROR packet. A
func argument, which v1 took as an ack callback, fails the encoding and so drops the emit.
The diagnostic at the adapter names both changes.
`Join` and `Leave` convert each name to `Room`, and they and `LeaveAll` discard the error
as v1 did; `Close` returns `Socket.Close()`; the accessors map as in category A. A method
without a v2 target gets `TODO_socketio_migrate_conn_<method>`.

Staging: T1 (imports, options, `Conn`, IDs and the frozen room operations `Join`, `Leave`
and `Namespace.To`/`Except`) may start before 2.3S; a T1 golden uses only declarations
already on `master` when it merges, so the `MaxPayload` rule and its golden wait for 2.1
E2a. T2 (events, acks, the callbacks, the 2.3S accessors `RoomLen`, `Rooms`, `LeaveAll`,
`Socket.To`, `Count` and `Data`, the client, `Serve` and `Close`, the generated adapter)
starts once the 2.3S, 2.3C and 2.3F declarations it targets are on `master`; *Errors and
contexts* applies from the stage that rewrites each call; T3 (category C and the corpus) runs in 2F with 2.5D. DoD: `analysistest` golden
pairs for each analyzer, including the four CORS cases (no option without and with
`CheckOrigin` on both transports, `WithCORS(false)` with and without a transport
`CheckOrigin`), a lab-shaped option list, zero-argument handlers and emits, a handler
without a result under `PlainAck`, an `interface{}` payload, `Serve()` as a statement, in
a `go` statement and with a used result with and without an enclosing context, `Close`,
`Conn.Namespace()` with and without a namespace, a registration call in a function with an
error result and in one without, each `ctx` position, a namespace string used inside a
handler closure, an emit with an ack callback on a socket and on the client, a client
`OnEvent`, a client `Socket(nsp)`, a volatile emit on a socket, a broadcast and the client, a
broadcast `Emit` whose error is discarded, assigned and returned, the
generated adapter, as the golden of the file it is appended to, with and without a name
collision, and a `googollee` import; a harness
that builds every golden output against the v2 module of the same checkout in a temporary
module, so a drift between the 2.3S or 2.3C names and the tool fails: an output without
`TODO_socketio_migrate_` identifiers or category C diagnostics must build, and any other
must fail, and every error of its type check, run with `go/types` so that all errors are
collected and not only the first, lies on a line within the source range of such an
identifier or of the node a category C diagnostic reports; an error that follows from a
value left unconverted there (a later use of a variable declared in that range) is matched
by listing the line of that use in the golden, and an error on any other line fails;
from T3, when 2.5D has created
`docs/MIGRATION.md`, a test that every diagnostic anchor exists there (T1 and T2 name their
anchors in their golden files, and T3 adds the sections); a corpus test that runs the tool
on a copy of the v1 `root:_examples/gin-gonic` and on a trimmed snapshot of
`github.com/sshaplygin/socketio-live-lab` in `testdata` (its source commit recorded there),
both type-checked against the v1 module of the same checkout, applies `-fix` and builds the
result against the v2 module. The snapshot keeps, unchanged apart from removed unrelated
code, `internal/lab/server.go` (the `NewServer` call with its options, `OnConnect`,
`OnDisconnect`, `OnError`, the `OnEvent` loop and the `Count` admission check),
`internal/lab/hub.go` (the `Wire` interface and its calls), the types they use and
`cmd/bot/main.go` (`client.New` with its options, `OnEvent`, emits with ack callbacks, the
callbacks and `Connect`). The corpus outputs contain no `TODO_socketio_migrate_`
identifier and are compared with golden files; they contain the `panic(err)` checks of
*Errors and contexts* for the registration calls in gin-gonic's `registerChat`, the lab's
`NewServer` and the two `HandleClient` calls in the `main` of the lab's bot, one `nsp`
variable in `registerChat` that its handler closures reuse, gin-gonic's broadcast emits as
`_, _ =`, gin-gonic's `Serve` result rewritten with the `ctx` of `serveAfter` exactly as
category B states, without the manual change, its `Close` rewritten to `Shutdown`, the
bot's emits with ack callbacks on plain descriptors, and the lab's
`socketioMigrateWireAdapter` appended to `internal/lab/server.go`, which holds the
conversion site. The expected diagnostics are in a golden file, and the only category C
diagnostics are the JavaScript client upgrade, one per package, and `EIO=3` literals. The corpus test also runs the ported gin-gonic server: 1 s after
startup a polling handshake and a CONNECT to `/` succeed and the process is still running,
and after its context is cancelled it exits with status 0 within 15 s. A CI job of its own
runs the `analysistest` goldens and the build harness on Go 1.22, with `GOTOOLCHAIN=local`
so that no newer toolchain is selected, and on the stable Go. The corpus test runs on the
stable Go only, because its inputs do not build with Go 1.22: `_examples/gin-gonic`
declares `go 1.26.0` and requires `gin` v1.12.0, whose `go.mod` declares `go 1.25.0`, and
the lab declares `go 1.25.0`. It skips itself on a toolchain older than the highest `go`
directive of its modules, and the stable Go run fails when it is skipped. `CLAUDE.md` gets
the layout row of the module.

## Stage 3. Realtime chat example (`_examples/chat/`, own go.mod)

- **Server**: namespace `/chat`; `Auth[Credentials]` middleware reading the nickname
  from the auth payload; rooms; typed events `Message` (ack returns id and timestamp),
  `Typing`, `History` (ring buffer of 50 per room), `Presence` on join/leave; direct
  messages via the socket-id room; binary image attachment; graceful shutdown;
  `/metrics` through `contrib/otel` and `otel/exporters/prometheus`.
- **Upstream parity**: the upstream chat connects with `io()`, so the parity check runs
  against the default namespace `/` and coexists with the richer `/chat` namespace on
  the same server; the two share no state (the default namespace has its own user
  counter, no rooms, no history, no `Auth`). Pinned source: `socketio/socket.io`
  commit `1eaa582d3b453e3e6f522300ed05b10da0a0799b`, directory
  `examples/chat/public` (`index.html`, `main.js`, `style.css`), vendored in
  `_examples/chat/upstream/`.
- **Clients**: `index.html` with no build step on a pinned `socket.io-client@4` from
  CDN; Go CLI on `client/` and generic event descriptors; `cmd/load` (N Go clients,
  p50/p99 ack latency), with the documented error-first typed ack convention.
- **Deployment**: single server with the memory adapter, OTLP collector and Jaeger
  in `docker-compose.yml`; reuse the stage 2.4 observability configuration. The
  two-node Redis/NATS profile is implemented and accepted in stage 4b.
- **Test**: integration test starting the server and two Go clients, checking history
  and presence, run in the CI examples job.

DoD: `docker compose up` in `_examples/chat` starts in one command; a message sent by
one client reaches another in the same room; `cmd/load` with 500 clients at 10 msg/s
reports p99 ack latency and no write-buffer overflow; integration test green in CI;
`_examples/chat/README.md` documents only how to run it.

DoD (upstream chat parity): the vendored upstream client is
byte-identical to the pinned commit except the one `socket.io-client` script tag, which
points to a pinned `socket.io-client` 4.x build, and it works against the Stage 3
server on the default namespace with the upstream names and payloads: client to server
`add user`, `new message`, `typing`, `stop typing`; server to client `login`
`{numUsers}`, `user joined` and `user left` `{username,numUsers}`, `new message`
`{username,message}`, `typing` and `stop typing` `{username}`; the sender is excluded
from every broadcast. A CI test in the `examples` job (two Go clients, or a Node
`socket.io-client` 4.x script) asserts this and diffs the vendored files against the
pinned commit.

Acceptance: owner runs the single-server compose stack, opens two browser tabs,
exchanges messages, sees typing and presence, uploads an image and verifies graceful
shutdown; the owner also opens the vendored upstream client on the default namespace
in two tabs and sees login count, join/leave, messages and typing as the upstream demo
shows them, and confirms the parity CI test is green (the parity DoD line). Define the load rate as per-client (5000 messages/s total), fix message
size, room/fan-out distribution and run duration, and record host/Go settings with
latency, errors, queue peaks and memory; do not use an unspecified workload as a gate.

## Stage 4b. Independent adapters: Redis and NATS

Each adapter has its own `go.mod` and CI job and is tagged independently
(`adapters/redis/v2.0.0`, `adapters/nats/v2.0.0`). The root `go.mod` has no Redis or
NATS dependency; it does carry `vmihailenco/msgpack/v5` (with its `tagparser/v2`), which
`adapter/codec` imports since 2.2. Both depend on the root module as a normal versioned dependency and on
`adapter/codec` for the message format. At tag time (M5 is accepted before it): release root `v2.2.0`, containing
`adaptertest` and any shared-codec additions, before tagging adapter modules, and verify
root and adapter consumers/tests against published versions without local replacements.
In this stage's tests (`adaptertest` and both backend suites) the adapter's request
timeout is 5 s. A *recovery poll* calls `Sockets` every 50 ms and passes at the first nil
error within 2 s (it fails at 2 s); every earlier call returns the local data and an
error, because restoring ends only when a flush or confirmation read completes, which a
single call cannot be required to hit.

- **`adapters/redis`**: compatibility with the non-sharded
  [`@socket.io/redis-adapter@8.3.0` wire format](https://github.com/socketio/socket.io-redis-adapter/blob/8.3.0/lib/index.ts)
  for stage 2.2 operations; cluster broadcast-with-ack is excluded. `BroadcastFlags.Volatile`
  is the `volatile` flag of the message in both directions, and a received one goes through
  `VolatileDeliverer` (2.3F). Channels:
  `<prefix>#<nsp>#`, `<prefix>#<nsp>#<room>#`, `<prefix>-request#<nsp>#`,
  `<prefix>-response#<nsp>#` and targeted `<prefix>-response#<nsp>#<uid>#`.
  Broadcast messages are msgpack `[uid, packet, opts]` via `vmihailenco/msgpack/v5`
  matching notepack output; supported request/response messages use Node's JSON
  encoding. Freeze fixtures for every supported operation, including
  `publishOnSpecificResponseChannel=true` and false (the Node corpus and its oracle are
  in `adapter/codec/testdata`, landed with 2.2). The injected
  `redis.UniversalClient` (the type `redis.NewUniversalClient` returns, which for one
  address holds a `*redis.Client`) must send every command to one Redis master, so only
  a `*redis.Client` (from `redis.NewClient` or `redis.NewFailoverClient`) is accepted;
  any other implementation, such as `*redis.ClusterClient` or `*redis.Ring`, is
  rejected at construction with the exported `ErrUnsupportedRedisClient`: counting
  peers on a Cluster needs PUBSUB NUMSUB summed over every master, as redis-adapter
  8.3.0 `lib/util.ts` does, and a Ring sends subscriptions and keyless PUBLISH and
  PUBSUB to different shards. A `*redis.Client` that routes to a replica
  (`FailoverOptions.ReplicaOnly`, or `NewClient` addressed to a replica) is
  unsupported, and the constructor godoc says so: a PUBLISH or PUBSUB NUMSUB on a
  replica reaches only that replica's subscribers, and go-redis v9 exposes no
  client-side way to detect it (the read-only flag of `redis.Options` is unexported;
  `ReplicaOnly` only selects the failover dialer; checked against v9.7.0, and the
  adapter's PR re-checks them against its pinned version). The adapter does not ask the
  server for its role: miniredis has no ROLE command. Bound request time and
  reconnect subscriptions with backoff; the backoff's initial and maximum delays are
  documented options.
  For 2.2 *Readiness*, construction and every resubscribe read the PSUBSCRIBE and
  SUBSCRIBE confirmations within the `SubscribeTimeout` option (default 10 s). Every read
  is bounded by the time left, and construction also stops when the factory context ends:
  a go-redis `ReceiveTimeout` reads without that context, so the adapter closes the
  attempt's `PubSub` from `context.AfterFunc`, stopped once the attempt is confirmed; when the stop reports that
  the function already started, construction fails with the context error instead of
  returning the adapter. An
  unconfirmed resubscribe is a failed attempt that closes its connection and grows the
  backoff. Each attempt uses a new `PubSub`, and the adapter closes a failed one as soon
  as it observes the error: after a connection error a go-redis `PubSub` redials and
  resends its subscriptions inside `Receive`, outside the backoff. The adapter becomes
  restoring before it logs `socketio: adapter subscriber lost`. The expected peers are
  PUBSUB NUMSUB of the request channel minus this instance, floored at 0; when NUMSUB
  fails they cannot be determined. Deterministic tests run on miniredis with a pre-hook,
  installed on the running server, that holds PSUBSCRIBE and SUBSCRIBE and releases the
  held commands all at once or one at a time, in the order they reached it (the v1 helper
  `delayRedisSubscriptions`, PR #18, holds PSUBSCRIBE). The *live values* are miniredis
  NUMPAT, NUMSUB of the request and response channels and `CurrentConnectionCount`. They
  are *settled* when they are equal on two reads 50 ms apart; each case first PINGs the
  injected client and waits for that, at most 5 s, and records them as the baseline.
  *Nothing left* means they are settled within 5 s of releasing the hold with NUMPAT and
  NUMSUB equal to the baseline and the connection count not above it, and the client still
  answers PING. A *peer* is another adapter with a socket, on its own client of the same
  miniredis; each case below says whether one exists, and the baseline is recorded after
  it is constructed.
  - 4R-T1: a peer exists. The test installs the hold, starts construction and, once the
    hook holds its first command, releases that one only. 200 ms later construction has
    not returned and the hook holds a second command (an adapter reading one confirmation
    returns earlier); releasing that one returns construction within 500 ms. The test adds
    a socket to the new adapter immediately after construction returns and only then
    issues a peer's broadcast, with no wait: the socket receives it within 1 s. The peer's
    `Sockets`, issued after the add, lists it.
  - 4R-T2: no peer. With `SubscribeTimeout` 200 ms and a 2 s hold, construction returns
    an error within 1 s, leaving nothing.
  - 4R-T3: no peer. Server `Close`, called after the hook has held its first command of a
    namespace creation, returns at once; with the hold still in place, the creating call
    returns at once after `Close` with an error matching `ErrNamespaceClosed`. The hold
    is released only then, leaving nothing.
  - 4R-T4: no peer. `Sockets` and `FetchSockets` return the local data and nil at once;
    with NUMSUB failing (pre-hook error), the local data and an error at once.
  - 4R-T5: no peer until the last step. The injected client's `Dialer` records every
    connection it dials. With a live adapter that has a socket and the baseline recorded, the test installs the hold first (only PSUBSCRIBE
    and SUBSCRIBE are held, and an established subscription sends neither until its
    connection closes, so no resubscribe reaches miniredis before it), then closes every
    recorded connection. Once the `subscriber lost` record is logged, `Sockets` returns
    the local sockets and an error at once. miniredis is not restarted: `Restart` builds
    a server without the pre-hook. With `SubscribeTimeout` 200 ms and the backoff's documented
    initial and maximum delay options set to 50 ms and 200 ms, the hold stays until it has held the first command
    (PSUBSCRIBE or SUBSCRIBE) of three distinct server-side connections within 10 s, or
    the case fails; an adapter attempt and the go-redis redial inside `Receive` are each
    a new connection. When the third has held its first command, `Sockets` returns the
    local sockets and an error at once, nothing being confirmed (an adapter that stops
    restoring when it creates or dials the new connection returns nil). The test then
    releases the held commands in arrival order up to the third connection's first one
    only; 50 ms later `Sockets` still returns the local sockets and an error (one of two
    confirmations), and the rest is released. Leaks are checked on the server only, after
    the release (a held connection stays counted until its command returns): once the live values are settled, a recovery poll passes, and
    nothing is left. A leaked attempt is an open
    connection miniredis counts whatever the client believes; the PR that adds the test
    also shows the check failing on a variant that leaves a failed attempt's connection
    open (a read with a timeout the library does not treat as fatal, and no `Close`). A
    peer, constructed only then, broadcasts, and the broadcast reaches the adapter's socket
    within 1 s.
  - 4R-T6: construction with a `*redis.ClusterClient` or a two-shard `*redis.Ring`
    returns an error matching `ErrUnsupportedRedisClient` (`errors.Is`).
- **`adapters/nats`**: subjects `<prefix>.<encoded-nsp>.broadcast` and
  `<prefix>.<encoded-nsp>.room.<encoded-room>`. Encode each arbitrary UTF-8 name as
  `b` plus unpadded base64url of its bytes (empty name becomes `b`); dots, wildcards
  and whitespace never become subject syntax. A volatile broadcast carries its flag and is
  delivered as in `adapters/redis` (2.3F). Validate the configured prefix and
  test empty, Unicode, dotted and wildcard-containing names. Broadcasts use the
  shared msgpack body. `Sockets`/`FetchSockets` use an explicit reply-inbox
  subscription for multiple responses, unique request IDs and a bounded deadline;
  do not use a first-response-only request helper. Snapshot expected peers from
  heartbeat membership, deduplicate replies by server ID and return partial data
  plus an error for missing peers. Document membership staleness and distinguish
  known zero remote peers from unavailable discovery. `ServerSideEmit` follows the
  publication-only contract in 2.2. Inject `*nats.Conn`; reconnect is handled by the
  client. Heartbeats are sent every `HeartbeatInterval` (option, default 5 s, 200 ms in
  tests). For 2.2 *Readiness*, construction flushes after subscribing with a context
  derived by `context.WithTimeout` from the factory context and the documented
  `SubscribeTimeout` option (default 10 s; `FlushWithContext` needs a deadline). The
  flush confirms only the connected server (the limit stated in 2.2 *Readiness*); the
  adapter README says so and no case covers the rest. The adapter is restoring while
  `nc.IsConnected()` is false and from any reconnect until a flush succeeds after it. It
  sees a reconnect, even one shorter than a status poll, by comparing `nc.Stats().Reconnects`
  with the value read before its last successful flush; it polls every 100 ms and checks at each query,
  and never replaces the application's handlers. The expected peers are undetermined
  until one `HeartbeatInterval` after construction, so for that long every cluster query
  returns the local data and an error, also with no peer; the adapter README says so.
  Test with an embedded `nats-server/v2`, no Docker, and a test TCP proxy between client
  and server. The proxy listens on one fixed address, dials the server anew for each
  accepted client, closes the client side when the upstream closes, and has three controls.
  `Stall()` stops forwarding client bytes on live connections and buffers them;
  `StallNext()` does the same for the next connection that completes its handshake: the
  proxy engages the stall before it forwards the server's first PONG, so nothing the
  client sends after the handshake passes, and a connection whose upstream dial fails
  never completes one; `Release()` forwards the buffered bytes in order and ends the stalls. *Nothing
  left* is read after `Release()` and a following `nc.FlushTimeout(2 s)`, which returns
  once the server has processed everything the client sent before it: the server's
  subscription count and `nc.NumSubscriptions()` equal their values before construction.
  A leaked SUB reaches the server on release and raises the count; a SUB followed by its
  UNSUB leaves it unchanged. Every `Test4N_T<n>` builds its own server and repeats the
  steps it names.
  - 4N-T1: no peer. `HeartbeatInterval` plus 100 ms after construction the test shuts the
    embedded server down; `nc.IsConnected()` becomes false within 10 s (the test fails
    beyond it); `Sockets` and `FetchSockets` then return the local data and an error at
    once.
  - 4N-T2: with `Stall()` applied, construction with `SubscribeTimeout` 200 ms returns an
    error within 1 s; with `SubscribeTimeout` 10 s and the factory context cancelled
    after the proxy buffered the SUB, it returns an error at once. `Release()` comes only
    after the error, then each leaves nothing. The PR that adds the case shows it failing
    on a variant that skips the unsubscribe.
  - 4N-T3: `HeartbeatInterval` 2 s, a peer adapter running. `Sockets` issued as soon as
    construction returns returns the local sockets and an error at once; 2.1 s after
    construction it returns the peer's sockets and nil within 1 s.
  - 4N-T4: no peer; the connection has `MaxReconnects` -1 and `ReconnectWait` 100 ms.
    The test calls `StallNext()` right after construction returns, then does the 4N-T1 shutdown with
    its assertions, restarts the server on the same address and waits for
    `nc.IsConnected()` to turn true within 10 s. The resent subscriptions and the
    adapter's flush then sit in the proxy, so `Sockets` returns the local sockets and an
    error at once although `nc.IsConnected()` is true. After `Release()` a recovery
    poll passes.
  - 4N-T5: the application's `DisconnectedErrHandler` and `ReconnectHandler` count
    their calls; the test repeats the 4N-T1 and 4N-T4 steps and then closes the adapter;
    the first handler was called once and the second once.
- Both adapters report through `Namespace.Hooks()` (paired `AdapterPublishStart/End`
  and `AdapterReceiveStart/End`) and use `Namespace.Logger()` for other library-owned diagnostics.
  The Redis adapter logs WARN `socketio: adapter publish failed` on a PUBLISH error,
  `socketio: adapter bad message` on a message it cannot decode, and
  `socketio: adapter subscriber lost` once per lost subscription before the backoff
  reconnect, with `nsp`, `channel` and `err`; `channel` joins the
  `docs/OBSERVABILITY.md` key list and `TestRedisAdapterLogs` checks the three records;
  add isolation tests proving that two adapters attached to differently configured
  servers do not send logs to each other's handlers or the global fallback.
- **`adaptertest`** package in the root module: conformance suite any adapter runs
  against itself (like `fstest.TestFS`): join/leave, broadcast to room, except, local
  flag, a join concurrent with a broadcast without a deadlock (2.2), every method
  after `Close`, fetch across two adapters, server-side emit, peer loss with timeout, both
  adapter hooks firing, and the generic 2.2 *Readiness* cases: for a backend with
  peers, a socket added to the new adapter immediately after construction returns, then
  a peer's broadcast issued with no wait, gets a nil error with `Published` true and
  reaches that socket within 1 s; a query
  with no peer, issued after the harness's `DiscoveryDelay` (0 for Redis, the
  `HeartbeatInterval` plus 100 ms for NATS), returns the local data and nil at once;
  with a socket added and the factory context cancelled after construction returns, and
  200 ms waited for every backend whatever its `DiscoveryDelay` (longer than any
  in-process cancellation), a peer's broadcast still reaches the socket and, after
  `DiscoveryDelay`, a query with a peer still answers until `Close`. The harness calls `AdapterFactory` itself with a context
  it cancels once the call returns, because `Server` cancels that context only in
  `Shutdown` or `Close` (2.3S R9 covers that path). They run as the subtests `Readiness/PeerBroadcast`,
  `Readiness/NoPeerQuery` and `Readiness/CtxAfterReturn` of `adaptertest.Run`, which
  each backend module calls from its wrapper test `TestAdapterConformance`. Held
  subscriptions and subscriber loss need a backend harness and stay in the backend
  suites (4R, 4N).
- `docs/ADAPTERS.md`; `adapters/<name>/README.md` for backend options; chat example
  supports both backends.
- Restore the migrated Redis examples and add the chat's two-server compose
  profile, selected with `ADAPTER=redis|nats`, with nginx affinity for polling.
  Acceptance routes clients to explicit backends (direct URLs or distinct test
  client addresses); two tabs behind `ip_hash` alone do not prove cross-node traffic.
  History remains an explicitly documented per-node in-memory demo buffer; this
  stage does not introduce durable or globally ordered chat history.
- Adapters close their subscriptions and workers while leaving injected broker
  connections usable. Tests cover peer loss, reconnect gaps, late/duplicate replies,
  partial results, `Local` isolation and repeated close. Redis multi-peer queries
  obey the same partial-result contract, using its protocol's peer-count discovery.

DoD: `go mod graph` of the root module contains no redis or nats module; `adaptertest`
passes for in-memory, Redis and NATS; Redis suite (testcontainers, two servers) and NATS
suite (embedded server, two servers) pass under `-race`; every 4R and 4N case
passes under `-race` as the test `Test4R_T<n>` or `Test4N_T<n>` (the 4R cases on
miniredis), and so does each `adaptertest` `Readiness/` subtest of the Redis and NATS
suites. In each adapter module `go test -race -count=1 -json -run
'^(Test4R_T[1-6]|TestAdapterConformance)$' ./...` (`Test4N_T[1-5]` in `adapters/nats`)
must report a pass for each of its ids and no skip, fail or missing id. The ids are
the test names and `TestAdapterConformance/Readiness/PeerBroadcast`, `.../NoPeerQuery`
and `.../CtxAfterReturn`: a skipped subtest does not fail its parent, so a CI script
(added with 4b) reads the `-json` events for every id and fails otherwise, and a PR
that adds a case adds its id there;
cross-language CI test:
one Go server and one Node `socket.io@4` server with `@socket.io/redis-adapter` share
Redis, a room broadcast from each side reaches a client on the other, and
`fetchSockets` from Node lists the Go socket. Msgpack fixtures captured from notepack cross-decode in
both directions with equal semantics; require exact bytes only for canonical
fixtures where map ordering and numeric representation are fixed.

Acceptance: the chat cluster runs with one Go and one Node instance behind the same
nginx on Redis, and with two Go instances on NATS, and both tabs see each other's
messages in each configuration.
The Go/Go profile additionally verifies that terminating node A leaves node B's
existing sessions alive and observable. Connection recovery to the failed node,
replay of missed messages and shared history remain outside this acceptance.

## Stage 5. Socket.IO Admin UI (required final product stage)

Entry: the stages B1 to B5 name theirs for 5L, M5 for 5C (see *Split* below). Output: module
`github.com/sshaplygin/go-socket.io/v2/contrib/admin/v2` with its own CI/release
and direct connection from the unchanged official UI. Support hosted and
self-hosted static UI. Pin an upstream UI release and matching instrumentation
commit in 5L-A; record them in the module README. Reference contracts:
[typed events](https://github.com/socketio/socket.io-admin-ui/blob/develop/lib/typed-events.ts),
[instrumentation](https://github.com/socketio/socket.io-admin-ui/blob/develop/lib/index.ts).
Node is a compatibility-test dependency, not a Go server runtime dependency.

1. **Observation API and lifecycle.** Add concurrency-safe snapshots of namespaces,
   sockets, rooms and serializable handshake/data, plus notifications for namespace
   creation, room join/leave and explicit socket-data updates. Reuse stage 2.4 hooks
   for connection, transport, packet and event metadata. Add opt-in observation of
   incoming and outgoing event arguments, including broadcasts, for the detailed UI;
   payload capture is disabled when unused. Define an explicit data-update API rather
   than trying to observe arbitrary mutations of application-owned Go values. Keep
   additions compatible with the v2 API of Stage 2. Hook additions also update
   `LoggingHooks`, hook coverage tests and `docs/OBSERVABILITY.md`.
   Admin instrumentation inherits the owning server's logger through its namespace;
   authentication, queue overflow and shutdown diagnostics obey the stage 2.4
   instance isolation contract, verified with distinct handlers on two servers.
   Define snapshot/update synchronization before implementing UI handlers. For each
   Go node, register an observer first and then capture a state snapshot with a
   monotonic local watermark; both take the same state synchronization boundary, so
   comparing watermarks gives the guarantee of an atomic pair. Buffer
   updates from the registration on, send one combined `all_sockets`, then replay only updates
   after each node's watermark through the same ordered admin queue. Internal
   sequence/server IDs stay internal; the official UI wire format is unchanged.
   No global atomic cluster snapshot is promised. Add an optional adapter interface,
   separate from the command capability of item 4, to carry node
   snapshots/watermarks; ordinary `FetchSockets` alone cannot supply this
   synchronization boundary. Overflow or peer loss during initial
   sync aborts it and forces a fresh snapshot rather than presenting partial state
   as complete. Node instrumentation has no such watermark contract: mixed Go/Node
   observation is best-effort during concurrent mutations, with reconciliation
   after quiescence via a fresh snapshot/reconnect; validate convergence against the
   pinned UI and Node package. Node failure detection marks its sockets stale and
   removes them through supported UI events; do not rely only on missing stats.
2. **Admin namespace and authentication.** Provide `admin.Instrument`, called before
   `NewServer` because hooks are fixed there and because it wraps the adapter factory, which
   registers the authentication before the namespace accepts a CONNECT (2.2 *Registration in
   the factory*), and `Admin.Start` after it, with a
   configurable namespace (default `/admin`), `serverId`, authentication,
   session store, mode and read-only option. `serverId` defaults to the host name, so that a
   restarted server keeps its entry in the UI, which counts every ID it has seen; servers that
   would share a host name need an explicit one each. Accept `username`/`password` or
   `sessionId` in the namespace handshake auth; emit `session` for session reuse.
   Require configured authentication or explicit opt-out. Default to read-only;
   enforce it on the server as well as in advertised features. Support a shared
   session store for clustered deployments. Document the UI origin, CORS credentials
   and WebSocket origin settings needed for hosted and self-hosted UI connections.
3. **Statistics and detailed observation.** Emit `config` with only implemented
   `supportedFeatures`, and `server_stats` every two seconds with server identity,
   uptime, connection counts, namespace counts and `aggregatedEvents`. Production
   mode sends aggregate statistics; development mode additionally sends `all_sockets`
   and live `socket_connected`, `socket_updated`, `socket_disconnected`, `room_joined`,
   `room_left`, `event_received` and `event_sent` updates. Match upstream argument
   order, timestamps, binary handling and serialized socket fields; distinguish an
   Engine.IO session from its namespace sockets. Exclude admin traffic from detailed
   event observation to prevent recursion. Never serialize handshake auth; provide
   redaction for headers, socket data and event arguments.
4. **Administrative commands and cluster support.** Implement `emit`, `join`,
   `leave` and `_disconnect`, including namespace/room filters and the distinction
   between namespace disconnect and transport close. Add an optional adapter
   capability interface for `SocketsJoin`, `SocketsLeave` and `DisconnectSockets`
   rather than breaking the stage 2.2 `Adapter` interface. Implement it for memory,
   Redis and NATS; extend `adaptertest` with remote operations and peer-loss deadlines.
   Freeze result/error semantics in 5L-A: success means local application plus broker
   acceptance for remote commands, not confirmed execution by peers. Return partial
   local results and publication errors without implicit retries. Match Node's
   unacknowledged bulk join/leave/disconnect encoding; deadlines bound publication
   and snapshot queries, not remote execution. Tests separately observe remote state.
   Use the synchronized snapshot
   capability for Go nodes and `FetchSockets` for the documented Node fallback;
   deliver each server's statistics and live updates to admin clients
   across the cluster, and avoid duplicate observations. Advertise `JOIN`, `LEAVE` and
   `DISCONNECT` like their bulk forms only when the active adapter has the command capability:
   the UI selects one socket by a room filter, the same operation.
5. **Bounded delivery and shutdown.** Hooks only record or enqueue observations;
   they never emit or block on the UI. Separate workers send updates through queues
   bounded by both record count and bytes per admin consumer, including initial-sync
   buffering. Define and test overflow handling: count dropped updates, mark the view as
   stale and send a fresh snapshot on the same connection after a wait that grows with each
   overflow, rather than silently retaining stale state. The UI replaces its state on every
   `all_sockets`, so the connection stays. The number of sockets in a view and of development
   clients is bounded too. The root adds for this `Socket.Flush`, which waits until
   the messages queued before it are written; and for the commands
   `BroadcastOperator.SendPacket` and `LocalCommander`. Cap payload capture size, stop
   workers and
   tickers on close, and release observers. Benchmark disabled instrumentation,
   production mode and detailed mode against the same server workload; disabled
   payload observation adds no allocations to event dispatch.
6. **Documentation, example and release.** `docs/ADMIN_UI.md` owns the event contract,
   supported features, modes, lifecycle, buffering and cluster behaviour;
   `contrib/admin/README.md` owns installation and configuration. Update the
   `CLAUDE.md` ownership/layout tables and add a README link. Extend the chat compose
   example with a pinned static Admin UI service and authenticated instrumentation
   on each server. Release versions are listed in [Milestones](#milestones).

### Split: 5L single server, 5C cluster

The items above are delivered in two parts with separate gates.

**5L** (stages B1 to B5, after 2.3S, 2D and 2.4 as their table says; milestone M3A) runs one
Go server with the memory adapter and needs neither the Go client (2.3C), the migration tool
(2.5M), Stage 3 nor Stage 4b. It implements item 1 except the adapter
snapshot capability, cross-node watermarks, peer-loss abort of initial sync, mixed
Node observation and node failure detection; the local snapshot and its watermark
use the same synchronization boundary that 5C later exposes through the adapter.
It implements item 2 with an in-memory session store behind the frozen
session-store interface; item 3 in full; item 4 for local sockets, with commands
acting through the memory adapter's implementation of the optional command
capability; item 5 in full. For item 6, 5L writes `docs/ADMIN_UI.md` (single-server
behaviour), `contrib/admin/README.md`, the `CLAUDE.md` rows and the README link, and
adds `_examples/admin` (own module, built and tested by the v2 `examples` CI job): one server with the memory
adapter, a minimal page on `socket.io-client@4` with emit, join-room and leave-room
controls, and a compose service with the pinned static UI.

5L-A freezes, so that 5C is additive after `contrib/admin/v2.0.0` and the root
version it needs are tagged:

- the optional command capability (`SocketsJoin`, `SocketsLeave`,
  `DisconnectSockets`): signatures with `context.Context`, deadline handling and
  the result/error semantics of item 4 (success means local application plus
  broker acceptance for remote commands);
- the session-store interface: context-aware, error-returning, with session expiry,
  so a shared store can implement it;
- the root snapshot and watermark types: comparable and monotonic per server
  instance; between nodes 5C qualifies them with an identity of each start, not with
  `serverId`, which survives a restart;
- the exact `supportedFeatures` list advertised with the memory adapter for each
  mode and the read-only setting, taken from the pinned instrumentation.

**5C** (entry M5 and M3A, milestone M6) adds the rest: node snapshots/watermarks as
a separate optional adapter interface discovered by type assertion (the 5L command
capability does not change), its Redis and NATS implementations, remote
`SocketsJoin`/`SocketsLeave`/`DisconnectSockets` with Node's unacknowledged bulk
command encoding on the broker, peer-loss abort of initial sync, a shared session
store, cluster-wide statistics and live updates without duplicates, the mixed
Go/Node fallback, node failure detection, the cluster section of
`docs/ADMIN_UI.md` and admin instrumentation in the chat compose stack.

DoD for 5L: event fixtures from the pinned upstream instrumentation match the Go
output, including positional arguments and date encoding. Browser tests against the
actual pinned UI cover authentication, reconnect/session reuse, statistics, socket
and room lists, transport upgrades, binary event display, live updates and
administrative commands on local sockets. Tests prove that read-only mode rejects
commands, payload redaction holds, admin events do not recurse, slow admin consumers
do not stall application sockets, and shutdown leaks no library-owned goroutines.
During initial sync and reconnect, continuously connect/disconnect sockets and
change rooms on the server; assert that the UI converges without resurrected
sockets, missed removals or duplicate entries. Exercise snapshot queue overflow and
actual UI reconnect. The memory adapter's 2.2 conformance tests gain local
`SocketsJoin`/`SocketsLeave`/`DisconnectSockets` cases and pass under `-race`; 4A
moves them into `adaptertest`. Benchmark results for disabled instrumentation,
production and detailed mode and the tested upstream versions are recorded in the
M3A release notes; the protocol checks of S5 and the 2.4 DoD remain green.

Acceptance for 5L: owner starts the `_examples/admin` compose stack and opens the
unchanged Admin UI, both the pinned self-hosted service and the hosted UI. Two tabs
of the example page appear as live connections; sending events, joining and leaving
rooms and closing a tab update the corresponding views. The default read-only mode
rejects commands; with administrative commands enabled, a socket can join/leave a
room and be disconnected. Restarting the server is visible in the UI, and
reconnecting the UI refreshes its state.

DoD for 5C: the 5L DoD remains green on each node. Additionally, during initial sync
and reconnect, continuously connect/disconnect sockets and change rooms on two
nodes; assert that the UI converges without resurrected sockets, missed removals or
duplicate entries. Exercise the documented mixed-Node fallback after quiescence.
Race tests and the expanded `adaptertest` pass for all three adapters. Cluster tests
cover two Go nodes with Redis and NATS and a mixed Go/Node Redis cluster with
instrumentation on both nodes: an admin client connected to one node sees remote
sockets and server statistics and can administer remote sockets. Benchmark results
and tested upstream versions are recorded in the M6 release notes; earlier protocol
and observability checks remain green.

Acceptance for 5C: owner starts the chat compose stack and opens the unchanged Admin UI.
The UI shows both servers and their live connections; sending messages, joining and
leaving rooms and closing a tab update the corresponding views. With administrative
commands enabled, a remote socket can join/leave a room and be disconnected. Killing
one server is visible in the UI while the surviving server remains observable;
reconnecting the UI refreshes its state. Repeat with Redis and NATS. Passing this
acceptance completes product scope and opens the final benchmark stage.

## Stage 6. Final comparative benchmarks

Entry: M6, including Admin UI and the adapter updates. Earlier microbenchmarks
remain regression gates; this stage compares complete servers after product work.
Owner freezes the matrix in 6A before measurements; runner implementation can then
proceed independently in 6B. Reserved measurement hosts run one candidate at a time.

**Candidates and compatibility.** Compare our final v2, `zishang520/socket.io` and
the official `socket.io` JS/TS server running on Node.js. Pin exact commits/tags,
Go/Node versions, dependency lockfiles and build flags. Also record this fork's
v1 line (the repository-root module `github.com/sshaplygin/go-socket.io` at a commit pinned in 6A; `v1.5.0` once tagged) as a legacy baseline for shared scenarios, with a compatible EIO3 client;
report it separately from EIO4 comparisons. A feature support matrix must mark
unsupported cases, never score them as zero throughput. Benchmark wrappers implement
the same application logic and wire payload/ACK contract; TS source is built before
timing, with no development server or runtime transpilation.

**Workload matrix.** Freeze exact payload sizes, room topology, connection counts,
offered rates and run lengths in a checked-in manifest. Required scenarios:

| Scenario | Controlled dimensions | Primary measurements |
| --- | --- | --- |
| Idle and connection churn | 1k/10k sessions; websocket-only, polling-only, polling-to-websocket upgrade | RSS per session, CPU, connect latency, failures, cleanup |
| Events and ACKs | one-to-one; text and binary at 64 B, 1 KiB and 64 KiB; fixed-rate load and saturation sweep | delivered msg/s and bytes/s; p50/p95/p99 latency, timeout/error/drop rate |
| Room broadcast | fixed room membership/fan-out; memory and two-node Redis | recipient deliveries/s, end-to-end latency, broker load |
| Overload and recovery | stalled receivers, bounded queues, disconnect/reconnect and server drain | healthy-client latency, memory/queue peaks, rejected work, recovery time |
| Product observability | disabled; comparable aggregate metrics/logging; Admin UI production and detailed modes with one real connected UI | throughput/latency/memory cost relative to each candidate's disabled mode |

For unsupported observability/adapter combinations, report our feature overhead
separately; do not compare it with an uninstrumented competitor. NATS is an own-v2
extension unless a candidate supports equivalent semantics. Retain the prepared
dense-polling microbenchmark alongside server RSS measurements; wire-byte limits
alone do not establish decoded-memory parity.

**Measurement protocol.** Use identical server CPU/memory limits, network/TLS and
compression settings, heartbeat/size/queue policies where configurable, and broker
versions/topology. Record differences that cannot be aligned. Publish separate
single-core and fixed multicore-budget results, including process/worker topology;
do not compare unrestricted Go scheduling against a CPU-capped Node process.
Keep load generators and brokers off server measurement cores; verify generator
headroom. Use the same pinned client generator for EIO4 candidates and validate
traffic/counts before timing. Use an open-loop fixed-rate phase with latency from
scheduled send time, so slow replies do not silently reduce offered load; report
scheduled, sent, acknowledged and delivered totals, including failed/time-out work.
Freeze saturation criteria in 6A: maximum sustainable rate requires p99 <= 100 ms,
errors/timeouts <= 0.1%, and no sustained queue/RSS growth in the measured window.
Report other operating points too; this definition is not a promise that v2 wins.

Use at least 30 s warm-up and 120 s measurement, ten independent runs per published
comparison, randomized candidate order and a fresh process per run. Record host/OS,
CPU affinity, runtime/GC settings, resource counters and confidence intervals.
Keep runtime-specific GC/heap/alloc/goroutine or event-loop diagnostics separate
from cross-runtime metrics; archive raw samples and analysis scripts. Correctness
checks run before and after load; missing deliveries are counted, not discarded.

**Deliverables and gate.** Add an isolated `benchmarks/` harness with independent
runner modules/manifests, one documented command per scenario, and
`docs/BENCHMARKS.md` owning methodology, support matrix and results. Store raw data,
configs, checksums and charts as versioned downloadable artifacts; update the
CLAUDE.md ownership map and link the report from README. CI validates runners and a
short smoke scenario; full results come from reserved hosts. Acceptance requires
complete comparable results, recorded unsupported cases and an independent rerun
of a representative scenario within the published uncertainty, not a preselected
performance ranking. Investigate mismatches and limitations in the report. If this
stage triggers code changes, rerun affected correctness gates and comparisons with
new revision IDs; release them separately. M7 closes the benchmark scope.


## Stage 7. Additional Engine.IO transports

Entry: M7 and the owner's authorization. Output: WebSocket over HTTP/2 in the root module,
WebTransport over HTTP/3 in the module
`github.com/sshaplygin/go-socket.io/v2/contrib/webtransport/v2`, then Go client support and
a raw HTTP/2 stream transport. Paths are relative to `v2/`. Server work precedes client
work; client-only defects found earlier go to issues.

Root-module changes are additive to the frozen contract, as in M3A: no exported signature of
`Options`, `Hooks`, the root API, `transport.Transport` or `transport.Conn` changes. The
default `Options.Transports` stays `[polling, websocket]`. The root module gets no new
dependency: `quic-go`, `webtransport-go` and `golang.org/x/net` stay out of its build list,
and its `go` directive stays at 1.26.

| Transport | HTTP version | Reference | Clients it serves |
| --- | --- | --- | --- |
| WebSocket over extended CONNECT (RFC 8441), name `websocket` | HTTP/2 | none; v2 extension | browsers that upgrade from polling on an established HTTP/2 connection |
| WebTransport, name `webtransport` | HTTP/3 | Node engine.io >= 6.5.2, engine.io-parser >= 5.2.1, socket.io-client >= 4.7.2 | browsers; the Go client after 7.5 |
| Raw HTTP/2 stream, name fixed in 7.0 | HTTP/2 | none; v2 extension | clients in any language with a duplex HTTP/2 client; Chromium browsers through `fetch` in split mode |

Constraints the slices build on:

- The standard library serves extended CONNECT from Go 1.24 and only when the `GODEBUG`
  environment variable contains `http2xconnect=1` at process start. The switch is
  process-wide: browsers then send WebSocket CONNECT requests to every WebSocket handler of
  the process. `http.Server.HTTP2.EnableConnectProtocol` (golang/go#53208) is not in a Go
  release; 7.0 records its status. Below Go 1.24, and without the switch, an HTTP/2 request
  for `transport=websocket` keeps the HTTP 501 answer described in
  [V2_PROTOCOL.md](V2_PROTOCOL.md).
- An HTTP/2 `ResponseWriter` panics when written or flushed after its handler returns, so a
  transport on an HTTP/2 stream blocks in `ServeHTTP` for the life of the stream and
  serializes every write, flush and deadline call with the handler's exit.
- An Engine.IO WebTransport client sends no query string. The first packet on the first
  bidirectional stream is `open`; it carries `{"sid": ...}` when the stream upgrades an
  existing session. The server takes the choice between a new session and an upgrade from
  that packet.
- Only a transport whose connection can pause is an upgrade source. Polling is the only one,
  as in Node, where polling upgrades to `websocket` and `webtransport` and WebSocket
  upgrades to nothing.
- Node `ws` does not implement RFC 8441, so Node clients and the Node server provide no
  oracle for 7.2.

### 7.0 Contract and spikes

Entry: Stage 7 entry. Exit: the owner confirms the recorded contract. No library code lands
in this slice.

- `_experiments/h2-xconnect` (Go 1.24+): what a handler sees for an extended CONNECT request
  (method, `r.Proto`, `:protocol`); flush, read and write deadlines through
  `http.ResponseController`; calls after the handler returns; a peer `RST_STREAM`;
  `http.Server.Shutdown`, `ReadTimeout` and `WriteTimeout` on an open stream.
- Browser matrix for WebSocket over HTTP/2: Chrome, Firefox and Safari against the spike
  server, WebSocket-first and polling-then-upgrade, recording which requests use HTTP/2.
- `_experiments/wt-framing`: golden fixtures of the WebTransport stream framing from the
  pinned `engine.io-parser`, and a trace of the in-band handshake (new session and upgrade)
  against the pinned Node server with `@fails-components/webtransport`.
- Pinned `quic-go` and `webtransport-go` versions and their Go floor; the certificates
  browsers accept for WebTransport (a locally trusted CA or `serverCertificateHashes`); the
  QUIC limits available against resource exhaustion.
- The WebTransport server of `zishang520/socket.io`, read as a second implementation.
- Decisions recorded in this file and in V2_PROTOCOL: the Go versions and the enabling
  mechanism for 7.2; the signature of the in-band handshake entry point of 7.1; the request
  check applied to a WebTransport session (Node applies none); the names of new constants,
  interfaces and of the 7.6 transport.

DoD for 7.0: each experiment is a standalone module accepted by `make experiments`; the PR
description lists the commands run and their output; every constraint above and every open
question of this stage is confirmed with evidence or recorded as a limitation in
V2_PROTOCOL.

Acceptance for 7.0: the owner reads the reports and confirms the contract. If the browser
matrix shows no browser using HTTP/2 for the polling-then-upgrade case, 7.2 moves to
[Out of scope](#out-of-scope) and M8 contains 7.1 only.

### 7.1 Core seams

Entry: 7.0. Exit: the seam tests pass and the existing Engine.IO suite is unchanged.

- An optional interface marks a transport that uses one request per connection. It
  replaces the transport name literal in the same-transport check of `engineio/server.go`.
- A transport declares the request methods it accepts for a handshake without `sid`, so a
  `CONNECT` request can open a WebSocket-first session over HTTP/2. The default stays `GET`
  and `OPTIONS`.
- Optional interfaces replace the concrete polling and WebSocket types in the mapping of
  `Accept` errors to HTTP answers and in the advertised `maxPayload`. Existing statuses, log
  text and reasons do not change.
- `Manager.UpgradeFrom` and the upgrade check advertise and accept an upgrade only from a
  transport whose connection can pause. A WebSocket session advertises no upgrades when a
  third transport is configured.
- An additive server entry point takes an accepted `transport.Conn` whose session the
  request query does not identify, reads the first `open` packet under `UpgradeTimeout`, and
  creates a session or upgrades the one that `sid` names.
- Section 2.1 and the godoc state that a connection on an HTTP stream blocks in `ServeHTTP`
  for the life of the stream, while the hijacking WebSocket connection returns at once.
- New `HandshakeResult*` and reason constants only where no existing value fits.

DoD for 7.1: tests with a fake stream transport and a fake in-band transport cover the
handshake, the upgrade from polling with the probe, a rejected second request of the same
transport, an upgrade from a non-pausing transport that is neither advertised nor accepted,
the heartbeat, close, and a first packet that is missing, malformed or names an unknown
`sid`; each test checks connection and goroutine cleanup. The existing Engine.IO tests pass
unmodified under `-race`. A test fails when the method set of `transport.Transport` or
`transport.Conn` changes. `make graph freeze fixtures` and the `min-go-v2` job pass. API.md,
V2_PROTOCOL and CHANGELOG list the additions.

Acceptance for 7.1: with default options the `upgrades` list of the OPEN packet and every
rejection status, body and log record are identical before and after the change, shown by
the unmodified existing tests; the diff of exported identifiers contains additions only.

### 7.2 WebSocket over HTTP/2

Entry: 7.1. Exit: M8 acceptance. V2 extension without a Node reference; V2_PROTOCOL and
PARITY mark it as such.

- `websocket.Transport.Accept` accepts `CONNECT` with `:protocol=websocket`: it checks
  `Sec-WebSocket-Version: 13` and `CheckOrigin` and answers 200 without
  `Sec-WebSocket-Accept`. The HTTP/1.1 hijack path does not change.
- A stream adapter implements `net.Conn` over the request body and the `ResponseWriter`
  and feeds the existing frame reader and writer. It flushes after every write, has no
  half-close, maps a peer `RST_STREAM` to a closed transport, and applies deadlines through
  `http.ResponseController`. After the handler returns, every call on the adapter fails
  with `net.ErrClosed`.
- `Server.Close` ends the HTTP/2 streams, so `http.Server.Shutdown` returns.
- V2_PROTOCOL records the Go versions and the switch, its process-wide effect, the effect
  of `ReadTimeout` and `WriteTimeout`, the stream limit per connection, head-of-line
  blocking with polling on the same connection, and that a proxy that terminates TLS and
  speaks HTTP/1.1 to the server bypasses the transport.
- An example serves TLS with the switch set.

Tests run in a helper process started with the switch, because the standard library reads
it once at start. Every Go release that v2 supports (1.26 and later) has the switch, so
they do not skip. The test client is the standard library HTTP/2 client with the RFC 8441
handshake and the existing framing.

| Test | Asserts |
| --- | --- |
| H2-1 | OPEN, text and binary MESSAGE round trips |
| H2-2 | polling to WebSocket upgrade with the probe on one HTTP/2 connection |
| H2-3 | WebSocket-first session opened by `CONNECT` |
| H2-4 | `MaxPayload`, close codes, deadlines and a peer `RST_STREAM` |
| H2-5 | switch off: the client gets a stream error and the server keeps no session; an HTTP/2 `GET` gets 501 with `reason="no hijacker"` |
| H2-6 | a rejected `Origin` |
| H2-7 | writes, deadline calls and `Close` from other goroutines that race the handler's exit never panic, under `-race` and repeated |
| H2-8 | `Server.Close` followed by `http.Server.Shutdown` returns within a bound |
| H2-9 | fuzz target over the adapter with a committed seed corpus |
| H2-10 | no connection or goroutine remains after cleanup |

DoD for 7.2: H2-1 to H2-10 pass with `-race -shuffle=on`; `BenchmarkH2Websocket*` sits
beside the WebSocket benchmarks and the CI benchmark job runs it with the switch set; the
`min-go-v2` job runs the tests; V2_PROTOCOL, PARITY, `engineio/README.md` and
CHANGELOG are updated.

Acceptance for 7.2: the owner opens the example over HTTPS in Chrome. The network panel
shows the polling requests and the WebSocket on one HTTP/2 connection, events and
acknowledgements round-trip, and the session log reports `transport=websocket`.

### 7.3 WebTransport over HTTP/3

Entry: 7.1. Exit: M9 acceptance. Reference: Node engine.io with the versions of the table
above.

- `contrib/webtransport` has its own `go.mod` with the Go floor of `quic-go`, its CI job
  (build, tests with `-race`, vet, lint, `govulncheck`), its change-classifier entry, its
  place in `ci-ok` and its `CLAUDE.md` layout row.
- An HTTP/3 handler on the Engine.IO path accepts the WebTransport session, takes the
  first bidirectional stream under `UpgradeTimeout` and passes the connection to the 7.1
  entry point. A second stream closes the session. The request check is the one fixed in
  7.0.
- Framing follows the 7.0 fixtures. The transport applies `MaxPayload` and deadlines, maps
  a stream reset to a closed transport, and exposes QUIC limits (streams, sessions, idle
  timeout) as fields with defaults.
- A helper serves UDP on the port of the TCP server. The library does not manage
  certificates.
- `upgrades` lists `webtransport` for a polling session only.
- An example has a browser page and certificate instructions.

| Test | Asserts |
| --- | --- |
| W-1 | round trips with a `webtransport-go` client |
| W-2 | frames equal to the 7.0 fixtures in both directions |
| W-3 | a new session opened by the in-band `open` packet |
| W-4 | upgrade from polling with the probe |
| W-5 | an unknown `sid`, a wrong first packet, no stream before the timeout and a second stream each close the session with a logged reason |
| W-6 | `MaxPayload`, deadlines, close and stream reset |
| W-7 | a rejected request, per the 7.0 request check |
| W-8 | fuzz target over the frame decoder with a committed seed corpus |
| W-9 | no goroutine of the module or of `quic-go` and no UDP socket remains after cleanup |
| W-10 | the Node server trace of 7.0 decodes to the recorded packets |

DoD for 7.3: W-1 to W-10 pass with `-race -shuffle=on`; in the root module
`go list -deps ./...` lists no `quic-go` or `golang.org/x/net` package, checked in CI; the
module's benchmarks are committed; V2_PROTOCOL, PARITY, the module README and CHANGELOG are
updated. At tag time the module builds against the released root version without a
`replace` directive.

Acceptance for 7.3: the owner runs the example and connects `socket.io-client` >= 4.7.2 in
Chrome, once with `transports: ["webtransport"]` and once with
`["polling", "websocket", "webtransport"]`. Both connect, the second upgrades to
WebTransport, and events and acknowledgements round-trip. The PR records the command, the
browser version and the result.

### 7.4 Benchmarks addendum

Entry: 7.2 and 7.3. The Stage 6 harness gains idle-session and echo scenarios for WebSocket
over HTTP/2 and for WebTransport. Candidates are this module, the Node server and
`zishang520/socket.io` where they implement the transport; an unsupported combination is
marked, never scored as zero.

DoD and acceptance for 7.4: the Stage 6 measurement protocol and gate apply, and
`docs/BENCHMARKS.md` receives a report revision.

### 7.5 Go client

Entry: 7.2, 7.3 and the owner's authorization. `engineio/client` dials WebSocket over
HTTP/2 with the standard library HTTP/2 client, `contrib/webtransport` gains a client
transport, and `client/` exposes both through its options.

DoD for 7.5: the Go client passes the transport round-trip, upgrade, close and cleanup
tests against the Go server over each transport, with `-race`.

Acceptance for 7.5: the Go client connects to the pinned Node server over WebTransport and
exchanges events and acknowledgements in both directions.

### 7.6 Raw HTTP/2 stream

Entry: 7.5 and the owner's confirmation that it is needed. V2 extension without a Node
reference. The transport carries Engine.IO packets on plain HTTP/2 request and response
bodies, without a WebSocket handshake and without the extended CONNECT switch, so the
server does not depend on it. A proxy that buffers request bodies or speaks HTTP/1.1 to the
server breaks it.

The transport has its own name, uses the WebTransport packet framing and the 7.2 stream
adapter, and is an upgrade target from polling. It has two modes with one framing:

| Mode | Requests | Clients |
| --- | --- | --- |
| duplex | one request; its body carries client packets while its response carries server packets | any HTTP/2 client that reads the response while it writes the request body: Go, Node `http2`, Rust, JVM, .NET, C |
| split | two requests bound by `sid`: one streams client packets in its body, the other streams server packets in its response | Chromium browsers with `fetch`, where a request with a streaming body (`duplex: "half"`) yields its response only after the body ends |

The wire contract is independent of the implementation language. A ROADMAP change fixes it
before the slice starts, and V2_PROTOCOL then owns it: the request method, path, query and
headers of each mode; the response status and headers; the framing; the order of the first
packets for a new session and for an upgrade; the heartbeat; `MaxPayload`; how each side
closes and what a stream reset means; how the server binds and routes the two requests of
the split mode, including during an upgrade from polling; the `Origin` and CORS rules for
browser requests; and the numbered tests. The same change confirms, with a spike in
current Chromium, the `fetch` behaviour the split mode relies on. Committed test vectors
(packets and the byte streams of both directions for a new session, an upgrade, a
heartbeat and a close) let a client in any language check itself without this repository's
code.

Clients and examples of the slice:

- the Go client, which dials the duplex mode with the standard library;
- a Node example of the duplex mode on the core `http2` module, written from V2_PROTOCOL
  and the test vectors only, as the check that the contract is sufficient for another
  language;
- a browser example of the split mode with `fetch` for Chromium, with a page that reports
  when the browser lacks streaming request bodies. A custom transport for
  `socket.io-client` (the `transports` option of engine.io-client >= 6.6) is part of the
  example when the contract change finds that option sufficient.

DoD for 7.6: tests equivalent to H2-1 to H2-10 pass for both modes with the Go client
under `-race`; the committed test vectors are replayed against the server and against the
Go client in tests; the Node example runs in a CI job against the server and exchanges the
packets of the test vectors; a committed benchmark compares the duplex mode with 7.2 on
equal payloads and the PR reports both results; V2_PROTOCOL, PARITY and CHANGELOG are
updated.

Acceptance for 7.6: the owner runs three clients against the example server over TLS: the
Go client, the Node example, and the browser example in Chrome. Each exchanges events and
acknowledgements in both directions, `upgrades` lists the transport, and the session log
reports the transport and its mode. The PR records the commands, the Node and Chrome
versions and the results.


## Milestones

| Milestone | Content | Release |
| --- | --- | --- |
| M2 | G2, Engine.IO v4, memory adapter and Socket.IO codec integrated; consumer experiments absorbed into their packages | Reviewed `v2-next` snapshot |
| M3 | Socket.IO runtime, client, the v1 features of 2.3F, observability, conformance, migration guide and tool | `v2.0.0`, `v2/contrib/otel/v2.0.0`; a `v2/cmd/socketio-migrate` tag (2.5M) |
| M3A | Admin UI on a single server (5L); accepted before or after M3 | tagged after M3: `contrib/admin/v2.0.0`, which requires the first root tag with the additive core changes: `v2.0.0` when 5L merged before it, otherwise the next root minor |
| M4 | Single-server chat | `v2.1.0` |
| M5 | Broker adapters and cluster chat, including mixed Go/Node Redis | `v2.2.0`, then Redis/NATS module tags |
| M6 | Cluster administration (5C) | `v2.3.0` (`adaptertest` and capability additions), then Admin module and adapter minor releases |
| M7 | Comparative benchmarks and reproducible artifacts | Report revision |
| M8 | Transport seams and WebSocket over HTTP/2 (7.1, 7.2) | next root minor |
| M9 | WebTransport over HTTP/3 and the transport benchmarks (7.3, 7.4) | `v2/contrib/webtransport/v2.0.0` |
| M10 | Go client transports and the raw HTTP/2 stream (7.5, 7.6) | next root minor; `contrib/webtransport` minor |

Each milestone takes the next root minor at its tag; the numbers above assume the
order M3 with 5L merged, M4, M5, M6. 2.3M (wave 2M) is not a milestone and renumbers none: the first root
minor tagged after its join gate carries it and repeats the 2.3M Acceptance command at tag
time. The same holds for 2.3R (wave 2R) and the command of its stage R3. 2.3J (wave 2J) is no milestone either and needs no tag. Acceptance checks run before tagging. Publication checks that require released
module versions run at tag time. Tags require the owner's explicit instruction;
see [CONTRIBUTING.md](../CONTRIBUTING.md#releases). A reviewed M2 snapshot does not
receive development PRs; topic branches continue to target `master`.

## Out of scope

Engine.IO v3 in v2; JSONP polling; connection state recovery across servers, which needs an
adapter that keeps sessions and packets in the broker (2.3R recovers on one server);
permessage-deflate in v2; a server-sent events transport (one direction only; polling is the fallback);
WebSocket over HTTP/3 (RFC 9220); WebTransport over HTTP/2; Redis sharded Pub/Sub, Cluster, Ring and replica-routed clients;
cluster broadcast ACKs; NATS JetStream persistence; framework-specific integration
packages; trace-context propagation through the Redis adapter.
