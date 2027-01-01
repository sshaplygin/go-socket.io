# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow SemVer.

This file records the v2 module, `github.com/sshaplygin/go-socket.io/v2`. V1 changes
are recorded in Git commits and PRs; see the [contribution policy](../CONTRIBUTING.md#pull-requests).

## Unreleased

### Added

- `engineio.Options.RequestBodyTimeout` (roadmap 2.4): when positive, it replaces the `RequestBodyTimeout` of
  the server's polling transport, so a longer or shorter limit for the body of a polling POST needs no list
  of transports. Zero keeps the transport value, 30 s by default; `Normalize` rejects a negative value and
  `NewServer` treats it as zero. Only a negative value of the transport's field, with zero here, turns the
  limit off. The ping timeout still ends the session of an upload that takes longer than it allows.
- The Go client decodes the events of a server with connection state recovery (roadmap 2.3C, *Offset argument*):
  Node's `connectionStateRecovery` appends an offset string to the events it stores. When the CONNECT ack of a
  namespace had a `pid`, an event without an acknowledgement ID that has another number of arguments than its
  descriptor takes is decoded once more without its last argument, if that is a string. `RegisterEvent` gets the
  offset as the last argument. The second decoding adds 16 allocations and about 0.9 us to an event
  (`BenchmarkClientOffsetDispatch`, Apple M1 Max, GOMAXPROCS 3).
- `cmd/socketio-migrate`, a module of its own (roadmap 2.5M): with `-fix` it rewrites a server and a Go
  client on the v1 module into v2 code: the imports, the server and engine options, `Conn` and the IDs of the
  sockets, the callbacks and the middleware, untyped events and emits with their acknowledgements, rooms,
  namespaces and volatile emits, the accessors, `Serve`, `Connect` and `Close`, and an adapter for an
  interface of the project that takes a `Conn`. Every other v1 declaration gets a diagnostic that says what to
  use and links to [docs/MIGRATION.md](../docs/MIGRATION.md), and does not build with v2. Two diagnostics name
  what no build shows, the JavaScript clients and strings with `EIO=3`. `make migrate` lints and tests the
  tool: it builds the rewritten test subjects with the v2 module, compares the packets of a rewritten server
  with those of v1, and rewrites, builds and runs `_examples/gin-gonic` of v1 and a part of
  [socketio-live-lab](https://github.com/sshaplygin/socketio-live-lab).
- Several namespaces on one connection of the Go client (roadmap 2.3F, stage F4): `Client.Socket` returns a
  `*client.Socket` with `Connect`, `Disconnect`, `SetAuth`, `ID`, `Connected`, callbacks and handlers of its
  own. All sockets share the session, one reconnection loop and the outbound budget; the session closes with
  the last namespace, and `Client.Close` ends all of them. The methods of `Client` act on the namespace of the
  address. Unlike in v1, `Client.Connect` connects that namespace only: each other socket needs its `Connect`.
- `Volatile` of `Client` and `client.Socket` (roadmap 2.3F, stage F4): a message is dropped unless its
  namespace is connected and nothing waits for the transport, and `EmitWithAck` then returns
  `ErrVolatileDropped`.
- `_examples/client` (roadmap 2.5D) joins the chat of another example with package `client`: it reconnects,
  prints a rejection and ends on SIGINT and SIGTERM. `TestFrameworkSmoke` in `_examples/smoke` logs in to
  the chat on `net/http`, gin, echo, iris and GoFrame with the Go client over websocket, in `make examples`.
- `TestGoClientNodeServer`, the Go client against `socket.io` 4.8.4 over polling and websocket, in `make
  conformance` (roadmap 2.3C, stage C4); a runnable example of package `client`; the records of the client
  in docs/OBSERVABILITY.md, with tests of their level, their logger and their content.
- `BenchmarkConnect` and `BenchmarkClientEventDispatch` of package `client`. Medians of 6, from `New` to
  `Close`: a client that connects and gets one answer takes 0.10 ms over websocket and 0.19 ms over
  polling; with 500 events emitted before `Connect` 4.5 ms and 16.5 ms, because the client sends each event
  over polling in a POST of its own.
  Over a network each of these POSTs takes a round trip. An event with its handler and its answer takes 8.7 us,
  13.0 KiB and 111 allocations, most of them for JSON. Connections in memory or none, the server included in
  the first four. Apple M1 Max, macOS (Darwin 25.6.0), GOMAXPROCS 10, 0.3 s for each sample.
- The Go client reconnects after the loss of a session (roadmap 2.3C, stage C3), with the options, defaults
  and callbacks of v1: `WithReconnection` (on), `WithReconnectionAttempts` (no limit), `WithReconnectionDelay`
  (1 s), `WithReconnectionDelayMax` (5 s), `WithRandomizationFactor` (0.5), `OnReconnectAttempt`,
  `OnReconnect`, `OnReconnectError` and `OnReconnectFailed`. The next CONNECT has the payload of `WithAuth`,
  `OnConnect` runs again, and what was emitted meanwhile follows its ack. `Connect` during a reconnection
  waits for it, where v1 dials at once. An emit with the `ctx` of a connection that has ended is not sent on
  the next one.
- Package `client`, the Go client (roadmap 2.3C, stage C2), with the names of v1: `New` and its options,
  `Connect`, `Close`, `Connected`, `ID`, `OnConnect`, `OnDisconnect` and `OnError`. Event descriptors
  register handlers on it and emit to it. `Connect` returns after the CONNECT ack, takes a context and
  returns a rejection as a `*socketio.ConnectError`; `WithAuth` sets the credentials. What is emitted
  before the ack waits for it. Heartbeats and acknowledgements go on while a callback or handler runs.
  Differences from v1: `WithWriteBufferSize` has the default 1024 and not 64, `WithCloseTimeout` the ping
  timeout and not one minute, and a session opens on the last transport of the list and has no upgrade.
- `HandleClient` of `Event` and `AckEvent` works (roadmap 2.3C, stage C1): it registers a typed handler
  on a `ClientRegistration` and answers the events of the server with the conventions of `Handle`.
  Before, it returned `ErrNotImplemented`, which no operation returns any more.
- `client.Dialer.DialContext` and `websocket.Transport.DialContext` (roadmap 2.3C, stage C1): a context
  that ends stops a dial at once, in the TCP connect, the CONNECT to a proxy, the handshake or the wait
  for `OPEN`. The dialer returns also when a transport takes no context, whose late connection it closes,
  and takes a transport that ends its goroutine for a failed one.
- `client.SessionState` (roadmap 2.3C, stage C1), an optional interface that the connections of
  `client.Dialer` implement: the first cause of the end of the session and the `pingTimeout` of the server.
- The examples of v2 (roadmap 2.5D): `_examples/default-http`, `dockerize-default-http`, `gf`, `gin-cors`,
  `gin-gonic`, `go-echo`, `graceful-shutdown`, `iris` and `pprof` use the v2 API, and their page
  `socket.io-client` 4.8.4. `_examples/gradual-migration` serves the clients of v1 and v2 on one URL.
  Each `http.Server` in them has a `ReadTimeout` of 30 s.
  `make examples` tests them with `socket.io-client` 4, the last one also with 2.5.0; it needs Node and
  `make examples-deps`. The two Redis examples do not build: they wait for the Redis adapter.
- The migration guide from v1, [docs/MIGRATION.md](../docs/MIGRATION.md) (roadmap 2.5D): the v2 form of
  each v1 declaration with the category of `socketio-migrate`, the upgrade of the wire protocol and of the
  JavaScript clients, the behaviour that changes although the code compiles, the features that v2 does not
  carry, a gradual migration with both servers on one path, and two worked examples. The diagnostics of
  the tool link to its headings. [docs/V2_PROTOCOL.md](../docs/V2_PROTOCOL.md#not-implemented) lists every
  part of the protocols and of the Node server that v2 does not implement.
- `polling.Transport.RequestBodyTimeout` (roadmap 2.4) limits how long the body of a polling POST can take
  to arrive, as `httpRequestBodyTimeout` of the Node server. **It is on by default, with 30 s**: a body that
  is not complete then is answered with HTTP 408, and its session closes with reason `transport error`.
  Before, only `MaxPayload` and the ping timeout bounded an upload: with the default heartbeat it could
  take 60 s after a `PING`, and up to 80 s when it began right after `OPEN` or a `PONG`. A negative value
  turns the limit off;
  [V2_PROTOCOL.md](../docs/V2_PROTOCOL.md) has the options for that.
- Dynamic namespaces (roadmap 2.3F, F3). `Server.NamespaceFunc` registers a rule, `DynamicNamespace`,
  for names that the application has not created, as `io.of(regexp)` and `io.of(function)` of Node and
  `OfFunc` of v1. A CONNECT to a name that `Match` accepts creates the namespace; `Setup` registers its
  middleware and handlers once, however many clients ask for it at the same time. `Match` and `Setup` run
  within `Options.ConnectTimeout` and do not hold up the heartbeat or the other namespaces of the client.
  A rule has at most `Max` (1000) namespaces, and one that no client has used for `Idle` (1 min) is
  removed and its adapter closed; `Server.Namespace` with its name makes it permanent.
  `Server.DynamicNamespaces` lists the namespaces of a rule, `Namespace.Pattern` names the rule, and an
  observer gets `ObserveNamespaceRemoved`. `SocketInfo`, `BroadcastInfo` and `AdapterMessage` have the
  new field `Pattern`, which the metrics of `contrib/otel` use in place of the name that a client chose.
- Volatile messages (roadmap 2.3F, F2). `Socket.Volatile` and `BroadcastOperator.Volatile` send a
  message only to a client whose connection has nothing queued or being written, and drop it otherwise,
  for each recipient on its own. A client that reads slowly thus gets the messages that it has time
  for, and no volatile message closes its session with `write buffer full`. A drop is no error, except
  for `EmitWithAck` and `RequestAck`, which return `ErrVolatileDropped` at once.
  `BroadcastResult.LocalRecipients`, the hook `MessageQueued` and an observer count only what was queued.
  An adapter gets the new field `BroadcastFlags.Volatile` and delivers with
  `VolatileDeliverer.DeliverVolatile` of `Namespace.LocalSockets`; one that does not know the field
  delivers to all.
- `Socket.LastRooms` (roadmap 2.3F, F1): the rooms that a socket was in when it ended, for
  `Namespace.OnDisconnect` to tell their members who left, as the `disconnecting` event of v1 and Node
  does. The result is empty for a socket that had left every room, and `Namespace.To` without rooms
  selects the whole namespace, so check its length.
- `_examples/admin`, the tests of `contrib/admin` with the official Admin UI 0.5.1 in a headless Chrome
  (`make admin-browser`) and `BenchmarkAdmin` (roadmap stage 5, B5). The example has a server, a page with
  rooms and the unchanged UI in Docker Compose.
- `BenchmarkAdmin`: an event over a websocket connection in memory, its broadcast to the four clients of a
  room and its acknowledgement, the clients included. Medians of 10: 31.3 us, 30.0 KiB and 280 allocations
  without the module; 32.5 us with it and no admin client, 33.2 us with an admin client in production mode,
  both with the same allocations and at most 10 bytes more; 69.2 us, 98.6 KiB and 965 allocations with an
  admin client in development mode, which gets five events for each operation, their way to it and its work
  included. Apple M1 Max (10 cores), macOS 26.7.3 (Darwin 25.6.0), Go 1.26.0 darwin/arm64, GOMAXPROCS 10. The
  four cases did not run in turns, and the load average was 5 to 7.
- The observation of a server (roadmap stage 5, B1). `Server.Observe` reports each namespace that is
  created, each socket that connects or ends, each room joined or left and each `SetData`, with a
  watermark, and on request each event received or sent. `Server.Snapshot` returns the namespaces
  and up to a limit of connected sockets with their rooms and the watermark of the last change in
  them, so that an observer registered before it gets every later change exactly once.
  `Server.Namespaces` returns the namespaces with the number of their connected sockets, and
  `Socket.Snapshot` the `RemoteSocket` of a socket, also after its end.
- `BenchmarkServerSnapshot`: a snapshot of 1000 sockets of three rooms, during which every change of
  the server waits, takes 121 us with 1000 connected sockets, 123 us with 10 000 and 130 us with
  100 000 (medians of 10), with 135 KiB and 1005 allocations each. The longest of the `Join` calls
  that ran all the time took 0.4 to 2.9 ms in a run. `BenchmarkEventDispatch/no-hooks`, against
  `05f3295b` in turns, 10 samples of each side: 7.22 to 7.20 us/op, no significant difference, with
  the same bytes and 101 allocs/op. Apple M1 Max (10 cores), macOS 26.7.3 (Darwin 25.6.0), Go 1.26.0
  darwin/arm64, GOMAXPROCS 10, load average 7.8 before, 4.7 between and 3.2 after the runs.
- `_examples/observability` (roadmap 2.4, stage 2.4O-B): a chat with traces in Jaeger through an
  OpenTelemetry collector, metrics at `/metrics` and trace IDs in the log records, for one or more
  servers in one process. `make examples` lints and tests it. The tests of `contrib/otel` run the
  bridge on a live server. A span of a handshake that is refused without an error, for a wrong `EIO`
  for example, has the status `Error`, and the record of socket data that cannot be encoded has the
  IDs of the handshake of its session.
- `BenchmarkEventDispatchOtel`: one event with an acknowledgement over a websocket connection in
  memory. With the no-op providers of OpenTelemetry the bridge adds 3 allocations and 104 bytes to
  124 allocations and 14810 bytes. The time shows no difference: 13.54 µs ± 2 % without hooks and
  13.39 µs ± 2 % with them (`-cpu 1 -count 10 -benchtime 0.5s`). The calls of the bridge alone take
  0.52 µs. The spans and metrics of the SDK, without an exporter, add 44 allocations and 5.1 KiB.
  Apple M1 Max, macOS 26.7.3 (Darwin 25.6.0), Go 1.26.0 darwin/arm64. The machine was busy: the load
  average was between 84 and 190.
- The hooks of the Socket.IO layer (roadmap 2.4, stage 2.4S). The server calls `Options.Hooks` for
  CONNECTs, events, emits, acknowledgements, broadcasts, overflows and the end of a socket, with
  one End for each Start, under none of its locks and off the goroutine that reads the connection.
  The middleware and handlers get the values of the context that the Start hook returned.
  `ChainHooks` combines hooks, `LoggingHooks` writes the records of `docs/OBSERVABILITY.md`, which
  every server has, and `Namespace.Hooks` returns the hooks of the server with every field set, for
  the adapters of other modules. `Server.Shutdown` waits for the hooks of both layers that report a
  connection, from its handshake to its end, as for handlers. For those of Engine.IO it does so with
  and without `Options.Engine.Hooks`: a handshake is either refused with 503 or awaited with its
  session.
- `engineio.RejectServerClosed`: a handshake that comes after `engineio.Server.Close`, or after
  `Shutdown` or `Close` of a Socket.IO server began, is answered 503 before its `RequestChecker`,
  and has the hooks and the record of a rejected handshake, with the result `closed`.
- `BenchmarkEventDispatch` has the sub-benchmarks `logging-hooks-at-error` and `recording-hooks`.
  Against the server without hooks (`9ab5b8c1`), 20 samples of each side in turns: `no-hooks`
  7570 to 7513 ns/op, 12543 to 12719 B/op and 101 allocs/op on both sides. In a run of 10 samples,
  `no-hooks` has 7488, `logging-hooks-at-error` 7547 and `recording-hooks` 7534 ns/op, with the same
  bytes and allocations. Apple M1 Max (10 cores), macOS 26.7.3 (Darwin 25.6.0), Go 1.26.0
  darwin/arm64, GOMAXPROCS 10, load average 4.2 before and 5.8 between the two runs.
- Payload previews of a Socket.IO server need only `Options.Engine.PayloadPreviewBytes`. The
  credentials of a CONNECT are never shown, and `Options.PreviewExclude` names namespaces whose
  packets have no preview in either direction, attachments included.
- The constants `DisconnectReason...` for the reasons of `Namespace.OnDisconnect`,
  `AdapterResultOK` and `AdapterResultError`, and `ErrUnknownNamespace`, the error of a CONNECT to a
  namespace that the application has not created.
- The module `contrib/admin` (roadmap 5L-B, stages B3 and B4) for the official Socket.IO
  Admin UI. `admin.Instrument` and `Admin.Start` create the admin namespace, which admits a client
  only after the check of `Options.Authenticate`: `admin.BasicAuth` with a bcrypt hash, or a
  function of the application. A login creates a session, kept by a `SessionStore`. A client gets
  the statistics of the server every two seconds: the namespaces, the open connections, and the
  connections, packets and bytes of each second. With `ModeDevelopment` it also gets the sockets of
  the server, with their handshakes, data and rooms, and every event as it happens, up to
  `Options.MaxSockets`, through a bounded queue for each client that delays no socket of the
  application. When a queue overflows, the UI shows its view as stale and gets the state of the
  server again on the same connection after 1 s, or after up to 60 s when that repeats.
  `Options.RedactNames`, `RedactData` and `RedactArguments` hide values. With
  `Options.AllowCommands` it can join, leave and disconnect sockets and send events to them, each
  command within `Options.CommandTimeout`; by default the module is read-only and ignores every
  command. The packets of the admin namespace have no payload previews.
- `MemoryAdapter`, the `AdapterFactory` that a nil `Options.Adapter` selects, for a factory that
  wraps it.
- `Namespace.Logger` (roadmap 2D-R) returns the logger of the server, for the records of an
  adapter or another extension, also in the `AdapterFactory`. It is `Options.Logger`, else
  `Options.Engine.Logger`, else `logger.Log`; the root and its Engine.IO server use the same one.
- The official Socket.IO v5 test suite (32 tests, `socketio/socket.io` at `867e752`) runs against
  `Server` in `make conformance` and in CI (roadmap 2.3, stage S5). So do a `socket.io-client`
  that goes through a `Shutdown` and a restart of the server without code of its own, and a
  comparison of `RemoteSocket.Handshake` with that of `socket.io` 4.8.4 on `engine.io` 6.6.13.
- `BenchmarkPollingDrain` and `BenchmarkEventDispatch/no-hooks`: one event of 64 characters with an
  acknowledgement, from the message to the queued answer, without a transport and without the
  start of the goroutine of the socket. It is the baseline for the hooks of stage 2.4S:
  7509 ns/op (median of 10; 7461 to 7558), 12543 B/op and 101 allocs/op at `9ab5b8c1`. Apple M1
  Max (10 cores), macOS 26.7.3 (Darwin 25.6.0), Go 1.26.0 darwin/arm64, GOMAXPROCS 10, with

  ```sh
  go test -run '^$' -bench '^BenchmarkEventDispatch$' -benchmem -count 10 .
  ```

  The machine was not idle: the load average was 10.6 before and 9.9 after, most of it system
  services (`fseventsd` at 1.7 cores, XProtect). A second run a minute later gave a median of
  7503 ns/op and the same bytes and allocations.
- Commands on a selection of sockets (roadmap stage 5, B2). `Namespace.Commands` returns the
  `SocketCommander` of the adapter, an optional capability that the in-memory adapter has:
  `SocketsJoin`, `SocketsLeave` and `DisconnectSockets`, which ends the sockets or closes their
  connections. `LocalCommander`, which `Namespace.LocalSockets` implements, applies a command to
  one socket for an adapter of another module.
- `BroadcastOperator.SendPacket` broadcasts an event with any number of arguments.
- `Socket.Flush` waits until the messages queued before it are written, so that a sender can stay
  below the limits of the outbound queue.
- The state of a socket (roadmap 2.3, stage S3). `Socket.Handshake` returns a copy of the
  request that opened the connection, which an upgrade does not change, and the `auth` payload;
  `RemoteHeader` and `URL` return its header and URL, `RemoteAddr` and `LocalAddr` the addresses
  of the current transport connection. `SetData` stores a value with the socket and `Data`
  returns it. `Socket.Rooms`, `Socket.LeaveAll` and `Socket.To`, which leaves the sender out;
  `Namespace.RoomLen` and `Namespace.Sockets`, which ask the adapter.
- `LocalSockets.Snapshot`, and with it `FetchSockets` of the in-memory adapter, returns the
  handshake with the names and value forms of Node, without `auth`, `authorization`, `cookie`
  and `proxy-authorization`, and the value of `SetData` as JSON. A value without an encoding
  gives an entry without data and one `socketio: unhandled error` record.
- `Namespace.OnError` (roadmap 2.3, stage S2) gets the failures that no caller gets: the error of
  an event handler, a payload that does not decode, an event without a handler, a result that
  cannot be sent and the error of `OnConnect`. The record of a failure that it gets is DEBUG, any
  other WARN. The record of a payload that does not decode has the position and the Go type and
  no value of the payload.
- `AckError`. A handler that returns one, also wrapped, answers with its code and message in place
  of `internal_error`, and `AckEvent.EmitWithAck` returns the failure of the peer as one.
- `Event.PlainAck` and `AckEvent.PlainAck` return a descriptor whose acknowledgement has the
  results alone, as in v1. A Node client that calls `emitWithAck()` needs it: the promise has the
  first argument only, which is `null` for an error-first success.
- `ConnectError` rejects a client with `data`, which a Node client reads as `err.data`.
- `Socket.Close` ends every namespace of a client connection, writes what is queued and then
  closes the connection, after `Options.Engine.PingTimeout` at the latest (roadmap 2.3, stage
  S4). The client gets a DISCONNECT in each namespace and does not connect again by itself.
  `Server.Count` returns the number of open connections.
- `Server.Shutdown` returns when its context ends also while an `Adapter.Close`, a `SessionClose`
  hook of Engine.IO or a log handler blocks, with every socket ended; a later
  `Shutdown` or `Close` waits for that one and returns its error. The adapters of different
  namespaces are closed at the same time.
- `engineio.Lifecycle.SetCloseReason` records the reason of an end that the owner of the
  connection carries out later. The close reason of a connection that `Socket.Close` or
  `Server.Shutdown` ends no longer depends on whether the client leaves first.
- The module `contrib/otel` (roadmap 2.4, stage 2.4O-A). `otelsocketio.NewHooks` returns the hooks
  of both layers, which report the spans and instruments of `docs/OBSERVABILITY.md` to
  OpenTelemetry, and `otelsocketio.NewSlogHandler` adds `trace_id` and `span_id` to the log
  records.
- Events, acknowledgements, rooms and broadcasts of the server (roadmap 2.3, stage S1b).
  `Event.Handle`, `AckEvent.Handle` and `Namespace.OnRaw` handle the events of the clients:
  those of one socket one after another in the order of arrival, on a goroutine that exists
  only while there is an event. A client that asks for an acknowledgement gets `[null, ...]`
  or an error with the code `internal_error`, `invalid_payload` or `unknown_event`.
  `Event.Emit`, `AckEvent.EmitWithAck` and `Socket.RequestAck` send to one socket, with one
  end for each request: the answer, `Options.AckTimeout`, its `ctx` or the end of the socket.
  A namespace uses an acknowledgement ID once for all its sockets, so an answer that a client
  sends after it has connected again completes no other request.
- `Socket.Join`, `Socket.Leave` and `Event.EmitTo`. A broadcast is encoded once and its
  recipients share the bytes. `Namespace.LocalSockets` reaches the sockets that every
  middleware has accepted. A room joined in a middleware takes effect when all have passed,
  and what a broadcast sends before the CONNECT ack waits behind it.
- `Options.HandlerQueueEvents` (1024) and `HandlerQueueBytes` (8 MiB) bound the events of a
  socket that wait for its handler. One more closes the connection with `handler queue full`;
  so does the 65th socket of a connection that has ended and whose handler still runs.
- `Namespace.Use` and `Auth` authenticate a client, `Namespace.OnConnect` accepts or rejects
  it before it gets its CONNECT ack, and `Namespace.OnDisconnect` runs once for each socket
  whose `OnConnect` returned nil (roadmap 2.3, stage SC). An error rejects the client with a
  CONNECT_ERROR whose message is the text of the error, cut to 1 KiB. What is sent before the
  CONNECT ack waits behind it. An adapter factory may register them on the namespace it
  receives.
- `Options.MaxConcurrentConnects` (4) bounds the CONNECTs of a client connection whose
  callbacks run; 64 more wait, and one more is refused. `Options.ConnectTimeout` (10 s)
  bounds the callbacks of a CONNECT, which is then rejected, and its wait before them, after
  which the connection closes with `handler queue full`. A CONNECT for a namespace whose
  CONNECT is not answered yet replaces it, and a DISCONNECT ends it.
- `Server.Shutdown` waits for the running middleware and callbacks until its deadline.
- The server accepts clients (roadmap 2.3, stage S1a). `Server.ServeHTTP` is the Engine.IO
  endpoint. A CONNECT to a namespace that `Server.Namespace` has created is answered with a
  new socket ID, one to any other name with a CONNECT_ERROR `Invalid namespace` and a WARN
  record.
- `Socket.Context`, with the values of the context of the handshake request and cancelled
  when the socket ends; `Socket.Connected`; `Socket.Disconnect`, which sends a DISCONNECT
  behind the packets already sent, also past a full queue, and leaves the session open;
  `Socket.SendPacket` for events without an acknowledgement.
- `Options.OutboundQueueGroups` bounds the messages of a session that wait to be written, and
  `OutboundQueueBytes` the bytes of these and of those being written; a packet over them returns
  `ErrWriteBufferFull` and closes the session.
  A polling response holds whole messages up to 1 MiB less 1 KiB. A message with an envelope
  or attachment over `Engine.MaxPayload` returns `ErrMessageTooLarge` over every transport
  and leaves the session open. An inbound packet over
  `MaxEventBytes` or `MaxAttachments`, an attachment that is late by `AttachmentTimeout`, a
  malformed packet and one that the state of its namespace does not admit close the session
  with `parse error`. `Engine.MaxPayload` applies first: a message over it ends the session
  with the reason of the transport (`docs/V2_PROTOCOL.md`).
- `Server.Shutdown` sends what is queued until its deadline, closes the sessions without a
  DISCONNECT and answers new handshakes with 503; `Server.Close` discards the queues.
- The Engine.IO hooks (roadmap 2.4E). `engineio.Server` calls every field of
  `Options.Hooks`: one start and one terminal call for each handshake, session and upgrade, and
  a call for each rejected request, packet, `PING` and `PONG`. `ChainHooks` and `LoggingHooks`
  have their behaviour, and the server installs `LoggingHooks` for its logger, which adds the
  records `engineio: upgrade start` and `upgrade end` (DEBUG), and `handshake start`,
  `handshake end`, `packet`, `ping` and `pong` (TRACE). `Options.PayloadRedactor` with the types
  `PayloadRedactor`, `PacketPayload` and `Direction` fills `PacketInfo.Preview`. New constants
  name the upgrade results (`UpgradeResult`) and the reasons of a rejected request (`Reject...`).
  `docs/OBSERVABILITY.md` states the contract.
- `NewServer`, `Server.Namespace`, `Server.Shutdown` and `Server.Close` have a body for
  namespaces and their adapters (roadmap 2.3, stage S0N). `Server.Namespace` creates a
  namespace once with the `Options.Adapter` factory, waits for a creation in progress until
  its `ctx` ends, and returns an error matching `ErrNamespaceClosed` once the server has
  begun to end. The server owns the adapters: each one that a factory returned with a nil
  error is closed exactly once, also when the factory returns after `Shutdown` or `Close`
  began; one returned together with an error stays with the factory. A nil
  `Options.Adapter` selects the in-memory adapter. `Namespace.LocalSockets` is not nil for a
  namespace of a server.
- The godoc of `Adapter` and `LocalSockets` states the lock rule for adapters: `AddAll`,
  `Del`, `DelAll` and `SocketRooms` neither block nor call `LocalSockets`, and an adapter
  holds no lock that they need while it calls `LocalSockets`. Methods called after `Close`
  return and do not panic. The godoc of `AdapterFactory` states what a factory may return,
  that it runs concurrently, and which calls it must not make.
- `engineio.Lifecycle` (stage 2.3), an optional interface that the connections of
  `engineio.Server` implement. `LifetimeContext` has the values of the context of the request
  that opened the session, without its deadline and cancellation, and is never cancelled;
  `CloseReason` is the first cause of the end of the session; `CloseWithReason` closes the
  session for a reason of the caller; `HandshakeRequest` is a copy of the opening request,
  which an upgrade does not change, of the new type `engineio.HandshakeRequest` (URL, header,
  Host, remote address, TLS state).
- `client.Dialer.Logger` (roadmap 2D): the logger of the dials and of the clients they return.
  Nil means `logger.Log`, as before.
- `RedactHandshake` has its body (roadmap 2.2): it drops the top-level `auth` member and the
  `authorization`, `cookie` and `proxy-authorization` members of `headers` (names compared
  without case) and keeps every other member byte for byte; nil yields nil and a value that
  is not one JSON object an error. Before, it returned `ErrNotImplemented`.
- `engineio.Options.UpgradeTimeout` (roadmap 2.1): the probe and `UPGRADE` of a websocket
  upgrade must arrive within it of the accept of the websocket connection. Zero means 10 s,
  the `upgradeTimeout` of the Node server; `Normalize` rejects a negative value and
  `NewServer` treats it as zero.
- `engineio.Options.MaxPayload` (roadmap 2.1): when positive, it replaces the `MaxPayload` of
  the server's polling and websocket transports (a POST body in wire bytes, one websocket
  message in data bytes) and is advertised in `OPEN`. Zero keeps the transport values, 1 MiB
  by default; `Normalize` rejects a negative value and `NewServer` treats it as zero.
- `client.Dialer.HandshakeTimeout` (roadmap 2.1): bounds each transport tried, from the dial
  to the `OPEN` packet. When it expires, the attempt fails with an error that wraps
  `os.ErrDeadlineExceeded`; a shorter bound of the transport fails it with the transport's
  own error. Zero means 10 s; a negative value means no bound.
- `WriteTimeout` (roadmap 2.1) on `websocket.Transport`, `polling.Transport` and
  `engineio.Options`. It bounds each network write: a websocket message on both sides and
  the pong or close frame that answers the peer's, the 101 response, and a server polling
  response body; an earlier deadline set through `SetWriteDeadline` also applies. Zero means 10 s; a negative transport
  value means no bound; a positive `Options` value replaces the transport values on the
  server, and `Normalize` rejects a negative one.
- `DisableCORS` (roadmap 2.1) on `polling.Transport` and `engineio.Options`. With it, no
  polling response carries an `Access-Control-*` header, the preflight included; the
  websocket origin check is unchanged.
- In-memory adapter (roadmap 2.2), unexported, built from a `LocalSockets` value, with the
  default `AdapterFactory` over `Namespace.LocalSockets()`: room union with deduplication,
  `Except` rooms, empty selection of every socket, `LocalRecipients` counting successful
  `Deliver` calls, a partial result with an error that groups the failed deliveries by cause
  (count and sample socket IDs per cause; causes past the first 8 other than the two
  sentinels share one counted group, so the error is bounded however many fail) and matches
  with `errors.Is` `ErrSocketClosed`, `ErrWriteBufferFull`, a done context, the first 8 other
  causes and the first cause of the shared group, no publication, no lock held across
  `Deliver`, owned result slices.
  `Sockets` and `FetchSockets` list present sockets only and return at once with a nil
  error; `ServerSideEmit` and `Close` do nothing and return nil. The conformance tests
  replay the 22 Node cases of `testdata/rooms` (from `socket.io-adapter` 2.5.5, formerly
  `_experiments/adapter-rooms`).
- `adapter/codec`: encoder and decoder for the messages of the non-sharded Node Redis adapter
  (`@socket.io/redis-adapter@8.3.0`): the MessagePack broadcast `[uid, packet, opts]`, the JSON
  requests (all-rooms, join, leave, disconnect, fetch-sockets, server-side emit) and the
  responses that list rooms, socket ids or socket snapshots, over wire types local to the
  package. Decoders are bounded (message size, nesting depth, binary values) and have fuzz
  targets; the 22 publications captured from Node and the pinned Node oracle are in
  `adapter/codec/testdata`, and the supported ones re-encode to Node's exact bytes. It adds
  `github.com/vmihailenco/msgpack/v5` to `v2/go.mod`. Nothing uses the package yet: its
  consumers are the broker adapters of stage 4b (the in-memory adapter exchanges no
  messages), so the library behaviour is unchanged.
- v2 API skeleton in the root package (roadmap 2.0): `Event[T]`, `AckEvent[T, R]`,
  `Args2`, `Binary`, `Endpoint`, `ClientRegistration`, raw handlers, `Server`,
  `Namespace`, `Socket`, `Options`, the `Adapter` contract with `AdapterFactory`
  (which takes `ctx`), the creating call `Server.Namespace(ctx, name)`, both hook
  structs and the runtime error sentinels. Declarations only: every operation that needs
  the runtime returns `ErrNotImplemented`, and `NewServer` creates no namespace.
  `engineio` gains `Hooks` and the `Hooks` and `PayloadPreviewBytes` options (with
  `Options.Normalize`); `parser` gains the `Packet`,
  `Arguments`, `BinaryValue` and `ArgumentCodec` value types. All additive.
- Compile fixtures in `go test`: a positive program and 20 negative programs that must
  fail to compile with recorded diagnostics (`internal/fixtures`, `testdata/negative`),
  and `make graph` / `TestPackageGraph` and `TestForbiddenEdge` for the package graph. The method-signature
  inventory is `docs/API.md`.
- G2 review of the skeleton (roadmap 2.0): `docs/API.md` records the frozen contract and what
  is explicitly not frozen; `ChainHooks` and `LoggingHooks` in `socketio` and `engineio`
  (the skeleton returns nil), `Server.ServeHTTP`; `make freeze` and
  `make g2` run the gate checks. The `engineio` payload redactor type and
  `Options.PayloadRedactor` are not part of the skeleton: stage 2.4E defines the boundary.
  `LocalSockets` and `Namespace.LocalSockets` declare how an adapter delivers to local sockets.
- `parser`: the Socket.IO protocol 5 wire codec (roadmap 2.3P), built on the frozen
  `Packet`, `Arguments`, `BinaryValue` and `ArgumentCodec` types. `Encode` and `Decode` convert a
  `Packet` to and from a complete message (text envelope plus ordered binary frames);
  `Assembler` accepts the frames of a connection one at a time and exposes the attachment
  deadline. Both are bounded by `Limits` (`MaxEventBytes` 1 MiB, `MaxAttachments` 64,
  `MaxDepth` 64, `AttachmentTimeout` 10 s; zero selects the default, a negative value is
  `ErrLimit`), validate namespaces, acknowledgement IDs up to 2^53-1, JSON payload shapes,
  reserved event names and binary placeholders, copy every buffer they keep and never
  modify their input. `EventPacket`, `AckPacket`, `EventArguments`, `AckArguments`,
  `Arguments.Validate`, `Concat` and `Arguments.Slice` build and split packets and join the
  arguments of a multi-argument codec; `JSON[T]` is an `ArgumentCodec` that sends a `T` as one
  argument and turns a `BinaryValue` nested in a struct, slice, map, pointer or interface
  into an attachment. Error sentinels: `ErrInvalid`, `ErrLimit`, `ErrTooLarge`,
  `ErrAttachments`, `ErrTooManyAttachments`, `ErrDepth`, `ErrArity`, `ErrUnsupported`,
  `ErrUnexpectedFrame`, `ErrAttachmentTimeout`. The codec comes from the
  `_experiments/sio5-codec` module, which this change deletes together with its tests,
  fuzz targets and Node oracle (now `parser/testdata/oracle`, pinned to
  `socket.io-parser` 4.2.7). The sessions of `Server` use it.
- `make conformance` also runs `socket.io-client` 4.8.4 against `Server` (roadmap 2.3, stage
  SN), over polling, over websocket and with the upgrade: how a client connects, authenticates,
  is rejected and leaves, and when it connects again.
- The official Engine.IO v4 test suite (25 tests, `socketio/socket.io` at `867e752`) runs
  against `engineio.Server` in CI (roadmap 2.1): `make conformance-deps conformance`.
- `engineio.BatchWriter` (roadmap 2.1), an optional interface of `engineio.Conn` that the
  server's connections implement: `WriteBatch` waits for a poll and sends all the messages the
  caller has ready then in the one response, where `NextWriter` sends one message per poll. It
  reports how many messages were written, moves the others to the new transport on an upgrade
  and returns `errors.ErrUnsupported` on websocket. `session.Session` and `payload.Payload`
  have the method; on a payload with a write limit a batch can take several bodies.
- `payload.Payload.FlushOutContext`, a `FlushOut` that fails the payload when its context is
  cancelled and ends with a `NOOP` when the deadline of its context passes; `Payload.Fail`,
  `Payload.SetUpgrading`, `Payload.Closed` and `ErrOverlap`.
- `engineio.BenchmarkIdleConnections` (`engineio/idle_bench_test.go`): opens N idle
  websocket sessions against an `engineio.Server` running in a subprocess and reports the
  server's RSS and goroutines. N is 200 by default and `IDLE_CONNS=10000` selects the
  roadmap figure. It uses only `engineio.Server`, `client.Dialer` and `websocket.Default`,
  so the same file measures the `gobwas/ws` transport; it skips outside linux and darwin.
  Test code only, no change to the library.

  Baseline for roadmap 2.1, BEFORE the `gobwas/ws` swap (Engine.IO v3 server on
  `gorilla/websocket` v1.5.3, the library code of `cb0dd90`; the benchmark commits
  add test files only, so the measured library code is identical). Apple M1 Max (10 cores, 32 GiB),
  macOS 26.2 (Darwin 25.2.0), Go 1.25.5 darwin/arm64, server and clients on loopback on the
  same machine. Three separate runs of

  ```sh
  IDLE_CONNS=10000 go test -count=1 -run '^$' -bench BenchmarkIdleConnections -benchtime=1x ./engineio/
  ```

  gave, per run, server RSS after 10000 sessions of 284.1, 285.2 and 286.2 MiB
  (`rss-total-MiB`; 13.1-13.3 MiB before the first session, so 28449, 28554 and
  28656 B per session), 20006 server goroutines (6 before, 2.00 per session) and a
  connect phase of 480, 531 and 539 ms (48.0, 53.1 and 53.9 us per session with 32
  parallel dialers). The default, `go test -run '^$' -bench BenchmarkIdleConnections
  -benchmem -count=5 ./engineio/` (N=200; its numbers are in the `--- BENCH` log line, because
  the benchmark workflow's report tool accepts only the standard metric units), gave 20.8-21.3 MiB RSS (40305-42844 B per
  session, higher per session than at 10000 because one-time warm-up of a cold server is
  counted), 406 server goroutines (2.00 per
  session) and 1.24-1.28 s per run, which includes a one-second idle hold. These are one
  machine and one set of runs, advisory, not a performance claim; a run is shorter than the
  default 20 s ping interval, so heartbeat cost is not measured, and the Linux path was run
  only on the CI runner, its figures are not recorded here; the AFTER numbers follow
  below. RSS is read with `ps -o rss=` after the
  server ran `debug.FreeOSMemory`. A goroutine dump of the server at 50 sessions shows the
  two goroutines per session: the `net/http` handler goroutine of the upgrade request,
  blocked in the websocket transport's `ServeHTTP`, and the benchmark's own read loop
  (one `NextReader` per accepted session, as `socketio.Server` starts per connection).

  AFTER the swap (`gobwas/ws` v1.4.0 transport, still the Engine.IO v3 handshake and
  heartbeat), the library code of `fc9220f`, same machine, OS and Go (1.25.5), same command.
  Four runs gave server RSS after 10000 sessions of 117.5, 115.5, 117.6 and 102.5 MiB (13.1-13.4
  MiB before the first session; 10948, 10735, 10959 and 9391 B per session) and 10006 server
  goroutines (6 before, 1.00 per session). The default (N=200) with `-benchmem -count=5` gave
  18.9-19.5 MiB RSS (31048-33833 B per session), 206 goroutines (1.00 per session) and
  1.48-1.97 s per run. The machine was not quiet: the load average was 21-39 (another
  application used about 3.6 cores), so the connect phase (5.1-17.8 s here, against 0.5 s in
  the BEFORE runs) is not comparable. To compare under that load, `ed94997` (gorilla,
  the BEFORE library code) was run right before and after on the same machine: 270.8 and 234.6
  MiB, 20006 goroutines, connect phase 15.8 and 7.0 s. Where the saving comes from: with the
  websocket connection's `ServeHTTP` blocked until close, as it was, the same transport gave
  277.5 and 280.8 MiB with 20006 goroutines, no change from the BEFORE figures. The 2.4 to
  2.7 times lower RSS and the halved goroutine count come from `ServeHTTP` returning at once
  after the hijack: the request goroutine and the `net/http` connection state it kept are
  released, and the transport keeps no read buffer of its own (`ReadBufferSize` unset reads
  the socket directly). One machine, advisory, not a performance claim; the benchmark does not
  measure throughput, and a run is shorter than the ping interval.

  FINAL figures of roadmap 2.1, with the Engine.IO v4 handshake, the server heartbeat and
  `WriteTimeout`: the library code of `463ca46` (`gobwas/ws` v1.5.0; the later changes of this
  stage touch only polling and the upgrade, which the benchmark does not use), same machine
  and command, macOS 26.7.3 (Darwin 25.6.0), Go 1.26.0, load average 2.0-3.7. Three runs gave
  server RSS after 10000 sessions of 115.7, 116.1 and 118.4 MiB (13.5-13.7 MiB before the
  first session; 10709, 10740 and 10984 B per session), 10006 server goroutines (6 before,
  1.00 per session) and a connect phase of 441, 464 and 457 ms (44.1, 46.4 and 45.7 us per
  session). The default (N=200) with `-benchmem -count=5` gave 19.6-20.1 MiB RSS (30228-34652
  B per session), 206 goroutines (1.00 per session) and 1.25-1.28 s per run. Against the
  BEFORE runs, which used an older Go and macOS, that is 2.4 to 2.5 times less RSS and half
  the goroutines. The AFTER runs also used the older Go and macOS, under a higher load, so a
  difference of a few MiB between AFTER and FINAL is not attributable to v4. The limits named
  above hold here too: one machine, advisory, no throughput and no heartbeat cost.

### Changed

- A polling POST whose body is not complete within 30 s is refused with HTTP 408, and its session ends:
  `polling.Transport.RequestBodyTimeout` under *Added* is on by default.
- The read of a polling POST body follows the read deadline of the session when that moves, and the first
  deadline of a session counts from `OPEN`. Before, a body in progress kept the deadline that the session had
  when the POST began, and the first one counted from the creation of the session, so a slow
  `ConnInitor` cut an upload that the client could still complete. When the ping timeout has ended the
  session, the handler of an unfinished body returns at the read deadline of the session, `pingInterval`
  later, unless `RequestBodyTimeout` comes first; for a body that began before the `PING` it returned at
  the ping timeout before.
- `engineio/transport/websocket` uses `github.com/gobwas/ws` v1.6.1 (was v1.5.0). The close statuses 1012,
  1013 and 1014 of a peer are valid: the answer has the same status, and the session ends with `transport
  close`. A status above 4999 is a violation: the answer has status 1002, and the session ends with
  `transport error`. Before, it was the other way round for both. The server refuses a
  `Sec-WebSocket-Key` that is not 16 bytes in base64 with HTTP 400, as the Node server does; before, it
  took any 24 characters. `Dial` fails when the HTTP version or the status in the answer of the server is
  malformed, such as `HTTP/1.01` or `0101`.
- A polling POST may have any `Content-Type`, or none, except `application/octet-stream`, as on the
  Node server. Before, it needed `text/plain` with the charset UTF-8, so that `python-socketio`, which
  sends no charset, could not connect over polling.
- `engineio/transport/websocket`: `Close` ends an open connection with a close frame without a
  status and a FIN, as the Node server does, and closes the socket when the peer has closed its
  end, at most two seconds later. Before, it closed the socket at once.
- A `PONG` counts only as the answer to a `PING` that was written (roadmap 2.4E). A polling
  client that sends `PONG`s and never polls loses its session with `ping timeout`; before, it
  kept the session and each `pingInterval` added a goroutine that waited to send a `PING`.
- `engineio.Server.Accept` returns a session only when its `ConnInitor` has returned. Before, it could
  return a websocket session earlier, and `Conn.Context` raced with the `SetContext` of the `ConnInitor`.
- A polling handshake that ends without `OPEN`, because the deadline of its request has passed or its
  session was closed, is answered with HTTP 400 and code 3, and has one `RequestRejected`, with the
  reason `init`. Before, the answer after the deadline was a `NOOP` with status 200, so that the
  client waited for its own timeout, and a session closed by `ConnInitor` had a second
  `RequestRejected`, with `unknown sid`.
- A polling handshake whose request ends before the `OPEN` packet is in its answer fails, and a
  session whose `ConnInitor` panics is closed, also on websocket; both leave the server. Before, such
  a polling session waited for ever for a poll that could not come.
- Every `engineio: request rejected` record of a request with a `sid` has it. A refused polling
  POST has such a record, at DEBUG, with the reason `content type`, `too large` or `post`, and a poll
  after the one with the reason `flush` has `flush again`.
- The records of an `engineio.Server` have the context of the request, session or upgrade, with
  the values that the hooks added, so that a log handler finds the trace; before, they had
  `context.Background()`.
- A session whose `OPEN` packet is larger than `MaxPayload` on websocket ends with `transport
  error`; before, with `forced close`.
- A client leaves all detail about a redirect to a URL that does not parse out of its records,
  redacts errors inside groups and `slog.LogValuer` values, searches at most 8 KiB of an error text
  for credentials, and logs no failure to read a response that it has cancelled itself.
- The polling connections of an `engineio.Server` log to `Options.Logger` (roadmap 2D). Before,
  their records went to `logger.Log`, that is to `slog.Default()`, whatever logger the server
  had. The options and the transports of the caller are not changed. `packet.Encoder` logs
  nothing any more: its error joins the failure to close the frame.
- A log handler of the `engineio` packages runs without a lock, so it can close the server,
  session or client whose record it handles, and write to a session; before, that deadlocked. The
  `engineio: session close` record is written after the connection is closed and
  `Server.Close` has removed the session, and a concurrent `Close`, or a `NextReader` that
  fails because of the close, can return before it. A record whose level is off costs no
  allocation.
- The loggers of package `logger` cut the string and error values of a record at 1024 bytes,
  as in v1. The package documentation has the rule and says what text of a peer a record can
  hold.
- The records of `client.Dialer` and of its clients leave out the user information, the query
  and the fragment of a URL, and `engineio: parse url failed` has no detail; the errors
  returned to the caller are unchanged.
- The default of `Options.OutboundQueueGroups` is 1024 (was 64): everything emitted within
  one poll round trip has to fit into the queue.
- A server without `engineio.Options.Transports` reads each websocket connection through a
  buffer of 4 KiB (stage 2.3); before, it read unbuffered, which `websocket.Default` and a
  zero `ReadBufferSize` of a transport in `Transports` still do. `BenchmarkWebsocketRead`
  (`engineio/read_bench_test.go`; Go 1.26.0, darwin/arm64, Apple M1 Max, medians of 10 runs):
  a message of 32 bytes over loopback TCP is written and read in 9.2 us instead of 10.7 us,
  with 632 B and 5 allocations in both cases, and an idle session holds 9.2 KB of heap instead
  of 5.0 KB, both ends of its connection included.
- A websocket client that sends a close frame, or whose connection is found closed or lost by
  a read, ends the session with reason `transport close`, as on the Node server (stage 2.3);
  before, with `transport error`. The close record then has no `err`. A failed or expired
  write that comes first and a violation by the peer still give `transport error`;
  [V2_PROTOCOL.md](../docs/V2_PROTOCOL.md) has the rule.
- The module requires Go 1.26 (was 1.22), because `github.com/gobwas/ws` v1.5.0 declares it.
  That release fixes GO-2026-6940 (GHSA-4xr6-hc3h-f6jq): the `wsutil` readers allocated a
  buffer of the payload length that a peer declared in the frame header before reading the
  payload, so an unauthenticated peer could exhaust memory.

- The module path is `github.com/sshaplygin/go-socket.io/v2`, and the module lives in `v2/`
  of the repository (repository restructure, step B). Imports of the v2 packages change from
  `github.com/sshaplygin/go-socket.io/<pkg>` to `github.com/sshaplygin/go-socket.io/v2/<pkg>`.
  The repository root is the v1 module again: `go get github.com/sshaplygin/go-socket.io@master`
  now resolves to v1, and the v2 module is
  `go get github.com/sshaplygin/go-socket.io/v2@master`.
- The WebSocket transport is rewritten on `github.com/gobwas/ws` v1.4.0 (stage 2.1);
  `gorilla/websocket` leaves `go.mod`. The server upgrades with `ws.UpgradeHTTP` (HTTP/1.1
  hijack only); the client dials with `ws.Dialer`. Each Engine.IO packet is one WebSocket
  message, coded by the prepared v4 codec, now in package `websocket` (`Encode`, `Decode`,
  `Packet`, `ErrTooLarge`, `ErrInvalidPacket`, `ErrInvalidLimit`): a binary message is the raw
  data of a MESSAGE packet, without the type byte of v3, and `b` + base64 text is read as binary.
  A v3 peer that sends binary over websocket no longer interoperates. A message is limited to `websocket.Transport.MaxPayload`
  (new field, default 1 MiB as for polling), fragments together; the transport answered any
  size before. A peer that violates the protocol is sent a close frame with status 1002, 1007
  (invalid UTF-8) or 1009 (too large), then a TCP half-close and up to one second of draining
  before the socket is closed, so the frame is not lost to a reset; a `Close` by the consumer during that window fails further reads and writes at once and leaves the socket close to the drain. A response writer that is not an
  `http.Hijacker` is answered with HTTP 501 and the log line `engineio: request rejected`
  with `reason="no hijacker"`; a rejected handshake is reported as `websocket.HandshakeError`
  (it replaces the gorilla `HandshakeError` check of `engineio.Server`). `websocket.DialError`
  gains `Unwrap`. The connection's `ServeHTTP` returns at once instead of blocking until close.
  Unchanged: `CheckOrigin` (nil means same origin), `ReadBufferSize` and `WriteBufferSize`,
  `HandshakeTimeout`, `TLSClientConfig`, `Subprotocols`, `NetDial` and `Proxy`. `Proxy` supports
  `http` proxies through CONNECT; any other scheme fails the dial (gorilla also
  accepted SOCKS5 proxies). `ReadBufferSize` zero now reads the socket unbuffered, where gorilla
  allocated 4 KiB per connection. `permessage-deflate` is not supported (the gorilla
  transport never enabled it either). `x/sys` v0.6.0 enters the module graph through `gobwas/ws`.
  The standalone `_experiments/eio4-websocket` (the framing prototype, its Go tests and its Node
  `ws@8.18.3` peer, now `engineio/transport/websocket/testdata/reference` with `TestNodeOracle`)
  and `_experiments/ws-bench` are deleted, with their Unreleased entries.
- CI: the `lint` job runs `make graph`.
- CI: `make experiments` vets, format-checks, lints and race-tests every standalone
  `_experiments/*/go.mod` module in a new `experiments` job; `make vuln` and Dependabot
  (`gomod`, weekly) cover those modules too.
- CI: `make experiments` first checks that `_experiments` stays standalone (no import
  of the v2 module, no `go.work`, every Go file under a `go.mod` of its own).
- `engineio/payload` and the polling transport use the Engine.IO v4 polling payload
  (stage 2.1): records separated by `0x1e`, binary packets as `b` + base64, always
  `text/plain; charset=UTF-8`. The prepared codec moved from `engineio/payload/internal/eio4`
  into package `payload` (`Encode`, `Decode`, `DecodeReader`, `EncodeBatch`, `Packet`,
  `ErrTooLarge`, `ErrInvalidPayload`, `ErrInvalidLimit`) with its fixtures, fuzz tests and
  pinned Node oracles. A POST body is read up to `polling.Transport.MaxPayload` (default
  1 MiB) before decoding: 413 when larger, 400 when malformed. A poll response and a client
  POST carry every packet that the session writers hand over at once, a POST up to the
  server's `maxPayload`, or to the client's `MaxPayload` (default 1 MiB) until it is advertised. A client response larger than its `MaxPayload` ends the session with `payload.ErrTooLarge`.
  `transport.ConnParameters` gains `MaxPayload` (JSON `maxPayload`, omitted when zero).
  A v3 peer no longer interoperates over polling.
- `payload.New` takes the read and write limits instead of a binary flag, and `FeedIn`
  no longer takes one.
- `engineio.Server` requires Engine.IO protocol v4 (stage 2.1): a request whose `EIO` query
  parameter is missing or not `4` is HTTP 400 with
  `{"code":5,"message":"Unsupported protocol version"}`, checked before the transport, and the
  `engineio/client` dialer sends `EIO=4` (it sent `EIO=3`). Rejections carry the JSON error body
  `{"code":N,"message":"..."}` of the Engine.IO v4 specification instead of plain text: unknown
  transport 0, unknown `sid` 1, a handshake that is neither GET nor an OPTIONS preflight 2 (such
  a request reached the transport before), a transport change the session cannot make, a failed
  session start or an invalid polling method 3, and a `RequestChecker` error 4 with HTTP 403
  instead of 502 with the error text. A failed transport accept (502) and a writer without
  `http.Hijacker` (501) stay plain text. New `engineio: request rejected` records:
  `reason="bad eio"` and `"bad handshake method"` from the server; `"flush"` for an
  overlapping poll (WARN) and for one whose write deadline has passed (WARN, or DEBUG once the
  connection was closed or an earlier poll reported that deadline) and `"bad method"` from the
  polling transport. An OPTIONS request without `sid` is answered as a CORS
  preflight and opens no session; before, it created a session and called `ConnInitor`.
- `engineio` runs the Engine.IO v4 heartbeat and upgrade (stage 2.1), as the Node server and
  client do. The server sends `PING` `pingInterval` after the handshake and after each `PONG` that
  answers one, and closes a session with reason `ping timeout` when no `PONG` follows within
  `pingTimeout`; the first other packet that it takes in that time starts `pingTimeout` again, once for
  each `PING`, and so does the switch of an upgrade. It no longer answers a client `PING`, which now
  closes the session with reason `transport error` (`invalid heartbeat direction`). The transport read deadline is
  `pingInterval + pingTimeout` from the last `PING`, the last `PONG` or the last new start of
  `pingTimeout` (the read and write deadlines
  were `pingTimeout` from the last client `PING`); writes are bounded by `WriteTimeout`,
  below. The `engineio/client` dialer answers each server `PING` with `PONG` from
  `NextReader`, sends none, and closes when no `PING` arrives within
  `pingInterval + pingTimeout`; `NextReader` then fails with `ping timeout: ...`. Its ping
  goroutine and the `engineio: ping failed` record are removed. The `OPEN` packet carries
  `maxPayload`: the polling POST limit (`polling.Transport.MaxPayload`, default 1 MiB), or the
  websocket message limit on a server without polling. During an upgrade the server answers the
  polls with `NOOP` (at most one per 100 ms) from the probe until `UPGRADE`, a failed upgrade or
  the close, and pauses polling on `UPGRADE` (`5`) instead of after the probe: until `UPGRADE` the session still runs on polling, and a failed upgrade
  no longer pauses and resumes it. An Engine.IO v3 client, which sends the pings, no longer
  keeps a session open.
- `engineio.Server` upgrades a session at most once (roadmap 2.1): it reserves the upgrade
  before the websocket transport hijacks the request. A websocket request with the `sid` of a
  session that is upgrading is answered before the hijack with HTTP 400,
  `{"code":3,"message":"Bad request"}` and one `engineio: request rejected` record with
  `reason="bad upgrade"`. Before, it got a second 101 and its probe was answered; its
  `UPGRADE` switched the session again and left the connection switched out first open.
- A websocket request with the `sid` of a session that was upgraded or opened on websocket
  gets the same code-3 answer and record; before, it got an empty HTTP 200.
- A request with the `sid` of a session that is closed but still registered, when the session
  would not serve it (a websocket request, or a request on another transport than the
  session's), is answered with HTTP 400, `{"code":1,"message":"Session ID unknown"}` and one
  `engineio: request rejected` record with `reason="unknown sid"` (DEBUG), as the Node server,
  which deletes a closed client, answers. Before, a websocket request got 101 and the
  connection was closed, and a polling request for a session closed on websocket got code 3
  with `reason="bad upgrade"`.
- The end of a polling session follows the Node server (roadmap 2.1). A poll that waits when
  the session ends is answered with HTTP 200 and `NOOP` when the client sent `CLOSE`, or
  `CLOSE` otherwise; before, with HTTP 500, which a client reports as a transport error. A
  later poll or POST gets HTTP 400 with code 1 and one `reason="unknown sid"` record (DEBUG);
  before, a poll got HTTP 500 and a POST a plain-text 400. The writers that the ended poll had
  accepted fail with the error that ended the connection, not with `writer detached`.
- An overlapping poll is answered with HTTP 400 and code 3 and closes the session with reason
  `transport error`; before, it got HTTP 500 and the session continued.
- The probe and `UPGRADE` of an upgrade must arrive within `Options.UpgradeTimeout`, 10 s by
  default, of the accept of the websocket connection; the window was `pingTimeout`, 60 s by
  default. On expiry the websocket connection is closed and the session stays on polling.
- The Go client's handshake is bounded by `Dialer.HandshakeTimeout`, 10 s by default. Before,
  the websocket dial and upgrade were bounded only by `websocket.Transport.HandshakeTimeout`
  (none by default), the websocket `OPEN` read had no bound, and the polling open request
  was bounded only by its `http.Client`. A `*websocket.Transport` is dialed through a copy
  whose `HandshakeTimeout` is the shorter bound. The wait for `OPEN` is bounded through the
  connection's `SetReadDeadline`, so an attempt now fails when a transport's connection cannot
  set a read deadline; a negative `HandshakeTimeout` sets none.
- `engineio.NewServer` keeps private copies of its `*polling.Transport` and
  `*websocket.Transport` values, with `polling.Default.CheckOrigin` resolved into the polling
  copy. Before, changes to those structs, or to the shared `polling.Default` and
  `websocket.Default`, after `NewServer` changed the running server.
- `client.Dialer.Dial` closes the connection of its last attempt when that attempt fails; it
  was left open.
- `client.Dialer.Dial` gives each transport attempt its own copy of the URL, so a transport
  tried after a failed websocket attempt is dialed with the caller's scheme. Before, the
  websocket attempt left its `ws` scheme in the shared URL and the next attempt failed with
  `unsupported protocol scheme "ws"`.
- Server writes are bounded by `WriteTimeout`, 10 s by default: a websocket message, the pong
  or close frame that answers the peer's, the 101 response and a polling response body.
  Before, a peer that stopped reading held a write until the heartbeat deadline (`pingInterval
  + pingTimeout`, 80 s by default), and a polling response body had no deadline. An expired
  write of a websocket message or frame, or of a poll response, closes the session with reason
  `transport error`, except that of the answer to a close frame, whose reason is
  `transport close`; an expired write of the `ok` that answers a POST is only logged, and the
  session continues. A failed write of a poll response that holds only `NOOP` does not end the
  session either. A shorter `http.Server.WriteTimeout` still bounds polling responses: the
  transport never extends the deadline net/http sets.
- A polling response body is sent with its `Content-Length` and flushed by the handler, so
  that its whole write falls inside the bound; before, a body over 2 KiB was sent with
  chunked transfer encoding over HTTP/1.1.
- A poll overlaps another one only while that one waits for packets. The next GET is admitted
  from the moment the body of the previous one is handed to the response; before, it was
  refused until the write call of the previous body had returned.
- The Go websocket client bounds each message write, and each pong or close frame it
  answers with, by `websocket.Transport.WriteTimeout`, 10 s by default; before, its writes
  had no deadline.
- A deadline set through `SetWriteDeadline` on a polling server connection also bounds the
  write of a response body, where the earlier of it and `WriteTimeout` applies; before, it
  bounded only the wait of `NextWriter` for a poll. When it passes after a waiting poll
  accepted a writer and before the body is written, the `Close` of that writer fails, its
  packet is not sent and the session ends; before, `Close` could block until the session
  closed. The error of an expired polling deadline matches `os.ErrDeadlineExceeded`.
- The session's heartbeat deadline bounds reads only. A write that fails after it is a
  `transport error`; before, any failure after that deadline was a `ping timeout`.
- A poll response whose write fails ends the session: the writers waiting for the next
  poll and the reader return the error. Before, the payload stayed open with the error
  stored, and a reader or writer woken on it retried it forever when it was a timeout, which
  a `net.Error` reports as temporary.

### Removed

- `parser`: the Socket.IO v4 packet codec of the v1 runtime (`Header`, `Payload`, `Encoder`,
  `Decoder`, `FrameReader`, `FrameWriter`, `Buffer`, `BufferData` and `ErrInvalidPacketType`).
  Nothing in the module used it after stage 2.0; it stays in the v1 module at the repository root. `parser.Type`
  keeps its name and its values 0 to 4, now means the base type only (a binary event is an
  `Event` with attachments), and the constant `Error` is renamed `ConnectError`.
- Polling JSONP (the `j` parameter, removed from Engine.IO v4), the `b64` parameter, the
  `application/octet-stream` polling body and the v3 length-prefixed payload encoder and
  decoder. The Engine.IO v3 polling framing is gone from the v2 module; it stays in the v1 module at
  the repository root.
- The v1 root runtime: the reflection-based `Server`, `Client`, namespace and handler
  API, the memory and Redis broadcast, `Server.Adapter` and the `redigo` dependency (and
  the test-only `miniredis` and the `uuid` dependency with it). The v1 code stays in the v1
  module at the repository root.

### Fixed

- A step of the system clock, by NTP or when it is set by hand, no longer moves the deadlines that the
  Engine.IO server keeps. After a step forward past the read deadline of a session, a lost connection was
  recorded as `ping timeout` in place of `transport error` or `transport close`; after a step back, a read
  that had reached that deadline was recorded as `transport error`. The same step moved the bound of a POST
  that arrived when an upgrade had just replaced the polling connection, and, for code that calls
  `SetWriteDeadline` on a connection of the polling transport itself, the end of a response body, which
  failed early or went on until `WriteTimeout`. A deadline whose `time.Time` has no monotonic reading, such
  as one that was built from a date, is still an instant of the system clock.
- A negative `PingInterval` or `PingTimeout` of `engineio.Options`: `Normalize`, and with it
  `socketio.NewServer`, returns an error, and `engineio.NewServer` treats it as zero, as for the other limits.
  The `OPEN` packet had the negative value, with which no client stays connected.
- A POST that the server answers before the end of its body no longer holds its connection when the
  client stops sending. `net/http` reads the rest of the body over HTTP/1.1, which had no bound without
  `http.Server.ReadTimeout` when the POST had the content type `application/octet-stream`, announced more
  than `MaxPayload`, or came for a session that was closed, unknown or upgraded, and
  `http.Server.Shutdown` waited for it. Such a connection now ends at the read deadline of the session or
  after `RequestBodyTimeout`, or at `ReadTimeout` when that is earlier. For a POST that no session gets it
  ends at `ReadTimeout`, or after `pingInterval + pingTimeout` without one. This needs a `ResponseWriter`
  that supports `SetReadDeadline`: behind a middleware whose wrapper has no `Unwrap` method only
  `ReadTimeout` ends such a connection.
- A polling session whose `ConnInitor` runs longer than `pingTimeout` stays open. Before, it ended with
  `ping timeout` before its first `PING`.
- A polling client that answered at once when it had read a response that filled the queue could lose
  its session with `write buffer full`, also with the default options, and with it its sockets of all
  namespaces. It did so with a CONNECT after it read the DISCONNECT, with an event whose handler
  answers, or with a CONNECT whose `OnConnect` sends messages. Before, the messages of the response kept
  their places in `Options.OutboundQueueGroups` until its write had returned, which can be after the
  client has read it. The option now bounds the messages that wait to be written; those being written
  take no place. `OutboundQueueBytes` counts a message until it is written, as before.
- A websocket write that fails on one connection no longer closes others. Before, after a message of 65532
  bytes (the type byte of a text message included) could not be written, for example because the client was
  gone, did not read within `WriteTimeout` or was disconnected by the server during the write, messages of
  32755 to 65522 bytes on healthy connections of the same process could fail with the error of that
  connection, and their sessions ended with `transport error`. One failed write could close many connections,
  one after another, for as long as its writer stayed in the pool that all connections share. This concerned
  every server, and the Go client, with the default `WriteBufferSize`.
- The Go client masks the close frame with which it answers an invalid close frame of the server. Before,
  that frame was unreadable: its payload was masked, and its header did not say so.
- The records `socketio: unhandled error`, at WARN, and `socketio: packet dropped`, at DEBUG, of every
  server have the name of a namespace that is not registered only up to the first brace, whatever the
  packet is. Before, only those of a CONNECT did: a client that leaves out the comma behind the name has its
  credentials in it, and they were in the record of an event, an acknowledgement, a DISCONNECT or a
  CONNECT_ERROR with that name.
- A panic of `DynamicNamespace.Setup` (roadmap 2.3F) or of the `AdapterFactory` ends the process at once.
  Before, the server first settled the creation of the namespace, and for one of a rule a log handler that
  blocked, or that needed a lock which the panicking code held, kept the process alive.
- A websocket connection over TLS whose peer does not read is closed at most two seconds after
  `Close`, as over TCP. Before, it could stay open for six, because `crypto/tls` gives its
  `close_notify` five seconds.
- A `SessionOpen` hook that ends its goroutine, as `t.FailNow` does, closes the session. Before, the
  session stayed in the server for ever, and an upgrade request for it was never answered.
- However many upgrades of a polling session fail after their probe, one goroutine with one `NOOP`
  waits for the next poll. Before, each of them left one until that poll or the end of the session.
- The `NOOP`s that answer the polls of a connection which an upgrade has paused, or whose request has
  reached its deadline, no longer pile up behind a slow `PacketWrite`: such a poll ends when the hook
  has had its `NOOP`.
- A client that sent `UPGRADE` while the body of a POST was not complete held the upgrade, its
  websocket connection and `SessionClose` until the read deadline of the body, without a bound behind a
  `ResponseWriter` that has none, also when the session was closed meanwhile. The upgrade does not wait
  for such a body any more, and drops it; one that waits for the application or for a write ends when
  the session closes.
- A CONNECT or DISCONNECT whose namespace ends the packet without a comma, such as `0/random`, is
  read as by Node. Before, it closed the connection as malformed. The official Socket.IO v5 test
  suite sends such packets.
- A client that moves from polling to websocket notices at once that the server closes the
  session. The websocket connection stays open for its `UPGRADE`, for at most
  `Options.UpgradeTimeout`; before, `socket.io-client` could read the close of it first, give the
  upgrade up and stay connected until its own ping timeout.
- A POST that arrives while the server has not answered another one ends the session with
  `transport error`, as on the Node server. Before, it was only refused: a `PONG` in it was lost,
  and the session sent no `PING` and ended after `PingTimeout`.
- On macOS a Node client that was sending could miss that the server closed the websocket
  connection, and stayed connected until its ping timeout.
- `websocket.Transport.Dial` leaves the fragment of a URL out of the request; before, a server
  read it as a part of the last query parameter and answered 400.
- `polling.Transport.Dial` returns a nil `transport.Conn` with its error; before, it was a nil
  pointer inside the interface, and `client.Dialer` panicked when a transport that embeds it
  set an invalid host.
- `client.Dialer` logs `engineio: transport dial failed` also for a transport whose connection
  ends before the `OPEN` packet. When another transport then connected, nothing told it.
- A message that the transport rejects, such as text that is not valid UTF-8, leaves the
  session open and is no longer the reason in the `engineio: session close` record of a later
  close.
- The Go polling client sends `CLOSE` when it closes, after the POST in flight, as the Node
  client does; `Close` waits for both for at most one second. Before, it only aborted its
  requests: a server with no poll waiting kept the session until the ping timeout, and a
  message written just before `Close` could be lost. A poll response that is over `MaxPayload`,
  cut off or malformed ends the session with `CLOSE` at once. No `CLOSE` follows a failed
  request, or the server's own `CLOSE` once it is read.
  `client.SessionCloser` is the interface through which the client asks its transport for it;
  `Close` of the transport connection still drops only the connection.
- A client that cancels its waiting poll, other than during an upgrade, ends the session with
  reason `transport error`, as on the Node server. Before, the server kept the abandoned poll:
  it took the next packet, which was lost, and every later poll of the client was refused as
  overlapping.
- A waiting poll whose request context reaches its deadline is answered with `NOOP`, and the
  session goes on; before, the poll kept waiting.
- A POST received in full is delivered when a failure of the connection ends the session
  before the application has read it, unless the session is closed first. A POST whose session
  is closed while its packets are being read is answered at once; before, its handler waited
  for the read deadline.
- `engineio/transport/websocket`: a close frame that arrives between the fragments of a data
  message and announces a payload, when the input ends before the first byte of that payload,
  fails the read with an error that matches `io.ErrUnexpectedEOF`; later reads fail too, and
  no close frame is sent. Before, the fragments read so far were taken for the complete
  message, which `NextReader` then decoded.
