# v2 API skeleton

The declarations of roadmap stage 2.0: the method-signature inventory and the
package graph that parallel work (2.1 to 2.4) builds against. The G2 gate (ROADMAP wave
2A) froze them; [Frozen contract](#frozen-contract) records what is frozen and what is
explicitly not. No operation returns `socketio.ErrNotImplemented` any more. Implemented are
`RedactHandshake` (2.2), the creation and the end
of namespaces (2.3S, stage S0N: `NewServer`, `Server.Namespace`, `Server.Shutdown`,
`Server.Close`), the sessions (2.3S,
stage S1a: `Server.ServeHTTP`, `Socket.Context`, `Socket.Connected`, `Socket.SendPacket` and
`Socket.Disconnect`), the CONNECT task (2.3S, stage SC: `Namespace.Use`, `Auth`,
`Namespace.OnConnect` and `Namespace.OnDisconnect`) and the events, acknowledgements, rooms
and broadcasts of the server (2.3S, stage S1b: the methods of `Event` and `AckEvent`, `HandleClient`
by stage C1 of 2.3C, `Namespace.OnRaw`, `Socket.RequestAck`, `Socket.Join`, `Socket.Leave` and
`Namespace.LocalSockets`), the state of a socket (2.3S, stage S3: `Socket.Handshake`,
`Socket.RemoteHeader`, `Socket.RemoteAddr`, `Socket.LocalAddr`, `Socket.URL`, `Socket.Rooms`,
`Socket.LeaveAll`, `Socket.To`, `SetData`, `Data`, `Namespace.RoomLen`, `Namespace.Sockets`), the
errors of the application (2.3S, stage S2: `Namespace.OnError`, `AckError`, `ConnectError` and
`PlainAck` of both descriptors), the close of a connection by the application (2.3S, stage S4:
`Socket.Close` and `Server.Count`), the commands of the Admin UI (5L-B, stage B2:
`Namespace.Commands`, `BroadcastOperator.SendPacket` and `Socket.Flush`), the factory of the
in-memory adapter (5L-B, stage B3: `MemoryAdapter`), the observation of the server (5L-B,
stage B1: `Server.Observe`, `Server.Snapshot`, `Server.Namespaces` and `Socket.Snapshot`), the
rooms of an ended socket (2.3F, stage F1: `Socket.LastRooms`), volatile messages (2.3F, stage
F2: `Socket.Volatile` and `BroadcastOperator.Volatile`), dynamic namespaces (2.3F, stage F3:
`Server.NamespaceFunc`, `Server.DynamicNamespaces` and `Namespace.Pattern`) and the Go client
(2.3C, stages C2 and C3, and 2.3F, stage F4: package `client`).
Behaviour is specified in
[ROADMAP.md](ROADMAP.md) (sections 2.0 to 2.4) and, once it exists, in the godoc of each
declaration. This file lists signatures and does not restate behaviour. A signature
change updates this file, the fixtures and the owning roadmap section in one PR.

Every path in this file is relative to `v2/`, the v2 module
`github.com/sshaplygin/go-socket.io/v2`, except the shared files `docs/` and `.github/`,
which stay at the repository root (`docs/OBSERVABILITY.md` is a root `docs/` file); "the root" and "the root package" are the root of
that module (`v2/`, package `socketio`), not the v1 module at the repository root, and a
`make` target runs there (`make -C v2 graph`).

`ctx` is `context.Context`. The inventory is checked: `TestInventoryListsEveryExportedSignature`
fails when an exported identifier of the root package has no entry below,
`TestInventoryResultTypesMatchDeclarations` fails when the result types written here differ
from the declaration, and `make graph` checks the package graph.

## Method-signature inventory

### Root package `socketio`

| File | Declaration | Signature |
| --- | --- | --- |
| `event.go` | `NewEvent` | `NewEvent[T any](name string) Event[T]` |
| `event.go` | `Event.Name` | `(Event[T]) Name() string` |
| `event.go` | `Event.PlainAck` | `(Event[T]) PlainAck() Event[T]`; a copy |
| `event.go` | `Event.Handle` | `(Event[T]) Handle(*Namespace, func(ctx, *Socket, T) error) error` |
| `event.go` | `Event.HandleClient` | `(Event[T]) HandleClient(ClientRegistration, func(ctx, Endpoint, T) error) error` |
| `event.go` | `Event.Emit` | `(Event[T]) Emit(ctx, Endpoint, T) error` |
| `event.go` | `Event.EmitTo` | `(Event[T]) EmitTo(ctx, BroadcastOperator, T) (BroadcastResult, error)` |
| `event.go` | `NewAckEvent` | `NewAckEvent[T, R any](name string) AckEvent[T, R]` |
| `event.go` | `AckEvent.Name` | `(AckEvent[T, R]) Name() string` |
| `event.go` | `AckEvent.PlainAck` | `(AckEvent[T, R]) PlainAck() AckEvent[T, R]`; a copy |
| `event.go` | `AckEvent.Handle` | `(AckEvent[T, R]) Handle(*Namespace, func(ctx, *Socket, T) (R, error)) error` |
| `event.go` | `AckEvent.HandleClient` | `(AckEvent[T, R]) HandleClient(ClientRegistration, func(ctx, Endpoint, T) (R, error)) error` |
| `event.go` | `AckEvent.EmitWithAck` | `(AckEvent[T, R]) EmitWithAck(ctx, Endpoint, T) (R, error)` |
| `event.go` | `Event`, `AckEvent` | generic descriptors; the payload, handler and ack types stay on the descriptor |
| `event.go` | `Args2` | `Args2[A, B any]{First A; Second B}`: exactly two positional arguments |
| `event.go` | `Binary` | `type Binary []byte` |
| `event.go` | `Binary.SocketIOBinary` | `(Binary) SocketIOBinary() []byte`; implements `parser.BinaryValue` |
| `packet_handlers.go` | `Endpoint` | `SendPacket(ctx, parser.Packet) error`; `RequestAck(ctx, parser.Packet) (parser.Arguments, error)`; the raw ack arguments, owned by the caller |
| `packet_handlers.go` | `ClientRegistration` | embeds `Endpoint`; `RegisterEvent(string, ClientRawHandler) error` |
| `packet_handlers.go` | `RawHandler` | `func(ctx, *Socket, RawEvent) error` |
| `packet_handlers.go` | `ClientRawHandler` | `func(ctx, Endpoint, RawEvent) error` |
| `packet_handlers.go` | `RawAck` | `Respond(ctx, parser.Arguments) error` |
| `packet_handlers.go` | `RawEvent` | `{Name string; Args parser.Arguments; Ack RawAck}`; `Ack` is nil when no ack was requested |
| `server.go` | `NewServer` | `NewServer(Options) (*Server, error)`; creates no namespace, `/` included |
| `server.go` | `Server.Namespace` | `(*Server) Namespace(ctx, name string) (*Namespace, error)`; the creating call (ROADMAP 2.2 *Readiness*) |
| `server.go` | `Server.Shutdown` | `(*Server) Shutdown(ctx) error` |
| `server.go` | `Server.Close` | `(*Server) Close() error` |
| `server.go` | `Server.Count` | `(*Server) Count() int`; open Engine.IO sessions |
| `server.go` | `Server.ServeHTTP` | `(*Server) ServeHTTP(http.ResponseWriter, *http.Request)`; implements `http.Handler`; the Engine.IO endpoint |
| `server.go` | `Server` | server type |
| `dynamic.go` | `DynamicNamespace` | `{Pattern string; Match func(ctx, name string, h Handshake) bool; Setup func(ctx, *Namespace) error; Max int; Idle time.Duration}`; the rule for the names that clients ask for (2.3F) |
| `dynamic.go` | `Server.NamespaceFunc` | `(*Server) NamespaceFunc(DynamicNamespace) error` (2.3F) |
| `dynamic.go` | `Server.DynamicNamespaces` | `(*Server) DynamicNamespaces(pattern string) []*Namespace`; those of one rule, sorted by name (2.3F) |
| `dynamic.go` | `Namespace.Pattern` | `(*Namespace) Pattern() string`; of its rule, empty for one of the application (2.3F) |
| `namespace.go` | `Namespace.Name` | `(*Namespace) Name() string` |
| `namespace.go` | `Namespace.Use` | `(*Namespace) Use(Middleware) error` |
| `namespace.go` | `Namespace.OnConnect` | `(*Namespace) OnConnect(func(ctx, *Socket) error) error`; one function per namespace |
| `namespace.go` | `Namespace.OnDisconnect` | `(*Namespace) OnDisconnect(func(ctx, *Socket, reason string)) error`; one function per namespace |
| `namespace.go` | `Namespace.OnError` | `(*Namespace) OnError(func(ctx, *Socket, error)) error`; one function per namespace |
| `namespace.go` | `Namespace.OnRaw` | `(*Namespace) OnRaw(RawHandler) error` |
| `namespace.go` | `Namespace.To` | `(*Namespace) To(...Room) BroadcastOperator` |
| `namespace.go` | `Namespace.Hooks` | `(*Namespace) Hooks() *Hooks`; never nil and every field is set, for adapters in other modules |
| `namespace.go` | `Namespace.LocalSockets` | `(*Namespace) LocalSockets() LocalSockets`; nil-safe, the adapter's seam to local sockets |
| `namespace.go` | `Namespace.Logger` | `(*Namespace) Logger() *slog.Logger`; the logger of the server (2D: `Options.Logger`, else `Options.Engine.Logger`, else `logger.Log`), nil for a nil or zero `Namespace` |
| `rooms.go` | `Namespace.RoomLen` | `(*Namespace) RoomLen(ctx, Room) (int, error)`; cluster-wide |
| `rooms.go` | `Namespace.Sockets` | `(*Namespace) Sockets(ctx, ...Room) ([]SocketID, error)`; cluster-wide |
| `commands.go` | `Namespace.Commands` | `(*Namespace) Commands() SocketCommander`; nil when the adapter has no such capability |
| `commands.go` | `BroadcastOperator.SendPacket` | `(BroadcastOperator) SendPacket(ctx, parser.Packet) (BroadcastResult, error)` |
| `commands.go` | `Socket.Flush` | `(*Socket) Flush(ctx) error`; waits until the queued messages are written |
| `commands.go` | `SocketCommander` | optional capability of an `Adapter`: `SocketsJoin(ctx, BroadcastOptions, []Room) (CommandResult, error)`; `SocketsLeave(ctx, BroadcastOptions, []Room) (CommandResult, error)`; `DisconnectSockets(ctx, BroadcastOptions, closeSession bool) (CommandResult, error)` |
| `commands.go` | `CommandResult` | `{LocalSockets int; Published bool}` |
| `commands.go` | `LocalCommander` | implemented by the value of `Namespace.LocalSockets`: `Join(SocketID, []Room) error`; `Leave(SocketID, []Room) error`; `Disconnect(SocketID, closeSession bool) error` |
| `observer.go` | `Server.Observe` | `(*Server) Observe(Observer) (func(), error)`; the function ends the registration |
| `observer.go` | `Server.Snapshot` | `(*Server) Snapshot(limit int, include ...*Socket) Snapshot` |
| `observer.go` | `Server.Namespaces` | `(*Server) Namespaces() []NamespaceInfo`; sorted by name |
| `local.go` | `Socket.Snapshot` | `(*Socket) Snapshot() RemoteSocket`; also after the end of the socket |
| `observer.go` | `Observer` | `{Notify func(Observation); Events bool}` |
| `observer.go` | `Observation` | `{Kind ObservationKind; Watermark Watermark; Time time.Time; Info SocketInfo; Socket *Socket; Rooms []Room; Room Room; Reason string; Packet parser.Packet}` |
| `observer.go` | `ObservationKind` | `type ObservationKind int`; constants below |
| `observer.go` | `ObserveNamespaceCreated`, `ObserveSocketConnected`, `ObserveSocketDisconnected`, `ObserveRoomJoined`, `ObserveRoomLeft`, `ObserveDataUpdated`, `ObserveEventReceived`, `ObserveEventSent`, `ObserveNamespaceRemoved` | the kinds of `ObservationKind`; the two of an event only for `Observer.Events`; `ObserveNamespaceRemoved` added by 2.3F |
| `observer.go` | `Watermark` | `type Watermark uint64`; the order of the state changes of one `Server` |
| `observer.go` | `Snapshot` | `{Watermark Watermark; Namespaces []NamespaceInfo; Sockets []SocketSnapshot}` |
| `observer.go` | `SocketSnapshot` | `{Info SocketInfo; Socket *Socket; Rooms []Room}` |
| `observer.go` | `NamespaceInfo` | `{Name string; Sockets int}` |
| `namespace.go` | `Namespace` | namespace type |
| `namespace.go` | `Middleware` | `func(ctx, *Socket, json.RawMessage) error` |
| `namespace.go` | `Auth` | `Auth[T any](func(ctx, *Socket, T) error) Middleware`; nil for a nil function |
| `namespace.go` | `BroadcastResult` | `{LocalRecipients int; Published bool}` |
| `namespace.go` | `BroadcastOperator` | immutable selection; `Except(...Room) BroadcastOperator`, `Local() BroadcastOperator`, `Volatile() BroadcastOperator` |
| `namespace.go` | `BroadcastOperator.Except` | `(BroadcastOperator) Except(...Room) BroadcastOperator` |
| `namespace.go` | `BroadcastOperator.Local` | `(BroadcastOperator) Local() BroadcastOperator` |
| `namespace.go` | `BroadcastOperator.Volatile` | `(BroadcastOperator) Volatile() BroadcastOperator`; sets `BroadcastFlags.Volatile` (2.3F) |
| `socket.go` | `Socket` | implements `Endpoint` |
| `socket.go` | `Socket.ID` | `(*Socket) ID() SocketID` |
| `socket.go` | `Socket.Context` | `(*Socket) Context() context.Context`; the lifecycle context |
| `socket.go` | `Socket.Connected` | `(*Socket) Connected() bool` |
| `socket.go` | `Socket.Disconnect` | `(*Socket) Disconnect() error` |
| `socket.go` | `Socket.Close` | `(*Socket) Close() error`; the whole connection, after the queued messages |
| `socket.go` | `Socket.SendPacket` | `(*Socket) SendPacket(ctx, parser.Packet) error` |
| `socket.go` | `Socket.RequestAck` | `(*Socket) RequestAck(ctx, parser.Packet) (parser.Arguments, error)` |
| `socket.go` | `Socket.Volatile` | `(*Socket) Volatile() Endpoint`; drops a message for which the connection is not ready (2.3F) |
| `socket.go` | `Socket.Join` | `(*Socket) Join(...Room) error` |
| `socket.go` | `Socket.Leave` | `(*Socket) Leave(...Room) error` |
| `rooms.go` | `Socket.Rooms` | `(*Socket) Rooms() []Room` |
| `rooms.go` | `Socket.LastRooms` | `(*Socket) LastRooms() []Room`; of an ended socket, nil before (2.3F) |
| `rooms.go` | `Socket.LeaveAll` | `(*Socket) LeaveAll() error`; keeps the room of the socket ID |
| `rooms.go` | `Socket.To` | `(*Socket) To(...Room) BroadcastOperator`; without the socket itself |
| `handshake.go` | `Socket.Handshake` | `(*Socket) Handshake() Handshake`; a copy, not redacted |
| `handshake.go` | `Socket.RemoteHeader` | `(*Socket) RemoteHeader() http.Header` |
| `handshake.go` | `Socket.URL` | `(*Socket) URL() url.URL` |
| `handshake.go` | `Socket.RemoteAddr`, `Socket.LocalAddr` | `(*Socket) RemoteAddr() net.Addr`; `(*Socket) LocalAddr() net.Addr`; of the current transport connection |
| `handshake.go` | `Handshake` | `{Headers http.Header; Time time.Time; Address string; XDomain, Secure bool; URL url.URL; Query url.Values; Auth json.RawMessage}` |
| `data.go` | `SetData` | `SetData[T any](*Socket, T)` |
| `data.go` | `Data` | `Data[T any](*Socket) (T, bool)` |
| `socket.go` | `Room` | `type Room string` |
| `socket.go` | `SocketID` | `type SocketID = Room`, so `nsp.To("room").Except(s.ID())` compiles |
| `adapter.go` | `Adapter` | `AddAll(SocketID, []Room)`; `Del(SocketID, Room)`; `DelAll(SocketID)`; `Broadcast(ctx, parser.Packet, BroadcastOptions) (BroadcastResult, error)`; `Sockets(ctx, []Room) ([]SocketID, error)`; `SocketRooms(SocketID) []Room`; `FetchSockets(ctx, BroadcastOptions) ([]RemoteSocket, error)`; `ServerSideEmit(ctx, string, ...any) error`; `Close() error` |
| `adapter.go` | `LocalSockets` | `Deliver(ctx, SocketID, parser.Packet) error`; `Snapshot(SocketID) (RemoteSocket, bool)` |
| `adapter.go` | `VolatileDeliverer` | implemented by the value of `Namespace.LocalSockets`: `DeliverVolatile(ctx, SocketID, parser.Packet) (bool, error)`; false without an error for a dropped message (2.3F) |
| `adapter.go` | `AdapterFactory` | `func(ctx, nsp *Namespace) (Adapter, error)` |
| `adapter.go` | `BroadcastOptions` | `{Rooms, Except []Room; Flags BroadcastFlags}` |
| `memory.go` | `MemoryAdapter` | `MemoryAdapter(ctx, *Namespace) (Adapter, error)`; the `AdapterFactory` of a nil `Options.Adapter` (added by 5L-B, stage B3) |
| `adapter.go` | `RedactHandshake` | `RedactHandshake(json.RawMessage) (json.RawMessage, error)`; drops `auth` and the three headers (names compared without case), keeps every other member byte for byte; nil yields nil, a value that is not an object an error |
| `adapter.go` | `BroadcastFlags` | `{Local, Volatile bool}` (`Volatile` added by 2.3F); other flags are later additive fields, so literals use field names |
| `adapter.go` | `RemoteSocket` | `{ID SocketID; Rooms []Room; Handshake, Data json.RawMessage}`; `Handshake` omits `auth` and three headers only (see *Frozen at G2*), `Data` is nil or valid JSON |
| `options.go` | `Options` | `{Logger *slog.Logger; Engine engineio.Options; Hooks *Hooks; Adapter AdapterFactory; AckTimeout time.Duration; OutboundQueueGroups, OutboundQueueBytes, HandlerQueueEvents, HandlerQueueBytes, MaxPendingAcks, MaxAttachments, MaxEventBytes, MaxConcurrentConnects int; AttachmentTimeout, ConnectTimeout time.Duration; PreviewExclude []string}`; defaults and units in the godoc; `PreviewExclude` in [OBSERVABILITY.md](OBSERVABILITY.md#previews-of-a-socketio-server) (2.4S) |
| `options.go` | `Options.Normalize` | `(Options) Normalize() (Options, error)` |
| `options.go` | `Hooks` | 16 fields, signatures below; behaviour in [OBSERVABILITY.md](OBSERVABILITY.md) (2.4S) |
| `hooks.go` | `ChainHooks` | `ChainHooks(...*Hooks) *Hooks`; nil when no hook is set (2.4S) |
| `hooks.go` | `LoggingHooks` | `LoggingHooks(*slog.Logger) *Hooks`; every field is set (2.4S) |
| `options.go` | `SocketInfo` | `{SID, SocketID, Namespace, Pattern string}` (`Pattern` added by 2.3F) |
| `options.go` | `EventInfo` | `{Socket SocketInfo; Event string; AckID uint64; NeedAck, HandlerFound bool}` |
| `options.go` | `EventResult` | `{Result string; Err error; AckQueued bool; Duration time.Duration}` |
| `options.go` | `EmitInfo` | `{Socket SocketInfo; Event string; AckID uint64}` |
| `options.go` | `BroadcastInfo` | `{Namespace, Event string; Rooms, Except []Room; Local bool; Pattern string}` (`Pattern` added by 2.3F) |
| `options.go` | `AdapterMessage` | `{Namespace, Kind string; Bytes int; Pattern string}` (`Pattern` added by 2.3F) |
| `options.go` | result values | `EventResultOK`, `EventResultError`, `EventResultNoHandler`, `EventResultDecodeError`, `EventResultClosed`; `ConnectResultOK`, `ConnectResultError`, `ConnectResultUnknownNamespace`; `AckResultOK`, `AckResultTimeout`, `AckResultClosed`, `AckResultCanceled`, `AckResultError`; `AdapterMessageBroadcast`, `AdapterMessageRequest`, `AdapterMessageResponse`; `AdapterResultOK`, `AdapterResultError` (2.4S) |
| `options.go` | disconnect reasons | `DisconnectReasonTransportClose`, `DisconnectReasonTransportError`, `DisconnectReasonPingTimeout`, `DisconnectReasonParseError`, `DisconnectReasonShutdown`, `DisconnectReasonClientDisconnect`, `DisconnectReasonServerDisconnect`, `DisconnectReasonConnectTimeout`, `DisconnectReasonWriteBufferFull`, `DisconnectReasonHandlerQueueFull` (2.4S) |
| `errors.go` | `ErrNotImplemented` | marks an operation whose runtime does not exist; no operation of the package returns it |
| `errors.go` | runtime errors | `ErrNamespaceClosed`, `ErrAckTimeout`, `ErrWriteBufferFull`, `ErrSocketClosed`, `ErrTooManyPendingAcks`, `ErrMessageTooLarge`, `ErrTooManyAttachments`, `ErrAckIDExhausted`, `ErrUnknownNamespace` (2.4S; for `Hooks.ConnectEnd` only), `ErrVolatileDropped` (2.3F); match with `errors.Is` |
| `errors.go` | `AckError` | `{Code, Message string}`; the pointer is an error, match with `errors.As` |
| `errors.go` | `AckError.Error` | `(*AckError) Error() string` |
| `errors.go` | `ConnectError` | `{Message string; Data json.RawMessage}`; the pointer is an error, match with `errors.As` |
| `errors.go` | `ConnectError.Error` | `(*ConnectError) Error() string` |

Socket.IO hook fields (`socketio.Hooks`):

| Field | Function signature |
| --- | --- |
| `ConnectStart` | `func(ctx, SocketInfo) ctx` |
| `ConnectEnd` | `func(ctx, SocketInfo, error, time.Duration)` |
| `Disconnect` | `func(ctx, SocketInfo, string, time.Duration)` |
| `EventStart` | `func(ctx, EventInfo) ctx` |
| `EventEnd` | `func(ctx, EventInfo, EventResult)` |
| `Emit`, `MessageQueued` | `func(ctx, EmitInfo)` |
| `EmitStart` | `func(ctx, EmitInfo) ctx` |
| `EmitEnd` | `func(ctx, EmitInfo, error, time.Duration)` |
| `BroadcastStart` | `func(ctx, BroadcastInfo) ctx` |
| `BroadcastEnd` | `func(ctx, BroadcastInfo, BroadcastResult, error)` |
| `WriteBufferFull` | `func(ctx, SocketInfo)` |
| `AdapterPublishStart`, `AdapterReceiveStart` | `func(ctx, AdapterMessage) ctx` |
| `AdapterPublishEnd`, `AdapterReceiveEnd` | `func(ctx, AdapterMessage, error, time.Duration)` |

### Packages `engineio` and `parser`

Additions only; nothing existing changed.

| File | Declaration | Signature |
| --- | --- | --- |
| `engineio/hooks.go` | `Hooks` | 11 fields, signatures below; behaviour in [OBSERVABILITY.md](OBSERVABILITY.md) (2.4E) |
| `engineio/hooks.go` | `SessionInfo`, `PacketInfo`, `HandshakeResult` | `{SID, Transport, RemoteAddr string}`; `{Type packet.Type; Frame frame.Type; Bytes int; Preview []byte}`; `{Result string; Err error; Duration time.Duration}` |
| `engineio/hooks.go` | `CloseReason` | `type CloseReason string` with `CloseTransportClose`, `CloseTransportError`, `ClosePingTimeout`, `CloseForced`, `CloseServerShuttingDown`, `CloseParseError`; handshake results `HandshakeResultOK`, `HandshakeResultBadTransport`, `HandshakeResultChecker`, `HandshakeResultAccept`, `HandshakeResultNoHijacker`, `HandshakeResultInit`, `HandshakeResultTimeout`, `HandshakeResultClosed` |
| `engineio/hooks.go` | `ChainHooks`, `LoggingHooks` | `ChainHooks(...*Hooks) *Hooks`; `LoggingHooks(*slog.Logger) *Hooks`; `ChainHooks` returns nil when no hook is set (2.4E) |
| `engineio/hooks.go` | `Direction` | `type Direction int` with `DirectionIn`, `DirectionOut` and `String() string` (2.4E) |
| `engineio/hooks.go` | `PacketPayload` | `{SID string; Direction Direction; Type packet.Type; Frame frame.Type; Payload []byte}`, borrowed for the call (2.4E) |
| `engineio/hooks.go` | `PayloadRedactor` | `type PayloadRedactor func(PacketPayload) []byte` (2.4E) |
| `engineio/hooks.go` | `UpgradeResult` | `UpgradeResult(error) string`, one of the constants `UpgradeResultOK`, `UpgradeResultTimeout`, `UpgradeResultRejected`, `UpgradeResultClosed`, `UpgradeResultError` (2.4E) |
| `engineio/hooks.go` | reasons of `RequestRejected` | the constants `RejectBadEIO`, `RejectBadTransport`, `RejectChecker`, `RejectUnknownSID`, `RejectBadHandshakeMethod`, `RejectAccept`, `RejectNoHijacker`, `RejectInit`, `RejectBadUpgrade`, `RejectBadMethod`, `RejectFlush`, `RejectFlushAgain`, `RejectContentType`, `RejectTooLarge`, `RejectPost` (2.4E), `RejectServerClosed` (2.4S) |
| `engineio/conn.go` | `BatchWriter` | optional interface of a `Conn`: `WriteBatch(take func() []payload.Packet) (n int, err error)` (2.1; one polling response for all the messages `take` returns, `errors.ErrUnsupported` on websocket) |
| `engineio/conn.go` | `Lifecycle` | optional interface of a `Conn`, which the connections of `Server` implement: `LifetimeContext() context.Context`; `CloseReason() string`; `CloseWithReason(reason string) error`; `SetCloseReason(reason string)`; `HandshakeRequest() HandshakeRequest` (2.3) |
| `engineio/session/lifecycle.go` | `HandshakeRequest` | `{URL url.URL; Header http.Header; Host, RemoteAddr string; TLS *tls.ConnectionState}` (2.3), with the alias `engineio.HandshakeRequest` in `engineio/conn.go`; `Session` has the methods of `engineio.Lifecycle` |
| `engineio/options.go` | `Options` fields | `PingInterval`, `PingTimeout time.Duration` (zero means 20 s and 60 s, a negative value is rejected by `Normalize` and treated as zero by `NewServer`); `Hooks *Hooks`; `PayloadPreviewBytes int` (0 to 256); `PayloadRedactor PayloadRedactor` (2.4E; previews need both); `UpgradeTimeout time.Duration` (2.1; zero means 10 s, a negative value is rejected by `Normalize` and treated as zero by `NewServer`); `MaxPayload int` (2.1; a positive value replaces the transport limits on the server, zero keeps them, a negative value is rejected by `Normalize` and treated as zero by `NewServer`); `WriteTimeout time.Duration` (2.1; the same rule over the transports' `WriteTimeout`); `RequestBodyTimeout time.Duration` (2.4; the same rule over the `RequestBodyTimeout` of the polling transport); `DisableCORS bool` (2.1; sets `DisableCORS` on the server's polling transport). An empty `Transports` means `polling.Default` and a copy of `websocket.Default` with a `ReadBufferSize` of 4 KiB when that has none |
| `engineio/options.go` | `Options.Normalize` | `(Options) Normalize() (Options, error)`; rejects a preview limit outside 0..256 and a negative `PingInterval`, `PingTimeout`, `UpgradeTimeout`, `MaxPayload`, `WriteTimeout` or `RequestBodyTimeout` |
| `engineio/transport/polling/transport.go` | `Transport` fields | `WriteTimeout time.Duration` (2.1; bounds a server response body write, zero means 10 s, a negative value means no bound); `RequestBodyTimeout time.Duration` (2.4; bounds how long the body of a POST can take to arrive, zero means 30 s, a negative value means no bound); `DisableCORS bool` (2.1; no `Access-Control-*` header on any polling response) |
| `engineio/transport/websocket/transport.go` | `Transport` fields | `WriteTimeout time.Duration` (2.1; bounds each message write on both sides, the pong or close frame that answers the peer's and the 101 response, zero means 10 s, a negative value means no bound) |
| `engineio/client/dialer.go` | `Dialer` fields | `HandshakeTimeout time.Duration` (2.1; bounds each transport tried, zero means 10 s, a negative value means no bound); `Logger *slog.Logger` (2D; the logger of the dials and of the clients they return, nil means `logger.Log`) |
| `engineio/client/dialer.go` | `Dialer.DialContext` | `(*Dialer) DialContext(ctx context.Context, urlStr string, requestHeader http.Header) (engineio.Conn, error)` (2.3C; the end of `ctx` ends the dial at once, also of a transport that takes no context, whose late connection is closed); `Dial` is `DialContext` with `context.Background()` |
| `engineio/transport/websocket/transport.go` | `Transport.DialContext` | `(*Transport) DialContext(ctx context.Context, u *url.URL, requestHeader http.Header) (transport.Conn, error)` (2.3C; `ctx` ends the TCP connect, the CONNECT to a proxy and the handshake); `Dial` is `DialContext` with `context.Background()` |
| `engineio/client/client.go` | `SessionState` | optional interface of an `engineio.Conn`, which the connections of `Dialer` implement: `CloseReason() string`; `PingTimeout() time.Duration` (2.3C) |
| `engineio/client/client.go` | `SessionCloser` | optional interface of a client's `transport.Conn`: `CloseSession() error` (2.1; closes the connection and tells the server that the session ends, as polling does with `CLOSE`; `Close` of the client calls it; the godoc states the duties of an implementation) |
| `parser/value.go` | `Arguments` | `{Values []json.RawMessage; Attachments [][]byte}`; borrowed when passed, owned when returned |
| `parser/value.go` | `Packet` | `{Type Type; Namespace string; ID *uint64; Data json.RawMessage; Attachments [][]byte}` |
| `parser/value.go` | `BinaryValue` | `SocketIOBinary() []byte` |
| `parser/value.go` | `ArgumentCodec` | `ArgumentCodec[T any]{Encode func(T) (Arguments, error); Decode func(Arguments) (T, error)}` |

Stage 2.3P (`parser/`) added to this package without changing a declaration above. The
reference is the godoc of the package; here only what binds other stages:

- `Type` holds the base type only: `Connect`, `Disconnect`, `Event`, `Ack`, `ConnectError`
  (0 to 4). A BINARY_EVENT or BINARY_ACK is an `Event` or `Ack` with `Attachments`; the
  wire digits 5 and 6 are never a `Type`. `Error` was renamed `ConnectError`.
- `Packet.Namespace` is `"/"` after `Decode`; `Encode` accepts `""` and `"/"` for the
  default namespace. `Packet.Data` is the payload array as sent, including the event name.
- `Encode`, `Decode`, `Assembler` and `Limits` (`MaxEventBytes`, `MaxAttachments`,
  `MaxDepth`, `AttachmentTimeout`; zero selects the default, negative is `ErrLimit`);
  `EventPacket`, `AckPacket`, `EventArguments`, `AckArguments`, `Arguments.Validate`,
  `Concat`, `Arguments.Slice`, `Placeholder`; `JSON[T]`; the error sentinels `ErrInvalid`,
  `ErrLimit`, `ErrTooLarge`, `ErrAttachments`, `ErrTooManyAttachments`, `ErrDepth`,
  `ErrArity`, `ErrUnsupported`, `ErrUnexpectedFrame` and `ErrAttachmentTimeout`.
- `parser` imports nothing of this module.

### Package `client`

The Go client (2.3C, stages C2 and C3; its namespaces and `Volatile`: 2.3F, stage F4). It has the v1 names of
ROADMAP 2.3 *v1 continuity*; the behaviour is in its godoc.

| File | Declaration | Signature |
| --- | --- | --- |
| `client/client.go` | `Client` | implements `socketio.ClientRegistration`; no exported fields |
| `client/client.go` | `New` | `New(addr string, opts ...Option) (*Client, error)` |
| `client/client.go` | `Client.Connect` | `(*Client) Connect(ctx context.Context) error` |
| `client/client.go` | `Client.Close` | `(*Client) Close() error` |
| `client/client.go` | `Client.Connected`, `Client.ID` | `(*Client) Connected() bool`; `(*Client) ID() socketio.SocketID` |
| `client/client.go` | `Client.OnConnect` | `(*Client) OnConnect(f func(ctx context.Context, cl *Client) error)` |
| `client/client.go` | `Client.OnDisconnect` | `(*Client) OnDisconnect(f func(ctx context.Context, cl *Client, reason string))` |
| `client/client.go` | `Client.OnError` | `(*Client) OnError(f func(ctx context.Context, cl *Client, err error))` |
| `client/reconnect.go` | `Client.OnReconnectAttempt`, `Client.OnReconnect` | `(*Client) OnReconnectAttempt(f func(attempt int))`; `(*Client) OnReconnect(f func(attempt int))` |
| `client/reconnect.go` | `Client.OnReconnectError`, `Client.OnReconnectFailed` | `(*Client) OnReconnectError(f func(err error))`; `(*Client) OnReconnectFailed(f func())` |
| `client/client.go` | `Client.RegisterEvent` | `(*Client) RegisterEvent(name string, h socketio.ClientRawHandler) error` |
| `client/client.go` | `Client.SendPacket` | `(*Client) SendPacket(ctx context.Context, p parser.Packet) error` |
| `client/client.go` | `Client.RequestAck` | `(*Client) RequestAck(ctx context.Context, p parser.Packet) (parser.Arguments, error)` |
| `client/client.go` | `Client.Volatile` | `(*Client) Volatile() socketio.Endpoint` |
| `client/namespace.go` | `Client.Socket` | `(*Client) Socket(name string) *Socket` |
| `client/socket.go` | `Socket` | implements `socketio.ClientRegistration`; no exported fields |
| `client/namespace.go` | `Socket.Name`, `Socket.ID`, `Socket.Connected` | `(*Socket) Name() string`; `(*Socket) ID() socketio.SocketID`; `(*Socket) Connected() bool` |
| `client/namespace.go` | `Socket.SetAuth` | `(*Socket) SetAuth(auth json.RawMessage)` |
| `client/link.go` | `Socket.Connect` | `(*Socket) Connect(ctx context.Context) error` |
| `client/namespace.go` | `Socket.Disconnect` | `(*Socket) Disconnect() error` |
| `client/namespace.go` | `Socket.OnConnect` | `(*Socket) OnConnect(f func(ctx context.Context, s *Socket) error)` |
| `client/namespace.go` | `Socket.OnDisconnect` | `(*Socket) OnDisconnect(f func(ctx context.Context, s *Socket, reason string))` |
| `client/namespace.go` | `Socket.OnError` | `(*Socket) OnError(f func(ctx context.Context, s *Socket, err error))` |
| `client/namespace.go` | `Socket.RegisterEvent`, `Socket.SendPacket`, `Socket.RequestAck` | as those of `Client` |
| `client/namespace.go` | `Socket.Volatile` | `(*Socket) Volatile() socketio.Endpoint` |
| `client/options.go` | `Option` | `type Option func(*options)` |
| `client/options.go` | options | `WithPath(string)`, `WithQuery(url.Values)`, `WithHeader(http.Header)`, `WithAuth(json.RawMessage)`, `WithTimeout(time.Duration)`, `WithCloseTimeout(time.Duration)`, `WithWriteBufferSize(int)`, `WithMaxMessageSize(int64)`, `WithLogger(*slog.Logger)`, `WithTransports(...transport.Transport)`, `WithReconnection(bool)`, `WithReconnectionAttempts(int)`, `WithReconnectionDelay(time.Duration)`, `WithReconnectionDelayMax(time.Duration)`, `WithRandomizationFactor(float64)`; each returns an `Option` |
| `client/errors.go` | errors | `ErrEmptyAddr`, `ErrConnectTimeout`; the others are those of the root package |

### Engine.IO hook fields

`engineio.Hooks`:

| Field | Function signature |
| --- | --- |
| `HandshakeStart` | `func(ctx, *http.Request) ctx` |
| `HandshakeEnd` | `func(ctx, SessionInfo, HandshakeResult)` |
| `RequestRejected` | `func(ctx, *http.Request, string, error)` |
| `SessionOpen` | `func(ctx, SessionInfo) ctx` |
| `SessionClose` | `func(ctx, SessionInfo, CloseReason, error, time.Duration)` |
| `UpgradeStart` | `func(ctx, SessionInfo, string, string) ctx` |
| `UpgradeEnd` | `func(ctx, SessionInfo, string, string, error)` |
| `PacketRead`, `PacketWrite` | `func(ctx, SessionInfo, PacketInfo)` |
| `PingSent` | `func(ctx, SessionInfo)` |
| `PongReceived` | `func(ctx, SessionInfo, time.Duration)` |

### Package `adapter/codec`

Added by stage 2.2, after G2; it is not part of the freeze. The package is the shared
message format of the broker adapters, with wire types of its own because it never
imports the root. Behaviour (limits, errors, supported request types) is in its godoc.

| File | Declaration | Signature |
| --- | --- | --- |
| `adapter/codec/broadcast.go` | `Broadcast` | `{UID string; Packet parser.Packet; Options Options}` |
| `adapter/codec/broadcast.go` | `EncodeBroadcast`, `DecodeBroadcast` | `EncodeBroadcast(Broadcast) ([]byte, error)`; `DecodeBroadcast([]byte, Limits) (Broadcast, error)` |
| `adapter/codec/request.go` | `RequestType` and `RequestAllRooms`, `RequestRemoteJoin`, `RequestRemoteLeave`, `RequestRemoteDisconnect`, `RequestFetchSockets`, `RequestServerSideEmit` | `type RequestType uint8`, the values 1 to 6 of the Node enumeration |
| `adapter/codec/request.go` | `Request` | `{UID, RequestID string; Type RequestType; Options *Options; Rooms []string; Close bool; Data json.RawMessage}` |
| `adapter/codec/request.go` | `EncodeRequest`, `DecodeRequest` | `EncodeRequest(Request) ([]byte, error)`; `DecodeRequest([]byte, Limits) (Request, error)` |
| `adapter/codec/response.go` | `Response` | `{RequestID string; Rooms []string; Sockets []json.RawMessage}` |
| `adapter/codec/response.go` | `EncodeResponse`, `DecodeResponse` | `EncodeResponse(Response) ([]byte, error)`; `DecodeResponse([]byte, Limits) (Response, error)` |
| `adapter/codec/response.go` | `Response.SocketIDs`, `Response.RemoteSockets` | `(Response) SocketIDs() ([]string, error)`; `(Response) RemoteSockets() ([]RemoteSocket, error)` |
| `adapter/codec/response.go` | `NewRoomsResponse`, `NewSocketIDsResponse`, `NewRemoteSocketsResponse` | `NewRoomsResponse(string, []string) Response`; `NewSocketIDsResponse(string, []string) Response`; `NewRemoteSocketsResponse(string, []RemoteSocket) (Response, error)` |
| `adapter/codec/types.go` | `Options`, `Flags`, `RemoteSocket` | `{Rooms, Except []string; Flags *Flags}`; `{Volatile, Compress *bool; Timeout *int64}`; `{ID string; Rooms []string; Handshake, Data json.RawMessage}` |
| `adapter/codec/types.go` | `Limits` and `DefaultMaxMessageBytes`, `DefaultMaxDepth`, `DefaultMaxAttachments`, `MaxDepthCeiling` | `{MaxMessageBytes, MaxDepth, MaxAttachments int}`; zero selects the default, negative or a MaxDepth above `MaxDepthCeiling` (1000) is rejected |
| `adapter/codec/types.go` | `ErrMalformed`, `ErrUnsupported`, `ErrLimit`, `ErrInvalid` | sentinel errors matched with `errors.Is` |

### Module `contrib/otel`

Added by stage 2.4O-A, after G2; it is not part of the freeze. The module
`github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2` has its own `go.mod`, so that the v2
module does not depend on OpenTelemetry. [OBSERVABILITY.md](OBSERVABILITY.md#opentelemetry) owns
its behaviour.

| File | Declaration | Signature |
| --- | --- | --- |
| `contrib/otel/otel.go` | `NewHooks` | `NewHooks(...Option) (*engineio.Hooks, *socketio.Hooks)` |
| `contrib/otel/otel.go` | `Option` | `func(*config)`; the functions below return one |
| `contrib/otel/otel.go` | `WithTracerProvider`, `WithMeterProvider`, `WithPropagators` | `(trace.TracerProvider)`, `(metric.MeterProvider)`, `(propagation.TextMapPropagator)` |
| `contrib/otel/otel.go` | `WithoutTraces`, `WithoutMetrics`, `WithEventAllowList` | `()`, `()`, `(...string)` |
| `contrib/otel/slog.go` | `NewSlogHandler` | `NewSlogHandler(slog.Handler) slog.Handler` |

### Module `contrib/admin`

Added by roadmap stage 5L-B, after G2; it is not part of the freeze. The module
`github.com/sshaplygin/go-socket.io/v2/contrib/admin/v2` has its own `go.mod`, so that the v2
module does not depend on `golang.org/x/crypto`. [ADMIN_UI.md](ADMIN_UI.md#module-contribadmin)
owns its contract.

| File | Declaration | Signature |
| --- | --- | --- |
| `contrib/admin/admin.go` | `Instrument` | `Instrument(socketio.Options, Options) (socketio.Options, *Admin, error)` |
| `contrib/admin/admin.go` | `Admin.Start`, `Admin.Close` | `(*Admin) Start(ctx, *socketio.Server) error`; `(*Admin) Close() error` |
| `contrib/admin/options.go` | `Options`, `Mode` with `ModeProduction` and `ModeDevelopment` | `Namespace`, `ServerID`, `Authenticate`, `DisableAuth`, `Sessions`, `SessionTTL`, `Mode`, `AllowCommands`, `CommandTimeout`, `MaxDevelopmentClients`, `MaxSockets`, `QueueRecords`, `QueueBytes`, `MaxPayloadBytes`, `RedactNames`, `RedactData`, `RedactArguments` |
| `contrib/admin/redact.go` | `DefaultRedactNames` | `DefaultRedactNames() []string` |
| `contrib/admin/auth.go` | `AuthFunc`, `BasicAuth` | `func(ctx, username, password string) (bool, error)`; `BasicAuth(string, []byte) (AuthFunc, error)` |
| `contrib/admin/sessions.go` | `SessionStore` | `SaveSession(ctx, string, time.Duration) error`; `SessionExists(ctx, string) (bool, error)` |
| `contrib/admin/sessions.go` | `MemorySessionStore`, `NewMemorySessionStore`, `MemorySessionStore.Clear` | implements `SessionStore`; `NewMemorySessionStore() *MemorySessionStore`; `Clear()` |

## Frozen contract

Recorded by the G2 review of the 2A owner. The decision on each item and its reason are in
[ROADMAP.md](ROADMAP.md), section 2.0 (*G2 record*); this section lists the result.

### Frozen at G2

Every declaration in the inventory above is frozen as written, with these points settled:

- `Adapter`, `AdapterFactory`, `LocalSockets` with `Namespace.LocalSockets` (how an adapter
  delivers to local sockets), `BroadcastOptions`, `BroadcastResult`, both `Hooks` structs
  with their information and result types and constants (16 and 11 fields).
- `RemoteSocket`: the four fields. `Handshake` is a JSON object with Node's key names. The guarantee
  is exactly: no `auth` key, and no `authorization`, `cookie` or `proxy-authorization` entry
  in `headers`. `url`, `query` and all other headers pass through and may carry credentials;
  ROADMAP 2.2 (*Snapshots and flags*) gives the reason and the conformance case. The one
  helper is `RedactHandshake` in the root package (skeleton declared, body in 2.2): the
  root calls it for local snapshots and each adapter package for snapshots decoded from a
  peer; `adapter/codec` does not call it. `Data` is nil or valid JSON, with no binary values.
- `BroadcastFlags`: `Local` and `Volatile`; other flags are additive.
- `Options` and its budget fields: the names and `Normalize`; zero selects the bounded
  default and a negative value is rejected.
- `SocketID = Room`, an alias, so `nsp.To("room").Except(s.ID())` compiles.
- `Endpoint.RequestAck` returns the raw `parser.Arguments` of the ack.
- The codec minimum: `parser.Packet`, `parser.Arguments`, `parser.BinaryValue` and
  `parser.ArgumentCodec[T]` as value forms. 2.1 depends on none of them (`engineio`
  never imports `parser`); 2.3P and `adapter/codec` (2.2) build on `Packet` and `Arguments`.
- The `engineio` additions: `Hooks`, the information types, `CloseReason`, the handshake
  result constants, `Options.Hooks` and `Options.PayloadPreviewBytes`.
- `ChainHooks` and `LoggingHooks` of both packages as signatures, and `Server.ServeHTTP`.

Later stages may add fields to a frozen struct and declarations to a package; a frozen
declaration changes only through a contract change (ROADMAP, Execution and parallel work).
Construct frozen structs with field names.

### Not frozen

Each item has no declaration in the skeleton, or none that binds a consumer, and is
defined by the stage named; all are additions to the frozen declarations.

| Item | Defined by |
| --- | --- |
| Delivery of a received `ServerSideEmit` to application handlers, and acknowledgements of server-side emits | 4b, additively |
| Further broadcast flags: compress, timeout | a later stage, additive |
| The root additions of the Admin UI, all declared: the declarations of `observer.go`, `commands.go` and `MemoryAdapter`, and `Socket.Snapshot`; `docs/ADMIN_UI.md`, written by 5L-A, owns their contract | 5L-B (B1 to B3) |
| The legacy fields of `engineio.Options` outside the two above, including `WriteBufferSize` | 2.1 |
| `parser.Format` with `FormatJSON` (the zero value) and `FormatMessagePack`, `parser.EncodeMessagePack` and `parser.DecodeMessagePack`; the field `Options.Parser` and the client option `WithParser` ([ROADMAP 2.3M](ROADMAP.md#23m-opt-in-messagepack-parser)) | 2.3M, after M3A |
| Connection state recovery ([ROADMAP 2.3R](ROADMAP.md#23r-connection-state-recovery)): `RecoveryOptions`, the field `Options.Recovery`, `DefaultRecoveryMaxDisconnection`, `Namespace.Recovery`, `Socket.Recovered`, `RecoveryStore`, `RecoverySession`, `ErrNoSession` and the `Recovered` field of `SocketInfo`; in `client/`, `Client.Recovered` and `Socket.Recovered` | 2.3R, after M5 |

### Gate evidence

`make g2` runs the three checks of ROADMAP row 2A: `make graph` (package graph acyclic),
`make freeze` (`TestFrozenContract`: no unresolved marker in this file or in the comments of
the frozen declarations, no bare `any` in an exported function, method, func type, func-typed field, interface
method or struct field of the frozen files; type parameter constraints and unexported
declarations are not examined, and `TestAnyUsesDetects` pins the shapes it catches) and the compile fixtures
(`go test -run TestCompileContracts .`) with the inventory check. CI runs `make graph`
and `make freeze` in the `lint-v2` job and `make fixtures` (the fixtures and the inventory check)
in the `gates-v2` job, both for every change that reaches these gates without selecting the
root package for testing, and all of them as tests of the root package in every `go test` of
`v2/` that selects it (every package on a push to master), including `min-go-v2` on Go 1.26
with `GOTOOLCHAIN=local`.

## Package graph

```text
socketio (.)  ──> engineio ──> engineio/{frame,packet,payload,session,transport/...,internal}
     │                 └─────> logger
     └──────────> parser ──> standard library only
socketio (.) ──> internal/sio ──> parser, engineio/payload
adapter/codec ──> parser, github.com/vmihailenco/msgpack/v5 (never socketio)
client ──> socketio, internal/sio, parser, logger, engineio, engineio/{client,frame,payload,transport,transport/...}
internal/fixtures/{positive,externaladapter,clientstub} ──> socketio, parser
internal/fixtures/positive ──> client, engineio, engineio/{client,frame,packet,payload,session,transport,transport/polling,transport/websocket}
logger ──> standard library only
socketio (.), engineio, engineio/transport/polling ──> internal/eio ──> standard library only
```

Rules, enforced by `TestPackageGraph` (also a depth-first cycle search; the rules
themselves are table-tested by `TestForbiddenEdge`, including the allowed edges of
packages that do not exist yet):

- the root never imports `adapter/...`, `adaptertest/...`, `client/`, `contrib/...` or
  `internal/fixtures/...` (ROADMAP 2.2 Readiness: external adapters import the root, the
  root never imports them); it may import `engineio/...`, `parser` and `logger` (ROADMAP
  wave 2D: instance loggers pass through `logger.Wrap`);
- `engineio/...`, `parser` and `logger` never import the root. Every other package may:
  `client/`, the external adapters, `contrib/...` and the fixtures under `internal/fixtures`
  do. The root never imports any of them;
- `adapter/codec` (exists since 2.2) never imports the root (it depends on `parser`, wire types of its
  own and `vmihailenco/msgpack/v5`, the only third-party package it imports), and the
  root never imports `adapter/...`, so the shared `RedactHandshake` lives in the root: the
  root calls it for local snapshots and each adapter package, which imports the root, for
  decoded peer snapshots (`TestForbiddenEdge` allows `adapter/<name> -> .` and forbids
  `adapter/codec -> .`; the `externaladapter` fixture calls it);
- `engineio/...` never imports `parser`: the Socket.IO layer supplies payload
  redaction;
- `parser` may import only `engineio/frame` and `logger` (today it imports neither);
  `logger` imports nothing of this module;
- `internal/eio` imports nothing of this module. It holds what the root uses of its Engine.IO
  server without exporting it: the channel that tells `Server.Shutdown` that Engine.IO has no
  handshake and no session left whose hooks or records run. `engineio` sets it and the root reads
  it. It also holds what the tests of the module set in a polling connection of a client, in place
  of the second that bounds its waits at the end; `engineio/transport/polling` sets it, and no code
  outside the tests calls it;
- `internal/sio` imports only `parser` and `engineio/payload`, and only the root and `client/` import
  it. It holds what the client uses of the root without exporting it: the outbound queue, the
  encoding of a message within its limits, the answer to an event, and the form of an error for
  the log. The root sets it (`client.go`) and `client/` reads it.

Command: `make graph` (runs `go test -count=1 -run '^(TestPackageGraph|TestForbiddenEdge)$' .`; set
`SOCKETIO_PRINT_GRAPH=1` and `-v` to print every edge).

## Compile fixtures

`internal/fixtures/positive` (server and client registration, connection callbacks, emit, ack, room
broadcast, `Args2`, binary data, the creating call with `ctx` and an `AdapterFactory`
taking `ctx`, both hook structs, hook chaining, option composition, `Server` as an `http.Handler`,
`engineio.Lifecycle`, `engineio.BatchWriter`, `SessionCloser` and `SessionState` of
`engineio/client`, both `DialContext`, and the options and methods of the Go client `client/`) must
compile. Each directory of
`testdata/negative` must fail with every fragment of its `diagnostic.txt` inside its
`invalid.go`: wrong handler argument or return, ack request, result or return type,
emitted or broadcast payload, `Args2` order, auth handler, client handler, adapter
factory without `ctx`, adapter method set, creating call without `ctx` or error, hook
return, layer and constructor argument, Engine.IO packet identity. `TestCompileContracts`
runs both and is part of `go test ./...`, so the `min-go-v2` job runs it on Go 1.26 with
`GOTOOLCHAIN=local`.
