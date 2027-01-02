# Observability of v2

How an application watches a server of the v2 module: the hooks, the records and the previews of
payloads. This file owns their contract, the results and reasons, and the keys of the records.
The [`logger` package documentation](../v2/logger/logger.go) owns the level control
(`SOCKETIO_LOG_LEVEL`), the goroutines of a log handler and the rules on what a record can hold.
Signatures are in [API.md](API.md).

A `socketio.Server` has two sets of hooks: `Options.Engine.Hooks` for the sessions and packets of
Engine.IO, and `Options.Hooks` for namespaces, events, acknowledgements, broadcasts and the
messages of an adapter. The module for [OpenTelemetry](#opentelemetry) has both.

## Engine.IO hooks

```go
srv := engineio.NewServer(&engineio.Options{
	Hooks: &engineio.Hooks{
		SessionOpen: func(ctx context.Context, s engineio.SessionInfo) context.Context {
			sessions.Add(s.Transport, 1)
			return ctx
		},
		UpgradeEnd: func(_ context.Context, _ engineio.SessionInfo, from, to string, err error) {
			if err == nil {
				sessions.Add(from, -1)
				sessions.Add(to, 1)
			}
		},
		SessionClose: func(_ context.Context, s engineio.SessionInfo, _ engineio.CloseReason, _ error, _ time.Duration) {
			sessions.Add(s.Transport, -1)
		},
	},
})
```

| Hook | Called | Context |
| --- | --- | --- |
| `HandshakeStart` | for a request without `sid` that is no `OPTIONS`, before any check | of the request |
| `HandshakeEnd` | once for each `HandshakeStart`, with the result | that `HandshakeStart` returned; it can be done, because the request can have ended |
| `RequestRejected` | for each request answered with an error and each handshake that failed, unless the session was closed after `OPEN` was written or code of the application panicked; a handshake that fails has its `HandshakeEnd` after it | of `HandshakeStart` for a handshake, of the request otherwise |
| `SessionOpen` | after a `HandshakeEnd` with `ok`, before `Accept` returns the session | of the session |
| `SessionClose` | once for each `SessionOpen`, with the reason, the error of a `transport error` and the time since the open | of the session |
| `UpgradeStart` | for an upgrade that the session can make, before the transport accepts the request | of the session |
| `UpgradeEnd` | once for each `UpgradeStart`; a nil error means that the session is on the new transport | that `UpgradeStart` returned |
| `PacketRead` | for each packet that the session takes from a body or message that is valid as a whole, control packets included; a packet that ends the session, `CLOSE` or `PING`, is the last one, and the rest of its body is dropped, as is what the application has not read when it closes the session | of the session |
| `PacketWrite` | for each packet that is given to the network, also when that write fails; not for a message that the transport refuses, such as invalid UTF-8 or one over the limit | of the session |
| `PingSent` | after a `PING` has been written | of the session |
| `PongReceived` | for a `PONG` that answers a `PING`, with the time since that write | of the session |

A request that names a session is no handshake: its failure is a `RequestRejected` only, and one
that is no possible upgrade (`bad upgrade`) has no `UpgradeStart`. The same holds for the request of a
handshake that has ended with `ok`: when `ConnInitor` runs until the client has upgraded the session, the
`RequestRejected` of that request (`bad upgrade`) comes after the `HandshakeEnd`, with the context of the
request.

A handshake ends exactly once in every case. A session whose `OPEN` is not in the answer to the
request that opens it cannot be fetched by another request: when that request ends first, because
its context is done for example, the handshake fails with `init` and the session leaves the
server. So does one whose `ConnInitor` panics; on websocket it can be open by then, and ends with
the close reason `transport error`.

**Context.** The context of a session has the values of the request that opened it, those that
`HandshakeStart` added and, from the return of `SessionOpen` on, those that `SessionOpen` added.
It is never done. It is also the result of `Lifecycle.LifetimeContext`. A start hook must not
return nil; without anything to add it returns the context it got.

**Order.** `SessionOpen`, the upgrades and `SessionClose` of one session follow one another: a
close that comes during `SessionOpen` or an upgrade is reported when that has ended. A gauge of
the open sessions by transport, as above, is therefore never negative and returns to zero. The
packets of one session and direction are reported one at a time in their order on the network, also
across an upgrade; for a transport of the application, in the order in which its writers return.
There is no order between the two directions, or between a packet and another hook: a `PacketWrite`
can come after `SessionClose`, and a `PongReceived` before its `PingSent`. The `PacketWrite` of
`OPEN` can precede `HandshakeEnd`.

**Goroutines.** A hook runs on the goroutine that has the event, under no lock: that of the HTTP
request, the reader inside `NextReader`, a writer, the ping timer, the caller that closes the
session, or one that the library starts. Hooks of different sessions run at the same time.

**What a hook may do.** Each hook may close its session and the server, and ask for `Count`.

- `PacketRead`, `PacketWrite`, `PingSent`, `PongReceived` and the redactor must return soon, must not
  write to a session and must not wait for a goroutine that does: a writer and the reader can wait
  for them. The same holds for a log handler while it has one of their records, `engineio: packet`,
  `engineio: ping` or `engineio: pong`, and always for its `Enabled`.
- The other hooks, and a log handler with any other record, may write to the session too. On
  polling such a write waits for the next poll.

**A slow packet hook** slows the session and does not make the library hold more for what a client
sends or the application writes. A writer of messages, `WriteBatch` included, returns when
`PacketWrite` has had its messages, and the reader inside `NextReader` goes on to the next packet
when `PacketRead` has had the one that it read, control packets included. So a slow `PacketRead`
slows the client, whose POST is answered when its body has been read, and these packets wait for
a hook, with their payloads if there is a redactor: those of the writes in progress, one that the
reader has read, and the two that an upgrade reads from its connection, for each upgrade that the
client starts meanwhile. A writer or the reader calls the hook for the packets before its own, and
then hands over. A poll that the connection answers with a `NOOP` itself, because an upgrade has
paused it or the deadline of the request has passed, ends when `PacketWrite` has had that `NOOP`: one
of them waits for each such poll in progress.

The goroutines of the heartbeat and of an upgrade wait for no other goroutine's calls. Each time
one of them has a packet it makes at most two calls of a packet hook, its own included, and none
for a packet that a writer or the reader waits for. The control packets that the session itself
writes have no goroutine that waits for them: `OPEN`, a `PING` for each ping interval, the `PONG`
and the `NOOP`s of an upgrade, and the `NOOP` or `CLOSE` that answers the poll which waits when the
session ends. They wait behind a slow `PacketWrite`, one for each of these events, and a goroutine
that the library starts reports those that are left when the others have made their calls. Once
the session is closed nobody waits, and the packets that are left are reported in the same way.
While a hook holds the heartbeat goroutine (`PingSent`, `PacketWrite` of a `PING`), the session
sends no other `PING`.

**Panics.** The server recovers no panic of a hook or of the redactor. On a request goroutine
net/http does; on another one the panic ends the process. The operation whose start hook panics has
no end hook. A packet whose redactor or hook panics is not reported again; the packets that waited
behind it are reported with the next packet of that session and direction. A handshake or an upgrade in which other application code panics, such as the
`RequestChecker`, `ConnInitor` or the transport, ends with the error `panic in application code`.

A hook must not call `runtime.Goexit` either, as `t.FailNow` of a test does. It ends the goroutine with
what that was doing: a `SessionOpen` that does so closes its session, which has no `SessionClose` and
does not reach `Accept`.

**Metadata.** What a hook gets is borrowed for the call: copy what you keep, `Preview` above all.
Error texts, reasons and addresses are at most 1024 bytes long; a cut error still matches with
`errors.Is` and `errors.As`, but does not unwrap to the whole one. `SessionInfo` and the errors
hold no header, cookie or query of a request. The `*http.Request` of `HandshakeStart` and
`RequestRejected` is the original: it holds the credentials of the client, and its body belongs to
the server.

**The session ID.** `SessionInfo.SID` is a correlation key, as `sid` is in a record. While a session
is open on polling, whoever knows its ID can read and send for it, and upgrade it, unless a
`RequestChecker` prevents that. Protect what an observer stores accordingly.

**Cardinality.** `SID` and `RemoteAddr` have no place in the attributes of a metric. These have few
values: `SessionInfo.Transport`, `from` and `to`, which are names of configured transports or
empty; handshake results; upgrade results; rejection reasons; packet and frame types. A close
reason has few values too, unless the application passes its own to
`CloseWithReason` or `SetCloseReason`.

`ChainHooks` combines observers. `HandshakeStart`, `SessionOpen` and `UpgradeStart` run from left to
right, each with the context of the one before; all other hooks run from right to left. The server
installs `ChainHooks(opts.Hooks, LoggingHooks(logger))` itself: the record of a start has the
context of the application, and the record of an end comes before the application ends its span. Do
not add `LoggingHooks` with the logger of the server to `Options.Hooks`: each record would come
twice.

### Handshake results

`HandshakeResult.Result` is one of the `HandshakeResult...` constants. `HandshakeEnd` is the only
source for counting handshakes.

| Result | When |
| --- | --- |
| `ok` | the session is open |
| `bad_transport` | the protocol version is not 4, or the server has no transport of that name |
| `checker` | the `RequestChecker` refused the request |
| `accept` | the method is not `GET`, or the transport refused the request, for example its origin |
| `no_hijacker` | the `ResponseWriter` of a websocket request has no `http.Hijacker` |
| `init` | the session could not be created or its `OPEN` packet not be sent, also because the request ended before or `OPEN` is larger than `MaxPayload` on websocket |
| `timeout` | the write of the 101 response or of `OPEN` passed `WriteTimeout` |
| `closed` | the session was closed, by the application or the server, before it was open, or the server was closed before the request came |

### Upgrade results

`UpgradeResult(err)` gives the result of the error of `UpgradeEnd`.

| Result | When |
| --- | --- |
| `ok` | the session is on the new transport; the error is nil |
| `timeout` | the probe or `UPGRADE` did not come within `UpgradeTimeout` |
| `rejected` | the transport did not accept the request |
| `closed` | the session ended first |
| `error` | the new connection failed or sent another packet |

### Rejection reasons

The reason of `RequestRejected`, one of the `Reject...` constants, is the `reason` of the record
`engineio: request rejected`.

| Reason | When | Level |
| --- | --- | --- |
| `bad eio` | the protocol version is not 4 | WARN |
| `bad transport` | the server has no transport of that name | WARN |
| `checker` | the `RequestChecker` refused the request | WARN |
| `unknown sid` | no session has this ID, or it has ended | DEBUG |
| `bad handshake method` | a handshake with another method than `GET` | WARN |
| `accept` | the transport refused a handshake or an upgrade | WARN |
| `no hijacker` | the `ResponseWriter` of a websocket request has no `http.Hijacker` | WARN |
| `init` | the session could not be created or opened | WARN |
| `bad upgrade` | the session cannot make this upgrade: it is on that transport or a later one, or an upgrade runs; also a polling request that an upgrade overtakes before the polling connection has begun to serve it, and the request of the handshake that an upgrade overtakes | WARN |
| `bad method` | a polling request with another method than `GET`, `POST` and `OPTIONS` | WARN |
| `flush` | a poll that overlaps another one, or that fails because the deadline of the application for writes has passed | WARN |
| `flush again` | a later poll with that failure, or one after the close | DEBUG |
| `content type` | a POST of the type `application/octet-stream` | DEBUG |
| `too large` | a POST over `MaxPayload` | DEBUG |
| `post` | a POST whose body cannot be read or decoded, that overlaps another one, that an upgrade overtakes, or whose session ends | DEBUG |
| `server closed` | a handshake that comes after `Server.Close`, or after `Shutdown` or `Close` of a Socket.IO server began; the answer is 503 | DEBUG |

## Socket.IO hooks

`socketio.Options.Hooks` are the hooks of the layer above: namespaces, events, acknowledgements,
broadcasts and the messages of an adapter. A Start hook has exactly one End hook, and the others
have none.

| Hook | Called | Context |
| --- | --- | --- |
| `ConnectStart` | for a CONNECT whose task starts, before the first middleware, and for one that is refused, after the CONNECT_ERROR was queued | of the socket, or of the session for a refused CONNECT |
| `ConnectEnd` | when that CONNECT has its answer or ends without one, and the `Match`, the middleware or the `OnConnect` that ran for it has returned; the `Setup` and the `AdapterFactory` of a dynamic namespace can outlast it. A nil error means that the CONNECT ack was queued, and only then the socket counts as connected | that `ConnectStart` returned; it can be done, because the socket or the session can have ended |
| `Disconnect` | once for each `ConnectEnd` without an error, with the reason and the time from the ack to the end, after the last `EventEnd` of the socket and before `Namespace.OnDisconnect` | of the socket, not cancelled |
| `EventStart` | for each event that the socket has queued, when it is its turn, also when it has no handler, does not decode or is discarded because the socket has ended | of the socket, thus done for a discarded event |
| `EventEnd` | after the handler has returned and its acknowledgement was queued, before `Namespace.OnError`; for a discarded event right after `EventStart`. The time is that since the arrival of the event | that `EventStart` returned; it can be done, because the socket can have ended |
| `Emit` | for each `Event.Emit` to a socket and each `Socket.SendPacket`, before the event is queued: an attempt, also on a socket that has ended | of the caller |
| `MessageQueued` | for each event that was queued for a socket of this server, whether by `Emit`, `EmitWithAck`, a broadcast or an adapter; not for a volatile event that was dropped | of the caller; that of `EmitStart` or `BroadcastStart` when there is one |
| `EmitStart` | for each `AckEvent.EmitWithAck` to a socket and each `Socket.RequestAck`, before the event is queued | of the caller |
| `EmitEnd` | with the acknowledgement, or with the error that ended the wait, kept the event from the queue or came from decoding the answer, and the time since `EmitStart` | that `EmitStart` returned |
| `BroadcastStart` | for each `Event.EmitTo` and `BroadcastOperator.SendPacket`, before the adapter gets the event | of the caller |
| `BroadcastEnd` | with the number of local sockets that the event was queued for and whether a broker accepted it; also when there is an error | that `BroadcastStart` returned |
| `WriteBufferFull` | once for a session whose outbound queue overflowed, after it was closed for that, with the socket or namespace whose packet did not fit | of the session, not cancelled |
| `AdapterPublishStart` | before an adapter gives a message to its broker | of the operation, that of `BroadcastStart` for a broadcast |
| `AdapterPublishEnd` | when the broker has accepted or refused it | that `AdapterPublishStart` returned |
| `AdapterReceiveStart` | before an adapter decodes a message of its broker | of the adapter |
| `AdapterReceiveEnd` | when the message was decoded and delivered to the local sockets, or has failed | that `AdapterReceiveStart` returned |

`MessageQueued` is the only source for counting the events that a server sends: the hooks of a
broadcast add nothing to it. No count of a hook means that a client has received something. An
event for a socket whose CONNECT is pending is queued behind the ack, and discarded when there is
none.

**CONNECT.** A CONNECT that waits for a slot of `Options.MaxConcurrentConnects` has no hook until
its task starts, and none when the session ends or another CONNECT takes its place before. Neither
has one that arrives while the session drains or whose answer does not fit in the outbound queue,
which gives `WriteBufferFull`. The deadline answers the client at once, but `ConnectEnd` waits for
the middleware or the `OnConnect` that still runs. Its error is that of the middleware or `OnConnect`,
`context.DeadlineExceeded` for `Options.ConnectTimeout`, the reason of a refusal, or one that
matches `ErrSocketClosed` and names the disconnect reason, when the CONNECT ended without an
answer. A refused CONNECT has no `SocketID`, and its two hooks come one directly after the other.

**Dynamic namespaces.** With a rule of `Server.NamespaceFunc`, a CONNECT to a name that is not
registered has a task as any other. `ConnectStart` is called before `Match`, with neither `SocketID`
nor `Pattern`; what it returns is the context of `Match`, of the middleware and of `OnConnect`, and not
of `Setup`, which can serve several clients. `ConnectEnd` waits for a `Match` that still runs as for a
middleware. It does not wait for `Setup` and the `AdapterFactory`: they create the namespace for every
client, and go on when the CONNECT ends, so its time is not theirs and what they use cannot be freed in
the hook. `ConnectEnd` has the `Pattern` once a rule has matched, and
the `SocketID` once the namespace exists. Its error matches `ErrUnknownNamespace` for every CONNECT that
ended before a rule had matched, for example with `context.DeadlineExceeded` too, and for one that found
`DynamicNamespace.Max` reached. When `Setup` or the `AdapterFactory` failed, it is their error. No hook
reports the creation or the removal of a namespace; an [observer](ADMIN_UI.md#snapshot-and-live-updates) gets
both.

**Events.** The first event of a socket and its `Disconnect` follow the return of `ConnectEnd`. An
event that is discarded has the result `closed`, `ErrSocketClosed` and a name cut to 256 bytes. An
event that arrives before the CONNECT ack or after the end of the socket is dropped with the record
`socketio: packet dropped`, without a hook. The one that overflows the handler queue and closes the
session has no hook either.

**Emits.** An event whose arguments cannot be encoded by `Event` or `AckEvent` has no hook: the
caller gets the error. One that `SendPacket` or `RequestAck` refuses as invalid or too large has
its `Emit`, or its `EmitStart` and `EmitEnd`. A method of a nil or zero `Socket` calls no hook.

**Volatile emits.** What is sent through `Socket.Volatile` or `BroadcastOperator.Volatile` has the
hooks of any other emit or broadcast. When it is dropped, `MessageQueued` is not called for that
socket: an `Emit` without a `MessageQueued` and without an error is a drop. `EmitEnd` gets an error
that matches `ErrVolatileDropped`, and the recipients of `BroadcastEnd` do not include the socket. No
hook and no record says that a volatile event was dropped, or that an emit was volatile.

**Adapters.** The in-memory adapter has no broker and calls no `Adapter` hook. An adapter of another
module calls the four through `Namespace.Hooks`, whose fields are all set and which include the
records of the server. It delivers with `LocalSockets.Deliver`, which calls `MessageQueued` for each
socket, not `Emit`, and with the context that it gets. For a volatile broadcast it delivers with
`VolatileDeliverer.DeliverVolatile`, which calls it for the messages that were queued.

**Goroutines.** The hooks run under no lock of the server and not on the goroutine that reads the
connection, so a slow one delays no heartbeat; the exception is `WriteBufferFull`, whose session
has ended.

| Hooks | Goroutine |
| --- | --- |
| `ConnectStart`, `ConnectEnd` | that of the CONNECT, which also runs the middleware and `OnConnect`; for a refused CONNECT one of its own |
| `EventStart`, `EventEnd`, `Disconnect` | the one that runs the handlers of the socket, one event after another |
| `Emit`, `MessageQueued`, `EmitStart`, `EmitEnd`, `BroadcastStart`, `BroadcastEnd` | the caller, or that on which an adapter delivers |
| `WriteBufferFull` | the one whose packet did not fit |

A log handler can still run on the reader; the documentation of package `logger` names the cases.

A slow hook holds what a slow callback in its place would: `ConnectStart` and `ConnectEnd` a slot of
`Options.MaxConcurrentConnects`, `EventStart` and `EventEnd` the handler queue of the socket. When the
hooks of more than 64 refused CONNECTs of a session run at the same time, or those of more than 64
ended sockets, the session ends with `handler queue full`. Only a hook that has started and not
returned counts, so hooks that return at once end no session, however much a client sends in one go.
The records that the server writes on these goroutines count as a part of the hooks, because the
server chains them behind `Options.Hooks`: `socketio: namespace connect` of a refused CONNECT when
`Options.Hooks` is set, and `socketio: disconnect` when `Options.Hooks` or `OnDisconnect` is set. Both
are DEBUG. A log handler that takes time at that level, such as one that writes to a file, can thus end
the session of a client that leaves more than 64 namespaces in one request, or sends as many CONNECTs
that the server refuses. With neither `Options.Hooks` nor `OnDisconnect` the records do not count.

**The end of the server.** A nil error of `Server.Shutdown` means that the hooks of the connections
have returned: every `HandshakeStart` has had its `HandshakeEnd`, every `SessionOpen` its
`SessionClose`, every `UpgradeStart` its `UpgradeEnd`, every `ConnectStart` its `ConnectEnd` and
`Disconnect`, every `EventStart` its `EventEnd`, and a `WriteBufferFull` is over. An exporter can be
shut down then.

One rule gives this for the Engine.IO hooks and their records, with and without
`Options.Engine.Hooks`. Engine.IO counts each request that would open a session and finds its
server open, from that moment until the request has returned, and each session, from its creation
until its `SessionClose` hook and the record of its close have returned. `Shutdown` closes the
Engine.IO server and waits until that count is zero. A handshake is therefore either refused with
503 or one that `Shutdown` waits for, with the session that it opens and that the server closes at
once: there is no moment between the two. The `RequestChecker` and the `ConnInitor` of a handshake
run in its request, so `Shutdown` waits for them too, and not for the `RequestChecker` of a request
of an open session, which is not in the count. The count is left in deferred calls: a hook, a
log handler, a `RequestChecker` or a `ConnInitor` that panics or ends its goroutine with
`runtime.Goexit` holds no later `Shutdown`. Engine.IO reports the close of a session whose upgrade
is in progress after `UpgradeEnd`. A client cannot hold that for long: the upgrade ends when its
session is closed, or, when the client does not read the answer to its probe, when the upgrade
window (`Engine.UpgradeTimeout`) or `Engine.WriteTimeout` ends and the connection is closed. A
client that does not read the answer to its handshake holds its request, and so `Shutdown`, until
`Engine.WriteTimeout` ends that write, after 10 s by default. A polling response whose
`ResponseWriter` cannot set a write deadline, such as a wrapper without an `Unwrap` method, has no
bound but `ctx` (`polling.Transport.WriteTimeout`). These bounds are the same without
`Options.Engine.Hooks`.

`Shutdown` waits for these hooks as for handlers, until its `ctx` ends, and called from one of them,
from the `RequestChecker` of a handshake, from a `ConnInitor` or from the log handler in one of these records it
returns only then. The exception is a call with a `ctx` that has already ended: it only starts to
close the connections, and a nil error does not say that their hooks have returned.

`Server.Close` has no time bound. It waits for the `SessionClose` hook and the record of the close
of the connections that it closes itself, and for no other hook: those of the sessions that the
server had accepted, and of one that Engine.IO had opened and the server had not accepted yet. It
does not wait for a session whose upgrade is in progress, whose close Engine.IO reports on the
goroutine of the upgrade, nor for a session that opens or that the server accepts while `Close`
runs, which the server closes on another goroutine, nor for a connection that another call is
closing. So a hook can call `Close`. A `Shutdown` that follows waits
for all of them. Both close the connections at the same time, so a slow `SessionClose` hook delays
neither the end of the sockets nor the other connections. `Shutdown` does not wait for

- `PacketRead`, `PacketWrite`, `PingSent`, `PongReceived` and the `RequestRejected` of a request that is
  no handshake. The exception is a packet that the goroutine of an opening or of an upgrade
  reports, such as OPEN or the probe: `Shutdown` waits for that goroutine, so a hook that blocks
  there holds it until its `ctx` ends;
- a handshake that comes after `Shutdown` began and is refused with 503, however long its hooks and
  records take. `http.Server.Shutdown`, called after it, waits for the requests;
- the hooks that the application or an adapter calls on a goroutine of its own: those of an emit or a
  broadcast outside of a handler, and those of an adapter.

**What a hook may do.** It can call the server and its sockets, for example `Socket.Rooms`,
`Socket.Disconnect` or `Event.Emit`, which calls the hooks again. `Event.Emit` only queues, so it is
no write to a session in the sense of [the Engine.IO hooks](#engineio-hooks) and permitted there
too. A hook must return soon. It must not wait for a packet of the client, and must not panic: the
server recovers no panic.

**Context.** A Start hook must not return nil. The context of a socket ends with it, so a hook that
writes to a store with the context that it gets uses `context.WithoutCancel`. The middleware and `OnConnect` get the values of the
context that `ConnectStart` returned, and the handler of an event, with `OnRaw` and `OnError`, those of
`EventStart`, without its deadline or cancellation: the `ctx` of a handler ends with its socket and not
before. `Socket.Context` and `OnDisconnect` have the values of the session only. The wait of
`EmitWithAck` and `RequestAck` ends with the context of the caller, whatever `EmitStart` returned; an
adapter gets the context that `BroadcastStart` returned, with its deadline.

**Metadata.** What a hook gets is borrowed for the call: copy what you keep, the room lists above
all. A client chooses the names of the events that it sends and of the namespace of a CONNECT, and
such a name can be as long as `Options.MaxEventBytes` permits. A CONNECT without the comma behind the
name, such as `0/admin{"token":"T"}`, asks for a namespace that does not exist and whose name has the
payload in it: the hooks and the records have such a name up to the first brace, here `/admin{...`, in
the text that the server gives an error too. What the error of `Setup` or of the `AdapterFactory` says
is not changed, so leave the name out of it. The name of a namespace that a rule has created is whole
there: `Match` has accepted it.
An error can quote the payload of a client: that of a payload that does not decode, whose value the
records leave out, and the `AckError` with which a client answered `EmitWithAck`. Its code and message are
text of the client, and the records have them.

**Cardinality.** `SID`, `SocketID` and `AckID` have no place in the attributes of a metric. Neither
has the name of an event for which `HandlerFound` is false, nor the namespace of a `ConnectEnd`
whose error matches `ErrUnknownNamespace`: a client has chosen them. `WriteBufferFull` has an empty
`Namespace` in place of such a one. Clients choose the names of the namespaces that a rule creates too:
when `Pattern` of a `SocketInfo`, `BroadcastInfo` or `AdapterMessage` is not empty, a metric has it in
place of `Namespace`. An adapter copies it from `Namespace.Pattern`. The results, the reasons and the kinds below have few values.

**Order.** `ChainHooks` runs the Start hooks from left to right and all others from right to left,
as that of Engine.IO, and the server chains `LoggingHooks` of its logger behind `Options.Hooks`
itself.

A hook is no error handler: the failure of an event that `EventEnd` gets still goes to
`Namespace.OnError` or, without that, to the log at WARN.

### Results

`EventResult.Result` is one of the `EventResult...` constants.

| Result | When |
| --- | --- |
| `ok` | the handler or `OnRaw` returned nil |
| `error` | it returned an error or ended its goroutine, or its result cannot be sent |
| `no_handler` | no handler is registered for the name and there is no `OnRaw` |
| `decode_error` | the payload does not decode into the type of the event |
| `closed` | the socket ended before the event started |

`EventResult.AckQueued` tells whether an answer to the client was queued when the handler had
returned; one that `OnRaw` gives later with `RawEvent.Ack` is not in it. An event that `OnRaw` handles
has `HandlerFound` false and the result of `OnRaw`.

A CONNECT has the error nil, `ConnectResultOK`; `ErrUnknownNamespace`,
`ConnectResultUnknownNamespace` (`unknown_namespace`), for a namespace that neither the application
nor a rule has created; or another one, `ConnectResultError`. An `EmitWithAck` has these results, the
`AckResult...` constants:

| Result | Error of `EmitEnd` |
| --- | --- |
| `ok` | nil |
| `timeout` | matches `ErrAckTimeout` or `context.DeadlineExceeded` |
| `closed` | matches `ErrSocketClosed` |
| `canceled` | matches `context.Canceled` |
| `error` | any other: the client answered with a failure, or the event was not queued, a volatile one that was dropped (`ErrVolatileDropped`) included |

When the context of the caller is that of the socket, the end of the socket gives `closed` or
`canceled`.

`AdapterMessage.Kind` is `broadcast`, `request` or `response`, the `AdapterMessage...` constants. A
message to or from a broker has the result `ok` or `error`, the `AdapterResult...` constants.

### Disconnect reasons

`Disconnect` and `Namespace.OnDisconnect` get one of the `DisconnectReason...` constants:
`transport close`, `transport error`, `ping timeout`, `parse error`, `server shutting down`,
`client namespace disconnect`, `server namespace disconnect`, `connect timeout`,
`write buffer full` or `handler queue full`. The first five are also reasons of Engine.IO. The table
in [ROADMAP](ROADMAP.md#23-socketio-v5-and-the-generic-api), *Disconnect reasons*, has their causes. A
socket whose `Disconnect` is called never has `connect timeout`: it had no CONNECT ack.
`forced close`, or a reason of the application, comes only from code that closes the
`engineio.Conn` of a session itself.

## Previews of payloads

`PacketInfo.Bytes` is always the size of the payload, without the packet type and before base64.
`PacketInfo.Preview` is empty unless all of this holds:

- `Options.PayloadPreviewBytes`, 0 to 256, is above 0;
- `Options.PayloadRedactor` is set;
- somebody can use it when the session opens: `Options.Hooks` has a hook for packets of that
  direction, or the logger of the server is enabled for TRACE. A `PacketRead` or `PacketWrite` of
  `LoggingHooks` in `Options.Hooks` counts as a hook, whatever the level of its logger.

TRACE alone turns no preview on. Without one a record has of a payload the names of namespaces and
events, the text of an acknowledgement failure ([Records](#records)) and what an error of the
application says.

The redactor gets the whole payload with the session ID, the direction and the packet type, and
returns what may be shown; the server cuts that at `PayloadPreviewBytes`. When it returns nothing,
`Preview` is empty and `Bytes` still true. While previews are on for a session, it is called for
every packet, in the order of the packets of that session and direction and one at a time, so that it
can keep state by session and direction. It must not modify the payload or keep it. After a panic
the hooks and the record do not get the packet.

### Previews of a Socket.IO server

A server of package `socketio` has a redactor of its own, so `Options.Engine.PayloadPreviewBytes`
above 0 is enough to turn previews on. It shows the payload of every packet, the arguments of the
events included, except:

- the CONNECT of a client that has more than the name of its namespace and the comma behind it: the
  rest is its credentials;
- in both directions, every packet of a namespace in `Options.PreviewExclude`, whoever has created it.
  The list has names and no `Pattern` of a rule: the namespaces of a rule whose names are not known
  before are left out by an `Options.Engine.PayloadRedactor` that returns nothing for them;
- an envelope whose namespace cannot be told because its header is malformed or has no comma
  behind the name, or whose name has a brace, as in the answer to a CONNECT without that comma;
- an attachment whose envelope is not shown. It is a packet of its own without a namespace and goes
  with the last envelope of its session and direction.

`Options.Normalize` and `NewServer` refuse a name in `PreviewExclude` that no namespace can have;
`admin` and `/admin` are the same name. An `Options.Engine.PayloadRedactor` of the application gets
every packet, also those above, and what it returns for them is dropped. It can therefore show less
than the server would, and not more. The list has no effect on the names of events, which the
Socket.IO hooks and records have.

The redactor keeps one bit for each direction of an open session and frees it with `SessionClose`.

## Records

`LoggingHooks` writes these records; every server has them for its logger. All have the context of
the hook, so that a handler can add the trace of the application. A failed operation adds `err`.

| Message | Level | Keys |
| --- | --- | --- |
| `engineio: handshake start` | TRACE | `transport`, `remote_addr` |
| `engineio: handshake end` | TRACE | `sid`, `transport`, `remote_addr`, `result`, `duration`, `err` |
| `engineio: request rejected` | see above | `transport`, `remote_addr`, `reason`, `sid`, `err` |
| `engineio: session open` | DEBUG | `sid`, `transport`, `remote_addr` |
| `engineio: session close` | DEBUG | `sid`, `transport`, `reason`, `duration`, `err` |
| `engineio: upgrade start` | DEBUG | `sid`, `from`, `to` |
| `engineio: upgrade end` | DEBUG | `sid`, `from`, `to`, `err` |
| `engineio: packet` | TRACE | `sid`, `dir`, `pkt_type`, `frame`, `bytes`, `payload` |
| `engineio: ping` | TRACE | `sid` |
| `engineio: pong` | TRACE | `sid`, `rtt` |
| `socketio: namespace connect start` | TRACE | `sid`, `nsp` |
| `socketio: namespace connect` | DEBUG | `sid`, `nsp`, `duration`, `err` |
| `socketio: disconnect` | DEBUG | `sid`, `nsp`, `reason`, `duration` |
| `socketio: event start` | TRACE | `sid`, `nsp`, `event`, `ack_id`, `handler_found` |
| `socketio: event` | TRACE | `sid`, `nsp`, `event`, `ack_id`, `handler_found`, `result`, `duration`, `err` |
| `socketio: emit` | TRACE | `sid`, `nsp`, `event`, `ack_id` |
| `socketio: message queued` | TRACE | `sid`, `nsp`, `event` |
| `socketio: ack` | TRACE | `sid`, `nsp`, `event`, `ack_id`, `dir`, `rtt`, `err` |
| `socketio: broadcast start` | TRACE | `nsp`, `event`, `rooms`, `except`, `local` |
| `socketio: broadcast` | TRACE | `nsp`, `event`, `rooms`, `except`, `local`, `recipients`, `published`, `err` |
| `socketio: unhandled error` | WARN | `sid`, `nsp`, `err` |
| `socketio: adapter publish start` | TRACE | `nsp`, `kind`, `bytes` |
| `socketio: adapter publish end` | TRACE | `nsp`, `kind`, `bytes`, `duration`, `err` |
| `socketio: adapter receive start` | TRACE | `nsp`, `kind`, `bytes` |
| `socketio: adapter receive end` | TRACE | `nsp`, `kind`, `bytes`, `duration`, `err` |

`transport` in `handshake start` and `request rejected` is the name in the request. `dir` is `in` or
`out`, seen from the server, `frame` is `text` or `binary`, and `payload` is the preview, present
only when there is one. The other records of the engineio packages name with `err` a failure of one
step, such as a connection that does not close, and most of these have no hook. Some repeat the failure
that the record of a hook has too, so do not count them:

- `engineio: unsupported content type` and `engineio: post payload failed` before the `request rejected`
  of the same POST;
- `engineio: upgrade probe failed`, `engineio: close writer failed` when the answer to the probe cannot
  be written, and `engineio: close reader failed` when the reader of a packet of the upgrade cannot be
  closed, before an `upgrade end`, whose `err` is that failure unless the upgrade timed out, the session
  closed or the packet was not the expected one;
- `engineio: poll response failed after it was started`, for a poll whose packets are lost, beside the
  `session close`, or, when it held `OPEN`, beside the `request rejected` and the `handshake end`.

`engineio: upgrade noop failed` is no fault: a `NOOP` that waits for a poll when `UPGRADE` arrives or the
session closes ends so. These records are at DEBUG, except `engineio: close reader failed` of a client, at
WARN when its `Dial` cannot close the reader of the `OPEN` packet. On the server they have the context of
the request, session or upgrade. A record of a client has `context.Background()`.

`LoggingHooks` of Socket.IO writes `emit` for `Emit` and `EmitStart`, and only the second has an
`ack_id`; `ack` with `dir` `in` for `EmitEnd`, also when no acknowledgement came, which `err` then
tells, and with `dir` `out` for an `EventEnd` with `AckQueued`; and `unhandled error` for
`WriteBufferFull`, with `nsp` when the namespace exists. An event has `ack_id` when the client asked
for an acknowledgement. `rooms` and `except` are names separated by commas, present when there are
any. A name of a namespace or an event is cut to 256 bytes. The `err` of a payload that does not decode
has its position and Go type and no value of it. When a client answers `EmitWithAck` with a failure,
`err` has the code and the message that it chose: in `ack`, and, when the handler of an event returns
that error, in `event` and in `handler error`, which is at WARN by default. `namespace connect` has in `err` why a client was
rejected, also when a middleware or `OnConnect` did it.

The server writes these without a hook: `socketio: unhandled error` at WARN for the other failures
that no caller gets, `socketio: handler error` at WARN for the error of an event handler, both at
DEBUG when `Namespace.OnError` gets the error, `socketio: packet dropped` and
`socketio: session close failed` at DEBUG.

`socketio: unhandled error` without a hook is also the record of a CONNECT that a rule refused: `err` is
`Invalid namespace`, that with the number of children at a reached `Max`, or the error of `Setup` or of
the `AdapterFactory`, which the client does not get. For a namespace that a rule creates, a failure of
`Setup` or of the factory has at least one such record, unless the server was shutting down by then. A
panic there has none: it ends the process, and the server calls no log handler and no hook for it. The
error of a namespace that the application creates goes to the callers of `Server.Namespace`, also when a
CONNECT waits for it, which has a record only when it is refused for that. The record has no `sid` when no
CONNECT is refused for the failure, because each one that waited has ended for another reason, and when
the adapter of a removed namespace could not be closed. A CONNECT that `ConnectTimeout` ended has only
the `err` of `namespace connect`.

### Records of the Go client

The client, package `client`, has no hooks. It writes these records to the logger of `WithLogger`, each
with `sid`, the Engine.IO session ID that the server has too, and with `nsp` when the namespace is known:

| Message | Level | More keys | When |
| --- | --- | --- | --- |
| `socketio: handler error` | WARN, DEBUG with `OnError` | `event`, `err` | the handler of an event returned an error |
| `socketio: unhandled error` | WARN, DEBUG with `OnError` | `err` | an event has no handler or does not decode, its result cannot be sent, or `OnConnect` returned an error |
| `socketio: unhandled error` | WARN, DEBUG with `OnError` or when a call of `Connect` returns it | `err`, without the payload | a payload of `Socket.SetAuth` cannot be sent, so the CONNECT is not |
| `socketio: unhandled error` | WARN, DEBUG with `OnError` or when a call of `Connect` returns it | `err`, the message without the data | the server rejected the namespace |
| `socketio: unhandled error` | WARN | `err` | the client ended the session: a malformed packet, a full queue, a message that the transport refuses; or the server sent DISCONNECT in place of the ack of a reconnection |
| `socketio: packet dropped` | DEBUG | `type` | a packet that nobody waits for, such as a late acknowledgement, or a CONNECT_ERROR for a namespace that `Socket.Disconnect` has ended |

"With `OnError`" means that the callback of `Client.OnError` or, for another namespace, of `Socket.OnError`
gets the error. A volatile message that is dropped has no record. A dial that fails is an
`engineio: transport dial failed` with `transport` and `err`: at DEBUG for the last transport of the list
that was tried, whose error `Connect` or `OnReconnectError` gets, and at WARN for one before it. The start and the end of a connection
have no record; `OnConnect` and `OnDisconnect` tell them.

The record of a session that the client ended is written after that end: `OnDisconnect` can run before
it, and `Close` does not wait for it. A rejection whose callbacks have not started when the server
answers the next attempt, with an acknowledgement or another rejection, has neither a call of `OnError`
nor a record.

No record has the payload of `WithAuth` or `Socket.SetAuth`, a header, the user information or the query of the address, a value of
an event or of an acknowledgement, or the data of a rejection. What the texts of the server can bring into
`err` is in the documentation of package `logger`.

## OpenTelemetry

The module `github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2`, package `otelsocketio`, has the
hooks for traces and metrics; its [README](../v2/contrib/otel/README.md) shows how to install them,
and [_examples/observability](../v2/_examples/observability/README.md) runs them with a collector,
Jaeger and Prometheus metrics.
The v2 module itself does not depend on OpenTelemetry.

`NewHooks` returns the hooks of both layers for one server. The options select the providers and
the propagator, whose defaults are the global ones at the time of the call, and turn the traces or
the metrics off. Without metrics the bridge has no `PacketRead` and `PacketWrite`, so that it does
not make the server call a `PayloadRedactor`.

### Traces

A handshake is a child of the current span of its request, for example that of a middleware, and
otherwise of the trace in its headers. A session outlives the handshake, so the other operations
that a client starts begin a trace of their own, with a link to the span of the handshake. The
context of a session, and so `Socket.Context`, has no current span: a span that the application
starts with it begins a trace too. The context of an event handler has the span of the event.

| Span | Kind | Parent or link | Attributes |
| --- | --- | --- | --- |
| `engineio.handshake` | server | child of the span or headers of the request | `http.request.method`, `transport`, `remote_addr`, `result`, `sid` when there is one |
| `engineio.upgrade` | internal | link | `sid`, `from`, `to` |
| `socketio.connect {nsp}` | server | link | `sid`, `nsp`, `socket_id` when there is one |
| `socketio.event {nsp} {event}` | consumer | link | `sid`, `socket_id`, `nsp`, `event`, `handler_found`, `result`, `ack_id` when the client asked for an acknowledgement |
| `socketio.emit {nsp} {event}` | producer | child of the caller; only for an emit with acknowledgement | `sid`, `socket_id`, `nsp`, `event`, `ack_id`, `result` |
| `socketio.broadcast {nsp} {event}` | producer | child of the caller | `nsp`, `event`, `rooms.count`, `except.count`, `local`, `recipients`, `published` |
| `socketio.adapter.publish {nsp}` | producer | child of the broadcast | `nsp`, `kind`, `bytes` |
| `socketio.adapter.receive {nsp}` | consumer | none: a message of a broker carries no trace | `nsp`, `kind`, `bytes` |

A span whose operation failed has the status `Error` and its text in the attribute `error`; an event
or a handshake with another result than `ok` and no error has that result there. Names and texts are
cut at 1024 bytes, an unknown request method is `_OTHER`. The attributes are set after the start,
except `http.request.method`, so a sampler sees only the name of a span.

A span has the names and the error texts that a client chose. A client also chooses the trace
headers of its handshake: a sampler that follows the parent samples what the client wants
sampled. `WithPropagators` with an empty composite propagator ignores the headers.

### Metrics

| Instrument | Kind, unit | Attributes |
| --- | --- | --- |
| `engineio.handshakes` | counter | `transport`, `result` |
| `engineio.handshake.duration` | histogram, s | `transport`, `result` |
| `engineio.sessions` | up-down counter | `transport`; an upgrade moves the session |
| `engineio.session.duration` | histogram, s | `transport` at the end, `reason` |
| `engineio.upgrades` | counter | `from`, `to`, `result` |
| `engineio.packets` | counter | `direction` (`in`, `out`), `type`, `transport` |
| `engineio.packet.size` | histogram, By | `direction`, `transport` |
| `engineio.ping.rtt` | histogram, s | `transport` |
| `socketio.sockets` | up-down counter | `nsp` |
| `socketio.connects` | counter | `nsp`, `result` (`ok`, `error`, `unknown_namespace`) |
| `socketio.socket.duration` | histogram, s | `nsp`, `reason` |
| `socketio.events.received` | counter | `nsp`, `event`, `result` (`ok`, `error`, `no_handler`, `decode_error`, `closed`) |
| `socketio.event.duration` | histogram, s | `nsp`, `event` |
| `socketio.events.sent` | counter | `nsp`, `event`; one for each local socket that an event was queued for |
| `socketio.acks.pending` | up-down counter | `nsp` |
| `socketio.ack.rtt` | histogram, s | `nsp`, `event`, `result` (`ok`, `timeout`, `closed`, `canceled`, `error`) |
| `socketio.broadcasts` | counter | `nsp`, `local` |
| `socketio.broadcast.recipients` | histogram, {socket} | `nsp`; the sockets of this server |
| `socketio.write_buffer.overflows` | counter | `nsp` |
| `socketio.adapter.messages` | counter | `nsp`, `direction`, `kind` (`broadcast`, `request`, `response`), `result` (`ok`, `error`) |
| `socketio.adapter.message.size` | histogram, By | `nsp`, `direction` |

The histograms have bucket boundaries for their unit, which a view of the application can replace.
A Prometheus exporter writes `_` for `.` and adds the unit, and `_total` for a counter.

No attribute has a session ID, an address or a name that a client chose. The value is `_unknown`
for:

- `event` of a received event without a registered handler, also when `OnRaw` handles it;
- `event` of a sent event after the first 200 names, or longer than 256 bytes. The application
  chooses these names, but can build them from its data;
- `nsp` of a CONNECT to a namespace that does not exist, also when its answer overflows the queue, of
  one that ended before a rule of `Server.NamespaceFunc` had matched, and of one at a reached `Max`;
- `transport` of a handshake that named no transport of the server;
- `reason` when the application closed the session with a reason of its own.

`nsp` of a namespace that a rule has created is `DynamicNamespace.Pattern`, one value for all of them.
The spans have the name.

`WithEventAllowList` replaces the two rules for `event`: the names in the list are kept, all
others are `_unknown`.

### Trace IDs in log records

`NewSlogHandler` wraps the handler of a logger. A record gets `trace_id` and `span_id` of the current
span of its context, outside the groups of the logger. A record of a session without a current span,
such as `engineio: packet` or `engineio: session close`, gets those of the handshake. The records of the
start and the end of an operation have the IDs of its span, because the server chains its records
behind `Options.Hooks`. A record of a request for an open session, such as `engineio: request rejected`
with the reason `post`, has the context of that request, and so IDs only when a middleware put a span
there; its `sid` leads to the records of the session.
