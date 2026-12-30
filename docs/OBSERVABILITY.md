# Observability of v2

How an application watches a server of the v2 module: the hooks, the records and the previews of
payloads. This file owns their contract, the results and reasons, and the keys of the records.
The [`logger` package documentation](../v2/logger/logger.go) owns the level control
(`SOCKETIO_LOG_LEVEL`), the goroutines of a log handler and the rules on what a record can hold.
Signatures are in [API.md](API.md).

The server calls the Engine.IO hooks only. Those of Socket.IO, for which the
[OpenTelemetry](#opentelemetry) module is ready, come with roadmap stage 2.4S
([ROADMAP.md](ROADMAP.md#24-observability)).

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
| `RequestRejected` | for each request answered with an error and each handshake that failed, unless the session was closed after `OPEN` was written or code of the application panicked; a handshake has its `HandshakeEnd` after it | of `HandshakeStart` for a handshake, of the request otherwise |
| `SessionOpen` | after a `HandshakeEnd` with `ok`, before `Accept` returns the session | of the session |
| `SessionClose` | once for each `SessionOpen`, with the reason, the error of a `transport error` and the time since the open | of the session |
| `UpgradeStart` | for an upgrade that the session can make, before the transport accepts the request | of the session |
| `UpgradeEnd` | once for each `UpgradeStart`; a nil error means that the session is on the new transport | that `UpgradeStart` returned |
| `PacketRead` | for each packet that the session takes from a body or message that is valid as a whole, control packets included; a packet that ends the session, `CLOSE` or `PING`, is the last one, and the rest of its body is dropped, as is what the application has not read when it closes the session | of the session |
| `PacketWrite` | for each packet that is given to the network, also when that write fails; not for a message that the transport refuses, such as invalid UTF-8 or one over the limit | of the session |
| `PingSent` | after a `PING` has been written | of the session |
| `PongReceived` | for a `PONG` that answers a `PING`, with the time since that write | of the session |

A request that names a session is no handshake: its failure is a `RequestRejected` only, and one
that is no possible upgrade (`bad upgrade`) has no `UpgradeStart`.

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
then hands over.

The goroutines of the heartbeat and of an upgrade wait for no other goroutine's calls. Each time
one of them has a packet it makes at most two calls of a packet hook, its own included, and none
for a packet that a writer or the reader waits for. The control packets that the session itself
writes have no goroutine that waits for them: `OPEN`, a `PING` for each ping interval, the `PONG`
and the `NOOP`s of an upgrade, and the `NOOP` or `CLOSE` that answers a poll of a paused or closed
connection. They wait behind a slow `PacketWrite`, one for each of these events, and a goroutine
that the library starts reports those that are left when the others have made their calls. Once
the session is closed nobody waits, and the packets that are left are reported in the same way.
While a hook holds the heartbeat goroutine (`PingSent`, `PacketWrite` of a `PING`), the session
sends no other `PING`.

**Panics.** The server recovers no panic of a hook or of the redactor. On a request goroutine
net/http does; on another one the panic ends the process. The operation whose start hook panics has
no end hook. A packet whose redactor or hook panics is not reported again; the packets that waited
behind it are reported with the next packet of that session and direction. A handshake or an upgrade in which other application code panics, such as the
`RequestChecker`, `ConnInitor` or the transport, ends with the error `panic in application code`.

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
| `closed` | the session was closed, by the application or the server, before it was open |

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
| `bad upgrade` | the session cannot make this upgrade: it is on that transport or a later one, or an upgrade runs | WARN |
| `bad method` | a polling request with another method than `GET`, `POST` and `OPTIONS` | WARN |
| `flush` | a poll that overlaps another one, or that fails because the deadline of the application for writes has passed | WARN |
| `flush again` | a later poll with that failure, or one after the close | DEBUG |
| `content type` | a POST without a polling content type | DEBUG |
| `too large` | a POST over `MaxPayload` | DEBUG |
| `post` | a POST whose body cannot be read or decoded, that overlaps another one, or whose session ends | DEBUG |

## Previews of payloads

`PacketInfo.Bytes` is always the size of the payload, without the packet type and before base64.
`PacketInfo.Preview` is empty unless all of this holds:

- `Options.PayloadPreviewBytes`, 0 to 256, is above 0;
- `Options.PayloadRedactor` is set;
- somebody can use it when the session opens: `Options.Hooks` has a hook for packets of that
  direction, or the logger of the server is enabled for TRACE. A `PacketRead` or `PacketWrite` of
  `LoggingHooks` in `Options.Hooks` counts as a hook, whatever the level of its logger.

TRACE alone never puts a payload into a record.

The redactor gets the whole payload with the session ID, the direction and the packet type, and
returns what may be shown; the server cuts that at `PayloadPreviewBytes`. When it returns nothing,
`Preview` is empty and `Bytes` still true. While previews are on for a session, it is called for
every packet, in the order of the packets of that session and direction and one at a time, so that it
can keep state by session and direction. It must not modify the payload or keep it. After a panic
the hooks and the record do not get the packet.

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

`transport` in `handshake start` and `request rejected` is the name in the request. `dir` is `in` or
`out`, seen from the server, `frame` is `text` or `binary`, and `payload` is the preview, present
only when there is one. The other records of the engineio packages name a failure with `err` that no
hook has, such as a connection that does not close. They are at DEBUG, except
`engineio: close reader failed` of a client, at WARN when its `Dial` cannot close the reader of the
`OPEN` packet. On the server they have the context of the request, session or upgrade. A record of
a client has `context.Background()`.

## OpenTelemetry

The module `github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2`, package `otelsocketio`, has the
hooks for traces and metrics; its [README](../v2/contrib/otel/README.md) shows how to install them.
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
with another result than `ok` and no error has that result there. Names and texts are cut at 1024
bytes, an unknown request method is `_OTHER`. The attributes are set after the start, except
`http.request.method`, so a sampler sees only the name of a span.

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
- `nsp` of a CONNECT to a namespace that does not exist;
- `transport` of a handshake that named no transport of the server;
- `reason` when the application closed the session with a reason of its own.

`WithEventAllowList` replaces the two rules for `event`: the names in the list are kept, all
others are `_unknown`.

### Trace IDs in log records

`NewSlogHandler` wraps the handler of a logger. A record gets `trace_id` and `span_id` of the current
span of its context, outside the groups of the logger. A record of a session without a current span,
such as `engineio: packet` or `engineio: session close`, gets those of the handshake. The records of the
start and the end of an operation have the IDs of its span, because the server chains its records
behind `Options.Hooks`.
