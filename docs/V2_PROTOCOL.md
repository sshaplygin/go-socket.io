# V2 protocol implementation

These notes concern the independent `v2/` module. [Not implemented](#not-implemented) lists what the
module leaves out.

## Implemented: Engine.IO protocol v4

Package `v2/engineio`, the v2 module. The root `engineio` package of the v1 module is
described in [PROTOCOL.md](PROTOCOL.md#engineio-protocol-v3).

- Query parameter `EIO` must be `4`. It is
  checked before the transport; a missing or other value is HTTP 400 with error code 5. The
  Go dialer (`engineio/client`) sends `EIO=4`, replacing any value in the URL. Its
  `Dialer.HandshakeTimeout` (default 10 s) bounds each transport tried, from the dial to the
  `OPEN` packet. When it expires, the attempt fails with an error that wraps
  `os.ErrDeadlineExceeded`; a shorter bound of the transport, such as
  `websocket.Transport.HandshakeTimeout` or the polling `http.Client` timeout, fails it with
  the transport's own error. A context that ends during `Dialer.DialContext` ends the dial at once,
  in whatever step it is, and no further transport is tried. A connection that opens nevertheless is
  closed, on polling with a `CLOSE` packet when the client has read its `OPEN`; when the end comes
  between the answer of the server and that, the session lives there until its ping timeout. The Node client has no handshake bound of its own: `engine.io-client`
  6.6.9, the version pinned in `v2/engineio/payload/testdata/reference`, passes no handshake
  timeout to `ws`, and its XHR polling sets `requestTimeout` on a request only when that
  option is given, which it is not by default.
- Transports: `polling` (XHR only; the `j` JSONP parameter and the `b64` parameter are
  ignored, as in Engine.IO v4) and `websocket` (`gobwas/ws`). Order and upgrade path come from `engineio.Options.Transports`,
  default `[polling, websocket]`.
- Handshake (`OPEN` packet) carries `sid`, `upgrades`, `pingInterval` (default 20 s),
  `pingTimeout` (default 60 s) and `maxPayload`: the POST limit of the polling transport
  (`polling.Transport.MaxPayload`, default 1 MiB), the value the transport enforces. A server
  without a polling transport advertises the message limit of its websocket transport, as the
  single `maxHttpBufferSize` of the Node server bounds both. `engineio.Options.MaxPayload`,
  when positive, sets both limits of the server: a polling POST body in wire bytes and one
  websocket message in data bytes, the units of the Node server. The default is 1 MiB
  (1,048,576 bytes), where Node's `maxHttpBufferSize` is 1e6 bytes. `NewServer` applies it to
  private copies of its polling and websocket transports, so later changes to those structs
  or to `polling.Default.CheckOrigin` do not reach the server. On websocket the limit also
  caps the messages the server writes (see WebSocket framing below).
  A polling session is open once `OPEN` is in the answer to the request that opens it, because no
  other request can name the session before. When that request ends first (its context is done, the
  write fails, `ConnInitor` panics or closes the session), the handshake fails and the session leaves
  the server; no session waits for a first poll without a bound. When the context is done or the
  session has been closed, the answer is HTTP 400 with code 3, on which `engine.io-client` and
  `socket.io-client` report an error at once. A `NOOP` or `CLOSE` would not tell them that: after a `NOOP`
  `engine.io-client` waits for `OPEN` without a bound, after a `CLOSE` it closes with
  `transport close`, and `socket.io-client` waits for its `timeout` (default 20 s) after either. A
  write that fails leaves the client an incomplete answer or none. A panic of `ConnInitor` goes on to
  the caller of `ServeHTTP`; `net/http` then closes the connection without an answer. After `OPEN` the
  ping timeout bounds the session.
- Heartbeat: the server sends `PING` (`2`)
  `pingInterval` after the handshake and `pingInterval` after each `PONG` (`3`), as the Node
  server does, and closes the session with reason `ping timeout` when no `PONG` arrives within
  `pingTimeout` of a `PING`. The first packet other than a `PONG` that the reader takes while the
  `PONG` is due starts `pingTimeout` again, once for each `PING`, as on the Node server. Such a packet
  can be of any type but the client `PING` and `CLOSE`, which end the session; it counts also when the
  `PING` still waits for a poll. The reader takes only complete packets, so one that is not complete
  before the timeout does not count, and neither does one that it has taken before the `PING`. The
  moment is that when `engineio.Conn.NextReader` takes the packet: behind a reader that is held up, a
  packet that has arrived before the `PING` can use up the new start. The switch of an upgrade starts
  `pingTimeout` again too, because `engine.io-client` sends no `PONG` between the answer to its probe
  and `UPGRADE`; the probe itself does not count. A client that never answers therefore loses its
  session within twice `pingTimeout` of a `PING`, or three times when the session is upgraded in that
  time. The Node server stops the timeout at `UPGRADE` and waits for that `PONG` without a bound.
  The new start bounds the server only. `engine.io-client` and the Go client have a timer of their
  own, which no other packet moves: they close `pingInterval + pingTimeout` after the last `PING` that
  they got, or after `OPEN`. The next `PING` leaves `pingInterval` after the `PONG` arrives, so when the
  `PONG` arrives later than `pingTimeout` after its `PING`, such a client is still there for the next one
  only if its `PING` had taken longer to reach it than the next one takes, by more than the `PONG` is
  late: when it had waited for a poll, for the end of an upgrade or behind other data. A `PONG` that is
  late only because of a slow uplink costs the session of these clients, on the Node server too.
  Control packets are processed by the connection's reader, so the heartbeat holds only while the
  application keeps reading; the contract is the godoc of
  `engineio.Conn.NextReader` and [ROADMAP.md](ROADMAP.md#20-generic-api-and-lifecycle-contract)
  (2.0). The transport read deadline is a backstop for reads the ping timeout cannot
  interrupt, such as a polling POST body read: the creation of the session, its opening, each `PING`,
  each new start of the timeout, each `PONG` and the switch of an upgrade set it to
  `pingInterval + pingTimeout` from then, so while a `PONG` is due it expires no earlier than
  `pingInterval` after the ping timeout, however late the `PING` was sent. The first one of a session
  counts from `OPEN`, so the time that `ConnInitor` takes does not shorten it. The body of a polling POST
  that is being received follows the deadline when it moves. A read that fails after it closes the
  session with reason `ping timeout`. Writes are bounded by the write timeout below. A `PONG` counts only as the answer to a `PING` that has been written, and
  once; any other one is ignored. A polling client that sends `PONG`s and never polls gets no
  `PING`, so its session ends with `ping timeout`, where the Node server lets each `PONG`
  extend it: there a `PONG` ends the wait also for a `PING` that the client has not got, and one that
  comes when none is due moves the next `PING` to `pingInterval` after it. A `PING` from the
  client is not answered: it closes the session with reason `transport error` and
  `invalid heartbeat direction`, as on the Node server. The Go client (`engineio/client`)
  sends no `PING`; its `NextReader` answers each `PING` with `PONG`, and when no `PING`
  arrives within `pingInterval + pingTimeout` of the `OPEN` packet or of the last `PING`, it
  closes the connection and `NextReader` fails with an error that starts with `ping timeout`,
  as the Node client closes. `client.SessionState` of its connection gives the first cause of the
  end: `transport close` for a `CLOSE` packet and for a websocket connection that the server ends,
  `ping timeout`, `forced close` for `Close`, and `transport error` for any other failure, a refused
  or failed polling request included.
- Write timeout: the `WriteTimeout` of the transports (default 10 s; a negative transport
  value disables it; `engineio.Options.WriteTimeout`, when positive, replaces it on the
  server) bounds each network write:
  - a websocket message, on both sides, and the pong or close frame that answers the peer's;
  - the 101 response;
  - on the server, a polling response body (a poll or the `ok` of a POST), sent with its
    `Content-Length` and flushed. When the bound passes during the write, or has passed
    before it, the transport sets a write deadline in the past through
    `http.ResponseController`, which fails the write at once, so that a body whose bound
    has passed is not sent; it never sets a later deadline. The deadline of the application's
    `http.Server.WriteTimeout` thus still applies when it is earlier: over HTTP/1.x it
    runs from the end of the request headers, over HTTP/2 from the start of the stream,
    and in both cases it covers the wait of a long poll.

  A deadline set through the connection's `SetWriteDeadline` also applies to these writes,
  and the earliest wins. A step of the system clock does not move it, as on a `net.Conn`. On a polling
  connection one whose `time.Time` has no monotonic reading, such as a date, stays an instant of the
  system clock. When it passes after a waiting poll accepted a packet and before
  the body is written, the packet is not sent, the poll is answered with HTTP 500
  (`write: timeout`) and the session closes with reason `transport error`. The wait for the
  next poll is not a write and `WriteTimeout` does not bound it; the Go polling client's
  requests stay bounded by its `http.Client`. An expired write of a websocket message or
  frame or of a poll response closes the session with reason `transport error`, also when
  a `PING` and other writers are queued behind it; the answer to a close frame is the
  exception (next item). An expired write of the `ok` of a POST, or
  of a poll response that holds only `NOOP`, does not end the session.
  The Node server has no write timeout.
- End of a websocket connection. The first cause gives the reason of the session, on a session
  opened on websocket and after an upgrade:

  | The connection ends because | Reason |
  | --- | --- |
  | the peer sends a valid close frame, whatever its status and also when the answer to it fails or exceeds `WriteTimeout` | `transport close` |
  | a read finds the connection ended or lost: FIN without a close frame, a reset, also inside a frame | `transport close` |
  | a write fails before a read has found the connection lost, or exceeds `WriteTimeout`; the pong that answers a websocket ping included | `transport error` |
  | a frame violates the WebSocket protocol (no mask, a reserved opcode or bit, invalid UTF-8, an invalid close frame), or a message exceeds `MaxPayload` | `transport error` |
  | the client sends an Engine.IO `CLOSE`, on which the server closes the connection at once | `transport close` |
  | the client sends an Engine.IO `PING`, or a message that is not an Engine.IO packet | `transport error` |
  | no `PONG` arrives in time, also while the answer to a close frame waits for a peer that does not read, or a read fails after the read deadline | `ping timeout` |

  A websocket ping frame is answered and does not end the session. The Node server
  (`engine.io` 6.6.13 with `ws` 8.23.4) gives the same reasons, except that it ignores a
  `CLOSE` on websocket until the client drops the connection, a message that is not an
  Engine.IO packet gives `parse error`, a pong that cannot be written gives
  `transport close`, and a close frame that arrives while the server writes gives
  `transport close` or `transport error`, whichever Node notices first.
- Close of a websocket connection by the server or the Go client: a close frame without a status,
  as the Node server sends, then a FIN; the TCP connection stays open for at most one second to
  drain what the peer still sends, because a close with unread data resets the connection, and on
  macOS a peer that is sending can miss the reset. The frame is left out after a write that was
  cut, and a connection that has failed is closed at once. `Close` does not wait for any of it.
- Overlapping polls: one GET waits for packets at a time. A GET that arrives while
  another one waits is answered with HTTP 400 and closes the session with reason
  `transport error` (`overlap from client`), as on the Node server; the body has code 3, where
  that of the Node server is empty. The wait
  ends when the body is handed to the response, so the next GET of a client that has read
  the whole body is admitted even when the handler of the previous GET has not returned
  yet. The Node server likewise releases its poll request when it hands the body to the
  response. A POST that arrives while the server has not answered another one ends the session
  in the same way (`data request overlap from client`), as on the Node server: its packets are
  lost, and a lost `PONG` would leave the session without a heartbeat until `PingTimeout`.
- End of a polling session, as on the Node server: a poll that waits when the session ends is
  answered with HTTP 200 and one last packet, `NOOP` when the client sent `CLOSE` and `CLOSE`
  otherwise (a close by the application, a ping timeout, a malformed POST, an overlapping
  poll). When a deadline set through `SetWriteDeadline` has passed, that poll gets HTTP 500
  instead. A later poll or POST gets HTTP 400 with code 1, but a poll that arrives while the session
  ends can still get that last packet. A client that cancels its waiting
  poll ends the session with reason `transport error` (`poll connection closed prematurely`),
  as does any other cancellation of the request context. A POST received in full before such a
  failure is still delivered, also during an upgrade, unless the session closes before the
  application has read it (the next `PING` closes it); the POST then gets HTTP 400. When the
  deadline of the request context passes, a waiting poll is answered with `NOOP` and the session
  goes on; a middleware that answers the request itself at that deadline, such as
  `http.TimeoutHandler`, sends its own answer instead. A close
  by the application while no poll waits is not announced: the next poll gets code 1, where
  the Node server keeps the session for up to 30 s to answer that poll with `CLOSE`. During an
  upgrade, from the answer to the probe, a cancelled poll does not end the session unless a
  message was being sent on it: `UPGRADE` arrives on another connection, and the server can
  read it after the cancellation. The Node server ends the session in that order.
- Close by the Go polling client: `Close` releases the reader and the writers at once, lets the
  POST in flight finish, then sends `CLOSE` in a POST of its own, as the Node client does, and
  aborts the waiting poll once that POST is answered. It waits at most one second for both
  POSTs. A poll response that arrives with status 200 but is over `MaxPayload`, cut off or
  malformed ends the client with an error; the server still has the session, so the client sends
  it `CLOSE` at once. It sends no `CLOSE` before OPEN, once `NextReader` has read the server's
  `CLOSE`, when a request had failed before `Close`, or when the POST in flight fails: with a
  transport error, a status other than 200 or, for a poll, a wrong content type. A POST that fails
  ends the client after the answer to the poll in flight, for which it waits one second at most, and
  sends nothing of what is written meanwhile; the Node client drops that poll. The Node client
  (`engine.io-client` 6.6.4) also sends `CLOSE` after a response with another status and after a
  dropped connection, and it ignores a wrong content type. A client that disappears without `CLOSE` while no poll
  waits is noticed at the ping timeout.
- Batching: a poll response carries the packets of all writers that wait for it, in the order
  they started to wait. A writer's `Close` returns once the response is written, so one
  goroutine that writes packets one after another with `NextWriter` sends one packet per poll.
  `WriteBatch` of `engineio.BatchWriter`, which the server's connections implement, sends all
  the messages that are ready when the poll arrives in the response to it, in order and with no
  other packet between them, as the Node server sends its queue. The response is not limited:
  a client that limits what it reads, as the Go client does with `MaxPayload`, must allow for
  a whole batch, and one `WriteTimeout` bounds the write of it. A batch that an upgrade
  overtakes moves to the new transport: each message is sent once, on one of the two. On
  websocket each message is a data message of its own.
- Polling payload: packets are
  separated by the record separator `0x1e`; binary packets are base64 behind a `b`
  prefix; every body that this module sends is `text/plain; charset=UTF-8`. As on the Node server,
  a POST may have any `Content-Type`, or none, except `application/octet-stream`, which is HTTP 400
  here also with parameters or capitals; `python-engineio` sends `text/plain` without a charset. The
  body is UTF-8, whatever charset the header names. A POST body is read up to the transport's `MaxPayload` (default 1 MiB,
  `polling.Transport.MaxPayload`) before it is decoded: an announced or actual size over it is
  HTTP 413 and delivers nothing; a malformed body is HTTP 400, delivers nothing and ends
  the session. The next item says how long a body can take. A POST refused for its content type or its size does not end the session: the server goes
  on until the client sends `CLOSE` or the ping timeout, where the Node server ends it at once with
  `transport error`. The server does not limit its responses: a response carries every packet the
  session writers hand over at once. The Go client reads a response (and the open
  response) up to the same `MaxPayload`; a longer one ends the session with
  `payload.ErrTooLarge`, which readers see, and a longer poll response also with `CLOSE`. The client batches its POSTs up to the
  `maxPayload` of the open packet, and up to its `MaxPayload` (default 1 MiB) when the
  open packet carries none, as an older server's does. Sessions are looked up by `sid`; an unknown `sid` is HTTP 400.
- Time of a polling POST body: a body must be complete within `polling.Transport.RequestBodyTimeout` of
  the moment when the server begins to read it, after the head of the request: 30 s by default, the
  `httpRequestBodyTimeout` of the Node server; a negative value means no limit. Otherwise its packets are
  dropped, the POST gets HTTP 408, the server ends the connection, and the session closes with reason
  `transport error` (`http request timeout`), as on the Node server. The differences: the body of the 408
  is that text, where the one of the Node server is empty; on the Node server a value of 0 is a timeout
  of 0 ms and not the default; and a body that an upgrade has overtaken, or whose session has closed, is
  read on here, and gets HTTP 408 when the limit comes first and HTTP 400 when it is complete or the read
  deadline of the session comes first, where the Node server destroys the request at once.

  The heartbeat bounds an upload too: the client cannot send its `PONG` beside it, because a second POST
  ends the session, so the body must be complete before the ping timeout, however steadily it arrives,
  as on the Node server. `MaxPayload` bounds its size. With the limit turned off these two are all that
  bounds a slow upload. The ping timeout ends the session, not the request: the end of a session, for
  whatever reason, does not end the read of a body. The handler of an unfinished body returns after
  `RequestBodyTimeout` or at the read deadline of the session, whichever is first. That deadline does not
  move any more when the session has ended, and is at most `pingInterval` after the ping timeout.
  `http.Server.Shutdown` waits for such a request until then; `http.Server.Close` does not.

  These two bounds replace that of `http.Server.ReadTimeout` while the server reads a body, so a shorter
  `ReadTimeout` does not cut an upload. A POST that is answered before the end of its body, because
  another one is in progress, it is too large, its content type is refused, its session has closed, or
  `UPGRADE` has paused polling, has the earliest of the three: over HTTP/1.1 `net/http` reads up to 256 KiB
  of the rest before the answer leaves, and the connection ends when that is not there in time. A POST that
  no polling session gets, for example with an unknown `sid` or one that has been upgraded, has
  `ReadTimeout` for it, or `pingInterval + pingTimeout` from its refusal when there is no `ReadTimeout`;
  `RequestBodyTimeout` is not for it. `net/http` counts `ReadTimeout` from the start of a request, which a
  session cannot tell: when its own bound and `ReadTimeout` come close together, a POST that a polling
  session refuses can end later than `ReadTimeout` by the time that its head took. Over HTTP/2 the answer
  leaves at once, and a bound ends its own stream only.

  On a transport of the application the server bounds the body of each POST of a session, whether the
  connection serves requests (`http.Handler`) or not: by the read deadline that the session has when the
  POST comes, or by `ReadTimeout` when that is earlier. It does not do so for a connection that serves
  requests and can be paused (`session.Pauser`), which has to bound its requests itself, as polling does.

  A middleware can replace `Request.Body` with one that ends before the request does. The POST is then
  accepted, and the rest of the request has `RequestBodyTimeout` and the read deadline of the session.

  The server cannot tell whether the request is complete behind any middleware that replaces
  `Request.Body`, such as one with `http.MaxBytesReader` or a reader that logs, and for a request with
  `Expect: 100-continue`, to which `net/http` itself gives another body. Such a POST that ends less than a
  second before the earlier of these two bounds gets its answer with `Connection: close` over HTTP/1.1,
  also when it was complete. Its message is delivered and the session goes on; the cost is a new
  connection. Further from the bound nothing changes: with a `RequestBodyTimeout` of 1.5 s a whole POST that
  ends after 0, 300 or 450 ms keeps the connection, and one that ends after 550 or 1400 ms gets HTTP 200
  with `Connection: close`. A `RequestBodyTimeout` or a `pingInterval + pingTimeout` of one second or less puts
  every such POST into that second.

  A GET or OPTIONS request that the server does not refuse has none of these bounds. When it announces a
  body, as a handshake, a poll or a preflight, its answer waits for that body over HTTP/1.1, and only
  `http.Server.ReadTimeout` bounds this. An application that serves untrusted peers should set it. It does
  not end a waiting poll that has no body and, except as the next paragraph says, does not cut an upload.

  All this needs a `ResponseWriter` that supports `SetReadDeadline` through `http.ResponseController`. Behind
  a middleware whose wrapper has no `Unwrap` method, `http.Server.ReadTimeout` stays in force and is the
  only bound, also of an upload that the session would have time for; without it nothing bounds the read.

  `Options.Engine.RequestBodyTimeout`, when positive, changes the limit and needs no list of transports; it
  replaces the value of the transport. Only a negative value of the transport's field turns the limit off.
  A server without the limit, with the other values of `Options.Transports` as they are when it is empty:

  ```go
  socketio.Options{Engine: engineio.Options{Transports: []transport.Transport{
  	&polling.Transport{RequestBodyTimeout: -1},
  	&websocket.Transport{ReadBufferSize: 4 << 10},
  }}}
  ```
- Polling CORS: the polling transport writes `Access-Control-Allow-Origin` only when its
  `CheckOrigin`, or the `polling.Default.CheckOrigin` fallback resolved at `NewServer`, allows
  the request; a nil check allows none. The value is the request's `Origin`, with
  `Access-Control-Allow-Credentials: true`, or `*` without an `Origin`. A preflight also gets
  `Access-Control-Allow-Headers: Content-Type`. With `DisableCORS`, on `polling.Transport` or
  in `engineio.Options`, no polling response carries an `Access-Control-*` header, the
  preflight included, so CORS headers written in front of the server stand. The websocket
  origin decision (`CheckOrigin`, or the same-origin rule when it is nil) does not depend on
  `DisableCORS`. v1 allowed every origin with credentials by default; v2 has no permissive
  default. The v2 default behaves as v1 `engineio.WithCORS(false)`, under which a
  transport `CheckOrigin` still produced the headers for the origins it allowed;
  `DisableCORS` is stricter and writes none.
- WebSocket framing: one packet per data
  message. A text message is the type byte and the data; a binary message is the raw data of
  a MESSAGE packet with no type byte, and the text form `b` + base64 is read as a binary
  MESSAGE. The server hijacks the HTTP/1.1 request (`ws.UpgradeHTTP`); a response writer
  that is not an `http.Hijacker`, as with HTTP/2, is answered with HTTP 501 and logged as
  `engineio: request rejected` with `reason="no hijacker"`. No extension is negotiated, so
  `permessage-deflate` is not supported, and no subprotocol is selected by the server. A
  message is limited to the transport's `MaxPayload` (default 1 MiB,
  `websocket.Transport.MaxPayload`), the fragments of one message together, checked before
  they are buffered. The limit also caps the messages this end writes: a larger packet is not
  sent, its writer's `Close` returns `ErrTooLarge` and the connection stays open. Node's `ws`
  limits received messages only, and the server does not limit polling responses; a server
  limit below the size of the `OPEN` packet (about 110 bytes) keeps websocket sessions from
  opening. The peer is told why it is cut off with a close frame, then the TCP
  connection is half-closed, drained for at most one second and closed (a `Close` by the consumer in between marks the connection closed but leaves the socket to the drain): status 1009 for an oversized message, 1007 for invalid UTF-8 and
  1002 for a framing violation (unmasked client frame, reserved bits or opcode, a stray
  continuation) or an invalid Engine.IO packet (empty text, unknown type byte, malformed
  base64). A valid close frame of the peer is answered with its status, or without one when it has
  none, and closes the connection. An invalid one, such as one with a status that is reserved
  (1005, 1006, 1015), not registered (1016) or above 4999, is answered with 1002. Ping
  and pong control frames, also between fragments, are answered by the transport and are
  not Engine.IO packets. A handshake rejected by the origin check (`CheckOrigin`, by default
  same origin) is HTTP 403. The WebSocket `Proxy` hook supports `http` proxies through
  CONNECT only.
- Upgrade polling → websocket:

```mermaid
sequenceDiagram
client->>server: dial (polling)
server->>client: OPEN
client->>server: dial websocket with sid
client->>server: PING "probe"
server->>client: PONG "probe"
server->>client: NOOP into each poll until UPGRADE
client->>client: pause polling
client->>server: UPGRADE
server->>server: pause old conn (NOOP if a poll is still waiting)
server->>server: switch session to websocket
server->>server: close old conn
```

  Implemented in `session.Session.upgrading`. Polling keeps serving the session until
  `UPGRADE` arrives, as on the Node server: from the probe until `UPGRADE`, a failed upgrade
  or the close of the session, the server answers every poll with `NOOP`, at most one per
  100 ms, so the client's pending poll completes and the client can pause polling; only
  `UPGRADE` pauses polling. The Node server checks every 100 ms whether a poll is pending;
  here a `NOOP` waits for the next poll and answers it at once, the following one comes at
  least 100 ms later. After a failed upgrade a `NOOP` that was already waiting still answers
  the next poll; then the `NOOP`s stop. The probe and `UPGRADE` must both arrive within
  `engineio.Options.UpgradeTimeout` (default 10 s, the `upgradeTimeout` of the Node server)
  of the moment the server accepts the websocket connection: one timer, started then, bounds
  the probe, its answer and `UPGRADE`, and the probe does not extend it. If anything else
  follows the probe or the timer expires, the upgrade fails: the websocket connection is
  closed and the session stays on polling, which was never paused.

  `UPGRADE` switches the session once the application has read the POST bodies that were received in
  full and a poll response in progress is written. If the session closes meanwhile, the upgrade ends
  with it; the ping timeout bounds an application that does not read. A POST whose body is not
  complete when `UPGRADE` arrives is not waited for: its packets are dropped and it gets HTTP 400
  when it ends, or HTTP 408 (*Time of a polling POST body*, above), where the Node server destroys the
  request. `engine.io-client` sends `UPGRADE` only
  after the answers to its POSTs.
  A polling request that the server has begun to serve when `UPGRADE` switches the session never goes to
  the websocket connection. It is refused with HTTP 400 and code 3, as a request after the switch is. If the
  polling connection has begun to serve it, a poll gets a `NOOP`, and a POST whose body the server has not
  begun to read gets HTTP 400; its packets are dropped. The Node server answers a poll that waits when
  `UPGRADE` arrives with `CLOSE` (`1`), unless its check of every 100 ms has answered it with `NOOP` before.
  The request of a handshake whose `ConnInitor` runs until the client has upgraded the session gets HTTP 400
  with code 3 too, from the switch on, because its answer has no `OPEN`. The server reports each of these
  errors like its other rejections, that of the handshake as `bad upgrade`.

  If the session closes during the upgrade (for example on a ping timeout), it ends at once with its
  polling connection and is not switched. The websocket connection is closed with it before the
  answer to the probe. After it, the connection stays open until the client sends `UPGRADE` or
  leaves, or the upgrade timer expires: a client that pauses polling and reads the close of the
  websocket first gives the upgrade up and starts no further poll, so it would notice the end of
  the session at its own ping timeout only. A client that polls again learns it from the answer.
  The Node server waits for `UPGRADE` in the same way when the application closes the session and
  no poll waits; after a transport error, a ping timeout and `io.close()` it does not wait.
  `UPGRADE` does not switch a session whose polling connection has failed, for example through
  an overlapping poll: the websocket connection is closed, and the application reads what was
  received in full, then the failure.

  A session upgrades at most once. The server reserves the upgrade before the websocket
  transport hijacks the request, and returns the reservation when the upgrade does not switch
  the session: a refused handshake (origin check, malformed upgrade request, no
  `http.Hijacker`), a failed probe or an expired `UpgradeTimeout`. The server returns it before
  it closes the websocket connection, except when the transport has already closed the
  connection on a read error (a peer close or a protocol violation); a client that sees the
  server close the connection of a failed upgrade may try again at once. A websocket request
  with the `sid` of a session that is upgrading, or already on websocket (upgraded, or opened
  there), is rejected before the hijack with HTTP 400 and code 3, logged as
  `engineio: request rejected` with `reason="bad upgrade"`. The Node server
  differs in both cases: while a session is upgrading or upgraded it completes the WebSocket
  handshake (101) and then closes the new connection, and it treats a second websocket of a
  session opened on websocket as an upgrade candidate (`_maybeUpgrade`). A request for a
  closed session gets code 1 instead (error table below). The server checks for a closed
  session before it takes the reservation, in a separate step, so a session that closes
  while its request is being handled may still get code 3.
- Error responses (Engine.IO v4): the server answers a rejected request with the JSON
  body `{"code":N,"message":"..."}` and content type `application/json`:

  | Code | Message | Status | Cause |
  | --- | --- | --- | --- |
  | 0 | `Transport unknown` | 400 | `transport` is not one of `Options.Transports` |
  | 1 | `Session ID unknown` | 400 | no session has the `sid`, or the session is closed but still registered and the request is a poll, a POST or a websocket request (the Node server deletes a closed client) |
  | 2 | `Bad handshake method` | 400 | a handshake (no `sid`) that is neither GET nor an OPTIONS preflight |
  | 3 | `Bad request` | 400 | for an open session, a poll while another one waits, a transport change it cannot make or a websocket request while it is upgrading or already on websocket; a handshake that ends without `OPEN` in its answer; a polling request that is not GET, POST or OPTIONS |
  | 4 | `Forbidden` | 403 | `Options.RequestChecker` returned an error |
  | 5 | `Unsupported protocol version` | 400 | `EIO` is missing or not `4` |

  An OPTIONS request without `sid` opens no session. Only the polling transport answers it
  as a CORS preflight (HTTP 200, with the CORS headers unless `DisableCORS` is set). On the websocket transport it gets
  the WebSocket transport's rejection of a request that is not an upgrade (HTTP 405 from
  `gobwas/ws`, below) and is logged with `reason="accept"`.
  A handshake with a server that has been closed (`engineio.Server.Close`; `Shutdown` or `Close` of a
  Socket.IO server from its beginning) gets HTTP 503 with the plain text `server shutting down`, before
  any other check. A failed transport accept (HTTP 502), a writer without `http.Hijacker` (HTTP 501), a
  rejected polling POST (HTTP 400, 408 or 413, above) and a poll whose write deadline has passed
  (HTTP 500) are plain text.
  So are the WebSocket transport's own handshake answers: HTTP 403 when `CheckOrigin` refuses
  the origin, and the answer `gobwas/ws` writes when it rejects the upgrade request, with its
  own status (for example 400 for a missing or malformed upgrade header, 405 for a method
  other than GET).
  The server reports each of its rejections, the 501, the 502 and those of the polling
  transport included, to `Hooks.RequestRejected` and in the record `engineio: request rejected`;
  [OBSERVABILITY.md](OBSERVABILITY.md#rejection-reasons) lists the reasons and their levels.

  The official Engine.IO v4 test suite runs against the server in CI; what the harness
  changes is in
  [its README](../v2/internal/conformance/testdata/engine.io/README.md).

## Implemented in `v2/`: Socket.IO protocol v5 wire codec

Package `v2/parser`, stage 2.3P. It converts packets to and from the wire format and has
no runtime of its own; the server below uses it. The wire format is
that of `socket.io-parser` 4.2.8 (protocol 5), checked against it by the Node oracle in
`v2/parser/testdata/oracle` (run by hand, see its README; CI does not run it).

- A message is one text frame, the envelope, followed by as many binary frames as the
  envelope announces. The envelope is `<type>[<attachments>-][<namespace>,][<ack id>][JSON]`.
  Types on the wire: 0 CONNECT, 1 DISCONNECT, 2 EVENT, 3 ACK, 4 CONNECT_ERROR,
  5 BINARY_EVENT, 6 BINARY_ACK. `parser.Type` holds 0 to 4 only; an EVENT or ACK with
  attachments is written as 5 or 6.
- Binary values are replaced in the JSON by `{"_placeholder":true,"num":N}` and sent as
  the following binary frames, in order. N is an integer that names one of them; a fractional
  index or one outside the count is rejected.
- EVENT, ACK and CONNECT_ERROR need data. CONNECT may omit it; DISCONNECT must omit it.

Deliberate differences from the Node.js parser:

- A namespace in a header must start with `/` and contains no comma, NUL, CR or LF. The
  default namespace is returned as `/`. The comma behind a namespace that ends the envelope
  is written and, as by Node, not required.
- Attachment counts are unsigned decimal digits and positive; `1.0` and `1e0`, which Node
  reads as 1, are rejected. A count of zero is rejected, as by Node.
- An acknowledgement ID above 2^53-1 is rejected. Leading zeros are accepted and
  written canonically.
- Envelopes must be valid UTF-8 and valid JSON of at most `MaxDepth` levels, 64 by default. The attachment
  count, byte and depth limits are checked here; Node's decoder waits for missing
  attachments instead of failing, so the `Assembler` adds a deadline. Node reads data of a
  CONNECT or DISCONNECT that is not JSON as no data and takes the packet.
- The elements of an EVENT or ACK are not counted. Node rejects more than 100, and it has a
  depth limit of its own for a message with attachments; both are described with the
  [limits of a session](#implemented-in-v2-socketio-sessions-of-the-server).
- Unreferenced attachments and repeated placeholder indices are accepted, as by
  Node; each decoded reference owns its bytes where Node shares one buffer. Because
  that multiplies memory, `JSON[T]` decoding counts every reference, repeated ones
  included, against `Limits.MaxEventBytes` and returns `ErrTooLarge` past it.
- JSON decoding replaces an unpaired UTF-16 surrogate escape in a string by U+FFFD
  when a value is decoded into a Go string; the raw `Packet.Data` keeps the escape.

## Implemented in `v2/`: Socket.IO sessions of the server

The `v2/` root package, stages S1a, SC, S1b and S2 to S5 of 2.3S. A session carries the packets of all namespaces of
one client. Compared with `socket.io` 4.8.4 on `engine.io` 6.6.13, with `socket.io-client`
4.8.4 over websocket, over polling and with the upgrade. The cases of
[`v2/internal/conformance`](../v2/internal/conformance/testdata/socket.io/README.md) run that
client against this server in CI, and against `socket.io` where both servers behave the same.
The official Socket.IO v5 test suite runs against the server there, too; what the harness changes
is in [its README](../v2/internal/conformance/testdata/socket.io-protocol/README.md).

- A CONNECT to a namespace that the application has created is answered
  `0<namespace>,{"sid":"..."}` with an ID of its own, once the middleware and `OnConnect` have
  accepted it. The middleware gets its payload, `auth` in Node. A CONNECT to another name creates the
  namespace when a rule of `Server.NamespaceFunc` matches the name, as `io.of(regexp)` and
  `io.of(function)` do, and is answered with CONNECT_ERROR `{"message":"Invalid namespace"}`
  otherwise, as by Node.
- An error of a middleware or of `OnConnect` is answered with CONNECT_ERROR
  `{"message":"<text of the error>"}`, and one that is a `ConnectError` also with its `data`,
  which the client reads as `err.data`, as that of an `Error` in Node.
  A CONNECT that the client sends when it reads the answer is accepted.
- `Socket.Disconnect` in `OnConnect` gives the client the CONNECT ack, the events sent before
  and then the DISCONNECT, as `disconnect()` in the `connection` handler of Node does.
- `Socket.Disconnect` sends a DISCONNECT behind the packets already sent. A client that
  sends a CONNECT when it reads the DISCONNECT is connected again, also when the packets before
  it had filled `Options.OutboundQueueGroups`; the godoc of `Options` has the exception for an
  `OutboundQueueBytes` near the size of one response or of `MaxEventBytes`.
- `Socket.Close` sends every connected namespace of the client a DISCONNECT behind the packets
  already sent and then closes the connection, as `disconnect(true)` of Node does. The client
  gets `io server disconnect` in each and does not connect again by itself. From the call on, a
  packet that arrives, a CONNECT included, is dropped without an answer.
- The messages queued when the client polls go out in one response, as from Node.
- The acknowledgements that descriptors send and expect are error-first: `[null, ...results]`
  or `[{"code":"...","message":"..."}]`. Those of a descriptor from `PlainAck` have the results
  alone, `[...results]`, and the same failure. What a call of `socket.io-client` gives for each
  is in *Acknowledgements for a Node client*, below. `Namespace.OnRaw` and `Socket.RequestAck`
  leave the arguments to the application. An event that is an `Args2` has two arguments, a `struct{}`
  none, and every other type one.
- Acknowledgement IDs start at 0 and are counted in each namespace for all its clients. An
  answer that a client sends late, also over a new connection, completes no other request. That
  holds while the server lives: after a restart, or when the client reaches another server
  behind the same address, the IDs begin again and an old answer can meet a new request.
- `Socket.Join`, `Leave` and the selection of a broadcast work as in Node, the room of the
  socket ID included. A socket that has ended is in no room.
- `RemoteSocket.Handshake`, which `FetchSockets` returns, has the keys and the value forms of
  `handshake` in Node's `fetchSockets()`: `headers` with lower-case names and repeated values
  joined as Node joins them, `time`, `address` without the port, `xdomain`, `secure`, `issued`,
  `url` and `query`. `RemoteSocket.Data` is `data`, as JSON.
- `Server.Shutdown` and `Server.Close` send no DISCONNECT: the client sees a lost transport
  and reconnects, as with Node's `server.close()`.
  While `Shutdown` sends what is queued, a packet that arrives, a CONNECT included, is dropped
  without an answer.

Differences from the Node server:

- `OnConnect` runs before the CONNECT ack and can reject the client; the `connection` handler
  of Node runs after the ack and cannot. The client's `connect` event therefore waits for
  `OnConnect`, an acknowledgement that `OnConnect` waits for never arrives, and `OnDisconnect`
  also runs for a client that got no ack when `OnConnect` returned nil after its socket had
  ended.
- What the application sends to a socket in a middleware waits behind the CONNECT ack, so the
  client gets its `connect` first, and it is discarded when the client is rejected. Node writes
  it at once: its client keeps it until the ack and emits it before `connect`, also when a
  CONNECT_ERROR and a second `connect()` came in between.
- `Socket.Disconnect` in a middleware rejects the client with a CONNECT_ERROR
  `socketio: socket closed`. In Node `disconnect()` does nothing there and the client connects.
- `Socket.Close` waits for a client that does not read or poll for the ping timeout at most, and
  then closes the connection without the rest. In a middleware and in `OnConnect` it takes effect
  when that has returned: the client gets what `Socket.Disconnect` gives there, and then the
  other namespaces and the connection end.
- The message of a CONNECT_ERROR is cut to 1 KiB of UTF-8. Its `data` is left out when the
  whole JSON passes 8 KiB or `Engine.MaxPayload`. Node has no limit.
- The callbacks of a CONNECT have `Options.ConnectTimeout` (10 s), after which the client gets
  a CONNECT_ERROR `context deadline exceeded` and does not try again by itself; the other
  namespaces of the client go on. Node has no limit for a middleware, but closes a session
  that has joined no namespace after its `connectTimeout` (45 s). A slow middleware therefore
  delays the `connect` of a client that has joined another namespace, and a client that opens
  only this one gets `transport close`, no `connect_error`, and reconnects without end.
- At most `Options.MaxConcurrentConnects` (4) CONNECTs of a session run their callbacks at a
  time and 64 wait; one more, or one whose payload exceeds `Options.HandlerQueueBytes` together
  with those that wait or run, gets a CONNECT_ERROR `too many concurrent connects`. A CONNECT
  that has waited for `ConnectTimeout` closes the session with `handler queue full`. Node runs
  the middleware of every CONNECT at once: of 70 namespaces that a client opens at once, with a
  middleware of 30 ms, Node connects 70 and this server 68.
- A namespace is pending from the CONNECT of the client to its answer. A second CONNECT ends
  the first one without an answer and is checked with its own payload, so `disconnect()`
  followed by `connect()`, or `manager.socket("/b")` followed by `connect()`, gives one `connect`
  and one socket. Node answers both and keeps two sockets.
- A DISCONNECT for a pending namespace ends its CONNECT without an answer, and an EVENT or ACK
  is dropped, so it cannot answer a request that waits behind the CONNECT ack. Node closes the session for each of them, with the reason `forced close`, over
  polling with no poll waiting `forced server close`, for the sockets it has and none for the
  pending one. `socket.io-client` sends none of them before it has read the ack.
- In three cases the server keeps a socket that the client has given up, as Node does, because
  a packet does not say to which CONNECT it belongs:
  - `disconnect()` during a pending CONNECT: the client sends nothing and ignores the ack.
  - `disconnect()` and `connect()` during a pending CONNECT, whose CONNECT_ERROR is on its way:
    the client reads the CONNECT_ERROR as the answer to the second CONNECT and ignores the ack.
  - The same when a DISCONNECT of the server is on its way.

  The next CONNECT of the client for that namespace closes the session, after which all its
  namespaces connect again; without one the socket ends with the session.
- An EVENT or ACK for a namespace that is not connected is dropped once the client has sent
  a CONNECT, because it can cross a DISCONNECT of the server; Node closes the session. Before
  the first CONNECT both close it.
- A CONNECT for a connected namespace closes the session. Every namespace of the client then
  disconnects, reconnects and ends connected, provided that
  the client does not call `connect()` again in a `connect` handler: such a client reconnects
  without end, with Node too when each CONNECT arrives after the ack of the one before.
  `manager.socket("/b")` followed by `connect()` sends two CONNECTs in a row. Over websocket
  Node usually accepts both and keeps two sockets, and sometimes closes the session: 52 and
  23 of 75 runs, and 50 and 25 of 75 after an upgrade. Over polling, where both arrive in one
  request, it closed the session in 75 of 75.
- A DISCONNECT from the client that meets a socket which the server has begun to end closes
  the session, as one for a namespace that is not connected does. The other namespaces of the
  client reconnect. A client that called `disconnect()` and `connect()` on the namespace in
  that moment has usually read the server's DISCONNECT by then: the namespace stays
  disconnected with `io server disconnect`, as with Node. Otherwise it reconnects too.
- `disconnect()` followed by `connect()` on a connected namespace sends a DISCONNECT and a
  CONNECT in a row. This server ends the socket and connects a new one, and the session goes
  on: in 180 of 180 runs over websocket, polling and after an upgrade. Node handles a CONNECT when it
  reads it and a DISCONNECT only in the next tick, so it closes the session when both arrive in one
  read, and every namespace of the client reconnects. That happens often over websocket and after an
  upgrade. Over polling both have to wait for the same request, for example behind one that is on its
  way: Node then closed the session in 100 of 100 runs, and in none of 120 without that.
- The order of the answers to CONNECTs for different namespaces is not a contract. The CONNECTs
  get their slots in the order of arrival, and each is answered when its callbacks have
  returned; a namespace without callbacks is answered when it gets its slot, and a refused
  CONNECT at once. Node can send a CONNECT_ERROR before an earlier ack too.
- There is no `connectTimeout`: a session that joins no namespace is kept while its
  heartbeat lives, where Node closes it after 45 s.
- The events of one socket run one after another: the next one starts when the handler of the
  one before has returned. Node starts a handler for each event when it arrives, so handlers
  that `await` overlap. Acknowledgements and the other namespaces do not wait for a handler.
- The events of a socket that have arrived and not started are limited:
  `Options.HandlerQueueEvents` (1024) and `HandlerQueueBytes` (8 MiB, attachments included). One
  more ends the sockets of the session with `handler queue full`; the client sees
  `transport close`, or `transport error` over polling when no poll was waiting, and
  reconnects. The events that waited are lost. A burst within the limit is taken whole when no
  other event waits. A larger one, such as 2000 events in one tick, can reach the limit also
  with fast handlers, because the events can arrive faster than they run. Whatever its size,
  the acknowledgements and the events that the handlers send for a burst also have to fit in
  the outbound queue, or the session ends with `write buffer full`. Node has no limit.
- When a socket ends, its events that have not started are discarded without an acknowledgement.
  So an idle server too can lose events that a client sends right before it leaves, over
  websocket often: the end arrives before their handlers have started. Node handles them when
  the client closes its connection, and also loses some when the client calls `disconnect()`.
  The handler that runs goes on, and at most 64 such sockets of a session may have one: with
  the 65th the session ends with `handler queue full`. Node has no limit. A hook of `Options.Hooks`
  for the end of a socket, and the record that the server writes behind it, count as such a handler.
  The hooks and records of the CONNECTs that the server refuses have a bound of 64 as well:
  [OBSERVABILITY.md](OBSERVABILITY.md#socketio-hooks) (*Goroutines*) says when a slow log handler
  reaches them.
- An event without a handler is acknowledged with `unknown_event` when the namespace has no
  `OnRaw`, one whose payload does not decode with `invalid_payload`, and one whose handler
  failed with `internal_error`; the text of the error stays on the server. A handler without a
  result acknowledges with `[null]`, or `[]` after `PlainAck`, when it has returned. An
  `AckError` of the handler chooses the code and the message. In Node an acknowledgement is sent
  only when the handler calls the callback.
- The `handshake` of a `RemoteSocket` has no `auth` and no header `authorization`, `cookie` or
  `proxy-authorization`; Node sends them all. Of a repeated key `query` has the last value, as
  with `engine.io` from 6.6.5 on; before, Node had an array. A part of the query that does not
  decode, such as `a=%zz`, or that contains a `;` is only in `url`, where Node has it in `query`
  too. `time` ends with the abbreviation of the zone, such as `(CET)`, where Node writes its long
  name; `Date.parse` reads both.
- The rooms joined in a middleware show in `Socket.Rooms` when every middleware has accepted
  the socket. In Node `socket.rooms` has them at once.
- There is no `disconnecting` event. `OnDisconnect`, the `disconnect` event of Node, runs when the
  socket has left its rooms, and `Socket.LastRooms` returns the ones it was in, so
  `nsp.To(s.LastRooms()...)` tells their members who left, as `socket.to(room)` does in a
  `disconnecting` handler of Node. Check the length before: it is 0 for a socket that had left every
  room, and `To` without rooms selects the whole namespace. In Node the socket is still in its rooms
  and is found in them while that handler runs, and `socket.rooms` is empty in the `disconnect`
  handler. Here nothing of the application runs before the socket is out of them.
- The outbound queue is limited. `Options.OutboundQueueGroups` (1024) counts a message until the
  server begins to write it: over polling when a poll takes it, so before the client can read it.
  `OutboundQueueBytes` (8 MiB, attachments included) counts it until it is written. A
  message over a limit closes the session, whose client sees `transport close`, or
  `transport error` over polling when no poll was waiting, and reconnects. Node has no limit.
- A volatile message, `socket.volatile`, `io.volatile` and `io.to(room).volatile` in Node, is dropped
  for a client whose connection is not ready for it, on both servers. They differ in these points:
  - Here the connection is ready when no message of it is queued or being written, those of its
    other namespaces included. Node asks whether the transport can write at that moment. Over
    polling it drops the message when no poll waits; here one message waits for the next poll, and
    those after it are dropped until it is written. A `PING` or `NOOP` that is being written makes
    Node drop a message, and this server not. On both, a volatile message right behind another one is
    dropped as a rule.
  - Nothing volatile is sent before the CONNECT ack is queued, so what a middleware or `OnConnect`
    sends is dropped. Node writes what a middleware sends when the transport can write. In the
    `connection` handler it drops the message too, because it is writing the ack.
  - `EmitWithAck` of a dropped message returns `ErrVolatileDropped` at once. In Node the callback is
    kept and never called, or with `timeout()` it gets the timeout error.
  - A message that does not fit in the outbound queue beside the reservations of the CONNECTs that
    run is dropped. Node has no such limit.
- The rules for dynamic namespaces are asked in the order of their registration on both servers, a
  namespace that exists wins, and `Match` does not run for it. The differences:
  - The namespace of a rule, a child, is removed when no client has used it for
    `DynamicNamespace.Idle` (1 min). Node keeps it, or with `cleanupEmptyChildNamespaces` removes it
    in the moment in which the last client leaves. The adapter forgets its rooms with it.
  - A rule has at most `DynamicNamespace.Max` (1000) children at a time. A CONNECT for one more gets
    `Invalid namespace`. Node has no limit.
  - `Match` gets the whole handshake with `auth`, where the function of Node gets the name and `auth`.
    It and `Setup` count in `Options.ConnectTimeout`, whose end gives `context deadline exceeded`; a
    function of Node that never calls back leaves the client without an answer.
  - `Setup`, which Node does not have, can fail. The client then gets CONNECT_ERROR
    `{"message":"internal error"}`, and the next CONNECT tries again. In Node the middleware and the
    `connection` handler of the parent are copied to the child.
  - `Server.Namespace` with a name that no client has asked for creates an ordinary namespace, also
    when a rule matches the name. `io.of(name)` of Node creates a child of the first matching RegExp.
  - Node sends to the children of a rule with `io.of(regexp).emit()`; here that is a loop over
    `Server.DynamicNamespaces`.
- A client over polling that has sent a CONNECT and has not read its answer when the server
  closes the session, and has no poll waiting, gets `connect_error` `xhr poll error` before
  `disconnect`: its next poll fails, and its socket is not connected yet. A poll that waits
  carries the close, and there is no `connect_error`. Node sends what it has queued first, so
  its client usually reads the CONNECT ack instead.
- An outbound message is refused with `ErrMessageTooLarge`, and the session stays open, when
  it exceeds `MaxEventBytes`, or when its envelope with the type byte or one of its
  attachments exceeds `Engine.MaxPayload` (1 MiB), over polling too. Node has no limit.
- One polling response holds whole messages, attachments included, up to 1 MiB less 1 KiB;
  the rest waits for the next poll, and a single larger message goes alone. Node puts
  everything that is queued in one response.
- An inbound message is limited to `Options.MaxEventBytes` (1 MiB, attachments included) and
  `MaxAttachments` (64), and its attachments have to arrive within `AttachmentTimeout`
  (10 s). Node bounds a message by `maxHttpBufferSize` and by the limits of its parser, and waits
  for attachments without a time limit. The parser of the pinned version, `socket.io-parser`
  4.2.8, takes at most 10 attachments, as 4.2.7 does, and at most 100 elements of an event,
  its name included, or of an acknowledgement, which this server does not count.
- The limits of the parser hold in `socket.io-client` too. When this server sends it an event with
  11 attachments, or with 100 arguments, the client disconnects with `parse error` and connects
  again, and the server sees `transport close`, as with a Node server. This server refuses such an
  event only above its own `MaxAttachments`. In the other direction it accepts from a client what
  a Node server answers with the end of the session.
- The JSON of a message nests at most 64 levels of arrays and objects, the array of the event or
  acknowledgement and the placeholder of an attachment included. No option changes that. The
  session of a client that sends more ends with `parse error`, and an event to send with more is
  refused with `parser.ErrDepth`, after which the session goes on. Node has no limit for a message
  without attachments. `socket.io-parser` 4.2.8, and not 4.2.7, refuses a message with attachments
  in which a value other than `0`, `null`, `false` and `""` is inside more than 100 arrays and
  objects, the array of the event or acknowledgement included; it does not look inside the
  placeholder of an attachment. It takes 100 levels, and 101 when the deepest array or object is
  empty, holds only those four values or is such a placeholder; both are above the 64 levels of
  this server.
- `Engine.MaxPayload` applies before these limits: over websocket to each message, the type
  byte included, and over polling to the body of a request, with attachments in base64. With
  the default options an envelope of 1 MiB therefore never reaches `MaxEventBytes`, and
  over polling neither does an attachment of more than about 768 KiB. The session then ends
  as follows with the client of Node, whose own server reports `transport error` in each case
  and whose client then sees `transport close`:

  | Message, default options | Reason on the server | Client sees |
  | --- | --- | --- |
  | an envelope of 1 MiB or more over websocket | `transport error` | `transport close` |
  | an attachment of 1 MiB over websocket, which passes the transport and exceeds `MaxEventBytes` together with its envelope | `parse error` | `transport close` |
  | an envelope of 1 MiB or more, or an attachment of 800,000 bytes, over polling | `transport close`: the request gets HTTP 413, and the client closes | `transport error` |
- A malformed packet, one over `MaxEventBytes`, `MaxAttachments` or the depth of the JSON, attachments that are late
  and a packet that the state of its namespace does not admit, a CONNECT_ERROR included, end
  the sockets with the reason `parse error`. What the server has queued is discarded; Node
  sends it first, so its client still reads, for example, a CONNECT_ERROR that the violation
  follows. Node gives `forced close`; over polling with no poll waiting it gives `forced
  close` for a malformed packet when the next poll arrives, and `forced server close` for a
  CONNECT for a connected namespace, a DISCONNECT, EVENT or ACK for one that is not and a
  CONNECT_ERROR.
  For a message over `maxHttpBufferSize` it gives `transport error`, and none for a session
  without a socket.

### Acknowledgements for a Node client

What `socket.io-client` 4.8.4 gives for the acknowledgements of the server. `failure` is
`{code, message}`. The same holds for a Node server that answers with the same arguments.

| Call | Error-first, the default | `PlainAck` |
| --- | --- | --- |
| `emit(event, v, callback)` | `callback(null, ...results)`, `callback(failure)` | `callback(...results)`, `callback(failure)` |
| `timeout(ms).emit(event, v, callback)` | `callback(null, null, ...results)`, `callback(null, failure)`, `callback(timeoutError)` | `callback(null, ...results)`, `callback(null, failure)`, `callback(timeoutError)` |
| `await emitWithAck(event, v)` | `null` for every success, `failure` | the first result, `failure` |
| `await timeout(ms).emitWithAck(event, v)` | the same, and it rejects at the timeout | the same, and it rejects at the timeout |

The promise has the first argument of the acknowledgement only and never rejects for a failure.
An error-first success therefore loses its result there, and an event that a client sends with
`emitWithAck()` needs `PlainAck`. Its caller tests the value for `code`.

In the other direction `EmitWithAck` returns a failure of the client as an `*AckError`. After
`PlainAck` it takes one object whose only members are the strings `code` and `message` for a
failure, and any other answer for the result.

## Implemented in `v2/`: the Go client

Package `v2/client`, stages C2 to C4 of 2.3C and F4 of 2.3F. Compared with the source of `socket.io-client` 4.8.4 on
`engine.io-client` 6.6.9, and tested against `socket.io` 4.8.4 over polling and websocket
(`TestGoClientNodeServer`, part of `make -C v2 conformance`).

- The client dials with the last transport of its list, websocket by default, and with the one before it
  when that fails. It has no upgrade. Then it sends the CONNECT of the namespace in the path of the
  address, with the payload of `WithAuth`, `auth` in Node, and of each other namespace whose `Connect`
  waits, with the payload of its `SetAuth`. `*client.Client` has the rules below for the first, and
  `*client.Socket` for each.
- `Connect` returns once the CONNECT ack has arrived. A CONNECT_ERROR ends the client and is returned
  with its `message` and `data`; Node's client stays usable in both cases and tells with `connect` and
  `connect_error`.
- What is emitted before the ack waits and follows it in order, as in Node. A request for an
  acknowledgement that has ended before is not sent.
- `Close` sends DISCONNECT behind what is queued and closes the session once this is written, over
  polling with the Engine.IO CLOSE. A CONNECT without an answer gets no DISCONNECT. A Node server drops an
  event that it reads together with the DISCONNECT, from its own client too: an application that needs its
  last event handled there waits for an acknowledgement before `Close`.
- The outbound queue is limited, as that of the server. `WithWriteBufferSize` (1024) counts the messages that
  wait to be written, those that wait for a CONNECT ack or for the next session included. The client writes one
  message at a time, and that one takes no place: an application that sends when the server has answered it
  finds the place free, also when the write has not returned yet. Its bytes count until then, in a bound of
  8 MiB, or of `WithMaxMessageSize` when that is larger. A message over a limit returns `ErrWriteBufferFull`; on
  a connected namespace whose session can send it also ends the session with `write buffer full`, and the
  client reconnects. Node has no limit.
- Acknowledgement IDs start at 0 and go on across the connections of a client.
- A server with connection state recovery (`connectionStateRecovery` in Node) sends a `pid` in the CONNECT ack
  and appends an offset, a string, to the arguments of the events that it stores. On a namespace connection with
  a `pid` a typed handler gets the arguments without it: an EVENT or BINARY_EVENT without an acknowledgement ID
  that has another number of arguments than the descriptor takes is decoded once more without its last argument,
  if that is a string. A handler of `RegisterEvent` gets the offset as the last argument, as a listener of Node
  does. The client sends no `pid` and no `offset`, so every connection is a new session.
- Events that arrive in front of a DISCONNECT, or before the session is lost, are handled before
  `OnDisconnect` runs, as in Node. `Close` discards those that wait.
- A server that ends a session over polling answers an open POST with an error beside its last answer to a
  poll. The client handles that answer first, also when it arrives up to 1 s after the error, and a DISCONNECT
  in it decides the end: there is no reconnection. From the error on, the client sends nothing on that session.
  An emit waits for the next one, as during a reconnection and as in Node, and a volatile one is dropped.
- A DISCONNECT or a CONNECT_ERROR ends its namespace. The session goes on while another namespace is connected
  or to be connected, and the client closes it after the last one, as Node's manager does.
- `Socket.Disconnect` sends a DISCONNECT for a connected namespace and nothing for one whose CONNECT has no
  answer, as in Node. A CONNECT ack that still arrives for it is answered with a DISCONNECT, and a
  CONNECT_ERROR dropped. A `Connect` meanwhile sends its CONNECT after that, so the server never has two
  CONNECTs of one namespace.
- `Socket.Disconnect` followed by `Connect`, also when the first CONNECT had no answer, sends a DISCONNECT and a
  CONNECT in a row. This server connects a new socket, and the session goes on. A Node server closes the
  session over websocket when it reads both together, and every namespace of the client reconnects: in 100 of
  100 runs for a connected namespace and in 93 of 100 for a pending one; over polling in none of 200. A program
  that has to avoid it waits before the `Connect` until the server has handled the DISCONNECT.
- After the loss of a session the client dials again, with the options, defaults and delays of Node: 1 s,
  doubled for each failure up to 5 s, plus or minus up to a half, without a limit of attempts. The next
  session gets a CONNECT with the same `auth` for each namespace that has not ended, an ack with another `sid`,
  and then what was emitted meanwhile. What was queued on the lost session is lost, and its pending
  acknowledgements end at once. An acknowledgement that comes on the next session for one of them completes
  nothing.
- A session that a reconnection opened and that is lost before the ack starts the attempts again at 1. A
  CONNECT_ERROR in place of that ack ends the namespace, as in Node.

Differences from `socket.io-client`:

- A POST that fails: Node ends the session at once with `transport error` and reconnects. It has handled an
  answer to a poll that arrived before that and loses one that arrives after it; here the poll in flight is
  handled in both cases.
- An event that arrives before the CONNECT ack is handled after `OnConnect`; Node emits it before
  `connect`. An acknowledgement that arrives before the ack is dropped; Node completes an emit that waits
  with that ID.
- A second CONNECT ack and a CONNECT_ERROR on a connected namespace are dropped. Node emits `connect`
  again for the first; for the second it emits `connect_error` and leaves the namespace.
- `disconnect()` before the answer to the CONNECT: Node ignores an ack that arrives later, so the server keeps
  a socket that nobody uses; here that ack is answered with a DISCONNECT. In Node a `connect()` before the answer
  sends a second CONNECT; here it waits for the answer.
- `Volatile` drops a message when another one waits for the transport or is being written, and always when the
  namespace is not connected. Node's `volatile` looks only at the transport: when that can write, a message of a
  namespace that is not connected waits for its CONNECT ack.
- An error of `OnConnect` ends the namespace with a DISCONNECT, unless the connection has ended meanwhile or its
  session can send nothing any more. The error then ends nothing: a client that reconnects after the loss of
  its session does so here too, and one that the server has disconnected has ended. Node has no such callback.
- A CONNECT ack without a `sid` ends the session with `parse error`; Node reports a server of an old
  version and waits.
- A DISCONNECT in place of the ack ends the namespace without `OnDisconnect`, and `Connect` returns an error;
  Node emits `disconnect`.
- A first dial that fails, and a session that is lost before any ack, end every namespace; Node dials again.
- The limits: an event of 1 MiB with its attachments, 64 attachments, 10 s until the last attachment, 1024
  events or 8 MiB that wait for a handler in one namespace, 1024 messages or 8 MiB of all namespaces that wait
  for the transport, 128 pending acknowledgements of 30 s each in one namespace. Node's client has none of
  them but its 10 attachments. A session that ends for one of these limits is a lost one: the client
  reconnects.

The client reconnects after every end of this table but the first two.

| End of the connection | `OnDisconnect` gets | Node gives |
| --- | --- | --- |
| `Close`, `Socket.Disconnect` | `client namespace disconnect` | `io client disconnect` |
| DISCONNECT of the server | `server namespace disconnect` | `io server disconnect` |
| CLOSE of the server, end of the websocket connection | `transport close` | `transport close` |
| no PING in time | `ping timeout` | `ping timeout` |
| another failure of the transport, a refused poll, a message over `WithMaxMessageSize` in the transport, a message to send over the `maxPayload` of the server over polling | `transport error` | `transport error` |
| malformed packet, limit of an event or its attachments | `parse error` | `parse error` |
| full queues | `write buffer full`, `handler queue full` | no limit |

## Protocol changes from v1: Engine.IO v4 and Socket.IO v5

Target of [ROADMAP.md](ROADMAP.md#stage-2-socketio-protocol-v5-over-engineio-protocol-v4-tag-v200).

Engine.IO v3 → v4 (implemented in `v2/engineio`, see above):

| Area | v3 (v1, repository root) | v4 (`v2/engineio`) |
| --- | --- | --- |
| Query | `EIO` ignored | `EIO=4` required, otherwise HTTP 400 with JSON error code 5 |
| Handshake | `sid`, `upgrades`, `pingInterval`, `pingTimeout` | plus `maxPayload` |
| Heartbeat | client sends `2`, server answers `3` | server sends `2` every `pingInterval`, client answers `3` within `pingTimeout` |
| WebSocket | one packet per frame, binary frames start with a type byte | unchanged; binary frames carry raw bytes |
| Upgrade | `2probe` / `3probe` / `5` | unchanged, plus server answers the polls with `6` (NOOP) until `5`; polling pauses on `5` |
| Errors | plain text | JSON `{"code": N, "message": "..."}`, codes 0..5 |

Socket.IO v4 → v5:

| Area | v4 (v1, repository root) | v5 (`v2/`, see above) |
| --- | --- | --- |
| Root namespace | server connects `/` automatically | client must send `0`; server replies `0{"sid":"..."}` |
| Socket id | engine `sid` for `/`; `<namespace>#<engine sid>` elsewhere | separate id per (connection, namespace) |
| CONNECT payload | none | optional JSON auth object: `0/admin,{"token":"abc"}` |
| Connection error | type 4 ERROR, string | type 4 CONNECT_ERROR, object `{"message","data"}` |
| DISCONNECT | `1/nsp` | `1/nsp,` |
| Binary attachments | placeholder objects | unchanged |
| Connection state recovery | none | `pid`/`offset` in CONNECT; not implemented, answered without recovery |

## Not implemented

Parts of the protocols and of the Node server 4.8.4 that the v2 module does not have.

| Item | Here | State |
| --- | --- | --- |
| Engine.IO 3 (`EIO=3`, `allowEIO3`) | HTTP 400 with code 5 | out of scope; one process can run a v1 server beside a v2 one |
| JSONP polling (the `j` parameter), `b64` | the parameters are ignored | out of scope |
| Connection state recovery (`pid`, `offset`) | a CONNECT with them is answered without recovery | planned for one server: [ROADMAP.md](ROADMAP.md#23r-connection-state-recovery) |
| WebSocket compression, `perMessageDeflate` | the server refuses the extension by leaving it out of its answer | no stage; not in `v2.0.0` |
| HTTP compression of polling responses, `httpCompression` | responses are not compressed | no stage; not in `v2.0.0` |
| The `compress` flag of one emit | none | no stage; not in `v2.0.0` |
| The `io` cookie, `cookie` | no cookie is set | no stage; not in `v2.0.0` |
| `allowUpgrades: false` | no option; a server with one transport in `engineio.Options.Transports` offers no upgrade | no stage |
| WebTransport, WebSocket over HTTP/2 | `transport=webtransport` gets HTTP 400 with code 0 | planned: [ROADMAP.md](ROADMAP.md#stage-7-additional-engineio-transports) |
| `socket.io-msgpack-parser` | packets use the JSON text envelope with binary attachments | planned, opt-in: [ROADMAP.md](ROADMAP.md#23m-opt-in-messagepack-parser) |
| Adapters for several servers, `serverSideEmit` to them | the in-memory adapter reaches one server; `ServerSideEmit` has no peer | planned: [ROADMAP.md](ROADMAP.md#stage-4b-independent-adapters-redis-and-nats) |
| Acknowledgements of a broadcast, `io.timeout(ms).emit(event, callback)` | none; ask each socket with `EmitWithAck` | no stage |
| Middleware for each event, `socket.use` | none | no stage |
| The client bundle at `/socket.io/socket.io.js`, `serveClient` | not served | no stage |
