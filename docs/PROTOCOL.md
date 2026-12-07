# V1 protocol support

This module implements Socket.IO protocol v4 over Engine.IO protocol v3.
Supported clients are listed in [README.md](../README.md#compatibility).

## Engine.IO protocol v3

Package `engineio` of the v1 module at the repository root.

- Query parameter `EIO` is not checked; the server behaves as protocol v3 regardless.
- Transports: `polling` (XHR only; JSONP is unsupported and the `j` query parameter is
  ignored) and `websocket` (`gorilla/websocket`). Order and upgrade path come from `engineio.WithTransports`,
  default `[polling, websocket]`.
- Handshake: a GET without `sid` opens a session (any other method is answered HTTP 400
  with code 2, below). The `OPEN` packet carries `sid` (random, as engine.io's
  `base64id`), `upgrades` (`[]` with `WithUpgrades(false)`), `pingInterval` (default
  25 s) and `pingTimeout` (default 20 s). There is no `maxPayload`: protocol v3 has none.
  The JSON of the `OPEN` packet ends with a newline (`\n`), an intentional
  whitespace difference from engine.io 3.6.2.
- Heartbeat: the client sends `PING` (`2`), the server answers `PONG` (`3`). Every packet
  the session reads re-arms a window of `pingInterval + pingTimeout`; when it passes
  without one, the session closes with reason `ping timeout`. A poll pending at that
  moment is answered HTTP 200 with a `CLOSE` (`1`) payload, as in engine.io 3.6.2, so
  the reference clients and the Go client report `transport close`. A poll whose wait
  ends on its request context deadline, for example one set by middleware, gets the
  same answer and the session closes with `ping timeout`. A timeout applied
  outside the polling handler decides the answer instead: `http.TimeoutHandler` sends
  its own HTTP 503 for a poll it times out, and with an `http.Server` `WriteTimeout`
  shorter than the wait, the connection is closed without a response when the window
  expires. Until the close has finished, a further poll of the session also
  receives `CLOSE`, where engine.io 3.6.2 has already removed the session and answers
  HTTP 400 with code 1; after it, this library answers the same (below). The payload
  uses the framing of the polling payload bullet below, so without `b64=1` it is
  binary where engine.io 3.6.2 sends the text `1:1`. `PING` is answered
  inside `Conn.NextReader`, so only while the application reads the session; a
  Socket.IO connection does not read while one of its event handlers runs (see
  [handler duration](V1.md#connections-and-namespaces)).
- Polling payload: with `b64=1` packets are length-prefixed (`<length>:<packet>`),
  lengths count UTF-16 code units, and binary packets are base64 with a `b` prefix.
  Otherwise the payload is binary: per packet a `0` (string) or `1` (binary) byte, the
  length as one byte per decimal digit, `0xff`, then the packet, the length counting
  bytes (UTF-8 for a string packet), as engine.io-parser 2.x. Every poll response
  without `b64=1`, the handshake included, uses that binary framing with
  `Content-Type: application/octet-stream`; engine.io 3.6.2 uses it only for a payload
  that contains a binary packet and answers a text-only payload in the length-prefixed
  framing with `text/plain; charset=UTF-8`. engine.io-client 3.5.6 reads the framing
  that header names, and under Node the pinned JavaScript clients send `b64=1`.
  Sessions are looked up by `sid`; an unknown `sid` is HTTP 400. Server GET responses
  coalesce complete packets for up to 1 ms idle or 5 ms total, at most 64 packets or 256 KiB checked
  between packets. A single packet can exceed that batching byte budget. A change
  in compression preference starts the next response. A pending poll whose request
  is cancelled, as when the client aborts it, ends the session with `transport error`.
- WebSocket: one packet per message; a binary message starts with the packet type byte.
  The optional permessage-deflate extension is off by default, with a 1024-byte
  encoded-packet threshold when enabled. The Go client offers it when configured,
  with the same threshold. Per-packet compression defaults to true; false suppresses
  it for the packet and all its binary attachments on either transport.
  A text message `b<type><base64 data>` is a binary packet, with or without `b64=1`
  in the websocket request, as in engine.io 3.6.2: socket.io-client 1.0–1.3 under
  Node sends binary attachments that way without `b64`. The Go client reads such
  messages the same way. Decoding is strict: unpadded data, invalid characters, a
  message `b` without a type and an unknown type close the session; engine.io 3.6.2
  decodes the data leniently and ignores the last two. The reference clients always
  pad. The message limit below counts the base64 text as sent. With `b64=1`, as sent
  by a `forceBase64` client, the server also writes binary packets in that form,
  both on a direct websocket connection and after a polling-to-websocket upgrade;
  without it, it writes binary messages. Binary messages are accepted in either
  mode; socket.io-client 1.7.4 under Node sends them despite `forceBase64`.
- Server-initiated websocket close: `Conn.Close`, `Server.Close`, a client `CLOSE`
  packet and a ping timeout close an established websocket in three steps; engine.io
  3.6.2 also sends the 1000 frame before it closes the TCP connection:
  1. The server writes a close frame with code 1000, with a 500 ms write deadline.
  2. It waits up to 250 ms for the client's closing reply, so that the TCP close does
     not reset it: ws 1.1.5, used by socket.io-client 1.7.4 under Node, reports a
     reset as 1006 even after it read the frame.
  3. It closes the TCP connection.

  The client observes close code 1000. A peer that has stopped reading or does not
  reply delays the close by at most the 500 ms write deadline and then sees the
  connection drop (1006).
  The reference clients report the close frame as `transport close`, and so does the
  Go client for codes 1000 and 1001 and for a frame without a code, which engine.io
  3.6.2 sends; other codes, such as 1009 or 1011, remain `transport error`.
- Websocket closes without that frame: `engineio.Abort` and a session that failed
  with a transport error drop the connection, so the client observes 1006; so can a
  connection that resets before the client reads the frame, for example when the
  server still has unread client data. A session closed while an upgrade probe is in
  progress drops the probe, which is not yet the session's connection, without a
  frame (upgrade bullet below). The message-limit close below sends code 1009.
- `Server.Close` answers a polling session's pending poll with HTTP 500, and a poll
  that arrives after the close with HTTP 400, so a polling client reports `transport
  error` (in the Go client, `OnDisconnect` reason `transport error`); engine.io 3.6.2
  answers the poll with `CLOSE` (`1`), and its clients report `transport close`. A
  websocket session receives the server's close frame with code 1000 instead.
- A polling session that the server ends for a POST over the message limit (below)
  or for a packet that does not decode also answers its pending poll with HTTP 500,
  so the JavaScript clients report `transport error`. engine.io 3.6.2 answers the
  poll with `CLOSE` in both cases, and its clients usually report `transport close`.
  The over-limit POST is answered 413, where engine.io 3.6.2 resets its connection;
  the POST that carried the undecodable packet is answered 200, or 400 when the
  session has already closed.
- The Go client's Engine.IO `Close` of an open websocket, also after the client's
  own ping timeout, sends a close frame with code 1000, with the write deadline and
  the reply wait of the server's close above, so that the server reports
  `transport close` (next bullet). After a transport error and after a failed
  handshake, the Go client drops the connection without a frame (1006). It also
  drops an upgrade probe it has not switched to without a frame: one that failed,
  expired or was still in progress at `Close`. That is the client's own rule; the
  server closes an expired or failed probe of a session that stays open with the
  1000 frame (upgrade bullet below). `client.Client.Close` does not wait for the
  frame: the Engine.IO close runs in the background.
- A websocket close frame from the client with code 1000 or 1001, or without a code
  (1005, which socket.io-client 2.5.0 sends when its engine closes), ends the session
  with `transport close`, as a `CLOSE` packet does. Any other code, such as 1008 or
  1011, and a connection dropped without a frame (1006) end it with
  `transport error`. engine.io 3.6.2 reports every websocket close as
  `transport close`, whatever its code and also for a dropped connection; this server
  keeps `transport error` for those, so that a failed or crashed peer stays distinct
  from an orderly close.
- Polling HTTP compression is enabled by default: gzip or zlib deflate according
  to Accept-Encoding, gzip preferred at equal quality, and only for a packet whose
  compression flag is true. A batch shares one compression stream and contains only
  packets with the same compression preference. The first packet of a response decides:
  the response is compressed when that packet's encoded size, length prefix included,
  is at least the threshold (1024 bytes by default, configurable). A response whose first
  packet is smaller is sent uncompressed whatever its total size; engine.io 3.6.2 compares the
  size of the whole payload with its threshold instead.
- The polling transport that opens a session sets its session cookie on every
  response (default io, Path=/, HttpOnly, SameSite=Strict). The cookie's attributes
  and name are configurable, and it can be disabled. A websocket-first handshake
  sets no cookie, matching engine.io 3.6.2.
- Polling request I/O: for a POST with a supported request deadline and no
  `http.Server.ReadTimeout`, the session decoder reads the body directly and that
  deadline interrupts a stalled read. Otherwise the handler streams the body through
  a pipe, so an unsupported or server-bounded body read cannot hold the session open.
  A GET response is written by its handler after the session has filled it. A
  client that stops sending or reading therefore never keeps a session open, and a
  second request of the same kind during that I/O is refused as an overlap. Where
  `http.NewResponseController` supports deadlines, the body read and the response
  write follow the heartbeat window, within the `http.Server`'s `ReadTimeout` or
  `WriteTimeout`; a read or write that such a deadline ends closes the session with
  `ping timeout`. Over HTTP/1.x a response that fits net/http's buffer is written
  there even after `WriteTimeout` has expired; net/http fails to send it once the
  handler has returned, and the session does not see the loss
  ([deployment](V1.md#deployment)).
  A close interrupts an incomplete POST body. An
  orderly close (`Conn.Close`, `engineio.Conn.Close`) lets the response carrying
  CLOSE keep its deadline, so the packet reaches a slow client; the session stays
  live until that response is written, until `Server.Close` or `engineio.Abort`, or
  for at most 30 seconds. A Socket.IO packet written after an orderly close has
  started, such as the root `CONNECT` that follows an `OnConnect` handler that called
  `EngineConn().Close()`, is dropped, as engine.io 3.6.2 drops packets while its
  socket is closing. `Server.Close` and `engineio.Abort` interrupt a started
  response at once, also during that wait and on the polling connection an upgrade
  replaced. Behind a `ResponseWriter` wrapper without deadline support or `Unwrap`, a
  response cannot be interrupted: the session still ends as above, and the handler
  goroutine alone waits until the client or the server's own timeouts end the
  request.
- Message limit: `WithMaxHTTPBufferSize`, default 1e6 bytes. A longer polling POST
  body is answered HTTP 413 (plain text) and closes the session; a longer websocket
  message closes the connection with close code 1009. A client can see 1006 instead
  when the connection resets before it reads the close frame. With permessage-deflate,
  the same limit applies to inflated bytes; rejection does not buffer the full message.
  The session ends with `OnDisconnect` reason `transport error`; `OnError` is not
  called. For the built-in transports the session logs `engineio: message too large`
  at DEBUG through `engineio.WithLogger`, with `sid`, `transport` and an `err` that
  states the limit. A custom transport that enforces its own limit reports it itself.
- The Go client limits incoming websocket messages (inflated bytes) and whole decoded
  polling response bodies, OPEN included, to 1 MiB by default. The configurable
  limit also applies to reconnects and candidate upgrade transports before probe I/O.
- The Go client's polling GETs, the handshake included, carry no `Content-Type`
  unless the request header given to the client sets one, as engine.io-client 3.5.6
  does. Its POSTs carry `Content-Type: application/octet-stream`, or
  `text/plain;charset=UTF-8` with `b64=1`; engine.io-client 3.5.6 instead chooses by
  payload and sends `application/octet-stream` only for a payload that contains a
  binary packet. In a browser, a cross-origin handshake without other non-safelisted
  headers is therefore sent without a preflight, which the server would answer
  HTTP 400 with code 2; a POST without `b64=1` is preflighted, and the server answers
  that `OPTIONS` request on the open session with HTTP 200 (see [CORS](#cors)).
- When the Go client closes a polling connection, it queues `CLOSE` (`1`) behind the
  packets already written, lets the in-flight POST finish and sends `CLOSE` in a final
  POST before it cancels outstanding requests, as engine.io-client 3.5.6 does. `Close`
  does not wait for it; the in-flight and final POSTs share a 2 s bound, and a failed
  close POST is not reported. No `CLOSE` is sent after the client has recorded a
  transport failure, after it has read the server's `CLOSE`, or after it has switched
  to an upgraded websocket, which is closed directly. A `Close` that runs before the
  client has seen one of these still attempts the packet: the POST is rejected with
  HTTP 400 (after the switch, or an unread server `CLOSE` whose session is gone), or
  the write fails on the failed transport and nothing is sent. Neither is reported.
- Duplicate websocket requests carrying a live websocket session ID receive HTTP
  400/code 3. This immediate rejection is Go-specific; the Node reference does not
  use that response for this case.
- Upgrade polling → websocket: the client's `2probe` over the websocket is answered
  `3probe`. Until the client's `UPGRADE` (`5`), POSTs are accepted and their packets
  delivered, and a pending poll is answered with data or, at a 100 ms check, a NOOP;
  the polling connection is paused only on `5`, then the session switches to the
  websocket and closes the polling connection. A failed probe, or one without `5`
  within `WithUpgradeTimeout`, closes the probe connection and leaves polling
  unpaused; that close of an expired or failed probe, made while the session stays
  open, is an ordinary websocket close with the 1000 frame described above. A session
  closed while a probe is in progress (`Conn.Close`, `Server.Close`, `Abort`) drops
  the probe connection at once, from the moment the probe is accepted until the
  server switches to it after the client's `5`, without the close frame and without
  waiting for a reply that an established websocket receives, so the probing client
  observes 1006 on it. From the switch on, the websocket is the session's connection
  and closes as described above (1000 for `Conn.Close` and `Server.Close`), also
  while the server finishes the upgrade by closing the polling connection. When the
  expiry of a probe and the close of the session coincide, the client observes
  whichever came first: 1000 from the expiry, 1006 from the close. Implemented in the private server session upgrade state machine (`engineio/internal/session/upgrade.go`).
- Requests the server rejects before a transport handles them are answered with JSON
  `{"code":<n>,"message":"<text>"}`, as engine.io 3.6.2 answers a request that is not a
  websocket upgrade: HTTP 400 with code 0 `Transport unknown`, 1 `Session ID unknown`
  (also for the sid of a session whose close has finished, which the server has
  unregistered as engine.io 3.6.2 deletes a closed client), 2
  `Bad handshake method` or 3 `Bad request` (also a transport that cannot accept the
  request, except a websocket handshake that gorilla/websocket answers itself, and a
  session that cannot be created), and HTTP 403 with code 4 and the fixed message
  `Forbidden` when `WithRequestChecker` rejects the request (3.6.2 sends the error
  of `allowRequest` as the message). A websocket upgrade request gets the same
  answers, where engine.io 3.6.2 writes a plain-text HTTP 400 and closes the socket. What
  the polling transport rejects itself stays plain text: HTTP 400 for a POST the payload
  cannot take (paused, overlapping, closed, timed out or not decodable) or an invalid
  method, 413 for the message limit above, 500 for a poll
  whose response failed before it was started, except on an expired deadline, which
  is answered with `CLOSE` (heartbeat bullet above). A POST that is not decodable also
  closes the session; once it has closed, a POST with its `sid` is answered HTTP 400. A POST whose
  body read the session's close interrupted is answered with `Connection: close`.
  A polling POST body is decoded by its `Content-Type`, as in engine.io 3.6.2:
  `application/octet-stream` selects the binary payload and every other value, a
  missing header, `text/plain` with or without a charset, `application/x-www-form-urlencoded`
  (what `curl -d` sends) and a value that is not a valid media type included, selects the
  text payload. The charset is not checked. The check on the media type is a Go
  difference from the reference: it ignores case and parameters, where 3.6.2 compares
  the whole header value with `application/octet-stream`, so
  `Application/Octet-Stream` and `application/octet-stream; charset=binary` are binary
  here and text there. The type never depends on the session's `b64` parameter, and the
  body is not sniffed: a binary payload sent as text, or a text payload sent as
  `application/octet-stream`, is not decodable and is answered HTTP 400.
  The request body limit and the other refusals apply whatever the header says.

### CORS

By default both built-in transports accept every origin. Polling reflects the
request's `Origin` in `Access-Control-Allow-Origin` and sets
`Access-Control-Allow-Credentials: true`; without an Origin it uses `*` and omits
credentials. Websocket accepts foreign origins for direct connections and upgrades.
An `OPTIONS` request on an open polling session returns HTTP 200 with
`Access-Control-Allow-Headers: Content-Type` and the same origin headers. The
transport always sets that value, replacing an `Access-Control-Allow-Headers`
header set by middleware in front of the handler. An
`OPTIONS` request without a `sid`, such as the preflight of a handshake that sends
custom headers (for example `extraHeaders`), is answered HTTP 400 with code 2
`Bad handshake method` (see the rejection responses under
[Engine.IO protocol v3](#engineio-protocol-v3)).

`engineio.WithCORS(false)` removes `Access-Control-Allow-Origin` and
`Access-Control-Allow-Credentials` from polling responses, including error responses.
An open session's `OPTIONS` request still returns HTTP 200 and
`Access-Control-Allow-Headers: Content-Type`. Cross-origin polling requests are
still served: CORS headers control browser access to responses, not HTTP access.
Websocket instead uses its same-origin check and rejects foreign origins with
HTTP 403. Requests without an Origin remain accepted.

Explicit transport `CheckOrigin` callbacks override either default for requests
dispatched to that transport. An error response for an unknown `transport=` value
still uses the server-wide `WithCORS` setting. For example, with imports
`net/http`, `engineio`, `engineio/transport/polling` and
`engineio/transport/websocket` from this module, an application can configure:

```go
allowOrigin := func(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	return origin == "" || origin == "https://chat.example.com"
}
server := engineio.NewServer(engineio.WithTransports(
	&polling.Transport{CheckOrigin: allowOrigin},
	&websocket.Transport{CheckOrigin: allowOrigin},
))
```

Browsers always send `Origin` on websocket handshakes, so accepting an empty
Origin keeps cross-site WebSocket hijacking protection while allowing non-browser
clients, such as this module's Go client and Node clients, which send none.

A false polling origin check suppresses CORS headers; a false websocket check
rejects the handshake. Applications needing to reject HTTP requests must also
use request authentication/access controls, such as HTTP middleware. In
particular, do not rely on the permissive default for cookie-authenticated access.

### Browser clients

A Go client built for `GOOS=js GOARCH=wasm` sends its polling requests with the
browser's Fetch API through `net/http`, and opens its websocket connections with the
browser's WebSocket API through `engineio/transport/browser`; the
[`browser.Transport` documentation](../engineio/transport/browser/transport.go) states
what its `Dial` and connections do with headers. On the wire, such a connection differs
from one of the native Go client:

- A polling request carries only the headers that Fetch permits. The browser drops the
  forbidden headers that the client gives it, such as `Cookie`, `Origin` and `Host`,
  and sets its own, so an `http.Client.Jar` has no effect.
- A cross-origin polling request carries cookies only when the client's request header
  sets `js.fetch:credentials` to `include`: `net/http` passes that key to Fetch as the
  `credentials` option, whose default is `same-origin`, and does not send it. A
  preflight carries no cookie. [Browser client](V1.md#browser-client) shows how to set
  the key.
- Such a request carries the `io` cookie that the browser holds for the server's host,
  not a cookie of its own session. The default `io` cookie has no `Domain` attribute,
  so the browser keeps one for each host and sends it to every port of that host;
  servers on different hosts of one site have separate cookies. Every polling response
  of a session sets `io` to its session ID, and the latest response of any session to
  that host wins. Two sessions from one page to one host therefore replace each other's
  cookie, and a request of one session can carry the ID of the other, so a load
  balancer that keys [session affinity](V1.md#deployment) on the `io` cookie can route
  it to the other session's instance. `socket.io-client` in the same page shares that
  cookie store. The default cookie is `SameSite=Strict`
  ([cookie defaults](V1.md#changed-defaults-and-behavior)), so a browser does not send
  it to a server of another site. The browser tests check that the credentialed
  requests of a session carry its `io` cookie to a server on another port of the
  page's host.
- Closing a polling connection aborts its outstanding fetch requests, an open long
  poll included.
- The websocket handshake request carries only the headers that the browser sets: its
  `Origin` is the page's origin, its cookies are the browser's cookies for the server's
  site, and no application header is sent. The browser does not expose the handshake
  response. `socket.io-client` in a browser has the same limits.
- A page can send close codes 1000 and 3000–4999 only. The client sends 1000 on
  `Close`, as the native client does. Where the native client drops the TCP connection
  without a close frame (after a transport error, or for an upgrade probe that it does
  not switch to), it sends 4000; where the native client sends 1009 for a message past
  its size limit, it sends 4009. The server reports both as a transport error, as it
  reports 1009.
- A browser reports a failed connection without detail: the error of the transport's
  `Dial` carries only the close code of the browser's close event, usually 1006.

## Socket.IO protocol v4

The v1 module at the repository root: the `socketio` package and `parser` (`parser.Buffer`,
`Header.Query`). It runs over the root `engineio` package of the previous section.

- Packet format `<type>[<attachments>-][<namespace>,][<ack id>][JSON]`. Types
  0 CONNECT, 1 DISCONNECT, 2 EVENT, 3 ACK, 4 ERROR, 5 BINARY_EVENT, 6 BINARY_ACK.
  An unknown or invalid packet type closes the connection.
  An encoded JSON payload ends with a newline (`\n`), for example
  `2["hello","x"]\n` (Engine.IO message `42["hello","x"]\n`); a packet without a
  payload, such as the CONNECT packet `0`, has none. This is an intentional
  whitespace difference from the reference server.
- On a new session the server connects the client to the root namespace `/`
  automatically and sends `0` before any client packet. Other namespaces are joined
  when the client sends `0/<nsp>`.
- A client joins a non-root namespace again on the same connection by sending
  `0/<nsp>` after the server's or its own DISCONNECT (`Socket.Connect` in the Go
  client, `socket.connect()` in `socket.io-client`). The root namespace has no
  client CONNECT and is joined only when a session opens. socket.io 2.5.0 holds a
  namespace CONNECT that arrives while the client's root namespace is disconnected
  until the root namespace connects, which does not happen again on that
  connection; this server accepts it.
- A server's DISCONNECT for a namespace can cross the client's `1/<nsp>` and
  `0/<nsp>` of a rejoin. This server sends the CONNECT reply of a namespace socket
  before its DISCONNECT, and socket.io 2.5.0 sends no DISCONNECT for a namespace
  socket that has not connected. When a `Socket` has sent an earlier CONNECT on
  the same connection, the Go client therefore takes a DISCONNECT that arrives
  before the reply as the end of the earlier namespace socket and joins with the
  reply. socket.io-client 2.5.0 and 1.7.4 report it as `io server disconnect` and
  ignore the reply, while the server keeps the namespace socket it created. When a
  CONNECT reply arrives for a namespace that a server DISCONNECT closed in the Go
  client, with no client DISCONNECT sent after the last CONNECT, the client sends
  `1/<nsp>` so that the server drops the namespace socket of that reply.
- socket.io 2.0.0 to 2.4.1 answer a namespace CONNECT with `1/<nsp>` and no
  CONNECT reply when a namespace middleware calls `socket.disconnect()`; in
  socket.io 2.5.0 that call sends nothing. socket.io-client 2.5.0 and 1.7.4 report
  that DISCONNECT as `io server disconnect`. The Go client closes the `Socket`,
  without `OnDisconnect`, when the DISCONNECT answers the first CONNECT of that
  `Socket` on the connection. When it answers a `Socket.Connect` that follows an
  earlier CONNECT on the connection, the Go client cannot tell it from the crossing
  DISCONNECT above and the `Socket` keeps waiting for a reply.
- A CONNECT to a namespace without a registered handler is answered with an ERROR packet
  (`4/<nsp>,"Invalid namespace"`) and the connection stays open. No `OnError` is called.
  The name is repeated as received. socket.io 2.5.0 parses the name as a URL path: it
  removes whitespace at the end of the name, sends a space, a tab, CR and LF inside the
  name as `%20`, `%09`, `%0D` and `%0A`, drops `#` and what follows it, and turns `\` into
  `/`. For a name without whitespace, `#` or `\` the two replies are the same.
  A namespace name longer than 1024 bytes is not answered, so that the server does not
  echo it; the reference echoes a name of any length. The
  [`logger` package documentation](../logger/logger.go) lists the levels of the records
  that a peer's packets and requests cause.
- Binary attachments are replaced by `{"_placeholder":true,"num":N}` and sent as
  following binary frames; on the Go side they map to `parser.Buffer`.
- The server sends no EVENT named `connect`, `disconnect`, `disconnecting` or
  `error` and discards incoming ones
  ([lifecycle names](V1.md#connections-and-namespaces),
  [broadcasts](V1.md#rooms-and-broadcasting)). socket.io-client 1.7.4 and 2.5.0 send
  `disconnecting` as an ordinary event. socket.io 2.5.0 keeps these four names
  local for `socket.emit` and for a broadcast started from a socket
  (`socket.to(room).emit`, `socket.broadcast.emit`), where it runs the sender's
  listeners and none of the recipients'. Its namespace or room broadcast (`io.emit`,
  `io.to(room).emit`) sends `error`, `disconnect` and `disconnecting` to the clients
  and keeps `connect` local. The Go client's local names are listed in
  [V1.md](V1.md#connections-and-namespaces).
- Event handlers return values become the ACK payload; an ACK packet is sent when the
  client requested an ack and a listener handled the event. Emitting with a trailing
  function argument registers an ack callback; it runs for the first ACK with its id,
  and a repeated ACK id is ignored, as in the reference. What follows a
  decode error of an untyped handler's arguments depends on the error, not on the
  JSON value: `encoding/json` returns a `*json.UnmarshalTypeError` for a value that
  does not fit the Go type, such as a string for an `int` parameter or struct field.
  When an event's arguments do not
  decode into an untyped handler's parameter types with a `*json.UnmarshalTypeError`,
  for example a string for an `int`, the handler does not run and the connection stays open. This holds for
  the server and for the Go client alike. If the peer requested an ack, the
  receiving side answers with the error ACK of acknowledged typed descriptors
  (`NewAckEvent`), `3<id>[{"code":"invalid_payload","message":"decode argument 0:
  json: cannot unmarshal string into Go value of type int"}]`. The message is
  `decode argument <index>: ` followed by the `encoding/json` error of the Go
  toolchain the receiver was built with; the example is the text of the default
  `encoding/json`, and a build with `GOEXPERIMENT=jsonv2` can word it differently. A
  JavaScript callback, or the callback of a Go `Emit` with an acknowledgement, is called
  with that object as its only argument, and `EmitWithAck` returns a
  `*RemoteError` with code `invalid_payload`; without an ACK id nothing is sent. The decode error goes to `OnError` in both cases. A Go callback whose
  parameters cannot decode that error object reports a decode error instead of
  being called. A binary
  attachment where an `int` is expected is such an error as well. Any other error decoding the arguments for an untyped handler, such as
  the one `Time.UnmarshalJSON` returns for `"bad"` or an attachment sent as a text
  frame, closes the connection without an ACK after the `OnError` call. The
  arguments of an ACK decoded into an `Emit` callback follow the same rule: the
  error is reported to `OnError`, the callback is not called, and the connection
  closes unless the error is a `*json.UnmarshalTypeError`. Which error a value
  produces is decided by `encoding/json` and can differ under `GOEXPERIMENT=jsonv2`.
  A missing argument is zero-filled and extra arguments are ignored, so
  the handler runs and its return value is the ACK. A packet that is not valid
  (an event payload that is not an array) closes the
  connection and sends no ACK. The reference server has no equivalent, because its
  handlers accept any arguments.
- A server handler result of type `error` is encoded in its ACK position as `null`
  when nil and otherwise as `{"code":"handler_error","message":"<err.Error()>"}`,
  or with the code and message of a `*RemoteError`; for example a
  `func(Conn) error` returning `errors.New("bad thing")` answers
  `3<id>[{"code":"handler_error","message":"bad thing"}]`, and a
  `func(Conn) (string, error)` answers `3<id>["",{"code":"handler_error",...}]`
  ([usage](V1.md#handler-errors-and-panics)). A reference listener has no return
  value; `ack(new Error("bad thing"))` there sends `[{}]`, because an `Error`'s
  message is not an enumerable property.
- An ERROR payload is always a JSON string: `err.Error()` for a connect or event
  middleware rejection or an `OnConnect` error, for example `4"rejected"`,
  `internal error` when that callback panicked, and `Invalid namespace` for an
  unknown namespace. Additional error data is not
  sent, even when the error value implements `json.Marshaler`. As a known
  compatibility limitation, socket.io 2.5.0 instead sends `err.data` when it is
  set, which can be any JSON value, and `err.message` otherwise.
- A recovered panic never sends its value: the peer receives `internal error` in
  the ERROR packet of a connect or event middleware, `OnConnect` or `OfFunc` match
  function panic, and in the `handler_panic` error ACK of a typed handler; an
  untyped handler or ACK callback panic closes the connection without a reply
  ([usage](V1.md#handler-errors-and-panics)). socket.io 2.5.0 recovers none of
  these and never sends a thrown error either: an exception thrown in an event
  listener, a packet middleware (`socket.use`), an ACK callback, a `connection`
  listener, a `disconnect` listener or root namespace middleware (`io.use`) is an
  uncaught exception of the Node process, and one thrown in the middleware of any
  other namespace closes the client's transport.
- Namespace query strings (`0/nsp?x=1`) are parsed into `Header.Query` and merged into
  `Handshake().Query` of that socket.
- The reference server queues outbound packets without a bound. This server bounds
  the queue per connection with `WithWriteBufferSize` (1024 packets by default), so a
  burst that must be queued at once, such as one handler's emits over polling, has to
  fit the bound. `ErrWriteBufferFull` documents the overflow behavior. As in the
  reference, broadcasts that select a socket reach it from the time its connection
  handler (`OnConnect`) starts and are written after its CONNECT. Unlike the
  reference's synchronous listener, `OnConnect` may block; packets addressed to the
  socket meanwhile, broadcasts from other sockets included, wait for it to return
  and count toward the bound.

A Socket.IO packet may contain at most 10 binary attachments. Encoding counts
only attachments referenced by the encoded JSON and rejects a larger packet
before writing any frames; decoding rejects a header declaring more than 10
attachments. The encoder writes the struct fields that `encoding/json` would write,
with its rules for embedded and unexported fields, and finds attachments only in
those fields.
Except for `parser.Buffer`, values implementing JSON or text marshaling use
their marshaled representation; their fields are not inspected for binary
attachments.

## Redis cluster interoperability

The v1 Redis adapter speaks the broadcast and request protocol of
`socket.io-redis` 5.4.0 with `socket.io` 2.5.0: MessagePack event envelopes with
binary values, room unions, socket exclusions and delivery flags; JSON cluster
queries and remote join/leave/disconnect/custom requests. Go and Node instances
can share a standalone Redis Pub/Sub cluster. Mixed-peer namespace names must be
preserved by Node's URL-path parsing and must not contain `#`. Node 2.5 CONNECT
parsing strips URL fragments, and Node Redis 5.4.0 prefix-matches request channels:
a request for `/cluster#other` can execute against `/cluster`. Such names are
unsupported in mixed clusters, including administrative requests; Go cannot fix
routing performed by an unmodified Node peer.

Go-only adapters route requests by exact channel and namespace. Broadcast namespace
identity is checked from the packet independently of channel separators, including
`#`; that broadcast check does not repair Node's request routing. Custom payloads are JSON,
not binary, matching the reference adapter.

Redis broadcast envelopes must contain one complete MessagePack value. Declared
lengths must fit the message, and nesting is limited to 1000 levels before decoding.
Malformed envelopes are discarded.

Redis Pub/Sub provides no replay during disconnection. Queries are bounded,
non-atomic snapshots; context-aware operations report timeouts and partial results.

### Upgrading from upstream Go Redis adapters

The Redis adapter is wire-incompatible with `googollee/go-socket.io` v1.7.0.
Although both use `socket.io` as their default prefix, their channel names and
broadcast codecs differ. The `%s` placeholders below are, in order, the prefix, the
namespace and (in the upstream key) the instance ID:

| Item | Upstream Go v1.7.0 | This fork |
| --- | --- | --- |
| Subscription pattern | `%s#%s#*` | `%s#*` |
| Key | `%s#%s#%s` | `%s#%s#` |
| Request channel | `%s-request#%s` | `%s-request#%s#` |
| Broadcast codec | JSON | MessagePack |

Do not run old and new Go instances with the same prefix during an upgrade.
For a shared non-root namespace, any fork broadcast published on the namespace
channel, to the whole namespace or to more than one room, stops every upstream
peer's Redis dispatcher in that namespace on a decode error. A single-room
broadcast does the same when the room name, or its last `#`-separated segment,
equals the namespace name. Those peers then receive no broadcasts and answer no
cluster requests; their `Server.RoomLen` and `Server.Rooms` calls block without a
timeout.
The fork discards upstream messages it cannot decode.

Root-namespace broadcasts are lost in both directions but do not stop upstream
dispatchers. This fork normalizes the root namespace to `/`: its root channels
(`socket.io#/#…`) do not match upstream's root subscription (`socket.io##*`),
which uses an empty namespace. Upstream root broadcasts (`socket.io##<uid>`) do not
match the fork's root channel prefix (`socket.io#/#`), so the fork ignores them.

For a staged upgrade, give every new instance a distinct prefix, for example
`redisadapter.New(redisadapter.WithPrefix("socket.io-fork"))`. Old and new fleets
are then separate clusters: broadcasts and room queries do not cross between
them. Move clients to the new fleet and retire the old instances before reusing
the original prefix. Redis Pub/Sub is shared across database numbers, so changing the
Redis database alone does not isolate fleets. Alternatively, stop all old
instances before starting the new fleet with the original prefix; upgrade every
instance together without an overlap.

## JSONP

The v1 Engine.IO transport supports XHR polling and websocket, without JSONP.
The `j` query parameter is ignored and the response is an ordinary polling
payload, not a JavaScript callback. A JSONP form POST (`d=`) is rejected with
HTTP 400. Clients must use XHR polling or websocket.

## Admin UI

The official `@socket.io/admin-ui` requires Socket.IO protocol v5 over Engine.IO v4.
The v1 module implements Socket.IO v4 over Engine.IO v3 and cannot host it.
