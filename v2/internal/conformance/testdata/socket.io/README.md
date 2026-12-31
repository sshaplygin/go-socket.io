# socket.io-client against the Go server, and the Go client against socket.io

Cases of `socket.io-client` 4.8.4 against `socketio.Server`, over polling, over websocket and
with the upgrade. The same cases run against `socket.io` 4.8.4 where the Go server behaves as
Node, so the expected events are those of Node. The other way round, package `client` runs against
`socket.io` 4.8.4 ([The Go client](#the-go-client)). The versions are exact, and other installed
versions fail the test. From `v2/`:

```sh
make conformance-deps conformance
```

| File | Content |
| --- | --- |
| `client.mjs` | the client process of a case |
| `server.mjs` | the reference server of a case, and the server for the Go client |
| `../../node_test.go` | the Go server, the processes and the comparison |
| `../../connect_test.go` | cases: how a client connects, is rejected and leaves |
| `../../events_test.go` | cases: events, acknowledgements in both directions, binary data, rooms and broadcasts |
| `../../errors_test.go` | cases: failures, both conventions of an acknowledgement, `OnError` and the data of a rejection |
| `../../end_test.go` | cases: `Socket.Close`, and a restart of the server after `Shutdown` |
| `../../handshake_test.go` | the handshake of a socket on both servers; no case and no client of Node |
| `../../goclient_test.go` | the Go client: its harness and its cases |
| `../../goclient_sockets_test.go` | the Go client: cases with several namespaces on one connection and with volatile messages |
| `../../goclient_offset_test.go` | the Go client: the events of a server with and without connection state recovery |

A case is a `nodeCase`: `setup` for the Go server, `script` for the client, the expected
events of both sides by namespace and, where Node does the same, `reference` for its server.
A stage adds a file `<name>_test.go` with the build tag `conformance` and one test that calls
`runNodeCases`.

A case with `restart` has a second Go server with the same `setup`. With the step `restart` it
takes over the address, and then `Shutdown` ends the first one, so the client finds a server at
once. With the step `stop` `Shutdown` ends the first one, which then refuses every client with
503 until the step `start` brings the second one. The other steps are those of the server that
has the address.

A script is the body of an async function. It ends when it has awaited what the case is about.
A failed assertion or a `throw` fails the case with its message; that is how a script checks a
value that is not a recorded event, such as the result of an acknowledgement.

| Name | Use |
| --- | --- |
| `socket(nsp, options)` | `manager.socket`, with its events recorded |
| `connected(socket)` | waits until the socket is connected |
| `next(emitter, event)` | waits for the next `event` |
| `upgraded()` | waits until the session is open and has its last transport |
| `call(step)` | runs `steps[step]` of the Go server and waits for its end; several can run at a time |
| `assert` | `node:assert/strict` |
| `manager` | the `Manager` |

Recorded events of the client are `connect`, `disconnect <reason>`, `event <arguments>` and
`connect_error <message> <data>`, without the data if there is none and with ` (active)` if the
client tries again by itself. Those of the server are `middleware <auth>`, `connect` (the start
of `OnConnect`), `replaced` (the end of a callback whose CONNECT a later one has replaced),
`error <text>` (`OnError`) and `disconnect <reason>`. A callback for an acknowledgement is an
argument of the event and is recorded as `null`.

## The Go client

`TestGoClientNodeServer` runs each `goClientCase` over polling and over websocket: `server` is a script
for `server.mjs`, `serverOptions` has the options of its `Server` in JSON, `namespaces` are those to which the clients connect, one client for each, and `script`
is a Go function. `socket(name)` in it gives another namespace on the connection of the client of `/`. The expected events have the form of those above, and `LOST` too. The events of a Go client
are `connect`, `disconnect <reason>`, `error <text>` (`OnError`) and what the handlers of the script
record.

A script for `server.mjs` has `io`, `assert`, `use(namespace, middleware)`, which records and can reject, and
`track(...namespaces)`, which records `connect` and `disconnect <reason>`. An assertion that fails there ends the
process and with it the case. A line `{ nsp, socket, event }` that it prints is an event too.

The clients dial a proxy, so that a script can end the server (`stop`) and start another one with the same address
(`start`). After the script the harness closes the clients and waits for the expected events of both sides.

## Order of the events of the server

The server has one socket for each CONNECT, and a case lists the events of each socket. The
order inside a socket is exact. The order of the list has no meaning: the server calls the
callbacks of two sockets from different goroutines. `docs/ROADMAP.md` 2.3 orders them in two
places only:

- A CONNECT that replaces a pending one waits for the callbacks of the pending one. A case about
  this sets `replaced`, and then the events of the two sockets must not mix. It shows a server
  that does not wait for the middleware or `OnConnect`; `OnDisconnect` of the replaced socket is
  left to `TestConnectTask` of the root package.
- A CONNECT above `MaxConcurrentConnects` waits for a slot. No case asserts this.

If a case needs another order between two sockets, its script waits for the event that makes it.

## End of a case

After the script the client goes on in two steps:

1. It waits until the server has recorded the events that the case expects.
2. It waits until no event has arrived for 200 ms, and then closes its connection.

The 200 ms are a time, but they cannot fail a correct server: they only bound how late a packet
that should not have been sent is still noticed. If the sockets of the client have all given
up, the client has closed the connection itself, and nothing can arrive any more.

A connected socket therefore ends with `transport close` on the server. A case also fails when
the client never upgraded although it should, after 20 s, and after 1 MiB of output, which
bounds the memory of a client that gets events without end. The message has the events up to
then, the steps that have not returned and the end of the stderr of the process. Node missing
is a failure too.

Apart from the 200 ms, wait for an event or a `call`, never for a time.
