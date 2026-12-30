# socket.io-client against the Go server

Cases of `socket.io-client` 4.8.4 against `socketio.Server`, over polling, over websocket and
with the upgrade. The same cases run against `socket.io` 4.8.4 where the Go server behaves as
Node, so the expected events are those of Node. The versions are exact. From `v2/`:

```sh
make conformance-deps conformance
```

| File | Content |
| --- | --- |
| `client.mjs` | the client process of a case |
| `server.mjs` | the reference server of a case |
| `../../node_test.go` | the Go server, the processes and the comparison |
| `../../connect_test.go` | cases: how a client connects, is rejected and leaves |

A case is a `nodeCase`: `setup` for the Go server, `script` for the client, the expected
events of both sides by namespace and, where Node does the same, `reference` for its server.
A stage adds a file `<name>_test.go` with the build tag `conformance` and one test that calls
`runNodeCases`.

A script is the body of an async function. It ends when it has awaited what the case is about.

| Name | Use |
| --- | --- |
| `socket(nsp, options)` | `manager.socket`, with its events recorded |
| `connected(socket)` | waits until the socket is connected |
| `next(emitter, event)` | waits for the next `event` |
| `upgraded()` | waits until the session is open and has its last transport |
| `call(step)` | runs `steps[step]` of the Go server and waits for its end |
| `manager` | the `Manager` |

Recorded events are `connect`, `disconnect <reason>`, `connect_error <message>` and
`event <arguments>` of the client, and `middleware <auth>`, `connect` (the start of
`OnConnect`) and `disconnect <reason>` of the server.

Rules that keep a case independent of the speed of the machine:

- Wait for an event or a `call`, never for a time. A step that needs the server to be on the
  last transport follows a CONNECT that was sent after `upgraded()`.
- After the script the client closes its connection if a socket is still active, so a connected
  socket ends with `transport close` on the server. If none is active, nothing is closed: the
  process ends by itself unless the client tries to connect again.
- With the upgrade, a client that never upgraded fails the case.
- A case fails after 20 s, or after 200 events, with the events that arrived and the
  expected ones. Node or its modules missing is a failure too.
