# Examples

Each directory with a `go.mod` is a Go module of its own, which needs Go 1.26 or newer. Its `replace`
directives point to this checkout, so it runs with the library as it is here.

```sh
cd v2/_examples/<name>
go run .
```

Start an example in its own directory, because the chat takes its page from `../asset`.

| Directory | Shows |
| --- | --- |
| `default-http` | the chat on `net/http` |
| `gin-gonic`, `go-echo`, `iris`, `gf` | the chat on gin, echo, iris and GoFrame |
| `gin-cors` | the chat on gin for the page of another origin, `-allow-origin` |
| `graceful-shutdown` | the chat behind a load balancer: after SIGTERM `/ready` answers 503, and the shutdown follows after `-delay` |
| `pprof` | the chat, with the profiles of the process at `/debug/pprof/` on `-debug-addr` (`127.0.0.1:8001`) |
| `dockerize-default-http` | the chat in a [Docker image](dockerize-default-http/README.md) |
| `client` | the [Go client](#the-go-client) in the chat of another example |
| [`gradual-migration`](gradual-migration/README.md) | one server for the clients of v1 and v2, for an application that cannot update all clients at once |
| [`admin`](admin/README.md) | a server with the official Socket.IO Admin UI beside it |
| [`chat`](chat/README.md) | a chat with rooms, history, presence, direct messages and images, a client for the terminal and one that measures the latency under load |
| [`observability`](observability/README.md) | OpenTelemetry traces, metrics and trace IDs in the log records |

`smoke` has no program, but a [test](#tests) of the others.

`redis-adapter` and `redis-adapter-unix-socket` do not build yet: they are written against the v1 API and
wait for the Redis adapter of v2 ([docs/ROADMAP.md](../../docs/ROADMAP.md), stage 4b). The
[examples of v1](../../_examples/README.md) have them for v1.

## The chat

The chat is a port of the
[Socket.IO chat example](https://github.com/socketio/socket.io/tree/main/examples/chat) (MIT license; the
headers of the files have the commit). Its examples differ in how they mount the server and end it.
Open <http://localhost:8000> in two tabs, or <http://localhost:8000/public/> for `gin-gonic`, `gin-cors`
and `gf`. The example `chat` has it at <http://localhost:8090/upstream/>, with the page of a later commit.

- `chat.go` has the events and payloads of `index.js` of the original, in the function `registerChat`.
- `lifecycle.go` opens the addresses, waits for SIGINT or SIGTERM and shuts down Socket.IO and then HTTP.
  GoFrame has an HTTP server of its own, so `gf` does this in `main.go`.
- `asset/` has the page (license: `asset/LICENSE-socket.io-chat`). It loads jQuery and `socket.io-client`
  4.8.4, the latter from jsDelivr with an integrity hash, so it needs network access.

Every module that builds has its own copy of `chat.go` and `lifecycle.go`. `make examples` fails when a copy differs
from that in `default-http`, so change all of them together.

`-addr` sets the address, `:8000` by default; with port 0 the system chooses the port. The first line of
the output with `Listening on http://` has the address. An example ends with status 0 on SIGINT and
SIGTERM, and panics when it fails.

## The Go client

`client` adds a user to the chat of a running example, sends one message, waits for its acknowledgement
and prints the events of the chat:

```sh
cd v2/_examples/client
go run . -addr http://127.0.0.1:8000 -name gopher -message hello
```

- **The server restarts.** The client reconnects, by default without end, and adds its user again, because
  each connection is a new socket for the server.
- **The server rejects the client.** The path of `-addr` is the namespace, so
  `-addr http://127.0.0.1:8000/missing` shows it: the program prints `rejected: Invalid namespace` and
  panics with the error. It fails in the same way when no server answers the first connection or when
  the server disconnects it.
- **SIGINT or SIGTERM.** The client leaves the chat and the program ends with status 0.

The [reference of package client](https://pkg.go.dev/github.com/sshaplygin/go-socket.io/v2/client) has
the options and callbacks.

## Tests

In `v2/`, with Node and golangci-lint:

```sh
make examples-deps   # installs the clients that package-lock.json pins
make examples        # vet, format, lint and tests of every example
```

`chat-test.mjs` starts each example with the chat, uses it with `socket.io-client` 4 on polling, on
websocket and with the upgrade, and ends it with SIGTERM, when a client over polling has a message that it has
not fetched. It then starts each example again with such a client that never fetches its message: the example
ends with status 0 after the 10 seconds of its shutdown and a warning. It also checks `/ready` of
`graceful-shutdown`, the profiles of `pprof`, and the namespace `/chat` of `chat` with the script of its page, which it
runs without a browser. For one example:

```sh
node v2/_examples/chat-test.mjs v2/_examples/gin-gonic
```

`TestFrameworkSmoke` in `smoke/` starts `default-http`, `gin-gonic`, `go-echo`, `iris` and `gf`, logs in to
each with the Go client over websocket and ends it with SIGTERM. `TestClientExample` does the same with
`client`, once for each signal. Both skip on Windows, which has no such signal.
