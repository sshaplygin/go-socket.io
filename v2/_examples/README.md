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
| [`gradual-migration`](gradual-migration/README.md) | one server for the clients of v1 and v2, for an application that cannot update all clients at once |
| [`admin`](admin/README.md) | a server with the official Socket.IO Admin UI beside it |
| [`observability`](observability/README.md) | OpenTelemetry traces, metrics and trace IDs in the log records |

Three examples do not build yet, because they are written against the v1 API: `client` waits for the Go
client of v2, and `redis-adapter` and `redis-adapter-unix-socket` for its Redis adapter
([docs/ROADMAP.md](../../docs/ROADMAP.md), 2.3C and stage 4b). The [examples of v1](../../_examples/README.md)
have them for v1.

## The chat

The chat is a port of the
[Socket.IO chat example](https://github.com/socketio/socket.io/tree/main/examples/chat) (MIT license; the
headers of the files have the commit). Its examples differ in how they mount the server and end it.
Open <http://localhost:8000> in two tabs, or <http://localhost:8000/public/> for `gin-gonic`, `gin-cors`
and `gf`.

- `chat.go` has the events and payloads of `index.js` of the original, in the function `registerChat`.
- `lifecycle.go` opens the addresses, waits for SIGINT or SIGTERM and shuts down Socket.IO and then HTTP.
  GoFrame has an HTTP server of its own, so `gf` does this in `main.go`.
- `asset/` has the page (license: `asset/LICENSE-socket.io-chat`). It loads jQuery and `socket.io-client`
  4.8.4, the latter from jsDelivr with an integrity hash, so it needs network access.

Every module has its own copy of `chat.go` and `lifecycle.go`. `make examples` fails when a copy differs
from that in `default-http`, so change all of them together.

`-addr` sets the address, `:8000` by default; with port 0 the system chooses the port. The first line of
the output with `Listening on http://` has the address. An example ends with status 0 on SIGINT and
SIGTERM, and panics when it fails.

## Tests

In `v2/`, with Node and golangci-lint:

```sh
make examples-deps   # installs the clients that package-lock.json pins
make examples        # vet, format, lint and tests of every example
```

`chat-test.mjs` starts each example with the chat, uses it with `socket.io-client` 4 on polling, on
websocket and with the upgrade, and ends it with SIGTERM. For one example:

```sh
node v2/_examples/chat-test.mjs v2/_examples/gin-gonic
```
