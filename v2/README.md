# go-socket.io v2

The v2 module of go-socket.io, `github.com/sshaplygin/go-socket.io/v2`: a
[Socket.IO](https://socket.io) server and client for Go with a typed event API, for Socket.IO
protocol v5 over Engine.IO protocol v4. Engine.IO is included as the `engineio`
sub-package.

**Status.** The v2 module is in development and not usable for an application yet. Its root
package declares the typed v2 API (signatures in [docs/API.md](../docs/API.md)). A server
accepts Engine.IO sessions over polling and websocket, connects their clients to the
namespaces it has created and shuts down. The application can authenticate a client, accept
or reject it and learn of its end, handle its events with typed handlers, send events, wait for
acknowledgements, broadcast to rooms, read the handshake of a socket and store data with it,
handle the errors, close the connection of a client and observe all of it with hooks. The Go client,
package `client`, connects to one namespace of a server of this module or of Node, sends and handles events, waits for
acknowledgements and reconnects after the loss of its session. The working v1 server and client are the module at the
repository root, `github.com/sshaplygin/go-socket.io`: see the [v1 README](../README.md).

This is a maintained fork of the archived `googollee/go-socket.io`. The plan for v2 is in
[docs/ROADMAP.md](../docs/ROADMAP.md).

![Build Status](https://github.com/sshaplygin/go-socket.io/workflows/CI/badge.svg)
[![GoDoc](https://pkg.go.dev/badge/github.com/sshaplygin/go-socket.io/v2.svg)](https://pkg.go.dev/github.com/sshaplygin/go-socket.io/v2)
[![License](https://img.shields.io/badge/license-BSD--3--Clause-blue.svg)](../LICENSE)

## Compatibility

| Server | Socket.IO protocol | Engine.IO protocol | JavaScript client |
| --- | --- | --- | --- |
| v1 (repository root) | v4 | v3 | `socket.io-client` 1.x and 2.x |
| v2 (this module, in development) | v5 | v4 | `socket.io-client` 3.x and 4.x |

Details and deviations: [docs/V2_PROTOCOL.md](../docs/V2_PROTOCOL.md), with the list of what is
[not implemented](../docs/V2_PROTOCOL.md#not-implemented).

To move an application from v1, follow the [migration guide](../docs/MIGRATION.md).
[cmd/socketio-migrate](cmd/socketio-migrate/main.go) rewrites most of the Go code of a server.

Hooks for metrics and traces, log records and payload previews:
[docs/OBSERVABILITY.md](../docs/OBSERVABILITY.md). [contrib/otel](contrib/otel/README.md)
connects the hooks to OpenTelemetry, and the example
[_examples/observability](_examples/observability/README.md) shows it with Jaeger and Prometheus
metrics. [contrib/admin](contrib/admin/README.md) connects a server to the official Socket.IO Admin
UI, as in the example [_examples/admin](_examples/admin/README.md); its contract is
[docs/ADMIN_UI.md](../docs/ADMIN_UI.md).

## Install

No v2 release is tagged yet; follow `master`:

```sh
go get github.com/sshaplygin/go-socket.io/v2@master
```

The other application examples in [_examples/](_examples/README.md) are written against the v1
API and do not build against this module until they are migrated. API reference:
[pkg.go.dev](https://pkg.go.dev/github.com/sshaplygin/go-socket.io/v2).

## Contributing

See [CONTRIBUTING.md](../CONTRIBUTING.md) for the PR process and [CLAUDE.md](../CLAUDE.md) for
how to build and test.

## License

BSD 3-Clause, see [LICENSE](../LICENSE).
