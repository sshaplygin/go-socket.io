# Socket.IO Admin UI for go-socket.io v2

Connects a go-socket.io v2 server to the official
[Socket.IO Admin UI](https://github.com/socketio/socket.io-admin-ui): statistics, and in development mode
the sockets, rooms and events of every client, with commands to move and disconnect them. This is a
module of its own, `github.com/sshaplygin/go-socket.io/v2/contrib/admin/v2`.

**Status.** In development, without a release. It covers one server with the memory adapter.

```go
import (
	"context"
	"errors"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	admin "github.com/sshaplygin/go-socket.io/v2/contrib/admin/v2"
)

// newServer takes the bcrypt hash of a password, what `htpasswd -nBC 10 admin` prints after "admin:" for
// example.
func newServer(ctx context.Context, hash []byte) (*socketio.Server, *admin.Admin, error) {
	login, err := admin.BasicAuth("admin", hash)
	if err != nil {
		return nil, nil, err
	}
	opts, instrumentation, err := admin.Instrument(socketio.Options{}, admin.Options{Authenticate: login})
	if err != nil {
		return nil, nil, err
	}
	srv, err := socketio.NewServer(opts) // from the returned options
	if err != nil {
		return nil, nil, errors.Join(err, instrumentation.Close())
	}
	if err := instrumentation.Start(ctx, srv); err != nil {
		return nil, nil, errors.Join(err, srv.Close(), instrumentation.Close())
	}
	return srv, instrumentation, nil
}
```

[example_test.go](example_test.go) has the same function for a UI on another origin. After `Server.Shutdown` or `Server.Close` call `Admin.Close`, which waits for the goroutines of the module. Until
`Admin.Close` the default `ServerID` is taken, also after an error of `NewServer` or `Start`, and another
`Instrument` of the process that uses it fails.

## The UI

The module works with the unchanged UI of `@socket.io/admin-ui` 0.5.1 (commit
`232d87af04777b108725bd70c248b5e929a5057d`). <https://admin.socket.io> serves that build, and `ui/dist` of the
[npm package](https://www.npmjs.com/package/@socket.io/admin-ui/v/0.5.1) has its files for a static file
server. The server URL in the UI is that of the server without a namespace.

By default a server accepts browsers of its own origin only. For a UI on another origin set
`CheckOrigin` of both transports; it applies to every namespace of the server:

```go
origin := func(r *http.Request) bool {
	o := r.Header.Get("Origin")
	return o == "" || o == "https://app.example.com" || o == "https://admin.socket.io"
}
opts.Engine.Transports = []transport.Transport{
	&polling.Transport{CheckOrigin: origin},
	&websocket.Transport{CheckOrigin: origin},
}
```

[_examples/admin](../../_examples/admin/README.md) has a server, a page and the UI in Docker Compose.

## Options

| Option | Default | |
| --- | --- | --- |
| `Authenticate` | none | required, unless `DisableAuth` is set. `BasicAuth` has one username and a bcrypt hash |
| `Mode` | `ModeProduction` | statistics only. `ModeDevelopment` sends handshakes, data and event arguments of every client to each admin, and its cost grows with the event rate |
| `AllowCommands` | false | the server ignores every command |
| `Namespace` | `/admin` | |
| `ServerID` | the host name | needs a value of its own for each server that shares a host name, and one that survives a restart |
| `Sessions`, `SessionTTL` | in memory, 24 h | the login after a page load. A restart forgets the sessions in memory |
| `RedactNames`, `RedactData`, `RedactArguments` | `DefaultRedactNames()`, none, none | what development mode hides. The headers `authorization` and `cookie` and the payload of the CONNECT are never sent |
| `MaxDevelopmentClients`, `MaxSockets` | 8, 1000 | the admin clients in development mode, and the sockets that each of them sees |
| `QueueRecords`, `QueueBytes`, `MaxPayloadBytes`, `CommandTimeout` | 8192, 8 MiB, 64 KiB, 5 s | the bounds of the queue of a development client, of the arguments of an event and of a command |

There is no rate limit for logins. A server that is open to the internet limits access to its path, or
in an `AuthFunc` of its own.

[docs/ADMIN_UI.md](../../../docs/ADMIN_UI.md) owns the contract: the events, the authentication, the
redaction, what happens on an overflow and how to revoke access.

## Tests

In `v2/`, `make contrib` runs the tests of the module, and `make admin-browser` those with the UI in a
headless Chrome, after `make admin-browser-deps` has installed the pinned npm packages.
