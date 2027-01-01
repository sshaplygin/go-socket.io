# Migrating from v1 to v2

This guide is for an application that uses the v1 module, `github.com/sshaplygin/go-socket.io`, for a
Socket.IO server or a Go client, and moves it to the v2 module,
`github.com/sshaplygin/go-socket.io/v2`. An application on the archived `googollee/go-socket.io`
moves to v1 first ([Upstream](#upstream)).

Three things change:

- **The wire protocol.** V2 speaks Engine.IO 4 and Socket.IO 5. The clients have to move too:
  `socket.io-client` 1.x and 2.x cannot connect to v2, and 3.x and 4.x cannot connect to v1. See
  [Wire upgrade](#wire-upgrade), and [Gradual migration](#gradual-migration) if you cannot update
  all clients at once.
- **The Go API.** Events have types, `Conn` is `*Socket`, and calls take a context and return errors.
  A [tool](#the-migration-tool) rewrites most of a server and of a Go client; the [mapping](#mapping)
  has each declaration.
- **Behaviour.** Some code compiles after the rewrite and does something else. Read
  [Behaviour that changes](#behaviour-that-changes) before you deploy, [Panics](#panics) and
  [Access](#access) first.

V2 needs Go 1.26. It has no Redis adapter yet, so an application that runs several instances behind
one Redis stays on v1. [Features not carried](#features-not-carried) has the rest.

Go blocks that begin with `// v1` are code for v1, those that begin with `// v2` are code for v2.

## Steps

1. Update to the latest v1 and commit. The project has to build.
2. Decide how the clients move: all at once, or [gradually](#gradual-migration).
3. Run the commands of [the tool](#the-migration-tool). Read the diagnostics and the edits before you
   apply them. The last commands change the requirement to v2.
4. Correct what does not build. Each such place has a diagnostic of category C or an identifier that
   starts with `TODO_socketio_migrate_`.
5. Go through the diagnostics of category B and through
   [Behaviour that changes](#behaviour-that-changes).
6. Update the [JavaScript clients](#javascript-client), and tests and probes that have `EIO=3` in a URL.
   Both have a diagnostic of category C too, but the build does not fail there.
7. Test with real clients, over polling and over websocket, from a page of another origin if you
   have one.

## The migration tool

`socketio-migrate` rewrites Go code in place. No version of v2 or of the tool is tagged yet: use
`master` for `<version>`.

```sh
# print the diagnostics and the edits, change nothing
go run github.com/sshaplygin/go-socket.io/v2/cmd/socketio-migrate@<version> -fix -diff ./...
# apply the edits
go run github.com/sshaplygin/go-socket.io/v2/cmd/socketio-migrate@<version> -fix ./...
go get github.com/sshaplygin/go-socket.io/v2@<version>
go mod tidy
go vet ./...
```

- The project has to build with v1 when the tool runs. After the edits it does not, so the tool works
  once: to run it again, restore the code first.
- Without `-fix` the tool prints diagnostics only, and `-diff` has no effect.
- If the `go` line of your `go.mod` is later than the Go that built the tool, the tool ends with a long
  list of errors `package requires newer Go version go1.26 (application built with go1.25)`. Also
  `go run <package>@<version>` selects the Go toolchain of the tool, not that of your project. Name one that
  is new enough: `GOTOOLCHAIN=go1.26.0 go run ...`.
- `go run` returns 1 after an error of the tool and also when there is a diagnostic, with or without
  `-fix`. In the second case the last line of its output is `exit status 3`, the status of the tool.
- It rewrites the packages that you name, with their tests, and no others.
- A file that the current `GOOS`, `GOARCH` or build tags leave out is not rewritten and has no
  diagnostic. Look for the v1 import path after the run.
- A `replace` line of your `go.mod` for the v1 path does not apply to the `/v2` path, which is another
  module. `go mod tidy` keeps the line: remove it when nothing imports v1 any more.

Each diagnostic ends with a category and a link into this guide:

| Category | Meaning | What to do |
| --- | --- | --- |
| A | A mechanical edit | Nothing |
| B | An edit whose behaviour or form needs a review | Read the diagnostic and the section it links to |
| C | A use of v1 that the tool does not rewrite. The diagnostic says what to use | Write the v2 form; the build with v2 fails at the place |

Where the tool cannot finish an edit, and where v2 has the same name with another meaning, it leaves an
undefined identifier `TODO_socketio_migrate_<reason>`. The build stops there, so code with another
meaning cannot build by accident.

Two diagnostics of category C are notices for places where the build does not fail: one in each package
that uses v1, about the [JavaScript clients](#javascript-client), and one for each string with `EIO=3`, as
in the URL of a test or a probe ([Wire upgrade](#wire-upgrade)).

*Errors.* Many v2 calls return an error where v1 had none. For a construction or a registration the
tool returns the error when the function around it has an error as its last result. Otherwise it writes
`panic(err)`, with a diagnostic of category B: change the function to return the error, and end the
server with `server.Close()` when a registration after `NewServer` fails. For `Join`,
`Leave`, `RoomLen` and the emits it discards the error, as v1 did.

*Contexts.* The tool passes the `ctx` of the handler or callback around the call, else a
`context.Context` parameter of the function, else `s.Context()` of the socket, else
`context.Background()`. A `Connect` of the Go client and an emit on the client itself do not get the `ctx`
of a callback of that client, because it ends with the connection.

## Mapping

The tables have the v1 form, the v2 form and the [category](#the-migration-tool) of the tool. `ctx` is a
`context.Context`, `s` is the socket, `nsp` is the `*socketio.Namespace`. The tool reports every other
exported name of v1 as category C with a link to this section; [Everything else](#everything-else) has
those that an application is likely to use.

### Manual

The tool does not rewrite a file that uses cgo or has `//line` directives. The file gets one diagnostic,
and you write its changes with the tables below.

### Imports

| V1 package | V2 package | Category |
| --- | --- | --- |
| `go-socket.io` | `go-socket.io/v2` | A |
| `client`, `engineio`, `engineio/transport`, `engineio/transport/polling`, `engineio/transport/websocket`, `logger` | the same path below `v2/` | A |
| `parser` | `socketio.Binary` for `parser.Buffer`; `v2/parser` is another API | C |
| `adapter` | `socketio.Adapter` and `socketio.AdapterFactory`, another interface | C |
| `adapter/redis` | none yet | C |
| `engineio/client`, `engineio/parser` | below `v2/`, for `engineio` only; the APIs differ | C |
| `engineio/transport/browser` | none | C |

The package name stays `socketio`. A package of category C keeps its v1 import, with one diagnostic for
each file. That builds, because both modules can be in one program, but a v1 `engineio/client` cannot
connect to a v2 server.

### Upstream

The API of `github.com/googollee/go-socket.io` differs from that of v1, and the tool reports a file that
imports it without a rewrite. Move to v1 first, with
[its guide](V1.md#migrating-from-googolleego-socketio), and run the tool then.

### Options

`NewServer` takes a struct in place of functions, checks it and returns an error.

```go
// v1
server := socketio.NewServer(
	socketio.WithLogger(logger),
	socketio.WithEngineOptions(engineio.WithPingInterval(10*time.Second)),
)
```

```go
// v2
server, err := socketio.NewServer(socketio.Options{
	Logger: logger,
	Engine: engineio.Options{PingInterval: 10 * time.Second},
})
if err != nil {
	return err
}
```

A zero field has its default. A negative value is an error where v1 used the default. The server runs
from `NewServer` on. When a later step of your set-up fails, end it: `server.Close()` returns an error too.

| V1 option | V2 field or form | Category |
| --- | --- | --- |
| `WithLogger` | `Options.Logger` | A |
| `WithWriteBufferSize` | `Options.OutboundQueueGroups`, see [Queues](#queues-and-limits) | A |
| `WithCloseTimeout` | none: the ping timeout bounds the close of a connection, the context of `Shutdown` that of the server | B |
| `WithAdapter`, `Server.SetAdapter` | `Options.Adapter`, an `AdapterFactory` | C |
| `WithEngineOptions` | `Options.Engine`, an `engineio.Options` | A |
| `engineio.WithLogger`, `WithPingInterval`, `WithPingTimeout`, `WithUpgradeTimeout`, `WithTransports` | the field of the same name without `With` | A |
| `engineio.WithMaxHTTPBufferSize` | `engineio.Options.MaxPayload`; above 1 MiB raise `Options.MaxEventBytes` too, and above 8 MiB also `HandlerQueueBytes` and `OutboundQueueBytes` | A, B above 1 MiB or for a value that is not constant |
| `engineio.WithCORS` | none, see [CORS](#cors) | A |
| `engineio.WithCookieEnabled(false)` | none: v2 sets no cookie | A |
| `engineio.WithCookie`, `WithCookieEnabled(true)` | [not carried](#features-not-carried) | C |
| `engineio.WithUpgrades`, `WithPerMessageDeflate`, `WithHTTPCompression`, `WithCompressionThreshold` | [not carried](#features-not-carried) | C |
| `engineio.WithSessionIDGenerator`, `WithRequestChecker`, `WithConnInitor` | the field of the same name without `With`. The `RequestChecker` runs for more requests than in v1: [Access](#access) | C |
| `engineio.WithHooks` | `engineio.Options.Hooks`, another set of functions: [OBSERVABILITY.md](OBSERVABILITY.md) | C |
| a list of options that is built at run time | build an `Options` value | C |

An option of category C stays in the literal as the value of the field `TODO_socketio_migrate_option`.

### CORS

V1 accepts every origin by default, with credentials. V2 accepts another origin only when `CheckOrigin`
says so. Without it a browser page of another origin cannot use polling, and its websocket gets HTTP
403. This is what v1 did with `engineio.WithCORS(false)`. A page that comes from the host and port of the
server needs no `CheckOrigin`: nothing is left to do after the diagnostic. A proxy in front has to keep
the `Host` header, with which the websocket transport compares the origin.

Set `CheckOrigin` on both transports. It replaces the check of the same origin, so it has to accept the
pages of the server itself too. Let a request without an `Origin` through: clients that are no browsers send
none.

```go
// v2
checkOrigin := func(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" || origin == "https://app.example.com" {
		return true
	}
	u, err := url.Parse(origin)
	return err == nil && strings.EqualFold(u.Host, r.Host) // a page of this server
}
server, err := socketio.NewServer(socketio.Options{Engine: engineio.Options{
	Transports: []transport.Transport{
		&polling.Transport{CheckOrigin: checkOrigin},
		&websocket.Transport{CheckOrigin: checkOrigin},
	},
}})
if err != nil {
	return err
}
```

| V1 | V2 | Category |
| --- | --- | --- |
| `CheckOrigin` on both transports | the same | A |
| `engineio.WithCORS(false)` | remove it: this is the default | A |
| no option, or `WithCORS(true)`, and a transport without `CheckOrigin` | set `CheckOrigin` | B; the tool does not insert it |
| CORS headers that a middleware or a proxy writes in front of the server | `engineio.Options.DisableCORS`: the server then writes none. The websocket check does not change | none |

### Conn

`socketio.Conn` is an interface, `*socketio.Socket` a struct. A pointer to it can be a map key, as a
`Conn` could. Where your code declares an interface of its own for a `Conn`, see [Adapter](#adapter).

| V1 | V2 | Category |
| --- | --- | --- |
| `socketio.Conn` | `*socketio.Socket` | A |
| `s.ID()`, a `string` | `string(s.ID())`; `ID` returns a `SocketID`, which is a `Room` | A |
| `s.Close()`, `s.Connected()`, `s.Handshake()`, `s.LocalAddr()`, `s.RemoteAddr()`, `s.RemoteHeader()`, `s.URL()` | the same names; see [Socket and session](#socket-and-session) | A |
| `s.Disconnect()` | the same, with an error result that is always nil | A |
| `s.Namespace()` | `nsp.Name()` of the namespace on which the handler is registered | A, C outside of a handler |
| `s.Request()` | `s.Handshake()` | C |
| `s.EngineConn()` | none. `engineio.Options.ConnInitor` and the hooks see the Engine.IO connection; `s.Close()` closes it | C |

### Data

V1 kept a user value in `Conn.Context()`. In v2 `Socket.Context()` is a `context.Context` that ends
with the socket, and the user value is in `Data`.

```go
// v1
s.SetContext(&user{name: name})
if u, ok := s.Context().(*user); ok {
	log.Print(u.name)
}
```

```go
// v2
socketio.SetData(s, &user{name: name})
if u, ok := socketio.Data[*user](s); ok {
	log.Print(u.name)
}
```

| V1 | V2 | Category |
| --- | --- | --- |
| `s.SetContext(v)` | `socketio.SetData(s, v)` | A |
| `v, ok := s.Context().(T)` | `v, ok := socketio.Data[T](s)` | A |
| `v := s.Context().(T)` | `v, _ := socketio.Data[T](s)`: the zero value where v1 panicked | B |
| `s.Context()` | `socketio.Data[any](s)` | A |

`Namespace.RoomLen` and `Namespace.Sockets` encode the value of each socket they find as JSON, on the
goroutine that calls them. Unexported fields are not read. Do not change an exported field in place, because
the handler of another client can read it at the same time: store a changed copy with `SetData`. If the
value has a `MarshalJSON` that takes a lock instead, do not call `RoomLen` or `Sockets` while you hold that
lock: the call would wait for it for ever. In v1 `RoomLen` did not look at the value.

A value that `ConnInitor` stored in the Engine.IO connection was the first `Conn.Context()` in v1. In
v2 it is not carried over. Put it in the context of the HTTP request, whose values `Socket.Context()`
has, or set it in a middleware.

### Callbacks

Callbacks belong to a namespace, get a context and never a nil socket. Their registration returns an
error.

```go
// v1
server.OnConnect("/", func(s socketio.Conn) error { return nil })
server.OnDisconnect("/", func(s socketio.Conn, reason string) {})
server.OnError("/", func(s socketio.Conn, err error) {})
```

```go
// v2
if err := nsp.OnConnect(func(ctx context.Context, s *socketio.Socket) error { return nil }); err != nil {
	return err
}
if err := nsp.OnDisconnect(func(ctx context.Context, s *socketio.Socket, reason string) {}); err != nil {
	return err
}
if err := nsp.OnError(func(ctx context.Context, s *socketio.Socket, err error) {}); err != nil {
	return err
}
```

| V1 | V2 | Category |
| --- | --- | --- |
| `server.OnConnect(name, f)`, `server.Of(name).OnConnect(f)` | `nsp.OnConnect(f)` | A, B with a `panic(err)` |
| `OnDisconnect`, `OnError` | `nsp.OnDisconnect(f)`, `nsp.OnError(f)` | A, B with a `panic(err)` |
| `server.Use(name, f)`, `server.Of(name).Use(f)` | `nsp.Use(f)` with `func(ctx context.Context, s *socketio.Socket, auth json.RawMessage) error`, or `nsp.Use(socketio.Auth(f))` for credentials of a type | B; the tool names the third parameter `_` |
| a `disconnecting` handler | `s.LastRooms()` in `OnDisconnect`, below | C |
| `s.Use(f)`, middleware for each event | [not carried](#features-not-carried) | C |

**What the context ends with.** The `ctx` of a middleware and of `OnConnect` ends when `OnConnect` returns,
that of an event handler when the client leaves, and that of `OnDisconnect` not at all. An emit with a context
that has ended sends nothing and returns `context canceled`, which nobody sees when the error is discarded. So
a goroutine that `OnConnect` starts takes `s.Context()`, which ends with the socket. Here it asks the client a
question, whose answer cannot come before `OnConnect` has returned:

```go
// v2
question := socketio.NewAckEvent[socketio.Binary, socketio.Binary]("question").PlainAck()
confirmed := socketio.NewEvent[socketio.Binary]("confirmed")
err := nsp.OnConnect(func(_ context.Context, s *socketio.Socket) error {
	go func() {
		answer, err := question.EmitWithAck(s.Context(), s, socketio.Binary{0, 255, 2})
		if err != nil {
			log.Print(err)
			return
		}
		_ = confirmed.Emit(s.Context(), s, answer)
	}()
	return nil
})
if err != nil {
	return err
}
```

A broadcast needs a context that does not end with one client: [Handlers](#handlers).

The tool keeps the body of a middleware, so one that takes the credentials from
`s.Handshake().Query` compiles and rejects each client that sends them with the `auth` option. Read them
from `auth`:

```go
// v2
type credentials struct {
	Token string `json:"token"`
}

func requireToken(nsp *socketio.Namespace, valid func(token string) bool) error {
	return nsp.Use(socketio.Auth(func(ctx context.Context, s *socketio.Socket, c credentials) error {
		if !valid(c.Token) {
			return errors.New("invalid token") // the message of connect_error at the client
		}
		return nil
	}))
}
```

**Rooms of a client that leaves.** In v1 a handler of `disconnecting` ran while the socket was in its
rooms. In v2 the socket has left them when `OnDisconnect` runs, and `LastRooms` returns them. Check the
length: it is 0 for a socket that had left every room, that of its ID too, and `To` without a room is
the whole namespace.

```go
// v2
left := socketio.NewEvent[socketio.SocketID]("left")
err := nsp.OnDisconnect(func(ctx context.Context, s *socketio.Socket, reason string) {
	if rooms := s.LastRooms(); len(rooms) > 0 {
		_, _ = left.EmitTo(ctx, nsp.To(rooms...), s.ID())
	}
})
if err != nil {
	return err
}
```

### Namespaces

V2 creates no namespace by itself, not `/` either. A client that asks for a namespace that the server
has not created gets a `connect_error` with the message `Invalid namespace`. Create all of them, with
their callbacks and handlers, before the server gets requests. `ctx` bounds this call only, not the life of
the namespace, so the context that ends with a signal can be used.

```go
// v2
nsp, err := server.Namespace(ctx, "/")
if err != nil {
	return err
}
```

| V1 | V2 | Category |
| --- | --- | --- |
| `server.Of(name)`, and the namespace string of the methods of `Server` | `nsp, err := server.Namespace(ctx, name)`, once for each name and function | A, B with a `panic(err)` |
| `*socketio.ServerNamespace` | `*socketio.Namespace` | A |
| `server.OfFunc(match)` | `server.NamespaceFunc(socketio.DynamicNamespace{...})`, below | C |

**Dynamic namespaces.** The registrations that followed `OfFunc` move into `Setup`, which runs once for
each namespace that is created. `Match` gets no query but the handshake, with the credentials in `Auth`.
It is not asked for a namespace that exists, so it does not authorize a client: do that in a middleware
in `Setup`.

```go
// v1
tenants := server.OfFunc(func(name string, query url.Values) bool {
	return strings.HasPrefix(name, "/tenant-")
})
tenants.OnConnect(func(s socketio.Conn) error { return nil })
```

```go
// v2
err := server.NamespaceFunc(socketio.DynamicNamespace{
	Pattern: "tenants", // names the rule in metrics and in Server.DynamicNamespaces
	Match: func(ctx context.Context, name string, h socketio.Handshake) bool {
		return strings.HasPrefix(name, "/tenant-")
	},
	Setup: func(ctx context.Context, n *socketio.Namespace) error {
		return n.OnConnect(func(ctx context.Context, s *socketio.Socket) error { return nil })
	},
})
if err != nil {
	return err
}
```

V1 never removed such a namespace. V2 removes one that no client has used for `Idle`, one minute by
default, and has at most `Max` of them, 1000 by default. An emit on the parent becomes a loop over
`server.DynamicNamespaces("tenants")`.

### Rooms

| V1 | V2 | Category |
| --- | --- | --- |
| `s.Join(room)`, `s.Leave(room)` | the same with `socketio.Room` in place of `string`; they return an error | A |
| `s.LeaveAll()` | the same; the socket now stays in the room of its ID, see [Rooms and IDs](#rooms-and-ids) | A |
| `s.Rooms()`, a `[]string` | `s.Rooms()`, a `[]socketio.Room`; the tool converts the result to `[]string` | A |
| `s.To(room)`, `ServerNamespace.To(room)`, `Emitter` | `s.To(room)`, `nsp.To(room)`, `socketio.BroadcastOperator` | A |
| `s.Broadcast()` | `s.To()`: all sockets of the namespace but this one | A |
| `.Except(id)`, `.Local()`, `.Volatile()` on a namespace | `nsp.To().Except(...)`, `nsp.To().Local()`, `nsp.To().Volatile()` | A |
| a list, `s.Join(rooms...)` of a `[]string` | convert the list to `[]socketio.Room`; the tool writes `TODO_socketio_migrate_rooms` | B |
| `server.RoomLen(name, room)` | `nsp.RoomLen(ctx, room)`, with an error where v1 returned -1 | A |
| `server.Count()` | the same, see [Counts](#counts) | A |
| `server.JoinRoom`, `server.LeaveRoom` | `s.Join(room)`, `s.Leave(room)` | C |
| `server.LeaveAllRooms` | `s.LeaveAll()` | C |
| `server.ClearRoom` | `nsp.Commands().SocketsLeave(...)`, below | C |
| `ServerNamespace.SocketIDs`, `ServerNamespace.Sockets`, `server.ForEach` | `nsp.Sockets(ctx, rooms...)` for the IDs, `server.Snapshot(limit)` for the sockets | C |
| `ServerNamespace.Socket(id)` | `nsp.To(id)` to send; keep a map from `OnConnect` to `OnDisconnect` for the `*Socket` | C |
| `server.Rooms` | none: the rooms of the sockets in `server.Snapshot(limit)` | C |

The only error of `Join` is `ErrSocketClosed`, for a client that has already left, so `OnConnect` can
ignore it. `Leave` returns nil.

```go
// v2
if commands := nsp.Commands(); commands != nil {
	// Not the ctx of a handler: it ends when its client leaves, and some sockets then stay in the room.
	_, err := commands.SocketsLeave(context.WithoutCancel(ctx),
		socketio.BroadcastOptions{Rooms: []socketio.Room{"lobby"}}, // which sockets
		[]socketio.Room{"lobby"}) // the rooms they leave
	if err != nil {
		return err
	}
}
```

### Events

An event is a descriptor with the type of its payload. The same descriptor registers a handler and
sends, so a handler with another payload type does not compile. Declare a descriptor once and use it in
both places; the tool writes it inline at each call. When an event arrives with one payload and leaves with
another, as `new message` of the [chat](#gin-gonic), declare two descriptors with the same name.

```go
// v1
server.OnEvent("/", "message", func(s socketio.Conn, text string) {
	_ = s.To("lobby").Emit("message", text)
	s.Emit("sent", len(text))
})
```

```go
// v2
message := socketio.NewEvent[string]("message")
sent := socketio.NewEvent[int]("sent")
err := message.PlainAck().Handle(nsp, func(ctx context.Context, s *socketio.Socket, text string) error {
	_, _ = message.EmitTo(context.WithoutCancel(ctx), s.To("lobby"), text) // also when s leaves now
	return sent.Emit(ctx, s, len(text))
})
if err != nil {
	return err
}
```

| V1 handler | V2 | Category |
| --- | --- | --- |
| `func(s, v T)` | `NewEvent[T](name).PlainAck().Handle(nsp, func(ctx, s, v T) error)` | B |
| `func(s, v T) R` | `NewAckEvent[T, R](name).PlainAck().Handle(nsp, func(ctx, s, v T) (R, error))` | B |
| `func(s, v T) error` | `NewEvent[T](name).Handle(nsp, func(ctx, s, v T) error)` | B |
| `func(s, v T) (R, error)` | `NewAckEvent[T, R](name).PlainAck().Handle(...)`; the ACK has the value or the error, not both | B |
| `func(s)` | `T` is `struct{}` | B |
| `func(s, a A, b B)` | `T` is `Args2[A, B]`, with the fields `First` and `Second` | B |
| two results | `R` is `Args2[A, B]` | B |
| `func(s, v interface{})` that only passes `v` on | `T` is `json.RawMessage`, but not for a value with binary data, below | B |
| `func(s, v interface{})` that asserts or switches on `v` | a type of your own, or `json.RawMessage` that you decode | C |
| more than two arguments or results, or variadic | `nsp.OnRaw`, whose handler gets the arguments as JSON; better, send one object | C |
| a `parser.Buffer` | `socketio.Binary`, a `[]byte` | C |
| an `AckFunc` parameter | a handler that returns the value, or `nsp.OnRaw` with `RawEvent.Ack` for an answer after the return | C |
| `connect`, `connect_error`, `disconnect`, `disconnecting`, `error`, `newListener`, `removeListener` as an event | [the callbacks](#callbacks) | C |

**Binary data that is passed on.** V1 passed a `Buffer` in an `interface{}` on as a `Buffer`. In a
`json.RawMessage` each attachment is a base64 string, and the receiver gets that string. If you know where the
binary data is, use a type with `socketio.Binary` in that place: `T` is `socketio.Binary`, or a struct
with such a field. If you do not, `nsp.OnRaw` has the arguments together with their attachments:

```go
// v2
err := nsp.OnRaw(func(ctx context.Context, s *socketio.Socket, e socketio.RawEvent) error {
	if e.Name != "echo" { // OnRaw gets every event that has no other handler
		return fmt.Errorf("unknown event %q", e.Name)
	}
	p, err := parser.EventPacket(nsp.Name(), nil, e.Name, e.Args)
	if err != nil {
		return err
	}
	// To the others: _, err = s.To("lobby").SendPacket(context.WithoutCancel(ctx), p)
	return s.SendPacket(ctx, p)
})
if err != nil {
	return err
}
```

`parser` is `github.com/sshaplygin/go-socket.io/v2/parser`. When the client asks for an acknowledgement,
`e.Ack` is not nil, and the function answers with `e.Ack.Respond`.

| V1 emit | V2 | Category |
| --- | --- | --- |
| `s.Emit(name, v)` | `NewEvent[T](name).Emit(ctx, s, v)` | B |
| `s.To(room).Emit(name, v)`, `ServerNamespace.Emit(name, v)` | `NewEvent[T](name).EmitTo(ctx, s.To(room), v)`, `EmitTo(ctx, nsp.To(), v)` | B |
| `server.BroadcastToRoom`, `server.BroadcastToNamespace` | `EmitTo(ctx, nsp.To(room), v)`, `EmitTo(ctx, nsp.To(), v)` | B |
| `s.Volatile().Emit(name, v)` | `NewEvent[T](name).Emit(ctx, s.Volatile(), v)` | B |
| `Send(v)` | the event `message` | B |
| an argument of an interface type | choose `T`; the tool writes `TODO_socketio_migrate_emit_interface` | B |
| no argument | `T` is `struct{}`, the value `struct{}{}` | B |
| more than two arguments | `parser.Concat`, `parser.EventPacket` and `s.SendPacket`; better, send one object. The tool writes `TODO_socketio_migrate_emit_args` | B |
| `.Compress(on)` | [not carried](#features-not-carried) | C |

In an event handler give `EmitTo`, `SendPacket` of `s.To(...)` or `nsp.To(...)` and the functions of
`nsp.Commands()` the context `context.WithoutCancel(ctx)`: with `ctx` they stop when the sender leaves, and only
some of the others get the message or leave the room ([Handlers](#handlers)).

`PlainAck` changes only the answer to a client that asks for an acknowledgement, and has no effect on an
event for which no client asks. The tool cannot see what the clients do, so it keeps the answer of v1 for
each event. That of a handler whose only result is an error needs no `PlainAck`. See [Acks](#acks).

The typed events of v1, `NewEvent`, `NewAckEvent` and their methods, are category C, although v2 has
the same names. The descriptor and the calls of `Emit`, `EmitTo` and `EmitWithAck` keep their form, with
one more result of `EmitTo`. `Handle` takes a `*Namespace`, and its handler a `*Socket`. The
acknowledgements of the typed events of v1 are error-first, as those of v2, so they need no
`PlainAck`.

### Acks

The answer to a client that asked for an acknowledgement has one of two forms:

| Descriptor | Success | Success of a handler without a value, `NewEvent` | Failure | Use it |
| --- | --- | --- | --- | --- |
| `PlainAck()` | `[value]` | `[]`: the callback gets no argument | `[{"code": "...", "message": "..."}]` | to keep the form of v1 and the callbacks `(value)` of the clients. This is what the tool writes |
| without it | `[null, value]` | `[null]` | `[{"code": "...", "message": "..."}]` | for new events, with callbacks `(err, value)` in every client |

Change an event from `PlainAck` to the error-first form together with all its clients: the callback
arguments move. A JavaScript client that calls `await socket.emitWithAck(...)` gets the first argument
only and needs `PlainAck`. [V2_PROTOCOL.md](V2_PROTOCOL.md#acknowledgements-for-a-node-client) has what
the client gives for each call.

**Asking a client.** V1 took a callback. In v2 `EmitWithAck` waits for the answer and returns it.

```go
// v1
s.Emit("question", "ready?", func(answer string) {
	log.Print(answer)
})
```

```go
// v2
question := socketio.NewAckEvent[string, string]("question").PlainAck()
answer, err := question.EmitWithAck(ctx, s, "ready?")
if err != nil {
	return err // also after Options.AckTimeout, 30 seconds by default
}
log.Print(answer)
```

| V1 | V2 | Category |
| --- | --- | --- |
| `s.Emit(name, v, func(r R))` | the tool writes a goroutine around `EmitWithAck`, whose callback runs only for an answer, as in v1 | B |
| the same on a broadcast | none: v1 returned `ErrBroadcastAck`; ask each socket | C |
| `RemoteError` | `AckError`: a handler that returns one chooses the code and the message | C |

- In v1 the callback ran in the order of the incoming packets, before the next event of the socket. With
  the goroutine of the tool, later events of the client can be handled before the callback runs. If the
  order matters, call `EmitWithAck` in the handler itself: the next event waits for the handler, the
  answer does not. In v1 this wait was a deadlock.
- An untyped emit of v1 waited for an answer until the connection ended. V2 gives up after
  `Options.AckTimeout`, 30 seconds, or at an earlier deadline of `ctx`, and has at most
  `Options.MaxPendingAcks`, 128, for each socket.
- Do not wait for an answer in `OnConnect`: the client gets the event only after `OnConnect` has
  returned. Ask in a goroutine, with `s.Context()`, as in [Callbacks](#callbacks).

### Serve

V2 has no `Serve`. The server runs from `NewServer` until `Shutdown` or `Close`.

| V1 | V2 | Category |
| --- | --- | --- |
| `go server.Serve()`, `server.Serve()` as a statement | remove it | A |
| `err := server.Serve()`, or another use of the result | remove the call and what waits for it | B |

For a result that is used the tool writes `func() error { <-ctx.Done(); return nil }()`, or
`TODO_socketio_migrate_serve()` where there is no context. This builds, but the result arrives when the
context ends and not when the server is closed. Code that waits for it after `Shutdown` blocks until
then. Delete the goroutine and its count, as in the [gin-gonic example](#gin-gonic).

### Close

`Shutdown` is the counterpart of `Server.Close` of v1. The tool gives it the 10 seconds that v1 waited
for `OnDisconnect`.

```go
// v2
shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
if err := server.Shutdown(shutdownCtx); errors.Is(err, context.DeadlineExceeded) {
	log.Printf("messages were discarded: %v", err)
} else if err != nil {
	return err
}
```

**`Shutdown` returns an error that matches `context.DeadlineExceeded` when the 10 seconds end first**, and
`Close` of v1 returned nil there. The usual cause is harmless: a polling client that is gone, for which a
message is queued that nobody fetches. A handler or an `OnDisconnect` that does not return is another one. The
server is closed all the same, so log this error as above. A program whose `main` panics with the result of its
shutdown would otherwise end with a stack trace and status 2 after an ordinary SIGTERM.

| V1 | V2 | Category |
| --- | --- | --- |
| `server.Close()` | `server.Shutdown(ctx)` with a timeout | B |
| `s.Close()` | the same: closes the connection of the client, with all its namespaces | A |
| `s.Disconnect()` | the same: ends this namespace only | A |

| | V1 `Server.Close` | V2 `Server.Shutdown` | V2 `Server.Close` |
| --- | --- | --- | --- |
| Queued messages | discarded | sent, until `ctx` ends | discarded |
| Waits for handlers and `OnDisconnect` | at most 10 s for `OnDisconnect` | for both, until `ctx` ends | no |
| New sessions | refused with HTTP 400 | refused with HTTP 503 | refused with HTTP 503 |
| DISCONNECT to the clients | none, so they reconnect | none, so they reconnect | none, so they reconnect |
| Called from a handler | deadlock until the 10 s are over: call it in a goroutine | waits for that handler until `ctx` ends: call it in a goroutine | returns |

End the Socket.IO server before `http.Server.Shutdown`: a polling client gets what is queued with its
next request, so HTTP has to be available meanwhile. `http.Server.Shutdown` does not close websocket
connections.

**Closing one socket.** `Socket.Close` returns at once in both versions, and what was sent before is
still written. V1 bounded this by `WithCloseTimeout`, one minute by default. V2 bounds it by
`engineio.Options.PingTimeout`, 60 seconds by default, and then discards the rest. An emit after
`Close` returns an error that matches `ErrSocketClosed`. To know that the queue is written before you
close, call `Socket.Flush(ctx)`.

### Adapter

Code that hides `Conn` behind an interface of its own, for tests or to keep the library out of a
package, cannot use `*Socket`: `Emit` and `Join` have other signatures. Where a `Conn` becomes a value of
such an interface, the tool appends a type `socketioMigrate<Interface>Adapter` to the file and uses it
(category B).

| | V1 `Conn` behind the interface | The generated adapter |
| --- | --- | --- |
| An event that cannot be encoded | `OnError`, or a WARN record, and an ERROR packet | a WARN record |
| An event on a closed socket | dropped | dropped, with a DEBUG record |
| A function as the last argument of `Emit` | an acknowledgement callback | the event is not encoded, so it is dropped |
| Two values of one socket | equal | equal, so they work as map keys |

A method that v2 cannot express is `TODO_socketio_migrate_conn_<method>`. Where the tool does not know the
namespace of the socket it writes `TODO_socketio_migrate_namespace`: put the `*Namespace` there. An
interface without a name, a generic one, and one that embeds `Conn` are category C.

The adapter keeps the old code working. For new code change the interface to what you send, for example
a method for each event, and implement it with descriptors.

### Client

The Go client of v2 is the package `github.com/sshaplygin/go-socket.io/v2/client`. It connects to servers
of v2 and of Node 3 and 4, and a client of v1 cannot, so a program with a client moves together with its
server.

```go
// v1
c, err := client.New("http://127.0.0.1:8000")
if err != nil {
	return err
}
c.OnEvent("message", func(s client.Conn, text string) { log.Print(text) })
if err := c.Connect(); err != nil {
	return err
}
c.Emit("message", "hello")
```

```go
// v2
message := socketio.NewEvent[string]("message")
c, err := client.New("http://127.0.0.1:8000")
if err != nil {
	return err
}
err = message.HandleClient(c, func(ctx context.Context, from socketio.Endpoint, text string) error {
	log.Print(text)
	return nil
})
if err != nil {
	return err
}
if err := c.Connect(ctx); err != nil {
	return err
}
if err := message.Emit(ctx, c, "hello"); err != nil {
	return err
}
```

| V1 | V2 | Category |
| --- | --- | --- |
| `client.New(addr, options...)` | the same; the options stay functions | A |
| `WithTransports` with several transports | the same; another one opens the connection, see below | B |
| `Connect()` returns when the Engine.IO session is open | `Connect(ctx)` returns after the server has accepted the namespace. A rejection is a `*socketio.ConnectError`, an end of the time `client.ErrConnectTimeout` | B |
| `OnConnect(func(Conn) error)`, `OnError(func(Conn, error))` | the same names with `(ctx, *client.Client, ...)`; they are setters without an error | A |
| `OnDisconnect(func(Conn, string))` | the same, with other reasons, see below | B |
| `OnReconnectAttempt`, `OnReconnect`, `OnReconnectError`, `OnReconnectFailed` | the same | A |
| `OnEvent(name, f)` | `NewEvent[T](name).HandleClient(c, f)`, `NewAckEvent[T, R](name).HandleClient(c, f)`. The rows of [Events](#events) apply | B |
| `Emit(name, v)`, with a callback for the ACK | `Emit(ctx, c, v)`, `EmitWithAck(ctx, c, v)` of the descriptor; see [Acks](#acks) | B |
| `Volatile().Emit(name, v)` of a `Conn` | `Emit(ctx, c.Volatile(), v)` | B |
| `client.Conn` in a callback | `*client.Client`, or `*client.Socket` for a further namespace | A |
| `client.Conn` in the handler of an event | `socketio.Endpoint`, which can only send. Its value is the `*client.Client` or the `*client.Socket`, and the tool writes `conn.(*client.Client)` where the handler needs it | A |
| `client.Conn` in another place | `*client.Client`; C in a package that uses `Socket`, and for an embedded one | B |
| `conn.ID()` | `string(conn.ID())`: the socket ID and no longer the session ID. It is empty after the end of the connection, in `OnDisconnect` too | A, B in `OnDisconnect` |
| `Socket(name)` for further namespaces | the same. Each socket needs its own `Connect(ctx)`: `Client.Connect` connects the namespace of the address only, where in v1 every socket joined with it | B |
| `Close()` and `Namespace()` of a socket | `Disconnect()`, `Name()` | A |
| `Conn.Disconnect()` | `Disconnect()` of a `*client.Socket`; `Close()` of a client without other namespaces | A, C on the client in a package that uses `Socket` |
| `Conn.Close()` | `Close()` of the client. A `*client.Socket` has none | A, C on a socket |
| credentials in the query of a namespace, `Socket("/admin?token=abc")` | `client.WithAuth(json)`, for a further namespace `SetAuth(json)` of its socket | C |
| `SetContext`, `Context`, `URL`, `LocalAddr`, `RemoteAddr`, `RemoteHeader` of a `Conn` | none | C |
| `WithPerMessageDeflate(false)` | remove it | A |
| `OnPing`, `OnPong`, `client.WithPerMessageDeflate(true)`, the js/wasm transport | [not carried](#features-not-carried) | C |

- **A `Conn` was one connection, a `*client.Client` is all of them.** An emit on a `Conn` of a connection that
  had ended was dropped. While the client reconnects, an emit on it waits for the next connection, also in
  `OnDisconnect`. Pass the `ctx` of the callback or handler to the emit, as the tool does: it ends with the
  connection, and the emit then sends nothing. The `ctx` of `OnDisconnect` has not ended.
- What is sent before `Connect` has returned waits for the connection. When `Connect` fails, it is
  discarded.
- The callbacks run at the same time as the caller of `Connect`: `OnConnect` can still run after `Connect`
  has returned.

| Setting | V1 | V2 |
| --- | --- | --- |
| `WithTimeout`, 20 s | bounds the dial | bounds the dial and the wait for the answer of the server |
| `WithWriteBufferSize` | 64 | 1024; messages, an event with its attachments is one |
| `WithCloseTimeout` | one minute | the ping timeout of the server, which also bounds a longer value |
| `WithMaxMessageSize`, 1 MiB | received messages | received and sent messages |
| Transports | opens the first of the list and upgrades to a later one | opens the last of the list, tries the ones before it when that fails, and does not upgrade |
| Reason of an own close | `io client disconnect` | `client namespace disconnect` |
| Reason of a DISCONNECT of the server | `io server disconnect` | `server namespace disconnect` |

### Everything else

All of these are category C.

| V1 | V2 |
| --- | --- |
| `ErrSocketClosed`, `ErrWriteBufferFull`, `ErrAckTimeout` | the same names, but another meaning: they are returned to the caller of the emit, for untyped emits of v1 too. The tool writes `TODO_socketio_migrate_...`, so look at the code that compares them |
| `PanicError` | none: [Panics](#panics) |
| `ErrBroadcastAck`, `ErrDuplicateEvent`, `ErrInvalidAck` and the other errors of the typed events | none: the calls return an error without an exported value |
| `engineio.Reason...` | `socketio.DisconnectReason...`, `engineio.Close...` |
| `server.Engine()` | none: `Options.Engine` and `engineio.Options.Hooks` |
| `server.Remove(sid)` | `s.Close()` |
| `ServerNamespace.Adapter()` | `nsp.Commands()`, `nsp.Sockets`, `nsp.RoomLen` |
| the fields of the websocket and polling transports for compression and cookies | [not carried](#features-not-carried) |

## Wire upgrade

| | V1 | V2 |
| --- | --- | --- |
| Engine.IO protocol | 3; `EIO` in the query is not checked | 4; a request without `EIO=4` gets HTTP 400, `Unsupported protocol version` |
| Socket.IO protocol | 4 | 5 |
| `socket.io-client` | 1.x and 2.x | 3.x and 4.x |
| Heartbeat | the client sends PING | the server sends PING, and the client answers |
| Namespace `/` | every client is in it | a client is in it only when it asks for it |
| Credentials | query of the namespace | payload of the CONNECT, `auth` |
| Rejection | `error` event with a string | `connect_error` event with an `Error` |
| Socket ID | session ID in `/`, `<namespace>#<session ID>` elsewhere | an ID of its own for each namespace, which is not the session ID |

The URL stays: `/socket.io/`. [V2_PROTOCOL.md](V2_PROTOCOL.md) has the details.

### JavaScript client

No tool changes the JavaScript side. Go from 1.x or 2.x to the latest 4.x of `socket.io-client`; the
[guides of Socket.IO](https://socket.io/docs/v4/migrating-from-2-x-to-3-0/) describe each step.

| `socket.io-client` 1.x, 2.x | 4.x |
| --- | --- |
| `const io = require("socket.io-client")` | `import { io } from "socket.io-client"`; the script of a page still defines `io` |
| `io("/admin?token=abc")`, `query` for credentials | `io("/admin", { auth: { token: "abc" } })` |
| `socket.on("error", (message) => ...)` for a rejection | `socket.on("connect_error", (err) => ...)`, with `err.message` and `err.data` |
| after a rejection | the same: the client does not try again by itself. Correct `socket.auth` and call `socket.connect()` |
| `socket.on("reconnect", ...)`, `reconnect_attempt`, `reconnect_error`, `reconnect_failed`, `ping` | the same events on `socket.io`, the manager; there is no `pong` |
| `socket.id` is that of the connection, with a prefix in a namespace | an ID for each namespace; it changes when the client reconnects |
| cookies go with the requests of a page of another origin | over polling only with the option `withCredentials: true`. Set it when the server or a load balancer reads a cookie |
| `socket.binary(...)` | remove it |
| `socket.compress(...)` | has no effect on what this server sends |
| `disconnect` with `io server disconnect` | the same: call `socket.connect()` to come back |

New in 4.x and supported by the server: `socket.timeout(ms).emit(...)` and `await
socket.emitWithAck(...)`, for which the event needs [`PlainAck`](#acks), and `socket.volatile`.

The `io` cookie is gone. A load balancer that kept the requests of one client on one instance by this
cookie needs another key, such as a cookie of its own, with `withCredentials` for a page of another origin, or
the address of the client.

## Behaviour that changes

This code compiles, or is rewritten without a failure of the build, and acts in another way.

### Panics

**A panic in a handler or a callback ends the process.** V1 recovered it, gave a `*PanicError` to
`OnError` and, for an untyped handler, closed the connection. V2 does not recover. If a function can
panic, recover in it:

```go
// v2
// recovered ends a panic: it logs it and sets *err to an error that a client may read.
func recovered(ctx context.Context, err *error) {
	if r := recover(); r != nil {
		slog.ErrorContext(ctx, "panic", "panic", r, "stack", string(debug.Stack()))
		*err = errors.New("internal error")
	}
}

func registerLoad(nsp *socketio.Namespace, load func(ctx context.Context, id string) error) error {
	return socketio.NewEvent[string]("load").Handle(nsp, func(ctx context.Context, s *socketio.Socket, id string) (err error) {
		defer recovered(ctx, &err)
		return load(ctx, id)
	})
}
```

`defer recovered(ctx, &err)` is the first line of each function that needs it, and `err` its named result; a
function without an error result, such as `OnDisconnect`, declares `var err error` for it. A goroutine of
yours needs its own, that around `EmitWithAck` too.

What the client gets:

- of an event handler the code `internal_error` with a fixed text, when it asked for an acknowledgement.
  `OnError` gets the error;
- of a middleware and of `OnConnect` the **text of the error**, as the message of `connect_error`, before
  anybody has checked its credentials. So never put the value of the panic or the stack in that error.

### Access

- **Namespaces are independent.** In v1 every client connected to `/` first, and a middleware or
  `OnConnect` of `/` that rejected it kept it out of all other namespaces. In v2 a client can connect to
  `/admin` without `/`. Register the check of the credentials on every namespace, or on none but
  `engineio.Options.RequestChecker`.
- **`RequestChecker` runs for every request, not for every session.** V1 called it once for a session, for the
  request that opens it. V2 calls it also for each poll and POST, for the websocket of an upgrade and for the
  CORS preflight of a browser, which has neither cookies nor your headers. Only a request that the server
  refuses before, for its `EIO`, for its `transport` or because the server is closed, does not reach it. A request
  for which it returns an error gets HTTP 403 without the headers that it returned with that error; v1 sent
  them with its 403. When it returns no error, the answer has the headers. So a check that counts, limits or accepts a ticket once refuses its own clients.
  Apply such a check only to the request that opens a session: its method is not `OPTIONS`, and its `sid` is
  missing or empty. Compare the value, because a request with `sid=` has the parameter and opens a session
  all the same:

  ```go
  // v2
  func onlyNewSessions(check func(*http.Request) (http.Header, error)) func(*http.Request) (http.Header, error) {
  	return func(r *http.Request) (http.Header, error) {
  		if r.Method == http.MethodOptions || r.URL.Query().Get("sid") != "" {
  			return nil, nil // a preflight, or a request of a session that the check has let in
  		}
  		return check(r)
  	}
  }
  ```

  The server answers a `sid` that it does not know with HTTP 400.
- **Other origins are refused** until you set `CheckOrigin`: [CORS](#cors).
- `Handshake().Query` has the query of the URL only. V1 merged the query of the namespace into it. V2
  has `Handshake().Auth`.
- The text of an error that a handler returns no longer reaches the client. V1 sent
  `{"code":"handler_error","message":"<text>"}`; v2 sends the code `internal_error` with a fixed text.
  Return a `*socketio.AckError` for a code and a message that the client gets. The text of an error of
  a middleware or of `OnConnect` is still sent; use `*socketio.ConnectError` to add data to it.

### Queues and limits

Every queue has a bound. A client that exceeds one loses its connection and connects again.

| | V1 | V2 |
| --- | --- | --- |
| Messages to a client that wait to be written | 1024 packets for each connection | `OutboundQueueGroups`, 1024 messages, and `OutboundQueueBytes`, 8 MiB |
| Events that wait for a handler | none: the connection was not read meanwhile | `HandlerQueueEvents`, 1024, and `HandlerQueueBytes`, 8 MiB, for each socket |
| Size of one HTTP body or websocket message | 1,000,000 bytes received | `engineio.Options.MaxPayload`, 1 MiB, received and sent |
| Time in which the body of a polling POST must arrive | the ping timeout | `engineio.Options.RequestBodyTimeout`, 30 s, and the ping timeout |
| Size of one event | 10 attachments | `MaxEventBytes`, 1 MiB; `MaxAttachments`, 64; JSON 64 levels deep |
| Time of the middleware and `OnConnect` | none | `ConnectTimeout`, 10 s; the client then gets a `connect_error` |
| Parallel CONNECTs of one connection | one | `MaxConcurrentConnects`, 4 |

- In both versions a message that is being written takes none of the 1024 places. `OutboundQueueBytes`
  counts it until it is written. The queue of the v2 Go client, `WithWriteBufferSize`, counts in the same way.
- A full outbound queue closes the session. In v1 `OnError` got `ErrWriteBufferFull` and `OnDisconnect`
  the reason `forced close`. In v2 the caller of the emit gets `ErrWriteBufferFull`, `OnDisconnect` the
  reason `write buffer full`, and `OnError` nothing.
- An emit that is too large returns `ErrMessageTooLarge` to its caller, and the session goes on.
- A polling POST whose body is not complete in time gets HTTP 408, and the session closes with the reason
  `transport error`. To change the limit, set `Options.Engine.RequestBodyTimeout`. A limit longer than the
  heartbeat allows does not keep the session: a client cannot send a `PONG` beside its upload, so the ping
  timeout ends a session whose body is not complete by then. To turn the limit off, leave that field zero and
  set a negative `RequestBodyTimeout` on the polling transport in `Options.Engine.Transports`; that list
  replaces the default one, so name the websocket transport there too: a list with polling only gives a server
  without websocket. [V2_PROTOCOL.md](V2_PROTOCOL.md#implemented-engineio-protocol-v4) has the complete value
  (*Time of a polling POST body*).
- `socket.io-client` 4.x takes at most 10 attachments of one event and closes its connection for one more, with
  the reason `parse error`. V1 did not send such an event; v2 sends up to `MaxAttachments`, so keep to 10 for
  these clients, or set it to 10.

### Handlers

- V1 ran the handlers of a client one after another over all its namespaces, and read no packet
  meanwhile. V2 runs those of one socket in order, and those of different namespaces at the same
  time. State that handlers of several namespaces share needs a lock.
- A slow handler no longer holds up the heartbeat, acknowledgements and other namespaces.
- `ctx` of a handler ends when the client leaves. An emit or a broadcast with this `ctx` then returns an
  error, and a broadcast that has begun stops, so that only some of the others get the message of a client that
  sends it and leaves. The functions of `nsp.Commands()` stop in the same way. Call them and broadcast with
  `context.WithoutCancel(ctx)`: that does not wait for the clients. For
  other work that has to finish after the client has left, add a timeout.
- An event with a missing or an extra argument gets `invalid_payload`, and the handler does not run. V1
  filled a missing argument with the zero value and ignored an extra one. An event with `T` =
  `struct{}` takes any arguments.
- A payload that does not decode into `T` gets `invalid_payload` with a fixed text, and the connection
  stays open. V1 sent the text of the error, and closed the connection when an `UnmarshalJSON` of yours
  failed.
- An event without a handler reaches `OnError`, or a WARN record, and a client that asked for an
  acknowledgement gets `unknown_event`. V1 dropped it in silence.
- A second `Handle` for one event and a second `OnConnect`, `OnDisconnect` or `OnError` of a namespace
  return an error. V1 replaced the first one.

### Errors

- `OnError` never gets a nil socket. It does not get the rejection of a middleware; log it in the
  middleware. It gets an error of `OnConnect` after the client was answered.
- A rejection is in the log at level DEBUG, with or without `OnError`: the record `socketio: namespace connect`
  has the text of the error in `err`. V1 wrote this record too, and without `OnError` a second one,
  `socketio: unhandled error`, also at DEBUG.
- An emit returns an error of the encoding to its caller. V1 gave it to `OnError`, or logged it, and
  sent an ERROR packet. The tool writes `_ =` in front of the emit, so look at each emit whose payload can
  fail to encode.
- `EmitTo` returns an error that matches `ErrSocketClosed` when one recipient left meanwhile. The others
  got the message. This error is usually ignored.

### Socket and session

- `Socket.Context()` ends with the socket. A `Conn.Context()` that the tool did not see, for example in a
  file of another `GOOS`, does not compile where its value is asserted.
- `RemoteHeader()` and `URL()` are those of the request that opened the session. In v1 they changed with
  the upgrade to websocket.
- The heartbeat has other defaults: `PingInterval` 20 s and `PingTimeout` 60 s, where v1 had 25 s and
  20 s. A client that vanished without a close is found after 80 s in place of 45 s.
- A volatile message that is dropped is no error.

### Disconnects

- **Events that a client sends right before it leaves can be lost**, on an idle server too. V1 handled them all.
  V2 discards the events whose handler has not started when the socket ends, and after
  `socket.emit("save", v); socket.disconnect()` the end often arrives before that. Let the client wait for the
  acknowledgement of an event that matters:
  `socket.emit("save", v, () => socket.disconnect())`.
- `OnDisconnect` runs later. In v1 `Disconnect` and `Close` ran it before they returned. In v2 it runs on
  the goroutine of the socket, after the handler that is running.
- When it runs, the socket is closed: an emit to it returns `ErrSocketClosed`, and it is in no room. Its
  `ctx` is not cancelled, so a broadcast to others works, with `nsp.To` and with `s.To` of the closed
  socket. The `_ = s.Leave(room)` that the tool leaves there has no effect: delete it.
- A namespace that rejected the socket does not call it, as in v1.
- V2 has no reason `forced close`. If your code compares reasons, use the constants
  `socketio.DisconnectReason...`:

| Reason in v2 | When |
| --- | --- |
| `client namespace disconnect`, `server namespace disconnect`, `transport close`, `transport error`, `ping timeout` | as in v1 |
| `server shutting down` | `Shutdown` or `Close` of the server |
| `parse error` | a packet that is not valid |
| `write buffer full`, `handler queue full` | a [queue](#queues-and-limits) was full |
| `connect timeout` | `ConnectTimeout` ended while `OnConnect` ran |

### Rooms and IDs

- `Socket.LeaveAll` keeps the socket in the room of its ID. In v1 it left this room too.
- A broadcast to the whole namespace reaches every socket. In v1 it missed one that had left all rooms.
- A socket ID is a random string without the name of the namespace. Code that splits it at `#`, or
  that takes the ID in `/` for the session ID, no longer works.

### Counts

`Server.Count` counts client connections, not sockets, as in v1. A connection counts until it is closed,
so one that still sends what is queued after `Socket.Close` counts, and one that has joined no namespace
too. For the sockets of a namespace use `len` of `nsp.Sockets(ctx)`.

## Features not carried

`v2.0.0` has none of these:

| V1 | In v2 |
| --- | --- |
| permessage-deflate: `WithPerMessageDeflate`, `EnableCompression` of the websocket transport | not planned for `v2.0.0`; a later minor version can add it |
| HTTP compression: `WithHTTPCompression`, `WithCompressionThreshold`, `Compression` of the polling transport | the same. A proxy can compress polling responses |
| the `io` cookie: `WithCookie`, `WithCookieEnabled(true)` | the same. `RequestChecker` can return a `Set-Cookie` header; do so for a request whose `sid` is missing or empty, because it [runs for all](#access) |
| `Compress` of one emit | the same |
| `Conn.Use`, middleware for each event | no stage plans it: wrap the handler |
| `WithUpgrades(false)` | no stage plans it: leave one transport in `Transports` |
| the js/wasm transport of the Go client | no stage plans it |
| `On`, `Once` and `Off`, several handlers of one event | one handler for each event |
| `OnPing` and `OnPong` of the client | none |
| the Redis adapter | planned with the cluster support: [ROADMAP.md](ROADMAP.md) |

## Gradual migration

If you cannot update all clients at once, run both servers in one process and on one path. A client of
v2 has `EIO=4` in the query of every request, a client of v1 has `EIO=3`. One handler looks at it:

```go
// v2
// byProtocol sends the clients of Engine.IO 4 to current, a v2 server, and all others to legacy,
// a v1 server.
func byProtocol(legacy, current http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("EIO") == "4" {
			current.ServeHTTP(w, r)
			return
		}
		legacy.ServeHTTP(w, r)
	})
}
```

The clients keep their URL and move one by one.
[v2/_examples/gradual-migration](../v2/_examples/gradual-migration/README.md) is a complete program with both
modules in its `go.mod`.

**Set it up**

1. Put the v1 code, handlers and `NewServer`, in a package of its own.
2. Copy the package, for example `legacy` to `current`, and commit. Both build with v1.
3. Run the tool on the copy only: `socketio-migrate -fix ./current` in the form
   [above](#the-migration-tool). It does not touch other packages. Then
   `go get github.com/sshaplygin/go-socket.io/v2@<version>`; v1 stays in `go.mod`.
4. Move the logic that both need to a package that imports neither module, such as `chat` of the example.
5. Create both servers, start `Serve` of the v1 server, and register `byProtocol(legacy, current)` on
   `/socket.io/`.
6. Set `CheckOrigin` on the v2 server before the first browser of another origin moves: [CORS](#cors).
7. Update the clients.

**What the servers do not share**

| | What to do |
| --- | --- |
| Rooms and broadcasts | send each broadcast through both servers |
| Counts, `RoomLen` | add the two numbers |
| Socket data | each server has its own. Keep what a user has on both in your own store |
| Handlers | a handler serves the clients of one server. Move shared logic to functions that take neither a v1 `Conn` nor a v2 `*Socket` |
| Shutdown | end both servers, then the HTTP server |
| Other instances | v2 has no Redis adapter: a broadcast of v2 stays in its process |
| Session affinity | v2 does not set the `io` cookie, so the load balancer needs another key |

Shared logic takes plain values and an interface for the way back:

```go
// v2
// Room is implemented once with the v1 server and once with the v2 server.
type Room interface {
	Broadcast(ctx context.Context, room, text string) error
}

// rooms has both. A handler of the v2 server gives it context.WithoutCancel(ctx).
type rooms []Room

func (all rooms) Broadcast(ctx context.Context, room, text string) error {
	var errs []error
	for _, r := range all {
		errs = append(errs, r.Broadcast(ctx, room, text))
	}
	return errors.Join(errs...)
}
```

**Finish.** `Count()` of the v1 server is the number of its open connections. It is 0 when no old client
is connected at the moment; one that is offline can come back, so watch it, as `/status` of the example
shows it, for as long as your clients stay away. Then delete `byProtocol`, the package with the v1
code, the second half of each broadcast and count, and v1 from `go.mod` with `go mod tidy`. An old client
that still comes gets HTTP 400 with `Unsupported protocol version`.

## Worked examples

### gin-gonic

The [chat example for gin](../_examples/gin-gonic) of v1 needs no change of category C. This is what the
tool does and what is left. To follow it, copy the directory to one beside it, such as
`_examples/gin-gonic-v2`, because it uses `../asset` and the `replace` line of its `go.mod` points to the
checkout. Then run the commands of [The migration tool](#the-migration-tool) there. The `replace` line for
v1 can go afterwards.

**The server** in `main.go`. The function returns an error, so the tool returns the new one:

```go
// v1
server := socketio.NewServer()
```

```go
// v2
server, err := socketio.NewServer(socketio.Options{})
if err != nil {
	return err
}
```

This line also has the diagnostic about [CORS](#cors). The server serves the page itself, so there is
nothing to do.

**The handlers** in `chat.go`, here without the mutex and the check for a second `add user`. Before:

```go
// v1
server.OnEvent("/", "add user", func(s socketio.Conn, name string) {
	u := userOf(s)
	u.name, u.added = &name, true
	s.Join(chatUsersRoom)
	numUsers := server.RoomLen("/", chatUsersRoom)

	s.Emit("login", countPayload{NumUsers: numUsers})
	_ = s.To(chatRoom).Emit("user joined", countPayload{Username: &name, NumUsers: numUsers})
})
```

After the tool:

```go
// v2
nsp, err := server.Namespace(context.Background(), "/")
if err != nil {
	panic(err)
}
if err := socketio.NewEvent[string]("add user").PlainAck().Handle(nsp, func(ctx context.Context, s *socketio.Socket, name string) error {
	u := userOf(s)
	u.name, u.added = &name, true
	_ = s.Join(chatUsersRoom)
	numUsers, _ := nsp.RoomLen(ctx, chatUsersRoom)

	_ = socketio.NewEvent[countPayload]("login").Emit(ctx, s, countPayload{NumUsers: numUsers})
	_, _ = socketio.NewEvent[countPayload]("user joined").EmitTo(context.Background(), s.To(chatRoom), countPayload{Username: &name, NumUsers: numUsers})
	return nil
}); err != nil {
	panic(err)
}
```

`registerChat` has no error result, so the tool wrote `panic(err)`. By hand, make it
`func registerChat(server *socketio.Server) error`, replace each `panic(err)` by `return err`, end the
function with `return nil`, and return the error in `main.go`, where the server is already running:

```go
// v2
if err := registerChat(server); err != nil {
	return errors.Join(err, server.Close())
}
```

**The end** in `lifecycle.go`. `sockets.Close()` has become a `Shutdown` with 10 seconds, whose error goes to
`main`, which panics. One polling client that is gone with a message in its queue is enough for that error
([Close](#close)). So replace the line `err = errors.Join(err, func() error { ... }())` at the start of the
deferred function:

```go
// v2
drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
if drainErr := sockets.Shutdown(drain); errors.Is(drainErr, context.DeadlineExceeded) {
	fmt.Println("shutdown: messages were discarded:", drainErr)
} else {
	err = errors.Join(err, drainErr)
}
```

The goroutine of `Serve` has to go:

```go
// v1
remaining = len(endpoints) + 1
go func() {
	serveErr := sockets.Serve()
	if serveErr != nil {
		serveErr = fmt.Errorf("Socket.IO serve: %w", serveErr)
	}
	results <- serveErr
}()
```

After the tool the first line of the goroutine is `serveErr := func() error { <-ctx.Done(); return nil }()`.
When the HTTP server fails, nothing ends `ctx`, and the function waits for this result for ever. Delete
the goroutine and its place in the capacity of `results` and in the count:

```go
// v2
results := make(chan error, len(endpoints))
// ...
remaining = len(endpoints)
```

**The page.** In `asset/index.html` replace the script of `socket.io-client` 2.5.0:

```html
<script src="https://cdn.jsdelivr.net/npm/socket.io-client@4.8.4/dist/socket.io.min.js"
        integrity="sha384-fBrXvbDtHoeKWJ/hcA6M+YGueiDW+h45I7V6F2kD1S8bOkrF9rZYPLVkCR6BLR/1"
        crossorigin="anonymous"></script>
```

For another version, `openssl dgst -sha384 -binary socket.io.min.js | openssl base64 -A` prints the hash of
the file. `main.js` does not change: it already takes `reconnect` and `reconnect_error` from the manager,
`socket.io`. `index-1.7.html` has a client 1.7.4, which cannot connect to v2: delete it.

[v2/_examples/gin-gonic](../v2/_examples/gin-gonic) is the same program written for v2.

### socketio-live-lab

[socketio-live-lab](https://github.com/sshaplygin/socketio-live-lab) is a larger application, with an
interface of its own for a connection, a list of options and a Go client.

**The options** in `internal/lab/server.go`. The lab has `CheckOrigin` on both transports, so there is no
CORS diagnostic:

```go
// v1
io := socketio.NewServer(
	socketio.WithWriteBufferSize(queueSize),
	socketio.WithCloseTimeout(2*time.Second),
	socketio.WithLogger(slog.Default()),
	socketio.WithEngineOptions(
		engineio.WithPingInterval(5*time.Second),
		engineio.WithPingTimeout(5*time.Second),
		engineio.WithMaxHTTPBufferSize(8192),
		engineio.WithCORS(false),
		engineio.WithTransports(&polling.Transport{CheckOrigin: checkOrigin}, &websocket.Transport{CheckOrigin: checkOrigin}),
		engineio.WithCookieEnabled(false),
	),
)
```

```go
// v2
io, err := socketio.NewServer(socketio.Options{
	OutboundQueueGroups: queueSize,
	Logger:              slog.Default(),
	Engine: engineio.Options{
		PingInterval: 5 * time.Second,
		PingTimeout:  5 * time.Second,
		MaxPayload:   8192,
		Transports:   []transport.Transport{&polling.Transport{CheckOrigin: checkOrigin}, &websocket.Transport{CheckOrigin: checkOrigin}},
	},
})
if err != nil {
	return err
}
```

`WithCloseTimeout(2*time.Second)` is gone: a connection that closes now has the ping timeout, 5 seconds.

**The interface.** The hub of the lab knows only `Wire`:

```go
// v1
type Wire interface {
	Emit(event string, args ...interface{})
	Join(rooms ...string)
	Leave(room string)
	Close() error
}
```

`hub.Connect(conn)` becomes `hub.Connect(socketioMigrateWireAdapter{socket: conn, namespace: nsp})`, and
the tool appends the type `socketioMigrateWireAdapter` to `server.go`. The hub does not change. An event
that cannot be encoded is now a WARN record and does not count in `OnError`.

**The handlers.** The lab registers one function for a list of names and decodes the argument itself:

```go
// v1
server.OnEvent(namespace, name, func(conn socketio.Conn, value interface{}) Ack {
	raw, err := json.Marshal(value)
	if err != nil || len(raw) > 4096 {
		return reject(conn)
	}
	return handle(conn, raw)
})
```

```go
// v2
if err := socketio.NewAckEvent[json.RawMessage, Ack](name).PlainAck().Handle(nsp, func(ctx context.Context, conn *socketio.Socket, value json.RawMessage) (Ack, error) {
	raw, err := json.Marshal(value)
	if err != nil || len(raw) > 4096 {
		return reject(conn), nil
	}
	return handle(conn, raw), nil
}); err != nil {
	panic(err)
}
```

`json.Marshal` of a `json.RawMessage` gives the same JSON, so the code is correct; you can use `value`
directly. An event without an argument no longer gets here: the client gets `invalid_payload` in place of
the answer of `reject`.

**The client** in `cmd/bot/main.go`. The options of `client.New` stay. In the first handler `c` only
sends, so an `Endpoint` is enough:

```go
// v1
cl.OnEvent("lab:bot:request", func(c client.Conn, r Echo) {
	c.Emit("lab:bot:reply", Request{CorrelationID: r.CorrelationID, Text: r.Text})
})
cl.OnConnect(func(c client.Conn) error {
	c.Emit("lab:bot:ready", Request{}, func(a Ack) {
		if !a.OK {
			go c.Close()
		}
	})
	return nil
})
```

```go
// v2
if err := socketio.NewEvent[Echo]("lab:bot:request").PlainAck().HandleClient(cl, func(ctx context.Context, c socketio.Endpoint, r Echo) error {
	_ = socketio.NewEvent[Request]("lab:bot:reply").Emit(ctx, c, Request{CorrelationID: r.CorrelationID, Text: r.Text})
	return nil
}); err != nil {
	panic(err)
}
cl.OnConnect(func(ctx context.Context, c *client.Client) error {
	go func() {
		result, err := socketio.NewAckEvent[Request, Ack]("lab:bot:ready").PlainAck().EmitWithAck(ctx, c, Request{})
		if err != nil {
			return
		}
		func(a Ack) {
			if !a.OK {
				go c.Close()
			}
		}(result)
	}()
	return nil
})
```

`cl.Connect()` is `cl.Connect(context.Background())` and returns the rejection of the server, such as a wrong
token, which only `OnError` got before.

**By hand:**

- `cmd/server/main.go` waited for the result of `Serve` in a goroutine. There is no context in that
  function call, so the tool left `TODO_socketio_migrate_serve()`. Delete the goroutine.
- The calls in `cmd/bot` that have `panic(err)`: log the error and return, as `main` does after
  `client.New`.
- A test opens a session with `EIO=3` in the URL and gets HTTP 400 until it has `EIO=4`. The tool reports the
  string.
- `package.json` has `socket.io-client` 2.5.0: go to 4.x, with [the changes](#javascript-client).
