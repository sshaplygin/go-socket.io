//go:build conformance

package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// goClientCase is a case of package client against socket.io. The expected events have the form
// of nodeCase: those of a client are a regular expression with LOST.
type goClientCase struct {
	name       string
	namespaces []string // the client connects to; nil is "/"
	options    []client.Option
	server     string // testdata/socket.io/server.mjs; a failed assertion there ends the process
	script     func(ctx context.Context, g *goClient) error

	serverOptions string // of new Server, in JSON; "" for none

	clientEvents map[string]string
	serverEvents map[string][]string
}

// goClient is what a script has: a client for each namespace, whose callbacks record what
// happens. The harness closes them after the script.
type goClient struct {
	*journal
	at map[string]*client.Client

	// stop ends the server as the end of its process, and start brings another one with the same
	// address.
	stop, start func() error
}

func (g *goClient) record(nsp, event string) { g.add(nsp, "", event) }

// recorded waits until the client of nsp has recorded event.
func (g *goClient) recorded(ctx context.Context, nsp, event string) error {
	if err := g.wait(ctx, func(got map[string][]string) bool {
		return slices.ContainsFunc(got[nsp], func(all string) bool { return slices.Contains(strings.Split(all, "; "), event) })
	}); err != nil {
		return fmt.Errorf("waiting for %q: %w", event, err)
	}
	return nil
}

// records registers a handler for the event name that records it with its text.
func (g *goClient) records(nsp, name string) error {
	return socketio.NewEvent[json.RawMessage](name).HandleClient(g.at[nsp], func(_ context.Context, _ socketio.Endpoint, v json.RawMessage) error {
		g.record(nsp, name+" "+string(v))
		return nil
	})
}

func (g *goClient) watch(nsp string, cl *client.Client) {
	cl.OnConnect(func(context.Context, *client.Client) error { g.record(nsp, "connect"); return nil })
	cl.OnDisconnect(func(_ context.Context, _ *client.Client, reason string) { g.record(nsp, "disconnect "+reason) })
	cl.OnError(func(_ context.Context, _ *client.Client, err error) { g.record(nsp, "error "+err.Error()) })
}

func (c goClientCase) run(t *testing.T, tr transport.Transport) {
	ctx, stop := context.WithTimeoutCause(context.Background(), caseLimit, errLimit)
	defer stop()

	// The proxy keeps the address while no server runs.
	var target atomic.Pointer[url.URL]
	backend := &http.Transport{}
	defer backend.CloseIdleConnections()
	proxy := httptest.NewServer(&httputil.ReverseProxy{
		Rewrite:   func(r *httputil.ProxyRequest) { r.SetURL(target.Load()) },
		Transport: backend,
		ErrorLog:  log.New(io.Discard, "", 0),
	})
	defer proxy.Close()
	defer proxy.CloseClientConnections()
	events := newJournal() // of both servers
	var srv *server
	start := func() error {
		srv = startReference(t, c.server, events, c.serverOptions)
		u, err := url.Parse(srv.url)
		target.Store(u)
		return err
	}
	if err := start(); err != nil {
		t.Fatal(err)
	}

	g := &goClient{journal: newJournal(), at: map[string]*client.Client{}, start: start, stop: func() error { return srv.end() }}
	namespaces := c.namespaces
	if namespaces == nil {
		namespaces = []string{"/"}
	}
	for _, nsp := range namespaces {
		cl, err := client.New(proxy.URL+nsp, append([]client.Option{
			client.WithTransports(tr), client.WithLogger(slog.New(slog.DiscardHandler)),
			client.WithReconnectionDelay(10 * time.Millisecond), client.WithReconnectionDelayMax(10 * time.Millisecond),
		}, c.options...)...)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = cl.Close() }()
		g.watch(nsp, cl)
		g.at[nsp] = cl
	}

	if err := c.script(ctx, g); err != nil {
		t.Errorf("client: %v", err)
		g.freeze()
		events.freeze()
	} else {
		for _, cl := range g.at {
			_ = cl.Close()
		}
		// What is missing is in the comparisons below.
		_ = g.wait(ctx, func(got map[string][]string) bool { return diff(got, c.clientEvents, sameClient(tr.Name())) == "" })
		_ = events.wait(ctx, func(got map[string][]string) bool { return diff(got, c.serverEvents, sameSockets) == "" })
	}
	if err := srv.end(); err != nil {
		t.Errorf("server: %v", err)
	}
	if d := diff(g.sockets(), c.clientEvents, sameClient(tr.Name())); d != "" {
		t.Errorf("events of the client:\n%s", d)
	}
	if d := diff(events.sockets(), c.serverEvents, sameSockets); d != "" {
		t.Errorf("events of the server:\n%s", d)
	}
}

// connects is the script of a case about what the server does with the clients.
func connects(ctx context.Context, g *goClient) error {
	var errs []error
	for nsp, cl := range g.at {
		if err := cl.Connect(ctx); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", nsp, err))
		}
	}
	return errors.Join(errs...)
}

// rejected connects cl, which has to fail with want, and compares the data too.
func rejected(ctx context.Context, cl *client.Client, want socketio.ConnectError) error {
	err := cl.Connect(ctx)
	var e *socketio.ConnectError
	if !errors.As(err, &e) || e.Message != want.Message || string(e.Data) != string(want.Data) {
		return fmt.Errorf("Connect returned %#v, want %#v", err, want)
	}
	if err := socketio.NewEvent[none]("late").Emit(ctx, cl, none{}); !errors.Is(err, socketio.ErrSocketClosed) {
		return fmt.Errorf("an emit after the rejection returned %v", err)
	}
	return nil
}

// TestGoClientNodeServer runs package client against socket.io.
func TestGoClientNodeServer(t *testing.T) {
	checkModules(t)
	const (
		auth   = `{"token":"t","n":1}`
		closed = "disconnect client namespace disconnect"
	)
	cases := append(append(goClientSocketCases(), goClientOffsetCases()...), []goClientCase{
		{
			// The handshake of the server has the credentials, the query and the header, and both
			// sides have the same socket ID.
			name:       "auth",
			namespaces: []string{"/", "/b"},
			options: []client.Option{
				client.WithAuth(json.RawMessage(auth)), client.WithQuery(url.Values{"room": {"a b"}}), client.WithHeader(http.Header{"X-Key": {"k"}}),
			},
			server: `
				for (const name of ["/", "/b"]) {
					use(name, () => {});
					track(name);
					io.of(name).on("connection", (socket) => {
						const { query, headers } = socket.handshake;
						socket.on("who", (cb) => cb(null, [socket.id, query.room, headers["x-key"]].join(",")));
					});
				}`,
			script: func(ctx context.Context, g *goClient) error {
				errs := []error{connects(ctx, g)}
				for _, cl := range g.at {
					errs = append(errs, got(socketio.NewAckEvent[none, string]("who").EmitWithAck(ctx, cl, none{}))(string(cl.ID())+",a b,k"))
				}
				return errors.Join(errs...)
			},
			clientEvents: map[string]string{"/": "connect; " + closed, "/b": "connect; " + closed},
			serverEvents: map[string][]string{
				"/": {"middleware " + auth + "; connect; " + closed}, "/b": {"middleware " + auth + "; connect; " + closed},
			},
		},
		{
			name:         "no auth",
			server:       `use("/", () => {}); track("/");`,
			script:       connects,
			clientEvents: map[string]string{"/": "connect; " + closed},
			serverEvents: map[string][]string{"/": {"middleware; connect; " + closed}},
		},
		{
			// The server rejects the first CONNECT and takes the second one.
			name:       "rejection",
			namespaces: []string{"/", "/none"},
			server: `
				let calls = 0;
				use("/", () => calls++ ? "" : Object.assign(new Error("no entry"), { data: { retry: 7, hosts: ["a", "b"] } }));
				track("/");`,
			script: func(ctx context.Context, g *goClient) error {
				return errors.Join(
					rejected(ctx, g.at["/"], socketio.ConnectError{Message: "no entry", Data: []byte(`{"retry":7,"hosts":["a","b"]}`)}),
					g.recorded(ctx, "/", "error no entry"), // or the next CONNECT ends before it
					g.at["/"].Connect(ctx),
					rejected(ctx, g.at["/none"], socketio.ConnectError{Message: "Invalid namespace"}),
				)
			},
			clientEvents: map[string]string{"/": "error no entry; connect; " + closed, "/none": "error Invalid namespace"},
			serverEvents: map[string][]string{"/": {"middleware", "middleware; connect; " + closed}},
		},
		{
			// Node sends the event before the ack of the CONNECT.
			name: "event of a middleware",
			server: `
				const order = [];
				io.engine.on("connection", (session) => session.on("packetCreate", ({ type, data }) => type === "message" && order.push(data[0])));
				io.use((socket, next) => { socket.emit("early", 1); next(); });
				track("/");
				io.on("connection", (socket) => setImmediate(() => {
					assert.deepEqual(order, ["2", "0"]);
					socket.emit("done", 2);
				}));`,
			script: func(ctx context.Context, g *goClient) error {
				return errors.Join(g.records("/", "early"), g.records("/", "done"), connects(ctx, g), g.recorded(ctx, "/", "done 2"))
			},
			clientEvents: map[string]string{"/": "connect; early 1; done 2; " + closed},
			serverEvents: map[string][]string{"/": {"connect; " + closed}},
		},
		{
			// Every event goes to the server and comes back.
			name: "events",
			server: `
				track("/");
				io.on("connection", (socket) => {
					socket.on("text", (v) => { assert.equal(v, "a"); socket.emit("text", v + "!"); });
					socket.on("pair", (a, b) => { assert.deepEqual([a, b], [7, Buffer.from("b")]); socket.emit("pair", b, a); });
					socket.on("nested", (v) => {
						assert.deepEqual(v, { text: "t", file: Buffer.from("1"), files: [Buffer.from("2"), Buffer.from("3")] });
						socket.emit("nested", v);
					});
					socket.on("typing", (...args) => { assert.deepEqual(args, []); socket.emit("typing"); socket.emit("typing", "more", 1); });
					socket.on("n", (v) => socket.emit("n", v));
				});`,
			script:       roundTrips,
			clientEvents: map[string]string{"/": `connect; text "a!"; pair b 7; nested; typing; typing; order; ` + closed},
			serverEvents: map[string][]string{"/": {"connect; " + closed}},
		},
		{
			// 500 emits made before Connect arrive once, in their order, and one of OnConnect too.
			name: "offline emits",
			server: `
				const got = [];
				track("/");
				io.on("connection", (socket) => {
					socket.on("n", (v) => got.push(v));
					socket.on("last", (emitted, cb) => {
						assert.ok(emitted);
						assert.deepEqual(got.filter((v) => v !== "OnConnect"), [...Array(500).keys()]);
						assert.equal(got.length, 501);
						cb(null);
					});
				});`,
			script: func(ctx context.Context, g *goClient) error {
				cl, n := g.at["/"], socketio.NewEvent[int]("n")
				for i := range 500 {
					if err := n.Emit(ctx, cl, i); err != nil {
						return err
					}
				}
				emitted := make(chan error, 1)
				cl.OnConnect(func(ctx context.Context, cl *client.Client) error {
					err := socketio.NewEvent[string]("n").Emit(ctx, cl, "OnConnect")
					emitted <- err
					return err
				})
				if err := connects(ctx, g); err != nil {
					return err
				}
				_, err := last.EmitWithAck(ctx, cl, <-emitted == nil)
				return err
			},
			clientEvents: map[string]string{"/": closed},
			serverEvents: map[string][]string{"/": {"connect; " + closed}},
		},
		{
			// The client answers every PING.
			name: "heartbeat",
			server: `
				io.engine.opts.pingInterval = 20;
				track("/");
				io.on("connection", (socket) => {
					let pongs = 0;
					socket.conn.on("packet", ({ type }) => { if (type === "pong" && ++pongs === 5) socket.emit("done", pongs); });
				});`,
			script: func(ctx context.Context, g *goClient) error {
				return errors.Join(g.records("/", "done"), connects(ctx, g), g.recorded(ctx, "/", "done 5"))
			},
			clientEvents: map[string]string{"/": "connect; done 5; " + closed},
			serverEvents: map[string][]string{"/": {"connect; " + closed}},
		},
		{
			// What is emitted before Close arrives before the DISCONNECT, and then the session ends.
			// Connect opens another one. The packets are those of Engine.IO, because socket.io drops an
			// event that it reads together with the DISCONNECT, that of its own client too.
			name: "Close",
			server: `
				io.engine.on("connection", (session) => {
					const print = (event) => console.log(JSON.stringify({ nsp: "session", socket: session.id, event }));
					session.on("packet", ({ type, data }) => type === "message" && print(data));
					session.on("close", (reason) => print(reason));
				});`,
			script: func(ctx context.Context, g *goClient) error {
				cl := g.at["/"]
				for _, text := range []string{"a", "b"} {
					if err := errors.Join(cl.Connect(ctx), socketio.NewEvent[string]("text").Emit(ctx, cl, text), cl.Close()); err != nil {
						return err
					}
					if err := socketio.NewEvent[string]("text").Emit(ctx, cl, "late"); !errors.Is(err, socketio.ErrSocketClosed) {
						return fmt.Errorf("an emit after Close returned %v", err)
					}
					// The next ack discards the callbacks of a session that have not started.
					if err := g.recorded(ctx, "/", closed); err != nil {
						return err
					}
				}
				return nil
			},
			clientEvents: map[string]string{"/": "connect; " + closed + "; connect; " + closed},
			serverEvents: map[string][]string{"session": {`0; 2["text","a"]; 1; transport close`, `0; 2["text","b"]; 1; transport close`}},
		},
		{
			// The client reconnects while no server runs, and sends its credentials and what was
			// emitted meanwhile to the next one. The request that the first one has not answered ends.
			name:    "restart",
			options: []client.Option{client.WithAuth(json.RawMessage(auth))},
			server: `
				use("/", () => {});
				track("/");
				io.on("connection", (socket) => {
					socket.on("text", (v) => console.log(JSON.stringify({ nsp: "/", socket: socket.id, event: "text " + v })));
					socket.on("ask", (v, cb) => { if (v === "never") socket.emit("asked", v); else cb(null, v + "!"); });
				});`,
			script: restarts,
			clientEvents: map[string]string{
				"/": `connect; asked "never"; disconnect LOST; connect; ` + closed, "reconnection": "attempt 1; (error; attempt [0-9]+; )+open [0-9]+",
			},
			serverEvents: map[string][]string{"/": {
				"middleware " + auth + "; connect; text before; disconnect server shutting down",
				"middleware " + auth + "; connect; text offline; text again; " + closed,
			}},
		},
	}...)
	for _, full := range []bool{false, true} {
		// The client has handled what the server sent before, gives up and connects again when it is
		// told to.
		cases = append(cases, goClientCase{
			name: fmt.Sprintf("disconnect(%t)", full),
			server: fmt.Sprintf(`
				track("/");
				io.on("connection", (socket) => socket.on("leave", () => { socket.emit("bye", 1); socket.disconnect(%t); }));`, full),
			script: func(ctx context.Context, g *goClient) error {
				cl, leave := g.at["/"], socketio.NewEvent[none]("leave")
				if err := errors.Join(g.records("/", "bye"), connects(ctx, g), leave.Emit(ctx, cl, none{}),
					g.recorded(ctx, "/", "disconnect server namespace disconnect")); err != nil {
					return err
				}
				if err := leave.Emit(ctx, cl, none{}); cl.Connected() || !errors.Is(err, socketio.ErrSocketClosed) {
					return fmt.Errorf("an emit after the disconnection returned %v, connected: %t", err, cl.Connected())
				}
				return connects(ctx, g)
			},
			clientEvents: map[string]string{"/": "connect; bye 1; disconnect server namespace disconnect; connect; " + closed},
			serverEvents: map[string][]string{"/": {"connect; disconnect server namespace disconnect", "connect; " + closed}},
		})
	}
	for convention, plain := range map[string]bool{"error-first": false, "plain": true} {
		ok := "const ok = [null];"
		if plain {
			ok = "const ok = [];"
		}
		cases = append(cases, goClientCase{
			// The events of the server with and without an acknowledgement, and with a success and a
			// failure: the four rows of the descriptors (docs/ROADMAP.md, "Typed ack errors").
			name: convention + " acknowledgements of the client",
			server: ok + `
				track("/");
				io.on("connection", async (socket) => {
					const ask = (...args) => new Promise((resolve) => socket.emit(...args, (...reply) => resolve(reply)));
					const internal = { code: "internal_error", message: "internal error" }, denied = { code: "denied", message: "not you" };
					const file = Buffer.from("b");
					for (const event of ["event", "ack"]) {
						for (const v of ["a", "fail", "denied"]) socket.emit(event, v);
						assert.deepEqual(await ask(event, "a"), event === "ack" ? [...ok, "a!"] : ok);
						assert.deepEqual(await ask(event, "fail"), [internal]);
						assert.deepEqual(await ask(event, "denied"), [denied]);
					}
					assert.deepEqual(await ask("swap", 1, file), [...ok, file, 1]);
					assert.deepEqual(await ask("none"), ok);
					assert.deepEqual(await ask("ack", { an: "object" }), [{ code: "invalid_payload", message: "invalid payload" }]);
					assert.deepEqual(await ask("who"), [{ code: "unknown_event", message: "unknown event" }]);
					socket.emit("done", 1);
				});`,
			script: func(ctx context.Context, g *goClient) error {
				cl, d := g.at["/"], ackDescriptors(plain)
				return errors.Join(
					d.event.HandleClient(cl, func(ctx context.Context, _ socketio.Endpoint, v string) error {
						g.record("/", "event "+v)
						return failsOnEvent(ctx, nil, v)
					}),
					d.ack.HandleClient(cl, func(ctx context.Context, _ socketio.Endpoint, v string) (string, error) {
						g.record("/", "ack "+v)
						return failsOn(ctx, nil, v)
					}),
					d.swap.HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, v socketio.Args2[int, socketio.Binary]) (swapped, error) {
						return swapped{First: v.Second, Second: v.First}, nil
					}),
					d.nothing.HandleClient(cl, func(context.Context, socketio.Endpoint, none) (none, error) { return none{}, nil }),
					g.records("/", "done"), connects(ctx, g), g.recorded(ctx, "/", "done 1"),
				)
			},
			clientEvents: map[string]string{"/": "connect; " +
				strings.Repeat("event a; event fail; error private; event denied; error private: denied: not you; ", 2) +
				strings.Repeat("ack a; ack fail; error private; ack denied; error private: denied: not you; ", 2) +
				`error socketio: the payload of the event "ack": .* type string; error socketio: no handler for the event "who"; done 1; ` + closed},
			serverEvents: map[string][]string{"/": {"connect; " + closed}},
		}, goClientCase{
			name: convention + " acknowledgements of the server",
			server: ok + `
				const failures = { fail: { code: "internal_error", message: "internal error" }, denied: { code: "denied", message: "not you" } };
				track("/");
				io.on("connection", (socket) => {
					socket.on("ack", (v, cb) => failures[v] ? cb(failures[v]) : cb(...ok, v + "!"));
					socket.on("swap", (a, b, cb) => { assert.deepEqual([a, b], [7, Buffer.from("b")]); cb(...ok, b, a); });
					socket.on("none", (cb) => cb(...ok));
				});`,
			script: func(ctx context.Context, g *goClient) error {
				if err := connects(ctx, g); err != nil {
					return err
				}
				cl, d := g.at["/"], ackDescriptors(plain)
				errs := []error{got(d.ack.EmitWithAck(ctx, cl, "a"))("a!")}
				for v, want := range map[string]socketio.AckError{"fail": {Code: "internal_error", Message: "internal error"}, "denied": {Code: "denied", Message: "not you"}} {
					var e *socketio.AckError
					if _, err := d.ack.EmitWithAck(ctx, cl, v); !errors.As(err, &e) || *e != want {
						errs = append(errs, fmt.Errorf("%s: got %v, want %v", v, err, want))
					}
				}
				pair, err := d.swap.EmitWithAck(ctx, cl, socketio.Args2[int, socketio.Binary]{First: 7, Second: socketio.Binary("b")})
				_, errNone := d.nothing.EmitWithAck(ctx, cl, none{})
				return errors.Join(append(errs, got(string(pair.First), err)("b"), got(pair.Second, err)(7), errNone)...)
			},
			clientEvents: map[string]string{"/": "connect; " + closed},
			serverEvents: map[string][]string{"/": {"connect; " + closed}},
		})
	}
	t.Run("cases", func(t *testing.T) {
		for _, c := range cases {
			for _, tr := range []transport.Transport{polling.Default, websocket.Default} {
				t.Run(c.name+"/"+tr.Name(), func(t *testing.T) {
					t.Parallel()
					c.run(t, tr)
				})
			}
		}
	})
	noneLeft(t)
}

// last is the request with which a script learns that the server has got everything before it.
var last = socketio.NewAckEvent[bool, none]("last")

// roundTrips sends one event of each kind, and 200 at once, and waits until all have come back.
func roundTrips(ctx context.Context, g *goClient) error {
	type pair = socketio.Args2[int, socketio.Binary]
	cl := g.at["/"]
	files := nested{Text: "t", File: socketio.Binary("1"), Files: []socketio.Binary{socketio.Binary("2"), socketio.Binary("3")}}
	next := 0
	if err := errors.Join(
		g.records("/", "text"),
		socketio.NewEvent[swapped]("pair").HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, v swapped) error {
			g.record("/", fmt.Sprintf("pair %s %d", v.First, v.Second))
			return nil
		}),
		socketio.NewEvent[nested]("nested").HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, v nested) error {
			if !reflect.DeepEqual(v, files) {
				return fmt.Errorf("nested: %v", v)
			}
			g.record("/", "nested")
			return nil
		}),
		socketio.NewEvent[none]("typing").HandleClient(cl, func(context.Context, socketio.Endpoint, none) error {
			g.record("/", "typing")
			return nil
		}),
		socketio.NewEvent[int]("n").HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, v int) error {
			if v != next {
				return fmt.Errorf("%d instead of %d", v, next)
			}
			if next++; next == 200 {
				g.record("/", "order")
			}
			return nil
		}),
		connects(ctx, g),
		socketio.NewEvent[string]("text").Emit(ctx, cl, "a"),
		socketio.NewEvent[pair]("pair").Emit(ctx, cl, pair{First: 7, Second: socketio.Binary("b")}),
		socketio.NewEvent[nested]("nested").Emit(ctx, cl, files),
		socketio.NewEvent[none]("typing").Emit(ctx, cl, none{}),
	); err != nil {
		return err
	}
	for i := range 200 {
		if err := socketio.NewEvent[int]("n").Emit(ctx, cl, i); err != nil {
			return err
		}
	}
	return g.recorded(ctx, "/", "order")
}

// restarts ends the server, waits until a dial has failed, and starts the next one.
func restarts(ctx context.Context, g *goClient) error {
	const callbacks = "reconnection"
	cl, text, ask := g.at["/"], socketio.NewEvent[string]("text"), socketio.NewAckEvent[string, string]("ask")
	cl.OnReconnectAttempt(func(n int) { g.record(callbacks, fmt.Sprint("attempt ", n)) })
	cl.OnReconnectError(func(error) { g.record(callbacks, "error") })
	cl.OnReconnect(func(n int) { g.record(callbacks, fmt.Sprint("open ", n)) })
	if err := errors.Join(g.records("/", "asked"), connects(ctx, g), text.Emit(ctx, cl, "before")); err != nil {
		return err
	}
	unanswered := make(chan error, 1)
	go func() {
		_, err := ask.EmitWithAck(ctx, cl, "never")
		unanswered <- err
	}()
	if err := errors.Join(g.recorded(ctx, "/", `asked "never"`), g.stop()); err != nil {
		return err
	}
	if err := <-unanswered; !errors.Is(err, socketio.ErrSocketClosed) {
		return fmt.Errorf("the request on the lost session ended with %v", err)
	}
	if err := errors.Join(g.recorded(ctx, callbacks, "error"), text.Emit(ctx, cl, "offline"), g.start()); err != nil {
		return err
	}
	// Connect waits for the reconnection.
	return errors.Join(cl.Connect(ctx), text.Emit(ctx, cl, "again"), got(ask.EmitWithAck(ctx, cl, "a"))("a!"))
}
