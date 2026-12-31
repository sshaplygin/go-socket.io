//go:build conformance

package conformance

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

// ask is for a script: ask(socket, name, ...args) emits an event with an acknowledgement and
// returns the arguments of the callback.
const ask = `
	const ask = (socket, ...args) => new Promise((resolve) => socket.emit(...args, (...reply) => resolve(reply)));`

type none = struct{}

// nested has binary data in every place of a payload.
type nested struct {
	Text  string            `json:"text"`
	File  socketio.Binary   `json:"file"`
	Files []socketio.Binary `json:"files"`
}

// handle registers the handler of an event without a result.
func handle[T any](s *goServer, n *socketio.Namespace, name string, h func(context.Context, *socketio.Socket, T) error) {
	s.t.Helper()
	if err := socketio.NewEvent[T](name).Handle(n, h); err != nil {
		s.t.Fatal(err)
	}
}

// answer registers the handler of an event with a result.
func answer[T, R any](s *goServer, n *socketio.Namespace, name string, h func(context.Context, *socketio.Socket, T) (R, error)) {
	s.t.Helper()
	if err := socketio.NewAckEvent[T, R](name).Handle(n, h); err != nil {
		s.t.Fatal(err)
	}
}

// same is the handler that answers with its payload.
func same[T any](_ context.Context, _ *socketio.Socket, v T) (T, error) { return v, nil }

// latest creates the namespace "/" and returns the socket that connected last.
func (s *goServer) latest() (*socketio.Namespace, *atomic.Pointer[socketio.Socket]) {
	s.t.Helper()
	var last atomic.Pointer[socketio.Socket]
	n := s.onConnect("/", func(_ context.Context, socket *socketio.Socket) error {
		last.Store(socket)
		return nil
	})
	return n, &last
}

// got is the check of a step: v and err are the end of a request to the client.
func got[T comparable](v T, err error) func(want T) error {
	return func(want T) error {
		if err != nil || v != want {
			return fmt.Errorf("got %v and %v, want %v", v, err, want)
		}
		return nil
	}
}

// TestNodeClientEvents covers events, acknowledgements in both directions, binary data, rooms
// and broadcasts.
func TestNodeClientEvents(t *testing.T) {
	const gone = "connect; disconnect transport close"
	root := map[string]string{"/": "connect"}
	left := map[string][]string{"/": {gone}}
	runNodeCases(t, []nodeCase{
		{
			// The number of the arguments is that of the descriptor.
			name: "events",
			setup: func(s *goServer) {
				n, _ := s.latest()
				handle(s, n, "text", func(ctx context.Context, socket *socketio.Socket, v string) error {
					return socketio.NewEvent[string]("text").Emit(ctx, socket, v+"!")
				})
				handle(s, n, "pair", func(ctx context.Context, socket *socketio.Socket, v socketio.Args2[int, socketio.Binary]) error {
					return socketio.NewEvent[socketio.Args2[socketio.Binary, int]]("pair").Emit(ctx, socket,
						socketio.Args2[socketio.Binary, int]{First: v.Second, Second: v.First})
				})
				handle(s, n, "nested", func(ctx context.Context, socket *socketio.Socket, v nested) error {
					return socketio.NewEvent[nested]("nested").Emit(ctx, socket, v)
				})
				handle(s, n, "typing", func(ctx context.Context, socket *socketio.Socket, _ none) error {
					return socketio.NewEvent[none]("typing").Emit(ctx, socket, none{})
				})
			},
			reference: `
				track("/");
				io.on("connection", (socket) => {
					socket.on("text", (v) => socket.emit("text", v + "!"));
					socket.on("pair", (a, b) => socket.emit("pair", b, a));
					socket.on("nested", (v) => socket.emit("nested", v));
					socket.on("typing", () => socket.emit("typing"));
				});`,
			script: `
				const s = socket("/");
				s.emit("text", "before the connection");
				s.emit("pair", 7, Buffer.from("b"));
				s.emit("nested", { text: "t", file: Buffer.from("1"), files: [Buffer.from("2"), Buffer.from("3")] });
				s.emit("typing");
				s.emit("typing", "more", 1);
				const names = [];
				await new Promise((resolve) => s.onAny((name, ...args) => {
					names.push(name);
					if (name === "pair") assert.deepEqual(args, [Buffer.from("b"), 7]);
					if (name === "nested") assert.deepEqual(args, [{ text: "t", file: Buffer.from("1"), files: [Buffer.from("2"), Buffer.from("3")] }]);
					if (names.length === 5) resolve();
				}));
				assert.deepEqual(names, ["text", "pair", "nested", "typing", "typing"]);`,
			client: map[string]string{"/": `connect; event \["text","before the connection!"\]; event \["pair",.*,7\]; event \["nested",.*\]; event \["typing"\]; event \["typing"\]`},
			server: left,
		},
		{
			// The convention of the descriptors is error-first. The handlers of the reference
			// answer in the same way.
			name: "acknowledgements of the server",
			setup: func(s *goServer) {
				n, _ := s.latest()
				handle(s, n, "event", func(context.Context, *socketio.Socket, string) error { return nil })
				answer(s, n, "ack", func(_ context.Context, _ *socketio.Socket, v string) (string, error) { return v + "!", nil })
				answer(s, n, "binary", same[socketio.Binary])
				answer(s, n, "nested", same[nested])
				answer(s, n, "none", same[none])
				answer(s, n, "swap", func(_ context.Context, _ *socketio.Socket, v socketio.Args2[int, socketio.Binary]) (socketio.Args2[socketio.Binary, int], error) {
					return socketio.Args2[socketio.Binary, int]{First: v.Second, Second: v.First}, nil
				})
			},
			reference: `
				track("/");
				io.on("connection", (socket) => {
					socket.on("event", (v, cb) => cb(null));
					socket.on("ack", (v, cb) => cb(null, v + "!"));
					socket.on("binary", (v, cb) => cb(null, v));
					socket.on("nested", (v, cb) => cb(null, v));
					socket.on("none", (cb) => cb(null));
					socket.on("swap", (a, b, cb) => cb(null, b, a));
				});`,
			script: ask + `
				const s = socket("/");
				const file = Buffer.from("b"), files = { text: "t", file, files: [file, Buffer.from("c")] };
				assert.deepEqual(await ask(s, "event", "a"), [null]);
				assert.deepEqual(await ask(s, "ack", "a"), [null, "a!"]);
				assert.deepEqual(await ask(s, "binary", file), [null, file]);
				assert.deepEqual(await ask(s, "nested", files), [null, files]);
				assert.deepEqual(await ask(s, "none"), [null]);
				assert.deepEqual(await ask(s, "swap", 1, file), [null, file, 1]);`,
			client: root,
			server: left,
		},
		{
			// 200 events in one tick are handled and answered in their order.
			name: "order",
			setup: func(s *goServer) {
				n, _ := s.latest()
				answer(s, n, "n", same[int])
			},
			reference: `
				track("/");
				io.on("connection", (socket) => socket.on("n", (v, cb) => cb(null, v)));`,
			script: ask + `
				const s = socket("/");
				await connected(s);
				const order = [], all = [];
				for (let i = 0; i < 200; i++) all.push(ask(s, "n", i).then(([, v]) => order.push(v)));
				await Promise.all(all);
				assert.deepEqual(order, [...order.keys()]);
				assert.equal(order.length, 200);`,
			client: root,
			server: left,
		},
		{
			// The parser of the client takes at most 10 attachments of an event, those of the Go
			// server and of its own server alike.
			name: "attachments for the client",
			setup: func(s *goServer) {
				n, _ := s.latest()
				handle(s, n, "files", func(ctx context.Context, socket *socketio.Socket, count int) error {
					files := make([]socketio.Binary, count)
					return socketio.NewEvent[[]socketio.Binary]("files").Emit(ctx, socket, files)
				})
			},
			reference: `
				track("/");
				io.on("connection", (socket) => socket.on("files", (count) =>
					socket.emit("files", Array.from({ length: count }, () => Buffer.alloc(0)))));`,
			script: `
				const s = socket("/");
				await connected(s);
				await upgraded();
				const files = next(s, "files");
				s.emit("files", 10);
				assert.equal((await files).length, 10);
				const again = next(s, "connect");
				s.emit("files", 11);
				await again;`,
			client: map[string]string{"/": `connect; event \["files",.*\]; disconnect parse error; connect`},
			server: map[string][]string{"/": {gone, gone}},
		},
		{
			name: "acknowledgements of the client",
			setup: func(s *goServer) {
				_, last := s.latest()
				s.steps["ask"] = func(ctx context.Context) error {
					socket := last.Load()
					pair, err := socketio.NewAckEvent[socketio.Args2[int, socketio.Binary], socketio.Args2[socketio.Binary, int]]("swap").
						EmitWithAck(ctx, socket, socketio.Args2[int, socketio.Binary]{First: 7, Second: socketio.Binary("b")})
					file, errFile := socketio.NewAckEvent[socketio.Binary, socketio.Binary]("binary").EmitWithAck(ctx, socket, socketio.Binary("c"))
					_, errNone := socketio.NewAckEvent[none, none]("none").EmitWithAck(ctx, socket, none{})
					return errors.Join(
						got(socketio.NewAckEvent[string, string]("ack").EmitWithAck(ctx, socket, "a"))("a!"),
						got(string(pair.First), err)("b"), got(pair.Second, err)(7),
						got(string(file), errFile)("c"), errNone,
					)
				}
			},
			script: `
				const s = socket("/");
				s.on("ack", (v, cb) => cb(null, v + "!"));
				s.on("swap", (a, b, cb) => cb(null, b, a));
				s.on("binary", (v, cb) => cb(null, v));
				s.on("none", (cb) => cb(null));
				await connected(s);
				await call("ask");`,
			client: map[string]string{"/": `connect; event \["swap",7,.*\]; event \["binary",.*\]; event \["none",null\]; event \["ack","a",null\]`},
			server: left,
		},
		{
			// A has ended when B begins. The client answers A first: B does not take that.
			name: "late answer",
			setup: func(s *goServer) {
				_, last := s.latest()
				request := socketio.NewAckEvent[string, string]("ask")
				received := make(chan struct{})
				s.steps["received"] = func(context.Context) error { close(received); return nil }
				s.steps["ask"] = func(ctx context.Context) error {
					a, cancel := context.WithCancel(ctx)
					defer cancel()
					go func() {
						select {
						case <-received:
						case <-ctx.Done():
						}
						cancel()
					}()
					if _, err := request.EmitWithAck(a, last.Load(), "A"); !errors.Is(err, context.Canceled) {
						return fmt.Errorf("A ended with %v", err)
					}
					return got(request.EmitWithAck(ctx, last.Load(), "B"))("answer to B")
				}
			},
			script: `
				const s = socket("/");
				let a;
				s.on("ask", (v, cb) => {
					if (v === "A") { a = cb; call("received"); return; }
					a(null, "answer to A");
					cb(null, "answer to B");
				});
				await connected(s);
				await call("ask");`,
			client: map[string]string{"/": `connect; event \["ask","A",null\]; event \["ask","B",null\]`},
			server: left,
		},
		{
			// The client answers A over the session that follows that of A. The IDs of the
			// server go on, so B does not take it.
			name: "late answer over a new session",
			setup: func(s *goServer) {
				_, last := s.latest()
				request := socketio.NewAckEvent[string, string]("ask")
				s.steps["A"] = func(ctx context.Context) error {
					if _, err := request.EmitWithAck(ctx, last.Load(), "A"); !errors.Is(err, socketio.ErrSocketClosed) {
						return fmt.Errorf("A ended with %v", err)
					}
					return nil
				}
				s.steps["B"] = func(ctx context.Context) error {
					return got(request.EmitWithAck(ctx, last.Load(), "B"))("answer to B")
				}
			},
			script: `
				const s = socket("/");
				let a;
				s.on("ask", (v, cb) => {
					if (v === "A") { a = cb; return; }
					a(null, "answer to A");
					cb(null, "answer to B");
				});
				await connected(s);
				await upgraded();
				const lost = call("A");
				await next(s, "ask");
				const again = next(s, "connect");
				manager.engine.close();
				await lost;
				await again;
				await call("B");`,
			client: map[string]string{"/": `connect; event \["ask","A",null\]; disconnect forced close; connect; event \["ask","B",null\]`},
			server: map[string][]string{"/": {gone, gone}},
		},
		{
			// The second client is not recorded, and counts what it gets.
			name: "rooms and broadcasts",
			setup: func(s *goServer) {
				n, _ := s.latest()
				handle(s, n, "join", func(_ context.Context, socket *socketio.Socket, r socketio.Room) error { return socket.Join(r) })
				handle(s, n, "leave", func(_ context.Context, socket *socketio.Socket, r socketio.Room) error { return socket.Leave(r) })
				type cast struct {
					To, Except []socketio.Room
					Text       string
				}
				handle(s, n, "cast", func(ctx context.Context, _ *socketio.Socket, c cast) error {
					_, err := socketio.NewEvent[socketio.Args2[string, socketio.Binary]]("cast").EmitTo(ctx, n.To(c.To...).Except(c.Except...),
						socketio.Args2[string, socketio.Binary]{First: c.Text, Second: socketio.Binary("file")})
					return err
				})
			},
			reference: `
				track("/");
				io.on("connection", (socket) => {
					socket.on("join", (r, cb) => { socket.join(r); cb(null); });
					socket.on("leave", (r, cb) => { socket.leave(r); cb(null); });
					socket.on("cast", (c, cb) => { io.to(c.To).except(c.Except).emit("cast", c.Text, Buffer.from("file")); cb(null); });
				});`,
			script: ask + `
				const s = socket("/");
				const other = new manager.constructor(manager.uri, manager.opts);
				const o = other.socket("/");
				await Promise.all([connected(s), connected(o)]);
				const atS = [], atO = [];
				const last = [[s, atS], [o, atO]].map(([socket, texts]) => new Promise((resolve) => socket.on("cast", (text, file) => {
					assert.deepEqual(file, Buffer.from("file"));
					texts.push(text);
					if (text === "all") resolve();
				})));
				const cast = async (Text, To, Except = []) => assert.deepEqual(await ask(s, "cast", { To, Except, Text }), [null]);
				await ask(s, "join", "a");
				await ask(o, "join", "a");
				await ask(o, "join", "b");
				await cast("a", ["a"]);
				await cast("a and b", ["a", "b"]);
				await cast("a without b", ["a"], ["b"]);
				await cast("b", ["b"]);
				await cast("nobody", ["none"]);
				await cast("ID", [o.id]);
				await cast("not the sender", [], [s.id]);
				await ask(s, "leave", "a");
				await cast("a, left", ["a"]);
				await cast("all", []);
				await Promise.all(last);
				assert.deepEqual(atS, ["a", "a and b", "a without b", "all"]);
				assert.deepEqual(atO, ["a", "a and b", "b", "ID", "not the sender", "a, left", "all"]);
				if (manager.opts.transports.length > 1 && other.engine.transport.name === "polling") await next(other.engine, "upgrade");
				other._close();`,
			client: map[string]string{"/": `connect(; event \["cast",.*\])+`},
			server: map[string][]string{"/": {gone, gone}},
		},
		{
			// The client reads, so after a Flush the connection is ready and nothing is dropped. Node has
			// no such point: over polling it drops the event when no poll waits.
			name: "volatile",
			setup: func(s *goServer) {
				n, last := s.latest()
				s.steps["send"] = func(ctx context.Context) error {
					socket := last.Load()
					text := socketio.NewEvent[socketio.Args2[string, socketio.Binary]]("text")
					v := socketio.Args2[string, socketio.Binary]{First: "a", Second: socketio.Binary("b")}
					if err := errors.Join(socket.Flush(ctx), text.Emit(ctx, socket.Volatile(), v), socket.Flush(ctx)); err != nil {
						return err
					}
					result, err := text.EmitTo(ctx, n.To().Volatile(), v)
					if err := got(result, err)(socketio.BroadcastResult{LocalRecipients: 1}); err != nil {
						return err
					}
					if err := socket.Flush(ctx); err != nil {
						return err
					}
					return got(socketio.NewAckEvent[string, string]("ask").EmitWithAck(ctx, socket.Volatile(), "c"))("c!")
				}
			},
			script: `
				const s = socket("/");
				s.on("ask", (v, cb) => cb(null, v + "!"));
				await connected(s);
				await upgraded();
				await call("send");`,
			client: map[string]string{"/": `connect; event \["text","a",.*\]; event \["text","a",.*\]; event \["ask","c",null\]`},
			server: left,
		},
		{
			name: "Disconnect in a handler",
			setup: func(s *goServer) {
				n, _ := s.latest()
				handle(s, n, "leave", func(ctx context.Context, socket *socketio.Socket, _ none) error {
					return errors.Join(socketio.NewEvent[int]("bye").Emit(ctx, socket, 1), socket.Disconnect())
				})
			},
			reference: `
				track("/");
				io.on("connection", (socket) => socket.on("leave", () => { socket.emit("bye", 1); socket.disconnect(); }));`,
			script: `
				await upgraded();
				const s = socket("/");
				s.emit("leave");
				await next(s, "disconnect");`,
			client: map[string]string{"/": `connect; event \["bye",1\]; disconnect io server disconnect`},
			server: map[string][]string{"/": {"connect; disconnect server namespace disconnect"}},
		},
		{
			// The session closes for one event more than the queue holds, and the client
			// reconnects with every namespace. The upgrade is done before (README, "Not
			// covered").
			name:    "handler queue overflow",
			options: socketio.Options{HandlerQueueEvents: 1},
			setup: func(s *goServer) {
				n, _ := s.latest()
				s.onConnect("/b", nil)
				started := make(chan struct{}, 1)
				handle(s, n, "block", func(ctx context.Context, _ *socketio.Socket, _ none) error {
					started <- struct{}{}
					<-ctx.Done()
					return nil
				})
				s.steps["started"] = func(ctx context.Context) error {
					select {
					case <-started:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			},
			script: `
				const s = socket("/"), b = socket("/b");
				await Promise.all([connected(s), connected(b)]);
				await upgraded();
				const again = Promise.all([next(s, "connect"), next(b, "connect")]);
				s.emit("block");
				await call("started");
				s.emit("block");
				s.emit("block");
				await again;`,
			client: map[string]string{"/": "connect; disconnect LOST; connect", "/b": "connect; disconnect LOST; connect"},
			server: map[string][]string{"/": {"connect; disconnect handler queue full", gone}, "/b": {"connect; disconnect handler queue full", gone}},
		},
	})
}
