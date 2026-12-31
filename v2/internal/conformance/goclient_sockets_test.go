//go:build conformance

package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"
)

// socket returns the socket of nsp on the connection of the client of "/", with its events recorded.
func (g *goClient) socket(nsp string) *client.Socket {
	s := g.at["/"].Socket(nsp)
	s.OnConnect(func(context.Context, *client.Socket) error { g.record(nsp, "connect"); return nil })
	s.OnDisconnect(func(_ context.Context, _ *client.Socket, reason string) { g.record(nsp, "disconnect "+reason) })
	s.OnError(func(_ context.Context, _ *client.Socket, err error) { g.record(nsp, "error "+err.Error()) })
	return s
}

var askName = socketio.NewAckEvent[none, string]("name")

// named requires that each socket gets the name of its namespace from the server.
func named(ctx context.Context, sockets ...*client.Socket) error {
	var errs []error
	for _, s := range sockets {
		errs = append(errs, got(askName.EmitWithAck(ctx, s, none{}))(s.Name()+" "+string(s.ID())))
	}
	return errors.Join(errs...)
}

// names is the part of a server script that answers named and allows one session at a time.
const names = `
	for (const name of ["/", "/b", "/c"]) {
		track(name);
		io.of(name).on("connection", (socket) => {
			assert.equal(io.engine.clientsCount, 1);
			socket.on("name", (cb) => cb(null, name + " " + socket.id));
			socket.on("leave", () => socket.disconnect());
		});
	}`

// goClientSocketCases are the cases with several namespaces on one connection and with volatile
// messages.
func goClientSocketCases() []goClientCase {
	const (
		left   = "disconnect client namespace disconnect"
		thrown = "disconnect server namespace disconnect"
	)
	all := "connect; " + left
	return []goClientCase{
		{
			// /b ends in every way, one after the other, and the other two go on.
			name:    "several namespaces",
			options: []client.Option{client.WithAuth(json.RawMessage(`{"n":0}`))},
			server: `
				let handshakes = 0, calls = 0;
				io.engine.on("connection", () => assert.equal(++handshakes, 1));
				for (const name of ["/", "/b", "/c"]) use(name, () => name === "/b" && ++calls === 2 ? "refused" : "");` + names,
			script: func(ctx context.Context, g *goClient) error {
				a, b, c := g.socket("/"), g.socket("/b"), g.socket("/c")
				b.SetAuth(json.RawMessage(`{"n":1}`))
				if err := errors.Join(a.Connect(ctx), b.Connect(ctx), c.Connect(ctx), named(ctx, a, b, c)); err != nil {
					return err
				}
				if err := errors.Join(socketio.NewEvent[none]("leave").Emit(ctx, b, none{}), g.recorded(ctx, "/b", thrown), named(ctx, a, c)); err != nil {
					return err
				}
				var refusal *socketio.ConnectError
				if err := b.Connect(ctx); !errors.As(err, &refusal) || refusal.Message != "refused" {
					return fmt.Errorf("the second Connect returned %v", err)
				}
				if err := errors.Join(g.recorded(ctx, "/b", "error refused"), named(ctx, a, c)); err != nil {
					return err
				}
				b.SetAuth(nil)
				b.OnConnect(func(context.Context, *client.Socket) error { return errors.New("mine") })
				if err := errors.Join(b.Connect(ctx), g.recorded(ctx, "/b", "error mine"), named(ctx, a, c), a.Disconnect(), named(ctx, c)); err != nil {
					return err
				}
				return c.Disconnect()
			},
			clientEvents: map[string]string{"/": all, "/b": "connect; " + thrown + "; error refused; error mine", "/c": all},
			serverEvents: map[string][]string{
				"/":  {`middleware {"n":0}; ` + all},
				"/b": {`middleware {"n":1}; connect; ` + thrown, `middleware {"n":1}`, "middleware; " + all},
				"/c": {"middleware; " + all},
			},
		},
		{
			// /b leaves while its middleware runs. The client answers the ack with a DISCONNECT, and the
			// server has no socket left. A Connect after that is on the same session.
			name: "leaving a pending namespace",
			server: `
				let release;
				use("/b", () => new Promise((resolve) => { release = () => resolve(""); io.emit("pending"); }));
				io.on("connection", (socket) => {
					socket.on("release", () => release());
					socket.on("release and leave", (cb) => { release(); io.of("/b").once("connection", (s) => s.once("disconnect", () => cb(null))); });
				});` + names,
			script: func(ctx context.Context, g *goClient) error {
				a, b := g.socket("/"), g.socket("/b")
				running := make(chan struct{}, 1)
				if err := errors.Join(socketio.NewEvent[none]("pending").HandleClient(a, func(context.Context, socketio.Endpoint, none) error {
					running <- struct{}{}
					return nil
				}), a.Connect(ctx)); err != nil {
					return err
				}
				// connect starts a Connect of b and returns once its middleware runs.
				connect := func(ctx context.Context) (chan error, error) {
					result := make(chan error, 1)
					go func() { result <- b.Connect(ctx) }()
					select {
					case <-running:
						return result, nil
					case <-ctx.Done():
						return nil, context.Cause(ctx)
					}
				}
				for _, leave := range []func(cancel func()) error{
					func(cancel func()) error { cancel(); return context.Canceled },
					func(func()) error { _ = b.Disconnect(); return socketio.ErrSocketClosed },
				} {
					leaving, cancel := context.WithCancel(ctx)
					defer cancel()
					result, err := connect(leaving)
					if err != nil {
						return err
					}
					want := leave(cancel)
					if err := <-result; !errors.Is(err, want) {
						return fmt.Errorf("Connect returned %v, want %v", err, want)
					}
					if _, err := socketio.NewAckEvent[none, none]("release and leave").EmitWithAck(ctx, a, none{}); err != nil {
						return err
					}
				}
				result, err := connect(ctx)
				if err != nil {
					return err
				}
				return errors.Join(socketio.NewEvent[none]("release").Emit(ctx, a, none{}), <-result, named(ctx, a, b))
			},
			clientEvents: map[string]string{"/": all, "/b": all},
			serverEvents: map[string][]string{"/": {all}, "/b": {"middleware; " + all, "middleware; " + all, "middleware; " + all}},
		},
		{
			// One loop connects the wanted sockets again, each with its own credentials.
			name:    "restart with several namespaces",
			options: []client.Option{client.WithAuth(json.RawMessage(`{"n":0}`))},
			server:  `for (const name of ["/", "/b", "/c"]) use(name, () => "");` + names,
			script: func(ctx context.Context, g *goClient) error {
				a, b, c := g.socket("/"), g.socket("/b"), g.socket("/c")
				b.SetAuth(json.RawMessage(`{"n":1}`))
				g.at["/"].OnReconnect(func(int) { g.record("reconnection", "open") })
				if err := errors.Join(a.Connect(ctx), b.Connect(ctx), c.Connect(ctx), named(ctx, a, b, c), c.Disconnect(), named(ctx, a, b), g.stop()); err != nil {
					return err
				}
				if err := errors.Join(g.start(), a.Connect(ctx), b.Connect(ctx), named(ctx, a, b)); err != nil {
					return err
				}
				if _, err := askName.EmitWithAck(ctx, c, none{}); !errors.Is(err, socketio.ErrSocketClosed) {
					return fmt.Errorf("the socket that has ended: %v", err)
				}
				return nil
			},
			clientEvents: map[string]string{
				"/": "connect; disconnect LOST; " + all, "/b": "connect; disconnect LOST; " + all, "/c": all, "reconnection": "open",
			},
			serverEvents: map[string][]string{
				"/":  {`middleware {"n":0}; connect; disconnect server shutting down`, `middleware {"n":0}; ` + all},
				"/b": {`middleware {"n":1}; connect; disconnect server shutting down`, `middleware {"n":1}; ` + all},
				"/c": {"middleware; " + all},
			},
		},
		{
			// A volatile message without a connection does not arrive later. On an idle one it arrives, and
			// has its answer.
			name: "volatile",
			server: `
				const got = [];
				track("/");
				io.on("connection", (socket) => {
					socket.on("n", (v) => got.push(v));
					socket.on("last", (idle, cb) => { assert.deepEqual(got, [2]); cb(null); });
				});`,
			script: func(ctx context.Context, g *goClient) error {
				cl, n := g.at["/"], socketio.NewEvent[int]("n")
				if err := errors.Join(n.Emit(ctx, cl.Volatile(), 1), cl.Connect(ctx), n.Emit(ctx, cl, 2)); err != nil {
					return err
				}
				for {
					_, err := last.EmitWithAck(ctx, cl.Volatile(), true)
					if !errors.Is(err, socketio.ErrVolatileDropped) { // the write of 2 has returned
						return err
					}
				}
			},
			clientEvents: map[string]string{"/": all},
			serverEvents: map[string][]string{"/": {all}},
		},
	}
}
