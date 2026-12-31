//go:build conformance

package conformance

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

// TestNodeClientEnd covers the ends of a connection that the server starts.
func TestNodeClientEnd(t *testing.T) {
	const (
		ended = "connect; disconnect server namespace disconnect"

		// The attempts of a client while there is no server.
		away = `(connect_error (xhr poll|websocket) error (\{.*\} )?\(active\); )+`
	)
	runNodeCases(t, []nodeCase{
		{
			// Every socket of the connection gets its DISCONNECT, behind what was sent before.
			name: "Socket.Close",
			setup: func(s *goServer) {
				s.onConnect("/", nil)
				last := socketio.NewEvent[string]("last")
				if err := socketio.NewEvent[struct{}]("bye").Handle(s.onConnect("/b", nil), func(ctx context.Context, socket *socketio.Socket, _ struct{}) error {
					if err := last.Emit(ctx, socket, "word"); err != nil {
						return err
					}
					return socket.Close()
				}); err != nil {
					s.t.Fatal(err)
				}
			},
			reference: `
				track("/", "/b");
				io.of("/b").on("connection", (socket) => {
					socket.on("bye", () => { socket.emit("last", "word"); socket.disconnect(true); });
				});`,
			script: `
				const root = socket("/"), b = socket("/b");
				await Promise.all([connected(root), connected(b), upgraded()]);
				b.emit("bye");
				await Promise.all([next(root, "disconnect"), next(b, "disconnect")]);`,
			client: map[string]string{
				"/":  "connect; disconnect io server disconnect",
				"/b": `connect; event \["last","word"\]; disconnect io server disconnect`,
			},
			server: map[string][]string{"/": {ended}, "/b": {ended}},
		},
		{
			// The client connects again by itself.
			name:    "restart after Shutdown",
			restart: true,
			setup:   func(s *goServer) { s.onConnect("/", nil) },
			script: `
				const root = socket("/");
				await Promise.all([connected(root), upgraded()]);
				const again = next(root, "connect");
				await call("restart");
				await again;`,
			client: map[string]string{"/": "connect; disconnect LOST; connect"},
			server: map[string][]string{"/": {"connect; disconnect server shutting down", "connect; disconnect transport close"}},
		},
		{
			// The script of ROADMAP 2.5: one client, whose application does nothing for the
			// reconnection. The server is away until an attempt of the client has failed. The
			// credentials go out again, and so does what the client emits meanwhile.
			name:    "a client through a restart",
			restart: true,
			setup: func(s *goServer) {
				type file struct {
					Name string          `json:"name"`
					Data socketio.Binary `json:"data"`
				}
				s.latest()
				var last atomic.Pointer[socketio.Socket]
				chat := s.onConnect("/chat", func(_ context.Context, socket *socketio.Socket) error {
					last.Store(socket)
					return nil
				})
				s.use(chat, socketio.Auth(func(_ context.Context, _ *socketio.Socket, c struct{ Token string }) error {
					if c.Token != "good" {
						return errors.New("bad token")
					}
					return nil
				}))
				answer(s, chat, "upload", same[file])
				s.steps["ask"] = func(ctx context.Context) error {
					data, err := socketio.NewAckEvent[string, socketio.Binary]("download").EmitWithAck(ctx, last.Load(), "a")
					return got(string(data), err)("a")
				}
			},
			script: ask + `
				const root = socket("/"), chat = socket("/chat", { auth: { token: "good" } });
				chat.on("download", (name, cb) => cb(null, Buffer.from(name)));
				const file = { name: "f", data: Buffer.from([0, 255]) };
				await Promise.all([connected(root), connected(chat), upgraded()]);
				assert.deepEqual(await ask(chat, "upload", file), [null, file]);
				await call("ask");

				const failed = next(chat, "connect_error"), again = [next(root, "connect"), next(chat, "connect")];
				const lost = next(chat, "disconnect");
				await Promise.all([call("stop"), lost]);
				const meanwhile = ask(chat, "upload", file);
				await failed;
				await call("start");
				await Promise.all(again);
				assert.deepEqual(await meanwhile, [null, file]);
				await call("ask");
				root.disconnect();`,
			client: map[string]string{
				"/":     `connect; disconnect LOST; ` + away + `connect; disconnect io client disconnect`,
				"/chat": `connect; event \["download","a",null\]; disconnect LOST; ` + away + `connect; event \["download","a",null\]`,
			},
			server: map[string][]string{
				"/": {"connect; disconnect server shutting down", "connect; disconnect client namespace disconnect"},
				"/chat": {
					`middleware {"token":"good"}; connect; disconnect server shutting down`,
					`middleware {"token":"good"}; connect; disconnect transport close`,
				},
			},
		},
	})
}
