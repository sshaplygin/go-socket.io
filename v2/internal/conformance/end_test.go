//go:build conformance

package conformance

import (
	"context"
	"testing"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

// TestNodeClientEnd covers the ends of a connection that the server starts.
func TestNodeClientEnd(t *testing.T) {
	const ended = "connect; disconnect server namespace disconnect"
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
	})
}
