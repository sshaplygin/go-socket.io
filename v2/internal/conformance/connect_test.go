//go:build conformance

package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// TestNodeClientConnect covers the life of a socket: how a client is accepted, rejected and
// ended, and when it connects again.
func TestNodeClientConnect(t *testing.T) {
	const (
		accepted = "connect"
		gone     = "connect; disconnect transport close"

		// A socket whose session closes may have read its CONNECT ack. If not, a poll that
		// fails gives it a connect_error of the connection first.
		lost = `(connect; |connect_error xhr poll error \(active\); )?disconnect LOST`
	)
	eight, eightClient, eightServer := []string{}, map[string]string{}, map[string][]string{}
	for i := range 8 {
		nsp := fmt.Sprintf("/%d", i)
		eight, eightClient[nsp], eightServer[nsp] = append(eight, nsp), accepted, []string{"middleware; " + gone}
	}
	threeLost := append(slices.Repeat([]string{"disconnect parse error"}, 3), "disconnect transport close")
	runNodeCases(t, []nodeCase{
		{
			name: "connect",
			setup: func(s *goServer) {
				s.onConnect("/", nil)
				s.onConnect("/b", nil)
			},
			reference: `track("/", "/b")`,
			script: `
				const unknown = socket("/unknown");
				await Promise.all([connected(socket("/")), connected(socket("/b")), next(unknown, "connect_error")]);`,
			client: map[string]string{"/": accepted, "/b": accepted, "/unknown": "connect_error Invalid namespace"},
			server: map[string][]string{"/": {gone}, "/b": {gone}},
		},
		{
			// The second CONNECT of /b leaves when the client reads the CONNECT_ERROR.
			name: "auth",
			setup: func(s *goServer) {
				type credentials struct{ Token string }
				s.onConnect("/", nil)
				s.use(s.onConnect("/b", nil), socketio.Auth(func(_ context.Context, _ *socketio.Socket, c credentials) error {
					if c.Token != "good" {
						return errors.New("bad token")
					}
					return nil
				}))
			},
			reference: `track("/", "/b"); use("/b", (auth) => auth.token === "good" ? "" : "bad token")`,
			script: `
				let token = "bad";
				const b = socket("/b", { auth: (send) => send({ token }) });
				b.once("connect_error", () => { token = "good"; b.connect(); });
				await Promise.all([connected(socket("/")), connected(b)]);`,
			client: map[string]string{"/": accepted, "/b": "connect_error bad token; connect"},
			server: map[string][]string{"/": {gone}, "/b": {`middleware {"token":"bad"}`, `middleware {"token":"good"}; ` + gone}},
		},
		{
			// The client gives up and closes its connection, which has to upgrade before. Another
			// attempt would be recorded.
			name: "rejection",
			setup: func(s *goServer) {
				s.use(s.onConnect("/", nil), func(context.Context, *socketio.Socket, json.RawMessage) error {
					return errors.New("no entry")
				})
			},
			reference: `track("/"); use("/", () => "no entry")`,
			script: `
				await upgraded();
				await next(socket("/", { auth: { a: 1 } }), "connect_error");`,
			client: map[string]string{"/": "connect_error no entry"},
			server: map[string][]string{"/": {`middleware {"a":1}`}},
		},
		{
			// More than Options.MaxConcurrentConnects.
			name: "eight namespaces",
			setup: func(s *goServer) {
				for _, nsp := range eight {
					s.use(s.onConnect(nsp, nil), func(context.Context, *socketio.Socket, json.RawMessage) error {
						time.Sleep(30 * time.Millisecond)
						return nil
					})
				}
			},
			reference: `
				for (let i = 0; i < 8; i++) {
					track("/" + i);
					use("/" + i, () => new Promise((resolve) => setTimeout(resolve, 30)));
				}`,
			script: `
				await Promise.all([0, 1, 2, 3, 4, 5, 6, 7].map((i) => connected(socket("/" + i))));`,
			client: eightClient,
			server: eightServer,
		},
		{
			// The first CONNECT gets no answer; its middleware runs until the second arrives.
			name:     "disconnect and connect in the middleware",
			replaced: true,
			setup: func(s *goServer) {
				s.onConnect("/", nil)
				s.use(s.onConnect("/b", nil), func(ctx context.Context, socket *socketio.Socket, auth json.RawMessage) error {
					if string(auth) != `{"n":1}` {
						return nil
					}
					return s.untilReplaced(ctx, "/b", socket)
				})
			},
			script: `
				await connected(socket("/"));
				const b = socket("/b", { auth: { n: 1 } });
				await call("pending");
				b.disconnect();
				b.auth = { n: 2 };
				b.connect();
				await connected(b);`,
			client: map[string]string{"/": accepted, "/b": accepted},
			server: map[string][]string{"/": {gone}, "/b": {`middleware {"n":1}; replaced`, `middleware {"n":2}; ` + gone}},
		},
		{
			name:     "disconnect and connect in OnConnect",
			replaced: true,
			setup: func(s *goServer) {
				s.onConnect("/", nil)
				var calls atomic.Int32
				s.onConnect("/b", func(ctx context.Context, socket *socketio.Socket) error {
					if calls.Add(1) == 1 {
						_ = s.untilReplaced(ctx, "/b", socket)
					}
					return nil
				})
			},
			script: `
				await connected(socket("/"));
				const b = socket("/b");
				await call("pending");
				b.disconnect();
				b.connect();
				await connected(b);`,
			client: map[string]string{"/": accepted, "/b": accepted},
			server: map[string][]string{"/": {gone}, "/b": {"connect; replaced; disconnect client namespace disconnect", gone}},
		},
		{
			// The session goes on for the other namespace.
			name: "Disconnect in OnConnect",
			setup: func(s *goServer) {
				s.onConnect("/", nil)
				s.onConnect("/b", func(ctx context.Context, socket *socketio.Socket) error {
					return errors.Join(socket.SendPacket(ctx, event("bye")), socket.Disconnect())
				})
			},
			reference: `
				track("/", "/b");
				io.of("/b").on("connection", (socket) => { socket.emit("bye"); socket.disconnect(); });`,
			script: `
				await Promise.all([connected(socket("/")), next(socket("/b"), "disconnect")]);`,
			client: map[string]string{"/": accepted, "/b": `connect; event \["bye"\]; disconnect io server disconnect`},
			server: map[string][]string{"/": {gone}, "/b": {"connect; disconnect server namespace disconnect"}},
		},
		{
			// The client gives up as after a rejection.
			name: "Disconnect in a middleware",
			setup: func(s *goServer) {
				s.use(s.onConnect("/", nil), func(_ context.Context, socket *socketio.Socket, _ json.RawMessage) error {
					return socket.Disconnect()
				})
			},
			script: `
				await upgraded();
				await next(socket("/"), "connect_error");`,
			client: map[string]string{"/": "connect_error " + socketio.ErrSocketClosed.Error()},
			server: map[string][]string{"/": {"middleware"}},
		},
		{
			// The session goes on for the other namespace.
			name: "disconnect",
			setup: func(s *goServer) {
				s.onConnect("/", nil)
				s.onConnect("/b", nil)
			},
			reference: `track("/", "/b")`,
			script: `
				const b = socket("/b");
				await Promise.all([connected(socket("/")), connected(b)]);
				b.disconnect();`,
			client: map[string]string{"/": accepted, "/b": "connect; disconnect io client disconnect"},
			server: map[string][]string{"/": {gone}, "/b": {"connect; disconnect client namespace disconnect"}},
		},
		{
			// The client closes the session behind the DISCONNECT.
			name:      "disconnect of the only namespace",
			setup:     func(s *goServer) { s.onConnect("/", nil) },
			reference: `track("/")`,
			script: `
				await upgraded();
				const root = socket("/");
				await connected(root);
				root.disconnect();`,
			client: map[string]string{"/": "connect; disconnect io client disconnect"},
			server: map[string][]string{"/": {"connect; disconnect client namespace disconnect"}},
		},
		{
			// The middleware of the first CONNECT still runs when the second one arrives, which
			// replaces it.
			name:     "two CONNECTs with a middleware",
			replaced: true,
			setup: func(s *goServer) {
				s.onConnect("/", nil)
				var calls atomic.Int32
				s.use(s.onConnect("/b", nil), func(ctx context.Context, socket *socketio.Socket, _ json.RawMessage) error {
					if calls.Add(1) == 1 {
						return s.untilReplaced(ctx, "/b", socket)
					}
					return nil
				})
			},
			script: `
				await connected(socket("/"));
				const b = socket("/b");
				b.connect();
				await connected(b);`,
			client: map[string]string{"/": accepted, "/b": accepted},
			server: map[string][]string{"/": {gone}, "/b": {"middleware; replaced", "middleware; " + gone}},
		},
		{
			// The first CONNECT is answered when the second one arrives, which closes the
			// session. After the reconnection each namespace sends one. The close comes after
			// the upgrade: during it, the client may not notice (README, "Not covered").
			name: "two CONNECTs without a middleware",
			setup: func(s *goServer) {
				s.onConnect("/", nil)
				s.namespace("/b")
			},
			script: `
				const root = socket("/");
				await connected(root);
				await upgraded();
				const b = socket("/b");
				b.connect();
				await next(root, "disconnect");
				await Promise.all([next(root, "connect"), next(b, "connect")]);`,
			client: map[string]string{"/": "connect; disconnect LOST; connect", "/b": lost + "; connect"},
			server: map[string][]string{
				"/":  {"connect; disconnect parse error", gone},
				"/b": {"disconnect parse error", "disconnect transport close"},
			},
		},
		{
			// A client that calls connect() again in a connect handler does this after each
			// reconnection, and is connected only once it stops (docs/V2_PROTOCOL.md). Its
			// CONNECTs wait for the last transport (README, "Not covered").
			name: "two CONNECTs in each connect handler",
			setup: func(s *goServer) {
				s.namespace("/")
				s.namespace("/b")
			},
			script: `
				const auth = (send) => upgraded().then(() => send({}));
				const root = socket("/", { auth });
				const b = socket("/b", { auth });
				for (let i = 0; i < 3; i++) {
					root.once("connect", () => b.connect());
					await next(root, "disconnect");
				}
				await Promise.all([next(root, "connect"), next(b, "connect")]);`,
			client: map[string]string{"/": "(connect; disconnect LOST; ){3}connect", "/b": "(" + lost + "; ){3}connect"},
			server: map[string][]string{"/": threeLost, "/b": threeLost},
		},
		{
			// /b connects over the last transport, so the server has upgraded when the queue
			// overflows (README, "Not covered"). The message alone is larger than the queue: the
			// speed of the connection does not matter.
			name:    "outbound overflow",
			options: socketio.Options{OutboundQueueBytes: 64 << 10},
			setup: func(s *goServer) {
				var root atomic.Pointer[socketio.Socket]
				s.onConnect("/", func(_ context.Context, socket *socketio.Socket) error {
					root.Store(socket)
					return nil
				})
				s.onConnect("/b", nil)
				s.steps["overflow"] = func(ctx context.Context) error {
					err := root.Load().SendPacket(ctx, event(strings.Repeat("x", 64<<10)))
					if !errors.Is(err, socketio.ErrWriteBufferFull) {
						return fmt.Errorf("SendPacket = %v, want ErrWriteBufferFull", err)
					}
					return nil
				}
			},
			script: `
				const root = socket("/");
				await upgraded();
				const b = socket("/b");
				await Promise.all([connected(root), connected(b)]);
				const again = Promise.all([next(root, "connect"), next(b, "connect")]);
				await call("overflow");
				await again;`,
			client: map[string]string{"/": "connect; disconnect LOST; connect", "/b": "connect; disconnect LOST; connect"},
			server: map[string][]string{"/": {"connect; disconnect write buffer full", gone}, "/b": {"connect; disconnect write buffer full", gone}},
		},
	})
}

func event(args ...string) parser.Packet {
	data, _ := json.Marshal(args) // strings have an encoding
	return parser.Packet{Type: parser.Event, Data: data}
}
