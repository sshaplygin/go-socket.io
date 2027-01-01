//go:build conformance

package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

// onError records the errors that the namespace reports.
func (s *goServer) onError(n *socketio.Namespace) {
	s.t.Helper()
	if err := n.OnError(func(_ context.Context, socket *socketio.Socket, err error) {
		s.record(n.Name(), socket, "error "+err.Error())
	}); err != nil {
		s.t.Fatal(err)
	}
}

// failsOn is the handler that fails for "fail" and for "denied", and else answers.
func failsOn(_ context.Context, _ *socketio.Socket, v string) (string, error) {
	switch v {
	case "fail":
		return "", errors.New("private")
	case "denied":
		return "", fmt.Errorf("private: %w", &socketio.AckError{Code: "denied", Message: "not you"})
	}
	return v + "!", nil
}

// failsOnEvent is failsOn without a result.
func failsOnEvent(ctx context.Context, s *socketio.Socket, v string) error {
	_, err := failsOn(ctx, s, v)
	return err
}

type swapped = socketio.Args2[socketio.Binary, int]

// descriptors are the event "event" without a result and "ack" with one, "swap" with two of them
// and "none" with none.
type descriptors struct {
	event   socketio.Event[string]
	ack     socketio.AckEvent[string, string]
	swap    socketio.AckEvent[socketio.Args2[int, socketio.Binary], swapped]
	nothing socketio.AckEvent[none, none]
}

// ackDescriptors returns them with the convention that plain tells.
func ackDescriptors(plain bool) descriptors {
	d := descriptors{
		event:   socketio.NewEvent[string]("event"),
		ack:     socketio.NewAckEvent[string, string]("ack"),
		swap:    socketio.NewAckEvent[socketio.Args2[int, socketio.Binary], swapped]("swap"),
		nothing: socketio.NewAckEvent[none, none]("none"),
	}
	if plain {
		d = descriptors{d.event.PlainAck(), d.ack.PlainAck(), d.swap.PlainAck(), d.nothing.PlainAck()}
	}
	return d
}

// ackEvents registers them on "/".
func ackEvents(s *goServer, plain bool) *socketio.Namespace {
	d := ackDescriptors(plain)
	n, _ := s.latest()
	if err := errors.Join(
		d.event.Handle(n, failsOnEvent),
		d.ack.Handle(n, failsOn),
		d.swap.Handle(n, func(_ context.Context, _ *socketio.Socket, v socketio.Args2[int, socketio.Binary]) (swapped, error) {
			return swapped{First: v.Second, Second: v.First}, nil
		}),
		d.nothing.Handle(n, same[none]),
	); err != nil {
		s.t.Fatal(err)
	}
	return n
}

// TestNodeClientErrors covers what a client gets for a failure, in both conventions of an
// acknowledgement, and what OnError gets.
func TestNodeClientErrors(t *testing.T) {
	const (
		gone = "connect; disconnect transport close"

		// The answers of the server, for a script.
		failures = `
			const internal = { code: "internal_error", message: "internal error" };
			const denied = { code: "denied", message: "not you" };`

		// The handlers of ackEvents on the reference server. ok adds what a success has first.
		reference = `
			track("/");
			const failures = {
				fail: { code: "internal_error", message: "internal error" },
				denied: { code: "denied", message: "not you" },
			};
			io.on("connection", (socket) => {
				socket.on("event", (v, cb) => failures[v] ? cb(failures[v]) : cb(...ok));
				socket.on("ack", (v, cb) => failures[v] ? cb(failures[v]) : cb(...ok, v + "!"));
				socket.on("swap", (a, b, cb) => cb(...ok, b, a));
				socket.on("none", (cb) => cb(...ok));
			});`

		private = "error private; error private: denied: not you"
	)
	root, left := map[string]string{"/": "connect"}, map[string][]string{"/": {gone}}
	runNodeCases(t, []nodeCase{
		{
			// emitWithAck() has the first argument only, so a success loses its result.
			name:      "error-first acknowledgements of the server",
			setup:     func(s *goServer) { ackEvents(s, false) },
			reference: "const ok = [null];" + reference,
			script: ask + failures + `
				const s = socket("/"), t = () => s.timeout(10000), file = Buffer.from("b");
				for (const event of ["event", "ack"]) {
					const result = event === "ack" ? ["a!"] : [];
					assert.deepEqual(await ask(s, event, "a"), [null, ...result]);
					assert.deepEqual(await ask(s, event, "fail"), [internal]);
					assert.deepEqual(await ask(s, event, "denied"), [denied]);
					assert.deepEqual(await ask(t(), event, "a"), [null, null, ...result]);
					assert.deepEqual(await ask(t(), event, "denied"), [null, denied]);
					for (const caller of [() => s, t]) { // timeout() holds for one emit
						assert.equal(await caller().emitWithAck(event, "a"), null);
						assert.deepEqual(await caller().emitWithAck(event, "fail"), internal);
						assert.deepEqual(await caller().emitWithAck(event, "denied"), denied);
					}
				}
				assert.deepEqual(await ask(s, "swap", 1, file), [null, file, 1]);
				assert.deepEqual(await ask(t(), "swap", 1, file), [null, null, file, 1]);
				assert.deepEqual(await ask(s, "none"), [null]);`,
			client: root,
			server: left,
		},
		{
			name:      "plain acknowledgements of the server",
			setup:     func(s *goServer) { ackEvents(s, true) },
			reference: "const ok = [];" + reference,
			script: ask + failures + `
				const s = socket("/"), t = () => s.timeout(10000), file = Buffer.from("b");
				for (const event of ["event", "ack"]) {
					const result = event === "ack" ? ["a!"] : [];
					assert.deepEqual(await ask(s, event, "a"), result);
					assert.deepEqual(await ask(s, event, "fail"), [internal]);
					assert.deepEqual(await ask(s, event, "denied"), [denied]);
					assert.deepEqual(await ask(t(), event, "a"), [null, ...result]);
					assert.deepEqual(await ask(t(), event, "denied"), [null, denied]);
					for (const caller of [() => s, t]) { // timeout() holds for one emit
						assert.equal(await caller().emitWithAck(event, "a"), result[0]);
						assert.deepEqual(await caller().emitWithAck(event, "fail"), internal);
						assert.deepEqual(await caller().emitWithAck(event, "denied"), denied);
					}
				}
				assert.deepEqual(await ask(s, "swap", 1, file), [file, 1]);
				assert.deepEqual(await ask(t(), "swap", 1, file), [null, file, 1]);
				assert.deepEqual(await s.emitWithAck("swap", 1, file), file);
				assert.deepEqual(await ask(s, "none"), []);`,
			client: root,
			server: left,
		},
		{
			// Node answers none of them. The last event has no acknowledgement ID.
			name: "failures of the runtime",
			setup: func(s *goServer) {
				s.onError(ackEvents(s, false))
				b := s.onConnect("/b", nil)
				s.onError(b)
				if err := socketio.NewAckEvent[string, string]("ack").PlainAck().Handle(b, failsOn); err != nil {
					s.t.Fatal(err)
				}
			},
			script: ask + `
				const s = socket("/"), b = socket("/b"), t = () => b.timeout(10000);
				const invalid = { code: "invalid_payload", message: "invalid payload" };
				const unknown = { code: "unknown_event", message: "unknown event" };
				assert.deepEqual(await ask(s, "ack", { an: "object" }), [invalid]);
				assert.deepEqual(await ask(s, "who"), [unknown]);
				assert.deepEqual(await ask(b, "ack", { an: "object" }), [invalid]);
				assert.deepEqual(await ask(t(), "ack"), [null, invalid]);
				assert.deepEqual(await b.emitWithAck("who"), unknown);
				b.emit("who");`,
			client: map[string]string{"/": "connect", "/b": "connect"},
			server: map[string][]string{
				"/": {`connect; ` +
					`error socketio: the payload of the event "ack": parser: invalid Socket.IO packet: json: cannot unmarshal object into Go value of type string; ` +
					`error socketio: no handler for the event "who"; disconnect transport close`},
				"/b": {`connect; ` +
					`error socketio: the payload of the event "ack": parser: invalid Socket.IO packet: json: cannot unmarshal object into Go value of type string; ` +
					`error socketio: the payload of the event "ack": parser: wrong number of arguments; ` +
					`error socketio: no handler for the event "who"; error socketio: no handler for the event "who"; disconnect transport close`},
			},
		},
		{
			// A handler that fails, with and without an acknowledgement ID.
			name: "errors of the handlers",
			setup: func(s *goServer) {
				s.onError(ackEvents(s, false))
			},
			script: ask + failures + `
				const s = socket("/");
				for (const event of ["event", "ack"]) {
					s.emit(event, "fail");
					s.emit(event, "denied");
					assert.deepEqual(await ask(s, event, "fail"), [internal]);
					assert.deepEqual(await ask(s, event, "denied"), [denied]);
				}`,
			client: root,
			server: map[string][]string{"/": {"connect; " + strings.Repeat(private+"; ", 4) + "disconnect transport close"}},
		},
		{
			// The client answers a Go EmitWithAck in both conventions.
			name: "acknowledgements of the client",
			setup: func(s *goServer) {
				_, last := s.latest()
				failure := func(_ string, err error) error {
					var e *socketio.AckError
					if !errors.As(err, &e) || *e != (socketio.AckError{Code: "denied", Message: "not you"}) {
						return fmt.Errorf("got %v, want the failure of the client", err)
					}
					return nil
				}
				s.steps["ask"] = func(ctx context.Context) error {
					socket := last.Load()
					var errs []error
					for _, plain := range []bool{false, true} {
						text := socketio.NewAckEvent[string, string]("error-first")
						file := socketio.NewAckEvent[string, socketio.Binary]("error-first file")
						if plain {
							text = socketio.NewAckEvent[string, string]("plain").PlainAck()
							file = socketio.NewAckEvent[string, socketio.Binary]("plain file").PlainAck()
						}
						b, err := file.EmitWithAck(ctx, socket, "a")
						errs = append(errs,
							got(text.EmitWithAck(ctx, socket, "a"))("a!"),
							failure(text.EmitWithAck(ctx, socket, "denied")),
							got(string(b), err)("file"),
						)
					}
					return errors.Join(errs...)
				}
			},
			script: `
				const s = socket("/");
				const denied = { code: "denied", message: "not you" };
				s.on("error-first", (v, cb) => v === "denied" ? cb(denied) : cb(null, v + "!"));
				s.on("error-first file", (v, cb) => cb(null, Buffer.from("file")));
				s.on("plain", (v, cb) => cb(v === "denied" ? denied : v + "!"));
				s.on("plain file", (v, cb) => cb(Buffer.from("file")));
				await connected(s);
				await call("ask");`,
			client: map[string]string{"/": `connect(; event \["(error-first|plain)( file)?","(a|denied)",null\]){6}`},
			server: left,
		},
		{
			name: "data of a rejection",
			setup: func(s *goServer) {
				reject := func(context.Context, *socketio.Socket, json.RawMessage) error {
					return &socketio.ConnectError{Message: "no entry", Data: []byte(`{"retry":7,"hosts":["a","b"]}`)}
				}
				s.use(s.onConnect("/", nil), reject)
				s.onConnect("/b", nil)
			},
			reference: `
				track("/", "/b");
				use("/", () => Object.assign(new Error("no entry"), { data: { retry: 7, hosts: ["a", "b"] } }));`,
			script: `
				const s = socket("/");
				const [e] = await Promise.all([next(s, "connect_error"), connected(socket("/b"))]);
				assert.ok(e instanceof Error);
				assert.deepEqual(e.data, { retry: 7, hosts: ["a", "b"] });`,
			client: map[string]string{"/": `connect_error no entry {"retry":7,"hosts":\["a","b"\]}`, "/b": "connect"},
			server: map[string][]string{"/": {"middleware"}, "/b": {gone}},
		},
		{
			// An error of OnConnect reaches the client and OnError, one of a middleware the
			// client only. OnDisconnect follows neither. Data over the limit is left out.
			name: "rejection by OnConnect",
			setup: func(s *goServer) {
				data := json.RawMessage(`{"retry":7}`)
				s.onError(s.onConnect("/", func(context.Context, *socketio.Socket) error {
					return fmt.Errorf("sorry: %w", &socketio.ConnectError{Message: "full", Data: data})
				}))
				s.onError(s.onConnect("/large", func(context.Context, *socketio.Socket) error {
					return &socketio.ConnectError{Message: "full", Data: []byte(`"` + strings.Repeat("x", 8<<10) + `"`)}
				}))
				denied := s.onConnect("/denied", nil)
				s.onError(denied)
				s.use(denied, func(context.Context, *socketio.Socket, json.RawMessage) error { return errors.New("no entry") })
				s.onConnect("/b", nil)
			},
			script: `
				await Promise.all([
					next(socket("/"), "connect_error"), next(socket("/large"), "connect_error"),
					next(socket("/denied"), "connect_error"), connected(socket("/b")),
				]);`,
			client: map[string]string{
				"/": `connect_error sorry: full {"retry":7}`, "/large": "connect_error full",
				"/denied": "connect_error no entry", "/b": "connect",
			},
			server: map[string][]string{
				"/": {"connect; error sorry: full"}, "/large": {"connect; error full"}, "/denied": {"middleware"}, "/b": {gone},
			},
		},
		{
			// The client is answered at the deadline, whatever OnConnect does.
			name:    "OnConnect past its deadline",
			options: socketio.Options{ConnectTimeout: 2 * time.Second},
			setup: func(s *goServer) {
				s.onConnect("/", nil)
				answered := make(chan struct{})
				s.onError(s.onConnect("/b", func(ctx context.Context, _ *socketio.Socket) error {
					<-answered
					return ctx.Err()
				}))
				s.steps["answered"] = func(context.Context) error { close(answered); return nil }
				s.t.Cleanup(func() {
					select {
					case <-answered:
					default:
						close(answered)
					}
				})
			},
			script: `
				await Promise.all([connected(socket("/")), next(socket("/b"), "connect_error")]);
				await call("answered");`,
			client: map[string]string{"/": "connect", "/b": "connect_error context deadline exceeded"},
			server: map[string][]string{"/": {gone}, "/b": {"connect; error context deadline exceeded"}},
		},
	})
}
