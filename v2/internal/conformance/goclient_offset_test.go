//go:build conformance

package conformance

import (
	"context"
	"errors"
	"fmt"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

// goClientOffsetCases are the events of a server with connection state recovery, which appends an
// offset to them, and of one without (docs/ROADMAP.md, 2.3, Offset argument).
func goClientOffsetCases() []goClientCase {
	const (
		closed = "disconnect client namespace disconnect"
		arity  = `error socketio: the payload of the event "%s": parser: wrong number of arguments; `
		offset = ` "[0-9A-Za-z_.-]+"`
		file   = ` {"_placeholder":true,"num":0}` // also as a regular expression
	)
	script := func(ctx context.Context, g *goClient) error {
		cl := g.at["/"]
		return errors.Join(
			socketio.NewEvent[string]("text").HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, v string) error {
				g.record("/", "text "+v)
				return nil
			}),
			socketio.NewEvent[socketio.Args2[int, string]]("pair").HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, v socketio.Args2[int, string]) error {
				g.record("/", fmt.Sprint("pair ", v.First, " ", v.Second))
				return nil
			}),
			socketio.NewEvent[none]("typing").HandleClient(cl, func(context.Context, socketio.Endpoint, none) error {
				g.record("/", "typing")
				return nil
			}),
			socketio.NewEvent[socketio.Binary]("file").HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, v socketio.Binary) error {
				g.record("/", "file "+string(v))
				return nil
			}),
			socketio.NewEvent[socketio.Args2[string, socketio.Binary]]("note").HandleClient(cl,
				func(_ context.Context, _ socketio.Endpoint, v socketio.Args2[string, socketio.Binary]) error {
					g.record("/", "note "+v.First+" "+string(v.Second))
					return nil
				}),
			socketio.NewEvent[nested]("nested").HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, v nested) error {
				g.record("/", fmt.Sprintf("nested %s %s %s", v.Text, v.File, v.Files))
				return nil
			}),
			socketio.NewAckEvent[string, string]("ask").HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, v string) (string, error) {
				return v + "!", nil
			}),
			cl.RegisterEvent("raw", func(_ context.Context, _ socketio.Endpoint, e socketio.RawEvent) error {
				text := "raw"
				for _, v := range e.Args.Values {
					text += " " + string(v)
				}
				g.record("/", text)
				return nil
			}),
			g.records("/", "done"), connects(ctx, g), g.recorded(ctx, "/", "done 1"),
		)
	}
	// An offset is on the events to one socket and on broadcasts, with attachments or without, and not
	// on one with an acknowledgement.
	const server = `
		track("/");
		io.on("connection", (socket) => {
			socket.emit("text", "a");
			io.emit("text", "b");
			socket.emit("pair", 1, "b");
			socket.emit("typing");
			socket.emit("raw");
			socket.emit("raw", 1, "b");
			socket.emit("raw", Buffer.from("b"));
			socket.emit("file", Buffer.from("b"));
			io.emit("note", "a", Buffer.from("b"));
			socket.emit("nested", { text: "t", file: Buffer.from("1"), files: [Buffer.from("2"), Buffer.from("3")] });
			socket.emit("text", "a", "too many");
			socket.emit("pair", 1, "b", "too many");
			socket.emit("file", Buffer.from("b"), "too many");
			socket.emit("ask", "a", (...reply) => {
				assert.deepEqual(reply, [null, "a!"]);
				socket.emit("done", 1);
			});
		});`
	events := func(offset string) map[string]string {
		return map[string]string{"/": "connect; text a; text b; pair 1 b; typing; raw" + offset + `; raw 1 "b"` + offset + "; raw" + file + offset +
			`; file b; note a b; nested t 1 \[2 3\]; ` +
			fmt.Sprintf(arity, "text") + fmt.Sprintf(arity, "pair") + fmt.Sprintf(arity, "file") + "done 1; " + closed}
	}
	tracked := map[string][]string{"/": {"connect; " + closed}}
	return []goClientCase{
		{
			name: "connection state recovery", server: server, serverOptions: `{"connectionStateRecovery":{}}`, script: script,
			clientEvents: events(offset), serverEvents: tracked,
		},
		{
			name: "no connection state recovery", server: server, script: script,
			clientEvents: events(""), serverEvents: tracked,
		},
	}
}
