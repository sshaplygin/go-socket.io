package otelsocketio_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// loopback reports its broadcasts to the hooks as an adapter with a broker does.
type loopback struct {
	socketio.Adapter
	n     *socketio.Namespace
	hooks *socketio.Hooks
}

func (a loopback) Broadcast(ctx context.Context, p parser.Packet, opts socketio.BroadcastOptions) (socketio.BroadcastResult, error) {
	m := socketio.AdapterMessage{Namespace: a.n.Name(), Pattern: a.n.Pattern(), Kind: "broadcast", Bytes: 1}
	a.hooks.AdapterPublishEnd(a.hooks.AdapterPublishStart(ctx, m), m, nil, 0)
	a.hooks.AdapterReceiveEnd(a.hooks.AdapterReceiveStart(ctx, m), m, nil, 0)
	return a.Adapter.Broadcast(ctx, p, opts)
}

// TestDynamicNamespaceMetrics: clients choose the names of the children of a rule and those that no
// rule takes, and none of them becomes an attribute of a metric. The spans keep them.
func TestDynamicNamespaceMetrics(t *testing.T) {
	const names, pattern = 100, "/room/*"
	for name, tt := range map[string]struct {
		match func(ctx context.Context) bool
		nsp   string
		of    string // the instruments that have the attribute
	}{
		"children": {func(context.Context) bool { return true }, pattern,
			"ack.rtt acks.pending adapter.message.size adapter.messages broadcast.recipients broadcasts connects " +
				"event.duration events.received events.sent socket.duration sockets write_buffer.overflows"},
		"unmatched": {func(context.Context) bool { return false }, "_unknown", "connects"},
		"timed out": {func(ctx context.Context) bool { <-ctx.Done(); return true }, "_unknown", "connects"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := &live{fixture: newFixture(t)}
				var err error
				l.srv, err = socketio.NewServer(socketio.Options{
					Logger: slog.New(slog.DiscardHandler), Hooks: l.socket, Engine: engineio.Options{Hooks: l.engine},
					MaxConcurrentConnects: names, ConnectTimeout: time.Second,
					Adapter: func(ctx context.Context, n *socketio.Namespace) (socketio.Adapter, error) {
						a, err := socketio.MemoryAdapter(ctx, n)
						return loopback{a, n, l.socket}, err
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = l.srv.Close() }()
				ask, news := socketio.NewAckEvent[string, string]("ask"), socketio.NewEvent[string]("news")
				if err := l.srv.NamespaceFunc(socketio.DynamicNamespace{
					Pattern: pattern,
					Match:   func(ctx context.Context, _ string, _ socketio.Handshake) bool { return tt.match(ctx) },
					Setup: func(_ context.Context, n *socketio.Namespace) error {
						return ask.Handle(n, func(ctx context.Context, s *socketio.Socket, text string) (string, error) {
							_, err := news.EmitTo(ctx, n.To(), text)
							ctx, cancel := context.WithTimeout(ctx, time.Millisecond)
							defer cancel()
							_, noAnswer := ask.EmitWithAck(ctx, s, text)
							if noAnswer == nil {
								err = errors.Join(err, errors.New("an answer"))
							}
							return text, err
						})
					},
				}); err != nil {
					t.Fatal(err)
				}
				sid := l.open("S")
				for i := range names {
					l.send(sid, fmt.Sprintf("40/room/%d,", i), false)
				}
				time.Sleep(time.Second) // the deadline of the CONNECTs
				l.settle()
				if tt.nsp == pattern {
					for i := range names {
						l.send(sid, fmt.Sprintf(`42/room/%d,1["ask","x"]`, i), false)
					}
					time.Sleep(time.Millisecond)
					l.settle()
					for i := range names {
						l.send(sid, fmt.Sprintf(`41/room/%d,`, i), false)
					}
					l.socket.WriteBufferFull(context.Background(), socketio.SocketInfo{Namespace: "/room/0", Pattern: pattern})
				}
				seen := map[string]bool{}
				for _, p := range l.points() {
					for _, kv := range p.attrs {
						if kv.Key != "nsp" {
							continue
						}
						seen[strings.TrimPrefix(strings.Fields(p.name)[1], "socketio.")] = true
						if got := kv.Value.String(); got != tt.nsp {
							t.Errorf("%s has nsp=%s", p.name, got)
						}
					}
				}
				if got := strings.Join(slices.Sorted(maps.Keys(seen)), " "); got != tt.of {
					t.Errorf("the attribute nsp is that of %s, want %s", got, tt.of)
				}
				spans := map[string]bool{}
				for _, s := range l.spans.Ended() {
					if strings.HasPrefix(s.Name(), "socketio.connect ") {
						spans[s.Name()] = true
						if has := strings.Contains(attributes(s.Attributes()), " socket_id="); has != (tt.nsp == pattern) {
							t.Errorf("%s has a socket_id: %t", s.Name(), has)
						}
					}
				}
				if len(spans) != names {
					t.Errorf("%d names of spans, want %d", len(spans), names)
				}
			})
		})
	}
}
