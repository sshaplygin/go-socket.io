package admin

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	dialer "github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// BenchmarkAdmin has the same work in every case: a client sends an event of 64 characters, the
// handler broadcasts it to the four clients of a room, the sender among them, and acknowledges it. An
// operation ends when the sender has the acknowledgement. The clients and the server are in this
// process, with websocket connections in memory, so the time and the allocations are those of both.
//
// disabled is a server without Instrument; idle has it in development mode and no admin client. In
// production and development an admin client is connected. In development it gets five events for each
// operation, one received and four sent. The benchmark waits for all of them, so their way to the
// admin client is a part of the result.
func BenchmarkAdmin(b *testing.B) {
	b.Run("disabled", func(b *testing.B) { benchmarkAdmin(b, nil, "") })
	b.Run("idle", func(b *testing.B) { benchmarkAdmin(b, &Options{Mode: ModeDevelopment}, "") })
	b.Run("production", func(b *testing.B) { benchmarkAdmin(b, &Options{}, `["server_stats"`) })
	b.Run("development", func(b *testing.B) { benchmarkAdmin(b, &Options{Mode: ModeDevelopment}, `["all_sockets"`) })
}

const (
	peers   = 4    // the clients of the application
	reports = 5    // of an operation in development mode
	behind  = 1000 // the most operations whose reports are on their way; QueueRecords holds more
)

type writerFunc func([]byte)

func (f writerFunc) Write(p []byte) (int, error) { f(p); return len(p), nil }

// benchPeer is a client that counts what it receives.
type benchPeer struct {
	conn  engineio.Conn
	ready chan struct{} // closed by the first message with the text that the peer waits for
	found chan struct{} // the messages with the text that it counts
}

func newBenchPeer(b *testing.B, n *network, connect, ready, counted string) *benchPeer {
	b.Helper()
	d := dialer.Dialer{Transports: []transport.Transport{n.websocket()}}
	conn, err := d.Dial("http://server/socket.io/", nil)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = conn.Close() })
	p := &benchPeer{conn: conn, ready: make(chan struct{}), found: make(chan struct{}, reports*behind)}
	go func() {
		defer close(p.found)
		for waiting := true; ; {
			_, r, err := conn.NextReader()
			if err != nil {
				return
			}
			got, err := io.ReadAll(r)
			_ = r.Close()
			if err != nil {
				return
			}
			if waiting && bytes.Contains(got, []byte(ready)) {
				waiting = false
				close(p.ready)
			}
			if counted != "" && bytes.Contains(got, []byte(counted)) {
				p.found <- struct{}{}
			}
		}
	}()
	p.write(b, connect)
	<-p.ready
	return p
}

func (p *benchPeer) write(b *testing.B, message string) {
	w, err := p.conn.NextWriter(frame.String)
	if err == nil {
		_, _ = io.WriteString(w, message)
		err = w.Close()
	}
	if err != nil {
		b.Fatal(err)
	}
}

// wait takes count messages.
func (p *benchPeer) wait(b *testing.B, count int) {
	for range count {
		if _, ok := <-p.found; !ok {
			b.Fatal("the connection has ended")
		}
	}
}

// benchmarkAdmin connects an admin client if its first message after the synchronization is given.
func benchmarkAdmin(b *testing.B, cfg *Options, synchronized string) {
	var overflow atomic.Bool
	log := slog.NewTextHandler(writerFunc(func(line []byte) {
		if bytes.Contains(line, []byte("queue overflow")) {
			overflow.Store(true)
		}
	}), &slog.HandlerOptions{Level: slog.LevelWarn})
	opts := socketio.Options{Logger: slog.New(log), Engine: engineio.Options{PingInterval: time.Hour}}
	var a *Admin
	if cfg != nil {
		cfg.DisableAuth, cfg.ServerID = true, "server-1"
		var err error
		if opts, a, err = Instrument(opts, *cfg); err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = a.Close() })
	}
	srv, err := socketio.NewServer(opts)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = srv.Close() })
	n, err := srv.Namespace(bg, "/")
	if err != nil {
		b.Fatal(err)
	}
	said := socketio.NewEvent[string]("said")
	if err := n.OnConnect(func(_ context.Context, s *socketio.Socket) error { return s.Join("room") }); err != nil {
		b.Fatal(err)
	}
	if err := socketio.NewAckEvent[string, int]("say").Handle(n, func(ctx context.Context, _ *socketio.Socket, text string) (int, error) {
		result, err := said.EmitTo(ctx, n.To("room"), text)
		return result.LocalRecipients, err
	}); err != nil {
		b.Fatal(err)
	}
	if a != nil {
		if err := a.Start(bg, srv); err != nil {
			b.Fatal(err)
		}
	}
	net := serve(b, srv)
	sender := newBenchPeer(b, net, "0", `0{"sid"`, "31[null,4]")
	for range peers - 1 {
		newBenchPeer(b, net, "0", `0{"sid"`, "")
	}
	var watcher *benchPeer
	if synchronized != "" {
		watcher = newBenchPeer(b, net, "0/admin,", synchronized, `["event_`)
	}
	development := watcher != nil && cfg.Mode == ModeDevelopment

	message := `21["say","` + strings.Repeat("m", 64) + `"]`
	open := 0 // the operations whose reports the watcher still gets
	b.ReportAllocs()
	for b.Loop() {
		sender.write(b, message)
		sender.wait(b, 1)
		if development {
			if open++; open == behind {
				watcher.wait(b, reports)
				open--
			}
		}
	}
	measured, rest := b.Elapsed(), time.Now()
	if development {
		watcher.wait(b, reports*open)
	}
	// b.Loop has not measured the way of the last reports.
	b.ReportMetric(float64(measured+time.Since(rest))/float64(b.N), "ns/op")
	if overflow.Load() {
		b.Fatal("a queue overflow: the admin client has not got every event")
	}
}
