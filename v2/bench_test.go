package socketio

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// quietConn is a connection on which nothing arrives and from which nobody writes, so the
// tests and the benchmarks that use it measure the runtime without a transport.
type quietConn struct {
	engineConn
	id string
}

func (c quietConn) ID() string                       { return c.id }
func (c quietConn) LifetimeContext() context.Context { return bg }
func (c quietConn) CloseReason() string              { return "" }
func (c quietConn) CloseWithReason(string) error     { return nil }
func (c quietConn) HandshakeRequest() engineio.HandshakeRequest {
	return engineio.HandshakeRequest{}
}

// quietServer has the namespace "/" and logs nothing, unless opts have a logger.
func quietServer(t testing.TB, opts Options) (*Server, *Namespace) {
	t.Helper()
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	srv, err := NewServer(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, srv.Close()) })
	n, err := srv.Namespace(bg, "/")
	require.NoError(t, err)
	return srv, n
}

// quietSockets connects n sockets, each on a session of its own.
func quietSockets(t testing.TB, srv *Server, n int) []*Socket {
	t.Helper()
	sockets := make([]*Socket, n)
	for i := range sockets {
		ses := newSession(srv, quietConn{id: fmt.Sprint(i)})
		require.True(t, srv.track(ses))
		require.NoError(t, ses.handle(parser.Packet{Type: parser.Connect, Namespace: "/"}))
		ses.mu.Lock()
		sockets[i] = ses.sockets["/"]
		ses.mu.Unlock()
	}
	<-srv.userCode.returned()
	for _, s := range sockets {
		s.empty()
	}
	return sockets
}

// empty writes what is queued for the session of s to nobody. The array of the queue stays.
func (s *Socket) empty() {
	q := s.ses.out
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, g := range q.groups {
		q.count--
		q.bytes -= g.size
	}
	clear(q.groups)
	q.groups = q.groups[:0]
}

// TestBroadcastEncodesOnce: neither the calls of the codec nor the bytes nor the allocations
// of a broadcast grow with the recipients.
func TestBroadcastEncodesOnce(t *testing.T) {
	allocations := func(recipients int) float64 {
		srv, n := quietServer(t, Options{})
		sockets := quietSockets(t, srv, recipients)
		e := NewEvent[Args2[counted, Binary]]("e")
		v := Args2[counted, Binary]{counted{&atomic.Int32{}}, make(Binary, 1000)}
		send := func() {
			v.First.calls.Store(0)
			result, err := e.EmitTo(bg, n.To(), v)
			if err != nil || result.LocalRecipients != recipients || v.First.calls.Load() != 1 {
				t.Errorf("%v, %v, %d encodings", result, err, v.First.calls.Load())
			}
		}
		send()
		first := sockets[0].ses.out.groups[0]
		for _, s := range sockets {
			require.Len(t, s.ses.out.groups, 1)
			require.Same(t, &first.text[0], &s.ses.out.groups[0].text[0])
			require.Same(t, &first.attachments[0][0], &s.ses.out.groups[0].attachments[0][0])
		}
		return testing.AllocsPerRun(20, func() {
			for _, s := range sockets {
				s.empty()
			}
			send()
		})
	}
	few, many := allocations(1), allocations(200)
	require.InDelta(t, few, many, 20, "allocations for 1 and for 200 recipients") // a pool loses some
}

// BenchmarkBroadcast broadcasts an event of 1 KiB to every socket of a namespace, each on a
// session of its own. It includes the queues of the sessions and no transport.
func BenchmarkBroadcast(b *testing.B) {
	for _, recipients := range []int{1, 100, 10000} {
		b.Run(fmt.Sprintf("recipients=%d", recipients), func(b *testing.B) {
			srv, n := quietServer(b, Options{})
			sockets := quietSockets(b, srv, recipients)
			payload := strings.Repeat("x", 1024)
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if i%256 == 255 {
					b.StopTimer()
					for _, s := range sockets {
						s.empty()
					}
					b.StartTimer()
				}
				if result, err := news.EmitTo(bg, n.To(), payload); err != nil || result.LocalRecipients != recipients {
					b.Fatal(result, err)
				}
			}
		})
	}
}

// BenchmarkEventDispatch handles one event of 64 characters that asks for an acknowledgement:
// it decodes the message, queues the event, calls the typed handler and queues the encoded
// answer. All of it runs on one goroutine, so that two versions can be compared to a few
// percent. The transport and the start of the goroutine that a socket has for its events are
// not in it.
//
// Every server has LoggingHooks. Their logger discards all records in no-hooks, and is a
// slog.JSONHandler at ERROR in logging-hooks-at-error. In recording-hooks the event hooks of
// the application keep what they got.
func BenchmarkEventDispatch(b *testing.B) {
	b.Run("no-hooks", func(b *testing.B) { benchmarkEventDispatch(b, Options{}) })
	b.Run("logging-hooks-at-error", func(b *testing.B) {
		h := slog.NewJSONHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})
		benchmarkEventDispatch(b, Options{Logger: slog.New(h)})
	})
	b.Run("recording-hooks", func(b *testing.B) {
		var started EventInfo
		var ended EventResult
		events := 0
		benchmarkEventDispatch(b, Options{Hooks: &Hooks{
			EventStart: func(ctx context.Context, e EventInfo) context.Context { started = e; return ctx },
			EventEnd:   func(_ context.Context, _ EventInfo, r EventResult) { ended = r; events++ },
		}})
		if events < b.N || !started.HandlerFound || !ended.AckQueued {
			b.Fatalf("%d of %d events were recorded: %v %v", events, b.N, started, ended)
		}
	})
}

func benchmarkEventDispatch(b *testing.B, opts Options) {
	srv, n := quietServer(b, opts)
	handled := 0
	require.NoError(b, NewAckEvent[string, string]("echo").Handle(n, func(_ context.Context, _ *Socket, v string) (string, error) {
		handled++
		return v, nil
	}))
	s := quietSockets(b, srv, 1)[0]
	assembler, err := parser.NewAssembler(srv.limits)
	require.NoError(b, err)
	text := strings.Repeat("m", 64)
	message, answer := []byte(`21["echo","`+text+`"]`), `31[null,"`+text+`"]`
	b.ReportAllocs()
	for b.Loop() {
		p, _, err := assembler.Text(message)
		if err != nil {
			b.Fatal(err)
		}
		s.mu.Lock()
		s.working = true // wake would start a goroutine
		s.mu.Unlock()
		srv.userCode.enter()
		s.receive(p)
		s.work(nil)
		if queued := s.ses.out.groups; len(queued) != 1 || string(queued[0].text) != answer {
			b.Fatalf("queued: %d messages", len(queued))
		}
		s.empty()
	}
	if handled < b.N {
		b.Fatalf("%d of %d events were handled", handled, b.N)
	}
}

// BenchmarkServerSnapshot takes a snapshot of at most 1000 sockets on servers with more and more of
// them, each in three rooms, while one socket joins and leaves a room without a pause. ns/op is the
// time of a snapshot, during which every change of the server waits. It logs the longest Join of the
// run, which has waited for one snapshot, or longer when the machine was busy.
func BenchmarkServerSnapshot(b *testing.B) {
	for _, connected := range []int{1000, 10000, 100000} {
		b.Run(fmt.Sprintf("sockets=%d", connected), func(b *testing.B) {
			srv, _ := quietServer(b, Options{})
			sockets := quietSockets(b, srv, connected)
			for i, s := range sockets {
				require.NoError(b, s.Join("all", Room(fmt.Sprint("room ", i%100))))
			}
			runtime.GC() // of the preparation
			var stop atomic.Bool
			var longest time.Duration
			joins := 0
			done := make(chan struct{})
			go func() {
				defer close(done)
				for s := sockets[0]; !stop.Load(); joins++ {
					start := time.Now()
					_ = s.Join("busy")
					longest = max(longest, time.Since(start))
					_ = s.Leave("busy")
				}
			}()
			b.ReportAllocs()
			for b.Loop() {
				if n := len(srv.Snapshot(1000).Sockets); n != 1000 {
					b.Fatal(n)
				}
			}
			stop.Store(true)
			<-done
			b.Logf("longest of %d Joins during %d snapshots: %v", joins, b.N, longest) // the report of CI knows no such unit
		})
	}
}

// BenchmarkPollingDrain emits count messages of 32 characters while a client does not poll, and
// then polls until the client has them all. It logs how many polls that takes.
func BenchmarkPollingDrain(b *testing.B) {
	for _, count := range []int{1, 50} {
		b.Run(fmt.Sprintf("messages=%d", count), func(b *testing.B) {
			f := start(b, Options{})
			f.namespace("/")
			p, s := f.connectPoller()
			text := strings.Repeat("m", 32)
			polls := 0
			b.ReportAllocs()
			for b.Loop() {
				for range count {
					if err := news.Emit(bg, s, text); err != nil {
						b.Fatal(err)
					}
				}
				for got := 0; got < count; polls++ {
					got += len(p.poll())
				}
			}
			b.Logf("%.1f polls for each round", float64(polls)/float64(b.N)) // the report of CI knows no such unit
		})
	}
}

// reportHeld reports held, the sum of the differences of heapInUse around each operation, as B/op. What
// earlier operations have left and the collector frees between two readings counts against it, so an
// operation that holds next to nothing can give less than zero, which no report takes. It is 0 then,
// which means that the operation holds no more than the process has freed meanwhile; the log has the
// difference.
func reportHeld(b *testing.B, held int64) {
	b.Helper()
	if held < 0 {
		b.Logf("B/op is 0 for a difference of %d bytes in %d operations", held, b.N)
	}
	b.ReportMetric(float64(max(held, 0))/float64(b.N), "B/op")
}

// BenchmarkIdleSocket connects a socket on a session of its own, whose client sends events.
// B/op is not what was allocated but what the session and the socket hold once the events were
// handled, without the Engine.IO session (reportHeld).
func BenchmarkIdleSocket(b *testing.B) {
	const batch = 10000 // bounds the memory of the benchmark
	for _, events := range []int{0, 64} {
		b.Run(fmt.Sprintf("events=%d", events), func(b *testing.B) {
			srv, n := quietServer(b, Options{})
			require.NoError(b, n.OnRaw(func(context.Context, *Socket, RawEvent) error { return nil }))
			packet := event(`["x"]`)
			b.ReportAllocs()
			var held int64
			for done := 0; done < b.N; done += batch {
				b.StopTimer()
				before := heapInUse()
				b.StartTimer()
				sockets := quietSockets(b, srv, min(batch, b.N-done))
				for _, s := range sockets {
					for range events {
						s.receive(packet)
					}
				}
				<-srv.userCode.returned()
				b.StopTimer()
				held += heapInUse() - before
				for _, s := range sockets {
					s.ses.end(reasonTransportClose)
				}
				b.StartTimer()
			}
			reportHeld(b, held)
		})
	}
}

// BenchmarkSocketEnd ends a connected socket, each on a session of its own, in the room of its ID
// and in rooms more that 99 other sockets share: the step that takes the socket out of the adapter
// and of the namespace, and the function of OnDisconnect on the goroutine of the socket. The
// connection and the joins are not measured.
func BenchmarkSocketEnd(b *testing.B) {
	const batch = 1000 // bounds the memory of the benchmark
	for _, rooms := range []int{0, 10, 100} {
		b.Run(fmt.Sprintf("rooms=%d", rooms), func(b *testing.B) {
			srv, n := quietServer(b, Options{})
			require.NoError(b, n.OnDisconnect(func(context.Context, *Socket, string) {}))
			b.ReportAllocs()
			for done := 0; done < b.N; done += batch {
				b.StopTimer()
				sockets := quietSockets(b, srv, min(batch, b.N-done))
				for i, s := range sockets {
					for r := range rooms {
						require.NoError(b, s.Join(Room(fmt.Sprintf("room %d/%d", r, i/100))))
					}
				}
				b.StartTimer()
				for _, s := range sockets {
					s.ses.end(reasonTransportClose)
				}
				<-srv.userCode.returned()
			}
		})
	}
}

// BenchmarkHandlerQueue fills the handler queue of a socket whose handler blocks. B/op is not
// what was allocated but what the full queue holds, to compare with the bytes that count
// towards Options.HandlerQueueBytes (8 MiB). See reportHeld.
func BenchmarkHandlerQueue(b *testing.B) {
	const events = 1024 // the default of Options.HandlerQueueEvents
	small := []string{`2["x",1]`}
	attached := []string{`564-["x"]`}
	for range 64 { // the default of Options.MaxAttachments
		attached = append(attached, "a")
	}
	for _, bc := range []struct {
		name    string
		message []string // the envelope and its attachments
	}{
		{"small", small},
		{"bytes", []string{`2["x","` + strings.Repeat("a", 8<<20/events-8) + `"]`}},
		{"attachments", attached},
	} {
		b.Run(bc.name, func(b *testing.B) {
			srv, n := quietServer(b, Options{})
			started, blocked := make(chan struct{}), make(chan struct{})
			require.NoError(b, n.OnRaw(func(ctx context.Context, _ *Socket, _ RawEvent) error {
				select {
				case started <- struct{}{}:
				case <-ctx.Done():
				}
				<-ctx.Done()
				blocked <- struct{}{}
				return nil
			}))
			var held int64
			counted := 0
			for range b.N {
				b.StopTimer()
				s := quietSockets(b, srv, 1)[0]
				assembler, err := parser.NewAssembler(srv.limits)
				require.NoError(b, err)
				send := func() {
					p, ok, err := assembler.Text([]byte(bc.message[0]))
					for _, a := range bc.message[1:] {
						p, ok, err = assembler.Binary([]byte(a))
					}
					require.NoError(b, err)
					require.True(b, ok)
					s.receive(p)
				}
				send()
				<-started
				before := heapInUse()
				b.StartTimer()
				for range events {
					send()
				}
				b.StopTimer()
				held += heapInUse() - before
				require.Len(b, s.queue, events)
				counted = s.queued
				s.ses.end(reasonTransportClose)
				<-blocked
				b.StartTimer()
			}
			reportHeld(b, held)
			b.Logf("%d bytes count", counted)
		})
	}
}

// blockEvent registers a typed handler of the event "x" that reports its start and then waits
// for the end of its socket with its payload at hand.
func blockEvent[T any](n *Namespace, started chan<- struct{}) error {
	return NewEvent[T]("x").Handle(n, func(ctx context.Context, _ *Socket, v T) error {
		started <- struct{}{}
		<-ctx.Done()
		runtime.KeepAlive(v)
		return nil
	})
}

// runningEvents are events of 1 MiB and handlers that take them.
var runningEvents = []struct {
	name     string
	data     string // of the packet
	register func(n *Namespace, started chan<- struct{}) error
}{
	{"none", `["x"` + strings.Repeat(",1", 1<<19-3) + `]`, blockEvent[struct{}]},
	{"string", `["x","` + strings.Repeat("a", 1<<20-16) + `"]`, blockEvent[string]},
	{"ints", `["x",[1` + strings.Repeat(",1", 1<<19-5) + `]]`, blockEvent[[]int]},
	{"objects", `["x",[{}` + strings.Repeat(",{}", (1<<20-16)/3) + `]]`, blockEvent[any]},
	{"OnRaw", `["x"` + strings.Repeat(",1", 1<<19-3) + `]`, func(n *Namespace, started chan<- struct{}) error {
		return n.OnRaw(func(ctx context.Context, _ *Socket, e RawEvent) error {
			started <- struct{}{}
			<-ctx.Done()
			runtime.KeepAlive(e)
			return nil
		})
	}},
}

// startEvent sends an event to s and returns how much more the process holds once its handler
// runs, without the message itself, which the transport would have.
func startEvent(t testing.TB, s *Socket, data string, started <-chan struct{}) int64 {
	t.Helper()
	assembler, err := parser.NewAssembler(s.nsp.srv.limits)
	require.NoError(t, err)
	message := []byte("2" + data)
	before := heapInUse()
	p, ok, err := assembler.Text(message)
	require.NoError(t, err)
	require.True(t, ok)
	s.receive(p)
	<-started
	held := heapInUse() - before
	runtime.KeepAlive(message)
	return held
}

// BenchmarkRunningEvent starts the handler of an event of 1 MiB. B/op is not what was
// allocated but what the server and the handler hold while it runs. A handler that does not take its
// data holds some hundred bytes at most, and can give 0 (reportHeld).
func BenchmarkRunningEvent(b *testing.B) {
	for _, bc := range runningEvents {
		b.Run(bc.name, func(b *testing.B) {
			srv, n := quietServer(b, Options{})
			started := make(chan struct{})
			require.NoError(b, bc.register(n, started))
			var held int64
			b.ReportAllocs()
			for range b.N {
				b.StopTimer()
				s := quietSockets(b, srv, 1)[0]
				b.StartTimer()
				held += startEvent(b, s, bc.data, started)
				b.StopTimer()
				s.ses.end(reasonTransportClose)
				<-srv.userCode.returned()
				b.StartTimer()
			}
			reportHeld(b, held)
		})
	}
}
