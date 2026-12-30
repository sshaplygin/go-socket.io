package socketio

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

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

// quietServer has the namespace "/" and logs nothing.
func quietServer(t testing.TB, opts Options) (*Server, *Namespace) {
	t.Helper()
	opts.Logger = slog.New(slog.DiscardHandler)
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

// BenchmarkIdleSocket connects a socket on a session of its own, whose client sends events.
// B/op is not what was allocated but what the session and the socket hold once the events were
// handled, without the Engine.IO session.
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
			b.ReportMetric(float64(held)/float64(b.N), "B/op")
		})
	}
}

// BenchmarkHandlerQueue fills the handler queue of a socket whose handler blocks. B/op is not
// what was allocated but what the full queue holds, to compare with the bytes that count
// towards Options.HandlerQueueBytes (8 MiB).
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
			b.ReportMetric(float64(held)/float64(b.N), "B/op")
			b.Logf("%d bytes count", counted)
		})
	}
}
