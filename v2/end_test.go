package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// inBubble runs test with a server and a client without a network in a synctest bubble. The
// server has the namespaces / and /b, whose sockets are returned in this order.
func inBubble(t *testing.T, name string, opts Options, test func(t *testing.T, srv *Server, w *Wire, sockets [2]*Socket)) {
	t.Run(name, func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, err := NewServer(opts)
			require.NoError(t, err)
			defer func() { require.NoError(t, srv.Close()) }()
			w := OpenWire(t, srv)
			var sockets [2]*Socket
			for i, nsp := range []string{"", "/b"} {
				n, err := srv.Namespace(bg, nsp)
				require.NoError(t, err)
				require.NoError(t, n.OnConnect(func(_ context.Context, s *Socket) error { sockets[i] = s; return nil }))
				w.Join(nsp)
			}
			synctest.Wait()
			test(t, srv, w, sockets)
		})
	})
}

// TestSocketClose covers Socket.Close of a connected socket. TestDisconnectInConnect has the
// calls during a CONNECT task, and TestHandlerContext the one in a handler.
func TestSocketClose(t *testing.T) {
	const messages = 100
	fill := func(t *testing.T, s *Socket) {
		t.Helper()
		payload := strings.Repeat("x", 20<<10) // 2 MB, more than one response holds
		for i := range messages {
			require.NoError(t, s.SendPacket(bg, event(fmt.Sprintf(`["%d","%s"]`, i, payload))))
		}
	}
	closed := func(t *testing.T, srv *Server, w *Wire) {
		t.Helper()
		synctest.Wait()
		require.Zero(t, srv.Count())
		status, _ := w.Request(http.MethodGet, "")
		require.Equal(t, http.StatusBadRequest, status)
	}

	inBubble(t, "slow poller", Options{}, func(t *testing.T, srv *Server, w *Wire, sockets [2]*Socket) {
		fill(t, sockets[0])
		began := time.Now()
		require.NoError(t, sockets[1].Close())
		require.Equal(t, began, time.Now(), "it waited")
		for _, s := range sockets {
			require.False(t, s.Connected())
			require.Nil(t, s.nsp.adapter.SocketRooms(s.ID()))
			require.Equal(t, reasonServerDisconnect, s.reason)
			require.ErrorIs(t, s.SendPacket(bg, event(`["late"]`)), ErrSocketClosed)
			require.NoError(t, s.Close(), "a second call")
		}
		var got []string
		polls := 0
		for len(got) < messages+2 {
			require.Equal(t, 1, srv.Count(), "the session closed before its queue was written")
			time.Sleep(w.PingTimeout / 10)
			polls++
			for _, m := range strings.Split(w.Poll(), "\x1e") {
				if m == "2" {
					w.Send("3")
				} else {
					got = append(got, m)
				}
			}
			synctest.Wait()
		}
		require.Greater(t, polls, 1)
		for i, m := range got[:messages] {
			require.True(t, strings.HasPrefix(m, fmt.Sprintf(`42["%d",`, i)), "message %d", i)
		}
		require.ElementsMatch(t, []string{"41", "41/b,"}, got[messages:])
		require.Equal(t, "forced close", sockets[0].ses.conn.CloseReason())
		closed(t, srv, w)
	})

	// The rest is discarded at the ping timeout, which is that of the OPEN packet.
	for _, timeout := range []time.Duration{0, 5 * time.Second} {
		opts := Options{Engine: engineio.Options{PingTimeout: timeout}}
		inBubble(t, fmt.Sprintf("ping timeout %v", timeout), opts, func(t *testing.T, srv *Server, w *Wire, sockets [2]*Socket) {
			fill(t, sockets[0])
			require.NoError(t, sockets[0].Close())
			require.Contains(t, w.Poll(), `42["0",`)
			time.Sleep(w.PingTimeout - time.Nanosecond)
			synctest.Wait()
			require.Equal(t, 1, srv.Count())
			require.True(t, sockets[0].ses.out.unsent())
			time.Sleep(time.Nanosecond)
			closed(t, srv, w)
			require.Equal(t, "forced close", sockets[0].ses.conn.CloseReason())
		})
	}

	// Nothing joins the drain: a new CONNECT, the running and the waiting one get no answer, no
	// packet cuts it short, and the task whose OnConnect returns nil is followed by OnDisconnect.
	t.Run("packets and tasks", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour})
		f.namespace("/")
		f.namespace("/new")
		running, waiting := f.namespace("/running"), f.namespace("/waiting")
		h := newHold(t)
		f.onConnect(running, h.run)
		f.use(waiting, func(context.Context, *Socket, json.RawMessage) error {
			t.Error("the waiting CONNECT started")
			return nil
		})
		left := f.onDisconnect(running)
		p, s := f.connectPoller()
		require.Equal(t, http.StatusOK, p.post("40/running,", "40/waiting,"))
		task := h.next()
		f.slots(s.ses, 1, 1)
		require.NoError(t, s.SendPacket(bg, event(`["last"]`)))
		require.NoError(t, task.SendPacket(bg, event(`["held"]`)))
		require.NoError(t, s.Close())
		f.slots(s.ses, 1, 0)
		f.endedFor(task, reasonServerDisconnect)
		require.ErrorIs(t, task.SendPacket(bg, event(`["late"]`)), ErrSocketClosed)
		for _, packet := range []string{
			"40", "40/new,", "40/running,", "40/missing,", "41", "41/new,", "41/missing,", `42["x"]`, "431[]", `44{"message":"x"}`, "4malformed",
		} {
			require.Equal(t, http.StatusOK, p.post(packet), packet)
		}
		h.let(nil)
		require.Equal(t, "/running "+reasonServerDisconnect, receive(t, left))
		f.settled(s.ses)
		require.Equal(t, []string{`42["last"]`, "41"}, p.poll())
		receive(t, s.ses.done)
		status, _ := p.get()
		require.Equal(t, http.StatusBadRequest, status)
		require.Empty(t, f.log.all())
	})

	// Whatever ends a socket after the drain has begun and before it reaches the socket: the
	// client of a connected one gets the DISCONNECT, a pending one no answer.
	t.Run("overtaken", func(t *testing.T) {
		f := start(t, Options{ConnectTimeout: time.Hour})
		f.namespace("/")
		h := newHold(t)
		f.onConnect(f.namespace("/b"), h.run)
		p, s := f.connectPoller()
		require.Equal(t, http.StatusOK, p.post("40/b,"))
		task := h.next()
		ses := s.ses
		ses.mu.Lock()
		ses.settle(reasonServerDisconnect)
		ses.state, ses.farewells = sessionDraining, true
		ses.out.seal()
		ses.mu.Unlock()
		require.ErrorIs(t, s.SendPacket(bg, event(`["late"]`)), ErrSocketClosed)
		h.let(errors.New("rejected"))
		f.slots(ses, 0, 0)
		require.NoError(t, s.Disconnect())
		require.False(t, task.Connected())
		require.False(t, ses.out.finish())
		require.Equal(t, []string{"41"}, p.poll())
		receive(t, ses.done)
	})

	// The adapter holds the end of one socket. A sender of the other one meets a full queue, which
	// it cannot overflow any more: the client gets what was queued and the DISCONNECTs.
	t.Run("full queue", func(t *testing.T) {
		held, release := make(chan struct{}, 2), make(chan struct{})
		a := &watchedAdapter{delAll: func() { held <- struct{}{}; <-release }}
		f := start(t, Options{Adapter: a.factory, OutboundQueueGroups: 1})
		letGo := sync.OnceFunc(func() { close(release) })
		t.Cleanup(letGo)
		f.namespace("/")
		f.namespace("/b")
		p, s := f.connectPoller()
		require.Equal(t, http.StatusOK, p.post("40/b,"))
		ackedID(t, "40/b,", p.poll()[0])
		f.queued(s.ses, 0)
		b := f.socket(s.ses, "/b")
		require.NoError(t, s.SendPacket(bg, event(`["last"]`)))
		done := make(chan error, 1)
		go func() { done <- s.Close() }()
		receive(t, held)
		other := b // whose lock nobody holds
		if s.mu.TryLock() {
			s.mu.Unlock()
			other = s
		}
		sent := make(chan error, 1)
		go func() { sent <- other.SendPacket(bg, event(`["late"]`)) }() // an overflow would wait for the adapter
		require.ErrorIs(t, receive(t, sent), ErrSocketClosed)
		letGo()
		require.NoError(t, receive(t, done))
		require.ElementsMatch(t, []string{`42["last"]`, "41", "41/b,"}, p.poll())
	})

	// A client closes the connection when it has read the DISCONNECT of its last namespace. The
	// drain is the first cause all the same. The websocket client ends without a close frame: the
	// server answers such a frame, and its writer is held here.
	t.Run("the peer closes", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f, g := startGated(t, Options{})
			left := f.onDisconnect(f.namespace("/"))
			var p *peer
			leave := func() { _ = p.conn.Close() }
			if ws, ok := tr.(*websocket.Transport); ok {
				ws.NetDial = func(network, addr string) (net.Conn, error) {
					conn, err := net.Dial(network, addr)
					leave = func() { _ = conn.Close() }
					return conn, err
				}
			}
			p = f.dial(tr)
			s := f.connect(p, "/")
			reopen := f.stallWriter(g, s)
			require.NoError(t, s.Close())
			go leave() // over polling its last request waits for an answer
			receive(t, s.ses.done)
			reopen()
			require.Equal(t, "forced close", s.ses.conn.CloseReason())
			require.Equal(t, "/ "+reasonServerDisconnect, receive(t, left))
			f.idle()
			left.none(t)
		})
	})

	// More sockets end at once than an open session may have with a running OnDisconnect. The
	// connection closes when the queue is written, whatever these calls do.
	t.Run("slow OnDisconnect", func(t *testing.T) {
		f := start(t, Options{})
		h := newHold(t)
		p := f.poller()
		want := []string{}
		var s *Socket
		for i := range maxOutlived + 2 {
			n := f.namespace(fmt.Sprintf("/%d", i))
			require.NoError(t, n.OnDisconnect(func(ctx context.Context, s *Socket, _ string) { _ = h.run(ctx, s) }))
			require.Equal(t, http.StatusOK, p.post("40"+n.name+","))
			ackedID(t, "40"+n.name+",", p.poll()[0])
			s = f.socket(f.session(p.sid), n.name)
			want = append(want, "41"+n.name+",")
		}
		f.queued(s.ses, 0)
		require.NoError(t, s.SendPacket(bg, event(`["last"]`)))
		require.NoError(t, s.Close())
		for range maxOutlived + 2 {
			h.next()
		}
		got := p.poll()
		require.Equal(t, "42"+s.nsp.name+`,["last"]`, got[0])
		require.ElementsMatch(t, want, got[1:])
		receive(t, s.ses.done)
		require.Empty(t, f.log.all())
	})

	// Close, Disconnect and senders meet: what was accepted precedes the DISCONNECT, of which
	// each socket sends one.
	t.Run("concurrent", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{OutboundQueueGroups: 1 << 20})
			f.namespace("/")
			f.namespace("/b")
			for range 20 {
				p := f.dial(tr)
				sockets := []*Socket{f.connect(p, "/"), f.connect(p, "/b")}
				var accepted [2]atomic.Int32
				var wg sync.WaitGroup
				for i, s := range sockets {
					wg.Go(func() {
						for s.SendPacket(bg, event(`["x"]`)) == nil {
							accepted[i].Add(1)
						}
					})
					wg.Go(func() { _ = s.Close() })
				}
				wg.Go(func() { _ = sockets[0].Disconnect() })
				wg.Wait()
				got := map[string]int32{}
				for m := p.next(); m != "closed"; m = p.next() {
					got[m]++
					require.False(t, m == `2["x"]` && got["1"] > 0 || m == `2/b,["x"]` && got["1/b,"] > 0, "an event after the DISCONNECT")
				}
				want := map[string]int32{"1": 1, "1/b,": 1}
				for i, m := range []string{`2["x"]`, `2/b,["x"]`} {
					if n := accepted[i].Load(); n > 0 {
						want[m] = n
					}
				}
				require.Equal(t, want, got)
			}
		})
	})

	t.Run("ended socket", func(t *testing.T) {
		for _, s := range []*Socket{nil, {}} {
			require.NoError(t, s.Close())
		}
		f := start(t, Options{})
		f.namespace("/")
		f.namespace("/b")
		p := f.dial(nil)
		s, b := f.connect(p, "/"), f.connect(p, "/b")
		require.NoError(t, s.Disconnect())
		require.NoError(t, s.Close())
		require.Equal(t, "1", p.next())
		p.alive()
		require.True(t, b.Connected(), "it closed the connection of another namespace")
	})
}

// TestShutdown covers the time that Shutdown takes. TestServerEnd has what it sends, and
// TestNamespaceReadiness the creations in progress.
func TestShutdown(t *testing.T) {
	// Adapter.Close blocks: Shutdown returns at its deadline, and Close, which has none, waits.
	// The adapter of the other namespace is closed meanwhile.
	inEnd := func(t *testing.T, test func(t *testing.T, srv *Server, release func())) {
		synctest.Test(t, func(t *testing.T) {
			blocked, boom := make(chan struct{}), errors.New("boom")
			srv, err := NewServer(Options{Adapter: func(_ context.Context, n *Namespace) (Adapter, error) {
				closing := func() error { <-blocked; return boom }
				if n.Name() == "/free" {
					closing = func() error { return errors.New("free") }
				}
				return &watchedAdapter{memoryAdapter: newMemoryAdapter(n.LocalSockets()), closing: closing}, nil
			}})
			require.NoError(t, err)
			for _, name := range []string{"/a", "/b", "/free"} {
				_, err = srv.Namespace(bg, name)
				require.NoError(t, err)
			}
			test(t, srv, sync.OnceFunc(func() { close(blocked) }))
		})
	}
	t.Run("Adapter.Close blocks", func(t *testing.T) {
		inEnd(t, func(t *testing.T, srv *Server, release func()) {
			for range 2 {
				ctx, cancel := context.WithTimeout(bg, time.Second)
				began := time.Now()
				err := srv.Shutdown(ctx)
				cancel()
				require.Equal(t, time.Second, time.Since(began))
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.ErrorContains(t, err, "free")
				require.NotContains(t, err.Error(), "boom")
			}
			closed := make(chan error, 1)
			go func() { closed <- srv.Close() }()
			time.Sleep(time.Hour)
			require.Empty(t, closed, "Close returned before the adapter was closed")
			release()
			err := <-closed
			for _, text := range []string{`"/a": close adapter: boom`, `"/b": close adapter: boom`, `"/free": close adapter: free`} {
				require.ErrorContains(t, err, text)
			}
			require.ErrorContains(t, srv.Shutdown(bg), "boom")
		})
	})

	// Adapter.Close ends its goroutine: nobody waits for it for ever, neither the server nor the
	// creation whose adapter came too late.
	t.Run("Adapter.Close exits", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, err := NewServer(Options{Adapter: func(ctx context.Context, n *Namespace) (Adapter, error) {
				if n.Name() == "/late" {
					<-ctx.Done()
				}
				return &watchedAdapter{memoryAdapter: newMemoryAdapter(n.LocalSockets()), closing: func() error {
					runtime.Goexit()
					return nil
				}}, nil
			}})
			require.NoError(t, err)
			_, err = srv.Namespace(bg, "/")
			require.NoError(t, err)
			late := make(chan error, 1)
			go func() { _, err := srv.Namespace(bg, "/late"); late <- err }()
			synctest.Wait()
			err = srv.Shutdown(bg)
			require.ErrorIs(t, err, errAdapterExited)
			require.ErrorContains(t, err, `"/"`)
			require.ErrorContains(t, err, `"/late"`)
			require.ErrorIs(t, <-late, ErrNamespaceClosed)
			require.ErrorIs(t, srv.Close(), errAdapterExited)
		})
	})

	// A session closes once its own queue is written, while a handler blocks and another
	// session still has a queue. Shutdown then waits for the OnDisconnect calls.
	t.Run("each session", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		h, left := newHold(t), newHold(t)
		f.raw(n, func(ctx context.Context, s *Socket, _ RawEvent) error { return h.run(ctx, s) })
		require.NoError(t, n.OnDisconnect(func(ctx context.Context, s *Socket, _ string) { _ = left.run(ctx, s) }))
		first, a := f.connectPoller()
		second, b := f.connectPoller()
		idle := f.dial(nil)
		f.connect(idle, "/")
		require.Equal(t, http.StatusOK, first.post(`42["blocks"]`))
		h.next()
		for _, s := range []*Socket{a, b} {
			require.NoError(t, s.SendPacket(bg, event(`["last"]`)))
		}
		done := make(chan error, 1)
		go func() { done <- f.srv.Shutdown(bg) }()
		require.Equal(t, "closed", idle.next(), "nothing is queued")
		require.Equal(t, []string{`42["last"]`}, first.poll())
		receive(t, a.ses.done)
		require.Equal(t, 1, f.srv.Count(), "the session that has a queue")
		require.Equal(t, []string{`42["last"]`}, second.poll())
		receive(t, b.ses.done)
		h.let(nil)
		for range 3 {
			left.next()
		}
		f.waited()
		require.Empty(t, done, "it returned while OnDisconnect runs")
		left.open()
		require.NoError(t, receive(t, done))
	})

	// The SessionClose hook of Engine.IO, or the handler of its record, takes its time or blocks:
	// the sockets of every session end at once, and Shutdown returns at its deadline.
	for _, code := range []string{"SessionClose hook", "log handler"} {
		inClose := func(name string, test func(t *testing.T, srv *Server, sockets []*Socket, running *atomic.Int32, closing *func())) {
			t.Run(code+" "+name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var running atomic.Int32
					closing := func() {}
					call := func() { running.Add(1); defer running.Add(-1); closing() }
					opts, log := Options{}, &records{}
					opts.Logger = slog.New(log)
					if code == "log handler" {
						log.watch("engineio: session close", call)
					} else {
						opts.Engine.Hooks = &engineio.Hooks{SessionClose: func(context.Context, engineio.SessionInfo, engineio.CloseReason, error, time.Duration) { call() }}
					}
					srv, err := NewServer(opts)
					require.NoError(t, err)
					n, err := srv.Namespace(bg, "/")
					require.NoError(t, err)
					var sockets []*Socket
					require.NoError(t, n.OnConnect(func(_ context.Context, s *Socket) error { sockets = append(sockets, s); return nil }))
					for range 100 {
						OpenWire(t, srv).Join("")
					}
					synctest.Wait()
					test(t, srv, sockets, &running, &closing)
					require.NoError(t, srv.Close())
					synctest.Wait()
					require.Zero(t, running.Load())
					require.Zero(t, srv.Count())
				})
			})
		}
		ended := func(t *testing.T, sockets []*Socket) {
			t.Helper()
			require.Len(t, sockets, 100)
			for _, s := range sockets {
				require.False(t, s.Connected())
			}
		}
		inClose("is slow", func(t *testing.T, srv *Server, sockets []*Socket, _ *atomic.Int32, closing *func()) {
			*closing = func() { time.Sleep(20 * time.Millisecond) }
			ctx, cancel := context.WithTimeout(bg, 200*time.Millisecond)
			defer cancel()
			began := time.Now()
			require.NoError(t, srv.Shutdown(ctx))
			require.Equal(t, 20*time.Millisecond, time.Since(began), "one session after another")
			ended(t, sockets)
			require.Zero(t, srv.Count())
		})
		for _, timeout := range []time.Duration{200 * time.Millisecond, 0} {
			inClose(fmt.Sprintf("blocks, %v", timeout), func(t *testing.T, srv *Server, sockets []*Socket, running *atomic.Int32, closing *func()) {
				blocked := make(chan struct{})
				*closing = func() { <-blocked }
				for i := range 50 { // these close at the deadline
					require.NoError(t, sockets[i].SendPacket(bg, event(`["never read"]`)))
				}
				ctx, cancel := context.WithTimeout(bg, timeout)
				defer cancel()
				began := time.Now()
				require.ErrorIs(t, srv.Shutdown(ctx), context.DeadlineExceeded)
				require.Equal(t, timeout, time.Since(began))
				ended(t, sockets)
				synctest.Wait()
				require.EqualValues(t, 100, running.Load(), "sessions whose close is reported")
				close(blocked)
			})
		}
		inClose("blocks with nothing queued", func(t *testing.T, srv *Server, sockets []*Socket, _ *atomic.Int32, closing *func()) {
			blocked := make(chan struct{})
			*closing = func() { <-blocked }
			ctx, cancel := context.WithTimeout(bg, time.Second)
			defer cancel()
			require.ErrorIs(t, srv.Shutdown(ctx), context.DeadlineExceeded, "it waits for the hook as for a handler")
			ended(t, sockets)
			close(blocked)
		})
		inClose("blocks Close", func(t *testing.T, srv *Server, sockets []*Socket, running *atomic.Int32, closing *func()) {
			blocked := make(chan struct{})
			*closing = func() { <-blocked }
			done := make(chan error, 1)
			go func() { done <- srv.Close() }()
			synctest.Wait()
			ended(t, sockets)
			require.EqualValues(t, 100, running.Load())
			require.Empty(t, done, "it has no time bound")
			close(blocked)
			require.NoError(t, <-done)
			require.Zero(t, srv.Count())
		})
	}

	// Two sessions that Engine.IO has accepted late: accept has the first one, whose hook blocks,
	// and Shutdown finds the other one not accepted.
	t.Run("SessionClose hook of a late session blocks", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var running atomic.Int32
			blocked := make(chan struct{})
			srv, err := NewServer(Options{Engine: engineio.Options{Hooks: &engineio.Hooks{
				SessionClose: func(context.Context, engineio.SessionInfo, engineio.CloseReason, error, time.Duration) {
					running.Add(1)
					<-blocked
				},
			}}})
			require.NoError(t, err)
			srv.mu.Lock()
			srv.closing = true
			close(srv.idle)
			srv.mu.Unlock()
			for range 2 { // past the 503 of Server.ServeHTTP
				rec := httptest.NewRecorder()
				srv.engine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=4&transport=polling", nil))
				require.Equal(t, http.StatusOK, rec.Code)
				synctest.Wait()
			}
			require.EqualValues(t, 1, running.Load())
			ctx, cancel := context.WithTimeout(bg, time.Second)
			defer cancel()
			began := time.Now()
			require.ErrorIs(t, srv.Shutdown(ctx), context.DeadlineExceeded)
			require.Equal(t, time.Second, time.Since(began))
			require.EqualValues(t, 2, running.Load())
			close(blocked)
			require.NoError(t, srv.Close())
		})
	})

	// The drain of Socket.Close goes on, and its client still gets the DISCONNECT.
	inBubble(t, "after Socket.Close", Options{}, func(t *testing.T, srv *Server, w *Wire, sockets [2]*Socket) {
		require.NoError(t, sockets[0].Close())
		done := make(chan error, 1)
		go func() { done <- srv.Shutdown(bg) }()
		synctest.Wait()
		require.Empty(t, done)
		require.ElementsMatch(t, []string{"41", "41/b,"}, strings.Split(w.Poll(), "\x1e"))
		require.NoError(t, <-done)
		require.Equal(t, reasonServerDisconnect, sockets[1].reason)
	})
}

// TestServerClose: when Close returns, every socket has ended, also one that another goroutine
// is ending, and the adapters were closed after that. Close waits for no callback.
func TestServerClose(t *testing.T) {
	t.Run("concurrent ends", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			for range 20 {
				var in, late atomic.Int32 // sockets in the adapter, calls after Close
				var closed atomic.Bool
				f := start(t, Options{Adapter: func(_ context.Context, n *Namespace) (Adapter, error) {
					return &watchedAdapter{
						memoryAdapter: newMemoryAdapter(n.LocalSockets()),
						delAll: func() {
							in.Add(-1)
							if closed.Load() {
								late.Add(1)
							}
						},
						closing: func() error { closed.Store(true); return nil },
					}, nil
				}})
				f.namespace("/")
				var sockets []*Socket
				var peers []*peer
				for range 4 {
					p := f.dial(tr)
					in.Add(1)
					peers, sockets = append(peers, p), append(sockets, f.connect(p, "/"))
				}
				var wg sync.WaitGroup
				for _, end := range []func(){
					func() { _ = sockets[0].Disconnect() }, func() { _ = sockets[1].Close() }, func() { _ = peers[2].conn.Close() },
				} {
					wg.Go(end)
				}
				require.NoError(t, f.srv.Close())
				for _, s := range sockets {
					require.Error(t, s.Context().Err())
				}
				require.True(t, closed.Load())
				require.Zero(t, in.Load())
				wg.Wait()
				require.Zero(t, late.Load(), "DelAll after Adapter.Close")
			}
		})
	})

	t.Run("discards the drain of Socket.Close", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		p, s := f.connectPoller()
		require.NoError(t, s.Close())
		require.NoError(t, f.srv.Close())
		receive(t, s.ses.done)
		require.Zero(t, f.srv.Count())
		status, _ := p.get()
		require.Equal(t, http.StatusBadRequest, status)
		require.Equal(t, reasonServerDisconnect, s.reason, "the first cause")
	})

	t.Run("waits for no callback", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		h := newHold(t)
		require.NoError(t, n.OnDisconnect(func(ctx context.Context, s *Socket, _ string) { _ = h.run(ctx, s) }))
		f.connect(f.dial(nil), "/")
		require.NoError(t, f.srv.Close())
		h.next()
	})
}

func TestServerCount(t *testing.T) {
	for _, srv := range []*Server{nil, {}} {
		require.Zero(t, srv.Count())
	}
	f := start(t, Options{})
	require.Zero(t, f.srv.Count())
	f.namespace("/")
	f.namespace("/b")
	count := func(n int) {
		t.Helper()
		require.Eventually(t, func() bool { return f.srv.Count() == n }, waitFor, time.Millisecond)
	}
	ws, poll := f.dial(nil), f.dial(&polling.Transport{})
	require.Equal(t, 2, f.srv.Count(), "sessions without a namespace")
	s, b := f.connect(ws, "/"), f.connect(ws, "/b")
	f.connect(poll, "/")
	require.Equal(t, 2, f.srv.Count(), "namespace sockets do not count")
	require.NoError(t, b.Disconnect())
	require.Equal(t, 2, f.srv.Count())
	require.NoError(t, s.Close())
	count(1)
	require.NoError(t, poll.conn.Close())
	count(0)
}
