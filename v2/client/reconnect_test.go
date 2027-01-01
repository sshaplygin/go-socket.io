package client

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// at is a constant delay before each dial of a reconnection.
func at(delay time.Duration) Option {
	return func(o *options) {
		o.reconnectionDelay, o.reconnectionDelayMax, o.randomizationFactor = delay, delay, -1
	}
}

// observe registers the reconnect callbacks, which do nothing but report.
func (f *fixture) observe() calls {
	c := make(calls, 4096)
	f.cl.OnReconnectAttempt(func(n int) { c <- fmt.Sprint("attempt ", n) })
	f.cl.OnReconnect(func(n int) { c <- fmt.Sprint("open ", n) })
	f.cl.OnReconnectError(func(err error) { c <- "error: " + err.Error() })
	f.cl.OnReconnectFailed(func() { c <- "failed" })
	return c
}

// drop loses the session of p and returns once the client knows it.
func (f *fixture) drop(p *peer) {
	f.t.Helper()
	ctx := f.ctx()
	require.NoError(f.t, p.conn.Close())
	receive(f.t, ctx.Done())
}

// redialed returns the next session, whose CONNECT is read.
func (f *fixture) redialed() *peer {
	f.t.Helper()
	p := receive(f.t, f.peers)
	require.Equal(f.t, "0", p.next())
	return p
}

// reconnected acknowledges the CONNECT of the next session.
func (f *fixture) reconnected(id string) *peer {
	f.t.Helper()
	p := f.redialed()
	p.ends(`0{"sid":"` + id + `"}`)
	f.isConnected(id)
	return p
}

func (f *fixture) isConnected(id string) {
	f.t.Helper()
	require.Eventually(f.t, func() bool { return f.cl.ID() == socketio.SocketID(id) }, waitFor, time.Millisecond)
}

// looping reports whether a reconnection runs.
func (f *fixture) looping() bool {
	f.cl.mu.Lock()
	defer f.cl.mu.Unlock()
	return f.cl.link != nil && f.cl.base.state == expected
}

// ask starts a request and returns the channel of its result.
func (f *fixture) ask(ctx context.Context, data string) chan string {
	result := make(chan string, 1)
	go func() {
		args, err := f.cl.RequestAck(ctx, event(data))
		if err != nil {
			result <- err.Error()
			return
		}
		result <- string(args.Values[0])
	}()
	return result
}

// diverted is a transport whose dials run a function of the test first, when there is one.
type diverted struct {
	transport.Transport
	first atomic.Pointer[func() (transport.Conn, error)]
}

// by sets that function. A dial for which it returns nothing goes on.
func (d *diverted) by(f func() (transport.Conn, error)) { d.first.Store(&f) }
func (d *diverted) down()                               { d.by(func() (transport.Conn, error) { return nil, errPrivate }) }
func (d *diverted) up()                                 { d.first.Store(nil) }

func (d *diverted) Dial(u *url.URL, header http.Header) (transport.Conn, error) {
	if f := d.first.Load(); f != nil {
		if conn, err := (*f)(); conn != nil || err != nil {
			return conn, err
		}
	}
	return d.Transport.Dial(u, header)
}

func TestReconnectDelay(t *testing.T) {
	const base, limit = 100 * time.Millisecond, 5 * time.Second
	with := func(factor float64) *options {
		o, err := resolve([]Option{WithReconnectionDelay(base), WithReconnectionDelayMax(limit), WithRandomizationFactor(factor)})
		require.NoError(t, err)
		return o
	}
	samples := []float64{0, 0.05, 0.15, 0.5, 0.75, 0.8999, 0.95, math.Nextafter(1, 0)}
	for _, factor := range []float64{-1, 1.5, math.NaN()} {
		for n := 1; n <= 10; n++ {
			for _, sample := range samples {
				require.Equal(t, min(limit, base<<(n-1)), with(factor).reconnectDelay(n, sample))
			}
		}
	}
	for _, factor := range []float64{0, 0.1, 0.5, 1} {
		o := with(factor)
		if factor == 0 {
			factor = 0.5
		}
		below, above := false, false
		for n := 1; n <= 10; n++ {
			growth := base << (n - 1)
			for _, sample := range samples {
				delay := o.reconnectDelay(n, sample)
				require.GreaterOrEqual(t, delay, min(limit, time.Duration(float64(growth)*(1-factor))))
				require.LessOrEqual(t, delay, min(limit, time.Duration(float64(growth)*(1+factor))))
				below, above = below || delay < min(limit, growth), above || delay > growth
			}
		}
		require.True(t, below && above, "both signs")
	}
	// The values of the v1 client.
	require.Equal(t, 90*time.Millisecond, with(0.5).reconnectDelay(1, 0.2))
	require.Equal(t, 230*time.Millisecond, with(0.5).reconnectDelay(2, 0.3))
	for _, factor := range []float64{-1, 1.5, 0, 0.1, 0.5, 1} {
		for _, n := range []int{64, 1000, 1010, math.MaxInt} {
			for _, sample := range samples {
				require.Equal(t, limit, with(factor).reconnectDelay(n, sample))
			}
		}
	}

	o, err := resolve([]Option{WithReconnectionDelay(0), WithReconnectionDelayMax(-1)})
	require.NoError(t, err)
	require.Equal(t, []any{time.Second, 5 * time.Second, 0.5}, []any{o.reconnectionDelay, o.reconnectionDelayMax, o.randomizationFactor})
	o, err = resolve([]Option{WithReconnectionDelay(math.MaxInt64), WithReconnectionDelayMax(math.MaxInt64), WithRandomizationFactor(-1)})
	require.NoError(t, err)
	require.EqualValues(t, math.MaxInt64, o.reconnectDelay(1, 0))

	t.Run("in the loop", func(t *testing.T) {
		tr := &diverted{Transport: websocket.Default}
		f := start(t, tr, engineio.Options{}, WithReconnectionDelay(20*time.Millisecond), WithRandomizationFactor(-1), WithReconnectionAttempts(3))
		dials := make(chan time.Time, 3)
		f.cl.OnReconnectAttempt(func(int) { dials <- time.Now() })
		p := f.connect("a")
		tr.down()
		last := time.Now()
		f.drop(p)
		for _, delay := range []time.Duration{20, 40, 80} {
			next := receive(t, dials)
			require.GreaterOrEqual(t, next.Sub(last), delay*time.Millisecond*3/4, "a clock can advance in steps")
			last = next
		}
	})

	// Each delay has a sample of its own, so that clients do not return together.
	t.Run("samples", func(t *testing.T) {
		tr := &diverted{Transport: websocket.Default}
		f := start(t, tr, engineio.Options{}, WithReconnectionDelay(time.Millisecond), WithReconnectionAttempts(3))
		require.NotEqual(t, f.cl.options.sample(), f.cl.options.sample())
		samples := make(chan struct{}, 8)
		f.cl.options.sample = func() float64 { samples <- struct{}{}; return 0 }
		steps := f.observe()
		p := f.connect("a")
		tr.down()
		f.drop(p)
		steps.expect(t, "attempt 1", "error: private", "attempt 2", "error: private", "attempt 3", "error: private", "failed")
		require.Len(t, samples, 3)
	})
}

// A server that shuts down, and another one at its address.
func TestReconnectRestart(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		noLeak(t)
		var current atomic.Pointer[socketio.Server]
		var handshakes atomic.Int64
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("sid") == "" {
				handshakes.Add(1)
			}
			current.Load().ServeHTTP(w, r)
		}))
		sockets, notes := make(chan *socketio.Socket, 2), make(chan int, 2)
		note := socketio.NewEvent[int]("note")
		run := func() *socketio.Server {
			srv, err := socketio.NewServer(socketio.Options{Logger: slog.New(slog.DiscardHandler)})
			require.NoError(t, err)
			n, err := srv.Namespace(bg, "/")
			require.NoError(t, err)
			require.NoError(t, n.OnConnect(func(_ context.Context, s *socketio.Socket) error { sockets <- s; return nil }))
			require.NoError(t, note.Handle(n, func(_ context.Context, _ *socketio.Socket, v int) error { notes <- v; return nil }))
			current.Store(srv)
			return srv
		}
		old := run()
		t.Cleanup(func() {
			require.NoError(t, current.Load().Close())
			ts.CloseClientConnections()
			ts.Close()
		})
		cl := dialer(t, ts.URL, tr, at(time.Millisecond), WithAuth(json.RawMessage(`{"token":"t"}`)))
		f := &fixture{t: t, cl: cl}
		calls, steps := f.watch(), f.observe()
		restarted := make(chan struct{})
		cl.OnReconnectAttempt(func(n int) {
			<-restarted
			steps <- fmt.Sprint("attempt ", n)
		})
		require.NoError(t, cl.Connect(bg))
		first := receive(t, sockets)
		calls.expect(t, "connect")

		require.NoError(t, old.Shutdown(bg))
		require.Contains(t, []string{"disconnect: transport close", "disconnect: transport error"}, receive(t, calls))
		require.False(t, cl.Connected())
		require.NoError(t, note.Emit(bg, cl, 7), "while the server is away")
		run()
		close(restarted)
		steps.expect(t, "attempt 1", "open 1")
		calls.expect(t, "connect")
		second := receive(t, sockets)
		require.NotEqual(t, first.ID(), second.ID())
		require.Equal(t, second.ID(), cl.ID())
		require.JSONEq(t, `{"token":"t"}`, string(second.Handshake().Auth))
		require.Equal(t, 7, receive(t, notes))
		require.EqualValues(t, 2, handshakes.Load())
		require.Empty(t, steps)
	})
}

func TestReconnectConnect(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, tr, engineio.Options{}, at(20*time.Millisecond))
		steps := f.observe()
		joined := make(chan struct{})
		f.cl.OnReconnectAttempt(func(int) { <-joined })
		f.drop(f.connect("a"))
		result := make(chan error, 1)
		f.timeout(time.Millisecond) // which does not bound the wait
		go func() { result <- f.cl.Connect(bg) }()
		f.waiting(1)
		f.timeout(defaultTimeout) // which bounds the dial
		time.Sleep(20 * time.Millisecond)
		close(joined)
		p := f.redialed()
		require.Empty(t, result, "not before the ack")

		// A call whose ctx ends leaves the reconnection alone, also after the CONNECT.
		p.send(`0{"sid":"b"}`)
		require.NoError(t, receive(t, result))
		require.Equal(t, socketio.SocketID("b"), f.cl.ID())
		steps.expect(t, "open 1")
		f.drop(p)
		p = f.redialed()
		ctx, cancel := context.WithCancel(bg)
		go func() { result <- f.cl.Connect(ctx) }()
		f.waiting(1)
		cancel()
		require.ErrorIs(t, receive(t, result), context.Canceled)
		p.send(`0{"sid":"c"}`)
		f.isConnected("c")
		f.synced(p)
		require.Empty(t, f.peers, "no handshake of its own")
	})

	// The dials of a reconnection have the headers of the first one, and no bound either.
	t.Run("WithHeader, negative WithTimeout", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, tr, engineio.Options{}, at(time.Millisecond), WithTimeout(-1), WithHeader(http.Header{"X-Key": {"k"}}))
			steps := f.observe()
			p := f.connect("a")
			require.Equal(t, "k", p.conn.RemoteHeader().Get("X-Key"))
			f.drop(p)
			p = f.reconnected("b")
			require.Equal(t, "k", p.conn.RemoteHeader().Get("X-Key"))
			f.synced(p)
			steps.expect(t, "attempt 1", "open 1")
		})
	})

	t.Run("in a backoff", func(t *testing.T) {
		f := start(t, nil, engineio.Options{}, at(time.Hour))
		f.drop(f.connect("a"))
		ctx, cancel := context.WithCancel(bg)
		results := make(chan error, 2)
		go func() { results <- f.cl.Connect(ctx) }()
		f.waiting(1)
		cancel()
		require.ErrorIs(t, receive(t, results), context.Canceled)
		require.ErrorIs(t, f.cl.Connect(ctx), context.Canceled)
		require.True(t, f.looping())

		ctx, cancel = context.WithCancel(bg)
		go func() { results <- f.cl.Connect(ctx) }()
		f.waiting(1)
		go func() { results <- f.cl.Connect(bg) }()
		f.waiting(2)
		cancel()
		require.ErrorIs(t, receive(t, results), context.Canceled)
		f.waiting(1)
		require.True(t, f.looping())
		require.Empty(t, f.peers, "the delay is not shorter")
		require.NoError(t, f.cl.Close())
		require.ErrorIs(t, receive(t, results), socketio.ErrSocketClosed)
		f.ended()
	})
}

func TestReconnectBudget(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, tr, engineio.Options{}, at(time.Millisecond), WithWriteBufferSize(2))
		calls := f.watch()
		next := make(chan struct{})
		f.cl.OnReconnectAttempt(func(int) { <-next })
		full := func() {
			t.Helper()
			require.ErrorIs(t, f.cl.SendPacket(bg, event(`["three"]`)), socketio.ErrWriteBufferFull)
			_, err := f.cl.RequestAck(bg, event(`["three"]`))
			require.ErrorIs(t, err, socketio.ErrWriteBufferFull)
		}
		p := f.connect("a")
		calls.expect(t, "connect") // a connection that ends before that can go without
		f.drop(p)
		require.NoError(t, f.cl.SendPacket(bg, event(`["one"]`)))
		require.NoError(t, f.cl.SendPacket(bg, event(`["two"]`)))
		full()
		next <- struct{}{}
		p = f.redialed()
		full()
		f.drop(p) // before the ack
		full()
		next <- struct{}{}
		p = f.reconnected("b")
		require.Equal(t, `2["one"]`, p.next())
		require.Equal(t, `2["two"]`, p.next())
		for range 5 { // the budget is free again
			f.synced(p)
		}
		require.Empty(t, f.log.all())
		require.Contains(t, receive(t, calls), "disconnect: transport")
		calls.expect(t, "connect")
	})

	// On a connected client an emit over the budget costs the session and what is queued.
	t.Run("connected", func(t *testing.T) {
		g := &gated{Transport: websocket.Default}
		g.shut()()
		f := start(t, g, engineio.Options{}, at(time.Millisecond), WithWriteBufferSize(1))
		calls := f.watch()
		next := make(chan struct{})
		f.cl.OnReconnectAttempt(func(int) { <-next })
		p := f.connect("a")
		calls.expect(t, "connect") // a connection that ends before that can go without
		f.queued(0)
		reopen := g.shut()
		require.NoError(t, f.cl.SendPacket(bg, event(`["lost"]`)))
		f.taken(0) // the writer has it, and it takes no place
		require.NoError(t, f.cl.SendPacket(bg, event(`["lost"]`)))
		require.ErrorIs(t, f.cl.SendPacket(bg, event(`["lost"]`)), socketio.ErrWriteBufferFull)
		require.NoError(t, f.cl.SendPacket(bg, event(`["held"]`)), "before the CONNECT of the next session needs the budget")
		close(next)
		require.Equal(t, "closed", p.next())
		reopen()
		p = f.reconnected("b")
		require.Equal(t, `2["held"]`, p.next())
		calls.expect(t, "disconnect: write buffer full", "connect")
		f.logged("WARN socketio: unhandled error nsp=/ err=socketio: write buffer full")
	})
}

func TestReconnectRejected(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, tr, engineio.Options{}, at(time.Millisecond))
		calls, steps := f.watch(), f.observe()
		lose := func() *peer {
			t.Helper()
			f.drop(f.connect("a"))
			require.Equal(t, "connect", receive(t, calls))
			require.Contains(t, receive(t, calls), "disconnect: transport")
			steps.expect(t, "attempt 1", "open 1")
			return f.redialed()
		}
		p := lose()
		request := f.ask(bg, `["held"]`)
		f.held(1)
		p.ends(`4{"message":"no"}`)
		calls.expect(t, "error: no")
		require.Equal(t, socketio.ErrSocketClosed.Error(), receive(t, request))
		f.ended()
		require.Equal(t, "closed", p.next())
		f.rested(calls)

		f.cl.OnError(nil)
		p = lose()
		p.ends(`4{"message":"nobody hears it"}`)
		require.Equal(t, "closed", p.next())
		f.rested(calls)

		p = lose()
		result := make(chan error, 1)
		go func() { result <- f.cl.Connect(bg) }()
		f.waiting(1)
		p.ends(`4{"message":"no"}`)
		require.Equal(t, &socketio.ConnectError{Message: "no"}, receive(t, result))
		f.ended()
		f.rested(calls) // the ack of the next attempt would discard the rejection before its record

		p = lose()
		p.ends("1") // DISCONNECT in place of the ack
		require.Equal(t, "closed", p.next())
		f.ended()
		f.rested(calls)

		p = lose()
		go func() { result <- f.cl.Connect(bg) }()
		f.waiting(1)
		p.ends("1")
		require.ErrorIs(t, receive(t, result), socketio.ErrSocketClosed)
		f.ended()
		f.rested(calls)
		require.Empty(t, steps, "no further dial and no OnReconnectFailed")
		f.logged(
			"DEBUG socketio: unhandled error nsp=/ err=no",
			"WARN socketio: unhandled error nsp=/ err=nobody hears it",
			"DEBUG socketio: unhandled error nsp=/ err=no",
			"WARN socketio: unhandled error nsp=/ err="+errDisconnected.Error(),
			"WARN socketio: unhandled error nsp=/ err="+errDisconnected.Error(),
		)
	})
}

func TestReconnectFailed(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		d := &diverted{Transport: tr}
		f := start(t, d, engineio.Options{}, at(time.Millisecond), WithReconnectionAttempts(3))
		steps := f.observe()
		wait := make(chan struct{})
		for range 2 { // the second reconnection counts from 1 too
			f.cl.OnReconnectAttempt(func(n int) {
				if n == 1 {
					<-wait
				}
				steps <- fmt.Sprint("attempt ", n)
			})
			p := f.connect("a")
			d.down()
			f.drop(p)
			require.NoError(t, f.cl.SendPacket(bg, event(`["held"]`)))
			request := f.ask(bg, `["held"]`)
			f.held(2)
			result := make(chan error, 1)
			go func() { result <- f.cl.Connect(bg) }()
			f.waiting(1)
			wait <- struct{}{}
			for n := 1; n <= 3; n++ {
				steps.expect(t, fmt.Sprint("attempt ", n), "error: private")
			}
			steps.expect(t, "failed")
			require.ErrorIs(t, receive(t, result), errReconnectFailed)
			require.ErrorIs(t, errReconnectFailed, socketio.ErrSocketClosed)
			require.Equal(t, socketio.ErrSocketClosed.Error(), receive(t, request))
			f.ended()
			d.up()
		}
		p := f.connect("b")
		f.synced(p) // nothing that was held
		require.Empty(t, steps, "OnReconnectFailed runs once")
		require.Empty(t, f.log.all(), "the errors of the dials have no record of this layer")
	})

	t.Run("a dial that succeeds", func(t *testing.T) {
		d := &diverted{Transport: websocket.Default}
		f := start(t, d, engineio.Options{}, at(time.Millisecond), WithReconnectionAttempts(2))
		steps := f.observe()
		p := f.connect("a")
		for range 2 {
			d.down()
			f.cl.OnReconnectError(func(error) { d.up() })
			f.drop(p)
			steps.expect(t, "attempt 1", "attempt 2", "open 2")
			p = f.reconnected("b")
		}
	})

	t.Run("WithTimeout", func(t *testing.T) {
		d := &diverted{Transport: websocket.Default}
		f := start(t, d, engineio.Options{}, at(time.Millisecond), WithReconnectionAttempts(1))
		steps := f.observe()
		p := f.connect("a")
		f.cl.options.timeout = time.Millisecond // long enough for no real dial
		d.by(func() (transport.Conn, error) { return silent{}.Dial(nil, nil) })
		f.drop(p)
		steps.expect(t, "attempt 1", "error: "+ErrConnectTimeout.Error(), "failed")
	})
}

func TestClientEnded(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		for name, opts := range map[string][]Option{
			"DISCONNECT":                {at(time.Millisecond)},
			"WithReconnection(false)":   {at(time.Millisecond), WithReconnection(false)},
			"rejection":                 {at(time.Millisecond)},
			"error of OnConnect":        {at(time.Millisecond)},
			"loss before the first ack": {at(time.Millisecond)},
		} {
			t.Run(name, func(t *testing.T) {
				f := start(t, tr, engineio.Options{}, opts...)
				steps := f.observe()
				switch name {
				case "DISCONNECT":
					p := f.connect("a")
					ctx := f.ctx()
					p.ends("1")
					receive(t, ctx.Done())
				case "WithReconnection(false)":
					f.drop(f.connect("a"))
				case "rejection":
					p, result := f.dialed()
					p.ends(`4{"message":"no"}`)
					require.Error(t, receive(t, result))
				case "error of OnConnect":
					f.cl.OnConnect(func(context.Context, *Client) error { return errPrivate })
					p := f.join("a")
					require.Equal(t, "1", p.next())
				default:
					p, result := f.dialed()
					require.NoError(t, p.conn.Close())
					require.ErrorIs(t, receive(t, result), socketio.ErrSocketClosed)
				}
				f.ended()
				require.Empty(t, steps)
			})
		}
	})
}

func TestReconnectClose(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		d := &diverted{Transport: tr}
		f := start(t, d, engineio.Options{}, at(time.Millisecond))
		calls, steps := f.watch(), f.observe()
		lose := func() {
			t.Helper()
			f.drop(f.connect("a"))
			calls.expect(t, "connect")
			require.Contains(t, receive(t, calls), "disconnect: transport")
		}
		dialing := make(chan struct{})
		lose()
		steps.expect(t, "attempt 1", "open 1")
		p := f.redialed()
		require.NoError(t, f.cl.Close(), "before the ack")
		require.Equal(t, "closed", p.next(), "no DISCONNECT")
		f.ended()

		release := make(chan struct{})
		p = f.connect("b")
		calls.expect(t, "connect")
		d.by(func() (transport.Conn, error) { close(dialing); <-release; return nil, nil })
		f.drop(p)
		require.Contains(t, receive(t, calls), "disconnect: transport")
		receive(t, dialing)
		require.NoError(t, f.cl.Close(), "in the dial")
		f.ended()
		d.up()
		p = f.connect("c") // while that dial goes on
		close(release)     // it opens a session, or not, that nobody takes
		f.synced(p)
		require.Equal(t, socketio.SocketID("c"), f.cl.ID())
		calls.expect(t, "connect")
		f.rested(calls)
		steps.expect(t, "attempt 1")
		require.Empty(t, steps)
		require.Empty(t, f.log.all())
	})

	// No cleanup of the test ends the loop, only Close.
	t.Run("in the backoff", func(t *testing.T) {
		f := start(t, nil, engineio.Options{}, at(time.Hour))
		calls, steps := f.watch(), f.observe()
		require.NoError(t, f.cl.Close(), "a new client")
		f.drop(f.connect("a"))
		require.True(t, f.looping())
		require.NoError(t, f.cl.Close())
		f.ended()
		require.NoError(t, f.cl.Close(), "an ended client")
		calls.expect(t, "connect", "disconnect: "+transportClose)
		f.synced(f.connect("b"))
		require.Empty(t, steps)
	})

	// The events of a lost connection that wait are discarded too.
	t.Run("events", func(t *testing.T) {
		f := start(t, nil, engineio.Options{}, at(time.Hour))
		calls := f.watch()
		leave := f.blocks("block")
		p := f.connect("a")
		p.send(`2["block"]`)
		p.send(`2["e"]`)
		f.synced(p)
		f.drop(p)
		require.NoError(t, f.cl.Close())
		close(leave)
		calls.expect(t, "connect", "disconnect: "+transportClose)
		f.rested(calls)
		f.empty()
	})
}

func TestReconnectLost(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		t.Run("before the ack", func(t *testing.T) {
			f := start(t, tr, engineio.Options{}, at(time.Millisecond))
			calls, steps := f.watch(), f.observe()
			first := f.connect("a")
			calls.expect(t, "connect") // a connection that ends before that can go without
			f.drop(first)
			require.NoError(t, f.cl.SendPacket(bg, event(`["held"]`)))
			for range 3 {
				steps.expect(t, "attempt 1", "open 1")
				p := f.redialed()
				p.send(`2["e"]`) // discarded with its connection
				f.drop(p)
			}
			steps.expect(t, "attempt 1", "open 1")
			p := f.reconnected("b")
			require.Equal(t, `2["held"]`, p.next())
			f.synced(p)
			require.Contains(t, receive(t, calls), "disconnect: transport")
			calls.expect(t, "connect")
			f.rested(calls)
			f.cl.mu.Lock()
			defer f.cl.mu.Unlock()
			require.Zero(t, f.cl.base.events)
		})

		t.Run("during OnReconnect", func(t *testing.T) {
			f := start(t, tr, engineio.Options{}, at(time.Millisecond))
			steps := f.observe()
			leave := make(chan struct{})
			f.cl.OnReconnect(func(n int) { steps <- fmt.Sprint("open ", n); <-leave })
			f.drop(f.connect("a"))
			for range 2 {
				steps.expect(t, "attempt 1", "open 1")
				p := receive(t, f.peers)
				p.send(`2["e"]`) // no CONNECT yet: dropped
				require.NoError(t, p.conn.Close())
				require.Equal(t, "closed", p.next())
				require.Eventually(t, func() bool {
					f.cl.mu.Lock()
					defer f.cl.mu.Unlock()
					return f.cl.ses == nil
				}, waitFor, time.Millisecond)
				require.True(t, f.looping())
				leave <- struct{}{}
			}
			steps.expect(t, "attempt 1", "open 1")
			leave <- struct{}{}
			f.synced(f.reconnected("b"))
			require.Empty(t, steps)
		})

		// The number of the dial that opened the lost session does not go on, and the delay comes first.
		t.Run("during OnReconnect of dial 2", func(t *testing.T) {
			const delay = 50 * time.Millisecond
			d := &diverted{Transport: tr}
			f := start(t, d, engineio.Options{}, at(delay), WithReconnectionAttempts(2))
			steps := f.observe()
			leave := make(chan struct{})
			f.cl.OnReconnectError(func(error) { d.up() })
			f.cl.OnReconnect(func(n int) { steps <- fmt.Sprint("open ", n); <-leave })
			p := f.connect("a")
			d.down()
			f.drop(p)
			steps.expect(t, "attempt 1", "attempt 2", "open 2")
			p = receive(t, f.peers)
			require.NoError(t, p.conn.Close())
			require.Eventually(t, func() bool {
				f.cl.mu.Lock()
				defer f.cl.mu.Unlock()
				return f.cl.ses == nil
			}, waitFor, time.Millisecond)
			d.down()
			begun := time.Now()
			leave <- struct{}{}
			steps.expect(t, "attempt 1")
			require.GreaterOrEqual(t, time.Since(begun), delay*3/4, "a clock can advance in steps")
			steps.expect(t, "attempt 2", "open 2")
			leave <- struct{}{}
			f.synced(f.reconnected("b"))
			require.Empty(t, steps)
		})

		// OnConnect runs again, and the connection that ended in it has no OnDisconnect unless
		// OnConnect returned nil.
		t.Run("during OnConnect", func(t *testing.T) {
			f := start(t, tr, engineio.Options{}, at(time.Millisecond))
			calls := f.watch()
			results := []func(context.Context, *Client) error{
				func(ctx context.Context, _ *Client) error { return ctx.Err() },
				func(ctx context.Context, cl *Client) error { return cl.SendPacket(ctx, event(`["old"]`)) },
				func(context.Context, *Client) error { return errPrivate },
				func(context.Context, *Client) error { return nil },
			}
			run := 0
			f.cl.OnConnect(func(ctx context.Context, cl *Client) error {
				calls <- "connect"
				if run++; run > len(results) {
					return nil
				}
				<-ctx.Done()
				return results[run-1](ctx, cl)
			})
			p := f.connect("0")
			for i := range results {
				calls.expect(t, "connect")
				p.send(`2["e"]`)
				f.synced(p)
				f.drop(p)
				switch i {
				case 2:
					calls.expect(t, "error: private")
				case 3:
					calls.expect(t, "event done")
					require.Contains(t, receive(t, calls), "disconnect: transport")
				}
				p = f.reconnected(fmt.Sprint(i + 1))
			}
			calls.expect(t, "connect")
			f.synced(p)
			rest(t, f.cl.base, calls) // the discarded events do not count any more
		})

		// What the client gives up itself is a loss too.
		t.Run("violation", func(t *testing.T) {
			f := start(t, tr, engineio.Options{}, at(time.Millisecond))
			calls := f.watch()
			p := f.connect("a")
			calls.expect(t, "connect") // a connection that ends before that can go without
			p.ends("nonsense")
			require.Equal(t, "closed", p.next())
			f.records(1) // before that of the next session
			calls.expect(t, "disconnect: "+parseError)
			p = f.reconnected("b")
			calls.expect(t, "connect")
			started, leave := make(chan struct{}), make(chan struct{})
			f.handle("block", func(context.Context, socketio.Endpoint, socketio.RawEvent) error { close(started); <-leave; return nil })
			p.send(`2["block"]`)
			receive(t, started)
			for range maxHandlerEvents {
				p.send(`2["e"]`)
			}
			p.ends(`2["e"]`)
			p = f.reconnected("c")
			f.synced(p)
			close(leave)
			calls.expect(t, "disconnect: handler queue full", "connect")
			f.rested(calls)
			f.logged(
				"WARN socketio: unhandled error err="+parser.ErrInvalid.Error(),
				"WARN socketio: unhandled error nsp=/ err="+errHandlerQueueFull.Error(),
			)
		})
	})
}

func TestReconnectAcks(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, tr, engineio.Options{}, at(time.Millisecond))
		p := f.connect("a")
		old := f.ctx()
		sent := f.ask(bg, `["A"]`)
		require.Equal(t, `20["A"]`, p.next())
		next := make(chan struct{})
		f.cl.OnReconnectAttempt(func(int) { <-next })
		f.drop(p)
		require.Equal(t, socketio.ErrSocketClosed.Error(), receive(t, sent), "at the loss")

		ctx, cancel := context.WithCancel(bg)
		gone := f.ask(ctx, `["gone"]`)
		f.held(1)
		held := f.ask(bg, `["B"]`)
		f.held(2)
		cancel()
		require.Equal(t, context.Canceled.Error(), receive(t, gone))
		require.ErrorIs(t, f.cl.SendPacket(old, event(`["old"]`)), context.Canceled)
		_, err := f.cl.RequestAck(old, event(`["old"]`))
		require.ErrorIs(t, err, context.Canceled)
		f.held(1)
		next <- struct{}{}
		p = f.reconnected("b")
		require.Equal(t, `22["B"]`, p.next(), "the IDs go on")
		p.send(`30["late A"]`)
		f.synced(p)
		require.Empty(t, held)
		require.ErrorIs(t, f.cl.SendPacket(old, event(`["old"]`)), context.Canceled, "on the next connection")
		p.send(`32["yes"]`)
		require.Equal(t, `"yes"`, receive(t, held))
		f.pendingAcks(0)
		f.logged("DEBUG socketio: packet dropped nsp=/ type=ACK")

		// The connection ends right after the emit has looked at its ctx.
		close(next)
		for _, request := range []bool{false, true} {
			var after *peer
			ctx := hooked{f.ctx(), nil}
			ctx.err = func() error {
				err := ctx.Context.Err()
				if err == nil {
					f.drop(p)
					after = f.reconnected("after")
				}
				return err
			}
			if request {
				_, err = f.cl.RequestAck(ctx, event(`["old"]`))
			} else {
				err = f.cl.SendPacket(ctx, event(`["old"]`))
			}
			require.ErrorIs(t, err, context.Canceled)
			p = after
			f.synced(p)
		}
	})
}

// TestReconnectExit: runtime.Goexit, Close and a call that blocks in every callback of a
// reconnection, and in the code of the application that a dial calls.
func TestReconnectExit(t *testing.T) {
	names := []string{"attempt", "open", "error", "failed"}
	// begin loses the session of a client whose callback called where calls act once. Its first two dials
	// fail and are all that it may do for "failed".
	begin := func(t *testing.T, tr transport.Transport, where string, act func(f *fixture)) (*fixture, *diverted, calls) {
		d := &diverted{Transport: tr}
		f := start(t, d, engineio.Options{}, at(time.Millisecond), WithReconnectionAttempts(2))
		steps := make(calls, 64)
		var running atomic.Int64
		did := false
		at := func(name string, n int) {
			if running.Add(1) != 1 {
				steps <- "overlap"
			}
			defer running.Add(-1)
			steps <- fmt.Sprint(name, " ", n)
			if name == where && !did { // the callbacks run one at a time
				did = true
				act(f)
			}
		}
		f.cl.OnReconnectAttempt(func(n int) { at("attempt", n) })
		f.cl.OnReconnect(func(n int) { at("open", n) })
		f.cl.OnReconnectError(func(error) {
			if where == "error" {
				d.up()
			}
			at("error", 0)
		})
		f.cl.OnReconnectFailed(func() { at("failed", 0) })
		p := f.connect("a")
		if where == "error" || where == "failed" {
			d.down()
		}
		f.drop(p)
		return f, d, steps
	}
	until := map[string][]string{ // the calls up to that one
		"attempt": {"attempt 1"},
		"open":    {"attempt 1", "open 1"},
		"error":   {"attempt 1", "error 0"},
		"failed":  {"attempt 1", "error 0", "attempt 2", "error 0", "failed 0"},
	}
	after := map[string][]string{"attempt": {"open 1"}, "error": {"attempt 2", "open 2"}}

	overTransports(t, func(t *testing.T, tr transport.Transport) {
		for _, where := range names {
			t.Run("Goexit in "+where, func(t *testing.T) {
				f, d, steps := begin(t, tr, where, func(*fixture) { runtime.Goexit() })
				steps.expect(t, until[where]...)
				if where == "failed" {
					f.ended()
					d.up()
					f.synced(f.connect("b"))
				} else {
					steps.expect(t, after[where]...)
					f.synced(f.reconnected("b"))
				}
				require.Empty(t, steps)
			})

			t.Run("Close in "+where, func(t *testing.T) {
				closed := make(chan struct{})
				f, d, steps := begin(t, tr, where, func(f *fixture) { _ = f.cl.Close(); close(closed) })
				steps.expect(t, until[where]...)
				receive(t, closed)
				if where == "open" {
					require.Equal(t, "closed", receive(t, f.peers).next(), "no CONNECT")
				}
				f.ended()
				d.up()
				p := f.connect("b")
				f.synced(p)
				require.Empty(t, steps)
				f.drop(p) // and it can reconnect
				steps.expect(t, "attempt 1", "open 1")
				f.synced(f.reconnected("c"))
			})

			// Close and a Connect do not wait for a callback that blocks, and a later reconnection does.
			t.Run("blocked in "+where, func(t *testing.T) {
				leave := make(chan struct{})
				f, d, steps := begin(t, tr, where, func(*fixture) { <-leave })
				steps.expect(t, until[where]...)
				if where == "open" {
					receive(t, f.peers)
				}
				d.up()
				for i := range 3 { // the reconnections that end meanwhile leave nothing
					require.NoError(t, f.cl.Close())
					p := f.connect(fmt.Sprint("id", i))
					f.synced(p)
					f.drop(p)
				}
				time.Sleep(20 * time.Millisecond) // 20 delays: a callback that does not wait would run now
				require.Empty(t, steps)
				require.True(t, f.looping())
				close(leave)
				steps.expect(t, "attempt 1", "open 1")
				f.synced(f.reconnected("b"))
				require.Empty(t, steps)
			})

			t.Run("Connect in "+where, func(t *testing.T) {
				result := make(chan error, 1)
				up := make(chan *diverted, 1)
				f, d, steps := begin(t, tr, where, func(f *fixture) {
					if where == "failed" { // the client has ended, so this is a new connection
						(<-up).up()
						result <- f.cl.Connect(bg)
						return
					}
					ctx, cancel := context.WithTimeout(bg, time.Millisecond)
					defer cancel()
					result <- f.cl.Connect(ctx)
				})
				up <- d
				steps.expect(t, until[where]...)
				var p *peer
				if where == "failed" {
					p = f.reconnected("b")
					require.NoError(t, receive(t, result))
				} else {
					require.ErrorIs(t, receive(t, result), context.DeadlineExceeded)
					steps.expect(t, after[where]...)
					p = f.reconnected("b")
				}
				f.synced(p)
				require.Empty(t, steps)
			})
		}
	})

	// The end of the goroutine is a dial that fails.
	for _, where := range []string{"transport", "log handler"} {
		t.Run("Goexit in the "+where, func(t *testing.T) {
			d := &diverted{Transport: websocket.Default}
			f := start(t, d, engineio.Options{}, at(time.Millisecond))
			steps := f.observe()
			f.cl.OnReconnectError(func(err error) { d.up(); steps <- "error: " + err.Error() })
			p := f.connect("a")
			want := errDialExited.Error()
			if where == "transport" {
				d.by(func() (transport.Conn, error) { runtime.Goexit(); return nil, nil })
				want = "engineio: the dial ended its goroutine"
			} else {
				d.down()
				f.log.watch("engineio: transport dial failed", runtime.Goexit)
			}
			f.drop(p)
			steps.expect(t, "attempt 1", "error: "+want, "attempt 2", "open 2")
			f.synced(f.reconnected("b"))
		})
	}

	t.Run("Close in the log handler of the dial", func(t *testing.T) {
		d := &diverted{Transport: websocket.Default}
		f := start(t, d, engineio.Options{}, at(time.Millisecond))
		steps := f.observe()
		p := f.connect("a")
		d.down()
		closed := make(chan struct{})
		f.log.watch("engineio: transport dial failed", func() { _ = f.cl.Close(); close(closed) })
		f.drop(p)
		receive(t, closed)
		f.ended()
		steps.expect(t, "attempt 1")
		d.up()
		f.synced(f.connect("b"))
		require.Empty(t, steps)
	})

	// The client answers the PINGs of the server while OnReconnect blocks.
	t.Run("heartbeat", func(t *testing.T) {
		pongs := make(chan struct{}, 4096)
		f := start(t, nil, engineio.Options{
			PingInterval: 5 * time.Millisecond, PingTimeout: time.Minute,
			Hooks: &engineio.Hooks{PongReceived: func(context.Context, engineio.SessionInfo, time.Duration) {
				select {
				case pongs <- struct{}{}:
				default:
				}
			}},
		}, at(time.Millisecond))
		entered, leave := make(chan struct{}), make(chan struct{})
		f.cl.OnReconnect(func(int) { close(entered); <-leave })
		p := f.connect("a")
		f.drop(p)
		receive(t, entered)
		require.Equal(t, "closed", p.next(), "the PONGs that follow are of the next session")
		for len(pongs) > 0 {
			<-pongs
		}
		for range 3 {
			receive(t, pongs)
		}
		close(leave)
		f.synced(f.reconnected("b"))
	})

	// The session of a reader that ends is lost.
	t.Run("Goexit in the log handler of the reader", func(t *testing.T) {
		f := start(t, nil, engineio.Options{}, at(time.Millisecond))
		f.log.watch("socketio: packet dropped", runtime.Goexit)
		calls := f.watch()
		p := f.connect("a")
		calls.expect(t, "connect") // a connection that ends before that can go without
		p.ends("30[]")
		require.Equal(t, "closed", p.next())
		p = f.reconnected("b")
		calls.expect(t, "disconnect: transport error", "connect")
		f.log.watch("", nil)
		f.synced(p)
	})
}
