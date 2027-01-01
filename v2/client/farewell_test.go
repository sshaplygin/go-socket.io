package client

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/internal/eio"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// patient is a polling transport whose connections wait a minute where package polling waits a
// second: for the end of the poll in flight after a POST that failed, and for the CLOSE. The tests
// with it have nothing to do within that second, on any machine; TestClientFailedPostBound of package
// polling has the bound.
type patient struct{ transport.Transport }

func (p patient) Dial(u *url.URL, header http.Header) (transport.Conn, error) {
	conn, err := p.Transport.Dial(u, header)
	if err == nil {
		eio.SetCloseTimeout(conn, time.Minute)
	}
	return conn, err
}

// farewell is a server over polling that ends the session while a POST of the client is open: it
// answers the waiting poll with body and that POST with 400. It is the RoundTripper of the client
// too, and so decides which of the two answers the client has first.
type farewell struct {
	body string
	last bool // the client has the 400 before it gets a byte of body

	answer chan string   // to the poll that waits; without a buffer, so no POST fails before there is one
	read   func()        // called when the client has read body to its end
	whole  chan struct{} // which closes it
	failed chan struct{} // closed when the client has the 400
}

func (f *farewell) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
	switch {
	case r.URL.Query().Get("sid") == "":
		_, _ = io.WriteString(w, `0{"sid":"s","upgrades":[],"pingInterval":25000,"pingTimeout":20000,"maxPayload":1000000}`)
	case r.Method == http.MethodPost:
		switch b, _ := io.ReadAll(r.Body); string(b) {
		case "40":
			f.answer <- `40{"sid":"x"}`
		case `42["quit"]`:
			f.answer <- f.body
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, "ok")
	default:
		select {
		case body := <-f.answer:
			if body == f.body && f.last {
				<-f.failed
			}
			_, _ = io.WriteString(w, body)
		case <-r.Context().Done():
		}
	}
}

func (f *farewell) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(r)
	switch {
	case err != nil:
	case resp.StatusCode == http.StatusBadRequest:
		if !f.last {
			<-f.whole
		}
		close(f.failed)
	case r.Method == http.MethodGet:
		resp.Body = &farewellBody{ReadCloser: resp.Body, f: f}
	}
	return resp, err
}

// farewellBody is the body of a poll.
type farewellBody struct {
	io.ReadCloser
	f    *farewell
	size int
}

func (b *farewellBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if b.size += n; err == io.EOF && b.size == len(b.f.body) {
		b.f.read()
	}
	return n, err
}

// The server ends the session while the client emits over polling, so a POST fails beside the last
// answer to a poll. What that answer has is handled first: the events, and a DISCONNECT behind them,
// after which nobody dials again.
func TestFarewell(t *testing.T) {
	const events = 900
	run := func(t *testing.T, end string, last bool) (*Client, <-chan string) {
		noLeak(t)
		f := &farewell{
			body: "2\x1e" + strings.Repeat("42[\"e\"]\x1e", events) + end, last: last, // a PONG cannot be sent any more
			answer: make(chan string), whole: make(chan struct{}), failed: make(chan struct{}),
		}
		f.read = sync.OnceFunc(func() { close(f.whole) })
		ts := httptest.NewServer(f)
		t.Cleanup(ts.Close)
		cl := dialer(t, ts.URL, patient{&polling.Transport{Client: &http.Client{Transport: f}}}, at(time.Hour))
		handled := 0
		require.NoError(t, cl.RegisterEvent("e", func(context.Context, socketio.Endpoint, socketio.RawEvent) error { handled++; return nil }))
		reasons := make(chan string, 1)
		cl.OnDisconnect(func(_ context.Context, _ *Client, reason string) {
			assert.Equal(t, events, handled)
			reasons <- reason
		})
		require.NoError(t, cl.Connect(bg))
		require.NoError(t, cl.SendPacket(bg, event(`["quit"]`)))
		return cl, reasons
	}
	for name, last := range map[string]bool{"the poll before the POST": false, "the POST before the poll": true} {
		t.Run(name, func(t *testing.T) {
			for range 10 {
				cl, reasons := run(t, "41", last)
				require.Equal(t, serverDisconnect, receive(t, reasons))
				(&fixture{t: t, cl: cl}).ended()
			}
			// Without a DISCONNECT the session is lost, once the events are handled.
			for range 10 {
				cl, reasons := run(t, `42["e2"]`, last)
				require.Equal(t, socketio.DisconnectReasonTransportError, receive(t, reasons))
				require.True(t, (&fixture{t: t, cl: cl}).looping())
			}
		})
	}
}

// A write that fails does not end the session before the reader has its end: what the server sent
// before is handled, and a DISCONNECT ends the client with what it holds. When the reader has no end,
// the session ends with the reason of the write.
func TestFarewellWriter(t *testing.T) {
	for name, farewell := range map[string]bool{"DISCONNECT": true, "silence": false} {
		t.Run(name, func(t *testing.T) {
			b := &broken{Transport: websocket.Default, failed: make(chan struct{})}
			f := start(t, b, engineio.Options{}, at(time.Hour), WithWriteBufferSize(4))
			f.cl.options.lossTimeout = time.Minute
			if !farewell {
				f.cl.options.lossTimeout = 50 * time.Millisecond
			}
			c := f.watch()
			p := f.connect("a")
			c.expect(t, "connect")
			b.down.Store(true)
			require.NoError(t, f.cl.SendPacket(bg, event(`["lost"]`)))
			receive(t, b.failed)
			if !farewell {
				c.expect(t, "disconnect: "+socketio.DisconnectReasonTransportError)
				require.True(t, f.looping())
				return
			}
			f.silenced()
			for range 4 { // what is emitted now waits for another connection, in the bound of the queue
				require.NoError(t, f.cl.SendPacket(bg, event(`["held"]`)))
			}
			require.ErrorIs(t, f.cl.SendPacket(bg, event(`["held"]`)), socketio.ErrWriteBufferFull)
			require.True(t, f.cl.Connected(), "an emit that does not fit ends no session that cannot send")
			p.send(`2["e"]`)
			p.ends("1")
			c.expect(t, "event done", "disconnect: "+serverDisconnect)
			f.ended()
			f.queued(0)
		})
	}
}

// broken is a transport whose connections read on when their writes fail.
type broken struct {
	transport.Transport
	down   atomic.Bool
	once   sync.Once
	failed chan struct{} // closed at the first write that fails
}

func (b *broken) Dial(u *url.URL, header http.Header) (transport.Conn, error) {
	conn, err := b.Transport.Dial(u, header)
	if err != nil {
		return nil, err
	}
	return &brokenConn{conn, b}, nil
}

type brokenConn struct {
	transport.Conn
	b *broken
}

func (c *brokenConn) NextWriter(ft frame.Type, pt packet.Type) (io.WriteCloser, error) {
	if c.b.down.Load() {
		c.b.once.Do(func() { close(c.b.failed) })
		return nil, errPrivate
	}
	return c.Conn.NextWriter(ft, pt)
}

// silenced waits until the client knows that its session sends nothing any more.
func (f *fixture) silenced() {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		f.cl.mu.Lock()
		defer f.cl.mu.Unlock()
		return f.cl.ses != nil && f.cl.ses.silent
	}, waitFor, time.Millisecond)
}

// From the moment in which a session can send nothing any more until the reader has its end, the
// client is connected and holds what is emitted for the next connection, as during a reconnection.
func TestSilentSession(t *testing.T) {
	b := &broken{Transport: websocket.Default, failed: make(chan struct{})}
	f := start(t, b, engineio.Options{}, at(time.Millisecond))
	f.cl.options.lossTimeout = time.Minute // the reader has its end from the test, whatever the machine does
	c := f.watch()
	answered := make(chan error, 1)
	f.handle("q", func(_ context.Context, _ socketio.Endpoint, e socketio.RawEvent) error {
		answered <- e.Ack.Respond(bg, parser.Arguments{})
		return nil
	})
	news := f.cl.Socket("/b")
	greeted := make(chan error, 2)
	news.OnConnect(func(ctx context.Context, s *Socket) error {
		err := s.SendPacket(ctx, event(`["hello"]`))
		greeted <- err
		return err
	})
	news.OnError(func(_ context.Context, _ *Socket, err error) { t.Error(err) })
	p := f.connect("a")
	c.expect(t, "connect")
	require.NoError(t, news.SendPacket(bg, event(`["early"]`)))
	joined := connects(bg, news)
	require.Equal(t, "0/b,", p.next())

	// The write fails right after an emit has found the ctx of the connection alive: the next
	// connection does not get what a callback of this one sends.
	old, looked := f.ctx(), false
	err := f.cl.SendPacket(hooked{old, func() error {
		if looked {
			return old.Err()
		}
		looked = true
		b.down.Store(true)
		require.NoError(t, f.cl.SendPacket(bg, event(`["lost"]`)))
		f.silenced()
		return nil
	}}, event(`["old"]`))
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, f.cl.SendPacket(old, event(`["old"]`)), context.Canceled)
	f.isConnected("a")

	require.NoError(t, f.cl.SendPacket(bg, event(`["one"]`)))
	require.NoError(t, f.cl.Volatile().SendPacket(bg, event(`["volatile"]`)))
	_, err = f.cl.Volatile().RequestAck(bg, event(`["volatile"]`))
	require.ErrorIs(t, err, socketio.ErrVolatileDropped)
	asked := f.ask(bg, `["ask"]`)
	f.held(2)
	require.NoError(t, f.cl.SendPacket(bg, event(`["two"]`)))
	f.held(3)

	// The reader goes on. An answer cannot wait for another connection.
	p.send(`27["q"]`)
	require.ErrorIs(t, receive(t, answered), socketio.ErrSocketClosed)
	p.send(`2["e"]`)
	c.expect(t, "event done")
	// A CONNECT ack that still comes sends nothing of what waits for it, and an OnConnect that cannot
	// emit does not end its namespace.
	p.ack(news, "b")
	require.NoError(t, receive(t, joined))
	require.ErrorIs(t, receive(t, greeted), context.Canceled)
	require.True(t, news.Connected())

	b.down.Store(false)
	require.NoError(t, p.conn.Close())
	c.expect(t, "disconnect: "+socketio.DisconnectReasonTransportError) // the first cause
	next := f.redialed()
	require.Equal(t, "0/b,", next.next())
	next.ack(f.cl.base, "a2")
	c.expect(t, "connect")
	for _, want := range []string{`2["one"]`, `21["ask"]`, `2["two"]`} {
		require.Equal(t, want, next.next())
	}
	next.send(`31["yes"]`) // the volatile request had the ID 0
	require.Equal(t, `"yes"`, receive(t, asked))
	next.ack(news, "b2")
	require.NoError(t, receive(t, greeted))
	require.Equal(t, `2/b,["early"]`, next.next())
	require.Equal(t, `2/b,["hello"]`, next.next())
	next.works(f.cl.base, news)

	// A session that the client has left changes nothing when it cannot send any more.
	f.cl.mu.Lock()
	left := f.cl.ses
	f.cl.mu.Unlock()
	require.NoError(t, f.cl.Close())
	c.expect(t, "disconnect: "+socketio.DisconnectReasonClientDisconnect)
	last := f.connect("a3")
	c.expect(t, "connect")
	left.silence()
	require.NoError(t, f.ctx().Err())
	last.works(f.cl.base)
	f.rested(c)
}

// proxied is a server over polling whose POST with the event "fail" gets 502, as from a proxy, while
// the server is well and the poll waits. The client sends no poll after such a POST.
type proxied struct {
	waits    chan struct{} // received from while a poll waits; the tests fail a POST of their last session only
	mu       sync.Mutex
	sessions int
	answers  map[string]chan string // to the polls, by session
	got      chan string            // the messages of the client after its CONNECT, with their session
}

// session returns the answers to the polls of the session sid, or a new session for "".
func (s *proxied) session(sid string) (string, chan string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sid == "" {
		s.sessions++
		sid = "s" + strconv.Itoa(s.sessions)
		s.answers[sid] = make(chan string, 16)
		s.got <- sid
	}
	return sid, s.answers[sid]
}

// answer answers the poll of the session sid.
func (s *proxied) answer(sid, body string) {
	_, answers := s.session(sid)
	answers <- body
}

func (s *proxied) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
	opens := r.URL.Query().Get("sid") == ""
	sid, answers := s.session(r.URL.Query().Get("sid"))
	switch {
	case opens:
		_, _ = io.WriteString(w, `0{"sid":"`+sid+`","upgrades":[],"pingInterval":25000,"pingTimeout":20000,"maxPayload":1000000}`)
	case r.Method == http.MethodPost:
		body, _ := io.ReadAll(r.Body)
		for _, m := range strings.Split(string(body), "\x1e") {
			switch m {
			case "40":
				answers <- `40{"sid":"` + sid + `"}`
			case `42["fail"]`:
				<-s.waits
				w.WriteHeader(http.StatusBadGateway)
				return
			default:
				s.got <- sid + " " + m
			}
		}
		_, _ = io.WriteString(w, "ok")
	default:
		for {
			select {
			case s.waits <- struct{}{}:
			case body := <-answers:
				_, _ = io.WriteString(w, body)
				return
			case <-r.Context().Done():
				return
			}
		}
	}
}

// One POST fails over polling while the poll waits. The client knows at once that it cannot send: what
// is emitted from then on waits for the next session and arrives there in order, and nothing of
// before is sent again. The poll in flight is handled first, and a DISCONNECT in it is the end.
func TestFailedPost(t *testing.T) {
	run := func(t *testing.T) (*proxied, *fixture, calls, chan string) {
		noLeak(t)
		s := &proxied{waits: make(chan struct{}), answers: make(map[string]chan string), got: make(chan string, 64)}
		ts := httptest.NewServer(s)
		t.Cleanup(ts.Close)
		f := &fixture{t: t, cl: dialer(t, ts.URL, patient{&polling.Transport{Client: &http.Client{}}}, at(time.Millisecond))}
		c := f.watch()
		require.NoError(t, f.cl.Connect(bg))
		require.Equal(t, "s1", receive(t, s.got))
		c.expect(t, "connect")
		require.NoError(t, f.cl.SendPacket(bg, event(`["before"]`)))
		require.Equal(t, `s1 42["before"]`, receive(t, s.got))
		require.NoError(t, f.cl.SendPacket(bg, event(`["fail"]`)))
		f.silenced()
		require.True(t, f.cl.Connected())
		for _, data := range []string{`["one"]`, `["two"]`} {
			require.NoError(t, f.cl.SendPacket(bg, event(data)))
		}
		asked := f.ask(bg, `["ask"]`)
		f.held(3)
		require.NoError(t, f.cl.SendPacket(bg, event(`["three"]`)))
		return s, f, c, asked
	}
	t.Run("loss", func(t *testing.T) {
		s, f, c, asked := run(t)
		s.answer("s1", `42["e","last"]`)
		c.expect(t, `event "last" done`, "disconnect: "+socketio.DisconnectReasonTransportError, "connect")
		for _, want := range []string{"s2", `s2 42["one"]`, `s2 42["two"]`, `s2 420["ask"]`, `s2 42["three"]`} {
			require.Equal(t, want, receive(t, s.got))
		}
		s.answer("s2", `430["yes"]`)
		require.Equal(t, `"yes"`, receive(t, asked))
		f.rested(c)
		require.Empty(t, s.got)
	})
	t.Run("DISCONNECT", func(t *testing.T) {
		s, f, c, asked := run(t)
		s.answer("s1", "42[\"e\",\"last\"]\x1e41")
		c.expect(t, `event "last" done`, "disconnect: "+serverDisconnect)
		require.Contains(t, receive(t, asked), socketio.ErrSocketClosed.Error())
		f.ended()
		f.rested(c)
		require.Empty(t, s.got)
	})
}

// gated registers callbacks and a handler for "e" that report, and an OnConnect that waits for one
// value of gate, emits with its ctx and returns the error of that, or own in its place.
func (f *fixture) gated(own error) (c calls, gate chan struct{}) {
	c, gate = make(calls, 4096), make(chan struct{}, 1)
	f.cl.OnConnect(func(ctx context.Context, cl *Client) error {
		<-gate
		err := cl.SendPacket(ctx, event(`["hello"]`))
		if err != nil && own != nil {
			err = own
		}
		c <- fmt.Sprint("connect: ", err)
		return err
	})
	f.cl.OnDisconnect(func(_ context.Context, _ *Client, reason string) { c <- "disconnect: " + reason })
	f.cl.OnError(func(_ context.Context, _ *Client, err error) { c <- "error: " + err.Error() })
	f.handle("e", func(_ context.Context, _ socketio.Endpoint, e socketio.RawEvent) error {
		c <- "event " + string(e.Args.Values[0])
		return nil
	})
	return c, gate
}

// counted returns the events of the client that wait for a handler and the bytes of their payloads,
// as the bound of the namespace counts them.
func (f *fixture) counted() [2]int {
	f.cl.mu.Lock()
	defer f.cl.mu.Unlock()
	return [2]int{f.cl.base.events, f.cl.base.bytes}
}

// An OnConnect that returns an error on a session that can send nothing any more ends nothing, and
// the client is connected until the reader has the end. The events of that time are dropped: they
// start no handler and leave nothing in the bound of the events that wait, however many they are, so
// the next connection handles its own.
func TestSilentConnectError(t *testing.T) {
	for name, own := range map[string]error{"error of ctx": nil, "error of the application": errPrivate} {
		t.Run(name, func(t *testing.T) {
			b := &broken{Transport: websocket.Default, failed: make(chan struct{})}
			f := start(t, b, engineio.Options{}, at(time.Millisecond))
			f.cl.options.lossTimeout = time.Minute // as in TestSilentSession
			c, gate := f.gated(own)
			news := f.cl.Socket("/b")
			p := f.join("a")
			joined := connects(bg, news)
			require.Equal(t, "0/b,", p.next())
			p.send(`2["e",1]`) // it waits for OnConnect
			f.synced(p)
			require.Equal(t, [2]int{1, len(`["e",1]`)}, f.counted())

			b.down.Store(true)
			require.NoError(t, f.cl.SendPacket(bg, event(`["lost"]`)))
			f.silenced()
			gate <- struct{}{}
			if own == nil {
				c.expect(t, "connect: "+context.Canceled.Error())
			} else {
				c.expect(t, "connect: "+own.Error(), "error: "+own.Error())
			}
			f.rested(c)
			require.True(t, f.cl.Connected())
			require.Zero(t, f.counted())

			// The reader has all of them once it has the CONNECT ack behind them.
			for range maxHandlerEvents {
				p.send(`2["e",2]`)
			}
			p.ack(news, "b")
			require.NoError(t, receive(t, joined))
			require.Zero(t, f.counted())
			f.rested(c)

			b.down.Store(false)
			require.NoError(t, p.conn.Close())
			next := f.redialed()
			require.Equal(t, "0/b,", next.next())
			require.Zero(t, f.counted())
			next.ack(f.cl.base, "a2")
			gate <- struct{}{}
			c.expect(t, "connect: <nil>")
			require.Equal(t, `2["hello"]`, next.next())
			next.send(`2["e",3]`)
			c.expect(t, "event 3")
			f.rested(c)
			if own == nil {
				require.Empty(t, f.log.all())
			} else {
				require.Equal(t, []string{"DEBUG socketio: unhandled error nsp=/ err=" + own.Error()}, f.log.all())
			}
		})
	}
}

// The same over polling, where the answer to the poll in flight brings the events after the POST of
// OnConnect has failed.
func TestFailedPostConnectError(t *testing.T) {
	noLeak(t)
	s := &proxied{waits: make(chan struct{}), answers: make(map[string]chan string), got: make(chan string, 64)}
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	f := &fixture{t: t, cl: dialer(t, ts.URL, patient{&polling.Transport{Client: &http.Client{}}}, at(time.Millisecond))}
	c, gate := f.gated(nil)
	require.NoError(t, f.cl.Connect(bg))
	require.Equal(t, "s1", receive(t, s.got))
	require.NoError(t, f.cl.SendPacket(bg, event(`["fail"]`)))
	f.silenced()
	gate <- struct{}{}
	c.expect(t, "connect: "+context.Canceled.Error())
	f.rested(c)
	require.True(t, f.cl.Connected())

	s.answer("s1", strings.Repeat("42[\"e\",1]\x1e", maxHandlerEvents-1)+`42["e",1]`)
	require.Equal(t, "s2", receive(t, s.got)) // after the loss
	_, left := s.session("s1")
	require.Empty(t, left, "the poll has taken the events")
	require.Zero(t, f.counted())
	gate <- struct{}{}
	c.expect(t, "connect: <nil>")
	require.Equal(t, `s2 42["hello"]`, receive(t, s.got))
	s.answer("s2", `42["e",2]`)
	c.expect(t, "event 2")
	f.rested(c)
	require.Zero(t, f.counted())
	require.Empty(t, s.got)
}
