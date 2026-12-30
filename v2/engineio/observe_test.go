package engineio_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// hookCall is one call of a hook.
type hookCall struct {
	name     string
	op       any // the value that the start hook of the operation put into the context
	s        engineio.SessionInfo
	result   string // of a handshake or an upgrade, or the reason
	err      error
	from, to string
	p        engineio.PacketInfo
	d        time.Duration
	hs       any // the value of HandshakeStart, in the context of a session
	room     int // behind the preview
}

// The keys of the values that the start hooks of hookLog put into their contexts.
type opKey string

// hookLog keeps the calls of the hooks in their order. on, if set, runs inside each hook.
type hookLog struct {
	on func(c hookCall)

	mu    sync.Mutex
	calls []hookCall
}

func (l *hookLog) add(c hookCall) {
	l.mu.Lock()
	c.room = cap(c.p.Preview) - len(c.p.Preview)
	c.p.Preview = bytes.Clone(c.p.Preview)
	l.calls = append(l.calls, c)
	l.mu.Unlock()
	if l.on != nil {
		l.on(c)
	}
}

// start adds c with a new value for key, and returns ctx with it.
func (l *hookLog) start(ctx context.Context, key opKey, c hookCall) context.Context {
	op := new(int)
	c.op = op
	l.add(c)
	return mapContext{context.WithValue(ctx, key, op), nil}
}

// mapContext is the context of an application whose type cannot be compared.
type mapContext struct {
	context.Context
	_ map[string]any
}

func (l *hookLog) hooks() *engineio.Hooks {
	return &engineio.Hooks{
		HandshakeStart: func(ctx context.Context, _ *http.Request) context.Context {
			return l.start(ctx, "handshake", hookCall{name: "HandshakeStart"})
		},
		HandshakeEnd: func(ctx context.Context, s engineio.SessionInfo, r engineio.HandshakeResult) {
			l.add(hookCall{name: "HandshakeEnd", op: ctx.Value(opKey("handshake")), s: s, result: r.Result, err: r.Err, d: r.Duration})
		},
		RequestRejected: func(ctx context.Context, _ *http.Request, reason string, err error) {
			l.add(hookCall{name: "RequestRejected", op: ctx.Value(opKey("handshake")), result: reason, err: err})
		},
		SessionOpen: func(ctx context.Context, s engineio.SessionInfo) context.Context {
			return l.start(ctx, "session", hookCall{name: "SessionOpen", s: s, hs: ctx.Value(opKey("handshake"))})
		},
		SessionClose: func(ctx context.Context, s engineio.SessionInfo, reason engineio.CloseReason, err error, d time.Duration) {
			l.add(hookCall{name: "SessionClose", op: ctx.Value(opKey("session")), s: s, result: string(reason), err: err, d: d})
		},
		UpgradeStart: func(ctx context.Context, s engineio.SessionInfo, from, to string) context.Context {
			return l.start(ctx, "upgrade", hookCall{name: "UpgradeStart", s: s, from: from, to: to})
		},
		UpgradeEnd: func(ctx context.Context, s engineio.SessionInfo, from, to string, err error) {
			l.add(hookCall{name: "UpgradeEnd", op: ctx.Value(opKey("upgrade")), s: s, from: from, to: to, err: err, result: engineio.UpgradeResult(err)})
		},
		PacketRead: func(ctx context.Context, s engineio.SessionInfo, p engineio.PacketInfo) {
			l.add(hookCall{name: "PacketRead", s: s, p: p})
		},
		PacketWrite: func(ctx context.Context, s engineio.SessionInfo, p engineio.PacketInfo) {
			l.add(hookCall{name: "PacketWrite", s: s, p: p})
		},
		PingSent: func(ctx context.Context, s engineio.SessionInfo) { l.add(hookCall{name: "PingSent", s: s}) },
		PongReceived: func(ctx context.Context, s engineio.SessionInfo, rtt time.Duration) {
			l.add(hookCall{name: "PongReceived", s: s, d: rtt})
		},
	}
}

// find returns the calls of the named hooks, or all without a name.
func (l *hookLog) find(names ...string) (out []hookCall) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.calls {
		if len(names) == 0 || strings.Contains(" "+strings.Join(names, " ")+" ", " "+c.name+" ") {
			out = append(out, c)
		}
	}
	return out
}

// wait returns the calls of the named hook once there are n.
func (l *hookLog) wait(t *testing.T, name string, n int) []hookCall {
	t.Helper()
	require.Eventually(t, func() bool { return len(l.find(name)) >= n }, 5*time.Second, time.Millisecond, "%d calls of %s", n, name)
	return l.find(name)
}

// requirePaired checks that every start has exactly one end after it, with the context of
// that start, that the upgrades of a session and its close follow one another after its open, and
// that a gauge of the sessions by transport is never negative and ends at zero.
func (l *hookLog) requirePaired(t *testing.T) {
	t.Helper()
	ends := map[string]string{"HandshakeStart": "HandshakeEnd", "SessionOpen": "SessionClose", "UpgradeStart": "UpgradeEnd"}
	starts := map[string]string{"HandshakeEnd": "HandshakeStart", "SessionClose": "SessionOpen", "UpgradeEnd": "UpgradeStart"}
	running, gauge := map[any]string{}, map[string]int{}
	ok := map[any]bool{}      // the handshakes that have opened a session
	state := map[any]string{} // by the address of the client, which a session keeps
	for _, c := range l.find() {
		if ends[c.name] != "" {
			running[c.op] = c.name
		}
		if start := starts[c.name]; start != "" {
			require.Equal(t, start, running[c.op], "%s without a start, or a second one: %+v", c.name, c)
			delete(running, c.op)
			if c.name == "HandshakeEnd" && c.result == "ok" {
				ok[c.op] = true
			}
		}
		key := c.s.SID + c.s.RemoteAddr
		switch c.name {
		case "RequestRejected":
			if c.op != nil {
				require.Equal(t, "HandshakeStart", running[c.op], "the end of the handshake comes later")
			}
		case "SessionOpen":
			require.True(t, ok[c.hs], "SessionOpen without the context of a handshake that has ended ok")
			require.Empty(t, state[key])
			state[key] = "open"
			gauge[c.s.Transport]++
		case "UpgradeStart":
			require.Equal(t, "open", state[key])
			require.Equal(t, c.from, c.s.Transport)
			state[key] = "upgrade"
		case "UpgradeEnd":
			require.Equal(t, "upgrade", state[key])
			state[key] = "open"
			if c.err == nil {
				gauge[c.from]--
				gauge[c.to]++
				require.Equal(t, c.to, c.s.Transport)
			}
		case "SessionClose":
			require.Equal(t, "open", state[key])
			state[key] = "closed"
			gauge[c.s.Transport]--
		}
		for name, n := range gauge {
			require.GreaterOrEqual(t, n, 0, "sessions on %s after %+v", name, c)
		}
	}
	require.Empty(t, running, "no end")
	for name, n := range gauge {
		require.Zero(t, n, "sessions left on %s", name)
	}
}

// appTransport is a transport of an application, named "app".
type appTransport struct {
	accept func(r *http.Request) (transport.Conn, error)
}

func (appTransport) Name() string { return "app" }
func (a appTransport) Accept(_ http.ResponseWriter, r *http.Request) (transport.Conn, error) {
	return a.accept(r)
}
func (appTransport) Dial(*url.URL, http.Header) (transport.Conn, error) {
	return nil, errors.ErrUnsupported
}

// appConn is a connection of appTransport. write, if set, is the result of the write of a packet.
type appConn struct {
	write    func(pt packet.Type) error
	deadline error // of SetReadDeadline
	closeErr error // of Close
	done     chan struct{}
	once     sync.Once
}

func newAppConn(write func(packet.Type) error) *appConn {
	return &appConn{write: write, done: make(chan struct{})}
}

type appWriter struct {
	c  *appConn
	pt packet.Type
}

func (appWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w appWriter) Close() error {
	if w.c.write == nil {
		return nil
	}
	return w.c.write(w.pt)
}

func (c *appConn) NextReader() (frame.Type, packet.Type, io.ReadCloser, error) {
	<-c.done
	return 0, 0, nil, io.EOF
}
func (c *appConn) NextWriter(_ frame.Type, pt packet.Type) (io.WriteCloser, error) {
	return appWriter{c, pt}, nil
}
func (c *appConn) Close() error { c.once.Do(c.end); return c.closeErr }
func (c *appConn) end() {
	select {
	case <-c.done:
	default:
		close(c.done)
	}
}
func (*appConn) URL() url.URL                      { return url.URL{} }
func (*appConn) LocalAddr() net.Addr               { return nil }
func (*appConn) RemoteAddr() net.Addr              { return &net.TCPAddr{} }
func (*appConn) RemoteHeader() http.Header         { return nil }
func (c *appConn) SetReadDeadline(time.Time) error { return c.deadline }
func (*appConn) SetWriteDeadline(time.Time) error  { return nil }

// panickyIDs is a session.IDGenerator that panics.
type panickyIDs struct{}

func (panickyIDs) NewID() string { panic("no ID") }

// sameIDs gives every session the same ID.
type sameIDs struct{}

func (sameIDs) NewID() string { return "same" }

var errDenied = errors.New("denied")

// TestHandshakeEndsExactlyOnce: a handshake has one HandshakeStart and one HandshakeEnd, with the
// result of the lifecycle table, on success and for each failure; a failed one has a
// RequestRejected before the end, and no SessionOpen. An open session has one SessionClose.
func TestHandshakeEndsExactlyOnce(t *testing.T) {
	accepts := func(conn func() *appConn, err error) *engineio.Options {
		return &engineio.Options{Transports: []transport.Transport{appTransport{func(*http.Request) (transport.Conn, error) {
			if err != nil {
				return nil, err
			}
			return conn(), nil
		}}}}
	}
	writes := func(result error) *engineio.Options {
		return accepts(func() *appConn { return newAppConn(func(packet.Type) error { return result }) }, nil)
	}
	const pollingQuery, wsQuery, appQuery = "EIO=4&transport=polling", "EIO=4&transport=websocket", "EIO=4&transport=app"
	closeDuringOpen := func(result error) *engineio.Options {
		inited := make(chan engineio.Conn, 1)
		opts := accepts(func() *appConn {
			return newAppConn(func(packet.Type) error { _ = (<-inited).Close(); return result })
		}, nil)
		opts.ConnInitor = func(_ *http.Request, c engineio.Conn) { inited <- c }
		return opts
	}

	for _, tc := range []struct {
		name, method, query string
		opts                *engineio.Options
		result              string
		rejected            string // the reason of RequestRejected
		transport           string
		err                 error
		noSID               bool
		gone                bool // the session has left the server
	}{
		{name: "polling", query: pollingQuery, result: "ok", transport: "polling"},
		{name: "websocket", query: wsQuery, result: "ok", transport: "websocket"},
		{name: "app", query: appQuery, opts: writes(nil), result: "ok", transport: "app"},
		{name: "protocol version", query: "EIO=3&transport=polling", result: "bad_transport", rejected: "bad eio", transport: "polling", noSID: true},
		{name: "unknown transport", query: "EIO=4&transport=smoke", result: "bad_transport", rejected: "bad transport", noSID: true},
		{name: "no transport", query: "EIO=4", result: "bad_transport", rejected: "bad transport", noSID: true},
		{name: "checker", query: pollingQuery, result: "checker", rejected: "checker", transport: "polling", noSID: true, err: errDenied,
			opts: &engineio.Options{RequestChecker: func(*http.Request) (http.Header, error) { return nil, errDenied }}},
		{name: "method", method: http.MethodPost, query: pollingQuery, result: "accept", rejected: "bad handshake method", transport: "polling", noSID: true},
		{name: "no websocket handshake", method: "plain GET", query: wsQuery, result: "accept", rejected: "accept", transport: "websocket", noSID: true, err: errAny},
		{name: "no hijacker", method: "recorder", query: wsQuery, result: "no_hijacker", rejected: "no hijacker", transport: "websocket", noSID: true, err: websocket.ErrNotHijacker},
		{name: "accept", query: appQuery, opts: accepts(nil, errDenied), result: "accept", rejected: "accept", transport: "app", noSID: true, err: errDenied},
		{name: "accept timeout", query: appQuery, opts: accepts(nil, os.ErrDeadlineExceeded), result: "timeout", rejected: "accept", transport: "app", noSID: true, err: os.ErrDeadlineExceeded},
		{name: "deadline of the session", query: appQuery, result: "init", rejected: "init", transport: "app", err: errDenied,
			opts: accepts(func() *appConn { c := newAppConn(nil); c.deadline = errDenied; return c }, nil)},
		{name: "OPEN failed", query: appQuery, opts: writes(errDenied), result: "init", rejected: "init", transport: "app", err: errDenied},
		{name: "OPEN expired", query: appQuery, opts: writes(os.ErrDeadlineExceeded), result: "timeout", rejected: "init", transport: "app", err: os.ErrDeadlineExceeded},
		{name: "OPEN too large", query: wsQuery, opts: &engineio.Options{MaxPayload: 16}, result: "init", rejected: "init", transport: "websocket", err: websocket.ErrTooLarge},
		{name: "closed in OPEN", query: appQuery, opts: closeDuringOpen(net.ErrClosed), result: "closed", rejected: "init", transport: "app", err: net.ErrClosed},
		{name: "closed after OPEN", query: appQuery, opts: closeDuringOpen(nil), result: "closed", transport: "app", err: errAny},
		{name: "panic of the checker", method: "recorder", query: pollingQuery, result: "checker", transport: "polling", noSID: true, err: errAny,
			opts: &engineio.Options{RequestChecker: func(*http.Request) (http.Header, error) { panic("checker") }}},
		{name: "panic of Accept", method: "recorder", query: appQuery, result: "accept", transport: "app", noSID: true, err: errAny,
			opts: &engineio.Options{Transports: []transport.Transport{appTransport{func(*http.Request) (transport.Conn, error) { panic("accept") }}}}},
		{name: "panic of ConnInitor", method: "recorder", query: pollingQuery, result: "init", transport: "polling", err: errAny, gone: true,
			opts: &engineio.Options{ConnInitor: func(*http.Request, engineio.Conn) { panic("initor") }}},
		{name: "request ended before OPEN", method: "ended", query: pollingQuery, result: "init", rejected: "init", transport: "polling", err: errAny},
		{name: "request cancelled before OPEN", method: "cancelled", query: pollingQuery, result: "init", rejected: "init", transport: "polling", err: errAny},
		{name: "request ended before OPEN of a slow checker", method: "timeout", query: pollingQuery, result: "init", rejected: "init", transport: "polling", err: errAny,
			opts: &engineio.Options{RequestChecker: func(r *http.Request) (http.Header, error) { <-r.Context().Done(); return nil, nil }}},
		{name: "panic of the ID generator", method: "recorder", query: pollingQuery, result: "init", transport: "polling", noSID: true, err: errAny,
			opts: &engineio.Options{SessionIDGenerator: panickyIDs{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := engineio.Options{}
			if tc.opts != nil {
				opts = *tc.opts
			}
			var log hookLog
			opts.Hooks = log.hooks()
			f := newGuardFixture(t, &opts)
			switch tc.method {
			case "timeout": // the server of net/http has answered, and its handler goes on
				w := httptest.NewRecorder()
				http.TimeoutHandler(f.srv, 10*time.Millisecond, "late").ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/?"+tc.query, nil))
				assert.Equal(t, http.StatusServiceUnavailable, w.Code)
			case "recorder", "ended", "cancelled":
				r := httptest.NewRequest(http.MethodGet, "/?"+tc.query, nil)
				switch tc.method {
				case "ended":
					ctx, cancel := context.WithDeadline(t.Context(), time.Unix(1, 0))
					defer cancel()
					r = r.WithContext(ctx)
				case "cancelled":
					ctx, cancel := context.WithCancel(t.Context())
					cancel()
					r = r.WithContext(ctx)
				}
				if tc.transport == "websocket" {
					setHandshakeHeaders(r)
				}
				func() {
					defer func() { _ = recover() }()
					f.srv.ServeHTTP(httptest.NewRecorder(), r)
				}()
			case http.MethodPost, "plain GET":
				method := http.MethodPost
				if tc.method != method {
					method = http.MethodGet
				}
				request(t, method, f.url+"/?"+tc.query, "", nil)
			default:
				if tc.transport != "websocket" {
					request(t, http.MethodGet, f.url+"/?"+tc.query, "", nil)
				} else if _, err := f.dial(t, "", nil); err != nil {
					t.Fatal(err)
				}
			}

			end := log.wait(t, "HandshakeEnd", 1)[0]
			assert.Equal(t, tc.result, end.result)
			assert.Equal(t, tc.transport, end.s.Transport)
			assert.Equal(t, tc.noSID, end.s.SID == "", "SID %q", end.s.SID)
			assert.NotEmpty(t, end.s.RemoteAddr)
			assert.GreaterOrEqual(t, end.d, time.Duration(0)) // a clock can be coarse
			switch {
			case tc.err == errAny:
				assert.Error(t, end.err)
			case tc.err != nil:
				assert.ErrorIs(t, end.err, tc.err)
			default:
				assert.NoError(t, end.err)
			}
			if tc.result == "ok" {
				conn, err := f.srv.Accept()
				require.NoError(t, err)
				require.NoError(t, conn.Close())
			}
			require.NoError(t, f.srv.Close())
			var rejected []string
			for _, c := range log.find("RequestRejected") {
				rejected = append(rejected, c.result)
				assert.Equal(t, end.op, c.op, "the context of HandshakeStart")
				assert.Equal(t, end.err, c.err)
			}
			if tc.rejected == "" {
				assert.Empty(t, rejected)
			} else {
				assert.Equal(t, []string{tc.rejected}, rejected)
			}
			if tc.rejected != "" || tc.gone {
				require.Zero(t, f.srv.Count())
			}
			opened := 0
			if tc.result == "ok" {
				opened = 1
			}
			assert.Len(t, log.find("SessionOpen"), opened)
			assert.Len(t, log.wait(t, "SessionClose", opened), opened)
			log.requirePaired(t)
		})
	}

	t.Run("requests that open no session", func(t *testing.T) {
		var log hookLog
		f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks()})
		request(t, http.MethodOptions, f.url+"/?EIO=4&transport=polling", "", nil)
		require.Empty(t, log.find())
		request(t, http.MethodGet, f.url+"/?EIO=4&transport=polling&sid=none", "", nil)
		request(t, http.MethodGet, f.url+"/?EIO=3&transport=polling&sid=none", "", nil)
		require.Len(t, log.find(), 2)
		for i, reason := range []string{"unknown sid", "bad eio"} {
			require.Equal(t, "RequestRejected "+reason, log.find()[i].name+" "+log.find()[i].result)
		}
	})

	t.Run("server closed during the handshake", func(t *testing.T) {
		var log hookLog
		var f *guardFixture
		f = newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), RequestChecker: func(*http.Request) (http.Header, error) {
			return nil, f.srv.Close()
		}})
		request(t, http.MethodGet, f.url+"/?EIO=4&transport=polling", "", nil)
		require.Equal(t, "server shutting down", log.wait(t, "SessionClose", 1)[0].result)
		require.Equal(t, "ok", log.find("HandshakeEnd")[0].result)
		log.requirePaired(t)
	})

	// On websocket OPEN does not wait for ConnInitor, so the session can be open when that panics.
	// It ends then.
	t.Run("panic of ConnInitor on websocket", func(t *testing.T) {
		var log hookLog
		srv := engineio.NewServer(&engineio.Options{Hooks: log.hooks(), Logger: slog.New(slog.DiscardHandler),
			ConnInitor: func(*http.Request, engineio.Conn) { log.wait(t, "SessionOpen", 1); panic("initor") }})
		defer func() { _ = srv.Close() }()
		local, remote := net.Pipe()
		go func() { _, _ = io.Copy(io.Discard, remote) }()
		r := httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=websocket", nil)
		setHandshakeHeaders(r)
		require.Panics(t, func() { srv.ServeHTTP(hijackable{httptest.NewRecorder(), local}, r) })
		closed := log.wait(t, "SessionClose", 1)[0]
		require.Equal(t, "transport error", closed.result)
		require.ErrorContains(t, closed.err, "panic in application code")
		require.Zero(t, srv.Count())
		require.Len(t, log.find("HandshakeEnd"), 1)
		log.requirePaired(t)
	})

	// HandshakeEnd and PongReceived tell how long it took.
	t.Run("durations", func(t *testing.T) {
		const slow = 20 * time.Millisecond
		var log hookLog
		f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), PingInterval: time.Millisecond,
			RequestChecker: func(*http.Request) (http.Header, error) { time.Sleep(slow); return nil, nil }})
		ws, err := f.dial(t, "", nil)
		require.NoError(t, err)
		conn := f.accept(t)
		go readMessages(conn, nil)
		require.GreaterOrEqual(t, log.find("HandshakeEnd")[0].d, slow/2)
		pt, _ := readPacket(t, ws)
		require.Equal(t, packet.OPEN, pt)
		pt, _ = readPacket(t, ws)
		require.Equal(t, packet.PING, pt)
		time.Sleep(slow)
		writePacket(t, ws, packet.PONG, "")
		require.GreaterOrEqual(t, log.wait(t, "PongReceived", 1)[0].d, slow/2)
	})

	// The second session takes the place of the first one in the server; both are open until
	// they are closed.
	t.Run("replaced session", func(t *testing.T) {
		var log hookLog
		f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), SessionIDGenerator: sameIDs{}})
		var conns []engineio.Conn
		for range 2 {
			_, err := f.dial(t, "", nil) // the address of a new TCP connection
			require.NoError(t, err)
			conns = append(conns, f.accept(t))
		}
		require.Len(t, log.find("SessionOpen"), 2)
		for _, conn := range conns {
			require.NoError(t, conn.Close())
		}
		require.Len(t, log.find("SessionClose"), 2)
		log.requirePaired(t)
	})
}

// errAny stands for an error without a value to match.
var errAny = errors.New("any error")

func setHandshakeHeaders(r *http.Request) {
	r.Header.Set("Connection", "Upgrade")
	r.Header.Set("Upgrade", "websocket")
	r.Header.Set("Sec-WebSocket-Version", "13")
	r.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
}

// request sends a request on a connection of its own and returns the status and the body.
func request(t testing.TB, method, url, body string, header http.Header) (int, string) {
	t.Helper()
	r, err := http.NewRequest(method, url, strings.NewReader(body))
	require.NoError(t, err)
	r.Header.Set("Content-Type", "text/plain; charset=UTF-8")
	for k, v := range header {
		r.Header[k] = v
	}
	r.Close = true
	resp, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	got, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(got)
}

// TestSessionGaugeAcrossUpgrade: SessionOpen, a successful UpgradeEnd and SessionClose keep a
// gauge of the open sessions by transport, which is never negative and ends at zero. An upgrade
// has one start and one end with its result, whatever ends it.
func TestSessionGaugeAcrossUpgrade(t *testing.T) {
	type env struct {
		f    *guardFixture
		conn engineio.Conn
		log  *hookLog
	}
	dial := func(t *testing.T, e env) transport.Conn {
		ws, err := e.f.dial(t, e.conn.ID(), nil)
		require.NoError(t, err)
		return ws
	}
	for _, tc := range []struct {
		name   string
		opts   engineio.Options
		run    func(t *testing.T, e env)
		result string // of the only upgrade
		err    error  // that its error matches
		closed string // the reason of the close
	}{
		{name: "ok", result: "ok", closed: "forced close", run: func(t *testing.T, e env) {
			upgradeTo(t, dial(t, e), e.conn)
		}},
		{name: "timeout", opts: engineio.Options{UpgradeTimeout: 20 * time.Millisecond}, result: "timeout", err: os.ErrDeadlineExceeded, closed: "forced close",
			run: func(t *testing.T, e env) { dial(t, e) }},
		{name: "rejected", result: "rejected", closed: "forced close", run: func(t *testing.T, e env) {
			_, err := e.f.dial(t, e.conn.ID(), http.Header{"Origin": {"http://elsewhere"}})
			require.Error(t, err)
		}},
		{name: "closed", result: "closed", closed: "forced close", run: func(t *testing.T, e env) {
			sendProbe(t, dial(t, e))
			require.NoError(t, e.conn.Close())
		}},
		{name: "lost connection", result: "error", err: errAny, closed: "forced close", run: func(t *testing.T, e env) {
			require.NoError(t, dial(t, e).Close())
		}},
		{name: "no probe", result: "error", err: errAny, closed: "forced close", run: func(t *testing.T, e env) {
			writePacket(t, dial(t, e), packet.MESSAGE, "x")
		}},
		{name: "no UPGRADE", result: "error", err: errAny, closed: "forced close", run: func(t *testing.T, e env) {
			ws := dial(t, e)
			sendProbe(t, ws)
			writePacket(t, ws, packet.MESSAGE, "x")
		}},
		{name: "closed by the client", result: "ok", closed: "transport close", run: func(t *testing.T, e env) {
			ws := dial(t, e)
			upgradeTo(t, ws, e.conn)
			writePacket(t, ws, packet.CLOSE, "")
			_, _, err := e.conn.NextReader()
			require.Error(t, err)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var log hookLog
			opts := tc.opts
			opts.Hooks = log.hooks()
			e := env{newGuardFixture(t, &opts), nil, &log}
			e.conn = e.f.openPolling(t)
			require.Equal(t, "polling", log.find("SessionOpen")[0].s.Transport)
			tc.run(t, e)
			end := log.wait(t, "UpgradeEnd", 1)[0]
			require.Equal(t, tc.result, end.result)
			require.Equal(t, "polling websocket", end.from+" "+end.to)
			if tc.result != "ok" {
				require.Equal(t, "polling", end.s.Transport)
			}
			switch {
			case tc.result == "ok":
				require.NoError(t, end.err)
			case tc.err == nil || tc.err == errAny:
				require.Error(t, end.err)
			default:
				require.ErrorIs(t, end.err, tc.err)
			}
			require.NoError(t, e.conn.Close())
			closed := log.wait(t, "SessionClose", 1)[0]
			require.Equal(t, tc.closed, closed.result)
			require.Len(t, log.find("UpgradeStart"), 1)
			log.requirePaired(t)
		})
	}

	// A request that is no upgrade has a RequestRejected only.
	t.Run("bad upgrade", func(t *testing.T) {
		var log hookLog
		f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks()})
		_, err := f.dial(t, "", nil)
		require.NoError(t, err)
		conn := f.accept(t)
		_, err = f.dial(t, conn.ID(), nil)
		require.Error(t, err)
		require.Equal(t, "bad upgrade", log.find("RequestRejected")[0].result)
		require.Empty(t, log.find("UpgradeStart"))
	})

	// A panic of the transport in Accept, which net/http recovers, ends the upgrade and gives
	// the reservation back.
	t.Run("panic of Accept", func(t *testing.T) {
		var log hookLog
		srv := engineio.NewServer(&engineio.Options{Hooks: log.hooks(), Logger: slog.New(slog.DiscardHandler), Transports: []transport.Transport{
			polling.Default, appTransport{func(*http.Request) (transport.Conn, error) { panic("accept") }},
		}})
		defer func() { _ = srv.Close() }()
		get := func(query string) {
			defer func() { _ = recover() }()
			srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&"+query, nil))
		}
		get("transport=polling")
		conn, err := srv.Accept()
		require.NoError(t, err)
		for range 2 {
			get("transport=app&sid=" + conn.ID())
		}
		ends := log.find("UpgradeEnd")
		require.Len(t, ends, 2, "the second request finds the upgrade free")
		require.Equal(t, "rejected", ends[0].result)
		require.NoError(t, conn.Close())
		log.requirePaired(t)
	})

	// So does a panic of UpgradeStart, which has no end then.
	t.Run("panic of UpgradeStart", func(t *testing.T) {
		var log hookLog
		var panicked bool
		log.on = func(c hookCall) {
			if c.name == "UpgradeStart" && !panicked {
				panicked = true
				panic("hook")
			}
		}
		srv := engineio.NewServer(&engineio.Options{Hooks: log.hooks(), Logger: slog.New(slog.DiscardHandler), Transports: []transport.Transport{
			polling.Default, appTransport{func(*http.Request) (transport.Conn, error) { return newAppConn(nil), nil }},
		}})
		defer func() { _ = srv.Close() }()
		get := func(query string) {
			defer func() { _ = recover() }()
			srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&"+query, nil))
		}
		get("transport=polling")
		conn, err := srv.Accept()
		require.NoError(t, err)
		get("transport=app&sid=" + conn.ID())
		require.Empty(t, log.find("UpgradeEnd"))
		get("transport=app&sid=" + conn.ID())
		require.Len(t, log.find("UpgradeStart"), 2, "the second request finds the upgrade free")
		require.NoError(t, conn.Close())
		require.Equal(t, "closed", log.wait(t, "UpgradeEnd", 1)[0].result)
		log.wait(t, "SessionClose", 1)
	})

	// Sessions are closed at any moment of their open and upgrade, by both sides.
	t.Run("race with close", func(t *testing.T) {
		var log hookLog
		inited := make(chan engineio.Conn, 64)
		f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), ConnInitor: func(_ *http.Request, c engineio.Conn) { inited <- c }})
		var wg sync.WaitGroup
		for i := range 60 {
			wg.Go(func() {
				resp, err := http.Get(f.url + "/?EIO=4&transport=polling")
				if !assert.NoError(t, err) {
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				conn := <-inited
				var closing sync.WaitGroup
				closing.Go(func() {
					time.Sleep(time.Duration(i%6) * 200 * time.Microsecond) // spreads the closes over the upgrade
					_ = conn.Close()
				})
				if ws, err := f.dial(t, conn.ID(), nil); err == nil {
					_ = send(ws, packet.PING, "probe")
					_ = send(ws, packet.UPGRADE, "")
				}
				closing.Wait()
			})
		}
		go func() {
			for {
				if _, err := f.srv.Accept(); err != nil {
					return
				}
			}
		}()
		wg.Wait()
		require.Eventually(t, func() bool {
			return len(log.find("SessionOpen")) == len(log.find("SessionClose")) && len(log.find("UpgradeStart")) == len(log.find("UpgradeEnd")) &&
				len(log.find("HandshakeEnd")) == 60
		}, 5*time.Second, time.Millisecond)
		log.requirePaired(t)
	})
}

func send(c transport.Conn, pt packet.Type, data string) error {
	w, err := c.NextWriter(frame.String, pt)
	if err != nil {
		return err
	}
	if _, err = io.WriteString(w, data); err != nil {
		return err
	}
	return w.Close()
}

// TestChainHooksOrder: start hooks run from left to right, each with the context of the one
// before, all others from right to left; nil hooks and fields are skipped.
func TestChainHooksOrder(t *testing.T) {
	var got []string
	recording := func(name string) *engineio.Hooks {
		add := func(ctx context.Context, hook string) {
			got = append(got, fmt.Sprintf("%s %s %v", hook, name, ctx.Value(opKey("path"))))
		}
		start := func(ctx context.Context, hook string) context.Context {
			add(ctx, hook)
			return context.WithValue(ctx, opKey("path"), fmt.Sprint(ctx.Value(opKey("path")), name))
		}
		return &engineio.Hooks{
			HandshakeStart: func(ctx context.Context, _ *http.Request) context.Context { return start(ctx, "HandshakeStart") },
			HandshakeEnd: func(ctx context.Context, _ engineio.SessionInfo, _ engineio.HandshakeResult) {
				add(ctx, "HandshakeEnd")
			},
			RequestRejected: func(ctx context.Context, _ *http.Request, _ string, _ error) { add(ctx, "RequestRejected") },
			SessionOpen:     func(ctx context.Context, _ engineio.SessionInfo) context.Context { return start(ctx, "SessionOpen") },
			SessionClose: func(ctx context.Context, _ engineio.SessionInfo, _ engineio.CloseReason, _ error, _ time.Duration) {
				add(ctx, "SessionClose")
			},
			UpgradeStart: func(ctx context.Context, _ engineio.SessionInfo, _, _ string) context.Context {
				return start(ctx, "UpgradeStart")
			},
			UpgradeEnd:   func(ctx context.Context, _ engineio.SessionInfo, _, _ string, _ error) { add(ctx, "UpgradeEnd") },
			PacketRead:   func(ctx context.Context, _ engineio.SessionInfo, _ engineio.PacketInfo) { add(ctx, "PacketRead") },
			PacketWrite:  func(ctx context.Context, _ engineio.SessionInfo, _ engineio.PacketInfo) { add(ctx, "PacketWrite") },
			PingSent:     func(ctx context.Context, _ engineio.SessionInfo) { add(ctx, "PingSent") },
			PongReceived: func(ctx context.Context, _ engineio.SessionInfo, _ time.Duration) { add(ctx, "PongReceived") },
		}
	}
	a, b, c := recording("a"), recording("b"), recording("c")
	chained := engineio.ChainHooks(nil, a, &engineio.Hooks{}, b, nil, c)
	a.PingSent = nil // no effect on chained

	ctx, r, s := context.WithValue(t.Context(), opKey("path"), "-"), httptest.NewRequest(http.MethodGet, "/", nil), engineio.SessionInfo{}
	starts := map[string]func() context.Context{
		"HandshakeStart": func() context.Context { return chained.HandshakeStart(ctx, r) },
		"SessionOpen":    func() context.Context { return chained.SessionOpen(ctx, s) },
		"UpgradeStart":   func() context.Context { return chained.UpgradeStart(ctx, s, "", "") },
	}
	for name, call := range starts {
		got = nil
		require.Equal(t, "-abc", call().Value(opKey("path")), name)
		require.Equal(t, []string{name + " a -", name + " b -a", name + " c -ab"}, got)
	}
	for name, call := range map[string]func(){
		"HandshakeEnd":    func() { chained.HandshakeEnd(ctx, s, engineio.HandshakeResult{}) },
		"RequestRejected": func() { chained.RequestRejected(ctx, r, "", nil) },
		"SessionClose":    func() { chained.SessionClose(ctx, s, "", nil, 0) },
		"UpgradeEnd":      func() { chained.UpgradeEnd(ctx, s, "", "", nil) },
		"PacketRead":      func() { chained.PacketRead(ctx, s, engineio.PacketInfo{}) },
		"PacketWrite":     func() { chained.PacketWrite(ctx, s, engineio.PacketInfo{}) },
		"PingSent":        func() { chained.PingSent(ctx, s) },
		"PongReceived":    func() { chained.PongReceived(ctx, s, 0) },
	} {
		got = nil
		call()
		require.Equal(t, []string{name + " c -", name + " b -", name + " a -"}, got)
	}

	require.Nil(t, engineio.ChainHooks())
	require.Nil(t, engineio.ChainHooks(nil, &engineio.Hooks{}))
	require.Nil(t, engineio.ChainHooks(&engineio.Hooks{PingSent: b.PingSent}).PongReceived)
}

// packets returns the calls of PacketRead or PacketWrite as "type frame bytes transport".
func packets(calls []hookCall) (out []string) {
	for _, c := range calls {
		ft := "text"
		if c.p.Frame == frame.Binary {
			ft = "binary"
		}
		out = append(out, fmt.Sprintf("%v %s %d %s", c.p.Type, ft, c.p.Bytes, c.s.Transport))
	}
	return out
}

// TestPacketHooks: PacketRead and PacketWrite fire for every packet, batches and control packets
// included, on both transports and across an upgrade, with the size of the payload without the
// type and before base64.
func TestPacketHooks(t *testing.T) {
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), PingInterval: time.Hour})
	conn := f.openPolling(t)
	read := func() {
		_, r, err := conn.NextReader()
		require.NoError(t, err)
		require.NoError(t, r.Close())
	}
	pollURL := f.url + "/?EIO=4&transport=polling&sid=" + conn.ID()

	// A body of a text, a binary, an empty message and a NOOP. A binary of 5 bytes is 8 in base64.
	go request(t, http.MethodPost, pollURL, "4h\u00e9llo\x1ebAQIDBAU=\x1e4\x1e6\x1e4last", nil)
	for range 4 {
		read()
	}
	require.Equal(t, []string{"message text 6 polling", "message binary 5 polling", "message text 0 polling", "noop text 0 polling", "message text 4 polling"},
		packets(log.find("PacketRead")))

	written := make(chan error, 1)
	go func() {
		n, err := conn.(engineio.BatchWriter).WriteBatch(func() []payload.Packet {
			return []payload.Packet{
				{Frame: frame.String, Type: packet.MESSAGE, Data: []byte("one")},
				{Frame: frame.Binary, Type: packet.MESSAGE, Data: []byte{1, 2, 3, 4}},
			}
		})
		if n != 2 && err == nil {
			err = fmt.Errorf("%d written", n)
		}
		written <- err
	}()
	_, body := request(t, http.MethodGet, pollURL, "", nil)
	require.Equal(t, "4one\x1ebAQIDBA==", body)
	require.NoError(t, <-written)
	writes := log.wait(t, "PacketWrite", 3)
	require.Equal(t, "open", writes[0].p.Type.String())
	require.Greater(t, writes[0].p.Bytes, 50, "the JSON of the handshake")
	require.Equal(t, []string{"message text 3 polling", "message binary 4 polling"}, packets(writes[1:]))

	ws, err := f.dial(t, conn.ID(), nil)
	require.NoError(t, err)
	upgradeTo(t, ws, conn)
	log.wait(t, "UpgradeEnd", 1)
	require.Equal(t, []string{"ping text 5 websocket", "upgrade text 0 websocket"}, packets(log.find("PacketRead")[5:]))
	require.Contains(t, packets(log.wait(t, "PacketWrite", 4)[3:]), "pong text 5 websocket")

	n := len(log.find("PacketWrite"))
	go func() { _ = send(ws, packet.MESSAGE, "over websocket") }()
	read()
	w, err := conn.NextWriter(frame.Binary)
	require.NoError(t, err)
	_, _ = w.Write(make([]byte, 7))
	require.NoError(t, w.Close())
	require.Equal(t, []string{"message text 14 websocket"}, packets(log.find("PacketRead")[7:]))
	require.Contains(t, packets(log.find("PacketWrite")[n:]), "message binary 7 websocket")
	for _, c := range log.find() {
		require.Empty(t, c.p.Preview)
	}

	// A message that the transport refuses is no packet.
	n = len(log.find("PacketWrite"))
	w, err = conn.NextWriter(frame.String)
	require.NoError(t, err)
	_, _ = w.Write([]byte{0xff})
	require.Error(t, w.Close())
	require.Len(t, log.find("PacketWrite"), n)
}

// TestPacketHooksLastPoll: the CLOSE that answers a poll waiting when the session ends is a
// packet too.
func TestPacketHooksLastPoll(t *testing.T) {
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks()})
	conn := f.openPolling(t)
	batched := make(chan struct{})
	go func() { // returns once the poll waits
		_, _ = conn.(engineio.BatchWriter).WriteBatch(func() []payload.Packet { close(batched); return nil })
	}()
	go func() { <-batched; _ = conn.Close() }()
	_, body := request(t, http.MethodGet, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), "", nil)
	require.Equal(t, "1", body)
	require.Equal(t, []string{"close text 0 polling"}, packets(log.wait(t, "PacketWrite", 2)[1:]))
}

// TestAppTransportPackets: a session on a transport of the application has the packet hooks too.
func TestAppTransportPackets(t *testing.T) {
	var log hookLog
	opts := &engineio.Options{
		Hooks:               log.hooks(),
		PayloadPreviewBytes: 4,
		PayloadRedactor:     func(p engineio.PacketPayload) []byte { return p.Payload },
		Transports:          []transport.Transport{wrapped{websocket.Default}},
	}
	f := newGuardFixture(t, opts)
	ws, err := f.dial(t, "", nil)
	require.NoError(t, err)
	conn := f.accept(t)
	require.NoError(t, writeText(conn, "hello"))
	require.NoError(t, send(ws, packet.MESSAGE, "from the client"))
	_, r, err := conn.NextReader()
	require.NoError(t, err)
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, "from the client", string(got))
	writes, reads := log.find("PacketWrite"), log.find("PacketRead")
	require.Equal(t, []string{"message text 5 websocket"}, packets(writes[1:]))
	require.Equal(t, "hell", string(writes[1].p.Preview))
	require.Equal(t, []string{"message text 15 websocket"}, packets(reads))
	require.Equal(t, "from", string(reads[0].p.Preview))

	require.Error(t, writeText(conn, "\xff"), "the transport refuses it")
	require.Len(t, log.find("PacketWrite"), 2)
}

// wrapped is the websocket transport with its connections in a type of the application.
type wrapped struct{ *websocket.Transport }

func (w wrapped) Accept(rw http.ResponseWriter, r *http.Request) (transport.Conn, error) {
	c, err := w.Transport.Accept(rw, r)
	if err != nil {
		return nil, err
	}
	return wrappedConn{c}, nil
}

type wrappedConn struct{ transport.Conn }

func (c wrappedConn) NextReader() (frame.Type, packet.Type, io.ReadCloser, error) {
	ft, pt, r, err := c.Conn.NextReader()
	if err != nil {
		return 0, 0, nil, err
	}
	return ft, pt, io.NopCloser(struct{ io.Reader }{r}), nil
}

func writeText(conn engineio.Conn, text string) error {
	w, err := conn.NextWriter(frame.String)
	if err != nil {
		return err
	}
	if _, err = io.WriteString(w, text); err != nil {
		return err
	}
	return w.Close()
}
