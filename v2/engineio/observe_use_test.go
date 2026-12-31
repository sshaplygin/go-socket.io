package engineio_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// live runs a client through the life of a session: open on polling, a message and a batch in
// both directions, an upgrade, a PING on websocket, a refused request and the close. As a correct
// client it answers each PING, and it polls no more once it has the answer to its probe. It
// ignores the errors, because a hook can end the session at any moment, and returns when
// everything it started has ended.
func (f *guardFixture) live(t *testing.T, inited <-chan engineio.Conn) {
	var wg sync.WaitGroup
	defer wg.Wait()
	var conn engineio.Conn
	resp, err := http.Get(f.url + "/?EIO=4&transport=polling")
	require.NoError(t, err)
	_ = resp.Body.Close()
	select {
	case conn = <-inited:
	case <-time.After(5 * time.Second):
		t.Fatal("no session")
	}
	defer func() { _ = conn.Close() }()
	pollURL := f.url + "/?EIO=4&transport=polling&sid=" + conn.ID()

	read := make(chan struct{}, 64)
	wg.Go(func() { readMessages(conn, read) })
	wait := func(n int) {
		for range n {
			select {
			case <-read:
			case <-time.After(5 * time.Second):
				t.Errorf("a message was not read")
				return
			}
		}
	}
	stopPolls := f.poll(t, conn)
	defer stopPolls()
	wg.Go(func() { _ = writeText(conn, "to the client") })
	wg.Go(func() { f.post(t, pollURL, "4one\x1e4two") })
	wait(2)

	ws, err := f.dial(t, conn.ID(), nil)
	if err != nil {
		return
	}
	if err := send(ws, packet.PING, "probe"); err != nil {
		return
	}
	if pt, err := nextType(ws, 5*time.Second); err != nil || pt != packet.PONG {
		return
	}
	stopPolls()
	_ = send(ws, packet.UPGRADE, "")
	for {
		pt, err := nextType(ws, 5*time.Second)
		if err != nil {
			return
		}
		if pt == packet.PING {
			break
		}
	}
	request(t, http.MethodGet, pollURL, "", nil) // refused after the upgrade
	_ = send(ws, packet.PONG, "")
	_ = send(ws, packet.MESSAGE, "last")
	wait(1)
}

// readMessages reads the messages of conn until it fails, closes conn then, and tells each message to
// read, which it closes at the end; nil means that nobody asks.
func readMessages(conn engineio.Conn, read chan<- struct{}) {
	if read != nil {
		defer close(read)
	}
	for {
		_, r, err := conn.NextReader()
		if err != nil {
			_ = conn.Close()
			return
		}
		_ = r.Close()
		if read != nil {
			read <- struct{}{}
		}
	}
}

// post sends body once the POST before it has been answered, as a client does.
func (f *guardFixture) post(t *testing.T, url, body string) {
	f.posting.Lock()
	defer f.posting.Unlock()
	request(t, http.MethodPost, url, body, nil)
}

// poll polls the session of conn and answers its PINGs until it ends or the caller calls stop,
// which returns when no request is left. That needs an answer to the last poll: from the close of
// the session or, during an upgrade, a NOOP.
func (f *guardFixture) poll(t *testing.T, conn engineio.Conn) (stop func()) {
	var stopped atomic.Bool
	done := make(chan struct{})
	u := f.url + "/?EIO=4&transport=polling&sid=" + conn.ID()
	go func() {
		defer close(done)
		for !stopped.Load() {
			status, body := request(t, http.MethodGet, u, "", nil)
			if status != http.StatusOK {
				return
			}
			for p := range strings.SplitSeq(body, "\x1e") {
				if p == "2" {
					f.post(t, u, "3")
				}
			}
		}
	}()
	return func() { stopped.Store(true); <-done }
}

// TestHooksUseSession: every hook can close its session and the server, and all but those of the
// packets and of the heartbeat can write to the session, SessionClose too when such a hook has
// closed it: every other call goes on, every operation ends once and no goroutine stays.
func TestHooksUseSession(t *testing.T) {
	points := []string{
		"HandshakeStart", "HandshakeEnd", "SessionOpen", "SessionClose", "UpgradeStart", "UpgradeEnd", "PingSent", "PongReceived",
		"RequestRejected", "PacketRead message", "PacketRead ping", "PacketRead upgrade", "PacketRead pong",
		"PacketWrite open", "PacketWrite message", "PacketWrite pong", "PacketWrite noop", "PacketWrite ping",
	}
	for _, action := range []string{"write", "close the session", "close the server"} {
		for _, point := range points {
			if action == "write" && strings.HasPrefix(point, "P") {
				continue
			}
			t.Run(action+" in "+point, func(t *testing.T) {
				t.Parallel()
				var f *guardFixture
				inited, forHook := make(chan engineio.Conn, 1), make(chan engineio.Conn, 1)
				var once sync.Once
				var opened atomic.Pointer[engineio.Conn]
				log := hookLog{}
				log.on = func(c hookCall) {
					if conn := opened.Load(); c.name == "SessionClose" && conn != nil {
						_ = writeText(*conn, "too late")
					}
					name := c.name
					if strings.HasPrefix(name, "Packet") {
						name += " " + c.p.Type.String()
					}
					if name != point {
						return
					}
					once.Do(func() {
						if action == "close the server" || point == "HandshakeStart" {
							_ = f.srv.Close()
							return
						}
						conn := <-forHook // ConnInitor runs on another goroutine
						if action == "write" {
							_ = writeText(conn, "from the hook")
						} else {
							_ = conn.Close()
						}
					})
				}
				f = &guardFixture{rec: logtest.NewRecorder()}
				f.srv = engineio.NewServer(&engineio.Options{
					Hooks: log.hooks(), Logger: slog.New(f.rec), PingInterval: 300 * time.Millisecond,
					ConnInitor: func(_ *http.Request, c engineio.Conn) { opened.Store(&c); inited <- c; forHook <- c },
				})
				ts := httptest.NewServer(f.srv)
				defer ts.Close()
				f.url = ts.URL
				done := make(chan struct{})
				go func() {
					defer close(done)
					f.live(t, inited)
				}()
				select {
				case <-done:
				case <-time.After(20 * time.Second):
					t.Fatal("the session does not go on")
				}
				require.NoError(t, f.srv.Close())
				require.Eventually(t, func() bool {
					return len(log.find("HandshakeEnd")) == 1 && len(log.find("SessionOpen")) == len(log.find("SessionClose")) &&
						len(log.find("UpgradeStart")) == len(log.find("UpgradeEnd"))
				}, 5*time.Second, time.Millisecond)
				log.requirePaired(t)
				if action == "write" && point != "HandshakeStart" {
					require.NotEmpty(t, log.find("PongReceived"), "the session has not lived to its end")
					require.Equal(t, "ok", log.find("UpgradeEnd")[0].result)
				}
			})
		}
	}
}

// TestLoggingHooks: a server writes the records of docs/OBSERVABILITY.md through LoggingHooks,
// with their levels and keys, and writes each once.
func TestLoggingHooks(t *testing.T) {
	inited := make(chan engineio.Conn, 1)
	f := newGuardFixture(t, &engineio.Options{PingInterval: 50 * time.Millisecond, ConnInitor: func(_ *http.Request, c engineio.Conn) { inited <- c }})
	f.live(t, inited)
	request(t, http.MethodGet, f.url+"/?EIO=3&transport=polling", "", nil)
	request(t, http.MethodGet, f.url+"/?EIO=4&transport=polling&sid=none", "", nil)
	f.rec.Wait(t, "engineio: session close")

	keys := func(m map[string]string) string {
		var out []string
		for _, k := range []string{"sid", "transport", "remote_addr", "from", "to", "dir", "pkt_type", "frame", "bytes", "payload", "reason", "result", "duration", "rtt", "err"} {
			if _, ok := m[k]; ok {
				out = append(out, k)
			}
		}
		require.Len(t, m, len(out)+2, "other keys in %v", m)
		return strings.Join(out, " ")
	}
	const debug, trace, warn = "DEBUG", "DEBUG-4", "WARN"
	for _, want := range []struct{ msg, level, keys string }{
		{"engineio: handshake start", trace, "transport remote_addr"},
		{"engineio: handshake end", trace, "sid transport remote_addr result duration"},
		{"engineio: session open", debug, "sid transport remote_addr"},
		{"engineio: session close", debug, "sid transport reason duration"},
		{"engineio: upgrade start", debug, "sid from to"},
		{"engineio: upgrade end", debug, "sid from to"},
		{"engineio: packet", trace, "sid dir pkt_type frame bytes"},
		{"engineio: ping", trace, "sid"},
		{"engineio: pong", trace, "sid rtt"},
	} {
		got := f.rec.Wait(t, want.msg)[0]
		require.Equal(t, want.level, got["level"], want.msg)
		require.Equal(t, want.keys, keys(got), want.msg)
	}
	for _, msg := range []string{"session open", "session close", "upgrade start", "upgrade end"} {
		require.Len(t, f.rec.Find("engineio: "+msg), 1, "once: %s", msg)
	}
	levels := map[string]string{}
	for _, m := range f.rec.Find("engineio: request rejected") {
		levels[m["reason"]] = m["level"]
		if m["reason"] == "bad eio" {
			require.Equal(t, "transport remote_addr reason", keys(m))
		}
	}
	require.Equal(t, warn, levels["bad eio"])
	require.Equal(t, debug, levels["unknown sid"])
	pattern := regexp.MustCompile(`^engineio: [a-z][a-z0-9 ]*$`)
	for _, m := range f.rec.Find("") {
		require.Regexp(t, pattern, m["msg"])
		keys(m)
	}
}

// TestLoggingHooksRejected: every reason of RequestRejected has the level of
// docs/OBSERVABILITY.md, and LoggingHooks passes its logger through logger.Wrap.
func TestLoggingHooksRejected(t *testing.T) {
	rec := logtest.NewRecorder()
	h := engineio.LoggingHooks(slog.New(rec))
	r := httptest.NewRequest(http.MethodGet, "/?transport=polling&sid=abc", nil)
	for reason, level := range map[string]string{
		engineio.RejectBadEIO: "WARN", engineio.RejectBadTransport: "WARN", engineio.RejectChecker: "WARN",
		engineio.RejectBadHandshakeMethod: "WARN", engineio.RejectAccept: "WARN", engineio.RejectNoHijacker: "WARN",
		engineio.RejectInit: "WARN", engineio.RejectBadUpgrade: "WARN", engineio.RejectBadMethod: "WARN", engineio.RejectFlush: "WARN",
		engineio.RejectUnknownSID: "DEBUG", engineio.RejectFlushAgain: "DEBUG", engineio.RejectContentType: "DEBUG",
		engineio.RejectTooLarge: "DEBUG", engineio.RejectPost: "DEBUG", engineio.RejectServerClosed: "DEBUG",
	} {
		h.RequestRejected(t.Context(), r, reason, errors.New(strings.Repeat("e", 2000)))
		all := rec.Find("engineio: request rejected")
		got := all[len(all)-1]
		require.Equal(t, level+" "+reason+" polling abc", got["level"]+" "+got["reason"]+" "+got["transport"]+" "+got["sid"])
		require.Len(t, got["err"], 1024)
	}
}

// TestRejectedPosts: a request that the polling connection of a session refuses has a
// RequestRejected with its reason.
func TestRejectedPosts(t *testing.T) {
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), MaxPayload: 200})
	conn := f.openPolling(t)
	u := f.url + "/?EIO=4&transport=polling&sid=" + conn.ID()
	const plain = "text/plain; charset=UTF-8"
	for _, tc := range []struct {
		method, body, contentType, reason string
	}{
		{http.MethodPut, "", plain, "bad method"},
		{http.MethodPost, "4x", "application/octet-stream", "content type"},
		{http.MethodPost, strings.Repeat("4", 201), plain, "too large"},
		{"chunked", strings.Repeat("4", 201), plain, "too large"},
		{http.MethodPost, "9", plain, "post"},
		{http.MethodPost, "4x", plain, "unknown sid"}, // the malformed body has ended the session
	} {
		n := len(log.find("RequestRejected"))
		if tc.method == "chunked" { // a length that is not announced
			resp, err := http.Post(u, tc.contentType, struct{ io.Reader }{strings.NewReader(tc.body)})
			require.NoError(t, err)
			_ = resp.Body.Close()
			require.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
		} else {
			status, _ := request(t, tc.method, u, tc.body, http.Header{"Content-Type": {tc.contentType}})
			require.NotEqual(t, http.StatusOK, status)
		}
		got := log.wait(t, "RequestRejected", n+1)
		require.Len(t, got, n+1)
		require.Equal(t, tc.reason, got[n].result)
		require.Nil(t, got[n].op, "not a handshake")
	}
	require.Len(t, log.find("HandshakeStart"), 1)
}

// TestRejectedPoll: so does a poll that overlaps another one.
func TestRejectedPoll(t *testing.T) {
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks()})
	conn := f.openPolling(t)
	u := f.url + "/?EIO=4&transport=polling&sid=" + conn.ID()
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { request(t, http.MethodGet, u, "", nil) })
	}
	wg.Wait()
	got := log.find("RequestRejected")
	require.Len(t, got, 1)
	require.Equal(t, "flush", got[0].result)
	require.Error(t, got[0].err)
}

// contextHandler keeps the value of a context key with each message.
type contextHandler struct {
	*logtest.Recorder
	key any
	mu  *sync.Mutex
	got map[string][]any
}

func (h contextHandler) Handle(ctx context.Context, r slog.Record) error {
	h.mu.Lock()
	h.got[r.Message] = append(h.got[r.Message], ctx.Value(h.key))
	h.mu.Unlock()
	return h.Recorder.Handle(ctx, r)
}
func (h contextHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

// TestRecordContext: every record of a server has the context of what it reports: that of the
// request, with what a middleware and HandshakeStart put into it, that of the session, or that
// of the upgrade. The contexts of a session are never done.
func TestRecordContext(t *testing.T) {
	h := contextHandler{logtest.NewRecorder(), opKey("trace"), new(sync.Mutex), map[string][]any{}}
	with := func(ctx context.Context, name string) context.Context {
		if ctx.Value(opKey("trace")) == nil {
			panic("no trace before " + name)
		}
		return context.WithValue(ctx, opKey("trace"), name)
	}
	var mu sync.Mutex
	var done []string
	alive := func(ctx context.Context, name string) {
		if ctx.Err() != nil || ctx.Done() != nil {
			mu.Lock()
			done = append(done, name)
			mu.Unlock()
		}
	}
	hooks := &engineio.Hooks{
		HandshakeStart: func(ctx context.Context, _ *http.Request) context.Context { return with(ctx, "handshake") },
		SessionOpen: func(ctx context.Context, _ engineio.SessionInfo) context.Context {
			alive(ctx, "open")
			ctx, cancel := context.WithCancel(with(ctx, "session"))
			cancel() // the session goes on without it
			return ctx
		},
		SessionClose: func(ctx context.Context, _ engineio.SessionInfo, _ engineio.CloseReason, _ error, _ time.Duration) {
			alive(ctx, "close")
		},
		UpgradeStart: func(ctx context.Context, _ engineio.SessionInfo, _, _ string) context.Context {
			alive(ctx, "upgrade")
			return with(ctx, "upgrade")
		},
	}
	inited := make(chan engineio.Conn, 1)
	srv := engineio.NewServer(&engineio.Options{
		Hooks: hooks, Logger: slog.New(h), PingInterval: 50 * time.Millisecond,
		ConnInitor: func(_ *http.Request, c engineio.Conn) { inited <- c },
	})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srv.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), opKey("trace"), "request")))
	}))
	defer ts.Close()
	f := &guardFixture{srv: srv, url: ts.URL, rec: h.Recorder}
	f.live(t, inited)
	conn, err := srv.Accept()
	require.NoError(t, err)
	require.Equal(t, "session", conn.(engineio.Lifecycle).LifetimeContext().Value(opKey("trace")))
	request(t, http.MethodGet, ts.URL+"/?EIO=4&transport=polling&sid=none", "", nil)

	// Failures: a bad content type and a lost upgrade.
	resp, err := http.Get(ts.URL + "/?EIO=4&transport=polling")
	require.NoError(t, err)
	_ = resp.Body.Close()
	other := <-inited
	defer func() { _ = other.Close() }()
	resp, err = http.Get(ts.URL + "/?EIO=4&transport=polling")
	require.NoError(t, err)
	_ = resp.Body.Close()
	third := <-inited
	defer func() { _ = third.Close() }()
	request(t, http.MethodPost, ts.URL+"/?EIO=4&transport=polling&sid="+other.ID(), "4x", http.Header{"Content-Type": {"application/octet-stream"}})
	ws, err := f.dial(t, other.ID(), nil)
	require.NoError(t, err)
	require.NoError(t, ws.Close())
	h.Wait(t, "engineio: upgrade probe failed")
	otherURL := "/?EIO=4&transport=polling&sid=" + other.ID()
	wrote := make(chan error, 1)
	go func() { wrote <- writeText(other, "lost") }()
	r := httptest.NewRequest(http.MethodGet, otherURL, nil)
	srv.ServeHTTP(brokenResponse{httptest.NewRecorder()}, r.WithContext(context.WithValue(r.Context(), opKey("trace"), "request")))
	require.Error(t, <-wrote)
	request(t, http.MethodPost, ts.URL+"/?EIO=4&transport=polling&sid="+third.ID(), "9", nil)

	// A connection of the application that does not close.
	app := newAppConn(nil)
	app.closeErr = errDenied
	appSrv := engineio.NewServer(&engineio.Options{Hooks: hooks, Logger: slog.New(h),
		Transports: []transport.Transport{appTransport{func(*http.Request) (transport.Conn, error) { return app, nil }}}})
	r = httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=app", nil)
	appSrv.ServeHTTP(httptest.NewRecorder(), r.WithContext(context.WithValue(r.Context(), opKey("trace"), "request")))
	appConn, err := appSrv.Accept()
	require.NoError(t, err)
	close(app.done) // its reader fails
	_, _, err = appConn.NextReader()
	require.Error(t, err)
	require.NoError(t, srv.Close())

	h.mu.Lock()
	defer h.mu.Unlock()
	for msg, want := range map[string]string{
		"handshake start": "handshake", "handshake end": "handshake", "session open": "session", "session close": "session",
		"upgrade start": "upgrade", "upgrade end": "upgrade", "packet": "session", "ping": "session", "pong": "session",
		"request rejected": "request", "unsupported content type": "request", "upgrade probe failed": "upgrade",
		"post payload failed": "request", "poll response failed after it was started": "request", "session close failed": "session",
	} {
		require.Contains(t, h.got["engineio: "+msg], want, msg)
	}
	for msg, traces := range h.got {
		require.NotContains(t, traces, nil, "no trace in %q", msg)
	}
	require.Empty(t, done, "the context of a session can end")
}

// TestInitFailureRemovesSession: when the hooks and the records of a failed OPEN come, the
// session is closed and the server has forgotten it.
func TestInitFailureRemovesSession(t *testing.T) {
	var srv *engineio.Server
	var mu sync.Mutex
	var counts []string
	count := func(what string) {
		mu.Lock()
		defer mu.Unlock()
		counts = append(counts, fmt.Sprintf("%s %d", what, srv.Count()))
	}
	conn := newAppConn(func(packet.Type) error { return errDenied })
	conn.closeErr = errDenied
	srv = engineio.NewServer(&engineio.Options{
		Hooks: &engineio.Hooks{
			RequestRejected: func(context.Context, *http.Request, string, error) { count("rejected") },
			HandshakeEnd: func(context.Context, engineio.SessionInfo, engineio.HandshakeResult) {
				<-conn.done
				count("end")
			},
		},
		Logger:     slog.New(countingHandler{logtest.NewRecorder(), count}),
		Transports: []transport.Transport{appTransport{func(*http.Request) (transport.Conn, error) { return brokenWriter{conn}, nil }}},
	})
	defer func() { _ = srv.Close() }()
	srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=app", nil))
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(counts) == 5
	}, 5*time.Second, time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	for _, c := range counts {
		require.True(t, strings.HasSuffix(c, " 0"), "%v", counts)
	}
	require.Contains(t, counts, "engineio: close writer failed 0")
	require.Contains(t, counts, "engineio: session close failed 0")
}

// brokenResponse is a ResponseWriter whose peer has gone.
type brokenResponse struct{ *httptest.ResponseRecorder }

func (brokenResponse) Write([]byte) (int, error) { return 0, errDenied }

// brokenWriter fails the Write and the Close of its writers.
type brokenWriter struct{ *appConn }

func (c brokenWriter) NextWriter(_ frame.Type, pt packet.Type) (io.WriteCloser, error) {
	return failing{appWriter{c.appConn, pt}}, nil
}

type failing struct{ appWriter }

func (failing) Write([]byte) (int, error) { return 0, errDenied }

// countingHandler calls count for each record except those of the handshake at TRACE.
type countingHandler struct {
	*logtest.Recorder
	count func(string)
}

func (h countingHandler) Enabled(_ context.Context, l slog.Level) bool { return l > logger.LevelTrace }
func (h countingHandler) Handle(_ context.Context, r slog.Record) error {
	h.count(r.Message)
	return nil
}
func (h countingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

// TestPongsWithoutPoll: a client that sends PONGs and never polls gets no PING, so its session
// ends with a ping timeout. Meanwhile one goroutine at most waits to send a PING.
func TestPongsWithoutPoll(t *testing.T) {
	before := engineGoroutines(nil)
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), PingInterval: 20 * time.Millisecond, PingTimeout: 300 * time.Millisecond})
	conn := f.openPolling(t)
	go func() {
		for {
			if _, _, err := conn.NextReader(); err != nil {
				return
			}
		}
	}()
	pings := regexp.MustCompile(`\(\*Session\)\.ping\(`)
	for start := time.Now(); len(log.find("SessionClose")) == 0; {
		require.Less(t, time.Since(start), 20*time.Second, "the PONGs keep the session")
		_, _ = request(t, http.MethodPost, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), "3", nil)
		waiting := 0
		for _, g := range engineGoroutines(before) {
			if pings.MatchString(g) {
				waiting++
			}
		}
		require.LessOrEqual(t, waiting, 1)
	}
	require.Equal(t, "ping timeout", log.find("SessionClose")[0].result)
	require.Empty(t, log.find("PongReceived"))
	require.Empty(t, log.find("PingSent"))
}
