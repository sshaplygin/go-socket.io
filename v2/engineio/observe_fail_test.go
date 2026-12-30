package engineio_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/session"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// TestUncomparableContexts: contexts of a type that cannot be compared open a session, and their
// values reach it from a middleware, from HandshakeStart and from SessionOpen.
func TestUncomparableContexts(t *testing.T) {
	with := func(ctx context.Context, key opKey) context.Context {
		return mapContext{context.WithValue(ctx, key, true), nil}
	}
	middleware := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.ServeHTTP(w, r.WithContext(with(r.Context(), "middleware")))
		})
	}
	for name, hooks := range map[string]*engineio.Hooks{
		"no hooks":       nil,
		"HandshakeStart": {HandshakeStart: func(ctx context.Context, _ *http.Request) context.Context { return with(ctx, "HandshakeStart") }},
		"SessionOpen":    {SessionOpen: func(ctx context.Context, _ engineio.SessionInfo) context.Context { return with(ctx, "SessionOpen") }},
	} {
		t.Run(name, func(t *testing.T) {
			f := newGuardFixture(t, &engineio.Options{Hooks: hooks}, middleware)
			ctx := f.openPolling(t).(engineio.Lifecycle).LifetimeContext()
			require.Equal(t, true, ctx.Value(opKey("middleware")))
			if hooks != nil {
				require.Equal(t, true, ctx.Value(opKey(name)))
			}
		})
	}
}

// failAfter is a loopConn whose writes fail once on is set.
type failAfter struct {
	*loopConn
	on *atomic.Bool
}

func (c failAfter) Write(p []byte) (int, error) {
	if c.on.Load() {
		return 0, errDenied
	}
	return c.loopConn.Write(p)
}

// TestPacketWriteFailed: a packet that is given to the network has its PacketWrite when the write
// fails too, that of OPEN included.
func TestPacketWriteFailed(t *testing.T) {
	open := func(t *testing.T, log *hookLog, transport string, w http.ResponseWriter) (*engineio.Server, engineio.Conn) {
		srv := engineio.NewServer(&engineio.Options{Hooks: log.hooks(), Logger: slog.New(slog.DiscardHandler)})
		t.Cleanup(func() { _ = srv.Close() })
		r := httptest.NewRequest(http.MethodGet, "/?EIO=4&transport="+transport, nil)
		setHandshakeHeaders(r)
		srv.ServeHTTP(w, r)
		if log.wait(t, "HandshakeEnd", 1)[0].result != "ok" {
			return srv, nil
		}
		conn, err := srv.Accept()
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return srv, conn
	}
	t.Run("OPEN", func(t *testing.T) {
		var log hookLog
		_, conn := open(t, &log, "polling", brokenResponse{httptest.NewRecorder()})
		require.Nil(t, conn)
		require.Equal(t, packet.OPEN, log.wait(t, "PacketWrite", 1)[0].p.Type)
	})
	t.Run("polling", func(t *testing.T) {
		var log hookLog
		srv, conn := open(t, &log, "polling", httptest.NewRecorder())
		wrote := make(chan error, 1)
		go func() { wrote <- writeText(conn, "lost") }()
		srv.ServeHTTP(brokenResponse{httptest.NewRecorder()}, httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=polling&sid="+conn.ID(), nil))
		require.ErrorIs(t, <-wrote, errDenied)
		require.Equal(t, "message text 4 polling", packets(log.wait(t, "PacketWrite", 2))[1])
	})
	t.Run("websocket", func(t *testing.T) {
		var log hookLog
		on := new(atomic.Bool)
		_, conn := open(t, &log, "websocket", hijackable{httptest.NewRecorder(), failAfter{&loopConn{frame: []byte{0}}, on}})
		on.Store(true)
		require.ErrorIs(t, writeText(conn, "lost"), errDenied)
		require.Equal(t, "message text 4 websocket", packets(log.wait(t, "PacketWrite", 2))[1])
	})
}

// TestHookErrorsBounded: the errors of UpgradeEnd and SessionClose are at most 1024 bytes long too.
func TestHookErrorsBounded(t *testing.T) {
	long := fmt.Errorf("%s: %w", strings.Repeat("e", 2000), errDenied)
	var log hookLog
	fails := func(*http.Request) (transport.Conn, error) { return nil, long }
	broken := newAppConn(func(pt packet.Type) error {
		if pt == packet.MESSAGE {
			return long
		}
		return nil
	})
	srv := engineio.NewServer(&engineio.Options{Hooks: log.hooks(), Logger: slog.New(slog.DiscardHandler), Transports: []transport.Transport{
		appTransport{func(*http.Request) (transport.Conn, error) { return broken, nil }}, namedApp{appTransport{fails}, "other"},
	}})
	defer func() { _ = srv.Close() }()
	srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=app", nil))
	conn, err := srv.Accept()
	require.NoError(t, err)
	srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=other&sid="+conn.ID(), nil))
	require.ErrorIs(t, writeText(conn, "x"), errDenied)
	require.NoError(t, conn.Close())
	for _, name := range []string{"UpgradeEnd", "SessionClose"} {
		got := log.wait(t, name, 1)[0]
		require.Len(t, got.err.Error(), 1024, name)
		require.ErrorIs(t, got.err, errDenied)
	}
}

// namedApp is an appTransport with another name.
type namedApp struct {
	appTransport
	name string
}

func (n namedApp) Name() string { return n.name }

// TestFailedOpenKeepsOther: a session whose OPEN fails after another one has taken its ID does not
// remove that one from the server.
func TestFailedOpenKeepsOther(t *testing.T) {
	var log hookLog
	entered, release := make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	first.Store(true)
	srv := engineio.NewServer(&engineio.Options{Hooks: log.hooks(), Logger: slog.New(slog.DiscardHandler), SessionIDGenerator: sameIDs{},
		Transports: []transport.Transport{appTransport{func(*http.Request) (transport.Conn, error) {
			if !first.CompareAndSwap(true, false) {
				return newAppConn(nil), nil
			}
			return newAppConn(func(packet.Type) error { close(entered); <-release; return errDenied }), nil
		}}}})
	defer func() { _ = srv.Close() }()
	get := func() {
		srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=app", nil))
	}
	get()
	<-entered
	get()
	conn, err := srv.Accept()
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	close(release)
	require.Equal(t, "init", log.wait(t, "HandshakeEnd", 2)[1].result)
	require.Equal(t, 1, srv.Count())
}

// answering is a ResponseWriter that calls f before its answer.
type answering struct {
	*httptest.ResponseRecorder
	f func()
}

func (w answering) WriteHeader(status int) { w.f(); w.ResponseRecorder.WriteHeader(status) }

// TestRefusedUpgradeFreesSession: a client that has the answer to a refused upgrade can upgrade
// again at once.
func TestRefusedUpgradeFreesSession(t *testing.T) {
	var log hookLog
	srv := engineio.NewServer(&engineio.Options{Hooks: log.hooks(), Logger: slog.New(slog.DiscardHandler), Transports: []transport.Transport{
		polling.Default, appTransport{func(*http.Request) (transport.Conn, error) { return nil, errDenied }},
	}})
	defer func() { _ = srv.Close() }()
	srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=polling", nil))
	conn, err := srv.Accept()
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	free := false
	srv.ServeHTTP(answering{httptest.NewRecorder(), func() {
		if free = internal.ReserveUpgrade(conn.(*session.Session), time.Second); free {
			internal.ReleaseUpgrade(conn.(*session.Session))
		}
	}}, httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=app&sid="+conn.ID(), nil))
	require.True(t, free)
	require.Equal(t, "rejected", log.find("UpgradeEnd")[0].result)
}

// TestHooksCopied: a server keeps the hooks that it was given.
func TestHooksCopied(t *testing.T) {
	var log hookLog
	hooks := log.hooks()
	f := newGuardFixture(t, &engineio.Options{Hooks: hooks, PingInterval: time.Millisecond})
	*hooks = engineio.Hooks{}
	_, err := f.dial(t, "", nil)
	require.NoError(t, err)
	log.wait(t, "PingSent", 1)
	require.NoError(t, f.accept(t).Close())
	require.Len(t, log.find("HandshakeStart", "HandshakeEnd", "SessionOpen", "SessionClose"), 4)
	require.NotEmpty(t, log.find("PacketWrite"))
}

// appPolling is polling with its connections in a type of the application.
type appPolling struct{ *polling.Transport }

func (p appPolling) Accept(w http.ResponseWriter, r *http.Request) (transport.Conn, error) {
	c, err := p.Transport.Accept(w, r)
	if err != nil {
		return nil, err
	}
	return appPoll{c, c.(pollConn)}, nil
}

type pollConn interface {
	http.Handler
	Pause()
	Resume()
	WriteBatch(func() []payload.Packet) (int, error)
	SetUpgrading(bool)
	Closed() bool
}

type appPoll struct {
	transport.Conn
	pollConn
}

// TestAppPollingPackets: such a connection has PacketWrite for batches and for the NOOPs of an
// upgrade too.
func TestAppPollingPackets(t *testing.T) {
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), Transports: []transport.Transport{appPolling{polling.Default}, websocket.Default}})
	conn := f.openPolling(t)
	stop := f.poll(t, conn)
	n, err := conn.(engineio.BatchWriter).WriteBatch(func() []payload.Packet {
		return []payload.Packet{{Frame: frame.String, Type: packet.MESSAGE, Data: []byte("one")}, {Frame: frame.Binary, Type: packet.MESSAGE, Data: []byte{1, 2}}}
	})
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.Equal(t, []string{"message text 3 polling", "message binary 2 polling"}, packets(log.find("PacketWrite"))[1:])
	ws, err := f.dial(t, conn.ID(), nil)
	require.NoError(t, err)
	sendProbe(t, ws)
	// The connection answers a poll with a NOOP of its own when the upgrade pauses it, which nobody
	// reports. The next poll gets that of the session.
	require.Contains(t, packets(log.wait(t, "PacketWrite", 5)), "noop text 0 polling")
	stop()
	writePacket(t, ws, packet.UPGRADE, "")
	log.wait(t, "UpgradeEnd", 1)
}

// TestInitorPanicWhileOpenIsReported: a ConnInitor that panics on websocket while the PacketWrite
// of OPEN still runs ends the handshake as every other panic of it does: with init and the error
// of a panic, without a RequestRejected and without a session.
func TestInitorPanicWhileOpenIsReported(t *testing.T) {
	var log hookLog
	entered, release := make(chan struct{}), make(chan struct{})
	h := log.hooks()
	written := h.PacketWrite
	h.PacketWrite = func(ctx context.Context, s engineio.SessionInfo, p engineio.PacketInfo) {
		if p.Type == packet.OPEN {
			close(entered)
			<-release
		}
		written(ctx, s, p)
	}
	srv := engineio.NewServer(&engineio.Options{
		Hooks: h, Logger: slog.New(slog.DiscardHandler),
		ConnInitor: func(*http.Request, engineio.Conn) { <-entered; panic("initor") },
	})
	defer func() { _ = srv.Close() }()
	local, remote := net.Pipe()
	go func() { _, _ = io.Copy(io.Discard, remote) }()
	r := httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=websocket", nil)
	setHandshakeHeaders(r)
	require.Panics(t, func() { srv.ServeHTTP(hijackable{httptest.NewRecorder(), local}, r) })
	close(release)
	end := log.wait(t, "HandshakeEnd", 1)[0]
	require.Equal(t, engineio.HandshakeResultInit, end.result)
	require.EqualError(t, end.err, "panic in application code")
	require.Empty(t, log.find("SessionOpen", "RequestRejected"))
	require.Zero(t, srv.Count())
}

// failSecond is a loopConn that takes one write, the answer to the handshake, and fails the others.
type failSecond struct {
	*loopConn
	wrote *atomic.Bool
}

func (c failSecond) Write(p []byte) (int, error) {
	if c.wrote.Swap(true) {
		return 0, errDenied
	}
	return c.loopConn.Write(p)
}

// TestOpenWriteFailedOnWebsocket: an OPEN whose write fails on websocket, where no later packet
// can bring its report, has its PacketWrite, and the handshake ends with init.
func TestOpenWriteFailedOnWebsocket(t *testing.T) {
	var log hookLog
	srv := engineio.NewServer(&engineio.Options{Hooks: log.hooks(), Logger: slog.New(slog.DiscardHandler)})
	defer func() { _ = srv.Close() }()
	r := httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=websocket", nil)
	setHandshakeHeaders(r)
	srv.ServeHTTP(hijackable{httptest.NewRecorder(), failSecond{&loopConn{frame: []byte{0}}, new(atomic.Bool)}}, r)
	end := log.wait(t, "HandshakeEnd", 1)[0]
	require.Equal(t, engineio.HandshakeResultInit, end.result)
	require.ErrorIs(t, end.err, errDenied)
	written := packets(log.find("PacketWrite"))
	require.Len(t, written, 1)
	require.True(t, strings.HasPrefix(written[0], "open text "), written[0])
}

// TestClosePacketRead: a CLOSE of the client has its PacketRead, the last one of the session.
func TestClosePacketRead(t *testing.T) {
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), PingInterval: time.Hour})
	conn := f.openPolling(t)
	read := make(chan struct{})
	go readMessages(conn, read)
	go request(t, http.MethodPost, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), "6\x1e1\x1e6", nil)
	receive(t, read, "end of the reader")
	require.Equal(t, []string{"noop text 0 polling", "close text 0 polling"}, packets(log.find("PacketRead")))
}

// TestPreviewsDecidedAtOpen: whether the redactor gets the packets of a session is decided when the
// session opens. One that opened with a consumer keeps its redactor when the consumer goes, so
// that the redactor sees every packet in order; one that opened without gets none later.
func TestPreviewsDecidedAtOpen(t *testing.T) {
	for _, atOpen := range []slog.Level{logger.LevelTrace, slog.LevelInfo} {
		level := new(slog.LevelVar)
		level.Set(atOpen)
		var redacted atomic.Int32
		f := newGuardFixture(t, &engineio.Options{
			Logger:              slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: level})),
			PayloadPreviewBytes: 16,
			PayloadRedactor:     func(engineio.PacketPayload) []byte { redacted.Add(1); return nil },
		})
		_, err := f.dial(t, "", nil)
		require.NoError(t, err)
		conn := f.accept(t)
		level.Set(slog.LevelInfo + logger.LevelTrace - atOpen) // the other one
		before := redacted.Load()
		require.NoError(t, writeText(conn, "one"))
		require.NoError(t, writeText(conn, "two"))
		if atOpen == logger.LevelTrace {
			require.Equal(t, before+2, redacted.Load())
		} else {
			require.Zero(t, redacted.Load())
		}
	}
}

// TestOpenHookEndsItsGoroutine: a SessionOpen that calls runtime.Goexit, as t.FailNow does, closes
// the session, which leaves the server and has no SessionClose; an upgrade that waits for the open is
// answered.
func TestOpenHookEndsItsGoroutine(t *testing.T) {
	var log hookLog
	entered, release := make(chan string, 1), make(chan struct{})
	h := log.hooks()
	h.SessionOpen = func(_ context.Context, s engineio.SessionInfo) context.Context {
		entered <- s.SID
		<-release
		runtime.Goexit()
		return nil
	}
	f := newGuardFixture(t, &engineio.Options{Hooks: h, PingInterval: time.Hour})
	status, _ := request(t, http.MethodGet, f.url+"/?EIO=4&transport=polling", "", nil)
	require.Equal(t, http.StatusOK, status)
	sid := receive(t, entered, "SessionOpen")
	refused := make(chan error, 1)
	go func() { _, err := f.dial(t, sid, nil); refused <- err }()
	waitGoroutine(t, "the upgrade waits", func(s string) bool { return strings.Contains(s, "session.(*Session).beginStep(") })
	close(release)
	requireRefused(t, receive(t, refused, "the answer to the upgrade"), unknownSID)
	require.Eventually(t, func() bool { return f.srv.Count() == 0 }, 5*time.Second, time.Millisecond)
	require.Empty(t, log.find("SessionClose", "UpgradeStart"))
}
