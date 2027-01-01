package client

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	engineclient "github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

const waitFor = 10 * time.Second

var bg = context.Background()

// The reasons, as OnDisconnect gets them.
const (
	clientDisconnect = socketio.DisconnectReasonClientDisconnect
	serverDisconnect = socketio.DisconnectReasonServerDisconnect
	transportClose   = socketio.DisconnectReasonTransportClose
	parseError       = socketio.DisconnectReasonParseError
)

// records is a slog.Handler that keeps the records of the client layer as text.
type records struct {
	mu      sync.Mutex
	lines   []string
	message string // of the records of any layer that call watcher
	watcher func()
}

func (r *records) watch(message string, f func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.message, r.watcher = message, f
}

func (r *records) Enabled(context.Context, slog.Level) bool { return true }
func (r *records) WithAttrs([]slog.Attr) slog.Handler       { return r }
func (r *records) WithGroup(string) slog.Handler            { return r }

func (r *records) Handle(_ context.Context, rec slog.Record) error {
	if strings.HasPrefix(rec.Message, "socketio: ") {
		line := rec.Level.String() + " " + rec.Message
		rec.Attrs(func(a slog.Attr) bool {
			if a.Key != "sid" {
				line += fmt.Sprintf(" %s=%v", a.Key, a.Value)
			}
			return true
		})
		r.mu.Lock()
		r.lines = append(r.lines, line)
		r.mu.Unlock()
	}
	r.mu.Lock()
	message, watcher := r.message, r.watcher
	r.mu.Unlock()
	if watcher != nil && rec.Message == message {
		watcher()
	}
	return nil
}

func (r *records) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string{}, r.lines...)
}

// noLeak requires at the end of the test that no goroutine of the library that started in it
// remains.
func noLeak(t *testing.T) {
	t.Helper()
	before := goroutines()
	t.Cleanup(func() {
		for deadline := time.Now().Add(waitFor); ; time.Sleep(5 * time.Millisecond) {
			var left []string
			for id, stack := range moduleGoroutines() {
				if _, ok := before[id]; !ok {
					left = append(left, stack)
				}
			}
			if len(left) == 0 {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("goroutines remain: %v", left)
				return
			}
		}
	})
}

// fixture is a client of an Engine.IO server whose sessions the test plays, so it decides what the
// client gets and sees what is on the wire.
type fixture struct {
	t     *testing.T
	cl    *Client
	log   *records
	url   string
	peers chan *peer
}

// start returns a client, without a call of Connect. A nil transport is websocket. A test has one
// fixture at most, because noLeak would take the goroutines of another one for its own.
func start(t *testing.T, tr transport.Transport, engine engineio.Options, opts ...Option) *fixture {
	t.Helper()
	noLeak(t)
	engine.Logger = slog.New(slog.DiscardHandler)
	srv := engineio.NewServer(&engine)
	ts := httptest.NewServer(srv)
	f := &fixture{t: t, log: &records{}, url: ts.URL, peers: make(chan *peer, 64)}
	accepted := make(chan struct{})
	var sessions []engineio.Conn // which the server leaves to who has accepted them
	go func() {
		defer close(accepted)
		for {
			conn, err := srv.Accept()
			if err != nil {
				return
			}
			sessions = append(sessions, conn)
			p := &peer{t: t, conn: conn, got: make(chan string, 4096), over: make(chan struct{})}
			go p.read()
			f.peers <- p
		}
	}()
	if tr == nil {
		tr = websocket.Default
	}
	cl, err := New(ts.URL, append([]Option{WithTransports(tr), WithLogger(slog.New(f.log))}, opts...)...)
	require.NoError(t, err)
	f.cl = cl
	t.Cleanup(func() {
		require.NoError(t, cl.Close())
		require.NoError(t, srv.Close())
		<-accepted
		for _, conn := range sessions {
			_ = conn.Close()
		}
		ts.CloseClientConnections()
		ts.Close()
	})
	return f
}

// peer is a session on the server.
type peer struct {
	t    *testing.T
	conn engineio.Conn
	got  chan string   // closed at the end of the session
	over chan struct{} // closed with got, for who does not take the packets
}

func (p *peer) read() {
	defer close(p.over)
	defer close(p.got)
	assembler, _ := parser.NewAssembler(parser.Limits{MaxEventBytes: 16 << 20})
	for {
		ft, r, err := p.conn.NextReader()
		if err != nil {
			return
		}
		b, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil {
			return
		}
		feed := assembler.Text
		if ft == frame.Binary {
			feed = assembler.Binary
		}
		if got, ok, err := feed(b); err == nil && ok {
			text, files, _ := parser.Encode(got, parser.Limits{MaxEventBytes: 16 << 20})
			for _, b := range files {
				text = append(append(text, '+'), b...)
			}
			p.got <- string(text)
		}
	}
}

// next returns the next packet of the client, its attachments behind "+", or "closed".
func (p *peer) next() string {
	p.t.Helper()
	select {
	case text, ok := <-p.got:
		if !ok {
			return "closed"
		}
		return text
	case <-time.After(waitFor):
		p.t.Fatal("no packet of the client")
		return ""
	}
}

// send sends an envelope and its attachments.
func (p *peer) send(text string, files ...string) {
	p.t.Helper()
	p.message(frame.String, text)
	for _, b := range files {
		p.message(frame.Binary, b)
	}
}

func (p *peer) message(ft frame.Type, data string) {
	p.t.Helper()
	require.NoError(p.t, p.write(ft, data))
}

// last sends a message to which the client can answer with the end of the session. Over polling
// the client has the message before the write returns, and a write does not wait for its result
// once the session has ended: it may fail, but only for that end. That the client has the message
// is for the test to see from what the client does.
func (p *peer) last(ft frame.Type, data string) {
	p.t.Helper()
	err := p.write(ft, data)
	if err == nil {
		return
	}
	select {
	case <-p.over:
	case <-time.After(waitFor):
		require.NoError(p.t, err, "in an open session")
	}
}

// ends is send for a packet to which the client can answer with the end of the session.
func (p *peer) ends(text string) {
	p.t.Helper()
	p.last(frame.String, text)
}

func (p *peer) write(ft frame.Type, data string) error {
	w, err := p.conn.NextWriter(ft)
	if err != nil {
		return err
	}
	if _, err = io.WriteString(w, data); err != nil {
		return err
	}
	return w.Close()
}

// dialed starts a Connect and returns the session that it opens, whose CONNECT is read, and the
// channel of its result.
func (f *fixture) dialed() (*peer, chan error) {
	f.t.Helper()
	result := make(chan error, 1)
	go func() { result <- f.cl.Connect(bg) }()
	p := receive(f.t, f.peers)
	require.Equal(f.t, "0", p.next())
	return p, result
}

// join connects the client, whose OnConnect can end the connection at once.
func (f *fixture) join(id string) *peer {
	f.t.Helper()
	p, result := f.dialed()
	p.ends(`0{"sid":"` + id + `"}`)
	require.NoError(f.t, receive(f.t, result))
	return p
}

// connect connects the client.
func (f *fixture) connect(id string) *peer {
	f.t.Helper()
	p := f.join(id)
	require.Equal(f.t, socketio.SocketID(id), f.cl.ID())
	return p
}

// synced returns once the reader of the client has handled everything that p has sent. The next
// packet that the client sends is the request for that.
func (f *fixture) synced(p *peer) {
	f.t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := f.cl.RequestAck(bg, event(`["sync"]`))
		done <- err
	}()
	text := p.next()
	id, ok := strings.CutSuffix(text, `["sync"]`)
	require.True(f.t, ok, text)
	p.send("3" + id[1:] + "[]")
	require.NoError(f.t, receive(f.t, done))
}

// ended requires that the client has ended.
func (f *fixture) ended() {
	f.t.Helper()
	require.False(f.t, f.cl.Connected())
	require.Empty(f.t, f.cl.ID())
	require.ErrorIs(f.t, f.cl.SendPacket(bg, event(`["late"]`)), socketio.ErrSocketClosed)
	_, err := f.cl.RequestAck(bg, event(`["late"]`))
	require.ErrorIs(f.t, err, socketio.ErrSocketClosed)
	require.Empty(f.t, f.peers, "nobody dials again")
	f.cl.mu.Lock()
	defer f.cl.mu.Unlock()
	require.Nil(f.t, f.cl.link, "nobody is about to")
}

// logged waits for the records of the client layer.
func (f *fixture) logged(want ...string) {
	f.t.Helper()
	require.Equal(f.t, want, f.records(len(want)))
}

// records waits for n records of the client layer and returns all there are. The record of the end
// of a session follows that end: OnDisconnect and the peer can be before it.
func (f *fixture) records(n int) []string {
	f.t.Helper()
	require.Eventually(f.t, func() bool { return len(f.log.all()) >= n }, waitFor, time.Millisecond)
	return f.log.all()
}

// calls collects the callbacks of a client and its events, as text, in order.
type calls chan string

// watch registers callbacks and a handler for "e", which do nothing but report.
func (f *fixture) watch() calls {
	c := make(calls, 4096)
	f.cl.OnConnect(func(context.Context, *Client) error { c <- "connect"; return nil })
	f.cl.OnDisconnect(func(_ context.Context, _ *Client, reason string) { c <- "disconnect: " + reason })
	f.cl.OnError(func(_ context.Context, _ *Client, err error) { c <- "error: " + err.Error() })
	f.handle("e", func(ctx context.Context, _ socketio.Endpoint, e socketio.RawEvent) error {
		text := "event"
		for _, v := range e.Args.Values {
			text += " " + string(v)
		}
		if ctx.Err() != nil {
			text += " done"
		}
		c <- text
		return nil
	})
	return c
}

func (f *fixture) handle(name string, h socketio.ClientRawHandler) {
	f.t.Helper()
	require.NoError(f.t, f.cl.RegisterEvent(name, h))
}

func (c calls) expect(t *testing.T, want ...string) {
	t.Helper()
	for _, w := range want {
		require.Equal(t, w, receive(t, c))
	}
}

// rested waits until the worker of the client has nothing left to do and requires that it has made
// no further call.
func (f *fixture) rested(c calls) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		f.cl.mu.Lock()
		defer f.cl.mu.Unlock()
		return !f.cl.base.working
	}, waitFor, time.Millisecond)
	select {
	case call := <-c:
		f.t.Fatalf("another call: %s", call)
	default:
	}
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitFor):
		t.Fatal("timed out")
		panic("unreachable")
	}
}

func event(data string, files ...[]byte) parser.Packet {
	return parser.Packet{Type: parser.Event, Data: []byte(data), Attachments: files}
}

// overTransports runs a test on websocket and on polling.
func overTransports(t *testing.T, test func(t *testing.T, tr transport.Transport)) {
	t.Run("websocket", func(t *testing.T) { test(t, &websocket.Transport{}) })
	t.Run("polling", func(t *testing.T) { test(t, &polling.Transport{}) })
}

// serve starts a Socket.IO server of this module and returns it with its address and the number of
// its Engine.IO handshakes.
func serve(t *testing.T, opts socketio.Options) (*socketio.Server, string, *atomic.Int64) {
	t.Helper()
	noLeak(t)
	handshakes := new(atomic.Int64)
	opts.Logger = slog.New(slog.DiscardHandler)
	srv, err := socketio.NewServer(opts)
	require.NoError(t, err)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("sid") == "" {
			handshakes.Add(1)
		}
		srv.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		require.NoError(t, srv.Close())
		ts.CloseClientConnections()
		ts.Close()
	})
	return srv, ts.URL, handshakes
}

// dialer returns a client of the server at url, which the end of the test closes.
func dialer(t *testing.T, url string, tr transport.Transport, opts ...Option) *Client {
	t.Helper()
	cl, err := New(url, append([]Option{WithTransports(tr), WithLogger(slog.New(slog.DiscardHandler))}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cl.Close()) })
	return cl
}

// gated is a transport whose client writes no message while the gate is shut.
type gated struct {
	transport.Transport
	open  atomic.Pointer[chan struct{}] // closed while the gate is open
	reads atomic.Int64                  // calls of NextReader
	late  bool                          // the gate is behind the write: the peer has the message, the writer waits
}

func (g *gated) shut() (reopen func()) {
	c := make(chan struct{})
	g.open.Store(&c)
	return sync.OnceFunc(func() { close(c) })
}

// waitRead waits until the reader has begun n reads, so it has handled every message before.
func (g *gated) waitRead(t *testing.T, n int64) {
	t.Helper()
	require.Eventually(t, func() bool { return g.reads.Load() >= n }, waitFor, time.Millisecond)
}

func (g *gated) Dial(u *url.URL, header http.Header) (transport.Conn, error) {
	conn, err := g.Transport.Dial(u, header)
	if err != nil {
		return nil, err
	}
	c := &gatedConn{Conn: conn, g: g, closed: make(chan struct{})}
	if o, ok := conn.(engineclient.Opener); ok { // polling
		return struct {
			*gatedConn
			engineclient.Opener
		}{c, o}, nil
	}
	return c, nil
}

type gatedConn struct {
	transport.Conn
	g      *gated
	once   sync.Once
	closed chan struct{}
}

func (c *gatedConn) NextReader() (frame.Type, packet.Type, io.ReadCloser, error) {
	c.g.reads.Add(1)
	return c.Conn.NextReader()
}

func (c *gatedConn) NextWriter(ft frame.Type, pt packet.Type) (io.WriteCloser, error) {
	if c.g.late {
		w, err := c.Conn.NextWriter(ft, pt)
		if err != nil {
			return nil, err
		}
		return lateWriter{w, c}, nil
	}
	select {
	case <-*c.g.open.Load():
		return c.Conn.NextWriter(ft, pt)
	case <-c.closed:
		return nil, io.ErrClosedPipe
	}
}

func (c *gatedConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// lateWriter returns from Close, which has sent the message, when the gate is open.
type lateWriter struct {
	io.WriteCloser
	c *gatedConn
}

func (w lateWriter) Close() error {
	err := w.WriteCloser.Close()
	select {
	case <-*w.c.g.open.Load():
	case <-w.c.closed:
	}
	return err
}

// hooked is a context whose Err is code of the test.
type hooked struct {
	context.Context
	err func() error
}

func (c hooked) Err() error { return c.err() }
