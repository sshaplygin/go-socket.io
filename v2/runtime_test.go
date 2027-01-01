package socketio

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

const waitFor = 5 * time.Second

// inline are the records that the server writes without a hook, and that of WriteBufferFull.
var inline = []string{
	"socketio: unhandled error", "socketio: handler error", "socketio: packet dropped", "socketio: session close failed",
}

// records is a slog.Handler that keeps the inline records as text.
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
	r.mu.Lock()
	message, watcher := r.message, r.watcher
	r.mu.Unlock()
	if watcher != nil && rec.Message == message {
		watcher()
	}
	if !slices.Contains(inline, rec.Message) {
		return nil
	}
	line := rec.Level.String() + " " + rec.Message
	rec.Attrs(func(a slog.Attr) bool {
		if a.Key != "sid" {
			line += fmt.Sprintf(" %s=%v", a.Key, a.Value)
		}
		return true
	})
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lines = append(r.lines, line)
	return nil
}

func (r *records) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string{}, r.lines...)
}

// fixture is a server behind an HTTP server. Its cleanup closes both and requires that no
// goroutine of the library that started during the test remains.
type fixture struct {
	t   testing.TB
	srv *Server
	url string
	log *records
}

func start(t testing.TB, opts Options, wrap ...func(http.Handler) http.Handler) *fixture {
	t.Helper()
	return serve(t, opts, nil, wrap...)
}

// startGated starts a server whose writes to its connections wait while the gate is shut.
// They have no other time bound, so a test does not depend on the size of a buffer of the
// connection or on the speed of the machine.
func startGated(t testing.TB, opts Options) (*fixture, *gate) {
	t.Helper()
	g := &gate{}
	g.shut()()
	opts.Engine.WriteTimeout = time.Hour
	return serve(t, opts, g), g
}

func serve(t testing.TB, opts Options, g *gate, wrap ...func(http.Handler) http.Handler) *fixture {
	t.Helper()
	// All of them, because one that the fixture did not start can be outside the library now and
	// inside it at the end: the read loop of a peer of another fixture, between two packets.
	before := goroutines()
	f := &fixture{t: t, log: &records{}}
	if opts.Logger == nil {
		opts.Logger = slog.New(f.log)
	}
	srv, err := NewServer(opts)
	require.NoError(t, err)
	f.srv = srv
	var h http.Handler = srv
	for _, w := range wrap {
		h = w(h)
	}
	ts := httptest.NewUnstartedServer(h)
	if g != nil {
		ts.Listener = gatedListener{ts.Listener, g}
	}
	ts.Start()
	f.url = ts.URL + "/socket.io/"
	t.Cleanup(func() {
		// Close has no time bound: a fault that makes it wait for ever is a failure of this test.
		closed := make(chan error, 1)
		go func() { closed <- srv.Close() }()
		require.NoError(t, receive(t, closed))
		ts.CloseClientConnections()
		ts.Close()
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
	return f
}

// gate holds the writes of the server while it is shut and counts the bytes that the server
// has read.
type gate struct {
	open atomic.Pointer[chan struct{}] // closed while the gate is open
	next atomic.Pointer[heldWrite]
	read atomic.Int64
}

func (g *gate) shut() (reopen func()) {
	c := make(chan struct{})
	g.open.Store(&c)
	return sync.OnceFunc(func() { close(c) })
}

// heldWrite is one write that has reached the connection and has not returned to the server.
type heldWrite struct {
	err     error         // of the write, which then sends nothing
	reached chan struct{} // closed when the write has sent its bytes, or has failed
	release chan struct{}
}

// hold holds the next write of the server, on whichever connection, after its bytes have left,
// so that the client can read them and answer. With an err the write sends nothing and fails.
func (g *gate) hold(t testing.TB, err error) (reached <-chan struct{}, release func()) {
	h := &heldWrite{err, make(chan struct{}), make(chan struct{})}
	g.next.Store(h)
	release = sync.OnceFunc(func() { close(h.release) })
	t.Cleanup(release)
	return h.reached, release
}

type gatedListener struct {
	net.Listener
	g *gate
}

func (l gatedListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	return gatedConn{conn, l.g}, err
}

type gatedConn struct {
	net.Conn
	g *gate
}

func (c gatedConn) Write(b []byte) (int, error) {
	<-*c.g.open.Load()
	h := c.g.next.Swap(nil)
	if h == nil {
		return c.Conn.Write(b)
	}
	n, err := 0, h.err
	if err == nil {
		n, err = c.Conn.Write(b)
	}
	close(h.reached)
	<-h.release
	return n, err
}

func (c gatedConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.g.read.Add(int64(n))
	return n, err
}

func (f *fixture) namespace(name string) *Namespace {
	f.t.Helper()
	n, err := f.srv.Namespace(context.Background(), name)
	require.NoError(f.t, err)
	return n
}

// session returns the open session called sid.
func (f *fixture) session(sid string) *session {
	f.t.Helper()
	f.srv.mu.Lock()
	defer f.srv.mu.Unlock()
	for ses := range f.srv.sessions {
		if ses.conn.ID() == sid {
			return ses
		}
	}
	f.t.Fatalf("no session %s", sid)
	return nil
}

// socket returns the socket of a namespace of ses.
func (f *fixture) socket(ses *session, nsp string) *Socket {
	f.t.Helper()
	ses.mu.Lock()
	defer ses.mu.Unlock()
	require.Contains(f.t, ses.sockets, nsp)
	return ses.sockets[nsp]
}

// endedFor waits for the end of s and requires its reason, and that the adapter forgot it.
func (f *fixture) endedFor(s *Socket, reason string) {
	f.t.Helper()
	receive(f.t, s.Context().Done())
	s.mu.Lock()
	defer s.mu.Unlock()
	require.True(f.t, s.ended)
	require.Equal(f.t, reason, s.reason)
	if a, ok := s.nsp.adapter.(*memoryAdapter); ok {
		require.Nil(f.t, a.SocketRooms(s.id), "rooms of a socket that has ended")
	}
}

// peer is a client that speaks packets, so a test sees exactly what is on the wire.
type peer struct {
	t       testing.TB
	conn    engineio.Conn
	packets chan parser.Packet // closed when the connection ends
	wmu     sync.Mutex
}

// dial opens a session. A nil transport is websocket.
func (f *fixture) dial(tr transport.Transport) *peer {
	f.t.Helper()
	if tr == nil {
		tr = &websocket.Transport{}
	}
	d := client.Dialer{Transports: []transport.Transport{tr}}
	conn, err := d.Dial(f.url, http.Header{"X-Test": {"yes"}})
	require.NoError(f.t, err)
	p := &peer{t: f.t, conn: conn, packets: make(chan parser.Packet, 4096)}
	read := make(chan struct{})
	f.t.Cleanup(func() {
		_ = conn.Close()
		<-read
	})
	go func() {
		defer close(read)
		p.read()
	}()
	return p
}

func (p *peer) read() {
	defer close(p.packets)
	asm, _ := parser.NewAssembler(parser.Limits{MaxEventBytes: 16 << 20})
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
		feed := asm.Text
		if ft == frame.Binary {
			feed = asm.Binary
		}
		if pkt, ok, err := feed(b); err == nil && ok {
			p.packets <- pkt
		}
	}
}

// send sends an envelope and its attachments. A session that the server has closed
// meanwhile is no failure here: the test sees it in next.
func (p *peer) send(text string, attachments ...string) {
	p.t.Helper()
	p.wmu.Lock()
	defer p.wmu.Unlock()
	p.frame(frame.String, text)
	for _, a := range attachments {
		p.frame(frame.Binary, a)
	}
}

func (p *peer) frame(ft frame.Type, data string) {
	w, err := p.conn.NextWriter(ft)
	if err != nil {
		return
	}
	_, _ = io.WriteString(w, data)
	_ = w.Close()
}

// next returns the next packet as its wire text, with attachments appended as "+bytes", or
// "closed".
func (p *peer) next() string {
	p.t.Helper()
	select {
	case pkt, ok := <-p.packets:
		return p.text(pkt, ok)
	case <-time.After(waitFor):
		p.t.Fatal("no packet from the server")
		return ""
	}
}

// text returns what next returns for a value received from packets.
func (p *peer) text(pkt parser.Packet, ok bool) string {
	p.t.Helper()
	if !ok {
		return "closed"
	}
	text, bin, err := parser.Encode(pkt, parser.Limits{MaxEventBytes: 16 << 20})
	require.NoError(p.t, err)
	for _, b := range bin {
		text = append(append(text, '+'), b...)
	}
	return string(text)
}

// connect joins nsp and returns its socket.
func (f *fixture) connect(p *peer, nsp string) *Socket {
	f.t.Helper()
	prefix := "0"
	if nsp != "/" {
		prefix += nsp + ","
	}
	p.send(prefix)
	id := ackedID(f.t, prefix, p.next())
	s := f.socket(f.session(p.conn.ID()), nsp)
	require.Equal(f.t, id, s.ID())
	return s
}

// ackedID returns the socket ID of the CONNECT ack text.
func ackedID(t testing.TB, prefix, text string) SocketID {
	t.Helper()
	data, ok := strings.CutPrefix(text, prefix)
	require.True(t, ok, text)
	var body struct{ SID SocketID }
	require.NoError(t, json.Unmarshal([]byte(data), &body), text)
	require.Len(t, body.SID, 20)
	return body.SID
}

func receive[T any](t testing.TB, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitFor):
		t.Fatal("timed out")
		panic("unreachable")
	}
}

// poller is a polling client that polls only when it is told to.
type poller struct {
	t   testing.TB
	url string
	sid string
}

func (f *fixture) poller() *poller {
	f.t.Helper()
	p := &poller{t: f.t, url: f.url + "?EIO=4&transport=polling"}
	var open struct{ SID string }
	require.NoError(f.t, json.Unmarshal([]byte(p.raw()[0][1:]), &open))
	p.sid = open.SID
	p.url += "&sid=" + open.SID
	return p
}

// get sends one GET and returns the status and the body of the response.
func (p *poller) get() (int, string) {
	p.t.Helper()
	resp, err := http.Get(p.url)
	require.NoError(p.t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(p.t, err)
	require.NoError(p.t, resp.Body.Close())
	return resp.StatusCode, string(body)
}

// poll returns the Engine.IO packets of the next response, except a PING, which can come
// before any other packet on a slow machine. It answers a PING, and polls again when the
// response has nothing else.
func (p *poller) poll() []string {
	p.t.Helper()
	for {
		packets := p.raw()
		others := slices.DeleteFunc(slices.Clone(packets), func(packet string) bool { return packet == "2" })
		if len(others) < len(packets) {
			require.Equal(p.t, http.StatusOK, p.post("3"))
		}
		if len(others) > 0 {
			return others
		}
	}
}

// raw returns the Engine.IO packets of the response to one GET.
func (p *poller) raw() []string {
	p.t.Helper()
	status, body := p.get()
	require.Equal(p.t, http.StatusOK, status, body)
	return strings.Split(body, "\x1e")
}

// post sends Engine.IO packets and returns the status.
func (p *poller) post(packets ...string) int {
	p.t.Helper()
	resp, err := http.Post(p.url, "text/plain;charset=UTF-8", strings.NewReader(strings.Join(packets, "\x1e")))
	require.NoError(p.t, err)
	require.NoError(p.t, resp.Body.Close())
	return resp.StatusCode
}

// connectPoller joins "/" and waits until the CONNECT ack no longer counts in the queue.
func (f *fixture) connectPoller() (*poller, *Socket) {
	f.t.Helper()
	p := f.poller()
	return p, f.join(p)
}

func (f *fixture) join(p *poller) *Socket {
	f.t.Helper()
	require.Equal(f.t, http.StatusOK, p.post("40"))
	ackedID(f.t, "40", p.poll()[0])
	ses := f.session(p.sid)
	f.queued(ses, 0)
	return f.socket(ses, "/")
}

// queued waits until n groups count in the queue of ses.
func (f *fixture) queued(ses *session, n int) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		ses.out.mu.Lock()
		defer ses.out.mu.Unlock()
		return ses.out.count == n
	}, waitFor, time.Millisecond)
}

// lock takes a lock of the server and returns the function that releases it. The cleanup calls
// it too, before that of the fixture, so a wait that fails under the lock hangs nothing.
func (f *fixture) lock(mu *sync.Mutex) (unlock func()) {
	mu.Lock()
	unlock = sync.OnceFunc(mu.Unlock)
	f.t.Cleanup(unlock)
	return unlock
}

// waitStack waits for a goroutine that runs all the functions.
func (f *fixture) waitStack(functions ...string) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		for _, stack := range moduleGoroutines() {
			found := 0
			for _, name := range functions {
				if strings.Contains(stack, name) {
					found++
				}
			}
			if found == len(functions) {
				return true
			}
		}
		return false
	}, waitFor, time.Millisecond)
}

// writing waits until the writer of ses has taken a message, with n more queued behind it.
func (f *fixture) writing(ses *session, n int) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		ses.out.mu.Lock()
		defer ses.out.mu.Unlock()
		return len(ses.out.groups) == n && ses.out.count == n+1
	}, waitFor, time.Millisecond)
}

// returned waits until nothing counts in the queue of ses, which has written everything or has
// ended.
func (f *fixture) returned(ses *session) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		ses.out.mu.Lock()
		defer ses.out.mu.Unlock()
		return len(ses.out.groups) == 0 && [3]int{ses.out.count, ses.out.kept, ses.out.bytes} == [3]int{}
	}, waitFor, time.Millisecond, "messages, reservations or bytes still count")
}

func event(data string, attachments ...[]byte) parser.Packet {
	return parser.Packet{Type: parser.Event, Data: []byte(data), Attachments: attachments}
}

// overTransports runs a test on websocket and on polling, with a new transport each time.
func overTransports(t *testing.T, test func(t *testing.T, tr transport.Transport)) {
	t.Run("websocket", func(t *testing.T) { test(t, &websocket.Transport{}) })
	t.Run("polling", func(t *testing.T) { test(t, &polling.Transport{}) })
}

// watchedAdapter is a memory adapter that reports the calls of DelAll and Close.
type watchedAdapter struct {
	*memoryAdapter
	delAll  func()       // before the membership is removed
	closing func() error // nil error by default
}

func (a *watchedAdapter) DelAll(sid SocketID) {
	if a.delAll != nil {
		a.delAll()
	}
	a.memoryAdapter.DelAll(sid)
}

func (a *watchedAdapter) Close() error {
	if a.closing != nil {
		return a.closing()
	}
	return nil
}

func (a *watchedAdapter) factory(_ context.Context, n *Namespace) (Adapter, error) {
	return &watchedAdapter{newMemoryAdapter(n.LocalSockets()), a.delAll, a.closing}, nil
}

// panicBound is the time in which the processes of requirePanics have to end. Only a hang reaches it.
const panicBound = time.Minute

// requirePanics runs the test t again for each case, in a process of its own whose environment has the case
// in variable. Each process has to end with the panic that cases names for it, and to print none of
// unwanted. All run at the same time, whatever -parallel is, so that all that hang need one bound together.
// One whose parent is gone ends by itself soon after the bound.
func requirePanics(t *testing.T, variable string, cases map[string]string, unwanted ...string) {
	t.Helper()
	type result struct {
		out       string
		err, late error
	}
	ctx, cancel := context.WithTimeout(bg, panicBound)
	defer cancel()
	results := make(map[string]chan result, len(cases))
	for name := range cases {
		done := make(chan result, 1)
		results[name] = done
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+t.Name()+"$", "-test.timeout="+(panicBound+10*time.Second).String())
		// With GOTRACEBACK=crash of the caller the process would not end with status 2.
		cmd.Env = append(os.Environ(), "GOTRACEBACK=single", variable+"="+name)
		go func() {
			out, err := cmd.CombinedOutput()
			done <- result{string(out), err, ctx.Err()}
		}()
	}
	for name, message := range cases {
		r := <-results[name]
		t.Run(name, func(t *testing.T) {
			require.NoError(t, r.late, "the process went on: %s", r.out)
			var exit *exec.ExitError
			require.ErrorAs(t, r.err, &exit, "%s", r.out)
			require.Equal(t, 2, exit.ExitCode(), "%s", r.out)
			require.Contains(t, r.out, "panic: "+message)
			for _, text := range unwanted {
				require.NotContains(t, r.out, text)
			}
		})
	}
}
