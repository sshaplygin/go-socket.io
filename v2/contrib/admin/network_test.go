package admin

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	dialer "github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// network has connections in memory, so that websocket clients run in a bubble too.
type network struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

// serve returns a network with srv behind net/http.
func serve(t *testing.T, srv *socketio.Server) *network {
	n := &network{conns: make(chan net.Conn), closed: make(chan struct{})}
	h := &http.Server{Handler: srv}
	go func() { _ = h.Serve(n) }()
	t.Cleanup(func() { _ = h.Close() })
	return n
}

func (n *network) Accept() (net.Conn, error) {
	select {
	case c := <-n.conns:
		return c, nil
	case <-n.closed:
		return nil, net.ErrClosed
	}
}

func (n *network) Close() error   { n.once.Do(func() { close(n.closed) }); return nil }
func (n *network) Addr() net.Addr { return &net.TCPAddr{} }

// peer is the end of the server, which sees the address of the fixtures.
type peer struct{ net.Conn }

func (peer) RemoteAddr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 50000} }

func (n *network) websocket() *websocket.Transport {
	return &websocket.Transport{NetDial: func(string, string) (net.Conn, error) {
		near, far := net.Pipe()
		n.conns <- peer{far}
		return near, nil
	}}
}

// app is a client that keeps the messages it receives.
type app struct {
	t    *testing.T
	sid  string
	conn interface { // an engineio.Conn, or upgradedConn
		NextReader() (frame.Type, io.ReadCloser, error)
		NextWriter(frame.Type) (io.WriteCloser, error)
		Close() error
	}

	mu   sync.Mutex
	got  []string
	deaf bool // it drops what it receives
}

func (n *network) connect(t *testing.T) *app { t.Helper(); return n.connectWith(t, "", nil) }

// connectWith connects with additional query parameters and headers.
func (n *network) connectWith(t *testing.T, query string, header http.Header) *app {
	t.Helper()
	return dial(t, n.websocket(), query, header)
}

// poll connects a polling client, which upgrade can move to a websocket connection.
func (n *network) poll(t *testing.T) *app { t.Helper(); return n.pollFrom(t, 0) }

// distant is the way to a server whose answer takes the given time.
type distant struct {
	http.RoundTripper
	roundTrip time.Duration
}

func (d distant) RoundTrip(r *http.Request) (*http.Response, error) {
	time.Sleep(d.roundTrip / 2)
	resp, err := d.RoundTripper.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	body, err := io.ReadAll(resp.Body) // the handler has ended, also when it answers in parts
	_ = resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	time.Sleep(d.roundTrip / 2)
	return resp, nil
}

// pollFrom connects a polling client over a network with the given round trip.
func (n *network) pollFrom(t *testing.T, roundTrip time.Duration) *app {
	t.Helper()
	pool := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		near, far := net.Pipe()
		n.conns <- peer{far}
		return near, nil
	}}
	t.Cleanup(pool.CloseIdleConnections)
	return dial(t, &polling.Transport{Client: &http.Client{Transport: distant{pool, roundTrip}}}, "", nil)
}

func dial(t *testing.T, over transport.Transport, query string, header http.Header) *app {
	t.Helper()
	d := dialer.Dialer{Transports: []transport.Transport{over}}
	conn, err := d.Dial("http://server/socket.io/"+query, header)
	if err != nil {
		t.Fatal(err)
	}
	a := &app{t: t, sid: conn.ID(), conn: conn}
	t.Cleanup(func() { a.close() })
	a.read()
	return a
}

// read starts the goroutine that reads the connection until it ends.
func (a *app) read() {
	conn := a.conn
	go func() {
		for {
			_, r, err := conn.NextReader()
			if err != nil {
				return
			}
			text, _ := io.ReadAll(r)
			_ = r.Close()
			a.mu.Lock()
			if !a.deaf {
				a.got = append(a.got, string(text))
			}
			a.mu.Unlock()
		}
	}()
}

// upgrade moves a polling client to a websocket connection.
func (n *network) upgrade(a *app) {
	a.t.Helper()
	conn := n.probe(a.t, a.sid)
	write(a.t, conn, packet.UPGRADE, "")
	a.conn = upgradedConn{a.t, conn}
	a.read()
	synctest.Wait()
}

// upgradedConn is the websocket connection of an upgraded client.
type upgradedConn struct {
	t    *testing.T
	conn transport.Conn
}

func (c upgradedConn) NextReader() (frame.Type, io.ReadCloser, error) {
	for {
		kind, p, r, err := c.conn.NextReader()
		if err != nil || p == packet.MESSAGE {
			return kind, r, err
		}
		if p == packet.PING {
			write(c.t, c.conn, packet.PONG, "")
		}
	}
}

func (c upgradedConn) NextWriter(kind frame.Type) (io.WriteCloser, error) {
	return c.conn.NextWriter(kind, packet.MESSAGE)
}

func (c upgradedConn) Close() error { return c.conn.Close() }

// send sends one message with its attachments and waits until its work is done, but for that of
// timers.
func (a *app) send(message string, attachments ...[]byte) {
	a.t.Helper()
	a.write(frame.String, message)
	for _, b := range attachments {
		a.write(frame.Binary, string(b))
	}
	synctest.Wait()
}

func (a *app) write(kind frame.Type, message string) {
	a.t.Helper()
	w, err := a.conn.NextWriter(kind)
	if err == nil {
		_, _ = io.WriteString(w, message)
		err = w.Close()
	}
	if err != nil {
		a.t.Error(err)
	}
}

// messages returns all messages received until now.
func (a *app) messages() []string {
	synctest.Wait()
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.got)
}

// close closes the connection without a packet, as socket.io-client does.
func (a *app) close() { _ = a.conn.Close(); synctest.Wait() }

// probe starts the upgrade of the session sid to a websocket connection, up to the answer of the
// server.
func (n *network) probe(t *testing.T, sid string) transport.Conn {
	t.Helper()
	u, err := url.Parse("http://server/socket.io/?EIO=4&sid=" + sid)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := n.websocket().Dial(u, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	write(t, conn, packet.PING, "probe")
	if _, kind, _, err := conn.NextReader(); err != nil || kind != packet.PONG {
		t.Fatalf("answer to the probe: %v, %v", kind, err)
	}
	return conn
}

// stalled opens a websocket session whose client reads nothing after the OPEN packet.
func (n *network) stalled(t *testing.T) transport.Conn {
	t.Helper()
	conn, err := n.websocket().Dial(&url.URL{Scheme: "http", Host: "server", Path: "/socket.io/", RawQuery: "EIO=4"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_, _, r, err := conn.NextReader()
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, r)
	_ = r.Close()
	return conn
}

func write(t *testing.T, conn transport.Conn, kind packet.Type, text string) {
	t.Helper()
	w, err := conn.NextWriter(frame.String, kind)
	if err == nil {
		_, _ = io.WriteString(w, text)
		err = w.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
}
