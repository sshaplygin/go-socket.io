package admin

import (
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"testing"
	"testing/synctest"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	dialer "github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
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

func (n *network) websocket() *websocket.Transport {
	return &websocket.Transport{NetDial: func(string, string) (net.Conn, error) {
		near, far := net.Pipe()
		n.conns <- far
		return near, nil
	}}
}

// app is a websocket client that keeps the messages it receives.
type app struct {
	t    *testing.T
	conn engineio.Conn

	mu  sync.Mutex
	got []string
}

func (n *network) connect(t *testing.T) *app { t.Helper(); return n.connectWith(t, "", nil) }

// connectWith connects with additional query parameters and headers.
func (n *network) connectWith(t *testing.T, query string, header http.Header) *app {
	t.Helper()
	d := dialer.Dialer{Transports: []transport.Transport{n.websocket()}}
	conn, err := d.Dial("http://server/socket.io/"+query, header)
	if err != nil {
		t.Fatal(err)
	}
	a := &app{t: t, conn: conn}
	t.Cleanup(a.close)
	go func() {
		for {
			_, r, err := conn.NextReader()
			if err != nil {
				return
			}
			text, _ := io.ReadAll(r)
			_ = r.Close()
			a.mu.Lock()
			a.got = append(a.got, string(text))
			a.mu.Unlock()
		}
	}()
	return a
}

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

// probe starts the upgrade of p to a websocket connection, up to the answer of the server.
func (n *network) probe(p *page) transport.Conn {
	p.t.Helper()
	u, err := url.Parse("http://server/socket.io/?EIO=4&sid=" + p.sid)
	if err != nil {
		p.t.Fatal(err)
	}
	conn, err := n.websocket().Dial(u, nil)
	if err != nil {
		p.t.Fatal(err)
	}
	p.t.Cleanup(func() { _ = conn.Close() })
	write(p.t, conn, packet.PING, "probe")
	if _, kind, _, err := conn.NextReader(); err != nil || kind != packet.PONG {
		p.t.Fatalf("answer to the probe: %v, %v", kind, err)
	}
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
