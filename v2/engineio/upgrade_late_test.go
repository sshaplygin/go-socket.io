package engineio_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// holdPoint is a point that the server passes on its way to an answer. Once armed, it holds the next
// request that comes to it, and no other.
type holdPoint struct{ next atomic.Pointer[heldRequest] }

type heldRequest struct{ arrived, goOn chan struct{} }

func (p *holdPoint) arm() *heldRequest {
	h := &heldRequest{make(chan struct{}), make(chan struct{})}
	p.next.Store(h)
	return h
}

func (p *holdPoint) pass() {
	if h := p.next.Load(); h != nil && p.next.CompareAndSwap(h, nil) {
		close(h.arrived)
		<-h.goOn
	}
}

// routed is where the server has looked up the transport of the session for a request, and has not
// called a connection yet.
var routed holdPoint

func init() {
	serving := internal.Serving
	internal.Serving = func(s io.Closer) (http.Handler, string) {
		conn, name := serving(s)
		routed.pass()
		return conn, name
	}
}

// heldSwitch is a websocket transport that holds the goroutine of an upgrade at point, once that is
// armed: the session has moved to the websocket connection, and the polling connection is not closed yet.
type heldSwitch struct {
	*websocket.Transport
	point *holdPoint
}

func (s heldSwitch) Accept(w http.ResponseWriter, r *http.Request) (transport.Conn, error) {
	conn, err := s.Transport.Accept(w, r)
	if err != nil {
		return nil, err
	}
	return heldSwitchConn{conn, s.point}, nil
}

type heldSwitchConn struct {
	transport.Conn
	point *holdPoint
}

// SetReadDeadline is the first call that the session makes on the connection after the switch.
func (c heldSwitchConn) SetReadDeadline(d time.Time) error {
	c.point.pass()
	return c.Conn.SetReadDeadline(d)
}

// TestUpgradeGuardLateRequest: a polling request that the server has begun to serve when UPGRADE
// moves the session to WebSocket is not answered as if the session had taken it, or had ended. The
// answer is that of a session on another transport when the polling connection has not looked at the
// request yet, also before the upgrade has closed that connection; after that it is a NOOP for a poll,
// and an error for a POST.
func TestUpgradeGuardLateRequest(t *testing.T) {
	// Where the polling connection has the request, and has not begun to answer it; and where the
	// session has moved, and has not closed the polling connection yet.
	var taken, switched holdPoint
	for _, tc := range []struct {
		name, method string
		point        *holdPoint
		open         bool // the request goes on before the polling connection is closed
		status       int
		body, reason string
	}{
		{"poll, before the connection", http.MethodGet, &routed, false, http.StatusBadRequest, badRequest, "bad upgrade"},
		{"POST, before the connection", http.MethodPost, &routed, false, http.StatusBadRequest, badRequest, "bad upgrade"},
		{"poll, before the connection, which is open", http.MethodGet, &routed, true, http.StatusBadRequest, badRequest, "bad upgrade"},
		{"POST, before the connection, which is open", http.MethodPost, &routed, true, http.StatusBadRequest, badRequest, "bad upgrade"},
		{"poll, in the connection", http.MethodGet, &taken, false, http.StatusOK, "6", ""},
		{"POST, in the connection", http.MethodPost, &taken, false, http.StatusBadRequest, "", "post"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var log hookLog
			poll := &polling.Transport{CheckOrigin: func(*http.Request) bool { taken.pass(); return true }}
			f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(),
				Transports: []transport.Transport{poll, heldSwitch{&websocket.Transport{}, &switched}}})
			conn := f.openPolling(t)
			ws, err := f.dial(t, conn.ID(), nil)
			require.NoError(t, err)
			sendProbe(t, ws)

			held := tc.point.arm()
			goOn := sync.OnceFunc(func() { close(held.goOn) })
			defer goOn()
			got := make(chan answer, 1)
			go func() {
				body := ""
				if tc.method == http.MethodPost {
					body = "4late"
				}
				status, text := request(t, tc.method, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), body, nil)
				got <- answer{status, text}
			}()
			receive(t, held.arrived, "the late request")
			var a answer
			if tc.open {
				upgrade := switched.arm()
				closeOld := sync.OnceFunc(func() { close(upgrade.goOn) })
				defer closeOld()
				writePacket(t, ws, packet.UPGRADE, "")
				receive(t, upgrade.arrived, "the switch")
				goOn()
				a = receive(t, got, "the answer")
				closeOld()
			} else {
				writePacket(t, ws, packet.UPGRADE, "")
				require.Equal(t, "ok", log.wait(t, "UpgradeEnd", 1)[0].result)
				goOn()
				a = receive(t, got, "the answer")
			}

			require.Equal(t, tc.status, a.status, a.body)
			if tc.body != "" {
				require.Equal(t, tc.body, a.body)
			}
			if tc.reason != "" {
				f.requireRejected(t, tc.reason)
			}
			requireNext(t, conn, ws)
		})
	}
}

// answer is the answer to a request.
type answer struct {
	status int
	body   string
}

// requireNext checks that conn goes on with ws: the next message that it reads is one of ws.
func requireNext(t *testing.T, conn engineio.Conn, ws transport.Conn) {
	t.Helper()
	writePacket(t, ws, packet.MESSAGE, "next")
	_, r, err := conn.NextReader()
	require.NoError(t, err)
	data, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, "next", string(data))
	require.NoError(t, r.Close())
}

// TestUpgradeDuringConnInitor: a session has its ID while its ConnInitor runs, so a client that gets
// it from the application can read OPEN with another poll and upgrade the session meanwhile. The
// request of the handshake, which the server serves after that, is an error for the client, because the
// answer has no OPEN packet: from the switch on, also before the upgrade has closed the polling
// connection. The handshake has ended with ok, so the error is reported as that of a late request.
func TestUpgradeDuringConnInitor(t *testing.T) {
	for _, open := range []bool{false, true} {
		t.Run(map[bool]string{false: "the polling connection is closed", true: "the polling connection is open"}[open], func(t *testing.T) {
			sid, initiated := make(chan string, 1), make(chan struct{})
			goOn := sync.OnceFunc(func() { close(initiated) })
			rejected := make(chan struct{}, 1)
			log := hookLog{on: func(c hookCall) {
				if c.name == "RequestRejected" {
					select {
					case rejected <- struct{}{}:
					default:
					}
				}
			}}
			var switched holdPoint
			f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(),
				Transports: []transport.Transport{polling.Default, heldSwitch{websocket.Default, &switched}},
				ConnInitor: func(_ *http.Request, c engineio.Conn) {
					sid <- c.ID()
					<-initiated
				}})
			defer goOn()
			got := make(chan answer, 1)
			go func() {
				status, text := request(t, http.MethodGet, f.url+"/?EIO=4&transport=polling", "", nil)
				got <- answer{status, text}
			}()
			id := receive(t, sid, "the session")
			status, first := request(t, http.MethodGet, f.url+"/?EIO=4&transport=polling&sid="+id, "", nil)
			require.Equal(t, http.StatusOK, status, first)
			require.Contains(t, first, `"sid":"`+id+`"`)
			ws, err := f.dial(t, id, nil)
			require.NoError(t, err)
			sendProbe(t, ws)
			if open {
				upgrade := switched.arm()
				closeOld := sync.OnceFunc(func() { close(upgrade.goOn) })
				defer closeOld()
				writePacket(t, ws, packet.UPGRADE, "")
				receive(t, upgrade.arrived, "the switch")
				goOn()
				select { // the polling connection has refused the request, whose answer leaves later
				case <-rejected:
				case a := <-got:
					t.Fatalf("the handshake is answered without a rejection: %+v", a)
				case <-time.After(10 * time.Second):
					t.Fatal("the handshake is not rejected")
				}
				closeOld()
			} else {
				writePacket(t, ws, packet.UPGRADE, "")
				require.Equal(t, "ok", log.wait(t, "UpgradeEnd", 1)[0].result)
				goOn()
			}

			require.Equal(t, answer{http.StatusBadRequest, badRequest}, receive(t, got, "the answer to the handshake"))
			f.requireRejected(t, "bad upgrade")
			calls := log.find("HandshakeEnd", "RequestRejected")
			require.Len(t, calls, 2)
			require.Equal(t, "ok", calls[0].result)
			require.Equal(t, hookCall{name: "RequestRejected", result: "bad upgrade"}, calls[1])
			requireNext(t, f.accept(t), ws)
		})
	}
}

// bodyDeadline is a ResponseWriter that keeps the read deadline of the request.
type bodyDeadline struct {
	*httptest.ResponseRecorder
	read time.Time
}

func (w *bodyDeadline) SetReadDeadline(d time.Time) error { w.read = d; return nil }

// servingConn is an appConn that serves requests, and returns before the end of their body.
type servingConn struct {
	*appConn
	deadline time.Time // that of the last request when the connection got it
}

func (c *servingConn) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	c.deadline = w.(*bodyDeadline).read
}

// pausableConn is a servingConn that can be paused. As on polling, the request that opens the session
// returns once OPEN is written.
type pausableConn struct {
	*servingConn
	opened chan struct{}
}

func newPausableConn(c *servingConn) pausableConn {
	opened := make(chan struct{})
	c.write = func(pt packet.Type) error {
		if pt == packet.OPEN {
			close(opened)
		}
		return nil
	}
	return pausableConn{c, opened}
}

func (pausableConn) Pause()  {}
func (pausableConn) Resume() {}
func (c pausableConn) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	<-c.opened
	c.servingConn.ServeHTTP(w, r)
}

// TestPostToAppConn: a POST for a session on a transport of an application has the read deadline of the
// session before the connection gets it, also when that serves no requests: net/http reads on when
// the server has returned. A connection that can be paused bounds its requests itself, as polling
// does, and a GET has no deadline.
func TestPostToAppConn(t *testing.T) {
	serving := &servingConn{appConn: newAppConn(nil)}
	paused := &servingConn{appConn: newAppConn(nil)}
	for _, tc := range []struct {
		name, method string
		conn         transport.Conn
		serves       *servingConn // nil when conn serves no requests
		bound        bool
	}{
		{"POST, no handler", http.MethodPost, newAppConn(nil), nil, true},
		{"POST, handler", http.MethodPost, serving, serving, true},
		{"GET, handler", http.MethodGet, serving, serving, false},
		{"POST, handler that can be paused", http.MethodPost, newPausableConn(paused), paused, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := appTransport{func(*http.Request) (transport.Conn, error) { return tc.conn, nil }}
			srv := engineio.NewServer(&engineio.Options{Transports: []transport.Transport{app}, PingInterval: time.Hour, PingTimeout: time.Hour})
			defer func() { _ = srv.Close() }()
			srv.ServeHTTP(&bodyDeadline{ResponseRecorder: httptest.NewRecorder()}, httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=app", nil))
			conn, err := srv.Accept()
			require.NoError(t, err)

			w := &bodyDeadline{ResponseRecorder: httptest.NewRecorder()}
			srv.ServeHTTP(w, httptest.NewRequest(tc.method, "/?EIO=4&transport=app&sid="+conn.ID(), strings.NewReader("4a")))
			require.Equal(t, http.StatusOK, w.Code)
			if tc.bound {
				require.InDelta(t, 2*time.Hour, time.Until(w.read), float64(time.Minute))
			} else {
				require.Zero(t, w.read)
			}
			if tc.serves != nil {
				require.Equal(t, w.read, tc.serves.deadline)
			}
		})
	}
}
