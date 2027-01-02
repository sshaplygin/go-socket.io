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

// TestUpgradeGuardLateRequest: a polling request that the server has begun to serve when UPGRADE
// moves the session to WebSocket is not answered as if the session had taken it, or had ended. The
// answer is that of a session on another transport when the polling connection has not looked at the
// request yet; after that it is a NOOP for a poll, and an error for a POST.
func TestUpgradeGuardLateRequest(t *testing.T) {
	// Where the polling connection has the request, and has not begun to answer it.
	var taken holdPoint
	for _, tc := range []struct {
		name, method string
		point        *holdPoint
		status       int
		body, reason string
	}{
		{"poll, before the connection", http.MethodGet, &routed, http.StatusBadRequest, badRequest, "bad upgrade"},
		{"POST, before the connection", http.MethodPost, &routed, http.StatusBadRequest, badRequest, "bad upgrade"},
		{"poll, in the connection", http.MethodGet, &taken, http.StatusOK, "6", ""},
		{"POST, in the connection", http.MethodPost, &taken, http.StatusBadRequest, "", "post"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var log hookLog
			poll := &polling.Transport{CheckOrigin: func(*http.Request) bool { taken.pass(); return true }}
			f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), Transports: []transport.Transport{poll, &websocket.Transport{}}})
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
			writePacket(t, ws, packet.UPGRADE, "")
			require.Equal(t, "ok", log.wait(t, "UpgradeEnd", 1)[0].result)
			goOn()

			a := receive(t, got, "the answer")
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
// request of the handshake, which the server serves after that, is an error for the client: the answer
// has no OPEN packet.
func TestUpgradeDuringConnInitor(t *testing.T) {
	sid, initiated := make(chan string, 1), make(chan struct{})
	goOn := sync.OnceFunc(func() { close(initiated) })
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), ConnInitor: func(_ *http.Request, c engineio.Conn) {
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
	status, open := request(t, http.MethodGet, f.url+"/?EIO=4&transport=polling&sid="+id, "", nil)
	require.Equal(t, http.StatusOK, status, open)
	require.Contains(t, open, `"sid":"`+id+`"`)
	ws, err := f.dial(t, id, nil)
	require.NoError(t, err)
	sendProbe(t, ws)
	writePacket(t, ws, packet.UPGRADE, "")
	require.Equal(t, "ok", log.wait(t, "UpgradeEnd", 1)[0].result)
	goOn()

	require.Equal(t, answer{http.StatusBadRequest, badRequest}, receive(t, got, "the answer to the handshake"))
	requireNext(t, f.accept(t), ws)
}

// bodyDeadline is a ResponseWriter that keeps the read deadline of the request.
type bodyDeadline struct {
	*httptest.ResponseRecorder
	read time.Time
}

func (w *bodyDeadline) SetReadDeadline(d time.Time) error { w.read = d; return nil }

// TestPostToConnWithoutHandler: nobody reads the body of a POST for a session whose connection serves
// no requests, as on a transport of an application, so the request has a read deadline when the server
// returns: net/http reads on.
func TestPostToConnWithoutHandler(t *testing.T) {
	app := appTransport{func(*http.Request) (transport.Conn, error) { return newAppConn(nil), nil }}
	srv := engineio.NewServer(&engineio.Options{Transports: []transport.Transport{app}, PingInterval: time.Hour, PingTimeout: time.Hour})
	defer func() { _ = srv.Close() }()
	srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=app", nil))
	conn, err := srv.Accept()
	require.NoError(t, err)

	w := &bodyDeadline{ResponseRecorder: httptest.NewRecorder()}
	srv.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/?EIO=4&transport=app&sid="+conn.ID(), strings.NewReader("4a")))
	require.Equal(t, http.StatusOK, w.Code)
	require.InDelta(t, 2*time.Hour, time.Until(w.read), float64(time.Minute))
}
