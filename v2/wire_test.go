package socketio

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Wire is a client that polls without a network, so that it runs in a synctest bubble, whose
// times are exact. The tests of package socketio_test use it too.
type Wire struct {
	t           *testing.T
	srv         *Server
	sid         string
	PingTimeout time.Duration // of the OPEN packet
}

func OpenWire(t *testing.T, srv *Server) *Wire {
	t.Helper()
	w := &Wire{t: t, srv: srv}
	var open struct {
		SID         string
		PingTimeout int
	}
	require.NoError(t, json.Unmarshal([]byte(w.Poll()[1:]), &open))
	w.sid, w.PingTimeout = open.SID, time.Duration(open.PingTimeout)*time.Millisecond
	return w
}

// Request sends one request and returns the status and the body of its answer.
func (w *Wire) Request(method, body string) (int, string) {
	target := "/socket.io/?EIO=4&transport=polling"
	if w.sid != "" {
		target += "&sid=" + w.sid
	}
	rec := httptest.NewRecorder()
	r := httptest.NewRequest(method, target, strings.NewReader(body))
	r.Header.Set("Content-Type", "text/plain;charset=UTF-8")
	w.srv.ServeHTTP(rec, r)
	return rec.Code, rec.Body.String()
}

func (w *Wire) ok(method, body string) string {
	w.t.Helper()
	status, answer := w.Request(method, body)
	require.Equal(w.t, http.StatusOK, status, answer)
	return answer
}

// Poll returns the packets of one response.
func (w *Wire) Poll() string { w.t.Helper(); return w.ok(http.MethodGet, "") }

func (w *Wire) Send(packet string) { w.t.Helper(); w.ok(http.MethodPost, packet) }

// Join connects to nsp, "" for the root namespace.
func (w *Wire) Join(nsp string) {
	w.t.Helper()
	if nsp != "" {
		nsp += ","
	}
	w.Send("40" + nsp)
	require.Contains(w.t, w.Poll(), "40"+nsp+`{"sid":`)
}
