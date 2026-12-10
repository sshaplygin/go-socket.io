package engineio_test

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// corsHeaders sends a polling request with method to url, with an Origin header unless
// origin is empty, and returns the Access-Control-* headers of the answer.
func corsHeaders(t *testing.T, method, url, origin string) http.Header {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader("4hi"))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "text/plain; charset=UTF-8")
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	require.NoError(t, resp.Body.Close())
	return accessControl(resp.Header)
}

// accessControl returns the Access-Control-* headers of h.
func accessControl(h http.Header) http.Header {
	out := http.Header{}
	for k, v := range h {
		if strings.HasPrefix(k, "Access-Control-") {
			out[k] = v
		}
	}
	return out
}

// TestDisableCORS: with DisableCORS set in Options or on the polling transport, the polling
// handshake, a poll, a POST and an OPTIONS preflight carry no Access-Control-* header, both
// with an Origin that CheckOrigin allows and without one; with it unset they carry
// Access-Control-Allow-Origin, Access-Control-Allow-Credentials with an Origin, and the
// preflight Access-Control-Allow-Headers. The switch leaves the websocket origin decision
// alone: in every case a cross-origin upgrade is accepted for the origin the websocket
// CheckOrigin allows and refused (HTTP 403) for another.
func TestDisableCORS(t *testing.T) {
	const allowed = "http://example.com"
	allow := func(*http.Request) bool { return true }
	trs := func(disable bool) []transport.Transport {
		return []transport.Transport{
			&polling.Transport{CheckOrigin: allow, DisableCORS: disable},
			&websocket.Transport{CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == allowed }},
		}
	}
	for _, tc := range []struct {
		name string
		opts engineio.Options
		cors bool
	}{
		{"unset", engineio.Options{Transports: trs(false)}, true},
		{"options", engineio.Options{DisableCORS: true, Transports: trs(false)}, false},
		{"transport", engineio.Options{Transports: trs(true)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := tc.opts
			f := newGuardFixture(t, &opts)
			for _, origin := range []string{allowed, ""} {
				check := func(h http.Header, what string) {
					if !tc.cors {
						require.Empty(t, h, what)
						return
					}
					want := http.Header{"Access-Control-Allow-Origin": {"*"}}
					if origin != "" {
						want = http.Header{"Access-Control-Allow-Origin": {origin}, "Access-Control-Allow-Credentials": {"true"}}
					}
					if what == "preflight" {
						want.Set("Access-Control-Allow-Headers", "Content-Type")
					}
					require.Equal(t, want, h, what)
				}
				var header http.Header
				if origin != "" {
					header = http.Header{"Origin": {origin}}
				}
				resp, params := openPollingParams(t, f.url, header)
				check(accessControl(resp.Header), "handshake")
				check(corsHeaders(t, http.MethodOptions, f.url+"/?EIO=4&transport=polling&sid="+params.SID, origin), "preflight")
				conn := f.accept(t)
				writeLater(conn, "x")
				check(corsHeaders(t, http.MethodGet, f.url+"/?EIO=4&transport=polling&sid="+params.SID, origin), "poll")
				go func() { _ = readAll(conn) }()
				check(corsHeaders(t, http.MethodPost, f.url+"/?EIO=4&transport=polling&sid="+params.SID, origin), "POST")
			}
			_, err := f.dial(t, "", http.Header{"Origin": {allowed}})
			require.NoError(t, err, "an allowed cross-origin upgrade")
			_ = f.accept(t)
			_, err = f.dial(t, "", http.Header{"Origin": {"http://other.example"}})
			var de websocket.DialError
			require.ErrorAs(t, err, &de)
			require.Equal(t, http.StatusForbidden, de.Response.StatusCode)
		})
	}
}
