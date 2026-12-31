package websocket

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/stretchr/testify/require"
)

// TestAcceptKey: Accept refuses a request whose Sec-WebSocket-Key is not 16 bytes in base64 with
// HTTP 400, as the ws package of Node does.
func TestAcceptKey(t *testing.T) {
	for _, tc := range []struct {
		name, key string
		status    int
	}{
		{"16 bytes", base64.StdEncoding.EncodeToString(make([]byte, 16)), http.StatusSwitchingProtocols},
		{"15 bytes", base64.StdEncoding.EncodeToString(make([]byte, 15)), http.StatusBadRequest},
		{"17 bytes", base64.StdEncoding.EncodeToString(make([]byte, 17)), http.StatusBadRequest},
		{"18 bytes", base64.StdEncoding.EncodeToString(make([]byte, 18)), http.StatusBadRequest},
		{"24 characters that are not base64", strings.Repeat("!", 24), http.StatusBadRequest},
		{"none", "", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			accepted := make(chan error, 1)
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := Default.Accept(w, r)
				if err == nil {
					_ = c.Close()
				}
				accepted <- err
			}))
			defer s.Close()
			raw, err := net.Dial("tcp", s.Listener.Addr().String())
			require.NoError(t, err)
			defer func() { _ = raw.Close() }()
			require.NoError(t, raw.SetDeadline(time.Now().Add(30*time.Second)))
			_, err = io.WriteString(raw, "GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"+
				"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: "+tc.key+"\r\n\r\n")
			require.NoError(t, err)
			resp, err := http.ReadResponse(bufio.NewReader(raw), nil)
			require.NoError(t, err)
			_ = resp.Body.Close()
			require.Equal(t, tc.status, resp.StatusCode)
			err = <-accepted
			if tc.status == http.StatusSwitchingProtocols {
				require.NoError(t, err)
				return
			}
			var rejected HandshakeError
			require.ErrorAs(t, err, &rejected)
			require.ErrorIs(t, err, ws.ErrHandshakeBadSecKey)
		})
	}
}

// TestDialStatusLine: Dial fails with a DialError when the HTTP version of the answer is not
// "HTTP/" digit "." digit, or its status is not three digits, also when the numbers are those of a 101
// answer over HTTP/1.1.
func TestDialStatusLine(t *testing.T) {
	for _, tc := range []struct {
		line string
		ok   bool
	}{
		{"HTTP/1.1 101 Switching Protocols", true},
		{"HTTP/01.1 101 Switching Protocols", false},
		{"HTTP/1.01 101 Switching Protocols", false},
		{"HTTP/1.1 0101 Switching Protocols", false},
		{"HTTP/1.1 0403 Forbidden", false},
	} {
		t.Run(tc.line, func(t *testing.T) {
			near, far := net.Pipe()
			defer func() { _, _ = near.Close(), far.Close() }()
			require.NoError(t, far.SetDeadline(time.Now().Add(30*time.Second)))
			served := make(chan error, 1)
			go func() {
				r, err := http.ReadRequest(bufio.NewReader(far))
				if err == nil {
					// RFC 6455, section 1.3
					sum := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
					_, err = fmt.Fprintf(far, "%s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n",
						tc.line, base64.StdEncoding.EncodeToString(sum[:]))
				}
				served <- err
			}()
			tr := &Transport{NetDial: func(string, string) (net.Conn, error) { return near, nil }, HandshakeTimeout: 30 * time.Second}
			c, err := tr.Dial(&url.URL{Scheme: "ws", Host: "localhost"}, nil)
			require.NoError(t, <-served)
			if tc.ok {
				require.NoError(t, err)
				require.NoError(t, c.Close())
				return
			}
			var failed DialError
			require.ErrorAs(t, err, &failed)
			require.ErrorIs(t, err, ws.ErrMalformedResponse)
			require.Nil(t, failed.Response)
			require.Nil(t, c)
		})
	}
}
