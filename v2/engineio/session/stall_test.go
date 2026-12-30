package session

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/splitwrite"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// stalledConn returns a server connection of the named transport with WriteTimeout
// timeout (and a message limit above 16 MiB) and its peer, a raw TCP connection that has
// read nothing; on polling the peer has sent one GET. The server writes in parts, so that
// the peer stalls a large write on Windows too (splitwrite.Listener). A failed websocket
// Dial or Accept fails the test, within 5 s.
func stalledConn(t *testing.T, name string, timeout time.Duration) (transport.Conn, net.Conn) {
	t.Helper()
	var conn transport.Conn
	accepted := make(chan transport.Conn, 1)
	refused := make(chan error, 1)
	var handler http.Handler
	if name == "polling" {
		conn, _ = (&polling.Transport{WriteTimeout: timeout}).Accept(nil, httptest.NewRequest(http.MethodGet, "/", nil))
		handler = conn.(http.Handler)
	} else {
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, err := (&websocket.Transport{WriteTimeout: timeout, MaxPayload: 32 << 20}).Accept(w, r)
			if err != nil {
				refused <- err
				return
			}
			accepted <- c
		})
	}
	srv := httptest.NewUnstartedServer(handler)
	srv.Listener = splitwrite.Listener(srv.Listener)
	srv.Start()
	t.Cleanup(srv.Close)
	var peer net.Conn
	var err error
	if name == "polling" {
		peer, err = net.Dial("tcp", srv.Listener.Addr().String())
		if err == nil {
			_, err = io.WriteString(peer, "GET /?transport=polling HTTP/1.1\r\nHost: x\r\n\r\n")
		}
	} else {
		peer, _, _, err = ws.Dial(context.Background(), "ws://"+srv.Listener.Addr().String())
		require.NoError(t, err)
		select {
		case conn = <-accepted:
		case err = <-refused:
		case <-time.After(5 * time.Second):
			t.Fatal("the server did not accept the websocket connection")
		}
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = peer.Close() })
	return conn, peer
}

// TestStalledPeerReleasesQueuedWriters: a peer that stops reading in the middle of a
// 16 MiB write ends the session within WriteTimeout plus a margin, measured from the
// stall, with a PING queued behind the stalled write: the stalled writer fails with the
// deadline, the PING, a writer queued after it and the reader return, and the session
// closes as "transport error". The peer reads the first 64 bytes and stops, so the write
// is in flight (it holds the websocket write lock, or the batch of the only GET) before
// the PING is sent; Session.ping is called directly, with no timer to race. Without the
// PING, only the failed write can end the session: on polling the queued writer waits
// for a poll that never comes until the failure closes the payload. The 4 s margin
// covers copying the body under -race.
func TestStalledPeerReleasesQueuedWriters(t *testing.T) {
	const timeout, margin = 300 * time.Millisecond, 4 * time.Second
	for _, name := range []string{"websocket", "polling"} {
		for _, ping := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/ping=%v", name, ping), func(t *testing.T) {
				conn, peer := stalledConn(t, name, timeout)
				rec := logtest.NewRecorder()
				params := transport.ConnParameters{PingInterval: time.Hour, PingTimeout: time.Hour}
				s, err := New(conn, "sid1", name, params, slog.New(rec))
				require.NoError(t, err)
				logged(s, rec)
				t.Cleanup(func() { _ = s.Close() })
				s.opened = time.Now() // as InitSession, without an OPEN ahead of the stalled write
				read := readUntilError(s)
				write := func(size int) <-chan error {
					errs := make(chan error, 1)
					go func() {
						w, err := s.NextWriter(frame.String)
						if err == nil {
							_, _ = w.Write(bytes.Repeat([]byte("a"), size))
							err = w.Close()
						}
						errs <- err
					}()
					return errs
				}
				stalled := write(16 << 20)
				_, err = io.ReadFull(peer, make([]byte, 64))
				require.NoError(t, err)

				bound := time.After(timeout + margin)
				var waiters []<-chan error
				if ping {
					pinged := make(chan error, 1)
					go func() { s.ping(); pinged <- io.EOF }() // ping reports nothing: EOF marks its return
					waiters = append(waiters, pinged)
				}
				waiters = append(waiters, write(1), read)
				select {
				case err := <-stalled:
					require.ErrorIs(t, err, os.ErrDeadlineExceeded)
				case <-bound:
					t.Fatal("the stalled write is not bounded")
				}
				for i, w := range waiters {
					select {
					case err := <-w:
						require.Error(t, err)
					case <-bound:
						t.Fatalf("waiter %d of %d (PING first when sent, then a writer, the reader) still blocked", i+1, len(waiters))
					}
				}
				require.Equal(t, "transport error", closeRecord(t, rec)["reason"])
			})
		}
	}
}
