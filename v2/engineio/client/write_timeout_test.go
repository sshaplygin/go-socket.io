package client

import (
	"bytes"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// TestClientWriteTimeoutEndsClient: a websocket server that stops reading ends the Go
// client within the WriteTimeout of its transport plus a margin: the writers queued
// behind the stalled write return, one with os.ErrDeadlineExceeded, and NextReader fails.
// The server never calls NextReader; 32 messages of 512 KiB exceed what the loopback
// socket buffers hold. The 4 s margin covers copying them under -race and stays below
// the 10 s default, so a WriteTimeout the Dialer dropped still fails the test.
func TestClientWriteTimeoutEndsClient(t *testing.T) {
	const timeout, margin, writers = 200 * time.Millisecond, 4 * time.Second, 32
	srv := engineio.NewServer(&engineio.Options{Transports: []transport.Transport{websocket.Default}})
	t.Cleanup(func() { _ = srv.Close() })
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)

	d := &Dialer{Transports: []transport.Transport{&websocket.Transport{WriteTimeout: timeout}}}
	cl, err := d.Dial(ts.URL, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cl.Close() })
	conn, err := srv.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ended := make(chan error, 1)
	go func() {
		_, _, err := cl.NextReader()
		ended <- err
	}()
	errs := make(chan error, writers)
	data := bytes.Repeat([]byte("a"), 512<<10)
	for i := 0; i < writers; i++ {
		go func() {
			w, err := cl.NextWriter(frame.Binary)
			if err == nil {
				_, _ = w.Write(data)
				err = w.Close()
			}
			errs <- err
		}()
	}

	deadline := time.After(timeout + margin)
	expired := false
	for i := 0; i < writers; i++ {
		select {
		case err := <-errs:
			expired = expired || os.IsTimeout(err)
		case <-deadline:
			t.Fatalf("%d of %d writers still blocked", writers-i, writers)
		}
	}
	require.True(t, expired, "no write failed with its deadline")
	select {
	case err := <-ended:
		require.Error(t, err)
	case <-deadline:
		t.Fatal("NextReader still blocked")
	}
}
