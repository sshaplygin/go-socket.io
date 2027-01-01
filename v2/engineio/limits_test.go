package engineio_test

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// openPollingParams performs a polling handshake against url, with header, and returns
// the response and the parameters of its OPEN packet.
func openPollingParams(t *testing.T, url string, header http.Header) (*http.Response, transport.ConnParameters) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url+"/?EIO=4&transport=polling", nil)
	require.NoError(t, err)
	if header != nil {
		req.Header = header
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.True(t, bytes.HasPrefix(body, []byte("0")), "open packet expected, got %q", body)
	params, err := transport.ReadConnParameters(bytes.NewReader(body[1:]))
	require.NoError(t, err)
	return resp, params
}

// postSize POSTs a MESSAGE of size wire bytes to the polling session sid and returns the
// status of the answer.
func postSize(t *testing.T, url, sid string, size int) int {
	t.Helper()
	body := strings.NewReader("4" + strings.Repeat("a", size-1))
	req, err := http.NewRequest(http.MethodPost, url+"/?EIO=4&transport=polling&sid="+sid, body)
	require.NoError(t, err)
	req.Header.Set("Content-Type", "text/plain; charset=UTF-8")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	return resp.StatusCode
}

// requireTooBig sends a MESSAGE of size data bytes, its type byte included, on c and
// requires that the server closes the connection with status 1009.
func requireTooBig(t *testing.T, c transport.Conn, size int) {
	t.Helper()
	writePacket(t, c, packet.MESSAGE, strings.Repeat("a", size-1))
	require.NoError(t, c.SetReadDeadline(time.Now().Add(5*time.Second)))
	var err error
	for err == nil {
		var r io.ReadCloser
		if _, _, r, err = c.NextReader(); err == nil {
			_ = r.Close()
		}
	}
	var closed wsutil.ClosedError
	require.ErrorAs(t, err, &closed)
	require.Equal(t, ws.StatusMessageTooBig, closed.Code)
}

// TestServerKeepsTransportCopies: NewServer works on private copies of its polling and
// websocket transports, so later changes to the configured structs, and to
// polling.Default.CheckOrigin, which the polling copy resolved, do not reach the server.
// Not parallel: it sets polling.Default.CheckOrigin.
func TestServerKeepsTransportCopies(t *testing.T) {
	pt, wt := &polling.Transport{MaxPayload: 300}, &websocket.Transport{MaxPayload: 300}
	f := newGuardFixture(t, &engineio.Options{Transports: []transport.Transport{pt, wt}})
	pt.MaxPayload, wt.MaxPayload = 5000, 5000
	prev := polling.Default.CheckOrigin
	polling.Default.CheckOrigin = func(*http.Request) bool { return true }
	t.Cleanup(func() { polling.Default.CheckOrigin = prev })

	resp, params := openPollingParams(t, f.url, http.Header{"Origin": {"http://example.com"}})
	require.Empty(t, resp.Header.Get("Access-Control-Allow-Origin"))
	polled := f.accept(t)
	go func() { _ = readAll(polled) }()
	require.Equal(t, http.StatusRequestEntityTooLarge, postSize(t, f.url, params.SID, 301))

	c, err := f.dial(t, "", nil)
	require.NoError(t, err)
	opened := f.accept(t)
	go func() { _ = readAll(opened) }()
	requireTooBig(t, c, 301)
}

// TestOptionsKeepSharedTransports: the Options overrides reach the server's private
// transport copies only. After NewServer with WriteTimeout, RequestBodyTimeout,
// MaxPayload and DisableCORS set, polling.Default, websocket.Default and configured
// transport structs keep their values. The Go client ignores DisableCORS: a polling
// transport with it set dials.
func TestOptionsKeepSharedTransports(t *testing.T) {
	type fields struct {
		pollWrite, wsWrite, pollBody time.Duration
		pollMax, wsMax               int
		cors                         bool
	}
	read := func(p *polling.Transport, w *websocket.Transport) fields {
		return fields{p.WriteTimeout, w.WriteTimeout, p.RequestBodyTimeout, p.MaxPayload, w.MaxPayload, p.DisableCORS}
	}
	pt, wt := &polling.Transport{WriteTimeout: time.Second, RequestBodyTimeout: -1}, &websocket.Transport{WriteTimeout: -1}
	defaults, configured := read(polling.Default, websocket.Default), read(pt, wt)
	for _, trs := range [][]transport.Transport{nil, {pt, wt}} {
		srv := engineio.NewServer(&engineio.Options{WriteTimeout: time.Minute, RequestBodyTimeout: time.Minute, MaxPayload: 77, DisableCORS: true, Transports: trs})
		require.NoError(t, srv.Close())
	}
	require.Equal(t, defaults, read(polling.Default, websocket.Default))
	require.Equal(t, configured, read(pt, wt))

	f := newGuardFixture(t, &engineio.Options{})
	cl, err := (&client.Dialer{Transports: []transport.Transport{&polling.Transport{DisableCORS: true}}}).Dial(f.url, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cl.Close() })
	_ = f.accept(t)
}

// TestServerResolvesCheckOriginFallback: a polling transport without CheckOrigin uses
// polling.Default.CheckOrigin as it was at NewServer, so the CORS header it allowed is
// still sent after polling.Default.CheckOrigin is cleared, here while the handshake runs,
// so that -race reports a read of polling.Default at request time. Not parallel: it sets
// polling.Default.CheckOrigin.
func TestServerResolvesCheckOriginFallback(t *testing.T) {
	prev := polling.Default.CheckOrigin
	t.Cleanup(func() { polling.Default.CheckOrigin = prev })
	polling.Default.CheckOrigin = func(*http.Request) bool { return true }
	f := newGuardFixture(t, &engineio.Options{Transports: []transport.Transport{&polling.Transport{}}})
	cleared := make(chan struct{})
	go func() { polling.Default.CheckOrigin = nil; close(cleared) }()
	resp, _ := openPollingParams(t, f.url, http.Header{"Origin": {"http://example.com"}})
	<-cleared
	require.Equal(t, "http://example.com", resp.Header.Get("Access-Control-Allow-Origin"))
}

// TestOptionsMaxPayload: a positive Options.MaxPayload is the limit the server advertises
// in OPEN and enforces over the limits of its transports: a polling POST over it is
// answered 413, and a websocket message over it closes the connection with status 1009,
// on a session opened on websocket and after an upgrade. Zero or a negative value keeps
// the transport limits.
func TestOptionsMaxPayload(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		option, polling, message int
	}{
		{"options", 300, 300, 300},
		{"zero", 0, 5000, 6000},
		{"negative", -1, 5000, 6000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newGuardFixture(t, &engineio.Options{MaxPayload: tc.option, Transports: []transport.Transport{
				&polling.Transport{MaxPayload: 5000}, &websocket.Transport{MaxPayload: 6000},
			}})
			_, params := openPollingParams(t, f.url, nil)
			require.Equal(t, tc.polling, params.MaxPayload)
			polled := f.accept(t)
			go func() { _ = readAll(polled) }()
			require.Equal(t, http.StatusRequestEntityTooLarge, postSize(t, f.url, params.SID, tc.polling+1))
			require.Equal(t, http.StatusOK, postSize(t, f.url, params.SID, tc.polling))

			opened, err := f.dial(t, "", nil)
			require.NoError(t, err)
			openedConn := f.accept(t)
			writePacket(t, opened, packet.MESSAGE, strings.Repeat("a", tc.message-1))
			_, r, err := openedConn.NextReader()
			require.NoError(t, err)
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			require.NoError(t, r.Close())
			require.Len(t, data, tc.message-1, "a message of exactly the limit is delivered")
			go func() { _ = readAll(openedConn) }()
			requireTooBig(t, opened, tc.message+1)

			dialRaw(t, polling.Default, f.url)
			conn := f.accept(t)
			go func() { _ = readAll(conn) }()
			upgraded, err := f.dial(t, conn.ID(), nil)
			require.NoError(t, err)
			upgradeTo(t, upgraded, conn)
			requireTooBig(t, upgraded, tc.message+1)
		})
	}
}

// TestLimitOptionsNormalize: Normalize rejects a negative MaxPayload, WriteTimeout or
// RequestBodyTimeout with an error that names the field and returns valid options unchanged.
// NewServer treats a negative value as zero, which TestOptionsMaxPayload,
// TestWriteTimeoutStalledPeer and TestOptionsRequestBodyTimeout check.
func TestLimitOptionsNormalize(t *testing.T) {
	for field, o := range map[string]engineio.Options{
		"MaxPayload":         {MaxPayload: -1},
		"WriteTimeout":       {WriteTimeout: -time.Second},
		"RequestBodyTimeout": {RequestBodyTimeout: -time.Second},
	} {
		_, err := o.Normalize()
		require.ErrorContains(t, err, "negative "+field)
	}
	valid := engineio.Options{MaxPayload: 1, WriteTimeout: time.Second, RequestBodyTimeout: time.Second}
	got, err := valid.Normalize()
	require.NoError(t, err)
	require.Equal(t, valid, got)
}

// stallWriters writes n MESSAGE packets of size bytes to conn, each from its own
// goroutine, and returns their errors.
func stallWriters(conn engineio.Conn, n, size int) <-chan error {
	errs := make(chan error, n)
	data := bytes.Repeat([]byte("a"), size)
	for i := 0; i < n; i++ {
		go func() {
			w, err := conn.NextWriter(frame.String)
			if err == nil {
				_, _ = w.Write(data)
				err = w.Close()
			}
			errs <- err
		}()
	}
	return errs
}

// TestWriteTimeoutStalledPeer: a peer that stops reading ends the session within
// WriteTimeout plus a margin, on each transport, with writers queued behind the stalled
// write: every writer returns, at least one with an error, and the session closes with
// reason "transport error". Options.WriteTimeout overrides the transports; zero or a
// negative value keeps their value; a negative transport value disables the bound, and
// the writers stay blocked.
//
// The websocket peer never calls NextReader; the polling peer sends a GET and reads only
// the first 12 bytes of the response, the status line up to its code. 32 messages of
// 512 KiB on websocket, and a polling body of up to four 16 MiB packets, exceed what the
// loopback socket buffers hold. WriteTimeout runs from the start of a write, not from the
// call of NextWriter: the server copies and encodes the polling body first, which took
// up to 2.5 s for 64 MiB under -race on a loaded Linux host. The polling peer therefore reports the
// start of the write, when the status line arrives, within 60 s, and the bound is
// measured from there; a websocket write starts at once. The 4 s margin stays below the
// 10 s default, so a transport value replaced by the default still fails.
// session.TestStalledPeerReleasesQueuedWriters puts a PING behind the stalled write; here
// the default ping interval sends none.
func TestWriteTimeoutStalledPeer(t *testing.T) {
	const timeout, margin = 200 * time.Millisecond, 4 * time.Second
	peers := []struct {
		name    string
		n, size int
		// open connects the peer; the function it returns waits for the stalled write.
		open func(t *testing.T, f *guardFixture) (started func())
	}{
		{"websocket", 32, 512 << 10, func(t *testing.T, f *guardFixture) func() {
			_, err := f.dial(t, "", nil)
			require.NoError(t, err)
			return func() {}
		}},
		{"polling", 4, 16 << 20, func(t *testing.T, f *guardFixture) func() {
			sid := openPolling(t, f.url)
			c, err := net.Dial("tcp", strings.TrimPrefix(f.url, "http://"))
			require.NoError(t, err)
			t.Cleanup(func() { _ = c.Close() })
			_, err = io.WriteString(c, "GET /?EIO=4&transport=polling&sid="+sid+" HTTP/1.1\r\nHost: x\r\n\r\n")
			require.NoError(t, err)
			return func() {
				head := make([]byte, len("HTTP/1.1 200"))
				require.NoError(t, c.SetReadDeadline(time.Now().Add(time.Minute)))
				_, err := io.ReadFull(c, head)
				require.NoError(t, err, "the poll response did not start")
				require.Equal(t, "HTTP/1.1 200", string(head))
			}
		}},
	}
	transports := func(d time.Duration) []transport.Transport {
		return []transport.Transport{&polling.Transport{WriteTimeout: d}, &websocket.Transport{WriteTimeout: d}}
	}
	for _, tc := range []struct {
		name    string
		opts    engineio.Options
		bounded bool
	}{
		{"options", engineio.Options{WriteTimeout: timeout, Transports: transports(-1)}, true},
		{"zero options", engineio.Options{Transports: transports(timeout)}, true},
		{"negative options", engineio.Options{WriteTimeout: -1, Transports: transports(timeout)}, true},
		{"negative transport", engineio.Options{Transports: transports(-1)}, false},
	} {
		for _, peer := range peers {
			t.Run(tc.name+"/"+peer.name, func(t *testing.T) {
				opts := tc.opts
				f := newGuardFixture(t, &opts)
				started := peer.open(t, f)
				conn := f.accept(t)
				go func() { _ = readAll(conn) }()
				errs := stallWriters(conn, peer.n, peer.size)
				started()
				if !tc.bounded {
					returned := 0
					for wait := time.After(3 * timeout); returned < peer.n; returned++ {
						select {
						case err := <-errs:
							require.NoError(t, err, "a write failed with WriteTimeout disabled")
						case <-wait:
							require.Empty(t, f.rec.Find("engineio: session close"))
							return // writers are blocked; the cleanup closes the peer
						}
					}
					t.Fatal("every write returned with WriteTimeout disabled")
				}
				failed, deadline := 0, time.After(timeout+margin)
				for i := 0; i < peer.n; i++ {
					select {
					case err := <-errs:
						if err != nil {
							failed++
						}
					case <-deadline:
						t.Fatalf("%d of %d writers still blocked", peer.n-i, peer.n)
					}
				}
				require.NotZero(t, failed)
				for len(f.rec.Find("engineio: session close")) == 0 { // within the same bound
					select {
					case <-deadline:
						t.Fatal("the session is still open")
					case <-time.After(time.Millisecond):
					}
				}
				require.Equal(t, "transport error", f.rec.Find("engineio: session close")[0]["reason"])
			})
		}
	}
}

// TestPollingWriteTimeoutSparesPollWait: WriteTimeout bounds the write of a response, not
// the wait for the next poll. A packet queued while the client waits longer than
// WriteTimeout, and within the heartbeat, before its next GET is delivered on that GET;
// a GET held open longer than WriteTimeout before a packet is queued delivers it too.
// NextWriter returns only once a poll waits at the server, so the held GET is pending
// before its packet exists. The GETs reuse the keep-alive connection of the handshake.
func TestPollingWriteTimeoutSparesPollWait(t *testing.T) {
	const timeout = 100 * time.Millisecond
	f := newGuardFixture(t, &engineio.Options{WriteTimeout: timeout})
	sid := openPolling(t, f.url)
	conn := f.accept(t)
	poll := func() string {
		resp, err := http.Get(f.url + "/?EIO=4&transport=polling&sid=" + sid)
		if err != nil {
			return err.Error()
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return string(body)
	}

	writeLater(conn, "queued")
	time.Sleep(3 * timeout)
	require.Equal(t, "4queued", poll(), "a GET after a pause")

	held := make(chan string, 1)
	go func() { held <- poll() }()
	w, err := conn.NextWriter(frame.String) // the GET is pending
	require.NoError(t, err)
	time.Sleep(3 * timeout)
	_, err = w.Write([]byte("held"))
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.Equal(t, "4held", <-held, "a GET held open")
}
