package engineio_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// TestPollingUpload: a POST whose body arrives slowly, on the clock of the bubble, with a PingInterval
// of 300 ms and a PingTimeout of 400 ms. A polling client cannot answer a PING beside its upload,
// because a second POST ends the session, so the ping timeout bounds the upload: a body that is
// complete before it is delivered whole, and one that is not costs the session, however steadily it
// arrives. Its handler returns at the read deadline of the session. Times are from the first PING.
func TestPollingUpload(t *testing.T) {
	const slack = 40 * ms
	for _, tc := range []struct {
		name        string
		init        time.Duration // how long ConnInitor runs, before OPEN
		readTimeout time.Duration // of the http.Server
		timeout     time.Duration // RequestBodyTimeout; 30 s when zero
		start       time.Duration // of the POST, which has one byte at once
		every       time.Duration // between the other bytes
		bytes       int
		pong        time.Duration // of another POST with a PONG

		delivered time.Duration // zero: the message is not
		handled   time.Duration
		pings     []time.Duration
		closed    time.Duration
		reason    string
	}{
		{name: "alive", start: -250 * ms, every: 50 * ms, bytes: 10, pong: 300 * ms,
			delivered: 200 * ms, handled: 200 * ms, pings: []time.Duration{0, 600 * ms}, closed: 1000 * ms, reason: "ping timeout"},
		// The session is 600 ms older than its opening, so a deadline that counted from its creation
		// would pass 200 ms before the PING.
		{name: "alive, slow ConnInitor", init: 600 * ms, start: -250 * ms, every: 50 * ms, bytes: 10, pong: 300 * ms,
			delivered: 200 * ms, handled: 200 * ms, pings: []time.Duration{0, 600 * ms}, closed: 1000 * ms, reason: "ping timeout"},
		{name: "alive, longer than ReadTimeout", readTimeout: 200 * ms, start: 100 * ms, every: 25 * ms, bytes: 11,
			delivered: 350 * ms, handled: 350 * ms, pings: []time.Duration{0}, closed: 750 * ms, reason: "ping timeout"},
		{name: "longer than RequestBodyTimeout", timeout: 200 * ms, start: 100 * ms, every: 50 * ms, bytes: 1000,
			handled: 300 * ms, pings: []time.Duration{0}, closed: 300 * ms, reason: "transport error"},
		{name: "without an end, no RequestBodyTimeout", timeout: -1, start: -50 * ms, every: 10 * ms, bytes: 1000,
			handled: 700 * ms, pings: []time.Duration{0}, closed: 400 * ms, reason: "ping timeout"},
		{name: "PONG beside it", start: 100 * ms, every: 50 * ms, bytes: 1000, pong: 200 * ms,
			handled: 700 * ms, pings: []time.Duration{0}, closed: 200 * ms, reason: "transport error"},
		{name: "without an end", start: -50 * ms, every: 10 * ms, bytes: 1000,
			handled: 700 * ms, pings: []time.Duration{0}, closed: 400 * ms, reason: "ping timeout"},
		{name: "stalled", start: -50 * ms, every: 5 * time.Second, bytes: 2,
			handled: 700 * ms, pings: []time.Duration{0}, closed: 400 * ms, reason: "ping timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				type event struct {
					at   time.Time
					text string
				}
				handled, closed, messages := make(chan event, 1), make(chan event, 1), make(chan event, 1)
				var failure error // of the session, before closed
				srv := engineio.NewServer(&engineio.Options{PingInterval: 300 * ms, PingTimeout: 400 * ms,
					Transports: []transport.Transport{&polling.Transport{RequestBodyTimeout: tc.timeout}, websocket.Default},
					ConnInitor: func(*http.Request, engineio.Conn) { time.Sleep(tc.init) }, Hooks: &engineio.Hooks{
						SessionClose: func(_ context.Context, _ engineio.SessionInfo, r engineio.CloseReason, err error, _ time.Duration) {
							failure = err
							closed <- event{time.Now(), string(r)}
						},
					}})
				ln := make(pipeListener)
				web := &http.Server{ReadTimeout: tc.readTimeout, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					srv.ServeHTTP(w, r)
					if r.ContentLength == int64(tc.bytes) {
						handled <- event{at: time.Now()}
					}
				})}
				go func() { _ = web.Serve(ln) }()
				peer := &pipePeer{ln: ln, polling: true}
				var sender sync.WaitGroup
				defer func() {
					_ = srv.Close()
					synctest.Wait()
					close(ln)
					_ = web.Close()
					peer.close()
					sender.Wait() // its next byte fails now
					// net/http keeps a connection for 500 ms after the answer to a body that it has not read.
					time.Sleep(time.Second)
				}()
				peer.open(t, false)
				first := time.Now().Add(300 * ms)
				conn, err := srv.Accept()
				require.NoError(t, err)
				go func() {
					for {
						_, r, err := conn.NextReader()
						if err != nil {
							return
						}
						data, _ := io.ReadAll(r)
						messages <- event{time.Now(), string(data)}
						_ = r.Close()
					}
				}()

				body := "4" + strings.Repeat("x", tc.bytes-1)
				time.Sleep(time.Until(first.Add(tc.start)))
				answered := make(chan string, 1)
				upload := peer.dial()
				go func() {
					resp, err := http.ReadResponse(bufio.NewReader(upload), nil)
					if err != nil {
						answered <- err.Error()
						return
					}
					answered <- resp.Status
				}()
				sender.Go(func() {
					_, err := fmt.Fprintf(upload, "POST %s HTTP/1.1\r\nHost: pipe\r\nContent-Length: %d\r\n\r\n%s", peer.path, tc.bytes, body[:1])
					for i := 1; i < tc.bytes && err == nil; i++ {
						time.Sleep(tc.every)
						_, err = io.WriteString(upload, body[i:i+1])
					}
				})
				if tc.pong > 0 {
					time.Sleep(time.Until(first.Add(tc.pong)))
					_, _ = peer.request(http.MethodPost, "3", 0)
				}

				near := func(what string, want time.Duration, got time.Time) {
					t.Helper()
					require.InDelta(t, want.Milliseconds(), got.Sub(first).Milliseconds(), float64(slack/ms), what)
				}
				end := receive(t, closed, "end of the session")
				near("end of the session", tc.closed, end.at)
				require.Equal(t, tc.reason, end.text)
				near("end of the handler", tc.handled, receive(t, handled, "end of the handler").at)
				status := "400 Bad Request"
				if tc.timeout > 0 {
					status = "408 Request Timeout"
					require.ErrorContains(t, failure, "http request timeout")
				}
				if tc.delivered > 0 {
					status = "200 OK"
					m := receive(t, messages, "message")
					near("message", tc.delivered, m.at)
					require.Equal(t, body[1:], m.text)
				}
				require.Empty(t, messages)
				require.Equal(t, status, receive(t, answered, "answer"))
				pings := peer.pinged()
				require.Len(t, pings, len(tc.pings))
				for i, want := range tc.pings {
					near("PING", want, pings[i])
				}
			})
		})
	}
}

// TestOptionsRequestBodyTimeout: a positive Options.RequestBodyTimeout is the limit of a POST body in
// place of that of the polling transport, whatever that is; zero or a negative value keeps the one of the
// transport, also none. The body arrives steadily and has no end, on the clock of the bubble: at the limit
// the POST gets 408 and the session closes, and without a limit the ping timeout closes it.
func TestOptionsRequestBodyTimeout(t *testing.T) {
	const ping = time.Minute // PingInterval and PingTimeout
	for _, tr := range []struct {
		name       string
		transports []transport.Transport
		limit      time.Duration // zero: none
	}{
		{"default transports", nil, 30 * time.Second},
		{"zero transport", []transport.Transport{&polling.Transport{}}, 30 * time.Second},
		{"positive transport", []transport.Transport{&polling.Transport{RequestBodyTimeout: 10 * time.Second}}, 10 * time.Second},
		{"negative transport", []transport.Transport{&polling.Transport{RequestBodyTimeout: -1}}, 0},
	} {
		for _, option := range []time.Duration{200 * ms, 45 * time.Second, 0, -1} {
			limit := tr.limit
			if option > 0 {
				limit = option
			}
			t.Run(fmt.Sprintf("%s/options %v", tr.name, option), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					type end struct {
						at     time.Time
						reason engineio.CloseReason
						err    error
					}
					closed := make(chan end, 1)
					srv := engineio.NewServer(&engineio.Options{PingInterval: ping, PingTimeout: ping,
						RequestBodyTimeout: option, Transports: tr.transports, Hooks: &engineio.Hooks{
							SessionClose: func(_ context.Context, _ engineio.SessionInfo, r engineio.CloseReason, err error, _ time.Duration) {
								closed <- end{time.Now(), r, err}
							},
						}})
					ln := make(pipeListener)
					web := &http.Server{Handler: srv}
					go func() { _ = web.Serve(ln) }()
					peer := &pipePeer{ln: ln, polling: true}
					var sender sync.WaitGroup
					defer func() {
						_ = srv.Close()
						synctest.Wait()
						close(ln)
						_ = web.Close()
						peer.close()
						sender.Wait() // its next byte fails now
						// net/http keeps a connection for 500 ms after the answer to a body that it has not read.
						time.Sleep(time.Second)
					}()
					peer.open(t, false)
					conn, err := srv.Accept()
					require.NoError(t, err)
					go func() { _ = readAll(conn) }()

					start := time.Now()
					upload := peer.dial()
					answered := make(chan string, 1)
					go func() {
						resp, err := http.ReadResponse(bufio.NewReader(upload), nil)
						if err != nil {
							answered <- err.Error()
							return
						}
						answered <- resp.Status
					}()
					sender.Go(func() {
						_, err := fmt.Fprintf(upload, "POST %s HTTP/1.1\r\nHost: pipe\r\nContent-Length: 100000\r\n\r\n4", peer.path)
						for err == nil {
							time.Sleep(50 * ms)
							_, err = io.WriteString(upload, "x")
						}
					})

					want, reason, status := limit, engineio.CloseTransportError, "408 Request Timeout"
					if limit == 0 {
						want, reason, status = 2*ping, engineio.ClosePingTimeout, "400 Bad Request"
					}
					wait := time.After(4 * ping) // the handler returns 3 minutes after OPEN at the latest
					var got end
					select {
					case got = <-closed:
					case <-wait:
						t.Fatal("the session has not ended")
					}
					require.InDelta(t, want.Milliseconds(), got.at.Sub(start).Milliseconds(), 40, "end of the session")
					require.Equal(t, reason, got.reason)
					if limit > 0 {
						require.ErrorContains(t, got.err, "http request timeout")
					}
					select {
					case got := <-answered:
						require.Equal(t, status, got)
					case <-wait:
						t.Fatal("no answer to the POST")
					}
				})
			})
		}
	}
}
