package client

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// farewell is a server over polling that ends the session while a POST of the client is open: it
// answers the waiting poll with body and that POST with 400. It is the RoundTripper of the client
// too, and so decides which of the two answers the client has first.
type farewell struct {
	body string
	last bool // the client has the 400 before it gets a byte of body

	answer chan string   // to the poll that waits
	read   func()        // called when the client has read body to its end
	whole  chan struct{} // which closes it
	failed chan struct{} // closed when the client has the 400
}

func (f *farewell) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
	switch {
	case r.URL.Query().Get("sid") == "":
		_, _ = io.WriteString(w, `0{"sid":"s","upgrades":[],"pingInterval":25000,"pingTimeout":20000,"maxPayload":1000000}`)
	case r.Method == http.MethodPost:
		switch b, _ := io.ReadAll(r.Body); string(b) {
		case "40":
			f.answer <- `40{"sid":"x"}`
		case `42["quit"]`:
			f.answer <- f.body
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, "ok")
	default:
		select {
		case body := <-f.answer:
			if body == f.body && f.last {
				<-f.failed
			}
			_, _ = io.WriteString(w, body)
		case <-r.Context().Done():
		}
	}
}

func (f *farewell) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(r)
	switch {
	case err != nil:
	case resp.StatusCode == http.StatusBadRequest:
		if !f.last {
			<-f.whole
		}
		close(f.failed)
	case r.Method == http.MethodGet:
		resp.Body = &farewellBody{ReadCloser: resp.Body, f: f}
	}
	return resp, err
}

// farewellBody is the body of a poll.
type farewellBody struct {
	io.ReadCloser
	f    *farewell
	size int
}

func (b *farewellBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if b.size += n; err == io.EOF && b.size == len(b.f.body) {
		b.f.read()
	}
	return n, err
}

// The server ends the session while the client emits over polling, so a POST fails beside the last
// answer to a poll. What that answer has is handled first: the events, and a DISCONNECT behind them,
// after which nobody dials again.
func TestFarewell(t *testing.T) {
	const events = 900
	run := func(t *testing.T, end string, last bool) (*Client, <-chan string) {
		noLeak(t)
		f := &farewell{
			body: "2\x1e" + strings.Repeat("42[\"e\"]\x1e", events) + end, last: last, // a PONG cannot be sent any more
			answer: make(chan string, 1), whole: make(chan struct{}), failed: make(chan struct{}),
		}
		f.read = sync.OnceFunc(func() { close(f.whole) })
		ts := httptest.NewServer(f)
		t.Cleanup(ts.Close)
		cl := dialer(t, ts.URL, &polling.Transport{Client: &http.Client{Transport: f}}, at(time.Hour))
		handled := 0
		require.NoError(t, cl.RegisterEvent("e", func(context.Context, socketio.Endpoint, socketio.RawEvent) error { handled++; return nil }))
		reasons := make(chan string, 1)
		cl.OnDisconnect(func(_ context.Context, _ *Client, reason string) {
			assert.Equal(t, events, handled)
			reasons <- reason
		})
		require.NoError(t, cl.Connect(bg))
		require.NoError(t, cl.SendPacket(bg, event(`["quit"]`)))
		return cl, reasons
	}
	for name, last := range map[string]bool{"the poll before the POST": false, "the POST before the poll": true} {
		t.Run(name, func(t *testing.T) {
			for range 10 {
				cl, reasons := run(t, "41", last)
				require.Equal(t, serverDisconnect, receive(t, reasons))
				(&fixture{t: t, cl: cl}).ended()
			}
			// Without a DISCONNECT the session is lost, once the events are handled.
			for range 10 {
				cl, reasons := run(t, `42["e2"]`, last)
				require.Equal(t, socketio.DisconnectReasonTransportError, receive(t, reasons))
				require.True(t, (&fixture{t: t, cl: cl}).looping())
			}
		})
	}
}

// A write that fails does not end the session before the reader has its end: what the server sent
// before is handled. When the reader has no end, the session ends with the reason of the write.
func TestFarewellWriter(t *testing.T) {
	for name, farewell := range map[string]bool{"DISCONNECT": true, "silence": false} {
		t.Run(name, func(t *testing.T) {
			b := &broken{Transport: websocket.Default, failed: make(chan struct{})}
			f := start(t, b, engineio.Options{}, at(time.Hour), WithWriteBufferSize(4))
			if !farewell {
				f.cl.options.lossTimeout = 50 * time.Millisecond
			}
			c := f.watch()
			p := f.connect("a")
			c.expect(t, "connect")
			b.down.Store(true)
			require.NoError(t, f.cl.SendPacket(bg, event(`["lost"]`)))
			receive(t, b.failed)
			if !farewell {
				c.expect(t, "disconnect: "+socketio.DisconnectReasonTransportError)
				require.True(t, f.looping())
				return
			}
			for range 20 { // far more than the queue has room for
				require.NoError(t, f.cl.SendPacket(bg, event(`["lost"]`)))
				f.queued(0)
			}
			p.send(`2["e"]`)
			p.ends("1")
			require.Contains(t, []string{"event", "event done"}, receive(t, c))
			c.expect(t, "disconnect: "+serverDisconnect)
			f.ended()
		})
	}
}

// broken is a transport whose connections read on when their writes fail.
type broken struct {
	transport.Transport
	down   atomic.Bool
	once   sync.Once
	failed chan struct{} // closed at the first write that fails
}

func (b *broken) Dial(u *url.URL, header http.Header) (transport.Conn, error) {
	conn, err := b.Transport.Dial(u, header)
	if err != nil {
		return nil, err
	}
	return &brokenConn{conn, b}, nil
}

type brokenConn struct {
	transport.Conn
	b *broken
}

func (c *brokenConn) NextWriter(ft frame.Type, pt packet.Type) (io.WriteCloser, error) {
	if c.b.down.Load() {
		c.b.once.Do(func() { close(c.b.failed) })
		return nil, errPrivate
	}
	return c.Conn.NextWriter(ft, pt)
}
