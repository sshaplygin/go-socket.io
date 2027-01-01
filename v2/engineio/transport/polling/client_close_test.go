package polling

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// dialClosing connects a client to a server whose polls and POSTs are answered by poll and
// post, which may be nil: a poll then waits for its end and a POST is answered with "ok".
// The returned function lists the POST bodies in the order in which they arrived. prepare runs
// before the client connects.
//
// The connection waits a minute where it waits closeTimeout, so that a test fails on no machine
// because a request, or the test itself, took more than a second. dialBound is for the tests of
// closeTimeout.
func dialClosing(t *testing.T, poll, post http.HandlerFunc, prepare ...func(*clientConn)) (*clientConn, func() []string) {
	t.Helper()
	return dialBound(t, poll, post, append([]func(*clientConn){func(c *clientConn) { c.bound = time.Minute }}, prepare...)...)
}

// dialBound is dialClosing with the bound of Dial, closeTimeout.
func dialBound(t *testing.T, poll, post http.HandlerFunc, prepare ...func(*clientConn)) (*clientConn, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var bodies []string
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", contentType)
		switch {
		case r.URL.Query().Get("sid") == "":
			var open strings.Builder
			_, _ = transport.ConnParameters{SID: "sid", PingInterval: time.Minute, PingTimeout: time.Minute}.WriteTo(&open)
			_, _ = io.WriteString(w, "0"+open.String())
		case r.Method == http.MethodPost:
			b, _ := io.ReadAll(r.Body)
			mu.Lock()
			bodies = append(bodies, string(b))
			mu.Unlock()
			if post != nil {
				post(w, r)
			}
		case poll != nil:
			poll(w, r)
		default:
			<-r.Context().Done()
		}
	}))
	t.Cleanup(s.Close)
	u, err := url.Parse(s.URL)
	require.NoError(t, err)
	conn, err := (&Transport{Client: &http.Client{}}).Dial(u, nil)
	require.NoError(t, err)
	c := conn.(*clientConn)
	for _, f := range prepare {
		f(c)
	}
	t.Cleanup(func() { _ = c.Close() })
	_, err = c.Open()
	require.NoError(t, err)
	return c, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), bodies...)
	}
}

// TestClientCloseSession: the server has the CLOSE when CloseSession returns, once, and after
// the message whose POST was still in flight.
func TestClientCloseSession(t *testing.T) {
	c, posts := dialClosing(t, nil, func(http.ResponseWriter, *http.Request) { time.Sleep(50 * time.Millisecond) })
	w, err := c.NextWriter(frame.String, packet.MESSAGE)
	require.NoError(t, err)
	_, _ = io.WriteString(w, "bye")
	require.NoError(t, w.Close())

	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			assert.NoError(t, c.CloseSession())
			assert.Equal(t, []string{"4bye", "1"}, posts())
		})
	}
	wg.Wait()
	_, _, _, err = c.NextReader()
	assert.Equal(t, io.EOF, err)
	_, err = c.NextWriter(frame.String, packet.MESSAGE)
	assert.Equal(t, io.EOF, err)
}

// TestClientCloseSessionWithoutClosePacket: a connection that is not open yet, that Close has
// dropped, or whose request fails before CloseSession or while it waits, sends no CLOSE.
func TestClientCloseSessionWithoutClosePacket(t *testing.T) {
	t.Run("connection closed", func(t *testing.T) {
		c, posts := dialClosing(t, nil, nil)
		require.NoError(t, c.Close())
		require.NoError(t, c.CloseSession())
		assert.Empty(t, posts())
		select {
		case <-c.SendFailed():
			t.Error("a Close is no POST that failed")
		default:
		}
	})
	t.Run("poll failed", func(t *testing.T) {
		c, posts := dialClosing(t, func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "gone", http.StatusBadRequest) }, nil)
		_, _, _, err := c.NextReader()
		require.ErrorContains(t, err, "400")
		require.NoError(t, c.CloseSession())
		assert.Empty(t, posts())
	})
	for name, poll := range map[string]http.HandlerFunc{
		"no response": func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) },
		"wrong content type": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			_, _ = io.WriteString(w, "4a")
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, posts := dialClosing(t, poll, nil)
			_, _, _, err := c.NextReader()
			require.Error(t, err)
			require.NotEqual(t, io.EOF, err)
			require.NoError(t, c.CloseSession())
			assert.Empty(t, posts())
		})
	}
	t.Run("post in flight fails", func(t *testing.T) {
		arrived, release := make(chan struct{}), make(chan struct{})
		c, posts := dialClosing(t, nil, func(w http.ResponseWriter, _ *http.Request) {
			close(arrived)
			<-release
			http.Error(w, "gone", http.StatusBadRequest)
		})
		w, err := c.NextWriter(frame.String, packet.MESSAGE)
		require.NoError(t, err)
		_, _ = io.WriteString(w, "bye")
		require.NoError(t, w.Close())
		<-arrived
		closed := make(chan error, 1)
		go func() { closed <- c.CloseSession() }()
		_, _, _, err = c.NextReader() // CloseSession has closed the payload
		require.Equal(t, io.EOF, err)
		close(release)
		require.NoError(t, <-closed)
		assert.Equal(t, []string{"4bye"}, posts())
	})
	t.Run("not open", func(t *testing.T) {
		requests := 0
		s := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests++ }))
		u, err := url.Parse(s.URL)
		require.NoError(t, err)
		conn, err := (&Transport{Client: &http.Client{}}).Dial(u, nil)
		require.NoError(t, err)
		require.NoError(t, conn.(*clientConn).CloseSession())
		_, _, _, err = conn.NextReader()
		assert.Equal(t, io.EOF, err)
		s.Close() // waits for the handlers
		assert.Zero(t, requests)
	})
}

// TestClientUnusableResponse: a poll response that arrives with status 200 but cannot be used
// leaves the session open on the server. The client ends it with one CLOSE at once, without a
// call of CloseSession.
func TestClientUnusableResponse(t *testing.T) {
	for _, tc := range []struct {
		name string
		poll http.HandlerFunc
		err  error
	}{
		{"over MaxPayload", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "4"+strings.Repeat("a", payload.DefaultMaxPayload))
		}, payload.ErrTooLarge},
		{"over MaxPayload, without an end", func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "4"+strings.Repeat("a", payload.DefaultMaxPayload))
			w.(http.Flusher).Flush()
			<-r.Context().Done() // CLOSE does not wait for the rest of the body
		}, payload.ErrTooLarge},
		{"cut off", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "100")
			_, _ = io.WriteString(w, "4abc")
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}, io.ErrUnexpectedEOF},
		{"malformed", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "9") }, payload.ErrInvalidPayload},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, posts := dialClosing(t, tc.poll, nil)
			defer time.AfterFunc(5*time.Second, func() { _ = c.Close() }).Stop() // fails a reader that hangs
			_, _, _, err := c.NextReader()
			require.ErrorIs(t, err, tc.err)
			require.Eventually(t, func() bool { return len(posts()) > 0 }, 5*time.Second, time.Millisecond)
			require.NoError(t, c.CloseSession())
			assert.Equal(t, []string{"1"}, posts())
		})
	}
}

// TestClientCloseSessionFromReader: a reader that sees the end of the connection, by a failed
// request or by Close, and then calls CloseSession sends no CLOSE, although the requests are
// aborted only afterwards. The test holds the abort back until that CloseSession has returned.
func TestClientCloseSessionFromReader(t *testing.T) {
	gone := func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "gone", http.StatusBadRequest) }
	for name, poll := range map[string]http.HandlerFunc{"request failed": gone, "closed": nil} {
		t.Run(name, func(t *testing.T) {
			held, ended := atomic.Bool{}, make(chan struct{})
			c, posts := dialClosing(t, poll, nil, func(c *clientConn) {
				abort := c.cancel
				c.cancel = func() {
					if held.CompareAndSwap(false, true) {
						<-ended
					}
					abort()
				}
			})
			if poll == nil {
				go func() { _ = c.Close() }()
			}
			_, _, _, err := c.NextReader()
			require.Error(t, err)
			require.Eventually(t, held.Load, 5*time.Second, time.Millisecond)
			require.NoError(t, c.CloseSession())
			close(ended)
			assert.Empty(t, posts())
		})
	}
}

// TestClientCloseSessionSilentServer: a server that does not answer the CLOSE delays CloseSession by
// 1 s, and the reader not at all. The bound is that of Dial.
func TestClientCloseSessionSilentServer(t *testing.T) {
	c, posts := dialBound(t, nil, func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	start := time.Now()
	read := make(chan time.Duration, 1)
	go func() {
		_, _, _, err := c.NextReader()
		assert.Equal(t, io.EOF, err)
		read <- time.Since(start)
	}()
	require.NoError(t, c.CloseSession())
	took := time.Since(start)
	assert.GreaterOrEqual(t, took, time.Second)
	assert.Less(t, took, 3*time.Second)
	assert.Less(t, <-read, time.Second)
	assert.Equal(t, []string{"1"}, posts())
}

// TestPausedClientKeepsSession: a poll response that a paused client cannot use, because it is
// malformed or over the limit, ends nothing: the client sends no CLOSE, and after Resume the
// session goes on in both directions.
func TestPausedClientKeepsSession(t *testing.T) {
	for name, body := range map[string]string{
		"malformed":       "9",
		"over MaxPayload": "4" + strings.Repeat("a", payload.DefaultMaxPayload),
		"usable":          "4dropped", // Pause drops it too: the server sends it before it can know of the pause
	} {
		t.Run(name, func(t *testing.T) {
			polled, release, released := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var polls atomic.Int32
			c, all := dialClosing(t, func(w http.ResponseWriter, r *http.Request) {
				switch polls.Add(1) {
				case 1:
					close(polled)
					<-release
					_, _ = io.WriteString(w, body)
				case 2:
					_, _ = io.WriteString(w, "4after")
				default:
					<-r.Context().Done()
				}
			}, nil, func(c *clientConn) {
				c.httpClient = &http.Client{Transport: &closeNotifier{closed: released}}
			})
			posts := func() []string { // a pause ends the POST that waits for packets with a NOOP
				return slices.DeleteFunc(all(), func(body string) bool { return body == "6" })
			}
			<-polled
			c.Pause()
			close(release)
			<-released // the last step of the poll that Resume does not wait for
			assert.Empty(t, posts())
			assert.False(t, c.Closed())
			_, _, _, err := c.NextReader()
			require.Error(t, err, "paused")
			require.NotErrorIs(t, err, io.EOF)

			c.Resume()
			_, _, r, err := c.NextReader()
			require.NoError(t, err)
			b, _ := io.ReadAll(r)
			require.NoError(t, r.Close())
			assert.Equal(t, "after", string(b))
			w, err := c.NextWriter(frame.String, packet.MESSAGE)
			require.NoError(t, err)
			_, _ = io.WriteString(w, "answer")
			require.NoError(t, w.Close())
			require.NoError(t, c.CloseSession())
			assert.Equal(t, []string{"4answer", "1"}, posts())
		})
	}
}

// closeNotifier closes closed when the client closes the body of its second GET, the first poll
// after OPEN. The answers to POSTs do not count: a pause makes the client send one.
type closeNotifier struct {
	polls  atomic.Int32
	closed chan struct{}
}

func (n *closeNotifier) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(r)
	if err == nil && r.Method == http.MethodGet && n.polls.Add(1) == 2 {
		resp.Body = &notifiedBody{ReadCloser: resp.Body, closed: n.closed}
	}
	return resp, err
}

type notifiedBody struct {
	io.ReadCloser
	once   sync.Once
	closed chan struct{}
}

func (b *notifiedBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() { close(b.closed) })
	return err
}

// TestClientFailedPost: after a POST that fails the reader still gets what the poll in flight
// brings, and its failure then; no poll and no CLOSE follow. TestClientFailedPostBound has the bound
// of the poll.
func TestClientFailedPost(t *testing.T) {
	// start returns once the client knows of the failure. The poll then waits for a value of answer.
	start := func(t *testing.T) (c *clientConn, posts func() []string, answer chan string, polls *atomic.Int32) {
		c, posts, answer, polls = dialFailing(t, dialClosing)
		select {
		case <-c.SendFailed():
			t.Fatal("no POST has failed")
		default:
		}
		message(t, c, "a")
		select {
		case <-c.SendFailed(): // long before the poll ends
		case <-time.After(5 * time.Second):
			t.Fatal("the connection does not tell that it sends nothing any more")
		}
		require.True(t, c.lastPoll.Load())
		message(t, c, "b") // a writer is not held
		require.False(t, c.Closed())
		return c, posts, answer, polls
	}

	t.Run("answered", func(t *testing.T) {
		c, posts, answer, polls := start(t)
		answer <- "4one\x1e4two"
		assert.Equal(t, "one", read(t, c))
		assert.False(t, c.Closed(), "before the last packet")
		assert.Equal(t, "two", read(t, c)) // the connection ends with it, at any time from now on
		_, _, _, err := c.NextReader()
		require.ErrorContains(t, err, "400")
		_, err = c.NextWriter(frame.String, packet.MESSAGE)
		require.ErrorContains(t, err, "400")
		require.NoError(t, c.CloseSession())
		assert.Equal(t, []string{"4a"}, posts())
		assert.EqualValues(t, 1, polls.Load())
	})
	// Neither waits for the bound of the poll, which is a minute here.
	t.Run("CloseSession", func(t *testing.T) {
		c, posts, _, _ := start(t)
		begin := time.Now()
		require.NoError(t, c.CloseSession())
		assert.Less(t, time.Since(begin), 10*time.Second, "nothing is left to wait for")
		_, _, _, err := c.NextReader()
		require.Error(t, err)
		assert.Equal(t, []string{"4a"}, posts())
	})
	t.Run("Pause", func(t *testing.T) {
		c, _, _, _ := start(t)
		c.Pause()
		require.Eventually(t, c.Closed, 10*time.Second, time.Millisecond)
	})
}

// TestClientFailedPostBound: the poll in flight has closeTimeout, 1 s, after a POST that failed. The
// connection is that of Dial, and nothing but the bound has to pass within a time: the first step
// that the client cannot do without its bound is the failure of the POST.
func TestClientFailedPostBound(t *testing.T) {
	// ends tells whether the connection ended with the bound: not before 1 s, which holds on any
	// machine, and before 3 s.
	ends := func(t *testing.T, c *clientConn, begin time.Time) {
		t.Helper()
		require.Eventually(t, c.Closed, 10*time.Second, time.Millisecond, "the poll has no bound")
		took := time.Since(begin)
		assert.GreaterOrEqual(t, took, time.Second)
		assert.Less(t, took, 3*time.Second)
	}
	t.Run("not answered", func(t *testing.T) {
		c, posts, _, polls := dialFailing(t, dialBound)
		begin := time.Now()
		message(t, c, "a")
		ends(t, c, begin)
		_, _, _, err := c.NextReader()
		require.ErrorContains(t, err, "400")
		require.NoError(t, c.CloseSession())
		assert.Equal(t, []string{"4a"}, posts())
		assert.EqualValues(t, 1, polls.Load())
	})
	// The answer has arrived, and the reader goes on after the bound.
	t.Run("read late", func(t *testing.T) {
		c, _, answer, _ := dialFailing(t, dialBound)
		answer <- "4one\x1e4two"
		_, _, r, err := c.NextReader() // the client has the answer
		require.NoError(t, err)
		begin := time.Now()
		message(t, c, "a")
		ends(t, c, begin)
		b, _ := io.ReadAll(r)
		assert.Equal(t, "one", string(b))
		require.NoError(t, r.Close())
		assert.Equal(t, "two", read(t, c))
		_, _, _, err = c.NextReader()
		require.ErrorContains(t, err, "400")
	})
}

// dialFailing connects a client with dial, dialClosing or dialBound, to a server that answers every
// POST with 400 and the poll with a value of answer. It returns once the server has the poll.
func dialFailing(t *testing.T, dial func(*testing.T, http.HandlerFunc, http.HandlerFunc, ...func(*clientConn)) (*clientConn, func() []string)) (c *clientConn, posts func() []string, answer chan string, polls *atomic.Int32) {
	t.Helper()
	answer, polls = make(chan string, 1), new(atomic.Int32)
	c, posts = dial(t, func(w http.ResponseWriter, r *http.Request) {
		polls.Add(1)
		select {
		case body := <-answer:
			_, _ = io.WriteString(w, body)
		case <-r.Context().Done():
		}
	}, func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "gone", http.StatusBadRequest) })
	require.Eventually(t, func() bool { return polls.Load() == 1 }, 5*time.Second, time.Millisecond)
	return c, posts, answer, polls
}

// message writes one MESSAGE with data.
func message(t *testing.T, c *clientConn, data string) {
	t.Helper()
	w, err := c.NextWriter(frame.String, packet.MESSAGE)
	require.NoError(t, err)
	_, _ = io.WriteString(w, data)
	require.NoError(t, w.Close())
}

// read returns the data of the next packet.
func read(t *testing.T, c *clientConn) string {
	t.Helper()
	_, _, r, err := c.NextReader()
	require.NoError(t, err)
	b, _ := io.ReadAll(r)
	require.NoError(t, r.Close())
	return string(b)
}
