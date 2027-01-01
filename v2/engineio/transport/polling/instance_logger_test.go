package polling

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// blockingHandler blocks in the record msg until release is closed.
type blockingHandler struct {
	msg              string
	entered, release chan struct{}
}

func (blockingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h blockingHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == h.msg {
		h.entered <- struct{}{}
		<-h.release
	}
	return nil
}
func (h blockingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h blockingHandler) WithGroup(string) slog.Handler      { return h }

// TestInstanceLoggerClientFailure blocks in the record of a failure of the client. The
// connection has ended by then: its reader returns, its requests are canceled, the body of the
// response is released, and CloseSession finds posting free.
func TestInstanceLoggerClientFailure(t *testing.T) {
	const open = `0{"sid":"x","upgrades":[],"pingInterval":25000,"pingTimeout":20000}`
	for _, tc := range []struct {
		name, msg   string
		request     string // the one that fails: open, poll or post
		status      int
		contentType string
		body        io.Reader
		goesOn      bool // the failure does not end the connection
	}{
		{"content type of the open response", "engineio: unsupported content type", "open", 200, "text/html", strings.NewReader(open), false},
		{"status of the open response", "engineio: get request failed", "open", 500, contentType, strings.NewReader(open), false},
		{"malformed open response", "engineio: get response unusable", "open", 200, contentType, strings.NewReader("9"), false},
		{"content type of a poll", "engineio: unsupported content type", "poll", 200, "text/html", strings.NewReader("6"), false},
		{"status of a poll", "engineio: get request failed", "poll", 500, contentType, strings.NewReader("6"), false},
		{"malformed poll", "engineio: get response unusable", "poll", 200, contentType, strings.NewReader("9"), false},
		{"status of a POST", "engineio: post request failed", "post", 500, contentType, strings.NewReader("no"), false},
		{"body of a POST", "engineio: discard body failed", "post", 200, contentType, iotest.ErrReader(errors.New("cut off")), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &closeNotifyBody{Reader: tc.body, closed: make(chan struct{})}
			client := &http.Client{Transport: dialOpenRoundTripper(func(r *http.Request) (*http.Response, error) {
				request := "poll"
				if r.Method == http.MethodPost {
					request = "post"
				} else if r.URL.Query().Get("sid") == "" {
					request = "open"
				}
				answer := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {contentType}}, Body: io.NopCloser(strings.NewReader("ok"))}
				switch request {
				case tc.request:
					answer.StatusCode, answer.Body = tc.status, body
					answer.Header.Set("Content-Type", tc.contentType)
				case "open":
					answer.Body = io.NopCloser(strings.NewReader(open))
				case "poll":
					<-r.Context().Done()
					return nil, r.Context().Err()
				}
				return answer, nil
			})}
			conn, err := (&Transport{Client: client}).Dial(&url.URL{Scheme: "http", Host: "host"}, nil)
			require.NoError(t, err)
			c := conn.(*clientConn)
			h := blockingHandler{tc.msg, make(chan struct{}, 1), make(chan struct{})}
			internal.SetLogger(c, slog.New(h))
			defer close(h.release)
			defer func() { _ = c.Close() }()

			ended := make(chan error, 1)
			go func() {
				_, err := c.Open()
				if err == nil && tc.request == "post" {
					var w io.WriteCloser
					if w, err = c.NextWriter(frame.String, packet.MESSAGE); err == nil {
						err = w.Close()
					}
				}
				if err == nil {
					_, _, _, err = c.NextReader()
				}
				ended <- err
			}()
			in := func(what string, ch <-chan struct{}) {
				t.Helper()
				select {
				case <-ch:
				case <-time.After(5 * time.Second):
					t.Fatal(what)
				}
			}
			in("no record", h.entered)
			in("the body is not released", body.closed)
			// servePost holds posting until it sees the end.
			require.Eventually(t, c.posting.TryLock, 5*time.Second, time.Millisecond, "the record is written under posting")
			c.posting.Unlock()
			if tc.goesOn {
				return
			}
			in("the requests go on", c.ctx.Done())
			select {
			case err := <-ended:
				require.Error(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("the reader waits for the handler")
			}
		})
	}
}

// TestInstanceLoggerPollOverlap: the session has ended when the server is told of a poll that came
// while another one waited.
func TestInstanceLoggerPollOverlap(t *testing.T) {
	c := handshakeConn()
	entered, release := make(chan struct{}, 1), make(chan struct{})
	internal.SetRejected(c, func(*http.Request, string, error) { entered <- struct{}{}; <-release })
	served := make(chan struct{}, 2)
	for range 2 { // no data: one poll waits, and the other one overlaps it
		go func() {
			c.ServeHTTP(httptest.NewRecorder(), pollRequest(http.MethodGet))
			served <- struct{}{}
		}()
	}
	for _, ch := range []chan struct{}{entered, served} { // the poll that waits is answered
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("the session has not ended")
		}
	}
	require.True(t, c.Payload.Closed())
	close(release)
	<-served
}

// TestInstanceLoggerFallbackSecrets: a connection dialed without client.Dialer, or inside a
// type of the application, logs through logger.Log, also without the secrets of the URL. Not
// parallel: it sets slog.Default.
func TestInstanceLoggerFallbackSecrets(t *testing.T) {
	rec := logtest.NewRecorder()
	logtest.SetDefault(t, rec)
	client := &http.Client{Transport: dialOpenRoundTripper(func(*http.Request) (*http.Response, error) {
		return nil, io.ErrUnexpectedEOF
	})}
	conn, err := (&Transport{Client: client}).Dial(&url.URL{Scheme: "http", Host: "host", User: url.UserPassword("user", "passw0rd"), RawQuery: "token=t0ken"}, nil)
	require.NoError(t, err)
	_, err = conn.(interface {
		Open() (transport.ConnParameters, error)
	}).Open()
	require.Error(t, err)
	require.Equal(t, `get: Get "http://host": unexpected EOF`, rec.Wait(t, "engineio: get request failed")[0]["err"])
}

// answer is a polling response with status 200 and body.
func answer(body io.ReadCloser) *http.Response {
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {contentType}}, Body: body}
}

// TestInstanceLoggerBodyReleased: the client releases the body of a response that it logs
// nothing about: that of the open response, and that of a poll answered after Close.
func TestInstanceLoggerBodyReleased(t *testing.T) {
	const open = `0{"sid":"x","upgrades":[],"pingInterval":25000,"pingTimeout":20000}`
	for _, request := range []string{"open", "poll after Close"} {
		t.Run(request, func(t *testing.T) {
			var c *clientConn
			body := &closeNotifyBody{closed: make(chan struct{})}
			client := &http.Client{Transport: dialOpenRoundTripper(func(r *http.Request) (*http.Response, error) {
				switch {
				case r.URL.Query().Get("sid") == "" && request == "open":
					body.Reader = strings.NewReader(open)
				case r.URL.Query().Get("sid") == "":
					return answer(io.NopCloser(strings.NewReader(open))), nil
				case request == "open":
					<-r.Context().Done()
					return nil, r.Context().Err()
				default: // the answer comes although Close has canceled the request
					_ = c.Close()
					body.Reader = strings.NewReader("6")
				}
				return answer(body), nil
			})}
			conn, err := (&Transport{Client: client}).Dial(&url.URL{Scheme: "http", Host: "host"}, nil)
			require.NoError(t, err)
			c = conn.(*clientConn)
			internal.SetLogger(c, slog.New(logtest.NewRecorder()))
			defer func() { _ = c.Close() }()
			_, err = c.Open()
			require.NoError(t, err)
			select {
			case <-body.closed:
			case <-time.After(5 * time.Second):
				t.Fatal("the body is not released")
			}
		})
	}
}

// TestInstanceLoggerCloseFailure: the client logs why the CLOSE packet that follows a poll
// response it cannot use did not reach the server, or what the answer to it left unread.
func TestInstanceLoggerCloseFailure(t *testing.T) {
	const open = `0{"sid":"x","upgrades":[],"pingInterval":25000,"pingTimeout":20000}`
	cut := errors.New("cut off")
	for _, tc := range []struct {
		name, msg string
		post      func() (*http.Response, error)
	}{
		{"request", "engineio: send close packet failed", func() (*http.Response, error) { return nil, cut }},
		{"body", "engineio: discard body failed", func() (*http.Response, error) {
			return answer(io.NopCloser(iotest.ErrReader(cut))), nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			posted := make(chan string, 1)
			client := &http.Client{Transport: dialOpenRoundTripper(func(r *http.Request) (*http.Response, error) {
				switch {
				case r.Method == http.MethodPost:
					sent, _ := io.ReadAll(r.Body)
					posted <- string(sent)
					return tc.post()
				case r.URL.Query().Get("sid") == "":
					return answer(io.NopCloser(strings.NewReader(open))), nil
				}
				return answer(io.NopCloser(strings.NewReader("9"))), nil // malformed
			})}
			conn, err := (&Transport{Client: client}).Dial(&url.URL{Scheme: "http", Host: "host"}, nil)
			require.NoError(t, err)
			c := conn.(*clientConn)
			c.bound = time.Minute // the CLOSE has all the time it needs
			rec := logtest.NewRecorder()
			internal.SetLogger(c, slog.New(rec))
			defer func() { _ = c.Close() }()
			_, err = c.Open()
			require.NoError(t, err)

			require.Contains(t, rec.Wait(t, tc.msg)[0]["err"], cut.Error())
			require.Equal(t, "1", <-posted, "the POST is the CLOSE packet")
			rec.Wait(t, "engineio: get response unusable")
		})
	}
}

// TestInstanceLoggerOwnCancel: the client cancels its requests, because it refuses a poll
// response or is closed, which fails the read of the rest of a response. That failure has no
// record; the refusal has its own.
func TestInstanceLoggerOwnCancel(t *testing.T) {
	const open = `0{"sid":"x","upgrades":[],"pingInterval":25000,"pingTimeout":20000}`
	for _, refused := range []string{http.MethodGet, http.MethodPost} {
		t.Run(refused, func(t *testing.T) {
			body, reading := &closeNotifyBody{closed: make(chan struct{})}, make(chan struct{}, 1)
			client := &http.Client{Transport: dialOpenRoundTripper(func(r *http.Request) (*http.Response, error) {
				switch {
				case r.URL.Query().Get("sid") == "":
					return answer(io.NopCloser(strings.NewReader(open))), nil
				case r.Method != refused:
					<-r.Context().Done()
					return nil, r.Context().Err()
				}
				body.Reader = canceledReader{r.Context(), reading}
				resp := answer(body)
				resp.StatusCode = http.StatusInternalServerError
				return resp, nil
			})}
			conn, err := (&Transport{Client: client}).Dial(&url.URL{Scheme: "http", Host: "host"}, nil)
			require.NoError(t, err)
			c := conn.(*clientConn)
			rec := logtest.NewRecorder()
			internal.SetLogger(c, slog.New(rec))
			defer func() { _ = c.Close() }()
			_, err = c.Open()
			require.NoError(t, err)
			if refused == http.MethodPost {
				w, err := c.NextWriter(frame.String, packet.MESSAGE)
				require.NoError(t, err)
				require.NoError(t, w.Close())
				<-reading
				require.NoError(t, c.Close())
			}
			select {
			case <-body.closed:
			case <-time.After(5 * time.Second):
				t.Fatal("the body is not released")
			}
			logtest.Quiesce(t) // the record would follow the release
			var msgs []string
			for _, m := range rec.Find("") {
				msgs = append(msgs, m["msg"])
			}
			require.Equal(t, map[string][]string{http.MethodGet: {"engineio: get request failed"}}[refused], msgs)
		})
	}
}

// canceledReader fails as the body of a response does once its request is canceled, after the
// cancel.
type canceledReader struct {
	ctx     context.Context
	reading chan<- struct{}
}

func (r canceledReader) Read([]byte) (int, error) {
	r.reading <- struct{}{}
	<-r.ctx.Done()
	return 0, r.ctx.Err()
}
