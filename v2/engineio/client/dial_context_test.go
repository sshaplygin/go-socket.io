package client

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// openPacket opens a session that needs no PING during a test.
const openPacket = `0{"sid":"s","upgrades":[],"pingInterval":3600000,"pingTimeout":3600000}`

// bound ends a wait that only a failure lets pass.
const bound = 10 * time.Second

func receive[T any](t *testing.T, from <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-from:
		return v
	case <-time.After(bound):
		t.Fatalf("no %s", what)
	}
	panic("unreachable")
}

// funcTransport is a transport of the application, which takes no context.
type funcTransport struct {
	name string
	dial func() (transport.Conn, error)
}

func (f funcTransport) Name() string                                       { return f.name }
func (f funcTransport) Dial(*url.URL, http.Header) (transport.Conn, error) { return f.dial() }
func (f funcTransport) Accept(http.ResponseWriter, *http.Request) (transport.Conn, error) {
	panic("unused")
}

// openConn is a connection whose NextReader returns what next does. It counts its closes.
type openConn struct {
	transport.Conn
	next   func() (io.ReadCloser, error)
	closed chan struct{}
	once   sync.Once
}

func newOpenConn(next func() (io.ReadCloser, error)) *openConn {
	return &openConn{next: next, closed: make(chan struct{})}
}

func (c *openConn) NextReader() (frame.Type, packet.Type, io.ReadCloser, error) {
	r, err := c.next()
	return frame.String, packet.OPEN, r, err
}
func (c *openConn) SetReadDeadline(time.Time) error { return nil }
func (c *openConn) Close() error                    { c.once.Do(func() { close(c.closed) }); return nil }

func opened() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(openPacket[1:])), nil }

// dialing is a DialContext on a goroutine, without a bound of its own.
func dialing(ctx context.Context, url string, log *slog.Logger, ts ...transport.Transport) <-chan error {
	errs := make(chan error, 1)
	go func() {
		c, err := (&Dialer{Transports: ts, HandshakeTimeout: -1, Logger: log}).DialContext(ctx, url, http.Header{"X-Test": {"1"}})
		if err == nil {
			_ = c.Close()
		}
		errs <- err
	}()
	return errs
}

// TestDialContext: the end of ctx ends a dial at once in each of its steps, although it has no
// other bound, and no further transport is tried. After the return it has no effect.
func TestDialContext(t *testing.T) {
	next := func(t *testing.T) transport.Transport { // tried after the one of the case
		return funcTransport{"next", func() (transport.Conn, error) {
			t.Error("the next transport is tried")
			return nil, errBroken
		}}
	}
	// cancelled ends ctx once at is closed or has a value, and checks the error of the dial.
	cancelled := func(t *testing.T, url string, at <-chan struct{}, tr transport.Transport) {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		rec := logtest.NewRecorder()
		errs := dialing(ctx, url, slog.New(rec), next(t), tr)
		receive(t, at, "step to end the dial in")
		cancel()
		require.ErrorIs(t, receive(t, errs, "end of the dial"), context.Canceled)
		failed := rec.Find("engineio: transport dial failed")
		require.Len(t, failed, 1)
		require.Equal(t, slog.LevelDebug.String(), failed[0]["level"], "the caller has the error")
	}

	t.Run("ended before", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := (&Dialer{Transports: []transport.Transport{next(t)}}).DialContext(ctx, "http://host", nil)
		require.ErrorIs(t, err, context.Canceled)
	})

	for _, tr := range []struct {
		name string
		make func(proxy *url.URL) (transport.Transport, func())
	}{
		{"polling", func(proxy *url.URL) (transport.Transport, func()) {
			rt := &http.Transport{Proxy: http.ProxyURL(proxy)}
			return &polling.Transport{Client: &http.Client{Transport: rt}}, rt.CloseIdleConnections
		}},
		{"websocket", func(proxy *url.URL) (transport.Transport, func()) {
			wt := &websocket.Transport{}
			if proxy != nil {
				wt.Proxy = func(*http.Request) (*url.URL, error) { return proxy, nil }
			}
			return wt, func() {}
		}},
	} {
		t.Run(tr.name, func(t *testing.T) {
			run := func(name string, proxied bool, serve func(t *testing.T, at chan<- struct{}) string) {
				t.Run(name, func(t *testing.T) {
					t.Cleanup(func() { logtest.Quiesce(t) })
					at := make(chan struct{}, 1)
					addr := serve(t, at)
					var proxy *url.URL
					if proxied {
						proxy, addr = &url.URL{Scheme: "http", Host: strings.TrimPrefix(addr, "http://")}, "http://host.invalid"
					}
					conn, idle := tr.make(proxy)
					defer idle()
					cancelled(t, addr, at, conn)
				})
			}
			// The connect waits for the address of its host.
			run("connect", false, func(t *testing.T, at chan<- struct{}) string {
				was := net.DefaultResolver
				t.Cleanup(func() { net.DefaultResolver = was })
				ended, end := context.WithCancel(context.Background())
				t.Cleanup(end)
				net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
					select {
					case at <- struct{}{}:
					default:
					}
					select {
					case <-ctx.Done():
					case <-ended.Done():
					}
					return nil, errBroken
				}}
				return "http://host.invalid"
			})
			silent := func(t *testing.T, at chan<- struct{}) string { return silentListener(t, at) }
			run("handshake", false, silent)
			run("CONNECT to a proxy", true, silent)
			run("OPEN", false, func(t *testing.T, at chan<- struct{}) string {
				ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Query().Get("transport") == "polling" {
						w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
						_, _ = io.WriteString(w, openPacket[:5])
						w.(http.Flusher).Flush()
						at <- struct{}{}
						<-r.Context().Done()
						return
					}
					c, _, _, err := ws.UpgradeHTTP(r, w)
					if err != nil {
						return
					}
					defer func() { _ = c.Close() }()
					// Only a client that waits for OPEN answers a ping.
					_ = ws.WriteFrame(c, ws.NewPingFrame(nil))
					if _, err := ws.ReadHeader(c); err == nil {
						at <- struct{}{}
					}
					_, _ = io.Copy(io.Discard, c)
				}))
				t.Cleanup(ts.Close)
				return ts.URL
			})
		})
	}

	t.Run("deadline", func(t *testing.T) {
		t.Cleanup(func() { logtest.Quiesce(t) })
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		at := make(chan struct{}, 1)
		errs := dialing(ctx, silentListener(t, at), nil, next(t), &websocket.Transport{})
		require.ErrorIs(t, receive(t, errs, "end of the dial"), context.DeadlineExceeded)
	})

	// The dialer returns even if the transport does not. This is the transport alone.
	for _, proxied := range []bool{false, true} {
		t.Run(fmt.Sprintf("DialContext of the transport, proxy %v", proxied), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			at := make(chan struct{}, 1)
			u, err := url.Parse(silentListener(t, at))
			require.NoError(t, err)
			wt := &websocket.Transport{}
			if proxied {
				wt.Proxy, u = http.ProxyURL(u), &url.URL{Scheme: "http", Host: "host.invalid"}
			}
			errs := make(chan error, 1)
			go func() {
				_, err := wt.DialContext(ctx, u, nil)
				errs <- err
			}()
			receive(t, at, "request")
			cancel()
			require.ErrorIs(t, receive(t, errs, "end of the dial"), context.Canceled)
		})
	}

	// The transport goes on after the dial has ended. What it connects is closed.
	t.Run("transport without a context", func(t *testing.T) {
		t.Cleanup(func() { logtest.Quiesce(t) })
		at, release := make(chan struct{}), make(chan struct{})
		late := newOpenConn(opened)
		cancelled(t, "http://host", at, funcTransport{"late", func() (transport.Conn, error) {
			close(at)
			<-release
			return late, nil
		}})
		close(release)
		receive(t, late.closed, "close of the late connection")
	})
	t.Run("NetDial without a context", func(t *testing.T) {
		t.Cleanup(func() { logtest.Quiesce(t) })
		at, release := make(chan struct{}), make(chan struct{})
		here, there := net.Pipe()
		cancelled(t, "http://host", at, &websocket.Transport{NetDial: func(string, string) (net.Conn, error) {
			close(at)
			<-release
			return here, nil
		}})
		close(release)
		_, err := io.Copy(io.Discard, there)
		require.NoError(t, err, "the late connection is closed")
	})
	t.Run("connection that does not end its read", func(t *testing.T) {
		t.Cleanup(func() { logtest.Quiesce(t) })
		at, release := make(chan struct{}), make(chan struct{})
		conn := newOpenConn(func() (io.ReadCloser, error) { close(at); <-release; return nil, errBroken })
		cancelled(t, "http://host", at, funcTransport{"deaf", func() (transport.Conn, error) { return conn, nil }})
		receive(t, conn.closed, "close of the connection")
		close(release)
	})
	// OPEN arrives, but ctx has ended before.
	t.Run("ended with OPEN", func(t *testing.T) {
		t.Cleanup(func() { logtest.Quiesce(t) })
		ctx, cancel := context.WithCancel(context.Background())
		conn := newOpenConn(func() (io.ReadCloser, error) { cancel(); return opened() })
		errs := dialing(ctx, "http://host", nil, next(t), funcTransport{"open", func() (transport.Conn, error) { return conn, nil }})
		require.ErrorIs(t, receive(t, errs, "end of the dial"), context.Canceled)
		receive(t, conn.closed, "close of the connection")
	})

	// runtime.Goexit is a failed dial: the next transport is tried, and nothing stays open.
	exits := map[string]func(conn *openConn) (transport.Transport, *slog.Logger){
		"Dial": func(conn *openConn) (transport.Transport, *slog.Logger) {
			_ = conn.Close()
			return funcTransport{"exit", func() (transport.Conn, error) { runtime.Goexit(); return nil, nil }}, nil
		},
		"NetDial": func(conn *openConn) (transport.Transport, *slog.Logger) {
			_ = conn.Close()
			return &websocket.Transport{NetDial: func(string, string) (net.Conn, error) { runtime.Goexit(); return nil, nil }}, nil
		},
		"the wait for OPEN": func(conn *openConn) (transport.Transport, *slog.Logger) {
			conn.next = func() (io.ReadCloser, error) { runtime.Goexit(); return nil, nil }
			return funcTransport{"exit", func() (transport.Conn, error) { return conn, nil }}, nil
		},
		"the log handler": func(conn *openConn) (transport.Transport, *slog.Logger) {
			conn.next = func() (io.ReadCloser, error) { return brokenReader{strings.NewReader("")}, nil }
			return funcTransport{"exit", func() (transport.Conn, error) { return conn, nil }},
				slog.New(exitHandler{msg: "engineio: close reader failed"})
		},
	}
	for name, exit := range exits {
		t.Run("Goexit in "+name, func(t *testing.T) {
			t.Cleanup(func() { logtest.Quiesce(t) })
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			first := newOpenConn(nil)
			tr, log := exit(first)
			var tried atomic.Bool
			second := newOpenConn(opened)
			errs := dialing(ctx, "http://host", log, funcTransport{"next", func() (transport.Conn, error) {
				tried.Store(true)
				return second, nil
			}}, tr)
			require.NoError(t, receive(t, errs, "end of the dial"))
			require.True(t, tried.Load())
			receive(t, first.closed, "close of the connection of the failed attempt")
			require.ErrorIs(t, receive(t, dialing(ctx, "http://host", log, tr), "end of the dial"), errDialExited)
		})
	}

	for name, tr := range map[string]transport.Transport{
		"polling": &polling.Transport{Client: &http.Client{}}, "websocket": &websocket.Transport{},
		"websocket over a proxy": &websocket.Transport{Proxy: http.ProxyURL(tunnel(t))},
	} {
		t.Run("ended after the return, "+name, func(t *testing.T) {
			srv := engineio.NewServer(nil)
			ts := httptest.NewServer(srv)
			defer ts.Close()
			defer func() { _ = srv.Close() }()
			ctx, cancel := context.WithCancel(context.Background())
			header := http.Header{"X-Test": {"mine"}}
			cl, err := (&Dialer{Transports: []transport.Transport{next(t), tr}}).DialContext(ctx, ts.URL, header)
			require.NoError(t, err)
			cancel()
			header["X-Test"][0] = "changed" // the client has a copy
			conn, err := srv.Accept()
			require.NoError(t, err)
			defer func() { _ = conn.Close() }() // ends the POST of CLOSE, which waits for a reader
			require.Equal(t, "mine", conn.RemoteHeader().Get("X-Test"))
			for _, pair := range [][2]engineio.Conn{{cl, conn}, {conn, cl}} {
				wrote := make(chan error, 1)
				go func() {
					w, err := pair[0].NextWriter(frame.String)
					if err == nil {
						_, _ = io.WriteString(w, "hello")
						err = w.Close()
					}
					wrote <- err
				}()
				_, r, err := pair[1].NextReader()
				require.NoError(t, err)
				b, _ := io.ReadAll(r)
				require.NoError(t, r.Close())
				require.Equal(t, "hello", string(b))
				require.NoError(t, <-wrote)
			}
			require.NoError(t, cl.Close())
		})
	}
}

// tunnel serves one CONNECT.
func tunnel(t *testing.T) *url.URL {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var served sync.WaitGroup
	served.Go(func() {
		in, err := l.Accept()
		if err != nil {
			return
		}
		defer func() { _ = in.Close() }()
		br := bufio.NewReader(in)
		r, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		out, err := net.Dial("tcp", r.Host)
		if err != nil {
			return
		}
		defer func() { _ = out.Close() }()
		_, _ = io.WriteString(in, "HTTP/1.1 200 OK\r\n\r\n")
		served.Go(func() { _, _ = io.Copy(out, br); _ = out.Close() })
		_, _ = io.Copy(in, out)
	})
	t.Cleanup(func() { _ = l.Close(); served.Wait() })
	return &url.URL{Scheme: "http", Host: l.Addr().String()}
}

// silentListener accepts connections and answers nothing. It tells at that a request has arrived.
func silentListener(t *testing.T, at chan<- struct{}) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	ended, end := context.WithCancel(context.Background())
	var conns sync.WaitGroup
	conns.Go(func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			conns.Go(func() {
				defer func() { _ = c.Close() }()
				defer context.AfterFunc(ended, func() { _ = c.Close() })()
				if _, err := http.ReadRequest(bufio.NewReader(c)); err == nil {
					at <- struct{}{}
				}
				_, _ = io.Copy(io.Discard, c)
			})
		}
	})
	t.Cleanup(func() { _ = l.Close(); end(); conns.Wait() })
	return "http://" + l.Addr().String()
}

// exitHandler ends the goroutine of the record msg.
type exitHandler struct{ msg string }

func (exitHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h exitHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == h.msg {
		runtime.Goexit()
	}
	return nil
}
func (h exitHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h exitHandler) WithGroup(string) slog.Handler      { return h }
