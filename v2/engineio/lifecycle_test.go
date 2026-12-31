package engineio_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/session"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

type requestKey struct{}

// named returns a header that names a request for the middlewares of these tests.
func named(name string) http.Header { return http.Header{"X-Request": {name}} }

// TestLifetimeContext: the context of a session carries the values of the context of the
// request that opened it. It has no deadline and is not done, although the middleware gave
// the request a deadline and cancelled it on return. An upgrade, whose request has another
// value, does not change it, and the end of the session does not cancel it.
func TestLifetimeContext(t *testing.T) {
	for _, name := range []string{"polling", "websocket", "upgrade"} {
		t.Run(name, func(t *testing.T) {
			served := make(chan context.Context, 2) // the context of each request, once it is served
			f := newGuardFixture(t, &engineio.Options{}, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					ctx := context.WithValue(r.Context(), requestKey{}, r.Header.Get("X-Request"))
					ctx, cancel := context.WithTimeout(ctx, time.Minute)
					next.ServeHTTP(w, r.WithContext(ctx))
					cancel()
					served <- ctx
				})
			})
			if name == "websocket" {
				_, err := f.dial(t, "", named("first"))
				require.NoError(t, err)
			} else {
				openPollingParams(t, f.url, named("first"))
			}
			conn := f.accept(t)
			require.Error(t, (<-served).Err(), "the request is over")
			ctx := conn.(engineio.Lifecycle).LifetimeContext()
			if name == "upgrade" {
				ws, err := f.dial(t, conn.ID(), named("second"))
				require.NoError(t, err)
				upgradeTo(t, ws, conn)
				require.Error(t, (<-served).Err())
				require.Equal(t, "first", ctx.Value(requestKey{}))
				ctx = conn.(engineio.Lifecycle).LifetimeContext()
			}

			require.Equal(t, "first", ctx.Value(requestKey{}))
			_, ok := ctx.Deadline()
			require.False(t, ok, "the context has a deadline")
			require.NoError(t, ctx.Err())
			require.NoError(t, conn.Close())
			require.NoError(t, ctx.Err())
			require.Nil(t, ctx.Done(), "the owner of the connection derives the context it cancels")
		})
	}
}

// TestCloseReason: CloseReason is empty while the session is open and then names its first
// cause, whatever closes the session afterwards. It is the reason of the close record.
func TestCloseReason(t *testing.T) {
	open := func(t *testing.T, tr transport.Transport) (*guardFixture, transport.Conn, engineio.Conn) {
		f := newGuardFixture(t, &engineio.Options{})
		cl := dialRaw(t, tr, f.url)
		conn := f.accept(t)
		require.Empty(t, conn.(engineio.Lifecycle).CloseReason())
		return f, cl, conn
	}
	requireReason := func(t *testing.T, f *guardFixture, conn engineio.Conn, want string) {
		t.Helper()
		require.Equal(t, want, conn.(engineio.Lifecycle).CloseReason())
		closes := f.rec.Wait(t, "engineio: session close")
		require.Len(t, closes, 1)
		require.Equal(t, want, closes[0]["reason"])
	}
	for _, tr := range []transport.Transport{polling.Default, websocket.Default} {
		for _, tc := range []struct {
			name, want string
			first      func(t *testing.T, cl transport.Conn, conn engineio.Conn)
		}{
			{"Close", "forced close", func(t *testing.T, _ transport.Conn, conn engineio.Conn) {
				require.NoError(t, conn.Close())
			}},
			{"CloseWithReason", "parse error", func(t *testing.T, _ transport.Conn, conn engineio.Conn) {
				require.NoError(t, conn.(engineio.Lifecycle).CloseWithReason("parse error"))
			}},
			{"CloseWithReason without a reason", "forced close", func(t *testing.T, _ transport.Conn, conn engineio.Conn) {
				require.NoError(t, conn.(engineio.Lifecycle).CloseWithReason(""))
			}},
			{"CLOSE of the client", "transport close", func(t *testing.T, cl transport.Conn, conn engineio.Conn) {
				writePacket(t, cl, packet.CLOSE, "")
				require.Equal(t, io.EOF, readAll(conn))
			}},
		} {
			t.Run(tr.Name()+"/"+tc.name, func(t *testing.T) {
				f, cl, conn := open(t, tr)
				tc.first(t, cl, conn)
				requireReason(t, f, conn, tc.want)
				_ = conn.(engineio.Lifecycle).CloseWithReason("a later reason")
				_ = conn.Close()
				require.Error(t, readAll(conn))
				requireReason(t, f, conn, tc.want)
			})
		}
		// The reader fails because of the close, and the closers race: one reason stays.
		t.Run(tr.Name()+"/concurrent", func(t *testing.T) {
			f, _, conn := open(t, tr)
			reasons := make(chan string)
			go func() { _ = readAll(conn); reasons <- conn.(engineio.Lifecycle).CloseReason() }()
			const closers = 8
			for i := range closers {
				go func() {
					_ = conn.(engineio.Lifecycle).CloseWithReason(fmt.Sprint("closer ", i))
					reasons <- conn.(engineio.Lifecycle).CloseReason()
				}()
			}
			want := <-reasons
			require.Contains(t, want, "closer ")
			for range closers {
				assert.Equal(t, want, <-reasons)
			}
			requireReason(t, f, conn, want)
		})
	}
}

// TestSetCloseReason: the reason that the owner sets is the one of the session whatever ends it
// later, unless a cause came first, and the session goes on until it is closed.
func TestSetCloseReason(t *testing.T) {
	for _, tr := range []transport.Transport{polling.Default, websocket.Default} {
		for name, end := range map[string]func(t *testing.T, cl transport.Conn, conn engineio.Conn){
			"the client leaves": func(t *testing.T, cl transport.Conn, conn engineio.Conn) {
				writePacket(t, cl, packet.CLOSE, "")
				require.Equal(t, io.EOF, readAll(conn))
			},
			"Close": func(t *testing.T, _ transport.Conn, conn engineio.Conn) { require.NoError(t, conn.Close()) },
		} {
			t.Run(tr.Name()+"/"+name, func(t *testing.T) {
				f := newGuardFixture(t, &engineio.Options{})
				cl := dialRaw(t, tr, f.url)
				conn := f.accept(t)
				l := conn.(engineio.Lifecycle)
				l.SetCloseReason("")
				l.SetCloseReason("shutting down")
				l.SetCloseReason("a later reason")
				require.Equal(t, "shutting down", l.CloseReason())

				writePacket(t, cl, packet.MESSAGE, "still open")
				_, r, err := conn.NextReader()
				require.NoError(t, err)
				got, err := io.ReadAll(r)
				require.NoError(t, err)
				require.NoError(t, r.Close())
				require.Equal(t, "still open", string(got))
				require.Empty(t, f.rec.Find("engineio: session close"))

				end(t, cl, conn)
				closes := f.rec.Wait(t, "engineio: session close")
				require.Len(t, closes, 1)
				require.Equal(t, "shutting down", closes[0]["reason"])
			})
		}
	}
}

// TestHandshakeRequest: HandshakeRequest is the request that opened the session, also when an
// upgrade has completed before Accept returned the session, and when a middleware changes the
// request after it was served. URL and RemoteHeader follow the upgrade.
func TestHandshakeRequest(t *testing.T) {
	for _, name := range []string{"polling", "websocket", "upgrade before Accept"} {
		t.Run(name, func(t *testing.T) {
			type seen struct{ host, addr string }
			served := make(chan seen, 2)
			inited := make(chan engineio.Conn, 1)
			opts := &engineio.Options{ConnInitor: func(_ *http.Request, c engineio.Conn) {
				assert.Equal(t, "first", c.(engineio.Lifecycle).HandshakeRequest().Header.Get("X-Request"))
				inited <- c
			}}
			f := newGuardFixture(t, opts, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					next.ServeHTTP(w, r)
					s := seen{r.Host, r.RemoteAddr}
					r.Header.Set("X-Request", "changed")
					r.URL.RawQuery, r.Host, r.RemoteAddr = "", "", ""
					served <- s
				})
			})
			tr, target := "polling", f.url+"/path/?EIO=4&token=first&token=again"
			if name == "websocket" {
				tr = "websocket"
				u, err := url.Parse(target)
				require.NoError(t, err)
				cl, err := websocket.Default.Dial(u, named("first"))
				require.NoError(t, err)
				t.Cleanup(func() { _ = cl.Close() })
			} else {
				req, err := http.NewRequest(http.MethodGet, target+"&transport=polling", nil)
				require.NoError(t, err)
				req.Header = named("first")
				resp, err := http.DefaultClient.Do(req)
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
			}
			first, conn := <-served, <-inited
			if name == "upgrade before Accept" {
				ws, err := f.dial(t, conn.ID(), named("second"))
				require.NoError(t, err)
				upgradeTo(t, ws, conn)
				require.NotEqual(t, first.addr, (<-served).addr, "the upgrade has a connection of its own")
			}
			conn = f.accept(t)

			req := conn.(engineio.Lifecycle).HandshakeRequest()
			require.Equal(t, "/path/", req.URL.Path)
			require.Equal(t, []string{"first", "again"}, req.URL.Query()["token"])
			require.Equal(t, tr, req.URL.Query().Get("transport"))
			require.Equal(t, "first", req.Header.Get("X-Request"))
			require.Equal(t, first, seen{req.Host, req.RemoteAddr})
			require.Nil(t, req.TLS)
			if name == "upgrade before Accept" {
				now := conn.URL()
				require.Equal(t, "websocket", now.Query().Get("transport"))
				require.Empty(t, now.Query().Get("token"))
			}
		})
	}
	t.Run("TLS", func(t *testing.T) {
		srv := engineio.NewServer(nil)
		ts := httptest.NewTLSServer(srv)
		t.Cleanup(ts.Close)
		t.Cleanup(func() { _ = srv.Close() })
		resp, err := ts.Client().Get(ts.URL + "/?EIO=4&transport=polling")
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		conn, err := srv.Accept()
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		req := conn.(engineio.Lifecycle).HandshakeRequest()
		require.NotNil(t, req.TLS)
		require.True(t, req.TLS.HandshakeComplete)
	})
	t.Run("session without a server", func(t *testing.T) {
		var s session.Session
		require.Equal(t, engineio.HandshakeRequest{}, s.HandshakeRequest())
		require.Equal(t, context.Background(), s.LifetimeContext())
	})
}

// TestAcceptAfterConnInitor: Accept returns a session only when its ConnInitor has returned, on
// both transports, so that the application finds what the ConnInitor has set. On websocket the
// session is open before. The race detector finds a Context that does not follow the SetContext.
func TestAcceptAfterConnInitor(t *testing.T) {
	for _, name := range []string{"polling", "websocket"} {
		t.Run(name, func(t *testing.T) {
			var log hookLog
			release := make(chan struct{})
			f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), ConnInitor: func(_ *http.Request, c engineio.Conn) {
				<-release
				c.SetContext("user")
			}})
			accepted := make(chan any, 1)
			go func() {
				conn, err := f.srv.Accept()
				if err != nil {
					accepted <- err
					return
				}
				accepted <- conn.Context()
				_ = conn.Close()
			}()
			opened := make(chan error, 1)
			go func() {
				if name == "websocket" {
					_, err := f.dial(t, "", nil)
					opened <- err
					return
				}
				resp, err := http.Get(f.url + "/?EIO=4&transport=polling")
				if err == nil {
					err = resp.Body.Close()
				}
				opened <- err
			}()
			if name == "websocket" {
				log.wait(t, "SessionOpen", 1)
				require.Eventually(t, func() bool {
					for _, s := range engineGoroutines(nil) {
						if strings.Contains(s, "newSession.func") && strings.Contains(s, "[select") {
							return true
						}
					}
					return len(accepted) > 0
				}, 5*time.Second, time.Millisecond, "the session waits for ConnInitor")
			}
			require.Empty(t, accepted, "Accept returns before ConnInitor")
			close(release)
			require.NoError(t, <-opened)
			require.Equal(t, "user", <-accepted)
		})
	}
}

// TestCloseWhileConnInitorRuns: Server.Close closes an open session whose ConnInitor still runs.
func TestCloseWhileConnInitorRuns(t *testing.T) {
	var log hookLog
	inited, release := make(chan engineio.Conn, 1), make(chan struct{})
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), ConnInitor: func(_ *http.Request, c engineio.Conn) {
		inited <- c
		<-release
	}})
	defer close(release)
	_, err := f.dial(t, "", nil)
	require.NoError(t, err)
	log.wait(t, "SessionOpen", 1)
	require.NoError(t, f.srv.Close())
	require.Equal(t, "server shutting down", log.wait(t, "SessionClose", 1)[0].result)
	require.Zero(t, f.srv.Count())
}

// TestPanickedConnInitorIsNotAccepted: Accept does not return a session whose ConnInitor panics on
// websocket, where the session can be open by then, and no goroutine waits to hand it over. The
// next session is accepted.
func TestPanickedConnInitorIsNotAccepted(t *testing.T) {
	var log hookLog
	var panicked atomic.Bool
	opened := make(chan struct{}, 2)
	log.on = func(c hookCall) {
		if c.name == "SessionOpen" {
			opened <- struct{}{}
		}
	}
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), ConnInitor: func(*http.Request, engineio.Conn) {
		if !panicked.Swap(true) {
			<-opened
			panic(http.ErrAbortHandler) // net/http recovers it and logs nothing
		}
	}})
	_, err := f.dial(t, "", nil)
	require.NoError(t, err)
	log.wait(t, "SessionClose", 1)
	require.Eventually(t, func() bool {
		for _, s := range engineGoroutines(nil) {
			if strings.Contains(s, "newSession.func") {
				return false
			}
		}
		return true
	}, 5*time.Second, time.Millisecond, "a goroutine still waits for ConnInitor")

	_, err = f.dial(t, "", nil)
	require.NoError(t, err)
	next := log.wait(t, "SessionOpen", 2)[1]
	require.Equal(t, next.s.SID, f.accept(t).ID()) // Accept returns the sessions in their order
}
