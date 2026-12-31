package engineio_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/internal/eio"
)

// TestSettled: the channel of eio.Settled is closed once the server is closed, every request that
// it did not refuse has returned and every session has reported its close.
func TestSettled(t *testing.T) {
	settled := func(s *engineio.Server) bool {
		select {
		case <-eio.Settled(s):
			return true
		default:
			return false
		}
	}
	handshake := func(s *engineio.Server, query string) int {
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/"+query, nil))
		return rec.Code
	}
	const polling = "?EIO=4&transport=polling"

	t.Run("sessions", func(t *testing.T) {
		var log hookLog
		srv := engineio.NewServer(&engineio.Options{Hooks: log.hooks(), PingInterval: time.Hour})
		require.Equal(t, http.StatusOK, handshake(srv, polling))
		conn, err := srv.Accept()
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, handshake(srv, polling))
		require.Eventually(t, func() bool { return engineio.ConnChanLen(srv) == 1 }, 5*time.Second, time.Millisecond)
		require.Equal(t, http.StatusBadRequest, handshake(srv, "?EIO=3&transport=polling"))
		require.False(t, settled(srv), "the server is open")

		require.NoError(t, srv.Close()) // closes the session that waits
		require.Len(t, log.find("SessionClose"), 1)
		require.False(t, settled(srv), "the caller of Accept has a session")
		require.Equal(t, http.StatusServiceUnavailable, handshake(srv, polling))
		require.NoError(t, conn.Close())
		require.True(t, settled(srv), "at the return of the last close")
		log.requirePaired(t)
	})

	t.Run("without sessions", func(t *testing.T) {
		srv := engineio.NewServer(nil)
		require.NoError(t, srv.Close())
		require.True(t, settled(srv))
		require.NoError(t, srv.Close())
	})

	// A request that found the server open is counted before Close can find the count empty, and its
	// session after it. One that Close refuses is not, also while its hook runs.
	t.Run("handshake in progress", func(t *testing.T) {
		var log hookLog
		entered, pass := make(chan struct{}), make(chan struct{})
		hooks := log.hooks()
		start := hooks.HandshakeStart
		refused := make(chan struct{})
		hooks.HandshakeStart = func(ctx context.Context, r *http.Request) context.Context {
			if r.Header.Get("X-Late") != "" {
				close(refused)
				<-pass
			}
			return start(ctx, r)
		}
		srv := engineio.NewServer(&engineio.Options{Hooks: hooks, PingInterval: time.Hour, RequestChecker: func(*http.Request) (http.Header, error) {
			close(entered)
			<-pass
			return nil, nil
		}})
		answers := make(chan int, 2)
		go func() { answers <- handshake(srv, polling) }()
		<-entered
		require.NoError(t, srv.Close())
		require.False(t, settled(srv), "a handshake is in its RequestChecker")
		go func() {
			rec := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodGet, "/"+polling, nil)
			r.Header.Set("X-Late", "yes")
			srv.ServeHTTP(rec, r)
			answers <- rec.Code
		}()
		<-refused
		require.False(t, settled(srv))
		close(pass)
		select {
		case <-eio.Settled(srv):
		case <-time.After(10 * time.Second):
			t.Fatal("not settled")
		}
		// The session of the first handshake has opened and the server has closed it.
		require.Len(t, log.find("SessionOpen"), 1)
		require.Len(t, log.find("SessionClose"), 1)
		require.ElementsMatch(t, []int{http.StatusOK, http.StatusServiceUnavailable}, []int{<-answers, <-answers})
		require.Zero(t, srv.Count())
		log.requirePaired(t)
	})

	// The count is left in deferred calls.
	t.Run("exits", func(t *testing.T) {
		for name, opts := range map[string]*engineio.Options{
			"ID generator panics": {SessionIDGenerator: panickyIDs{}},
			"RequestChecker exits": {RequestChecker: func(*http.Request) (http.Header, error) {
				runtime.Goexit()
				return nil, nil
			}},
			"the connection exits in its Close": {Transports: []transport.Transport{appTransport{accept: func(*http.Request) (transport.Conn, error) {
				return exitingConn{newAppConn(nil)}, nil
			}}}},
			"SessionOpen exits": {Hooks: &engineio.Hooks{SessionOpen: func(context.Context, engineio.SessionInfo) context.Context {
				runtime.Goexit()
				return nil
			}}},
		} {
			t.Run(name, func(t *testing.T) {
				srv := engineio.NewServer(opts)
				query := polling
				if opts.Transports != nil {
					query = "?EIO=4&transport=app"
				}
				for _, call := range []func(){func() { handshake(srv, query) }, func() { _ = srv.Close() }} {
					returned := make(chan struct{})
					go func() {
						defer close(returned)
						defer func() { _ = recover() }()
						call()
					}()
					<-returned
				}
				select {
				case <-eio.Settled(srv):
				case <-time.After(10 * time.Second):
					t.Fatal("not settled")
				}
			})
		}
	})
}

// exitingConn is a connection whose Close ends the goroutine of its caller, as a log handler can.
type exitingConn struct{ *appConn }

func (c exitingConn) Close() error {
	_ = c.appConn.Close()
	runtime.Goexit()
	return nil
}
