package socketio_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	sio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

const patience = 10 * time.Second

var (
	loggedFail  = sio.NewEvent[string]("fail")
	loggedLate  = sio.NewAckEvent[string, string]("late")
	loggedLeave = sio.NewEvent[string]("leave")
)

// loggedServer is a server for the clients of the tests below, with an address that can fail.
type loggedServer struct {
	*sio.Server
	url   string
	stop  func()
	state atomic.Int32
	sent  chan error // the emits to a client that has connected
	late  chan struct{}
}

const (
	serving   = iota
	down      // no request succeeds
	malformed // the next poll has no Engine.IO payload, and then the server is down
)

// newLoggedServer returns a server that emits "fail" and "unknown" to every client and "handled" to
// one that sends "last", answers "late" once it has two elements of the channel late, and ends the
// socket for "leave". A websocket handshake fails.
func newLoggedServer(t *testing.T, opts sio.Options) *loggedServer {
	t.Helper()
	srv, err := sio.NewServer(opts)
	require.NoError(t, err)
	s := &loggedServer{Server: srv, sent: make(chan error, 8), late: make(chan struct{})}
	n, err := srv.Namespace(t.Context(), "/")
	require.NoError(t, err)
	require.NoError(t, n.OnConnect(func(ctx context.Context, socket *sio.Socket) error {
		s.sent <- errors.Join(loggedFail.Emit(ctx, socket, "x"), sio.NewEvent[string]("unknown").Emit(ctx, socket, "x"))
		return nil
	}))
	require.NoError(t, loggedLate.Handle(n, func(ctx context.Context, _ *sio.Socket, v string) (string, error) {
		for range 2 {
			select {
			case <-s.late:
			case <-ctx.Done():
			}
		}
		return v, nil
	}))
	require.NoError(t, sio.NewEvent[string]("last").Handle(n, func(ctx context.Context, socket *sio.Socket, v string) error {
		return sio.NewEvent[string]("handled").Emit(ctx, socket, v)
	}))
	require.NoError(t, loggedLeave.Handle(n, func(_ context.Context, socket *sio.Socket, _ string) error { return socket.Disconnect() }))
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Header.Get("Upgrade") != "" || s.state.Load() == down:
			http.Error(w, "down", http.StatusInternalServerError)
		case r.Method == http.MethodGet && s.state.CompareAndSwap(malformed, down):
			w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
			_, _ = io.WriteString(w, "9")
		default:
			srv.ServeHTTP(w, r)
		}
	}))
	s.url = ts.URL
	s.stop = sync.OnceFunc(func() {
		_ = srv.Close()
		ts.CloseClientConnections()
		ts.Close()
	})
	t.Cleanup(s.stop)
	return s
}

// dropAck lets cl drop an acknowledgement: that of a request that has ended before.
func (s *loggedServer) dropAck(t *testing.T, cl *client.Client) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := loggedLate.EmitWithAck(ctx, cl, "x")
		result <- err
	}()
	put(t, s.late, struct{}{}) // the handler runs, so the request has been sent
	cancel()
	require.ErrorIs(t, take(t, result), context.Canceled)
	put(t, s.late, struct{}{})
}

func put[T any](t *testing.T, ch chan<- T, v T) {
	t.Helper()
	select {
	case ch <- v:
	case <-time.After(patience):
		t.Fatal("timed out")
	}
}

func take[T any](t *testing.T, ch <-chan T) (v T) {
	t.Helper()
	select {
	case v = <-ch:
	case <-time.After(patience):
		t.Fatal("timed out")
	}
	return v
}

func newLoggedClient(t *testing.T, url string, opts ...client.Option) *client.Client {
	t.Helper()
	cl, err := client.New(url, append([]client.Option{
		client.WithReconnectionAttempts(1), client.WithReconnectionDelay(time.Millisecond), client.WithReconnectionDelayMax(time.Millisecond),
	}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cl.Close()) })
	require.NoError(t, loggedFail.HandleClient(cl, func(context.Context, sio.Endpoint, string) error { return errors.New("failed") }))
	return cl
}

// TestInstanceLoggerGoClient is the logger gate of docs/ROADMAP.md, 2.4, for the Go client.
func TestInstanceLoggerGoClient(t *testing.T) {
	const (
		dialFailed = "engineio: transport dial failed" // DEBUG
		handler    = "socketio: handler error"         // WARN
		unhandled  = "socketio: unhandled error"       // WARN
		dropped    = "socketio: packet dropped"        // DEBUG
	)

	// Two servers and two clients that share their transports have the same failures. Each record
	// reaches the logger of its instance, and none slog.Default.
	t.Run("instances", func(t *testing.T) {
		global := sio.NewSink(logger.LevelTrace)
		sio.OwnLogging(t, global)
		shared := []transport.Transport{&polling.Transport{Client: &http.Client{}}, &websocket.Transport{}}
		pollingBefore, websocketBefore := *shared[0].(*polling.Transport), *shared[1].(*websocket.Transport)
		pollingDefault, websocketDefault := *polling.Default, *websocket.Default

		type instance struct {
			server, client sio.Sink
			srv            *loggedServer
			cl             *client.Client
			failed         chan struct{} // OnReconnectFailed has run
		}
		instances := make([]*instance, 2)
		for i := range instances {
			in := &instance{server: sio.NewSink(logger.LevelTrace), client: sio.NewSink(logger.LevelTrace), failed: make(chan struct{}, 1)}
			in.srv = newLoggedServer(t, sio.Options{Logger: slog.New(in.server), Engine: engineio.Options{Transports: shared}})
			in.cl = newLoggedClient(t, in.srv.url, client.WithLogger(slog.New(in.client)), client.WithTransports(shared...))
			require.NoError(t, sio.NewEvent[string]("handled").HandleClient(in.cl, func(context.Context, sio.Endpoint, string) error { return nil }))
			in.cl.OnReconnectFailed(func() { in.failed <- struct{}{} })
			instances[i] = in
		}
		for _, in := range instances {
			in.srv.state.Store(down)
			require.Error(t, in.cl.Connect(t.Context()))

			in.srv.state.Store(serving)
			require.NoError(t, in.cl.Connect(t.Context()))
			require.NoError(t, take(t, in.srv.sent))
			in.client.Wait(t, unhandled)
			in.srv.dropAck(t, in.cl)
			in.client.Wait(t, dropped)
			gone := make(chan string, 1)
			in.cl.OnDisconnect(func(_ context.Context, _ *client.Client, reason string) { gone <- reason })
			require.NoError(t, loggedLeave.Emit(t.Context(), in.cl, "x"))
			require.Equal(t, sio.DisconnectReasonServerDisconnect, take(t, gone))

			require.NoError(t, in.cl.Connect(t.Context()))
			require.NoError(t, take(t, in.srv.sent))
			require.Eventually(t, func() bool { return len(in.client.Find(unhandled)) == 2 }, patience, time.Millisecond)
			in.srv.state.Store(malformed)
			require.NoError(t, sio.NewEvent[string]("last").Emit(t.Context(), in.cl, "x")) // whose answer ends the poll that waits
			take(t, in.failed)
		}
		for _, in := range instances {
			require.NoError(t, in.cl.Close())
			in.srv.stop()
		}
		sio.Quiesce(t) // every record is written

		require.Empty(t, global.Records())
		owner := map[string]*instance{}
		for _, in := range instances {
			for _, m := range in.server.Records() {
				if sid := m["sid"]; sid != "" {
					require.True(t, owner[sid] == nil || owner[sid] == in, "%v", m)
					owner[sid] = in
				}
			}
			require.Len(t, in.server.Find("socketio: disconnect", "reason", sio.DisconnectReasonServerDisconnect), 1)
			for _, message := range []string{dialFailed, handler, unhandled, dropped} {
				require.Empty(t, in.server.Find(message), "of the client")
			}
		}
		require.Len(t, owner, 4)
		for _, in := range instances {
			for _, want := range []struct {
				count   int
				message string
				attrs   []string
			}{
				{2, dialFailed, []string{"transport", "polling"}},   // of Connect and of the reconnection
				{4, dialFailed, []string{"transport", "websocket"}}, // before each dial of polling
				{2, handler, []string{"nsp", "/", "event", "fail"}},
				{2, unhandled, []string{"nsp", "/", "err", `socketio: no handler for the event "unknown"`}},
				{1, dropped, []string{"nsp", "/", "type", "ACK"}},
				{1, "engineio: get response unusable", nil},
			} {
				require.Len(t, in.client.Find(want.message, want.attrs...), want.count, "%q %v in %v", want.message, want.attrs, in.client.Records())
			}
			for _, m := range in.client.Records() {
				if sid := m["sid"]; sid != "" {
					require.Same(t, in, owner[sid], "%v", m)
				}
			}
		}
		require.True(t, reflect.DeepEqual(pollingBefore, *shared[0].(*polling.Transport)))
		require.True(t, reflect.DeepEqual(websocketBefore, *shared[1].(*websocket.Transport)))
		require.True(t, reflect.DeepEqual(pollingDefault, *polling.Default))
		require.True(t, reflect.DeepEqual(websocketDefault, *websocket.Default))
	})

	// Without a logger the records go to the slog.Default of their time.
	t.Run("default", func(t *testing.T) {
		first, later := sio.NewSink(logger.LevelTrace), sio.NewSink(logger.LevelTrace)
		sio.OwnLogging(t, first)
		srv := newLoggedServer(t, sio.Options{Logger: slog.New(slog.DiscardHandler)})
		cl := newLoggedClient(t, srv.url, client.WithTransports(polling.Default))
		srv.state.Store(down)
		require.Error(t, cl.Connect(t.Context()))
		srv.state.Store(serving)
		slog.SetDefault(slog.New(later))
		require.NoError(t, cl.Connect(t.Context()))
		later.Wait(t, unhandled)
		require.NoError(t, cl.Close())
		srv.stop()
		sio.Quiesce(t)
		require.Len(t, first.Find(dialFailed), 1)
		require.Empty(t, first.Find(handler))
		require.Empty(t, later.Find(dialFailed))
		require.Len(t, later.Find(handler), 1)
	})

	// The logger of a client keeps its attributes and groups, and the level of its handler decides
	// alone for that client, until logger.Level does for all.
	t.Run("levels", func(t *testing.T) {
		every, warnings := []string{dialFailed, handler, unhandled, dropped}, []string{handler, unhandled}
		for _, tt := range []struct {
			name        string
			override    slog.Level
			debug, warn []string // the messages of the clients whose handlers have these levels
		}{
			{"handler", logger.LevelUnset, every, warnings},
			{"common debug", slog.LevelDebug, every, every},
			{"common error", slog.LevelError, nil, nil},
		} {
			t.Run(tt.name, func(t *testing.T) {
				global := sio.NewSink(logger.LevelTrace)
				sio.OwnLogging(t, global)
				logger.Level.Set(tt.override)
				run := func(level slog.Level) (stop func(), messages func() []string) {
					s := sio.NewSink(level)
					srv := newLoggedServer(t, sio.Options{Logger: slog.New(slog.DiscardHandler)})
					cl := newLoggedClient(t, srv.url, client.WithTransports(polling.Default),
						client.WithLogger(slog.New(s).With("app", "chat").WithGroup("sio")))
					handled := make(chan struct{})
					require.NoError(t, sio.NewEvent[string]("handled").HandleClient(cl, func(context.Context, sio.Endpoint, string) error {
						close(handled)
						return nil
					}))
					srv.state.Store(down)
					require.Error(t, cl.Connect(t.Context()))
					srv.state.Store(serving)
					require.NoError(t, cl.Connect(t.Context()))
					require.NoError(t, take(t, srv.sent)) // before what follows
					srv.dropAck(t, cl)
					require.NoError(t, sio.NewEvent[string]("last").Emit(t.Context(), cl, "x"))
					take(t, handled)
					return func() { require.NoError(t, cl.Close()); srv.stop() }, func() (messages []string) {
						for _, m := range s.Records() {
							require.Equal(t, "chat", m["app"], "%v", m)
							for key := range m {
								require.True(t, key == "msg" || key == "app" || strings.HasPrefix(key, "sio."), "%v", m)
							}
							for _, message := range every {
								if m["msg"] == message {
									messages = append(messages, message)
								}
							}
						}
						return messages
					}
				}
				stopDebug, debug := run(slog.LevelDebug)
				stopWarn, warn := run(slog.LevelWarn)
				stopDebug()
				stopWarn()
				sio.Quiesce(t)
				require.ElementsMatch(t, tt.debug, debug())
				require.ElementsMatch(t, tt.warn, warn())
				require.Empty(t, global.Records())
			})
		}
	})
}
