package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// chat is a server of this module with the namespaces "/", "/b", "/c" and "/d", which answer "echo"
// with their name and the text.
type chat struct {
	t          *testing.T
	url        string
	current    atomic.Pointer[socketio.Server]
	handshakes atomic.Int64
	joined     chan *member
	left       chan string                   // namespace and reason
	hold       atomic.Pointer[chan struct{}] // the middleware of /b waits for it, when there is one
	refuse     atomic.Bool                   // the middleware of /b
}

// member is a socket of the server.
type member struct {
	*socketio.Socket
	nsp string
}

func newChat(t *testing.T) *chat {
	t.Helper()
	noLeak(t)
	c := &chat{t: t, joined: make(chan *member, 1024), left: make(chan string, 1024)}
	c.run()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("sid") == "" {
			c.handshakes.Add(1)
		}
		c.current.Load().ServeHTTP(w, r)
	}))
	c.url = ts.URL
	t.Cleanup(func() {
		require.NoError(t, c.current.Load().Close())
		ts.CloseClientConnections()
		ts.Close()
	})
	return c
}

// run starts a server, which takes the place of the one before.
func (c *chat) run() {
	c.t.Helper()
	srv, err := socketio.NewServer(socketio.Options{Logger: slog.New(slog.DiscardHandler)})
	require.NoError(c.t, err)
	for _, name := range []string{"/", "/b", "/c", "/d"} {
		n, err := srv.Namespace(bg, name)
		require.NoError(c.t, err)
		if name == "/b" {
			require.NoError(c.t, n.Use(c.guard))
		}
		require.NoError(c.t, n.OnConnect(func(_ context.Context, s *socketio.Socket) error { c.joined <- &member{s, name}; return nil }))
		require.NoError(c.t, n.OnDisconnect(func(_ context.Context, _ *socketio.Socket, reason string) { c.left <- name + " " + reason }))
		require.NoError(c.t, echo.Handle(n, func(_ context.Context, _ *socketio.Socket, v string) (string, error) { return name + v, nil }))
	}
	c.current.Store(srv)
}

func (c *chat) guard(ctx context.Context, _ *socketio.Socket, _ json.RawMessage) error {
	if hold := c.hold.Load(); hold != nil {
		select {
		case <-*hold:
		case <-ctx.Done():
		}
	}
	if c.refuse.Load() {
		return errors.New("refused")
	}
	return nil
}

// members returns the sockets of the server that join next, by namespace.
func (c *chat) members(n int) map[string]*member {
	c.t.Helper()
	joined := map[string]*member{}
	for range n {
		m := receive(c.t, c.joined)
		joined[m.nsp] = m
	}
	require.Len(c.t, joined, n)
	return joined
}

// echoes requires that each socket gets the answer of its namespace.
func echoes(t *testing.T, sockets ...*Socket) {
	t.Helper()
	for _, s := range sockets {
		got, err := echo.EmitWithAck(bg, s, "!")
		require.NoError(t, err)
		require.Equal(t, s.Name()+"!", got)
	}
}

// Three namespaces over one handshake, and each end of one of them.
func socketServer(t *testing.T, tr transport.Transport) {
	c := newChat(t)
	cl := dialer(t, c.url, tr)
	a, b, d := cl.Socket("/"), cl.Socket("/b"), cl.Socket("/c")
	calls := watched(t, b)
	var results []chan error
	for _, s := range []*Socket{a, b, d} {
		results = append(results, connects(bg, s))
	}
	for _, result := range results {
		require.NoError(t, receive(t, result))
	}
	joined := c.members(3)
	for _, s := range []*Socket{a, b, d} {
		require.Equal(t, joined[s.Name()].ID(), s.ID())
	}
	echoes(t, a, b, d)
	calls.expect(t, "connect")

	require.NoError(t, joined["/b"].Disconnect())
	calls.expect(t, "disconnect: "+serverDisconnect)
	closed(t, b)
	echoes(t, a, d)
	require.NoError(t, b.Connect(bg))
	calls.expect(t, "connect")
	echoes(t, b)

	require.NoError(t, b.Disconnect())
	calls.expect(t, "disconnect: "+clientDisconnect)
	echoes(t, a, d)

	c.refuse.Store(true)
	var refusal *socketio.ConnectError
	require.ErrorAs(t, b.Connect(bg), &refusal)
	calls.expect(t, "error: refused")
	echoes(t, a, d)
	c.refuse.Store(false)

	b.OnConnect(func(context.Context, *Socket) error { return errPrivate })
	require.NoError(t, b.Connect(bg))
	calls.expect(t, "error: private")
	closed(t, b)
	echoes(t, a, d)
	require.EqualValues(t, 1, c.handshakes.Load())
	for range 3 { // the connections of /b, and nothing else
		require.Contains(t, receive(t, c.left), "/b ")
	}
	require.NoError(t, cl.Close())
	ends := map[string]bool{receive(t, c.left): true, receive(t, c.left): true}
	require.Equal(t, map[string]bool{"/ " + clientDisconnect: true, "/c " + clientDisconnect: true}, ends)
}

// A socket that leaves while a middleware of the server blocks.
func blockedServer(t *testing.T, tr transport.Transport) {
	c := newChat(t)
	cl := dialer(t, c.url, tr)
	a, b := cl.Socket("/"), cl.Socket("/b")
	require.NoError(t, a.Connect(bg))
	for _, cancelled := range []bool{true, false} {
		hold := make(chan struct{})
		c.hold.Store(&hold)
		ctx, cancel := context.WithCancel(bg)
		first := connects(ctx, b)
		waits(t, b, 1)
		echoes(t, a)
		if cancelled {
			cancel()
			require.ErrorIs(t, receive(t, first), context.Canceled)
		} else {
			require.NoError(t, b.Disconnect())
			require.ErrorIs(t, receive(t, first), socketio.ErrSocketClosed)
		}
		cancel()
		second := connects(bg, b)
		waits(t, b, 1)
		echoes(t, a)
		c.hold.Store(nil)
		close(hold)
		require.NoError(t, receive(t, second))
		echoes(t, a, b)
		require.NoError(t, b.Disconnect())
	}
	require.EqualValues(t, 1, c.handshakes.Load())
}

// After a restart of the server one loop connects every wanted socket with its own auth.
func socketRestart(t *testing.T, tr transport.Transport) {
	c := newChat(t)
	cl := dialer(t, c.url, tr, at(time.Millisecond), WithAuth(json.RawMessage(`{"n":0}`)))
	steps := (&fixture{t: t, cl: cl}).observe()
	restarted := make(chan struct{})
	cl.OnReconnectAttempt(func(n int) { <-restarted; steps <- fmt.Sprint("attempt ", n) })
	auth := map[string]string{"/": `{"n":0}`, "/b": `{"n":1}`, "/c": ""}
	var sockets []*Socket
	for _, name := range []string{"/", "/b", "/c"} {
		s := cl.Socket(name)
		if name == "/b" {
			s.SetAuth(json.RawMessage(auth[name]))
		}
		require.NoError(t, s.Connect(bg))
		sockets = append(sockets, s)
	}
	ended := cl.Socket("/d")
	require.NoError(t, ended.Connect(bg))
	require.NoError(t, ended.Disconnect())
	c.members(4)
	echoes(t, sockets...)

	old := c.current.Load()
	require.NoError(t, old.Shutdown(bg))
	c.run()
	close(restarted)
	for _, s := range sockets {
		require.NoError(t, s.Connect(bg)) // waits for the loop, or finds it done
	}
	joined := c.members(3)
	for name, want := range auth {
		require.NotNil(t, joined[name], name)
		require.Equal(t, want, string(joined[name].Handshake().Auth))
	}
	echoes(t, sockets...)
	closed(t, ended)
	require.Empty(t, c.joined)
	steps.expect(t, "attempt 1", "open 1")
	require.Empty(t, steps)
	require.EqualValues(t, 2, c.handshakes.Load())
}

// Two sockets connect and end in every order of calls and answers. The server never sees a violation, so
// the third one keeps its connection, and no socket of the server is left without a client.
func socketChurn(t *testing.T) {
	c := newChat(t)
	cl := dialer(t, c.url, websocket.Default)
	a := cl.Socket("/")
	require.NoError(t, a.Connect(bg))
	id := a.ID()
	const rounds = 30 // fewer than the 64 ended sockets that a server accepts behind their callbacks
	var wg sync.WaitGroup
	for _, name := range []string{"/b", "/c"} {
		s := cl.Socket(name)
		wg.Go(func() {
			for i := range rounds {
				ctx, cancel := context.WithCancel(bg)
				result := connects(ctx, s)
				switch i % 3 {
				case 0:
					if err := <-result; err != nil {
						t.Error(err)
					}
				case 1:
					cancel()
				}
				_ = plainText.Emit(ctx, s, "x")
				_ = s.Disconnect()
				cancel()
				if i%3 != 0 {
					if err := <-result; err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, socketio.ErrSocketClosed) {
						t.Error(err)
					}
				}
			}
		})
	}
	wg.Wait()
	require.Equal(t, id, a.ID(), "the session goes on")
	require.EqualValues(t, 1, c.handshakes.Load())
	require.Eventually(t, func() bool { return c.current.Load().Count() == 1 && len(c.joined) == len(c.left)+1 }, waitFor, time.Millisecond)
	for _, name := range []string{"/b", "/c"} {
		require.NoError(t, cl.Socket(name).Connect(bg))
	}
	echoes(t, a, cl.Socket("/b"), cl.Socket("/c"))
	require.Equal(t, id, a.ID())
}
