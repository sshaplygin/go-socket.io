package client

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

func TestConnect(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		srv, addr, handshakes := serve(t, socketio.Options{})
		n, err := srv.Namespace(bg, "/chat")
		require.NoError(t, err)
		sockets := make(chan *socketio.Socket, 2)
		ends := make(chan string, 2)
		full := make(chan bool, 1)
		full <- false
		require.NoError(t, n.Use(func(context.Context, *socketio.Socket, json.RawMessage) error {
			reject := <-full
			full <- reject
			if reject {
				return &socketio.ConnectError{Message: "full", Data: json.RawMessage(`{"retry":7}`)}
			}
			return nil
		}))
		require.NoError(t, n.OnConnect(func(_ context.Context, s *socketio.Socket) error { sockets <- s; return nil }))
		require.NoError(t, n.OnDisconnect(func(_ context.Context, _ *socketio.Socket, reason string) { ends <- reason }))

		cl := dialer(t, addr+"/chat?a=1", tr, WithQuery(url.Values{"q": {"2"}}), WithHeader(http.Header{"X-Test": {"3"}}),
			WithAuth(json.RawMessage(`{"token":"t"}`)))
		failures := make(chan error, 1)
		cl.OnError(func(ctx context.Context, _ *Client, err error) {
			require.Error(t, ctx.Err())
			failures <- err
		})
		require.False(t, cl.Connected())
		require.NoError(t, cl.Connect(bg))
		s := receive(t, sockets)
		require.Equal(t, s.ID(), cl.ID())
		require.True(t, cl.Connected())
		h := s.Handshake()
		require.JSONEq(t, `{"token":"t"}`, string(h.Auth))
		require.Equal(t, []string{"1", "2", "3"}, []string{h.Query.Get("a"), h.Query.Get("q"), h.Headers.Get("X-Test")})

		ended, cancel := context.WithCancel(bg)
		cancel()
		require.NoError(t, cl.Connect(ended), "a connected client")
		require.EqualValues(t, 1, handshakes.Load())

		require.NoError(t, cl.Close())
		require.False(t, cl.Connected())
		require.Equal(t, clientDisconnect, receive(t, ends))
		require.NoError(t, cl.Connect(bg), "after Close")
		again := receive(t, sockets)
		require.Equal(t, again.ID(), cl.ID())
		require.NotEqual(t, s.ID(), again.ID())
		require.EqualValues(t, 2, handshakes.Load())
		require.NoError(t, cl.Close())
		require.Equal(t, clientDisconnect, receive(t, ends))

		<-full
		full <- true
		for want := int64(3); want < 5; want++ { // a rejected client can connect again
			var refusal *socketio.ConnectError
			require.ErrorAs(t, cl.Connect(bg), &refusal)
			require.Equal(t, &socketio.ConnectError{Message: "full", Data: json.RawMessage(`{"retry":7}`)}, refusal)
			require.Equal(t, refusal, receive(t, failures))
			require.False(t, cl.Connected())
			require.ErrorIs(t, cl.SendPacket(bg, event(`["e"]`)), socketio.ErrSocketClosed)
			require.Equal(t, want, handshakes.Load())
		}
	})

	t.Run("failed dial", func(t *testing.T) {
		noLeak(t)
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		addr := ln.Addr().String()
		require.NoError(t, ln.Close())
		cl := dialer(t, "http://"+addr, websocket.Default)
		require.NoError(t, cl.SendPacket(bg, event(`["held"]`)))
		var op *net.OpError
		require.ErrorAs(t, cl.Connect(bg), &op)
		require.ErrorIs(t, cl.SendPacket(bg, event(`["e"]`)), socketio.ErrSocketClosed)
		require.ErrorAs(t, cl.Connect(bg), &op, "again")
	})

	// The session opens, and the CONNECT gets no ack.
	t.Run("no ack", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, tr, engineio.Options{})
			calls := f.watch()
			p, result := f.dialed()
			p.ends("1")
			require.ErrorIs(t, receive(t, result), socketio.ErrSocketClosed, "DISCONNECT")
			f.ended()
			require.Equal(t, "closed", p.next())

			p, result = f.dialed()
			p.send(`2["e"]`)
			require.NoError(t, p.conn.Close())
			err := receive(t, result)
			require.ErrorIs(t, err, socketio.ErrSocketClosed, "the loss of the session")
			lost := "transport close"
			if tr.Name() == "polling" {
				lost = "transport (close|error)" // the server refuses a poll that comes after the end
			}
			require.Regexp(t, lost, err.Error())
			f.ended()

			p, result = f.dialed()
			require.NoError(t, f.cl.Close())
			require.ErrorIs(t, receive(t, result), socketio.ErrSocketClosed, "Close")
			f.ended()
			require.Equal(t, "closed", p.next(), "no DISCONNECT")
			f.rested(calls)
			require.Empty(t, f.log.all(), "Connect returns each cause")
		})
	})

	t.Run("timeout of the ack", func(t *testing.T) {
		f := start(t, nil, engineio.Options{}, WithTimeout(50*time.Millisecond))
		require.ErrorIs(t, f.cl.Connect(bg), ErrConnectTimeout)
	})

	t.Run("timeout of the dial", func(t *testing.T) {
		f := start(t, silent{}, engineio.Options{}, WithTimeout(time.Millisecond))
		require.ErrorIs(t, f.cl.Connect(bg), ErrConnectTimeout)
		f.ended()
	})

	t.Run("rejection without an object", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		for payload, want := range map[string]*socketio.ConnectError{
			`"no"`:                         {Message: "no"},
			`{"data":1}`:                   {Data: json.RawMessage("1")},
			`{"message":5,"data":{"a":1}}`: {Data: json.RawMessage(`{"a":1}`)},
		} {
			p, result := f.dialed()
			p.ends("4" + payload)
			require.Equal(t, want, receive(t, result))
		}
	})
}

// silent is a transport whose dial never ends by itself.
type silent struct{ transport.Transport }

func (silent) Name() string { return "silent" }
func (silent) Dial(*url.URL, http.Header) (transport.Conn, error) {
	return &silentConn{closed: make(chan struct{}), once: new(sync.Once)}, nil
}

// silentConn sends no OPEN.
type silentConn struct {
	transport.Conn
	closed chan struct{}
	once   *sync.Once
}

func (c *silentConn) SetReadDeadline(time.Time) error { return nil }
func (c *silentConn) Open() (transport.ConnParameters, error) {
	<-c.closed
	return transport.ConnParameters{}, io.ErrClosedPipe
}

func (c *silentConn) Close() error { c.once.Do(func() { close(c.closed) }); return nil }

func TestConnectShared(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, tr, engineio.Options{})
		p, first := f.dialed()
		const more = 7
		results := make(chan error, more)
		for range more {
			go func() { results <- f.cl.Connect(bg) }()
		}
		f.waiting(1 + more)
		p.send(`0{"sid":"a"}`)
		require.NoError(t, receive(t, first))
		for range more {
			require.NoError(t, receive(t, results))
		}
		f.synced(p)
		require.Empty(t, f.peers, "one handshake")
	})

	// WithTimeout bounds each call from its own start, and the attempt goes on while one of them waits.
	for _, name := range []string{"/", "/b"} {
		t.Run("WithTimeout, "+name, func(t *testing.T) {
			const short = 50 * time.Millisecond
			f := start(t, nil, engineio.Options{})
			s := f.cl.Socket(name)
			first, _, err := s.join(nil) // a call that starts the attempt
			require.NoError(t, err)
			second := connects(bg, s)
			waits(t, s, 2)
			p := receive(t, f.peers)
			require.Equal(t, "0"+prefix(s), p.next())
			require.True(t, s.expire(first))
			waits(t, s, 1)
			f.timeout(short)
			require.ErrorIs(t, s.Connect(bg), ErrConnectTimeout, "a call that joins")
			waits(t, s, 1)
			p.ack(s, "a")
			require.NoError(t, receive(t, second))
			p.works(s)
			require.NoError(t, s.Disconnect())

			// The first call leaves, and the only one that waits then has its whole time.
			f.timeout(waitFor)
			ctx, cancel := context.WithCancel(bg)
			gone := connects(ctx, s)
			waits(t, s, 1)
			f.timeout(short)
			started := time.Now()
			last := connects(bg, s)
			require.Eventually(t, func() bool {
				f.cl.mu.Lock()
				defer f.cl.mu.Unlock()
				return s.attempt.calls == 2 || len(last) > 0
			}, waitFor, time.Millisecond)
			cancel()
			require.ErrorIs(t, receive(t, gone), context.Canceled)
			require.ErrorIs(t, receive(t, last), ErrConnectTimeout)
			require.GreaterOrEqual(t, time.Since(started), short*3/4, "a clock can advance in steps")
			closed(t, s)
			f.idle()
		})
	}

	t.Run("before the session", func(t *testing.T) {
		srv, addr, handshakes := serve(t, socketio.Options{})
		_, err := srv.Namespace(bg, "/")
		require.NoError(t, err)
		cl := dialer(t, addr, websocket.Default)
		results := make(chan error, 8)
		for range cap(results) {
			go func() { results <- cl.Connect(bg) }()
		}
		for range cap(results) {
			require.NoError(t, receive(t, results))
		}
		require.EqualValues(t, 1, handshakes.Load())
	})

	t.Run("one error", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		p, first := f.dialed()
		second := make(chan error, 1)
		go func() { second <- f.cl.Connect(bg) }()
		f.waiting(2)
		p.ends(`4{"message":"no"}`)
		require.EqualError(t, receive(t, first), "no")
		require.EqualError(t, receive(t, second), "no")
	})
}

// waiting waits until n calls of Connect wait.
func (f *fixture) waiting(n int) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		f.cl.mu.Lock()
		defer f.cl.mu.Unlock()
		a := f.cl.base.attempt
		return a != nil && a.calls == n
	}, waitFor, time.Millisecond)
}

func TestConnectCancelled(t *testing.T) {
	t.Run("before", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		ctx, cancel := context.WithCancel(bg)
		cancel()
		require.NoError(t, f.cl.SendPacket(bg, event(`["held"]`)))
		require.ErrorIs(t, f.cl.Connect(ctx), context.Canceled)
		require.Empty(t, f.peers, "no dial")
		p := f.connect("a")
		require.Equal(t, `2["held"]`, p.next(), "the client has not ended")
	})

	t.Run("in the dial", func(t *testing.T) {
		f := start(t, silent{}, engineio.Options{})
		ctx, cancel := context.WithCancel(bg)
		result := make(chan error, 1)
		go func() { result <- f.cl.Connect(ctx) }()
		f.waiting(1)
		cancel()
		require.ErrorIs(t, receive(t, result), context.Canceled)
		f.ended()
	})

	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, tr, engineio.Options{})
		require.NoError(t, f.cl.SendPacket(bg, event(`["held"]`)))
		ctx, cancel := context.WithCancel(bg)
		result := make(chan error, 1)
		go func() { result <- f.cl.Connect(ctx) }()
		p := receive(t, f.peers)
		require.Equal(t, "0", p.next())
		other, leave := context.WithCancel(bg)
		second := make(chan error, 1)
		go func() { second <- f.cl.Connect(other) }()
		f.waiting(2)
		cancel()
		require.ErrorIs(t, receive(t, result), context.Canceled)
		f.waiting(1) // the attempt goes on
		leave()
		require.ErrorIs(t, receive(t, second), context.Canceled)
		f.ended()
		require.Equal(t, "closed", p.next(), "no DISCONNECT, and nothing that was held")

		ctx, cancel = context.WithCancel(bg)
		go func() { result <- f.cl.Connect(ctx) }()
		p = receive(t, f.peers)
		require.Equal(t, "0", p.next())
		p.send(`0{"sid":"b"}`)
		require.NoError(t, receive(t, result))
		cancel() // has no effect any more
		f.synced(p)
		require.True(t, f.cl.Connected())
	})

	// The attempt has its result in the moment in which the context of the last call ends.
	t.Run("after the result", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		p, result := f.dialed()
		f.cl.mu.Lock()
		a := f.cl.base.attempt
		f.cl.mu.Unlock()
		p.send(`0{"sid":"a"}`)
		require.NoError(t, receive(t, result))
		require.True(t, f.cl.base.leave(a))
		require.True(t, f.cl.Connected())
	})

	// A dial that opens a session in the moment in which its client ends.
	t.Run("late connection", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		p := f.connect("a")
		conn, err := f.cl.dialer.Dial(f.url+"/socket.io/", nil)
		require.NoError(t, err)
		late := receive(t, f.peers)
		f.cl.dialed(&link{cancel: func() {}}, conn, nil)
		require.Equal(t, "closed", late.next())
		f.cl.dialed(&link{cancel: func() {}}, nil, io.EOF)
		f.synced(p)
		require.Equal(t, socketio.SocketID("a"), f.cl.ID())
	})
}

func TestEmitBeforeConnect(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, tr, engineio.Options{})
		file := []byte("file")
		require.NoError(t, f.cl.SendPacket(bg, event(`["one",{"_placeholder":true,"num":0}]`, file)))
		file[0] = 'X' // the client has a copy
		answer := make(chan string, 1)
		go func() {
			args, err := f.cl.RequestAck(bg, event(`["two"]`))
			if err != nil {
				answer <- err.Error()
				return
			}
			answer <- string(args.Values[0])
		}()
		f.held(2)
		p, result := f.dialed()
		require.NoError(t, f.cl.SendPacket(bg, event(`["three"]`)), "before the ack")

		// A request that ends before the ack is not sent.
		ctx, cancel := context.WithCancel(bg)
		gone := make(chan error, 1)
		go func() {
			_, err := f.cl.RequestAck(ctx, event(`["gone"]`))
			gone <- err
		}()
		f.held(4)
		cancel()
		require.ErrorIs(t, receive(t, gone), context.Canceled)
		require.ErrorIs(t, f.cl.SendPacket(ctx, event(`["gone"]`)), context.Canceled)
		require.Empty(t, p.got, "nothing before the ack")

		p.send(`0{"sid":"a"}`)
		require.NoError(t, receive(t, result))
		require.Equal(t, `51-["one",{"_placeholder":true,"num":0}]+file`, p.next())
		require.Equal(t, `20["two"]`, p.next())
		require.Equal(t, `2["three"]`, p.next())
		p.send(`30["yes"]`)
		require.Equal(t, `"yes"`, receive(t, answer))
		f.synced(p)
	})

	t.Run("budget", func(t *testing.T) {
		f := start(t, nil, engineio.Options{}, WithWriteBufferSize(2))
		require.NoError(t, f.cl.SendPacket(bg, event(`["one"]`)))
		require.NoError(t, f.cl.SendPacket(bg, event(`["two"]`)))
		require.ErrorIs(t, f.cl.SendPacket(bg, event(`["three"]`)), socketio.ErrWriteBufferFull)
		_, err := f.cl.RequestAck(bg, event(`["three"]`))
		require.ErrorIs(t, err, socketio.ErrWriteBufferFull)
		p := f.connect("a")
		require.Equal(t, `2["one"]`, p.next())
		require.Equal(t, `2["two"]`, p.next())
		for range 10 { // the budget is free again
			f.synced(p)
		}
		require.Empty(t, f.log.all())
	})

	// A request that ends while it is held frees its part of the bound.
	t.Run("withdrawn", func(t *testing.T) {
		f := start(t, nil, engineio.Options{}, WithWriteBufferSize(2))
		for range 5 {
			ctx, cancel := context.WithCancel(bg)
			answer := f.ask(ctx, `["gone"]`)
			f.held(1)
			cancel()
			require.Equal(t, context.Canceled.Error(), receive(t, answer))
			f.queued(0)
		}
	})

	// The context of a connection ends while its OnConnect emits: the next connection does not get
	// what its own OnConnect sends again.
	t.Run("ctx that ends in the emit", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		f.connect("a")
		var p *peer
		err := f.cl.SendPacket(hooked{bg, func() error {
			if p != nil {
				return context.Canceled
			}
			require.NoError(t, f.cl.Close()) // right after the look at the context
			p = f.connect("b")
			return nil
		}}, event(`["old"]`))
		require.ErrorIs(t, err, context.Canceled)
		f.synced(p)

		err = f.cl.SendPacket(hooked{bg, f.cl.Close}, event(`["old"]`))
		require.ErrorIs(t, err, socketio.ErrSocketClosed, "the client ends in the emit")
	})

	t.Run("bytes", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		big := event(`["big",{"_placeholder":true,"num":0}]`, make([]byte, 1<<20-100))
		for range 8 {
			require.NoError(t, f.cl.SendPacket(bg, big))
		}
		require.ErrorIs(t, f.cl.SendPacket(bg, big), socketio.ErrWriteBufferFull)
	})

	t.Run("discarded", func(t *testing.T) {
		f := start(t, nil, engineio.Options{}, WithWriteBufferSize(2))
		request := make(chan error, 1)
		go func() {
			_, err := f.cl.RequestAck(bg, event(`["two"]`))
			request <- err
		}()
		f.held(1)
		require.NoError(t, f.cl.Close(), "without effect on a new client")
		f.held(1)
		p, result := f.dialed()
		p.ends("1")
		require.ErrorIs(t, receive(t, result), socketio.ErrSocketClosed)
		require.ErrorIs(t, receive(t, request), socketio.ErrSocketClosed)
		p, result = f.dialed()
		f.queued(0) // the CONNECT counts until its write has returned
		require.NoError(t, f.cl.SendPacket(bg, event(`["one"]`)), "the budget is free again")
		require.NoError(t, f.cl.SendPacket(bg, event(`["two"]`)))
		p.send(`0{"sid":"a"}`)
		require.NoError(t, receive(t, result))
		require.Equal(t, `2["one"]`, p.next())
	})
}

// held waits until n messages wait for the CONNECT ack.
func (f *fixture) held(n int) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		f.cl.mu.Lock()
		defer f.cl.mu.Unlock()
		return len(f.cl.base.held) == n
	}, waitFor, time.Millisecond)
}

// A Connect of another socket that finds a first dial has the bounds of a first Connect: the end of its
// ctx, or WithTimeout, ends its socket, during the dial and on the session, and the dial goes on for
// the socket that started it.
func TestConnectJoinsDial(t *testing.T) {
	for _, how := range []string{"ctx", "WithTimeout", "WithTimeout on the session"} {
		t.Run(how, func(t *testing.T) {
			d := &diverted{Transport: websocket.Default}
			f := start(t, d, engineio.Options{})
			opened := make(chan struct{})
			d.by(func() (transport.Conn, error) { <-opened; return nil, nil })
			a, b := f.cl.Socket("/"), f.cl.Socket("/b")
			first := connects(bg, a)
			waits(t, a, 1)
			ctx, cancel := context.WithCancel(bg)
			defer cancel()
			if how != "ctx" {
				f.timeout(300 * time.Millisecond)
			}
			second := connects(ctx, b)
			waits(t, b, 1)
			var p *peer
			if how == "WithTimeout on the session" {
				close(opened)
				p = receive(t, f.peers)
				require.Equal(t, "0", p.next())
				require.Equal(t, "0/b,", p.next())
			}
			if how == "ctx" {
				cancel()
				require.ErrorIs(t, receive(t, second), context.Canceled)
			} else {
				require.ErrorIs(t, receive(t, second), ErrConnectTimeout)
			}
			closed(t, b)
			if p == nil {
				close(opened)
				p = receive(t, f.peers)
				require.Equal(t, "0", p.next())
			}
			p.ack(a, "a")
			require.NoError(t, receive(t, first))
			p.works(a)
		})
	}
}
