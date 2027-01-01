package client

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

func TestClientLimits(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		t.Run("handler queue, events", func(t *testing.T) {
			f := start(t, tr, engineio.Options{}, WithReconnection(false))
			calls := f.watch()
			started := make(chan struct{})
			leave := make(chan struct{})
			f.handle("block", func(context.Context, socketio.Endpoint, socketio.RawEvent) error { close(started); <-leave; return nil })
			p := f.connect("a")
			p.send(`2["block"]`)
			receive(t, started)
			for range maxHandlerEvents {
				p.send(`2["e"]`)
			}
			f.synced(p) // the queue is full, and the session goes on
			p.ends(`2["e"]`)
			require.Equal(t, "closed", p.next())
			f.ended()
			close(leave)
			calls.expect(t, "connect", "disconnect: handler queue full")
			f.rested(calls)
			f.logged("WARN socketio: unhandled error nsp=/ err=client: handler queue full")
			f.empty()
		})

		t.Run("handler queue, bytes", func(t *testing.T) {
			f := start(t, tr, engineio.Options{}, WithReconnection(false))
			f.cl.options.queueBytes = 100
			calls := f.watch()
			started := make(chan struct{})
			leave := make(chan struct{})
			f.handle("block", func(context.Context, socketio.Endpoint, socketio.RawEvent) error { close(started); <-leave; return nil })
			p := f.connect("a")
			p.send(`2["block"]`)
			receive(t, started)
			const file = `["e",{"_placeholder":true,"num":0}]`
			p.send("51-"+file, strings.Repeat("x", 100-len(file)))
			f.synced(p)
			p.ends(`2["e"]`)
			require.Equal(t, "closed", p.next())
			close(leave)
			calls.expect(t, "connect", "disconnect: handler queue full")
			f.rested(calls)
			f.empty()
		})

		t.Run("handler queue before the ack", func(t *testing.T) {
			f := start(t, tr, engineio.Options{})
			calls := f.watch()
			p, result := f.dialed()
			for range maxHandlerEvents {
				p.send(`2["e"]`)
			}
			p.ends(`2["e"]`)
			err := receive(t, result)
			require.ErrorIs(t, err, socketio.ErrSocketClosed)
			require.ErrorContains(t, err, "handler queue full")
			f.rested(calls)
			f.empty()
		})

		// Each of these ends the session.
		for name, tc := range map[string]struct {
			send func(p *peer)
			err  string
		}{
			"malformed":              {func(p *peer) { p.ends("nonsense") }, parser.ErrInvalid.Error()},
			"reserved event":         {func(p *peer) { p.ends(`2["connect"]`) }, parser.ErrInvalid.Error()},
			"attachment without one": {func(p *peer) { p.last(1, "file") }, parser.ErrUnexpectedFrame.Error()},
			"65 attachments":         {func(p *peer) { p.ends(`565-["e"]`) }, parser.ErrTooManyAttachments.Error()},
			"expired attachment":     {func(p *peer) { p.ends(`51-["e"]`) }, parser.ErrAttachmentTimeout.Error()},
			"large event": {func(p *peer) {
				p.send(`52-["e"]`, strings.Repeat("x", 600))
				p.last(1, strings.Repeat("x", 600))
			}, parser.ErrTooLarge.Error()},
		} {
			t.Run(name, func(t *testing.T) {
				f := start(t, tr, engineio.Options{}, WithMaxMessageSize(1000), WithReconnection(false))
				if name == "expired attachment" {
					f.cl.options.limits.AttachmentTimeout = time.Millisecond
				}
				calls := f.watch()
				p := f.connect("a")
				calls.expect(t, "connect")
				tc.send(p)
				calls.expect(t, "disconnect: "+parseError)
				require.Equal(t, "closed", p.next())
				f.ended()
				lines := f.records(1)
				require.Len(t, lines, 1)
				require.Contains(t, lines[0], "WARN socketio: unhandled error")
				require.Contains(t, lines[0], tc.err)
			})
		}

		// The time of a binary message ends with it, and the next one has its own.
		t.Run("time of the attachments", func(t *testing.T) {
			const timeout = 500 * time.Millisecond
			f := start(t, tr, engineio.Options{}, WithReconnection(false))
			f.cl.options.limits.AttachmentTimeout = timeout
			calls := f.watch()
			p := f.connect("a")
			calls.expect(t, "connect")
			p.send(`51-["e",{"_placeholder":true,"num":0}]`, "x")
			calls.expect(t, `event {"_placeholder":true,"num":0}`)
			time.Sleep(timeout + timeout/4)
			f.synced(p)
			p.ends(`51-["e",{"_placeholder":true,"num":0}]`)
			calls.expect(t, "disconnect: "+parseError)
			f.logged("WARN socketio: unhandled error err=" + parser.ErrAttachmentTimeout.Error())
		})

		t.Run("outbound queue", func(t *testing.T) {
			g := &gated{Transport: tr}
			g.shut()()
			f := start(t, g, engineio.Options{}, WithWriteBufferSize(3), WithReconnection(false))
			calls := f.watch()
			p := f.connect("a")
			calls.expect(t, "connect")
			f.queued(0)
			reopen := g.shut()
			require.NoError(t, f.cl.SendPacket(bg, event(`["written"]`)))
			f.taken(0) // the writer has it, and it takes no place
			for i := range 3 {
				require.NoError(t, f.cl.SendPacket(bg, event(fmt.Sprintf(`["n",%d]`, i))))
			}
			require.ErrorIs(t, f.cl.SendPacket(bg, event(`["n",3]`)), socketio.ErrWriteBufferFull)
			require.ErrorIs(t, f.cl.SendPacket(bg, event(`["n",4]`)), socketio.ErrSocketClosed, "one caller gets that error")
			calls.expect(t, "disconnect: write buffer full")
			f.ended()
			f.logged("WARN socketio: unhandled error nsp=/ err=socketio: write buffer full")
			if tr.Name() == "websocket" { // over polling the gate hides that the client can send CLOSE
				require.Equal(t, "closed", p.next(), "the queue is discarded")
			}
			reopen() // after the close: the message that the writer holds could be before it
		})

		// An emit that waits for its namespace has the places of one on the session: the message
		// that the writer has taken takes none of them.
		t.Run("outbound queue, held beside a write", func(t *testing.T) {
			g := &gated{Transport: tr}
			g.shut()()
			f := start(t, g, engineio.Options{}, WithWriteBufferSize(1), WithReconnection(false))
			b := f.cl.Socket("/b")
			p := f.connect("a")
			f.queued(0)
			reopen := g.shut()
			t.Cleanup(reopen)
			require.NoError(t, f.cl.SendPacket(bg, event(`["written"]`)))
			f.taken(0)
			require.NoError(t, b.SendPacket(bg, event(`["held"]`)))
			require.ErrorIs(t, b.SendPacket(bg, event(`["over"]`)), socketio.ErrWriteBufferFull)
			reopen()
			require.Equal(t, `2["written"]`, p.next())
			p.open(b, "b")
			require.Equal(t, `2/b,["held"]`, p.next())
			p.works(f.cl.Socket("/"), b)
			require.Empty(t, f.log.all())
		})

		// The server can answer a message before its write has returned in the client: over polling the
		// answer comes with another request. What the client sends then finds the place free, and the
		// bound holds for what waits.
		t.Run("outbound queue, answered during the write", func(t *testing.T) {
			g := &gated{Transport: tr, late: true}
			g.shut()()
			f := start(t, g, engineio.Options{}, WithWriteBufferSize(1), WithReconnection(false))
			calls := f.watch()
			p := f.connect("a")
			calls.expect(t, "connect")
			f.queued(0)
			reopen := g.shut()
			t.Cleanup(reopen)
			answer := f.ask(bg, `["first"]`)
			require.Equal(t, `20["first"]`, p.next())
			p.send(`30["answered"]`)
			require.Equal(t, `"answered"`, receive(t, answer))
			f.queued(1) // the write of the request has not returned
			require.NoError(t, f.cl.SendPacket(bg, event(`["second"]`)))
			require.ErrorIs(t, f.cl.SendPacket(bg, event(`["third"]`)), socketio.ErrWriteBufferFull)
			calls.expect(t, "disconnect: write buffer full")
			f.ended()
		})

		t.Run("requests", func(t *testing.T) {
			f := start(t, tr, engineio.Options{})
			calls := f.watch()
			f.cl.options.ackTimeout = 10 * time.Millisecond
			p := f.connect("a")
			calls.expect(t, "connect")
			_, err := f.cl.RequestAck(bg, event(`["slow"]`))
			require.ErrorIs(t, err, socketio.ErrAckTimeout)
			require.Equal(t, `20["slow"]`, p.next())
			p.send("30[]") // too late
			ctx, cancel := context.WithDeadline(bg, time.Now().Add(time.Millisecond))
			defer cancel()
			f.cl.options.ackTimeout = time.Hour
			_, err = f.cl.RequestAck(ctx, event(`["slow"]`))
			require.ErrorIs(t, err, context.DeadlineExceeded)

			results := make(chan error, maxPendingAcks)
			for range maxPendingAcks {
				go func() {
					_, err := f.cl.RequestAck(bg, event(`["wait"]`))
					results <- err
				}()
			}
			f.pendingAcks(maxPendingAcks)
			_, err = f.cl.RequestAck(bg, event(`["wait"]`))
			require.ErrorIs(t, err, socketio.ErrTooManyPendingAcks)
			p.ends("1")
			for range maxPendingAcks {
				require.ErrorIs(t, receive(t, results), socketio.ErrSocketClosed)
			}
			f.pendingAcks(0)

			// Those that are held count too.
			p, _ = f.dialed()
			for range maxPendingAcks {
				go func() {
					_, err := f.cl.RequestAck(bg, event(`["wait"]`))
					results <- err
				}()
			}
			f.pendingAcks(maxPendingAcks)
			_, err = f.cl.RequestAck(bg, event(`["wait"]`))
			require.ErrorIs(t, err, socketio.ErrTooManyPendingAcks)
			require.NoError(t, p.conn.Close())
			for range maxPendingAcks {
				require.ErrorIs(t, receive(t, results), socketio.ErrSocketClosed)
			}
			f.pendingAcks(0)
			f.logged("DEBUG socketio: packet dropped nsp=/ type=ACK")
		})

		// These errors go to the caller, and the client goes on.
		t.Run("refused emits", func(t *testing.T) {
			f := start(t, tr, engineio.Options{}, WithMaxMessageSize(1000))
			p := f.connect("a")
			id := uint64(1)
			for _, bad := range []parser.Packet{
				{Type: parser.Disconnect}, {Type: parser.Event, ID: &id, Data: []byte(`["e"]`)}, event(`["connect"]`), event(`{}`),
			} {
				require.ErrorIs(t, f.cl.SendPacket(bg, bad), parser.ErrInvalid)
				_, err := f.cl.RequestAck(bg, bad)
				require.ErrorIs(t, err, parser.ErrInvalid)
			}
			large := event(`["e",{"_placeholder":true,"num":0}]`, make([]byte, 1001))
			require.ErrorIs(t, f.cl.SendPacket(bg, large), socketio.ErrMessageTooLarge)
			require.ErrorIs(t, f.cl.SendPacket(bg, event(`["e"]`, make([][]byte, 65)...)), socketio.ErrTooManyAttachments)
			f.cl.mu.Lock()
			f.cl.base.nextID = parser.MaxID + 1
			f.cl.mu.Unlock()
			_, err := f.cl.RequestAck(bg, event(`["e"]`))
			require.ErrorIs(t, err, socketio.ErrAckIDExhausted)
			other := event(`["e"]`)
			other.Namespace = "/other"
			require.NoError(t, f.cl.SendPacket(bg, other))
			require.Equal(t, `2["e"]`, p.next(), "the namespace is that of the client")
			require.Empty(t, f.log.all())
		})
	})

	// The server reads less than the client may send.
	t.Run("message that the transport refuses", func(t *testing.T) {
		f := start(t, &polling.Transport{}, engineio.Options{MaxPayload: 1000}, WithReconnection(false))
		calls := f.watch()
		f.connect("a")
		calls.expect(t, "connect")
		require.NoError(t, f.cl.SendPacket(bg, event(`["e","`+strings.Repeat("secret", 200)+`"]`)))
		calls.expect(t, "disconnect: transport error")
		f.ended()
		f.logged("WARN socketio: unhandled error err=" + errRefused.Error())
	})

	t.Run("message over the limit of the transport", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, tr, engineio.Options{}, WithMaxMessageSize(1000), WithReconnection(false))
			calls := f.watch()
			p := f.connect("a")
			calls.expect(t, "connect")
			p.ends(`2["e","` + strings.Repeat("x", 2000) + `"]`)
			calls.expect(t, "disconnect: transport error")
			f.ended()
		})
	})

	t.Run("lost sessions", func(t *testing.T) {
		f := start(t, nil, engineio.Options{}, WithReconnection(false))
		calls := f.watch()
		p := f.connect("a")
		request := make(chan error, 1)
		go func() {
			_, err := f.cl.RequestAck(bg, event(`["wait"]`))
			request <- err
		}()
		require.Equal(t, `20["wait"]`, p.next())
		require.NoError(t, p.conn.Close())
		require.ErrorIs(t, receive(t, request), socketio.ErrSocketClosed)
		calls.expect(t, "connect", "disconnect: "+transportClose)
		f.ended()
		require.Empty(t, f.log.all(), "Engine.IO logs its own causes")
	})
}

// pendingAcks waits until n requests wait for an answer.
func (f *fixture) pendingAcks(n int) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		f.cl.mu.Lock()
		defer f.cl.mu.Unlock()
		return f.cl.base.requests == n
	}, waitFor, time.Millisecond)
}

// empty requires that no event counts in the queue of the handlers.
func (f *fixture) empty() {
	f.t.Helper()
	f.cl.mu.Lock()
	defer f.cl.mu.Unlock()
	require.Zero(f.t, f.cl.base.events)
	require.Zero(f.t, f.cl.base.bytes)
	require.Empty(f.t, f.cl.base.lives)
}

// queued waits until n groups count in the outbound queue: those that wait, those that the
// writer has taken and not written yet, and the reservations.
func (f *fixture) queued(n int) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		f.cl.mu.Lock()
		defer f.cl.mu.Unlock()
		return f.cl.out.Len() == n
	}, waitFor, time.Millisecond)
}

// taken waits until the writer has taken all but n of the groups that count in the outbound
// queue, so that only n of them take a place of WithWriteBufferSize. It has not written what it
// took when its transport is a gate that is shut.
func (f *fixture) taken(n int) {
	f.t.Helper()
	free := f.cl.options.writeBufferSize - n
	require.Eventually(f.t, func() bool {
		f.cl.mu.Lock()
		defer f.cl.mu.Unlock()
		held := 0
		for f.cl.out.Hold(0) == nil {
			held++
		}
		f.cl.out.Settle(held, 0)
		return held == free
	}, waitFor, time.Millisecond)
}

// TestClientBlocked: while a callback blocks, the client answers the PINGs of the server and
// completes acknowledgements.
func TestClientBlocked(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		if _, ok := tr.(*polling.Transport); ok {
			tr = patient{tr} // the server learns of the end from the CLOSE, its ping timeout is a minute
		}
		pongs := make(chan struct{}, 4096)
		f := start(t, tr, engineio.Options{
			PingInterval: 5 * time.Millisecond, PingTimeout: time.Minute,
			Hooks: &engineio.Hooks{PongReceived: func(context.Context, engineio.SessionInfo, time.Duration) {
				select {
				case pongs <- struct{}{}:
				default:
				}
			}},
		})
		entered, leave := make(chan string), make(chan struct{})
		f.cl.OnConnect(func(context.Context, *Client) error { entered <- "OnConnect"; <-leave; return nil })
		f.cl.OnError(func(context.Context, *Client, error) { entered <- "OnError"; <-leave })
		f.cl.OnDisconnect(func(context.Context, *Client, string) { entered <- "OnDisconnect"; <-leave })
		f.handle("e", func(context.Context, socketio.Endpoint, socketio.RawEvent) error {
			entered <- "handler"
			<-leave
			return errPrivate
		})
		alive := func(p *peer, blocked string) {
			t.Helper()
			require.Equal(t, blocked, receive(t, entered))
			for len(pongs) > 0 {
				<-pongs
			}
			for range 3 {
				receive(t, pongs)
			}
			f.synced(p)
			leave <- struct{}{}
		}
		p := f.connect("a")
		alive(p, "OnConnect")
		p.send(`2["e"]`)
		alive(p, "handler")
		alive(p, "OnError")
		p.ends("1")
		require.Equal(t, "closed", p.next())
		p = f.connect("b") // while OnDisconnect of the last connection runs
		alive(p, "OnDisconnect")
		alive(p, "OnConnect")
		require.NoError(t, f.cl.Close())
		require.Equal(t, "OnDisconnect", receive(t, entered))
		leave <- struct{}{}
	})

	// A rejection leaves the callbacks and events of the connection before it, and takes the place of
	// another rejection.
	t.Run("rejections", func(t *testing.T) {
		f := start(t, nil, engineio.Options{}, at(time.Millisecond))
		calls := f.watch()
		blocked, leave := make(chan struct{}), make(chan struct{})
		f.cl.OnDisconnect(func(_ context.Context, _ *Client, reason string) {
			calls <- "disconnect: " + reason
			blocked <- struct{}{}
			<-leave
		})
		f.drop(f.connect("a"))
		calls.expect(t, "connect", "disconnect: "+transportClose)
		receive(t, blocked)
		p := f.reconnected("b")
		p.send(`2["e",1]`)
		f.synced(p)
		f.drop(p)
		p = f.redialed()
		p.ends(`4{"message":"first"}`)
		require.Equal(t, "closed", p.next())
		p, result := f.dialed()
		p.ends(`4{"message":"second"}`)
		require.EqualError(t, receive(t, result), "second")
		f.cl.mu.Lock()
		require.Len(t, f.cl.base.lives, 3)
		f.cl.mu.Unlock()
		close(leave)
		calls.expect(t, "connect", "event 1 done", "disconnect: "+transportClose)
		receive(t, blocked)
		calls.expect(t, "error: second")
		f.rested(calls)
		f.empty()
		f.logged("DEBUG socketio: unhandled error nsp=/ err=second")
	})

	// Connections that end behind a blocked callback do not pile up.
	t.Run("many connections", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		calls := f.watch()
		leave := make(chan struct{})
		f.cl.OnConnect(func(_ context.Context, cl *Client) error { calls <- "connect"; <-leave; return nil })
		for i := range 4 {
			p := f.connect(fmt.Sprint("id", i))
			if i == 0 {
				calls.expect(t, "connect") // a connection that ends before that can go without
			}
			p.send(`2["e",` + fmt.Sprint(i) + `]`)
			f.synced(p)
			p.ends("1")
			require.Equal(t, "closed", p.next())
			f.cl.mu.Lock()
			require.LessOrEqual(t, len(f.cl.base.lives), 2)
			f.cl.mu.Unlock()
		}
		p, result := f.dialed() // the CONNECT_ERROR of one that never starts goes too
		p.ends(`4{"message":"no"}`)
		require.EqualError(t, receive(t, result), "no")
		f.connect("last")
		close(leave)
		calls.expect(t, "event 0 done", "disconnect: "+serverDisconnect, "connect")
		require.NoError(t, f.cl.Close())
		calls.expect(t, "disconnect: "+clientDisconnect)
		f.rested(calls)
		f.empty()
	})
}
