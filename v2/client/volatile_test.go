package client

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// drops requires that a volatile message of s is dropped, with and without a request.
func drops(t *testing.T, e socketio.Endpoint) {
	t.Helper()
	require.NoError(t, e.SendPacket(bg, event(`["volatile"]`)))
	_, err := e.RequestAck(bg, event(`["volatile"]`))
	require.ErrorIs(t, err, socketio.ErrVolatileDropped)
}

func TestClientVolatile(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		// Without a connection, whatever the reason, nothing arrives later.
		t.Run("not connected", func(t *testing.T) {
			f := start(t, tr, engineio.Options{}, at(time.Millisecond))
			b := f.cl.Socket("/b")
			drops(t, f.cl.Volatile())
			p, result := f.dialed()
			drops(t, f.cl.Volatile())
			p.ack(f.cl.Socket("/"), "a")
			require.NoError(t, receive(t, result))
			drops(t, b.Volatile())
			p.open(b, "b")

			reached, resume := make(chan struct{}), make(chan struct{})
			f.cl.OnReconnectAttempt(func(int) { close(reached); <-resume })
			f.drop(p)
			receive(t, reached)
			drops(t, f.cl.Volatile())
			drops(t, b.Volatile())
			require.NoError(t, b.SendPacket(bg, event(`["held"]`)))
			close(resume)
			p = f.reconnected("a2")
			require.Equal(t, "0/b,", p.next())
			drops(t, b.Volatile())
			p.ack(b, "b2")
			require.Equal(t, `2/b,["held"]`, p.next())
			p.works(f.cl.Socket("/"), b)
			f.queued(0)
			f.pendingAcks(0)
		})

		t.Run("idle", func(t *testing.T) {
			f := start(t, tr, engineio.Options{})
			b := f.cl.Socket("/b")
			p := f.connect("a")
			p.open(b, "b")
			for _, e := range []struct {
				socketio.Endpoint
				prefix string
			}{{f.cl.Volatile(), ""}, {b.Volatile(), "/b,"}} {
				f.queued(0)
				require.NoError(t, e.SendPacket(bg, event(`["position",1]`)))
				require.Equal(t, "2"+e.prefix+`["position",1]`, p.next())
				f.queued(0)
				answer := make(chan parser.Arguments, 1)
				go func() {
					args, err := e.RequestAck(bg, event(`["ask"]`))
					if err == nil {
						answer <- args
					}
				}()
				text := p.next()
				require.Contains(t, text, `["ask"]`)
				p.send("3" + text[1:len(text)-len(`["ask"]`)] + "[7]")
				require.Equal(t, "7", string(receive(t, answer).Values[0]))
			}
		})

		// The writer is held in a write.
		for _, first := range []bool{true, false} {
			t.Run(map[bool]string{true: "behind a volatile message", false: "behind a message"}[first], func(t *testing.T) {
				g := &gated{Transport: tr}
				g.shut()()
				f := start(t, g, engineio.Options{}, WithWriteBufferSize(4))
				b := f.cl.Socket("/b")
				p := f.connect("a")
				p.open(b, "b")
				f.queued(0)
				reopen := g.shut()
				t.Cleanup(reopen)
				if first {
					require.NoError(t, f.cl.Volatile().SendPacket(bg, event(`["first"]`)))
				} else {
					require.NoError(t, b.SendPacket(bg, event(`["first"]`)))
				}
				for range 5000 {
					require.NoError(t, f.cl.Volatile().SendPacket(bg, event(`["volatile"]`)))
					require.NoError(t, b.Volatile().SendPacket(bg, event(`["volatile"]`)))
				}
				f.queued(1)
				drops(t, f.cl.Volatile())
				drops(t, b.Volatile())
				f.pendingAcks(0)
				require.NoError(t, f.cl.SendPacket(bg, event(`["last"]`)))
				reopen()
				if first {
					require.Equal(t, `2["first"]`, p.next())
				} else {
					require.Equal(t, `2/b,["first"]`, p.next())
				}
				require.Equal(t, `2["last"]`, p.next())
				p.works(f.cl.Socket("/"), b)
			})
		}
	})

	// What another namespace holds is a reservation: it hinders a volatile message only when there is no
	// room beside it.
	// What another namespace holds is a reservation, not a message that waits.
	for size, fits := range map[int]bool{2: false, 3: true} {
		t.Run(map[bool]string{false: "no room beside the held", true: "room beside the held"}[fits], func(t *testing.T) {
			f := start(t, nil, engineio.Options{}, WithWriteBufferSize(size))
			b := f.cl.Socket("/b")
			p := f.connect("a")
			f.queued(0)
			for range 2 {
				require.NoError(t, b.SendPacket(bg, event(`["held"]`)))
			}
			if fits {
				require.NoError(t, f.cl.Volatile().SendPacket(bg, event(`["fits"]`)))
				require.Equal(t, `2["fits"]`, p.next())
			} else {
				drops(t, f.cl.Volatile())
			}
			p.open(b, "b")
			require.Equal(t, `2/b,["held"]`, p.next())
			require.Equal(t, `2/b,["held"]`, p.next())
			p.works(b)
		})
	}

	t.Run("errors", func(t *testing.T) {
		f := start(t, websocket.Default, engineio.Options{}, WithMaxMessageSize(1000))
		f.connect("a")
		f.queued(0)
		v := f.cl.Volatile()
		both := func(ctx context.Context, p parser.Packet, want error) {
			t.Helper()
			require.ErrorIs(t, v.SendPacket(ctx, p), want)
			_, err := v.RequestAck(ctx, p)
			require.ErrorIs(t, err, want)
		}
		both(bg, event(`{}`), parser.ErrInvalid)
		both(bg, event(`["e",{"_placeholder":true,"num":0}]`, make([]byte, 1001)), socketio.ErrMessageTooLarge)
		cancelled, cancel := context.WithCancel(bg)
		cancel()
		both(cancelled, event(`["e"]`), context.Canceled)
		require.NoError(t, f.cl.Close())
		both(bg, event(`["e"]`), socketio.ErrSocketClosed)
	})
}
