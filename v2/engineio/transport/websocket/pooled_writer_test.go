package websocket

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

// pooledMessage is the size of the one message, type byte included, whose writer goes back to the
// pool of wsutil when the buffer is sized to the message, on a server and on a client. The pool then
// serves the messages of 32755 to 65522 bytes of every connection of the process with it.
const pooledMessage = 65532

// defaultConn returns a connection on raw with the buffer sizes and the limit of Default.
func defaultConn(t *testing.T, raw net.Conn, clientSide bool) *conn {
	t.Helper()
	c, err := newConn(raw, nil, clientSide, url.URL{}, nil, Default.maxBytes(), Default.ReadBufferSize, Default.WriteBufferSize)
	require.NoError(t, err)
	return c
}

// writeText sends a text packet whose message has size bytes, the type byte included.
func writeText(t *testing.T, c *conn, size int) error {
	t.Helper()
	w, err := c.NextWriter(frame.String, packet.MESSAGE)
	require.NoError(t, err)
	_, err = w.Write(bytes.Repeat([]byte("a"), size-1))
	require.NoError(t, err)
	return w.Close()
}

// TestFailedWriteStaysOnItsConnection: a write that fails on one connection fails no write on another
// one, whatever the sides and the sizes of the messages. The connections share the pool of writers of
// wsutil. A round can miss a fault, because a sync.Pool may drop what it gets, so there are several.
func TestFailedWriteStaysOnItsConnection(t *testing.T) {
	broken := errors.New("broken pipe of the first connection")
	for _, side := range []struct{ failing, healthy bool }{{false, false}, {false, true}, {true, false}, {true, true}} {
		t.Run(fmt.Sprintf("failing client %v, healthy client %v", side.failing, side.healthy), func(t *testing.T) {
			for range 8 {
				for _, size := range []int{32755, 40000, 65522, pooledMessage} {
					failing := defaultConn(t, failingConn{writeErr: broken}, side.failing)
					require.ErrorIs(t, writeText(t, failing, pooledMessage), broken)

					near, far := net.Pipe()
					for _, end := range []net.Conn{near, far} {
						require.NoError(t, end.SetDeadline(time.Now().Add(30*time.Second)))
					}
					healthy, peer := defaultConn(t, near, side.healthy), defaultConn(t, far, !side.healthy)
					read := make(chan int, 1)
					go func() {
						_, msg, _ := peer.mc.readMessage()
						read <- len(msg)
					}()
					err := writeText(t, healthy, size)
					got := <-read // after a failed write the connection is closed, which ends the read
					require.NoError(t, near.Close())
					require.NoError(t, far.Close())
					require.NoError(t, err, "a message of %d bytes on a healthy connection", size)
					require.Equal(t, size, got, "bytes that the peer read")
				}
			}
		})
	}
}
