package websocket

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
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

// bufferConn records the end of the buffer that the last write came from, calls during in the write when
// it is set, fails the write with err when it is set, and has no peer.
type bufferConn struct {
	sourceConn
	during func()
	err    error
	end    *byte
}

func (c *bufferConn) Write(p []byte) (int, error) {
	buf := p[:cap(p)]
	c.end = &buf[len(buf)-1]
	if c.during != nil {
		c.during()
	}
	return len(p), c.err
}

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

// buffersInUse writes a message of 40000 bytes on each of n connections, every one while the write before
// it is in progress, and returns the ends of their buffers. The writes hold n writers at the same time, so
// one that lies in the pool behind others is found too.
func buffersInUse(t *testing.T, clientSide bool, n int) (ends []*byte) {
	t.Helper()
	c := &bufferConn{}
	if n > 1 {
		c.during = func() { ends = buffersInUse(t, clientSide, n-1) }
	}
	require.NoError(t, writeText(t, defaultConn(t, c, clientSide), 40000))
	return append(ends, c.end)
}

// TestFailedWriterIsNotReused: no connection gets the writer of a write that failed. Its buffer stands
// for the writer, so the test does not need a library that keeps the error in a pooled writer. Several
// rounds, for the reason above.
func TestFailedWriterIsNotReused(t *testing.T) {
	broken := errors.New("broken pipe of the first connection")
	for _, clientSide := range []bool{false, true} {
		t.Run(fmt.Sprintf("client %v", clientSide), func(t *testing.T) {
			for range 50 {
				failing := &bufferConn{err: broken}
				require.ErrorIs(t, writeText(t, defaultConn(t, failing, clientSide), pooledMessage), broken)
				require.NotNil(t, failing.end)
				if slices.Contains(buffersInUse(t, clientSide, 4), failing.end) {
					t.Fatal("a connection writes with the writer whose write has failed on another one")
				}
			}
		})
	}
}

// TestWriterServesOneWrite: writes that are in progress at the same time on several connections come
// from different buffers, also after a write whose writer has gone back to the pool.
func TestWriterServesOneWrite(t *testing.T) {
	for _, clientSide := range []bool{false, true} {
		t.Run(fmt.Sprintf("client %v", clientSide), func(t *testing.T) {
			for range 50 {
				require.NoError(t, writeText(t, defaultConn(t, &bufferConn{}, clientSide), pooledMessage))
				used := map[*byte]bool{}
				for _, end := range buffersInUse(t, clientSide, 4) {
					if used[end] {
						t.Fatal("two connections write from one buffer")
					}
					used[end] = true
				}
			}
		})
	}
}
