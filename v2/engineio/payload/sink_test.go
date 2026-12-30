package payload

import (
	"bytes"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

// recordingSink keeps the packets of an internal.PacketSink and the calls of its other methods.
type recordingSink struct{ got []string }

func (s *recordingSink) Wrote(_ frame.Type, pt packet.Type, data []byte, borrowed bool) {
	text := pt.String() + " " + string(data)
	if borrowed {
		text += " borrowed"
	}
	s.got = append(s.got, text)
}
func (s *recordingSink) Later()     { s.got = append(s.got, "later") }
func (s *recordingSink) WroteNoop() { s.got = append(s.got, "own noop") }
func (s *recordingSink) Wait()      { s.got = append(s.got, "wait") }

// stuckWriter blocks in Write until release is closed.
type stuckWriter struct{ entered, release chan struct{} }

func (w stuckWriter) Write(p []byte) (int, error) {
	close(w.entered)
	<-w.release
	return len(p), nil
}

// TestPacketSink: the sink gets the packets of each body in their order before the write. The
// calls that follow it are left to the writers, except for a packet without a writer that waits
// for the body: FlushOut waits for the hook of the NOOP that answers a poll of a paused payload, and
// leaves the packets of a body that is being written when the payload closes to another goroutine.
func TestPacketSink(t *testing.T) {
	sink := &recordingSink{}
	p := New(0, 0)
	internal.SetPayloadSink(p, sink)
	written := make(chan error, 1)
	go func() {
		_, err := p.WriteBatch(func() []Packet {
			return []Packet{{Frame: frame.String, Type: packet.MESSAGE, Data: []byte("a")}, {Frame: frame.String, Type: packet.MESSAGE, Data: []byte("b")}}
		})
		written <- err
	}()
	require.NoError(t, p.FlushOut(io.Discard))
	require.NoError(t, <-written)
	require.Equal(t, []string{"message a borrowed", "message b borrowed"}, sink.got)

	sink.got = nil
	p.Pause()
	var body bytes.Buffer
	require.NoError(t, p.FlushOut(&body))
	require.Equal(t, "6", body.String())
	require.Equal(t, []string{"own noop", "wait"}, sink.got)
	p.Resume()

	sink.got = nil
	stuck := stuckWriter{make(chan struct{}), make(chan struct{})}
	flushed := make(chan error, 1)
	go func() { flushed <- p.FlushOut(stuck) }()
	w, err := p.NextWriter(frame.String, packet.MESSAGE)
	require.NoError(t, err)
	closed := make(chan error, 1)
	go func() { closed <- w.Close() }()
	<-stuck.entered
	require.NoError(t, p.Close())
	require.Error(t, <-closed)
	close(stuck.release)
	require.NoError(t, <-flushed)
	require.Equal(t, []string{"message ", "later"}, sink.got)
}
