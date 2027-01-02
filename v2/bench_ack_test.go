package socketio

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

// BenchmarkAckEcho is one event with a payload of 64 KiB that asks for an acknowledgement and the
// answer of the server, which is the payload: over a websocket connection on the loopback
// interface, with the transport, the session, the parser, the typed handler and the writer of
// the server.
//
// binary: the payload is an attachment, a Binary of the handler. text: it is a JSON string.
//
// The client writes the same bytes for every operation and reads the answer into one buffer,
// so B/op and allocs/op are those of the server. MB/s counts the payload once.
func BenchmarkAckEcho(b *testing.B) {
	const size = 64 << 10
	b.Run("binary", func(b *testing.B) {
		payload := bytes.Repeat([]byte{'!'}, size)
		event := NewAckEvent[Binary, Binary]("echo")
		h := func(_ context.Context, _ *Socket, v Binary) (Binary, error) { return v, nil }
		benchmarkAckEcho(b, size,
			func(n *Namespace) error { return event.Handle(n, h) },
			[]ws.Frame{
				ws.NewTextFrame([]byte(`451-7["echo",{"_placeholder":true,"num":0}]`)),
				ws.NewBinaryFrame(payload),
			},
			[]ws.Frame{
				ws.NewTextFrame([]byte(`461-7[null,{"_placeholder":true,"num":0}]`)),
				ws.NewBinaryFrame(payload),
			})
	})
	b.Run("text", func(b *testing.B) {
		payload := strings.Repeat("a", size)
		event := NewAckEvent[string, string]("echo")
		h := func(_ context.Context, _ *Socket, v string) (string, error) { return v, nil }
		benchmarkAckEcho(b, size,
			func(n *Namespace) error { return event.Handle(n, h) },
			[]ws.Frame{ws.NewTextFrame([]byte(`427["echo","` + payload + `"]`))},
			[]ws.Frame{ws.NewTextFrame([]byte(`437[null,"` + payload + `"]`))})
	})
}

// benchmarkAckEcho writes the frames of request to a server with the handler that handle
// registers and reads the frames of answer, once per operation.
func benchmarkAckEcho(b *testing.B, size int64, handle func(*Namespace) error, request, answer []ws.Frame) {
	srv, err := NewServer(Options{
		Logger: slog.New(slog.DiscardHandler),
		// No PING arrives between the frames of an answer.
		Engine: engineio.Options{PingInterval: time.Hour, PingTimeout: time.Hour},
	})
	require.NoError(b, err)
	n, err := srv.Namespace(bg, "/")
	require.NoError(b, err)
	require.NoError(b, handle(n))
	ts := httptest.NewServer(srv)
	defer func() {
		require.NoError(b, srv.Close())
		ts.Close()
	}()

	conn, buffered, _, err := ws.Dial(bg, "ws"+strings.TrimPrefix(ts.URL, "http")+"/socket.io/?EIO=4&transport=websocket")
	require.NoError(b, err)
	defer conn.Close() //nolint:errcheck // the server may have closed it
	require.NoError(b, conn.SetDeadline(time.Now().Add(10*time.Minute)))
	var r io.Reader = conn
	if buffered != nil { // the server does not write before the client does
		r = buffered
	}
	rw := struct {
		io.Reader
		io.Writer
	}{r, conn}
	open, err := wsutil.ReadServerText(rw)
	require.NoError(b, err)
	require.Equal(b, byte('0'), open[0], "OPEN")
	require.NoError(b, wsutil.WriteClientText(conn, []byte("40")))
	connected, err := wsutil.ReadServerText(rw)
	require.NoError(b, err)
	require.True(b, bytes.HasPrefix(connected, []byte(`40{"sid":`)), "CONNECT: %s", connected)

	wire := func(frames []ws.Frame, mask bool) []byte {
		var buf bytes.Buffer
		for _, f := range frames {
			if mask {
				f = ws.MaskFrameWith(f, [4]byte{1, 2, 3, 4}) // copies the payload
			}
			require.NoError(b, ws.WriteFrame(&buf, f))
		}
		return buf.Bytes()
	}
	out, want := wire(request, true), wire(answer, false)
	got := make([]byte, len(want))
	b.SetBytes(size)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := conn.Write(out); err != nil {
			b.Fatal(err)
		}
		if _, err := io.ReadFull(r, got); err != nil {
			b.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			b.Fatalf("the answer differs: %.80q", got)
		}
	}
}
