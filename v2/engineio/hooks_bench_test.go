package engineio_test

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gobwas/ws"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
)

// loopConn is a net.Conn that accepts every write and reads frame again and again.
type loopConn struct {
	frame []byte
	at    int
}

func (c *loopConn) Read(p []byte) (int, error) {
	n := copy(p, c.frame[c.at:])
	c.at = (c.at + n) % len(c.frame)
	return n, nil
}
func (*loopConn) Write(p []byte) (int, error)      { return len(p), nil }
func (*loopConn) Close() error                     { return nil }
func (*loopConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (*loopConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (*loopConn) SetDeadline(time.Time) error      { return nil }
func (*loopConn) SetReadDeadline(time.Time) error  { return nil }
func (*loopConn) SetWriteDeadline(time.Time) error { return nil }

// hijackable is a ResponseWriter whose connection is conn.
type hijackable struct {
	http.ResponseWriter
	conn net.Conn
}

func (h hijackable) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return h.conn, bufio.NewReadWriter(bufio.NewReader(h.conn), bufio.NewWriter(h.conn)), nil
}

// discardResponse is a ResponseWriter that keeps nothing.
type discardResponse struct{ header http.Header }

func (w discardResponse) Header() http.Header         { return w.header }
func (w discardResponse) Write(p []byte) (int, error) { return len(p), nil }
func (w discardResponse) WriteHeader(int)             {}

// BenchmarkHooks measures what the hooks cost on the paths that call them, in memory and with
// the logger at ERROR: without hooks (none), and with every hook set to a func that does nothing
// (set).
//
// websocket: one message that the session reads and one that it writes. polling: one message in
// a POST that the session reads, and one that it writes into the answer to a poll.
// handshake: a websocket session that is opened, accepted, closed and removed.
func BenchmarkHooks(b *testing.B) {
	set := &engineio.Hooks{
		HandshakeStart:  func(ctx context.Context, _ *http.Request) context.Context { return ctx },
		HandshakeEnd:    func(context.Context, engineio.SessionInfo, engineio.HandshakeResult) {},
		RequestRejected: func(context.Context, *http.Request, string, error) {},
		SessionOpen:     func(ctx context.Context, _ engineio.SessionInfo) context.Context { return ctx },
		SessionClose: func(context.Context, engineio.SessionInfo, engineio.CloseReason, error, time.Duration) {
		},
		UpgradeStart: func(ctx context.Context, _ engineio.SessionInfo, _, _ string) context.Context { return ctx },
		UpgradeEnd:   func(context.Context, engineio.SessionInfo, string, string, error) {},
		PacketRead:   func(context.Context, engineio.SessionInfo, engineio.PacketInfo) {},
		PacketWrite:  func(context.Context, engineio.SessionInfo, engineio.PacketInfo) {},
		PingSent:     func(context.Context, engineio.SessionInfo) {},
		PongReceived: func(context.Context, engineio.SessionInfo, time.Duration) {},
	}
	log := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	const text = "abcdefghijklmnopqrstuvwxyz012345"
	message := ws.MustCompileFrame(ws.MaskFrame(ws.NewTextFrame([]byte("4" + text))))
	open := func(b *testing.B, srv *engineio.Server, transport string) engineio.Conn {
		r := httptest.NewRequest(http.MethodGet, "/?EIO=4&transport="+transport, nil)
		setHandshakeHeaders(r)
		srv.ServeHTTP(hijackable{httptest.NewRecorder(), &loopConn{frame: message}}, r)
		conn, err := srv.Accept()
		if err != nil {
			b.Fatal(err)
		}
		return conn
	}
	read := func(b *testing.B, conn engineio.Conn) {
		_, r, err := conn.NextReader()
		if err != nil {
			b.Fatal(err)
		}
		_ = r.Close()
	}
	write := func(b *testing.B, conn engineio.Conn) {
		w, err := conn.NextWriter(frame.String)
		if err != nil {
			b.Fatal(err)
		}
		_, _ = io.WriteString(w, text)
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
	for _, bc := range []struct {
		name  string
		hooks *engineio.Hooks
	}{{"none", nil}, {"set", set}} {
		srv := engineio.NewServer(&engineio.Options{Hooks: bc.hooks, Logger: log, PingInterval: time.Hour})
		b.Run("websocket/"+bc.name, func(b *testing.B) {
			conn := open(b, srv, "websocket")
			b.ReportAllocs()
			for b.Loop() {
				read(b, conn)
				write(b, conn)
			}
			_ = conn.Close()
		})
		b.Run("polling/"+bc.name, func(b *testing.B) {
			conn := open(b, srv, "polling")
			target := "/?EIO=4&transport=polling&sid=" + conn.ID()
			served := make(chan struct{})
			b.ReportAllocs()
			for b.Loop() {
				post := httptest.NewRequest(http.MethodPost, target, strings.NewReader("4"+text))
				post.Header.Set("Content-Type", "text/plain; charset=UTF-8")
				go func() { srv.ServeHTTP(discardResponse{http.Header{}}, post); served <- struct{}{} }()
				read(b, conn)
				<-served
				poll := httptest.NewRequest(http.MethodGet, target, nil)
				go func() { srv.ServeHTTP(discardResponse{http.Header{}}, poll); served <- struct{}{} }()
				write(b, conn)
				<-served
			}
			_ = conn.Close()
		})
		b.Run("handshake/"+bc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				conn := open(b, srv, "websocket")
				_ = conn.Close()
				srv.Remove(conn.ID())
			}
		})
	}
}
