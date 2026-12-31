package session

import (
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// messageConn has a message for each NextReader and takes every packet.
type messageConn struct {
	failingConn
	data strings.Reader
	body io.ReadCloser
}

func (c *messageConn) NextReader() (frame.Type, packet.Type, io.ReadCloser, error) {
	c.data.Reset("abcdefghijklmnopqrstuvwxyz012345")
	return frame.String, packet.MESSAGE, c.body, nil
}

func (c *messageConn) NextWriter(frame.Type, packet.Type) (io.WriteCloser, error) {
	return discard{}, nil
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }
func (discard) Close() error                { return nil }

// BenchmarkSessionRead is the cost of the session for one message, without a transport: "idle"
// while no PONG is due, "pong due" after the first message that arrives while one is, and
// "extends" for that message itself, which starts the ping timeout again.
func BenchmarkSessionRead(b *testing.B) {
	run := func(b *testing.B, pongDue bool, before func(*Session)) {
		conn := &messageConn{}
		conn.body = io.NopCloser(&conn.data)
		s, err := New(conn, "sid1", "websocket", transport.ConnParameters{
			PingInterval: time.Hour, PingTimeout: time.Hour,
		}, slog.New(slog.DiscardHandler))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		if err := s.InitSession(); err != nil {
			b.Fatal(err)
		}
		if pongDue {
			s.ping()
		}
		b.ReportAllocs()
		for b.Loop() {
			before(s)
			_, r, err := s.NextReader()
			if err != nil {
				b.Fatal(err)
			}
			_ = r.Close()
		}
	}
	b.Run("idle", func(b *testing.B) { run(b, false, func(*Session) {}) })
	b.Run("pong due", func(b *testing.B) { run(b, true, func(*Session) {}) })
	b.Run("extends", func(b *testing.B) { run(b, true, func(s *Session) { s.pongExtendable.Store(true) }) })
}
