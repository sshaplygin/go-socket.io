//go:build conformance

// Package conformance runs clients of Node against the Go server: the official test suites of
// Engine.IO v4 against engineio and of Socket.IO v5 against the root package, and cases of
// socket.io-client against the root package.
package conformance

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
)

// engineIOTests is the number of tests of testdata/engine.io/test-suite.js.
const engineIOTests = 25

// TestEngineIOProtocol runs the Engine.IO v4 suite of the protocol specification, with the
// options it expects, against an echo server.
func TestEngineIOProtocol(t *testing.T) {
	srv := engineio.NewServer(suiteOptions())
	go func() {
		for {
			conn, err := srv.Accept()
			if err != nil {
				return
			}
			go echo(srv, conn)
		}
	}()
	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer func() { _ = srv.Close() }()
	runSuite(t, "test-suite.js", engineIOTests, ts.Listener.Addr())
}

// suiteOptions are the options that both official suites expect.
func suiteOptions() *engineio.Options {
	return &engineio.Options{
		PingInterval: 300 * time.Millisecond,
		PingTimeout:  200 * time.Millisecond,
		MaxPayload:   1e6,
	}
}

// runSuite runs a mocha suite, a file relative to testdata/engine.io, against the server at
// addr. It fails unless exactly the given number of tests pass and none fails or is skipped.
func runSuite(t *testing.T, file string, tests int, addr net.Addr) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "node_modules/mocha/bin/mocha.js",
		"--require", "./node-imports.js", "--reporter", "./reporter.cjs", "--forbid-only", "--forbid-pending", file)
	cmd.Dir = "testdata/engine.io"
	cmd.Env = append(cmd.Environ(), "ENGINE_IO_HOST="+addr.String())
	out, err := cmd.CombinedOutput()
	t.Logf("%s", out)
	if err != nil {
		t.Fatalf("suite failed (npm ci installs its dependencies in %s): %v", cmd.Dir, err)
	}
	if want := fmt.Sprintf("\n  %d passing", tests); !strings.Contains(string(out), want) {
		t.Fatalf("suite did not report %q", want)
	}
}

// echo returns every message of conn until it ends. The server answers a POST when the reader of its
// last message is closed, so a message is queued before that: the poll that follows the POST finds
// all its messages and gets them in one body, as from the Node server.
func echo(srv *engineio.Server, conn engineio.Conn) {
	q := &outbox{more: make(chan struct{}, 1)}
	defer func() { _ = conn.Close(); srv.Remove(conn.ID()); close(q.more) }()
	go q.write(conn)
	for {
		ft, r, err := conn.NextReader()
		if err != nil {
			return
		}
		data, err := io.ReadAll(r)
		if err == nil {
			q.add(payload.Packet{Frame: ft, Type: packet.MESSAGE, Data: data})
		}
		if closeErr := r.Close(); err != nil || closeErr != nil {
			return
		}
	}
}

// outbox holds the messages that wait for write, as the queue of the Socket.IO server does.
type outbox struct {
	mu   sync.Mutex
	msgs []payload.Packet
	more chan struct{}
}

func (q *outbox) add(m payload.Packet) {
	q.mu.Lock()
	q.msgs = append(q.msgs, m)
	q.mu.Unlock()
	select {
	case q.more <- struct{}{}:
	default:
	}
}

func (q *outbox) take() []payload.Packet {
	q.mu.Lock()
	defer q.mu.Unlock()
	msgs := q.msgs
	q.msgs = nil
	return msgs
}

// write sends on polling what is queued when a poll arrives in the response to it, and on websocket
// one message after another, until more is closed or conn ends.
func (q *outbox) write(conn engineio.Conn) {
	for range q.more {
		_, err := conn.(engineio.BatchWriter).WriteBatch(q.take)
		if err == errors.ErrUnsupported { // websocket
			for _, m := range q.take() {
				write(conn, m.Frame, m.Data)
			}
		} else if err != nil {
			return
		}
	}
}

func write(conn engineio.Conn, ft frame.Type, data []byte) {
	w, err := conn.NextWriter(ft)
	if err != nil {
		return
	}
	_, _ = w.Write(data)
	_ = w.Close()
}
