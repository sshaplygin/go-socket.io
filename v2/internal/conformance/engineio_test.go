//go:build conformance

// Package conformance runs clients of Node against the Go server: the official test suites of
// Engine.IO v4 against engineio and of Socket.IO v5 against the root package, and cases of
// socket.io-client against the root package.
package conformance

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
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

// echo returns every message of conn until it ends. The reader does not wait for a write,
// as engineio.Conn.NextReader requires: on polling a write waits for the next poll. Writers
// that wait together share the body of that poll in the order they came, so each one gets a
// moment to start waiting before the next.
func echo(srv *engineio.Server, conn engineio.Conn) {
	defer func() { _ = conn.Close(); srv.Remove(conn.ID()) }()
	for {
		ft, r, err := conn.NextReader()
		if err != nil {
			return
		}
		data, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil {
			return
		}
		written := make(chan struct{})
		go func() { defer close(written); write(conn, ft, data) }()
		select {
		case <-written:
		case <-time.After(5 * time.Millisecond):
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
