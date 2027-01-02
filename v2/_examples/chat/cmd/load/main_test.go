package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"

	"github.com/sshaplygin/go-socket.io/v2/_examples/chat/server"
)

// TestLoad: every message of a small run is answered, reaches the others in the room and is in the report.
func TestLoad(t *testing.T) {
	telemetry, err := server.NewTelemetry(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	srv, err := socketio.NewServer(server.Options(server.NewLogger(t.Output()), telemetry))
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Register(t.Context(), srv); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/socket.io/", srv)
	mux.Handle("/metrics", telemetry.Metrics)
	ts := httptest.NewServer(mux)
	defer ts.Close()
	defer func() { // Shutdown waits for the functions of the server, which write to the log of the test
		end, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := srv.Shutdown(end); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	}()

	// 12 clients in rooms of 5, 5 and 2, each with 10 messages.
	r, err := run(t.Context(), config{addr: ts.URL, clients: 12, roomSize: 5, rate: 50, size: 64, duration: 200 * time.Millisecond, settle: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(10*10*4 + 2*10*1); r.sent != 120 || r.answered != 120 || r.expected != want || r.delivered != want || len(r.failures) != 0 {
		t.Errorf("sent %d, answered %d, delivered %d of %d, failures %v", r.sent, r.answered, r.delivered, r.expected, r.failures)
	}
	if len(r.latencies) != 120 || r.latencies[0] <= 0 || r.percentile(0.5) > r.percentile(0.99) || r.inFlight < 1 {
		t.Errorf("latencies %v, %d in flight", r.latencies, r.inFlight)
	}
	if r.server == nil || r.server.overflows != 0 || r.server.heap == 0 {
		t.Errorf("the metrics of the server are %+v", r.server)
	}
	var report bytes.Buffer
	r.print(&report)
	for _, want := range []string{"sent: 120 messages", "p99 ", "write buffer overflows 0;"} {
		if !strings.Contains(report.String(), want) {
			t.Errorf("no %q in\n%s", want, &report)
		}
	}

	// The clients end in the background, and nothing of the program remains.
	for end := time.Now().Add(time.Minute); ; time.Sleep(time.Millisecond) {
		stacks := make([]byte, 1<<20)
		stacks = stacks[:runtime.Stack(stacks, true)]
		if !bytes.Contains(stacks, []byte("/cmd/load.(")) {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("a goroutine remains:\n%s", stacks)
		}
	}
}

// TestUnreachable: a server that does not answer is an error, and so is a flag that makes no sense.
func TestUnreachable(t *testing.T) {
	ts := httptest.NewServer(http.NotFoundHandler())
	defer ts.Close()
	c := config{addr: ts.URL, clients: 3, roomSize: 2, rate: 1, size: 1, duration: time.Second}
	if _, err := run(t.Context(), c); err == nil || errors.Is(err, t.Context().Err()) {
		t.Errorf("got %v", err)
	}
	c.roomSize = 0
	if _, err := run(t.Context(), c); err == nil {
		t.Error("no error for rooms without clients")
	}
}
