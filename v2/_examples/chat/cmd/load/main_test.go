package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"

	"github.com/sshaplygin/go-socket.io/v2/_examples/chat/event"
	"github.com/sshaplygin/go-socket.io/v2/_examples/chat/server"
)

// start starts the server of the chat with its metrics. Each session has a queue of groups messages.
func start(t *testing.T, groups int) (url string) {
	t.Helper()
	telemetry, err := server.NewTelemetry(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	options := server.Options(server.NewLogger(t.Output()), telemetry)
	options.OutboundQueueGroups = groups
	srv, err := socketio.NewServer(options)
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
	t.Cleanup(ts.Close)
	t.Cleanup(func() { // Shutdown waits for the functions of the server, which write to the log of the test
		end, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := srv.Shutdown(end); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})
	return ts.URL
}

// TestLoad: every message of a small run is answered, reaches the others in the room and is in the report.
func TestLoad(t *testing.T) {
	url := start(t, 0)

	// 12 clients in rooms of 5, 5 and 2, each with 10 messages.
	r, err := run(t.Context(), config{addr: url, clients: 12, roomSize: 5, rate: 50, size: 64, duration: 200 * time.Millisecond, settle: time.Minute})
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

// silent joins a room of the chat over polling and then polls no more, so what the server sends to it waits.
func silent(t *testing.T, url, room string) {
	t.Helper()
	url += "/socket.io/?EIO=4&transport=polling"
	request := func(method, body string) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		answer, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: %s %v", method, resp.Status, err)
		}
		return string(answer)
	}
	var open struct{ SID string }
	if err := json.Unmarshal([]byte(strings.TrimPrefix(request(http.MethodGet, ""), "0")), &open); err != nil {
		t.Fatal(err)
	}
	url += "&sid=" + open.SID
	request(http.MethodPost, `40/chat,{"nickname":"silent"}`)
	request(http.MethodPost, `42/chat,["join","`+room+`"]`)
	for !strings.Contains(request(http.MethodGet, ""), `["history",`) {
	}
}

// TestPeaks: the report has an overflow that the server has counted during the run and the messages that it
// has queued and not written. A client that reads nothing makes both.
func TestPeaks(t *testing.T) {
	const queue = 64
	url := start(t, queue)
	silent(t, url, room(0, 2))
	r, err := run(t.Context(), config{addr: url, clients: 2, roomSize: 2, rate: 500, size: 1, duration: 400 * time.Millisecond, settle: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	// The 400 messages do not fit in the queue of the third client, and no session has more than a full queue.
	if r.server == nil || r.server.overflows < 1 || r.server.queued < queue/2 || r.server.queued > 3*queue {
		t.Errorf("the metrics of the server are %+v", r.server)
	}
}

// TestLatency: the latency counts from the time at which the message was due, and not from its start.
func TestLatency(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	l := &load{result: result{config: config{addr: start(t, 0), roomSize: 1}, failures: map[string]int{}}}
	cl, err := l.client(0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.Close() }()
	if err := cl.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := event.Join.EmitWithAck(ctx, cl, "late"); err != nil {
		t.Fatal(err)
	}
	due := time.Now().Add(-time.Hour)
	l.message(ctx, cl, event.Post{Room: "late", Text: "x"}, due, 0)
	if most := time.Since(due); len(l.latencies) != 1 || l.latencies[0] < time.Hour || l.latencies[0] > most {
		t.Errorf("latencies %v, want one from 1h to %s; failures %v", l.latencies, most, l.failures)
	}
}

// TestReport: the percentiles, the values of the server and the failures are in the report.
func TestReport(t *testing.T) {
	r := result{
		failures: map[string]int{"\x1b[2J": 2},
		server:   &peaks{overflows: 3, queued: 72, heap: 5 << 20, rss: 57 << 20, procs: 1},
	}
	for i := range 200 {
		r.latencies = append(r.latencies, time.Duration(i+1)*time.Millisecond)
	}
	var report bytes.Buffer
	r.print(&report)
	for _, want := range []string{
		"ack latency: p50 101ms, p99 199ms, max 200ms\n",
		"server: write buffer overflows 3; at most 72 messages queued for all clients, 5 MiB heap in use, 57 MiB resident; GOMAXPROCS 1\n",
		`failed: 2 times "\x1b[2J"`,
	} {
		if !strings.Contains(report.String(), want) {
			t.Errorf("no %q in\n%s", want, &report)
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
