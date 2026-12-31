package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// deadline is only how long a failed test waits.
const deadline = 10 * time.Second

// records gets the log, one record for each Write.
type records chan string

func (r records) Write(p []byte) (int, error) {
	r <- string(p)
	return len(p), nil
}

// expect fails unless the next record of the connection sid that has the text msg has the others too.
func (r records) expect(t *testing.T, sid, msg string, others ...string) {
	t.Helper()
	timeout := time.After(deadline)
	for {
		select {
		case record := <-r:
			if !strings.Contains(record, msg) || !strings.Contains(record, "sid="+sid) {
				continue
			}
			for _, other := range others {
				if !strings.Contains(record, other) {
					t.Errorf("no %q in %s", other, record)
				}
			}
			return
		case <-timeout:
			t.Fatalf("no record %q of %s", msg, sid)
		}
	}
}

// start runs a server and returns its URL, its log and a func that ends it and waits for its end.
func start(t *testing.T) (url string, logs records, stop func()) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	logs = make(records, 64)
	served := make(chan error, 1)
	go func() { served <- serve(ctx, logs, l) }()
	return "http://" + l.Addr().String() + "/engine.io/", logs, func() {
		t.Helper()
		cancel()
		select {
		case err := <-served:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(deadline):
			t.Fatal("serve does not return")
		}
	}
}

func checkEcho(t *testing.T, conn engineio.Conn, typ frame.Type, message string) {
	t.Helper()
	w, err := conn.NextWriter(typ)
	if err == nil {
		_, err = io.WriteString(w, message)
	}
	if err == nil {
		err = w.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	got, r, err := conn.NextReader()
	if err != nil {
		t.Fatal(err)
	}
	answer, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil || got != typ || string(answer) != message {
		t.Fatalf("the answer to %q (%v) is %q (%v), %v", message, typ, answer, got, err)
	}
}

// peer is a polling client that polls only when the test does.
type peer struct{ url, sid string }

var requests = http.Client{Timeout: deadline}

func body(t *testing.T, resp *http.Response, err error) string {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func open(t *testing.T, url string) peer {
	t.Helper()
	url += "?EIO=4&transport=polling"
	resp, err := requests.Get(url)
	packet := body(t, resp, err)
	var params struct{ SID string }
	if err := json.Unmarshal([]byte(packet[1:]), &params); err != nil { // behind the packet type
		t.Fatal(err)
	}
	return peer{url + "&sid=" + params.SID, params.SID}
}

// post sends packets in one request and returns the answer to it, which comes when the server has read
// them all.
func (p peer) post(t *testing.T, packets ...string) string {
	t.Helper()
	resp, err := requests.Post(p.url, "text/plain", strings.NewReader(strings.Join(packets, "\x1e")))
	return body(t, resp, err)
}

func (p peer) poll(t *testing.T) []string {
	t.Helper()
	resp, err := requests.Get(p.url)
	return strings.Split(body(t, resp, err), "\x1e")
}

// checkGoroutines waits until this goroutine is the only one that runs code of the module. The websocket
// transport has at most two seconds to close a socket.
func checkGoroutines(t *testing.T) {
	t.Helper()
	requests.CloseIdleConnections()
	buffer := make([]byte, 1<<20)
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		stacks := strings.SplitN(string(buffer[:runtime.Stack(buffer, true)]), "\n\n", 2) // this one is first
		if len(stacks) < 2 || !strings.Contains(stacks[1], "go-socket.io/v2/") {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("goroutines remain:\n%s", stacks[1])
		}
	}
}

// TestServe has, on each transport, a client that stays while one leaves and one breaks the protocol.
func TestServe(t *testing.T) {
	for _, tr := range []transport.Transport{&polling.Transport{}, &websocket.Transport{}} {
		t.Run(tr.Name(), func(t *testing.T) {
			url, logs, stop := start(t)
			dialer := client.Dialer{Transports: []transport.Transport{tr}}
			dial := func() engineio.Conn {
				conn, err := dialer.Dial(url, nil)
				if err != nil {
					t.Fatal(err)
				}
				bound := time.AfterFunc(deadline, func() { _ = conn.Close() }) // of its reads
				t.Cleanup(func() {
					bound.Stop()
					_ = conn.Close()
				})
				return conn
			}
			stays, leaves := dial(), dial()
			checkEcho(t, leaves, frame.String, "text")
			if err := leaves.Close(); err != nil {
				t.Error(err)
			}
			logs.expect(t, leaves.ID(), "disconnected", "level=INFO", `reason="transport close"`)
			breaks := open(t, url)
			breaks.post(t, "2") // a PING, which only a server sends
			logs.expect(t, breaks.sid, "connection failed", "level=WARN", "invalid heartbeat direction")
			checkEcho(t, stays, frame.String, "héllo")
			checkEcho(t, stays, frame.Binary, "\x00\xff\x1e")

			stop()
			if _, _, err := stays.NextReader(); err == nil {
				t.Error("a message after the end of the server")
			}
			logs.expect(t, stays.ID(), "disconnected", "level=INFO", `reason="server shutting down"`)
		})
		checkGoroutines(t)
	}
}

// TestReadDoesNotWaitForWrite has a client that polls only after its POST has ended, as engine.io-client
// does when it upgrades to websocket.
func TestReadDoesNotWaitForWrite(t *testing.T) {
	url, _, stop := start(t)
	p := open(t, url)
	want := []string{"4one", "4two", "4three"}
	if answer := p.post(t, want...); answer != "ok" {
		t.Fatalf("the answer to the POST is %q", answer)
	}
	var got []string
	for len(got) < len(want) {
		got = append(got, p.poll(t)...)
	}
	if !slices.Equal(got, want) {
		t.Errorf("the echoes are %q", got)
	}
	stop()
	checkGoroutines(t)
}

// TestQueueFull has clients that send and never poll. Only their own connection ends.
func TestQueueFull(t *testing.T) {
	url, logs, stop := start(t)
	many, large := open(t, url), open(t, url)
	want := []string{"level=WARN", `reason="echo queue full"`, errQueueFull.Error()}

	many.post(t, slices.Repeat([]string{"4"}, maxQueued+2)...) // one is being written
	logs.expect(t, many.sid, "connection failed", want...)

	const size = 1 << 19
	for range maxQueuedBytes / size {
		if answer := large.post(t, "4"+strings.Repeat("x", size)); answer != "ok" {
			t.Fatalf("the answer to a POST within the bound is %q", answer)
		}
	}
	large.post(t, "4x")
	logs.expect(t, large.sid, "connection failed", want...)
	stop()
	checkGoroutines(t)
}

// TestServeFails has a listener that is closed: the only errors of serve are those of the server.
func TestServeFails(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := serve(context.Background(), io.Discard, l); err == nil {
		t.Error("no error")
	}
	checkGoroutines(t)
}
