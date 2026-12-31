package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// deadline is only how long a failed test waits.
const deadline = 30 * time.Second

type buffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// tab is a client in the namespace /chat.
type tab struct {
	t    *testing.T
	conn engineio.Conn
}

func openTab(t *testing.T, url string) tab {
	t.Helper()
	d := client.Dialer{Transports: []transport.Transport{&websocket.Transport{}}}
	conn, err := d.Dial(url+"/socket.io/", nil)
	if err != nil {
		t.Fatal(err)
	}
	c := tab{t, conn}
	t.Cleanup(func() { _ = conn.Close() })
	if got := c.ask(`0/chat,{"name":"alice"}`); !strings.HasPrefix(got, `0/chat,{"sid":`) {
		t.Fatalf("answer to the CONNECT: %s", got)
	}
	return c
}

func (c tab) send(packet string) {
	c.t.Helper()
	w, err := c.conn.NextWriter(frame.String)
	if err == nil {
		_, err = io.WriteString(w, packet)
	}
	if err == nil {
		err = w.Close()
	}
	if err != nil {
		c.t.Fatal(err)
	}
}

// ask sends packet and returns the next packet of the server.
func (c tab) ask(packet string) string {
	c.t.Helper()
	c.send(packet)
	_, r, err := c.conn.NextReader()
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	got, err := io.ReadAll(r)
	if err != nil {
		c.t.Fatal(err)
	}
	return string(got)
}

func get(t *testing.T, url string) string {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s: %s %v", url, resp.Status, err)
	}
	return string(body)
}

// waitSessions waits until the sum of engineio_sessions over the transports is want. The end of
// a session comes some time after its client has left.
func waitSessions(t *testing.T, url string, want int) {
	t.Helper()
	series := regexp.MustCompile(`(?m)^engineio_sessions\{.*\} (\d+)$`)
	for end := time.Now().Add(deadline); ; time.Sleep(5 * time.Millisecond) {
		sum := 0
		for _, m := range series.FindAllStringSubmatch(get(t, url+"/metrics"), -1) {
			n, _ := strconv.Atoi(m[1])
			sum += n
		}
		if sum == want {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("%d sessions, want %d", sum, want)
		}
	}
}

// gone opens a session over polling, sends connect, the CONNECT packet of its namespace, reads the answer
// and never polls again: what the server sends to it from then on stays in its queue.
func gone(t *testing.T, url, connect string) {
	t.Helper()
	url += "/socket.io/?EIO=4&transport=polling"
	poll := func() string {
		resp, err := http.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("poll: %s %q %v", resp.Status, body, err)
		}
		return string(body)
	}
	var open struct {
		SID string `json:"sid"`
	}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(poll(), "0")), &open); err != nil || open.SID == "" {
		t.Fatalf("no session: %v", err)
	}
	url += "&sid=" + open.SID
	resp, err := http.Post(url, "text/plain", strings.NewReader("4"+connect))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if got := poll(); !strings.HasPrefix(got, "4"+connect[:1]) || !strings.Contains(got, `{"sid":`) {
		t.Fatalf("answer to the CONNECT: %s", got)
	}
}

// TestShutdownDeadline: a client over polling that is gone with a message in its queue holds Shutdown until
// its deadline. serve logs that and returns nil, so main ends with status 0.
func TestShutdownDeadline(t *testing.T) {
	collector := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
	}))
	defer collector.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.URL)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	url := "http://" + l.Addr().String()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	var logs buffer
	served := make(chan error, 1)
	go func() { served <- serve(ctx, &logs, []net.Listener{l}) }()

	gone(t, url, `0/chat,{"name":"gone"}`)
	// The acknowledgement comes after the message is queued for the other client.
	if got := openTab(t, url).ask(`2/chat,1["message",{"text":"last"}]`); got != `3/chat,1[null,{"recipients":1}]` {
		t.Fatalf("answer to the message: %s", got)
	}

	stop()
	select {
	case err := <-served:
		if err != nil {
			t.Errorf("serve: %v", err)
		}
	case <-time.After(deadline):
		t.Fatal("the server does not end")
	}
	logs.mu.Lock()
	defer logs.mu.Unlock()
	if !strings.Contains(logs.buf.String(), "shutdown: messages were discarded") {
		t.Errorf("Shutdown did not end with its deadline:\n%s", logs.buf.String())
	}
}

// TestServe runs two servers in one process with a collector that keeps what it gets: a message
// has a span, its records have the IDs of that span, the metrics count it, and each server writes
// only its own records.
func TestServe(t *testing.T) {
	var exported, logs buffer
	collector := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(&exported, r.Body)
	}))
	defer collector.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.URL)
	defer logger.Level.Set(logger.Level.Level())
	logger.Level.Set(logger.LevelTrace)

	var listeners []net.Listener
	for range 2 {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, l)
	}
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- serve(ctx, &logs, listeners) }()
	defer stop()

	one, two := listeners[0].Addr().String(), listeners[1].Addr().String()
	url := "http://" + one
	if !strings.Contains(get(t, url), "<title>") {
		t.Error("no page")
	}
	first, second := openTab(t, url), openTab(t, "http://"+two)
	owner := map[string]string{first.conn.ID(): one, second.conn.ID(): two}
	waitSessions(t, url, 2)

	if got := first.ask(`2/chat,1["message",{"text":"hello"}]`); got != `3/chat,1[null,{"recipients":0}]` {
		t.Errorf("answer to the message: %s", got)
	}
	if got := first.ask(`2/chat,2["message",{"text":" "}]`); !strings.HasPrefix(got, `3/chat,2[{"code":"internal_error"`) {
		t.Errorf("answer to the empty message: %s", got)
	}
	// The hook of an event runs before the next event starts.
	if want := `socketio_events_received_total{event="message",nsp="/chat",result="ok"} 1`; !strings.Contains(get(t, url+"/metrics"), want) {
		t.Errorf("no %s in\n%s", want, get(t, url+"/metrics"))
	}
	second.send(`2/chat,["message"`) // is no packet, which ends the session
	waitSessions(t, url, 1)
	if err := first.conn.Close(); err != nil {
		t.Fatal(err)
	}
	waitSessions(t, url, 0)

	stop()
	select {
	case err := <-served:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(deadline):
		t.Fatal("the servers do not end")
	}

	if !bytes.Contains(exported.buf.Bytes(), []byte("socketio.event /chat message")) {
		t.Error("the collector has no span of the event")
	}
	reasons := map[string]string{}
	var ofEvent []string // the messages of the records of the first event, in the span of which they are
	event := ""
	for line := range strings.Lines(logs.buf.String()) {
		var r map[string]any
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatal(err)
		}
		msg, _ := r["msg"].(string)
		sid, _ := r["sid"].(string)
		span, _ := r["span_id"].(string)
		if sid != "" && owner[sid] != r["server"] {
			t.Errorf("a record of the other server: %s", line)
		}
		if msg == "engineio: session close" {
			reasons[sid], _ = r["reason"].(string)
		}
		if msg == "socketio: event start" && event == "" {
			event = span
			trace, _ := r["trace_id"].(string)
			for _, id := range []string{trace, span} {
				if raw, err := hex.DecodeString(id); err != nil || len(raw) == 0 || !bytes.Contains(exported.buf.Bytes(), raw) {
					t.Errorf("the collector has no span of %s", line)
				}
			}
		}
		if span != "" && span == event {
			ofEvent = append(ofEvent, msg)
		}
	}
	for _, msg := range []string{"chat: message", "socketio: ack", "socketio: event"} {
		if !slices.Contains(ofEvent, msg) {
			t.Errorf("no record %q with the span of the event: %q", msg, ofEvent)
		}
	}
	if a, b := reasons[first.conn.ID()], reasons[second.conn.ID()]; a != "transport close" || b != "parse error" {
		t.Errorf("the sessions ended with %q and %q", a, b)
	}
}
