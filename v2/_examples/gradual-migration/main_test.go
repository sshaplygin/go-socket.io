package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"

	"github.com/sshaplygin/go-socket.io/v2/_examples/gradual-migration/chat"
)

// TestByProtocol: the v2 server gets the requests with EIO=4 and the v1 server all others, as it does not
// check EIO.
func TestByProtocol(t *testing.T) {
	status := func(code int) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) })
	}
	const v1, v2 = 201, 202
	h := byProtocol(status(v1), status(v2))
	for query, want := range map[string]int{
		"?EIO=4&transport=polling": v2, "?transport=websocket&EIO=4&sid=a": v2,
		"?EIO=3&transport=polling": v1, "?transport=polling": v1, "": v1, "?EIO=": v1, "?EIO=2": v1, "?EIO=5": v1, "?EIO=40": v1,
	} {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(method, "/socket.io/"+query, nil))
			if w.Code != want {
				t.Errorf("%s %q: server %d, want %d", method, query, w.Code, want)
			}
		}
	}
}

// TestGradualMigration connects socket.io-client 2.5.0 and 4 to one server, each over polling, over
// websocket and with the upgrade. testdata/clients.mjs has the checks: the acknowledgement comes from the
// server of the client's version, each message arrives once, the counts are those of both servers, and the
// shutdown disconnects every client, after a client over polling has fetched what is queued for it.
func TestGradualMigration(t *testing.T) {
	if _, err := os.Stat("../node_modules"); err != nil {
		t.Fatalf("run make examples-deps in v2/: %v", err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	served := make(chan error, 1)
	go func() { served <- serve(ctx, l) }()

	// The deadline is only how long a failed test waits.
	deadline, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	clients := exec.CommandContext(deadline, "node", "testdata/clients.mjs", "http://"+l.Addr().String())
	clients.Stderr = t.Output()
	out, err := clients.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := clients.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(out)
	for lines.Scan() {
		t.Log(lines.Text())
		if lines.Text() == "waiting for the shutdown" {
			stop()
		}
	}
	if err := clients.Wait(); err != nil {
		t.Errorf("clients: %v", err)
	}
	stop()
	if err := <-served; err != nil {
		t.Errorf("serve: %v", err)
	}
}

// buffer is the log of the program.
type buffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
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
	var logs buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	url := "http://" + l.Addr().String()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	served := make(chan error, 1)
	go func() { served <- serve(ctx, l) }()

	// The deadline is only how long a failed test waits.
	deadline, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	gone(t, url, "0")
	sender, err := client.New(url, client.WithReconnection(false))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sender.Close() }()
	if err := sender.Connect(deadline); err != nil {
		t.Fatal(err)
	}
	// The acknowledgement comes after the message is queued for every client.
	message := socketio.NewAckEvent[string, chat.Receipt]("message").PlainAck()
	if receipt, err := message.EmitWithAck(deadline, sender, "last"); err != nil || receipt.Server != "v2" {
		t.Fatalf("acknowledgement %+v, %v", receipt, err)
	}

	stop()
	select {
	case err := <-served:
		if err != nil {
			t.Errorf("serve: %v", err)
		}
	case <-deadline.Done():
		t.Fatal("the server does not end")
	}
	logs.mu.Lock()
	defer logs.mu.Unlock()
	if !strings.Contains(logs.buf.String(), "shutdown: messages were discarded") {
		t.Errorf("Shutdown did not end with its deadline:\n%s", logs.buf.String())
	}
}
