package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"runtime"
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
const deadline = 30 * time.Second

// records gets the log, one record for each Write.
type records chan string

func (r records) Write(p []byte) (int, error) {
	r <- string(p)
	return len(p), nil
}

// until returns the next record of the connection sid that has the text msg.
func (r records) until(t *testing.T, msg, sid string) string {
	t.Helper()
	timeout := time.After(deadline)
	for {
		select {
		case record := <-r:
			if strings.Contains(record, msg) && strings.Contains(record, "sid="+sid) {
				return record
			}
		case <-timeout:
			t.Fatalf("no record %q of %s", msg, sid)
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

// violate opens a session on polling, sends a PING, which only a server sends, and returns its ID.
func violate(t *testing.T, url string) string {
	t.Helper()
	url += "?EIO=4&transport=polling"
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	open, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	var params struct{ SID string }
	if err == nil {
		err = json.Unmarshal(open[1:], &params) // behind the packet type
	}
	if err != nil {
		t.Fatal(err)
	}
	resp, err = http.Post(url+"&sid="+params.SID, "text/plain", strings.NewReader("2"))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	return params.SID
}

// checkGoroutines waits until this goroutine is the only one that runs code of the module.
func checkGoroutines(t *testing.T) {
	t.Helper()
	buffer := make([]byte, 1<<20)
	for end := time.Now().Add(deadline); ; time.Sleep(time.Millisecond) {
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
			defer http.DefaultClient.CloseIdleConnections()
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			url := "http://" + l.Addr().String() + "/engine.io/"
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			logs := make(records, 64)
			served := make(chan error, 1)
			go func() { served <- serve(ctx, logs, l) }()

			dialer := client.Dialer{Transports: []transport.Transport{tr}}
			dial := func() engineio.Conn {
				conn, err := dialer.Dial(url, nil)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = conn.Close() })
				return conn
			}
			stays, leaves := dial(), dial()
			checkEcho(t, leaves, frame.String, "text")
			if err := leaves.Close(); err != nil {
				t.Error(err)
			}
			if r := logs.until(t, "disconnected", leaves.ID()); !strings.Contains(r, "level=INFO") || !strings.Contains(r, `reason="transport close"`) {
				t.Errorf("a client that leaves gives %s", r)
			}
			if r := logs.until(t, "connection failed", violate(t, url)); !strings.Contains(r, "level=WARN") || !strings.Contains(r, "invalid heartbeat direction") {
				t.Errorf("a client that breaks the protocol gives %s", r)
			}
			checkEcho(t, stays, frame.String, "héllo")
			checkEcho(t, stays, frame.Binary, "\x00\xff\x1e")

			stop()
			if _, _, err := stays.NextReader(); err == nil {
				t.Error("a message after the end of the server")
			}
			if r := logs.until(t, "disconnected", stays.ID()); !strings.Contains(r, `reason="server shutting down"`) {
				t.Errorf("the end of the server gives %s", r)
			}
			select {
			case err := <-served:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(deadline):
				t.Fatal("serve does not return")
			}
		})
		checkGoroutines(t)
	}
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
