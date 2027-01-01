package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// deadline is only how long a failed test waits.
const deadline = 30 * time.Second

const ui = "http://ui.example"

// request returns the status, the CORS header and the body of an answer to the UI.
func request(t *testing.T, url, origin string) (int, string, string) {
	t.Helper()
	r, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Origin", origin)
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header.Get("Access-Control-Allow-Origin"), string(body)
}

func send(t *testing.T, conn engineio.Conn, packet string) {
	t.Helper()
	w, err := conn.NextWriter(frame.String)
	if err == nil {
		_, err = io.WriteString(w, packet)
	}
	if err == nil {
		err = w.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
}

// until returns the first message of the server that has the text.
func until(t *testing.T, conn engineio.Conn, text string) string {
	t.Helper()
	for {
		_, r, err := conn.NextReader()
		if err != nil {
			t.Fatalf("no %s: %v", text, err)
		}
		got, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(got), text) {
			return string(got)
		}
	}
}

// TestServe has a client of the page and one of the UI, whose command is ignored or applied.
func TestServe(t *testing.T) {
	for _, commands := range []bool{false, true} {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		url := "http://" + l.Addr().String()
		ctx, stop := context.WithCancel(context.Background())
		served := make(chan error, 1)
		go func() {
			served <- serve(ctx, io.Discard, l, config{origins: []string{ui}, commands: commands, password: "changeit"})
		}()

		if _, _, body := request(t, url+"/", url); !strings.Contains(body, "<title>") {
			t.Error("no page")
		}
		const handshake = "/socket.io/?EIO=4&transport=polling"
		if status, allowed, _ := request(t, url+handshake, ui); status != http.StatusOK || allowed != ui {
			t.Errorf("the UI gets %d and the origin %q", status, allowed)
		}
		if status, allowed, _ := request(t, url+handshake, url); status != http.StatusOK || allowed != url {
			t.Errorf("the page gets %d and the origin %q", status, allowed)
		}
		if _, allowed, _ := request(t, url+handshake, "http://other.example"); allowed != "" {
			t.Errorf("another site gets the origin %q", allowed)
		}

		d := client.Dialer{Transports: []transport.Transport{&websocket.Transport{}}}
		conn, err := d.Dial(url+"/socket.io/", nil)
		if err != nil {
			t.Fatal(err)
		}
		send(t, conn, `0{"name":"alice"}`)
		until(t, conn, `0{"sid":`)
		send(t, conn, `0/admin,{"username":"admin","password":"wrong"}`)
		until(t, conn, `4/admin,{"message":"invalid credentials"}`)
		send(t, conn, `0/admin,{"username":"admin","password":"changeit"}`)
		until(t, conn, `"all_sockets"`)
		send(t, conn, `2["join","blue"]`)
		until(t, conn, `["room_joined","/","blue"`)
		send(t, conn, `2["message",{"room":"blue","text":"hello"}]`)
		until(t, conn, `2["message",{"from":"alice","room":"blue","text":"hello"}]`)

		// The command for the room comes before the event of the page.
		send(t, conn, `2/admin,["leave","/","blue"]`)
		want := `["room_left","/","blue"`
		if !commands {
			want = `["room_joined","/","red"`
			send(t, conn, `2["join","red"]`)
		}
		if got := until(t, conn, `["room_`); !strings.Contains(got, want) {
			t.Errorf("commands %t: got %s", commands, got)
		}

		stop()
		select {
		case err := <-served:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(deadline):
			t.Fatal("the server does not end")
		}
		// http.Server leaves a websocket connection open: its end is that of the Socket.IO server.
		closed := make(chan struct{})
		go func() {
			defer close(closed)
			for {
				_, r, err := conn.NextReader()
				if err != nil {
					return
				}
				_ = r.Close()
			}
		}()
		select {
		case <-closed:
		case <-time.After(deadline):
			t.Error("the session of the client goes on")
		}
		_ = conn.Close()
	}
}

// buffer is the log of a server.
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
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	url := "http://" + l.Addr().String()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	var logs buffer
	served := make(chan error, 1)
	go func() { served <- serve(ctx, &logs, l, config{password: "changeit"}) }()

	gone(t, url, `0{"name":"gone"}`)
	d := client.Dialer{Transports: []transport.Transport{&websocket.Transport{}}}
	conn, err := d.Dial(url+"/socket.io/", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	send(t, conn, `0{"name":"alice"}`)
	until(t, conn, `0{"sid":`)
	// The acknowledgement comes after the message is queued for every client.
	send(t, conn, `21["message",{"text":"last"}]`)
	until(t, conn, `31[`)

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

// TestNewServerAgain: a failed call leaves nothing that a second one meets.
func TestNewServerAgain(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := newServer(ended, log, config{password: "changeit"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("with an ended context: %v", err)
	}
	srv, instrumentation, err := newServer(context.Background(), log, config{password: "changeit"})
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(srv.Close(), instrumentation.Close()); err != nil {
		t.Error(err)
	}
}
