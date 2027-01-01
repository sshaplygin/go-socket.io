package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"
)

// deadline is only how long a failed test waits.
const deadline = time.Minute

// queue has the lines of the program, or the events of the server.
type queue chan string

func (q queue) Write(line []byte) (int, error) {
	q <- strings.TrimSuffix(string(line), "\n")
	return len(line), nil
}

// until returns the entries up to the first one that has the text, a line for each.
func (q queue) until(t *testing.T, text string) string {
	t.Helper()
	late := time.After(deadline)
	var seen []string
	for {
		select {
		case entry := <-q:
			seen = append(seen, entry)
			if strings.Contains(entry, text) {
				return strings.Join(seen, "\n")
			}
		case <-late:
			t.Fatalf("no %q, but %q", text, seen)
		}
	}
}

// chat is a server with the events of the chat that the program needs. It sends "user joined" after
// "login", also to the user itself, so the program prints it when its handler of "login" has returned.
func chat(t *testing.T, got queue) *socketio.Server {
	t.Helper()
	srv, err := socketio.NewServer(socketio.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	nsp, err := srv.Namespace(t.Context(), "/")
	if err != nil {
		t.Fatal(err)
	}
	joined := socketio.NewEvent[map[string]string]("user joined")
	err = errors.Join(
		addUser.Handle(nsp, func(ctx context.Context, s *socketio.Socket, name string) error {
			got <- "add user " + name
			return errors.Join(loggedIn.Emit(ctx, s, login{NumUsers: 1}),
				joined.Emit(ctx, s, map[string]string{"username": name}))
		}),
		sendMessage.Handle(nsp, func(_ context.Context, _ *socketio.Socket, text string) (struct{}, error) {
			got <- "new message " + text
			return struct{}{}, nil
		}),
		nsp.OnDisconnect(func(context.Context, *socketio.Socket, string) { got <- "left" }),
	)
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

// TestRun: the program joins, sends its message once, joins again when the server is replaced, and ends
// without an error when its context does.
func TestRun(t *testing.T) {
	got, out := make(queue, 1024), make(queue, 1024)
	first, second := chat(t, got), chat(t, got)
	var current atomic.Pointer[socketio.Server]
	current.Store(first)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current.Load().ServeHTTP(w, r)
	}))
	defer ts.Close()

	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	ended := make(chan error, 1)
	go func() {
		ended <- run(ctx, out, ts.URL, "gopher", "hello", client.WithReconnectionDelay(time.Millisecond))
	}()
	for _, want := range []string{"add user gopher", "new message hello"} {
		if event := got.until(t, ""); event != want {
			t.Errorf("the server got %q, want %q", event, want)
		}
	}
	out.until(t, `user joined: {"username":"gopher"}`)

	current.Store(second)
	if err := first.Close(); err != nil {
		t.Error(err)
	}
	lines := out.until(t, "user joined")
	for _, want := range []string{"disconnected: transport close\n", "reconnecting, attempt 1\n", "login: 1 in the chat\n"} {
		if !strings.Contains(lines, want) {
			t.Errorf("no %q in %q", want, lines)
		}
	}
	stop()
	select {
	case err := <-ended:
		if err != nil {
			t.Errorf("run: %v", err)
		}
	case <-time.After(deadline):
		t.Fatal("the program does not end")
	}

	want := map[string]int{"left": 2, "add user gopher": 1}
	for range 3 {
		want[got.until(t, "")]--
	}
	for event, missing := range want {
		if missing != 0 {
			t.Errorf("%q: %d missing", event, missing)
		}
	}
}

// TestEndsWhileReconnecting: the end of its context ends the program without an error also while the
// client waits for its next attempt.
func TestEndsWhileReconnecting(t *testing.T) {
	srv, out := chat(t, make(queue, 1024)), make(queue, 1024)
	ts := httptest.NewServer(srv)
	defer ts.Close()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	ended := make(chan error, 1)
	go func() {
		ended <- run(ctx, out, ts.URL, "gopher", "", client.WithReconnectionDelay(time.Hour), client.WithReconnectionDelayMax(time.Hour))
	}()
	out.until(t, "user joined")
	if err := srv.Close(); err != nil {
		t.Error(err)
	}
	out.until(t, "disconnected: transport close")
	stop()
	select {
	case err := <-ended:
		if err != nil {
			t.Errorf("run: %v", err)
		}
	case <-time.After(deadline):
		t.Fatal("the program does not end")
	}
}

// TestRejected: the program prints the rejection of the server and returns it.
func TestRejected(t *testing.T) {
	ts := httptest.NewServer(chat(t, make(queue, 1024)))
	defer ts.Close()
	out := make(queue, 1024)
	err := run(t.Context(), out, ts.URL+"/missing", "gopher", "hello")
	var rejected *socketio.ConnectError
	if !errors.As(err, &rejected) || rejected.Message != "Invalid namespace" {
		t.Errorf("got %v", err)
	}
	out.until(t, "rejected: Invalid namespace")
}

// TestServerDisconnects: a DISCONNECT of the server ends the program, because the client does not
// reconnect after it.
func TestServerDisconnects(t *testing.T) {
	srv := chat(t, make(queue, 1024))
	nsp, err := srv.Namespace(t.Context(), "/kick")
	if err != nil {
		t.Fatal(err)
	}
	err = addUser.Handle(nsp, func(_ context.Context, s *socketio.Socket, _ string) error { return s.Disconnect() })
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	out := make(queue, 1024)
	if err := run(t.Context(), out, ts.URL+"/kick", "gopher", "hello"); err == nil {
		t.Error("no error")
	}
	out.until(t, "disconnected: server namespace disconnect")
}

// TestNameTooLarge: a name that cannot be sent ends the program.
func TestNameTooLarge(t *testing.T) {
	ts := httptest.NewServer(chat(t, make(queue, 1024)))
	defer ts.Close()
	err := run(t.Context(), make(queue, 1024), ts.URL, strings.Repeat("x", 2<<20), "hello")
	if !errors.Is(err, socketio.ErrMessageTooLarge) {
		t.Errorf("got %v", err)
	}
}
