//go:build conformance

package conformance

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

// TestNodeHandshake sends the same polling handshake and CONNECT to the Go server and to
// socket.io, on the engine.io version of package.json, and compares the handshakes of
// LocalSockets.Snapshot and fetchSockets().
func TestNodeHandshake(t *testing.T) {
	checkModules(t)
	c := nodeCase{
		setup: func(s *goServer) {
			n, err := s.Namespace(context.Background(), "/")
			if err != nil {
				s.t.Fatal(err)
			}
			if err := n.OnConnect(func(_ context.Context, socket *socketio.Socket) error {
				remote, ok := n.LocalSockets().Snapshot(socket.ID())
				if !ok {
					return errors.New("no snapshot")
				}
				s.record("/", socket, string(remote.Handshake))
				return nil
			}); err != nil {
				s.t.Fatal(err)
			}
		},
		// fetchSockets() returns the handshake itself, which JSON gives the form that it has
		// between two servers.
		reference: `
			io.on("connection", async (socket) => {
				const [{ handshake }] = await io.fetchSockets();
				console.log(JSON.stringify({ nsp: "/", socket: socket.id, event: JSON.stringify(handshake) }));
			});`,
	}
	const target = "/socket.io/?EIO=4&transport=polling&k=1&k=2&k=3&sp=a+b%26&u=%D0%B6&empty"
	got, want := remoteHandshake(t, startGo(t, c), target), remoteHandshake(t, startReference(t, c.reference, newJournal()), target)

	// Go leaves these out. The comparison means something only when the client has sent them.
	if string(want["auth"]) != `{"token":"secret"}` {
		t.Errorf("auth of Node: %s", want["auth"])
	}
	delete(want, "auth")
	if g, w := slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)); !slices.Equal(g, w) {
		t.Errorf("keys: got %q, want %q", g, w)
	}
	for _, key := range []string{"url", "query", "xdomain", "secure"} {
		equalJSON(t, key, got[key], want[key])
	}
	var last struct{ K string }
	if err := json.Unmarshal(got["query"], &last); err != nil || last.K != "3" {
		t.Errorf("query: %s, want the last value of k", got["query"])
	}

	var gotHeaders, wantHeaders map[string]json.RawMessage
	unmarshal(t, got["headers"], &gotHeaders)
	unmarshal(t, want["headers"], &wantHeaders)
	for _, name := range []string{"authorization", "cookie", "proxy-authorization"} {
		if _, ok := wantHeaders[name]; !ok {
			t.Errorf("Node has no header %s", name)
		}
		delete(wantHeaders, name)
	}
	if g, w := slices.Sorted(maps.Keys(gotHeaders)), slices.Sorted(maps.Keys(wantHeaders)); !slices.Equal(g, w) {
		t.Errorf("headers: got %q, want %q", g, w)
	}
	for name, value := range gotHeaders {
		equalJSON(t, "header "+name, value, wantHeaders[name])
	}

	var gotAddress, wantAddress string
	unmarshal(t, got["address"], &gotAddress)
	unmarshal(t, want["address"], &wantAddress)
	if gotAddress != strings.TrimPrefix(wantAddress, "::ffff:") {
		t.Errorf("address: got %q, want %q", gotAddress, wantAddress)
	}

	var issued int64
	var date string
	unmarshal(t, got["issued"], &issued)
	unmarshal(t, got["time"], &date)
	ctx, cancel := context.WithTimeout(context.Background(), caseLimit)
	defer cancel()
	out, err := exec.CommandContext(ctx, "node", "-p", "Date.parse(process.argv[1])", date).Output()
	if err != nil {
		t.Fatal(err)
	}
	if parsed := strings.TrimSpace(string(out)); parsed != strconv.FormatInt(issued/1000*1000, 10) {
		t.Errorf("Node reads the time %q as %s, issued is %d", date, parsed, issued)
	}
}

// remoteHandshake opens a session at srv, whose Host header is the same for each server, joins
// "/" and returns the handshake that the server records.
func remoteHandshake(t *testing.T, srv *server, target string) map[string]json.RawMessage {
	t.Helper()
	defer func() {
		if err := srv.end(); err != nil {
			t.Errorf("server: %v", err)
		}
	}()
	const host = "Host: app.test\r\nConnection: close\r\n"
	open := request(t, srv.url, "GET "+target+" HTTP/1.1\r\n"+host+
		"Authorization: Bearer a\r\nProxy-Authorization: Basic b\r\nCookie: a=1\r\nCookie: b=2\r\n"+
		"X-Api-Key: k\r\nx-many: 1\r\nX-Many: 2\r\nUser-Agent: one\r\nUser-Agent: two\r\nReferer: http://page.test/a\r\n"+
		"Origin: http://page.test\r\nSet-Cookie: s=1\r\nSet-Cookie: s=2\r\nAccept: */*\r\n\r\n")
	var session struct{ SID string }
	unmarshal(t, []byte(strings.TrimPrefix(open, "0")), &session)
	const connect = `40{"token":"secret"}`
	path := " /socket.io/?EIO=4&transport=polling&sid=" + session.SID + " HTTP/1.1\r\n" + host
	request(t, srv.url, fmt.Sprintf("POST%sContent-Type: text/plain;charset=UTF-8\r\nContent-Length: %d\r\n\r\n%s", path, len(connect), connect))
	// Shutdown of the Go server would wait for a client that has not read this.
	if answer := request(t, srv.url, "GET"+path+"\r\n"); !strings.HasPrefix(answer, "40{") {
		t.Fatalf("the answer to the CONNECT is %s", answer)
	}

	ctx, cancel := context.WithTimeoutCause(context.Background(), caseLimit, errLimit)
	defer cancel()
	if err := srv.events.wait(ctx, func(got map[string][]string) bool { return len(got["/"]) == 1 }); err != nil {
		t.Fatalf("no handshake: %v", err)
	}
	var handshake map[string]json.RawMessage
	unmarshal(t, []byte(srv.events.sockets()["/"][0]), &handshake)
	return handshake
}

// request writes text, so that the header is what the test says, and returns the body of the
// answer, which has to be a 200.
func request(t *testing.T, server, text string) string {
	t.Helper()
	u, err := url.Parse(server)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("tcp", u.Host, caseLimit)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(caseLimit)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, text); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("%s %s, %v", resp.Status, body, err)
	}
	return string(body)
}

func unmarshal(t *testing.T, data []byte, v any) {
	t.Helper()
	if err := json.Unmarshal(data, v); err != nil {
		t.Fatalf("%v: %s", err, data)
	}
}

func equalJSON(t *testing.T, what string, got, want json.RawMessage) {
	t.Helper()
	var g, w any
	unmarshal(t, got, &g)
	unmarshal(t, want, &w)
	if !reflect.DeepEqual(g, w) {
		t.Errorf("%s: got %s, want %s", what, got, want)
	}
}
