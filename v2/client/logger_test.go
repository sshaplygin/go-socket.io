package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/logger"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// output is what a JSON handler at TRACE writes: every record of every layer with all its
// attributes.
type output struct {
	mu   sync.Mutex
	text bytes.Buffer
}

func (o *output) Write(b []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.text.Write(b)
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.text.String()
}

func (o *output) logger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(o, &slog.HandlerOptions{
		Level: logger.LevelTrace,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				return slog.Attr{} // a fraction of a second can look like a marked value
			}
			return a
		},
	}))
}

// layer returns the records of the client layer, without their sid.
func (o *output) layer(t *testing.T) (lines []string) {
	t.Helper()
	for line := range strings.Lines(o.String()) {
		var r struct{ Level, Msg, SID, NSP, Event, Type, Err string }
		require.NoError(t, json.Unmarshal([]byte(line), &r))
		if strings.HasPrefix(r.Msg, "socketio: ") {
			require.NotEmpty(t, r.SID, line)
			lines = append(lines, strings.TrimRight(strings.Join([]string{r.Level, r.Msg, r.NSP, r.Event + r.Type, r.Err}, "|"), "|"))
		}
	}
	return lines
}

// harmless requires that no record has one of the values that the tests mark.
func (o *output) harmless(t *testing.T) {
	t.Helper()
	require.NotContains(t, strings.ToLower(o.String()), "secret")
	require.NotContains(t, o.String(), "77777")
}

// TestClientRecords: the level of each record of the client layer with and without OnError, and
// no record of any layer has a credential or a value of a payload.
func TestClientRecords(t *testing.T) {
	for _, registered := range []bool{true, false} {
		t.Run(fmt.Sprintf("OnError=%t", registered), func(t *testing.T) {
			overTransports(t, func(t *testing.T, tr transport.Transport) { testClientRecords(t, tr, registered) })
		})
	}

	// Errors of a dial have the address.
	t.Run("dial", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			noLeak(t)
			closed := httptest.NewServer(http.NotFoundHandler())
			closed.Close()
			refusing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("X-Reply", "secret-reply")
				http.Error(w, "secret-body", http.StatusForbidden)
			}))
			defer refusing.Close()
			redirecting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, closed.URL+"/?secret-redirect", http.StatusFound)
			}))
			defer redirecting.Close()
			for _, address := range []string{closed.URL, refusing.URL, redirecting.URL} {
				out := &output{}
				cl, err := New(strings.Replace(address, "://", "://secret-user:secret-password@", 1)+"/chat?a=secret-address",
					WithTransports(tr), WithLogger(out.logger()), WithQuery(url.Values{"secret-key": {"secret-query"}}),
					WithHeader(http.Header{"Authorization": {"secret-header"}}), WithAuth(json.RawMessage(`{"token":"secret-auth"}`)))
				require.NoError(t, err)
				require.Error(t, cl.Connect(bg))
				require.Contains(t, out.String(), "engineio: transport dial failed")
				require.Empty(t, out.layer(t), "the caller has the error")
				out.harmless(t)
			}
		})
	})
}

// testClientRecords goes through the failures of docs/ROADMAP.md, 2.3 v1 continuity, Callbacks, in
// the same order with and without OnError.
func testClientRecords(t *testing.T, tr transport.Transport, registered bool) {
	const (
		handler   = "|socketio: handler error|/|"
		unhandled = "|socketio: unhandled error|/|"
		invalid   = "parser: invalid Socket.IO packet: "
	)
	out := &output{}
	f := start(t, tr, engineio.Options{}, at(time.Millisecond), WithLogger(out.logger()), WithMaxMessageSize(1000),
		WithQuery(url.Values{"key": {"secret-query"}}), WithHeader(http.Header{"Authorization": {"secret-header"}, "Cookie": {"secret=1"}}),
		WithAuth(json.RawMessage(`{"token":"secret-auth"}`)))
	level := "WARN" // of what OnError gets when there is one
	if registered {
		level = "DEBUG"
		f.cl.OnError(func(context.Context, *Client, error) {})
	}
	var want []string
	expect := func(record string) {
		t.Helper()
		want = append(want, record)
		require.Eventually(t, func() bool { return len(out.layer(t)) >= len(want) }, waitFor, time.Millisecond, "no %s", record)
		require.Equal(t, want, out.layer(t))
	}
	session := func() *peer { // of a reconnection
		t.Helper()
		p := receive(t, f.peers)
		require.Equal(t, `0{"token":"secret-auth"}`, p.next())
		return p
	}
	dialed := func() (*peer, chan error) {
		t.Helper()
		result := make(chan error, 1)
		go func() { result <- f.cl.Connect(bg) }()
		return session(), result
	}
	accept := func(p *peer) {
		t.Helper()
		p.send(`0{"sid":"id"}`)
		f.isConnected("id")
	}

	private := errors.New("private")
	require.NoError(t, socketio.NewEvent[string]("fail").HandleClient(f.cl, func(context.Context, socketio.Endpoint, string) error { return private }))
	require.NoError(t, socketio.NewEvent[int]("number").HandleClient(f.cl, func(context.Context, socketio.Endpoint, int) error { return nil }))
	require.NoError(t, socketio.NewAckEvent[string, string]("large").HandleClient(f.cl, func(context.Context, socketio.Endpoint, string) (string, error) {
		return strings.Repeat("secret-result", 100), nil
	}))
	blocked := make(chan struct{}, 1)
	require.NoError(t, socketio.NewEvent[string]("block").HandleClient(f.cl, func(ctx context.Context, _ socketio.Endpoint, _ string) error {
		blocked <- struct{}{}
		<-ctx.Done()
		return nil
	}))
	question := socketio.NewAckEvent[string, int]("question")
	require.NoError(t, socketio.NewEvent[string]("ask").HandleClient(f.cl, func(ctx context.Context, e socketio.Endpoint, v string) error {
		_, err := question.EmitWithAck(ctx, e, v)
		return err
	}))

	p, result := dialed()
	accept(p)
	require.NoError(t, receive(t, result))
	p.send(`2["fail","secret-payload"]`)
	expect(level + handler + "fail|private")
	p.send(`20["fail","secret-payload"]`)
	require.Contains(t, p.next(), `30[{"code":"internal_error"`)
	expect(level + handler + "fail|private")
	p.send(`2["number","secret-payload"]`)
	expect(level + unhandled + `|socketio: the payload of the event "number": ` + invalid + "no int at byte 16")
	p.send(`2["number",77777.5]`)
	expect(level + unhandled + `|socketio: the payload of the event "number": ` + invalid + "no int at byte 7")
	p.send(`51-["who",{"_placeholder":true,"num":0},"secret-payload"]`, "secret-file")
	expect(level + unhandled + `|socketio: no handler for the event "who"`)
	p.send(`21["large","secret-payload"]`)
	require.Contains(t, p.next(), `31[{"code":"internal_error"`)
	expect(level + unhandled + `|socketio: the result of the event "large": socketio: message too large: parser: message exceeds byte limit`)
	p.send(`2["ask","secret-payload"]`)
	require.Equal(t, `20["question","secret-payload"]`, p.next())
	p.send(`30[null,"secret-answer"]`)
	expect(level + handler + `ask|socketio: invalid acknowledgement: ` + invalid + "no int at byte 15")
	p.send(`399["secret-answer"]`)
	expect("DEBUG|socketio: packet dropped|/|ACK")

	// The end of a session has its record at WARN: OnError does not get it.
	p.ends(`2["fail",secret-payload]`)
	expect("WARN|socketio: unhandled error|||" + parser.ErrInvalid.Error())

	// Nobody waits for the answer to a reconnection.
	session().ends(`4{"message":"no entry","data":"secret-data"}`)
	expect(level + unhandled + "|no entry")
	p, result = dialed()
	p.ends(`4{"message":"no entry","data":"secret-data"}`)
	require.EqualError(t, receive(t, result), "no entry")
	expect("DEBUG" + unhandled + "|no entry")

	f.cl.OnConnect(func(context.Context, *Client) error { return private })
	p, result = dialed()
	p.send(`0{"sid":"id"}`)
	require.NoError(t, receive(t, result))
	expect(level + unhandled + "|private")
	f.cl.OnConnect(nil)

	p, result = dialed()
	accept(p)
	require.NoError(t, receive(t, result))
	p.send(`2["block","secret-payload"]`)
	receive(t, blocked)
	for range maxHandlerEvents {
		p.send(`2["block","secret-payload"]`)
	}
	p.ends(`2["block","secret-payload"]`)
	expect("WARN" + unhandled + "|" + errHandlerQueueFull.Error())
	p = session()
	p.ends("1")
	expect("WARN" + unhandled + "|" + errDisconnected.Error())
	f.ended()
	out.harmless(t)
}
