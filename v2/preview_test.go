package socketio

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// shownPackets keeps the previews of the MESSAGE packets, with "-" for an empty one.
type shownPackets struct {
	mu      sync.Mutex
	in, out []string
}

func (s *shownPackets) add(to *[]string, p engineio.PacketInfo) {
	if p.Type != packet.MESSAGE {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	shown := string(p.Preview)
	if shown == "" {
		shown = "-"
	}
	if p.Bytes == 0 {
		shown = "no bytes"
	}
	*to = append(*to, shown)
}

func (s *shownPackets) hooks() *engineio.Hooks {
	return &engineio.Hooks{
		PacketRead:  func(_ context.Context, _ engineio.SessionInfo, p engineio.PacketInfo) { s.add(&s.in, p) },
		PacketWrite: func(_ context.Context, _ engineio.SessionInfo, p engineio.PacketInfo) { s.add(&s.out, p) },
	}
}

// wait waits for n previews in each direction: the hook of a packet can come after the packet.
func (s *shownPackets) wait(t *testing.T, in, out int) {
	t.Helper()
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.in) >= in && len(s.out) >= out
	}, waitFor, time.Millisecond)
}

// TestPreviewExclude: with previews on, no packet of an excluded namespace has a preview, in both
// directions and with its attachments, while those of another namespace of the same session have
// one. The credentials of a CONNECT are never shown.
func TestPreviewExclude(t *testing.T) {
	const header = `["echo",{"_placeholder":true,"num":0}]`
	// run sends the same packets to "/" and "/secret" and returns their previews.
	run := func(t *testing.T, tr transport.Transport, opts Options) *shownPackets {
		shown := &shownPackets{}
		opts.PreviewExclude = []string{"secret"}
		opts.Engine.Hooks = shown.hooks()
		f := start(t, opts)
		echo := NewEvent[Binary]("echo")
		for _, name := range []string{"/", "/secret"} {
			n := f.namespace(name)
			require.NoError(t, echo.Handle(n, func(ctx context.Context, s *Socket, b Binary) error { return echo.Emit(ctx, s, b) }))
		}
		p := f.dial(tr)
		for _, c := range []struct{ send, want, bin string }{
			{send: `0{"token":"T"}`, want: `0{"sid":`},
			{send: `0/secret,{"token":"T"}`, want: `0/secret,{"sid":`},
			{send: `51-/secret,` + header, want: `51-/secret,` + header + `+hidden`, bin: "hidden"},
			{send: `51-` + header, want: `51-` + header + `+visible`, bin: "visible"},
			{send: `51-/secret,` + header, want: `51-/secret,` + header + `+hidden`, bin: "hidden"},
		} {
			if c.bin == "" {
				p.send(c.send)
			} else {
				p.send(c.send, c.bin)
			}
			require.Contains(t, p.next(), c.want)
		}
		shown.wait(t, 8, 8)
		return shown
	}
	for name, tr := range map[string]transport.Transport{"websocket": &websocket.Transport{}, "polling": &polling.Transport{}} {
		t.Run(name, func(t *testing.T) {
			got := run(t, tr, Options{Engine: engineio.Options{PayloadPreviewBytes: 64}})
			require.Equal(t, []string{"-", "-", "-", "-", "51-" + header, "visible", "-", "-"}, got.in)
			require.True(t, strings.HasPrefix(got.out[0], `0{"sid":"`), got.out[0])
			require.Equal(t, []string{"-", "-", "-", "51-" + header, "visible", "-", "-"}, got.out[1:])
		})
	}
	t.Run("redactor of the application", func(t *testing.T) {
		var mu sync.Mutex
		seen := 0
		got := run(t, nil, Options{Engine: engineio.Options{PayloadPreviewBytes: 64, PayloadRedactor: func(p engineio.PacketPayload) []byte {
			mu.Lock()
			defer mu.Unlock()
			if p.Type == packet.MESSAGE {
				seen++
			}
			return p.Payload[:min(3, len(p.Payload))]
		}}})
		require.Equal(t, []string{"-", "-", "-", "-", "51-", "vis", "-", "-"}, got.in)
		require.Equal(t, []string{`0{"`, "-", "-", "-", "51-", "vis", "-", "-"}, got.out)
		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, 16, seen, "it gets every packet")
	})
	t.Run("off", func(t *testing.T) {
		got := run(t, nil, Options{Engine: engineio.Options{PayloadRedactor: func(p engineio.PacketPayload) []byte { return p.Payload }}})
		hidden := strings.Split(strings.Repeat("-", 8), "")
		require.Equal(t, hidden, got.in)
		require.Equal(t, hidden, got.out)
	})
}

// TestPreviewRedactor: which envelopes the redactor shows, and the state that it keeps for the
// attachments.
func TestPreviewRedactor(t *testing.T) {
	const in, out = engineio.DirectionIn, engineio.DirectionOut
	p := newPreviews([]string{"/x"}, nil)
	message := func(sid string, dir engineio.Direction, ft frame.Type, payload string) string {
		return string(p.redact(engineio.PacketPayload{SID: sid, Direction: dir, Type: packet.MESSAGE, Frame: ft, Payload: []byte(payload)}))
	}
	open := func(sid string) { p.hooks().SessionOpen(bg, engineio.SessionInfo{SID: sid}) }
	sessions := func() (n int) {
		p.sessions.Range(func(any, any) bool { n++; return true })
		return n
	}

	open("a")
	for _, shown := range []string{
		`0`, `0/y,`, `1`, `1/y,`, `2["e"]`, `2/y,["e"]`, `2/y,7["e","/x,"]`, `3/y,7[]`, `52-/y,7["e"]`, `61-7[]`, `4/y,{"message":"m"}`,
		`2["/x,"]`, `2/xy,["e"]`,
	} {
		for _, dir := range []engineio.Direction{in, out} {
			require.Equal(t, shown, message("a", dir, frame.String, shown))
			require.Equal(t, "bin", message("a", dir, frame.Binary, "bin"), "behind %s", shown)
		}
	}
	require.Equal(t, `0/y,{"sid":"s"}`, message("a", out, frame.String, `0/y,{"sid":"s"}`), "the ack of the server")
	for _, hidden := range []string{
		`0/x,`, `1/x,`, `2/x,["e"]`, `3/x,7[]`, `51-/x,["e"]`, `4/x,{"message":"m"}`, // excluded
		``, `7`, `x`, `2/x["e"]`, `0/y`, `5/y,["e"]`, `5-/y,["e"]`, `51/y,["e"]`, `51`, // no namespace can be told
		` 0{"token":"T"}`, `-0/y,{"token":"T"}`, `/0/y,["e"]`, // no type of a packet
		`4/y{"token":"T"},{"message":"m"}`, // the answer to 0/y{"token":"T"}
	} {
		for _, dir := range []engineio.Direction{in, out} {
			require.Equal(t, "2", message("a", dir, frame.String, "2"))
			require.Empty(t, message("a", dir, frame.String, hidden), hidden)
			require.Empty(t, message("a", dir, frame.Binary, "bin"), "behind %q", hidden)
		}
	}
	for _, credentials := range []string{`0{"token":"T"}`, `0/y,{"token":"T"}`, `0/y,{"token":`, `0 {}`} {
		require.Empty(t, message("a", in, frame.String, credentials))
		require.Empty(t, message("a", in, frame.Binary, "bin"))
	}

	// Sessions and directions do not mix.
	open("b")
	require.Empty(t, message("a", in, frame.String, `51-/x,["e"]`))
	require.NotEmpty(t, message("a", out, frame.String, `51-["e"]`))
	require.Empty(t, message("b", in, frame.Binary, "bin"), "before the first envelope")
	require.NotEmpty(t, message("b", in, frame.String, `51-["e"]`))
	require.Empty(t, message("a", in, frame.Binary, "bin"))
	require.Equal(t, "bin", message("a", out, frame.Binary, "bin"))
	require.Equal(t, "bin", message("b", in, frame.Binary, "bin"))

	// A control packet has no namespace and changes nothing.
	require.Equal(t, "probe", string(p.redact(engineio.PacketPayload{SID: "b", Type: packet.PING, Payload: []byte("probe")})))
	require.Equal(t, "bin", message("b", in, frame.Binary, "bin"))

	// The end of a session frees its state, and a packet that comes later keeps nothing.
	require.Equal(t, 2, sessions())
	p.hooks().SessionClose(bg, engineio.SessionInfo{SID: "b"}, engineio.CloseTransportClose, nil, 0)
	require.Equal(t, 1, sessions())
	require.Equal(t, `51-["e"]`, message("b", in, frame.String, `51-["e"]`))
	require.Empty(t, message("b", in, frame.Binary, "bin"))
	require.Equal(t, 1, sessions())
}

func TestNormalizePreviewExclude(t *testing.T) {
	names := []string{"", "/", "admin", "/chat", "/a/b"}
	o, err := Options{PreviewExclude: names}.Normalize()
	require.NoError(t, err)
	require.Equal(t, []string{"/", "/", "/admin", "/chat", "/a/b"}, o.PreviewExclude)
	require.Equal(t, "admin", names[2], "the slice of the caller")
	again, err := o.Normalize()
	require.NoError(t, err)
	require.Equal(t, o.PreviewExclude, again.PreviewExclude)
	for _, name := range []string{"a,b", "/a,", "a\nb", "a\x00", "\xff"} {
		_, err := Options{PreviewExclude: []string{"/", name}}.Normalize()
		require.ErrorContains(t, err, "PreviewExclude", "%q", name)
		_, err = NewServer(Options{PreviewExclude: []string{name}})
		require.Error(t, err)
	}
}
