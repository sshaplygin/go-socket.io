package main

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	socketio "github.com/sshaplygin/go-socket.io/v2"

	"github.com/sshaplygin/go-socket.io/v2/_examples/chat/event"
)

// The chat of https://github.com/socketio/socket.io at commit 1eaa582d3b453e3e6f522300ed05b10da0a0799b:
// the IDs that Git has for the files of examples/chat/public and for LICENSE, which is that of the
// repository. "git ls-tree <commit> examples/chat/public/ LICENSE" shows them there.
var upstreamBlobs = map[string]string{
	"index.html": "9b2043d73fb608cbabdc31dabecc64c5e872de5e",
	"main.js":    "a32cd3d31545c19003e308d9c2abc1f324c15c43",
	"style.css":  "3052d88e4c0392fe27c16f9cdf0299b62bf6bf27",
	"LICENSE":    "f05f604fef5b26c225df2a4ad6d0dcc66dbf45b0",
}

// The one change of upstream: a Go server does not serve the JavaScript client.
const (
	upstreamScript = `<script src="/socket.io/socket.io.js"></script>`
	vendoredScript = `<script src="https://cdn.jsdelivr.net/npm/socket.io-client@4.8.4/dist/socket.io.min.js" integrity="sha384-fBrXvbDtHoeKWJ/hcA6M+YGueiDW+h45I7V6F2kD1S8bOkrF9rZYPLVkCR6BLR/1" crossorigin="anonymous"></script>`
)

// TestUpstreamFiles: the files that the server serves are those of the pinned commit, byte for byte but for
// the script tag.
func TestUpstreamFiles(t *testing.T) {
	url := start(bounded(t), t)
	paths := map[string]string{"index.html": "/upstream/", "main.js": "/main.js"}
	entries, err := pages.ReadDir("upstream")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(upstreamBlobs) {
		t.Errorf("%d files, want %d", len(entries), len(upstreamBlobs))
	}
	for name, blob := range upstreamBlobs {
		path := paths[name]
		if path == "" {
			path = "/upstream/" + name
		}
		data := get(t, url+path)
		if name == "index.html" {
			if n := strings.Count(data, vendoredScript); n != 1 {
				t.Errorf("%s: the script tag is there %d times", name, n)
			}
			data = strings.Replace(data, vendoredScript, upstreamScript, 1)
		}
		sum := sha1.Sum(fmt.Appendf(nil, "blob %d\x00%s", len(data), data))
		if got := hex.EncodeToString(sum[:]); got != blob {
			t.Errorf("%s is the blob %s, want %s", name, got, blob)
		}
	}
}

// named is an event of the default namespace as it came.
type named struct{ name, data string }

// TestUpstreamParity: the default namespace has the events and payloads of the chat of upstream, whose
// clients connect with io(). Everyone but the sender gets them, and /chat has no part in it.
func TestUpstreamParity(t *testing.T) {
	ctx := bounded(t)
	url := start(ctx, t)
	join := func() *peer {
		p := newPeer(ctx, t, url)
		for _, name := range []string{"login", "user joined", "user left", "new message", "typing", "stop typing"} {
			if err := socketio.NewEvent[json.RawMessage](name).HandleClient(p, func(_ context.Context, _ socketio.Endpoint, data json.RawMessage) error {
				p.events <- named{name, string(data)}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := p.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		return p
	}
	// What alice, bob and the guest get, in this order and nothing else.
	expect := func(p *peer, name, data string) {
		t.Helper()
		if got := next[named](p); got != (named{name, data}) {
			t.Errorf("got %+v, want %s %s", got, name, data)
		}
	}
	emit := func(p *peer, name string, args ...string) {
		t.Helper()
		var err error
		if len(args) == 0 {
			err = socketio.NewEvent[struct{}](name).Emit(ctx, p, struct{}{})
		} else {
			err = socketio.NewEvent[string](name).Emit(ctx, p, args[0])
		}
		if err != nil {
			t.Fatal(err)
		}
	}

	// A user of /chat counts in no number of the other namespace.
	carol, _ := enter(ctx, t, url, "carol")
	ask(carol, event.Join, "lobby")
	next[event.RoomHistory](carol)

	alice, bob := join(), join()
	emit(alice, "add user", "alice")
	expect(alice, "login", `{"numUsers":1}`)
	expect(bob, "user joined", `{"username":"alice","numUsers":1}`)
	emit(bob, "add user", "bob")
	expect(bob, "login", `{"numUsers":2}`)
	expect(alice, "user joined", `{"username":"bob","numUsers":2}`)
	emit(alice, "typing")
	expect(bob, "typing", `{"username":"alice"}`)
	emit(alice, "stop typing")
	expect(bob, "stop typing", `{"username":"alice"}`)
	emit(alice, "new message", "hello")
	expect(bob, "new message", `{"username":"alice","message":"hello"}`)
	// Alice got no event of her own, or it would be before this one.
	emit(bob, "new message", "hi")
	expect(alice, "new message", `{"username":"bob","message":"hi"}`)

	ask(carol, event.Message, event.Post{Room: "lobby", Text: "only in /chat"})
	if err := bob.Close(); err != nil {
		t.Fatal(err)
	}
	expect(alice, "user left", `{"username":"bob","numUsers":1}`)
	// Carol got nothing of all that, or it would be before her message to herself.
	ask(carol, event.Direct, event.DirectPost{To: carol.ID(), Text: "marker"})
	if got := next[event.Delivery](carol); got.Text != "marker" {
		t.Errorf("the client of /chat got %+v", got)
	}
	if err := carol.Close(); err != nil {
		t.Fatal(err)
	}
	guest := join()
	emit(guest, "add user", "guest")
	expect(guest, "login", `{"numUsers":2}`)
	expect(alice, "user joined", `{"username":"guest","numUsers":2}`)
}
