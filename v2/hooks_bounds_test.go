package socketio

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// oneProcessor lets a goroutine that the reader starts run only when the reader waits.
func oneProcessor(t *testing.T) {
	before := runtime.GOMAXPROCS(1)
	t.Cleanup(func() { runtime.GOMAXPROCS(before) })
}

// noopHooks are hooks of an application that return at once.
func noopHooks() *Hooks { return &Hooks{Emit: func(context.Context, EmitInfo) {}} }

// answers polls until p has got n packets that hold text.
func (p *poller) answers(n int, text string) {
	p.t.Helper()
	for got := 0; got < n; {
		status, body := p.get()
		require.Equal(p.t, http.StatusOK, status, "%d of %d answers, then %s", got, n, body)
		got += strings.Count(body, text)
	}
}

// TestRefusedBurst: every CONNECT that a client sends at once and the server refuses has its answer,
// and the session goes on, also when the goroutines that report them have not started yet.
func TestRefusedBurst(t *testing.T) {
	oneProcessor(t)
	for name, hooks := range map[string]*Hooks{"no hooks": nil, "hooks": noopHooks()} {
		t.Run(name+", unknown namespaces", func(t *testing.T) {
			const n = 4 * maxWaiting
			f := start(t, Options{Hooks: hooks})
			p := f.poller()
			var packets []string
			for i := range n {
				packets = append(packets, fmt.Sprintf("40/none%d,", i))
			}
			require.Equal(t, http.StatusOK, p.post(packets...))
			p.answers(n, `{"message":"Invalid namespace"}`)
			require.Equal(t, 1, f.srv.Count())
		})
		t.Run(name+", too many at a time", func(t *testing.T) {
			const slots, refused = 4, maxWaiting + 8
			f := start(t, Options{Hooks: hooks, ConnectTimeout: time.Hour})
			h := newHold(t)
			p := f.poller()
			var packets []string
			for i := range slots + maxWaiting + refused {
				f.use(f.namespace(fmt.Sprint("/", i)), h.middleware)
				packets = append(packets, fmt.Sprintf("40/%d,", i))
			}
			require.Equal(t, http.StatusOK, p.post(packets...))
			p.answers(refused, refusedError)
			require.Equal(t, 1, f.srv.Count())
			h.open()
		})
	}
}

// TestLeaveBurst: a client can leave more namespaces at once than may have a handler that runs on,
// whatever the server has to call for each.
func TestLeaveBurst(t *testing.T) {
	oneProcessor(t)
	for _, tt := range []struct {
		name  string
		hooks *Hooks
		left  bool
	}{{"record only", nil, false}, {"hooks", noopHooks(), false}, {"OnDisconnect", nil, true}} {
		t.Run(tt.name, func(t *testing.T) {
			const n = maxOutlived + 16
			f := start(t, Options{Hooks: tt.hooks})
			p := f.poller()
			left := make(ends, 256)
			var leave []string
			for i := range n {
				nsp := f.namespace(fmt.Sprint("/", i))
				if tt.left {
					require.NoError(t, nsp.OnDisconnect(left.run))
				}
				require.Equal(t, http.StatusOK, p.post("40"+nsp.name+","))
				p.answers(1, `"sid"`)
				leave = append(leave, "41"+nsp.name+",")
			}
			require.Equal(t, http.StatusOK, p.post(leave...))
			require.Equal(t, http.StatusOK, p.post("40/none,"))
			p.answers(1, "Invalid namespace")
			f.idle()
			if tt.left {
				require.Len(t, left, n)
			}
		})
	}
}

// TestDiscardedEventMemory: a discarded event that waits for its hooks holds a bounded part of its
// name, not the name that the client sent.
func TestDiscardedEventMemory(t *testing.T) {
	heap := func() int64 {
		runtime.GC()
		runtime.GC() // what a sync.Pool has kept
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	for name, packet := range map[string]string{"plain": `2["%s"]`, "escaped": `2["\n%s"]`} {
		t.Run(name, func(t *testing.T) {
			f := start(t, Options{Logger: slog.New(slog.DiscardHandler)})
			h := f.blocker(f.namespace("/"))
			p := f.dial(nil)
			const events, size = 16, 64 << 10
			long := fmt.Sprintf(packet, strings.Repeat("n", size))
			s := f.connect(p, "/")
			p.send(`2["runs"]`)
			h.next()
			before := heap()
			for range events {
				p.send(long)
			}
			f.waitingEvents(s, events)
			p.send("1")
			f.endedFor(s, leftFirst)
			p.alive() // the reader holds no packet of a socket
			require.Less(t, heap()-before, int64(events*size/2))
			h.open()
		})
	}
}
