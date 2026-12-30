package socketio

import (
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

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
