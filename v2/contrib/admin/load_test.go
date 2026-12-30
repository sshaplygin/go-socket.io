package admin

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// The tests of docs/ADMIN_UI.md, Design load. The network and the pauses between the events take
// time of the bubble only, so the speed of the machine does not matter.

// load sends numbered events of 1 KiB from the server to its sockets in turn.
type load struct {
	t       *testing.T
	sockets []*socketio.Socket
	n       int // the events until now
}

func (l *load) send(count int) {
	l.t.Helper()
	for range count {
		head := fmt.Sprintf(`["load",%d,"`, l.n)
		p := parser.Packet{Type: parser.Event, Data: []byte(head + strings.Repeat("x", 1024-len(head)-len(`"]`)) + `"]`)}
		if err := l.sockets[l.n%len(l.sockets)].SendPacket(bg, p); err != nil {
			l.t.Errorf("event %d: %v", l.n, err)
		}
		l.n++
	}
}

// numbers returns the numbers of the events of a load among log, and the rest of log.
func numbers(t *testing.T, log []string) (got []int, rest []string) {
	t.Helper()
	for _, line := range log {
		var n int
		if _, err := fmt.Sscanf(line, `event_sent ["load",%d,`, &n); err != nil {
			rest = append(rest, line)
			continue
		}
		got = append(got, n)
	}
	return got, rest
}

// TestDesignLoad has the load of docs/ADMIN_UI.md, which goes on while the admin clients connect
// and during a broadcast to all sockets.
func TestDesignLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			sockets   = 10000
			clients   = 8
			view      = 1000 // the default, with the own socket
			roundTrip = 100 * time.Millisecond
			second    = 1000 // events
		)
		srv, a, log := start(t, socketio.Options{}, Options{DisableAuth: true, Mode: ModeDevelopment})
		root, err := srv.Namespace(bg, "/")
		if err != nil {
			t.Fatal(err)
		}
		for range sockets {
			open(t, srv).send("40") // it never polls: what it gets waits in its session
		}
		synctest.Wait()
		if n := srv.Namespaces()[0].Sockets; n != sockets {
			t.Fatalf("%d sockets", n)
		}
		l := &load{t: t}
		for _, s := range srv.Snapshot(view - 1).Sockets { // those that each view gets
			l.sockets = append(l.sockets, s.Socket)
		}

		stop, stopped := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(stopped)
			ticker := time.NewTicker(roundTrip)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					l.send(int(second * roundTrip / time.Second))
				case <-stop:
					return
				}
			}
		}()
		n := serve(t, srv)
		var admins []*ui
		for range clients {
			admins = append(admins, adminOver(t, n.pollFrom(t, roundTrip)))
		}
		time.Sleep(time.Second)
		if _, err := root.To().SendPacket(bg, event(t, "all", parser.Arguments{})); err != nil {
			t.Error(err)
		}
		time.Sleep(time.Second)
		close(stop)
		<-stopped
		time.Sleep(time.Second) // the last events arrive

		if n := srv.Count(); n != sockets+clients {
			t.Errorf("%d sessions remain", n)
		}
		for i, u := range admins {
			got, rest := numbers(t, u.events())
			if len(got) < 2*second || got[len(got)-1] != l.n-1 || got[len(got)-1]-got[0] != len(got)-1 || !slices.IsSorted(got) {
				t.Errorf("the client %d got %d of %d events", i, len(got), l.n)
			}
			broadcasts := 0
			for _, line := range rest {
				if line == `event_sent ["all"]` {
					broadcasts++
				}
			}
			if broadcasts != view-1 { // the own socket is in another namespace
				t.Errorf("the client %d got %d events of the broadcast", i, broadcasts)
			}
			if u.lists != 1 || u.view != (adminView{stateTruncated, view, sockets + clients, 0}) {
				t.Errorf("the client %d got %d lists, view %+v", i, u.lists, u.view)
			}
		}
		for _, line := range log.take() {
			if strings.Contains(line, "overflow") {
				t.Errorf("record %s", line)
			}
		}
		for _, u := range admins {
			u.app.close()
		}
		noGoroutine(t)
		if a.observed() {
			t.Error("the server is still observed")
		}
	})
}

// TestOverload has ten times the event rate of the design load. The rate, the bounds of the queues
// and the number of sockets are a fortieth of the real ones, so that minutes of it take seconds.
func TestOverload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			scale     = 40
			sockets   = 1000 / scale
			perTick   = 5
			tick      = perTick * time.Second * scale / 10000
			roundTrip = 100 * time.Millisecond
		)
		cfg := Options{DisableAuth: true, Mode: ModeDevelopment, QueueRecords: 8192 / scale, QueueBytes: 8 << 20 / scale}
		srv, a, log := start(t, socketio.Options{OutboundQueueGroups: 1024 / scale}, cfg)
		n := serve(t, srv)
		connect := application(t, srv, n, "/")
		l := &load{t: t}
		var apps []*member
		for range sockets + 1 {
			m := connect()
			m.app.mu.Lock()
			m.app.deaf = true
			m.app.mu.Unlock()
			apps = append(apps, m)
			l.sockets = append(l.sockets, m.socket)
		}
		leaves := apps[sockets]
		l.sockets = l.sockets[:sockets]
		u := adminOver(t, n.pollFrom(t, roundTrip))
		time.Sleep(time.Second)
		synctest.Wait()
		v := (*a.views.Load())[0]
		log.take()

		// Each wait is measured from the overflow to the attachment of the queue.
		want := []time.Duration{1, 2, 4, 8, 16, 32, 60, 60}
		var delays []string
		var rested time.Time // since when the view rests
		most := 0
		for len(delays) < len(want) {
			l.send(perTick)
			time.Sleep(tick)
			v.mu.Lock()
			rests, records, bytes, room := v.phase == resting, len(v.records), v.bytes, cap(v.records)
			sockets := len(v.sockets)
			v.mu.Unlock()
			most = max(most, bytes)
			if records > cfg.QueueRecords || bytes > cfg.QueueBytes || room > 2*cfg.QueueRecords {
				t.Fatalf("the queue has %d records, room for %d, %d bytes", records, room, bytes)
			}
			if rests && (room != 0 || bytes != 0 || sockets != 0) {
				t.Fatalf("a view that rests has room for %d records, %d bytes, %d sockets", room, bytes, sockets)
			}
			switch {
			case rests && rested.IsZero():
				rested = time.Now()
			case !rests && !rested.IsZero():
				// Before the wait the worker sends what it has begun and the mark.
				if d, delay := time.Since(rested), want[len(delays)-1]*time.Second; d < delay-2*tick || d > delay+5*roundTrip {
					t.Errorf("the view has rested for %v, want %v", d, delay)
				}
				rested = time.Time{}
			}
			for _, line := range log.take() {
				_, delay, ok := strings.Cut(line, "delay=")
				if !ok || strings.Contains(line, "dropped=0") {
					t.Fatalf("record %s", line)
				}
				delays = append(delays, delay)
			}
		}
		for i, d := range want {
			if delays[i] != (d * time.Second).String() {
				t.Errorf("waits %v", delays)
				break
			}
		}
		if most < cfg.QueueBytes/2 {
			t.Errorf("the queue had %d bytes at most", most)
		}

		// The load ends during the last wait.
		if err := apps[0].socket.Join("red"); err != nil {
			t.Fatal(err)
		}
		_ = leaves.socket.Disconnect()
		time.Sleep(maxWait + time.Second)
		u.shows(srv)
		if u.view.State != stateComplete || u.view.Shown != sockets+1 || u.view.Connected != sockets+1 || u.view.Dropped == 0 {
			t.Errorf("view %+v", u.view)
		}
		var states []string
		for _, line := range u.events() {
			if line == stateStale || strings.HasPrefix(line, "all_sockets") {
				states = append(states, line)
			}
		}
		marks := append([]string{fmt.Sprintf("all_sockets %d", sockets+2)}, slices.Repeat([]string{stateStale, fmt.Sprintf("all_sockets %d", sockets+2)}, len(want))...)
		marks[len(marks)-1] = fmt.Sprintf("all_sockets %d", sockets+1)
		equal(t, slices.Compact(states), marks) // the last mark comes again with the number of a socket less

		time.Sleep(maxWait)
		l.send(2 * cfg.QueueRecords)
		synctest.Wait()
		time.Sleep(roundTrip)
		synctest.Wait()
		if got := log.take(); len(got) != 1 || !strings.HasSuffix(got[0], "delay=1s") {
			t.Errorf("records %v", got)
		}
		time.Sleep(2 * time.Second)
		u.shows(srv)
		u.app.close()
		noGoroutine(t)
	})
}
