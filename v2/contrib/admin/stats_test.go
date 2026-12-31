package admin

import (
	"context"
	"encoding/json"
	"maps"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

// parseStats returns the argument of a server_stats that a page or an app has received.
func parseStats(t *testing.T, message string) serverStats {
	t.Helper()
	_, text, _ := strings.Cut(message, ",")
	var name string
	var stats serverStats
	if err := json.Unmarshal([]byte(text), &[]any{&name, &stats}); err != nil || name != "server_stats" {
		t.Fatalf("got %s, want server_stats", message)
	}
	return stats
}

// totals adds up the counts of all seconds.
func totals(stats ...serverStats) map[string]int {
	sums := make(map[string]int)
	for _, s := range stats {
		for _, e := range s.AggregatedEvents {
			sums[strings.TrimSpace(e.Type+" "+e.SubType)] += e.Count
		}
	}
	return sums
}

func compareTotals(t *testing.T, got, want map[string]int) {
	t.Helper()
	if !maps.Equal(got, want) {
		t.Errorf("counts %v, want %v", got, want)
	}
}

// noGoroutine reports a goroutine of the module that waits for something.
func noGoroutine(t *testing.T) {
	t.Helper()
	synctest.Wait()
	buf := make([]byte, 1<<20)
	if text := string(buf[:runtime.Stack(buf, true)]); strings.Contains(text, "contrib/admin/v2.(*Admin)") {
		t.Errorf("a goroutine of the module remains:\n%s", text)
	}
}

func TestStatsTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const leave = "41/admin,"
		srv, a, _ := start(t, socketio.Options{}, Options{Authenticate: accept})
		p, q := open(t, srv), open(t, srv)
		noGoroutine(t) // before the first client
		p.send(login)
		p.accepted(true)
		var stats string
		took(t, 2*time.Second, func() { stats = p.next() })
		compareTotals(t, totals(parseStats(t, stats)), map[string]int{ // of the first client, from its answer on
			"packetsOut": 4, "bytesOut": totals(parseStats(t, stats))["bytesOut"],
		})
		took(t, 2*time.Second, func() { parseStats(t, p.next()) })

		time.Sleep(700 * time.Millisecond) // the second client does not move the timer
		q.send(login)
		q.accepted(true)
		var other string
		took(t, 1300*time.Millisecond, func() { stats = p.next() })
		took(t, 0, func() { other = q.next() })
		if stats != other {
			t.Errorf("one client got %s, the other %s", stats, other)
		}
		if got := totals(parseStats(t, stats)); got["packetsIn"] != 1 || got["packetsOut"] != 1+4 {
			t.Errorf("counts %v, want the login of the second client and what both got", got)
		}

		// The timer goes on for the client that stays, and ends with the last one.
		p.send(leave)
		took(t, 2*time.Second, func() { parseStats(t, q.next()) })
		q.send(leave)
		noGoroutine(t)
		for _, c := range []*page{p, q} {
			if got := c.settle(); len(got) != 0 || len(c.stats) != 0 {
				t.Errorf("after the last client left: %v, %v", got, c.stats)
			}
		}

		// What happens without an admin client is not counted, and the next one starts anew.
		quiet := open(t, srv)
		quiet.send("40")
		p.send(login)
		p.accepted(true)
		took(t, 2*time.Second, func() { stats = p.next() })
		if got := totals(parseStats(t, stats)); got["rawConnection"] != 0 || got["packetsIn"] != 0 || got["packetsOut"] != 4 {
			t.Errorf("counts %v, want those since the login", got)
		}

		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		noGoroutine(t)
		p.expect(leave)
		if got := p.settle(); len(got) != 0 || len(p.stats) != 0 {
			t.Errorf("after Close: %v, %v", got, p.stats)
		}
	})
}

// TestStatsCounts has clients on both transports, an upgrade that succeeds and one that fails,
// and messages of known sizes.
func TestStatsCounts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, _, _ := start(t, socketio.Options{}, Options{Authenticate: accept})
		if _, err := srv.Namespace(bg, "/"); err != nil {
			t.Fatal(err)
		}
		n := serve(t, srv)
		early := open(t, srv) // before the first admin client: in the number of clients only
		admin := n.connect(t)
		admin.send(strings.TrimPrefix(login, "4"))
		if got := admin.messages(); len(got) != 4 {
			t.Fatalf("got %v", got)
		}
		taken := 4
		next := func(clients int, polling int64) serverStats {
			t.Helper()
			time.Sleep(statsInterval)
			got := admin.messages()
			if len(got) != taken+1 {
				t.Fatalf("got %v, want one server_stats", got[taken:])
			}
			taken++
			stats := parseStats(t, got[taken-1])
			if stats.ClientsCount != clients || stats.PollingClientsCount != polling {
				t.Errorf("%d clients, %d on polling; want %d and %d", stats.ClientsCount, stats.PollingClientsCount, clients, polling)
			}
			return stats
		}
		inbound := func(stats serverStats) map[string]int { // without what the server sends
			sums := totals(stats)
			delete(sums, "packetsOut")
			delete(sums, "bytesOut")
			return sums
		}
		compareTotals(t, inbound(next(2, 1)), map[string]int{})

		p, q := open(t, srv), open(t, srv)
		p.send(`42["héllo"]`) // no CONNECT: the session ends with a parse error
		q.send("40")
		compareTotals(t, inbound(next(3, 2)), map[string]int{
			"rawConnection": 2, "packetsIn": 2, "bytesIn": len(`2["héllo"]`) + len("0"), "rawDisconnection parse error": 1,
		})

		failed := n.probe(t, q.sid)
		_ = failed.Close()
		synctest.Wait()
		compareTotals(t, inbound(next(3, 2)), map[string]int{})

		upgraded := n.probe(t, q.sid)
		for q.next() != "6" { // NOOP: the server has paused polling
		}
		write(t, upgraded, packet.UPGRADE, "")
		synctest.Wait()
		write(t, upgraded, packet.MESSAGE, `2["a",1]`)
		compareTotals(t, inbound(next(3, 1)), map[string]int{"packetsIn": 1, "bytesIn": 8})
		_ = upgraded.Close()
		early.send("1")
		compareTotals(t, inbound(next(1, 0)), map[string]int{"rawDisconnection transport close": 2})
	})
}

// TestStatsOfEmptyMessages: a MESSAGE without data, which is no Socket.IO packet, is not counted.
func TestStatsOfEmptyMessages(t *testing.T) {
	var c counters
	c.start()
	h := c.hooks()
	for _, bytes := range []int{0, 1} {
		p := engineio.PacketInfo{Type: packet.MESSAGE, Bytes: bytes}
		h.PacketRead(bg, engineio.SessionInfo{}, p)
		h.PacketWrite(bg, engineio.SessionInfo{}, p)
	}
	compareTotals(t, totals(serverStats{AggregatedEvents: c.take()}), map[string]int{"packetsIn": 1, "bytesIn": 1, "packetsOut": 1, "bytesOut": 1})
}

// TestTwoServers has two servers in one process with one admin client each.
func TestTwoServers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		busy, a, busyLog := start(t, socketio.Options{}, Options{Authenticate: basic(t)})
		idle, _, idleLog := start(t, socketio.Options{}, Options{Authenticate: basic(t), ServerID: "server-2"})
		p, q := open(t, busy), open(t, idle)
		for _, c := range []*page{p, q} {
			c.send(login)
			c.accepted(true)
		}
		user := open(t, busy)
		user.send("40/other,")
		p.send(`42/admin,["join","/","x"]`)
		stats, other := parseStats(t, p.next()), parseStats(t, q.next())
		if stats.ServerID != "server-1" || stats.ClientsCount != 2 || stats.PollingClientsCount != 2 {
			t.Errorf("the first server: %+v", stats)
		}
		if other.ServerID != "server-2" || other.ClientsCount != 1 || other.PollingClientsCount != 1 {
			t.Errorf("the second server: %+v", other)
		}
		if got := totals(stats); got["rawConnection"] != 1 || got["packetsIn"] != 2 || got["packetsOut"] != 4 { // user does not poll
			t.Errorf("counts of the first server %v", got)
		}
		if got := totals(other); got["rawConnection"] != 0 || got["packetsIn"] != 0 || got["packetsOut"] != 4 {
			t.Errorf("counts of the second server %v", got)
		}
		in := "INFO admin: login sid remote_addr by=credentials"
		equal(t, busyLog.take(), []string{in, "DEBUG admin: command ignored sid command=join reason=read-only"})
		equal(t, idleLog.take(), []string{in})

		// The end of one instrumentation leaves the other alone.
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		took(t, 2*time.Second, func() { parseStats(t, q.next()) })
	})
}

// TestServerEnd ends the server while its statistics are sent.
func TestServerEnd(t *testing.T) {
	closes := (*socketio.Server).Close
	shutsDown := func(s *socketio.Server) error { return s.Shutdown(bg) }
	for name, c := range map[string]struct {
		end      func(*socketio.Server) error
		mode     Mode
		messages int
	}{
		"Close":                {closes, ModeProduction, 5},
		"Shutdown":             {shutsDown, ModeProduction, 5},
		"Close/development":    {closes, ModeDevelopment, 6},
		"Shutdown/development": {shutsDown, ModeDevelopment, 6},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv, a, _ := start(t, socketio.Options{}, Options{Authenticate: accept, Mode: c.mode})
				admin := serve(t, srv).connect(t)
				admin.send(strings.TrimPrefix(login, "4"))
				time.Sleep(3 * time.Second)
				if got := admin.messages(); len(got) != c.messages {
					t.Fatalf("got %v", got)
				}
				if err := c.end(srv); err != nil {
					t.Fatal(err)
				}
				noGoroutine(t) // also without Admin.Close
				if err := a.Close(); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

// TestReceiverChurn has clients that come and leave at the times of the timer. One timer at most
// runs, and none is left.
func TestReceiverChurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, a, _ := start(t, socketio.Options{}, Options{Authenticate: accept})
		n := serve(t, srv)
		var clients sync.WaitGroup
		for i := range 8 {
			c := n.connect(t)
			clients.Go(func() {
				for round := range 50 {
					c.write(frame.String, strings.TrimPrefix(login, "4"))
					time.Sleep(time.Duration((i+round)%4) * statsInterval / 2)
					c.write(frame.String, "1/admin,")
					time.Sleep(time.Duration(i%3) * statsInterval / 2)
				}
			})
		}
		clients.Wait()
		noGoroutine(t)
		a.mu.Lock()
		receivers, stop, counting := a.receivers, a.stop, a.counts.counting.Load()
		a.mu.Unlock()
		if receivers != 0 || stop != nil || counting || a.marks() != 0 {
			t.Errorf("%d receivers, timer %v, counting %v, %d marks", receivers, stop != nil, counting, a.marks())
		}
	})
}

// TestStatsAfterExit has a hook of the application that ends the goroutine of the statistics. Their
// timer goes on, for the clients that are there and for later ones.
func TestStatsAfterExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var exit atomic.Bool
		srv, a, _ := start(t, socketio.Options{Hooks: &socketio.Hooks{MessageQueued: func(context.Context, socketio.EmitInfo) {
			if exit.CompareAndSwap(true, false) {
				runtime.Goexit()
			}
		}}}, Options{DisableAuth: true})
		n := serve(t, srv)
		first := n.connect(t)
		first.send("0/admin,")
		exit.Store(true)
		time.Sleep(statsInterval)
		synctest.Wait()
		if exit.Load() {
			t.Fatal("the hook was not called")
		}
		second := n.connect(t)
		second.send("0/admin,")
		received := func(c *app) (n int) {
			for _, m := range c.messages() {
				if strings.HasPrefix(m, `2/admin,["server_stats",`) {
					n++
				}
			}
			return n
		}
		before, beforeSecond := received(first), received(second)
		time.Sleep(5 * statsInterval)
		if n, m := received(first)-before, received(second)-beforeSecond; n != 5 || m != 5 {
			t.Errorf("in 10 s one client got %d server_stats and the later one %d, want 5", n, m)
		}
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		noGoroutine(t)
	})
}

// TestLateReceiver calls the two steps that can come too late: a client that has ended before
// its first server_stats was sent, and the tick of a timer that was stopped.
func TestLateReceiver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, a, _ := start(t, socketio.Options{}, Options{Authenticate: accept})
		p := open(t, srv)
		p.send(login)
		p.accepted(true)
		var gone *socketio.Socket
		var mark *client
		a.mu.Lock()
		for gone, mark = range a.clients {
		}
		a.mu.Unlock()
		p.send("41/admin,")
		synctest.Wait()
		a.connected(gone, mark)
		noGoroutine(t)

		p.send(login)
		p.accepted(true)
		if to, events := a.tick(make(chan struct{})); len(to) != 0 || len(events) != 0 {
			t.Errorf("a stopped timer has %d receivers and the counts %v", len(to), events)
		}
		took(t, 2*time.Second, func() {
			if got := totals(parseStats(t, p.next())); got["packetsOut"] != 4 {
				t.Errorf("counts %v, want those since the login", got)
			}
		})
	})
}

// TestIgnoredCommands has the forms of an event that a client can send beside those of the
// fixture. None is answered or changes something.
func TestIgnoredCommands(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, _, log := start(t, socketio.Options{}, Options{Authenticate: accept})
		p := open(t, srv)
		p.send(login)
		p.accepted(true)
		log.take()
		for _, c := range []struct{ packet, command string }{
			{`42/admin,7["join","/","x"]`, "join"}, // requests an acknowledgement
			{`42/admin,["_disconnect","/admin",true]`, "_disconnect"},
			{`42/admin,["leave"]`, "leave"},
			{`42/admin,["emit",1,{}]`, "emit"},
			{`42/admin,["` + strings.Repeat("é", 100) + `"]`, strings.Repeat("é", 32)},
			{`42/admin,["x` + strings.Repeat("é", 100) + `"]`, "x" + strings.Repeat("é", 31)},
			{"451-/admin,[\"emit\",\"/\",null,\"x\",{\"_placeholder\":true,\"num\":0}]\x1ebAQI=", "emit"},
		} {
			p.send(c.packet)
			synctest.Wait()
			equal(t, log.take(), []string{"DEBUG admin: command ignored sid command=" + c.command + " reason=read-only"})
		}
		if got := p.settle(); len(got) != 0 {
			t.Errorf("the client got %v", got)
		}
		for _, sid := range log.sids {
			if sid != p.sid {
				t.Errorf("sid %s in a record, want %s", sid, p.sid)
			}
		}
	})
}

// TestStatsOfProcess is outside a bubble, whose clock would give another uptime.
func TestStatsOfProcess(t *testing.T) {
	defer func(at time.Time) { processStart = at }(processStart)
	processStart = processStart.Add(-time.Hour) // the clock can stand still since the real one
	before := time.Since(processStart).Seconds()
	stats := new(Admin).stats([]aggregated{})
	if after := time.Since(processStart).Seconds(); before < 3600 || stats.Uptime < before || stats.Uptime > after {
		t.Errorf("uptime %v, want one from %v to %v", stats.Uptime, before, after)
	}
}
