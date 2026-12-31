package admin

import (
	"context"
	"maps"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

// statsInterval is the time between two server_stats. The UI shows a server without one for ten
// seconds as unhealthy.
const statsInterval = 2 * time.Second

// serverStats is the argument of server_stats. The UI iterates over both lists, so none is nil.
type serverStats struct {
	ServerID            string       `json:"serverId"`
	Hostname            string       `json:"hostname"`
	PID                 int          `json:"pid"`
	Uptime              float64      `json:"uptime"` // of the process, in seconds
	ClientsCount        int          `json:"clientsCount"`
	PollingClientsCount int64        `json:"pollingClientsCount"`
	Namespaces          []namespace  `json:"namespaces"` // sorted by name
	AggregatedEvents    []aggregated `json:"aggregatedEvents"`
}

// namespace is a registered namespace with the number of its connected sockets.
type namespace struct {
	Name    string `json:"name"`
	Sockets int    `json:"socketsCount"`
}

// aggregated is the number of events of one type and subtype in one second.
type aggregated struct {
	Timestamp int64  `json:"timestamp"` // the start of the second in Unix milliseconds
	Type      string `json:"type"`
	SubType   string `json:"subType,omitempty"`
	Count     int    `json:"count"`
}

var statsEvent = socketio.NewEvent[serverStats]("server_stats")

// processStart is as near to the start of the process as a package can tell.
var processStart = time.Now()

// stats returns the statistics of the server that Start got, with the given counts.
func (a *Admin) stats(events []aggregated) serverStats {
	srv := a.server()
	namespaces := []namespace{}
	for _, n := range srv.Namespaces() {
		namespaces = append(namespaces, namespace(n))
	}
	return serverStats{
		ServerID:            a.cfg.ServerID,
		Hostname:            a.hostname,
		PID:                 os.Getpid(),
		Uptime:              time.Since(processStart).Seconds(),
		ClientsCount:        srv.Count(),
		PollingClientsCount: a.counts.polling.Load(),
		Namespaces:          namespaces,
		AggregatedEvents:    events,
	}
}

// connected makes s a receiver of server_stats, unless it has ended meanwhile, and starts the
// worker of a development client, which sends them. In production mode the first one is queued. The
// first receiver starts the counts and the timer.
func (a *Admin) connected(s *socketio.Socket, c *client) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.clients[s] != c {
		return
	}
	c.receives = true
	if a.cfg.Mode == ModeDevelopment {
		c.view = newView(a.cfg, a.transport)
		w := &worker{a: a, s: s, ctx: s.Context(), view: c.view}
		a.leaving.Add(1) // the entry of s in clients keeps it above zero until here, as below
		go w.run()
	}
	if a.receivers++; a.receivers > 1 {
		return
	}
	a.counts.start()
	a.stop = make(chan struct{})
	a.leaving.Add(1)
	go a.sendStats(time.NewTicker(statsInterval), a.stop)
}

// left is called with mu held when c has ended. The last receiver stops the counts and the timer.
func (a *Admin) left(c *client) {
	if !c.receives {
		return
	}
	if a.receivers--; a.receivers == 0 {
		a.counts.counting.Store(false)
		close(a.stop)
		a.stop = nil
	}
}

// sendStats is the goroutine of the statistics. A hook or a log handler of the application that ends
// it costs one tick at most: another one goes on with the ticker.
func (a *Admin) sendStats(ticker *time.Ticker, stop chan struct{}) {
	defer a.leaving.Done()
	returned := false
	defer func() {
		if returned {
			ticker.Stop()
			return
		}
		a.leaving.Add(1)
		go a.sendStats(ticker, stop)
	}()
	a.sendTicks(ticker, stop)
	returned = true
}

// sendTicks sends server_stats to every receiver until stop is closed.
func (a *Admin) sendTicks(ticker *time.Ticker, stop chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
		to, events := a.tick(stop)
		if len(to) == 0 {
			return
		}
		if a.cfg.Mode == ModeDevelopment {
			for _, c := range to {
				c.view.tick(events)
			}
			continue
		}
		stats := a.stats(events)
		for s := range to {
			// It does not wait for the client, and fails only when that has ended or ends.
			_ = statsEvent.Emit(context.Background(), s, stats)
		}
	}
}

// tick returns the receivers and takes the counts for them. It returns none when stop is closed:
// the counts can then belong to the timer of a later client.
func (a *Admin) tick(stop chan struct{}) (map[*socketio.Socket]*client, []aggregated) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.stop != stop {
		return nil, nil
	}
	to := make(map[*socketio.Socket]*client, a.receivers)
	for s, c := range a.clients {
		if c.receives {
			to[s] = c
		}
	}
	return to, a.counts.take()
}

// counters counts what the Engine.IO hooks report. The hooks of packets must return soon, so mu
// is held for a few instructions only.
type counters struct {
	polling  atomic.Int64 // the open sessions on polling, also while no admin client is connected
	counting atomic.Bool

	upgraded func(sid, transport string) // nil in production mode, which needs no transports
	sessions sync.Map                    // the transport of each open session by its ID

	mu      sync.Mutex
	seconds []perSecond // since the last take, about statsInterval of them
}

type perSecond struct {
	at                                               int64 // Unix seconds
	opened, packetsIn, bytesIn, packetsOut, bytesOut int
	closed                                           map[engineio.CloseReason]int
}

const pollingTransport = "polling"

// hooks returns the hooks of the counters. SessionOpen also keeps the session ID for the records.
//
// A log handler that ends its goroutine with runtime.Goexit in the record of one of these events
// leaves the counters wrong: polling stays one too high after the record of a session open or of an
// upgrade end, and the entry in sessions stays after that of a session close (ADMIN_UI.md, Lifecycle).
func (c *counters) hooks() *engineio.Hooks {
	return &engineio.Hooks{
		SessionOpen: func(ctx context.Context, s engineio.SessionInfo) context.Context {
			c.move("", s.Transport)
			if c.upgraded != nil {
				c.sessions.Store(s.SID, s.Transport)
			}
			c.count(func(n *perSecond) { n.opened++ })
			return context.WithValue(ctx, sidKey{}, s.SID)
		},
		SessionClose: func(_ context.Context, s engineio.SessionInfo, reason engineio.CloseReason, _ error, _ time.Duration) {
			c.move(s.Transport, "")
			c.sessions.Delete(s.SID)
			c.count(func(n *perSecond) {
				if n.closed == nil {
					n.closed = make(map[engineio.CloseReason]int)
				}
				n.closed[reason]++
			})
		},
		UpgradeEnd: func(_ context.Context, s engineio.SessionInfo, from, to string, err error) {
			if err != nil {
				return
			}
			c.move(from, to)
			if c.upgraded != nil {
				c.sessions.CompareAndSwap(s.SID, from, to)
				c.upgraded(s.SID, to)
			}
		},
		PacketRead: func(_ context.Context, _ engineio.SessionInfo, p engineio.PacketInfo) {
			if p.Type == packet.MESSAGE && p.Bytes > 0 {
				c.count(func(n *perSecond) { n.packetsIn++; n.bytesIn += p.Bytes })
			}
		},
		PacketWrite: func(_ context.Context, _ engineio.SessionInfo, p engineio.PacketInfo) {
			if p.Type == packet.MESSAGE && p.Bytes > 0 {
				c.count(func(n *perSecond) { n.packetsOut++; n.bytesOut += p.Bytes })
			}
		},
	}
}

// transport returns the transport of a session, polling for one that is not open.
func (c *counters) transport(sid string) string {
	if t, ok := c.sessions.Load(sid); ok {
		return t.(string)
	}
	return pollingTransport
}

// move records that a session has changed its transport, or has opened or closed.
func (c *counters) move(from, to string) {
	if from == pollingTransport {
		c.polling.Add(-1)
	}
	if to == pollingTransport {
		c.polling.Add(1)
	}
}

// count calls add with the counts of the current second while an admin client is connected.
func (c *counters) count(add func(*perSecond)) {
	if !c.counting.Load() {
		return
	}
	at := time.Now().Unix()
	c.mu.Lock()
	defer c.mu.Unlock()
	i := len(c.seconds) - 1
	for i >= 0 && c.seconds[i].at != at { // more than one step when the second has just changed
		i--
	}
	if i < 0 {
		i = len(c.seconds)
		c.seconds = append(c.seconds, perSecond{at: at})
	}
	add(&c.seconds[i])
}

// start drops what is left from the time before and counts from now on.
func (c *counters) start() {
	c.take()
	c.counting.Store(true)
}

// take returns the counts since the last call. The result is not nil.
func (c *counters) take() []aggregated {
	c.mu.Lock()
	seconds := c.seconds
	c.seconds = nil
	c.mu.Unlock()
	events := []aggregated{}
	for _, n := range seconds {
		add := func(kind, sub string, count int) {
			if count > 0 {
				events = append(events, aggregated{n.at * 1000, kind, sub, count})
			}
		}
		add("rawConnection", "", n.opened)
		for _, reason := range slices.Sorted(maps.Keys(n.closed)) {
			add("rawDisconnection", string(reason), n.closed[reason])
		}
		add("packetsIn", "", n.packetsIn)
		add("bytesIn", "", n.bytesIn)
		add("packetsOut", "", n.packetsOut)
		add("bytesOut", "", n.bytesOut)
	}
	return events
}
