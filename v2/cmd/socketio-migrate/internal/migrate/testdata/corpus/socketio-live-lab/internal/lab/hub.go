package lab

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"time"
)

type Config struct {
	MaxClients, HistoryLimit, HistoryBytes, MaxIdentities, QueueSize int
	HistoryAge                                                       time.Duration
	SubmissionsEnabled                                               bool
	BotToken                                                         string
}

func DefaultConfig() Config {
	return Config{MaxClients: 200, HistoryLimit: 100, HistoryBytes: 1 << 20, MaxIdentities: 2000, QueueSize: 64, HistoryAge: 15 * time.Minute, SubmissionsEnabled: true}
}

type Wire interface {
	Emit(string, ...interface{})
	Join(...string)
	Leave(string)
	Close() error
}
type delivery struct {
	name string
	data any
}
type window struct {
	start time.Time
	count int
}

func (w *window) allow(now time.Time, limit int, interval time.Duration) bool {
	if now.Sub(w.start) >= interval {
		w.start = now
		w.count = 0
	}
	if w.count >= limit {
		return false
	}
	w.count++
	return true
}

type Peer struct {
	wire                       Wire
	out                        chan delivery
	stop                       chan struct{}
	closed                     bool
	kind, room                 string
	ready                      bool
	connectedAt                time.Time
	messages, controls, echoes window
}
type Hub struct {
	mu                   sync.Mutex
	config               Config
	boot                 string
	peers                map[*Peer]bool
	revision             uint64
	lastHuman, lastEvent *time.Time
	metrics              map[string]uint64
	ready                bool
}

func NewHub(c Config) *Hub {
	return &Hub{config: c, boot: randomID(), peers: map[*Peer]bool{}, metrics: map[string]uint64{"connections_total": 0, "disconnections_total": 0, "reconnects": 0, "accepted_events": 0, "rejected_events": 0, "rate_limited": 0, "ack_timeouts": 0, "broadcast_failures": 0, "unexpected_errors": 0, "rejected_connections": 0}, ready: true}
}
func randomID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}
func validRoom(s string) bool {
	for _, r := range Rooms {
		if r == s {
			return true
		}
	}
	return false
}
func (h *Hub) Connect(w Wire) (*Peer, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.ready || len(h.peers) >= h.config.MaxClients {
		h.metrics["rejected_connections"]++
		return nil, fmt.Errorf("capacity unavailable")
	}
	p := &Peer{wire: w, out: make(chan delivery, h.config.QueueSize), stop: make(chan struct{}), kind: "browser", connectedAt: time.Now()}
	h.peers[p] = true
	h.metrics["connections_total"]++
	h.revision++
	h.publishPresence()
	go func() {
		for {
			select {
			case <-p.stop:
				return
			case d := <-p.out:
				w.Emit(d.name, d.data)
			}
		}
	}()
	return p, nil
}
func (h *Hub) Disconnect(p *Peer) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.peers[p] {
		return
	}
	delete(h.peers, p)
	if !p.closed {
		p.closed = true
		close(p.stop)
	}
	h.metrics["disconnections_total"]++
	h.revision++
	h.publishPresence()
}
func (h *Hub) enqueue(p *Peer, name string, data any) {
	if !h.peers[p] || p.closed {
		return
	}
	select {
	case p.out <- delivery{name, data}:
	default:
		h.metrics["broadcast_failures"]++
		p.closed = true
		close(p.stop)
		go p.wire.Close()
	}
}
func (h *Hub) reject(code, message string) Ack {
	h.metrics["rejected_events"]++
	if code == "RATE_LIMITED" {
		h.metrics["rate_limited"]++
	}
	return failure(code, message)
}
func (h *Hub) Handle(p *Peer, event string, r Request) Ack {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.peers[p] || p.closed {
		return failure("DISCONNECTED", "Connection is no longer active")
	}
	now := time.Now()
	if !p.controls.allow(now, 80, 10*time.Second) {
		return h.reject("RATE_LIMITED", "Too many requests")
	}
	if event == "lab:bot:ready" {
		if p.kind != "go-client" {
			return h.reject("FORBIDDEN", "Go client authentication required")
		}
		if !p.ready {
			p.ready = true
			p.room = "developers"
			p.wire.Join(p.room)
			h.revision++
			h.publishPresence()
		}
		return success(map[string]bool{"ready": true})
	}
	if !p.ready {
		return h.reject("NOT_READY", "Complete bootstrap first")
	}
	if event == "lab:probe" {
		return success(map[string]any{"serverTime": now, "presence": h.presence()})
	}
	if p.kind != "browser" {
		return h.reject("FORBIDDEN", "Browser action required")
	}
	switch event {
	case "lab:resync":
		return success(h.snapshot(p, r))
	case "lab:room:join":
		if !validRoom(r.RoomID) {
			return h.reject("INVALID_ROOM", "Choose a predefined room")
		}
		if p.room != r.RoomID {
			if p.room != "" {
				p.wire.Leave(p.room)
			}
			p.room = r.RoomID
			p.wire.Join(p.room)
			h.revision++
			h.publishPresence()
		}
		return success(h.snapshot(p, r))
	default:
		return h.reject("UNKNOWN_EVENT", "Unsupported application event")
	}
}
func (h *Hub) snapshot(p *Peer, r Request) Snapshot {
	s := Snapshot{BootID: h.boot, Presence: h.presence(), Rooms: Rooms, RoomID: p.room, Positions: map[string]uint64{}, History: []Event{}}
	return s
}
func (h *Hub) status() Status {
	state := "ready"
	if !h.ready {
		state = "unavailable"
	} else if !h.config.SubmissionsEnabled {
		state = "degraded"
	}
	s := Status{SchemaVersion: 1, BootID: h.boot, Status: state, GeneratedAt: time.Now(), PresenceRevision: h.revision, LastHumanActivityAt: h.lastHuman, LastEventAt: h.lastEvent, Rooms: map[string]int{}, SubmissionsEnabled: h.config.SubmissionsEnabled}
	for _, room := range Rooms {
		s.Rooms[room] = 0
	}
	for p := range h.peers {
		s.Connections.Total++
		if p.kind == "go-client" {
			s.Connections.GoClient++
			if p.ready {
				s.BotReady = true
			}
		} else {
			s.Connections.Browser++
		}
		if p.room != "" {
			s.Rooms[p.room]++
		}
	}
	return s
}
func (h *Hub) presence() Presence {
	p := Presence{Status: h.status(), Participants: []Participant{}}
	return p
}
func (h *Hub) publishPresence() {
	p := h.presence()
	for q := range h.peers {
		if q.ready {
			h.enqueue(q, "lab:presence", p)
			h.enqueue(q, "lab:bot:status", map[string]bool{"ready": p.BotReady})
		}
	}
}
func (h *Hub) Status() Status { h.mu.Lock(); defer h.mu.Unlock(); return h.status() }
func (h *Hub) Shutdown() {
	h.mu.Lock()
	h.ready = false
	h.revision++
	h.publishPresence()
	h.mu.Unlock()
}
func (h *Hub) Tick(now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for p := range h.peers {
		if !p.ready && now.Sub(p.connectedAt) > 10*time.Second && !p.closed {
			p.closed = true
			close(p.stop)
			go p.wire.Close()
		}
	}
}

// RejectPayload subjects malformed application input to the same connection budget.
func (h *Hub) RejectPayload(p *Peer) Ack {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.peers[p] || p.closed {
		return failure("DISCONNECTED", "Connection is no longer active")
	}
	if !p.controls.allow(time.Now(), 80, 10*time.Second) {
		p.closed = true
		close(p.stop)
		go p.wire.Close()
		return h.reject("RATE_LIMITED", "Too many invalid requests")
	}
	return h.reject("INVALID_PAYLOAD", "Expected a request object with valid fields within 4 KiB")
}
