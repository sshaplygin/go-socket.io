package session

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

func init() {
	internal.Observe = func(s io.Closer, h *internal.SessionHooks, hs internal.Handshake) { s.(*Session).setHooks(h, hs) }
	internal.Open = func(s io.Closer, hs internal.Handshake) error { return s.(*Session).open(hs) }
	internal.Abort = func(s io.Closer, err error) { s.(*Session).abort(err) }
	internal.RequestEnded = func(s io.Closer) { s.(*Session).requestEnded() }
	internal.StartUpgrade = func(c io.Closer, to string) bool {
		s := c.(*Session)
		s.started = s.startUpgrade(to)
		return s.started
	}
	internal.EndUpgrade = func(s io.Closer, err error) { s.(*Session).endUpgrade(err) }
}

// noHooks are the hooks of a session that no server created.
var noHooks = &internal.SessionHooks{
	InitFailed:   func(internal.Handshake, internal.SessionInfo, string, error) {},
	HandshakeEnd: func(internal.Handshake, internal.SessionInfo, string, error) {},
	SessionOpen:  func(ctx context.Context, _ internal.SessionInfo) context.Context { return ctx },
	SessionClose: func(context.Context, internal.SessionInfo, string, error, time.Duration) {},
	UpgradeStart: func(ctx context.Context, _ internal.SessionInfo, _, _ string) context.Context { return ctx },
	UpgradeEnd:   func(context.Context, internal.SessionInfo, string, string, error) {},
	PacketRead:   func(context.Context, internal.SessionInfo, internal.PacketInfo) {},
	PacketWrite:  func(context.Context, internal.SessionInfo, internal.PacketInfo) {},
	PingSent:     func(context.Context, internal.SessionInfo) {},
	PongReceived: func(context.Context, internal.SessionInfo, time.Duration) {},
	Settled:      func() {},
	Log:          slog.New(slog.DiscardHandler),
}

// setHooks gives the session the hooks of its server and hs, the request that opens it. The
// opening is its first step (beginStep); open ends it.
func (s *Session) setHooks(h *internal.SessionHooks, hs internal.Handshake) {
	s.setHandshake(hs.Ctx, hs.Request)
	s.hooks, s.stepping = h, true
	for _, out := range []bool{false, true} { // before the first packet, and with it who gets previews
		if f := s.observed(out); f != nil {
			f.redacts = h.Redact != nil
		}
	}
	s.first = sink{s, s.transport}
	setSink(s.conn, &s.first)
}

func setSink(conn transport.Conn, to *sink) {
	if c, ok := conn.(internal.PacketSource); ok {
		c.SetPacketSink(to)
	}
}

// info returns what identifies the session in a hook now.
func (s *Session) info() internal.SessionInfo { return s.infoOn(s.Transport()) }

func (s *Session) infoOn(transport string) internal.SessionInfo {
	return internal.SessionInfo{SID: s.ID(), Transport: transport, RemoteAddr: internal.Bound(s.handshake.RemoteAddr)}
}

// A step is the opening of the session or an upgrade: a part of its life with a hook at both
// ends. Steps follow one another, and the close of the session is reported after the step in
// progress, so that an observer can count sessions by transport.

// beginStep starts a step once the one before it has ended, or reports false when the session
// is closed by then.
func (s *Session) beginStep() bool {
	s.upgradeLocker.Lock()
	defer s.upgradeLocker.Unlock()
	for s.stepping {
		if s.stepped == nil {
			s.stepped = make(chan struct{})
		}
		stepped := s.stepped
		s.upgradeLocker.Unlock()
		<-stepped
		s.upgradeLocker.Lock()
	}
	s.stepping = !s.closed
	return s.stepping
}

// endStep ends the step in progress and reports a close of the session that came during it. The
// caller does not hold the lock.
func (s *Session) endStep() {
	s.upgradeLocker.Lock()
	s.stepping = false
	if s.stepped != nil {
		close(s.stepped)
		s.stepped = nil
	}
	ended := s.closed && !s.opened.IsZero() && !s.reported
	s.reported = s.reported || ended
	s.upgradeLocker.Unlock()
	if ended {
		s.reportClose()
	}
}

// reportClose calls the SessionClose hook, once in the life of an opened session. The caller does
// not hold the lock.
func (s *Session) reportClose() {
	defer s.settle()
	c := s.cause.Load()
	s.hooks.SessionClose(s.LifetimeContext(), s.info(), c.reason, c.err, s.lasted)
}

// settle tells the server, once, that no SessionClose hook of the session is to come (see
// internal.SessionHooks). Its callers defer it.
func (s *Session) settle() { s.settled.Do(s.hooks.Settled) }

// startUpgrade starts the step of an upgrade to transport to. See internal.StartUpgrade.
func (s *Session) startUpgrade(to string) bool {
	if !s.beginStep() {
		return false
	}
	defer func() {
		if s.up == nil { // a panic of the hook, which net/http can recover
			s.endStep()
		}
	}()
	from := s.Transport()
	ctx := s.hooks.UpgradeStart(s.LifetimeContext(), s.info(), from, to)
	s.up = &upgradeStep{ctx, from, to}
	return true
}

// endUpgrade ends the step of the upgrade, whose failure is err.
func (s *Session) endUpgrade(err error) {
	defer s.endStep()
	up := s.up
	s.up = nil
	s.hooks.UpgradeEnd(up.ctx, s.info(), up.from, up.to, err)
}

// upgradeStep is the started upgrade that is the step in progress, which alone uses it.
type upgradeStep struct {
	ctx      context.Context // of UpgradeStart
	from, to string
}

// The failures of an upgrade that no transport error explains.
var (
	errUpgradeClosed  = errors.New("session closed during the upgrade")
	errUpgradeLeft    = errors.New("session closed before UPGRADE") // internal: conn is still open
	errUpgradePacket  = errors.New("unexpected packet during the upgrade")
	errUpgradeSource  = errors.New("the transport cannot be upgraded from")
	errUpgradeExited  = errors.New("a hook or log handler ended the goroutine of the upgrade")
	errUpgradeExpired = expiredError{}
)

type expiredError struct{}

func (expiredError) Error() string        { return "upgrade timeout" }
func (expiredError) Is(target error) bool { return target == os.ErrDeadlineExceeded }

// flow hands the packets of one direction of the session to its hook, one at a time, in their
// order and without a lock. Packets enter it under the lock that orders them, if there is one;
// the goroutine that has written or read a packet then calls deliver.
//
// One goroutine at a time delivers. A writer of a MESSAGE, and the reader of the session with every
// packet that it reads, wait: their deliver returns when the hook has had the packet, whoever
// called the hook, so no more of their packets wait than the writes in progress and one packet
// that is read. Such a goroutine waits for its turn, delivers up to the last packet that somebody
// waits for and that waited when it came, if the hook has not had it yet, and hands over to the
// next goroutine.
//
// The other packets are loose: the control packets that the session writes, and what an upgrade
// reads from its connection. Their goroutine waits for nobody, because it holds the heartbeat or
// an upgrade, or is a hook that closes the session. Whoever delivers and has no packet of its own
// left calls the hook for at most looseCalls of the loose packets that are first in the queue,
// and never for a packet that another goroutine waits for; if loose packets are still first
// then, a goroutine of the flow goes on with them. So neither the heartbeat nor an upgrade is
// held by more than looseCalls hook calls each time it has a packet, its own included.
type flow struct {
	s       *Session
	out     bool
	redacts bool // the redactor gets every packet; decided when the session opens

	active  atomic.Bool  // somebody observes the packets, as of the last call of observed
	pending atomic.Int32 // len(waiting)

	mu      sync.Mutex // guards the fields below; nothing is called under it
	waiting []flowPacket
	alone   [1]flowPacket // the array of waiting for the first packet
	past    int64         // how many packets the hook has had
	busy    bool          // a goroutine delivers
	// The goroutines that wait, in the order of their packets. true: it delivers now; false: the
	// session is closed.
	turns []chan bool
	ended bool // the session is closed: nobody waits, and the packets that are left are loose
}

// looseCalls is how many loose packets a goroutine delivers before a goroutine of the flow
// takes them.
const looseCalls = 2

type flowPacket struct {
	internal.PacketInfo
	transport string
	payload   []byte // only for the redactor
	waited    bool   // a goroutine waits until the hook has had it; false: it is loose
}

// observed returns the flow of the packets that the session writes or reads, or nil when nothing
// observes them. It can call the log handler, so the caller holds no lock and no writer of the
// connection.
func (s *Session) observed(out bool) *flow {
	at, always := &s.in, s.hooks.ReadsPackets
	if out {
		at, always = &s.out, s.hooks.WritesPackets
	}
	f := at.Load()
	on := always || f != nil && f.redacts || s.hooks.Log.Enabled(s.LifetimeContext(), logger.LevelTrace)
	if on && f == nil {
		f = &flow{s: s, out: out}
		if !at.CompareAndSwap(nil, f) {
			f = at.Load()
		}
	}
	if f != nil && on != f.active.Load() {
		f.active.Store(on)
	}
	if !on {
		return nil
	}
	return f
}

// add queues a packet. data stays as it is, or is borrowed until add returns. waited tells that
// the caller, or the writer of the packet, calls deliver(true) after it.
func (f *flow) add(transport string, ft frame.Type, pt packet.Type, data []byte, borrowed, waited bool) {
	p := flowPacket{PacketInfo: internal.PacketInfo{Type: pt, Frame: ft, Bytes: len(data)}, transport: transport, waited: waited}
	if f.redacts {
		p.payload = data
		if borrowed {
			p.payload = bytes.Clone(data)
		}
	}
	f.addPacket(p)
}

func (f *flow) addPacket(p flowPacket) {
	f.mu.Lock()
	if len(f.waiting) == 0 {
		f.waiting = f.alone[:0]
	}
	f.waiting = append(f.waiting, p)
	f.pending.Add(1)
	f.mu.Unlock()
}

// deliver calls the hook for packets that wait. wait tells that the caller has added packets that
// it waits for; another caller has added loose ones only.
func (f *flow) deliver(wait bool) {
	if f == nil || f.pending.Load() == 0 {
		return
	}
	f.mu.Lock()
	var upTo int64
	for i := len(f.waiting) - 1; wait && i >= 0; i-- {
		if f.waiting[i].waited {
			upTo = f.past + int64(i) + 1
			break
		}
	}
	if f.busy {
		if upTo == 0 || f.ended {
			f.mu.Unlock()
			return
		}
		turn := make(chan bool, 1)
		f.turns = append(f.turns, turn)
		f.mu.Unlock()
		if !<-turn {
			return
		}
		f.mu.Lock()
	}
	f.busy = true
	f.run(upTo, looseCalls)
}

// run delivers the packets up to upTo and then at most loose of the loose ones that follow. The
// caller has locked mu and has the delivery; run gives both away.
func (f *flow) run(upTo int64, loose int) {
	for len(f.waiting) > 0 {
		if f.past >= upTo {
			if !f.ended && (len(f.turns) > 0 || f.waiting[0].waited) {
				break // the goroutine that waits for it delivers it
			}
			if loose == 0 {
				f.mu.Unlock()
				go f.rest()
				return
			}
			loose--
		}
		p := f.waiting[0]
		f.mu.Unlock()
		f.call(p)
	}
	f.leave()
}

// rest takes the delivery from a goroutine that has made its calls for loose packets. No other
// goroutine waits for it, so it has no bound.
func (f *flow) rest() {
	f.mu.Lock()
	f.run(0, -1)
}

// leave ends the delivery of a goroutine, or gives it to the next one, and unlocks mu.
func (f *flow) leave() {
	f.busy = len(f.turns) > 0
	if f.busy {
		f.turns[0] <- true
		f.turns = f.turns[1:]
	}
	f.mu.Unlock()
}

// call calls the redactor and the hook for p, the first packet that waits, and locks mu. A panic of
// either is that of the caller: the hook does not get p, and the packets after it wait for the next
// goroutine.
func (f *flow) call(p flowPacket) {
	returned := false
	defer func() {
		f.mu.Lock()
		f.waiting[0], f.alone[0] = flowPacket{}, flowPacket{} // keep no payload
		f.waiting = f.waiting[1:]
		if len(f.waiting) == 0 {
			f.waiting = nil // nor a long batch
		}
		f.past++
		f.pending.Add(-1)
		if !returned {
			f.leave()
		}
	}()
	h, hook := f.s.hooks, f.s.hooks.PacketRead
	if f.out {
		hook = h.PacketWrite
	}
	if f.redacts {
		preview := h.Redact(f.s.ID(), f.out, p.PacketInfo, p.payload)
		n := min(len(preview), h.PreviewBytes)
		p.Preview = preview[:n:n]
	}
	hook(f.s.LifetimeContext(), f.s.infoOn(p.transport), p.PacketInfo)
	returned = true
}

// end releases the goroutines that wait: the session is closed, and what closes it can be a hook
// that one of them waits for.
func (f *flow) end() {
	if f == nil {
		return
	}
	f.mu.Lock()
	f.ended = true
	for _, turn := range f.turns {
		turn <- false
	}
	f.turns = nil
	f.mu.Unlock()
}

// sink is the internal.PacketSink of a connection of the session.
type sink struct {
	s         *Session
	transport string
}

func (k *sink) Wrote(ft frame.Type, pt packet.Type, data []byte, borrowed bool) {
	if f := k.s.out.Load(); f != nil && f.active.Load() {
		f.add(k.transport, ft, pt, data, borrowed, pt == packet.MESSAGE)
	}
}

func (k *sink) WroteNoop() {
	if f := k.s.out.Load(); f != nil && f.active.Load() {
		f.add(k.transport, frame.String, packet.NOOP, nil, false, true)
	}
}

func (k *sink) Wait() { k.s.out.Load().deliver(true) }

func (k *sink) Later() {
	if f := k.s.out.Load(); f != nil && f.pending.Load() > 0 {
		go f.deliver(true)
	}
}

// received reports the packet of r, read from a connection of the named transport, and returns
// its reader. The connections of this module know the payload of a packet; that of another one is
// read here. wait is true for the reader of the session, which returns when the hook has had the
// packet, whatever its type: so a client cannot send packets faster than the hook takes them. It
// is false for an upgrade, which reads two packets and waits for nobody.
func (s *Session) received(transport string, ft frame.Type, pt packet.Type, r io.ReadCloser, wait bool) io.ReadCloser {
	f := s.observed(false)
	if f == nil {
		return r
	}
	var data []byte
	if p, ok := r.(interface{ PacketData() []byte }); ok {
		data = p.PacketData()
	} else {
		var err error
		data, err = io.ReadAll(r)
		r = &readPacket{bytes.NewReader(data), err, r}
	}
	f.add(transport, ft, pt, data, false, wait)
	f.deliver(wait)
	return r
}

// readPacket reads a packet that has been read from Closer, up to the error err.
type readPacket struct {
	data *bytes.Reader
	err  error
	io.Closer
}

func (r *readPacket) Read(p []byte) (int, error) {
	n, err := r.data.Read(p)
	if err == io.EOF && r.err != nil {
		err = r.err
	}
	return n, err
}

// writer returns a writer of conn, a connection of the named transport. For a connection that is no
// internal.PacketSource the writer adds the packet to the flow.
func (s *Session) writer(conn transport.Conn, transport string, ft frame.Type, pt packet.Type) (io.WriteCloser, error) {
	f := s.observed(true)
	w, err := conn.NextWriter(ft, pt)
	if _, ok := conn.(internal.PacketSource); ok || f == nil || err != nil {
		return w, err
	}
	return &packetCopy{WriteCloser: w, f: f, transport: transport, info: internal.PacketInfo{Type: pt, Frame: ft}}, nil
}

type packetCopy struct {
	io.WriteCloser
	f         *flow
	transport string
	info      internal.PacketInfo
	payload   []byte
	closed    bool
}

func (w *packetCopy) Write(p []byte) (int, error) {
	n, err := w.WriteCloser.Write(p)
	w.info.Bytes += n
	if w.f.redacts {
		w.payload = append(w.payload, p[:n]...)
	}
	return n, err
}

func (w *packetCopy) Close() error {
	err := w.WriteCloser.Close()
	if !w.closed && (err == nil || !w.f.s.rejected(err)) {
		w.f.addPacket(flowPacket{PacketInfo: w.info, transport: w.transport, payload: w.payload, waited: w.info.Type == packet.MESSAGE})
	}
	w.closed = true
	return err
}
