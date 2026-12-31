package session

import (
	"io"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// fuzzConn is a pausable transport.Conn played by a fuzz target: NextReader returns the
// packets handed to deliver, writes are recorded and never block, and Close ends reads
// and writes with io.EOF.
type fuzzConn struct {
	scriptConn
	in   chan scriptedPacket
	done chan struct{}
	once sync.Once
}

func newFuzzConn() *fuzzConn {
	return &fuzzConn{in: make(chan scriptedPacket), done: make(chan struct{})}
}

func (c *fuzzConn) NextReader() (frame.Type, packet.Type, io.ReadCloser, error) {
	select {
	case <-c.done:
		return 0, 0, nil, io.EOF
	default:
	}
	select {
	case p := <-c.in:
		return p.ft, p.pt, io.NopCloser(strings.NewReader(p.data)), nil
	case <-c.done:
		return 0, 0, nil, io.EOF
	}
}

func (c *fuzzConn) NextWriter(ft frame.Type, pt packet.Type) (io.WriteCloser, error) {
	select {
	case <-c.done:
		return nil, io.EOF
	default:
		return c.scriptConn.NextWriter(ft, pt)
	}
}

func (c *fuzzConn) Close() error {
	c.once.Do(func() { close(c.done) })
	return c.scriptConn.Close()
}

func (c *fuzzConn) Pause() {
	c.mu.Lock()
	c.paused++
	c.mu.Unlock()
}

func (c *fuzzConn) Resume() {}

// deliver hands p to the reader of c, unless c is closed first. A reader that does not
// take it within 5 s fails the test: the session left the connection unread.
func (c *fuzzConn) deliver(t *testing.T, pt packet.Type, data string) {
	t.Helper()
	select {
	case <-c.done:
		return
	default:
	}
	select {
	case c.in <- scriptedPacket{ft: frame.String, pt: pt, data: data}:
	case <-c.done:
	case <-time.After(5 * time.Second):
		t.Fatalf("packet %v left unread on an open connection", pt)
	}
}

// libraryGoroutines returns the goroutines, other than the caller, that run code of
// the engineio packages, and their stacks.
func libraryGoroutines() (int, string) {
	buf := make([]byte, 64<<10)
	for len(buf) == runtime.Stack(buf, true) {
		buf = make([]byte, 2*len(buf))
	}
	buf = buf[:runtime.Stack(buf, true)]
	var n int
	var stacks []string
	for i, g := range strings.Split(string(buf), "\n\n") {
		if i > 0 && strings.Contains(g, "go-socket.io/v2/engineio/") { // the first is the caller
			n++
			stacks = append(stacks, g)
		}
	}
	return n, strings.Join(stacks, "\n\n")
}

// upgradeEnded waits until the upgrade to candidate has switched the session to it and
// closed old, or has failed and closed candidate, or fails the test after 5 s.
func upgradeEnded(t *testing.T, s *Session, old, candidate *fuzzConn) {
	t.Helper()
	for start := time.Now(); time.Since(start) < 5*time.Second; time.Sleep(50 * time.Microsecond) {
		s.upgradeLocker.RLock()
		switched := s.conn == transport.Conn(candidate)
		s.upgradeLocker.RUnlock()
		if candidate.isClosed() || switched && old.isClosed() {
			return
		}
	}
	t.Fatal("the upgrade neither switched nor failed after UPGRADE")
}

// The events of FuzzUpgradeSequence, one per input byte modulo upgradeOps. The
// candidate is the connection of the last upgrade accepted; old is the polling
// connection the session was opened on.
const (
	opAccept           = iota // reserve the upgrade with a 1 min window; when reserved, start it on a new candidate
	opAcceptShort             // the same with a 1 ms window
	opAcceptFails             // reserve, then fail the accept: the reservation is released
	opProbe                   // candidate <- 2probe
	opUpgrade                 // candidate <- 5, then wait until the upgrade has switched or failed
	opCandidateMessage        // candidate <- 4data
	opCandidateClose          // candidate <- 1
	opCandidateNoop           // candidate <- 6
	opCandidateGone           // the candidate's peer closes it
	opOldMessage              // old <- 4data
	opOldClose                // old <- 1
	opOldPong                 // old <- 3
	opOldPing                 // old <- 2: only the server pings, so the session ends
	opOldGone                 // the peer of old closes it
	opWrite                   // the application writes a MESSAGE
	opSessionClose            // the application closes the session
	opWait                    // 2 ms pass
	opUpgradeRacing           // candidate <- 5, and go on at once
	upgradeOps
)

// FuzzUpgradeSequence plays probe, UPGRADE, CLOSE and data packets, upgrade attempts and
// closes by either side, in the order of the input, against a session opened on polling
// whose application reads it all along, then closes the session. The session switches
// at most once (the old connection is paused only right before the switch), every
// connection is closed, the session logs one close record, and no goroutine of the
// library is left. An upgrade that completes the protocol must switch: when the
// candidate of a 1 min window gets `2probe` and then `5`, with no other packet on it and
// no close or drop in between, it is answered with PONG `probe`, the session moves to it
// and closes old, and ends on websocket.
func FuzzUpgradeSequence(f *testing.F) {
	for _, seed := range [][]byte{
		{opAccept, opProbe, opUpgrade, opCandidateMessage, opWrite},            // completed upgrade
		{opAccept, opProbe, opCandidateMessage},                                // aborted: data instead of UPGRADE
		{opAccept, opCandidateMessage, opAccept, opProbe, opUpgrade},           // aborted before the probe, then again
		{opAcceptShort, opWait, opProbe, opUpgrade},                            // expired window
		{opAccept, opAccept, opProbe, opUpgrade, opAccept, opProbe, opUpgrade}, // second upgrades refused
		{opAcceptFails, opAccept, opProbe, opUpgrade},                          // after a failed accept
		{opSessionClose, opAccept, opProbe, opUpgrade},                         // close before
		{opAccept, opProbe, opSessionClose, opUpgrade},                         // close during
		{opAccept, opProbe, opUpgrade, opSessionClose, opCandidateMessage},     // close after
		{opAccept, opProbe, opUpgradeRacing, opSessionClose},                   // close racing the switch
		{opAccept, opProbe, opOldClose, opUpgrade},                             // the client closes during
		{opAccept, opProbe, opUpgrade, opCandidateClose},                       // and after
		{opAccept, opCandidateGone, opAccept, opProbe, opOldGone, opUpgrade},   // peers drop connections
		{opAccept, opProbe, opCandidateNoop, opOldPing},                        // wrong packet, client ping
		{opOldMessage, opAccept, opOldMessage, opProbe, opOldPong, opWrite, opOldMessage, // data interleaved
			opUpgrade, opCandidateMessage, opWrite, opOldMessage, opCandidateMessage},
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) > 64 {
			ops = ops[:64]
		}
		before, _ := libraryGoroutines()
		rec := logtest.NewRecorder()
		old := newFuzzConn()
		conns := []*fuzzConn{old}
		s, err := New(old, "sid1", "polling", transport.ConnParameters{PingInterval: time.Hour, PingTimeout: time.Hour}, slog.New(rec))
		if err != nil {
			t.Fatal(err)
		}
		logged(s, rec)
		if err := s.InitSession(); err != nil {
			t.Fatal(err)
		}
		read := make(chan struct{})
		go func() { // the application's reader
			defer close(read)
			for {
				_, r, err := s.NextReader()
				if err != nil {
					return
				}
				_, _ = io.Copy(io.Discard, r)
				_ = r.Close()
			}
		}()

		var candidate *fuzzConn
		// steps of the candidate's upgrade protocol so far: 1 accepted with a 1 min window,
		// 2 probed; 0 when something else happened to it. open is false once the session may
		// have been closed.
		steps, open, upgraded := 0, true, false
		toCandidate := func(pt packet.Type, data string) {
			if candidate != nil {
				candidate.deliver(t, pt, data)
			}
		}
		for _, op := range ops {
			switch op % upgradeOps {
			case opAccept, opAcceptShort:
				window := time.Minute
				if op%upgradeOps == opAcceptShort {
					window = time.Millisecond
				}
				if s.reserveUpgrade(window) {
					steps = 0
					if window == time.Minute {
						steps = 1
					}
					candidate = newFuzzConn()
					conns = append(conns, candidate)
					s.Upgrade("websocket", candidate)
				}
			case opAcceptFails:
				if s.reserveUpgrade(time.Minute) {
					s.releaseUpgrade()
				}
			case opProbe:
				toCandidate(packet.PING, "probe")
				if steps++; steps != 2 {
					steps = 0
				}
			case opUpgrade:
				toCandidate(packet.UPGRADE, "")
				if candidate != nil {
					upgradeEnded(t, s, old, candidate)
				}
				if steps == 2 && open {
					s.upgradeLocker.RLock()
					switched := s.conn == transport.Conn(candidate)
					s.upgradeLocker.RUnlock()
					if w := candidate.written(); !switched || !old.isClosed() || len(w) == 0 ||
						w[0] != (writtenPacket{ft: frame.String, pt: packet.PONG, data: "probe"}) {
						t.Fatalf("completed upgrade: switched %v, old closed %v, written to the candidate %v",
							switched, old.isClosed(), w)
					}
					upgraded = true
				}
				steps = 0
			case opUpgradeRacing:
				toCandidate(packet.UPGRADE, "")
				steps = 0
			case opCandidateMessage:
				toCandidate(packet.MESSAGE, "data")
				steps = 0
			case opCandidateClose:
				toCandidate(packet.CLOSE, "")
				steps = 0
			case opCandidateNoop:
				toCandidate(packet.NOOP, "")
				steps = 0
			case opCandidateGone:
				if candidate != nil {
					_ = candidate.Close()
				}
				steps = 0
			case opOldMessage:
				old.deliver(t, packet.MESSAGE, "data")
			case opOldClose:
				old.deliver(t, packet.CLOSE, "")
				open = false
			case opOldPong:
				old.deliver(t, packet.PONG, "")
			case opOldPing:
				old.deliver(t, packet.PING, "")
				open = false
			case opOldGone:
				_ = old.Close()
				open = false
			case opWrite:
				if w, err := s.NextWriter(frame.String); err == nil {
					_, _ = w.Write([]byte("data"))
					_ = w.Close()
				}
			case opSessionClose:
				_ = s.Close()
				open = false
			case opWait:
				time.Sleep(2 * time.Millisecond)
			}
		}
		_ = s.Close()

		bound := time.After(5 * time.Second)
		select {
		case <-read:
		case <-bound:
			t.Fatal("the application's reader still blocked after Close")
		}
		pauses := 0
		for i, c := range conns {
			select {
			case <-c.done:
			case <-bound:
				t.Fatalf("connection %d of %d left open (0 is the polling one)", i, len(conns))
			}
			c.mu.Lock()
			pauses += c.paused
			c.mu.Unlock()
		}
		if pauses > 1 {
			t.Fatalf("%d pauses: more than one switch", pauses)
		}
		if s.Transport() == "websocket" && pauses != 1 {
			t.Fatalf("on websocket with %d pauses", pauses)
		}
		if upgraded && s.Transport() != "websocket" {
			t.Fatalf("the completed upgrade ends on %s", s.Transport())
		}
		if got := rec.Wait(t, "engineio: session close"); len(got) != 1 {
			t.Fatalf("%d close records", len(got))
		}
		for {
			n, stacks := libraryGoroutines()
			if n <= before {
				break
			}
			select {
			case <-bound:
				t.Fatalf("%d library goroutines left, %d before:\n%s", n, before, stacks)
			case <-time.After(time.Millisecond):
			}
		}
	})
}
