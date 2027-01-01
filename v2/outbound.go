package socketio

import (
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

const (
	// pollingBody bounds the messages of one polling response: what a Go polling client
	// reads by default, less 1 KiB for the control packets that can share the response.
	pollingBody = payload.DefaultMaxPayload - 1<<10

	// controlBytes bounds a packet that the server sends on its own, without the name of
	// its namespace.
	controlBytes = 8 << 10
)

// group is one encoded message: the envelope and its attachments, written together.
type group struct {
	text        []byte
	attachments [][]byte
	size        int // bytes that count towards Options.OutboundQueueBytes

	volatile bool // dropped when it cannot be written at once (outbound.push)

	// Of an EVENT of the application, for the observers: the length of the arguments, which end
	// text, and the acknowledgement ID. Both are zero for any other packet.
	args int
	id   *uint64
}

// encodeGroup encodes p. The result shares no memory with p.
func encodeGroup(p parser.Packet, limits parser.Limits) (group, error) {
	text, attachments, err := parser.Encode(p, limits)
	if err != nil {
		return group{}, limitError(err)
	}
	g := group{text: text, attachments: attachments, size: len(text)}
	for _, b := range attachments {
		g.size += len(b)
	}
	return g, nil
}

// encodeControl encodes a packet that the server sends on its own. Options.MaxEventBytes
// limits events and does not apply to it.
func encodeControl(t parser.Type, nsp string, data []byte) group {
	// No error: the parser accepted nsp in the CONNECT of the client.
	g, _ := encodeGroup(parser.Packet{Type: t, Namespace: nsp, Data: data},
		parser.Limits{MaxEventBytes: controlBytes + len(nsp)})
	return g
}

// fits returns ErrMessageTooLarge when a message of g is larger than limit, which a
// websocket transport refuses to write. The type byte of the envelope counts; an attachment
// has none.
func (g *group) fits(limit int) error {
	if len(g.text) >= limit {
		return fmt.Errorf("%w: an envelope of %d bytes and its type byte pass the %d bytes of Engine.MaxPayload",
			ErrMessageTooLarge, len(g.text), limit)
	}
	for _, b := range g.attachments {
		if len(b) > limit {
			return fmt.Errorf("%w: an attachment of %d bytes passes the %d bytes of Engine.MaxPayload",
				ErrMessageTooLarge, len(b), limit)
		}
	}
	return nil
}

// limitError adds the sentinel of this package to a limit error of the parser.
func limitError(err error) error {
	switch {
	case errors.Is(err, parser.ErrTooLarge):
		return fmt.Errorf("%w: %w", ErrMessageTooLarge, err)
	case errors.Is(err, parser.ErrTooManyAttachments):
		return fmt.Errorf("%w: %w", ErrTooManyAttachments, err)
	}
	return err
}

// polled returns the bytes of g in a polling response: a type byte for each message,
// base64 for the attachments and a separator before each of them.
func (g *group) polled() int {
	n := 1 + len(g.text)
	for _, b := range g.attachments {
		n += 2 + base64.StdEncoding.EncodedLen(len(b))
	}
	return n
}

// messages returns the messages of groups: each envelope is followed by its attachments.
func messages(groups []group) []payload.Packet {
	n := len(groups)
	for i := range groups {
		n += len(groups[i].attachments)
	}
	ps := make([]payload.Packet, 0, n)
	for _, g := range groups {
		ps = append(ps, payload.Packet{Frame: frame.String, Type: packet.MESSAGE, Data: g.text})
		for _, b := range g.attachments {
			ps = append(ps, payload.Packet{Frame: frame.Binary, Type: packet.MESSAGE, Data: b})
		}
	}
	return ps
}

// outbound is the bounded queue of the message groups of one session. A group counts
// towards the budget of groups from its push until the writer takes it, and towards that of
// bytes until it is written (fits). A CONNECT task reserves budget for its answer and for the
// packets that wait behind it, and settle turns that into groups, so neither can exceed a
// budget.
//
// The queue is open, then sealed, finished and closed, or closed directly. Sealed, it takes no
// group of a sender, and settle still queues a DISCONNECT; finished, it takes nothing more, and
// the queued groups are still written; closed, it has discarded them. A push that exceeds a
// budget closes the queue itself, so one sender alone sees ErrWriteBufferFull, however many
// meet the full queue.
//
// The senders push. One goroutine, the writer of the session, calls wait, take and done.
// mu is the innermost lock (session).
type outbound struct {
	maxGroups, maxBytes int
	wake                chan struct{} // holds a token when the writer has to look again

	mu       sync.Mutex
	groups   []group // queued and not taken
	count    int     // groups queued or being written
	kept     int     // groups reserved
	bytes    int     // of all these groups
	sealed   bool
	finished bool
	closed   bool

	added   uint64 // groups queued since the start
	written uint64 // of these, in the same order
	flushes []flush
}

// flush is a call of Socket.Flush that waits until the first position groups of the queue are
// written.
type flush struct {
	position uint64
	written  chan struct{} // closed then
}

func newOutbound(maxGroups, maxBytes int) *outbound {
	return &outbound{maxGroups: maxGroups, maxBytes: maxBytes, wake: make(chan struct{}, 1)}
}

func (q *outbound) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// push queues g. It returns ErrSocketClosed when the queue is sealed or closed, and
// ErrWriteBufferFull when g exceeds a budget, which closes the queue: the caller then ends
// the session, after it has released the lock of its socket.
//
// A volatile g is queued only when no group is queued or being written, else push returns
// ErrVolatileDropped. So it does when g does not fit beside the reservations, or in the queue at
// all: a volatile group never closes the queue.
func (q *outbound) push(g group) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if g.volatile && !q.sealed && !q.closed && (q.count > 0 || !q.fits(g.size)) {
		return ErrVolatileDropped
	}
	err := q.admit(g.size)
	if err == nil {
		q.add(g)
	}
	return err
}

// reserve takes the budget of one group of size bytes, which settle returns. Its errors are
// those of push.
func (q *outbound) reserve(size int) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	err := q.admit(size)
	if err == nil {
		q.kept++
		q.bytes += size
	}
	return err
}

// admit checks a group of size bytes against the budgets; mu is held.
func (q *outbound) admit(size int) error {
	if q.sealed || q.closed {
		return ErrSocketClosed
	}
	if !q.fits(size) {
		q.discard()
		return ErrWriteBufferFull
	}
	return nil
}

// fits reports whether a group of size bytes is within the budgets; mu is held. The groups
// being written count with their bytes only: the client can have read them, and what it sends
// then can need room in the queue, before the writer calls done.
func (q *outbound) fits(size int) bool {
	return len(q.groups)+q.kept < q.maxGroups && size <= q.maxBytes-q.bytes
}

// settle returns the budget of kept reserved groups of size bytes and queues groups behind
// everything accepted before them: those the budget was reserved for, or a DISCONNECT, which
// passes a full queue: it is small, and there is at most one for each CONNECT ack. A finished
// or closed queue drops them.
func (q *outbound) settle(kept, size int, groups ...group) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.kept -= kept
	q.bytes -= size
	if q.finished || q.closed {
		return
	}
	for _, g := range groups {
		q.add(g)
	}
}

// add queues g; mu is held.
func (q *outbound) add(g group) {
	q.count++
	q.added++
	q.bytes += g.size
	q.groups = append(q.groups, g)
	q.signal()
}

// wait waits until a group is queued. It returns false once the queue is closed, or finished
// with every group written.
func (q *outbound) wait() bool {
	for {
		q.mu.Lock()
		queued, ended := len(q.groups) > 0, q.finished || q.closed
		q.mu.Unlock()
		if queued || ended {
			return queued
		}
		<-q.wake
	}
}

// take returns the first queued group and with it the groups after it while the polling
// body of all stays within limit; none when the queue was closed since wait. The result is a
// copy: a writer that is held in a write would otherwise keep, with an array of the queue,
// messages that the queue has discarded.
func (q *outbound) take(limit int) []group {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.groups) == 0 {
		return nil
	}
	n, body := 1, q.groups[0].polled()
	for ; n < len(q.groups); n++ {
		if body += 1 + q.groups[n].polled(); body > limit {
			break
		}
	}
	groups := slices.Clone(q.groups[:n])
	clear(q.groups[:n]) // the array stays with the queue
	q.groups = q.groups[n:]
	return groups
}

// done returns the budget of groups, which take returned, and tells the calls of flush when
// they are written. After a failed write the session ends, and with it these calls.
func (q *outbound) done(groups []group, written bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i := range groups {
		q.count--
		q.bytes -= groups[i].size
	}
	if !written {
		return
	}
	q.written += uint64(len(groups))
	n := 0
	for ; n < len(q.flushes) && q.flushes[n].position <= q.written; n++ {
		close(q.flushes[n].written)
	}
	q.flushes = slices.Delete(q.flushes, 0, n)
}

// flush closes written once every group queued so far is written. A closed queue never does:
// whoever closed it ends the socket that waits.
func (q *outbound) flush(written chan struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	switch {
	case q.closed:
	case q.written == q.added:
		close(written)
	default:
		q.flushes = append(q.flushes, flush{q.added, written})
	}
}

// unflush forgets a call of flush that no longer waits.
func (q *outbound) unflush(written chan struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.flushes = slices.DeleteFunc(q.flushes, func(f flush) bool { return f.written == written })
}

// seal stops the queue for the groups of the senders.
func (q *outbound) seal() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.sealed = true
}

// finish stops the sealed queue for every group and reports whether nothing is queued or
// being written.
func (q *outbound) finish() (drained bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.finished = true
	q.signal()
	return q.count == 0
}

// unsent reports whether a queue that nobody has closed holds a group or has one being
// written.
func (q *outbound) unsent() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return !q.closed && q.count > 0
}

// close discards what is queued.
func (q *outbound) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.discard()
}

// discard closes the queue; mu is held. The groups being written keep their bytes until
// done.
func (q *outbound) discard() {
	for i := range q.groups {
		q.count--
		q.bytes -= q.groups[i].size
	}
	q.groups, q.flushes = nil, nil
	q.closed = true
	q.signal()
}
