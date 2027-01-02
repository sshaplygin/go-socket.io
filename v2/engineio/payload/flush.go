package payload

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

// noopBody is the body that answers a poll while the payload is paused: one NOOP packet.
var noopBody = []byte{packet.NOOP.StringByte()}

// flush is the state of one FlushOut call. Each NextWriter takes a ticket from the
// FlushOut that is waiting; open counts the tickets not yet returned by Close.
type flush struct {
	open int           // guarded by queue.mu
	gone error         // guarded by queue.mu; set once FlushOut takes no more packets: the error of a later Close
	wake chan struct{} // capacity 1; a writer returned its ticket
}

// queued is a finished packet that waits for a FlushOut to write it.
type queued struct {
	pkt      Packet
	done     chan error // capacity 1; receives the result of the write
	borrowed bool       // the caller can change pkt.Data once it has the result
}

type queue struct {
	mu    sync.Mutex
	items []*queued
}

type packetWriter struct {
	p      *Payload
	f      *flush
	pkt    Packet
	buf    bytes.Buffer
	closed bool
}

func (p *Payload) nextWriter(ft frame.Type, pt packet.Type) (io.WriteCloser, error) {
	f, err := p.getFlush()
	if err != nil {
		return nil, err
	}
	return &packetWriter{p: p, f: f, pkt: Packet{Frame: ft, Type: pt}}, nil
}

func (w *packetWriter) Write(b []byte) (int, error) {
	return w.buf.Write(b)
}

// Close hands the packet to the FlushOut that issued the writer and returns once
// that FlushOut wrote it, or failed.
func (w *packetWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	w.pkt.Data = w.buf.Bytes()
	return w.p.submit(w.f, w.pkt)
}

// getFlush waits for a FlushOut that accepts one more packet.
func (p *Payload) getFlush() (*flush, error) {
	select {
	case <-p.close:
		return nil, p.load()
	default:
	}

	if ok := p.pauser.Working(); !ok {
		return nil, newOpError("payload", errPaused)
	}
	p.pauser.Done()

	p.waiting.Add(1)
	defer p.waiting.Add(-1)
	for {
		after, ok := p.writeTimeout()
		if !ok {
			return nil, p.Store("write", errTimeout)
		}
		select {
		case <-p.close:
			return nil, p.load()
		case <-p.pauser.PausedTrigger():
			return nil, newOpError("payload", errPaused)
		case <-after:
			continue
		case f := <-p.writerChan:
			return f, nil
		}
	}
}

// submit queues pkt for the FlushOut that issued the ticket f and waits for its write.
func (p *Payload) submit(f *flush, pkt Packet) error {
	if err := validate(pkt); err != nil {
		if gone := p.enqueue(f); gone != nil {
			return gone
		}
		return err
	}
	item := &queued{pkt: pkt, done: make(chan error, 1)}
	if err := p.enqueue(f, item); err != nil {
		return err
	}
	_, err := p.wait(item, nil)
	return err
}

// enqueue returns the ticket f and queues items, next to each other, for the FlushOut that
// issued it. It returns the failure of that FlushOut, and queues nothing, when it has ended.
func (p *Payload) enqueue(f *flush, items ...*queued) error {
	p.queue.mu.Lock()
	f.open--
	gone := f.gone
	if gone == nil {
		p.queue.items = append(p.queue.items, items...)
	}
	p.queue.mu.Unlock()

	select {
	case f.wake <- struct{}{}:
	default:
	}
	return gone
}

// wait returns the result of the write of item, or the failure of the payload when it closed
// before. It reports stopped, without a result, when paused is closed first; nil never is.
func (p *Payload) wait(item *queued, paused <-chan struct{}) (stopped bool, err error) {
	select {
	case err := <-item.done:
		return false, err
	case <-p.close:
		err = p.load()
	case <-paused:
		stopped = true
	}
	select {
	case err := <-item.done:
		return false, err
	default:
		return stopped, err
	}
}

// WriteBatch writes several packets with one call: it waits for a FlushOut as NextWriter
// does, then calls take once and hands it the packets that take returns, so that they share
// its body. It returns once they are written. take must not block, because the poll waits for
// it, and may return no packets. Their Data must not change until WriteBatch returns; then
// nothing reads it any more, whatever the result.
//
// The packets are written in order, with no packet of another writer between two of them.
// Those that do not fit the write limit, which must not change meanwhile, go out with the
// next FlushOut calls.
//
// WriteBatch returns the number n of packets written. When n is less than the number that
// take returned, err is not nil: it is the error that the writer of the packet n would have
// returned, and this call writes neither that packet nor a later one, with two exceptions. The
// peer can have received a part of a body whose write failed. When the payload closes while a
// body is being written, WriteBatch does not wait for the result, as the writer does not: the
// packets of that body are not counted, and the peer can receive them. If take was not
// called, n is 0 and err is the error of NextWriter.
//
// A packet that is invalid or larger than the write limit alone does not close the payload:
// the packets before it are written, and the caller can go on with those after it. After
// Pause, n and an error that is Temporary tell the caller which packets another connection
// has to carry.
func (p *Payload) WriteBatch(take func() []Packet) (n int, err error) {
	f, err := p.getFlush()
	if err != nil {
		return 0, err
	}
	packets, unfit := p.encodable(p.call(f, take))
	items := make([]*queued, len(packets))
	for i, pkt := range packets {
		items[i] = &queued{pkt: pkt, done: make(chan error, 1), borrowed: true}
	}
	if err := p.enqueue(f, items...); err != nil {
		return 0, err
	}
	for n, item := range items {
		stopped, err := p.wait(item, p.pauser.PausedTrigger())
		if stopped {
			if p.withdraw(items[n:]) {
				return n, newOpError("payload", errPaused)
			}
			_, err = p.wait(item, nil) // a FlushOut after Resume has taken it
		}
		if err != nil {
			p.release(items[n:])
			return n, err
		}
	}
	return len(items), unfit
}

// call returns what take returns. When take panics instead, it returns the ticket f, for which
// the FlushOut would wait forever.
func (p *Payload) call(f *flush, take func() []Packet) []Packet {
	returned := false
	defer func() {
		if !returned {
			_ = p.enqueue(f)
		}
	}()
	packets := take()
	returned = true
	return packets
}

// encodable returns the packets before the first one that no body can carry, and the error of
// that one.
func (p *Payload) encodable(packets []Packet) ([]Packet, error) {
	limit := int(p.writeLimit.Load())
	for i := range packets {
		if _, _, err := measure(packets[i:i+1], limit); errors.Is(err, ErrTooLarge) {
			return packets[:i], newOpError("write", ErrTooLarge)
		} else if err != nil {
			return packets[:i], ErrInvalidPayload
		}
	}
	return packets, nil
}

// withdraw removes items, the last ones of a batch, from the queue unless a FlushOut has taken
// the first of them, and reports whether it did. Items queued together stay next to each other,
// and a FlushOut takes from the front, so the others are there when the first one is.
func (p *Payload) withdraw(items []*queued) bool {
	if len(items) == 0 {
		return false
	}
	p.queue.mu.Lock()
	defer p.queue.mu.Unlock()
	i := slices.Index(p.queue.items, items[0])
	if i < 0 {
		return false
	}
	p.queue.items = slices.Delete(p.queue.items, i, i+len(items))
	return true
}

// release takes back the Data of items, the last ones of a batch: it withdraws those that are
// still queued. The body of a packet that a FlushOut has taken is encoded before the queue is
// unlocked, so nothing reads the Data of any of them afterwards.
func (p *Payload) release(items []*queued) {
	for len(items) > 0 && !p.withdraw(items) {
		items = items[1:]
	}
}

// FlushOut is FlushOutContext with a context that is never cancelled.
func (p *Payload) FlushOut(w io.Writer) error {
	return p.FlushOutContext(context.Background(), w)
}

// FlushOutContext writes the queued packets to w as one polling body and returns when
// the write ended.
//
// A FlushOut called while another one waits for packets returns an error
// that matches ErrOverlap:
// one poll waits at a time. The wait ends when the body is handed to w, so a
// FlushOut called from then on is admitted, although the earlier call has not
// returned. A peer can have read the whole body, and can send its next poll,
// before the Write of w returns. Two bodies written at the same time go to
// different writers; a peer that polls again only after it has read a body
// receives the bodies in order.
//
// It waits for NextWriter to hand over a packet, then takes the other packets
// that writers are handing over at that moment, as many as fit the write limit;
// a packet that does not fit stays queued for the next FlushOut. A packet larger
// than the write limit alone is dropped and its Close returns ErrTooLarge.
//
// If Close called when Flushout, it return io.EOF.
// If Pause called when Flushout, it flushs out a NOOP message and return nil.
// If the deadline set by SetWriteDeadline passes before the body is handed to w, it
// returns an error that matches os.ErrDeadlineExceeded and writes nothing. The writers
// it accepted fail with the same error, and as their packets are lost, the payload closes.
// If ctx is cancelled before the body is handed to w, the poll has lost its peer: the
// payload fails as with Fail, and FlushOutContext and the writers it accepted return that
// failure, which does not match context.Canceled.
// If the deadline of ctx passes, or ctx is cancelled during an upgrade (SetUpgrading), while
// no packet is queued, it flushes out a NOOP message, so that the peer polls again, and
// returns the result of that write.
// If write error while FlushOut, it returns write error and closes the payload, unless the
// body held only NOOPs, whose loss does not matter.
func (p *Payload) FlushOutContext(ctx context.Context, w io.Writer) error {
	return p.flushOut(ctx, w, false, nil)
}

// flushOut is FlushOutContext, or internal.FlushOpen when opens is true, or internal.FlushPoll
// when closed is not nil: a payload that had closed before this call returns closed in place of
// its own error.
func (p *Payload) flushOut(ctx context.Context, w io.Writer, opens bool, closed error) error {
	noop := false
	defer func() {
		if noop && p.sink != nil { // the pauser does not wait for the hook
			p.sink.Wait()
		}
	}()
	return p.answer(ctx, w, opens, closed, &noop)
}

// answer does the work of flushOut and sets noop when it writes a NOOP of its own.
func (p *Payload) answer(ctx context.Context, w io.Writer, opens bool, closed error, noop *bool) error {
	select {
	case <-p.close:
		if closed != nil {
			return newOpError("write", closed)
		}
		return p.load()
	default:
	}

	if !atomic.CompareAndSwapInt32(&p.flushing, 0, 1) {
		return newOpError("write", ErrOverlap)
	}
	waits := true
	admitNext := func() { // idempotent: a second store would clear the guard of the next FlushOut
		if waits {
			waits = false
			atomic.StoreInt32(&p.flushing, 0)
		}
	}
	defer admitNext()

	if ok := p.pauser.Working(); !ok {
		admitNext()
		return p.writeNoop(w, noop)
	}
	defer p.pauser.Done()

	f := &flush{wake: make(chan struct{}, 1)}
	defer func() {
		p.queue.mu.Lock()
		if f.gone == nil {
			f.gone = errDetached
			if p.Closed() {
				f.gone = p.load() // why the payload ended, as its other writers report
			}
		}
		p.queue.mu.Unlock()
	}()

	for {
		paused, err := p.collect(ctx, f)
		if err != nil {
			return err
		}
		if paused && opens {
			return newOpError("write", errNotOpened)
		}
		if paused {
			admitNext()
			return p.writeNoop(w, noop)
		}

		items, body := p.take()
		if body == nil {
			continue
		}
		admitNext()
		err = p.writeBody(w, items, body)
		if p.sink != nil && p.Closed() { // the writers have not waited for the write
			p.sink.Later()
		}
		return err
	}
}

// writeBody writes body, which holds items, and gives their writers the result.
func (p *Payload) writeBody(w io.Writer, items []*queued, body []byte) error {
	_, err := w.Write(body)
	if err != nil && noopsOnly(items) {
		for _, item := range items {
			item.done <- nil
		}
		return newOpError("write", err)
	}
	if err != nil {
		// Not retried: a net.Error, such as an expired deadline, reports Temporary.
		err = p.Store("write", fmt.Errorf("%w", err)) // stored before the writers see it
	}
	for _, item := range items {
		item.done <- err
	}
	if err != nil {
		_ = p.Fail("write", err) // the batch is lost: wake the writers and the reader with err
	}
	return err
}

// writeNoop writes the body that answers a poll without packets, and sets noop.
func (p *Payload) writeNoop(w io.Writer, noop *bool) error {
	*noop = true
	if p.sink != nil {
		p.sink.WroteNoop()
	}
	_, err := w.Write(noopBody)
	return err
}

// collect waits until packets are queued and every ticket it handed out came back.
// It reports paused when the payload paused, or ctx ended without failing the payload, before
// any packet arrived.
func (p *Payload) collect(ctx context.Context, f *flush) (paused bool, err error) {
	done := ctx.Done()
	for {
		// A writer can return its ticket after the payload closed: its packet has failed.
		if p.Closed() {
			return false, p.load()
		}
		p.queue.mu.Lock()
		queued, open, noops := len(p.queue.items), f.open, noopsOnly(p.queue.items)
		p.queue.mu.Unlock()

		if err := ctx.Err(); err != nil {
			cancelled := !errors.Is(err, context.DeadlineExceeded)
			if cancelled && (p.upgrading.Load() == 0 || !noops) {
				return false, p.expire(f, errPollCancelled)
			}
			if queued+open == 0 {
				return true, nil
			}
			done = nil // wait for the writers that hold a ticket
		}

		after, ok := p.writeTimeout()
		if !ok {
			return false, p.expire(f, errTimeout)
		}

		switch {
		case open > 0: // wait for the writers that took a ticket
			select {
			case <-p.close:
				return false, p.load()
			case <-done:
			case <-after:
			case <-f.wake:
			}

		case queued == 0: // wait for a first writer
			select {
			case <-p.close:
				return false, p.load()
			case <-done:
			case <-after:
			case <-p.pauser.PausingTrigger():
				return true, nil
			case p.writerChan <- f:
				p.addTicket(f)
			}

		default: // take the writers that are already waiting, without waiting for more
			select {
			case p.writerChan <- f:
				p.addTicket(f)
			default:
				return false, nil
			}
		}
	}
}

// noopsOnly reports whether items holds no packet other than NOOP.
func noopsOnly(items []*queued) bool {
	for _, item := range items {
		if item.pkt.Type != packet.NOOP {
			return false
		}
	}
	return true
}

// expire ends the FlushOut of f with cause, a passed write deadline or a cancelled poll,
// and returns the failure of the payload. The queued packets and those of the writers that
// still hold a ticket fail with it: no other FlushOut may come to take them. The loss of a
// packet closes the payload, as a failed write of a body does, and so does a cancelled poll.
func (p *Payload) expire(f *flush, cause error) error {
	err := p.Store("write", cause)

	p.queue.mu.Lock()
	f.gone = err
	items := p.queue.items
	p.queue.items = nil
	lost := cause == errPollCancelled || len(items) > 0 || f.open > 0
	p.queue.mu.Unlock()

	for _, item := range items {
		item.done <- err
	}
	if lost {
		_ = p.Fail("write", err)
	}
	return err
}

func (p *Payload) addTicket(f *flush) {
	p.queue.mu.Lock()
	f.open++
	p.queue.mu.Unlock()
}

// take removes the longest prefix of the queue that fits the write limit and
// returns it with its body. A first packet that cannot fit is dropped, its
// writer gets the error and take returns a nil body, as it does for an empty queue. Nothing
// reads the Data of the packets once take has returned.
func (p *Payload) take() ([]*queued, []byte) {
	p.queue.mu.Lock()
	defer p.queue.mu.Unlock()
	if len(p.queue.items) == 0 { // a batch took its packets back when the payload closed
		return nil, nil
	}

	packets := make([]Packet, len(p.queue.items))
	for i, item := range p.queue.items {
		packets[i] = item.pkt
	}
	body, n, err := EncodeBatch(packets, int(p.writeLimit.Load()))
	if err != nil {
		first := p.queue.items[0]
		p.queue.items = append([]*queued(nil), p.queue.items[1:]...)
		first.done <- newOpError("write", err)
		return nil, nil
	}
	items := p.queue.items[:n:n]
	p.queue.items = append([]*queued(nil), p.queue.items[n:]...)
	if p.sink != nil {
		for _, item := range items {
			p.sink.Wrote(item.pkt.Frame, item.pkt.Type, item.pkt.Data, item.borrowed)
		}
	}
	return items, body
}
