// Package sio holds what the Go client uses of package socketio without exporting it: the
// outbound queue, the encoding of a message, the conventions of the descriptors and the names.
// Package socketio sets every variable before a package that imports it starts.
package sio

import (
	"context"

	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Group is one encoded message: an envelope and its attachments, written together. Only Encode
// makes one. It never changes and shares no memory with the packet.
type Group interface {
	// Size returns the bytes that count towards the budget of a Queue.
	Size() int
	// Messages returns the Engine.IO messages in the order in which they are written.
	Messages() []payload.Packet
}

// Queue is the bounded queue of the groups of one session. A group counts towards the budget of
// groups from Push until Take, and towards that of bytes until Done: the peer can have read and
// answered a group that is being written, and what follows its answer finds no place taken by
// that group. A reservation counts towards both from Hold until Settle.
//
// The queue is open, then sealed, finished and closed, or closed directly. The methods can be
// called concurrently and block on nothing, except Wait. One goroutine, the writer of the
// session, calls Wait, Take and Done. The lock of the queue is taken last: no method runs code
// of the application.
type Queue interface {
	// Push queues g. A sealed or closed queue returns socketio.ErrSocketClosed. A g over a
	// budget closes the queue and returns socketio.ErrWriteBufferFull, to that one caller only,
	// who then ends the session.
	Push(g Group) error
	// PushVolatile is Push for a g that is worth nothing late: unless nothing is queued or being
	// written, and g fits beside the reservations, it queues nothing and returns
	// socketio.ErrVolatileDropped. It never closes the queue.
	PushVolatile(g Group) error
	// Hold reserves the budget of one group of size bytes, which Settle returns. It fits when Push
	// of such a group would: the groups being written count with their bytes only. Its errors are
	// those of Push, but a group that does not fit changes nothing: a client that has no session
	// has none to end.
	Hold(size int) error
	// Settle returns the budget of held groups of size bytes together and queues groups behind
	// everything queued before, also past the budget and in a sealed queue: those that were held,
	// a CONNECT or a DISCONNECT. A finished or closed queue drops them.
	Settle(held, size int, groups ...Group)
	// Seal ends Push and Hold.
	Seal()
	// Finish ends Settle too and reports whether nothing is queued or being written.
	Finish() (empty bool)
	// Close discards what is queued. A reservation stays until Settle.
	Close()
	// Wait returns true once a group is queued, and false once the queue is closed, or finished
	// with every group written.
	Wait() bool
	// Take returns the next group, or nothing when the queue was closed since Wait.
	Take() []Group
	// Done returns the bytes of the groups of Take, whose places Take has returned, and tells
	// whether they are written.
	Done(groups []Group, written bool)
	// Len returns the groups that are queued or being written, and the reservations.
	Len() int
}

type offsetsKey struct{}

// WithOffsets returns ctx for the handlers of a namespace connection whose server appends an offset
// to the events that it stores for connection state recovery.
func WithOffsets(ctx context.Context) context.Context {
	return context.WithValue(ctx, offsetsKey{}, true)
}

// HasOffsets reports whether ctx is one of WithOffsets, or derived from one.
func HasOffsets(ctx context.Context) bool { return ctx.Value(offsetsKey{}) != nil }

// Failure is what is left to report of an event: Err to OnError and, in the form that Logged
// gives it, to the log.
type Failure struct {
	Err error
	// Handler tells that the handler failed: the record is "socketio: handler error". Otherwise
	// the event did not reach a handler or its result has no answer, and the record is
	// "socketio: unhandled error".
	Handler bool
}

var (
	// NewQueue returns an open queue for that many groups and bytes.
	NewQueue func(groups, bytes int) Queue

	// Encode encodes p. An envelope with its type byte, or an attachment, of more than message
	// bytes gives an error that matches socketio.ErrMessageTooLarge, as a p over a limit of l gives
	// that or socketio.ErrTooManyAttachments. It calls no code of the application.
	Encode func(p parser.Packet, l parser.Limits, message int) (Group, error)

	// NamespaceName returns the name in its full form, which begins with "/".
	NamespaceName func(name string) string

	// UnknownEvent returns the error for Conclude of an event without a handler.
	UnknownEvent func(name string) error

	// Conclude takes err, which the function of a ClientRegistration.RegisterEvent has returned,
	// UnknownEvent, or an error for a handler that has ended its goroutine. It answers the event
	// when that function has not, and returns what is left to report, nil for no failure.
	//
	// respond is the Respond of the event, or nil when the server asked for no answer. It has to
	// queue one answer at most: Conclude calls it also when a raw handler has answered.
	//
	// Conclude runs code of the application, the As and Unwrap methods of err, before it
	// answers. When that ends the goroutine, the caller calls Conclude again with an error for that.
	Conclude func(ctx context.Context, respond func(context.Context, parser.Arguments) error, err error) *Failure

	// Logged returns what a record has in place of err: no value of a payload. It runs the As
	// and Unwrap methods of err, and what it returns can be err, whose text the log handler asks
	// for.
	Logged func(err error) any
)
