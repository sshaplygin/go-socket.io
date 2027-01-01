package socketio

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/internal/sio"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// The client package takes the queue, the encoding and the conventions of the descriptors from
// here, so both sides of a connection have the same.
func init() {
	sio.NewQueue = func(groups, bytes int) sio.Queue { return clientQueue{newOutbound(groups, bytes)} }
	sio.Encode = encodeClient
	sio.NamespaceName = namespaceName
	sio.UnknownEvent = func(name string) error {
		return &eventError{outcome{failure: unknownEvent, err: fmt.Errorf("socketio: no handler for the event %q", clip(name, loggedName))}}
	}
	sio.Conclude = concludeClient
	sio.Logged = loggedError
}

// encodeClient encodes p for a transport that takes messages of limit bytes.
func encodeClient(p parser.Packet, l parser.Limits, limit int) (sio.Group, error) {
	g, err := encodeGroup(p, l)
	if err != nil {
		return nil, err
	}
	if g.fits(limit) != nil { // its text names an option of the server
		return nil, fmt.Errorf("%w: the envelope or an attachment passes the %d bytes of a message", ErrMessageTooLarge, limit)
	}
	return &g, nil
}

// Size implements sio.Group.
func (g *group) Size() int { return g.size }

// Messages implements sio.Group.
func (g *group) Messages() []payload.Packet { return messages([]group{*g}) }

// clientQueue is an outbound queue for the client package.
type clientQueue struct{ q *outbound }

func (c clientQueue) Push(g sio.Group) error { return c.q.push(*g.(*group)) }
func (c clientQueue) PushVolatile(g sio.Group) error {
	volatile := *g.(*group)
	volatile.volatile = true
	return c.q.push(volatile)
}
func (c clientQueue) Hold(size int) error { return c.q.hold(size) }
func (c clientQueue) Settle(held, size int, groups ...sio.Group) {
	c.q.settle(held, size, own(groups)...)
}
func (c clientQueue) Seal()        { c.q.seal() }
func (c clientQueue) Finish() bool { return c.q.finish() }
func (c clientQueue) Close()       { c.q.close() }
func (c clientQueue) Wait() bool   { return c.q.wait() }
func (c clientQueue) Take() []sio.Group {
	taken := c.q.take(0) // one group: the Engine.IO client sends each message on its own
	groups := make([]sio.Group, len(taken))
	for i := range taken {
		groups[i] = &taken[i]
	}
	return groups
}
func (c clientQueue) Done(groups []sio.Group, written bool) { c.q.done(own(groups), written) }
func (c clientQueue) Len() int {
	c.q.mu.Lock()
	defer c.q.mu.Unlock()
	return c.q.count + c.q.kept
}

func own(groups []sio.Group) []group {
	gs := make([]group, len(groups))
	for i, g := range groups {
		gs[i] = *g.(*group)
	}
	return gs
}

// hold is reserve for a queue without a session: a group over a budget leaves the queue open.
func (q *outbound) hold(size int) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	switch {
	case q.sealed || q.closed:
		return ErrSocketClosed
	case !q.fits(size):
		return ErrWriteBufferFull
	}
	q.kept++
	q.bytes += size
	return nil
}

var errNoClient = errors.New("socketio: the client is nil")

// handleClient registers handle, which decodes the arguments, calls the handler and encodes its
// result, on c.
func handleClient(c ClientRegistration, name string, handle func(ctx context.Context, e Endpoint, args parser.Arguments, acked bool) outcome) error {
	if c == nil {
		return errNoClient
	}
	return c.RegisterEvent(name, func(ctx context.Context, e Endpoint, raw RawEvent) error {
		o := handle(ctx, e, raw.Args, raw.Ack != nil)
		if o.failure == invalidPayload && raw.Ack == nil && errors.Is(o.err, parser.ErrArity) && sio.HasOffsets(ctx) {
			if args, ok := withoutOffset(raw.Args); ok {
				o = handle(ctx, e, args, false) // the first one has not called the handler
			}
		}
		if raw.Ack != nil {
			o = o.respond(ctx, name, raw.Ack.Respond)
		}
		if o.failure == succeeded {
			return nil
		}
		o.reply = nil
		return &eventError{o}
	})
}

// withoutOffset returns args without the last argument when that can be an offset: it is a string
// (docs/ROADMAP.md, 2.3, Offset argument). A string names no attachment, so the attachments and the
// placeholders of the other arguments stay as they are.
func withoutOffset(args parser.Arguments) (parser.Arguments, bool) {
	last := len(args.Values) - 1
	if last < 0 || !bytes.HasPrefix(args.Values[last], []byte{'"'}) {
		return args, false
	}
	args.Values = args.Values[:last]
	return args, true
}

// eventError is the error that the function of handleClient returns for an event that it has
// answered, and that of an event without a handler. Its text and its chain are those of the
// cause, for a ClientRegistration that is not the client of this module.
type eventError struct{ outcome }

func (e *eventError) Error() string { return e.err.Error() }
func (e *eventError) Unwrap() error { return e.err }

// respond answers an event with o through respond and returns the outcome after that, which is a
// failure when the results cannot be sent.
func (o outcome) respond(ctx context.Context, name string, respond func(context.Context, parser.Arguments) error) outcome {
	if o.reply != nil {
		err := respond(ctx, *o.reply)
		if err == nil || undelivered(ctx, err) {
			return o
		}
		if o.failure == succeeded {
			o = unencoded(name, err)
		} // else the AckError is over a limit
	}
	if o.failure != succeeded {
		_ = respond(ctx, o.failure.reply()) // only the end of the connection or another answer hinders it
	}
	return o
}

// undelivered reports whether err, that of a RawAck, tells that the connection takes no answer
// any more. Any other is one of the answer.
func undelivered(ctx context.Context, err error) bool {
	return errors.Is(err, ErrSocketClosed) || errors.Is(err, ErrWriteBufferFull) || ctx.Err() != nil && errors.Is(err, ctx.Err())
}

// concludeClient is sio.Conclude.
func concludeClient(ctx context.Context, respond func(context.Context, parser.Arguments) error, err error) *sio.Failure {
	if err == nil {
		return nil // a raw handler decides itself whether it answers
	}
	var o outcome
	e, ours := err.(*eventError) // not in the chain: only err itself is that of handleClient
	if ours {
		o = e.outcome
	} else {
		o = failed(err)
	}
	if respond != nil && (!ours || o.failure == unknownEvent) {
		o.respond(ctx, "", respond)
	}
	return &sio.Failure{Err: o.err, Handler: o.failure == handlerFailed}
}
