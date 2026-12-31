package socketio

import (
	"context"
	"errors"
	"fmt"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Args2 is an event payload that expands to exactly two positional arguments. An
// ordinary T, including a struct or slice, is one positional JSON argument. So is each of
// the two elements, also when it is itself an Args2 or a struct{}.
type Args2[A, B any] struct {
	First  A
	Second B
}

// Binary marks bytes that travel as a binary attachment, including when nested in
// a struct, slice or map payload. A Node client takes at most 10 attachments of one event and
// closes its connection for one more (Options.MaxAttachments).
type Binary []byte

// SocketIOBinary implements parser.BinaryValue.
func (b Binary) SocketIOBinary() []byte { return []byte(b) }

var _ parser.BinaryValue = Binary(nil)

// Event describes an event whose payload type is T. The descriptor, not an untyped
// namespace method, keeps the payload and handler types related.
//
// The payload is one JSON argument, encoded as encoding/json does, in which every Binary
// travels as an attachment. An Args2 is two arguments. A struct{} is none, and accepts any
// arguments that arrive. A payload that arrives with another number of arguments, or that
// does not decode into T, does not reach the handler.
//
// "connect", "connect_error", "disconnect", "disconnecting", "newListener" and
// "removeListener" are reserved by Socket.IO: an event of that name cannot be sent and does
// not arrive.
type Event[T any] struct {
	name  string
	plain bool // PlainAck
}

// NewEvent returns the descriptor of the event called name.
func NewEvent[T any](name string) Event[T] { return Event[T]{name: name} }

// Name returns the event name.
func (e Event[T]) Name() string { return e.name }

// PlainAck returns a copy of e that acknowledges as v1 does: with [], an acknowledgement
// without arguments, when the handler returned nil. A failure is answered as by e.
func (e Event[T]) PlainAck() Event[T] {
	e.plain = true
	return e
}

// Handle registers h on nsp, for the events that start after it returned, also those of the
// clients that are connected. It returns an error for a nil h, for an event that has a
// handler, and one that matches ErrNamespaceClosed once Shutdown or Close of the server has
// begun. An AdapterFactory can call it on the namespace it receives.
//
// The events of one socket run one after another in the order in which they arrive, on a
// goroutine of the socket; those of different sockets run at the same time. While h runs, the
// next events of its socket wait, within Options.HandlerQueueEvents and HandlerQueueBytes,
// and acknowledgements and heartbeats go on, so h can call EmitWithAck. An event that has not
// started when the socket ends is discarded without an acknowledgement.
//
// ctx is Socket.Context: it ends with the socket, not when h returns, and has no deadline. h
// has to return soon after the end of ctx, because Server.Shutdown waits for it. A panic of h
// is not recovered.
//
// A client that asked for an acknowledgement gets [null] when h returns nil and
// [{"code": "internal_error", "message": "internal error"}] when it returns an error or ends
// its goroutine with runtime.Goexit, or "invalid_payload" when the payload does not decode. An
// AckError in the chain of the error chooses the code and the message; the text of another one
// is not sent. Nothing is sent once the socket has ended: a client that h disconnects gets the
// DISCONNECT and no acknowledgement.
//
// The failure then goes to Namespace.OnError or, without that, to the log at WARN, also when
// the client did not ask for an acknowledgement. The record of a payload that does not decode
// has the position and the Go type and no value of the payload.
func (e Event[T]) Handle(nsp *Namespace, h func(context.Context, *Socket, T) error) error {
	if h == nil {
		return errNilCallback
	}
	return nsp.handle(e.name, func(ctx context.Context, s *Socket, args parser.Arguments, acked bool) outcome {
		v, err := decodeArguments[T](args, s.nsp.srv.limits)
		if err != nil {
			return undecoded[T](e.name, err)
		}
		if err := h(ctx, s, v); err != nil {
			return failed(err)
		}
		return replied(parser.Arguments{}, acked, e.plain)
	})
}

func undecoded[T any](name string, err error) outcome {
	return outcome{failure: invalidPayload, err: &payloadError{
		what: fmt.Sprintf("socketio: the payload of the event %q", clip(name, loggedName)), into: typeName[T](), err: err,
	}}
}

// failed is the outcome of a handler that returned err. The chain of err is code of the
// application, so it is searched here, where the end of the goroutine is still a failure of
// the handler.
func failed(err error) outcome {
	o := outcome{failure: handlerFailed, err: err}
	var public *AckError
	if errors.As(err, &public) && public != nil && public.Code != "" {
		reply := failureReply(public.Code, public.Message)
		o.reply = &reply
	}
	return o
}

// replied is the outcome of a handler with results.
func replied(results parser.Arguments, acked, plain bool) outcome {
	if !acked {
		return outcome{}
	}
	if !plain {
		results = successReply(results)
	}
	return outcome{reply: &results}
}

// HandleClient registers h on a client, or on another ClientRegistration, in place of a server
// namespace. It returns an error for a nil h or c, and that of c.RegisterEvent. The arguments of
// an event decode as for Handle, and a server that asked for an acknowledgement gets what a
// client gets from Handle. An answer that the connection does not take any more is dropped.
//
// A server with connection state recovery appends an offset, a string, to the arguments of the
// events that it stores. On a namespace connection of package client whose server has told that it
// does (a pid in its CONNECT ack), an event with another number of arguments than T takes is
// therefore decoded once more without its last argument, if that is a string and the event has
// neither an acknowledgement ID nor attachments. So h gets the arguments that the server emitted.
// An event that the server emitted with one argument fewer than T takes can reach h with the offset
// in its place.
//
// c calls h: it decides on which goroutine, passes itself as the Endpoint, and reports a
// failure. The errors that h returns and those of a payload reach c as they are.
func (e Event[T]) HandleClient(c ClientRegistration, h func(context.Context, Endpoint, T) error) error {
	if h == nil {
		return errNilCallback
	}
	return handleClient(c, e.name, func(ctx context.Context, to Endpoint, args parser.Arguments, acked bool) outcome {
		v, err := decodeArguments[T](args, endpointLimits)
		if err != nil {
			return undecoded[T](e.name, err)
		}
		if err := h(ctx, to, v); err != nil {
			return failed(err)
		}
		return replied(parser.Arguments{}, acked, e.plain)
	})
}

// Emit sends v to one endpoint. It encodes and copies v before it returns, so a later change
// of v does not change the message. A nil error means that the event is queued, not that the
// peer has received it, nor, on Socket.Volatile, that it was queued. The other errors are those of
// the encoding and of SendPacket of the endpoint (Socket.SendPacket).
func (e Event[T]) Emit(ctx context.Context, to Endpoint, v T) error {
	p, err := eventPacket(e.name, v, endpointLimits)
	if err != nil {
		return err
	}
	if s, volatile, ok := localEndpoint(to); ok {
		return s.emit(ctx, e.name, p, volatile)
	}
	return to.SendPacket(ctx, p)
}

// EmitTo broadcasts v to the selection b. It encodes and copies v before it returns, once for
// all recipients. The result counts local enqueues and broker acceptance, never remote
// delivery, and is partial when there is an error. A recipient that ends while the broadcast
// runs gives an error that matches ErrSocketClosed, where Node ignores it: the event is
// sent to the others all the same, so a caller usually ignores this error. A recipient whose
// outbound queue is full, which closes its session, gives ErrWriteBufferFull.
//
// An event that cannot be encoded, or that is over a limit of Options, is sent to nobody. A
// nil or zero Namespace gives ErrNamespaceClosed, and one whose AdapterFactory has not
// returned another error.
func (e Event[T]) EmitTo(ctx context.Context, b BroadcastOperator, v T) (BroadcastResult, error) {
	if err := b.nsp.ready(); err != nil {
		return BroadcastResult{}, err
	}
	p, err := eventPacket(e.name, v, b.nsp.srv.limits)
	if err != nil {
		return BroadcastResult{}, err
	}
	return b.broadcast(ctx, e.name, p, false)
}

// AckEvent describes an event with payload type T that is answered with a value of
// type R. The runtime acknowledges with the error-first convention: success is
// [null, ...resultArgs] and failure is [{"code": "...", "message": "..."}]. T and R are
// encoded as the payload of an Event is. A callback of a Node client therefore gets
// (err, result), and (timeoutErr, err, result) with timeout(). The promise of its
// emitWithAck() has the first argument only: null for every success, and the failure without a
// rejection. For a client that calls that, use PlainAck.
type AckEvent[T, R any] struct {
	name  string
	plain bool // PlainAck
}

// NewAckEvent returns the descriptor of the acknowledged event called name.
func NewAckEvent[T, R any](name string) AckEvent[T, R] { return AckEvent[T, R]{name: name} }

// Name returns the event name.
func (e AckEvent[T, R]) Name() string { return e.name }

// PlainAck returns a copy of e whose acknowledgement is plain, as in v1: success is
// [...resultArgs], and failure the same [{"code": "...", "message": "..."}] as of e. A callback
// of a Node client therefore gets (result) or (failure), the promise of emitWithAck() resolves
// with one of them, and the client tests for code.
//
// EmitWithAck of the copy takes an answer of one object, whose only members are the strings
// code and message, for a failure, and any other for the result. An R with that JSON form
// cannot be told from a failure: it needs the error-first convention, which is the one to
// prefer.
func (e AckEvent[T, R]) PlainAck() AckEvent[T, R] {
	e.plain = true
	return e
}

// Handle registers h on nsp as Event.Handle does. A client that asked for an acknowledgement
// gets the result of h, or "internal_error" when it cannot be encoded or is over a limit of
// Options. The result is dropped without being encoded when the client did not ask.
func (e AckEvent[T, R]) Handle(nsp *Namespace, h func(context.Context, *Socket, T) (R, error)) error {
	if h == nil {
		return errNilCallback
	}
	return nsp.handle(e.name, func(ctx context.Context, s *Socket, args parser.Arguments, acked bool) outcome {
		v, err := decodeArguments[T](args, s.nsp.srv.limits)
		if err != nil {
			return undecoded[T](e.name, err)
		}
		r, err := h(ctx, s, v)
		if err != nil {
			return failed(err)
		}
		if !acked {
			return outcome{}
		}
		results, err := encodeArguments(r, s.nsp.srv.limits)
		if err != nil {
			return unencoded(e.name, err)
		}
		return replied(results, true, e.plain)
	})
}

func unencoded(name string, err error) outcome {
	return outcome{failure: invalidResult, err: fmt.Errorf("socketio: the result of the event %q: %w", clip(name, loggedName), err)}
}

// HandleClient registers h on a client as Event.HandleClient does. A server that asked for an
// acknowledgement gets the result of h, or "internal_error" when it cannot be encoded or is over
// a limit of the client. The result is dropped without being encoded when the server did not ask.
func (e AckEvent[T, R]) HandleClient(c ClientRegistration, h func(context.Context, Endpoint, T) (R, error)) error {
	if h == nil {
		return errNilCallback
	}
	return handleClient(c, e.name, func(ctx context.Context, to Endpoint, args parser.Arguments, acked bool) outcome {
		v, err := decodeArguments[T](args, endpointLimits)
		if err != nil {
			return undecoded[T](e.name, err)
		}
		r, err := h(ctx, to, v)
		if err != nil {
			return failed(err)
		}
		if !acked {
			return outcome{}
		}
		results, err := encodeArguments(r, endpointLimits)
		if err != nil {
			return unencoded(e.name, err)
		}
		return replied(results, true, e.plain)
	})
}

// EmitWithAck sends v, encoded as Event.Emit does, and waits for the answer of the peer, which
// has to follow the error-first convention, or that of PlainAck. A failure that the peer reports
// is an *AckError with its code and message. Any other answer that is not error-first, and a
// result that does not decode into R, are errors too.
//
// Socket.RequestAck names the ends of the wait. A handler can call EmitWithAck. In
// Namespace.OnConnect nothing answers: the client does not get the event before OnConnect has
// returned, so the wait lasts until ctx ends.
func (e AckEvent[T, R]) EmitWithAck(ctx context.Context, to Endpoint, v T) (result R, err error) {
	p, err := eventPacket(e.name, v, endpointLimits)
	if err != nil {
		return result, err
	}
	decode := func(args parser.Arguments) (err error) {
		if e.plain {
			result, err = decodePlainReply[R](args, endpointLimits)
		} else {
			result, err = decodeReply[R](args, endpointLimits)
		}
		return err
	}
	if s, volatile, ok := localEndpoint(to); ok {
		err = s.ask(ctx, e.name, p, volatile, decode) // its hooks also get a failure in the answer
		return result, err
	}
	args, err := to.RequestAck(ctx, p)
	if err != nil {
		return result, err
	}
	return result, decode(args)
}
