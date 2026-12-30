package socketio

import "errors"

// ErrNotImplemented is returned by every operation whose runtime has not landed yet: those
// that need a client (roadmap 2.3C). An operation that returns it has no effect.
var ErrNotImplemented = errors.New("socketio: not implemented in the v2 API skeleton")

// Sentinel errors of the runtime contract (roadmap 2.3), for errors.Is.
var (
	// ErrNamespaceClosed is returned by Server.Namespace and by the registrations on a
	// Namespace once shutdown has begun, and by a creation whose factory returned after
	// shutdown began.
	ErrNamespaceClosed = errors.New("socketio: namespace closed")

	// ErrAckTimeout ends an emit-with-ack when Options.AckTimeout, not the caller's
	// context, expired.
	ErrAckTimeout = errors.New("socketio: ack timeout")

	// ErrWriteBufferFull reports that a packet exceeded Options.OutboundQueueGroups or
	// Options.OutboundQueueBytes. The session of the socket is then closed.
	ErrWriteBufferFull = errors.New("socketio: write buffer full")

	// ErrSocketClosed is returned by an operation on a socket that has ended, and ends
	// every pending ack when the socket disconnects.
	ErrSocketClosed = errors.New("socketio: socket closed")

	// ErrTooManyPendingAcks rejects an emit-with-ack past Options.MaxPendingAcks.
	ErrTooManyPendingAcks = errors.New("socketio: too many pending acks")

	// ErrMessageTooLarge rejects a message past Options.MaxEventBytes, or one with an
	// envelope or attachment that Options.Engine.MaxPayload does not admit.
	ErrMessageTooLarge = errors.New("socketio: message too large")

	// ErrTooManyAttachments rejects a message past Options.MaxAttachments.
	ErrTooManyAttachments = errors.New("socketio: too many attachments")

	// ErrAckIDExhausted rejects new ack requests to the sockets of a namespace once its
	// IDs reached the JavaScript safe integer maximum (2^53-1).
	ErrAckIDExhausted = errors.New("socketio: ack ID space exhausted")
)
