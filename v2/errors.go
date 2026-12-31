package socketio

import (
	"encoding/json"
	"errors"
)

// ErrNotImplemented marks an operation whose runtime does not exist, which then has no effect.
// No operation of this package returns it.
var ErrNotImplemented = errors.New("socketio: not implemented in the v2 API skeleton")

// Sentinel errors of the runtime contract (roadmap 2.3), for errors.Is.
var (
	// ErrNamespaceClosed is returned by Server.Namespace and by the registrations on a
	// Namespace once shutdown has begun, and by a creation whose factory returned after
	// shutdown began. The methods of a dynamic namespace that was removed return it too
	// (DynamicNamespace).
	ErrNamespaceClosed = errors.New("socketio: namespace closed")

	// ErrAckTimeout ends an emit-with-ack when Options.AckTimeout, not the caller's
	// context, expired.
	ErrAckTimeout = errors.New("socketio: ack timeout")

	// ErrWriteBufferFull reports that a packet does not fit in the queue of messages to send. On a
	// server the bounds are Options.OutboundQueueGroups and Options.OutboundQueueBytes, and the
	// session of the socket is then closed. The client of package client has the bound of its
	// WithWriteBufferSize: its session ends only when the namespace is connected and the session can
	// still send, and otherwise the packet is not queued and nothing else changes.
	ErrWriteBufferFull = errors.New("socketio: write buffer full")

	// ErrSocketClosed is returned by an operation on a socket that has ended, and ends
	// every pending ack when the socket disconnects.
	ErrSocketClosed = errors.New("socketio: socket closed")

	// ErrTooManyPendingAcks rejects an emit-with-ack past Options.MaxPendingAcks.
	ErrTooManyPendingAcks = errors.New("socketio: too many pending acks")

	// ErrVolatileDropped is returned by an emit-with-ack on Socket.Volatile whose event was dropped,
	// so no answer can come.
	ErrVolatileDropped = errors.New("socketio: volatile message dropped")

	// ErrMessageTooLarge rejects a message past Options.MaxEventBytes, or one with an
	// envelope or attachment that Options.Engine.MaxPayload does not admit.
	ErrMessageTooLarge = errors.New("socketio: message too large")

	// ErrTooManyAttachments rejects a message past Options.MaxAttachments.
	ErrTooManyAttachments = errors.New("socketio: too many attachments")

	// ErrAckIDExhausted rejects new ack requests to the sockets of a namespace once its
	// IDs reached the JavaScript safe integer maximum (2^53-1).
	ErrAckIDExhausted = errors.New("socketio: ack ID space exhausted")

	// ErrUnknownNamespace ends a CONNECT to a namespace that the application has not created and that
	// no rule of Server.NamespaceFunc took: none matched, the rule has no place
	// (DynamicNamespace.Max), or the CONNECT ended before a rule matched, for any cause.
	// The server returns it from no method: Hooks.ConnectEnd gets it. Its text is the message
	// that the client reads, that of Node.
	ErrUnknownNamespace = errors.New("Invalid namespace") //nolint:staticcheck // the wire text of Node
)

// AckError is a failure that an error-first acknowledgement carries, [{"code": Code, "message":
// Message}], on both sides.
//
// A handler that returns an error which matches *AckError with errors.As and has a Code answers
// its client with that code and message; any other error is answered with "internal_error" and
// its text stays on the server. AckEvent.EmitWithAck returns the failure that the peer
// answered as an *AckError. A handler that returns the error of its own EmitWithAck, also
// wrapped with %w, therefore passes the answer of that peer on to its client: one that does not
// want this returns another error.
type AckError struct {
	Code    string
	Message string
}

// Error returns the code and the message.
func (e *AckError) Error() string {
	if e.Message == "" {
		return e.Code
	}
	return e.Code + ": " + e.Message
}

// ConnectError is a rejection with data. An error of a Middleware or of Namespace.OnConnect that
// matches *ConnectError with errors.As adds its Data to the CONNECT_ERROR, and a Node client
// reads it as err.data. The message is the text of the error that was returned, thus Message
// when it is not wrapped.
//
// The message, cut to 1 KiB, and the data together have to fit in 8 KiB of JSON, and in
// Options.Engine.MaxPayload. Data that does not fit, or that is no valid JSON, is left out and
// logged; the client is rejected all the same.
type ConnectError struct {
	Message string
	Data    json.RawMessage // none when empty
}

// Error returns the message.
func (e *ConnectError) Error() string { return e.Message }
