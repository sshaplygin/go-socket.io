package socketio

import (
	"context"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Endpoint is the packet send and acknowledgement surface shared by server sockets
// and the Go client. It lets event descriptors work on both sides without the root
// package importing the client package. A runtime implementation must copy encoded
// data before a send returns and queue binary headers and attachments as one
// indivisible message group. RequestAck returns the positional arguments of the ack
// exactly as the peer sent them, owned by the caller; the error-first convention of
// AckEvent is applied above it (roadmap 2.3S), never by the endpoint.
type Endpoint interface {
	SendPacket(context.Context, parser.Packet) error
	RequestAck(context.Context, parser.Packet) (parser.Arguments, error)
}

// ClientRegistration is what a client implements so that descriptors can register
// handlers on it. RegisterEvent is the raw escape hatch behind HandleClient.
type ClientRegistration interface {
	Endpoint
	RegisterEvent(string, ClientRawHandler) error
}

// RawHandler handles any event of a namespace on the server side without a typed
// schema. It is the explicit raw escape hatch and is not selected by event name.
// Namespace.OnRaw has its contract.
type RawHandler func(context.Context, *Socket, RawEvent) error

// ClientRawHandler is the client-side counterpart of RawHandler.
type ClientRawHandler func(context.Context, Endpoint, RawEvent) error

// RawAck responds to a raw event using the application's positional acknowledgement
// convention. The first call that queues an answer wins, and a later one returns an error. An
// answer that cannot be encoded, or that is over a limit, returns an error and leaves the
// event unanswered. Respond can be called after the handler has returned, from any goroutine;
// once the socket has ended, it returns an error that matches ErrSocketClosed. It copies the
// arguments.
type RawAck interface {
	Respond(context.Context, parser.Arguments) error
}

// RawEvent exposes the event name, the positional JSON arguments with their
// attachments and an optional responder. Ack is nil when the peer did not request an
// acknowledgement. The arguments belong to the handler.
type RawEvent struct {
	Name string
	Args parser.Arguments
	Ack  RawAck
}
