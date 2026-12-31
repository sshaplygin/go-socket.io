package client

import (
	"errors"
	"fmt"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

var (
	// ErrEmptyAddr is returned by New for an empty address.
	ErrEmptyAddr = errors.New("client: empty addr")

	// ErrConnectTimeout is returned by Client.Connect and Socket.Connect when the server has not
	// acknowledged the CONNECT within WithTimeout, and given to the callback of
	// Client.OnReconnectError when a dial has not opened a session within it.
	ErrConnectTimeout = errors.New("client: connect timeout")
)

var (
	errNoTransport       = errors.New("client: WithTransports needs at least one transport and no nil")
	errInvalidAuth       = errors.New("client: the payload of WithAuth or SetAuth is no JSON object")
	errAuthTooLarge      = fmt.Errorf("client: the payload of WithAuth or SetAuth: %w", socketio.ErrMessageTooLarge)
	errNilHandler        = errors.New("client: nil handler")
	errAlreadyRegistered = errors.New("client: a handler is already registered")
	errAnswered          = errors.New("client: the event has been acknowledged")
	errDisconnected      = fmt.Errorf("client: the server sent DISCONNECT in place of the CONNECT ack: %w", socketio.ErrSocketClosed)
	errReconnectFailed   = fmt.Errorf("client: the last attempt to reconnect has failed: %w", socketio.ErrSocketClosed)
	errOutdated          = errors.New("client: a connection has ended") // for post only
	errSilent            = fmt.Errorf("client: the session sends nothing any more: %w", socketio.ErrSocketClosed)

	// Failures without a caller, for OnError or a record.
	errCallbackExited   = errors.New("client: a callback ended its goroutine")
	errDialExited       = errors.New("client: the dial ended its goroutine")
	errSessionExited    = errors.New("client: a log handler ended the goroutine of the session")
	errHandlerQueueFull = errors.New("client: handler queue full")
	errNoSocketID       = errors.New("client: CONNECT ack without a sid")
	errRefused          = errors.New("client: the transport refuses a message") // whose own error can have the URL
)

// lost is the error of Connect for a session that ended for reason before the CONNECT ack.
func lost(reason string) error {
	return fmt.Errorf("client: the session ended before the CONNECT ack, %s: %w", reason, socketio.ErrSocketClosed)
}
