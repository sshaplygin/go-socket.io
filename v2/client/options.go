package client

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/internal/sio"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// The defaults of the options, and the limits without one, which are the defaults of
// socketio.Options.
const (
	defaultPath            = "/socket.io"
	defaultTimeout         = 20 * time.Second
	defaultWriteBufferSize = 1024
	defaultMaxMessageSize  = parser.DefaultMaxEventBytes

	defaultReconnectionDelay    = time.Second
	defaultReconnectionDelayMax = 5 * time.Second
	defaultRandomizationFactor  = 0.5

	queueBytes       = 8 << 20 // of the outbound and of the handler queue
	maxHandlerEvents = 1024
	maxPendingAcks   = 128
	ackTimeout       = 30 * time.Second
	lossTimeout      = 5 * time.Second
)

// options are the settings of a Client. They do not change after New.
type options struct {
	path            string
	query           url.Values
	header          http.Header
	timeout         time.Duration // negative for no bound
	closeTimeout    time.Duration // 0 for the ping timeout alone
	writeBufferSize int
	maxMessageSize  int64
	logger          *slog.Logger
	transports      []transport.Transport
	auth            json.RawMessage

	reconnection         bool
	reconnectionAttempts int // not positive for no limit
	reconnectionDelay    time.Duration
	reconnectionDelayMax time.Duration
	randomizationFactor  float64 // outside (0, 1] for none

	// Without an option.
	limits      parser.Limits
	queueBytes  int
	ackTimeout  time.Duration
	lossTimeout time.Duration  // of the reader after a write that failed; it needs far less
	sample      func() float64 // in [0, 1), of the delay of a reconnection
}

// Option configures a Client. New applies the options in order, so the last setting of a value
// wins, and copies the values that they hold.
type Option func(*options)

// WithPath sets the path of the Engine.IO endpoint, that is Path of the Node client. The default,
// also for an empty value, is "/socket.io". A trailing slash is added.
func WithPath(value string) Option {
	return func(o *options) { o.path = value }
}

// WithQuery adds values to the query of every request of the connection. For a key that the query
// of the address has too, they replace the values there. The server reads them as
// socketio.Handshake.Query.
func WithQuery(value url.Values) Option {
	return func(o *options) { o.query = value }
}

// WithHeader sets headers of every request of the connection, the websocket handshake included.
func WithHeader(value http.Header) Option {
	return func(o *options) { o.header = value }
}

// WithAuth sets the payload of the CONNECT, a JSON object, that is auth of the Node client. The
// server gets it in its middleware. The client sends it with every CONNECT and writes it to no
// log. An empty value sends none, which is the default. It is for the namespace of the address only:
// Socket.SetAuth sets the payload of another one.
func WithAuth(value json.RawMessage) Option {
	return func(o *options) { o.auth = value }
}

// WithTimeout bounds each call of Client.Connect: the dial and the wait for the CONNECT ack
// together. When it expires, the call returns ErrConnectTimeout. Zero means 20 s, the default, and
// a negative value no bound. At a reconnection it bounds each dial, up to the opening of the
// session. It bounds Socket.Connect too.
//
// Within it each transport that the dial tries has 10 s until the server has opened the
// Engine.IO session (HandshakeTimeout of the Engine.IO Dialer), also with a negative value.
func WithTimeout(value time.Duration) Option {
	return func(o *options) { o.timeout = value }
}

// WithWriteBufferSize bounds the messages that are sent and wait to be written, an event with its
// attachments being one. Those that wait for the connection count too. The message that is being
// written, one at a time, takes no place: the server can have read and answered it before its
// write has returned, and what the application sends then does not find that place taken. The
// default, also for a value that is not positive, is 1024, as that of
// socketio.Options.OutboundQueueGroups, where v1 has 64. It is one bound for all namespaces of the
// client. Everything that an application emits before Client.Connect has to fit together with what
// it emits right after it. The bound of the memory is 8 MiB, or that of WithMaxMessageSize when it
// is larger, and counts a message until its write has returned. What waits for a namespace that
// nobody connects stays in it: see Client.Socket.
//
// One message more returns socketio.ErrWriteBufferFull. While the client waits for its
// connection, or for the end of a session that can send nothing any more (Client.SendPacket), that
// changes nothing else; on a connected client whose session can send it ends the session with the
// reason "write buffer full", discards what is queued, and the client reconnects.
func WithWriteBufferSize(value int) Option {
	return func(o *options) { o.writeBufferSize = value }
}

// WithCloseTimeout bounds the time in which a client that has ended still writes what is queued,
// its DISCONNECT included (Client.Close). The ping timeout of the server bounds it too, by default
// 60 s for a server of this module and 20 s for one of Node, and is the only bound for a value that
// is not positive, the default.
func WithCloseTimeout(value time.Duration) Option {
	return func(o *options) { o.closeTimeout = value }
}

// WithLogger sets the logger of the client and of its Engine.IO connection. nil, the default,
// means logger.Log, which writes to the slog.Default() of the time of the record. It chooses the
// sink only: package logger owns the level.
//
// The client calls the handler without a lock, so it can call every method of the client. It also
// calls it on the goroutine that reads the connection, so a handler that blocks delays the
// heartbeat, and the session can end with "ping timeout". One that ends that goroutine with
// runtime.Goexit ends the session with "transport error". No record has the payload of WithAuth, a
// header, the query of the address or a value of an event.
func WithLogger(value *slog.Logger) Option {
	return func(o *options) { o.logger = value }
}

// WithTransports sets the transports. The default is polling and then websocket. The client opens
// the session on the last one of the list and, when that fails, on the one before it, and stays on
// it: it has no upgrade. That order gives the transport with which a v1 client ends, which opens
// the first one and upgrades to a later one.
//
// The client uses copies of a *polling.Transport and of a *websocket.Transport, whose MaxPayload
// is that of WithMaxMessageSize. New refuses an empty list and a nil transport.
func WithTransports(values ...transport.Transport) Option {
	return func(o *options) { o.transports = append([]transport.Transport{}, values...) }
}

// WithMaxMessageSize bounds one message in both directions, in bytes: MaxEventBytes of
// socketio.Options for an event with its attachments, and MaxPayload of the transports for a
// websocket message and for a body over polling, in which attachments are base64. The default,
// also for a value that is not positive, is 1 MiB. A value above 8 MiB raises the memory bounds of
// the outbound queue and of the events that wait for a handler to it.
//
// An event to send that is larger returns socketio.ErrMessageTooLarge. A message of the server
// that is larger ends the session.
func WithMaxMessageSize(bytes int64) Option {
	return func(o *options) { o.maxMessageSize = bytes }
}

// WithReconnection sets whether the client reconnects after the loss of a session that the server
// had acknowledged; true is the default. With false the loss ends every namespace. A failed
// Client.Connect, a DISCONNECT or a rejection of the server, and Client.Close end it in both cases.
func WithReconnection(value bool) Option {
	return func(o *options) { o.reconnection = value }
}

// WithReconnectionAttempts bounds the dials of one reconnection that fail in a row. After the last
// one the client has ended, and the callback of Client.OnReconnectFailed runs. A value that is not
// positive, the default, means no bound.
func WithReconnectionAttempts(value int) Option {
	return func(o *options) { o.reconnectionAttempts = value }
}

// WithReconnectionDelay sets the time before the first dial of a reconnection. It doubles with each
// dial that fails, up to WithReconnectionDelayMax. The default, also for a value that is not
// positive, is 1 s.
func WithReconnectionDelay(value time.Duration) Option {
	return func(o *options) { o.reconnectionDelay = value }
}

// WithReconnectionDelayMax bounds the time before a dial of a reconnection, its random part
// included. The default, also for a value that is not positive, is 5 s.
func WithReconnectionDelayMax(value time.Duration) Option {
	return func(o *options) { o.reconnectionDelayMax = value }
}

// WithRandomizationFactor sets the largest part of the delay of a reconnection that chance adds or
// subtracts, so that the clients of a server that has restarted do not return together. Zero means
// 0.5, the default. A negative value and one above 1 mean no random part.
func WithRandomizationFactor(value float64) Option {
	return func(o *options) { o.randomizationFactor = value }
}

// resolve applies opts and the defaults and copies what the application can change.
func resolve(opts []Option) (*options, error) {
	o := &options{
		transports:  []transport.Transport{polling.Default, websocket.Default},
		ackTimeout:  ackTimeout,
		lossTimeout: lossTimeout,
		sample:      rand.Float64,

		reconnection: true,
	}
	for _, option := range opts {
		if option != nil {
			option(o)
		}
	}
	if o.path == "" {
		o.path = defaultPath
	}
	if o.timeout == 0 {
		o.timeout = defaultTimeout
	}
	if o.writeBufferSize <= 0 {
		o.writeBufferSize = defaultWriteBufferSize
	}
	if o.maxMessageSize <= 0 {
		o.maxMessageSize = defaultMaxMessageSize
	}
	if o.reconnectionDelay <= 0 {
		o.reconnectionDelay = defaultReconnectionDelay
	}
	if o.reconnectionDelayMax <= 0 {
		o.reconnectionDelayMax = defaultReconnectionDelayMax
	}
	if o.randomizationFactor == 0 {
		o.randomizationFactor = defaultRandomizationFactor
	}
	size := int(min(o.maxMessageSize, math.MaxInt))
	o.limits = parser.Limits{MaxEventBytes: size}
	o.queueBytes = max(queueBytes, size)
	o.header = o.header.Clone()
	o.query = maps.Clone(o.query)
	for key, values := range o.query {
		o.query[key] = slices.Clone(values)
	}
	if len(o.transports) == 0 {
		return nil, errNoTransport // the dialer would return neither a connection nor an error
	}
	for i, t := range o.transports {
		switch t := t.(type) {
		case nil:
			return nil, errNoTransport
		case *websocket.Transport:
			if t == nil {
				return nil, errNoTransport
			}
			c := *t
			c.MaxPayload = size
			o.transports[i] = &c
		case *polling.Transport:
			if t == nil {
				return nil, errNoTransport
			}
			c := *t
			c.MaxPayload = size
			o.transports[i] = &c
		}
	}
	return o, nil
}

// address returns the URL for the dialer and the namespace that addr names.
func (o *options) address(addr string) (endpoint, namespace string, err error) {
	u, err := url.Parse(addr)
	if err != nil {
		return "", "", err
	}
	namespace = sio.NamespaceName(u.Path)
	query := u.Query()
	maps.Copy(query, o.query)
	u.Path, u.RawPath, u.RawQuery = strings.TrimRight(o.path, "/")+"/", "", query.Encode()
	return u.String(), namespace, nil
}

// connectPacket encodes the CONNECT for namespace, which the client sends as often as it connects,
// with auth unless that is empty.
func (o *options) connectPacket(namespace string, auth json.RawMessage) (sio.Group, error) {
	p := parser.Packet{Type: parser.Connect, Namespace: namespace}
	g, err := sio.Encode(p, o.limits, o.limits.MaxEventBytes)
	if err != nil {
		return nil, fmt.Errorf("client: %q cannot be the name of a namespace: %w", namespace, err)
	}
	if len(auth) == 0 {
		return g, nil
	}
	p.Data = auth
	g, err = sio.Encode(p, o.limits, o.limits.MaxEventBytes)
	switch {
	case err == nil:
		return g, nil
	case errors.Is(err, socketio.ErrMessageTooLarge):
		return nil, errAuthTooLarge
	}
	return nil, errInvalidAuth // not err, which can quote the payload
}
