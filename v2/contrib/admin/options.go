package admin

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Mode selects how much an admin client gets.
type Mode int

const (
	// ModeProduction sends statistics only.
	ModeProduction Mode = iota
	// ModeDevelopment adds the sockets, rooms and events of every client, with their handshakes,
	// data and arguments. Its cost grows with the event rate.
	ModeDevelopment
)

// Options configures the instrumentation. Zero selects the default of a field; a negative
// number is an error.
type Options struct {
	Namespace string // "/admin"; a name without a leading slash gets one
	ServerID  string // the host name; must differ between servers and survive a restart

	Authenticate AuthFunc // required unless DisableAuth is true
	DisableAuth  bool
	Sessions     SessionStore  // NewMemorySessionStore()
	SessionTTL   time.Duration // 24 h

	Mode           Mode          // ModeProduction
	AllowCommands  bool          // false: read-only
	CommandTimeout time.Duration // 5 s for each command

	MaxDevelopmentClients int // 8
	MaxSockets            int // 1000 in the view of a development client, its own included
	QueueRecords          int // 8192 for each development client
	QueueBytes            int // 8 MiB for each development client
	MaxPayloadBytes       int // 64 KiB for the arguments of one event with its name and attachments

	// RedactNames has the names of the headers and query parameters whose values are replaced by
	// "[redacted]" in the handshake of a socket, compared without case. nil selects
	// DefaultRedactNames(), and an empty slice redacts none. The headers authorization, cookie and
	// proxy-authorization and the payload of the CONNECT are never sent, whatever the names are.
	RedactNames []string
	// RedactData and RedactArguments return what an admin client gets of the data of a socket and
	// of the arguments of an event; event is its name, which args do not have. nil sends both as
	// they are. They are called for each client on a goroutine of the module, several at the same
	// time, and own what they get. Data that is no valid JSON in UTF-8 is sent as {}. Arguments that are
	// none, that are larger than MaxPayloadBytes or that refer to a missing attachment are omitted.
	// As for a handler of the server, a panic in them ends the process. They must not end their
	// goroutine with runtime.Goexit, which disconnects the admin client, nor call Admin.Close.
	RedactData      func(namespace string, data json.RawMessage) json.RawMessage
	RedactArguments func(namespace, event string, args parser.Arguments) parser.Arguments
}

// normalize returns a copy of o with the defaults applied, except that of ServerID. srv has the
// options of the server with their defaults.
func (o Options) normalize(srv socketio.Options) (Options, error) {
	if o.Namespace == "" {
		o.Namespace = "admin"
	}
	if !strings.HasPrefix(o.Namespace, "/") { // as Server.Namespace
		o.Namespace = "/" + o.Namespace
	}
	switch {
	case o.Namespace == "/":
		return Options{}, errors.New(`admin: Namespace must not be "/"`)
	case o.Authenticate == nil && !o.DisableAuth:
		return Options{}, errors.New("admin: Authenticate is required unless DisableAuth is set")
	case o.Authenticate != nil && o.DisableAuth:
		return Options{}, errors.New("admin: Authenticate and DisableAuth exclude each other")
	case o.Mode != ModeProduction && o.Mode != ModeDevelopment:
		return Options{}, fmt.Errorf("admin: unknown Mode %d", o.Mode)
	}
	for _, d := range []struct {
		name     string
		value    *time.Duration
		fallback time.Duration
	}{
		{"SessionTTL", &o.SessionTTL, 24 * time.Hour},
		{"CommandTimeout", &o.CommandTimeout, 5 * time.Second},
	} {
		if err := bound(d.name, d.value, d.fallback); err != nil {
			return Options{}, err
		}
	}
	for _, n := range []struct {
		name     string
		value    *int
		fallback int
	}{
		{"MaxDevelopmentClients", &o.MaxDevelopmentClients, 8},
		{"MaxSockets", &o.MaxSockets, 1000},
		{"QueueRecords", &o.QueueRecords, 8192},
		{"QueueBytes", &o.QueueBytes, 8 << 20},
		{"MaxPayloadBytes", &o.MaxPayloadBytes, 64 << 10},
	} {
		if err := bound(n.name, n.value, n.fallback); err != nil {
			return Options{}, err
		}
	}
	if o.Sessions == nil {
		o.Sessions = NewMemorySessionStore()
	}
	if o.RedactNames == nil {
		o.RedactNames = DefaultRedactNames()
	}
	o.RedactNames = slices.Clone(o.RedactNames)
	if o.Mode == ModeDevelopment {
		if err := o.checkDevelopment(srv); err != nil {
			return Options{}, err
		}
	}
	return o, nil
}

// The least limits of a server for development mode.
const (
	minOutboundGroups = 16
	minEventBytes     = 64 << 10
)

// checkDevelopment refuses limits with which development mode cannot work. The division avoids
// the overflow of a product.
func (o Options) checkDevelopment(srv socketio.Options) error {
	message := largestMessage(srv.Engine)
	switch {
	case srv.MaxEventBytes < minEventBytes:
		return fmt.Errorf("admin: development mode needs a MaxEventBytes of the server of at least %d, not %d", minEventBytes, srv.MaxEventBytes)
	case srv.OutboundQueueBytes/2 < srv.MaxEventBytes: // all_sockets has to fit half of it
		return fmt.Errorf("admin: development mode needs an OutboundQueueBytes of the server of at least twice its MaxEventBytes of %d, not %d", srv.MaxEventBytes, srv.OutboundQueueBytes)
	case srv.OutboundQueueGroups < minOutboundGroups:
		return fmt.Errorf("admin: development mode needs an OutboundQueueGroups of the server of at least %d, not %d", minOutboundGroups, srv.OutboundQueueGroups)
	case o.MaxPayloadBytes > srv.MaxEventBytes/2:
		return fmt.Errorf("admin: MaxPayloadBytes of %d must not be above half of the MaxEventBytes of the server, %d", o.MaxPayloadBytes, srv.MaxEventBytes)
	case message < minEventBytes:
		return fmt.Errorf("admin: development mode needs an Engine.MaxPayload of the server, or a MaxPayload of its websocket transport, of at least %d, not %d", minEventBytes, message)
	case o.MaxPayloadBytes > message/2:
		return fmt.Errorf("admin: MaxPayloadBytes of %d must not be above half of the Engine.MaxPayload of the server, %d", o.MaxPayloadBytes, message)
	case o.QueueBytes/2 < o.MaxPayloadBytes:
		return fmt.Errorf("admin: QueueBytes of %d must be at least twice MaxPayloadBytes, %d", o.QueueBytes, o.MaxPayloadBytes)
	}
	return nil
}

// envelopeBytes is more than what the name of an event and the packet types of both protocols take
// of a message, without the namespace.
const envelopeBytes = 64

// largestMessage returns the bytes of the largest message that the server can send, with its
// Engine.IO packet type, as socketio.Options defines it. A transport of another type under the
// name of the websocket transport has a limit that nobody knows here.
func largestMessage(e engineio.Options) int {
	if e.MaxPayload > 0 {
		return e.MaxPayload
	}
	used := transport.Transport(websocket.Default)
	if len(e.Transports) > 0 {
		used = nil
	}
	for _, t := range e.Transports { // of two with one name the server uses the last
		if t.Name() == websocket.Default.Name() {
			used = t
		}
	}
	if ws, ok := used.(*websocket.Transport); ok && ws.MaxPayload > 0 {
		return ws.MaxPayload
	}
	return payload.DefaultMaxPayload
}

// bound replaces a zero value by fallback and refuses a negative one.
func bound[T int | time.Duration](name string, value *T, fallback T) error {
	if *value < 0 {
		return fmt.Errorf("admin: %s must not be negative", name)
	}
	if *value == 0 {
		*value = fallback
	}
	return nil
}
