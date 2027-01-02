package socketio

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Options configures a Server. The field names are the contract; the defaults and
// units on the fields are the starting values of roadmap 2.3 (Resource limits). In every budget field zero selects the bounded
// default noted on the field, never "unlimited"; a negative value is rejected by
// Normalize. Logger, Hooks and Adapter keep their zero value (nil) as "not set"; nil Hooks
// means no observer. The server chains LoggingHooks of its logger behind Hooks, so adding it
// there with the same logger writes each record twice.
//
// Engine.PayloadPreviewBytes above 0 lets the hooks and records of package engineio show the
// first bytes of the packets, at most 256 of each. The server needs no Engine.PayloadRedactor
// for that. It leaves out the CONNECT of a client that has credentials, an envelope whose
// namespace cannot be told, and in both directions every packet of the namespaces in
// PreviewExclude, attachments included. The payloads of all other events are shown. An
// Engine.PayloadRedactor gets every packet and can show less of these, not more.
//
// PreviewExclude has namespace names in the form that Server.Namespace takes, and no
// DynamicNamespace.Pattern. To leave out the namespaces that a rule creates, whose names are not known
// before, set an Engine.PayloadRedactor that returns nothing for them. PreviewExclude does not hide
// the names of events in the records and hooks of this package.
//
// Logger receives the records of the server and of its Engine.IO server, sessions and
// connections, and Namespace.Logger returns it. When it is nil, Engine.Logger does; when both
// are nil, logger.Log, which writes to the slog.Default() of the time of the record.
// Engine.Logger is not used beside Logger. A logger chooses the sink only: package logger owns the
// level and says what a record can hold.
//
// A nil Adapter selects MemoryAdapter, whose adapter reaches the sockets of this server
// only. Server.Namespace calls the factory for each namespace it creates, and the server
// closes the adapter that the factory returned without an error (AdapterFactory).
//
// OutboundQueueGroups bounds the messages of a session that wait to be written. Over polling
// everything emitted within one poll round trip has to fit, or the session is closed. The messages
// being written take no place, so what a client sends when it has read them does not find their
// places taken. A session thus holds at most OutboundQueueGroups messages that wait and, being
// written, one more over websocket, or up to OutboundQueueGroups more over polling. The bytes of both
// count towards OutboundQueueBytes. Only a DISCONNECT passes these limits.
//
// OutboundQueueBytes is the memory bound: a message counts until its write has returned, which can be
// after the client has read it. What is being written is at most one polling response (1 MiB) or one
// message of MaxEventBytes, and with the defaults of both options it does not fill the queue. An
// OutboundQueueBytes near that size, as is the default with a MaxEventBytes raised to about 8 MiB, can
// be full when the client has read everything and sends a CONNECT or an event that is answered; the
// session then closes.
//
// Each CONNECT that runs reserves one group and 8 KiB plus the length of the namespace name for its
// answer, so both budgets have to hold that for MaxConcurrentConnects of them: a CONNECT whose answer
// does not fit closes the session.
//
// MaxConcurrentConnects bounds the CONNECTs of one client connection whose middleware or
// OnConnect runs. A CONNECT keeps its place until these functions have returned, also when it
// has ended before. Up to 64 further CONNECTs wait in the order of arrival, one for each
// namespace, and one more is refused with the message "too many concurrent connects". So is
// one whose credentials exceed HandlerQueueBytes together with those of the CONNECTs that
// wait or run; with a rule of Server.NamespaceFunc a name that is not registered counts as they do. A
// CONNECT that has waited for ConnectTimeout closes the connection with "handler queue full", and the
// client connects again. MaxConcurrentConnects therefore has to fit the namespaces that a client
// opens at once and the time of their middleware: a client for which that takes longer reconnects
// without end.
//
// HandlerQueueEvents and HandlerQueueBytes bound the events of one socket that have arrived and
// not started, because the handler of an earlier event runs. The queue takes memory only while
// events wait. One event more closes the connection of the client, with all its sockets and the
// reason "handler queue full"; a Node client connects again. The events have to fit that a
// client sends while its slowest handler runs, and those that it sends in one go, for example
// when it connects again, because they can arrive faster than handlers run.
//
// HandlerQueueBytes is the memory bound. It counts the payloads and attachments and not what
// the server keeps for each event: about 130 bytes, and up to 3 KB for one with 64
// attachments, thus at most about 3 MB more for a socket with the default limits.
//
// The event whose handler runs is not in the queue and counts in neither. While it runs, a
// typed handler holds its payload as T, which can take many times the bytes of its JSON: for an
// event of 1 MiB, 4 MB as a []int and 23 MB as an any that is a list of empty objects.
// Namespace.OnRaw holds the arguments as they arrived, up to 17 MB. MaxEventBytes bounds the
// JSON.
//
// A handler, OnError or OnDisconnect that runs on after its socket has ended is bounded too:
// when a 65th such socket of one client connection ends, the connection closes with the same
// reason. Each of these handlers holds its event, so handlers that ignore the end of their
// context let one client connection hold up to 65 of the events above, with the default limits
// more than 1 GB.
//
// AckTimeout bounds the wait of Socket.RequestAck and AckEvent.EmitWithAck, from their call. A
// socket has at most MaxPendingAcks of them at a time, and one more returns
// ErrTooManyPendingAcks.
//
// ConnectTimeout bounds the middleware and OnConnect of one CONNECT together, and with them what a
// rule of Server.NamespaceFunc does for it before. When it expires, the client gets a CONNECT_ERROR;
// a Node client then does not try again by itself.
//
// MaxAttachments bounds an event or acknowledgement in both directions. The default admits more
// than a Node peer does: socket.io-parser 4.2.7 and 4.2.8 take at most 10 attachments, and 4.2.8
// at most 100 elements of the array of an event, its name included, or of an acknowledgement. A
// Node client that gets more closes the connection with "parse error" and connects again, and
// this server sees only "transport close". When every connection gets such an event, for example
// in OnConnect, the client reconnects without end. Send at most 10 values of type Binary in one
// message to a Node client, or one Binary that holds them all.
//
// The JSON of a message nests at most 64 levels of arrays and objects in both directions. The
// array of the event or acknowledgement is one of them, and so is the object that stands for a
// Binary. This limit has no option. A client that sends more levels ends its session with "parse
// error"; an event to send that has more is refused with parser.ErrDepth, and the session goes on.
// Node has no limit for a message without attachments; socket.io-parser 4.2.8, and not 4.2.7,
// refuses a message with attachments in which a value other than 0, null, false and "" is inside
// more than 100 arrays and objects, the array of the event or acknowledgement included; it does
// not look inside the object that stands for a Binary.
//
// Engine.MaxPayload limits a message besides MaxEventBytes, and a larger MaxEventBytes alone
// admits no larger envelope or attachment: a raised maxHttpBufferSize of a Node server
// becomes both of them. Above 8 MiB raise HandlerQueueBytes and OutboundQueueBytes too: a
// message that is larger than the queue closes the connection, also when the queue is empty. Each
// of them has to be MaxEventBytes at least, and more for a client whose messages wait. When
// Engine.MaxPayload is zero, the MaxPayload of the websocket.Transport that the
// server uses applies, 1 MiB by default: the last one in Engine.Transports, or
// websocket.Default when that is empty.
//
// To send, the envelope with its type byte and each attachment have to fit in it, over
// polling too. A message that does not fit returns ErrMessageTooLarge and the session stays
// open. Only a transport of another type that carries less closes the session of a message
// it refuses, with "transport error".
//
// On arrival the transport applies Engine.MaxPayload before MaxEventBytes is checked:
// over websocket to a message with its type byte, over polling to the body of a request, in
// which attachments are base64. docs/V2_PROTOCOL.md has the reasons with which the session
// then ends.
//
// The server calls the handler of Logger while it holds none of its locks, but also on the
// goroutine that reads the connection of a client. A handler that blocks delays the
// heartbeat of that client, whose session can end with "ping timeout". One that ends that
// goroutine with runtime.Goexit ends the session with "transport error".
// A handler can call the server and its sockets, but a Shutdown called from it can wait for
// the session whose record it handles, until its ctx ends.
type Options struct {
	Logger                *slog.Logger
	Engine                engineio.Options
	Hooks                 *Hooks
	PreviewExclude        []string       // namespaces without payload previews; default none.
	Adapter               AdapterFactory // default MemoryAdapter.
	AckTimeout            time.Duration  // default 30 s; an earlier caller deadline wins.
	OutboundQueueGroups   int            // default 1024 complete message groups, across all namespaces of a session.
	OutboundQueueBytes    int            // default 8 MiB including attachments, across a session.
	HandlerQueueEvents    int            // default 1024 events per namespace socket.
	HandlerQueueBytes     int            // default 8 MiB per namespace socket including attachments; also for the credentials of the pending CONNECTs of a session.
	MaxPendingAcks        int            // default 128 per namespace socket.
	MaxAttachments        int            // default 64 per reconstructed event.
	MaxEventBytes         int            // default 1 MiB per reconstructed event including attachments.
	AttachmentTimeout     time.Duration  // default 10 s to assemble a binary event.
	MaxConcurrentConnects int            // default 4 CONNECTs per Engine.IO session whose callbacks run; 64 more wait.
	ConnectTimeout        time.Duration  // default 10 s for the callbacks of a CONNECT (DynamicNamespace included), and for its wait before them.
}

// Normalize returns a copy of o with the defaults applied. It validates Engine, rejects negative
// budgets and names in PreviewExclude that no namespace can have, and writes the other names as
// Namespace.Name returns them. It copies values only: it does not call user callbacks,
// resolve loggers, change the application's default logger or enforce limits.
func (o Options) Normalize() (Options, error) {
	engine, err := o.Engine.Normalize()
	if err != nil {
		return Options{}, fmt.Errorf("engine options: %w", err)
	}
	o.Engine = engine
	counts := []struct {
		name     string
		value    *int
		fallback int
	}{
		{"OutboundQueueGroups", &o.OutboundQueueGroups, 1024},
		{"OutboundQueueBytes", &o.OutboundQueueBytes, 8 << 20},
		{"HandlerQueueEvents", &o.HandlerQueueEvents, 1024},
		{"HandlerQueueBytes", &o.HandlerQueueBytes, 8 << 20},
		{"MaxPendingAcks", &o.MaxPendingAcks, 128},
		{"MaxAttachments", &o.MaxAttachments, 64},
		{"MaxEventBytes", &o.MaxEventBytes, 1 << 20},
		{"MaxConcurrentConnects", &o.MaxConcurrentConnects, 4},
	}
	for _, c := range counts {
		if *c.value < 0 {
			return Options{}, fmt.Errorf("socketio: %s must not be negative", c.name)
		}
		if *c.value == 0 {
			*c.value = c.fallback
		}
	}
	durations := []struct {
		name     string
		value    *time.Duration
		fallback time.Duration
	}{
		{"AckTimeout", &o.AckTimeout, 30 * time.Second},
		{"AttachmentTimeout", &o.AttachmentTimeout, 10 * time.Second},
		{"ConnectTimeout", &o.ConnectTimeout, 10 * time.Second},
	}
	for _, d := range durations {
		if *d.value < 0 {
			return Options{}, fmt.Errorf("socketio: %s must not be negative", d.name)
		}
		if *d.value == 0 {
			*d.value = d.fallback
		}
	}
	o.PreviewExclude = slices.Clone(o.PreviewExclude)
	for i, name := range o.PreviewExclude {
		name = namespaceName(name)
		// Of a CONNECT without data the parser checks only the name.
		if _, _, err := parser.Encode(parser.Packet{Type: parser.Connect, Namespace: name}, parser.Limits{MaxEventBytes: len(name) + 2}); err != nil {
			return Options{}, fmt.Errorf("socketio: PreviewExclude: %q cannot be the name of a namespace", name)
		}
		o.PreviewExclude[i] = name
	}
	return o, nil
}

// namespaceName returns the full form of the name of a namespace: "" is "/", and a name without
// the leading slash gets one.
func namespaceName(name string) string {
	if !strings.HasPrefix(name, "/") {
		return "/" + name
	}
	return name
}

// SocketInfo identifies a namespace socket in hook calls. SID is that of the Engine.IO session,
// as in engineio.SessionInfo. SocketID is empty for a CONNECT that got no socket, and in ConnectStart
// for one whose dynamic namespace has to be found first. Pattern is DynamicNamespace.Pattern of the
// rule that has created the namespace or, in ConnectEnd, has matched its name, and empty for a
// namespace of the application. Metrics use it in place of Namespace, which a client has chosen.
type SocketInfo struct{ SID, SocketID, Namespace, Pattern string }

// EventInfo describes an inbound event. AckID is valid when NeedAck is set: the client asked for
// an acknowledgement. HandlerFound says that Event.Handle or AckEvent.Handle
// has registered a handler for its name; it is false for an event that Namespace.OnRaw gets,
// whose name the client has chosen.
type EventInfo struct {
	Socket                SocketInfo
	Event                 string
	AckID                 uint64
	NeedAck, HandlerFound bool
}

// EventResult is the terminal notification of an inbound event. Result is one of the
// EventResult constants. AckQueued says that an acknowledgement was queued, not that the client
// has received it.
type EventResult struct {
	Result    string
	Err       error
	AckQueued bool
	Duration  time.Duration
}

// EmitInfo describes an outbound emit. AckID is that of a request for an acknowledgement, so it is
// valid in EmitStart and EmitEnd only.
type EmitInfo struct {
	Socket SocketInfo
	Event  string
	AckID  uint64
}

// BroadcastInfo describes a broadcast: the selection of a BroadcastOperator. Pattern is
// Namespace.Pattern.
type BroadcastInfo struct {
	Namespace, Event string
	Rooms, Except    []Room
	Local            bool
	Pattern          string
}

// AdapterMessage describes one adapter publication or receipt. Kind is one of the
// AdapterMessage constants. An adapter copies Pattern from Namespace.Pattern.
type AdapterMessage struct {
	Namespace, Kind string
	Bytes           int
	Pattern         string
}

// Hooks are the observer callbacks of a Server. A nil *Hooks and a nil field mean no observer.
// docs/OBSERVABILITY.md states the contract; in short:
//
//   - Each of the six Start hooks has exactly one End hook, whose context derives from the one
//     that the Start hook returned, which must not be nil.
//   - The hooks run under no lock of the server, on the goroutine that has the event. They must
//     not panic, must return soon and must not wait for another event of the client. They can
//     call the server and its sockets: Event.Emit only queues.
//   - What they get is borrowed for the call; a hook that keeps it must copy it. A client chooses
//     the names of the dynamic namespaces and of the events that it sends, whose length only
//     Options.MaxEventBytes bounds.
//   - A hook is no error handler: an error that EventEnd gets still goes to Namespace.OnError or
//     to the log.
//
// The server calls all but the four Adapter hooks, which an adapter of another module calls
// through Namespace.Hooks.
type Hooks struct {
	ConnectStart        func(ctx context.Context, s SocketInfo) context.Context
	ConnectEnd          func(ctx context.Context, s SocketInfo, err error, d time.Duration)
	Disconnect          func(ctx context.Context, s SocketInfo, reason string, d time.Duration)
	EventStart          func(ctx context.Context, e EventInfo) context.Context
	EventEnd            func(ctx context.Context, e EventInfo, r EventResult)
	Emit                func(ctx context.Context, e EmitInfo)
	MessageQueued       func(ctx context.Context, e EmitInfo)
	EmitStart           func(ctx context.Context, e EmitInfo) context.Context
	EmitEnd             func(ctx context.Context, e EmitInfo, err error, rtt time.Duration)
	BroadcastStart      func(ctx context.Context, b BroadcastInfo) context.Context
	BroadcastEnd        func(ctx context.Context, b BroadcastInfo, result BroadcastResult, err error)
	WriteBufferFull     func(ctx context.Context, s SocketInfo)
	AdapterPublishStart func(ctx context.Context, m AdapterMessage) context.Context
	AdapterPublishEnd   func(ctx context.Context, m AdapterMessage, err error, d time.Duration)
	AdapterReceiveStart func(ctx context.Context, m AdapterMessage) context.Context
	AdapterReceiveEnd   func(ctx context.Context, m AdapterMessage, err error, d time.Duration)
}

// The values of EventResult.Result, the results of a CONNECT and of an acknowledgement, the
// values of AdapterMessage.Kind and the results of a message between an adapter and its broker.
// docs/OBSERVABILITY.md says when an operation has which. The fields and parameters of the hooks
// are plain strings.
const (
	EventResultOK          = "ok"
	EventResultError       = "error"
	EventResultNoHandler   = "no_handler"
	EventResultDecodeError = "decode_error"
	EventResultClosed      = "closed"

	ConnectResultOK               = "ok"
	ConnectResultError            = "error"
	ConnectResultUnknownNamespace = "unknown_namespace"

	AckResultOK       = "ok"
	AckResultTimeout  = "timeout"
	AckResultClosed   = "closed"
	AckResultCanceled = "canceled"
	AckResultError    = "error"

	AdapterMessageBroadcast = "broadcast"
	AdapterMessageRequest   = "request"
	AdapterMessageResponse  = "response"

	AdapterResultOK    = "ok"
	AdapterResultError = "error"
)

// The reasons for which a socket ends, as Namespace.OnDisconnect and Hooks.Disconnect get them.
// docs/ROADMAP.md, 2.3 Disconnect reasons, has the causes of each. When code of the application
// closes the engineio connection itself, the reason is engineio.CloseForced or the one that it
// gave.
const (
	DisconnectReasonTransportClose   = string(engineio.CloseTransportClose)
	DisconnectReasonTransportError   = string(engineio.CloseTransportError)
	DisconnectReasonPingTimeout      = string(engineio.ClosePingTimeout)
	DisconnectReasonParseError       = string(engineio.CloseParseError)
	DisconnectReasonShutdown         = string(engineio.CloseServerShuttingDown)
	DisconnectReasonClientDisconnect = "client namespace disconnect"
	DisconnectReasonServerDisconnect = "server namespace disconnect"
	DisconnectReasonConnectTimeout   = "connect timeout"
	DisconnectReasonWriteBufferFull  = "write buffer full"
	DisconnectReasonHandlerQueueFull = "handler queue full"
)
