package positive

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	sio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/session"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/internal/fixtures/externaladapter"
)

// These callbacks are compile fixtures only, never runtime instrumentation.
var SocketHooks = &sio.Hooks{
	ConnectStart:        func(ctx context.Context, _ sio.SocketInfo) context.Context { return ctx },
	ConnectEnd:          func(context.Context, sio.SocketInfo, error, time.Duration) {},
	Disconnect:          func(context.Context, sio.SocketInfo, string, time.Duration) {},
	EventStart:          func(ctx context.Context, _ sio.EventInfo) context.Context { return ctx },
	EventEnd:            func(context.Context, sio.EventInfo, sio.EventResult) {},
	Emit:                func(context.Context, sio.EmitInfo) {},
	MessageQueued:       func(context.Context, sio.EmitInfo) {},
	EmitStart:           func(ctx context.Context, _ sio.EmitInfo) context.Context { return ctx },
	EmitEnd:             func(context.Context, sio.EmitInfo, error, time.Duration) {},
	BroadcastStart:      func(ctx context.Context, _ sio.BroadcastInfo) context.Context { return ctx },
	BroadcastEnd:        func(context.Context, sio.BroadcastInfo, sio.BroadcastResult, error) {},
	WriteBufferFull:     func(context.Context, sio.SocketInfo) {},
	AdapterPublishStart: func(ctx context.Context, _ sio.AdapterMessage) context.Context { return ctx },
	AdapterPublishEnd:   func(context.Context, sio.AdapterMessage, error, time.Duration) {},
	AdapterReceiveStart: func(ctx context.Context, _ sio.AdapterMessage) context.Context { return ctx },
	AdapterReceiveEnd:   func(context.Context, sio.AdapterMessage, error, time.Duration) {},
}
var EngineHooks = &engineio.Hooks{
	HandshakeStart:  func(ctx context.Context, _ *http.Request) context.Context { return ctx },
	HandshakeEnd:    func(context.Context, engineio.SessionInfo, engineio.HandshakeResult) {},
	RequestRejected: func(context.Context, *http.Request, string, error) {},
	SessionOpen:     func(ctx context.Context, _ engineio.SessionInfo) context.Context { return ctx },
	SessionClose:    func(context.Context, engineio.SessionInfo, engineio.CloseReason, error, time.Duration) {},
	UpgradeStart:    func(ctx context.Context, _ engineio.SessionInfo, _, _ string) context.Context { return ctx },
	UpgradeEnd:      func(context.Context, engineio.SessionInfo, string, string, error) {},
	PacketRead:      func(context.Context, engineio.SessionInfo, engineio.PacketInfo) {},
	PacketWrite:     func(context.Context, engineio.SessionInfo, engineio.PacketInfo) {},
	PingSent:        func(context.Context, engineio.SessionInfo) {},
	PongReceived:    func(context.Context, engineio.SessionInfo, time.Duration) {},
}

// ComposeContracts adds a second logger to the records of the server, which has those of l itself.
func ComposeContracts(l, audit *slog.Logger) sio.Options {
	assertType[engineio.PacketInfo](engineio.PacketInfo{Type: packet.MESSAGE, Frame: frame.String, Bytes: 7})
	assertType[sio.RemoteSocket](sio.RemoteSocket{
		ID: "socket", Rooms: []sio.Room{"socket", "room"},
		Handshake: json.RawMessage(`{}`), Data: json.RawMessage(`null`),
	})
	assertType[sio.BroadcastOptions](sio.BroadcastOptions{
		Rooms: []sio.Room{"room"}, Except: []sio.Room{"excluded"}, Flags: sio.BroadcastFlags{Local: true, Volatile: true},
	})
	return sio.Options{
		Logger: l, Adapter: externaladapter.New, Hooks: sio.ChainHooks(SocketHooks, sio.LoggingHooks(audit)),
		PreviewExclude: []string{"/admin"},
		Engine: engineio.Options{
			Logger: l, Hooks: engineio.ChainHooks(EngineHooks, engineio.LoggingHooks(audit)),
			PayloadPreviewBytes: 128, PayloadRedactor: RedactMessages,
			RequestBodyTimeout: time.Minute,
		},
	}
}

// RedactMessages is an engineio.PayloadRedactor that shows the first bytes of the control packets.
func RedactMessages(p engineio.PacketPayload) []byte {
	assertType[engineio.PacketPayload](engineio.PacketPayload{SID: p.SID, Direction: engineio.DirectionIn, Type: p.Type, Frame: p.Frame, Payload: p.Payload})
	if p.Type == packet.MESSAGE || p.Direction == engineio.DirectionOut {
		return nil
	}
	return p.Payload
}

// Observed maps what the hooks get to the label of a metric.
func Observed(d engineio.Direction, upgrade error, reason string) string {
	switch engineio.UpgradeResult(upgrade) {
	case engineio.UpgradeResultOK, engineio.UpgradeResultTimeout, engineio.UpgradeResultRejected,
		engineio.UpgradeResultClosed, engineio.UpgradeResultError:
	}
	switch reason {
	case engineio.RejectBadEIO, engineio.RejectBadTransport, engineio.RejectChecker, engineio.RejectUnknownSID,
		engineio.RejectBadHandshakeMethod, engineio.RejectAccept, engineio.RejectNoHijacker, engineio.RejectInit,
		engineio.RejectBadUpgrade, engineio.RejectBadMethod, engineio.RejectFlush, engineio.RejectFlushAgain,
		engineio.RejectContentType, engineio.RejectTooLarge, engineio.RejectPost, engineio.RejectServerClosed:
		return reason
	}
	return d.String()
}

// ObservedSocket maps what the hooks of the Socket.IO layer get to the label of a metric.
func ObservedSocket(connect, publish error, reason string) string {
	switch {
	case errors.Is(connect, sio.ErrUnknownNamespace):
		return sio.ConnectResultUnknownNamespace
	case publish != nil:
		return sio.AdapterResultError
	}
	switch reason {
	case sio.DisconnectReasonTransportClose, sio.DisconnectReasonTransportError, sio.DisconnectReasonPingTimeout,
		sio.DisconnectReasonParseError, sio.DisconnectReasonShutdown, sio.DisconnectReasonClientDisconnect,
		sio.DisconnectReasonServerDisconnect, sio.DisconnectReasonConnectTimeout,
		sio.DisconnectReasonWriteBufferFull, sio.DisconnectReasonHandlerQueueFull:
		return reason
	}
	return sio.AdapterResultOK
}

// Lifecycle covers the optional interfaces of an engineio.Conn.
func Lifecycle(c engineio.Conn) error {
	l, ok := c.(engineio.Lifecycle)
	if !ok {
		return c.Close()
	}
	assertType[context.Context](l.LifetimeContext())
	opened := l.HandshakeRequest()
	assertType[engineio.HandshakeRequest](opened)
	assertType[session.HandshakeRequest](opened) // the same type
	assertType[url.URL](opened.URL)
	assertType[http.Header](opened.Header)
	assertType[*tls.ConnectionState](opened.TLS)
	assertType[[2]string]([2]string{opened.Host, opened.RemoteAddr})
	if w, ok := c.(engineio.BatchWriter); ok {
		n, err := w.WriteBatch(func() []payload.Packet {
			return []payload.Packet{{Frame: frame.String, Type: packet.MESSAGE, Data: []byte("2[]")}}
		})
		assertType[int](n)
		if err != nil && !errors.Is(err, errors.ErrUnsupported) {
			return err
		}
	}
	if l.CloseReason() != "" {
		return nil
	}
	l.SetCloseReason(string(engineio.CloseForced))
	return l.CloseWithReason(string(engineio.CloseParseError))
}

// Dialer covers the options of the Engine.IO client.
func Dialer(l *slog.Logger) *client.Dialer {
	return &client.Dialer{HandshakeTimeout: time.Second, Logger: l}
}

// DialSession covers a dial that ctx ends, and the optional interface of its connection.
func DialSession(ctx context.Context, d *client.Dialer, addr string) (string, time.Duration, error) {
	c, err := d.DialContext(ctx, addr, http.Header{})
	if err != nil {
		return "", 0, err
	}
	if s, ok := c.(client.SessionState); ok {
		return s.CloseReason(), s.PingTimeout(), c.Close()
	}
	return "", 0, c.Close()
}

// DialWebsocket covers a dial of the transport alone.
func DialWebsocket(ctx context.Context, u *url.URL) (transport.Conn, error) {
	return websocket.Default.DialContext(ctx, u, nil)
}

// sessionCloser is a client connection that tells the server when the session ends.
type sessionCloser struct{ transport.Conn }

func (sessionCloser) CloseSession() error { return nil }

var _ client.SessionCloser = sessionCloser{}
