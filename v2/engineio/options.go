package engineio

import (
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/session"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// Options is options to create a server.
type Options struct {
	// PingTimeout is how long the server waits for the PONG that answers a PING before it
	// closes the session with reason ClosePingTimeout. The first other packet that
	// Conn.NextReader takes during the wait starts it again, once for each PING, as on the Node
	// server, and so does the switch of an upgrade. Without a PONG the session therefore ends
	// within twice PingTimeout of a PING, or three times when it is upgraded in that time. The
	// OPEN packet gives the value to the client: engine.io-client and the Go client close
	// PingInterval + PingTimeout after the last PING that they got, whatever they send.
	// Conn.NextReader says what the reader of the application must do. Zero means 60 s.
	// Normalize rejects a negative value and NewServer treats it as zero, also of PingInterval.
	PingTimeout time.Duration

	// PingInterval is the time from the handshake, and from each PONG that answers a PING, to
	// the next PING. Other packets do not move it. Zero means 20 s.
	PingInterval time.Duration

	// UpgradeTimeout bounds an upgrade: the probe and UPGRADE must both arrive within it
	// of the accept of the upgrade's websocket connection. When it expires that
	// connection is closed and the session stays on polling. It also bounds how long the
	// connection outlives a session that closes between the two. Zero means 10 s, the
	// upgradeTimeout of the Node server; Normalize rejects a negative value and NewServer
	// treats it as zero.
	UpgradeTimeout time.Duration

	// MaxPayload, when positive, replaces the MaxPayload of the server's polling and
	// websocket transports: the limit of a polling POST body in wire bytes and of one
	// websocket message in data bytes, fragments together. The OPEN packet advertises
	// the limit the polling transport enforces. On websocket it also caps the messages
	// the server writes, which polling responses and Node's server do not; a limit
	// below the size of the OPEN packet keeps websocket sessions from opening. Zero
	// keeps the transport values, 1 MiB by default (Node's maxHttpBufferSize is 1e6
	// bytes); Normalize rejects a negative value and NewServer treats it as zero.
	MaxPayload int

	// WriteTimeout, when positive, replaces the WriteTimeout of the server's polling and
	// websocket transports: the bound of each network write of a polling response
	// body, of a websocket message, of the pong or close frame that answers the peer's
	// and of the 101 response. An expired write closes
	// the session with reason "transport error", except that of the answer to a polling
	// POST, that of a poll response that holds only NOOPs and that of the answer to a close
	// frame, which has ended the session with "transport close". A shorter
	// http.Server.WriteTimeout still bounds polling responses, as polling.Transport.WriteTimeout says. Zero keeps
	// the transport values, 10 s by default, where a negative value disables the bound
	// (Node's server has no write timeout); Normalize rejects a negative value and
	// NewServer treats it as zero.
	WriteTimeout time.Duration

	// RequestBodyTimeout, when positive, replaces the RequestBodyTimeout of the server's
	// polling transport, also a negative one, as WriteTimeout does: how long the body of a
	// polling POST can take to arrive. A body that is not complete then is answered with
	// HTTP 408 and closes the session with reason "transport error". A longer limit does not
	// keep a session whose client sends no PONG while the body arrives: the ping timeout ends
	// it first, as polling.Transport.RequestBodyTimeout says. It bounds no request
	// with another method, for which polling.Transport.RequestBodyTimeout names
	// http.Server.ReadTimeout, and nothing on websocket. Zero keeps the transport value, 30 s
	// by default as on the Node server; Normalize rejects a negative value and NewServer
	// treats it as zero. Only a negative polling.Transport.RequestBodyTimeout, with zero here,
	// disables the bound.
	RequestBodyTimeout time.Duration

	// DisableCORS, when true, sets DisableCORS on the server's polling transport: no
	// polling response, the OPTIONS preflight included, carries an Access-Control-*
	// header, whatever CheckOrigin returns. The websocket origin check is unchanged.
	DisableCORS bool

	// Transports are the transports of the server, in the order of upgrades. Empty means
	// polling and websocket with the values of polling.Default and websocket.Default, except
	// that websocket reads through a buffer of 4 KiB for each connection when
	// websocket.Default has no ReadBufferSize. A websocket.Transport given here keeps its
	// own, where zero means unbuffered.
	Transports         []transport.Transport
	SessionIDGenerator session.IDGenerator

	RequestChecker CheckerFunc
	ConnInitor     ConnInitorFunc

	// Logger receives the records of the server, its sessions and its polling
	// connections, those of LoggingHooks included. nil means logger.Log, which writes to the slog.Default() of the time
	// of the record. It chooses the sink only: logger.Level decides what is enabled
	// while it is not logger.LevelUnset (set from SOCKETIO_LOG_LEVEL or by
	// logger.Level.Set), the handler otherwise. The Transports are not changed, so
	// servers can share them. Package logger says on which goroutines a handler runs,
	// what a record can hold, and which connections keep logger.Log.
	Logger *slog.Logger

	// WriteBufferSize was the number of outbound socket.io packets each connection of
	// the v1 socketio.Server or socketio.Client queued (0 and negative meant 64). It
	// is unrelated to websocket.Transport.WriteBufferSize, which counts bytes, and the
	// engine.io server ignores it. Nothing reads it since stage 2.0 removed the v1 root
	// runtime; socketio.Options.OutboundQueueGroups replaces it. Temporary v1 placement.
	WriteBufferSize int

	// Hooks are the observer callbacks. nil means none. NewServer copies the fields. The
	// server chains LoggingHooks of its Logger behind them, so that adding it here would write
	// its records twice.
	Hooks *Hooks

	// PayloadPreviewBytes is the opt-in size of PacketInfo.Preview: 0 disables
	// previews and the accepted range is 0 to 256; NewServer moves another value to the
	// nearest end of it. Previews also need PayloadRedactor, and a consumer when the session
	// opens: a PacketRead or PacketWrite hook for that direction, or logger.LevelTrace enabled
	// in Logger. LevelTrace alone never puts a payload in a record.
	PayloadPreviewBytes int

	// PayloadRedactor returns what a preview can show of a packet. nil disables previews.
	PayloadRedactor PayloadRedactor
}

const maxPreviewBytes = 256

// Normalize validates a copy of the options: the observer fields, and PingInterval, PingTimeout,
// UpgradeTimeout, MaxPayload, WriteTimeout and RequestBodyTimeout, which must not be negative. It fills
// no default, does not invoke user callbacks, resolve loggers or change the application default logger.
func (c Options) Normalize() (Options, error) {
	if c.PayloadPreviewBytes < 0 || c.PayloadPreviewBytes > maxPreviewBytes {
		return Options{}, fmt.Errorf("engineio: PayloadPreviewBytes %d outside 0..%d", c.PayloadPreviewBytes, maxPreviewBytes)
	}
	if c.PingInterval < 0 {
		return Options{}, fmt.Errorf("engineio: negative PingInterval %v", c.PingInterval)
	}
	if c.PingTimeout < 0 {
		return Options{}, fmt.Errorf("engineio: negative PingTimeout %v", c.PingTimeout)
	}
	if c.UpgradeTimeout < 0 {
		return Options{}, fmt.Errorf("engineio: negative UpgradeTimeout %v", c.UpgradeTimeout)
	}
	if c.MaxPayload < 0 {
		return Options{}, fmt.Errorf("engineio: negative MaxPayload %d", c.MaxPayload)
	}
	if c.WriteTimeout < 0 {
		return Options{}, fmt.Errorf("engineio: negative WriteTimeout %v", c.WriteTimeout)
	}
	if c.RequestBodyTimeout < 0 {
		return Options{}, fmt.Errorf("engineio: negative RequestBodyTimeout %v", c.RequestBodyTimeout)
	}
	return c, nil
}

// CheckerFunc is function to check request.
type CheckerFunc func(*http.Request) (http.Header, error)

// ConnInitorFunc is called on the goroutine of the request with the connection of a new session.
// Server.Accept returns the connection once it has returned, so it is the place for Conn.SetContext.
// It must not read or write packets: over polling the client gets OPEN, and can poll, only after it.
// Over websocket OPEN does not wait for it, so the hooks of the session can run at the same time. It
// may close the connection: the handshake then fails, over websocket unless OPEN has been
// written. A session whose ConnInitor panics is closed; the panic goes on to the HTTP server.
type ConnInitorFunc func(*http.Request, Conn)

func (c *Options) getLogger() *slog.Logger {
	if c != nil && c.Logger != nil {
		return logger.Wrap(c.Logger)
	}
	return logger.Log
}

func (c *Options) getRequestChecker() CheckerFunc {
	if c != nil && c.RequestChecker != nil {
		return c.RequestChecker
	}
	return defaultChecker
}

func (c *Options) getConnInitor() ConnInitorFunc {
	if c != nil && c.ConnInitor != nil {
		return c.ConnInitor
	}
	return defaultInitor
}

func (c *Options) getPingTimeout() time.Duration {
	if c != nil && c.PingTimeout > 0 {
		return c.PingTimeout
	}
	return time.Minute
}

func (c *Options) getPingInterval() time.Duration {
	if c != nil && c.PingInterval > 0 {
		return c.PingInterval
	}
	return time.Second * 20
}

func (c *Options) getUpgradeTimeout() time.Duration {
	if c != nil && c.UpgradeTimeout > 0 {
		return c.UpgradeTimeout
	}
	return internal.DefaultUpgradeTimeout
}

// defaultReadBufferSize is the ReadBufferSize of the websocket transport of a server without
// Options.Transports. An unbuffered read takes at least two read calls for each frame.
const defaultReadBufferSize = 4 << 10

func (c *Options) getTransport() []transport.Transport {
	if c != nil && len(c.Transports) != 0 {
		return c.Transports
	}
	ws := *websocket.Default
	if ws.ReadBufferSize == 0 {
		ws.ReadBufferSize = defaultReadBufferSize
	}
	return []transport.Transport{polling.Default, &ws}
}

func (c *Options) getSessionIDGenerator() session.IDGenerator {
	if c != nil && c.SessionIDGenerator != nil {
		return c.SessionIDGenerator
	}
	return &session.DefaultIDGenerator{}
}

func defaultChecker(*http.Request) (http.Header, error) {
	return nil, nil
}

func defaultInitor(*http.Request, Conn) {}
