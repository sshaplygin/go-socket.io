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
	PingTimeout  time.Duration
	PingInterval time.Duration

	// UpgradeTimeout bounds an upgrade: the probe and UPGRADE must both arrive within it
	// of the accept of the upgrade's websocket connection. When it expires that
	// connection is closed and the session stays on polling. Zero means 10 s, the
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
	// POST, which is only logged. A shorter http.Server.WriteTimeout
	// still bounds polling responses, as polling.Transport.WriteTimeout says. Zero keeps
	// the transport values, 10 s by default, where a negative value disables the bound
	// (Node's server has no write timeout); Normalize rejects a negative value and
	// NewServer treats it as zero.
	WriteTimeout time.Duration

	// DisableCORS, when true, sets DisableCORS on the server's polling transport: no
	// polling response, the OPTIONS preflight included, carries an Access-Control-*
	// header, whatever CheckOrigin returns. The websocket origin check is unchanged.
	DisableCORS bool

	Transports         []transport.Transport
	SessionIDGenerator session.IDGenerator

	RequestChecker CheckerFunc
	ConnInitor     ConnInitorFunc

	// Logger receives errors and diagnostics from the server and the sessions
	// it creates. nil means logger.Log. It chooses the sink only: logger.Level
	// decides what is enabled while it is not logger.LevelUnset (set from
	// SOCKETIO_LOG_LEVEL or by logger.Level.Set), the handler otherwise.
	// Transports, the parser, the packet codec and the client dialer do not
	// have access to Options and keep using logger.Log.
	Logger *slog.Logger

	// WriteBufferSize was the number of outbound socket.io packets each connection of
	// the v1 socketio.Server or socketio.Client queued (0 and negative meant 64). It
	// is unrelated to websocket.Transport.WriteBufferSize, which counts bytes, and the
	// engine.io server ignores it. Nothing reads it since stage 2.0 removed the v1 root
	// runtime; socketio.Options.OutboundQueueGroups replaces it. Temporary v1 placement.
	WriteBufferSize int

	// Hooks are the observer callbacks. nil means none. They are declared but not
	// fired yet (roadmap 2.4E).
	Hooks *Hooks

	// PayloadPreviewBytes is the opt-in size of PacketInfo.Preview: 0 disables
	// capture and the accepted range is 0 to 256. Nothing is captured until stage
	// 2.4E, which also adds the redaction boundary a preview needs.
	PayloadPreviewBytes int
}

// Normalize validates a copy of the options: the observer fields, and UpgradeTimeout,
// MaxPayload and WriteTimeout, which must not be negative. It fills no default, does not invoke user
// callbacks, resolve loggers or change the application default logger.
func (c Options) Normalize() (Options, error) {
	if c.PayloadPreviewBytes < 0 || c.PayloadPreviewBytes > 256 {
		return Options{}, fmt.Errorf("engineio: PayloadPreviewBytes %d outside 0..256", c.PayloadPreviewBytes)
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
	return c, nil
}

// CheckerFunc is function to check request.
type CheckerFunc func(*http.Request) (http.Header, error)

// ConnInitorFunc is function to do after create connection.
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
	if c != nil && c.PingTimeout != 0 {
		return c.PingTimeout
	}
	return time.Minute
}

func (c *Options) getPingInterval() time.Duration {
	if c != nil && c.PingInterval != 0 {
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

func (c *Options) getTransport() []transport.Transport {
	if c != nil && len(c.Transports) != 0 {
		return c.Transports
	}
	return []transport.Transport{
		polling.Default,
		websocket.Default,
	}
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
