package polling

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/internal/eio"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

func init() {
	internal.SetLogger = func(conn io.Closer, log *slog.Logger) {
		switch c := conn.(type) {
		case *serverConn:
			c.log = log
		case *clientConn:
			c.log = internal.ClientLogger(log)
		}
	}
	internal.SetHandshake = func(conn io.Closer, r *http.Request) {
		if c, ok := conn.(*serverConn); ok {
			c.opens.Store(r)
		}
	}
	eio.SetCloseTimeout = func(conn io.Closer, bound time.Duration) {
		if c, ok := conn.(*clientConn); ok {
			c.bound = bound
		}
	}
	internal.SetRejected = func(conn io.Closer, rejected func(*http.Request, string, error)) {
		if c, ok := conn.(*serverConn); ok {
			c.onRejected = rejected
		}
	}
}

// Transport is the transport of polling.
type Transport struct {
	Client      *http.Client
	CheckOrigin func(r *http.Request) bool

	// MaxPayload limits, in wire bytes, one body this transport reads: a POST on
	// the server, a GET response (the open response included) on the client; a
	// client response over it ends the session with payload.ErrTooLarge. On the client it also
	// bounds the bodies of its POSTs until the server advertises its own
	// maxPayload. Zero means payload.DefaultMaxPayload.
	MaxPayload int

	// WriteTimeout bounds, on the server only, the write of each response body, which is
	// sent with its Content-Length and flushed. When the bound passes during the write,
	// or has passed before it, the transport sets a write deadline in the past through
	// http.ResponseController, which fails the write at once, so that a body whose bound
	// has passed is not sent; it never sets a later deadline. The deadline that
	// http.Server.WriteTimeout gives the response therefore still applies when it is
	// earlier: over HTTP/1.x net/http counts it from the end of the request headers, over
	// HTTP/2 from the start of the stream, so it also covers the wait of a long poll. A
	// deadline set through the connection's SetWriteDeadline also applies; the earliest
	// wins. The write is bounded only when the ResponseWriter supports SetWriteDeadline
	// through http.ResponseController: a wrapper without an Unwrap method leaves it
	// unbounded. An expired write of a poll response ends the session, unless the response
	// holds only NOOPs; an expired write of the answer to a POST is only logged, and the
	// session continues. The wait for the client's next poll is not a write and is not
	// bounded by WriteTimeout. The Go client's requests stay bounded by its Client. Zero means 10 s; a negative value means no bound.
	WriteTimeout time.Duration

	// RequestBodyTimeout bounds, on the server only, how long the body of a POST can take to arrive,
	// from the start of the read, when the server has the head of the request. It is the
	// httpRequestBodyTimeout of the Node server. A body that is not complete then is dropped: the POST is
	// answered with HTTP 408, its connection ends, and the session closes with reason "transport
	// error" and an error whose text contains "http request timeout". Zero means 30 s; a negative
	// value means no bound. Without one MaxPayload still bounds the size of a body, and the heartbeat its time: a client
	// cannot send a PONG beside its upload, because a second POST ends the session, so the body must be
	// complete before the ping timeout.
	//
	// The read ends at the read deadline of the session, PingInterval + PingTimeout after its last move,
	// when that is earlier; the end of the session alone does not end it. During the read both
	// replace http.Server.ReadTimeout, which would otherwise cut a shorter upload. They apply only when
	// the ResponseWriter supports SetReadDeadline through http.ResponseController: with a wrapper
	// without an Unwrap method http.Server.ReadTimeout alone bounds the read, and nothing when it is
	// zero.
	//
	// RequestBodyTimeout bounds the bodies of POSTs only. Over HTTP/1.1 the answer to a GET or
	// OPTIONS request that announces a body, a handshake or a poll included, waits for that body, and
	// only http.Server.ReadTimeout bounds this: a server with untrusted clients needs both.
	// ReadTimeout does not end a poll that waits and has no body.
	//
	// engineio.NewServer copies the value with the transport, so a later change does not reach
	// the server. A positive engineio.Options.RequestBodyTimeout replaces it in the copy, also when it
	// is negative. A server without the bound, whose other values are those of an empty
	// Options.Transports:
	//
	//	engineio.Options{Transports: []transport.Transport{
	//		&polling.Transport{RequestBodyTimeout: -1},
	//		&websocket.Transport{ReadBufferSize: 4 << 10},
	//	}}
	RequestBodyTimeout time.Duration

	// DisableCORS, on the server, keeps every Access-Control-* header off the polling
	// responses, the OPTIONS preflight included, whatever CheckOrigin returns, so that
	// CORS headers written in front of the server stand. The Go client ignores it.
	DisableCORS bool
}

// Default is the default transport.
var Default = &Transport{
	Client: &http.Client{
		Timeout: time.Minute,
	},
	CheckOrigin: nil,
}

// Name is the name of transport.
func (t *Transport) Name() string {
	return "polling"
}

// Accept accepts a http request and create Conn.
func (t *Transport) Accept(w http.ResponseWriter, r *http.Request) (transport.Conn, error) {
	conn := newServerConn(t, r)
	return conn, nil
}

// Dial dials connection to url.
func (t *Transport) Dial(u *url.URL, requestHeader http.Header) (transport.Conn, error) {
	query := u.Query()
	query.Set("transport", t.Name())
	u.RawQuery = query.Encode()

	client := t.Client
	if client == nil {
		client = Default.Client
	}

	conn, err := dial(client, u, requestHeader, t.MaxPayload)
	if err != nil {
		return nil, err // not the nil *clientConn, which would be a Conn that is not nil
	}
	return conn, nil
}

func dial(client *http.Client, url *url.URL, requestHeader http.Header, maxPayload int) (*clientConn, error) {
	if client == nil {
		client = &http.Client{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, "", url.String(), nil)
	if err != nil {
		cancel()
		return nil, err
	}
	for k, v := range requestHeader {
		req.Header[k] = v
	}
	// Engine.IO v4 polling bodies are always text; binary packets are base64.
	req.Header.Set("Content-Type", contentType)

	// Until the open packet advertises the server's maxPayload, the POSTs are
	// bound by the transport's limit.
	if maxPayload <= 0 {
		maxPayload = payload.DefaultMaxPayload
	}

	return &clientConn{
		Payload:    payload.New(maxPayload, maxPayload),
		log:        internal.ClientLogger(logger.Log),
		bound:      closeTimeout,
		httpClient: client,
		request:    *req,
		ctx:        ctx,
		cancel:     cancel,
		sendFailed: make(chan struct{}),
	}, nil
}
