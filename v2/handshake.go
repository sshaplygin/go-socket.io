package socketio

import (
	"encoding/json"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

// Handshake describes how a socket has connected: the HTTP request that opened its
// Engine.IO session, which an upgrade to websocket does not change, and the CONNECT of its
// namespace. Nothing is redacted: Headers, URL, Query and Auth can hold credentials.
type Handshake struct {
	Headers http.Header     // of the request, with Host
	Time    time.Time       // when the server created the socket
	Address string          // the remote address of the request with its port, as http.Request.RemoteAddr
	XDomain bool            // the request had an Origin header that is not empty
	Secure  bool            // the request came over TLS
	URL     url.URL         // of the request
	Query   url.Values      // of URL; a CONNECT of Socket.IO 5 has none
	Auth    json.RawMessage // the payload of the CONNECT that Middleware gets, nil without one
}

// Handshake returns how the socket has connected. It can be called at any time, also in a
// middleware and after the socket has ended. The caller owns the result: a change of it is
// not seen by a later call. That of a nil or zero Socket is empty.
func (s *Socket) Handshake() Handshake {
	if s == nil || s.ses == nil {
		return Handshake{}
	}
	h := s.request()
	h.Auth = slices.Clone(s.auth)
	return h
}

// request returns Handshake without Auth.
func (s *Socket) request() Handshake {
	r := s.ses.conn.HandshakeRequest()
	headers := r.Header.Clone()
	if headers == nil {
		headers = make(http.Header, 1)
	}
	if r.Host != "" {
		headers.Set("Host", r.Host)
	}
	return Handshake{
		Headers: headers, Time: s.created, Address: r.RemoteAddr,
		XDomain: headers.Get("Origin") != "", Secure: r.TLS != nil, URL: r.URL, Query: r.URL.Query(),
	}
}

// RemoteHeader returns Handshake().Headers: a copy of the header of the request that opened
// the session, with Host.
func (s *Socket) RemoteHeader() http.Header { return s.Handshake().Headers }

// URL returns Handshake().URL, the URL of the request that opened the session.
func (s *Socket) URL() url.URL { return s.Handshake().URL }

// RemoteAddr returns the address of the client on the current transport connection of the
// session: an upgrade to websocket can change it, where Handshake().Address stays. It is nil
// for a nil or zero Socket.
func (s *Socket) RemoteAddr() net.Addr {
	if s == nil || s.ses == nil {
		return nil
	}
	return s.ses.conn.RemoteAddr()
}

// LocalAddr returns the address of the server on the current transport connection of the
// session. Over polling, where each request can have a connection of its own, it is the Host
// that the client asked for. It is nil for a nil or zero Socket.
func (s *Socket) LocalAddr() net.Addr {
	if s == nil || s.ses == nil {
		return nil
	}
	return s.ses.conn.LocalAddr()
}

// dateString is the form of Date.prototype.toString in JavaScript, except that Go writes the
// abbreviation of the zone and JavaScript its long name.
const dateString = "Mon Jan 02 2006 15:04:05 GMT-0700 (MST)"

// remoteHandshake is RemoteSocket.Handshake of a socket. It never changes and is encoded once,
// for the first RemoteSocket: a namespace that is asked for its sockets often would otherwise
// spend most of the time on it (BenchmarkRoomLen).
type remoteHandshake struct {
	once sync.Once
	json json.RawMessage
}

// of returns a copy for the caller to own.
func (r *remoteHandshake) of(s *Socket) json.RawMessage {
	r.once.Do(func() { r.json = encodeHandshake(s.request()) })
	return slices.Clone(r.json)
}

// encodeHandshake returns h with the names and the value forms of Node. The payload of the
// CONNECT is left out here already, because RedactHandshake would drop it.
func encodeHandshake(h Handshake) json.RawMessage {
	address, _, err := net.SplitHostPort(h.Address)
	if err != nil { // a transport or a middleware gave an address without a port
		address = h.Address
	}
	query := make(map[string]string, len(h.Query))
	for key, values := range h.Query {
		query[key] = values[len(values)-1]
	}
	// Neither call fails: each value has an encoding, and it is an object.
	full, _ := json.Marshal(struct {
		Headers map[string]any    `json:"headers"`
		Time    string            `json:"time"`
		Address string            `json:"address"`
		XDomain bool              `json:"xdomain"`
		Secure  bool              `json:"secure"`
		Issued  int64             `json:"issued"`
		URL     string            `json:"url"`
		Query   map[string]string `json:"query"`
	}{
		remoteHeaders(h.Headers), h.Time.Local().Format(dateString), address, h.XDomain, h.Secure,
		h.Time.UnixMilli(), h.URL.RequestURI(), query,
	})
	redacted, _ := RedactHandshake(full)
	return redacted
}

// singleHeaders are the headers of which Node keeps the first value only.
var singleHeaders = []string{
	"age", "authorization", "content-length", "content-type", "etag", "expires", "from", "host",
	"if-modified-since", "if-unmodified-since", "last-modified", "location", "max-forwards",
	"proxy-authorization", "referer", "retry-after", "server", "user-agent",
}

// remoteHeaders returns h as IncomingMessage.headers of Node: lower-case names, and strings
// except for set-cookie, which is an array.
func remoteHeaders(h http.Header) map[string]any {
	headers := make(map[string]any, len(h))
	for name, values := range h {
		name = strings.ToLower(name)
		switch {
		case len(values) == 0:
		case name == "set-cookie":
			headers[name] = values
		case slices.Contains(singleHeaders, name):
			headers[name] = values[0]
		case name == "cookie":
			headers[name] = strings.Join(values, "; ")
		default:
			headers[name] = strings.Join(values, ", ")
		}
	}
	return headers
}
