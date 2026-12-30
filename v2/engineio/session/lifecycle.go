package session

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/url"
)

// HandshakeRequest is a copy of the HTTP request that opened a session. The caller must
// not modify what it refers to: every call of Session.HandshakeRequest returns the same
// Header and TLS.
type HandshakeRequest struct {
	URL        url.URL
	Header     http.Header // without Host, which net/http keeps in the field of that name
	Host       string
	RemoteAddr string
	TLS        *tls.ConnectionState // nil without TLS
}

// setHandshake keeps what the session needs of r, the request that opens it, and the values of
// ctx, the context of its handshake.
func (s *Session) setHandshake(ctx context.Context, r *http.Request) {
	s.lifetime = context.WithoutCancel(ctx)
	s.handshake = HandshakeRequest{
		URL: *r.URL, Header: r.Header.Clone(), Host: r.Host, RemoteAddr: r.RemoteAddr, TLS: r.TLS,
	}
}

// LifetimeContext implements engineio.Lifecycle.
func (s *Session) LifetimeContext() context.Context {
	if s.isOpen.Load() {
		return s.inside
	}
	if s.lifetime == nil { // no server created the session
		return context.Background()
	}
	return s.lifetime
}

// CloseReason implements engineio.Lifecycle.
func (s *Session) CloseReason() string {
	if c := s.cause.Load(); c != nil {
		return c.reason
	}
	return ""
}

// CloseWithReason implements engineio.Lifecycle.
func (s *Session) CloseWithReason(reason string) error {
	if reason == "" {
		reason = reasonForcedClose
	}
	return s.close(reason)
}

// SetCloseReason implements engineio.Lifecycle.
func (s *Session) SetCloseReason(reason string) {
	if reason != "" {
		s.observe(reason, nil)
	}
}

// HandshakeRequest implements engineio.Lifecycle.
func (s *Session) HandshakeRequest() HandshakeRequest { return s.handshake }
