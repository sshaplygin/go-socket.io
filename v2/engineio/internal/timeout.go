package internal

import (
	"errors"
	"net/http"
	"time"
)

// DefaultWriteTimeout bounds one network write of a transport whose WriteTimeout is
// zero.
const DefaultWriteTimeout = 10 * time.Second

// WriteTimeout resolves the WriteTimeout field of a transport: zero means
// DefaultWriteTimeout, and a negative value means no bound, returned as zero.
func WriteTimeout(d time.Duration) time.Duration {
	if d == 0 {
		return DefaultWriteTimeout
	}
	return max(d, 0)
}

// BoundBody sets the read deadline of r, whose handler returns before the end of the body, to d or, when
// it is earlier, to that of http.Server.ReadTimeout. Over HTTP/1.1 net/http reads up to 256 KiB of the
// rest after the handler has returned and before the answer leaves, so without a read deadline a
// client that stops sending holds its connection. The caller has not written the answer yet.
// replaced is when the caller replaced the deadline of ReadTimeout; the zero time means that it is
// in force. A zero d is no deadline. BoundBody does nothing to a request without a body, and to a
// ResponseWriter that does not support SetReadDeadline, where the deadline of ReadTimeout is in force.
func BoundBody(w http.ResponseWriter, r *http.Request, replaced, d time.Time) error {
	if r.ContentLength == 0 {
		return nil
	}
	if srv, ok := r.Context().Value(http.ServerContextKey).(*http.Server); ok && srv.ReadTimeout > 0 {
		if replaced.IsZero() {
			if d.IsZero() || time.Now().Add(srv.ReadTimeout).Before(d) {
				return nil // net/http counts from the start of the request, so its deadline is earlier still
			}
		} else if own := replaced.Add(srv.ReadTimeout); d.IsZero() || own.Before(d) {
			d = own
		}
	}
	if d.IsZero() {
		return nil
	}
	if err := http.NewResponseController(w).SetReadDeadline(d); !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}
