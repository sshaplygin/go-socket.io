package internal

import (
	"bufio"
	"errors"
	"net/http"
	"reflect"
	"strings"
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

// ReadTimeout returns the ReadTimeout of the http.Server that serves r; zero means none.
func ReadTimeout(r *http.Request) time.Duration {
	if srv, ok := r.Context().Value(http.ServerContextKey).(*http.Server); ok {
		return max(srv.ReadTimeout, 0)
	}
	return 0
}

// BoundBody sets the read deadline of r, whose handler returns before the end of the body, to d or, when
// it is earlier, to that of http.Server.ReadTimeout. Over HTTP/1.1 net/http reads up to 256 KiB of the
// rest after the handler has returned, so without a read deadline a client that stops sending holds
// its connection. The caller has not flushed an answer yet.
//
// replaced is when the caller replaced the deadline of ReadTimeout, which counts from then; the zero
// time means that it is in force. net/http counts it from the start of the request, which nothing
// tells: a deadline in force that comes after d if it counted from now is replaced by d, so the request
// can end later than ReadTimeout by at most the time that its head took. A zero d is no deadline.
//
// BoundBody does nothing to a request without a body, and to a ResponseWriter that does not support
// SetReadDeadline, where the deadline of ReadTimeout is in force.
func BoundBody(w http.ResponseWriter, r *http.Request, replaced, d time.Time) error {
	if r.ContentLength == 0 {
		return nil
	}
	if timeout := ReadTimeout(r); timeout > 0 {
		if replaced.IsZero() {
			if d.IsZero() || time.Now().Add(timeout).Before(d) {
				return nil // in force, and earlier
			}
		} else if own := replaced.Add(timeout); d.IsZero() || own.Before(d) {
			d = own
		}
	}
	if d.IsZero() {
		return nil
	}
	return SetBodyDeadline(w, r, d)
}

// requestBody is the type of the body that net/http gives a request over HTTP/1, except one with
// Expect: 100-continue, whose body has another type and so counts as replaced without a middleware.
var requestBody = func() reflect.Type {
	r, err := http.ReadRequest(bufio.NewReader(strings.NewReader("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\n\r\n")))
	if err != nil {
		return nil // every body then counts as replaced
	}
	return reflect.TypeOf(r.Body)
}()

// ReplacedBody reports whether the body of r is not the one that net/http has given it over HTTP/1, so
// that its end can come before that of the request, or after it.
func ReplacedBody(r *http.Request) bool {
	return reflect.TypeOf(r.Body) != requestBody
}

// closeMargin is far more than a handler needs to return once it has an answer.
const closeMargin = time.Second

// SetBodyDeadline sets the read deadline of a request whose handler is about to return. As soon as
// net/http has the whole body, which a handler with a replaced one cannot see, it reads the connection
// to notice that the client leaves. A deadline that passes before the handler has returned ends that
// read, and with it the context of the connection and of every later request on it. So the answer
// ends an HTTP/1 connection when d has passed, or is near and the body is a replaced one. A
// ResponseWriter that does not support SetReadDeadline is no error.
func SetBodyDeadline(w http.ResponseWriter, r *http.Request, d time.Time) error {
	if err := http.NewResponseController(w).SetReadDeadline(d); err != nil {
		if errors.Is(err, http.ErrNotSupported) {
			return nil
		}
		return err
	}
	if left := time.Until(d); left <= 0 || left < closeMargin && ReplacedBody(r) {
		CloseConnection(w, r)
	}
	return nil
}

// CloseConnection makes the answer to r, which is not written yet, end its HTTP/1 connection. Over HTTP/2
// the header would end the other streams of the connection too, and no request needs it.
func CloseConnection(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor < 2 {
		w.Header().Set("Connection", "close")
	}
}
