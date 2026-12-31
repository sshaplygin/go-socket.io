package internal

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"regexp"
)

// SetLogger gives conn, a connection that a polling transport has accepted or dialed, the
// logger of its server or client, before any other goroutine sees conn. It does nothing for
// another connection: the websocket transport logs nothing, and a transport of the
// application has its own logger. Package polling sets it; engineio.Server and client.Dialer
// call it.
var SetLogger func(conn io.Closer, log *slog.Logger)

// credentials matches the user information, the query and the fragment of the URLs in an
// error text. net/http quotes a URL, so the match ends at the closing quote, and without
// one at the end of the text.
var credentials = regexp.MustCompile(`[^\s"/]*@|[?#](?:\\.|[^"\\])*`)

// unparsed matches what follows the beginning of the text of a URL that does not parse. The
// reason quotes parts of the URL, which need not look like user information or a query.
var unparsed = regexp.MustCompile(`(?s)(failed to parse Location header|parse) ".*`)

// maxRedactBytes bounds the text that is searched for credentials: a peer chooses the length of
// a URL in it. It is far more than package logger leaves of the result.
const maxRedactBytes = 8 << 10

// unfinished matches the end of a cut text that can be user information without its "@".
var unfinished = regexp.MustCompile(`[^\s"/]*$`)

// ClientLogger returns log for the records of a client. The error of an HTTP request has the
// URL in its text, whose user information and query can hold credentials, and a connection
// keeps such an error and returns it later, from the Close of a reader too. The logger
// therefore redacts every error of every record, and a client logs through no other one. A
// logger that ClientLogger returned is returned unchanged.
func ClientLogger(log *slog.Logger) *slog.Logger {
	if _, ok := log.Handler().(redactHandler); ok {
		return log
	}
	return slog.New(redactHandler{log.Handler()})
}

// redactHandler gives next the records with their errors redacted.
type redactHandler struct{ next slog.Handler }

func (h redactHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h redactHandler) Handle(ctx context.Context, r slog.Record) error {
	redacted := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	r.Attrs(func(a slog.Attr) bool {
		redacted.AddAttrs(redactAttr(a))
		return true
	})
	return h.next.Handle(ctx, redacted)
}

func (h redactHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return redactHandler{h.next.WithAttrs(redactAttrs(attrs))}
}

func (h redactHandler) WithGroup(name string) slog.Handler {
	return redactHandler{h.next.WithGroup(name)}
}

// redactAttr returns a, with an error value replaced by its loggedError, also when a LogValuer
// or a group holds it.
func redactAttr(a slog.Attr) slog.Attr {
	err, ok := a.Value.Any().(error)
	if !ok { // an error that is a LogValuer too keeps its text
		a.Value = a.Value.Resolve()
		err, ok = a.Value.Any().(error)
	}
	switch {
	case ok:
		a.Value = slog.AnyValue(redact(err))
	case a.Value.Kind() == slog.KindGroup:
		a.Value = slog.GroupValue(redactAttrs(a.Value.Group())...)
	}
	return a
}

func redactAttrs(attrs []slog.Attr) []slog.Attr {
	redacted := make([]slog.Attr, len(attrs))
	for i, a := range attrs {
		redacted[i] = redactAttr(a)
	}
	return redacted
}

// redact returns err without the credentials of the URLs in its text. The result matches with
// errors.Is what err matches, and it does not unwrap to err, so that a handler that prints
// the chain does not find the URL either. An error whose Error method panics, as that of a
// nil pointer can, is returned unchanged: it has no text.
func redact(err error) (redacted error) {
	defer func() {
		if recover() != nil {
			redacted = err
		}
	}()
	return loggedError{text: redactText(err.Error()), err: err}
}

// redactText returns text without credentials. A text longer than maxRedactBytes ends with
// "..." at the last place before that where no user information can be cut in two.
func redactText(text string) string {
	cut := len(text) > maxRedactBytes
	if cut {
		text = unfinished.ReplaceAllString(text[:maxRedactBytes], "")
	}
	text = credentials.ReplaceAllString(unparsed.ReplaceAllString(text, "$1"), "")
	if cut {
		text += "..."
	}
	return text
}

type loggedError struct {
	text string
	err  error
}

func (e loggedError) Error() string        { return e.text }
func (e loggedError) Is(target error) bool { return errors.Is(e.err, target) }
