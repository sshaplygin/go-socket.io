package internal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// errHandler keeps the attribute err of the last record, also one of With.
type errHandler struct{ err *any }

func (errHandler) Enabled(_ context.Context, l slog.Level) bool { return l >= slog.LevelInfo }
func (h errHandler) Handle(_ context.Context, r slog.Record) error {
	r.Attrs(h.keep)
	return nil
}
func (h errHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	for _, a := range attrs {
		h.keep(a)
	}
	return h
}
func (h errHandler) WithGroup(string) slog.Handler { return h }
func (h errHandler) keep(a slog.Attr) bool {
	if a.Key == "err" {
		*h.err = a.Value.Any()
	}
	return true
}

// nilPanics is an error whose Error method panics for a nil pointer. It panics explicitly: a
// nil dereference is a hardware exception on Windows, which can end the process there.
type nilPanics struct{ text string }

func (e *nilPanics) Error() string {
	if e == nil {
		panic("nilPanics: nil receiver")
	}
	return e.text
}

// TestClientLogger: an error in a record has no user information, query or fragment of a URL
// in its text, matches what the original matches, and does not lead to the original.
func TestClientLogger(t *testing.T) {
	var got any
	log := ClientLogger(slog.New(errHandler{&got}))
	require.Same(t, log, ClientLogger(log))
	require.False(t, log.Enabled(context.Background(), slog.LevelDebug), "the level is that of the handler")

	get := func(u string, err error) error { return &url.Error{Op: "Get", URL: u, Err: err} }
	refused := errors.New("dial tcp 127.0.0.1:1: connection refused")
	for _, tc := range []struct {
		err  error
		want string
	}{
		{refused, refused.Error()},
		{get("http://user:pw@host:1/engine.io/?EIO=4&token=x", refused), `Get "http://host:1/engine.io/": ` + refused.Error()},
		{fmt.Errorf("timeout: %w", get("http://host/#x", refused)), `timeout: Get "http://host/": ` + refused.Error()},
		{get(`http://host/?a="b c"`, refused), `Get "http://host/": ` + refused.Error()},
		{get("http://host/", errors.New(`failed to parse Location header "/x?token=%zz": bad`)), `Get "http://host/": failed to parse Location header`},
		{get("http://host/", errors.New(`failed to parse Location header "http://h:pw%zz@x/": parse "http://h:pw%zz@x/": invalid URL escape "%zz"`)), `Get "http://host/": failed to parse Location header`},
		{&url.Error{Op: "parse", URL: "http://user:pw/x@host", Err: errors.New(`invalid port ":pw" after host`)}, "parse"},
		{fmt.Errorf("proxy: %w", &url.Error{Op: "parse", URL: "http://[pw", Err: errors.New("missing ']' in host")}), "proxy: parse"},
		{errors.New(`invalid proxy address "user:pw@host"`), `invalid proxy address "host"`},
		{errors.New("no quotes http://host/x?token=a b"), "no quotes http://host/x"},
	} {
		for name, write := range map[string]func(){
			"record": func() { log.Info("engineio: test", "err", tc.err) },
			"With":   func() { log.With("err", tc.err).Info("engineio: test") },
			"group":  func() { log.WithGroup("g").Info("engineio: test", "err", tc.err) },
		} {
			got = nil
			write()
			require.EqualError(t, got.(error), tc.want, name)
		}
	}

	log.Info("engineio: test", "err", get("http://host/?token=x", io.ErrUnexpectedEOF))
	require.ErrorIs(t, got.(error), io.ErrUnexpectedEOF)
	require.NoError(t, errors.Unwrap(got.(error)), "a handler that prints the chain finds the URL")

	var broken *nilPanics
	log.Info("engineio: test", "err", broken)
	require.Same(t, broken, got)
}

// valuer is a value that is resolved to another one when a handler has the record.
type valuer struct{ v slog.Value }

func (v valuer) LogValue() slog.Value { return v.v }

// TestClientLoggerNested: an error inside groups and LogValuers is redacted too.
func TestClientLoggerNested(t *testing.T) {
	var out strings.Builder
	log := ClientLogger(slog.New(slog.NewTextHandler(&out, nil)))
	secret := &url.Error{Op: "Get", URL: "http://user:pw@host/?token=x", Err: io.EOF}
	for name, value := range map[string]any{
		"group":           slog.GroupValue(slog.Any("err", secret), slog.Int("n", 1)),
		"group in group":  slog.GroupValue(slog.Group("g", "err", secret)),
		"valuer":          valuer{slog.AnyValue(secret)},
		"valuer in group": slog.GroupValue(slog.Any("err", valuer{slog.AnyValue(secret)})),
		"group of valuer": valuer{slog.GroupValue(slog.Any("err", secret))},
	} {
		for with, write := range map[string]func(){
			"record": func() { log.Info("engineio: test", "a", value) },
			"With":   func() { log.With("a", value).Info("engineio: test") },
		} {
			out.Reset()
			write()
			require.Contains(t, out.String(), `"Get \"http://host/\": EOF"`, "%s, %s", name, with)
			require.NotContains(t, out.String(), "pw", "%s, %s", name, with)
			require.NotContains(t, out.String(), "token", "%s, %s", name, with)
		}
	}
}

// TestClientLoggerLongError: a long text is cut before it is redacted. Whatever the cut hits,
// nothing of the user information or of the query is left, and nothing after the cut moves up.
func TestClientLoggerLongError(t *testing.T) {
	const tail = "TAIL"
	for name, text := range map[string]func(pad string) string{
		"user information": func(pad string) string { return pad + ` "http://user:SECRET@host/x": ` + tail },
		"query":            func(pad string) string { return `"http://host/?t=SECRET` + pad + `SECRET": ` + tail },
		"escape in query":  func(pad string) string { return pad + `"http://host/?t=SECRET\"SECRET": ` + tail },
		"no slash":         func(pad string) string { return pad + ` user:SECRET@host ` + tail },
	} {
		for n := maxRedactBytes - 32; n <= maxRedactBytes+2; n++ {
			got := redact(errors.New(text(strings.Repeat("p ", n/2)+strings.Repeat("p", n%2)) + strings.Repeat(" "+tail, 20))).Error()
			for i := 3; i <= len("SECRET"); i++ {
				require.NotContains(t, got, "SECRET"[:i], "%s, %d", name, n)
			}
			require.LessOrEqual(t, len(got), maxRedactBytes+len("..."))
			if name == "query" && n >= maxRedactBytes {
				require.Equal(t, `"http://host/...`, got)
			}
		}
	}
	long := strings.Repeat("user", maxRedactBytes) + "@host"
	require.Equal(t, "...", redact(errors.New(long)).Error())
	require.Equal(t, strings.Repeat("x", maxRedactBytes), redact(errors.New(strings.Repeat("x", maxRedactBytes))).Error(), "a text within the bound is not cut")
}
