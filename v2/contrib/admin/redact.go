package admin

import (
	"encoding/json"
	"net/url"
	"slices"
	"strings"
	"unicode/utf8"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

const (
	redacted     = "[redacted]"
	redactedJSON = `"` + redacted + `"`
)

// DefaultRedactNames returns the names that a nil Options.RedactNames selects. They are common
// names of credentials; an application with secrets under other names appends those.
func DefaultRedactNames() []string {
	return []string{
		"set-cookie", "referer", "x-api-key", "x-auth-token", "x-csrf-token", "cf-access-jwt-assertion",
		"sec-websocket-key", "access_token", "refresh_token", "id_token", "api_key", "apikey", "auth",
		"jwt", "password", "secret", "session", "token",
	}
}

// redactor turns what the server knows of a socket or an event into what an admin client gets.
// It runs functions of the application, so nobody calls it under a lock or in the callback of
// an observer.
type redactor struct {
	names     []string
	data      func(namespace string, data json.RawMessage) json.RawMessage
	arguments func(namespace, event string, args parser.Arguments) parser.Arguments

	maxPayload int           // Options.MaxPayloadBytes
	limits     parser.Limits // of the server, for a message
}

// newRedactor takes both options after their defaults were applied.
func newRedactor(cfg Options, srv socketio.Options) redactor {
	return redactor{
		names: cfg.RedactNames, data: cfg.RedactData, arguments: cfg.RedactArguments, maxPayload: cfg.MaxPayloadBytes,
		limits: parser.Limits{MaxEventBytes: srv.MaxEventBytes, MaxAttachments: srv.MaxAttachments, MaxDepth: parser.DefaultMaxDepth},
	}
}

// hides reports whether the value of the header or query parameter name is replaced. EqualFold
// also takes the letters outside ASCII that fold to one of a name.
func (r redactor) hides(name string) bool {
	return slices.ContainsFunc(r.names, func(n string) bool { return strings.EqualFold(n, name) })
}

// values replaces the hidden values of an object with headers or query parameters. The result
// is not nil.
func (r redactor) values(values map[string]json.RawMessage) map[string]json.RawMessage {
	if values == nil {
		return map[string]json.RawMessage{}
	}
	for name := range values {
		if r.hides(name) {
			values[name] = json.RawMessage(redactedJSON)
		}
	}
	return values
}

// url replaces the hidden values in the query string of a URL and keeps all other bytes. A name
// that cannot be decoded could be any, so its value is replaced too.
func (r redactor) url(text string) string {
	path, query, ok := strings.Cut(text, "?")
	if !ok {
		return text
	}
	pairs := strings.Split(query, "&")
	for i, pair := range pairs {
		name, _, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		if decoded, err := url.QueryUnescape(name); err != nil || r.hides(decoded) {
			pairs[i] = name + "=" + url.QueryEscape(redacted)
		}
	}
	return path + "?" + strings.Join(pairs, "&")
}

// nests reports whether a message can hold args inside of levels arrays and objects. A value of
// the application need not be valid JSON nor UTF-8, which encoding/json does not check, can be nested
// as deep as a message of its own, and can have an object that Socket.IO takes for a binary attachment.
func (r redactor) nests(levels int, args parser.Arguments) bool {
	limits := r.limits
	limits.MaxDepth -= levels
	return args.Validate(limits) == nil &&
		!slices.ContainsFunc(args.Values, func(v json.RawMessage) bool { return !utf8.Valid(v) })
}
