package socketio

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// positional is implemented by the pointer to a type that is not one JSON argument. The
// static type of a descriptor decides, not the dynamic type of an interface value, so both
// directions agree.
type positional interface {
	encodeArguments(parser.Limits) (parser.Arguments, error)
	decodeArguments(parser.Arguments, parser.Limits) error
}

// encodeArguments returns the positional arguments of v: two for an Args2, none for a
// struct{} and one for every other type. They share no memory with v.
func encodeArguments[T any](v T, l parser.Limits) (parser.Arguments, error) {
	switch x := any(&v).(type) {
	case positional:
		return x.encodeArguments(l)
	case *struct{}:
		return parser.Arguments{}, nil
	}
	args, err := parser.JSON[T](l).Encode(v)
	if err != nil {
		return parser.Arguments{}, limitError(err)
	}
	return args, nil
}

// decodeArguments is the inverse of encodeArguments. A struct{} accepts any arguments.
func decodeArguments[T any](args parser.Arguments, l parser.Limits) (T, error) {
	var v T
	switch x := any(&v).(type) {
	case positional:
		err := x.decodeArguments(args, l)
		return v, err
	case *struct{}:
		return v, nil
	}
	return parser.JSON[T](l).Decode(args)
}

// Each element is one JSON argument, also when its type is a struct{} or an Args2.
func (a *Args2[A, B]) encodeArguments(l parser.Limits) (parser.Arguments, error) {
	first, err := parser.JSON[A](l).Encode(a.First)
	if err != nil {
		return parser.Arguments{}, limitError(err)
	}
	second, err := parser.JSON[B](l).Encode(a.Second)
	if err != nil {
		return parser.Arguments{}, limitError(err)
	}
	return parser.Concat(first, second)
}

func (a *Args2[A, B]) decodeArguments(args parser.Arguments, l parser.Limits) error {
	if len(args.Values) != 2 {
		return parser.ErrArity
	}
	first, err := args.Slice(0, 1)
	if err != nil {
		return err
	}
	second, err := args.Slice(1, 2)
	if err != nil {
		return err
	}
	if a.First, err = parser.JSON[A](l).Decode(first); err != nil {
		return err
	}
	a.Second, err = parser.JSON[B](l).Decode(second)
	return err
}

// endpointLimits are those of the codec for one Endpoint: no size, because the endpoint checks
// what it sends and has checked what it received.
var endpointLimits = parser.Limits{MaxEventBytes: math.MaxInt, MaxAttachments: math.MaxInt}

// eventPacket encodes v as the event called name. Whoever sends it sets the namespace.
func eventPacket[T any](name string, v T, l parser.Limits) (parser.Packet, error) {
	args, err := encodeArguments(v, l)
	if err != nil {
		return parser.Packet{}, err
	}
	return parser.EventPacket("", nil, name, args)
}

// eventName returns the name in data, the payload of an EVENT, as parser.EventArguments does but
// without reading the arguments behind it. It returns "" when data does not begin with one.
func eventName(data []byte) string {
	data, _ = bytes.CutPrefix(bytes.TrimLeft(data, jsonSpace), []byte("["))
	data = bytes.TrimLeft(data, jsonSpace)
	if len(data) == 0 || data[0] != '"' { // a number is a name too
		if end := bytes.IndexAny(data, ",]"); end >= 0 {
			return string(bytes.TrimRight(data[:end], jsonSpace))
		}
		return ""
	}
	for i := 1; i < len(data); i++ {
		switch data[i] {
		case '\\':
			i++
		case '"':
			var name string
			_ = json.Unmarshal(data[:i+1], &name)
			return name
		}
	}
	return ""
}

const jsonSpace = " \t\r\n"

// The codes of the error envelope of an acknowledgement.
const (
	codeInternal       = "internal_error"
	codeInvalidPayload = "invalid_payload"
	codeUnknownEvent   = "unknown_event"
)

// envelope is the only argument of an acknowledgement that reports a failure, error-first or
// plain.
type envelope struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// failureReply returns the acknowledgement of a failure.
func failureReply(code, message string) parser.Arguments {
	b, _ := json.Marshal(envelope{code, message}) // two strings have an encoding
	return parser.Arguments{Values: []json.RawMessage{b}}
}

// successReply returns the error-first acknowledgement with results.
func successReply(results parser.Arguments) parser.Arguments {
	return parser.Arguments{
		Values:      append([]json.RawMessage{json.RawMessage("null")}, results.Values...),
		Attachments: results.Attachments,
	}
}

var errNotErrorFirst = errors.New("socketio: the acknowledgement is not error-first")

// decodeReply reads an error-first acknowledgement.
func decodeReply[R any](args parser.Arguments, l parser.Limits) (R, error) {
	var zero R
	if len(args.Values) == 0 {
		return zero, errNotErrorFirst
	}
	if string(args.Values[0]) != "null" {
		var e envelope
		if json.Unmarshal(args.Values[0], &e) != nil || e.Code == "" {
			return zero, errNotErrorFirst
		}
		return zero, &AckError{Code: e.Code, Message: e.Message}
	}
	results, err := args.Slice(1, len(args.Values))
	if err != nil {
		return zero, fmt.Errorf("socketio: invalid acknowledgement: %w", err)
	}
	return decodeResults[R](results, l)
}

// decodePlainReply reads the acknowledgement of a plain descriptor.
func decodePlainReply[R any](args parser.Arguments, l parser.Limits) (R, error) {
	if e := plainFailure(args); e != nil {
		var zero R
		return zero, e
	}
	return decodeResults[R](args, l)
}

// plainFailure returns the failure that a plain acknowledgement reports, or nil when it has
// results: a failure is one object whose only members are the strings code and message.
func plainFailure(args parser.Arguments) *AckError {
	if len(args.Values) != 1 || !bytes.HasPrefix(bytes.TrimLeft(args.Values[0], " \t\r\n"), []byte("{")) {
		return nil // also without decoding a large result
	}
	var members map[string]json.RawMessage
	if json.Unmarshal(args.Values[0], &members) != nil || len(members) != 2 {
		return nil
	}
	var code, message *string // nil for null
	if json.Unmarshal(members["code"], &code) != nil || json.Unmarshal(members["message"], &message) != nil ||
		code == nil || message == nil {
		return nil
	}
	return &AckError{Code: *code, Message: *message}
}

func decodeResults[R any](args parser.Arguments, l parser.Limits) (R, error) {
	r, err := decodeArguments[R](args, l)
	if err != nil {
		var zero R
		return zero, &payloadError{what: "socketio: invalid acknowledgement", into: typeName[R](), err: err}
	}
	return r, nil
}

// payloadError reports arguments of the peer that do not decode. Its text is that of err, which
// can quote a value of the arguments, such as parsing time "...". A record has logged in its
// place, which does not.
type payloadError struct {
	what string // failed to decode
	into string // the Go type
	err  error
}

func (e *payloadError) Error() string { return e.what + ": " + e.err.Error() }
func (e *payloadError) Unwrap() error { return e.err }

// logged returns the text for a record: the reason, the position and the Go type.
func (e *payloadError) logged() string {
	var mismatch *json.UnmarshalTypeError
	if errors.As(e.err, &mismatch) {
		return fmt.Sprintf("%s: %v: no %v at byte %d", e.what, parser.ErrInvalid, mismatch.Type, mismatch.Offset)
	}
	for _, reason := range []error{
		parser.ErrArity, parser.ErrTooLarge, parser.ErrTooManyAttachments, parser.ErrAttachments, parser.ErrDepth,
	} {
		if errors.Is(e.err, reason) {
			return fmt.Sprintf("%s: %v", e.what, reason)
		}
	}
	return fmt.Sprintf("%s: %v: no %s", e.what, parser.ErrInvalid, e.into)
}

// typeName returns the name of T, also of an interface.
func typeName[T any]() string { return strings.TrimPrefix(fmt.Sprintf("%T", (*T)(nil)), "*") }
