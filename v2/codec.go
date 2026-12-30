package socketio

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"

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

// The codes of the error envelope of an acknowledgement.
const (
	codeInternal       = "internal_error"
	codeInvalidPayload = "invalid_payload"
	codeUnknownEvent   = "unknown_event"
)

// envelope is the only argument of an error-first acknowledgement that reports a failure.
type envelope struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// failureReply returns the acknowledgement of a failure. The text of the error of a handler
// is not in it, because it can be private.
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
		return zero, fmt.Errorf("socketio: the peer answered %s: %s", e.Code, e.Message)
	}
	results, err := args.Slice(1, len(args.Values))
	if err != nil {
		return zero, fmt.Errorf("socketio: invalid acknowledgement: %w", err)
	}
	r, err := decodeArguments[R](results, l)
	if err != nil {
		return zero, fmt.Errorf("socketio: invalid acknowledgement: %w", err)
	}
	return r, nil
}
