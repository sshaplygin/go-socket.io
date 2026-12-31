package socketio

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// hookCall is one call of a hook of either layer.
type hookCall struct {
	hook string
	ctx  context.Context
	args []any // behind the context
}

// of returns the argument of type T of c.
func of[T any](c hookCall) (v T) {
	for _, a := range c.args {
		if v, ok := a.(T); ok {
			return v
		}
	}
	return v
}

// startKey is the key under which a start hook puts the number of its call into its context.
type startKey string

// hookEnds has the only end of each start.
var hookEnds = map[string]string{
	"HandshakeStart": "HandshakeEnd", "SessionOpen": "SessionClose", "UpgradeStart": "UpgradeEnd",
	"ConnectStart": "ConnectEnd", "EventStart": "EventEnd", "EmitStart": "EmitEnd", "BroadcastStart": "BroadcastEnd",
	"AdapterPublishStart": "AdapterPublishEnd", "AdapterReceiveStart": "AdapterReceiveEnd",
}

// observer keeps every call of every hook of both layers.
type observer struct {
	onCall func(hookCall) // called first, nil for none

	mu    sync.Mutex
	calls []hookCall
}

func (o *observer) add(c hookCall) (n int) {
	if o.onCall != nil {
		o.onCall(c)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.calls = append(o.calls, c)
	return len(o.calls)
}

// set gives every field of hooks, a pointer to the Hooks of a layer, a function that reports its
// calls to o.
func (o *observer) set(hooks any) {
	v := reflect.ValueOf(hooks).Elem()
	for i := range v.NumField() {
		field, hook := v.Field(i), v.Type().Field(i).Name
		field.Set(reflect.MakeFunc(field.Type(), func(in []reflect.Value) []reflect.Value {
			c := hookCall{hook: hook, ctx: in[0].Interface().(context.Context)}
			for _, a := range in[1:] {
				c.args = append(c.args, a.Interface())
			}
			n := o.add(c)
			if field.Type().NumOut() == 0 {
				return nil
			}
			ctx := context.WithValue(c.ctx, startKey(hook), n)
			return []reflect.Value{reflect.ValueOf(&ctx).Elem()}
		}))
	}
}

// watch adds o to opts, for both layers.
func (o *observer) watch(opts *Options) {
	opts.Hooks, opts.Engine.Hooks = &Hooks{}, &engineio.Hooks{}
	o.set(opts.Hooks)
	o.set(opts.Engine.Hooks)
}

func (o *observer) all() []hookCall {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]hookCall{}, o.calls...)
}

func (o *observer) find(hook string) (found []hookCall) {
	for _, c := range o.all() {
		if c.hook == hook {
			found = append(found, c)
		}
	}
	return found
}

// wait waits for n calls of hook and returns them.
func (o *observer) wait(t testing.TB, hook string, n int) []hookCall {
	t.Helper()
	require.Eventually(t, func() bool { return len(o.find(hook)) >= n }, waitFor, time.Millisecond, "%d calls of %s", n, hook)
	return o.find(hook)
}

// story returns the Socket.IO calls of the socket called id, or of all CONNECTs and sockets when it is
// "", in their order: the hook with the event, result or reason. Emits have no place in it.
func (o *observer) story(id SocketID) (story []string) {
	for _, c := range o.all() {
		s, line := of[SocketInfo](c), c.hook
		switch c.hook {
		case "ConnectEnd":
			if err := of[error](c); err != nil {
				line += " " + err.Error()
			}
		case "Disconnect":
			line += " " + of[string](c)
		case "EventStart", "EventEnd":
			e := of[EventInfo](c)
			s = e.Socket
			line += " " + e.Event
			if c.hook == "EventEnd" {
				line += " " + of[EventResult](c).Result
			}
		case "ConnectStart":
		default:
			continue
		}
		if id == "" || s.SocketID == string(id) {
			story = append(story, line)
		}
	}
	return story
}

// balanced requires that each start of o has exactly one end, whose context is that of the start,
// and each ConnectEnd without an error exactly one Disconnect behind it. The server has ended.
func (o *observer) balanced(t testing.TB) {
	t.Helper()
	open, sockets := map[string]string{}, map[string]string{}
	for i, c := range o.all() {
		if _, starts := hookEnds[c.hook]; starts {
			open[fmt.Sprint(c.hook, " ", i+1)] = c.hook
		}
		for start, end := range hookEnds {
			if c.hook != end {
				continue
			}
			n, _ := c.ctx.Value(startKey(start)).(int)
			key := fmt.Sprint(start, " ", n)
			require.Contains(t, open, key, "an end without a start, or a second one: %v", c)
			delete(open, key)
		}
		id := of[SocketInfo](c).SocketID
		switch {
		case c.hook == "ConnectEnd" && of[error](c) == nil:
			sockets[id] = "connected"
		case c.hook == "Disconnect":
			require.Equal(t, "connected", sockets[id], "Disconnect of a socket that was not connected")
			delete(sockets, id)
		case strings.HasPrefix(c.hook, "Event"):
			require.Contains(t, sockets, of[EventInfo](c).Socket.SocketID, "an event of a socket that is not connected")
		}
	}
	require.Empty(t, open, "starts without an end")
	require.Empty(t, sockets, "sockets without a Disconnect")
}

var errBroker = errors.New("broker failed")

// brokerAdapter is a memory adapter with a broker that loops back: a broadcast is published, and
// received again to be delivered with LocalSockets.Deliver. The broker refuses the event "refused" and
// garbles the event "garbled".
type brokerAdapter struct {
	*memoryAdapter
	n *Namespace
}

func brokerFactory(_ context.Context, n *Namespace) (Adapter, error) {
	return &brokerAdapter{newMemoryAdapter(n.LocalSockets()), n}, nil
}

func (a *brokerAdapter) Broadcast(ctx context.Context, p parser.Packet, opts BroadcastOptions) (BroadcastResult, error) {
	h, m, name := a.n.Hooks(), AdapterMessage{Namespace: a.n.Name(), Pattern: a.n.Pattern(), Kind: AdapterMessageBroadcast, Bytes: len(p.Data)}, eventName(p.Data)
	published := h.AdapterPublishStart(ctx, m)
	if name == "refused" {
		h.AdapterPublishEnd(published, m, errBroker, time.Millisecond)
		return BroadcastResult{}, errBroker
	}
	h.AdapterPublishEnd(published, m, nil, time.Millisecond)

	received := h.AdapterReceiveStart(context.WithoutCancel(a.n.srv.ctx), m)
	if name == "garbled" {
		h.AdapterReceiveEnd(received, m, errBroker, time.Millisecond)
		return BroadcastResult{Published: true}, nil
	}
	n, err := a.forEach(received, "broadcast", opts, func(sid SocketID) error { return a.n.LocalSockets().Deliver(received, sid, p) })
	h.AdapterReceiveEnd(received, m, err, time.Millisecond)
	return BroadcastResult{LocalRecipients: n, Published: true}, err
}
