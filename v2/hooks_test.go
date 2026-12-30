package socketio_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	sio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/logger"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

type pathKey struct{}

// recordingHooks returns hooks of which every field calls record with its name. A Start hook
// adds name to the path in the context.
func recordingHooks(name string, record func(ctx context.Context, hook string)) *sio.Hooks {
	h := &sio.Hooks{}
	v := reflect.ValueOf(h).Elem()
	for i := range v.NumField() {
		field, hook := v.Field(i), v.Type().Field(i).Name
		field.Set(reflect.MakeFunc(field.Type(), func(args []reflect.Value) []reflect.Value {
			ctx := args[0].Interface().(context.Context)
			record(ctx, hook)
			if field.Type().NumOut() == 0 {
				return nil
			}
			ctx = context.WithValue(ctx, pathKey{}, fmt.Sprint(ctx.Value(pathKey{}), name))
			return []reflect.Value{reflect.ValueOf(&ctx).Elem()}
		}))
	}
	return h
}

// callHook calls the field called hook of h with ctx and zero values, and returns the context
// of a Start hook.
func callHook(h *sio.Hooks, hook string, ctx context.Context) context.Context {
	f := reflect.ValueOf(h).Elem().FieldByName(hook)
	args := []reflect.Value{reflect.ValueOf(ctx)}
	for i := 1; i < f.Type().NumIn(); i++ {
		args = append(args, reflect.Zero(f.Type().In(i)))
	}
	if out := f.Call(args); len(out) == 1 {
		return out[0].Interface().(context.Context)
	}
	return nil
}

func hookNames() (names []string) {
	for f := range reflect.TypeFor[sio.Hooks]().Fields() {
		names = append(names, f.Name)
	}
	return names
}

// TestChainHooksOrder: the Start hooks run from left to right, each with the context of the one
// before, all others from right to left; nil hooks and fields are skipped.
func TestChainHooksOrder(t *testing.T) {
	var got []string
	recording := func(name string) *sio.Hooks {
		return recordingHooks(name, func(ctx context.Context, hook string) {
			got = append(got, fmt.Sprintf("%s %s %v", hook, name, ctx.Value(pathKey{})))
		})
	}
	a, b, c := recording("a"), recording("b"), recording("c")
	chained := sio.ChainHooks(nil, a, &sio.Hooks{}, b, nil, c)
	*a = sio.Hooks{} // no effect on chained

	ctx := context.WithValue(t.Context(), pathKey{}, "-")
	names, starts := hookNames(), 0
	require.Len(t, names, 16)
	for _, name := range names {
		got = nil
		started := callHook(chained, name, ctx)
		if strings.HasSuffix(name, "Start") {
			starts++
			require.Equal(t, "-abc", started.Value(pathKey{}), name)
			require.Equal(t, []string{name + " a -", name + " b -a", name + " c -ab"}, got)
			continue
		}
		require.Nil(t, started)
		require.Equal(t, []string{name + " c -", name + " b -", name + " a -"}, got)
	}
	require.Equal(t, 6, starts)

	// Every hook gets the values of its caller.
	var values []any
	keep := &sio.Hooks{
		EventEnd: func(_ context.Context, e sio.EventInfo, r sio.EventResult) { values = append(values, e, r) },
		BroadcastEnd: func(_ context.Context, b sio.BroadcastInfo, r sio.BroadcastResult, err error) {
			values = append(values, b, r, err)
		},
		Emit: func(_ context.Context, e sio.EmitInfo) { values = append(values, e) },
	}
	both := sio.ChainHooks(keep, keep)
	event, result := sio.EventInfo{Event: "e"}, sio.EventResult{Result: sio.EventResultOK}
	broadcast, reached := sio.BroadcastInfo{Namespace: "/", Event: "b"}, sio.BroadcastResult{LocalRecipients: 2}
	both.EventEnd(ctx, event, result)
	both.BroadcastEnd(ctx, broadcast, reached, sio.ErrSocketClosed)
	both.Emit(ctx, sio.EmitInfo{Event: "m"})
	require.Equal(t, []any{event, result, event, result,
		broadcast, reached, sio.ErrSocketClosed, broadcast, reached, sio.ErrSocketClosed,
		sio.EmitInfo{Event: "m"}, sio.EmitInfo{Event: "m"}}, values)
}

// TestNilHooks: no hooks are nil, a single observer keeps its nil fields, and an adapter can call
// every field of Namespace.Hooks, whatever Options.Hooks has.
func TestNilHooks(t *testing.T) {
	require.Nil(t, sio.ChainHooks())
	require.Nil(t, sio.ChainHooks(nil, &sio.Hooks{}))
	emits := 0
	some := &sio.Hooks{Emit: func(context.Context, sio.EmitInfo) { emits++ }}
	only := sio.ChainHooks(nil, some)
	require.Nil(t, only.MessageQueued)
	only.Emit(t.Context(), sio.EmitInfo{})
	require.Equal(t, 1, emits)

	callAll := func(t *testing.T, h *sio.Hooks) {
		t.Helper()
		for _, name := range hookNames() {
			got := callHook(h, name, context.WithValue(t.Context(), pathKey{}, "kept"))
			if strings.HasSuffix(name, "Start") {
				require.Equal(t, "kept", got.Value(pathKey{}), name)
			}
		}
	}
	before, unwanted := slog.Default(), &lines{}
	defer slog.SetDefault(before)
	slog.SetDefault(slog.New(unwanted))
	var none *sio.Namespace
	callAll(t, none.Hooks())
	callAll(t, new(sio.Namespace).Hooks())
	slog.SetDefault(before)
	require.NotContains(t, unwanted.all(), "socketio: ", "a nil and a zero Namespace have no logger")
	for name, hooks := range map[string]*sio.Hooks{"nil": nil, "empty": {}, "some": some} {
		t.Run(name, func(t *testing.T) {
			emits = 0
			log := &lines{}
			srv, err := sio.NewServer(sio.Options{Logger: slog.New(log), Hooks: hooks})
			require.NoError(t, err)
			defer func() { require.NoError(t, srv.Close()) }()
			n, err := srv.Namespace(t.Context(), "/chat")
			require.NoError(t, err)
			callAll(t, n.Hooks())
			require.Equal(t, hooks == some, emits == 1)
			require.Contains(t, log.all(), "TRACE socketio: adapter publish start nsp= kind= bytes=0")
		})
	}
}

// lines is a slog.Handler that keeps the records of LevelTrace and above as text.
type lines struct {
	level slog.Level // logger.LevelTrace when zero
	got   []string
	keys  map[string]map[string]bool // by message
}

func (l *lines) Enabled(_ context.Context, level slog.Level) bool {
	return level >= l.level || l.level == 0
}
func (l *lines) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *lines) WithGroup(string) slog.Handler      { return l }
func (l *lines) all() string                        { return strings.Join(l.got, "\n") }
func (l *lines) Handle(ctx context.Context, r slog.Record) error {
	level := r.Level.String()
	if r.Level == logger.LevelTrace {
		level = "TRACE"
	}
	line := level + " " + r.Message
	if l.keys == nil {
		l.keys = make(map[string]map[string]bool)
	}
	if l.keys[r.Message] == nil {
		l.keys[r.Message] = make(map[string]bool)
	}
	r.Attrs(func(a slog.Attr) bool {
		l.keys[r.Message][a.Key] = true
		line += fmt.Sprintf(" %s=%v", a.Key, a.Value)
		return true
	})
	if v := ctx.Value(pathKey{}); v != nil {
		line += fmt.Sprint(" ctx=", v)
	}
	l.got = append(l.got, line)
	return nil
}

// TestLoggingHooks: each hook writes its records, with the levels and keys of
// docs/OBSERVABILITY.md and with the context of the hook.
func TestLoggingHooks(t *testing.T) {
	log := &lines{}
	h := sio.LoggingHooks(slog.New(log))
	ctx := context.WithValue(t.Context(), pathKey{}, "c")
	s := sio.SocketInfo{SID: "s", SocketID: "id", Namespace: "/chat"}
	event := sio.EventInfo{Socket: s, Event: "e", AckID: 0, NeedAck: true, HandlerFound: true}
	emit := sio.EmitInfo{Socket: s, Event: "m", AckID: 7}
	broadcast := sio.BroadcastInfo{Namespace: "/chat", Event: "b", Rooms: []sio.Room{"r1", "r2"}, Except: []sio.Room{"x"}, Local: true}
	message := sio.AdapterMessage{Namespace: "/chat", Kind: sio.AdapterMessageBroadcast, Bytes: 9}
	failed := errors.New("failed")
	const socket = " sid=s nsp=/chat"
	for name, c := range map[string]struct {
		call func()
		want []string
	}{
		"ConnectStart":  {func() { h.ConnectStart(ctx, s) }, []string{"TRACE socketio: namespace connect start" + socket}},
		"ConnectEnd":    {func() { h.ConnectEnd(ctx, s, nil, time.Second) }, []string{"DEBUG socketio: namespace connect" + socket + " duration=1s"}},
		"ConnectEnd/no": {func() { h.ConnectEnd(ctx, s, sio.ErrUnknownNamespace, 0) }, []string{"DEBUG socketio: namespace connect" + socket + " duration=0s err=Invalid namespace"}},
		"Disconnect": {func() { h.Disconnect(ctx, s, sio.DisconnectReasonPingTimeout, time.Second) },
			[]string{"DEBUG socketio: disconnect" + socket + " reason=ping timeout duration=1s"}},
		"EventStart": {func() { h.EventStart(ctx, event) }, []string{"TRACE socketio: event start" + socket + " event=e ack_id=0 handler_found=true"}},
		"EventEnd": {func() {
			h.EventEnd(ctx, event, sio.EventResult{Result: sio.EventResultOK, AckQueued: true, Duration: time.Second})
		}, []string{
			"TRACE socketio: ack" + socket + " event=e ack_id=0 dir=out",
			"TRACE socketio: event" + socket + " event=e ack_id=0 handler_found=true result=ok duration=1s",
		}},
		"EventEnd/no": {func() {
			h.EventEnd(ctx, sio.EventInfo{Socket: s, Event: "e"}, sio.EventResult{Result: sio.EventResultError, Err: failed})
		}, []string{"TRACE socketio: event" + socket + " event=e handler_found=false result=error duration=0s err=failed"}},
		"Emit":          {func() { h.Emit(ctx, emit) }, []string{"TRACE socketio: emit" + socket + " event=m"}},
		"MessageQueued": {func() { h.MessageQueued(ctx, emit) }, []string{"TRACE socketio: message queued" + socket + " event=m"}},
		"EmitStart":     {func() { h.EmitStart(ctx, emit) }, []string{"TRACE socketio: emit" + socket + " event=m ack_id=7"}},
		"EmitEnd": {func() { h.EmitEnd(ctx, emit, sio.ErrAckTimeout, time.Second) },
			[]string{"TRACE socketio: ack" + socket + " event=m ack_id=7 dir=in rtt=1s err=socketio: ack timeout"}},
		"BroadcastStart": {func() { h.BroadcastStart(ctx, broadcast) }, []string{"TRACE socketio: broadcast start nsp=/chat event=b rooms=r1,r2 except=x local=true"}},
		"BroadcastEnd": {func() {
			h.BroadcastEnd(ctx, sio.BroadcastInfo{Namespace: "/chat", Event: "b"}, sio.BroadcastResult{LocalRecipients: 3, Published: true}, failed)
		}, []string{"TRACE socketio: broadcast nsp=/chat event=b local=false recipients=3 published=true err=failed"}},
		"WriteBufferFull":     {func() { h.WriteBufferFull(ctx, s) }, []string{"WARN socketio: unhandled error" + socket + " err=socketio: write buffer full"}},
		"WriteBufferFull/no":  {func() { h.WriteBufferFull(ctx, sio.SocketInfo{SID: "s"}) }, []string{"WARN socketio: unhandled error sid=s err=socketio: write buffer full"}},
		"AdapterPublishStart": {func() { h.AdapterPublishStart(ctx, message) }, []string{"TRACE socketio: adapter publish start nsp=/chat kind=broadcast bytes=9"}},
		"AdapterPublishEnd": {func() { h.AdapterPublishEnd(ctx, message, failed, time.Second) },
			[]string{"TRACE socketio: adapter publish end nsp=/chat kind=broadcast bytes=9 duration=1s err=failed"}},
		"AdapterReceiveStart": {func() { h.AdapterReceiveStart(ctx, message) }, []string{"TRACE socketio: adapter receive start nsp=/chat kind=broadcast bytes=9"}},
		"AdapterReceiveEnd": {func() { h.AdapterReceiveEnd(ctx, message, nil, time.Second) },
			[]string{"TRACE socketio: adapter receive end nsp=/chat kind=broadcast bytes=9 duration=1s"}},
	} {
		t.Run(name, func(t *testing.T) {
			log.got = nil
			c.call()
			for i := range c.want {
				c.want[i] += " ctx=c"
			}
			require.Equal(t, c.want, log.got)
		})
	}

	t.Run("long names", func(t *testing.T) {
		log.got = nil
		long := strings.Repeat("é", 1000)
		h.EventStart(ctx, sio.EventInfo{Socket: sio.SocketInfo{SID: "s", Namespace: "/" + long}, Event: long})
		h.BroadcastStart(ctx, sio.BroadcastInfo{Namespace: "/", Event: long, Rooms: []sio.Room{sio.Room(long), "second"}})
		require.Contains(t, log.got[0], " nsp=/"+strings.Repeat("é", 127)+" event="+strings.Repeat("é", 128)+" handler_found")
		require.Contains(t, log.got[1], " event="+strings.Repeat("é", 128)+" rooms="+strings.Repeat("é", 510)+"... local")
	})

	t.Run("no payload", func(t *testing.T) {
		// The error of a payload that does not decode quotes it, also in the error of a handler.
		var decode error
		_, decode = sio.NewAckEvent[string, time.Time]("ask").EmitWithAck(ctx, answering(`"marker"`), "")
		require.ErrorContains(t, decode, "marker")
		log.got = nil
		h.EventEnd(ctx, event, sio.EventResult{Result: sio.EventResultError, Err: fmt.Errorf("marker: %w", decode)})
		h.EmitEnd(ctx, emit, decode, 0)
		require.Contains(t, log.all(), "err=socketio: invalid acknowledgement")
		require.NotContains(t, log.all(), "marker")
	})

	t.Run("disabled", func(t *testing.T) {
		quiet := &lines{level: math.MaxInt}
		h := sio.ChainHooks(nil, sio.LoggingHooks(slog.New(quiet)))
		require.Zero(t, testing.AllocsPerRun(100, func() {
			h.ConnectEnd(h.ConnectStart(ctx, s), s, failed, 0)
			h.Disconnect(ctx, s, "", 0)
			h.EventEnd(h.EventStart(ctx, event), event, sio.EventResult{Err: failed, AckQueued: true})
			h.Emit(ctx, emit)
			h.MessageQueued(ctx, emit)
			h.EmitEnd(h.EmitStart(ctx, emit), emit, failed, 0)
			h.BroadcastEnd(h.BroadcastStart(ctx, broadcast), broadcast, sio.BroadcastResult{}, failed)
			h.WriteBufferFull(ctx, s)
			h.AdapterPublishEnd(h.AdapterPublishStart(ctx, message), message, failed, 0)
			h.AdapterReceiveEnd(h.AdapterReceiveStart(ctx, message), message, failed, 0)
		}))
		require.Empty(t, quiet.got)
	})
}

// answering is an Endpoint that answers every request with [null, itself].
type answering string

func (answering) SendPacket(context.Context, parser.Packet) error { return nil }
func (a answering) RequestAck(context.Context, parser.Packet) (parser.Arguments, error) {
	return parser.Arguments{Values: []json.RawMessage{json.RawMessage("null"), json.RawMessage(a)}}, nil
}

// TestObservabilityDocLists: docs/OBSERVABILITY.md has every hook of both layers, every record of
// LoggingHooks and every result and reason.
func TestObservabilityDocLists(t *testing.T) {
	raw, err := os.ReadFile("../docs/OBSERVABILITY.md")
	require.NoError(t, err)
	doc := strings.ReplaceAll(string(raw), "\r\n", "\n") // of a checkout on Windows
	hooks, rest, found := strings.Cut(doc, "\n## Socket.IO hooks\n")
	require.True(t, found)
	root, _, found := strings.Cut(rest, "\n## Previews of payloads\n")
	require.True(t, found)
	_, records, found := strings.Cut(doc, "\n## Records\n")
	require.True(t, found)
	for f := range reflect.TypeFor[engineio.Hooks]().Fields() {
		require.Contains(t, hooks, "\n| `"+f.Name+"` | ")
	}
	log := &lines{}
	h := sio.LoggingHooks(slog.New(log))
	info := sio.EventInfo{NeedAck: true}
	h.EventEnd(t.Context(), info, sio.EventResult{Err: sio.ErrSocketClosed, AckQueued: true})
	h.EmitEnd(t.Context(), sio.EmitInfo{}, sio.ErrSocketClosed, 0)
	h.BroadcastEnd(t.Context(), sio.BroadcastInfo{Rooms: []sio.Room{"r"}, Except: []sio.Room{"x"}}, sio.BroadcastResult{}, sio.ErrSocketClosed)
	for _, name := range hookNames() {
		require.Contains(t, root, "\n| `"+name+"` | ")
		log.got = nil
		callHook(h, name, t.Context())
		require.NotEmpty(t, log.got, name)
		for _, line := range log.got {
			level, text, _ := strings.Cut(line, " ")
			message := text[:strings.LastIndexByte(text[:strings.IndexByte(text, '=')], ' ')]
			_, row, found := strings.Cut(records, "\n| `"+message+"` | "+level+" | ")
			require.True(t, found, line)
			row, _, _ = strings.Cut(row, "\n")
			for key := range log.keys[message] {
				require.Contains(t, row, "`"+key+"`", line)
			}
		}
	}
	for _, value := range []string{
		sio.EventResultOK, sio.EventResultError, sio.EventResultNoHandler, sio.EventResultDecodeError, sio.EventResultClosed,
		sio.AckResultTimeout, sio.AckResultCanceled, sio.ConnectResultUnknownNamespace,
		sio.AdapterMessageBroadcast, sio.AdapterMessageRequest, sio.AdapterMessageResponse,
		sio.DisconnectReasonTransportClose, sio.DisconnectReasonTransportError, sio.DisconnectReasonPingTimeout,
		sio.DisconnectReasonParseError, sio.DisconnectReasonShutdown, sio.DisconnectReasonClientDisconnect,
		sio.DisconnectReasonServerDisconnect, sio.DisconnectReasonConnectTimeout,
		sio.DisconnectReasonWriteBufferFull, sio.DisconnectReasonHandlerQueueFull,
	} {
		require.Contains(t, root, "`"+value+"`")
	}
}
