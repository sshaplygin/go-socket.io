package migrate

import (
	"go/ast"
	"go/types"
	"slices"
	"strings"
)

const acksAnchor = "acks"

// An emission is a call that sends an event.
type emission struct {
	call   *ast.CallExpr
	to     []any // the endpoint or the selection of a broadcast
	socket []any // the socket whose context ends the call, or nil
	single bool  // to is one endpoint
	client bool  // of the Go client
	conn   bool  // of a Conn of the client
	event  any
	name   ast.Expr // event, unless the method implies it
	values []ast.Expr
}

// rewriteEmits sends the events with descriptors that have the static type of the value. An
// event with an acknowledgement callback waits for its answer in a goroutine.
func rewriteEmits(s *source) {
	s.each(func(n ast.Node) {
		call, id, name := s.call(n)
		if call == nil {
			return
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return
		}
		e := &emission{call: call, to: []any{sel.X}}
		events := 0 // the arguments ahead of the event
		switch name {
		case "socketio.Conn.Emit", "socketio.Conn.Send":
			e.to, e.single = s.socket(sel), true
			e.socket = e.to
		case "socketio.Emitter.Emit", "socketio.Emitter.Send":
			if e.single = s.single(sel.X); e.single {
				if volatile, _, name := s.call(sel.X); name == "socketio.Conn.Volatile" {
					e.socket = s.socket(volatile.Fun.(*ast.SelectorExpr))
				}
			}
		case "socketio.ServerNamespace.Emit", "socketio.ServerNamespace.Send":
			e.to = append(e.to, ".To()")
		case "socketio.Server.BroadcastToRoom":
			events = 2
		case "socketio.Server.BroadcastToNamespace":
			events = 1
		case "client.Conn.Emit", "client.Conn.Send", "client.Client.Emit", "client.Socket.Emit", "client.Socket.Send",
			"client.Emitter.Emit", "client.Emitter.Send":
			if name != "client.Emitter.Emit" && name != "client.Emitter.Send" {
				e.to = s.socket(sel)
			}
			e.single, e.client = true, true
			e.conn = strings.HasPrefix(name, "client.Conn.") || strings.HasPrefix(name, "client.Emitter.")
		default:
			return
		}
		if len(call.Args) > 0 {
			if _, several := s.typeOf(call.Args[0]).(*types.Tuple); several {
				return
			}
		}
		if id.Name == "Send" {
			e.event, e.values = `"message"`, call.Args
		} else {
			e.name, e.values = call.Args[events], call.Args[events+1:]
			e.event = e.name
			if s.reserved(e.name) || e.client && s.local(e.name) {
				return // v1 calls its own listeners
			}
		}
		var ack ast.Expr
		if last := len(e.values) - 1; last >= 0 && !call.Ellipsis.IsValid() {
			if _, ok := s.typeOf(e.values[last]).Underlying().(*types.Signature); ok {
				ack, e.values = e.values[last], e.values[:last]
			}
		}
		if ack != nil && (!e.single || !s.answerable(call, ack)) {
			return
		}
		if slices.ContainsFunc(e.values, func(v ast.Expr) bool {
			_, ok := s.valueType(v)
			return !ok && !s.untypedValue(v)
		}) {
			return
		}
		if events > 0 {
			on := new(string)
			s.namespaceFor(sel.X, call.Args[0], sel.X, func(text string) { *on = text })
			e.to = []any{on, ".To()"}
			if events == 2 {
				e.to = []any{on, ".To(", s.room(call.Args[1]), ")"}
			}
		}
		s.claim(id)
		if ack != nil {
			s.rewriteAckEmit(e, ack)
			return
		}
		s.rewriteEmit(e, name)
	})
}

func (s *source) rewriteEmit(e *emission, name string) {
	f := s.find(review, eventsAnchor, e.call, "the emit becomes one of a descriptor with the type of the value")
	descriptor, value := s.payload(f, e, "NewEvent[", "]")
	method, ctx := ").EmitTo(", s.contextAt(e.call, nil, false)
	if e.single {
		method, ctx = ").Emit(", s.contextOf(e, false)
	}
	s.compose(f, e.call, descriptor, "(", e.event, method, ctx, ", ", e.to, ", ", value, ")")
	switch {
	case !e.single && name[:len("socketio.Server.")] == "socketio.Server.":
		if _, ok := s.parents[e.call].(*ast.ExprStmt); !ok {
			f.message += "; the value is false for an error of the broadcast"
			s.wrap(f, e.call, "func() bool {\n_, err := ", "\nreturn err == nil\n}()")
			return
		}
		s.blank(f, e.call, false, "")
	case !e.single:
		s.blank(f, e.call, false, "error")
	default:
		if h := s.handlerIn(e.call, true); e.conn && h != nil && h.of.id.Name == "OnDisconnect" {
			f.message += "; v1 dropped it here, and v2 sends it on the next connection"
		}
		s.discard(f, e.call)
	}
}

// contextOf returns the context for an emit to one endpoint, with later set for one in a goroutine.
func (s *source) contextOf(e *emission, later bool) []any {
	if e.client {
		return s.clientContext(e.call, e.conn)
	}
	return s.contextAt(e.call, e.socket, later)
}

// payload returns the descriptor for the values of an event, up to its name, and the value to send.
func (s *source) payload(f *finding, e *emission, left, right string) (descriptor, value []any) {
	value = []any{"struct{}{}"}
	if len(e.values) > 0 {
		value = []any{span{e.values[0].Pos(), e.values[len(e.values)-1].End()}}
	}
	if len(e.values) > 2 || e.call.Ellipsis.IsValid() {
		if e.call.Ellipsis.IsValid() {
			value = append(value, "...")
		}
		f.message += ": it has more than two values or a list of them, which need an event of their own"
		return []any{todo + "emit_args"}, value
	}
	types := make([]any, len(e.values))
	for i, v := range e.values {
		text, ok := s.valueType(v)
		if !ok {
			f.message += ": write the type of the value, which v1 found at run time, in the descriptor"
			return []any{todo + "emit_interface"}, value
		}
		types[i] = text
	}
	t := s.tuple(e.call, types)
	if len(types) == 2 {
		value = []any{t, "{First: ", e.values[0], ", Second: ", e.values[1], "}"}
	}
	return []any{s.root(e.call) + left, t, right}, value
}

// valueType returns the source of the static type of a value in v2. It is false for an interface
// and for a type that the file cannot name.
func (s *source) valueType(e ast.Expr) (string, bool) {
	if id, ok := ast.Unparen(e).(*ast.Ident); ok {
		if text, ok := s.retyped[s.pass.TypesInfo.Uses[id]]; ok {
			return text, true
		}
	}
	if s.untypedValue(e) {
		return "", false
	}
	return s.typeSource(e.Pos(), types.Default(s.typeOf(e)))
}

// untypedValue reports whether a value has a type at run time only: it is nil or an interface.
func (s *source) untypedValue(e ast.Expr) bool {
	t := s.typeOf(e)
	_, param := types.Unalias(t).(*types.TypeParam)
	return !param && types.IsInterface(t) || s.pass.TypesInfo.Types[e].IsNil()
}

// answerable reports whether the tool can write the wait for an answer that a callback gets.
func (s *source) answerable(call *ast.CallExpr, ack ast.Expr) bool {
	sig := s.typeOf(ack).Underlying().(*types.Signature)
	switch s.parents[call].(type) {
	case *ast.ExprStmt, *ast.GoStmt:
	default:
		return false
	}
	if sig.Variadic() || sig.Params().Len() > 2 || s.pass.TypesInfo.Types[ack].IsNil() {
		return false
	}
	_, ok := s.typeSource(ack.Pos(), sig.Params())
	return ok
}

// rewriteAckEmit waits for the answer in a goroutine and then calls the callback. What the
// statement evaluates now, and what can have another value later, becomes an argument of it.
func (s *source) rewriteAckEmit(e *emission, ack ast.Expr) {
	f := s.find(review, acksAnchor, e.call, "the emit waits for the acknowledgement in a goroutine, so that a later event of this one can arrive first")
	sig := s.typeOf(ack).Underlying().(*types.Signature)
	results := make([]any, sig.Params().Len())
	for i := range results {
		results[i], _ = s.typeSource(ack.Pos(), sig.Params().At(i).Type())
	}
	descriptor, value := s.payload(f, e, "NewAckEvent[", "")
	if len(descriptor) > 1 {
		descriptor = append(descriptor, ", ", s.tuple(e.call, results), "]")
	}
	var params, args []any
	bind := func(base string, text []any, t string) []any {
		name := unused(base, e.call)
		if params != nil {
			params, args = append(params, ", "), append(args, ", ")
		}
		params, args = append(params, name+" "+t), append(args, text...)
		return []any{name}
	}
	to, event, call := e.to, []any{e.event}, []any{ack}
	if sel := e.call.Fun.(*ast.SelectorExpr); !s.stable(sel.X) {
		if isConn(s.receiver(sel)) {
			to = bind("to", to, "*"+s.root(e.call)+"Socket")
			e.socket = to
		} else {
			to = bind("to", to, s.root(e.call)+"Endpoint")
			e.socket = nil
		}
	}
	if e.name != nil && !s.stable(e.name) {
		event = bind("event", event, "string")
	}
	if len(e.values) > 0 && len(descriptor) > 1 && (!s.stable(e.values[0]) || !s.stable(e.values[len(e.values)-1])) {
		types := make([]any, len(e.values))
		for i, v := range e.values {
			types[i], _ = s.valueType(v)
		}
		text, _ := s.render(s.tuple(e.call, types)) // of strings
		value = bind("value", value, text)
	}
	if !s.stable(ack) {
		text, _ := s.typeSource(ack.Pos(), sig)
		call = bind("answered", call, text)
	}
	result, err := unused("result", e.call), unused("err", e.call)
	head := result + ", " + err + " := "
	switch len(results) {
	case 0:
		head = "_, " + err + " := "
		call = append(call, "()")
	case 1:
		call = append(call, "("+result+")")
	case 2:
		call = append(call, "("+result+".First, "+result+".Second)")
	}
	keyword := "go "
	if _, ok := s.parents[e.call].(*ast.GoStmt); ok {
		keyword = ""
	}
	s.compose(f, e.call, keyword+"func(", params, ") {\n", head, descriptor, "(", event, ").PlainAck().EmitWithAck(",
		s.contextOf(e, true), ", ", to, ", ", value, ")\nif "+err+" != nil {\nreturn\n}\n", call, "\n}(", args, ")")
}

// room returns the source of a room name as a Room.
func (s *source) room(name ast.Expr) []any {
	if s.untyped(name) {
		return []any{name}
	}
	return []any{s.root(name) + "Room(", name, ")"}
}

// socket returns the *Socket of v2 whose method a selector selects, behind the embedded fields
// that lead to it.
func (s *source) socket(sel *ast.SelectorExpr) []any {
	parts := []any{sel.X}
	selection := s.pass.TypesInfo.Selections[sel]
	t := selection.Recv()
	for _, i := range selection.Index()[:len(selection.Index())-1] {
		st, ok := deref(t).Underlying().(*types.Struct)
		if !ok {
			break
		}
		field := st.Field(i)
		name := field.Name()
		if name == "Conn" && isConn(field.Type()) && !s.aliased(field) {
			name = "Socket"
		}
		parts, t = append(parts, "."+name), field.Type()
	}
	return parts
}

// single reports whether an Emitter sends to one socket, as Volatile and Compress of a Conn do
// before To or Except.
func (s *source) single(e ast.Expr) bool {
	switch e := ast.Unparen(e).(type) {
	case *ast.CallExpr:
		switch _, _, name := s.call(e); name {
		case "socketio.Conn.Volatile", "socketio.Conn.Compress":
			return true
		case "socketio.Emitter.Volatile", "socketio.Emitter.Compress", "socketio.Emitter.Local":
			return s.single(e.Fun.(*ast.SelectorExpr).X)
		}
	case *ast.Ident:
		if v, ok := s.pass.TypesInfo.Uses[e].(*types.Var); ok {
			if value := s.onlyValue(v); value != nil && (e.Pos() < value.Pos() || value.End() < e.End()) {
				return s.single(value)
			}
		}
	}
	return false
}
