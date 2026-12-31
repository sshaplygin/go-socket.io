package migrate

import (
	"bytes"
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"slices"
)

const (
	callbacksAnchor = "callbacks"
	eventsAnchor    = "events"
)

// A registration is a call that gives a server, a namespace or a client a callback or an event
// handler and that the tool rewrites.
type registration struct {
	call   *ast.CallExpr
	id     *ast.Ident // the method
	on     ast.Expr   // the server or the namespace that has the method
	server ast.Expr   // with name, the namespace; nil when on is a variable with it
	name   ast.Expr
	event  ast.Expr // of OnEvent
	fn     ast.Expr
	sig    *types.Signature
	client string // for one on the Go client the v2 type of its receiver, Client or Socket
}

// A handler is a function literal that a registration has. The tool rewrites its signature,
// unless ctx is empty: then its parameters have no names, or it stays as it is.
type handler struct {
	of      *registration
	ctx     string     // the name of the added parameter
	conn    *types.Var // the parameter of type Conn
	connect bool       // it is OnConnect or a middleware of the server, whose context ends with it
	adds    bool       // it gets an error result
	stays   bool
}

// findHandlers finds the registrations that the tool rewrites. It runs ahead of the rules, because
// the context of a call depends on the handler around it.
func (s *source) findHandlers() {
	s.each(func(n ast.Node) {
		call, id, name := s.call(n)
		r := &registration{call: call, id: id}
		switch name {
		case "socketio.Server.OnConnect", "socketio.Server.OnDisconnect", "socketio.Server.OnError", "socketio.Server.OnEvent", "socketio.Server.Use":
			r.server, r.name = call.Fun.(*ast.SelectorExpr).X, call.Args[0]
		case "socketio.ServerNamespace.OnConnect", "socketio.ServerNamespace.OnDisconnect", "socketio.ServerNamespace.OnError",
			"socketio.ServerNamespace.OnEvent", "socketio.ServerNamespace.Use":
			if of, _, name := s.call(ast.Unparen(call.Fun.(*ast.SelectorExpr).X)); name == "socketio.Server.Of" {
				r.server, r.name = of.Fun.(*ast.SelectorExpr).X, of.Args[0]
			}
		case "client.Client.OnConnect", "client.Client.OnDisconnect", "client.Client.OnError", "client.Client.OnEvent",
			"client.Socket.OnConnect", "client.Socket.OnDisconnect", "client.Socket.OnError", "client.Socket.OnEvent":
			if _, ok := call.Fun.(*ast.SelectorExpr); !ok {
				return
			}
			s.clientCallback(r)
		default:
			return
		}
		r.on = call.Fun.(*ast.SelectorExpr).X
		r.fn = call.Args[len(call.Args)-1]
		if id.Name == "OnEvent" {
			r.event = call.Args[len(call.Args)-2]
		}
		var ok bool
		if r.sig, ok = types.Unalias(s.typeOf(r.fn)).Underlying().(*types.Signature); !ok || r.event != nil && !s.rewritable(r) {
			return
		}
		if stmt, ok := s.parents[call].(*ast.ExprStmt); !s.stable(r.fn) && (!ok || s.listOf(stmt) == nil) {
			return // there is no place to evaluate the function once
		}
		s.calls = append(s.calls, r)
		if lit, ok := ast.Unparen(r.fn).(*ast.FuncLit); ok {
			h := s.newHandler(r, lit)
			s.handlers[lit] = h
			if h.conn != nil && r.client != "" {
				s.peers[h.conn] = h
			}
		}
	})
}

func (s *source) newHandler(r *registration, lit *ast.FuncLit) *handler {
	h := &handler{of: r, connect: r.client == "" && (r.id.Name == "OnConnect" || r.id.Name == "Use"), stays: r.event != nil && resultsOf(r.sig) == twoResults}
	names := lit.Type.Params.List[0].Names
	if len(names) > 0 {
		h.conn, _ = s.pass.TypesInfo.Defs[names[0]].(*types.Var)
	}
	if h.stays {
		return h
	}
	h.adds = r.event != nil && resultsOf(r.sig) <= oneResult
	if len(names) == 0 {
		return h
	}
	taken := func(name string) bool {
		if s.pass.TypesInfo.Scopes[lit.Type].Lookup(name) != nil {
			return true
		}
		found := false
		ast.Inspect(lit, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && id.Name == name {
				obj := s.pass.TypesInfo.Uses[id]
				v, isVar := obj.(*types.Var)
				found = found || obj != nil && (!isVar || !v.IsField()) && (obj.Pos() < lit.Pos() || lit.End() <= obj.Pos())
			}
			return true
		})
		return found
	}
	h.ctx = "ctx"
	for i := '2'; taken(h.ctx); i++ {
		h.ctx = "ctx" + string(i)
	}
	return h
}

// handlerAround returns the innermost function literal around n that is registered on a server, or
// nil.
func (s *source) handlerAround(n ast.Node) *handler { return s.handlerIn(n, false) }

// handlerIn is handlerAround for a server or for the Go client.
func (s *source) handlerIn(n ast.Node, client bool) *handler {
	for fn := s.function(n); fn != nil; fn = s.function(fn) {
		if h := s.handlers[fn]; h != nil && (h.of.client != "") == client {
			return h
		}
	}
	return nil
}

// namespaceAround returns the namespace of the registration around n as a part of an edit, or nil.
func (s *source) namespaceAround(n ast.Node) any {
	h := s.handlerAround(n)
	if h == nil {
		return nil
	}
	if h.of.server != nil {
		name := new(string)
		s.namespaceFor(h.of.server, h.of.name, n, func(text string) { *name = text })
		return name
	}
	if root, _, ok := s.path(h.of.on); ok && s.visible(root, n.Pos()) {
		return s.text(h.of.on)
	}
	return nil
}

// The results of an event handler of v1.
const (
	noResult     = iota
	oneResult    // a value
	errorResult  // of type error
	valueOrError // a value and an error
	twoResults   // two values
	manyResults
)

func resultsOf(sig *types.Signature) int {
	isError := func(i int) bool {
		return types.Identical(sig.Results().At(i).Type(), types.Universe.Lookup("error").Type())
	}
	switch sig.Results().Len() {
	case 0:
		return noResult
	case 1:
		if isError(0) {
			return errorResult
		}
		return oneResult
	case 2:
		if isError(1) {
			return valueOrError
		}
		return twoResults
	}
	return manyResults
}

// reservedEvents are the events that v1 raises itself, and the ones that v2 does not deliver.
var reservedEvents = set("connect", "connect_error", "disconnect", "disconnecting", "error", "newListener", "removeListener")

func (s *source) reserved(event ast.Expr) bool {
	v := s.value(event)
	return v != nil && v.Kind() == constant.String && reservedEvents[constant.StringVal(v)]
}

// local reports whether a v1 client keeps an event of that name to itself.
func (s *source) local(event ast.Expr) bool {
	v := s.value(event)
	return v != nil && v.Kind() == constant.String && localEvents[constant.StringVal(v)]
}

// rewritable reports whether the tool can rewrite an event handler: it takes a Conn and at most
// two values, whose types the file can name, and acknowledges by its results.
func (s *source) rewritable(r *registration) bool {
	params := r.sig.Params()
	if s.reserved(r.event) || r.sig.Variadic() || params.Len() == 0 || params.Len() > 3 || resultsOf(r.sig) == manyResults {
		return false
	}
	if t := params.At(0).Type(); !isConn(t) && (r.client == "" || !isClientConn(t)) {
		return false
	}
	lit, isLit := ast.Unparen(r.fn).(*ast.FuncLit)
	for i := 1; i < params.Len(); i++ {
		t := params.At(i).Type()
		if name := v1Type(t); name == "socketio.AckFunc" || name == "client.AckFunc" || isConn(t) || isClientConn(t) {
			return false
		}
		if isLit && isEmptyInterface(t) && !s.opaque(lit, params.At(i)) {
			return false
		}
		if _, ok := s.typeSource(r.fn.Pos(), t); !ok {
			return false
		}
	}
	for i := range r.sig.Results().Len() {
		if _, ok := s.typeSource(r.fn.Pos(), r.sig.Results().At(i).Type()); !ok {
			return false
		}
	}
	return true
}

func isEmptyInterface(t types.Type) bool {
	i, ok := t.Underlying().(*types.Interface)
	_, param := types.Unalias(t).(*types.TypeParam)
	return ok && !param && i.Empty()
}

// opaque reports whether a function only passes a parameter of type interface{} on to other values
// of an interface type or compares it with nil, so that it can have another type.
func (s *source) opaque(lit *ast.FuncLit, param types.Object) bool {
	passed := map[ast.Expr]bool{}
	s.conversions(lit.Body, func(e ast.Expr, to types.Type) {
		if to != nil && types.IsInterface(to) {
			passed[ast.Unparen(e)] = true
		}
	})
	return !slices.ContainsFunc(s.usesOf(lit.Body, param), func(id *ast.Ident) bool {
		if b, ok := s.parents[id].(*ast.BinaryExpr); ok {
			return !s.pass.TypesInfo.Types[b.X].IsNil() && !s.pass.TypesInfo.Types[b.Y].IsNil()
		}
		if a, ok := s.parents[id].(*ast.AssignStmt); ok && (a.Tok == token.DEFINE || slices.Contains(a.Lhs, ast.Expr(id))) {
			return true
		}
		return !passed[id]
	})
}

// rewriteHandlers rewrites the registrations: a callback gets a context, and an event handler is
// registered with a descriptor of its payload.
func rewriteHandlers(s *source) {
	for _, r := range s.calls {
		s.claim(r.id)
		var on any = r.on
		if r.server == r.on {
			name := new(string)
			s.namespaceFor(r.server, r.name, r.on, func(text string) { *name = text })
			on = name
		}
		if r.client != "" {
			on = s.socket(r.call.Fun.(*ast.SelectorExpr))
		}
		if r.event != nil {
			s.rewriteEvent(r, on)
			continue
		}
		if r.client != "" {
			f := s.find(mechanical, clientAnchor, r.call, "the callback of %s gets a context", r.id.Name)
			if r.id.Name == "OnDisconnect" {
				f.category = review
				f.message += `; the reasons "io server disconnect" and "io client disconnect" are now "server namespace disconnect" and "client namespace disconnect"`
			}
			s.compose(f, r.call, on, "."+r.id.Name+"(", s.implementation(f, r), ")")
			continue
		}
		if r.id.Name == "Use" {
			f := s.find(review, callbacksAnchor, r.call, "the middleware gets a context and the credentials of the client, which are not in the query any more; OnError does not get its error")
			s.compose(f, r.call, on, ".Use(", s.implementation(f, r), ")")
			s.checked(f, r.call)
			continue
		}
		f := s.find(mechanical, callbacksAnchor, r.call, "the callback of %s gets a context, and the registration returns an error", r.id.Name)
		s.compose(f, r.call, on, "."+r.id.Name+"(", s.implementation(f, r), ")")
		s.checked(f, r.call)
	}
}

// rewriteEvent registers an event handler with a descriptor. PlainAck keeps the acknowledgement
// of v1, the results alone. A handler with an error as its only result keeps its own without it:
// null or an object with a code and a message.
func (s *source) rewriteEvent(r *registration, on any) {
	f := s.find(review, eventsAnchor, r.call, "OnEvent becomes a descriptor with the type of the payload")
	descriptor, end := "NewAckEvent[", "](" // of the types and of the name
	plain := ").PlainAck()"
	parts := []any{s.tuple(r.call, s.payloadTypes(r))}
	switch results := s.resultTypes(r); resultsOf(r.sig) {
	case noResult:
		descriptor = "NewEvent["
	case errorResult:
		descriptor, plain = "NewEvent[", ")"
		f.message += "; an error reaches the client as internal_error without its text"
	case valueOrError:
		f.message += "; an acknowledgement has the value or the error, not both"
		fallthrough
	case oneResult:
		parts = append(parts, ", ", results[0])
	case twoResults:
		parts = append(parts, ", ", s.tuple(r.call, results))
	}
	parts = append([]any{s.root(r.call) + descriptor}, parts...)
	handle := ".Handle("
	if r.client != "" {
		handle = ".HandleClient("
	}
	parts = append(parts, end, r.event, plain+handle, on, ", ", s.implementation(f, r), ")")
	s.compose(f, r.call, parts...)
	s.checked(f, r.call)
}

// payloadTypes returns the types of the values that an event handler gets.
func (s *source) payloadTypes(r *registration) []any {
	params := r.sig.Params()
	lit, h := s.registered(r)
	var list []any
	if lit != nil {
		list = fieldTypes(lit.Type.Params)[1:]
	}
	for i := 1; i < params.Len(); i++ {
		if h != nil && !h.stays && isEmptyInterface(params.At(i).Type()) {
			list[i-1] = s.packageName(lit.Pos(), "encoding/json", "json") + ".RawMessage"
		} else if lit == nil {
			text, _ := s.typeSource(r.fn.Pos(), params.At(i).Type())
			list = append(list, text)
		}
	}
	return list
}

func (s *source) resultTypes(r *registration) []any {
	if lit, _ := s.registered(r); lit != nil {
		if lit.Type.Results == nil {
			return nil
		}
		return fieldTypes(lit.Type.Results)
	}
	var list []any
	for i := range r.sig.Results().Len() {
		text, _ := s.typeSource(r.fn.Pos(), r.sig.Results().At(i).Type())
		list = append(list, text)
	}
	return list
}

func (s *source) registered(r *registration) (*ast.FuncLit, *handler) {
	lit, ok := ast.Unparen(r.fn).(*ast.FuncLit)
	if !ok {
		return nil, nil
	}
	return lit, s.handlers[lit]
}

// fieldTypes returns the type of each name of a list.
func fieldTypes(list *ast.FieldList) []any {
	var nodes []any
	for _, field := range list.List {
		for range max(1, len(field.Names)) {
			nodes = append(nodes, field.Type)
		}
	}
	return nodes
}

// tuple returns the type argument of a descriptor for a list of at most two types.
func (s *source) tuple(at ast.Node, list []any) []any {
	switch len(list) {
	case 0:
		return []any{"struct{}"}
	case 1:
		return list
	}
	return []any{s.root(at) + "Args2[", list[0], ", ", list[1], "]"}
}

// implementation returns the function of a registration with the signature of v2: the function literal
// itself, whose edits it adds, or a literal that calls the function.
func (s *source) implementation(f *finding, r *registration) []any {
	lit, h := s.registered(r)
	if lit != nil && !h.stays {
		s.rewriteSignature(f, r, lit, h)
		return []any{r.fn}
	}
	fn := []any{r.fn}
	if !s.stable(r.fn) {
		stmt := s.parents[r.call].(ast.Stmt)
		name := s.fresh(stmt, stmt.Pos(), "handler")
		s.insert(f, stmt.Pos(), before, name+" := ", r.fn, "\n")
		fn = []any{name}
	}
	name := func(base string) string { return unused(base, r.fn) }
	root, ctx, conn := s.root(r.call), name("ctx"), name("s")
	kind, peer := "*"+root+"Socket", conn
	switch {
	case r.client != "" && r.event != nil:
		kind, peer = root+"Endpoint", conn+".("+s.clientType(r.call, r.client)+")"
	case r.client != "":
		kind = s.clientType(r.call, r.client)
	}
	head := "func(" + ctx + " " + s.packageName(r.call.Pos(), "context", "context") + ".Context, " + conn + " " + kind
	call := func(args string) []any { return []any{fn, "(" + peer + args + ")"} }
	switch r.id.Name {
	case "Use":
		return []any{head + ", _ " + s.packageName(r.call.Pos(), "encoding/json", "json") + ".RawMessage) error { return ", call(""), " }"}
	case "OnConnect":
		return []any{head + ") error { return ", call(""), " }"}
	case "OnDisconnect":
		reason := name("reason")
		return []any{head + ", " + reason + " string) { ", call(", " + reason), " }"}
	case "OnError":
		err := name("err")
		return []any{head + ", " + err + " error) { ", call(", " + err), " }"}
	}
	types, results := s.payloadTypes(r), s.resultTypes(r)
	value, args := "_", ""
	switch len(types) {
	case 1:
		value = name("value")
		args = ", " + value
	case 2:
		value = name("args")
		args = ", " + value + ".First, " + value + ".Second"
	}
	parts := []any{head + ", " + value + " ", s.tuple(r.call, types), ") "}
	switch resultsOf(r.sig) {
	case noResult:
		return append(parts, "error {\n", call(args), "\nreturn nil\n}")
	case errorResult:
		return append(parts, "error { return ", call(args), " }")
	case oneResult:
		return append(parts, "(", results[0], ", error) { return ", call(args), ", nil }")
	case valueOrError:
		return append(parts, "(", results[0], ", error) { return ", call(args), " }")
	}
	result := s.tuple(r.call, results)
	return append(parts, "(", result, ", error) {\nfirst, second := ", call(args), "\nreturn ", result, "{First: first, Second: second}, nil\n}")
}

// rewriteSignature gives a function literal the parameters and the results of v2.
func (s *source) rewriteSignature(f *finding, r *registration, lit *ast.FuncLit, h *handler) {
	params := lit.Type.Params
	context := s.packageName(lit.Pos(), "context", "context") + ".Context, "
	if h.ctx != "" {
		context = h.ctx + " " + context
	}
	s.insert(f, params.Opening+1, before, context)
	if r.id.Name == "Use" {
		auth := ", "
		if len(params.List[0].Names) > 0 {
			auth = ", _ "
		}
		s.insert(f, params.List[0].End(), suffix, auth+s.packageName(lit.Pos(), "encoding/json", "json")+".RawMessage")
	}
	if r.event == nil {
		return
	}
	s.rewritePayload(f, r, lit, h)
	if !h.adds {
		return
	}
	results := lit.Type.Results
	switch {
	case results == nil:
		s.insert(f, params.End(), suffix, " error")
	case !results.Opening.IsValid():
		s.insert(f, results.Pos(), opening, "(")
		s.insert(f, results.End(), suffix, ", error)")
	case len(results.List[0].Names) > 0:
		s.insert(f, results.List[0].End(), suffix, ", _ error")
	default:
		s.insert(f, results.List[0].End(), suffix, ", error")
	}
	ast.Inspect(lit.Body, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.FuncLit:
			return false
		case *ast.ReturnStmt:
			if results == nil {
				s.insert(f, n.End(), suffix, " nil")
			} else if len(n.Results) > 0 {
				s.insert(f, n.End(), suffix, ", nil")
			}
		}
		return true
	})
	if results != nil || len(lit.Body.List) > 0 && terminates(lit.Body.List[len(lit.Body.List)-1]) {
		return
	}
	text := "return nil "
	switch file := s.fileOf(lit.Pos()).token; {
	case file.Line(lit.Body.Lbrace) != file.Line(lit.Body.Rbrace):
		text = "return nil\n"
	case len(lit.Body.List) > 0:
		text = "; return nil "
	}
	s.insert(f, lit.Body.Rbrace, before, text)
}

// rewritePayload makes one parameter of those behind the Conn, with the type of the descriptor.
func (s *source) rewritePayload(f *finding, r *registration, lit *ast.FuncLit, h *handler) {
	fields := lit.Type.Params.List
	named := len(fields[0].Names) > 0
	types := s.payloadTypes(r)
	switch len(types) {
	case 0:
		text := ", struct{}"
		if named {
			text = ", _ struct{}"
		}
		s.insert(f, fields[0].End(), suffix, text)
		return
	case 1:
		if text, ok := types[0].(string); ok {
			s.compose(f, fields[1].Type, text)
			s.retyped[r.sig.Params().At(1)] = text
		}
		return
	}
	args := ""
	if named {
		args = unused("args", lit) + " "
	}
	s.compose(f, span{fields[1].Pos(), fields[len(fields)-1].End()}, args, s.tuple(lit, types))
	unpack := ""
	for i, field := range []string{"First", "Second"} {
		param := r.sig.Params().At(i + 1)
		if text, ok := types[i].(string); ok {
			s.retyped[param] = text
		}
		if len(s.usesOf(lit.Body, param)) > 0 {
			unpack += "\n" + param.Name() + " := " + args[:len(args)-1] + "." + field
		}
	}
	if unpack != "" {
		start := s.lineEnd(lit.Body.Lbrace + 1)
		if file := s.fileOf(start); !bytes.HasPrefix(file.src[file.token.Offset(start):], []byte("\n")) {
			unpack += "\n"
		}
		s.insert(f, start, after, unpack)
	}
}

// terminates reports whether a statement surely ends its function, so that nothing has to follow.
func terminates(stmt ast.Stmt) bool {
	switch stmt := stmt.(type) {
	case *ast.ReturnStmt:
		return true
	case *ast.ExprStmt:
		call, ok := stmt.X.(*ast.CallExpr)
		if !ok {
			return false
		}
		id, ok := call.Fun.(*ast.Ident)
		return ok && id.Name == "panic"
	case *ast.BlockStmt:
		return len(stmt.List) > 0 && terminates(stmt.List[len(stmt.List)-1])
	case *ast.IfStmt:
		return stmt.Else != nil && terminates(stmt.Body) && terminates(stmt.Else)
	}
	return false
}
