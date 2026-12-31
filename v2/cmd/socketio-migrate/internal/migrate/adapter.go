package migrate

import (
	"fmt"
	"go/ast"
	"go/types"
	"slices"
	"strings"
	"unicode"
)

const adapterAnchor = "adapter"

// An adapter is a type that the tool writes for the conversions of a Conn to an interface of the
// project that *Socket does not implement.
type adapter struct {
	to    *types.Named
	sites []ast.Expr
}

// adaptable reports whether the tool can write an adapter for an interface: it has a name, and
// the file can name the types of its methods.
func (s *source) adaptable(e ast.Expr, to types.Type) (*types.Named, bool) {
	named, ok := types.Unalias(to).(*types.Named)
	if !ok || named.TypeArgs().Len() > 0 {
		return nil, false
	}
	i := named.Underlying().(*types.Interface)
	for n := range i.NumMethods() {
		if _, ok := conversions[i.Method(n).Name()]; !ok && !alike[i.Method(n).Name()] {
			if _, ok := s.typeSource(e.Pos(), i.Method(n).Type()); !ok {
				return nil, false
			}
		}
	}
	return named, true
}

// adapt records the conversion of e to an interface.
func (s *source) adapt(e ast.Expr, to *types.Named) {
	for _, a := range s.adapters {
		if a.to == to {
			a.sites = append(a.sites, e)
			return
		}
	}
	s.adapters = append(s.adapters, &adapter{to, []ast.Expr{e}})
}

// writeAdapters appends each adapter to the file of its first conversion, a test file only when
// no other one has any, so that a package and its test variant get the same text.
func (s *source) writeAdapters() {
	names := map[string]bool{}
	for _, a := range s.adapters {
		isTest := func(e ast.Expr) bool { return strings.HasSuffix(s.fileOf(e.Pos()).token.Name(), "_test.go") }
		if i := slices.IndexFunc(a.sites, func(e ast.Expr) bool { return !isTest(e) }); i > 0 {
			a.sites[0], a.sites[i] = a.sites[i], a.sites[0]
		}
		runes := []rune(a.to.Obj().Name())
		runes[0] = unicode.ToUpper(runes[0])
		base := "socketioMigrate" + string(runes) + "Adapter"
		name := base
		for i := 2; names[name] || s.pass.Pkg.Scope().Lookup(name) != nil; i++ {
			name = fmt.Sprint(base, i)
		}
		names[name] = true
		for i, e := range a.sites {
			f := s.find(review, adapterAnchor, e, "*socketio.Socket of v2 does not implement %s: the adapter %s does", s.typeText(a.to), name)
			if i == 0 {
				if obj, _, _ := types.LookupFieldOrMethod(a.to, false, nil, "Emit"); obj != nil {
					f.message += ". An event that cannot be encoded or sent is logged at WARN or DEBUG, and OnError does not get it"
				}
				file := s.fileOf(e.Pos())
				s.insert(f, file.token.Pos(file.token.Size()), after, "\n", s.adapterSource(a, name, file.syntax))
			}
			on := s.namespaceAround(e)
			if on == nil {
				on = todo + "namespace"
				f.message += ". Write the namespace of the socket"
			}
			s.wrap(f, e, name+"{socket: ", []any{", namespace: ", on, "}"})
		}
	}
}

// conversions are the bodies of the methods that differ between Conn and *Socket. SOCKETIO stands
// for the name of the package, and Emit is in emitBody.
var conversions = map[string]string{
	"Emit":       "",
	"Context":    "data, _ := SOCKETIO.Data[any](a.socket)\nreturn data",
	"SetContext": "SOCKETIO.SetData(a.socket, ctx)",
	"Namespace":  "return a.namespace.Name()",
	"ID":         "return string(a.socket.ID())",
	"Join":       "for _, room := range rooms {\n_ = a.socket.Join(SOCKETIO.Room(room))\n}",
	"Leave":      "_ = a.socket.Leave(SOCKETIO.Room(room))",
	"LeaveAll":   "_ = a.socket.LeaveAll()",
	"Rooms":      "var names []string\nfor _, room := range a.socket.Rooms() {\nnames = append(names, string(room))\n}\nreturn names",
	"Disconnect": "_ = a.socket.Disconnect()",
}

// parameters are the ones of the methods of Conn that conversions use.
var parameters = map[string]string{
	"Emit": "event string, args ...interface{}", "SetContext": "ctx interface{}", "Join": "rooms ...string", "Leave": "room string",
}

const emitBody = `list := make([]PARSER.Arguments, len(args))
for i, arg := range args {
	var err error
	if list[i], err = PARSER.JSON[any](PARSER.Limits{}).Encode(arg); err != nil {
		a.namespace.Logger().Warn("event not encoded", "event", event, "err", err)
		return
	}
}
values, err := PARSER.Concat(list...)
if err != nil {
	a.namespace.Logger().Warn("event not encoded", "event", event, "err", err)
	return
}
packet, err := PARSER.EventPacket(a.namespace.Name(), nil, event, values)
if err != nil {
	a.namespace.Logger().Warn("event not encoded", "event", event, "err", err)
	return
}
if err := a.socket.SendPacket(a.socket.Context(), packet); err != nil {
	a.namespace.Logger().Debug("event not sent", "event", event, "err", err)
}`

// adapterSource returns the declaration of an adapter. Its values are equal when those of Conn
// were, so that they can be the keys of a map.
func (s *source) adapterSource(a *adapter, name string, file *ast.File) string {
	pos := file.Name.Pos()
	socketio := s.packageName(pos, v2Module, "socketio")
	var out strings.Builder
	fmt.Fprintf(&out, "// %s has the methods of %s on a *%s.Socket.\ntype %s struct {\nsocket *%s.Socket\nnamespace *%s.Namespace\n}\n",
		name, s.typeText(a.to), socketio, name, socketio, socketio)
	i := a.to.Underlying().(*types.Interface)
	for n := range i.NumMethods() {
		m := i.Method(n)
		sig := m.Type().(*types.Signature)
		body, converted := conversions[m.Name()]
		results, _ := s.typeSource(pos, sig.Results())
		if sig.Results().Len() == 1 {
			results, _ = s.typeSource(pos, sig.Results().At(0).Type())
		} else if sig.Results().Len() == 0 {
			results = ""
		}
		switch {
		case m.Name() == "Emit":
			parser := s.packageName(pos, v2Module+"/parser", "parser")
			body = strings.ReplaceAll(emitBody, "PARSER", parser)
		case converted:
			body = strings.ReplaceAll(body, "SOCKETIO", socketio)
		case alike[m.Name()]:
			body = "return a.socket." + m.Name() + "()"
		default:
			params, _ := s.typeSource(pos, sig.Params())
			if sig.Variadic() {
				at := strings.LastIndex(params, "[]")
				params = params[:at] + "..." + params[at+2:]
			}
			// On one line, where the build fails.
			fmt.Fprintf(&out, "\nfunc (a %s) %s%s %s { panic(%sconn_%s) }\n", name, m.Name(), params, results, todo, snake(m.Name()))
			continue
		}
		fmt.Fprintf(&out, "\nfunc (a %s) %s(%s) %s {\n%s\n}\n", name, m.Name(), parameters[m.Name()], results, body)
	}
	return out.String()
}
