package migrate

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"strings"
)

const optionsAnchor = "options"

// An option says what becomes of a With function of v1.
type option struct {
	field string // of the v2 options; none when the option goes away
	// zero is set when the v1 default applies to every value that is not positive. V2 has it for
	// zero only.
	zero bool
	// only is set for an option of type bool that goes away with this value alone.
	only *bool
	note string // of the diagnostic of an option that goes away
}

func ptr(b bool) *bool { return &b }

const engineOptions = "socketio.WithEngineOptions"

// options are the v1 options that the tool rewrites. The others have no v2 form.
var options = map[string]option{
	"socketio.WithLogger":          {field: "Logger"},
	"socketio.WithWriteBufferSize": {field: "OutboundQueueGroups", zero: true},
	"socketio.WithCloseTimeout": {note: "v2 has no close timeout: the ping timeout of a session bounds its close " +
		"and the context of Shutdown that of the server"},
	engineOptions: {field: "Engine"},

	"engineio.WithLogger":            {field: "Logger"},
	"engineio.WithPingInterval":      {field: "PingInterval", zero: true},
	"engineio.WithPingTimeout":       {field: "PingTimeout", zero: true},
	"engineio.WithUpgradeTimeout":    {field: "UpgradeTimeout", zero: true},
	"engineio.WithMaxHTTPBufferSize": {field: "MaxPayload", zero: true},
	"engineio.WithTransports":        {field: "Transports"},
	"engineio.WithCookieEnabled":     {only: ptr(false), note: "v2 sets no cookie"},
	"engineio.WithCORS":              {note: "v2 writes CORS headers only for an origin that CheckOrigin allows"},
}

// rewriteOptions turns the options of NewServer into an Options literal. An option without a v2
// form stays in the literal, as the value of an undefined field.
func rewriteOptions(s *source) {
	s.each(func(n ast.Node) {
		call, id, name := s.call(n)
		if name != "socketio.NewServer" {
			return
		}
		s.claim(id)
		if call.Ellipsis.IsValid() {
			s.find(unsupported, optionsAnchor, call, "NewServer gets a list of options that is built at run time: write a socketio.Options")
			return
		}
		f := s.find(mechanical, optionsAnchor, call, "NewServer takes a socketio.Options and returns an error")
		s.insert(f, call.Lparen+1, before, s.root(call)+"Options{")
		s.insert(f, call.Rparen, opening, "}")
		s.rewriteList(call.Args, "")
		s.reportCORS(call)
		s.fallible(f, call, "server", func(token.Pos) string { return "*" + s.root(call) + "Server" })
	})
}

// rewriteList rewrites the options of a call and reports whether one of them stays.
func (s *source) rewriteList(list []ast.Expr, layer string) bool {
	stays := false
	for i, arg := range list {
		call, id, name := s.call(arg)
		opt, known := options[name]
		if known {
			s.claim(id)
		}
		switch {
		case !known, opt.only != nil && !s.is(call.Args[0], *opt.only), name == "engineio.WithCORS" && s.value(call.Args[0]) == nil,
			name == engineOptions && call.Ellipsis.IsValid():
			s.keepOption(arg, id, name)
			stays = true
			continue
		case s.repeated(list[i+1:], name):
			if name == engineOptions || !s.droppable(call.Args[0]) {
				s.keepOption(arg, id, name)
				stays = true
				continue
			}
			s.removeOption(s.find(mechanical, optionsAnchor, call, "a later option replaces this one"), list, i)
			continue
		case name == engineOptions:
			f := s.find(mechanical, optionsAnchor, call.Fun, "WithEngineOptions becomes the field Engine")
			if !s.rewriteList(call.Args, layer) {
				s.removeOption(f, list, i)
				continue
			}
			s.replace(f, call.Pos(), call.Lparen+1, "Engine: "+s.packageName(call.Pos(), v2Module+"/engineio", "engineio")+".Options{")
			s.replace(f, call.Rparen, call.Rparen+1, "}")
		case opt.field == "" || opt.zero && s.nonpositive(call.Args[0]):
			if !s.droppable(call.Args[0]) {
				s.keepOption(arg, id, name)
				stays = true
				continue
			}
			category, note := mechanical, opt.note
			if opt.zero {
				note = "the value selects the default"
			} else if name == "socketio.WithCloseTimeout" {
				category = review
			}
			s.removeOption(s.find(category, optionsAnchor, call, "%s goes away: %s", id.Name, note), list, i)
			continue
		case name == "engineio.WithTransports":
			f := s.find(mechanical, optionsAnchor, call.Fun, "WithTransports becomes the field Transports")
			if call.Ellipsis.IsValid() {
				s.replace(f, call.Pos(), call.Args[0].Pos(), "Transports: ")
				s.remove(f, call.Args[0].End(), call.End())
				break
			}
			s.replace(f, call.Pos(), call.Lparen+1, "Transports: []"+s.packageName(call.Pos(), v2Module+"/engineio/transport", "transport")+".Transport{")
			s.replace(f, call.Rparen, call.Rparen+1, "}")
		default:
			f := s.find(mechanical, optionsAnchor, call.Fun, "%s becomes the field %s", id.Name, opt.field)
			s.replace(f, call.Pos(), call.Args[0].Pos(), opt.field+": ")
			s.remove(f, call.Args[0].End(), call.End())
			if name == "engineio.WithMaxHTTPBufferSize" {
				s.rewriteLimit(f, call.Args[0])
			}
		}
		stays = true
	}
	return stays
}

// rewriteLimit converts the limit of a message from int64 to int. V2 has a second limit, for a
// whole event, that a larger value has to raise too.
func (s *source) rewriteLimit(f *finding, arg ast.Expr) {
	if !s.untyped(arg) {
		s.wrap(f, arg, "int(", ")")
	}
	const eventLimit = 1 << 20 // the default of MaxEventBytes
	if v := s.value(arg); v == nil || constant.Compare(v, token.GTR, constant.MakeInt64(eventLimit)) {
		f.category = review
		f.message += "; for events above 1 MiB raise MaxEventBytes of socketio.Options too, and above 8 MiB HandlerQueueBytes and OutboundQueueBytes"
	}
}

// keepOption leaves an option without a v2 form in the literal, where the build fails.
func (s *source) keepOption(arg ast.Expr, id *ast.Ident, name string) {
	message := "v2 has no form of an option that is built at run time"
	if id != nil && strings.Contains(name, ".With") {
		s.claim(id)
		message = "the tool does not rewrite this use of " + name
	}
	s.insert(s.find(unsupported, optionsAnchor, arg, "%s", message), arg.Pos(), opening, todo+"option: ")
}

// repeated reports whether a later option of the list has the name.
func (s *source) repeated(rest []ast.Expr, name string) bool {
	for _, arg := range rest {
		if _, _, other := s.call(arg); other == name {
			return true
		}
	}
	return false
}

// removeOption deletes an option with its comma and with the comment and the line it leaves
// behind.
func (s *source) removeOption(f *finding, list []ast.Expr, i int) {
	file := s.fileOf(list[i].Pos())
	pos, end := list[i].Pos(), list[i].End()
	offset := func(p token.Pos) int { return file.token.Offset(p) }
	rest := string(file.src[offset(end):])
	if trimmed := strings.TrimLeft(rest, " \t\n"); strings.HasPrefix(trimmed, ",") {
		end += token.Pos(len(rest) - len(trimmed) + 1)
	}
	end = s.lineEnd(end)
	lead := string(file.src[:offset(pos)])
	line := strings.TrimRight(lead, " \t")
	if strings.HasSuffix(line, "\n") && strings.HasPrefix(string(file.src[offset(end):]), "\n") {
		pos -= token.Pos(len(lead) - len(line))
		end++
	}
	s.remove(f, pos, end)
}

// droppable reports whether the build and the behaviour of the application do not change without
// an expression: it calls nothing, and its local variables have another use.
func (s *source) droppable(e ast.Expr) bool {
	ok := true
	ast.Inspect(e, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			ok = ok && s.pass.TypesInfo.Types[n.Fun].IsType()
		case *ast.UnaryExpr:
			ok = ok && n.Op != token.ARROW
		case *ast.FuncLit:
			ok = false
		case *ast.Ident:
			v, isVar := s.pass.TypesInfo.Uses[n].(*types.Var)
			fn := s.declarationAround(e)
			if isVar && !v.IsField() && fn != nil && !s.outer(v.Parent()) && !s.isParameter(fn, v) {
				ok = ok && len(s.usesOf(fn, v)) > len(s.usesOf(e, v))
			}
		}
		return ok
	})
	return ok
}

func (s *source) isParameter(fn *ast.FuncDecl, v *types.Var) bool {
	sig, ok := s.pass.TypesInfo.Defs[fn.Name].Type().(*types.Signature)
	if !ok {
		return false
	}
	for i := range sig.Params().Len() {
		if sig.Params().At(i) == v {
			return true
		}
	}
	return sig.Recv() == v
}

func (s *source) is(e ast.Expr, want bool) bool {
	v := s.value(e)
	return v != nil && v.Kind() == constant.Bool && constant.BoolVal(v) == want
}

func (s *source) nonpositive(e ast.Expr) bool {
	v := s.value(e)
	return v != nil && constant.Sign(v) <= 0
}
