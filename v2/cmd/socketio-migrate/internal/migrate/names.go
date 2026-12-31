package migrate

import (
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"slices"
	"strconv"
)

// A name is a variable that the tool declares: from pos to the end of scope.
type name struct {
	text  string
	pos   token.Pos
	scope *types.Scope
	err   bool // which nothing reads behind the check of the statement that sets it
}

// scopeAt returns the innermost scope of a position.
func (s *source) scopeAt(pos token.Pos) *types.Scope {
	if scope := s.pass.Pkg.Scope().Innermost(pos); scope != nil {
		return scope
	}
	return s.pass.Pkg.Scope()
}

// function returns the innermost function literal or declaration around n, or nil.
func (s *source) function(n ast.Node) ast.Node {
	for n = s.parents[n]; n != nil; n = s.parents[n] {
		switch n.(type) {
		case *ast.FuncLit, *ast.FuncDecl:
			return n
		}
	}
	return nil
}

func functionType(fn ast.Node) (*ast.FuncType, *ast.BlockStmt) {
	switch fn := fn.(type) {
	case *ast.FuncLit:
		return fn.Type, fn.Body
	case *ast.FuncDecl:
		return fn.Type, fn.Body
	}
	return nil, nil
}

// declarationAround returns the function declaration around n, or nil.
func (s *source) declarationAround(n ast.Node) *ast.FuncDecl {
	for ; n != nil; n = s.parents[n] {
		if fn, ok := n.(*ast.FuncDecl); ok {
			return fn
		}
	}
	return nil
}

// uses returns the identifiers below root that refer to obj, in the order of the source.
func (s *source) usesOf(root ast.Node, obj types.Object) []*ast.Ident {
	var list []*ast.Ident
	ast.Inspect(root, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok && s.pass.TypesInfo.Uses[id] == obj {
			list = append(list, id)
		}
		return true
	})
	return list
}

// fresh returns base, or base with the smallest suffix 2, 3 and so on, that a variable declared
// at pos can have without a change for the code around it. The uses are places that will refer to
// the variable.
func (s *source) fresh(at ast.Node, pos token.Pos, base string, uses ...token.Pos) string {
	for i := 1; ; i++ {
		text := base
		if i > 1 {
			text += strconv.Itoa(i)
		}
		if s.free(at, pos, text) && !slices.ContainsFunc(uses, func(use token.Pos) bool { return !s.freeAt(use, text) }) {
			s.named = append(s.named, name{text, pos, s.scopeAt(pos), false})
			return text
		}
	}
}

// freeAt reports whether a name at pos does not refer to a variable of the application inside of
// a function.
func (s *source) freeAt(pos token.Pos, text string) bool {
	scope, obj := s.scopeAt(pos).LookupParent(text, pos)
	return obj == nil || s.outer(scope)
}

// outer reports whether a scope is that of the package, of a file or of the universe.
func (s *source) outer(scope *types.Scope) bool {
	return scope == types.Universe || scope == s.pass.Pkg.Scope() || scope.Parent() == s.pass.Pkg.Scope()
}

func (s *source) free(at ast.Node, pos token.Pos, text string) bool {
	scope := s.scopeAt(pos)
	for _, n := range s.named {
		if n.text == text && (n.scope == scope || !n.err && (n.scope.Contains(pos) || scope.Contains(n.pos))) {
			return false
		}
	}
	if scope.Lookup(text) != nil {
		return false
	}
	return s.shadowable(at, pos, text)
}

// shadowable reports whether no code in the scope at pos refers to a variable of an outer scope
// with the name.
func (s *source) shadowable(at ast.Node, pos token.Pos, text string) bool {
	scope := s.scopeAt(pos)
	_, obj := scope.LookupParent(text, pos)
	if obj == nil {
		return true
	}
	fn := s.declarationAround(at)
	return fn != nil && !slices.ContainsFunc(s.usesOf(fn, obj), func(id *ast.Ident) bool { return scope.Contains(id.Pos()) })
}

// errorName returns the name of the error variable for the statement stmt and whether the scope
// has the variable already. The name is err where that is possible.
func (s *source) errorName(stmt ast.Stmt) (string, bool) {
	const text = "err"
	pos := stmt.Pos()
	scope := s.scopeAt(pos)
	if slices.ContainsFunc(s.named, func(n name) bool { return n.text == text && n.scope == scope && n.pos < pos }) {
		return text, true
	}
	if obj := scope.Lookup(text); obj != nil && s.reusable(stmt, obj) {
		return text, obj.Pos() < pos
	}
	err := s.fresh(stmt, pos, text)
	s.named[len(s.named)-1].err = true
	return err, false
}

// reusable reports whether stmt can assign to the variable obj of its scope, or define it when
// the application defines it later: no code reads the value that the assignment overwrites.
func (s *source) reusable(stmt ast.Stmt, obj types.Object) bool {
	if v, ok := obj.(*types.Var); !ok || !types.Identical(v.Type(), types.Universe.Lookup("error").Type()) {
		return false
	}
	block := s.parents[stmt]
	if obj.Pos() > stmt.Pos() {
		// Declared later: the definition has to declare another variable too.
		definition, ok := s.definition(obj)
		return ok && s.shadowable(stmt, stmt.Pos(), obj.Name()) && s.parents[definition] == block && slices.ContainsFunc(definition.Lhs, func(e ast.Expr) bool {
			id, ok := e.(*ast.Ident)
			return ok && id.Name != "_" && s.pass.TypesInfo.Defs[id] != nil && s.pass.TypesInfo.Defs[id] != obj
		})
	}
	fn := s.function(stmt)
	kind, body := functionType(fn)
	if kind == nil || kind.Results != nil && kind.Results.Pos() <= obj.Pos() && obj.Pos() < kind.Results.End() {
		return false
	}
	if s.parents[stmt] != body {
		return false // it can be in a loop
	}
	for _, id := range s.usesOf(fn, obj) {
		if s.function(id) != fn {
			return false
		}
		if id.Pos() < stmt.Pos() {
			continue
		}
		assignment, ok := s.parents[id].(*ast.AssignStmt)
		return ok && s.parents[assignment] == block && slices.Contains(assignment.Lhs, ast.Expr(id)) &&
			!slices.ContainsFunc(assignment.Rhs, func(e ast.Expr) bool { return len(s.usesOf(e, obj)) > 0 })
	}
	return true
}

// definition returns the statement := that declares obj.
func (s *source) definition(obj types.Object) (*ast.AssignStmt, bool) {
	for id, def := range s.pass.TypesInfo.Defs {
		if def == obj {
			stmt, ok := s.parents[id].(*ast.AssignStmt)
			return stmt, ok
		}
	}
	return nil, false
}

// packageName returns the name by which the code at pos can refer to the package to, and has it
// imported under that name.
func (s *source) packageName(pos token.Pos, to, base string) string {
	f := s.fileOf(pos)
	imported := v1Import(to)
	if !rewritten(imported) {
		imported = ""
	}
	for _, spec := range f.syntax.Imports {
		if p := importPath(spec); p != to && p != imported || spec.Name != nil && (spec.Name.Name == "." || spec.Name.Name == "_") {
			continue
		}
		pkg, ok := s.pass.TypesInfo.Implicits[spec]
		if spec.Name != nil {
			pkg, ok = s.pass.TypesInfo.Defs[spec.Name]
		}
		if !ok {
			continue
		}
		if _, obj := s.scopeAt(pos).LookupParent(pkg.Name(), pos); obj == pkg {
			return pkg.Name()
		}
	}
	for i := 1; ; i++ {
		name := base
		if i > 1 {
			name = fmt.Sprint(base, i)
		}
		if n := slices.IndexFunc(f.needs, func(n need) bool { return n.name == name }); n >= 0 {
			if f.needs[n].path == to && s.unknownAt(pos, name) {
				return name
			}
			continue
		}
		if s.unknown(f, name) {
			f.needs = append(f.needs, need{name, to})
			return name
		}
	}
}

func (s *source) unknownAt(pos token.Pos, name string) bool {
	_, obj := s.scopeAt(pos).LookupParent(name, pos)
	return obj == nil
}

// unknown reports whether no identifier of the file and no declaration of the package has the
// name.
func (s *source) unknown(f *file, name string) bool {
	if s.pass.Pkg.Scope().Lookup(name) != nil {
		return false
	}
	found := false
	ast.Inspect(f.syntax, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.SelectorExpr:
			ast.Inspect(n.X, func(x ast.Node) bool {
				id, ok := x.(*ast.Ident)
				found = found || ok && id.Name == name
				return !found
			})
			return false
		case *ast.Ident:
			found = found || n.Name == name
		}
		return !found
	})
	return !found
}

// contextAt returns the context for a call at n as the parts of an edit: that of the v2 handler
// or callback that the tool writes around n, the innermost parameter of an enclosing function, the
// one of the socket that the call concerns, if any, or context.Background(). The context of
// OnConnect ends with the callback: a call that can run later, as in a function literal in it or
// with later set, gets the one of its socket.
func (s *source) contextAt(n ast.Node, socket []any, later bool) []any {
	return s.contextIn(n, socket, later, true)
}

// clientContext returns the context for a call on the Go client. V1 sends what a callback emits
// on its Conn on the connection of the callback only, as v2 does with the context of the callback.
// What it emits on the client itself, and a Connect, can be for the next connection.
func (s *source) clientContext(n ast.Node, conn bool) []any { return s.contextIn(n, nil, true, conn) }

// contextIn is contextAt, with callbacks set when the callbacks of the Go client count.
func (s *source) contextIn(n ast.Node, socket []any, later, callbacks bool) []any {
	pos := n.Pos()
	for fn := s.function(n); fn != nil; fn = s.function(fn) {
		h := s.handlers[fn]
		if h == nil || h.ctx == "" || h.of.client != "" && !callbacks {
			later = true
			continue
		}
		if !h.connect || !later {
			if _, obj := s.scopeAt(pos).LookupParent(h.ctx, pos); obj == nil || obj.Pos() < fn.Pos() || fn.End() <= obj.Pos() {
				return []any{h.ctx}
			}
			break
		}
		if socket != nil {
			return append(slices.Clone(socket), ".Context()")
		}
		if h.conn != nil && s.visible(h.conn, pos) {
			return []any{h.conn.Name() + ".Context()"}
		}
		return []any{s.background(pos)}
	}
	if ctx := s.contextParameter(n); ctx != "" {
		return []any{ctx}
	}
	if socket != nil {
		return append(slices.Clone(socket), ".Context()")
	}
	return []any{s.background(pos)}
}

func (s *source) background(pos token.Pos) string {
	return s.packageName(pos, "context", "context") + ".Background()"
}

// visible reports whether the name of an object refers to it at pos.
func (s *source) visible(obj types.Object, pos token.Pos) bool {
	_, found := s.scopeAt(pos).LookupParent(obj.Name(), pos)
	return found == obj
}

// contextParameter returns the innermost parameter of type context.Context of the functions
// around n, or "".
func (s *source) contextParameter(n ast.Node) string {
	for fn := s.function(n); fn != nil; fn = s.function(fn) {
		kind, _ := functionType(fn)
		for _, field := range kind.Params.List {
			named, ok := types.Unalias(s.typeOf(field.Type)).(*types.Named)
			if !ok || named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != "context" || named.Obj().Name() != "Context" {
				continue
			}
			for _, id := range field.Names {
				if id.Name != "_" && s.visible(s.pass.TypesInfo.Defs[id], n.Pos()) {
					return id.Name
				}
			}
		}
	}
	return ""
}

// unused returns base, or base with the smallest suffix 2, 3 and so on, that no identifier in the
// nodes has.
func unused(base string, nodes ...ast.Node) string {
	names := map[string]bool{}
	for _, n := range nodes {
		ast.Inspect(n, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok {
				names[id.Name] = true
			}
			return true
		})
	}
	text := base
	for i := 2; names[text]; i++ {
		text = fmt.Sprint(base, i)
	}
	return text
}

// stable reports whether e has the same value when it is evaluated later: it is a constant, a
// function, a variable that the function sets once and outside of a loop header, or a literal of these.
func (s *source) stable(e ast.Expr) bool {
	if tv := s.pass.TypesInfo.Types[e]; tv.Value != nil || tv.IsNil() {
		return true
	}
	switch e := ast.Unparen(e).(type) {
	case *ast.FuncLit:
		return true
	case *ast.Ident:
		switch obj := s.pass.TypesInfo.Uses[e].(type) {
		case *types.Func:
			return true
		case *types.Var:
			fn := s.declarationAround(e)
			return fn != nil && !s.outer(obj.Parent()) && len(s.writes(fn, obj)) == 0 && !s.inLoopHeader(obj)
		}
	case *ast.SelectorExpr:
		if _, ok := s.pass.TypesInfo.Uses[e.Sel].(*types.Func); ok {
			return s.pass.TypesInfo.Selections[e] == nil || s.stable(e.X)
		}
	case *ast.CompositeLit:
		return !slices.ContainsFunc(e.Elts, func(e ast.Expr) bool {
			if kv, ok := e.(*ast.KeyValueExpr); ok {
				id, _ := kv.Key.(*ast.Ident)
				if v, ok := s.pass.TypesInfo.Uses[id].(*types.Var); (!ok || !v.IsField()) && !s.stable(kv.Key) {
					return true
				}
				e = kv.Value
			}
			return !s.stable(e)
		})
	}
	return false
}

// inLoopHeader reports whether a variable is one of a for statement, which can be the same one for
// all iterations.
func (s *source) inLoopHeader(v *types.Var) bool {
	for id, def := range s.pass.TypesInfo.Defs {
		if def != v {
			continue
		}
		switch parent := s.parents[id].(type) {
		case *ast.RangeStmt:
			return true
		case *ast.AssignStmt:
			loop, ok := s.parents[parent].(*ast.ForStmt)
			return ok && loop.Init == ast.Stmt(parent)
		}
	}
	return false
}

// typeSource returns the source of a type for v2 at pos. It is false for a type that the file
// cannot name and for one of v1 that v2 does not have, such as parser.Buffer.
func (s *source) typeSource(pos token.Pos, t types.Type) (string, bool) {
	ok := true
	eachNamed(t, map[types.Type]bool{}, func(obj *types.TypeName) {
		if obj.Pkg() == nil || obj.Pkg() == s.pass.Pkg {
			return
		}
		ok = ok && obj.Exported()
		if rel, v1 := v1Package(obj.Pkg().Path()); v1 {
			ok = ok && isKept(qualifier(rel)+"."+obj.Name())
		}
	})
	if !ok {
		return "", false
	}
	return types.TypeString(t, func(p *types.Package) string {
		if p == s.pass.Pkg {
			return ""
		}
		to := p.Path()
		if _, v1 := v1Package(to); v1 && rewritten(to) {
			to = v2Import(to)
		}
		return s.packageName(pos, to, p.Name())
	}), true
}

// eachNamed calls visit for the named types that the source of a type mentions.
func eachNamed(t types.Type, seen map[types.Type]bool, visit func(*types.TypeName)) {
	if t == nil || seen[t] {
		return
	}
	seen[t] = true
	each := func(t types.Type) { eachNamed(t, seen, visit) }
	switch t := t.(type) {
	case *types.Named:
		visit(t.Obj())
		for i := range t.TypeArgs().Len() {
			each(t.TypeArgs().At(i))
		}
	case *types.Alias:
		visit(t.Obj())
	case *types.Map:
		each(t.Key())
		each(t.Elem())
	case interface{ Elem() types.Type }: // a pointer, slice, array or channel
		each(t.Elem())
	case *types.Struct:
		for i := range t.NumFields() {
			each(t.Field(i).Type())
		}
	case *types.Signature:
		each(t.Params())
		each(t.Results())
	case *types.Tuple:
		for i := range t.Len() {
			each(t.At(i).Type())
		}
	}
}
