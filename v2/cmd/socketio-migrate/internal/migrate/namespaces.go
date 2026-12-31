package migrate

import (
	"cmp"
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"slices"
	"strings"
	"unicode"
)

const namespacesAnchor = "namespaces"

// A namespaceUse is a place that needs the v2 namespace of a server and a name. V1 finds or
// creates the namespace each time; v2 does so in a call that takes a context and can fail.
type namespaceUse struct {
	server ast.Expr      // that has type *Server
	name   ast.Expr      // of the namespace
	call   *ast.CallExpr // that the variable replaces
}

// A namespaceKey identifies the uses that can share a variable.
type namespaceKey struct {
	fn     *ast.FuncDecl
	server string       // the fields that lead from root to the server
	root   types.Object // a variable
	name   string       // when it is constant
	by     types.Object // the variable with the name otherwise
}

// namespaceUses returns the uses of a source in its order.
func (s *source) namespaceUses() []namespaceUse {
	var uses []namespaceUse
	s.each(func(n ast.Node) {
		call, id, name := s.call(n)
		if name != "socketio.Server.Of" {
			return
		}
		if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
			s.claim(id)
			uses = append(uses, namespaceUse{sel.X, call.Args[0], call})
		}
	})
	return uses
}

func rewriteNamespaces(s *source) {
	s.each(func(n ast.Node) {
		if id, ok := n.(*ast.Ident); ok {
			if name, ok := s.declaration(id); ok && name == "socketio.ServerNamespace" {
				s.claim(id)
				s.replace(s.find(mechanical, namespacesAnchor, s.qualified(id), "socketio.ServerNamespace becomes socketio.Namespace"),
					id.Pos(), id.End(), renamed[name])
			}
		}
	})
	var keys []namespaceKey
	groups := map[namespaceKey][]namespaceUse{}
	for _, use := range s.namespaceUses() {
		key, ok := s.namespaceKey(use)
		if !ok {
			s.rewriteAlone(use)
			continue
		}
		if groups[key] == nil {
			keys = append(keys, key)
		}
		groups[key] = append(groups[key], use)
	}
	several := map[*ast.FuncDecl]int{}
	for _, key := range keys {
		several[key.fn]++
	}
	for _, key := range keys {
		s.rewriteGroup(key, groups[key], several[key.fn] > 1)
	}
}

// namespaceKey returns the key of a use whose server and name have the same value for the whole
// function.
func (s *source) namespaceKey(use namespaceUse) (namespaceKey, bool) {
	key := namespaceKey{fn: s.declarationAround(use.call)}
	var ok bool
	if key.root, key.server, ok = s.path(use.server); !ok || key.fn == nil {
		return key, false
	}
	if v := s.value(use.name); v != nil && v.Kind() == constant.String {
		if key.name = constant.StringVal(v); key.name == "" {
			key.name = "/"
		}
		return key, true
	}
	id, ok := use.name.(*ast.Ident)
	if !ok {
		return key, false
	}
	v, ok := s.pass.TypesInfo.Uses[id].(*types.Var)
	if !ok || s.outer(v.Parent()) || len(s.writes(key.fn, v)) > 0 {
		return key, false
	}
	key.by = v
	return key, true
}

// path splits an expression a.b.c into the variable a and the fields.
func (s *source) path(e ast.Expr) (types.Object, string, bool) {
	switch e := ast.Unparen(e).(type) {
	case *ast.Ident:
		v, ok := s.pass.TypesInfo.Uses[e].(*types.Var)
		return v, "", ok
	case *ast.SelectorExpr:
		field, ok := s.pass.TypesInfo.Uses[e.Sel].(*types.Var)
		if !ok {
			return nil, "", false
		}
		if !field.IsField() {
			return field, "", true // a variable of another package
		}
		root, fields, ok := s.path(e.X)
		return root, fields + "." + e.Sel.Name, ok
	}
	return nil, "", false
}

// writes returns the assignments below root to a variable, or to a field with the last name of
// a path, and the places that take the address of the variable.
func (s *source) writes(root ast.Node, v types.Object) []ast.Node {
	var list []ast.Node
	ast.Inspect(root, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.AssignStmt:
			for _, e := range n.Lhs {
				if id, ok := ast.Unparen(e).(*ast.Ident); ok && s.pass.TypesInfo.Uses[id] == v {
					list = append(list, n)
				}
			}
		case *ast.RangeStmt:
			for _, e := range []ast.Expr{n.Key, n.Value} {
				if id, ok := e.(*ast.Ident); ok && s.pass.TypesInfo.Uses[id] == v {
					list = append(list, n)
				}
			}
		case *ast.UnaryExpr:
			if id, ok := ast.Unparen(n.X).(*ast.Ident); ok && n.Op == token.AND && s.pass.TypesInfo.Uses[id] == v {
				list = append(list, n)
			}
		}
		return true
	})
	return list
}

// fieldWrites returns the assignments below root to a field of a path.
func (s *source) fieldWrites(root ast.Node, path string) []ast.Node {
	var list []ast.Node
	names := strings.Split(path, ".")[1:]
	ast.Inspect(root, func(n ast.Node) bool {
		if n, ok := n.(*ast.AssignStmt); ok {
			for _, e := range n.Lhs {
				if sel, ok := ast.Unparen(e).(*ast.SelectorExpr); ok && slices.Contains(names, sel.Sel.Name) {
					list = append(list, n)
				}
			}
		}
		return true
	})
	return list
}

// rewriteAlone rewrites a use in place.
func (s *source) rewriteAlone(use namespaceUse) {
	f := s.find(mechanical, namespacesAnchor, use.call, "Of becomes Server.Namespace, which takes a context and returns an error")
	s.replace(f, use.server.End(), use.call.Lparen+1, ".Namespace("+s.contextAt(use.call, use.call.Pos())+", ")
	s.fallible(f, use.call, "nsp", func(token.Pos) string { return "*" + s.root(use.call) + "Namespace" })
}

// rewriteGroup declares one variable ahead of the statement of the first use, in the innermost
// block around all uses, and replaces them. A function literal counts as the place of a use in
// it, so that the namespace exists before a handler needs it.
func (s *source) rewriteGroup(key namespaceKey, uses []namespaceUse, several bool) {
	stmt := s.place(key, uses)
	if stmt == nil {
		for _, use := range uses {
			// The statement of the use itself: the value of the server can differ from use to use.
			if len(uses) > 1 && s.place(key, []namespaceUse{use}) != nil {
				s.rewriteGroup(key, []namespaceUse{use}, several)
			} else {
				s.rewriteAlone(use)
			}
		}
		return
	}
	first := uses[0]
	if variable, ok := s.defines(stmt, uses); ok {
		s.rewriteAlone(first)
		for _, use := range uses[1:] {
			f := s.find(mechanical, namespacesAnchor, use.call, "Of becomes the variable %s", variable)
			s.replace(f, use.call.Pos(), use.call.End(), variable)
		}
		return
	}
	if parent, ok := s.parents[first.call].(ast.Stmt); ok && parent == stmt && len(uses) == 1 {
		s.rewriteAlone(first)
		return
	}
	base := "nsp"
	if several && key.name != "/" {
		base += camel(key.name)
	}
	places := make([]token.Pos, len(uses))
	for i, use := range uses {
		places[i] = use.call.Pos()
	}
	variable := s.fresh(stmt, stmt.Pos(), base, places...)
	err, _ := s.errorName(stmt)
	f := s.find(mechanical, namespacesAnchor, first.call, "Of becomes the variable %s with the result of Server.Namespace", variable)
	s.insert(f, stmt.Pos(), before, variable+", "+err+" := "+s.text(first.server)+".Namespace("+s.contextAt(stmt, stmt.Pos())+", "+s.text(first.name)+")\n"+
		s.checkText(f, stmt, err)+"\n")
	for i, use := range uses {
		if i > 0 {
			f = s.find(mechanical, namespacesAnchor, use.call, "Of becomes the variable %s", variable)
		}
		if parent, ok := s.parents[use.call].(*ast.ExprStmt); ok {
			s.replace(f, parent.Pos(), parent.End(), "_ = "+variable)
			continue
		}
		s.replace(f, use.call.Pos(), use.call.End(), variable)
	}
}

// defines returns the variable of the statement x := server.Of(name) when the other uses can
// refer to x.
func (s *source) defines(stmt ast.Stmt, uses []namespaceUse) (string, bool) {
	definition, ok := stmt.(*ast.AssignStmt)
	if !ok || definition.Tok != token.DEFINE || len(definition.Lhs) != 1 || definition.Rhs[0] != ast.Expr(uses[0].call) {
		return "", false
	}
	id := definition.Lhs[0].(*ast.Ident)
	v := s.pass.TypesInfo.Defs[id]
	if v == nil || len(s.writes(s.declarationAround(stmt), v)) > 0 {
		return "", false
	}
	for _, use := range uses[1:] {
		if _, obj := s.scopeAt(use.call.Pos()).LookupParent(id.Name, use.call.Pos()); obj != v {
			return "", false
		}
	}
	return id.Name, true
}

// place returns the statement in front of which a variable for the uses can be declared, or nil.
// The server has to have its value there already.
func (s *source) place(key namespaceKey, uses []namespaceUse) ast.Stmt {
	if stmt := s.placeIn(key.fn, key, uses); stmt != nil {
		return stmt
	}
	fn := s.function(uses[0].call)
	for _, use := range uses {
		if s.function(use.call) != fn {
			return nil
		}
	}
	return s.placeIn(fn, key, uses)
}

func (s *source) placeIn(fn ast.Node, key namespaceKey, uses []namespaceUse) ast.Stmt {
	_, body := functionType(fn)
	lifted := true                         // no use is outside of the function literals
	paths := make([][]ast.Stmt, len(uses)) // the statements around each use, from the outermost
	for i, use := range uses {
		direct := true
		for n := ast.Node(use.call); n != nil && n != body; n = s.parents[n] {
			if _, ok := n.(*ast.FuncLit); ok {
				direct = false
				paths[i] = nil
				continue
			}
			if stmt, ok := n.(ast.Stmt); ok && s.listOf(stmt) != nil {
				paths[i] = append(paths[i], stmt)
			}
		}
		slices.Reverse(paths[i])
		lifted = lifted && !direct
	}
	var place ast.Stmt
	for depth := 0; ; depth++ {
		if slices.ContainsFunc(paths, func(p []ast.Stmt) bool { return len(p) <= depth }) {
			break
		}
		block := s.parents[paths[0][depth]]
		if slices.ContainsFunc(paths, func(p []ast.Stmt) bool { return s.parents[p[depth]] != block }) {
			break
		}
		place = slices.MinFunc(paths, func(a, b []ast.Stmt) int { return cmp.Compare(a[depth].Pos(), b[depth].Pos()) })[depth]
		if slices.ContainsFunc(paths, func(p []ast.Stmt) bool { return p[depth] != paths[0][depth] }) {
			break
		}
	}
	if place == nil || !s.assigned(key, place, lifted) {
		return nil
	}
	return place
}

// assigned reports whether the server has at a statement the value that all uses get. When all of
// them are in function literals, which can run later, that is not known for a variable of the
// package or a field, unless this function sets it before.
func (s *source) assigned(key namespaceKey, place ast.Stmt, lifted bool) bool {
	writes := s.fieldWrites(key.fn, key.server)
	writes = append(writes, s.writes(key.fn, key.root)...)
	for _, w := range writes {
		if w.Pos() >= place.Pos() || s.function(w) != ast.Node(key.fn) {
			return false
		}
	}
	local := !s.outer(key.root.Parent())
	if local {
		if _, obj := s.scopeAt(place.Pos()).LookupParent(key.root.Name(), place.Pos()); obj != key.root {
			return false
		}
	}
	if key.by != nil {
		if _, obj := s.scopeAt(place.Pos()).LookupParent(key.by.Name(), place.Pos()); obj != key.by {
			return false
		}
	}
	return !lifted || local && key.server == "" || len(writes) > 0
}

// camel returns the letters and digits of a namespace as a part of a Go name.
func camel(name string) string {
	var b strings.Builder
	start := true
	for _, r := range name {
		switch {
		case !unicode.IsLetter(r) && !unicode.IsDigit(r):
			start = true
		case start:
			b.WriteRune(unicode.ToUpper(r))
			start = false
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}
