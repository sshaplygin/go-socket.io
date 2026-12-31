package migrate

import (
	"go/ast"
	"go/constant"
	"go/token"
	"go/types"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// A source is a package that is being rewritten.
type source struct {
	pass    *analysis.Pass
	files   []*file // with an import of v1 or a value of a v1 type, sorted by name
	parents map[ast.Node]ast.Node

	rule     string // that runs
	findings []*finding
	edits    []*edit
	removed  []span
	claimed  map[*ast.Ident]bool
	named    []name                  // introduced by the tool
	uses     []namespaceUse          // of the rules ahead of rewriteNamespaces
	handlers map[ast.Node]*handler   // the function literals that the application registers
	calls    []*registration         // of callbacks and event handlers that the tool rewrites
	retyped  map[types.Object]string // the types that parameters get
	adapters []*adapter
	peers    map[types.Object]*handler // the parameters of type Conn of the client callbacks
	sockets  bool                      // the package has namespace sockets of the Go client
	fields   map[types.Object]string   // the declarations of the struct fields of v1
	indexed  map[*types.Package]bool   // whose fields are in fields
	err      error
}

// A file is one of a source.
type file struct {
	syntax *ast.File
	token  *token.File
	src    []byte
	needs  []need // imports that the edits use
}

// A need is an import that the text of an edit refers to by name.
type need struct{ name, path string }

func newSource(pass *analysis.Pass) *source {
	s := &source{pass: pass, parents: map[ast.Node]ast.Node{}, claimed: map[*ast.Ident]bool{}, fields: map[types.Object]string{}, indexed: map[*types.Package]bool{},
		handlers: map[ast.Node]*handler{}, retyped: map[types.Object]string{}, peers: map[types.Object]*handler{}}
	for _, syntax := range pass.Files {
		f := &file{syntax: syntax, token: pass.Fset.File(syntax.FileStart)}
		if !s.usesV1(syntax) {
			continue
		}
		s.files = append(s.files, f)
		var stack []ast.Node
		ast.Inspect(syntax, func(n ast.Node) bool {
			if n == nil {
				stack = stack[:len(stack)-1]
				return true
			}
			if len(stack) > 0 {
				s.parents[n] = stack[len(stack)-1]
			}
			stack = append(stack, n)
			return true
		})
	}
	slices.SortFunc(s.files, func(a, b *file) int { return strings.Compare(a.token.Name(), b.token.Name()) })
	return s
}

// usesV1 reports whether the file imports a v1 package or the archived upstream, or uses a
// declaration of v1.
func (s *source) usesV1(syntax *ast.File) bool {
	for _, spec := range syntax.Imports {
		if _, ok := v1Package(importPath(spec)); ok || isUpstream(importPath(spec)) {
			return true
		}
	}
	found := false
	ast.Inspect(syntax, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok && !found {
			_, found = s.declaration(id)
		}
		return !found
	})
	return found
}

// read loads the source text of the files. It leaves out, with a diagnostic, the ones that the
// go command generated from another file, as for cgo: an edit would change the build cache.
func (s *source) read() error {
	kept := s.files[:0]
	for _, f := range s.files {
		if s.pass.Fset.Position(f.syntax.Package).Filename != f.token.Name() || filepath.Ext(f.token.Name()) != ".go" {
			s.rule = "socketiounsupported"
			s.find(unsupported, manualAnchor, f.syntax.Name, "the tool does not rewrite a file that uses cgo or has line directives")
			continue
		}
		var err error
		if f.src, err = s.pass.ReadFile(f.token.Name()); err != nil {
			return err
		}
		kept = append(kept, f)
	}
	s.files = kept
	return nil
}

func (s *source) fileOf(pos token.Pos) *file {
	for _, f := range s.files {
		if f.syntax.FileStart <= pos && pos <= f.syntax.FileEnd {
			return f
		}
	}
	return nil
}

// text returns the source of a node, without edits.
func (s *source) text(n ast.Node) string { return s.textBetween(n.Pos(), n.End()) }

func (s *source) textBetween(pos, end token.Pos) string {
	f := s.fileOf(pos)
	return string(f.src[f.token.Offset(pos):f.token.Offset(end)])
}

// each calls visit for the nodes of all files, in the order of the source.
func (s *source) each(visit func(ast.Node)) {
	for _, f := range s.files {
		ast.Inspect(f.syntax, func(n ast.Node) bool {
			if n != nil {
				visit(n)
			}
			return true
		})
	}
}

// claim records that the current rule deals with a use of a v1 declaration.
func (s *source) claim(id *ast.Ident) { s.claimed[id] = true }

// declaration returns the name of the v1 declaration that an identifier uses, in the form of the
// tables in declarations.go. A field or method that a struct of the application gets from an
// embedded v1 type has the name of that type. For an interface of the application the name
// starts with embedded, because its value is no Conn.
func (s *source) declaration(id *ast.Ident) (string, bool) {
	obj := s.pass.TypesInfo.Uses[id]
	if obj == nil || obj.Pkg() == nil {
		return "", false
	}
	if _, ok := obj.(*types.PkgName); ok {
		return "", false
	}
	rel, ok := v1Package(obj.Pkg().Path())
	if !ok {
		return "", false
	}
	prefix := qualifier(rel) + "."
	switch obj := obj.(type) {
	case *types.Var:
		if obj.IsField() {
			s.index(obj.Pkg())
			name, ok := s.fields[obj.Origin()]
			return name, ok
		}
	case *types.Func:
		recv := obj.Type().(*types.Signature).Recv()
		if recv == nil {
			break
		}
		owner := typeName(recv.Type())
		if sel, ok := s.parents[id].(*ast.SelectorExpr); ok && sel.Sel == id {
			t := s.receiver(sel)
			if name := v1Type(t); name != "" {
				return name + "." + obj.Name(), true
			}
			if t != nil && types.IsInterface(t) {
				return embedded + obj.Name(), true
			}
		}
		return prefix + owner + "." + obj.Name(), true
	}
	if obj.Parent() != obj.Pkg().Scope() {
		return "", false
	}
	return prefix + obj.Name(), true
}

// index records the exported fields of the struct types of a v1 package.
func (s *source) index(pkg *types.Package) {
	if s.indexed[pkg] {
		return
	}
	s.indexed[pkg] = true
	rel, _ := v1Package(pkg.Path())
	prefix := qualifier(rel) + "."
	for _, name := range pkg.Scope().Names() {
		if st, ok := pkg.Scope().Lookup(name).Type().Underlying().(*types.Struct); ok {
			for i := 0; i < st.NumFields(); i++ {
				if st.Field(i).Exported() {
					s.fields[st.Field(i)] = prefix + name + "." + st.Field(i).Name()
				}
			}
		}
	}
}

// receiver returns the type whose method or field a selector selects, behind the embedded
// fields that lead to it. It is nil for a qualified identifier.
func (s *source) receiver(sel *ast.SelectorExpr) types.Type {
	selection := s.pass.TypesInfo.Selections[sel]
	if selection == nil {
		return nil
	}
	t := selection.Recv()
	for _, i := range selection.Index()[:len(selection.Index())-1] {
		if st, ok := deref(t).Underlying().(*types.Struct); ok {
			t = st.Field(i).Type()
		}
	}
	return t
}

func deref(t types.Type) types.Type {
	if p, ok := types.Unalias(t).(*types.Pointer); ok {
		return types.Unalias(p.Elem())
	}
	return types.Unalias(t)
}

func typeName(t types.Type) string {
	if n, ok := deref(t).(*types.Named); ok {
		return n.Obj().Name()
	}
	return ""
}

// v1Type returns the name of a named v1 type or a pointer to one, else "".
func v1Type(t types.Type) string {
	if t == nil {
		return ""
	}
	n, ok := deref(t).(*types.Named)
	if !ok || n.Obj().Pkg() == nil {
		return ""
	}
	rel, ok := v1Package(n.Obj().Pkg().Path())
	if !ok {
		return ""
	}
	return qualifier(rel) + "." + n.Obj().Name()
}

func isConn(t types.Type) bool { return isInterface(t, "socketio.Conn") }

// isClientConn reports whether t is the interface Conn of the Go client.
func isClientConn(t types.Type) bool { return isInterface(t, "client.Conn") }

func isInterface(t types.Type, name string) bool {
	_, pointer := types.Unalias(t).(*types.Pointer)
	return !pointer && v1Type(t) == name
}

// call returns the selector of a call and the v1 declaration that it calls.
func (s *source) call(n ast.Node) (*ast.CallExpr, *ast.Ident, string) {
	call, ok := n.(*ast.CallExpr)
	if !ok {
		return nil, nil, ""
	}
	var id *ast.Ident
	switch fun := call.Fun.(type) {
	case *ast.SelectorExpr:
		id = fun.Sel
	case *ast.Ident:
		id = fun
	default:
		return nil, nil, ""
	}
	name, ok := s.declaration(id)
	if !ok {
		return nil, nil, ""
	}
	return call, id, name
}

// qualified returns the node of an identifier with its package or receiver.
func (s *source) qualified(id *ast.Ident) ast.Expr {
	if sel, ok := s.parents[id].(*ast.SelectorExpr); ok && sel.Sel == id {
		return sel
	}
	return id
}

func (s *source) typeOf(e ast.Expr) types.Type { return s.pass.TypesInfo.TypeOf(e) }

// value returns the value of a constant expression, or nil.
func (s *source) value(e ast.Expr) constant.Value { return s.pass.TypesInfo.Types[e].Value }

// untyped reports whether e is a constant without a type before its use gives it one, so that
// it also converts to another string or integer type.
func (s *source) untyped(e ast.Expr) bool {
	switch e := e.(type) {
	case *ast.BasicLit:
		return true
	case *ast.ParenExpr:
		return s.untyped(e.X)
	case *ast.UnaryExpr:
		return s.untyped(e.X)
	case *ast.BinaryExpr:
		return s.untyped(e.X) && s.untyped(e.Y)
	case *ast.SelectorExpr:
		return s.untyped(e.Sel)
	case *ast.Ident:
		c, ok := s.pass.TypesInfo.Uses[e].(*types.Const)
		if !ok {
			return false
		}
		b, ok := c.Type().(*types.Basic)
		return ok && b.Info()&types.IsUntyped != 0
	}
	return false
}
