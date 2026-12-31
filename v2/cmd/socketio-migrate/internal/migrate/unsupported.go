package migrate

import (
	"go/ast"
	"go/types"
	"strings"
	"unicode"
)

// reportUnsupported reports each use of v1 that no other rule has claimed and that v2 does not
// have with the same meaning. A name that v2 has with another meaning becomes undefined.
func reportUnsupported(s *source) {
	s.each(func(n ast.Node) {
		id, ok := n.(*ast.Ident)
		if !ok || s.claimed[id] {
			return
		}
		if field, ok := s.pass.TypesInfo.Uses[id].(*types.Var); ok && field.IsField() && field.Embedded() {
			if t := v1Type(field.Type()); reused[t] && strings.HasSuffix(t, "."+id.Name) && !s.aliased(field) {
				f := s.find(unsupported, mappingAnchor, id, "the field has the name of the embedded type %s, which the tool does not rewrite", t)
				s.replace(f, id.Pos(), id.End(), todo+snake(id.Name))
				return
			}
		}
		name, ok := s.declaration(id)
		if !ok || left(name) || isKept(name) {
			return
		}
		shown := name
		if method, ok := strings.CutPrefix(name, embedded); ok {
			shown = "socketio.Conn." + method + " of an interface"
		}
		h := hintFor(name)
		f := s.find(unsupported, h.anchor, s.qualified(id), "the tool does not rewrite %s", shown)
		if reused[name] {
			s.replace(f, id.Pos(), id.End(), todo+snake(id.Name))
			f.message += ", and v2 uses the name in another way"
		}
		if h.text != "" {
			f.message += ": " + h.text
		}
	})
}

// snake returns a Go name in lower case with underscores.
func snake(name string) string {
	var b strings.Builder
	upper := true
	for i, r := range name {
		if unicode.IsUpper(r) && !upper && i > 0 {
			b.WriteByte('_')
		}
		upper = unicode.IsUpper(r)
		b.WriteRune(unicode.ToLower(r))
	}
	return b.String()
}
