package migrate

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"strconv"
	"strings"
)

const importsAnchor = "imports"

func importPath(spec *ast.ImportSpec) string {
	path, err := strconv.Unquote(spec.Path.Value)
	if err != nil {
		return ""
	}
	return path
}

// v2Import returns the v2 import path for the one of a v1 package.
func v2Import(path string) string { return v2Module + strings.TrimPrefix(path, v1Module) }

// v1Import is the reverse of v2Import, and "" for another path.
func v1Import(path string) string {
	if rel, ok := strings.CutPrefix(path, v2Module); ok {
		return v1Module + rel
	}
	return ""
}

// reportUpstream reports an import of the archived module that v1 comes from. Its API differs
// from v1, so that the package gets no edit.
func (s *source) reportUpstream() bool {
	for _, f := range s.files {
		for _, spec := range f.syntax.Imports {
			if isUpstream(importPath(spec)) {
				s.rule = "socketioimports"
				s.find(unsupported, "upstream", spec, "the tool rewrites github.com/sshaplygin/go-socket.io only: migrate from %s to that module first", upstream)
				return true
			}
		}
	}
	return false
}

// rewriteImports rewrites the import paths, adds the imports that the edits of the other rules
// use and removes the ones that they leave without a use. It runs last.
func rewriteImports(s *source) {
	if s.err = s.resolve(); s.err != nil {
		return
	}
	for _, f := range s.files {
		if s.err = s.importsOf(f); s.err != nil {
			return
		}
	}
	s.err = s.resolve()
}

func (s *source) importsOf(f *file) error {
	used, err := s.usedNames(f)
	if err != nil {
		return err
	}
	var last *finding
	for _, spec := range f.syntax.Imports {
		path := importPath(spec)
		rel, v1 := v1Package(path)
		if v1 && !rewritten(path) {
			s.find(unsupported, importsAnchor, spec, "the tool does not rewrite package %s of v1", rel)
			continue
		}
		pkg := s.pass.TypesInfo.Implicits[spec]
		if spec.Name != nil {
			pkg = s.pass.TypesInfo.Defs[spec.Name]
		}
		switch {
		case pkg != nil && pkg.Name() != "." && pkg.Name() != "_" && !used[pkg.Name()]:
			last = s.find(mechanical, importsAnchor, spec, "nothing uses the import %s any more", path)
			s.removeImport(last, f, spec)
		case v1:
			last = s.find(mechanical, importsAnchor, spec, "the import path becomes %s", v2Import(path))
			s.replace(last, spec.Path.Pos(), spec.Path.End(), strconv.Quote(v2Import(path)))
		}
	}
	f.needs = slices.DeleteFunc(f.needs, func(n need) bool { return !used[n.name] })
	if len(f.needs) == 0 {
		return nil
	}
	if last == nil {
		last = s.find(mechanical, importsAnchor, f.syntax.Name, "the file needs another import")
	}
	s.addImports(last, f)
	return nil
}

// usedNames returns the names that qualify an identifier in the file with the edits so far.
func (s *source) usedNames(f *file) (map[string]bool, error) {
	syntax, err := parser.ParseFile(token.NewFileSet(), f.token.Name(), s.apply(f), parser.SkipObjectResolution)
	if err != nil {
		return nil, fmt.Errorf("the edits do not parse: %w", err)
	}
	used := map[string]bool{}
	ast.Inspect(syntax, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok {
			if id, ok := sel.X.(*ast.Ident); ok {
				used[id.Name] = true
			}
		}
		return true
	})
	return used, nil
}

func (s *source) removeImport(f *finding, in *file, spec *ast.ImportSpec) {
	var n ast.Node = spec
	if decl := s.parents[spec].(*ast.GenDecl); !decl.Lparen.IsValid() {
		n = decl
	}
	pos, end := n.Pos(), s.lineEnd(n.End())
	if spec.Doc != nil {
		pos = spec.Doc.Pos()
	}
	lead := string(in.src[:in.token.Offset(pos)])
	line := strings.TrimRight(lead, " \t")
	if strings.HasSuffix(line, "\n") && strings.HasPrefix(string(in.src[in.token.Offset(end):]), "\n") {
		pos -= token.Pos(len(lead) - len(line))
		end++
	}
	s.edits = append(s.edits, &edit{pos: pos, end: end, owner: f})
}

// addImports adds the needed imports behind the last one of their kind: of the standard library,
// whose paths have no dot, or of a module.
func (s *source) addImports(f *finding, in *file) {
	var std, modules string
	for _, n := range in.needs {
		text := "\n" + strconv.Quote(n.path)
		if n.name != n.path[strings.LastIndex(n.path, "/")+1:] {
			text = "\n" + n.name + " " + strconv.Quote(n.path)
		}
		if isModule(n.path) {
			modules += text
		} else {
			std += text
		}
	}
	list := in.syntax.Imports
	if len(list) == 0 {
		s.insert(f, s.lineEnd(in.syntax.Name.End()), after, "\n\nimport ("+std+"\n"+modules+"\n)")
		return
	}
	var lastStd, lastModule *ast.ImportSpec // in a declaration with parentheses
	var block *ast.GenDecl
	for _, spec := range list {
		if decl := s.parents[spec].(*ast.GenDecl); decl.Lparen.IsValid() {
			block = decl
			if isModule(importPath(spec)) {
				lastModule = spec
			} else {
				lastStd = spec
			}
		}
	}
	if block == nil {
		// The first declaration gets parentheses.
		spec, end := list[0], s.lineEnd(list[0].End())
		if isModule(importPath(spec)) {
			s.insert(f, spec.Pos(), opening, "("+std+"\n\n")
			s.insert(f, end, after, modules+"\n)")
		} else {
			s.insert(f, spec.Pos(), opening, "(\n")
			s.insert(f, end, after, std+"\n"+modules+"\n)")
		}
		return
	}
	if std != "" {
		if lastStd != nil {
			s.insert(f, s.lineEnd(lastStd.End()), after, std)
		} else {
			s.insert(f, block.Lparen+1, after, std+"\n")
		}
	}
	if modules != "" {
		if lastModule != nil {
			s.insert(f, s.lineEnd(lastModule.End()), after, modules)
		} else {
			s.insert(f, s.lineEnd(lastStd.End()), after, "\n"+modules)
		}
	}
}

func isModule(path string) bool { return strings.Contains(path, ".") }
