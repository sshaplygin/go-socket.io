package migrate

import (
	"cmp"
	"go/ast"
	"go/token"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// reportWire reports what the other protocol of v2 needs outside of the Go API. No build fails there.
func reportWire(s *source) {
	files := slices.Clone(s.pass.Files)
	name := func(f *ast.File) string { return s.pass.Fset.File(f.FileStart).Name() }
	// Test files come last, so that a package and its test variant have the same report.
	slices.SortFunc(files, func(a, b *ast.File) int {
		if test := strings.HasSuffix(name(a), "_test.go"); test != strings.HasSuffix(name(b), "_test.go") {
			if test {
				return 1
			}
			return -1
		}
		return cmp.Compare(name(a), name(b))
	})
	for _, f := range files {
		i := slices.IndexFunc(f.Imports, func(spec *ast.ImportSpec) bool {
			_, v1 := v1Package(importPath(spec))
			return v1
		})
		if i >= 0 {
			s.find(unsupported, connectAnchor, f.Imports[i], "v2 speaks Engine.IO 4 and Socket.IO 5: move the JavaScript clients to socket.io-client 4.x")
			break
		}
	}
	s.reportProtocol()
}

// reportProtocol reports the strings with the protocol version of v1, as in the URL of a test or a
// probe. V2 answers such a request with HTTP 400.
func (s *source) reportProtocol() {
	for _, f := range s.pass.Files {
		ast.Inspect(f, func(n ast.Node) bool {
			if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING {
				if text, err := strconv.Unquote(lit.Value); err == nil && hasProtocol3(text) {
					s.find(unsupported, wireAnchor, lit, "v2 answers a request with EIO=3 with HTTP 400: a client of Engine.IO 4 has EIO=4")
				}
			}
			return true
		})
	}
}

func hasProtocol3(text string) bool {
	for {
		_, rest, ok := strings.Cut(text, "EIO=3")
		if !ok {
			return false
		}
		if rest == "" || rest[0] < '0' || '9' < rest[0] {
			return true
		}
		text = rest
	}
}

// protocolOnly returns the findings of a package that does not use v1.
func protocolOnly(pass *analysis.Pass) diagnostics {
	s := &source{pass: pass, rule: wireRule}
	s.reportProtocol()
	return s.diagnostics()
}
