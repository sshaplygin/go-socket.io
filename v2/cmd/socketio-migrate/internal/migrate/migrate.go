// Package migrate holds the analyzers of socketio-migrate. They match the declarations of v1 by
// their import path in the type information of a project and import neither v1 nor v2.
//
// The rules run once for each package, in the order of the list rules, and add findings to a
// source. The planner then merges the edits of all of them, and each analyzer reports the
// findings of its rule. To rewrite more of v1, add a rule before unsupported, which reports
// every use of v1 that no earlier rule has claimed with source.claim.
package migrate

import (
	"go/types"
	"reflect"
	"slices"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// A rule rewrites one part of the v1 API. Its name is that of its analyzer.
type rule struct {
	name, doc string
	run       func(*source)
}

const wireRule = "socketiowire"

var rules = []rule{
	{"socketioconn", "rewrite the type Conn of v1 to *Socket", rewriteConn},
	{"socketioclient", "rewrite the Go client", rewriteClient},
	{"socketiorooms", "rewrite the socket IDs, Join, Leave, Disconnect, To and Except", rewriteRooms},
	{"socketiooptions", "rewrite the options of NewServer to an Options literal", rewriteOptions},
	{"socketiohandlers", "rewrite OnConnect, OnDisconnect, OnError, OnEvent and Use", rewriteHandlers},
	{"socketioemits", "rewrite the emits to descriptors", rewriteEmits},
	{"socketioaccessors", "rewrite the emitters, the data and the rooms of a socket and RoomLen", rewriteAccessors},
	{"socketioserve", "remove Serve and rewrite Close to Shutdown", rewriteServe},
	{"socketionamespaces", "rewrite Of to Server.Namespace", rewriteNamespaces},
	{"socketiounsupported", "report the uses of v1 that the tool does not rewrite", reportUnsupported},
	{wireRule, "report the JavaScript clients and the requests with EIO=3, which v2 does not serve", reportWire},
	{"socketioimports", "rewrite the import paths", rewriteImports},
}

// planner computes the findings of all rules, so that edits at one place cannot conflict.
var planner = &analysis.Analyzer{
	Name:       "socketioplan",
	Doc:        "compute the edits of all analyzers of socketio-migrate",
	Run:        plan,
	ResultType: reflect.TypeOf(diagnostics(nil)),
	FactTypes:  []analysis.Fact{new(usesV1)},
}

// usesV1 is the fact of a package that imports v1 or a package with this fact. The others have
// no value of a v1 type and are not searched.
//
// The fact also makes the driver type-check all dependencies from their source. Without a fact
// it reads the export data of the go command, whose format of Go 1.27 the version of x/tools in
// go.mod does not know; later versions need a newer Go than v1 does.
type usesV1 struct{}

func (*usesV1) AFact() {}

func (*usesV1) String() string { return "uses v1" }

// diagnostics are those of a package by the name of the rule.
type diagnostics map[string][]analysis.Diagnostic

// Analyzers returns the analyzers of the tool. Their edits belong together: apply those of all.
func Analyzers() []*analysis.Analyzer {
	list := make([]*analysis.Analyzer, len(rules))
	for i, r := range rules {
		list[i] = &analysis.Analyzer{
			Name:     r.name,
			Doc:      r.doc,
			URL:      guide,
			Requires: []*analysis.Analyzer{planner},
			Run: func(pass *analysis.Pass) (any, error) {
				for _, d := range pass.ResultOf[planner].(diagnostics)[r.name] {
					pass.Report(d)
				}
				return nil, nil
			},
		}
	}
	return list
}

func plan(pass *analysis.Pass) (any, error) {
	if _, ok := v1Package(pass.Pkg.Path()); ok || strings.HasSuffix(pass.Pkg.Path(), ".test") {
		return diagnostics{}, nil // v1 itself, or the main package that go test generates
	}
	if !slices.ContainsFunc(pass.Pkg.Imports(), func(p *types.Package) bool {
		_, v1 := v1Package(p.Path())
		return v1 || isUpstream(p.Path()) || pass.ImportPackageFact(p, new(usesV1))
	}) {
		return protocolOnly(pass), nil
	}
	pass.ExportPackageFact(new(usesV1))
	s := newSource(pass)
	if s.reportUpstream() {
		return s.diagnostics(), nil
	}
	if err := s.read(); err != nil {
		return nil, err
	}
	s.findSockets()
	s.findHandlers()
	for _, r := range rules {
		s.rule = r.name
		r.run(s)
	}
	return s.diagnostics(), s.err
}
