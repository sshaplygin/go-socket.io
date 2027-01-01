package main

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"io"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// The two modules: v1 at the repository root, v2 in v2/.
const (
	v1 = "v1"
	v2 = "v2"
)

// gateInputs are documentation files read by executable gates, those of a module or make migrate.
// Their changes run those gates on pull requests as well as after merge.
var gateInputs = map[string]string{
	"docs/ARCHITECTURE.md":  v1,
	"docs/API.md":           v2,
	"docs/MIGRATION.md":     migrateDir,
	"docs/OBSERVABILITY.md": v2,
	"README.md":             v1,
}

// copies are example files that make examples compares byte for byte with one master copy,
// so a comment in them matters.
var copies = map[string]bool{"chat.go": true, "lifecycle.go": true}

// sources are non-Go files the go command compiles into a package.
var sources = map[string]bool{
	".s": true, ".S": true, ".c": true, ".h": true, ".cc": true, ".cpp": true, ".cxx": true,
	".m": true, ".mm": true, ".f": true, ".F": true, ".for": true, ".f90": true,
	".syso": true, ".swig": true, ".swigcxx": true,
}

// change is a Go or native source change that still has to be attributed to a package.
type change struct {
	dir, name     string
	test          bool
	before, after []byte // nil when the file does not exist on that side
}

// impact is what one module has to run.
type impact struct {
	full                                      bool // every CI job of the module, `go test ./...`
	benchFull                                 bool // every benchmark of the module
	lint                                      bool // the lint job of the module, without packages to test
	contrib                                   bool // the contrib modules of v2
	admin                                     bool // the browser tests of contrib/admin
	migrate                                   bool // the module v2/cmd/socketio-migrate
	examples, experiments, gates, conformance bool
	changes                                   []change
	graph                                     *graph
}

// frozenSource is the v2 test file whose function frozenGoFiles lists the files that
// TestFrozenContract (make freeze, make g2) reads, comments included.
const frozenSource = "v2/frozen_test.go"

// frozenPatterns returns the string literals ending in .go and not starting with an
// underscore inside frozenGoFiles of src:
// path.Match patterns relative to v2/ (the root glob "*.go" and the named files). It
// returns nil when src does not parse or has no such function.
func frozenPatterns(src []byte) []string {
	file, err := parser.ParseFile(token.NewFileSet(), frozenSource, src, parser.SkipObjectResolution)
	if err != nil {
		return nil
	}
	var list []string
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || fn.Name.Name != "frozenGoFiles" || fn.Body == nil {
			continue
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			lit, ok := n.(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return true
			}
			// "_test.go" is the suffix the function filters on, not a file.
			if value, err := strconv.Unquote(lit.Value); err == nil && strings.HasSuffix(value, ".go") && !strings.HasPrefix(value, "_") {
				list = append(list, value)
			}
			return true
		})
	}
	return list
}

// decision is the result of the classifier for one diff.
type decision struct {
	mods    map[string]*impact
	sync    bool
	reasons []string
	// frozen are the patterns of frozenGoFiles at base and head; when there are none, every
	// non-test v2 Go file counts as frozen.
	frozen []string
}

// frozenFile reports whether TestFrozenContract reads the comments of the v2 file rel.
func (d *decision) frozenFile(rel string) bool {
	if strings.HasSuffix(rel, "_test.go") {
		return false
	}
	if len(d.frozen) == 0 {
		return true
	}
	for _, p := range d.frozen {
		if ok, err := path.Match(p, rel); ok || err != nil {
			return true
		}
	}
	return false
}

func newDecision() *decision {
	return &decision{mods: map[string]*impact{v1: {}, v2: {}}}
}

func (d *decision) note(format string, args ...any) {
	d.reasons = append(d.reasons, fmt.Sprintf(format, args...))
}

// lint runs the lint job of mod without selecting a package to test.
func (d *decision) lint(mod, why string) {
	d.mods[mod].lint = true
	d.note("%s: lint (%s)", mod, why)
}

// migrateDir is the directory of the migration tool in v2/, a module of its own.
const migrateDir = "cmd/socketio-migrate/"

// migrateExample is the v1 example that the corpus test of the tool rewrites and runs.
const migrateExample = "_examples/gin-gonic/"

// vulnInput reports whether rel is the go.mod or go.sum of a standalone module directly
// under _examples/, _experiments/ or contrib/ or of the migration tool, which make vuln of the
// lint job scans.
func vulnInput(rel string) bool {
	parts := strings.Split(rel, "/")
	return len(parts) == 3 && (parts[0] == "_examples" || parts[0] == "_experiments" || parts[0] == "contrib" || strings.HasPrefix(rel, migrateDir)) &&
		(parts[2] == "go.mod" || parts[2] == "go.sum")
}

func (d *decision) fullRun(mod string, bench bool, why string) {
	d.mods[mod].full = true
	d.mods[mod].benchFull = d.mods[mod].benchFull || bench
	d.note("%s: full run (%s)", mod, why)
}

func git(dir string, args ...string) ([]byte, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git %v: %w: %s", args, err, stderr.String())
	}
	return out, nil
}

// manifest returns the paths named by .github/sync-manifest at rev (none if it is absent).
func manifest(dir, rev string) map[string]bool {
	result := map[string]bool{}
	data, err := git(dir, "show", rev+":.github/sync-manifest")
	if err != nil {
		return result
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		for _, f := range fields {
			result[f] = true
		}
	}
	return result
}

// classify reads the diff between base and head in the repository dir. The package graph
// is listed from the working tree of dir, which must contain head: the head revision
// (benchmarks.yml) or the merge of head into the base branch that a pull_request checkout
// gives (ci.yaml), where the test jobs run too.
func classify(dir, base, head string) (*decision, error) {
	diff, err := git(dir, "diff", "--name-status", "--no-renames", "-z", base, head, "--")
	if err != nil {
		return nil, err
	}
	d := newDecision()
	shared := manifest(dir, base)
	for name := range manifest(dir, head) {
		shared[name] = true
	}
	for _, rev := range []string{base, head} {
		if src, err := git(dir, "show", rev+":"+frozenSource); err == nil {
			d.frozen = append(d.frozen, frozenPatterns(src)...)
		}
	}
	if len(d.frozen) == 0 {
		d.note("v2: no frozenGoFiles in %s, every non-test v2 Go comment runs the gates", frozenSource)
	}
	fields := strings.Split(strings.TrimSuffix(string(diff), "\x00"), "\x00")
	for i := 0; i+1 < len(fields); i += 2 {
		status, name := fields[i], fields[i+1]
		if shared[name] {
			d.sync = true
			d.note("sync-check: %s is in .github/sync-manifest", name)
		}
		show := func(rev string) ([]byte, error) {
			out, err := git(dir, "show", rev+":"+name)
			if err != nil {
				return nil, err
			}
			if out == nil {
				out = []byte{}
			}
			return out, nil
		}
		var before, after []byte
		if status != "A" {
			if before, err = show(base); err != nil {
				return nil, err
			}
		}
		if status != "D" {
			if after, err = show(head); err != nil {
				return nil, err
			}
		}
		d.path(status, name, before, after)
	}
	for _, mod := range []string{v1, v2} {
		root := dir
		if mod == v2 {
			root = filepath.Join(dir, "v2")
		}
		if err := d.attribute(mod, root); err != nil {
			return nil, err
		}
	}
	return d, nil
}

// path classifies one changed path. before and after are nil on the side where the path
// does not exist.
func (d *decision) path(status, name string, before, after []byte) {
	if strings.HasSuffix(name, ".md") {
		if mod, ok := gateInputs[name]; ok && mod == migrateDir {
			d.mods[v2].migrate = true
			d.note("%s: migrate reads %s", v2, name)
		} else if ok {
			d.mods[mod].gates = true
			d.note("%s: gates read %s", mod, name)
		}
		return
	}
	switch {
	case name == ".github/workflows/ci.yaml":
		d.fullRun(v1, false, name)
		d.fullRun(v2, false, name)
		d.sync = true
		return
	case name == ".github/workflows/benchmarks.yml" || strings.HasPrefix(name, ".github/benchmarks/"):
		d.mods[v1].benchFull = true
		d.mods[v2].benchFull = true
		d.note("benchmarks: every package (%s)", name)
		return
	case strings.HasPrefix(name, ".github/architecture/") || strings.HasPrefix(name, ".github/coverage/"):
		d.fullRun(v1, false, name)
		return
	case name == ".github/sync-manifest":
		d.sync = true
		d.note("sync-check: %s", name)
		return
	case name == ".github/dependabot.yml":
		d.note("no job reads %s", name)
		return
	case name == ".github/workflows/stress.yml":
		d.note("no CI job reads %s", name)
		return
	case strings.HasPrefix(name, ".github/stress/"):
		// The Stress workflow is not a required check; lint-v1 vets and lints its tool.
		d.lint(v1, name)
		return
	case strings.HasPrefix(name, ".github/"):
		// The classifier itself and anything else under .github.
		d.fullRun(v1, true, name)
		d.fullRun(v2, true, name)
		d.sync = true
		return
	}
	mod, rel := v1, name
	if r, ok := strings.CutPrefix(name, "v2/"); ok {
		mod, rel = v2, r
	}
	m := d.mods[mod]
	dir := path.Dir(rel)
	parts := strings.Split(dir, "/")
	isGo := path.Ext(rel) == ".go"
	test := strings.HasSuffix(rel, "_test.go")
	switch {
	case slices.Contains(parts, "_examples"):
		same := isGo && sameTokens(before, after, test)
		if mod == v1 && strings.HasPrefix(rel, migrateExample) {
			d.mods[v2].migrate = true // the golden files have its comments too
			d.note("%s: migrate (%s)", v2, name)
		}
		// lint-v1 vets every v1 example (make vet: a comment that go vet rejects, such as a
		// malformed +build line, must fail there and not only in the skipped example build)
		// and scans every _examples/*/ module with govulncheck (make vuln, whose result
		// depends on the code that reaches a vulnerable symbol, not only on the module files).
		// make vuln of lint-v2 scans the v2 examples that build; what they reach depends on the code.
		if mod == v1 && isGo || mod == v2 && isGo && !same || vulnInput(rel) {
			d.lint(mod, name)
		}
		// make examples of v2 is the only target that lints its examples, comments included.
		if mod == v1 && same && !copies[path.Base(rel)] {
			return
		}
		m.examples = true
		if mod == v1 && strings.HasPrefix(rel, "_examples/") {
			m.conformance = true
		}
		// internal/parity scans every non-test Go file of the v1 tree, examples included.
		if mod == v1 && isGo && !test && !same {
			m.gates = true
		}
		d.note("%s: examples (%s)", mod, name)
		return
	case slices.Contains(parts, "_experiments"):
		// Every change, comments and formatting included: make experiments is the only
		// golangci-lint run of these standalone modules.
		if mod != v2 {
			d.fullRun(mod, true, "unexpected experiment path "+name)
			return
		}
		m.experiments = true
		// make vuln of lint-v2 runs govulncheck in every _experiments/*/ module; its result
		// depends on the code that reaches a vulnerable symbol as well as on the module
		// files. Comments and formatting are checked by make experiments alone.
		if vulnInput(rel) || (isGo && !sameTokens(before, after, test)) {
			d.lint(mod, name)
		}
		d.note("%s: experiments (%s)", mod, name)
		return
	case mod == v2 && parts[0] == "contrib":
		// Comments and formatting included: make contrib is the only target that lints and
		// tests these standalone modules, and no v2 package depends on them. make vuln of
		// lint-v2 scans them too, as it does the experiments. An example of v2 builds against
		// them through a replace directive.
		m.contrib, m.examples = true, true
		m.admin = m.admin || strings.HasPrefix(rel, "contrib/admin/")
		if vulnInput(rel) || (isGo && !sameTokens(before, after, test)) {
			d.lint(mod, name)
		}
		d.note("%s: contrib (%s)", mod, name)
		return
	case mod == v2 && strings.HasPrefix(rel, migrateDir):
		// As for contrib, comments and testdata included: only make migrate lints and tests
		// this module, and make vuln of lint-v2 scans it.
		m.migrate = true
		if vulnInput(rel) || (isGo && !slices.Contains(parts, "testdata") && !sameTokens(before, after, test)) {
			d.lint(mod, name)
		}
		d.note("%s: migrate (%s)", mod, name)
		return
	case slices.Contains(parts, "testdata"):
		d.fullRun(mod, true, "test fixture "+name)
		return
	}
	for _, part := range parts {
		if part != "." && (strings.HasPrefix(part, "_") || strings.HasPrefix(part, ".")) {
			d.fullRun(mod, true, "unclassified directory of "+name)
			return
		}
	}
	switch base := path.Base(rel); {
	case base == "go.mod" || base == "go.sum" || base == "go.work" || base == "go.work.sum":
		d.fullRun(mod, true, "module file "+name)
		return
	case dir == "." && (base == "Makefile" || base == ".golangci.yml"):
		d.fullRun(mod, false, name)
		if mod == v1 && base == "Makefile" {
			d.sync = true
		}
		return
	case isGo:
		d.goFile(mod, status, name, rel, before, after)
		return
	case sources[path.Ext(rel)]:
		m.changes = append(m.changes, change{dir: dir, name: name, before: before, after: after})
		m.gates = true
		return
	}
	d.fullRun(mod, true, "unclassified file "+name)
}

// sameTokens reports whether two versions of a Go file have the same token stream. A file
// that is added, deleted or does not parse is never the same.
func sameTokens(before, after []byte, test bool) bool {
	if before == nil || after == nil {
		return false
	}
	a, errA := tokens(before, test)
	b, errB := tokens(after, test)
	return errA == nil && errB == nil && slices.Equal(a, b)
}

func (d *decision) goFile(mod, status, name, rel string, before, after []byte) {
	m := d.mods[mod]
	dir := path.Dir(rel)
	test := strings.HasSuffix(rel, "_test.go")
	if before != nil && after != nil && !slices.Equal(constraints(before), constraints(after)) {
		d.fullRun(mod, true, "build constraint of "+name)
		return
	}
	if sameTokens(before, after, test) {
		// Comments and formatting: golangci-lint and gofmt read every comment, so the lint
		// job runs and no package is tested.
		d.lint(mod, "comments or formatting of "+name)
		// The v2 frozen contract includes documentation comments.
		if mod == v2 && d.frozenFile(rel) {
			m.gates = true
			d.note("%s: gates (comment of the frozen file %s)", mod, name)
		}
		return
	}
	m.gates = true
	m.changes = append(m.changes, change{dir: dir, name: name, test: test, before: before, after: after})
}

// attribute maps the source changes of a module to packages of its graph.
func (d *decision) attribute(mod, root string) error {
	m := d.mods[mod]
	if len(m.changes) == 0 || (m.full && m.benchFull) {
		return nil
	}
	g, err := loadGraph(root)
	if err != nil {
		return err
	}
	m.graph = g
	for _, c := range m.changes {
		if g.byDir[c.dir] == nil {
			d.fullRun(mod, true, "cannot attribute "+c.name+" to a package")
			return nil
		}
	}
	return nil
}

// result is the job input of one module.
type result struct {
	run, examples, experiments, contrib, gates, conformance, browser bool
	examplesV2, migrate                                              bool // jobs that read both modules
	packages, bench                                                  []string
}

// jsOnly reports whether the GOOS=js GOARCH=wasm build compiles the Go file of c and the
// native builds of CI (linux, darwin, windows) do not, by file name or build constraint.
func jsOnly(c change) bool {
	src := c.after
	if src == nil {
		src = c.before
	}
	match := func(goos, goarch string) bool {
		ctxt := build.Default
		ctxt.GOOS, ctxt.GOARCH = goos, goarch
		ctxt.OpenFile = func(string) (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(src)), nil }
		ok, err := ctxt.MatchFile(".", path.Base(c.name))
		return err == nil && ok
	}
	return strings.HasSuffix(c.name, ".go") && match("js", "wasm") &&
		!match("linux", "amd64") && !match("darwin", "arm64") && !match("windows", "amd64")
}

// browserPackages are the v1 packages whose tests the browser job runs, with the fixture
// server they run against. A change reaches them through their dependencies too: the
// client and, through the fixture server, the root package and engineio.
var browserPackages = []string{"internal/browsertest", "internal/browsertest/server", "engineio/transport/browser"}

func patterns(set map[string]*pkg) []string {
	var list []string
	for _, p := range set {
		if p.dir == "." {
			list = append(list, ".")
		} else {
			list = append(list, "./"+p.dir)
		}
	}
	sort.Strings(list)
	return list
}

func (d *decision) result(mod, root string) (result, error) {
	m := d.mods[mod]
	r := result{
		run:         m.full || m.lint,
		examples:    m.full || m.examples,
		experiments: m.full || m.experiments,
		contrib:     m.contrib || (m.full && mod == v2),
		examplesV2:  m.full || (m.examples && mod == v2),
		migrate:     m.full || m.migrate,
		gates:       m.full || m.gates,
		conformance: m.full || m.conformance,
		browser:     m.full || m.admin,
	}
	if m.full {
		r.packages = []string{"./..."}
	}
	if m.benchFull {
		r.bench = []string{"./..."}
	}
	g := m.graph
	if g == nil || (m.full && m.benchFull) {
		return r, nil
	}
	code := map[string]bool{}
	tested := map[string]*pkg{}
	var testChanges []change
	for _, c := range m.changes {
		p := g.byDir[c.dir]
		if c.test {
			tested[p.path] = p
			testChanges = append(testChanges, c)
		} else {
			code[p.path] = true
		}
	}
	impacted := g.dependents(code)
	for path, p := range impacted {
		tested[path] = p
	}
	// The examples and the Node runs of the v1 conformance job build against the module through
	// a replace directive. _examples/gradual-migration of v2 requires both modules.
	if len(code) > 0 {
		r.examples, r.examplesV2 = true, true
	}
	// The goldens of the migration tool are type-checked with v1 before the edits and with v2
	// after them, and its tables name the declarations of both modules.
	if len(code) > 0 {
		r.migrate = true
	}
	if len(code) > 0 && mod == v1 {
		r.conformance = true
	}
	// The contrib modules and the browser tests of contrib/admin build against v2 through a
	// replace directive.
	if len(code) > 0 && mod == v2 {
		r.contrib, r.browser = true, true
	}
	if mod == v1 {
		for _, dir := range browserPackages {
			r.browser = r.browser || tested[g.module+"/"+dir] != nil
		}
		// Only the browser job runs the code of a file that js/wasm alone compiles.
		for _, c := range m.changes {
			r.browser = r.browser || jsOnly(c)
		}
	}
	run := map[string]*pkg{}
	for path, p := range tested {
		if p.listed {
			run[path] = p
		} else if p.tags["conformance"] {
			r.conformance = true
		}
	}
	if !m.full && len(run) > 0 {
		r.run = true
		r.packages = patterns(run)
	}
	// The gate job runs only when no test job runs the gate tests. v1: make cover-check of
	// lint-v1 tests every package of the module, internal/parity included, whenever a
	// package is selected. v2: the gates are tests of the root package, which test-v2 and
	// min-go-v2 run when it is selected. A full run starts every job.
	if !m.full && m.gates {
		switch mod {
		case v1:
			r.gates = len(run) == 0
		case v2:
			r.gates = run[g.module] == nil
		}
	}
	if m.benchFull {
		return r, nil
	}
	bench := map[string]*pkg{}
	type benchInfo struct {
		has   bool
		reach map[string]bool // nil: every declaration counts as reached
	}
	infos := map[string]benchInfo{}
	has := func(p *pkg) (bool, map[string]bool, error) {
		if info, ok := infos[p.path]; ok {
			return info.has, info.reach, nil
		}
		ok, reach, err := benchReach(filepath.Join(root, filepath.FromSlash(p.dir)))
		if err != nil {
			return false, nil, err
		}
		infos[p.path] = benchInfo{ok, reach}
		return ok, reach, nil
	}
	for _, p := range impacted {
		ok, _, err := has(p)
		if err != nil {
			return r, err
		}
		if ok && p.listed {
			bench[p.path] = p
		}
	}
	for _, c := range testChanges {
		p := g.byDir[c.dir]
		ok, reach, err := has(p)
		if err != nil {
			return r, err
		}
		before, beforeErr := parseTestDecls(c.before)
		hadBenchmark := c.before != nil && (beforeErr != nil || before.bench)
		if p.listed && (hadBenchmark || ok && (touchesBench(c.before, reach) || touchesBench(c.after, reach))) {
			bench[p.path] = p
		}
	}
	r.bench = patterns(bench)
	return r, nil
}
