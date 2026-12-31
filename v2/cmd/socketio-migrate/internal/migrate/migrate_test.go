package migrate

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/analysistest"
	"golang.org/x/tools/go/packages"
)

var update = flag.Bool("update", false, "write the golden files of testdata instead of comparing them")

// repository is the root of the checkout, which is the v1 module; v2 is in v2/.
const repository = "../../../../.."

const appModule = "example.com/app"

// suite reports the diagnostics of all analyzers, whose edits belong together. Without wire it leaves
// out the notices of reportWire, one of which every package has.
func suite(wire bool) *analysis.Analyzer {
	return &analysis.Analyzer{
		Name:     "socketiomigrate",
		Doc:      "run all analyzers of socketio-migrate",
		Requires: []*analysis.Analyzer{planner},
		Run: func(pass *analysis.Pass) (any, error) {
			for _, r := range rules {
				if r.name == wireRule && !wire {
					continue
				}
				for _, d := range pass.ResultOf[planner].(diagnostics)[r.name] {
					pass.Report(d)
				}
			}
			return nil, nil
		},
	}
}

func TestAnalyzersAreValid(t *testing.T) {
	if err := analysis.Validate(Analyzers()); err != nil {
		t.Fatal(err)
	}
}

// TestGolden compares the diagnostics of the subjects of testdata with their want comments and
// the rewritten files with the golden files.
func TestGolden(t *testing.T) {
	dir := v1Project(t)
	if *update {
		writeGolden(t, dir)
		dir = v1Project(t)
	}
	entries, err := os.ReadDir("testdata")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if notSubjects[entry.Name()] {
			continue
		}
		t.Run(entry.Name(), func(t *testing.T) {
			analysistest.RunWithSuggestedFixes(t, dir, suite(entry.Name() == "wire"), "./"+entry.Name()+"/...")
		})
	}
}

// TestCommand runs the tool as a user does: -fix -diff changes nothing, and -fix writes the
// golden files, also for a package that the tool sees again with its tests.
func TestCommand(t *testing.T) {
	dir := v1Project(t)
	tool := filepath.Join(t.TempDir(), "socketio-migrate.exe")
	command(t, "../..", 0, "go", "build", "-o", tool, ".")

	if out := command(t, dir, 3, tool, "-fix", "-diff", "./..."); !strings.Contains(out, "+\tsocketio \"github.com/sshaplygin/go-socket.io/v2\"") {
		t.Errorf("no diff in the output:\n%s", out)
	}
	compare(t, dir, "")
	if out := command(t, dir, 3, tool, "-fix", "./..."); strings.Contains(out, "Re-run") {
		t.Errorf("the tool has skipped edits:\n%s", out)
	}
	compare(t, dir, ".golden")
}

// compare compares the files of a project with the ones of testdata that have the suffix.
func compare(t *testing.T, dir, suffix string) {
	t.Helper()
	for _, name := range subjects(t) {
		source, suffix := filepath.Join("testdata", name), suffix
		if _, err := os.Stat(source + suffix); err != nil {
			suffix = "" // no edits
		}
		want, err := os.ReadFile(source + suffix)
		if err != nil {
			t.Fatal(err)
		}
		if want, err = format.Source(want); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s differs from %s%s:\n%s", name, source, suffix, got)
		}
	}
}

// TestGoldenBuildsWithV2 type-checks the rewritten subjects with the v2 module of the checkout.
// Without a mark a package has to build. One with marks fails, and only in lines with a mark: a
// name TODO_socketio_migrate_, the want comment of a category C diagnostic, or the comment
// "follows" on a later use of a value that stays unconverted in such a line.
func TestGoldenBuildsWithV2(t *testing.T) {
	dir := v2Project(t)
	loaded, err := packages.Load(&packages.Config{Dir: dir, Tests: true, Env: append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=readonly"),
		Mode: packages.LoadAllSyntax}, "./...")
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded) == 0 {
		t.Fatal("no packages")
	}
	for _, pkg := range loaded {
		if len(pkg.Syntax) == 0 || strings.HasSuffix(pkg.ID, ".test") {
			continue
		}
		t.Run(pkg.ID, func(t *testing.T) { checkErrors(t, dir, pkg) })
	}
}

var mark = regexp.MustCompile(todo + "|// want .*C, |// follows")

func checkErrors(t *testing.T, dir string, pkg *packages.Package) {
	marks := map[string]bool{}
	for _, f := range pkg.CompiledGoFiles {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(data), "\n") {
			if mark.MatchString(line) {
				marks[position(t, dir, f, i+1)] = true
			}
		}
	}
	if len(marks) > 0 && len(pkg.Errors) == 0 {
		t.Error("the package builds in spite of its marks")
	}
	for _, e := range pkg.Errors {
		parts := strings.Split(e.Pos, ":")
		if len(parts) < 3 {
			t.Errorf("an error without a position: %v", e)
			continue
		}
		line, err := strconv.Atoi(parts[len(parts)-2])
		if err != nil {
			t.Fatal(err)
		}
		if at := position(t, dir, strings.Join(parts[:len(parts)-2], ":"), line); !marks[at] {
			t.Errorf("%s: %s", at, e.Msg)
		}
	}
}

func position(t *testing.T, dir, file string, line int) string {
	t.Helper()
	if !filepath.IsAbs(file) {
		file = filepath.Join(dir, file)
	}
	real, err := filepath.EvalSymlinks(file)
	if err != nil {
		t.Fatal(err)
	}
	root, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	name, err := filepath.Rel(root, real)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%s:%d", filepath.ToSlash(name), line)
}

// TestDeclarations compares the tables of declarations.go with the two modules of the checkout.
func TestDeclarations(t *testing.T) {
	requireV2(t)
	old, listed := declarationsOf(t, repository, v1Module)
	current, _ := declarationsOf(t, filepath.Join(repository, "v2"), v2Module)
	for rel := range v1Packages {
		if !slices.Contains(listed, rel) {
			t.Errorf("v1 has no package %q", rel)
		}
	}
	if len(listed) != len(v1Packages) {
		t.Errorf("v1 has the packages %q", listed)
	}
	// The v2 names of the types that the tool renames.
	counterpart := func(name string) string {
		for from, to := range renamed {
			if rest, ok := strings.CutPrefix(name, from+"."); ok {
				return from[:strings.Index(from, ".")] + "." + to + "." + rest
			}
		}
		return name
	}
	signature := func(text string) string {
		return strings.NewReplacer("socketio.ServerNamespace", "socketio.Namespace", "socketio.Conn", "*socketio.Socket").Replace(text)
	}
	for name, was := range old {
		is, same := current[counterpart(name)]
		switch {
		case isKept(name):
			if signature(was) != is {
				t.Errorf("%s is kept, but v1 has %s and v2 %s", name, was, is)
			}
		case same && !reused[name]:
			t.Errorf("v2 has %s, which is neither kept nor reused", name)
		case !same && reused[name]:
			t.Errorf("v2 has no %s, which is reused", name)
		}
	}
	for name := range reused {
		if _, ok := old[name]; !ok {
			t.Errorf("v1 has no %s", name)
		}
	}
	for name := range kept {
		if _, ok := old[name]; !ok && !strings.HasSuffix(name, ".*") {
			t.Errorf("v1 has no %s", name)
		}
	}
	for name := range options {
		if _, ok := old[name]; !ok {
			t.Errorf("v1 has no %s", name)
		}
	}
	for name, h := range hints {
		if _, ok := old[strings.TrimSuffix(name, ".*")]; !ok {
			t.Errorf("v1 has no %s", name)
		}
		if isKept(name) || h.text == "" {
			t.Errorf("%s has no use for a hint", name)
		}
	}
	for of, names := range alikeClient {
		for name := range names {
			to := counterpart(of + "." + name)
			if old[of+"."+name] == "" || old[of+"."+name] != current[to] {
				t.Errorf("%s of %s differs: %s, %s", name, of, old[of+"."+name], current[to])
			}
		}
	}
	for name := range alike {
		if signature(old["socketio.Conn."+name]) != current["socketio.Socket."+name] {
			t.Errorf("%s differs: %s, %s", name, old["socketio.Conn."+name], current["socketio.Socket."+name])
		}
	}
}

var heading = regexp.MustCompile("(?m)^#+ (.*)$")

// TestAnchors looks up the anchor of every diagnostic, a constant whose name ends with Anchor, in
// the headings of the migration guide.
func TestAnchors(t *testing.T) {
	text, err := os.ReadFile(filepath.Join(repository, "docs", "MIGRATION.md"))
	if err != nil {
		t.Fatal(err)
	}
	headings := map[string]bool{}
	for _, m := range heading.FindAllStringSubmatch(strings.ReplaceAll(string(text), "\r\n", "\n"), -1) {
		slug := regexp.MustCompile(`[^\w -]`).ReplaceAllString(strings.ToLower(m[1]), "")
		headings[strings.ReplaceAll(slug, " ", "-")] = true
	}
	names, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	anchors := map[string]string{}
	for _, name := range names {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.ValueSpec:
				if strings.HasSuffix(n.Names[0].Name, "Anchor") {
					anchors[n.Names[0].Name] = must(strconv.Unquote(n.Values[0].(*ast.BasicLit).Value))
				}
			case *ast.CallExpr:
				if f, ok := n.Fun.(*ast.SelectorExpr); ok && f.Sel.Name == "find" && len(n.Args) > 1 {
					if _, ok := n.Args[1].(*ast.BasicLit); ok {
						t.Errorf("%s: a diagnostic without a constant for its anchor", name)
					}
				}
			}
			return true
		})
	}
	if len(anchors) < 20 {
		t.Errorf("only the anchors %q", anchors)
	}
	for name, anchor := range anchors {
		if !headings[anchor] {
			t.Errorf("docs/MIGRATION.md has no heading for %s, %q", name, anchor)
		}
	}
}

// declarationsOf returns the exported declarations of the packages of a module that the tool
// rewrites, with their types, and the paths of its public packages.
func declarationsOf(t *testing.T, dir, module string) (map[string]string, []string) {
	t.Helper()
	pkgs, err := packages.Load(&packages.Config{Dir: dir, Env: append(os.Environ(), "GOWORK=off"), Mode: packages.LoadAllSyntax}, "./...")
	if err != nil {
		t.Fatal(err)
	}
	result := map[string]string{}
	var paths []string
	for _, pkg := range pkgs {
		rel := strings.TrimPrefix(strings.TrimPrefix(pkg.PkgPath, module), "/")
		if strings.Contains(rel, "internal") || pkg.Name == "main" {
			continue
		}
		paths = append(paths, rel)
		if !v1Packages[rel] {
			continue
		}
		base := "socketio"
		if rel != "" {
			base = qualifier(rel)
		}
		qualifier := func(p *types.Package) string { return p.Name() }
		scope := pkg.Types.Scope()
		for _, name := range scope.Names() {
			obj := scope.Lookup(name)
			if !obj.Exported() {
				continue
			}
			text := fmt.Sprintf("%T %s", obj, types.TypeString(obj.Type(), qualifier))
			if _, ok := obj.(*types.TypeName); ok {
				text = "type"
				members(result, base+"."+name, obj.Type(), qualifier)
			}
			result[base+"."+name] = text
		}
	}
	return result, paths
}

func members(result map[string]string, prefix string, t types.Type, qualifier types.Qualifier) {
	set := types.NewMethodSet(t)
	if !types.IsInterface(t) {
		set = types.NewMethodSet(types.NewPointer(t))
	}
	for i := range set.Len() {
		if m := set.At(i).Obj(); m.Exported() {
			result[prefix+"."+m.Name()] = types.TypeString(m.Type(), qualifier)
		}
	}
	if st, ok := t.Underlying().(*types.Struct); ok {
		for i := range st.NumFields() {
			if f := st.Field(i); f.Exported() {
				result[prefix+"."+f.Name()] = types.TypeString(f.Type(), qualifier)
			}
		}
	}
}

// TestModule checks what a run with go run needs of the go.mod file of the tool.
func TestModule(t *testing.T) {
	data, err := os.ReadFile("../../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(data, []byte("replace")) {
		t.Error("go run with a version refuses a module with a replace directive")
	}
	if v := goVersion(t, "../../go.mod"); olderThan("go1.22.0", v) {
		t.Errorf("the tool needs Go %s, more than the 1.22 of v1", v)
	}
}

func v1Project(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	stub := t.TempDir()
	data, err := os.ReadFile("testdata/upstreammodule/socketio.go")
	if err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(stub, "socketio.go"), data)
	write(t, filepath.Join(stub, "go.mod"), []byte("module "+upstream+"\n\ngo 1.22\n"))
	writeModule(t, dir, repository, v1Module)
	command(t, dir, 0, "go", "mod", "edit", "-require="+upstream+"@v1.7.0", "-replace="+upstream+"="+stub)
	for _, name := range subjects(t) {
		for _, name := range []string{name, name + ".golden"} {
			data, err := os.ReadFile(filepath.Join("testdata", name))
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			write(t, filepath.Join(dir, name), data)
		}
	}
	// The tests of x/tools load the packages without a module proxy: get what is missing first.
	command(t, dir, 0, "go", "list", "-mod=mod", "-deps", "-test", "./...")
	return dir
}

// v2Project returns a module with the rewritten subjects that uses the v2 module of the checkout.
func v2Project(t *testing.T) string {
	t.Helper()
	requireV2(t)
	dir := t.TempDir()
	writeModule(t, dir, filepath.Join(repository, "v2"), v2Module)
	for _, name := range subjects(t) {
		data, err := os.ReadFile(filepath.Join("testdata", name+".golden"))
		if errors.Is(err, fs.ErrNotExist) {
			data, err = os.ReadFile(filepath.Join("testdata", name))
		}
		if err != nil {
			t.Fatal(err)
		}
		write(t, filepath.Join(dir, name), data)
	}
	return dir
}

// requireV2 skips a test whose go command is older than the v2 module.
func requireV2(t *testing.T) {
	t.Helper()
	requireGo(t, goVersion(t, filepath.Join(repository, "v2", "go.mod")))
}

// requireGo skips a test whose go command is older than one of the go directives. CI runs the tests
// with a newer Go too and fails there when one is skipped.
func requireGo(t *testing.T, directives ...string) {
	t.Helper()
	version := strings.TrimSpace(command(t, ".", 0, "go", "env", "GOVERSION"))
	for _, directive := range directives {
		if !olderThan(version, directive) {
			continue
		}
		if os.Getenv("SOCKETIO_MIGRATE_REQUIRE_BUILD") != "" {
			t.Fatalf("%s is older than the Go %s of a module of the test", version, directive)
		}
		t.Skipf("a module of the test needs Go %s", directive)
	}
}

// writeModule writes a go.mod with the requirements of a module of the checkout and the module
// itself, so that an update of these has no second place.
func writeModule(t *testing.T, dir, checkout, module string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(checkout, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	root, err := filepath.Abs(checkout)
	if err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(dir, "go.mod"), regexp.MustCompile(`(?m)^module .*$`).ReplaceAll(data, []byte("module "+appModule)))
	sums, err := os.ReadFile(filepath.Join(checkout, "go.sum"))
	if err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(dir, "go.sum"), sums)
	version := "v1.0.0"
	if module == v2Module {
		version = "v2.0.0"
	}
	command(t, dir, 0, "go", "mod", "edit", "-require="+module+"@"+version, "-replace="+module+"="+root)
}

// notSubjects are the directories of testdata without a subject of TestGolden: the stub of the
// upstream module and the input of TestCorpus.
var notSubjects = map[string]bool{"upstreammodule": true, "corpus": true}

// subjects returns the Go files of testdata.
func subjects(t *testing.T) []string { return goFiles(t, "testdata") }

// goFiles returns the Go files of a directory, without those of notSubjects.
func goFiles(t *testing.T, dir string) []string {
	t.Helper()
	var list []string
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() && notSubjects[d.Name()] {
			return fs.SkipDir
		}
		if err == nil && filepath.Ext(path) == ".go" {
			rel, relErr := filepath.Rel(dir, path)
			list = append(list, rel)
			return relErr
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return list
}

// writeGolden runs the planner on the subjects and writes the golden files.
func writeGolden(t *testing.T, dir string) {
	t.Helper()
	for _, r := range analysistest.Run(quiet{t}, dir, suite(true), "./...") {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
		s := newSource(r.Pass)
		if err := s.read(); err != nil {
			t.Fatal(err)
		}
		for _, d := range r.Diagnostics {
			for _, fix := range d.SuggestedFixes {
				for _, e := range fix.TextEdits {
					s.edits = append(s.edits, &edit{pos: e.Pos, end: e.End, text: string(e.NewText), owner: &finding{}})
				}
			}
		}
		if err := s.resolve(); err != nil {
			t.Fatal(err)
		}
		for _, f := range s.files {
			text, err := format.Source(s.apply(f))
			if err != nil {
				t.Fatalf("%v\n%s", err, s.apply(f))
			}
			name, err := filepath.Rel(dir, f.token.Name())
			if err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(name, "..") {
				if name, err = filepath.Rel(must(filepath.EvalSymlinks(dir)), f.token.Name()); err != nil {
					t.Fatal(err)
				}
			}
			if bytes.Equal(text, f.src) {
				continue
			}
			write(t, filepath.Join("testdata", name+".golden"), text)
		}
	}
}

func must(s string, err error) string {
	if err != nil {
		panic(err)
	}
	return s
}

// quiet drops the reports about the want comments while the golden files are written.
type quiet struct{ *testing.T }

func (q quiet) Errorf(format string, args ...any) {
	if text := fmt.Sprintf(format, args...); strings.HasPrefix(text, "error analyzing") {
		q.Log(text)
	}
}

func write(t *testing.T, name string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// command runs a program and returns its output. It fails the test on another exit status.
func command(t *testing.T, dir string, status int, name string, args ...string) string {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = append(cmd.Environ(), "GOWORK=off")
	out, err := cmd.CombinedOutput()
	if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != status {
		t.Fatalf("%s %v: %v\n%s", name, args, err, out)
	}
	return string(out)
}

// goVersion returns the go directive of a go.mod file.
func goVersion(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^go (\S+)$`).FindSubmatch(data)
	if m == nil {
		t.Fatalf("no go directive in %s", name)
	}
	return string(m[1])
}

// olderThan compares the minor versions of a toolchain, such as go1.22.12, and of a directive.
func olderThan(toolchain, directive string) bool {
	minor := func(v string) int {
		m := regexp.MustCompile(`^(?:go)?1\.(\d+)`).FindStringSubmatch(v)
		if m == nil {
			return 1 << 30 // a development version
		}
		n, _ := strconv.Atoi(m[1])
		return n
	}
	return minor(toolchain) < minor(directive)
}
