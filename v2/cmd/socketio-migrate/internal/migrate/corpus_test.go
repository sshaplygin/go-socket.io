package migrate

import (
	"bufio"
	"bytes"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// A project is a program that uses v1, with what its rewritten files have to contain.
type project struct {
	name string
	copy func(t *testing.T, dir string)
	want map[string][]string
}

const (
	labModule = "github.com/sshaplygin/socketio-live-lab"
	labGo     = "1.25.0"
	corpusDir = "testdata/corpus"
)

func gin() string { return filepath.Join(repository, "_examples", "gin-gonic") }

var projects = []project{
	{"gin-gonic", copyGin, map[string][]string{
		"chat.go": {
			"\tnsp, err := server.Namespace(context.Background(), \"/\")\n\tif err != nil {\n\t\tpanic(err)\n\t}\n",
			"numUsers, _ := nsp.RoomLen(ctx, chatUsersRoom)",
			`_, _ = socketio.NewEvent[countPayload]("user joined").EmitTo(ctx, s.To(chatRoom), `,
			"\t}); err != nil {\n\t\tpanic(err)\n\t}\n",
		},
		"lifecycle.go": {
			"serveErr := func() error { <-ctx.Done(); return nil }()",
			"return sockets.Shutdown(ctx)",
		},
	}},
	{"socketio-live-lab", copyLab, map[string][]string{
		"internal/lab/server.go": {
			"\ts.IO, err = socketio.NewServer(socketio.Options{OutboundQueueGroups: c.QueueSize, ",
			"\tif err != nil {\n\t\tpanic(err)\n\t}\n\tnsp, err := s.IO.Namespace(context.Background(), Namespace)\n\tif err != nil {\n\t\tpanic(err)\n\t}\n",
			"s.Hub.Connect(socketioMigrateWireAdapter{socket: conn, namespace: nsp})",
			"\ntype socketioMigrateWireAdapter struct {\n",
		},
		"cmd/bot/main.go": {
			`if err := socketio.NewEvent[lab.Echo]("lab:bot:request").PlainAck().HandleClient(cl, `,
			`if err := socketio.NewEvent[lab.Event]("lab:event").PlainAck().HandleClient(cl, `,
			"\t\t}); err != nil {\n\t\t\tpanic(err)\n\t\t}\n",
			`socketio.NewAckEvent[lab.Request, lab.Ack]("lab:bot:chat").PlainAck().EmitWithAck(ctx, c, value)`,
			`socketio.NewAckEvent[lab.Request, lab.Ack]("lab:bot:ready").PlainAck().EmitWithAck(ctx, c, lab.Request{})`,
			"cl.Connect(context.Background())",
		},
	}},
}

// TestCorpus runs the tool on two programs, compares the diagnostics and the rewritten files with
// golden files, builds the result with the v2 module of the checkout and runs it.
func TestCorpus(t *testing.T) {
	requireGo(t, goVersion(t, filepath.Join(repository, "v2", "go.mod")), goVersion(t, filepath.Join(gin(), "go.mod")), labGo)
	tool := filepath.Join(t.TempDir(), "socketio-migrate.exe")
	command(t, "../..", 0, "go", "build", "-o", tool, ".")
	for _, p := range projects {
		t.Run(p.name, func(t *testing.T) {
			dir := t.TempDir()
			p.copy(t, dir)
			command(t, dir, 0, "go", "vet", "-mod=mod", "./...")
			checkDiagnostics(t, p, dir, command(t, dir, 3, tool, "-fix", "./..."))
			checkFiles(t, p, dir)

			command(t, dir, 0, "go", "mod", "edit", "-droprequire="+v1Module, "-dropreplace="+v1Module,
				"-require="+v2Module+"@v2.0.0", "-replace="+v2Module+"="+absolute(t, filepath.Join(repository, "v2")))
			sums := read(t, filepath.Join(dir, "go.sum"))
			write(t, filepath.Join(dir, "go.sum"), append(sums, read(t, filepath.Join(repository, "v2", "go.sum"))...))
			command(t, dir, 0, "go", "vet", "-mod=mod", "./...")
			if p.name == "gin-gonic" {
				runGin(t, dir)
			} else {
				runLab(t, dir)
			}
		})
	}
}

func copyGin(t *testing.T, dir string) {
	copyFiles(t, gin(), dir)
	command(t, dir, 0, "go", "mod", "edit", "-replace="+v1Module+"="+absolute(t, repository))
}

func copyLab(t *testing.T, dir string) {
	copyFiles(t, filepath.Join(corpusDir, "socketio-live-lab"), dir)
	writeModule(t, dir, repository, v1Module)
	command(t, dir, 0, "go", "mod", "edit", "-module="+labModule, "-go="+labGo)
}

// copyFiles copies the Go files of a directory, and its go.mod and go.sum.
func copyFiles(t *testing.T, from, to string) {
	t.Helper()
	for _, name := range goFiles(t, from) {
		write(t, filepath.Join(to, name), read(t, filepath.Join(from, name)))
	}
	for _, name := range []string{"go.mod", "go.sum"} {
		if _, err := os.Stat(filepath.Join(from, name)); err == nil {
			write(t, filepath.Join(to, name), read(t, filepath.Join(from, name)))
		}
	}
}

var diagnosticLine = regexp.MustCompile(`(?m)^.*?((?:[\w-]+/)*[\w-]+\.go:\d+:\d+: .*) \[([ABC]), ` + regexp.QuoteMeta(guide) + `(#[\w-]+)\]$`)

// checkDiagnostics compares the diagnostics with the golden file. The two notices are the only ones
// of category C, that of the JavaScript clients once for each package.
func checkDiagnostics(t *testing.T, p project, dir, out string) {
	t.Helper()
	var lines []string
	javascript := map[string]bool{}
	out = strings.ReplaceAll(filepath.ToSlash(out), filepath.ToSlash(must(filepath.EvalSymlinks(dir)))+"/", "")
	out = strings.ReplaceAll(out, filepath.ToSlash(dir)+"/", "")
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		m := diagnosticLine.FindStringSubmatch(line)
		if m == nil {
			t.Errorf("not a diagnostic: %s", line)
			continue
		}
		file, _, _ := strings.Cut(m[1], ":")
		switch pkg := filepath.Dir(file); {
		case m[2] != unsupported:
		case m[3] == "#"+connectAnchor && !javascript[pkg]:
			javascript[pkg] = true
		case m[3] != "#"+wireAnchor:
			t.Errorf("category C: %s", line)
		}
		lines = append(lines, m[1]+" ["+m[2]+", "+m[3]+"]\n")
	}
	slices.Sort(lines)
	golden(t, filepath.Join(corpusDir, p.name, "diagnostics.golden"), []byte(strings.Join(lines, "")))
}

func checkFiles(t *testing.T, p project, dir string) {
	t.Helper()
	source := filepath.Join(corpusDir, p.name)
	if p.name == "gin-gonic" {
		source = gin()
	}
	for _, name := range goFiles(t, dir) {
		got := read(t, filepath.Join(dir, name))
		if bytes.Contains(got, []byte(todo)) {
			t.Errorf("%s has a mark %s", name, todo)
		}
		if !bytes.Equal(got, read(t, filepath.Join(source, name))) {
			golden(t, filepath.Join(corpusDir, p.name, name+".golden"), got)
		}
		for _, want := range p.want[filepath.ToSlash(name)] {
			if !bytes.Contains(got, []byte(want)) {
				t.Errorf("%s does not contain %q", name, want)
			}
		}
	}
}

// golden compares data with a golden file or, with -update, writes it.
func golden(t *testing.T, name string, data []byte) {
	t.Helper()
	if *update {
		write(t, name, data)
	}
	if want := read(t, name); !bytes.Equal(bytes.ReplaceAll(want, []byte("\r\n"), []byte("\n")), data) {
		t.Errorf("not as in %s, which go test -run TestCorpus -update writes:\n%s", name, data)
	}
}

// runGin checks that the server is up one second after its start, which needs a Serve that waits,
// answers a client and ends without an error.
func runGin(t *testing.T, dir string) {
	server := start(t, dir, ".", nil, "-addr", "127.0.0.1:0")
	address, ok := "", false
	for !ok { // gin prints its routes first
		_, address, ok = strings.Cut(server.line(), "Listening on ")
	}
	time.Sleep(time.Second)
	p := open(t, address+"/socket.io/?EIO=4&transport=polling")
	p.send("40")
	p.pings = 0
	for !slices.ContainsFunc(p.packets, func(s string) bool { return strings.HasPrefix(s, `40{"sid":`) }) {
		if p.pings > 1 {
			t.Fatalf("no answer to CONNECT; other packets: %q", p.packets)
		}
		p.poll()
	}
	server.stop()
}

// labServer is a program for the rewritten server of the lab.
const labServer = `package main

import (
	"fmt"
	"net"
	"net/http"

	"` + labModule + `/internal/lab"
)

func main() {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	config := lab.DefaultConfig()
	config.BotToken = "a token of the test"
	server := lab.NewServer(config, nil, []string{listener.Addr().String()}, "")
	fmt.Printf("http://%s\n", listener.Addr())
	panic(http.Serve(listener, server))
}
`

// runLab runs the rewritten client against the rewritten server. The server knows the client by its
// header and the client becomes ready by an emit with an acknowledgement in OnConnect.
func runLab(t *testing.T, dir string) {
	write(t, filepath.Join(dir, "cmd", "testserver", "main.go"), []byte(labServer))
	address := start(t, dir, "./cmd/testserver", nil).line()
	bot := start(t, dir, "./cmd/bot", []string{"LAB_BOT_TOKEN=a token of the test", "LAB_SERVER_URL=" + address})
	if line := bot.line(); !strings.Contains(line, "Go echo client ready") {
		t.Fatalf("the client prints %q", line)
	}
	response, err := pollClient.Get(address + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	status, err := io.ReadAll(response.Body)
	_ = response.Body.Close() // the body was read
	if err != nil || response.StatusCode != http.StatusOK || !bytes.Contains(status, []byte(`"botReady":true`)) || !bytes.Contains(status, []byte(`"developers":1`)) {
		t.Errorf("the status of the server is %s %s, %v", response.Status, status, err)
	}
	bot.stop()
}

// A running is a program that the test has started.
type running struct {
	t       *testing.T
	cmd     *exec.Cmd
	out     *bufio.Reader
	done    chan error // gets the result of the program
	stopped bool       // which stop has taken
}

// start builds and starts a program of a project. The end of the test ends it.
func start(t *testing.T, dir, pkg string, env []string, args ...string) *running {
	t.Helper()
	name := filepath.Join(t.TempDir(), "program.exe")
	command(t, dir, 0, "go", "build", "-mod=mod", "-o", name, pkg)
	r := &running{t: t, cmd: exec.Command(name, args...), done: make(chan error, 1)}
	r.cmd.Env = append(os.Environ(), env...)
	r.cmd.Stderr = os.Stderr
	// A pipe of os, not StdoutPipe, whose reads must not run at the same time as Wait.
	in, out, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	r.cmd.Stdout, r.out = out, bufio.NewReader(in)
	err = r.cmd.Start()
	_ = out.Close() // the program has its own copy
	if err != nil {
		t.Fatal(err)
	}
	go func() { r.done <- r.cmd.Wait() }()
	t.Cleanup(func() {
		if !r.stopped {
			_ = r.cmd.Process.Kill()
			t.Log("killed:", <-r.done)
		}
		_ = in.Close()
	})
	return r
}

// line returns the next line that the program prints.
func (r *running) line() string {
	r.t.Helper()
	line, err := r.out.ReadString('\n')
	if err != nil {
		r.t.Fatalf("the program ended after %q", line)
	}
	return strings.TrimSpace(line)
}

// stop interrupts the program, which has to be running and to end with status 0.
func (r *running) stop() {
	r.t.Helper()
	if runtime.GOOS == "windows" {
		return // a process cannot send an interrupt there
	}
	r.stopped = true
	select {
	case err := <-r.done:
		r.t.Fatalf("the program has ended: %v", err)
	default:
	}
	if err := r.cmd.Process.Signal(os.Interrupt); err != nil {
		r.t.Fatal(err)
	}
	select {
	case err := <-r.done:
		if err != nil {
			r.t.Fatalf("the program ends with %v", err)
		}
	case <-time.After(15 * time.Second):
		_ = r.cmd.Process.Kill()
		r.t.Fatal("the program runs 15 seconds after the interrupt; killed: ", <-r.done)
	}
}

func absolute(t *testing.T, path string) string {
	t.Helper()
	abs, err := filepath.Abs(path)
	if err != nil {
		t.Fatal(err)
	}
	return abs
}

func read(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
