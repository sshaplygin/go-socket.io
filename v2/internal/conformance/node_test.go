//go:build conformance

package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

const (
	nodeDir = "testdata/socket.io"

	// caseLimit bounds a case that waits for an event which never comes. A case that passes
	// does not depend on it: it takes well under a second on an idle machine.
	caseLimit = 20 * time.Second

	// maxEvents ends a case whose client reconnects without end.
	maxEvents = 200
)

var (
	errLimit  = fmt.Errorf("stopped after %v; the events below show what was missing", caseLimit)
	errEvents = fmt.Errorf("stopped after %d events", maxEvents)
)

// transports are the transports of the client by the name of the subtest.
var transports = []struct{ name, list string }{
	{"polling", "polling"},
	{"websocket", "websocket"},
	{"upgrade", "polling,websocket"},
}

// nodeCase is one client of socket.io-client and its server.
//
// The expected events of the client and of the server are regular expressions by the name of
// the namespace, for the events of its sockets joined with "; ". Sockets of different
// namespaces have no common order. A namespace that is not listed has no events. LOST is the
// reason of a client that lost its transport: over polling it depends on whether a poll was
// waiting (docs/V2_PROTOCOL.md).
type nodeCase struct {
	name    string
	options socketio.Options
	setup   func(s *goServer)
	script  string // testdata/socket.io/client.mjs
	client  map[string]string
	server  map[string]string

	// reference is the same server for testdata/socket.io/server.mjs. The case then runs
	// against Node too, with the same expected events. It is empty where Node differs.
	reference string
}

// runNodeCases runs every case on every transport and then checks that no goroutine of the
// library or of a process is left.
func runNodeCases(t *testing.T, cases []nodeCase) {
	t.Helper()
	checkModules(t)
	t.Run("cases", func(t *testing.T) {
		for _, c := range cases {
			for _, tr := range transports {
				t.Run(c.name+"/"+tr.name+"/go", func(t *testing.T) {
					t.Parallel()
					c.run(t, tr.name, tr.list, startGo(t, c))
				})
				if c.reference != "" {
					t.Run(c.name+"/"+tr.name+"/node", func(t *testing.T) {
						t.Parallel()
						c.run(t, tr.name, tr.list, startReference(t, c))
					})
				}
			}
		}
	})
	var left []string
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if left = goroutinesLeft(); len(left) == 0 {
			return
		}
	}
	t.Errorf("goroutines remain after the cases:\n%s", strings.Join(left, "\n\n"))
}

// goroutinesLeft returns the stacks of the goroutines that the library, a case or os/exec
// started.
func goroutinesLeft() []string {
	buf := make([]byte, 1<<20)
	stacks := strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n")
	return slices.DeleteFunc(stacks[1:], func(stack string) bool { // the first one is this goroutine
		return !strings.Contains(stack, "go-socket.io/v2") && !strings.Contains(stack, "os/exec.")
	})
}

// checkModules fails unless the modules that package.json names are installed in its versions.
func checkModules(t *testing.T) {
	t.Helper()
	var want struct{ DevDependencies map[string]string }
	if err := readJSON("package.json", &want); err != nil {
		t.Fatal(err)
	}
	for name, version := range want.DevDependencies {
		var got struct{ Version string }
		if err := readJSON("node_modules/"+name+"/package.json", &got); err != nil || got.Version != version {
			t.Fatalf("%s: installed is %q (%v), package.json has %q: run make conformance-deps", name, got.Version, err, version)
		}
	}
}

func readJSON(name string, v any) error {
	data, err := os.ReadFile(filepath.Join(nodeDir, name))
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

// server is the server of a case: the Go server, or the one of Node as a reference.
type server struct {
	url    string
	events *journal
	steps  map[string]func(context.Context) error
	end    func() error // returns when the callbacks of the sockets have returned
}

func (c nodeCase) run(t *testing.T, transport, list string, srv *server) {
	lost := "transport close"
	if transport == "polling" {
		lost = "transport (close|error)"
	}
	ctx, stop := context.WithTimeoutCause(context.Background(), caseLimit, errLimit)
	defer stop()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	client := newJournal(func() { cancel(errEvents) })
	err := runClient(ctx, client, srv.steps, srv.url, list, c.script)
	if err != nil {
		t.Errorf("client: %v", err)
	} else if err = srv.events.wait(ctx, c.server, lost); err != nil {
		t.Errorf("server: %v", err)
	}
	if err := srv.end(); err != nil {
		t.Errorf("server: %v", err)
	}
	for _, side := range []struct {
		name string
		got  *journal
		want map[string]string
	}{{"client", client, c.client}, {"server", srv.events, c.server}} {
		if diff := side.got.diff(side.want, lost); diff != "" {
			t.Errorf("events of the %s:\n%s", side.name, diff)
		}
	}
}

// message is one line of client.mjs or server.mjs.
type message struct {
	NSP, Event, Call string
	Port             int
}

// runClient runs client.mjs until it ends by itself or ctx ends.
func runClient(ctx context.Context, events *journal, steps map[string]func(context.Context) error, args ...string) error {
	p, err := startNode(ctx, append([]string{"client.mjs"}, args...)...)
	if err != nil {
		return err
	}
	err = p.serve(ctx, events, steps)
	if err != nil {
		p.kill()
	}
	return p.wait(ctx, err)
}

// process is a Node process. It ends with its stdin, so it does not outlive the test binary.
type process struct {
	cmd    *exec.Cmd
	in     io.WriteCloser
	out    *json.Decoder
	stderr bytes.Buffer
	kill   context.CancelFunc
}

func startNode(ctx context.Context, args ...string) (*process, error) {
	p := &process{}
	ctx, p.kill = context.WithCancel(ctx)
	p.cmd = exec.CommandContext(ctx, "node", args...)
	p.cmd.Dir = nodeDir
	p.cmd.Stderr = &p.stderr
	in, errIn := p.cmd.StdinPipe()
	out, errOut := p.cmd.StdoutPipe()
	if err := errors.Join(errIn, errOut, p.cmd.Start()); err != nil {
		p.kill()
		return nil, fmt.Errorf("start node: %w", err)
	}
	p.in, p.out = in, json.NewDecoder(out)
	return p, nil
}

// serve records the events that the process prints and runs the steps that it calls, until
// the process closes its output.
func (p *process) serve(ctx context.Context, events *journal, steps map[string]func(context.Context) error) error {
	for {
		var m message
		if err := p.out.Decode(&m); err == io.EOF {
			return nil
		} else if err != nil {
			return fmt.Errorf("output: %w", err)
		}
		if m.Call == "" {
			events.add(m.NSP, m.Event)
			continue
		}
		step, ok := steps[m.Call]
		if !ok {
			return fmt.Errorf("the server has no step %q", m.Call)
		}
		if err := step(ctx); err != nil {
			return fmt.Errorf("step %q: %w", m.Call, err)
		}
		if _, err := io.WriteString(p.in, "\n"); err != nil {
			return fmt.Errorf("answer to step %q: %w", m.Call, err)
		}
	}
}

// wait returns when the process has ended. Its output has been read, or err is why not. The
// error is the first cause: the end of ctx, err, or the exit status with what the process
// wrote to stderr.
func (p *process) wait(ctx context.Context, err error) error {
	exit := p.cmd.Wait()
	p.kill()
	switch {
	case ctx.Err() != nil:
		return context.Cause(ctx)
	case err != nil:
		return err
	case exit == nil:
		return nil
	}
	return fmt.Errorf("%s: %w\n%s", p.cmd.Args[1], exit, p.stderr.String())
}

// startReference starts server.mjs, which has no steps.
func startReference(t *testing.T, c nodeCase) *server {
	t.Helper()
	// Every start is followed by end, whose wait ends with this context at the latest.
	ctx, stop := context.WithTimeoutCause(context.Background(), 2*caseLimit, errors.New("the reference server did not end"))
	t.Cleanup(stop)
	p, err := startNode(ctx, "server.mjs", c.reference)
	if err != nil {
		t.Fatal(err)
	}
	var m message
	if err := p.out.Decode(&m); err != nil {
		_ = p.in.Close()
		t.Fatalf("server.mjs printed no port (%v): %v", err, p.wait(ctx, nil))
	}
	events := newJournal(func() {})
	served := make(chan error, 1)
	go func() { served <- p.serve(ctx, events, nil) }()
	return &server{url: fmt.Sprintf("http://127.0.0.1:%d", m.Port), events: events, end: func() error {
		_ = p.in.Close()
		return p.wait(ctx, <-served)
	}}
}

// goServer is the Go server of a case. Its methods register callbacks that record what
// happens.
type goServer struct {
	*socketio.Server
	*journal
	t *testing.T
	// steps are what the script of the client can call. A step gets a context that ends with
	// the case, and its error fails the case.
	steps map[string]func(context.Context) error
	// running gets a token from untilReplaced. The step "pending" waits for it.
	running chan struct{}
}

func startGo(t *testing.T, c nodeCase) *server {
	t.Helper()
	srv, err := socketio.NewServer(c.options)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		_ = srv.Close()
		ts.Close()
	})
	s := &goServer{Server: srv, journal: newJournal(func() {}), t: t, running: make(chan struct{}, 1)}
	s.steps = map[string]func(context.Context) error{"pending": func(ctx context.Context) error {
		select {
		case <-s.running:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	c.setup(s)
	return &server{url: ts.URL, events: s.journal, steps: s.steps, end: func() error {
		ctx, cancel := context.WithTimeout(context.Background(), caseLimit)
		defer cancel()
		return srv.Shutdown(ctx)
	}}
}

// namespace creates a namespace that records the end of its sockets. A CONNECT to it is
// answered before the server reads the next packet, because no callback runs.
func (s *goServer) namespace(name string) *socketio.Namespace {
	s.t.Helper()
	n, err := s.Namespace(context.Background(), name)
	if err == nil {
		err = n.OnDisconnect(func(_ context.Context, _ *socketio.Socket, reason string) {
			s.add(name, "disconnect "+reason)
		})
	}
	if err != nil {
		s.t.Fatal(err)
	}
	return n
}

// onConnect creates a namespace that records the start and the end of its sockets. f, if not
// nil, runs in OnConnect.
func (s *goServer) onConnect(name string, f func(context.Context, *socketio.Socket) error) *socketio.Namespace {
	s.t.Helper()
	n := s.namespace(name)
	if err := n.OnConnect(func(ctx context.Context, socket *socketio.Socket) error {
		s.add(name, "connect")
		if f == nil {
			return nil
		}
		return f(ctx, socket)
	}); err != nil {
		s.t.Fatal(err)
	}
	return n
}

// use adds a middleware to n that records the credentials and runs f.
func (s *goServer) use(n *socketio.Namespace, f socketio.Middleware) {
	s.t.Helper()
	if err := n.Use(func(ctx context.Context, socket *socketio.Socket, auth json.RawMessage) error {
		s.add(n.Name(), strings.TrimSpace("middleware "+string(auth)))
		return f(ctx, socket, auth)
	}); err != nil {
		s.t.Fatal(err)
	}
}

// untilReplaced is the body of a callback that ends when a later CONNECT of its client
// replaces it. The step "pending" returns once it runs.
func (s *goServer) untilReplaced(ctx context.Context) error {
	s.running <- struct{}{}
	<-ctx.Done()
	return ctx.Err()
}

// journal is the events of one side by namespace.
type journal struct {
	overflow func() // called once more than maxEvents arrive

	mu      sync.Mutex
	events  map[string][]string
	count   int
	changed chan struct{} // closed and replaced by the next event
}

func newJournal(overflow func()) *journal {
	return &journal{overflow: overflow, events: map[string][]string{}, changed: make(chan struct{})}
}

func (j *journal) add(nsp, event string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.events[nsp] = append(j.events[nsp], event)
	close(j.changed)
	j.changed = make(chan struct{})
	if j.count++; j.count > maxEvents {
		j.overflow()
	}
}

// diff returns a line for each namespace whose events are not the expected ones.
func (j *journal) diff(want map[string]string, lost string) string {
	j.mu.Lock()
	defer j.mu.Unlock()
	names := maps.Clone(want)
	for nsp := range j.events {
		names[nsp] = want[nsp]
	}
	var lines strings.Builder
	for _, nsp := range slices.Sorted(maps.Keys(names)) {
		got, want := strings.Join(j.events[nsp], "; "), strings.ReplaceAll(names[nsp], "LOST", lost)
		if !regexp.MustCompile("^(" + want + ")$").MatchString(got) {
			fmt.Fprintf(&lines, "  %s\n    got  %s\n    want %s\n", nsp, got, want)
		}
	}
	return lines.String()
}

// wait waits until the events are the expected ones: the server learns of the end of a
// client after the client.
func (j *journal) wait(ctx context.Context, want map[string]string, lost string) error {
	for {
		j.mu.Lock()
		changed := j.changed
		j.mu.Unlock()
		if j.diff(want, lost) == "" {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}
