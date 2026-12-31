//go:build conformance

package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

const (
	nodeDir = "testdata/socket.io"

	// caseLimit bounds a case that waits for an event which never comes. A case that passes
	// does not depend on it: it takes well under a second on an idle machine.
	caseLimit = 20 * time.Second

	// outputLimit bounds what a process prints, so that one that floods events cannot fill the
	// memory before the limit of the case. stderrKept is the end of its stderr that is kept.
	outputLimit = 1 << 20
	stderrKept  = 8 << 10

	// settled is the step that client.mjs calls after its script.
	settled = "wait for the expected events of the server"
)

var errLimit = fmt.Errorf("stopped after %v", caseLimit)

// transports are the transports of the client by the name of the subtest.
var transports = []struct{ name, list string }{
	{"polling", "polling"},
	{"websocket", "websocket"},
	{"upgrade", "polling,websocket"},
}

// nodeCase is one client of socket.io-client and its server.
//
// The expected events are those of each socket, joined with "; ", by the name of its namespace.
// A namespace that is not listed has no events. The client has one socket for a namespace, and
// its events are a regular expression, in which LOST is the reason of a client that lost its
// transport: over polling it depends on whether a poll was waiting (docs/V2_PROTOCOL.md). The
// server has a socket for each CONNECT. Their events are in the order of each socket. The order
// of the list has no meaning: the callbacks of two sockets are ordered only by what replaced is
// about and by the slots of MaxConcurrentConnects, which no case asserts.
type nodeCase struct {
	name    string
	options socketio.Options
	setup   func(s *goServer)
	script  string // testdata/socket.io/client.mjs
	client  map[string]string
	server  map[string][]string

	// replaced is a case in which a CONNECT replaces a pending one. It waits for the callbacks
	// of the pending one (docs/ROADMAP.md, "Packets by state"): the events of the two sockets
	// must not mix.
	replaced bool

	// restart is a case with a second Go server of the same setup for the same address. With the
	// step "restart" it takes over the address, and then Shutdown ends the first one. With "stop"
	// Shutdown ends the first one, which refuses clients until "start" brings the second one.
	// Every other step is that of the server at the address.
	restart bool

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
						c.run(t, tr.name, tr.list, startReference(t, c.reference, newJournal()))
					})
				}
			}
		}
	})
	noneLeft(t)
}

// noneLeft requires that every goroutine of goroutinesLeft ends.
func noneLeft(t *testing.T) {
	t.Helper()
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

// step is what the script of a client can call. Its context ends with the case, and its error
// fails the case.
type step = func(context.Context) error

// server is the server of a case: the Go server, or the one of Node as a reference.
type server struct {
	url    string
	events *journal
	steps  map[string]step
	end    func() error // returns when the callbacks of the sockets have returned
}

func (c nodeCase) run(t *testing.T, transport, list string, srv *server) {
	ctx, stop := context.WithTimeoutCause(context.Background(), caseLimit, errLimit)
	defer stop()
	client := newJournal()
	// freeze keeps the events of the end that a failure causes out of the message.
	freeze := func() { client.freeze(); srv.events.freeze() }
	steps := map[string]step{settled: func(ctx context.Context) error {
		return srv.events.wait(ctx, func(got map[string][]string) bool { return diff(got, c.server, sameOpenSockets) == "" })
	}}
	maps.Copy(steps, srv.steps)
	err := runClient(ctx, client, freeze, steps, srv.url, list, c.script)
	if err != nil {
		t.Errorf("client: %v", err)
	} else if err = srv.events.wait(ctx, func(got map[string][]string) bool { return diff(got, c.server, sameSockets) == "" }); err != nil {
		freeze()
		t.Errorf("server: %v", err)
	}
	if err := srv.end(); err != nil {
		t.Errorf("server: %v", err)
	}
	if d := diff(client.sockets(), c.client, sameClient(transport)); d != "" {
		t.Errorf("events of the client:\n%s", d)
	}
	if d := diff(srv.events.sockets(), c.server, sameSockets); d != "" {
		t.Errorf("events of the server:\n%s", d)
	}
}

// sameClient compares the events of the socket of a client with their regular expression.
func sameClient(transport string) func(got []string, want string) bool {
	lost := "transport close"
	if transport == "polling" {
		lost = "transport (close|error)"
	}
	return func(got []string, want string) bool {
		return regexp.MustCompile("^(" + strings.ReplaceAll(want, "LOST", lost) + ")$").MatchString(strings.Join(got, "; "))
	}
}

// diff returns the events of each namespace for which same is false.
func diff[W any](got map[string][]string, want map[string]W, same func(got []string, want W) bool) string {
	names := map[string]bool{}
	for nsp := range got {
		names[nsp] = true
	}
	for nsp := range want {
		names[nsp] = true
	}
	var lines strings.Builder
	for _, nsp := range slices.Sorted(maps.Keys(names)) {
		if !same(got[nsp], want[nsp]) {
			fmt.Fprintf(&lines, "  %s\n    got  %q\n    want %q\n", nsp, got[nsp], any(want[nsp]))
		}
	}
	return lines.String()
}

// sameSockets compares the sockets of a namespace in any order.
func sameSockets(got, want []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(want)))
}

// sameOpenSockets is sameSockets for a client that has not left yet: a socket that ends with
// "transport close" may still be open.
func sameOpenSockets(got, want []string) bool {
	open := func(sockets []string) (events []string) {
		for _, s := range sockets {
			if s = strings.TrimSuffix(strings.TrimSuffix(s, "disconnect transport close"), "; "); s != "" {
				events = append(events, s)
			}
		}
		return events
	}
	return sameSockets(open(got), open(want))
}

// message is one line of client.mjs or server.mjs: an event, a call of a step or a port.
type message struct {
	NSP, Socket, Event string
	Call               string
	ID, Port           int
}

// runClient runs client.mjs until it ends by itself. When ctx ends or a step fails, it calls
// freeze and then stops the process.
func runClient(ctx context.Context, events *journal, freeze func(), steps map[string]step, args ...string) error {
	p, err := startNode(append([]string{"client.mjs"}, args...)...)
	if err != nil {
		return err
	}
	ctx, fail := context.WithCancelCause(ctx)
	defer fail(nil)
	stopped := make(chan struct{})
	undo := context.AfterFunc(ctx, func() { defer close(stopped); freeze(); p.kill() })

	var mu sync.Mutex
	running := map[int]string{} // the steps that have not returned nil
	call := func(m message) {
		f, ok := steps[m.Call]
		if !ok {
			fail(fmt.Errorf("the server has no step %q", m.Call))
			return
		}
		mu.Lock()
		running[m.ID] = m.Call
		mu.Unlock()
		go func() {
			if err := f(ctx); err != nil {
				fail(fmt.Errorf("step %q: %w", m.Call, err))
				return
			}
			mu.Lock()
			delete(running, m.ID)
			mu.Unlock()
			_, _ = fmt.Fprintln(p.in, m.ID) // the exit status tells why a client is gone
		}()
	}
	if err := p.read(events, call); err != nil {
		fail(err)
	}
	exit := p.cmd.Wait()
	if undo() {
		return p.explain(exit)
	}
	<-stopped
	err = context.Cause(ctx)
	mu.Lock()
	defer mu.Unlock()
	if errors.Is(err, errLimit) && len(running) > 0 {
		err = fmt.Errorf("%w in the steps %q", err, slices.Sorted(maps.Values(running)))
	}
	return p.explain(err)
}

// process is a Node process. It ends with its stdin, and so with the test binary, unless it
// is in a loop that never returns to its event loop.
type process struct {
	cmd    *exec.Cmd
	in     io.WriteCloser
	out    io.LimitedReader
	lines  *json.Decoder // of out
	stderr tail
	kill   func()
}

func startNode(args ...string) (*process, error) {
	p := &process{}
	ctx, cancel := context.WithCancel(context.Background())
	p.cmd = exec.CommandContext(ctx, "node", args...)
	p.cmd.Dir = nodeDir
	p.cmd.Stderr = &p.stderr
	p.cmd.WaitDelay = 2 * time.Second // for a child of node, which is not killed and has the pipes
	in, errIn := p.cmd.StdinPipe()
	out, errOut := p.cmd.StdoutPipe()
	if err := errors.Join(errIn, errOut, p.cmd.Start()); err != nil {
		cancel()
		return nil, fmt.Errorf("start node: %w", err)
	}
	p.in, p.out = in, io.LimitedReader{R: out, N: outputLimit}
	p.lines = json.NewDecoder(&p.out)
	p.kill = func() { cancel(); _ = in.Close(); _ = out.Close() }
	return p, nil
}

// read records the events that the process prints, and passes its calls to call, until the
// process closes its output.
func (p *process) read(events *journal, call func(message)) error {
	for {
		var m message
		err := p.lines.Decode(&m)
		switch {
		case p.out.N <= 0:
			return fmt.Errorf("more than %d bytes of output", outputLimit)
		case err == io.EOF:
			return nil
		case err != nil:
			return fmt.Errorf("output: %w", err)
		case m.Call != "":
			call(m)
		default:
			events.add(m.NSP, m.Socket, m.Event)
		}
	}
}

// explain adds the name and the stderr of the process, which has ended, to err.
func (p *process) explain(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w\n%s", p.cmd.Args[1], err, p.stderr)
}

// tail keeps the last stderrKept bytes that are written to it.
type tail []byte

func (t *tail) Write(b []byte) (int, error) {
	*t = append(*t, b...)
	*t = slices.Delete(*t, 0, max(0, len(*t)-stderrKept))
	return len(b), nil
}

// startReference starts server.mjs, which has no steps, and records its events in events. The options
// are those of its Server, in JSON.
func startReference(t *testing.T, script string, events *journal, options ...string) *server {
	t.Helper()
	p, err := startNode(append([]string{"server.mjs", script}, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	limit := time.AfterFunc(2*caseLimit, p.kill)
	t.Cleanup(func() { limit.Stop(); p.kill() })
	var m message
	if err := p.lines.Decode(&m); err != nil {
		_ = p.in.Close()
		t.Fatalf("no port (%v): %v", err, p.explain(p.cmd.Wait()))
	}
	read := make(chan error, 1)
	go func() {
		read <- p.read(events, func(message) {})
	}()
	return &server{url: fmt.Sprintf("http://127.0.0.1:%d", m.Port), events: events, end: sync.OnceValue(func() error {
		_ = p.in.Close()
		err := <-read
		if err != nil {
			p.kill()
		}
		return p.explain(errors.Join(err, p.cmd.Wait()))
	})}
}

// goServer is the Go server of a case. Its methods register callbacks that record what
// happens.
type goServer struct {
	*socketio.Server
	*journal
	t     *testing.T
	steps map[string]step
	// running gets a token from untilReplaced. The step "pending" waits for it.
	running chan struct{}
}

func startGo(t *testing.T, c nodeCase) *server {
	t.Helper()
	events := newJournal()
	events.apart = c.replaced
	var current atomic.Pointer[goServer]
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { current.Load().ServeHTTP(w, r) }))
	t.Cleanup(ts.Close) // after the Close of the servers, which ends the open requests
	s := newGoServer(t, c, events)
	current.Store(s)
	steps := s.steps // run copies them before the client starts
	if c.restart {
		next := newGoServer(t, c, events)
		steps = map[string]step{
			"restart": func(ctx context.Context) error {
				current.Store(next) // first, so that a client that comes back finds a server that accepts it
				return s.Shutdown(ctx)
			},
			"stop":  s.Shutdown,
			"start": func(context.Context) error { current.Store(next); return nil },
		}
		for name := range s.steps {
			steps[name] = func(ctx context.Context) error { return current.Load().steps[name](ctx) }
		}
	}
	return &server{url: ts.URL, events: events, steps: steps, end: func() error {
		ctx, cancel := context.WithTimeout(context.Background(), caseLimit)
		defer cancel()
		return current.Load().Shutdown(ctx)
	}}
}

func newGoServer(t *testing.T, c nodeCase, events *journal) *goServer {
	t.Helper()
	srv, err := socketio.NewServer(c.options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	s := &goServer{Server: srv, journal: events, t: t, running: make(chan struct{}, 1)}
	s.steps = map[string]step{"pending": func(ctx context.Context) error {
		select {
		case <-s.running:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	c.setup(s)
	return s
}

// namespace creates a namespace that records the end of its sockets. A CONNECT to it is
// answered before the server reads the next packet, because no callback runs.
func (s *goServer) namespace(name string) *socketio.Namespace {
	s.t.Helper()
	n, err := s.Namespace(context.Background(), name)
	if err == nil {
		err = s.recordEnds(n)
	}
	if err != nil {
		s.t.Fatal(err)
	}
	return n
}

func (s *goServer) recordEnds(n *socketio.Namespace) error {
	return n.OnDisconnect(func(_ context.Context, socket *socketio.Socket, reason string) {
		s.record(n.Name(), socket, "disconnect "+reason)
	})
}

// rule creates the namespaces under prefix when a client asks for them. They record the credentials and
// the start and the end of their sockets.
func (s *goServer) rule(prefix string) {
	s.t.Helper()
	if err := s.NamespaceFunc(socketio.DynamicNamespace{
		Pattern: prefix,
		Match: func(_ context.Context, name string, _ socketio.Handshake) bool {
			return strings.HasPrefix(name, prefix)
		},
		Setup: func(_ context.Context, n *socketio.Namespace) error {
			return errors.Join(s.recordEnds(n), n.Use(func(_ context.Context, socket *socketio.Socket, auth json.RawMessage) error {
				s.record(n.Name(), socket, strings.TrimSpace("middleware "+string(auth)))
				return nil
			}), n.OnConnect(func(_ context.Context, socket *socketio.Socket) error {
				s.record(n.Name(), socket, "connect")
				return nil
			}))
		},
	}); err != nil {
		s.t.Fatal(err)
	}
}

// onConnect creates a namespace that records the start and the end of its sockets. f, if not
// nil, runs in OnConnect.
func (s *goServer) onConnect(name string, f func(context.Context, *socketio.Socket) error) *socketio.Namespace {
	s.t.Helper()
	n := s.namespace(name)
	if err := n.OnConnect(func(ctx context.Context, socket *socketio.Socket) error {
		s.record(name, socket, "connect")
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
		s.record(n.Name(), socket, strings.TrimSpace("middleware "+string(auth)))
		return f(ctx, socket, auth)
	}); err != nil {
		s.t.Fatal(err)
	}
}

// untilReplaced is the body of a callback that ends when a later CONNECT of its client
// replaces it. The step "pending" returns once it runs. It stays for a moment, in which a
// server that does not wait for it calls the callbacks of that CONNECT; the time cannot fail a
// server that waits.
func (s *goServer) untilReplaced(ctx context.Context, nsp string, socket *socketio.Socket) error {
	s.running <- struct{}{}
	<-ctx.Done()
	time.Sleep(50 * time.Millisecond)
	s.record(nsp, socket, "replaced")
	return ctx.Err()
}

func (s *goServer) record(nsp string, socket *socketio.Socket, event string) {
	s.add(nsp, string(socket.ID()), event)
}

// journal is the events of one side.
type journal struct {
	mu      sync.Mutex
	events  map[string][]*socketEvents // by namespace, in the order of the first events
	apart   bool                       // an event after one of another socket starts a new entry
	frozen  bool
	changed chan struct{} // closed and replaced by the next event
}

type socketEvents struct {
	socket string
	events []string
}

func newJournal() *journal {
	return &journal{events: map[string][]*socketEvents{}, changed: make(chan struct{})}
}

func (j *journal) add(nsp, socket, event string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.frozen {
		return
	}
	sockets := j.events[nsp]
	i := slices.IndexFunc(sockets, func(s *socketEvents) bool { return s.socket == socket })
	if i < 0 || j.apart && i != len(sockets)-1 {
		i = len(sockets)
		sockets = append(sockets, &socketEvents{socket: socket})
		j.events[nsp] = sockets
	}
	sockets[i].events = append(sockets[i].events, event)
	close(j.changed)
	j.changed = make(chan struct{})
}

// freeze ends the journal: it ignores the events that follow.
func (j *journal) freeze() {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.frozen = true
}

// sockets returns, by namespace, the events of each socket joined with "; ".
func (j *journal) sockets() map[string][]string {
	j.mu.Lock()
	defer j.mu.Unlock()
	joined := map[string][]string{}
	for nsp, sockets := range j.events {
		for _, s := range sockets {
			joined[nsp] = append(joined[nsp], strings.Join(s.events, "; "))
		}
	}
	return joined
}

// wait waits until done is true for the events.
func (j *journal) wait(ctx context.Context, done func(map[string][]string) bool) error {
	for {
		j.mu.Lock()
		changed := j.changed
		j.mu.Unlock()
		if done(j.sockets()) {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}
