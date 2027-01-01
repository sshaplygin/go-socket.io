// Package smoke has a test that uses the chat examples and the client example as programs.
package smoke

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// bounded returns a context that ends shortly before the time limit of go test, so that a step that
// hangs fails with its cause and the programs of the test are ended. No step has a shorter bound of its
// own, except the 10 s of the Go client for the opening of a session.
func bounded(t *testing.T) context.Context {
	limit, ok := t.Deadline()
	if !ok {
		return t.Context()
	}
	ctx, cancel := context.WithDeadline(t.Context(), limit.Add(-min(30*time.Second, time.Until(limit)/2)))
	t.Cleanup(cancel)
	return ctx
}

// program is a running example. It is the writer of its standard output and standard error.
type program struct {
	t      *testing.T
	ctx    context.Context
	name   string
	cmd    *exec.Cmd
	exited chan struct{} // closed when the program has ended and its output is complete

	mu      sync.Mutex
	output  bytes.Buffer
	written chan struct{} // closed at the next write
}

func (p *program) Write(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	close(p.written)
	p.written = make(chan struct{})
	return p.output.Write(b)
}

// read returns the output so far, and a channel that is closed when there is more.
func (p *program) read() (string, <-chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.output.String(), p.written
}

func (p *program) fatalf(format string, args ...any) {
	p.t.Helper()
	output, _ := p.read()
	p.t.Fatalf(p.name+": "+format+"\noutput of the program:\n%s", append(args, output)...)
}

// start builds the example in ../name with the race detector and starts it in that directory, where it
// finds its page. The program ends with the test at the latest.
func start(ctx context.Context, t *testing.T, name string, args ...string) *program {
	t.Helper()
	binary := filepath.Join(t.TempDir(), name)
	build := exec.CommandContext(ctx, "go", "build", "-race", "-o", binary, ".")
	build.Dir = filepath.Join("..", name)
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("%s: go build: %v\n%s", name, err, output)
	}
	p := &program{t: t, ctx: ctx, name: name, exited: make(chan struct{}), written: make(chan struct{})}
	p.cmd = exec.CommandContext(ctx, binary, args...)
	p.cmd.Dir = build.Dir
	p.cmd.Stdout, p.cmd.Stderr = p, p
	if err := p.cmd.Start(); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	go func() {
		defer close(p.exited)
		_ = p.cmd.Wait() // the status is in ProcessState
	}()
	t.Cleanup(func() {
		_ = p.cmd.Process.Kill() // no effect on a program that has ended
		<-p.exited
	})
	return p
}

// until waits for a line of the output and returns the text of the first group of the pattern.
func (p *program) until(line *regexp.Regexp) string {
	p.t.Helper()
	for {
		output, more := p.read()
		if found := line.FindStringSubmatch(output); found != nil {
			return found[1]
		}
		select {
		case <-more:
		case <-p.exited:
			if output, _ := p.read(); !line.MatchString(output) {
				p.fatalf("ended before the line %q: %v", line, p.cmd.ProcessState)
			}
		case <-p.ctx.Done():
			p.fatalf("no line %q: %v", line, p.ctx.Err())
		}
	}
}

// end sends the signal, on which the program has to end with status 0.
func (p *program) end(signal os.Signal) {
	p.t.Helper()
	if err := p.cmd.Process.Signal(signal); err != nil {
		p.fatalf("%v: %v", signal, err)
	}
	select {
	case <-p.exited:
	case <-p.ctx.Done():
		p.fatalf("runs after %v: %v", signal, p.ctx.Err())
	}
	if state := p.cmd.ProcessState; !state.Success() {
		p.fatalf("%v after %v", state, signal)
	}
}

// listening is the line in which an example prints its address.
var listening = regexp.MustCompile(`(?m)^Listening on (http://\S+)\n`)

func needsSignals(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no signal that asks another process to end")
	}
}

// login is the answer to "add user".
type login struct {
	NumUsers int `json:"numUsers"`
}

var (
	addUser  = socketio.NewEvent[string]("add user")
	loggedIn = socketio.NewEvent[login]("login")
)

// TestFrameworkSmoke logs in to the chat on each HTTP framework with the Go client over websocket. The
// session is open when the program gets SIGTERM, which ends both.
func TestFrameworkSmoke(t *testing.T) {
	needsSignals(t)
	for _, name := range []string{"default-http", "gin-gonic", "go-echo", "iris", "gf"} {
		t.Run(name, func(t *testing.T) {
			ctx := bounded(t)
			p := start(ctx, t, name, "-addr", "127.0.0.1:0")

			// Without polling the session can open on websocket only.
			cl, err := client.New(p.until(listening), client.WithTransports(&websocket.Transport{}),
				client.WithReconnection(false), client.WithTimeout(-1))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cl.Close() })
			users, failed, disconnected := make(chan int, 8), make(chan error, 8), make(chan string, 1)
			err = loggedIn.HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, l login) error {
				users <- l.NumUsers
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			cl.OnError(func(_ context.Context, _ *client.Client, err error) { failed <- err })
			cl.OnDisconnect(func(_ context.Context, _ *client.Client, reason string) { disconnected <- reason })
			if err := cl.Connect(ctx); err != nil {
				p.fatalf("connect: %v", err)
			}
			if err := addUser.Emit(ctx, cl, "gopher"); err != nil {
				p.fatalf("add user: %v", err)
			}
			select {
			case n := <-users:
				if n != 1 {
					p.fatalf("login with %d users, want 1", n)
				}
			case err := <-failed:
				p.fatalf("no login: %v", err)
			case reason := <-disconnected:
				p.fatalf("no login: %s", reason)
			case <-ctx.Done():
				p.fatalf("no login: %v", ctx.Err())
			}

			p.end(syscall.SIGTERM)
			select {
			case <-disconnected:
			case <-ctx.Done():
				p.fatalf("the client is connected after the end: %v", ctx.Err())
			}
		})
	}
}

// TestClientExample ends the client example with each of its signals while it is in the chat.
func TestClientExample(t *testing.T) {
	needsSignals(t)
	ctx := bounded(t)
	server := start(ctx, t, "default-http", "-addr", "127.0.0.1:0")
	addr := server.until(listening)
	for _, signal := range []os.Signal{os.Interrupt, syscall.SIGTERM} {
		cl := start(ctx, t, "client", "-addr", addr, "-message", "hello")
		cl.until(regexp.MustCompile(`(?m)^sent: (hello)\n`))
		cl.end(signal)
	}
	server.end(syscall.SIGTERM)
}
