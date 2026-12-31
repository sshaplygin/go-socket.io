package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

// The tests run in synctest bubbles, whose clock is exact and which fail when a goroutine
// remains. Their clients poll without a network for that reason.

var bg = context.Background()

const (
	username = "admin"
	password = "changeit"
	login    = `40/admin,{"username":"admin","password":"changeit"}`
	refused  = `44/admin,{"message":"invalid credentials"}`
)

// basic returns the BasicAuth of username and password.
func basic(t *testing.T) AuthFunc {
	t.Helper()
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	f, err := BasicAuth(username, hash)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// never is the AuthFunc of a test that expects no call.
func never(t *testing.T) AuthFunc {
	return func(context.Context, string, string) (bool, error) {
		t.Error("Authenticate was called")
		return false, nil
	}
}

// records is a slog.Handler that keeps the records of the module as text, without the values of
// sid and remote_addr.
type records struct {
	mu    sync.Mutex
	lines []string
	sids  []string
}

func (r *records) Enabled(context.Context, slog.Level) bool { return true }
func (r *records) WithAttrs([]slog.Attr) slog.Handler       { return r }
func (r *records) WithGroup(string) slog.Handler            { return r }

func (r *records) Handle(_ context.Context, rec slog.Record) error {
	if !strings.HasPrefix(rec.Message, "admin: ") {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	line := rec.Level.String() + " " + rec.Message
	rec.Attrs(func(a slog.Attr) bool {
		switch a.Key {
		case "sid":
			r.sids = append(r.sids, a.Value.String())
			line += " sid"
		case "remote_addr":
			line += " remote_addr"
		default:
			line += fmt.Sprintf(" %s=%v", a.Key, a.Value)
		}
		return true
	})
	r.lines = append(r.lines, line)
	return nil
}

// take returns the records since the last call.
func (r *records) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	lines := r.lines
	r.lines = nil
	return lines
}

// defaultServerID makes instrument leave ServerID empty. The test then closes the Admin.
const defaultServerID = "the default"

// instrument returns the options of a server, whose ServerID is not the default unless the test asks
// for it.
func instrument(t *testing.T, opts socketio.Options, cfg Options) (socketio.Options, *Admin) {
	t.Helper()
	switch cfg.ServerID {
	case "":
		cfg.ServerID = "server-1"
	case defaultServerID:
		cfg.ServerID = ""
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	opts, a, err := Instrument(opts, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return opts, a
}

// newServer returns a server that the end of the test closes. The test runs in a bubble.
func newServer(t *testing.T, opts socketio.Options) *socketio.Server {
	t.Helper()
	srv, err := socketio.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return srv
}

// marks returns the number of clients that have passed the check and not ended.
func (a *Admin) marks() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.clients)
}

// start returns a started instrumentation and its server.
func start(t *testing.T, opts socketio.Options, cfg Options) (*socketio.Server, *Admin, *records) {
	t.Helper()
	log := &records{}
	opts.Logger = slog.New(log)
	opts, a := instrument(t, opts, cfg)
	srv := newServer(t, opts)
	if err := a.Start(bg, srv); err != nil {
		t.Fatal(err)
	}
	return srv, a, log
}

// page is a client of the server.
type page struct {
	t    *testing.T
	srv  *socketio.Server
	sid  string
	rest []string // packets that were polled and not taken

	stats []string // the server_stats that settle has left out
}

func open(t *testing.T, srv *socketio.Server) *page {
	t.Helper()
	p := &page{t: t, srv: srv}
	var hello struct{ SID string }
	if err := json.Unmarshal([]byte(p.request(http.MethodGet, "")[1:]), &hello); err != nil {
		t.Fatal(err)
	}
	p.sid = hello.SID
	return p
}

func (p *page) request(method, body string) string {
	p.t.Helper()
	target := "/socket.io/?EIO=4&transport=polling"
	if p.sid != "" {
		target += "&sid=" + p.sid
	}
	rec := httptest.NewRecorder()
	r := httptest.NewRequest(method, target, strings.NewReader(body))
	r.Header.Set("Content-Type", "text/plain;charset=UTF-8")
	p.srv.ServeHTTP(rec, r)
	if rec.Code != http.StatusOK {
		p.t.Errorf("%s %q: %d %s", method, body, rec.Code, rec.Body)
		return "0{}"
	}
	return rec.Body.String()
}

func (p *page) send(packet string) { p.t.Helper(); p.request(http.MethodPost, packet) }

// next returns the next message, or a PING when none comes before it.
func (p *page) next() string {
	p.t.Helper()
	if len(p.rest) == 0 {
		p.rest = strings.Split(p.request(http.MethodGet, ""), "\x1e")
	}
	first := p.rest[0]
	p.rest = p.rest[1:]
	return first
}

// settle returns the messages that come before the next PING, which it answers, without the
// server_stats. Then no work is left that a message has caused.
func (p *page) settle() []string {
	p.t.Helper()
	var got []string
	for {
		switch m := p.next(); {
		case m == "2":
			p.send("3")
			return got
		case p.isStats(m):
			p.stats = append(p.stats, m)
		default:
			got = append(got, m)
		}
	}
}

func (p *page) expect(want string) {
	p.t.Helper()
	if got := p.next(); got != want {
		p.t.Fatalf("got %s, want %s", got, want)
	}
}

func (p *page) isStats(m string) bool { return strings.HasPrefix(m, `42/admin,["server_stats",`) }

const configured = `42/admin,["config",{"supportedFeatures":["AGGREGATED_EVENTS"]}]`

// accepted expects what an admitted client gets, in its order: the CONNECT ack of /admin, with
// session set the ID of a new session, the features and statistics without counts.
func (p *page) accepted(session bool) string {
	p.t.Helper()
	if got := p.next(); !strings.HasPrefix(got, `40/admin,{"sid":`) {
		p.t.Fatalf("got %s, want a CONNECT", got)
	}
	id := ""
	if session {
		got := p.next()
		id = strings.TrimSuffix(strings.TrimPrefix(got, `42/admin,["session","`), `"]`)
		if len(id) != 32 || len(got) != len(id)+len(`42/admin,["session",""]`) {
			p.t.Fatalf("got %s, want a session", got)
		}
	}
	p.expect(configured)
	if got := p.next(); !p.isStats(got) || !strings.HasSuffix(got, `,"aggregatedEvents":[]}]`) {
		p.t.Fatalf("got %s, want server_stats without counts", got)
	}
	return id
}

func equal(t *testing.T, got, want []string) {
	t.Helper()
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// took runs f and compares the time that it took on the clock of the bubble.
func took(t *testing.T, want time.Duration, f func()) {
	t.Helper()
	start := time.Now()
	f()
	if got := time.Since(start); got != want {
		t.Fatalf("took %v, want %v", got, want)
	}
}
