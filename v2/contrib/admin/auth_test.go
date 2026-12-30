package admin

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/crypto/bcrypt"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

func TestLoginDeadline(t *testing.T) {
	waits := func(ctx context.Context, _, _ string) (bool, error) {
		<-ctx.Done()
		return true, nil // too late
	}
	for _, c := range []struct{ timeout, want time.Duration }{
		{0, 9 * time.Second}, // the default is 10 s
		{2 * time.Second, time.Second},
		{time.Second, 500 * time.Millisecond},
	} {
		t.Run(fmt.Sprint("waits for its context/", c.timeout), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv, _, log := start(t, socketio.Options{ConnectTimeout: c.timeout}, Options{Authenticate: waits})
				p := open(t, srv)
				took(t, c.want, func() {
					p.send(login)
					p.expect(refused)
				})
				equal(t, log.take(), []string{"WARN admin: login failed sid remote_addr reason=timeout err=context deadline exceeded"})
			})
		})
	}

	// Such an AuthFunc breaks its contract. It holds the slots of its own session only.
	t.Run("ignores its context", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var calls atomic.Int32
			leave := make(chan struct{})
			srv, _, log := start(t, socketio.Options{ConnectTimeout: 2 * time.Second}, Options{Authenticate: func(_ context.Context, _, password string) (bool, error) {
				if password == "slow" {
					calls.Add(1)
					<-leave
				}
				return true, nil
			}})
			p := open(t, srv)
			for range 4 {
				took(t, 2*time.Second, func() {
					p.send(`40/admin,{"username":"admin","password":"slow"}`)
					p.expect(`44/admin,{"message":"context deadline exceeded"}`)
				})
			}
			p.send(login)
			synctest.Wait()
			if n := calls.Load(); n != 4 || len(log.take()) != 0 {
				t.Fatalf("%d calls, or the fifth CONNECT did not wait", n)
			}
			other := open(t, srv)
			other.send(login)
			other.accepted(true)
			close(leave)
			p.accepted(true)
			synctest.Wait() // for the records of the late results
			failed := "WARN admin: login failed sid remote_addr reason=timeout err=context deadline exceeded"
			in := "INFO admin: login sid remote_addr by=credentials"
			got := log.take()
			slices.Sort(got)
			equal(t, got, []string{in, in, failed, failed, failed, failed})
		})
	})

	t.Run("client left", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, a, log := start(t, socketio.Options{}, Options{Authenticate: waits})
			p := open(t, srv)
			p.send(login)
			synctest.Wait()
			p.send("41/admin,")
			synctest.Wait()
			equal(t, log.take(), []string{"WARN admin: login failed sid remote_addr reason=error err=context canceled"})
			if n := a.marks(); n != 0 {
				t.Errorf("%d marks", n)
			}
		})
	})

	t.Run("incomplete credentials", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, _, log := start(t, socketio.Options{}, Options{Authenticate: never(t)})
			p := open(t, srv)
			for _, c := range []struct{ payload, reason string }{
				{``, "credentials"},
				{`{"username":"admin"}`, "credentials"},
				{`{"username":"admin","password":""}`, "credentials"},
				{`{"username":"","password":"changeit"}`, "credentials"},
				{`{"sessionId":"","password":"changeit"}`, "credentials"},
				{`{"sessionId":"x","password":"changeit"}`, "session"},
				{`{"username":"admin","password":12345}`, "payload"},
				{`{"username":["admin"],"password":"changeit"}`, "payload"},
			} {
				p.send("40/admin," + c.payload)
				p.expect(refused)
				equal(t, log.take(), []string{"WARN admin: login failed sid remote_addr reason=" + c.reason})
			}
		})
	})

	t.Run("error", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, _, log := start(t, socketio.Options{}, Options{Authenticate: func(context.Context, string, string) (bool, error) {
				return true, errors.New("no directory")
			}})
			p := open(t, srv)
			p.send(login)
			p.expect(refused)
			equal(t, log.take(), []string{"WARN admin: login failed sid remote_addr reason=error err=no directory"})
		})
	})

	t.Run("BasicAuth with a short ConnectTimeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, _, _ := start(t, socketio.Options{ConnectTimeout: 2 * time.Second}, Options{Authenticate: basic(t)})
			p := open(t, srv)
			p.send(login)
			p.accepted(true)
		})
	})
}

// TestBasicAuthTurn runs more checks than can run at once, on a bcrypt of a known time.
func TestBasicAuthTurn(t *testing.T) {
	for _, c := range []struct {
		name       string
		has, takes time.Duration
		checks     int
		run        int
		late       error // of the others
	}{
		{"in time", 9 * time.Second, 3 * time.Second, 12, 12, nil},
		{"less than two seconds left", 9 * time.Second, 2500 * time.Millisecond, 16, 12, errLate},
		{"half of a short time left", time.Second, 500 * time.Millisecond, 8, 8, nil},
		{"less than half of a short time left", time.Second, 600 * time.Millisecond, 8, 4, errLate},
		{"never a turn", time.Second, 2 * time.Second, 5, 4, context.DeadlineExceeded},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var run, now, most atomic.Int32
				b := &basicAuth{turns: make(chan struct{}, maxChecks), compare: func([]byte) error {
					run.Add(1)
					if n := now.Add(1); n > most.Load() {
						most.Store(n)
					}
					time.Sleep(c.takes)
					now.Add(-1)
					return bcrypt.ErrMismatchedHashAndPassword
				}}
				ctx, cancel := context.WithTimeout(bg, c.has)
				defer cancel()
				results := make(chan error, c.checks)
				for range c.checks {
					go func() { results <- second(b.check(ctx, "u", "p")) }()
				}
				late := 0
				for range c.checks {
					if err := <-results; err != nil {
						late++
						if !errors.Is(err, c.late) || !errors.Is(err, context.DeadlineExceeded) {
							t.Errorf("error %v, want %v", err, c.late)
						}
					}
				}
				if int(run.Load()) != c.run || late != c.checks-c.run || most.Load() > maxChecks {
					t.Errorf("%d checks ran, %d at once, %d were late", run.Load(), most.Load(), late)
				}
			})
		})
	}
}

func TestBasicAuth(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	for _, prefix := range []string{"$2a$", "$2b$", "$2y$"} {
		h := append([]byte(prefix), hash[4:]...)
		f, err := BasicAuth(username, h)
		if err != nil {
			t.Fatalf("%s: %v", prefix, err)
		}
		clear(h) // the caller keeps it
		for _, c := range []struct {
			username, password string
			want               bool
		}{
			{username, password, true},
			{username, "wrong", false},
			{"root", password, false},
			{"root", "wrong", false},
		} {
			if got, err := f(bg, c.username, c.password); got != c.want || err != nil {
				t.Errorf("%s %s:%s = %v, %v", prefix, c.username, c.password, got, err)
			}
		}
	}

	// bcrypt runs for every username.
	calls := 0
	b := &basicAuth{turns: make(chan struct{}, 1), compare: func([]byte) error { calls++; return nil }}
	if ok, err := b.check(bg, "root", password); ok || err != nil || calls != 1 {
		t.Errorf("unknown username: %v, %v and %d checks of the password", ok, err, calls)
	}

	for name, h := range map[string][]byte{
		"empty":     nil,
		"text":      []byte(password),
		"short":     hash[:59],
		"long":      append(slices.Clone(hash), 'x'),
		"prefix 2x": append([]byte("$2x$"), hash[4:]...),
		"prefix 1a": append([]byte("$1a$"), hash[4:]...),
		"cost":      append([]byte("$2a$99$"), hash[7:]...),
		"alphabet":  bytes.Replace(hash, hash[10:11], []byte("!"), 1),
	} {
		if f, err := BasicAuth(username, h); f != nil || err == nil {
			t.Errorf("%s hash: %v", name, err)
		}
	}
	if _, err := BasicAuth("", hash); err == nil {
		t.Error("empty username")
	}
}

// fakeStore is a SessionStore whose calls the test decides.
type fakeStore struct {
	asked  []string
	saved  []string
	ttl    time.Duration
	exists func(ctx context.Context) (bool, error)
	save   func(ctx context.Context) error
}

func (f *fakeStore) SessionExists(ctx context.Context, id string) (bool, error) {
	f.asked = append(f.asked, id)
	if f.exists != nil {
		return f.exists(ctx)
	}
	return slices.Contains(f.saved, id), nil
}

func (f *fakeStore) SaveSession(ctx context.Context, id string, ttl time.Duration) error {
	f.saved, f.ttl = append(f.saved, id), ttl
	if f.save != nil {
		return f.save(ctx)
	}
	return nil
}

func TestSessions(t *testing.T) {
	bySession := func(id string) string { return `40/admin,{"sessionId":"` + id + `"}` }

	t.Run("login", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := NewMemorySessionStore()
			srv, _, log := start(t, socketio.Options{}, Options{Authenticate: basic(t), Sessions: store})
			p := open(t, srv)
			p.send(login)
			id, at := p.accepted(true), time.Now()
			log.take()

			q := open(t, srv)
			q.send(bySession(id))
			q.accepted(false)
			if got := q.settle(); len(got) != 0 {
				t.Errorf("a login with a session got %v", got)
			}
			equal(t, log.take(), []string{"INFO admin: login sid remote_addr by=session"})

			// The session is known until 24 h after the login, whether it was used or not. An
			// expired one is unknown, and the credentials beside it count.
			time.Sleep(time.Until(at.Add(24*time.Hour - time.Second)))
			r := open(t, srv)
			r.send(bySession(id))
			r.accepted(false)
			time.Sleep(time.Second)
			r = open(t, srv)
			r.send(bySession(id))
			r.expect(refused)
			r.send(`40/admin,{"username":"admin","password":"changeit","sessionId":"` + id + `"}`)
			if other := r.accepted(true); other == id {
				t.Error("the same session again")
			}
			log.take()

			store.Clear()
			s := open(t, srv)
			s.send(bySession(id))
			s.expect(refused)
			equal(t, log.take(), []string{"WARN admin: login failed sid remote_addr reason=session"})
		})
	})

	t.Run("store", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := &fakeStore{}
			srv, _, log := start(t, socketio.Options{}, Options{Authenticate: basic(t), Sessions: store, SessionTTL: time.Hour})
			p := open(t, srv)
			p.send(bySession(strings.Repeat("x", 129)))
			p.expect(refused)
			if len(store.asked) != 0 {
				t.Error("the store was asked for a session ID of 129 bytes")
			}
			p.send(bySession(strings.Repeat("x", 128)))
			p.expect(refused)
			if len(store.asked) != 1 {
				t.Error("the store was not asked for a session ID of 128 bytes")
			}
			log.take()

			// An error of the lookup is an unknown session.
			store.exists = func(context.Context) (bool, error) { return true, errors.New("no store") }
			failed := "WARN admin: session store failed sid err=no store"
			p.send(bySession("x"))
			p.expect(refused)
			equal(t, log.take(), []string{failed, "WARN admin: login failed sid remote_addr reason=session"})
			p.send(`40/admin,{"username":"admin","password":"changeit","sessionId":"x"}`)
			id := p.accepted(true)
			equal(t, log.take(), []string{failed, "INFO admin: login sid remote_addr by=credentials"})
			if !slices.Equal(store.saved, []string{id}) || store.ttl != time.Hour {
				t.Errorf("saved %v for %v, want %s for 1 h", store.saved, store.ttl, id)
			}

			// A session that is found after the end of the check, and one that is not saved in time.
			late := func(ctx context.Context) error { <-ctx.Done(); return nil }
			store.exists = func(ctx context.Context) (bool, error) { return true, late(ctx) }
			q := open(t, srv)
			took(t, 9*time.Second, func() {
				q.send(bySession("x"))
				q.expect(refused)
			})
			equal(t, log.take(), []string{"WARN admin: login failed sid remote_addr reason=timeout err=context deadline exceeded"})
			for _, c := range []struct {
				save func(context.Context) error
				err  string
			}{
				{func(context.Context) error { return errors.New("no store") }, "no store"},
				{late, "context deadline exceeded"},
			} {
				store.save = c.save
				s := open(t, srv)
				s.send(login)
				s.accepted(false)
				if got := s.settle(); len(got) != 0 {
					t.Errorf("without a saved session the client got %v", got)
				}
				equal(t, log.take(), []string{"WARN admin: session store failed sid err=" + c.err, "INFO admin: login sid remote_addr by=credentials"})
			}
		})
	})
}

func TestMemorySessionStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewMemorySessionStore()
		exists := func(id string) bool {
			t.Helper()
			known, err := s.SessionExists(bg, id)
			if err != nil {
				t.Fatal(err)
			}
			return known
		}
		save := func(id string, ttl time.Duration) {
			t.Helper()
			if err := s.SaveSession(bg, id, ttl); err != nil {
				t.Fatal(err)
			}
		}
		save("a", time.Minute)
		time.Sleep(time.Minute - 1)
		if !exists("a") || exists("b") {
			t.Fatal("before the end of the TTL")
		}
		time.Sleep(time.Nanosecond)
		if exists("a") || len(s.expires) != 0 {
			t.Fatal("after the end of the TTL")
		}

		// The full store drops the expired sessions, or else the one that expires first.
		for i := range maxSessions {
			save(fmt.Sprint(i), time.Duration(maxSessions-i)*time.Minute)
		}
		save("0", time.Hour*1000) // known: nothing is dropped
		if n := len(s.expires); n != maxSessions || !exists(fmt.Sprint(maxSessions-1)) {
			t.Fatalf("%d sessions, or the first to expire was dropped for a known one", n)
		}
		save("new", time.Hour*1000)
		if len(s.expires) != maxSessions || exists(fmt.Sprint(maxSessions-1)) || !exists("0") || !exists("new") {
			t.Fatalf("%d sessions, or another one than the first to expire was dropped", len(s.expires))
		}
		time.Sleep(10 * time.Minute) // the TTLs of 2 to 10 minutes are over
		save("next", time.Hour)
		if n := len(s.expires); n != maxSessions-9+1 {
			t.Fatalf("%d sessions, want the 9 expired ones dropped", n)
		}
		s.Clear()
		if exists("next") {
			t.Fatal("after Clear")
		}

		ctx, cancel := context.WithCancel(bg)
		cancel()
		if err := s.SaveSession(ctx, "a", time.Hour); !errors.Is(err, context.Canceled) || exists("a") {
			t.Fatalf("SaveSession with an ended context: %v", err)
		}
		if _, err := s.SessionExists(ctx, "a"); !errors.Is(err, context.Canceled) {
			t.Fatalf("SessionExists with an ended context: %v", err)
		}
	})
}

// buffer collects the text of a slog.Handler, which writes one record at a time.
type buffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *buffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestRemoteAddr has a client that writes the headers of a proxy: the records have the address of its
// connection.
func TestRemoteAddr(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &buffer{}
		opts, a := instrument(t, socketio.Options{Logger: slog.New(slog.NewTextHandler(log, nil))}, Options{Authenticate: basic(t)})
		srv := newServer(t, opts)
		if err := a.Start(bg, srv); err != nil {
			t.Fatal(err)
		}
		c := serve(t, srv).connectWith(t, "", http.Header{"X-Forwarded-For": {"203.0.113.7"}, "Cf-Connecting-Ip": {"203.0.113.7"}})
		c.send("0/admin,")
		c.send(login[1:])
		synctest.Wait()
		for _, message := range []string{"admin: login failed", "admin: login"} {
			if text := log.String(); !strings.Contains(text, fmt.Sprintf("msg=%q sid=%s remote_addr=127.0.0.1:50000 ", message, c.sid)) {
				t.Errorf("no record %s with the address of the connection in\n%s", message, text)
			}
		}
	})
}

// TestNothingLeaks looks for the credentials and the session ID in the records of every layer
// at every level and in what the hooks of the application get, without and with previews of the
// packets. With them, the packets of another namespace of the same session keep theirs.
func TestNothingLeaks(t *testing.T) {
	for name, preview := range map[string]int{"without previews": 0, "with previews": 256} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { nothingLeaks(t, preview) })
		})
	}
}

func nothingLeaks(t *testing.T, preview int) {
	log := &buffer{}
	show := func(direction string) func(context.Context, engineio.SessionInfo, engineio.PacketInfo) {
		return func(_ context.Context, _ engineio.SessionInfo, p engineio.PacketInfo) {
			_, _ = fmt.Fprintf(log, "hook %s %q\n", direction, p.Preview)
		}
	}
	exclude := make([]string, 1, 8)
	exclude[0] = "/private"
	opts, a := instrument(t, socketio.Options{
		Logger: slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: logger.LevelTrace})),
		Engine: engineio.Options{
			PayloadPreviewBytes: preview, Hooks: &engineio.Hooks{PacketRead: show("read"), PacketWrite: show("write")},
		},
		PreviewExclude: exclude,
	}, Options{Authenticate: basic(t), Namespace: "admin"})
	if exclude = exclude[:2]; exclude[1] != "" {
		t.Error("Instrument wrote to the slice of the caller")
	}
	srv := newServer(t, opts)
	if err := a.Start(bg, srv); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"/", "/private"} {
		nsp, err := srv.Namespace(bg, name)
		if err != nil {
			t.Fatal(err)
		}
		err = nsp.OnRaw(func(ctx context.Context, s *socketio.Socket, _ socketio.RawEvent) error {
			return socketio.NewEvent[string]("answer").Emit(ctx, s, "from"+name)
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	p := open(t, srv)
	p.send(`40/admin,{"username":"mallory","password":98765}`)
	p.expect(refused)
	p.send(`40/admin,{"username":"mallory","password":"98765"}`)
	p.expect(refused)
	p.send(login)
	id := p.accepted(true)
	p.send(`42/admin,["command","typed by the admin"]`)
	p.send("451-/admin,[\"command\",{\"_placeholder\":true,\"num\":0}]\x1ebYXR0YWNobWVudA==")
	p.send(`41/admin,`)
	p.send(`40/admin,{"sessionId":"` + id + `"}`)
	p.accepted(false)
	for prefix, text := range map[string]string{"": "typed by a user", "/private,": "kept private"} {
		p.send("40" + prefix)
		p.next()
		p.send("42" + prefix + `["question","` + text + `"]`)
		p.next()
	}
	synctest.Wait()
	text := log.String()
	for _, part := range []string{"admin: login failed", "admin: login\"", "engineio: packet"} {
		if !strings.Contains(text, part) {
			t.Errorf("no record %s", part)
		}
	}
	for _, part := range []string{"typed by a user", "from/"} {
		if n := strings.Count(text, part); (n > 0) != (preview > 0) {
			t.Errorf("%q is %d times in the output", part, n)
		}
	}
	for _, secret := range []string{
		"mallory", "98765", password, id, "typed by the admin", "attachment", "supportedFeatures", "aggregatedEvents", "kept private", "from/private",
	} {
		if strings.Contains(text, secret) {
			t.Errorf("the output contains %q:\n%s", secret, text)
		}
	}
}
