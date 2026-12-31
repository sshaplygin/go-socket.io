package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

func accept(context.Context, string, string) (bool, error) { return true, nil }

func TestRejectedOptions(t *testing.T) {
	const kib, mib = 1 << 10, 1 << 20
	development := func(change func(*Options)) Options {
		o := Options{DisableAuth: true, Mode: ModeDevelopment}
		if change != nil {
			change(&o)
		}
		return o
	}
	const none = "" // Instrument succeeds
	for _, c := range []struct {
		name string
		opts socketio.Options
		cfg  Options
		want string
	}{
		{"no authentication", socketio.Options{}, Options{}, "Authenticate is required"},
		{"both", socketio.Options{}, Options{Authenticate: accept, DisableAuth: true}, "Authenticate and DisableAuth"},
		{"root namespace", socketio.Options{}, Options{DisableAuth: true, Namespace: "/"}, "Namespace"},
		{"impossible namespace", socketio.Options{}, Options{DisableAuth: true, Namespace: "/a,b"}, "admin: Namespace"},
		{"unknown mode", socketio.Options{}, Options{DisableAuth: true, Mode: 2}, "Mode"},
		{"negative mode", socketio.Options{}, Options{DisableAuth: true, Mode: -1}, "Mode"},
		{"development", socketio.Options{}, development(nil), none},
		{"event bytes", socketio.Options{MaxEventBytes: 64*kib - 1}, development(func(o *Options) { o.MaxPayloadBytes = kib }), "MaxEventBytes"},
		{"least event bytes", socketio.Options{MaxEventBytes: 64 * kib}, development(func(o *Options) { o.MaxPayloadBytes = 32 * kib }), none},
		{"outbound bytes", socketio.Options{OutboundQueueBytes: 2*mib - 1}, development(nil), "OutboundQueueBytes"},
		{"least outbound bytes", socketio.Options{OutboundQueueBytes: 2 * mib}, development(nil), none},
		{"outbound bytes of large events", socketio.Options{MaxEventBytes: math.MaxInt}, development(nil), "OutboundQueueBytes"},
		{"outbound groups", socketio.Options{OutboundQueueGroups: 15}, development(nil), "OutboundQueueGroups"},
		{"least outbound groups", socketio.Options{OutboundQueueGroups: 16}, development(nil), none},
		{"payload above half an event", socketio.Options{}, development(func(o *Options) { o.MaxPayloadBytes = 512*kib + 1 }), "MaxPayloadBytes"},
		{"default payload above half an event", socketio.Options{MaxEventBytes: 100 * kib}, development(nil), "MaxPayloadBytes"},
		{"largest payload", socketio.Options{}, development(func(o *Options) { o.MaxPayloadBytes = 512 * kib }), none},
		{"queue", socketio.Options{}, development(func(o *Options) { o.QueueBytes = 128*kib - 1 }), "QueueBytes"},
		{"least queue", socketio.Options{}, development(func(o *Options) { o.QueueBytes = 128 * kib }), none},
		{"engine payload", socketio.Options{Engine: engineio.Options{MaxPayload: 64*kib - 1}}, development(func(o *Options) { o.MaxPayloadBytes = kib }), "Engine.MaxPayload"},
		{"least engine payload", socketio.Options{Engine: engineio.Options{MaxPayload: 64 * kib}}, development(func(o *Options) { o.MaxPayloadBytes = 32 * kib }), none},
		{"payload above half a message", socketio.Options{Engine: engineio.Options{MaxPayload: 100 * kib}}, development(nil), "MaxPayloadBytes"},
		{"payload of the websocket transport", socketio.Options{Engine: engineio.Options{Transports: []transport.Transport{
			&websocket.Transport{MaxPayload: 200 * kib}, &websocket.Transport{MaxPayload: 100 * kib},
		}}}, development(nil), "Engine.MaxPayload"},
		{"session TTL", socketio.Options{}, Options{DisableAuth: true, SessionTTL: -1}, "SessionTTL"},
		{"command timeout", socketio.Options{}, Options{DisableAuth: true, CommandTimeout: -1}, "CommandTimeout"},
		{"clients", socketio.Options{}, Options{DisableAuth: true, MaxDevelopmentClients: -1}, "MaxDevelopmentClients"},
		{"sockets", socketio.Options{}, Options{DisableAuth: true, MaxSockets: -1}, "MaxSockets"},
		{"records", socketio.Options{}, Options{DisableAuth: true, QueueRecords: -1}, "QueueRecords"},
		{"bytes", socketio.Options{}, Options{DisableAuth: true, QueueBytes: -1}, "QueueBytes"},
		{"payload", socketio.Options{}, Options{DisableAuth: true, MaxPayloadBytes: -1}, "MaxPayloadBytes"},
		{"server options", socketio.Options{MaxEventBytes: -1}, Options{DisableAuth: true}, "MaxEventBytes"},
	} {
		t.Run(c.name, func(t *testing.T) {
			// The default server ID: a rejected call does not take it.
			for range 2 {
				_, a, err := Instrument(c.opts, c.cfg)
				if c.want == none {
					if err != nil {
						t.Fatal(err)
					}
					_ = a.Close()
					continue
				}
				if a != nil || err == nil || !strings.Contains(err.Error(), c.want) {
					t.Fatalf("Instrument = %v, %v; want an error with %q", a, err, c.want)
				}
			}
		})
	}
	// Production mode does not need these limits.
	_, a, err := Instrument(socketio.Options{MaxEventBytes: kib, OutboundQueueGroups: 8}, Options{DisableAuth: true})
	if err != nil {
		t.Fatal(err)
	}
	_ = a.Close()
}

// TestDefaultServerID covers the default ID, which one instrumentation of a process can have.
func TestDefaultServerID(t *testing.T) {
	name, err := os.Hostname()
	if err != nil {
		t.Skip(err)
	}
	cfg := Options{DisableAuth: true}
	_, first, err := Instrument(socketio.Options{}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if first.cfg.ServerID != name {
		t.Errorf("ServerID %q, want the host name %q", first.cfg.ServerID, name)
	}
	if _, _, err := Instrument(socketio.Options{}, cfg); err == nil || !strings.Contains(err.Error(), "ServerID") {
		t.Fatalf("second Instrument with the default ID: %v, want an error", err)
	}
	instrument(t, socketio.Options{}, cfg) // an explicit ID is not compared
	_ = first.Close()
	_, second, err := Instrument(socketio.Options{}, cfg)
	if err != nil {
		t.Fatalf("after Close: %v", err)
	}
	_ = first.Close() // does not release the ID of the second
	if _, _, err := Instrument(socketio.Options{}, cfg); err == nil {
		t.Fatal("a second Close of the first released the ID of the second")
	}
	_ = second.Close()
}

// TestAdmission has clients that connect without credentials and send a command while the
// application creates the namespace and Start runs.
func TestAdmission(t *testing.T) {
	const command = `42/admin,["_disconnect","/",true]`

	t.Run("steps", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var order []string
			var registered []error
			entered, leave := make(chan struct{}), make(chan struct{})
			log := &records{}
			opts, a := instrument(t, socketio.Options{Logger: slog.New(log), Adapter: func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
				if nsp.Name() == "/admin" {
					registered = []error{
						nsp.Use(func(context.Context, *socketio.Socket, json.RawMessage) error {
							order = append(order, "application")
							return nil
						}),
						nsp.OnConnect(func(context.Context, *socketio.Socket) error { return nil }),
						nsp.OnRaw(func(context.Context, *socketio.Socket, socketio.RawEvent) error { return nil }),
					}
					close(entered)
					<-leave
				}
				return socketio.MemoryAdapter(ctx, nsp)
			}}, Options{Authenticate: func(context.Context, string, string) (bool, error) {
				order = append(order, "module")
				return true, nil
			}})
			srv := newServer(t, opts)
			root, err := srv.Namespace(bg, "/")
			if err != nil {
				t.Fatal(err)
			}
			connected := make(chan *socketio.Socket, 1)
			if err := root.OnConnect(func(_ context.Context, s *socketio.Socket) error { connected <- s; return nil }); err != nil {
				t.Fatal(err)
			}
			app := open(t, srv)
			app.send("40")
			app.next()
			user := <-connected

			created := make(chan error, 1)
			go func() { created <- second(srv.Namespace(bg, "/admin")) }()
			<-entered
			p := open(t, srv)
			p.send(login)
			p.send(command)
			p.expect(`44/admin,{"message":"Invalid namespace"}`)
			close(leave)
			if err := <-created; err != nil {
				t.Fatal(err)
			}
			if registered[0] != nil || registered[1] == nil || registered[2] == nil {
				t.Errorf("Use, OnConnect and OnRaw of the application: %v, want a duplicate for the last two", registered)
			}

			p.send(login) // valid, but Start did not run
			p.send(command)
			p.expect(refused)
			equal(t, log.take(), []string{"WARN admin: login failed sid remote_addr reason=not started"})
			if err := a.Start(bg, srv); err != nil {
				t.Fatal(err)
			}
			p.send("40/admin,")
			p.send(command)
			p.expect(refused)
			if len(order) != 0 {
				t.Errorf("%v ran for a refused client", order)
			}
			p.send(login)
			p.accepted(true)
			equal(t, order, []string{"module", "application"})
			p.send(command)
			if got := p.settle(); len(got) != 0 || !user.Connected() {
				t.Errorf("answer %v to a command, user connected: %v", got, user.Connected())
			}
		})
	})

	t.Run("concurrently", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			opts, a := instrument(t, socketio.Options{}, Options{Authenticate: never(t)})
			srv := newServer(t, opts)
			var clients sync.WaitGroup
			for range 8 {
				p := open(t, srv)
				clients.Go(func() {
					for range 20 {
						p.send("40/admin,")
						p.send(command)
						if got := p.next(); got != refused && got != `44/admin,{"message":"Invalid namespace"}` {
							t.Errorf("got %s", got)
						}
					}
				})
			}
			clients.Go(func() { _, _ = srv.Namespace(bg, "/admin") })
			if err := a.Start(bg, srv); err != nil {
				t.Error(err)
			}
			clients.Wait()
			p := open(t, srv)
			p.send("40/admin,")
			p.expect(refused)
		})
	})
}

func second[T any](_ T, err error) error { return err }

// counted is an adapter that counts its Close.
type counted struct {
	socketio.Adapter
	closed *int
}

func (c counted) Close() error { *c.closed++; return c.Adapter.Close() }

func TestFactoryRetry(t *testing.T) {
	broken := errors.New("broken")

	t.Run("error", func(t *testing.T) {
		for name, fail := range map[string]func() (socketio.Adapter, error){
			"error":      func() (socketio.Adapter, error) { return nil, broken },
			"no adapter": func() (socketio.Adapter, error) { return nil, nil },
			"no return":  func() (socketio.Adapter, error) { runtime.Goexit(); return nil, nil },
		} {
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					calls, built, closed := 0, 0, 0
					opts, a := instrument(t, socketio.Options{Adapter: func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
						if calls++; calls == 1 {
							return fail()
						}
						inner, err := socketio.MemoryAdapter(ctx, nsp)
						built++
						return counted{inner, &closed}, err
					}}, Options{Authenticate: basic(t), Namespace: "admin"})
					srv := newServer(t, opts)
					if err := a.Start(bg, srv); err == nil || name == "error" && !errors.Is(err, broken) {
						t.Fatalf("first Start: %v", err)
					}
					if err := a.Start(bg, srv); err != nil {
						t.Fatalf("second Start: %v", err)
					}
					p := open(t, srv)
					p.send(login)
					p.accepted(true)
					if err := srv.Close(); err != nil {
						t.Fatal(err)
					}
					if built != 1 || closed != 1 {
						t.Errorf("%d adapters built and %d closed, want 1", built, closed)
					}
				})
			})
		}
	})

	// A factory of the application around the returned one fails after that has built its adapter.
	t.Run("around", func(t *testing.T) {
		for name, fail := range map[string]func() (socketio.Adapter, error){
			"error":      func() (socketio.Adapter, error) { return nil, broken },
			"no adapter": func() (socketio.Adapter, error) { return nil, nil },
			"no return":  func() (socketio.Adapter, error) { runtime.Goexit(); return nil, nil },
		} {
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					opts, a := instrument(t, socketio.Options{}, Options{Authenticate: basic(t)})
					inner, calls := opts.Adapter, 0
					opts.Adapter = func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
						adapter, err := inner(ctx, nsp)
						if calls++; err == nil && calls <= 2 {
							_ = adapter.Close()
							return fail()
						}
						return adapter, err
					}
					srv, twin := newServer(t, opts), newServer(t, opts)
					if err := a.Start(bg, srv); err == nil || name == "error" && !errors.Is(err, broken) {
						t.Fatalf("first Start: %v", err)
					}
					if _, err := srv.Namespace(bg, "/admin"); err == nil || errors.Is(err, errBound) {
						t.Fatalf("Namespace: %v", err)
					}
					if err := a.Start(bg, twin); !errors.Is(err, errBound) {
						t.Errorf("a second server before the namespace exists: %v", err)
					}
					if err := a.Start(bg, srv); err != nil {
						t.Fatalf("second Start: %v", err)
					}
					if _, err := twin.Namespace(bg, "/admin"); !errors.Is(err, errBound) {
						t.Errorf("a second server: %v", err)
					}
					p := open(t, srv)
					p.send(login)
					p.accepted(true)
				})
			})
		}
	})

	// Another server of the same options can have the binding after the factory that the module wraps has failed,
	// however it failed.
	t.Run("release", func(t *testing.T) {
		for name, fail := range map[string]func() (socketio.Adapter, error){
			"error":      func() (socketio.Adapter, error) { return nil, broken },
			"no adapter": func() (socketio.Adapter, error) { return nil, nil },
			"no return":  func() (socketio.Adapter, error) { runtime.Goexit(); return nil, nil },
		} {
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					calls := 0
					opts, a := instrument(t, socketio.Options{Adapter: func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
						if calls++; calls == 1 {
							return fail()
						}
						return socketio.MemoryAdapter(ctx, nsp)
					}}, Options{Authenticate: basic(t)})
					if err := a.Start(bg, newServer(t, opts)); err == nil || name == "error" && !errors.Is(err, broken) {
						t.Fatalf("first Start: %v", err)
					}
					srv := newServer(t, opts)
					if err := a.Start(bg, srv); err != nil {
						t.Fatalf("another server after the failure: %v", err)
					}
					p := open(t, srv)
					p.send(login)
					p.accepted(true)
				})
			})
		}
	})

	// After Start the factory refuses a namespace of an earlier creation of the same server too, before the
	// factory of the application runs.
	t.Run("refused after Start", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			calls := 0
			opts, a := instrument(t, socketio.Options{Adapter: func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
				calls++
				return socketio.MemoryAdapter(ctx, nsp)
			}}, Options{Authenticate: basic(t)})
			inner := opts.Adapter
			var first *socketio.Namespace // of the creation that is given up
			opts.Adapter = func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
				if first == nil {
					first = nsp
					return nil, broken
				}
				return inner(ctx, nsp)
			}
			srv := newServer(t, opts)
			if err := a.Start(bg, srv); !errors.Is(err, broken) {
				t.Fatalf("first Start: %v", err)
			}
			if err := a.Start(bg, srv); err != nil {
				t.Fatalf("second Start: %v", err)
			}
			if adapter, err := inner(bg, first); !errors.Is(err, errBound) || adapter != nil || calls != 1 {
				t.Errorf("a call after Start: %v, %v; %d calls of the factory of the application, want 1", adapter, err, calls)
			}
			p := open(t, srv)
			p.send(login)
			p.accepted(true)
		})
	})

	// A factory of the application around the returned one gives up and leaves the call of that one, which does
	// its work after the server has created the namespace again.
	t.Run("late", func(t *testing.T) {
		for _, late := range []string{"failure", "call that fails", "call that succeeds"} {
			for _, started := range []bool{false, true} {
				t.Run(fmt.Sprint(late, ", started ", started), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						var first *socketio.Namespace // of the creation that is given up
						goOn, done := make(chan struct{}), make(chan struct{})
						opts, a := instrument(t, socketio.Options{Adapter: func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
							if nsp != first || late == "call that succeeds" {
								return socketio.MemoryAdapter(ctx, nsp)
							}
							if late == "failure" {
								<-goOn
							}
							return nil, broken
						}}, Options{Authenticate: basic(t)})
						inner := opts.Adapter
						opts.Adapter = func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
							if first != nil {
								return inner(ctx, nsp)
							}
							first = nsp
							go func() {
								defer close(done)
								if late != "failure" {
									<-goOn
								}
								if adapter, err := inner(ctx, nsp); err == nil {
									_ = adapter.Close()
								}
							}()
							synctest.Wait() // the call is as far as it gets before goOn
							return nil, broken
						}
						srv, twin := newServer(t, opts), newServer(t, opts)
						if err := a.Start(bg, srv); !errors.Is(err, broken) {
							t.Fatalf("first Start: %v", err)
						}
						var err error
						if started {
							err = a.Start(bg, srv)
						} else {
							_, err = srv.Namespace(bg, "/admin")
						}
						if err != nil {
							t.Fatalf("the second creation: %v", err)
						}
						close(goOn)
						<-done
						if !started {
							if err := a.Start(bg, srv); err != nil {
								t.Fatalf("Start after the late %s: %v", late, err)
							}
						}
						if a.namespace() == nil {
							t.Fatal("a started Admin has no namespace")
						}
						if _, err := twin.Namespace(bg, "/admin"); !errors.Is(err, errBound) {
							t.Errorf("a second server: %v", err)
						}
						p := open(t, srv)
						p.send(`40/admin,{"username":"admin","password":"wrong"}`)
						p.expect(`44/admin,{"message":"invalid credentials"}`)
						p.send(login)
						p.accepted(true)
					})
				})
			}
		}
	})

	// A fallback to another adapter is bound when it is in the factory given to Instrument. In a factory
	// around the returned one it builds a namespace that no Start takes and that admits nobody.
	t.Run("fallback", func(t *testing.T) {
		fallback := func(first socketio.AdapterFactory) socketio.AdapterFactory {
			return func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
				if adapter, err := first(ctx, nsp); err == nil {
					return adapter, nil
				}
				return socketio.MemoryAdapter(ctx, nsp)
			}
		}
		down := func(context.Context, *socketio.Namespace) (socketio.Adapter, error) { return nil, broken }
		for _, inside := range []bool{true, false} {
			t.Run(fmt.Sprint("inside ", inside), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var opts socketio.Options
					var a *Admin
					if inside {
						opts, a = instrument(t, socketio.Options{Adapter: fallback(down)}, Options{Authenticate: basic(t)})
					} else {
						opts, a = instrument(t, socketio.Options{Adapter: down}, Options{Authenticate: basic(t)})
						opts.Adapter = fallback(opts.Adapter)
					}
					srv := newServer(t, opts)
					p := open(t, srv)
					if inside {
						if err := a.Start(bg, srv); err != nil {
							t.Fatal(err)
						}
						p.send(login)
						p.accepted(true)
						return
					}
					for range 2 {
						if err := a.Start(bg, srv); !errors.Is(err, errForeign) {
							t.Errorf("Start: %v", err)
						}
					}
					p.send(login)
					p.expect(`44/admin,{"message":"invalid credentials"}`)
				})
			})
		}
	})

	t.Run("context", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			entered, leave := make(chan struct{}), make(chan struct{})
			opts, a := instrument(t, socketio.Options{Adapter: func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
				close(entered)
				<-leave
				return socketio.MemoryAdapter(ctx, nsp)
			}}, Options{Authenticate: basic(t)})
			srv := newServer(t, opts)
			ctx, cancel := context.WithCancel(bg)
			go func() { <-entered; cancel() }()
			if err := a.Start(ctx, srv); !errors.Is(err, context.Canceled) {
				t.Fatalf("first Start: %v", err)
			}
			close(leave)
			if err := a.Start(bg, srv); err != nil {
				t.Fatalf("second Start: %v", err)
			}
			p := open(t, srv)
			p.send(login)
			p.accepted(true)
		})
	})
}

func TestInstrumentTwice(t *testing.T) {
	cfg := Options{DisableAuth: true}
	first, _ := instrument(t, socketio.Options{}, cfg)
	if _, a, err := Instrument(first, Options{DisableAuth: true, ServerID: "server-2"}); !errors.Is(err, errInstrumented) || a != nil {
		t.Fatalf("Instrument on its own result = %v, %v", a, err)
	}
	synctest.Test(t, func(t *testing.T) {
		between := first
		between.Adapter = func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
			return first.Adapter(ctx, nsp)
		}
		opts, a := instrument(t, between, cfg)
		srv := newServer(t, opts)
		for _, name := range []string{"/", "/admin", "/chat"} {
			if _, err := srv.Namespace(bg, name); !errors.Is(err, errInstrumented) {
				t.Errorf("Namespace(%q): %v, want %v", name, err, errInstrumented)
			}
		}
		if err := a.Start(bg, srv); !errors.Is(err, errInstrumented) {
			t.Errorf("Start: %v", err)
		}
	})
}

func TestStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts, a := instrument(t, socketio.Options{}, Options{DisableAuth: true})
		if err := a.Start(bg, newServer(t, socketio.Options{})); !errors.Is(err, errForeign) {
			t.Errorf("a server of other options: %v", err)
		}
		if err := a.Start(bg, nil); !errors.Is(err, socketio.ErrNamespaceClosed) {
			t.Errorf("no server: %v", err)
		}
		srv, twin := newServer(t, opts), newServer(t, opts)
		if _, err := srv.Namespace(bg, "/admin"); err != nil {
			t.Fatal(err)
		}
		if err := a.Start(bg, twin); !errors.Is(err, errBound) {
			t.Errorf("a second server of the same options: %v", err)
		}
		if err := a.Start(bg, newServer(t, socketio.Options{})); !errors.Is(err, errForeign) {
			t.Errorf("a server of other options while its own is bound: %v", err)
		}
		if err := a.Start(bg, srv); err != nil {
			t.Fatal(err)
		}
		for _, s := range []*socketio.Server{srv, twin} {
			if err := a.Start(bg, s); !errors.Is(err, errStarted) {
				t.Errorf("after a Start that succeeded: %v", err)
			}
		}

		opts, a = instrument(t, socketio.Options{}, Options{DisableAuth: true})
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		if err := a.Start(bg, newServer(t, opts)); !errors.Is(err, errClosed) {
			t.Errorf("after Close: %v", err)
		}
	})
}

// TestClose ends a connected client and one whose check runs.
func TestClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running, leave := make(chan struct{}), make(chan struct{})
		srv, a, log := start(t, socketio.Options{}, Options{Authenticate: func(_ context.Context, name, _ string) (bool, error) {
			if name == "slow" {
				close(running)
				<-leave
			}
			return true, nil
		}})
		p, slow := open(t, srv), open(t, srv)
		p.send(login)
		p.accepted(true)
		slow.send(`40/admin,{"username":"slow","password":"x"}`)
		<-running
		log.take()
		var closes sync.WaitGroup
		for range 2 {
			closes.Go(func() { _ = a.Close() })
		}
		closes.Wait()
		if n := a.marks(); n != 0 {
			t.Errorf("%d clients after Close", n)
		}
		p.expect("41/admin,")
		close(leave)
		slow.expect(refused)
		p.send(login)
		p.expect(refused)
		notStarted := "WARN admin: login failed sid remote_addr reason=not started"
		equal(t, log.take(), []string{notStarted, notStarted})
		if err := srv.Shutdown(bg); err != nil {
			t.Fatal(err)
		}
		_ = a.Close()
	})
}

// TestHooks keeps the hooks of the application and has two servers whose records stay apart.
func TestHooks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var opened string
		srv, _, log := start(t, socketio.Options{Engine: engineio.Options{Hooks: &engineio.Hooks{
			SessionOpen: func(ctx context.Context, s engineio.SessionInfo) context.Context { opened = s.SID; return ctx },
		}}}, Options{Authenticate: basic(t)})
		other, _, otherLog := start(t, socketio.Options{}, Options{DisableAuth: true, ServerID: "server-2", Namespace: "/ui"})
		equal(t, log.take(), nil)
		equal(t, otherLog.take(), []string{"WARN admin: authentication disabled nsp=/ui"})
		p := open(t, srv)
		p.send(login)
		p.accepted(true)
		if opened != p.sid || len(log.sids) != 1 || log.sids[0] != p.sid {
			t.Errorf("session %s, hook of the application %s, records %v", p.sid, opened, log.sids)
		}
		equal(t, log.take(), []string{"INFO admin: login sid remote_addr by=credentials"})
		equal(t, otherLog.take(), nil)

		q := open(t, other)
		q.send("40/ui,") // any payload will do
		if got := q.settle(); len(got) < 3 || !strings.HasPrefix(got[0], "40/ui,") || !strings.HasPrefix(got[1], `42/ui,["config",`) || !strings.HasPrefix(got[2], `42/ui,["server_stats",`) {
			t.Errorf("without authentication: %v", got)
		}
		equal(t, otherLog.take(), []string{"INFO admin: login sid remote_addr by=none"})
		equal(t, log.take(), nil)
	})
}

// TestLateMiddleware has a middleware of the application behind that of the module: a client
// that it rejects loses its mark and gets no session.
func TestLateMiddleware(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, a, _ := start(t, socketio.Options{Adapter: func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
			err := nsp.Use(func(ctx context.Context, _ *socketio.Socket, _ json.RawMessage) error {
				select {
				case <-time.After(time.Second):
					return errors.New("not today")
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			if err != nil {
				return nil, err
			}
			return socketio.MemoryAdapter(ctx, nsp)
		}}, Options{Authenticate: accept})
		p := open(t, srv)
		p.send(login)
		p.expect(`44/admin,{"message":"not today"}`)
		if got := p.settle(); len(got) != 0 {
			t.Errorf("a rejected client got %v", got)
		}
		if n := a.marks(); n != 0 {
			t.Errorf("%d marks", n)
		}
	})
}
