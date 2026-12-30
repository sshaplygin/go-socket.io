package socketio_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	sio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

const (
	atOnce   = 100 * time.Millisecond // the bound of ROADMAP 2.2 for "at once"
	settling = 100 * time.Millisecond // the delay of the settled reading of ROADMAP 2.3
	stuck    = 10 * time.Second       // real time after which a test reports a deadlock
)

// fakeAdapter counts its Close calls once closing has returned, and keeps the broadcasts, each
// of which reaches one socket. It has no memory of rooms. The queries of the embedded nil
// Adapter panic: the server calls none by itself.
type fakeAdapter struct {
	sio.Adapter
	closes     atomic.Int32
	closing    func() // nil does nothing
	closeErr   error
	broadcasts []string
}

func (*fakeAdapter) AddAll(sio.SocketID, []sio.Room)     {}
func (*fakeAdapter) Del(sio.SocketID, sio.Room)          {}
func (*fakeAdapter) DelAll(sio.SocketID)                 {}
func (*fakeAdapter) SocketRooms(sio.SocketID) []sio.Room { return nil }

func (a *fakeAdapter) Broadcast(_ context.Context, p parser.Packet, o sio.BroadcastOptions) (sio.BroadcastResult, error) {
	a.broadcasts = append(a.broadcasts, fmt.Sprintf("%s to %v", p.Data, o.Rooms))
	return sio.BroadcastResult{LocalRecipients: 1}, nil
}

func (a *fakeAdapter) Close() error {
	if a.closing != nil {
		a.closing()
	}
	a.closes.Add(1)
	return a.closeErr
}

// exitError has no text: its Error method ends the goroutine, as t.FailNow does.
type exitError struct{}

func (exitError) Error() string { runtime.Goexit(); return "" }

// fakeFactory is an AdapterFactory that runs hold in each call and returns its error or a
// new fakeAdapter.
type fakeFactory struct {
	hold     func(ctx context.Context, call int) error
	closing  func() // of the adapters
	closeErr error  // of the adapters

	calls    atomic.Int32
	contexts chan context.Context // one per call, sent before hold

	mu       sync.Mutex
	made     []*fakeAdapter
	returned time.Time // of the last return
}

func newFakeFactory(hold func(ctx context.Context, call int) error) *fakeFactory {
	return &fakeFactory{hold: hold, contexts: make(chan context.Context, 64)}
}

func (f *fakeFactory) build(ctx context.Context, _ *sio.Namespace) (sio.Adapter, error) {
	call := int(f.calls.Add(1))
	f.contexts <- ctx
	err := f.hold(ctx, call)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.returned = time.Now()
	if err != nil {
		return nil, err
	}
	a := &fakeAdapter{closing: f.closing, closeErr: f.closeErr}
	f.made = append(f.made, a)
	return a, nil
}

// closes returns the Close count of each adapter the factory returned.
func (f *fakeFactory) closes() []int32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	counts := make([]int32, len(f.made))
	for i, a := range f.made {
		counts[i] = a.closes.Load()
	}
	return counts
}

func (f *fakeFactory) adapter(i int) *fakeAdapter {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.made[i]
}

func (f *fakeFactory) lastReturn() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.returned
}

// settled takes the settled reading: adapters were returned, each closed exactly once.
// ended is the time of the last return of Close or Shutdown.
func (f *fakeFactory) settled(t *testing.T, ended time.Time, adapters int) {
	t.Helper()
	synctest.Wait()
	last := f.lastReturn()
	if last.Before(ended) {
		last = ended
	}
	time.Sleep(time.Until(last.Add(settling)))
	counts := f.closes()
	require.Len(t, counts, adapters)
	for _, n := range counts {
		require.EqualValues(t, 1, n, "Close calls of an adapter")
	}
}

func immediate(context.Context, int) error { return nil }

// takesTime makes a Close that a caller does not wait for visible in the counts.
func takesTime() { time.Sleep(time.Millisecond) }

func newServer(t *testing.T, f *fakeFactory) *sio.Server {
	t.Helper()
	srv, err := sio.NewServer(sio.Options{Adapter: f.build})
	require.NoError(t, err)
	t.Cleanup(func() { _ = srv.Close() })
	return srv
}

type outcome struct {
	nsp *sio.Namespace
	err error
	at  time.Time
}

// call runs Server.Namespace on its own goroutine.
func call(ctx context.Context, srv *sio.Server, name string) <-chan outcome {
	out := make(chan outcome, 1)
	go func() {
		n, err := srv.Namespace(ctx, name)
		out <- outcome{n, err, time.Now()}
	}()
	return out
}

// quickly requires that do returns at once.
func quickly(t *testing.T, do func()) {
	t.Helper()
	began := time.Now()
	do()
	require.Less(t, time.Since(began), atOnce)
}

// TestNamespaceReadiness checks the rules of ROADMAP 2.2, Readiness, with the subtests of
// ROADMAP 2.3. Each subtest runs in a synctest bubble, so its times are exact and it fails when a
// goroutine of the server remains.
func TestNamespaceReadiness(t *testing.T) {
	bg := context.Background()
	run := func(t *testing.T, name string, f func(t *testing.T)) {
		t.Run(name, func(t *testing.T) { synctest.Test(t, f) })
	}

	t.Run("R1", func(t *testing.T) {
		for _, fails := range []bool{false, true} {
			run(t, fmt.Sprintf("factoryError=%v", fails), func(t *testing.T) {
				f := newFakeFactory(func(ctx context.Context, _ int) error {
					<-ctx.Done()
					if fails {
						return ctx.Err()
					}
					return nil
				})
				f.closing = takesTime
				srv := newServer(t, f)
				c := call(bg, srv, "/a")
				<-f.contexts
				quickly(t, func() { require.NoError(t, srv.Close()) })
				ended := time.Now()
				got := <-c
				require.Nil(t, got.nsp)
				require.ErrorIs(t, got.err, sio.ErrNamespaceClosed)
				require.ErrorContains(t, got.err, `"/a"`)
				if fails {
					require.ErrorIs(t, got.err, context.Canceled)
					f.settled(t, ended, 0)
					return
				}
				require.Equal(t, []int32{1}, f.closes())
				f.settled(t, ended, 1)
			})
		}
	})

	t.Run("R2", func(t *testing.T) {
		ends := []struct {
			name     string
			deadline time.Duration // of Shutdown; zero is Close
		}{{"Shutdown1s", time.Second}, {"Shutdown20ms", 20 * time.Millisecond}, {"Close", 0}}
		for _, waits := range []bool{true, false} {
			for _, end := range ends {
				run(t, fmt.Sprintf("callerWaits=%v,%s", waits, end.name), func(t *testing.T) {
					f := newFakeFactory(func(ctx context.Context, _ int) error {
						<-ctx.Done()
						time.Sleep(300 * time.Millisecond)
						return nil
					})
					f.closing = takesTime
					srv := newServer(t, f)
					ctx, cancel := context.WithCancel(bg)
					defer cancel()
					callers := []<-chan outcome{call(ctx, srv, "/a"), call(ctx, srv, "/a")}
					<-f.contexts
					synctest.Wait()
					if !waits {
						cancel()
						quickly(t, func() {
							for _, c := range callers {
								require.ErrorIs(t, (<-c).err, context.Canceled)
							}
						})
					}

					began := time.Now()
					var err error
					if end.deadline == 0 {
						err = srv.Close()
					} else {
						sctx, stop := context.WithTimeout(bg, end.deadline)
						err = srv.Shutdown(sctx)
						stop()
					}
					ended := time.Now()

					if end.deadline == time.Second {
						require.NoError(t, err)
						require.False(t, f.lastReturn().IsZero(), "Shutdown returned before the factory")
						require.Equal(t, []int32{1}, f.closes())
					} else {
						require.Empty(t, f.closes(), "the end of the server waited for the factory")
						if end.deadline == 0 {
							require.NoError(t, err)
							require.Less(t, ended.Sub(began), atOnce)
						} else {
							require.ErrorIs(t, err, context.DeadlineExceeded)
							require.Equal(t, end.deadline, ended.Sub(began))
						}
						time.Sleep(time.Until(began.Add(atOnce)))
						require.Empty(t, f.closes())
					}
					if waits {
						for _, c := range callers {
							got := <-c
							require.ErrorIs(t, got.err, sio.ErrNamespaceClosed)
							require.False(t, got.at.Before(f.lastReturn()), "the call returned before the factory")
							require.Equal(t, []int32{1}, f.closes())
						}
					}
					time.Sleep(time.Until(began.Add(300 * time.Millisecond)))
					f.settled(t, ended, 1)
					require.EqualValues(t, 1, f.calls.Load())
				})
			}
		}
	})

	run(t, "R3", func(t *testing.T) {
		release, entered, proceed := make(chan struct{}), make(chan struct{}), make(chan struct{})
		f := newFakeFactory(func(_ context.Context, call int) error {
			if call == 2 {
				<-release
			}
			return nil
		})
		srv := newServer(t, f)
		n, err := srv.Namespace(bg, "/")
		require.NoError(t, err)
		require.NoError(t, n.OnRaw(func(context.Context, *sio.Socket, sio.RawEvent) error {
			close(entered)
			<-proceed
			return nil
		}))
		w := sio.OpenWire(t, srv)
		w.Join("")
		w.Send(`42["blocks"]`)
		<-entered
		held := call(bg, srv, "/held")
		synctest.Wait()
		ended := make(chan error, 1)
		go func() { ended <- srv.Shutdown(bg) }()
		synctest.Wait()

		done, cancel := context.WithCancel(bg)
		cancel()
		check := func() {
			for _, name := range []string{"/", "/new", "/held"} {
				quickly(t, func() {
					_, err := srv.Namespace(bg, name)
					require.ErrorIs(t, err, sio.ErrNamespaceClosed, name)
					_, err = srv.Namespace(done, name)
					require.ErrorIs(t, err, sio.ErrNamespaceClosed, name)
					require.ErrorIs(t, err, context.Canceled, name)
				})
			}
			require.EqualValues(t, 2, f.calls.Load())
		}
		check()
		require.Equal(t, []int32{0}, f.closes(), "an adapter was closed while Shutdown waits")
		quickly(t, func() { require.NoError(t, srv.Close()) })
		require.Equal(t, []int32{1}, f.closes())
		check()
		close(proceed)
		synctest.Wait()
		require.Empty(t, ended, "Shutdown does not wait for the creation")
		close(release)
		require.ErrorIs(t, (<-held).err, sio.ErrNamespaceClosed)
		require.NoError(t, <-ended)
		f.settled(t, time.Now(), 2)
	})

	run(t, "R4", func(t *testing.T) {
		boom := errors.New("boom")
		f := newFakeFactory(func(_ context.Context, call int) error {
			if call == 1 {
				return boom
			}
			return nil
		})
		srv := newServer(t, f)
		n, err := srv.Namespace(bg, "/x")
		require.Nil(t, n)
		require.ErrorIs(t, err, boom)
		require.NotErrorIs(t, err, sio.ErrNamespaceClosed)
		require.ErrorContains(t, err, `"/x"`)
		n, err = srv.Namespace(bg, "/x")
		require.NoError(t, err)
		require.Equal(t, "/x", n.Name())
		require.EqualValues(t, 2, f.calls.Load())
		require.NoError(t, srv.Close())
		f.settled(t, time.Now(), 1)
	})

	// Step (3) for a creation that fails: every call that waits for it gets its error.
	run(t, "FailureReachesEveryCaller", func(t *testing.T) {
		boom := errors.New("boom")
		f := newFakeFactory(func(_ context.Context, call int) error {
			if call == 1 {
				return nil
			}
			time.Sleep(time.Second)
			return boom
		})
		srv := newServer(t, f)
		other, err := srv.Namespace(bg, "/other")
		require.NoError(t, err)
		callers := []<-chan outcome{call(bg, srv, "/x"), call(bg, srv, "/x"), call(bg, srv, "/x")}
		for _, c := range callers {
			got := <-c
			require.Nil(t, got.nsp)
			require.ErrorIs(t, got.err, boom)
			require.ErrorContains(t, got.err, `"/x"`)
		}
		require.EqualValues(t, 2, f.calls.Load())
		same, err := srv.Namespace(bg, "/other")
		require.NoError(t, err)
		require.Same(t, other, same, "the failure of a creation reached another namespace")
		require.EqualValues(t, 2, f.calls.Load())
	})

	// The Error method of an error of the factory or of Adapter.Close ends the goroutine: nobody
	// waits for the creation or for the adapter for ever.
	run(t, "ErrorEndsItsGoroutine", func(t *testing.T) {
		f := newFakeFactory(func(ctx context.Context, call int) error {
			switch call {
			case 1:
				return exitError{}
			case 3: // it is late, and so is the adapter of call 4
				<-ctx.Done()
				return exitError{}
			case 4:
				<-ctx.Done()
			}
			return nil
		})
		f.closeErr = exitError{}
		srv := newServer(t, f)
		quickly(t, func() {
			_, err := srv.Namespace(bg, "/a")
			require.ErrorContains(t, err, `"/a"`)
			require.NotErrorIs(t, err, sio.ErrNamespaceClosed)
			_, err = srv.Namespace(bg, "/a")
			require.NoError(t, err, "a later call tries again")
		})
		late := []<-chan outcome{call(bg, srv, "/late")}
		synctest.Wait()
		late = append(late, call(bg, srv, "/adapter"))
		synctest.Wait()
		quickly(t, func() {
			err := srv.Shutdown(bg)
			require.ErrorContains(t, err, `"/a": close adapter`)
			require.ErrorContains(t, err, `"/adapter": close adapter`)
		})
		for _, c := range late {
			require.ErrorIs(t, (<-c).err, sio.ErrNamespaceClosed)
		}
		f.settled(t, time.Now(), 2)
	})

	// A factory that calls runtime.Goexit, as t.FailNow does, does not return.
	run(t, "FactoryEndsItsGoroutine", func(t *testing.T) {
		f := newFakeFactory(func(ctx context.Context, call int) error {
			switch call {
			case 1:
				time.Sleep(time.Second)
				runtime.Goexit()
			case 3:
				<-ctx.Done()
				runtime.Goexit()
			}
			return nil
		})
		srv := newServer(t, f)
		for _, c := range []<-chan outcome{call(bg, srv, "/a"), call(bg, srv, "/a")} {
			got := <-c
			require.ErrorContains(t, got.err, `"/a"`)
			require.NotErrorIs(t, got.err, sio.ErrNamespaceClosed)
		}
		_, err := srv.Namespace(bg, "/a")
		require.NoError(t, err)
		require.EqualValues(t, 2, f.calls.Load())

		late := call(bg, srv, "/late")
		synctest.Wait()
		quickly(t, func() { require.NoError(t, srv.Shutdown(bg)) })
		got := <-late
		require.ErrorIs(t, got.err, sio.ErrNamespaceClosed)
		require.ErrorContains(t, got.err, `"/late"`)
		f.settled(t, time.Now(), 1)
	})

	run(t, "R5", func(t *testing.T) {
		release := make(chan struct{})
		f := newFakeFactory(func(_ context.Context, call int) error {
			if call == 2 {
				<-release
			}
			return nil
		})
		srv := newServer(t, f)
		done, cancel := context.WithCancel(bg)
		cancel()

		want, err := srv.Namespace(bg, "/")
		require.NoError(t, err)
		<-f.contexts
		for range 100 { // a select that weighs ctx against the namespace picks at random
			n, err := srv.Namespace(done, "/")
			require.NoError(t, err)
			require.Same(t, want, n)
		}
		_, err = srv.Namespace(done, "/b")
		require.ErrorIs(t, err, context.Canceled)
		synctest.Wait()
		require.EqualValues(t, 1, f.calls.Load())

		first := call(bg, srv, "/b")
		created := <-f.contexts
		quickly(t, func() {
			_, err := srv.Namespace(done, "/b")
			require.ErrorIs(t, err, context.Canceled)
		})
		require.NoError(t, created.Err())
		later := call(bg, srv, "/b")
		synctest.Wait()
		close(release)
		a, b := <-first, <-later
		require.NoError(t, a.err)
		require.NoError(t, b.err)
		require.Same(t, a.nsp, b.nsp)
		require.EqualValues(t, 2, f.calls.Load())
		require.NoError(t, srv.Close())
		f.settled(t, time.Now(), 2)
	})

	run(t, "R6", func(t *testing.T) {
		f := newFakeFactory(func(context.Context, int) error {
			time.Sleep(100 * time.Millisecond)
			return nil
		})
		srv := newServer(t, f)
		callers := make([]<-chan outcome, 8)
		for i := range callers {
			callers[i] = call(bg, srv, "/a")
		}
		first := <-callers[0]
		require.NoError(t, first.err)
		require.NotNil(t, first.nsp)
		for _, c := range callers[1:] {
			got := <-c
			require.NoError(t, got.err)
			require.Same(t, first.nsp, got.nsp)
		}
		require.EqualValues(t, 1, f.calls.Load())
		require.Equal(t, []int32{0}, f.closes())
		require.NoError(t, srv.Close())
		f.settled(t, time.Now(), 1)
	})

	run(t, "R7", func(t *testing.T) {
		release := make(chan struct{})
		f := newFakeFactory(func(context.Context, int) error { <-release; return nil })
		srv := newServer(t, f)
		synctest.Wait()
		require.Zero(t, f.calls.Load())
		w := sio.OpenWire(t, srv)
		refused := func(packet, answer string) {
			t.Helper()
			quickly(t, func() {
				w.Send(packet)
				require.Equal(t, answer+`{"message":"Invalid namespace"}`, w.Poll())
			})
			synctest.Wait()
		}
		refused("40", "44")
		refused("40/never,", "44/never,")
		require.Zero(t, f.calls.Load())

		created := call(bg, srv, "/a")
		<-f.contexts
		refused("40/a,", "44/a,")
		require.EqualValues(t, 1, f.calls.Load())
		close(release)
		require.NoError(t, (<-created).err)
		w.Join("/a")
		require.EqualValues(t, 1, f.calls.Load())
		require.NoError(t, srv.Close())
		f.settled(t, time.Now(), 1)
	})

	run(t, "R8", func(t *testing.T) {
		release := make(chan struct{})
		f := newFakeFactory(func(context.Context, int) error { <-release; return nil })
		srv := newServer(t, f)
		canceled, cancel := context.WithCancel(bg)
		expired, stop := context.WithTimeout(bg, time.Second)
		defer stop()
		first := call(canceled, srv, "/a")
		created := <-f.contexts
		second := call(expired, srv, "/a")
		synctest.Wait()
		quickly(t, func() {
			cancel()
			require.ErrorIs(t, (<-first).err, context.Canceled)
		})
		got := <-second
		require.ErrorIs(t, got.err, context.DeadlineExceeded)
		deadline, _ := expired.Deadline()
		require.Less(t, got.at.Sub(deadline), atOnce)
		require.NoError(t, created.Err())

		close(release)
		synctest.Wait()
		n, err := srv.Namespace(bg, "/a")
		require.NoError(t, err)
		require.Equal(t, "/a", n.Name())
		require.EqualValues(t, 1, f.calls.Load())
		require.Equal(t, []int32{0}, f.closes())
		require.NoError(t, srv.Close())
		f.settled(t, time.Now(), 1)
	})

	run(t, "R9", func(t *testing.T) {
		f := newFakeFactory(immediate)
		srv := newServer(t, f)
		n, err := srv.Namespace(bg, "/")
		require.NoError(t, err)
		created := <-f.contexts
		entered := make(chan struct{})
		var result sio.BroadcastResult
		var sent error
		var closes []int32 // right after the broadcast
		require.NoError(t, n.OnRaw(func(context.Context, *sio.Socket, sio.RawEvent) error {
			close(entered)
			<-created.Done()
			synctest.Wait() // Shutdown has gone on as far as it can
			result, sent = sio.NewEvent[string]("late").EmitTo(bg, n.To("room"), "x")
			closes = f.closes()
			return nil
		}))
		w := sio.OpenWire(t, srv)
		w.Join("")
		w.Send(`42["blocks"]`)
		<-entered
		require.NoError(t, srv.Shutdown(bg))
		require.NoError(t, sent)
		require.Equal(t, 1, result.LocalRecipients)
		require.Equal(t, []string{`["late","x"] to [room]`}, f.adapter(0).broadcasts)
		require.Equal(t, []int32{0}, closes)
		f.settled(t, time.Now(), 1)
	})

	run(t, "Names", func(t *testing.T) {
		f := newFakeFactory(immediate)
		srv := newServer(t, f)
		for _, names := range [][]string{{"/", ""}, {"/a", "a"}, {"//a"}, {"/a/", "a/"}} {
			want, err := srv.Namespace(bg, names[0])
			require.NoError(t, err)
			require.Equal(t, names[0], want.Name())
			for _, name := range names[1:] {
				got, err := srv.Namespace(bg, name)
				require.NoError(t, err)
				require.Same(t, want, got, name)
			}
		}
		require.EqualValues(t, 4, f.calls.Load())
	})

	run(t, "NilAndZeroServer", func(t *testing.T) {
		for _, srv := range []*sio.Server{nil, {}} {
			_, err := srv.Namespace(bg, "/")
			require.ErrorIs(t, err, sio.ErrNamespaceClosed)
			require.NoError(t, srv.Shutdown(bg))
			require.NoError(t, srv.Close())
		}
	})

	// Shutdown gives up waiting for the factory of one namespace, and still ends the server
	// and starts to close the adapter of the other one.
	for _, timeout := range []time.Duration{20 * time.Millisecond, 0} {
		run(t, fmt.Sprintf("ShutdownGivesUp/%v", timeout), func(t *testing.T) {
			boom := errors.New("boom")
			f := newFakeFactory(func(_ context.Context, call int) error {
				if call == 2 {
					time.Sleep(time.Second)
				}
				return nil
			})
			f.closing, f.closeErr = takesTime, boom
			srv := newServer(t, f)
			_, err := srv.Namespace(bg, "/registered")
			require.NoError(t, err)
			held := call(bg, srv, "/held")
			synctest.Wait()

			ctx, stop := context.WithTimeout(bg, timeout)
			defer stop()
			began := time.Now()
			err = srv.Shutdown(ctx)
			require.Equal(t, timeout, time.Since(began), "it waited for the adapter")
			require.ErrorIs(t, err, context.DeadlineExceeded)
			err = srv.Close()
			require.Equal(t, []int32{1}, f.closes())
			require.ErrorIs(t, err, boom)
			require.ErrorContains(t, err, `"/registered"`)
			for _, name := range []string{"/registered", "/held", "/new"} {
				_, err = srv.Namespace(ctx, name)
				require.ErrorIs(t, err, sio.ErrNamespaceClosed)
			}
			require.EqualValues(t, 2, f.calls.Load())

			require.ErrorIs(t, (<-held).err, sio.ErrNamespaceClosed)
			err = srv.Shutdown(ctx)
			require.NotErrorIs(t, err, context.DeadlineExceeded, "no factory is running any more")
			require.ErrorContains(t, err, `"/held"`)
			f.settled(t, time.Now(), 2)
		})
	}

	// Without a factory in progress and an adapter to close there is nothing that an ended ctx
	// could cut short. The repetitions can catch a result that depends on the order of two
	// goroutines, not each one.
	run(t, "ShutdownWithEndedContext", func(t *testing.T) {
		ended, cancel := context.WithCancel(bg)
		cancel()
		boom := errors.New("boom")
		for range 200 {
			require.NoError(t, newServer(t, newFakeFactory(immediate)).Shutdown(ended))

			f := newFakeFactory(immediate)
			f.closeErr = boom
			srv := newServer(t, f)
			_, err := srv.Namespace(bg, "/a")
			require.NoError(t, err)
			require.ErrorIs(t, srv.Close(), boom)
			for range 3 {
				err := srv.Shutdown(ended)
				require.ErrorIs(t, err, boom)
				require.NotErrorIs(t, err, context.Canceled)
			}

			// The last creation has ended when its caller returns. The test sees a wide gap
			// between the two steps, not a narrow one.
			f = newFakeFactory(func(ctx context.Context, _ int) error { <-ctx.Done(); return nil })
			srv = newServer(t, f)
			late := call(bg, srv, "/late")
			synctest.Wait()
			require.NoError(t, srv.Close())
			require.ErrorIs(t, (<-late).err, sio.ErrNamespaceClosed)
			require.NoError(t, srv.Shutdown(ended))
		}
	})

	// The last creation and then the ctx end while Shutdown already waits: it may see either
	// first, and the ended ctx cuts nothing short.
	run(t, "ContextEndsWithCreation", func(t *testing.T) {
		for range 64 {
			release := make(chan struct{})
			f := newFakeFactory(func(context.Context, int) error { <-release; return nil })
			srv := newServer(t, f)
			c := call(bg, srv, "/a")
			synctest.Wait()
			inner, cancel := context.WithCancel(bg)
			ctx := &lateContext{Context: inner, end: func() {
				close(release)
				require.ErrorIs(t, (<-c).err, sio.ErrNamespaceClosed)
				synctest.Wait()
				cancel()
			}}
			require.NoError(t, srv.Shutdown(ctx))
		}
	})

	// The factory sees the cancellation of its context while the shutdown is still
	// beginning, and returns at once: its creation is refused all the same. The contexts
	// derived from that of the factory make the cancellation take long enough.
	run(t, "FactoryReturnsOnCancellation", func(t *testing.T) {
		for range 5 {
			var derived []context.CancelFunc
			f := newFakeFactory(func(ctx context.Context, _ int) error {
				for range 20000 {
					_, cancel := context.WithCancel(ctx)
					derived = append(derived, cancel)
				}
				<-ctx.Done()
				return nil
			})
			srv := newServer(t, f)
			c := call(bg, srv, "/a")
			synctest.Wait()
			require.NoError(t, srv.Close())
			require.ErrorIs(t, (<-c).err, sio.ErrNamespaceClosed)
			require.Equal(t, []int32{1}, f.closes())
			for _, cancel := range derived {
				cancel()
			}
		}
	})

	// The caller's ctx ends after the shutdown began, while the factory is still held.
	run(t, "ContextEndsAfterShutdown", func(t *testing.T) {
		ctx, cancel := context.WithCancel(bg)
		f := newFakeFactory(func(factory context.Context, _ int) error {
			<-factory.Done()
			cancel()
			time.Sleep(300 * time.Millisecond)
			return nil
		})
		srv := newServer(t, f)
		c := call(ctx, srv, "/a")
		<-f.contexts
		synctest.Wait()
		require.NoError(t, srv.Close())
		quickly(t, func() {
			got := <-c
			require.ErrorIs(t, got.err, sio.ErrNamespaceClosed)
			require.ErrorIs(t, got.err, context.Canceled)
		})
		time.Sleep(300 * time.Millisecond)
		f.settled(t, time.Now(), 1)
	})

	// The caller finds both its ctx ended and the creation failed by the shutdown, and may
	// see either first.
	run(t, "ContextEndsWithShutdown", func(t *testing.T) {
		for range 64 {
			f := newFakeFactory(func(ctx context.Context, _ int) error { <-ctx.Done(); return nil })
			srv := newServer(t, f)
			inner, cancel := context.WithCancel(bg)
			ctx := &lateContext{Context: inner, end: func() {
				<-f.contexts
				require.NoError(t, srv.Shutdown(bg)) // returns once the creation has failed
				cancel()
			}}
			_, err := srv.Namespace(ctx, "/a")
			require.ErrorIs(t, err, sio.ErrNamespaceClosed)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, []int32{1}, f.closes())
		}
	})
}

// lateContext runs end when Done is first called, that is when a call starts to wait.
type lateContext struct {
	context.Context
	once sync.Once
	end  func()
}

func (c *lateContext) Done() <-chan struct{} {
	c.once.Do(c.end)
	return c.Context.Done()
}

// TestNamespaceShutdownRace ends a server while namespaces are being created: every call
// gets a namespace or ErrNamespaceClosed, and each adapter is closed exactly once, by
// Shutdown and Close together or by its own creation.
func TestNamespaceShutdownRace(t *testing.T) {
	for range 300 {
		f := newFakeFactory(func(context.Context, int) error {
			time.Sleep(rand.N(50 * time.Microsecond))
			return nil
		})
		srv := newServer(t, f)
		var wg sync.WaitGroup
		for i := range 16 {
			wg.Go(func() {
				name := fmt.Sprintf("/%d", i%8)
				time.Sleep(rand.N(50 * time.Microsecond))
				if n, err := srv.Namespace(context.Background(), name); err != nil {
					if !errors.Is(err, sio.ErrNamespaceClosed) {
						t.Errorf("%s: %v", name, err)
					}
				} else if n.Name() != name {
					t.Errorf("%s: got namespace %q", name, n.Name())
				}
			})
		}
		for _, end := range []func() error{srv.Close, func() error { return srv.Shutdown(context.Background()) }} {
			wg.Go(func() {
				time.Sleep(rand.N(50 * time.Microsecond))
				if err := end(); err != nil {
					t.Errorf("end of the server: %v", err)
				}
			})
		}
		wg.Wait()
		require.NoError(t, srv.Shutdown(context.Background()))
		for _, n := range f.closes() {
			require.EqualValues(t, 1, n, "Close calls of an adapter")
		}
	}
}

// within requires that do returns: it reports a deadlock on a mutex, which a synctest
// bubble does not detect.
func within(t *testing.T, what string, do func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		do()
	}()
	select {
	case <-done:
	case <-time.After(stuck):
		t.Fatalf("%s does not return", what)
	}
}

// TestNamespaceFactoriesRunTogether requires that the factory of one namespace does not
// wait for that of another one.
func TestNamespaceFactoriesRunTogether(t *testing.T) {
	entered := make(chan struct{}, 2)
	both := make(chan struct{})
	f := newFakeFactory(func(context.Context, int) error {
		entered <- struct{}{}
		<-both
		return nil
	})
	srv := newServer(t, f)
	a, b := call(context.Background(), srv, "/a"), call(context.Background(), srv, "/b")
	release := sync.OnceFunc(func() { close(both) })
	defer release()
	for range 2 {
		select {
		case <-entered:
		case <-time.After(stuck):
			t.Fatal("the factory of the second namespace waits for the first")
		}
	}
	release()
	require.NoError(t, (<-a).err)
	require.NoError(t, (<-b).err)
}

// TestServerAdapterCloseHoldsNoLock calls the server from Adapter.Close, for a registered
// adapter and for one that its factory returns after the shutdown began.
func TestServerAdapterCloseHoldsNoLock(t *testing.T) {
	var srv *sio.Server
	f := newFakeFactory(func(ctx context.Context, call int) error {
		if call == 2 {
			<-ctx.Done()
		}
		return nil
	})
	f.closing = func() {
		if _, err := srv.Namespace(context.Background(), "/registered"); !errors.Is(err, sio.ErrNamespaceClosed) {
			t.Errorf("Namespace during Adapter.Close: %v", err)
		}
	}
	srv, err := sio.NewServer(sio.Options{Adapter: f.build}) // newServer would hang in its cleanup
	require.NoError(t, err)
	_, err = srv.Namespace(context.Background(), "/registered")
	require.NoError(t, err)
	<-f.contexts
	late := call(context.Background(), srv, "/late")
	<-f.contexts
	within(t, "Shutdown", func() {
		if err := srv.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	require.ErrorIs(t, (<-late).err, sio.ErrNamespaceClosed)
	require.Equal(t, []int32{1, 1}, f.closes())
}

// TestServerCloseWaitsForShutdown calls Close while a Shutdown without a deadline closes the
// adapter: Close returns after the adapter was closed.
func TestServerCloseWaitsForShutdown(t *testing.T) {
	closing, release := make(chan struct{}), make(chan struct{})
	f := newFakeFactory(immediate)
	f.closing = func() { close(closing); <-release }
	srv := newServer(t, f)
	_, err := srv.Namespace(context.Background(), "/a")
	require.NoError(t, err)
	ended := make(chan error, 1)
	go func() { ended <- srv.Shutdown(context.Background()) }()
	<-closing
	closed := make(chan error, 1)
	go func() { closed <- srv.Close() }()
	select {
	case err := <-closed:
		t.Errorf("Close returned %v while the adapter was being closed", err)
		closed <- nil
	case <-time.After(atOnce):
	}
	close(release)
	require.NoError(t, <-ended)
	require.NoError(t, <-closed)
	require.Equal(t, []int32{1}, f.closes())
}

// TestServerEndReportsAdapterErrors checks that Shutdown and Close return the errors of
// Adapter.Close, each call again, and close no adapter twice.
func TestServerEndReportsAdapterErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		boom := errors.New("boom")
		f := newFakeFactory(func(ctx context.Context, call int) error {
			if call == 3 {
				<-ctx.Done()
			}
			return nil
		})
		f.closeErr = boom
		srv := newServer(t, f)
		for _, name := range []string{"/first", "/second"} {
			_, err := srv.Namespace(context.Background(), name)
			require.NoError(t, err)
		}
		late := call(context.Background(), srv, "/late")
		synctest.Wait()
		for _, end := range []func() error{
			func() error { return srv.Shutdown(context.Background()) }, srv.Close,
			func() error { return srv.Shutdown(context.Background()) },
		} {
			err := end()
			require.ErrorIs(t, err, boom)
			for _, name := range []string{`"/first"`, `"/second"`, `"/late"`} {
				require.ErrorContains(t, err, name)
			}
		}
		require.ErrorIs(t, (<-late).err, sio.ErrNamespaceClosed)
		require.Equal(t, []int32{1, 1, 1}, f.closes())
	})
}

// TestNamespaceFactory checks the namespace that a factory gets and the results it may
// return.
func TestNamespaceFactory(t *testing.T) {
	ctx := context.Background()
	t.Run("namespace", func(t *testing.T) {
		var given *sio.Namespace
		var name string
		var local sio.LocalSockets
		srv, err := sio.NewServer(sio.Options{Adapter: func(_ context.Context, n *sio.Namespace) (sio.Adapter, error) {
			given, name, local = n, n.Name(), n.LocalSockets()
			return &fakeAdapter{}, nil
		}})
		require.NoError(t, err)
		n, err := srv.Namespace(ctx, "/a")
		require.NoError(t, err)
		require.Same(t, given, n)
		require.Equal(t, "/a", name)
		require.NotNil(t, local)
		require.Equal(t, local, n.LocalSockets())
		require.ErrorIs(t, local.Deliver(ctx, "id", parser.Packet{}), sio.ErrSocketClosed)
		_, ok := local.Snapshot("id")
		require.False(t, ok)
		require.NoError(t, srv.Close())
	})
	t.Run("no adapter", func(t *testing.T) {
		srv, err := sio.NewServer(sio.Options{Adapter: func(context.Context, *sio.Namespace) (sio.Adapter, error) {
			return nil, nil
		}})
		require.NoError(t, err)
		n, err := srv.Namespace(ctx, "/a")
		require.Nil(t, n)
		require.ErrorContains(t, err, `"/a"`)
		require.NoError(t, srv.Shutdown(ctx))
	})
	t.Run("adapter with an error", func(t *testing.T) {
		boom := errors.New("boom")
		a := &fakeAdapter{}
		entered := make(chan struct{}, 1)
		srv, err := sio.NewServer(sio.Options{Adapter: func(ctx context.Context, n *sio.Namespace) (sio.Adapter, error) {
			if n.Name() == "/late" {
				entered <- struct{}{}
				<-ctx.Done()
			}
			return a, boom
		}})
		require.NoError(t, err)
		n, err := srv.Namespace(ctx, "/a")
		require.Nil(t, n)
		require.ErrorIs(t, err, boom)
		late := call(ctx, srv, "/late")
		<-entered
		require.NoError(t, srv.Shutdown(ctx))
		got := <-late
		require.ErrorIs(t, got.err, sio.ErrNamespaceClosed)
		require.ErrorIs(t, got.err, boom)
		require.Zero(t, a.closes.Load(), "the server closed an adapter that the factory keeps")
	})
}

// TestNewServer checks that NewServer validates the options and calls no factory.
func TestNewServer(t *testing.T) {
	srv, err := sio.NewServer(sio.Options{MaxPendingAcks: -1})
	require.Error(t, err)
	require.Nil(t, srv)

	f := newFakeFactory(immediate)
	require.NoError(t, newServer(t, f).Shutdown(context.Background()))
	require.Zero(t, f.calls.Load())
}

// callingError is an error of the application whose text calls the server.
type callingError struct{ srv **sio.Server }

func (e callingError) Error() string {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := (*e.srv).Namespace(ctx, "/other")
	return fmt.Sprint("calls the server: ", err)
}

// TestErrorTextHoldsNoLock: the text of an error of a factory or of Adapter.Close is
// formatted while the server holds no lock.
func TestErrorTextHoldsNoLock(t *testing.T) {
	var srv *sio.Server
	srv, err := sio.NewServer(sio.Options{Adapter: func(_ context.Context, n *sio.Namespace) (sio.Adapter, error) {
		if n.Name() == "/failing" {
			return nil, callingError{&srv}
		}
		return &fakeAdapter{closeErr: callingError{&srv}}, nil
	}})
	require.NoError(t, err)
	var failed, created, closed error
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, failed = srv.Namespace(context.Background(), "/failing")
		_, created = srv.Namespace(context.Background(), "/")
		closed = srv.Close()
	}()
	select {
	case <-done:
	case <-time.After(stuck):
		t.Fatal("the text of an error waits for a lock of the server")
	}
	require.ErrorContains(t, failed, "calls the server: context canceled")
	require.NoError(t, created)
	require.ErrorContains(t, closed, "close adapter: calls the server: "+sio.ErrNamespaceClosed.Error())
}
