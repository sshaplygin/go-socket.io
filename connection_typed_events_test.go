package socketio

import (
	"context"
	"errors"
	"fmt"
	eventImpl "github.com/sshaplygin/go-socket.io/internal/event"
	"github.com/stretchr/testify/require"
	"sync"
	"testing"
	"time"
)

func typedRegister(t *testing.T, p *connectionPeer, name string, ack bool, invoke func(context.Context, eventImpl.Endpoint, eventImpl.Payload) (eventImpl.Payload, error)) {
	t.Helper()
	h, _ := p.handlers.Get("")
	require.NoError(t, h.RegisterEvent(name, eventImpl.NewHandler(eventImpl.SchemaOf[int64](), ack, invoke)))
}

func TestTypedDispatchPreservesIntegerAndErrorFirstAck(t *testing.T) {
	p := startConnectionPeer(t, 'S', connectionHooks{})
	seen := make(chan int64, 4)
	typedRegister(t, p, "number", true, func(ctx context.Context, _ eventImpl.Endpoint, v eventImpl.Payload) (eventImpl.Payload, error) {
		require.NoError(t, ctx.Err())
		n, err := eventImpl.Value[int64](v)
		require.NoError(t, err)
		seen <- n
		return eventImpl.ValueOf(n), nil
	})
	p.send(t, `27["number",9223372036854775807]`)
	require.Equal(t, "37[null,9223372036854775807]\n", recv(t, p.fc.out, "typed ACK"))
	require.Equal(t, int64(9223372036854775807), recv(t, seen, "typed int64"))
	p.send(t, `28["number",1,2]`)
	require.Contains(t, recv(t, p.fc.out, "invalid payload ACK"), `"code":"invalid_payload"`)
	require.ErrorIs(t, recv(t, p.errs, "invalid payload report").err, eventImpl.ErrInvalidPayload)
	p.send(t, `29["number",2]`)
	require.Equal(t, "39[null,2]\n", recv(t, p.fc.out, "connection still alive"))
	recv(t, seen, "next typed value")
	typedRegister(t, p, "failure", true, func(context.Context, eventImpl.Endpoint, eventImpl.Payload) (eventImpl.Payload, error) {
		return eventImpl.Payload{}, &eventImpl.RemoteError{Code: "denied", Message: "no"}
	})
	p.send(t, `23["failure",1]`)
	require.Equal(t, "33[{\"code\":\"denied\",\"message\":\"no\"}]\n", recv(t, p.fc.out, "error ACK"))
	recv(t, p.errs, "application error")
	typedRegister(t, p, "panic", true, func(context.Context, eventImpl.Endpoint, eventImpl.Payload) (eventImpl.Payload, error) { panic("boom") })
	p.send(t, `24["panic",1]`)
	require.Contains(t, recv(t, p.fc.out, "panic ACK"), `"handler_panic"`)
	recv(t, p.errs, "panic report")
}

func TestTypedOrdinaryErrorReportsWithoutAckOrClose(t *testing.T) {
	p := startConnectionPeer(t, 'S', connectionHooks{events: map[string]interface{}{"barrier": func(c Conn) { c.Emit("barrier") }}})
	typedRegister(t, p, "event", false, func(context.Context, eventImpl.Endpoint, eventImpl.Payload) (eventImpl.Payload, error) {
		return eventImpl.Payload{}, errors.New("application error")
	})
	p.send(t, `21["event",1]`)
	require.ErrorContains(t, recv(t, p.errs, "typed application error").err, "application error")
	p.send(t, `2["barrier"]`)
	require.Equal(t, "2[\"barrier\"]\n", recv(t, p.fc.out, "no ordinary return ACK"))
}

func TestTypedCheckedAdmissionAndLifetime(t *testing.T) {
	p := startConnectionPeer(t, 'S', connectionHooks{})
	nc := p.nc.(*namespaceConn)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, nc.SendEvent(ctx, "canceled", eventImpl.ValueOf(1)), context.Canceled)
	require.Error(t, nc.SendEvent(context.Background(), "bad", eventImpl.ValueOf(make(chan int))))
	require.ErrorIs(t, nc.SendEvent(context.Background(), "disconnect", eventImpl.ValueOf(1)), eventImpl.ErrInvalidEventName)
	require.ErrorIs(t, nc.SendEvent(context.Background(), "invalid", eventImpl.Payload{}), eventImpl.ErrInvalidPayload)
	require.NoError(t, nc.SendEvent(context.Background(), "number", eventImpl.ValueOf(uint64(18446744073709551615))))
	require.Equal(t, "2[\"number\",18446744073709551615]\n", recv(t, p.fc.out, "typed send"))
	nc.Disconnect()
	require.ErrorIs(t, nc.lifetime.Err(), context.Canceled)
	require.ErrorIs(t, nc.SendEvent(context.Background(), "closed", eventImpl.ValueOf(1)), eventImpl.ErrSocketClosed)
}

// expiringContext is a caller context whose deadline the test reaches, not a
// clock: after expire, Done is closed and Err returns context.DeadlineExceeded.
type expiringContext struct {
	context.Context
	done chan struct{}
	once sync.Once
}

func newExpiringContext() *expiringContext {
	return &expiringContext{Context: context.Background(), done: make(chan struct{})}
}

func (c *expiringContext) Done() <-chan struct{} { return c.done }

func (c *expiringContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

func (c *expiringContext) expire() { c.once.Do(func() { close(c.done) }) }

func TestTypedRequestAckCompletionCancellationAndDisconnect(t *testing.T) {
	for _, mode := range []string{"success", "remote error", "malformed", "canceled", "deadline", "disconnect"} {
		t.Run(mode, func(t *testing.T) {
			p := startConnectionPeer(t, 'S', connectionHooks{})
			nc := p.nc.(*namespaceConn)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			// A deadline reached before admission sends nothing; this one is
			// reached only after the request packet is observed.
			deadline := newExpiringContext()
			if mode == "deadline" {
				ctx = deadline
			}
			done := make(chan typedResult, 1)
			go func() {
				v, err := nc.RequestAck(ctx, "question", eventImpl.ValueOf(1), eventImpl.SchemaOf[int64]())
				done <- typedResult{v, err}
			}()
			packet := recv(t, p.fc.out, "typed request")
			require.Equal(t, "21[\"question\",1]\n", packet)
			switch mode {
			case "success":
				p.send(t, `31[null,9223372036854775807]`)
			case "remote error":
				p.send(t, `31[{"code":"denied","message":"no"}]`)
			case "malformed":
				p.send(t, `31[null,"wrong"]`)
			case "canceled":
				cancel()
			case "deadline":
				deadline.expire()
			case "disconnect":
				nc.Disconnect()
			}
			result := recv(t, done, "typed completion")
			switch mode {
			case "success":
				n, err := eventImpl.Value[int64](result.payload)
				require.NoError(t, err)
				require.Equal(t, int64(9223372036854775807), n)
				require.NoError(t, result.err)
			case "remote error":
				var remote *eventImpl.RemoteError
				require.ErrorAs(t, result.err, &remote)
				require.Equal(t, "denied", remote.Code)
			case "malformed":
				require.ErrorIs(t, result.err, eventImpl.ErrInvalidAck)
			case "canceled":
				require.ErrorIs(t, result.err, context.Canceled)
			case "deadline":
				require.ErrorIs(t, result.err, context.DeadlineExceeded)
			case "disconnect":
				require.ErrorIs(t, result.err, eventImpl.ErrSocketClosed)
			}
			require.Zero(t, ackEntries(nc))
			if mode != "disconnect" {
				p.send(t, `31[null,99]`)
				require.False(t, isDone(p.conn().closing))
			}
		})
	}
}

// RequestAck starts its acknowledgement bound before admission. An attempt
// delayed past the bound returns ErrAckTimeout without an ACK ID or a packet;
// the test repeats such attempts until the bound ends an admitted request.
func TestTypedRequestAckTimeoutRemovesAdmittedEntry(t *testing.T) {
	p := startConnectionPeer(t, 'S', connectionHooks{})
	nc := p.nc.(*namespaceConn)
	nc.ackTimeout = 20 * time.Millisecond
	for attempt := 0; attempt < 50; attempt++ {
		_, err := nc.RequestAck(context.Background(), "question", eventImpl.ValueOf(1), eventImpl.SchemaOf[int64]())
		require.ErrorIs(t, err, eventImpl.ErrAckTimeout)
		require.Zero(t, ackEntries(nc))
		if id := nc.id.Load(); id != 0 {
			require.Equal(t, fmt.Sprintf("2%d[\"question\",1]\n", id), recv(t, p.fc.out, "typed request"))
			p.send(t, fmt.Sprintf("3%d[null,99]", id))
			require.False(t, isDone(p.conn().closing))
			return
		}
	}
	t.Fatal("no request was admitted before its acknowledgement bound")
}

type reentrantTypedValue struct{ send func() }

func (v reentrantTypedValue) MarshalJSON() ([]byte, error) {
	v.send()
	return []byte(`"prepared"`), nil
}

func TestTypedPreparationRunsOutsideQueueLocks(t *testing.T) {
	p := startConnectionPeer(t, 'S', connectionHooks{})
	nc := p.nc.(*namespaceConn)
	value := reentrantTypedValue{send: func() { nc.Emit("reentrant") }}
	require.NoError(t, nc.SendEvent(context.Background(), "outer", eventImpl.ValueOf(value)))
	require.Contains(t, recv(t, p.fc.out, "reentrant emit"), "reentrant")
	require.Contains(t, recv(t, p.fc.out, "prepared emit"), "prepared")
}

func TestTypedAdmissionFailureRetainsWinnerAndNoAckEntry(t *testing.T) {
	p := startConnectionPeer(t, 'S', connectionHooks{})
	nc := p.nc.(*namespaceConn)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, ackContextError(ctx, ctx, eventImpl.ErrSocketClosed), eventImpl.ErrSocketClosed)
	remote := &eventImpl.RemoteError{Code: "won", Message: "reply"}
	require.Same(t, remote, ackContextError(ctx, ctx, remote))
	_, err := nc.RequestAck(context.Background(), "bad", eventImpl.ValueOf(make(chan int)), eventImpl.SchemaOf[int]())
	require.Error(t, err)
	require.Zero(t, ackEntries(nc))
	require.Zero(t, nc.id.Load())
	p.fc.hold.Store(true)
	nc.Emit("inflight")
	recv(t, p.fc.held, "blocked writer")
	for i := 0; i < defaultWriteBufferSize; i++ {
		nc.Emit("queued")
	}
	_, err = nc.RequestAck(context.Background(), "full", eventImpl.ValueOf(1), eventImpl.SchemaOf[int]())
	require.ErrorIs(t, err, ErrWriteBufferFull)
	require.Zero(t, ackEntries(nc))
	require.Zero(t, nc.id.Load())
}

func TestTypedLifetimeEndsBeforeNamespaceDisconnectCallback(t *testing.T) {
	var observed context.Context
	callback := make(chan error, 1)
	p := startConnectionPeer(t, 'S', connectionHooks{disconnect: func(Conn) { callback <- observed.Err() }})
	observed = p.nc.(*namespaceConn).lifetime
	p.nc.Disconnect()
	require.ErrorIs(t, recv(t, callback, "canceled before callback"), context.Canceled)
}

func TestTypedAckCancellationCompletionRaceRemovesEveryPendingEntry(t *testing.T) {
	for i := 0; i < 25; i++ {
		p := startConnectionPeer(t, 'S', connectionHooks{})
		nc := p.nc.(*namespaceConn)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan typedResult, 1)
		go func() {
			value, err := nc.RequestAck(ctx, "race", eventImpl.ValueOf(1), eventImpl.SchemaOf[int]())
			done <- typedResult{value, err}
		}()
		require.Equal(t, "21[\"race\",1]\n", recv(t, p.fc.out, "request"))
		gate := make(chan struct{})
		sent := make(chan struct{})
		go func() { <-gate; cancel() }()
		go func() { <-gate; p.fc.reads <- `31[null,2]`; close(sent) }()
		close(gate)
		result := recv(t, done, "race completion")
		recv(t, sent, "ACK consumed")
		if result.err != nil {
			require.ErrorIs(t, result.err, context.Canceled)
		} else {
			value, err := eventImpl.Value[int](result.payload)
			require.NoError(t, err)
			require.Equal(t, 2, value)
		}
		require.Zero(t, ackEntries(nc))
		cancel()
	}
}

func TestTypedMiddlewareRejectionSuppressesHandlerAndAck(t *testing.T) {
	p := startConnectionPeer(t, 'S', connectionHooks{events: map[string]interface{}{"barrier": func(c Conn) { c.Emit("barrier") }}})
	called := make(chan struct{}, 1)
	typedRegister(t, p, "rejected", true, func(context.Context, eventImpl.Endpoint, eventImpl.Payload) (eventImpl.Payload, error) {
		called <- struct{}{}
		return eventImpl.ValueOf(1), nil
	})
	p.nc.Use(func(name string, args []interface{}) error {
		if name == "rejected" {
			require.Equal(t, []interface{}{int64(1)}, args)
			return errors.New("middleware rejected")
		}
		return nil
	})
	p.send(t, `21["rejected",1]`)
	require.Equal(t, "4\"middleware rejected\"\n", recv(t, p.fc.out, "middleware ERROR"))
	p.send(t, `2["barrier"]`)
	require.Equal(t, "2[\"barrier\"]\n", recv(t, p.fc.out, "no rejected ACK"))
	require.Empty(t, called)
	require.Empty(t, p.errs)
}

type typedEngineCloseConn struct {
	*fakeConn
	stopped chan struct{}
}

func (c *typedEngineCloseConn) Done() <-chan struct{} { return c.stopped }

func TestEngineCloseCancelsBlockedTypedHandlerAndRequests(t *testing.T) {
	p := newConnectionPeer(t, 'S', connectionHooks{})
	entered, returned := make(chan struct{}), make(chan struct{})
	typedRegister(t, p, "wait", false, func(ctx context.Context, _ eventImpl.Endpoint, _ eventImpl.Payload) (eventImpl.Payload, error) {
		close(entered)
		<-ctx.Done()
		close(returned)
		return eventImpl.Payload{}, ctx.Err()
	})
	engine := &typedEngineCloseConn{fakeConn: p.fc, stopped: make(chan struct{})}
	p.serveConn(engine)
	p.nc = recv(t, p.conns, "root")
	require.Equal(t, "0", recv(t, p.fc.out, "CONNECT"))
	closeAtEnd(t, p.fc, (p.connection).done)
	defer p.nc.(*namespaceConn).cancelLifetime()
	done := make(chan typedResult, 1)
	go func() {
		v, err := p.nc.(*namespaceConn).RequestAck(context.Background(), "question", eventImpl.ValueOf(1), eventImpl.SchemaOf[int]())
		done <- typedResult{v, err}
	}()
	recv(t, p.fc.out, "pending request")
	p.send(t, `2["wait",1]`)
	recv(t, entered, "handler waiting on lifetime")
	close(engine.stopped)
	recv(t, returned, "engine close unblocked typed handler")
	require.ErrorIs(t, recv(t, done, "request canceled independently").err, eventImpl.ErrSocketClosed)
	require.Zero(t, ackEntries(p.nc))
}

func TestEngineClosedBeforeAdmissionCancelsEveryLaterNamespace(t *testing.T) {
	p := newConnectionPeer(t, 'S', connectionHooks{}, "/chat")
	engine := &typedEngineCloseConn{fakeConn: p.fc, stopped: make(chan struct{})}
	close(engine.stopped)
	p.serveConn(engine)
	p.nc = recv(t, p.conns, "root")
	recv(t, p.fc.out, "CONNECT")
	closeAtEnd(t, p.fc, (p.connection).done)
	require.ErrorIs(t, p.nc.(*namespaceConn).lifetime.Err(), context.Canceled)
	chat := p.join(t, "/chat").(*namespaceConn)
	require.ErrorIs(t, chat.lifetime.Err(), context.Canceled)
	require.ErrorIs(t, chat.SendEvent(context.Background(), "closed", eventImpl.ValueOf(1)), eventImpl.ErrSocketClosed)
}

func TestEngineObserverEndsWithSocketConnection(t *testing.T) {
	p := newConnectionPeer(t, 'S', connectionHooks{})
	engine := &typedEngineCloseConn{fakeConn: p.fc, stopped: make(chan struct{})}
	p.serveConn(engine)
	p.nc = recv(t, p.conns, "root")
	recv(t, p.fc.out, "CONNECT")
	closeAtEnd(t, p.fc, (p.connection).done)
	require.NoError(t, p.nc.Close())
	recv(t, p.connection.done, "socket connection completion")
	p.connection.Wait()
	require.True(t, isDone(p.connection.engineObserverDone))
	require.False(t, isDone(engine.stopped), "observer must not require engine capability signal to end")
}

func TestTypedAdmissionChecksEngineSignalBeforeObserverRuns(t *testing.T) {
	p := startConnectionPeer(t, 'S', connectionHooks{})
	// Model the closed signal while the observer is still waiting for its turn.
	signal := make(chan struct{})
	close(signal)
	p.connection.engineDone = signal
	nc := p.nc.(*namespaceConn)
	require.NoError(t, nc.lifetime.Err())
	require.ErrorIs(t, nc.SendEvent(context.Background(), "closed", eventImpl.ValueOf(1)), eventImpl.ErrSocketClosed)
	_, err := nc.RequestAck(context.Background(), "closed", eventImpl.ValueOf(1), eventImpl.SchemaOf[int]())
	require.ErrorIs(t, err, eventImpl.ErrSocketClosed)
	require.Zero(t, ackEntries(nc))
	require.Zero(t, nc.id.Load())
}
