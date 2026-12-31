package admin

import (
	"context"
	"maps"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

// slowCtx takes 3 s for each answer, the time in which an idle child is removed.
type slowCtx struct{ context.Context }

func (c slowCtx) Err() error {
	time.Sleep(3 * time.Second)
	return c.Context.Err()
}

func (c slowCtx) Done() <-chan struct{} {
	time.Sleep(3 * time.Second)
	return c.Context.Done()
}

// TestRemovedTarget: a child that is removed while a command looks for its namespace is not created
// again. It would be an ordinary namespace then, without the middleware that the rule gives it.
func TestRemovedTarget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, a, _ := start(t, socketio.Options{}, Options{DisableAuth: true, Mode: ModeDevelopment, AllowCommands: true})
		if err := srv.NamespaceFunc(socketio.DynamicNamespace{
			Pattern: "room", Idle: time.Second,
			Match: func(_ context.Context, name string, _ socketio.Handshake) bool { return name == "/room/1" },
		}); err != nil {
			t.Fatal(err)
		}
		registered := func() bool {
			return slices.ContainsFunc(srv.Namespaces(), func(n socketio.NamespaceInfo) bool { return n.Name == "/room/1" })
		}
		app := serve(t, srv).connect(t)
		app.send("0/room/1,")
		app.send("1/room/1,")
		if !registered() {
			t.Fatal("the child is not registered when the command arrives")
		}
		// target uses the context behind its first look at the namespaces.
		nsp, ignored := a.target(slowCtx{context.Background()}, command{name: commandJoin, target: "/room/1"})
		if nsp != nil || ignored != ignoredNamespace {
			t.Errorf("target = %v, %q, want no namespace and %q", nsp, ignored, ignoredNamespace)
		}
		synctest.Wait()
		if registered() {
			t.Error("the command has created the namespace")
		}
	})
}

// TestDynamicNamespaces: the views of the UI are right while the children of a rule come and go, and a
// command to a child that was removed creates none.
func TestDynamicNamespaces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, _, log := start(t, socketio.Options{}, Options{DisableAuth: true, Mode: ModeDevelopment, AllowCommands: true})
		if err := srv.NamespaceFunc(socketio.DynamicNamespace{
			Pattern: "room", Idle: time.Second,
			Match: func(_ context.Context, name string, _ socketio.Handshake) bool { return name == "/room/1" },
		}); err != nil {
			t.Fatal(err)
		}
		registered := func() bool {
			return slices.ContainsFunc(srv.Namespaces(), func(n socketio.NamespaceInfo) bool { return n.Name == "/room/1" })
		}
		n := serve(t, srv)
		admin := n.admin(t)
		app := n.connect(t)
		for round := range 3 {
			app.send("0/room/1,")
			admin.shows(srv)
			if len(admin.sockets) != 2 {
				t.Errorf("round %d: %d sockets in the UI, want the admin and the client", round, len(admin.sockets))
			}
			app.send("1/room/1,")
			time.Sleep(2 * time.Second)
			synctest.Wait()
			if registered() {
				t.Fatal("the child is still registered")
			}
			admin.shows(srv)
			late := n.admin(t) // synchronizes after the removal
			late.shows(srv)
			late.app.close()
			synctest.Wait()
			admin.shows(srv)
		}

		log.take()
		join := `2/admin,["join","/room/1","red"]`
		admin.app.send(join)
		if registered() {
			t.Error("the command has created the namespace")
		}
		equal(t, log.take(), []string{"DEBUG admin: command ignored sid command=join reason=unknown namespace"})

		app.send("0/room/1,")
		admin.app.send(join)
		admin.shows(srv)
		joined := func(s *uiSocket) bool { return s.Namespace == "/room/1" && slices.Contains(s.Rooms, "red") }
		if !slices.ContainsFunc(slices.Collect(maps.Values(admin.sockets)), joined) {
			t.Error("the socket of the child is not in the room")
		}
		app.send("1/room/1,")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if !registered() {
			t.Error("the child that a command has used was removed")
		}
		admin.shows(srv)
	})
}
