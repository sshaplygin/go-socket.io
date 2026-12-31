package admin_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"testing"

	"golang.org/x/crypto/bcrypt"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	admin "github.com/sshaplygin/go-socket.io/v2/contrib/admin/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// newServer is the function of README.md, with a UI on another origin.
func newServer(ctx context.Context, hash []byte) (*socketio.Server, *admin.Admin, error) {
	origin := func(r *http.Request) bool {
		o := r.Header.Get("Origin")
		return o == "" || o == "https://app.example.com" || o == "https://admin.socket.io"
	}
	opts := socketio.Options{Logger: slog.New(slog.DiscardHandler)}
	opts.Engine.Transports = []transport.Transport{
		&polling.Transport{CheckOrigin: origin},
		&websocket.Transport{CheckOrigin: origin},
	}
	login, err := admin.BasicAuth("admin", hash)
	if err != nil {
		return nil, nil, err
	}
	opts, instrumentation, err := admin.Instrument(opts, admin.Options{Authenticate: login})
	if err != nil {
		return nil, nil, err
	}
	srv, err := socketio.NewServer(opts)
	if err != nil {
		return nil, nil, errors.Join(err, instrumentation.Close())
	}
	if err := instrumentation.Start(ctx, srv); err != nil {
		return nil, nil, errors.Join(err, srv.Close(), instrumentation.Close())
	}
	return srv, instrumentation, nil
}

func Example() {
	hash, err := bcrypt.GenerateFromPassword([]byte("changeit"), bcrypt.MinCost)
	if err != nil {
		panic(err)
	}
	srv, instrumentation, err := newServer(context.Background(), hash)
	if err != nil {
		panic(err)
	}
	fmt.Println(srv.Namespaces())
	if err := errors.Join(srv.Shutdown(context.Background()), instrumentation.Close()); err != nil {
		panic(err)
	}
	// Output: [{/admin 0}]
}

// TestNewServerAgain: what newServer has started ends with its error, the default ServerID included.
func TestNewServerAgain(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte("changeit"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := newServer(ended, hash); !errors.Is(err, context.Canceled) {
		t.Fatalf("with an ended context: %v", err)
	}
	srv, instrumentation, err := newServer(context.Background(), hash)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(srv.Close(), instrumentation.Close()); err != nil {
		t.Error(err)
	}
}
