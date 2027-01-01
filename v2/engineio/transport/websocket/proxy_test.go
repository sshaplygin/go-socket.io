package websocket

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The end of ctx ends the TCP connect to a proxy, the lookup of its name included: DialContext returns
// once that has ended. Not parallel: it sets net.DefaultResolver.
func TestDialContextProxyConnect(t *testing.T) {
	was := net.DefaultResolver
	t.Cleanup(func() { net.DefaultResolver = was })
	begun, release := make(chan struct{}, 16), make(chan struct{})
	defer close(release)
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		begun <- struct{}{}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
			return nil, net.ErrClosed
		}
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	proxied := &Transport{Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: "proxy.invalid:1"})}
	ended := make(chan error, 1)
	go func() {
		_, err := proxied.DialContext(ctx, &url.URL{Scheme: "http", Host: "host.invalid"}, nil)
		ended <- err
	}()
	limit := time.After(10 * time.Second)
	select {
	case <-begun:
	case <-limit:
		t.Fatal("no lookup")
	}
	cancel()
	select {
	case err := <-ended:
		require.Error(t, err)
	case <-limit:
		t.Fatal("the connect goes on")
	}
}
