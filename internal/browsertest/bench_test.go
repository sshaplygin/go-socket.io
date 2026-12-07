//go:build js && wasm

package browsertest

import (
	"os"
	"testing"
	"time"

	"github.com/sshaplygin/go-socket.io/client"
	"github.com/sshaplygin/go-socket.io/engineio/transport"
	"github.com/sshaplygin/go-socket.io/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/engineio/transport/websocket"
)

// BenchmarkBrowserConnect measures the time from Connect to the CONNECT of the root
// namespace in the browser, over polling only and over websocket only. Client creation,
// Close and the wait for the closed client's goroutines to end run outside the timer, so
// the close of one client does not overlap the next Connect.
func BenchmarkBrowserConnect(b *testing.B) {
	for _, bc := range []struct {
		name      string
		transport transport.Transport
	}{{"polling", polling.Default}, {"websocket", websocket.Default}} {
		b.Run(bc.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				cl, err := client.New(os.Getenv("SOCKETIO_BROWSER_URL"),
					client.WithTransports(bc.transport), client.WithReconnection(false))
				if err != nil {
					b.Fatal(err)
				}
				connected := make(chan struct{}, 1)
				cl.OnConnect(func(client.Conn) error { connected <- struct{}{}; return nil })
				b.StartTimer()
				if err := cl.Connect(); err != nil {
					b.Fatal(err)
				}
				// A stopped timer leaves no JavaScript timeout behind when the program exits.
				timeout := time.NewTimer(5 * time.Second)
				select {
				case <-connected:
				case <-timeout.C:
					b.Fatal("timeout: CONNECT")
				}
				b.StopTimer()
				timeout.Stop()
				if err := cl.Close(); err != nil {
					b.Fatal(err)
				}
				awaitNoLibraryGoroutines(b, 5*time.Second)
				b.StartTimer()
			}
		})
	}
}
