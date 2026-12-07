// Command server serves the WebAssembly example: the page, the js/wasm build of ../client
// and its Socket.IO endpoint, all on one origin.
package main

import (
	"context"
	_ "embed"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	socketio "github.com/sshaplygin/go-socket.io"
)

//go:embed index.html
var page []byte

func main() {
	addr := flag.String("addr", "127.0.0.1:8000", "HTTP listen address")
	dir := flag.String("dir", ".", "directory that holds main.wasm and wasm_exec.js")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *addr, *dir); err != nil {
		panic(err)
	}
}

func run(ctx context.Context, addr, dir string) error {
	for _, name := range []string{"main.wasm", "wasm_exec.js"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			return fmt.Errorf("%w; build the client first, as the examples README describes", err)
		}
	}
	server, handler := newHandler(dir)
	return serve(ctx, server, &http.Server{Addr: addr, Handler: handler})
}

// newHandler serves index.html at /, main.wasm and wasm_exec.js from dir, and Socket.IO
// at /socket.io/. The browser compiles main.wasm with WebAssembly.instantiateStreaming,
// which requires the Content-Type application/wasm.
func newHandler(dir string) (*socketio.Server, http.Handler) {
	server := socketio.NewServer()
	server.OnConnect("/", func(socketio.Conn) error { return nil })
	server.OnEvent("/", "echo", func(_ socketio.Conn, value string) string { return value })

	mux := http.NewServeMux()
	mux.Handle("/socket.io/", server)
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(page)
	})
	for name, contentType := range map[string]string{
		"main.wasm":    "application/wasm",
		"wasm_exec.js": "text/javascript; charset=utf-8",
	} {
		mux.HandleFunc("GET /"+name, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", contentType)
			http.ServeFile(w, r, filepath.Join(dir, name))
		})
	}
	return server, mux
}
