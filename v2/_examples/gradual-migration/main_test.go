package main

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"
	"time"
)

// TestByProtocol: the v2 server gets the requests with EIO=4 and the v1 server all others, as it does not
// check EIO.
func TestByProtocol(t *testing.T) {
	status := func(code int) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) })
	}
	const v1, v2 = 201, 202
	h := byProtocol(status(v1), status(v2))
	for query, want := range map[string]int{
		"?EIO=4&transport=polling": v2, "?transport=websocket&EIO=4&sid=a": v2,
		"?EIO=3&transport=polling": v1, "?transport=polling": v1, "": v1, "?EIO=": v1, "?EIO=2": v1, "?EIO=5": v1, "?EIO=40": v1,
	} {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(method, "/socket.io/"+query, nil))
			if w.Code != want {
				t.Errorf("%s %q: server %d, want %d", method, query, w.Code, want)
			}
		}
	}
}

// TestGradualMigration connects socket.io-client 2.5.0 and 4 to one server, each over polling, over
// websocket and with the upgrade. testdata/clients.mjs has the checks: the acknowledgement comes from the
// server of the client's version, each message arrives once, the counts are those of both servers, and the
// shutdown disconnects every client, after a client over polling has fetched what is queued for it.
func TestGradualMigration(t *testing.T) {
	if _, err := os.Stat("../node_modules"); err != nil {
		t.Fatalf("run make examples-deps in v2/: %v", err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	served := make(chan error, 1)
	go func() { served <- serve(ctx, l) }()

	// The deadline is only how long a failed test waits.
	deadline, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	clients := exec.CommandContext(deadline, "node", "testdata/clients.mjs", "http://"+l.Addr().String())
	clients.Stderr = t.Output()
	out, err := clients.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := clients.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(out)
	for lines.Scan() {
		t.Log(lines.Text())
		if lines.Text() == "waiting for the shutdown" {
			stop()
		}
	}
	if err := clients.Wait(); err != nil {
		t.Errorf("clients: %v", err)
	}
	stop()
	if err := <-served; err != nil {
		t.Errorf("serve: %v", err)
	}
}
