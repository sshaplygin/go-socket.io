package main

import (
	"bufio"
	"context"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"
)

// TestGradualMigration connects socket.io-client 2.5.0 and 4 to one server, each over polling, over
// websocket and with the upgrade. testdata/clients.mjs has the checks: the acknowledgement comes from the
// server of the client's version, each message arrives once, the counts are those of both servers, and the
// shutdown disconnects every client.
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
