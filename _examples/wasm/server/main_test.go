package main

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The server serves the embedded page and the two build outputs from its directory, each
// with the content type that the browser requires.
func TestServesPageAndBuild(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{"main.wasm": "\x00asm stub", "wasm_exec.js": "// stub"}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	server, handler := newHandler(dir)
	t.Cleanup(func() { _ = server.Close() })
	ts := httptest.NewServer(handler)
	t.Cleanup(ts.Close)

	for _, tc := range []struct{ path, contentType, body string }{
		{"/", "text/html; charset=utf-8", string(page)},
		{"/main.wasm", "application/wasm", files["main.wasm"]},
		{"/wasm_exec.js", "text/javascript; charset=utf-8", files["wasm_exec.js"]},
	} {
		resp, err := http.Get(ts.URL + tc.path)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != tc.contentType || string(body) != tc.body {
			t.Errorf("GET %s: %d %q %q; want 200 %q %q", tc.path, resp.StatusCode,
				resp.Header.Get("Content-Type"), body, tc.contentType, tc.body)
		}
	}
}

// The server does not start without the build outputs.
func TestRunRequiresBuild(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.wasm"), []byte("wasm"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := run(context.Background(), "127.0.0.1:0", dir)
	if !errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), "wasm_exec.js") {
		t.Fatalf("run without wasm_exec.js: %v", err)
	}
}
