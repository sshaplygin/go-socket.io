package migrate

import (
	"bufio"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestProgramAnswersAsV1 builds and starts the rewritten program and compares its packets with
// what a client of v1 gets: the acknowledgements of untyped handlers, the answer to an event that
// OnConnect sends and the rejection of a CONNECT. The texts of two failures are those of v2.
func TestProgramAnswersAsV1(t *testing.T) {
	dir := v2Project(t)
	name := filepath.Join(t.TempDir(), "program.exe")
	command(t, dir, 0, "go", "build", "-o", name, "./program")
	program := exec.Command(name)
	program.Stderr = os.Stderr
	out, err := program.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := program.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = program.Process.Kill()
		_ = program.Wait() // it was killed
	})
	address, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}

	url := "http://" + strings.TrimSpace(address) + "/socket.io/?EIO=4&transport=polling"
	first := open(t, url)
	first.exchange("40", `420["ask",{"name":"a"}]`)
	first.exchange(`430["yes"]`, `42["answered","yes"]`)
	for _, c := range [][2]string{
		{`421["value",{"name":"n"}]`, `431["n"]`},
		{`421["value",{"name":5}]`, `431[{"code":"invalid_payload","message":"invalid payload"}]`},
		{`421["none",{"name":"n"}]`, `431[]`},
		{`421["empty"]`, `431["/"]`},
		{`421["empty","extra"]`, `431["/"]`},
		{`421["two",1,2]`, `431[2,1]`},
		{`421["opaque",{"deep":[1,"a",null]}]`, `431[{"deep":[1,"a",null]}]`},
		{`421["fail",false]`, `431[null]`},
		{`421["fail",true]`, `431[{"code":"internal_error","message":"internal error"}]`},
	} {
		first.exchange(c[0], c[1])
	}
	first.exchange(`42["wire","a"]`, `42["wired","a","AQ==",{"name":"a"}]`)
	first.exchange("40/closed,", `44/closed,{"message":"not today"}`)

	first.exchange(`421["join","room"]`, `42["all","welcome"]`, `431[1]`)
	second := open(t, url)
	second.exchange("40", `421["ask",{"name":"a"}]`)
	second.exchange(`421["join","room"]`, `42["all","welcome"]`, `431[2]`)
	first.exchange("", `42["joined","room",2]`, `42["all","welcome"]`)
	second.send("41")
	first.exchange("", `42["left","client namespace disconnect"]`)
}

// A peer is an Engine.IO client over polling.
type peer struct {
	t       *testing.T
	url     string
	packets []string // that arrived and that no exchange has taken
	pings   int
}

var pollClient = &http.Client{Timeout: 30 * time.Second}

func open(t *testing.T, url string) *peer {
	t.Helper()
	p := &peer{t: t, url: url}
	p.poll()
	_, rest, ok := strings.Cut(p.packets[0], `"sid":"`)
	if !ok {
		t.Fatalf("no handshake: %q", p.packets)
	}
	sid, _, _ := strings.Cut(rest, `"`)
	p.url, p.packets = url+"&sid="+sid, nil
	return p
}

func (p *peer) request(method, body string) string {
	p.t.Helper()
	request, err := http.NewRequest(method, p.url, strings.NewReader(body))
	if err != nil {
		p.t.Fatal(err)
	}
	response, err := pollClient.Do(request)
	if err != nil {
		p.t.Fatal(err)
	}
	data, err := io.ReadAll(response.Body)
	_ = response.Body.Close() // the body was read
	if err != nil || response.StatusCode != http.StatusOK {
		p.t.Fatalf("%s %q: %s %q, %v", method, body, response.Status, data, err)
	}
	return string(data)
}

func (p *peer) send(packet string) {
	p.t.Helper()
	p.request(http.MethodPost, packet)
}

func (p *peer) poll() {
	p.t.Helper()
	for _, packet := range strings.Split(p.request(http.MethodGet, ""), "\x1e") {
		if packet == "2" {
			p.pings++
			p.send("3")
			continue
		}
		p.packets = append(p.packets, packet)
	}
}

// exchange sends a packet, unless it is empty, and waits for the ones that have to arrive. It fails
// at the second ping, one ping interval after a first one without them.
func (p *peer) exchange(packet string, want ...string) {
	p.t.Helper()
	if packet != "" {
		p.send(packet)
	}
	p.pings = 0
	for _, w := range want {
		for slices.Index(p.packets, w) < 0 {
			if prefix := w[:3]; strings.HasPrefix(w, "43") {
				if i := slices.IndexFunc(p.packets, func(got string) bool { return strings.HasPrefix(got, prefix) }); i >= 0 {
					p.t.Fatalf("the answer to %s is %s, not %s", packet, p.packets[i], w)
				}
			}
			if p.pings > 1 {
				p.t.Fatalf("no %s after %q; other packets: %q", w, packet, p.packets)
			}
			p.poll()
		}
		i := slices.Index(p.packets, w)
		p.packets = slices.Delete(p.packets, i, i+1)
	}
}
