package engineio_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

// waitStep is what the client of a pongWaitCase does at a time.
type waitStep struct {
	at   time.Duration // from the ping timer of the first PING
	text string        // packets, several of them separated as in a polling body; or probe, upgrade or wrong
	end  time.Duration // when positive, only the first two bytes are sent at `at` and the rest then
}

const (
	probe   = "probe"
	upgrade = "upgrade" // UPGRADE on the connection of the probe; the client goes on there
	wrong   = "wrong"   // a message instead of UPGRADE, which ends the upgrade
)

// pongWaitCase is a session whose clock starts when the server is to send the first PING.
type pongWaitCase struct {
	name     string
	steps    []waitStep
	first    time.Duration   // when the client gets the first PING
	pings    []time.Duration // of the PINGs after the first one
	closed   time.Duration
	or       time.Duration // when positive, the session can end then instead of at closed
	reason   string        // "ping timeout" when empty
	interval time.Duration // 300 ms when zero
	noPoll   bool          // polling: the client does not poll after the handshake
	init     time.Duration // polling: how long ConnInitor runs, before OPEN
}

const ms = time.Millisecond

// pongWaitCases have the PingTimeout of 400 ms. Unless a case says so, engine.io 6.6.13 with the same
// options and the same raw client, which has no timer of its own, was measured to end the session at
// the same time and to send its PINGs then.
var pongWaitCases = []pongWaitCase{
	{name: "silence", closed: 400 * ms},
	{name: "PONG", steps: []waitStep{{at: 100 * ms, text: "3"}}, pings: []time.Duration{400 * ms}, closed: 800 * ms},
	{name: "message, late PONG", steps: []waitStep{{at: 300 * ms, text: "4a"}, {at: 500 * ms, text: "3"}},
		pings: []time.Duration{800 * ms}, closed: 1200 * ms},
	{name: "message, silence", steps: []waitStep{{at: 300 * ms, text: "4a"}}, closed: 700 * ms},
	{name: "two messages, silence", steps: []waitStep{{at: 200 * ms, text: "4a"}, {at: 500 * ms, text: "4b"}},
		closed: 600 * ms},
	{name: "two messages, PONG in time for the second only", closed: 600 * ms,
		steps: []waitStep{{at: 200 * ms, text: "4a"}, {at: 500 * ms, text: "4b"}, {at: 700 * ms, text: "3"}}},
	{name: "message after the timeout", steps: []waitStep{{at: 500 * ms, text: "4a"}}, closed: 400 * ms},
	// The timeout and the message come at the same moment, in either order; the Node server is not measured.
	{name: "message at the timeout", steps: []waitStep{{at: 400 * ms, text: "4a"}}, closed: 400 * ms, or: 800 * ms},
	{name: "message before the PING", steps: []waitStep{{at: -50 * ms, text: "4a"}}, closed: 400 * ms},
	{name: "message before the PING and one after it", closed: 700 * ms,
		steps: []waitStep{{at: -50 * ms, text: "4a"}, {at: 300 * ms, text: "4b"}}},
	{name: "message that ends in time", steps: []waitStep{{at: 100 * ms, text: "4abcdef", end: 300 * ms}},
		closed: 700 * ms},
	{name: "message that ends after the timeout", steps: []waitStep{{at: 100 * ms, text: "4abcdef", end: 500 * ms}},
		closed: 400 * ms},
	{name: "message that starts before the PING", steps: []waitStep{{at: -50 * ms, text: "4abcdef", end: 200 * ms}},
		closed: 600 * ms},
	{name: "message that does not end", steps: []waitStep{{at: -50 * ms, text: "4abcdef", end: 5 * time.Second}},
		closed: 400 * ms},
	{name: "NOOP", steps: []waitStep{{at: 300 * ms, text: "6"}}, closed: 700 * ms},
	{name: "OPEN", steps: []waitStep{{at: 300 * ms, text: "0"}}, closed: 700 * ms},
	{name: "UPGRADE without an upgrade", steps: []waitStep{{at: 300 * ms, text: "5"}}, closed: 700 * ms},
	{name: "binary message", steps: []waitStep{{at: 300 * ms, text: "bAAAA"}}, closed: 700 * ms},
	{name: "client PING", steps: []waitStep{{at: 300 * ms, text: "2"}}, closed: 300 * ms, reason: "transport error"},
	// The Node server ignores CLOSE on websocket, and the reason of an invalid packet is parse error there.
	{name: "CLOSE", steps: []waitStep{{at: 300 * ms, text: "1"}}, closed: 300 * ms, reason: "transport close"},
	{name: "invalid packet", steps: []waitStep{{at: 300 * ms, text: "x"}}, closed: 300 * ms, reason: "transport error"},
	{name: "message between PONG and PING", steps: []waitStep{{at: 100 * ms, text: "3"}, {at: 250 * ms, text: "4a"}},
		pings: []time.Duration{400 * ms}, closed: 800 * ms},
	{name: "message between PONG and PING, and one after the PING", pings: []time.Duration{400 * ms}, closed: 900 * ms,
		steps: []waitStep{{at: 100 * ms, text: "3"}, {at: 250 * ms, text: "4a"}, {at: 500 * ms, text: "4b"}}},
	{name: "each PING has its message", pings: []time.Duration{500 * ms}, closed: 1200 * ms,
		steps: []waitStep{{at: 100 * ms, text: "4a"}, {at: 200 * ms, text: "3"}, {at: 800 * ms, text: "4b"}}},
	// The Node server sends the next PING pingInterval after the second PONG, at 550 ms.
	{name: "second PONG", steps: []waitStep{{at: 100 * ms, text: "3"}, {at: 250 * ms, text: "3"}},
		pings: []time.Duration{400 * ms}, closed: 800 * ms},
	// The read deadline of the PING, 500 ms after it, does not end the session that the message keeps.
	{name: "interval below timeout", interval: 100 * ms, pings: []time.Duration{700 * ms}, closed: 1100 * ms,
		steps: []waitStep{{at: 300 * ms, text: "4a"}, {at: 600 * ms, text: "3"}}},
}

// pollingWaitCases are those of a polling session.
var pollingWaitCases = []pongWaitCase{
	{name: "message and PONG in one body", steps: []waitStep{{at: 300 * ms, text: "4a\x1e3"}},
		pings: []time.Duration{600 * ms}, closed: 1000 * ms},
	{name: "two messages in one body", steps: []waitStep{{at: 300 * ms, text: "4a\x1e4b"}}, closed: 700 * ms},
	{name: "slow ConnInitor, message that starts before the PING", init: 600 * ms, closed: 600 * ms,
		steps: []waitStep{{at: -50 * ms, text: "4abcdef", end: 200 * ms}}},
	// Longer than PingTimeout, and than PingInterval + PingTimeout. The Node server has no ConnInitor.
	{name: "long ConnInitor, PONG", init: 500 * ms, steps: []waitStep{{at: 100 * ms, text: "3"}},
		pings: []time.Duration{400 * ms}, closed: 800 * ms},
	{name: "longer ConnInitor, PONG", init: time.Second, steps: []waitStep{{at: 100 * ms, text: "3"}},
		pings: []time.Duration{400 * ms}, closed: 800 * ms},
	{name: "no poll, silence", noPoll: true, closed: 400 * ms},
	{name: "no poll, message", noPoll: true, steps: []waitStep{{at: 300 * ms, text: "4a"}}, closed: 700 * ms},
	// The Node server keeps the session: there each PONG ends the wait, also for a PING that the
	// client has not got.
	{name: "no poll, PONGs", noPoll: true, steps: []waitStep{{at: 200 * ms, text: "3"}, {at: 350 * ms, text: "3"}},
		closed: 400 * ms},
	// The Node server takes the PONG for the PING that waits, and so sends another one at 400 ms.
	{name: "no poll, PONG and message", noPoll: true, closed: 700 * ms,
		steps: []waitStep{{at: 100 * ms, text: "3"}, {at: 300 * ms, text: "4a"}}},
	{name: "probe only", steps: []waitStep{{at: 100 * ms, text: probe}}, closed: 400 * ms},
	{name: "upgrade that fails", steps: []waitStep{{at: 100 * ms, text: probe}, {at: 300 * ms, text: wrong}}, closed: 400 * ms},
	{name: "upgrade before the PING", interval: 600 * ms, closed: 400 * ms,
		steps: []waitStep{{at: -550 * ms, text: probe}, {at: -500 * ms, text: upgrade}}},
	{name: "upgrade, late PONG", pings: []time.Duration{800 * ms}, closed: 1200 * ms,
		steps: []waitStep{{at: 100 * ms, text: probe}, {at: 300 * ms, text: upgrade}, {at: 500 * ms, text: "3"}}},
	// The client has paused polling when the PING is due, so it gets it after UPGRADE.
	{name: "PING after the upgrade", first: 300 * ms, pings: []time.Duration{900 * ms}, closed: 1300 * ms,
		steps: []waitStep{{at: -50 * ms, text: probe}, {at: 300 * ms, text: upgrade}, {at: 600 * ms, text: "3"}}},
	{name: "upgrade, message, late PONG", pings: []time.Duration{1200 * ms}, closed: 1600 * ms,
		steps: []waitStep{{at: 100 * ms, text: probe}, {at: 300 * ms, text: upgrade}, {at: 600 * ms, text: "4a"}, {at: 900 * ms, text: "3"}}},
	{name: "message, upgrade, late PONG", pings: []time.Duration{1100 * ms}, closed: 1500 * ms,
		steps: []waitStep{{at: 100 * ms, text: probe}, {at: 200 * ms, text: "4a"}, {at: 500 * ms, text: upgrade}, {at: 800 * ms, text: "3"}}},
	// The Node server keeps the sessions of the cases below: after an upgrade it waits for the PONG
	// without a bound.
	{name: "upgrade, silence", closed: 700 * ms,
		steps: []waitStep{{at: 100 * ms, text: probe}, {at: 300 * ms, text: upgrade}}},
	{name: "PING after the upgrade, silence", first: 300 * ms, closed: 700 * ms,
		steps: []waitStep{{at: -50 * ms, text: probe}, {at: 300 * ms, text: upgrade}}},
	{name: "upgrade, message, silence", closed: 1000 * ms,
		steps: []waitStep{{at: 100 * ms, text: probe}, {at: 300 * ms, text: upgrade}, {at: 600 * ms, text: "4a"}}},
	{name: "messages and an upgrade, no PONG", closed: 1000 * ms,
		steps: []waitStep{{at: 100 * ms, text: probe}, {at: 300 * ms, text: "4a"}, {at: 600 * ms, text: upgrade}, {at: 900 * ms, text: "4b"}}},
}

// TestPingTimeoutExtended: the first packet other than a PONG that arrives in full while a PONG is
// due starts PingTimeout again, once for each PING, and so does the switch of an upgrade. The peer
// speaks HTTP and websocket itself on net.Pipe, so the test has the clock of the bubble: the speed
// of the machine moves no time. The times may differ by less than the distance of two cases.
func TestPingTimeoutExtended(t *testing.T) {
	for _, tr := range []string{"polling", "websocket"} {
		cases := pongWaitCases
		if tr == "polling" {
			cases = append(slices.Clip(cases), pollingWaitCases...)
		}
		for _, tc := range cases {
			t.Run(tr+"/"+tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) { testPongWait(t, tr, tc) })
			})
		}
	}
}

func testPongWait(t *testing.T, tr string, tc pongWaitCase) {
	interval := tc.interval
	if interval == 0 {
		interval = 300 * ms
	}
	type end struct {
		at     time.Time
		reason engineio.CloseReason
	}
	ended := make(chan end, 1)
	srv := engineio.NewServer(&engineio.Options{PingInterval: interval, PingTimeout: 400 * ms,
		ConnInitor: func(*http.Request, engineio.Conn) { time.Sleep(tc.init) }, Hooks: &engineio.Hooks{
			SessionClose: func(_ context.Context, _ engineio.SessionInfo, reason engineio.CloseReason, _ error, _ time.Duration) {
				ended <- end{time.Now(), reason}
			},
		}})
	ln := make(pipeListener)
	web := &http.Server{Handler: srv}
	go func() { _ = web.Serve(ln) }()
	peer := &pipePeer{ln: ln, polling: tr == "polling"}
	defer func() {
		_ = srv.Close()
		synctest.Wait() // the client polls no more
		close(ln)
		_ = web.Close()
		peer.close()
	}()

	peer.open(t, tc.noPoll)
	first := time.Now().Add(interval) // of the first PING
	conn, err := srv.Accept()
	require.NoError(t, err)
	read := make(chan struct{})
	go func() { defer close(read); _ = readAll(conn) }()
	for _, step := range tc.steps {
		time.Sleep(time.Until(first.Add(step.at)))
		peer.do(step)
	}

	var got end
	select {
	case got = <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the session has not ended")
	}
	<-read
	const slack = 40 * ms
	if at := got.at.Sub(first); tc.or > 0 && at > tc.closed+slack {
		tc.closed = tc.or
	}
	require.InDelta(t, tc.closed.Milliseconds(), got.at.Sub(first).Milliseconds(), float64(slack/ms), "end of the session")
	reason := "ping timeout"
	if tc.reason != "" {
		reason = tc.reason
	}
	require.Equal(t, reason, string(got.reason))
	var want []time.Duration
	if !tc.noPoll {
		want = append([]time.Duration{tc.first}, tc.pings...)
	}
	synctest.Wait() // the client has what the server wrote
	pings := peer.pinged()
	require.Len(t, pings, len(want), "PINGs %v, the first one expected at %v", pings, first)
	for i := range want {
		require.InDelta(t, want[i].Milliseconds(), pings[i].Sub(first).Milliseconds(), float64(slack/ms), "PING %d", i+1)
	}
}

// pipePeer is a client that sends the bytes that a test gives it and answers nothing.
type pipePeer struct {
	ln      pipeListener
	polling bool // until the upgrade
	path    string
	conn    net.Conn // websocket, of the session or of the upgrade

	mu    sync.Mutex
	pings []time.Time
	conns []net.Conn
}

func (p *pipePeer) dial() net.Conn {
	client, server := net.Pipe()
	p.mu.Lock()
	p.conns = append(p.conns, client)
	p.mu.Unlock()
	p.ln <- server
	return client
}

func (p *pipePeer) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
}

func (p *pipePeer) got(packets string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range strings.Split(packets, "\x1e") {
		if s == "2" {
			p.pings = append(p.pings, time.Now())
		}
	}
}

func (p *pipePeer) pinged() []time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.pings)
}

func (p *pipePeer) open(t *testing.T, noPoll bool) {
	p.path = "/?EIO=4&transport=polling"
	if !p.polling {
		p.dialWS()
		return
	}
	body, err := p.request(http.MethodGet, "", 0)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(body, "0"), body)
	var hs struct{ SID string }
	require.NoError(t, json.Unmarshal([]byte(body[1:]), &hs))
	p.path += "&sid=" + hs.SID
	if noPoll {
		return
	}
	go func() {
		for {
			body, err := p.request(http.MethodGet, "", 0)
			if err != nil || strings.Contains(body, "1") || strings.Contains(body, "6") {
				return // the end of the session or, for an upgrade, of the last poll
			}
			p.got(body)
		}
	}()
}

// request sends a request, a body after its first two bytes only when pause has passed, and returns
// the body of a 200.
func (p *pipePeer) request(method, body string, pause time.Duration) (string, error) {
	c := p.dial()
	defer func() { _ = c.Close() }()
	head := fmt.Sprintf("%s %s HTTP/1.1\r\nHost: pipe\r\nConnection: close\r\nContent-Type: text/plain\r\nContent-Length: %d\r\n\r\n",
		method, p.path, len(body))
	type answer struct {
		body string
		err  error
	}
	answered := make(chan answer, 1)
	go func() { // from the start, because the server can answer before it has the whole body
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			answered <- answer{err: err}
			return
		}
		got, err := io.ReadAll(resp.Body)
		if err == nil && resp.StatusCode != http.StatusOK {
			err = fmt.Errorf("status %d: %s", resp.StatusCode, got)
		}
		answered <- answer{string(got), err}
	}()
	if pause > 0 {
		_, _ = io.WriteString(c, head+body[:2])
		time.Sleep(pause)
		head, body = "", body[2:]
	}
	_, _ = io.WriteString(c, head+body) // a failure leaves no answer or an earlier one
	a := <-answered
	return a.body, a.err
}

// dialWS opens a websocket connection and reads it until it ends.
func (p *pipePeer) dialWS() {
	d := ws.Dialer{NetDial: func(context.Context, string, string) (net.Conn, error) { return p.dial(), nil }}
	c, br, _, err := d.Dial(context.Background(), "ws://pipe"+strings.Replace(p.path, "polling", "websocket", 1))
	if err != nil {
		return // the session has no upgrade then, which the case shows
	}
	p.conn = c
	go func() {
		var rw io.ReadWriter = c
		if br != nil {
			rw = struct {
				io.Reader
				io.Writer
			}{br, c}
		}
		for {
			data, _, err := wsutil.ReadServerData(rw)
			if err != nil {
				return
			}
			p.got(string(data))
		}
	}()
}

// do ignores errors: a case can send to a session that has ended.
func (p *pipePeer) do(step waitStep) {
	var pause time.Duration
	if step.end > 0 {
		pause = step.end - step.at
	}
	switch {
	case step.text == probe:
		p.dialWS()
		_ = ws.WriteFrame(p.conn, ws.MaskFrame(ws.NewTextFrame([]byte("2probe"))))
	case step.text == upgrade:
		p.polling = false
		_ = ws.WriteFrame(p.conn, ws.MaskFrame(ws.NewTextFrame([]byte("5"))))
	case step.text == wrong:
		_ = ws.WriteFrame(p.conn, ws.MaskFrame(ws.NewTextFrame([]byte("4x"))))
	case p.polling:
		_, _ = p.request(http.MethodPost, step.text, pause)
	case pause > 0:
		_ = ws.WriteFrame(p.conn, ws.MaskFrame(ws.NewFrame(ws.OpText, false, []byte(step.text[:2]))))
		time.Sleep(pause)
		_ = ws.WriteFrame(p.conn, ws.MaskFrame(ws.NewFrame(ws.OpContinuation, true, []byte(step.text[2:]))))
	default:
		_ = ws.WriteFrame(p.conn, ws.MaskFrame(ws.NewTextFrame([]byte(step.text))))
	}
}
